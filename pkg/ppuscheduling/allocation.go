/*
Copyright 2022 The Koordinator Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// This file contains code derived from the Koordinator project
// (https://github.com/koordinator-sh/koordinator,
// pkg/scheduler/plugins/deviceshare), modified by flytiger.
// Copyright 2026 flytiger for the modifications.

package ppuscheduling

import (
	"fmt"
	"sort"
	"strconv"

	v1 "k8s.io/api/core/v1"
	fwk "k8s.io/kube-scheduler/framework"
)

// GPUTopologyAllocationKey is the pod annotation carrying the whole-card
// allocation contract consumed by the node-side components: the allocated card
// minors per container.
const GPUTopologyAllocationKey = "t-head.com/ppu-allocation"

type TopologyGPUs []string

type AllocationInfo struct {
	AllocatedGPUs map[ContainerIndex]TopologyGPUs `json:"allocatedGPUs"`
	// InitAllocatedGPUs carries the card minors of the init containers
	// (Spec.InitContainers indexes). Init containers run sequentially and may
	// reuse the cards of the app containers.
	InitAllocatedGPUs map[ContainerIndex]TopologyGPUs `json:"initAllocatedGPUs,omitempty"`
	VisibleGPUs       TopologyGPUs                    `json:"visibleGPUs"`
	AssumeTime        int64                           `json:"assumeTime"`
	Assigned          bool                            `json:"assigned"`
}

// freeCards returns the ids of the cards that are completely free (whole-card
// allocation) and healthy, sorted by card minor in ascending order.
func freeCards(devices map[DeviceId]*Device) []DeviceId {
	free := []DeviceId{}
	for id, dev := range devices {
		total := dev.GetTotal()
		if total == 0 {
			continue
		}
		if dev.GetAvailableResources() != total {
			continue
		}
		free = append(free, id)
	}
	sort.Slice(free, func(i, j int) bool {
		a, errA := strconv.Atoi(string(free[i]))
		b, errB := strconv.Atoi(string(free[j]))
		if errA == nil && errB == nil {
			return a < b
		}
		return free[i] < free[j]
	})
	return free
}

// splitCardsForContainers splits the selected whole cards across the pod's
// containers in container index order: each container sequentially takes its
// requested number of cards from the pool, one whole unit per card. It fails
// when the pool cannot satisfy every container's request.
func splitCardsForContainers(minors []DeviceId, containerRequests map[ContainerIndex]int) (map[ContainerIndex]ContainerAllocatedResources, error) {
	result := map[ContainerIndex]ContainerAllocatedResources{}
	indexes := make([]ContainerIndex, 0, len(containerRequests))
	for index := range containerRequests {
		indexes = append(indexes, index)
	}
	sort.Slice(indexes, func(i, j int) bool { return indexes[i] < indexes[j] })
	offset := 0
	for _, index := range indexes {
		req := containerRequests[index]
		if offset+req > len(minors) {
			return nil, fmt.Errorf("not found available allocation for container %v", index)
		}
		alloc := ContainerAllocatedResources{}
		for _, id := range minors[offset : offset+req] {
			alloc[id] = 1
		}
		result[index] = alloc
		offset += req
	}
	return result, nil
}

// splitCardsForInitContainers assigns every init container the first req_i
// cards of the pool, one whole unit per card. Init containers run sequentially
// so they may reuse the same cards (including cards used by app containers):
// taking the pool prefix is sufficient. It fails when the pool cannot satisfy
// an init container's request.
func splitCardsForInitContainers(minors []DeviceId, initRequests map[ContainerIndex]int) (map[ContainerIndex]ContainerAllocatedResources, error) {
	result := map[ContainerIndex]ContainerAllocatedResources{}
	for index, req := range initRequests {
		if req > len(minors) {
			return nil, fmt.Errorf("not found available allocation for init container %v", index)
		}
		alloc := ContainerAllocatedResources{}
		for _, id := range minors[:req] {
			alloc[id] = 1
		}
		result[index] = alloc
	}
	return result, nil
}

// allocatePodResource selects N whole cards for the pod and splits them across
// its containers. N follows the Kubernetes effective-request semantics
// (totalCards): sum of the app containers, or the largest single init container
// request when it is bigger. When the node's GPU model has a partition table
// and the pod carries a partition spec, the cards are chosen by partition
// topology; otherwise the first N free cards in ascending minor order are taken.
func (g *PPU) allocatePodResource(state fwk.CycleState, pod *v1.Pod, node *v1.Node) (PodResource, error) {
	podState, err := GetPPUPodState(state)
	if err != nil {
		return PodResource{}, err
	}
	ledger, err := readNodeLedger(state, node.Name)
	if err != nil {
		// occurs when the pod has a nominated node and skipped Filter: rebuild
		// the ledger from the scheduler snapshot plus the inflight assumed
		// allocations, the same view Filter uses.
		if sl := g.handle.SnapshotSharedLister(); sl != nil {
			if nodeInfo, niErr := sl.NodeInfos().Get(node.Name); niErr == nil {
				ledger = g.ledgerFromNodeInfo(nodeInfo)
				saveNodeLedger(state, node.Name, ledger)
			}
		}
		if ledger == nil {
			// node absent from the snapshot: devices-only view of the node
			ledger = g.ledgerFromPods(node, nil)
			saveNodeLedger(state, node.Name, ledger)
		}
	}

	n := totalCards(podState)
	devices := ledger.GetAllDevices()
	free := freeCards(devices)
	if len(free) < n {
		return PodResource{}, fmt.Errorf("%v", ErrMsgNotEnoughDevices)
	}
	minors := free[:n]
	if podState.GPURequirements != nil && g.isTopologyAllocationAvailable(node) {
		// the feasibility of the partition allocation has been checked in Filter
		minors, err = g.tryAllocateByTopology(pod, podState, devices, node)
		if err != nil {
			return PodResource{}, err
		}
	}

	containerRequests := GetContainerRequestsByResource(podState.Request, PPUResourceName)
	allocated, err := splitCardsForContainers(minors, containerRequests)
	if err != nil {
		return PodResource{}, err
	}
	initContainerRequests := GetContainerRequestsByResource(podState.InitRequest, PPUResourceName)
	initAllocated, err := splitCardsForInitContainers(minors, initContainerRequests)
	if err != nil {
		return PodResource{}, err
	}
	deviceResourceCount := map[DeviceId]int{}
	for _, id := range minors {
		deviceResourceCount[id] = devices[id].GetTotal()
	}
	return PodResource{
		PodUID:                 pod.UID,
		PodName:                pod.Name,
		PodNamespace:           pod.Namespace,
		DeviceResourceCount:    deviceResourceCount,
		AllocatedResources:     allocated,
		InitAllocatedResources: initAllocated,
	}, nil
}

// checkPartitionCapacity reports whether every card of the partition exists on
// the node and is completely free (whole-card allocation).
func (g *PPU) checkPartitionCapacity(partition *GPUPartition, devices map[DeviceId]*Device) bool {
	for _, minor := range partition.Minors {
		dev, ok := devices[DeviceId(fmt.Sprint(minor))]
		if !ok {
			return false
		}
		total := dev.GetTotal()
		if total == 0 || dev.GetAvailableResources() != total {
			return false
		}
	}
	return true
}

// isTopologyAllocationAvailable reports whether topology-aware allocation can
// be used for the given node: the node exposes a GPU model and the partition
// table of that model is loaded in the cache. When it returns false the caller
// should fall back to the normal (non-topology) allocation path.
func (g *PPU) isTopologyAllocationAvailable(node *v1.Node) bool {
	model := GetGPUPartitionModelFromNode(node)
	if model == "" {
		return false
	}
	return g.getPartitionIndexer(model) != nil
}

// tryAllocateByTopology selects the minors of a feasible partition for the pod
// from the node's partition table, honoring the Restricted/BestEffort tiers and
// the ringBusBandwidth requirement, and preferring the partition that leaves
// the least fragmentation (selectPartitionByBinPack).
func (g *PPU) tryAllocateByTopology(pod *v1.Pod, state *PPUPodState, devices map[DeviceId]*Device, node *v1.Node) ([]DeviceId, error) {
	model := GetGPUPartitionModelFromNode(node)
	if model == "" {
		return nil, fmt.Errorf("can not find GPU model in node")
	}
	partitionIndexer := g.getPartitionIndexer(model)
	if partitionIndexer == nil {
		return nil, fmt.Errorf("can not find GPU model %s in cache", model)
	}
	requiredGPUs := totalCards(state)
	indexerOfAllocationScore, ok := partitionIndexer[requiredGPUs]
	if !ok || indexerOfAllocationScore == nil {
		return nil, fmt.Errorf("node(s) Unsupported number of GPU requests")
	}

	var feasiblePartitions []*GPUPartition
	for _, candidatePartitions := range indexerOfAllocationScore {
		for _, partition := range candidatePartitions.Partitions {
			if !g.checkPartitionCapacity(partition, devices) {
				continue
			}
			// state.GPURequirements has been checked outside
			if state.GPURequirements.RingBusBandwidth != nil {
				if partition.RingBusBandwidth == nil {
					continue
				}
				if state.GPURequirements.RingBusBandwidth.Cmp(*partition.RingBusBandwidth) > 0 {
					continue
				}
			}
			feasiblePartitions = append(feasiblePartitions, partition)
		}
		// we definitely prefer the partition with the higher allocation score
		if len(feasiblePartitions) > 0 || state.GPURequirements.AllocatePolicy == GPUPartitionAllocatePolicyRestricted {
			break
		}
	}
	if len(feasiblePartitions) == 0 {
		return nil, fmt.Errorf("Insufficient Partitioned GPU Devices")
	}

	deviceUsedHash := 0
	for minor, dev := range devices {
		if dev.GetAvailableResources() != dev.GetTotal() {
			id, err := strconv.Atoi(string(minor))
			if err != nil {
				continue
			}
			deviceUsedHash = deviceUsedHash | (1 << id)
		}
	}
	selectedPartition := selectPartitionByBinPack(deviceUsedHash, feasiblePartitions, partitionIndexer, requiredGPUs)
	minors := make([]DeviceId, 0, len(selectedPartition.Minors))
	for _, minor := range selectedPartition.Minors {
		minors = append(minors, DeviceId(fmt.Sprint(minor)))
	}
	return minors, nil
}

type partitionOfBinPackScore struct {
	Partition    *GPUPartition
	BinPackScore int
}

func selectPartitionByBinPack(deviceUsedMinorsHash int, feasiblePartitions []*GPUPartition,
	partitionIndexer GPUPartitionIndexer, desiredNumberOfGPU int) *GPUPartition {
	if len(feasiblePartitions) == 1 {
		return feasiblePartitions[0]
	}
	scoreOfNumOfGPUs := map[int]int{8: 10000, 4: 100, 2: 1}
	listOfNumberOfGPU := []int{8, 4, 2}
	var partitionsWithBinPackScore []*partitionOfBinPackScore
	for _, feasiblePartition := range feasiblePartitions {
		score := 0
		allocatedMinorsHash := deviceUsedMinorsHash | feasiblePartition.MinorsHash
		for _, numberOfGPUs := range listOfNumberOfGPU {
			if numberOfGPUs < desiredNumberOfGPU {
				continue
			}
			indexerOfGPUNumber, ok := partitionIndexer[numberOfGPUs]
			if !ok || len(indexerOfGPUNumber) == 0 {
				continue
			}
			for _, partition := range indexerOfGPUNumber[0].Partitions {
				if partition.MinorsHash&allocatedMinorsHash > 0 {
					continue
				}
				score += scoreOfNumOfGPUs[numberOfGPUs] * partition.AllocationScore
			}
		}
		partitionsWithBinPackScore = append(partitionsWithBinPackScore, &partitionOfBinPackScore{
			Partition:    feasiblePartition,
			BinPackScore: score,
		})
	}

	sort.Slice(partitionsWithBinPackScore, func(i, j int) bool {
		return partitionsWithBinPackScore[i].BinPackScore > partitionsWithBinPackScore[j].BinPackScore
	})
	return partitionsWithBinPackScore[0].Partition
}
