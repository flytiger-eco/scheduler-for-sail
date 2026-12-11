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
	"encoding/json"
	"fmt"
	"sort"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	fwk "k8s.io/kube-scheduler/framework"
)

// PPUResourceName is the only pod request resource accepted by this scheduler,
// and also the ledger resource name: the device ledger is modeled in whole cards
// (1 unit per card), so no percentage conversion is involved. Nodes advertise
// their card count under this same resource name in capacity.
const PPUResourceName = "t-head.com/ppu"

const PPUStateKeyNamespace = "ppuscheduling"

const (
	// PPUAnnoAssignFlag represents the pod is assigned or not
	PPUAnnoAssignFlag = "t-head.com/ppu-assigned"
	// PPUAnnoAssumeTimeFlag represents the assume time of pod
	PPUAnnoAssumeTimeFlag = "t-head.com/ppu-assume-time"
)

func GetPodStateKey() fwk.StateKey {
	return fwk.StateKey(fmt.Sprintf("%v/podstate", PPUStateKeyNamespace))
}

// PPUPodState computed at PreFilter for Reserve.
type PPUPodState struct {
	// Skip is true when the pods should not be handled by ppuscheduling
	Skip bool

	GPURequirements *GPUPartitionSpec

	// Request holds the per-app-container requests (Spec.Containers indexes).
	Request map[ContainerIndex]v1.ResourceList
	// InitRequest holds the per-init-container requests (Spec.InitContainers
	// indexes, an independent index space that does not collide with Request).
	InitRequest map[ContainerIndex]v1.ResourceList
}

// Clone returns an independent copy of the pod state so framework CycleState
// clones (preemption dry-runs) never share mutable maps with the original.
func (s *PPUPodState) Clone() fwk.StateData {
	clone := &PPUPodState{Skip: s.Skip}
	if s.GPURequirements != nil {
		gps := *s.GPURequirements
		if s.GPURequirements.RingBusBandwidth != nil {
			q := s.GPURequirements.RingBusBandwidth.DeepCopy()
			gps.RingBusBandwidth = &q
		}
		clone.GPURequirements = &gps
	}
	cloneRequest := func(req map[ContainerIndex]v1.ResourceList) map[ContainerIndex]v1.ResourceList {
		if req == nil {
			return nil
		}
		cloned := make(map[ContainerIndex]v1.ResourceList, len(req))
		for index, rl := range req {
			cloned[index] = rl.DeepCopy()
		}
		return cloned
	}
	clone.Request = cloneRequest(s.Request)
	clone.InitRequest = cloneRequest(s.InitRequest)
	return clone
}

// MustGetPodRequestsSum returns the effective per-resource pod request with
// Kubernetes semantics: app containers run concurrently (sum), init containers
// run sequentially and may reuse cards (max of a single init container); the
// effective request is max(sum(app), max(init)) per resource.
func MustGetPodRequestsSum(pod *v1.Pod) map[v1.ResourceName]int {
	res := SumPodRequest(MustGetPodRequest(pod))
	for name, v := range MaxPodRequest(MustGetPodInitRequest(pod)) {
		if v > res[name] {
			res[name] = v
		}
	}
	return res
}

func MustGetPodRequest(pod *v1.Pod) map[ContainerIndex]v1.ResourceList {
	req, _ := GetPodRequest(pod)
	return req
}

func MustGetPodInitRequest(pod *v1.Pod) map[ContainerIndex]v1.ResourceList {
	req, _ := GetPodInitRequest(pod)
	return req
}

func SumPodRequest(req map[ContainerIndex]v1.ResourceList) map[v1.ResourceName]int {
	res := make(map[v1.ResourceName]int)
	for _, r := range req {
		for resourceName, r := range r {
			res[resourceName] += int(r.Value())
		}
	}
	return res
}

// MaxPodRequest returns the per-resource maximum across the containers: init
// containers run sequentially, so the peak request is the largest single
// container request, not the sum.
func MaxPodRequest(req map[ContainerIndex]v1.ResourceList) map[v1.ResourceName]int {
	res := make(map[v1.ResourceName]int)
	for _, r := range req {
		for resourceName, q := range r {
			if v := int(q.Value()); v > res[resourceName] {
				res[resourceName] = v
			}
		}
	}
	return res
}

// podStateRequestSum returns the effective per-resource request of the pod
// state: max(sum(app containers), max(single init container)).
func podStateRequestSum(state *PPUPodState) map[v1.ResourceName]int {
	res := SumPodRequest(state.Request)
	for name, v := range MaxPodRequest(state.InitRequest) {
		if v > res[name] {
			res[name] = v
		}
	}
	return res
}

// totalCards derives the number of whole cards the pod needs, following the
// Kubernetes effective-request semantics: app containers run concurrently so
// their requests add up, init containers run sequentially and can reuse cards
// so only the largest single init request counts. The pod needs
// max(sum(app), max(init)) cards.
func totalCards(state *PPUPodState) int {
	return podStateRequestSum(state)[PPUResourceName]
}

func GetContainerRequestsByResource(req map[ContainerIndex]v1.ResourceList, resourceName v1.ResourceName) map[ContainerIndex]int {
	res := make(map[ContainerIndex]int)
	for containerIndex, r := range req {
		if v, ok := r[resourceName]; ok {
			res[containerIndex] = int(v.Value())
		}
	}
	return res
}

// GetPodRequest extracts the per-app-container whole-card ppu requests
// (Spec.Containers). No resource conversion: the request value is already a
// card count.
func GetPodRequest(pod *v1.Pod) (map[ContainerIndex]v1.ResourceList, error) {
	return getContainersRequest(pod.Spec.Containers)
}

// GetPodInitRequest extracts the per-init-container whole-card ppu requests
// (Spec.InitContainers). The container indexes are relative to
// Spec.InitContainers and form an independent index space from GetPodRequest.
func GetPodInitRequest(pod *v1.Pod) (map[ContainerIndex]v1.ResourceList, error) {
	return getContainersRequest(pod.Spec.InitContainers)
}

func getContainersRequest(containers []v1.Container) (map[ContainerIndex]v1.ResourceList, error) {
	containerRequests := map[ContainerIndex]v1.ResourceList{}
	for index, container := range containers {
		requests := v1.ResourceList{}
		// in case of resource only set limit
		for resourceName, r := range container.Resources.Limits {
			if resourceName == PPUResourceName && r.Value() > 0 {
				requests[resourceName] = r
			}
		}
		for resourceName, r := range container.Resources.Requests {
			if resourceName == PPUResourceName && r.Value() > 0 {
				requests[resourceName] = r
			}
		}
		if len(requests) != 0 {
			containerRequests[ContainerIndex(index)] = requests
		}
	}
	return containerRequests, nil
}

// NodeCardCount returns the number of GPU cards a node exposes, read directly
// from the t-head.com/ppu capacity.
func NodeCardCount(capacity v1.ResourceList) int64 {
	if v, ok := capacity[PPUResourceName]; ok && v.Value() > 0 {
		return v.Value()
	}
	return 0
}

// define DeviceId type
type DeviceId string

// define ContainerIndex Type
type ContainerIndex int

const (
	DevicePluginsConfigNamespace = "kube-system"
	DevicePluginsConfigName      = "ppu-topology-config"
	DeviceManagerConfigKey       = "DeviceManagerConf"
)

type GPULinkType string

const (
	GPUNVLink GPULinkType = "NVLink"
)

type GPUPartition struct {
	Minors           []int              `json:"minors"`
	GPULinkType      GPULinkType        `json:"gpuLinkType,omitempty"`
	RingBusBandwidth *resource.Quantity `json:"ringBusBandwidth,omitempty"`
	AllocationScore  int                `json:"allocationScore,omitempty"`
	MinorsHash       int                `json:"-"`
}

type GPUPartitionTable map[int][]GPUPartition

type DeviceConfig struct {
	GPU *GPUConfig `json:"gpu,omitempty"`
}

type GPUConfig struct {
	ModelsToPartitionTable map[string]GPUPartitionTable `json:"modelsToPartitionTable,omitempty"`
}

func GetDeviceConfig(configMap *v1.ConfigMap) (*DeviceConfig, error) {
	data, ok := configMap.Data[DeviceManagerConfigKey]
	if !ok {
		return nil, fmt.Errorf("not found DeviceManagerConf in configMap %s/%s", configMap.Namespace, configMap.Name)
	}
	conf := DeviceConfig{}
	if err := json.Unmarshal([]byte(data), &conf); err != nil {
		return nil, fmt.Errorf("unmarshal DeviceManagerConf failed: %v", err)
	}
	return &conf, nil
}

type GPUPartitionIndexer map[int][]*PartitionsOfAllocationScore

type PartitionsOfAllocationScore struct {
	Partitions      []*GPUPartition
	AllocationScore int
}

func hashMinors(minors []int) int {
	hash := 0
	for _, minor := range minors {
		minorHash := 1 << minor
		hash = hash | minorHash
	}
	return hash
}

func GetGPUPartitionIndexer(table GPUPartitionTable) GPUPartitionIndexer {
	if table == nil {
		return nil
	}
	gpuPartitionIndexerHelper := make(map[int]map[int]*PartitionsOfAllocationScore, len(table))
	for numberOfGPUs, partitions := range table {
		for i, partition := range partitions {
			if _, ok := gpuPartitionIndexerHelper[numberOfGPUs]; !ok {
				gpuPartitionIndexerHelper[numberOfGPUs] = make(map[int]*PartitionsOfAllocationScore)
			}
			indexerOfAllocationScore := gpuPartitionIndexerHelper[numberOfGPUs]
			if _, ok := indexerOfAllocationScore[partition.AllocationScore]; !ok {
				indexerOfAllocationScore[partition.AllocationScore] = &PartitionsOfAllocationScore{
					AllocationScore: partition.AllocationScore,
				}
			}
			partitions[i].MinorsHash = hashMinors(partition.Minors)
			partitionsOfAllocationScore := indexerOfAllocationScore[partition.AllocationScore]
			partitionsOfAllocationScore.Partitions = append(partitionsOfAllocationScore.Partitions, &partitions[i])
		}
	}

	gpuPartitionIndexer := make(GPUPartitionIndexer, len(table))
	for numberOfGPUs, indexerOfAllocationScore := range gpuPartitionIndexerHelper {
		if _, ok := gpuPartitionIndexer[numberOfGPUs]; !ok {
			gpuPartitionIndexer[numberOfGPUs] = []*PartitionsOfAllocationScore{}
		}
		for _, partitionsOfAllocationScore := range indexerOfAllocationScore {
			gpuPartitionIndexer[numberOfGPUs] = append(gpuPartitionIndexer[numberOfGPUs], partitionsOfAllocationScore)
		}
		sort.Slice(gpuPartitionIndexer[numberOfGPUs], func(i, j int) bool {
			return gpuPartitionIndexer[numberOfGPUs][i].AllocationScore < gpuPartitionIndexer[numberOfGPUs][j].AllocationScore
		})
	}
	return gpuPartitionIndexer
}

type GPUPartitionSpec struct {
	AllocatePolicy   GPUPartitionAllocatePolicy `json:"allocatePolicy,omitempty"`
	RingBusBandwidth *resource.Quantity         `json:"ringBusBandwidth,omitempty"`
}

type GPUPartitionAllocatePolicy string

const (
	// GPUPartitionAllocatePolicyRestricted indicates that only partitions with the most allocationScore will be considered.
	GPUPartitionAllocatePolicyRestricted GPUPartitionAllocatePolicy = "Restricted"
	// GPUPartitionAllocatePolicyBestEffort indicates that try best to pursue partition with more allocationScore.
	GPUPartitionAllocatePolicyBestEffort GPUPartitionAllocatePolicy = "BestEffort"
)

func GetGPUPartitionSpec(annotations map[string]string) (*GPUPartitionSpec, error) {
	val, ok := annotations["t-head.com/ppu-partition-spec"]
	if !ok {
		return nil, nil
	}
	var spec GPUPartitionSpec
	err := json.Unmarshal([]byte(val), &spec)
	if err != nil {
		return nil, err
	}
	if spec.AllocatePolicy == "" {
		spec.AllocatePolicy = GPUPartitionAllocatePolicyBestEffort
	}
	return &spec, nil
}

func GetGPUPartitionModelFromNode(node *v1.Node) string {
	if pn, ok := node.Labels["t-head.com/ppu-name"]; ok {
		return pn
	}
	return node.Labels["t-head.com/ppu-model"]
}

func GetPPUPodState(cycleState fwk.CycleState) (*PPUPodState, error) {
	key := GetPodStateKey()
	c, err := cycleState.Read(key)
	if err != nil {
		return nil, fmt.Errorf("error reading %q from cycleState: %v", key, err)
	}
	s, ok := c.(*PPUPodState)
	if !ok {
		return nil, fmt.Errorf("%+v  convert to ppuscheduling.PPUPodState error", c)
	}
	return s, nil
}

func CreateAndSavePPUPodState(state fwk.CycleState, gpuspec *GPUPartitionSpec,
	req, initReq map[ContainerIndex]v1.ResourceList) {
	key := GetPodStateKey()
	s := &PPUPodState{
		GPURequirements: gpuspec,

		Request:     req,
		InitRequest: initReq,
	}
	state.Write(key, s)
}

// getNodeLedgerStateKey is the CycleState key under which the node's whole-card
// ledger (*NodeLedger, stored directly as fwk.StateData) is cached.
func getNodeLedgerStateKey(nodeName string) fwk.StateKey {
	return fwk.StateKey(fmt.Sprintf("%v/allocation/%v", PPUStateKeyNamespace, nodeName))
}

// readNodeLedger reads the node's *NodeLedger from the cycle state.
func readNodeLedger(cycleState fwk.CycleState, nodeName string) (*NodeLedger, error) {
	key := getNodeLedgerStateKey(nodeName)
	c, err := cycleState.Read(key)
	if err != nil {
		return nil, fmt.Errorf("error reading %q from cycleState: %v", key, err)
	}
	ledger, ok := c.(*NodeLedger)
	if !ok {
		return nil, fmt.Errorf("%+v convert to *ppuscheduling.NodeLedger error", c)
	}
	return ledger, nil
}

// saveNodeLedger stores the node's *NodeLedger directly in the cycle state.
func saveNodeLedger(state fwk.CycleState, nodeName string, ledger *NodeLedger) {
	state.Write(getNodeLedgerStateKey(nodeName), ledger)
}
