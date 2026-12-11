/*
Copyright 2026 flytiger.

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

package ppuscheduling

import (
	"context"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/kubernetes/pkg/scheduler/backend/cache"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/defaultbinder"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/queuesort"
	frameworkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
	st "k8s.io/kubernetes/pkg/scheduler/testing"
	tf "k8s.io/kubernetes/pkg/scheduler/testing/framework"
)

func TestFreeCards(t *testing.T) {
	devices := wholeCardDevices(16)
	// busy card
	devices["2"].setAllocatedResources(1)
	// unhealthy card
	devices["3"].SetUnhealthyResources(1)

	free := freeCards(devices)
	// ascending numeric order, busy/unhealthy cards excluded
	assert.Equal(t, []DeviceId{"0", "1", "4", "5", "6", "7", "8", "9", "10", "11", "12", "13", "14", "15"}, free)
}

func TestSplitCardsForContainers(t *testing.T) {
	minors := []DeviceId{"0", "1", "2", "3"}

	// sequential whole-card split: each container takes its requested number of
	// cards in container index order, one whole unit per card
	result, err := splitCardsForContainers(minors, map[ContainerIndex]int{0: 1, 1: 3})
	assert.NoError(t, err)
	assert.Equal(t, ContainerAllocatedResources{"0": 1}, result[0])
	assert.Equal(t, ContainerAllocatedResources{
		"1": 1,
		"2": 1,
		"3": 1,
	}, result[1])

	// single container requesting all 4 cards takes every card, 1 unit each
	result, err = splitCardsForContainers(minors, map[ContainerIndex]int{0: 4})
	assert.NoError(t, err)
	assert.Equal(t, ContainerAllocatedResources{
		"0": 1,
		"1": 1,
		"2": 1,
		"3": 1,
	}, result[0])

	// multi-container split: container 0 takes minors[0:2], container 1 takes
	// minors[2:4], each card fully owned by exactly one container
	result, err = splitCardsForContainers(minors, map[ContainerIndex]int{0: 2, 1: 2})
	assert.NoError(t, err)
	assert.Equal(t, ContainerAllocatedResources{"0": 1, "1": 1}, result[0])
	assert.Equal(t, ContainerAllocatedResources{"2": 1, "3": 1}, result[1])

	// not enough cards for the sequential split
	_, err = splitCardsForContainers(minors[:2], map[ContainerIndex]int{0: 3})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "not found available allocation for container 0")
}

func TestAllocatePodResourceFallbackAscending(t *testing.T) {
	node := makePPUNode()
	// card 0 is occupied by a committed pod in the scheduler snapshot, so the
	// fallback must start from card 1
	existing := st.MakePod().Name("existing").Namespace("default").UID("existing").Node(node.Name).
		Containers([]v1.Container{{
			Resources: v1.ResourceRequirements{
				Requests: v1.ResourceList{PPUResourceName: resource.MustParse("1")},
				Limits:   v1.ResourceList{PPUResourceName: resource.MustParse("1")},
			},
		}}).
		Annotations(map[string]string{
			GPUTopologyAllocationKey: `{"allocatedGPUs":{"0":["0"]},"visibleGPUs":["0"],"assigned":true}`,
		}).Obj()
	ppuPlugin := newTestPPUHandle(t,
		frameworkruntime.WithSnapshotSharedLister(cache.NewSnapshot([]*v1.Pod{existing}, []*v1.Node{node})))

	pod := makePPUPod()
	state := framework.NewCycleState()
	CreateAndSavePPUPodState(state, nil, map[ContainerIndex]v1.ResourceList{
		0: {PPUResourceName: resource.MustParse("4")},
	}, nil)
	// no cycle-state ledger (nominated node path): allocatePodResource rebuilds
	// the ledger from the snapshot
	podResource, err := ppuPlugin.allocatePodResource(state, pod, node)
	assert.NoError(t, err)
	// no partition table loaded: fallback takes the first 4 free cards ascending
	assert.Equal(t, ContainerAllocatedResources{
		"1": 1,
		"2": 1,
		"3": 1,
		"4": 1,
	}, podResource.AllocatedResources[0])
	assert.Equal(t, 1, podResource.DeviceResourceCount["1"])
}

func newTestPPUHandle(t *testing.T, opts ...frameworkruntime.Option) *PPU {
	t.Helper()
	client := fake.NewSimpleClientset()
	registeredPlugins := []tf.RegisterPluginFunc{
		tf.RegisterBindPlugin(defaultbinder.Name, defaultbinder.New),
		tf.RegisterQueueSortPlugin(queuesort.Name, queuesort.New),
	}
	informerFactory := informers.NewSharedInformerFactory(client, 0)
	opts = append([]frameworkruntime.Option{
		frameworkruntime.WithClientSet(client),
		frameworkruntime.WithInformerFactory(informerFactory),
	}, opts...)
	frameworkhandle, err := tf.NewFramework(context.Background(), registeredPlugins, "test", opts...)
	if err != nil {
		t.Fatalf("failed to create framework: %v", err)
	}
	return &PPU{handle: frameworkhandle}
}

// wholeCardDevices builds n fully free whole-card devices with minors 0..n-1.
func wholeCardDevices(n int) map[DeviceId]*Device {
	devices := map[DeviceId]*Device{}
	for i := 0; i < n; i++ {
		id := DeviceId(strconv.Itoa(i))
		devices[id] = NewDevice(id, 1, 0)
	}
	return devices
}

func Test_tryAllocateByTopology(t *testing.T) {
	ppuPlugin := newTestPPUHandle(t)
	pod := st.MakePod().Name("ppu-test").Obj()
	// node without a GPU model label: topology allocation must be rejected so
	// the caller falls back to the normal allocation path
	node := st.MakeNode().Name("test-node").Obj()
	minors, err := ppuPlugin.tryAllocateByTopology(pod, &PPUPodState{
		Request: map[ContainerIndex]v1.ResourceList{
			0: {PPUResourceName: resource.MustParse("1")},
		},
		GPURequirements: &GPUPartitionSpec{
			AllocatePolicy: GPUPartitionAllocatePolicyRestricted,
		},
	}, nil, node)
	assert.Nil(t, minors)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "can not find GPU model in node")

	// node with a model but no partition table loaded: rejected as well
	nodeWithModel := st.MakeNode().Name("test-node").Label("t-head.com/ppu-model", "PPU-TEST").Obj()
	minors, err = ppuPlugin.tryAllocateByTopology(pod, &PPUPodState{
		Request: map[ContainerIndex]v1.ResourceList{
			0: {PPUResourceName: resource.MustParse("1")},
		},
		GPURequirements: &GPUPartitionSpec{
			AllocatePolicy: GPUPartitionAllocatePolicyBestEffort,
		},
	}, nil, nodeWithModel)
	assert.Nil(t, minors)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "can not find GPU model PPU-TEST in cache")
}

func Test_tryAllocateByTopologySelectsFeasiblePartition(t *testing.T) {
	ppuPlugin := newTestPPUHandle(t)
	table := GPUPartitionTable{
		4: []GPUPartition{
			{Minors: []int{4, 5, 6, 7}, AllocationScore: 1},
			{Minors: []int{12, 13, 14, 15}, AllocationScore: 1},
		},
	}
	ppuPlugin.setPartitionIndexer(map[string]GPUPartitionIndexer{
		"PPU-TEST": GetGPUPartitionIndexer(table),
	})
	node := st.MakeNode().Name("test-node").Label("t-head.com/ppu-model", "PPU-TEST").Obj()
	pod := st.MakePod().Name("ppu-test").Obj()
	state := &PPUPodState{
		Request: map[ContainerIndex]v1.ResourceList{
			0: {PPUResourceName: resource.MustParse("4")},
		},
		GPURequirements: &GPUPartitionSpec{
			AllocatePolicy: GPUPartitionAllocatePolicyBestEffort,
		},
	}

	// all cards free: one of the configured partitions must be selected
	minors, err := ppuPlugin.tryAllocateByTopology(pod, state, wholeCardDevices(16), node)
	assert.NoError(t, err)
	assert.Len(t, minors, 4)
	assert.Contains(t, [][]DeviceId{
		{"4", "5", "6", "7"},
		{"12", "13", "14", "15"},
	}, minors)

	// minor 4 does not exist on the node: the {4,5,6,7} partition is infeasible,
	// the allocation must fall to {12,13,14,15}
	devices := wholeCardDevices(16)
	delete(devices, DeviceId("4"))
	minors, err = ppuPlugin.tryAllocateByTopology(pod, state, devices, node)
	assert.NoError(t, err)
	assert.Equal(t, []DeviceId{"12", "13", "14", "15"}, minors)

	// card 12 is busy: no partition is fully free anymore
	devices = wholeCardDevices(16)
	delete(devices, DeviceId("4"))
	devices["12"].setAllocatedResources(1)
	minors, err = ppuPlugin.tryAllocateByTopology(pod, state, devices, node)
	assert.Nil(t, minors)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "Insufficient Partitioned GPU Devices")
}

func Test_tryAllocateByTopologyBandwidth(t *testing.T) {
	ppuPlugin := newTestPPUHandle(t)
	table := GPUPartitionTable{
		2: []GPUPartition{
			{Minors: []int{0, 1}, AllocationScore: 1},
			{Minors: []int{2, 3}, RingBusBandwidth: quantityPtr("84Gi"), AllocationScore: 1},
		},
	}
	ppuPlugin.setPartitionIndexer(map[string]GPUPartitionIndexer{
		"PPU-TEST": GetGPUPartitionIndexer(table),
	})
	node := st.MakeNode().Name("test-node").Label("t-head.com/ppu-model", "PPU-TEST").Obj()
	pod := st.MakePod().Name("ppu-test").Obj()
	state := &PPUPodState{
		Request: map[ContainerIndex]v1.ResourceList{
			0: {PPUResourceName: resource.MustParse("2")},
		},
		GPURequirements: &GPUPartitionSpec{
			AllocatePolicy:   GPUPartitionAllocatePolicyBestEffort,
			RingBusBandwidth: quantityPtr("84Gi"),
		},
	}
	// only the partition declaring enough ringBusBandwidth is feasible
	minors, err := ppuPlugin.tryAllocateByTopology(pod, state, wholeCardDevices(4), node)
	assert.NoError(t, err)
	assert.Equal(t, []DeviceId{"2", "3"}, minors)
}

func quantityPtr(s string) *resource.Quantity {
	q := resource.MustParse(s)
	return &q
}

func Test_checkPartitionCapacity(t *testing.T) {
	ppuPlugin := newTestPPUHandle(t)
	partition := &GPUPartition{Minors: []int{0, 1}}
	devices := wholeCardDevices(2)
	assert.True(t, ppuPlugin.checkPartitionCapacity(partition, devices))
	// missing minor
	delete(devices, DeviceId("1"))
	assert.False(t, ppuPlugin.checkPartitionCapacity(partition, devices))
	// busy card
	devices = wholeCardDevices(2)
	devices["0"].setAllocatedResources(1)
	assert.False(t, ppuPlugin.checkPartitionCapacity(partition, devices))
	// unhealthy card
	devices = wholeCardDevices(2)
	devices["0"].SetUnhealthyResources(1)
	assert.False(t, ppuPlugin.checkPartitionCapacity(partition, devices))
}

func Test_selectPartitionByBinPack(t *testing.T) {
	// covered end-to-end by Test_tryAllocateByTopologySelectsFeasiblePartition
	// and the scheduling behavior tests
}

func TestSplitCardsForInitContainers(t *testing.T) {
	minors := []DeviceId{"0", "1", "2", "3"}

	// every init container takes the pool prefix of its requested size: init
	// containers run sequentially and may reuse the same cards
	result, err := splitCardsForInitContainers(minors, map[ContainerIndex]int{0: 2, 1: 1})
	assert.NoError(t, err)
	assert.Equal(t, ContainerAllocatedResources{"0": 1, "1": 1}, result[0])
	assert.Equal(t, ContainerAllocatedResources{"0": 1}, result[1])

	// no init containers: empty result
	result, err = splitCardsForInitContainers(minors, map[ContainerIndex]int{})
	assert.NoError(t, err)
	assert.Empty(t, result)

	// pool too small for the init request
	_, err = splitCardsForInitContainers(minors[:2], map[ContainerIndex]int{0: 3})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "not found available allocation for init container 0")
}

// TestAllocatePodResourceInitAndApp verifies the heterogeneous init/app model:
// init requests 2 cards, the two app containers request 1 and 3 cards, so
// totalCards = max(1+3, 2) = 4. The app containers split the pool sequentially
// while the init container reuses the pool prefix, and the ledger charges the
// union of the cards (each card once), not the per-container sum.
func TestAllocatePodResourceInitAndApp(t *testing.T) {
	ppuPlugin := newTestPPUHandle(t)
	node := makePPUNode()
	ledger := NewNodeLedger()
	for _, dev := range wholeCardDevices(16) {
		ledger.AddDevices(dev)
	}

	pod := makePPUPod()
	state := framework.NewCycleState()
	CreateAndSavePPUPodState(state, nil, map[ContainerIndex]v1.ResourceList{
		0: {PPUResourceName: resource.MustParse("1")},
		1: {PPUResourceName: resource.MustParse("3")},
	}, map[ContainerIndex]v1.ResourceList{
		0: {PPUResourceName: resource.MustParse("2")},
	})
	saveNodeLedger(state, node.Name, ledger)
	podResource, err := ppuPlugin.allocatePodResource(state, pod, node)
	assert.NoError(t, err)
	// app containers: sequential disjoint split of the 4 selected cards
	assert.Equal(t, ContainerAllocatedResources{"0": 1}, podResource.AllocatedResources[0])
	assert.Equal(t, ContainerAllocatedResources{"1": 1, "2": 1, "3": 1}, podResource.AllocatedResources[1])
	// init container: the first 2 cards of the pool, reused from the app cards
	assert.Equal(t, ContainerAllocatedResources{"0": 1, "1": 1}, podResource.InitAllocatedResources[0])
	assert.Len(t, podResource.DeviceResourceCount, 4)

	// ledger union accounting: cards 0 and 1 are used by both init and app
	// containers but must be charged exactly one whole unit each
	ledger.AddAllocatedPodResources(podResource)
	devices := ledger.GetAllDevices()
	for _, id := range []DeviceId{"0", "1", "2", "3"} {
		assert.Equal(t, 1, devices[id].allocated, "card %v must be charged once (union)", id)
		assert.Equal(t, 0, devices[id].GetAvailableResources())
		assert.Equal(t, map[string]float64{"default/ppu-pod": 1}, devices[id].GetPods())
	}
	for i := 4; i < 16; i++ {
		id := DeviceId(strconv.Itoa(i))
		assert.Equal(t, 0, devices[id].allocated)
		assert.Equal(t, 1, devices[id].GetAvailableResources())
	}
}

// TestAllocatePodResourceInitLargerThanApp verifies that an init container
// requesting more cards than the app sum drives the selection: totalCards =
// max(1, 3) = 3 cards are selected and the init container gets all of them.
func TestAllocatePodResourceInitLargerThanApp(t *testing.T) {
	ppuPlugin := newTestPPUHandle(t)
	node := makePPUNode()
	ledger := NewNodeLedger()
	for _, dev := range wholeCardDevices(16) {
		ledger.AddDevices(dev)
	}

	pod := makePPUPod()
	state := framework.NewCycleState()
	CreateAndSavePPUPodState(state, nil, map[ContainerIndex]v1.ResourceList{
		0: {PPUResourceName: resource.MustParse("1")},
	}, map[ContainerIndex]v1.ResourceList{
		0: {PPUResourceName: resource.MustParse("3")},
	})
	saveNodeLedger(state, node.Name, ledger)
	podResource, err := ppuPlugin.allocatePodResource(state, pod, node)
	assert.NoError(t, err)
	assert.Equal(t, ContainerAllocatedResources{"0": 1}, podResource.AllocatedResources[0])
	assert.Equal(t, ContainerAllocatedResources{"0": 1, "1": 1, "2": 1}, podResource.InitAllocatedResources[0])
	assert.Len(t, podResource.DeviceResourceCount, 3)

	ledger.AddAllocatedPodResources(podResource)
	devices := ledger.GetAllDevices()
	for _, id := range []DeviceId{"0", "1", "2"} {
		assert.Equal(t, 1, devices[id].allocated)
	}
	assert.Equal(t, 0, devices["3"].allocated)
}
