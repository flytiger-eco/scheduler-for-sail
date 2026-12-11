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
	"encoding/json"
	"os"
	"sort"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	apiruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes/fake"
	clientcache "k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/backend/cache"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/defaultbinder"
	"k8s.io/kubernetes/pkg/scheduler/framework/plugins/queuesort"
	frameworkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
	"k8s.io/kubernetes/pkg/scheduler/metrics"
	st "k8s.io/kubernetes/pkg/scheduler/testing"
	tf "k8s.io/kubernetes/pkg/scheduler/testing/framework"
)

func TestPPUInit(t *testing.T) {
	ppuPlugin := newTestPPUHandle(t)

	// 测试Init函数
	status := ppuPlugin.Init()
	assert.Nil(t, status)
}

func TestPPUPreFilter(t *testing.T) {
	ppuPlugin := newTestPPUHandle(t)

	// Test case 1: Pod without GPU requests
	podWithoutGPU := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pod-1",
			Namespace: "default",
		},
		Spec: v1.PodSpec{
			Containers: []v1.Container{
				{
					Name: "container-1",
					Resources: v1.ResourceRequirements{
						Requests: v1.ResourceList{
							v1.ResourceCPU: resource.MustParse("1"),
						},
						Limits: v1.ResourceList{
							v1.ResourceCPU: resource.MustParse("1"),
						},
					},
				},
			},
		},
	}

	state := framework.NewCycleState()
	_, status := ppuPlugin.PreFilter(context.Background(), state, podWithoutGPU, nil)
	assert.Equal(t, fwk.Skip, status.Code())

	// Test case 2: Pod with GPU requests
	podWithGPU := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pod-2",
			Namespace: "default",
		},
		Spec: v1.PodSpec{
			Containers: []v1.Container{
				{
					Name: "container-1",
					Resources: v1.ResourceRequirements{
						Requests: v1.ResourceList{
							"t-head.com/ppu": resource.MustParse("1"),
						},
						Limits: v1.ResourceList{
							"t-head.com/ppu": resource.MustParse("1"),
						},
					},
				},
			},
		},
	}

	state = framework.NewCycleState()
	_, status = ppuPlugin.PreFilter(context.Background(), state, podWithGPU, nil)
	assert.Equal(t, fwk.Success, status.Code())
}

func TestPPUPreFilterExtensions(t *testing.T) {
	ppuPlugin := newTestPPUHandle(t)

	ext := ppuPlugin.PreFilterExtensions()
	assert.NotNil(t, ext)
}

func TestPPUName(t *testing.T) {
	ppuPlugin := newTestPPUHandle(t)

	assert.Equal(t, PPUName, ppuPlugin.Name())
}

func TestSaveAndReadNodeLedger(t *testing.T) {
	state := framework.NewCycleState()
	nodeName := "test-node"
	ledger := NewNodeLedger()
	ledger.AddDevices(NewDevice("device-1", 1, 0))

	saveNodeLedger(state, nodeName, ledger)

	retrieved, err := readNodeLedger(state, nodeName)
	assert.NoError(t, err)
	assert.Same(t, ledger, retrieved)

	// absent node yields an error so callers rebuild from the snapshot
	_, err = readNodeLedger(state, "absent-node")
	assert.Error(t, err)
}

// TestCycleStateNodeLedgerCloneIsolation verifies that cloning the CycleState
// (as the framework does for preemption dry-runs) yields an independent deep
// copy of the node ledger: simulated add/remove adjustments on the clone must
// not leak into the original scheduling cycle's ledger.
func TestCycleStateNodeLedgerCloneIsolation(t *testing.T) {
	state := framework.NewCycleState()
	nodeName := "test-node"
	ledger := NewNodeLedger()
	ledger.AddDevices(NewDevice("0", 1, 0), NewDevice("1", 1, 0))
	ledger.AddAllocatedPodResources(PodResource{
		PodUID:              "uid-original",
		PodName:             "original",
		PodNamespace:        "default",
		DeviceResourceCount: map[DeviceId]int{"0": 1},
		AllocatedResources: map[ContainerIndex]ContainerAllocatedResources{
			0: {"0": 1},
		},
	})
	saveNodeLedger(state, nodeName, ledger)

	clonedState := state.Clone()
	clonedLedger, err := readNodeLedger(clonedState, nodeName)
	require.NoError(t, err)
	assert.NotSame(t, ledger, clonedLedger)
	assert.True(t, clonedLedger.PodResourceIsCached("uid-original"))

	// simulate a preemption dry-run: remove a victim, assume the preemptor
	clonedLedger.RemoveAllocatedPodResources("uid-original")
	clonedLedger.AddAllocatedPodResources(PodResource{
		PodUID:              "uid-simulated",
		PodName:             "simulated",
		PodNamespace:        "default",
		DeviceResourceCount: map[DeviceId]int{"1": 1},
		AllocatedResources: map[ContainerIndex]ContainerAllocatedResources{
			0: {"1": 1},
		},
	})

	// the clone sees the simulated view
	assert.False(t, clonedLedger.PodResourceIsCached("uid-original"))
	assert.True(t, clonedLedger.PodResourceIsCached("uid-simulated"))
	// the original ledger is untouched
	assert.True(t, ledger.PodResourceIsCached("uid-original"))
	assert.False(t, ledger.PodResourceIsCached("uid-simulated"))
	origDevices := ledger.GetAllDevices()
	assert.Equal(t, 1, origDevices["0"].allocated)
	assert.Equal(t, 0, origDevices["1"].allocated)
	cloneDevices := clonedLedger.GetAllDevices()
	assert.Equal(t, 0, cloneDevices["0"].allocated)
	assert.Equal(t, 1, cloneDevices["1"].allocated)
}

func TestValidatePPUArgs(t *testing.T) {
	// Test case 1: empty strategy defaults to binpack
	assert.NoError(t, validatePPUArgs(PPUArgs{}))

	// Test case 2: valid binpack strategy
	assert.NoError(t, validatePPUArgs(PPUArgs{Strategy: "binpack"}))

	// Test case 3: valid spread strategy
	assert.NoError(t, validatePPUArgs(PPUArgs{Strategy: "spread"}))

	// Test case 4: invalid strategy
	err := validatePPUArgs(PPUArgs{Strategy: "invalid"})
	assert.Error(t, err)
	assert.Contains(t, err.Error(), ErrPPUUnSupportAlgorithm)
}

func TestPPUPreScore(t *testing.T) {
	ppuPlugin := newTestPPUHandle(t)

	// Test case 1: Pod without GPU requests
	podWithoutGPU := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pod-1",
			Namespace: "default",
		},
		Spec: v1.PodSpec{
			Containers: []v1.Container{
				{
					Name: "container-1",
					Resources: v1.ResourceRequirements{
						Requests: v1.ResourceList{
							v1.ResourceCPU: resource.MustParse("1"),
						},
						Limits: v1.ResourceList{
							v1.ResourceCPU: resource.MustParse("1"),
						},
					},
				},
			},
		},
	}

	state := framework.NewCycleState()
	status := ppuPlugin.PreScore(context.Background(), state, podWithoutGPU, nil)
	assert.Equal(t, fwk.Skip, status.Code())

	// Test case 2: Pod with GPU requests
	podWithGPU := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pod-2",
			Namespace: "default",
		},
		Spec: v1.PodSpec{
			Containers: []v1.Container{
				{
					Name: "container-1",
					Resources: v1.ResourceRequirements{
						Requests: v1.ResourceList{
							"t-head.com/ppu": resource.MustParse("1"),
						},
						Limits: v1.ResourceList{
							"t-head.com/ppu": resource.MustParse("1"),
						},
					},
				},
			},
		},
	}

	status = ppuPlugin.PreScore(context.Background(), state, podWithGPU, nil)
	assert.Equal(t, fwk.Success, status.Code())
}

func TestPPUScoreExtensions(t *testing.T) {
	ppuPlugin := &PPU{}

	ext := ppuPlugin.ScoreExtensions()
	assert.Nil(t, ext)
}

func TestPPUReserve(t *testing.T) {
	ppuPlugin := newTestPPUHandle(t)

	// Create a test pod
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pod",
			Namespace: "default",
		},
		Spec: v1.PodSpec{
			Containers: []v1.Container{
				{
					Name: "container-1",
					Resources: v1.ResourceRequirements{
						Requests: v1.ResourceList{
							"t-head.com/ppu": resource.MustParse("1"),
						},
						Limits: v1.ResourceList{
							"t-head.com/ppu": resource.MustParse("1"),
						},
					},
				},
			},
		},
	}

	// Create a test node
	nodeName := "test-node"

	state := framework.NewCycleState()
	CreateAndSavePPUPodState(state, nil, map[ContainerIndex]v1.ResourceList{
		0: {
			PPUResourceName: resource.MustParse("1"),
		},
	}, nil)
	// Try to reserve resources
	status := ppuPlugin.Reserve(context.Background(), state, pod, nodeName)
	// Since the node is not in the client-go cache, we expect an error
	assert.Equal(t, fwk.UnschedulableAndUnresolvable, status.Code())
}

func TestPPUUnreserve(t *testing.T) {
	ppuPlugin := newTestPPUHandle(t)

	// Create a test pod
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pod",
			Namespace: "default",
		},
		Spec: v1.PodSpec{
			Containers: []v1.Container{
				{
					Name: "container-1",
					Resources: v1.ResourceRequirements{
						Requests: v1.ResourceList{
							"t-head.com/ppu": resource.MustParse("1"),
						},
						Limits: v1.ResourceList{
							"t-head.com/ppu": resource.MustParse("1"),
						},
					},
				},
			},
		},
	}

	// Create a test node
	nodeName := "test-node"

	// Unreserve should not panic
	assert.NotPanics(t, func() {
		ppuPlugin.Unreserve(context.Background(), framework.NewCycleState(), pod, nodeName)
	})
}

func TestPPUInflight(t *testing.T) {
	ppuPlugin := newTestPPUHandle(t)

	// Create a test node
	nodeName := "test-node"
	nodeInfo := framework.NewNodeInfo()
	nodeInfo.SetNode(&v1.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeName}})

	// Test getNodeLedger: without cycle node state it rebuilds from the snapshot
	ledger, err := ppuPlugin.getNodeLedger(framework.NewCycleState(), nodeInfo)
	assert.NoError(t, err)
	assert.NotNil(t, ledger)

	// The inflight table records assumed allocations by pod UID and returns
	// independent copies.
	pr := PodResource{
		PodUID:       "assumed-uid",
		PodName:      "assumed",
		PodNamespace: "default",
		AllocatedResources: map[ContainerIndex]ContainerAllocatedResources{
			0: {"0": 1},
		},
	}
	assert.Nil(t, ppuPlugin.getInflight(pr.PodUID))
	ppuPlugin.setInflight(pr.PodUID, pr)
	got := ppuPlugin.getInflight(pr.PodUID)
	require.NotNil(t, got)
	assert.Equal(t, pr.AllocatedResources, got.AllocatedResources)
	got.AllocatedResources[0]["0"] = 2
	assert.Equal(t, 1, ppuPlugin.getInflight(pr.PodUID).AllocatedResources[0]["0"])

	// deleteInflight drops the record
	assert.True(t, ppuPlugin.deleteInflight(pr.PodUID))
	assert.False(t, ppuPlugin.deleteInflight(pr.PodUID))
	assert.Nil(t, ppuPlugin.getInflight(pr.PodUID))
}

func TestPPUPreFilterExtensionsAddRemovePod(t *testing.T) {
	ppuPlugin := newTestPPUHandle(t)

	// Create a test node
	node := &v1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "test-node",
		},
	}

	nodeInfo := framework.NewNodeInfo()
	nodeInfo.SetNode(node)

	// Create a test pod without GPU
	podWithoutGPU := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pod-1",
			Namespace: "default",
		},
		Spec: v1.PodSpec{
			Containers: []v1.Container{
				{
					Name: "container-1",
					Resources: v1.ResourceRequirements{
						Requests: v1.ResourceList{
							v1.ResourceCPU: resource.MustParse("1"),
						},
						Limits: v1.ResourceList{
							v1.ResourceCPU: resource.MustParse("1"),
						},
					},
				},
			},
		},
	}

	podInfoWithoutGPU := &framework.PodInfo{
		Pod: podWithoutGPU,
	}

	// Test AddPod with non-GPU pod
	status := ppuPlugin.AddPod(context.Background(), framework.NewCycleState(), nil, podInfoWithoutGPU, nodeInfo)
	assert.Equal(t, fwk.Success, status.Code())

	// Test RemovePod with non-GPU pod
	status = ppuPlugin.RemovePod(context.Background(), framework.NewCycleState(), nil, podInfoWithoutGPU, nodeInfo)
	assert.Equal(t, fwk.Success, status.Code())

	// Create a test pod with GPU but no node name
	podWithGPUWithoutNode := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pod-2",
			Namespace: "default",
		},
		Spec: v1.PodSpec{
			Containers: []v1.Container{
				{
					Name: "container-1",
					Resources: v1.ResourceRequirements{
						Requests: v1.ResourceList{
							"t-head.com/ppu": resource.MustParse("1"),
						},
						Limits: v1.ResourceList{
							"t-head.com/ppu": resource.MustParse("1"),
						},
					},
				},
			},
		},
	}

	podInfoWithGPUWithoutNode := &framework.PodInfo{
		Pod: podWithGPUWithoutNode,
	}

	// Test AddPod with GPU pod but no node name
	status = ppuPlugin.AddPod(context.Background(), framework.NewCycleState(), nil, podInfoWithGPUWithoutNode, nodeInfo)
	assert.Equal(t, fwk.Success, status.Code())

	// Test RemovePod with GPU pod but no node name
	status = ppuPlugin.RemovePod(context.Background(), framework.NewCycleState(), nil, podInfoWithGPUWithoutNode, nodeInfo)
	assert.Equal(t, fwk.Success, status.Code())

	// Create a test pod with GPU and node name
	podWithGPU := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pod-3",
			Namespace: "default",
		},
		Spec: v1.PodSpec{
			NodeName: "test-node",
			Containers: []v1.Container{
				{
					Name: "container-1",
					Resources: v1.ResourceRequirements{
						Requests: v1.ResourceList{
							"t-head.com/ppu": resource.MustParse("1"),
						},
						Limits: v1.ResourceList{
							"t-head.com/ppu": resource.MustParse("1"),
						},
					},
				},
			},
		},
	}

	podInfoWithGPU := &framework.PodInfo{
		Pod: podWithGPU,
	}

	// Test AddPod with GPU pod and node name
	status = ppuPlugin.AddPod(context.Background(), framework.NewCycleState(), nil, podInfoWithGPU, nodeInfo)
	assert.Equal(t, fwk.Success, status.Code())

	// Test RemovePod with GPU pod and node name
	status = ppuPlugin.RemovePod(context.Background(), framework.NewCycleState(), nil, podInfoWithGPU, nodeInfo)
	assert.Equal(t, fwk.Success, status.Code())
}

func TestPPUFilter(t *testing.T) {
	ppuPlugin := newTestPPUHandle(t)

	// Create a test node with one gpu card
	node := &v1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "test-node",
		},
		Status: v1.NodeStatus{
			Capacity: v1.ResourceList{
				PPUResourceName: resource.MustParse("1"),
			},
		},
	}
	nodeInfo := framework.NewNodeInfo()
	nodeInfo.SetNode(node)

	// Create a test pod
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pod",
			Namespace: "default",
		},
		Spec: v1.PodSpec{
			Containers: []v1.Container{
				{
					Name: "container-1",
					Resources: v1.ResourceRequirements{
						Requests: v1.ResourceList{
							"t-head.com/ppu": resource.MustParse("1"),
						},
						Limits: v1.ResourceList{
							"t-head.com/ppu": resource.MustParse("1"),
						},
					},
				},
			},
		},
	}

	newState := func() fwk.CycleState {
		state := framework.NewCycleState()
		CreateAndSavePPUPodState(state, nil, map[ContainerIndex]v1.ResourceList{
			0: {
				PPUResourceName: resource.MustParse("1"),
			},
		}, nil)
		return state
	}

	// Filter rebuilds the ledger from the scheduler snapshot NodeInfo: the
	// device set comes from the node capacity, the occupancy from the pods in
	// nodeInfo. An empty node has its single card free: feasible.
	status := ppuPlugin.Filter(context.Background(), newState(), pod, nodeInfo)
	assert.True(t, status.IsSuccess(), status.Message())

	// Occupy the only card with an existing pod present in the snapshot
	existing := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "other-pod",
			Namespace: "default",
			UID:       "other-pod",
			Annotations: map[string]string{
				GPUTopologyAllocationKey: `{"allocatedGPUs":{"0":["0"]},"visibleGPUs":["0"],"assigned":true}`,
			},
		},
		Spec: v1.PodSpec{
			NodeName: node.Name,
			Containers: []v1.Container{
				{
					Name: "container-1",
					Resources: v1.ResourceRequirements{
						Requests: v1.ResourceList{PPUResourceName: resource.MustParse("1")},
						Limits:   v1.ResourceList{PPUResourceName: resource.MustParse("1")},
					},
				},
			},
		},
	}
	nodeInfo.AddPod(existing)
	status = ppuPlugin.Filter(context.Background(), newState(), pod, nodeInfo)
	assert.Equal(t, fwk.Unschedulable, status.Code())
	assert.Contains(t, status.Message(), ErrMsgNotEnoughDevices)

	// Remove the occupant from the snapshot only (as a preemption dry-run
	// does): the card must become free because the ledger is rebuilt purely
	// from the snapshot plus inflight.
	require.NoError(t, nodeInfo.RemovePod(klog.Background(), existing))
	status = ppuPlugin.Filter(context.Background(), newState(), pod, nodeInfo)
	assert.True(t, status.IsSuccess(), status.Message())
}

func TestPPUFilterMultiCard(t *testing.T) {
	ppuPlugin := newTestPPUHandle(t)
	node := st.MakeNode().Name("test-node").
		Capacity(map[v1.ResourceName]string{PPUResourceName: "8"}).Obj()
	nodeInfo := framework.NewNodeInfo()
	nodeInfo.SetNode(node)
	pod := st.MakePod().Name("test-pod").Namespace("default").Containers([]v1.Container{{
		Resources: v1.ResourceRequirements{
			Requests: v1.ResourceList{PPUResourceName: resource.MustParse("4")},
			Limits:   v1.ResourceList{PPUResourceName: resource.MustParse("4")},
		},
	}}).Obj()

	// totalCards == 4 == requested cards: feasible on 8 free whole cards
	state := framework.NewCycleState()
	CreateAndSavePPUPodState(state, nil, map[ContainerIndex]v1.ResourceList{
		0: {PPUResourceName: resource.MustParse("4")},
	}, nil)
	status := ppuPlugin.Filter(context.Background(), state, pod, nodeInfo)
	assert.True(t, status.IsSuccess(), status.Message())
}

func TestPPUAllocatePodResource(t *testing.T) {
	ppuPlugin := newTestPPUHandle(t)

	// Create a test node
	node := &v1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: "test-node",
		},
	}

	// Create a test pod
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pod",
			Namespace: "default",
		},
		Spec: v1.PodSpec{
			Containers: []v1.Container{
				{
					Name: "container-1",
					Resources: v1.ResourceRequirements{
						Requests: v1.ResourceList{
							"t-head.com/ppu": resource.MustParse("1"),
						},
						Limits: v1.ResourceList{
							"t-head.com/ppu": resource.MustParse("1"),
						},
					},
				},
			},
		},
	}

	// Create cycle state and add pod state
	state := framework.NewCycleState()
	CreateAndSavePPUPodState(state, nil, map[ContainerIndex]v1.ResourceList{
		0: {
			PPUResourceName: resource.MustParse("1"),
		},
	}, nil)

	// The ledger has no devices: allocation must fail
	_, err := ppuPlugin.allocatePodResource(state, pod, node)
	assert.Error(t, err)
}

// TestPPUScoreNodeLevel verifies the node-level binpack/spread semantics: the
// score is derived from the node's free whole-card count, binpack prefers
// fuller nodes and spread prefers emptier nodes, normalized to 0..100.
func TestPPUScoreNodeLevel(t *testing.T) {
	ppuPlugin := newTestPPUHandle(t)

	makeNode := func(name string, labels map[string]string, pods ...*v1.Pod) fwk.NodeInfo {
		node := st.MakeNode().Name(name).
			Capacity(map[v1.ResourceName]string{PPUResourceName: "8"}).Obj()
		node.Labels = labels
		ni := framework.NewNodeInfo(pods...)
		ni.SetNode(node)
		return ni
	}
	// fullerNode has 6 of 8 cards occupied (2 free) by an existing pod in the
	// scheduler snapshot, emptierNode has all 8 free. Score reads the occupancy
	// from the snapshot NodeInfo, not from the live informer ledger.
	occupiedPod := st.MakePod().Name("existing-pod").Namespace("default").Node("fuller-node").
		Containers([]v1.Container{{
			Resources: v1.ResourceRequirements{
				Requests: v1.ResourceList{PPUResourceName: resource.MustParse("6")},
				Limits:   v1.ResourceList{PPUResourceName: resource.MustParse("6")},
			},
		}}).
		Annotations(map[string]string{
			GPUTopologyAllocationKey: `{"allocatedGPUs":{"0":["0","1","2","3","4","5"]},"visibleGPUs":["0","1","2","3","4","5"],"assigned":true}`,
		}).Obj()
	fullerNode := makeNode("fuller-node", nil, occupiedPod)
	emptierNode := makeNode("emptier-node", nil)

	pod := st.MakePod().Name("test-pod").Namespace("default").Containers([]v1.Container{{
		Resources: v1.ResourceRequirements{
			Requests: v1.ResourceList{PPUResourceName: resource.MustParse("1")},
			Limits:   v1.ResourceList{PPUResourceName: resource.MustParse("1")},
		},
	}}).Obj()
	newState := func() fwk.CycleState {
		state := framework.NewCycleState()
		CreateAndSavePPUPodState(state, nil, map[ContainerIndex]v1.ResourceList{
			0: {PPUResourceName: resource.MustParse("1")},
		}, nil)
		return state
	}

	// default strategy is binpack: the fuller node (2 free) scores higher
	fullerScore, status := ppuPlugin.Score(context.Background(), newState(), pod, fullerNode)
	assert.True(t, status.IsSuccess())
	emptierScore, status := ppuPlugin.Score(context.Background(), newState(), pod, emptierNode)
	assert.True(t, status.IsSuccess())
	assert.Equal(t, int64(75), fullerScore) // (8-2)*100/8
	assert.Equal(t, int64(0), emptierScore) // (8-8)*100/8
	assert.Greater(t, fullerScore, emptierScore)

	// spread label: the emptier node (8 free) scores higher
	spreadLabels := map[string]string{LabelNodeScheduleStrategy: "spread"}
	fullerSpread := makeNode("fuller-node", spreadLabels, occupiedPod)
	emptierSpread := makeNode("emptier-node", spreadLabels)
	fullerScore, status = ppuPlugin.Score(context.Background(), newState(), pod, fullerSpread)
	assert.True(t, status.IsSuccess())
	emptierScore, status = ppuPlugin.Score(context.Background(), newState(), pod, emptierSpread)
	assert.True(t, status.IsSuccess())
	assert.Equal(t, int64(25), fullerScore)   // 2*100/8
	assert.Equal(t, int64(100), emptierScore) // 8*100/8
	assert.Greater(t, emptierScore, fullerScore)

	// the node label overrides the plugin default strategy
	ppuPlugin.args.Strategy = "spread"
	binpackLabels := map[string]string{LabelNodeScheduleStrategy: "binpack"}
	fullerBinpack := makeNode("fuller-node", binpackLabels, occupiedPod)
	fullerScore, status = ppuPlugin.Score(context.Background(), newState(), pod, fullerBinpack)
	assert.True(t, status.IsSuccess())
	assert.Equal(t, int64(75), fullerScore)

	// a node without enough free cards is unschedulable for a 4-card request
	state := framework.NewCycleState()
	CreateAndSavePPUPodState(state, nil, map[ContainerIndex]v1.ResourceList{
		0: {PPUResourceName: resource.MustParse("4")},
	}, nil)
	_, status = ppuPlugin.Score(context.Background(), state, pod, fullerNode)
	assert.Equal(t, fwk.Unschedulable, status.Code())
}

func TestPPUPreBind(t *testing.T) {
	// 构造 framework handle
	registeredPlugins := []tf.RegisterPluginFunc{
		tf.RegisterBindPlugin(defaultbinder.Name, defaultbinder.New),
		tf.RegisterQueueSortPlugin(queuesort.Name, queuesort.New),
	}
	client := fake.NewSimpleClientset()
	informerFactory := informers.NewSharedInformerFactory(client, 0)
	frameworkhandle, err := tf.NewFramework(context.Background(), registeredPlugins, "test", frameworkruntime.WithClientSet(client), frameworkruntime.WithInformerFactory(informerFactory))
	if err != nil {
		t.Fatalf("failed to create framework: %v", err)
	}
	ppuPlugin := &PPU{handle: frameworkhandle}
	ppuPlugin.Init()

	// Create a test ppu pod
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pod",
			Namespace: "default",
			UID:       "test-pod-uid",
		},
		Spec: v1.PodSpec{
			Containers: []v1.Container{
				{
					Name: "container-1",
					Resources: v1.ResourceRequirements{
						Requests: v1.ResourceList{
							PPUResourceName: resource.MustParse("1"),
						},
						Limits: v1.ResourceList{
							PPUResourceName: resource.MustParse("1"),
						},
					},
				},
			},
		},
	}
	client.CoreV1().Pods(pod.Namespace).Create(context.Background(), pod, metav1.CreateOptions{})
	informerFactory.Core().V1().Pods().Informer().GetStore().Add(pod)

	// Create a test node
	nodeName := "test-node"
	node := &v1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: nodeName,
		},
	}
	informerFactory.Core().V1().Nodes().Informer().GetStore().Add(node)

	state := framework.NewCycleState()
	CreateAndSavePPUPodState(state, nil, map[ContainerIndex]v1.ResourceList{
		0: {
			PPUResourceName: resource.MustParse("1"),
		},
	}, nil)

	// Setup the assumed allocation in the inflight table: one whole card on
	// device 0, as Reserve would have recorded it.
	podResource := PodResource{
		PodUID:       pod.UID,
		PodName:      pod.Name,
		PodNamespace: pod.Namespace,
		AllocatedResources: map[ContainerIndex]ContainerAllocatedResources{
			0: {
				DeviceId("0"): 1,
			},
		},
	}
	ppuPlugin.setInflight(pod.UID, podResource)

	// Test PreBind
	status := ppuPlugin.PreBind(context.Background(), state, pod, nodeName)
	assert.True(t, status.IsSuccess())

	// PreBind persisted the annotation on the apiserver, but the informer has
	// not confirmed it yet: the inflight record must survive so a snapshot
	// still carrying the pre-annotation assumed pod keeps charging the card.
	assert.NotNil(t, ppuPlugin.getInflight(pod.UID))

	// In the whole-card model PreBind always persists the allocation contract:
	// the gputopology allocation annotation carries the allocated card minors
	// per container plus the visible set, together with assume-time/assigned.
	updatedPod, err := client.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
	assert.NoError(t, err)
	raw, ok := updatedPod.Annotations[GPUTopologyAllocationKey]
	assert.True(t, ok, "expected allocation annotation, got %v", updatedPod.Annotations)
	allocation := &AllocationInfo{}
	assert.NoError(t, json.Unmarshal([]byte(raw), allocation))
	assert.False(t, allocation.Assigned)
	assert.Equal(t, TopologyGPUs{"0"}, allocation.AllocatedGPUs[ContainerIndex(0)])
	assert.Equal(t, TopologyGPUs{"0"}, allocation.VisibleGPUs)
	assert.Equal(t, "false", updatedPod.Annotations[PPUAnnoAssignFlag])
	assert.NotEmpty(t, updatedPod.Annotations[PPUAnnoAssumeTimeFlag])

	// The informer delivering the annotated pod is the confirm signal: only
	// then is the inflight record dropped.
	handler := ppuPlugin.podEventHandler()
	handler.OnUpdate(pod, updatedPod)
	assert.Nil(t, ppuPlugin.getInflight(pod.UID))
}

// TestPPUReserveInflightOnly verifies that Reserve only records the whole-card
// allocation in the memory-only inflight table: no pod annotation is patched
// (persisting the allocation contract is PreBind's job), yet a ledger rebuilt
// from a snapshot carrying the assumed pod (no annotation) sees the occupied
// card through the inflight lookup. Unreserve drops the record and frees the
// card again.
func TestPPUReserveInflightOnly(t *testing.T) {
	// 构造 framework handle
	registeredPlugins := []tf.RegisterPluginFunc{
		tf.RegisterBindPlugin(defaultbinder.Name, defaultbinder.New),
		tf.RegisterQueueSortPlugin(queuesort.Name, queuesort.New),
	}
	client := fake.NewSimpleClientset()
	informerFactory := informers.NewSharedInformerFactory(client, 0)
	frameworkhandle, err := tf.NewFramework(context.Background(), registeredPlugins, "test", frameworkruntime.WithClientSet(client), frameworkruntime.WithInformerFactory(informerFactory))
	if err != nil {
		t.Fatalf("failed to create framework: %v", err)
	}
	ppuPlugin := &PPU{handle: frameworkhandle}
	ppuPlugin.Init()

	// Create a test pod requesting one whole ppu card
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pod",
			Namespace: "default",
			UID:       "test-pod-uid",
		},
		Spec: v1.PodSpec{
			Containers: []v1.Container{
				{
					Name: "container-1",
					Resources: v1.ResourceRequirements{
						Limits: v1.ResourceList{
							PPUResourceName: resource.MustParse("1"),
						},
					},
				},
			},
		},
	}
	client.CoreV1().Pods(pod.Namespace).Create(context.Background(), pod, metav1.CreateOptions{})
	informerFactory.Core().V1().Pods().Informer().GetStore().Add(pod)

	// Create a test node with one gpu card
	nodeName := "test-node"
	node := &v1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name: nodeName,
		},
		Status: v1.NodeStatus{
			Capacity: v1.ResourceList{
				PPUResourceName: resource.MustParse("1"),
			},
		},
	}
	client.CoreV1().Nodes().Create(context.Background(), node, metav1.CreateOptions{})
	informerFactory.Core().V1().Nodes().Informer().GetStore().Add(node)

	state := framework.NewCycleState()
	CreateAndSavePPUPodState(state, nil, map[ContainerIndex]v1.ResourceList{
		0: {
			PPUResourceName: resource.MustParse("1"),
		},
	}, nil)

	// Test Reserve
	status := ppuPlugin.Reserve(context.Background(), state, pod, nodeName)
	assert.True(t, status.IsSuccess())

	// Reserve must not patch pod annotations: the apiserver object is untouched.
	updatedPod, err := client.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
	assert.NoError(t, err)
	assert.NotContains(t, updatedPod.Annotations, GPUTopologyAllocationKey)
	assert.NotContains(t, updatedPod.Annotations, PPUAnnoAssignFlag)
	assert.NotContains(t, updatedPod.Annotations, PPUAnnoAssumeTimeFlag)

	// The inflight table must hold the assumed whole card on device 0.
	podResource := ppuPlugin.getInflight(pod.UID)
	require.NotNil(t, podResource, "expected pod resource in the inflight table")
	assert.Equal(t, pod.UID, podResource.PodUID)
	allocated, ok := podResource.AllocatedResources[ContainerIndex(0)][DeviceId("0")]
	assert.True(t, ok, "expected container 0 allocated on device 0")
	assert.Equal(t, 1, allocated)

	// A later cycle's snapshot carries the assumed pod without the annotation:
	// the rebuilt ledger must still charge its card through the inflight lookup.
	nodeInfo := framework.NewNodeInfo(pod)
	nodeInfo.SetNode(node)
	ledger := ppuPlugin.ledgerFromNodeInfo(nodeInfo)
	device := ledger.GetAllDevices()[DeviceId("0")]
	assert.Equal(t, 0, device.GetAvailableResources())
	assert.Contains(t, device.GetPods(), pod.Namespace+"/"+pod.Name)

	// Unreserve rolls the assumption back and frees the card again
	ppuPlugin.Unreserve(context.Background(), state, pod, nodeName)
	assert.Nil(t, ppuPlugin.getInflight(pod.UID))
	device = ppuPlugin.ledgerFromNodeInfo(nodeInfo).GetAllDevices()[DeviceId("0")]
	assert.Equal(t, 1, device.GetAvailableResources())
}

// TestInflightPersistsUntilInformerConfirm is the regression test for the
// PreBind→informer oversell race: a successful PreBind patch only persists the
// annotation on the apiserver, the scheduler snapshot may still carry the
// pre-annotation assumed pod. The inflight record must therefore survive
// PreBind and only be dropped when the pod informer confirms the annotated
// object (or the pod is deleted), mirroring the scheduler cache's
// assume→confirm lifecycle.
func TestInflightPersistsUntilInformerConfirm(t *testing.T) {
	registeredPlugins := []tf.RegisterPluginFunc{
		tf.RegisterBindPlugin(defaultbinder.Name, defaultbinder.New),
		tf.RegisterQueueSortPlugin(queuesort.Name, queuesort.New),
	}
	client := fake.NewSimpleClientset()
	informerFactory := informers.NewSharedInformerFactory(client, 0)
	frameworkhandle, err := tf.NewFramework(context.Background(), registeredPlugins, "test", frameworkruntime.WithClientSet(client), frameworkruntime.WithInformerFactory(informerFactory))
	require.NoError(t, err)
	ppuPlugin := &PPU{handle: frameworkhandle}
	ppuPlugin.Init()

	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pod",
			Namespace: "default",
			UID:       "test-pod-uid",
		},
		Spec: v1.PodSpec{
			NodeName: "test-node",
			Containers: []v1.Container{
				{
					Name: "container-1",
					Resources: v1.ResourceRequirements{
						Requests: v1.ResourceList{PPUResourceName: resource.MustParse("1")},
						Limits:   v1.ResourceList{PPUResourceName: resource.MustParse("1")},
					},
				},
			},
		},
	}
	_, err = client.CoreV1().Pods(pod.Namespace).Create(context.Background(), pod, metav1.CreateOptions{})
	require.NoError(t, err)
	// The informer store (and thus the snapshot) still holds the pod WITHOUT
	// the allocation annotation: informer delivery of the PreBind patch has
	// not happened yet.
	informerFactory.Core().V1().Pods().Informer().GetStore().Add(pod)

	node := &v1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "test-node"},
		Status: v1.NodeStatus{
			Capacity: v1.ResourceList{PPUResourceName: resource.MustParse("1")},
		},
	}
	informerFactory.Core().V1().Nodes().Informer().GetStore().Add(node)

	state := framework.NewCycleState()
	CreateAndSavePPUPodState(state, nil, map[ContainerIndex]v1.ResourceList{
		0: {PPUResourceName: resource.MustParse("1")},
	}, nil)

	// Reserve assumes the card, PreBind patches the annotation successfully.
	status := ppuPlugin.Reserve(context.Background(), state, pod, node.Name)
	require.True(t, status.IsSuccess())
	status = ppuPlugin.PreBind(context.Background(), state, pod, node.Name)
	require.True(t, status.IsSuccess())

	// The patch succeeded on the apiserver, but the inflight record must
	// survive: the informer has not confirmed the annotated pod yet.
	require.NotNil(t, ppuPlugin.getInflight(pod.UID),
		"inflight must persist after PreBind until the informer confirms the annotation")

	// The snapshot still carries the pre-annotation assumed pod: the rebuilt
	// ledger must charge its card through the inflight lookup (no oversell).
	nodeInfo := framework.NewNodeInfo(pod)
	nodeInfo.SetNode(node)
	device := ppuPlugin.ledgerFromNodeInfo(nodeInfo).GetAllDevices()[DeviceId("0")]
	assert.Equal(t, 0, device.GetAvailableResources(),
		"assumed pod must keep charging its card in the PreBind→informer gap")
	assert.Contains(t, device.GetPods(), pod.Namespace+"/"+pod.Name)

	// A second 1-card pod must be rejected by Filter in this gap window.
	secondPod := pod.DeepCopy()
	secondPod.Name = "second-pod"
	secondPod.UID = "second-pod-uid"
	secondState := framework.NewCycleState()
	CreateAndSavePPUPodState(secondState, nil, map[ContainerIndex]v1.ResourceList{
		0: {PPUResourceName: resource.MustParse("1")},
	}, nil)
	status = ppuPlugin.Filter(context.Background(), secondState, secondPod, nodeInfo)
	assert.Equal(t, fwk.Unschedulable, status.Code(),
		"Filter must not oversell the card while the assumed pod is unconfirmed")

	handler := ppuPlugin.podEventHandler()

	// An update without the annotation is NOT a confirm: inflight stays.
	handler.OnUpdate(pod, pod)
	assert.NotNil(t, ppuPlugin.getInflight(pod.UID))

	// The informer delivers the annotated pod (Update): inflight is confirmed
	// and dropped, and the ledger keeps charging the card via the annotation.
	annotatedPod, err := client.CoreV1().Pods(pod.Namespace).Get(context.Background(), pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	require.NotNil(t, getPodResource(annotatedPod))
	handler.OnUpdate(pod, annotatedPod)
	assert.Nil(t, ppuPlugin.getInflight(pod.UID),
		"inflight must be dropped once the informer confirms the annotated pod")
	confirmedInfo := framework.NewNodeInfo(annotatedPod)
	confirmedInfo.SetNode(node)
	device = ppuPlugin.ledgerFromNodeInfo(confirmedInfo).GetAllDevices()[DeviceId("0")]
	assert.Equal(t, 0, device.GetAvailableResources(),
		"committed annotation must keep charging the card after the confirm")

	// AddFunc is a confirm as well (e.g. informer relist delivering the
	// annotated pod directly).
	ppuPlugin.setInflight(pod.UID, *getPodResource(annotatedPod))
	handler.OnAdd(annotatedPod, false)
	assert.Nil(t, ppuPlugin.getInflight(pod.UID))

	// DeleteFunc drops the record, including DeletedFinalStateUnknown tombstones.
	ppuPlugin.setInflight(pod.UID, *getPodResource(annotatedPod))
	handler.OnDelete(pod)
	assert.Nil(t, ppuPlugin.getInflight(pod.UID))
	ppuPlugin.setInflight(pod.UID, *getPodResource(annotatedPod))
	handler.OnDelete(clientcache.DeletedFinalStateUnknown{Key: "default/test-pod", Obj: pod})
	assert.Nil(t, ppuPlugin.getInflight(pod.UID))
}

func TestPPUPreBind_Skip(t *testing.T) {
	ppuPlugin := newTestPPUHandle(t)
	ppuPlugin.Init()

	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-pod",
			Namespace: "default",
		},
	}

	// Test PreBind with no state (should return nil error if it starts with "error reading")
	state := framework.NewCycleState()
	status := ppuPlugin.PreBind(context.Background(), state, pod, "node")
	assert.Nil(t, status)
}

// Create a mock StateData that implements the interface but is not PPUPodState
type mockStateData struct{}

func (m *mockStateData) Clone() fwk.StateData { return m }

func TestGetPPUPodState(t *testing.T) {
	// Create a cycle state
	state := framework.NewCycleState()

	// Test when state is empty
	_, err := GetPPUPodState(state)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "error reading")

	// Test with valid PPUPodState
	podState := &PPUPodState{
		Skip: false,
		Request: map[ContainerIndex]v1.ResourceList{
			0: {PPUResourceName: resource.MustParse("2")},
		},
	}

	key := GetPodStateKey()
	state.Write(key, podState)

	result, err := GetPPUPodState(state)
	assert.NoError(t, err)
	assert.Equal(t, podState, result)

	// Test with invalid state data
	state.Write(key, &mockStateData{})
	_, err = GetPPUPodState(state)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "convert to ppuscheduling.PPUPodState error")
}

func TestHasPPURequest(t *testing.T) {
	tests := []struct {
		name       string
		podRequest map[v1.ResourceName]int
		expected   bool
	}{
		{
			name:       "empty pod request",
			podRequest: map[v1.ResourceName]int{},
			expected:   false,
		},
		{
			name:       "non-empty pod request",
			podRequest: map[v1.ResourceName]int{"t-head.com/ppu": 1},
			expected:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := hasPPURequest(tt.podRequest)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestIsCompletedPod(t *testing.T) {
	tests := []struct {
		name     string
		pod      *v1.Pod
		expected bool
	}{
		{
			name:     "running pod",
			pod:      &v1.Pod{Status: v1.PodStatus{Phase: v1.PodRunning}},
			expected: false,
		},
		{
			name:     "succeeded pod",
			pod:      &v1.Pod{Status: v1.PodStatus{Phase: v1.PodSucceeded}},
			expected: true,
		},
		{
			name:     "failed pod",
			pod:      &v1.Pod{Status: v1.PodStatus{Phase: v1.PodFailed}},
			expected: true,
		},
		{
			name:     "pending pod",
			pod:      &v1.Pod{Status: v1.PodStatus{Phase: v1.PodPending}},
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := IsCompletedPod(tt.pod)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestContainersRequestResourcesAreTheSame(t *testing.T) {
	tests := []struct {
		name                      string
		containerRequestResources map[ContainerIndex]v1.ResourceList
		expected                  bool
	}{
		{
			name:                      "empty container requests",
			containerRequestResources: map[ContainerIndex]v1.ResourceList{},
			expected:                  true,
		},
		{
			name: "single container request",
			containerRequestResources: map[ContainerIndex]v1.ResourceList{
				0: {
					"t-head.com/ppu": *resource.NewQuantity(1, resource.DecimalSI),
				},
			},
			expected: true,
		},
		{
			name: "multiple containers with same resources",
			containerRequestResources: map[ContainerIndex]v1.ResourceList{
				0: {
					"t-head.com/ppu": *resource.NewQuantity(1, resource.DecimalSI),
				},
				1: {
					"t-head.com/ppu": *resource.NewQuantity(1, resource.DecimalSI),
				},
			},
			expected: true,
		},
		{
			name: "multiple containers with different resources",
			containerRequestResources: map[ContainerIndex]v1.ResourceList{
				0: {
					"t-head.com/ppu": *resource.NewQuantity(1, resource.DecimalSI),
				},
				1: {
					"amd.com/gpu": *resource.NewQuantity(1, resource.DecimalSI),
				},
			},
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := ContainersRequestResourcesAreTheSame(tt.containerRequestResources)
			assert.Equal(t, tt.expected, result)
		})
	}
}

// requireWholeCards verifies that the pod got a whole-card allocation of
// expectedCards distinct devices written into the gputopology allocation
// annotation: container 0 holds exactly expectedCards minors, every minor is
// below totalDevices and the visible set equals the allocated set. It also
// checks the assume-time/assigned flags. The allocated device ids are returned
// sorted.
func requireWholeCards(t *testing.T, pod *v1.Pod, expectedCards, totalDevices int) []string {
	t.Helper()
	allocation := &AllocationInfo{}
	raw, ok := pod.Annotations[GPUTopologyAllocationKey]
	require.Truef(t, ok, "expected annotation %v on pod, got annotations %v", GPUTopologyAllocationKey, pod.Annotations)
	require.NoErrorf(t, json.Unmarshal([]byte(raw), allocation),
		"failed to unmarshal annotation %v=%v", GPUTopologyAllocationKey, raw)
	require.False(t, allocation.Assigned)
	minors := allocation.AllocatedGPUs[0]
	require.Lenf(t, minors, expectedCards, "expected %v whole cards, got %v", expectedCards, minors)
	devices := sets.New[string]()
	for _, dev := range minors {
		minor, err := strconv.Atoi(dev)
		require.NoErrorf(t, err, "invalid device id %v", dev)
		require.Lessf(t, minor, totalDevices, "device %v is out of node range %v", dev, totalDevices)
		devices.Insert(dev)
	}
	require.Equalf(t, expectedCards, devices.Len(), "allocated cards must be distinct devices: %v", minors)
	require.Equal(t, "false", pod.Annotations[PPUAnnoAssignFlag])
	require.NotEmpty(t, pod.Annotations[PPUAnnoAssumeTimeFlag])

	visible := sets.New(allocation.VisibleGPUs...)
	require.Truef(t, devices.Equal(visible), "visible gpus %v must equal allocated devices %v", allocation.VisibleGPUs, devices.UnsortedList())
	result := devices.UnsortedList()
	sort.Strings(result)
	return result
}

func TestPPUInDifferentEnvironment(t *testing.T) {
	metrics.InitMetrics()
	os.Setenv("TestEnv", "true")
	plg := &PPU{}
	newProxy := func(context context.Context, obj apiruntime.Object, handle fwk.Handle) (fwk.Plugin, error) {
		var err error
		var plgIns fwk.Plugin
		plgIns, err = New(context, obj, handle)
		plg = plgIns.(*PPU)
		return plgIns, err
	}
	ppudata := `{
	"gpu": {
	"modelsToPartitionTable": {
		"PPU-ZW810E": {
		"1": [
			{
			"minors": [
				0
			],
			"allocationScore": 1
			},
			{
			"minors": [
				1
			],
			"allocationScore": 1
			},
			{
			"minors": [
				2
			],
			"allocationScore": 1
			},
			{
			"minors": [
				3
			],
			"allocationScore": 1
			},
			{
			"minors": [
				4
			],
			"allocationScore": 1
			},
			{
			"minors": [
				5
			],
			"allocationScore": 1
			},
			{
			"minors": [
				6
			],
			"allocationScore": 1
			},
			{
			"minors": [
				7
			],
			"allocationScore": 1
			},
			{
			"minors": [
				8
			],
			"allocationScore": 1
			},
			{
			"minors": [
				9
			],
			"allocationScore": 1
			},
			{
			"minors": [
				10
			],
			"allocationScore": 1
			},
			{
			"minors": [
				11
			],
			"allocationScore": 1
			},
			{
			"minors": [
				12
			],
			"allocationScore": 1
			},
			{
			"minors": [
				13
			],
			"allocationScore": 1
			},
			{
			"minors": [
				14
			],
			"allocationScore": 1
			},
			{
			"minors": [
				15
			],
			"allocationScore": 1
			}
		],
		"16": [
			{
			"minors": [
				0,
				1,
				2,
				3,
				4,
				5,
				6,
				7,
				8,
				9,
				10,
				11,
				12,
				13,
				14,
				15
			],
			"ringBusBandwidth": "211Gi",
			"allocationScore": 1
			}
		],
		"2": [
			{
			"minors": [
				0,
				3
			],
			"ringBusBandwidth": "84Gi",
			"allocationScore": 1
			},
			{
			"minors": [
				1,
				2
			],
			"ringBusBandwidth": "84Gi",
			"allocationScore": 1
			},
			{
			"minors": [
				4,
				7
			],
			"ringBusBandwidth": "84Gi",
			"allocationScore": 1
			},
			{
			"minors": [
				5,
				6
			],
			"ringBusBandwidth": "84Gi",
			"allocationScore": 1
			},
			{
			"minors": [
				8,
				11
			],
			"ringBusBandwidth": "84Gi",
			"allocationScore": 1
			},
			{
			"minors": [
				9,
				10
			],
			"ringBusBandwidth": "84Gi",
			"allocationScore": 1
			},
			{
			"minors": [
				12,
				15
			],
			"ringBusBandwidth": "84Gi",
			"allocationScore": 1
			},
			{
			"minors": [
				13,
				14
			],
			"ringBusBandwidth": "84Gi",
			"allocationScore": 1
			}
		],
		"4": [
			{
			"minors": [
				0,
				1,
				2,
				3
			],
			"ringBusBandwidth": "165Gi",
			"allocationScore": 1
			},
			{
			"minors": [
				4,
				5,
				6,
				7
			],
			"ringBusBandwidth": "165Gi",
			"allocationScore": 1
			},
			{
			"minors": [
				8,
				9,
				10,
				11
			],
			"ringBusBandwidth": "165Gi",
			"allocationScore": 1
			},
			{
			"minors": [
				12,
				13,
				14,
				15
			],
			"ringBusBandwidth": "165Gi",
			"allocationScore": 1
			}
		],
		"8": [
			{
			"minors": [
				0,
				1,
				2,
				3,
				4,
				5,
				6,
				7
			],
			"ringBusBandwidth": "222Gi",
			"allocationScore": 1
			},
			{
			"minors": [
				8,
				9,
				10,
				11,
				12,
				13,
				14,
				15
			],
			"ringBusBandwidth": "222Gi",
			"allocationScore": 1
			}
		]
		}
	}
	}
}`

	testCases := []struct {
		name               string
		node               *v1.Node
		existingPods       []*v1.Pod
		toSchedulePod      *v1.Pod
		cm                 *v1.ConfigMap
		expectState        interface{}
		expectFilterFailed bool
		// verifyResult validates the allocation result persisted on the pod
		// after PreBind (read back from the fake apiserver)
		verifyResult func(t *testing.T, pod *v1.Pod)
	}{
		{
			name: "t-head.com_ppu single card should be scheduled",
			node: st.MakeNode().Name("node-1").Capacity(map[v1.ResourceName]string{"t-head.com/ppu": "8"}).Obj(),
			toSchedulePod: st.MakePod().Name("test-pod").Namespace("default").Containers([]v1.Container{{
				Resources: v1.ResourceRequirements{Requests: v1.ResourceList{"t-head.com/ppu": resource.MustParse("1")},
					Limits: v1.ResourceList{"t-head.com/ppu": resource.MustParse("1")}},
			}}).Obj(),
			verifyResult: func(t *testing.T, pod *v1.Pod) {
				requireWholeCards(t, pod, 1, 8)
			},
		},
		{
			name: "t-head.com_ppu, node has existing shared pod should avoid busy device",
			node: st.MakeNode().Name("node-2").Capacity(map[v1.ResourceName]string{"t-head.com/ppu": "8"}).Obj(),
			existingPods: []*v1.Pod{
				st.MakePod().Name("pod-0").Namespace("default").Node("node-2").Containers([]v1.Container{{
					Resources: v1.ResourceRequirements{Requests: v1.ResourceList{"t-head.com/ppu": resource.MustParse("1")},
						Limits: v1.ResourceList{"t-head.com/ppu": resource.MustParse("1")}},
				}}).Annotations(map[string]string{
					GPUTopologyAllocationKey: `{"allocatedGPUs":{"0":["1"]},"visibleGPUs":["1"],"assigned":true}`,
				}).Obj(),
			},
			toSchedulePod: st.MakePod().Name("test-pod").Namespace("default").Containers([]v1.Container{{
				Resources: v1.ResourceRequirements{Requests: v1.ResourceList{"t-head.com/ppu": resource.MustParse("1")},
					Limits: v1.ResourceList{"t-head.com/ppu": resource.MustParse("1")}},
			}}).Obj(),
			verifyResult: func(t *testing.T, pod *v1.Pod) {
				// device 1 already holds a whole card from the existing pod, so the
				// new card must land on one of the other free devices
				devices := requireWholeCards(t, pod, 1, 8)
				require.NotEqual(t, "1", devices[0])
			},
		},
		{
			name: "t-head.com_ppu, insufficient whole cards",
			node: st.MakeNode().Name("node-2").Capacity(map[v1.ResourceName]string{"t-head.com/ppu": "4"}).Obj(),
			existingPods: []*v1.Pod{
				st.MakePod().Name("pod-0").Namespace("default").Node("node-2").Containers([]v1.Container{{
					Resources: v1.ResourceRequirements{Requests: v1.ResourceList{"t-head.com/ppu": resource.MustParse("1")},
						Limits: v1.ResourceList{"t-head.com/ppu": resource.MustParse("1")}},
				}}).Annotations(map[string]string{
					GPUTopologyAllocationKey: `{"allocatedGPUs":{"0":["0","1","2","3"]},"visibleGPUs":["0","1","2","3"],"assigned":true}`,
				}).Obj(),
			},
			toSchedulePod: st.MakePod().Name("test-pod").Namespace("default").Containers([]v1.Container{{
				Resources: v1.ResourceRequirements{Requests: v1.ResourceList{"t-head.com/ppu": resource.MustParse("1")},
					Limits: v1.ResourceList{"t-head.com/ppu": resource.MustParse("1")}},
			}}).Obj(),
			expectFilterFailed: true,
		},
		{
			name: "t-head.com_ppu should be scheduled",
			node: st.MakeNode().Name("node-1").Label("t-head.com/ppu-model", "PPU-ZW810E").Capacity(map[v1.ResourceName]string{"t-head.com/ppu": "16"}).Obj(),
			cm: &v1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: DevicePluginsConfigName, Namespace: DevicePluginsConfigNamespace},
				Data: map[string]string{DeviceManagerConfigKey: ppudata}},
			toSchedulePod: st.MakePod().Name("test-pod").Namespace("default").Containers([]v1.Container{{
				Resources: v1.ResourceRequirements{Requests: v1.ResourceList{"t-head.com/ppu": resource.MustParse("4")},
					Limits: v1.ResourceList{"t-head.com/ppu": resource.MustParse("4")}},
			}}).Obj(),
			verifyResult: func(t *testing.T, pod *v1.Pod) {
				// with the topology config loaded, the 4 cards must come from one
				// of the configured 4-card partitions
				devices := requireWholeCards(t, pod, 4, 16)
				minors := []int{}
				for _, dev := range devices {
					minor, err := strconv.Atoi(dev)
					require.NoError(t, err)
					minors = append(minors, minor)
				}
				sort.Ints(minors)
				base := minors[0]
				require.Containsf(t, []int{0, 4, 8, 12}, base, "allocated minors %v must start at a partition boundary", minors)
				require.Equalf(t, []int{base, base + 1, base + 2, base + 3}, minors, "allocated minors %v must be one of the configured 4-card partitions", minors)
			},
		},
		{
			name: "t-head.com_ppu without topology config should fallback to normal allocation",
			node: st.MakeNode().Name("node-1").Label("t-head.com/ppu-model", "PPU-ZW810E").Capacity(map[v1.ResourceName]string{"t-head.com/ppu": "8"}).Obj(),
			toSchedulePod: st.MakePod().Name("test-pod").Namespace("default").Containers([]v1.Container{{
				Resources: v1.ResourceRequirements{Requests: v1.ResourceList{"t-head.com/ppu": resource.MustParse("4")},
					Limits: v1.ResourceList{"t-head.com/ppu": resource.MustParse("4")}},
			}}).Obj(),
			verifyResult: func(t *testing.T, pod *v1.Pod) {
				requireWholeCards(t, pod, 4, 8)
			},
		},
		{
			name: "t-head.com_ppu without model label should fallback to normal allocation",
			node: st.MakeNode().Name("node-1").Capacity(map[v1.ResourceName]string{"t-head.com/ppu": "8"}).Obj(),
			toSchedulePod: st.MakePod().Name("test-pod").Namespace("default").Containers([]v1.Container{{
				Resources: v1.ResourceRequirements{Requests: v1.ResourceList{"t-head.com/ppu": resource.MustParse("2")},
					Limits: v1.ResourceList{"t-head.com/ppu": resource.MustParse("2")}},
			}}).Obj(),
			verifyResult: func(t *testing.T, pod *v1.Pod) {
				requireWholeCards(t, pod, 2, 8)
			},
		},
		{
			name:          "t-head.com_ppu init 2 cards + app containers 1/3 cards, totalCards=4, init reuses cards",
			node:          st.MakeNode().Name("node-1").Capacity(map[v1.ResourceName]string{"t-head.com/ppu": "8"}).Obj(),
			toSchedulePod: makeHeterogeneousPPUPod(),
			verifyResult: func(t *testing.T, pod *v1.Pod) {
				allocation := &AllocationInfo{}
				raw, ok := pod.Annotations[GPUTopologyAllocationKey]
				require.True(t, ok)
				require.NoError(t, json.Unmarshal([]byte(raw), allocation))
				require.Len(t, allocation.AllocatedGPUs[0], 1)
				require.Len(t, allocation.AllocatedGPUs[1], 3)
				require.Len(t, allocation.InitAllocatedGPUs[0], 2)
				appCards := sets.New[string]()
				for _, minors := range allocation.AllocatedGPUs {
					appCards.Insert(minors...)
				}
				// totalCards = max(1+3, 2) = 4 distinct cards
				require.Equal(t, 4, appCards.Len())
				// the init container reuses the pool prefix, i.e. app cards
				initCards := sets.New(allocation.InitAllocatedGPUs[0]...)
				require.True(t, appCards.HasAll(initCards.UnsortedList()...),
					"init cards %v must reuse the app cards %v", initCards.UnsortedList(), appCards.UnsortedList())
				require.Equal(t, appCards, sets.New(allocation.VisibleGPUs...))
				// ledger union accounting: exactly 4 busy cards, each charged once
				// (init/app reuse must not double count). Rebuild the ledger from
				// a snapshot carrying the committed (annotated) pod.
				ni := framework.NewNodeInfo(pod)
				ni.SetNode(st.MakeNode().Name("node-1").Capacity(map[v1.ResourceName]string{"t-head.com/ppu": "8"}).Obj())
				busy := 0
				for _, dev := range plg.ledgerFromNodeInfo(ni).GetAllDevices() {
					if dev.GetAvailableResources() == 0 {
						busy++
						require.Equal(t, float64(1), dev.GetPods()["default/test-pod"])
					}
				}
				require.Equal(t, 4, busy)
			},
		},
		{
			name:          "t-head.com_ppu init request larger than app sum drives totalCards=3",
			node:          st.MakeNode().Name("node-1").Capacity(map[v1.ResourceName]string{"t-head.com/ppu": "4"}).Obj(),
			toSchedulePod: makeInitHeavyPPUPod(),
			verifyResult: func(t *testing.T, pod *v1.Pod) {
				allocation := &AllocationInfo{}
				raw, ok := pod.Annotations[GPUTopologyAllocationKey]
				require.True(t, ok)
				require.NoError(t, json.Unmarshal([]byte(raw), allocation))
				require.Len(t, allocation.AllocatedGPUs[0], 1)
				require.Len(t, allocation.InitAllocatedGPUs[0], 3)
				visible := sets.New(allocation.VisibleGPUs...)
				require.Equal(t, 3, visible.Len())
				require.True(t, visible.HasAll(allocation.AllocatedGPUs[0]...))
				ni := framework.NewNodeInfo(pod)
				ni.SetNode(st.MakeNode().Name("node-1").Capacity(map[v1.ResourceName]string{"t-head.com/ppu": "4"}).Obj())
				busy := 0
				for _, dev := range plg.ledgerFromNodeInfo(ni).GetAllDevices() {
					if dev.GetAvailableResources() == 0 {
						busy++
					}
				}
				require.Equal(t, 3, busy)
			},
		},
	}

	for _, tt := range testCases {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			registeredPlugins := []tf.RegisterPluginFunc{
				tf.RegisterPluginAsExtensions(PPUName, newProxy, "PreFilter", "Filter", "PreScore", "Score", "Reserve"),
				tf.RegisterBindPlugin(defaultbinder.Name, defaultbinder.New),
				tf.RegisterQueueSortPlugin(queuesort.Name, queuesort.New),
			}
			client := fake.NewSimpleClientset()
			informerFactory := informers.NewSharedInformerFactory(client, 0)

			_, err := tf.NewFramework(context.Background(), registeredPlugins, "test",
				frameworkruntime.WithClientSet(client),
				frameworkruntime.WithInformerFactory(informerFactory),
				frameworkruntime.WithSnapshotSharedLister(cache.NewSnapshot(tt.existingPods, []*v1.Node{tt.node})),
			)
			informerFactory.Start(nil)
			informerFactory.WaitForCacheSync(nil)
			if err != nil {
				t.Fatalf("failed to create framework: %v", err)
			}
			client.CoreV1().Nodes().Create(ctx, tt.node, metav1.CreateOptions{})
			for _, pod := range tt.existingPods {
				client.CoreV1().Pods(pod.Namespace).Create(ctx, pod, metav1.CreateOptions{})
			}
			client.CoreV1().Pods(tt.toSchedulePod.Namespace).Create(ctx, tt.toSchedulePod, metav1.CreateOptions{})
			if tt.cm != nil {
				client.CoreV1().ConfigMaps(tt.cm.Namespace).Create(ctx, tt.cm, metav1.CreateOptions{})
			}

			ni := framework.NewNodeInfo(tt.existingPods...)
			ni.SetNode(tt.node)
			time.Sleep(time.Millisecond * 10)
			state := framework.NewCycleState()
			_, st := plg.PreFilter(ctx, state, tt.toSchedulePod, []fwk.NodeInfo{ni})
			require.Equal(t, st.IsSuccess(), true, "preFilter should be successful: %v", st.Message())
			st = plg.Filter(ctx, state, tt.toSchedulePod, ni)
			if tt.expectFilterFailed {
				require.Equal(t, !st.IsSuccess(), true, "filter should be unsuccessful but got: %v", st.Message())
				return
			}
			require.Equal(t, st.IsSuccess(), true, "filter should be successful: %v", st.Message())
			st = plg.PreScore(ctx, state, tt.toSchedulePod, []fwk.NodeInfo{ni})
			require.Equal(t, st.IsSuccess() || st.IsSkip(), true, "preScore should be successful: %v", st.Message())
			if !st.IsSkip() {
				_, st = plg.Score(ctx, state, tt.toSchedulePod, ni)
				require.Equal(t, st.IsSuccess(), true, "score should be successful: %v", st.Message())
			}
			st = plg.Reserve(ctx, state, tt.toSchedulePod, ni.Node().Name)
			require.Equal(t, st.IsSuccess(), true, "reserve should be successful: %v", st.Message())
			// Reserve only records the inflight allocation; PreBind is the phase
			// that persists the allocation annotations to the apiserver.
			st = plg.PreBind(ctx, state, tt.toSchedulePod, ni.Node().Name)
			require.Equal(t, st.IsSuccess(), true, "preBind should be successful: %v", st.Message())
			if tt.verifyResult != nil {
				// the allocation is persisted through pod annotation patches, read
				// the pod back from the fake apiserver to verify the result
				got, err := client.CoreV1().Pods(tt.toSchedulePod.Namespace).Get(ctx, tt.toSchedulePod.Name, metav1.GetOptions{})
				require.NoError(t, err)
				tt.verifyResult(t, got)
			}
		})
	}
}

const (
	testPPUModel      = "PPU-ZW810E"
	testPPUModelLabel = "t-head.com/ppu-model"
	testPPUCards      = 16
	testPPURequest    = 4
)

// testPPUPartitions are the only 4-card partitions declared for testPPUModel.
// They deliberately skip minor 0: a lowest-first allocation would hand out
// {0,1,2,3}, which is not a configured partition, so asserting the result is one
// of these two sets proves the topology table was actually consulted rather than
// the pod merely happening to land on whole cards.
var testPPUPartitions = [][]int{{4, 5, 6, 7}, {12, 13, 14, 15}}

func buildPPUTopologyConfigMap(t *testing.T) *v1.ConfigMap {
	t.Helper()
	table := GPUPartitionTable{}
	for _, minors := range testPPUPartitions {
		table[testPPURequest] = append(table[testPPURequest], GPUPartition{
			Minors:          minors,
			AllocationScore: 1,
		})
	}
	conf := DeviceConfig{
		GPU: &GPUConfig{
			ModelsToPartitionTable: map[string]GPUPartitionTable{testPPUModel: table},
		},
	}
	raw, err := json.Marshal(conf)
	require.NoError(t, err)
	return &v1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      DevicePluginsConfigName,
			Namespace: DevicePluginsConfigNamespace,
		},
		Data: map[string]string{DeviceManagerConfigKey: string(raw)},
	}
}

func makePPUNode() *v1.Node {
	return st.MakeNode().Name("ppu-node").
		Label(testPPUModelLabel, testPPUModel).
		Capacity(map[v1.ResourceName]string{"t-head.com/ppu": strconv.Itoa(testPPUCards)}).
		Obj()
}

func makePPUPod() *v1.Pod {
	return st.MakePod().Name("ppu-pod").Namespace("default").
		Containers([]v1.Container{{
			Resources: v1.ResourceRequirements{
				Requests: v1.ResourceList{"t-head.com/ppu": resource.MustParse(strconv.Itoa(testPPURequest))},
				Limits:   v1.ResourceList{"t-head.com/ppu": resource.MustParse(strconv.Itoa(testPPURequest))},
			},
		}}).Obj()
}

// schedulePPUPod drives the ppuscheduling plugin through the same extension points the
// scheduler would, then returns the pod read back from the fake apiserver so that
// the allocation annotations persisted by Reserve/PreBind can be asserted.
func schedulePPUPod(t *testing.T, cm *v1.ConfigMap) *v1.Pod {
	t.Helper()
	ctx := context.Background()

	metrics.InitMetrics()
	os.Setenv("TestEnv", "true")

	var plg *PPU
	newProxy := func(context context.Context, obj apiruntime.Object, handle fwk.Handle) (fwk.Plugin, error) {
		plgIns, err := New(context, obj, handle)
		if err != nil {
			return nil, err
		}
		plg = plgIns.(*PPU)
		return plgIns, nil
	}

	node := makePPUNode()
	pod := makePPUPod()

	registeredPlugins := []tf.RegisterPluginFunc{
		tf.RegisterPluginAsExtensions(PPUName, newProxy, "PreFilter", "Filter", "PreScore", "Score", "Reserve"),
		tf.RegisterBindPlugin(defaultbinder.Name, defaultbinder.New),
		tf.RegisterQueueSortPlugin(queuesort.Name, queuesort.New),
	}
	client := fake.NewSimpleClientset()
	informerFactory := informers.NewSharedInformerFactory(client, 0)

	_, err := tf.NewFramework(ctx, registeredPlugins, "test",
		frameworkruntime.WithClientSet(client),
		frameworkruntime.WithInformerFactory(informerFactory),
		frameworkruntime.WithSnapshotSharedLister(cache.NewSnapshot(nil, []*v1.Node{node})),
	)
	require.NoError(t, err, "failed to create framework")
	informerFactory.Start(nil)
	informerFactory.WaitForCacheSync(nil)

	_, err = client.CoreV1().Nodes().Create(ctx, node, metav1.CreateOptions{})
	require.NoError(t, err)
	_, err = client.CoreV1().Pods(pod.Namespace).Create(ctx, pod, metav1.CreateOptions{})
	require.NoError(t, err)
	if cm != nil {
		_, err = client.CoreV1().ConfigMaps(cm.Namespace).Create(ctx, cm, metav1.CreateOptions{})
		require.NoError(t, err)
	}

	ni := framework.NewNodeInfo()
	ni.SetNode(node)
	// the framework cache loads the topology ConfigMap through an informer, so give
	// it a moment to observe the object created above before PreFilter runs.
	time.Sleep(10 * time.Millisecond)

	state := framework.NewCycleState()
	_, status := plg.PreFilter(ctx, state, pod, []fwk.NodeInfo{ni})
	require.Truef(t, status.IsSuccess(), "PreFilter should succeed: %v", status.Message())

	status = plg.Filter(ctx, state, pod, ni)
	require.Truef(t, status.IsSuccess(), "Filter should succeed: %v", status.Message())

	status = plg.PreScore(ctx, state, pod, []fwk.NodeInfo{ni})
	require.Truef(t, status.IsSuccess() || status.IsSkip(), "PreScore should succeed or skip: %v", status.Message())
	if !status.IsSkip() {
		_, status = plg.Score(ctx, state, pod, ni)
		require.Truef(t, status.IsSuccess(), "Score should succeed: %v", status.Message())
	}

	status = plg.Reserve(ctx, state, pod, node.Name)
	require.Truef(t, status.IsSuccess(), "Reserve should succeed: %v", status.Message())

	// PreBind persists the allocation annotations to the apiserver
	status = plg.PreBind(ctx, state, pod, node.Name)
	require.Truef(t, status.IsSuccess(), "PreBind should succeed: %v", status.Message())

	got, err := client.CoreV1().Pods(pod.Namespace).Get(ctx, pod.Name, metav1.GetOptions{})
	require.NoError(t, err)
	return got
}

// requirePPUAnnotations asserts the ppuscheduling bookkeeping that must be present
// on a scheduled ppu pod regardless of whether topology allocation or the normal
// allocation path was taken: the gputopology allocation annotation holds exactly
// testPPURequest distinct card minors for container 0, all within the node's card
// range, and the visible set equals the allocated set. It returns the allocated
// device ids in ascending order.
func requirePPUAnnotations(t *testing.T, pod *v1.Pod) []string {
	t.Helper()

	allocation := &AllocationInfo{}
	raw, ok := pod.Annotations[GPUTopologyAllocationKey]
	require.Truef(t, ok, "expected annotation %v on pod, got %v", GPUTopologyAllocationKey, pod.Annotations)
	require.NoErrorf(t, json.Unmarshal([]byte(raw), allocation), "annotation %v=%v is not valid json", GPUTopologyAllocationKey, raw)
	require.False(t, allocation.Assigned, "allocation should not be marked assigned yet")

	minors := allocation.AllocatedGPUs[0]
	require.Lenf(t, minors, testPPURequest, "allocation should hold %v whole cards, got %v", testPPURequest, minors)

	devices := sets.New[string]()
	for _, dev := range minors {
		minor, err := strconv.Atoi(dev)
		require.NoErrorf(t, err, "device id %v in allocation is not an integer", dev)
		require.Lessf(t, minor, testPPUCards, "device %v is outside the node's %v cards", dev, testPPUCards)
		devices.Insert(dev)
	}
	require.Equalf(t, testPPURequest, devices.Len(), "allocated cards must be distinct devices: %v", minors)

	require.Equalf(t, "false", pod.Annotations[PPUAnnoAssignFlag],
		"%v should be false before the pod is really assigned", PPUAnnoAssignFlag)
	require.NotEmptyf(t, pod.Annotations[PPUAnnoAssumeTimeFlag],
		"%v should record the assume time", PPUAnnoAssumeTimeFlag)

	require.Equalf(t, devices, sets.New(allocation.VisibleGPUs...),
		"visible gpus %v must equal the allocated devices %v", allocation.VisibleGPUs, devices.UnsortedList())

	result := devices.UnsortedList()
	sort.Strings(result)
	return result
}

// TestPPUSchedulingBehavior covers the two scheduling paths a pod requesting
// t-head.com/ppu can take, and asserts that both leave the same ppuscheduling
// bookkeeping on the pod:
//
//  1. the ppu-topology-config ConfigMap is present, so allocation must honor one
//     of the configured partitions;
//  2. the ConfigMap is absent, so allocation must fall back to the normal
//     (non-topology) ppuscheduling path instead of failing the pod.
//
// Path 2 is the regression guard for the case where an environment has no ppu
// topology config deployed at all: before the fallback existed, PreFilter injected
// a BestEffort GPUPartitionSpec that forced tryAllocateByTopology, which then
// rejected the pod and left every ppu pod unschedulable.
func TestPPUSchedulingBehavior(t *testing.T) {
	t.Run("with topology config schedules by partition", func(t *testing.T) {
		pod := schedulePPUPod(t, buildPPUTopologyConfigMap(t))
		devices := requirePPUAnnotations(t, pod)

		minors := make([]int, 0, len(devices))
		for _, dev := range devices {
			minor, err := strconv.Atoi(dev)
			require.NoError(t, err)
			minors = append(minors, minor)
		}
		sort.Ints(minors)

		matched := false
		for _, partition := range testPPUPartitions {
			expected := append([]int(nil), partition...)
			sort.Ints(expected)
			if sets.New(minors...).Equal(sets.New(expected...)) {
				matched = true
				break
			}
		}
		require.Truef(t, matched,
			"allocated minors %v must be exactly one of the configured partitions %v", minors, testPPUPartitions)
	})

	t.Run("without topology config falls back to ppuscheduling default", func(t *testing.T) {
		pod := schedulePPUPod(t, nil)
		// the fallback path must still produce complete ppuscheduling bookkeeping; the
		// allocated devices are chosen by the normal binpack policy, so only the
		// whole-card and node-range invariants are asserted here.
		devices := requirePPUAnnotations(t, pod)
		require.Len(t, devices, testPPURequest)
	})
}

// makeHeterogeneousPPUPod builds a pod with two app containers requesting 1 and
// 3 ppu cards and one init container requesting 2 cards:
// totalCards = max(1+3, 2) = 4.
func makeHeterogeneousPPUPod() *v1.Pod {
	pod := st.MakePod().Name("test-pod").Namespace("default").Containers([]v1.Container{
		{Resources: v1.ResourceRequirements{
			Requests: v1.ResourceList{PPUResourceName: resource.MustParse("1")},
			Limits:   v1.ResourceList{PPUResourceName: resource.MustParse("1")},
		}},
		{Resources: v1.ResourceRequirements{
			Requests: v1.ResourceList{PPUResourceName: resource.MustParse("3")},
			Limits:   v1.ResourceList{PPUResourceName: resource.MustParse("3")},
		}},
	}).Obj()
	pod.Spec.InitContainers = []v1.Container{
		{Resources: v1.ResourceRequirements{
			Requests: v1.ResourceList{PPUResourceName: resource.MustParse("2")},
			Limits:   v1.ResourceList{PPUResourceName: resource.MustParse("2")},
		}},
	}
	return pod
}

// makeInitHeavyPPUPod builds a pod whose init container requests more cards
// (3) than the app sum (1): totalCards = max(1, 3) = 3.
func makeInitHeavyPPUPod() *v1.Pod {
	pod := st.MakePod().Name("test-pod").Namespace("default").Containers([]v1.Container{
		{Resources: v1.ResourceRequirements{
			Requests: v1.ResourceList{PPUResourceName: resource.MustParse("1")},
			Limits:   v1.ResourceList{PPUResourceName: resource.MustParse("1")},
		}},
	}).Obj()
	pod.Spec.InitContainers = []v1.Container{
		{Resources: v1.ResourceRequirements{
			Requests: v1.ResourceList{PPUResourceName: resource.MustParse("3")},
			Limits:   v1.ResourceList{PPUResourceName: resource.MustParse("3")},
		}},
	}
	return pod
}

func TestPPUPreFilterInitContainers(t *testing.T) {
	ppuPlugin := newTestPPUHandle(t)

	pod := makeHeterogeneousPPUPod()
	state := framework.NewCycleState()
	_, status := ppuPlugin.PreFilter(context.Background(), state, pod, nil)
	require.True(t, status.IsSuccess(), status.Message())
	ps, err := GetPPUPodState(state)
	require.NoError(t, err)
	assert.Equal(t, map[ContainerIndex]v1.ResourceList{
		0: {PPUResourceName: resource.MustParse("1")},
		1: {PPUResourceName: resource.MustParse("3")},
	}, ps.Request)
	assert.Equal(t, map[ContainerIndex]v1.ResourceList{
		0: {PPUResourceName: resource.MustParse("2")},
	}, ps.InitRequest)
	assert.Equal(t, 4, totalCards(ps))
	// the ppu requests auto-inject the BestEffort partition spec
	assert.NotNil(t, ps.GPURequirements)

	// init-only ppu pod must not be skipped
	initOnly := st.MakePod().Name("init-only").Namespace("default").
		Containers([]v1.Container{st.MakeContainer().Name("app").Obj()}).Obj()
	initOnly.Spec.InitContainers = pod.Spec.InitContainers
	state = framework.NewCycleState()
	_, status = ppuPlugin.PreFilter(context.Background(), state, initOnly, nil)
	require.True(t, status.IsSuccess(), status.Message())
	ps, err = GetPPUPodState(state)
	require.NoError(t, err)
	assert.Empty(t, ps.Request)
	assert.Equal(t, 2, totalCards(ps))
}

func TestPPUFilterInitCards(t *testing.T) {
	ppuPlugin := newTestPPUHandle(t)
	node := st.MakeNode().Name("test-node").
		Capacity(map[v1.ResourceName]string{PPUResourceName: "4"}).Obj()
	nodeInfo := framework.NewNodeInfo()
	nodeInfo.SetNode(node)
	pod := makeHeterogeneousPPUPod()

	// totalCards = max(1+1, 2) = 2 <= 4 free cards: feasible
	state := framework.NewCycleState()
	CreateAndSavePPUPodState(state, nil, map[ContainerIndex]v1.ResourceList{
		0: {PPUResourceName: resource.MustParse("1")},
		1: {PPUResourceName: resource.MustParse("1")},
	}, map[ContainerIndex]v1.ResourceList{
		0: {PPUResourceName: resource.MustParse("2")},
	})
	status := ppuPlugin.Filter(context.Background(), state, pod, nodeInfo)
	assert.True(t, status.IsSuccess(), status.Message())

	// init request of 5 cards exceeds the free cards although the app sum is 2
	state = framework.NewCycleState()
	CreateAndSavePPUPodState(state, nil, map[ContainerIndex]v1.ResourceList{
		0: {PPUResourceName: resource.MustParse("1")},
		1: {PPUResourceName: resource.MustParse("1")},
	}, map[ContainerIndex]v1.ResourceList{
		0: {PPUResourceName: resource.MustParse("5")},
	})
	status = ppuPlugin.Filter(context.Background(), state, pod, nodeInfo)
	assert.Equal(t, fwk.Unschedulable, status.Code())
	assert.Contains(t, status.Message(), ErrMsgNotEnoughDevices)
}

func TestBuildPodAnnotationsInit(t *testing.T) {
	pod := makeHeterogeneousPPUPod()
	podResource := &PodResource{
		AllocatedResources: map[ContainerIndex]ContainerAllocatedResources{
			0: {"0": 1},
			1: {"1": 1, "2": 1, "3": 1},
		},
		InitAllocatedResources: map[ContainerIndex]ContainerAllocatedResources{
			0: {"0": 1, "1": 1},
		},
	}
	annotations, err := buildPodAnnotations(pod, podResource)
	require.NoError(t, err)
	allocation := &AllocationInfo{}
	require.NoError(t, json.Unmarshal([]byte(annotations[GPUTopologyAllocationKey]), allocation))
	assert.Equal(t, TopologyGPUs{"0"}, allocation.AllocatedGPUs[0])
	assert.Equal(t, sets.New("1", "2", "3"), sets.New(allocation.AllocatedGPUs[1]...))
	assert.Equal(t, sets.New("0", "1"), sets.New(allocation.InitAllocatedGPUs[0]...))
	// visible set is the union of app and init cards, no duplicates
	assert.Equal(t, sets.New("0", "1", "2", "3"), sets.New(allocation.VisibleGPUs...))

	// app-only pod without init containers: the annotation must not carry the
	// initAllocatedGPUs field at all (behavior unchanged)
	appOnly := makePPUPod()
	appOnlyResource := &PodResource{
		AllocatedResources: map[ContainerIndex]ContainerAllocatedResources{
			0: {"0": 1, "1": 1, "2": 1, "3": 1},
		},
	}
	annotations, err = buildPodAnnotations(appOnly, appOnlyResource)
	require.NoError(t, err)
	assert.NotContains(t, annotations[GPUTopologyAllocationKey], "initAllocatedGPUs")
}
