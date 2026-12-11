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
	"encoding/json"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler/framework"
	st "k8s.io/kubernetes/pkg/scheduler/testing"
)

func TestGetPodRequest(t *testing.T) {
	tests := []struct {
		name        string
		pod         *v1.Pod
		want        map[ContainerIndex]v1.ResourceList
		expectError bool
	}{
		{
			name: "pod with no GPU resources",
			pod: st.MakePod().Container("container1").
				Req(map[v1.ResourceName]string{
					v1.ResourceCPU:    "1",
					v1.ResourceMemory: "1Gi",
				}).Obj(),
			want: map[ContainerIndex]v1.ResourceList{},
		},
		{
			name: "pod with t-head.com/ppu resource",
			pod: st.MakePod().Container("container1").
				Lim(map[v1.ResourceName]string{
					"t-head.com/ppu": "2",
				}).Obj(),
			// whole-card model: no conversion, the request is already a card count
			want: map[ContainerIndex]v1.ResourceList{
				1: {
					"t-head.com/ppu": resource.MustParse("2"),
				},
			},
		},
		{
			name: "pod with t-head.com/ppu resource of req and limit",
			pod: st.MakePod().Containers([]v1.Container{
				st.MakeContainer().Name("container1").Resources(map[v1.ResourceName]string{"t-head.com/ppu": "1"}).Obj(),
			}).Obj(),
			want: map[ContainerIndex]v1.ResourceList{
				0: {
					"t-head.com/ppu": resource.MustParse("1"),
				},
			},
		},
		{
			name: "pod with non-ppu gpu resources is ignored",
			pod: st.MakePod().Container("container1").
				Lim(map[v1.ResourceName]string{
					"nvidia.com/gpu": "1",
				}).Obj(),
			want: map[ContainerIndex]v1.ResourceList{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := GetPodRequest(tt.pod)

			if tt.expectError {
				assert.Error(t, err)
				return
			}

			assert.NoError(t, err)

			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("GetPodRequest() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestSumPodRequest(t *testing.T) {
	tests := []struct {
		name     string
		req      map[ContainerIndex]v1.ResourceList
		expected map[v1.ResourceName]int
	}{
		{
			name:     "empty request",
			req:      map[ContainerIndex]v1.ResourceList{},
			expected: map[v1.ResourceName]int{},
		},
		{
			name: "single container with GPU resources",
			req: map[ContainerIndex]v1.ResourceList{
				1: {
					"t-head.com/ppu": resource.MustParse("10"),
				},
			},
			expected: map[v1.ResourceName]int{
				"t-head.com/ppu": 10,
			},
		},
		{
			name: "multiple containers with same GPU resources",
			req: map[ContainerIndex]v1.ResourceList{
				1: {
					"t-head.com/ppu": resource.MustParse("10"),
				},
				2: {
					"t-head.com/ppu": resource.MustParse("5"),
				},
			},
			expected: map[v1.ResourceName]int{
				"t-head.com/ppu": 15,
			},
		},
		{
			name: "multiple containers summed into one resource",
			req: map[ContainerIndex]v1.ResourceList{
				1: {
					"t-head.com/ppu": resource.MustParse("10"),
				},
				2: {
					"t-head.com/ppu": resource.MustParse("50"),
				},
			},
			expected: map[v1.ResourceName]int{
				"t-head.com/ppu": 60,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := SumPodRequest(tt.req)
			if diff := cmp.Diff(tt.expected, result); diff != "" {
				t.Errorf("SumPodRequest() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestGetContainerRequestsByResource(t *testing.T) {
	tests := []struct {
		name         string
		req          map[ContainerIndex]v1.ResourceList
		resourceName v1.ResourceName
		expected     map[ContainerIndex]int
	}{
		{
			name:         "empty request",
			req:          map[ContainerIndex]v1.ResourceList{},
			resourceName: "t-head.com/ppu",
			expected:     map[ContainerIndex]int{},
		},
		{
			name: "single container with requested resource",
			req: map[ContainerIndex]v1.ResourceList{
				1: {
					"t-head.com/ppu": resource.MustParse("10"),
				},
			},
			resourceName: "t-head.com/ppu",
			expected: map[ContainerIndex]int{
				1: 10,
			},
		},
		{
			name: "multiple containers with requested resource",
			req: map[ContainerIndex]v1.ResourceList{
				1: {
					"t-head.com/ppu": resource.MustParse("10"),
				},
				2: {
					"t-head.com/ppu": resource.MustParse("5"),
				},
			},
			resourceName: "t-head.com/ppu",
			expected: map[ContainerIndex]int{
				1: 10,
				2: 5,
			},
		},
		{
			name: "multiple containers with ppu",
			req: map[ContainerIndex]v1.ResourceList{
				1: {
					"t-head.com/ppu": resource.MustParse("10"),
				},
				2: {
					"t-head.com/ppu": resource.MustParse("50"),
				},
			},
			resourceName: "t-head.com/ppu",
			expected: map[ContainerIndex]int{
				1: 10,
				2: 50,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := GetContainerRequestsByResource(tt.req, tt.resourceName)
			if diff := cmp.Diff(tt.expected, result); diff != "" {
				t.Errorf("GetContainerRequestsByResource() mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

func TestPPUPodStateClone(t *testing.T) {
	state := &PPUPodState{
		Skip: true,
		Request: map[ContainerIndex]v1.ResourceList{
			1: {
				"t-head.com/ppu": resource.MustParse("2"),
			},
		},
		InitRequest: map[ContainerIndex]v1.ResourceList{
			0: {
				"t-head.com/ppu": resource.MustParse("1"),
			},
		},
	}

	cloned := state.Clone()
	gps, ok := cloned.(*PPUPodState)
	assert.True(t, ok)
	assert.Equal(t, state.Skip, gps.Skip)
	assert.Equal(t, state.Request, gps.Request)
	assert.Equal(t, state.InitRequest, gps.InitRequest)

	// the clone must be an independent copy: mutating it never leaks back
	assert.NotSame(t, state, gps)
	gps.Skip = false
	gps.Request[1][PPUResourceName] = resource.MustParse("8")
	delete(gps.InitRequest, 0)
	assert.True(t, state.Skip)
	origReq := state.Request[1][PPUResourceName]
	assert.Equal(t, int64(2), origReq.Value())
	assert.Len(t, state.InitRequest, 1)
}

// TestCycleStatePPUPodStateCloneIsolation verifies that cloning the CycleState
// gives the dry-run an independent PPUPodState copy.
func TestCycleStatePPUPodStateCloneIsolation(t *testing.T) {
	state := framework.NewCycleState()
	CreateAndSavePPUPodState(state, nil,
		map[ContainerIndex]v1.ResourceList{
			0: {PPUResourceName: resource.MustParse("2")},
		},
		map[ContainerIndex]v1.ResourceList{
			0: {PPUResourceName: resource.MustParse("1")},
		})

	clonedState := state.Clone()
	clonedPodState, err := GetPPUPodState(clonedState)
	assert.NoError(t, err)
	original, err := GetPPUPodState(state)
	assert.NoError(t, err)
	assert.NotSame(t, original, clonedPodState)

	clonedPodState.Request[0][PPUResourceName] = resource.MustParse("4")
	delete(clonedPodState.InitRequest, 0)

	origPodReq := original.Request[0][PPUResourceName]
	assert.Equal(t, int64(2), origPodReq.Value())
	assert.Len(t, original.InitRequest, 1)
}

func TestGetPodStateKey(t *testing.T) {
	key := GetPodStateKey()
	assert.Equal(t, fwk.StateKey("ppuscheduling/podstate"), key)
}

func TestNodeCardCount(t *testing.T) {
	tests := []struct {
		name     string
		capacity v1.ResourceList
		expected int64
	}{
		{
			name:     "empty capacity",
			capacity: v1.ResourceList{},
			expected: 0,
		},
		{
			name: "ppu is used directly",
			capacity: v1.ResourceList{
				PPUResourceName: resource.MustParse("8"),
			},
			expected: 8,
		},
		{
			name: "non-ppu resource is not a card count source",
			capacity: v1.ResourceList{
				"example.com/gpu-count": resource.MustParse("8"),
			},
			expected: 0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.expected, NodeCardCount(tt.capacity))
		})
	}
}

func TestMustGetPodRequestsSum(t *testing.T) {
	pod := st.MakePod().Container("container1").
		Lim(map[v1.ResourceName]string{
			"t-head.com/ppu": "2",
		}).Container("container2").
		Lim(map[v1.ResourceName]string{
			"t-head.com/ppu": "1",
		}).Obj()

	result := MustGetPodRequestsSum(pod)
	expected := map[v1.ResourceName]int{
		"t-head.com/ppu": 3,
	}

	if diff := cmp.Diff(expected, result); diff != "" {
		t.Errorf("MustGetPodRequestsSum() mismatch (-want +got):\n%s", diff)
	}
}

func TestMustGetPodRequest(t *testing.T) {
	pod := st.MakePod().Container("container1").
		Lim(map[v1.ResourceName]string{
			"t-head.com/ppu": "2",
		}).Obj()

	result := MustGetPodRequest(pod)
	expected := map[ContainerIndex]v1.ResourceList{
		1: {
			"t-head.com/ppu": resource.MustParse("2"),
		},
	}

	if diff := cmp.Diff(expected, result); diff != "" {
		t.Errorf("MustGetPodRequest() mismatch (-want +got):\n%s", diff)
	}
}

func TestGetDeviceConfig(t *testing.T) {
	// Test with valid configMap
	validConfig := DeviceConfig{
		GPU: &GPUConfig{
			ModelsToPartitionTable: map[string]GPUPartitionTable{
				"A100": {
					2: []GPUPartition{
						{
							Minors:      []int{0, 1},
							GPULinkType: GPUNVLink,
							RingBusBandwidth: resource.NewQuantity(
								100, resource.DecimalSI),
							AllocationScore: 10,
						},
					},
				},
			},
		},
	}
	validConfigData, _ := json.Marshal(validConfig)

	validConfigMap := &v1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: DevicePluginsConfigNamespace,
			Name:      DevicePluginsConfigName,
		},
		Data: map[string]string{
			DeviceManagerConfigKey: string(validConfigData),
		},
	}

	config, err := GetDeviceConfig(validConfigMap)
	assert.NoError(t, err)
	assert.NotNil(t, config)
	assert.NotNil(t, config.GPU)
	table := config.GPU.ModelsToPartitionTable["A100"]
	assert.Len(t, table, 1)
	assert.Len(t, table[2], 1)
	assert.Equal(t, []int{0, 1}, table[2][0].Minors)
	assert.Equal(t, GPUNVLink, table[2][0].GPULinkType)
	assert.Equal(t, 10, table[2][0].AllocationScore)

	// Test with configMap missing DeviceManagerConfigKey
	invalidConfigMap := &v1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: DevicePluginsConfigNamespace,
			Name:      DevicePluginsConfigName,
		},
		Data: map[string]string{
			"other-key": "other-value",
		},
	}

	config, err = GetDeviceConfig(invalidConfigMap)
	assert.Error(t, err)
	assert.Nil(t, config)
	assert.Contains(t, err.Error(), "not found DeviceManagerConf")

	// Test with invalid JSON data
	invalidJSONConfigMap := &v1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: DevicePluginsConfigNamespace,
			Name:      DevicePluginsConfigName,
		},
		Data: map[string]string{
			DeviceManagerConfigKey: "invalid-json",
		},
	}

	config, err = GetDeviceConfig(invalidJSONConfigMap)
	assert.Error(t, err)
	assert.Nil(t, config)
	assert.Contains(t, err.Error(), "unmarshal DeviceManagerConf failed")
}

func TestHashMinors(t *testing.T) {
	tests := []struct {
		name     string
		minors   []int
		expected int
	}{
		{
			name:     "empty minors",
			minors:   []int{},
			expected: 0,
		},
		{
			name:     "single minor",
			minors:   []int{0},
			expected: 1,
		},
		{
			name:     "multiple minors",
			minors:   []int{0, 1, 2},
			expected: 7,
		},
		{
			name:     "non-sequential minors",
			minors:   []int{1, 3, 5},
			expected: 42,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := hashMinors(tt.minors)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestGetGPUPartitionIndexer(t *testing.T) {
	// Test with valid partition table
	table := GPUPartitionTable{
		2: []GPUPartition{
			{
				Minors:          []int{0, 1},
				AllocationScore: 10,
			},
			{
				Minors:          []int{2, 3},
				AllocationScore: 5,
			},
		},
		4: []GPUPartition{
			{
				Minors:          []int{0, 1, 2, 3},
				AllocationScore: 15,
			},
		},
	}

	indexer := GetGPUPartitionIndexer(table)
	assert.NotNil(t, indexer)
	assert.Len(t, indexer, 2)
	assert.Len(t, indexer[2], 2)
	assert.Len(t, indexer[4], 1)

	// Check if partitions are sorted by allocation score
	assert.Equal(t, 5, indexer[2][0].AllocationScore)
	assert.Equal(t, 10, indexer[2][1].AllocationScore)

	// Test with nil table
	indexer = GetGPUPartitionIndexer(nil)
	assert.Nil(t, indexer)
}

func TestGetGPUPartitionSpec(t *testing.T) {
	// Test with valid annotation
	specData := GPUPartitionSpec{
		AllocatePolicy:   GPUPartitionAllocatePolicyRestricted,
		RingBusBandwidth: resource.NewQuantity(100, resource.DecimalSI),
	}
	specJSON, _ := json.Marshal(specData)

	annotations := map[string]string{
		"t-head.com/ppu-partition-spec": string(specJSON),
	}

	spec, err := GetGPUPartitionSpec(annotations)
	assert.NoError(t, err)
	assert.NotNil(t, spec)
	assert.Equal(t, GPUPartitionAllocatePolicyRestricted, spec.AllocatePolicy)
	assert.Equal(t, spec.RingBusBandwidth.Value(), int64(100))

	// Test with no annotation
	spec, err = GetGPUPartitionSpec(map[string]string{})
	assert.NoError(t, err)
	assert.Nil(t, spec)

	// Test with invalid JSON
	invalidAnnotations := map[string]string{
		"t-head.com/ppu-partition-spec": "invalid-json",
	}

	spec, err = GetGPUPartitionSpec(invalidAnnotations)
	assert.Error(t, err)
	assert.Nil(t, spec)

	// Test with empty policy (should default to BestEffort)
	specDataEmptyPolicy := GPUPartitionSpec{
		RingBusBandwidth: resource.NewQuantity(100, resource.DecimalSI),
	}
	specJSONEmptyPolicy, _ := json.Marshal(specDataEmptyPolicy)

	annotationsEmptyPolicy := map[string]string{
		"t-head.com/ppu-partition-spec": string(specJSONEmptyPolicy),
	}

	spec, err = GetGPUPartitionSpec(annotationsEmptyPolicy)
	assert.NoError(t, err)
	assert.NotNil(t, spec)
	assert.Equal(t, GPUPartitionAllocatePolicyBestEffort, spec.AllocatePolicy)
}

func TestGetGPUPartitionModelFromNode(t *testing.T) {
	// Test with t-head.com/ppu-name label
	nodeWithPpuName := &v1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{
				"t-head.com/ppu-name":  "A100",
				"t-head.com/ppu-model": "V100",
			},
		},
	}

	model := GetGPUPartitionModelFromNode(nodeWithPpuName)
	assert.Equal(t, "A100", model)

	// Test with only t-head.com/ppu-model label
	nodeWithGpuModel := &v1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{
				"t-head.com/ppu-model": "V100",
			},
		},
	}

	model = GetGPUPartitionModelFromNode(nodeWithGpuModel)
	assert.Equal(t, "V100", model)

	// Test with no relevant labels
	nodeWithoutLabels := &v1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{
				"other-label": "other-value",
			},
		},
	}

	model = GetGPUPartitionModelFromNode(nodeWithoutLabels)
	assert.Equal(t, "", model)
}

func TestGetPodInitRequest(t *testing.T) {
	pod := st.MakePod().Containers([]v1.Container{
		st.MakeContainer().Name("app-1").Resources(map[v1.ResourceName]string{"t-head.com/ppu": "1"}).Obj(),
	}).Obj()
	pod.Spec.InitContainers = []v1.Container{
		st.MakeContainer().Name("init-1").Resources(map[v1.ResourceName]string{"t-head.com/ppu": "2"}).Obj(),
		st.MakeContainer().Name("init-2").Obj(), // no ppu request
	}

	got, err := GetPodInitRequest(pod)
	assert.NoError(t, err)
	expected := map[ContainerIndex]v1.ResourceList{
		0: {"t-head.com/ppu": resource.MustParse("2")},
	}
	if diff := cmp.Diff(expected, got); diff != "" {
		t.Errorf("GetPodInitRequest() mismatch (-want +got):\n%s", diff)
	}

	// app requests keep their own independent index space
	appExpected := map[ContainerIndex]v1.ResourceList{
		0: {"t-head.com/ppu": resource.MustParse("1")},
	}
	if diff := cmp.Diff(appExpected, MustGetPodRequest(pod)); diff != "" {
		t.Errorf("GetPodRequest() with init containers mismatch (-want +got):\n%s", diff)
	}

	// pod without init containers yields empty init requests
	got, err = GetPodInitRequest(st.MakePod().Obj())
	assert.NoError(t, err)
	assert.Empty(t, got)
}

func TestTotalCards(t *testing.T) {
	ppu := func(n string) v1.ResourceList {
		return v1.ResourceList{PPUResourceName: resource.MustParse(n)}
	}
	tests := []struct {
		name  string
		state *PPUPodState
		want  int
	}{
		{
			name:  "empty state",
			state: &PPUPodState{},
			want:  0,
		},
		{
			name: "app-only pod sums the concurrent containers",
			state: &PPUPodState{Request: map[ContainerIndex]v1.ResourceList{
				0: ppu("1"), 1: ppu("3"),
			}},
			want: 4,
		},
		{
			name: "init reuses cards: max(sumApp=4, maxInit=2) = 4",
			state: &PPUPodState{
				Request:     map[ContainerIndex]v1.ResourceList{0: ppu("1"), 1: ppu("3")},
				InitRequest: map[ContainerIndex]v1.ResourceList{0: ppu("2")},
			},
			want: 4,
		},
		{
			name: "init request larger than app sum",
			state: &PPUPodState{
				Request:     map[ContainerIndex]v1.ResourceList{0: ppu("1")},
				InitRequest: map[ContainerIndex]v1.ResourceList{0: ppu("3")},
			},
			want: 3,
		},
		{
			name: "multiple init containers take max, not sum",
			state: &PPUPodState{
				Request:     map[ContainerIndex]v1.ResourceList{0: ppu("1")},
				InitRequest: map[ContainerIndex]v1.ResourceList{0: ppu("2"), 1: ppu("3")},
			},
			want: 3,
		},
		{
			name: "init-only pod",
			state: &PPUPodState{
				InitRequest: map[ContainerIndex]v1.ResourceList{0: ppu("2")},
			},
			want: 2,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, totalCards(tt.state))
		})
	}
}

func TestMustGetPodRequestsSumWithInit(t *testing.T) {
	// init request larger than the app sum dominates the effective request
	pod := st.MakePod().Containers([]v1.Container{
		st.MakeContainer().Name("app-1").Resources(map[v1.ResourceName]string{"t-head.com/ppu": "1"}).Obj(),
	}).Obj()
	pod.Spec.InitContainers = []v1.Container{
		st.MakeContainer().Name("init-1").Resources(map[v1.ResourceName]string{"t-head.com/ppu": "2"}).Obj(),
	}
	expected := map[v1.ResourceName]int{"t-head.com/ppu": 2}
	if diff := cmp.Diff(expected, MustGetPodRequestsSum(pod)); diff != "" {
		t.Errorf("MustGetPodRequestsSum() mismatch (-want +got):\n%s", diff)
	}

	// init-only pod is still a ppu pod
	initOnly := st.MakePod().Containers([]v1.Container{st.MakeContainer().Name("app-1").Obj()}).Obj()
	initOnly.Spec.InitContainers = pod.Spec.InitContainers
	if diff := cmp.Diff(expected, MustGetPodRequestsSum(initOnly)); diff != "" {
		t.Errorf("MustGetPodRequestsSum() init-only mismatch (-want +got):\n%s", diff)
	}
	assert.True(t, hasPPURequest(MustGetPodRequestsSum(initOnly)))
}
