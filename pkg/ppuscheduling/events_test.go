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
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v2"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func Test_parseDeviceConfigmap(t *testing.T) {
	type args struct {
		cm *v1.ConfigMap
	}
	testDeviceInfo := []DeviceInfo{{
		DeviceId:   "0",
		DeviceType: "gpu",
		Healthy:    false,
	}}
	d, _ := yaml.Marshal(testDeviceInfo)

	tests := []struct {
		name string
		args args
		want []DeviceId
	}{
		{
			name: "parse 0",
			want: []DeviceId{"0"},
			args: args{
				cm: &v1.ConfigMap{Data: map[string]string{
					"devices": string(d),
				}},
			},
		},
		{
			name: "parse 1",
			want: []DeviceId{"0"},
			args: args{
				cm: &v1.ConfigMap{Data: map[string]string{
					"devices": `- deviceId: "0"
  deviceType: gpu
  healthy: false`,
				}},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := parseDeviceConfigmap(tt.args.cm); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("parseDeviceConfigmap() = %v, want %v", got, tt.want)
			}
		})
	}
}

// Test_getPodResourceWithInit verifies the restart recovery of the init
// container allocations from the annotation and the union accounting when the
// ledger is rebuilt from the recovered PodResource.
func Test_getPodResourceWithInit(t *testing.T) {
	pod := &v1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "init-pod",
			Namespace: "default",
			UID:       "init-pod-uid",
			Annotations: map[string]string{
				GPUTopologyAllocationKey: `{"allocatedGPUs":{"0":["0"],"1":["1","2","3"]},"initAllocatedGPUs":{"0":["0","1"]},"visibleGPUs":["0","1","2","3"],"assigned":true}`,
			},
		},
	}
	pr := getPodResource(pod)
	require.NotNil(t, pr)
	assert.Equal(t, map[ContainerIndex]ContainerAllocatedResources{
		0: {"0": 1},
		1: {"1": 1, "2": 1, "3": 1},
	}, pr.AllocatedResources)
	assert.Equal(t, map[ContainerIndex]ContainerAllocatedResources{
		0: {"0": 1, "1": 1},
	}, pr.InitAllocatedResources)
	assert.Equal(t, map[DeviceId]int{"0": 1, "1": 1, "2": 1, "3": 1}, pr.DeviceResourceCount)

	// ledger rebuilt from the recovered resource charges the union of the cards
	ledger := NewNodeLedger()
	for _, dev := range wholeCardDevices(4) {
		ledger.AddDevices(dev)
	}
	ledger.AddAllocatedPodResources(*pr)
	devices := ledger.GetAllDevices()
	for _, id := range []DeviceId{"0", "1", "2", "3"} {
		assert.Equal(t, 1, devices[id].allocated, "card %v must be charged once after recovery", id)
		assert.Equal(t, map[string]float64{"default/init-pod": 1}, devices[id].GetPods())
	}

	// init-only allocation annotation is recovered as well
	initOnly := pod.DeepCopy()
	initOnly.Annotations[GPUTopologyAllocationKey] = `{"allocatedGPUs":{},"initAllocatedGPUs":{"0":["0","1"]},"visibleGPUs":["0","1"],"assigned":true}`
	pr = getPodResource(initOnly)
	require.NotNil(t, pr)
	assert.Empty(t, pr.AllocatedResources)
	assert.Equal(t, map[ContainerIndex]ContainerAllocatedResources{
		0: {"0": 1, "1": 1},
	}, pr.InitAllocatedResources)

	// annotation without any allocation is still ignored
	none := pod.DeepCopy()
	none.Annotations[GPUTopologyAllocationKey] = `{"allocatedGPUs":{},"visibleGPUs":[],"assigned":true}`
	assert.Nil(t, getPodResource(none))
}
