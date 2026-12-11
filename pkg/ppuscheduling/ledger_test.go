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
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	apitypes "k8s.io/apimachinery/pkg/types"
)

func TestNewNodeLedger(t *testing.T) {
	ledger := NewNodeLedger()

	assert.NotNil(t, ledger)
	assert.NotNil(t, ledger.allocatedPodResources)
	assert.NotNil(t, ledger.deviceResources)
	assert.NotNil(t, ledger.lock)
	assert.Empty(t, ledger.allocatedPodResources)
	assert.Empty(t, ledger.deviceResources)
}

func TestNodeLedgerClone(t *testing.T) {
	ledger := NewNodeLedger()

	// 添加一些数据
	podResource := PodResource{
		PodUID:       apitypes.UID("pod-uid-1"),
		PodName:      "test-pod",
		PodNamespace: "default",
		DeviceResourceCount: map[DeviceId]int{
			"device-1": 100,
		},
		AllocatedResources: map[ContainerIndex]ContainerAllocatedResources{},
	}
	ledger.AddAllocatedPodResources(podResource)

	device := NewDevice("device-1", 100, 10)
	ledger.AddDevices(device)

	// 克隆账本
	clonedLedger := ledger.deepClone()

	assert.NotNil(t, clonedLedger)
	assert.False(t, ledger == clonedLedger) // 确保是不同的实例

	// fwk.StateData 克隆同样返回独立的深拷贝
	stateDataClone, ok := ledger.Clone().(*NodeLedger)
	assert.True(t, ok)
	assert.False(t, ledger == stateDataClone)
	assert.True(t, stateDataClone.PodResourceIsCached(apitypes.UID("pod-uid-1")))

	// 验证数据被正确克隆
	assert.True(t, clonedLedger.PodResourceIsCached(apitypes.UID("pod-uid-1")))
	assert.True(t, clonedLedger.DeviceIsExisted("device-1"))

	// 修改原账本不应该影响克隆的账本
	ledger.RemoveAllocatedPodResources(apitypes.UID("pod-uid-1"))
	assert.True(t, clonedLedger.PodResourceIsCached(apitypes.UID("pod-uid-1")))
}

func TestNodeLedgerAddAllocatedPodResources(t *testing.T) {
	ledger := NewNodeLedger()

	podResource := PodResource{
		PodUID:       apitypes.UID("pod-uid-1"),
		PodName:      "test-pod",
		PodNamespace: "default",
		DeviceResourceCount: map[DeviceId]int{
			"device-1": 100,
		},
		AllocatedResources: map[ContainerIndex]ContainerAllocatedResources{},
	}

	ledger.AddAllocatedPodResources(podResource)

	assert.True(t, ledger.PodResourceIsCached(apitypes.UID("pod-uid-1")))
}

func TestNodeLedgerRemoveAllocatedPodResources(t *testing.T) {
	ledger := NewNodeLedger()

	podResource := PodResource{
		PodUID:       apitypes.UID("pod-uid-1"),
		PodName:      "test-pod",
		PodNamespace: "default",
		DeviceResourceCount: map[DeviceId]int{
			"device-1": 100,
		},
		AllocatedResources: map[ContainerIndex]ContainerAllocatedResources{},
	}

	ledger.AddAllocatedPodResources(podResource)
	assert.True(t, ledger.PodResourceIsCached(apitypes.UID("pod-uid-1")))

	ledger.RemoveAllocatedPodResources(apitypes.UID("pod-uid-1"))
	assert.False(t, ledger.PodResourceIsCached(apitypes.UID("pod-uid-1")))
}

func TestNodeLedgerGetAllocatedPodResource(t *testing.T) {
	ledger := NewNodeLedger()

	podResource := PodResource{
		PodUID:       apitypes.UID("pod-uid-1"),
		PodName:      "test-pod",
		PodNamespace: "default",
		DeviceResourceCount: map[DeviceId]int{
			"device-1": 100,
		},
		AllocatedResources: map[ContainerIndex]ContainerAllocatedResources{},
	}

	ledger.AddAllocatedPodResources(podResource)

	// 获取存在的Pod资源
	retrieved := ledger.GetAllocatedPodResource(apitypes.UID("pod-uid-1"))
	assert.NotNil(t, retrieved)
	assert.Equal(t, podResource.PodUID, retrieved.PodUID)
	assert.Equal(t, podResource.PodName, retrieved.PodName)

	// 获取不存在的Pod资源
	nonExistent := ledger.GetAllocatedPodResource(apitypes.UID("non-existent"))
	assert.Nil(t, nonExistent)
}

func TestNodeLedgerPodResourceIsCached(t *testing.T) {
	ledger := NewNodeLedger()

	// 检查不存在的Pod资源
	assert.False(t, ledger.PodResourceIsCached(apitypes.UID("pod-uid-1")))

	// 添加Pod资源
	podResource := PodResource{
		PodUID:       apitypes.UID("pod-uid-1"),
		PodName:      "test-pod",
		PodNamespace: "default",
		DeviceResourceCount: map[DeviceId]int{
			"device-1": 100,
		},
		AllocatedResources: map[ContainerIndex]ContainerAllocatedResources{},
	}
	ledger.AddAllocatedPodResources(podResource)

	// 检查存在的Pod资源
	assert.True(t, ledger.PodResourceIsCached(apitypes.UID("pod-uid-1")))
}

func TestNodeLedgerDeviceSize(t *testing.T) {
	ledger := NewNodeLedger()

	// 检查空设备列表
	assert.Equal(t, 0, ledger.DeviceSize())

	// 添加设备
	device1 := NewDevice("device-1", 100, 10)
	device2 := NewDevice("device-2", 200, 20)
	ledger.AddDevices(device1, device2)

	// 检查设备数量
	assert.Equal(t, 2, ledger.DeviceSize())
}

func TestNodeLedgerDeviceIsExisted(t *testing.T) {
	ledger := NewNodeLedger()

	// 检查不存在的设备
	assert.False(t, ledger.DeviceIsExisted("device-1"))

	// 添加设备
	device := NewDevice("device-1", 100, 10)
	ledger.AddDevices(device)

	// 检查存在的设备
	assert.True(t, ledger.DeviceIsExisted("device-1"))
}

func TestNodeLedgerAddDevices(t *testing.T) {
	ledger := NewNodeLedger()

	device1 := NewDevice("device-1", 100, 10)
	device2 := NewDevice("device-2", 200, 20)

	ledger.AddDevices(device1, device2)

	assert.True(t, ledger.DeviceIsExisted("device-1"))
	assert.True(t, ledger.DeviceIsExisted("device-2"))
}

func TestNodeLedgerResetDevices(t *testing.T) {
	ledger := NewNodeLedger()

	// 添加初始设备
	device1 := NewDevice("device-1", 100, 10)
	ledger.AddDevices(device1)
	assert.True(t, ledger.DeviceIsExisted("device-1"))

	// 重置设备
	device2 := NewDevice("device-2", 200, 20)
	device3 := NewDevice("device-3", 300, 30)
	ledger.ResetDevices(device2, device3)

	assert.False(t, ledger.DeviceIsExisted("device-1"))
	assert.True(t, ledger.DeviceIsExisted("device-2"))
	assert.True(t, ledger.DeviceIsExisted("device-3"))
}

func TestNodeLedgerGetAllDevices(t *testing.T) {
	ledger := NewNodeLedger()

	// 获取空设备列表
	devices := ledger.GetAllDevices()
	assert.Empty(t, devices)

	// 添加设备
	device1 := NewDevice("device-1", 100, 10)
	device2 := NewDevice("device-2", 200, 20)
	ledger.AddDevices(device1, device2)

	// 获取所有设备
	devices = ledger.GetAllDevices()
	assert.Len(t, devices, 2)
	assert.Contains(t, devices, DeviceId("device-1"))
	assert.Contains(t, devices, DeviceId("device-2"))

	// 验证返回的是克隆的设备
	assert.False(t, device1 == devices["device-1"])
	assert.Equal(t, device1.GetId(), devices["device-1"].GetId())
}

func Test_completeAllocatedResources(t *testing.T) {
	testCases := []struct {
		Name            string
		Total           int
		ExpectAllocated int
		Device          *Device
		AllocatedPods   []PodResource
	}{
		{
			Name:   "none id resource for total 31",
			Total:  31,
			Device: NewDevice("1", 31, 0),
			AllocatedPods: []PodResource{
				{
					PodUID:              "pod1",
					DeviceResourceCount: map[DeviceId]int{"1": 31},
					AllocatedResources: map[ContainerIndex]ContainerAllocatedResources{
						0: {"1": 27},
					},
				},
			},
		},
		{
			Name:            "none id resource for total 31",
			Total:           31,
			ExpectAllocated: 27,
			Device:          NewDevice("1", 31, 0),
			AllocatedPods: []PodResource{
				{
					PodUID:              "pod1",
					PodName:             "pod1",
					DeviceResourceCount: map[DeviceId]int{"1": 31},
					AllocatedResources: map[ContainerIndex]ContainerAllocatedResources{
						0: {"1": 9},
					},
				},
				{
					PodUID:              "pod2",
					PodName:             "pod2",
					DeviceResourceCount: map[DeviceId]int{"1": 31},
					AllocatedResources: map[ContainerIndex]ContainerAllocatedResources{
						0: {"1": 9},
					},
				},
				{
					PodUID:              "pod3",
					PodName:             "pod3",
					DeviceResourceCount: map[DeviceId]int{"1": 31},
					AllocatedResources: map[ContainerIndex]ContainerAllocatedResources{
						0: {"1": 9},
					},
				},
			},
		},
		{
			Name:   "none id resource for total 127",
			Total:  127,
			Device: NewDevice("1", 127, 0),
			AllocatedPods: []PodResource{
				{
					PodUID:              "pod1",
					DeviceResourceCount: map[DeviceId]int{"1": 127},
					AllocatedResources: map[ContainerIndex]ContainerAllocatedResources{
						0: {"1": 27},
					},
				},
			},
		},
	}

	for _, c := range testCases {
		t.Run(c.Name, func(tt *testing.T) {
			if len(c.AllocatedPods) == 1 {
				for i := 1; i <= c.Total; i++ {
					ledger := NewNodeLedger()
					ledger.AddDevices(c.Device)
					c.AllocatedPods[0].AllocatedResources[0]["1"] = i
					ledger.AddAllocatedPodResources(c.AllocatedPods...)
					ledger.completeAllocatedResources(map[DeviceId]*Device{c.Device.id: c.Device})
					assert.Equal(tt, i, ledger.deviceResources[c.Device.id].allocated)
				}
				for i := 1; i <= c.Total; i++ {
					ledger := NewNodeLedger()
					ledger.AddDevices(c.Device)
					c.AllocatedPods[0].PodName = "pod1"
					c.AllocatedPods[0].AllocatedResources[0]["1"] = 1
					for j := i - 1; j > 0; j-- {
						newPod := c.AllocatedPods[0].Clone()
						newPod.PodUID = apitypes.UID(fmt.Sprintf("pod%v", i-j+1))
						newPod.PodName = fmt.Sprintf("pod%v", i-j+1)
						c.AllocatedPods = append(c.AllocatedPods, *newPod)
					}
					ledger.AddAllocatedPodResources(c.AllocatedPods...)
					ledger.completeAllocatedResources(map[DeviceId]*Device{c.Device.id: c.Device})
					assert.Equal(tt, i, ledger.deviceResources[c.Device.id].allocated)
				}
			} else {
				ledger := NewNodeLedger()
				ledger.AddDevices(c.Device)
				ledger.AddAllocatedPodResources(c.AllocatedPods...)
				ledger.completeAllocatedResources(map[DeviceId]*Device{c.Device.id: c.Device})
				assert.Equal(tt, c.ExpectAllocated, ledger.deviceResources[c.Device.id].allocated)
			}
		})
	}
}

func TestNewDevice(t *testing.T) {
	deviceId := DeviceId("gpu-1")
	totalResources := 100
	unhealthyResources := 10

	device := NewDevice(deviceId, totalResources, unhealthyResources)

	assert.NotNil(t, device)
	assert.Equal(t, deviceId, device.GetId())
	assert.Equal(t, totalResources, device.GetTotal())
	assert.Equal(t, unhealthyResources, device.unhealthy)
	assert.NotNil(t, device.allocated)
	assert.NotNil(t, device.pods)
	assert.Empty(t, device.pods)
}

func TestDeviceClone(t *testing.T) {
	deviceId := DeviceId("gpu-1")
	totalResources := 100
	unhealthyResources := 10

	device := NewDevice(deviceId, totalResources, unhealthyResources)

	// 添加一些Pod
	device.pods["pod1"] = 0.5
	device.pods["pod2"] = 0.3

	clonedDevice := device.Clone()

	assert.Equal(t, device.id, clonedDevice.id)
	assert.Equal(t, device.total, clonedDevice.total)
	assert.Equal(t, device.unhealthy, clonedDevice.unhealthy)
	assert.Equal(t, device.allocated, clonedDevice.allocated)
	assert.Equal(t, device.pods, clonedDevice.pods)

	// 修改克隆设备不应该影响原设备
	clonedDevice.pods["pod3"] = 0.2
	assert.Len(t, device.pods, 2)
	assert.Len(t, clonedDevice.pods, 3)
}

func TestDeviceGetId(t *testing.T) {
	deviceId := DeviceId("gpu-1")
	device := NewDevice(deviceId, 100, 10)

	assert.Equal(t, deviceId, device.GetId())
}

func TestDeviceGetTotal(t *testing.T) {
	totalResources := 100
	device := NewDevice("gpu-1", totalResources, 10)

	assert.Equal(t, totalResources, device.GetTotal())
}

func TestDeviceSetUnhealthyResources(t *testing.T) {
	device := NewDevice("gpu-1", 100, 0)
	unhealthyResources := 20

	device.SetUnhealthyResources(unhealthyResources)

	assert.Equal(t, unhealthyResources, device.unhealthy)
}

func TestDeviceGetAvailableResources(t *testing.T) {
	totalResources := 100
	unhealthyResources := 10
	allocatedResources := 30

	device := NewDevice("gpu-1", totalResources, unhealthyResources)
	device.allocated = allocatedResources

	availableResources := device.GetAvailableResources()

	// 可用资源 = 总资源 - 不健康资源 - 已分配资源
	// 100 - 10 - 30 = 60
	assert.Equal(t, 60, availableResources)
}

func TestDeviceGetPods(t *testing.T) {
	device := NewDevice("gpu-1", 100, 10)

	// 添加一些Pod
	device.pods["pod1"] = 0.5
	device.pods["pod2"] = 0.3

	pods := device.GetPods()

	assert.Equal(t, device.pods, pods)
	assert.Len(t, pods, 2)
	assert.Equal(t, 0.5, pods["pod1"])
	assert.Equal(t, 0.3, pods["pod2"])
}

func TestDeviceSetAllocatedResources(t *testing.T) {
	device := NewDevice("gpu-1", 100, 10)
	allocatedResources := 50

	device.setAllocatedResources(allocatedResources)

	assert.Equal(t, allocatedResources, device.allocated)
}

func TestDeviceAddPods(t *testing.T) {
	device := NewDevice("gpu-1", 100, 10)

	pods := map[string]float64{
		"pod1": 0.5,
		"pod2": 0.3,
	}

	device.AddPods(pods)

	assert.Equal(t, pods, device.pods)
	assert.Len(t, device.pods, 2)
}

func TestGetContainerResources(t *testing.T) {
	// 测试空的 ContainerAllocatedResources
	emptyResources := make(ContainerAllocatedResources)
	resources := GetContainerResources(emptyResources)
	assert.Empty(t, resources)

	// 测试有资源的情况
	cardResources := ContainerAllocatedResources{
		"device-1": 50,
		"device-2": 30,
	}

	resources = GetContainerResources(cardResources)
	assert.Len(t, resources, 2)
	assert.Contains(t, resources, DeviceId("device-1"))
	assert.Contains(t, resources, DeviceId("device-2"))
	assert.Equal(t, 50, resources["device-1"])
	assert.Equal(t, 30, resources["device-2"])
}

func TestPodResourceClone(t *testing.T) {
	original := &PodResource{
		PodUID:       apitypes.UID("pod-uid-1"),
		PodName:      "test-pod",
		PodNamespace: "default",
		DeviceResourceCount: map[DeviceId]int{
			"device-1": 100,
			"device-2": 50,
		},
		AllocatedResources: map[ContainerIndex]ContainerAllocatedResources{
			0: {
				"device-1": 30,
				"device-2": 20,
			},
		},
	}

	cloned := original.Clone()

	assert.Equal(t, original.PodUID, cloned.PodUID)
	assert.Equal(t, original.PodName, cloned.PodName)
	assert.Equal(t, original.PodNamespace, cloned.PodNamespace)
	assert.Equal(t, original.DeviceResourceCount, cloned.DeviceResourceCount)
	assert.Equal(t, len(original.AllocatedResources), len(cloned.AllocatedResources))

	// 验证克隆是独立的
	cloned.PodName = "modified-pod"
	assert.NotEqual(t, original.PodName, cloned.PodName)

	cloned.DeviceResourceCount["device-3"] = 75
	assert.Len(t, original.DeviceResourceCount, 2)
	assert.Len(t, cloned.DeviceResourceCount, 3)
}

func TestPodResourceAllocatedResourcesToString(t *testing.T) {
	// 测试整卡整数序列化
	wholeCardPodResource := &PodResource{
		AllocatedResources: map[ContainerIndex]ContainerAllocatedResources{
			0: {
				"device-1": 50,
				"device-2": 30,
			},
		},
	}

	result := wholeCardPodResource.AllocatedResourcesToString()
	assert.NotEmpty(t, result)
	assert.Contains(t, result, "50")
	assert.Contains(t, result, "30")

	// 测试空的情况
	emptyPodResource := &PodResource{}
	result = emptyPodResource.AllocatedResourcesToString()
	assert.Equal(t, "", result)
}

// Test_completeAllocatedResourcesInitReuse verifies the union (peak)
// accounting: cards shared by the init and app containers of the same pod are
// charged one whole unit each, never summed per container, and the pod's share
// of each card is 1 (whole-card exclusive).
func Test_completeAllocatedResourcesInitReuse(t *testing.T) {
	ledger := NewNodeLedger()
	for _, dev := range wholeCardDevices(4) {
		ledger.AddDevices(dev)
	}
	ledger.AddAllocatedPodResources(PodResource{
		PodUID:       "pod1",
		PodName:      "pod1",
		PodNamespace: "default",
		AllocatedResources: map[ContainerIndex]ContainerAllocatedResources{
			0: {"0": 1},
			1: {"1": 1, "2": 1, "3": 1},
		},
		InitAllocatedResources: map[ContainerIndex]ContainerAllocatedResources{
			0: {"0": 1, "1": 1},
		},
	})
	devices := ledger.GetAllDevices()
	for _, id := range []DeviceId{"0", "1", "2", "3"} {
		// union: 4 cards occupied, not 6 (per-container sum would double count)
		assert.Equal(t, 1, devices[id].allocated, "card %v", id)
		assert.Equal(t, 0, devices[id].GetAvailableResources())
		assert.Equal(t, map[string]float64{"default/pod1": 1}, devices[id].GetPods())
	}

	// a different pod on the same card still adds up across pods
	ledger.AddAllocatedPodResources(PodResource{
		PodUID:       "pod2",
		PodName:      "pod2",
		PodNamespace: "default",
		AllocatedResources: map[ContainerIndex]ContainerAllocatedResources{
			0: {"0": 1},
		},
	})
	devices = ledger.GetAllDevices()
	assert.Equal(t, 2, devices["0"].allocated)
	assert.Equal(t, map[string]float64{"default/pod1": 1, "default/pod2": 1}, devices["0"].GetPods())
}

// Test_completePodResourceInitOnly verifies DeviceResourceCount completion and
// accounting for a pod whose allocation lives only in init containers.
func Test_completePodResourceInitOnly(t *testing.T) {
	ledger := NewNodeLedger()
	for _, dev := range wholeCardDevices(4) {
		ledger.AddDevices(dev)
	}
	p := PodResource{
		PodUID:       "init-pod",
		PodName:      "init-pod",
		PodNamespace: "default",
		InitAllocatedResources: map[ContainerIndex]ContainerAllocatedResources{
			0: {"2": 1, "3": 1},
		},
	}
	ledger.AddAllocatedPodResources(p)
	cached := ledger.GetAllocatedPodResource("init-pod")
	assert.Equal(t, map[DeviceId]int{"2": 1, "3": 1}, cached.DeviceResourceCount)
	devices := ledger.GetAllDevices()
	assert.Equal(t, 0, devices["0"].allocated)
	assert.Equal(t, 1, devices["2"].allocated)
	assert.Equal(t, 1, devices["3"].allocated)
	assert.Equal(t, map[string]float64{"default/init-pod": 1}, devices["2"].GetPods())
}

// TestPodResourceCloneInit verifies the init allocations are deep-cloned.
func TestPodResourceCloneInit(t *testing.T) {
	original := &PodResource{
		PodUID: "pod-uid-1",
		AllocatedResources: map[ContainerIndex]ContainerAllocatedResources{
			0: {"0": 1},
		},
		InitAllocatedResources: map[ContainerIndex]ContainerAllocatedResources{
			0: {"0": 1, "1": 1},
		},
	}
	cloned := original.Clone()
	assert.Equal(t, original.InitAllocatedResources, cloned.InitAllocatedResources)
	cloned.InitAllocatedResources[0]["2"] = 1
	assert.Len(t, original.InitAllocatedResources[0], 2)
	assert.Len(t, cloned.InitAllocatedResources[0], 3)
}
