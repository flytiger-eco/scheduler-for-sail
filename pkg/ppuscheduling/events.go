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
	"fmt"

	"gopkg.in/yaml.v2"

	v1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
)

// addPod charges the pod's committed whole-card allocation (parsed from its
// annotation) to the given ledger. It is only used by the PreFilterExtensions
// AddPod on the cycle-state ledger during preemption simulations; there is no
// informer-driven live ledger anymore.
func addPod(pod *v1.Pod, getNodeLedger func(nodeName string) *NodeLedger) {
	podFullName := fmt.Sprintf("%v/%v", pod.Namespace, pod.Name)
	// if pod is not requested target resources,skip it
	if !hasPPURequest(MustGetPodRequestsSum(pod)) {
		return
	}
	// if node name is null,skip it
	if pod.Spec.NodeName == "" {
		return
	}
	// if pod is completed,skip it
	if IsCompletedPod(pod) {
		return
	}
	// if not found allocation,skip to handle it
	podResource := getPodResource(pod)
	if podResource == nil {
		klog.V(6).Infof("not found allocation in the pod(%v) annotation,skip to handle it", podFullName)
		return
	}
	ledger := getNodeLedger(pod.Spec.NodeName)
	if !ledger.PodResourceIsCached(podResource.PodUID) {
		ledger.AddAllocatedPodResources(*podResource)
	}
}

// removePod releases the pod's whole-card allocation from the given ledger.
// It is only used by the PreFilterExtensions RemovePod on the cycle-state
// ledger during preemption simulations.
func removePod(pod *v1.Pod, getNodeLedger func(nodeName string) *NodeLedger) {
	podFullName := fmt.Sprintf("%v/%v", pod.Namespace, pod.Name)
	// if pod is not a pod that we care about,skip to handle it
	if !hasPPURequest(MustGetPodRequestsSum(pod)) {
		klog.V(6).Infof("pod %v has no resources request,skip to free using devices of it", podFullName)
		return
	}
	nodeName := pod.Spec.NodeName
	if nodeName == "" {
		klog.V(6).Infof("node name of pod %v is null,skip to free using devices", podFullName)
		return
	}
	ledger := getNodeLedger(nodeName)
	if ledger.PodResourceIsCached(pod.UID) {
		ledger.RemoveAllocatedPodResources(pod.UID)
	}
}

func parseDeviceConfigmap(cm *v1.ConfigMap) []DeviceId {
	if cm == nil {
		return []DeviceId{}
	}
	unhealthyGPUs := []DeviceId{}
	devicesStatus := []DeviceInfo{}
	err := yaml.Unmarshal([]byte(cm.Data["devices"]), &devicesStatus)
	if err == nil {
		for _, d := range devicesStatus {
			if !d.Healthy {
				unhealthyGPUs = append(unhealthyGPUs, DeviceId(d.DeviceId))
			}
		}
	} else {
		klog.ErrorS(err, "failed to parse device info from configmap", "ConfigMap", cm.Name)
	}
	return unhealthyGPUs
}

// DeviceInfo is one device entry of the <node>-device-status ConfigMap.
type DeviceInfo struct {
	DeviceId   string `yaml:"deviceId"`
	DeviceType string `yaml:"deviceType"`
	Healthy    bool   `yaml:"healthy"`
}

// getPodResource recovers the whole-card allocation (app and init containers)
// from the pod annotation so the ledger can be rebuilt from the scheduler
// snapshot (including after a scheduler restart). The ledger charges the union
// of the app and init cards.
func getPodResource(pod *v1.Pod) *PodResource {
	val := pod.Annotations[GPUTopologyAllocationKey]
	if val == "" {
		return nil
	}
	var info AllocationInfo
	if err := json.Unmarshal([]byte(val), &info); err != nil {
		klog.Errorf("failed to parse allocation from pod(%v) annotation: %v", pod.Name, err)
		return nil
	}
	deviceResourceCount := map[DeviceId]int{}
	allocated := map[ContainerIndex]ContainerAllocatedResources{}
	for ci, minors := range info.AllocatedGPUs {
		car := map[DeviceId]int{}
		for _, minor := range minors {
			deviceResourceCount[DeviceId(minor)] = 1
			car[DeviceId(minor)] = 1
		}
		allocated[ContainerIndex(ci)] = car
	}
	initAllocated := map[ContainerIndex]ContainerAllocatedResources{}
	for ci, minors := range info.InitAllocatedGPUs {
		car := map[DeviceId]int{}
		for _, minor := range minors {
			deviceResourceCount[DeviceId(minor)] = 1
			car[DeviceId(minor)] = 1
		}
		initAllocated[ContainerIndex(ci)] = car
	}
	if len(allocated) == 0 && len(initAllocated) == 0 {
		return nil
	}
	return &PodResource{
		PodUID:                 pod.UID,
		PodName:                pod.Name,
		PodNamespace:           pod.Namespace,
		DeviceResourceCount:    deviceResourceCount,
		AllocatedResources:     allocated,
		InitAllocatedResources: initAllocated,
	}
}

// buildNodeDevices builds one whole-card device (1 unit) per GPU card of the node.
func buildNodeDevices(node *v1.Node, unhealthyGPUs []DeviceId) []*Device {
	totalGPU := NodeCardCount(node.Status.Capacity)
	if totalGPU == 0 {
		klog.Infof("gpu card count is 0 of node %v,skip to handle it", node.Name)
		return nil
	}
	devices := []*Device{}
	for i := int64(0); i < totalGPU; i++ {
		totalResources := 1
		unhealthyUnits := 0
		for _, id := range unhealthyGPUs {
			if id == DeviceId(fmt.Sprint(i)) {
				unhealthyUnits = totalResources
				break
			}
		}
		devices = append(devices, NewDevice(DeviceId(fmt.Sprintf("%v", i)), totalResources, unhealthyUnits))
	}
	klog.V(3).Infof("node: %v,total gpu: %v", node.Name, totalGPU)
	return devices
}
