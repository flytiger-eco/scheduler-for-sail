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
	"sort"
	"strings"
	"sync"

	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	apitypes "k8s.io/apimachinery/pkg/types"
	v1 "k8s.io/client-go/listers/core/v1"
	"k8s.io/klog/v2"
	fwk "k8s.io/kube-scheduler/framework"
)

// Device is one whole PPU card in the node ledger. total/unhealthy/allocated
// are whole-card unit counts (total is 1 for a real card).
type Device struct {
	id        DeviceId
	total     int
	unhealthy int
	allocated int
	pods      map[string]float64
}

func NewDevice(id DeviceId, totalResources, unhealthyResources int) *Device {
	return &Device{
		id:        id,
		total:     totalResources,
		unhealthy: unhealthyResources,
		allocated: 0,
		pods:      map[string]float64{},
	}
}

func (d *Device) Clone() *Device {
	pods := map[string]float64{}
	for podName, count := range d.pods {
		pods[podName] = count
	}
	return &Device{
		id:        d.id,
		total:     d.total,
		unhealthy: d.unhealthy,
		allocated: d.allocated,
		pods:      pods,
	}
}

func (d *Device) GetId() DeviceId {
	return d.id
}

func (d *Device) GetTotal() int {
	return d.total
}

func (d *Device) SetUnhealthyResources(unhealthy int) {
	d.unhealthy = unhealthy
}

func (d *Device) GetAvailableResources() int {
	available := d.total - d.unhealthy - d.allocated
	if available < 0 {
		available = 0
	}
	return available
}

func (d *Device) GetPods() map[string]float64 {
	return d.pods
}

func (d *Device) setAllocatedResources(allocated int) {
	d.allocated = allocated
}

func (d *Device) AddPods(pods map[string]float64) {
	d.pods = pods
}

// NodeLedger is the per-node whole-card ppu ledger: the device set plus the
// allocations assumed for every pod on the node.
type NodeLedger struct {
	allocatedPodResources map[apitypes.UID]*PodResource
	deviceResources       map[DeviceId]*Device
	lock                  *sync.RWMutex
}

func NewNodeLedger() *NodeLedger {
	return &NodeLedger{
		allocatedPodResources: map[apitypes.UID]*PodResource{},
		deviceResources:       map[DeviceId]*Device{},
		lock:                  new(sync.RWMutex),
	}
}

// NodeLedger is stored directly in the scheduler CycleState as fwk.StateData:
// the framework clones the CycleState for preemption dry-runs, and Clone must
// return an independent deep copy so simulated add/remove adjustments never
// leak into the real scheduling cycle's ledger.
var _ fwk.StateData = &NodeLedger{}

// Clone implements fwk.StateData with a deep copy of the ledger.
func (nr *NodeLedger) Clone() fwk.StateData {
	return nr.deepClone()
}

// deepClone returns an independent copy of the ledger with its own lock, pod
// allocations and device set.
func (nr *NodeLedger) deepClone() *NodeLedger {
	nr.lock.RLock()
	defer nr.lock.RUnlock()
	c := &NodeLedger{
		allocatedPodResources: map[apitypes.UID]*PodResource{},
		deviceResources:       map[DeviceId]*Device{},
		lock:                  new(sync.RWMutex),
	}
	for uid, pr := range nr.allocatedPodResources {
		c.allocatedPodResources[uid] = pr.Clone()
	}
	for devId, dev := range nr.deviceResources {
		c.deviceResources[devId] = dev.Clone()
	}
	return c
}

func (nr *NodeLedger) AddAllocatedPodResources(podResources ...PodResource) {
	nr.lock.Lock()
	defer nr.lock.Unlock()
	for _, podResource := range podResources {
		p := podResource
		nr.completePodResource(&p)
		nr.allocatedPodResources[p.PodUID] = &p
	}
}

func (nr *NodeLedger) RemoveAllocatedPodResources(podUID apitypes.UID) {
	nr.lock.Lock()
	defer nr.lock.Unlock()
	delete(nr.allocatedPodResources, podUID)
}

func (nr *NodeLedger) GetAllocatedPodResource(podUID apitypes.UID) *PodResource {
	nr.lock.RLock()
	defer nr.lock.RUnlock()
	p, ok := nr.allocatedPodResources[podUID]
	if !ok {
		return nil
	}
	return p.Clone()
}

func (nr *NodeLedger) PodResourceIsCached(podUID apitypes.UID) bool {
	nr.lock.RLock()
	defer nr.lock.RUnlock()
	_, ok := nr.allocatedPodResources[podUID]
	return ok
}

func (nr *NodeLedger) DeviceSize() int {
	nr.lock.RLock()
	defer nr.lock.RUnlock()
	return len(nr.deviceResources)
}

func (nr *NodeLedger) DeviceIsExisted(devId DeviceId) bool {
	nr.lock.RLock()
	defer nr.lock.RUnlock()
	_, ok := nr.deviceResources[devId]
	return ok
}

func (nr *NodeLedger) AddDevices(devices ...*Device) {
	nr.lock.Lock()
	defer nr.lock.Unlock()
	for _, dev := range devices {
		nr.deviceResources[dev.GetId()] = dev
	}
	for _, p := range nr.allocatedPodResources {
		nr.completePodResource(p)
	}
}

func (nr *NodeLedger) ResetDevices(devices ...*Device) {
	nr.lock.Lock()
	defer nr.lock.Unlock()
	nr.deviceResources = map[DeviceId]*Device{}
	for _, dev := range devices {
		nr.deviceResources[dev.GetId()] = dev
	}
	for _, p := range nr.allocatedPodResources {
		nr.completePodResource(p)
	}
}

func (nr *NodeLedger) GetAllDevices() map[DeviceId]*Device {
	nr.lock.RLock()
	defer nr.lock.RUnlock()
	devices := map[DeviceId]*Device{}
	for _, dev := range nr.deviceResources {
		devices[dev.GetId()] = dev.Clone()
	}
	nr.completeAllocatedResources(devices)
	return devices
}

func (nr *NodeLedger) CheckAndCleanInvaildPods(lister v1.PodLister) {
	nr.lock.Lock()
	defer nr.lock.Unlock()
	for _, podResource := range nr.allocatedPodResources {
		_, err := lister.Pods(podResource.PodNamespace).Get(podResource.PodName)
		if k8serrors.IsNotFound(err) {
			klog.Warningf("%v/%v is not found in client-go cache,we will remove it from the node ledger", podResource.PodNamespace, podResource.PodName)
			delete(nr.allocatedPodResources, podResource.PodUID)
		}
	}
}

// completeAllocatedResources charges every assumed pod allocation to the
// devices. A pod occupies the union (peak) of its app and init container
// allocations: init containers run sequentially and may reuse the app
// containers' cards, so a card shared by several containers of the same pod is
// charged only once (one whole unit per card), never summed per container.
// Distinct pods on the same card still add up.
func (nr *NodeLedger) completeAllocatedResources(devices map[DeviceId]*Device) {
	allocatedResources := map[DeviceId]int{}
	podShares := map[DeviceId]map[string]float64{}
	for _, p := range nr.allocatedPodResources {
		podFullName := fmt.Sprintf("%v/%v", p.PodNamespace, p.PodName)
		// per-pod peak occupancy of each card across app and init containers
		podUnits := map[DeviceId]int{}
		for _, containers := range []map[ContainerIndex]ContainerAllocatedResources{p.AllocatedResources, p.InitAllocatedResources} {
			for _, containerAllocatedResources := range containers {
				for devId, resources := range containerAllocatedResources {
					if resources > podUnits[devId] {
						podUnits[devId] = resources
					}
				}
			}
		}
		for devId, resources := range podUnits {
			t := p.DeviceResourceCount[devId]
			if t == 0 {
				klog.Warningf("not found device id %v in pod(%v/%v) resource deviceResourceCount", devId, p.PodNamespace, p.PodName)
				continue
			}
			if nr.deviceResources[devId] == nil {
				klog.Warningf("not found device %v in current device set,may node device resources are not added", devId)
				continue
			}
			allocatedResources[devId] += resources
			if podShares[devId] == nil {
				podShares[devId] = map[string]float64{}
			}
			podShares[devId][podFullName] += float64(resources) / float64(t)
		}
	}
	for devId, resources := range allocatedResources {
		if devices[devId] == nil {
			continue
		}
		devices[devId].setAllocatedResources(resources)
	}
	for devId, pods := range podShares {
		if devices[devId] == nil {
			continue
		}
		devices[devId].AddPods(pods)
	}
}

func (nr *NodeLedger) String() string {
	// no need to add lock,GetAllDevices has been added
	devices := nr.GetAllDevices()
	ids := make([]DeviceId, 0, len(devices))
	for id := range devices {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	infos := make([]string, 0, len(ids))
	for _, id := range ids {
		dev := devices[id]
		infos = append(infos, fmt.Sprintf("{id:%v total:%v unhealthy:%v allocated:%v pods:%v}",
			id, dev.total, dev.unhealthy, dev.allocated, dev.GetPods()))
	}
	return strings.Join(infos, ",")
}

// make sure every pod resource has field DeviceResourceCount
func (nr *NodeLedger) completePodResource(p *PodResource) {
	if len(p.DeviceResourceCount) != 0 {
		return
	}
	total := map[DeviceId]int{}
	for _, containers := range []map[ContainerIndex]ContainerAllocatedResources{p.AllocatedResources, p.InitAllocatedResources} {
		for _, containerAllocatedResources := range containers {
			for devId := range GetContainerResources(containerAllocatedResources) {
				dev, ok := nr.deviceResources[devId]
				if !ok {
					klog.Errorf("found device id %v in pod resources(%v/%v),but not found it in current device set", devId, p.PodNamespace, p.PodName)
					continue
				}
				total[devId] = dev.GetTotal()
			}
		}
	}
	p.DeviceResourceCount = total
}

type ContainerAllocatedResources map[DeviceId]int

// GetContainerResources returns the whole-card units allocated per device.
func GetContainerResources(c ContainerAllocatedResources) map[DeviceId]int {
	result := map[DeviceId]int{}
	for deviceId, resources := range c {
		result[deviceId] = resources
	}
	return result
}

type PodResource struct {
	PodUID              apitypes.UID
	PodName             string
	PodNamespace        string
	DeviceResourceCount map[DeviceId]int
	AllocatedResources  map[ContainerIndex]ContainerAllocatedResources
	// InitAllocatedResources holds the allocations of the init containers
	// (Spec.InitContainers indexes). Init containers run sequentially and may
	// reuse the app containers' cards, so the ledger charges the union (peak)
	// of both maps, never their sum.
	InitAllocatedResources map[ContainerIndex]ContainerAllocatedResources
}

func (p *PodResource) Clone() *PodResource {
	deviceResourceCount := map[DeviceId]int{}
	for devId, count := range p.DeviceResourceCount {
		deviceResourceCount[devId] = count
	}
	cloneContainers := func(containers map[ContainerIndex]ContainerAllocatedResources) map[ContainerIndex]ContainerAllocatedResources {
		cloned := map[ContainerIndex]ContainerAllocatedResources{}
		for containerIndex, allocatedResources := range containers {
			containerAllocatedResources := ContainerAllocatedResources{}
			for devId, resources := range allocatedResources {
				containerAllocatedResources[devId] = resources
			}
			cloned[containerIndex] = containerAllocatedResources
		}
		return cloned
	}
	return &PodResource{
		PodUID:                 p.PodUID,
		PodName:                p.PodName,
		PodNamespace:           p.PodNamespace,
		DeviceResourceCount:    deviceResourceCount,
		AllocatedResources:     cloneContainers(p.AllocatedResources),
		InitAllocatedResources: cloneContainers(p.InitAllocatedResources),
	}
}

// AllocatedResourcesToString serializes the whole-card allocation as
// map[ContainerIndex]map[DeviceId]int for logging. When init containers hold
// allocations too, both maps are serialized under allocated/initAllocated.
func (p *PodResource) AllocatedResourcesToString() string {
	if len(p.AllocatedResources) == 0 && len(p.InitAllocatedResources) == 0 {
		return ""
	}
	serialize := func(containers map[ContainerIndex]ContainerAllocatedResources) map[ContainerIndex]map[DeviceId]int {
		allocation := map[ContainerIndex]map[DeviceId]int{}
		for containerIndex, containerResources := range containers {
			containerAllocation := map[DeviceId]int{}
			for devId, resources := range containerResources {
				containerAllocation[devId] = resources
			}
			allocation[containerIndex] = containerAllocation
		}
		return allocation
	}
	var obj interface{} = serialize(p.AllocatedResources)
	if len(p.InitAllocatedResources) != 0 {
		obj = map[string]interface{}{
			"allocated":     serialize(p.AllocatedResources),
			"initAllocated": serialize(p.InitAllocatedResources),
		}
	}
	d, err := json.Marshal(obj)
	if err != nil {
		klog.Errorf("failed to marshal pod(%v/%v) allocation: %v", p.PodNamespace, p.PodName, err)
		return ""
	}
	return string(d)
}
