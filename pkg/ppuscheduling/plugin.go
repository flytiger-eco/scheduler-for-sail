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
	"fmt"
	"strings"
	"sync"
	"time"

	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	apiruntime "k8s.io/apimachinery/pkg/runtime"
	apitypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/retry"
	"k8s.io/klog/v2"

	fwk "k8s.io/kube-scheduler/framework"
	frameworkruntime "k8s.io/kubernetes/pkg/scheduler/framework/runtime"
)

// Name of this plugin.
const PPUName = "ppuscheduling"

const (
	// LabelNodeScheduleStrategy selects the node-level placement strategy:
	// binpack prefers nodes with fewer free cards, spread prefers nodes with
	// more free cards. Defaults to binpack when absent.
	LabelNodeScheduleStrategy = "node.gpu.placement"

	StrategyBinpack = "binpack"
	StrategySpread  = "spread"

	// ErrPPUUnSupportAlgorithm defines the error message of unsupporting strategy
	ErrPPUUnSupportAlgorithm = "ppuscheduling does not support this algorithm,only support algorithm: [binpack, spread]"
	// ErrMsgNotEnoughDevices defines the error message of node has enough devices to allocate
	ErrMsgNotEnoughDevices = "node(s) didn't have enough device resources to allocate"
)

// PPU implements whole-card PPU allocation with partition-topology awareness.
// Card occupancy is rebuilt per scheduling cycle from the scheduler snapshot
// (committed allocation annotations) plus the inflight table (assumed pods),
// without any intermediate policy/engine layer.
type PPU struct {
	handle fwk.Handle
	args   PPUArgs

	// inflight records the whole-card allocations of assumed pods, keyed by
	// pod UID, from Reserve until the informer confirms the committed
	// allocation annotation on the pod (or the pod is deleted / Unreserve
	// rolls the assumption back). It mirrors the scheduler cache's
	// assume→confirm lifecycle: a successful PreBind patch only persists the
	// annotation on the apiserver, the snapshot may still carry the
	// pre-annotation assumed pod, so the record must survive until the
	// informer delivers the annotated object. It is a small per-instance
	// table holding only this profile's assumed pods: committed occupancy
	// comes from the scheduler snapshot annotations, so multiple profiles
	// never share a live ledger.
	inflightLock sync.Mutex
	inflight     map[apitypes.UID]PodResource

	topoLock sync.RWMutex
	ppuTopo  map[string]GPUPartitionIndexer
}

// PPUArgs holds the args that are used to configure the plugin.
type PPUArgs struct {
	// Strategy is the default node-level placement strategy (binpack or
	// spread). A node can override it with the node.gpu.placement label.
	Strategy string `json:"strategy,omitempty"`
}

// New initializes a new plugin and returns it.
func New(context context.Context, obj apiruntime.Object, handle fwk.Handle) (fwk.Plugin, error) {
	klog.Infof("start to create ppuscheduling plugin")
	ppuscheduling := &PPU{
		args:     PPUArgs{},
		inflight: map[apitypes.UID]PodResource{},
	}
	if obj != nil {
		unknownObj, ok := obj.(*apiruntime.Unknown)
		if !ok {
			return nil, fmt.Errorf("want args to be of type *runtime.Unknown, got %T", obj)
		}
		if err := frameworkruntime.DecodeInto(unknownObj, &ppuscheduling.args); err != nil {
			return nil, err
		}
	}
	if err := validatePPUArgs(ppuscheduling.args); err != nil {
		return nil, err
	}
	klog.Infof("succeed to validate ppuscheduling args: %+v", ppuscheduling.args)
	ppuscheduling.handle = handle
	if err := ppuscheduling.Init(); err != nil {
		return nil, err
	}
	ppuscheduling.registerInformers()
	klog.Info("succeed to create ppuscheduling plugin")
	return ppuscheduling, nil
}

var _ fwk.PreFilterPlugin = &PPU{}
var _ fwk.FilterPlugin = &PPU{}
var _ fwk.PreScorePlugin = &PPU{}
var _ fwk.ScorePlugin = &PPU{}
var _ fwk.ReservePlugin = &PPU{}
var _ fwk.PreBindPlugin = &PPU{}

// Name returns name of the plugin. It is used in logs, etc.
func (g *PPU) Name() string {
	return PPUName
}

// Init bootstraps the partition topology cache. Committed pod occupancy needs
// no recovery here: it is rebuilt from the scheduler snapshot annotations on
// every scheduling cycle, so a restart recovers it automatically.
func (g *PPU) Init() error {
	cm, err := g.handle.SharedInformerFactory().Core().V1().ConfigMaps().Lister().
		ConfigMaps(DevicePluginsConfigNamespace).Get(DevicePluginsConfigName)
	if err == nil {
		g.addOrUpdateDeviceConfig(cm)
	}
	return nil
}

// setInflight records the assumed whole-card allocation of a pod at Reserve
// time. It is memory-only: no apiserver write happens here. The record lives
// until the informer confirms the committed annotation (or the pod is deleted
// / Unreserve rolls the assumption back).
func (g *PPU) setInflight(uid apitypes.UID, pr PodResource) {
	g.inflightLock.Lock()
	defer g.inflightLock.Unlock()
	if g.inflight == nil {
		g.inflight = map[apitypes.UID]PodResource{}
	}
	g.inflight[uid] = pr
}

// getInflight returns a copy of the assumed allocation of the pod, or nil when
// the pod has no inflight record.
func (g *PPU) getInflight(uid apitypes.UID) *PodResource {
	g.inflightLock.Lock()
	defer g.inflightLock.Unlock()
	pr, ok := g.inflight[uid]
	if !ok {
		return nil
	}
	return pr.Clone()
}

// deleteInflight drops the assumed allocation once the informer confirmed the
// committed annotation on the pod, the pod was deleted, or Unreserve rolled
// the assumption back. It reports whether a record was actually removed.
func (g *PPU) deleteInflight(uid apitypes.UID) bool {
	g.inflightLock.Lock()
	defer g.inflightLock.Unlock()
	_, ok := g.inflight[uid]
	delete(g.inflight, uid)
	return ok
}

// getNodeLedger returns the cycle-state ledger snapshot of the node when
// present (it may include PreFilterExtensions add/remove effects), otherwise a
// ledger rebuilt from the scheduler snapshot NodeInfo plus the inflight table.
// Preemption dry-runs (especially the PodGroup PodGroupPostFilter, which re-runs
// the group algorithm with fresh CycleStates) remove victims only from the
// scheduler snapshot, so the scheduling view of card occupancy has to come
// from nodeInfo.GetPods().
func (g *PPU) getNodeLedger(state fwk.CycleState, nodeInfo fwk.NodeInfo) (*NodeLedger, error) {
	node := nodeInfo.Node()
	if node == nil {
		return nil, fmt.Errorf("node not found,it may be deleted")
	}
	if ledger, err := readNodeLedger(state, node.Name); err == nil && ledger != nil {
		return ledger, nil
	}
	return g.ledgerFromNodeInfo(nodeInfo), nil
}

// ledgerFromNodeInfo rebuilds the node's whole-card ledger from the scheduler
// snapshot NodeInfo plus the inflight table.
func (g *PPU) ledgerFromNodeInfo(nodeInfo fwk.NodeInfo) *NodeLedger {
	return g.ledgerFromPods(nodeInfo.Node(), nodeInfo.GetPods())
}

// ledgerFromPods rebuilds the node's whole-card ledger purely from the
// scheduler snapshot view: the device set comes from the node capacity
// (unhealthy cards still read from the kube-system/<node>-device-status
// ConfigMap), and the occupancy from the pods the snapshot places on the node.
// Committed pods carry the allocation annotation; assumed pods (Reserve done,
// annotated object not yet confirmed by the informer) have no annotation and
// are recovered from the inflight table by UID, so subsequent cycles see their
// occupied cards.
// This keeps Filter/AddPod/RemovePod consistent with preemption simulations
// that mutate only the snapshot.
func (g *PPU) ledgerFromPods(node *v1.Node, podInfos []fwk.PodInfo) *NodeLedger {
	ledger := NewNodeLedger()
	if node == nil {
		return ledger
	}
	cm, _ := g.handle.SharedInformerFactory().Core().V1().ConfigMaps().Lister().
		ConfigMaps(DevicePluginsConfigNamespace).Get(node.Name + "-device-status")
	unhealthyGPUs := parseDeviceConfigmap(cm)
	if devices := buildNodeDevices(node, unhealthyGPUs); len(devices) > 0 {
		ledger.AddDevices(devices...)
	}
	for _, podInfo := range podInfos {
		p := podInfo.GetPod()
		if p == nil {
			continue
		}
		// non-ppu pods and completed pods never charge cards. Pods that are
		// actually deleted are already absent from the snapshot; terminating
		// pods (deletionTimestamp set) still occupy cards until they leave the
		// snapshot.
		if !hasPPURequest(MustGetPodRequestsSum(p)) || IsCompletedPod(p) {
			continue
		}
		pr := getPodResource(p)
		if pr == nil {
			// Assumed pod: Reserve recorded the allocation in the inflight
			// table and the scheduler snapshot still carries the pre-annotation
			// object (PreBind may have patched the apiserver already, but the
			// informer has not delivered the annotated pod yet). Recover the
			// assumed allocation by UID so subsequent cycles see the occupied
			// cards.
			pr = g.getInflight(p.UID)
		}
		if pr != nil {
			ledger.AddAllocatedPodResources(*pr)
		}
	}
	return ledger
}

// registerInformers watches the ppu-topology-config ConfigMap (partition
// tables) and attaches a lightweight pod handler that only confirms inflight
// records. Pod/node occupancy is never mirrored into plugin state: committed
// allocations reach the plugin through the framework cache snapshot
// annotations, and unhealthy cards are read directly from the
// <node>-device-status ConfigMap when the ledger is rebuilt.
func (g *PPU) registerInformers() {
	factory := g.handle.SharedInformerFactory()

	// The plugin reads the node/pod listers (Reserve/PreBind); make sure the
	// informers are instantiated so the factory starts them.
	factory.Core().V1().Nodes().Informer()
	factory.Core().V1().Pods().Informer().AddEventHandler(g.podEventHandler())

	factory.Core().V1().ConfigMaps().Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			if cm, ok := obj.(*v1.ConfigMap); ok {
				g.addOrUpdateDeviceConfig(cm)
			}
		},
		UpdateFunc: func(_, newObj interface{}) {
			if cm, ok := newObj.(*v1.ConfigMap); ok {
				g.addOrUpdateDeviceConfig(cm)
			}
		},
		DeleteFunc: func(obj interface{}) {
			cm, ok := obj.(*v1.ConfigMap)
			if !ok {
				tombstone, ok := obj.(cache.DeletedFinalStateUnknown)
				if !ok {
					return
				}
				cm, ok = tombstone.Obj.(*v1.ConfigMap)
				if !ok {
					return
				}
			}
			if cm.Namespace == DevicePluginsConfigNamespace && cm.Name == DevicePluginsConfigName {
				g.setPartitionIndexer(map[string]GPUPartitionIndexer{})
			}
		},
	})
}

// podEventHandler confirms inflight records against informer delivery, the
// confirm half of the assume→confirm lifecycle. It does NOT maintain a live
// ledger: occupancy is still rebuilt by ledgerFromPods from the scheduler
// snapshot. It only drops the inflight record once
//   - the informer delivers a pod carrying the committed allocation annotation
//     (Add/Update): the snapshot rebuild can now charge the cards from the
//     annotation, so the assumed record is redundant; or
//   - the pod is deleted (Delete, including DeletedFinalStateUnknown
//     tombstones): the assumption can never be confirmed anymore.
func (g *PPU) podEventHandler() cache.ResourceEventHandlerFuncs {
	confirm := func(obj interface{}) {
		if p, ok := obj.(*v1.Pod); ok && getPodResource(p) != nil {
			if g.deleteInflight(p.UID) {
				klog.V(4).Infof("Plugin=%v,Pod=%v/%v,Message: informer confirmed committed allocation,dropped inflight record",
					PPUName, p.Namespace, p.Name)
			}
		}
	}
	return cache.ResourceEventHandlerFuncs{
		AddFunc: confirm,
		UpdateFunc: func(_, newObj interface{}) {
			confirm(newObj)
		},
		DeleteFunc: func(obj interface{}) {
			p, ok := obj.(*v1.Pod)
			if !ok {
				tombstone, ok := obj.(cache.DeletedFinalStateUnknown)
				if !ok {
					return
				}
				p, ok = tombstone.Obj.(*v1.Pod)
				if !ok {
					return
				}
			}
			g.deleteInflight(p.UID)
		},
	}
}

func (g *PPU) getPartitionIndexer(model string) GPUPartitionIndexer {
	g.topoLock.RLock()
	defer g.topoLock.RUnlock()
	return g.ppuTopo[model]
}

func (g *PPU) setPartitionIndexer(indexer map[string]GPUPartitionIndexer) {
	g.topoLock.Lock()
	defer g.topoLock.Unlock()
	g.ppuTopo = indexer
}

// addOrUpdateDeviceConfig loads the partition tables from kube-system/ppu-topology-config.
func (g *PPU) addOrUpdateDeviceConfig(cm *v1.ConfigMap) {
	if cm.Name != DevicePluginsConfigName || cm.Namespace != DevicePluginsConfigNamespace {
		return
	}
	deviceconfig, err := GetDeviceConfig(cm)
	if err != nil {
		klog.Errorf("failed to get device config from configMap %s/%s: %v", cm.Namespace, cm.Name, err)
		return
	}
	indexer := make(map[string]GPUPartitionIndexer, len(deviceconfig.GPU.ModelsToPartitionTable))
	for model, partitionTable := range deviceconfig.GPU.ModelsToPartitionTable {
		indexer[model] = GetGPUPartitionIndexer(partitionTable)
	}
	g.setPartitionIndexer(indexer)
}

func (g *PPU) PreFilter(ctx context.Context, state fwk.CycleState, pod *v1.Pod, _ []fwk.NodeInfo) (*fwk.PreFilterResult, *fwk.Status) {
	containerRequests, err := GetPodRequest(pod)
	if err != nil {
		return nil, fwk.NewStatus(fwk.UnschedulableAndUnresolvable, err.Error())
	}
	initRequests, err := GetPodInitRequest(pod)
	if err != nil {
		return nil, fwk.NewStatus(fwk.UnschedulableAndUnresolvable, err.Error())
	}
	// pod is not a ppuscheduling pod
	if len(containerRequests) == 0 && len(initRequests) == 0 {
		state.Write(GetPodStateKey(), &PPUPodState{Skip: true})
		return nil, fwk.NewStatus(fwk.Skip)
	}
	// check request resource type (app and init containers use independent
	// container index spaces, so they are checked separately)
	if !ContainersRequestResourcesAreTheSame(containerRequests) || !ContainersRequestResourcesAreTheSame(initRequests) {
		return nil, fwk.NewStatus(fwk.UnschedulableAndUnresolvable, "The requested gpu resource types should be consistent for all containers")
	}
	gps, err := GetGPUPartitionSpec(pod.Annotations)
	if err != nil {
		return nil, fwk.NewStatus(fwk.UnschedulableAndUnresolvable, err.Error())
	}
	for _, requests := range []map[ContainerIndex]v1.ResourceList{containerRequests, initRequests} {
		for _, c := range requests {
			if _, ok := c[PPUResourceName]; ok {
				if gps == nil {
					gps = &GPUPartitionSpec{
						AllocatePolicy: GPUPartitionAllocatePolicyBestEffort,
					}
					klog.V(3).Infof("Auto insert GPUPartitionSpec for pod %v/%v", pod.Namespace, pod.Name)
					break
				}
			}
		}
	}
	CreateAndSavePPUPodState(state, gps, containerRequests, initRequests)
	return nil, nil
}

// PreFilterExtensions returns prefilter extensions, pod add and remove.
func (g *PPU) PreFilterExtensions() fwk.PreFilterExtensions {
	return g
}

// AddPod from pre-computed data in cycleState.
func (g *PPU) AddPod(ctx context.Context, cycleState fwk.CycleState, podToSchedule *v1.Pod, podToAdd fwk.PodInfo, nodeInfo fwk.NodeInfo) *fwk.Status {
	p := podToAdd.GetPod()
	if !hasPPURequest(MustGetPodRequestsSum(p)) {
		return fwk.NewStatus(fwk.Success, "")
	}
	if p.Spec.NodeName == "" {
		return fwk.NewStatus(fwk.Success, "")
	}
	ledger, err := readNodeLedger(cycleState, p.Spec.NodeName)
	if err != nil {
		// rebuild the base ledger from the scheduler snapshot nodeInfo, the
		// same view Filter uses
		ledger = g.ledgerFromNodeInfo(nodeInfo)
	}
	addPod(p, func(nodeName string) *NodeLedger {
		return ledger
	})
	saveNodeLedger(cycleState, p.Spec.NodeName, ledger)
	return fwk.NewStatus(fwk.Success, "")
}

// RemovePod from pre-computed data in cycleState.
func (g *PPU) RemovePod(ctx context.Context, cycleState fwk.CycleState, podToSchedule *v1.Pod, podToRemove fwk.PodInfo, nodeInfo fwk.NodeInfo) *fwk.Status {
	p := podToRemove.GetPod()
	if !hasPPURequest(MustGetPodRequestsSum(p)) {
		return fwk.NewStatus(fwk.Success, "")
	}
	if p.Spec.NodeName == "" {
		return fwk.NewStatus(fwk.Success, "")
	}
	ledger, err := readNodeLedger(cycleState, p.Spec.NodeName)
	if err != nil {
		// rebuild the base ledger from the scheduler snapshot nodeInfo, the
		// same view Filter uses
		ledger = g.ledgerFromNodeInfo(nodeInfo)
	}
	removePod(p, func(nodeName string) *NodeLedger {
		return ledger
	})
	saveNodeLedger(cycleState, p.Spec.NodeName, ledger)
	return fwk.NewStatus(fwk.Success, "")
}

// Filter invoked at the filter extension point.
// It checks whether the given node has enough whole ppu cards for the pod.
func (g *PPU) Filter(ctx context.Context, state fwk.CycleState, pod *v1.Pod, nodeInfo fwk.NodeInfo) *fwk.Status {
	node := nodeInfo.Node()
	if node == nil {
		klog.Errorf("node not found,it may be deleted")
		return fwk.NewStatus(fwk.Error, "node not found")
	}
	podFullName := fmt.Sprintf("%v/%v", pod.Namespace, pod.Name)
	podState, err := GetPPUPodState(state)
	if err != nil {
		return nil
	}
	podRequestResources := podStateRequestSum(podState)
	if !hasPPURequest(podRequestResources) {
		return nil
	}
	// if node has no gpu cards,skip it
	if NodeCardCount(node.Status.Capacity) == 0 {
		klog.V(6).Infof("pod=%v,node=%v,message=[node is invalid for ppuscheduling,it has no gpu cards]", podFullName, node.Name)
		return fwk.NewStatus(fwk.UnschedulableAndUnresolvable, "node(s) should have at least one gpu card")
	}
	ledger, err := g.getNodeLedger(state, nodeInfo)
	if err != nil {
		return fwk.NewStatus(fwk.Unschedulable, err.Error())
	}
	saveNodeLedger(state, node.Name, ledger)

	n := podRequestResources[PPUResourceName]
	devices := ledger.GetAllDevices()
	free := freeCards(devices)
	unschedulable := func(reason string) *fwk.Status {
		klog.V(3).Infof("Plugin=%v,Phase=Filter,Pod=%v,Node=%v,NodeIsSatisfied=false,Reason=%v,NodeLedger=%v",
			PPUName, podFullName, node.Name, reason, ledger.String())
		lister := g.handle.SharedInformerFactory().Core().V1().Pods().Lister()
		ledger.CheckAndCleanInvaildPods(lister)
		return fwk.NewStatus(fwk.Unschedulable, reason)
	}
	if len(free) < n {
		return unschedulable(ErrMsgNotEnoughDevices)
	}
	if podState.GPURequirements != nil {
		// GPU partition spec is set
		if g.isTopologyAllocationAvailable(node) {
			if _, err := g.tryAllocateByTopology(pod, podState, devices, node); err != nil {
				return unschedulable(err.Error())
			}
			return nil
		}
		// the ppu topology config of this node's GPU model is not found,
		// fallback to the normal allocation path
		klog.V(4).Infof("ppu topology config not found for node %v,fallback to normal allocation for pod %v/%v",
			node.Name, pod.Namespace, pod.Name)
	}
	return nil
}

func (g *PPU) PreScore(ctx context.Context, state fwk.CycleState, pod *v1.Pod, nodes []fwk.NodeInfo) *fwk.Status {
	if !hasPPURequest(MustGetPodRequestsSum(pod)) {
		return fwk.NewStatus(fwk.Skip)
	}
	return nil
}

// Score implements node-level binpack/spread: it counts the node's free whole
// cards and prefers fuller nodes (binpack) or emptier nodes (spread),
// normalized to 0..100. The strategy is read from the node.gpu.placement label
// and defaults to the plugin arg (binpack when unset).
func (g *PPU) Score(ctx context.Context, state fwk.CycleState, pod *v1.Pod, nodeInfo fwk.NodeInfo) (int64, *fwk.Status) {
	podState, err := GetPPUPodState(state)
	if err != nil {
		return 0, fwk.NewStatus(fwk.UnschedulableAndUnresolvable, fmt.Sprintf("failed to get pod request from state(%v)", err))
	}
	podRequestResources := podStateRequestSum(podState)
	if !hasPPURequest(podRequestResources) {
		return 0, nil
	}
	node := nodeInfo.Node()
	if node == nil {
		return 0, fwk.NewStatus(fwk.Error, "node not found")
	}
	if NodeCardCount(node.Status.Capacity) == 0 {
		return 0, fwk.NewStatus(fwk.Unschedulable, "node(s) should have at least one gpu card")
	}
	ledger, err := g.getNodeLedger(state, nodeInfo)
	if err != nil {
		return 0, fwk.NewStatus(fwk.Error, err.Error())
	}
	n := podRequestResources[PPUResourceName]
	free := int64(len(freeCards(ledger.GetAllDevices())))
	if free < int64(n) {
		return 0, fwk.NewStatus(fwk.Unschedulable, ErrMsgNotEnoughDevices)
	}
	total := NodeCardCount(node.Status.Capacity)
	score := free * 100 / total
	if g.nodeStrategy(node) == StrategyBinpack {
		score = (total - free) * 100 / total
	}
	return score, nil
}

// nodeStrategy resolves the node-level placement strategy: the node label
// overrides the plugin default, which is binpack.
func (g *PPU) nodeStrategy(node *v1.Node) string {
	if v, ok := node.Labels[LabelNodeScheduleStrategy]; ok && (v == StrategyBinpack || v == StrategySpread) {
		return v
	}
	if g.args.Strategy == StrategySpread {
		return StrategySpread
	}
	return StrategyBinpack
}

func (g *PPU) ScoreExtensions() fwk.ScoreExtensions {
	return nil
}

// Reserve assumes the whole-card allocation in the memory-only inflight table.
// It never writes the apiserver: persisting the allocation annotation on the
// pod is PreBind's job.
func (g *PPU) Reserve(ctx context.Context, state fwk.CycleState, pod *v1.Pod, nodeName string) *fwk.Status {
	podFullName := fmt.Sprintf("%v/%v", pod.Namespace, pod.Name)
	podState, err := GetPPUPodState(state)
	if err != nil {
		return fwk.NewStatus(fwk.UnschedulableAndUnresolvable, err.Error())
	}
	if !hasPPURequest(podStateRequestSum(podState)) {
		return nil
	}
	node, err := g.handle.SharedInformerFactory().Core().V1().Nodes().Lister().Get(nodeName)
	if err != nil {
		return fwk.NewStatus(fwk.UnschedulableAndUnresolvable, fmt.Sprintf("failed to get node from client-go: %v", err))
	}
	if NodeCardCount(node.Status.Capacity) == 0 {
		klog.Warningf("pod=%v,node=%v,message=[node is invalid for ppuscheduling,it has no gpu cards]", podFullName, node.Name)
		return fwk.NewStatus(fwk.Unschedulable, "node(s) should have at least one gpu card")
	}
	podResource, err := g.allocatePodResource(state, pod, node)
	if err != nil {
		klog.Errorf("failed to get allocation for pod %v,reason: %v", podFullName, err)
		return fwk.NewStatus(fwk.UnschedulableAndUnresolvable, err.Error())
	}
	g.setInflight(pod.UID, podResource)
	klog.V(4).Infof("Plugin=%v,Phase=Reserve,Pod=%v,Node=%v,AssumedPodResource=[%v],Message: succeed to assume pod resource in inflight table",
		PPUName, podFullName, nodeName, podResource.AllocatedResourcesToString())
	return nil
}

// Unreserve rolls back the assumed allocation when the binding failed: the
// inflight record is dropped so the next cycle's snapshot rebuild no longer
// charges the cards.
func (g *PPU) Unreserve(ctx context.Context, state fwk.CycleState, pod *v1.Pod, nodeName string) {
	if g.deleteInflight(pod.UID) {
		klog.Warningf("Plugin=%v,Phase=UnReserve,Pod=%v/%v,Node=%v,Message: succeed to rollback assumed podresource",
			PPUName, pod.Namespace, pod.Name, nodeName)
	}
}

func (g *PPU) PreBindPreFlight(ctx context.Context, state fwk.CycleState, p *v1.Pod, nodeName string) (*fwk.PreBindPreFlightResult, *fwk.Status) {
	return &fwk.PreBindPreFlightResult{AllowParallel: true}, fwk.NewStatus(fwk.Success, "")
}

// PreBind is the only phase that writes the allocation annotation to the
// apiserver. It takes the assumed allocation from the inflight table (or the
// already committed annotation) and patches it onto the pod. The inflight
// record is deliberately kept: a successful patch only means the apiserver
// persisted the annotation, the informer (and thus the scheduler snapshot)
// may still carry the pre-annotation assumed pod. The record is dropped by
// the pod informer handler once the annotated object is confirmed (or by
// Unreserve on rollback), mirroring the scheduler cache's assume→confirm
// lifecycle and closing the PreBind→informer oversell gap.
func (g *PPU) PreBind(ctx context.Context, state fwk.CycleState, pod *v1.Pod, nodeName string) *fwk.Status {
	_, err := GetPPUPodState(state)
	if err != nil {
		if strings.HasPrefix(err.Error(), "error reading") {
			return nil
		}
		return fwk.NewStatus(fwk.Error, err.Error())
	}
	// must get new pod from client-go cache,make sure the pod is new
	newPod, err := g.handle.SharedInformerFactory().Core().V1().Pods().Lister().Pods(pod.Namespace).Get(pod.Name)
	if err != nil {
		return fwk.NewStatus(fwk.Unschedulable, fmt.Sprintf("failed to get pod from client-go cache,reason: %v", err))
	}
	allocatedResource := g.getInflight(pod.UID)
	if allocatedResource == nil {
		// the allocation may already be committed on the pod annotation
		// (e.g. a retried PreBind after a successful patch)
		allocatedResource = getPodResource(newPod)
	}
	annotations, err := buildPodAnnotations(pod, allocatedResource)
	if err != nil {
		return fwk.NewStatus(fwk.Error, fmt.Sprintf("failed to build annotations of pod %v,reason: %v", pod.Name, err))
	}
	// update pod annotations to api server
	if _, err = UpdatePodAnnotations(g.handle.ClientSet(), newPod, annotations); err != nil {
		return fwk.NewStatus(fwk.Unschedulable, err.Error())
	}
	// Keep the inflight record until the informer delivers the annotated pod:
	// the snapshot may still carry the pre-annotation assumed pod, and dropping
	// the record here would lose its occupancy in ledgerFromPods (oversell).
	return nil
}

// validatePPUArgs validates the default node-level placement strategy.
func validatePPUArgs(args PPUArgs) error {
	switch args.Strategy {
	case "", StrategyBinpack, StrategySpread:
		return nil
	default:
		return fmt.Errorf("%v", ErrPPUUnSupportAlgorithm)
	}
}

func buildPodAnnotations(pod *v1.Pod, podResource *PodResource) (map[string]string, error) {
	if podResource == nil {
		return map[string]string{}, nil
	}
	// Whole-card contract: the annotation carries the allocated card minors per
	// container (and the visible set), no percentages. Init container cards are
	// carried separately and may overlap the app cards (sequential reuse); the
	// visible set is the union of all allocated cards.
	totalAllocGPUs := sets.Set[string]{}
	allocatedGPUTopology := map[ContainerIndex]TopologyGPUs{}
	for i := range pod.Spec.Containers {
		allocatedGPU := []string{}
		alloc := podResource.AllocatedResources[ContainerIndex(i)]
		for dev := range alloc {
			minorstr := fmt.Sprintf("%v", dev)
			allocatedGPU = append(allocatedGPU, minorstr)
			totalAllocGPUs.Insert(minorstr)
		}
		allocatedGPUTopology[ContainerIndex(i)] = allocatedGPU
	}
	initAllocatedGPUTopology := map[ContainerIndex]TopologyGPUs{}
	for i := range pod.Spec.InitContainers {
		alloc := podResource.InitAllocatedResources[ContainerIndex(i)]
		if len(alloc) == 0 {
			continue
		}
		allocatedGPU := []string{}
		for dev := range alloc {
			minorstr := fmt.Sprintf("%v", dev)
			allocatedGPU = append(allocatedGPU, minorstr)
			totalAllocGPUs.Insert(minorstr)
		}
		initAllocatedGPUTopology[ContainerIndex(i)] = allocatedGPU
	}
	allocation, _ := json.Marshal(&AllocationInfo{
		AllocatedGPUs:     allocatedGPUTopology,
		InitAllocatedGPUs: initAllocatedGPUTopology,
		VisibleGPUs:       totalAllocGPUs.UnsortedList(),
		Assigned:          false,
		AssumeTime:        time.Now().UnixNano(),
	})
	return map[string]string{
		GPUTopologyAllocationKey: string(allocation),
		PPUAnnoAssumeTimeFlag:    fmt.Sprintf("%d", time.Now().UnixNano()),
		PPUAnnoAssignFlag:        "false",
	}, nil
}

// UpdatePodAnnotations patches the pod annotations on the api server.
func UpdatePodAnnotations(client clientset.Interface, pod *v1.Pod, annotations map[string]string) (*v1.Pod, error) {
	if len(annotations) == 0 {
		return pod, nil
	}

	patch := map[string]interface{}{
		"metadata": map[string]interface{}{
			"annotations": annotations,
		},
	}
	patchBytes, err := json.Marshal(patch)
	if err != nil {
		return nil, err
	}

	var updatedPod *v1.Pod
	retryOnConflictOrTooManyRequest(func() error {
		updatedPod, err = client.CoreV1().Pods(pod.Namespace).Patch(
			context.TODO(),
			pod.Name,
			apitypes.StrategicMergePatchType,
			patchBytes,
			metav1.PatchOptions{},
		)
		return err
	})
	if err != nil {
		return nil, err
	}
	return updatedPod, nil
}

func retryOnConflictOrTooManyRequest(f func() error) error {
	return retry.OnError(retry.DefaultRetry, func(err error) bool {
		return apierrors.IsConflict(err) || apierrors.IsTooManyRequests(err)
	}, f)
}

func ContainersRequestResourcesAreTheSame(containerRequestResources map[ContainerIndex]v1.ResourceList) bool {
	var t v1.ResourceList
	for _, containerRequestResource := range containerRequestResources {
		if t == nil {
			t = containerRequestResource
		}
		if len(t) != len(containerRequestResource) {
			return false
		}
		for r := range t {
			if _, ok := containerRequestResource[r]; !ok {
				return false
			}
		}
	}
	return true
}

// IsCompletedPod detects the pod whether is completed
func IsCompletedPod(pod *v1.Pod) bool {
	if pod.Status.Phase == v1.PodSucceeded || pod.Status.Phase == v1.PodFailed {
		return true
	}
	return false
}

// hasPPURequest reports whether the summed request contains PPU cards.
func hasPPURequest(podRequest map[v1.ResourceName]int) bool {
	return len(podRequest) != 0
}
