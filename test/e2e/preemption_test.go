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

package e2e

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/utils/ptr"

	"github.com/flytiger-eco/scheduler-for-sail/pkg/ppuscheduling"
)

// Preemption e2e: the PPU plugin implements PreFilterExtensions (AddPod /
// RemovePod adjust a clone of the node ledger in CycleState), so the default
// DefaultPreemption PostFilter can simulate evicting lower-priority PPU pods
// and re-run Filter against the freed whole cards. After the victim is deleted
// the pod informer releases its cards from the live ledger and the preemptor
// (NominatedNodeName set) is rescheduled and bound.

// createPriorityClass creates a cluster-scoped PriorityClass and registers its
// cleanup. Names carry a random suffix so parallel/repeated runs never clash.
func createPriorityClass(t *testing.T, name string, value int32) {
	t.Helper()
	pc := &schedulingv1.PriorityClass{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Value:      value,
	}
	if _, err := kubeClient.SchedulingV1().PriorityClasses().Create(context.Background(), pc, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create priorityclass %s: %v", name, err)
	}
	t.Cleanup(func() {
		_ = kubeClient.SchedulingV1().PriorityClasses().Delete(context.Background(), name, metav1.DeleteOptions{})
	})
}

// newPreemptionPod builds a ppu:N pod with the given PriorityClass and
// TerminationGracePeriodSeconds=0: envtest runs no kubelet, so a zero grace
// period lets the apiserver remove a preempted victim immediately instead of
// waiting for a kubelet confirmation that never comes.
func newPreemptionPod(ns, name string, cards int64, pcName string) *corev1.Pod {
	pod := newPPUPod(ns, name, []int64{cards}, nil, "", nil)
	pod.Spec.PriorityClassName = pcName
	pod.Spec.TerminationGracePeriodSeconds = ptr.To(int64(0))
	return pod
}

// podGone reports whether the pod is already deleted from etcd or at least
// marked for deletion (deletionTimestamp set by graceful preemption).
func podGone(ctx context.Context, ns, name string) bool {
	pod, err := kubeClient.CoreV1().Pods(ns).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return true
	}
	if err != nil {
		return false
	}
	return pod.DeletionTimestamp != nil
}

// waitAnyPodGone polls until one of the named pods is deleted/terminating and
// returns its name (used to identify which victim DefaultPreemption picked).
func waitAnyPodGone(t *testing.T, ns string, names []string, timeout time.Duration) string {
	t.Helper()
	var gone string
	err := wait.PollUntilContextTimeout(context.Background(), 500*time.Millisecond, timeout, true,
		func(ctx context.Context) (bool, error) {
			for _, name := range names {
				if podGone(ctx, ns, name) {
					gone = name
					return true, nil
				}
			}
			return false, nil
		})
	if err != nil {
		t.Fatalf("none of the victims %v was preempted within %v: %v\nscheduler log tail:\n%s",
			names, timeout, err, schedulerLogTail(40))
	}
	return gone
}

func allocationOf(t *testing.T, pod *corev1.Pod) *ppuscheduling.AllocationInfo {
	t.Helper()
	val, ok := pod.Annotations[ppuscheduling.GPUTopologyAllocationKey]
	if !ok {
		t.Fatalf("pod %s/%s has no allocation annotation", pod.Namespace, pod.Name)
	}
	var info ppuscheduling.AllocationInfo
	if err := json.Unmarshal([]byte(val), &info); err != nil {
		t.Fatalf("bad allocation annotation on %s/%s: %v", pod.Namespace, pod.Name, err)
	}
	return &info
}

// preemptionScenario is the shared setup of the single-preemptor cases: a
// 4-card node fully occupied by two low-priority ppu:2 pods, then one
// high-priority ppu:2 preemptor that must evict exactly one of them.
type preemptionScenario struct {
	ns            string
	node          string
	preemptor     *corev1.Pod
	preemptorInfo *ppuscheduling.AllocationInfo
	victim        string
	survivor      *corev1.Pod
	survivorInfo  *ppuscheduling.AllocationInfo
}

func runPriorityPreemptionScenario(t *testing.T) *preemptionScenario {
	t.Helper()
	ns := newNamespace(t)
	node := "e2e-preempt-" + randSuffix()
	createPPUNode(t, node, 4, nil)
	lowPC := "e2e-low-" + randSuffix()
	highPC := "e2e-high-" + randSuffix()
	createPriorityClass(t, lowPC, 100)
	createPriorityClass(t, highPC, 1000)

	// Two low-priority pods fill the node: 2 + 2 = 4 whole cards.
	lowNames := []string{"victim-0", "victim-1"}
	lowCards := map[string]map[string]bool{}
	for _, name := range lowNames {
		createPod(t, newPreemptionPod(ns, name, 2, lowPC))
		pod, info := waitPodBound(t, ns, name, bindTimeout)
		if pod.Spec.NodeName != node {
			t.Fatalf("low pod %s bound to %s, want %s", name, pod.Spec.NodeName, node)
		}
		if pod.Spec.Priority == nil || *pod.Spec.Priority != 100 {
			t.Fatalf("low pod %s priority=%v, want 100 (PriorityClass admission)", name, pod.Spec.Priority)
		}
		lowCards[name] = map[string]bool{}
		for _, id := range info.AllocatedGPUs[0] {
			lowCards[name][id] = true
		}
	}
	for id := range lowCards[lowNames[0]] {
		if lowCards[lowNames[1]][id] {
			t.Fatalf("card %s double-booked between low pods before preemption", id)
		}
	}

	// The high-priority pod cannot fit (0 free cards) and must preempt one victim.
	createPod(t, newPreemptionPod(ns, "preemptor", 2, highPC))
	preemptor, info := waitPodBound(t, ns, "preemptor", bindTimeout)
	if preemptor.Spec.NodeName != node {
		t.Fatalf("preemptor bound to %s, want %s", preemptor.Spec.NodeName, node)
	}
	if preemptor.Spec.Priority == nil || *preemptor.Spec.Priority != 1000 {
		t.Fatalf("preemptor priority=%v, want 1000", preemptor.Spec.Priority)
	}
	if got := len(info.AllocatedGPUs[0]); got != 2 {
		t.Fatalf("preemptor allocated %d cards, want 2 (info=%+v)", got, info)
	}

	victim := waitAnyPodGone(t, ns, lowNames, bindTimeout)
	survivorName := lowNames[0]
	if victim == survivorName {
		survivorName = lowNames[1]
	}
	survivor := getPod(t, ns, survivorName)
	if survivor.Spec.NodeName != node {
		t.Fatalf("survivor %s lost its binding (node=%q)", survivorName, survivor.Spec.NodeName)
	}
	return &preemptionScenario{
		ns:            ns,
		node:          node,
		preemptor:     preemptor,
		preemptorInfo: info,
		victim:        victim,
		survivor:      survivor,
		survivorInfo:  allocationOf(t, survivor),
	}
}

// TestPPUPriorityPreemption: a high-priority ppu:2 pod preempts one of the two
// low-priority ppu:2 pods occupying a 4-card node. The preemptor binds with a
// 2-card allocation annotation; the chosen victim is deleted (or terminating);
// the other low pod keeps its binding.
func TestPPUPriorityPreemption(t *testing.T) {
	s := runPriorityPreemptionScenario(t)
	t.Logf("preemptor bound to %s with cards %v; victim %s preempted, survivor %s keeps cards %v",
		s.node, s.preemptorInfo.AllocatedGPUs[0], s.victim, s.survivor.Name, s.survivorInfo.AllocatedGPUs[0])
	if got := len(s.survivorInfo.AllocatedGPUs[0]); got != 2 {
		t.Fatalf("survivor allocation changed to %d cards, want its original 2", got)
	}
	// Exactly one victim: the survivor must still be fully alive (not terminating).
	if s.survivor.DeletionTimestamp != nil {
		t.Fatalf("survivor %s was also deleted; preemption must evict only one victim", s.survivor.Name)
	}
}

// TestPreemptionNoOversell: after preemption the node occupancy must still be
// bounded by its 4 whole cards — the preemptor's 2 cards and the surviving low
// pod's 2 cards are disjoint and cover exactly the node capacity, and a further
// ppu:1 pod (priority 0, cannot preempt) stays Pending.
func TestPreemptionNoOversell(t *testing.T) {
	s := runPriorityPreemptionScenario(t)

	used := map[string]bool{}
	for _, id := range s.preemptorInfo.AllocatedGPUs[0] {
		if used[id] {
			t.Fatalf("preemptor holds card %s twice", id)
		}
		used[id] = true
	}
	for _, id := range s.survivorInfo.AllocatedGPUs[0] {
		if used[id] {
			t.Fatalf("card %s allocated to both preemptor and survivor (oversell after preemption)", id)
		}
		if !validMinor(id, 4) {
			t.Fatalf("survivor card %s out of range [0,4)", id)
		}
		used[id] = true
	}
	if len(used) != 4 {
		t.Fatalf("node occupies %d distinct cards after preemption, want exactly 4 (2 preemptor + 2 survivor)", len(used))
	}
	for id := range used {
		if !validMinor(id, 4) {
			t.Fatalf("allocated card %s out of range [0,4)", id)
		}
	}

	// The node is full again: a plain ppu:1 pod must not bind (and must not
	// oversell cards freed by the preemption).
	createPod(t, newPPUPod(s.ns, "extra-1", []int64{1}, nil, "", nil))
	assertPodsPending(t, s.ns, []string{"extra-1"}, pendingObserveWindow)
}

// TestGangMemberPreemption: a low-priority native gang (PodGroup minCount=2,
// each member ppu:2) occupies a 4-card node; a high-priority standalone ppu:2
// pod preempts one gang member through the per-pod DefaultPreemption PostFilter
// (which drives PPU's PreFilterExtensions.RemovePod on the preemptor's cycle
// state). The preemptor binds with 2 cards, exactly one gang member is evicted,
// the surviving member keeps its binding, and the node stays at 4 distinct
// cards — preemption may break a gang but never oversells whole cards.
//
// NOTE on the reverse direction (high-priority gang preempting low pods):
// base 1.37.3 schedules PodGroup members through the group-level path whose
// PodGroupPostFilter.DefaultPreemption simulates victim removal by mutating
// only the scheduler snapshot and re-running the group algorithm with FRESH
// CycleStates (schedule_one_podgroup.go pgSchedulingFunc). PPU.Filter therefore
// rebuilds its card-occupancy ledger from the snapshot NodeInfo.Pods instead of
// cloning the live informer ledger, so the dry-run sees the freed cards and the
// gang preemptor can satisfy minCount. That direction is covered by
// TestGangPreemption below; the per-pod path is covered by this test and the
// two single-preemptor cases above.
func TestGangMemberPreemption(t *testing.T) {
	ns := newNamespace(t)
	node := "e2e-gang-preempt-" + randSuffix()
	createPPUNode(t, node, 4, nil)
	lowPC := "e2e-low-" + randSuffix()
	highPC := "e2e-high-" + randSuffix()
	createPriorityClass(t, lowPC, 100)
	createPriorityClass(t, highPC, 1000)

	// The native GangScheduling validator requires every member's priority to
	// equal the PodGroup's priority, so the group carries the low PriorityClass.
	pg := &schedulingv1beta1.PodGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "gang-victims", Namespace: ns},
		Spec: schedulingv1beta1.PodGroupSpec{
			SchedulingPolicy: schedulingv1beta1.PodGroupSchedulingPolicy{
				Gang: &schedulingv1beta1.GangSchedulingPolicy{MinCount: 2},
			},
			PriorityClassName: lowPC,
			Priority:          ptr.To(int32(100)),
		},
	}
	if _, err := kubeClient.SchedulingV1beta1().PodGroups(ns).Create(context.Background(), pg, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create podgroup gang-victims: %v", err)
	}
	gangNames := []string{"gang-victim-0", "gang-victim-1"}
	for _, name := range gangNames {
		pod := newPPUPod(ns, name, []int64{2}, nil, "gang-victims", nil)
		pod.Spec.PriorityClassName = lowPC
		pod.Spec.TerminationGracePeriodSeconds = ptr.To(int64(0))
		createPod(t, pod)
	}
	occupied := map[string]bool{}
	for _, name := range gangNames {
		bound, info := waitPodBound(t, ns, name, bindTimeout)
		if bound.Spec.NodeName != node {
			t.Fatalf("gang member %s bound to %s, want %s", name, bound.Spec.NodeName, node)
		}
		for _, id := range info.AllocatedGPUs[0] {
			if occupied[id] {
				t.Fatalf("card %s double-booked within the low gang before preemption", id)
			}
			occupied[id] = true
		}
	}

	// High-priority standalone preemptor: per-pod DefaultPreemption path.
	createPod(t, newPreemptionPod(ns, "preemptor", 2, highPC))
	preemptor, info := waitPodBound(t, ns, "preemptor", bindTimeout)
	if preemptor.Spec.NodeName != node {
		t.Fatalf("preemptor bound to %s, want %s", preemptor.Spec.NodeName, node)
	}
	if got := len(info.AllocatedGPUs[0]); got != 2 {
		t.Fatalf("preemptor allocated %d cards, want 2", got)
	}

	victim := waitAnyPodGone(t, ns, gangNames, bindTimeout)
	survivorName := gangNames[0]
	if victim == survivorName {
		survivorName = gangNames[1]
	}
	survivor := getPod(t, ns, survivorName)
	if survivor.Spec.NodeName != node || survivor.DeletionTimestamp != nil {
		t.Fatalf("surviving gang member %s lost its binding (node=%q, deleting=%v)",
			survivorName, survivor.Spec.NodeName, survivor.DeletionTimestamp != nil)
	}
	survivorInfo := allocationOf(t, survivor)

	// No oversell: preemptor + surviving member cover exactly the 4 node cards.
	used := map[string]bool{}
	for _, id := range info.AllocatedGPUs[0] {
		used[id] = true
	}
	for _, id := range survivorInfo.AllocatedGPUs[0] {
		if used[id] {
			t.Fatalf("card %s allocated to both preemptor and surviving gang member (oversell)", id)
		}
		used[id] = true
	}
	if len(used) != 4 {
		t.Fatalf("node occupies %d distinct cards after gang-member preemption, want exactly 4", len(used))
	}
	for id := range used {
		if !validMinor(id, 4) {
			t.Fatalf("card %s out of range [0,4)", id)
		}
	}
	t.Logf("preemptor cards %v; gang victim %s evicted, survivor %s keeps cards %v",
		info.AllocatedGPUs[0], victim, survivorName, survivorInfo.AllocatedGPUs[0])
}

// waitAllPodsGone polls until every named pod is deleted/terminating (used to
// assert the whole victim gang was preempted).
func waitAllPodsGone(t *testing.T, ns string, names []string, timeout time.Duration) {
	t.Helper()
	err := wait.PollUntilContextTimeout(context.Background(), 500*time.Millisecond, timeout, true,
		func(ctx context.Context) (bool, error) {
			for _, name := range names {
				if !podGone(ctx, ns, name) {
					return false, nil
				}
			}
			return true, nil
		})
	if err != nil {
		t.Fatalf("victim gang %v was not fully preempted within %v: %v\nscheduler log tail:\n%s",
			names, timeout, err, schedulerLogTail(40))
	}
}

// TestGangPreemption: a high-priority native gang (PodGroup minCount=2, each
// member ppu:2) preempts a low-priority native gang occupying all 4 cards of a
// node. This exercises the group-level PodGroupPostFilter.DefaultPreemption
// path, which removes victims only from the scheduler snapshot and re-runs the
// group algorithm with fresh CycleStates: PPU.Filter must rebuild its card
// ledger from the snapshot NodeInfo.Pods (not the live informer ledger) to see
// the freed cards and satisfy minCount. Assertions: both high-gang members
// bind with 2 whole cards each, both low-gang members are preempted, and the
// node never oversells its 4 cards.
func TestGangPreemption(t *testing.T) {
	ns := newNamespace(t)
	node := "e2e-gang-preemptor-" + randSuffix()
	createPPUNode(t, node, 4, nil)
	lowPC := "e2e-low-" + randSuffix()
	highPC := "e2e-high-" + randSuffix()
	createPriorityClass(t, lowPC, 100)
	createPriorityClass(t, highPC, 1000)

	// Low-priority victim gang fills the node: 2 members x ppu:2 = 4 cards.
	// The GangScheduling validator requires member priority == PodGroup
	// priority, so both carry the low PriorityClass.
	lowPG := &schedulingv1beta1.PodGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "gang-victims", Namespace: ns},
		Spec: schedulingv1beta1.PodGroupSpec{
			SchedulingPolicy: schedulingv1beta1.PodGroupSchedulingPolicy{
				Gang: &schedulingv1beta1.GangSchedulingPolicy{MinCount: 2},
			},
			PriorityClassName: lowPC,
			Priority:          ptr.To(int32(100)),
		},
	}
	if _, err := kubeClient.SchedulingV1beta1().PodGroups(ns).Create(context.Background(), lowPG, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create podgroup gang-victims: %v", err)
	}
	victimNames := []string{"gang-victim-0", "gang-victim-1"}
	for _, name := range victimNames {
		pod := newPPUPod(ns, name, []int64{2}, nil, "gang-victims", nil)
		pod.Spec.PriorityClassName = lowPC
		pod.Spec.TerminationGracePeriodSeconds = ptr.To(int64(0))
		createPod(t, pod)
	}
	occupied := map[string]bool{}
	for _, name := range victimNames {
		bound, info := waitPodBound(t, ns, name, bindTimeout)
		if bound.Spec.NodeName != node {
			t.Fatalf("victim gang member %s bound to %s, want %s", name, bound.Spec.NodeName, node)
		}
		for _, id := range info.AllocatedGPUs[0] {
			if occupied[id] {
				t.Fatalf("card %s double-booked within the low gang before preemption", id)
			}
			occupied[id] = true
		}
	}
	if len(occupied) != 4 {
		t.Fatalf("low gang occupies %d cards, want the full 4 before preemption", len(occupied))
	}

	// High-priority preemptor gang: also minCount=2 x ppu:2, so it can only
	// fit by evicting the ENTIRE low gang through the podgroup preemption
	// dry-run (fresh CycleStates, snapshot-only victim removal).
	highPG := &schedulingv1beta1.PodGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "gang-preemptors", Namespace: ns},
		Spec: schedulingv1beta1.PodGroupSpec{
			SchedulingPolicy: schedulingv1beta1.PodGroupSchedulingPolicy{
				Gang: &schedulingv1beta1.GangSchedulingPolicy{MinCount: 2},
			},
			PriorityClassName: highPC,
			Priority:          ptr.To(int32(1000)),
		},
	}
	if _, err := kubeClient.SchedulingV1beta1().PodGroups(ns).Create(context.Background(), highPG, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create podgroup gang-preemptors: %v", err)
	}
	preemptorNames := []string{"gang-preemptor-0", "gang-preemptor-1"}
	for _, name := range preemptorNames {
		pod := newPPUPod(ns, name, []int64{2}, nil, "gang-preemptors", nil)
		pod.Spec.PriorityClassName = highPC
		pod.Spec.TerminationGracePeriodSeconds = ptr.To(int64(0))
		createPod(t, pod)
	}

	// The whole high gang must bind (all-or-nothing), each member with 2 cards.
	used := map[string]bool{}
	for _, name := range preemptorNames {
		bound, info := waitPodBound(t, ns, name, bindTimeout)
		if bound.Spec.NodeName != node {
			t.Fatalf("gang preemptor %s bound to %s, want %s", name, bound.Spec.NodeName, node)
		}
		if bound.Spec.Priority == nil || *bound.Spec.Priority != 1000 {
			t.Fatalf("gang preemptor %s priority=%v, want 1000", name, bound.Spec.Priority)
		}
		if got := len(info.AllocatedGPUs[0]); got != 2 {
			t.Fatalf("gang preemptor %s allocated %d cards, want 2 (info=%+v)", name, got, info)
		}
		for _, id := range info.AllocatedGPUs[0] {
			if used[id] {
				t.Fatalf("card %s double-booked between gang preemptors (oversell)", id)
			}
			if !validMinor(id, 4) {
				t.Fatalf("gang preemptor %s card %s out of range [0,4)", name, id)
			}
			used[id] = true
		}
	}

	// Both low-gang members must be preempted (deleted or terminating).
	waitAllPodsGone(t, ns, victimNames, bindTimeout)

	// No oversell: the two preemptors cover exactly the 4 node cards.
	if len(used) != 4 {
		t.Fatalf("node occupies %d distinct cards after gang preemption, want exactly 4", len(used))
	}
	t.Logf("high gang bound with cards %v; low gang %v fully preempted", used, victimNames)
}
