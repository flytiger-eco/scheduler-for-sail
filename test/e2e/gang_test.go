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
	"testing"
)

// TestGangAllOrNothingSucceeds: native PodGroup gang minCount=3 with three
// ppu:1 members on a node with >=3 cards — the whole gang binds, each member
// gets exactly one distinct card.
func TestGangAllOrNothingSucceeds(t *testing.T) {
	ns := newNamespace(t)
	node := "e2e-gang-ok-" + randSuffix()
	createPPUNode(t, node, 4, nil)
	createPodGroup(t, ns, "gang-ok", 3)

	names := []string{"gang-ok-0", "gang-ok-1", "gang-ok-2"}
	for _, name := range names {
		createPod(t, newPPUPod(ns, name, []int64{1}, nil, "gang-ok", nil))
	}

	used := map[string]bool{}
	for _, name := range names {
		pod, info := waitPodBound(t, ns, name, bindTimeout)
		if pod.Spec.NodeName != node {
			t.Fatalf("pod %s bound to %s, want %s", name, pod.Spec.NodeName, node)
		}
		if got := len(info.AllocatedGPUs[0]); got != 1 {
			t.Fatalf("pod %s allocated %d cards, want 1", name, got)
		}
		for _, id := range info.AllocatedGPUs[0] {
			if used[id] {
				t.Fatalf("card %s allocated twice within gang (oversell)", id)
			}
			used[id] = true
		}
	}
	if len(used) != 3 {
		t.Fatalf("gang occupies %d distinct cards, want 3", len(used))
	}
	// The native PodGroup is served by the apiserver itself; verify the
	// object persisted with the right gang quorum.
	pg := getPodGroup(t, ns, "gang-ok")
	if pg.Spec.SchedulingPolicy.Gang == nil || pg.Spec.SchedulingPolicy.Gang.MinCount != 3 {
		t.Fatalf("podgroup gang policy=%+v, want gang minCount=3", pg.Spec.SchedulingPolicy)
	}
	t.Logf("podgroup status after gang scheduled: %+v", pg.Status)
}

// TestGangAllOrNothingFails: native PodGroup gang minCount=3 but the node only
// has 2 cards. Two members reach Permit and wait (native permit timeout is
// 5min), the third fails Filter; no member may bind at any point during the
// observation window — the gang stays all-or-nothing.
func TestGangAllOrNothingFails(t *testing.T) {
	ns := newNamespace(t)
	node := "e2e-gang-fail-" + randSuffix()
	createPPUNode(t, node, 2, nil)
	createPodGroup(t, ns, "gang-fail", 3)

	names := []string{"gang-fail-0", "gang-fail-1", "gang-fail-2"}
	for _, name := range names {
		createPod(t, newPPUPod(ns, name, []int64{1}, nil, "gang-fail", nil))
	}

	// Watch the gang while two members sit at the native GangScheduling
	// Permit stage and the third is unschedulable: nothing may bind.
	assertPodsPending(t, ns, names, pendingObserveWindow)

	pg := getPodGroup(t, ns, "gang-fail")
	t.Logf("podgroup status after gang rejection: %+v", pg.Status)
}

// TestGangWithPPUJointScheduling: native PodGroup gang minCount=2, each member
// requests ppu:2 on a 4-card node. Gang and whole-card accounting must agree:
// both bind, each annotation carries 2 cards, and the node is occupied by
// exactly 4 distinct cards (no oversell, no double-booking between gang
// members).
func TestGangWithPPUJointScheduling(t *testing.T) {
	ns := newNamespace(t)
	node := "e2e-gang-ppu-" + randSuffix()
	createPPUNode(t, node, 4, nil)
	createPodGroup(t, ns, "gang-ppu", 2)

	names := []string{"gang-ppu-0", "gang-ppu-1"}
	for _, name := range names {
		createPod(t, newPPUPod(ns, name, []int64{2}, nil, "gang-ppu", nil))
	}

	used := map[string]bool{}
	for _, name := range names {
		pod, info := waitPodBound(t, ns, name, bindTimeout)
		if pod.Spec.NodeName != node {
			t.Fatalf("pod %s bound to %s, want %s", name, pod.Spec.NodeName, node)
		}
		if got := len(info.AllocatedGPUs[0]); got != 2 {
			t.Fatalf("pod %s allocated %d cards, want 2", name, got)
		}
		if got := len(info.VisibleGPUs); got != 2 {
			t.Fatalf("pod %s visibleGPUs=%v, want 2 cards", name, info.VisibleGPUs)
		}
		for _, id := range info.AllocatedGPUs[0] {
			if used[id] {
				t.Fatalf("card %s allocated to two gang members (oversell)", id)
			}
			if !validMinor(id, 4) {
				t.Fatalf("card %s out of range [0,4)", id)
			}
			used[id] = true
		}
	}
	if len(used) != 4 {
		t.Fatalf("gang occupies %d distinct cards, want exactly 4 (node capacity)", len(used))
	}
}
