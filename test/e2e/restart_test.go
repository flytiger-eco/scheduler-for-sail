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
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/utils/ptr"
)

// TestRestartRecoveryFromAnnotations verifies that after a full scheduler
// process restart the PPU cache is rebuilt from the committed pods'
// t-head.com/ppu-allocation annotations (ledgerFromNodeInfo over
// the informer-rebuilt snapshot), with no inflight state surviving:
//
//  1. Two ppu:2 pods fill a 4-card node and commit (bound + annotation).
//  2. The scheduler process is killed and restarted; all inflight state is
//     lost and the cache is rebuilt purely from informers.
//  3. A ppu:1 pod created after the restart must stay Pending: the node is
//     full because occupancy was recovered from the annotations (no oversell
//     against a "fresh" empty ledger).
//  4. Deleting one committed pod frees its 2 cards; a new ppu:2 pod must bind
//     on the same node with cards disjoint from the surviving pod's annotated
//     cards — scheduling still works correctly on the rebuilt cache.
func TestRestartRecoveryFromAnnotations(t *testing.T) {
	ns := newNamespace(t)
	node := "e2e-restart-" + randSuffix()
	createPPUNode(t, node, 4, nil)

	createPod(t, newPPUPod(ns, "fill-a", []int64{2}, nil, "", nil))
	createPod(t, newPPUPod(ns, "fill-b", []int64{2}, nil, "", nil))
	podA, infoA := waitPodBound(t, ns, "fill-a", bindTimeout)
	podB, infoB := waitPodBound(t, ns, "fill-b", bindTimeout)
	if podA.Spec.NodeName != node || podB.Spec.NodeName != node {
		t.Fatalf("fill pods bound to %s/%s, want both on %s", podA.Spec.NodeName, podB.Spec.NodeName, node)
	}
	// The two committed pods must hold 4 distinct cards (node exactly full).
	used := unionVisible(infoA)
	for id, n := range unionVisible(infoB) {
		used[id] += n
	}
	if len(used) != 4 {
		t.Fatalf("fill pods hold %v, want 4 distinct cards", used)
	}
	for id, n := range used {
		if n != 1 {
			t.Fatalf("card %s held %d times before restart, want 1 (oversell)", id, n)
		}
	}

	restartScheduler(t)

	// Occupancy must be rebuilt from the committed annotations: the node is
	// full, so a 1-card pod must never bind during the observation window.
	createPod(t, newPPUPod(ns, "overflow-1", []int64{1}, nil, "", nil))
	assertPodsPending(t, ns, []string{"overflow-1"}, pendingObserveWindow)

	// Free 2 cards. Delete the pending overflow pod first so it cannot grab
	// the freed cards ahead of the 2-card pod below. envtest runs no kubelet,
	// so grace period 0 makes the apiserver remove the pods immediately.
	deletePodNow(t, ns, "overflow-1")
	waitPodDeleted(t, ns, "overflow-1", bindTimeout)
	deletePodNow(t, ns, "fill-a")
	waitPodDeleted(t, ns, "fill-a", bindTimeout)

	createPod(t, newPPUPod(ns, "refill-2", []int64{2}, nil, "", nil))
	pod, info := waitPodBound(t, ns, "refill-2", bindTimeout)
	if pod.Spec.NodeName != node {
		t.Fatalf("refill-2 bound to %s, want %s", pod.Spec.NodeName, node)
	}
	if got := len(info.VisibleGPUs); got != 2 {
		t.Fatalf("refill-2 visibleGPUs=%v, want 2 distinct cards", info.VisibleGPUs)
	}
	// The rebuilt ledger must still charge fill-b's annotated cards: refill-2
	// may only receive cards that fill-b does not hold.
	surviving := unionVisible(infoB)
	for _, id := range info.VisibleGPUs {
		if _, ok := surviving[id]; ok {
			t.Fatalf("refill-2 got card %s already held by fill-b (visible=%v): rebuilt ledger oversold",
				id, infoB.VisibleGPUs)
		}
	}
}

// deletePodNow deletes a pod with grace period 0 (immediate removal in envtest).
func deletePodNow(t *testing.T, ns, name string) {
	t.Helper()
	err := kubeClient.CoreV1().Pods(ns).Delete(context.Background(), name,
		metav1.DeleteOptions{GracePeriodSeconds: ptr.To(int64(0))})
	if err != nil && !apierrors.IsNotFound(err) {
		t.Fatalf("delete pod %s/%s: %v", ns, name, err)
	}
}

// waitPodDeleted polls until the pod object is fully gone from the apiserver
// (NotFound), so the restarted scheduler's informer has seen the deletion.
func waitPodDeleted(t *testing.T, ns, name string, timeout time.Duration) {
	t.Helper()
	err := wait.PollUntilContextTimeout(context.Background(), 500*time.Millisecond, timeout, true,
		func(ctx context.Context) (bool, error) {
			_, err := kubeClient.CoreV1().Pods(ns).Get(ctx, name, metav1.GetOptions{})
			return apierrors.IsNotFound(err), nil
		})
	if err != nil {
		t.Fatalf("pod %s/%s not deleted within %v: %v", ns, name, timeout, err)
	}
}
