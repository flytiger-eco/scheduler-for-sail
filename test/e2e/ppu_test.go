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
	"fmt"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/flytiger-eco/scheduler-for-sail/pkg/ppuscheduling"
)

// TestWholeCardAllocationAndNoOversell: an 8-card node binds a ppu:2 pod with
// exactly 2 card minors in the allocation annotation; a follow-up ppu:7 pod
// (only 6 cards left) must stay Pending — whole cards are never oversold.
func TestWholeCardAllocationAndNoOversell(t *testing.T) {
	ns := newNamespace(t)
	node := "e2e-wholecard-" + randSuffix()
	createPPUNode(t, node, 8, nil)

	createPod(t, newPPUPod(ns, "ppu-2", []int64{2}, nil, "", nil))
	pod, info := waitPodBound(t, ns, "ppu-2", bindTimeout)
	if pod.Spec.NodeName != node {
		t.Fatalf("pod bound to %s, want %s", pod.Spec.NodeName, node)
	}
	if got := len(info.AllocatedGPUs[0]); got != 2 {
		t.Fatalf("container 0 allocated %d cards, want 2 (info=%+v)", got, info)
	}
	if got := len(info.VisibleGPUs); got != 2 {
		t.Fatalf("visibleGPUs=%v, want 2 distinct cards", info.VisibleGPUs)
	}
	for _, id := range info.VisibleGPUs {
		if !validMinor(id, 8) {
			t.Fatalf("allocated minor %q out of range [0,8)", id)
		}
	}

	// 6 cards remain; a 7-card pod must not bind.
	createPod(t, newPPUPod(ns, "ppu-7", []int64{7}, nil, "", nil))
	assertPodsPending(t, ns, []string{"ppu-7"}, pendingObserveWindow)
}

// TestPartitionTopology: with a partition table for the node's GPU model, a
// ppu:2 pod carrying a Restricted partition spec must receive two cards that
// form one partition of the table.
func TestPartitionTopology(t *testing.T) {
	ns := newNamespace(t)
	model := "e2e-topo-model"
	partitions2 := [][]int{{0, 1}, {2, 3}, {4, 5}, {6, 7}}
	table := ppuscheduling.GPUPartitionTable{
		2: []ppuscheduling.GPUPartition{
			{Minors: partitions2[0], AllocationScore: 100},
			{Minors: partitions2[1], AllocationScore: 100},
			{Minors: partitions2[2], AllocationScore: 100},
			{Minors: partitions2[3], AllocationScore: 100},
		},
		4: []ppuscheduling.GPUPartition{
			{Minors: []int{0, 1, 2, 3}, AllocationScore: 100},
			{Minors: []int{4, 5, 6, 7}, AllocationScore: 100},
		},
		8: []ppuscheduling.GPUPartition{
			{Minors: []int{0, 1, 2, 3, 4, 5, 6, 7}, AllocationScore: 100},
		},
	}
	upsertTopologyConfigMap(t, model, table)

	node := "e2e-topo-" + randSuffix()
	createPPUNode(t, node, 8, map[string]string{"t-head.com/ppu-name": model})

	spec, _ := json.Marshal(ppuscheduling.GPUPartitionSpec{
		AllocatePolicy: ppuscheduling.GPUPartitionAllocatePolicyRestricted,
	})
	createPod(t, newPPUPod(ns, "topo-2", []int64{2}, nil, "", map[string]string{
		"t-head.com/ppu-partition-spec": string(spec),
	}))
	pod, info := waitPodBound(t, ns, "topo-2", bindTimeout)
	if pod.Spec.NodeName != node {
		t.Fatalf("pod bound to %s, want %s", pod.Spec.NodeName, node)
	}
	got := info.AllocatedGPUs[0]
	if len(got) != 2 {
		t.Fatalf("allocated %v, want 2 cards", got)
	}
	if !matchesPartition(got, partitions2) {
		t.Fatalf("allocated cards %v do not form any 2-card partition of the table %v", got, partitions2)
	}
}

// TestPartitionFallbackUnknownModel: a node whose GPU model has no partition
// table falls back to plain whole-card allocation; the pod still binds.
func TestPartitionFallbackUnknownModel(t *testing.T) {
	ns := newNamespace(t)
	node := "e2e-fallback-" + randSuffix()
	createPPUNode(t, node, 8, map[string]string{
		"t-head.com/ppu-model": "model-without-partition-table",
	})

	spec, _ := json.Marshal(ppuscheduling.GPUPartitionSpec{
		AllocatePolicy: ppuscheduling.GPUPartitionAllocatePolicyRestricted,
	})
	createPod(t, newPPUPod(ns, "fallback-2", []int64{2}, nil, "", map[string]string{
		"t-head.com/ppu-partition-spec": string(spec),
	}))
	pod, info := waitPodBound(t, ns, "fallback-2", bindTimeout)
	if pod.Spec.NodeName != node {
		t.Fatalf("pod bound to %s, want %s", pod.Spec.NodeName, node)
	}
	if got := len(info.AllocatedGPUs[0]); got != 2 {
		t.Fatalf("fallback allocation gave %d cards, want 2", got)
	}
}

// TestMultiContainerHeterogeneous: app containers request ppu:1 + ppu:3 and an
// init container requests ppu:2. Effective request is max(1+3, 2)=4 cards; the
// annotation must carry per-container app cards, init cards (K8s max/reuse
// semantics) and a visible union of exactly 4 cards.
func TestMultiContainerHeterogeneous(t *testing.T) {
	ns := newNamespace(t)
	node := "e2e-multict-" + randSuffix()
	createPPUNode(t, node, 8, nil)

	createPod(t, newPPUPod(ns, "hetero", []int64{1, 3}, []int64{2}, "", nil))
	pod, info := waitPodBound(t, ns, "hetero", bindTimeout)
	if pod.Spec.NodeName != node {
		t.Fatalf("pod bound to %s, want %s", pod.Spec.NodeName, node)
	}
	if got := len(info.AllocatedGPUs[0]); got != 1 {
		t.Fatalf("app container 0 got %d cards, want 1", got)
	}
	if got := len(info.AllocatedGPUs[1]); got != 3 {
		t.Fatalf("app container 1 got %d cards, want 3", got)
	}
	if got := len(info.InitAllocatedGPUs[0]); got != 2 {
		t.Fatalf("init container 0 got %d cards, want 2", got)
	}
	// App containers run concurrently: their card sets must be disjoint.
	appUnion := minorsOf(info.AllocatedGPUs)
	if len(appUnion) != 4 {
		t.Fatalf("app cards overlap or missing: union=%v, want 4 distinct", appUnion)
	}
	// The node is charged the union of app+init cards = 4 (init reuses cards).
	visible := unionVisible(info)
	if len(visible) != 4 {
		t.Fatalf("visibleGPUs union=%v, want exactly 4 distinct cards", visible)
	}
	for id := range minorsOf(info.InitAllocatedGPUs) {
		if _, ok := visible[id]; !ok {
			t.Fatalf("init card %s not in visible union %v", id, info.VisibleGPUs)
		}
	}
	for id := range appUnion {
		if _, ok := visible[id]; !ok {
			t.Fatalf("app card %s not in visible union %v", id, info.VisibleGPUs)
		}
	}
}

// ---------------------------------------------------------------------------
// topology helpers
// ---------------------------------------------------------------------------

// upsertTopologyConfigMap writes kube-system/ppu-topology-config with the
// partition table of the given model (DeviceManagerConf format).
func upsertTopologyConfigMap(t *testing.T, model string, table ppuscheduling.GPUPartitionTable) {
	t.Helper()
	conf := ppuscheduling.DeviceConfig{
		GPU: &ppuscheduling.GPUConfig{
			ModelsToPartitionTable: map[string]ppuscheduling.GPUPartitionTable{model: table},
		},
	}
	data, err := json.Marshal(conf)
	if err != nil {
		t.Fatalf("marshal device config: %v", err)
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      ppuscheduling.DevicePluginsConfigName,
			Namespace: ppuscheduling.DevicePluginsConfigNamespace,
		},
		Data: map[string]string{ppuscheduling.DeviceManagerConfigKey: string(data)},
	}
	ctx := context.Background()
	_, err = kubeClient.CoreV1().ConfigMaps(cm.Namespace).Create(ctx, cm, metav1.CreateOptions{})
	if err != nil {
		existing, getErr := kubeClient.CoreV1().ConfigMaps(cm.Namespace).Get(ctx, cm.Name, metav1.GetOptions{})
		if getErr != nil {
			t.Fatalf("create/get topology configmap: %v / %v", err, getErr)
		}
		existing.Data = cm.Data
		if _, err := kubeClient.CoreV1().ConfigMaps(cm.Namespace).Update(ctx, existing, metav1.UpdateOptions{}); err != nil {
			t.Fatalf("update topology configmap: %v", err)
		}
	}
}

func matchesPartition(got ppuscheduling.TopologyGPUs, partitions [][]int) bool {
	for _, p := range partitions {
		if len(p) != len(got) {
			continue
		}
		set := map[string]bool{}
		for _, id := range got {
			set[id] = true
		}
		ok := true
		for _, minor := range p {
			if !set[fmt.Sprint(minor)] {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
	}
	return false
}

func validMinor(id string, cards int) bool {
	var n int
	if _, err := fmt.Sscanf(id, "%d", &n); err != nil {
		return false
	}
	return n >= 0 && n < cards
}
