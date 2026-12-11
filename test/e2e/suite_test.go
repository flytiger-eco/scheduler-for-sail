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

/*
End-to-end tests for the scheduler-for-sail (native k8s 1.37 GangScheduling plugin +
PPU whole-card joint scheduling) against a real envtest apiserver.

Architecture:
  - envtest.Environment starts etcd + kube-apiserver with
    --feature-gates=GenericWorkload=true and
    --runtime-config=scheduling.k8s.io/v1beta1=true,scheduling.k8s.io/v1alpha3=true
    so the native PodGroup/Workload APIs are served by the apiserver itself
    (no CRD installation).
  - The admin rest.Config is materialized into a kubeconfig file.
  - A KubeSchedulerConfiguration (profile scheduler-for-sail, GangScheduling +
    ppuscheduling via multiPoint, default PrioritySort queueSort,
    leaderElect=false) is generated and the locally built bin/kube-scheduler
    is launched as a subprocess against that kubeconfig with
    --feature-gates=GenericWorkload=true.
  - Tests create fake Nodes (status.capacity/allocatable carry
    t-head.com/ppu), native scheduling.k8s.io/v1beta1 PodGroups
    (Spec.SchedulingPolicy.Gang.MinCount) and PPU pods joined to a group via
    pod.Spec.SchedulingGroup.PodGroupName, then poll the apiserver for binding
    (pod.Spec.NodeName) and the allocation annotation.

Run with: make test-e2e (downloads envtest binaries via setup-envtest).
*/
package e2e

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	schedulingv1beta1 "k8s.io/api/scheduling/v1beta1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/flytiger-eco/scheduler-for-sail/pkg/ppuscheduling"
)

const (
	schedulerName = "scheduler-for-sail"
	// bindTimeout is the polling budget for a pod expected to be scheduled.
	bindTimeout = 45 * time.Second
	// pendingObserveWindow is how long we watch pods that must NOT bind. The
	// native GangScheduling permit timeout is 5 minutes; an unsatisfied gang
	// must show no binding at any point during this window.
	pendingObserveWindow = 15 * time.Second
)

var (
	testEnv          *envtest.Environment
	restCfg          *rest.Config
	kubeClient       kubernetes.Interface
	repoRoot         string
	schedulerLogPath string

	// Scheduler subprocess state, promoted to package scope so individual
	// tests can restart the scheduler (see restartScheduler). The e2e suite
	// runs tests serially, so no locking is needed.
	schedulerBinPath    string
	schedulerConfigPath string
	schedulerLogFile    *os.File
	schedulerCmd        *exec.Cmd
)

func TestMain(m *testing.M) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		fmt.Println("KUBEBUILDER_ASSETS not set, skipping e2e suite (run `make test-e2e` to download envtest binaries)")
		os.Exit(0)
	}

	cwd, err := os.Getwd()
	if err != nil {
		fmt.Fprintf(os.Stderr, "getwd: %v\n", err)
		os.Exit(1)
	}
	repoRoot = filepath.Clean(filepath.Join(cwd, "..", ".."))

	// Build the scheduler binary under test (go build cache makes rebuilds cheap).
	schedulerBinPath = filepath.Join(repoRoot, "bin", "kube-scheduler")
	build := exec.Command("go", "build", "-mod=vendor", "-o", schedulerBinPath, "./cmd/scheduler")
	build.Dir = repoRoot
	if out, err := build.CombinedOutput(); err != nil {
		fmt.Fprintf(os.Stderr, "build scheduler failed: %v\n%s\n", err, out)
		os.Exit(1)
	}

	tmpDir, err := os.MkdirTemp("", "scheduler-for-sail-e2e-")
	if err != nil {
		fmt.Fprintf(os.Stderr, "mktemp: %v\n", err)
		os.Exit(1)
	}
	defer os.RemoveAll(tmpDir)

	testEnv = &envtest.Environment{}
	// Enable the native gang scheduling APIs on the envtest apiserver:
	// GenericWorkload gates PodGroup/Workload storage and the pod
	// SchedulingGroup field; runtime-config serves the beta PodGroup API and
	// the alpha Workload API. No CRDs are installed.
	testEnv.ControlPlane.GetAPIServer().Configure().
		Set("feature-gates", "GenericWorkload=true").
		Set("runtime-config", "scheduling.k8s.io/v1beta1=true,scheduling.k8s.io/v1alpha3=true")
	restCfg, err = testEnv.Start()
	if err != nil {
		fmt.Fprintf(os.Stderr, "start envtest: %v\n", err)
		os.Exit(1)
	}

	kubeClient, err = kubernetes.NewForConfig(restCfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "clientset: %v\n", err)
		testEnv.Stop()
		os.Exit(1)
	}

	kubeconfigPath := filepath.Join(tmpDir, "kubeconfig")
	if err := writeKubeconfig(restCfg, kubeconfigPath); err != nil {
		fmt.Fprintf(os.Stderr, "write kubeconfig: %v\n", err)
		testEnv.Stop()
		os.Exit(1)
	}
	schedulerConfigPath = filepath.Join(tmpDir, "scheduler-config.yaml")
	if err := os.WriteFile(schedulerConfigPath, []byte(e2eSchedulerConfig(kubeconfigPath)), 0600); err != nil {
		fmt.Fprintf(os.Stderr, "write scheduler config: %v\n", err)
		testEnv.Stop()
		os.Exit(1)
	}

	schedulerLogPath = filepath.Join(tmpDir, "kube-scheduler.log")
	schedulerLogFile, err = os.Create(schedulerLogPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "create scheduler log: %v\n", err)
		testEnv.Stop()
		os.Exit(1)
	}
	if err := startScheduler(); err != nil {
		fmt.Fprintf(os.Stderr, "start scheduler: %v\n", err)
		testEnv.Stop()
		os.Exit(1)
	}

	code := 1
	if err := waitSchedulerReady(90 * time.Second); err != nil {
		fmt.Fprintf(os.Stderr, "scheduler not ready: %v\nscheduler log tail:\n%s\n", err, schedulerLogTail(60))
	} else {
		code = m.Run()
	}

	_ = schedulerCmd.Process.Kill()
	_ = schedulerCmd.Wait()
	_ = schedulerLogFile.Close()
	if code != 0 {
		// Keep the log around for debugging failed runs.
		fmt.Fprintf(os.Stderr, "scheduler log preserved at %s\n", schedulerLogPath)
	}
	_ = testEnv.Stop()
	os.Exit(code)
}

// startScheduler launches the scheduler subprocess with the shared config,
// appending stdout/stderr to the suite log file (the same *os.File is reused
// across restarts; the inherited file description shares the write offset).
func startScheduler() error {
	schedulerCmd = exec.Command(schedulerBinPath,
		"--config="+schedulerConfigPath, "--feature-gates=GenericWorkload=true", "--v=4")
	schedulerCmd.Stdout = schedulerLogFile
	schedulerCmd.Stderr = schedulerLogFile
	return schedulerCmd.Start()
}

// restartScheduler kills the running scheduler and starts a fresh process
// against the same apiserver/config. The new process loses all inflight state
// and rebuilds its cache purely from informers: committed pods' allocation
// annotations are the only record of card occupancy. The e2e suite runs tests
// serially, so mutating the package-level process handle here is safe.
func restartScheduler(t *testing.T) {
	t.Helper()
	if schedulerCmd == nil || schedulerCmd.Process == nil {
		t.Fatal("restartScheduler: scheduler process not running")
	}
	_ = schedulerCmd.Process.Kill()
	_ = schedulerCmd.Wait() // reap the old process so the healthz port is free
	if err := startScheduler(); err != nil {
		t.Fatalf("restart scheduler: %v", err)
	}
	if err := waitSchedulerReady(90 * time.Second); err != nil {
		t.Fatalf("restarted scheduler not ready: %v\nscheduler log tail:\n%s", err, schedulerLogTail(60))
	}
	// healthz already gates on informer sync; give the first scheduling
	// cycles a little extra headroom so occupancy is fully rebuilt from the
	// snapshot annotations before assertions start.
	time.Sleep(2 * time.Second)
}

// writeKubeconfig materializes the envtest admin rest.Config into a kubeconfig
// file consumable by the scheduler subprocess.
func writeKubeconfig(cfg *rest.Config, path string) error {
	kc := clientcmdapi.NewConfig()
	kc.Clusters["envtest"] = &clientcmdapi.Cluster{
		Server:                   cfg.Host,
		CertificateAuthorityData: cfg.CAData,
	}
	kc.AuthInfos["envtest"] = &clientcmdapi.AuthInfo{
		ClientCertificateData: cfg.CertData,
		ClientKeyData:         cfg.KeyData,
	}
	kc.Contexts["envtest"] = &clientcmdapi.Context{Cluster: "envtest", AuthInfo: "envtest"}
	kc.CurrentContext = "envtest"
	return clientcmd.WriteToFile(*kc, path)
}

func e2eSchedulerConfig(kubeconfigPath string) string {
	return fmt.Sprintf(`apiVersion: kubescheduler.config.k8s.io/v1
kind: KubeSchedulerConfiguration
clientConnection:
  kubeconfig: %s
leaderElection:
  leaderElect: false
profiles:
- schedulerName: %s
  plugins:
    multiPoint:
      enabled:
      - name: ppuscheduling
      - name: GangScheduling
  pluginConfig:
  - name: ppuscheduling
    args:
      strategy: binpack
`, kubeconfigPath, schedulerName)
}

// waitSchedulerReady polls the scheduler secure healthz endpoint until it
// reports healthy (informers synced) or the timeout expires.
func waitSchedulerReady(timeout time.Duration) error {
	hc := &http.Client{
		Timeout:   3 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}},
	}
	return wait.PollUntilContextTimeout(context.Background(), 500*time.Millisecond, timeout, true,
		func(ctx context.Context) (bool, error) {
			resp, err := hc.Get("https://127.0.0.1:10259/healthz")
			if err != nil {
				return false, nil
			}
			defer resp.Body.Close()
			return resp.StatusCode == http.StatusOK, nil
		})
}

func schedulerLogTail(lines int) string {
	data, err := os.ReadFile(schedulerLogPath)
	if err != nil {
		return fmt.Sprintf("<unreadable scheduler log: %v>", err)
	}
	all := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(all) > lines {
		all = all[len(all)-lines:]
	}
	return strings.Join(all, "\n")
}

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

func randSuffix() string {
	return rand.String(5)
}

func newNamespace(t *testing.T) string {
	t.Helper()
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ppu-e2e-" + rand.String(8)}}
	if _, err := kubeClient.CoreV1().Namespaces().Create(context.Background(), ns, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create namespace: %v", err)
	}
	t.Cleanup(func() {
		// envtest runs no kube-controller-manager, so deleting the namespace
		// object does NOT garbage-collect its pods. Delete them explicitly:
		// leftover pending pods (e.g. gang members waiting at Permit for up
		// to 5 minutes) would otherwise leak into later tests and steal cards
		// on their fresh nodes.
		if pods, err := kubeClient.CoreV1().Pods(ns.Name).List(context.Background(), metav1.ListOptions{}); err == nil {
			for i := range pods.Items {
				_ = kubeClient.CoreV1().Pods(ns.Name).Delete(context.Background(), pods.Items[i].Name,
					metav1.DeleteOptions{GracePeriodSeconds: ptr.To(int64(0))})
			}
		}
		_ = kubeClient.CoreV1().Namespaces().Delete(context.Background(), ns.Name, metav1.DeleteOptions{})
	})
	return ns.Name
}

// createPPUNode creates a Node and patches its status so that it advertises
// `cards` whole PPU cards under t-head.com/ppu in capacity/allocatable.
func createPPUNode(t *testing.T, name string, cards int64, labels map[string]string) {
	t.Helper()
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}}
	created, err := kubeClient.CoreV1().Nodes().Create(context.Background(), node, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create node %s: %v", name, err)
	}
	t.Cleanup(func() {
		_ = kubeClient.CoreV1().Nodes().Delete(context.Background(), name, metav1.DeleteOptions{})
	})
	rl := corev1.ResourceList{
		corev1.ResourceCPU:            resource.MustParse("32"),
		corev1.ResourceMemory:         resource.MustParse("64Gi"),
		corev1.ResourcePods:           resource.MustParse("110"),
		ppuscheduling.PPUResourceName: *resource.NewQuantity(cards, resource.DecimalSI),
	}
	created.Status.Capacity = rl
	created.Status.Allocatable = rl.DeepCopy()
	now := metav1.Now()
	created.Status.Conditions = []corev1.NodeCondition{{
		Type:               corev1.NodeReady,
		Status:             corev1.ConditionTrue,
		Reason:             "E2EReady",
		Message:            "envtest e2e node is ready",
		LastHeartbeatTime:  now,
		LastTransitionTime: now,
	}}
	if _, err := kubeClient.CoreV1().Nodes().UpdateStatus(context.Background(), created, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("patch node %s status: %v", name, err)
	}
	// The apiserver's node-taint admission adds node.kubernetes.io/not-ready
	// at creation (no Ready condition yet). envtest runs no node-lifecycle
	// controller to remove it, so clear the taints now that the node is Ready.
	latest, err := kubeClient.CoreV1().Nodes().Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get node %s: %v", name, err)
	}
	if len(latest.Spec.Taints) > 0 {
		latest.Spec.Taints = nil
		if _, err := kubeClient.CoreV1().Nodes().Update(context.Background(), latest, metav1.UpdateOptions{}); err != nil {
			t.Fatalf("clear taints on node %s: %v", name, err)
		}
	}
}

// createPodGroup creates a native scheduling.k8s.io/v1beta1 PodGroup with a
// Gang scheduling policy (all-or-nothing quorum of minCount pods).
func createPodGroup(t *testing.T, ns, name string, minCount int32) *schedulingv1beta1.PodGroup {
	t.Helper()
	pg := &schedulingv1beta1.PodGroup{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: schedulingv1beta1.PodGroupSpec{
			SchedulingPolicy: schedulingv1beta1.PodGroupSchedulingPolicy{
				Gang: &schedulingv1beta1.GangSchedulingPolicy{MinCount: minCount},
			},
		},
	}
	created, err := kubeClient.SchedulingV1beta1().PodGroups(ns).Create(context.Background(), pg, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create podgroup %s/%s: %v", ns, name, err)
	}
	return created
}

func getPodGroup(t *testing.T, ns, name string) *schedulingv1beta1.PodGroup {
	t.Helper()
	pg, err := kubeClient.SchedulingV1beta1().PodGroups(ns).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get podgroup %s/%s: %v", ns, name, err)
	}
	return pg
}

// newPPUPod builds a pod requesting whole PPU cards. appCards[i] is the request
// of app container i, initCards[i] of init container i (K8s max semantics).
// When pgName is non-empty the pod joins that native PodGroup via
// Spec.SchedulingGroup.PodGroupName.
func newPPUPod(ns, name string, appCards, initCards []int64, pgName string, annotations map[string]string) *corev1.Pod {
	container := func(cname string, cards int64) corev1.Container {
		rl := corev1.ResourceList{
			ppuscheduling.PPUResourceName: *resource.NewQuantity(cards, resource.DecimalSI),
			corev1.ResourceCPU:            resource.MustParse("10m"),
			corev1.ResourceMemory:         resource.MustParse("16Mi"),
		}
		return corev1.Container{
			Name:  cname,
			Image: "registry.k8s.io/pause:3.10",
			Resources: corev1.ResourceRequirements{
				Requests: rl,
				Limits:   rl.DeepCopy(),
			},
		}
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name,
			Namespace:   ns,
			Annotations: annotations,
		},
		Spec: corev1.PodSpec{
			SchedulerName: schedulerName,
		},
	}
	for i, c := range appCards {
		pod.Spec.Containers = append(pod.Spec.Containers, container(fmt.Sprintf("app-%d", i), c))
	}
	for i, c := range initCards {
		pod.Spec.InitContainers = append(pod.Spec.InitContainers, container(fmt.Sprintf("init-%d", i), c))
	}
	if pgName != "" {
		pod.Spec.SchedulingGroup = &corev1.PodSchedulingGroup{PodGroupName: ptr.To(pgName)}
	}
	return pod
}

func createPod(t *testing.T, pod *corev1.Pod) {
	t.Helper()
	if _, err := kubeClient.CoreV1().Pods(pod.Namespace).Create(context.Background(), pod, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create pod %s/%s: %v", pod.Namespace, pod.Name, err)
	}
}

func getPod(t *testing.T, ns, name string) *corev1.Pod {
	t.Helper()
	pod, err := kubeClient.CoreV1().Pods(ns).Get(context.Background(), name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get pod %s/%s: %v", ns, name, err)
	}
	return pod
}

// waitPodBound polls until the pod is bound (Spec.NodeName set) and carries a
// parseable whole-card allocation annotation, then returns both.
func waitPodBound(t *testing.T, ns, name string, timeout time.Duration) (*corev1.Pod, *ppuscheduling.AllocationInfo) {
	t.Helper()
	var bound *corev1.Pod
	var info ppuscheduling.AllocationInfo
	err := wait.PollUntilContextTimeout(context.Background(), 500*time.Millisecond, timeout, true,
		func(ctx context.Context) (bool, error) {
			pod, err := kubeClient.CoreV1().Pods(ns).Get(ctx, name, metav1.GetOptions{})
			if err != nil {
				return false, nil
			}
			if pod.Spec.NodeName == "" {
				return false, nil
			}
			val, ok := pod.Annotations[ppuscheduling.GPUTopologyAllocationKey]
			if !ok {
				return false, nil
			}
			if err := json.Unmarshal([]byte(val), &info); err != nil {
				return false, fmt.Errorf("bad allocation annotation on %s/%s: %w", ns, name, err)
			}
			bound = pod
			return true, nil
		})
	if err != nil {
		t.Fatalf("pod %s/%s not bound with allocation within %v: %v\nscheduler log tail:\n%s",
			ns, name, timeout, err, schedulerLogTail(40))
	}
	return bound, &info
}

// assertPodsPending verifies that none of the pods gets bound during the whole
// observation window (used for no-oversell and gang all-or-nothing rejection).
func assertPodsPending(t *testing.T, ns string, names []string, window time.Duration) {
	t.Helper()
	deadline := time.Now().Add(window)
	for time.Now().Before(deadline) {
		for _, name := range names {
			pod, err := kubeClient.CoreV1().Pods(ns).Get(context.Background(), name, metav1.GetOptions{})
			if err != nil {
				t.Fatalf("get pod %s/%s: %v", ns, name, err)
			}
			if pod.Spec.NodeName != "" {
				t.Fatalf("pod %s/%s unexpectedly bound to node %s (must stay Pending)\nscheduler log tail:\n%s",
					ns, name, pod.Spec.NodeName, schedulerLogTail(40))
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// minorsOf flattens the allocation map of one container index space into a set.
func minorsOf(m map[ppuscheduling.ContainerIndex]ppuscheduling.TopologyGPUs) map[string]int {
	res := map[string]int{}
	for _, minors := range m {
		for _, id := range minors {
			res[id]++
		}
	}
	return res
}

func unionVisible(info *ppuscheduling.AllocationInfo) map[string]int {
	res := map[string]int{}
	for _, id := range info.VisibleGPUs {
		res[id]++
	}
	return res
}
