# scheduler-for-sail

An out-of-tree Kubernetes scheduler for T-Head SAIL (PPU) accelerators, built on
community `kube-scheduler` v1.37.3. It schedules whole SAIL cards with
partition-topology awareness and integrates the native k8s 1.37 gang scheduling
(`Workload`/`PodGroup`) for multi-pod jobs.

## Features

- **Whole-card allocation** — SAIL cards are modeled as integer units under the
  extended resource `t-head.cn/ppu`; no fractional/memory sharing and no
  percentage conversion. Nodes advertise their card count in `capacity` under
  the same resource name.
- **Partition-table topology awareness** — for models with a partition table,
  the scheduler selects a feasible card partition (free devices, meeting the
  requested `ringBusBandwidth` minimum, and from the first feasible
  `allocationScore` tier) whose device indices are free, so a job lands on a
  topologically aligned card set.
- **binpack / spread placement** — node-level strategy prefers fuller nodes
  (`binpack`, default) or emptier nodes (`spread`), configurable globally and
  overridable per node.
- **Graceful fallback** — nodes whose model has no partition-table entry fall
  back to plain binpack/spread whole-card allocation.
- **Native gang scheduling** — uses the in-tree `GangScheduling` plugin
  (k8s 1.37, `GenericWorkload` feature gate) for all-or-nothing PodGroup
  scheduling; no external scheduler-plugins dependency.
- **Snapshot-driven occupancy** — card occupancy is rebuilt each scheduling
  cycle from the scheduler snapshot (committed allocation annotations) plus an
  in-memory inflight table (assumed pods), mirroring the cache assume→confirm
  lifecycle and closing the PreBind→informer oversell gap.

## How it works

`scheduler-for-sail` is the standard `kube-scheduler` with one extra out-of-tree
plugin, `ppuscheduling`, registered via `app.WithPlugin`. The plugin implements
the `PreFilter`, `Filter`, `PreScore`, `Score`, `Reserve`/`Unreserve` and
`PreBind` extension points:

- **PreFilter** — collects the pod's per-container `t-head.cn/ppu` requests
  and parses the optional `t-head.cn/ppu-partition-spec` annotation. App
  container requests are summed, init containers are evaluated with standard
  Kubernetes effective-request semantics (`max(sum(app), max(init))`).
- **Filter** — checks that the node has enough free whole cards for the request.
- **Score** — counts the node's free whole cards and prefers fuller (binpack) or
  emptier (spread) nodes.
- **Reserve / PreBind** — assumes the allocation in the inflight table, then
  persists it as an allocation annotation on the pod at PreBind.

## Requirements

- Kubernetes >= 1.37 (built against `k8s.io/kubernetes` v1.37.3).
- Go >= 1.26.11 (see `go.mod`). Dependencies are vendored for reproducible
  offline builds (`-mod=vendor`).
- SAIL nodes advertising the `t-head.cn/ppu` extended resource (e.g. via the
  companion `device-plugin-for-sail`), and labeled with their model.
- The `GenericWorkload` feature gate must be enabled to use native gang
  scheduling — on the scheduler (`--feature-gates=GenericWorkload=true`) and
  on the kube-apiserver, which also needs to serve the scheduling API group
  (`--runtime-config=scheduling.k8s.io/v1beta1=true`). The gate controls
  serving the native PodGroup/Workload APIs; enabling it on the scheduler
  alone is not sufficient.

## Build and test

```bash
make build        # CGO_ENABLED=0 go build -mod=vendor -o bin/kube-scheduler ./cmd/scheduler
make vet          # go vet -mod=vendor ./...
make test         # unit tests: go test -mod=vendor ./pkg/...
make test-e2e     # envtest-based e2e (downloads envtest 1.37.x assets automatically)
make docker       # docker build -t scheduler-for-sail:latest .
```

Building and unit-testing require neither SAIL hardware nor a cluster. The e2e
suite spins up a real `envtest` apiserver (etcd + kube-apiserver with
`GenericWorkload=true`) and launches the locally built scheduler against it.

## Release

Push a new version tag on a commit already merged into `main`. For example,
after merging the release workflow, choose an unused version and run:

```bash
git fetch origin main
git tag v0.1.0 origin/main
git push origin v0.1.0
```

The [release workflow](.github/workflows/release.yml) accepts `vX.Y.Z` and
prerelease tags such as `v0.1.0-rc.1`. It uses the repository's `GITHUB_TOKEN`
with `packages: write` and `contents: write`. For `v0.1.0` it:

1. Lints and packages the chart, then verifies the default image in the rendered Deployment.
2. Builds the Linux amd64 image and scans it with Trivy. Fixable HIGH or CRITICAL
   findings block publication.
3. Pushes `ghcr.io/flytiger-eco/scheduler-for-sail:v0.1.0-<short-sha>` and
   publishes chart version `0.1.0` to GHCR. The chart's `appVersion` is the
   exact image tag, including the first seven characters of the commit SHA.
4. Pulls the chart back, verifies it byte for byte and attaches
   `scheduler-for-sail-0.1.0.tgz` to the GitHub Release.

Branch pushes and pull requests only run checks. After the first release,
check both GHCR packages' visibility if users need anonymous pulls.

## Deploy

### Helm

Use a published chart version, for example:

```bash
helm upgrade --install scheduler-for-sail \
  oci://ghcr.io/flytiger-eco/helm-charts/scheduler-for-sail \
  --namespace kube-system --version 0.1.0
```

The [chart defaults](deploy/helm/scheduler-for-sail/values.yaml) enable
`GenericWorkload` and use the `scheduler-for-sail` profile. Set
`--set scheduler.strategy=spread` to change placement. To install from a
checkout, use `./deploy/helm/scheduler-for-sail` and set `image.repository`
and `image.tag` to an available image. Releases do not publish `latest`.

The chart binds the Kubernetes `system:kube-scheduler` and
`system:volume-scheduler` roles and adds permissions for the PPU plugin and
leader election. The optional [partition table](deploy/ppu-topology-config-example.yaml)
is managed separately in `kube-system`. Use only one deployment method per
scheduler profile.

### Kubernetes manifests

Manifests live in [`deploy/`](deploy):

```bash
# 1. RBAC: ServiceAccount + ClusterRole/Binding (least privilege).
kubectl apply -f deploy/rbac.yaml

# 2. Scheduler config: KubeSchedulerConfiguration enabling the ppuscheduling
#    plugin under the "scheduler-for-sail" profile.
kubectl apply -f deploy/scheduler-config.yaml

# 3. (Optional) partition table for topology-aware allocation.
kubectl apply -f deploy/ppu-topology-config-example.yaml

# 4. The scheduler Deployment.
kubectl apply -f deploy/deployment.yaml
```

The Deployment runs the scheduler with `--config=/etc/scheduler-for-sail/scheduler-config.yaml`
and `--feature-gates=GenericWorkload=true`.

## Configuration reference

### Scheduler profile (`deploy/scheduler-config.yaml`)

| Field | Value | Purpose |
|---|---|---|
| `schedulerName` | `scheduler-for-sail` | Pods opt in via `spec.schedulerName` |
| `plugins.multiPoint.enabled` | `ppuscheduling` | Whole-card PPU scheduling; the native `GangScheduling` plugin is auto-added by the `GenericWorkload` feature gate |
| `pluginConfig[].args.strategy` | `binpack` \| `spread` | Default node-level placement strategy (`binpack` if absent) |

Run the scheduler with `--feature-gates=GenericWorkload=true` (Beta in 1.37,
default off). The gate enables the native `Workload`/`PodGroup` APIs and
auto-adds the in-tree `GangScheduling` plugin to `MultiPoint`, so gang
scheduling needs no profile entry. `QueueSort` stays at the default
`PrioritySort`.

### Pod / node contract

| Name | Value | Role |
|---|---|---|
| Extended resource | `t-head.cn/ppu` | Whole SAIL cards requested in pod `resources.limits` and advertised in node `capacity`/`allocatable` |
| Pod annotation | `t-head.cn/ppu-partition-spec` | Optional partition request: `{"allocatePolicy":"BestEffort"\|"Restricted","ringBusBandwidth":"<quantity>"}` |
| Pod annotation | `t-head.cn/ppu-allocation` | Set by the scheduler at PreBind; records the committed whole-card allocation (card minors per container) and survives scheduler restarts |
| Pod annotation | `t-head.cn/ppu-assume-time` | Set by the scheduler at PreBind; records the assume timestamp (nanoseconds) |
| Pod annotation | `t-head.cn/ppu-assigned` | Set to `"false"` by the scheduler at PreBind; a downstream component (e.g. the device plugin) may flip it to `"true"` once the cards are attached |
| Node label | `t-head.cn/ppu_name` | SAIL model name (preferred), used to look up the partition table |
| Node label | `t-head.cn/ppu_model` | SAIL model name (fallback when `ppu_name` is absent) |
| Node label | `node.gpu.placement` | Per-node override of the placement strategy: `binpack` \| `spread` |

### Partition table (`kube-system/ppu-topology-config`)

A `ConfigMap` with key `DeviceManagerConf` holding a JSON `modelsToPartitionTable`,
keyed by model name (matching `t-head.cn/ppu_name`/`ppu_model`). Each entry maps
a card count to candidate partitions:

```json
{
  "gpu": {
    "modelsToPartitionTable": {
      "PPU-810E": {
        "2": [{"minors": [0, 1], "allocationScore": 100, "ringBusBandwidth": "200Gi"}],
        "8": [{"minors": [0,1,2,3,4,5,6,7], "allocationScore": 100, "ringBusBandwidth": "200Gi"}]
      }
    }
  }
}
```

- `allocationScore` — score tiers are evaluated in ascending order of
  `allocationScore`; the first tier with a feasible partition wins.
- `ringBusBandwidth` — minimum feasibility filter: when the pod's
  `ppu-partition-spec` requests a `ringBusBandwidth`, partitions with a lower
  bandwidth are excluded from consideration.
- `allocatePolicy` (from the pod annotation):
  - `BestEffort` (default) — try the lowest-`allocationScore` tier first and
    move up until a feasible partition is found.
  - `Restricted` — only the lowest-`allocationScore` tier is considered.

Nodes whose model has no partition-table entry fall back to plain
binpack/spread whole-card allocation. When a table is loaded, a request with
no feasible partition makes the pod unschedulable on that node (it does not
degrade to plain allocation). See
[`deploy/ppu-topology-config-example.yaml`](deploy/ppu-topology-config-example.yaml)
for a full example.

## Project layout

```
cmd/scheduler/        Scheduler entrypoint (registers the ppuscheduling plugin)
pkg/ppuscheduling/    The out-of-tree plugin: types, allocation, ledger, events, plugin
test/e2e/             envtest-based end-to-end tests (gang, preemption, restart)
deploy/               RBAC, scheduler config, deployment, partition-table example
deploy/helm/          Helm chart for the scheduler
hack/                 Dependency pinning and vendor dev-dependency stripping
vendor/               Vendored dependencies (reproducible offline builds)
```

## License

Apache License 2.0 — see [LICENSE](LICENSE). This project includes software
derived from the [Koordinator](https://github.com/koordinator-sh/koordinator)
project; see [NOTICE](NOTICE) for attribution and the per-file derivation scope.
