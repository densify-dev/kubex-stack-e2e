# ksm-replicas

Proves the collector reports one value per container, quota and node, each taint and HPA target metric once (two targets on different containers both kept), and the preferred pod quota key, when two kube-state-metrics replicas hold duplicate series.
Read this to find what a duplicate-series failure means or to add a metric that a replica pair could double.

Code: [`test_ksm_replicas.py`](../../scenarios/ksm-replicas/test_ksm_replicas.py), [`workload.yaml`](../../scenarios/ksm-replicas/workload.yaml)

## Purpose

- With two kube-state-metrics replicas, every kube-state-metrics series exists twice in Prometheus,
  differing only in `instance`. Each container's CPU request series and attribute are still reported once.
- A quota's `requests.cpu` usage is reported once, not summed over both copies.
- Power state is correct when the duplicates cover a running container and a terminated one.
- Node request totals stay correct, and the node reservation percent does not divide by allocatable
  that was summed over both scrape targets.
- `NodeTaints` lists each taint once, and an HPA's target metrics are listed once each. Two
  `ContainerResource` targets with the same metric and type on different containers are both listed.
- HPA series hold one row per HPA, container and grid step.
- Pod quotas: `pods` is preferred over `count/pods`, within a quota and across the namespace's quotas, even
  when `count/pods` is tighter. Kubernetes counts the finished `done` pod under `count/pods` only, so the
  two keys report different usage.

## Setup

| Item | Value |
| --- | --- |
| Cluster | 1 control plane (`stack-e2e-system=system`, runs the stack) + 1 worker in node group `ksmr-workers` (`topology.kubex.ai/node-group`) with two `PreferNoSchedule` taints (`W1_TAINTS`, one with a value). The chart's `kube-state-metrics` is set to `replicas: 2`. |
| Workloads | `ksmr-workload` with quotas `ksmr-quota` (hard `requests.cpu: 1` only), `ksmr-count` (`count/pods: 6`) and `ksmr-pods` (`pods: 10`, `count/pods: 4`): Deployment `web` (container `app`, 250m CPU request), Job `done` (container `work`, 125m request, exits 0 before the window), both pinned to the worker, and HPA `web-hpa` on `web` (CPU utilization 50, memory average 64Mi, min = max = 1). `ksmr-duo` (no quotas): Deployment `duo` (containers `main` and `sidecar`, 10m CPU request each, pinned to the worker) and HPA `duo-hpa` with two `ContainerResource` CPU utilization targets, `main` 40 and `sidecar` 90 (min = max = 1). |
| Fixtures | none |
| Collector settings | `Collection(interval="minutes", interval_size=1, sample_rate=1)`, `node_group_list=label_topology_kubex_ai_node_group`. Node exporter, GPU process exporter, Beyla, node labeler and the ephemeral-storage exporter are disabled. |
| Window | 180 s |
| Readiness gates | `ksm-twice` (2 nodes each seen by both replicas), `done-succeeded`, `quota-used` (`requests.cpu` equals `QUOTA_USED_CPU`), `quota-used-pods` (`PODS_USED`), `quota-used-count-pods` (`COUNT_PODS_USED` in both pod quotas), `worker-taints-twice` (each worker taint from both replicas), `hpa-targets-twice` (each `web-hpa` target metric from both replicas), `duo-targets-twice` (each `duo-hpa` container target from both replicas). Lifecycle waits for `web` and `duo` to be available and `done` to complete. |
| Snapshots | `resourcequotas` |

```mermaid
flowchart LR
  subgraph CP["control plane"]
    K1["kube-state-metrics 1"]
    K2["kube-state-metrics 2"]
    S["Prometheus, collector"]
  end
  subgraph W1["worker (ksmr-workers)"]
    A["web (Running)"]
    B["done (Succeeded)"]
    C["duo (Running, ksmr-duo)"]
  end
  W1 --> K1
  W1 --> K2
  K1 --> S
  K2 --> S
```

`ksmr-quota` sets only `requests.cpu`, so Kubernetes reports its usage under one key. `done` has finished
and released its quota share, so the used value is `web`'s 0.25 CPU. Used `pods` is 1 (`web`) and used
`count/pods` is 2 (`web` and the finished `done`).

## What the collector collects

### container/, rq/ and node/ values from kube-state-metrics

The collector reads `kube_pod_container_resource_requests` (CPU, cores), `kube_pod_status_phase`,
`kube_resourcequota` (`type="used"`) and, for nodes, the pods placed on them and `kube_node_status_allocatable`.
With two replicas each series exists twice, differing only in `instance`. The collector must collapse
them, so each container, quota and node has one row per `MetricTime`. CPU in the series files is in
mcores. A terminated container has no request and its power state is `Terminated`.

Input: `web` (Running, 250m request) and `done` (Succeeded, 125m request), quota `ksmr-quota` used
`requests.cpu` 0.25.

```csv
file,EntityName,ContainerName,column,value
container/attributes.csv,web,app,CpuRequest / PowerState,250 / Running
container/attributes.csv,done,work,CpuRequest / PowerState,(empty) / Terminated
container/cpu_request.csv,web,app,CpuRequest,250
rq/cpu_requests.csv,(quota ksmr-quota),,CpuRequests,250
```

`container/cpu_request.csv` has no `done` rows. The doubled series must not give 500 for `web` or for the
quota. For `node/cpu_reservation_percent.csv`, the worker's value is its requests over its own allocatable
(from the oracle), not over allocatable summed across both scrape targets.

### Pod quotas, taints and HPA target metrics

```csv
file,row,column,value
rq/attributes.csv,ksmr-pods,CurrentSize / NamespacePodsLimit,1 / 10
rq/attributes.csv,ksmr-count,CurrentSize / NamespacePodsLimit,2 / 6
rq/pods.csv,ksmr-pods / ksmr-count,PodsLimits,1 / 2
container/attributes.csv,web and done,NamespacePodsLimit,10
node/attributes.csv,worker,NodeTaints,stack-e2e.kubex.ai/ksmr=dup:PreferNoSchedule|stack-e2e.kubex.ai/spare:PreferNoSchedule
container/attributes.csv,web/app,HpaTargetMetrics,cpu|utilization|50.000###memory|average|67108864.000
container/attributes.csv,duo/main and duo/sidecar,HpaTargetMetricName / HpaTargetMetrics,cpu / cpu|utilization|40.000###cpu|utilization|90.000
```

The namespace limit is 10, the only `pods` value, though both `count/pods` limits are tighter. Taints and
target metrics have no defined order, so they compare as sorted lists and multisets: a repeat fails.
The target format has no container field, so `duo-hpa`'s two targets differ only in value, and a collector
that keys targets by metric and type alone drops one.

## Truth sources

| Source | Used for |
| --- | --- |
| Kubernetes snapshots (`run.snapshots`, `oracle.primary`) | `web` and `done` pod specs and phases, kube-state-metrics pods running, quota `status.used` and `status.hard`, node `spec.taints` |
| Oracle (`oracle.requests` / `reservation_percent`, `cpu`) | Worker CPU request and reservation percent |
| `HPA_TARGETS` | `web-hpa` target metrics as `workload.yaml` declares them |
| `DUO_TARGETS` | `duo-hpa` CPU utilization target per container as `workload.yaml` declares them |

## Tests

### Premise (the cluster is what the expectations assume)

| Test | Asserts | Truth | A failure means |
| --- | --- | --- | --- |
| `test_kube_state_metrics_runs_twice` | Two Running kube-state-metrics pods in every snapshot | snapshot | The duplicates never existed, so the tests below prove nothing. Fix the setup. |

### container/

| Test | Asserts | Truth | A failure means |
| --- | --- | --- | --- |
| `test_container_cpu_request_attribute` | One `container/attributes.csv` row each for `web/app` and `done/work`. `CpuRequest` is the spec value in mcores for `web` and empty for the terminated `done`. | snapshot | A container is duplicated, or a terminated container keeps a request |
| `test_container_cpu_request_series` | `container/cpu_request.csv` has one identity, `web/app`, on every grid step, with the spec value in mcores | snapshot, grid | Duplicate series produce extra rows or doubled values |
| `test_power_state` | `Running` for `web`, `Terminated` for `done`, one row each | snapshot | Duplicate series corrupt the power state |
| `test_namespace_pods_limit` | `NamespacePodsLimit` of both containers is the tightest `pods` over the namespace's quotas, else the tightest `count/pods` | snapshot | `count/pods` wins over `pods` |
| `test_hpa_target_metrics_are_listed_once` | `web/app` has `HpaName` `web-hpa`, and `HpaTargetMetricName` and `HpaTargetMetrics` equal `HPA_TARGETS` as multisets | `HPA_TARGETS` | The second replica repeats a target metric, or the HPA is lost |
| `test_hpa_targets_on_different_containers_are_all_listed` | `duo/main` and `duo/sidecar` each have `HpaName` `duo-hpa`, `HpaTargetMetricName` `cpu`, `HpaTargetMetricType` `utilization`, an empty `HpaTargetMetricValue`, and `HpaTargetMetrics` equal to `DUO_TARGETS` as a multiset | `DUO_TARGETS` | Targets that differ only in their container collapse into one, or one target is reported as the HPA's value |
| `test_hpa_series_follow_the_grid` | Each `HPA_FILES` file holds `web-hpa` on `web/app`, and except `hpa_memory_target_avg.csv` `duo-hpa` on `duo/main` and `duo/sidecar`, once per grid step | spec, grid | The second replica's copy of an HPA series adds rows |

### rq/

| Test | Asserts | Truth | A failure means |
| --- | --- | --- | --- |
| `test_quota_cpu_requests_series` | `rq/cpu_requests.csv` holds one `ksmr-quota` identity on every grid step, equal to `status.used` for `requests.cpu` in mcores | snapshot, grid | Quota usage is doubled or duplicated |
| `test_pod_quota_premise` | `ksmr-count` and `ksmr-pods` are the pod quotas. `ksmr-pods` used `pods` differs from used `count/pods`, and its hard `count/pods` is below `pods`. | snapshot | The precedence tests could not fail. Fix the setup. |
| `test_quota_pod_attributes` | Per pod quota, `CurrentSize` and `NamespacePodsLimit` are `status.used` and `status.hard` of `pods`, else `count/pods` | snapshot | `count/pods` wins over `pods`, or the tighter key wins |
| `test_quota_pod_series` | `rq/pods.csv` holds both pod quotas on every grid step, each equal to its preferred key's `status.used` | snapshot, grid | Wrong key, or doubled usage |

### node/

| Test | Asserts | Truth | A failure means |
| --- | --- | --- | --- |
| `test_worker_cpu_series` | `node/cpu_request.csv` and `cpu_reservation_percent.csv` for the worker have exactly one row per grid step, equal to the oracle | oracle, grid | Request totals or reservation percent are inflated by the second replica |
| `test_node_taints` | `NodeTaints` of both nodes, sorted, equals `spec.taints` as `key[=value]:effect` | snapshot | A taint repeated by the second replica, or lost |

## Not covered

- `NodeTaints` and `HpaTargetMetrics` after a kube-state-metrics restart or a taint change in the window.
  The suite does not change the cluster in the window.
- HPA series values (`container/hpa_*.csv`) are checked for identities and grid only here;
  [hpa-orphans](hpa-orphans.md) checks their values with one kube-state-metrics.
- `MaxRestarts` with two kube-state-metrics replicas: no container restarts here, so a doubled count reads 0
  either way. [container-resources](container-resources.md) checks restarts with one replica.

## Extend

- **New duplicated metric.** Add an entity to `workload.yaml` and to `CONTAINERS`, then a test that reads
  the file where the metric lands. Keep `ksmr-quota` on a single resource key. If the entity requests CPU
  in `ksmr-workload`, update `QUOTA_USED_CPU`.
- **New file.** Add it to `RQ_FILES` or `HPA_FILES`.
- **New pod in `ksmr-workload`.** Update `PODS_USED` and `COUNT_PODS_USED`, and keep `count/pods` of
  `ksmr-pods` above the peak.
- Follow [extending.md](../extending.md) for the general steps.
