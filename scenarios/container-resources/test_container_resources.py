"""Container requests, limits and attributes, namespace quotas and resource quota files.

One namespace with two ResourceQuotas holds every kind of owner the collector resolves (Deployment,
StatefulSet, DaemonSet, Job, CronJob and bare Pods), a native sidecar and a standard init container,
a pod that restarted once, and a completed Job and a failed Pod that stay in the API. Every expected
value comes from what Kubernetes reports about those objects (pod specs, owner objects, quota status),
captured in the snapshots, or from the fixture that stands in for Beyla. A fixture in `cr-jvm`, scraped by the
chart's JVM job, stands in for a JMX-exporter JVM that Beyla also surveys.
"""

from __future__ import annotations

import json
from collections import Counter
from datetime import datetime, timedelta
from decimal import Decimal

import pytest

from harness.archive import Csv, assert_metric_grid, expected_timestamps, label_map, prometheus_labels, row_label
from harness.universal import *  # noqa: F403 - collected as this scenario's tests
from harness.oracle import quantity
from harness.spec import (
    BASE_FILES,
    CLUSTER_NAME_PREFIX,
    ClusterSpec,
    Collection,
    FixtureService,
    ForwarderSpec,
    Metric,
    Node,
    PrometheusQuery,
    PrometheusSpec,
    ScenarioSpec,
    StackSpec,
    Wait,
)

NAME = "container-resources"
NAMESPACE = "cr-workload"
CHURN = "cr-churn"
GROUP_LABEL = "topology.kubex.ai/node-group"
GROUP = "cr-workers"
ENTITY_LABEL = "stack-e2e.kubex.ai/entity"
_SYSTEM_NODE = {"stack-e2e-system": "system"}
_CONTROL_PLANE_TOLERATION = [
    {"key": "node-role.kubernetes.io/control-plane", "operator": "Exists", "effect": "NoSchedule"}
]
CLUSTER_SPEC = ClusterSpec(
    control_planes=[Node(labels=_SYSTEM_NODE)],
    workers=[Node(labels={GROUP_LABEL: GROUP}), Node(labels={GROUP_LABEL: GROUP})],
    kubelet_configuration={"crashLoopBackOff": {"maxContainerRestartPeriod": "1s"}},
)
NODES = CLUSTER_SPEC.node_names(CLUSTER_NAME_PREFIX + NAME)
CP, W1, W2 = NODES  # workload.yaml pins pods by these hostnames

# --- fixture inputs ----------------------------------------------------------

# Beyla's survey: one language per container
RUNTIMES = {("web", "app"): "go", ("db", "db"): "java"}
KINDS = {"web": "Deployment", "db": "StatefulSet"}


def _survey(entity, container, language, namespace=NAMESPACE, kind=None):
    return Metric(
        "survey_info",
        "gauge",
        1.0,
        labels={
            "k8s_node_name": W1,
            "k8s_namespace_name": namespace,
            "k8s_kind": kind or KINDS[entity],
            "k8s_owner_name": entity,
            "k8s_container_name": container,
            "telemetry_sdk_language": language,
        },
    )


def _query(name, query, n):
    return PrometheusQuery(name, query, min_results=n)


# The quota keys each quota in cr-workload sets, as workload.yaml declares them
QUOTAS = {
    "cr-quota": ("cpu", "requests.cpu", "limits.cpu", "requests.memory", "limits.memory", "pods"),
    "cr-tight": ("cpu", "requests.cpu", "limits.cpu"),
}
# status.used of every quota once every pod is admitted and the completed and failed pods have released theirs, as
# kube-state-metrics exports it: CPU in cores, memory in bytes, pods as a count
MIB = 2**20
QUOTA_USED = {
    "cpu": 2.501,
    "requests.cpu": 2.501,
    "limits.cpu": 4.001,
    "requests.memory": 864 * MIB,
    "limits.memory": 1472 * MIB,
    "pods": 9,
}

# A JMX-exporter JVM in cr-jvm, scraped by the chart's kubex-jvm-endpoint job, which attaches namespace, pod and container
JVM_NAMESPACE = "cr-jvm"
JVM_SERVICE = "jvm-app"
JVM_ENTITY, JVM_CONTAINER = f"{JVM_SERVICE}-fixture", "metrics"  # names fixtures.py gives the fixture Deployment and container
JVM_SELECTOR = {"stack-e2e.kubex.ai/app-runtime": "jvm"}  # Service label the chart's kubex-jvm-endpoint job selects
JVM_RUNTIME = {"runtime": "OpenJDK Runtime Environment", "vendor": "Eclipse Adoptium", "version": "21.0.5+11-LTS"}
JVM_HEAP = {"init": int(256.5 * MIB), "max": int(1024.25 * MIB)}  # fractional MiB, so truncation shows
JVM_NON_HEAP = {"init": 2048 * MIB, "max": 4096 * MIB}  # larger than heap, so a lost area filter shows
JVM_USED = {"heap": 300 * MIB, "nonheap": int(96.5 * MIB)}
JVM_BUFFERS = {"direct": 8 * MIB, "mapped": MIB // 2}
JVM_POST_GC = {"G1 Eden Space": 0, "G1 Old Gen": 120 * MIB, "G1 Survivor Space": 4 * MIB}
JVM_THREADS = 42
# collector: (seconds_sum start, seconds per second, collection_count start, collections per second); starts > 0 so rate() never extrapolates to zero
JVM_GC = {"G1 Young Generation": (12.5, 0.02, 250.0, 0.5), "G1 Old Generation": (3.0, 0.005, 2.0, 0.01)}


def _jvm_series():
    """JMX exporter v1.x names; only exporter-native labels, the chart's scrape adds the pod's identity."""

    def gauge(name, value, **labels):
        return Metric(name, "gauge", float(value), labels=labels)

    series = [
        gauge("jvm_runtime_info", 1, **JVM_RUNTIME),
        *(gauge("jvm_memory_init_bytes", v["init"], area=a) for a, v in (("heap", JVM_HEAP), ("nonheap", JVM_NON_HEAP))),
        *(gauge("jvm_memory_max_bytes", v["max"], area=a) for a, v in (("heap", JVM_HEAP), ("nonheap", JVM_NON_HEAP))),
        *(gauge("jvm_memory_used_bytes", v, area=a) for a, v in JVM_USED.items()),
        *(gauge("jvm_buffer_pool_used_bytes", v, pool=p) for p, v in JVM_BUFFERS.items()),
        *(gauge("jvm_memory_pool_collection_used_bytes", v, pool=p) for p, v in JVM_POST_GC.items()),
        gauge("jvm_threads_current", JVM_THREADS),
    ]
    for gc, (seconds, seconds_rate, count, count_rate) in JVM_GC.items():
        series.append(Metric("jvm_gc_collection_seconds_sum", "counter", seconds, labels={"gc": gc}, rate=seconds_rate))
        series.append(Metric("jvm_gc_collection_seconds_count", "counter", count, labels={"gc": gc}, rate=count_rate))  # detection only
    return series


JVM_STEMS = ("jvm_heap_used_mib", "jvm_non_heap_used_mib", "jvm_buffers_used_mib", "jvm_post_gc_used_mib", "jvm_thread_count", "jvm_gc_overhead_pct")
JVM_FILES = [f"container/{agg}_{stem}.csv" for stem in JVM_STEMS for agg in ("avg", "max")]

SCENARIO = ScenarioSpec(
    name=NAME,
    cluster=CLUSTER_SPEC,
    stack=StackSpec(
        helm_overrides={
            "stack": {"densify": {"createSecret": False}, "prometheus": {"deploy": True}},
            "gpu-process-exporter": {"enabled": False},
            "beyla": {"enabled": False},
            "node-labeler": {"enabled": False},
            "k8s-ephemeral-storage-metrics": {"enabled": False},
            "prometheus": {
                "appScrapeConfigs": {"jvm": {"serviceLabels": dict(JVM_SELECTOR)}},
                "prometheus-node-exporter": {"enabled": False},
                "server": {
                    "nodeSelector": _SYSTEM_NODE,
                    "tolerations": _CONTROL_PLANE_TOLERATION,
                    "persistentVolume": {"enabled": False},
                    "resources": {
                        "requests": {"cpu": "200m", "memory": "512Mi"},
                        "limits": {"cpu": "500m", "memory": "1Gi"},
                    },
                },
                "kube-state-metrics": {
                    "nodeSelector": _SYSTEM_NODE,
                    "tolerations": _CONTROL_PLANE_TOLERATION,
                },
            },
            "container-optimization-data-forwarder": {
                "nodeSelector": _SYSTEM_NODE,
                "tolerations": _CONTROL_PLANE_TOLERATION,
                "config": {"collection": {"node_group_list": "label_topology_kubex_ai_node_group"}},
            },
        },
    ),
    # The chart's Beyla is disabled; a Service with its name is a kept target (EndpointSlice "kubex-beyla-...").
    fixtures=[
        FixtureService(
            name="kubex-beyla",
            metrics=[
                *(_survey(e, c, lang) for (e, c), lang in RUNTIMES.items()),
                _survey(JVM_ENTITY, JVM_CONTAINER, "java", namespace=JVM_NAMESPACE, kind="Deployment"),
            ],
        ),
        FixtureService(name=JVM_SERVICE, namespace=JVM_NAMESPACE, port=9404, labels=JVM_SELECTOR, node=W1, metrics=_jvm_series()),
    ],
    prometheus=PrometheusSpec(
        queries=[
            _query("running", f'kube_pod_status_phase{{namespace="{NAMESPACE}",phase="Running"}} == 1', 9),
            _query("succeeded", f'kube_pod_status_phase{{namespace="{NAMESPACE}",phase="Succeeded"}} == 1', 1),
            _query("failed", f'kube_pod_status_phase{{namespace="{NAMESPACE}",phase="Failed"}} == 1', 1),
            _query("terminal-requests", f'kube_pod_container_resource_requests{{namespace="{NAMESPACE}",pod=~"done-.*|failed"}}', 4),
            _query("sidecars", f'kube_pod_init_container_info{{namespace="{NAMESPACE}",restart_policy="Always"}}', 2),
            _query("cronjob-job", f'kube_job_owner{{namespace="{NAMESPACE}",owner_kind="CronJob",owner_name="tick"}}', 1),
            _query("agent-available", f'kube_daemonset_status_number_available{{namespace="{NAMESPACE}",daemonset="agent"}} == 2', 1),
            _query("solo-restarted", f'kube_pod_container_status_restarts_total{{namespace="{NAMESPACE}",pod="solo"}} == 1', 1),
            _query("churn-running", f'kube_pod_status_phase{{namespace="{CHURN}",pod=~"churn-.*",phase="Running"}} == 1', 1),
            _query("mixed-running", f'kube_pod_status_phase{{namespace="{CHURN}",pod=~"mixed-0-.*",phase="Running"}} == 1', 1),
            _query("mixed-finished", f'kube_pod_status_phase{{namespace="{CHURN}",pod=~"mixed-1-.*",phase="Succeeded"}} == 1', 1),
            _query("crash-restarted", f'kube_pod_container_status_restarts_total{{namespace="{CHURN}",pod="crash"}} >= 1', 1),
            # the quota has finished accounting: every used quantity holds its final value (the first snapshot must not see less)
            *(
                _query(
                    f"quota-used-{key}",
                    f'abs(max by (resourcequota) (kube_resourcequota{{namespace="{NAMESPACE}",type="used",resource="{key}"}}) - {value}) < 1e-6',
                    sum(key in keys for keys in QUOTAS.values()),
                )
                for key, value in QUOTA_USED.items()
            ),
            _query("survey", f'survey_info{{k8s_namespace_name="{NAMESPACE}"}}', 2),
            # the chart's JVM job scraped the pod, kept every family the collector reads, and attached the pod's identity
            _query("jvm-families", f'count by (__name__) ({{__name__=~"jvm_.*",job="kubex-jvm-endpoint",namespace="{JVM_NAMESPACE}",container="{JVM_CONTAINER}"}})', 9),
            # two gc samples per collector before the window: rate(...[1m20s]) has two samples at the first grid step
            _query("jvm-gc-history", f'count_over_time(jvm_gc_collection_seconds_sum{{job="kubex-jvm-endpoint",namespace="{JVM_NAMESPACE}"}}[1m]) >= 2', len(JVM_GC)),
            _query("jvm-survey", f'survey_info{{k8s_namespace_name="{JVM_NAMESPACE}"}}', 1),
        ],
    ),
    forwarder=ForwarderSpec(
        window_seconds=240,
        collection=Collection(interval="minutes", interval_size=3, sample_rate=1),
    ),
    resources=["workload.yaml"],
    lifecycle=[
        Wait(kind="deployment", name="web", namespace=NAMESPACE, condition="Available", timeout=600),
        Wait(kind="job", name="done", namespace=NAMESPACE, condition="Complete", timeout=600),
    ],
    snapshot_resources=("resourcequotas", "namespaces", "deployments", "statefulsets", "daemonsets", "jobs", "cronjobs"),
    files=BASE_FILES
    | frozenset(JVM_FILES)
    | {
        "container/events.csv",
        "container/ephemeral_storage_request.csv",
        "node/ephemeral_storage_request.csv",
        "node/ephemeral_storage_reservation_percent.csv",
        "rq/attributes.csv",
        "rq/config.csv",
        "rq/cpu_limits.csv",
        "rq/cpu_requests.csv",
        "rq/mem_limits.csv",
        "rq/mem_requests.csv",
        "rq/pods.csv",
    },
)

CLUSTER = NAME
TOLERANCE = 1e-6  # %f series: worst-case print error 5e-7
ALL_NODES = {"kubernetes.io/os": "linux"}
CONTAINERS = [
    ("web", "app"), ("web", "proxy"), ("db", "db"), ("agent", "agent"), ("batch", "work"),
    ("tick", "tick"), ("solo", "solo"), ("done", "work"), ("failed", "fail"),
]  # fmt: skip
ENTITY_TYPES = {
    "web": "Deployment", "db": "StatefulSet", "agent": "DaemonSet", "batch": "Job",
    "tick": "CronJob", "solo": "Pod", "done": "Job", "failed": "Pod",
}  # fmt: skip
OWNER_RESOURCE = {
    "Deployment": "deployments", "StatefulSet": "statefulsets", "DaemonSet": "daemonsets",
    "Job": "jobs", "CronJob": "cronjobs",
}  # fmt: skip
TERMINAL = {"done", "failed"}
CONTROLLERS = ["web", "db", "agent", "batch", "tick"]  # entities the collector sizes
KEYS = ["ClusterName", "Namespace", "EntityName", "EntityType", "ContainerName"]
CONTAINER_IDS = [f"{e}-{c}" for e, c in CONTAINERS]


# --- Kubernetes truth, read from the snapshots --------------------------------


def _pods(snapshot, entity):
    return [
        p
        for p in snapshot.pods
        if p["metadata"]["namespace"] == NAMESPACE and p["metadata"].get("labels", {}).get(ENTITY_LABEL) == entity
    ]


def _running(snapshot, entity):
    return [p for p in _pods(snapshot, entity) if p["status"].get("phase") == "Running"]


def _spec(oracle, entity, container):
    """The container (regular or init) of the entity's first pod."""

    spec = _pods(oracle.primary, entity)[0]["spec"]
    return next(c for c in spec["containers"] + spec.get("initContainers", []) if c["name"] == container)


def _statuses(pod, container):
    status = pod["status"]
    return [s for s in status.get("containerStatuses", []) + status.get("initContainerStatuses", []) if s["name"] == container]


def _object(oracle, resource, name, namespace=NAMESPACE):
    return next(
        item
        for item in oracle.primary.objects[resource]
        if item["metadata"]["name"] == name
        and (resource == "namespaces" or item["metadata"].get("namespace") == namespace)
    )


def _owner(oracle, entity):
    """The object the collector reports the entity as: the pod itself for a bare Pod."""

    kind = ENTITY_TYPES[entity]
    return _pods(oracle.primary, entity)[0] if kind == "Pod" else _object(oracle, OWNER_RESOURCE[kind], entity)


def _quota(oracle, name="cr-quota", snapshot=None):
    return next(
        q
        for q in (snapshot or oracle.primary).objects["resourcequotas"]
        if q["metadata"]["namespace"] == NAMESPACE and q["metadata"]["name"] == name
    )


# Kubernetes CPU is whole millicores, so the Decimal product is exact (int(1.001 * 1000) is 1000).
def _mcores(value, where):
    return int(quantity(value, where) * 1000)


def _mib(value, where):
    """The collector floors MiB (common.IntMiB)."""

    return int(quantity(value, where)) // MIB


def _count(value, where):
    return int(quantity(value, where))


# --- archive helpers ----------------------------------------------------------


def _ours(archive, path, namespace=NAMESPACE):
    """The rows of one of this scenario's namespaces; the system pods in other namespaces are not under test."""

    table = archive.csv(path)
    return Csv(path, table.headers, table.where(Namespace=namespace))


def _row(archive, path, entity, container):
    return _ours(archive, path).one(EntityName=entity, ContainerName=container)


def _grid(archive):
    return expected_timestamps(archive.csv("cluster/config.csv").one(Name=CLUSTER)["AuditTime"], SCENARIO.forwarder.collection)


# --- premise: the cluster is what the expectations assume ---------------------


def test_terminal_pods_stay_terminal_and_reserve_resources(run):
    """Without a completed and a failed pod holding requests on W2 the exclusion tests could not fail."""

    for snapshot in run.snapshots:
        done, failed = _pods(snapshot, "done"), _pods(snapshot, "failed")
        assert [(p["status"]["phase"], p["spec"]["nodeName"]) for p in done] == [("Succeeded", W2)], snapshot.label
        assert [(p["status"]["phase"], p["spec"]["nodeName"]) for p in failed] == [("Failed", W2)], snapshot.label
        for resource, expected in (("cpu", Decimal(1)), ("memory", 512 * MIB)):
            total = sum(
                quantity(c["resources"]["requests"][resource], f"{p['metadata']['name']} {resource}")
                for p in done + failed
                for c in p["spec"]["containers"]
            )
            assert total == expected, f"{resource} requested by the terminal pods at {snapshot.label}"


def test_workload_is_steady_through_the_window(run):
    def state(snapshot):
        pods = {
            entity: sorted(
                (
                    p["metadata"]["name"],
                    p["status"].get("phase"),
                    p["spec"].get("nodeName"),
                    sorted((s["name"], s["restartCount"]) for c in ("containerStatuses", "initContainerStatuses") for s in p["status"].get(c, [])),
                )
                for p in _pods(snapshot, entity)
            )
            for entity in ENTITY_TYPES
        }
        return pods, {name: _quota(run.oracle, name, snapshot)["status"]["used"] for name in QUOTAS}

    first = state(run.snapshots[0])
    for snapshot in run.snapshots[1:]:
        assert state(snapshot) == first, f"workload changed between {run.snapshots[0].label} and {snapshot.label}"


def test_quota_status_reports_cpu_under_both_keys(oracle):
    """The rq CPU request series reads used requests.cpu, else cpu (common.QuotaUsageQuery), and the CpuRequest
    attribute keeps whichever of the two the collector reads last (rq.getExistingQuotas). Both are only right if
    Kubernetes reports one used quantity under both keys."""

    for name in QUOTAS:
        used = _quota(oracle, name)["status"]["used"]
        assert quantity(used["cpu"], f"{name} used cpu") == quantity(used["requests.cpu"], f"{name} used requests.cpu")


# --- container/ ---------------------------------------------------------------


@pytest.mark.parametrize("path", ["container/attributes.csv", "container/config.csv"])
def test_container_identities(archive, path):
    """One row per container; the standard init container `setup` has none."""

    rows = _ours(archive, path).rows
    assert sorted((r["EntityName"], r["EntityType"], r["ContainerName"]) for r in rows) == sorted(
        (e, ENTITY_TYPES[e], c) for e, c in CONTAINERS
    )
    assert {r["ClusterName"] for r in rows} == {CLUSTER}


@pytest.mark.parametrize("entity,container", CONTAINERS, ids=CONTAINER_IDS)
def test_attribute_identity_columns(archive, entity, container):
    row = _row(archive, "container/attributes.csv", entity, container)
    assert row["ContainerType"] == ("NativeSidecarInit" if (entity, container) == ("web", "proxy") else "Regular")
    assert (row["VirtualTechnology"], row["VirtualDomain"], row["VirtualDatacenter"]) == ("Containers", CLUSTER, NAMESPACE)
    assert row["VirtualCluster"] == entity
    assert (row["CreatedByKind"], row["CreatedByName"]) == (ENTITY_TYPES[entity], entity)


SPEC_COLUMNS = [
    ("CpuRequest", "requests", "cpu"),
    ("CpuLimit", "limits", "cpu"),
    ("MemoryRequest", "requests", "memory"),
    ("MemoryLimit", "limits", "memory"),
]
ATTRIBUTE_CASES = [(e, c, *column) for e, c in CONTAINERS for column in SPEC_COLUMNS]


# Whole mcores and MiB from the last sample; a terminated container has no request or limit series.
@pytest.mark.parametrize(
    "entity,container,column,kind,resource", ATTRIBUTE_CASES, ids=["-".join(case[:3]) for case in ATTRIBUTE_CASES]
)
def test_request_and_limit_attributes(archive, oracle, entity, container, column, kind, resource):
    row = _row(archive, "container/attributes.csv", entity, container)
    if entity in TERMINAL:
        expected = ""
    else:
        value = _spec(oracle, entity, container)["resources"][kind][resource]
        where = f"{entity} {container} {kind} {resource}"
        expected = str(_mcores(value, where) if resource == "cpu" else _mib(value, where))
    assert row[column] == expected


SPEC_SERIES = [
    ("container/cpu_request.csv", "CpuRequest", "requests", "cpu"),
    ("container/cpu_limit.csv", "CpuLimit", "limits", "cpu"),
    ("container/memory_request.csv", "MemoryRequest", "requests", "memory"),
    ("container/memory_limit.csv", "MemoryLimit", "limits", "memory"),
]


@pytest.mark.parametrize("path", [case[0] for case in SPEC_SERIES])
def test_request_and_limit_series_follow_the_grid(archive, path):
    identities = [(CLUSTER, NAMESPACE, e, ENTITY_TYPES[e], c) for e, c in CONTAINERS if e not in TERMINAL]
    assert_metric_grid(_ours(archive, path), KEYS, identities, _grid(archive))


# Series keep the raw value: mcores for CPU, MiB for memory. db's 1001m is 1001.000000 here (%f rounds
# 1000.9999999999999), and its attribute is rounded to 1001 (common.IntMCores).
@pytest.mark.parametrize("path,column,kind,resource", SPEC_SERIES, ids=[case[0] for case in SPEC_SERIES])
def test_request_and_limit_series_match_the_spec(archive, oracle, path, column, kind, resource):
    for row in _ours(archive, path):
        entity, container = row["EntityName"], row["ContainerName"]
        value = float(quantity(_spec(oracle, entity, container)["resources"][kind][resource], f"{entity} {container}"))
        expected = value * 1000 if resource == "cpu" else value / MIB
        assert float(row[column]) == pytest.approx(expected, abs=TOLERANCE), f"{path} {entity}/{container} at {row['MetricTime']}"


@pytest.mark.parametrize("entity,container", CONTAINERS, ids=CONTAINER_IDS)
def test_power_state(archive, entity, container):
    row = _row(archive, "container/attributes.csv", entity, container)
    assert row["PowerState"] == ("Terminated" if entity in TERMINAL else "Running")


def test_current_size_series_follow_the_grid(archive):
    identities = [(CLUSTER, NAMESPACE, e, ENTITY_TYPES[e], c) for e, c in CONTAINERS if e in CONTROLLERS]
    assert_metric_grid(_ours(archive, "container/current_size.csv"), KEYS, identities, _grid(archive))


# An active Job's size is its configured parallelism, not its running pods. mixed runs one of its two parallel pods,
# which tells the two apart; batch runs both.
ACTIVE_JOBS = {"batch": NAMESPACE, "mixed": CHURN}


def _size(oracle, entity):
    if entity in ACTIVE_JOBS:
        return _object(oracle, "jobs", entity, ACTIVE_JOBS[entity])["spec"]["parallelism"]
    return len(_running(oracle.primary, entity))


def test_current_size_series_match_running_pods(archive, oracle):
    for row in _ours(archive, "container/current_size.csv"):
        assert float(row["CurrentSize"]) == _size(oracle, row["EntityName"]), f"{row['EntityName']} at {row['MetricTime']}"


def test_current_size_series_of_a_partly_finished_job(archive, oracle):
    rows = _ours(archive, "container/current_size.csv", CHURN)
    mixed = Csv(rows.path, rows.headers, rows.where(EntityName="mixed"))
    assert_metric_grid(mixed, KEYS, [(CLUSTER, CHURN, "mixed", "Job", "mixed")], _grid(archive))
    for row in mixed:
        assert float(row["CurrentSize"]) == _size(oracle, "mixed"), f"mixed at {row['MetricTime']}"


# Bare pods have no size. A Job that finished before the window has no active samples, so its size is blank.
@pytest.mark.parametrize("entity", CONTROLLERS + ["solo", "failed", "done", "mixed"])
def test_current_size_attribute(archive, oracle, entity):
    expected = "" if entity in ("solo", "failed", "done") else str(_size(oracle, entity))
    rows = _ours(archive, "container/attributes.csv", ACTIVE_JOBS.get(entity, NAMESPACE)).where(EntityName=entity)
    assert rows
    for row in rows:
        assert row["CurrentSize"] == expected, f"{entity}/{row['ContainerName']}"


@pytest.mark.parametrize("entity,container", CONTAINERS, ids=CONTAINER_IDS)
def test_container_restarts(archive, oracle, entity, container):
    """The lifetime counter: solo exited once at startup, nothing else restarted."""

    expected = sum(s["restartCount"] for p in _pods(oracle.primary, entity) for s in _statuses(p, container))
    assert _row(archive, "container/attributes.csv", entity, container)["ContainerRestarts"] == str(expected)


@pytest.mark.parametrize("entity", list(ENTITY_TYPES))
def test_qos_class(archive, oracle, entity):
    (expected,) = {p["status"]["qosClass"] for p in _pods(oracle.primary, entity)}
    rows = _ours(archive, "container/attributes.csv").where(EntityName=entity)
    assert [r["QosClass"] for r in rows] == [expected] * len(rows) != []


@pytest.mark.parametrize("entity", list(ENTITY_TYPES))
def test_create_time(archive, oracle, entity):
    expected = datetime.fromisoformat(_owner(oracle, entity)["metadata"]["creationTimestamp"])
    rows = _ours(archive, "container/attributes.csv").where(EntityName=entity)
    assert rows
    for row in rows:
        assert datetime.fromisoformat(row["CreateTime"]) == expected, f"{entity}/{row['ContainerName']}"


@pytest.mark.parametrize("entity", list(ENTITY_TYPES))
def test_current_nodes(archive, oracle, entity):
    """Every node of every pod of the entity, terminal pods included."""

    expected = sorted({p["spec"]["nodeName"] for p in _pods(oracle.primary, entity)})
    for row in _ours(archive, "container/attributes.csv").where(EntityName=entity):
        assert sorted(row["CurrentNodes"].split("|")) == expected, f"{entity}/{row['ContainerName']}"


@pytest.mark.parametrize("entity", list(ENTITY_TYPES))
def test_pod_labels(archive, oracle, entity):
    """The owner's labels merged with every pod's; a label whose value differed would be ';'-joined and fail."""

    expected = prometheus_labels(_owner(oracle, entity)["metadata"].get("labels", {}))
    for pod in _pods(oracle.primary, entity):
        expected.update(prometheus_labels(pod["metadata"].get("labels", {})))
    rows = _ours(archive, "container/attributes.csv").where(EntityName=entity)
    assert rows
    for row in rows:
        collected = {k: v for k, v in label_map(row["PodLabels"]).items() if k.startswith("label_")}
        assert collected == expected, f"{entity}/{row['ContainerName']}"


@pytest.mark.parametrize("entity,container", CONTAINERS, ids=CONTAINER_IDS)
def test_container_labels_carry_the_image(archive, oracle, entity, container):
    """The rest of ContainerLabels is raw series labels (container id, scrape labels) with no further truth."""

    row = _row(archive, "container/attributes.csv", entity, container)
    assert label_map(row["ContainerLabels"])["image_spec"] == _spec(oracle, entity, container)["image"]


# Quota keys per resource, in order of preference: cpu and memory are aliases of their requests.* key, and pods
# is preferred over count/pods. For status.hard the collector takes the tightest value of the first group any quota
# sets, within one quota (rq.getExistingQuotas) and across a namespace's quotas (the namespace quota query in
# container.Metrics).
CPU_REQUEST, CPU_LIMIT = (("requests.cpu", "cpu"),), (("limits.cpu",),)
MEMORY_REQUEST, MEMORY_LIMIT = (("requests.memory", "memory"),), (("limits.memory",),)
PODS = (("pods",), ("count/pods",))


def _tightest(amounts, groups, convert):
    """The collector's value for ``groups`` over a list of status.hard or status.used maps; "" when none sets a key.

    For status.hard the collector takes the minimum over a group's aliases. For status.used it keeps the alias it
    reads last, which equals the minimum because Kubernetes reports one used quantity under both aliases
    (test_quota_status_reports_cpu_under_both_keys)."""

    for keys in groups:
        if values := [convert(a[k], k) for a in amounts for k in keys if k in a]:
            return str(min(values))
    return ""


NAMESPACE_QUOTA = {  # column: (key groups, conversion), read from status.hard of every quota
    "NamespaceCpuRequest": (CPU_REQUEST, _mcores),
    "NamespaceCpuLimit": (CPU_LIMIT, _mcores),
    "NamespaceMemoryRequest": (MEMORY_REQUEST, _mib),
    "NamespaceMemoryLimit": (MEMORY_LIMIT, _mib),
    "NamespacePodsLimit": (PODS, _count),
}


def test_quotas_make_the_tightest_value_differ(oracle):
    """cr-tight's cpu is below its requests.cpu and below cr-quota's, so neither the last key nor the last quota
    gives the tightest value."""

    tight, wide = (_quota(oracle, name)["status"]["hard"] for name in ("cr-tight", "cr-quota"))
    assert quantity(tight["cpu"], "cr-tight cpu") < quantity(tight["requests.cpu"], "cr-tight requests.cpu")
    assert quantity(tight["cpu"], "cr-tight cpu") < quantity(wide["requests.cpu"], "cr-quota requests.cpu")
    assert quantity(tight["limits.cpu"], "cr-tight limits.cpu") < quantity(wide["limits.cpu"], "cr-quota limits.cpu")


@pytest.mark.parametrize("column", NAMESPACE_QUOTA)
def test_namespace_quota_columns(archive, oracle, column):
    groups, convert = NAMESPACE_QUOTA[column]
    expected = _tightest([_quota(oracle, name)["status"]["hard"] for name in QUOTAS], groups, convert)
    rows = _ours(archive, "container/attributes.csv").rows
    assert rows
    for row in rows:
        assert row[column] == expected, f"{row['EntityName']}/{row['ContainerName']}"


def test_namespace_labels(archive, oracle):
    """Namespace labels and annotations; the last-applied annotation is dropped."""

    namespace = _object(oracle, "namespaces", NAMESPACE)["metadata"]
    annotations = {k: v for k, v in namespace["annotations"].items() if k != "kubectl.kubernetes.io/last-applied-configuration"}
    expected = prometheus_labels(namespace["labels"]) | {
        "annotation_" + k.removeprefix("label_"): v for k, v in prometheus_labels(annotations).items()
    }
    rows = _ours(archive, "container/attributes.csv").rows
    assert rows
    for row in rows:
        collected = {k: v for k, v in label_map(row["NamespaceLabels"]).items() if k.startswith(("label_", "annotation_"))}
        assert collected == expected, f"{row['EntityName']}/{row['ContainerName']}"


@pytest.mark.parametrize("entity,container", CONTAINERS, ids=CONTAINER_IDS)
def test_runtimes_come_from_the_survey(archive, entity, container):
    expected = [{"name": RUNTIMES[entity, container]}] if (entity, container) in RUNTIMES else []
    assert json.loads(_row(archive, "container/attributes.csv", entity, container)["Runtimes"]) == expected


@pytest.mark.parametrize("entity,container", CONTAINERS, ids=CONTAINER_IDS)
def test_container_config(archive, oracle, entity, container):
    """HwTotalMemory is cAdvisor's memory limit in MiB; a terminated container has no cAdvisor series."""

    row = _row(archive, "container/config.csv", entity, container)
    limit = _spec(oracle, entity, container)["resources"]["limits"]["memory"]
    assert row["HwTotalMemory"] == ("" if entity in TERMINAL else str(_mib(limit, f"{entity} {container} limit")))
    assert row["GpuMemoryTotal"] == ""
    assert (row["OsName"], row["HwManufacturer"]) == ("Linux", "CONTAINERS")
    assert row["AuditTime"] == archive.csv("cluster/config.csv").one(Name=CLUSTER)["AuditTime"]


# --- rq/ ----------------------------------------------------------------------


@pytest.mark.parametrize("path", ["rq/config.csv", "rq/attributes.csv"])
def test_quota_is_described_once(archive, path):
    assert sorted((r["ClusterName"], r["Namespace"], r["RqName"]) for r in archive.csv(path)) == [
        (CLUSTER, NAMESPACE, name) for name in sorted(QUOTAS)
    ]


@pytest.mark.parametrize("name", QUOTAS)
def test_quota_description(archive, oracle, name):
    row = archive.csv("rq/attributes.csv").one(Namespace=NAMESPACE, RqName=name)
    quota = _quota(oracle, name)
    assert (row["VirtualTechnology"], row["VirtualDomain"], row["VirtualDatacenter"]) == ("ResourceQuota", CLUSTER, NAMESPACE)
    assert datetime.fromisoformat(row["CreateTime"]) == datetime.fromisoformat(quota["metadata"]["creationTimestamp"])
    hard = quota["status"]["hard"]
    assert Counter(filter(None, row["ResourceMetadata"].split("|"))) == Counter(
        f"{k}: {float(quantity(v, f'hard {k}')):.2f}" for k, v in hard.items()
    )


QUOTA_ATTRIBUTES = {  # column: (status field, key groups, conversion); a quota without the key leaves it blank
    "CpuLimit": ("used", CPU_LIMIT, _mcores),
    "CpuRequest": ("used", CPU_REQUEST, _mcores),
    "MemoryLimit": ("used", MEMORY_LIMIT, _mib),
    "MemoryRequest": ("used", MEMORY_REQUEST, _mib),
    "CurrentSize": ("used", PODS, _count),
    **{column: ("hard", groups, convert) for column, (groups, convert) in NAMESPACE_QUOTA.items()},
}


@pytest.mark.parametrize("name", QUOTAS)
@pytest.mark.parametrize("column", QUOTA_ATTRIBUTES)
def test_quota_attributes(archive, oracle, column, name):
    field, groups, convert = QUOTA_ATTRIBUTES[column]
    expected = _tightest([_quota(oracle, name)["status"][field]], groups, convert)
    assert archive.csv("rq/attributes.csv").one(Namespace=NAMESPACE, RqName=name)[column] == expected


QUOTA_SERIES = [  # path, column, key groups, factor from Kubernetes' base unit
    ("rq/cpu_limits.csv", "CpuLimits", CPU_LIMIT, 1000),
    ("rq/cpu_requests.csv", "CpuRequests", CPU_REQUEST, 1000),
    ("rq/mem_limits.csv", "MemLimits", MEMORY_LIMIT, 1),
    ("rq/mem_requests.csv", "MemRequests", MEMORY_REQUEST, 1 / MIB),
    ("rq/pods.csv", "PodsLimits", PODS, 1),
]


def _used(oracle, name, groups):
    """status.used of the first key group the quota sets (common.QuotaUsageQuery), None when it sets none."""

    used = _quota(oracle, name)["status"]["used"]
    return next((quantity(used[k], f"{name} used {k}") for keys in groups for k in keys if k in used), None)


@pytest.mark.parametrize("path,column,groups,factor", QUOTA_SERIES, ids=[case[0] for case in QUOTA_SERIES])
def test_quota_series_follow_the_grid(archive, oracle, path, column, groups, factor):
    """One identity per quota that sets the file's key: cr-tight has no memory or pods key."""

    identities = [(CLUSTER, NAMESPACE, name) for name in QUOTAS if _used(oracle, name, groups) is not None]
    assert_metric_grid(archive.csv(path), ["ClusterName", "Namespace", "RqName"], identities, _grid(archive))


@pytest.mark.parametrize("path,column,groups,factor", QUOTA_SERIES, ids=[case[0] for case in QUOTA_SERIES])
def test_quota_series_match_status_used(archive, oracle, path, column, groups, factor):
    for row in archive.csv(path):
        expected = float(_used(oracle, row["RqName"], groups)) * factor
        assert float(row[column]) == pytest.approx(expected, abs=TOLERANCE), f"{path} {row['RqName']} at {row['MetricTime']}"


# --- node/, node_group/, cluster/: terminated pods are excluded ---------------
# The oracle counts only Running pods' live containers and running native sidecars, the collector's
# common.FilterTerminatedContainers rule. done and failed would add 1000m and
# 512Mi of requests and 2000m and 1024Mi of limits to W2, the group and the cluster if they were counted.

W2_SELECTOR, GROUP_SELECTOR = {"kubernetes.io/hostname": W2}, {GROUP_LABEL: GROUP}
EXCLUDED_SERIES = [  # path, identity column, identity, selector, column, calculation, resource, factor from cores and bytes
    ("node/cpu_request.csv", "NodeName", W2, W2_SELECTOR, "CpuRequest", "requests", "cpu", 1000),
    ("node/memory_request.csv", "NodeName", W2, W2_SELECTOR, "MemoryRequest", "requests", "memory", 1 / MIB),
    ("node/cpu_limit.csv", "NodeName", W2, W2_SELECTOR, "CpuLimit", "limits", "cpu", 1000),
    ("node/memory_limit.csv", "NodeName", W2, W2_SELECTOR, "MemoryLimit", "limits", "memory", 1 / MIB),
    ("node/pod_count.csv", "NodeName", W2, W2_SELECTOR, "PodCount", "pod_count", None, 1),
    ("node_group/cpu_requests.csv", "NodeGroupName", GROUP, GROUP_SELECTOR, "CpuRequests", "requests", "cpu", 1),
    ("node_group/memory_requests.csv", "NodeGroupName", GROUP, GROUP_SELECTOR, "MemoryRequests", "requests", "memory", 1 / MIB),
    ("cluster/cpu_requests.csv", "Name", CLUSTER, ALL_NODES, "CpuRequests", "requests", "cpu", 1),
    ("cluster/memory_requests.csv", "Name", CLUSTER, ALL_NODES, "MemoryRequests", "requests", "memory", 1 / MIB),
]  # fmt: skip


@pytest.mark.parametrize("path,identity_column,identity,selector,column,calculation,resource,factor", EXCLUDED_SERIES, ids=[case[0] for case in EXCLUDED_SERIES])
def test_terminal_pods_are_excluded_from_series(archive, oracle, path, identity_column, identity, selector, column, calculation, resource, factor):
    expected = (oracle.pod_count(selector) if calculation == "pod_count" else getattr(oracle, calculation)(resource, selector)) * factor
    rows = archive.csv(path).where(**{identity_column: identity})
    assert sorted(r["MetricTime"] for r in rows) == _grid(archive), f"{path} {identity}"
    for row in rows:
        assert float(row[column]) == pytest.approx(expected, abs=TOLERANCE), f"{path} {identity} at {row['MetricTime']}"


EXCLUDED_ATTRIBUTES = [  # path, identity column, identity, selector
    ("node/attributes.csv", "NodeName", W2, W2_SELECTOR),
    ("node_group/attributes.csv", "NodeGroupName", GROUP, GROUP_SELECTOR),
    ("cluster/attributes.csv", "Name", CLUSTER, ALL_NODES),
]
EXCLUDED_ATTRIBUTE_CASES = [(*entity, *column) for entity in EXCLUDED_ATTRIBUTES for column in SPEC_COLUMNS]


# The true totals in whole mcores and MiB; cpu is rounded so float error in the oracle sum cannot hide a lost millicore.
@pytest.mark.parametrize(
    "path,identity_column,identity,selector,column,kind,resource",
    EXCLUDED_ATTRIBUTE_CASES,
    ids=[f"{case[0]}-{case[4]}" for case in EXCLUDED_ATTRIBUTE_CASES],
)
def test_terminal_pods_are_excluded_from_attributes(archive, oracle, path, identity_column, identity, selector, column, kind, resource):
    total = getattr(oracle, kind)(resource, selector)
    expected = round(total * 1000) if resource == "cpu" else int(total) // MIB
    assert int(archive.csv(path).one(**{identity_column: identity})[column]) == expected


# --- container/: restart events, max_restarts and the request series of a churning CronJob ------
# crash restarts every ~102s and churn starts a pod every minute, both pinned to W1 in cr-churn. Truth
# is the snapshots: Kubernetes reports each restart as a lastState and a new running startedAt.

LAG = timedelta(seconds=30)  # a restart can be up to half a snapshot interval older than the snapshot that sees it
WINDOW = timedelta(minutes=3)


def _time(value):
    return datetime.fromisoformat(value)


def _audit_time(archive):
    return _time(archive.csv("cluster/config.csv").one(Name=CLUSTER)["AuditTime"])


def _crash(oracle):
    """The crash container's status in every snapshot, oldest first."""

    return [
        s
        for snapshot in oracle.snapshots
        for p in snapshot.pods
        if (p["metadata"]["namespace"], p["metadata"]["name"]) == (CHURN, "crash")
        for s in _statuses(p, "crash")
    ]


def _finished(oracle):
    """finishedAt and exit code of every termination a snapshot saw as lastState."""

    terminated = (s.get("lastState", {}).get("terminated") for s in _crash(oracle))
    return {_time(t["finishedAt"]): t["exitCode"] for t in terminated if t}


def _restarts(oracle):
    """startedAt of every restarted container a snapshot saw running."""

    return {_time(s["state"]["running"]["startedAt"]) for s in _crash(oracle) if s["restartCount"] >= 1 and "running" in s["state"]}


def test_crash_cadence(oracle):
    """Without the capped back-off the restarts spread out to 300s and the tests below would have nothing to match."""

    counts = [s["restartCount"] for s in _crash(oracle)]
    assert all(0 <= b - a <= 1 for a, b in zip(counts, counts[1:])), f"restartCount between snapshots: {counts}"
    finished = _finished(oracle)
    assert len(_restarts(oracle)) >= 2
    assert set(finished.values()) == {42}
    times = sorted(finished)
    assert all(b - a <= timedelta(seconds=115) for a, b in zip(times, times[1:])), f"finishedAt: {times}"


def test_restart_events(archive, oracle):
    finished, at = _finished(oracle), _audit_time(archive)
    rows = _ours(archive, "container/events.csv", CHURN)
    crash = [r for r in rows if r["EntityName"] == "crash"]
    for row in crash:
        assert (row["EntityType"], row["ContainerName"]) == ("Pod", "crash")
        assert row["ExitCode"] == "42"
        assert row["IsPid1"] == "true"  # decode check only: the restart query encodes no pid1 (container makeRestartEventQuery)
        assert _time(row["EventTime"]) in finished, f"no termination at {row['EventTime']}"
    times = [_time(r["EventTime"]) for r in crash]
    assert len(set(times)) == len(times), f"repeated EventTime in {sorted(times)}"
    # events come from a 40s increase evaluated every 20s; 60s covers exit to counter, scrape and step
    certain = [f for f in finished if at - WINDOW <= f <= at - timedelta(seconds=60)]
    assert certain
    assert all(times.count(f) == 1 for f in certain), f"certain terminations {sorted(certain)} against events {sorted(times)}"
    assert [r for r in rows if r["EntityName"] != "crash"] == []
    assert _ours(archive, "container/events.csv").rows == []


def test_max_restarts_match_restarts(archive, oracle):
    """Each 1 is one observed restart within the last minute plus the widened query window (container
    restartsWorkloadBaseQuery, common.adjustedInterval)."""

    restarts, at = _restarts(oracle), _audit_time(archive)
    table = archive.csv("container/max_restarts.csv")
    crash = Csv(table.path, table.headers, table.where(Namespace=CHURN, EntityName="crash"))
    assert_metric_grid(crash, KEYS, [(CLUSTER, CHURN, "crash", "Pod", "crash")], _grid(archive))
    series = sorted((_time(r["MetricTime"]), float(r["MaxRestarts"])) for r in crash)
    assert {v for _, v in series} <= {0.0, 1.0}, series
    matched = set()
    for step, value in series:
        if value:
            near = [r for r in sorted(restarts) if step - timedelta(seconds=60) - LAG < r <= step and r not in matched]
            assert near, f"MaxRestarts 1 at {step} with no unmatched restart in {sorted(restarts)}"
            matched.add(near[0])
    lost = [r for r in restarts if at - timedelta(seconds=240) < r <= at - LAG and r not in matched]
    assert not lost, f"restarts {sorted(lost)} left no MaxRestarts 1: {series}"
    quiet = [r for r in table if r["Namespace"] == NAMESPACE or (r["Namespace"] == CHURN and r["EntityName"] != "crash")]
    assert quiet
    assert all(float(r["MaxRestarts"]) == 0 for r in quiet), [r for r in quiet if float(r["MaxRestarts"])]


def test_max_restarts_follow_the_grid(archive):
    """One row per owner container and step: web, agent and batch run two pods each, which must not give a row per pod."""

    identities = [(CLUSTER, NAMESPACE, e, ENTITY_TYPES[e], c) for e, c in CONTAINERS if e not in TERMINAL]
    assert_metric_grid(_ours(archive, "container/max_restarts.csv"), KEYS, identities, _grid(archive))


def _churn_pods(oracle, entity):
    """Pods of an owner in cr-churn, the latest status per uid over all snapshots."""

    return {p["metadata"]["uid"]: p for s in oracle.snapshots for p in s.pods if p["metadata"]["namespace"] == CHURN and p["metadata"]["name"].startswith(f"{entity}-")}


def _spans(oracle, entity):
    """The (startedAt, finishedAt or None) of the owner's container in each of its cr-churn pods; the container is named like the owner."""

    spans = []
    for pod in _churn_pods(oracle, entity).values():
        state = next((s["state"].get("running") or s["state"].get("terminated") for s in _statuses(pod, entity)), None)
        if state:  # no state while the pod is still pending
            spans.append((_time(state["startedAt"]), _time(state["finishedAt"]) if "finishedAt" in state else None))
    return spans


def test_churn_request_series_cover_the_grid(archive, oracle):
    """One churn pod is always running, so a series that spans the grid exists; the collector merges the pods' series,
    keeping the largest value per timestamp (containerWorkloadProducer.collectResource)."""

    spans = _spans(oracle, "churn")
    for step in map(_time, _grid(archive)):
        assert any(start <= step and (end is None or end > step) for start, end in spans), f"no churn pod running at {step}: {spans}"
    rows = _ours(archive, "container/ephemeral_storage_request.csv", CHURN)
    rows = Csv(rows.path, rows.headers, rows.where(EntityName="churn"))
    assert_metric_grid(rows, KEYS, [(CLUSTER, CHURN, "churn", "CronJob", "churn")], _grid(archive))
    container = next(c for c in next(iter(_churn_pods(oracle, "churn").values()))["spec"]["containers"] if c["name"] == "churn")
    expected = float(quantity(container["resources"]["requests"]["ephemeral-storage"], "churn ephemeral-storage request"))
    for row in rows:
        assert float(row["EphemeralStorageRequest"]) == pytest.approx(expected, abs=TOLERANCE), f"at {row['MetricTime']}"


FINISHED_AND_RUNNING = {"churn": "CronJob", "mixed": "Job"}  # owners in cr-churn that keep finished pods next to a running one


@pytest.mark.parametrize("entity", FINISHED_AND_RUNNING)
def test_power_state_of_owners_with_finished_pods(archive, oracle, entity):
    """Running while any pod of the owner runs the container, however many finished pods the owner keeps. The collector
    keeps the state of the owner's pod series with the latest sample, Running on equal times (the powerSt case of
    container getContainerMetric); the finished pods' series last as long as the running pod's."""

    spans, at = _spans(oracle, entity), _audit_time(archive)
    assert any(end is not None and end <= at for _, end in spans), f"no {entity} pod finished before {at}: {spans}"
    assert any(start <= at and (end is None or end > at) for start, end in spans), f"no {entity} pod running at {at}: {spans}"
    rows = _ours(archive, "container/attributes.csv", CHURN).where(EntityName=entity)
    assert [(r["EntityType"], r["ContainerName"], r["PowerState"]) for r in rows] == [(FINISHED_AND_RUNNING[entity], entity, "Running")]


# --- container/: JVM exporter -------------------------------------------------
# One pod serves the JVM series, so the owner's average and maximum are the pod's value. Every expected value derives
# from the fixture constants; the hand-computed check below catches a constant edited without its consequences.

JVM_EXACT = {"abs": TOLERANCE}  # gauges and their sums, printed with %f
JVM_RATE = {"rel": 1e-2}  # rate() of a constant-rate counter: scrape-latency jitter only (~1e-4); a lost collector moves it by 20 %
JVM_WORKLOADS = {  # stem: (value, tolerance)
    "jvm_heap_used_mib": (JVM_USED["heap"] / MIB, JVM_EXACT),
    "jvm_non_heap_used_mib": (JVM_USED["nonheap"] / MIB, JVM_EXACT),
    "jvm_buffers_used_mib": (sum(JVM_BUFFERS.values()) / MIB, JVM_EXACT),
    "jvm_post_gc_used_mib": (sum(JVM_POST_GC.values()) / MIB, JVM_EXACT),
    "jvm_thread_count": (JVM_THREADS, JVM_EXACT),
    "jvm_gc_overhead_pct": (100 * sum(rate for _, rate, _, _ in JVM_GC.values()), JVM_RATE),
}
assert {k: v for k, (v, _) in JVM_WORKLOADS.items()} == pytest.approx(
    {"jvm_heap_used_mib": 300, "jvm_non_heap_used_mib": 96.5, "jvm_buffers_used_mib": 8.5,
     "jvm_post_gc_used_mib": 124, "jvm_thread_count": 42, "jvm_gc_overhead_pct": 2.5}
)  # fmt: skip
JVM_IDENTITY = (CLUSTER, JVM_NAMESPACE, JVM_ENTITY, "Deployment", JVM_CONTAINER)


def test_jvm_attributes_come_from_the_exporter(archive):
    """Heap sizes in float MiB and the runtime details from the JMX series (the jvmRuntimeInfo, heapInit
    and heapMax cases of container getContainerMetric, container writeAttrs). Beyla also surveys this container as
    java; the exporter's entry replaces it by name (Runtimes.updateRuntime), so there is one runtime, not two."""

    row = _ours(archive, "container/attributes.csv", JVM_NAMESPACE).one(EntityName=JVM_ENTITY, ContainerName=JVM_CONTAINER)
    assert row["EntityType"] == "Deployment"
    assert row["JvmHeapInitMib"] == f"{JVM_HEAP['init'] / MIB:f}"
    assert row["JvmHeapMaxMib"] == f"{JVM_HEAP['max'] / MIB:f}"
    details = {"type": "java", "data": {"name": JVM_RUNTIME["runtime"], "vendor": JVM_RUNTIME["vendor"]}}
    assert json.loads(row["Runtimes"]) == [{"name": "java", "version": JVM_RUNTIME["version"], "runtimeDetails": details}]
    assert label_map(row["ContainerLabels"])["runtime.kubex.ai"] == "java"


def test_other_containers_have_no_jvm_heap(archive):
    """db is surveyed as java but exports no JVM series, so it has no runtime details and no heap
    (container writeAttrs)."""

    table = archive.csv("container/attributes.csv")
    others = [r for r in table if (r["Namespace"], r["EntityName"], r["ContainerName"]) != (JVM_NAMESPACE, JVM_ENTITY, JVM_CONTAINER)]
    assert others
    assert [row_label(r, KEYS) for r in others if r["JvmHeapInitMib"] or r["JvmHeapMaxMib"]] == []


@pytest.mark.parametrize("path", JVM_FILES)
def test_jvm_workloads_match_the_fixture(archive, path):
    """Memory files are MiB for both aggregators (container getJvmWorkloads). The GC file is the rate at each step, not
    an `_over_time` (gcOverheadPct in getJvmWorkloads)."""

    agg, stem = path.removeprefix("container/").removesuffix(".csv").split("_", 1)
    column = "".join(word.capitalize() for word in f"{agg}_{stem}".split("_"))
    want, tolerance = JVM_WORKLOADS[stem]
    table = archive.csv(path)
    assert_metric_grid(table, KEYS, [JVM_IDENTITY], _grid(archive))
    for row in table:
        assert float(row[column]) == pytest.approx(want, **tolerance), f"{path} {row_label(row, KEYS)}"
