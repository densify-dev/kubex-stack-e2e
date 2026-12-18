"""Duplicate kube-state-metrics series.

kube-state-metrics runs two replicas, as an HA install does. Each serves every object, so Prometheus holds two
copies of every kube-state-metrics series that differ only in `instance`. Each container, quota and node must
still be reported once: a container's requests, its power state, a quota's usage, a node's reservation and
taints, and an HPA's target metrics. Two targets that differ only in their container must both be kept. Pod quotas under `pods` and `count/pods` check which key the collector
prefers.
"""

from __future__ import annotations

from collections import Counter

import pytest

from harness.archive import Csv, assert_metric_grid, expected_timestamps
from harness.universal import *  # noqa: F403 - collected as this scenario's tests
from harness.oracle import quantity
from harness.spec import (
    BASE_FILES,
    CLUSTER_NAME_PREFIX,
    ClusterSpec,
    Collection,
    ForwarderSpec,
    Node,
    PrometheusQuery,
    PrometheusSpec,
    ScenarioSpec,
    StackSpec,
    Taint,
    Wait,
)

NAME = "ksm-replicas"
NAMESPACE = "ksmr-workload"
GROUP_LABEL, GROUP = "topology.kubex.ai/node-group", "ksmr-workers"
ENTITY_LABEL = "stack-e2e.kubex.ai/entity"
_SYSTEM_NODE = {"stack-e2e-system": "system"}
_CONTROL_PLANE_TOLERATION = [
    {"key": "node-role.kubernetes.io/control-plane", "operator": "Exists", "effect": "NoSchedule"}
]
# Two taints, one with a value; PreferNoSchedule leaves the pinned workload schedulable
W1_TAINTS = [
    Taint(key="stack-e2e.kubex.ai/ksmr", value="dup", effect="PreferNoSchedule"),
    Taint(key="stack-e2e.kubex.ai/spare", effect="PreferNoSchedule"),
]
CLUSTER_SPEC = ClusterSpec(
    control_planes=[Node(labels=_SYSTEM_NODE)], workers=[Node(labels={GROUP_LABEL: GROUP}, taints=W1_TAINTS)]
)
CP, W1 = CLUSTER_SPEC.node_names(CLUSTER_NAME_PREFIX + NAME)
QUOTA_USED_CPU = 0.25  # web's 250m from workload.yaml; done has finished and released its share
PODS_USED, COUNT_PODS_USED = 1, 2  # pods counts only web; count/pods also counts the finished done pod
POD_QUOTAS = ("ksmr-count", "ksmr-pods")  # the quotas with a pod key, from workload.yaml
MIB = 2**20
# web-hpa's target metrics as workload.yaml declares them and kube-state-metrics exports them (percent, bytes)
HPA_TARGETS = {("cpu", "utilization"): 50, ("memory", "average"): 64 * MIB}
# duo-hpa's ContainerResource CPU utilization targets (percent) per container, as workload.yaml declares them
DUO_NAMESPACE, DUO_TARGETS = "ksmr-duo", {"main": 40, "sidecar": 90}
# only the keys the quotas set produce files (rq.Metrics); one HPA file per spec field and target metric type
RQ_FILES = ("rq/attributes.csv", "rq/config.csv", "rq/cpu_requests.csv", "rq/pods.csv")
HPA_FILES = tuple(
    f"container/hpa_{stem}.csv"
    for stem in ("min_replicas", "max_replicas", "current_replicas", "cpu_target_utilization", "memory_target_avg")
)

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
                    "replicas": 2,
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
    prometheus=PrometheusSpec(
        queries=[
            # every node is served by both replicas, so both targets are scraped
            PrometheusQuery("ksm-twice", "count by (node) (kube_node_info) == 2", min_results=2),
            PrometheusQuery(
                "done-succeeded", f'kube_pod_status_phase{{namespace="{NAMESPACE}",pod=~"done-.*",phase="Succeeded"}} == 1'
            ),
            PrometheusQuery(
                "quota-used",
                f'abs(max(kube_resourcequota{{namespace="{NAMESPACE}",type="used",resource="requests.cpu"}}) - {QUOTA_USED_CPU}) < 1e-6',
            ),
            # pod usage is final: done has finished and left pods but stays in count/pods
            PrometheusQuery(
                "quota-used-pods",
                f'max by (resourcequota) (kube_resourcequota{{namespace="{NAMESPACE}",type="used",resource="pods"}}) == {PODS_USED}',
            ),
            PrometheusQuery(
                "quota-used-count-pods",
                f'max by (resourcequota) (kube_resourcequota{{namespace="{NAMESPACE}",type="used",resource="count/pods"}}) == {COUNT_PODS_USED}',
                min_results=len(POD_QUOTAS),
            ),
            # each taint and each HPA target metric is served by both replicas
            PrometheusQuery(
                "worker-taints-twice", f'count by (key) (kube_node_spec_taint{{node="{W1}"}}) == 2', min_results=len(W1_TAINTS)
            ),
            PrometheusQuery(
                "hpa-targets-twice",
                f'count by (metric_name) (kube_horizontalpodautoscaler_spec_target_metric{{namespace="{NAMESPACE}"}}) == 2',
                min_results=len(HPA_TARGETS),
            ),
            # duo-hpa's two targets share metric and type, so only the container label separates them
            PrometheusQuery(
                "duo-targets-twice",
                f'count by (container) (kube_horizontalpodautoscaler_spec_target_metric{{namespace="{DUO_NAMESPACE}",horizontalpodautoscaler="duo-hpa"}}) == 2',
                min_results=len(DUO_TARGETS),
            ),
        ],
    ),
    forwarder=ForwarderSpec(
        window_seconds=180,
        collection=Collection(interval="minutes", interval_size=1, sample_rate=1),
    ),
    resources=["workload.yaml"],
    lifecycle=[
        Wait(kind="deployment", name="web", namespace=NAMESPACE),
        Wait(kind="deployment", name="duo", namespace=DUO_NAMESPACE),
        Wait(kind="job", name="done", namespace=NAMESPACE, condition="Complete"),
    ],
    snapshot_resources=("resourcequotas",),
    files=BASE_FILES | frozenset(RQ_FILES) | frozenset(HPA_FILES),
)

CLUSTER = NAME
TOLERANCE = 1e-6  # %f series: worst-case print error 5e-7
KEYS = ["ClusterName", "Namespace", "EntityName", "EntityType", "ContainerName"]
CONTAINERS = [("web", "app", "Deployment"), ("done", "work", "Job")]
CONTAINER_IDS = [f"{e}-{c}" for e, c, _ in CONTAINERS]


def _grid(archive):
    return expected_timestamps(archive.csv("cluster/config.csv").one(Name=CLUSTER)["AuditTime"], SCENARIO.forwarder.collection)


def _pods(snapshot, entity):
    return [
        p
        for p in snapshot.pods
        if p["metadata"]["namespace"] == NAMESPACE and p["metadata"].get("labels", {}).get(ENTITY_LABEL) == entity
    ]


def _spec(oracle, entity, container):
    """The container of the entity's first pod."""

    return next(c for c in _pods(oracle.primary, entity)[0]["spec"]["containers"] if c["name"] == container)


def test_kube_state_metrics_runs_twice(run):
    for snapshot in run.snapshots:
        pods = [
            p
            for p in snapshot.pods
            if p["metadata"]["namespace"] == "kubex"
            and p["metadata"].get("labels", {}).get("app.kubernetes.io/name") == "kube-state-metrics"
            and p["status"].get("phase") == "Running"
        ]
        assert len(pods) == 2, f"{len(pods)} running kube-state-metrics pods at {snapshot.label}"


@pytest.mark.parametrize("entity,container,kind", CONTAINERS, ids=CONTAINER_IDS)
def test_container_cpu_request_attribute(archive, oracle, entity, container, kind):
    """A terminated container has no request (it is excluded from the request series)."""

    rows = archive.csv("container/attributes.csv").where(Namespace=NAMESPACE, EntityName=entity, ContainerName=container)
    expected = "" if entity == "done" else str(int(quantity(_spec(oracle, entity, container)["resources"]["requests"]["cpu"], entity) * 1000))
    assert [r["CpuRequest"] for r in rows] == [expected]


def test_container_cpu_request_series(archive, oracle):
    rows = archive.csv("container/cpu_request.csv")
    rows = Csv(rows.path, rows.headers, rows.where(Namespace=NAMESPACE))
    assert_metric_grid(rows, KEYS, [(CLUSTER, NAMESPACE, "web", "Deployment", "app")], _grid(archive))
    expected = float(quantity(_spec(oracle, "web", "app")["resources"]["requests"]["cpu"], "web cpu request")) * 1000
    for row in rows:
        assert float(row["CpuRequest"]) == pytest.approx(expected, abs=TOLERANCE), f"at {row['MetricTime']}"


@pytest.mark.parametrize("entity,container,kind", CONTAINERS, ids=CONTAINER_IDS)
def test_power_state(archive, oracle, entity, container, kind):
    phase = _pods(oracle.primary, entity)[0]["status"]["phase"]
    rows = archive.csv("container/attributes.csv").where(Namespace=NAMESPACE, EntityName=entity, ContainerName=container)
    assert [r["PowerState"] for r in rows] == [{"Running": "Running", "Succeeded": "Terminated"}[phase]]


def _quotas(oracle):
    quotas = oracle.primary.objects["resourcequotas"]
    return {q["metadata"]["name"]: q for q in quotas if q["metadata"]["namespace"] == NAMESPACE}


def test_quota_cpu_requests_series(archive, oracle):
    quota = _quotas(oracle)["ksmr-quota"]
    expected = float(quantity(quota["status"]["used"]["requests.cpu"], "ksmr-quota used requests.cpu")) * 1000
    table = archive.csv("rq/cpu_requests.csv")
    assert_metric_grid(table, ["ClusterName", "Namespace", "RqName"], [(CLUSTER, NAMESPACE, "ksmr-quota")], _grid(archive))
    for row in table:
        assert float(row["CpuRequests"]) == pytest.approx(expected, abs=TOLERANCE), f"at {row['MetricTime']}"


# The node request series deduplicates (common.FilterTerminatedContainers) and the reservation divides by allocatable
# deduplicated per node (the reservation queries in node.Metrics), so neither may count the second replica.
WORKER_SERIES = [
    ("node/cpu_request.csv", "CpuRequest", lambda oracle, selector: oracle.requests("cpu", selector) * 1000),
    ("node/cpu_reservation_percent.csv", "CpuReservationPercent", lambda oracle, selector: oracle.reservation_percent("cpu", selector)),
]


@pytest.mark.parametrize("path,column,truth", WORKER_SERIES, ids=[case[0] for case in WORKER_SERIES])
def test_worker_cpu_series(archive, oracle, path, column, truth):
    rows = archive.csv(path).where(NodeName=W1)
    assert sorted(r["MetricTime"] for r in rows) == _grid(archive)
    expected = truth(oracle, {"kubernetes.io/hostname": W1})
    for row in rows:
        assert float(row[column]) == pytest.approx(expected, abs=TOLERANCE), f"{path} at {row['MetricTime']}"


# --- pod quotas: pods is preferred over count/pods ----------------------------
# Within a quota (rq.getExistingQuotas) and across a namespace's quotas (the namespace quota query in container.Metrics), the
# collector takes pods when it is set and count/pods otherwise, even when count/pods is tighter.


def _pod_key(amounts):
    return "pods" if "pods" in amounts else "count/pods"


def test_pod_quota_premise(oracle):
    """The two keys report different usage and ksmr-pods' count/pods is tighter, so the wrong key shows."""

    quotas = _quotas(oracle)
    assert sorted(n for n, q in quotas.items() if {"pods", "count/pods"} & q["status"]["hard"].keys()) == list(POD_QUOTAS)
    status = quotas["ksmr-pods"]["status"]
    assert quantity(status["used"]["pods"], "used pods") != quantity(status["used"]["count/pods"], "used count/pods")
    assert quantity(status["hard"]["count/pods"], "hard count/pods") < quantity(status["hard"]["pods"], "hard pods")


@pytest.mark.parametrize("quota", POD_QUOTAS)
def test_quota_pod_attributes(archive, oracle, quota):
    status = _quotas(oracle)[quota]["status"]
    row = archive.csv("rq/attributes.csv").one(Namespace=NAMESPACE, RqName=quota)
    used, hard = status["used"], status["hard"]
    assert row["CurrentSize"] == str(int(quantity(used[_pod_key(used)], f"{quota} used"))), f"rq/attributes.csv {quota}"
    assert row["NamespacePodsLimit"] == str(int(quantity(hard[_pod_key(hard)], f"{quota} hard"))), f"rq/attributes.csv {quota}"


def test_quota_pod_series(archive, oracle):
    quotas = _quotas(oracle)
    table = archive.csv("rq/pods.csv")
    identities = [(CLUSTER, NAMESPACE, q) for q in POD_QUOTAS]
    assert_metric_grid(table, ["ClusterName", "Namespace", "RqName"], identities, _grid(archive))
    for row in sorted(table, key=lambda r: (r["MetricTime"], r["RqName"])):  # the first failure is stable
        used = quotas[row["RqName"]]["status"]["used"]
        expected = float(quantity(used[_pod_key(used)], f"{row['RqName']} used"))
        assert float(row["PodsLimits"]) == expected, f"rq/pods.csv {row['RqName']} at {row['MetricTime']}"


def test_namespace_pods_limit(archive, oracle):
    """The tightest pods limit over the namespace's quotas, or the tightest count/pods when no quota sets pods."""

    hards = [q["status"]["hard"] for q in _quotas(oracle).values()]
    key = "pods" if any("pods" in h for h in hards) else "count/pods"
    expected = str(min(int(quantity(h[key], f"hard {key}")) for h in hards if key in h))
    rows = archive.csv("container/attributes.csv").where(Namespace=NAMESPACE)
    assert sorted(r["EntityName"] for r in rows) == sorted(e for e, _, _ in CONTAINERS)
    for row in rows:
        assert row["NamespacePodsLimit"] == expected, f"container/attributes.csv {row['EntityName']}/{row['ContainerName']}"


# --- node taints and HPA target metrics: each listed once ---------------------


@pytest.mark.parametrize("node", [CP, W1])
def test_node_taints(archive, oracle, node):
    """Sorted, not a set, so a taint repeated by the second replica fails (node getNodeTaints)."""

    spec = next(n for n in oracle.primary.nodes if n["metadata"]["name"] == node)["spec"]
    expected = sorted(
        f"{t['key']}={t['value']}:{t['effect']}" if t.get("value") else f"{t['key']}:{t['effect']}"
        for t in spec.get("taints", [])
    )
    assert expected, f"{node} has no taints"
    row = archive.csv("node/attributes.csv").one(NodeName=node)
    assert sorted(filter(None, row["NodeTaints"].split("|"))) == expected, f"node/attributes.csv {node}"


def test_hpa_target_metrics_are_listed_once(archive):
    """The collector's order follows its query loop and is not defined, so the lists compare as multisets."""

    row = archive.csv("container/attributes.csv").one(Namespace=NAMESPACE, EntityName="web", ContainerName="app")
    where = "container/attributes.csv web/app"
    assert row["HpaName"] == "web-hpa", where
    assert Counter(row["HpaTargetMetricName"].split("###")) == Counter(metric for metric, _ in HPA_TARGETS), where
    assert Counter(row["HpaTargetMetrics"].split("###")) == Counter(
        f"{metric}|{kind}|{value:.3f}" for (metric, kind), value in HPA_TARGETS.items()
    ), where


@pytest.mark.parametrize("container", DUO_TARGETS)
def test_hpa_targets_on_different_containers_are_all_listed(archive, container):
    """The target format has no container field, so the two entries differ only in value. The collector lists each
    metric name once, and every container row of duo carries the whole HPA."""

    row = archive.csv("container/attributes.csv").one(Namespace=DUO_NAMESPACE, EntityName="duo", ContainerName=container)
    where = f"container/attributes.csv duo/{container}"
    assert row["HpaName"] == "duo-hpa", where
    assert row["HpaTargetMetricName"] == "cpu", where
    # one type shared by both targets; no single value, so neither target is reported as the HPA's
    assert row["HpaTargetMetricType"] == "utilization", where
    assert row["HpaTargetMetricValue"] == "", where
    assert Counter(row["HpaTargetMetrics"].split("###")) == Counter(
        f"cpu|utilization|{value:.3f}" for value in DUO_TARGETS.values()
    ), where


# web-hpa targets cpu and memory; duo-hpa targets cpu only and has one row per container of duo
HPA_SERIES = [
    (path, [(CLUSTER, NAMESPACE, "web", "Deployment", "app", "web-hpa")]
    + ([] if "memory" in path else [(CLUSTER, DUO_NAMESPACE, "duo", "Deployment", c, "duo-hpa") for c in DUO_TARGETS]))
    for path in HPA_FILES
]


@pytest.mark.parametrize("path,identities", HPA_SERIES, ids=[p.removesuffix(".csv") for p in HPA_FILES])
def test_hpa_series_follow_the_grid(archive, path, identities):
    """One row per HPA, container and grid step: the second replica's copy of each series adds no rows."""

    assert_metric_grid(archive.csv(path), [*KEYS, "HpaName"], identities, _grid(archive))
