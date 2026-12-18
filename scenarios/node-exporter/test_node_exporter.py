"""Node exporter metrics: every node, node group and cluster file the exporter feeds.

A fixture Service named like the chart's real node exporter serves known series for every Kind node,
each with a `node` label, so the collector attributes them by node (the node-label query wrapper,
`queryWrappersMap` in internal/node/node.go).
The two workers form one node group and the control plane is in none, so group results must exclude
the control plane while cluster results include it. The nodes have 2, 4 and 8 CPUs, so core-weighted
group and cluster CPU utilization differs from the node mean. Disk devices and network links the collector
filters out (loopback, each common CNI's internal links, OVS bridges, a VLAN sub-interface and a bond
master) are served too, with rates far above the real ones, so a missing filter changes the result. A second
uplink must still count.
"""

from __future__ import annotations


import pytest

from harness.archive import assert_metric_grid, expected_timestamps
from harness.prometheus import EVENT_WINDOW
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
)

NAME = "node-exporter"
GROUP_LABEL = "topology.kubex.ai/node-group"
GROUP = "ne-workers"
_SYSTEM_NODE = {"stack-e2e-system": "system"}
_CONTROL_PLANE_TOLERATION = [
    {"key": "node-role.kubernetes.io/control-plane", "operator": "Exists", "effect": "NoSchedule"}
]
CLUSTER_SPEC = ClusterSpec(
    control_planes=[Node(labels=_SYSTEM_NODE)],
    workers=[Node(labels={GROUP_LABEL: GROUP}), Node(labels={GROUP_LABEL: GROUP})],
)
NODES = CLUSTER_SPEC.node_names(CLUSTER_NAME_PREFIX + NAME)
CP, W1, W2 = NODES
WORKERS = [W1, W2]

# --- fixture inputs ----------------------------------------------------------

GIB, MIB = 2**30, 2**20
SCALE = {CP: 1, W1: 2, W2: 4}  # multiplies every disk, NIC, OOM and throttle rate below
# (user, system) CPU-seconds per second for each CPU; idle = 1 - user - system. 2, 4 and 8 cores, so the
# core-weighted group and cluster utilization differs from the mean of the node values.
CPU = {
    CP: [(0.10, 0.05)] * 2,
    W1: [(0.40, 0.10), (0.20, 0.10), (0.30, 0.10), (0.10, 0.10)],
    W2: [(0.50, 0.20), (0.30, 0.20)] * 4,
}
MEMORY = {  # node_memory_<field>_bytes gauges
    CP: {"MemTotal": 8 * GIB, "MemFree": 2 * GIB, "Cached": 1 * GIB, "Buffers": 256 * MIB, "SReclaimable": 128 * MIB},
    W1: {"MemTotal": 16 * GIB, "MemFree": 5 * GIB, "Cached": 3 * GIB, "Buffers": 512 * MIB, "SReclaimable": 256 * MIB},
    W2: {"MemTotal": 32 * GIB, "MemFree": 12 * GIB, "Cached": 6 * GIB, "Buffers": 1 * GIB, "SReclaimable": 512 * MIB},
}
# node_network_speed_bytes of each real uplink; ens5 is faster than eth0 on the control plane only
SPEED = {
    CP: {"eth0": 125_000_000, "ens5": 1_250_000_000},
    W1: {"eth0": 1_250_000_000, "ens5": 125_000_000},
    W2: {"eth0": 3_125_000_000, "ens5": 1_250_000_000},
}
# per-second base rates (x SCALE): read_bytes, written_bytes, reads_completed, writes_completed
DISKS = {"vda": (100_000, 300_000, 10, 30), "vdb": (50_000, 100_000, 5, 10)}
# per-second base rates (x SCALE): receive_bytes, transmit_bytes, receive_packets, transmit_packets
# Two real uplinks: both carry node-boundary traffic and both count.
NICS = {"eth0": (1_000_000, 500_000, 1_000, 500), "ens5": (200_000, 100_000, 200, 100)}
# Same on every node, not scaled. The collector excludes dm-.* disks (common.DiskWorkloadQueries) and counts
# only node-boundary traffic: loopback, the internal links each CNI creates, OVS bridges, VLAN sub-interfaces
# and bond masters (counted again in their member NICs) are excluded (common.NetworkTrafficDeviceSelector in
# internal/common/workload.go). The veth's fake speed is above every uplink, so a broken filter wins the max.
DISK_DECOY = ("dm-0", (10_000_000, 10_000_000, 1_000, 1_000))
NIC_DECOYS = [
    "veth1a2b3c",  # generic pod veth
    "cali1a2b3c4d5e6", "tunl0", "vxlan.calico",  # Calico: pod veth, IP-in-IP and VXLAN tunnels
    "lxc1a2b3c4d5e6", "cilium_host",  # Cilium
    "flannel.1", "cni0",  # Flannel
    "eni1a2b3c4d5e6",  # AWS VPC CNI: eni + 11 hex
    "azv1a2b3c4d5e6",  # Azure CNI
    "ovn-k8s-mp0", "genev_sys_6081", "1a2b3c4d5e6f7a8",  # OVN-Kubernetes: management port, Geneve, 15-hex pod veth
    "gke1a2b3c4d5e6",  # GKE without Dataplane V2: gke + hex pod veth
    "br-ex", "breth0",  # OVN-Kubernetes / OpenShift OVS bridges over the uplink
    "eth0.100",  # VLAN sub-interface of an uplink
    "bond0",  # bond master: its traffic is the sum of its member NICs
]
NIC_DECOY_RATES = (50_000_000, 50_000_000, 50_000, 50_000)
NIC_DECOY_SPEED = ("veth1a2b3c", 5_000_000_000)
# The real exporter always exports the loopback device and exports no speed for it.
LOOPBACK = ("lo", (300_000, 300_000, 300, 300))
OOM_KILLS = 0.05  # node_vmstat_oom_kill per second (x SCALE)
THROTTLES = (0.05, 0.10)  # node_cpu_core_throttles_total per second for core 0 and core 1 (x SCALE)
START = 1000.0  # every counter starts positive, so the zero clamp of increase() never applies


def _node_exporter_series():
    series = []
    for n in NODES:
        k = SCALE[n]

        def gauge(name, value, **labels):
            series.append(Metric(name, "gauge", float(value), labels={"node": n, **labels}))

        def counter(name, rate, **labels):
            series.append(Metric(name, "counter", START, labels={"node": n, **labels}, rate=rate))

        for cpu, (user, system) in enumerate(CPU[n]):
            for mode, rate in (("user", user), ("system", system), ("idle", 1 - user - system)):
                counter("node_cpu_seconds_total", rate, cpu=str(cpu), mode=mode)
        for field, value in MEMORY[n].items():
            gauge(f"node_memory_{field}_bytes", value)
        for device, speed in [*SPEED[n].items(), NIC_DECOY_SPEED]:
            gauge("node_network_speed_bytes", speed, device=device)
        decoys = [(d, NIC_DECOY_RATES, 1) for d in NIC_DECOYS]
        for device, rates, scale in [*((d, r, k) for d, r in NICS.items()), *decoys, (*LOOPBACK, 1)]:
            for what, rate in zip(("receive_bytes", "transmit_bytes", "receive_packets", "transmit_packets"), rates):
                counter(f"node_network_{what}_total", rate * scale, device=device)
        for device, rates, scale in [*((d, r, k) for d, r in DISKS.items()), (*DISK_DECOY, 1)]:
            for what, rate in zip(("read_bytes", "written_bytes", "reads_completed", "writes_completed"), rates):
                counter(f"node_disk_{what}_total", rate * scale, device=device)
        counter("node_vmstat_oom_kill", OOM_KILLS * k)
        for core, rate in enumerate(THROTTLES):
            counter("node_cpu_core_throttles_total", rate * k, core=str(core), package="0")
    return series


# --- expectations ------------------------------------------------------------

# Tolerances. RATE: irate of a constant-rate counter differs from the rate by scrape-time jitter (about
# 1e-4); every defect moves a value by at least 10%. EXACT: gauges and ratios of exact integers, written
# with %f (5e-7). COUNT: round(increase(c[1m20s])) of a constant-rate counter, exactly 80 r. The
# collector pads the 60s sample by one scrape on purpose (common.adjustedInterval), so adjacent
# samples overlap.
RATE = {"rel": 1e-2}
EXACT = {"rel": 0, "abs": 1e-6}
COUNT = {"rel": 0, "abs": 0}


def _count(rate):
    n = round(EVENT_WINDOW * rate)
    assert abs(n - EVENT_WINDOW * rate) < 1e-9, f"{rate} per second does not give a whole count over {EVENT_WINDOW}s"
    return n


def _sum_rates(index, devices=DISKS):
    return lambda n: sum(rates[index] for rates in devices.values()) * SCALE[n]


def _memory(n, *subtract):
    m = MEMORY[n]
    return m["MemTotal"] - sum(m[f] for f in subtract)


def _busy(n):
    return sum(u + s for u, s in CPU[n])


def _total(nodes, values):
    return sum(values[n] for n in nodes)


def _core_weighted(nodes, values):
    """Busy cores over cores of all the nodes, so a bigger node weighs more (node.AggregateCpuUtilizationQuery)."""

    return 100 * sum(_busy(n) for n in nodes) / sum(len(CPU[n]) for n in nodes)


_ACTUAL = ("MemFree", "Cached", "Buffers", "SReclaimable")  # SReclaimable is added once (node.MemActualQuery)
# stem, column, value per node, how node_group/ and cluster/ combine (nodes, per-node values) (None: node/ only), tolerance
FAMILIES = [
    ("cpu_utilization", "CpuUtilization", lambda n: 100 * _busy(n) / len(CPU[n]), _core_weighted, RATE),
    ("memory_raw_bytes", "MemoryBytes", lambda n: _memory(n, "MemFree"), _total, EXACT),
    ("memory_utilization", "MemoryUtilization", lambda n: 100 * _memory(n, "MemFree") / MEMORY[n]["MemTotal"], None, EXACT),
    ("memory_actual_workload", "MemoryActualWorkload", lambda n: _memory(n, *_ACTUAL), _total, EXACT),
    ("memory_actual_utilization", "MemoryActualUtilization", lambda n: 100 * _memory(n, *_ACTUAL) / MEMORY[n]["MemTotal"], None, EXACT),
    ("oom_kill_events", "OomKillEvents", lambda n: _count(OOM_KILLS * SCALE[n]), None, COUNT),
    ("cpu_throttling_events", "CpuThrottlingEvents", lambda n: sum(_count(r * SCALE[n]) for r in THROTTLES), None, COUNT),
    ("disk_read_bytes", "DiskReadBytes", _sum_rates(0), _total, RATE),
    ("disk_write_bytes", "DiskWriteBytes", _sum_rates(1), _total, RATE),
    ("disk_total_bytes", "DiskTotalBytes", lambda n: _sum_rates(0)(n) + _sum_rates(1)(n), _total, RATE),
    ("disk_read_ops", "DiskReadOps", _sum_rates(2), _total, RATE),
    ("disk_write_ops", "DiskWriteOps", _sum_rates(3), _total, RATE),
    ("disk_total_ops", "DiskTotalOps", lambda n: _sum_rates(2)(n) + _sum_rates(3)(n), _total, RATE),
    # Only the uplinks (eth0, ens5): loopback and CNI-internal links are not node-boundary traffic
    ("net_received_bytes", "NetReceivedBytes", _sum_rates(0, NICS), _total, RATE),
    ("net_sent_bytes", "NetSentBytes", _sum_rates(1, NICS), _total, RATE),
    ("net_total_bytes", "NetTotalBytes", lambda n: _sum_rates(0, NICS)(n) + _sum_rates(1, NICS)(n), _total, RATE),
    ("net_received_packets", "NetReceivedPackets", _sum_rates(2, NICS), _total, RATE),
    ("net_sent_packets", "NetSentPackets", _sum_rates(3, NICS), _total, RATE),
    ("net_total_packets", "NetTotalPackets", lambda n: _sum_rates(2, NICS)(n) + _sum_rates(3, NICS)(n), _total, RATE),
]

NODE_KEYS = (["ClusterName", "NodeName"], [(NAME, n) for n in NODES])
GROUP_KEYS = (["ClusterName", "NodeGroupName"], [(NAME, GROUP)])
CLUSTER_KEYS = (["Name"], [(NAME,)])


def _cases():
    """(path, identity column, expected value per identity, value column, tolerance) for every fixture-valued file."""

    for stem, column, per_node, combine, tolerance in FAMILIES:
        values = {n: per_node(n) for n in NODES}
        yield f"node/{stem}.csv", "NodeName", values, column, tolerance
        if combine:
            yield f"node_group/{stem}.csv", "NodeGroupName", {GROUP: combine(WORKERS, values)}, column, tolerance
            yield f"cluster/{stem}.csv", "Name", {NAME: combine(NODES, values)}, column, tolerance


CASES = list(_cases())
# The weighting matters: the plain mean of the node values would be 47.5 for the group and 36.7 for the cluster
assert _core_weighted(WORKERS, {}) == pytest.approx(6.2 / 12 * 100) and _core_weighted(NODES, {}) == pytest.approx(6.5 / 14 * 100)
# memory_ws is the real cAdvisor root cgroup and memory_ws_utilization divides it by allocatable memory
EXPORTER_FILES = [case[0] for case in CASES] + ["node/memory_ws.csv", "node/memory_ws_utilization.csv"]
assert len(EXPORTER_FILES) == 51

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
    # The chart's real node exporter is disabled; this Service has its name, so Prometheus keeps its target.
    fixtures=[FixtureService(name="kubex-prometheus-node-exporter", metrics=_node_exporter_series())],
    prometheus=PrometheusSpec(
        queries=[
            # 3 only if the exposition node label survived
            PrometheusQuery("exporter-node-labels", "count by (node) (node_memory_MemTotal_bytes)", min_results=3),
            PrometheusQuery("exporter-cpus", 'node_cpu_seconds_total{mode="idle"}', min_results=sum(map(len, CPU.values()))),
            # every real and internal NIC of every node, so the filters have something to filter
            PrometheusQuery(
                "exporter-nics",
                "node_network_receive_bytes_total",
                min_results=len(NODES) * (len(NICS) + len(NIC_DECOYS) + 1),
            ),
            PrometheusQuery("group-labels", f'kube_node_labels{{label_topology_kubex_ai_node_group="{GROUP}"}}', min_results=2),
            PrometheusQuery("root-working-set", 'container_memory_working_set_bytes{id="/"}', min_results=3),
            PrometheusQuery("allocatable-memory", 'kube_node_status_allocatable{resource="memory"}', min_results=3),
        ],
    ),
    forwarder=ForwarderSpec(
        # the collector queries increase(...[1m20s]), which needs samples from 80s before the first grid point
        window_seconds=240,
        collection=Collection(interval="minutes", interval_size=1, sample_rate=1),
    ),
    files=BASE_FILES | frozenset(EXPORTER_FILES),
)


def _grid(archive):
    return expected_timestamps(archive.csv("cluster/config.csv").one(Name=NAME)["AuditTime"], SCENARIO.forwarder.collection)


def _keys(path):
    return {"node": NODE_KEYS, "node_group": GROUP_KEYS, "cluster": CLUSTER_KEYS}[path.split("/")[0]]


@pytest.mark.parametrize("path", EXPORTER_FILES)
def test_exporter_series_follow_the_collector_grid(archive, path):
    keys, identities = _keys(path)
    assert_metric_grid(archive.csv(path), keys, identities, _grid(archive))


@pytest.mark.parametrize(
    "path,identity,expected,column,tolerance", CASES, ids=[case[0].removesuffix(".csv") for case in CASES]
)
def test_values_match_the_fixture(archive, path, identity, expected, column, tolerance):
    rows = sorted(archive.csv(path), key=lambda r: (r["MetricTime"], r[identity]))  # the first failure is stable
    assert rows, f"{path} has no rows"
    for row in rows:
        assert float(row[column]) == pytest.approx(expected[row[identity]], **tolerance), (
            f"{path} {row[identity]} at {row['MetricTime']}"
        )


def test_working_set_utilization_uses_allocatable_memory(archive, oracle):
    """Divided by Kubernetes allocatable memory, not the exporter's MemTotal (node.getWorkingSetMetrics)."""

    working_set = {(r["NodeName"], r["MetricTime"]): float(r["MemoryWs"]) for r in archive.csv("node/memory_ws.csv")}
    rows = list(archive.csv("node/memory_ws_utilization.csv"))
    assert rows
    for row in rows:
        node = next(n for n in oracle.primary.nodes if n["metadata"]["name"] == row["NodeName"])
        allocatable = float(quantity(node["status"]["allocatable"]["memory"], row["NodeName"]))
        expected = working_set[row["NodeName"], row["MetricTime"]] / allocatable * 100
        assert float(row["MemoryWsUtilization"]) == pytest.approx(expected, **EXACT), (
            f"{row['NodeName']} at {row['MetricTime']}"
        )


# The collector reads the last sample of max(<metric>) by (node, instance) over the real uplinks and truncates
# it with int() (node.Metrics, node setValue). The veth decoy's larger speed is excluded from the max
# (common.NetworkDeviceSelector).
@pytest.mark.parametrize("node", NODES)
def test_node_network_speed_and_memory_total(archive, node):
    expected = str(max(SPEED[node].values()))
    assert archive.csv("node/config.csv").one(NodeName=node)["HwMaxNetworkIoBps"] == expected
    attributes = archive.csv("node/attributes.csv").one(NodeName=node)
    assert attributes["NetworkSpeed"] == expected
    assert attributes["MemoryTotalBytes"] == str(MEMORY[node]["MemTotal"])
