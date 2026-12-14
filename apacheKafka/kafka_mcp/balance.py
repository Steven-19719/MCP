"""
Broker load, imbalance and saturation assessment (read-only; the rules are in REBALANCE.md).

``collect_broker_metrics`` / ``collect_partition_metrics`` query Prometheus (metric names
from the JMX exporter rules, see ``prometheus.py``); ``assess`` and ``estimate_partitions``
are pure functions over those numbers and the cluster metadata, so they can be tested
without Prometheus. Every threshold comes from ``KafkaMCPSettings`` (``balance_*``,
``saturation_*``, ``partition_soft_limit``).
"""

from __future__ import annotations

from typing import Any, Callable

from .prometheus import Prometheus, instance_host
from .settings import KafkaMCPSettings, ProcessConfig

MB = 1_000_000
GB = 1_000_000_000
NO_TOPIC = 'topic=""'  # broker-wide BrokerTopicMetrics beans have no topic label


def _sel(*parts: str) -> str:
    """Join label matchers, skipping empty ones: ``_sel('job="x"', 'topic=""')``."""
    return ",".join(p for p in parts if p)


def broker_queries(s: KafkaMCPSettings) -> dict[str, list[str]]:
    """PromQL per metric, grouped ``by (instance)``. Alternatives are tried in order."""
    b, w = s.prometheus_broker_selector, s.prometheus_rate_window
    node = _sel(s.prometheus_node_selector, f'mountpoint="{s.prometheus_log_dir_mountpoint}"')

    def meter(name: str) -> list[str]:
        return [f'sum by (instance) (rate(kafka_server_brokertopicmetrics_{name}{{{_sel(b, NO_TOPIC)}}}[{w}]))']

    return {
        "bytes_in": meter("bytesinpersec"),
        "bytes_out": meter("bytesoutpersec"),
        "replication_bytes_in": meter("replicationbytesinpersec"),
        "replication_bytes_out": meter("replicationbytesoutpersec"),
        "messages_in": meter("messagesinpersec"),
        "log_size_bytes": [f"sum by (instance) (kafka_log_log_size{{{b}}})"],
        "max_replica_lag": [
            f'max by (instance) (max_over_time(kafka_server_replicafetchermanager_maxlag{{{_sel(b, 'clientid="Replica"')}}}[{w}]))'
        ],
        "request_queue_size": [
            f"max by (instance) (max_over_time(kafka_network_requestchannel_requestqueuesize{{{b}}}[{w}]))"
        ],
        "network_idle": [
            f"avg by (instance) (avg_over_time(kafka_network_socketserver_networkprocessoravgidlepercent{{{b}}}[{w}]))"
        ],
        # The exporter's dedicated rule exports the meter's OneMinuteRate (0..1): *_ratio in
        # reference/kafka-broker.yml, *_total in the cp-ansible template. Without that rule the
        # Count is idle nanoseconds per handler thread: rate / 1e9 = idle fraction.
        "handler_idle": [
            f"avg by (instance) (avg_over_time(kafka_server_kafkarequesthandlerpool_requesthandleravgidlepercent_ratio{{{b}}}[{w}]))",
            f"avg by (instance) (avg_over_time(kafka_server_kafkarequesthandlerpool_requesthandleravgidlepercent_total{{{b}}}[{w}]))",
            f"sum by (instance) (rate(kafka_server_kafkarequesthandlerpool_requesthandleravgidlepercent{{{b}}}[{w}])) / 1e9",
        ],
        "produce_p99_ms": [
            f'max by (instance) (kafka_network_requestmetrics_totaltimems{{{_sel(b, 'request="Produce"', 'quantile="0.99"')}}})'
        ],
        "fetch_consumer_p99_ms": [
            f'max by (instance) (kafka_network_requestmetrics_totaltimems{{{_sel(b, 'request="FetchConsumer"', 'quantile="0.99"')}}})'
        ],
        "disk_avail_bytes": [f"max by (instance) (node_filesystem_avail_bytes{{{node}}})"],
        "disk_size_bytes": [f"max by (instance) (node_filesystem_size_bytes{{{node}}})"],
    }


def match_broker(instance: str, brokers: list[ProcessConfig]) -> ProcessConfig | None:
    """Map a Prometheus ``instance`` label to a configured broker by FQDN or short name."""
    host = instance_host(instance).lower()
    for p in brokers:
        if p.host.lower() == host or p.host.lower().split(".")[0] == host.split(".")[0]:
            return p
    return None


def collect_broker_metrics(prom: Prometheus, s: KafkaMCPSettings) -> dict[str, Any]:
    """``{"brokers": {broker_id: {metric: value}}, "missing": [...], "unmapped_instances": [...]}``."""
    brokers = s.broker_nodes
    per: dict[int, dict[str, float]] = {p.id: {} for p in brokers}
    missing, unmapped = [], set()
    for metric, queries in broker_queries(s).items():
        _, samples = prom.query_first(queries)
        if not samples:
            missing.append(metric)
            continue
        for sample in samples:
            inst = sample["labels"].get("instance", "")
            node = match_broker(inst, brokers)
            if node is None:
                unmapped.add(inst)
                continue
            per[node.id][metric] = sample["value"]
    return {"brokers": per, "missing": missing, "unmapped_instances": sorted(unmapped)}


def gap_pct(values: list[float]) -> float | None:
    """(max - min) / mean in percent; None without data or when the mean is 0."""
    if len(values) < 2:
        return None
    mean = sum(values) / len(values)
    return None if mean <= 0 else (max(values) - min(values)) / mean * 100


def assess(
    metrics: dict[int, dict[str, float]],
    layout: dict[int, dict[str, int]],
    movable_partitions: int,
    healthy: bool,
    s: KafkaMCPSettings,
) -> dict[str, Any]:
    """Apply the REBALANCE.md rules.

    ``metrics``: Prometheus values per broker id; ``layout``: ``{"leaders", "replicas"}``
    per broker id from the cluster metadata (authoritative, not from Prometheus);
    ``movable_partitions``: partitions with fewer replicas than live brokers.
    """
    ids = sorted(layout)
    dims: dict[str, dict[str, Any]] = {}

    def dimension(name: str, values: dict[int, float], min_mean: float, min_spread: float = 0.0) -> None:
        vals = [values[i] for i in ids if i in values]
        gap = gap_pct(vals) if len(vals) == len(ids) else None
        mean = sum(vals) / len(vals) if vals else 0.0
        spread = (max(vals) - min(vals)) if vals else 0.0
        imbalanced = gap is not None and gap > s.balance_max_gap_pct and mean >= min_mean and spread > min_spread
        dims[name] = {
            "gap_pct": None if gap is None else round(gap, 1),
            "imbalanced": imbalanced,
            "highest": max(values, key=values.get) if vals else None,
            "lowest": min(values, key=values.get) if vals else None,
            "note": None if len(vals) == len(ids) else "no data for every broker",
        }

    rate = s.balance_min_bytes_per_s
    dimension("bytes_in", {i: m["bytes_in"] for i, m in metrics.items() if "bytes_in" in m}, rate)
    dimension("bytes_out", {i: m["bytes_out"] for i, m in metrics.items() if "bytes_out" in m}, rate)
    dimension("leaders", {i: float(layout[i]["leaders"]) for i in ids}, 1, min_spread=1)
    # With real traffic, bytes decide: a broker leading more but smaller partitions is fine.
    # Leader counts only count on an idle cluster (or when traffic data is missing).
    traffic_vals = [metrics[i].get("bytes_in", 0.0) + metrics[i].get("bytes_out", 0.0) for i in ids if i in metrics]
    traffic_known = all({"bytes_in", "bytes_out"} <= metrics.get(i, {}).keys() for i in ids)
    if traffic_known and ids and sum(traffic_vals) / len(ids) >= rate and dims["leaders"]["imbalanced"]:
        dims["leaders"]["imbalanced"] = False
        dims["leaders"]["note"] = "ignored: traffic is above BALANCE_MIN_BYTES_PER_S, bytes in/out decide"
    dimension(
        "disk", {i: m["log_size_bytes"] for i, m in metrics.items() if "log_size_bytes" in m},
        s.balance_min_disk_bytes,
    )

    saturation: dict[int, list[str]] = {}
    for i in ids:
        m, flags = metrics.get(i, {}), []
        if m.get("handler_idle") is not None and m["handler_idle"] < s.saturation_min_idle:
            flags.append(f"request handler idle {m['handler_idle']:.0%} < {s.saturation_min_idle:.0%}")
        if m.get("network_idle") is not None and m["network_idle"] < s.saturation_min_idle:
            flags.append(f"network processor idle {m['network_idle']:.0%} < {s.saturation_min_idle:.0%}")
        if m.get("request_queue_size") is not None and m["request_queue_size"] > s.saturation_max_request_queue:
            flags.append(f"request queue peaked at {m['request_queue_size']:.0f} > {s.saturation_max_request_queue}")
        if m.get("disk_size_bytes") and m.get("disk_avail_bytes") is not None:
            used = 100 * (1 - m["disk_avail_bytes"] / m["disk_size_bytes"])
            if used > s.saturation_max_disk_used_pct:
                flags.append(f"disk {used:.0f}% used > {s.saturation_max_disk_used_pct:.0f}%")
        if layout[i]["replicas"] > s.partition_soft_limit:
            flags.append(f"{layout[i]['replicas']} partition replicas > soft limit {s.partition_soft_limit}")
        if flags:
            saturation[i] = flags

    lags = {i: m["max_replica_lag"] for i, m in metrics.items() if "max_replica_lag" in m}
    lagging = {i: v for i, v in lags.items() if v > s.balance_max_replica_lag}
    blockers = []
    if not healthy:
        blockers.append("cluster is not healthy (cluster_health)")
    if lagging:
        blockers.append(f"follower lag above {s.balance_max_replica_lag} messages on brokers {sorted(lagging)}")

    traffic = dims["bytes_in"]["imbalanced"] or dims["bytes_out"]["imbalanced"] or dims["leaders"]["imbalanced"]
    actions = []
    if traffic:
        actions.append({
            "action": "rebalance_leaders",
            "why": "traffic/leader gap above "
                   f"{s.balance_max_gap_pct:.0f}%: move leadership from broker "
                   f"{dims['bytes_in']['highest'] or dims['leaders']['highest']} towards "
                   f"{dims['bytes_in']['lowest'] or dims['leaders']['lowest']} (see partition_load)",
        })
    if dims["disk"]["imbalanced"]:
        actions.append({
            "action": "move_partitions" if movable_partitions else "none_possible",
            "why": f"disk gap {dims['disk']['gap_pct']}% > {s.balance_max_gap_pct:.0f}%"
                   + ("" if movable_partitions else
                      ": every partition already has a replica on every broker, so data cannot move; add brokers"),
        })
    if saturation:
        actions.append({
            "action": "rebalance_first_then_recheck" if traffic else "scale_up",
            "why": "busy brokers " + str(sorted(saturation))
                   + (" while load is uneven: rebalance, then check again" if traffic
                      else " with even load: the cluster is at its limit; add brokers (or I/O/network threads if CPU allows)"),
        })

    complete = all(dims[d]["note"] is None for d in ("bytes_in", "bytes_out"))
    return {
        "verdict": [a["action"] for a in actions] or (["balanced"] if complete else ["insufficient_data"]),
        "dimensions": dims,
        "saturated_brokers": {str(i): f for i, f in saturation.items()},
        "rebalance_safe_now": not blockers,
        "rebalance_blockers": blockers,
        "actions": actions,
        "movable_partitions": movable_partitions,
    }


def partition_queries(s: KafkaMCPSettings, topic: str | None) -> dict[str, str]:
    """Per-partition (max over replicas) and per-topic (sum over brokers) queries."""
    b, w = s.prometheus_broker_selector, s.prometheus_rate_window
    t = f'topic="{topic}"' if topic else ""
    per_topic = _sel(b, t or 'topic!=""')
    return {
        "size": f"max by (topic, partition) (kafka_log_log_size{{{_sel(b, t)}}})",
        "messages": f"max by (topic, partition) (rate(kafka_log_log_logendoffset{{{_sel(b, t)}}}[{w}]))",
        "topic_bytes_in": f"sum by (topic) (rate(kafka_server_brokertopicmetrics_bytesinpersec{{{per_topic}}}[{w}]))",
        "topic_bytes_out": f"sum by (topic) (rate(kafka_server_brokertopicmetrics_bytesoutpersec{{{per_topic}}}[{w}]))",
    }


def collect_partition_metrics(prom: Prometheus, s: KafkaMCPSettings, topic: str | None) -> dict[str, Any]:
    out: dict[str, Any] = {"missing": []}
    for key, q in partition_queries(s, topic).items():
        samples = prom.query(q)
        if not samples:
            out["missing"].append(key)
        if key.startswith("topic_"):
            out[key] = {r["labels"].get("topic", ""): r["value"] for r in samples}
        else:
            out[key] = {(r["labels"].get("topic", ""), int(r["labels"].get("partition", -1))): r["value"]
                        for r in samples}
    return out


def partition_estimates(pm: dict[str, Any], layout: dict[tuple[str, int], dict[str, Any]]) -> list[dict[str, Any]]:
    """Raw per-partition estimates (bytes/s, bytes): the topic's bytes split by message share.

    Kafka has no per-partition byte metric. A topic with no messages in the window
    gets 0; a partition missing from ``layout`` (deleted meanwhile) is skipped.
    """
    msg_total: dict[str, float] = {}
    for (topic, _), v in pm["messages"].items():
        msg_total[topic] = msg_total.get(topic, 0.0) + v
    rows = []
    for key, meta in layout.items():
        topic = key[0]
        msgs = pm["messages"].get(key, 0.0)
        share = msgs / msg_total[topic] if msg_total.get(topic) else 0.0
        rows.append({
            "topic": topic,
            "partition": key[1],
            "leader": meta["leader"],
            "replicas": list(meta["replicas"]),
            "messages": msgs,
            "bytes_in": pm["topic_bytes_in"].get(topic, 0.0) * share,
            "bytes_out": pm["topic_bytes_out"].get(topic, 0.0) * share,
            "size": pm["size"].get(key, 0.0),
        })
    return rows


def estimate_partitions(pm: dict[str, Any], layout: dict[tuple[str, int], dict[str, Any]]) -> list[dict[str, Any]]:
    """``partition_estimates`` in display units (MB/s, GB)."""
    return [{
        "topic": r["topic"],
        "partition": r["partition"],
        "leader": r["leader"],
        "replicas": r["replicas"],
        "messages_in_per_s": round(r["messages"], 2),
        "est_bytes_in_mb_s": round(r["bytes_in"] / MB, 3),
        "est_bytes_out_mb_s": round(r["bytes_out"] / MB, 3),
        "size_gb": round(r["size"] / GB, 3),
    } for r in partition_estimates(pm, layout)]


# --------------------------------------------------------------------------- #
# Planning (REBALANCE.md section 7). Pure: simulate moves on the measured numbers.
# --------------------------------------------------------------------------- #
def _gap_or_zero(values: list[float]) -> float:
    g = gap_pct(values)
    return 0.0 if g is None else g


def plan_leader_moves(
    metrics: dict[int, dict[str, float]],
    leaders: dict[int, int],
    parts: list[dict[str, Any]],
    s: KafkaMCPSettings,
    movable: Callable[[str], bool],
) -> dict[str, Any]:
    """Greedy leadership moves from the busiest to the least busy broker.

    Phase A (traffic, when the mean is above BALANCE_MIN_BYTES_PER_S): move the partition
    led by the busiest broker whose estimated bytes in+out is closest to half the spread,
    to the least busy broker that already holds a replica. Phase B (leader counts): move
    leaders of partitions with negligible traffic. Stops when every gap is at most
    REBALANCE_TARGET_GAP_PCT, nothing helps any more, or after REBALANCE_MAX_MOVES moves.
    A move only reorders the replica list (new preferred leader first): no data is copied.
    """
    ids = sorted(leaders)
    st = {i: {"in": metrics.get(i, {}).get("bytes_in", 0.0), "out": metrics.get(i, {}).get("bytes_out", 0.0),
              "leaders": float(leaders[i])} for i in ids}
    known = all({"bytes_in", "bytes_out"} <= metrics.get(i, {}).keys() for i in ids)

    def gaps() -> dict[str, float]:
        return {k: round(_gap_or_zero([st[i][f] for i in ids]), 1)
                for k, f in (("bytes_in", "in"), ("bytes_out", "out"), ("leaders", "leaders"))}

    def load(i: int) -> float:
        return st[i]["in"] + st[i]["out"]

    def traffic(p: dict[str, Any]) -> float:
        return p["bytes_in"] + p["bytes_out"]

    before = gaps()
    cands = [p for p in parts if p["leader"] in st and len(p["replicas"]) > 1 and movable(p["topic"])]
    done: set[tuple[str, int]] = set()
    moves: list[dict[str, Any]] = []

    def move(p: dict[str, Any], to: int) -> None:
        frm = p["leader"]
        for f, v in (("in", p["bytes_in"]), ("out", p["bytes_out"]), ("leaders", 1.0)):
            st[frm][f] -= v
            st[to][f] += v
        done.add((p["topic"], p["partition"]))
        moves.append({
            "topic": p["topic"], "partition": p["partition"], "from_leader": frm, "to_leader": to,
            "replicas_before": p["replicas"], "replicas_after": [to] + [r for r in p["replicas"] if r != to],
            "est_bytes_in": p["bytes_in"], "est_bytes_out": p["bytes_out"],
        })

    mean_load = sum(load(i) for i in ids) / len(ids) if ids else 0.0
    traffic_on = known and mean_load >= s.balance_min_bytes_per_s
    target = s.rebalance_target_gap_pct

    while traffic_on and len(moves) < s.rebalance_max_moves:
        g = gaps()
        if max(g["bytes_in"], g["bytes_out"]) <= target:
            break
        h, low = max(ids, key=load), min(ids, key=load)
        spread = load(h) - load(low)
        options = [p for p in cands if p["leader"] == h and low in p["replicas"]
                   and (p["topic"], p["partition"]) not in done and traffic(p) > 0]
        fit = [p for p in options if traffic(p) <= spread / 2]
        best = max(fit, key=traffic) if fit else (min(options, key=traffic) if options else None)
        if best is None or traffic(best) >= spread:  # would not narrow the spread
            break
        move(best, low)

    negligible = 0.01 * mean_load
    while len(moves) < s.rebalance_max_moves:
        h = max(ids, key=lambda i: st[i]["leaders"])
        low = min(ids, key=lambda i: st[i]["leaders"])
        if st[h]["leaders"] - st[low]["leaders"] <= 1 or gaps()["leaders"] <= target:
            break
        options = [p for p in cands if p["leader"] == h and low in p["replicas"]
                   and (p["topic"], p["partition"]) not in done and (not traffic_on or traffic(p) <= negligible)]
        if not options:
            break
        move(min(options, key=traffic), low)

    return {"moves": moves, "gaps_before": before, "gaps_after": gaps()}


def plan_partition_moves(
    metrics: dict[int, dict[str, float]],
    parts: list[dict[str, Any]],
    broker_ids: list[int],
    s: KafkaMCPSettings,
    movable: Callable[[str], bool],
) -> dict[str, Any]:
    """Greedy replica moves (copies data) from the fullest to the emptiest broker by log size.

    Only partitions with a replica on the fullest broker and none on the emptiest can
    move. The largest partition not bigger than half the spread is chosen; the target
    must stay below SATURATION_MAX_DISK_USED_PCT afterwards (when node_exporter data
    exists). The replaced broker's position is kept, so if it was the preferred leader
    the new broker becomes the preferred leader.
    """
    ids = sorted(broker_ids)
    if not all("log_size_bytes" in metrics.get(i, {}) for i in ids):
        return {"moves": [], "gaps_before": {}, "gaps_after": {}, "reason": "no log size data for every broker"}
    size = {i: metrics[i]["log_size_bytes"] for i in ids}
    avail = {i: metrics[i].get("disk_avail_bytes") for i in ids}
    total = {i: metrics[i].get("disk_size_bytes") for i in ids}
    before = {"disk": round(_gap_or_zero(list(size.values())), 1)}
    done: set[tuple[str, int]] = set()
    moves: list[dict[str, Any]] = []
    while len(moves) < s.rebalance_max_moves:
        if _gap_or_zero(list(size.values())) <= s.rebalance_target_gap_pct:
            break
        h, low = max(ids, key=size.get), min(ids, key=size.get)
        spread = size[h] - size[low]

        def fits(p: dict[str, Any]) -> bool:
            if avail[low] is None or not total[low]:
                return True
            return 100 * (1 - (avail[low] - p["size"]) / total[low]) <= s.saturation_max_disk_used_pct

        options = [p for p in parts if h in p["replicas"] and low not in p["replicas"] and p["size"] > 0
                   and (p["topic"], p["partition"]) not in done and movable(p["topic"])
                   and p["size"] <= spread / 2 and fits(p)]
        if not options:
            break
        best = max(options, key=lambda p: p["size"])
        size[h] -= best["size"]
        size[low] += best["size"]
        if avail[low] is not None:
            avail[low] -= best["size"]
        if avail[h] is not None:
            avail[h] += best["size"]
        done.add((best["topic"], best["partition"]))
        after = [low if r == h else r for r in best["replicas"]]
        moves.append({
            "topic": best["topic"], "partition": best["partition"], "from_broker": h, "to_broker": low,
            "replicas_before": best["replicas"], "replicas_after": after, "size": best["size"],
            "leader_changes": best["replicas"][0] == h,
        })
    return {"moves": moves, "gaps_before": before,
            "gaps_after": {"disk": round(_gap_or_zero(list(size.values())), 1)}}
