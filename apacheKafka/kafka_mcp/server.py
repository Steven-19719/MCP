"""
Apache Kafka MCP server (FastMCP).

Tools exposed to the agent
--------------------------
Read-only
    cluster_overview              cluster id, live brokers, topics, health summary
    cluster_health                under-replicated / offline / under-min-ISR partitions
    list_topics                   topics with partition count and replication factor
    describe_topic                partitions, ISR and config overrides of one topic
    describe_broker_configs       dynamic/static configs of a broker or the cluster default
    describe_controller_configs   dynamic configs of a controller (CLI over SSH)
    describe_metadata_quorum      KRaft quorum leader, voters, lag (CLI over SSH)
    get_jvm_options               JVM env file + live JVM command line of a process
    get_server_properties         broker.properties / controller.properties of a host
    list_acls                     ACL entries (filter by principal / resource, or match)
    list_scram_users              SCRAM users, mechanisms and iterations (no passwords)
    describe_client_quotas        quotas (throttles) of users / client ids (CLI over SSH)
    broker_load                   per-broker traffic, disk, idle %, balance/saturation verdict (Prometheus)
    partition_load                heaviest partitions, their leader and estimated traffic (Prometheus)
    propose_rebalance             leader / partition move plan from the current load (changes nothing)
    rebalance_status              reassignments in progress, last plan, cooldown

Mutating (all default to dry_run=True and are blocked when KAFKA_MCP_READ_ONLY=true)
    alter_topic_config            e.g. retention.ms, min.insync.replicas on one or many topics
    create_topics                 many topics from a list and/or a range "test-{001..100}"
    delete_topics                 explicit names/range; needs KAFKA_MCP_ALLOW_TOPIC_DELETE
    increase_partitions           raise the partition count (never decrease)
    grant_access / revoke_access  role-based ACLs: producer, consumer, topic_admin
    create_acls / revoke_acls     raw ACL entries (Topic, Group, Cluster)
                                  (ACL tools need KAFKA_MCP_ALLOW_ACL_CHANGES=true)
    create_scram_user             generated password written to the secrets dir, never returned
    set_scram_password            new generated password for an existing user
    delete_scram_user             credentials, optionally with the user's ACLs
                                  (user tools need KAFKA_MCP_ALLOW_USER_CHANGES=true)
    alter_client_quota            set producer/consumer byte rates etc. (CLI over SSH)
    delete_client_quota           remove quotas of a user / client id
                                  (quota tools need KAFKA_MCP_ALLOW_QUOTA_CHANGES=true)
    alter_broker_config           dynamic broker config, per broker or cluster default
    alter_controller_config       dynamic controller config
    set_jvm_option                edit KAFKA_HEAP_OPTS etc. (takes effect after restart)
    set_server_property           edit a static property (takes effect after restart)
    restart_node_service          restart one broker/controller and wait until healthy
                                  (also requires KAFKA_MCP_ALLOW_RESTART=true)
    apply_rebalance               execute a propose_rebalance plan (needs KAFKA_MCP_ALLOW_REBALANCE)

Dry-run contract: a mutating tool called with dry_run=True returns exactly what
*would* change (current -> proposed values, or a file diff). The agent should show
that to the user and call again with dry_run=False only after approval.
"""

from __future__ import annotations

import functools
import hashlib
import json
import logging
import os
import re
import secrets
import threading
import time
from pathlib import Path
from typing import Any, Callable, Literal, TypeVar

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import (
    ResourceType,
    ScramCredentialInfo,
    UserScramCredentialDeletion,
    UserScramCredentialUpsertion,
)
from fastmcp import FastMCP
from fastmcp.exceptions import ToolError

from .balance import (
    GB,
    MB,
    assess,
    broker_queries,
    collect_broker_metrics,
    collect_partition_metrics,
    estimate_partitions,
    partition_estimates,
    plan_leader_moves,
    plan_partition_moves,
)
from .kafka_admin import KafkaAdmin
from .logging_config import redact, setup_logging
from .prometheus import Prometheus, PrometheusError
from .remote import RemoteError, RemoteKafka
from .settings import KafkaMCPSettings, Role, get_settings
from .specs import (
    DEFAULT_ENTITY,
    QUOTA_KEYS,
    AclSpec,
    TopicSpec,
    acl_guard_problem,
    acl_key,
    acl_warnings,
    binding_to_dict,
    binding_to_spec,
    check_iterations,
    check_scram_user,
    effective_quotas,
    entity_label,
    generate_password,
    list_filter,
    normalize_acl,
    normalize_configs,
    normalize_quotas,
    principal_user,
    protected_topics,
    quota_applies,
    quota_entity,
    resolve_names,
    role_acls,
    scram_mechanism,
    to_binding,
    to_exact_filter,
    topic_name_problem,
)

log = logging.getLogger(__name__)

# --------------------------------------------------------------------------- #
# Wiring
# --------------------------------------------------------------------------- #
settings: KafkaMCPSettings = get_settings()
setup_logging(settings)
admin = KafkaAdmin(settings)
remote = RemoteKafka(settings)
prometheus = Prometheus(settings)

mcp = FastMCP(
    name="apache-kafka",
    instructions=(
        "Administer the Apache Kafka KRaft cluster: brokers on "
        f"{', '.join(p.host for p in settings.broker_nodes)}; controllers (separate processes) on "
        f"{', '.join(p.host for p in settings.controller_nodes)}. Always inspect current state first (cluster_health, "
        "describe_* tools). Every mutating tool defaults to dry_run=True: show the dry-run "
        "result to the user and only re-run with dry_run=False after explicit approval. "
        "JVM options and static properties need a restart: restart ONE node at a time and "
        "only when cluster_health reports healthy."
    ),
)

# Read-only / destructive hints let MCP clients (Hermes, Claude ...) decide which
# tools need user confirmation.
READ_ONLY = {"readOnlyHint": True, "destructiveHint": False, "idempotentHint": True, "openWorldHint": True}
MUTATING = {"readOnlyHint": False, "destructiveHint": True, "idempotentHint": True, "openWorldHint": True}

# Kafka config key / env var name syntax. Anything else is rejected before it can
# reach a shell or the cluster.
_CONFIG_KEY_RE = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9._-]*$")
_ENV_VAR_RE = re.compile(r"^[A-Z_][A-Z0-9_]*$")

F = TypeVar("F", bound=Callable[..., Any])


def tool_errors(fn: F) -> F:
    """Log every tool call and turn known failures into clean ``ToolError`` messages.

    * ToolError / ValueError / KeyError  -> WARN  (bad input or refused by a guard)
    * KafkaException / RemoteError / PrometheusError -> ERROR (cluster, host or Prometheus problem)
    * anything else                      -> FATAL (bug in this server), with traceback
    """

    @functools.wraps(fn)
    def wrapper(*args: Any, **kwargs: Any) -> Any:
        started = time.monotonic()
        log.info("tool %s called args=%s", fn.__name__, redact(kwargs))
        try:
            result = fn(*args, **kwargs)
        except ToolError as exc:
            log.warning("tool %s refused: %s", fn.__name__, exc)
            raise
        except (ValueError, KeyError) as exc:
            log.warning("tool %s invalid input: %s", fn.__name__, exc)
            raise ToolError(str(exc)) from exc
        except (KafkaException, RemoteError, PrometheusError) as exc:
            log.error("tool %s failed: %s", fn.__name__, exc)
            raise ToolError(f"{type(exc).__name__}: {exc}") from exc
        except Exception as exc:
            log.fatal("tool %s crashed unexpectedly", fn.__name__, exc_info=True)
            raise ToolError(f"Internal error in {fn.__name__}: {exc}") from exc
        log.info("tool %s finished in %.2fs", fn.__name__, time.monotonic() - started)
        return result

    return wrapper  # type: ignore[return-value]


# --------------------------------------------------------------------------- #
# Guards & validation
# --------------------------------------------------------------------------- #
def _ensure_writable() -> None:
    if settings.read_only:
        raise ToolError("Server is in read-only mode (KAFKA_MCP_READ_ONLY=true); changes are disabled.")


def _validate_dynamic_changes(set_configs: dict[str, str] | None, delete_configs: list[str] | None) -> None:
    if not set_configs and not delete_configs:
        raise ToolError("Nothing to do: provide set_configs and/or delete_configs.")
    keys = list((set_configs or {}).keys()) + list(delete_configs or [])
    for key in keys:
        if not _CONFIG_KEY_RE.match(key):
            raise ToolError(f"Invalid config key: {key!r}")
        if settings.allowed_dynamic_configs and key not in settings.allowed_dynamic_configs:
            raise ToolError(f"Config '{key}' is not in KAFKA_MCP_ALLOWED_DYNAMIC_CONFIGS.")
    for key, value in (set_configs or {}).items():
        if any(c in str(value) for c in "\r\n\x00"):
            raise ToolError(f"Value of {key} contains control characters.")


def _check_min_isr(value: str, replication_factor: int, scope: str) -> list[str]:
    """Validate a proposed min.insync.replicas. Returns warnings; raises on hard errors."""
    try:
        min_isr = int(value)
    except ValueError as exc:
        raise ToolError(f"min.insync.replicas must be an integer, got {value!r}") from exc
    if min_isr < 1:
        raise ToolError("min.insync.replicas must be >= 1")
    if min_isr > replication_factor:
        raise ToolError(
            f"min.insync.replicas={min_isr} exceeds replication factor {replication_factor} of {scope}: "
            "every acks=all produce would fail."
        )
    warnings = []
    if min_isr == replication_factor:
        warnings.append(
            f"min.insync.replicas equals the replication factor ({replication_factor}) of {scope}: "
            "a single broker restart will block acks=all producers."
        )
    return warnings


def _controller_ids(controller_id: int | None) -> None:
    valid = {p.id for p in settings.controller_nodes}
    if controller_id is not None and controller_id not in valid:
        raise ToolError(f"Unknown controller id {controller_id}; configured controller ids: {sorted(valid)}")


def _hosts(hosts: list[str] | None, role: Role) -> list[str]:
    """Resolve host names (FQDN or short) to FQDNs of ``role`` hosts; None means all of them."""
    if not hosts:
        return [p.host for p in settings.nodes_for(role)]
    return [settings.process(h, role).host for h in hosts]


# --------------------------------------------------------------------------- #
# Read-only tools
# --------------------------------------------------------------------------- #
@mcp.tool(annotations=READ_ONLY)
@tool_errors
def cluster_overview() -> dict:
    """Overview of the cluster: id, live brokers, configured hosts/node ids and health summary."""
    info = admin.describe_cluster()
    health = admin.health()
    return {
        **info,
        "configured_nodes": settings.host_summary(),
        "topics": health["topics"],
        "healthy": health["healthy"],
        "missing_brokers": health["missing_brokers"],
        "under_replicated_partitions": health["under_replicated_partitions"],
        "offline_partitions": health["offline_partitions"],
        "under_min_isr_partitions": health["under_min_isr_partitions"],
        "read_only_mode": settings.read_only,
        "restart_allowed": settings.allow_restart,
    }


@mcp.tool(annotations=READ_ONLY)
@tool_errors
def cluster_health() -> dict:
    """Detailed partition health: under-replicated, offline and under-min-ISR partitions.

    Run this before and after any change, and before every restart.
    """
    return admin.health()


@mcp.tool(annotations=READ_ONLY)
@tool_errors
def list_topics(include_internal: bool = False) -> list[dict]:
    """List topics with partition count and replication factor.

    Args:
        include_internal: also list internal topics such as __consumer_offsets.
    """
    return admin.list_topics(include_internal)


@mcp.tool(annotations=READ_ONLY)
@tool_errors
def describe_topic(topic: str, include_defaults: bool = False) -> dict:
    """Partitions (leader/replicas/ISR) and configs of a topic.

    Args:
        topic: topic name.
        include_defaults: also return configs that are at their default value.
    """
    partitions = admin.topic_partitions(topic)
    return {
        "topic": topic,
        "replication_factor": max(len(p["replicas"]) for p in partitions),
        "partitions": partitions,
        "configs": admin.describe_configs(ResourceType.TOPIC, topic, only_overrides=not include_defaults),
    }


@mcp.tool(annotations=READ_ONLY)
@tool_errors
def describe_broker_configs(
    broker_id: int | None = None,
    keys: list[str] | None = None,
    include_defaults: bool = False,
) -> dict:
    """Configs of one broker, or the cluster-wide broker default when broker_id is omitted.

    Each entry shows value and source (DYNAMIC_BROKER_CONFIG, DYNAMIC_DEFAULT_BROKER_CONFIG,
    STATIC_BROKER_CONFIG = server.properties, DEFAULT_CONFIG).

    The cluster default (broker_id omitted) is read with `kafka-configs.sh --entity-default
    --describe` on a cluster node over SSH. It only holds dynamic defaults, so a key that
    is missing from the result is not set at that level.

    Args:
        broker_id: broker node.id (e.g. 101). Omit for the --entity-default level.
        keys: only these config names, e.g. ["min.insync.replicas", "log.retention.ms"].
        include_defaults: include configs at their built-in default (per-broker only).
    """
    if broker_id is None:
        defaults = remote.describe_broker_default_configs()
        configs = {
            k: {"value": v, "source": "DYNAMIC_DEFAULT_BROKER_CONFIG"}
            for k, v in defaults.items()
            if not keys or k in keys
        }
        return {"entity": "cluster-default", "configs": configs}
    configs = admin.describe_configs(ResourceType.BROKER, str(broker_id), only_overrides=not include_defaults, keys=keys)
    return {"entity": f"broker {broker_id}", "configs": configs}


@mcp.tool(annotations=READ_ONLY)
@tool_errors
def describe_controller_configs(controller_id: int | None = None) -> dict:
    """Dynamic config overrides of a controller (or the controllers' default entity).

    Runs `kafka-configs.sh --bootstrap-controller ... --describe` on a cluster node over SSH.

    Args:
        controller_id: controller node.id (e.g. 9991). Omit for the default entity.
    """
    _controller_ids(controller_id)
    return {
        "entity": "controller-default" if controller_id is None else f"controller {controller_id}",
        "dynamic_configs": remote.describe_controller_configs(controller_id),
    }


@mcp.tool(annotations=READ_ONLY)
@tool_errors
def describe_metadata_quorum() -> dict:
    """KRaft metadata quorum: leader, epoch, high watermark, voters/observers and their lag."""
    return remote.describe_metadata_quorum()


@mcp.tool(annotations=READ_ONLY)
@tool_errors
def get_jvm_options(host: str, role: Literal["broker", "controller"]) -> dict:
    """JVM options of a Kafka process on a host.

    Returns both the configured variables (systemd EnvironmentFile or the unit's
    Environment= lines, applied at next start) and the command line of the running JVM (currently in effect), so you can
    see whether a restart is pending.

    Args:
        host: a host from cluster_overview.configured_nodes (FQDN or short name). Must run the given role.
        role: "broker" or "controller".
    """
    r = Role(role)
    node = settings.process(host, r)
    path = settings.jvm_env_file_for(r)
    return {
        "host": node.host,
        "role": r.value,
        "env_file": path,
        "format": "systemd unit Environment=" if remote.is_unit_file(path) else "EnvironmentFile",
        "configured": remote.parse_jvm_env(path, remote.read_file(node.host, path)),
        "running_command_line": remote.running_jvm_args(node.host, r),
        "service_state": remote.service_state(node.host, r),
    }


@mcp.tool(annotations=READ_ONLY)
@tool_errors
def get_server_properties(
    host: str,
    role: Literal["broker", "controller"],
    keys: list[str] | None = None,
) -> dict:
    """Static properties file (broker.properties / controller.properties) of a host.

    Args:
        host: a host from cluster_overview.configured_nodes (FQDN or short name). Must run the given role.
        role: "broker" or "controller".
        keys: return only these properties.
    """
    r = Role(role)
    node = settings.process(host, r)
    path = settings.properties_path_for(r)
    props = remote.parse_properties(remote.read_file(node.host, path))
    # Never hand secrets (JAAS configs, keystore passwords) to the model.
    props = redact(props)
    if keys:
        props = {k: props.get(k) for k in keys}
    return {"host": node.host, "role": r.value, "path": path, "properties": props}


# --------------------------------------------------------------------------- #
# Read-only tools: broker load and balance (Prometheus; rules in REBALANCE.md)
# --------------------------------------------------------------------------- #
def _display(metric: str, value: float) -> tuple[str, float]:
    """Metric name and value in the unit the agent sees: MB/s, GB, fraction or count."""
    if metric.startswith(("bytes_", "replication_bytes_")):
        return f"{metric}_mb_s", round(value / MB, 3)
    if metric.endswith("_bytes"):
        return f"{metric[:-len('_bytes')]}_gb", round(value / GB, 2)
    if metric.endswith("_idle"):
        return metric, round(value, 3)
    return metric, round(value, 1)


_UNITS = {
    "*_mb_s": "MB/s (10^6 bytes per second) on that broker, averaged over the window",
    "*_gb": "GB (10^9 bytes)",
    "*_idle": "fraction 0..1 of time idle (Kafka docs: ideally > 0.3)",
    "messages_in": "messages/s",
    "max_replica_lag": "messages (worst follower partition on that broker)",
    "request_queue_size": "requests (peak over the window)",
    "*_p99_ms": "milliseconds",
    "leaders/replicas": "partition leaders / partition replicas hosted (cluster metadata)",
}


@mcp.tool(annotations=READ_ONLY)
@tool_errors
def broker_load() -> dict:
    """Load of each broker and whether the cluster is balanced or saturated (Prometheus).

    Per broker: bytes in/out, replication bytes in/out, messages in, leaders and
    partition replicas (from cluster metadata), log size on disk, disk use, follower
    max lag, request queue peak, request-handler and network-processor idle, p99
    produce/fetch time. Then applies the rules of REBALANCE.md:
      * a dimension (bytes_in, bytes_out, leaders, disk) is imbalanced when
        (max - min) / mean > KAFKA_MCP_BALANCE_MAX_GAP_PCT (20%)
      * a broker is saturated when idle < 0.3, the request queue or disk use is high,
        or it hosts more partition replicas than the soft limit
    Read-only: it recommends (verdict / actions), it never moves anything.

    The result has "verdict" (e.g. ["balanced"], ["rebalance_leaders"], ["scale_up"]),
    "dimensions" (gap_pct, highest/lowest broker id), "saturated_brokers",
    "rebalance_safe_now" + "rebalance_blockers", "brokers" (the numbers, see "units"),
    and "missing_metrics" (metrics Prometheus had no data for).
    """
    health = admin.health()
    layout = {int(k): v for k, v in health["partitions_per_broker"].items()}
    collected = collect_broker_metrics(prometheus, settings)
    live = len(health["live_brokers"])
    movable = sum(1 for meta in admin.partition_layout().values() if len(meta["replicas"]) < live)
    assessment = assess(collected["brokers"], layout, movable, health["healthy"], settings)

    hosts = {p.id: p.host for p in settings.broker_nodes}
    brokers = []
    for bid in sorted(layout):
        m = collected["brokers"].get(bid, {})
        row: dict[str, Any] = {"broker_id": bid, "host": hosts.get(bid), **layout[bid]}
        row.update(dict(_display(k, v) for k, v in m.items()))
        if m.get("disk_size_bytes") and "disk_avail_bytes" in m:
            row["disk_used_pct"] = round(100 * (1 - m["disk_avail_bytes"] / m["disk_size_bytes"]), 1)
        brokers.append(row)

    result = {
        **assessment,
        "brokers": brokers,
        "units": _UNITS,
        "window": settings.prometheus_rate_window,
        "missing_metrics": collected["missing"],
    }
    if collected["unmapped_instances"]:
        result["unmapped_instances"] = collected["unmapped_instances"]
    log.info("broker_load verdict=%s gaps=%s saturated=%s", assessment["verdict"],
             {k: v["gap_pct"] for k, v in assessment["dimensions"].items()}, assessment["saturated_brokers"])
    return result


@mcp.tool(annotations=READ_ONLY)
@tool_errors
def partition_load(
    topic: str | None = None,
    sort_by: Literal["bytes_in", "bytes_out", "size", "messages"] = "bytes_in",
    top: int = 20,
) -> dict:
    """Heaviest partitions with their leader, estimated traffic and size (Prometheus).

    Kafka has no per-partition byte metric, so est_bytes_in/out_mb_s split the topic's
    bytes by each partition's message rate (LogEndOffset growth). size_gb is the
    partition's log size. Use it to pick which leaders to move off the busiest broker
    that broker_load reports. Read-only.

    Args:
        topic: only this topic, e.g. "orders" (default: all topics).
        sort_by: "bytes_in" (default), "bytes_out", "size" or "messages".
        top: number of partitions to return (1-200, default 20).

    The result also has "estimated_leader_load" per broker id: the sum of the estimated
    bytes of the partitions it leads.
    """
    if topic is not None and (problem := topic_name_problem(topic)):
        raise ToolError(f"Invalid topic name {topic!r}: {problem}")
    if not 1 <= top <= 200:
        raise ToolError("top must be between 1 and 200.")
    leaders = admin.partition_layout()
    if topic is not None:
        leaders = {k: v for k, v in leaders.items() if k[0] == topic}
        if not leaders:
            raise ToolError(f"Topic {topic!r} does not exist.")
    pm = collect_partition_metrics(prometheus, settings, topic)
    rows = estimate_partitions(pm, leaders)

    per_leader: dict[str, dict[str, float]] = {}
    for r in rows:
        agg = per_leader.setdefault(str(r["leader"]), {"partitions": 0, "est_bytes_in_mb_s": 0.0,
                                                      "est_bytes_out_mb_s": 0.0})
        agg["partitions"] += 1
        agg["est_bytes_in_mb_s"] = round(agg["est_bytes_in_mb_s"] + r["est_bytes_in_mb_s"], 3)
        agg["est_bytes_out_mb_s"] = round(agg["est_bytes_out_mb_s"] + r["est_bytes_out_mb_s"], 3)

    key = {"bytes_in": "est_bytes_in_mb_s", "bytes_out": "est_bytes_out_mb_s",
           "size": "size_gb", "messages": "messages_in_per_s"}[sort_by]
    rows.sort(key=lambda r: r[key], reverse=True)
    return {
        "topic": topic,
        "sorted_by": sort_by,
        "partitions_total": len(rows),
        "partitions": rows[:top],
        "estimated_leader_load": per_leader,
        "window": settings.prometheus_rate_window,
        "missing_metrics": pm["missing"],
    }


# --------------------------------------------------------------------------- #
# Rebalance: propose (read-only) / apply (mutating) / status. Rules in REBALANCE.md
# --------------------------------------------------------------------------- #
# Proposed plans by id, so apply_rebalance only ever executes a plan the server computed.
_plans: dict[str, dict[str, Any]] = {}
_plans_lock = threading.Lock()


def _state_path() -> Path:
    """Survives container restarts (logs/ is a writable volume): cooldown and data moves in flight."""
    return settings.log_path.parent / "rebalance-state.json"


def _load_state() -> dict[str, Any]:
    try:
        return json.loads(_state_path().read_text())
    except FileNotFoundError:
        return {}
    except (OSError, ValueError) as exc:
        log.warning("Ignoring unreadable %s: %s", _state_path(), exc)
        return {}


def _save_state(state: dict[str, Any]) -> None:
    path = _state_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=1))
    os.replace(tmp, path)


def _movable_topic(topic: str) -> bool:
    # Internal topics (^_, e.g. __consumer_offsets: moving it moves group coordinators) stay put.
    return not protected_topics([topic], settings.protected_topic_patterns)


def _rebalance_blockers(health: dict[str, Any]) -> list[str]:
    """Reasons no plan may be applied now (shared by propose, apply and the cron job)."""
    blockers = []
    if not health["healthy"]:
        blockers.append("cluster is not healthy (cluster_health)")
    in_progress = remote.list_reassignments()
    if in_progress:
        blockers.append(f"{len(in_progress)} partition reassignment(s) still in progress (rebalance_status)")
    _, lag = prometheus.query_first(broker_queries(settings)["max_replica_lag"])
    lagging = sorted({x["labels"].get("instance", "") for x in lag if x["value"] > settings.balance_max_replica_lag})
    if lagging:
        blockers.append(f"follower lag above {settings.balance_max_replica_lag} messages on {lagging}")
    wait = _load_state().get("last_applied_at", 0) + settings.rebalance_cooldown_s - time.time()
    if wait > 0:
        blockers.append(f"cooldown: last plan applied less than {settings.rebalance_cooldown_s / 60:.0f} min ago "
                        f"({wait / 60:.0f} min left)")
    return blockers


def _display_move(m: dict[str, Any]) -> dict[str, Any]:
    out = {k: v for k, v in m.items() if k not in ("est_bytes_in", "est_bytes_out", "size")}
    if "est_bytes_in" in m:
        out["est_bytes_in_mb_s"] = round(m["est_bytes_in"] / MB, 3)
        out["est_bytes_out_mb_s"] = round(m["est_bytes_out"] / MB, 3)
    if "size" in m:
        out["size_gb"] = round(m["size"] / GB, 3)
    return out


@mcp.tool(annotations=READ_ONLY)
@tool_errors
def propose_rebalance(kind: Literal["leaders", "partitions"] = "leaders") -> dict:
    """Compute a rebalance plan from the current load (REBALANCE.md). Changes nothing.

    kind="leaders": move partition leadership from the busiest to the least busy broker
    (bytes in+out, then leader counts). Only the replica order changes; no data is copied.
    kind="partitions": move replicas (copies data, throttled) from the fullest to the
    emptiest broker. Only possible for partitions that have no replica on the emptiest
    broker, i.e. not when every partition is on every broker (RF = broker count).

    A plan is made only when broker_load reports that dimension as imbalanced
    ((max - min) / mean > 20%); it moves until every gap is <= 10% or after 10 moves.
    Internal topics (^_) never move.

    Args:
        kind: "leaders" (default) or "partitions".

    Returns "plan_id" (null when nothing should move, with "reason"), "moves",
    "gaps_before" / "gaps_after" (expected, in %), "blockers" (why it cannot be applied
    now) and "expires_in_s". Apply it with apply_rebalance(plan_id).
    """
    health = admin.health()
    layout = admin.partition_layout()
    counts = {int(k): v for k, v in health["partitions_per_broker"].items()}
    collected = collect_broker_metrics(prometheus, settings)
    metrics = collected["brokers"]
    live = set(health["live_brokers"])
    movable = sum(1 for meta in layout.values() if len(meta["replicas"]) < len(live))
    assessment = assess(metrics, counts, movable, health["healthy"], settings)
    dims = assessment["dimensions"]

    result: dict[str, Any] = {"kind": kind, "verdict": assessment["verdict"], "plan_id": None,
                              "missing_metrics": collected["missing"]}
    if kind == "leaders":
        needed = dims["bytes_in"]["imbalanced"] or dims["bytes_out"]["imbalanced"] or dims["leaders"]["imbalanced"]
    else:
        needed = dims["disk"]["imbalanced"]
    if not needed:
        result["reason"] = (f"no {kind} rebalance needed: no gap above {settings.balance_max_gap_pct:.0f}% "
                            f"(gaps: { {k: v['gap_pct'] for k, v in dims.items()} })")
        return result

    pm = collect_partition_metrics(prometheus, settings, None)
    parts = partition_estimates(pm, layout)
    if kind == "leaders":
        plan = plan_leader_moves(metrics, {i: c["leaders"] for i, c in counts.items()}, parts, settings, _movable_topic)
    else:
        plan = plan_partition_moves(metrics, parts, sorted(live), settings, _movable_topic)
    result.update(gaps_before=plan["gaps_before"], gaps_after=plan["gaps_after"])
    if not plan["moves"]:
        result["reason"] = plan.get("reason") or (
            "no move improves the balance (no suitable partition: moved partitions must already have a "
            "replica on the target broker for leaders, or none for partitions; internal topics never move)")
        return result

    plan_id = hashlib.sha256(json.dumps([kind, plan["moves"]], sort_keys=True).encode()).hexdigest()[:12]
    now = time.time()
    with _plans_lock:
        for pid in [p for p, v in _plans.items() if v["expires_at"] < now]:
            del _plans[pid]
        _plans[plan_id] = {"kind": kind, "moves": plan["moves"], "expires_at": now + settings.rebalance_plan_ttl_s,
                           "gaps_before": plan["gaps_before"], "gaps_after": plan["gaps_after"]}
    blockers = _rebalance_blockers(health)
    log.info("Rebalance plan %s kind=%s moves=%d gaps %s -> %s blockers=%s", plan_id, kind, len(plan["moves"]),
             plan["gaps_before"], plan["gaps_after"], blockers)
    result.update(
        plan_id=plan_id,
        moves=[_display_move(m) for m in plan["moves"]],
        blockers=blockers,
        apply_allowed=settings.allow_rebalance and not settings.read_only,
        expires_in_s=int(settings.rebalance_plan_ttl_s),
        note="Traffic per partition is estimated (topic bytes split by message share); after applying, "
             "broker_load shows the real effect after one rate window.",
    )
    if kind == "partitions":
        result["throttle_bytes_per_s"] = settings.rebalance_throttle_bytes_per_s
    return result


@mcp.tool(annotations=MUTATING)
@tool_errors
def apply_rebalance(plan_id: str, dry_run: bool = True) -> dict:
    """Apply a plan from propose_rebalance (kafka-reassign-partitions + preferred leader election).

    Refused unless KAFKA_MCP_ALLOW_REBALANCE=true, the cluster is healthy, no
    reassignment is in progress, the cooldown (30 min) since the last applied plan is over,
    and every partition still has the replicas the plan was made from (else propose again).

    * leaders plan: reorders each partition's replicas (same brokers, no data copied), then
      runs a preferred leader election. Returns when done, with each partition's new leader.
    * partitions plan: starts the data copy with a replication throttle and returns at once;
      follow it with rebalance_status, which also removes the throttle when it is done.

    Args:
        plan_id: the "plan_id" from propose_rebalance (valid for 15 minutes).
        dry_run: True (default) shows the reassignment that would be executed.
    """
    _ensure_writable()
    if not settings.allow_rebalance:
        raise ToolError("Rebalancing is disabled (set KAFKA_MCP_ALLOW_REBALANCE=true to enable).")
    with _plans_lock:
        plan = _plans.get(plan_id)
    if plan is None or plan["expires_at"] < time.time():
        raise ToolError(f"Unknown or expired plan {plan_id!r}: call propose_rebalance again.")

    layout = admin.partition_layout()
    stale = []
    for m in plan["moves"]:
        cur = layout.get((m["topic"], m["partition"]))
        if cur is None or cur["replicas"] != m["replicas_before"] or (
                plan["kind"] == "leaders" and cur["leader"] != m["from_leader"]):
            stale.append(f"{m['topic']}-{m['partition']}")
    if stale:
        raise ToolError(f"Plan {plan_id} is out of date (partitions changed: {stale[:10]}); call propose_rebalance again.")
    blockers = _rebalance_blockers(admin.health())
    if blockers:
        raise ToolError(f"Not applying plan {plan_id}: {'; '.join(blockers)}")

    reassignment = {"version": 1, "partitions": [
        {"topic": m["topic"], "partition": m["partition"], "replicas": m["replicas_after"]} for m in plan["moves"]]}
    throttle = settings.rebalance_throttle_bytes_per_s if plan["kind"] == "partitions" else None
    result: dict[str, Any] = {"plan_id": plan_id, "kind": plan["kind"], "dry_run": dry_run,
                              "moves": [_display_move(m) for m in plan["moves"]],
                              "gaps_before": plan["gaps_before"], "gaps_after_expected": plan["gaps_after"],
                              "reassignment": reassignment}
    if throttle:
        result["throttle_bytes_per_s"] = throttle
    if dry_run:
        result["message"] = "Re-run with dry_run=False to apply."
        return result

    log.warning("Applying rebalance plan %s kind=%s: %s", plan_id, plan["kind"], reassignment)
    output = remote.execute_reassignment(reassignment, throttle)
    with _plans_lock:
        _plans.pop(plan_id, None)
    state = _load_state()
    state["last_applied_at"] = time.time()
    state["last_plan"] = {"plan_id": plan_id, "kind": plan["kind"], "moves": len(plan["moves"]),
                          "applied_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    if plan["kind"] == "partitions":
        state["in_flight"] = reassignment  # rebalance_status verifies it and removes the throttle
        _save_state(state)
        log.info("APPLIED rebalance plan %s (data moves started) %s", plan_id, reassignment)
        result.update(status="in progress", cli_output=output,
                      next_step="Data is copying (throttled). Check rebalance_status until it reports done.")
        return result
    _save_state(state)

    # Same replica set, new order: completes almost at once. Wait for it, then elect.
    keys = {f"{m['topic']}-{m['partition']}" for m in plan["moves"]}
    deadline = time.monotonic() + 120
    while any(ln.split(":", 1)[0] in keys for ln in remote.list_reassignments()):
        if time.monotonic() > deadline:
            raise ToolError("Replica reordering did not finish within 120 s; check rebalance_status.")
        time.sleep(2)
    election = admin.elect_preferred_leaders([(m["topic"], m["partition"]) for m in plan["moves"]])
    after = admin.partition_layout()
    moved = []
    for m in plan["moves"]:
        key = f"{m['topic']}-{m['partition']}"
        leader = after.get((m["topic"], m["partition"]), {}).get("leader")
        moved.append({"partition": key, "leader_before": m["from_leader"], "leader_now": leader,
                      "ok": leader == m["to_leader"], "error": election.get(key)})
    log.info("APPLIED rebalance plan %s (leaders) before=%s after=%s", plan_id,
             {r["partition"]: r["leader_before"] for r in moved}, {r["partition"]: r["leader_now"] for r in moved})
    result.update(status="done", leaders=moved, failed=[r for r in moved if not r["ok"]],
                  next_step="broker_load shows the effect after one rate window "
                            f"({settings.prometheus_rate_window}).")
    return result


@mcp.tool(annotations=READ_ONLY)
@tool_errors
def rebalance_status() -> dict:
    """Reassignments in progress, the last applied plan and the cooldown.

    When the data moves of a partitions plan are complete, this also runs
    kafka-reassign-partitions --verify, which removes the replication throttle.
    """
    in_progress = remote.list_reassignments()
    state = _load_state()
    result: dict[str, Any] = {
        "in_progress": in_progress[:50],
        "in_progress_count": len(in_progress),
        "last_plan": state.get("last_plan"),
        "cooldown_left_s": max(0, int(state.get("last_applied_at", 0) + settings.rebalance_cooldown_s - time.time())),
        "rebalance_allowed": settings.allow_rebalance and not settings.read_only,
    }
    if state.get("in_flight") and not in_progress and not settings.read_only:
        result["verify_output"] = remote.verify_reassignment(state["in_flight"])
        state.pop("in_flight")
        _save_state(state)
        result["data_moves"] = "done; replication throttle removed"
        log.info("Rebalance data moves complete; throttle removed: %s", result["verify_output"][-300:])
    elif state.get("in_flight"):
        result["data_moves"] = "in progress (throttled)"
    return result


# --------------------------------------------------------------------------- #
# Mutating tools: dynamic configs (no restart needed)
# --------------------------------------------------------------------------- #
@mcp.tool(annotations=MUTATING)
@tool_errors
def alter_topic_config(
    topic: str | None = None,
    set_configs: dict[str, str] | None = None,
    delete_configs: list[str] | None = None,
    dry_run: bool = True,
    topics: list[str] | None = None,
    name_range: str | None = None,
) -> dict:
    """Change dynamic configs of one or many topics (kafka-configs --entity-type topics --alter).

    Examples: {"retention.ms": "604800000"} or {"retention.ms": "7d"}, {"min.insync.replicas": "2"},
    {"cleanup.policy": "compact"}. delete_configs reverts keys to the broker default.
    Durations such as "12h", "7d", "2w" in *.ms keys are converted to milliseconds.

    Args:
        topic: one topic name. For many topics use topics and/or name_range instead.
        set_configs: config -> new value.
        delete_configs: config names whose topic override should be removed.
        dry_run: True (default) validates on the cluster and shows the change without applying it.
        topics: several topic names, e.g. ["orders", "payments"].
        name_range: a numeric range of names, e.g. "test-{001..100}".
    """
    _ensure_writable()
    set_configs = normalize_configs(set_configs) or None
    _validate_dynamic_changes(set_configs, delete_configs)
    names = resolve_names(([topic] if topic else []) + list(topics or []), name_range, settings.max_topics_per_call)
    if len(names) == 1:
        return _alter_one_topic(names[0], set_configs, delete_configs, dry_run, None)

    existing = admin.topics_metadata()
    missing = [n for n in names if n not in existing]
    if missing:
        raise ToolError(f"Nothing was changed: {len(missing)} topics do not exist: {missing}")
    results, failed = [], {}
    for name in names:
        try:
            results.append(_alter_one_topic(name, set_configs, delete_configs, dry_run,
                                            existing[name]["replication_factor"]))
        except (ToolError, KafkaException) as exc:
            failed[name] = KafkaAdmin.error_text(exc) if isinstance(exc, KafkaException) else str(exc)
    return {
        "dry_run": dry_run,
        "counts": {"requested": len(names), "ok": len(results), "failed": len(failed)},
        "proposed": {**{k: "<default>" for k in delete_configs or []}, **(set_configs or {})},
        "topics": [{k: r[k] for k in ("topic", "before", "after") if k in r} for r in results],
        "failed": failed,
        "warnings": [w for r in results for w in r["warnings"]],
        "message": ("Validated by the cluster, NOT applied. Re-run with dry_run=False to apply."
                    if dry_run else f"Applied to {len(results)} topics."),
    }


def _alter_one_topic(
    topic: str,
    set_configs: dict[str, str] | None,
    delete_configs: list[str] | None,
    dry_run: bool,
    replication_factor: int | None,
) -> dict[str, Any]:
    warnings: list[str] = []
    if set_configs and "min.insync.replicas" in set_configs:
        rf = replication_factor if replication_factor is not None else admin.replication_factor(topic)
        warnings += _check_min_isr(set_configs["min.insync.replicas"], rf, f"topic {topic}")

    keys = list((set_configs or {}).keys()) + list(delete_configs or [])
    before = admin.current_values(ResourceType.TOPIC, topic, keys)
    admin.incremental_alter_configs(ResourceType.TOPIC, topic, set_configs, delete_configs, validate_only=dry_run)
    result: dict[str, Any] = {"topic": topic, "dry_run": dry_run, "before": before, "warnings": warnings}
    if dry_run:
        result["proposed"] = {**{k: "<default>" for k in delete_configs or []}, **(set_configs or {})}
        result["message"] = "Validated by the cluster, NOT applied. Re-run with dry_run=False to apply."
    else:
        result["after"] = admin.current_values(ResourceType.TOPIC, topic, keys)
        log.info("APPLIED topic config change topic=%s before=%s after=%s", topic, redact(before), redact(result["after"]))
    for w in warnings:
        log.warning(w)
    return result


@mcp.tool(annotations=MUTATING)
@tool_errors
def alter_broker_config(
    set_configs: dict[str, str] | None = None,
    delete_configs: list[str] | None = None,
    broker_id: int | None = None,
    dry_run: bool = True,
) -> dict:
    """Change dynamic broker configs without restart (kafka-configs --entity-type brokers --alter).

    broker_id omitted => cluster-wide default (--entity-default), which applies to every
    broker that has no per-broker override. Only dynamically-updatable broker configs
    are accepted (e.g. log.retention.ms, min.insync.replicas, num.io.threads,
    log.cleaner.threads, message.max.bytes); the cluster rejects others.

    The cluster default is changed with `kafka-configs.sh --entity-default --alter` on a
    cluster node over SSH. The CLI has no validate-only mode, so its dry run only shows
    the current and proposed values and is NOT validated by the cluster.

    Args:
        set_configs: config -> new value.
        delete_configs: config names whose dynamic override should be removed.
        broker_id: broker node.id (e.g. 101), or omit for the cluster default.
        dry_run: True (default) shows the change without applying it (validated by the
            cluster only when broker_id is given).
    """
    _ensure_writable()
    _validate_dynamic_changes(set_configs, delete_configs)
    if broker_id is not None and broker_id not in {p.id for p in settings.broker_nodes}:
        raise ToolError(f"Unknown broker id {broker_id}; configured: {[p.id for p in settings.broker_nodes]}")
    warnings: list[str] = []
    if set_configs and "min.insync.replicas" in set_configs:
        # Broker-level min ISR applies to topics without an override; the largest
        # possible replication factor is the number of brokers.
        warnings += _check_min_isr(set_configs["min.insync.replicas"], len(settings.broker_nodes), "the cluster (broker count)")

    keys = list((set_configs or {}).keys()) + list(delete_configs or [])
    proposed = {**{k: "<removed>" for k in delete_configs or []}, **(set_configs or {})}

    if broker_id is None:
        # librdkafka cannot address the --entity-default broker resource, so use the CLI.
        entity = "cluster-default"
        defaults = remote.describe_broker_default_configs()
        # Values at the default level itself (None = not set at that level).
        before = {k: defaults.get(k) for k in keys}
        result: dict[str, Any] = {"entity": entity, "dry_run": dry_run, "before": before, "warnings": warnings}
        if dry_run:
            result["proposed"] = proposed
            result["message"] = "NOT validated by the cluster (CLI has no validate-only mode), NOT applied. Re-run with dry_run=False to apply."
        else:
            result["cli_output"] = remote.alter_broker_default_configs(set_configs, delete_configs)
            defaults = remote.describe_broker_default_configs()
            result["after"] = {k: defaults.get(k) for k in keys}
            log.info("APPLIED broker config change entity=%s before=%s after=%s", entity, redact(before), redact(result["after"]))
        for w in warnings:
            log.warning(w)
        return result

    name = str(broker_id)
    entity = f"broker {broker_id}"
    # Values at the targeted entity itself (None = not set at that level).
    before = admin.current_values(ResourceType.BROKER, name, keys)
    admin.incremental_alter_configs(ResourceType.BROKER, name, set_configs, delete_configs, validate_only=dry_run)
    result = {"entity": entity, "dry_run": dry_run, "before": before, "warnings": warnings}
    if dry_run:
        result["proposed"] = proposed
        result["message"] = "Validated by the cluster, NOT applied. Re-run with dry_run=False to apply."
    else:
        result["after"] = admin.current_values(ResourceType.BROKER, name, keys)
        log.info("APPLIED broker config change entity=%s before=%s after=%s", entity, redact(before), redact(result["after"]))
    for w in warnings:
        log.warning(w)
    return result


@mcp.tool(annotations=MUTATING)
@tool_errors
def alter_controller_config(
    set_configs: dict[str, str] | None = None,
    delete_configs: list[str] | None = None,
    controller_id: int | None = None,
    dry_run: bool = True,
) -> dict:
    """Change dynamic configs of a KRaft controller (kafka-configs --bootstrap-controller --alter).

    Note: the CLI has no validate-only mode for controllers, so dry_run only shows the
    current overrides and the proposed change.

    Args:
        set_configs: config -> new value.
        delete_configs: config names whose dynamic override should be removed.
        controller_id: controller node.id (e.g. 9991), or omit for the controllers' default entity.
        dry_run: True (default) shows the change without applying it.
    """
    _ensure_writable()
    _validate_dynamic_changes(set_configs, delete_configs)
    _controller_ids(controller_id)
    before = remote.describe_controller_configs(controller_id)
    result: dict[str, Any] = {
        "entity": "controller-default" if controller_id is None else f"controller {controller_id}",
        "dry_run": dry_run,
        "current_overrides": before,
        "proposed": {**{k: "<removed>" for k in delete_configs or []}, **(set_configs or {})},
    }
    if dry_run:
        result["message"] = "NOT applied. Re-run with dry_run=False to apply."
        return result
    result["cli_output"] = remote.alter_controller_configs(controller_id, set_configs, delete_configs)
    result["after_overrides"] = remote.describe_controller_configs(controller_id)
    log.info("APPLIED controller config change %s before=%s after=%s", result["entity"], redact(before), redact(result["after_overrides"]))
    return result


# --------------------------------------------------------------------------- #
# Mutating tools: files on the hosts (restart needed)
# --------------------------------------------------------------------------- #
@mcp.tool(annotations=MUTATING)
@tool_errors
def set_jvm_option(
    role: Literal["broker", "controller"],
    variable: str,
    value: str | None,
    hosts: list[str] | None = None,
    dry_run: bool = True,
) -> dict:
    """Set (or remove, with value=null) a JVM environment variable of a Kafka service.

    Edits KAFKA_MCP_{BROKER,CONTROLLER}_JVM_ENV_FILE: a systemd EnvironmentFile
    (VAR="value" lines) or, if it is a unit file / drop-in (*.service, *.service.d/*.conf),
    its Environment="VAR=value" lines in [Service], followed by systemctl daemon-reload.

    Examples: variable="KAFKA_HEAP_OPTS", value="-Xms8g -Xmx8g";
    variable="KAFKA_JVM_PERFORMANCE_OPTS", value="-server -XX:+UseG1GC -XX:MaxGCPauseMillis=20".
    The file is backed up before writing. Changes take effect only after restart_node_service.

    Args:
        role: "broker" or "controller".
        variable: one of KAFKA_MCP_ALLOWED_JVM_VARIABLES.
        value: full new value of the variable (not a fragment), or null to remove it.
        hosts: hosts to change (default: all hosts running that role).
        dry_run: True (default) returns a diff per host without writing.
    """
    _ensure_writable()
    if not _ENV_VAR_RE.match(variable) or variable not in settings.allowed_jvm_variables:
        raise ToolError(f"Variable {variable!r} not allowed. Allowed: {settings.allowed_jvm_variables}")
    if value is not None and any(c in value for c in "\"\r\n\x00$`\\"):
        raise ToolError('JVM option values may not contain quotes, newlines, $, ` or backslashes.')
    if value is not None and variable == "KAFKA_HEAP_OPTS":
        xms, xmx = re.search(r"-Xms(\S+)", value), re.search(r"-Xmx(\S+)", value)
        if not xmx:
            raise ToolError("KAFKA_HEAP_OPTS must contain -Xmx.")
        if xms and xms.group(1) != xmx.group(1):
            log.warning("KAFKA_HEAP_OPTS with -Xms != -Xmx (%s vs %s)", xms.group(1), xmx.group(1))

    r = Role(role)
    path = settings.jvm_env_file_for(r)
    unit_file = remote.is_unit_file(path)
    changes = []
    for host in _hosts(hosts, r):
        before = remote.read_file(host, path)
        after = remote.render_jvm_env_update(path, before, variable, value)
        change: dict[str, Any] = {"host": host, "file": path, "diff": remote.unified_diff(before, after, path)}
        if before == after:
            change["status"] = "unchanged"
        elif dry_run:
            change["status"] = "dry-run"
        else:
            change["backup"] = remote.write_file_with_backup(host, path, after)
            if unit_file:
                remote.daemon_reload(host)
            change["status"] = "written (restart required)"
            log.info("APPLIED JVM option host=%s role=%s %s=%r", host, r.value, variable, redact(value))
        changes.append(change)
    return {
        "dry_run": dry_run,
        "changes": changes,
        "next_step": "Restart each changed node one at a time with restart_node_service." if not dry_run else
        "Review the diffs; re-run with dry_run=False to write.",
    }


@mcp.tool(annotations=MUTATING)
@tool_errors
def set_server_property(
    role: Literal["broker", "controller"],
    key: str,
    value: str | None,
    hosts: list[str] | None = None,
    dry_run: bool = True,
) -> dict:
    """Set (or remove, with value=null) a static property in broker.properties/controller.properties.

    Prefer alter_broker_config for configs that are dynamically updatable: they apply
    without restart. Identity/quorum/listener/log.dirs properties are protected.

    Args:
        role: "broker" or "controller".
        key: property name, e.g. "num.replica.fetchers".
        value: new value, or null to remove the line.
        hosts: hosts to change (default: all hosts running that role).
        dry_run: True (default) returns a diff per host without writing.
    """
    _ensure_writable()
    if not _CONFIG_KEY_RE.match(key):
        raise ToolError(f"Invalid property key: {key!r}")
    if key in settings.protected_properties:
        raise ToolError(f"Property '{key}' is protected (KAFKA_MCP_PROTECTED_PROPERTIES) and cannot be changed.")
    if value is not None and any(c in value for c in "\r\n\x00"):
        raise ToolError("Property value may not contain newlines.")

    r = Role(role)
    path = settings.properties_path_for(r)
    changes = []
    for host in _hosts(hosts, r):
        before = remote.read_file(host, path)
        after = remote.render_properties_update(before, key, value)
        change: dict[str, Any] = {"host": host, "file": path, "diff": remote.unified_diff(before, after, path)}
        if before == after:
            change["status"] = "unchanged"
        elif dry_run:
            change["status"] = "dry-run"
        else:
            change["backup"] = remote.write_file_with_backup(host, path, after)
            change["status"] = "written (restart required)"
            log.info("APPLIED static property host=%s role=%s %s", host, r.value, redact({key: value}))
        changes.append(change)
    return {"dry_run": dry_run, "changes": changes}


# --------------------------------------------------------------------------- #
# Mutating tool: restart
# --------------------------------------------------------------------------- #
MAX_CONTROLLER_LAG = 10


def _row_caught_up(row: dict[str, str]) -> bool:
    lag = row.get("Lag", "")
    return lag.isdigit() and int(lag) <= MAX_CONTROLLER_LAG


def _controller_caught_up(controller_id: int) -> bool:
    """True when the controller is back in the quorum and (almost) caught up."""
    for row in remote.describe_metadata_quorum()["replication"]:
        if row.get("NodeId") == str(controller_id):
            return _row_caught_up(row)
    return False


@mcp.tool(annotations=MUTATING)
@tool_errors
def restart_node_service(host: str, role: Literal["broker", "controller"], dry_run: bool = True) -> dict:
    """Restart ONE broker or controller process and wait until the cluster is healthy again.

    Pre-check: refuses to start if the cluster is not fully healthy (under-replicated or
    offline partitions, missing brokers), so a rolling restart can never take down two
    replicas. Exception (mode "recovery"): the target itself is the only node that is down,
    i.e. the broker is the only entry in missing_brokers, or the controller is the only
    quorum voter that is lagging/absent. Restarting a process that is already out of the
    cluster cannot remove a live replica or voter, so this brings a down node back.
    After the restart it waits up to KAFKA_MCP_RESTART_HEALTH_TIMEOUT_S for:
      * broker:     the broker to re-register and under-replicated partitions to reach 0
      * controller: the controller to rejoin the quorum with lag <= MAX_CONTROLLER_LAG (10)
    Call it for one host at a time; requires KAFKA_MCP_ALLOW_RESTART=true.

    Args:
        host: a host from cluster_overview.configured_nodes (FQDN or short name).
        role: "broker" or "controller".
        dry_run: True (default) only runs the pre-checks.

    The result has "mode": "rolling" (healthy cluster) or "recovery" (target was down).
    """
    _ensure_writable()
    if not settings.allow_restart:
        raise ToolError("Restarts are disabled (set KAFKA_MCP_ALLOW_RESTART=true to enable).")
    r = Role(role)
    node = settings.process(host, r)

    pre = admin.health()
    if r is Role.BROKER:
        recovery = pre["missing_brokers"] == [node.id]
    else:
        lagging = [row for row in remote.describe_metadata_quorum()["replication"]
                   if row.get("Status") == "Voter" and not _row_caught_up(row)]
        recovery = {row.get("NodeId") for row in lagging} == {str(node.id)}
        if lagging and not recovery:
            raise ToolError(f"Refusing to restart controller: quorum voters are lagging: {lagging}")
    # Recovery skips the health gate: broker recovery means the target is the only missing
    # broker (URP is its consequence); restarting a down controller cannot hurt partitions.
    if not pre["healthy"] and not recovery:
        raise ToolError(f"Refusing to restart {node.host} {r.value}: cluster is not healthy now: "
                        f"missing_brokers={pre['missing_brokers']} urp={pre['under_replicated_partitions']} "
                        f"offline={pre['offline_partitions']} under_min_isr={pre['under_min_isr_partitions']}")
    mode = "recovery" if recovery else "rolling"
    state_before = remote.service_state(node.host, r)

    if dry_run:
        return {"host": node.host, "role": r.value, "dry_run": True, "mode": mode,
                "service_state_before": state_before,
                "pre_checks": "passed", "message": "Re-run with dry_run=False to restart."}

    log.warning("[%s] %s restart mode=%s service_state_before=%s", node.host, r.value, mode, state_before)
    started = time.monotonic()
    remote.restart_service(node.host, r)

    deadline = started + settings.restart_health_timeout_s
    state = "unknown"
    while time.monotonic() < deadline:
        time.sleep(10)
        state = remote.service_state(node.host, r)
        if state != "active":
            log.debug("[%s] %s state=%s, waiting", node.host, r.value, state)
            continue
        try:
            if r is Role.BROKER:
                h = admin.health()
                if node.id in h["live_brokers"] and h["under_replicated_partitions"] == 0:
                    break
                log.info("[%s] broker up, waiting for ISR catch-up: urp=%d", node.host, h["under_replicated_partitions"])
            elif _controller_caught_up(node.id):
                break
            else:
                log.info("[%s] controller %d not caught up yet", node.host, node.id)
        except (KafkaException, RemoteError) as exc:
            log.debug("health probe failed while waiting: %s", exc)
    else:
        log.error("[%s] %s did not become healthy within %.0fs (state=%s)",
                  node.host, r.value, settings.restart_health_timeout_s, state)
        raise ToolError(f"{node.host} {r.value} restarted but not healthy after "
                        f"{settings.restart_health_timeout_s:.0f}s (service state={state}). "
                        "Do NOT restart other nodes; investigate first.")

    elapsed = time.monotonic() - started
    log.info("[%s] %s restarted and healthy in %.0fs", node.host, r.value, elapsed)
    return {"host": node.host, "role": r.value, "dry_run": False, "mode": mode, "restarted": True,
            "service_state_before": state_before, "healthy_after_s": round(elapsed), "service_state": state}


# --------------------------------------------------------------------------- #
# Mutating tools: topics (create / delete / add partitions)
# --------------------------------------------------------------------------- #
_PARTITION_ORDER_WARNING = (
    "Keyed messages go to partition hash(key) % partition count: after adding partitions the "
    "same key can land on a different partition, so per-key ordering across the change is not "
    "guaranteed. Consumers that assign partitions manually must be updated."
)


def _refuse_protected_topics(names: list[str], action: str) -> None:
    blocked = protected_topics(names, settings.protected_topic_patterns)
    if blocked:
        raise ToolError(f"Refused, nothing was {action}: {len(blocked)} protected topics "
                        f"(KAFKA_MCP_PROTECTED_TOPIC_PATTERNS {settings.protected_topic_patterns}): {blocked}")


@mcp.tool(annotations=MUTATING)
@tool_errors
def create_topics(
    topics: list[str | TopicSpec] | None = None,
    name_range: str | None = None,
    partitions: int | None = None,
    replication_factor: int | None = None,
    configs: dict[str, str] | None = None,
    dry_run: bool = True,
) -> dict:
    """Create one or many topics (kafka-topics --create).

    Give a list, a numeric range, or both:
      name_range="test-{001..100}"  -> test-001 ... test-100 (zero padding kept)
      topics=["orders", {"name": "audit", "partitions": 6, "configs": {"retention.ms": "30d"}}]
    For a file of topics, read it and pass one entry per topic; fields set on an entry
    override the call's defaults. Existing topics are skipped and reported, never changed.
    If any topic is invalid or protected, nothing is created.

    Args:
        topics: names and/or {name, partitions?, replication_factor?, configs?} objects.
        name_range: one numeric range, e.g. "test-{001..100}" or "app.{1..12}.events".
        partitions: default partition count (KAFKA_MCP_DEFAULT_TOPIC_PARTITIONS, default 1).
        replication_factor: default replication factor (KAFKA_MCP_DEFAULT_REPLICATION_FACTOR, default 3).
        configs: default topic configs, e.g. {"retention.ms": "7d"}. Durations such as "12h",
            "7d", "2w" in *.ms keys are converted to milliseconds.
        dry_run: True (default) validates every topic on the cluster without creating it.
    """
    _ensure_writable()
    overrides: dict[str, TopicSpec] = {}
    for entry in topics or []:
        spec = TopicSpec(name=entry) if isinstance(entry, str) else entry
        spec = spec.model_copy(update={"name": spec.name.strip()})
        if spec.name in overrides and overrides[spec.name] != spec:
            raise ToolError(f"Topic {spec.name} is listed twice with different settings.")
        overrides[spec.name] = spec
    names = resolve_names(list(overrides), name_range, settings.max_topics_per_call)
    defaults = {
        "partitions": partitions if partitions is not None else settings.default_topic_partitions,
        "replication_factor": (replication_factor if replication_factor is not None
                               else settings.default_replication_factor),
        "configs": normalize_configs(configs),
    }

    broker_count = len(settings.broker_nodes)
    plan, problems, warnings = [], {}, []
    for name in names:
        spec = overrides.get(name)
        p = spec.partitions if spec and spec.partitions is not None else defaults["partitions"]
        rf = spec.replication_factor if spec and spec.replication_factor is not None else defaults["replication_factor"]
        cfg = {**defaults["configs"], **normalize_configs(spec.configs if spec else None)}
        problem = topic_name_problem(name)
        if not problem and protected_topics([name], settings.protected_topic_patterns):
            problem = f"protected name (KAFKA_MCP_PROTECTED_TOPIC_PATTERNS {settings.protected_topic_patterns})"
        if not problem and not 1 <= p <= settings.max_partitions_per_topic:
            problem = f"partitions must be between 1 and {settings.max_partitions_per_topic}"
        if not problem and not 1 <= rf <= broker_count:
            problem = f"replication_factor must be between 1 and the broker count ({broker_count})"
        try:
            if not problem and cfg:
                _validate_dynamic_changes(cfg, None)
            if not problem and "min.insync.replicas" in cfg:
                warnings += _check_min_isr(cfg["min.insync.replicas"], rf, f"topic {name}")
        except ToolError as exc:
            problem = str(exc)
        if problem:
            problems[name] = problem
            continue
        if "." in name and "_" in name:
            warnings.append(f"{name}: mixing '.' and '_' can collide in metric names")
        plan.append({"name": name, "partitions": p, "replication_factor": rf, "configs": cfg})
    if problems:
        raise ToolError(f"Nothing was created: {len(problems)} invalid topics: {problems}")

    existing = admin.topics_metadata()
    to_create = [t for t in plan if t["name"] not in existing]
    already = [
        {"topic": t["name"], **existing[t["name"]],
         "matches_request": existing[t["name"]] == {"partitions": t["partitions"],
                                                     "replication_factor": t["replication_factor"]}}
        for t in plan if t["name"] in existing
    ]
    results = admin.create_topics(to_create, validate_only=dry_run) if to_create else {}
    ok = [t["name"] for t in to_create if results.get(t["name"]) is None]
    failed = {n: e for n, e in results.items() if e}
    differing = {
        t["name"]: {k: t[k] for k in ("partitions", "replication_factor", "configs") if t[k] != defaults[k]}
        for t in to_create
    }
    result: dict[str, Any] = {
        "dry_run": dry_run,
        "counts": {"requested": len(names), "ok": len(ok), "failed": len(failed), "already_exist": len(already)},
        "defaults": defaults,
        "overrides": {n: d for n, d in differing.items() if d},
        "validated" if dry_run else "created": ok,
        "failed": failed,
        "already_exist": already,
        "warnings": warnings,
    }
    if dry_run:
        result["message"] = (f"Validated by the cluster, NOT created. Re-run with dry_run=False to create "
                             f"{len(ok)} topics.")
    else:
        if ok:
            log.info("APPLIED created %d topics %s defaults=%s overrides=%s", len(ok), ok, redact(defaults),
                     redact(result["overrides"]))
        if failed:
            log.error("create_topics: %d topics failed: %s", len(failed), failed)
    for w in warnings:
        log.warning(w)
    return result


@mcp.tool(annotations=MUTATING)
@tool_errors
def delete_topics(
    topics: list[str] | None = None,
    name_range: str | None = None,
    expected_count: int | None = None,
    dry_run: bool = True,
) -> dict:
    """Delete topics and ALL their data (kafka-topics --delete). This cannot be undone.

    Only exact names or a numeric range: no wildcards or prefixes. Protected topics
    (KAFKA_MCP_PROTECTED_TOPIC_PATTERNS, default: names starting with "_" or "__") are
    always refused; if any requested topic is protected, nothing is deleted.
    Requires KAFKA_MCP_ALLOW_TOPIC_DELETE=true.

    Flow: dry run -> show to_delete to the user -> after explicit approval call again with
    dry_run=False and expected_count = the dry run's expected_count.

    Args:
        topics: exact topic names, e.g. ["test-001", "test-002"].
        name_range: a numeric range of names, e.g. "test-{001..100}".
        expected_count: required when dry_run=False: the number of topics the dry run listed.
            If the set changed in between, nothing is deleted.
        dry_run: True (default) only lists what would be deleted.
    """
    _ensure_writable()
    if not settings.allow_topic_delete:
        raise ToolError("Topic deletion is disabled (set KAFKA_MCP_ALLOW_TOPIC_DELETE=true to enable).")
    names = resolve_names(topics, name_range, settings.max_topics_per_call)
    invalid = {n: p for n in names if (p := topic_name_problem(n))}
    if invalid:
        raise ToolError(f"Nothing was deleted: invalid topic names (wildcards are not allowed): {invalid}")
    _refuse_protected_topics(names, "deleted")

    existing = admin.topics_metadata()
    to_delete = [n for n in names if n in existing]
    not_found = [n for n in names if n not in existing]
    if dry_run:
        return {
            "dry_run": True,
            "to_delete": [{"topic": n, **existing[n]} for n in to_delete],
            "not_found": not_found,
            "expected_count": len(to_delete),
            "message": (f"NOT deleted. {len(to_delete)} topics and all their data would be deleted permanently. "
                        f"After the user approves, re-run with dry_run=False and expected_count={len(to_delete)}."),
        }
    if expected_count != len(to_delete):
        raise ToolError(f"Nothing was deleted: expected_count={expected_count}, but {len(to_delete)} of the "
                        "requested topics exist now. Run the dry run again and confirm with the user.")
    if not to_delete:
        return {"dry_run": False, "deleted": [], "not_found": not_found, "message": "Nothing to delete."}
    results = admin.delete_topics(to_delete)
    deleted = [n for n in to_delete if results.get(n) is None]
    failed = {n: e for n, e in results.items() if e}
    if deleted:
        log.info("APPLIED deleted %d topics: %s", len(deleted), deleted)
    if failed:
        log.error("delete_topics: %d topics failed: %s", len(failed), failed)
    return {"dry_run": False, "deleted": deleted, "failed": failed, "not_found": not_found}


@mcp.tool(annotations=MUTATING)
@tool_errors
def increase_partitions(
    new_total: int,
    topics: list[str] | None = None,
    name_range: str | None = None,
    dry_run: bool = True,
) -> dict:
    """Raise the partition count of one or many topics (kafka-topics --alter --partitions).

    Partitions can only be increased, never reduced. Adding partitions changes which
    partition a message key maps to (see the warning in the result).

    Args:
        new_total: the new TOTAL number of partitions per topic, e.g. 12 (not the number to add).
        topics: topic names, e.g. ["orders"].
        name_range: a numeric range of names, e.g. "test-{001..100}".
        dry_run: True (default) validates on the cluster without changing anything.
    """
    _ensure_writable()
    names = resolve_names(topics, name_range, settings.max_topics_per_call)
    _refuse_protected_topics(names, "changed")
    if not 1 <= new_total <= settings.max_partitions_per_topic:
        raise ToolError(f"new_total must be between 1 and {settings.max_partitions_per_topic} "
                        "(KAFKA_MCP_MAX_PARTITIONS_PER_TOPIC)")
    existing = admin.topics_metadata()
    missing = [n for n in names if n not in existing]
    if missing:
        raise ToolError(f"Nothing was changed: topics do not exist: {missing}")
    too_many = {n: existing[n]["partitions"] for n in names if existing[n]["partitions"] > new_total}
    if too_many:
        raise ToolError(f"Nothing was changed: partitions can only be increased; these topics already "
                        f"have more than {new_total}: {too_many}")
    changes = {n: new_total for n in names if existing[n]["partitions"] < new_total}
    results = admin.create_partitions(changes, validate_only=dry_run) if changes else {}
    ok = [n for n in changes if results.get(n) is None]
    failed = {n: e for n, e in results.items() if e}
    result: dict[str, Any] = {
        "dry_run": dry_run,
        "new_total": new_total,
        "changes": [{"topic": n, "before": existing[n]["partitions"], "after": new_total} for n in ok],
        "unchanged": [n for n in names if n not in changes],
        "failed": failed,
        "warnings": [_PARTITION_ORDER_WARNING] if changes else [],
    }
    if dry_run:
        result["message"] = "Validated by the cluster, NOT applied. Re-run with dry_run=False to apply."
    elif ok:
        log.info("APPLIED increased partitions to %d on %d topics: %s", new_total, len(ok),
                 {n: existing[n]["partitions"] for n in ok})
    return result


# --------------------------------------------------------------------------- #
# ACLs (Topic, Group and Cluster resources)
# --------------------------------------------------------------------------- #
def _acl_call(fn: Callable[..., Any], *args: Any) -> Any:
    """Run an AdminClient ACL call; explain the common "no authorizer" failure."""
    try:
        return fn(*args)
    except KafkaException as exc:
        err = exc.args[0] if exc.args else None
        if isinstance(err, KafkaError) and err.code() == KafkaError.SECURITY_DISABLED:
            raise ToolError(
                "The cluster has no authorizer configured, so ACLs cannot be read or changed. Set "
                "authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer on every broker "
                "and controller (and super.users for admin principals) first."
            ) from exc
        raise


def _ensure_acl_changes() -> None:
    _ensure_writable()
    if not settings.allow_acl_changes:
        raise ToolError("ACL changes are disabled (set KAFKA_MCP_ALLOW_ACL_CHANGES=true to enable).")


def _principal_acls(principal: str) -> tuple[list[AclSpec], int]:
    """Managed ACL entries of ``principal`` and the number of entries on other resource types."""
    bindings = _acl_call(admin.describe_acls, list_filter(principal, None, None, False))
    specs = [s for b in bindings if (s := binding_to_spec(b)) is not None]
    return specs, len(bindings) - len(specs)


def _existing_acl_keys(principals: set[str]) -> set[tuple[str, ...]]:
    return {acl_key(s) for p in principals for s in _principal_acls(p)[0]}


def _check_acl_count(specs: list[AclSpec]) -> None:
    if len(specs) > settings.max_topics_per_call:
        raise ToolError(f"{len(specs)} ACL entries in one call; at most {settings.max_topics_per_call} "
                        "(KAFKA_MCP_MAX_TOPICS_PER_CALL)")


def _create_acl_entries(specs: list[AclSpec], dry_run: bool) -> dict:
    _ensure_acl_changes()
    specs = list({acl_key(s): s for s in specs}.values())
    _check_acl_count(specs)
    problems = [f"{s.model_dump()}: {p}" for s in specs if (p := acl_guard_problem(s, settings.protected_user_names))]
    if problems:
        raise ToolError("Refused, nothing was changed:\n- " + "\n- ".join(problems))
    warnings = [w for s in specs for w in acl_warnings(s)]
    existing = _existing_acl_keys({s.principal for s in specs})
    to_create = [s for s in specs if acl_key(s) not in existing]
    already = [s.model_dump() for s in specs if acl_key(s) in existing]
    if dry_run:
        return {
            "dry_run": True,
            "to_create": [s.model_dump() for s in to_create],
            "already_exist": already,
            "warnings": warnings,
            "message": ("NOT applied. Kafka has no validate-only mode for ACLs, so these entries were checked "
                        "by this server only. Re-run with dry_run=False after the user approves."),
        }
    pairs = [(to_binding(s), s) for s in to_create]
    results = _acl_call(admin.create_acls, [b for b, _ in pairs]) if pairs else {}
    created = [s.model_dump() for b, s in pairs if results.get(b) is None]
    failed = [{**s.model_dump(), "error": results[b]} for b, s in pairs if results.get(b)]
    if created:
        log.info("APPLIED created %d ACL entries: %s", len(created), created)
    if failed:
        log.error("create ACLs: %d entries failed: %s", len(failed), failed)
    return {"dry_run": False, "created": created, "failed": failed, "already_exist": already, "warnings": warnings}


def _delete_acl_entries(specs: list[AclSpec], expected_count: int | None, dry_run: bool, skipped: int = 0) -> dict:
    _ensure_acl_changes()
    specs = list({acl_key(s): s for s in specs}.values())
    _check_acl_count(specs)
    protected = sorted({s.principal for s in specs if principal_user(s.principal) in settings.protected_user_names})
    if protected:
        raise ToolError(f"Refused, nothing was changed: ACLs of protected users (KAFKA_MCP_PROTECTED_USERS) "
                        f"cannot be revoked: {protected}")
    existing = _existing_acl_keys({s.principal for s in specs})
    found = [s for s in specs if acl_key(s) in existing]
    not_found = [s.model_dump() for s in specs if acl_key(s) not in existing]
    warnings = ([f"{skipped} ACL entries on resource types this server does not manage "
                 "(e.g. TransactionalId) were left unchanged."] if skipped else [])
    if dry_run:
        return {
            "dry_run": True,
            "to_delete": [s.model_dump() for s in found],
            "not_found": not_found,
            "expected_count": len(found),
            "warnings": warnings,
            "message": (f"NOT applied. After the user approves, re-run with dry_run=False and "
                        f"expected_count={len(found)}."),
        }
    if expected_count != len(found):
        raise ToolError(f"Nothing was changed: expected_count={expected_count}, but {len(found)} matching ACL "
                        "entries exist now. Run the dry run again and confirm with the user.")
    pairs = [(to_exact_filter(s), s) for s in found]
    results = _acl_call(admin.delete_acls, [f for f, _ in pairs]) if pairs else {}
    deleted = [s.model_dump() for f, s in pairs if results.get(f) is None]
    failed = [{**s.model_dump(), "error": results[f]} for f, s in pairs if results.get(f)]
    if deleted:
        log.info("APPLIED deleted %d ACL entries: %s", len(deleted), deleted)
    if failed:
        log.error("delete ACLs: %d entries failed: %s", len(failed), failed)
    return {"dry_run": False, "deleted": deleted, "failed": failed, "not_found": not_found, "warnings": warnings}


@mcp.tool(annotations=READ_ONLY)
@tool_errors
def list_acls(
    principal: str | None = None,
    resource_type: Literal["topic", "group", "cluster"] | None = None,
    resource_name: str | None = None,
    match: bool = False,
) -> dict:
    """List ACL entries (kafka-acls --list). All filters are optional.

    match=False returns entries stored exactly under resource_name. match=True returns every
    entry that AFFECTS the resource, including "*" and prefixed entries: use it to answer
    "what may alice do on topic orders-1?" (principal="User:alice", resource_type="topic",
    resource_name="orders-1", match=True).

    Args:
        principal: e.g. "User:alice".
        resource_type: "topic", "group" or "cluster".
        resource_name: topic/group name (or prefix, as stored).
        match: see above; needs resource_type and resource_name.
    """
    if principal:
        principal_user(principal)
    bindings = _acl_call(admin.describe_acls, list_filter(principal, resource_type, resource_name, match))
    rows = sorted((binding_to_dict(b) for b in bindings),
                  key=lambda r: (r["principal"], r["resource_type"], r["resource_name"], r["operation"]))
    return {"count": len(rows), "acls": rows[:1000], "truncated": len(rows) > 1000}


@mcp.tool(annotations=MUTATING)
@tool_errors
def grant_access(
    principal: str,
    role: Literal["producer", "consumer", "topic_admin"],
    topics: list[str] | None = None,
    topic_prefix: str | None = None,
    group: str | None = None,
    group_prefix: str | None = None,
    dry_run: bool = True,
) -> dict:
    """Give a user a role on topics by creating the matching ALLOW ACL entries.

    Roles:
      producer     Topic: Write, Describe
      consumer     Topic: Read, Describe + Group: Read (group or group_prefix required)
      topic_admin  Topic: Alter, AlterConfigs, Delete, Describe, DescribeConfigs
    topic_prefix creates PREFIXED entries that also cover topics created later, e.g.
    topic_prefix="test-" for test-001...test-100. Entries that already exist are skipped.
    Requires KAFKA_MCP_ALLOW_ACL_CHANGES=true. Use create_acls for anything else.

    Args:
        principal: e.g. "User:alice".
        role: "producer", "consumer" or "topic_admin".
        topics: exact topic names, or ["*"] for every topic.
        topic_prefix: e.g. "orders-".
        group: consumer group name (consumer role).
        group_prefix: consumer group prefix (consumer role), e.g. "billing-".
        dry_run: True (default) lists the entries without creating them.
    """
    return _create_acl_entries(role_acls(principal, role, topics, topic_prefix, group, group_prefix), dry_run)


@mcp.tool(annotations=MUTATING)
@tool_errors
def revoke_access(
    principal: str,
    role: Literal["producer", "consumer", "topic_admin"],
    topics: list[str] | None = None,
    topic_prefix: str | None = None,
    group: str | None = None,
    group_prefix: str | None = None,
    expected_count: int | None = None,
    dry_run: bool = True,
) -> dict:
    """Remove the ACL entries of a role (the reverse of grant_access, same arguments).

    Only entries that exist exactly as grant_access would create them are removed.
    Flow: dry run -> show to_delete -> after approval call again with dry_run=False and
    expected_count = the dry run's expected_count. Requires KAFKA_MCP_ALLOW_ACL_CHANGES=true.

    Args:
        principal: e.g. "User:alice".
        role: "producer", "consumer" or "topic_admin".
        topics: exact topic names.
        topic_prefix: e.g. "orders-".
        group: consumer group name (consumer role).
        group_prefix: consumer group prefix (consumer role).
        expected_count: required when dry_run=False.
        dry_run: True (default) lists what would be removed.
    """
    specs = role_acls(principal, role, topics, topic_prefix, group, group_prefix)
    return _delete_acl_entries(specs, expected_count, dry_run)


@mcp.tool(annotations=MUTATING)
@tool_errors
def create_acls(acls: list[AclSpec], dry_run: bool = True) -> dict:
    """Create raw ACL entries (kafka-acls --add) for cases the roles do not cover.

    Each entry: {principal, resource_type, resource_name, pattern_type, operation, permission, host}.
      resource_type  "topic" | "group" | "cluster" (cluster resource_name is "kafka-cluster")
      pattern_type   "literal" (exact name, "*" = all) | "prefixed"
      operation      topic:   Read, Write, Create, Delete, Alter, Describe, DescribeConfigs, AlterConfigs, All
                     group:   Read, Describe, Delete, All
                     cluster: Create, Alter, Describe, ClusterAction, DescribeConfigs, AlterConfigs,
                              IdempotentWrite, All
      permission     "allow" (default) | "deny"
      host           "*" (default) or an IP address
    Example (monitoring user): {"principal": "User:monitor", "resource_type": "cluster",
    "operation": "DescribeConfigs"}.
    Refused: DENY on the cluster or on "*", DENY for protected users, and Cluster Alter/All
    (lets the user manage ACLs). Requires KAFKA_MCP_ALLOW_ACL_CHANGES=true.

    Args:
        acls: the entries to create.
        dry_run: True (default) lists the entries without creating them.
    """
    return _create_acl_entries([normalize_acl(a) for a in acls], dry_run)


@mcp.tool(annotations=MUTATING)
@tool_errors
def revoke_acls(
    acls: list[AclSpec] | None = None,
    principal: str | None = None,
    expected_count: int | None = None,
    dry_run: bool = True,
) -> dict:
    """Delete raw ACL entries (kafka-acls --remove): either the given entries, or ALL of a principal's.

    Entries are matched exactly (same fields as create_acls). With principal instead of acls,
    every Topic/Group/Cluster entry of that principal is removed.
    Flow: dry run -> show to_delete -> after approval call again with dry_run=False and
    expected_count = the dry run's expected_count. Requires KAFKA_MCP_ALLOW_ACL_CHANGES=true.

    Args:
        acls: exact entries to remove.
        principal: e.g. "User:alice", to remove all of that user's entries.
        expected_count: required when dry_run=False.
        dry_run: True (default) lists what would be removed.
    """
    if (acls is None) == (principal is None):
        raise ToolError("Give either acls or principal.")
    if principal is not None:
        if principal_user(principal) in settings.protected_user_names:
            raise ToolError(f"Refused: ACLs of protected users (KAFKA_MCP_PROTECTED_USERS) cannot be revoked: {principal}")
        specs, skipped = _principal_acls(principal)
        return _delete_acl_entries(specs, expected_count, dry_run, skipped)
    return _delete_acl_entries([normalize_acl(a) for a in acls or []], expected_count, dry_run)


# --------------------------------------------------------------------------- #
# SCRAM users (passwords are generated here and written to a file, never returned)
# --------------------------------------------------------------------------- #
def _ensure_user_changes(username: str) -> None:
    _ensure_writable()
    if not settings.allow_user_changes:
        raise ToolError("SCRAM user changes are disabled (set KAFKA_MCP_ALLOW_USER_CHANGES=true to enable).")
    check_scram_user(username)
    if username in settings.protected_user_names:
        raise ToolError(f"User {username} is protected (KAFKA_MCP_PROTECTED_USERS / the MCP's own SASL user) "
                        "and cannot be changed or deleted.")


def _secret_file(username: str) -> Path:
    return settings.scram_secrets_path / f"{username}.scram"


def _check_secrets_dir() -> None:
    directory = settings.scram_secrets_path
    if directory.exists() and not os.access(directory, os.W_OK | os.X_OK):
        raise ToolError(f"Secrets directory {directory} is not writable by this process (uid {os.getuid()}).")
    if not directory.exists() and not os.access(directory.parent, os.W_OK | os.X_OK):
        raise ToolError(f"Secrets directory {directory} does not exist and cannot be created.")


def _set_scram_credential(username: str, mechanism: str, iterations: int) -> Path:
    """Generate a password, store it in Kafka and in the secrets file; return the file path.

    The password is first written to a temp file (proves the directory is writable), then
    sent to Kafka; the file only replaces <user>.scram when Kafka accepted it.
    """
    directory = settings.scram_secrets_path
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    password = generate_password()
    tmp = directory / f".{username}.{secrets.token_hex(4)}.tmp"
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as fh:
        fh.write(f"# SCRAM credentials written by kafka-mcp at {time.strftime('%Y-%m-%d %H:%M:%S %Z')}\n"
                 f"username={username}\nmechanism={mechanism}\npassword={password}\n")
    try:
        upsert = UserScramCredentialUpsertion(
            username, ScramCredentialInfo(scram_mechanism(mechanism), iterations), password.encode()
        )
        error = admin.alter_scram([upsert]).get(username)
        if error:
            raise ToolError(f"Kafka rejected the credential for {username}: {error}")
        path = _secret_file(username)
        os.replace(tmp, path)
        return path
    finally:
        tmp.unlink(missing_ok=True)


@mcp.tool(annotations=READ_ONLY)
@tool_errors
def list_scram_users(users: list[str] | None = None) -> dict:
    """SCRAM users with their mechanisms and iterations (Kafka never returns passwords).

    Args:
        users: only these user names; omit for all users.
    """
    all_users = admin.scram_users()
    selected = {u: c for u, c in all_users.items() if not users or u in users}
    return {
        "count": len(selected),
        "users": [
            {"user": u, "credentials": c, "protected": u in settings.protected_user_names,
             "secret_file": str(_secret_file(u)) if _secret_file(u).exists() else None}
            for u, c in sorted(selected.items())
        ],
        "not_found": [u for u in users or [] if u not in all_users],
    }


@mcp.tool(annotations=MUTATING)
@tool_errors
def create_scram_user(
    username: str,
    mechanism: Literal["SCRAM-SHA-512", "SCRAM-SHA-256"] = "SCRAM-SHA-512",
    iterations: int = 8192,
    dry_run: bool = True,
) -> dict:
    """Create a SCRAM user with a generated password (kafka-configs --entity-type users --alter).

    The server generates a random 32-character password and writes it to
    <secrets dir>/<username>.scram (mode 600) on the MCP host. The password is NEVER returned
    to you: tell the user where the file is so an administrator can hand it over securely.
    Do not ask the user for a password. Access rights are separate: use grant_access.
    Requires KAFKA_MCP_ALLOW_USER_CHANGES=true.

    Args:
        username: 1-64 letters, digits, ".", "_" or "-", e.g. "billing-app".
        mechanism: "SCRAM-SHA-512" (default) or "SCRAM-SHA-256"; must match the client's sasl.mechanism.
        iterations: 4096-16384 (default 8192).
        dry_run: True (default) checks everything without creating the user.
    """
    _ensure_user_changes(username)
    check_iterations(iterations)
    users = admin.scram_users()
    if username in users:
        raise ToolError(f"User {username} already exists ({users[username]}). Use set_scram_password to "
                        "change its password.")
    _check_secrets_dir()
    path = _secret_file(username)
    if dry_run:
        return {"dry_run": True, "user": username, "mechanism": mechanism, "iterations": iterations,
                "secret_file": str(path),
                "message": "NOT created. A password will be generated and written to secret_file; it is never "
                           "shown here. Re-run with dry_run=False after the user approves."}
    path = _set_scram_credential(username, mechanism, iterations)
    log.info("APPLIED created SCRAM user %s mechanism=%s iterations=%d secret_file=%s", username, mechanism,
             iterations, path)
    return {"dry_run": False, "user": username, "created": True, "mechanism": mechanism, "iterations": iterations,
            "secret_file": str(path),
            "message": f"User created. The password is in {path} on the MCP host (./secrets/{path.name} next to "
                       "docker-compose.yml); it is not shown here. Next: grant_access for this user."}


@mcp.tool(annotations=MUTATING)
@tool_errors
def set_scram_password(
    username: str,
    mechanism: Literal["SCRAM-SHA-512", "SCRAM-SHA-256"] = "SCRAM-SHA-512",
    iterations: int | None = None,
    dry_run: bool = True,
) -> dict:
    """Give an existing SCRAM user a new generated password (the old one stops working).

    Like create_scram_user, the new password is written to <secrets dir>/<username>.scram
    on the MCP host and never returned. Clients using the old password fail to
    authenticate until they are updated. Requires KAFKA_MCP_ALLOW_USER_CHANGES=true.

    Args:
        username: an existing SCRAM user.
        mechanism: the credential to change, "SCRAM-SHA-512" (default) or "SCRAM-SHA-256".
        iterations: 4096-16384; omit to keep the current value.
        dry_run: True (default) checks everything without changing the password.
    """
    _ensure_user_changes(username)
    current = {c["mechanism"]: c["iterations"] for c in admin.scram_users().get(username, [])}
    if mechanism not in current:
        raise ToolError(f"User {username} has no {mechanism} credential (has: {sorted(current) or 'none'}). "
                        "Use create_scram_user for a new user.")
    iterations = iterations if iterations is not None else current[mechanism]
    check_iterations(iterations)
    _check_secrets_dir()
    path = _secret_file(username)
    if dry_run:
        return {"dry_run": True, "user": username, "mechanism": mechanism, "iterations": iterations,
                "secret_file": str(path),
                "warnings": ["Clients still using the old password will fail to authenticate."],
                "message": "NOT changed. Re-run with dry_run=False after the user approves."}
    path = _set_scram_credential(username, mechanism, iterations)
    log.info("APPLIED new SCRAM password for user %s mechanism=%s iterations=%d secret_file=%s", username,
             mechanism, iterations, path)
    return {"dry_run": False, "user": username, "password_changed": True, "mechanism": mechanism,
            "secret_file": str(path),
            "message": f"New password written to {path} on the MCP host; it is not shown here."}


@mcp.tool(annotations=MUTATING)
@tool_errors
def delete_scram_user(
    username: str,
    mechanism: Literal["SCRAM-SHA-512", "SCRAM-SHA-256"] | None = None,
    revoke_acls: bool = False,
    expected_acl_count: int | None = None,
    dry_run: bool = True,
) -> dict:
    """Delete a SCRAM user's credentials, optionally with all of its ACL entries.

    Without mechanism every credential of the user is deleted (the user can no longer log
    in) and its secrets file is removed. ACL entries are NOT removed unless revoke_acls=True;
    leftover entries would apply again if a user with the same name is created later.
    Flow: dry run -> show it -> after approval call again with dry_run=False (and, with
    revoke_acls=True, expected_acl_count = the dry run's expected_acl_count).
    Requires KAFKA_MCP_ALLOW_USER_CHANGES=true (and KAFKA_MCP_ALLOW_ACL_CHANGES=true for revoke_acls).

    Args:
        username: the user to delete.
        mechanism: delete only this credential; omit for all.
        revoke_acls: also delete every Topic/Group/Cluster ACL entry of User:<username>.
        expected_acl_count: required with revoke_acls=True and dry_run=False.
        dry_run: True (default) lists what would be deleted.
    """
    _ensure_user_changes(username)
    current = [c["mechanism"] for c in admin.scram_users().get(username, [])]
    if not current:
        raise ToolError(f"User {username} has no SCRAM credentials.")
    if mechanism and mechanism not in current:
        raise ToolError(f"User {username} has no {mechanism} credential (has: {current}).")
    to_remove = [mechanism] if mechanism else current
    removes_user = set(to_remove) == set(current)
    principal = f"User:{username}"
    if revoke_acls:
        _ensure_acl_changes()
    acl_specs, skipped = _principal_acls(principal)
    path = _secret_file(username)
    warnings = []
    if not revoke_acls and acl_specs:
        warnings.append(f"{len(acl_specs)} ACL entries of {principal} remain (revoke_acls=False); they apply "
                        "again if this user name is created later.")
    if skipped:
        warnings.append(f"{skipped} ACL entries on resource types this server does not manage are left unchanged.")
    if dry_run:
        return {"dry_run": True, "user": username, "credentials_to_delete": to_remove,
                "user_can_still_log_in": not removes_user,
                "acls_to_delete": [s.model_dump() for s in acl_specs] if revoke_acls else [],
                "expected_acl_count": len(acl_specs) if revoke_acls else None,
                "secret_file_to_delete": str(path) if removes_user and path.exists() else None,
                "warnings": warnings,
                "message": "NOT deleted. Re-run with dry_run=False after the user approves."}
    if revoke_acls and expected_acl_count != len(acl_specs):
        raise ToolError(f"Nothing was deleted: expected_acl_count={expected_acl_count}, but {principal} has "
                        f"{len(acl_specs)} ACL entries now. Run the dry run again.")
    deletions = [UserScramCredentialDeletion(username, scram_mechanism(m)) for m in to_remove]
    error = admin.alter_scram(deletions).get(username)
    if error:
        raise ToolError(f"Kafka refused to delete the credentials of {username}: {error}")
    log.info("APPLIED deleted SCRAM credentials %s of user %s", to_remove, username)
    result: dict[str, Any] = {"dry_run": False, "user": username, "credentials_deleted": to_remove,
                              "warnings": warnings}
    if removes_user and path.exists():
        path.unlink()
        result["secret_file_deleted"] = str(path)
    if revoke_acls and acl_specs:
        result["acls"] = _delete_acl_entries(acl_specs, len(acl_specs), dry_run=False)
    return result


# --------------------------------------------------------------------------- #
# Client quotas (throttles), kafka-configs --entity-type users/clients over SSH
# --------------------------------------------------------------------------- #
def _ensure_quota_changes(user: str | None, client_id: str | None) -> dict[str, str]:
    _ensure_writable()
    if not settings.allow_quota_changes:
        raise ToolError("Client quota changes are disabled (set KAFKA_MCP_ALLOW_QUOTA_CHANGES=true to enable).")
    entity = quota_entity(user, client_id)
    if user in settings.protected_user_names:
        raise ToolError(f"User {user} is protected (KAFKA_MCP_PROTECTED_USERS / the MCP's own SASL user); "
                        "its quotas cannot be changed.")
    return entity


def _entity_quotas(entity: dict[str, str]) -> dict[str, int | float | str]:
    """Quotas set on exactly ``entity`` ({} if none)."""
    return next((e["quotas"] for e in remote.describe_client_quotas(entity) if e["entity"] == entity), {})


def _quota_warnings(entity: dict[str, str], quotas: dict[str, int | float]) -> list[str]:
    warnings = []
    if entity.get("user") == DEFAULT_ENTITY:
        mcp_user = f", including the MCP's own user {settings.sasl_username}" if settings.sasl_username else ""
        warnings.append(f"The default user quota applies to every user without a quota of its own{mcp_user}.")
    elif "user" not in entity and entity.get("client_id") == DEFAULT_ENTITY:
        warnings.append("The default client-id quota applies to every client without a more specific quota.")
    for key in ("producer_byte_rate", "consumer_byte_rate"):
        if key in quotas and quotas[key] < 1024:
            warnings.append(f"{key}={quotas[key]} bytes/s is very low: these clients will be throttled hard "
                            "and may time out.")
    return warnings


@mcp.tool(annotations=READ_ONLY)
@tool_errors
def describe_client_quotas(user: str | None = None, client_id: str | None = None) -> dict:
    """Client quotas (throttles) of users and client ids (kafka-configs --entity-type users/clients --describe).

    A quota entity is a user, a client id, a user + client id pair, or the default
    ("<default>") of either. Without arguments every entity is listed. With user and/or
    client_id only the entities that can apply to them are listed; with a user name the
    result also has `effective`: per quota key the value Kafka enforces after its
    precedence rules (the most specific entity that sets the key wins; null = unlimited).
    Byte rates and request_percentage are enforced per broker. Runs kafka-configs.sh over
    SSH (one call per entity type, so it can take 10-30 s).

    Args:
        user: user name, e.g. "billing-app", or "<default>" for the default user entity.
        client_id: client.id, e.g. "billing-producer", or "<default>".
    """
    if user is not None or client_id is not None:
        quota_entity(user, client_id)
    entries = remote.describe_client_quotas()
    selected = [e for e in entries if quota_applies(e["entity"], user, client_id)]
    result: dict[str, Any] = {"count": len(selected), "quotas": selected, "units": QUOTA_KEYS}
    if user is not None and user != DEFAULT_ENTITY:
        cid = client_id if client_id != DEFAULT_ENTITY else None
        result["effective_for"] = entity_label(quota_entity(user, cid)) + ("" if cid else " (any client id without its own quota)")
        result["effective"] = effective_quotas(entries, user, cid)
    return result


@mcp.tool(annotations=MUTATING)
@tool_errors
def alter_client_quota(
    set_quotas: dict[str, str | int | float],
    user: str | None = None,
    client_id: str | None = None,
    dry_run: bool = True,
) -> dict:
    """Set client quotas (throttles) on a user, a client id or both (kafka-configs --alter --add-config).

    Keys: producer_byte_rate and consumer_byte_rate (bytes/s per broker; units accepted:
    "10MiB" = 10485760, "5MB" = 5000000), request_percentage (% of one network/I/O thread
    per broker, may exceed 100), controller_mutation_rate (partition creations/deletions
    per second). Quotas not named stay as they are. Clients over a quota are slowed down,
    not disconnected. A user + client_id entity overrides a user-only one, which overrides
    "<default>" (see describe_client_quotas `effective`). The CLI has no validate-only mode:
    the dry run shows current and proposed values and is NOT validated by the cluster.
    The applied result includes `after`; no need to call describe_client_quotas again.
    Requires KAFKA_MCP_ALLOW_QUOTA_CHANGES=true; protected users are refused.

    Args:
        set_quotas: quota -> value, e.g. {"producer_byte_rate": "10MiB", "request_percentage": 50}.
        user: user name, e.g. "billing-app", or "<default>" for every user without its own quota.
        client_id: client.id, e.g. "billing-producer", or "<default>".
        dry_run: True (default) shows the change without applying it.
    """
    entity = _ensure_quota_changes(user, client_id)
    proposed = normalize_quotas(set_quotas)
    before = _entity_quotas(entity)
    changes = {k: v for k, v in proposed.items() if before.get(k) != v}
    result: dict[str, Any] = {"entity": entity, "dry_run": dry_run, "before": before, "proposed": proposed,
                              "warnings": _quota_warnings(entity, proposed)}
    if not changes:
        result["message"] = "Every quota already has this value; nothing to change."
        return result
    if dry_run:
        result["message"] = ("NOT validated by the cluster (kafka-configs has no validate-only mode), NOT applied. "
                             "Re-run with dry_run=False to apply.")
        return result
    result["cli_output"] = remote.alter_client_quotas(entity, changes, None)
    result["after"] = _entity_quotas(entity)
    log.info("APPLIED client quota change entity=%s before=%s after=%s", entity_label(entity), before, result["after"])
    for w in result["warnings"]:
        log.warning(w)
    return result


@mcp.tool(annotations=MUTATING)
@tool_errors
def delete_client_quota(
    user: str | None = None,
    client_id: str | None = None,
    quotas: list[str] | None = None,
    expected_count: int | None = None,
    dry_run: bool = True,
) -> dict:
    """Remove client quotas from a user, a client id or both (kafka-configs --alter --delete-config).

    Removing a quota does not always make it unlimited: a less specific entity (e.g. the
    "<default>" user) may still set it; check describe_client_quotas(user=...) `effective`.
    Flow: dry run -> show it -> after approval call again with dry_run=False and
    expected_count = the dry run's expected_count.
    Requires KAFKA_MCP_ALLOW_QUOTA_CHANGES=true; protected users are refused.

    Args:
        user: user name, e.g. "billing-app", or "<default>".
        client_id: client.id, e.g. "billing-producer", or "<default>".
        quotas: keys to remove, e.g. ["producer_byte_rate"]; omit to remove all of the entity's quotas.
        expected_count: required with dry_run=False; the dry run's expected_count.
        dry_run: True (default) shows what would be removed.
    """
    entity = _ensure_quota_changes(user, client_id)
    unknown = [q for q in quotas or [] if q not in QUOTA_KEYS]
    if unknown:
        raise ToolError(f"Unknown quota keys {unknown}; supported: {sorted(QUOTA_KEYS)}")
    before = _entity_quotas(entity)
    label = entity_label(entity)
    if not before:
        raise ToolError(f"{label} has no quotas; nothing to remove.")
    to_remove = sorted(set(quotas)) if quotas else sorted(before)
    missing = [q for q in to_remove if q not in before]
    if missing:
        raise ToolError(f"Nothing was changed: {missing} not set on {label} (it has {sorted(before)}).")
    result: dict[str, Any] = {"entity": entity, "dry_run": dry_run, "before": before,
                              "to_remove": {q: before[q] for q in to_remove}}
    if dry_run:
        result["expected_count"] = len(to_remove)
        result["message"] = ("NOT removed. Re-run with dry_run=False and expected_count after the user approves.")
        return result
    if expected_count != len(to_remove):
        raise ToolError(f"Nothing was changed: expected_count={expected_count}, but {len(to_remove)} quotas would be "
                        "removed. Run the dry run again.")
    result["cli_output"] = remote.alter_client_quotas(entity, None, to_remove)
    result["after"] = _entity_quotas(entity)
    log.info("APPLIED removed client quotas %s entity=%s before=%s after=%s", to_remove, label, before, result["after"])
    return result


# --------------------------------------------------------------------------- #
# Entry point
# --------------------------------------------------------------------------- #
def main() -> None:
    log.info("Starting apache-kafka MCP server transport=%s nodes=%s read_only=%s allow_restart=%s",
             settings.transport, settings.host_summary(), settings.read_only, settings.allow_restart)
    log.debug("Effective settings: %s", settings.redacted_summary())
    try:
        if settings.transport == "http":
            mcp.run(transport="http", host=settings.http_host, port=settings.http_port)
        else:
            mcp.run(transport="stdio", show_banner=False)
    except Exception:
        log.fatal("MCP server terminated abnormally", exc_info=True)
        raise
    finally:
        remote.close()
        log.info("apache-kafka MCP server stopped")


if __name__ == "__main__":
    main()
