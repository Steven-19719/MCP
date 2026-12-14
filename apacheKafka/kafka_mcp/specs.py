"""
Pure helpers for the topic, ACL, SCRAM and quota tools (no I/O, easy to test directly).

* topic name lists: explicit names and ``test-{001..100}`` ranges, Kafka name rules,
  protected-name patterns
* ``*.ms`` config values in human units (``"7d"`` -> ``"604800000"``)
* ACL entries: the subset of Kafka's model this server supports (Topic, Group and
  Cluster resources), validation of an entry, role templates (producer, consumer,
  topic_admin) and conversion to/from confluent-kafka ``AclBinding`` objects
* SCRAM user names, mechanisms and generated passwords
* client quotas (throttles): entities, value validation and Kafka's precedence rules
"""

from __future__ import annotations

import ipaddress
import re
import secrets
import string
from typing import Any, Literal

from confluent_kafka.admin import (
    AclBinding,
    AclBindingFilter,
    AclOperation,
    AclPermissionType,
    ResourcePatternType,
    ResourceType,
    ScramMechanism,
)
from pydantic import BaseModel, Field

# --------------------------------------------------------------------------- #
# Topic names
# --------------------------------------------------------------------------- #
# Kafka's own rules: [a-zA-Z0-9._-], at most 249 characters, not "." or "..".
_TOPIC_NAME_RE = re.compile(r"^[a-zA-Z0-9._-]{1,249}$")
# One numeric range per name: "test-{001..100}" or "orders.{1..12}.v2".
_RANGE_RE = re.compile(r"^([^{}]*)\{(\d+)\.\.(\d+)\}([^{}]*)$")


class TopicSpec(BaseModel):
    """One topic to create. Unset fields fall back to the call's defaults."""

    name: str = Field(description='Topic name, e.g. "orders-eu"')
    partitions: int | None = Field(default=None, description="Partition count")
    replication_factor: int | None = Field(default=None, description="Replication factor")
    configs: dict[str, str] | None = Field(default=None, description='Topic configs, e.g. {"retention.ms": "7d"}')


def expand_range(name_range: str) -> list[str]:
    """``"test-{001..100}"`` -> ``["test-001", ..., "test-100"]``.

    Zero padding is kept when either bound has a leading zero (bash brace semantics).
    """
    m = _RANGE_RE.match(name_range.strip())
    if not m:
        raise ValueError(
            f"Invalid name_range {name_range!r}: use exactly one numeric range such as "
            '"test-{001..100}" (prefix, {start..end}, suffix)'
        )
    prefix, start_s, end_s, suffix = m.groups()
    start, end = int(start_s), int(end_s)
    if start > end:
        raise ValueError(f"Invalid name_range {name_range!r}: start {start} is greater than end {end}")
    padded = (len(start_s) > 1 and start_s[0] == "0") or (len(end_s) > 1 and end_s[0] == "0")
    width = max(len(start_s), len(end_s)) if padded else 0
    return [f"{prefix}{str(i).zfill(width)}{suffix}" for i in range(start, end + 1)]


def resolve_names(names: list[str] | None, name_range: str | None, max_count: int) -> list[str]:
    """Explicit names plus an optional range, de-duplicated in order, capped at ``max_count``."""
    if name_range:
        m = _RANGE_RE.match(name_range.strip())
        if m and int(m.group(3)) - int(m.group(2)) + 1 > max_count:
            raise ValueError(f"name_range {name_range!r} expands to more than {max_count} names "
                             "(KAFKA_MCP_MAX_TOPICS_PER_CALL)")
    combined = [n.strip() for n in (names or [])] + (expand_range(name_range) if name_range else [])
    result = list(dict.fromkeys(n for n in combined if n))
    if not result:
        raise ValueError("No topics given: pass topics and/or name_range.")
    if len(result) > max_count:
        raise ValueError(f"{len(result)} topics requested; at most {max_count} per call "
                         "(KAFKA_MCP_MAX_TOPICS_PER_CALL)")
    return result


def topic_name_problem(name: str) -> str | None:
    """Why Kafka would reject ``name``, or None if it is valid."""
    if name in (".", ".."):
        return "'.' and '..' are not allowed"
    if not _TOPIC_NAME_RE.match(name):
        return "only letters, digits, '.', '_' and '-' are allowed, at most 249 characters"
    return None


def protected_topics(names: list[str], patterns: list[str]) -> list[str]:
    return [n for n in names if any(re.search(p, n) for p in patterns)]


# --------------------------------------------------------------------------- #
# Config values
# --------------------------------------------------------------------------- #
_DURATION_RE = re.compile(r"^(\d+)\s*(ms|s|m|h|d|w)$", re.IGNORECASE)
_MS_PER_UNIT = {"ms": 1, "s": 1000, "m": 60_000, "h": 3_600_000, "d": 86_400_000, "w": 604_800_000}


def normalize_configs(configs: dict[str, str] | None) -> dict[str, str]:
    """Convert human durations in ``*.ms`` keys to milliseconds (``"7d"`` -> ``"604800000"``).

    Other values are passed through as strings; the cluster validates them.
    """
    out: dict[str, str] = {}
    for key, value in (configs or {}).items():
        text = str(value).strip()
        m = _DURATION_RE.match(text) if key.endswith(".ms") else None
        out[key] = str(int(m.group(1)) * _MS_PER_UNIT[m.group(2).lower()]) if m else text
    return out


# --------------------------------------------------------------------------- #
# ACLs
# --------------------------------------------------------------------------- #
CLUSTER_RESOURCE_NAME = "kafka-cluster"

# Kafka CLI spelling of every supported operation.
_OPERATIONS = {
    "Read": AclOperation.READ,
    "Write": AclOperation.WRITE,
    "Create": AclOperation.CREATE,
    "Delete": AclOperation.DELETE,
    "Alter": AclOperation.ALTER,
    "Describe": AclOperation.DESCRIBE,
    "ClusterAction": AclOperation.CLUSTER_ACTION,
    "DescribeConfigs": AclOperation.DESCRIBE_CONFIGS,
    "AlterConfigs": AclOperation.ALTER_CONFIGS,
    "IdempotentWrite": AclOperation.IDEMPOTENT_WRITE,
    "All": AclOperation.ALL,
}
_OPERATION_NAMES = {v: k for k, v in _OPERATIONS.items()}
# Operations Kafka accepts per resource type (Apache Kafka "Authorization and ACLs").
VALID_OPERATIONS: dict[str, set[str]] = {
    "topic": {"Read", "Write", "Create", "Delete", "Alter", "Describe", "DescribeConfigs", "AlterConfigs", "All"},
    "group": {"Read", "Describe", "Delete", "All"},
    "cluster": {"Create", "Alter", "Describe", "ClusterAction", "DescribeConfigs", "AlterConfigs",
                "IdempotentWrite", "All"},
}
_RESOURCE_TYPES = {"topic": ResourceType.TOPIC, "group": ResourceType.GROUP, "cluster": ResourceType.BROKER}
_RESOURCE_NAMES = {v: k for k, v in _RESOURCE_TYPES.items()}
_PATTERNS = {"literal": ResourcePatternType.LITERAL, "prefixed": ResourcePatternType.PREFIXED}
_PATTERN_NAMES = {v: k for k, v in _PATTERNS.items()}
_PERMISSIONS = {"allow": AclPermissionType.ALLOW, "deny": AclPermissionType.DENY}
_PERMISSION_NAMES = {v: k for k, v in _PERMISSIONS.items()}

# Role templates for grant_access / revoke_access: resource type -> operations.
ROLES: dict[str, dict[str, list[str]]] = {
    "producer": {"topic": ["Write", "Describe"]},
    "consumer": {"topic": ["Read", "Describe"], "group": ["Read"]},
    "topic_admin": {"topic": ["Alter", "AlterConfigs", "Delete", "Describe", "DescribeConfigs"]},
}


class AclSpec(BaseModel):
    """One ACL entry: principal + host may do operation on resource (allow or deny)."""

    principal: str = Field(description='"User:<name>", e.g. "User:alice"')
    resource_type: Literal["topic", "group", "cluster"]
    resource_name: str = Field(
        default=CLUSTER_RESOURCE_NAME,
        description='Topic/group name or prefix, "*" for all; for cluster always "kafka-cluster"',
    )
    pattern_type: Literal["literal", "prefixed"] = "literal"
    operation: str = Field(description='e.g. "Read", "Write", "Describe", "DescribeConfigs", "All"')
    permission: Literal["allow", "deny"] = "allow"
    host: str = Field(default="*", description='"*" or an IP address (host names are not supported)')


def canonical_operation(op: str) -> str:
    """``"describe_configs"`` / ``"DESCRIBECONFIGS"`` / ``"DescribeConfigs"`` -> ``"DescribeConfigs"``."""
    key = op.replace("_", "").replace("-", "").replace(" ", "").lower()
    for name in _OPERATIONS:
        if name.lower() == key:
            return name
    raise ValueError(f"Unknown ACL operation {op!r}. Valid: {sorted(_OPERATIONS)}")


def principal_user(principal: str) -> str:
    """``"User:alice"`` -> ``"alice"``; anything but a single ``User:`` principal is rejected."""
    if not principal.startswith("User:") or len(principal) == len("User:"):
        raise ValueError(f'Principal must look like "User:<name>", got {principal!r}')
    name = principal[len("User:"):]
    if name == "*" or any(c in name for c in "\r\n\x00"):
        raise ValueError(f"Wildcard or invalid principal {principal!r} is not allowed")
    return name


def normalize_acl(spec: AclSpec) -> AclSpec:
    """Validate one entry and return it in canonical form. Raises ValueError."""
    principal_user(spec.principal)
    op = canonical_operation(spec.operation)
    if op not in VALID_OPERATIONS[spec.resource_type]:
        raise ValueError(f"Operation {op} is not valid on a {spec.resource_type}. "
                         f"Valid: {sorted(VALID_OPERATIONS[spec.resource_type])}")
    name = spec.resource_name.strip()
    pattern = spec.pattern_type
    if spec.resource_type == "cluster":
        if name not in ("", CLUSTER_RESOURCE_NAME):
            raise ValueError(f'The cluster resource is always named "{CLUSTER_RESOURCE_NAME}", got {name!r}')
        name, pattern = CLUSTER_RESOURCE_NAME, "literal"
    elif not name:
        raise ValueError(f"resource_name is required for a {spec.resource_type}")
    elif pattern == "prefixed" and name == "*":
        raise ValueError('"*" cannot be a prefix; use pattern_type "literal" with "*" for all')
    if spec.host != "*":
        try:
            ipaddress.ip_address(spec.host)
        except ValueError as exc:
            raise ValueError(f'host must be "*" or an IP address (Kafka does not support host names), '
                             f"got {spec.host!r}") from exc
    return spec.model_copy(update={"operation": op, "resource_name": name, "pattern_type": pattern})


def acl_guard_problem(spec: AclSpec, protected_users: set[str]) -> str | None:
    """Why the server refuses to *create* this (normalized) entry, or None."""
    user = principal_user(spec.principal)
    if spec.permission == "deny":
        if user in protected_users:
            return f"{spec.principal} is protected (KAFKA_MCP_PROTECTED_USERS); it cannot be denied anything"
        if spec.resource_type == "cluster":
            return "DENY on the cluster resource can lock clients out of the whole cluster; ask an administrator"
        if spec.resource_name == "*" and spec.pattern_type == "literal":
            return f'DENY on every {spec.resource_type} ("*") is too broad; ask an administrator'
    elif spec.resource_type == "cluster" and spec.operation in ("Alter", "All"):
        return (f"Cluster {spec.operation} lets {spec.principal} manage ACLs and the cluster itself "
                "(privileged); ask an administrator")
    return None


def acl_warnings(spec: AclSpec) -> list[str]:
    if spec.permission == "allow" and spec.resource_name == "*" and spec.pattern_type == "literal":
        return [f"{spec.principal} gets {spec.operation} on EVERY {spec.resource_type} (\"*\")."]
    return []


def role_acls(
    principal: str,
    role: str,
    topics: list[str] | None,
    topic_prefix: str | None,
    group: str | None,
    group_prefix: str | None,
) -> list[AclSpec]:
    """Expand a role (producer / consumer / topic_admin) to its ACL entries."""
    if role not in ROLES:
        raise ValueError(f"Unknown role {role!r}. Valid: {sorted(ROLES)}")
    template = ROLES[role]
    topic_targets = [(t, "literal") for t in (topics or [])] + ([(topic_prefix, "prefixed")] if topic_prefix else [])
    group_targets = [(group, "literal")] if group else []
    group_targets += [(group_prefix, "prefixed")] if group_prefix else []
    if not topic_targets:
        raise ValueError("Give topics and/or topic_prefix.")
    if "group" in template and not group_targets:
        raise ValueError(f"Role {role} needs the consumer group: give group and/or group_prefix.")
    if "group" not in template and group_targets:
        raise ValueError(f"Role {role} does not use consumer groups; remove group/group_prefix.")
    specs = []
    for rtype, targets in (("topic", topic_targets), ("group", group_targets)):
        for name, pattern in targets:
            for op in template.get(rtype, []):
                specs.append(AclSpec(principal=principal, resource_type=rtype, resource_name=name,
                                     pattern_type=pattern, operation=op))
    return [normalize_acl(s) for s in specs]


def to_binding(spec: AclSpec) -> AclBinding:
    return AclBinding(
        _RESOURCE_TYPES[spec.resource_type],
        spec.resource_name,
        _PATTERNS[spec.pattern_type],
        spec.principal,
        spec.host,
        _OPERATIONS[spec.operation],
        _PERMISSIONS[spec.permission],
    )


def to_exact_filter(spec: AclSpec) -> AclBindingFilter:
    """A filter that matches exactly this one entry (used to delete it)."""
    return AclBindingFilter(
        _RESOURCE_TYPES[spec.resource_type],
        spec.resource_name,
        _PATTERNS[spec.pattern_type],
        spec.principal,
        spec.host,
        _OPERATIONS[spec.operation],
        _PERMISSIONS[spec.permission],
    )


def list_filter(
    principal: str | None, resource_type: str | None, resource_name: str | None, match: bool
) -> AclBindingFilter:
    """Filter for list_acls. ``match=True`` returns every entry that affects ``resource_name``."""
    if match and not (resource_type and resource_name):
        raise ValueError("match=True needs resource_type and resource_name")
    if resource_type and resource_type not in _RESOURCE_TYPES:
        raise ValueError(f"resource_type must be one of {sorted(_RESOURCE_TYPES)}")
    if resource_type == "cluster" and resource_name is None:
        resource_name = CLUSTER_RESOURCE_NAME
    return AclBindingFilter(
        _RESOURCE_TYPES[resource_type] if resource_type else ResourceType.ANY,
        resource_name,
        ResourcePatternType.MATCH if match else ResourcePatternType.ANY,
        principal,
        None,
        AclOperation.ANY,
        AclPermissionType.ANY,
    )


def binding_to_spec(b: AclBinding) -> AclSpec | None:
    """Convert a described binding; None for resource types this server does not manage."""
    rtype = _RESOURCE_NAMES.get(b.restype)
    if rtype is None or b.resource_pattern_type not in _PATTERN_NAMES or b.operation not in _OPERATION_NAMES:
        return None
    return AclSpec(
        principal=b.principal,
        resource_type=rtype,
        resource_name=b.name,
        pattern_type=_PATTERN_NAMES[b.resource_pattern_type],
        operation=_OPERATION_NAMES[b.operation],
        permission=_PERMISSION_NAMES.get(b.permission_type, "allow"),
        host=b.host,
    )


def binding_to_dict(b: AclBinding) -> dict[str, Any]:
    """Readable form of any described binding, including types this server does not manage."""
    spec = binding_to_spec(b)
    if spec is not None:
        return spec.model_dump()
    return {"principal": b.principal, "resource_type": b.restype.name.lower(), "resource_name": b.name,
            "pattern_type": b.resource_pattern_type.name.lower(), "operation": b.operation.name,
            "permission": b.permission_type.name.lower(), "host": b.host, "managed_by_this_server": False}


def acl_key(spec: AclSpec) -> tuple[str, ...]:
    return (spec.principal, spec.resource_type, spec.resource_name, spec.pattern_type,
            spec.operation, spec.permission, spec.host)


# --------------------------------------------------------------------------- #
# SCRAM users
# --------------------------------------------------------------------------- #
_SCRAM_USER_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
SCRAM_MECHANISMS = {"SCRAM-SHA-256": ScramMechanism.SCRAM_SHA_256, "SCRAM-SHA-512": ScramMechanism.SCRAM_SHA_512}
SCRAM_MECHANISM_NAMES = {v: k for k, v in SCRAM_MECHANISMS.items()}
SCRAM_MIN_ITERATIONS, SCRAM_MAX_ITERATIONS = 4096, 16384
_PASSWORD_ALPHABET = string.ascii_letters + string.digits  # safe inside JAAS quotes and shells


def check_scram_user(username: str) -> None:
    if not _SCRAM_USER_RE.match(username):
        raise ValueError(f"Invalid user name {username!r}: 1-64 letters, digits, '.', '_' or '-'")


def scram_mechanism(name: str) -> ScramMechanism:
    key = name.strip().upper().replace("_", "-")
    if key not in SCRAM_MECHANISMS:
        raise ValueError(f"mechanism must be one of {sorted(SCRAM_MECHANISMS)}, got {name!r}")
    return SCRAM_MECHANISMS[key]


def check_iterations(iterations: int) -> None:
    if not SCRAM_MIN_ITERATIONS <= iterations <= SCRAM_MAX_ITERATIONS:
        raise ValueError(f"iterations must be between {SCRAM_MIN_ITERATIONS} and {SCRAM_MAX_ITERATIONS}")


def generate_password(length: int = 32) -> str:
    return "".join(secrets.choice(_PASSWORD_ALPHABET) for _ in range(length))


# --------------------------------------------------------------------------- #
# Client quotas
# --------------------------------------------------------------------------- #
# A quota entity is {"user": ...} and/or {"client_id": ...}; this value stands for the
# default entity of that type (kafka-configs --entity-default).
DEFAULT_ENTITY = "<default>"
# Supported quota keys and their units. Kafka types the byte rates as LONG, the others as DOUBLE.
QUOTA_KEYS = {
    "producer_byte_rate": "bytes/s per broker",
    "consumer_byte_rate": "bytes/s per broker",
    "request_percentage": "% of one network/I/O thread per broker",
    "controller_mutation_rate": "partition creations/deletions per second",
}
_BYTE_RATE_KEYS = {"producer_byte_rate", "consumer_byte_rate"}
_CLIENT_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,255}$")
_BYTE_RATE_RE = re.compile(r"^(\d+(?:\.\d+)?)\s*(B|KB|MB|GB|KiB|MiB|GiB)?(?:/s)?$")
_BYTES_PER_UNIT = {"B": 1, "KB": 10**3, "MB": 10**6, "GB": 10**9, "KiB": 2**10, "MiB": 2**20, "GiB": 2**30}


def quota_entity(user: str | None, client_id: str | None) -> dict[str, str]:
    """Validated quota entity ``{"user"?, "client_id"?}`` (user first, as kafka-configs expects)."""
    if user is None and client_id is None:
        raise ValueError(f'Give user and/or client_id ("{DEFAULT_ENTITY}" for the default entity).')
    entity: dict[str, str] = {}
    if user is not None:
        if user != DEFAULT_ENTITY:
            check_scram_user(user)
        entity["user"] = user
    if client_id is not None:
        if client_id != DEFAULT_ENTITY and not _CLIENT_ID_RE.match(client_id):
            raise ValueError(f"Invalid client_id {client_id!r}: 1-255 letters, digits, '.', '_' or '-'")
        entity["client_id"] = client_id
    return entity


def entity_label(entity: dict[str, str]) -> str:
    return ", ".join(f"{k}={v}" for k, v in entity.items())


def quota_number(text: str) -> int | float | str:
    """``"1048576.0"`` -> 1048576, ``"50.5"`` -> 50.5 (kafka-configs prints every quota as a double)."""
    try:
        value = float(text)
    except ValueError:
        return text
    return int(value) if value.is_integer() else value


def normalize_quotas(quotas: dict[str, Any] | None) -> dict[str, int | float]:
    """Validate quota values; byte rates accept units (``"10MiB"`` = 10485760, ``"5MB"`` = 5000000)."""
    if not quotas:
        raise ValueError(f"set_quotas is empty; supported keys: {sorted(QUOTA_KEYS)}")
    out: dict[str, int | float] = {}
    for key, value in quotas.items():
        if key not in QUOTA_KEYS:
            raise ValueError(f"Unknown quota {key!r}; supported: {sorted(QUOTA_KEYS)}")
        text = str(value).strip()
        if isinstance(value, bool):
            raise ValueError(f"{key} must be a number, got {value!r}")
        if key in _BYTE_RATE_KEYS:
            m = _BYTE_RATE_RE.match(text)
            rate = round(float(m.group(1)) * _BYTES_PER_UNIT[m.group(2) or "B"]) if m else 0
            if rate < 1:
                raise ValueError(f'{key} must be at least 1 byte/s, e.g. 1048576, "10MiB" or "5MB"; got {value!r}')
            out[key] = rate
        else:
            try:
                number = float(text.rstrip("%").strip())
            except ValueError:
                number = 0.0
            if not 0 < number < float("inf"):
                raise ValueError(f"{key} must be a positive number, got {value!r}")
            out[key] = int(number) if number.is_integer() else number
    return out


def quota_applies(entity: dict[str, str], user: str | None, client_id: str | None) -> bool:
    """True if ``entity`` can apply to ``user`` / ``client_id`` (None = any)."""
    for key, wanted in (("user", user), ("client_id", client_id)):
        if wanted is not None and entity.get(key) not in (None, wanted, DEFAULT_ENTITY):
            return False
    return True


def effective_quotas(entries: list[dict], user: str, client_id: str | None) -> dict[str, dict | None]:
    """The quota Kafka enforces per key for ``user`` connecting with ``client_id``.

    Kafka resolves every key separately; the first entity in this order that sets it wins:
    user+client, user+default client, user, default user+client, default user+default
    client, default user, client, default client. ``client_id=None`` means a client id
    without quotas of its own. None = no quota (unlimited).
    """
    d, c = DEFAULT_ENTITY, client_id
    order = [(user, c), (user, d), (user, None), (d, c), (d, d), (d, None), (None, c), (None, d)]
    if c is None:
        order = [order[i] for i in (1, 2, 4, 5, 7)]
    by_entity = {(e["entity"].get("user"), e["entity"].get("client_id")): e for e in entries}
    result: dict[str, dict | None] = {}
    for key in QUOTA_KEYS:
        result[key] = None
        for u, cid in order:
            entry = by_entity.get((u, cid))
            if entry and key in entry["quotas"]:
                result[key] = {"value": entry["quotas"][key], "from": entity_label(entry["entity"])}
                break
    return result
