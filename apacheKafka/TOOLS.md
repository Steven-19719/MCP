# Kafka MCP tools

The `apache-kafka` MCP server (`kafka_mcp/server.py`) exposes **35 tools**: 16 read-only and
19 mutating. They administer the KRaft cluster `aki01/aki02/aki03.stnl.com`, where each host
runs a broker (ids 101/102/103) and a separate controller (ids 9991/9992/9993). The server
runs on `metrics.stnl.com`.

Hosts and ids come from `.env`: `KAFKA_MCP_NODES` when each host runs both processes, or
`KAFKA_MCP_BROKERS` + `KAFKA_MCP_CONTROLLERS` when they run on separate hosts. Without
either the code falls back to `ak01–03.stnl.com` with brokers 1/2/3 and controllers
101/102/103, so production must set it. Unknown hosts, `broker_id`s and `controller_id`s
are rejected, and so is a `host` + `role` pair where that host does not run that role.

| # | Tool | Kind | Reaches the cluster via | Restart needed |
|---|---|---|---|---|
| 1 | `cluster_overview` | read-only | AdminClient | – |
| 2 | `cluster_health` | read-only | AdminClient | – |
| 3 | `list_topics` | read-only | AdminClient | – |
| 4 | `describe_topic` | read-only | AdminClient | – |
| 5 | `describe_broker_configs` | read-only | AdminClient; cluster default: SSH → `kafka-configs.sh --bootstrap-server` | – |
| 6 | `describe_controller_configs` | read-only | SSH → `kafka-configs.sh --bootstrap-controller` | – |
| 7 | `describe_metadata_quorum` | read-only | SSH → `kafka-metadata-quorum.sh` | – |
| 8 | `get_jvm_options` | read-only | SSH (env file, `/proc/<pid>/cmdline`, systemd) | – |
| 9 | `get_server_properties` | read-only | SSH (`*.properties`) | – |
| 10 | `list_acls` | read-only | AdminClient | – |
| 11 | `list_scram_users` | read-only | AdminClient | – |
| 12 | `alter_topic_config` | mutating | AdminClient | no |
| 13 | `alter_broker_config` | mutating | AdminClient; cluster default: SSH → `kafka-configs.sh --bootstrap-server` | no |
| 14 | `alter_controller_config` | mutating | SSH → `kafka-configs.sh --bootstrap-controller` | no |
| 15 | `set_jvm_option` | mutating | SSH (edit env file) | **yes** |
| 16 | `set_server_property` | mutating | SSH (edit `*.properties`) | **yes** |
| 17 | `restart_node_service` | mutating | SSH (`systemctl daemon-reload` + `restart`) + health polling | – |
| 18 | `create_topics` | mutating | AdminClient | no |
| 19 | `delete_topics` | mutating | AdminClient | no |
| 20 | `increase_partitions` | mutating | AdminClient | no |
| 21 | `grant_access` | mutating | AdminClient | no |
| 22 | `revoke_access` | mutating | AdminClient | no |
| 23 | `create_acls` | mutating | AdminClient | no |
| 24 | `revoke_acls` | mutating | AdminClient | no |
| 25 | `create_scram_user` | mutating | AdminClient + secrets file on the MCP host | no |
| 26 | `set_scram_password` | mutating | AdminClient + secrets file on the MCP host | no |
| 27 | `delete_scram_user` | mutating | AdminClient | no |
| 28 | `describe_client_quotas` | read-only | SSH → `kafka-configs.sh --bootstrap-server` | – |
| 29 | `alter_client_quota` | mutating | SSH → `kafka-configs.sh --bootstrap-server` | no |
| 30 | `delete_client_quota` | mutating | SSH → `kafka-configs.sh --bootstrap-server` | no |
| 31 | `broker_load` | read-only | Prometheus HTTP API + AdminClient | – |
| 32 | `partition_load` | read-only | Prometheus HTTP API + AdminClient | – |
| 33 | `propose_rebalance` | read-only | Prometheus HTTP API + AdminClient + SSH (`kafka-reassign-partitions.sh --list`) | – |
| 34 | `apply_rebalance` | mutating | SSH → `kafka-reassign-partitions.sh --execute` + AdminClient preferred election | no |
| 35 | `rebalance_status` | read-only | SSH → `kafka-reassign-partitions.sh --list` / `--verify` | – |

`host` arguments accept the FQDN (`aki01.stnl.com`) or the short name (`aki01`).
`role` is always `"broker"` or `"controller"`.

---

## Read-only tools

All are annotated `readOnlyHint=True`, so MCP clients can run them without confirmation.

### `cluster_overview()`
Cluster id, live brokers, `configured_nodes` (one entry per host: `host` plus `broker_id`
and/or `controller_id`, whichever run there), topic count,
and a health summary: `healthy`, `missing_brokers`, `under_replicated_partitions`,
`offline_partitions`, `under_min_isr_partitions`. Also reports the guard flags
`read_only_mode` and `restart_allowed`.

> `controller_reported_by_brokers` is **not** the KRaft quorum leader. Use
> `describe_metadata_quorum` for that.

### `cluster_health()`
Detailed partition health: under-replicated, offline and under-min-ISR partitions, plus
missing brokers. Run it before and after every change and before every restart.

Returns `healthy`, `live_brokers`, `missing_brokers`, `topics`,
`under_replicated_partitions`, `offline_partitions`, `under_min_isr_partitions` (counts),
and `details` with up to 50 partitions per category (`topic`, `partition`, `replicas`,
`isr`; under-min-ISR entries also have `min_insync_replicas`). `healthy` is true only when
all configured brokers are live and all three counts are 0.

Also returns `partitions_per_broker` (`{"<broker id>": {"leaders": n, "replicas": n}}`,
internal topics included), `partition_soft_limit` (`KAFKA_MCP_PARTITION_SOFT_LIMIT`,
default 4000) and `brokers_over_partition_soft_limit` (broker ids). Exceeding the soft limit
does **not** make `healthy` false; it is a capacity warning (see `REBALANCE.md`).

### `list_topics(include_internal=False)`
| Arg | Type | Description |
|---|---|---|
| `include_internal` | bool | also list `__`-prefixed topics such as `__consumer_offsets` |

Returns `[{topic, partitions, replication_factor}]`.

### `describe_topic(topic, include_defaults=False)`
| Arg | Type | Description |
|---|---|---|
| `topic` | str | topic name |
| `include_defaults` | bool | also return configs still at their default value |

Returns the replication factor, every partition's leader/replicas/ISR, and the topic configs
(overrides only, by default).

### `describe_broker_configs(broker_id=None, keys=None, include_defaults=False)`
| Arg | Type | Description |
|---|---|---|
| `broker_id` | int \| null | broker `node.id`, e.g. `101`; omit for the cluster default (`--entity-default`) |
| `keys` | list[str] \| null | only these configs, e.g. `["min.insync.replicas", "log.retention.ms"]` |
| `include_defaults` | bool | include configs at their built-in default (per broker only; ignored without `broker_id`) |

Each entry has `value`, `source` (`DYNAMIC_BROKER_CONFIG`, `DYNAMIC_DEFAULT_BROKER_CONFIG`,
`STATIC_BROKER_CONFIG`, `DEFAULT_CONFIG`), `is_default`, `read_only` and `sensitive`.
Sensitive values come back as `null`.

With `broker_id` omitted, librdkafka cannot address the `--entity-default` resource, so this
runs `kafka-configs.sh --bootstrap-server ... --entity-default --describe` over SSH. That
level holds only dynamic defaults: each entry has `value` and
`source=DYNAMIC_DEFAULT_BROKER_CONFIG`, and a key that is missing is not set there.

### `describe_controller_configs(controller_id=None)`
| Arg | Type | Description |
|---|---|---|
| `controller_id` | int \| null | controller `node.id`, e.g. `9991`; omit for the controllers' default entity |

Returns the controller's dynamic overrides. librdkafka cannot reach KRaft controllers, so
this runs `kafka-configs.sh --bootstrap-controller ... --describe` over SSH.

### `describe_metadata_quorum()`
KRaft quorum status: leader, epoch, high watermark, and voters/observers with their lag.

### `get_jvm_options(host, role)`
| Arg | Type | Description |
|---|---|---|
| `host` | str | e.g. `"aki01"` |
| `role` | `"broker"` \| `"controller"` | which process |

Returns `format` and the variables configured in the systemd `EnvironmentFile` or the unit's
`Environment=` lines (applied at next start),
the command line of the running JVM (in effect now) and the service state. Compare the two
to see whether a restart is pending.

### `get_server_properties(host, role, keys=None)`
| Arg | Type | Description |
|---|---|---|
| `host` | str | e.g. `"aki02"` |
| `role` | `"broker"` \| `"controller"` | selects `broker.properties` or `controller.properties` |
| `keys` | list[str] \| null | return only these properties |

Secrets (`password`, `secret`, `jaas`, `credential`, `token`) are redacted.

### `list_acls(principal=None, resource_type=None, resource_name=None, match=False)`
| Arg | Type | Description |
|---|---|---|
| `principal` | str \| null | e.g. `"User:alice"` |
| `resource_type` | `"topic"` \| `"group"` \| `"cluster"` \| null | filter by type |
| `resource_name` | str \| null | name (or prefix) as stored |
| `match` | bool | `true`: every entry that **affects** the resource, including `*` and prefixed entries. Needs `resource_type` and `resource_name` |

Returns `count`, `acls` (at most 1000; `truncated` says if there were more). Each entry has
`principal`, `resource_type`, `resource_name`, `pattern_type`, `operation`, `permission`,
`host`. Entries on types this server does not manage (e.g. TransactionalId) are shown
with `managed_by_this_server: false`. Without an authorizer on the cluster it returns a
clear error.

### `list_scram_users(users=None)`
Each user with its credentials (`mechanism`, `iterations`), whether it is `protected`, and
its `secret_file` if one exists. Kafka never returns passwords.

### `describe_client_quotas(user=None, client_id=None)`
Equivalent to `kafka-configs --entity-type users/clients --describe` (run over SSH; one
CLI call per entity shape, so a full listing can take 10–30 s).

| Arg | Type | Meaning |
|---|---|---|
| `user` | str \| null | user name, or `"<default>"` for the default user entity |
| `client_id` | str \| null | `client.id`, or `"<default>"` |

Returns `count`, `quotas` (`[{entity: {user?, client_id?}, quotas: {key: value}}]`) and
`units`. With `user` and/or `client_id` only entities that can apply to them are listed.
With a user name it also returns `effective`: per key the value Kafka enforces and the
entity it comes from (`null` = unlimited), resolved in Kafka's precedence order
user+client → user+`<default>` client → user → `<default>` user+client → `<default>`
user+`<default>` client → `<default>` user → client → `<default>` client. Without
`client_id`, `effective` is for a client id that has no quota of its own.

### `broker_load()`
Load per broker from Prometheus (`KAFKA_MCP_PROMETHEUS_URL`; the tool errors if it is
unset), judged by the rules in [`REBALANCE.md`](REBALANCE.md). Read-only: it recommends,
it never moves anything.

Returns:
- `brokers`: one row per broker id with `host`, `leaders`, `replicas` (metadata) and, where
  Prometheus has data, `bytes_in_mb_s`, `bytes_out_mb_s`, `replication_bytes_in_mb_s`,
  `replication_bytes_out_mb_s`, `messages_in`, `log_size_gb`, `max_replica_lag`,
  `request_queue_size` (peak), `network_idle`, `handler_idle` (0..1), `produce_p99_ms`,
  `fetch_consumer_p99_ms`, `disk_avail_gb`, `disk_size_gb`, `disk_used_pct`. `units` explains them.
- `dimensions`: per `bytes_in`, `bytes_out`, `leaders`, `disk`: `gap_pct` ((max − min) / mean),
  `imbalanced` (gap > `BALANCE_MAX_GAP_PCT`, default 20), `highest` / `lowest` broker id.
- `saturated_brokers`: `{"<broker id>": ["request handler idle 25% < 30%", ...]}`.
- `verdict`: list of `balanced`, `insufficient_data`, `rebalance_leaders`,
  `move_partitions`, `none_possible`, `rebalance_first_then_recheck`, `scale_up`, with
  `actions` (`action` + `why`).
- `rebalance_safe_now` / `rebalance_blockers`: unhealthy cluster or follower lag above
  `BALANCE_MAX_REPLICA_LAG`.
- `movable_partitions`: partitions with fewer replicas than live brokers (only these can
  move data to another broker).
- `missing_metrics`: metrics with no data (exporter rules, selectors, or node_exporter not
  installed); `unmapped_instances`: Prometheus instances that match no configured broker.

### `partition_load(topic=None, sort_by="bytes_in", top=20)`
The heaviest partitions, for choosing which leaders to move.

| Arg | Type | Meaning |
|---|---|---|
| `topic` | str \| null | only this topic |
| `sort_by` | `"bytes_in"` \| `"bytes_out"` \| `"size"` \| `"messages"` | ordering |
| `top` | int 1–200 | how many partitions to return |

Each row: `topic`, `partition`, `leader`, `replicas`, `messages_in_per_s`,
`est_bytes_in_mb_s`, `est_bytes_out_mb_s`, `size_gb`. Kafka has no per-partition byte
metric, so bytes are **estimated**: the topic's bytes split by the partition's share of the
topic's messages. Also returns `partitions_total`, `estimated_leader_load`
(`{"<broker id>": {partitions, est_bytes_in_mb_s, est_bytes_out_mb_s}}`) and `missing_metrics`.

### `propose_rebalance(kind="leaders")`
Computes a plan from the current load; changes nothing. Rules and algorithm: `REBALANCE.md`.

| Arg | Type | Meaning |
|---|---|---|
| `kind` | `"leaders"` \| `"partitions"` | `leaders`: reorder replicas so a less busy broker becomes the preferred leader (no data copied). `partitions`: move replicas to the emptiest broker (copies data) |

A plan is made only when `broker_load` reports that dimension imbalanced (gap > 20%;
leaders: bytes in/out, or leader counts on an idle cluster; partitions: log size). It
moves until every gap is ≤ `REBALANCE_TARGET_GAP_PCT` (10) or after `REBALANCE_MAX_MOVES`
(10) moves. Leader moves only go to a broker that already has a replica; partition moves
only for partitions without a replica on the target, keeping the target's disk below
`SATURATION_MAX_DISK_USED_PCT`. Internal topics (`^_`) never move.

Returns `plan_id` (null with `reason` when nothing should or can move), `moves`
(leaders: `topic`, `partition`, `from_leader`, `to_leader`, `replicas_before/after`,
`est_bytes_in/out_mb_s`; partitions: `from_broker`, `to_broker`, `size_gb`,
`leader_changes`), `gaps_before` / `gaps_after` (expected, %), `blockers` (unhealthy,
reassignment in progress, cooldown), `apply_allowed`, `expires_in_s` and, for partitions,
`throttle_bytes_per_s`. Plans live in server memory for `REBALANCE_PLAN_TTL_S` (900 s).

### `rebalance_status()`
`in_progress` / `in_progress_count` (from `kafka-reassign-partitions --list`), `last_plan`,
`cooldown_left_s`, `rebalance_allowed`, and for a partitions plan `data_moves`. When those
data moves are complete it runs `--verify`, which removes the replication throttle, and
returns `verify_output` (skipped in read-only mode).

---

## Mutating tools

All are annotated `destructiveHint=True` and share these rules:

- **`dry_run=True` by default.** A dry run shows current and proposed values (or a diff).
  Show it to the user and call again with `dry_run=False` only after approval.
- **Blocked** when `KAFKA_MCP_READ_ONLY=true`.
- Applied changes are logged at INFO as `APPLIED ...` with before/after values.

### `alter_topic_config(topic=None, set_configs=None, delete_configs=None, dry_run=True, topics=None, name_range=None)`
Equivalent to `kafka-configs --entity-type topics --alter`. No restart needed.

| Arg | Type | Description |
|---|---|---|
| `topic` | str \| null | one topic name |
| `set_configs` | dict[str, str] \| null | e.g. `{"retention.ms": "604800000"}` or `{"retention.ms": "7d"}`, `{"cleanup.policy": "compact"}` |
| `delete_configs` | list[str] \| null | remove the override so the key falls back to the broker default |
| `dry_run` | bool | real Kafka `validate_only` request; nothing is applied |
| `topics` | list[str] \| null | several topics |
| `name_range` | str \| null | e.g. `"test-{001..100}"` |

- Durations such as `"12h"`, `"7d"`, `"2w"` in `*.ms` keys are converted to milliseconds.
- One topic: the result is `{topic, before, proposed|after, warnings}` as before. Several
  topics: `{counts, proposed, topics: [{topic, before, after?}], failed, warnings}`. If any
  topic does not exist, nothing is changed.

- `min.insync.replicas` must be an integer ≥ 1. Above the topic's replication factor is
  **rejected**; equal to it returns a **warning**, because one broker restart would then
  block `acks=all` producers.

### `alter_broker_config(set_configs=None, delete_configs=None, broker_id=None, dry_run=True)`
Equivalent to `kafka-configs --entity-type brokers [--entity-name N | --entity-default] --alter`.
No restart needed.

| Arg | Type | Description |
|---|---|---|
| `set_configs` | dict[str, str] \| null | e.g. `{"log.retention.ms": "86400000"}` |
| `delete_configs` | list[str] \| null | remove the dynamic override |
| `broker_id` | int \| null | one broker, e.g. `101`, or omit for the cluster-wide default |
| `dry_run` | bool | real Kafka `validate_only` request (per broker only, see below) |

- With `broker_id` omitted, the change runs `kafka-configs.sh --entity-default --alter` over
  SSH. The CLI has no validate-only mode, so that dry run only shows current and proposed
  values and is **not** validated by the cluster.

- Only dynamically updatable broker configs are accepted (for example `log.retention.ms`,
  `min.insync.replicas`, `num.io.threads`, `log.cleaner.threads`, `message.max.bytes`). The
  cluster rejects the rest.
- `min.insync.replicas` must be an integer ≥ 1 and is checked against the broker count
  (above it: rejected; equal to it: warning).

### `alter_controller_config(set_configs=None, delete_configs=None, controller_id=None, dry_run=True)`
Same as above with `--bootstrap-controller`, run over SSH. No restart needed.

> The CLI has no validate-only mode for controllers, so the dry run only shows the current
> overrides and the proposed change. It is **not** validated by the cluster.

### `set_jvm_option(role, variable, value, hosts=None, dry_run=True)`
Edits a variable in the systemd `EnvironmentFile` (default `/etc/kafka/{broker,controller}.env`),
or, when `*_JVM_ENV_FILE` is a unit file / drop-in, its `Environment="VAR=value"` line in
`[Service]` followed by `systemctl daemon-reload`. A line that sets several variables is refused.
**Takes effect only after `restart_node_service`.**

| Arg | Type | Description |
|---|---|---|
| `role` | `"broker"` \| `"controller"` | which process |
| `variable` | str | must be in `KAFKA_MCP_ALLOWED_JVM_VARIABLES` |
| `value` | str \| null | the full new value (not a fragment), or `null` to remove the variable |
| `hosts` | list[str] \| null | hosts to change (default: all) |
| `dry_run` | bool | returns a unified diff per host without writing |

- Allowed variables by default: `KAFKA_HEAP_OPTS`, `KAFKA_JVM_PERFORMANCE_OPTS`,
  `KAFKA_GC_LOG_OPTS`, `KAFKA_JMX_OPTS`, `KAFKA_OPTS`.
- Values may not contain double quotes (`"`), newlines, `$`, `` ` `` or backslashes.
  Single quotes are **not** rejected.
- `KAFKA_HEAP_OPTS` must contain `-Xmx`. If `-Xms` differs from `-Xmx`, a warning is logged.
- `hosts` defaults to every host running that role.
- The file is backed up as `<file>.bak.<timestamp>` before it is written.

### `set_server_property(role, key, value, hosts=None, dry_run=True)`
Edits a static property in `broker.properties` or `controller.properties`.
**Takes effect only after `restart_node_service`.** Prefer `alter_broker_config` when the
config can be changed dynamically.

| Arg | Type | Description |
|---|---|---|
| `role` | `"broker"` \| `"controller"` | which file |
| `key` | str | e.g. `"num.replica.fetchers"` |
| `value` | str \| null | new value, or `null` to remove the line |
| `hosts` | list[str] \| null | hosts to change (default: all) |
| `dry_run` | bool | returns a unified diff per host without writing |

- Protected keys that are always refused: `process.roles`, `node.id`,
  `controller.quorum.voters`, `controller.quorum.bootstrap.servers`,
  `controller.listener.names`, `listeners`, `advertised.listeners`,
  `listener.security.protocol.map`, `inter.broker.listener.name`, `log.dirs`, `log.dir`,
  `metadata.log.dir`.
- `hosts` defaults to every host running that role.
- The file is backed up before it is written.

### `restart_node_service(host, role, dry_run=True)`
Restarts **one** broker or controller with `systemctl daemon-reload && systemctl restart`, then waits until the
cluster is healthy again.

| Arg | Type | Description |
|---|---|---|
| `host` | str | e.g. `"aki01"` |
| `role` | `"broker"` \| `"controller"` | which process |
| `dry_run` | bool | only runs the pre-checks |

- Also requires `KAFKA_MCP_ALLOW_RESTART=true`. The default is `false`.
- **Pre-checks:** refused if any broker is missing or any partition is under-replicated,
  offline or under min ISR. For a controller, also refused if any quorum voter lags by
  more than 10.
- **Recovery exception** (`"mode": "recovery"`): allowed while unhealthy if the target
  itself is the only process down: the broker is the only id in `missing_brokers`, or the
  controller is the only voter lagging by more than 10 (broker health is then ignored).
  Restarting a process that is already out of the cluster removes no live replica or voter.
  Otherwise `"mode": "rolling"`.
- Result fields: `mode`, `service_state_before` (systemd state before the restart), and
  after a real run `healthy_after_s` and `service_state`.
- **Waits** up to `KAFKA_MCP_RESTART_HEALTH_TIMEOUT_S` (default 600 s):
  - broker: until it re-registers and under-replicated partitions reach 0
  - controller: until it rejoins the quorum with lag ≤ 10
- On timeout it returns an error saying **not** to restart other nodes.

### `create_topics(topics=None, name_range=None, partitions=None, replication_factor=None, configs=None, dry_run=True)`
Equivalent to `kafka-topics --create`, for many topics at once. No restart needed.

| Arg | Type | Description |
|---|---|---|
| `topics` | list[str \| object] \| null | names and/or `{name, partitions?, replication_factor?, configs?}` (fields override the defaults) |
| `name_range` | str \| null | one numeric range, e.g. `"test-{001..100}"` → test-001 … test-100 (padding kept) |
| `partitions` | int \| null | default `KAFKA_MCP_DEFAULT_TOPIC_PARTITIONS` (1) |
| `replication_factor` | int \| null | default `KAFKA_MCP_DEFAULT_REPLICATION_FACTOR` (3) |
| `configs` | dict[str, str] \| null | e.g. `{"retention.ms": "7d"}`; keys must be in `ALLOWED_DYNAMIC_CONFIGS` |
| `dry_run` | bool | real Kafka `validate_only` request for every topic |

- **All-or-nothing validation:** a bad name, a protected name (`_*`, `__*`), partitions
  outside 1–`MAX_PARTITIONS_PER_TOPIC`, a replication factor above the broker count, a
  config that is not allowed, or `min.insync.replicas` above the replication factor →
  nothing is created and every problem is listed.
- Existing topics are skipped and listed in `already_exist` with `matches_request`.
- Result: `counts`, `defaults`, `overrides` (per-topic differences), `validated`/`created`,
  `failed` (per-topic errors from the cluster), `already_exist`, `warnings`.
- At most `KAFKA_MCP_MAX_TOPICS_PER_CALL` (500) topics per call.
- For a file of topics, the agent reads the file and passes the entries in `topics`.

### `delete_topics(topics=None, name_range=None, expected_count=None, dry_run=True)`
Equivalent to `kafka-topics --delete`. **Deletes all data permanently.**

| Arg | Type | Description |
|---|---|---|
| `topics` | list[str] \| null | exact names (no wildcards or prefixes) |
| `name_range` | str \| null | e.g. `"test-{001..100}"` |
| `expected_count` | int \| null | required with `dry_run=False`: the dry run's `expected_count` |
| `dry_run` | bool | only lists `to_delete` (with partitions/RF) and `not_found` |

- Requires `KAFKA_MCP_ALLOW_TOPIC_DELETE=true`.
- If any requested topic is protected (`_*`, `__*`), **nothing** is deleted.
- If `expected_count` differs from the number of topics that exist now, nothing is deleted.

### `increase_partitions(new_total, topics=None, name_range=None, dry_run=True)`
Equivalent to `kafka-topics --alter --partitions`. `new_total` is the new **total** per topic.
Decreasing is refused; topics already at `new_total` are listed as `unchanged`. The result
always warns that keyed messages can map to different partitions afterwards. Protected
topics are refused.

### ACL tools: `grant_access`, `revoke_access`, `create_acls`, `revoke_acls`
Equivalent to `kafka-acls --add/--remove`. Require `KAFKA_MCP_ALLOW_ACL_CHANGES=true` and
an authorizer on the cluster. Only **Topic**, **Group** and **Cluster** resources:

| Resource type | Operations |
|---|---|
| `topic` | Read, Write, Create, Delete, Alter, Describe, DescribeConfigs, AlterConfigs, All |
| `group` | Read, Describe, Delete, All |
| `cluster` (name `kafka-cluster`) | Create, Alter, Describe, ClusterAction, DescribeConfigs, AlterConfigs, IdempotentWrite, All |

**`grant_access(principal, role, topics=None, topic_prefix=None, group=None, group_prefix=None, dry_run=True)`**
creates the ALLOW entries of a role; `revoke_access(..., expected_count=None, dry_run=True)`
removes them.

| Role | Entries |
|---|---|
| `producer` | Topic: Write, Describe |
| `consumer` | Topic: Read, Describe + Group: Read (`group` or `group_prefix` required) |
| `topic_admin` | Topic: Alter, AlterConfigs, Delete, Describe, DescribeConfigs |

`topic_prefix="test-"` creates PREFIXED entries, which also cover topics created later.

**`create_acls(acls, dry_run=True)`** / **`revoke_acls(acls=None, principal=None, expected_count=None, dry_run=True)`**
take raw entries `{principal, resource_type, resource_name, pattern_type, operation, permission, host}`
(`pattern_type` `literal`|`prefixed`, `permission` `allow`|`deny`, `host` `*` or an IP).
`revoke_acls(principal="User:x")` removes all of that user's Topic/Group/Cluster entries.

- Existing entries are skipped (`already_exist`); revokes report `not_found`.
- Refused: `User:*`; DENY on the cluster or on `*`; Cluster Alter/All (lets the user
  manage ACLs); any DENY or revoke for protected users (`KAFKA_MCP_PROTECTED_USERS` plus
  the MCP's own `SASL_USERNAME`); host names (Kafka only supports IPs).
- Kafka has no validate mode for ACLs: the dry run is checked by the server only.
- Revokes (`revoke_access`, `revoke_acls`) need `expected_count` from the dry run.

### SCRAM user tools: `create_scram_user`, `set_scram_password`, `delete_scram_user`
Equivalent to `kafka-configs --entity-type users --alter --add-config/--delete-config SCRAM-SHA-*`.
Require `KAFKA_MCP_ALLOW_USER_CHANGES=true`.

| Tool | Args | Notes |
|---|---|---|
| `create_scram_user` | `username`, `mechanism="SCRAM-SHA-512"`, `iterations=8192`, `dry_run=True` | refused if the user exists |
| `set_scram_password` | `username`, `mechanism="SCRAM-SHA-512"`, `iterations=None` (keep), `dry_run=True` | refused if the user has no such credential; old password stops working |
| `delete_scram_user` | `username`, `mechanism=None` (all), `revoke_acls=False`, `expected_acl_count=None`, `dry_run=True` | `revoke_acls=True` also removes the user's ACLs (needs `ALLOW_ACL_CHANGES`) |

- **Passwords are generated by the server** (32 letters/digits) and written to
  `KAFKA_MCP_SCRAM_SECRETS_DIR/<user>.scram` (mode 600; `./secrets` next to
  `docker-compose.yml`). They are **never** returned to the agent or logged; results only
  name the file. The file is replaced only after Kafka accepted the credential, and
  deleted when all of the user's credentials are deleted.
- Usernames: 1–64 letters, digits, `.`, `_`, `-`. Iterations: 4096–16384.
- Protected users cannot be created, changed or deleted.

### Client quota tools: `alter_client_quota`, `delete_client_quota`
Equivalent to `kafka-configs --entity-type users [--entity-type clients] --alter
--add-config/--delete-config`, run over SSH with `--bootstrap-server` and
`KAFKA_MCP_REMOTE_COMMAND_CONFIG` (librdkafka has no client quota API). Require
`KAFKA_MCP_ALLOW_QUOTA_CHANGES=true`.

| Tool | Args | Notes |
|---|---|---|
| `alter_client_quota` | `set_quotas`, `user=None`, `client_id=None`, `dry_run=True` | other quotas of the entity stay unchanged |
| `delete_client_quota` | `user=None`, `client_id=None`, `quotas=None` (all), `expected_count=None`, `dry_run=True` | `dry_run=False` needs the dry run's `expected_count` |

- Entity: `user`, `client_id` or both; `"<default>"` addresses the default entity of
  that type. User names follow the SCRAM rule (1–64 letters, digits, `.`, `_`, `-`),
  client ids 1–255 letters, digits, `.`, `_`, `-`.
- Keys: `producer_byte_rate`, `consumer_byte_rate` (bytes/s per broker; `"10MiB"` =
  10485760 and `"5MB"` = 5000000 are accepted), `request_percentage` (% of one
  network/I/O thread per broker), `controller_mutation_rate` (partition
  creations/deletions per second). Anything else is refused.
- The CLI has no validate-only mode: the dry run shows `before` and `proposed` and is
  checked by the server only. Values that are already set are reported, not re-applied.
- Refused for protected users (`KAFKA_MCP_PROTECTED_USERS` plus the MCP's own
  `SASL_USERNAME`). A `<default>` user quota warns that it also applies to the MCP's user.
- Removing a quota does not make it unlimited if a less specific entity still sets it;
  check `describe_client_quotas(user=...)` → `effective`.

---

### `apply_rebalance(plan_id, dry_run=True)`
Executes a plan from `propose_rebalance`. Needs `KAFKA_MCP_ALLOW_REBALANCE=true`.

Refused when: the plan id is unknown or expired; any partition's replicas (or, for a
leaders plan, its leader) differ from the plan; the cluster is unhealthy; a reassignment is
in progress; the cooldown (`REBALANCE_COOLDOWN_S`, 1800 s since the last applied plan,
stored in `logs/rebalance-state.json`) is not over.

- Dry run: `moves`, `gaps_before`, `gaps_after_expected` and the `reassignment` JSON.
- **leaders** plan: `kafka-reassign-partitions --execute` with the reordered replicas (same
  brokers), waits until done (≤ 120 s), then a preferred leader election. Returns
  `status: "done"`, `leaders` (`partition`, `leader_before`, `leader_now`, `ok`, `error`) and
  `failed`.
- **partitions** plan: `--execute --throttle <REBALANCE_THROTTLE_BYTES_PER_S>`; returns
  `status: "in progress"` at once. Follow with `rebalance_status`.

## Typical flows

**Change a topic's `min.insync.replicas` (no restart)**
1. `describe_topic(topic)`
2. `alter_topic_config(topic, {"min.insync.replicas": "2"}, dry_run=True)` → show the user
3. after approval: same call with `dry_run=False`
4. `cluster_health()`

**Increase broker heap (rolling restart)**
1. `get_jvm_options("aki01", "broker")`
2. `set_jvm_option("broker", "KAFKA_HEAP_OPTS", "-Xms8g -Xmx8g", dry_run=True)` → show diffs
3. after approval: same call with `dry_run=False`
4. for `aki01`, `aki02`, `aki03` **one at a time**: `restart_node_service(host, "broker", dry_run=False)`.
   Stop if any restart fails.
5. `get_jvm_options(...)` to confirm the running command line now matches.

**Create topics from a range and give an application access**
1. `create_topics(name_range="test-{001..100}", configs={"retention.ms": "7d"})` → show counts
2. after approval: same call with `dry_run=False`
3. `create_scram_user("test-app")` → approve → `dry_run=False` (password in `./secrets/test-app.scram`)
4. `grant_access("User:test-app", "producer", topic_prefix="test-")` → approve → `dry_run=False`

**Throttle an application**
1. `describe_client_quotas(user="test-app")` → current quotas and `effective` values
2. `alter_client_quota({"producer_byte_rate": "10MiB", "consumer_byte_rate": "20MiB"}, user="test-app")` → show `before`/`proposed`
3. after approval: same call with `dry_run=False`
4. to lift it: `delete_client_quota(user="test-app")` → approve → `dry_run=False, expected_count=<from the dry run>`

**Check whether the brokers are balanced**
1. `broker_load()` → `verdict`, the per-broker table and the gaps
2. if `rebalance_leaders`: `partition_load(sort_by="bytes_in")` → which partitions the
   `highest` broker leads; `propose_rebalance` picks the moves (see "Rebalance leaders").
3. if `scale_up`: report the saturated brokers and their reasons

**Rebalance leaders**
1. `broker_load()` → `verdict` contains `rebalance_leaders`
2. `propose_rebalance()` → show moves and `gaps_before` → `gaps_after`
3. `apply_rebalance(plan_id)` (dry run) → after approval `apply_rebalance(plan_id, dry_run=False)` → `leaders` before → now
4. `broker_load()` again after 5 minutes

**Delete a range of topics**
1. `delete_topics(name_range="test-{001..100}")` → show `to_delete` and `expected_count`
2. after approval: `delete_topics(name_range="test-{001..100}", dry_run=False, expected_count=100)`

## Switches that control the tools

| Env var | Default | Effect |
|---|---|---|
| `KAFKA_MCP_READ_ONLY` | `false` | `true` blocks all 19 mutating tools |
| `KAFKA_MCP_ALLOW_RESTART` | `false` | must be `true` for `restart_node_service` |
| `KAFKA_MCP_ALLOWED_DYNAMIC_CONFIGS` | `[]` (all allowed) | allow-list for the three `alter_*_config` tools and `create_topics` configs |
| `KAFKA_MCP_ALLOWED_JVM_VARIABLES` | 5 variables, listed above | what `set_jvm_option` may change |
| `KAFKA_MCP_PROTECTED_PROPERTIES` | 12 keys, listed above | what `set_server_property` refuses |
| `KAFKA_MCP_RESTART_HEALTH_TIMEOUT_S` | `600` | how long a restart waits for health |
| `KAFKA_MCP_DEFAULT_TOPIC_PARTITIONS` / `_DEFAULT_REPLICATION_FACTOR` | `1` / `3` | `create_topics` defaults |
| `KAFKA_MCP_MAX_TOPICS_PER_CALL` | `500` | topics per create/delete/alter call; ACL entries per call |
| `KAFKA_MCP_MAX_PARTITIONS_PER_TOPIC` | `1000` | upper limit for partitions |
| `KAFKA_MCP_ALLOW_TOPIC_DELETE` | `false` | must be `true` for `delete_topics` |
| `KAFKA_MCP_PROTECTED_TOPIC_PATTERNS` | `["^__","^_"]` | topics that can never be created, deleted or repartitioned |
| `KAFKA_MCP_ALLOW_ACL_CHANGES` | `false` | must be `true` for the 4 ACL tools that change something |
| `KAFKA_MCP_ALLOW_USER_CHANGES` | `false` | must be `true` for the 3 SCRAM user tools that change something |
| `KAFKA_MCP_PROTECTED_USERS` | `[]` | users whose ACLs/credentials are never changed (the MCP's `SASL_USERNAME` always is) |
| `KAFKA_MCP_SCRAM_SECRETS_DIR` | `secrets` | where generated SCRAM passwords are written |
| `KAFKA_MCP_ALLOW_QUOTA_CHANGES` | `false` | must be `true` for `alter_client_quota` and `delete_client_quota` |
| `KAFKA_MCP_PROMETHEUS_URL` | – | must be set for `broker_load` and `partition_load` |
| `KAFKA_MCP_BALANCE_*`, `_SATURATION_*`, `_PARTITION_SOFT_LIMIT` | see `REBALANCE.md` | balance / scale-up rules |
| `KAFKA_MCP_ALLOW_REBALANCE` | `false` | must be `true` for `apply_rebalance` |
| `KAFKA_MCP_REBALANCE_*` | see `REBALANCE.md` | target gap, moves per plan, cooldown, plan lifetime, throttle |

Hermes can also hide tools on its side with `tools.exclude` in `~/.hermes/config.yaml`
(see `README.md`).
