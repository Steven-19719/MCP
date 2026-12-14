# CLAUDE.md

FastMCP (Python) server that lets an agent (Hermes Agent) administer an Apache Kafka
KRaft cluster with separate broker and controller processes. They run either on combined
hosts (production: `aki01/aki02/aki03.stnl.com`, each with a broker **and** a controller)
or on dedicated broker and controller hosts. User-facing docs are in `README.md`; this file covers what you need
to change the code safely.

## Docs

- `README.md` and `hermesCronJob/README.md` follow the `readme-construct` skill
  (`/workspace/.claude/skills/readme-construct`): fixed section order, copy-paste commands,
  config tables, minimal prose. Linux (Red Hat family, `dnf`) commands only; no macOS/Windows.
  Keep the short "Workflow" section at the top of each (agent → MCP → cluster data flow).
- The README is a runbook: tool details live in `TOOLS.md`, rebalance rules in
  `REBALANCE.md`, job behaviour in `hermesCronJob/README.md`. Don't add tool tables or
  guard descriptions back to `README.md`.
- The image tag (`kafka-mcp:0.1.10`) appears in `docker-compose.yml` and in the
  README's Deploy and Stop and Remove commands. Bump it everywhere together.

## Commands

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python -m kafka_mcp                              # stdio server
KAFKA_MCP_TRANSPORT=http .venv/bin/python -m kafka_mcp     # http://127.0.0.1:8000/mcp

# Smoke test without a cluster: list tools in-memory (an unreachable cluster is fine)
KAFKA_MCP_ENV_FILE=/nonexistent .venv/bin/python -c "
import asyncio; from fastmcp import Client; from kafka_mcp.server import mcp
async def m():
    async with Client(mcp) as c: print([t.name for t in await c.list_tools()])
asyncio.run(m())"

docker build --platform linux/amd64 -t kafka-mcp:0.1.10 .
docker save kafka-mcp:0.1.10 | gzip > kafka-mcp_0.1.10_amd64.tar.gz
```

There is no test suite yet. The dev environment has no Kafka cluster and no Docker, so
verify with the in-memory `fastmcp.Client` as above, and call tools with
`raise_on_error=False` to check guard messages. Pure helpers (`RemoteKafka.render_*`,
`parse_*`, `unified_diff`, `redact`, `_check_min_isr`, everything in `specs.py`) can be
tested directly. For topic/ACL/SCRAM tools, replace `server.admin` with an in-memory fake
that implements the `KafkaAdmin` methods they call. For `broker_load`/`partition_load`,
replace `server.prometheus.query` with a function returning
`[{"labels": {"instance": "aki01.stnl.com:7071"}, "value": 1.0}]` per PromQL.

## Architecture

- `settings.py`: a single `KafkaMCPSettings` (pydantic-settings, prefix `KAFKA_MCP_`,
  loaded from `.env` or env vars, cached by `get_settings()`). Every new knob goes here
  **and** in `.env.example`; add it to the README Configuration table only if users
  normally change it (the table ends with "Other parameters: see `.env.example`"). A new
  `KAFKA_MCP_ALLOW_*` switch a cron job needs also goes in the server table of
  `hermesCronJob/README.md`.
- `kafka_admin.py`: everything over the **broker** listener via confluent-kafka
  `AdminClient` (topic/broker configs, metadata, health, creating/deleting topics,
  partitions, ACLs, SCRAM credentials). Batch calls return `{item: None | error text}`.
- `specs.py`: pure helpers for those tools: name ranges (`test-{001..100}`), topic name
  rules, protected-topic patterns, `*.ms` durations, the supported ACL model (Topic,
  Group and Cluster only; the Python client has no DelegationToken/User types), role
  templates, ACL guards, SCRAM user/mechanism checks and password generation, and client
  quota entities/values plus Kafka's quota precedence (`effective_quotas`).
- `remote.py`: everything over **SSH** (paramiko). This covers controller configs and
  the quorum through `kafka-configs.sh` / `kafka-metadata-quorum.sh --bootstrap-controller`,
  because librdkafka cannot reach KRaft controllers. It also covers the cluster-wide
  broker default (`kafka-configs.sh --bootstrap-server ... --entity-default`), because
  librdkafka rejects a BROKER `ConfigResource` with an empty name, and client quotas
  (`--entity-type users/clients`), because librdkafka has no quota API, plus JVM env files,
  `*.properties`, and systemctl. CLI calls pass `--command-config` per target:
  `remote_controller_command_config` for `--bootstrap-controller`,
  `remote_command_config` for `--bootstrap-server` (controller and broker listeners
  can use different security, e.g. PLAINTEXT controllers with SASL_SSL brokers).
- `prometheus.py` + `balance.py`: read-only broker load from the Prometheus HTTP API
  (stdlib `urllib`, instant queries only). `balance.py` holds the PromQL (metric names follow
  the JMX exporter rules deployed on the brokers, `reference/kafka-broker.yml`, rendered from
  the cp-ansible template `reference/kafka.yml.j2`: lower-cased
  `kafka_<domain>_<type>_<name>`, meters only as cumulative `Count`, so use `rate()`; the
  handler-idle OneMinuteRate gauge is `..._ratio` there, `_total` in the template, and
  `broker_queries` tries both before `rate(Count)/1e9`). Changing a rule there renames
  metrics: update `broker_queries`/`partition_queries` in the same change. It also holds
  the pure rules (`assess`, `estimate_partitions`). Leaders/replicas per broker come from
  metadata, not Prometheus. Every threshold is a `balance_*`/`saturation_*` setting, and
  `REBALANCE.md` documents the rules: change both together. `plan_leader_moves` /
  `plan_partition_moves` are pure greedy planners; `propose_rebalance` keeps plans in
  server memory (`_plans`, TTL) and `apply_rebalance` only executes a stored `plan_id`
  after re-checking that every partition still has the planned-from replicas/leader.
  Execution: `kafka-reassign-partitions.sh` over SSH (JSON passed via a remote `mktemp`
  file; librdkafka has no reassignment API) + `AdminClient.elect_leaders(PREFERRED)`.
  Cooldown and in-flight data moves persist in `logs/rebalance-state.json`.
- `server.py`: FastMCP tools, guards, and the entry point `main()`. Module-level objects
  (`settings`, `admin`, `remote`, `mcp`) are created at import time.

## Rules for tools

- Decorator order is `@mcp.tool(annotations=READ_ONLY|MUTATING)` above `@tool_errors`.
  `tool_errors` logs the call, maps exceptions to `ToolError`, and assigns log levels:
  ValueError/KeyError → WARN, KafkaException/RemoteError → ERROR, anything else → FATAL.
- Tools are plain sync functions. FastMCP 4 runs them in a worker thread
  (`run_in_thread=True`), so blocking Kafka/SSH calls are fine. Don't make them async
  just to wrap blocking code.
- Every mutating tool must:
  1. call `_ensure_writable()` first
  2. default to `dry_run=True` and return current → proposed values (or a diff) on a dry run
  3. validate keys and values (`_CONFIG_KEY_RE`, `_ENV_VAR_RE`, allow/protect lists in settings)
  4. log the applied change at INFO as `APPLIED ...` with before/after
- Restarts must stay one node at a time, gated by `allow_restart`, refused while the
  cluster is unhealthy, and the tool returns only after health recovers. The only
  exception is `mode: "recovery"`: the target is the sole missing broker / sole lagging
  controller voter. The Hermes skill (Recipe D) and the cron prompt's `Recover?` line rely
  on that mode and on the `recover <host> <role>` reply wording.
- The docstring is the tool description the agent sees. Keep `Args:` accurate, with
  concrete examples.
- Agent-facing docs depend on tool names, arguments and result fields:
  `hermes-skill/kafka-admin/SKILL.md`, `hermes-skill/kafka-rebalance/SKILL.md`, `TOOLS.md`,
  `REBALANCE.md` and the cron prompts `hermesCronJob/kafka-health-watch.prompt.md` and
  `kafka-auto-rebalance.prompt.md`. The auto-rebalance prompt relies on `cluster_health.healthy`,
  `rebalance_status` (`in_progress_count`, `cooldown_left_s`, `data_moves`), `broker_load`
  (`verdict` values, `rebalance_safe_now`) and `propose_rebalance` (`plan_id`, `blockers`).
  The health-watch prompt runs unattended and
  relies on `cluster_overview`/`cluster_health` fields (`missing_brokers`,
  under-replicated/offline/under-min-ISR partitions), `describe_metadata_quorum` voter
  lag, and `describe_broker_configs`/`alter_broker_config` without `broker_id`. If you
  rename or change any of these, update those files in the same change. When you add a
  mutating tool, also add it to the health-watch prompt's list of forbidden tools (the
  auto-rebalance prompt uses an allow-list).
- After a deploy that adds or renames tools, Hermes needs `/reload-mcp` and a new session;
  it also adds its own helper tools, so its tool count is higher than the server's.
- The `producer`/`consumer` roles intentionally grant only Write/Read + Describe (what
  clients need). Tools like `kafka-topics --describe` also need DescribeConfigs and fail
  with `TopicAuthorizationException` for those users; that is expected, not a bug.

## Invariants (do not break)

- **Never write to stdout.** It carries the MCP stdio protocol. Logging goes to the
  rotating file and stderr only (`logging_config.py`), and `mcp.run(..., show_banner=False)`
  for stdio. Don't use `print()` in the package.
- **Shell safety:** every interpolated value in a remote command goes through
  `shlex.quote`. Privileged commands go through `RemoteKafka.run(..., sudo=True)`, which
  uses `sudo -n`.
- **JVM options** (`*_jvm_env_file`) are either an EnvironmentFile (`VAR="value"` lines) or,
  if the path is a `*.service` unit / `*.service.d/*.conf` drop-in, `Environment="VAR=value"`
  lines in `[Service]` (`%` escaped as `%%`); writing a unit is followed by
  `systemctl daemon-reload`. `parse_jvm_env` / `render_jvm_env_update` pick the format.
- **File writes** only via `RemoteKafka.write_file_with_backup`: it uploads to a temp
  file, creates the `.bak.<timestamp>` backup, then `cp`, which keeps the owner and mode.
- **Secrets:** wrap anything logged that may contain config values in
  `logging_config.redact()`. Diffs and properties returned to the agent are masked too
  (`SENSITIVE_KEY_RE`). `settings.redacted_summary()` for settings.
- **SCRAM passwords** are generated by the server and only ever written to
  `scram_secrets_path/<user>.scram` (mode 600, temp file + `os.replace` after Kafka
  accepted it). Never return them in a tool result, never accept one as a tool argument,
  and never log the `UserScramCredentialUpsertion` objects.
- **Rebalance guards** (in `apply_rebalance`, so they bind the cron job too): `allow_rebalance`,
  healthy cluster, no reassignment in progress, follower lag ≤ `balance_max_replica_lag`,
  `rebalance_cooldown_s` since the last applied plan, plan not expired or stale, internal
  topics never moved, data moves always throttled. Keep them server-side; the prompts only
  add restrictions on top.
- **Guards for the topic/ACL/user/quota tools:** separate switches (`allow_topic_delete`,
  `allow_acl_changes`, `allow_user_changes`, `allow_quota_changes`); protected topics (`protected_topic_patterns`)
  and protected users (`protected_user_names`, always including `sasl_username`) are
  refused before anything is sent; a request with one bad item changes nothing; deletes
  and revokes must repeat the dry run's `expected_count`.
- **Log levels** are DEBUG/INFO/WARN/ERROR/FATAL. `WARNING`/`CRITICAL` are renamed via
  `addLevelName`; use `log.warning()` / `log.fatal()`. Package loggers are
  `logging.getLogger(__name__)` under `kafka_mcp`.
- **Rolling logs:** 10 files × 10 MB = `log_backup_count=9` plus the active file.

## Environment specifics

- KRaft with separated roles: broker ids 1/2/3 and controller ids 101/102/103 by
  default. They are configurable, so never hard-code them.
- Topology: `KAFKA_MCP_NODES` (combined hosts) or `KAFKA_MCP_BROKERS` +
  `KAFKA_MCP_CONTROLLERS` (dedicated hosts). Code must use `settings.broker_nodes` /
  `controller_nodes` / `nodes_for(role)` and `settings.process(host, role)`, never
  `settings.nodes` directly, and must not assume a host runs both roles.
  `cluster_overview.configured_nodes` is `settings.host_summary()`: one entry per host
  with `broker_id` and/or `controller_id`, which the skill and cron prompt use to map
  ids to hosts. The production `.env` uses
  brokers 101/102/103 and controllers 9991/9992/9993 (as in the Hermes skill).
- Controller dynamic configs use `--entity-type brokers --entity-name <controller id>`
  with `--bootstrap-controller`. That is correct Kafka CLI usage, not a bug.
- `kafka-metadata-quorum --replication` columns differ between Kafka versions
  (`DirectoryId` appeared in 3.8), so parse by header name, never by position.
- Docker: runs as uid 10001, uses the HTTP transport, mounts `./ssh` read-only, `./logs`,
  `./secrets` (writable, generated SCRAM passwords) and the CA file
  `/var/ssl/private/ca.pem` → `/app/certs/ca.pem` read-only. Every mounted file/dir must
  be readable (logs/secrets: writable) by uid 10001; Docker creates missing bind-mount
  sources as root. Port 8000 is published on all interfaces because Hermes runs on
  another host. `docker-compose.yml` must have **no `build:` section** (deployment uses a
  loaded `.tar.gz` image) and uses the bridge network named exactly `kafka`.
- Production: the server runs on `metrics.stnl.com` (Hermes server name `kafka_admin`);
  brokers are SASL_SSL + SCRAM-SHA-512 (CA at `/app/certs/ca.pem` in the container),
  controllers are PLAINTEXT, so `KAFKA_MCP_REMOTE_CONTROLLER_COMMAND_CONFIG` is empty and
  the controllers need `User:ANONYMOUS` in `super.users` once the authorizer is enabled.
- SSH auth in production is **password**, not a key. If `KAFKA_MCP_SSH_KEY_PATH` points to
  a missing file, paramiko fails before trying the password. The Dockerfile `ENV` sets
  that path, so `docker-compose.yml` must not set it, letting the empty value in `.env`
  win. `./ssh/known_hosts` must still list every Kafka host (production: aki01–03), because strict host key checking
  rejects unknown hosts even with password auth. It is re-read whenever a connection is
  opened; connections are pooled and reopened after `ssh_pool_idle_s` of idle time.
- SSH tools fail over between nodes only on connection errors; a host that just failed
  to connect is tried last for 30 s. `RemoteKafka` keeps one pooled connection per host
  (each command gets its own channel; a refused session, e.g. sshd `MaxSessions`, uses a
  one-off connection, so never close the pooled one while it is alive). Independent
  `kafka-*.sh` calls go through `_cli_many`, which runs up to 4 JVMs at once;
  sequential steps (describe → alter → describe) must stay in order. Every CLI call gets
  `remote_cli_jvm_opts` as `KAFKA_JVM_PERFORMANCE_OPTS`. Test SSH tools without a cluster
  by stubbing `RemoteKafka.run` to return captured CLI output and recording the commands
  it receives (`write_file_with_backup` uses SFTP and needs its own stub).
- Prometheus (production `http://metrics.stnl.com:9090`, no auth) scrapes the broker JMX
  javaagent on `:7071` (rules: `/opt/prometheus/kafka-broker.yml` = `reference/kafka-broker.yml`),
  the controllers' on `:7072` and node_exporter on `:9100`; `instance` labels are
  `<fqdn>:<port>`. The controllers are excluded by `prometheus_broker_selector`
  (`instance=~".+:7071"`), because they export the same RequestChannel/SocketServer
  metrics. The log dirs (`/data/kafka/broker`) are on the root filesystem, so
  `prometheus_log_dir_mountpoint` is `/`. `cluster_health` reports `partitions_per_broker` against `partition_soft_limit`
  (not part of `healthy`); the cron prompt's PARTITION LIMIT state relies on
  `brokers_over_partition_soft_limit`.
- FastMCP is pinned to `>=4,<5`. Its API differs from older docs/examples, so check
  the signatures in the installed package before using new features.
- Git: the repo's Claude settings deny commit/push and other git write commands. Leave
  committing to the user.
