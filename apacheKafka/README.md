# Apache Kafka MCP server

A [FastMCP](https://gofastmcp.com) server that lets an agent such as
[Hermes Agent](https://hermes-agent.nousresearch.com/docs/) inspect and administer the
KRaft cluster whose **broker** and **controller** processes are separate. They can run
on the same hosts (e.g. `ak01/ak02/ak03.stnl.com`, each with one of both) or on dedicated
broker and controller hosts (see `NODES` vs `BROKERS` + `CONTROLLERS` below).

The agent can:

- read cluster, topic, broker and controller state and health
- change dynamic configs (`min.insync.replicas`, `retention.ms`, ...) the way `kafka-configs` does
- change JVM options (`KAFKA_HEAP_OPTS`, ...) and static `*.properties`
- restart one node at a time and wait for the cluster to be healthy again
- create, delete and repartition topics in bulk (`test-{001..100}`, or a list from a file)
- grant and revoke access with ACLs (Topic, Group and Cluster resources)
- create SCRAM users, rotate their passwords and delete them; generated passwords are
  written to a file on the MCP host and never shown to the agent
- throttle users and client ids with client quotas (`producer_byte_rate`,
  `consumer_byte_rate`, `request_percentage`, `controller_mutation_rate`)
- report broker load from Prometheus (bytes in/out, leaders, disk, follower lag, request
  queue, idle %) and whether the cluster is balanced or should scale up, and rebalance it
  by moving partition leaders (no data copied) or replicas (throttled copy); the rules are
  in [`REBALANCE.md`](REBALANCE.md). A Hermes cron job applies leader plans automatically

## How it reaches the cluster

| Path | What it reaches | Used for |
|---|---|---|
| AdminClient → brokers `:9092` | Kafka protocol | topic/broker dynamic configs, health, topics, ACLs, SCRAM users |
| SSH → any node → `kafka-*.sh --bootstrap-controller :9093` | controllers | controller configs, metadata quorum |
| SSH → any node → `kafka-configs.sh --bootstrap-server :9092` | brokers | cluster-wide default broker configs (`--entity-default`), client quotas (`--entity-type users/clients`) |
| SSH → each node | files + systemd | JVM options, `*.properties`, restarts |
| HTTP → Prometheus `:9090` | JMX exporter (`:7071`) and node_exporter (`:9100`) metrics | broker load, balance and saturation (`broker_load`, `partition_load`, `propose_rebalance`) |
| SSH → broker node → `kafka-reassign-partitions.sh` + AdminClient preferred election | brokers | executing rebalance plans (`apply_rebalance`, `rebalance_status`) |

librdkafka cannot talk to KRaft controllers, so all controller-side operations go
through the Kafka CLI over SSH. It also rejects the empty broker name that addresses the
cluster-wide default (`Invalid ConfigResource`), so that level goes through the CLI too.

## Layout

```
apacheKafka/
├── .env.example            # every setting with its default; copy to .env
├── requirements.txt
├── Dockerfile              # python:3.12-slim, non-root uid 10001, HTTP transport
├── docker-compose.yml      # pre-built image, "kafka" bridge network (no build section)
├── README.md
├── CLAUDE.md               # notes for Claude Code working on this project
├── TOOLS.md                # reference for all 35 MCP tools
├── REBALANCE.md            # balance / saturation / rebalance rules (all thresholds in .env)
├── hermes-skill/
│   ├── kafka-admin/SKILL.md      # Hermes skill: rules + recipes for using the tools
│   └── kafka-rebalance/SKILL.md  # Hermes skill: broker load and rebalancing
├── hermesCronJob/          # Hermes cron jobs kafka-health-watch, kafka-auto-rebalance (see its README.md)
├── reference/
│   ├── kafka.yml.j2        # JMX exporter rules template (cp-ansible 8.3.0)
│   └── kafka-broker.yml    # rendered rules: install as /opt/prometheus/kafka-broker.yml on every broker
└── kafka_mcp/
    ├── __main__.py         # python -m kafka_mcp
    ├── settings.py         # pydantic-settings: .env / env vars -> typed config
    ├── logging_config.py   # DEBUG/INFO/WARN/ERROR/FATAL, rolling 10 x 10 MB, redact()
    ├── kafka_admin.py      # AdminClient wrapper (configs, metadata, health)
    ├── remote.py           # SSH: Kafka CLI, env/properties editing, systemctl
    ├── prometheus.py       # Prometheus HTTP API client (read-only)
    ├── balance.py          # load metrics, balance rules, rebalance planner
    └── server.py           # FastMCP tools + guards
```

## Prerequisites on the Kafka hosts

- The SSH user (default `kafka`) can log in with a key or a password (`SSH_PASSWORD`, with
  `SSH_KEY_PATH` empty).
- Passwordless `sudo -n` for that user. Privileged commands run as
  `sudo -n sh -c '...'`, so the sudoers rule must allow `sh` (a per-command rule such as
  `systemctl restart kafka` does not match). Set `KAFKA_MCP_USE_SUDO=false` if the user
  owns the files and may restart the services itself.
- For the ACL tools: an authorizer on every broker and controller
  (`authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer`), and
  the MCP's SASL user in `super.users` (it needs Cluster Alter/Create/Describe). Add it to
  `super.users` **before** enabling the authorizer. `super.users` must also contain the
  principals the nodes use to talk to each other, otherwise the quorum breaks:
  - **PLAINTEXT controller listener:** controllers and brokers reach the controllers as
    `User:ANONYMOUS`. Set `super.users=User:kafka;User:ANONYMOUS` in `controller.properties`
    on every controller, and firewall the controller port (9093) so only cluster nodes can
    reach it. Without it the logs show
    `RaftManager ... UNKNOWN_SERVER_ERROR in FETCH response`. The long-term fix is an
    SSL/mTLS or SASL_SSL controller listener with that principal in `super.users`.
  - **Brokers:** `super.users` must contain the inter-broker principal (e.g. `User:kafka`
    with a SASL_SSL inter-broker listener). Never add `User:ANONYMOUS` on a broker that has
    a PLAINTEXT listener open to clients: every client would become a super user.
  - Change one node at a time and check `kafka-metadata-quorum.sh describe --status`
    between restarts.
- The JVM options of each process live in the systemd `EnvironmentFile=` of its unit, for
  example `/etc/kafka/broker.env` containing:
  ```
  KAFKA_HEAP_OPTS="-Xms6g -Xmx6g"
  KAFKA_JVM_PERFORMANCE_OPTS="-server -XX:+UseG1GC -XX:MaxGCPauseMillis=20"
  ```
  or in the unit file itself as `Environment="KAFKA_HEAP_OPTS=-Xms6g -Xmx6g"` lines in
  `[Service]`: point `*_JVM_ENV_FILE` at the unit (`*.service`) or a drop-in
  (`*.service.d/*.conf`) and the tools edit those lines and run `systemctl daemon-reload`.
  Each variable must have its own `Environment=` line.
- The Kafka CLI is installed under `KAFKA_MCP_KAFKA_HOME/bin` (default `/opt/kafka`).
- The MCP host has the cluster in `known_hosts`, because strict host key checking is on.
- For `broker_load`, `partition_load` and the rebalance tools, Prometheus scrapes:
  - every broker's JMX exporter javaagent on `:7071`
    (`KAFKA_OPTS=-javaagent:.../jmx_prometheus_javaagent-1.7.0.jar=7071:/opt/prometheus/kafka-broker.yml`)
    with the rules from [`reference/kafka-broker.yml`](reference/kafka-broker.yml). Other
    rules produce other metric names, and the MCP then reports `insufficient_data`. Check on a
    broker: `curl -s localhost:7071/metrics | grep -c '^kafka_server_brokertopicmetrics_bytesinpersec'`
    must be above 0. The controllers' exporter (`:7072`) may use the same file; the MCP does
    not read it.
  - node_exporter on `:9100` for free disk (optional; without it `disk_*` is missing).

## Configuration

All settings use the `KAFKA_MCP_` prefix and are read from environment variables first,
then from `.env`. Point to another file with `KAFKA_MCP_ENV_FILE`. `.env.example` lists
every setting. The ones you will most likely change:

| Variable | Default | Purpose |
|---|---|---|
| `NODES` | ak01–03, brokers 1/2/3, controllers 101/102/103 | combined hosts: JSON list of `{host, broker_id, controller_id}`; ids must match each `node.id` |
| `BROKERS` + `CONTROLLERS` | – | dedicated hosts instead of `NODES`: two JSON lists of `{host, id}` (set both, not `NODES`) |
| `BROKER_PORT` / `CONTROLLER_PORT` | `9092` / `9093` | listener ports |
| `SECURITY_PROTOCOL`, `SASL_*`, `SSL_*` | `PLAINTEXT` | AdminClient security |
| `REMOTE_COMMAND_CONFIG` | – | client properties file on the hosts for `--command-config` on **broker** CLI calls (`--bootstrap-server`); empty = PLAINTEXT |
| `REMOTE_CONTROLLER_COMMAND_CONFIG` | – | same for **controller** CLI calls (`--bootstrap-controller`: quorum, controller configs); empty = PLAINTEXT |
| `SSH_USER`, `SSH_KEY_PATH` | `kafka`, `~/.ssh/id_rsa` | SSH access |
| `SSH_POOL_IDLE_S` | `300` | SSH connections are reused; one idle longer than this is reopened |
| `REMOTE_CLI_JVM_OPTS` | `-XX:+UseSerialGC -XX:TieredStopAtLevel=1 ...` | JVM flags for the `kafka-*.sh` calls only (faster startup); empty = Kafka's defaults |
| `KAFKA_HOME` | `/opt/kafka` | Kafka install dir on the hosts |
| `BROKER_PROPERTIES_PATH` / `CONTROLLER_PROPERTIES_PATH` | `/opt/kafka/config/{broker,controller}.properties` | static config files |
| `BROKER_JVM_ENV_FILE` / `CONTROLLER_JVM_ENV_FILE` | `/etc/kafka/{broker,controller}.env` | JVM options: an EnvironmentFile, or a unit file / drop-in with `Environment=` lines |
| `BROKER_SERVICE` / `CONTROLLER_SERVICE` | `kafka-broker` / `kafka-controller` | systemd units |
| `READ_ONLY` | `false` | block every mutating tool |
| `ALLOW_RESTART` | `false` | enable `restart_node_service` |
| `ALLOWED_DYNAMIC_CONFIGS` | `[]` (all) | allow-list for dynamic configs, also for `create_topics` configs |
| `DEFAULT_TOPIC_PARTITIONS` / `DEFAULT_REPLICATION_FACTOR` | `1` / `3` | defaults for `create_topics` |
| `MAX_TOPICS_PER_CALL` / `MAX_PARTITIONS_PER_TOPIC` | `500` / `1000` | per-call limits (topics, ACL entries) |
| `ALLOW_TOPIC_DELETE` | `false` | enable `delete_topics` |
| `PROTECTED_TOPIC_PATTERNS` | `["^__","^_"]` | topic regexes that can never be created, deleted or repartitioned |
| `ALLOW_ACL_CHANGES` / `ALLOW_USER_CHANGES` | `false` / `false` | enable the ACL / SCRAM user tools that change something |
| `PROTECTED_USERS` | `[]` (+ `SASL_USERNAME`) | users whose ACLs and credentials can never be changed |
| `SCRAM_SECRETS_DIR` | `secrets` (`/app/secrets` in Docker) | where generated SCRAM passwords are written |
| `ALLOW_QUOTA_CHANGES` | `false` | enable `alter_client_quota` / `delete_client_quota` |
| `PROMETHEUS_URL` | – | e.g. `http://metrics.stnl.com:9090`; empty disables `broker_load` / `partition_load` |
| `PROMETHEUS_BROKER_SELECTOR` / `PROMETHEUS_NODE_SELECTOR` | `instance=~".+:7071"` / `instance=~".+:9100"` | PromQL label matchers for the broker JMX exporter and node_exporter |
| `PROMETHEUS_LOG_DIR_MOUNTPOINT` | `/` | node_exporter mountpoint of the log.dirs filesystem |
| `BALANCE_*`, `SATURATION_*`, `PARTITION_SOFT_LIMIT` | 20% gap, idle 0.3, ... | balance and scale-up rules, see [`REBALANCE.md`](REBALANCE.md) |
| `ALLOW_REBALANCE` | `false` | enable `apply_rebalance` |
| `REBALANCE_*` | target gap 10%, 10 moves, 30 min cooldown, 50 MB/s throttle | how plans are built and applied, see [`REBALANCE.md`](REBALANCE.md) |
| `LOG_LEVEL` | `INFO` | `DEBUG` \| `INFO` \| `WARN` \| `ERROR` \| `FATAL` |
| `TRANSPORT` | `stdio` | `stdio` or `http` |

## Run locally

```bash
cd apacheKafka
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
cp .env.example .env              # adjust node ids, SSH, paths, security
.venv/bin/python -m kafka_mcp     # stdio (default)
KAFKA_MCP_TRANSPORT=http .venv/bin/python -m kafka_mcp   # http://127.0.0.1:8000/mcp
```

Hermes Agent (`~/.hermes/config.yaml`), with Hermes starting the server over stdio:

```yaml
mcp_servers:
  kafka:
    command: "/path/to/apacheKafka/.venv/bin/python"
    args: ["-m", "kafka_mcp"]
    env:
      KAFKA_MCP_ENV_FILE: "/path/to/apacheKafka/.env"
    # Optional: hide tools from the agent
    # tools:
    #   exclude: [restart_node_service, set_server_property]
```

Check the connection with `hermes mcp test kafka`. After editing the config, run `/reload-mcp` in chat.

After deploying a server version with new or renamed tools, run `/reload-mcp` and then
start a new session (`/new`); an existing session keeps its old tool catalog and may try to
reach new tools through `tool_search`/`tool_call`. Hermes adds a few helper tools of its own
per MCP server (resources/prompts), so it may report more tools than the server's 27. Also
check that no `tools: include:` list in `~/.hermes/config.yaml` hides the new tools.

To see which tools the running server itself exposes (no Kafka connection needed):

```bash
docker exec kafka-mcp python -c "
import asyncio; from fastmcp import Client
async def m():
    async with Client('http://127.0.0.1:8000/mcp') as c:
        print(sorted(t.name for t in await c.list_tools()))
asyncio.run(m())"
```

Skills are loaded on demand: the system prompt only lists each skill's name and
description, and the agent loads `kafka-admin` with `skill_view` in every new session. If a
(small, local) model keeps searching the filesystem for `SKILL.md` or reading tool results
with code, put a few routing rules in `~/.hermes/SOUL.md` (always injected) and disable the
terminal/code toolsets for this agent.

### Scheduled health watch

`hermesCronJob/` holds a Hermes cron job, `kafka-health-watch`, that checks the cluster
every 5 minutes with the `kafka-admin` skill. When a broker is missing, it sets the
cluster-wide default `min.insync.replicas` to `1`. Once the cluster is healthy again, it
restores `2`. Alerts go to Discord. Setup and caveats are in `hermesCronJob/README.md`.

### Scheduled rebalance

`kafka-auto-rebalance` (same folder) runs every 15 minutes with the `kafka-rebalance`
skill. When the traffic gap between brokers is above 20%, it applies a **leaders** plan
(no data copied) without asking; data moves and scale-up advice are only posted to
Discord; when nothing changed and nothing needs a person, it stays `[SILENT]`. It needs
`KAFKA_MCP_ALLOW_REBALANCE=true`; the server enforces health, cooldown
and plan checks for every caller.

## Docker

The image runs the **HTTP** transport (`http://<host>:8000/mcp`) as non-root uid `10001`.
Configuration, SSH keys and logs are mounted at runtime and never baked into the image.

```bash
cd apacheKafka

# 1. Build for amd64 (also works from Apple Silicon / ARM hosts)
docker build --platform linux/amd64 -t kafka-mcp:0.1.10 .

# 2. Export to a compressed archive
docker save kafka-mcp:0.1.10 | gzip > kafka-mcp_0.1.10_amd64.tar.gz

# 3. On the target host: load the image
gunzip -c kafka-mcp_0.1.10_amd64.tar.gz | docker load

# 4. One-time prep next to docker-compose.yml: .env, SSH material, log dir, secrets dir
cp .env.example .env
mkdir -p ssh logs
mkdir -m 700 secrets
sudo install -o 10001 -g 10001 -m 600 ~/.ssh/id_rsa      ssh/id_rsa
sudo install -o 10001 -g 10001 -m 644 ~/.ssh/known_hosts ssh/known_hosts
sudo chown 10001:10001 logs secrets
# SSL/SASL_SSL brokers: the CA (PEM) is mounted read-only from /var/ssl/private/ca.pem
# (see docker-compose.yml) and must be readable by uid 10001:
sudo setfacl -m u:10001:r /var/ssl/private/ca.pem

# 5. Run (creates the "kafka" bridge network)
docker compose up -d
docker compose logs -f kafka-mcp
```

Hermes config for the container:

```yaml
mcp_servers:
  kafka:
    url: "http://127.0.0.1:8000/mcp"   # or http://kafka-mcp:8000/mcp from a container on the "kafka" network
```

Notes:

- The compose file publishes port 8000 on **all interfaces** (`"8000:8000"`), so Hermes on
  another host can reach it. The HTTP endpoint has **no authentication** and can change the
  cluster: restrict the port with a firewall to the Hermes host, use
  `"127.0.0.1:8000:8000"` when Hermes runs on the same host, or put an authenticating
  reverse proxy in front.
- If the Kafka hosts are not resolvable from the Docker host, uncomment `extra_hosts` in
  `docker-compose.yml`.
- `.env` changes need `docker compose up -d --force-recreate` (a plain restart does not
  re-read `.env`); code changes need a rebuilt image.
- If a `kafka` network created outside compose already exists, change the network to
  `external: true` with `name: kafka`.

## Tools

Read-only:

| Tool | Returns |
|---|---|
| `cluster_overview` | cluster id, live brokers, configured nodes, health summary, guard flags |
| `cluster_health` | under-replicated, offline and under-min-ISR partitions, missing brokers, partitions per broker vs the soft limit |
| `list_topics` | topics with partition count and replication factor |
| `describe_topic` | partitions (leader/replicas/ISR) and config overrides |
| `describe_broker_configs` | configs of one broker or the cluster default, with source |
| `describe_controller_configs` | dynamic overrides of a controller (CLI over SSH) |
| `describe_metadata_quorum` | KRaft leader, epoch, voters/observers and lag |
| `get_jvm_options` | configured env file plus the running JVM command line |
| `get_server_properties` | `broker.properties` / `controller.properties` (secrets redacted) |
| `list_acls` | ACL entries, filtered by principal/resource; `match=True` shows everything that affects a resource |
| `list_scram_users` | SCRAM users with mechanisms and iterations (never passwords) |
| `describe_client_quotas` | quotas of users / client ids and, for a user, the effective value per key (CLI over SSH) |
| `broker_load` | per-broker traffic, leaders, disk, lag, queue, idle % and a verdict: balanced / rebalance_leaders / move_partitions / scale_up (Prometheus) |
| `partition_load` | heaviest partitions with leader, estimated MB/s and size; estimated load per leader (Prometheus) |
| `propose_rebalance` | a leaders or partitions move plan with `plan_id` and expected gaps (changes nothing) |
| `rebalance_status` | reassignments in progress, last plan, cooldown; removes the throttle when data moves finish |

Mutating tools. All default to `dry_run=True`:

| Tool | Equivalent | Restart? |
|---|---|---|
| `alter_topic_config` | `kafka-configs --entity-type topics --alter` | no |
| `alter_broker_config` | `kafka-configs --entity-type brokers [--entity-name N \| --entity-default] --alter` | no |
| `alter_controller_config` | same with `--bootstrap-controller` | no |
| `set_jvm_option` | edit `KAFKA_HEAP_OPTS` etc. in the env file | yes |
| `set_server_property` | edit `broker.properties` / `controller.properties` | yes |
| `restart_node_service` | `systemctl restart` + wait until healthy | – |
| `create_topics` | `kafka-topics --create` for a list and/or a range (`test-{001..100}`) | no |
| `delete_topics` | `kafka-topics --delete` (needs `ALLOW_TOPIC_DELETE`, confirmed with `expected_count`) | no |
| `increase_partitions` | `kafka-topics --alter --partitions` (increase only) | no |
| `grant_access` / `revoke_access` | `kafka-acls --add/--remove` for a role: producer, consumer, topic_admin | no |
| `create_acls` / `revoke_acls` | `kafka-acls --add/--remove` with raw entries | no |
| `create_scram_user` / `set_scram_password` / `delete_scram_user` | `kafka-configs --entity-type users` (SCRAM) | no |
| `alter_client_quota` / `delete_client_quota` | `kafka-configs --entity-type users/clients --alter` (needs `ALLOW_QUOTA_CHANGES`; deletes confirmed with `expected_count`) | no |
| `apply_rebalance` | `kafka-reassign-partitions --execute` (+ `--throttle` for data) and a preferred leader election (needs `ALLOW_REBALANCE`) | no |

### Typical flows

**Change a topic's `min.insync.replicas` (no restart):**
`describe_topic` → `alter_topic_config(dry_run=True)` → user approves →
`alter_topic_config(dry_run=False)` → `cluster_health`.

**Increase broker heap (restart needed):**
`get_jvm_options` → `set_jvm_option(role="broker", variable="KAFKA_HEAP_OPTS", value="-Xms8g -Xmx8g", dry_run=True)`
→ approve → `dry_run=False` → for each host in turn: `restart_node_service(host, "broker", dry_run=False)`.
The tool returns only once that broker has rejoined and no partitions are under-replicated.
Stop if any restart fails.

**Create 100 topics and give an application access:**
`create_topics(name_range="test-{001..100}", configs={"retention.ms": "7d"})` (dry run,
validated by the cluster) → approve → `dry_run=False` →
`create_scram_user("test-app")` → approve → `dry_run=False` (password in `./secrets/test-app.scram`) →
`grant_access("User:test-app", "producer", topic_prefix="test-")` → approve → `dry_run=False`.

**Delete them again:** `delete_topics(name_range="test-{001..100}")` lists the 100 topics
and returns `expected_count=100` → approve → `delete_topics(..., dry_run=False, expected_count=100)`.

**Throttle a user:** `describe_client_quotas(user="test-app")` shows its quotas and the
`effective` values → `alter_client_quota({"producer_byte_rate": "10MiB"}, user="test-app")`
(dry run) → approve → `dry_run=False`. Remove it with `delete_client_quota(user="test-app")`
→ approve → `dry_run=False, expected_count=<from the dry run>`.

## Safety guards

- **Dry run by default.** For topic and broker configs the dry run is a real Kafka
  `validate_only` request, so unknown keys, bad values and read-only configs are caught
  without changing anything. The controller CLI has no validate mode, so its dry run
  only shows current and proposed values. The same applies to the cluster-wide broker
  default (`alter_broker_config` without `broker_id`), which also goes through the CLI.
- **Switches.** `KAFKA_MCP_READ_ONLY=true` blocks every mutating tool.
  `KAFKA_MCP_ALLOW_RESTART`, `ALLOW_TOPIC_DELETE`, `ALLOW_ACL_CHANGES`,
  `ALLOW_USER_CHANGES` and `ALLOW_QUOTA_CHANGES` are `false` by default and enable
  restarts, topic deletion, ACL changes, SCRAM user changes and client quota changes.
- **Topics.** Names starting with `_` or `__` (`PROTECTED_TOPIC_PATTERNS`) can never be
  created, deleted or repartitioned; if a request contains one, nothing is done. Deletes
  take exact names or a range only (no wildcards) and must repeat the dry run's
  `expected_count`. Partitions can only be increased.
- **ACLs.** Only Topic, Group and Cluster resources. Refused: DENY on the cluster or on
  `*`, `User:*`, Cluster Alter/All (would let a user manage ACLs), and any change to the
  ACLs of protected users (`PROTECTED_USERS` plus the MCP's own SASL user). Hosts must
  be `*` or IP addresses. Kafka has no validate mode for ACLs, so their dry run is checked
  by the server only. Revokes must repeat the dry run's `expected_count`.
- **SCRAM users.** Passwords are generated by the server (32 characters) and written to
  `SCRAM_SECRETS_DIR/<user>.scram` (mode 600). They are never returned to the agent or
  written to the log. Protected users cannot be changed or deleted.
- **Client quotas.** Only the four quota keys above, on a user, a client id, both, or the
  `<default>` of either; protected users are refused. librdkafka has no quota API, so
  the tools run `kafka-configs.sh` over SSH and the dry run is not validated by the
  cluster. Removing quotas must repeat the dry run's `expected_count`.
- **Restarts.** A restart is refused unless the cluster is fully healthy and, for
  controllers, every voter has caught up. The one exception is recovery: a broker that is
  the only missing broker, or a controller that is the only lagging voter, may be
  restarted to bring it back. Afterwards the tool waits up to
  `KAFKA_MCP_RESTART_HEALTH_TIMEOUT_S` for the node to recover.
- **`min.insync.replicas`.** A value above the replication factor is rejected; a value
  equal to it returns a warning.
- **Protected settings.** Identity, quorum, listener and `log.dirs` properties cannot be
  changed. Only allow-listed JVM variables can be changed, and values with shell
  metacharacters are rejected.
- **Backups.** Every file is backed up as `<file>.bak.<timestamp>` before it is written.
  Writes use `cp`, so the file keeps its owner and permissions.
- **Shell injection.** Every shell argument is passed through `shlex.quote`, and keys
  are validated against strict patterns.
- **Secrets.** Values of sensitive keys (`password`, `secret`, `jaas`, `credential`,
  `token`) and inline `...password=x` fragments are redacted in logs, in properties
  output and in file diffs.

## Logging

- **Destinations:** `logs/kafka_mcp.log` (`/app/logs` in Docker) and stderr. Never
  stdout, which carries the MCP stdio protocol.
- **Rotation:** at 10 MB per file, keeping the active file plus 9 backups (10 files,
  100 MB at most). Configure with `KAFKA_MCP_LOG_MAX_BYTES` / `KAFKA_MCP_LOG_BACKUP_COUNT`.

| Level | Used for |
|---|---|
| DEBUG | SSH commands, Kafka requests/responses, parsed results |
| INFO | tool calls and durations, applied changes (before/after), startup/shutdown |
| WARN | refused or invalid requests, unhealthy cluster, risky values |
| ERROR | Kafka or SSH failures |
| FATAL | unexpected exceptions (bugs) with traceback, server crash |

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| `Broker transport failure` | brokers unreachable from the MCP host, or wrong `SECURITY_PROTOCOL`/port. Check the `Creating AdminClient bootstrap=...` line in the log for the hosts it uses (placeholder hosts from `.env.example`?) and `grep librdkafka` for the reason |
| `ssl.ca.location failed: ... BIO lib` | the CA file does not exist at that path **inside the container** or is not readable by uid 10001 (a non-PEM file gives `no certificate or crl found` instead) |
| `RaftManager ... UNKNOWN_SERVER_ERROR in FETCH response` after enabling the authorizer | the nodes' own principal is not in `super.users`; with a PLAINTEXT controller listener that is `User:ANONYMOUS` (see Prerequisites) |
| ACL tools: "no authorizer configured" | `authorizer.class.name` is not set on the brokers/controllers |
| "... is disabled (set KAFKA_MCP_ALLOW_...=true)" | that switch is `false` in the container's `.env`, or the container was not recreated |
| SCRAM tools: "Secrets directory ... is not writable" | `./secrets` was created by Docker as root; `sudo chown 10001:10001 secrets` |
| `kafka-topics --describe` as a producer/consumer user: `Topic authorization failed` | expected: `--describe` also reads topic configs, which needs DescribeConfigs; the producer/consumer roles grant only Write/Read + Describe. Test with the console producer/consumer, or grant DescribeConfigs with `create_acls` |
| Hermes cannot find a new tool / "tool registry outdated" | `/reload-mcp`, then `/new`; check `tools:` filters in `~/.hermes/config.yaml` |
| `SSH connection ... failed` / `Server ... not found in known_hosts` | missing key or `known_hosts` entry (in Docker: check `./ssh` ownership is uid 10001) |
| `sudo: a password is required` | the sudoers rule for the SSH user is missing |
| controller tools / `describe_metadata_quorum` fail | `KAFKA_MCP_REMOTE_CONTROLLER_COMMAND_CONFIG` must match the controller listener (empty for PLAINTEXT) |
| cluster-default `describe_broker_configs` / `alter_broker_config` fail | `KAFKA_MCP_REMOTE_COMMAND_CONFIG` must match the broker listener (SASL/SSL) |
| Hermes shows no tools (stdio) | something printed to stdout; run `python -m kafka_mcp` manually and check stderr |
| `broker_load` verdict `insufficient_data`, traffic metrics in `missing_metrics` | the brokers' JMX exporter does not use `reference/kafka-broker.yml` (different metric names), or `:7071` is not the broker's javaagent (`ss -ltnp \| grep :7071`); `unmapped_instances` means the `instance` labels are not `<host>:7071` (adjust `PROMETHEUS_BROKER_SELECTOR`) |
| `broker_load`: only `disk_*` missing | node_exporter not installed/scraped on `:9100`, or `PROMETHEUS_LOG_DIR_MOUNTPOINT` is not the mount point of the log.dirs filesystem (`df <log dir>` → "Mounted on") |
