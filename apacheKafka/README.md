# Apache Kafka MCP server
A [FastMCP](https://gofastmcp.com) server (`kafka-mcp`) that lets [Hermes Agent](https://hermes-agent.nousresearch.com/docs/) inspect and administer a KRaft Kafka cluster with separate broker and controller processes.

&nbsp;

## Contents
- [Workflow](#workflow)
- [Requirements](#requirements)
- [Prerequisites](#prerequisites)
- [Configuration](#configuration)
- [Deploy](#deploy)
- [Verify](#verify)
- [Stop and Remove](#stop-and-remove)
- [Troubleshooting](#troubleshooting)

&nbsp;

## Workflow

```mermaid
flowchart LR
    U[Operator via Discord / CLI<br>Hermes cron jobs] --> H[Hermes Agent<br>skills: kafka-admin, kafka-rebalance]
    L[LLM: vLLM on local GPU<br>or API model] -.-> H
    H -- "MCP (HTTP :8000/mcp)" --> M[kafka-mcp<br>guards · dry run · audit log]
    M -- "AdminClient :9092" --> B[Brokers]
    M -- "SSH + kafka-*.sh / systemctl" --> C[Brokers + Controllers :9093]
    M -- "HTTP :9090 (read only)" --> P[Prometheus<br>JMX exporter :7071, node_exporter :9100]
```

1. A person (Discord / CLI) or a Hermes cron job asks Hermes Agent a question or a change. The LLM is a local vLLM model (optional) or an API model.
2. Hermes follows the `kafka-admin` / `kafka-rebalance` skills and calls `kafka-mcp` tools. It never touches the cluster directly.
3. `kafka-mcp` checks every call (read-only switch, `ALLOW_*` switches, protected topics/users, `dry_run=True` by default) and logs it, then reaches the cluster through AdminClient, SSH + Kafka CLI, or Prometheus.
4. Results go back to Hermes, which replies or posts to Discord.

Tool reference: [`TOOLS.md`](TOOLS.md). Rebalance rules: [`REBALANCE.md`](REBALANCE.md). Cron jobs: [`hermesCronJob/README.md`](hermesCronJob/README.md).

&nbsp;

## Requirements

```text
OS:          Linux x86_64 (amd64), Red Hat family (RHEL / Rocky / AlmaLinux)
MCP host:    Docker Engine with Compose v2; image kafka-mcp:0.1.10 (python:3.12-slim)
Run without Docker: Python 3.12, fastmcp >=4,<5, confluent-kafka >=2.5, paramiko >=3.4
Kafka:       KRaft, separate broker and controller processes, Kafka CLI in /opt/kafka/bin, systemd units
Agent:       Hermes Agent with the gateway running (cron jobs, Discord)
Metrics:     Prometheus scraping jmx_prometheus_javaagent 1.7.0 (:7071) and node_exporter (:9100)  ← only for broker_load / rebalance tools
```

&nbsp;

## Prerequisites

### MCP host (Red Hat family)
```sh
$ sudo dnf install -y dnf-plugins-core acl openssh-clients
$ sudo dnf config-manager --add-repo https://download.docker.com/linux/rhel/docker-ce.repo
$ sudo dnf install -y docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
$ sudo systemctl enable --now docker
$ docker compose version
```

Only to run without Docker:
```sh
$ sudo dnf install -y python3.12
$ python3.12 --version
```

### Kafka hosts (every broker and controller host)
```sh
# Passwordless sudo for the SSH user; must allow sh (commands run as: sudo -n sh -c '...')
$ echo 'kafka ALL=(root) NOPASSWD: /usr/bin/sh' | sudo tee /etc/sudoers.d/kafka-mcp
$ sudo chmod 440 /etc/sudoers.d/kafka-mcp
$ sudo visudo -cf /etc/sudoers.d/kafka-mcp
# JMX exporter rules, every broker (from this repo)
$ sudo install -D -m 644 reference/kafka-broker.yml /opt/prometheus/kafka-broker.yml
```

Broker JMX exporter, in the broker's systemd `EnvironmentFile` (e.g. `/etc/kafka/broker.env`):
```sh
KAFKA_OPTS="-javaagent:<path>/jmx_prometheus_javaagent-1.7.0.jar=7071:/opt/prometheus/kafka-broker.yml"
```

***Note: Skip the sudoers step if `KAFKA_MCP_USE_SUDO=false` (the SSH user owns the files and may restart the services). For ACL tools, add the MCP's SASL user (and `User:ANONYMOUS` on controllers with a PLAINTEXT listener) to `super.users` before enabling `StandardAuthorizer`; change one node at a time.***

&nbsp;

## Configuration

Edit `.env` next to `docker-compose.yml` (`cp .env.example .env`). Real environment variables override `.env`; all names have the prefix `KAFKA_MCP_`.

| Parameter | Description | Allowed values | Default | Required |
|---|---|---|---|---|
| `KAFKA_MCP_NODES` | Combined hosts (broker + controller on each); ids = `node.id` | JSON list of `{"host","broker_id","controller_id"}` | ak01–03, 1/2/3, 101/102/103 | **Yes** (or the next two) |
| `KAFKA_MCP_BROKERS` / `KAFKA_MCP_CONTROLLERS` | Dedicated hosts; set both and remove `NODES` | JSON list of `{"host","id"}` | none | Instead of `NODES` |
| `KAFKA_MCP_BROKER_PORT` / `KAFKA_MCP_CONTROLLER_PORT` | Listener ports | `1–65535` | `9092` / `9093` | No |
| `KAFKA_MCP_SECURITY_PROTOCOL` | AdminClient security to brokers | `PLAINTEXT` / `SSL` / `SASL_PLAINTEXT` / `SASL_SSL` | `PLAINTEXT` | No |
| `KAFKA_MCP_SASL_MECHANISM` | Required when protocol is `SASL_*` | `PLAIN` / `SCRAM-SHA-256` / `SCRAM-SHA-512` | none | Conditional |
| `KAFKA_MCP_SASL_USERNAME` / `KAFKA_MCP_SASL_PASSWORD` | SASL credentials; user is always protected | String | none | Conditional |
| `KAFKA_MCP_SSL_CA_LOCATION` | CA path inside the container (PEM) | path, e.g. `/app/certs/ca.pem` | none | When `SSL` / `SASL_SSL` |
| `KAFKA_MCP_REMOTE_COMMAND_CONFIG` | Client properties file on the hosts for broker CLI calls | path; empty = PLAINTEXT | empty | When brokers are not PLAINTEXT |
| `KAFKA_MCP_REMOTE_CONTROLLER_COMMAND_CONFIG` | Same for controller CLI calls | path; empty = PLAINTEXT | empty | When controllers are not PLAINTEXT |
| `KAFKA_MCP_SSH_USER` | SSH user on the Kafka hosts | String | `kafka` | No |
| `KAFKA_MCP_SSH_KEY_PATH` | Private key; set empty to use a password | path / empty | `~/.ssh/id_rsa` | No |
| `KAFKA_MCP_SSH_PASSWORD` | SSH password; used when `SSH_KEY_PATH` is empty | String | none | Conditional |
| `KAFKA_MCP_USE_SUDO` | Run file writes / systemctl with `sudo -n` | `true` / `false` | `true` | No |
| `KAFKA_MCP_KAFKA_HOME` | Kafka install dir on the hosts | path | `/opt/kafka` | No |
| `KAFKA_MCP_BROKER_JVM_ENV_FILE` / `KAFKA_MCP_CONTROLLER_JVM_ENV_FILE` | JVM options file: EnvironmentFile, `*.service` or `*.service.d/*.conf` | path | `/etc/kafka/broker.env` / `/etc/kafka/controller.env` | No |
| `KAFKA_MCP_BROKER_SERVICE` / `KAFKA_MCP_CONTROLLER_SERVICE` | systemd units | String | `kafka-broker` / `kafka-controller` | No |
| `KAFKA_MCP_READ_ONLY` | Block every mutating tool | `true` / `false` | `false` | No |
| `KAFKA_MCP_ALLOW_RESTART` | Enable `restart_node_service` | `true` / `false` | `false` | No |
| `KAFKA_MCP_ALLOW_TOPIC_DELETE` | Enable `delete_topics` | `true` / `false` | `false` | No |
| `KAFKA_MCP_ALLOW_ACL_CHANGES` / `KAFKA_MCP_ALLOW_USER_CHANGES` | Enable ACL / SCRAM user changes | `true` / `false` | `false` | No |
| `KAFKA_MCP_ALLOW_QUOTA_CHANGES` | Enable client quota changes | `true` / `false` | `false` | No |
| `KAFKA_MCP_ALLOW_REBALANCE` | Enable `apply_rebalance` (needed by `kafka-auto-rebalance`) | `true` / `false` | `false` | No |
| `KAFKA_MCP_ALLOWED_DYNAMIC_CONFIGS` | Allow-list of dynamic configs; `[]` = all | JSON list | `[]` | No |
| `KAFKA_MCP_PROTECTED_USERS` | Users whose ACLs / credentials never change | JSON list | `[]` | No |
| `KAFKA_MCP_PROMETHEUS_URL` | Prometheus; empty disables load / rebalance tools | URL, e.g. `http://<prometheus host>:9090` | empty | For rebalance |
| `KAFKA_MCP_LOG_LEVEL` | Log level | `DEBUG` / `INFO` / `WARN` / `ERROR` / `FATAL` | `INFO` | No |
| `KAFKA_MCP_TRANSPORT` | MCP transport (Docker forces `http`) | `stdio` / `http` | `stdio` | No |

Other parameters (timeouts, topic limits, `BALANCE_*`, `SATURATION_*`, `REBALANCE_*`, log rotation): see `.env.example` and [`REBALANCE.md`](REBALANCE.md).

Minimal `.env` (SASL_SSL brokers, PLAINTEXT controllers, SSH password):
```sh
KAFKA_MCP_NODES='[{"host":"<host1>","broker_id":<id>,"controller_id":<id>},{"host":"<host2>","broker_id":<id>,"controller_id":<id>},{"host":"<host3>","broker_id":<id>,"controller_id":<id>}]'
KAFKA_MCP_SECURITY_PROTOCOL=SASL_SSL
KAFKA_MCP_SASL_MECHANISM=SCRAM-SHA-512
KAFKA_MCP_SASL_USERNAME=<sasl user>
KAFKA_MCP_SASL_PASSWORD=<password>
KAFKA_MCP_SSL_CA_LOCATION=/app/certs/ca.pem
KAFKA_MCP_REMOTE_COMMAND_CONFIG=<path to client.properties on the hosts>
KAFKA_MCP_SSH_KEY_PATH=
KAFKA_MCP_SSH_PASSWORD=<password>
KAFKA_MCP_PROMETHEUS_URL=http://<prometheus host>:9090
```

&nbsp;

## Deploy

### 1. Build and export the image (build machine)
```sh
$ cd apacheKafka
$ docker build --platform linux/amd64 --tag kafka-mcp:0.1.10 .
$ docker save kafka-mcp:0.1.10 | gzip > kafka-mcp_0.1.10_amd64.tar.gz
```

### 2. Load and start (MCP host)
Copy `kafka-mcp_0.1.10_amd64.tar.gz`, `docker-compose.yml` and `.env.example` to the MCP host, then:
```sh
$ cd <deploy dir>
$ gunzip --stdout kafka-mcp_0.1.10_amd64.tar.gz | docker load
$ cp .env.example .env
# SSH material, logs, generated SCRAM passwords; container runs as uid 10001
$ mkdir -p ssh logs
$ mkdir -m 700 secrets
$ ssh-keyscan -H <host1> <host2> <host3> > ~/.ssh/known_hosts.kafka
$ sudo install -o 10001 -g 10001 -m 644 ~/.ssh/known_hosts.kafka ssh/known_hosts
# Only with key auth
$ sudo install -o 10001 -g 10001 -m 600 ~/.ssh/id_rsa ssh/id_rsa
$ sudo chown 10001:10001 logs secrets
# Only with SSL / SASL_SSL brokers: CA must be readable by uid 10001
$ sudo setfacl -m u:10001:r /var/ssl/private/ca.pem
# Validate, then start
$ docker compose config --quiet
$ docker compose up -d
```

***Note: Port 8000 is published on all interfaces and has no authentication. Restrict it with a firewall to the Hermes host, or use `"127.0.0.1:8000:8000"` in `docker-compose.yml` when Hermes runs on the same host.***

### 3. Connect Hermes Agent (Hermes host)
Add to `~/.hermes/config.yaml`:
```yaml
mcp_servers:
  kafka:
    url: "http://<mcp host>:8000/mcp"
```

Install the skills and reload:
```sh
$ mkdir -p ~/.hermes/skills
$ cp -r hermes-skill/kafka-admin hermes-skill/kafka-rebalance ~/.hermes/skills/
$ hermes mcp test kafka
```
Then in Hermes chat run `/reload-mcp`, then `/new`.

### 4. Cron jobs (optional, Hermes host)
```sh
$ cd hermesCronJob
$ chmod +x ./create-job.sh ./create-rebalance-job.sh
# Health watch every 5 min (needs min.insync.replicas allowed and READ_ONLY=false)
$ ./create-job.sh --paused
$ hermes cron run kafka-health-watch
$ hermes cron resume kafka-health-watch
# Auto-rebalance every 15 min (needs PROMETHEUS_URL and ALLOW_REBALANCE=true)
$ ./create-rebalance-job.sh --paused
$ hermes cron run kafka-auto-rebalance
$ hermes cron resume kafka-auto-rebalance
```
Deliver to a specific channel: `DELIVER="discord:#<channel>" ./create-job.sh --paused`.

### Run without Docker (stdio, Hermes starts the process)
```sh
$ cd apacheKafka
$ python3.12 -m venv .venv
$ .venv/bin/pip install --requirement requirements.txt
$ cp .env.example .env
```
`~/.hermes/config.yaml`:
```yaml
mcp_servers:
  kafka:
    command: "<repo>/apacheKafka/.venv/bin/python"
    args: ["-m", "kafka_mcp"]
    env:
      KAFKA_MCP_ENV_FILE: "<repo>/apacheKafka/.env"
```

&nbsp;

## Verify

```sh
$ docker compose ps
NAME        IMAGE              STATUS
kafka-mcp   kafka-mcp:0.1.10   Up 2 minutes (healthy)

$ docker compose logs kafka-mcp | grep 'Creating AdminClient'
... Creating AdminClient bootstrap=<host1>:9092,<host2>:9092,<host3>:9092 ...

# Tools exposed by the server (no Kafka connection needed)
$ docker exec kafka-mcp python -c "
import asyncio; from fastmcp import Client
async def m():
    async with Client('http://127.0.0.1:8000/mcp') as c:
        print(sorted(t.name for t in await c.list_tools()))
asyncio.run(m())"
['alter_broker_config', 'alter_client_quota', ..., 'set_server_property']

# Hermes host
$ hermes mcp test kafka
```
Then ask Hermes: `Is the Kafka cluster healthy?` — it should call `cluster_health`.

&nbsp;

## Stop and Remove

```sh
# Stop cron jobs (Hermes host)
$ hermes cron pause kafka-health-watch
$ hermes cron pause kafka-auto-rebalance
# Stop the server (MCP host)
$ cd <deploy dir>
$ docker compose down
$ docker image rm kafka-mcp:0.1.10
```

***Note: `./secrets` holds generated SCRAM passwords and `./logs/rebalance-state.json` the rebalance cooldown; back them up before deleting the deploy dir.***

&nbsp;

## Troubleshooting

1. `Broker transport failure`.<br>
   Fix: check brokers are reachable from the MCP host and `SECURITY_PROTOCOL` / port match; `docker compose logs kafka-mcp | grep librdkafka`.
2. `ssl.ca.location failed: ... BIO lib`.<br>
   Fix: the CA is missing inside the container or unreadable by uid 10001; `sudo setfacl -m u:10001:r /var/ssl/private/ca.pem`. With PLAINTEXT brokers, remove the `ca.pem` volume line from `docker-compose.yml`.
3. `SSH connection ... failed` / `Server ... not found in known_hosts`.<br>
   Fix: add the host to `ssh/known_hosts` (`ssh-keyscan -H <host>`) and keep `ssh/` owned by uid 10001.
4. `sudo: a password is required`.<br>
   Fix: add the sudoers rule from [Prerequisites](#kafka-hosts-every-broker-and-controller-host).
5. `... is disabled (set KAFKA_MCP_ALLOW_...=true)`.<br>
   Fix: set the switch in `.env`, then `docker compose up -d --force-recreate` (a restart does not re-read `.env`).
6. SCRAM tools: `Secrets directory ... is not writable`.<br>
   Fix: `sudo chown 10001:10001 secrets`.
7. Controller tools / `describe_metadata_quorum` fail.<br>
   Fix: `KAFKA_MCP_REMOTE_CONTROLLER_COMMAND_CONFIG` must match the controller listener (empty for PLAINTEXT).
8. Cluster-default `describe_broker_configs` / `alter_broker_config` fail.<br>
   Fix: `KAFKA_MCP_REMOTE_COMMAND_CONFIG` must match the broker listener (SASL / SSL).
9. `RaftManager ... UNKNOWN_SERVER_ERROR in FETCH response` after enabling the authorizer.<br>
   Fix: add the nodes' own principal to `super.users` (`User:ANONYMOUS` for a PLAINTEXT controller listener), one node at a time.
10. `broker_load` verdict `insufficient_data`.<br>
    Fix: brokers must use `reference/kafka-broker.yml` on `:7071`; on a broker `curl -s localhost:7071/metrics | grep -c '^kafka_server_brokertopicmetrics_bytesinpersec'` must be above `0`.
11. `broker_load`: only `disk_*` missing.<br>
    Fix: scrape node_exporter on `:9100`, and set `KAFKA_MCP_PROMETHEUS_LOG_DIR_MOUNTPOINT` to the "Mounted on" value of `df <log dir>`.
12. Hermes cannot find a new tool / shows no tools.<br>
    Fix: `/reload-mcp`, then `/new`; check `tools:` filters in `~/.hermes/config.yaml`. With stdio, run `.venv/bin/python -m kafka_mcp` and read stderr.
