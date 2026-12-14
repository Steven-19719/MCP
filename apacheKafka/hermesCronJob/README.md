# Hermes cron jobs
Two unattended Hermes Agent jobs that watch the Kafka cluster through the `kafka` MCP server and post to Discord: `kafka-health-watch` and `kafka-auto-rebalance`.

&nbsp;

## Contents
- [Workflow](#workflow)
- [Requirements](#requirements)
- [Prerequisites](#prerequisites)
- [Configuration](#configuration)
- [Run](#run)
- [Verify](#verify)
- [Stop and Remove](#stop-and-remove)
- [Troubleshooting](#troubleshooting)

&nbsp;

## Workflow

```mermaid
flowchart LR
    G[Hermes gateway<br>scheduler] --> J[Cron job prompt<br>+ skill]
    J -- "MCP tools only" --> M[kafka-mcp<br>server-side guards]
    M --> K[Kafka cluster / Prometheus]
    J -- "report or [SILENT]" --> D[Discord]
    D -- "reply: recover … / rebalance partitions" --> S[Interactive Hermes session]
```

| Job | Schedule | Skill | Changes it makes by itself | Only reports / asks |
|---|---|---|---|---|
| `kafka-health-watch` | every 5 min | `kafka-admin` | Broker missing → cluster default `min.insync.replicas` `1`; healthy again → `2` | URP, offline, under-min-ISR, quorum problems; asks `Recover? reply "recover <host> broker"` |
| `kafka-auto-rebalance` | every 15 min | `kafka-rebalance` | Traffic gap > 20% → applies a **leaders** plan (no data copied) | Disk gap → asks `Move data? reply "rebalance partitions"`; `scale_up`, `none_possible`, no Prometheus data |

- Nothing to report → the job replies `[SILENT]` and nothing is posted.
- Jobs never restart processes or move data. Your Discord reply starts a normal Hermes session that does it after a dry run (skill Recipe D / Recipe C).
- Rebalance rules: [`../REBALANCE.md`](../REBALANCE.md).

| File | Purpose |
|---|---|
| `kafka-health-watch.prompt.md` | Health job prompt: allowed tools, procedure, report format |
| `create-job.sh` | Creates `kafka-health-watch` |
| `kafka-auto-rebalance.prompt.md` | Rebalance job prompt |
| `create-rebalance-job.sh` | Creates `kafka-auto-rebalance` |

&nbsp;

## Requirements

```text
OS:     Linux (the Hermes host)
Tools:  bash, Hermes Agent with the gateway running, Discord connected to Hermes
Server: kafka-mcp deployed and registered in Hermes as "kafka" (see ../README.md)
Skills: kafka-admin, kafka-rebalance (from ../hermes-skill/)
```

&nbsp;

## Prerequisites

### Hermes host
```sh
# Gateway runs the scheduler; without it no job fires
$ hermes gateway install
# MCP server reachable
$ hermes mcp test kafka
# Skills installed
$ cd <repo>/apacheKafka
$ mkdir -p ~/.hermes/skills
$ cp -r hermes-skill/kafka-admin hermes-skill/kafka-rebalance ~/.hermes/skills/
```

### kafka-mcp server (`.env` on the MCP host)
| Setting | Value | Needed by |
|---|---|---|
| `KAFKA_MCP_READ_ONLY` | `false` | both jobs |
| `KAFKA_MCP_ALLOWED_DYNAMIC_CONFIGS` | `[]`, or a list containing `"min.insync.replicas"` | `kafka-health-watch` |
| `KAFKA_MCP_ALLOW_RESTART` | `true` | `recover …` replies |
| `KAFKA_MCP_PROMETHEUS_URL` | `http://<prometheus host>:9090` | `kafka-auto-rebalance` |
| `KAFKA_MCP_ALLOW_REBALANCE` | `true` | `kafka-auto-rebalance` |

Apply `.env` changes on the MCP host:
```sh
$ docker compose up -d --force-recreate
```

***Note: Without these settings the jobs still run but can only report. For `recover …` replies, Hermes must also answer your messages in that Discord channel, not only deliver cron output.***

&nbsp;

## Configuration

Set by script options and environment variables. Schedule, job name and skill are fixed in each script.

| Parameter | Description | Allowed values | Default | Required |
|---|---|---|---|---|
| `--paused` | Create the job without scheduling runs | flag | not set | No |
| `DELIVER` | Where the report is posted | `discord` / `discord:#<channel>` | `discord` | No |

Fixed values:

| Script | Job name | Schedule | Skill |
|---|---|---|---|
| `create-job.sh` | `kafka-health-watch` | `every 5m` | `kafka-admin` |
| `create-rebalance-job.sh` | `kafka-auto-rebalance` | `every 15m` | `kafka-rebalance` |

`DELIVER=discord` posts to the Hermes Discord home channel (`DISCORD_HOME_CHANNEL`). Other arguments are passed through to `hermes cron create`.

&nbsp;

## Run

```sh
$ cd <repo>/apacheKafka/hermesCronJob
$ chmod +x ./create-job.sh ./create-rebalance-job.sh
```

### kafka-health-watch
```sh
# Create without scheduling
$ ./create-job.sh --paused
# One run now; a healthy cluster returns [SILENT]
$ hermes cron run kafka-health-watch
# Start the 5-minute schedule
$ hermes cron resume kafka-health-watch
```

### kafka-auto-rebalance
```sh
# Create without scheduling
$ ./create-rebalance-job.sh --paused
# One run now; a balanced cluster returns [SILENT]
$ hermes cron run kafka-auto-rebalance
# Start the 15-minute schedule
$ hermes cron resume kafka-auto-rebalance
```

Post to a specific channel instead of the home channel:
```sh
$ DELIVER="discord:#<channel>" ./create-job.sh --paused
```

Apply an edited prompt to an existing job:
```sh
$ hermes cron edit <job_id> --prompt "$(cat kafka-health-watch.prompt.md)"
```

&nbsp;

## Verify

```sh
# Both jobs listed with their schedules
$ hermes cron list
# Output of past runs (stored in ~/.hermes/cron/output/<job_id>/)
$ hermes cron runs kafka-health-watch
$ hermes cron runs kafka-auto-rebalance
```

Expected on a healthy, balanced cluster: each run ends with `[SILENT]` and nothing is posted to Discord.

&nbsp;

## Stop and Remove

```sh
$ hermes cron pause kafka-health-watch
$ hermes cron pause kafka-auto-rebalance
```

Stop automatic leader moves without touching Hermes (MCP host; the job then only reports):
```sh
# In .env: KAFKA_MCP_ALLOW_REBALANCE=false
$ docker compose up -d --force-recreate
```

&nbsp;

## Troubleshooting

1. No job ever runs.<br>
   Fix: the Hermes gateway is not running; `hermes gateway install` (or `hermes gateway`).
2. Report `KAFKA WATCH ERROR: kafka-admin skill not available` / `KAFKA REBALANCE ERROR: kafka-rebalance skill not available`.<br>
   Fix: install the skill (see [Prerequisites](#hermes-host)) and run the job once with `hermes cron run <job name>`.
3. Report says a change is disabled (`... is disabled (set KAFKA_MCP_ALLOW_...=true)`) or read-only.<br>
   Fix: set the value from the [server table](#kafka-mcp-server-env-on-the-mcp-host), then `docker compose up -d --force-recreate`.
4. The health job set `min.insync.replicas` back to `2` although an admin set `1` on purpose.<br>
   Fix: expected; the job cannot tell who set it. Pause it first: `hermes cron pause kafka-health-watch`.
5. A topic still rejects writes with one broker down.<br>
   Fix: that topic has its own `min.insync.replicas` override, which ignores the cluster default; the job does not check overrides.
6. The same `scale_up` / `none_possible` / data-move report every 15 minutes.<br>
   Fix: expected, the job is stateless. Pause it or adjust the rule settings in `.env` (see [`../REBALANCE.md`](../REBALANCE.md)).
7. Rebalance job reports no data.<br>
   Fix: `KAFKA_MCP_PROMETHEUS_URL` is empty or Prometheus has no JMX exporter metrics; see Troubleshooting in [`../README.md`](../README.md).
