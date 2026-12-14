# Hermes cron jobs

Two jobs: `kafka-health-watch` (below) and `kafka-auto-rebalance` (further down).

## kafka-health-watch

Every 5 minutes the Hermes agent checks the cluster through the `kafka` MCP tools, using
the `kafka-admin` skill:

- **Healthy:** replies `[SILENT]`, so nothing is posted.
- **Broker down:** sets the cluster-wide default `min.insync.replicas` to `1` (dry run
  first, then apply), so topics stay writable if another broker fails, and posts a report.
- **Healthy again** (all brokers live, no under-replicated partitions) while the default
  is `1`: restores it to `2` and posts a RECOVERED report.
- **Degraded** (URP, offline, under-min-ISR, quorum problems): posts a report and changes
  nothing.
- **Recovery question:** when a broker is missing or a controller lags/is gone, the
  report ends with `Recover? reply "recover aki02 broker"` (one line per down process).
  The job never restarts anything itself, since nobody can answer inside an unattended
  run. Your reply in Discord starts a normal Hermes session, which follows Recipe D of the
  `kafka-admin` skill: it confirms the process is down, dry-runs `restart_node_service`
  (must report `mode: recovery`), restarts that one process and waits until it is healthy.

Both changes use `alter_broker_config` without `broker_id`, which is the same as
`kafka-configs.sh --entity-type brokers --entity-default --alter --add-config min.insync.replicas=<n>`.
The job never runs that script itself.

Topics with their own `min.insync.replicas` override ignore the cluster default, and the
job does not check for them.

| File | Purpose |
|---|---|
| `kafka-health-watch.prompt.md` | the job prompt (restrictions, procedure, report format) |
| `create-job.sh` | creates the job with `--skill kafka-admin --deliver discord` |
| `kafka-auto-rebalance.prompt.md` | the rebalance job prompt |
| `create-rebalance-job.sh` | creates it with `--skill kafka-rebalance --deliver discord` |

### Prerequisites

- Hermes gateway running (`hermes gateway install` or `hermes gateway`). Without it no job fires.
- `kafka` MCP server configured in `~/.hermes/config.yaml`; `hermes mcp test kafka` passes.
- `kafka-admin` skill installed in Hermes (from `../hermes-skill/kafka-admin`).
- MCP server `.env`: `KAFKA_MCP_READ_ONLY=false`, and `min.insync.replicas` allowed in
  `KAFKA_MCP_ALLOWED_DYNAMIC_CONFIGS`. Otherwise the job can only report.
- For recovery replies: `KAFKA_MCP_ALLOW_RESTART=true`, the SSH user's sudo rule, and
  Hermes answering your Discord messages in that channel (not only delivering cron output).
- Discord connected to Hermes with `DISCORD_HOME_CHANNEL` set, or set
  `DELIVER="discord:#your-channel"` when running the script.

### Install and test

```bash
./create-job.sh --paused                 # create without scheduling
hermes cron run kafka-health-watch       # one run now; a healthy cluster -> [SILENT]
hermes cron runs kafka-health-watch      # check the output (~/.hermes/cron/output/<job_id>/)
hermes cron resume kafka-health-watch    # start the 5-minute schedule
```

After editing the prompt, apply it with
`hermes cron edit <job_id> --prompt "$(cat kafka-health-watch.prompt.md)"`.

### Note on restoring

The job cannot tell who set the default to `1`. Whenever the cluster is healthy and the
default is `1`, it restores `2`, even if an admin set `1` on purpose. To keep `1`, pause
the job first (`hermes cron pause kafka-health-watch`).

## kafka-auto-rebalance

Every 15 minutes the agent checks broker load with the `kafka-rebalance` skill and the
rules in [`../REBALANCE.md`](../REBALANCE.md):

- **Nothing changed and nothing for a person to do** (balanced, unhealthy cluster, data
  still moving, inside the cooldown, no useful plan): `[SILENT]`, so nothing is posted.
  Health problems are `kafka-health-watch`'s job.
- **Traffic gap above 20%** (`rebalance_leaders`): proposes a **leaders** plan and applies it
  without asking (dry run first). Only the replica order changes, so no data is copied;
  the server then runs a preferred leader election. Posts REBALANCED with the moves.
- **Disk gap with movable partitions** (`move_partitions`): posts the plan and asks
  `Move data? reply "rebalance partitions"`. Data moves are never applied unattended;
  your reply starts an interactive session (skill Recipe C: dry run, your yes, then a
  throttled copy).
- **Saturated brokers** (`scale_up`), **disk uneven but nothing can move**
  (`none_possible`), **no Prometheus data**: posts a report, changes nothing.

Server-side guards apply to every caller, cron or not: `KAFKA_MCP_ALLOW_REBALANCE` must be
`true`; the cluster must be healthy; no reassignment may be in progress; 30 minutes
cooldown between applied plans, so at most one plan every other run (stored in `logs/rebalance-state.json`, so it survives a
container restart); at most 10 moves per plan; a plan is valid for 15 minutes and is
refused if any of its partitions changed meanwhile; internal topics (`__consumer_offsets`
...) never move.

The job is stateless: a lasting condition (`scale_up`, `none_possible`, a data move you do
not want) is posted every 15 minutes until it changes. Pause the job or adjust the rule
settings in `.env` (see `REBALANCE.md`) if that is too noisy.

### Prerequisites

- Everything listed for `kafka-health-watch`, plus the `kafka-rebalance` skill installed
  in Hermes (from `../hermes-skill/kafka-rebalance`).
- MCP server `.env`: `KAFKA_MCP_PROMETHEUS_URL` set, `KAFKA_MCP_ALLOW_REBALANCE=true`
  (otherwise the job can only report), `KAFKA_MCP_READ_ONLY=false`.

### Install and test

```bash
./create-rebalance-job.sh --paused       # create without scheduling
hermes cron run kafka-auto-rebalance     # one run now; a balanced cluster -> [SILENT]
hermes cron runs kafka-auto-rebalance    # check the output
hermes cron resume kafka-auto-rebalance  # start the 15-minute schedule
```

To stop automatic leader moves at once without touching Hermes, set
`KAFKA_MCP_ALLOW_REBALANCE=false` and `docker compose up -d`: the job then only reports.
