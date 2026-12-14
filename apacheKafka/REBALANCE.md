# Broker load and auto-rebalance rules

The rules used by `broker_load` / `partition_load` (observe), `propose_rebalance` (plan),
`apply_rebalance` / `rebalance_status` (execute) and the Hermes cron job
`kafka-auto-rebalance`. Every number below is a setting in `.env` (prefix `KAFKA_MCP_`). To
change a rule, change the setting; to change the logic, change `kafka_mcp/balance.py`
(`assess`, `plan_leader_moves`, `plan_partition_moves`) and this file.

| Who | Does what |
|---|---|
| `kafka-auto-rebalance` cron (every 15 min) | applies **leader** plans by itself; reports data moves and scale-up; otherwise `[SILENT]` |
| a person in Hermes (`kafka-rebalance` skill) | any plan, after a dry run and an explicit yes |
| the MCP server | enforces every gate below for every caller |

## 1. Data sources

| What | Source | Why |
|---|---|---|
| leaders and partition replicas per broker | cluster metadata (AdminClient) | authoritative, no exporter needed |
| traffic, lag, queue, idle, log size | Prometheus ← JMX exporter on each broker (`:7071`) | rates need history |
| free disk | Prometheus ← node_exporter (`:9100`) | Kafka has no "disk free" metric |

Prometheus: `KAFKA_MCP_PROMETHEUS_URL` (production `http://metrics.stnl.com:9090`, no auth).
Brokers are told apart from controllers by `KAFKA_MCP_PROMETHEUS_BROKER_SELECTOR`
(default `instance=~".+:7071"`), node_exporter by `KAFKA_MCP_PROMETHEUS_NODE_SELECTOR`
(default `instance=~".+:9100"`). The `instance` host (FQDN or short name) is mapped to the
broker id via `KAFKA_MCP_NODES`. All rates and averages use `KAFKA_MCP_PROMETHEUS_RATE_WINDOW`
(default `5m`), so a short spike never triggers a move.

## 2. Metrics

Metric names follow the JMX exporter rules in
`reference/kafka.yml.j2` (cp-ansible 8.3.0), rendered for the brokers' javaagent as
`reference/kafka-broker.yml` (install it as `/opt/prometheus/kafka-broker.yml`): lower-cased
`kafka_<domain>_<type>_<name>`; meters export only their cumulative `Count`, so rates use
`rate()`.

| Field (broker_load) | Kafka MBean | PromQL metric | Scope |
|---|---|---|---|
| `bytes_in_mb_s` | `BrokerTopicMetrics,name=BytesInPerSec` | `kafka_server_brokertopicmetrics_bytesinpersec{topic=""}` | broker (`topic` label = per topic) |
| `bytes_out_mb_s` | `BrokerTopicMetrics,name=BytesOutPerSec` | `..._bytesoutpersec` | broker / topic |
| `replication_bytes_in/out_mb_s` | `ReplicationBytesIn/OutPerSec` | `..._replicationbytesinpersec` / `...outpersec` | broker |
| `messages_in` | `MessagesInPerSec` | `..._messagesinpersec` | broker / topic |
| `leaders`, `replicas` | (metadata) | – | broker |
| `log_size_gb` | `kafka.log:type=Log,name=Size` | `kafka_log_log_size` (summed) | partition → broker |
| `max_replica_lag` | `ReplicaFetcherManager,name=MaxLag,clientId=Replica` | `kafka_server_replicafetchermanager_maxlag` | broker (worst partition) |
| `request_queue_size` | `RequestChannel,name=RequestQueueSize` | `kafka_network_requestchannel_requestqueuesize` (peak) | broker |
| `network_idle` | `SocketServer,name=NetworkProcessorAvgIdlePercent` | `kafka_network_socketserver_networkprocessoravgidlepercent` | broker |
| `handler_idle` | `KafkaRequestHandlerPool,name=RequestHandlerAvgIdlePercent` | `..._requesthandleravgidlepercent_ratio` (OneMinuteRate rule; `_total` in the template), else `rate(Count)/1e9` | broker |
| `produce_p99_ms`, `fetch_consumer_p99_ms` | `RequestMetrics,name=TotalTimeMs,request=…` | `kafka_network_requestmetrics_totaltimems{quantile="0.99"}` | broker (info only) |
| `disk_avail_gb`, `disk_size_gb`, `disk_used_pct` | node_exporter | `node_filesystem_avail_bytes` / `_size_bytes{mountpoint=…}` | host |

Per partition (`partition_load`): `kafka_log_log_size` and `rate(kafka_log_log_logendoffset)`
(messages/s), max over the replicas.

**Kafka has no per-partition byte rate.** A partition's traffic is estimated as
`topic bytes/s × (partition messages/s ÷ topic messages/s)`. This is exact when messages
in a topic have similar sizes, and wrong for topics where some keys carry much bigger
messages.

## 3. Balance rules

**Gap** of a dimension = `(max − min) / mean × 100` over all brokers.

| Rule | Setting | Default |
|---|---|---|
| A dimension is **imbalanced** when its gap is above | `BALANCE_MAX_GAP_PCT` | `20` |
| Ignore traffic gaps while the mean is below (an idle cluster is never imbalanced) | `BALANCE_MIN_BYTES_PER_S` | `1000000` (1 MB/s) |
| Ignore disk gaps while the mean log size is below | `BALANCE_MIN_DISK_BYTES` | `1000000000` (1 GB) |
| Leader counts are imbalanced only if, in addition, max − min > 1, and only while traffic is below `BALANCE_MIN_BYTES_PER_S` (with real traffic, bytes decide: a broker leading more but smaller partitions is fine) | – | – |

Dimensions: `bytes_in`, `bytes_out`, `leaders`, `disk` (log size).

Example: aki01 100 MB/s, aki02 56 MB/s, aki03 60 MB/s → mean 72, gap = 44 / 72 = 61% → imbalanced.

### What each imbalance means

| Imbalanced | Action (`verdict`) | How it is fixed |
|---|---|---|
| `bytes_in`, `bytes_out` or `leaders` | `rebalance_leaders` | Move leadership of busy partitions from the highest broker to the lowest. No data is copied: the replica list is reordered (preferred leader first) and a preferred leader election is run. Electing alone is undone by `auto.leader.rebalance.enable`. |
| `disk` and some partitions have fewer replicas than brokers | `move_partitions` | Reassign replicas of the largest partitions from the fullest to the emptiest broker. Copies data. |
| `disk` but every partition is on every broker (RF = broker count, e.g. RF 3 on 3 brokers) | `none_possible` | Nothing can move. Add brokers. |

Moving a leader moves its producer bytes in, consumer bytes out and replication bytes
out. That's why bytes in and out are judged together.

## 4. Saturation rules (scale-up)

A broker is **saturated** when any of these holds:

| Condition | Setting | Default |
|---|---|---|
| `handler_idle` or `network_idle` below | `SATURATION_MIN_IDLE` | `0.3` (Kafka docs: ideally > 0.3) |
| `request_queue_size` peak above | `SATURATION_MAX_REQUEST_QUEUE` | `250` (half of `queued.max.requests` 500) |
| disk used above | `SATURATION_MAX_DISK_USED_PCT` | `75` |
| partition replicas on the broker above | `PARTITION_SOFT_LIMIT` | `4000` |

| Saturated brokers | Load | Verdict |
|---|---|---|
| some or all | imbalanced | `rebalance_first_then_recheck`: fix the balance, then measure again |
| some or all | balanced | `scale_up`: the cluster is at its limit. Add brokers, or raise `num.io.threads` (handler idle) / `num.network.threads` (network idle) if CPU allows |

`PARTITION_SOFT_LIMIT` is a policy number, not a Kafka limit. The old 4,000 per broker /
200,000 per cluster guideline dates from ZooKeeper. KRaft handles more, and the limits it hits
first are OS ones: `vm.max_map_count` (default 65,530; ~2 maps per segment) and open files
(`LimitNOFILE`). `cluster_health` reports `partitions_per_broker` and
`brokers_over_partition_soft_limit`, and the `kafka-health-watch` cron job warns about the latter.

## 5. Safety gates (no plan is applied while any is true)

| Gate | Setting | Default |
|---|---|---|
| `cluster_health` not healthy | – | – |
| any broker's follower `max_replica_lag` above | `BALANCE_MAX_REPLICA_LAG` | `10000` messages |
| a partition reassignment is in progress (`kafka-reassign-partitions --list`) | – | – |
| the last plan was applied less than this ago (stored in `logs/rebalance-state.json`) | `REBALANCE_COOLDOWN_S` | `1800` |
| the plan is older than this, or any of its partitions changed since it was made | `REBALANCE_PLAN_TTL_S` | `900` |
| `apply_rebalance` is switched off | `ALLOW_REBALANCE` | `false` |

`broker_load` reports the first two as `rebalance_safe_now` / `rebalance_blockers`;
`propose_rebalance` reports health, lag, in-progress and cooldown as `blockers`;
`apply_rebalance` refuses on any of them.

## 6. Verdicts

`broker_load.verdict` is a list of:

| Verdict | Meaning |
|---|---|
| `balanced` | no dimension above the gap, no saturated broker |
| `insufficient_data` | no traffic data for every broker (check `missing_metrics`, selectors, exporter) |
| `rebalance_leaders` | see 3 |
| `move_partitions` / `none_possible` | see 3 |
| `rebalance_first_then_recheck` / `scale_up` | see 4 |

## 7. How plans are made and applied

A plan is made only when the dimension is imbalanced (section 3). It then moves until every
gap is ≤ `REBALANCE_TARGET_GAP_PCT` (default `10`, below the 20% trigger so the next check
does not fire again at once), or after `REBALANCE_MAX_MOVES` (default `10`) moves.
Internal topics (`PROTECTED_TOPIC_PATTERNS`, e.g. `__consumer_offsets`, whose leaders are
the group coordinators) never move. The planner simulates every move on the measured numbers.

**Leaders** (`propose_rebalance(kind="leaders")`, `plan_leader_moves`):
1. Traffic (when the mean bytes in+out is ≥ `BALANCE_MIN_BYTES_PER_S`): busiest broker
   *H*, least busy *L* by bytes in+out. Among the partitions *H* leads that have a replica on
   *L*, pick the one whose estimated bytes in+out is the largest not above half the spread
   (else the smallest, if it still narrows the spread). Its replica list is reordered so *L*
   is first (the preferred leader). Repeat.
2. Leader counts: move leaders of partitions with negligible traffic (< 1% of the mean)
   from the broker with most to the one with fewest leaders, until they differ by ≤ 1.

**Partitions** (`kind="partitions"`, `plan_partition_moves`): fullest broker *H*, emptiest
*L* by log size. Among the partitions with a replica on *H* and none on *L*, pick the largest
one not above half the spread, provided *L* stays below `SATURATION_MAX_DISK_USED_PCT`
afterwards (when node_exporter data exists). *L* takes *H*'s place in the replica list, so if
*H* was the preferred leader, *L* becomes it.

**Applying** (`apply_rebalance`):
- leaders: `kafka-reassign-partitions.sh --execute` with the reordered lists (same brokers,
  finishes in seconds), then a preferred leader election (AdminClient). Electing alone would
  be undone by `auto.leader.rebalance.enable`; the reorder makes it stick.
- partitions: `--execute --throttle REBALANCE_THROTTLE_BYTES_PER_S` (default 50 MB/s per
  broker). It returns immediately; `rebalance_status` shows progress and, when done, runs
  `--verify`, which removes the throttle.

The cron job applies only leader plans. Data moves always need a person's yes.

## 8. Changing the rules

- Thresholds: edit the settings in `.env` (names above, with prefix `KAFKA_MCP_`) and restart
  the container (`docker compose up -d`). No rebuild needed.

| Setting | Default | Section |
|---|---|---|
| `BALANCE_MAX_GAP_PCT` | `20` | 3 |
| `BALANCE_MIN_BYTES_PER_S` / `BALANCE_MIN_DISK_BYTES` | `1000000` / `1000000000` | 3 |
| `BALANCE_MAX_REPLICA_LAG` | `10000` | 5 |
| `SATURATION_MIN_IDLE` / `SATURATION_MAX_REQUEST_QUEUE` / `SATURATION_MAX_DISK_USED_PCT` | `0.3` / `250` / `75` | 4 |
| `PARTITION_SOFT_LIMIT` | `4000` | 4 |
| `ALLOW_REBALANCE` | `false` | 5 |
| `REBALANCE_TARGET_GAP_PCT` / `REBALANCE_MAX_MOVES` | `10` / `10` | 7 |
| `REBALANCE_COOLDOWN_S` / `REBALANCE_PLAN_TTL_S` | `1800` / `900` | 5 |
| `REBALANCE_THROTTLE_BYTES_PER_S` | `50000000` | 7 |
| `PROMETHEUS_RATE_WINDOW` | `5m` | 1 |

- How often the cron runs: `SCHEDULE` in `hermesCronJob/create-rebalance-job.sh` (15 min).
  Runs inside `REBALANCE_COOLDOWN_S` (30 min) stay silent, so a plan is applied at most every
  30 min while scale-up and data-move reports come every 15 min. What it may do: `hermesCronJob/kafka-auto-rebalance.prompt.md`.
- Logic (new dimension, different gap formula, new verdict): `kafka_mcp/balance.py`
  (`broker_queries`, `assess`) plus this file, plus `TOOLS.md` / the Hermes skill if result
  fields change. Rebuild the image.
- Different exporter rules (metric names): `broker_queries` / `partition_queries` in
  `kafka_mcp/balance.py`. `missing_metrics` in the tool results lists what had no data.
