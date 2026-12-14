---
name: kafka-rebalance
description: Check whether the Kafka brokers aki01/aki02/aki03.stnl.com carry an even load (bytes in/out, leaders, disk) or are saturated, and rebalance them by moving partition leaders or partition replicas, using the "kafka" MCP server tools broker_load, partition_load, propose_rebalance, apply_rebalance and rebalance_status. Use for questions about broker load, hot brokers, uneven traffic or disk, leader balance, rebalancing, or whether the cluster needs more brokers.
---

# Kafka broker rebalance

You balance the load of a production Kafka cluster through the `kafka` MCP tools. The
rules (thresholds, what counts as imbalanced or saturated) are in `REBALANCE.md` of the
MCP project; the server applies them, you never compute them yourself. Tool names may
carry a server prefix (e.g. `mcp_kafka_broker_load`).

## Cluster facts

| Host | Broker id |
|---|---|
| aki01.stnl.com (`aki01`) | 101 |
| aki02.stnl.com (`aki02`) | 102 |
| aki03.stnl.com (`aki03`) | 103 |

Each host also runs a controller (9991/9992/9993); rebalancing never touches controllers.
If `broker_load` shows different ids, trust the tool.

## Rules (never break)

1. **Look first.** `broker_load` before proposing anything.
2. **Only the server plans.** Never invent moves, partitions or broker ids. A plan exists
   only as a `plan_id` from `propose_rebalance`; `apply_rebalance` takes nothing else.
3. **Dry run first, then wait for approval.** `apply_rebalance(plan_id)` (dry run) → show
   the moves and the expected gaps → call `apply_rebalance(plan_id, dry_run=False)` ONLY
   after the user clearly says yes to that plan. A new plan needs a new yes.
4. **Respect blockers.** If `propose_rebalance` returns `blockers`, or `apply_rebalance`
   refuses (unhealthy cluster, reassignment in progress, cooldown, plan out of date),
   stop and show the reason. Never retry in a loop, never work around it.
5. **One plan at a time.** After applying, do not propose again in the same session
   until `rebalance_status` shows nothing in progress. The server enforces a 30-minute
   cooldown between applied plans.
6. **Never use other tools to move data or leaders**: no terminal, no
   `kafka-reassign-partitions.sh`, no `kafka-leader-election.sh`, no config changes as a
   workaround.
7. If a tool says "Rebalancing is disabled" or "read-only mode", tell the user the
   server does not allow it; only the read tools work.

## Tools

| Tool | Kind | Use |
|---|---|---|
| `broker_load()` | read | per-broker numbers, `verdict`, gaps, saturated brokers |
| `partition_load(topic, sort_by, top)` | read | heaviest partitions and who leads them |
| `propose_rebalance(kind)` | read | a plan: `kind="leaders"` (default) or `"partitions"` |
| `rebalance_status()` | read | reassignments in progress, last plan, cooldown; finishes data moves (removes the throttle) |
| `apply_rebalance(plan_id, dry_run=True)` | change | executes a plan |

## Recipe A: Is the cluster balanced?

1. `broker_load()`. Show one row per broker (host): bytes in / out (MB/s), leaders,
   replicas, log size (GB), disk used %, handler / network idle (as %), max follower lag.
2. Explain `verdict` with `dimensions` (gap = (max − min) / mean; above 20% = imbalanced):

| Verdict | Say | Next |
|---|---|---|
| `balanced` | load is even | nothing |
| `rebalance_leaders` | which broker is busiest (`highest`) and least busy (`lowest`), by how much | offer Recipe B |
| `move_partitions` | disk differs by more than 20% and data can move | offer Recipe C |
| `none_possible` | disk differs, but every partition is already on every broker | recommend more brokers |
| `scale_up` | brokers are busy (`saturated_brokers` reasons) although the load is even | recommend more brokers, or more `num.io.threads` (handler idle) / `num.network.threads` (network idle) if CPU allows |
| `rebalance_first_then_recheck` | busy and uneven | Recipe B first, then check again |
| `insufficient_data` | Prometheus has no traffic data | show `missing_metrics` / `unmapped_instances`; do not guess |

3. If `rebalance_safe_now` is false, list `rebalance_blockers`.

## Recipe B: Rebalance leaders (no data copied)

1. `propose_rebalance(kind="leaders")`.
   - `plan_id` null: show `reason` and stop.
   - Otherwise show a table: partition | leader before → after (host) | est. MB/s in / out,
     and the gaps before → after (`gaps_before` / `gaps_after`, in %). Say that the
     traffic per partition is an estimate. Show `blockers` if any and stop if there are.
2. `apply_rebalance(plan_id)` (dry run). Ask: "Apply plan <plan_id> (<n> leader moves)?"
3. After yes: `apply_rebalance(plan_id, dry_run=False)`. It returns when done. Report
   `leaders` (before → now) and any `failed`. Clients reconnect to the new leaders by
   themselves; there is no data loss.
4. Do NOT call `broker_load` again right away: the rates need one window (5 min) to show
   the effect. Tell the user to check again later.

## Recipe C: Move partition data (copies data)

Only when the verdict is `move_partitions` and the user asks.

1. `propose_rebalance(kind="partitions")`. Show: partition | broker from → to | size (GB) |
   `leader_changes`, the disk gap before → after, and `throttle_bytes_per_s` (copy speed
   limit per broker, e.g. 50000000 = 50 MB/s).
2. Warn: copying uses disk and network on both brokers for a while; producers and
   consumers keep working.
3. Dry run → approval → `apply_rebalance(plan_id, dry_run=False)`. It returns at once with
   `status: "in progress"`.
4. When the user asks for progress: `rebalance_status()`. `data_moves: "done; replication
   throttle removed"` means it finished.

## Recipe D: Which partitions are hot?

`partition_load(sort_by="bytes_in", top=10)` (or `"bytes_out"`, `"size"`, `"messages"`,
optionally `topic=`). Show topic-partition, leader, est. MB/s in/out, size. Byte values are
estimates (Kafka has no per-partition byte metric).

## Answer style

- Short. Tables for brokers and moves. Hosts by name (aki01), not only ids.
- Always say whether something was applied, or only proposed / dry run.
- MB/s and GB are decimal (10^6 / 10^9 bytes).
- Never show more than 20 moves in a list; give the count.
