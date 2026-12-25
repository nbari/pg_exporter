# Diagnosing high CPU, blocking, and missing indexes

This guide explains how to use `pg_exporter` metrics to root-cause the three most
common "the database is oversaturated" scenarios — especially on instances that do
**not** use a connection pooler such as pgbouncer:

1. [High CPU usage](#1-high-cpu-usage)
2. [Blocking / lock contention](#2-blocking--lock-contention)
3. [Missing indexes](#3-missing-indexes)
4. [Connection saturation without pgbouncer](#4-connection-saturation-without-pgbouncer)
5. [Vacuum can't advance — who's pinning the xmin horizon](#5-vacuum-cant-advance--whos-pinning-the-xmin-horizon)
6. [Sequence exhaustion](#6-sequence-exhaustion)
7. [SLRU cache pressure](#7-slru-cache-pressure)
8. [Session churn, checksum failures, and logical slot spill](#8-session-churn-checksum-failures-and-logical-slot-spill)
9. [Temporary-file disk pressure](#9-temporary-file-disk-pressure)
10. [An absent series is not a zero](#10-an-absent-series-is-not-a-zero)

The matching Grafana panels ship in `grafana/dashboard.json` (rows **CPU Pressure**,
**Locks & Blocking**, and **Table Statistics**).

> All PromQL below assumes the dashboard variables `$job`, `$instance`, and
> `$database`. Drop those label filters if you query Prometheus directly.

## Drill-down quick reference (`just` recipes)

Metrics/panels alert you *that* there's a problem and *how bad*; these on-demand
queries show *which* session/query/table so you can act. Each honors `PG_HOST`/
`PG_PORT` (host or devcontainer) and its SQL lives in `scripts/`.

| Command | Shows | Pairs with panel |
| --- | --- | --- |
| `just blocking` | who is blocking whom (PID + query) | Longest Lock Wait / Blocked Sessions |
| `just on-cpu` | queries running on CPU right now | On-CPU Backends |
| `just long-running` | long-running + idle-in-transaction sessions | Long-Running Query Age / Idle in Transaction |
| `just seq-scans` | tables likely missing an index | Avg Rows per Seq Scan / Seq Scan Rate |
| `just connections` | connections by db/user/app/state | Connection Pool Utilization |
| `just bloat` | tables with the most dead tuples awaiting vacuum | Vacuum & Bloat Pressure |
| `just top-queries` | top queries by total exec time | Query Performance |

---

## 1. High CPU usage

PostgreSQL does not expose per-backend CPU%, so use two complementary proxies.

### On-CPU backends (the fastest signal)

`pg_stat_activity_on_cpu_backends` counts **active** client backends that are **not
waiting on anything** (`state = 'active' AND wait_event IS NULL`) — i.e. backends
actually burning CPU right now. Compare the total to the instance vCPU count:

```promql
sum(pg_stat_activity_on_cpu_backends{job="$job", instance="$instance", datname=~"$database"})
```

* Total **< vCPUs** → CPU has headroom; a slowdown is more likely I/O or locks.
* Total **>= vCPUs**, sustained → CPU saturation: the run queue is building and every
  query gets slower. Look for the queries below.

Requires `--collector.activity` (enabled by default).

### Which queries are on CPU right now (root cause)

The metric tells you *how many* backends are on CPU; to see *which* queries, drill
into PostgreSQL — run `just on-cpu` (uses
[`scripts/on-cpu-queries.sql`](../scripts/on-cpu-queries.sql)), or directly:

```sql
SELECT pid, datname, round(extract(epoch FROM now() - query_start), 1) AS running_s,
       left(query, 80) AS query
FROM pg_stat_activity
WHERE state = 'active' AND wait_event IS NULL
  AND backend_type = 'client backend' AND pid <> pg_backend_pid()
ORDER BY query_start;
```

Then act: `SELECT pg_cancel_backend(<pid>);` (gentle) or `pg_terminate_backend(<pid>)`,
or fix the cause (a missing index causing seq scans, an unbounded query, too much
concurrency without a pooler). As with blocking, PID/query text are intentionally not
exported as metrics — the panel is for alerting/trends, this query is the drill-down.

### Which queries burn the CPU (cumulative)

`pg_stat_statements` exposes `total_exec_time` — the best per-query CPU proxy.
Top consumers by recent execution time:

```promql
topk(10, rate(pg_stat_statements_total_exec_time_seconds{job="$job", instance="$instance"}[5m]))
```

### CPU-bound vs I/O-bound

A query with high execution time **and** a high cache-hit ratio is CPU-bound (it is
not waiting on disk). A low cache-hit ratio means it is I/O-bound instead:

```promql
pg_stat_statements_shared_blks_hit_total
/
clamp_min(pg_stat_statements_shared_blks_hit_total + pg_stat_statements_shared_blks_read_total, 1)
```

CPU-bound queries are usually fixed by a better plan (often a [missing
index](#3-missing-indexes)), less data scanned, or query rewriting. Requires
`--collector.statements`.

---

## 2. Blocking / lock contention

A few queries holding locks can stall the whole database. The `locks` collector
exposes who is blocked, who is blocking, and for how long.

| Metric | Meaning |
| --- | --- |
| `pg_blocked_sessions{datname}` | Sessions currently **waiting** on a lock held by another session. |
| `pg_blocking_sessions{datname}` | Distinct client sessions that are **blocking** at least one other session. Autovacuum workers and prepared transactions are not counted, so this can be 0 while sessions are blocked. |
| `pg_longest_blocked_seconds{datname}` | How long the longest-waiting blocked session has been waiting for its lock. |
| `pg_lock_waits{datname,mode}` | **Ungranted** locks by lock mode — shows *which* lock type is contended. |

These need `pg_monitor`. Without it PostgreSQL hides who is blocked, and no series looks the
same as nobody being blocked.

Quick triage:

```promql
# Are sessions stuck waiting on locks right now?
sum(pg_blocked_sessions{job="$job", instance="$instance", datname=~"$database"})

# How long has the worst one been waiting? (alert when this stays high)
max(pg_longest_blocked_seconds{job="$job", instance="$instance", datname=~"$database"})

# What kind of lock is contended? (e.g. AccessExclusiveLock from DDL, RowExclusiveLock from writes)
pg_lock_waits{job="$job", instance="$instance", datname=~"$database"}
```

Interpretation:

* `pg_blocked_sessions > 0` with a growing `pg_longest_blocked_seconds` → a long
  transaction (often **idle in transaction**, see §4) is holding a lock. Find it in
  `pg_stat_activity` and consider terminating it.
* A spike in `pg_lock_waits{mode="AccessExclusiveLock"}` → DDL (`ALTER TABLE`,
  `VACUUM FULL`, index builds) is blocking reads/writes. Schedule it in a window or
  use `CONCURRENTLY` variants.

### Who is blocking whom (root cause)

The metrics tell you *that* you're blocked and *how bad*; to find *who* (PID) and
*what* (query), drill into PostgreSQL — run `just blocking` (uses
[`scripts/blocking-tree.sql`](../scripts/blocking-tree.sql)), or directly:

```sql
SELECT blocked.pid  AS blocked_pid,  left(blocked.query, 50)  AS blocked_query,
       blocking.pid AS blocking_pid, left(blocking.query, 60) AS blocking_query,
       blocking.state AS blocking_state,
       round(extract(epoch FROM clock_timestamp() - w.waitstart))::int AS wait_s
FROM pg_stat_activity blocked
JOIN LATERAL unnest(pg_blocking_pids(blocked.pid)) AS bp(pid) ON true
JOIN pg_stat_activity blocking ON blocking.pid = bp.pid
LEFT JOIN LATERAL (
    -- the session's own wait, or that of one of its parallel workers
    SELECT min(l.waitstart) AS waitstart
    FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
    WHERE NOT l.granted AND blocked.pid IN (a.pid, a.leader_pid)
) w ON true
WHERE cardinality(pg_blocking_pids(blocked.pid)) > 0
ORDER BY wait_s DESC NULLS LAST;
```

Then act: `SELECT pg_terminate_backend(<blocking_pid>);`, or fix the root cause
(long/idle-in-transaction sessions, slow UPDATEs from a missing index, blocking DDL).
PID and query text are intentionally **not** exported as metrics (high cardinality);
the panels are for alerting/trends, this query is the on-demand drill-down.

Requires `--collector.locks`.

---

## 3. Missing indexes

Sequential scans on large tables waste CPU and I/O. The `stat` collector exports
per-table `pg_stat_user_tables_*` gauges (labels `datname`, `schemaname`, `relname`).
The exporter publishes these cumulative PostgreSQL counters as Prometheus **gauges**,
so use instant ratios for usage and `deriv(...[5m])` (the gauge-appropriate
per-second slope) for rates. For recent-window ratios, use non-negative
`delta(...[5m])` values and filter out tables with no matching activity. Avoid
`rate()`/`increase()` here — they are counter functions and Grafana will warn that
the metric is not a counter.

Use these three signals together — none proves a missing index on its own.

### 3.1 Average rows read per sequential scan

High values mean each sequential scan reads many rows — a strong "missing index" hint:

```promql
pg_stat_user_tables_seq_tup_read
/
clamp_min(pg_stat_user_tables_seq_scan, 1)
```

### 3.2 Index-usage ratio

`idx_scan / (idx_scan + seq_scan)`. A low ratio on a large, frequently-scanned table
suggests a missing or unused index (`1.0` = always index access):

```promql
pg_stat_user_tables_idx_scan
/
clamp_min(pg_stat_user_tables_idx_scan + pg_stat_user_tables_seq_scan, 1)
```

### 3.3 Large tables with a high sequential-scan rate

```promql
deriv(pg_stat_user_tables_seq_scan[5m])
and on (datname, schemaname, relname)
  pg_stat_user_tables_table_size_bytes > 1073741824
```

### 3.4 Buffer cache hit ratio (I/O pressure)

The `stat` collector also exports per-table block-I/O counters sourced from
`pg_statio_user_tables` (labels `datname`, `schemaname`, `relname`) as Prometheus
**gauges**. `*_blks_hit` counts blocks served from the shared-buffer cache; `*_blks_read`
counts blocks that had to be fetched from the OS/disk. A low ratio means the table is
I/O-bound and reinforces the "missing index" / cold-cache story above.

Heap (table) cache-hit ratio — `1.0` = everything served from cache:

```promql
pg_stat_user_tables_heap_blks_hit_total
/
clamp_min(pg_stat_user_tables_heap_blks_hit_total + pg_stat_user_tables_heap_blks_read_total, 1)
```

Index cache-hit ratio for the same table (low values mean the index itself is not
resident in shared buffers, so index scans require reads outside that cache). Rank
only tables with index I/O; otherwise idle tables appear as false 0% problems:

```promql
(
  clamp_min(delta(pg_stat_user_tables_idx_blks_hit_total[5m]), 0)
  /
  clamp_min(
    clamp_min(delta(pg_stat_user_tables_idx_blks_hit_total[5m]), 0)
    + clamp_min(delta(pg_stat_user_tables_idx_blks_read_total[5m]), 0),
    0.000000001
  )
)
and on (datname, schemaname, relname)
(
  clamp_min(delta(pg_stat_user_tables_idx_blks_hit_total[5m]), 0)
  + clamp_min(delta(pg_stat_user_tables_idx_blks_read_total[5m]), 0)
  > 0
)
```

The `index` collector exposes the equivalent cluster-wide index I/O via
`pg_index_idx_blks_hit_total` / `pg_index_idx_blks_read_total` (labelled by `datname`),
useful for a per-database rollup. TOAST and TOAST-index blocks are available too via
`pg_stat_user_tables_toast_blks_*` and `pg_stat_user_tables_tidx_blks_*`.

A persistently low heap or index hit ratio on a hot table points to memory pressure:
either `shared_buffers` is too small for the working set, or a missing/oversized index
is forcing extra reads. PostgreSQL block reads may still be served by the operating
system cache, so correlate the ratio with read volume and query latency. Pair this
with §3.1–§3.3 before acting.

### 3.5 HOT update ratio

HOT (heap-only tuple) updates avoid rewriting indexes when no indexed column changes
and the heap page has enough free space. Calculate the ratio only for tables with
recent updates:

```promql
(
  clamp_min(delta(pg_stat_user_tables_n_tup_hot_upd[5m]), 0)
  /
  clamp_min(delta(pg_stat_user_tables_n_tup_upd[5m]), 0.000000001)
)
and on (datname, schemaname, relname)
  clamp_min(delta(pg_stat_user_tables_n_tup_upd[5m]), 0) > 0
```

A persistently low ratio on a write-heavy table is a reason to check whether the
workload updates indexed columns and whether a lower `fillfactor` would leave enough
room for HOT updates. Some update patterns are not HOT-eligible, so a low ratio is
not automatically a configuration defect.

### 3.6 Index scan selectivity and size

Rows fetched per active index scan is a workload/selectivity signal:

```promql
(
  clamp_min(delta(pg_stat_user_tables_idx_tup_fetch[5m]), 0)
  /
  clamp_min(delta(pg_stat_user_tables_idx_scan[5m]), 0.000000001)
)
and on (datname, schemaname, relname)
  clamp_min(delta(pg_stat_user_tables_idx_scan[5m]), 0) > 0
```

High values can reveal broad range scans or low selectivity, but may be normal for
batch queries and bitmap scans. Confirm with `EXPLAIN (ANALYZE, BUFFERS)`.

Find the largest per-table index footprints with:

```promql
topk(15, pg_stat_user_tables_index_size_bytes)
```

Large indexes increase cache pressure and write/vacuum work, but size alone does not
mean bloat or justify dropping an index. Compare with table size, scan activity, and
the unused-index collector.

### 3.7 Stale planner statistics

Use the normalized autoanalyze threshold ratio instead of ranking absolute
`n_mod_since_analyze`, which unfairly favors large tables:

```promql
topk(10, pg_stat_user_tables_autoanalyze_threshold_ratio)
```

`1.0` means the effective per-table autoanalyze trigger has been reached; values above
`1.0` suggest planner statistics may be overdue. Pair it with:

```promql
topk(10, pg_stat_user_tables_last_autoanalyze_seconds_ago)
```

Tables that have never been autoanalyzed have no age series; use
`pg_stat_user_tables_never_autoanalyzed` to identify them.

### How to act

Identify the candidate table, then find the actual SQL in `pg_stat_statements` and
confirm with `EXPLAIN (ANALYZE, BUFFERS)` before creating an index. Prefer targeted
indexes matching real query predicates/joins/ordering; consider partial or composite
indexes. Be careful on **write-heavy** tables: every extra index adds
insert/update/delete cost, storage, WAL, and vacuum overhead.

Requires `--collector.stat`.

### 3.8 Cluster-wide I/O and shared-buffer pressure (`pg_stat_io`)

Per-table cache-hit ratios can stay high (98–99%) even while the instance is under real
memory pressure, because the working set churns through `shared_buffers` faster than the
ratio reveals. The `stat_io` collector exposes `pg_stat_io` (PostgreSQL 16+), which breaks
I/O down by `backend_type`, `object`, and `context` and makes that churn visible from
inside PostgreSQL — no host access required, so it works on RDS/Aurora.

**Evictions** are the most direct `shared_buffers`-pressure signal: a buffer had to be
evicted to make room for another block, meaning the working set no longer fits in cache.

```promql
sum(rate(pg_stat_io_evictions_total[5m])) by (backend_type)
```

**Storage latency from inside PostgreSQL** (requires `track_io_timing = on`; otherwise the
timing series stay at zero). Average read latency in seconds:

```promql
sum(rate(pg_stat_io_read_time_seconds_total[5m]))
/
(sum(rate(pg_stat_io_reads_total[5m])) > 0)
```

> **Note:** `track_io_timing` is **off by default**. The count, byte, and eviction metrics
> work out of the box, but every `pg_stat_io_*_time_seconds_total` series (and the
> dashboard's "Average Read Latency" / "Average Write & Fsync Latency" panels) stays flat at
> zero until you enable it: `ALTER SYSTEM SET track_io_timing = on; SELECT pg_reload_conf();`
> On managed services set the equivalent parameter (for example the RDS/Aurora parameter
> group). `pg_stat_io` itself is built-in on PostgreSQL 16+ and needs no extension.

**Throughput by backend type** separates client-backend I/O from `bgwriter`,
`checkpointer`, and `autovacuum` — a distinction `pg_stat_database.blks_read` lumps
together:

```promql
sum(rate(pg_stat_io_read_bytes_total[5m])) by (backend_type)
sum(rate(pg_stat_io_write_bytes_total[5m])) by (backend_type)
```

Sustained non-zero evictions on `client backend` / `normal` context alongside rising read
throughput is the classic "working set outgrew `shared_buffers`" pattern; correlate with
host/instance `FreeableMemory` before resizing.

Requires `--collector.stat_io` (PostgreSQL 16+). Byte totals are native on PostgreSQL 18+
and derived from `op_bytes` on 16/17; timing metrics require `track_io_timing` (and, for
WAL rows on 18+, `track_wal_io_timing`).

---

## 4. Connection saturation without pgbouncer

Without a pooler, applications open many direct connections. Each idle-in-transaction
connection can hold locks and amplify §2.

```promql
# Pool utilization (alert > 0.8)
pg_stat_activity_used_connections / clamp_min(pg_stat_activity_max_connections, 1)

# Idle-in-transaction connections (hold locks/snapshots; should be ~0)
sum(pg_stat_activity_idle_in_transaction{job="$job", instance="$instance", datname=~"$database"})
```

A rising utilization ratio plus idle-in-transaction connections is the classic
no-pooler failure mode: connections pile up, hold locks, block writers, and CPU climbs
as backends contend. The Grafana **Connection Analysis & Idle Age** and **Critical
Alerts** rows visualize this. Requires `--collector.activity`.

---

## 5. Vacuum can't advance — who's pinning the xmin horizon

Bloat that never shrinks and a transaction-ID age that keeps climbing usually mean
something is holding the **xmin horizon** back: VACUUM cannot remove dead tuples newer
than the oldest snapshot still considered "in use" anywhere in the cluster. The three
classic culprits are long-running/idle-in-transaction backends, orphaned prepared
(two-phase) transactions, and stale replication slots. The `vacuum` collector's
`blockers` sub-collector surfaces all three plus the single worst offender's identity, so
you know exactly what to terminate or drop.

For rewrite candidates, compare estimated excess bytes in **Repack Candidates**
with vacuum pressure in the dead-tuple panels. If heap estimates are sparse,
check **Relations Skipped by Bloat Estimation** and
`pg_bloat_stats_source{source="pg_stats"}`. With only `pg_monitor`, a database
using `pg_stats` typically lacks visible widths and null fractions for
application tables. An administrator can install the optional helper for that
database while keeping application tables private. See the
[bloat helper setup](../README.md#bloat-estimates-with-a-pg_monitor-only-role).

```promql
# Oldest xmin age (in transaction IDs) per holder type — compare to autovacuum_freeze_max_age
pg_xmin_horizon_age_xids{job="$job", instance="$instance"}

# The single worst offender per holder (application_name / prepared-xact gid / slot_name)
pg_xmin_horizon_holder_age_xids{job="$job", instance="$instance"}

# Orphaned prepared transactions (each one pins the horizon until committed/rolled back)
pg_prepared_xacts_count{job="$job", instance="$instance"}
pg_prepared_xacts_oldest_age_seconds{job="$job", instance="$instance"}
```

Act on the offender the `holder` label points to: `ROLLBACK PREPARED '<gid>'` for a
stuck prepared xact, `pg_terminate_backend(pid)` for a runaway backend, or
`pg_drop_replication_slot('<slot>')` for an abandoned slot. The Grafana **Vacuum Horizon
Blockers & Progress** row visualizes this alongside live `CREATE INDEX` / `ANALYZE`
progress (`pg_stat_progress_create_index`, `pg_stat_progress_analyze`) so you can watch a
maintenance operation drain the backlog. Requires `--collector.vacuum`.

---

## 6. Sequence exhaustion

An `int4` primary key backed by a sequence overflows at ~2.1 billion; when `nextval()`
hits `max_value` every insert fails. The failure is abrupt and total, so you want to be
warned with plenty of runway. The opt-in `sequences` collector reads `pg_sequences`
across every database and exports the consumed ratio — but **only** for sequences at or
above `--sequences.min-ratio` (default `0.5`), so healthy sequences add no cardinality.

```promql
# Sequences closest to exhaustion (already filtered to >= --sequences.min-ratio)
topk(20, pg_sequence_used_ratio{job="$job", instance="$instance", datname=~"$database"})

# Anything past 90% needs a migration to bigint before it overflows
count(pg_sequence_used_ratio{job="$job", instance="$instance"} >= 0.9) or vector(0)
```

The ratio is the share of the values the sequence can hand out that are gone, counted
in its direction of travel and in steps of its increment, so descending sequences are
measured too and `1` means that the next `nextval` fails. `cycle="true"` marks the
sequences that wrap around instead of failing. The
[collector's README](../src/collectors/sequences/README.md#metrics) lists what the ratio
cannot show, such as a sequence restarted at a new position and not used since.

A sequence the exporter role cannot read is not measured at all. `pg_monitor` does not
include that privilege, so check the grant before trusting an empty panel:

```promql
# Sequences without a used ratio because the role cannot read them
pg_sequences_unreadable{job="$job", instance="$instance"} > 0
```

The fix is to migrate the underlying column to `bigint` (or `ALTER SEQUENCE ... AS
bigint` where the column already allows it) well before the ratio reaches `1.0`. The
Grafana **Sequence Exhaustion** row ranks the hottest sequences. Requires
`--collector.sequences`.

---

## 7. SLRU cache pressure

PostgreSQL keeps several small fixed-size caches (SLRUs) for subtransactions, multixacts,
`NOTIFY`, commit timestamps, and more. Unlike `shared_buffers`, they are tiny and not
tunable, so a workload with deeply nested subtransactions (many `SAVEPOINT`s) or heavy
multixact use (lots of `SELECT ... FOR SHARE` / foreign-key contention) can thrash them
and stall — even while `shared_buffers` looks healthy. The opt-in `slru` collector exposes
`pg_stat_slru` (PostgreSQL 13+) so this otherwise-invisible pressure becomes measurable.

```promql
# Per-cache hit ratio — sustained low values on a specific `name` pinpoint the pressure
rate(pg_stat_slru_blks_hit_total{job="$job", instance="$instance"}[5m])
/
((
  rate(pg_stat_slru_blks_hit_total{job="$job", instance="$instance"}[5m])
  + rate(pg_stat_slru_blks_read_total{job="$job", instance="$instance"}[5m])) > 0)

# Disk reads per cache — the direct thrash signal
rate(pg_stat_slru_blks_read_total{job="$job", instance="$instance"}[5m])
```

A hot `Subtransaction` cache usually means an application pattern with thousands of
subtransactions per transaction; a hot `MultiXact*` cache points to row-lock/FK
contention. The Grafana **SLRU Cache** row breaks all of this down by cache area.
Requires `--collector.slru` (PostgreSQL 13+; older servers are a graceful no-op).

---

## 8. Session churn, checksum failures, and logical slot spill

These signals come "for free" once the relevant collector is enabled and are worth
watching as always-on canaries.

**Session churn** (`database` collector, PostgreSQL 14+) turns `pg_stat_database` session
counters into rates. A spike in abandoned/fatal/killed sessions is an early sign of client
disconnect storms, backend crashes, or operator terminations:

```promql
rate(pg_stat_database_sessions_abandoned_total{job="$job", instance="$instance", datname=~"$database"}[5m])
rate(pg_stat_database_sessions_fatal_total{job="$job", instance="$instance", datname=~"$database"}[5m])
```

**Checksum failures** (`database` collector, PostgreSQL 12+, requires data checksums) are
a corruption canary — **any** non-zero value is an incident:

```promql
pg_stat_database_checksum_failures_total{job="$job", instance="$instance", datname=~"$database"} > 0
```

> **Caveat — a green `0` is not proof of integrity.** When data checksums are *disabled*
> (`data_checksums = off`), PostgreSQL never verifies page checksums, so `checksum_failures`
> is `NULL` (exported as `0`) and this canary can never fire. Data checksums are a cluster-wide,
> `initdb`-time setting — **enabled by default only on PostgreSQL 18+**; clusters initialized on
> older versions and upgraded in place are commonly `off` and must be converted offline with
> `pg_checksums --enable`. Confirm the cluster is actually protected with the
> `pg_settings_data_checksums` metric (the **Data Checksums** tile, `1` = on / `0` = off) before
> trusting a green failure count:
>
> ```promql
> pg_settings_data_checksums{job="$job", instance="$instance"} == 0
> ```

**Logical slot spill** (`replication` collector, PostgreSQL 14+) shows when logical
decoding spills transactions to disk because `logical_decoding_work_mem` is too small —
sustained spill hurts replication throughput:

```promql
rate(pg_stat_replication_slots_spill_bytes_total{job="$job", instance="$instance"}[5m])
```

**Lost and abandoned replication slots** (`replication` collector): the consumer of a `lost`
slot cannot resume, and a standby may have to be rebuilt. `unreserved` is the last warning
before that, and can be too short for a scrape to see:

```promql
pg_replication_slots_wal_status{job="$job", instance="$instance", wal_status=~"unreserved|lost"} == 1
```

`max_slot_wal_keep_size` is unlimited by default. A slot that nobody uses is then never lost;
it keeps WAL until the disk is full. Alert on the retained WAL as well, with a limit that
suits the disk (here 50 GiB):

```promql
pg_replication_slots_pg_wal_lsn_diff{job="$job", instance="$instance"} > 50 * 1024^3
```

Session-churn panels appear in the Grafana **Connection Analysis & Idle Age** row and the
data-checksum panels (status, failures over time, last-failure age) in the **Critical Alerts**
row, immediately after **Active vs Idle Connections**; slot spill, slot status and
retained WAL appear in the **Replication** row. Requires `--collector.database` and `--collector.replication`
respectively.

---

## 9. Temporary-file disk pressure

PostgreSQL writes sorts, hash joins, materialized CTEs and large cursors that exceed
`work_mem` into a `pgsql_tmp` directory inside the data volume. A single bad plan — a
missing index, a stale statistic, an accidental cross join — can turn that into hundreds
of gigabytes and fill the volume, which takes the whole cluster down.

### Why the cumulative counters are not enough

`pg_stat_database_temp_bytes` and `pg_stat_statements_temp_blks_written_total` are
**cumulative** and only updated when a statement *finishes*. A query that has been
spilling for twenty minutes and is still running contributes **nothing** to either. That
is precisely the incident shape you need to catch: by the time the counters move, the
volume is already full.

The opt-in `temp` collector reads `pg_ls_tmpdir()` (PostgreSQL 12+) and reports what is on
disk *right now*:

```promql
# Bytes currently held by temporary files, per tablespace
pg_temp_files_current_bytes{job="$job", instance="$instance"}

# How many files, and how old the oldest one is
pg_temp_files_current_count{job="$job", instance="$instance"}
pg_temp_files_oldest_age_seconds{job="$job", instance="$instance"}
```

Enable it with `--collector.temp`. The function is restricted to superusers and members of
`pg_monitor`, so grant the role first:

```sql
GRANT pg_monitor TO <exporter role>;
```

Without the privilege the collector warns once and exports nothing; it never fails the
scrape or takes `pg_up` down.

### Alerting

The most useful alert is on *growth*, because it converts directly into time-to-failure:

```promql
# Sustained growth: >100 MB/s of new temp files for 5 minutes
deriv(pg_temp_files_current_bytes{job="$job", instance="$instance"}[5m]) > 100e6

# Large absolute footprint (tune to your volume size)
pg_temp_files_current_bytes{job="$job", instance="$instance"} > 100e9

# A single statement has been spilling for over 30 minutes
pg_temp_files_oldest_age_seconds{job="$job", instance="$instance"} > 1800
```

> **PostgreSQL cannot report free space on the volume.** These gauges tell you how much
> temp data exists, not how much room is left. On managed services correlate them with the
> provider metric — on RDS/Aurora that is `FreeStorageSpace`. Dividing free space by the
> `deriv()` expression above gives an estimated time to exhaustion.

### Finding the responsible query

The temp gauges deliberately carry **only** a `tablespace` label — no filename, PID or
query text — because a spilling query creates one file per parallel worker and per spill
batch, which would make the series count unbounded. To attribute the spill:

```promql
# Which database, once the statement finished (cumulative)
rate(pg_stat_database_temp_bytes{job="$job", instance="$instance", datname=~"$database"}[5m])

# Which statement, in bytes (temp blocks x block size)
rate(postgres_pg_stat_statements_temp_blks_written_total{job="$job", instance="$instance"}[5m])
  * on(instance, job) group_left() pg_settings_block_size_bytes{job="$job", instance="$instance"}
```

The `statements` collector selects the **deduplicated union** of the top N by
`total_exec_time`, `temp_blks_written`, `calls`, `mean_exec_time` and `wal_bytes`, so a heavy
spiller that is not one of the slowest queries still appears (at most
`5 x --statements.top-n` series per metric).

For live attribution, set `log_temp_files` to a few megabytes: PostgreSQL then logs every
temporary file larger than the threshold together with the statement that created it.
That is the cheapest way to name the query, and it is off by default:

```promql
# -1 = disabled (default), 0 = log every temp file, otherwise a byte threshold
pg_settings_log_temp_files_bytes{job="$job", instance="$instance"}
```

### The safeguards

```promql
pg_settings_temp_file_limit_bytes{job="$job", instance="$instance"}   # -1 = unlimited
pg_settings_log_temp_files_bytes{job="$job", instance="$instance"}    # -1 = disabled
pg_settings_block_size_bytes{job="$job", instance="$instance"}
```

> **`temp_file_limit` is per PostgreSQL process, not per cluster or per query.** Every
> parallel worker and every concurrent session may consume the full limit, so the total
> footprint is *not* bounded by this value: a query with 8 parallel workers can use
> 9 x `temp_file_limit`. It also only applies to temporary *files*, not temporary tables.
> Setting it aborts offending statements with `ERROR: temporary file size exceeds
> temp_file_limit`, which is usually preferable to filling the volume.
>
> The exporter reports the effective value **for its own connection**. `ALTER DATABASE`,
> `ALTER ROLE` and per-session `SET` overrides mean other backends may run with a
> different limit; treat the metric as the cluster default, not a guarantee.

Everything above is plotted in the Grafana **Temp Disk Pressure** row. Requires
`--collector.temp` (plus `--collector.database` and `--collector.statements` for the
attribution panels).

---

## 10. An absent series is not a zero

A collector can succeed while publishing nothing: the view belongs to a newer PostgreSQL,
the extension is not installed, the role lacks a privilege, the certificate file is not
readable from where the exporter runs. In that case `pg_exporter` **removes** the affected
series rather than leaving the last value on display or substituting a zero.

That is deliberate. A zero is a claim, and for several metrics it is a false one:

| Zeroed value | What it would assert | Truth |
| --- | --- | --- |
| `pg_ssl_enabled 0` | TLS is disabled | the setting could not be read |
| `pg_ssl_certificate_valid 0` | the certificate is invalid | the file could not be read |
| `pg_ssl_certificate_expiry_seconds 0` | it expires now | unknown |
| `pg_stat_checkpointer_timed_total 0` | no checkpoint has ever run | the view needs PostgreSQL 17 |
| `pg_last_checkpoint_age_seconds 0` | a checkpoint just completed | `pg_control_checkpoint()` is unavailable |
| `pg_replication_lag_seconds 0` | the standby is caught up | it never reached its primary, or has replayed nothing yet |
| `pg_stat_archiver_last_archived_age_seconds 0` | WAL was archived a moment ago | nothing has ever been archived |

The archiver row is the one most installations will notice. With `archive_mode = off` — the
default — `last_archived_time` is NULL forever, so `pg_stat_archiver_last_archived_age_seconds`
is now **absent** rather than sitting at `0`. That `0` was the dangerous reading: it said
"archived a moment ago" about a cluster that had never archived at all, so an
`age > threshold` alert could never fire and a dashboard looked healthy. If you alert on
archive age, pair it with `absent()` as below.

### A gap and a 503 mean different things

Only **known absence** removes a series: the view, function or setting does not exist here,
or the role may not read it. A *genuine* failure — a dropped connection, a statement
timeout, an unexpected error — is not treated as absence. It fails that one scrape with a
503 and **preserves registry state**, so the retained values are not deleted.

Be precise about what that does and does not buy you. The errored scrape publishes no metric
samples — it returns 503 with an error-only body, `# Error collecting metrics: ...`, which is
worth reading because it names the collector that failed — so that interval has no sample
regardless. What preservation gives you is that the series *resumes* on the next successful
scrape instead of having been cleared. A single failed scrape therefore reads as a
one-interval gap, not as a series that ended.

So when you see a persistent gap, look for a version difference or a missing `GRANT`. When
you see a 503 on `/metrics`, look for a fault.

### Guard threshold alerts with `absent()`

The consequence for alerting is that **a threshold alert goes quiet instead of firing**,
because there is no value left to compare. Pair any such rule with `absent()`:

```promql
# Expiring soon OR no longer reported — both need attention
pg_ssl_certificate_expiry_seconds < 7 * 24 * 3600
  or absent(pg_ssl_certificate_expiry_seconds)

# Distinguish "TLS is off" from "we cannot tell"
pg_ssl_enabled == 0 or absent(pg_ssl_enabled)

# Checkpoint age stopped being reported at all
absent(pg_last_checkpoint_age_seconds)
```

Rate and delta expressions need no change: `rate()` over a series that disappears and
later returns is handled by Prometheus staleness, whereas a counter that was zeroed and
then restored to its true value would have produced a fabricated spike.

If a panel shows a gap where it used to show a flat zero, the flat zero was the bug. Check
the exporter log — every skip that is a configuration problem rather than a version
difference warns once, naming the missing grant or setting.
