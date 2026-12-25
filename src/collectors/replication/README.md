# Replication Collector

This collector tracks PostgreSQL replication metrics, compatible with [postgres_exporter](https://github.com/prometheus-community/postgres_exporter).

## Overview

The replication collector provides four sub-collectors:

1. **Replica Status** - Monitors standby/replica server metrics
2. **pg_stat_replication** - Tracks replication slots from primary perspective
3. **pg_replication_slots** - Monitors physical and logical replication slots
4. **pg_stat_replication_slots** - Tracks logical replication slot spill and stream statistics (PostgreSQL 14+)

## Metrics

### Replica Status (standby servers)

Compatible with `postgres_exporter` pg_replication namespace:

- `pg_replication_lag_seconds` - Replication lag behind primary in seconds: 0 while the
  standby streams and has replayed everything it received, otherwise the age of the last
  replayed transaction. A standby that is cut off from its primary, or that only restores
  archived WAL, therefore shows a growing lag, also when the primary is idle. There is no
  series while a standby has WAL left to replay, or cannot reach its primary, and has not
  replayed a transaction since it started: without a replay timestamp the lag is unknown. `pg_stat_replication_pg_wal_lsn_diff` on
  the primary shows it in bytes.
  The standby only knows what its sender tells it, so two cases still read 0: a cascading
  standby whose upstream is cut off (monitor every server of a cascade; the upstream shows
  the lag), and a sender that hangs, until `wal_receiver_timeout` ends the connection.
- `pg_replication_is_replica` - Whether server is replica (1) or primary (0)
- `pg_replication_last_replay_seconds` - Age of last transaction replay in seconds; no
  series on a standby that has not replayed a transaction yet. It keeps growing on a
  promoted server, so alert on it together with `pg_replication_is_replica == 1`

### pg_stat_replication (servers with standbys: a primary, or the upstream of a cascade)

Labels: `application_name`, `client_addr`, `state`, `slot_name` (empty without a slot) and
`pid` of the WAL sender. The `pid` keeps standbys with the same name and address apart, and
changes when a standby reconnects; aggregate it away in long-range queries, for example
`max without (pid) (...)`. `pg_stat_replication_slots` has only `application_name` and `state`.

- `pg_stat_replication_pg_current_wal_lsn_bytes` - WAL position of the scraped server in bytes: the
  current one on a primary, the last WAL received or replayed on a standby
- `pg_stat_replication_pg_wal_lsn_diff` - Lag in bytes between that position and the replica's replay LSN.
  No series when `replay_lsn` is unknown: for a client that does not replay, such as
  `pg_receivewal` or a base backup, and when the exporter role lacks `pg_monitor`
- `pg_stat_replication_reply_time` - Time since last reply from replica in seconds; no series
  before the first reply or without `pg_monitor`
- `pg_stat_replication_slots` - Number of replication connections by application and state

### pg_replication_slots

Labels: `slot_name`, `slot_type`, `database`

- `pg_replication_slots_pg_wal_lsn_diff` - WAL in bytes between the slot's `restart_lsn`
  and the server's current position. On a primary that position is
  `pg_current_wal_lsn()`. On a standby it is the last WAL it received by
  streaming or replayed, whichever is later, so it also covers a standby that restores
  archived WAL.
  A slot that has not reserved WAL yet reports 0. A slot invalidated by
  `max_slot_wal_keep_size` has no `restart_lsn` any more and no series here; its
  `pg_replication_slots_wal_status` is `lost`. A slot invalidated for another reason,
  such as `idle_replication_slot_timeout`, keeps its `restart_lsn`, so its lag series
  stays and keeps growing although its `pg_replication_slots_wal_status` is `lost`.
- `pg_replication_slots_active` - Whether slot is active (1) or inactive (0)
- `pg_replication_slots_wal_status` - 1 for the slot's current `wal_status`, which is an
  additional label: `reserved`, `extended`, `unreserved` or `lost`. There is no
  series for a slot that has not reserved WAL.

### pg_stat_replication_slots (PostgreSQL 14+)

Labels: `slot_name`

- `pg_stat_replication_slots_spill_txns_total` - Transactions spilled to disk while decoding logical changes
- `pg_stat_replication_slots_spill_count_total` - Times logical decoding changes were spilled to disk
- `pg_stat_replication_slots_spill_bytes_total` - Bytes spilled to disk while decoding logical changes
- `pg_stat_replication_slots_stream_txns_total` - Transactions streamed to the decoding output plugin
- `pg_stat_replication_slots_stream_count_total` - Times logical decoding changes were streamed to the output plugin
- `pg_stat_replication_slots_stream_bytes_total` - Bytes streamed to the decoding output plugin
- `pg_stat_replication_slots_total_txns_total` - Transactions decoded for logical replication
- `pg_stat_replication_slots_total_bytes_total` - Bytes decoded for logical replication

## Usage

Enable the replication collector:

```bash
pg_exporter --dsn postgresql://user@localhost/postgres --collector.replication
```

Or disable it if needed:

```bash
pg_exporter --dsn postgresql://user@localhost/postgres --no-collector.replication
```

## Example Queries

### Monitor replication lag on standby

```promql
pg_replication_lag_seconds > 10
  or (pg_replication_is_replica == 1 unless pg_replication_lag_seconds)
```

The second line catches a standby whose lag is unknown, for example one that never reached
its primary.

### Alert on high WAL lag between primary and replicas

```promql
# without the pid, a standby that keeps reconnecting does not restart the alert's `for`
max without (pid) (pg_stat_replication_pg_wal_lsn_diff) > 1073741824  # 1GB in bytes
```

### Check for inactive replication slots

```promql
pg_replication_slots_active == 0
```

### Monitor replication slot lag

```promql
pg_replication_slots_pg_wal_lsn_diff > 10737418240  # 10GB in bytes
```

### Alert on slots that lost their WAL, or are about to

```promql
pg_replication_slots_wal_status{wal_status=~"unreserved|lost"} == 1
```

### Monitor logical decoding spill volume

```promql
rate(pg_stat_replication_slots_spill_bytes_total[5m]) > 1048576
```

## PostgreSQL Version Compatibility

- Requires PostgreSQL 10.0+
- `pg_stat_replication_slots` metrics require PostgreSQL 14.0+ and are skipped with a one-time warning on older servers
- Uses modern WAL functions (`pg_current_wal_lsn`, `pg_wal_lsn_diff`)
- Works on both primary and standby servers
- Gracefully handles absence of replicas or replication slots

## Implementation Notes

- Compatible with postgres_exporter metric names and labels
- All metrics handle NULL values gracefully
- Concurrent collection safe
- Works whether server is primary or standby
- No metrics exported when no replicas/slots exist (avoids cardinality issues)
- `pg_stat_replication_slots` is cluster-wide and uses only the shared pool
