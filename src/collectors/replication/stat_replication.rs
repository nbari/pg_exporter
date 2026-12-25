use crate::collectors::{Collected, Collector, i64_to_f64};
use anyhow::Result;
use futures::future::BoxFuture;
use prometheus::{GaugeVec, Opts, Registry};
use sqlx::{PgPool, Row};
use std::collections::{HashMap, HashSet};
use tracing::{debug, info_span, instrument};
use tracing_futures::Instrument as _;

/// Tracks `pg_stat_replication` metrics for primary servers
/// Compatible with `postgres_exporter`'s `pg_stat_replication` namespace
///
/// Metrics (all with labels: `application_name`, `client_addr`, `state`, `slot_name`, `pid`):
/// - `pg_stat_replication_pg_current_wal_lsn_bytes`
/// - `pg_stat_replication_pg_wal_lsn_diff`
/// - `pg_stat_replication_reply_time`
///
/// Additional metrics:
/// - `pg_stat_replication_slots` (count of replication slots by `application_name` and `state`)
#[derive(Clone)]
pub struct StatReplicationCollector {
    current_wal_lsn_bytes: GaugeVec,
    wal_lsn_diff: GaugeVec,
    reply_time: GaugeVec,
    slots: GaugeVec,
}

impl Default for StatReplicationCollector {
    fn default() -> Self {
        Self::new()
    }
}

impl StatReplicationCollector {
    /// Creates a new `StatReplicationSubCollector`
    ///
    /// # Panics
    ///
    /// Panics if metric creation fails (should never happen with valid metric names)
    #[must_use]
    #[allow(clippy::expect_used)]
    pub fn new() -> Self {
        // `pid` tells two standbys apart that share a name and an address. Without it the
        // rows overwrote each other, and one caught-up standby hid one that lags.
        let labels = &["application_name", "client_addr", "state", "slot_name", "pid"];

        let current_wal_lsn_bytes = GaugeVec::new(
            Opts::new(
                "pg_stat_replication_pg_current_wal_lsn_bytes",
                "Current WAL position of the scraped server in bytes; on a standby, what it received or replayed",
            ),
            labels,
        )
        .expect("Failed to create pg_stat_replication_pg_current_wal_lsn_bytes");

        let wal_lsn_diff = GaugeVec::new(
            Opts::new(
                "pg_stat_replication_pg_wal_lsn_diff",
                "Lag in bytes between the WAL position of the scraped server and the replay LSN of the replica",
            ),
            labels,
        )
        .expect("Failed to create pg_stat_replication_pg_wal_lsn_diff");

        let reply_time = GaugeVec::new(
            Opts::new(
                "pg_stat_replication_reply_time",
                "Time since last reply from replica in seconds",
            ),
            labels,
        )
        .expect("Failed to create pg_stat_replication_reply_time");

        let slots = GaugeVec::new(
            Opts::new(
                "pg_stat_replication_slots",
                "Number of replication slots by application and state",
            ),
            &["application_name", "state"],
        )
        .expect("Failed to create pg_stat_replication_slots");

        Self {
            current_wal_lsn_bytes,
            wal_lsn_diff,
            reply_time,
            slots,
        }
    }
}

impl Collector for StatReplicationCollector {
    fn name(&self) -> &'static str {
        "stat_replication"
    }

    #[instrument(
        skip(self, registry),
        level = "info",
        err,
        fields(collector = "stat_replication")
    )]
    fn register_metrics(&self, registry: &Registry) -> Result<()> {
        registry.register(Box::new(self.current_wal_lsn_bytes.clone()))?;
        registry.register(Box::new(self.wal_lsn_diff.clone()))?;
        registry.register(Box::new(self.reply_time.clone()))?;
        registry.register(Box::new(self.slots.clone()))?;
        Ok(())
    }

    #[instrument(
        skip(self, pool),
        level = "info",
        err,
        fields(collector="stat_replication", otel.kind="internal")
    )]
    fn collect_once<'a>(&'a self, pool: &'a PgPool) -> BoxFuture<'a, Result<Collected>> {
        Box::pin(async move {
            let query_span = info_span!(
                "db.query",
                otel.kind = "client",
                db.system = "postgresql",
                db.operation = "SELECT",
                db.statement = "SELECT * FROM pg_stat_replication with WAL metrics",
                db.sql.table = "pg_stat_replication"
            );

            // Compatible with postgres_exporter for PG >= 10. On a standby, the position is what
            // it can send on: what it received, or replayed from the archive.
            let rows = sqlx::query(
                r"
                SELECT
                    r.application_name,
                    COALESCE(r.client_addr::text, '') AS client_addr,
                    r.state,
                    COALESCE(s.slot_name::text, '') AS slot_name,
                    COALESCE(r.pid::text, '') AS pid,
                    (CASE pg_is_in_recovery() 
                        WHEN 't' THEN GREATEST(pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn()) 
                        ELSE pg_current_wal_lsn() 
                    END) AS pg_current_wal_lsn,
                    (CASE pg_is_in_recovery() 
                        WHEN 't' THEN pg_wal_lsn_diff(GREATEST(pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn()), pg_lsn('0/0'))::float 
                        ELSE pg_wal_lsn_diff(pg_current_wal_lsn(), pg_lsn('0/0'))::float 
                    END) AS pg_current_wal_lsn_bytes,
                    (CASE pg_is_in_recovery() 
                        WHEN 't' THEN pg_wal_lsn_diff(GREATEST(pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn()), r.replay_lsn)::float 
                        ELSE pg_wal_lsn_diff(pg_current_wal_lsn(), r.replay_lsn)::float 
                    END) AS pg_wal_lsn_diff,
                    EXTRACT(EPOCH FROM (now() - r.reply_time))::double precision AS reply_time_seconds
                FROM pg_stat_replication r
                LEFT JOIN pg_replication_slots s ON s.active_pid = r.pid
                ",
            )
            .fetch_all(pool)
            .instrument(query_span)
            .await?;

            // Reset all metrics
            self.current_wal_lsn_bytes.reset();
            self.wal_lsn_diff.reset();
            self.reply_time.reset();
            self.slots.reset();

            // Connections by application and state. A connection that holds several temporary
            // slots has a row for each of them, and still counts once.
            let mut connections: HashMap<(String, String), HashSet<String>> = HashMap::new();

            for row in &rows {
                let app_name: String = row.try_get("application_name").unwrap_or_default();
                let client_addr: String = row.try_get("client_addr").unwrap_or_default();
                let state: String = row.try_get("state").unwrap_or_default();
                let slot_name: String = row.try_get("slot_name")?;
                let pid: String = row.try_get("pid")?;
                let labels = [&app_name, &client_addr, &state, &slot_name, &pid];

                // NULL is "unknown", and is left out: as 0 it would read as "caught up" or
                // "replied just now". `replay_lsn` is NULL for a client that does not replay
                // (`pg_receivewal`, a base backup), `reply_time` until the first reply, and
                // both for a role that may not read the statistics of other users. A decode
                // failure is an error for the same reason.
                let current_wal_bytes: Option<f64> = row.try_get("pg_current_wal_lsn_bytes")?;
                let lsn_diff: Option<f64> = row.try_get("pg_wal_lsn_diff")?;
                let reply_time: Option<f64> = row.try_get("reply_time_seconds")?;

                for (metric, value) in [
                    (&self.current_wal_lsn_bytes, current_wal_bytes),
                    (&self.wal_lsn_diff, lsn_diff),
                    (&self.reply_time, reply_time),
                ] {
                    if let Some(value) = value {
                        metric.with_label_values(&labels).set(value);
                    }
                }

                connections
                    .entry((app_name.clone(), state.clone()))
                    .or_default()
                    .insert(pid.clone());

                debug!(
                    application_name = %app_name,
                    client_addr = %client_addr,
                    state = %state,
                    slot_name = %slot_name,
                    pid = %pid,
                    wal_lsn_diff = ?lsn_diff,
                    reply_time_seconds = ?reply_time,
                    "collected pg_stat_replication metric"
                );
            }

            // Set slot counts
            for ((app_name, state), pids) in connections {
                self.slots
                    .with_label_values(&[&app_name, &state])
                    .set(i64_to_f64(i64::try_from(pids.len()).unwrap_or(i64::MAX)));
            }

            debug!(
                replication_slots = rows.len(),
                "collected stat_replication metrics"
            );

            Ok(Collected::Fresh)
        })
    }

    /// Removes every labeled series this collector owns.
    fn reset_metrics(&self) {
        self.current_wal_lsn_bytes.reset();
        self.wal_lsn_diff.reset();
        self.reply_time.reset();
        self.slots.reset();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_stat_replication_collector_name() {
        let collector = StatReplicationCollector::new();
        assert_eq!(collector.name(), "stat_replication");
    }

    #[test]
    #[allow(clippy::expect_used)]
    fn test_stat_replication_collector_registers_without_error() {
        let collector = StatReplicationCollector::new();
        let registry = Registry::new();
        assert!(collector.register_metrics(&registry).is_ok());
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn test_stat_replication_collector_on_primary() {
        let database_url = std::env::var("DATABASE_URL").unwrap_or_else(|_| String::new());

        if database_url.is_empty() {
            eprintln!("Skipping test: DATABASE_URL not set");
            return;
        }

        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&database_url)
            .await
            .expect("Failed to connect to test database");

        let collector = StatReplicationCollector::new();
        let result = collector.collect(&pool).await;

        // Should succeed even if there are no replicas
        assert!(result.is_ok(), "Collection failed: {:?}", result.err());
    }
}
