use crate::collectors::{Collected, Collector, NO_LABELS};
use anyhow::Result;
use futures::future::BoxFuture;
use prometheus::{Gauge, GaugeVec, Opts, Registry};
use sqlx::{PgPool, Row};
use tracing::{debug, info_span, instrument};
use tracing_futures::Instrument as _;

/// Tracks replication metrics for standby/replica servers
/// Compatible with `postgres_exporter`'s `pg_replication` namespace
///
/// Metrics:
/// - `pg_replication_lag_seconds` (`Gauge`)
/// - `pg_replication_is_replica` (`Gauge`)
/// - `pg_replication_last_replay_seconds` (`Gauge`)
///
/// The two ages are zero-label vectors so that they can be **absent**: a standby that has
/// not replayed a transaction yet has no replay timestamp to measure from.
#[derive(Clone)]
pub struct ReplicaCollector {
    lag_seconds: GaugeVec,
    is_replica: Gauge,
    last_replay_seconds: GaugeVec,
}

impl Default for ReplicaCollector {
    fn default() -> Self {
        Self::new()
    }
}

impl ReplicaCollector {
    /// Creates a new `ReplicaSubCollector`
    ///
    /// # Panics
    ///
    /// Panics if metric creation fails (should never happen with valid metric names)
    #[must_use]
    #[allow(clippy::expect_used)]
    pub fn new() -> Self {
        let lag_seconds = GaugeVec::new(Opts::new(
            "pg_replication_lag_seconds",
            "Replication lag behind primary in seconds",
        ), &NO_LABELS)
        .expect("Failed to create pg_replication_lag_seconds");

        let is_replica = Gauge::with_opts(Opts::new(
            "pg_replication_is_replica",
            "Indicates if the server is a replica (1) or primary (0)",
        ))
        .expect("Failed to create pg_replication_is_replica");

        let last_replay_seconds = GaugeVec::new(Opts::new(
            "pg_replication_last_replay_seconds",
            "Age of last transaction replay in seconds",
        ), &NO_LABELS)
        .expect("Failed to create pg_replication_last_replay_seconds");

        Self {
            lag_seconds,
            is_replica,
            last_replay_seconds,
        }
    }
}

impl Collector for ReplicaCollector {
    fn name(&self) -> &'static str {
        "replication_replica"
    }

    #[instrument(
        skip(self, registry),
        level = "info",
        err,
        fields(collector = "replication_replica")
    )]
    fn register_metrics(&self, registry: &Registry) -> Result<()> {
        registry.register(Box::new(self.lag_seconds.clone()))?;
        registry.register(Box::new(self.is_replica.clone()))?;
        registry.register(Box::new(self.last_replay_seconds.clone()))?;
        Ok(())
    }

    #[instrument(
        skip(self, pool),
        level = "info",
        err,
        fields(collector="replication_replica", otel.kind="internal")
    )]
    fn collect_once<'a>(&'a self, pool: &'a PgPool) -> BoxFuture<'a, Result<Collected>> {
        Box::pin(async move {
            let query_span = info_span!(
                "db.query",
                otel.kind = "client",
                db.system = "postgresql",
                db.operation = "SELECT",
                db.statement = "SELECT replication lag and replica status",
                db.sql.table = "pg_is_in_recovery, pg_last_wal_receive_lsn, pg_last_wal_replay_lsn, pg_last_xact_replay_timestamp, pg_stat_wal_receiver"
            );

            // Differs from postgres_exporter where that would report a lag of 0 for a
            // standby that is, or may be, behind:
            // - Having replayed everything it received only means "caught up" while the
            //   standby still receives. One that is cut off from its primary has replayed
            //   everything too, so without a streaming WAL receiver the lag is the age of
            //   the last replayed transaction. `status` is NULL for a role without
            //   `pg_monitor`; the receiver process is there, so that counts as streaming.
            // - `GREATEST` ignores NULL, so a standby without a replay timestamp needs the
            //   `CASE` to answer NULL.
            // - A restarted WAL receiver starts at the beginning of a segment, so for a while
            //   the receive LSN is behind the replay LSN, whether the standby is caught up or
            //   not. `latest_end_lsn`, the position the sender announced, tells them apart.
            let row = sqlx::query(
                r"
                SELECT
                    CASE
                        WHEN NOT pg_is_in_recovery() THEN 0::double precision
                        WHEN EXISTS (
                            SELECT 1
                            FROM pg_stat_wal_receiver
                            WHERE COALESCE(status, 'streaming') = 'streaming'
                              AND pg_last_wal_replay_lsn()
                                  >= GREATEST(pg_last_wal_receive_lsn(), latest_end_lsn)
                        ) THEN 0::double precision
                        WHEN pg_last_xact_replay_timestamp() IS NULL THEN NULL
                        ELSE GREATEST(
                            0::double precision,
                            EXTRACT(EPOCH FROM (now() - pg_last_xact_replay_timestamp()))::double precision
                        )
                    END AS lag,
                    CASE
                        WHEN pg_is_in_recovery() THEN 1
                        ELSE 0
                    END AS is_replica,
                    CASE
                        WHEN pg_is_in_recovery() AND pg_last_xact_replay_timestamp() IS NULL THEN NULL
                        ELSE GREATEST(
                            0::double precision,
                            EXTRACT(EPOCH FROM (now() - pg_last_xact_replay_timestamp()))::double precision
                        )
                    END AS last_replay
                ",
            )
            .fetch_one(pool)
            .instrument(query_span)
            .await?;

            let lag: Option<f64> = row.try_get("lag")?;
            let replica: i32 = row.try_get("is_replica")?;
            let last_replay: Option<f64> = row.try_get("last_replay")?;

            self.is_replica.set(f64::from(replica));
            for (metric, value) in [
                (&self.lag_seconds, lag),
                (&self.last_replay_seconds, last_replay),
            ] {
                match value {
                    Some(value) => metric.with_label_values(&NO_LABELS).set(value),
                    None => metric.reset(),
                }
            }

            debug!(
                lag_seconds = ?lag,
                is_replica = replica,
                last_replay_seconds = ?last_replay,
                "collected replication replica metrics"
            );

            Ok(Collected::Fresh)
        })
    }

    /// Removes the two ages. `pg_replication_is_replica` is a scalar that cannot be
    /// removed while registered.
    fn reset_metrics(&self) {
        self.lag_seconds.reset();
        self.last_replay_seconds.reset();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_replica_collector_name() {
        let collector = ReplicaCollector::new();
        assert_eq!(collector.name(), "replication_replica");
    }

    #[test]
    #[allow(clippy::expect_used)]
    fn test_replica_collector_registers_without_error() {
        let collector = ReplicaCollector::new();
        let registry = Registry::new();
        assert!(collector.register_metrics(&registry).is_ok());
    }

    #[tokio::test]
    #[allow(clippy::expect_used)]
    async fn test_replica_collector_metrics_on_primary() {
        let database_url =
            std::env::var("DATABASE_URL").unwrap_or_else(|_| String::new());

        if database_url.is_empty() {
            eprintln!("Skipping test: DATABASE_URL not set");
            return;
        }

        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(1)
            .connect(&database_url)
            .await
            .expect("Failed to connect to test database");

        let collector = ReplicaCollector::new();
        let result = collector.collect(&pool).await;

        assert!(result.is_ok(), "Collection failed: {:?}", result.err());

        // On a primary, is_replica should be 0 and lag should be 0.0
        let is_replica_val = collector.is_replica.get();
        let lag_val = collector.lag_seconds.with_label_values(&NO_LABELS).get();
        #[allow(clippy::float_cmp)]
        {
            if is_replica_val == 0.0 {
                assert_eq!(lag_val, 0.0, "lag should be 0.0 on primary");
            } else {
                assert!(lag_val >= 0.0, "lag should be non-negative on replica");
            }
        }
    }
}
