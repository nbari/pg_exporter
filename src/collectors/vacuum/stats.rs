use crate::collectors::{Collected, Collector, util::get_excluded_databases};
use anyhow::Result;
use futures::future::BoxFuture;
use prometheus::{IntGauge, IntGaugeVec, Opts, Registry};
use sqlx::{PgPool, Row};
use std::collections::{HashMap, HashSet};
use tracing::{debug, info_span, instrument};
use tracing_futures::Instrument as _;

/// Minimal vacuum stats (lightweight, single-connection):
/// - `pg_vacuum_database_freeze_age_xids`{`datname`}
/// - `pg_vacuum_freeze_max_age_xids`
/// - `pg_vacuum_database_freeze_age_pct_of_max`{`datname`}
/// - `pg_vacuum_database_multixact_age`{`datname`}
/// - `pg_vacuum_multixact_freeze_max_age`
/// - `pg_vacuum_database_multixact_age_pct_of_max`{`datname`}
/// - `pg_vacuum_autovacuum_workers`{`datname`}
#[derive(Clone)]
pub struct VacuumStatsCollector {
    // Per-database freeze age (age(datfrozenxid) in xids)
    db_freeze_age_xids: IntGaugeVec, // pg_vacuum_database_freeze_age_xids{datname}
    // Global autovacuum_freeze_max_age (xids)
    freeze_max_age_xids: IntGauge, // pg_vacuum_freeze_max_age_xids
    // Per-database % of max (rounded integer, above 100 when vacuum is late)
    db_freeze_age_pct_of_max: IntGaugeVec, // pg_vacuum_database_freeze_age_pct_of_max{datname}
    // The same three for multixact IDs, which wrap around independently of xids
    db_multixact_age: IntGaugeVec, // pg_vacuum_database_multixact_age{datname}
    multixact_freeze_max_age: IntGauge, // pg_vacuum_multixact_freeze_max_age
    db_multixact_age_pct_of_max: IntGaugeVec, // pg_vacuum_database_multixact_age_pct_of_max{datname}
    // Per-database autovacuum workers currently running
    autovac_workers: IntGaugeVec, // pg_vacuum_autovacuum_workers{datname}
}

/// `age` as a rounded integer percentage of `max`. Not capped at 100: that is where
/// autovacuum starts to act, which is routine, and what comes after must not look the same.
fn percent_of_max(age: i64, max: i64) -> i64 {
    if max <= 0 {
        return 0;
    }
    let denominator = i128::from(max);
    let rounded = i128::from(age)
        .saturating_mul(100)
        .saturating_add(denominator / 2)
        / denominator;
    i64::try_from(rounded.max(0)).unwrap_or(i64::MAX)
}

impl Default for VacuumStatsCollector {
    fn default() -> Self {
        Self::new()
    }
}

impl VacuumStatsCollector {
    /// Creates a new `VacuumStatsCollector`
    ///
    /// # Panics
    ///
    /// Panics if metric creation fails (should never happen with valid metric names)
    #[must_use]
    #[allow(clippy::expect_used)]
    pub fn new() -> Self {
        let db_freeze_age_xids = IntGaugeVec::new(
            Opts::new(
                "pg_vacuum_database_freeze_age_xids",
                "Age in transactions (xids) since database freeze (age(datfrozenxid)).",
            ),
            &["datname"],
        )
        .expect("create pg_vacuum_database_freeze_age_xids");

        let freeze_max_age_xids = IntGauge::with_opts(Opts::new(
            "pg_vacuum_freeze_max_age_xids",
            "Configured autovacuum_freeze_max_age (xids).",
        ))
        .expect("create pg_vacuum_freeze_max_age_xids");

        let db_freeze_age_pct_of_max = IntGaugeVec::new(
            Opts::new(
                "pg_vacuum_database_freeze_age_pct_of_max",
                "Freeze age as percent of autovacuum_freeze_max_age. Autovacuum acts at 100; far above it, vacuum does not finish or is blocked.",
            ),
            &["datname"],
        )
        .expect("create pg_vacuum_database_freeze_age_pct_of_max");

        let db_multixact_age = IntGaugeVec::new(
            Opts::new(
                "pg_vacuum_database_multixact_age",
                "Age in multixact IDs since database freeze (mxid_age(datminmxid)).",
            ),
            &["datname"],
        )
        .expect("create pg_vacuum_database_multixact_age");

        let multixact_freeze_max_age = IntGauge::with_opts(Opts::new(
            "pg_vacuum_multixact_freeze_max_age",
            "Configured autovacuum_multixact_freeze_max_age (multixact IDs).",
        ))
        .expect("create pg_vacuum_multixact_freeze_max_age");

        let db_multixact_age_pct_of_max = IntGaugeVec::new(
            Opts::new(
                "pg_vacuum_database_multixact_age_pct_of_max",
                "Multixact age as percent of autovacuum_multixact_freeze_max_age. Autovacuum acts at 100; far above it, vacuum does not finish or is blocked.",
            ),
            &["datname"],
        )
        .expect("create pg_vacuum_database_multixact_age_pct_of_max");

        let autovac_workers = IntGaugeVec::new(
            Opts::new(
                "pg_vacuum_autovacuum_workers",
                "Number of autovacuum workers currently running per database.",
            ),
            &["datname"],
        )
        .expect("create pg_vacuum_autovacuum_workers");

        Self {
            db_freeze_age_xids,
            freeze_max_age_xids,
            db_freeze_age_pct_of_max,
            db_multixact_age,
            multixact_freeze_max_age,
            db_multixact_age_pct_of_max,
            autovac_workers,
        }
    }
}

impl Collector for VacuumStatsCollector {
    fn name(&self) -> &'static str {
        "vacuum_stats"
    }

    #[instrument(
        skip(self, registry),
        level = "info",
        err,
        fields(collector = "vacuum_stats")
    )]
    fn register_metrics(&self, registry: &Registry) -> Result<()> {
        registry.register(Box::new(self.db_freeze_age_xids.clone()))?;
        registry.register(Box::new(self.freeze_max_age_xids.clone()))?;
        registry.register(Box::new(self.db_freeze_age_pct_of_max.clone()))?;
        registry.register(Box::new(self.db_multixact_age.clone()))?;
        registry.register(Box::new(self.multixact_freeze_max_age.clone()))?;
        registry.register(Box::new(self.db_multixact_age_pct_of_max.clone()))?;
        registry.register(Box::new(self.autovac_workers.clone()))?;
        Ok(())
    }

    #[instrument(
        skip(self, pool),
        level = "info",
        err,
        fields(collector="vacuum_stats", otel.kind="internal")
    )]
    fn collect_once<'a>(&'a self, pool: &'a PgPool) -> BoxFuture<'a, Result<Collected>> {
        Box::pin(async move {
            let excluded: Vec<String> = get_excluded_databases().to_vec();

            // Query 1: global autovacuum_freeze_max_age and its multixact counterpart
            let q_freeze_max = info_span!(
                "db.query",
                otel.kind = "client",
                db.system = "postgresql",
                db.operation = "SELECT",
                db.statement = "SELECT current_setting('autovacuum_freeze_max_age'), current_setting('autovacuum_multixact_freeze_max_age')",
            );
            let (freeze_max_age_xids, multixact_freeze_max_age): (i64, i64) = sqlx::query_as(
                r"SELECT current_setting('autovacuum_freeze_max_age')::bigint,
                         current_setting('autovacuum_multixact_freeze_max_age')::bigint",
            )
            .fetch_one(pool)
            .instrument(q_freeze_max)
            .await?;

            // Query 2: per-database freeze ages from pg_database. A template counts,
            // and so does a database that does not accept connections: the oldest one in the
            // cluster is what brings it to a wraparound stop. PostgreSQL itself leaves out
            // what an interrupted DROP DATABASE left behind (`datconnlimit = -2`): it cannot
            // be vacuumed, so its age would only grow, and it threatens nothing.
            let q_db_freeze_age = info_span!(
                "db.query",
                otel.kind = "client",
                db.system = "postgresql",
                db.operation = "SELECT",
                db.statement = "SELECT datname, age(datfrozenxid), mxid_age(datminmxid) FROM pg_database",
                db.sql.table = "pg_database"
            );
            let rows = sqlx::query(
                r"
                SELECT
                    datname,
                    age(datfrozenxid)::bigint AS freeze_age,
                    mxid_age(datminmxid)::bigint AS multixact_age
                FROM pg_database
                WHERE NOT (datname = ANY($1))
                  AND datconnlimit <> -2
                ORDER BY datname
                ",
            )
            .bind(&excluded)
            .fetch_all(pool)
            .instrument(q_db_freeze_age)
            .await?;

            let mut seen_dbs: HashSet<String> = HashSet::new();
            let mut freeze_age_values: HashMap<String, i64> = HashMap::new();
            let mut multixact_age_values: HashMap<String, i64> = HashMap::new();

            for row in &rows {
                let datname: String = row
                    .try_get::<Option<String>, _>("datname")?
                    .unwrap_or_else(|| "[unknown]".to_string());
                let age_xids: i64 = row.try_get("freeze_age")?;
                let multixact_age: i64 = row.try_get("multixact_age")?;

                seen_dbs.insert(datname.clone());
                freeze_age_values.insert(datname.clone(), age_xids);

                multixact_age_values.insert(datname.clone(), multixact_age);

                debug!(
                    datname = %datname,
                    age_xids,
                    freeze_max_age_xids,
                    multixact_age,
                    multixact_freeze_max_age,
                    "updated freeze age metrics"
                );
            }

            // Query 3: autovacuum workers per database (from pg_stat_activity)
            let q_workers = info_span!(
                "db.query",
                otel.kind = "client",
                db.system = "postgresql",
                db.operation = "SELECT",
                db.statement =
                    "SELECT count(*) FROM pg_stat_activity WHERE backend_type='autovacuum worker'",
                db.sql.table = "pg_stat_activity"
            );
            let worker_rows = sqlx::query(
                r"
                SELECT
                    datname,
                    COUNT(*)::bigint AS workers
                FROM pg_stat_activity
                WHERE backend_type = 'autovacuum worker'
                  AND NOT (COALESCE(datname,'') = ANY($1))
                GROUP BY datname
                ORDER BY datname
                ",
            )
            .bind(&excluded)
            .fetch_all(pool)
            .instrument(q_workers)
            .await?;

            let mut worker_map: HashMap<String, i64> = HashMap::new();
            for row in &worker_rows {
                let datname: String = row
                    .try_get::<Option<String>, _>("datname")?
                    .unwrap_or_else(|| "[unknown]".to_string());
                let workers: i64 = row.try_get::<i64, _>("workers").unwrap_or(0);
                worker_map.insert(datname.clone(), workers);

            }

            // Ensure we emit zeros for DBs with no workers visible this scrape
            for db in seen_dbs {
                worker_map.entry(db).or_insert(0);
            }

            // Replace the full point-in-time snapshot only after all queries succeeded.
            self.db_freeze_age_xids.reset();
            self.db_freeze_age_pct_of_max.reset();
            self.db_multixact_age.reset();
            self.db_multixact_age_pct_of_max.reset();
            self.autovac_workers.reset();
            self.freeze_max_age_xids.set(freeze_max_age_xids);
            self.multixact_freeze_max_age.set(multixact_freeze_max_age);

            for (datname, age_xids) in freeze_age_values {
                self.db_freeze_age_xids
                    .with_label_values(&[&datname])
                    .set(age_xids);
                self.db_freeze_age_pct_of_max
                    .with_label_values(&[&datname])
                    .set(percent_of_max(age_xids, freeze_max_age_xids));
            }

            for (datname, multixact_age) in multixact_age_values {
                self.db_multixact_age
                    .with_label_values(&[&datname])
                    .set(multixact_age);
                self.db_multixact_age_pct_of_max
                    .with_label_values(&[&datname])
                    .set(percent_of_max(multixact_age, multixact_freeze_max_age));
            }

            for (datname, workers) in worker_map {
                self.autovac_workers
                    .with_label_values(&[&datname])
                    .set(workers);
            }

            Ok(Collected::Fresh)
        })
    }

    /// Removes every labeled series this collector owns.
    fn reset_metrics(&self) {
        self.db_freeze_age_xids.reset();
        self.db_freeze_age_pct_of_max.reset();
        self.db_multixact_age.reset();
        self.db_multixact_age_pct_of_max.reset();
        self.autovac_workers.reset();
    }
}

#[cfg(test)]
mod tests {
    use super::percent_of_max;

    #[test]
    fn percent_of_max_rounds_and_is_not_capped() {
        assert_eq!(percent_of_max(0, 200_000_000), 0);
        assert_eq!(percent_of_max(100_000_000, 200_000_000), 50);
        assert_eq!(percent_of_max(1_000_000, 200_000_000), 1);
        assert_eq!(percent_of_max(300_000_000, 200_000_000), 150);
        assert_eq!(percent_of_max(i64::MAX, 1), i64::MAX);
        assert_eq!(percent_of_max(5, 0), 0);
    }
}
