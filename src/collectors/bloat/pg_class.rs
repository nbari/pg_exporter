use crate::collectors::{
    Collected, Collector, all_databases_failed,
    util::{
        INSUFFICIENT_PRIVILEGE, UNDEFINED_FUNCTION, acquire_db_query_permit, finish_db_query,
        get_default_database, get_excluded_databases, open_db_connection,
    },
};
use anyhow::{Result, bail};
use futures::{
    future::BoxFuture,
    stream::{FuturesUnordered, StreamExt as _},
};
use once_cell::sync::OnceCell;
use prometheus::{GaugeVec, IntGaugeVec, Opts, Registry};
use sqlx::{PgConnection, PgPool, Row as _, postgres::PgRow};
use std::{sync::{Mutex, PoisonError}, time::Duration};
use tokio::time::Instant;
use tracing::instrument;

const ESTIMATES: &str = concat!(include_str!("stats.sql"), include_str!("estimates.sql"));
const HELPER_ESTIMATES: &str = concat!(include_str!("helper_stats.sql"), include_str!("estimates.sql"));
const HAS_HELPER: &str = include_str!("has_helper.sql");
const INVALID_SCHEMA_NAME: &str = "3F000";
const UNDEFINED_COLUMN: &str = "42703";
const DATATYPE_MISMATCH: &str = "42804";
const AMBIGUOUS_FUNCTION: &str = "42725";

struct DatabaseSamples {
    source: &'static str,
    /// Version of the installed helper, whether or not it was used.
    helper_version: Option<i32>,
    rows: Vec<Sample>,
}

/// What `has_helper.sql` found in one database.
struct HelperProbe {
    installed: bool,
    permitted: bool,
    compatible: bool,
    version: Option<i32>,
}

impl sqlx::FromRow<'_, PgRow> for HelperProbe {
    fn from_row(row: &PgRow) -> sqlx::Result<Self> {
        Ok(Self {
            installed: row.try_get("installed")?,
            permitted: row.try_get("permitted")?,
            compatible: row.try_get("compatible")?,
            version: row.try_get("version")?,
        })
    }
}

/// SQLSTATEs of a helper that cannot serve the estimate query, for which `pg_stats` is
/// used instead.
///
/// The probe and the query are two statements. A DBA can revoke or remove the helper
/// in between (`UNDEFINED_FUNCTION`, `INSUFFICIENT_PRIVILEGE`, `INVALID_SCHEMA_NAME`),
/// or replace it with one from another release whose columns differ
/// (`UNDEFINED_COLUMN`, `DATATYPE_MISMATCH`). The probe looks at the function without
/// arguments only; a second `column_stats` whose arguments all have defaults makes the
/// call ambiguous (`AMBIGUOUS_FUNCTION`).
fn helper_cannot_serve(error: &sqlx::Error) -> bool {
    matches!(
        error
            .as_database_error()
            .and_then(sqlx::error::DatabaseError::code)
            .as_deref(),
        Some(
            UNDEFINED_FUNCTION
                | INSUFFICIENT_PRIVILEGE
                | INVALID_SCHEMA_NAME
                | UNDEFINED_COLUMN
                | DATATYPE_MISMATCH
                | AMBIGUOUS_FUNCTION
        )
    )
}

enum Sample {
    Estimate {
        schema: String,
        table: String,
        index: Option<String>,
        bytes: f64,
        ratio: f64,
    },
    Skipped {
        kind: String,
        reason: String,
        count: i64,
    },
}

impl sqlx::FromRow<'_, PgRow> for Sample {
    fn from_row(row: &PgRow) -> sqlx::Result<Self> {
        if let Some(reason) = row.try_get("reason")? {
            Ok(Self::Skipped {
                kind: row.try_get("kind")?,
                reason,
                count: row.try_get("skipped_count")?,
            })
        } else {
            Ok(Self::Estimate {
                schema: row.try_get("schemaname")?,
                table: row.try_get("relname")?,
                index: row.try_get("indexrelname")?,
                bytes: row.try_get("bytes")?,
                ratio: row.try_get("ratio")?,
            })
        }
    }
}

struct Metrics {
    skipped: IntGaugeVec,
    source: IntGaugeVec,
    helper_version: IntGaugeVec,
    table_bytes: GaugeVec,
    table_ratio: GaugeVec,
    index_bytes: GaugeVec,
    index_ratio: GaugeVec,
}

impl Metrics {
    fn new() -> prometheus::Result<Self> {
        let table = &["datname", "schemaname", "relname"];
        let index = &["datname", "schemaname", "relname", "indexrelname"];
        Ok(Self {
            skipped: IntGaugeVec::new(
                Opts::new(
                    "pg_bloat_relations_skipped",
                    "Relations omitted from catalog bloat estimates before ranking, by reason",
                ),
                &["datname", "kind", "reason"],
            )?,
            source: IntGaugeVec::new(
                Opts::new("pg_bloat_stats_source", "Column statistics source used by the latest bloat estimate"),
                &["datname", "source"],
            )?,
            helper_version: IntGaugeVec::new(
                Opts::new(
                    "pg_bloat_helper_version",
                    "Version of the bloat statistics helper installed in the database; 0 for a helper without a version marker",
                ),
                &["datname"],
            )?,
            table_bytes: GaugeVec::new(
                Opts::new(
                    "pg_table_bloat_bytes",
                    "Estimated excess heap bytes above the configured fillfactor target",
                ),
                table,
            )?,
            table_ratio: GaugeVec::new(
                Opts::new(
                    "pg_table_bloat_ratio",
                    "Estimated excess heap bytes as a fraction of the heap main fork",
                ),
                table,
            )?,
            index_bytes: GaugeVec::new(
                Opts::new(
                    "pg_index_bloat_bytes",
                    "Estimated excess B-tree bytes above the configured fillfactor target",
                ),
                index,
            )?,
            index_ratio: GaugeVec::new(
                Opts::new(
                    "pg_index_bloat_ratio",
                    "Estimated excess B-tree bytes as a fraction of the index main fork",
                ),
                index,
            )?,
        })
    }

    fn gauges(&self) -> [&GaugeVec; 4] {
        [
            &self.table_bytes,
            &self.table_ratio,
            &self.index_bytes,
            &self.index_ratio,
        ]
    }

    fn observe(&self, database: &str, sample: &Sample) -> Result<()> {
        let (schema, table, index, bytes, ratio) = match sample {
            Sample::Skipped {
                kind,
                reason,
                count,
            } => {
                self.skipped
                    .get_metric_with_label_values(&[database, kind, reason])?
                    .set(*count);
                return Ok(());
            }
            Sample::Estimate {
                schema,
                table,
                index,
                bytes,
                ratio,
            } => (schema, table, index, bytes, ratio),
        };
        if let Some(index) = index {
            let labels = &[database, schema.as_str(), table.as_str(), index.as_str()];
            self.index_bytes
                .get_metric_with_label_values(labels)?
                .set(*bytes);
            self.index_ratio
                .get_metric_with_label_values(labels)?
                .set(*ratio);
        } else {
            let labels = &[database, schema.as_str(), table.as_str()];
            self.table_bytes
                .get_metric_with_label_values(labels)?
                .set(*bytes);
            self.table_ratio
                .get_metric_with_label_values(labels)?
                .set(*ratio);
        }
        Ok(())
    }
}

pub(super) struct PgClassCollector {
    top_n: i32,
    refresh_interval: Duration,
    last_refresh: Mutex<Option<Instant>>,
    metrics: OnceCell<Metrics>,
}

impl PgClassCollector {
    pub(super) fn new(top_n: i32, refresh_interval: Duration) -> Self {
        Self {
            top_n,
            refresh_interval,
            last_refresh: Mutex::new(None),
            metrics: OnceCell::new(),
        }
    }

    async fn query_estimates(&self, conn: &mut PgConnection) -> Result<DatabaseSamples> {
        let helper: HelperProbe = sqlx::query_as(HAS_HELPER).fetch_one(&mut *conn).await?;
        let helper_version = helper.version.filter(|_| helper.installed);
        if helper.installed && helper.permitted && !helper.compatible {
            tracing::warn!(
                helper_version,
                "bloat statistics helper does not return the columns this release reads; using pg_stats. Run scripts/bloat-stats-helper.sql again to upgrade it"
            );
        }
        if helper.installed && helper.permitted && helper.compatible {
            match sqlx::query_as(HELPER_ESTIMATES).bind(self.top_n).fetch_all(&mut *conn).await {
                Ok(rows) => return Ok(DatabaseSamples { source: "helper", helper_version, rows }),
                // The helper changed after the probe.
                Err(error) if helper_cannot_serve(&error) => {
                    tracing::warn!(%error, helper_version, "bloat statistics helper could not be used; using pg_stats");
                }
                Err(error) => return Err(error.into()),
            }
        }
        let rows = sqlx::query_as(ESTIMATES).bind(self.top_n).fetch_all(conn).await?;
        Ok(DatabaseSamples { source: "pg_stats", helper_version, rows })
    }

    #[instrument(name="db.query", skip(self, pool), fields(db.system="postgresql", db.sql.table="pg_class"))]
    async fn estimates(&self, pool: &PgPool, datname: &str) -> Result<Option<DatabaseSamples>> {
        if get_default_database() == Some(datname) {
            let mut conn = pool.acquire().await?;
            return self.query_estimates(&mut conn).await.map(Some);
        }
        let permit = acquire_db_query_permit().await?;
        let Some(mut conn) = open_db_connection(datname, &permit).await? else {
            return Ok(None);
        };
        let result = self.query_estimates(&mut conn).await;
        finish_db_query(conn, &permit, datname, result).await.map(Some)
    }
}

impl Collector for PgClassCollector {
    fn name(&self) -> &'static str {
        "pg_class_bloat"
    }

    fn register_metrics(&self, registry: &Registry) -> Result<()> {
        let metrics = self.metrics.get_or_try_init(Metrics::new)?;
        registry.register(Box::new(metrics.skipped.clone()))?;
        registry.register(Box::new(metrics.source.clone()))?;
        registry.register(Box::new(metrics.helper_version.clone()))?;
        for gauge in metrics.gauges() {
            registry.register(Box::new(gauge.clone()))?;
        }
        Ok(())
    }

    fn collect_once<'a>(&'a self, pool: &'a PgPool) -> BoxFuture<'a, Result<Collected>> {
        Box::pin(async move {
            // The registry serializes scrapes. Check before discovery or opening any connections.
            if self.last_refresh.lock().unwrap_or_else(PoisonError::into_inner)
                .is_some_and(|last| last.elapsed() < self.refresh_interval) {
                return Ok(Collected::Fresh);
            }
            let databases: Vec<String> = sqlx::query_scalar(
                "SELECT datname FROM pg_database WHERE datallowconn AND NOT datistemplate AND NOT (datname = ANY($1))"
            ).bind(get_excluded_databases()).fetch_all(pool).await?;
            let mut pending: FuturesUnordered<_> = databases
                .iter()
                .map(|database| async move { (database, self.estimates(pool, database).await) })
                .collect();
            let metrics = self.metrics.get_or_try_init(Metrics::new)?;
            let mut samples = Vec::new();
            let mut failures = Vec::new();
            let mut num_dbs = databases.len();
            while let Some((database, result)) = pending.next().await {
                match result {
                    Ok(Some(rows)) => samples.push((database, rows)),
                    Ok(None) => num_dbs -= 1,
                    Err(error) => {
                        tracing::warn!(database, %error, "could not estimate relation bloat");
                        failures.push(format!("{database}: {error}"));
                    }
                }
            }
            if all_databases_failed(num_dbs, failures.len()) {
                bail!(
                    "bloat collection failed in every database: {}",
                    failures.join(", ")
                );
            }
            self.reset_metrics();
            for (database, sample) in samples {
                metrics.source.get_metric_with_label_values(&[database, sample.source])?.set(1);
                if let Some(version) = sample.helper_version {
                    metrics.helper_version.get_metric_with_label_values(&[database])?.set(i64::from(version));
                }
                for row in &sample.rows {
                    metrics.observe(database, row)?;
                }
            }
            *self.last_refresh.lock().unwrap_or_else(PoisonError::into_inner) = Some(Instant::now());
            Ok(Collected::Fresh)
        })
    }

    fn reset_metrics(&self) {
        *self.last_refresh.lock().unwrap_or_else(PoisonError::into_inner) = None;
        if let Some(metrics) = self.metrics.get() {
            metrics.skipped.reset();
            metrics.source.reset();
            metrics.helper_version.reset();
            for gauge in metrics.gauges() {
                gauge.reset();
            }
        }
    }

    fn enabled_by_default(&self) -> bool {
        false
    }
}
