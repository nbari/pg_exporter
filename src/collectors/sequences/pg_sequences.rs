use crate::collectors::util::{
    acquire_db_query_permit, finish_db_query, get_default_database, get_excluded_databases,
    open_db_connection,
};
use crate::collectors::{Collected, Collector, all_databases_failed};
use anyhow::{Result, anyhow};
use futures::future::BoxFuture;
use prometheus::{GaugeVec, IntGaugeVec, Opts, Registry};
use std::collections::BTreeMap;
use sqlx::{PgPool, Row, postgres::PgRow};
use tokio::task::JoinSet;
use tracing::{Span, debug, error, info_span, instrument};
use tracing_futures::Instrument as _;

const DEFAULT_MIN_RATIO: f64 = 0.5;
const SEQUENCE_LABELS: [&str; 4] = ["schemaname", "sequencename", "datname", "cycle"];

/// Per-database `pg_sequences` query.
///
/// `used_ratio` is the share of the values the sequence can hand out that are gone. A
/// sequence hands out `total = (max_value - min_value) div |increment_by| + 1` values at
/// most; `remaining` of them are still ahead of `last_value` in the direction the
/// sequence moves, so `used_ratio = (total - remaining) / total`. It is `1` when none is
/// left: the next `nextval` that has to take a value from the sequence fails, or wraps
/// with `CYCLE`. For the default ascending sequence (`min_value = 1`, `increment_by = 1`)
/// it is `last_value / max_value`.
///
/// The arithmetic is `numeric` because the width of a `bigint` range does not fit in a
/// `bigint`. `div()` is the exact integer quotient; `/` would round a quotient just below
/// a whole number up to it. Both divisors are guarded, although `PostgreSQL` rejects a
/// zero increment and `max_value >= min_value` always holds.
///
/// `pg_sequences.last_value` is NULL in two different cases, and only one of them is a
/// measurement:
///
/// - the role may read the sequence and it has not handed out a value since it was
///   created or restarted: the view does not show where it will start, so it is measured
///   from `start_value`, which is `0` for a default sequence;
/// - the role may not read it (neither `SELECT` nor `USAGE`), or the server cannot say
///   (an unlogged sequence on a standby): `used_ratio` is NULL, the value is unknown.
///
/// The view does not expose the sequence's OID, so `pg_class` is joined by name to ask
/// `has_sequence_privilege`, which answers NULL, not an error, for an OID that is gone.
/// The statement as a whole can still fail when a sequence is dropped while it runs
/// (`pg_sequence_last_value` cannot open it); that database is then skipped for the scrape.
///
/// `last_value` is the live state of the sequence and the bounds come from the
/// statement's catalog snapshot. An `ALTER SEQUENCE` that commits in between makes them
/// disagree. A value outside the bounds proves it, and that row is left out here
/// (`in_bounds`), before the integer division can turn it into a plausible ratio;
/// `publish` also drops a ratio outside `0..=1`. A new value that happens to lie inside
/// the old bounds cannot be told apart and is measured against them for one scrape.
/// `last_value` is read once per row: its function is volatile, so the planner does not
/// flatten the view into this query.
const PG_SEQUENCES_QUERY: &str = r"
    SELECT
        current_database() AS datname,
        counted.schemaname,
        counted.sequencename,
        counted.cycle,
        ((counted.total - counted.remaining) / NULLIF(counted.total, 0))::double precision
            AS used_ratio
    FROM (
        SELECT
            seq.schemaname,
            seq.sequencename,
            seq.cycle,
            COALESCE(seq.seq_last BETWEEN seq.seq_min AND seq.seq_max, true) AS in_bounds,
            div(seq.seq_max - seq.seq_min, seq.step) + 1 AS total,
            CASE
                WHEN seq.seq_last IS NOT NULL AND seq.ascending THEN
                    div(seq.seq_max - seq.seq_last, seq.step)
                WHEN seq.seq_last IS NOT NULL THEN
                    div(seq.seq_last - seq.seq_min, seq.step)
                WHEN seq.readable AND seq.ascending THEN
                    div(seq.seq_max - seq.seq_start, seq.step) + 1
                WHEN seq.readable THEN
                    div(seq.seq_start - seq.seq_min, seq.step) + 1
            END AS remaining
        FROM (
            SELECT
                s.schemaname::text AS schemaname,
                s.sequencename::text AS sequencename,
                s.cycle AS cycle,
                s.min_value::numeric AS seq_min,
                s.max_value::numeric AS seq_max,
                s.start_value::numeric AS seq_start,
                s.last_value::numeric AS seq_last,
                s.increment_by > 0 AS ascending,
                NULLIF(abs(s.increment_by::numeric), 0) AS step,
                COALESCE(has_sequence_privilege(c.oid, 'SELECT,USAGE'), false)
                    AND NOT (c.relpersistence = 'u' AND pg_is_in_recovery()) AS readable
            FROM pg_catalog.pg_sequences s
            LEFT JOIN pg_catalog.pg_namespace n
                   ON n.nspname = s.schemaname
            LEFT JOIN pg_catalog.pg_class c
                   ON c.relnamespace = n.oid
                  AND c.relname = s.sequencename
                  AND c.relkind = 'S'
        ) seq
    ) counted
    WHERE counted.in_bounds
    ";

/// One database's samples, or `None` when the database was skipped.
type DatabaseSamples = Option<(String, Vec<SequenceSample>)>;

#[derive(Clone, Debug)]
struct SequenceSample {
    datname: String,
    schemaname: String,
    sequencename: String,
    cycle: bool,
    /// `None` when the exporter cannot read the sequence's value.
    used_ratio: Option<f64>,
}

/// Collector for sequence exhaustion from `pg_sequences`.
///
/// Emits `pg_sequence_used_ratio{schemaname,sequencename,datname,cycle}` only when a
/// sequence has reached the configured minimum used ratio, and
/// `pg_sequences_unreadable{datname}` with the number of sequences whose value the
/// exporter role cannot read. The collector fans out across all connectable,
/// non-excluded `PostgreSQL` databases because `pg_sequences` is a per-database view.
#[derive(Clone)]
pub struct PgSequencesCollector {
    used_ratio: GaugeVec,
    unreadable: IntGaugeVec,
    min_ratio: f64,
}

impl Default for PgSequencesCollector {
    fn default() -> Self {
        Self::new()
    }
}

impl PgSequencesCollector {
    /// Creates a new `PgSequencesCollector` using the default minimum ratio.
    ///
    /// # Panics
    ///
    /// Panics if metric creation fails, which only happens with an invalid
    /// metric name or label set and therefore never at runtime.
    #[must_use]
    #[allow(clippy::expect_used)]
    pub fn new() -> Self {
        Self {
            used_ratio: GaugeVec::new(
                Opts::new(
                    "pg_sequence_used_ratio",
                    "Share of the values the sequence can hand out that are gone (1 = none is left), by schema, sequence, and database; cycle says whether it wraps instead of failing",
                ),
                &SEQUENCE_LABELS,
            )
            .expect("Failed to create pg_sequence_used_ratio"),
            unreadable: IntGaugeVec::new(
                Opts::new(
                    "pg_sequences_unreadable",
                    "Sequences whose current value the exporter role cannot read, by database; they have no pg_sequence_used_ratio",
                ),
                &["datname"],
            )
            .expect("Failed to create pg_sequences_unreadable"),
            min_ratio: DEFAULT_MIN_RATIO,
        }
    }

    /// Creates a new `PgSequencesCollector` with a custom minimum used ratio.
    #[must_use]
    pub fn with_min_ratio(min_ratio: f64) -> Self {
        let mut collector = Self::new();
        collector.min_ratio = min_ratio;
        collector
    }

    fn reset_all(&self) {
        self.used_ratio.reset();
        self.unreadable.reset();
    }

    /// A column that cannot be decoded fails the database's sample: a guessed label or
    /// ratio would be published as if it were data.
    fn sample_from_row(row: &PgRow) -> Result<SequenceSample, sqlx::Error> {
        Ok(SequenceSample {
            datname: row.try_get("datname")?,
            schemaname: row.try_get("schemaname")?,
            sequencename: row.try_get("sequencename")?,
            cycle: row.try_get("cycle")?,
            used_ratio: row.try_get("used_ratio")?,
        })
    }

    /// Publishes one database's samples: the ratio of every readable sequence at or
    /// above the threshold, and the count of the unreadable ones. The count is set for
    /// every sampled database, `0` included, so that "nothing is unreadable" and "the
    /// database was not sampled" stay distinguishable.
    fn publish(&self, datname: &str, samples: &[SequenceSample]) {
        let mut unreadable: i64 = 0;
        for sample in samples {
            let Some(used_ratio) = sample.used_ratio else {
                unreadable = unreadable.saturating_add(1);
                continue;
            };
            // The value and the bounds were read at different moments; see the query.
            if !(0.0..=1.0).contains(&used_ratio) {
                debug!(
                    datname = %sample.datname,
                    schemaname = %sample.schemaname,
                    sequencename = %sample.sequencename,
                    used_ratio,
                    "pg_sequences: value and bounds disagree, sequence left out of this scrape"
                );
                continue;
            }
            if used_ratio < self.min_ratio {
                continue;
            }
            let labels = [
                sample.schemaname.as_str(),
                sample.sequencename.as_str(),
                sample.datname.as_str(),
                if sample.cycle { "true" } else { "false" },
            ];
            self.used_ratio.with_label_values(&labels).set(used_ratio);

            debug!(
                datname = %sample.datname,
                schemaname = %sample.schemaname,
                sequencename = %sample.sequencename,
                used_ratio,
                "updated pg_sequence_used_ratio metric"
            );
        }

        self.unreadable.with_label_values(&[datname]).set(unreadable);
        if unreadable > 0 {
            debug!(
                datname = %datname,
                unreadable,
                "pg_sequences: sequences the role cannot read have no used ratio; grant SELECT on them"
            );
        }
    }
}

impl Collector for PgSequencesCollector {
    fn name(&self) -> &'static str {
        "pg_sequences"
    }

    #[instrument(
        skip(self, registry),
        level = "info",
        err,
        fields(collector = "pg_sequences")
    )]
    fn register_metrics(&self, registry: &Registry) -> Result<()> {
        registry.register(Box::new(self.used_ratio.clone()))?;
        registry.register(Box::new(self.unreadable.clone()))?;
        Ok(())
    }

    #[instrument(
        skip(self, pool),
        level = "info",
        err,
        fields(collector = "pg_sequences", otel.kind = "internal")
    )]
    fn collect_once<'a>(&'a self, pool: &'a PgPool) -> BoxFuture<'a, Result<Collected>> {
        Box::pin(async move {
            let excluded = get_excluded_databases().to_vec();
            let db_list_span = info_span!(
                "db.query",
                otel.kind = "client",
                db.system = "postgresql",
                db.operation = "SELECT",
                db.statement = "SELECT datname FROM pg_database WHERE datallowconn ...",
                db.sql.table = "pg_database"
            );
            let dbs: Vec<String> = sqlx::query_scalar(
                r"
                SELECT datname
                FROM pg_database
                WHERE datallowconn
                  AND NOT datistemplate
                  AND NOT (datname = ANY($1))
                ORDER BY datname
                ",
            )
            .bind(&excluded)
            .fetch_all(pool)
            .instrument(db_list_span)
            .await?;

            let shared_pool = pool.clone();
            let default_db = get_default_database().map(std::string::ToString::to_string);
            let mut tasks: JoinSet<Result<DatabaseSamples>> = JoinSet::new();

            let mut num_dbs = dbs.len();
            for datname in dbs {
                let shared_pool = shared_pool.clone();
                let default_db = default_db.clone();

                // Carry tracing as well as permit attribution across the task boundary.
                let task = crate::collectors::permit_metrics::inherit(async move {
                    let use_shared = default_db.as_deref() == Some(datname.as_str());

                    let query_span = info_span!(
                        "db.query",
                        otel.kind = "client",
                        db.system = "postgresql",
                        db.operation = "SELECT",
                        db.statement = "SELECT ... FROM pg_sequences",
                        db.sql.table = "pg_sequences",
                        datname = %datname,
                        reuse_pool = use_shared
                    );

                    let db_query_permit = if use_shared {
                        None
                    } else {
                        Some(acquire_db_query_permit().await.map_err(|e| {
                            anyhow!("pg_sequences: failed to acquire database query permit: {e}")
                        })?)
                    };

                    let rows_res: anyhow::Result<Vec<PgRow>> = if use_shared {
                        sqlx::query(PG_SEQUENCES_QUERY)
                            .fetch_all(&shared_pool)
                            .instrument(query_span)
                            .await
                            .map_err(Into::into)
                    } else {
                        let Some(permit) = db_query_permit.as_ref() else {
                            return Err(anyhow!("pg_sequences: missing database query permit"));
                        };
                        match open_db_connection(&datname, permit).await {
                            Ok(Some(mut conn)) => {
                                let result = sqlx::query(PG_SEQUENCES_QUERY)
                                    .fetch_all(&mut conn)
                                    .instrument(query_span)
                                    .await
                                    .map_err(Into::into);
                                finish_db_query(conn, permit, &datname, result).await
                            }
                            Ok(None) => return Ok(None),
                            Err(e) => Err(e),
                        }
                    };

                    let samples = rows_res?
                        .iter()
                        .map(Self::sample_from_row)
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(|e| {
                            anyhow!("pg_sequences: cannot decode a row of {datname}: {e}")
                        })?;
                    Ok(Some((datname, samples)))
                });
                tasks.spawn(task.instrument(Span::current()));
            }

            let mut all_samples: BTreeMap<String, Vec<SequenceSample>> = BTreeMap::new();
            let mut failures = Vec::new();
            let mut failed_db_count = 0;
            while let Some(joined) = tasks.join_next().await {
                match joined {
                    Ok(Ok(Some((datname, samples)))) => {
                        all_samples.insert(datname, samples);
                    }
                    Ok(Ok(None)) => num_dbs -= 1,
                    Ok(Err(e)) => {
                        error!(error=?e, "pg_sequences: task returned error");
                        failures.push(e.to_string());
                        failed_db_count += 1;
                    }
                    Err(e) => {
                        error!(error=?e, "pg_sequences: task join error");
                        failures.push(e.to_string());
                        failed_db_count += 1;
                    }
                }
            }

            if all_databases_failed(num_dbs, failed_db_count) {
                return Err(anyhow!(
                    "pg_sequences collection failed for ALL {failed_db_count} database task(s): {}",
                    failures.join("; ")
                ));
            }

            if !failures.is_empty() {
                error!(
                    failed_databases = failed_db_count,
                    errors = %failures.join("; "),
                    "pg_sequences: continuing with partial snapshot after per-database failures"
                );
            }

            self.reset_all();

            for (datname, samples) in &all_samples {
                self.publish(datname, samples);
            }

            Ok(Collected::Fresh)
        })
    }

    /// Delegates to the existing full reset.
    fn reset_metrics(&self) {
        self.reset_all();
    }

    fn enabled_by_default(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collector_name_is_pg_sequences() {
        assert_eq!(PgSequencesCollector::new().name(), "pg_sequences");
    }

    #[test]
    fn collector_is_disabled_by_default() {
        assert!(!PgSequencesCollector::new().enabled_by_default());
    }

    #[test]
    fn query_reads_pg_sequences_with_safe_ratio() {
        assert!(PG_SEQUENCES_QUERY.contains("FROM pg_catalog.pg_sequences s"));
        assert!(PG_SEQUENCES_QUERY.contains("current_database() AS datname"));
        // Guarded divisors, exact integer quotients, and an explicit result type.
        assert!(PG_SEQUENCES_QUERY.contains("NULLIF(abs(s.increment_by::numeric), 0) AS step"));
        assert!(PG_SEQUENCES_QUERY.contains("/ NULLIF(counted.total, 0))::double precision"));
        assert_eq!(PG_SEQUENCES_QUERY.matches(" / ").count(), 1);
        assert_eq!(PG_SEQUENCES_QUERY.matches("div(").count(), 5);
        // A live value outside the snapshot's bounds is not measured against them.
        assert!(PG_SEQUENCES_QUERY.contains("WHERE counted.in_bounds"));
        // A NULL last_value is only measured for a sequence the role may read.
        assert!(!PG_SEQUENCES_QUERY.contains("COALESCE(s.last_value"));
        assert!(PG_SEQUENCES_QUERY.contains("has_sequence_privilege(c.oid, 'SELECT,USAGE')"));
    }

    #[test]
    fn a_ratio_outside_the_range_is_left_out_and_not_called_unreadable() -> Result<()> {
        let registry = Registry::new();
        let collector = PgSequencesCollector::with_min_ratio(0.0);
        collector.register_metrics(&registry)?;

        // What an ALTER SEQUENCE committing during the statement produces: a live value
        // measured against bounds that no longer apply.
        collector.publish(
            "db",
            &[
                sample("above", false, Some(1.4)),
                sample("below", false, Some(-0.2)),
                sample("undefined", false, Some(f64::NAN)),
                sample("full", false, Some(1.0)),
                sample("empty", false, Some(0.0)),
            ],
        );

        let ratio = |name| gauge(&registry, "pg_sequence_used_ratio", ("sequencename", name));
        assert_eq!(ratio("above"), None);
        assert_eq!(ratio("below"), None);
        assert_eq!(ratio("undefined"), None);
        assert_eq!(ratio("full"), Some(1.0));
        assert_eq!(ratio("empty"), Some(0.0));
        assert_eq!(
            gauge(&registry, "pg_sequences_unreadable", ("datname", "db")),
            Some(0.0)
        );
        Ok(())
    }

    fn sample(name: &str, cycle: bool, used_ratio: Option<f64>) -> SequenceSample {
        SequenceSample {
            datname: "db".to_string(),
            schemaname: "public".to_string(),
            sequencename: name.to_string(),
            cycle,
            used_ratio,
        }
    }

    fn gauge(registry: &Registry, family: &str, label: (&str, &str)) -> Option<f64> {
        registry
            .gather()
            .iter()
            .filter(|f| f.name() == family)
            .flat_map(prometheus::proto::MetricFamily::get_metric)
            .find(|m| {
                m.get_label()
                    .iter()
                    .any(|l| l.name() == label.0 && l.value() == label.1)
            })
            .map(|m| m.get_gauge().value())
    }

    #[test]
    fn unreadable_sequences_are_counted_and_never_reported_as_zero() -> Result<()> {
        let registry = Registry::new();
        let collector = PgSequencesCollector::with_min_ratio(0.0);
        collector.register_metrics(&registry)?;

        collector.publish(
            "db",
            &[
                sample("hidden_a", false, None),
                sample("hidden_b", false, None),
                sample("unused", false, Some(0.0)),
                sample("wrapping", true, Some(0.9)),
            ],
        );

        let ratio = |name| gauge(&registry, "pg_sequence_used_ratio", ("sequencename", name));
        assert_eq!(ratio("hidden_a"), None);
        assert_eq!(ratio("hidden_b"), None);
        assert_eq!(ratio("unused"), Some(0.0));
        assert_eq!(ratio("wrapping"), Some(0.9));
        assert_eq!(
            gauge(&registry, "pg_sequence_used_ratio", ("cycle", "true")),
            Some(0.9)
        );
        assert_eq!(
            gauge(&registry, "pg_sequences_unreadable", ("datname", "db")),
            Some(2.0)
        );
        Ok(())
    }

    #[test]
    fn a_database_without_unreadable_sequences_reports_zero() -> Result<()> {
        let registry = Registry::new();
        let collector = PgSequencesCollector::new();
        collector.register_metrics(&registry)?;

        // Below the default threshold: no ratio series, but the database was sampled.
        collector.publish("db", &[sample("low", false, Some(0.1))]);
        collector.publish("empty", &[]);

        assert_eq!(
            gauge(&registry, "pg_sequence_used_ratio", ("datname", "db")),
            None
        );
        for datname in ["db", "empty"] {
            assert_eq!(
                gauge(&registry, "pg_sequences_unreadable", ("datname", datname)),
                Some(0.0)
            );
        }
        Ok(())
    }

    #[test]
    fn register_metrics_succeeds() {
        let registry = Registry::new();
        assert!(PgSequencesCollector::new().register_metrics(&registry).is_ok());
    }
}
