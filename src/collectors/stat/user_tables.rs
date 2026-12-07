use crate::collectors::util::{
    acquire_db_query_permit, finish_db_query, get_default_database, get_excluded_databases,
    open_db_connection,
};
use crate::collectors::{Collected, Collector, all_databases_failed, i64_to_f64};
use anyhow::{Result, anyhow};
use futures::future::BoxFuture;
use prometheus::{GaugeVec, IntGaugeVec, Opts, Registry};
use sqlx::{PgPool, Row, postgres::PgRow};
use tokio::task::JoinSet;
use tracing::{Span, debug, error, info_span, instrument};
use tracing_futures::Instrument as _;

/// Mirrors `postgres_exporter`'s `pg_stat_user_tables` collector:
/// Metrics are exported as `pg_stat_user_tables`_* with labels {`datname`, schemaname, relname}.
#[derive(Clone)]
pub struct StatUserTablesCollector {
    // Scan counts (cumulative)
    seq_scan: IntGaugeVec,
    seq_tup_read: IntGaugeVec,
    idx_scan: IntGaugeVec,
    idx_tup_fetch: IntGaugeVec,

    // Tuple change counters (cumulative)
    n_tup_ins: IntGaugeVec,
    n_tup_upd: IntGaugeVec,
    n_tup_del: IntGaugeVec,
    n_tup_hot_upd: IntGaugeVec,

    // Tuple visibility (gauges)
    n_live_tup: IntGaugeVec,
    n_dead_tup: IntGaugeVec,
    n_mod_since_analyze: IntGaugeVec,

    // Last maintenance times as epoch seconds (gauges)
    last_vacuum: IntGaugeVec,
    last_autovacuum: IntGaugeVec,
    last_analyze: IntGaugeVec,
    last_autoanalyze: IntGaugeVec,

    // Maintenance counters (cumulative)
    vacuum_count: IntGaugeVec,
    autovacuum_count: IntGaugeVec,
    analyze_count: IntGaugeVec,
    autoanalyze_count: IntGaugeVec,

    // Sizes
    index_size_bytes: IntGaugeVec,
    table_size_bytes: IntGaugeVec,

    // Block I/O Metrics (from pg_statio_user_tables)
    heap_blks_read: IntGaugeVec,
    heap_blks_hit: IntGaugeVec,
    idx_blks_read: IntGaugeVec,
    idx_blks_hit: IntGaugeVec,
    toast_blks_read: IntGaugeVec,
    toast_blks_hit: IntGaugeVec,
    tidx_blks_read: IntGaugeVec,
    tidx_blks_hit: IntGaugeVec,

    // Vacuum pressure derived from tuple counts and table size
    bloat_ratio: GaugeVec,
    dead_tuple_size_bytes: GaugeVec,

    // Autovacuum-specific metrics (Phase 1 enhancement)
    // These metrics enable predictive alerting and prevent wraparound disasters
    
    // Time-based metrics (easier for alerting than epoch timestamps)
    last_autovacuum_seconds_ago: GaugeVec,   // Alert when >86400 (24h) - table not being maintained
    last_autoanalyze_seconds_ago: GaugeVec,  // Track analyze freshness
    never_autovacuumed: IntGaugeVec,         // 1 when the table has never been autovacuumed
    never_autoanalyzed: IntGaugeVec,         // 1 when the table has never been autoanalyzed

    // GOLD METRICS - Predict autovacuum triggers BEFORE they happen
    // Ratio: n_dead_tup / (threshold + scale_factor * reltuples), reltuples clamped at 0
    // Values: 0.0=clean, 0.8=warning, 1.0=trigger point, >1.0=overdue
    // Use these to prevent transaction ID wraparound emergencies!
    autovacuum_threshold_ratio: GaugeVec,    // THE critical metric for autovacuum monitoring
    autoanalyze_threshold_ratio: GaugeVec,   // Predict when autoanalyze will trigger
}

impl Default for StatUserTablesCollector {
    fn default() -> Self {
        Self::new()
    }
}

impl StatUserTablesCollector {
    /// Creates a new `UserTablesCollector`
    ///
    /// # Panics
    ///
    /// Panics if metric creation fails (should never happen with valid metric names)
    #[must_use]
    #[allow(clippy::expect_used)]
    pub fn new() -> Self {
        Self {
            seq_scan: int_metric("pg_stat_user_tables_seq_scan", "Number of sequential scans initiated on this table"),
            seq_tup_read: int_metric("pg_stat_user_tables_seq_tup_read", "Number of live rows fetched by sequential scans"),
            idx_scan: int_metric("pg_stat_user_tables_idx_scan", "Number of index scans initiated on this table"),
            idx_tup_fetch: int_metric("pg_stat_user_tables_idx_tup_fetch", "Number of live rows fetched by index scans"),
            n_tup_ins: int_metric("pg_stat_user_tables_n_tup_ins", "Number of rows inserted"),
            n_tup_upd: int_metric("pg_stat_user_tables_n_tup_upd", "Number of rows updated"),
            n_tup_del: int_metric("pg_stat_user_tables_n_tup_del", "Number of rows deleted"),
            n_tup_hot_upd: int_metric("pg_stat_user_tables_n_tup_hot_upd", "Number of rows HOT updated"),
            n_live_tup: int_metric("pg_stat_user_tables_n_live_tup", "Estimated number of live rows"),
            n_dead_tup: int_metric("pg_stat_user_tables_n_dead_tup", "Estimated number of dead rows"),
            n_mod_since_analyze: int_metric("pg_stat_user_tables_n_mod_since_analyze", "Estimated number of rows changed since last analyze"),
            last_vacuum: int_metric("pg_stat_user_tables_last_vacuum", "Last manual vacuum time (epoch seconds)"),
            last_autovacuum: int_metric("pg_stat_user_tables_last_autovacuum", "Last autovacuum time (epoch seconds)"),
            last_analyze: int_metric("pg_stat_user_tables_last_analyze", "Last manual analyze time (epoch seconds)"),
            last_autoanalyze: int_metric("pg_stat_user_tables_last_autoanalyze", "Last autoanalyze time (epoch seconds)"),
            vacuum_count: int_metric("pg_stat_user_tables_vacuum_count", "Number of times manually vacuumed"),
            autovacuum_count: int_metric("pg_stat_user_tables_autovacuum_count", "Number of times vacuumed by autovacuum"),
            analyze_count: int_metric("pg_stat_user_tables_analyze_count", "Number of times manually analyzed"),
            autoanalyze_count: int_metric("pg_stat_user_tables_autoanalyze_count", "Number of times analyzed by autovacuum"),
            index_size_bytes: int_metric("pg_stat_user_tables_index_size_bytes", "Total disk space used by indexes on this table, in bytes"),
            table_size_bytes: int_metric("pg_stat_user_tables_table_size_bytes", "Total disk space used by this table, in bytes"),
            bloat_ratio: gauge_metric("pg_stat_user_tables_bloat_ratio", "Estimated fraction of tuples awaiting vacuum (dead tuples / total tuples)"),
            dead_tuple_size_bytes: gauge_metric("pg_stat_user_tables_dead_tuple_size_bytes", "Table size multiplied by the estimated fraction of dead tuples awaiting vacuum"),
            last_autovacuum_seconds_ago: gauge_metric("pg_stat_user_tables_last_autovacuum_seconds_ago", "Seconds since last autovacuum (alert when > 86400)"),
            last_autoanalyze_seconds_ago: gauge_metric("pg_stat_user_tables_last_autoanalyze_seconds_ago", "Seconds since last autoanalyze (alert when > 86400)"),
            never_autovacuumed: int_metric("pg_stat_user_tables_never_autovacuumed", "Whether the table has never been autovacuumed (1 = never autovacuumed)"),
            never_autoanalyzed: int_metric("pg_stat_user_tables_never_autoanalyzed", "Whether the table has never been autoanalyzed (1 = never autoanalyzed)"),
            autovacuum_threshold_ratio: gauge_metric("pg_stat_user_tables_autovacuum_threshold_ratio", "Ratio of dead tuples to autovacuum threshold (0.0 clean, 1.0 trigger, >1.0 overdue)"),
            autoanalyze_threshold_ratio: gauge_metric("pg_stat_user_tables_autoanalyze_threshold_ratio", "Ratio of modified tuples to autoanalyze threshold (0.0 clean, 1.0 trigger, >1.0 overdue)"),
            heap_blks_read: int_metric("pg_stat_user_tables_heap_blks_read_total", "Number of disk blocks read from this table"),
            heap_blks_hit: int_metric("pg_stat_user_tables_heap_blks_hit_total", "Number of buffer hits in this table"),
            idx_blks_read: int_metric("pg_stat_user_tables_idx_blks_read_total", "Number of disk blocks read from all indexes on this table"),
            idx_blks_hit: int_metric("pg_stat_user_tables_idx_blks_hit_total", "Number of buffer hits in all indexes on this table"),
            toast_blks_read: int_metric("pg_stat_user_tables_toast_blks_read_total", "Number of disk blocks read from this table's TOAST table (if any)"),
            toast_blks_hit: int_metric("pg_stat_user_tables_toast_blks_hit_total", "Number of buffer hits in this table's TOAST table (if any)"),
            tidx_blks_read: int_metric("pg_stat_user_tables_tidx_blks_read_total", "Number of disk blocks read from this table's TOAST table indexes (if any)"),
            tidx_blks_hit: int_metric("pg_stat_user_tables_tidx_blks_hit_total", "Number of buffer hits in this table's TOAST table indexes (if any)"),
        }
    }

    fn reset_all(&self) {
        self.seq_scan.reset();
        self.seq_tup_read.reset();
        self.idx_scan.reset();
        self.idx_tup_fetch.reset();
        self.n_tup_ins.reset();
        self.n_tup_upd.reset();
        self.n_tup_del.reset();
        self.n_tup_hot_upd.reset();
        self.n_live_tup.reset();
        self.n_dead_tup.reset();
        self.n_mod_since_analyze.reset();
        self.last_vacuum.reset();
        self.last_autovacuum.reset();
        self.last_analyze.reset();
        self.last_autoanalyze.reset();
        self.vacuum_count.reset();
        self.autovacuum_count.reset();
        self.analyze_count.reset();
        self.autoanalyze_count.reset();
        self.index_size_bytes.reset();
        self.table_size_bytes.reset();
        self.bloat_ratio.reset();
        self.dead_tuple_size_bytes.reset();
        self.last_autovacuum_seconds_ago.reset();
        self.last_autoanalyze_seconds_ago.reset();
        self.never_autovacuumed.reset();
        self.never_autoanalyzed.reset();
        self.autovacuum_threshold_ratio.reset();
        self.autoanalyze_threshold_ratio.reset();
        self.heap_blks_read.reset();
        self.heap_blks_hit.reset();
        self.idx_blks_read.reset();
        self.idx_blks_hit.reset();
        self.toast_blks_read.reset();
        self.toast_blks_hit.reset();
        self.tidx_blks_read.reset();
        self.tidx_blks_hit.reset();
    }
}

const USER_TABLE_LABELS: [&str; 3] = ["datname", "schemaname", "relname"];

/// The two threshold ratios divide by a table's autovacuum trigger point, computed the
/// way the autovacuum launcher does: `threshold + scale_factor * reltuples`, where
/// `reltuples` is the planner's row estimate in `pg_class` as of the last `VACUUM` or
/// `ANALYZE` (a table never analyzed has -1 there, which counts as 0). It is not the
/// live-tuple counter: after a mass delete `n_live_tup` drops to 0 at once while
/// `reltuples` keeps the old size until the table is vacuumed, and the server's trigger
/// point stays where it was. They are computed for every table, including one with no
/// live rows; reporting 0 there hid the tables most due for a vacuum.
///
/// From `PostgreSQL` 18 the vacuum trigger point is capped by
/// `autovacuum_vacuum_max_threshold` (a table reloption or the server setting; a negative
/// value disables the cap). `current_setting(..., true)` yields NULL on a server without
/// the setting, and `LEAST` ignores a NULL, so older servers are unaffected.
///
/// Reloptions can set both terms to 0, which tells `PostgreSQL` to treat any dead (or
/// modified) tuple as due. The division is guarded for that case and falls back to a
/// divisor of 1, so such a table reports its tuple count: any work at all reads as at or
/// past the threshold. Unguarded, one such table raised `division by zero` and failed the
/// whole query for its database.
const STAT_USER_TABLES_QUERY: &str = r"
    SELECT
        current_database() AS datname,
        s.schemaname,
        s.relname,
        s.seq_scan::bigint,
        s.seq_tup_read::bigint,
        s.idx_scan::bigint,
        s.idx_tup_fetch::bigint,
        s.n_tup_ins::bigint,
        s.n_tup_upd::bigint,
        s.n_tup_del::bigint,
        s.n_tup_hot_upd::bigint,
        s.n_live_tup::bigint,
        s.n_dead_tup::bigint,
        s.n_mod_since_analyze::bigint,
        COALESCE(EXTRACT(EPOCH FROM s.last_vacuum)::bigint, 0)       AS last_vacuum_epoch,
        COALESCE(EXTRACT(EPOCH FROM s.last_autovacuum)::bigint, 0)  AS last_autovacuum_epoch,
        COALESCE(EXTRACT(EPOCH FROM s.last_analyze)::bigint, 0)     AS last_analyze_epoch,
        COALESCE(EXTRACT(EPOCH FROM s.last_autoanalyze)::bigint, 0) AS last_autoanalyze_epoch,
        s.vacuum_count::bigint,
        s.autovacuum_count::bigint,
        s.analyze_count::bigint,
        s.autoanalyze_count::bigint,
        pg_indexes_size(s.relid)::bigint AS index_size_bytes,
        pg_table_size(s.relid)::bigint   AS table_size_bytes,
        EXTRACT(EPOCH FROM (now() - s.last_autovacuum))::double precision AS last_autovacuum_seconds_ago,
        EXTRACT(EPOCH FROM (now() - s.last_autoanalyze))::double precision AS last_autoanalyze_seconds_ago,
        CASE WHEN s.last_autovacuum IS NULL THEN 1 ELSE 0 END::bigint AS never_autovacuumed,
        CASE WHEN s.last_autoanalyze IS NULL THEN 1 ELSE 0 END::bigint AS never_autoanalyzed,
        s.n_dead_tup::double precision /
        COALESCE(NULLIF(
            LEAST(
                COALESCE(
                    (
                        SELECT option_value::double precision
                        FROM pg_options_to_table(c.reloptions)
                        WHERE option_name = 'autovacuum_vacuum_threshold'
                    ),
                    current_setting('autovacuum_vacuum_threshold')::double precision
                ) +
                COALESCE(
                    (
                        SELECT option_value::double precision
                        FROM pg_options_to_table(c.reloptions)
                        WHERE option_name = 'autovacuum_vacuum_scale_factor'
                    ),
                    current_setting('autovacuum_vacuum_scale_factor')::double precision
                ) * GREATEST(c.reltuples, 0)::double precision,
                (
                    SELECT CASE WHEN cap.value >= 0 THEN cap.value END
                    FROM (
                        SELECT COALESCE(
                            (
                                SELECT option_value::double precision
                                FROM pg_options_to_table(c.reloptions)
                                WHERE option_name = 'autovacuum_vacuum_max_threshold'
                            ),
                            current_setting('autovacuum_vacuum_max_threshold', true)::double precision
                        ) AS value
                    ) AS cap
                )
            )
        , 0), 1) AS autovacuum_threshold_ratio,
        s.n_mod_since_analyze::double precision /
        COALESCE(NULLIF(
            COALESCE(
                (
                    SELECT option_value::double precision
                    FROM pg_options_to_table(c.reloptions)
                    WHERE option_name = 'autovacuum_analyze_threshold'
                ),
                current_setting('autovacuum_analyze_threshold')::double precision
            ) +
            COALESCE(
                (
                    SELECT option_value::double precision
                    FROM pg_options_to_table(c.reloptions)
                    WHERE option_name = 'autovacuum_analyze_scale_factor'
                ),
                current_setting('autovacuum_analyze_scale_factor')::double precision
            ) * GREATEST(c.reltuples, 0)::double precision
        , 0), 1) AS autoanalyze_threshold_ratio,
        COALESCE(io.heap_blks_read::bigint, 0) AS heap_blks_read,
        COALESCE(io.heap_blks_hit::bigint, 0) AS heap_blks_hit,
        COALESCE(io.idx_blks_read::bigint, 0) AS idx_blks_read,
        COALESCE(io.idx_blks_hit::bigint, 0) AS idx_blks_hit,
        COALESCE(io.toast_blks_read::bigint, 0) AS toast_blks_read,
        COALESCE(io.toast_blks_hit::bigint, 0) AS toast_blks_hit,
        COALESCE(io.tidx_blks_read::bigint, 0) AS tidx_blks_read,
        COALESCE(io.tidx_blks_hit::bigint, 0) AS tidx_blks_hit
    FROM pg_stat_user_tables s
    JOIN pg_class c ON c.oid = s.relid
    LEFT JOIN pg_statio_user_tables io ON io.relid = s.relid
    ";

#[derive(Clone, Debug)]
struct UserTableSample {
    datname: String,
    schemaname: String,
    relname: String,
    seq_scan: i64,
    seq_tup_read: i64,
    idx_scan: i64,
    idx_tup_fetch: i64,
    n_tup_ins: i64,
    n_tup_upd: i64,
    n_tup_del: i64,
    n_tup_hot_upd: i64,
    n_live_tup: i64,
    n_dead_tup: i64,
    n_mod_since_analyze: i64,
    last_vacuum_epoch: i64,
    last_autovacuum_epoch: i64,
    last_analyze_epoch: i64,
    last_autoanalyze_epoch: i64,
    vacuum_count: i64,
    autovacuum_count: i64,
    analyze_count: i64,
    autoanalyze_count: i64,
    index_size_bytes: i64,
    table_size_bytes: i64,
    last_autovacuum_seconds_ago: Option<f64>,
    last_autoanalyze_seconds_ago: Option<f64>,
    never_autovacuumed: i64,
    never_autoanalyzed: i64,
    autovacuum_threshold_ratio: f64,
    autoanalyze_threshold_ratio: f64,
    heap_blks_read: i64,
    heap_blks_hit: i64,
    idx_blks_read: i64,
    idx_blks_hit: i64,
    toast_blks_read: i64,
    toast_blks_hit: i64,
    tidx_blks_read: i64,
    tidx_blks_hit: i64,
}

#[allow(clippy::expect_used)]
fn int_metric(name: &str, help: &str) -> IntGaugeVec {
    IntGaugeVec::new(Opts::new(name, help), &USER_TABLE_LABELS)
        .expect("pg_stat_user_tables metric")
}

#[allow(clippy::expect_used)]
fn gauge_metric(name: &str, help: &str) -> GaugeVec {
    GaugeVec::new(Opts::new(name, help), &USER_TABLE_LABELS)
        .expect("pg_stat_user_tables metric")
}

impl Collector for StatUserTablesCollector {
    fn name(&self) -> &'static str {
        "stat_user_tables"
    }

    fn register_metrics(&self, registry: &Registry) -> Result<()> {
        registry.register(Box::new(self.seq_scan.clone()))?;
        registry.register(Box::new(self.seq_tup_read.clone()))?;
        registry.register(Box::new(self.idx_scan.clone()))?;
        registry.register(Box::new(self.idx_tup_fetch.clone()))?;
        registry.register(Box::new(self.n_tup_ins.clone()))?;
        registry.register(Box::new(self.n_tup_upd.clone()))?;
        registry.register(Box::new(self.n_tup_del.clone()))?;
        registry.register(Box::new(self.n_tup_hot_upd.clone()))?;
        registry.register(Box::new(self.n_live_tup.clone()))?;
        registry.register(Box::new(self.n_dead_tup.clone()))?;
        registry.register(Box::new(self.n_mod_since_analyze.clone()))?;
        registry.register(Box::new(self.last_vacuum.clone()))?;
        registry.register(Box::new(self.last_autovacuum.clone()))?;
        registry.register(Box::new(self.last_analyze.clone()))?;
        registry.register(Box::new(self.last_autoanalyze.clone()))?;
        registry.register(Box::new(self.vacuum_count.clone()))?;
        registry.register(Box::new(self.autovacuum_count.clone()))?;
        registry.register(Box::new(self.analyze_count.clone()))?;
        registry.register(Box::new(self.autoanalyze_count.clone()))?;
        registry.register(Box::new(self.index_size_bytes.clone()))?;
        registry.register(Box::new(self.table_size_bytes.clone()))?;
        registry.register(Box::new(self.bloat_ratio.clone()))?;
        registry.register(Box::new(self.dead_tuple_size_bytes.clone()))?;
        registry.register(Box::new(self.last_autovacuum_seconds_ago.clone()))?;
        registry.register(Box::new(self.last_autoanalyze_seconds_ago.clone()))?;
        registry.register(Box::new(self.never_autovacuumed.clone()))?;
        registry.register(Box::new(self.never_autoanalyzed.clone()))?;
        registry.register(Box::new(self.autovacuum_threshold_ratio.clone()))?;
        registry.register(Box::new(self.autoanalyze_threshold_ratio.clone()))?;
        registry.register(Box::new(self.heap_blks_read.clone()))?;
        registry.register(Box::new(self.heap_blks_hit.clone()))?;
        registry.register(Box::new(self.idx_blks_read.clone()))?;
        registry.register(Box::new(self.idx_blks_hit.clone()))?;
        registry.register(Box::new(self.toast_blks_read.clone()))?;
        registry.register(Box::new(self.toast_blks_hit.clone()))?;
        registry.register(Box::new(self.tidx_blks_read.clone()))?;
        registry.register(Box::new(self.tidx_blks_hit.clone()))?;
        Ok(())
    }

    #[instrument(skip(self, pool), level = "info", err, fields(collector="stat_user_tables", otel.kind="internal"))]
    fn collect_once<'a>(&'a self, pool: &'a PgPool) -> BoxFuture<'a, Result<Collected>> {
        Box::pin(async move {
            // 1) Discover databases (exclude templates and configured exclusions)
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

            // 2) Spawn one task per DB. The default DB reuses the shared pool; every other
            // database must pass through the global per-database connection limiter.
            let mut tasks = JoinSet::new();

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
                        db.statement = "SELECT ... FROM pg_stat_user_tables",
                        db.sql.table = "pg_stat_user_tables",
                        datname = %datname,
                        reuse_pool = use_shared
                    );

                    let db_query_permit = if use_shared {
                        None
                    } else {
                        Some(acquire_db_query_permit().await.map_err(|e| {
                            anyhow!(
                                "stat_user_tables: failed to acquire database query permit: {e}"
                            )
                        })?)
                    };

                    let rows_res: anyhow::Result<Vec<PgRow>> = if use_shared {
                        sqlx::query(STAT_USER_TABLES_QUERY)
                            .fetch_all(&shared_pool)
                            .instrument(query_span)
                            .await
                            .map_err(Into::into)
                    } else {
                        let Some(permit) = db_query_permit.as_ref() else {
                            return Err(anyhow!("stat_user_tables: missing database query permit"));
                        };
                        match open_db_connection(&datname, permit).await {
                            Ok(Some(mut conn)) => {
                                let result = sqlx::query(STAT_USER_TABLES_QUERY)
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

                    let rows = rows_res?;
                    let mut samples = Vec::with_capacity(rows.len());

                    for row in rows {
                        samples.push(UserTableSample {
                            datname: row
                                .try_get::<Option<String>, _>("datname")?
                                .unwrap_or_else(|| "[unknown]".to_string()),
                            schemaname: row.try_get("schemaname")?,
                            relname: row.try_get("relname")?,
                            seq_scan: row.try_get("seq_scan").unwrap_or(0),
                            seq_tup_read: row.try_get("seq_tup_read").unwrap_or(0),
                            idx_scan: row.try_get("idx_scan").unwrap_or(0),
                            idx_tup_fetch: row.try_get("idx_tup_fetch").unwrap_or(0),
                            n_tup_ins: row.try_get("n_tup_ins").unwrap_or(0),
                            n_tup_upd: row.try_get("n_tup_upd").unwrap_or(0),
                            n_tup_del: row.try_get("n_tup_del").unwrap_or(0),
                            n_tup_hot_upd: row.try_get("n_tup_hot_upd").unwrap_or(0),
                            n_live_tup: row.try_get("n_live_tup").unwrap_or(0),
                            n_dead_tup: row.try_get("n_dead_tup").unwrap_or(0),
                            n_mod_since_analyze: row.try_get("n_mod_since_analyze").unwrap_or(0),
                            last_vacuum_epoch: row.try_get("last_vacuum_epoch").unwrap_or(0),
                            last_autovacuum_epoch: row
                                .try_get("last_autovacuum_epoch")
                                .unwrap_or(0),
                            last_analyze_epoch: row.try_get("last_analyze_epoch").unwrap_or(0),
                            last_autoanalyze_epoch: row
                                .try_get("last_autoanalyze_epoch")
                                .unwrap_or(0),
                            vacuum_count: row.try_get("vacuum_count").unwrap_or(0),
                            autovacuum_count: row.try_get("autovacuum_count").unwrap_or(0),
                            analyze_count: row.try_get("analyze_count").unwrap_or(0),
                            autoanalyze_count: row.try_get("autoanalyze_count").unwrap_or(0),
                            index_size_bytes: row.try_get("index_size_bytes").unwrap_or(0),
                            table_size_bytes: row.try_get("table_size_bytes").unwrap_or(0),
                            last_autovacuum_seconds_ago: row
                                .try_get("last_autovacuum_seconds_ago")?,
                            last_autoanalyze_seconds_ago: row
                                .try_get("last_autoanalyze_seconds_ago")?,
                            never_autovacuumed: row.try_get("never_autovacuumed").unwrap_or(0),
                            never_autoanalyzed: row.try_get("never_autoanalyzed").unwrap_or(0),
                            autovacuum_threshold_ratio: row
                                .try_get("autovacuum_threshold_ratio")
                                .unwrap_or(0.0),
                            autoanalyze_threshold_ratio: row
                                .try_get("autoanalyze_threshold_ratio")
                                .unwrap_or(0.0),
                            heap_blks_read: row.try_get("heap_blks_read").unwrap_or(0),
                            heap_blks_hit: row.try_get("heap_blks_hit").unwrap_or(0),
                            idx_blks_read: row.try_get("idx_blks_read").unwrap_or(0),
                            idx_blks_hit: row.try_get("idx_blks_hit").unwrap_or(0),
                            toast_blks_read: row.try_get("toast_blks_read").unwrap_or(0),
                            toast_blks_hit: row.try_get("toast_blks_hit").unwrap_or(0),
                            tidx_blks_read: row.try_get("tidx_blks_read").unwrap_or(0),
                            tidx_blks_hit: row.try_get("tidx_blks_hit").unwrap_or(0),
                        });
                    }

                    Ok::<_, anyhow::Error>(Some(samples))
                });
                tasks.spawn(task.instrument(Span::current()));
            }

            let mut all_samples = Vec::new();
            let mut failures = Vec::new();
            let mut failed_db_count = 0;
            while let Some(joined) = tasks.join_next().await {
                match joined {
                    Ok(Ok(Some(samples))) => {
                        all_samples.extend(samples);
                    }
                    Ok(Ok(None)) => num_dbs -= 1,
                    Ok(Err(e)) => {
                        error!(error=?e, "stat_user_tables: task returned error");
                        failures.push(e.to_string());
                        failed_db_count += 1;
                    }
                    Err(e) => {
                        error!(error=?e, "stat_user_tables: task join error");
                        failures.push(e.to_string());
                        failed_db_count += 1;
                    }
                }
            }

            if all_databases_failed(num_dbs, failed_db_count) {
                return Err(anyhow!(
                    "stat_user_tables collection failed for ALL {failed_db_count} database task(s): {}",
                    failures.join("; ")
                ));
            }

            if !failures.is_empty() {
                error!(
                    failed_databases = failed_db_count,
                    errors = %failures.join("; "),
                    "stat_user_tables: continuing with partial snapshot after per-database failures"
                );
            }

            self.reset_all();

            for sample in &all_samples {
                let labels = [&sample.datname, &sample.schemaname, &sample.relname];

                self.seq_scan.with_label_values(&labels).set(sample.seq_scan);
                self.seq_tup_read.with_label_values(&labels).set(sample.seq_tup_read);
                self.idx_scan.with_label_values(&labels).set(sample.idx_scan);
                self.idx_tup_fetch.with_label_values(&labels).set(sample.idx_tup_fetch);

                self.n_tup_ins.with_label_values(&labels).set(sample.n_tup_ins);
                self.n_tup_upd.with_label_values(&labels).set(sample.n_tup_upd);
                self.n_tup_del.with_label_values(&labels).set(sample.n_tup_del);
                self.n_tup_hot_upd.with_label_values(&labels).set(sample.n_tup_hot_upd);

                self.n_live_tup.with_label_values(&labels).set(sample.n_live_tup);
                self.n_dead_tup.with_label_values(&labels).set(sample.n_dead_tup);
                self.n_mod_since_analyze.with_label_values(&labels).set(sample.n_mod_since_analyze);

                self.last_vacuum.with_label_values(&labels).set(sample.last_vacuum_epoch);
                self.last_autovacuum.with_label_values(&labels).set(sample.last_autovacuum_epoch);
                self.last_analyze.with_label_values(&labels).set(sample.last_analyze_epoch);
                self.last_autoanalyze.with_label_values(&labels).set(sample.last_autoanalyze_epoch);

                self.vacuum_count.with_label_values(&labels).set(sample.vacuum_count);
                self.autovacuum_count.with_label_values(&labels).set(sample.autovacuum_count);
                self.analyze_count.with_label_values(&labels).set(sample.analyze_count);
                self.autoanalyze_count.with_label_values(&labels).set(sample.autoanalyze_count);

                self.index_size_bytes.with_label_values(&labels).set(sample.index_size_bytes);
                self.table_size_bytes.with_label_values(&labels).set(sample.table_size_bytes);

                let total_tuples = sample.n_live_tup + sample.n_dead_tup;
                let bloat_ratio = if total_tuples > 0 {
                    i64_to_f64(sample.n_dead_tup) / i64_to_f64(total_tuples)
                } else {
                    0.0
                };
                let dead_size_estimate = if sample.table_size_bytes > 0 {
                    i64_to_f64(sample.table_size_bytes) * bloat_ratio
                } else {
                    0.0
                };

                self.bloat_ratio.with_label_values(&labels).set(bloat_ratio);
                self.dead_tuple_size_bytes.with_label_values(&labels).set(dead_size_estimate);
                self.never_autovacuumed.with_label_values(&labels).set(sample.never_autovacuumed);
                self.never_autoanalyzed.with_label_values(&labels).set(sample.never_autoanalyzed);

                if let Some(seconds) = sample.last_autovacuum_seconds_ago {
                    self.last_autovacuum_seconds_ago.with_label_values(&labels).set(seconds);
                }
                if let Some(seconds) = sample.last_autoanalyze_seconds_ago {
                    self.last_autoanalyze_seconds_ago.with_label_values(&labels).set(seconds);
                }

                self.autovacuum_threshold_ratio
                    .with_label_values(&labels)
                    .set(sample.autovacuum_threshold_ratio);
                self.autoanalyze_threshold_ratio
                    .with_label_values(&labels)
                    .set(sample.autoanalyze_threshold_ratio);

                self.heap_blks_read.with_label_values(&labels).set(sample.heap_blks_read);
                self.heap_blks_hit.with_label_values(&labels).set(sample.heap_blks_hit);
                self.idx_blks_read.with_label_values(&labels).set(sample.idx_blks_read);
                self.idx_blks_hit.with_label_values(&labels).set(sample.idx_blks_hit);
                self.toast_blks_read.with_label_values(&labels).set(sample.toast_blks_read);
                self.toast_blks_hit.with_label_values(&labels).set(sample.toast_blks_hit);
                self.tidx_blks_read.with_label_values(&labels).set(sample.tidx_blks_read);
                self.tidx_blks_hit.with_label_values(&labels).set(sample.tidx_blks_hit);

                debug!(
                    datname=%sample.datname,
                    schema=%sample.schemaname,
                    table=%sample.relname,
                    "updated pg_stat_user_tables metrics"
                );
            }

            Ok(Collected::Fresh)
        })
    }

    /// Delegates to the existing full reset.
    fn reset_metrics(&self) {
        self.reset_all();
    }
}

#[cfg(test)]
mod tests {
    use super::STAT_USER_TABLES_QUERY;

    #[test]
    fn test_stat_user_tables_query_honors_reloptions() {
        assert!(
            STAT_USER_TABLES_QUERY.contains("pg_options_to_table(c.reloptions)"),
            "query should resolve per-table reloptions"
        );
        assert!(
            STAT_USER_TABLES_QUERY.contains("autovacuum_vacuum_threshold"),
            "query should include vacuum threshold override handling"
        );
        assert!(
            STAT_USER_TABLES_QUERY.contains("autovacuum_analyze_threshold"),
            "query should include analyze threshold override handling"
        );
    }

    #[test]
    fn test_stat_user_tables_query_marks_never_autovacuumed_tables() {
        assert!(
            STAT_USER_TABLES_QUERY.contains("never_autovacuumed"),
            "query should expose never_autovacuumed flag"
        );
        assert!(
            STAT_USER_TABLES_QUERY.contains("never_autoanalyzed"),
            "query should expose never_autoanalyzed flag"
        );
    }

    #[test]
    fn test_stat_user_tables_query_casts_maintenance_ages() {
        for column in ["last_autovacuum", "last_autoanalyze"] {
            assert!(
                STAT_USER_TABLES_QUERY.contains(&format!(
                    "EXTRACT(EPOCH FROM (now() - s.{column}))::double precision AS {column}_seconds_ago"
                )),
                "query should cast {column}_seconds_ago to double precision"
            );
        }
    }

    #[test]
    fn test_stat_user_tables_query_includes_block_io() {
        assert!(
            STAT_USER_TABLES_QUERY.contains("LEFT JOIN pg_statio_user_tables io ON io.relid = s.relid"),
            "query should left-join pg_statio_user_tables so tables without I/O rows are kept"
        );
        for column in [
            "heap_blks_read",
            "heap_blks_hit",
            "idx_blks_read",
            "idx_blks_hit",
            "toast_blks_read",
            "toast_blks_hit",
            "tidx_blks_read",
            "tidx_blks_hit",
        ] {
            assert!(
                STAT_USER_TABLES_QUERY.contains(&format!("COALESCE(io.{column}::bigint, 0) AS {column}")),
                "query should expose {column} as a COALESCE'd ::bigint aggregate"
            );
        }
    }
}
