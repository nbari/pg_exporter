//! Exercise catalog estimates in a non-default database with no extensions.
mod common;

use anyhow::{Context, Result, ensure};
use pg_exporter::{
    cli::{commands, dispatch::get_collector_config},
    collectors::{BloatCollector, Collector, registry::CollectorRegistry},
};
use sqlx::Row as _;
use std::time::Duration;

fn samples(payload: &str, database: &str, metric: &str) -> Result<Vec<(String, f64)>> {
    let prefix = format!("{metric}{{");
    let database_label = format!("datname=\"{database}\"");
    payload
        .lines()
        .filter(|line| line.starts_with(&prefix) && line.contains(&database_label))
        .map(|line| {
            let (labels, value) = line.rsplit_once(' ').context("missing sample value")?;
            Ok((labels.to_owned(), value.parse()?))
        })
        .collect()
}

fn only_value(payload: &str, database: &str, metric: &str, relation: &str) -> Result<f64> {
    let values = samples(payload, database, metric)?;
    ensure!(
        values.len() == 1,
        "expected one {metric} series for {database}: {values:?}"
    );
    let (labels, value) = values.into_iter().next().context("missing series")?;
    ensure!(
        labels.contains(relation),
        "unexpected labels for {metric}: {labels}"
    );
    Ok(value)
}

// PG14 reports cumulative statistics through a separate process. Wait for
// its report before checking what the exporter publishes.
async fn wait_for_dead_tuples(pool: &sqlx::PgPool, vacuumed: bool) -> Result<()> {
    let mut last_count = 0_i64;
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            last_count = sqlx::query_scalar(
                "SELECT n_dead_tup FROM pg_stat_user_tables WHERE relname='churn'",
            )
            .fetch_one(pool)
            .await?;
            if (vacuumed && last_count == 0) || (!vacuumed && last_count > 25_000) {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .with_context(|| format!("dead tuples after vacuum={vacuumed}: last count {last_count}"))?
}

#[tokio::test]
async fn bloat_reuses_snapshot_until_refresh_is_due() -> Result<()> {
    let admin = common::create_test_pool().await?;
    let closed = common::create_test_pool().await?;
    closed.close().await;
    let collector = BloatCollector::new();
    let registry = prometheus::Registry::new();
    collector.register_metrics(&registry)?;

    // A failed initial refresh must be retried on the next scrape.
    ensure!(collector.collect(&closed).await.is_err());
    collector.collect(&admin).await?;
    let snapshot = registry.gather();
    ensure!(!snapshot.is_empty());

    // A closed pool proves even database discovery is skipped on cache hits.
    tokio::time::pause();
    for _ in 0..45 {
        tokio::time::advance(Duration::from_secs(10)).await;
        collector.collect(&closed).await?;
        ensure!(registry.gather() == snapshot);
    }
    tokio::time::advance(Duration::from_secs(450)).await;
    ensure!(collector.collect(&closed).await.is_err());
    ensure!(collector.collect(&closed).await.is_err());
    tokio::time::resume();
    collector.collect(&admin).await?;
    collector.collect(&closed).await?;
    collector.reset_metrics();
    ensure!(registry.gather().is_empty());
    ensure!(collector.collect(&closed).await.is_err());
    Ok(())
}

#[tokio::test]
async fn bloat_refreshes_immediately_after_database_outage() -> Result<()> {
    let admin = common::create_test_pool().await?;
    let closed = common::create_test_pool().await?;
    closed.close().await;
    let config = get_collector_config(&commands::new().try_get_matches_from([
        "pg_exporter",
        "--collector.bloat",
        "--bloat.refresh-interval",
        "900",
    ])?)?;
    let registry = CollectorRegistry::new(&config);
    registry.collect_all(&admin).await?;
    let db = common::IsolatedTestDatabase::new("bloat_recovery").await?;
    let cached = registry.collect_all(&admin).await?;
    ensure!(samples(&cached, db.database_name(), "pg_bloat_stats_source")?.is_empty());
    let outage = registry.collect_all(&closed).await?;
    ensure!(outage.lines().any(|line| line == "pg_up 0"));
    let recovered = registry.collect_all(&admin).await?;
    stats_source_is(&recovered, db.database_name(), "pg_stats")?;
    db.cleanup().await
}

#[tokio::test]
async fn bloat_partial_refresh_retries_failed_database_on_first_due_scrape() -> Result<()> {
    let admin = common::create_test_pool().await?;
    let healthy: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(&admin)
        .await?;
    let db = common::IsolatedTestDatabase::new("bloat_partial").await?;
    // The estimate query fails in just this database: new sessions there run as
    // pg_monitor, which loses its only access to pg_stats. Keep one session that was
    // opened before the role change for the repair.
    let mut owner = db.pool().acquire().await?;
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "REVOKE SELECT ON pg_catalog.pg_stats FROM PUBLIC;
         ALTER DATABASE \"{}\" SET role TO 'pg_monitor'",
        db.database_name().replace('"', "\"\"")
    )))
    .execute(&mut *owner)
    .await?;
    let config = get_collector_config(&commands::new().try_get_matches_from([
        "pg_exporter",
        "--collector.bloat",
        "--bloat.refresh-interval",
        "3600",
    ])?)?;
    let registry = CollectorRegistry::new(&config);
    let partial = registry.collect_all(&admin).await?;
    ensure!(samples(&partial, &healthy, "pg_bloat_stats_source")?.len() == 1);
    ensure!(samples(&partial, db.database_name(), "pg_bloat_stats_source")?.is_empty());

    sqlx::query("GRANT SELECT ON pg_catalog.pg_stats TO PUBLIC")
        .execute(&mut *owner)
        .await?;
    drop(owner);
    // Past the default interval, but still within this collector's configured hour.
    tokio::time::pause();
    tokio::time::advance(Duration::from_mins(20)).await;
    tokio::time::resume();
    let cached = registry.collect_all(&admin).await?;
    ensure!(samples(&cached, db.database_name(), "pg_bloat_stats_source")?.is_empty());
    ensure!(
        samples(&cached, &healthy, "pg_bloat_stats_source")?
            == samples(&partial, &healthy, "pg_bloat_stats_source")?
    );

    tokio::time::pause();
    tokio::time::advance(Duration::from_hours(2)).await;
    tokio::time::resume();
    let recovered = registry.collect_all(&admin).await?;
    stats_source_is(&recovered, db.database_name(), "pg_stats")?;
    db.cleanup().await
}

#[tokio::test]
async fn catalog_estimates_survive_vacuum_and_fall_after_compaction() -> Result<()> {
    let admin = common::create_test_pool().await?;
    let db = common::IsolatedTestDatabase::new("bloat").await?;
    let pool = db.pool();
    let name = db.database_name();
    let config = get_collector_config(&commands::new().try_get_matches_from([
        "pg_exporter",
        "--collector.bloat",
        "--bloat.refresh-interval",
        "0",
        "--bloat.top-n",
        "1",
        "--collector.stat",
    ])?)?;
    let registry = CollectorRegistry::new(&config);

    for sql in [
        "CREATE TABLE churn (id int NOT NULL, payload text) WITH (fillfactor=60, autovacuum_enabled=false)",
        "INSERT INTO churn SELECT id, CASE WHEN id % 7 <> 0 THEN repeat('x', 128) END FROM generate_series(1, 40000) id",
        "CREATE UNIQUE INDEX churn_key ON churn(id) WITH (fillfactor=65)",
        "CREATE INDEX churn_partial ON churn(id) WHERE id < 5000",
        "CREATE INDEX churn_expr ON churn((id + 1))",
        "CREATE INDEX churn_hash ON churn USING hash(id)",
        "ANALYZE churn",
    ] {
        sqlx::query(sql).execute(pool).await?;
    }
    // Check exclusions before the top-one ranking can hide an unsupported index.
    let broad_config = get_collector_config(&commands::new().try_get_matches_from([
        "pg_exporter",
        "--collector.bloat",
        "--bloat.refresh-interval",
        "0",
        "--bloat.top-n",
        "10",
    ])?)?;
    let initial = CollectorRegistry::new(&broad_config)
        .collect_all(&admin)
        .await?;
    let table = "relname=\"churn\"";
    let index = "indexrelname=\"churn_key\"";
    ensure!(only_value(&initial, name, "pg_table_bloat_ratio", table)? < 0.15);
    ensure!(only_value(&initial, name, "pg_index_bloat_ratio", index)? < 0.15);

    // Closing the writer flushes its pending PG14 stats. A second ANALYZE
    // here could race the asynchronous statistics collector's DML report.
    let mut writer = pool.acquire().await?;
    sqlx::query("DELETE FROM churn WHERE id % 5 <> 0")
        .execute(&mut *writer)
        .await?;
    writer.close().await?;
    wait_for_dead_tuples(pool, false).await?;
    let before = registry.collect_all(&admin).await?;
    // These counters are estimates; the exact pre-vacuum fraction depends on
    // when PostgreSQL processes the insert and ANALYZE statistics reports.
    ensure!(only_value(&before, name, "pg_stat_user_tables_bloat_ratio", table)? > 0.1);

    sqlx::query("VACUUM (ANALYZE, INDEX_CLEANUP ON) churn")
        .execute(pool)
        .await?;
    wait_for_dead_tuples(pool, true).await?;
    let vacuumed = registry.collect_all(&admin).await?;
    ensure!(only_value(&vacuumed, name, "pg_stat_user_tables_bloat_ratio", table)? < 0.01);
    ensure!(only_value(&vacuumed, name, "pg_table_bloat_ratio", table)? > 0.6);
    ensure!(only_value(&vacuumed, name, "pg_index_bloat_ratio", index)? > 0.6);
    ensure!(only_value(&vacuumed, name, "pg_table_bloat_bytes", table)? > 1_000_000.0);
    ensure!(only_value(&vacuumed, name, "pg_index_bloat_bytes", index)? > 100_000.0);

    for sql in [
        "CREATE TABLE second_heap AS SELECT * FROM churn",
        "CREATE INDEX second_key ON second_heap(id)",
        "ANALYZE second_heap",
    ] {
        sqlx::query(sql).execute(pool).await?;
    }
    let ranked = registry.collect_all(&admin).await?;
    only_value(&ranked, name, "pg_table_bloat_ratio", table)?;
    only_value(&ranked, name, "pg_index_bloat_ratio", index)?;
    sqlx::query("DROP TABLE second_heap").execute(pool).await?;
    sqlx::query("VACUUM (FULL, ANALYZE) churn")
        .execute(pool)
        .await?;
    let compacted = registry.collect_all(&admin).await?;
    ensure!(only_value(&compacted, name, "pg_table_bloat_ratio", table)? < 0.15);
    ensure!(only_value(&compacted, name, "pg_index_bloat_ratio", index)? < 0.15);
    sqlx::query("DROP TABLE churn").execute(pool).await?;
    for sql in [
        "CREATE TABLE unanalyzed (payload text) WITH (autovacuum_enabled=false)",
        "ALTER TABLE unanalyzed ALTER COLUMN payload SET STATISTICS 0",
        "INSERT INTO unanalyzed SELECT repeat('x', 100) FROM generate_series(1, 1000)",
        "CREATE INDEX missing_width ON unanalyzed(payload)",
        "VACUUM (ANALYZE) unanalyzed",
    ] {
        sqlx::query(sql).execute(pool).await?;
    }
    let empty = registry.collect_all(&admin).await?;
    for metric in [
        "pg_table_bloat_bytes",
        "pg_table_bloat_ratio",
        "pg_index_bloat_bytes",
        "pg_index_bloat_ratio",
    ] {
        ensure!(samples(&empty, name, metric)?.is_empty());
    }
    db.cleanup().await
}

#[tokio::test]
async fn monitoring_role_estimates_only_relations_with_known_widths() -> Result<()> {
    let db = common::IsolatedTestDatabase::new("bloat_visibility").await?;
    let mut tx = db.pool().begin().await?;
    for sql in [
        "CREATE TABLE widths(id integer PRIMARY KEY, payload text)",
        "INSERT INTO widths SELECT i, i::text FROM generate_series(1,1000) i",
        "ANALYZE widths",
        "SET LOCAL ROLE pg_monitor",
    ] {
        sqlx::query(sql).execute(&mut *tx).await?;
    }

    // The integer primary key has a known width even without table read grants.
    let query = || {
        sqlx::query(concat!(
            "SELECT * FROM (",
            include_str!("../src/collectors/bloat/stats.sql"),
            include_str!("../src/collectors/bloat/estimates.sql"),
            ") estimates WHERE reason IS NULL"
        ))
        .bind(25_i32)
    };
    let missing_heaps = || {
        sqlx::query_scalar::<_, i64>(concat!(
            "SELECT skipped_count FROM (",
            include_str!("../src/collectors/bloat/stats.sql"),
            include_str!("../src/collectors/bloat/estimates.sql"),
            ") estimates WHERE kind='heap' AND reason='missing_stats'"
        ))
        .bind(25_i32)
    };
    ensure!(missing_heaps().fetch_one(&mut *tx).await? == 1);
    let rows = query().fetch_all(&mut *tx).await?;
    let [index] = rows.as_slice() else {
        anyhow::bail!("expected only the fixed-width index");
    };
    ensure!(index.try_get::<&str, _>("indexrelname")? == "widths_pkey");
    for sql in [
        "RESET ROLE",
        "GRANT SELECT (payload) ON widths TO pg_monitor",
        "SET LOCAL ROLE pg_monitor",
    ] {
        sqlx::query(sql).execute(&mut *tx).await?;
    }
    let rows = query().fetch_all(&mut *tx).await?;
    ensure!(rows.len() == 2);
    ensure!(missing_heaps().fetch_one(&mut *tx).await? == 0);
    let indexes: Vec<Option<String>> = rows
        .iter()
        .map(|r| r.try_get("indexrelname"))
        .collect::<sqlx::Result<_>>()?;
    ensure!(indexes.contains(&None));
    ensure!(
        indexes
            .iter()
            .any(|index| index.as_deref() == Some("widths_pkey"))
    );
    tx.rollback().await?;
    db.cleanup().await
}

#[tokio::test]
async fn skipped_relations_are_counted_once_before_ranking_and_clear_on_recovery() -> Result<()> {
    let admin = common::create_test_pool().await?;
    let db = common::IsolatedTestDatabase::new("bloat_skips").await?;
    let pool = db.pool();
    let config = get_collector_config(&commands::new().try_get_matches_from([
        "pg_exporter",
        "--collector.bloat",
        "--bloat.refresh-interval",
        "0",
        "--bloat.top-n",
        "1",
    ])?)?;
    let registry = CollectorRegistry::new(&config);
    let check_counts = |payload: &str,
                        missing: f64,
                        dropped: f64,
                        missing_indexes: f64,
                        unsupported: f64|
     -> Result<()> {
        let counts = samples(payload, db.database_name(), "pg_bloat_relations_skipped")?;
        ensure!(counts.len() == 4, "unexpected series: {counts:?}");
        for (kind, reason, expected) in [
            ("heap", "missing_stats", missing),
            ("heap", "dropped_column", dropped),
            ("index", "missing_stats", missing_indexes),
            ("index", "unsupported_type", unsupported),
        ] {
            let labels = format!("kind=\"{kind}\",reason=\"{reason}\"");
            ensure!(
                counts.iter().any(|(series, value)| series.contains(&labels)
                    && (value - expected).abs() < f64::EPSILON),
                "expected {labels}={expected}, got {counts:?}"
            );
        }
        Ok(())
    };
    check_counts(&registry.collect_all(&admin).await?, 0.0, 0.0, 0.0, 0.0)?;
    for sql in [
        "CREATE MATERIALIZED VIEW unpopulated AS SELECT 1 AS id WITH NO DATA",
        "CREATE TABLE columnless ()",
        "INSERT INTO columnless DEFAULT VALUES",
        "VACUUM (ANALYZE) columnless",
    ] {
        sqlx::query(sql).execute(pool).await?;
    }
    let headers_only = registry.collect_all(&admin).await?;
    only_value(
        &headers_only,
        db.database_name(),
        "pg_table_bloat_bytes",
        "relname=\"columnless\"",
    )?;
    for sql in [
        "CREATE TABLE name_key (label name PRIMARY KEY)",
        "INSERT INTO name_key VALUES ('one')",
        "ANALYZE name_key",
        "CREATE TABLE missing_a(a text, b text) WITH (autovacuum_enabled=false)",
        "CREATE TABLE missing_b(a text) WITH (autovacuum_enabled=false)",
        "CREATE TABLE dropped(a text, b text, c text) WITH (autovacuum_enabled=false)",
        "INSERT INTO missing_a VALUES ('a', 'b')",
        "INSERT INTO missing_b VALUES ('a')",
        "INSERT INTO dropped VALUES ('a', 'b', 'c')",
        "CREATE INDEX missing_idx ON missing_a(a,b)",
        "ALTER TABLE dropped DROP COLUMN a, DROP COLUMN b",
        "CREATE TABLE known_a AS SELECT 1 AS a",
        "CREATE TABLE known_b AS SELECT 2 AS b",
        "ANALYZE known_a",
        "ANALYZE known_b",
    ] {
        sqlx::query(sql).execute(pool).await?;
    }
    let partial = registry.collect_all(&admin).await?;
    check_counts(&partial, 2.0, 1.0, 1.0, 1.0)?;
    ensure!(samples(&partial, db.database_name(), "pg_table_bloat_bytes")?.len() == 1);
    for sql in [
        "ANALYZE missing_a",
        "ANALYZE missing_b",
        "DROP TABLE dropped",
        "DROP TABLE name_key",
    ] {
        sqlx::query(sql).execute(pool).await?;
    }
    check_counts(&registry.collect_all(&admin).await?, 0.0, 0.0, 0.0, 0.0)?;
    db.cleanup().await
}

#[tokio::test]
async fn unvalidated_not_null_still_requires_visible_null_statistics() -> Result<()> {
    let admin = common::create_test_pool().await?;
    let version: i32 = sqlx::query_scalar("SELECT current_setting('server_version_num')::int")
        .fetch_one(&admin)
        .await?;
    if version < 180_000 {
        return Ok(());
    }
    let db = common::IsolatedTestDatabase::new("bloat_not_null").await?;
    let mut tx = db.pool().begin().await?;
    for sql in [
        "CREATE TABLE nullable (n int)",
        "INSERT INTO nullable VALUES (NULL), (1)",
        "ALTER TABLE nullable ADD CONSTRAINT nn NOT NULL n NOT VALID",
        "CREATE INDEX nullable_idx ON nullable (n)",
        "ANALYZE nullable",
        "SET LOCAL ROLE pg_monitor",
    ] {
        sqlx::query(sql).execute(&mut *tx).await?;
    }
    let counts = || {
        sqlx::query_as::<_, (String, i64)>(concat!(
            "SELECT kind, skipped_count FROM (",
            include_str!("../src/collectors/bloat/stats.sql"),
            include_str!("../src/collectors/bloat/estimates.sql"),
            ") estimates WHERE reason='missing_stats' ORDER BY kind"
        ))
        .bind(25_i32)
    };
    ensure!(counts().fetch_all(&mut *tx).await? == [("heap".into(), 1), ("index".into(), 1)]);
    for sql in [
        "RESET ROLE",
        "DELETE FROM nullable WHERE n IS NULL",
        "ALTER TABLE nullable VALIDATE CONSTRAINT nn",
        "SET LOCAL ROLE pg_monitor",
    ] {
        sqlx::query(sql).execute(&mut *tx).await?;
    }
    ensure!(counts().fetch_all(&mut *tx).await? == [("heap".into(), 0), ("index".into(), 0)]);
    tx.rollback().await?;
    db.cleanup().await
}

fn stats_source_is(payload: &str, database: &str, source: &str) -> Result<()> {
    ensure!(
        only_value(
            payload,
            database,
            "pg_bloat_stats_source",
            &format!("source=\"{source}\"")
        )? > 0.5
    );
    Ok(())
}

fn missing_heaps(payload: &str, database: &str) -> Result<f64> {
    samples(payload, database, "pg_bloat_relations_skipped")?
        .into_iter()
        .find_map(|(labels, value)| {
            labels
                .contains("kind=\"heap\",reason=\"missing_stats\"")
                .then_some(value)
        })
        .context("missing heap skip count")
}

#[tokio::test]
async fn pg_monitor_helper_estimates_bloat_without_exposing_table_data() -> Result<()> {
    let admin = common::create_test_pool().await?;
    let db = common::IsolatedTestDatabase::new("bloat_helper").await?;
    let database = db.database_name();
    let mut writer = db.pool().acquire().await?;
    for sql in [
        "CREATE TABLE churn(id int PRIMARY KEY, payload text, note varchar) WITH (autovacuum_enabled=false)",
        "INSERT INTO churn SELECT i, repeat(md5(i::text), 3), CASE WHEN i % 7 <> 0 THEN i::text END FROM generate_series(1, 30000) i",
        "CREATE INDEX churn_note_idx ON churn(note)",
        "DELETE FROM churn WHERE id % 3 <> 0",
        "VACUUM (ANALYZE, INDEX_CLEANUP ON) churn",
        "CREATE TABLE private_rows(payload text) WITH (autovacuum_enabled=false)",
        "INSERT INTO private_rows VALUES ('private')",
        "ALTER TABLE private_rows ENABLE ROW LEVEL SECURITY",
        "ANALYZE private_rows",
    ] {
        sqlx::query(sql).execute(&mut *writer).await?;
    }
    // Newly opened scrape connections have the effective privileges of pg_monitor.
    // Keep the already-open writer session for installation and maintenance.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "ALTER DATABASE \"{}\" SET role TO 'pg_monitor'",
        database.replace('"', "\"\"")
    )))
    .execute(&admin)
    .await?;
    let config = get_collector_config(&commands::new().try_get_matches_from([
        "pg_exporter",
        "--collector.bloat",
        "--bloat.refresh-interval",
        "0",
    ])?)?;
    let registry = CollectorRegistry::new(&config);
    let table = "relname=\"churn\"";
    let before = registry.collect_all(&admin).await?;
    ensure!(samples(&before, database, "pg_table_bloat_bytes")?.is_empty());
    ensure!(missing_heaps(&before, database)? > 1.5);
    stats_source_is(&before, database, "pg_stats")?;

    sqlx::raw_sql(include_str!("../scripts/bloat-stats-helper.sql"))
        .execute(&mut *writer)
        .await?;
    let with_helper = registry.collect_all(&admin).await?;
    let bloat = only_value(&with_helper, database, "pg_table_bloat_bytes", table)?;
    let ratio = only_value(&with_helper, database, "pg_table_bloat_ratio", table)?;
    ensure!(bloat > 0.0 && ratio > 0.0 && ratio <= 1.0);
    ensure!(
        samples(&with_helper, database, "pg_index_bloat_bytes")?
            .iter()
            .any(
                |(labels, bytes)| labels.contains("indexrelname=\"churn_note_idx\"")
                    && *bytes > 0.0
            )
    );
    ensure!(missing_heaps(&with_helper, database)? < missing_heaps(&before, database)?);
    ensure!(
        missing_heaps(&with_helper, database)? > 0.5,
        "RLS table must still be skipped"
    );
    stats_source_is(&with_helper, database, "helper")?;

    sqlx::query("VACUUM (FULL, ANALYZE) churn")
        .execute(&mut *writer)
        .await?;
    let compact = registry.collect_all(&admin).await?;
    ensure!(only_value(&compact, database, "pg_table_bloat_bytes", table)? < bloat);

    sqlx::query("REVOKE EXECUTE ON FUNCTION pgexporter.column_stats() FROM pg_monitor")
        .execute(&mut *writer)
        .await?;
    let revoked = registry.collect_all(&admin).await?;
    ensure!(samples(&revoked, database, "pg_table_bloat_bytes")?.is_empty());
    stats_source_is(&revoked, database, "pg_stats")?;
    sqlx::raw_sql(
        "GRANT EXECUTE ON FUNCTION pgexporter.column_stats() TO pg_monitor;
         REVOKE USAGE ON SCHEMA pgexporter FROM pg_monitor",
    )
    .execute(&mut *writer)
    .await?;
    let no_usage = registry.collect_all(&admin).await?;
    stats_source_is(&no_usage, database, "pg_stats")?;
    drop(writer);
    db.cleanup().await
}

#[tokio::test]
async fn bloat_helper_only_exposes_approved_catalog_statistics() -> Result<()> {
    let db = common::IsolatedTestDatabase::new("bloat_helper_acl").await?;
    // The real script starts and commits its own transaction.
    sqlx::raw_sql(include_str!("../scripts/bloat-stats-helper.sql"))
        .execute(db.pool())
        .await?;
    let mut tx = db.pool().begin().await?;

    for sql in [
        "CREATE TABLE private_data(secret text)",
        "INSERT INTO private_data VALUES ('unreadable')",
        "ANALYZE private_data",
        "CREATE TABLE private_rls(secret text)",
        "INSERT INTO private_rls VALUES ('hidden by rls')",
        "ALTER TABLE private_rls ENABLE ROW LEVEL SECURITY",
        "ANALYZE private_rls",
        "CREATE TABLE protected_parent (id int, secret text) PARTITION BY RANGE (id)",
        "CREATE TABLE protected_child PARTITION OF protected_parent FOR VALUES FROM (0) TO (10)",
        "INSERT INTO protected_parent VALUES (1, 'hidden through parent')",
        "ALTER TABLE protected_parent ENABLE ROW LEVEL SECURITY",
        "ANALYZE protected_child",
        "SET LOCAL ROLE pg_monitor",
        "CREATE TEMP TABLE pg_statistic (stawidth int)",
    ] {
        sqlx::query(sql).execute(&mut *tx).await?;
    }
    let safe: bool = sqlx::query_scalar(
        "SELECT p.prosecdef AND 'search_path=pg_catalog, pg_temp' = ANY(p.proconfig)
           AND NOT EXISTS (SELECT FROM pg_catalog.aclexplode(p.proacl) WHERE grantee = 0)
         FROM pg_catalog.pg_proc p WHERE p.oid = 'pgexporter.column_stats()'::regprocedure",
    )
    .fetch_one(&mut *tx)
    .await?;
    ensure!(safe, "helper must pin search_path and revoke PUBLIC");
    let stats =
        sqlx::query("SELECT * FROM pgexporter.column_stats() WHERE tablename = 'private_data'")
            .fetch_one(&mut *tx)
            .await?;
    let columns: Vec<_> = stats.columns().iter().map(sqlx::Column::name).collect();
    ensure!(
        columns
            == [
                "schemaname",
                "tablename",
                "attname",
                "avg_width",
                "null_frac"
            ]
    );
    let rls_visible: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT FROM pgexporter.column_stats() WHERE tablename IN ('private_rls', 'protected_child'))",
    )
    .fetch_one(&mut *tx)
    .await?;
    ensure!(!rls_visible);

    let privileged_estimates = sqlx::query_scalar::<_, i64>(concat!(
        "SELECT count(*) FROM (",
        include_str!("../src/collectors/bloat/helper_stats.sql"),
        include_str!("../src/collectors/bloat/estimates.sql"),
        ") estimates WHERE relname IN ('private_rls', 'protected_child') AND indexrelname IS NULL"
    ));
    sqlx::query("RESET ROLE").execute(&mut *tx).await?;
    ensure!(
        privileged_estimates
            .bind(25_i32)
            .fetch_one(&mut *tx)
            .await?
            == 2
    );
    sqlx::query("SET LOCAL ROLE pg_monitor")
        .execute(&mut *tx)
        .await?;
    let denial = sqlx::query("SELECT secret FROM private_data")
        .fetch_one(&mut *tx)
        .await;
    ensure!(
        denial
            .err()
            .and_then(|e| e
                .as_database_error()?
                .code()
                .map(std::borrow::Cow::into_owned))
            .as_deref()
            == Some("42501")
    );
    tx.rollback().await?;
    db.cleanup().await
}

#[tokio::test]
async fn pg_read_all_data_exposes_statistics_for_non_rls_tables() -> Result<()> {
    let db = common::IsolatedTestDatabase::new("bloat_read_all").await?;
    let mut tx = db.pool().begin().await?;
    // The fixture name is unique to this test. The role and its grants roll
    // back with the transaction.
    let role = format!("\"{}\"", db.database_name().replace('"', "\"\""));
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE ROLE {role}; GRANT pg_monitor TO {role};"
    )))
    .execute(&mut *tx)
    .await?;
    for sql in [
        "CREATE SCHEMA app",
        "CREATE TABLE app.visible(payload text)",
        "CREATE TABLE app.protected(payload text)",
        "INSERT INTO app.visible VALUES ('example')",
        "INSERT INTO app.protected VALUES ('hidden')",
        "ALTER TABLE app.protected ENABLE ROW LEVEL SECURITY",
        "ANALYZE app.visible",
        "ANALYZE app.protected",
        "CREATE TABLE app.parent (id int, payload text) PARTITION BY RANGE(id)",
        "CREATE TABLE app.child PARTITION OF app.parent FOR VALUES FROM (0) TO (10)",
        "INSERT INTO app.parent VALUES (1, 'partition')",
        "ALTER TABLE app.parent ENABLE ROW LEVEL SECURITY",
        "ANALYZE app.child",
    ] {
        sqlx::query(sql).execute(&mut *tx).await?;
    }
    let names = || {
        sqlx::query_scalar::<_, String>(
            "SELECT DISTINCT tablename FROM pg_catalog.pg_stats WHERE schemaname = 'app' ORDER BY tablename",
        )
    };
    sqlx::query(sqlx::AssertSqlSafe(format!("SET LOCAL ROLE {role}")))
        .execute(&mut *tx)
        .await?;
    ensure!(names().fetch_all(&mut *tx).await?.is_empty());
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "RESET ROLE; GRANT pg_read_all_data TO {role}; SET LOCAL ROLE {role};"
    )))
    .execute(&mut *tx)
    .await?;
    ensure!(names().fetch_all(&mut *tx).await? == ["child", "visible"]);

    let allowed: i64 = sqlx::query_scalar("SELECT count(*) FROM app.visible")
        .fetch_one(&mut *tx)
        .await?;
    let hidden: i64 = sqlx::query_scalar("SELECT count(*) FROM app.protected")
        .fetch_one(&mut *tx)
        .await?;
    ensure!(allowed == 1 && hidden == 0);
    tx.rollback().await?;
    db.cleanup().await
}

const HELPER_SCRIPT: &str = include_str!("../scripts/bloat-stats-helper.sql");
/// The helper as release 0.24.0 installed it: no version marker, not re-runnable.
const HELPER_SCRIPT_0_24_0: &str = include_str!("support/bloat-stats-helper-0.24.0.sql");

fn bloat_registry() -> Result<CollectorRegistry> {
    let config = get_collector_config(&commands::new().try_get_matches_from([
        "pg_exporter",
        "--collector.bloat",
        "--bloat.refresh-interval",
        "0",
    ])?)?;
    Ok(CollectorRegistry::new(&config))
}

/// A bloated, analyzed table, so that a working statistics source yields an estimate.
async fn seed_churn(pool: &sqlx::PgPool) -> Result<()> {
    for sql in [
        "CREATE TABLE churn(id int PRIMARY KEY, payload text, note varchar) WITH (autovacuum_enabled=false)",
        "INSERT INTO churn SELECT i, repeat(md5(i::text), 3), CASE WHEN i % 7 <> 0 THEN i::text END FROM generate_series(1, 30000) i",
        "DELETE FROM churn WHERE id % 3 <> 0",
        "VACUUM (ANALYZE, INDEX_CLEANUP ON) churn",
    ] {
        sqlx::query(sql).execute(pool).await?;
    }
    Ok(())
}

fn helper_version(payload: &str, database: &str) -> Result<Option<f64>> {
    let values = samples(payload, database, "pg_bloat_helper_version")?;
    ensure!(
        values.len() <= 1,
        "one helper version per database: {values:?}"
    );
    Ok(values.into_iter().next().map(|(_, value)| value))
}

/// What the catalog says about the installed helper: how many `column_stats` functions
/// the schema holds, the recorded marker, and who may execute the function.
async fn installed_helper(pool: &sqlx::PgPool) -> Result<(i64, Option<String>, Vec<String>)> {
    let functions: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_catalog.pg_proc p
         JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
         WHERE n.nspname = 'pgexporter'",
    )
    .fetch_one(pool)
    .await?;
    let marker: Option<String> = sqlx::query_scalar(
        "SELECT pg_catalog.obj_description('pgexporter.column_stats()'::regprocedure, 'pg_proc')",
    )
    .fetch_one(pool)
    .await?;
    let grantees: Vec<String> = sqlx::query_scalar(
        "SELECT CASE WHEN acl.grantee = 0 THEN 'PUBLIC' ELSE acl.grantee::regrole::text END
         FROM pg_catalog.pg_proc p
         CROSS JOIN LATERAL pg_catalog.aclexplode(p.proacl) acl
         WHERE p.oid = 'pgexporter.column_stats()'::regprocedure
           AND acl.privilege_type = 'EXECUTE' AND acl.grantee <> p.proowner
         ORDER BY 1",
    )
    .fetch_all(pool)
    .await?;
    Ok((functions, marker, grantees))
}

/// Issue #51: the script is run again to upgrade. It must replace the helper of an
/// earlier release in place, record its version, and leave exactly one valid helper.
#[tokio::test]
async fn helper_script_upgrades_an_earlier_helper_and_can_be_run_again() -> Result<()> {
    let admin = common::create_test_pool().await?;
    let db = common::IsolatedTestDatabase::new("bloat_helper_up").await?;
    let database = db.database_name();
    seed_churn(db.pool()).await?;
    let registry = bloat_registry()?;

    let without = registry.collect_all(&admin).await?;
    ensure!(
        helper_version(&without, database)?.is_none(),
        "no helper, no version"
    );

    // The helper of 0.24.0 has the same function and no marker: it is used, as version 0.
    sqlx::raw_sql(HELPER_SCRIPT_0_24_0)
        .execute(db.pool())
        .await?;
    let earlier = registry.collect_all(&admin).await?;
    stats_source_is(&earlier, database, "helper")?;
    ensure!(helper_version(&earlier, database)? == Some(0.0));
    // That script could not be run twice; this is what the new one replaces.
    let mut conn = db.pool().acquire().await?;
    ensure!(
        sqlx::raw_sql(HELPER_SCRIPT_0_24_0)
            .execute(&mut *conn)
            .await
            .is_err()
    );
    sqlx::query("ROLLBACK").execute(&mut *conn).await?;
    drop(conn);

    for run in 1..=3 {
        sqlx::raw_sql(HELPER_SCRIPT)
            .execute(db.pool())
            .await
            .with_context(|| format!("run {run} of the helper script"))?;
        let (functions, marker, grantees) = installed_helper(db.pool()).await?;
        ensure!(functions == 1, "run {run} left {functions} functions");
        ensure!(marker.as_deref() == Some("pg_exporter bloat helper v1"));
        ensure!(
            grantees == ["pg_monitor"],
            "run {run}: only pg_monitor may execute the helper, got {grantees:?}"
        );
        let upgraded = registry.collect_all(&admin).await?;
        stats_source_is(&upgraded, database, "helper")?;
        ensure!(helper_version(&upgraded, database)? == Some(1.0));
        ensure!(
            only_value(
                &upgraded,
                database,
                "pg_table_bloat_bytes",
                "relname=\"churn\""
            )? > 0.0
        );
    }
    db.cleanup().await
}

/// A `pgexporter` schema that a superuser does not own is someone else's: the script
/// must fail and leave it untouched.
#[tokio::test]
async fn helper_script_does_not_adopt_a_schema_owned_by_another_role() -> Result<()> {
    let db = common::IsolatedTestDatabase::new("bloat_helper_own").await?;
    // Named after the test database, which is unique on this server.
    let role = format!("owner_{}", db.database_name());
    let mut conn = db.pool().acquire().await?;
    let outcome = async {
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "CREATE ROLE {role} NOSUPERUSER; CREATE SCHEMA pgexporter AUTHORIZATION {role}"
        )))
        .execute(&mut *conn)
        .await?;

        let refused = sqlx::raw_sql(HELPER_SCRIPT).execute(&mut *conn).await;
        sqlx::query("ROLLBACK").execute(&mut *conn).await?;
        let message = refused.err().map(|error| error.to_string());
        ensure!(
            message
                .as_deref()
                .is_some_and(|m| m.contains("not owned by a superuser")),
            "the script must refuse the schema: {message:?}"
        );
        let untouched: bool = sqlx::query_scalar(
            "SELECT NOT EXISTS (
                 SELECT FROM pg_catalog.pg_proc p
                 JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
                 WHERE n.nspname = 'pgexporter')
             AND NOT pg_catalog.has_schema_privilege('pg_monitor', 'pgexporter', 'USAGE')",
        )
        .fetch_one(&mut *conn)
        .await?;
        ensure!(untouched, "a refused install must change nothing");
        Ok(())
    }
    .await;
    // The role owns a schema in this database, so the schema goes first. A failed
    // cleanup fails the test after the scenario's own error.
    let dropped = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP SCHEMA IF EXISTS pgexporter CASCADE; DROP ROLE IF EXISTS {role}"
    )))
    .execute(&mut *conn)
    .await;
    drop(conn);
    let database_dropped = db.cleanup().await;
    outcome?;
    dropped?;
    database_dropped
}

/// `pg_monitor` may call the helper; it must not be able to grant that to other roles,
/// whatever the installer's default privileges say.
#[tokio::test]
async fn helper_script_leaves_pg_monitor_no_right_to_grant_the_helper() -> Result<()> {
    let db = common::IsolatedTestDatabase::new("bloat_helper_acl").await?;
    let mut conn = db.pool().acquire().await?;
    let outcome = async {
        sqlx::raw_sql(HELPER_SCRIPT).execute(&mut *conn).await?;
        sqlx::raw_sql(
            "ALTER DEFAULT PRIVILEGES IN SCHEMA pgexporter
                 GRANT EXECUTE ON FUNCTIONS TO pg_monitor WITH GRANT OPTION",
        )
        .execute(&mut *conn)
        .await?;
        // The upgrade drops and creates the function, so the default applies to it.
        sqlx::raw_sql(HELPER_SCRIPT).execute(&mut *conn).await?;

        let grants: Vec<(String, bool)> = sqlx::query_as(
            "SELECT acl.grantee::pg_catalog.regrole::text, acl.is_grantable
             FROM pg_catalog.pg_proc p
             CROSS JOIN LATERAL pg_catalog.aclexplode(p.proacl) acl
             WHERE p.oid = 'pgexporter.column_stats()'::pg_catalog.regprocedure
               AND acl.grantee <> p.proowner",
        )
        .fetch_all(&mut *conn)
        .await?;
        ensure!(
            grants == [("pg_monitor".to_string(), false)],
            "pg_monitor gets EXECUTE without the right to grant it: {grants:?}"
        );
        Ok(())
    }
    .await;
    drop(conn);
    let database_dropped = db.cleanup().await;
    outcome?;
    database_dropped
}

const HELPER_COLUMNS: &str = "schemaname pg_catalog.name, tablename pg_catalog.name, \
    attname pg_catalog.name, avg_width pg_catalog.int4, null_frac pg_catalog.float4";

/// Issue #51: a helper whose columns do not match what this release reads must not cost
/// the database its bloat series. The probe sees the mismatch in the catalog, and
/// `pg_stats` is used.
#[tokio::test]
async fn incompatible_helper_falls_back_to_pg_stats() -> Result<()> {
    let admin = common::create_test_pool().await?;
    let db = common::IsolatedTestDatabase::new("bloat_helper_bad").await?;
    let database = db.database_name();
    seed_churn(db.pool()).await?;
    sqlx::query("CREATE SCHEMA pgexporter")
        .execute(db.pool())
        .await?;
    let registry = bloat_registry()?;

    for (case, returns, body) in [
        ("not a table", "integer".to_string(), "SELECT 1"),
        (
            "a renamed column",
            "TABLE (schemaname pg_catalog.name, relname pg_catalog.name, attname pg_catalog.name, \
             avg_width pg_catalog.int4, null_frac pg_catalog.float4)"
                .to_string(),
            "SELECT NULL::name, NULL::name, NULL::name, NULL::int4, NULL::float4 WHERE false",
        ),
        (
            "another column type",
            "TABLE (schemaname pg_catalog.name, tablename pg_catalog.name, attname pg_catalog.name, \
             avg_width pg_catalog.text, null_frac pg_catalog.float4)"
                .to_string(),
            "SELECT NULL::name, NULL::name, NULL::name, NULL::text, NULL::float4 WHERE false",
        ),
        (
            "a missing column",
            "TABLE (schemaname pg_catalog.name, tablename pg_catalog.name, attname pg_catalog.name, \
             avg_width pg_catalog.int4)"
                .to_string(),
            "SELECT NULL::name, NULL::name, NULL::name, NULL::int4 WHERE false",
        ),
    ] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "DROP FUNCTION IF EXISTS pgexporter.column_stats();
             CREATE FUNCTION pgexporter.column_stats() RETURNS {returns}
             LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS '{body}'"
        )))
        .execute(db.pool())
        .await?;
        let payload = registry.collect_all(&admin).await?;
        stats_source_is(&payload, database, "pg_stats")
            .with_context(|| format!("{case}: the database keeps a statistics source"))?;
        ensure!(
            only_value(&payload, database, "pg_table_bloat_bytes", "relname=\"churn\"")? > 0.0,
            "{case}: the database keeps its estimates"
        );
        ensure!(
            helper_version(&payload, database)? == Some(0.0),
            "{case}: the helper is reported as installed and unversioned"
        );
    }

    // A newer helper may return more columns; this release keeps using it.
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP FUNCTION pgexporter.column_stats();
         CREATE FUNCTION pgexporter.column_stats() RETURNS TABLE ({HELPER_COLUMNS}, n_distinct pg_catalog.float4)
         LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
         AS 'SELECT schemaname, tablename, attname, avg_width, null_frac, n_distinct FROM pg_catalog.pg_stats WHERE NOT inherited';
         COMMENT ON FUNCTION pgexporter.column_stats() IS 'pg_exporter bloat helper v7'"
    )))
    .execute(db.pool())
    .await?;
    let payload = registry.collect_all(&admin).await?;
    stats_source_is(&payload, database, "helper")?;
    ensure!(helper_version(&payload, database)? == Some(7.0));
    ensure!(
        only_value(
            &payload,
            database,
            "pg_table_bloat_bytes",
            "relname=\"churn\""
        )? > 0.0
    );
    db.cleanup().await
}

/// The probe and the estimate query are two statements, so a helper can change in
/// between. Each SQLSTATE such a helper can produce must end in the `pg_stats` fallback,
/// not in an error for the database. A helper with the right columns that raises the
/// SQLSTATE stands in for the race.
#[tokio::test]
async fn helper_errors_at_query_time_fall_back_to_pg_stats() -> Result<()> {
    let admin = common::create_test_pool().await?;
    let db = common::IsolatedTestDatabase::new("bloat_helper_err").await?;
    let database = db.database_name();
    seed_churn(db.pool()).await?;
    sqlx::query("CREATE SCHEMA pgexporter")
        .execute(db.pool())
        .await?;
    let registry = bloat_registry()?;

    for (sqlstate, meaning) in [
        ("42703", "undefined_column"),
        ("42804", "datatype_mismatch"),
        ("42883", "undefined_function"),
        ("42501", "insufficient_privilege"),
        ("3F000", "invalid_schema_name"),
    ] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "DROP FUNCTION IF EXISTS pgexporter.column_stats();
             CREATE FUNCTION pgexporter.column_stats() RETURNS TABLE ({HELPER_COLUMNS})
             LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
             AS $$ BEGIN RAISE EXCEPTION 'simulated {meaning}' USING ERRCODE = '{sqlstate}'; END $$"
        )))
        .execute(db.pool())
        .await?;
        let payload = registry.collect_all(&admin).await?;
        stats_source_is(&payload, database, "pg_stats")
            .with_context(|| format!("{sqlstate} ({meaning}) must fall back to pg_stats"))?;
        ensure!(
            only_value(
                &payload,
                database,
                "pg_table_bloat_bytes",
                "relname=\"churn\""
            )? > 0.0,
            "{sqlstate} ({meaning}): the database keeps its estimates"
        );
    }

    // The installed helper, and beside it a function of the same name that can also be
    // called without arguments: the probe accepts the helper, the call is ambiguous.
    sqlx::query("DROP FUNCTION pgexporter.column_stats()")
        .execute(db.pool())
        .await?;
    let mut conn = db.pool().acquire().await?;
    sqlx::raw_sql(HELPER_SCRIPT).execute(&mut *conn).await?;
    drop(conn);
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE FUNCTION pgexporter.column_stats(unused integer DEFAULT 0)
         RETURNS TABLE ({HELPER_COLUMNS}) LANGUAGE sql
         AS $$ SELECT NULL::name, NULL::name, NULL::name, NULL::int4, NULL::float4 WHERE false $$"
    )))
    .execute(db.pool())
    .await?;
    let payload = registry.collect_all(&admin).await?;
    stats_source_is(&payload, database, "pg_stats")
        .context("42725 (ambiguous_function) must fall back to pg_stats")?;
    ensure!(
        only_value(
            &payload,
            database,
            "pg_table_bloat_bytes",
            "relname=\"churn\""
        )? > 0.0,
        "42725 (ambiguous_function): the database keeps its estimates"
    );
    sqlx::query("DROP FUNCTION pgexporter.column_stats(integer)")
        .execute(db.pool())
        .await?;

    // Any other failure of the helper is still an error for this database, not a
    // silent switch of source.
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP FUNCTION pgexporter.column_stats();
         CREATE FUNCTION pgexporter.column_stats() RETURNS TABLE ({HELPER_COLUMNS})
         LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
         AS $$ BEGIN RAISE EXCEPTION 'simulated division_by_zero' USING ERRCODE = '22012'; END $$"
    )))
    .execute(db.pool())
    .await?;
    let payload = registry.collect_all(&admin).await?;
    ensure!(
        samples(&payload, database, "pg_bloat_stats_source")?.is_empty(),
        "an unrelated helper error must not be hidden behind pg_stats"
    );
    db.cleanup().await
}
