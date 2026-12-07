//! Exercise catalog estimates in a non-default database with no extensions.
mod common;

use anyhow::{Context, Result, ensure};
use pg_exporter::{
    cli::{commands, dispatch::get_collector_config},
    collectors::registry::CollectorRegistry,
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
async fn catalog_estimates_survive_vacuum_and_fall_after_compaction() -> Result<()> {
    let admin = common::create_test_pool().await?;
    let db = common::IsolatedTestDatabase::new("bloat").await?;
    let pool = db.pool();
    let name = db.database_name();
    let config = get_collector_config(&commands::new().try_get_matches_from([
        "pg_exporter",
        "--collector.bloat",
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
            include_str!("../src/collectors/bloat/estimates.sql"),
            ") estimates WHERE reason IS NULL"
        ))
        .bind(25_i32)
    };
    let missing_heaps = || {
        sqlx::query_scalar::<_, i64>(concat!(
            "SELECT skipped_count FROM (",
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
