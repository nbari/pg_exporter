use super::super::common;
use anyhow::Result;
use pg_exporter::collectors::{Collector, vacuum::stats::VacuumStatsCollector};
use prometheus::Registry;
use sqlx::postgres::PgPoolOptions;

#[tokio::test]
async fn test_vacuum_stats_collector_registers_without_error() -> Result<()> {
    let collector = VacuumStatsCollector::new();
    let registry = Registry::new();

    // Should not error when registering
    collector.register_metrics(&registry)?;

    Ok(())
}

#[tokio::test]
async fn test_vacuum_stats_collector_has_all_metrics_after_collection() -> Result<()> {
    let pool = common::create_test_pool().await?;

    let collector = VacuumStatsCollector::new();
    let registry = Registry::new();

    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    let metric_families = registry.gather();

    // Should have all vacuum stats metrics
    let expected_metrics = vec![
        "pg_vacuum_database_freeze_age_xids",
        "pg_vacuum_freeze_max_age_xids",
        "pg_vacuum_database_freeze_age_pct_of_max",
        "pg_vacuum_database_multixact_age",
        "pg_vacuum_multixact_freeze_max_age",
        "pg_vacuum_database_multixact_age_pct_of_max",
        "pg_vacuum_autovacuum_workers",
    ];

    for metric_name in expected_metrics {
        let found = metric_families.iter().any(|m| m.name() == metric_name);
        assert!(
            found,
            "Metric {} should exist. Found: {:?}",
            metric_name,
            metric_families
                .iter()
                .map(prometheus::proto::MetricFamily::name)
                .collect::<Vec<_>>()
        );
    }

    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn test_vacuum_stats_collector_freeze_max_age_is_reasonable() -> Result<()> {
    let pool = common::create_test_pool().await?;

    let collector = VacuumStatsCollector::new();
    let registry = Registry::new();

    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    let metric_families = registry.gather();

    // pg_vacuum_freeze_max_age_xids should be a reasonable value (default is 200M)
    let freeze_max = metric_families
        .iter()
        .find(|m| m.name() == "pg_vacuum_freeze_max_age_xids")
        .expect("pg_vacuum_freeze_max_age_xids should exist");

    let value = common::metric_value_to_i64(freeze_max.get_metric()[0].get_gauge().value());

    // Typical values are 200,000,000 (default) to 2,000,000,000
    assert!(
        (1_000_000..=2_100_000_000).contains(&value),
        "freeze_max_age should be between 1M and 2.1B, got {value}"
    );

    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn test_vacuum_stats_collector_freeze_age_percentage_is_valid() -> Result<()> {
    let pool = common::create_test_pool().await?;

    let collector = VacuumStatsCollector::new();
    let registry = Registry::new();

    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    let metric_families = registry.gather();

    // Freeze age percentage should be 0-100
    let freeze_pct = metric_families
        .iter()
        .find(|m| m.name() == "pg_vacuum_database_freeze_age_pct_of_max")
        .expect("pg_vacuum_database_freeze_age_pct_of_max should exist");

    for metric in freeze_pct.get_metric() {
        let value = common::metric_value_to_i64(metric.get_gauge().value());
        assert!(
            (0..=100).contains(&value),
            "Freeze age percentage should be 0-100, got {value}"
        );
    }

    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn test_vacuum_stats_collector_database_freeze_age_is_non_negative() -> Result<()> {
    let pool = common::create_test_pool().await?;

    let collector = VacuumStatsCollector::new();
    let registry = Registry::new();

    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    let metric_families = registry.gather();

    // Database freeze age should be non-negative
    let db_freeze_age = metric_families
        .iter()
        .find(|m| m.name() == "pg_vacuum_database_freeze_age_xids")
        .expect("pg_vacuum_database_freeze_age_xids should exist");

    for metric in db_freeze_age.get_metric() {
        let value = common::metric_value_to_i64(metric.get_gauge().value());
        assert!(
            value >= 0,
            "Database freeze age should be non-negative, got {value}"
        );
    }

    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn test_vacuum_stats_collector_autovacuum_workers_is_non_negative() -> Result<()> {
    let pool = common::create_test_pool().await?;

    let collector = VacuumStatsCollector::new();
    let registry = Registry::new();

    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    let metric_families = registry.gather();

    // Autovacuum workers should be non-negative
    let workers = metric_families
        .iter()
        .find(|m| m.name() == "pg_vacuum_autovacuum_workers")
        .expect("pg_vacuum_autovacuum_workers should exist");

    for metric in workers.get_metric() {
        let value = common::metric_value_to_i64(metric.get_gauge().value());
        assert!(
            value >= 0,
            "Autovacuum workers should be non-negative, got {value}"
        );
    }

    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn test_vacuum_stats_collector_metrics_have_datname_labels() -> Result<()> {
    let pool = common::create_test_pool().await?;

    let collector = VacuumStatsCollector::new();
    let registry = Registry::new();

    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    let metric_families = registry.gather();

    // Check that per-database metrics have "datname" label
    let db_metrics = vec![
        "pg_vacuum_database_freeze_age_xids",
        "pg_vacuum_database_freeze_age_pct_of_max",
        "pg_vacuum_autovacuum_workers",
    ];

    for metric_name in db_metrics {
        let metric_family = metric_families
            .iter()
            .find(|m| m.name() == metric_name)
            .unwrap_or_else(|| panic!("{metric_name} should exist"));

        for metric in metric_family.get_metric() {
            let has_datname = metric.get_label().iter().any(|l| l.name() == "datname");
            assert!(
                has_datname,
                "Metric {metric_name} should have 'datname' label"
            );
        }
    }

    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn test_vacuum_stats_collector_name() {
    let collector = VacuumStatsCollector::new();
    assert_eq!(collector.name(), "vacuum_stats");
}

#[tokio::test]
async fn test_vacuum_stats_collector_handles_concurrent_collection() -> Result<()> {
    let pool = common::create_test_pool().await?;

    let collector = VacuumStatsCollector::new();
    let registry = Registry::new();

    collector.register_metrics(&registry)?;

    // Collect concurrently
    let (r1, r2, r3) = tokio::join!(
        collector.collect(&pool),
        collector.collect(&pool),
        collector.collect(&pool)
    );

    // All should succeed
    r1?;
    r2?;
    r3?;

    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn test_vacuum_stats_collector_collects_from_test_database() -> Result<()> {
    let pool = common::create_test_pool().await?;

    let collector = VacuumStatsCollector::new();
    let registry = Registry::new();

    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    let metric_families = registry.gather();

    // Should have at least one database with freeze age
    let db_freeze_age = metric_families
        .iter()
        .find(|m| m.name() == "pg_vacuum_database_freeze_age_xids")
        .expect("pg_vacuum_database_freeze_age_xids should exist");

    assert!(
        !db_freeze_age.get_metric().is_empty(),
        "Should have freeze age metrics for at least one database"
    );

    pool.close().await;
    Ok(())
}

/// Any database can bring the cluster to a wraparound stop, so none may be missing: also
/// not a template, or one that does not accept connections. The test has its own database
/// because another test excludes `template0` and `template1` for the whole process.
#[tokio::test]
async fn test_vacuum_stats_collector_covers_template_databases() -> Result<()> {
    let pool = common::create_test_pool().await?;
    let database = format!("pgx_freeze_template_{}", std::process::id());
    let collector = VacuumStatsCollector::new();
    let registry = Registry::new();
    collector.register_metrics(&registry)?;

    let collected = async {
        for statement in [
            format!("CREATE DATABASE {database} TEMPLATE template0"),
            format!("ALTER DATABASE {database} IS_TEMPLATE true ALLOW_CONNECTIONS false"),
        ] {
            sqlx::query(sqlx::AssertSqlSafe(statement.as_str()))
                .execute(&pool)
                .await?;
        }
        collector.collect(&pool).await
    }
    .await;
    // A template cannot be dropped, and nothing may be left behind on a failure either.
    for statement in [
        format!("ALTER DATABASE {database} IS_TEMPLATE false"),
        format!("DROP DATABASE IF EXISTS {database}"),
    ] {
        let _ = sqlx::query(sqlx::AssertSqlSafe(statement.as_str()))
            .execute(&pool)
            .await;
    }
    pool.close().await;
    collected?;

    let families = registry.gather();
    for metric_name in [
        "pg_vacuum_database_freeze_age_xids",
        "pg_vacuum_database_freeze_age_pct_of_max",
        "pg_vacuum_database_multixact_age",
        "pg_vacuum_database_multixact_age_pct_of_max",
    ] {
        let found = families
            .iter()
            .filter(|family| family.name() == metric_name)
            .flat_map(prometheus::proto::MetricFamily::get_metric)
            .flat_map(prometheus::proto::Metric::get_label)
            .any(|label| label.name() == "datname" && label.value() == database);
        assert!(found, "{metric_name} has no series for {database}");
    }
    Ok(())
}

#[tokio::test]
async fn test_vacuum_stats_collector_preserves_last_good_snapshot_on_query_failure() -> Result<()> {
    let pool = common::create_test_pool().await?;

    let collector = VacuumStatsCollector::new();
    let registry = Registry::new();

    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    let initial_metric_families = registry.gather();
    let initial_sample_count = initial_metric_families
        .iter()
        .find(|m| m.name() == "pg_vacuum_database_freeze_age_xids")
        .map_or(0, |m| m.get_metric().len());
    assert!(
        initial_sample_count > 0,
        "expected initial freeze-age metrics before simulating failure"
    );

    pool.close().await;

    let broken_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_lazy("postgresql://localhost:1/does_not_exist")?;

    let result = collector.collect(&broken_pool).await;
    assert!(
        result.is_err(),
        "collection should fail against invalid pool"
    );

    let metric_families_after_failure = registry.gather();
    let sample_count_after_failure = metric_families_after_failure
        .iter()
        .find(|m| m.name() == "pg_vacuum_database_freeze_age_xids")
        .map_or(0, |m| m.get_metric().len());

    assert_eq!(
        sample_count_after_failure, initial_sample_count,
        "failed scrape should preserve the last good freeze-age snapshot"
    );

    broken_pool.close().await;
    Ok(())
}
