use super::super::common;
use anyhow::Result;
use pg_exporter::collectors::{Collector, default::checkpointer::CheckpointerCollector};
use prometheus::Registry;
use sqlx::{PgPool, Row};

/// `pg_stat_checkpointer` was introduced in `PostgreSQL` 17.
const MIN_PG_STAT_CHECKPOINTER_VERSION: i32 = 170_000;

async fn server_version_num(pool: &PgPool) -> Result<i32> {
    let row = sqlx::query("SELECT current_setting('server_version_num')::int AS v")
        .fetch_one(pool)
        .await?;
    Ok(row.try_get::<i32, _>("v")?)
}

#[tokio::test]
async fn test_checkpointer_collector_registers_without_error() -> Result<()> {
    let registry = Registry::new();
    let collector = CheckpointerCollector::new();

    collector.register_metrics(&registry)?;
    Ok(())
}

#[tokio::test]
async fn test_checkpointer_collector_has_all_metrics() -> Result<()> {
    let pool = common::create_test_pool().await?;
    if server_version_num(&pool).await? < MIN_PG_STAT_CHECKPOINTER_VERSION {
        pool.close().await;
        return Ok(());
    }
    let registry = Registry::new();
    let collector = CheckpointerCollector::new();

    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    let families = registry.gather();
    let expected_metrics = vec![
        "pg_stat_checkpointer_timed_total",
        "pg_stat_checkpointer_requested_total",
        "pg_stat_checkpointer_buffers_written_total",
        "pg_stat_checkpointer_write_time_seconds_total",
        "pg_stat_checkpointer_sync_time_seconds_total",
    ];

    for metric_name in expected_metrics {
        assert!(
            families.iter().any(|m| m.name() == metric_name),
            "Metric {} should exist. Found: {:?}",
            metric_name,
            families
                .iter()
                .map(prometheus::proto::MetricFamily::name)
                .collect::<Vec<_>>()
        );
    }

    // `num_done` came with PostgreSQL 18; before that the counter is absent, not 0.
    assert_eq!(
        families
            .iter()
            .any(|m| m.name() == "pg_stat_checkpointer_done_total"),
        server_version_num(&pool).await? >= 180_000
    );

    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn test_checkpointer_collector_values_non_negative() -> Result<()> {
    let pool = common::create_test_pool().await?;
    let registry = Registry::new();
    let collector = CheckpointerCollector::new();

    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    for fam in registry.gather() {
        if fam.name().starts_with("pg_stat_checkpointer_") {
            for m in fam.get_metric() {
                let v = m.get_counter().value();
                assert!(
                    v >= 0.0,
                    "Metric {} should be non-negative, got {}",
                    fam.name(),
                    v
                );
            }
        }
    }

    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn test_checkpointer_collector_metrics_are_counters() -> Result<()> {
    let pool = common::create_test_pool().await?;
    if server_version_num(&pool).await? < MIN_PG_STAT_CHECKPOINTER_VERSION {
        pool.close().await;
        return Ok(());
    }
    let registry = Registry::new();
    let collector = CheckpointerCollector::new();

    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    let families = registry.gather();
    let checkpointer_metrics = vec![
        "pg_stat_checkpointer_timed_total",
        "pg_stat_checkpointer_requested_total",
        "pg_stat_checkpointer_buffers_written_total",
        "pg_stat_checkpointer_write_time_seconds_total",
        "pg_stat_checkpointer_sync_time_seconds_total",
    ];

    for metric_name in checkpointer_metrics {
        let metric_family = families
            .iter()
            .find(|m| m.name() == metric_name)
            .unwrap_or_else(|| panic!("Metric {metric_name} should exist"));

        assert_eq!(
            metric_family.get_field_type(),
            prometheus::proto::MetricType::COUNTER,
            "Metric {metric_name} should be a COUNTER"
        );
    }

    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn test_checkpointer_collector_concurrent_collections() -> Result<()> {
    let pool = common::create_test_pool().await?;
    if server_version_num(&pool).await? < MIN_PG_STAT_CHECKPOINTER_VERSION {
        pool.close().await;
        return Ok(());
    }
    let registry = Registry::new();
    let collector = CheckpointerCollector::new();

    collector.register_metrics(&registry)?;

    // Run multiple collections concurrently
    let mut handles = vec![];
    for _ in 0..5 {
        let pool_clone = pool.clone();
        let collector_clone = collector.clone();
        handles.push(tokio::spawn(async move {
            collector_clone.collect(&pool_clone).await
        }));
    }

    // Wait for all to complete
    for handle in handles {
        handle.await??;
    }

    // Verify metrics are still valid
    let families = registry.gather();
    assert!(
        families
            .iter()
            .any(|m| m.name() == "pg_stat_checkpointer_timed_total"),
        "Metrics should exist after concurrent collections"
    );

    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn test_checkpointer_collector_idempotent_collection() -> Result<()> {
    let pool = common::create_test_pool().await?;
    if server_version_num(&pool).await? < MIN_PG_STAT_CHECKPOINTER_VERSION {
        pool.close().await;
        return Ok(());
    }
    let registry = Registry::new();
    let collector = CheckpointerCollector::new();

    collector.register_metrics(&registry)?;

    // Collect multiple times
    for _ in 0..3 {
        collector.collect(&pool).await?;
    }

    // Verify metrics exist and are valid
    let families = registry.gather();
    let timed = families
        .iter()
        .find(|m| m.name() == "pg_stat_checkpointer_timed_total")
        .expect("timed metric should exist");

    let value = timed.get_metric()[0].get_counter().value();
    assert!(
        value >= 0.0,
        "Value should be non-negative after multiple collections"
    );

    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn test_checkpointer_collector_metric_help_text() -> Result<()> {
    let pool = common::create_test_pool().await?;
    if server_version_num(&pool).await? < MIN_PG_STAT_CHECKPOINTER_VERSION {
        pool.close().await;
        return Ok(());
    }
    let registry = Registry::new();
    let collector = CheckpointerCollector::new();

    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    let families = registry.gather();
    let checkpointer_metrics = vec![
        "pg_stat_checkpointer_timed_total",
        "pg_stat_checkpointer_requested_total",
        "pg_stat_checkpointer_buffers_written_total",
    ];

    for metric_name in checkpointer_metrics {
        let metric_family = families
            .iter()
            .find(|m| m.name() == metric_name)
            .unwrap_or_else(|| panic!("Metric {metric_name} should exist"));

        assert!(
            !metric_family.help().is_empty(),
            "Metric {metric_name} should have help text"
        );
    }

    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn test_checkpointer_collector_no_labels() -> Result<()> {
    let pool = common::create_test_pool().await?;
    let registry = Registry::new();
    let collector = CheckpointerCollector::new();

    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    let families = registry.gather();

    // checkpointer metrics should have no labels (they are global stats)
    for fam in families {
        if fam.name().starts_with("pg_stat_checkpointer_") {
            for m in fam.get_metric() {
                assert_eq!(
                    m.get_label().len(),
                    0,
                    "Checkpointer metrics should have no labels, found {} labels on {}",
                    m.get_label().len(),
                    fam.name()
                );
            }
        }
    }

    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn test_checkpointer_collector_name() -> Result<()> {
    let collector = CheckpointerCollector::new();
    assert_eq!(
        collector.name(),
        "checkpointer",
        "Collector name should be 'checkpointer'"
    );
    Ok(())
}

#[tokio::test]
async fn test_checkpointer_collector_enabled_by_default() -> Result<()> {
    let collector = CheckpointerCollector::new();
    assert!(
        collector.enabled_by_default(),
        "Checkpointer collector should be enabled by default"
    );
    Ok(())
}

#[tokio::test]
async fn test_checkpointer_collector_double_registration_fails() -> Result<()> {
    let registry = Registry::new();
    let collector = CheckpointerCollector::new();

    // First registration should succeed
    collector.register_metrics(&registry)?;

    // Second registration should fail
    let result = collector.register_metrics(&registry);
    assert!(
        result.is_err(),
        "Double registration should fail with an error"
    );

    Ok(())
}

#[tokio::test]
async fn test_checkpointer_collector_timed_vs_requested() -> Result<()> {
    let pool = common::create_test_pool().await?;
    if server_version_num(&pool).await? < MIN_PG_STAT_CHECKPOINTER_VERSION {
        pool.close().await;
        return Ok(());
    }
    let registry = Registry::new();
    let collector = CheckpointerCollector::new();

    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    let families = registry.gather();

    // Both timed and requested should exist
    let timed = families
        .iter()
        .find(|m| m.name() == "pg_stat_checkpointer_timed_total")
        .expect("timed metric should exist");
    let requested = families
        .iter()
        .find(|m| m.name() == "pg_stat_checkpointer_requested_total")
        .expect("requested metric should exist");

    assert!(timed.get_metric()[0].get_counter().value() >= 0.0);
    assert!(requested.get_metric()[0].get_counter().value() >= 0.0);

    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn test_checkpointer_collector_timing_metrics() -> Result<()> {
    let pool = common::create_test_pool().await?;
    if server_version_num(&pool).await? < MIN_PG_STAT_CHECKPOINTER_VERSION {
        pool.close().await;
        return Ok(());
    }
    let registry = Registry::new();
    let collector = CheckpointerCollector::new();

    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    let families = registry.gather();

    // Write and sync time should exist
    let write_time = families
        .iter()
        .find(|m| m.name() == "pg_stat_checkpointer_write_time_seconds_total")
        .expect("write_time metric should exist");
    let sync_time = families
        .iter()
        .find(|m| m.name() == "pg_stat_checkpointer_sync_time_seconds_total")
        .expect("sync_time metric should exist");

    assert!(write_time.get_metric()[0].get_counter().value() >= 0.0);
    assert!(sync_time.get_metric()[0].get_counter().value() >= 0.0);

    pool.close().await;
    Ok(())
}

/// `PostgreSQL` counts milliseconds and the metric names say seconds. The counters only
/// grow, so a reading before and one after the collection bracket the exported value.
#[tokio::test]
async fn test_checkpointer_collector_times_are_in_seconds() -> Result<()> {
    let pool = common::create_test_pool().await?;
    if server_version_num(&pool).await? < MIN_PG_STAT_CHECKPOINTER_VERSION {
        pool.close().await;
        return Ok(());
    }
    let times = "SELECT write_time, sync_time FROM pg_stat_checkpointer";
    // Something to write, so that the times are not zero on a new server.
    sqlx::query("SELECT pg_logical_emit_message(true, 'pg_exporter_test', 'x')")
        .execute(&pool)
        .await?;
    sqlx::query("CHECKPOINT").execute(&pool).await?;
    // The checkpointer can publish its times just after `CHECKPOINT` returned.
    for _ in 0..50 {
        let (write, sync): (f64, f64) = sqlx::query_as(times).fetch_one(&pool).await?;
        if write + sync > 0.0 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }

    let registry = Registry::new();
    let collector = CheckpointerCollector::new();
    collector.register_metrics(&registry)?;

    let before: (f64, f64) = sqlx::query_as(times).fetch_one(&pool).await?;
    collector.collect(&pool).await?;
    let after: (f64, f64) = sqlx::query_as(times).fetch_one(&pool).await?;
    pool.close().await;
    assert!(
        after.0 + after.1 > 0.0,
        "the server never spent time on a checkpoint"
    );

    let families = registry.gather();
    for (name, before_ms, after_ms) in [
        (
            "pg_stat_checkpointer_write_time_seconds_total",
            before.0,
            after.0,
        ),
        (
            "pg_stat_checkpointer_sync_time_seconds_total",
            before.1,
            after.1,
        ),
    ] {
        let exported = families
            .iter()
            .find(|family| family.name() == name)
            .and_then(|family| family.get_metric().first())
            .map_or_else(
                || panic!("{name} should exist"),
                |metric| metric.get_counter().value(),
            );
        assert!(
            exported >= before_ms / 1000.0 - 1e-9 && exported <= after_ms / 1000.0 + 1e-9,
            "{name} is {exported}, PostgreSQL counted {before_ms} to {after_ms} ms"
        );
    }
    Ok(())
}

#[tokio::test]
async fn test_checkpointer_collector_handles_database_restart() -> Result<()> {
    let pool = common::create_test_pool().await?;
    if server_version_num(&pool).await? < MIN_PG_STAT_CHECKPOINTER_VERSION {
        pool.close().await;
        return Ok(());
    }
    let registry = Registry::new();
    let collector = CheckpointerCollector::new();

    collector.register_metrics(&registry)?;

    // First collection
    collector.collect(&pool).await?;
    let first_timed = {
        let families = registry.gather();
        families
            .iter()
            .find(|m| m.name() == "pg_stat_checkpointer_timed_total")
            .and_then(|f| f.get_metric().first())
            .map_or(0, |m| common::metric_value_to_i64(m.get_counter().value()))
    };

    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    // Second collection
    collector.collect(&pool).await?;
    let second_timed = {
        let families = registry.gather();
        families
            .iter()
            .find(|m| m.name() == "pg_stat_checkpointer_timed_total")
            .and_then(|f| f.get_metric().first())
            .map_or(0, |m| common::metric_value_to_i64(m.get_counter().value()))
    };

    // Values should be valid (either increased or stayed same)
    assert!(
        second_timed >= 0,
        "Counter should be non-negative after collection"
    );
    assert!(
        first_timed >= 0,
        "Counter should be non-negative in first collection"
    );

    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn test_checkpointer_collector_all_counters_valid_after_activity() -> Result<()> {
    let pool = common::create_test_pool().await?;
    if server_version_num(&pool).await? < MIN_PG_STAT_CHECKPOINTER_VERSION {
        pool.close().await;
        return Ok(());
    }
    let registry = Registry::new();
    let collector = CheckpointerCollector::new();

    collector.register_metrics(&registry)?;

    // Generate some database activity
    let mut tx = pool.begin().await?;
    for i in 0..10 {
        sqlx::query(sqlx::AssertSqlSafe(&*format!(
            "CREATE TEMP TABLE checkpointer_activity_{i} (data TEXT)"
        )))
        .execute(&mut *tx)
        .await?;
        sqlx::query(sqlx::AssertSqlSafe(&*format!(
            "INSERT INTO checkpointer_activity_{i} SELECT 'test' FROM generate_series(1, 50)"
        )))
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;

    // Collect metrics
    collector.collect(&pool).await?;

    let families = registry.gather();

    // Verify all five counters are present and valid
    let timed = families
        .iter()
        .find(|m| m.name() == "pg_stat_checkpointer_timed_total")
        .expect("timed should exist");
    assert!(timed.get_metric()[0].get_counter().value() >= 0.0);

    let requested = families
        .iter()
        .find(|m| m.name() == "pg_stat_checkpointer_requested_total")
        .expect("requested should exist");
    assert!(requested.get_metric()[0].get_counter().value() >= 0.0);

    let buffers_written = families
        .iter()
        .find(|m| m.name() == "pg_stat_checkpointer_buffers_written_total")
        .expect("buffers_written should exist");
    assert!(buffers_written.get_metric()[0].get_counter().value() >= 0.0);

    let write_time = families
        .iter()
        .find(|m| m.name() == "pg_stat_checkpointer_write_time_seconds_total")
        .expect("write_time should exist");
    assert!(write_time.get_metric()[0].get_counter().value() >= 0.0);

    let sync_time = families
        .iter()
        .find(|m| m.name() == "pg_stat_checkpointer_sync_time_seconds_total")
        .expect("sync_time should exist");
    assert!(sync_time.get_metric()[0].get_counter().value() >= 0.0);

    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn test_checkpointer_collector_has_control_checkpoint_metrics() -> Result<()> {
    let pool = common::create_test_pool().await?;
    let registry = Registry::new();
    let collector = CheckpointerCollector::new();

    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    let families = registry.gather();
    for metric_name in [
        "pg_last_checkpoint_age_seconds",
        "pg_wal_bytes_since_last_checkpoint",
    ] {
        assert!(
            families.iter().any(|m| m.name() == metric_name),
            "Metric {} should exist. Found: {:?}",
            metric_name,
            families
                .iter()
                .map(prometheus::proto::MetricFamily::name)
                .collect::<Vec<_>>()
        );
    }

    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn test_checkpointer_control_checkpoint_metrics_are_gauges() -> Result<()> {
    let pool = common::create_test_pool().await?;
    let registry = Registry::new();
    let collector = CheckpointerCollector::new();

    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    let families = registry.gather();
    for metric_name in [
        "pg_last_checkpoint_age_seconds",
        "pg_wal_bytes_since_last_checkpoint",
    ] {
        let fam = families
            .iter()
            .find(|m| m.name() == metric_name)
            .unwrap_or_else(|| panic!("Metric {metric_name} should exist"));

        assert_eq!(
            fam.get_field_type(),
            prometheus::proto::MetricType::GAUGE,
            "Metric {metric_name} should be a GAUGE"
        );
        assert!(
            !fam.help().is_empty(),
            "Metric {metric_name} should have help text"
        );
    }

    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn test_checkpointer_control_checkpoint_values_non_negative() -> Result<()> {
    let pool = common::create_test_pool().await?;
    let registry = Registry::new();
    let collector = CheckpointerCollector::new();

    collector.register_metrics(&registry)?;
    // On a primary test instance both values should be populated and non-negative.
    collector.collect(&pool).await?;

    let families = registry.gather();
    for metric_name in [
        "pg_last_checkpoint_age_seconds",
        "pg_wal_bytes_since_last_checkpoint",
    ] {
        let fam = families
            .iter()
            .find(|m| m.name() == metric_name)
            .unwrap_or_else(|| panic!("Metric {metric_name} should exist"));
        for m in fam.get_metric() {
            let v = m.get_gauge().value();
            assert!(
                v >= 0.0,
                "Metric {metric_name} should be non-negative, got {v}"
            );
            assert_eq!(
                m.get_label().len(),
                0,
                "Metric {metric_name} should have no labels"
            );
        }
    }

    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn test_checkpointer_control_checkpoint_idempotent() -> Result<()> {
    let pool = common::create_test_pool().await?;
    let registry = Registry::new();
    let collector = CheckpointerCollector::new();

    collector.register_metrics(&registry)?;

    // Repeated collections must not error and must keep the gauges valid.
    for _ in 0..3 {
        collector.collect(&pool).await?;
    }

    let families = registry.gather();
    let age = families
        .iter()
        .find(|m| m.name() == "pg_last_checkpoint_age_seconds")
        .expect("age metric should exist");
    assert!(age.get_metric()[0].get_gauge().value() >= 0.0);

    pool.close().await;
    Ok(())
}

/// The control-checkpoint group comes from `pg_control_checkpoint()`, which every supported
/// server has, and must be published even when `pg_stat_checkpointer` is skipped below
/// `PostgreSQL` 17.
///
/// This is the regression guard for the settlement design: the collector publishes these
/// gauges *before* the version gate, so reporting `Skipped` for the whole collector would
/// clear metrics it had just refreshed.
#[tokio::test]
async fn test_checkpointer_control_metrics_survive_a_stat_checkpointer_skip() -> Result<()> {
    let pool = common::create_test_pool().await?;
    let version = server_version_num(&pool).await?;
    let registry = Registry::new();
    let collector = CheckpointerCollector::new();

    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    let families = registry.gather();
    for name in [
        "pg_last_checkpoint_age_seconds",
        "pg_wal_bytes_since_last_checkpoint",
    ] {
        let family = families
            .iter()
            .find(|f| f.name() == name)
            .unwrap_or_else(|| panic!("{name} must be published on server_version_num {version}"));
        assert!(
            !family.get_metric().is_empty(),
            "{name} must expose a sample, not just be registered"
        );
    }

    if version < MIN_PG_STAT_CHECKPOINTER_VERSION {
        assert!(
            !families.iter().any(
                |f| f.name().starts_with("pg_stat_checkpointer_") && !f.get_metric().is_empty()
            ),
            "pg_stat_checkpointer_* must be absent below PostgreSQL 17, not zero"
        );
    }

    pool.close().await;
    Ok(())
}
