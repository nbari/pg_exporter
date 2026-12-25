use super::super::common;
use anyhow::Result;
use pg_exporter::collectors::{Collector, activity::connections::ConnectionsCollector};
use prometheus::Registry;

#[tokio::test]
async fn test_connections_collector_registers_without_error() -> Result<()> {
    let collector = ConnectionsCollector::new();
    let registry = Registry::new();

    // Should not error
    collector.register_metrics(&registry)?;

    Ok(())
}

#[tokio::test]
async fn test_connections_collector_has_all_metrics() -> Result<()> {
    let pool = common::create_test_pool().await?;

    let collector = ConnectionsCollector::new();
    let registry = Registry::new();

    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    let metric_families = registry.gather();

    // Should have all connection metrics after collection
    let expected_metrics = vec![
        "pg_stat_activity_count",
        "pg_stat_activity_active_connections",
        "pg_stat_activity_idle_connections",
        "pg_stat_activity_waiting_connections",
        "pg_stat_activity_blocked_connections",
        "pg_stat_activity_on_cpu_backends",
    ];

    for metric_name in expected_metrics {
        let found = metric_families.iter().any(|m| m.name() == metric_name);
        assert!(found, "Metric {metric_name} should exist after collection");
    }

    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn test_connections_collector_collects_from_database() -> Result<()> {
    let pool = common::create_test_pool().await?;

    // Keep a connection active during the test by running a long query
    let mut conn = pool.acquire().await?;
    let query_handle = tokio::spawn(async move {
        // Run a 5-second sleep query to keep connection in 'active' state
        let _ = sqlx::query("SELECT pg_sleep(5)").execute(&mut *conn).await;
        conn
    });

    // Give the query time to start executing
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    let collector = ConnectionsCollector::new();
    let registry = Registry::new();

    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    let metric_families = registry.gather();

    // Should have at least one active connection (our test connection running pg_sleep)
    let active_conn = metric_families
        .iter()
        .find(|m| m.name() == "pg_stat_activity_active_connections")
        .expect("active_connections metric should exist");

    assert!(
        !active_conn.get_metric().is_empty(),
        "Should have active connections"
    );

    // Check total connections across all databases
    let total_connections: f64 = active_conn
        .get_metric()
        .iter()
        .map(|m| m.get_gauge().value())
        .sum();

    assert!(
        total_connections >= 1.0,
        "Should have at least one active connection, found: {total_connections}"
    );

    // Clean up - wait for the query to complete and release the connection
    // before closing the pool (sqlx 0.9's Pool::close waits for checked-out
    // connections to be returned).
    drop(query_handle.await?);

    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn test_connections_collector_tracks_connection_states() -> Result<()> {
    let pool = common::create_test_pool().await?;

    let collector = ConnectionsCollector::new();
    let registry = Registry::new();

    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    let metric_families = registry.gather();

    // pg_stat_activity_count should have state labels
    let count_metric = metric_families
        .iter()
        .find(|m| m.name() == "pg_stat_activity_count")
        .expect("count metric should exist");

    assert!(
        !count_metric.get_metric().is_empty(),
        "Should have connection counts"
    );

    // Check that metrics have datname and state labels
    for metric in count_metric.get_metric() {
        let labels: Vec<_> = metric.get_label().iter().collect();

        let has_datname = labels.iter().any(|l| l.name() == "datname");
        let has_state = labels.iter().any(|l| l.name() == "state");

        assert!(has_datname, "Metric should have datname label");
        assert!(has_state, "Metric should have state label");
    }

    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn test_connections_collector_name() {
    let collector = ConnectionsCollector::new();
    assert_eq!(collector.name(), "connections");
}

#[tokio::test]
async fn test_connections_collector_handles_concurrent_collections() -> Result<()> {
    let pool = common::create_test_pool().await?;

    let collector = ConnectionsCollector::new();
    let registry = Registry::new();

    collector.register_metrics(&registry)?;

    // Collect multiple times concurrently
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
async fn test_connections_collector_metrics_are_non_negative() -> Result<()> {
    let pool = common::create_test_pool().await?;

    let collector = ConnectionsCollector::new();
    let registry = Registry::new();

    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    let metric_families = registry.gather();

    // All connection counts should be non-negative
    for family in metric_families {
        if family.name().starts_with("pg_stat_activity_") {
            for metric in family.get_metric() {
                let value = metric.get_gauge().value();
                assert!(
                    value >= 0.0,
                    "Metric {} should be non-negative, got: {}",
                    family.name(),
                    value
                );
            }
        }
    }

    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn test_connections_collector_handles_query_error() -> Result<()> {
    use sqlx::postgres::PgPoolOptions;
    use std::time::Duration;

    let collector = ConnectionsCollector::new();
    let registry = Registry::new();
    collector.register_metrics(&registry)?;

    // Use a pool that will definitely fail (invalid port)
    // We use connect_lazy so the pool creation succeeds, but the first query will fail
    let pool = PgPoolOptions::new()
        .acquire_timeout(Duration::from_millis(100))
        .connect_lazy("postgresql://postgres:postgres@localhost:54321/postgres")
        .expect("failed to create lazy pool");

    // Collect should fail when it tries to execute queries
    let result = collector.collect(&pool).await;

    assert!(result.is_err(), "Should return error when query fails");

    // Regression guard: must NOT silently fallback to 100 max connections.
    // If collection fails before reading pg_settings, gauge should remain at its
    // initialization value (0), not a hardcoded default.
    let metric_families = registry.gather();
    let max_connections = metric_families
        .iter()
        .find(|m| m.name() == "pg_stat_activity_max_connections")
        .expect("pg_stat_activity_max_connections metric should exist");
    let first_sample = max_connections
        .get_metric()
        .first()
        .expect("pg_stat_activity_max_connections should have one sample");
    let gauge_value = common::metric_value_to_i64(first_sample.get_gauge().value());

    assert_eq!(
        gauge_value, 0,
        "max_connections must stay at 0 on error path, got {gauge_value}"
    );

    Ok(())
}

// An active query that burns CPU (no wait event) must be counted as on-CPU.
// Uses generate_series (CPU-bound, wait_event IS NULL) rather than pg_sleep,
// which would register a Timeout wait event and therefore NOT be on-CPU.
//
// The series is produced in the SELECT list, not in FROM. A function in FROM is
// materialized into a tuplestore that spills to disk: this statement then wrote
// about 300 MB of temporary files per second and, because the backend keeps running
// after the test abandons it, tens of gigabytes in CI. That also broke the temp
// collector's test, which reads the cluster-wide temporary-file footprint. In the
// SELECT list the rows are streamed and nothing is written.
#[tokio::test]
async fn test_connections_collector_detects_on_cpu_backend() -> Result<()> {
    let pool = common::create_test_pool().await?;

    let mut conn = pool.acquire().await?;
    // The test stops waiting after a few seconds but cannot cancel the statement, so
    // the server has to: without a timeout the backend burns a CPU for the full count.
    sqlx::query("SET statement_timeout = '30s'")
        .execute(&mut *conn)
        .await?;
    let query_handle = tokio::spawn(async move {
        // CPU-heavy aggregate; runs for many seconds with wait_event = NULL, giving
        // the poll loop below ample time to sample it as on-CPU.
        let _ =
            sqlx::query("SELECT count(*) FROM (SELECT generate_series(1, 2000000000)) AS streamed")
                .execute(&mut *conn)
                .await;
        conn
    });

    let collector = ConnectionsCollector::new();
    let registry = Registry::new();
    collector.register_metrics(&registry)?;

    // Poll until the backend is observed on-CPU (robust against scheduling/startup
    // latency under load) or time out after ~6s.
    let mut on_cpu_total = 0.0;
    for _ in 0..30 {
        tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;
        collector.collect(&pool).await?;
        on_cpu_total = registry
            .gather()
            .iter()
            .find(|m| m.name() == "pg_stat_activity_on_cpu_backends")
            .map_or(0.0, |f| {
                f.get_metric().iter().map(|m| m.get_gauge().value()).sum()
            });
        if on_cpu_total >= 1.0 {
            break;
        }
    }

    query_handle.abort();
    pool.close().await;

    assert!(
        on_cpu_total >= 1.0,
        "expected at least one on-CPU backend while a CPU-bound query runs, got {on_cpu_total}"
    );
    Ok(())
}

/// Without `pg_monitor` the sessions of other roles are hidden. Counting them as 0 made a
/// server that is out of connections look idle, so these metrics must be absent.
#[tokio::test]
async fn test_hidden_sessions_are_not_counted_as_zero() -> Result<()> {
    use pg_exporter::collectors::{
        activity::ActivityCollector, tls::connection_stats::ConnectionTlsCollector,
    };

    let admin = common::create_test_pool().await?;
    let role = format!("pgx_plain_{}", std::process::id());
    let run = |statement: String| {
        let admin = admin.clone();
        async move {
            sqlx::query(sqlx::AssertSqlSafe(statement.as_str()))
                .execute(&admin)
                .await
        }
    };
    run(format!("CREATE ROLE {role} LOGIN PASSWORD 'x'")).await?;

    let collected = async {
        let database: String = sqlx::query_scalar("SELECT current_database()::text")
            .fetch_one(&admin)
            .await?;
        let dsn = common::dsn_for_database_role(&common::get_test_dsn(), &database, &role, "x")?;
        let mut results = Vec::new();
        for grant in [false, true] {
            if grant {
                run(format!("GRANT pg_monitor TO {role}")).await?;
            }
            let pool = sqlx::PgPool::connect(&dsn).await?;
            let registry = Registry::new();
            let activity = ActivityCollector::new();
            let tls = ConnectionTlsCollector::new();
            activity.register_metrics(&registry)?;
            tls.register_metrics(&registry)?;
            activity.collect(&pool).await?;
            tls.collect(&pool).await?;
            pool.close().await;
            results.push(
                registry
                    .gather()
                    .iter()
                    .filter(|family| !family.get_metric().is_empty())
                    .map(|family| family.name().to_string())
                    .collect::<Vec<_>>(),
            );
        }
        anyhow::Ok(results)
    }
    .await;
    run(format!("DROP ROLE {role}")).await?;
    admin.close().await;

    let results = collected?;
    let [hidden, visible] = results.as_slice() else {
        panic!("expected two results, got {results:?}");
    };
    assert_eq!(hidden, &["pg_stat_activity_max_connections"]);
    for metric in [
        "pg_stat_activity_used_connections",
        "pg_stat_activity_utilization_ratio",
        "pg_stat_activity_active_connections",
        "pg_stat_activity_total_long_running",
        "pg_wait_event_type",
        "pg_ssl_connections_total",
    ] {
        assert!(
            visible.iter().any(|name| name == metric),
            "{metric} is missing with pg_monitor: {visible:?}"
        );
    }
    Ok(())
}
