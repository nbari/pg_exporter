#![allow(clippy::expect_used)]
#![allow(clippy::indexing_slicing)]
#![allow(clippy::panic)]
#![allow(clippy::unwrap_used)]

//! Issue #54, end to end as an unprivileged role: a sequence the exporter role may not
//! read has no used ratio and is counted in `pg_sequences_unreadable`, instead of being
//! reported as a measured `0`.
//!
//! The collector reads its base connection options from a process-wide cell, and here
//! they have to belong to the unprivileged role. A separate test binary keeps that from
//! racing the other collector tests, which run as the administrative role.

use anyhow::{Result, ensure};
use pg_exporter::collectors::{Collector, sequences::SequencesCollector};
use prometheus::{Registry, proto::Metric};
use secrecy::SecretString;
use sqlx::postgres::PgPoolOptions;
use std::time::Duration;

mod common;

const PASSWORD: &str = "sequences_probe";

fn has_label(metric: &Metric, name: &str, value: &str) -> bool {
    metric
        .get_label()
        .iter()
        .any(|label| label.name() == name && label.value() == value)
}

fn gauge(registry: &Registry, family: &str, labels: &[(&str, &str)]) -> Option<f64> {
    registry
        .gather()
        .iter()
        .filter(|f| f.name() == family)
        .flat_map(prometheus::proto::MetricFamily::get_metric)
        .find(|metric| labels.iter().all(|(n, v)| has_label(metric, n, v)))
        .map(|metric| metric.get_gauge().value())
}

async fn scrape_as_role(dsn: &str) -> Result<Registry> {
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .acquire_timeout(Duration::from_secs(5))
        .connect(dsn)
        .await?;
    let registry = Registry::new();
    // Threshold 0 exports every readable sequence; an unreadable one reported as a
    // measured 0 would show up here.
    let collector = SequencesCollector::with_min_ratio(0.0);
    collector.register_metrics(&registry)?;
    let collected = collector.collect(&pool).await;
    pool.close().await;
    collected?;
    Ok(registry)
}

/// The role of the main README, `pg_monitor` and nothing else, and three sequences it
/// has no privilege on.
async fn seed(admin: &sqlx::PgPool, role: &str) -> Result<()> {
    for statement in [
        format!("CREATE ROLE {role} LOGIN PASSWORD '{PASSWORD}' NOSUPERUSER"),
        format!("GRANT pg_monitor TO {role}"),
        // 135 of 150 values: the nearly exhausted sequence the collector exists for.
        "CREATE SEQUENCE public.nearly_full MAXVALUE 150".to_string(),
        "SELECT setval('public.nearly_full', 135)".to_string(),
        // Eight steps from the end of the default descending range.
        "CREATE SEQUENCE public.descending INCREMENT BY -1".to_string(),
        "SELECT setval('public.descending', -9223372036854775800)".to_string(),
        "CREATE SEQUENCE public.never_used".to_string(),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .execute(admin)
            .await?;
    }
    Ok(())
}

/// `USAGE` alone also lets a role read the value, as in `pg_sequences` itself.
async fn usage_alone_is_enough(
    admin: &sqlx::PgPool,
    role: &str,
    dsn: &str,
    database: &str,
) -> Result<()> {
    for statement in [
        format!("REVOKE SELECT ON ALL SEQUENCES IN SCHEMA public FROM {role}"),
        format!("GRANT USAGE ON SEQUENCE public.nearly_full TO {role}"),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .execute(admin)
            .await?;
    }
    let registry = scrape_as_role(dsn).await?;
    ensure!(
        gauge(
            &registry,
            "pg_sequence_used_ratio",
            &[("datname", database), ("sequencename", "nearly_full")],
        ) == Some(0.9)
    );
    ensure!(
        gauge(
            &registry,
            "pg_sequences_unreadable",
            &[("datname", database)]
        ) == Some(2.0)
    );
    Ok(())
}

#[tokio::test]
async fn unreadable_sequences_are_counted_not_reported_as_zero() -> Result<()> {
    let test_db = common::IsolatedTestDatabase::new("sequences_priv").await?;
    let admin = test_db.pool();
    let database = test_db.database_name().to_string();

    let is_superuser: bool = sqlx::query_scalar(
        "SELECT COALESCE((SELECT rolsuper FROM pg_roles WHERE rolname = current_user), false)",
    )
    .fetch_one(admin)
    .await?;
    if !is_superuser {
        println!("not superuser, cannot create the unprivileged role - skipping");
        test_db.cleanup().await?;
        return Ok(());
    }

    // Named after the test database, which is unique on this server: process ids repeat
    // across the containers that can share it.
    let role = format!("role_{database}");

    let outcome = async {
        seed(admin, &role).await?;

        let dsn = test_db.dsn_for_role(&role, PASSWORD)?;
        pg_exporter::collectors::util::set_base_connect_options_from_dsn(&SecretString::new(
            dsn.clone().into(),
        ))?;

        // Without a grant the role sees `last_value` NULL for all three.
        let registry = scrape_as_role(&dsn).await?;
        let in_db = [("datname", database.as_str())];
        ensure!(
            gauge(&registry, "pg_sequence_used_ratio", &in_db).is_none(),
            "an unreadable sequence must not get a used ratio"
        );
        ensure!(
            gauge(&registry, "pg_sequences_unreadable", &in_db) == Some(3.0),
            "all three sequences are unreadable, got {:?}",
            gauge(&registry, "pg_sequences_unreadable", &in_db)
        );

        // SELECT on one sequence: it is measured, the other two stay counted.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "GRANT SELECT ON SEQUENCE public.nearly_full TO {role}"
        )))
        .execute(admin)
        .await?;
        let registry = scrape_as_role(&dsn).await?;
        let ratio = |name: &str| {
            gauge(
                &registry,
                "pg_sequence_used_ratio",
                &[("datname", database.as_str()), ("sequencename", name)],
            )
        };
        ensure!(
            ratio("nearly_full") == Some(0.9),
            "{:?}",
            ratio("nearly_full")
        );
        ensure!(ratio("descending").is_none() && ratio("never_used").is_none());
        ensure!(gauge(&registry, "pg_sequences_unreadable", &in_db) == Some(2.0));

        // With the README's grant everything is readable: the descending sequence is
        // measured towards min_value and the unused one is a real zero.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "GRANT SELECT ON ALL SEQUENCES IN SCHEMA public TO {role}"
        )))
        .execute(admin)
        .await?;
        let registry = scrape_as_role(&dsn).await?;
        let ratio = |name: &str| {
            gauge(
                &registry,
                "pg_sequence_used_ratio",
                &[("datname", database.as_str()), ("sequencename", name)],
            )
        };
        ensure!(ratio("nearly_full") == Some(0.9));
        ensure!(
            ratio("descending").is_some_and(|value| value > 0.999_999 && value <= 1.0),
            "{:?}",
            ratio("descending")
        );
        ensure!(
            ratio("never_used") == Some(0.0),
            "{:?}",
            ratio("never_used")
        );
        ensure!(gauge(&registry, "pg_sequences_unreadable", &in_db) == Some(0.0));

        usage_alone_is_enough(admin, &role, &dsn, &database).await?;

        Ok::<(), anyhow::Error>(())
    }
    .await;

    // The role owns nothing; its grants go with the database. Both cleanups run whatever
    // the other one did, and a failed cleanup fails the test after the scenario's own error.
    let database_dropped = test_db.cleanup().await;
    let role_dropped = async {
        let admin = sqlx::PgPool::connect(&common::get_test_dsn()).await?;
        let dropped = sqlx::query(sqlx::AssertSqlSafe(format!("DROP ROLE IF EXISTS {role}")))
            .execute(&admin)
            .await;
        admin.close().await;
        dropped.map(|_| ()).map_err(anyhow::Error::from)
    }
    .await;
    outcome?;
    database_dropped?;
    role_dropped
}
