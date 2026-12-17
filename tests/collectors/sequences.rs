use super::common;
use anyhow::Result;
use pg_exporter::collectors::{Collector, sequences::SequencesCollector};
use prometheus::{Registry, proto::Metric};
use sqlx::Row;
use std::sync::atomic::{AtomicU64, Ordering};

static SEQUENCE_COUNTER: AtomicU64 = AtomicU64::new(1);

// Sequence fixtures live in per-test databases because other collector tests create and
// drop `SERIAL`-backed tables in the shared `postgres` database. `pg_sequences` resolves a
// sequence's value after its catalog scan; concurrent implicit-sequence DDL can therefore
// make that database task fail with a vanished OID. Keeping the assertion target in a
// database owned for the whole test makes the result independent of unrelated parallel DDL.

fn next_sequence_name(prefix: &str) -> String {
    let counter = SEQUENCE_COUNTER.fetch_add(1, Ordering::Relaxed);
    format!(
        "pg_exporter_sequences_{prefix}_{}_{}",
        std::process::id(),
        counter
    )
}

fn quoted_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn qualified_sequence_name(sequence_name: &str) -> String {
    format!("public.{}", quoted_identifier(sequence_name))
}

async fn create_sequence(pool: &sqlx::PgPool, sequence_name: &str, max_value: i64) -> Result<()> {
    let qualified = qualified_sequence_name(sequence_name);
    sqlx::query(sqlx::AssertSqlSafe(&*format!(
        "CREATE SEQUENCE {qualified} AS bigint MINVALUE 1 MAXVALUE {max_value} START WITH 1 CACHE 1"
    )))
    .execute(pool)
    .await?;
    Ok(())
}

async fn advance_sequence(pool: &sqlx::PgPool, sequence_name: &str) -> Result<i64> {
    let qualified = qualified_sequence_name(sequence_name);
    let row = sqlx::query("SELECT nextval($1::regclass)::bigint AS value")
        .bind(&qualified)
        .fetch_one(pool)
        .await?;
    Ok(row.try_get("value").unwrap_or(0))
}

fn metric_has_label(metric: &Metric, name: &str, value: &str) -> bool {
    metric
        .get_label()
        .iter()
        .any(|label| label.name() == name && label.value() == value)
}

fn sequence_metric_value(
    registry: &Registry,
    database_name: &str,
    sequence_name: &str,
) -> Option<f64> {
    for family in registry.gather() {
        if family.name() != "pg_sequence_used_ratio" {
            continue;
        }

        for metric in family.get_metric() {
            if metric_has_label(metric, "sequencename", sequence_name)
                && metric_has_label(metric, "schemaname", "public")
                && metric_has_label(metric, "datname", database_name)
            {
                return Some(metric.get_gauge().value());
            }
        }
    }

    None
}

#[tokio::test]
async fn test_sequences_registers_without_error() -> Result<()> {
    let registry = Registry::new();
    SequencesCollector::new().register_metrics(&registry)?;
    Ok(())
}

#[tokio::test]
async fn test_sequences_name_and_default_disabled() {
    let collector = SequencesCollector::new();
    assert_eq!(collector.name(), "sequences");
    assert!(
        !collector.enabled_by_default(),
        "sequences must stay opt-in because it fans out across databases"
    );
}

#[tokio::test]
async fn test_sequences_collect_returns_ok_without_panicking() -> Result<()> {
    let pool = common::create_test_pool().await?;
    let test_db = common::IsolatedTestDatabase::new("sequences_empty").await?;
    let registry = Registry::new();
    let collector = SequencesCollector::new();

    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    test_db.cleanup().await?;
    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn test_sequences_low_min_ratio_exports_advanced_sequence() -> Result<()> {
    let pool = common::create_test_pool().await?;
    let test_db = common::IsolatedTestDatabase::new("sequences_advanced").await?;
    let sequence_name = next_sequence_name("advanced");
    create_sequence(test_db.pool(), &sequence_name, 10).await?;
    advance_sequence(test_db.pool(), &sequence_name).await?;

    let registry = Registry::new();
    let collector = SequencesCollector::with_min_ratio(0.0);
    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    let value = sequence_metric_value(&registry, test_db.database_name(), &sequence_name);
    assert!(
        value.is_some(),
        "pg_sequence_used_ratio should include the advanced test sequence"
    );

    test_db.cleanup().await?;
    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn test_sequences_default_threshold_suppresses_fresh_low_usage_sequence() -> Result<()> {
    let pool = common::create_test_pool().await?;
    let test_db = common::IsolatedTestDatabase::new("sequences_fresh").await?;
    let sequence_name = next_sequence_name("fresh");
    let sentinel_name = next_sequence_name("fresh_sentinel");
    create_sequence(test_db.pool(), &sequence_name, 1_000_000).await?;
    create_sequence(test_db.pool(), &sentinel_name, 4).await?;
    advance_sequence(test_db.pool(), &sentinel_name).await?;
    advance_sequence(test_db.pool(), &sentinel_name).await?;

    let registry = Registry::new();
    let collector = SequencesCollector::new();
    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    assert!(
        sequence_metric_value(&registry, test_db.database_name(), &sequence_name).is_none(),
        "fresh low-usage sequence should be filtered by the default 0.5 threshold"
    );
    assert_eq!(
        sequence_metric_value(&registry, test_db.database_name(), &sentinel_name),
        Some(0.5),
        "sentinel sequence must prove the isolated database was sampled successfully"
    );

    test_db.cleanup().await?;
    pool.close().await;
    Ok(())
}

#[tokio::test]
async fn test_sequences_used_ratio_type_conversion_is_finite() -> Result<()> {
    let pool = common::create_test_pool().await?;
    let test_db = common::IsolatedTestDatabase::new("sequences_ratio").await?;
    let sequence_name = next_sequence_name("ratio");
    create_sequence(test_db.pool(), &sequence_name, 4).await?;
    advance_sequence(test_db.pool(), &sequence_name).await?;
    advance_sequence(test_db.pool(), &sequence_name).await?;

    let registry = Registry::new();
    let collector = SequencesCollector::with_min_ratio(0.0);
    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    let value =
        sequence_metric_value(&registry, test_db.database_name(), &sequence_name).unwrap_or(-1.0);
    assert!(
        value.is_finite() && (value - 0.5).abs() < 0.000_001,
        "expected pg_sequence_used_ratio to convert bigint values to 0.5, got {value}"
    );

    test_db.cleanup().await?;
    pool.close().await;
    Ok(())
}

async fn execute_ddl(pool: &sqlx::PgPool, statement: String) -> Result<()> {
    sqlx::query(sqlx::AssertSqlSafe(statement))
        .execute(pool)
        .await?;
    Ok(())
}

fn sequence_metric_label(
    registry: &Registry,
    database_name: &str,
    sequence_name: &str,
    label: &str,
) -> Option<String> {
    registry
        .gather()
        .iter()
        .filter(|family| family.name() == "pg_sequence_used_ratio")
        .flat_map(prometheus::proto::MetricFamily::get_metric)
        .find(|metric| {
            metric_has_label(metric, "sequencename", sequence_name)
                && metric_has_label(metric, "datname", database_name)
        })
        .and_then(|metric| {
            metric
                .get_label()
                .iter()
                .find(|l| l.name() == label)
                .map(|l| l.value().to_string())
        })
}

fn unreadable_count(registry: &Registry, database_name: &str) -> Option<f64> {
    registry
        .gather()
        .iter()
        .filter(|family| family.name() == "pg_sequences_unreadable")
        .flat_map(prometheus::proto::MetricFamily::get_metric)
        .find(|metric| metric_has_label(metric, "datname", database_name))
        .map(|metric| metric.get_gauge().value())
}

/// Issue #54: a descending sequence moves from `max_value` towards `min_value`, and its
/// default `max_value` is `-1`. Measured against `max_value > 0` it was always `0`.
#[tokio::test]
async fn test_sequences_descending_sequence_is_measured_towards_min_value() -> Result<()> {
    let pool = common::create_test_pool().await?;
    let test_db = common::IsolatedTestDatabase::new("sequences_desc").await?;
    let bounded = next_sequence_name("desc_bounded");
    let default_range = next_sequence_name("desc_default");
    let fresh = next_sequence_name("desc_fresh");

    // 100 values, -1 down to -100; at -90 it has consumed 90 of them.
    execute_ddl(
        test_db.pool(),
        format!(
            "CREATE SEQUENCE {} INCREMENT BY -1 MINVALUE -100 MAXVALUE -1",
            qualified_sequence_name(&bounded)
        ),
    )
    .await?;
    // The default descending bigint range, eight steps away from its end.
    execute_ddl(
        test_db.pool(),
        format!(
            "CREATE SEQUENCE {} INCREMENT BY -1",
            qualified_sequence_name(&default_range)
        ),
    )
    .await?;
    execute_ddl(
        test_db.pool(),
        format!(
            "CREATE SEQUENCE {} INCREMENT BY -1",
            qualified_sequence_name(&fresh)
        ),
    )
    .await?;
    sqlx::query("SELECT setval($1::regclass, -90), setval($2::regclass, -9223372036854775800)")
        .bind(qualified_sequence_name(&bounded))
        .bind(qualified_sequence_name(&default_range))
        .execute(test_db.pool())
        .await?;
    // One step from the top of the default range is still (almost) nothing.
    sqlx::query("SELECT nextval($1::regclass)")
        .bind(qualified_sequence_name(&fresh))
        .execute(test_db.pool())
        .await?;

    let registry = Registry::new();
    let collector = SequencesCollector::with_min_ratio(0.0);
    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    let value = |name: &str| sequence_metric_value(&registry, test_db.database_name(), name);
    let bounded_ratio = value(&bounded).unwrap_or(-1.0);
    assert!(
        (bounded_ratio - 0.9).abs() < 0.000_001,
        "90 of 100 descending values are used, got {bounded_ratio}"
    );
    let default_ratio = value(&default_range).unwrap_or(-1.0);
    assert!(
        default_ratio > 0.999_999 && default_ratio <= 1.0,
        "a descending sequence next to min_value is nearly exhausted, got {default_ratio}"
    );
    let fresh_ratio = value(&fresh).unwrap_or(-1.0);
    assert!(
        (0.0..0.000_001).contains(&fresh_ratio),
        "a descending sequence at its first value has used almost nothing, got {fresh_ratio}"
    );

    test_db.cleanup().await?;
    pool.close().await;
    Ok(())
}

/// The ratio is a position inside `min_value..=max_value`, so a range that starts below
/// zero is measured from its own lower bound, and the width of a full `bigint` range
/// must not overflow the arithmetic.
#[tokio::test]
async fn test_sequences_ratio_uses_both_bounds_without_overflow() -> Result<()> {
    let pool = common::create_test_pool().await?;
    let test_db = common::IsolatedTestDatabase::new("sequences_bounds").await?;
    let negative_start = next_sequence_name("negative_start");
    let full_range = next_sequence_name("full_range");

    // 200 values, -100 up to 99; at -1 it has consumed 100 of them.
    execute_ddl(
        test_db.pool(),
        format!(
            "CREATE SEQUENCE {} MINVALUE -100 MAXVALUE 99",
            qualified_sequence_name(&negative_start)
        ),
    )
    .await?;
    execute_ddl(
        test_db.pool(),
        format!(
            "CREATE SEQUENCE {} MINVALUE -9223372036854775808 MAXVALUE 9223372036854775807",
            qualified_sequence_name(&full_range)
        ),
    )
    .await?;
    sqlx::query("SELECT setval($1::regclass, -1), setval($2::regclass, 9223372036854775807)")
        .bind(qualified_sequence_name(&negative_start))
        .bind(qualified_sequence_name(&full_range))
        .execute(test_db.pool())
        .await?;

    let registry = Registry::new();
    let collector = SequencesCollector::with_min_ratio(0.0);
    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    let value = |name: &str| sequence_metric_value(&registry, test_db.database_name(), name);
    let negative_ratio = value(&negative_start).unwrap_or(-1.0);
    assert!(
        (negative_ratio - 0.5).abs() < 0.000_001,
        "100 of 200 values are used, got {negative_ratio}"
    );
    assert_eq!(
        value(&full_range),
        Some(1.0),
        "a full bigint range at its last value is exhausted"
    );

    test_db.cleanup().await?;
    pool.close().await;
    Ok(())
}

/// A sequence the role may read and that was never used is a real `0`; the role here is
/// a superuser, so nothing is unreadable and the database reports a count of zero.
#[tokio::test]
async fn test_sequences_never_used_readable_sequence_is_zero() -> Result<()> {
    let pool = common::create_test_pool().await?;
    let test_db = common::IsolatedTestDatabase::new("sequences_unused").await?;
    let sequence_name = next_sequence_name("unused");
    create_sequence(test_db.pool(), &sequence_name, 10).await?;

    let registry = Registry::new();
    let collector = SequencesCollector::with_min_ratio(0.0);
    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    assert_eq!(
        sequence_metric_value(&registry, test_db.database_name(), &sequence_name),
        Some(0.0),
        "a readable sequence that was never used has consumed nothing"
    );
    assert_eq!(
        unreadable_count(&registry, test_db.database_name()),
        Some(0.0),
        "every sampled database reports how many sequences it could not read"
    );

    test_db.cleanup().await?;
    pool.close().await;
    Ok(())
}

/// A `CYCLE` sequence wraps at its bound instead of failing, so alerts need to tell the
/// two apart.
#[tokio::test]
async fn test_sequences_cycle_label_tells_wrapping_sequences_apart() -> Result<()> {
    let pool = common::create_test_pool().await?;
    let test_db = common::IsolatedTestDatabase::new("sequences_cycle").await?;
    let wrapping = next_sequence_name("wrapping");
    let failing = next_sequence_name("failing");
    execute_ddl(
        test_db.pool(),
        format!(
            "CREATE SEQUENCE {} MAXVALUE 4 CYCLE",
            qualified_sequence_name(&wrapping)
        ),
    )
    .await?;
    create_sequence(test_db.pool(), &failing, 4).await?;
    for name in [&wrapping, &failing] {
        advance_sequence(test_db.pool(), name).await?;
        advance_sequence(test_db.pool(), name).await?;
        advance_sequence(test_db.pool(), name).await?;
    }

    let registry = Registry::new();
    let collector = SequencesCollector::new();
    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    let label =
        |name: &str| sequence_metric_label(&registry, test_db.database_name(), name, "cycle");
    assert_eq!(label(&wrapping).as_deref(), Some("true"));
    assert_eq!(label(&failing).as_deref(), Some("false"));
    assert_eq!(
        sequence_metric_value(&registry, test_db.database_name(), &wrapping),
        Some(0.75)
    );

    test_db.cleanup().await?;
    pool.close().await;
    Ok(())
}

/// `1` has to mean "the next `nextval` fails". With `INCREMENT 60` in `1..=100` the
/// sequence hands out 1 and 61 and then fails, at 61 % of its numeric range.
#[tokio::test]
async fn test_sequences_ratio_counts_the_values_the_increment_can_reach() -> Result<()> {
    let pool = common::create_test_pool().await?;
    let test_db = common::IsolatedTestDatabase::new("sequences_increment").await?;
    let ascending = next_sequence_name("step_up");
    let descending = next_sequence_name("step_down");
    let pooled = next_sequence_name("pooled");
    execute_ddl(
        test_db.pool(),
        format!(
            "CREATE SEQUENCE {} INCREMENT 60 MAXVALUE 100",
            qualified_sequence_name(&ascending)
        ),
    )
    .await?;
    execute_ddl(
        test_db.pool(),
        format!(
            "CREATE SEQUENCE {} INCREMENT -60 MINVALUE -100 MAXVALUE -1",
            qualified_sequence_name(&descending)
        ),
    )
    .await?;
    // The allocation size of a pooled ORM generator: 1, 51, ... 951, twenty values.
    execute_ddl(
        test_db.pool(),
        format!(
            "CREATE SEQUENCE {} INCREMENT 50 MAXVALUE 1000",
            qualified_sequence_name(&pooled)
        ),
    )
    .await?;

    let collector = SequencesCollector::with_min_ratio(0.0);
    let registry = Registry::new();
    collector.register_metrics(&registry)?;
    let value = |name: &str| sequence_metric_value(&registry, test_db.database_name(), name);

    for name in [&ascending, &descending, &pooled] {
        advance_sequence(test_db.pool(), name).await?;
    }
    collector.collect(&pool).await?;
    assert_eq!(value(&ascending), Some(0.5), "one of two values is gone");
    assert_eq!(value(&descending), Some(0.5), "one of two values is gone");
    assert_eq!(value(&pooled), Some(0.05), "one of twenty values is gone");

    for name in [&ascending, &descending] {
        advance_sequence(test_db.pool(), name).await?;
    }
    collector.collect(&pool).await?;
    for name in [&ascending, &descending] {
        assert_eq!(value(name), Some(1.0), "no value is left");
        assert!(
            advance_sequence(test_db.pool(), name).await.is_err(),
            "a ratio of 1 means that nextval fails"
        );
    }

    test_db.cleanup().await?;
    pool.close().await;
    Ok(())
}

/// A sequence that has not handed out a value yet shows no position in `pg_sequences`.
/// It is measured from `start_value`, so one created close to its bound is not a `0`.
#[tokio::test]
async fn test_sequences_unused_sequence_is_measured_from_its_start_value() -> Result<()> {
    let pool = common::create_test_pool().await?;
    let test_db = common::IsolatedTestDatabase::new("sequences_start").await?;
    let high_start = next_sequence_name("high_start");
    let low_start = next_sequence_name("low_start");
    let restarted = next_sequence_name("restarted");
    execute_ddl(
        test_db.pool(),
        format!(
            "CREATE SEQUENCE {} START 99 MAXVALUE 100",
            qualified_sequence_name(&high_start)
        ),
    )
    .await?;
    execute_ddl(
        test_db.pool(),
        format!(
            "CREATE SEQUENCE {} INCREMENT -1 START -99 MINVALUE -100 MAXVALUE -1",
            qualified_sequence_name(&low_start)
        ),
    )
    .await?;
    // Known limit: RESTART WITH keeps start_value, so the pending position is not
    // visible until the first nextval.
    create_sequence(test_db.pool(), &restarted, 100).await?;
    advance_sequence(test_db.pool(), &restarted).await?;
    execute_ddl(
        test_db.pool(),
        format!(
            "ALTER SEQUENCE {} RESTART WITH 99",
            qualified_sequence_name(&restarted)
        ),
    )
    .await?;

    let collector = SequencesCollector::with_min_ratio(0.0);
    let registry = Registry::new();
    collector.register_metrics(&registry)?;
    let value = |name: &str| sequence_metric_value(&registry, test_db.database_name(), name);

    collector.collect(&pool).await?;
    assert_eq!(value(&high_start), Some(0.98), "two of 100 values are left");
    assert_eq!(value(&low_start), Some(0.98), "two of 100 values are left");
    assert_eq!(value(&restarted), Some(0.0));
    assert_eq!(
        unreadable_count(&registry, test_db.database_name()),
        Some(0.0)
    );

    for name in [&high_start, &low_start, &restarted] {
        advance_sequence(test_db.pool(), name).await?;
    }
    collector.collect(&pool).await?;
    for name in [&high_start, &low_start, &restarted] {
        assert_eq!(value(name), Some(0.99), "one of 100 values is left");
    }

    test_db.cleanup().await?;
    pool.close().await;
    Ok(())
}

/// The bounds come from the statement's catalog snapshot and the value from the live
/// sequence. An `ALTER SEQUENCE` that commits in between must not be measured as if the
/// new value belonged to the old bounds: with `INCREMENT 60`, a value 40 above the old
/// maximum would be "no value left", while the sequence has one more.
///
/// `ALTER SEQUENCE` holds a lock that the collector's read of the value waits for, so a
/// statement that started before the change reads the value after it. Collectors of
/// tests running in parallel read this database too and wait on the same lock, so a
/// waiter does not prove that this test's scrape is the one that raced. A scrape that
/// did not race measures the new state, which is below `1`; the scenario is repeated
/// until one did.
#[tokio::test]
async fn test_sequences_value_outside_the_snapshot_bounds_is_left_out() -> Result<()> {
    let pool = common::create_test_pool().await?;
    let test_db = common::IsolatedTestDatabase::new("sequences_altered").await?;
    let sequence_name = next_sequence_name("altered");
    let qualified = qualified_sequence_name(&sequence_name);
    execute_ddl(
        test_db.pool(),
        format!("CREATE SEQUENCE {qualified} INCREMENT 60 MAXVALUE 100"),
    )
    .await?;
    advance_sequence(test_db.pool(), &sequence_name).await?;

    let collector = SequencesCollector::with_min_ratio(0.0);
    let registry = Registry::new();
    collector.register_metrics(&registry)?;

    let mut left_out = false;
    let mut max_value: i64 = 100;
    for _ in 0..20 {
        let mut altering = test_db.pool().begin().await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "ALTER SEQUENCE {qualified} MAXVALUE {}",
            max_value + 120
        )))
        .execute(&mut *altering)
        .await?;
        sqlx::query("SELECT setval($1::regclass, $2)")
            .bind(&qualified)
            .bind(max_value + 40)
            .execute(&mut *altering)
            .await?;
        max_value += 120;

        let scrape = {
            let collector = collector.clone();
            let pool = pool.clone();
            tokio::spawn(async move { collector.collect(&pool).await })
        };
        for _ in 0..200 {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS (
                     SELECT FROM pg_catalog.pg_locks l
                     JOIN pg_catalog.pg_database d ON d.oid = l.database
                     WHERE d.datname = $1 AND l.locktype = 'relation' AND NOT l.granted)",
            )
            .bind(test_db.database_name())
            .fetch_one(&pool)
            .await?;
            if waiting {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        // Time for this test's scrape to be among the waiters.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        altering.commit().await?;
        scrape.await??;

        assert_eq!(
            unreadable_count(&registry, test_db.database_name()),
            Some(0.0),
            "the database was sampled"
        );
        match sequence_metric_value(&registry, test_db.database_name(), &sequence_name) {
            None => {
                left_out = true;
                break;
            }
            Some(value) => assert!(
                value < 1.0,
                "the new value was measured against the old bounds: {value}"
            ),
        }
    }
    assert!(
        left_out,
        "no scrape read the sequence while it was being altered"
    );

    // The next scrape sees the new bounds: one value is left.
    collector.collect(&pool).await?;
    let settled = sequence_metric_value(&registry, test_db.database_name(), &sequence_name);
    assert!(
        settled.is_some_and(|value| value > 0.5 && value < 1.0),
        "{settled:?}"
    );

    test_db.cleanup().await?;
    pool.close().await;
    Ok(())
}
