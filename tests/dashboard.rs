//! Contract tests between `grafana/dashboard.json` and the exporter.
//!
//! A dashboard panel is only as good as the metric it queries. A renamed metric,
//! a typo, or a collector that silently stops emitting all leave the JSON valid
//! and the panel empty, so these tests tie every panel query back to a metric the
//! exporter actually produces.
#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]
#![allow(clippy::panic)]
#![allow(clippy::indexing_slicing)]

use anyhow::{Context, Result};
use pg_exporter::collectors::{
    COLLECTOR_NAMES, config::CollectorConfig, registry::CollectorRegistry,
};
use regex::Regex;
use serde_json::Value;
use std::collections::BTreeSet;

mod common;

const DASHBOARD: &str = include_str!("../grafana/dashboard.json");
const SOAK_DASHBOARD: &str = include_str!("../scripts/benchmark/rust-soak-dashboard.json");

/// Metrics whose `PostgreSQL` source only produces rows under conditions a local
/// single-node test instance cannot create on demand. They are still required to
/// be *declared* in the source (see `dashboard_metrics_are_declared_in_source`);
/// only the live export check skips them.
///
/// Every entry needs a reason. If a metric can be observed locally, it does not
/// belong here.
const CONDITIONAL_METRICS: &[(&str, &str)] = &[
    (
        "pg_exporter_collector_scrape_errors_total",
        "counter vector has no labeled series until a collector error occurs",
    ),
    (
        "pg_blocked_sessions",
        "requires a session blocked on a lock",
    ),
    (
        "pg_blocking_sessions",
        "requires a session blocked on a lock",
    ),
    ("pg_lock_waits", "requires a session blocked on a lock"),
    (
        "pg_longest_blocked_seconds",
        "requires a session blocked on a lock",
    ),
    (
        "pg_ssl_connection_bits_avg",
        "requires TLS client connections",
    ),
    (
        "pg_ssl_connections_by_cipher",
        "requires TLS client connections",
    ),
    (
        "pg_ssl_connections_by_version",
        "requires TLS client connections",
    ),
    (
        "pg_stat_activity_max_query_duration_seconds",
        "requires a query running at scrape time",
    ),
    (
        "pg_stat_progress_analyze_sample_blks_scanned",
        "requires an ANALYZE running at scrape time",
    ),
    (
        "pg_stat_progress_analyze_sample_blks_total",
        "requires an ANALYZE running at scrape time",
    ),
    (
        "pg_stat_progress_create_index_blocks_done",
        "requires a CREATE INDEX running at scrape time",
    ),
    (
        "pg_stat_progress_create_index_blocks_total",
        "requires a CREATE INDEX running at scrape time",
    ),
    (
        "pg_stat_progress_create_index_tuples_done",
        "requires a CREATE INDEX running at scrape time",
    ),
    (
        "pg_stat_progress_create_index_tuples_total",
        "requires a CREATE INDEX running at scrape time",
    ),
    (
        "pg_stat_replication_pg_wal_lsn_diff",
        "requires a connected streaming replica",
    ),
    (
        "pg_stat_replication_slots_spill_bytes_total",
        "requires an active logical replication slot",
    ),
    (
        "pg_stat_replication_slots_spill_txns_total",
        "requires an active logical replication slot",
    ),
    (
        "pg_stat_replication_slots_stream_bytes_total",
        "requires an active logical replication slot",
    ),
    (
        "pg_stat_replication_slots_stream_txns_total",
        "requires an active logical replication slot",
    ),
    (
        "pg_stat_user_tables_last_autoanalyze_seconds_ago",
        "requires autovacuum to have analyzed a user table already",
    ),
    (
        "pg_stat_user_tables_last_autovacuum_seconds_ago",
        "requires autovacuum to have vacuumed a user table already",
    ),
    (
        "pg_system_process_group_cpu_seconds_total",
        "requires the exporter to be co-located with PostgreSQL",
    ),
    (
        "pg_vacuum_heap_progress",
        "requires a VACUUM running at scrape time",
    ),
    // These four are zero-label vectors, so with no certificate configured the collector
    // publishes nothing at all rather than a zeroed snapshot. A zeroed
    // pg_ssl_certificate_valid would read as "certificate invalid", which is why absence is
    // the intended behaviour here and not a gap to be papered over.
    (
        "pg_ssl_certificate_expiry_seconds",
        "requires a TLS certificate configured on the server (ssl_cert_file)",
    ),
    (
        "pg_ssl_certificate_valid",
        "requires a TLS certificate configured on the server (ssl_cert_file)",
    ),
    (
        "pg_ssl_certificate_not_before_timestamp",
        "requires a TLS certificate configured on the server (ssl_cert_file)",
    ),
    (
        "pg_ssl_certificate_not_after_timestamp",
        "requires a TLS certificate configured on the server (ssl_cert_file)",
    ),
];

/// Metric name prefixes that only exist from a given `server_version_num` onward.
///
/// `CONDITIONAL_METRICS` is a flat list and cannot express "absent on 14/15, required on
/// 16+": putting a version-gated metric there would stop the live check from ever
/// verifying it, including on the versions that do support it. Entries here are skipped
/// only on servers below their minimum and are fully required above it, so the CI matrix
/// still exercises them on every version that has them.
const VERSION_GATED_PREFIXES: &[(&str, i32, &str)] = &[
    (
        "pg_stat_io_",
        160_000,
        "pg_stat_io was introduced in PostgreSQL 16",
    ),
    (
        "pg_stat_checkpointer_done_total",
        180_000,
        "pg_stat_checkpointer.num_done was introduced in PostgreSQL 18",
    ),
    (
        "pg_stat_checkpointer_",
        170_000,
        "pg_stat_checkpointer was introduced in PostgreSQL 17",
    ),
];

/// Fixtures the live scrape needs before it can observe a metric.
///
/// Several collectors are correctly silent on an idle database: `pg_stat_user_tables`
/// has no rows without a user table, and the `sequences` collector deliberately exports
/// only sequences at or above `--sequences.min-ratio`. A scrape of a lived-in
/// development database therefore passes while a fresh CI container fails, which is
/// exactly the false green this test exists to prevent. Seeding makes the check
/// hermetic.
///
/// Only the *presence* of a series matters here, not its value, so a single table with a
/// little activity is enough to give all 22 `pg_stat_user_tables_*` families a row.
const SEED_TABLE: &str = "dashboard_contract_seed";
const SEED_SEQUENCE: &str = "dashboard_contract_seed_seq";
const SEED_SLOT: &str = "dashboard_contract_seed_slot";

async fn seed_scrape_fixtures(pool: &sqlx::PgPool) -> Result<()> {
    for statement in [
        format!("DROP TABLE IF EXISTS {SEED_TABLE}"),
        format!("DROP SEQUENCE IF EXISTS {SEED_SEQUENCE}"),
        format!("CREATE TABLE {SEED_TABLE} (id integer PRIMARY KEY, payload text)"),
        format!(
            "INSERT INTO {SEED_TABLE} SELECT g, repeat('x', 64) FROM generate_series(1, 500) g"
        ),
        // An UPDATE and a DELETE give n_tup_upd / n_tup_hot_upd / n_tup_del and the dead
        // tuples that back the dead-tuple and autovacuum-threshold ratios.
        format!("UPDATE {SEED_TABLE} SET payload = repeat('y', 64) WHERE id % 3 = 0"),
        format!("DELETE FROM {SEED_TABLE} WHERE id % 7 = 0"),
        // A primary-key lookup populates idx_scan / idx_tup_fetch and the idx_blks_*
        // counters; a sequential scan populates seq_scan / seq_tup_read.
        format!("SELECT payload FROM {SEED_TABLE} WHERE id = 42"),
        format!("SELECT count(*) FROM {SEED_TABLE}"),
        format!("ANALYZE {SEED_TABLE}"),
        // max_value is deliberately small so one setval pushes the used ratio past the
        // 0.5 default of --sequences.min-ratio.
        format!("CREATE SEQUENCE {SEED_SEQUENCE} MAXVALUE 100"),
        format!("SELECT setval('{SEED_SEQUENCE}', 75)"),
        // `true` reserves WAL right away; without it the slot has no wal_status. The WHERE
        // clause reuses the slot of a run that was interrupted.
        format!(
            "SELECT pg_create_physical_replication_slot('{SEED_SLOT}', true) \
             WHERE NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = '{SEED_SLOT}')"
        ),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .execute(pool)
            .await?;
    }

    // Table statistics are accumulated per backend and flushed on a timer, so the seeded
    // activity is not necessarily visible to the very next scrape. pg_stat_force_next_flush()
    // makes it immediate, but it only exists from PostgreSQL 15 (the shared-memory stats
    // rework), so it is best-effort and the poll below is what actually guarantees
    // visibility on every supported version.
    let _ = sqlx::query("SELECT pg_stat_force_next_flush()")
        .execute(pool)
        .await;

    for _ in 0..100 {
        let visible: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_user_tables WHERE relname = $1)",
        )
        .bind(SEED_TABLE)
        .fetch_one(pool)
        .await?;

        if visible {
            return Ok(());
        }

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }

    anyhow::bail!("seeded table {SEED_TABLE} never became visible in pg_stat_user_tables")
}

async fn drop_scrape_fixtures(pool: &sqlx::PgPool) -> Result<()> {
    // Left in place these would leak into every other test sharing this database, and a
    // stale sequence would keep pg_sequence_used_ratio green even if seeding broke.
    for statement in [
        format!("DROP TABLE IF EXISTS {SEED_TABLE}"),
        format!("DROP SEQUENCE IF EXISTS {SEED_SEQUENCE}"),
        // A slot left behind would retain WAL until the disk is full.
        format!(
            "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots \
             WHERE slot_name = '{SEED_SLOT}'"
        ),
    ] {
        sqlx::query(sqlx::AssertSqlSafe(statement))
            .execute(pool)
            .await?;
    }

    Ok(())
}

/// Panel queries reference metrics by name; label matchers are stripped first so
/// that regex label *values* are never mistaken for metric names.
fn metric_names_from_dashboard(contents: &str, path: &str) -> Result<BTreeSet<String>> {
    let dashboard: Value =
        serde_json::from_str(contents).with_context(|| format!("{path} is not valid JSON"))?;
    let labels = Regex::new(r"\{[^}]*\}")?;
    // Instant tables can request multiple explicit metric names in one selector.
    let name_list = Regex::new(
        r#"__name__\s*=~?\s*"((?:pg|postgres)_[a-z0-9_]+(?:\|(?:pg|postgres)_[a-z0-9_]+)*)""#,
    )?;
    let metric = Regex::new(r"\b(?:pg|postgres)_[a-z0-9_]+")?;

    let mut names = BTreeSet::new();
    let mut stack: Vec<&Value> = dashboard["panels"]
        .as_array()
        .context("dashboard has no panels array")?
        .iter()
        .collect();

    while let Some(panel) = stack.pop() {
        if let Some(nested) = panel["panels"].as_array() {
            stack.extend(nested.iter());
        }
        let Some(targets) = panel["targets"].as_array() else {
            continue;
        };
        for expr in targets.iter().filter_map(|t| t["expr"].as_str()) {
            for captures in name_list.captures_iter(expr) {
                names.extend(captures[1].split('|').map(str::to_owned));
            }
            for found in metric.find_iter(&labels.replace_all(expr, "")) {
                names.insert(found.as_str().to_owned());
            }
        }
    }

    Ok(names)
}

fn dashboard_metric_names() -> Result<BTreeSet<String>> {
    let mut names = metric_names_from_dashboard(DASHBOARD, "grafana/dashboard.json")?;
    names.extend(metric_names_from_dashboard(
        SOAK_DASHBOARD,
        "scripts/benchmark/rust-soak-dashboard.json",
    )?);
    Ok(names)
}

/// Metric names present in a rendered `/metrics` payload.
fn exposed_metric_names(payload: &str) -> BTreeSet<String> {
    payload
        .lines()
        .filter(|line| !line.starts_with('#') && !line.trim().is_empty())
        .filter_map(|line| line.split(['{', ' ']).next())
        .map(str::to_owned)
        .collect()
}

async fn scrape_with(collectors: &[String]) -> Result<String> {
    let pool = common::create_test_pool().await?;
    let config = CollectorConfig::new(25).with_enabled(collectors);
    let payload = CollectorRegistry::new(&config).collect_all(&pool).await?;
    pool.close().await;
    Ok(payload)
}

/// Scrapes with every collector enabled, having first seeded the fixtures the
/// otherwise-silent collectors need. Returns the exported names and the server version
/// so version-gated metrics can be excluded.
async fn scrape_all_with_fixtures() -> Result<(BTreeSet<String>, i32)> {
    let pool = common::create_test_pool().await?;
    let version: i32 = sqlx::query_scalar("SELECT current_setting('server_version_num')::int")
        .fetch_one(&pool)
        .await?;

    // Permit telemetry needs a real non-default database, including on a clean CI server.
    let permit_db = common::IsolatedTestDatabase::new("dashboard_permits").await?;
    seed_scrape_fixtures(&pool).await?;

    let all: Vec<String> = COLLECTOR_NAMES.iter().map(|n| (*n).to_string()).collect();
    let config = CollectorConfig::new(25).with_enabled(&all);
    let scraped = CollectorRegistry::new(&config).collect_all(&pool).await;

    // Drop the fixtures even if the scrape failed, so a failure here cannot leave the
    // shared database polluted for every other test.
    let cleanup = drop_scrape_fixtures(&pool).await;
    let permit_cleanup = permit_db.cleanup().await;
    pool.close().await;
    cleanup?;
    permit_cleanup?;

    Ok((exposed_metric_names(&scraped?), version))
}

/// Issue 47: some Grafana providers reject imports with a sub-minute refresh.
#[test]
fn dashboard_defaults_to_a_selectable_one_minute_refresh() -> Result<()> {
    let dashboard: Value = serde_json::from_str(DASHBOARD)?;
    let refresh = &dashboard["refresh"];
    assert_eq!(refresh, "1m");
    let intervals = dashboard["timepicker"]["refresh_intervals"]
        .as_array()
        .context("dashboard has no refresh intervals")?;
    assert!(intervals.contains(refresh));
    Ok(())
}

/// A state timeline in `thresholds` color mode merges values by threshold and ignores the
/// value mappings: a lost replication slot was drawn green and labelled "-∞+".
#[test]
fn state_timelines_show_their_value_mappings() -> Result<()> {
    let dashboard: Value = serde_json::from_str(DASHBOARD)?;
    let mut stack: Vec<&Value> = dashboard["panels"]
        .as_array()
        .context("dashboard has no panels array")?
        .iter()
        .collect();
    let mut checked = 0;
    while let Some(panel) = stack.pop() {
        if let Some(nested) = panel["panels"].as_array() {
            stack.extend(nested.iter());
        }
        let defaults = &panel["fieldConfig"]["defaults"];
        let mapped = defaults["mappings"]
            .as_array()
            .is_some_and(|mappings| !mappings.is_empty());
        if panel["type"] == "state-timeline" && mapped {
            checked += 1;
            assert_ne!(
                defaults["color"]["mode"], "thresholds",
                "panel {} hides its value mappings",
                panel["title"]
            );
        }
    }
    assert!(checked > 0, "no state timeline with value mappings found");
    Ok(())
}

/// Cheap, no-database guard: a panel must not reference a metric name that does
/// not exist anywhere in the source. Catches typos and renames immediately.
#[test]
fn dashboard_metrics_are_declared_in_source() -> Result<()> {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut sources = String::new();
    let mut stack = vec![root];
    while let Some(path) = stack.pop() {
        for entry in std::fs::read_dir(&path)? {
            let entry = entry?.path();
            if entry.is_dir() {
                stack.push(entry);
            } else if entry.extension().is_some_and(|ext| ext == "rs") {
                sources.push_str(&std::fs::read_to_string(&entry)?);
            }
        }
    }

    // `Opts::new("pg_stat_statements_calls").namespace("postgres")` declares the
    // name without its namespace, and Prometheus derives `_sum`/`_count`/`_bucket`
    // from a histogram's base name, so accept those forms too.
    let undeclared: Vec<String> = dashboard_metric_names()?
        .into_iter()
        .filter(|name| {
            let unprefixed = name.strip_prefix("postgres_").unwrap_or(name);
            let histogram_base = ["_sum", "_count", "_bucket"]
                .iter()
                .find_map(|suffix| unprefixed.strip_suffix(suffix))
                .unwrap_or(unprefixed);
            !sources.contains(name.as_str())
                && !sources.contains(unprefixed)
                && !sources.contains(histogram_base)
        })
        .collect();

    assert!(
        undeclared.is_empty(),
        "dashboard queries reference metrics that no collector declares: {undeclared:#?}"
    );
    Ok(())
}

/// The strong check: every dashboard metric must actually come out of a scrape
/// with all collectors enabled, not merely exist as a string in the source.
#[tokio::test]
async fn dashboard_metrics_are_exported_by_collectors() -> Result<()> {
    let (exported, version) = scrape_all_with_fixtures().await?;
    let conditional: BTreeSet<&str> = CONDITIONAL_METRICS.iter().map(|(m, _)| *m).collect();

    let unsupported_here = |name: &str| {
        VERSION_GATED_PREFIXES
            .iter()
            .any(|(prefix, min_version, _)| name.starts_with(prefix) && version < *min_version)
    };

    let missing: Vec<String> = dashboard_metric_names()?
        .into_iter()
        .filter(|name| {
            !exported.contains(name)
                && !conditional.contains(name.as_str())
                && !unsupported_here(name)
        })
        .collect();

    assert!(
        missing.is_empty(),
        "dashboard queries reference metrics that a full scrape does not export \
         (server_version_num {version}): {missing:#?}\n\
         If the metric needs workload state, seed it in seed_scrape_fixtures. If it only \
         exists from a newer PostgreSQL, add it to VERSION_GATED_PREFIXES. If it genuinely \
         needs conditions this test cannot create, add it to CONDITIONAL_METRICS with a reason."
    );

    // Keep VERSION_GATED_PREFIXES honest in the other direction: on a server that *does*
    // support a gated metric it must really be exported, otherwise the gate would mask a
    // broken collector on every version. Asserted from the same scrape rather than a
    // second test, because both would seed the same fixtures concurrently.
    for (prefix, min_version, reason) in VERSION_GATED_PREFIXES {
        if version < *min_version {
            println!("skipping {prefix}* on server_version_num {version}: {reason}");
            continue;
        }

        assert!(
            exported.iter().any(|name| name.starts_with(prefix)),
            "server_version_num {version} supports {prefix}* ({reason}) but the scrape \
             exported none"
        );
    }

    Ok(())
}

/// Keeps `CONDITIONAL_METRICS` honest: an entry that no panel queries any more is
/// dead weight that would hide a real regression later.
#[test]
fn conditional_metrics_are_still_referenced_by_the_dashboard() -> Result<()> {
    let referenced = dashboard_metric_names()?;
    let stale: Vec<&str> = CONDITIONAL_METRICS
        .iter()
        .map(|(metric, _)| *metric)
        .filter(|metric| !referenced.contains(*metric))
        .collect();

    assert!(
        stale.is_empty(),
        "CONDITIONAL_METRICS lists metrics no dashboard panel uses; remove them: {stale:#?}"
    );
    Ok(())
}

/// The Temp Disk Pressure row spans four collectors. Enabling only
/// `--collector.temp` leaves most of the row empty, so the row's real
/// requirements are pinned here.
#[tokio::test]
async fn temp_disk_pressure_row_metrics_are_exported() -> Result<()> {
    let required = [
        "pg_temp_files_current_bytes",
        "pg_temp_files_current_count",
        "pg_temp_files_oldest_age_seconds",
        "pg_settings_temp_file_limit_bytes",
        "pg_settings_log_temp_files_bytes",
        "pg_settings_block_size_bytes",
        "pg_stat_database_temp_bytes",
        "postgres_pg_stat_statements_temp_blks_written_total",
    ];

    let collectors: Vec<String> = ["temp", "default", "database", "statements"]
        .iter()
        .map(|n| (*n).to_string())
        .collect();
    let exported = exposed_metric_names(&scrape_with(&collectors).await?);

    let missing: Vec<&&str> = required
        .iter()
        .filter(|metric| !exported.contains(**metric))
        .collect();
    assert!(
        missing.is_empty(),
        "Temp Disk Pressure panels would render empty, missing: {missing:#?}"
    );

    // Guard the panel list itself: every metric the row queries must be covered
    // above, so a new panel cannot quietly escape this test.
    let dashboard: Value = serde_json::from_str(DASHBOARD)?;
    let row = dashboard["panels"]
        .as_array()
        .context("dashboard has no panels array")?
        .iter()
        .find(|panel| {
            panel["title"]
                .as_str()
                .is_some_and(|title| title.starts_with("Temp Disk Pressure"))
        })
        .context("Temp Disk Pressure row is missing from the dashboard")?;

    let labels = Regex::new(r"\{[^}]*\}")?;
    let metric = Regex::new(r"\b(?:pg|postgres)_[a-z0-9_]+")?;
    for panel in row["panels"].as_array().unwrap_or(&Vec::new()) {
        for expr in panel["targets"]
            .as_array()
            .unwrap_or(&Vec::new())
            .iter()
            .filter_map(|t| t["expr"].as_str())
        {
            for found in metric.find_iter(&labels.replace_all(expr, "")) {
                assert!(
                    required.contains(&found.as_str()),
                    "panel {:?} queries {} which this test does not cover; add it to `required`",
                    panel["title"].as_str().unwrap_or_default(),
                    found.as_str()
                );
            }
        }
    }

    Ok(())
}

/// `temp_file_limit` and `log_temp_files` use `-1` as a sentinel ("unlimited" /
/// "disabled"). Scaling those kB settings to bytes must not turn `-1` into
/// `-1024`, which would break every dashboard threshold comparison.
#[tokio::test]
async fn temp_safeguard_settings_keep_their_sentinels() -> Result<()> {
    let payload = scrape_with(&["default".to_string()]).await?;

    for metric in [
        "pg_settings_temp_file_limit_bytes",
        "pg_settings_log_temp_files_bytes",
    ] {
        let line = payload
            .lines()
            .find(|line| line.starts_with(metric) && !line.starts_with('#'))
            .with_context(|| format!("{metric} was not exported"))?;
        let value: f64 = line
            .rsplit(' ')
            .next()
            .context("metric line has no value")?
            .parse()?;

        assert!(
            (value + 1.0).abs() < f64::EPSILON || value >= 0.0,
            "{metric} = {value}; the -1 sentinel must survive the kB to bytes conversion"
        );
    }

    Ok(())
}

/// Grafana uses panel IDs in links even when the panel belongs to a collapsed row.
#[test]
fn dashboard_panel_ids_are_unique_across_rows() -> Result<()> {
    let dashboard: Value = serde_json::from_str(DASHBOARD)?;
    let mut panels: Vec<_> = dashboard["panels"]
        .as_array()
        .context("missing panels")?
        .iter()
        .collect();
    let mut ids = BTreeSet::new();
    while let Some(panel) = panels.pop() {
        let id = panel["id"].as_u64().context("missing panel ID")?;
        assert!(ids.insert(id), "duplicate ID {id} on {}", panel["title"]);
        if let Some(children) = panel["panels"].as_array() {
            panels.extend(children);
        }
    }
    Ok(())
}

/// Keep the candidates table bounded to a snapshot and keep both metrics
/// visible to the live scrape contract, including names in the selector.
#[test]
fn repack_candidates_use_one_instant_query_for_bytes_and_ratios() -> Result<()> {
    let dashboard: Value = serde_json::from_str(DASHBOARD)?;
    let panel = dashboard["panels"]
        .as_array()
        .context("dashboard has no panels array")?
        .iter()
        .find(|panel| panel["id"] == 2133)
        .context("missing repack candidates panel")?;
    assert_eq!(panel["type"], "table");
    let targets = panel["targets"].as_array().context("missing queries")?;
    let [query] = targets.as_slice() else {
        anyhow::bail!("expected one repack query")
    };
    assert_eq!(query["instant"], true);
    assert_eq!(query["range"], false);
    let single_panel = serde_json::json!({"panels":[panel]}).to_string();
    let actual = metric_names_from_dashboard(&single_panel, "repack panel")?;
    let expected = [
        "pg_table_bloat_bytes",
        "pg_table_bloat_ratio",
        "pg_index_bloat_bytes",
        "pg_index_bloat_ratio",
    ]
    .map(String::from)
    .into_iter()
    .collect::<BTreeSet<_>>();
    assert_eq!(actual, expected);
    Ok(())
}

/// `clamp_min(rate(...), 1)` keeps a divisor away from zero, but `1` is one event per
/// *second*: below that the result is wrong instead of absent. One fsync of 0.5 s per
/// minute was shown as 0.008 s. Divide by `(rate(...) > 0)` instead.
#[test]
fn dashboard_never_clamps_a_rate_to_one_per_second() -> Result<()> {
    let clamped_rate = Regex::new(r"clamp_min\([^,]*rate\(.*,\s*1\)")?;
    assert!(clamped_rate.is_match("a / clamp_min(sum(rate(b_total[5m])), 1)"));

    let dashboard: Value = serde_json::from_str(DASHBOARD)?;
    let mut pending: Vec<&Value> = vec![&dashboard];
    let mut expressions = 0;
    while let Some(value) = pending.pop() {
        match value {
            Value::Array(items) => pending.extend(items),
            Value::Object(fields) => {
                if let Some(expr) = fields.get("expr").and_then(Value::as_str) {
                    expressions += 1;
                    assert!(!clamped_rate.is_match(expr), "clamped rate in: {expr}");
                }
                pending.extend(fields.values());
            }
            _ => {}
        }
    }
    assert!(expressions > 0, "the dashboard has no expressions");
    Ok(())
}

/// Issue 42: exporters up to 0.22.2 padded `short_version` to three parts
/// (`18.6.0`). The Version panel trims that padding with `label_replace`, so the
/// dashboard shows `18.6` whichever exporter it is pointed at.
///
/// Prometheus anchors the pattern on both ends, which is what keeps a real
/// `18.0` from losing its minor; the test applies the panel's own pattern the
/// same way.
#[test]
fn version_panel_shows_major_and_minor_for_old_and_new_exporters() -> Result<()> {
    let dashboard: Value = serde_json::from_str(DASHBOARD)?;
    let panel = dashboard["panels"]
        .as_array()
        .context("dashboard has no panels array")?
        .iter()
        .find(|panel| panel["title"] == "Version")
        .context("dashboard has no Version panel")?;

    assert_eq!(
        panel["options"]["reduceOptions"]["fields"], "/^short_version$/",
        "the Version panel should display the short_version label"
    );

    let expr = panel["targets"][0]["expr"]
        .as_str()
        .context("Version panel has no query")?;
    let call = Regex::new(
        r#"^label_replace\(pg_version_info\{[^}]*\}, "short_version", "\$1", "short_version", "(.+)"\)$"#,
    )?;
    let pattern = call
        .captures(expr)
        .with_context(|| format!("Version panel should rewrite short_version, got: {expr}"))?[1]
        // A PromQL string literal escapes each backslash.
        .replace(r"\\", r"\");
    let anchored = Regex::new(&format!("^(?:{pattern})$"))?;

    for (exported, shown) in [
        // Exporters up to 0.22.2.
        ("18.6.0", "18.6"),
        ("18.0.0", "18.0"),
        ("14.13.0", "14.13"),
        ("19.0.0", "19.0"),
        // Exporters from 0.22.3 on are left alone.
        ("18.6", "18.6"),
        ("18.0", "18.0"),
        ("17.10", "17.10"),
        ("19.0", "19.0"),
    ] {
        let displayed = anchored.captures(exported).map_or(exported, |found| {
            found.get(1).map_or(exported, |m| m.as_str())
        });
        assert_eq!(
            displayed, shown,
            "short_version {exported} should display as {shown}"
        );
    }

    Ok(())
}
