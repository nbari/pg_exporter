use super::common;
use anyhow::Result;
use pg_exporter::collectors::{
    Collector,
    config::CollectorConfig,
    system::{
        ProcessMemorySource, SystemCollector, cpu::CpuCollector, memory::MemoryCollector,
        process::ProcessGroupCollector,
    },
};
use prometheus::Registry;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// Metric families the system collector exposes (host-wide, per-core CPU).
const SYSTEM_METRICS: [&str; 10] = [
    "pg_system_cpu_seconds_total",
    "pg_system_cpu_cores",
    "pg_system_cpu_cores_physical",
    "pg_system_load1",
    "pg_system_load5",
    "pg_system_load15",
    "pg_system_memory_total_bytes",
    "pg_system_memory_available_bytes",
    "pg_system_memory_used_bytes",
    "pg_system_swap_total_bytes",
];

fn family_names(registry: &Registry) -> Vec<String> {
    registry
        .gather()
        .iter()
        .map(|fam| fam.name().to_string())
        .collect()
}

fn family_is_populated(registry: &Registry, metric_name: &str) -> bool {
    registry
        .gather()
        .iter()
        .any(|fam| fam.name() == metric_name && !fam.get_metric().is_empty())
}

#[tokio::test]
async fn test_system_registers_without_error() -> Result<()> {
    let registry = Registry::new();
    SystemCollector::new().register_metrics(&registry)?;
    Ok(())
}

#[tokio::test]
async fn test_system_name_and_default_disabled() {
    let collector = SystemCollector::new();
    assert_eq!(collector.name(), "system");
    assert!(
        !collector.enabled_by_default(),
        "system must stay opt-in: host metrics only make sense when co-located with PostgreSQL"
    );
}

/// The collector ignores the database entirely, but `collect` still takes a pool.
/// It must succeed and populate the host metrics.
#[tokio::test]
async fn test_system_collect_populates_host_metrics() -> Result<()> {
    let pool = common::create_test_pool().await?;
    let registry = Registry::new();
    let collector = SystemCollector::new();

    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    for metric_name in SYSTEM_METRICS {
        assert!(
            family_names(&registry)
                .iter()
                .any(|name| name == metric_name),
            "expected metric {metric_name} to be registered, got {:?}",
            family_names(&registry)
        );
    }

    assert!(
        family_is_populated(&registry, "pg_system_memory_total_bytes"),
        "total memory should report a series"
    );
    assert!(
        family_is_populated(&registry, "pg_system_cpu_cores"),
        "cpu cores should report a series"
    );
    assert!(
        family_is_populated(&registry, "pg_system_cpu_seconds_total"),
        "cpu seconds should report at least one core/mode series"
    );

    pool.close().await;
    Ok(())
}

/// CPU counters are node_exporter-style per-core series: `pg_system_cpu_seconds_total`
/// must always carry both a `cpu` and a `mode` label (Linux/FreeBSD; on unsupported
/// platforms CPU counters are skipped and only memory/load are exported).
#[tokio::test]
async fn test_system_cpu_seconds_is_per_core() -> Result<()> {
    let pool = common::create_test_pool().await?;
    let registry = Registry::new();
    let collector = SystemCollector::new();

    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    #[cfg(any(target_os = "linux", target_os = "freebsd"))]
    {
        let mut saw_cpu_label = false;
        let mut saw_mode_label = false;
        for fam in registry.gather() {
            if fam.name() != "pg_system_cpu_seconds_total" {
                continue;
            }
            assert_eq!(
                fam.get_field_type(),
                prometheus::proto::MetricType::COUNTER,
                "CPU seconds must be exposed as a counter"
            );
            for metric in fam.get_metric() {
                let labels = metric.get_label();
                saw_cpu_label |= labels.iter().any(|l| l.name() == "cpu");
                saw_mode_label |= labels.iter().any(|l| l.name() == "mode");
            }
        }
        assert!(
            saw_cpu_label && saw_mode_label,
            "per-core CPU series must carry both `cpu` and `mode` labels on Linux/FreeBSD"
        );
    }

    pool.close().await;
    Ok(())
}

/// The process-group sub-collector must register its metrics and, on supported
/// platforms, populate the always-set `count`/`memory` series with the
/// low-cardinality `group="postgres"` label (never per-PID labels).
#[tokio::test]
async fn test_system_process_group_metrics() -> Result<()> {
    let pool = common::create_test_pool().await?;
    let registry = Registry::new();
    let collector = SystemCollector::new();

    collector.register_metrics(&registry)?;
    // Two scrapes: the CPU counter accumulates per-PID deltas across scrapes.
    collector.collect(&pool).await?;
    collector.collect(&pool).await?;

    #[cfg(any(target_os = "linux", target_os = "freebsd"))]
    {
        assert!(
            family_is_populated(&registry, "pg_system_process_group_count"),
            "process count series should always be set on Linux/FreeBSD"
        );
        let processes: f64 = registry
            .gather()
            .iter()
            .filter(|family| family.name() == "pg_system_process_group_count")
            .flat_map(prometheus::proto::MetricFamily::get_metric)
            .map(|metric| metric.get_gauge().value())
            .sum();
        assert_eq!(
            family_is_populated(&registry, "pg_system_process_group_memory_bytes"),
            processes > 0.0,
            "there is a memory series exactly when there are processes ({processes})"
        );

        for fam in registry.gather() {
            if !fam.name().starts_with("pg_system_process_group_") {
                continue;
            }
            for metric in fam.get_metric() {
                let has_group = metric
                    .get_label()
                    .iter()
                    .any(|label| label.name() == "group" && label.value() == "postgres");
                assert!(
                    has_group,
                    "{} series must carry a group=\"postgres\" label",
                    fam.name()
                );
                assert!(
                    metric.get_label().iter().all(|label| label.name() != "pid"),
                    "{} must aggregate the group, never carry a per-PID label",
                    fam.name()
                );
            }
        }
    }

    pool.close().await;
    Ok(())
}

/// Host metrics must be global: no `datname`/`database` label should ever appear,
/// keeping cardinality independent of the number of databases.
#[tokio::test]
async fn test_system_metrics_have_no_database_label() -> Result<()> {
    let pool = common::create_test_pool().await?;
    let registry = Registry::new();
    let collector = SystemCollector::new();

    collector.register_metrics(&registry)?;
    collector.collect(&pool).await?;

    for fam in registry.gather() {
        if !fam.name().starts_with("pg_system_") {
            continue;
        }
        for metric in fam.get_metric() {
            for label in metric.get_label() {
                assert_ne!(
                    label.name(),
                    "datname",
                    "{} must not carry a database label",
                    fam.name()
                );
                assert_ne!(
                    label.name(),
                    "database",
                    "{} must not carry a database label",
                    fam.name()
                );
            }
        }
    }

    pool.close().await;
    Ok(())
}

/// Issue #35 regression: the `system` collector must not run its blocking `/proc` walk
/// on a Tokio worker thread.
///
/// The runtime has exactly one worker and exactly one blocking thread, and the test
/// holds that blocking thread. A collector that offloads its OS reads then has to wait
/// for it, which yields the worker: a spinner task gets to run, sees that a collection
/// is in flight, and only then frees the blocking thread. A collector that performs the
/// reads inline in its async block, as it did in 0.18.0, never needs the blocking
/// thread and never yields, so it finishes with the spinner still waiting. In production
/// that monopolised worker stopped the `sqlx` pool's futures from being polled, so every
/// *other* collector failed with a misleading `pool timed out while waiting for an open
/// connection`.
///
/// Holding the blocking thread is what makes this deterministic. Merely checking that
/// another task ran while `collect` was awaited is a race: on a busy host the offloaded
/// reads can finish before `collect` is first suspended, and a correct collector then
/// completes without ever yielding.
///
/// Each sub-collector is checked on its own. Driving them together through
/// `SystemCollector` proves nothing about any one of them: a single sub-collector reading
/// inline still lets the umbrella yield, through the two that offload.
#[test]
fn test_system_collect_does_not_monopolise_the_runtime_worker() -> Result<()> {
    let cases: [(&str, Arc<dyn Collector + Send + Sync>); 3] = [
        ("system.cpu", Arc::new(CpuCollector::new())),
        ("system.memory", Arc::new(MemoryCollector::new())),
        ("system.process", Arc::new(ProcessGroupCollector::new())),
    ];

    for (name, collector) in cases {
        assert!(
            yields_while_the_blocking_thread_is_held(collector.as_ref())?,
            "{name} finished without ever yielding the runtime worker: its blocking OS reads \
             are executing on a runtime worker instead of the blocking pool, which starves \
             every concurrent collector (issue #35)"
        );
    }
    Ok(())
}

/// Collects once on a runtime with one worker and one blocking thread while that blocking
/// thread is held, and reports whether another task ran during the collection.
fn yields_while_the_blocking_thread_is_held(
    collector: &(dyn Collector + Send + Sync),
) -> Result<bool> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()?;

    runtime.block_on(async {
        // Connect first: resolving the host name needs the blocking thread too.
        let pool = common::create_test_pool().await?;

        let (release, held) = std::sync::mpsc::channel::<()>();
        let (started, running) = tokio::sync::oneshot::channel::<()>();
        let blocker = tokio::task::spawn_blocking(move || {
            let _ = started.send(());
            let _ = held.recv();
        });
        running.await?;

        let collecting = Arc::new(AtomicBool::new(false));
        let observed = Arc::new(AtomicBool::new(false));
        let spinner = tokio::spawn({
            let collecting = Arc::clone(&collecting);
            let observed = Arc::clone(&observed);
            let release = release.clone();
            async move {
                loop {
                    if collecting.load(Ordering::Relaxed) {
                        observed.store(true, Ordering::Relaxed);
                        let _ = release.send(());
                    }
                    tokio::task::yield_now().await;
                }
            }
        });

        collecting.store(true, Ordering::Relaxed);
        let collected = collector.collect(&pool).await;
        collecting.store(false, Ordering::Relaxed);

        // Free the blocking thread whatever happened, or the runtime cannot shut down.
        let _ = release.send(());
        spinner.abort();
        blocker.await?;
        pool.close().await;
        collected?;

        Ok(observed.load(Ordering::Relaxed))
    })
}

/// The expensive `smaps_rollup` PSS walk must be opt-in, and the CLI value must reach the
/// collector rather than being silently dropped on the way.
#[tokio::test]
async fn test_system_process_memory_defaults_to_rss_and_is_configurable() -> Result<()> {
    let config = CollectorConfig::new(25);
    assert_eq!(
        config.system.process_memory,
        ProcessMemorySource::Rss,
        "PSS costs O(processes x resident pages) and must never be the default (issue #35)"
    );

    let pss = CollectorConfig::new(25).with_system_process_memory(ProcessMemorySource::Pss);
    assert_eq!(pss.system.process_memory, ProcessMemorySource::Pss);

    // Both variants must build and collect without error.
    let pool = common::create_test_pool().await?;
    for source in [ProcessMemorySource::Rss, ProcessMemorySource::Pss] {
        let registry = Registry::new();
        let collector = SystemCollector::with_config(source);
        collector.register_metrics(&registry)?;
        collector.collect(&pool).await?;
    }
    pool.close().await;
    Ok(())
}
