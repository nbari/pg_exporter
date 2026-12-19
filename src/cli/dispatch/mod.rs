use crate::{
    cli::actions::Action,
    collectors::{
        COLLECTOR_NAMES, Collector, all_factories,
        config::CollectorConfig,
        system::ProcessMemorySource,
        util::{
            get_excluded_databases, set_excluded_databases, set_max_db_concurrency,
            set_scrape_timeouts,
        },
    },
};
use anyhow::{Result, anyhow};
use clap::ArgMatches;
use secrecy::SecretString;
use std::fs;
use std::num::{NonZeroU64, NonZeroUsize};
use std::time::Duration;
use tracing::info;

/// Read DSN with priority: `PG_EXPORTER_DSN_FILE` > `PG_EXPORTER_DSN`/--dsn > default
///
/// # Errors
///
/// Returns an error if file cannot be read or DSN is missing
fn get_dsn(matches: &ArgMatches) -> Result<String> {
    // Priority 1: Check PG_EXPORTER_DSN_FILE
    if let Ok(file_path) = std::env::var("PG_EXPORTER_DSN_FILE") {
        let contents = fs::read_to_string(&file_path)
            .map_err(|e| anyhow!("Failed to read DSN from file '{file_path}': {e}"))?;
        return Ok(contents.trim().to_string());
    }

    // Priority 2: Use clap value (PG_EXPORTER_DSN env or --dsn flag)
    matches
        .get_one::<String>("dsn")
        .cloned()
        .ok_or_else(|| anyhow!("DSN is required. Please provide it using the --dsn flag."))
}

/// # Errors
///
/// Returns an error if required arguments are missing or collector validation fails
pub fn handler(matches: &clap::ArgMatches) -> Result<Action> {
    // Initialize global excluded database list once from CLI/env
    init_excluded_databases(matches);

    // Initialize the per-database collection concurrency limit once from CLI/env
    init_max_db_concurrency(matches);

    // Initialize scrape timeout defaults once from CLI/env
    init_scrape_timeouts(matches);

    // Initialize the /health deadline once from CLI/env
    if let Some(value) = matches.get_one::<NonZeroU64>("health.timeout-ms") {
        crate::exporter::set_health_timeout(value.get());
    }

    info!("Excluded databases: {:?}", get_excluded_databases());

    // Get the port or return an error
    let port = matches
        .get_one::<u16>("port")
        .copied()
        .ok_or_else(|| anyhow!("Port is required. Please provide it using the --port flag."))?;

    // Get the listen address (None means auto-detect)
    let listen = matches
        .get_one::<String>("listen")
        .map(std::string::ToString::to_string);

    // Get the DSN (checks PG_EXPORTER_DSN_FILE first, then env/flag)
    let dsn = SecretString::from(get_dsn(matches)?);

    Ok(Action::Run {
        port,
        listen,
        dsn,
        collector_config: get_collector_config(matches)?,
    })
}

fn init_excluded_databases(matches: &ArgMatches) {
    // Collect values from Clap (supports --exclude-databases a,b and env)
    let excludes: Vec<String> = matches
        .get_many::<String>("exclude-databases")
        .map_or_default(|vals| {
            vals.map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect()
        });

    // Set once globally for all collectors
    set_excluded_databases(excludes);
}

fn init_max_db_concurrency(matches: &ArgMatches) {
    // Clap validates this as a NonZeroUsize with a default, so a value is always present.
    if let Some(value) = matches.get_one::<NonZeroUsize>("collectors.max-db-concurrency") {
        set_max_db_concurrency(value.get());
    }
}

fn init_scrape_timeouts(matches: &ArgMatches) {
    let connect_timeout_ms = matches
        .get_one::<NonZeroU64>("scrape.connect-timeout-ms")
        .map_or(crate::collectors::DEFAULT_CONNECT_TIMEOUT_MS, |value| {
            value.get()
        });
    let lock_timeout_ms = matches
        .get_one::<NonZeroU64>("scrape.lock-timeout-ms")
        .map_or(crate::collectors::DEFAULT_LOCK_TIMEOUT_MS, |value| {
            value.get()
        });
    let statement_timeout_ms = matches
        .get_one::<NonZeroU64>("scrape.statement-timeout-ms")
        .map_or(crate::collectors::DEFAULT_STATEMENT_TIMEOUT_MS, |value| {
            value.get()
        });
    let scrape_timeout_ms = matches
        .get_one::<NonZeroU64>("scrape.timeout-ms")
        .map_or(crate::collectors::DEFAULT_SCRAPE_TIMEOUT_MS, |value| {
            value.get()
        });

    set_scrape_timeouts(
        connect_timeout_ms,
        lock_timeout_ms,
        statement_timeout_ms,
        scrape_timeout_ms,
    );
}

#[must_use]
pub fn get_enabled_collectors(matches: &ArgMatches) -> Vec<String> {
    let factories = all_factories();

    COLLECTOR_NAMES
        .iter()
        .filter(|&name| {
            let enable_flag = format!("collector.{name}");
            let disable_flag = format!("no-collector.{name}");

            // If explicitly disabled, skip it
            if matches.get_flag(&disable_flag) {
                return false;
            }

            // If explicitly enabled, include it
            if matches.get_flag(&enable_flag) {
                return true;
            }

            if *name == "statements" {
                return false;
            }

            // Otherwise, check the collector's default setting
            factories.get(name).is_some_and(|factory| {
                let collector = factory();
                collector.enabled_by_default()
            })
        })
        .map(|&name| name.to_string())
        .collect()
}

/// Build typed collector config from Clap-resolved arguments.
///
/// # Errors
///
/// Returns an error if a required collector option is unexpectedly missing from
/// the resolved CLI matches.
pub fn get_collector_config(matches: &ArgMatches) -> Result<CollectorConfig> {
    let enabled = get_enabled_collectors(matches);
    let statements_top_n = matches
        .get_one::<NonZeroUsize>("statements.top-n")
        .copied()
        .ok_or_else(|| {
            anyhow!("internal CLI error: missing resolved value for --statements.top-n")
        })?
        .get();

    let statements_query_text_refresh = matches
        .get_one::<u64>("statements.query-text-refresh")
        .copied()
        .ok_or_else(|| {
            anyhow!(
                "internal CLI error: missing resolved value for --statements.query-text-refresh"
            )
        })
        .map(|seconds| (seconds > 0).then(|| Duration::from_secs(seconds)))?;

    let sequences_min_ratio = matches
        .get_one::<f64>("sequences.min-ratio")
        .copied()
        .ok_or_else(|| {
            anyhow!("internal CLI error: missing resolved value for --sequences.min-ratio")
        })?;

    let system_process_memory = matches
        .get_one::<ProcessMemorySource>("system.process-memory")
        .copied()
        .ok_or_else(|| {
            anyhow!("internal CLI error: missing resolved value for --system.process-memory")
        })?;

    let mut config = CollectorConfig::new(statements_top_n);
    config.bloat_refresh_interval = Duration::from_secs(
        *matches
            .get_one::<u64>("bloat.refresh-interval")
            .ok_or_else(|| {
                anyhow!("internal CLI error: missing resolved value for --bloat.refresh-interval")
            })?,
    );
    config.bloat_top_n = *matches
        .get_one::<i32>("bloat.top-n")
        .ok_or_else(|| anyhow!("internal CLI error: missing resolved value for --bloat.top-n"))?;
    Ok(config
        .with_statements_query_text_refresh(statements_query_text_refresh)
        .with_sequences_min_ratio(sequences_min_ratio)
        .with_system_process_memory(system_process_memory)
        .with_enabled(&enabled))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::commands;

    #[test]
    fn test_get_enabled_collectors_defaults() {
        let command = commands::new();
        let matches = command.get_matches_from(vec!["pg_exporter"]);
        let enabled = get_enabled_collectors(&matches);

        assert!(enabled.contains(&"default".to_string()));
        assert!(enabled.contains(&"activity".to_string()));
        assert!(enabled.contains(&"vacuum".to_string()));
    }

    #[test]
    fn test_get_enabled_collectors_explicit_enable() {
        let command = commands::new();
        let matches =
            command.get_matches_from(vec!["pg_exporter", "--collector.locks", "--collector.stat"]);
        let enabled = get_enabled_collectors(&matches);

        assert!(enabled.contains(&"locks".to_string()));
        assert!(enabled.contains(&"stat".to_string()));
        assert!(enabled.contains(&"default".to_string()));
    }

    #[test]
    fn test_get_enabled_collectors_explicit_disable() {
        let command = commands::new();
        let matches = command.get_matches_from(vec!["pg_exporter", "--no-collector.vacuum"]);
        let enabled = get_enabled_collectors(&matches);

        assert!(!enabled.contains(&"vacuum".to_string()));
        assert!(enabled.contains(&"default".to_string()));
        assert!(enabled.contains(&"activity".to_string()));
    }

    #[test]
    fn test_get_enabled_collectors_disable_all_defaults() {
        let command = commands::new();
        let matches = command.get_matches_from(vec![
            "pg_exporter",
            "--no-collector.default",
            "--no-collector.activity",
            "--no-collector.vacuum",
        ]);
        let enabled = get_enabled_collectors(&matches);

        assert!(!enabled.contains(&"default".to_string()));
        assert!(!enabled.contains(&"activity".to_string()));
        assert!(!enabled.contains(&"vacuum".to_string()));
    }

    #[test]
    fn bloat_refresh_interval_uses_seconds() -> Result<()> {
        let seconds = |args: &[&str]| -> Result<u64> {
            let matches = commands::new().try_get_matches_from(args)?;
            Ok(get_collector_config(&matches)?
                .bloat_refresh_interval
                .as_secs())
        };
        temp_env::with_var(
            "PG_EXPORTER_BLOAT_REFRESH_INTERVAL",
            None::<&str>,
            || -> Result<()> {
                assert_eq!(seconds(&["pg_exporter"])?, 900);
                Ok(())
            },
        )?;
        temp_env::with_var(
            "PG_EXPORTER_BLOAT_REFRESH_INTERVAL",
            Some("600"),
            || -> Result<()> {
                assert_eq!(seconds(&["pg_exporter"])?, 600);
                assert_eq!(
                    seconds(&["pg_exporter", "--bloat.refresh-interval", "0"])?,
                    0
                );
                Ok(())
            },
        )
    }

    #[test]
    fn test_get_collector_config_defaults() -> Result<()> {
        temp_env::with_var("PG_EXPORTER_STATEMENTS_TOP_N", None::<String>, || {
            let command = commands::new();
            let matches = command.get_matches_from(vec!["pg_exporter"]);
            let config = get_collector_config(&matches)?;

            assert_eq!(config.statements.top_n, 25);
            assert!(config.is_enabled("default"));
            Ok(())
        })
    }

    #[test]
    fn test_get_collector_config_with_statements_top_n_override() -> Result<()> {
        let command = commands::new();
        let matches = command.get_matches_from(vec![
            "pg_exporter",
            "--collector.statements",
            "--statements.top-n",
            "10",
        ]);
        let config = get_collector_config(&matches)?;

        assert_eq!(config.statements.top_n, 10);
        assert!(config.is_enabled("statements"));
        Ok(())
    }

    #[test]
    #[allow(clippy::unwrap_used)]
    fn test_get_dsn_from_env() {
        temp_env::with_var("PG_EXPORTER_DSN", Some("postgresql://test:5432/db"), || {
            temp_env::with_var("PG_EXPORTER_DSN_FILE", None::<String>, || {
                let command = commands::new();
                let matches = command.get_matches_from(vec!["pg_exporter"]);
                let dsn = get_dsn(&matches).unwrap();
                assert_eq!(dsn, "postgresql://test:5432/db");
            });
        });
    }

    #[test]
    #[allow(clippy::unwrap_used)]
    fn test_get_dsn_from_file() {
        use std::io::Write;
        let temp_file = tempfile::NamedTempFile::new().unwrap();
        writeln!(temp_file.as_file(), "postgresql://file:5432/db").unwrap();

        temp_env::with_var(
            "PG_EXPORTER_DSN_FILE",
            Some(temp_file.path().to_str().unwrap()),
            || {
                temp_env::with_var("PG_EXPORTER_DSN", Some("postgresql://env:5432/db"), || {
                    let command = commands::new();
                    let matches = command.get_matches_from(vec!["pg_exporter"]);
                    let dsn = get_dsn(&matches).unwrap();
                    // DSN_FILE should take priority over DSN env
                    assert_eq!(dsn, "postgresql://file:5432/db");
                });
            },
        );
    }

    #[test]
    #[allow(clippy::unwrap_used)]
    fn test_get_dsn_from_file_with_whitespace() {
        use std::io::Write;
        let temp_file = tempfile::NamedTempFile::new().unwrap();
        writeln!(temp_file.as_file(), "  postgresql://whitespace:5432/db  ").unwrap();

        temp_env::with_var(
            "PG_EXPORTER_DSN_FILE",
            Some(temp_file.path().to_str().unwrap()),
            || {
                let command = commands::new();
                let matches = command.get_matches_from(vec!["pg_exporter"]);
                let dsn = get_dsn(&matches).unwrap();
                // Should be trimmed
                assert_eq!(dsn, "postgresql://whitespace:5432/db");
            },
        );
    }

    #[test]
    #[allow(clippy::unwrap_used)]
    fn test_get_dsn_file_not_found() {
        temp_env::with_var(
            "PG_EXPORTER_DSN_FILE",
            Some("/nonexistent/file.txt"),
            || {
                let command = commands::new();
                let matches = command.get_matches_from(vec!["pg_exporter"]);
                let result = get_dsn(&matches);
                assert!(result.is_err());
                assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("Failed to read DSN from file")
                );
            },
        );
    }

    #[test]
    #[allow(clippy::unwrap_used)]
    fn test_get_dsn_cli_flag_does_not_override_file() {
        use std::io::Write;
        let temp_file = tempfile::NamedTempFile::new().unwrap();
        writeln!(temp_file.as_file(), "postgresql://file:5432/db").unwrap();

        temp_env::with_var(
            "PG_EXPORTER_DSN_FILE",
            Some(temp_file.path().to_str().unwrap()),
            || {
                let command = commands::new();
                let matches = command.get_matches_from(vec![
                    "pg_exporter",
                    "--dsn",
                    "postgresql://cli:5432/db",
                ]);
                let dsn = get_dsn(&matches).unwrap();
                // DSN_FILE takes highest priority
                assert_eq!(dsn, "postgresql://file:5432/db");
            },
        );
    }
}
