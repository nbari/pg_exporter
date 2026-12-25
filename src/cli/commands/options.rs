use clap::{Arg, Command, value_parser};
use std::num::{NonZeroU64, NonZeroUsize};

use crate::collectors::{MAX_DB_QUERY_CONCURRENCY_LIMIT, system::ProcessMemorySource};

pub(crate) const DEFAULT_BLOAT_TOP_N: i32 = 25;
pub(crate) const DEFAULT_BLOAT_REFRESH: std::time::Duration = std::time::Duration::from_mins(15);
static BLOAT_REFRESH_TEXT: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| DEFAULT_BLOAT_REFRESH.as_secs().to_string());
static BLOAT_TOP_N_TEXT: std::sync::LazyLock<String> =
    std::sync::LazyLock::new(|| DEFAULT_BLOAT_TOP_N.to_string());

pub fn add_collector_option_args(cmd: Command) -> Command {
    cmd.arg(
        Arg::new("statements.top-n")
            .long("statements.top-n")
            .help("Number of pg_stat_statements rows to expose per ranking")
            .long_help(
                "Number of pg_stat_statements rows to expose per ranking.\n\n\
                 Statements are selected five times: the top N by total execution time, temporary \
                 blocks written, calls, mean execution time and WAL bytes, then deduplicated. A statement that spills \
                 gigabytes of temporary files is therefore exported even when it is not among \
                 the slowest ones. At most 5N series are exported per metric.\n\
                 Lower values reduce cardinality and scrape cost; higher values provide more query coverage.\n\n\
                 Examples:\n\
                   --statements.top-n 10\n\
                   --statements.top-n 25\n\
                   PG_EXPORTER_STATEMENTS_TOP_N=50",
            )
            .env("PG_EXPORTER_STATEMENTS_TOP_N")
            .default_value("25")
            .value_name("N")
            .value_parser(value_parser!(NonZeroUsize)),
    )
    .arg(statements_query_text_refresh_arg())
    .arg(max_db_concurrency_arg())
    .arg(connect_timeout_arg())
    .arg(health_timeout_arg())
    .arg(
        Arg::new("scrape.lock-timeout-ms")
            .long("scrape.lock-timeout-ms")
            .help("Default PostgreSQL lock_timeout for scrape connections, in milliseconds")
            .long_help(
                "Default PostgreSQL lock_timeout injected into scrape connections, in milliseconds.\n\n\
                 This aborts lock-blocked scrape queries server-side so blocked backends release \
                 their connection slots instead of accumulating across scrapes. The DSN/PGOPTIONS \
                 value wins when it explicitly sets lock_timeout, including lock_timeout=0.\n\n\
                 Examples:\n\
                   --scrape.lock-timeout-ms 2000\n\
                   --scrape.lock-timeout-ms 5000\n\
                   PG_EXPORTER_LOCK_TIMEOUT_MS=1000",
            )
            .env("PG_EXPORTER_LOCK_TIMEOUT_MS")
            .default_value(LOCK_TIMEOUT_MS_DEFAULT)
            .value_name("MS")
            .value_parser(value_parser!(NonZeroU64)),
    )
    .arg(
        Arg::new("scrape.statement-timeout-ms")
            .long("scrape.statement-timeout-ms")
            .help("Default PostgreSQL statement_timeout for scrape connections, in milliseconds")
            .long_help(
                "Default PostgreSQL statement_timeout injected into scrape connections, in milliseconds.\n\n\
                 This is the server-side backstop for slow or stuck scrape queries after they start \
                 running. It must be positive and lower than --scrape.timeout-ms; statement_timeout=0 \
                 is rejected because it disables the timeout.\n\n\
                 Examples:\n\
                   --scrape.statement-timeout-ms 10000\n\
                   --scrape.statement-timeout-ms 30000\n\
                   PG_EXPORTER_STATEMENT_TIMEOUT_MS=15000",
            )
            .env("PG_EXPORTER_STATEMENT_TIMEOUT_MS")
            .default_value(STATEMENT_TIMEOUT_MS_DEFAULT)
            .value_name("MS")
            .value_parser(value_parser!(NonZeroU64)),
    )
    .arg(
        Arg::new("scrape.timeout-ms")
            .long("scrape.timeout-ms")
            .help("Whole /metrics scrape timeout, in milliseconds")
            .long_help(
                "Whole /metrics scrape timeout, in milliseconds.\n\n\
                 This bounds the HTTP scrape wall-clock duration. It must be longer than \
                 statement_timeout so PostgreSQL aborts individual queries before the exporter aborts \
                 the scrape. It must be positive.\n\n\
                 Examples:\n\
                   --scrape.timeout-ms 15000\n\
                   --scrape.timeout-ms 60000\n\
                   PG_EXPORTER_SCRAPE_TIMEOUT_MS=20000",
            )
            .env("PG_EXPORTER_SCRAPE_TIMEOUT_MS")
            .default_value(SCRAPE_TIMEOUT_MS_DEFAULT)
            .value_name("MS")
            .value_parser(value_parser!(NonZeroU64)),
    )
    .arg(
        Arg::new("bloat.top-n")
            .long("bloat.top-n")
            .env("PG_EXPORTER_BLOAT_TOP_N")
            .default_value(BLOAT_TOP_N_TEXT.as_str())
            .value_parser(value_parser!(i32).range(1..))
            .value_name("N")
            .help("Maximum heap tables and B-tree indexes each to rank by estimated excess bytes per database"),
    )
    .arg(bloat_refresh_interval_arg())
    .arg(sequences_min_ratio_arg())
    .arg(system_process_memory_arg())
}

fn bloat_refresh_interval_arg() -> Arg {
    Arg::new("bloat.refresh-interval")
            .long("bloat.refresh-interval")
            .env("PG_EXPORTER_BLOAT_REFRESH_INTERVAL")
            .default_value(BLOAT_REFRESH_TEXT.as_str())
            .value_parser(value_parser!(u64))
            .value_name("SECONDS")
            .help("Minimum seconds between bloat estimate refreshes (set to 0 to refresh on every scrape)")
}

fn system_process_memory_arg() -> Arg {
    Arg::new("system.process-memory")
        .long("system.process-memory")
        .help("Source for the --collector.system process-group memory gauge (rss or pss)")
        .long_help(
            "Where --collector.system reads pg_system_process_group_memory_bytes from on Linux.\n\n\
             rss (default): /proc/<pid>/statm, reporting resident minus shared pages — the \
             group's private memory. One short line per process, answered from counters the \
             kernel already maintains, so the cost is O(processes). Shared memory such as \
             shared_buffers is excluded rather than charged once per backend, so the total \
             tracks the backends' own work_mem/sort/hash usage instead of connection \
             count.\n\n\
             pss: /proc/<pid>/smaps_rollup. Divides shared pages proportionally, so \
             shared_buffers is counted once across the group rather than excluded. \
             The kernel can only compute that by walking every page-table entry of every \
             mapping, making the cost O(processes x resident pages). On a production primary \
             with 253 backends and shared_buffers=15939MB this took 13.9s per scrape versus \
             0.016s for rss (~866x), consuming 92% of the default 15s scrape budget. Enable it \
             only on instances with small shared_buffers and few connections. A process whose \
             smaps_rollup is unreadable (insufficient privileges) falls back to its statm \
             figure, so a partial-permission run reports a mixed total.\n\n\
             Examples:\n\
               --system.process-memory rss\n\
               --system.process-memory pss\n\
               PG_EXPORTER_SYSTEM_PROCESS_MEMORY=pss",
        )
        .env("PG_EXPORTER_SYSTEM_PROCESS_MEMORY")
        .default_value(SYSTEM_PROCESS_MEMORY_DEFAULT)
        .value_name("SOURCE")
        .value_parser(ProcessMemorySource::parse)
}

fn sequences_min_ratio_arg() -> Arg {
    Arg::new("sequences.min-ratio")
        .long("sequences.min-ratio")
        .help("Minimum pg_sequences used-ratio a sequence must reach to be exported")
        .long_help(
            "Minimum pg_sequences used-ratio (share of the values the sequence can hand \
             out that are gone, 0.0-1.0) a sequence must reach before --collector.sequences \
             exports it.\n\n\
             This keeps cardinality bounded: a healthy database whose sequences are all far from \
             their maximum exports nothing, and only sequences approaching exhaustion appear. \
             Lower values surface more sequences earlier; higher values stay quiet until a \
             sequence is closer to overflow.\n\n\
             Examples:\n\
               --sequences.min-ratio 0.5\n\
               --sequences.min-ratio 0.75\n\
               PG_EXPORTER_SEQUENCES_MIN_RATIO=0.9",
        )
        .env("PG_EXPORTER_SEQUENCES_MIN_RATIO")
        .default_value(SEQUENCES_MIN_RATIO_DEFAULT)
        .value_name("RATIO")
        .value_parser(parse_sequences_min_ratio)
}

fn statements_query_text_refresh_arg() -> Arg {
    Arg::new("statements.query-text-refresh")
        .long("statements.query-text-refresh")
        .help("Minimum seconds between pg_stat_statements query-text lookups (0 disables them)")
        .long_help(
            "Minimum number of seconds between two pg_stat_statements query-text lookups.\n\n\
             The per-scrape statistics query never reads query texts: pg_stat_statements is a \
             set-returning function that loads the whole query-text file and materializes every \
             row into a work_mem-bounded tuplestore before any filter or LIMIT applies, which \
             made each scrape write a multi-megabyte file into base/pgsql_tmp on busy \
             instances. The `query_short` label is instead resolved by a detached background \
             lookup that only runs when a newly exported queryid has no cached text, and never \
             more often than this interval. Scrapes publish '<unknown>' until a later scrape \
             can use the cached result; they never wait for the lookup itself. A queryid always \
             maps to the same normalized text, so cached entries never go stale.\n\n\
             Use 0 to never read query texts at all: `query_short` then stays '<unknown>' and \
             SQL must be looked up by queryid directly in pg_stat_statements.\n\n\
             Examples:\n\
               --statements.query-text-refresh 900\n\
               --statements.query-text-refresh 0\n\
               PG_EXPORTER_STATEMENTS_QUERY_TEXT_REFRESH=3600",
        )
        .env("PG_EXPORTER_STATEMENTS_QUERY_TEXT_REFRESH")
        .default_value(STATEMENTS_QUERY_TEXT_REFRESH_DEFAULT)
        .value_name("SECONDS")
        .value_parser(value_parser!(u64))
}

fn max_db_concurrency_arg() -> Arg {
    Arg::new("collectors.max-db-concurrency")
        .long("collectors.max-db-concurrency")
        .help("Max non-default databases queried concurrently across all collectors")
        .long_help(
            "Maximum number of non-default databases queried concurrently across all \
             multi-database collectors (stat, index, vacuum name resolution).\n\n\
             A PostgreSQL connection is bound to one database, so these collectors open one \
             ephemeral connection per non-default database query. This caps how many run at \
             once globally, keeping peak exporter connections bounded to the shared pool (3) \
             plus this value, independent of the number of databases in the cluster (important \
             on instances with a low, shared max_connections such as AWS RDS).\n\n\
             Valid values are 1 through 16. Lower values are gentler on connection limits; \
             higher values make scrapes faster on clusters with many databases at the cost of \
             more concurrent connections.\n\n\
             Examples:\n\
               --collectors.max-db-concurrency 2\n\
               --collectors.max-db-concurrency 8\n\
               PG_EXPORTER_MAX_DB_CONCURRENCY=1",
        )
        .env("PG_EXPORTER_MAX_DB_CONCURRENCY")
        .default_value(MAX_DB_CONCURRENCY_DEFAULT)
        .value_name("N")
        .value_parser(parse_max_db_concurrency)
}

fn connect_timeout_arg() -> Arg {
    Arg::new("scrape.connect-timeout-ms")
        .long("scrape.connect-timeout-ms")
        .help("PostgreSQL connection-establishment timeout, in milliseconds")
        .long_help(
            "PostgreSQL connection-establishment timeout, in milliseconds.\n\n\
             This bounds DNS, TCP, TLS, authentication, and shared-pool connection acquisition \
             before any server-side PostgreSQL timeout can apply. It also bounds graceful \
             shutdown of ephemeral per-database connections after queries finish and the shared \
             pool on process exit. It must be positive and lower than --scrape.timeout-ms.\n\n\
             Examples:\n\
               --scrape.connect-timeout-ms 5000\n\
               --scrape.connect-timeout-ms 10000\n\
               PG_EXPORTER_CONNECT_TIMEOUT_MS=3000",
        )
        .env("PG_EXPORTER_CONNECT_TIMEOUT_MS")
        .default_value(CONNECT_TIMEOUT_MS_DEFAULT)
        .value_name("MS")
        .value_parser(value_parser!(NonZeroU64))
}

fn health_timeout_arg() -> Arg {
    Arg::new("health.timeout-ms")
        .long("health.timeout-ms")
        .help("How long /health waits for PostgreSQL before it answers 503, in milliseconds")
        .long_help(
            "How long /health waits for PostgreSQL before it answers 503, in milliseconds.\n\n\
             The deadline covers getting a connection from the shared pool, opening one when \
             none is idle, and the ping. The default stays below one second so the answer \
             arrives inside a Kubernetes probe that sets no timeoutSeconds (1 s). If you raise \
             it, set the probe's timeoutSeconds above it. A value above \
             --scrape.connect-timeout-ms changes nothing while PostgreSQL refuses connections: \
             the pool gives up after the connect timeout.\n\n\
             Examples:\n\
               --health.timeout-ms 750\n\
               --health.timeout-ms 2500\n\
               PG_EXPORTER_HEALTH_TIMEOUT_MS=400",
        )
        .env("PG_EXPORTER_HEALTH_TIMEOUT_MS")
        .default_value(HEALTH_TIMEOUT_MS_DEFAULT)
        .value_name("MS")
        .value_parser(value_parser!(NonZeroU64))
}

/// String form of the default max per-database concurrency, kept in sync with
/// [`crate::collectors::MAX_DB_QUERY_CONCURRENCY`] by `max_db_concurrency_default_matches_const`.
const MAX_DB_CONCURRENCY_DEFAULT: &str = "2";
const CONNECT_TIMEOUT_MS_DEFAULT: &str = "5000";
/// String form of the default `/health` deadline, kept in sync with
/// [`crate::exporter::DEFAULT_HEALTH_TIMEOUT_MS`] by `health_timeout_default_matches_const`.
const HEALTH_TIMEOUT_MS_DEFAULT: &str = "750";
const LOCK_TIMEOUT_MS_DEFAULT: &str = "2000";
const STATEMENT_TIMEOUT_MS_DEFAULT: &str = "10000";
const SCRAPE_TIMEOUT_MS_DEFAULT: &str = "15000";
const SEQUENCES_MIN_RATIO_DEFAULT: &str = "0.5";
/// String form of the default process-memory source, kept in sync with
/// [`ProcessMemorySource::default`] by `system_process_memory_default_matches_const`.
const SYSTEM_PROCESS_MEMORY_DEFAULT: &str = "rss";
/// String form of the default query-text lookup interval, kept in sync with
/// [`crate::collectors::config::DEFAULT_STATEMENTS_QUERY_TEXT_REFRESH`] by
/// `query_text_refresh_default_matches_const`.
const STATEMENTS_QUERY_TEXT_REFRESH_DEFAULT: &str = "900";

fn parse_sequences_min_ratio(value: &str) -> Result<f64, String> {
    let parsed = value
        .parse::<f64>()
        .map_err(|_| "sequences min-ratio must be a number between 0.0 and 1.0".to_string())?;

    if !parsed.is_finite() || !(0.0..=1.0).contains(&parsed) {
        return Err("sequences min-ratio must be between 0.0 and 1.0".to_string());
    }

    Ok(parsed)
}

fn parse_max_db_concurrency(value: &str) -> Result<NonZeroUsize, String> {
    let parsed = value.parse::<NonZeroUsize>().map_err(|_| {
        format!(
            "database concurrency must be an integer between 1 and {MAX_DB_QUERY_CONCURRENCY_LIMIT}"
        )
    })?;

    if parsed.get() > MAX_DB_QUERY_CONCURRENCY_LIMIT {
        return Err(format!(
            "database concurrency must be between 1 and {MAX_DB_QUERY_CONCURRENCY_LIMIT}"
        ));
    }

    Ok(parsed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::commands;
    use crate::collectors::config::DEFAULT_STATEMENTS_QUERY_TEXT_REFRESH;

    #[test]
    fn query_text_refresh_default_matches_const() {
        assert_eq!(
            STATEMENTS_QUERY_TEXT_REFRESH_DEFAULT.parse::<u64>().ok(),
            Some(DEFAULT_STATEMENTS_QUERY_TEXT_REFRESH.as_secs())
        );
    }

    #[test]
    fn system_process_memory_default_matches_const() {
        assert_eq!(
            ProcessMemorySource::parse(SYSTEM_PROCESS_MEMORY_DEFAULT),
            Ok(ProcessMemorySource::default())
        );
    }

    /// Issue #35: the expensive `smaps_rollup` PSS walk must stay opt-in on the CLI.
    #[test]
    fn system_process_memory_defaults_to_rss() {
        temp_env::with_var("PG_EXPORTER_SYSTEM_PROCESS_MEMORY", None::<String>, || {
            let matches = commands::new().get_matches_from(vec!["pg_exporter"]);
            assert_eq!(
                matches
                    .get_one::<ProcessMemorySource>("system.process-memory")
                    .copied(),
                Some(ProcessMemorySource::Rss)
            );
        });
    }

    #[test]
    fn system_process_memory_accepts_pss_and_rejects_junk() {
        temp_env::with_var("PG_EXPORTER_SYSTEM_PROCESS_MEMORY", None::<String>, || {
            let matches = commands::new().get_matches_from(vec![
                "pg_exporter",
                "--system.process-memory",
                "pss",
            ]);
            assert_eq!(
                matches
                    .get_one::<ProcessMemorySource>("system.process-memory")
                    .copied(),
                Some(ProcessMemorySource::Pss)
            );

            assert!(
                commands::new()
                    .try_get_matches_from(vec![
                        "pg_exporter",
                        "--system.process-memory",
                        "smaps_rollup"
                    ])
                    .is_err(),
                "an unknown memory source must be rejected at parse time"
            );
        });
    }

    #[test]
    fn test_statements_query_text_refresh_default() {
        temp_env::with_var(
            "PG_EXPORTER_STATEMENTS_QUERY_TEXT_REFRESH",
            None::<String>,
            || {
                let matches = commands::new().get_matches_from(vec!["pg_exporter"]);
                assert_eq!(
                    matches
                        .get_one::<u64>("statements.query-text-refresh")
                        .copied(),
                    Some(DEFAULT_STATEMENTS_QUERY_TEXT_REFRESH.as_secs())
                );
            },
        );
    }

    #[test]
    fn test_statements_query_text_refresh_from_env() {
        temp_env::with_var(
            "PG_EXPORTER_STATEMENTS_QUERY_TEXT_REFRESH",
            Some("0"),
            || {
                let matches = commands::new().get_matches_from(vec!["pg_exporter"]);
                assert_eq!(
                    matches
                        .get_one::<u64>("statements.query-text-refresh")
                        .copied(),
                    Some(0)
                );
            },
        );
    }

    #[test]
    fn test_statements_query_text_refresh_from_cli() {
        let matches = commands::new()
            .get_matches_from(vec!["pg_exporter", "--statements.query-text-refresh=60"]);
        assert_eq!(
            matches
                .get_one::<u64>("statements.query-text-refresh")
                .copied(),
            Some(60)
        );
    }

    #[test]
    fn test_statements_top_n_default() {
        temp_env::with_var("PG_EXPORTER_STATEMENTS_TOP_N", None::<String>, || {
            let matches = commands::new().get_matches_from(vec!["pg_exporter"]);
            assert_eq!(
                matches
                    .get_one::<NonZeroUsize>("statements.top-n")
                    .map(|value| value.get()),
                Some(25)
            );
        });
    }

    #[test]
    fn test_statements_top_n_from_env() {
        temp_env::with_var("PG_EXPORTER_STATEMENTS_TOP_N", Some("40"), || {
            let matches = commands::new().get_matches_from(vec!["pg_exporter"]);
            assert_eq!(
                matches
                    .get_one::<NonZeroUsize>("statements.top-n")
                    .map(|value| value.get()),
                Some(40)
            );
        });
    }

    #[test]
    fn test_statements_top_n_cli_overrides_env() {
        temp_env::with_var("PG_EXPORTER_STATEMENTS_TOP_N", Some("40"), || {
            let matches =
                commands::new().get_matches_from(vec!["pg_exporter", "--statements.top-n", "15"]);
            assert_eq!(
                matches
                    .get_one::<NonZeroUsize>("statements.top-n")
                    .map(|value| value.get()),
                Some(15)
            );
        });
    }

    #[test]
    fn test_statements_top_n_rejects_zero() {
        let result =
            commands::new().try_get_matches_from(vec!["pg_exporter", "--statements.top-n", "0"]);
        assert!(result.is_err(), "Should reject non-positive top-n values");
    }

    #[test]
    fn test_statements_top_n_rejects_non_numeric_input() {
        let result =
            commands::new().try_get_matches_from(vec!["pg_exporter", "--statements.top-n", "AAA"]);
        assert!(result.is_err(), "Should reject non-numeric top-n values");
    }

    #[test]
    fn test_add_collector_option_args_registers_flag() {
        let mut cmd = add_collector_option_args(Command::new("pg_exporter"));
        let help = cmd.render_long_help().to_string();
        assert!(help.contains("--statements.top-n"));
    }

    #[test]
    fn test_max_db_concurrency_default() {
        temp_env::with_var("PG_EXPORTER_MAX_DB_CONCURRENCY", None::<String>, || {
            let matches = commands::new().get_matches_from(vec!["pg_exporter"]);
            assert_eq!(
                matches
                    .get_one::<NonZeroUsize>("collectors.max-db-concurrency")
                    .map(|value| value.get()),
                Some(2)
            );
        });
    }

    #[test]
    fn test_scrape_timeout_defaults() {
        temp_env::with_var("PG_EXPORTER_CONNECT_TIMEOUT_MS", None::<String>, || {
            temp_env::with_var("PG_EXPORTER_LOCK_TIMEOUT_MS", None::<String>, || {
                temp_env::with_var("PG_EXPORTER_STATEMENT_TIMEOUT_MS", None::<String>, || {
                    temp_env::with_var("PG_EXPORTER_SCRAPE_TIMEOUT_MS", None::<String>, || {
                        let matches = commands::new().get_matches_from(vec!["pg_exporter"]);

                        assert_eq!(
                            matches
                                .get_one::<NonZeroU64>("scrape.connect-timeout-ms")
                                .map(|value| value.get()),
                            Some(5_000)
                        );
                        assert_eq!(
                            matches
                                .get_one::<NonZeroU64>("scrape.lock-timeout-ms")
                                .map(|value| value.get()),
                            Some(2_000)
                        );
                        assert_eq!(
                            matches
                                .get_one::<NonZeroU64>("scrape.statement-timeout-ms")
                                .map(|value| value.get()),
                            Some(10_000)
                        );
                        assert_eq!(
                            matches
                                .get_one::<NonZeroU64>("scrape.timeout-ms")
                                .map(|value| value.get()),
                            Some(15_000)
                        );
                    });
                });
            });
        });
    }

    #[test]
    fn test_scrape_timeouts_from_env() {
        temp_env::with_var("PG_EXPORTER_CONNECT_TIMEOUT_MS", Some("7000"), || {
            temp_env::with_var("PG_EXPORTER_LOCK_TIMEOUT_MS", Some("3000"), || {
                temp_env::with_var("PG_EXPORTER_STATEMENT_TIMEOUT_MS", Some("20000"), || {
                    temp_env::with_var("PG_EXPORTER_SCRAPE_TIMEOUT_MS", Some("25000"), || {
                        let matches = commands::new().get_matches_from(vec!["pg_exporter"]);

                        assert_eq!(
                            matches
                                .get_one::<NonZeroU64>("scrape.connect-timeout-ms")
                                .map(|value| value.get()),
                            Some(7_000)
                        );
                        assert_eq!(
                            matches
                                .get_one::<NonZeroU64>("scrape.lock-timeout-ms")
                                .map(|value| value.get()),
                            Some(3_000)
                        );
                        assert_eq!(
                            matches
                                .get_one::<NonZeroU64>("scrape.statement-timeout-ms")
                                .map(|value| value.get()),
                            Some(20_000)
                        );
                        assert_eq!(
                            matches
                                .get_one::<NonZeroU64>("scrape.timeout-ms")
                                .map(|value| value.get()),
                            Some(25_000)
                        );
                    });
                });
            });
        });
    }

    #[test]
    fn test_scrape_timeout_cli_overrides_env() {
        temp_env::with_var("PG_EXPORTER_CONNECT_TIMEOUT_MS", Some("7000"), || {
            temp_env::with_var("PG_EXPORTER_LOCK_TIMEOUT_MS", Some("3000"), || {
                temp_env::with_var("PG_EXPORTER_STATEMENT_TIMEOUT_MS", Some("20000"), || {
                    temp_env::with_var("PG_EXPORTER_SCRAPE_TIMEOUT_MS", Some("25000"), || {
                        let matches = commands::new().get_matches_from(vec![
                            "pg_exporter",
                            "--scrape.connect-timeout-ms",
                            "8000",
                            "--scrape.lock-timeout-ms",
                            "4000",
                            "--scrape.statement-timeout-ms",
                            "30000",
                            "--scrape.timeout-ms",
                            "35000",
                        ]);

                        assert_eq!(
                            matches
                                .get_one::<NonZeroU64>("scrape.connect-timeout-ms")
                                .map(|value| value.get()),
                            Some(8_000)
                        );
                        assert_eq!(
                            matches
                                .get_one::<NonZeroU64>("scrape.lock-timeout-ms")
                                .map(|value| value.get()),
                            Some(4_000)
                        );
                        assert_eq!(
                            matches
                                .get_one::<NonZeroU64>("scrape.statement-timeout-ms")
                                .map(|value| value.get()),
                            Some(30_000)
                        );
                        assert_eq!(
                            matches
                                .get_one::<NonZeroU64>("scrape.timeout-ms")
                                .map(|value| value.get()),
                            Some(35_000)
                        );
                    });
                });
            });
        });
    }

    #[test]
    fn test_scrape_timeouts_reject_zero() {
        for flag in [
            "--scrape.connect-timeout-ms",
            "--scrape.lock-timeout-ms",
            "--scrape.statement-timeout-ms",
            "--scrape.timeout-ms",
        ] {
            let result = commands::new().try_get_matches_from(vec!["pg_exporter", flag, "0"]);
            assert!(result.is_err(), "Should reject zero for {flag}");
        }
    }

    #[test]
    fn test_health_timeout_default_env_and_cli() {
        let read = |matches: &clap::ArgMatches| {
            matches
                .get_one::<NonZeroU64>("health.timeout-ms")
                .map(|value| value.get())
        };

        temp_env::with_var("PG_EXPORTER_HEALTH_TIMEOUT_MS", None::<String>, || {
            let matches = commands::new().get_matches_from(vec!["pg_exporter"]);
            assert_eq!(read(&matches), Some(750));
        });
        temp_env::with_var("PG_EXPORTER_HEALTH_TIMEOUT_MS", Some("400"), || {
            let matches = commands::new().get_matches_from(vec!["pg_exporter"]);
            assert_eq!(read(&matches), Some(400));

            let matches = commands::new().get_matches_from(vec![
                "pg_exporter",
                "--health.timeout-ms",
                "2500",
            ]);
            assert_eq!(read(&matches), Some(2500));
        });
    }

    #[test]
    fn test_health_timeout_rejects_zero_and_text() {
        for value in ["0", "-1", "1s", ""] {
            let result = commands::new()
                .try_get_matches_from(vec!["pg_exporter", &format!("--health.timeout-ms={value}")]);
            assert!(result.is_err(), "Should reject {value:?}");
        }
    }

    #[test]
    fn health_timeout_default_matches_const() {
        assert_eq!(
            HEALTH_TIMEOUT_MS_DEFAULT.parse::<u64>().ok(),
            Some(crate::exporter::DEFAULT_HEALTH_TIMEOUT_MS)
        );
    }

    #[test]
    fn test_max_db_concurrency_from_env() {
        temp_env::with_var("PG_EXPORTER_MAX_DB_CONCURRENCY", Some("12"), || {
            let matches = commands::new().get_matches_from(vec!["pg_exporter"]);
            assert_eq!(
                matches
                    .get_one::<NonZeroUsize>("collectors.max-db-concurrency")
                    .map(|value| value.get()),
                Some(12)
            );
        });
    }

    #[test]
    fn test_max_db_concurrency_cli_overrides_env() {
        temp_env::with_var("PG_EXPORTER_MAX_DB_CONCURRENCY", Some("12"), || {
            let matches = commands::new().get_matches_from(vec![
                "pg_exporter",
                "--collectors.max-db-concurrency",
                "3",
            ]);
            assert_eq!(
                matches
                    .get_one::<NonZeroUsize>("collectors.max-db-concurrency")
                    .map(|value| value.get()),
                Some(3)
            );
        });
    }

    #[test]
    fn test_max_db_concurrency_rejects_zero() {
        let result = commands::new().try_get_matches_from(vec![
            "pg_exporter",
            "--collectors.max-db-concurrency",
            "0",
        ]);
        assert!(result.is_err(), "Should reject a zero concurrency limit");
    }

    #[test]
    fn max_db_concurrency_default_matches_const() {
        // The CLI default string must stay in sync with the compile-time fallback constant.
        assert_eq!(
            MAX_DB_CONCURRENCY_DEFAULT.parse::<usize>().ok(),
            Some(crate::collectors::MAX_DB_QUERY_CONCURRENCY)
        );
    }

    #[test]
    fn scrape_timeout_defaults_match_consts() {
        assert_eq!(
            CONNECT_TIMEOUT_MS_DEFAULT.parse::<u64>().ok(),
            Some(crate::collectors::DEFAULT_CONNECT_TIMEOUT_MS)
        );
        assert_eq!(
            LOCK_TIMEOUT_MS_DEFAULT.parse::<u64>().ok(),
            Some(crate::collectors::DEFAULT_LOCK_TIMEOUT_MS)
        );
        assert_eq!(
            STATEMENT_TIMEOUT_MS_DEFAULT.parse::<u64>().ok(),
            Some(crate::collectors::DEFAULT_STATEMENT_TIMEOUT_MS)
        );
        assert_eq!(
            SCRAPE_TIMEOUT_MS_DEFAULT.parse::<u64>().ok(),
            Some(crate::collectors::DEFAULT_SCRAPE_TIMEOUT_MS)
        );
    }

    /// Parses `--collectors.max-db-concurrency=<value>` and returns whether clap rejected it.
    /// The `=` form is used so values beginning with `-` are treated as the flag's value
    /// rather than a separate option.
    fn max_db_concurrency_cli_is_rejected(value: &str) -> bool {
        commands::new()
            .try_get_matches_from(vec![
                "pg_exporter".to_string(),
                format!("--collectors.max-db-concurrency={value}"),
            ])
            .is_err()
    }

    #[test]
    fn max_db_concurrency_rejects_invalid_cli_values() {
        // Zero, negatives, floats, non-numeric, empty, whitespace-padded, hex, and overflow
        // must all be rejected at parse time so an invalid limit can never reach a collector.
        //
        // This also covers the env path: the CLI flag and `PG_EXPORTER_MAX_DB_CONCURRENCY`
        // share the exact same parser, so a value rejected here is
        // rejected identically when supplied via the environment. (We validate invalid values
        // through the CLI rather than the environment because this is a shared-process test
        // binary: many other tests call clap's `get_matches_from`, which exits the process on a
        // parse error, so injecting a bad value into the real environment would abort them.)
        for value in [
            "0",
            "-1",
            "-5",
            "2.5",
            "abc",
            "",
            " 5",
            "5 ",
            "5x",
            "0x10",
            "1e3",
            "17",
            "50",
            "+",
            "  ",
            "99999999999999999999999999999999999999",
        ] {
            assert!(
                max_db_concurrency_cli_is_rejected(value),
                "CLI value {value:?} should be rejected"
            );
        }
    }

    #[test]
    fn max_db_concurrency_accepts_valid_boundaries() {
        for (value, expected) in [("1", 1usize), ("2", 2), ("8", 8), ("16", 16)] {
            let matches = commands::new().get_matches_from(vec![
                "pg_exporter".to_string(),
                format!("--collectors.max-db-concurrency={value}"),
            ]);
            assert_eq!(
                matches
                    .get_one::<NonZeroUsize>("collectors.max-db-concurrency")
                    .map(|parsed| parsed.get()),
                Some(expected),
                "CLI value {value} should parse to {expected}"
            );
        }
    }

    #[test]
    fn max_db_concurrency_accepts_valid_env_values() {
        for (value, expected) in [("1", 1usize), ("2", 2), ("7", 7), ("16", 16)] {
            temp_env::with_var("PG_EXPORTER_MAX_DB_CONCURRENCY", Some(value), || {
                let matches = commands::new().get_matches_from(vec!["pg_exporter"]);
                assert_eq!(
                    matches
                        .get_one::<NonZeroUsize>("collectors.max-db-concurrency")
                        .map(|parsed| parsed.get()),
                    Some(expected),
                    "env value {value} should parse to {expected}"
                );
            });
        }
    }
}
