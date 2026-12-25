//! Shared utilities for collectors:
//! - Global, read-only exclusion list of databases (set once at startup).
//! - Parsed base connect options derived from the DSN to build per-database connections.
//! - Ephemeral per-database connections (opened per scrape query, closed gracefully afterward)
//!   so the exporter's connection footprint tracks scrape concurrency, not the database count.

use anyhow::{Context, Result, anyhow};
use once_cell::sync::OnceCell;
use secrecy::{ExposeSecret, SecretString};
use sqlx::postgres::{PgConnectOptions, PgConnection};
use sqlx::{Connection, PgPool, Row};
use std::{
    str::FromStr,
    sync::{
        Arc, PoisonError, RwLock,
        atomic::{AtomicBool, AtomicI32, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::timeout,
};
use tracing::error;

/// Global holder for excluded databases, set once at startup via CLI/env.
static EXCLUDED: OnceCell<Arc<[String]>> = OnceCell::new();

/// Parsed base connect options derived from the provided DSN.
///
/// Set at startup and replaced when the TLS files the DSN names change: `SQLx` builds its
/// TLS connector from those files once and keeps it inside the options, so only a fresh
/// options value reads renewed certificates (see `exporter::tls_files`).
static BASE_OPTS: RwLock<Option<PgConnectOptions>> = RwLock::new(None);

/// Default database name parsed from DSN.
static DEFAULT_DB: OnceCell<String> = OnceCell::new();

/// `PostgreSQL` version number (e.g., `140_000` for v14.0, `170_000` for v17.0); 0 until
/// it has been detected.
///
/// Not a set-once value: the server can be upgraded, or replaced by a newer one behind
/// the same address, while the exporter keeps running. The registry refreshes this on
/// every successful scrape so version-gated collectors follow the server they are
/// actually talking to.
static PG_VERSION: AtomicI32 = AtomicI32::new(0);

/// Max non-default-database scrape queries that may run concurrently across the exporter,
/// set once at startup via CLI/env. Falls back to `MAX_DB_QUERY_CONCURRENCY`.
static MAX_DB_CONCURRENCY: OnceCell<usize> = OnceCell::new();

/// Global semaphore enforcing `MAX_DB_CONCURRENCY` across all multi-database collectors.
static DB_QUERY_SEMAPHORE: OnceCell<Arc<Semaphore>> = OnceCell::new();

/// Server-side `lock_timeout`, in milliseconds, set once at startup via CLI/env.
static LOCK_TIMEOUT_MS: OnceCell<u64> = OnceCell::new();

/// Server-side `statement_timeout`, in milliseconds, set once at startup via CLI/env.
static STATEMENT_TIMEOUT_MS: OnceCell<u64> = OnceCell::new();

/// Whole `/metrics` scrape timeout, in milliseconds, set once at startup via CLI/env.
static SCRAPE_TIMEOUT_MS: OnceCell<u64> = OnceCell::new();

/// Client-side connect timeout, in milliseconds, set once at startup via CLI/env.
static CONNECT_TIMEOUT_MS: OnceCell<u64> = OnceCell::new();

/// Common constants for `PostgreSQL` system schemas
pub const PG_CATALOG: &str = "pg_catalog";
pub const INFORMATION_SCHEMA: &str = "information_schema";

/// Common constants for `PostgreSQL` template databases
pub const TEMPLATE0: &str = "template0";
pub const TEMPLATE1: &str = "template1";

/// Time conversion factors
pub const MS_TO_SEC: f64 = 1000.0;

const DEFAULT_APPLICATION_NAME: &str = env!("CARGO_PKG_NAME");

/// A permit proving a non-default-database scrape query has been admitted by the global
/// concurrency limiter.
pub struct DbQueryPermit {
    // Release the permit even when collection fails or its task is aborted.
    _permit: OwnedSemaphorePermit,
    _hold_observation: Option<super::permit_metrics::PermitObservation>,
}

#[inline]
#[must_use]
pub fn apply_default_application_name(opts: PgConnectOptions) -> PgConnectOptions {
    opts.application_name(DEFAULT_APPLICATION_NAME)
}

/// Apply the shared hardening every scrape connection needs: the default application name,
/// a server-side `lock_timeout`, and a server-side `statement_timeout`.
///
/// The timeout is set as a connection startup option (`-c lock_timeout=...`) so it is
/// enforced by the backend itself. This is what prevents blocked scrape backends from
/// accumulating: a client-side (tokio) timeout only drops the client future — a backend
/// already waiting on a lock stays blocked server-side, holding its connection slot, until
/// the lock is granted. A server-side `lock_timeout` aborts the waiting backend and frees
/// the slot instead. Without it, a single long-held `AccessExclusiveLock` (routine DDL such
/// as `ALTER TABLE`, `VACUUM FULL`, `REINDEX`, `TRUNCATE`, or an abandoned transaction) can
/// let blocked scrapes accumulate until `max_connections` is exhausted and the whole cluster
/// stops accepting connections.
///
/// `lock_timeout` is intentionally overridable via the DSN, including `lock_timeout=0`, so
/// operators can choose to disable only lock-wait aborts when they explicitly accept that
/// tradeoff. `statement_timeout` is different: it must stay positive so an already-running
/// backend query cannot outlive the scrape indefinitely, and it must be lower than the
/// whole-scrape timeout so `PostgreSQL` gives up before the HTTP scrape does. If the DSN sets
/// `statement_timeout=0` or a timeout that is not lower than the scrape timeout, startup
/// fails.
///
/// # Errors
///
/// Returns an error when the DSN disables `statement_timeout`.
pub fn apply_connection_hardening(opts: PgConnectOptions) -> Result<PgConnectOptions> {
    let mut opts = apply_default_application_name(opts);
    let existing_options = opts.get_options().map(str::to_string);

    if existing_options
        .as_deref()
        .is_none_or(|options| pg_option_value(options, "lock_timeout").is_none())
    {
        opts = opts.options([("lock_timeout", get_lock_timeout_ms().to_string())]);
    }

    match existing_options
        .as_deref()
        .and_then(|options| pg_option_value(options, "statement_timeout"))
    {
        Some(value) if is_disabled_timeout_value(&value) => Err(disabled_statement_timeout_error()),
        Some(value) => {
            validate_statement_timeout_value(&value)?;
            Ok(opts)
        }
        None => {
            let statement_timeout_ms = get_statement_timeout_ms();
            validate_statement_timeout_micros(
                u128::from(statement_timeout_ms) * 1_000,
                &format!("{statement_timeout_ms}ms"),
            )?;
            Ok(opts.options([("statement_timeout", statement_timeout_ms.to_string())]))
        }
    }
}

fn pg_option_value(options: &str, key: &str) -> Option<String> {
    let tokens = split_pg_options(options);
    let mut value = None;
    let mut index = 0;

    while let Some(token) = tokens.get(index) {
        if token == "-c" {
            if let Some(setting) = tokens.get(index + 1) {
                value = option_value_from_setting(setting, key).or(value);
            }
            index += 2;
            continue;
        }

        if let Some(setting) = token.strip_prefix("-c")
            && !setting.is_empty()
        {
            value = option_value_from_setting(setting, key).or(value);
            index += 1;
            continue;
        }

        if let Some(setting) = token.strip_prefix("--") {
            value = option_value_from_setting(setting, key).or(value);
            index += 1;
            continue;
        }

        value = option_value_from_setting(token, key).or(value);
        index += 1;
    }

    value
}

fn option_value_from_setting(setting: &str, key: &str) -> Option<String> {
    let (name, value) = setting.split_once('=')?;
    if name.trim() == key {
        Some(value.trim().to_string())
    } else {
        None
    }
}

fn split_pg_options(options: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut escaped = false;

    for ch in options.chars() {
        if escaped {
            current.push(ch);
            escaped = false;
            continue;
        }

        if ch == '\\' {
            escaped = true;
            continue;
        }

        if ch.is_whitespace() {
            if !current.is_empty() {
                tokens.push(std::mem::take(&mut current));
            }
        } else {
            current.push(ch);
        }
    }

    if escaped {
        current.push('\\');
    }

    if !current.is_empty() {
        tokens.push(current);
    }

    tokens
}

fn is_disabled_timeout_value(value: &str) -> bool {
    timeout_value_micros(value).is_some_and(|micros| micros == 0)
}

fn disabled_statement_timeout_error() -> anyhow::Error {
    anyhow!(
        "statement_timeout=0 disables the server-side query timeout; set a positive statement_timeout or omit it to use the pg_exporter default"
    )
}

fn validate_statement_timeout_value(value: &str) -> Result<()> {
    let micros = timeout_value_micros(value).ok_or_else(|| {
        anyhow!(
            "statement_timeout value {value:?} is not a supported positive duration; use ms, s, min, h, or d units and keep it lower than scrape_timeout"
        )
    })?;
    validate_statement_timeout_micros(micros, value)
}

fn validate_statement_timeout_micros(timeout_micros: u128, value: &str) -> Result<()> {
    if timeout_micros == 0 {
        return Err(disabled_statement_timeout_error());
    }

    let scrape_timeout_micros = get_scrape_timeout().as_micros();
    if timeout_micros >= scrape_timeout_micros {
        return Err(anyhow!(
            "statement_timeout ({value}) must be lower than scrape_timeout ({:?}); increase --scrape.timeout-ms/PG_EXPORTER_SCRAPE_TIMEOUT_MS or lower statement_timeout",
            get_scrape_timeout()
        ));
    }

    Ok(())
}

fn timeout_value_micros(value: &str) -> Option<u128> {
    let normalized = value
        .trim()
        .trim_matches('\'')
        .trim_matches('"')
        .trim()
        .to_ascii_lowercase();

    let (number, unit) = split_timeout_number_and_unit(&normalized)?;
    let multiplier = timeout_unit_micros(unit)?;
    decimal_scaled_to_micros(number, multiplier)
}

fn split_timeout_number_and_unit(value: &str) -> Option<(&str, &str)> {
    let mut end = 0;
    let mut saw_digit = false;
    let mut saw_dot = false;

    for (index, ch) in value.char_indices() {
        if index == 0 && ch == '+' {
            end = ch.len_utf8();
            continue;
        }

        if ch.is_ascii_digit() {
            saw_digit = true;
            end = index + ch.len_utf8();
            continue;
        }

        if ch == '.' && !saw_dot {
            saw_dot = true;
            end = index + ch.len_utf8();
            continue;
        }

        break;
    }

    if !saw_digit {
        return None;
    }

    let number = value.get(..end)?.trim();
    let unit = value.get(end..)?.trim();
    Some((number, unit))
}

fn timeout_unit_micros(unit: &str) -> Option<u128> {
    match unit {
        "" | "ms" | "msec" | "msecs" | "millisecond" | "milliseconds" => Some(1_000),
        "us" | "usec" | "usecs" | "microsecond" | "microseconds" => Some(1),
        "s" | "sec" | "secs" | "second" | "seconds" => Some(1_000_000),
        "min" | "mins" | "minute" | "minutes" => Some(60_000_000),
        "h" | "hr" | "hrs" | "hour" | "hours" => Some(3_600_000_000),
        "d" | "day" | "days" => Some(86_400_000_000),
        _ => None,
    }
}

fn decimal_scaled_to_micros(number: &str, multiplier: u128) -> Option<u128> {
    let number = number.strip_prefix('+').unwrap_or(number);
    if number.is_empty() {
        return None;
    }

    let (whole, fractional) = number.split_once('.').unwrap_or((number, ""));
    let whole_value = if whole.is_empty() {
        0
    } else {
        parse_ascii_decimal_u128(whole)?
    };

    let mut micros = whole_value.checked_mul(multiplier)?;

    if !fractional.is_empty() {
        let fractional_value = parse_ascii_decimal_u128(fractional)?;
        let mut scale = 1_u128;
        for _ in fractional.bytes() {
            scale = scale.checked_mul(10)?;
        }
        micros = micros.checked_add(fractional_value.checked_mul(multiplier)? / scale)?;
    }

    Some(micros)
}

fn parse_ascii_decimal_u128(value: &str) -> Option<u128> {
    let mut parsed = 0_u128;
    for byte in value.bytes() {
        if !byte.is_ascii_digit() {
            return None;
        }
        parsed = parsed
            .checked_mul(10)?
            .checked_add(u128::from(byte - b'0'))?;
    }
    Some(parsed)
}

/// Set the excluded databases from CLI/env. Call this once during startup.
pub fn set_excluded_databases(list: Vec<String>) {
    let mut cleaned: Vec<String> = list
        .into_iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    cleaned.dedup();
    let _ = EXCLUDED.set(Arc::from(cleaned));
}

/// Get the excluded databases as a static slice.
#[inline]
pub fn get_excluded_databases() -> &'static [String] {
    match EXCLUDED.get() {
        Some(arc) => &arc[..],
        None => &[],
    }
}

/// Convenience check: is a given database name excluded?
#[inline]
#[must_use]
pub fn is_database_excluded(datname: &str) -> bool {
    get_excluded_databases().iter().any(|d| d == datname)
}

/// Record the `PostgreSQL` version if none is known yet. Call this once during startup
/// after connecting.
///
/// A version that is already known is left alone, so this cannot move the cache; use
/// [`refresh_pg_version`] to follow the server.
pub fn set_pg_version(version: i32) {
    init_version(&PG_VERSION, version);
}

/// Replace the cached version with the one the server reports now.
///
/// Returns the previous value when it differed (0 if none was known), and `None` when
/// the version is unchanged or `version` is not a valid version number.
#[must_use]
pub fn refresh_pg_version(version: i32) -> Option<i32> {
    replace_version(&PG_VERSION, version)
}

fn init_version(cell: &AtomicI32, version: i32) {
    let _ = cell.compare_exchange(0, version, Ordering::Relaxed, Ordering::Relaxed);
}

fn replace_version(cell: &AtomicI32, version: i32) -> Option<i32> {
    if version <= 0 {
        return None;
    }

    let previous = cell.swap(version, Ordering::Relaxed);
    (previous != version).then_some(previous)
}

/// Get the `PostgreSQL` version number.
/// Returns 0 if not set (should never happen in production).
#[inline]
pub fn get_pg_version() -> i32 {
    PG_VERSION.load(Ordering::Relaxed)
}

/// Check if `PostgreSQL` version is at least the specified minimum.
#[inline]
#[must_use]
pub fn is_pg_version_at_least(min_version: i32) -> bool {
    get_pg_version() >= min_version
}

/// How a failed collector query should be treated.
///
/// See [`crate::collectors::Collector::collect_once`] for the contract. The distinction
/// matters because a skip **clears** the collector's metrics while an error preserves them:
/// misfiling a transient fault as a skip destroys the last good snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryFailure {
    /// The view, function or setting does not exist here (`42P01`, `42883`, `42704`).
    Absent,
    /// The role may not read it (`42501`). Worth warning about once — it is a
    /// configuration problem, not a version difference.
    Denied,
    /// Anything else: a genuine fault, which must propagate so the previous snapshot is
    /// preserved rather than cleared.
    Fault,
}

/// Shared `SQLSTATE` constants.
///
/// The *strings* are centralized so they cannot drift, but the *classification* stays with
/// each query: a view read should accept `42P01`, a function call `42883`, and neither should
/// silently accept the other. [`classify_query_error`] collapses all three absence codes into
/// one answer, so use it only where they are genuinely equivalent.
///
/// `SQLSTATE` for a missing table or view.
pub const UNDEFINED_TABLE: &str = "42P01";
/// `SQLSTATE` for a missing function.
pub const UNDEFINED_FUNCTION: &str = "42883";
/// `SQLSTATE` for a missing object, including an unrecognised configuration parameter.
pub const UNDEFINED_OBJECT: &str = "42704";
/// `SQLSTATE` for a column the relation does not have.
pub const UNDEFINED_COLUMN: &str = "42703";
/// `SQLSTATE` for a database that does not exist (`invalid_catalog_name`).
pub const UNDEFINED_DATABASE: &str = "3D000";
/// `SQLSTATE` for a permission failure.
pub const INSUFFICIENT_PRIVILEGE: &str = "42501";

/// Classifies a failed query so a collector can tell "not available here" from "broke".
///
/// Deliberately keyed on `SQLSTATE` rather than the error message: matching a view name in
/// the message text reads a permission error as an absent view, because the name appears in
/// both.
#[must_use]
pub fn classify_query_error(error: &sqlx::Error) -> QueryFailure {
    let code = match error {
        sqlx::Error::Database(db_error) => db_error.code().map(|code| code.to_string()),
        _ => None,
    };

    match code.as_deref() {
        Some(UNDEFINED_TABLE | UNDEFINED_FUNCTION | UNDEFINED_OBJECT) => QueryFailure::Absent,
        Some(INSUFFICIENT_PRIVILEGE) => QueryFailure::Denied,
        _ => QueryFailure::Fault,
    }
}

/// Whether a query failed because it named a column the relation does not have.
///
/// Kept apart from [`classify_query_error`] on purpose: a missing column is not "the
/// feature is absent here". It means the query was built for another shape of the same
/// relation, which only the caller knows how to rebuild.
#[must_use]
pub fn is_undefined_column(error: &sqlx::Error) -> bool {
    matches!(
        error,
        sqlx::Error::Database(db_error) if db_error.code().as_deref() == Some(UNDEFINED_COLUMN)
    )
}

/// Whether a query failed because it named a database that does not exist.
///
/// A statement that lists `pg_database` and then calls a function per database, such as
/// `pg_database_size(datname)`, gets this when a database is dropped between the two: the
/// row was visible to the scan and the database is gone by the time the function runs.
#[must_use]
pub fn is_undefined_database(error: &sqlx::Error) -> bool {
    matches!(
        error,
        sqlx::Error::Database(db_error) if db_error.code().as_deref() == Some(UNDEFINED_DATABASE)
    )
}

/// Set while the missing privilege has been reported, so that it is logged once and again
/// only after the privilege was granted and taken away.
static HIDDEN_SESSIONS_WARNED: AtomicBool = AtomicBool::new(false);

/// SQL expression: whether the role sees the statistics of every other role, which
/// `pg_monitor` includes. Before `PostgreSQL` 15 the server asks for the bare membership,
/// since then for a role whose privileges are inherited.
pub const SEES_ALL_STATS_SQL: &str = "pg_has_role(current_user, 'pg_read_all_stats', \
     CASE WHEN current_setting('server_version_num')::int < 150000 THEN 'MEMBER' ELSE 'USAGE' END)";

/// Whether the exporter role sees the details of the sessions of other roles.
///
/// Without `pg_read_all_stats`, `PostgreSQL` shows those sessions in `pg_stat_activity` with
/// a NULL `state`, `backend_type`, `query_start` and so on, and leaves them out of
/// `pg_stat_ssl`. Counted anyway, a server that is out of connections reads as idle, so a
/// collector must not publish such counts.
///
/// This asks for the privilege and not for hidden sessions: a hidden row does not say what it
/// is (a client, one that is still logging in, a replication worker), and one can appear
/// between this query and the next.
///
/// # Errors
///
/// Returns an error when the query fails.
pub async fn session_details_visible(pool: &PgPool) -> Result<bool> {
    let sql = format!("SELECT {SEES_ALL_STATS_SQL}");
    let visible: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(sql.as_str()))
        .fetch_one(pool)
        .await?;

    if visible {
        HIDDEN_SESSIONS_WARNED.store(false, Ordering::Relaxed);
    } else if !HIDDEN_SESSIONS_WARNED.swap(true, Ordering::Relaxed) {
        error!(
            "the exporter role cannot see the sessions of other roles; connection, wait event, \
             long-running query and TLS connection metrics will not be published \
             (GRANT pg_monitor TO <exporter role>)"
        );
    }
    Ok(visible)
}

/// Resolves `server_version_num`, preferring the value cached at startup and falling
/// back to a direct query.
///
/// [`is_pg_version_at_least`] is not a substitute: it reads only the process-wide cache
/// and reports `false` when that cache is unset, which silently disables every
/// version-gated collector when one is driven outside the normal startup path (a test,
/// or a collector exercised on its own). The fallback query is the point.
///
/// # Errors
///
/// Returns an error when the cache is unset *and* the fallback query fails.
pub async fn resolve_server_version(pool: &PgPool) -> Result<i32> {
    let cached = get_pg_version();
    if cached > 0 {
        return Ok(cached);
    }

    let row = sqlx::query("SELECT current_setting('server_version_num')::int AS v")
        .fetch_one(pool)
        .await?;
    Ok(row.try_get::<i32, _>("v")?)
}

/// Set the max per-database collection concurrency. Call this once at startup from
/// CLI/env. Values are clamped to the supported range as a final defensive boundary.
pub fn set_max_db_concurrency(value: usize) {
    let _ = MAX_DB_CONCURRENCY.set(sanitized_concurrency(value));
}

/// Set scrape timeout knobs from CLI/env. Call once during startup.
pub fn set_scrape_timeouts(
    connect_timeout_ms: u64,
    lock_timeout_ms: u64,
    statement_timeout_ms: u64,
    scrape_timeout_ms: u64,
) {
    let _ = CONNECT_TIMEOUT_MS.set(nonzero_timeout_or_default(
        connect_timeout_ms,
        super::DEFAULT_CONNECT_TIMEOUT_MS,
    ));
    let _ = LOCK_TIMEOUT_MS.set(nonzero_timeout_or_default(
        lock_timeout_ms,
        super::DEFAULT_LOCK_TIMEOUT_MS,
    ));
    let _ = STATEMENT_TIMEOUT_MS.set(nonzero_timeout_or_default(
        statement_timeout_ms,
        super::DEFAULT_STATEMENT_TIMEOUT_MS,
    ));
    let _ = SCRAPE_TIMEOUT_MS.set(nonzero_timeout_or_default(
        scrape_timeout_ms,
        super::DEFAULT_SCRAPE_TIMEOUT_MS,
    ));
}

/// Clamp a requested concurrency to the supported range. A zero-permit semaphore would
/// deadlock every multi-database collector, while an arbitrarily large value could exhaust
/// `PostgreSQL` connections if a non-CLI caller bypassed startup validation.
#[inline]
#[must_use]
const fn sanitized_concurrency(value: usize) -> usize {
    if value == 0 {
        1
    } else if value > super::MAX_DB_QUERY_CONCURRENCY_LIMIT {
        super::MAX_DB_QUERY_CONCURRENCY_LIMIT
    } else {
        value
    }
}

#[inline]
#[must_use]
const fn nonzero_timeout_or_default(value: u64, default: u64) -> u64 {
    if value == 0 { default } else { value }
}

/// Get the max per-database collection concurrency, falling back to the compile-time
/// default (`MAX_DB_QUERY_CONCURRENCY`) when not explicitly set (e.g. in tests).
#[inline]
#[must_use]
pub fn get_max_db_concurrency() -> usize {
    MAX_DB_CONCURRENCY
        .get()
        .copied()
        .unwrap_or(super::MAX_DB_QUERY_CONCURRENCY)
}

#[inline]
#[must_use]
pub fn get_lock_timeout_ms() -> u64 {
    LOCK_TIMEOUT_MS
        .get()
        .copied()
        .unwrap_or(super::DEFAULT_LOCK_TIMEOUT_MS)
}

#[inline]
#[must_use]
pub fn get_connect_timeout() -> Duration {
    Duration::from_millis(
        CONNECT_TIMEOUT_MS
            .get()
            .copied()
            .unwrap_or(super::DEFAULT_CONNECT_TIMEOUT_MS),
    )
}

#[inline]
#[must_use]
pub fn get_statement_timeout_ms() -> u64 {
    STATEMENT_TIMEOUT_MS
        .get()
        .copied()
        .unwrap_or(super::DEFAULT_STATEMENT_TIMEOUT_MS)
}

#[inline]
#[must_use]
pub fn get_scrape_timeout() -> Duration {
    Duration::from_millis(
        SCRAPE_TIMEOUT_MS
            .get()
            .copied()
            .unwrap_or(super::DEFAULT_SCRAPE_TIMEOUT_MS),
    )
}

/// Validate that connection attempts fail before the whole HTTP scrape does.
///
/// This keeps a plain database connectivity outage in the normal `200` + `pg_up 0` path
/// instead of letting the outer `/metrics` timeout fire first.
///
/// # Errors
///
/// Returns an error when the connect timeout is not lower than the scrape timeout.
pub fn validate_connect_timeout_budget() -> Result<()> {
    validate_connect_timeout_budget_for(get_connect_timeout(), get_scrape_timeout())
}

fn validate_connect_timeout_budget_for(
    connect_timeout: Duration,
    scrape_timeout: Duration,
) -> Result<()> {
    if connect_timeout >= scrape_timeout {
        return Err(anyhow!(
            "connect_timeout ({connect_timeout:?}) must be lower than scrape_timeout ({scrape_timeout:?}); increase --scrape.timeout-ms/PG_EXPORTER_SCRAPE_TIMEOUT_MS or lower --scrape.connect-timeout-ms/PG_EXPORTER_CONNECT_TIMEOUT_MS"
        ));
    }

    Ok(())
}

/// Acquire a permit from the global non-default-database query limiter.
///
/// # Errors
///
/// Returns an error if the limiter has been closed.
pub async fn acquire_db_query_permit() -> Result<DbQueryPermit> {
    let limiter = DB_QUERY_SEMAPHORE
        .get_or_init(|| Arc::new(Semaphore::new(get_max_db_concurrency())))
        .clone();
    acquire_db_query_permit_from(limiter).await
}

async fn acquire_db_query_permit_from(limiter: Arc<Semaphore>) -> Result<DbQueryPermit> {
    let context = super::permit_metrics::current_context();
    let wait = context
        .as_ref()
        .and_then(super::permit_metrics::PermitContext::start_wait);
    let permit = limiter
        .acquire_owned()
        .await
        .map_err(|_| anyhow!("database query concurrency semaphore closed"))?;
    drop(wait);
    Ok(DbQueryPermit {
        _permit: permit,
        _hold_observation: context
            .as_ref()
            .and_then(super::permit_metrics::PermitContext::start_hold),
    })
}

/// Initialize (idempotent) the base connect options from the provided DSN (`SecretString`).
/// Also records the default database name for default-pool routing.
///
/// # Errors
///
/// Returns an error if DSN parsing fails
pub fn set_base_connect_options_from_dsn(dsn: &SecretString) -> Result<()> {
    let mut base = BASE_OPTS.write().unwrap_or_else(PoisonError::into_inner);
    if base.is_none() {
        let opts = apply_connection_hardening(PgConnectOptions::from_str(dsn.expose_secret())?)?;

        // Record default database name if present, else fallback to "postgres".
        // PgConnectOptions::get_database() returns Option<&str>.
        let dbname = opts.get_database().unwrap_or("postgres").to_string();
        let _ = DEFAULT_DB.set(dbname);
        *base = Some(opts);
    }

    Ok(())
}

/// Replace the base connect options with a value built again from the same DSN.
///
/// Connections opened from now on use `opts`, and with it the TLS connector built from
/// the renewed files. The default database is not touched: it comes from the DSN, which
/// does not change while the exporter runs.
pub(crate) fn replace_base_connect_options(opts: PgConnectOptions) {
    *BASE_OPTS.write().unwrap_or_else(PoisonError::into_inner) = Some(opts);
}

/// Returns the default database name derived from the DSN, if available.
#[inline]
pub fn get_default_database() -> Option<&'static str> {
    DEFAULT_DB.get().map(std::string::String::as_str)
}

/// Build connect options for a specific database name based on the base DSN.
///
/// # Errors
///
/// Returns an error if base options are not initialized
pub fn connect_options_for_db(datname: &str) -> Result<PgConnectOptions> {
    let base = BASE_OPTS
        .read()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
        .ok_or_else(|| {
            anyhow!("BASE_OPTS not set; call set_base_connect_options_from_dsn() at startup")
        })?;
    Ok(base.database(datname))
}

/// A connection error as text for a log line.
///
/// `SQLx` and the PEM parser quote what they could not parse: a certificate bundle
/// given inline, or the bytes of a line of a key file, as a list of numbers. Such a
/// message is replaced as a whole; every other error is returned as it is.
pub(crate) fn printable_connect_error(error: &sqlx::Error) -> String {
    let text = error.to_string();
    if !matches!(error, sqlx::Error::Tls(_) | sqlx::Error::Configuration(_)) {
        return text;
    }
    let bytes_as_numbers = text
        .as_bytes()
        .windows(2)
        .any(|pair| matches!(pair, [b'[', digit] if digit.is_ascii_digit()));
    // `Invalid certificate file: <path>` names a file; without `file:` the bundle follows.
    let quoted_bundle =
        text.contains("Invalid certificate") && !text.contains("Invalid certificate file: ");
    if bytes_as_numbers
        || quoted_bundle
        || ["-----", "section", "base64"]
            .iter()
            .any(|marker| text.contains(marker))
    {
        return "a TLS certificate or key cannot be parsed as PEM".to_string();
    }
    text
}

/// Open a fresh connection to the specified non-default database.
///
/// Connections are intentionally **not** pooled or cached: the caller runs a single scrape
/// query and passes its result and connection to `finish_db_query` for graceful shutdown.
/// Combined with the global concurrency limit, this bounds the per-database footprint to the
/// concurrency limit — regardless of how many databases exist — instead of pinning one
/// persistent connection per database (which would exhaust `max_connections` on large or
/// connection-constrained clusters, e.g. AWS RDS). The default database must use the shared
/// pool created at startup.
///
/// Returns `None` if the database disappeared after discovery.
///
/// # Errors
/// Returns an error if called for the default database, or if the connection fails
/// for another reason.
pub async fn open_db_connection(
    datname: &str,
    _permit: &DbQueryPermit,
) -> Result<Option<PgConnection>> {
    if let Some(def) = get_default_database()
        && def == datname
    {
        return Err(anyhow!(
            "open_db_connection called for default database; use shared pool"
        ));
    }

    let opts = connect_options_for_db(datname)?;
    let connect_timeout = get_connect_timeout();
    let connection = timeout(connect_timeout, PgConnection::connect_with(&opts))
        .await
        .map_err(|_| {
            anyhow!(
                "connecting to database {datname:?} exceeded connect timeout of {connect_timeout:?}"
            )
        })?;
    match connection {
        Ok(conn) => Ok(Some(conn)),
        Err(error) if is_undefined_database(&error) => {
            tracing::debug!(database = datname, "database disappeared before connection");
            Ok(None)
        }
        Err(error) => Err(connect_error(error)),
    }
}

/// The error of a failed connection, for the collectors that log it and put it into
/// the response of a failed scrape. It keeps its type, which callers may inspect,
/// unless its text quotes a TLS file; see [`printable_connect_error`].
fn connect_error(error: sqlx::Error) -> anyhow::Error {
    let printable = printable_connect_error(&error);
    if printable == error.to_string() {
        error.into()
    } else {
        anyhow!(printable)
    }
}

/// Close an ephemeral query's connection while its concurrency permit is still held.
///
/// Both successful and failed queries send PostgreSQL's Terminate message and shut down TLS.
/// Shutdown is bounded by the connect timeout and the enclosing scrape deadline. Cancellation
/// still drops the connection immediately; no cleanup task outlives the scrape.
///
/// # Errors
///
/// Preserves the query error if both query and shutdown fail; otherwise returns shutdown errors.
pub(crate) async fn finish_db_query<T>(
    conn: PgConnection,
    _permit: &DbQueryPermit,
    datname: &str,
    result: Result<T>,
) -> Result<T> {
    let close_timeout = get_connect_timeout();
    let closed = match timeout(close_timeout, conn.close()).await {
        Ok(result) => result.with_context(|| format!("closing connection to database {datname:?}")),
        Err(_) => Err(anyhow!(
            "closing connection to database {datname:?} exceeded timeout of {close_timeout:?}"
        )),
    };
    match result {
        Ok(value) => {
            closed?;
            Ok(value)
        }
        Err(query_error) => {
            if let Err(close_error) = closed {
                tracing::warn!(database = datname, error = %close_error,
                    "failed to close database connection after query failure");
            }
            Err(query_error)
        }
    }
}

#[cfg(test)]
mod printable_connect_error_tests {
    use super::{connect_error, printable_connect_error};

    const REPLACED: &str = "a TLS certificate or key cannot be parsed as PEM";

    #[test]
    fn messages_that_quote_file_contents_are_replaced() {
        for quoting in [
            // SQLx, for a bundle given inline.
            "Invalid certificate -----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----",
            "Invalid certificate MIIBsecret",
            // The PEM parser, for a line of a key file.
            "illegal section start: [45, 45, 45, 45, 45, 66, 69, 71, 73, 78]",
            "base64 decode error: [83, 69, 67, 82, 69, 84]",
        ] {
            assert_eq!(
                printable_connect_error(&sqlx::Error::Tls(quoting.into())),
                REPLACED,
                "{quoting}"
            );
            assert_eq!(
                printable_connect_error(&sqlx::Error::Configuration(quoting.into())),
                REPLACED,
                "{quoting}"
            );
        }
    }

    #[test]
    fn a_per_database_connection_error_keeps_its_type_unless_it_quotes_a_file() {
        let quoting =
            sqlx::Error::Configuration("illegal section start: [45, 45, 45, 66, 69]".into());
        let replaced = connect_error(quoting);
        assert_eq!(replaced.to_string(), REPLACED);
        assert!(replaced.downcast_ref::<sqlx::Error>().is_none());

        let kept = connect_error(sqlx::Error::PoolTimedOut);
        assert!(matches!(
            kept.downcast_ref::<sqlx::Error>(),
            Some(sqlx::Error::PoolTimedOut)
        ));
    }

    #[test]
    fn other_messages_are_kept() {
        for (error, kept) in [
            (
                sqlx::Error::Tls("invalid peer certificate: UnknownIssuer".into()),
                "invalid peer certificate: UnknownIssuer",
            ),
            (
                sqlx::Error::Tls("Invalid certificate file: /tls/ca.crt".into()),
                "/tls/ca.crt",
            ),
            (
                sqlx::Error::Configuration("no keys found pem file".into()),
                "no keys found pem file",
            ),
            (
                sqlx::Error::Configuration("user auth key and certs must be given together".into()),
                "must be given together",
            ),
            // Only TLS and configuration errors can quote a file.
            (
                sqlx::Error::Protocol("unexpected [1, 2] section".into()),
                "unexpected [1, 2] section",
            ),
        ] {
            let text = printable_connect_error(&error);
            assert!(text.contains(kept), "{text}");
        }
    }
}

#[cfg(test)]
mod permit_timing_tests {
    use super::acquire_db_query_permit_from;
    use crate::collectors::permit_metrics::{PermitMetrics, inherit, scope};
    use anyhow::{Result, anyhow, ensure};
    use prometheus::Registry;
    use std::{sync::Arc, time::Duration};
    use tokio::{sync::Semaphore, time::advance};

    fn assert_observation(
        registry: &Registry,
        phase: &str,
        collector: &str,
        count: u64,
        seconds: f64,
    ) -> Result<()> {
        let families = registry.gather();
        let name = format!("pg_exporter_collector_permit_{phase}_seconds");
        let histogram = families
            .iter()
            .find(|f| f.name() == name)
            .and_then(|f| {
                f.get_metric().iter().find(|m| {
                    m.get_label()
                        .iter()
                        .any(|l| l.name() == "collector" && l.value() == collector)
                })
            })
            .ok_or_else(|| anyhow!("missing {name} for {collector}"))?
            .get_histogram();
        ensure!(
            histogram.get_sample_count() == count,
            "unexpected observation count"
        );
        ensure!(
            (histogram.get_sample_sum() - seconds).abs() < 1e-9,
            "{collector} {phase}: expected {seconds}, got {}",
            histogram.get_sample_sum()
        );
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn contention_separates_wait_from_hold_and_keeps_owner() -> Result<()> {
        let metrics = PermitMetrics::new()?;
        let registry = Registry::new();
        metrics.register(&registry)?;
        let limiter = Arc::new(Semaphore::new(1));
        let stat = scope(
            Some(metrics.context("stat")),
            acquire_db_query_permit_from(Arc::clone(&limiter)),
        )
        .await?;
        advance(Duration::from_secs(2)).await;
        let mut index = Box::pin(scope(
            Some(metrics.context("index")),
            acquire_db_query_permit_from(Arc::clone(&limiter)),
        ));
        assert!(futures::poll!(&mut index).is_pending());
        advance(Duration::from_secs(3)).await;
        drop(stat);
        let index = index.await?;
        advance(Duration::from_secs(2)).await;
        drop(index);
        assert_eq!(limiter.available_permits(), 1);
        assert_observation(&registry, "wait", "stat", 1, 0.0)?;
        assert_observation(&registry, "hold", "stat", 1, 5.0)?;
        assert_observation(&registry, "wait", "index", 1, 3.0)?;
        assert_observation(&registry, "hold", "index", 1, 2.0)
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_wait_records_once_without_a_hold_or_permit_leak() -> Result<()> {
        let metrics = PermitMetrics::new()?;
        let registry = Registry::new();
        metrics.register(&registry)?;
        let limiter = Arc::new(Semaphore::new(1));
        let held = acquire_db_query_permit_from(Arc::clone(&limiter)).await?;
        let mut pending = Box::pin(scope(
            Some(metrics.context("index")),
            acquire_db_query_permit_from(Arc::clone(&limiter)),
        ));
        assert!(futures::poll!(&mut pending).is_pending());
        advance(Duration::from_secs(4)).await;
        drop(pending);
        assert_observation(&registry, "wait", "index", 1, 4.0)?;
        assert!(
            registry
                .gather()
                .iter()
                .all(|f| f.name() != "pg_exporter_collector_permit_hold_seconds")
        );
        drop(held);
        assert_eq!(limiter.available_permits(), 1);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn aborted_spawn_inherits_context_and_releases_held_permit() -> Result<()> {
        let metrics = PermitMetrics::new()?;
        let registry = Registry::new();
        metrics.register(&registry)?;
        let limiter = Arc::new(Semaphore::new(1));
        let child_limiter = Arc::clone(&limiter);
        let (ready, acquired) = tokio::sync::oneshot::channel();
        scope(Some(metrics.context("sequences")), async move {
            let child = tokio::spawn(inherit(async move {
                let _permit = acquire_db_query_permit_from(child_limiter).await?;
                let _ = ready.send(());
                std::future::pending::<()>().await;
                Ok::<_, anyhow::Error>(())
            }));
            acquired.await?;
            advance(Duration::from_secs(5)).await;
            child.abort();
            ensure!(child.await.is_err(), "child must be cancelled");
            Ok::<_, anyhow::Error>(())
        })
        .await?;
        assert_eq!(limiter.available_permits(), 1);
        assert_observation(&registry, "wait", "sequences", 1, 0.0)?;
        assert_observation(&registry, "hold", "sequences", 1, 5.0)
    }

    #[tokio::test(start_paused = true)]
    async fn contexts_are_registry_local_and_optional() -> Result<()> {
        let a = PermitMetrics::new()?;
        let b = PermitMetrics::new()?;
        let registry_a = Registry::new();
        let registry_b = Registry::new();
        a.register(&registry_a)?;
        b.register(&registry_b)?;
        let limiter = Arc::new(Semaphore::new(1));
        let held = scope(
            Some(a.context("index")),
            acquire_db_query_permit_from(Arc::clone(&limiter)),
        )
        .await?;
        advance(Duration::from_secs(1)).await;
        drop(held);
        let held = scope(
            Some(b.context("index")),
            acquire_db_query_permit_from(Arc::clone(&limiter)),
        )
        .await?;
        advance(Duration::from_secs(2)).await;
        drop(held);
        drop(scope(None, acquire_db_query_permit_from(limiter)).await?);
        assert_observation(&registry_a, "hold", "index", 1, 1.0)?;
        assert_observation(&registry_b, "hold", "index", 1, 2.0)?;
        a.reset();
        assert_eq!(
            registry_a.gather(),
            [] as [prometheus::proto::MetricFamily; 0]
        );
        assert_observation(&registry_b, "hold", "index", 1, 2.0)
    }

    #[tokio::test(start_paused = true)]
    async fn closed_limiter_records_failed_wait_without_a_hold() -> Result<()> {
        let metrics = PermitMetrics::new()?;
        let registry = Registry::new();
        metrics.register(&registry)?;
        let limiter = Arc::new(Semaphore::new(1));
        limiter.close();
        assert!(
            scope(
                Some(metrics.context("vacuum")),
                acquire_db_query_permit_from(limiter)
            )
            .await
            .is_err()
        );
        assert_observation(&registry, "wait", "vacuum", 1, 0.0)?;
        assert!(
            registry
                .gather()
                .iter()
                .all(|f| f.name() != "pg_exporter_collector_permit_hold_seconds")
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn test_set_and_get_exclusions() {
        set_excluded_databases(vec![
            "postgres".into(),
            TEMPLATE0.into(),
            TEMPLATE0.into(), // duplicate
            " ".into(),       // empty after trim
        ]);

        let got = get_excluded_databases();
        assert_eq!(got, &["postgres".to_string(), TEMPLATE0.to_string()]);
        assert!(is_database_excluded("postgres"));
        assert!(!is_database_excluded("not_there"));
    }

    #[test]
    fn test_sanitized_concurrency_never_zero() {
        // Zero would deadlock collectors, and huge values would defeat the safety budget.
        assert_eq!(sanitized_concurrency(0), 1);
        assert_eq!(sanitized_concurrency(1), 1);
        assert_eq!(sanitized_concurrency(5), 5);
        assert_eq!(sanitized_concurrency(16), 16);
        assert_eq!(sanitized_concurrency(17), 16);
        assert_eq!(sanitized_concurrency(usize::MAX), 16);
    }

    #[test]
    fn test_get_max_db_concurrency_defaults_to_const_and_is_nonzero() {
        // Without an explicit set, the getter returns the compile-time default, and it is
        // always usable (>= 1) regardless of whether startup wiring ran.
        let value = get_max_db_concurrency();
        assert!(value >= 1, "concurrency must never be zero, got {value}");
        // When unset it must equal the shared default constant.
        if super::MAX_DB_CONCURRENCY.get().is_none() {
            assert_eq!(value, crate::collectors::MAX_DB_QUERY_CONCURRENCY);
        }
    }

    #[test]
    fn test_get_connect_timeout_defaults_to_const_and_is_nonzero() {
        let value = get_connect_timeout();
        assert!(!value.is_zero(), "connect timeout must never be zero");

        if super::CONNECT_TIMEOUT_MS.get().is_none() {
            assert_eq!(
                value,
                Duration::from_millis(crate::collectors::DEFAULT_CONNECT_TIMEOUT_MS)
            );
        }
    }

    #[test]
    fn test_validate_connect_timeout_budget_accepts_default() -> Result<()> {
        validate_connect_timeout_budget()
    }

    #[test]
    fn test_validate_connect_timeout_budget_rejects_timeout_at_or_above_scrape() {
        for connect_timeout in [Duration::from_secs(15), Duration::from_secs(16)] {
            let error =
                validate_connect_timeout_budget_for(connect_timeout, Duration::from_secs(15))
                    .err()
                    .map(|error| error.to_string());

            assert!(
                error.is_some_and(|message| message.contains("must be lower than scrape_timeout")),
                "connect timeout {connect_timeout:?} must be rejected"
            );
        }
    }

    // These exercise the helpers on a local cell. The process-wide cache is refreshed
    // by every DB-backed test that runs a scrape, so asserting on it here would depend
    // on test execution order.
    #[test]
    fn startup_version_is_recorded_once() {
        let cell = AtomicI32::new(0);

        init_version(&cell, 160_000);
        assert_eq!(cell.load(Ordering::Relaxed), 160_000);

        // A second startup-style write must not move a known version.
        init_version(&cell, 170_000);
        assert_eq!(cell.load(Ordering::Relaxed), 160_000);
    }

    #[test]
    fn refreshed_version_follows_the_server() {
        let cell = AtomicI32::new(0);

        // First detection reports that nothing was known before.
        assert_eq!(replace_version(&cell, 170_011), Some(0));
        // An unchanged server is not a change.
        assert_eq!(replace_version(&cell, 170_011), None);
        // A major upgrade under a running exporter replaces the cached version and
        // reports the one it replaced.
        assert_eq!(replace_version(&cell, 180_006), Some(170_011));
        assert_eq!(cell.load(Ordering::Relaxed), 180_006);
    }

    #[test]
    fn refresh_ignores_values_that_are_not_versions() {
        let cell = AtomicI32::new(170_011);

        assert_eq!(replace_version(&cell, 0), None);
        assert_eq!(replace_version(&cell, -1), None);
        assert_eq!(cell.load(Ordering::Relaxed), 170_011);
    }

    #[test]
    fn test_apply_default_application_name_sets_pkg_name() -> Result<()> {
        let opts = PgConnectOptions::from_str("postgresql://localhost/postgres")?;
        let formatted = format!("{:?}", apply_default_application_name(opts));

        assert!(formatted.contains("application_name"));
        assert!(formatted.contains(DEFAULT_APPLICATION_NAME));
        Ok(())
    }

    #[test]
    fn test_apply_connection_hardening_sets_default_lock_timeout() -> Result<()> {
        // With no lock_timeout in the DSN, the safe default must be injected as a
        // server-side startup option so blocked scrape backends abort instead of piling up.
        let opts = PgConnectOptions::from_str("postgresql://localhost/postgres")?;
        let hardened = apply_connection_hardening(opts)?;
        let formatted = format!("{hardened:?}");
        let options = hardened.get_options().unwrap_or_default();

        assert!(formatted.contains(DEFAULT_APPLICATION_NAME));
        assert!(
            options.contains(&format!(
                "lock_timeout={}",
                crate::collectors::DEFAULT_LOCK_TIMEOUT_MS
            )),
            "expected default lock_timeout in {formatted}"
        );
        assert!(
            options.contains(&format!(
                "statement_timeout={}",
                crate::collectors::DEFAULT_STATEMENT_TIMEOUT_MS
            )),
            "expected default statement_timeout in {formatted}"
        );
        Ok(())
    }

    #[test]
    fn test_apply_connection_hardening_respects_dsn_lock_timeout() -> Result<()> {
        // An operator-provided lock_timeout (via the DSN `options` parameter) must win: the
        // default is not injected, so the DSN value is the only one present.
        let opts = PgConnectOptions::from_str(
            "postgresql://localhost/postgres?options=-c%20lock_timeout%3D5000",
        )?;
        let hardened = apply_connection_hardening(opts)?;

        let options = hardened.get_options().unwrap_or_default();
        assert!(
            options.contains("lock_timeout=5000"),
            "operator lock_timeout should be preserved, got {options}"
        );
        assert!(
            !options.contains(&format!(
                "lock_timeout={}",
                crate::collectors::DEFAULT_LOCK_TIMEOUT_MS
            )),
            "default lock_timeout must not be appended when the DSN sets one, got {options}"
        );
        Ok(())
    }

    #[test]
    fn test_apply_connection_hardening_allows_dsn_lock_timeout_zero() -> Result<()> {
        let opts = PgConnectOptions::from_str(
            "postgresql://localhost/postgres?options=-c%20lock_timeout%3D0",
        )?;
        let hardened = apply_connection_hardening(opts)?;
        let options = hardened.get_options().unwrap_or_default();

        assert!(
            options.contains("lock_timeout=0"),
            "operator lock_timeout=0 should be preserved, got {options}"
        );
        assert!(
            options.contains(&format!(
                "statement_timeout={}",
                crate::collectors::DEFAULT_STATEMENT_TIMEOUT_MS
            )),
            "statement_timeout backstop must remain, got {options}"
        );
        Ok(())
    }

    #[test]
    fn test_apply_connection_hardening_does_not_confuse_deadlock_timeout() -> Result<()> {
        let opts = PgConnectOptions::from_str(
            "postgresql://localhost/postgres?options=-c%20deadlock_timeout%3D5000",
        )?;
        let hardened = apply_connection_hardening(opts)?;
        let options = hardened.get_options().unwrap_or_default();

        assert!(
            options.contains("deadlock_timeout=5000"),
            "operator deadlock_timeout should be preserved, got {options}"
        );
        assert!(
            options.contains(&format!(
                "lock_timeout={}",
                crate::collectors::DEFAULT_LOCK_TIMEOUT_MS
            )),
            "deadlock_timeout must not suppress the default lock_timeout, got {options}"
        );
        Ok(())
    }

    #[test]
    fn test_apply_connection_hardening_respects_positive_dsn_statement_timeout() -> Result<()> {
        let opts = PgConnectOptions::from_str(
            "postgresql://localhost/postgres?options=-c%20statement_timeout%3D5000",
        )?;
        let hardened = apply_connection_hardening(opts)?;
        let options = hardened.get_options().unwrap_or_default();

        assert!(
            options.contains("statement_timeout=5000"),
            "operator statement_timeout should be preserved, got {options}"
        );
        assert!(
            !options.contains(&format!(
                "statement_timeout={}",
                crate::collectors::DEFAULT_STATEMENT_TIMEOUT_MS
            )),
            "default statement_timeout must not be appended when DSN sets one, got {options}"
        );
        Ok(())
    }

    #[test]
    fn test_apply_connection_hardening_rejects_disabled_statement_timeout() -> Result<()> {
        for value in [
            "0",
            "00",
            "+0",
            "0.0",
            "0ms",
            "0s",
            "0 seconds",
            "0 milliseconds",
        ] {
            let opts = PgConnectOptions::from_str(&format!(
                "postgresql://localhost/postgres?options=-c%20statement_timeout%3D{}",
                value.replace('+', "%2B").replace(' ', "%20")
            ))?;

            let Err(error) = apply_connection_hardening(opts) else {
                return Err(anyhow!("statement_timeout=0 must be rejected"));
            };
            assert!(
                error.to_string().contains("statement_timeout=0"),
                "unexpected error for value {value:?}: {error}"
            );
        }
        Ok(())
    }

    #[test]
    fn test_apply_connection_hardening_rejects_statement_timeout_not_below_scrape_timeout()
    -> Result<()> {
        for value in ["15000", "15s", "1min"] {
            let opts = PgConnectOptions::from_str(&format!(
                "postgresql://localhost/postgres?options=-c%20statement_timeout%3D{}",
                value.replace(' ', "%20")
            ))?;

            let Err(error) = apply_connection_hardening(opts) else {
                return Err(anyhow!(
                    "statement_timeout {value:?} must be rejected when it is not below scrape_timeout"
                ));
            };
            assert!(
                error
                    .to_string()
                    .contains("must be lower than scrape_timeout"),
                "unexpected error for value {value:?}: {error}"
            );
        }
        Ok(())
    }

    #[test]
    fn test_apply_connection_hardening_rejects_unvalidated_statement_timeout() -> Result<()> {
        let opts = PgConnectOptions::from_str(
            "postgresql://localhost/postgres?options=-c%20statement_timeout%3Ddefault",
        )?;

        let Err(error) = apply_connection_hardening(opts) else {
            return Err(anyhow!("statement_timeout=default must be rejected"));
        };
        assert!(
            error
                .to_string()
                .contains("is not a supported positive duration"),
            "unexpected error: {error}"
        );
        Ok(())
    }
}
