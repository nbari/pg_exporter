#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]
#![allow(clippy::panic)]
#![allow(clippy::indexing_slicing)]
#![allow(dead_code)]

use anyhow::{Context, Result};
use secrecy::SecretString;
use sqlx::PgPool;
use std::{
    env,
    sync::atomic::{AtomicU64, Ordering},
};
use url::Url;

static TEST_DB_COUNTER: AtomicU64 = AtomicU64::new(1);

/// An HTTP client for requests to the exporter under test.
///
/// It ignores `HTTP_PROXY` and the like. reqwest sends a request for `localhost` through
/// a configured proxy as well, and the tests must not leave the machine.
pub fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("an HTTP client without a proxy")
}

/// Convert metric values (stored as f64) back to i64 safely for assertions.
///
/// Metrics in the codebase are always integer counters or gauges, but Prometheus
/// stores them internally as `f64`. To avoid lossy `as i64` casts in tests, we
/// round and parse through a string representation. Panic if the value is not a
/// whole number or does not fit in `i64` (which would indicate a bug in the test).
#[must_use]
pub fn metric_value_to_i64(value: f64) -> i64 {
    assert!(
        value.is_finite(),
        "metric values must be finite, got {value}"
    );
    let rounded = value.round();
    let as_string = format!("{rounded:.0}");
    as_string
        .parse::<i64>()
        .unwrap_or_else(|_| panic!("metric value {value} does not fit in i64"))
}

#[path = "../support/test_dsn.rs"]
pub mod test_dsn;

/// Get the test database DSN from the environment.
///
/// Refuses, by panicking, a DSN that would connect to another machine; see
/// [`test_dsn::test_dsn`] for what counts and how a devcontainer opts out.
pub fn get_test_dsn() -> String {
    test_dsn::test_dsn()
}

/// Create a test database pool
pub async fn create_test_pool() -> Result<PgPool> {
    let dsn = get_test_dsn();
    pg_exporter::collectors::util::set_base_connect_options_from_dsn(&SecretString::new(
        dsn.clone().into(),
    ))?;
    let pool = PgPool::connect(&dsn).await?;
    Ok(pool)
}

fn quoted_identifier(identifier: &str) -> String {
    format!("\"{identifier}\"")
}

fn sanitize_database_prefix(prefix: &str) -> String {
    let sanitized: String = prefix
        .chars()
        .map(|ch| {
            if ch.is_ascii_lowercase() || ch.is_ascii_digit() {
                ch
            } else if ch.is_ascii_uppercase() {
                ch.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect();

    let trimmed = sanitized.trim_matches('_');
    let collapsed = trimmed
        .split('_')
        .filter(|segment| !segment.is_empty())
        .collect::<Vec<_>>()
        .join("_");

    if collapsed.is_empty() {
        "db".to_string()
    } else {
        collapsed.chars().take(16).collect()
    }
}

fn next_test_database_name(prefix: &str) -> String {
    let counter = TEST_DB_COUNTER.fetch_add(1, Ordering::Relaxed);
    let prefix = sanitize_database_prefix(prefix);
    format!("test_{prefix}_{}_{}", std::process::id(), counter)
}

/// Removes the query parameters named in `keys` from `url`.
///
/// `SQLx` reads `dbname`, `user` and `password` from the query string **after** the URL's
/// path and user info, so a parameter left in place overrides whatever those were set
/// to. A base DSN such as `postgresql://localhost/postgres?dbname=app` would otherwise
/// keep every "isolated" connection in `app`.
fn remove_query_keys(url: &mut Url, keys: &[&str]) {
    let kept: Vec<(String, String)> = url
        .query_pairs()
        .filter(|(key, _)| !keys.contains(&key.as_ref()))
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect();
    if kept.is_empty() {
        url.set_query(None);
    } else {
        url.query_pairs_mut().clear().extend_pairs(kept);
    }
}

/// `base_dsn` pointed at `database_name` instead of its own database.
pub fn dsn_for_database(base_dsn: &str, database_name: &str) -> Result<String> {
    let mut url = Url::parse(base_dsn).context("Failed to parse test DSN")?;
    url.set_path(&format!("/{database_name}"));
    remove_query_keys(&mut url, &["dbname"]);
    Ok(url.to_string())
}

/// `base_dsn` pointed at `database_name` and logging in as `user`.
pub fn dsn_for_database_role(
    base_dsn: &str,
    database_name: &str,
    user: &str,
    password: &str,
) -> Result<String> {
    let mut url = Url::parse(base_dsn).context("Failed to parse test DSN")?;
    url.set_path(&format!("/{database_name}"));
    url.set_username(user)
        .map_err(|()| anyhow::anyhow!("cannot set username on test DSN"))?;
    url.set_password(Some(password))
        .map_err(|()| anyhow::anyhow!("cannot set password on test DSN"))?;
    remove_query_keys(&mut url, &["dbname", "user", "password"]);
    Ok(url.to_string())
}

async fn extension_available(pool: &PgPool, extension_name: &str) -> Result<bool> {
    sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT 1 FROM pg_available_extensions WHERE name = $1)",
    )
    .bind(extension_name)
    .fetch_one(pool)
    .await
    .context("Failed to query available PostgreSQL extensions")
}

fn pg_stat_statements_requires_preload(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause
            .to_string()
            .contains(r#"pg_stat_statements must be loaded via "shared_preload_libraries""#)
    })
}

async fn drop_test_database(admin_dsn: &str, database_name: &str) -> Result<()> {
    let admin_pool = PgPool::connect(admin_dsn)
        .await
        .context("Failed to connect to administrative test database")?;

    sqlx::query(
        "SELECT pg_terminate_backend(pid)
         FROM pg_stat_activity
         WHERE datname = $1
           AND pid <> pg_backend_pid()",
    )
    .bind(database_name)
    .execute(&admin_pool)
    .await
    .with_context(|| format!("Failed to terminate connections to database {database_name}"))?;

    sqlx::query(sqlx::AssertSqlSafe(&*format!(
        "DROP DATABASE IF EXISTS {} WITH (FORCE)",
        quoted_identifier(database_name)
    )))
    .execute(&admin_pool)
    .await
    .with_context(|| format!("Failed to drop database {database_name}"))?;

    admin_pool.close().await;
    Ok(())
}

async fn cleanup_isolated_database(
    admin_dsn: &str,
    database_name: &str,
    pool: PgPool,
) -> Result<()> {
    pool.close().await;
    drop_test_database(admin_dsn, database_name).await
}

pub struct IsolatedTestDatabase {
    admin_dsn: String,
    database_name: String,
    pool: Option<PgPool>,
}

impl IsolatedTestDatabase {
    pub async fn new(prefix: &str) -> Result<Self> {
        let admin_dsn = get_test_dsn();
        let admin_pool = PgPool::connect(&admin_dsn)
            .await
            .context("Failed to connect to administrative test database")?;
        let database_name = next_test_database_name(prefix);

        sqlx::query(sqlx::AssertSqlSafe(&*format!(
            "CREATE DATABASE {} TEMPLATE template0",
            quoted_identifier(&database_name)
        )))
        .execute(&admin_pool)
        .await
        .with_context(|| format!("Failed to create database {database_name}"))?;

        admin_pool.close().await;

        let database_dsn = dsn_for_database(&admin_dsn, &database_name)?;
        let pool = PgPool::connect(&database_dsn)
            .await
            .with_context(|| format!("Failed to connect to isolated database {database_name}"))?;

        // Everything a test does next (dropping extensions, revoking grants, vacuuming)
        // assumes it is inside the database created above. Verify it instead of trusting
        // the DSN; from here on `Drop` removes the database again.
        let test_db = Self {
            admin_dsn,
            database_name,
            pool: Some(pool),
        };
        let connected_to: String = sqlx::query_scalar("SELECT current_database()::text")
            .fetch_one(test_db.pool())
            .await
            .context("Failed to read the isolated connection's database")?;
        anyhow::ensure!(
            connected_to == test_db.database_name,
            "the isolated pool is connected to {connected_to}, not to {}",
            test_db.database_name
        );

        Ok(test_db)
    }

    /// DSN for this isolated database as another role.
    ///
    /// Lets a test drive a collector as an unprivileged role while keeping the privileged
    /// pool for setup. Grants on `pg_catalog` views are per-database, so revoking one here
    /// cannot affect a sibling test running against a different database.
    ///
    /// # Errors
    ///
    /// Returns an error if the administrative DSN cannot be parsed.
    pub fn dsn_for_role(&self, user: &str, password: &str) -> Result<String> {
        dsn_for_database_role(&self.admin_dsn, &self.database_name, user, password)
    }

    pub async fn with_pg_stat_statements(prefix: &str) -> Result<Option<Self>> {
        let test_db = Self::new(prefix).await?;

        if !extension_available(test_db.pool(), "pg_stat_statements").await? {
            test_db.cleanup().await?;
            return Ok(None);
        }

        sqlx::query("CREATE EXTENSION IF NOT EXISTS pg_stat_statements")
            .execute(test_db.pool())
            .await
            .context("Failed to create pg_stat_statements extension in test database")?;

        if let Err(error) = reset_pg_stat_statements_current_database(test_db.pool()).await {
            if pg_stat_statements_requires_preload(&error) {
                test_db.cleanup().await?;
                return Ok(None);
            }

            return Err(error);
        }

        Ok(Some(test_db))
    }

    #[must_use]
    pub fn pool(&self) -> &PgPool {
        self.pool
            .as_ref()
            .expect("isolated test database pool should exist until cleanup")
    }

    #[must_use]
    pub fn database_name(&self) -> &str {
        &self.database_name
    }

    pub async fn cleanup(mut self) -> Result<()> {
        if let Some(pool) = self.pool.take() {
            cleanup_isolated_database(&self.admin_dsn, &self.database_name, pool).await?;
        }

        Ok(())
    }
}

impl Drop for IsolatedTestDatabase {
    fn drop(&mut self) {
        let Some(pool) = self.pool.take() else {
            return;
        };

        let admin_dsn = self.admin_dsn.clone();
        let database_name = self.database_name.clone();

        let _ = std::thread::Builder::new()
            .name("isolated-test-db-cleanup".to_string())
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build();

                match runtime {
                    Ok(runtime) => {
                        if let Err(error) = runtime.block_on(cleanup_isolated_database(
                            &admin_dsn,
                            &database_name,
                            pool,
                        )) {
                            eprintln!(
                                "Failed to clean up isolated test database {database_name}: {error}"
                            );
                        }
                    }
                    Err(error) => {
                        eprintln!(
                            "Failed to build cleanup runtime for isolated test database {database_name}: {error}"
                        );
                    }
                }
            });
    }
}

pub async fn create_pg_statements_test_database(
    prefix: &str,
) -> Result<Option<IsolatedTestDatabase>> {
    IsolatedTestDatabase::with_pg_stat_statements(prefix).await
}

pub async fn reset_pg_stat_statements_current_database(pool: &PgPool) -> Result<()> {
    let server_version_num =
        sqlx::query_scalar::<_, i32>("SELECT current_setting('server_version_num')::int")
            .fetch_one(pool)
            .await
            .context("Failed to determine PostgreSQL server version")?;

    if server_version_num >= 170_000 {
        sqlx::query(
            "SELECT pg_stat_statements_reset(
                0::oid,
                (SELECT oid FROM pg_database WHERE datname = current_database()),
                0::bigint,
                false
            )",
        )
        .execute(pool)
        .await
        .context("Failed to reset pg_stat_statements for current database")?;
    } else {
        sqlx::query(
            "SELECT pg_stat_statements_reset(
                0::oid,
                (SELECT oid FROM pg_database WHERE datname = current_database()),
                0::bigint
            )",
        )
        .execute(pool)
        .await
        .context("Failed to reset pg_stat_statements for current database")?;
    }

    Ok(())
}

/// Drops `pg_stat_statements` entries that belong to databases which no longer exist.
///
/// The view is cluster-wide and entries outlive their database, so every integration
/// test that seeds statements into a throwaway database leaves its query texts behind
/// forever. That inflates the query-text file for *all* later tests — enough to change
/// whether a `showtext = true` read spills — and is invisible in any single database.
/// Only orphaned dbids are reset, so concurrently running tests are unaffected.
pub async fn prune_orphaned_pg_stat_statements(pool: &PgPool) -> Result<u64> {
    let orphans = sqlx::query_scalar::<_, i64>(
        "SELECT DISTINCT s.dbid::bigint
         FROM pg_stat_statements s
         LEFT JOIN pg_database d ON d.oid = s.dbid
         WHERE d.oid IS NULL",
    )
    .fetch_all(pool)
    .await
    .context("Failed to list orphaned pg_stat_statements databases")?;

    let mut pruned = 0;
    for dbid in orphans {
        let reset = sqlx::query("SELECT pg_stat_statements_reset(0::oid, $1::oid, 0::bigint)")
            .bind(i32::try_from(dbid).unwrap_or_default())
            .execute(pool)
            .await;

        if reset.is_ok() {
            pruned += 1;
        }
    }

    Ok(pruned)
}

/// Total size of the query texts `pg_stat_statements` currently keeps, in bytes.
///
/// A `showtext = true` read materializes all of them at once, so this is what decides
/// whether such a read fits in `work_mem`.
pub async fn pg_stat_statements_text_bytes(pool: &PgPool) -> Result<i64> {
    let bytes = sqlx::query_scalar::<_, i64>(
        "SELECT COALESCE(SUM(length(query)), 0)::bigint FROM pg_stat_statements",
    )
    .fetch_one(pool)
    .await
    .context("Failed to measure pg_stat_statements query text size")?;

    Ok(bytes)
}

/// Get test DSN as `SecretString`
pub fn get_test_dsn_secret() -> SecretString {
    SecretString::from(get_test_dsn())
}

/// Find an available port for testing (returns port > 1024)
pub fn get_available_port() -> u16 {
    use std::net::TcpListener;

    // Bind to port 0 lets the OS assign an available ephemeral port
    let listener = TcpListener::bind("127.0.0.1:0").expect("Failed to bind to random port");
    let port = listener
        .local_addr()
        .expect("Failed to get local addr")
        .port();

    // Ephemeral ports are typically > 1024, usually 32768-60999 on Linux
    assert!(port > 1024, "Assigned port {port} should be > 1024");

    port
}

/// Wait for server to be ready on the given port
///
/// # Arguments
/// * `port` - The port number to connect to (should be > 1024)
/// * `max_attempts` - Maximum number of connection attempts (e.g., 50 = 5 seconds at 100ms intervals)
pub async fn wait_for_server(port: u16, max_attempts: u32) -> bool {
    use tokio::time::{Duration, sleep};

    for attempt in 1..=max_attempts {
        // Use localhost which will try both IPv4 and IPv6
        if tokio::net::TcpStream::connect(format!("localhost:{port}"))
            .await
            .is_ok()
        {
            return true;
        }

        if attempt % 10 == 0 {
            eprintln!("Still waiting for server on port {port} (attempt {attempt}/{max_attempts})");
        }

        sleep(Duration::from_millis(100)).await;
    }

    eprintln!("Failed to connect to server on port {port} after {max_attempts} attempts");
    false
}

/// Get base URL for test server
pub fn get_test_url(port: u16) -> String {
    format!("http://localhost:{port}")
}

// ---------------------------------------------------------------------------
// Container-runtime discovery for testcontainers-based integration tests.
//
// Shared by every test that spins up its own PostgreSQL container (replication
// topology, connection hardening, ...). testcontainers/bollard connect to the
// runtime named by `DOCKER_HOST`; these helpers locate a Docker or Podman socket
// so the tests can run on Linux, rootless Podman, and macOS/Windows `podman
// machine` hosts alike.
// ---------------------------------------------------------------------------

fn socket_exists(host: &str) -> bool {
    host.strip_prefix("unix://")
        .is_none_or(|path| std::path::Path::new(path).exists())
}

fn testcontainers_runtime_candidates() -> Vec<String> {
    let mut candidates = vec!["unix:///var/run/docker.sock".to_string()];
    if let Ok(runtime_dir) = env::var("XDG_RUNTIME_DIR")
        && !runtime_dir.is_empty()
    {
        candidates.push(format!("unix://{runtime_dir}/.docker/run/docker.sock"));
    }
    if let Ok(home) = env::var("HOME")
        && !home.is_empty()
    {
        candidates.push(format!("unix://{home}/.docker/run/docker.sock"));
        candidates.push(format!("unix://{home}/.docker/desktop/docker.sock"));
    }
    candidates
}

/// Ask `podman machine` for its host-side API socket, as a `unix://` URI.
///
/// On macOS/Windows the podman daemon runs inside a VM and exposes a forwarded unix
/// socket on the host whose path is not one of the well-known Linux locations. This is the
/// only reliable way to find it, so testcontainers can be pointed at it via `DOCKER_HOST`.
fn detect_podman_machine_socket() -> Option<String> {
    let output = std::process::Command::new("podman")
        .args([
            "machine",
            "inspect",
            "--format",
            "{{.ConnectionInfo.PodmanSocket.Path}}",
        ])
        .output()
        .ok()?;

    if !output.status.success() {
        return None;
    }

    let path = String::from_utf8(output.stdout).ok()?.trim().to_string();
    if path.is_empty() {
        return None;
    }

    let uri = format!("unix://{path}");
    socket_exists(&uri).then_some(uri)
}

fn detect_podman_socket() -> Option<String> {
    let mut candidates = vec![
        "unix:///run/podman/podman.sock".to_string(),
        "unix:///var/run/podman/podman.sock".to_string(),
    ];
    if let Ok(runtime_dir) = env::var("XDG_RUNTIME_DIR")
        && !runtime_dir.is_empty()
    {
        candidates.push(format!("unix://{runtime_dir}/podman/podman.sock"));
    }
    if let Ok(uid) = env::var("UID")
        && !uid.is_empty()
    {
        candidates.push(format!("unix:///run/user/{uid}/podman/podman.sock"));
    }
    // macOS (and other `podman machine` hosts): the API socket lives under a
    // machine-specific path (e.g. /var/folders/.../podman-machine-default-api.sock)
    // that is only discoverable by asking podman itself.
    if let Some(machine_socket) = detect_podman_machine_socket() {
        candidates.push(machine_socket);
    }

    candidates
        .into_iter()
        .find(|candidate| socket_exists(candidate))
}

fn find_container_runtime() -> Option<String> {
    if let Ok(existing) = env::var("DOCKER_HOST")
        && !existing.is_empty()
        && socket_exists(&existing)
    {
        return Some(existing);
    }

    testcontainers_runtime_candidates()
        .into_iter()
        .find(|candidate| socket_exists(candidate))
        .or_else(detect_podman_socket)
}

/// Whether a container runtime socket is available for testcontainers-based tests.
#[must_use]
pub fn container_runtime_available() -> bool {
    find_container_runtime().is_some()
}

/// Whether a container runtime is required (CI or explicit opt-in) rather than optional.
#[must_use]
pub fn should_require_container_runtime() -> bool {
    let in_ci = env::var("CI").is_ok_and(|value| value.eq_ignore_ascii_case("true"));
    let force = env::var("PG_EXPORTER_REQUIRE_TESTCONTAINERS")
        .is_ok_and(|value| matches!(value.as_str(), "1" | "true" | "TRUE"));

    in_ci || force
}

/// Ensure a container runtime is available before running a testcontainers-based test.
///
/// Returns `Ok(true)` when a runtime socket is found, `Ok(false)` when none is found and
/// the test should skip (local dev without a runtime), and an error when a runtime is
/// required (CI, or `PG_EXPORTER_REQUIRE_TESTCONTAINERS=1`) but missing.
///
/// # Errors
///
/// Returns an error when a container runtime is required but none is available.
pub fn ensure_container_runtime_for_test(test_name: &str) -> Result<bool> {
    if find_container_runtime().is_some() {
        return Ok(true);
    }

    let mut message = format!(
        "No container runtime socket found (checked Podman + Docker), cannot run {test_name}"
    );

    if let Some(podman_socket) = detect_podman_socket() {
        message.push_str(". Podman socket detected at ");
        message.push_str(&podman_socket);
        message.push_str("; set DOCKER_HOST to this value so testcontainers can use it");
    }

    if should_require_container_runtime() {
        anyhow::bail!("{message}");
    }

    eprintln!("{message}; skipping");
    Ok(false)
}
