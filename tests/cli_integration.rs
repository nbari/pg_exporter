#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]
#![allow(clippy::panic)]
#![allow(clippy::indexing_slicing)]
//! Integration tests for the `pg_exporter` binary
//!
//! These tests execute the binary as a subprocess and verify:
//! - CLI argument parsing (--help, --version, flags)
//! - Server startup and shutdown behavior
//! - HTTP endpoints (/metrics, /health)
//! - Environment variable handling
//! - Error handling and validation
//!
//! Cargo supplies the binary built with this test's feature set, avoiding nested
//! builds that could silently replace a telemetry-enabled binary with a default one.

use anyhow::Result;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

mod common;

// ============================================================================
// Binary Path Setup
// ============================================================================

/// Cargo builds the matching binary for this integration test's feature set.
fn get_binary_path() -> &'static Path {
    Path::new(env!("CARGO_BIN_EXE_pg_exporter"))
}

// ============================================================================
// Helper Functions
// ============================================================================

/// The binary, ready to be given arguments.
///
/// `PG_EXPORTER_DSN_FILE` wins over `--dsn` and over `PG_EXPORTER_DSN`, so one left in
/// the environment of whoever runs the suite would choose the server every test here
/// connects to. A test that wants a DSN file sets the variable itself.
fn binary() -> Command {
    let mut command = Command::new(get_binary_path());
    command.env_remove("PG_EXPORTER_DSN_FILE");
    command
}

/// Run the binary with given arguments and return output.
fn run_binary_with_args(args: &[&str]) -> std::io::Result<std::process::Output> {
    binary().args(args).output()
}

/// Start the binary in background with given port and DSN.
fn start_binary(port: u16, dsn: &str) -> std::io::Result<Child> {
    binary()
        .args(["--port", &port.to_string(), "--dsn", dsn])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
}

/// Start the binary using environment variables for configuration.
fn start_binary_with_env(port: u16, dsn: &str) -> std::io::Result<Child> {
    binary()
        .env("PG_EXPORTER_PORT", port.to_string())
        .env("PG_EXPORTER_DSN", dsn)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
}

/// Kill child process and wait for it to exit.
fn cleanup_child(child: &mut Child) {
    let _ = child.kill();
    let _ = child.wait();
}

/// RAII guard for automatic cleanup of child process.
/// When dropped, ensures the process is terminated.
struct ChildGuard(Child);

impl ChildGuard {
    fn new(child: Child) -> Self {
        Self(child)
    }

    fn as_mut(&mut self) -> &mut Child {
        &mut self.0
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        cleanup_child(&mut self.0);
    }
}

/// Start binary and return a RAII guard that ensures cleanup on drop.
async fn start_and_wait(port: u16, dsn: &str) -> Result<ChildGuard> {
    let child = start_binary(port, dsn)?;
    let guard = ChildGuard::new(child);

    if !common::wait_for_server(port, 100).await {
        anyhow::bail!("Server failed to start on port {port}");
    }

    Ok(guard)
}

/// Make HTTP request to given endpoint and return response body.
async fn http_get(port: u16, endpoint: &str) -> Result<String> {
    let client = common::http_client();
    let response = client
        .get(format!("http://localhost:{port}{endpoint}"))
        .timeout(Duration::from_secs(10))
        .send()
        .await?;

    if !response.status().is_success() {
        anyhow::bail!("HTTP request failed with status: {}", response.status());
    }

    Ok(response.text().await?)
}

// ============================================================================
// Tests
// ============================================================================

/// Test that the binary can be executed and shows help
#[test]
fn test_binary_help_flag() {
    let output = run_binary_with_args(&["--help"]).expect("Failed to execute binary");

    assert!(output.status.success(), "Binary should exit successfully");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("PostgreSQL metric exporter"),
        "Help output should contain description"
    );
    assert!(stdout.contains("--port"), "Help should show port option");
    assert!(stdout.contains("--dsn"), "Help should show dsn option");
}

/// Help must name `PG_EXPORTER_DSN` without printing its value: a DSN can embed a
/// password, and help output ends up in terminals, CI logs, and bug reports.
#[test]
fn test_help_does_not_print_the_dsn_from_the_environment() {
    const SECRET: &str = "s3cr3t-help-probe";
    let dsn = format!("postgresql://monitor:{SECRET}@db.invalid:5432/postgres");

    for flag in ["--help", "-h"] {
        let output = binary()
            .arg(flag)
            .env("PG_EXPORTER_DSN", &dsn)
            .output()
            .expect("Failed to execute binary");

        assert!(output.status.success(), "{flag} should exit successfully");
        let printed = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            !printed.contains(SECRET),
            "{flag} printed the password from PG_EXPORTER_DSN"
        );
        assert!(
            !printed.contains("db.invalid"),
            "{flag} printed the DSN from PG_EXPORTER_DSN"
        );
        assert!(
            printed.contains("PG_EXPORTER_DSN"),
            "{flag} should still name the environment variable"
        );
    }
}

/// Test that the binary shows version information
#[test]
fn test_binary_version_flag() {
    let output = run_binary_with_args(&["--version"]).expect("Failed to execute binary");

    assert!(output.status.success(), "Binary should exit successfully");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("pg_exporter"),
        "Version output should contain binary name"
    );
}

/// Test that the binary validates port range
#[test]
fn test_binary_invalid_port() {
    let output = run_binary_with_args(&["--port", "70000"]).expect("Failed to execute binary");

    assert!(
        !output.status.success(),
        "Binary should fail with invalid port"
    );
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("70000") || stderr.contains("port") || stderr.contains("range"),
        "Error should mention port validation"
    );
}

#[test]
fn test_binary_rejects_environment_database_concurrency_above_limit() {
    let output = binary()
        .env("PG_EXPORTER_MAX_DB_CONCURRENCY", "17")
        .args(["--dsn", "not-a-valid-dsn"])
        .output()
        .expect("Failed to execute binary");

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("database concurrency must be between 1 and 16"),
        "unexpected error: {stderr}"
    );
}

/// Test that the binary can start and stop gracefully
#[tokio::test]
async fn test_binary_starts_and_stops() -> Result<()> {
    let port = common::get_available_port();
    let dsn = common::get_test_dsn();

    // Start the binary and wait for it to be ready
    let mut guard = start_and_wait(port, &dsn).await?;

    // Kill the process
    cleanup_child(guard.as_mut());

    // Give it time to clean up
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Verify server stopped
    let result = tokio::net::TcpStream::connect(format!("localhost:{port}")).await;
    assert!(result.is_err(), "Server should be stopped");

    Ok(())
}

/// Test that the binary handles shutdown gracefully via kill
#[tokio::test]
#[cfg(unix)]
async fn test_binary_handles_graceful_shutdown() -> Result<()> {
    let port = common::get_available_port();
    let dsn = common::get_test_dsn();

    // Start the binary
    let mut guard = start_and_wait(port, &dsn).await?;

    // Kill the process gracefully
    let child = guard.as_mut();
    child.kill().expect("Failed to kill process");
    let status = child.wait().expect("Failed to wait for process");

    // Process should have been killed
    assert!(!status.success(), "Process was killed");

    // Verify server stopped
    tokio::time::sleep(Duration::from_millis(200)).await;
    let result = tokio::net::TcpStream::connect(format!("localhost:{port}")).await;
    assert!(result.is_err(), "Server should be stopped");

    Ok(())
}

/// Test that the binary respects environment variables
#[tokio::test]
async fn test_binary_uses_environment_variables() -> Result<()> {
    let port = common::get_available_port();
    let dsn = common::get_test_dsn();

    // Start with environment variables
    let child = start_binary_with_env(port, &dsn)?;
    let _guard = ChildGuard::new(child); // Auto-cleanup on drop

    // Wait for server to start
    if !common::wait_for_server(port, 100).await {
        anyhow::bail!("Server should start using env vars");
    }

    Ok(())
}

/// Test that the binary can disable collectors
#[test]
fn test_binary_disable_collector() {
    let output = run_binary_with_args(&["--help"]).expect("Failed to execute binary");

    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("--no-collector"),
        "Help should show collector disable options"
    );
}

/// Test that binary rejects invalid DSN format
#[test]
fn test_binary_validates_dsn_format() {
    let output = binary()
        .args(["--dsn", "not-a-valid-dsn", "--port", "9999"])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("Failed to start binary")
        .wait_with_output()
        .expect("Failed to wait for output");

    // The binary should either fail immediately or fail when trying to connect
    // This is mostly a smoke test to ensure bad DSN doesn't cause panic
    assert!(
        !output.status.success() || !output.stderr.is_empty(),
        "Binary should handle invalid DSN gracefully"
    );
}

/// Test that the binary exposes metrics endpoint
#[tokio::test]
async fn test_binary_exposes_metrics_endpoint() -> Result<()> {
    let port = common::get_available_port();
    let dsn = common::get_test_dsn();

    // Start the binary and ensure it's cleaned up automatically
    let _guard = start_and_wait(port, &dsn).await?;

    // Make HTTP request to metrics endpoint
    let body = http_get(port, "/metrics").await?;

    assert!(body.contains("pg_up"), "Metrics should include pg_up");
    assert!(
        body.contains("pg_exporter_build_info"),
        "Metrics should include build info"
    );

    Ok(())
}

/// Test that the binary exposes health endpoint
#[tokio::test]
async fn test_binary_exposes_health_endpoint() -> Result<()> {
    let port = common::get_available_port();
    let dsn = common::get_test_dsn();

    // Start the binary and ensure it's cleaned up automatically
    let _guard = start_and_wait(port, &dsn).await?;

    // Make HTTP request to health endpoint
    let _body = http_get(port, "/health").await?;

    Ok(())
}

/// `--health.timeout-ms` is the deadline of `/health`: with a server that accepts the
/// connection and never answers, the 503 comes after the configured time. The value is
/// above the default (750 ms) and below the pool's five seconds, so an ignored flag
/// answers too early and a missing deadline too late.
#[tokio::test]
async fn test_binary_health_timeout_flag_bounds_the_answer() -> Result<()> {
    const DEADLINE: Duration = Duration::from_millis(1500);

    // Never accepted: the kernel completes the handshake and nothing is ever read.
    let silent = std::net::TcpListener::bind("127.0.0.1:0")?;
    let dsn = format!(
        "postgresql://postgres:postgres@127.0.0.1:{}/postgres?hostaddr=127.0.0.1",
        silent.local_addr()?.port()
    );
    let port = common::get_available_port();

    let child = binary()
        .args(["--port", &port.to_string(), "--dsn", &dsn])
        .args(["--health.timeout-ms", &DEADLINE.as_millis().to_string()])
        // The environment of whoever runs the suite must not choose the server
        // (`binary()` already drops a DSN file) or the two timeouts this test is about.
        .env_remove("PG_EXPORTER_DSN")
        .env_remove("PG_EXPORTER_HEALTH_TIMEOUT_MS")
        .env_remove("PG_EXPORTER_CONNECT_TIMEOUT_MS")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    let _guard = ChildGuard::new(child);
    if !common::wait_for_server(port, 100).await {
        anyhow::bail!("Server failed to start on port {port}");
    }

    let client = common::http_client();
    let started = std::time::Instant::now();
    let response = client
        .get(format!("http://localhost:{port}/health"))
        .timeout(Duration::from_secs(10))
        .send()
        .await?;
    let elapsed = started.elapsed();

    assert_eq!(response.status(), 503);
    assert!(
        elapsed >= DEADLINE,
        "/health answered after {elapsed:?}, before its deadline of {DEADLINE:?}"
    );
    assert!(
        elapsed < Duration::from_millis(4000),
        "/health took {elapsed:?} with a deadline of {DEADLINE:?}"
    );

    Ok(())
}

#[tokio::test]
async fn test_binary_uses_dsn_file() -> Result<()> {
    use std::io::Write;

    let port = common::get_available_port();
    let dsn = common::get_test_dsn();

    // Create temporary file with DSN
    let mut temp_file = tempfile::NamedTempFile::new()?;
    writeln!(temp_file, "{dsn}")?;
    temp_file.flush()?;

    // Start binary with PG_EXPORTER_DSN_FILE
    let child = binary()
        .env("PG_EXPORTER_DSN_FILE", temp_file.path())
        .args(["--port", &port.to_string()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;

    let _guard = ChildGuard(child);

    // Wait for server to start with retries
    let mut attempts = 0;
    let max_attempts = 20; // 2 seconds total
    loop {
        tokio::time::sleep(Duration::from_millis(100)).await;
        match http_get(port, "/health").await {
            Ok(body) => {
                assert!(!body.is_empty(), "Health endpoint should return content");
                break;
            }
            Err(_) if attempts < max_attempts => {
                attempts += 1;
            }
            Err(e) => return Err(e),
        }
    }

    Ok(())
}
