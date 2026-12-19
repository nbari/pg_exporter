#![allow(clippy::unwrap_used)]
#![allow(clippy::expect_used)]
#![allow(clippy::panic)]
#![allow(clippy::indexing_slicing)]
use anyhow::Result;
use pg_exporter::collectors::config::CollectorConfig;
use secrecy::SecretString;
use serde_json::Value;

mod common;

fn collector_config(names: &[&str]) -> CollectorConfig {
    let enabled = names
        .iter()
        .map(|name| (*name).to_string())
        .collect::<Vec<_>>();
    CollectorConfig::new(25).with_enabled(&enabled)
}

#[tokio::test]
async fn test_health_endpoint_returns_ok() -> Result<()> {
    let port = common::get_available_port();
    let dsn = common::get_test_dsn_secret();

    let handle = tokio::spawn(async move {
        pg_exporter::exporter::new(port, None, dsn, collector_config(&["default"])).await
    });

    assert!(
        common::wait_for_server(port, 50).await,
        "Server failed to start"
    );

    let client = reqwest::Client::new();
    let response = client
        .get(format!("{}/health", common::get_test_url(port)))
        .send()
        .await?;

    assert_eq!(response.status(), 200);

    let body: Value = response.json().await?;
    assert_eq!(body["name"], env!("CARGO_PKG_NAME"));
    assert_eq!(body["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(body["database"], "ok");
    assert!(body["commit"].is_string());

    handle.abort();

    Ok(())
}

#[tokio::test]
async fn test_health_endpoint_options_request() -> Result<()> {
    let port = common::get_available_port();
    let dsn = common::get_test_dsn_secret();

    let handle = tokio::spawn(async move {
        pg_exporter::exporter::new(port, None, dsn, collector_config(&["default"])).await
    });

    assert!(common::wait_for_server(port, 50).await);

    let client = reqwest::Client::new();
    let response = client
        .request(
            reqwest::Method::OPTIONS,
            format!("{}/health", common::get_test_url(port)),
        )
        .send()
        .await?;

    assert_eq!(response.status(), 200);

    handle.abort();

    Ok(())
}

#[tokio::test]
async fn test_health_endpoint_has_x_app_header() -> Result<()> {
    let port = common::get_available_port();
    let dsn = common::get_test_dsn_secret();

    let handle = tokio::spawn(async move {
        pg_exporter::exporter::new(port, None, dsn, collector_config(&["default"])).await
    });

    assert!(common::wait_for_server(port, 50).await);

    let client = reqwest::Client::new();
    let response = client
        .get(format!("{}/health", common::get_test_url(port)))
        .send()
        .await?;

    let x_app = response
        .headers()
        .get("X-App")
        .expect("X-App header should be present");

    let x_app_str = x_app.to_str()?;
    assert!(x_app_str.contains(env!("CARGO_PKG_NAME")));
    assert!(x_app_str.contains(env!("CARGO_PKG_VERSION")));

    handle.abort();

    Ok(())
}

#[tokio::test]
async fn test_health_endpoint_returns_503_when_db_down() -> Result<()> {
    let port = common::get_available_port();
    let unavailable_db_port = common::get_available_port();
    let dsn = SecretString::from(format!(
        "postgresql://postgres:postgres@127.0.0.1:{unavailable_db_port}/postgres?hostaddr=127.0.0.1"
    ));

    let handle = tokio::spawn(async move {
        pg_exporter::exporter::new(port, None, dsn, collector_config(&["default"])).await
    });

    assert!(
        common::wait_for_server(port, 50).await,
        "Server failed to start while DB is down"
    );

    let client = reqwest::Client::new();
    let started = std::time::Instant::now();
    let response = client
        .get(format!("{}/health", common::get_test_url(port)))
        .send()
        .await?;
    let elapsed = started.elapsed();

    assert_eq!(response.status(), 503);
    // The pool retries a refused connection for `--scrape.connect-timeout-ms` (5 s);
    // `/health` has a shorter deadline of its own, so that a readiness probe hears the
    // 503 instead of timing out (issue #59). The bound is loose for a busy machine and
    // still far from five seconds; the unit tests check the deadline on a paused clock.
    assert!(
        elapsed < std::time::Duration::from_millis(2500),
        "/health took {elapsed:?} to answer 503"
    );

    let body: Value = response.json().await?;
    assert_eq!(body["name"], env!("CARGO_PKG_NAME"));
    assert_eq!(body["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(body["database"], "error");

    handle.abort();
    Ok(())
}

#[tokio::test]
async fn test_livez_endpoint_returns_ok() -> Result<()> {
    let port = common::get_available_port();
    let dsn = common::get_test_dsn_secret();

    let handle = tokio::spawn(async move {
        pg_exporter::exporter::new(port, None, dsn, collector_config(&["default"])).await
    });

    assert!(
        common::wait_for_server(port, 50).await,
        "Server failed to start"
    );

    let client = reqwest::Client::new();
    let url = format!("{}/livez", common::get_test_url(port));
    let response = client.get(&url).send().await?;

    assert_eq!(response.status(), 200);
    let x_app = response
        .headers()
        .get("X-App")
        .expect("X-App header should be present")
        .to_str()?
        .to_string();
    assert!(x_app.contains(env!("CARGO_PKG_NAME")));

    let body: Value = response.json().await?;
    assert_eq!(body["name"], env!("CARGO_PKG_NAME"));
    assert_eq!(body["version"], env!("CARGO_PKG_VERSION"));
    assert!(
        body.get("database").is_none(),
        "/livez must not report database state: {body}"
    );

    for method in [reqwest::Method::HEAD, reqwest::Method::OPTIONS] {
        let response = client.request(method.clone(), &url).send().await?;
        assert_eq!(response.status(), 200, "{method} /livez");
        assert!(response.text().await?.is_empty(), "{method} has no body");
    }

    handle.abort();

    Ok(())
}

/// The reason `/livez` exists: with `PostgreSQL` unreachable, `/health` answers 503 and
/// a liveness probe on it would restart the exporter, which is still able to answer
/// `/metrics` with `pg_up 0`.
#[tokio::test]
async fn test_livez_endpoint_stays_ok_when_db_down() -> Result<()> {
    let port = common::get_available_port();
    let unavailable_db_port = common::get_available_port();
    let dsn = SecretString::from(format!(
        "postgresql://postgres:postgres@127.0.0.1:{unavailable_db_port}/postgres?hostaddr=127.0.0.1"
    ));

    let handle = tokio::spawn(async move {
        pg_exporter::exporter::new(port, None, dsn, collector_config(&["default"])).await
    });

    assert!(
        common::wait_for_server(port, 50).await,
        "Server failed to start while DB is down"
    );

    let client = reqwest::Client::new();
    let base = common::get_test_url(port);

    let live = client.get(format!("{base}/livez")).send().await?;
    assert_eq!(live.status(), 200, "liveness must not depend on PostgreSQL");

    let health = client.get(format!("{base}/health")).send().await?;
    assert_eq!(health.status(), 503, "readiness reflects the database");

    let metrics = client.get(format!("{base}/metrics")).send().await?;
    assert_eq!(metrics.status(), 200);
    let body = metrics.text().await?;
    assert!(
        body.lines().any(|line| line == "pg_up 0"),
        "the running exporter keeps reporting the outage: {body}"
    );

    handle.abort();
    Ok(())
}
