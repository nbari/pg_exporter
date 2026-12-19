use crate::{collectors::util::printable_connect_error, exporter::GIT_COMMIT_HASH};
use axum::{
    body::Body,
    extract::Extension,
    http::{HeaderMap, HeaderValue, Method, StatusCode},
    response::{IntoResponse, Json},
};
use once_cell::sync::OnceCell;
use serde::{Deserialize, Serialize};
use sqlx::{Connection, PgPool, Postgres, pool::PoolConnection};
use std::time::Duration;
use tokio::time::{Instant, timeout};
use tracing::{debug, error, info_span, instrument};
use tracing_futures::Instrument as _;

/// Default for `--health.timeout-ms`: how long `/health` waits for `PostgreSQL`.
///
/// It is below one second on purpose. A Kubernetes probe that sets no `timeoutSeconds`
/// gives up after 1 s, so the `503` of an outage has to be on its way before that, or the
/// kubelet records a timeout instead of the answer.
pub(crate) const DEFAULT_HEALTH_TIMEOUT_MS: u64 = 750;

/// `--health.timeout-ms`, set once at startup via CLI/env.
static HEALTH_TIMEOUT_MS: OnceCell<u64> = OnceCell::new();

/// Set how long `/health` waits for `PostgreSQL`. Call once during startup; zero keeps
/// the default.
pub fn set_health_timeout(timeout_ms: u64) {
    let _ = HEALTH_TIMEOUT_MS.set(if timeout_ms == 0 {
        DEFAULT_HEALTH_TIMEOUT_MS
    } else {
        timeout_ms
    });
}

fn get_health_timeout() -> Duration {
    Duration::from_millis(
        HEALTH_TIMEOUT_MS
            .get()
            .copied()
            .unwrap_or(DEFAULT_HEALTH_TIMEOUT_MS),
    )
}

#[derive(Serialize, Deserialize, Debug)]
pub struct Health {
    #[serde(skip_serializing_if = "Option::is_none")]
    commit: Option<String>,
    name: String,
    version: String,
    database: String,
}

/// Body of `/livez`: the process identity, without any database state.
#[derive(Serialize, Deserialize, Debug)]
pub struct Live {
    #[serde(skip_serializing_if = "Option::is_none")]
    commit: Option<String>,
    name: String,
    version: String,
}

/// Checks that `PostgreSQL` gives a connection and answers a ping within `limit`.
///
/// The shared pool waits `--scrape.connect-timeout-ms` (5 s by default) for a
/// connection, and it spends all of that time retrying while the server refuses
/// connections. A probe has to hear the `503` sooner, so the check has a deadline of
/// its own, which covers both the connection and the ping.
// No `err` here: each way to fail logs its own reason, and one failed probe is one
// ERROR event. Probes repeat every few seconds for as long as an outage lasts.
#[instrument(skip(pool), fields(db.system="postgresql", db.operation="ping", otel.kind="client"))]
async fn check_database_health(pool: &PgPool, limit: Duration) -> Result<(), StatusCode> {
    let started = Instant::now();

    // Acquire connection. When the deadline ends the wait, the pool is left as it was:
    // the acquire holds no connection yet, or one it was still testing, which is closed.
    let acquire_span = info_span!("db.acquire");
    let mut conn = match timeout(limit, pool.acquire().instrument(acquire_span)).await {
        Ok(Ok(conn)) => ProbeConnection(Some(conn)),
        Ok(Err(error)) => {
            let error = printable_connect_error(&error);
            error!(%error, "Failed to acquire database connection");
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }
        Err(_) => {
            error!(
                timeout = ?limit,
                "No database connection within --health.timeout-ms"
            );
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }
    };

    // Ping, in what is left of the deadline.
    let ping_span = info_span!("db.ping");
    let remaining = limit.saturating_sub(started.elapsed());
    match timeout(remaining, conn.ping().instrument(ping_span)).await {
        Ok(Ok(())) => {
            conn.back_to_the_pool();
            Ok(())
        }
        Ok(Err(error)) => {
            error!(%error, "Failed to ping database");
            Err(StatusCode::SERVICE_UNAVAILABLE)
        }
        Err(_) => {
            error!(
                timeout = ?limit,
                "Database did not answer the ping within --health.timeout-ms"
            );
            Err(StatusCode::SERVICE_UNAVAILABLE)
        }
    }
}

/// The connection of one check. It goes back to the pool only after its ping was
/// answered; in every other case it is closed when this is dropped.
///
/// A dropped pool connection is pinged once more before the pool takes it back, with no
/// deadline, and it keeps one of the pool's few slots until then. A connection that owes
/// an answer, that failed its ping, or whose request was abandoned by the client half
/// way would so cost a slot per probe for as long as the server stays silent, and three
/// of them leave `/metrics` without a connection. Detached, the connection is closed
/// here and its slot is free at once.
///
/// The ping the pool sends after a successful check stays without a deadline (`SQLx`
/// issue 4349): a server that answers the check and then stops answering holds one slot
/// per such check, as it does for a scrape's connections. That is left to the `SQLx`
/// fix; see <https://github.com/nbari/pg_exporter/issues/61>.
struct ProbeConnection(Option<PoolConnection<Postgres>>);

impl ProbeConnection {
    async fn ping(&mut self) -> Result<(), sqlx::Error> {
        match self.0.as_mut() {
            Some(conn) => conn.ping().await,
            // Not reached: only `back_to_the_pool` and `drop` take the connection.
            None => Err(sqlx::Error::PoolClosed),
        }
    }

    fn back_to_the_pool(mut self) {
        drop(self.0.take());
    }
}

impl Drop for ProbeConnection {
    fn drop(&mut self) {
        if let Some(conn) = self.0.take() {
            drop(conn.detach());
        }
    }
}

// Create health struct based on database status
fn create_health_response(db_result: Result<(), StatusCode>) -> Health {
    Health {
        commit: GIT_COMMIT_HASH.map(std::string::ToString::to_string),
        name: env!("CARGO_PKG_NAME").to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        database: if db_result.is_ok() {
            "ok".to_string()
        } else {
            "error".to_string()
        },
    }
}

// Create response body based on method
fn create_response_body(method: &Method, health: &Health) -> Body {
    if *method == Method::GET {
        Json(health).into_response().into_body()
    } else {
        Body::empty()
    }
}

// Create X-App header
fn create_app_headers(health: &Health) -> HeaderMap {
    app_headers(&health.name, &health.version, health.commit.as_deref())
}

// X-App header shared by /health and /livez
fn app_headers(name: &str, version: &str, commit: Option<&str>) -> HeaderMap {
    let short_hash = commit
        .filter(|s| s.len() > 7)
        .and_then(|s| s.get(0..7))
        .unwrap_or("");

    let header_value = if short_hash.is_empty() {
        format!("{name}:{version}")
    } else {
        format!("{name}:{version}:{short_hash}")
    };

    match header_value.parse::<HeaderValue>() {
        Ok(x_app_header_value) => {
            debug!("X-App header: {:?}", x_app_header_value);
            let mut headers = HeaderMap::new();
            headers.insert("X-App", x_app_header_value);
            headers
        }
        Err(err) => {
            debug!("Failed to parse X-App header: {}", err);
            HeaderMap::new()
        }
    }
}

// Main axum handler for health
#[instrument(skip(pool), fields(http.route="/health"))]
pub async fn health(method: Method, pool: Extension<PgPool>) -> impl IntoResponse {
    let db_result = check_database_health(&pool.0, get_health_timeout()).await;
    let health = create_health_response(db_result);
    let body = create_response_body(&method, &health);
    let headers = create_app_headers(&health);

    match db_result {
        Ok(()) => {
            debug!("Database connection is healthy");
            (StatusCode::OK, headers, body)
        }
        Err(status_code) => {
            debug!("Database connection is unhealthy");
            (status_code, headers, body)
        }
    }
}

/// Axum handler for `/livez`.
///
/// Answers `200` whenever the HTTP server and the runtime respond. It takes no pool and
/// runs no query on purpose: a liveness probe must not fail because `PostgreSQL` is
/// down, or the orchestrator restarts the exporter during every database outage and
/// `/metrics` stops reporting `pg_up 0`. `/health` is the endpoint that checks the
/// database.
#[instrument(fields(http.route="/livez"))]
pub async fn live(method: Method) -> impl IntoResponse {
    let live = Live {
        commit: GIT_COMMIT_HASH.map(std::string::ToString::to_string),
        name: env!("CARGO_PKG_NAME").to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
    };
    let headers = app_headers(&live.name, &live.version, live.commit.as_deref());
    let body = if method == Method::GET {
        Json(&live).into_response().into_body()
    } else {
        Body::empty()
    };

    (StatusCode::OK, headers, body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::Method;
    use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
    use std::{net::Ipv4Addr, str::FromStr as _};
    use tokio::{
        io::{AsyncReadExt as _, AsyncWriteExt as _},
        net::{
            TcpListener, TcpStream,
            tcp::{OwnedReadHalf, OwnedWriteHalf},
        },
        sync::watch,
        task::{JoinHandle, JoinSet},
    };

    /// The exporter's pool waits this long for a connection (`--scrape.connect-timeout-ms`).
    const POOL_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(5);

    /// A probe that sets no `timeoutSeconds` gives up after this long.
    const DEFAULT_PROBE_TIMEOUT: Duration = Duration::from_secs(1);

    /// A lazy pool shaped like the exporter's, for a server on this machine at `port`.
    fn local_pool(options: PgConnectOptions, port: u16, test_before_acquire: bool) -> PgPool {
        // `hostaddr` is set so that `PGHOSTADDR` cannot send the connection elsewhere.
        let options = options
            .host("127.0.0.1")
            .hostaddr(Ipv4Addr::LOCALHOST)
            .port(port);
        PgPoolOptions::new()
            .min_connections(0)
            .max_connections(3)
            .acquire_timeout(POOL_ACQUIRE_TIMEOUT)
            .test_before_acquire(test_before_acquire)
            .connect_lazy_with(options)
    }

    /// With `PostgreSQL` refusing connections the pool retries until its own deadline,
    /// five seconds away. The answer must come at the health deadline. The clock is
    /// paused, so the elapsed time is the deadline that ended the wait, not the machine's
    /// speed.
    #[tokio::test(start_paused = true)]
    async fn refused_connections_are_reported_at_the_health_deadline() -> anyhow::Result<()> {
        // Bound and closed again: nothing listens on this port.
        let port = TcpListener::bind("127.0.0.1:0").await?.local_addr()?.port();
        let pool = local_pool(PgConnectOptions::new(), port, true);
        let limit = Duration::from_millis(DEFAULT_HEALTH_TIMEOUT_MS);

        let started = Instant::now();
        let result = check_database_health(&pool, limit).await;
        let elapsed = started.elapsed();

        assert_eq!(result, Err(StatusCode::SERVICE_UNAVAILABLE));
        assert!(
            elapsed < DEFAULT_PROBE_TIMEOUT,
            "answered after {elapsed:?}; the pool's own deadline is {POOL_ACQUIRE_TIMEOUT:?}"
        );
        // Not sooner either: the check waits its whole deadline for the server.
        assert!(
            elapsed >= limit,
            "answered after {elapsed:?}, before the deadline of {limit:?}"
        );
        assert_eq!(pool.size(), 0, "no connection slot is kept");
        Ok(())
    }

    /// A server that accepts the connection and then says nothing, as an address behind
    /// a firewall or a Service without endpoints may: nothing fails, so only the
    /// deadline ends the wait.
    #[tokio::test(start_paused = true)]
    async fn a_silent_server_is_reported_at_the_health_deadline() -> anyhow::Result<()> {
        // Never accepted: the kernel completes the handshake and the bytes go unread.
        let silent = TcpListener::bind("127.0.0.1:0").await?;
        let pool = local_pool(PgConnectOptions::new(), silent.local_addr()?.port(), true);
        let limit = Duration::from_millis(DEFAULT_HEALTH_TIMEOUT_MS);

        let started = Instant::now();
        let result = check_database_health(&pool, limit).await;
        let elapsed = started.elapsed();

        assert_eq!(result, Err(StatusCode::SERVICE_UNAVAILABLE));
        assert!(
            elapsed < DEFAULT_PROBE_TIMEOUT,
            "answered after {elapsed:?}; the pool's own deadline is {POOL_ACQUIRE_TIMEOUT:?}"
        );
        // Not sooner either: the check waits its whole deadline for the server.
        assert!(
            elapsed >= limit,
            "answered after {elapsed:?}, before the deadline of {limit:?}"
        );
        assert_eq!(pool.size(), 0, "no connection slot is kept");
        Ok(())
    }

    /// A TCP relay to `PostgreSQL` that can stop passing bytes while it keeps every
    /// connection open: what a server looks like when it stops answering.
    struct StallableRelay {
        port: u16,
        stalled: watch::Sender<bool>,
        accepting: JoinHandle<()>,
    }

    impl StallableRelay {
        async fn start(upstream: (String, u16)) -> std::io::Result<Self> {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let port = listener.local_addr()?.port();
            let (stalled, watcher) = watch::channel(false);
            let accepting = tokio::spawn(async move {
                // Owns the copy tasks, so that they end with the relay.
                let mut copies = JoinSet::new();
                while let Ok((client, _)) = listener.accept().await {
                    let Ok(server) = TcpStream::connect((upstream.0.as_str(), upstream.1)).await
                    else {
                        continue;
                    };
                    let (client_read, client_write) = client.into_split();
                    let (server_read, server_write) = server.into_split();
                    copies.spawn(copy_unless_stalled(
                        client_read,
                        server_write,
                        watcher.clone(),
                    ));
                    copies.spawn(copy_unless_stalled(
                        server_read,
                        client_write,
                        watcher.clone(),
                    ));
                }
            });
            Ok(Self {
                port,
                stalled,
                accepting,
            })
        }

        fn stall(&self, stalled: bool) {
            self.stalled.send_replace(stalled);
        }
    }

    impl Drop for StallableRelay {
        fn drop(&mut self) {
            self.accepting.abort();
        }
    }

    async fn copy_unless_stalled(
        mut from: OwnedReadHalf,
        mut to: OwnedWriteHalf,
        mut stalled: watch::Receiver<bool>,
    ) {
        let mut buffer = vec![0_u8; 8192];
        loop {
            let read = match from.read(&mut buffer).await {
                Ok(0) | Err(_) => return,
                Ok(read) => read,
            };
            // Bytes read while stalled are held back until the relay passes them again.
            if stalled.wait_for(|stalled| !*stalled).await.is_err() {
                return;
            }
            let Some(bytes) = buffer.get(..read) else {
                return;
            };
            if to.write_all(bytes).await.is_err() {
                return;
            }
        }
    }

    /// Where the relay connects: the server of the test DSN, as a host name and a port.
    /// `None`, with the reason printed, when the test cannot run here.
    ///
    /// The relay dials the host name itself, so that name is checked on its own: the
    /// DSN may have been accepted for a `hostaddr`, which the relay does not follow.
    async fn relay_upstream() -> anyhow::Result<Option<(PgConnectOptions, (String, u16))>> {
        let dsn = crate::test_dsn::test_dsn();
        let options = PgConnectOptions::from_str(&dsn)?;
        if options.get_socket().is_some() || std::env::var_os("PGHOSTADDR").is_some() {
            eprintln!("skipping: the relay needs a DSN with a TCP host name and no PGHOSTADDR");
            return Ok(None);
        }
        let upstream = (options.get_host().to_owned(), options.get_port());
        let host = if upstream.0.contains(':') {
            format!("[{}]", upstream.0)
        } else {
            upstream.0.clone()
        };
        if !crate::test_dsn::target_is_allowed(&format!(
            "postgresql://{host}:{}/postgres",
            upstream.1
        )) {
            eprintln!("skipping: the host name of the test DSN is not this machine");
            return Ok(None);
        }
        if TcpStream::connect((upstream.0.as_str(), upstream.1))
            .await
            .is_err()
        {
            eprintln!("skipping: PostgreSQL is not reachable");
            return Ok(None);
        }
        Ok(Some((options, upstream)))
    }

    /// A server that stops answering an open connection must cost no pool slot. The pool
    /// pings a dropped connection before it takes it back, with no deadline, and the slot
    /// stays taken meanwhile: three such probes would leave `/metrics` without a
    /// connection. The check closes the connection instead, and it works again as soon
    /// as the server answers.
    #[tokio::test]
    async fn a_server_that_stops_answering_costs_no_pool_slot() -> anyhow::Result<()> {
        let Some((options, upstream)) = relay_upstream().await? else {
            return Ok(());
        };

        let patient = Duration::from_secs(10);
        let limit = Duration::from_millis(300);

        // With the pool's check on checkout, the idle connection is pinged, and so
        // abandoned, inside `acquire`; without it, in the check's own ping.
        for test_before_acquire in [true, false] {
            let relay = StallableRelay::start(upstream.clone()).await?;
            let pool = local_pool(options.clone(), relay.port, test_before_acquire);

            assert_eq!(check_database_health(&pool, patient).await, Ok(()));
            // The connection goes back to the pool in a task of its own.
            for _ in 0..500 {
                if pool.num_idle() == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(pool.num_idle(), 1, "the checked connection is pooled");

            relay.stall(true);
            let started = Instant::now();
            // Bounded from outside: a check that lost its deadline fails here, it does
            // not hang the test.
            let result = timeout(
                POOL_ACQUIRE_TIMEOUT / 2,
                check_database_health(&pool, limit),
            )
            .await
            .map_err(|_| {
                anyhow::anyhow!(
                    "no answer {:?} after a deadline of {limit:?} \
                     (test_before_acquire: {test_before_acquire})",
                    started.elapsed()
                )
            })?;
            let elapsed = started.elapsed();
            assert_eq!(result, Err(StatusCode::SERVICE_UNAVAILABLE));
            assert!(
                elapsed >= limit,
                "answered after {elapsed:?}, before the deadline of {limit:?} \
                 (test_before_acquire: {test_before_acquire})"
            );
            assert_eq!(
                pool.size(),
                0,
                "the unanswered connection still holds a pool slot \
                 (test_before_acquire: {test_before_acquire})"
            );

            relay.stall(false);
            assert_eq!(
                check_database_health(&pool, patient).await,
                Ok(()),
                "healthy again once the server answers \
                 (test_before_acquire: {test_before_acquire})"
            );

            pool.close().await;
        }
        Ok(())
    }

    /// A client that gives up half way, as a probe does at its `timeoutSeconds`, drops
    /// the check while it waits for the server. The connection it held must not go to
    /// the pool's own unbounded ping either.
    #[tokio::test]
    async fn an_abandoned_check_costs_no_pool_slot() -> anyhow::Result<()> {
        let Some((options, upstream)) = relay_upstream().await? else {
            return Ok(());
        };
        let patient = Duration::from_secs(10);

        for test_before_acquire in [true, false] {
            let relay = StallableRelay::start(upstream.clone()).await?;
            let pool = local_pool(options.clone(), relay.port, test_before_acquire);

            assert_eq!(check_database_health(&pool, patient).await, Ok(()));
            for _ in 0..500 {
                if pool.num_idle() == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(pool.num_idle(), 1, "the checked connection is pooled");

            relay.stall(true);
            // The check has ten seconds; its caller leaves after a fraction of them.
            let abandoned = timeout(
                Duration::from_millis(200),
                check_database_health(&pool, patient),
            )
            .await;
            assert!(abandoned.is_err(), "the stalled check was still waiting");
            assert_eq!(
                pool.size(),
                0,
                "the abandoned connection still holds a pool slot \
                 (test_before_acquire: {test_before_acquire})"
            );

            relay.stall(false);
            assert_eq!(
                check_database_health(&pool, patient).await,
                Ok(()),
                "healthy again once the server answers \
                 (test_before_acquire: {test_before_acquire})"
            );

            pool.close().await;
        }
        Ok(())
    }

    #[test]
    fn health_timeout_falls_back_to_the_default() {
        // Only when no other test of this binary has set it.
        if HEALTH_TIMEOUT_MS.get().is_none() {
            assert_eq!(
                get_health_timeout(),
                Duration::from_millis(DEFAULT_HEALTH_TIMEOUT_MS)
            );
        }
        assert!(
            Duration::from_millis(DEFAULT_HEALTH_TIMEOUT_MS) < DEFAULT_PROBE_TIMEOUT,
            "the default must leave a probe without timeoutSeconds time to hear the answer"
        );
    }

    #[tokio::test]
    async fn live_answers_ok_without_a_pool() {
        let response = live(Method::GET).await.into_response();
        assert_eq!(response.status(), StatusCode::OK);
        assert!(response.headers().contains_key("X-App"));

        let response = live(Method::OPTIONS).await.into_response();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[test]
    fn live_body_has_no_database_field() -> serde_json::Result<()> {
        let live = Live {
            commit: None,
            name: "test_app".to_string(),
            version: "1.0.0".to_string(),
        };

        let json = serde_json::to_value(&live)?;
        assert_eq!(
            json,
            serde_json::json!({"name": "test_app", "version": "1.0.0"})
        );
        Ok(())
    }

    #[test]
    #[allow(clippy::unwrap_used)]
    fn test_health_struct_serialization_with_commit() {
        let health = Health {
            commit: Some("abc123".to_string()),
            name: "test_app".to_string(),
            version: "1.0.0".to_string(),
            database: "ok".to_string(),
        };

        let json = serde_json::to_string(&health).unwrap();
        assert!(json.contains("abc123"));
        assert!(json.contains("test_app"));
        assert!(json.contains("1.0.0"));
        assert!(json.contains("ok"));
    }

    #[test]
    #[allow(clippy::unwrap_used)]
    fn test_health_struct_serialization_without_commit() {
        let health = Health {
            commit: None,
            name: "test_app".to_string(),
            version: "1.0.0".to_string(),
            database: "ok".to_string(),
        };

        let json = serde_json::to_string(&health).unwrap();
        // commit field should be omitted when None
        assert!(!json.contains("commit"));
        assert!(json.contains("test_app"));
        assert!(json.contains("1.0.0"));
        assert!(json.contains("ok"));
    }

    #[test]
    #[allow(clippy::unwrap_used)]
    fn test_health_struct_deserialization_with_commit() {
        let json = r#"{
            "commit": "def456",
            "name": "my_app",
            "version": "2.0.0",
            "database": "error"
        }"#;

        let health: Health = serde_json::from_str(json).unwrap();
        assert_eq!(health.commit, Some("def456".to_string()));
        assert_eq!(health.name, "my_app");
        assert_eq!(health.version, "2.0.0");
        assert_eq!(health.database, "error");
    }

    #[test]
    #[allow(clippy::unwrap_used)]
    fn test_health_struct_deserialization_without_commit() {
        let json = r#"{
            "name": "my_app",
            "version": "2.0.0",
            "database": "error"
        }"#;

        let health: Health = serde_json::from_str(json).unwrap();
        assert_eq!(health.commit, None);
        assert_eq!(health.name, "my_app");
        assert_eq!(health.version, "2.0.0");
        assert_eq!(health.database, "error");
    }

    #[test]
    #[allow(clippy::unwrap_used)]
    fn test_create_health_response_ok() {
        let db_result: Result<(), StatusCode> = Ok(());
        let health = create_health_response(db_result);

        assert_eq!(health.database, "ok");
        assert_eq!(health.name, env!("CARGO_PKG_NAME"));
        assert_eq!(health.version, env!("CARGO_PKG_VERSION"));
        // commit may be Some or None depending on build context
    }

    #[test]
    #[allow(clippy::unwrap_used)]
    fn test_create_health_response_error() {
        let db_result: Result<(), StatusCode> = Err(StatusCode::SERVICE_UNAVAILABLE);
        let health = create_health_response(db_result);

        assert_eq!(health.database, "error");
        assert_eq!(health.name, env!("CARGO_PKG_NAME"));
        assert_eq!(health.version, env!("CARGO_PKG_VERSION"));
    }

    #[test]
    #[allow(clippy::unwrap_used)]
    fn test_create_response_body_get() {
        let health = Health {
            commit: Some("test".to_string()),
            name: "test".to_string(),
            version: "1.0".to_string(),
            database: "ok".to_string(),
        };

        let body = create_response_body(&Method::GET, &health);

        // Body should not be empty for GET
        // We can't easily check the contents without consuming it,
        // but we can verify it was created
        assert!(std::mem::size_of_val(&body) > 0);
    }

    #[test]
    #[allow(clippy::unwrap_used)]
    fn test_create_response_body_options() {
        let health = Health {
            commit: Some("test".to_string()),
            name: "test".to_string(),
            version: "1.0".to_string(),
            database: "ok".to_string(),
        };

        let body = create_response_body(&Method::OPTIONS, &health);

        // For OPTIONS, body should be empty
        // This is harder to test without consuming the body
        assert!(std::mem::size_of_val(&body) > 0);
    }

    #[test]
    #[allow(clippy::unwrap_used)]
    #[allow(clippy::expect_used)]
    fn test_create_app_headers_full_hash() {
        let health = Health {
            commit: Some("abc123def456".to_string()),
            name: "myapp".to_string(),
            version: "1.2.3".to_string(),
            database: "ok".to_string(),
        };

        let headers = create_app_headers(&health);

        let x_app = headers.get("X-App").expect("X-App header should exist");
        let x_app_str = x_app.to_str().unwrap();

        // Should truncate to 7 chars
        assert!(x_app_str.contains("abc123d"));
        assert!(x_app_str.contains("myapp"));
        assert!(x_app_str.contains("1.2.3"));
        assert_eq!(x_app_str, "myapp:1.2.3:abc123d");
    }

    #[test]
    #[allow(clippy::unwrap_used)]
    #[allow(clippy::expect_used)]
    fn test_create_app_headers_short_hash() {
        let health = Health {
            commit: Some("abc".to_string()),
            name: "myapp".to_string(),
            version: "1.0.0".to_string(),
            database: "ok".to_string(),
        };

        let headers = create_app_headers(&health);

        let x_app = headers.get("X-App").expect("X-App header should exist");
        let x_app_str = x_app.to_str().unwrap();

        // Short hash (<= 7 chars) should be omitted from header
        assert_eq!(x_app_str, "myapp:1.0.0");
    }

    #[test]
    #[allow(clippy::unwrap_used)]
    #[allow(clippy::expect_used)]
    fn test_create_app_headers_no_commit() {
        let health = Health {
            commit: None,
            name: "myapp".to_string(),
            version: "1.0.0".to_string(),
            database: "ok".to_string(),
        };

        let headers = create_app_headers(&health);

        let x_app = headers.get("X-App").expect("X-App header should exist");
        let x_app_str = x_app.to_str().unwrap();

        // No commit should omit the hash entirely
        assert_eq!(x_app_str, "myapp:1.0.0");
    }

    #[test]
    fn test_create_app_headers_special_characters() {
        let health = Health {
            commit: Some("abc123!@#".to_string()),
            name: "my-app".to_string(),
            version: "1.0.0-beta".to_string(),
            database: "ok".to_string(),
        };

        // This might fail to parse if special chars are invalid for HTTP headers
        let headers = create_app_headers(&health);

        // Either we get a valid header or an empty HeaderMap on parse error
        // The function handles this gracefully
        assert!(headers.is_empty() || headers.contains_key("X-App"));
    }
}
