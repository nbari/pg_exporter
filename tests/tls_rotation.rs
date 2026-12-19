//! Issue #56: renewed TLS files must be read without restarting the exporter.
//!
//! The server changes to a certificate issued by another CA, as it does when a database
//! is recreated or an operator rotates its certificates, and the file named by
//! `sslrootcert` is replaced. Before that, a file that is not a certificate must leave
//! the working connection settings alone. A real subprocess isolates the exporter's
//! process-wide connection configuration.

mod common;

use anyhow::{Context, Result, bail, ensure};
use pg_exporter::collectors::COLLECTOR_NAMES;
use sqlx::{Connection, Executor, PgConnection, postgres::PgConnectOptions};
use std::{path::Path, process::Stdio, str::FromStr, time::Duration};
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt,
    core::{CmdWaitFor, ExecCommand, IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};
use tokio::{
    process::Command,
    time::{sleep, timeout},
};

const OTHER_DATABASE: &str = "tls_secondary";

async fn start_postgres() -> Result<ContainerAsync<GenericImage>> {
    let tag = std::env::var("PG_EXPORTER_TEST_POSTGRES_TAG").unwrap_or_else(|_| "16".into());
    // Two authorities with the same subject, as a recreated cluster has, each with a
    // server certificate. The server starts with the first pair.
    let startup = r"
        cd /tmp
        printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\n' > san.cnf
        for name in a b; do
            openssl req -new -x509 -nodes -newkey rsa:2048 -days 1 \
                -subj /CN=pg-exporter-test-ca -keyout ca-$name.key -out ca-$name.crt
            openssl req -new -nodes -newkey rsa:2048 \
                -subj /CN=localhost -keyout server-$name.key -out server-$name.csr
            openssl x509 -req -in server-$name.csr -CA ca-$name.crt -CAkey ca-$name.key \
                -CAcreateserial -days 1 -extfile san.cnf -out server-$name.crt
        done
        cp server-a.crt server.crt
        cp server-a.key server.key
        chown postgres:postgres /tmp/*.crt /tmp/*.key
        chmod 600 /tmp/*.key
        exec docker-entrypoint.sh postgres \
            -c ssl=on \
            -c ssl_cert_file=/tmp/server.crt \
            -c ssl_key_file=/tmp/server.key \
            -c lc_messages=C
    ";
    Ok(GenericImage::new("postgres", &tag)
        .with_entrypoint("sh")
        .with_exposed_port(5432.tcp())
        .with_wait_for(WaitFor::message_on_stderr(
            "database system is ready to accept connections",
        ))
        .with_env_var("POSTGRES_USER", "postgres")
        .with_env_var("POSTGRES_PASSWORD", "postgres")
        .with_env_var("POSTGRES_DB", "postgres")
        .with_cmd(["-ec", startup])
        .start()
        .await?)
}

async fn exec(container: &ContainerAsync<GenericImage>, script: &str) -> Result<String> {
    let mut result = container
        .exec(
            ExecCommand::new(["sh", "-ec", script])
                .with_cmd_ready_condition(CmdWaitFor::exit_code(0)),
        )
        .await?;
    let stdout = String::from_utf8(result.stdout_to_vec().await?)?;
    let exit_code = result.exit_code().await?;
    ensure!(exit_code == Some(0), "{script:?} exited with {exit_code:?}");
    Ok(stdout)
}

async fn connect(options: &PgConnectOptions) -> Result<PgConnection> {
    timeout(Duration::from_secs(60), async {
        loop {
            match PgConnection::connect_with(options).await {
                Ok(connection) => return connection,
                Err(_) => sleep(Duration::from_millis(100)).await,
            }
        }
    })
    .await
    .context("TLS PostgreSQL did not become ready")
}

/// Replace a mounted file the way a kubelet does: the new content appears at once.
fn replace_file(path: &Path, content: &str) -> Result<()> {
    let staged = path.with_extension("new");
    std::fs::write(&staged, content)?;
    std::fs::rename(&staged, path)?;
    Ok(())
}

fn has_series(body: &str, series: &str) -> bool {
    body.lines().any(|line| line.starts_with(series))
}

struct Exporter {
    client: reqwest::Client,
    base_url: String,
}

impl Exporter {
    async fn health(&self) -> Result<u16> {
        let response = self
            .client
            .get(format!("{}/health", self.base_url))
            .send()
            .await?;
        Ok(response.status().as_u16())
    }

    async fn metrics(&self) -> Result<String> {
        let response = self
            .client
            .get(format!("{}/metrics", self.base_url))
            .send()
            .await?;
        Ok(response.text().await?)
    }

    /// Both the shared pool (`pg_up`) and a per-database connection (a series of the
    /// multi-database `sequences` collector for the other database) work.
    async fn assert_scrapes_every_database(&self, when: &str) -> Result<()> {
        let body = self.metrics().await?;
        ensure!(
            has_series(&body, "pg_up 1"),
            "{when}: the shared pool must reach PostgreSQL:\n{body}"
        );
        ensure!(
            has_series(
                &body,
                &format!("pg_sequences_unreadable{{datname=\"{OTHER_DATABASE}\"}}")
            ),
            "{when}: the per-database connection must reach PostgreSQL:\n{body}"
        );
        let health = self.health().await?;
        ensure!(health == 200, "{when}: /health answered {health}");
        Ok(())
    }
}

/// The exporter compares the files every ten seconds, so a change takes that long to show.
const NOTICED_WITHIN: Duration = Duration::from_secs(45);

/// Sessions that are open keep working whatever the files say; close the exporter's so
/// that the next scrape has to connect.
async fn close_exporter_sessions(admin: &mut PgConnection) -> Result<()> {
    admin
        .execute(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
             WHERE pid <> pg_backend_pid() AND backend_type = 'client backend'",
        )
        .await?;
    Ok(())
}

/// A file that cannot open a connection must not cost the exporter the connector it has.
async fn unusable_file_is_not_put_into_use(
    exporter: &Exporter,
    admin: &mut PgConnection,
    ca_file: &Path,
    exporter_logs: &Path,
    usable: &str,
) -> Result<()> {
    replace_file(ca_file, "-----BEGIN CERTIFICATE-----\nnot a certificate\n")?;
    timeout(NOTICED_WITHIN, async {
        loop {
            let logs = std::fs::read_to_string(exporter_logs)?;
            if logs.contains("TLS files are not in use") || logs.contains("not verified yet") {
                return Ok::<_, anyhow::Error>(());
            }
            sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .context("the exporter did not report the unusable CA file")??;

    close_exporter_sessions(admin).await?;
    exporter
        .assert_scrapes_every_database("with a CA file that is not a certificate")
        .await?;
    replace_file(ca_file, usable)
}

async fn rotate(
    exporter: &Exporter,
    container: &ContainerAsync<GenericImage>,
    admin: &mut PgConnection,
    ca_file: &Path,
    exporter_logs: &Path,
) -> Result<()> {
    timeout(Duration::from_secs(30), async {
        while exporter.health().await.ok() != Some(200) {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .context("exporter did not become healthy")?;
    exporter
        .assert_scrapes_every_database("before the rotation")
        .await?;

    let first_ca = std::fs::read_to_string(ca_file)?;
    unusable_file_is_not_put_into_use(exporter, admin, ca_file, exporter_logs, &first_ca).await?;

    // The server changes to the certificate of the other authority.
    exec(
        container,
        "cp /tmp/server-b.crt /tmp/server.crt && cp /tmp/server-b.key /tmp/server.key",
    )
    .await?;
    admin.execute("SELECT pg_reload_conf()").await?;
    close_exporter_sessions(admin).await?;

    // The exporter's CA file still holds the first authority, so it must refuse the
    // server now. This also proves that the server really changed.
    timeout(Duration::from_secs(30), async {
        loop {
            let body = exporter.metrics().await?;
            if has_series(&body, "pg_up 0") {
                return Ok::<_, anyhow::Error>(());
            }
            sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .context("the exporter kept trusting a certificate its CA file does not cover")??;
    ensure!(exporter.health().await? == 503);

    // The renewed CA arrives in the same file. No restart: the exporter notices it,
    // connects with it, and from then on scrapes work again.
    let renewed = exec(container, "cat /tmp/ca-b.crt").await?;
    replace_file(ca_file, &renewed)?;
    timeout(NOTICED_WITHIN, async {
        loop {
            let body = exporter.metrics().await?;
            if has_series(&body, "pg_up 1") {
                return Ok::<_, anyhow::Error>(());
            }
            sleep(Duration::from_millis(500)).await;
        }
    })
    .await
    .context("the exporter did not put the renewed CA file into use")??;
    exporter
        .assert_scrapes_every_database("after the CA file was renewed")
        .await?;
    // And it keeps working: the renewed connector is kept, not rebuilt per scrape.
    exporter
        .assert_scrapes_every_database("on the scrape after that")
        .await
}

async fn scenario(container: &ContainerAsync<GenericImage>) -> Result<()> {
    let host = container.get_host().await?;
    let port = container.get_host_port_ipv4(5432.tcp()).await?;
    let admin_dsn =
        format!("postgresql://postgres:postgres@{host}:{port}/postgres?sslmode=require");
    common::test_dsn::ensure_local(&admin_dsn);
    let mut admin = connect(&PgConnectOptions::from_str(&admin_dsn)?).await?;
    admin
        .execute(sqlx::AssertSqlSafe(format!(
            "CREATE DATABASE {OTHER_DATABASE}"
        )))
        .await?;

    let tls_dir = tempfile::tempdir()?;
    let ca_file = tls_dir.path().join("ca.crt");
    replace_file(&ca_file, &exec(container, "cat /tmp/ca-a.crt").await?)?;
    let dsn = format!(
        "postgresql://postgres:postgres@{host}:{port}/postgres?sslmode=verify-full&sslrootcert={}",
        ca_file.display()
    );

    let exporter_port = common::get_available_port();
    let output = tempfile::NamedTempFile::new()?;
    let mut command = Command::new(env!("CARGO_BIN_EXE_pg_exporter"));
    // Only the child environment changes; no process-global test configuration races.
    for (key, _) in std::env::vars_os() {
        if key.to_str().is_some_and(|key| {
            key.starts_with("PG_EXPORTER_") || key.starts_with("OTEL_") || key.starts_with("PGSSL")
        }) {
            command.env_remove(key);
        }
    }
    command.args([
        "--listen",
        "127.0.0.1",
        "--port",
        &exporter_port.to_string(),
    ]);
    for name in COLLECTOR_NAMES {
        command.arg(format!("--no-collector.{name}"));
    }
    for name in ["default", "sequences"] {
        command.arg(format!("--collector.{name}"));
    }
    let mut child = command
        .env("PG_EXPORTER_DSN", &dsn)
        .env("RUST_LOG", "info")
        .stdout(Stdio::from(output.as_file().try_clone()?))
        .stderr(Stdio::from(output.as_file().try_clone()?))
        .kill_on_drop(true)
        .spawn()?;

    let exporter = Exporter {
        client: reqwest::Client::builder()
            .no_proxy()
            .no_proxy()
            .timeout(Duration::from_secs(30))
            .build()?,
        base_url: format!("http://127.0.0.1:{exporter_port}"),
    };
    let outcome = timeout(
        Duration::from_secs(180),
        rotate(&exporter, container, &mut admin, &ca_file, output.path()),
    )
    .await
    .context("TLS rotation scenario timed out")
    .and_then(std::convert::identity);

    let stopped = child.kill().await;
    let exporter_logs = std::fs::read_to_string(output.path())?;
    let closed = admin.close().await;
    outcome.with_context(|| format!("exporter logs:\n{exporter_logs}"))?;
    stopped?;
    closed?;
    ensure!(
        exporter_logs.contains("TLS files changed"),
        "the exporter must say that it read the renewed files:\n{exporter_logs}"
    );
    Ok(())
}

#[tokio::test]
async fn renewed_ca_file_is_read_without_a_restart() -> Result<()> {
    if !common::ensure_container_runtime_for_test("renewed_ca_file_is_read_without_a_restart")? {
        return Ok(());
    }
    // Once a runtime is available, fixture/startup failures must not silently skip.
    let container = start_postgres().await?;
    let result = scenario(&container).await;
    if let Err(error) = result {
        let logs = String::from_utf8_lossy(&container.stderr_to_vec().await?).into_owned();
        bail!("{error:#}\nPostgreSQL logs:\n{logs}");
    }
    Ok(())
}
