//! Picks up renewed TLS files (`sslrootcert`, `sslcert`, `sslkey`) without a restart.
//!
//! `SQLx` builds its TLS connector from those files on the first connection and caches it
//! inside the `PgConnectOptions` it was built for; clones of the options share that
//! cache. The exporter keeps its options for the life of the process, so a renewed CA or
//! client certificate was never read: the cached connector kept verifying against the
//! old CA and presenting the old certificate until they stopped validating, and then
//! every connection failed until a restart.
//!
//! A background task compares the files with the ones behind the options in use. When
//! they differ it parses the DSN again, which yields options with no connector, opens
//! one connection with them, and only when that connection works hands them to the
//! shared pool and to the per-database connections. That connection built the connector
//! and the installed clones share it, so what goes into use is a connector that has
//! completed a handshake, whatever happened to the files in the meantime. Files that
//! are missing, half written or wrong therefore never replace a working connector.
//!
//! The task, not the request handlers, reads the files: a mount that stalls delays the
//! check and not a scrape or a health probe.

use crate::collectors::util::{
    acquire_db_query_permit, apply_connection_hardening, get_connect_timeout,
    replace_base_connect_options,
};
use anyhow::{Context, Result, anyhow};
use secrecy::{ExposeSecret, SecretString};
use sqlx::{
    Connection, PgConnection, PgPool,
    postgres::{PgConnectOptions, PgSslMode},
};
use std::{
    future::Future,
    hash::{DefaultHasher, Hash, Hasher},
    path::PathBuf,
    str::FromStr,
    time::Duration,
};
use tokio::{
    task::JoinHandle,
    time::{MissedTickBehavior, interval, timeout},
};
use tracing::{debug, info, warn};
use url::Url;

/// How often the files are compared. A rotation is prepared long before the old
/// certificate expires, so seconds are enough and the cost stays unnoticeable.
const CHECK_INTERVAL: Duration = Duration::from_secs(10);

/// How long one check waits for the files. A read that takes longer is not abandoned:
/// the next check waits for the same read, so a stalled mount holds one thread, not one
/// more with every check.
const READ_TIMEOUT: Duration = Duration::from_secs(5);

/// What the TLS files contained: one hash per file. Only equality matters, so a 64-bit
/// hash is enough.
type Fingerprint = Vec<u64>;

/// Starts the task that puts renewed TLS files into use.
///
/// Returns `None` when there is nothing to watch: the DSN names no TLS file, or its
/// `sslmode` makes `SQLx` connect without TLS. Call it after the base connect options
/// are set, because the task replaces them. The first check runs at once and installs
/// options that have opened a connection, like every later one.
pub fn watch(dsn: &SecretString, pool: PgPool) -> Option<JoinHandle<()>> {
    let options = PgConnectOptions::from_str(dsn.expose_secret()).ok()?;
    if !reads_tls_files(&options) {
        return None;
    }
    let paths = tls_file_paths(dsn.expose_secret(), |name| std::env::var(name).ok());
    if paths.is_empty() {
        return None;
    }

    let mut watcher = Watcher::new(dsn.clone(), paths);
    Some(tokio::spawn(async move {
        let mut ticks = interval(CHECK_INTERVAL);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            ticks.tick().await;
            watcher.check(&pool).await;
        }
    }))
}

/// `SQLx` does not attempt TLS with `disable`, and not with `allow` either.
fn reads_tls_files(options: &PgConnectOptions) -> bool {
    !matches!(
        options.get_ssl_mode(),
        PgSslMode::Disable | PgSslMode::Allow
    )
}

/// The outcome of one check.
enum Step {
    /// The files are the ones behind the options in use.
    Unchanged,
    /// The files changed and these options, built from them, opened a connection.
    Renewed(Box<PgConnectOptions>),
    /// The files differ, but they cannot be used (yet); the options in use stay.
    Kept(String),
}

struct Watcher {
    dsn: SecretString,
    paths: Vec<PathBuf>,
    /// The files behind the options in use, once a check has installed options.
    installed: Option<Fingerprint>,
    /// A read that did not finish within `READ_TIMEOUT`.
    reading: Option<JoinHandle<Result<Fingerprint>>>,
    /// Why the last check kept the options, so that the same reason is logged once.
    problem: Option<String>,
}

impl Watcher {
    const fn new(dsn: SecretString, paths: Vec<PathBuf>) -> Self {
        Self {
            dsn,
            paths,
            installed: None,
            reading: None,
            problem: None,
        }
    }

    async fn check(&mut self, pool: &PgPool) {
        let first = self.installed.is_none();
        match self.step(opens_a_connection).await {
            Step::Unchanged => self.problem = None,
            Step::Renewed(options) => {
                // One value for both, so the pool and the per-database connections share
                // the connector that the verifying connection built.
                replace_base_connect_options((*options).clone());
                pool.set_connect_options(*options);
                self.problem = None;
                if first {
                    debug!(files = ?self.paths, "TLS files verified");
                } else {
                    info!(
                        files = ?self.paths,
                        "TLS files changed; new PostgreSQL connections use them"
                    );
                }
            }
            Step::Kept(reason) => {
                if self.problem.as_deref() != Some(reason.as_str()) {
                    if first {
                        warn!(files = ?self.paths, %reason, "TLS files are not verified yet");
                    } else {
                        warn!(
                            files = ?self.paths,
                            %reason,
                            "changed TLS files are not in use; keeping the previous ones"
                        );
                    }
                    self.problem = Some(reason);
                }
            }
        }
    }

    /// Compares the files with the installed ones and verifies changed ones with
    /// `verify`, which must open a connection with the options it is given.
    async fn step<V, F>(&mut self, verify: V) -> Step
    where
        V: FnOnce(PgConnectOptions) -> F,
        F: Future<Output = Result<()>>,
    {
        // Read before verifying: the connector is built from the files no earlier than
        // this, so a change after this read is seen as a difference by the next check.
        let current = match self.fingerprint().await {
            Ok(current) => current,
            Err(error) => return Step::Kept(format!("{error:#}")),
        };
        if self.installed.as_ref() == Some(&current) {
            return Step::Unchanged;
        }

        let candidate = match self.options() {
            Ok(candidate) => candidate,
            Err(error) => return Step::Kept(format!("{error:#}")),
        };
        // The clone shares the candidate's connector cache: the connector this
        // connection builds is the one the candidate carries afterwards.
        if let Err(error) = verify(candidate.clone()).await {
            return Step::Kept(format!(
                "no connection could be opened with them: {error:#}"
            ));
        }

        self.installed = Some(current);
        Step::Renewed(Box::new(candidate))
    }

    /// Connect options built from the DSN again, without a TLS connector.
    fn options(&self) -> Result<PgConnectOptions> {
        apply_connection_hardening(
            PgConnectOptions::from_str(self.dsn.expose_secret())
                .context("the DSN can no longer be parsed")?,
        )
    }

    async fn fingerprint(&mut self) -> Result<Fingerprint> {
        let mut reading = self
            .reading
            .take()
            .unwrap_or_else(|| tokio::spawn(read_all(self.paths.clone())));
        let Ok(joined) = timeout(READ_TIMEOUT, &mut reading).await else {
            self.reading = Some(reading);
            return Err(anyhow!(
                "reading the TLS files takes longer than {READ_TIMEOUT:?}"
            ));
        };
        joined.context("reading the TLS files was interrupted")?
    }
}

async fn read_all(paths: Vec<PathBuf>) -> Result<Fingerprint> {
    let mut fingerprint = Vec::with_capacity(paths.len());
    for path in &paths {
        let bytes = tokio::fs::read(path)
            .await
            .with_context(|| format!("cannot read {}", path.display()))?;
        fingerprint.push(hash(&bytes));
    }
    Ok(fingerprint)
}

/// Opens one connection and closes it again.
///
/// It holds a per-database query permit meanwhile, so it is counted in the bound on the
/// exporter's connections like any connection outside the shared pool.
async fn opens_a_connection(options: PgConnectOptions) -> Result<()> {
    let _permit = acquire_db_query_permit().await?;
    let limit = get_connect_timeout();
    let connection = timeout(limit, PgConnection::connect_with(&options))
        .await
        .map_err(|_| anyhow!("connecting exceeded the connect timeout of {limit:?}"))??;
    // The handshake is what was asked; a close that fails says nothing about the files.
    let _ = timeout(limit, connection.close()).await;
    Ok(())
}

/// The files `SQLx` reads for TLS: the DSN's parameters, or else the `libpq` environment
/// variables it falls back to.
///
/// `SQLx` takes a DSN parameter as a path whatever it looks like. Only a variable can
/// hold the PEM text itself, and that is not a file.
fn tls_file_paths(dsn: &str, env: impl Fn(&str) -> Option<String>) -> Vec<PathBuf> {
    let from_env = |name: &str| {
        env(name).filter(|value| {
            let value = value.trim();
            !(value.starts_with("-----BEGIN") && value.ends_with("-----"))
        })
    };
    let mut root = from_env("PGSSLROOTCERT");
    let mut cert = from_env("PGSSLCERT");
    let mut key = from_env("PGSSLKEY");

    if let Ok(url) = Url::parse(dsn) {
        for (name, value) in url.query_pairs() {
            match name.as_ref() {
                "sslrootcert" | "ssl-root-cert" | "ssl-ca" => root = Some(value.into_owned()),
                "sslcert" | "ssl-cert" => cert = Some(value.into_owned()),
                "sslkey" | "ssl-key" => key = Some(value.into_owned()),
                _ => {}
            }
        }
    }

    [root, cert, key]
        .into_iter()
        .flatten()
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .collect()
}

fn hash(bytes: &[u8]) -> u64 {
    let mut hasher = DefaultHasher::new();
    bytes.hash(&mut hasher);
    hasher.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        cell::Cell,
        path::Path,
        sync::atomic::{AtomicUsize, Ordering},
    };

    fn no_env(_: &str) -> Option<String> {
        None
    }

    fn paths(dsn: &str, env: impl Fn(&str) -> Option<String>) -> Vec<String> {
        tls_file_paths(dsn, env)
            .into_iter()
            .map(|path| path.display().to_string())
            .collect()
    }

    #[test]
    fn dsn_parameters_name_the_tls_files() {
        assert_eq!(
            paths(
                "postgresql://u@h/db?sslmode=verify-full&sslrootcert=/tls/ca.crt&sslcert=/tls/tls.crt&sslkey=/tls/tls.key",
                no_env
            ),
            ["/tls/ca.crt", "/tls/tls.crt", "/tls/tls.key"]
        );
        // The spellings SQLx also accepts, and percent-encoding.
        assert_eq!(
            paths(
                "postgresql://u@h/db?ssl-ca=%2Ftls%2Fca%20bundle.crt&ssl-cert=c.crt&ssl-key=k.key",
                no_env
            ),
            ["/tls/ca bundle.crt", "c.crt", "k.key"]
        );
        assert_eq!(
            paths("postgresql://u@h/db?sslmode=require", no_env),
            Vec::<String>::new()
        );
        assert_eq!(paths("not a url", no_env), Vec::<String>::new());
    }

    #[test]
    fn environment_is_the_fallback_and_only_there_inline_pem_is_not_a_file() -> Result<()> {
        let pem = "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----";
        let env = |name: &str| match name {
            "PGSSLROOTCERT" => Some("/env/ca.crt".to_string()),
            "PGSSLCERT" => Some(pem.to_string()),
            _ => None,
        };
        assert_eq!(paths("postgresql://u@h/db", env), ["/env/ca.crt"]);
        // A DSN parameter wins over the variable, as in SQLx.
        assert_eq!(
            paths("postgresql://u@h/db?sslrootcert=/dsn/ca.crt", env),
            ["/dsn/ca.crt"]
        );
        // SQLx reads a DSN parameter as a path even when it looks like PEM.
        let mut url = Url::parse("postgresql://u@h/db")?;
        url.query_pairs_mut().append_pair("sslcert", pem);
        assert_eq!(paths(url.as_str(), no_env), [pem]);
        Ok(())
    }

    #[test]
    fn modes_without_tls_read_no_files() -> Result<()> {
        for (mode, reads) in [
            ("disable", false),
            ("allow", false),
            ("prefer", true),
            ("require", true),
            ("verify-ca", true),
            ("verify-full", true),
        ] {
            let options = PgConnectOptions::from_str(&format!(
                "postgresql://u@h/db?sslmode={mode}&sslrootcert=/tls/ca.crt"
            ))?;
            assert_eq!(reads_tls_files(&options), reads, "sslmode={mode}");
        }
        Ok(())
    }

    fn watcher(ca: &Path, cert: &Path) -> Watcher {
        let dsn = format!(
            "postgresql://probe@db.example:6543/app?sslmode=verify-full&sslrootcert={}&sslcert={}",
            ca.display(),
            cert.display()
        );
        let paths = tls_file_paths(&dsn, no_env);
        Watcher::new(SecretString::from(dsn), paths)
    }

    /// One check whose verifying connection succeeds or fails as told; `verified`
    /// counts the connections it would have opened.
    async fn step(watcher: &mut Watcher, connects: bool, verified: &AtomicUsize) -> Step {
        watcher
            .step(|_options| async move {
                verified.fetch_add(1, Ordering::Relaxed);
                if connects {
                    Ok(())
                } else {
                    Err(anyhow!("invalid peer certificate"))
                }
            })
            .await
    }

    #[tokio::test]
    async fn the_first_check_and_every_change_are_verified_before_use() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (ca, cert) = (dir.path().join("ca.crt"), dir.path().join("tls.crt"));
        std::fs::write(&ca, "ca one")?;
        std::fs::write(&cert, "certificate one")?;
        let mut watcher = watcher(&ca, &cert);
        let verified = AtomicUsize::new(0);

        // Nothing is taken on trust at startup either.
        let Step::Renewed(options) = step(&mut watcher, true, &verified).await else {
            anyhow::bail!("the first check installs verified options");
        };
        assert_eq!(options.get_host(), "db.example");
        assert_eq!(options.get_port(), 6543);
        assert_eq!(options.get_username(), "probe");
        assert_eq!(options.get_database(), Some("app"));
        assert_eq!(
            options.get_application_name(),
            apply_connection_hardening(PgConnectOptions::new())?.get_application_name(),
            "renewed options get the same hardening as the first ones"
        );
        assert!(matches!(
            step(&mut watcher, true, &verified).await,
            Step::Unchanged
        ));
        assert_eq!(verified.load(Ordering::Relaxed), 1);

        std::fs::write(&ca, "ca two")?;
        assert!(matches!(
            step(&mut watcher, true, &verified).await,
            Step::Renewed(_)
        ));
        assert!(matches!(
            step(&mut watcher, true, &verified).await,
            Step::Unchanged
        ));
        // Same bytes written again, as a secret mount does on every sync: no change,
        // so the connector in use is kept and no connection is opened.
        std::fs::write(&ca, "ca two")?;
        assert!(matches!(
            step(&mut watcher, true, &verified).await,
            Step::Unchanged
        ));
        assert_eq!(verified.load(Ordering::Relaxed), 2);
        Ok(())
    }

    #[tokio::test]
    async fn files_that_cannot_open_a_connection_do_not_replace_working_ones() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (ca, cert) = (dir.path().join("ca.crt"), dir.path().join("tls.crt"));
        std::fs::write(&ca, "ca one")?;
        std::fs::write(&cert, "certificate one")?;
        let mut watcher = watcher(&ca, &cert);
        let verified = AtomicUsize::new(0);
        assert!(matches!(
            step(&mut watcher, true, &verified).await,
            Step::Renewed(_)
        ));

        // A wrong CA, or a certificate whose key has not arrived yet.
        std::fs::write(&ca, "a ca the server's certificate does not chain to")?;
        for _ in 0..2 {
            let Step::Kept(reason) = step(&mut watcher, false, &verified).await else {
                anyhow::bail!("files that fail to connect are not installed");
            };
            assert!(reason.contains("invalid peer certificate"), "{reason}");
        }
        assert_eq!(
            verified.load(Ordering::Relaxed),
            3,
            "it is tried again on every check"
        );

        // Back to the installed contents: nothing to do, and nothing to verify.
        std::fs::write(&ca, "ca one")?;
        assert!(matches!(
            step(&mut watcher, false, &verified).await,
            Step::Unchanged
        ));
        assert_eq!(verified.load(Ordering::Relaxed), 3);

        // The same files are installed as soon as they do connect.
        std::fs::write(&ca, "ca two")?;
        assert!(matches!(
            step(&mut watcher, false, &verified).await,
            Step::Kept(_)
        ));
        assert!(matches!(
            step(&mut watcher, true, &verified).await,
            Step::Renewed(_)
        ));
        Ok(())
    }

    #[tokio::test]
    async fn a_file_that_cannot_be_read_keeps_the_options_and_opens_no_connection() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (ca, cert) = (dir.path().join("ca.crt"), dir.path().join("tls.crt"));
        std::fs::write(&ca, "ca one")?;
        std::fs::write(&cert, "certificate one")?;
        let mut watcher = watcher(&ca, &cert);
        let verified = AtomicUsize::new(0);
        assert!(matches!(
            step(&mut watcher, true, &verified).await,
            Step::Renewed(_)
        ));

        // What a rename in two steps, or a mount that is being replaced, looks like.
        std::fs::remove_file(&cert)?;
        let Step::Kept(reason) = step(&mut watcher, true, &verified).await else {
            anyhow::bail!("a missing file is not a renewal");
        };
        assert!(reason.contains("tls.crt"), "{reason}");
        assert_eq!(verified.load(Ordering::Relaxed), 1);

        std::fs::write(&cert, "certificate one")?;
        assert!(matches!(
            step(&mut watcher, true, &verified).await,
            Step::Unchanged
        ));
        Ok(())
    }

    #[tokio::test]
    async fn the_verifying_connection_gets_the_options_that_are_installed() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (ca, cert) = (dir.path().join("ca.crt"), dir.path().join("tls.crt"));
        std::fs::write(&ca, "ca one")?;
        std::fs::write(&cert, "certificate one")?;
        let mut watcher = watcher(&ca, &cert);

        let seen = Cell::new(None);
        let step = watcher
            .step(|options| {
                seen.set(Some((options.get_host().to_string(), options.get_port())));
                async { Ok(()) }
            })
            .await;
        let Step::Renewed(installed) = step else {
            anyhow::bail!("verified options are installed");
        };
        assert_eq!(
            seen.take(),
            Some((installed.get_host().to_string(), installed.get_port()))
        );
        Ok(())
    }
}
