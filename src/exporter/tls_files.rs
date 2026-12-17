//! Picks up renewed TLS files (`sslrootcert`, `sslcert`, `sslkey`) without a restart.
//!
//! `SQLx` builds its TLS connector from those files on the first connection and caches it
//! inside the `PgConnectOptions` it was built for; clones of the options share that
//! cache. The exporter keeps its options for the life of the process, so a renewed CA or
//! client certificate was never read: the cached connector kept verifying against the
//! old CA and presenting the old certificate until they stopped validating, and then
//! every connection failed until a restart.
//!
//! A background task reads the files, and when they differ from the ones in use it
//! builds new options that carry those very bytes instead of the paths, opens one
//! connection with them, and only when that connection works hands them to the shared
//! pool and to the per-database connections.
//!
//! - The options hold the bytes that were compared, so what `SQLx` builds its connector
//!   from cannot differ from what was recorded as in use, whatever happens to the files
//!   in between. Once such options are installed `SQLx` reads no TLS file any more.
//! - Files that are missing, half written or wrong never replace a working connector,
//!   because they do not open a connection.
//! - The task, not the request handlers, reads the files, in a thread of its own: a
//!   mount that stalls delays the check, and neither a scrape, a health probe nor the
//!   shutdown of the process.

use crate::collectors::util::{
    acquire_db_query_permit, apply_connection_hardening, get_connect_timeout,
    replace_base_connect_options,
};
use anyhow::{Result, anyhow, bail};
use secrecy::{ExposeSecret, SecretString};
use sqlx::{
    Connection, PgConnection, PgPool,
    postgres::{PgConnectOptions, PgSslMode},
};
use std::{
    future::Future,
    hash::{DefaultHasher, Hash, Hasher},
    path::{Path, PathBuf},
    str::FromStr,
    time::Duration,
};
use tokio::{
    sync::oneshot,
    task::JoinHandle,
    time::{MissedTickBehavior, interval, timeout},
};
use tracing::{debug, error, info, warn};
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

/// The contents of the TLS files, in the order of the files, or why they cannot be read.
type Contents = Result<Vec<Vec<u8>>, String>;

/// A TLS parameter of the DSN that names a file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TlsFile {
    RootCert,
    ClientCert,
    ClientKey,
}

impl TlsFile {
    const fn parameter(self) -> &'static str {
        match self {
            Self::RootCert => "sslrootcert",
            Self::ClientCert => "sslcert",
            Self::ClientKey => "sslkey",
        }
    }

    fn inline(self, options: PgConnectOptions, pem: Vec<u8>) -> PgConnectOptions {
        match self {
            Self::RootCert => options.ssl_root_cert_from_pem(pem),
            Self::ClientCert => options.ssl_client_cert_from_pem(pem),
            Self::ClientKey => options.ssl_client_key_from_pem(pem),
        }
    }
}

/// The running task of [`watch`]. Dropping it stops the task.
pub struct Watch(JoinHandle<()>);

impl Drop for Watch {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Starts the task that puts renewed TLS files into use.
///
/// Returns `None` when there is nothing to watch: the DSN names no TLS file, or its
/// `sslmode` makes `SQLx` connect without TLS. Call it after the base connect options
/// are set, because the task replaces them. The first check runs at once; until it has
/// installed options, `SQLx` reads the files itself, as it does without this task.
///
/// # Errors
///
/// Returns an error if a TLS parameter names something that exists and is not a
/// regular file. It can never be used, and reading it (a FIFO) could block forever.
pub fn watch(dsn: &SecretString, pool: PgPool) -> Result<Option<Watch>> {
    let Ok(options) = PgConnectOptions::from_str(dsn.expose_secret()) else {
        return Ok(None);
    };
    if !reads_tls_files(&options) {
        return Ok(None);
    }
    let files = tls_files(dsn.expose_secret(), |name| std::env::var(name).ok());
    if files.is_empty() {
        return Ok(None);
    }
    for (file, path) in &files {
        if std::fs::metadata(path).is_ok_and(|metadata| !metadata.is_file()) {
            bail!(
                "{} names {}, which is not a regular file",
                file.parameter(),
                shown(path)
            );
        }
    }

    let mut watcher = Watcher::new(dsn.clone(), files);
    Ok(Some(Watch(tokio::spawn(async move {
        let mut ticks = interval(CHECK_INTERVAL);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            ticks.tick().await;
            watcher.check(&pool).await;
        }
    }))))
}

/// `SQLx` does not attempt TLS with `disable`, and not with `allow` either.
fn reads_tls_files(options: &PgConnectOptions) -> bool {
    !matches!(
        options.get_ssl_mode(),
        PgSslMode::Disable | PgSslMode::Allow
    )
}

/// A path for a log line. `SQLx` takes any value of these parameters as a path, so a
/// value that is PEM text pasted in by mistake, possibly a key, must not be printed.
fn shown(path: &Path) -> String {
    let text = path.display().to_string();
    if text.contains("-----") || text.contains('\n') {
        "a value that is not a path".to_string()
    } else {
        text
    }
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
    files: Vec<(TlsFile, PathBuf)>,
    /// The contents behind the options in use, once a check has installed options.
    installed: Option<Fingerprint>,
    /// A read that did not finish within `READ_TIMEOUT`.
    reading: Option<oneshot::Receiver<Contents>>,
    /// Why the last check kept the options, so that the same reason is logged once.
    problem: Option<String>,
}

impl Watcher {
    const fn new(dsn: SecretString, files: Vec<(TlsFile, PathBuf)>) -> Self {
        Self {
            dsn,
            files,
            installed: None,
            reading: None,
            problem: None,
        }
    }

    fn parameters(&self) -> Vec<&'static str> {
        self.files
            .iter()
            .map(|(file, _)| file.parameter())
            .collect()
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
                    debug!(files = ?self.parameters(), "TLS files verified");
                } else {
                    info!(
                        files = ?self.parameters(),
                        "TLS files changed; new PostgreSQL connections use them"
                    );
                }
            }
            Step::Kept(reason) => {
                if self.problem.as_deref() != Some(reason.as_str()) {
                    if first {
                        warn!(
                            files = ?self.parameters(),
                            %reason,
                            "TLS files are not verified yet"
                        );
                    } else {
                        // An error, so that it shows at the default verbosity: a
                        // rotation that is not picked up ends in an outage later.
                        error!(
                            files = ?self.parameters(),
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
        let contents = match self.read().await {
            Ok(contents) => contents,
            Err(reason) => return Step::Kept(reason),
        };
        let current: Fingerprint = contents.iter().map(|bytes| hash(bytes)).collect();
        if self.installed.as_ref() == Some(&current) {
            return Step::Unchanged;
        }

        let candidate = match self.options(contents) {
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

    /// Connect options built from the DSN again, with `contents` in place of the files.
    fn options(&self, contents: Vec<Vec<u8>>) -> Result<PgConnectOptions> {
        let mut options = apply_connection_hardening(
            PgConnectOptions::from_str(self.dsn.expose_secret())
                .map_err(|_| anyhow!("the DSN can no longer be parsed"))?,
        )?;
        for ((file, _), pem) in self.files.iter().zip(contents) {
            options = file.inline(options, pem);
        }
        Ok(options)
    }

    async fn read(&mut self) -> Contents {
        let mut reading = match self.reading.take() {
            Some(reading) => reading,
            None => start_reading(self.files.clone())?,
        };
        match timeout(READ_TIMEOUT, &mut reading).await {
            Ok(Ok(contents)) => contents,
            Ok(Err(_)) => Err("reading the TLS files was interrupted".to_string()),
            Err(_) => {
                self.reading = Some(reading);
                Err(format!(
                    "reading the TLS files takes longer than {READ_TIMEOUT:?}"
                ))
            }
        }
    }
}

/// Reads the files in a thread of its own. A read that blocks would otherwise occupy
/// the runtime's blocking pool, which the runtime waits for when the process exits.
fn start_reading(files: Vec<(TlsFile, PathBuf)>) -> Result<oneshot::Receiver<Contents>, String> {
    let (sender, receiver) = oneshot::channel();
    std::thread::Builder::new()
        .name("tls-files".to_string())
        .spawn(move || {
            // Nobody is waiting any more when the watcher was stopped.
            let _ = sender.send(read_all(&files));
        })
        .map_err(|error| format!("cannot start a thread to read the TLS files: {error}"))?;
    Ok(receiver)
}

fn read_all(files: &[(TlsFile, PathBuf)]) -> Contents {
    files
        .iter()
        .map(|(file, path)| {
            let unreadable = |error: std::io::Error| {
                format!("cannot read the {} file: {error}", file.parameter())
            };
            // A FIFO or a device would block the read, or never end it.
            if !std::fs::metadata(path).map_err(unreadable)?.is_file() {
                return Err(format!(
                    "the {} file is not a regular file",
                    file.parameter()
                ));
            }
            std::fs::read(path).map_err(unreadable)
        })
        .collect()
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
        .map_err(|_| anyhow!("connecting exceeded the connect timeout of {limit:?}"))?
        .map_err(|error| anyhow!(printable(&error)))?;
    // The handshake is what was asked; a close that fails says nothing about the files.
    let _ = timeout(limit, connection.close()).await;
    Ok(())
}

/// A connection error for a log line. The options carry the files' contents, and
/// `SQLx` quotes a certificate bundle it cannot parse.
fn printable(error: &sqlx::Error) -> String {
    let text = error.to_string();
    if text.contains("-----") {
        return "the TLS files do not hold valid PEM data".to_string();
    }
    text.lines()
        .next()
        .unwrap_or_default()
        .chars()
        .take(300)
        .collect()
}

/// The files `SQLx` reads for TLS: the DSN's parameters, or else the `libpq` environment
/// variables it falls back to.
///
/// `SQLx` takes a DSN parameter as a path whatever it looks like. Only a variable can
/// hold the PEM text itself, and that is not a file.
fn tls_files(dsn: &str, env: impl Fn(&str) -> Option<String>) -> Vec<(TlsFile, PathBuf)> {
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

    [
        (TlsFile::RootCert, root),
        (TlsFile::ClientCert, cert),
        (TlsFile::ClientKey, key),
    ]
    .into_iter()
    .filter_map(|(file, value)| {
        let value = value.filter(|value| !value.is_empty())?;
        Some((file, PathBuf::from(value)))
    })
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
    use sqlx::ConnectOptions;
    use std::{
        cell::Cell,
        sync::atomic::{AtomicUsize, Ordering},
    };

    fn no_env(_: &str) -> Option<String> {
        None
    }

    fn paths(dsn: &str, env: impl Fn(&str) -> Option<String>) -> Vec<String> {
        tls_files(dsn, env)
            .into_iter()
            .map(|(_, path)| path.display().to_string())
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
        let files = tls_files(&dsn, no_env);
        Watcher::new(SecretString::from(dsn), files)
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
        // The parameter is named; the path, which is whatever the DSN holds, is not.
        assert!(
            reason.starts_with("cannot read the sslcert file: "),
            "{reason}"
        );
        assert!(!reason.contains("tls.crt"), "{reason}");
        assert_eq!(verified.load(Ordering::Relaxed), 1);

        std::fs::write(&cert, "certificate one")?;
        assert!(matches!(
            step(&mut watcher, true, &verified).await,
            Step::Unchanged
        ));

        // Something that is not a regular file is not opened at all.
        std::fs::remove_file(&cert)?;
        std::fs::create_dir(&cert)?;
        let Step::Kept(reason) = step(&mut watcher, true, &verified).await else {
            anyhow::bail!("a directory is not a certificate");
        };
        assert_eq!(reason, "the sslcert file is not a regular file");
        assert_eq!(verified.load(Ordering::Relaxed), 1);
        Ok(())
    }

    /// The options must carry what was compared. `SQLx` reading the files again later
    /// could see other contents than the ones recorded as in use.
    #[tokio::test]
    async fn options_hold_the_bytes_that_were_compared_and_no_path() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let (ca, cert) = (dir.path().join("ca.crt"), dir.path().join("tls.crt"));
        std::fs::write(&ca, "ca-one")?;
        std::fs::write(&cert, "certificate-one")?;
        let mut watcher = watcher(&ca, &cert);
        let verified = AtomicUsize::new(0);

        let Step::Renewed(options) = step(&mut watcher, true, &verified).await else {
            anyhow::bail!("the first check installs verified options");
        };
        // The files change right after they were read; the options are not affected.
        std::fs::write(&ca, "ca-two")?;
        let url = options.to_url_lossy();
        let parameter = |name: &str| {
            url.query_pairs()
                .find(|(key, _)| key == name)
                .map(|(_, value)| value.into_owned())
        };
        assert_eq!(parameter("sslrootcert").as_deref(), Some("ca-one"));
        assert_eq!(parameter("sslcert").as_deref(), Some("certificate-one"));
        assert!(!url.as_str().contains("ca.crt"), "no path is left to read");
        Ok(())
    }

    #[tokio::test]
    async fn a_parameter_that_names_no_regular_file_is_refused_at_startup() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let lazy_pool = |dsn: &str| -> Result<PgPool> {
            Ok(sqlx::postgres::PgPoolOptions::new()
                .connect_lazy_with(PgConnectOptions::from_str(dsn)?))
        };

        let dsn = format!(
            "postgresql://u@localhost:1/db?sslmode=verify-full&sslrootcert={}",
            dir.path().display()
        );
        let Err(error) = watch(&SecretString::from(dsn.clone()), lazy_pool(&dsn)?) else {
            anyhow::bail!("a directory cannot be a CA file");
        };
        let message = error.to_string();
        assert!(message.starts_with("sslrootcert names "), "{message}");
        assert!(
            message.ends_with("which is not a regular file"),
            "{message}"
        );

        // A file that does not exist yet may still arrive, and without TLS nothing is read.
        let missing = format!(
            "postgresql://u@localhost:1/db?sslmode=verify-full&sslrootcert={}",
            dir.path().join("ca.crt").display()
        );
        assert!(watch(&SecretString::from(missing.clone()), lazy_pool(&missing)?)?.is_some());
        let without_tls = format!(
            "postgresql://u@localhost:1/db?sslmode=disable&sslrootcert={}",
            dir.path().display()
        );
        assert!(
            watch(
                &SecretString::from(without_tls.clone()),
                lazy_pool(&without_tls)?
            )?
            .is_none()
        );
        Ok(())
    }

    #[test]
    fn a_value_that_is_not_a_path_is_not_printed() {
        assert_eq!(shown(Path::new("/tls/tls.key")), "/tls/tls.key");
        for secret in [
            "-----BEGIN PRIVATE KEY-----MIIEvQ-----END PRIVATE KEY-----",
            "MIIEvQ\nIBADAN",
        ] {
            assert_eq!(shown(Path::new(secret)), "a value that is not a path");
        }
    }

    #[test]
    fn connection_errors_are_printed_without_file_contents() {
        let quoted = sqlx::Error::Tls(
            "Invalid certificate -----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----"
                .into(),
        );
        assert_eq!(
            printable(&quoted),
            "the TLS files do not hold valid PEM data"
        );
        let plain = sqlx::Error::Tls("invalid peer certificate: UnknownIssuer".into());
        assert!(printable(&plain).contains("UnknownIssuer"));
        let long = sqlx::Error::Tls(format!("first line\n{}", "x".repeat(1000)).into());
        assert!(printable(&long).ends_with("first line"));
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
