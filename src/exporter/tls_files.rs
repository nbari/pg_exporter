//! Picks up renewed TLS files (`sslrootcert`, `sslcert`, `sslkey`) without a restart.
//!
//! `SQLx` builds its TLS connector from those files on the first connection and caches it
//! inside the `PgConnectOptions` it was built for. The exporter keeps its options for the
//! life of the process, so a renewed CA or client certificate was never read: the cached
//! connector kept verifying against the old CA and presenting the old certificate until
//! they stopped validating, and then every connection failed until a restart.
//!
//! [`TlsFiles`] remembers what the files contained and compares them before a scrape or a
//! health check. When they differ it parses the DSN again, which yields options with no
//! connector, and hands them to the shared pool and to the per-database connections. The
//! next connection then builds its connector from the files as they are now.

use crate::collectors::util::{apply_connection_hardening, replace_base_connect_options};
use anyhow::{Context, Result};
use secrecy::{ExposeSecret, SecretString};
use sqlx::{PgPool, postgres::PgConnectOptions};
use std::{
    hash::{DefaultHasher, Hash, Hasher},
    path::PathBuf,
    str::FromStr,
    sync::{Mutex, PoisonError},
};
use tracing::info;
use url::Url;

/// What one TLS file contained when it was last read: a hash of its bytes, or `None`
/// while it cannot be read. Only equality matters, so a 64-bit hash is enough.
type Seen = Option<u64>;

/// The TLS files named by the DSN, and their contents as of the options in use.
pub struct TlsFiles {
    dsn: SecretString,
    paths: Vec<PathBuf>,
    seen: Mutex<Vec<Seen>>,
}

impl TlsFiles {
    /// Records the TLS files of `dsn` and their current contents.
    ///
    /// Call this before the first connection is opened. The recorded state must not be
    /// newer than the files a connector was built from, or a change in between would
    /// never be noticed; an older state only costs one extra rebuild.
    #[must_use]
    pub fn new(dsn: &SecretString) -> Self {
        let paths = tls_file_paths(dsn.expose_secret(), |name| std::env::var(name).ok());
        let seen = paths
            .iter()
            .map(|path| std::fs::read(path).ok().map(|bytes| hash(&bytes)))
            .collect();
        Self {
            dsn: dsn.clone(),
            paths,
            seen: Mutex::new(seen),
        }
    }

    /// Makes new connections read the TLS files again if their contents changed.
    ///
    /// Returns whether the connect options were replaced. Connections that are already
    /// open are left alone: they stay valid until the server closes them or the pool
    /// retires them.
    ///
    /// # Errors
    ///
    /// Returns an error if the DSN can no longer be turned into connect options. The
    /// recorded state is then kept, so the next call tries again.
    pub async fn refresh(&self, pool: &PgPool) -> Result<bool> {
        let Some(options) = self.renewed_options().await? else {
            return Ok(false);
        };
        // One value for both, so the pool and the per-database connections share the
        // connector that the first of them builds.
        replace_base_connect_options(options.clone());
        pool.set_connect_options(options);

        info!(
            files = ?self.paths,
            "TLS files changed; new PostgreSQL connections read them again"
        );
        Ok(true)
    }

    /// Connect options without a TLS connector, if the files changed since the last call.
    async fn renewed_options(&self) -> Result<Option<PgConnectOptions>> {
        if self.paths.is_empty() {
            return Ok(None);
        }

        // Read first, build afterwards: the connector is built from the files no earlier
        // than this, so a change after this read is seen as a difference next time.
        let mut current = Vec::with_capacity(self.paths.len());
        for path in &self.paths {
            current.push(tokio::fs::read(path).await.ok().map(|bytes| hash(&bytes)));
        }
        if *self.seen.lock().unwrap_or_else(PoisonError::into_inner) == current {
            return Ok(None);
        }

        let options = apply_connection_hardening(
            PgConnectOptions::from_str(self.dsn.expose_secret())
                .context("Failed to parse the DSN again after its TLS files changed")?,
        )?;
        *self.seen.lock().unwrap_or_else(PoisonError::into_inner) = current;
        Ok(Some(options))
    }
}

/// The files `SQLx` reads for TLS: the DSN's parameters, or else the `libpq` environment
/// variables it falls back to. A value that holds the PEM text itself is not a file.
fn tls_file_paths(dsn: &str, env: impl Fn(&str) -> Option<String>) -> Vec<PathBuf> {
    let mut root = env("PGSSLROOTCERT");
    let mut cert = env("PGSSLCERT");
    let mut key = env("PGSSLKEY");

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
        .filter(|value| {
            let value = value.trim();
            let inline_pem = value.starts_with("-----BEGIN") && value.ends_with("-----");
            !(value.is_empty() || inline_pem)
        })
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
    fn environment_is_the_fallback_and_inline_pem_is_not_a_file() {
        let env = |name: &str| match name {
            "PGSSLROOTCERT" => Some("/env/ca.crt".to_string()),
            "PGSSLCERT" => {
                Some("-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----".to_string())
            }
            _ => None,
        };
        assert_eq!(paths("postgresql://u@h/db", env), ["/env/ca.crt"]);
        // A DSN parameter wins over the variable, as in SQLx.
        assert_eq!(
            paths("postgresql://u@h/db?sslrootcert=/dsn/ca.crt", env),
            ["/dsn/ca.crt"]
        );
    }

    // These use `renewed_options`, not `refresh`: the base options `refresh` replaces
    // are process-wide and shared with every other unit test.
    #[tokio::test]
    async fn options_are_renewed_only_when_a_file_changes() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let ca = dir.path().join("ca.crt");
        let cert = dir.path().join("tls.crt");
        std::fs::write(&ca, "ca one")?;
        // The client certificate does not exist yet: that is a state, not an error.
        let dsn = format!(
            "postgresql://u@localhost:1/db?sslmode=verify-ca&sslrootcert={}&sslcert={}",
            ca.display(),
            cert.display()
        );
        let files = TlsFiles::new(&SecretString::from(dsn));
        let renewed = || async {
            files
                .renewed_options()
                .await
                .map(|options| options.is_some())
        };

        assert!(!renewed().await?, "nothing changed");

        std::fs::write(&ca, "ca two")?;
        assert!(renewed().await?, "the CA was renewed");
        assert!(!renewed().await?, "the change is applied once");

        std::fs::write(&cert, "client certificate")?;
        assert!(renewed().await?, "a file that appears is a change");
        std::fs::remove_file(&cert)?;
        assert!(renewed().await?, "a file that disappears is a change");
        assert!(!renewed().await?);

        // Same bytes written again, as a secret mount does on every sync: no change,
        // so the connector that was built is kept.
        std::fs::write(&ca, "ca two")?;
        assert!(!renewed().await?);
        Ok(())
    }

    #[tokio::test]
    async fn renewed_options_keep_the_dsn_and_the_hardening() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let ca = dir.path().join("ca.crt");
        std::fs::write(&ca, "ca one")?;
        let dsn = format!(
            "postgresql://probe@db.example:6543/app?sslmode=verify-full&sslrootcert={}",
            ca.display()
        );
        let files = TlsFiles::new(&SecretString::from(dsn));
        std::fs::write(&ca, "ca two")?;

        let options = files
            .renewed_options()
            .await?
            .context("a renewed CA yields new options")?;
        assert_eq!(options.get_host(), "db.example");
        assert_eq!(options.get_port(), 6543);
        assert_eq!(options.get_username(), "probe");
        assert_eq!(options.get_database(), Some("app"));
        assert!(matches!(
            options.get_ssl_mode(),
            sqlx::postgres::PgSslMode::VerifyFull
        ));
        let server_options = options.get_options().unwrap_or_default();
        assert!(
            server_options.contains("statement_timeout") && server_options.contains("lock_timeout"),
            "renewed options must carry the scrape timeouts: {server_options}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_dsn_without_tls_files_is_never_renewed() -> Result<()> {
        let files = TlsFiles::new(&SecretString::from(
            "postgresql://u@localhost:1/db?sslmode=disable",
        ));
        assert!(files.renewed_options().await?.is_none());
        Ok(())
    }
}
