mod pg_class;
use crate::collectors::{Collected, Collector};
use anyhow::Result;
use futures::future::BoxFuture;
use prometheus::Registry;
use sqlx::PgPool;
use std::sync::Arc;

#[derive(Clone)]
pub struct BloatCollector {
    subs: Vec<Arc<dyn Collector + Send + Sync>>,
}

impl BloatCollector {
    #[must_use]
    pub fn new() -> Self {
        Self::with_top_n(crate::cli::commands::DEFAULT_BLOAT_TOP_N)
    }

    #[must_use]
    pub fn with_top_n(top_n: i32) -> Self {
        Self::with_options(top_n, crate::cli::commands::DEFAULT_BLOAT_REFRESH)
    }

    pub(crate) fn with_options(top_n: i32, refresh_interval: std::time::Duration) -> Self {
        Self {
            subs: vec![Arc::new(pg_class::PgClassCollector::new(top_n, refresh_interval))],
        }
    }
}

impl Default for BloatCollector {
    fn default() -> Self {
        Self::new()
    }
}

impl Collector for BloatCollector {
    fn name(&self) -> &'static str {
        "bloat"
    }

    fn register_metrics(&self, registry: &Registry) -> Result<()> {
        for sub in &self.subs {
            sub.register_metrics(registry)?;
        }
        Ok(())
    }

    fn collect_once<'a>(&'a self, pool: &'a PgPool) -> BoxFuture<'a, Result<Collected>> {
        Box::pin(async move {
            for sub in &self.subs {
                sub.collect(pool).await?;
            }
            Ok(Collected::Fresh)
        })
    }

    fn reset_metrics(&self) {
        for sub in &self.subs {
            sub.reset_metrics();
        }
    }

    fn enabled_by_default(&self) -> bool {
        false
    }
}
