//! A standby that is behind must never look caught up.

use super::{
    super::common,
    replica_topology::{connect_pool_for_container, connect_pool_with_retry, postgres_tag},
};
use anyhow::{Context, Result, bail, ensure};
use pg_exporter::collectors::{
    Collector,
    replication::{
        replica::ReplicaCollector, slots::ReplicationSlotsCollector,
        stat_replication::StatReplicationCollector,
    },
};
use prometheus::{Registry, proto::MetricFamily};
use sqlx::PgPool;
use std::time::Duration;
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt,
    core::{CmdWaitFor, ExecCommand, IntoContainerPort},
    runners::AsyncRunner,
};
use tokio::time::sleep;

const DELAYED_PORT: u16 = 5434;
/// WAL the delayed standby must be behind before the metrics are read.
const MIN_BACKLOG_BYTES: f64 = 1_048_576.0;
const OBSERVE_ATTEMPTS: u32 = 120;
const LAG: &str = "pg_stat_replication_pg_wal_lsn_diff";

/// Two standbys and a `pg_receivewal` next to the primary, in its container. The standbys
/// share the default `application_name` and the address. One replays at once and uses a
/// slot; the other holds back every commit, so it never replays a transaction.
const STANDBYS_SCRIPT: &str = r#"
set -eu
for port in 5433 5434; do
  dir="/tmp/standby-${port}"
  slot=""
  if [ "${port}" = 5433 ]; then slot="-C -S prompt_standby"; fi
  pg_basebackup -h 127.0.0.1 -U postgres -D "${dir}" -Xs -R --checkpoint=fast ${slot}
  printf "port=%s\nlisten_addresses='*'\n" "${port}" >> "${dir}/postgresql.auto.conf"
done
echo "recovery_min_apply_delay='1h'" >> /tmp/standby-5434/postgresql.auto.conf
for port in 5433 5434; do
  pg_ctl -D "/tmp/standby-${port}" -l "/tmp/standby-${port}.log" -w start >/dev/null
done
mkdir /tmp/received
nohup pg_receivewal -h 127.0.0.1 -U postgres -D /tmp/received >/dev/null 2>&1 &
"#;

/// A standby that has no primary to stream from and restores the WAL of the primary's own
/// directory, as it would from an archive.
const ARCHIVE_STANDBY_SCRIPT: &str = r#"
set -eu
dir=/tmp/archive-standby
pg_basebackup -h 127.0.0.1 -U postgres -D "${dir}" -Xs --checkpoint=fast
printf "port=5434\nlisten_addresses='*'\nrestore_command='cp %s/pg_wal/%%%%f %%%%p'\n" "${PGDATA}" \
  >> "${dir}/postgresql.auto.conf"
touch "${dir}/standby.signal"
pg_ctl -D "${dir}" -l /tmp/archive-standby.log -w start >/dev/null
"#;

async fn start_standbys(
    container: &ContainerAsync<GenericImage>,
    script: &'static str,
) -> Result<()> {
    let result = container
        .exec(
            ExecCommand::new(["gosu", "postgres", "bash", "-c", script])
                .with_cmd_ready_condition(CmdWaitFor::exit()),
        )
        .await?;
    let exit_code = result.exit_code().await?;
    ensure!(
        exit_code == Some(0),
        "failed to start the standbys: {exit_code:?}"
    );
    Ok(())
}

/// Polls `condition`, a boolean expression over `pg_stat_replication`, until it is true.
async fn wait_for(primary: &PgPool, condition: &'static str) -> Result<()> {
    let query = format!("SELECT {condition} FROM pg_stat_replication WHERE state = 'streaming'");
    for _ in 0..OBSERVE_ATTEMPTS {
        let reached: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(query.as_str()))
            .fetch_one(primary)
            .await?;
        if reached {
            return Ok(());
        }
        sleep(Duration::from_millis(250)).await;
    }
    let state: Option<String> = sqlx::query_scalar(
        "SELECT string_agg(concat_ws(' ', application_name, state, replay_lsn, reply_time), '; ')
         FROM pg_stat_replication",
    )
    .fetch_one(primary)
    .await?;
    bail!("never reached {condition}: {state:?}")
}

async fn collect(collector: &(impl Collector + Sync), pool: &PgPool) -> Result<Vec<MetricFamily>> {
    let registry = Registry::new();
    collector.register_metrics(&registry)?;
    collector.collect(pool).await?;
    Ok(registry.gather())
}

/// `(slot_name, value)` of every series of `metric` for `application`.
fn series(families: &[MetricFamily], metric: &str, application: &str) -> Vec<(String, f64)> {
    let label = |sample: &prometheus::proto::Metric, name: &str| {
        sample
            .get_label()
            .iter()
            .find(|label| label.name() == name)
            .map_or_else(String::new, |label| label.value().to_string())
    };
    families
        .iter()
        .filter(|family| family.name() == metric)
        .flat_map(MetricFamily::get_metric)
        .filter(|sample| label(sample, "application_name") == application)
        .map(|sample| (label(sample, "slot_name"), sample.get_gauge().value()))
        .collect()
}

#[tokio::test]
async fn test_replication_never_hides_a_standby_that_is_behind() -> Result<()> {
    if !common::ensure_container_runtime_for_test("the hidden replication lag test")? {
        return Ok(());
    }

    let container = GenericImage::new("postgres", &postgres_tag())
        .with_exposed_port(5432.tcp())
        .with_exposed_port(DELAYED_PORT.tcp())
        .with_env_var("POSTGRES_PASSWORD", "postgres")
        .start()
        .await
        .context("failed to start the PostgreSQL container")?;
    let primary = connect_pool_for_container(&container).await?;
    start_standbys(&container, STANDBYS_SCRIPT).await?;
    // Not only the exit code: the runtime can report the script as finished while it is still
    // copying the primary, and what is written before the copy ends is no backlog.
    wait_for(&primary, "count(*) = 3 AND count(reply_time) = 3").await?;

    // The delay holds back a commit, not the data before it. So a first commit has to wait on
    // the delayed standby; otherwise it replays the whole backlog up to its commit record.
    sqlx::query("CREATE TABLE held_back (id int)")
        .execute(&primary)
        .await?;
    sqlx::query("CREATE TABLE backlog AS SELECT repeat('x', 1000) FROM generate_series(1, 5000)")
        .execute(&primary)
        .await?;
    wait_for(
        &primary,
        "count(*) FILTER (WHERE pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn) >= 1048576) = 1
         AND count(*) FILTER (WHERE pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn) = 0) = 1",
    )
    .await?;

    // The primary: one series for each standby, the one that is behind included.
    let families = collect(&StatReplicationCollector::new(), &primary).await?;
    let standbys = series(&families, LAG, "walreceiver");
    ensure!(
        standbys.len() == 2,
        "expected both standbys, got {standbys:?}"
    );
    ensure!(
        standbys
            .iter()
            .any(|(slot, lag)| slot.is_empty() && *lag >= MIN_BACKLOG_BYTES),
        "the standby that is behind is hidden: {standbys:?}"
    );
    ensure!(
        standbys
            .iter()
            .any(|(slot, lag)| slot == "prompt_standby" && *lag < MIN_BACKLOG_BYTES),
        "the standby that keeps up is missing or has no slot name: {standbys:?}"
    );

    // `pg_receivewal` does not replay: its lag is unknown, but it is connected and replies.
    ensure!(series(&families, LAG, "pg_receivewal").is_empty());
    let replies = series(&families, "pg_stat_replication_reply_time", "pg_receivewal");
    ensure!(replies.len() == 1, "pg_receivewal should have a reply time");

    // The delayed standby has no replay timestamp, so it cannot know its lag in seconds.
    let host = container.get_host().await?.to_string();
    let port = container.get_host_port_ipv4(DELAYED_PORT.tcp()).await?;
    let delayed = connect_pool_with_retry(&host, port).await?;
    let families = collect(&ReplicaCollector::new(), &delayed).await?;
    let value = |name: &str| {
        families
            .iter()
            .find(|family| family.name() == name)
            .and_then(|family| family.get_metric().first())
            .map(|metric| metric.get_gauge().value())
    };
    assert_eq!(value("pg_replication_is_replica"), Some(1.0));
    assert_eq!(value("pg_replication_lag_seconds"), None);
    assert_eq!(value("pg_replication_last_replay_seconds"), None);

    delayed.close().await;
    primary.close().await;
    Ok(())
}

/// A slot on a standby that only restores archived WAL retains WAL like any other, although
/// that standby never received a byte by streaming.
#[tokio::test]
async fn test_slot_on_an_archive_standby_reports_the_wal_it_retains() -> Result<()> {
    if !common::ensure_container_runtime_for_test("the archive standby test")? {
        return Ok(());
    }

    let container = GenericImage::new("postgres", &postgres_tag())
        .with_exposed_port(5432.tcp())
        .with_exposed_port(DELAYED_PORT.tcp())
        .with_env_var("POSTGRES_PASSWORD", "postgres")
        .start()
        .await
        .context("failed to start the PostgreSQL container")?;
    let primary = connect_pool_for_container(&container).await?;
    start_standbys(&container, ARCHIVE_STANDBY_SCRIPT).await?;
    let host = container.get_host().await?.to_string();
    let port = container.get_host_port_ipv4(DELAYED_PORT.tcp()).await?;
    let standby = connect_pool_with_retry(&host, port).await?;
    sqlx::query("SELECT pg_create_physical_replication_slot('retains_wal', true)")
        .execute(&standby)
        .await?;

    sqlx::query("CREATE TABLE archived AS SELECT repeat('x', 1000) FROM generate_series(1, 5000)")
        .execute(&primary)
        .await?;
    sqlx::query("SELECT pg_switch_wal()")
        .execute(&primary)
        .await?;

    let mut retained = None;
    for _ in 0..OBSERVE_ATTEMPTS {
        let families = collect(&ReplicationSlotsCollector::new(), &standby).await?;
        retained = families
            .iter()
            .find(|family| family.name() == "pg_replication_slots_pg_wal_lsn_diff")
            .and_then(|family| family.get_metric().first())
            .map(|metric| metric.get_gauge().value());
        if retained.is_some_and(|bytes| bytes >= MIN_BACKLOG_BYTES) {
            break;
        }
        sleep(Duration::from_millis(250)).await;
    }
    let received: Option<String> = sqlx::query_scalar("SELECT pg_last_wal_receive_lsn()::text")
        .fetch_one(&standby)
        .await?;
    standby.close().await;
    primary.close().await;

    ensure!(received.is_none(), "the standby streamed: {received:?}");
    ensure!(
        retained.is_some_and(|bytes| bytes >= MIN_BACKLOG_BYTES),
        "the slot retains several MB, reported {retained:?}"
    );
    Ok(())
}
