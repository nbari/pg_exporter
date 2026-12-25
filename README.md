[![Test & Build](https://github.com/nbari/pg_exporter/actions/workflows/build.yml/badge.svg)](https://github.com/nbari/pg_exporter/actions/workflows/build.yml)
[![codecov](https://codecov.io/gh/nbari/pg_exporter/graph/badge.svg?token=LR19CK9679)](https://codecov.io/gh/nbari/pg_exporter)
[![Crates.io](https://img.shields.io/crates/v/pg_exporter.svg)](https://crates.io/crates/pg_exporter)
[![License](https://img.shields.io/crates/l/pg_exporter.svg)](LICENSE)


# pg_exporter

A PostgreSQL metric exporter for Prometheus written in Rust

## Supported PostgreSQL Versions

`pg_exporter` supports PostgreSQL 14 and newer.

PostgreSQL 13 and older are no longer supported.

## Goals

`pg_exporter` is designed with a selective metrics approach:

* **Modular collectors** – Expose only the metrics you actually need instead of collecting everything by default.
* **Avoid unnecessary metrics** – Prevent exposing large numbers of unused metrics to Prometheus, reducing load and keeping monitoring efficient.
* **Customizable collectors** – Tailor the metrics to your specific requirements while maintaining compatibility with the official [postgres_exporter](https://github.com/prometheus-community/postgres_exporter).
* **Low memory footprint** – Designed to minimize memory usage and maximize efficiency while scraping metrics.

## Download or build

Install via Cargo:

    cargo install pg_exporter

Or download the latest release from the [releases page](https://github.com/nbari/pg_exporter/releases/latest).

### Debian and RPM packages

Releases have a `.deb` and an `.rpm` for `amd64`/`x86_64` and `arm64`/`aarch64`. The
package is named **`pg-exporter-rust`**: `pg-exporter-rust_X.Y.Z-1_amd64.deb` and
`pg-exporter-rust-X.Y.Z-1.x86_64.rpm`.

If a package named `pg-exporter` or `pg_exporter` is installed already, read
[Moving from the 0.x packages](#moving-from-the-0x-packages) first: `apt` will ask to
remove it, and `dnf` will refuse. Otherwise install the downloaded file with the package
manager:

    sudo apt install ./pg-exporter-rust_X.Y.Z-1_amd64.deb
    sudo dnf install ./pg-exporter-rust-X.Y.Z-1.x86_64.rpm

The package installs the `pg_exporter` binary in `/usr/local/bin`, the unit
`/etc/systemd/system/pg_exporter.service` and `/etc/pg_exporter/pg_exporter.env`, which
holds the DSN. The unit and the environment file are configuration files: an upgrade
leaves an edited one alone. When the packaged file changed as well since the version you
installed, `rpm` writes the new one next to yours as `.rpmnew`, and `dpkg` asks which to
keep. An unattended `apt` cannot answer and stops there with the package half
configured, so pass `-o Dpkg::Options::=--force-confold` to keep yours; after such a
stop, `sudo dpkg --force-confold --configure -a` finishes the upgrade.

Where `systemctl` exists, the `.deb` tries to enable the service and to restart it;
neither failing fails the installation. The `.rpm` runs no scripts: after installing or
upgrading it, run `systemctl daemon-reload` and `systemctl restart pg_exporter`
(`systemctl enable --now pg_exporter` the first time). With either package, check
`systemctl status pg_exporter` afterwards.

A first installation needs two things the package does not create:

- **The account the service runs as.** The unit has `User=postgres`, which exists where
  PostgreSQL is installed. On another host, or to run as a dedicated account, change
  `User=` and `Group=` in the unit.
- **The database role and its `pg_hba.conf` line.** The packaged
  `/etc/pg_exporter/pg_exporter.env` connects through the local socket as the role
  `postgres_exporter` (create it as shown under
  [Security Best Practices](#security-best-practices)). `peer` authentication accepts
  that only from a system user of the same name, so either run the unit as a system
  user `postgres_exporter`, or keep `User=postgres` and allow the role with a
  `pg_ident.conf` map or a `trust` line, or put a DSN with a password in the file.

#### Why the packages have their own name

Up to 0.25.0 the packages were named `pg-exporter` (`.deb`) and `pg_exporter` (`.rpm`).
The PostgreSQL apt repository (PGDG) carries another project,
[pgsty/pg_exporter](https://github.com/pgsty/pg_exporter), under the name `pg-exporter`,
so on a host with that repository `apt upgrade` replaced this exporter with that one.
The binary, the unit and the environment file keep their paths; the package and its
files have the new name, and scripts that download them by file name need it. Because
both projects install a `pg_exporter` command and a `pg_exporter.service`,
`pg-exporter-rust` conflicts with `pg-exporter` and with `pg_exporter`, and cannot be
installed next to either.

#### Moving from the 0.x packages

`pg-exporter-rust` replaces nothing by itself. The other project used the same names
(`pg-exporter`, and `pg_exporter` for its `.rpm` files below 1.0), and a package manager
cannot tell its packages from this project's 0.x, so an automatic replacement could
remove an unrelated exporter. The swap happens when you ask for it. First see whose
package is installed (`apt show` describes what a repository offers, not this):

    dpkg-query -W -f '${Package} ${Version} ${Homepage}\n' pg-exporter
    rpm -q --qf '%{NAME} %{VERSION} %{URL}\n' pg_exporter

This project's packages are 0.25.0 or older and name `docs.rs/pg_exporter` (`.deb`) or
`github.com/nbari/pg_exporter` (`.rpm`). Then swap the two in one step:

    # Debian, Ubuntu: lists pg-exporter as a package to remove, and asks
    sudo apt install -o Dpkg::Options::=--force-confold ./pg-exporter-rust_X.Y.Z-1_amd64.deb
    sudo apt purge pg-exporter    # afterwards: only the old package's record is left

    # RPM distributions: shows the swap, and asks
    sudo dnf install --allowerasing ./pg-exporter-rust-X.Y.Z-1.x86_64.rpm
    sudo systemctl daemon-reload && sudo systemctl restart pg_exporter

Both keep an edited `pg_exporter.env` and an edited unit, and write the packaged
environment file next to yours as `pg_exporter.env.dpkg-dist` or `.rpmnew`. Without
`--force-confold`, `dpkg` asks which environment file to keep; an `apt install -y` that
cannot ask stops there with the old package removed and the service stopped, until
`sudo dpkg --force-confold --configure -a` finishes it.

What else to expect:

- `dpkg -i`, `rpm -U` and `dnf install` without `--allowerasing` refuse while the old
  package is installed, and so does `apt install --no-remove`.
- `apt install -y` removes a conflicting `pg-exporter` without asking, whichever project
  it is from. Add `--no-remove` where that must not happen.
- Removing the 0.x package yourself first (`apt purge pg-exporter`,
  `dnf remove pg_exporter`) works too, but it deletes `pg_exporter.env` and an edited
  unit: copy both before, and put them back after installing.

Still on a `pg-exporter` 0.x `.deb`? Until you install `pg-exporter-rust`, this keeps apt
from replacing it:

    # /etc/apt/preferences.d/pg-exporter.pref
    Package: pg-exporter
    Pin: release o=apt.postgresql.org
    Pin-Priority: -1

### Docker/Podman

Container images are available at `ghcr.io/nbari/pg_exporter`:

```bash
# Using Docker
docker run -d \
  -e PG_EXPORTER_DSN="postgresql://postgres_exporter@postgres-host:5432/postgres" \
  -p 9432:9432 \
  ghcr.io/nbari/pg_exporter:latest

# Using Podman
podman run -d \
  -e PG_EXPORTER_DSN="postgresql://postgres_exporter@postgres-host:5432/postgres" \
  -p 9432:9432 \
  ghcr.io/nbari/pg_exporter:latest
```

**Connecting to host PostgreSQL from container:**
- Docker Desktop (Mac/Windows): use `host.docker.internal` instead of `localhost`
- Podman: use `host.containers.internal` instead of `localhost`
- Linux with `--network=host`: use `localhost` directly

Example with host connection:
```bash
podman run -d \
  -e PG_EXPORTER_DSN="postgresql://postgres_exporter@host.containers.internal:5432/postgres" \
  -p 9432:9432 \
  ghcr.io/nbari/pg_exporter:latest
```

## Usage

Run the exporter and use the socket directory:

    pg_exporter --dsn postgresql:///postgres?host=/var/run/postgresql&user=postgres_exporter

> in pg_hba.conf you need to allow the user `postgres_exporter` to connect, for example:

    local  all  postgres_exporter  trust

### Security Best Practices

Run the exporter with a dedicated non-superuser PostgreSQL role. PostgreSQL does not enforce
`CONNECTION LIMIT` for superusers, so `NOSUPERUSER` is required for the five-connection
safeguard to work. The predefined `pg_monitor` role supplies the settings, statistics,
locks, replication, SSL, and monitoring-function access used by the collectors without
granting access to application table data.

Create the database role:

```sql
CREATE ROLE postgres_exporter
    LOGIN
    INHERIT
    NOSUPERUSER
    NOCREATEDB
    NOCREATEROLE
    NOREPLICATION
    NOBYPASSRLS
    CONNECTION LIMIT 5;

GRANT pg_monitor TO postgres_exporter;
GRANT CONNECT ON DATABASE postgres TO postgres_exporter;
```

`CONNECTION LIMIT 5` matches the exporter's default connection budget of `3 + 2 = 5`. See
[Connection budget for multi-database collectors](#connection-budget-for-multi-database-collectors)
for how that number is derived and when to raise it (higher `--collectors.max-db-concurrency`,
interactive sessions on the same role, or multiple exporter processes).

Grant `CONNECT` on every additional database queried by the multi-database `stat` and
`index` collectors. Repeat this for databases created later, especially on clusters where
`CONNECT` has been revoked from `PUBLIC`:

```sql
GRANT CONNECT ON DATABASE application_db TO postgres_exporter;
```

The standard collectors do not need `SUPERUSER`, `REPLICATION`, `BYPASSRLS`, `pg_read_all_data`,
`pg_signal_backend`, server-file roles, or `SELECT` on application tables. `pg_monitor`
includes `pg_read_all_settings`, `pg_read_all_stats`, and `pg_stat_scan_tables`; it can expose
sensitive operational information such as other users' query text, so reserve the login for
the exporter. With `--collector.statements` that text is also exported as a metric label.
A password in a statement such as `CREATE ROLE ... PASSWORD '...'` is masked, but a literal
that a client wrote into an ordinary statement instead of binding it can be republished; see [Secrets in `query_short`](src/collectors/statements/README.md#secrets-in-query_short).
`--collector.sequences` is the one collector that needs an extra grant; see its
[required privileges](src/collectors/sequences/README.md#required-privileges). Like
`CONNECT`, that grant has to cover what is created later: its default privileges must
name the role that creates the sequences (`ALTER DEFAULT PRIVILEGES FOR ROLE ...`).

Verify the effective role configuration:

```sql
SELECT
    rolname,
    rolsuper,
    rolinherit,
    rolcreatedb,
    rolcreaterole,
    rolreplication,
    rolbypassrls,
    rolconnlimit
FROM pg_roles
WHERE rolname = 'postgres_exporter';

SELECT pg_has_role('postgres_exporter', 'pg_monitor', 'USAGE') AS has_pg_monitor;
```

Expected results include `rolsuper = false`, `rolinherit = true`, `rolconnlimit = 5`, and
`has_pg_monitor = true`.

Without `pg_monitor`, PostgreSQL hides the sessions of other roles. The exporter then logs a
warning and leaves out the connection, wait event, long-running query and TLS connection
metrics, instead of reporting 0 for what it cannot see. The metrics of blocked sessions
(`pg_blocked_sessions`, `pg_blocking_sessions`, `pg_longest_blocked_seconds`) are missing as
well, which looks the same as nobody being blocked.

#### Connection exhaustion and reserved monitoring slots

`CONNECTION LIMIT 5` is a ceiling for the exporter role; it does **not** reserve five
cluster-wide connection slots. If ordinary clients consume all available slots, the exporter
cannot connect either. The exporter remains reachable, but reports `pg_up 0` and cannot
refresh database-derived metrics. See [Scrape Behavior](#scrape-behavior) for the exact HTTP
and metric semantics.

There are two valid policies:

* **Capacity-first (conservative default).** Do not grant reserved-connection access. The
  exporter competes for ordinary slots like an application client, so monitoring cannot use
  capacity deliberately reserved for privileged operational roles. The tradeoff is that
  connection exhaustion produces `pg_up 0` and hides the metrics that would help diagnose
  the exhaustion.
* **Observability-first (PostgreSQL 16+).** Reserve enough slots for the exporter and grant
  it `pg_use_reserved_connections`. Collection can then continue after ordinary connection
  slots are exhausted. This is a limited admission privilege, not `SUPERUSER`, but the
  reserved slots reduce how much of `max_connections` ordinary roles can fill.

PostgreSQL 16 added [`reserved_connections`](https://www.postgresql.org/docs/16/runtime-config-connection.html)
as a second reserve tier alongside the existing `superuser_reserved_connections`. The new
tier is available to superusers and roles with `pg_use_reserved_connections`; the final
superuser tier remains available **only** to superusers, whether or not the exporter has the
reserved-connection role. The conservative policy keeps monitoring out of the general
operational reserve; it is not needed to protect the final superuser reserve, which
PostgreSQL protects independently. The default `reserved_connections = 0` reserves no slots,
so granting the role alone has no effect.

For one exporter using the default connection budget (`3 + 2 = 5`), an
observability-first configuration is:

```ini
# postgresql.conf or the managed-service parameter group
reserved_connections = 5
# Keep a separate nonzero emergency reserve for administrators (3 is the default).
superuser_reserved_connections = 3
```

`reserved_connections` is a server-start setting, so apply the managed-service parameter
group or configuration change and restart PostgreSQL. Ensure `max_connections` is greater
than the sum of both reserve tiers. If a managed provider does not expose this setting or
allow the predefined-role grant, use the capacity-first policy and preserve ordinary
connection headroom instead. Otherwise, grant the predefined role:

```sql
GRANT pg_use_reserved_connections TO postgres_exporter;

SELECT pg_has_role(
    'postgres_exporter',
    'pg_use_reserved_connections',
    'USAGE'
) AS can_use_reserved_connections;
```

Keep `CONNECTION LIMIT 5` as the exporter's upper bound. Reserved slots are shared by every
role with `pg_use_reserved_connections`; they are not dedicated to one role. To make the five
slots effectively available to one exporter, restrict membership accordingly. For multiple
exporter processes or a different `--collectors.max-db-concurrency N`, size the protected
capacity for their total peak (`3 + N` per process) and size the shared role connection limit
consistently.

To return to the capacity-first policy, revoke the membership; no restart is needed for the
role change:

```sql
REVOKE pg_use_reserved_connections FROM postgres_exporter;
```

PostgreSQL 15 and older provide only `superuser_reserved_connections`. Do not make the
exporter a superuser to use those slots. Instead, retain ordinary connection headroom and
limit application pools (or use a connection pooler) so monitoring can still connect. See
the PostgreSQL documentation for
[`pg_use_reserved_connections`](https://www.postgresql.org/docs/16/predefined-roles.html)
and the [PostgreSQL 15 connection settings](https://www.postgresql.org/docs/15/runtime-config-connection.html).

For local socket authentication, prefer `peer` over `trust`. This requires a matching system
user named `postgres_exporter`.

1. Create the system user:
   ```bash
   sudo useradd -r -d /nonexistent -s /usr/bin/nologin postgres_exporter
   ```

2. Configure `pg_hba.conf` to use `peer` authentication:
   ```
   local  all  postgres_exporter  peer
   ```

3. Run the exporter as the `postgres_exporter` user:
   ```bash
   sudo -u postgres_exporter pg_exporter --dsn postgresql:///postgres?host=/var/run/postgresql&user=postgres_exporter
   ```

This ensures that only the system user `postgres_exporter` can connect locally as the
`postgres_exporter` database role. For TCP authentication, set a SCRAM password with
`\password postgres_exporter` and require an appropriate password method in `pg_hba.conf`.


You can also specify a custom port, for example `9187`:

    pg_exporter --dsn postgresql://postgres_exporter@localhost:5432/postgres --port 9187


## Environment Variables

`pg_exporter` supports standard PostgreSQL environment variables for connection configuration. This is useful when you want to avoid putting sensitive information like passwords in the DSN or command line arguments.

Supported variables include:
* `PGHOST`
* `PGPORT`
* `PGUSER`
* `PGPASSWORD`
* `PGDATABASE`

Example usage with `PGPASSWORD`:

    PGPASSWORD=secret pg_exporter --dsn postgresql://postgres@localhost:5432/postgres

You can also omit parts of the DSN and rely on environment variables:

    PGUSER=postgres PGPASSWORD=secret pg_exporter --dsn postgresql://localhost:5432/postgres

### TLS to PostgreSQL and certificate rotation

TLS is configured in the DSN with the usual parameters, or with `PGSSLMODE`,
`PGSSLROOTCERT`, `PGSSLCERT` and `PGSSLKEY`:

    pg_exporter --dsn "postgresql://postgres_exporter@db.example:5432/postgres?sslmode=verify-full&sslrootcert=/tls/ca.crt&sslcert=/tls/tls.crt&sslkey=/tls/tls.key"

The files named by `sslrootcert`, `sslcert` and `sslkey` are read again when their
contents change, so a renewed CA, client certificate or key is used without a restart.
The exporter reads the files every ten seconds. When one differs it opens one connection
with the new contents, and only if that connection works do the connections it opens
from then on use them; with `-v` it then logs `TLS files changed`. Until then the
previous ones stay in use, so a file that is missing, half written, or wrong does not
break a working exporter: it logs the error `changed TLS files are not in use` with the
reason, once, and tries again at the next check. A certificate and a key that are
written one after the other are picked up when the pair is complete.

Connections that are already open keep the session they negotiated. The pool replaces
a connection once it is older than two minutes, the next time the connection is idle or
handed back.

In Kubernetes, mount the Secret as a directory: a file mounted with `subPath` is never
updated. Only the files that are used with the `sslmode` are read: none with `disable`
or `allow`, which connect without TLS, and `sslrootcert` only with `verify-ca` and
`verify-full`. One of those that names a directory, a FIFO or another special file is
refused at startup. With `sslmode=prefer`, renewed files go into use only once a
connection that uses TLS has been opened with them; while the server, or the pooler in
front of it, offers no TLS, the previous ones stay.

### Docker Secrets Support

For Docker Swarm or Kubernetes environments, you can use `PG_EXPORTER_DSN_FILE` to read the DSN from a file (e.g., Docker secrets):

```yaml
# docker-compose.yml for Docker Swarm
services:
  pg_exporter:
    image: ghcr.io/nbari/pg_exporter:latest
    environment:
      PG_EXPORTER_DSN_FILE: /run/secrets/pg_dsn
    secrets:
      - pg_dsn
    ports:
      - "9432:9432"

secrets:
  pg_dsn:
    external: true
```

Create the secret:
```bash
echo "postgresql://postgres_exporter:password@postgres:5432/postgres" | docker secret create pg_dsn -
```

Priority order: `PG_EXPORTER_DSN_FILE` > `PG_EXPORTER_DSN` > `--dsn` flag > default value

### Scrape safety: timeouts and connection budget

Every connection the exporter opens to scrape metrics gets timeout defaults:

* connect/acquire timeout `5000 ms` via `--scrape.connect-timeout-ms` / `PG_EXPORTER_CONNECT_TIMEOUT_MS`
* `lock_timeout = 2000 ms` via `--scrape.lock-timeout-ms` / `PG_EXPORTER_LOCK_TIMEOUT_MS`
* `statement_timeout = 10000 ms` via `--scrape.statement-timeout-ms` / `PG_EXPORTER_STATEMENT_TIMEOUT_MS`
* whole `/metrics` scrape timeout `15000 ms` via `--scrape.timeout-ms` / `PG_EXPORTER_SCRAPE_TIMEOUT_MS`

The connect/acquire timeout bounds DNS, TCP, TLS, authentication, and shared-pool
connection acquisition before PostgreSQL can enforce server-side timeouts. `/health` has
a deadline of its own, `--health.timeout-ms`, which is shorter by default (see
[Health endpoints and Kubernetes probes](#health-endpoints-and-kubernetes-probes)).
Scrape queries normally take weak `AccessShareLock`s, but a concurrent
`AccessExclusiveLock` (routine DDL such as `ALTER TABLE`, `VACUUM FULL`, `REINDEX`,
`TRUNCATE`, or an abandoned transaction) can block them server-side. `lock_timeout` makes a
lock-blocked scrape fail fast and release its connection slot. `statement_timeout` is the
server-side backstop for slow queries after they start running. The whole-scrape timeout
turns an overlong HTTP scrape into a `504`.

The same connect-timeout value also bounds graceful shutdown of ephemeral per-database
connections after successful or failed queries. Shutdown remains inside the whole-scrape
deadline; cancellation still drops connections immediately rather than spawning cleanup tasks.
After the HTTP server stops on normal process shutdown, the shared pool is also closed with
this timeout budget before tracing shutdown. If the pool cannot close in time, the exporter
reports a shutdown error rather than waiting indefinitely.

The exporter allows the DSN/`PGOPTIONS` to override `lock_timeout`, including
`lock_timeout=0`, matching the usual PostgreSQL operator model. `statement_timeout=0` is
rejected because it disables the server-side query timeout; use a positive value or omit it
to keep the default. Any custom `statement_timeout` must be lower than the whole-scrape
timeout, so PostgreSQL aborts backend work before `/metrics` gives up.

    # raise connect timeout to 10s, lock_timeout to 5s, and statement_timeout to 30s;
    # scrape timeout must be higher than connect and statement timeouts
    pg_exporter \
      --scrape.connect-timeout-ms 10000 \
      --scrape.timeout-ms 40000 \
      --dsn "postgresql://postgres_exporter@localhost:5432/postgres?options=-c%20lock_timeout%3D5000%20-c%20statement_timeout%3D30000"

    # allowed: disable only lock-wait aborts, while statement/scrape timeouts still apply
    PGOPTIONS="-c lock_timeout=0" pg_exporter --dsn postgresql://localhost:5432/postgres

Only one `/metrics` scrape runs at a time. A plain PostgreSQL connectivity outage returns
`200` with `pg_up 0` and only fresh exporter-status metrics, so Prometheus can distinguish
"exporter down" from "database down". A concurrent scrape returns `503`; collector/query or
encoding failures return `503`; a whole-scrape timeout returns `504`. The exporter does not
return stale collector data on failed scrapes. If a scrape reaches the HTTP timeout, the
request-owned scrape gate is released immediately and the scrape task is aborted. This
prevents a timed-out or disconnected request from wedging `/metrics`; a follow-up scrape can
start while non-cancellable OS sampling or PostgreSQL backend cancellation is still finishing.

If Prometheus has a lower `scrape_timeout` than `--scrape.timeout-ms`, Prometheus may record
its own client-side timeout before the exporter can return `504`. Keep the Prometheus scrape
timeout higher than the exporter timeout when you want the HTTP status code to be visible.

## Available collectors

The following collectors are available:

* `--collector.default` [default](src/collectors/default/README.md) - Cheap, always-on signals (version, settings, bgwriter, checkpointer, archiver, WAL). Includes checkpoint tuning-insight metrics; see the [checkpoint tuning guide](src/collectors/default/README.md#why-tune-checkpoint_timeout-5m-vs-30m).
* `--collector.activity` [activity](src/collectors/activity/mod.rs) - Connection states, pool saturation, idle-age buckets, and `pg_stat_activity_on_cpu_backends` (active backends not waiting = on CPU). See the [database-pressure diagnostics guide](docs/diagnosing-database-pressure.md).
* `--collector.database` [database](src/collectors/database/mod.rs) - Per-database `pg_stat_database` counters (commits, blocks, tuples, temp, deadlocks, cache hit ratio). Also exposes connection-churn session stats (`pg_stat_database_sessions_total`, `_sessions_abandoned_total`, `_sessions_fatal_total`, `_sessions_killed_total`, `_session_time_seconds_total`; PostgreSQL 14+) and the data-corruption canary `pg_stat_database_checksum_failures_total` (+ `_checksum_last_failure_timestamp_seconds`; PostgreSQL 12+). Pair the canary with `pg_settings_data_checksums` (from `--collector.default`, `1` = on / `0` = off) to distinguish a genuine `0` (checksums enabled, no failures) from a cluster with checksums *disabled* — the pre-PostgreSQL-18 default — where the canary can never fire.
* `--collector.vacuum` [vacuum](src/collectors/vacuum/mod.rs) - Vacuum/bloat pressure plus in-progress vacuum, `CREATE INDEX`, and `ANALYZE` progress. Also exposes **vacuum blockers** — what pins the xmin horizon: `pg_xmin_horizon_age_xids{holder}` (long/idle transactions, prepared xacts, stale replication slots), `pg_prepared_xacts_count`, and `pg_prepared_xacts_oldest_age_seconds`. Wraparound risk is measured per database for transaction IDs (`pg_vacuum_database_freeze_age_pct_of_max`) and for multixact IDs (`pg_vacuum_database_multixact_age_pct_of_max`).
* `--collector.locks` [locks](src/collectors/locks/mod.rs) - Lock counts plus blocking diagnostics (`pg_blocked_sessions`, `pg_blocking_sessions`, `pg_longest_blocked_seconds`, `pg_lock_waits`). See the [database-pressure diagnostics guide](docs/diagnosing-database-pressure.md#2-blocking--lock-contention).
* `--collector.stat` [stat](src/collectors/stat/mod.rs) - Per-table `pg_stat_user_tables` stats plus block-I/O counters from `pg_statio_user_tables` (heap/index/TOAST cache hits vs disk reads); use the seq-scan vs index-scan signals to [find missing indexes](docs/diagnosing-database-pressure.md#3-missing-indexes) and the [buffer cache hit ratio](docs/diagnosing-database-pressure.md#34-buffer-cache-hit-ratio-io-pressure) to spot I/O pressure.
* `--collector.stat_io` [stat_io](src/collectors/stat_io/mod.rs) - Cluster-wide I/O from `pg_stat_io` (PostgreSQL 16+), labeled by `backend_type`/`object`/`context`: `evictions` (a direct `shared_buffers`-pressure signal), read/write/extend byte throughput, and read/write/fsync timings (require `track_io_timing`). Reads only the shared pool (no per-database fan-out), so it is safe on connection-constrained clusters such as RDS/Aurora. Byte totals use the native `read_bytes`/`write_bytes`/`extend_bytes` columns on PostgreSQL 18+ and are derived from `op_bytes` on 16/17. See the [memory & I/O pressure diagnostics](docs/diagnosing-database-pressure.md#34-buffer-cache-hit-ratio-io-pressure).
* `--collector.slru` [slru](src/collectors/slru/mod.rs) - SLRU cache counters from `pg_stat_slru` (PostgreSQL 13+), labeled by `name`: `pg_stat_slru_blks_hit_total` / `_blks_read_total` (subtransaction/multixact/CLOG cache pressure), plus zeroed/written/flushes/truncates. Sustained `subtrans`/`multixact` disk reads are the smoking gun for savepoint/subtransaction storms. Fixed low cardinality; reads only the shared pool.
* `--collector.bloat` [bloat](src/collectors/bloat/mod.rs) - Catalog estimates of excess heap and B-tree space, ranked independently per database. `--bloat.top-n` (default 25, environment `PG_EXPORTER_BLOAT_TOP_N`) limits each ranking. `--bloat.refresh-interval` defaults to 900 seconds. See [Vacuum and bloat](#vacuum-and-bloat).
* `--collector.temp` [temp](src/collectors/temp/README.md) - **Live** temporary-file footprint from `pg_ls_tmpdir()` (PostgreSQL 12+), labeled by `tablespace`: `pg_temp_files_current_bytes`, `pg_temp_files_current_count`, `pg_temp_files_oldest_age_seconds`. `pg_stat_database_temp_bytes` and the `pg_stat_statements` temp counters are *cumulative* and only update when a statement finishes, so a query that is still spilling is invisible to them — these gauges show what is on disk right now and are what catches a runaway sort before it fills the volume. Requires `pg_monitor` (or superuser); degrades to a warn-once no-op without it. Fixed low cardinality; reads only the shared pool. See the [temp-pressure diagnostics](docs/diagnosing-database-pressure.md#9-temporary-file-disk-pressure).
* `--collector.replication` [replication](src/collectors/replication/mod.rs) - Standby lag, `pg_stat_replication`, and replication-slot state: `pg_replication_slots_wal_status` shows slots that lost their WAL, `pg_replication_slots_pg_wal_lsn_diff` the WAL a slot keeps on disk ([alerts](docs/diagnosing-database-pressure.md#8-session-churn-checksum-failures-and-logical-slot-spill)). Also exposes logical-slot spill/stream stats from `pg_stat_replication_slots` (`pg_stat_replication_slots_spill_bytes_total`, `_stream_bytes_total`, `_total_bytes_total`, ...; PostgreSQL 14+) to see when logical decoding spills large transactions to disk.
* `--collector.index` [index](src/collectors/index/mod.rs) - Per-database index usage from `pg_stat_user_indexes` plus index block-I/O from `pg_statio_user_indexes` (`pg_index_idx_blks_hit_total` / `pg_index_idx_blks_read_total`).
* `--collector.sequences` [sequences](src/collectors/sequences/README.md) - Sequence-exhaustion early warning from `pg_sequences` (PostgreSQL 10+): `pg_sequence_used_ratio{schemaname,sequencename,datname,cycle}` warns before an `int4` primary-key sequence overflows, in either direction. Multi-database; only exports sequences at or above `--sequences.min-ratio` (default `0.5`), so a healthy database exports no ratio. `pg_sequences_unreadable{datname}` counts the sequences the role cannot read and that are therefore not measured.
* `--collector.statements` [statements](src/collectors/statements/README.md) - Query performance metrics from `pg_stat_statements` (see [detailed guide](src/collectors/statements/README.md))
* `--collector.tls` [tls](src/collectors/tls/mod.rs) - SSL/TLS certificate monitoring and connection encryption stats (PostgreSQL 14+)
* `--collector.exporter` [exporter](src/collectors/exporter/mod.rs) - Exporter self-monitoring (process metrics, scrape performance, cardinality tracking)
* `--collector.system` [system](src/collectors/system/README.md) - **Host** CPU and memory for the machine running the exporter (Linux/FreeBSD): node_exporter-style **per-core** `pg_system_cpu_seconds_total{cpu,mode}` counters, `pg_system_load1/5/15`, and `pg_system_memory_*`/`pg_system_swap_*` byte gauges, plus a `postgres*` process-group aggregate (`pg_system_process_group_cpu_seconds_total`, `pg_system_process_group_memory_bytes` — private RSS by default, PSS via `--system.process-memory=pss` — and `pg_system_process_group_count`, all labeled `group="postgres"`) that answers "is PostgreSQL itself eating the box, or a noisy neighbour?". Reads only the OS (`/proc/stat`, sysctls, `sysinfo`) — **no** database queries or connections. CPU cardinality is bounded per host (modes × cores) and does not scale with database count. Enable only when the exporter is **co-located** with PostgreSQL; do **not** enable it for managed services like RDS/Aurora (the numbers would describe the exporter's host, not the DB server).

You can enable `--collector.<name>` or disable `--no-collector.<name>` For example,
to disable the `vacuum` collector:

    pg_exporter --dsn postgresql:///postgres?host=/var/run/postgresql&user=postgres_exporter --no-collector.vacuum

Collector-specific runtime options use the `<collector>.<option>` long-flag format. For example,
to reduce `pg_stat_statements` cardinality and scrape cost:

    pg_exporter --collector.statements --statements.top-n 10

The `statements` collector defaults to `--statements.top-n 25` if not specified. You can also use
`PG_EXPORTER_STATEMENTS_TOP_N`.

The `sequences` collector defaults to `--sequences.min-ratio 0.5` (export only sequences that
have handed out at least this share of their values; `last_value / max_value` for a default sequence). You can also use `PG_EXPORTER_SEQUENCES_MIN_RATIO`.

The `system` collector emits node_exporter-style per-core CPU counters
(`pg_system_cpu_seconds_total{cpu,mode}`); aggregate host utilization is derived in PromQL
(`sum without(cpu) ...`), so there is no flag to configure. Its cardinality is bounded per host
(modes × cores) and does not grow with the number of databases. It also aggregates the host CPU
and memory of all `postgres*` processes into a fixed `group="postgres"` series (no per-PID label);
on Linux the memory figure is private resident memory (`resident − shared` from
`/proc/<pid>/statm`) by default, so `shared_buffers` is excluded instead of being charged once
per backend. Pass
`--system.process-memory=pss` to report PSS instead (shared pages divided proportionally,
requires running as `postgres`/root) — but note PSS reads `/proc/<pid>/smaps_rollup`, which forces a
full page-table walk per process and took 13.9 s per scrape on a 253-backend production primary.

### Connection budget for multi-database collectors

Each active client-side scrape opens at most:

    peak connections = shared pool (3) + max-db-concurrency (N)   # default: 3 + 2 = 5

* **Shared pool — fixed at `3`.** Used for the default database and cluster-wide views
  (`pg_stat_activity`, `pg_locks`, replication, `pg_stat_database`, ...). It is lazy (zero
  connections until the first scrape), and idle connections are dropped after a two-minute
  maximum lifetime.
* **`--collectors.max-db-concurrency` — `N`, default `2`.** The multi-database collectors
  (`stat`, `index`, `bloat`, `sequences`) must open one connection *per non-default database* they query,
  because a PostgreSQL connection is tied to a single database. `N` is a global cap on how many
  of those run at the same time across all collectors. Each such connection is **ephemeral** —
  closed gracefully when its query finishes, with its slot held until shutdown completes.
  When more databases need scanning than there are free slots, the extra ones wait for a slot
  instead of opening more connections.

Because `N` is a hard cap, that per-scrape peak does **not** grow with the number of databases
— 100 or 10,000 databases both peak at `3 + N`. This is what keeps the exporter safe on
connection-limited instances such as AWS RDS. The timeout overlap caveat below applies to
server backends that have not finished cancellation.

| `max-db-concurrency` (`N`) | per-scrape client peak (`3 + N`) | suggested role `CONNECTION LIMIT` |
| --- | --- | --- |
| `1` | `4` | `5` |
| **`2` (default)** | **`5`** | **`5`** (exact cap) or `8` (with headroom) |
| `5` | `8` | `10` |

`N` accepts values from `1` through `16`. Lower values are gentler on connection limits;
higher values make scrapes faster on clusters with many databases at the cost of more
concurrent connections. Set it with the flag or `PG_EXPORTER_MAX_DB_CONCURRENCY`:

    pg_exporter --collector.stat --collectors.max-db-concurrency 4

**Sizing the role `CONNECTION LIMIT`.** PostgreSQL rejects any login over a role's limit
immediately with SQLSTATE `53300` (it does not queue and waits for nothing). Set the limit to
**at least `3 + N`**:

* Use **exactly `3 + N`** (i.e. `5` with the default) to make the role limit a hard backstop
  that can never exceed the exporter's own budget — this is what the
  [role example](#security-best-practices) above does.
* Add a few spare slots (e.g. **`8`**) if the same role is also used for interactive `psql`
  sessions, or if several exporter processes share one role. Processes sharing a role share
  its limit and can reject each other's logins even while each stays within its own budget.

**Scrape timeouts can temporarily multiply the observed footprint.** When a scrape exceeds
`--scrape.timeout-ms`, the exporter aborts it: in-flight queries are cancelled and their
connections closed, but the server-side backends take a moment to finish cancelling. A
follow-up scrape may start while that teardown is still visible in `pg_stat_activity`, so
the exporter's *observed* backend count will normally reach about **2 × (3 + N)** (the
aborted scrape's connections plus the new scrape's). This is an operational estimate, not a
hard server-side bound: client permits are released when their futures are dropped, so several
generations of PostgreSQL backends can remain visible if cancellation itself stalls. The new
client-side wave is still capped at `3 + N`, and ordinary cancellation self-heals. A role limit
is the hard backstop: exactly `3 + N` may reject a few new connections with SQLSTATE `53300`
during an abort burst, while `2 × (3 + N)` tolerates the usual one-old/one-new overlap but still
caps pathological multi-generation overlap.

Either way, keep enough cluster-wide `max_connections` headroom; the role limit is a
backstop, not a substitute for the exporter's own concurrency bound. If monitoring must
continue when ordinary slots are exhausted, see
[Connection exhaustion and reserved monitoring slots](#connection-exhaustion-and-reserved-monitoring-slots).

For local observability testing on a plain host with Podman or Docker:

    just postgres         # starts local PostgreSQL on 127.0.0.1:5432
    just watch            # runs the exporter in the foreground, with all collectors

In a second terminal on the VM:

    just restart-metrics  # starts the bundled Prometheus and Grafana stack

For a test workload on the local database:

    just exercise-collectors --duration 120 --scale 100 --clients 10

On a plain VM, Prometheus scrapes the host exporter at
`host.containers.internal:9432`. With the exporter running, start Grafana on
any available host port, for example 8080:

```sh
just restart-metrics --port 8080
```

From your laptop, open
`http://<VM-IP>:8080/d/pg_exporter_monitoring/postgresql-monitoring-dashboard`.
The default bind publishes on all VM interfaces. Allow TCP 8080 from your
laptop or trusted network. The development stack enables anonymous Grafana
admin. Grafana defaults to port 3000 and Prometheus to 9090. Use
`--prometheus-port 19090` if you need a different Prometheus host port.

For loopback-only access, set `PG_EXPORTER_METRICS_BIND=127.0.0.1` when
starting the stack and forward the chosen Grafana port over SSH.

`just exercise-collectors` is the umbrella workflow. It sets up pgbench once, then
runs mixed read/write load, session churn, statements, locks, table/index I/O,
SLRU and sequence stimuli, CREATE INDEX and ANALYZE progress, manual VACUUM, and
real autovacuum plus autoanalyze. Features that require restart-time PostgreSQL
settings (prepared transactions and logical replication slots) are attempted and
reported as skipped when unavailable. The ANALYZE phase uses session-local
throttling so it remains active across at least one 10-second Prometheus scrape;
the database defaults are not changed.

Inside the **devcontainer**, prefer the on-demand compose stack instead, which
scrapes the exporter by service name (`app:9432`) and hot-reloads the dashboard:

    just watch           # in the app container (exporter on app:9432)
    just metrics-dev     # on the host: Grafana :3000 + Prometheus :9090
    just metrics-dev-stop

See [.devcontainer/README.md](.devcontainer/README.md#dashboards-prometheus--grafana--on-demand) for details (editing `grafana/dashboard.json` hot-reloads in Grafana within ~10s).

For long-running benchmark VM soak tests (Rust exporter only), use:

    ./scripts/benchmark/run-rust-soak.sh --hours 24

This first verifies recovery from a bounded lock fault and calibrates pgbench to
leave database CPU and scrape headroom. It then orchestrates a phased 24h
workload (statements, locks/activity, vacuum debt, autovacuum recovery, mixed
churn), deploys a dedicated Grafana soak dashboard, and uses Prometheus as the
sole continuous `/metrics` scraper. See
[scripts/benchmark/README.md](scripts/benchmark/README.md) for the acceptance
criteria and artifact workflow.

### Vacuum and bloat

With `--collector.stat`, `pg_stat_user_tables_bloat_ratio` is the estimated
fraction of rows awaiting vacuum. `pg_stat_user_tables_dead_tuple_size_bytes`
multiplies that fraction by table size. Use both to investigate vacuum lag.
Ordinary vacuum can clear the dead tuples while leaving free space in the file
for future writes.

Enable `--collector.bloat` for the Grafana **Repack Candidates by Estimated
Excess Bytes** panel. For each database, the collector reports up to
`--bloat.top-n` heaps and the same number of B-tree indexes, ranked by estimated
excess bytes after accounting for fillfactor. The panel shows the current top
10 of each across the selected databases, with estimated excess bytes and the
percentage of each relation’s main fork side by side.

#### Bloat refresh interval

With `--collector.bloat`, the first scrape after exporter startup computes the
estimates immediately. The default refresh interval is **900 seconds (15 minutes)**.
With Prometheus scraping every 10 seconds, each intervening scrape returns the
cached bloat metrics without running bloat SQL. The first scrape at least 900
seconds after the previous refresh finished runs the query again. If scraping
stops for an hour, the next scrape refreshes once. Other collectors keep their
usual cadence.

Set `--bloat.refresh-interval 300` for five minutes, or set
`PG_EXPORTER_BLOAT_REFRESH_INTERVAL=300`. Use `0` to query on every scrape.
Version 0.23.0 used the per-scrape behavior. After a repack, allow one refresh
interval plus the wait for the next scrape for the dashboard to reflect it.

A detected PostgreSQL outage clears the bloat cache. The first scrape after
recovery recomputes the estimates. If the entire refresh fails, the next scrape
retries. If only some databases fail, the collector publishes the successful
databases and omits the failed ones until the next refresh.

The collector checks helper availability in each included database on refresh.
It evaluates eligible relations before applying `--bloat.top-n`, so reducing
that limit primarily reduces exported series. On large catalogs, the query
can write temporary files.
Refreshing Grafana reads existing Prometheus samples. To measure query time and
temporary writes locally, run `just bench-bloat` or `just bench-bloat 3000`.

| Metrics | Coverage |
| --- | --- |
| `pg_table_bloat_bytes`, `pg_table_bloat_ratio` | Heap main fork, by database, schema and table. TOAST storage and indexes are excluded. |
| `pg_index_bloat_bytes`, `pg_index_bloat_ratio` | B-tree main fork, with an additional `indexrelname` label. |
| `pg_bloat_relations_skipped` | Number of candidates omitted before ranking, by database, `kind` (heap or index) and `reason`. |
| `pg_bloat_stats_source{datname,source}` | One series with value `1` per successfully scraped database. `source` is `helper` or `pg_stats`. |
| `pg_bloat_helper_version{datname}` | Version of the [bloat helper](#bloat-estimates-with-a-pg_monitor-only-role) installed in the database, `0` for a helper without a version marker. No series when no helper is installed. |

The **Relations Skipped by Bloat Estimation** panel shows four series per
successfully scraped database, including zeros. `missing_stats` means the
catalog lacks a tuple estimate or the required column statistics are unavailable
to the exporter role. A heap with a dropped column reports `dropped_column`
first. An index whose stored column type differs from its source reports
`unsupported_type` first. The counts apply to user heaps, populated heap materialized views and their
valid, ready, full B-tree indexes on plain columns. Temporary relations,
known zero-page relations and eligible candidates below the top-N cutoff do
not contribute to these counts.

Ratios range from 0 to 1. Estimates use catalog page and tuple counts, column
widths and null fractions. They need no extension or relation scan. Fresh
`ANALYZE` statistics improve the estimates. Tuple alignment, compression and
B-tree deduplication can affect accuracy. Expression and partial indexes,
temporary relations, and relations with insufficient statistics are omitted.
A heap with a dropped column is also omitted because older rows can still hold
its data. Eligible indexes on that table are estimated independently.

Confirm persistent excess and consider whether future writes will reuse the
space before scheduling a rewrite. Options for heap compaction include
`pg_repack`, PostgreSQL 19's `REPACK (CONCURRENTLY)`, and `VACUUM FULL` during a
maintenance window. An isolated bloated index can be rebuilt separately.
[PostgreSQL space recovery](https://www.postgresql.org/docs/current/routine-vacuuming.html#VACUUM-FOR-SPACE-RECOVERY) · [REPACK](https://www.postgresql.org/docs/19/sql-repack.html)

#### Heap coverage and privileges

With only `pg_monitor` and no helper, expect mostly fixed-width, non-null
index estimates. Heaps with nullable or variable-width columns usually lack
visible statistics and are skipped. Fixed-width columns can use catalog
definitions when their non-null constraint has been validated. Watch
`pg_bloat_relations_skipped{kind="heap",reason="missing_stats"}`.
[PostgreSQL `pg_stats` visibility](https://www.postgresql.org/docs/current/view-pg-stats.html)

| Setup | Coverage and trade-off |
| --- | --- |
| `pg_monitor` | Limited heap coverage. This grant gives no application table read access. |
| `pg_monitor` with the [bloat helper](#bloat-estimates-with-a-pg_monitor-only-role) | Wider coverage for analyzed relations outside RLS. Exposes widths and null fractions while keeping application data private. |
| `pg_monitor` plus `pg_read_all_data` (PostgreSQL 14+) | Makes statistics visible for eligible, analyzed tables where RLS is inactive for that role. Grants broad application data read access. |
| `pg_monitor` plus per-table `SELECT` | Improves coverage for selected tables where RLS is inactive for that role. Grants read access to those tables. |
| Superuser | Broadest visibility and unrestricted server privileges, including the ability to run commands on the database host. Unsuitable for a network-facing exporter. |

A parent’s RLS policy applies through the parent. Direct reads of a partition
use that partition’s own policies. Keep `pg_monitor` and use bloat estimates to triage rewrite candidates. Alert on
`pg_vacuum_database_freeze_age_pct_of_max`, `pg_vacuum_database_multixact_age_pct_of_max`
and `pg_xmin_horizon_age_xids` for vacuum health. If the `pgstattuple` extension is available, run
`pgstattuple_approx` on a specific heap before a rewrite.
For bloat alerts, combine sustained bytes and ratio thresholds. A small table
can have a high excess-space percentage with few bytes to recover.
[PostgreSQL predefined roles](https://www.postgresql.org/docs/14/predefined-roles.html) · [`pgstattuple_approx`](https://www.postgresql.org/docs/current/pgstattuple.html)

#### Bloat estimates with a `pg_monitor`-only role

Install the optional helper in each monitored database using PostgreSQL and
`psql` 14 or newer and a role with PostgreSQL superuser privileges. Some managed
services withhold superuser access. Run the script from this repository.

```sh
psql -X -v ON_ERROR_STOP=1 -d "$ADMIN_DSN" -f scripts/bloat-stats-helper.sql
```

The script creates the dedicated `pgexporter` schema and grants `pg_monitor`
schema usage and execution of `pgexporter.column_stats()`. A `pgexporter` schema
that already exists is reused only when a superuser owns it; otherwise the script
fails and changes nothing. The function runs as its superuser owner with a fixed search path
and returns schema, relation, and column names plus average widths and null
fractions. It exposes no application values, frequency lists, or histograms,
and grants no table read access. It omits statistics for all relations with
row-level security enabled and for their descendants. The collector still uses
any statistics the exporter could already read in `pg_stats` and can use
fixed-width, non-null definitions without statistics.
[PostgreSQL guidance for SECURITY DEFINER functions](https://www.postgresql.org/docs/current/sql-createfunction.html#SQL-CREATEFUNCTION-SECURITY)

The collector falls back to `pg_stats` independently in any database where the
helper is absent, the exporter lacks schema usage or execute permission, or the
helper does not return the columns this release reads.
`pg_bloat_stats_source` reports `helper` when the collector uses the helper to
supplement its estimates. To remove it, drop `pgexporter.column_stats()` and
then the empty `pgexporter` schema. Analyzing tables still determines the
freshness of estimates.

##### Upgrading the helper

Run the same script again, in each database, as a superuser. It replaces the
function in one transaction, sets its grants again, and can be run any number
of times, so deployment tooling can apply it on every release. If you built a
view or a function of your own on `pgexporter.column_stats()`, the script stops
without changing anything; drop that object first and create it again afterwards.

```sh
psql -X -v ON_ERROR_STOP=1 -d "$ADMIN_DSN" -f scripts/bloat-stats-helper.sql
```

The script records its version in the function's comment
(`pg_exporter bloat helper v1`), and the collector exports it per database:

```text
pg_bloat_helper_version{datname="app"} 1
```

There is no series for a database without a helper. A helper installed by the
script of release 0.24.0 has no marker and reports `0`; it returns the same
columns and keeps working. The script in this repository installs version `1`.
When a release changes the helper, its changelog says so and names the new
version. What decides whether an installed helper is used is the columns it
returns, not its version: one that returns what the release reads keeps being
used. One that does not is left alone, the database reports
`pg_bloat_stats_source{source="pg_stats"}` and keeps the estimates `pg_stats`
allows, and the exporter logs a warning, until the script has been run again.
A helper that fails for another reason, such as a statement timeout, is still an
error for that database. To find databases whose installed helper is not being
used:

```promql
pg_bloat_helper_version
  and on(job, instance, datname) pg_bloat_stats_source{source="pg_stats"}
```

A helper that returns more columns than a release reads is still used, so the
helper can be upgraded before the exporter. The columns have to be declared the
way the script declares them, as `RETURNS TABLE` or `OUT` columns.

### Enabled by default

This collectors are enabled by default:

* `default`
* `activity`
* `vacuum`


## Scrape Behavior

`pg_exporter` keeps `/metrics` scrapeable across plain PostgreSQL outages, while failing
visibly when the current collector data cannot be trusted:

* **Exporter unavailable** - Prometheus cannot scrape the HTTP endpoint and records its own
  target-level `up` metric as `0`; no `pg_up` sample is received.
* **PostgreSQL unavailable to the exporter** - This includes a stopped server, network or
  authentication failure, and exhausted connection slots. `/metrics` returns `200` with
  `pg_up 0` and `pg_exporter_build_info` only, so Prometheus records target-level `up 1` while
  `pg_up` is `0`.
* **Successful database scrapes** - `/metrics` returns `200` with `pg_up 1` after the current
  collector scrape completes.
* **Failed collector scrapes** - concurrent scrapes, collector/query failures, and encoding failures return `503`; whole-scrape timeouts return `504`.
* **No stale collector metrics** - failed collector scrapes return an error body, and database-down scrapes filter out any previous collector snapshot.

## Health endpoints and Kubernetes probes

| Endpoint | Checks | Answers |
| --- | --- | --- |
| `/livez` | The HTTP server and the runtime respond. It does not connect to PostgreSQL. | `200` |
| `/health` | The above, plus a connection to PostgreSQL and a ping. | `200`, or `503` when PostgreSQL cannot be reached within `--health.timeout-ms` |

`/health` gives PostgreSQL `--health.timeout-ms` / `PG_EXPORTER_HEALTH_TIMEOUT_MS`
(default `750` ms) and then answers `503`. The deadline covers getting a connection from
the shared pool, opening one when none is idle, and the ping. It is the time the check
waits for the database, not a promise about the HTTP response, which leaves a few
milliseconds later and later still on a loaded machine. The default stays below one
second so that the answer normally arrives inside a Kubernetes probe that sets no
`timeoutSeconds` (1 s): the kubelet then records the `503`, not a probe timeout. A `503`
also means that PostgreSQL answered the ping with an error, or that scrapes kept all
three pool connections busy for the whole deadline. If PostgreSQL is far away, or the
pool is often busy that long, raise the value and set the probe's `timeoutSeconds` above
it.

Getting a connection is bounded by `--scrape.connect-timeout-ms` as well, and the earlier
of the two ends the wait; the ping has what is left of the health deadline. A
`--health.timeout-ms` above the connect timeout therefore does not make `/health` wait
longer for a connection, but it does give a slow ping more time.

Use `/livez` for a liveness probe and `/health` for a readiness probe. A liveness probe on
`/health` restarts the exporter during every database outage, and a restart cannot repair
the database. It also loses the signal of the outage: the running exporter keeps answering
`/metrics` with `pg_up 0`, a restarting one fails the scrape itself. Do not probe `/metrics`
either; every probe would run a full scrape.

The image is distroless and has no shell, so `exec` probes cannot be used. A minimal
Deployment with both probes, a non-root user and a read-only root filesystem:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: pg-exporter
spec:
  replicas: 1
  selector:
    matchLabels:
      app: pg-exporter
  template:
    metadata:
      labels:
        app: pg-exporter
    spec:
      securityContext:
        runAsNonRoot: true
        seccompProfile:
          type: RuntimeDefault
      containers:
        - name: pg-exporter
          image: ghcr.io/nbari/pg_exporter:latest
          env:
            - name: PG_EXPORTER_DSN
              valueFrom:
                secretKeyRef:
                  name: pg-exporter
                  key: dsn
          ports:
            - name: metrics
              containerPort: 9432
          livenessProbe:
            httpGet:
              path: /livez
              port: metrics
          readinessProbe:
            httpGet:
              path: /health
              port: metrics
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop: ["ALL"]
```

While PostgreSQL is down the pod is not ready, and the exporter should still be scraped
so that `pg_up 0` is recorded. Let Prometheus scrape the pod's own address: its Kubernetes
service discovery also lists targets that are not ready and only labels them
(`__meta_kubernetes_pod_ready` with `role: pod`, `__meta_kubernetes_endpoint_ready` with
`role: endpoints`, `__meta_kubernetes_endpointslice_endpoint_conditions_ready` with
`role: endpointslice`), so check that your relabeling does not drop them. A scrape sent
to the Service's cluster IP does not reach a pod that is not ready, unless the Service
sets `publishNotReadyAddresses`.

### Known limitation: a PostgreSQL that stops answering can hold the pool's connections

The exporter keeps at most three connections in its shared pool. When one is handed back
after a scrape or a successful health check, the database library (SQLx) pings the
server before it takes the connection back, and that ping has no time limit
([launchbadge/sqlx#4349](https://github.com/launchbadge/sqlx/issues/4349)). If PostgreSQL
has stopped answering without closing its connections (a frozen backend, a firewall that
drops the flow, a host that lost power), a connection handed back then keeps its place
in the pool for as long as its ping waits:

- An answer ends the wait and the connection is reused.
- An error or a closed connection ends it too: the connection is dropped and its place
  is free.
- When nothing acknowledges the ping's packets, the operating system reports an error
  after its retransmissions, about 15 minutes at the earliest with Linux defaults
  (`net.ipv4.tcp_retries2`).
- While the host still acknowledges packets but PostgreSQL does not answer, nothing
  ends the wait.

With all three places taken the exporter cannot get a connection, even if new
connections to PostgreSQL would work again: `/health` answers `503`, and `/metrics`
reports `pg_up 0`, or answers `503` while another scrape is still waiting. Restarting
the exporter clears it.

A `/health` check that got a connection and then failed is not affected: that
connection is closed, not handed back.
The exporter does not work around the rest and waits for the fix in SQLx;
[#61](https://github.com/nbari/pg_exporter/issues/61) tracks it.

## Systemd Boot Ordering

For systemd deployments, ensure exporter startup is ordered after PostgreSQL to avoid early boot races:

```ini
[Unit]
After=network-online.target postgresql.service
Wants=network-online.target
```

If your distribution uses a versioned unit name (for example `postgresql-16.service`), replace `postgresql.service` accordingly.

## Project layout

The project is structured as follows:

```
├── bin
├── cli
├── collectors
├── exporter
└── lib.rs
```

All the collectors are located in the `collectors` directory. Each collector is
in its own subdirectory, making it easy to manage and extend.

```
collectors
├── activity
│   ├── connections.rs
│   ├── mod.rs
│   └── wait.rs
├── config.rs
├── database
│   ├── catalog.rs
│   ├── mod.rs
│   ├── README.md
│   └── stats.rs
├── default
│   ├── mod.rs
│   ├── postmaster.rs
│   ├── settings.rs
│   └── version.rs
├── locks
│   ├── mod.rs
│   └── relations.rs
├── mod.rs <-- main file to register collectors
├── register_macro.rs
├── registry.rs
├── stat
│   ├── mod.rs
│   └── user_tables.rs
├── util.rs
└── vacuum
    ├── mod.rs
    ├── progress.rs
    └── stats.rs
```


In `mod.rs` file inside the `collectors` directory, you can see how each
collector is registered. This modular approach allows for easy addition or
removal of collectors as needed.

Each collector can then be extended with more specific metrics. For example,
the `vacuum` collector has two files: `progress.rs` and `stats.rs`, this allows
for better organization and separation of concerns within the collector and
better testability. (or that is the plan).

## Dev Container (sshpod)

On a host where you cannot install packages (Fedora Atomic and similar), the repo
ships a compose-based [Dev Container](https://containers.dev) under
[`.devcontainer/`](.devcontainer/), run with [sshpod](https://www.sshpod.com). It
bundles the Rust toolchain and a PostgreSQL service (with `pg_stat_statements`
preloaded), so `just test` works with nothing on the host but rootless Podman, a
Compose backend and sshpod, locally or on a remote VM.

```bash
scripts/dev-up                                          # start app + postgres
scripts/dev-ssh                                         # shell in as vscode
just test                                               # runs against the postgres service
```

On a machine with the Rust toolchain installed, work in the checkout directly; see
[CONTRIBUTING.md](CONTRIBUTING.md). See
[`.devcontainer/README.md`](.devcontainer/README.md) for the workspace details.

## Testing

The project includes unit tests for each collector and integration tests for the
exporter as a whole. You can run the tests using:

    just test

> need just installed, see [just](https://github.com/casey/just)

For direct checks, these commands are also part of the normal validation flow:

    cargo fmt --all -- --check
    just clippy

`just test` and CI validate both default and telemetry-enabled builds.

## Optional OpenTelemetry tracing

OpenTelemetry/OTLP support is a **default-off Cargo feature**. Standard release
binaries, packages, and container images omit it. Prometheus metrics, local logs
(`RUST_LOG` / `-v`), request spans, and `x-request-id` correlation remain available
in every build; the collector and database-connection behavior is unchanged.

| Build | Endpoint configured | Behavior |
| --- | --- | --- |
| Default | No | Local logging only |
| Default | Yes | Local logging only; startup warning that OTEL configuration is ignored |
| `--features telemetry` | No | Local logging only; no exporter is started |
| `--features telemetry` | Yes | Local logging plus OTLP/gRPC traces, incoming trace context, and `x-trace-id` responses for active traces |

Build from source when you need distributed traces:

```sh
cargo build --release --features telemetry
./target/release/pg_exporter --version  # reports telemetry: enabled
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317 \
  ./target/release/pg_exporter -v
```

Set `PG_EXPORTER_DSN` as usual. Use `-v` (info), `-vv` (debug), `-vvv` (trace), or
`RUST_LOG` to enable the spans you need; the default error filter is too restrictive
for request traces. Only OTLP/gRPC is supported. Optional
`OTEL_EXPORTER_OTLP_HEADERS` supplies comma-separated `key=value` authentication
metadata; HTTPS uses native certificate roots.

A default build warns once on stderr when `OTEL_EXPORTER_OTLP_ENDPOINT` is set,
even with `RUST_LOG=off`. It never prints the endpoint or authentication values.
Remove the unused endpoint setting or build with `--features telemetry`.

For local development, use `just postgres` on the host or the PostgreSQL service
of the sshpod workspace, then start Jaeger with `just jaeger`. Point the endpoint at that Jaeger
instance and run `just watch telemetry` (or
`cargo watch -x 'run --features telemetry -- --collector.vacuum -vv'`). Open
Jaeger at http://localhost:16686 and select `pg_exporter`. When running inside
the sshpod workspace, the endpoint must be reachable from the container; its
`localhost` is not the host running Jaeger.

For a custom telemetry-enabled image:

```sh
podman build -f Containerfile --build-arg CARGO_FEATURES=telemetry -t pg-exporter:telemetry .
```

Rebuild without `--features telemetry` for a minimal binary. Setting OTEL
variables cannot enable tracing in a binary that was built without it. Removing
the optional stack reduces dependencies and binary size; it does not remove SQL
work, so a large scrape-speed improvement is not guaranteed.

A local x86_64 GNU/Linux release comparison (Rust 1.98.1, fat LTO, stripped)
measured **7.65 MiB by default versus 9.55 MiB with telemetry: 19.8% smaller**,
with 34 fewer normal dependency packages. Paired local scrapes showed no clear
speed improvement. See [the measurement notes](CONTRIBUTING.md#telemetry-footprint)
for the setup and limitations.

## 🤝 Contributing

We welcome contributions of all kinds.

1. **Read the [Agent & Contributor Contract](AGENTS.md)**. It contains repository-specific rules for AI and human contributors, including testing, safety, and release-flow expectations.
2. **Read the [Development Guide](CONTRIBUTING.md)**. It covers local PostgreSQL setup, test workflows, and safe collector patterns.
3. **Run tests**: `just test` runs the standard validation flow for this crate.
4. **Formatting**: run `cargo fmt --all -- --check`.
5. **Linting**: run `just clippy` before submitting changes.
6. **Check recent release notes** in [CHANGELOG.md](CHANGELOG.md) so documentation and release notes stay aligned.

Related docs:

- [AGENTS.md](AGENTS.md)
- [CONTRIBUTING.md](CONTRIBUTING.md)
- [CHANGELOG.md](CHANGELOG.md)
- [tests/TESTING.md](tests/TESTING.md)

## Feedback

This project is a work in progress. Your feedback, suggestions, and
contributions are always welcome!
