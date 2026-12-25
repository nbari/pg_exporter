# Testing Guide

This document describes the testing strategy for pg_exporter to prevent production issues.

## Testing Philosophy

All collectors MUST be tested with:
1. **Extension/Feature availability tests** - Handle missing extensions gracefully
2. **Edge case tests** - NULL values, empty results, utility statements
3. **Type compatibility tests** - Ensure SQL types match Rust types
4. **Realistic workload tests** - Test with actual data and queries

## Running Tests

### Local Testing

```bash
# Set up PostgreSQL with pg_stat_statements
export PG_EXPORTER_DSN="postgresql://postgres:postgres@localhost:5432/postgres"

# Enable pg_stat_statements in postgresql.conf:
# shared_preload_libraries = 'pg_stat_statements'

# Then in psql:
# CREATE EXTENSION pg_stat_statements;

# Run all tests in both feature configurations
cargo test --locked
cargo test --locked --features telemetry

# Run specific collector tests
cargo test --test collectors_tests statements

# Run with output
cargo test -- --nocapture
```

For rootless Podman with `testcontainers`, export:

```bash
export DOCKER_HOST="unix:///run/user/$UID/podman/podman.sock"
```

Testcontainers-based tests (e.g. `tests/connection_budget.rs`) prefer spinning up
their own disposable PostgreSQL container. When no container runtime socket is
available (for example inside the compose devcontainer, which has no podman/docker
but already runs a local `postgres` sidecar), they fall back to the server from
`PG_EXPORTER_DSN` and clean up every object they create (role, databases, grants).
With neither a runtime nor `PG_EXPORTER_DSN`, they skip — unless `CI=true` or
`PG_EXPORTER_REQUIRE_TESTCONTAINERS=1`, which makes a missing runtime a failure.

### CI Testing

The CI pipeline automatically:
- Tests against PostgreSQL 14, 15, 16, 17, 18, and 19
- Installs and configures pg_stat_statements extension
- Runs all integration tests
- Checks both default and telemetry-enabled builds, and guards the default
  binary's normal dependency tree against OpenTelemetry/tonic dependencies

## Writing Collector Tests

When adding a new collector, you MUST include these test categories:

### 1. Registration Test
```rust
#[tokio::test]
async fn test_collector_registers_without_error() -> Result<()> {
    let collector = MyCollector::new();
    let registry = Registry::new();
    collector.register_metrics(&registry)?;
    Ok(())
}
```

### 2. Extension/Feature Availability Test
```rust
#[tokio::test]
async fn test_collector_handles_missing_extension() -> Result<()> {
    let pool = common::create_test_pool().await?;
    let collector = MyCollector::new();
    let registry = Registry::new();
    
    collector.register_metrics(&registry)?;
    let result = collector.collect(&pool).await;
    
    // Should not panic
    assert!(result.is_ok());
    Ok(())
}
```

### 3. Edge Case Tests

Test for common edge cases that cause panics:

```rust
#[tokio::test]
async fn test_collector_handles_null_values() -> Result<()> {
    // Test queries that may return NULL
    // Utility statements (VACUUM, ANALYZE)
    // Empty result sets
    // Zero values
}

#[tokio::test]
async fn test_collector_handles_type_mismatches() -> Result<()> {
    // Ensure SQL types (NUMERIC, BIGINT) match Rust types
    // Use explicit casts in SQL if needed: value::bigint
}
```

### 4. Realistic Workload Test
```rust
#[tokio::test]
async fn test_collector_with_realistic_data() -> Result<()> {
    // Create test data
    // Generate realistic workload
    // Verify metrics are collected correctly
}
```

## Common Pitfalls and Solutions

**Detailed code examples with inline comments are in `src/collectors/statements/pg_statements.rs`.**

### 1. Type Mismatches (CRITICAL)

**Problem:** PostgreSQL NUMERIC type doesn't match Rust i64/f64  
**Solution:** Always cast in SQL: `SELECT column::bigint FROM table`

### 2. NULL Values (CRITICAL)

**Problem:** Using `row.get()` panics on NULL  
**Solution:** Use `row.try_get()` with fallbacks (see code examples)

### 3. Missing Extensions

**Problem:** Assuming extensions are installed  
**Solution:** Check with `fetch_optional()` and handle gracefully

### 4. Division by Zero

**Problem:** Dividing without checking denominator  
**Solution:** Check `if total > 0` before division

**See `src/collectors/statements/pg_statements.rs` for production examples of all these patterns.**

## Dashboard Contract Tests

`grafana/dashboard.json` is validated by [tests/dashboard.rs](dashboard.rs), which runs
as part of `cargo test` (and therefore `just test` and CI). A panel is only as good as
the metric it queries: a renamed metric leaves the JSON valid and the panel empty, so
these tests tie every panel query back to a metric the exporter actually produces.

| Test | Needs a database | What it catches |
| --- | --- | --- |
| `dashboard_defaults_to_a_selectable_one_minute_refresh` | no | an import default incompatible with Grafana instances requiring a one-minute refresh, or a missing picker option |
| `state_timelines_show_their_value_mappings` | no | a state timeline whose color mode ignores its value mappings, so that a bad state looks good |
| `dashboard_never_clamps_a_rate_to_one_per_second` | no | an average or ratio that is wrong on a quiet server |
| `dashboard_metrics_are_declared_in_source` | no | a panel querying a metric name that exists nowhere in `src/` (typos, renames) |
| `dashboard_metrics_are_exported_by_collectors` | yes | a metric that exists as a string in the source but never actually reaches `/metrics` |
| `conditional_metrics_are_still_referenced_by_the_dashboard` | no | stale `CONDITIONAL_METRICS` entries that would mask a real regression |
| `temp_disk_pressure_row_metrics_are_exported` | yes | the Temp Disk Pressure row spans four collectors; pins which ones it needs |
| `temp_safeguard_settings_keep_their_sentinels` | yes | `-1` ("unlimited"/"disabled") being scaled to `-1024` by the kB-to-bytes conversion |

Metric names are extracted from every `targets[].expr`, with label matchers stripped
first so a regex label *value* is never mistaken for a metric name.

`dashboard_metrics_are_exported_by_collectors` **seeds its own fixtures** before scraping
(`seed_scrape_fixtures`): a small table with insert/update/delete/index-scan/`ANALYZE`
activity, a sequence pushed past `--sequences.min-ratio`, and a physical replication slot
that reserves WAL. Without them the scrape is
correctly silent — `pg_stat_user_tables` has no rows on a database with no user tables,
and the `sequences` collector deliberately exports nothing below the ratio. That is what
made this test pass on a lived-in development database and fail on every clean CI
container. Only the *presence* of a series is asserted, not its value, so one seeded table
is enough for all 22 `pg_stat_user_tables_*` families. The fixtures are dropped even when
the scrape fails, so a failure cannot pollute the shared database.

### Adding a panel

If a new panel queries a metric that a local single-node instance cannot produce, the
live test will fail. Pick the mechanism that matches *why* it is absent:

| Situation | Where it goes |
| --- | --- |
| Needs workload state (a table, rows, an advanced sequence) | seed it in `seed_scrape_fixtures` |
| Only exists from a newer PostgreSQL | `VERSION_GATED_PREFIXES`, with a minimum `server_version_num` |
| Genuinely cannot be created here (replica, blocked session, in-flight `VACUUM`, TLS clients, co-located host) | `CONDITIONAL_METRICS`, **with a reason** |

`CONDITIONAL_METRICS` is a flat list, so it cannot express "absent on 14/15, required on
16+" — putting a version-gated metric there would stop the live check from verifying it on
the versions that *do* have it. `VERSION_GATED_PREFIXES` is enforced in both directions:
skipped below the minimum, and required above it.

Verify a change against a **clean** database, not your development one, or you will
reproduce exactly the false green this test exists to prevent:

```sh
podman run -d --name pgclean -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=postgres \
  -e POSTGRES_DB=postgres -p 55416:5432 postgres:16 \
  -c shared_preload_libraries=pg_stat_statements
podman exec pgclean psql -U postgres -c 'CREATE EXTENSION pg_stat_statements'
PG_EXPORTER_DSN=postgresql://postgres:postgres@localhost:55416/postgres cargo test --test dashboard
```

`scripts/validate-dashboard.sh` (`just validate-dashboard`) remains as a quick manual
check. It also verifies JSON validity, the `job`/`instance`/`database` template
variables, and job-filter coverage, which the Rust tests do not.

## Server Version Refresh Regression

`tests/server_version_refresh.rs` also runs in its own process. It seeds the process-wide
server-version cache with another major release's version, as an exporter holds after the
server behind it was upgraded, and requires a scrape with `stat_io` enabled to succeed and
to replace the cached value. Seeding a wrong version would race the version-gated
collectors of any test sharing the process.

## Bloat regression

`cargo test --test bloat` creates an isolated database and scrapes it through the
normal collector registry. The fixture removes rows throughout a heap and a
B-tree, vacuums them, then compacts the table. It checks the dead-tuple fraction,
both excess-space estimates, fillfactor, ranking, and series retirement. Other
fixtures verify column visibility under `pg_monitor`, skip counts before ranking,
and recovery after statistics or privileges change. These fixtures use a zero
refresh interval to observe each change immediately. A separate regression uses
a closed pool and simulated 10-second scrapes to check cache hits, expiry, reset
and retry. Registry tests cover immediate refresh after server recovery and a
partial database failure with a custom interval, including the first scrape after
a long gap.

The helper fixtures install `scripts/bloat-stats-helper.sql` in disposable
databases. They check improved heap and index coverage under `pg_monitor`,
compaction, fallback when the helper is missing or execution is revoked,
row-level security exclusions including inherited relations, and the function's
privileges and result shape. They also run the script again over the helper of
release 0.24.0 (`tests/support/bloat-stats-helper-0.24.0.sql`) and over itself,
check that a schema owned by another role is refused, and check the `pg_stats`
fallback for a helper with other columns and for each SQLSTATE a helper replaced
between the probe and the query can produce.
A separate test verifies that `pg_read_all_data` exposes `pg_stats` for analyzed
non-RLS tables and leaves RLS-protected statistics hidden.

Run `just validate-all` for both Rust feature configurations and dashboard
validation. To measure the catalog query separately, run `just bench-bloat`
(300 heaps) or `just bench-bloat 3000`. With PostgreSQL running locally, the
benchmark creates and removes a disposable database, with two B-tree indexes
and 40 rows per heap. It reports median execution time and maximum temporary
blocks written across five warm runs as both `postgres` and `pg_monitor`.
Inside the sshpod workspace, use `PG_HOST=postgres just bench-bloat`. Fixture creation,
connection setup, and Prometheus/Grafana timings are outside the measurement.

## Index and Permit Timing Regressions

The connection tests check that a database dropped after discovery is skipped,
while a database refusing connections still reports its PostgreSQL error.
The index snapshot tests verify that a dropped database cannot mask failures
in every remaining database.

`tests/index_scrape.rs` runs in its own process so configuration in process-wide cells does
not race unrelated tests. It compares all ten index metrics against the frozen pre-merge SQL
in `tests/collectors/index/reference.sql`, checks exactly one session and one healthy query
per non-default database, and exercises permissions, retirement, and top-level timing labels.
The workload must actually produce scans and invalid indexes before assertions run.

CI runs it at both connection limits on every PostgreSQL matrix version. To repeat in the
sshpod workspace:

```sh
PG_EXPORTER_TEST_DB_CONCURRENCY=1 cargo test --test index_scrape
PG_EXPORTER_TEST_DB_CONCURRENCY=2 cargo test --test index_scrape
```

Use the compose `PG_EXPORTER_DSN` inside the workspace; on the host explicitly set the local test
DSN as above. Permit timing unit tests use a paused clock and controlled semaphore admission
to verify attribution, concurrent waits, cancellation, and release without timing thresholds.
The dashboard fixture also creates a non-default database so permit metrics are tested on a
clean PostgreSQL instance, not only on a populated developer cluster.

## TLS Connection Teardown Regression

`tests/tls_connection_teardown.rs` runs the actual exporter binary against an isolated
TLS 1.3 PostgreSQL container with a freshly generated certificate and two populated databases.
It checks index, table, and sequence metrics, then exercises permission-denied queries.
Before checking for connection-reset/EOF log noise, it waits for PostgreSQL disconnection
records and verifies that no secondary-database exporter sessions remain.
On Unix it then verifies that shared-pool sessions are still live, sends SIGTERM, requires
a successful process exit, and checks that every pooled TLS session disconnected without
reset/EOF noise. Forced termination remains the fallback for failed test cleanup only.

```sh
PG_EXPORTER_REQUIRE_TESTCONTAINERS=1 cargo test --locked --test tls_connection_teardown
```

Set `DOCKER_HOST` to your Docker/Podman socket if needed. CI requires the runtime and uses
`PG_EXPORTER_TEST_POSTGRES_TAG` to exercise its PostgreSQL version matrix. No existing
database or host certificate files are modified. Locally, the test skips only when no
runtime is available and it has not been explicitly required.

## TLS File Rotation Regression

`tests/tls_rotation.rs` runs the actual exporter binary with `sslmode=verify-full` and an
`sslrootcert` file against a PostgreSQL container that holds two certificate authorities.
First the CA file is overwritten with text that is not a certificate: the exporter must
report it and keep scraping over new connections. Then the server changes to the
certificate of the second authority and the exporter's sessions are closed; the exporter
must report `pg_up 0`, because its CA file still names the first authority. After the
file is replaced, scrapes must succeed again for the shared pool and for a per-database
connection, and `/health` must answer `200`, without a restart. The exporter compares the
files every ten seconds, so the test takes about half a minute.

```sh
PG_EXPORTER_REQUIRE_TESTCONTAINERS=1 cargo test --locked --test tls_rotation
```

It uses the same runtime and `PG_EXPORTER_TEST_POSTGRES_TAG` conventions as the teardown
test above. The certificates are generated inside the container; the CA file is written
to a temporary directory.

## Scrape Tracing Regressions

The registry unit test `spawned_scrape_preserves_request_spans_and_events` drives the
real scrape gate without a database. It checks span parentage and request fields on
events before and after a yield, including a collector error and a second request.
`tests/scrape_tracing.rs` exercises the real registry with `stat`, `sequences`, and
`index`, asserting query ancestry for both the default database and an isolated
fixture database reached through ephemeral connections.

Both tests use a scoped recording subscriber on a current-thread runtime: spawned
tasks see the subscriber without inheriting an entered span from the test. This
isolates span propagation from subscriber visibility and avoids a process-global
subscriber interfering with other tests. They require no OTLP service.

`blocking_sample_preserves_request_span` exercises the shared blocking helper
with subscriber visibility on both threads, but no span entered by the test on
the blocking thread. `detached_refresh_has_linked_root_without_retaining_request`
uses a closed lazy pool to force a background failure: it checks the causal link,
that the HTTP span closes before the task runs, and that query spans and failure
logs belong to the refresh root. `response_records_status_on_request_span` checks
the recorded status on successful, client-error, and server-error responses.

These tracing regression tests run in **both** feature configurations: local
request correlation must not depend on the optional OTLP exporter.

Run on the host against `localhost:5432`, or inside the sshpod workspace against its compose
PostgreSQL service:

```sh
cargo test --locked --lib
cargo test --locked --test scrape_tracing
```

When changing task instrumentation, remove each propagation wrapper individually
and confirm the corresponding regression fails before restoring it. A passing
test must observe the expected spans and events, not merely accept empty output.

## Telemetry Feature Tests

`tests/telemetry.rs` launches Cargo's actual binary for the selected feature set.
It checks the version capability marker, successful Prometheus scrapes, generated
and propagated request IDs, and correlated local logs. In each build it tests
with and without an OTLP endpoint: a remote `traceparent` becomes an `x-trace-id`
only when telemetry is both compiled in and configured. Default builds also
ignore malformed OTEL headers and warn once on stderr when an endpoint is set,
including at the default log level and with `RUST_LOG=off`, without leaking
credentials. No warning is emitted when the endpoint is absent or telemetry is
compiled in. No external collector is needed; the configured test endpoint is a
closed loopback port.

```sh
cargo test --locked --test telemetry
cargo test --locked --features telemetry --test telemetry
```

Use the local test database (the compose `postgres` service inside the sshpod workspace).
Binary integration tests must use `CARGO_BIN_EXE_pg_exporter`, not a nested
`cargo build`, which could silently replace the selected feature configuration.

## Test Coverage Requirements

Before merging:
- [ ] All new collectors have registration tests
- [ ] All new collectors have extension availability tests
- [ ] Edge cases (NULL, zero, empty) are tested
- [ ] Type conversions are tested with realistic data
- [ ] CI passes on all PostgreSQL versions
- [ ] New dashboard panels query metrics the exporter really exports (`cargo test --test dashboard`)

## Debugging Test Failures

```bash
# Run single test with output
cargo test test_name -- --nocapture

# Run with RUST_LOG for detailed tracing
RUST_LOG=debug cargo test test_name -- --nocapture

# Connect to test database to inspect state
psql $PG_EXPORTER_DSN

# Check pg_stat_statements data
SELECT * FROM pg_stat_statements LIMIT 5;

# Check extension installation
SELECT * FROM pg_extension;
```

## PostgreSQL Version Compatibility

`pg_exporter` supports PostgreSQL 14 and newer.

The test matrix currently covers PostgreSQL 14, 15, 16, 17, 18, and 19. Some features may vary across supported versions:

- `pg_stat_checkpointer` - Added in PostgreSQL 17
- Use explicit version guards only for features that vary across supported versions
- Always use COALESCE for nullable or version-specific columns when applicable:
  ```sql
  COALESCE(wal_bytes, 0)::bigint as wal_bytes
  ```

## When to Skip Tests

Tests should be skipped (not fail) when:
- Required extension is not installed
- PostgreSQL version doesn't support a feature within the supported PostgreSQL 14+ range
- Running in a restricted environment

```rust
if ext_check.is_none() {
    println!("Extension not available, skipping test");
    return Ok(());
}
```

## Continuous Improvement

After any production panic:
1. Add a test that reproduces the panic
2. Fix the code
3. Verify the test now passes
4. Update this guide with lessons learned

After any production scrape-safety issue:
1. Add an integration test that reproduces the database-side condition, such as a held lock
2. Verify plain PostgreSQL outages still return `200` with `pg_up 0`
3. Verify timeout or stale-data risks fail visibly (`503` or `504`) instead of returning stale `200` data
4. Assert the exporter connection footprint remains bounded while the condition is active
5. Keep `tests/collector_safety.rs` green so collectors cannot bypass the shared connection
   and timeout model
