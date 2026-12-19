# AGENTS.md

These guidelines are mandatory for contributors and for any AI coding agent
operating in this repository. The goal is to land changes safely, keep security
invariants intact, and keep the workspace consistent over time.

## Project Shape

- This repository is a single Rust crate, not a Cargo workspace.
- Prefer `cargo test` over `cargo test --workspace`.
- The main entrypoint is `pg_exporter`, a PostgreSQL metrics exporter written in Rust.

## First Steps

Before making non-trivial changes:

1. Read [CONTRIBUTING.md](CONTRIBUTING.md).
2. Read [tests/TESTING.md](tests/TESTING.md) if touching collectors or tests.
3. Check [.justfile](.justfile) for the supported local workflows.

## Where To Work

- **Default: directly in the checkout on the host.** When the host has the Rust
  toolchain, `just` and Podman, use the commands under "Local Commands" against
  PostgreSQL on `localhost:5432` (`just postgres`, `just test`).
- **Hosts that cannot install packages** (Fedora Atomic and similar, where only
  Podman is available): use the compose-based Dev Container in
  [.devcontainer/](.devcontainer/README.md), run with
  [sshpod](https://www.sshpod.com). Start or refresh it with `scripts/dev-up`, then
  enter it with `scripts/dev-ssh`. For non-interactive commands, use
  `scripts/dev-ssh '<command>'`, or
  `sshpod exec pg-exporter --provider local -- <command> [args...]`.
- Inside that workspace, run setup checks, Rust tests, and collector integration
  tests against its bundled `postgres` service (`postgres:5432`, with
  `pg_stat_statements` preloaded). Do not start a second PostgreSQL container
  for it.
- If you are already inside the workspace (`SSHPOD=true` is set there), do not try
  to start it again: run the commands in place.

## Local Commands

- Start local PostgreSQL: `just postgres`
- Verify the local test database: `./scripts/setup-local-test-db.sh`
- Run the standard local validation flow: `just test`
- Formatting is required: `cargo fmt --all -- --check`
- Clippy is required: `cargo clippy --all-targets --all-features`
- Run tests directly when the local DB is already ready:
  - `PG_EXPORTER_DSN="postgresql://postgres:postgres@localhost:5432/postgres" cargo test`

These are not advisory commands. A change is not ready for review if formatting,
Clippy, or tests fail locally.

## Test Database Rules

- Tests must run against local PostgreSQL: `localhost:5432` for the host workflow,
  or the compose `postgres:5432` service inside the sshpod workspace.
- Do not run the test suite against a remote `PG_EXPORTER_DSN`.
- The local PostgreSQL instance must have `pg_stat_statements` preloaded and the extension created.
- Rootless Podman is used in local workflows. Podman networking may invoke `pasta`; errors from `pasta` are container-networking failures, not Rust test failures by themselves.

## Coding Rules

- Do not introduce panics in production code.
- Prefer `row.try_get(...)` over `row.get(...)`.
- Cast PostgreSQL numeric values explicitly in SQL with `::bigint` or `::double precision`.
- Guard all divisions against zero.
- Handle missing extensions and version-specific features gracefully.
- Keep behavior resilient when PostgreSQL is unavailable. `pg_up` should reflect DB state without crashing the exporter.
- **Per-database connections must stay ephemeral.** The multi-database collectors (`stat`,
  `index`, `bloat`, `sequences`) query non-default databases via `util::open_db_connection`, which
  opens a connection per scrape query and closes it on drop. Do **not** reintroduce a
  per-database connection/pool cache: caching pins ~one persistent connection per database,
  so the exporter's connection footprint would grow with the database count and exhaust
  `max_connections` on large or connection-constrained clusters (e.g. AWS RDS). The footprint
  must stay bounded by `--collectors.max-db-concurrency`, not the number of databases. This
  invariant is locked by `tests/collectors/connection.rs`.

## Lint Contract

This repository treats lint failures as merge blockers.

- Rust warnings are denied.
- Clippy runs with `cargo clippy --all-targets --all-features`.
- The crate denies broad Clippy groups including `all`, `pedantic`, `correctness`, `suspicious`, `perf`, and `complexity`.
- The crate explicitly denies `unwrap_used`, `expect_used`, `panic`, `indexing_slicing`, and `await_holding_lock`.

Contributors and AI agents must assume the following:

- `unwrap()` is not acceptable in normal code.
- `expect()` is not acceptable in normal code.
- introducing `panic!()` in production paths is not acceptable.
- direct indexing and unchecked slicing should be avoided when they can panic.
- adding `#[allow(clippy::...)]` to bypass a lint is not an acceptable default fix.

If a PR fails on Clippy, fix the code to satisfy the lint instead of weakening
the lint policy.

Tests may use narrowly-scoped allowances when there is a clear reason, but
production code should follow the lint contract strictly.

## Collector Changes

New or modified collectors should include:

1. Registration tests
2. Extension or feature availability tests
3. Edge-case coverage for NULL, empty results, utility statements, and zero values
4. Type compatibility coverage
5. Realistic workload coverage where applicable

### Module layout (mandatory)

Every collector is a **directory** under `src/collectors/<name>/`. `mod.rs` is only
the **entry point / umbrella**: it declares the sub-module(s), holds the
`<Name>Collector` that stores `subs: Vec<Arc<dyn Collector + Send + Sync>>`, and fans
`register_metrics`/`collect` out to them. **Do not put metric definitions, SQL, or row
parsing in `mod.rs`.** The real implementation lives in a sibling file named after the
source view, whose struct is named after it:

- `stat_io/mod.rs` (umbrella `StatIoCollector`) + `stat_io/pg_stat_io.rs` (`PgStatIoCollector`)
- `statements/mod.rs` + `statements/pg_statements.rs` (`PgStatementsCollector`)
- `stat/mod.rs` + `stat/user_tables.rs` (`StatUserTablesCollector`)
- `index/mod.rs` + `index/pg_stat_user_indexes.rs` (`PgStatUserIndexesCollector`),
  with metric groups in `index/stats.rs` and `index/unused.rs`

This is enforced by `collector_mod_rs_is_a_thin_umbrella` in
[tests/collector_safety.rs](tests/collector_safety.rs): a collector `mod.rs` that contains
metric constructors (`IntGaugeVec::new`, `Opts::new`, `registry.register(Box::new(`,
`.with_label_values(`, ...) or SQL (`sqlx::query`, `fetch_all(`, ...) fails the build.
Add the implementation to the sibling file instead.

If you modify files under `src/collectors/`:

- Expect the pre-commit hook to check that local PostgreSQL is reachable on `localhost`.
- Expect the pre-commit hook to check that `pg_stat_statements` is installed.
- Run `./scripts/setup-local-test-db.sh` before committing if there is any doubt about local DB state.
- Do not add `row.get(...)` calls; the hook treats that as unsafe.
- If you touch queries against `pg_stat_statements`, add explicit numeric casts such as `::bigint` or `::double precision`.
- Collectors are internal to `pg_exporter`; they are not treated as a standalone library API.
- Clap is the authoritative runtime configuration entrypoint for collector options.
- If a collector needs user-facing runtime options, define long-only CLI flags and their defaults in `src/cli/commands/options.rs`.
- `src/collectors/config.rs` should carry typed values resolved from Clap; do not introduce a second source of truth for collector-option defaults there.
- If a collector queries **other databases** (per-database catalogs like `pg_stat_user_tables`,
  `pg_stat_user_indexes`, `pg_statio_*`), fan out with the bounded-concurrency pattern used by
  `stat`/`index`: discover databases, gate tasks with a semaphore sized from
  `util::get_max_db_concurrency()`, and open each per-database connection with
  `util::open_db_connection` (ephemeral — closed on drop). Never cache a pool/connection per
  database; see the ephemeral-connection rule under "Coding Rules" and the guard in
  `tests/collectors/connection.rs`. Cluster-wide views (`pg_stat_activity`, `pg_locks`,
  `pg_stat_replication`, `pg_stat_database`, `pg_stat_progress_*`) need only the shared pool —
  do not fan out for those.

## Pre-Commit Expectations

The installed hook in [scripts/pre-commit-hook.sh](scripts/pre-commit-hook.sh) enforces or warns about:

- collector changes without a running local PostgreSQL instance
- missing `pg_stat_statements` in the local test database
- unsafe `row.get(...)` usage in staged changes
- `pg_stat_statements` queries added without explicit type casts

Treat those as repository constraints, not optional guidance.

In practice, new PRs often fail because generated code introduces `unwrap()`,
`expect()`, or panic-prone shortcuts. Do not submit code in that state.

## Commits

- This repository expects signed commits.
- Do not use `git commit --no-gpg-sign`.

## Release Flow

- The release flow is described in [RELEASING.md](RELEASING.md): the commit that is
  released is exactly the commit CI tested.
- Work lands on `sandbox`. The version bump is the last commit there, made with
  `just bump`, `just bump-minor`, or `just bump-major` (they refuse to run on `develop`
  or `main`).
- `develop` only ever fast-forwards to a `sandbox` commit whose Test & Build passed.
- `just release` starts the Release workflow on `develop` and moves `main` afterwards.
  Never push a release tag by hand: publishing the GitHub release creates it.
- Keep `.github/workflows/release.yml` named as it is; attestations and crates.io
  Trusted Publishing are tied to that file name.
- If the build matrix changes, update the expected file list in the release job (step
  "Check the release files") in the same change, and the list in `tests/packaging.rs`,
  which runs that step's script.
- Keep docs aligned with the real release flow; do not add references to missing checklist files.

## When Updating Docs

- Prefer updating existing docs instead of creating parallel instructions.
- If you change commands, tests, or release steps, update the relevant docs in the same change.
