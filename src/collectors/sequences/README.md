# Sequences collector

The `sequences` collector is an opt-in, multi-database collector for detecting
sequence exhaustion before integer primary keys overflow. It reads `pg_sequences`
in every connectable, non-excluded `PostgreSQL` database and exports only
sequences whose usage is at or above the configured threshold.

## Metric

```text
pg_sequence_used_ratio{schemaname,sequencename,datname}
```

The value is `last_value / max_value`, normalized to `0.0` for sequences that
have not been used yet. Series are reset each scrape, so sequences that drop
below the threshold disappear.

## Required privileges

`pg_sequences.last_value` is `NULL` for a sequence the exporter role may not read, and
`pg_monitor` does not grant that. With the role described in the main README the
collector therefore succeeds, exports nothing, and logs nothing, even for a sequence that
is nearly exhausted. Grant `SELECT` on the sequences to watch, in each database, and
cover sequences created later:

```sql
-- sequences that exist now:
GRANT SELECT ON ALL SEQUENCES IN SCHEMA public TO postgres_exporter;
-- sequences created later, once per role that creates them
-- (usually the schema or application owner):
ALTER DEFAULT PRIVILEGES FOR ROLE app_owner IN SCHEMA public
    GRANT SELECT ON SEQUENCES TO postgres_exporter;
```

`FOR ROLE` names the role whose future sequences get the grant. Without it,
`ALTER DEFAULT PRIVILEGES` only changes the defaults of the role that runs the statement,
and default privileges are not inherited through role membership. A sequence the
application owner creates later, including the one behind a new `serial` or identity
column, would then stay unreadable. Repeat the statement for every role that creates
sequences. Only that role, a member of it, or a superuser can run it.

Both statements cover one schema. Repeat them for other schemas; for the default
privileges you can also leave out `IN SCHEMA` to cover every schema of the database.

`SELECT` lets the role read a sequence's current value; it does not allow `nextval`.
Schema `USAGE` is not required. To check what the exporter can see, run as that role:

```sql
SELECT count(*) FILTER (WHERE last_value IS NULL) AS unreadable, count(*) AS total
FROM pg_sequences;
```

A sequence that has never been used also shows `NULL`, so compare against a superuser
session when the numbers are unexpected.

## Lock usage in databases with many sequences

`pg_sequences` reads each sequence's value through `pg_sequence_last_value()`, which
takes a `RowExclusiveLock` on that sequence and holds it until the statement ends. One
scrape of a database therefore holds one lock per sequence at the same time, whether or
not the role can read the value. The shared lock table has about
`max_locks_per_transaction * (max_connections + max_prepared_transactions)` entries for
all sessions together. On a default server (`64 * 100`), a database with 12,000 sequences
was collected without error and one with 20,000 failed with `out of shared memory`; the
collector then logs the error and skips that database. Close to the limit the query also
competes with application sessions for lock table entries.

Before enabling the collector on a database with thousands of sequences (typically
schema-per-tenant designs), raise `max_locks_per_transaction` or list the database in
`--exclude-databases`.

## Configuration

- Enable with `--collector.sequences`
- Set the emission threshold with `--sequences.min-ratio` (default `0.5`)

## Example alert

```promql
pg_sequence_used_ratio > 0.75
```

This alert warns when any exported sequence has consumed more than 75% of its
available range.
