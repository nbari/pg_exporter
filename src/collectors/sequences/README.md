# Sequences collector

The `sequences` collector is an opt-in, multi-database collector for detecting
sequence exhaustion before integer primary keys overflow. It reads `pg_sequences`
in every connectable, non-excluded `PostgreSQL` database and exports only
sequences whose usage is at or above the configured threshold.

## Metrics

```text
pg_sequence_used_ratio{schemaname,sequencename,datname,cycle}
pg_sequences_unreadable{datname}
```

`pg_sequence_used_ratio` is the share of the sequence's range, `min_value` to
`max_value`, that lies at or behind `last_value` in the direction the sequence moves:

- ascending (`increment_by > 0`): `(last_value - min_value + 1) / (max_value - min_value + 1)`.
  With the default `min_value = 1` that is `last_value / max_value`.
- descending (`increment_by < 0`): `(max_value - last_value + 1) / (max_value - min_value + 1)`,
  so it approaches `1` as the sequence approaches `min_value`.

The range is the one in `pg_sequences`, not the one the sequence started from: a sequence
created with `START 2000000000` on an `integer` range reports 93 %, because that is how
close it is to failing. A sequence that has not been used yet and that the role may read
reports `0`. Series are reset each scrape, so sequences that drop below the threshold
disappear.

`cycle` is `true` for a sequence created with `CYCLE`. It wraps around at its bound
instead of failing, so `nextval` keeps working, but values repeat. Add `cycle="false"`
to an alert that should only fire for sequences that will stop.

`pg_sequences_unreadable` counts, per database, the sequences whose current value the
exporter role cannot read. They have no `pg_sequence_used_ratio`, whatever their real
usage. The gauge is exported for every database the collector sampled, `0` included, so
a missing grant can be alerted on. See [Required privileges](#required-privileges).

## Required privileges

`pg_sequences.last_value` is `NULL` for a sequence the exporter role may not read, and
`pg_monitor` does not grant that. With the role described in the main README the
collector therefore succeeds and exports no `pg_sequence_used_ratio`, even for a sequence
that is nearly exhausted; the only sign is `pg_sequences_unreadable` above `0`. Grant
`SELECT` on the sequences to watch, in each database, and cover sequences created later:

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

A sequence that has never been used also shows `NULL` there, so that count can be higher
than `pg_sequences_unreadable`, which only counts sequences the role has neither `SELECT`
nor `USAGE` on (and, on a standby, unlogged sequences, whose value does not exist there).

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

## Example alerts

```promql
pg_sequence_used_ratio{cycle="false"} > 0.75
```

This alert warns when a sequence that fails at its bound has consumed more than 75% of
its range. Drop the `cycle` matcher to include sequences that wrap around.

```promql
pg_sequences_unreadable > 0
```

This alert warns when the exporter cannot read some sequences of a database, which is a
missing grant: those sequences are not measured at all.
