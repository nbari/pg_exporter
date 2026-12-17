-- Probe the optional statistics helper. Always returns one row:
--
--   installed   a trusted pgexporter.column_stats() exists in this database
--   permitted   the current role may call it
--   compatible  it returns the columns helper_stats.sql reads, with their types
--   version     the version its installer recorded; 0 for a helper without a marker
--               (the script of release 0.24.0), NULL when no helper is installed
--
-- Resolve the exact zero-argument signature in the dedicated schema. Check OIDs
-- so lack of schema USAGE is an ordinary fallback instead of a name lookup error.
-- The return columns are checked here, in the catalog, so that a helper from
-- another release is "not available" and the estimate query is not sent to fail.
-- Extra columns are accepted: a newer helper can add some and keep serving this
-- query. Only columns declared as OUT or TABLE parameters are recognized, which
-- is what the installer creates; a function returning a named composite type is
-- "not compatible".
WITH helper AS (
    SELECT p.oid, n.oid AS schema_oid, p.proretset,
           p.proargnames, p.proallargtypes, p.proargmodes
    FROM pg_catalog.pg_namespace n
    JOIN pg_catalog.pg_roles schema_owner ON schema_owner.oid = n.nspowner
    JOIN pg_catalog.pg_proc p ON p.pronamespace = n.oid
    JOIN pg_catalog.pg_roles function_owner ON function_owner.oid = p.proowner
    WHERE n.nspname = 'pgexporter' AND schema_owner.rolsuper
      AND p.proname = 'column_stats' AND p.pronargs = 0 AND p.prokind = 'f'
      AND function_owner.rolsuper AND p.prosecdef
)
SELECT
    EXISTS (SELECT FROM helper) AS installed,
    COALESCE((
        SELECT pg_catalog.has_schema_privilege(schema_oid, 'USAGE')
           AND pg_catalog.has_function_privilege(oid, 'EXECUTE')
        FROM helper
    ), false) AS permitted,
    COALESCE((
        SELECT proretset AND (
            SELECT count(*) = 5
            FROM ROWS FROM (
                pg_catalog.unnest(proargnames),
                pg_catalog.unnest(proallargtypes),
                pg_catalog.unnest(proargmodes)
            ) AS returned(name, type, mode)
            WHERE returned.mode IN ('t', 'o')
              AND (returned.name, returned.type) IN (
                  ('schemaname', 'pg_catalog.name'::pg_catalog.regtype::pg_catalog.oid),
                  ('tablename', 'pg_catalog.name'::pg_catalog.regtype::pg_catalog.oid),
                  ('attname', 'pg_catalog.name'::pg_catalog.regtype::pg_catalog.oid),
                  ('avg_width', 'pg_catalog.int4'::pg_catalog.regtype::pg_catalog.oid),
                  ('null_frac', 'pg_catalog.float4'::pg_catalog.regtype::pg_catalog.oid)
              )
        )
        FROM helper
    ), false) AS compatible,
    (
        SELECT COALESCE(
            substring(pg_catalog.obj_description(oid, 'pg_proc')
                      FROM '^pg_exporter bloat helper v([0-9]{1,9})$')::integer,
            0
        )
        FROM helper
    ) AS version
