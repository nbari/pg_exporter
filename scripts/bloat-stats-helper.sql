-- Run as a PostgreSQL superuser in each database where the exporter needs it.
BEGIN;
SET LOCAL search_path = pg_catalog, pg_temp;

CREATE SCHEMA pgexporter;
REVOKE ALL ON SCHEMA pgexporter FROM PUBLIC;

CREATE FUNCTION pgexporter.column_stats()
RETURNS TABLE (
    schemaname pg_catalog.name,
    tablename pg_catalog.name,
    attname pg_catalog.name,
    avg_width pg_catalog.int4,
    null_frac pg_catalog.float4
)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
BEGIN ATOMIC
    -- A parent can enforce RLS without setting the flag on its descendants.
    WITH RECURSIVE protected(oid) AS (
        SELECT oid FROM pg_catalog.pg_class WHERE relrowsecurity
        UNION
        SELECT i.inhrelid FROM pg_catalog.pg_inherits i
        JOIN protected ON protected.oid = i.inhparent
    )
    SELECT n.nspname, c.relname, a.attname, s.stawidth, s.stanullfrac
    FROM pg_catalog.pg_statistic s
    JOIN pg_catalog.pg_class c ON c.oid = s.starelid
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid AND a.attnum = s.staattnum
    JOIN pg_catalog.pg_am am ON am.oid = c.relam
    WHERE NOT s.stainherit AND NOT EXISTS (SELECT FROM protected WHERE protected.oid = c.oid)
      AND c.relkind IN ('r', 'm') AND am.amname = 'heap' AND c.relispopulated
      AND c.relpersistence <> 't' AND n.nspname !~ '^pg_'
      AND n.nspname <> 'information_schema'
      AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated <> 'v';
END;

REVOKE ALL ON FUNCTION pgexporter.column_stats() FROM PUBLIC;
GRANT USAGE ON SCHEMA pgexporter TO pg_monitor;
GRANT EXECUTE ON FUNCTION pgexporter.column_stats() TO pg_monitor;

-- Refuse unexpected grants from the installer's ALTER DEFAULT PRIVILEGES.
DO $check$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = current_user AND rolsuper)
        OR EXISTS (
            SELECT FROM pg_catalog.pg_namespace n
            CROSS JOIN LATERAL pg_catalog.aclexplode(n.nspacl) acl
            WHERE n.nspname = 'pgexporter' AND acl.grantee <> n.nspowner
              AND acl.privilege_type = 'CREATE'
        )
        OR EXISTS (
            SELECT FROM pg_catalog.pg_proc p
            CROSS JOIN LATERAL pg_catalog.aclexplode(p.proacl) acl
            WHERE p.oid = 'pgexporter.column_stats()'::pg_catalog.regprocedure
              AND acl.grantee NOT IN (p.proowner, 'pg_monitor'::pg_catalog.regrole)
        )
    THEN
        RAISE EXCEPTION 'Install the bloat helper as a superuser with no extra default grants on its function or CREATE on its schema';
    END IF;
END
$check$;

COMMIT;
