-- Run as a PostgreSQL superuser in each database where the exporter needs it.
-- Run it again to upgrade: it replaces an earlier helper in place, in one
-- transaction. The version is recorded in the function's comment and exported
-- as pg_bloat_helper_version.
BEGIN;
SET LOCAL search_path = pg_catalog, pg_temp;

-- An existing schema is reused only when a superuser owns it, as the one this
-- script creates. A schema of that name owned by anyone else is never adopted.
DO $check$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = current_user AND rolsuper) THEN
        RAISE EXCEPTION 'Install the bloat helper as a superuser';
    END IF;
    IF EXISTS (
        SELECT FROM pg_catalog.pg_namespace n
        JOIN pg_catalog.pg_roles owner ON owner.oid = n.nspowner
        WHERE n.nspname = 'pgexporter' AND NOT owner.rolsuper
    ) THEN
        RAISE EXCEPTION 'Schema pgexporter exists and is not owned by a superuser; the bloat helper needs a schema of its own';
    END IF;
END
$check$;

CREATE SCHEMA IF NOT EXISTS pgexporter;
REVOKE ALL ON SCHEMA pgexporter FROM PUBLIC;

-- CREATE OR REPLACE cannot change the returned columns and would keep the
-- owner and the grants of whatever is there, so an earlier helper is dropped and
-- created again. Its grants are set below. If a view or another function was
-- built on the helper, the drop fails and the transaction changes nothing: drop
-- that object first and create it again afterwards.
DROP FUNCTION IF EXISTS pgexporter.column_stats();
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

-- Raise the number with every change to the function. The collector reads it.
COMMENT ON FUNCTION pgexporter.column_stats() IS 'pg_exporter bloat helper v1';

REVOKE ALL ON FUNCTION pgexporter.column_stats() FROM PUBLIC;
GRANT USAGE ON SCHEMA pgexporter TO pg_monitor;
GRANT EXECUTE ON FUNCTION pgexporter.column_stats() TO pg_monitor;
-- pg_monitor may call the helper, not hand it on.
REVOKE GRANT OPTION FOR EXECUTE ON FUNCTION pgexporter.column_stats() FROM pg_monitor;

-- Refuse unexpected grants from the installer's ALTER DEFAULT PRIVILEGES, and a
-- schema that someone else created between the first check and CREATE SCHEMA.
DO $check$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = current_user AND rolsuper)
        OR NOT EXISTS (
            SELECT FROM pg_catalog.pg_namespace n
            JOIN pg_catalog.pg_roles owner ON owner.oid = n.nspowner
            WHERE n.nspname = 'pgexporter' AND owner.rolsuper
        )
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
              AND (acl.grantee NOT IN (p.proowner, 'pg_monitor'::pg_catalog.regrole)
                   OR (acl.grantee <> p.proowner AND acl.is_grantable))
        )
    THEN
        RAISE EXCEPTION 'Install the bloat helper as a superuser, in a schema a superuser owns, with no extra default grants on its function or CREATE on its schema';
    END IF;
END
$check$;

COMMIT;
