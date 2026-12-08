-- Supplement the helper with pg_stats for relations the helper excludes for
-- RLS. This preserves statistics the current role was already allowed to read.
-- Keep the protected set in step with scripts/bloat-stats-helper.sql.
WITH RECURSIVE protected(oid) AS (
    SELECT oid FROM pg_catalog.pg_class WHERE relrowsecurity
    UNION
    SELECT i.inhrelid FROM pg_catalog.pg_inherits i
    JOIN protected ON protected.oid = i.inhparent
), protected_relations AS MATERIALIZED (
    -- Join the protected OIDs first. Privilege predicates on pg_class itself
    -- would let the planner check every catalog relation.
    SELECT c.oid, n.nspname, c.relname
    FROM protected
    JOIN pg_catalog.pg_class c ON c.oid = protected.oid
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
), readable_protected AS MATERIALIZED (
    SELECT nspname, relname FROM protected_relations
    WHERE NOT pg_catalog.row_security_active(oid)
      AND pg_catalog.has_any_column_privilege(oid, 'SELECT')
), column_stats AS (
    SELECT schemaname, tablename, attname, avg_width, null_frac
    FROM pgexporter.column_stats()
    UNION ALL
    SELECT s.schemaname, s.tablename, s.attname, s.avg_width, s.null_frac
    FROM readable_protected r
    JOIN pg_catalog.pg_stats s ON s.schemaname = r.nspname AND s.tablename = r.relname
    WHERE NOT s.inherited AND EXISTS (SELECT FROM readable_protected)
)
