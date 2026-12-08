-- Resolve the exact zero-argument signature in the dedicated schema. Check OIDs
-- so lack of schema USAGE is an ordinary fallback instead of a name lookup error.
SELECT EXISTS (
    SELECT FROM pg_catalog.pg_namespace n
    JOIN pg_catalog.pg_roles schema_owner ON schema_owner.oid = n.nspowner
    JOIN pg_catalog.pg_proc p ON p.pronamespace = n.oid
    JOIN pg_catalog.pg_roles function_owner ON function_owner.oid = p.proowner
    WHERE n.nspname = 'pgexporter' AND schema_owner.rolsuper
      AND p.proname = 'column_stats' AND p.pronargs = 0 AND p.prokind = 'f'
      AND function_owner.rolsuper AND p.prosecdef
      AND pg_catalog.has_schema_privilege(n.oid, 'USAGE')
      AND pg_catalog.has_function_privilege(p.oid, 'EXECUTE')
)
