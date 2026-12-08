WITH column_stats AS (
    SELECT schemaname, tablename, attname, avg_width, null_frac
    FROM pg_catalog.pg_stats WHERE NOT inherited
)
