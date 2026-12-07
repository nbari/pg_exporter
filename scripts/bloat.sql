-- Tables with the largest estimated dead-tuple backlog for vacuum tuning.
-- For rewrite candidates use the bloat collector's estimated excess bytes.
SELECT
    schemaname,
    relname,
    n_dead_tup,
    n_live_tup,
    CASE WHEN (n_live_tup + n_dead_tup) > 0
         THEN round(100.0 * n_dead_tup / (n_live_tup + n_dead_tup), 1)
         ELSE 0 END                                       AS dead_pct,
    pg_size_pretty(pg_relation_size(relid))               AS table_size,
    last_autovacuum,
    last_vacuum
FROM pg_stat_user_tables
WHERE n_dead_tup > 0
ORDER BY n_dead_tup DESC
LIMIT 25;
