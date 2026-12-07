-- Estimate only the main fork, using block and row counts recorded by VACUUM
-- and ANALYZE. Read pg_stats through its normal column-visibility checks.
WITH heaps AS (
    SELECT c.oid, n.nspname AS schemaname, c.relname, c.relpages, c.reltuples,
           c.reloptions
    FROM pg_catalog.pg_class c
    JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
    JOIN pg_catalog.pg_am am ON am.oid = c.relam
    WHERE c.relkind IN ('r', 'm') AND am.amname = 'heap' AND c.relispopulated
      AND c.relpersistence <> 't' AND n.nspname !~ '^pg_'
      AND n.nspname <> 'information_schema'
), attributes AS (
    SELECT h.schemaname, h.relname, NULL::name AS indexrelname, h.relpages,
           h.reltuples, h.reloptions, h.oid AS heap_oid, a.attnum, a.attname,
           -- A heap with no stored columns still has tuple headers and line pointers.
           coalesce(a.attlen, 0) AS attlen, coalesce(a.attnotnull, true) AS attnotnull,
           coalesce(a.attisdropped, false) AS unsupported
    FROM heaps h
    LEFT JOIN pg_catalog.pg_attribute a ON a.attrelid = h.oid AND a.attnum > 0
         AND a.attgenerated <> 'v'
    UNION ALL
    SELECT h.schemaname, h.relname, idx.relname, idx.relpages, idx.reltuples,
           idx.reloptions, h.oid, a.attnum, a.attname, a.attlen, a.attnotnull, ia.atttypid <> a.atttypid
    FROM heaps h
    JOIN pg_catalog.pg_index i ON i.indrelid = h.oid
    JOIN pg_catalog.pg_class idx ON idx.oid = i.indexrelid
    JOIN pg_catalog.pg_am am ON am.oid = idx.relam AND am.amname = 'btree'
    CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, pos)
    JOIN pg_catalog.pg_attribute a ON a.attrelid = h.oid AND a.attnum = k.attnum
    JOIN pg_catalog.pg_attribute ia ON ia.attrelid = idx.oid AND ia.attnum = k.pos
    WHERE idx.relkind = 'i' AND i.indisvalid AND i.indisready
      AND i.indexprs IS NULL AND i.indpred IS NULL
), columns AS (
    -- PG18+ sets attnotnull before validation; older rows may still contain NULL.
    SELECT a.*, a.attnotnull AND invalid.oid IS NULL AS known_not_null
    FROM attributes a
    LEFT JOIN pg_catalog.pg_constraint invalid ON invalid.conrelid = a.heap_oid
         AND invalid.contype = 'n' AND NOT invalid.convalidated AND invalid.conkey[1] = a.attnum
), widths AS (
    SELECT c.schemaname, c.relname, c.indexrelname, c.relpages, c.reltuples,
           COALESCE((SELECT option_value::int FROM pg_catalog.pg_options_to_table(c.reloptions)
                     WHERE option_name = 'fillfactor'),
                    CASE WHEN c.indexrelname IS NULL THEN 100 ELSE 90 END) AS fillfactor,
           sum((CASE WHEN c.attlen >= 0 THEN c.attlen ELSE s.avg_width END)
               * (1 - CASE WHEN c.known_not_null THEN 0 ELSE s.null_frac::double precision END)) AS data_width,
           bool_or(NOT c.known_not_null AND s.null_frac > 0) AS has_nulls, count(c.attname) AS natts,
           CASE WHEN bool_or(c.unsupported) THEN
                    CASE WHEN c.indexrelname IS NULL THEN 'dropped_column' ELSE 'unsupported_type' END
                WHEN c.reltuples < 0 OR NOT bool_and((c.known_not_null AND c.attlen >= 0)
                                                     OR s.avg_width IS NOT NULL) THEN 'missing_stats'
           END AS reason
    FROM columns c
    LEFT JOIN pg_catalog.pg_stats s ON s.schemaname = c.schemaname
         AND s.tablename = c.relname AND s.attname = c.attname AND NOT s.inherited
    WHERE c.relpages > 0 OR c.reltuples < 0
    GROUP BY c.schemaname, c.relname, c.indexrelname, c.relpages, c.reltuples, c.reloptions
), layout AS (
    SELECT widths.*, current_setting('block_size')::int AS block_size,
           -- Four-byte line pointer plus an aligned tuple header and payload.
           4 + 8 * ceil((data_width + CASE WHEN indexrelname IS NULL
               THEN 8 * ceil((23 + CASE WHEN has_nulls THEN ceil(natts / 8.0) ELSE 0 END) / 8.0)
               ELSE CASE WHEN has_nulls THEN 16 ELSE 8 END END) / 8.0) AS item_size
    FROM widths WHERE reason IS NULL
), density AS (
    SELECT layout.*,
           -- Page header (24 bytes), B-tree opaque trailer (16 bytes) and
           -- one high key per non-rightmost B-tree page (approximate).
           greatest(1, floor(((block_size - 24 - CASE WHEN indexrelname IS NULL THEN 0 ELSE 16 END)
               * fillfactor / 100.0) / nullif(item_size, 0))
               - CASE WHEN indexrelname IS NULL THEN 0 ELSE 1 END) AS items_per_page,
           greatest(2, floor((block_size - 40) * 0.70 / nullif(item_size, 0)) - 1) AS fanout
    FROM layout
), leaves AS (
    SELECT density.*, ceil(reltuples::double precision / nullif(items_per_page, 0)) AS pages
    FROM density
), estimates AS (
    SELECT schemaname, relname, indexrelname, relpages, block_size,
           greatest(0, relpages - pages - CASE WHEN indexrelname IS NULL THEN 0
               ELSE 1 + ceil(greatest(0, pages - 1) / nullif(fanout - 1, 0)) END) AS excess
    FROM leaves
), ranked AS (
    SELECT estimates.*, row_number() OVER (PARTITION BY (indexrelname IS NULL)
               ORDER BY excess DESC, schemaname, relname, indexrelname) AS rank
    FROM estimates
), skipped AS (
    SELECT CASE WHEN indexrelname IS NULL THEN 'heap' ELSE 'index' END AS kind, reason, count(*) AS n
    FROM widths WHERE reason IS NOT NULL GROUP BY 1, 2
)
SELECT schemaname, relname, indexrelname, (excess * block_size)::double precision AS bytes,
       (excess / nullif(relpages, 0))::double precision AS ratio,
       NULL::text AS kind, NULL::text AS reason, NULL::bigint AS skipped_count
FROM ranked WHERE rank <= $1::int
UNION ALL
SELECT NULL, NULL, NULL, NULL, NULL, labels.kind, labels.reason, coalesce(skipped.n, 0)
FROM (VALUES ('heap', 'dropped_column'), ('heap', 'missing_stats'),
             ('index', 'missing_stats'), ('index', 'unsupported_type')) AS labels(kind, reason)
LEFT JOIN skipped USING (kind, reason)
