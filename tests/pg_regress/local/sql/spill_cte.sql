-- A materialized WITH definition is evaluated once and scanned once per
-- reference. Its rows are a PostgreSQL tuplestore: in memory up to work_mem,
-- then in one temporary file that every reference reads from the start.
\pset format unaligned
\pset pager off
\encoding UTF8
-- Evaluated once: both references see the same random values.
WITH x AS MATERIALIZED (SELECT g, random() AS r FROM generate_series(1, 20) AS g)
SELECT bool_and(a.r = b.r) AS evaluated_once FROM x AS a JOIN x AS b USING (g);
-- Several references materialize by default, as in PostgreSQL 12+.
WITH x AS (SELECT g, random() AS r FROM generate_series(1, 20) AS g)
SELECT bool_and(a.r = b.r) AS evaluated_once FROM x AS a JOIN x AS b USING (g);
-- Past work_mem the definition spills; both references read the same
-- rows back, string payloads included.
SELECT temp_files AS files_before, temp_bytes AS bytes_before FROM pg_stat_database WHERE datname = current_database() \gset
SET work_mem = '64kB';
CREATE VIEW cte_rows AS
    SELECT g, 'row_' || g || repeat('v', 180) AS s FROM generate_series(1, 50000) AS g;
WITH x AS MATERIALIZED (SELECT * FROM cte_rows)
SELECT which, count(*) AS rows, count(*) FILTER (WHERE s = 'row_' || g || repeat('v', 180)) AS intact
  FROM (SELECT 'a' AS which, * FROM x AS a UNION ALL SELECT 'b', * FROM x AS b) AS refs
  GROUP BY which ORDER BY which;
SELECT temp_files - :files_before > 0 AS cte_spilled, temp_bytes - :bytes_before > 0 AS more_bytes
  FROM pg_stat_database WHERE datname = current_database();
-- Joining the references gives the same answer from the file. The hash
-- tables must stay under hash_mem (work_mem x hash_mem_multiplier) here:
-- past it a hash build falls back to rescanning its inner side.
SET hash_mem_multiplier = 4;
SET work_mem = '4MB';
WITH x AS MATERIALIZED (SELECT * FROM cte_rows)
SELECT count(*) AS joined, count(*) FILTER (WHERE a.s = b.s) AS same FROM x AS a JOIN x AS b USING (g);
WITH x AS MATERIALIZED (SELECT * FROM cte_rows)
SELECT count(*) AS rows, count(*) FILTER (WHERE a.s = b.s AND b.s = c.s) AS same
  FROM x AS a JOIN x AS b ON a.g = b.g JOIN x AS c ON c.g = b.g;
RESET hash_mem_multiplier;
RESET work_mem;
-- EXPLAIN ANALYZE runs the definition once: one CTE node, two scans of
-- it, and the node reports where its rows ended up.
SET work_mem = '64kB';
EXPLAIN (ANALYZE, COSTS OFF, BUFFERS OFF, TIMING OFF, SUMMARY OFF)
WITH x AS MATERIALIZED (SELECT g, s FROM cte_rows) SELECT count(*) FROM x AS a JOIN x AS b USING (g);
EXPLAIN (ANALYZE, FORMAT JSON, COSTS OFF, TIMING OFF, BUFFERS, SUMMARY OFF)
WITH x AS MATERIALIZED (SELECT g FROM cte_rows) SELECT count(*) FROM x AS a JOIN x AS b USING (g);
RESET work_mem;
EXPLAIN (ANALYZE, COSTS OFF, BUFFERS OFF, TIMING OFF, SUMMARY OFF)
WITH x AS MATERIALIZED (SELECT g FROM generate_series(1, 100) AS g) SELECT count(*) FROM x AS a JOIN x AS b USING (g);
-- Recursive definitions keep their working table and their result in the
-- same buffers: breadth-first order, UNION dedup and CYCLE detection hold.
SET work_mem = '64kB';
WITH RECURSIVE tree(n, depth) AS (
    SELECT 1, 0
    UNION ALL
    SELECT t.n * 2 + c.k, t.depth + 1 FROM tree t CROSS JOIN (VALUES (0), (1)) AS c(k) WHERE t.depth < 13
)
SELECT count(*) AS nodes, max(depth) AS depth, count(DISTINCT n) AS distinct_nodes FROM tree;
WITH RECURSIVE reach(v) AS (
    SELECT 1
    UNION
    SELECT e.b FROM (VALUES (1, 2), (1, 3), (2, 4), (3, 4), (4, 1)) AS e(a, b) JOIN reach r ON e.a = r.v
)
SELECT count(*) AS reached, string_agg(v::text, ' ' ORDER BY v) AS vertices FROM reach;
WITH RECURSIVE collatz(n, depth) AS (
    SELECT 1, 0
    UNION ALL
    SELECT CASE WHEN n % 2 = 0 THEN n / 2 ELSE 3 * n + 1 END, depth + 1 FROM collatz
) CYCLE n SET is_cycle TO true DEFAULT false USING path
SELECT count(*) AS steps, string_agg(n::text || CASE WHEN is_cycle THEN '!' ELSE '' END, ' ' ORDER BY depth) AS walk FROM collatz;
RESET work_mem;
-- Transition tables are buffers too: an AFTER STATEMENT trigger reads a
-- new-table image that spilled, and a writable CTE feeds another write
-- and the main query from its buffer.
CREATE TABLE images (id int, v text);
CREATE TABLE seen (rows bigint, bytes bigint);
CREATE FUNCTION record_images() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  INSERT INTO seen SELECT count(*), sum(length(v)) FROM new_images;
  RETURN NULL;
END $$;
CREATE TRIGGER images_statement AFTER INSERT ON images
  REFERENCING NEW TABLE AS new_images FOR EACH STATEMENT EXECUTE FUNCTION record_images();
CREATE TABLE chain_a (id int, v text);
CREATE TABLE chain_b (id int);
SET work_mem = '64kB';
INSERT INTO images SELECT g, repeat('v', 200) FROM generate_series(1, 5000) AS g;
WITH a AS (
    INSERT INTO chain_a SELECT g, repeat('v', 200) FROM generate_series(1, 500) AS g RETURNING id, v
), b AS (
    INSERT INTO chain_b SELECT id FROM a RETURNING id
)
SELECT (SELECT count(*) FROM a) AS a_rows, (SELECT count(*) FROM b) AS b_rows,
  (SELECT sum(id) FROM b) AS b_sum, (SELECT count(*) FROM a WHERE v = 'v' || repeat('v', 199)) AS a_intact;
RESET work_mem;
SELECT * FROM seen;
DROP TABLE chain_b, chain_a, images, seen;
DROP FUNCTION record_images();
DROP VIEW cte_rows;
