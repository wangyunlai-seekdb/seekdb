-- A recursive CTE bound inside a subquery runs in the executor's recursive
-- node: its frontier, the rows waiting to be expanded, spills past work_mem
-- into one temporary file and reads back in queue order, with the result
-- of the in-memory run. Run with psql 19 in a fresh database.

\pset format unaligned
\pset pager off
\encoding UTF8
CREATE TABLE edges (a int, b int);
INSERT INTO edges
SELECT g, 2 * g FROM generate_series(1, 20000) AS g
UNION ALL SELECT g, 2 * g + 1 FROM generate_series(1, 20000) AS g;
-- Every node below 16383 has two children, so the last level queues 16384
-- rows at once: far past a 64kB work_mem, and read back in level order.
SET work_mem = '64kB';
SELECT temp_files AS files_before, temp_bytes AS bytes_before
FROM pg_stat_database WHERE datname = current_database() \gset
SELECT (WITH RECURSIVE r(n) AS (
    SELECT 1
    UNION ALL
    SELECT e.b FROM r, edges e WHERE e.a = r.n AND r.n < 16383
) SELECT count(*) FROM r) AS nodes;
SELECT temp_files - :files_before > 0 AS spilled,
  temp_bytes - :bytes_before > 0 AS more_bytes
FROM pg_stat_database WHERE datname = current_database();
-- The node plan: the work table is probed through the fixed relation.
EXPLAIN (COSTS OFF)
SELECT (WITH RECURSIVE r(n) AS (
    SELECT 1
    UNION ALL
    SELECT e.b FROM r, edges e WHERE e.a = r.n AND r.n < 16383
) SELECT count(*) FROM r) AS nodes;
-- The deepest node is reached behind the spilled frontier, and a node
-- outside the tree is not.
SELECT temp_files AS files_before, temp_bytes AS bytes_before
FROM pg_stat_database WHERE datname = current_database() \gset
SELECT count(*) = 1 AS deepest FROM (SELECT 1 WHERE EXISTS (
    WITH RECURSIVE r(n) AS (
        SELECT 1
        UNION ALL
        SELECT e.b FROM r, edges e WHERE e.a = r.n AND r.n < 16383
    ) SELECT FROM r WHERE n = 32765)) AS hit;
SELECT temp_files - :files_before > 0 AS spilled,
  temp_bytes - :bytes_before > 0 AS more_bytes
FROM pg_stat_database WHERE datname = current_database();
SELECT count(*) = 0 AS missed FROM (SELECT 1 WHERE EXISTS (
    WITH RECURSIVE r(n) AS (
        SELECT 1
        UNION ALL
        SELECT e.b FROM r, edges e WHERE e.a = r.n AND r.n < 16383
    ) SELECT FROM r WHERE n = 0)) AS hit;
-- The same recursion keeps its frontier in memory at the default work_mem.
RESET work_mem;
SELECT temp_files AS files_before, temp_bytes AS bytes_before
FROM pg_stat_database WHERE datname = current_database() \gset
SELECT (WITH RECURSIVE r(n) AS (
    SELECT 1
    UNION ALL
    SELECT e.b FROM r, edges e WHERE e.a = r.n AND r.n < 16383
) SELECT count(*) FROM r) AS nodes;
SELECT temp_files - :files_before AS new_files, temp_bytes - :bytes_before AS new_bytes
FROM pg_stat_database WHERE datname = current_database();
-- UNION deduplication and CYCLE detection inside the subquery keep their
-- semantics at a small scale: the dedup set and the cycle paths stay in
-- memory, the frontier and the output are unchanged.
SET work_mem = '64kB';
CREATE TABLE graph (a int, b int);
INSERT INTO graph VALUES (1, 2), (1, 3), (2, 4), (3, 4), (4, 1);
SELECT (WITH RECURSIVE r(n) AS (
    SELECT 1
    UNION
    SELECT e.b FROM r, graph e WHERE e.a = r.n
) SELECT string_agg(n::text, ' ' ORDER BY n) FROM r) AS vertices;
SELECT (WITH RECURSIVE walk(n) AS (
    SELECT 1
    UNION ALL
    SELECT e.b FROM walk, graph e WHERE e.a = walk.n
) CYCLE n SET is_cycle TO true DEFAULT false USING path
SELECT count(*) FILTER (WHERE is_cycle) FROM walk) AS cycles;
SELECT (WITH RECURSIVE walk(n) AS (
    SELECT 1
    UNION ALL
    SELECT e.b FROM walk, graph e WHERE e.a = walk.n
) CYCLE n SET is_cycle TO true DEFAULT false USING path
SELECT string_agg(n::text, ' ' ORDER BY path) FROM walk WHERE NOT is_cycle) AS walk;
-- The traversal columns travel with every queued row: a CYCLE path (a
-- record array) and a breadth-first search sequence (a record) go through
-- the frontier file and come back intact when the frontier spills.
SELECT temp_files AS files_before, temp_bytes AS bytes_before
FROM pg_stat_database WHERE datname = current_database() \gset
SELECT (WITH RECURSIVE walk(n) AS (
    SELECT 1
    UNION ALL
    SELECT e.b FROM walk, edges e WHERE e.a = walk.n AND walk.n < 8191
) CYCLE n SET is_cycle TO true DEFAULT false USING path
SELECT count(*) FILTER (WHERE NOT is_cycle) FROM walk) AS acyclic;
SELECT temp_files - :files_before > 0 AS spilled,
  temp_bytes - :bytes_before > 0 AS more_bytes
FROM pg_stat_database WHERE datname = current_database();
SELECT temp_files AS files_before, temp_bytes AS bytes_before
FROM pg_stat_database WHERE datname = current_database() \gset
SELECT (WITH RECURSIVE walk(n) AS (
    SELECT 1
    UNION ALL
    SELECT e.b FROM walk, edges e WHERE e.a = walk.n AND walk.n < 8191
) SEARCH BREADTH FIRST BY n SET seq
SELECT count(*) FILTER (WHERE (seq).n = n) FROM walk) AS searched;
SELECT temp_files - :files_before > 0 AS spilled,
  temp_bytes - :bytes_before > 0 AS more_bytes
FROM pg_stat_database WHERE datname = current_database();
-- The top-level WITH RECURSIVE keeps the session's working table; under
-- ANALYZE its Recursive Union reports the working table beside the result.
EXPLAIN (ANALYZE, FORMAT JSON, COSTS OFF, TIMING OFF, BUFFERS, SUMMARY OFF)
WITH RECURSIVE tree(n, depth) AS (
    SELECT 1, 0
    UNION ALL
    SELECT t.n * 2 + c.k, t.depth + 1 FROM tree t CROSS JOIN (VALUES (0), (1)) AS c(k) WHERE t.depth < 13
) SELECT count(*) FROM tree;
RESET work_mem;
DROP TABLE graph, edges;
