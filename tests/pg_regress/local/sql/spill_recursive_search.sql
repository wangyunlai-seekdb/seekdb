-- The SEARCH / CYCLE columns of a recursive UNION are output columns of
-- both of its arms, so they take part in the UNION's duplicate
-- elimination, as in PostgreSQL: an arc reached at two depths is emitted
-- twice (PG's with.sql expects the same). On the executor node a subquery
-- plans, the deduplication set keyed on the whole row spills past work_mem
-- into its partitions with the traversal columns in place, and a level
-- during which it spilled is replayed before the next one is entered, so
-- every row keeps the depth it was produced at; the session's working
-- table spills the rows that carry them. Run with psql 19 in a fresh
-- database.
\pset format unaligned
\pset pager off
\encoding UTF8
-- A chain with a breadth-first sequence: one row per depth, the sequence
-- carrying the depth and the key.
WITH RECURSIVE t(n) AS (SELECT 1 UNION SELECT n + 1 FROM t WHERE n < 2000)
SEARCH BREADTH FIRST BY n SET seq
SELECT count(*), max(n), count(*) FILTER (WHERE seq::text <> '(' || (n - 1) || ',' || n || ')') AS misplaced FROM t;
-- A wide seed: every row carries a new sequence, so each level re-emits
-- the range one shorter instead of stopping after the first one
-- (2000 seeds would make two million rows).
SELECT (WITH RECURSIVE t(n) AS (
    SELECT g FROM generate_series(1, 200) AS g
    UNION
    SELECT n + 1 FROM t WHERE n < 200
) SEARCH BREADTH FIRST BY n SET seq
SELECT count(*) || ':' || max(n) FROM t) AS breadth;
SELECT (WITH RECURSIVE t(n) AS (
    SELECT g FROM generate_series(1, 100) AS g
    UNION
    SELECT n + 1 FROM t WHERE n < 100
) CYCLE n SET is_cycle TO true DEFAULT false USING path
SELECT count(*) || ':' || max(n) || ':' || count(*) FILTER (WHERE is_cycle) FROM t) AS cycle;
-- PG's with.sql graph: arcs (2,3) and (4,5) are reached at two depths.
CREATE TABLE graph0 (f int, t int, label text);
INSERT INTO graph0 VALUES
    (1, 2, 'arc 1 -> 2'),
    (1, 3, 'arc 1 -> 3'),
    (2, 3, 'arc 2 -> 3'),
    (1, 4, 'arc 1 -> 4'),
    (4, 5, 'arc 4 -> 5');
WITH RECURSIVE search_graph(f, t, label) AS (
    SELECT * FROM graph0 g
    UNION
    SELECT g.* FROM graph0 g, search_graph sg WHERE g.f = sg.t
) SEARCH BREADTH FIRST BY f, t SET seq
SELECT f, t, seq FROM search_graph ORDER BY seq;
WITH RECURSIVE search_graph(f, t, label) AS (
    SELECT * FROM graph0 g
    UNION
    SELECT g.* FROM graph0 g, search_graph sg WHERE g.f = sg.t
) SEARCH DEPTH FIRST BY f, t SET seq
SELECT f, t, seq FROM search_graph ORDER BY seq;
-- CYCLE: the mark and the path are output columns too, so the row that
-- closes the loop is new to the UNION; it is marked and never expanded.
CREATE TABLE graph (a int, b int);
INSERT INTO graph VALUES (1, 2), (2, 1), (2, 3);
WITH RECURSIVE t(n) AS (SELECT 1 UNION SELECT e.b FROM t, graph e WHERE e.a = t.n)
CYCLE n SET is_cycle TO true DEFAULT false USING path
SELECT n, is_cycle, path FROM t ORDER BY path;
-- Spilled: a binary tree whose left edges are listed twice. Every node is
-- reached at its own depth, so a repeated edge meets its first visit in
-- the deduplication set. The executor node of the subquery and the
-- session's working table both spill past work_mem and give the in-memory
-- result; the files include the relation's index, so the set's own spill
-- is shown apart below.
CREATE TABLE tree (a int, b int);
INSERT INTO tree SELECT g, 2 * g FROM generate_series(1, 2047) AS g
UNION ALL SELECT g, 2 * g FROM generate_series(1, 2047) AS g
UNION ALL SELECT g, 2 * g + 1 FROM generate_series(1, 2047) AS g;
SELECT (WITH RECURSIVE r(n) AS (
    SELECT 1
    UNION
    SELECT e.b FROM r, tree e WHERE e.a = r.n
) SEARCH BREADTH FIRST BY n SET seq
SELECT count(*) || ':' || count(DISTINCT n) || ':' || max(n) || ':' || count(*) FILTER (WHERE seq::text <> '(' || (length(ltrim(n::bit(13)::text, '0')) - 1) || ',' || n || ')') FROM r) AS s;
SET work_mem = '64kB';
SELECT temp_files AS files_before, temp_bytes AS bytes_before
FROM pg_stat_database WHERE datname = current_database() \gset
SELECT (WITH RECURSIVE r(n) AS (
    SELECT 1
    UNION
    SELECT e.b FROM r, tree e WHERE e.a = r.n
) SEARCH BREADTH FIRST BY n SET seq
SELECT count(*) || ':' || count(DISTINCT n) || ':' || max(n) || ':' || count(*) FILTER (WHERE seq::text <> '(' || (length(ltrim(n::bit(13)::text, '0')) - 1) || ',' || n || ')') FROM r) AS s;
WITH RECURSIVE r(n) AS (
    SELECT 1
    UNION
    SELECT e.b FROM r, tree e WHERE e.a = r.n
) SEARCH BREADTH FIRST BY n SET seq
SELECT count(*) || ':' || count(DISTINCT n) || ':' || max(n) || ':' || count(*) FILTER (WHERE seq::text <> '(' || (length(ltrim(n::bit(13)::text, '0')) - 1) || ',' || n || ')') AS s FROM r;
SELECT temp_files - :files_before > 0 AS spilled, temp_bytes - :bytes_before > 0 AS more_bytes
FROM pg_stat_database WHERE datname = current_database();
-- The deduplication set alone: the wide seed reads no relation and keeps
-- a frontier of at most 200 rows, so its partitions are the only files the
-- statement can create. UNION ALL has no set and creates none; the UNION
-- does. The set outgrows work_mem in the middle of a level, and the rows
-- that level emitted before the switch and the ones it collected after it
-- all come out at that level, each with its own sequence, as in memory.
SELECT temp_files AS files_before, temp_bytes AS bytes_before
FROM pg_stat_database WHERE datname = current_database() \gset
SELECT (WITH RECURSIVE t(n) AS (
    SELECT g FROM generate_series(1, 200) AS g
    UNION ALL
    SELECT n + 1 FROM t WHERE n < 200
) SEARCH BREADTH FIRST BY n SET seq
SELECT count(*) || ':' || max(n) FROM t) AS breadth;
SELECT temp_files - :files_before > 0 AS spilled, temp_bytes - :bytes_before > 0 AS more_bytes
FROM pg_stat_database WHERE datname = current_database();
SELECT (WITH RECURSIVE t(n) AS (
    SELECT g FROM generate_series(1, 200) AS g
    UNION
    SELECT n + 1 FROM t WHERE n < 200
) SEARCH BREADTH FIRST BY n SET seq
SELECT count(*) || ':' || max(n) FROM t) AS breadth;
SELECT temp_files - :files_before > 0 AS spilled, temp_bytes - :bytes_before > 0 AS more_bytes
FROM pg_stat_database WHERE datname = current_database();
-- A cycle under spill: the row that closes the loop is new to the UNION,
-- marked, and the replay of a spilled level still keeps it from expanding.
INSERT INTO tree VALUES (4095, 1);
SELECT temp_files AS files_before, temp_bytes AS bytes_before
FROM pg_stat_database WHERE datname = current_database() \gset
SELECT (WITH RECURSIVE r(n) AS (
    SELECT 1
    UNION
    SELECT e.b FROM r, tree e WHERE e.a = r.n
) CYCLE n SET is_cycle TO true DEFAULT false USING path
SELECT count(*) || ':' || count(DISTINCT n) || ':' || count(*) FILTER (WHERE is_cycle) FROM r) AS s;
SELECT temp_files - :files_before > 0 AS spilled, temp_bytes - :bytes_before > 0 AS more_bytes
FROM pg_stat_database WHERE datname = current_database();
RESET work_mem;
DROP TABLE graph0, graph, tree;
