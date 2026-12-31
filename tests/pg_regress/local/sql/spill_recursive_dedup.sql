-- The two sets a recursive UNION keeps for the whole statement spill past
-- work_mem into hash partitions with one partition resident: the
-- deduplication set of a UNION and the index of an indexed recursion. The
-- rows of a level reach them grouped by partition, and the result is the
-- one of the in-memory run. Run with psql 19 in a fresh database.
\pset format unaligned
\pset pager off
\encoding UTF8
CREATE TABLE dups (a int, b int);
-- A binary tree to depth 12 whose left edges are listed twice and whose
-- last node points back to the root: every left child is reached twice,
-- the graph has a cycle, and the deduplication set grows to all 4095
-- nodes while the recursion stays 12 levels deep.
INSERT INTO dups SELECT g, 2 * g FROM generate_series(1, 2047) AS g
UNION ALL SELECT g, 2 * g FROM generate_series(1, 2047) AS g
UNION ALL SELECT g, 2 * g + 1 FROM generate_series(1, 2047) AS g
UNION ALL VALUES (4095, 1);
-- In memory: the reference result.
SELECT (WITH RECURSIVE r(n) AS (
    SELECT 1
    UNION
    SELECT e.b FROM r, dups e WHERE e.a = r.n
) SELECT count(*) || ':' || count(DISTINCT n) || ':' || sum(n) || ':' || max(n) FROM r) AS s;
SET work_mem = '64kB';
SELECT temp_files AS files_before, temp_bytes AS bytes_before
FROM pg_stat_database WHERE datname = current_database() \gset
-- Spilled: the index of the relation and the deduplication set both move
-- to their partitions; the cycle still stops the recursion and every
-- node still comes out once.
SELECT (WITH RECURSIVE r(n) AS (
    SELECT 1
    UNION
    SELECT e.b FROM r, dups e WHERE e.a = r.n
) SELECT count(*) || ':' || count(DISTINCT n) || ':' || sum(n) || ':' || max(n) FROM r) AS s;
SELECT temp_files - :files_before > 0 AS spilled, temp_bytes - :bytes_before > 0 AS more_bytes
FROM pg_stat_database WHERE datname = current_database();
-- The same recursion through EXISTS: a node behind the spilled sets is
-- reached, and one outside the graph is not.
SELECT count(*) = 1 AS reached FROM (SELECT 1 WHERE EXISTS (
    WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT e.b FROM r, dups e WHERE e.a = r.n)
    SELECT FROM r WHERE n = 4095)) AS hit;
SELECT count(*) = 0 AS missed FROM (SELECT 1 WHERE EXISTS (
    WITH RECURSIVE r(n) AS (SELECT 1 UNION SELECT e.b FROM r, dups e WHERE e.a = r.n)
    SELECT FROM r WHERE n = 0)) AS hit;
-- The deduplication set alone: a UNION whose anchor is wider than work_mem
-- splits the set while the anchor streams; the rest of the anchor reaches
-- the set through its partitions and still counts as the first level.
-- No relation is read, so the temporary files are the set's own.
SELECT temp_files AS files_before, temp_bytes AS bytes_before
FROM pg_stat_database WHERE datname = current_database() \gset
SELECT (WITH RECURSIVE r(n) AS (
    SELECT g FROM generate_series(1, 4000) AS g
    UNION
    SELECT n + 1 FROM r WHERE n < 4000
) SELECT count(*) || ':' || count(DISTINCT n) || ':' || max(n) FROM r) AS s;
SELECT temp_files - :files_before > 0 AS spilled, temp_bytes - :bytes_before > 0 AS more_bytes
FROM pg_stat_database WHERE datname = current_database();
RESET work_mem;
SELECT (WITH RECURSIVE r(n) AS (
    SELECT g FROM generate_series(1, 4000) AS g
    UNION
    SELECT n + 1 FROM r WHERE n < 4000
) SELECT count(*) || ':' || count(DISTINCT n) || ':' || max(n) FROM r) AS s;
-- A UNION ALL recursion over the same relation spills its index alone and
-- emits every path, as in memory.
SET work_mem = '64kB';
SELECT temp_files AS files_before, temp_bytes AS bytes_before
FROM pg_stat_database WHERE datname = current_database() \gset
SELECT (WITH RECURSIVE r(n) AS (
    SELECT 1
    UNION ALL
    SELECT e.b FROM r, dups e WHERE e.a = r.n AND r.n < 511
) SELECT count(*) FROM r) AS rows;
SELECT temp_files - :files_before > 0 AS spilled, temp_bytes - :bytes_before > 0 AS more_bytes
FROM pg_stat_database WHERE datname = current_database();
RESET work_mem;
SELECT (WITH RECURSIVE r(n) AS (
    SELECT 1
    UNION ALL
    SELECT e.b FROM r, dups e WHERE e.a = r.n AND r.n < 511
) SELECT count(*) FROM r) AS rows;
DROP TABLE dups;
