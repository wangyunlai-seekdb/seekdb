-- The hash join of two keys (`HashPairs`) spills past work_mem times
-- hash_mem_multiplier: the build side into hash batches with one batch
-- resident, the probe side routed by the same hash bits, every other
-- batch replayed as a small in-memory join. The plans that hash on both
-- keys keep the result of the in-memory run; a key whose rows alone exceed
-- a batch cannot be split further and ends with out of memory, the error
-- PostgreSQL reports when its own skew handling fails (the sort-merge path
-- for such keys is not in yet); temp_file_limit caps the files. Run with
-- psql 19 in a fresh database.
\pset format unaligned
\pset pager off
\encoding UTF8
CREATE TABLE a (k1 int, k2 int, p text);
CREATE TABLE b (k1 int, k2 int, q text);
CREATE TABLE s (k1 int, k2 int, p text);
INSERT INTO a SELECT g % 300, g % 7, 'a' || g FROM generate_series(1, 3000) AS g;
INSERT INTO b SELECT g % 300, g % 5, 'b' || g FROM generate_series(1, 2000) AS g;
INSERT INTO s SELECT g, 1, 's' || g FROM generate_series(1, 1500) AS g;
ANALYZE a;
ANALYZE b;
ANALYZE s;
-- The plans that hash on both keys: a full join either way round, a
-- grouped inner join, and a grouped left join whose preserved side is the
-- smaller one, so it is the build.
SET work_mem = '64kB';
EXPLAIN (COSTS OFF) SELECT count(*) FROM a FULL JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2;
EXPLAIN (COSTS OFF) SELECT count(*) FROM a JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 GROUP BY a.k1;
EXPLAIN (COSTS OFF) SELECT count(*) FROM s LEFT JOIN b ON s.k1 = b.k1 AND s.k2 = b.k2 GROUP BY s.k1;
RESET work_mem;
-- In memory: the reference result of every shape, with a payload column.
CREATE TABLE mem_full AS SELECT a.p, b.q FROM a FULL JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2;
CREATE TABLE mem_rev AS SELECT b.q, a.p FROM b FULL JOIN a ON a.k1 = b.k1 AND a.k2 = b.k2;
CREATE TABLE mem_inner AS SELECT a.k1, count(*) AS n FROM a JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 GROUP BY a.k1;
CREATE TABLE mem_left AS SELECT s.p, count(*) AS n FROM s LEFT JOIN b ON s.k1 = b.k1 AND s.k2 = b.k2 GROUP BY s.p;
-- Spilled at work_mem 64kB: the same rows both ways (EXCEPT ALL = 0), and
-- temporary files for the batches.
SET work_mem = '64kB';
SELECT temp_files AS files_before, temp_bytes AS bytes_before
FROM pg_stat_database WHERE datname = current_database() \gset
SELECT 'full' AS shape, count(*) FROM (
    SELECT p, q FROM mem_full EXCEPT ALL SELECT a.p, b.q FROM a FULL JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2
    UNION ALL
    SELECT a.p, b.q FROM a FULL JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 EXCEPT ALL SELECT p, q FROM mem_full) AS d
UNION ALL
SELECT 'rev', count(*) FROM (
    SELECT q, p FROM mem_rev EXCEPT ALL SELECT b.q, a.p FROM b FULL JOIN a ON a.k1 = b.k1 AND a.k2 = b.k2
    UNION ALL
    SELECT b.q, a.p FROM b FULL JOIN a ON a.k1 = b.k1 AND a.k2 = b.k2 EXCEPT ALL SELECT q, p FROM mem_rev) AS d
UNION ALL
SELECT 'inner', count(*) FROM (
    SELECT k1, n FROM mem_inner EXCEPT ALL SELECT a.k1, count(*) FROM a JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 GROUP BY a.k1
    UNION ALL
    SELECT a.k1, count(*) FROM a JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 GROUP BY a.k1 EXCEPT ALL SELECT k1, n FROM mem_inner) AS d
UNION ALL
SELECT 'left', count(*) FROM (
    SELECT p, n FROM mem_left EXCEPT ALL SELECT s.p, count(*) FROM s LEFT JOIN b ON s.k1 = b.k1 AND s.k2 = b.k2 GROUP BY s.p
    UNION ALL
    SELECT s.p, count(*) FROM s LEFT JOIN b ON s.k1 = b.k1 AND s.k2 = b.k2 GROUP BY s.p EXCEPT ALL SELECT p, n FROM mem_left) AS d;
SELECT temp_files - :files_before > 0 AS spilled, temp_bytes - :bytes_before > 0 AS more_bytes
FROM pg_stat_database WHERE datname = current_database();
-- Every shape spilled: its node reports more than one batch, the resident
-- table's peak, the batches split again and the temporary I/O. A join that
-- stayed in memory reports none of it.
EXPLAIN (ANALYZE, FORMAT JSON, COSTS OFF, TIMING OFF, BUFFERS, SUMMARY OFF)
SELECT count(*) FROM a FULL JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2;
EXPLAIN (ANALYZE, FORMAT JSON, COSTS OFF, TIMING OFF, SUMMARY OFF)
SELECT count(*) FROM b FULL JOIN a ON a.k1 = b.k1 AND a.k2 = b.k2;
EXPLAIN (ANALYZE, FORMAT JSON, COSTS OFF, TIMING OFF, SUMMARY OFF)
SELECT count(*) FROM a JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2 GROUP BY a.k1;
EXPLAIN (ANALYZE, FORMAT JSON, COSTS OFF, TIMING OFF, SUMMARY OFF)
SELECT count(*) FROM s LEFT JOIN b ON s.k1 = b.k1 AND s.k2 = b.k2 GROUP BY s.k1;
RESET work_mem;
-- In memory the node reports no batches.
EXPLAIN (ANALYZE, FORMAT JSON, COSTS OFF, TIMING OFF, SUMMARY OFF)
SELECT count(*) FROM a FULL JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2;
SET work_mem = '64kB';
-- A key with more rows than a batch holds cannot be split further: the
-- statement ends with out of memory. PostgreSQL keeps smaller tuples and
-- completed this one on the reference server; its hash join reports the
-- same error once a batch of one key no longer fits.
CREATE TABLE big (k1 int, k2 int, q text);
INSERT INTO big SELECT 1, 1, 'big' || g FROM generate_series(1, 6000) AS g;
CREATE TABLE huge (k1 int, k2 int, q text);
INSERT INTO huge SELECT g % 300, g % 7, 'h' || g FROM generate_series(1, 60000) AS g;
ANALYZE big;
ANALYZE huge;
SELECT count(*) FROM big FULL JOIN huge ON big.k1 = huge.k1 AND big.k2 = huge.k2;
-- The files are temporary files: temp_file_limit caps them.
SET temp_file_limit = '100kB';
SELECT count(*) FROM a FULL JOIN b ON a.k1 = b.k1 AND a.k2 = b.k2;
RESET temp_file_limit;
RESET work_mem;
SELECT count(*) FROM big FULL JOIN huge ON big.k1 = huge.k1 AND big.k2 = huge.k2;
DROP TABLE a, b, s, big, huge, mem_full, mem_rev, mem_inner, mem_left;
