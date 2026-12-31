-- PostgreSQL 12+: a WITH definition declared NOT MATERIALIZED is evaluated
-- at every reference, however many there are and whatever it computes;
-- MATERIALIZED, or several references without the keyword, evaluate it once.
\pset format unaligned
\pset pager off
\encoding UTF8
-- (a) Two references, two evaluations: the random values differ.
WITH x AS NOT MATERIALIZED (SELECT g, random() AS r FROM generate_series(1, 20) AS g)
SELECT bool_and(a.r = b.r) AS same FROM x AS a JOIN x AS b USING (g);
-- (b) MATERIALIZED and the default evaluate the definition once.
WITH x AS MATERIALIZED (SELECT g, random() AS r FROM generate_series(1, 20) AS g)
SELECT bool_and(a.r = b.r) AS same FROM x AS a JOIN x AS b USING (g);
WITH x AS (SELECT g, random() AS r FROM generate_series(1, 20) AS g)
SELECT bool_and(a.r = b.r) AS same FROM x AS a JOIN x AS b USING (g);
-- (c) No CTE node: each reference is the definition's own scan.
EXPLAIN (COSTS OFF) WITH x AS NOT MATERIALIZED (SELECT g, random() AS r FROM generate_series(1, 20) AS g)
SELECT bool_and(a.r = b.r) FROM x AS a JOIN x AS b USING (g);
EXPLAIN (ANALYZE, FORMAT JSON, COSTS OFF, TIMING OFF, SUMMARY OFF)
WITH x AS NOT MATERIALIZED (SELECT g FROM generate_series(1, 20) AS g)
SELECT count(*) FROM x AS a JOIN x AS b USING (g);
-- (d) A single reference still inlines.
EXPLAIN (COSTS OFF) WITH x AS NOT MATERIALIZED (SELECT g FROM generate_series(1, 20) AS g) SELECT count(*) FROM x;
-- Among other definitions the copies go where the references are; the
-- others follow the default rules.
EXPLAIN (COSTS OFF) WITH a AS NOT MATERIALIZED (SELECT g FROM generate_series(1, 20) AS g),
  b AS MATERIALIZED (SELECT g * 2 AS h FROM generate_series(1, 5) AS g)
SELECT count(*) FROM a AS x JOIN a AS y USING (g), b;
WITH a AS NOT MATERIALIZED (SELECT g, random() AS r FROM generate_series(1, 20) AS g),
  b AS (SELECT g, r FROM a)
SELECT (SELECT bool_and(x.r = y.r) FROM b AS x JOIN b AS y USING (g)) AS b_once,
  (SELECT bool_and(p.r = q.r) FROM a AS p JOIN a AS q USING (g)) AS a_per_reference;
-- A copy would be read where later siblings are visible, and a sibling may
-- be named like one of its tables: that definition stays materialized, so
-- its body keeps reading the table.
CREATE TABLE nm_t (a int);
INSERT INTO nm_t VALUES (1), (2);
WITH x AS NOT MATERIALIZED (SELECT * FROM nm_t), t AS (SELECT 3 AS a)
SELECT count(*) AS rows FROM x AS p JOIN x AS q ON true;
WITH x AS NOT MATERIALIZED (SELECT * FROM nm_t), t AS (SELECT 3 AS a)
SELECT count(*) AS rows FROM x;
DROP TABLE nm_t;
-- One read without the keyword: side effects are materialized, as
-- PostgreSQL does; NOT MATERIALIZED still evaluates at the reference.
CREATE SEQUENCE nm_s START WITH 1;
EXPLAIN (COSTS OFF) WITH x AS (SELECT nextval('nm_s') AS v FROM generate_series(1, 5)) SELECT v FROM x LIMIT 1;
WITH x AS (SELECT nextval('nm_s') AS v FROM generate_series(1, 5)) SELECT v FROM x LIMIT 1;
SELECT nextval('nm_s') AS after_materialized;
WITH x AS NOT MATERIALIZED (SELECT nextval('nm_s') AS v FROM generate_series(1, 5)) SELECT v FROM x LIMIT 1;
SELECT nextval('nm_s') AS after_inlined;
DROP SEQUENCE nm_s;
-- The policy holds for prepared statements and cursors.
PREPARE nm_p AS WITH x AS NOT MATERIALIZED (SELECT g, random() AS r FROM generate_series(1, 20) AS g)
SELECT bool_and(a.r = b.r) FROM x AS a JOIN x AS b USING (g);
EXECUTE nm_p;
DEALLOCATE nm_p;
BEGIN;
DECLARE nm_c CURSOR FOR WITH x AS NOT MATERIALIZED (SELECT g, random() AS r FROM generate_series(1, 20) AS g)
SELECT bool_and(a.r = b.r) FROM x AS a JOIN x AS b USING (g);
FETCH ALL IN nm_c;
CLOSE nm_c;
COMMIT;
-- A WITH clause inside a derived table is lifted first, then copied.
EXPLAIN (COSTS OFF) SELECT count(*) FROM (WITH x AS NOT MATERIALIZED (SELECT g FROM generate_series(1, 20) AS g)
  SELECT * FROM x AS a JOIN x AS b USING (g)) AS s;
SELECT count(*) AS rows FROM (WITH x AS NOT MATERIALIZED (SELECT g FROM generate_series(1, 20) AS g)
  SELECT * FROM x AS a JOIN x AS b USING (g)) AS s;
-- A single read inside a clause the session materializes anyway is copied
-- too: the optimizer never sees that definition.
EXPLAIN (COSTS OFF) WITH a AS NOT MATERIALIZED (SELECT g FROM generate_series(1, 20) AS g),
  b AS MATERIALIZED (SELECT 1 AS h)
SELECT count(*) FROM a, b;
