-- PostgreSQL has no statement memory limit: operators that cannot spill hold
-- what they need, and only a failed allocation reports 53200. The CTE below
-- is referenced twice, so it is materialized once (200k rows of about 450
-- bytes, well past the former 64MB) while the outer sort spills at work_mem; before the limit was removed the
-- statement failed at 64MB with no temporary file written.
SELECT temp_files AS files_before, temp_bytes AS bytes_before FROM pg_stat_database WHERE datname = current_database() \gset
SET work_mem = '64kB';
WITH x AS MATERIALIZED (
    SELECT g, 'payload_' || g || repeat('x', 400) AS s FROM generate_series(1, 200000) AS g
)
SELECT count(*) FROM (
    SELECT a.s FROM x AS a JOIN x AS b USING (g) ORDER BY a.s OFFSET 0
) AS sorted;
SELECT temp_files - :files_before > 0 AS sort_spilled, temp_bytes - :bytes_before > 0 AS more_bytes
  FROM pg_stat_database WHERE datname = current_database();
RESET work_mem;
