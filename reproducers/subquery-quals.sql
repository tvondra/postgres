-- Planning a query can fail with "stack depth limit exceeded" when many
-- quals get pushed down into a subquery.  Each pushed-down qual used to be
-- added to the subquery's WHERE clause as a new two-argument AND, making a
-- left-deep tree of ANDs as deep as the number of quals, and some of the
-- processing of the subquery's quals recursed through every level of it,
-- e.g. flatten_join_alias_vars(), called when the subquery contains a join.
--
-- Creates the schema subquery_quals (dropping it first) with 2 tables,
-- fills them with deterministic data, adds primary keys, analyzes the
-- tables, and then runs this query, generated with N quals:
--
--   SELECT count(*)
--     FROM (SELECT DISTINCT a.v FROM a JOIN b ON b.id = a.id) s
--    WHERE s.v <> 1 AND s.v <> 2 AND ... AND s.v <> N
--
-- The DISTINCT keeps the subquery from being pulled up, and the quals
-- reference only its output column, so they all get pushed down into it.
--
-- N is 50000 by default, and can be changed with psql -v N=20000.  With
-- the default max_stack_depth (2MB), planning fails with N = 22000 or more
-- before the change, in an -O2 build without assertions.
--
-- Times in that build, with the default configuration (medians of 3 runs;
-- query time from \timing, planning and execution times from EXPLAIN
-- ANALYZE), before and after the change:
--
--                          query   planning  execution
--   N = 20000, before     231 ms     167 ms      25 ms
--   N = 20000, after      143 ms      91 ms      24 ms
--   N = 50000, before    ERROR:  stack depth limit exceeded
--   N = 50000, after      669 ms     481 ms      86 ms
--   N = 100000, after    2362 ms    2034 ms     191 ms
--
-- The query returns 1 whenever it doesn't fail, and with N = 20000 the
-- plan is the same before and after the change.
--
-- Run as: psql -X -f reproducers/subquery-quals.sql

\set QUIET on
SET client_min_messages = warning;
DROP SCHEMA IF EXISTS subquery_quals CASCADE;
RESET client_min_messages;
CREATE SCHEMA subquery_quals;
SET search_path = subquery_quals;

-- The VACUUM below has to mark all pages all-visible, or the plan may vary
-- between runs.  Autovacuum is disabled on the tables and the inserts are
-- committed synchronously, as either could prevent that.
SET synchronous_commit = on;
CREATE TABLE a (id integer NOT NULL, v integer NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO a (id, v)
SELECT i, i % 100 FROM generate_series(1, 10000) AS s(i);
ALTER TABLE a ADD PRIMARY KEY (id);

CREATE TABLE b (id integer NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO b (id)
SELECT i FROM generate_series(1, 10000) AS s(i);
ALTER TABLE b ADD PRIMARY KEY (id);

VACUUM (ANALYZE) a, b;

-- Runs EXPLAIN ANALYZE on the query, and shortens the long lines of the
-- output, as the Filter of the scan on a lists all the N quals.
CREATE FUNCTION explain_brief(query text) RETURNS SETOF text
LANGUAGE plpgsql AS $$
DECLARE
  line text;
BEGIN
  FOR line IN EXECUTE
    'EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, BUFFERS OFF) ' || query
  LOOP
    IF length(line) > 76 THEN
      line := left(line, 72) || ' ...';
    END IF;
    RETURN NEXT line;
  END LOOP;
END
$$;

\if :{?N}
\else
\set N 50000
\endif

-- generate the query, with N quals
SELECT format('SELECT count(*)
  FROM (SELECT DISTINCT a.v FROM a JOIN b ON b.id = a.id) s
 WHERE %s', string_agg(format('s.v <> %s', i), ' AND ')) AS query
  FROM generate_series(1, :N) AS g(i) \gset
\set QUIET off

\timing on

-- the query (planning and execution)
:query;

-- planning and execution times, and the plan
SELECT * FROM explain_brief(:'query') AS "QUERY PLAN";
