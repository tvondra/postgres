-- Planning a join can take a long time when the paths for the joins can be
-- parameterized by a relation, and an equivalence class has many members
-- computable from that relation, none of them a Var.  For every
-- parameterized join path, the planner generates the join clauses implied
-- by the equivalence class, searching for the best pair of an outer and an
-- inner member, and it used to look up the equality operator for each pair
-- it checked, and whether that's hashjoinable, in the syscache.
--
-- Creates the schema eclass_operators (dropping it first) with 14 tables,
-- fills them with deterministic data, adds primary keys, analyzes the
-- tables, and then runs this query:
--
--   SELECT count(*)
--     FROM x
--    WHERE EXISTS (SELECT 1 FROM t1, t2, ..., t13
--                   WHERE t1.id = t2.id AND ... AND t1.id = t13.id
--                     AND t1.id = coalesce(x.a, 1) AND ...
--                     AND t1.id = coalesce(x.a, 32))
--
-- All the ids and the 32 coalesce() expressions are members of one
-- equivalence class, and the semijoin allows the paths for the joins of
-- the t's to be parameterized by x.  The members computable from x are the
-- 32 expressions, so the search checks 32 pairs for every t in the join.
-- There are 13 t's, at least geqo_threshold, so GEQO plans their joins.
-- The planner does the search 250 thousand times and checks 18 million
-- pairs, and before the change, the 54 million syscache lookups take about
-- three quarters of the planning time.
--
-- The primary keys are needed: without them, the paths for the joins of
-- the t's can't be parameterized by x, and planning takes about 25 ms.
--
-- Times in an -O2 build without assertions, with the default
-- configuration (medians of 3 runs; query time from \timing, planning and
-- execution times from EXPLAIN ANALYZE), before and after the change:
--
--             query   planning  execution
--   before  1698 ms    1623 ms      99 ms
--   after    467 ms     366 ms     104 ms
--
-- The query returns 6301 both times, and the plan is the same too.
--
-- Run as: psql -X -f reproducers/eclass-operators.sql

\set QUIET on
SET client_min_messages = warning;
DROP SCHEMA IF EXISTS eclass_operators CASCADE;
RESET client_min_messages;
CREATE SCHEMA eclass_operators;
SET search_path = eclass_operators;

-- The VACUUM below has to mark all pages all-visible, or the plan may vary
-- between runs.  Autovacuum is disabled on the tables and the inserts are
-- committed synchronously, as either could prevent that.
SET synchronous_commit = on;
CREATE TABLE x (id integer NOT NULL, a integer, pad text NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO x (id, a, pad)
SELECT i,
       CASE WHEN i % 10 = 0 THEN NULL ELSE (i * 7919) % 20000 + 1 END,
       md5(i::text)
  FROM generate_series(1, 10000) AS s(i);
ALTER TABLE x ADD PRIMARY KEY (id);

CREATE TABLE t1 (id integer NOT NULL, pad text NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO t1 (id, pad)
SELECT i, md5((i + 1)::text) FROM generate_series(1, 20000) AS s(i);
ALTER TABLE t1 ADD PRIMARY KEY (id);

CREATE TABLE t2 (id integer NOT NULL, pad text NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO t2 (id, pad)
SELECT i, md5((i + 2)::text) FROM generate_series(1, 19500) AS s(i);
ALTER TABLE t2 ADD PRIMARY KEY (id);

CREATE TABLE t3 (id integer NOT NULL, pad text NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO t3 (id, pad)
SELECT i, md5((i + 3)::text) FROM generate_series(1, 19000) AS s(i);
ALTER TABLE t3 ADD PRIMARY KEY (id);

CREATE TABLE t4 (id integer NOT NULL, pad text NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO t4 (id, pad)
SELECT i, md5((i + 4)::text) FROM generate_series(1, 18500) AS s(i);
ALTER TABLE t4 ADD PRIMARY KEY (id);

CREATE TABLE t5 (id integer NOT NULL, pad text NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO t5 (id, pad)
SELECT i, md5((i + 5)::text) FROM generate_series(1, 18000) AS s(i);
ALTER TABLE t5 ADD PRIMARY KEY (id);

CREATE TABLE t6 (id integer NOT NULL, pad text NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO t6 (id, pad)
SELECT i, md5((i + 6)::text) FROM generate_series(1, 17500) AS s(i);
ALTER TABLE t6 ADD PRIMARY KEY (id);

CREATE TABLE t7 (id integer NOT NULL, pad text NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO t7 (id, pad)
SELECT i, md5((i + 7)::text) FROM generate_series(1, 17000) AS s(i);
ALTER TABLE t7 ADD PRIMARY KEY (id);

CREATE TABLE t8 (id integer NOT NULL, pad text NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO t8 (id, pad)
SELECT i, md5((i + 8)::text) FROM generate_series(1, 16500) AS s(i);
ALTER TABLE t8 ADD PRIMARY KEY (id);

CREATE TABLE t9 (id integer NOT NULL, pad text NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO t9 (id, pad)
SELECT i, md5((i + 9)::text) FROM generate_series(1, 16000) AS s(i);
ALTER TABLE t9 ADD PRIMARY KEY (id);

CREATE TABLE t10 (id integer NOT NULL, pad text NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO t10 (id, pad)
SELECT i, md5((i + 10)::text) FROM generate_series(1, 15500) AS s(i);
ALTER TABLE t10 ADD PRIMARY KEY (id);

CREATE TABLE t11 (id integer NOT NULL, pad text NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO t11 (id, pad)
SELECT i, md5((i + 11)::text) FROM generate_series(1, 15000) AS s(i);
ALTER TABLE t11 ADD PRIMARY KEY (id);

CREATE TABLE t12 (id integer NOT NULL, pad text NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO t12 (id, pad)
SELECT i, md5((i + 12)::text) FROM generate_series(1, 14500) AS s(i);
ALTER TABLE t12 ADD PRIMARY KEY (id);

CREATE TABLE t13 (id integer NOT NULL, pad text NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO t13 (id, pad)
SELECT i, md5((i + 13)::text) FROM generate_series(1, 14000) AS s(i);
ALTER TABLE t13 ADD PRIMARY KEY (id);

VACUUM (ANALYZE) x, t1, t2, t3, t4, t5, t6, t7, t8, t9, t10, t11, t12, t13;

-- The defaults, in case the server is configured differently.  With these,
-- GEQO plans the join of the 13 tables in the subquery.
SET geqo = on;
SET geqo_threshold = 12;
SET geqo_effort = 5;
SET geqo_seed = 0;
SET from_collapse_limit = 8;
SET join_collapse_limit = 8;
\set QUIET off

\timing on

-- the query (planning and execution)
SELECT count(*)
  FROM x
 WHERE EXISTS (SELECT 1
                 FROM t1, t2, t3, t4, t5, t6, t7, t8, t9, t10, t11, t12, t13
                WHERE t1.id = t2.id AND t1.id = t3.id AND t1.id = t4.id
                  AND t1.id = t5.id AND t1.id = t6.id AND t1.id = t7.id
                  AND t1.id = t8.id AND t1.id = t9.id AND t1.id = t10.id
                  AND t1.id = t11.id AND t1.id = t12.id AND t1.id = t13.id
                  AND t1.id = coalesce(x.a, 1) AND t1.id = coalesce(x.a, 2)
                  AND t1.id = coalesce(x.a, 3) AND t1.id = coalesce(x.a, 4)
                  AND t1.id = coalesce(x.a, 5) AND t1.id = coalesce(x.a, 6)
                  AND t1.id = coalesce(x.a, 7) AND t1.id = coalesce(x.a, 8)
                  AND t1.id = coalesce(x.a, 9) AND t1.id = coalesce(x.a, 10)
                  AND t1.id = coalesce(x.a, 11) AND t1.id = coalesce(x.a, 12)
                  AND t1.id = coalesce(x.a, 13) AND t1.id = coalesce(x.a, 14)
                  AND t1.id = coalesce(x.a, 15) AND t1.id = coalesce(x.a, 16)
                  AND t1.id = coalesce(x.a, 17) AND t1.id = coalesce(x.a, 18)
                  AND t1.id = coalesce(x.a, 19) AND t1.id = coalesce(x.a, 20)
                  AND t1.id = coalesce(x.a, 21) AND t1.id = coalesce(x.a, 22)
                  AND t1.id = coalesce(x.a, 23) AND t1.id = coalesce(x.a, 24)
                  AND t1.id = coalesce(x.a, 25) AND t1.id = coalesce(x.a, 26)
                  AND t1.id = coalesce(x.a, 27) AND t1.id = coalesce(x.a, 28)
                  AND t1.id = coalesce(x.a, 29) AND t1.id = coalesce(x.a, 30)
                  AND t1.id = coalesce(x.a, 31) AND t1.id = coalesce(x.a, 32));

-- planning and execution times, and the plan
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF, BUFFERS OFF)
SELECT count(*)
  FROM x
 WHERE EXISTS (SELECT 1
                 FROM t1, t2, t3, t4, t5, t6, t7, t8, t9, t10, t11, t12, t13
                WHERE t1.id = t2.id AND t1.id = t3.id AND t1.id = t4.id
                  AND t1.id = t5.id AND t1.id = t6.id AND t1.id = t7.id
                  AND t1.id = t8.id AND t1.id = t9.id AND t1.id = t10.id
                  AND t1.id = t11.id AND t1.id = t12.id AND t1.id = t13.id
                  AND t1.id = coalesce(x.a, 1) AND t1.id = coalesce(x.a, 2)
                  AND t1.id = coalesce(x.a, 3) AND t1.id = coalesce(x.a, 4)
                  AND t1.id = coalesce(x.a, 5) AND t1.id = coalesce(x.a, 6)
                  AND t1.id = coalesce(x.a, 7) AND t1.id = coalesce(x.a, 8)
                  AND t1.id = coalesce(x.a, 9) AND t1.id = coalesce(x.a, 10)
                  AND t1.id = coalesce(x.a, 11) AND t1.id = coalesce(x.a, 12)
                  AND t1.id = coalesce(x.a, 13) AND t1.id = coalesce(x.a, 14)
                  AND t1.id = coalesce(x.a, 15) AND t1.id = coalesce(x.a, 16)
                  AND t1.id = coalesce(x.a, 17) AND t1.id = coalesce(x.a, 18)
                  AND t1.id = coalesce(x.a, 19) AND t1.id = coalesce(x.a, 20)
                  AND t1.id = coalesce(x.a, 21) AND t1.id = coalesce(x.a, 22)
                  AND t1.id = coalesce(x.a, 23) AND t1.id = coalesce(x.a, 24)
                  AND t1.id = coalesce(x.a, 25) AND t1.id = coalesce(x.a, 26)
                  AND t1.id = coalesce(x.a, 27) AND t1.id = coalesce(x.a, 28)
                  AND t1.id = coalesce(x.a, 29) AND t1.id = coalesce(x.a, 30)
                  AND t1.id = coalesce(x.a, 31) AND t1.id = coalesce(x.a, 32));
