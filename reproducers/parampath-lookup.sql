-- Planning a join can take a long time when the joined relations can be
-- parameterized in many ways, so that their joins get many different
-- parameterizations.  For every parameterized path, the planner looks up
-- the ParamPathInfo for the path's parameterization, and it used to do
-- that by walking the list of all the ParamPathInfos of the relation.
--
-- Creates the schema parampath_lookup (dropping it first) with 14 tables,
-- fills them with deterministic data, adds primary keys and indexes,
-- analyzes the tables, and then runs this query:
--
--   SELECT count(*)
--     FROM x1 JOIN x2 ON x2.id = x1.id ... JOIN x8 ON x8.id = x7.id
--     LEFT JOIN (t1 JOIN t2 ON t2.p = t1.id ... JOIN t6 ON t6.p = t5.id)
--       ON t1.c1 = x1.v AND t1.c2 = x2.v AND t1.c3 = x3.v AND t1.c4 = x4.v
--      AND t2.c1 = x2.v AND t2.c2 = x3.v AND t2.c3 = x4.v AND t2.c4 = x5.v
--      AND ...
--      AND t6.c1 = x6.v AND t6.c2 = x7.v AND t6.c3 = x8.v AND t6.c4 = x1.v
--
-- The query joins 14 tables, more than join_collapse_limit, so the 6 t's
-- on the right-hand side of the LEFT JOIN are joined as a separate
-- subproblem.  The join condition references all the t's, so the join
-- search considers joins of all subsets of them, and the LEFT JOIN allows
-- the paths for those joins to be parameterized by any of the x's.  Each t
-- has an index on (c1, c2, c3, c4), and compares those with v of four
-- different x's, so an index scan on it can be parameterized by several
-- different sets of those x's.  A join path's parameterization is the
-- union of those of its input paths, so the joins of the t's get many
-- different parameterizations, up to 844 for one of them.  Before the
-- change, the planner looks up a ParamPathInfo 3.3 million times, and
-- compares 700 million sets of relids doing that.
--
-- The indexes on (c1, c2, c3, c4) are needed: without them, the joins of
-- the t's can't be parameterized by the x's, and planning takes about
-- 25 ms.
--
-- Times and memory in an -O2 build without assertions, with the default
-- configuration (medians of 3 runs; query time from \timing, planning and
-- execution times from EXPLAIN ANALYZE, and the memory used by the planner
-- from EXPLAIN (MEMORY)), before and after the change:
--
--             query   planning  execution    memory
--   before  7282 ms    7296 ms       7 ms   1474 MB
--   after   5245 ms    5269 ms       7 ms   1474 MB
--
-- The query returns 1000 both times, and the plan is the same too.
--
-- Run as: psql -X -f reproducers/parampath-lookup.sql

\set QUIET on
SET client_min_messages = warning;
DROP SCHEMA IF EXISTS parampath_lookup CASCADE;
RESET client_min_messages;
CREATE SCHEMA parampath_lookup;
SET search_path = parampath_lookup;

-- The VACUUM below has to mark all pages all-visible, or the plan may vary
-- between runs.  Autovacuum is disabled on the tables and the inserts are
-- committed synchronously, as either could prevent that.
SET synchronous_commit = on;
CREATE TABLE x1 (id integer NOT NULL, v integer NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO x1 (id, v)
SELECT i, (i * 7) % 100 + 1 FROM generate_series(1, 1000) AS s(i);
ALTER TABLE x1 ADD PRIMARY KEY (id);

CREATE TABLE x2 (id integer NOT NULL, v integer NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO x2 (id, v)
SELECT i, (i * 11) % 100 + 1 FROM generate_series(1, 1000) AS s(i);
ALTER TABLE x2 ADD PRIMARY KEY (id);

CREATE TABLE x3 (id integer NOT NULL, v integer NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO x3 (id, v)
SELECT i, (i * 13) % 100 + 1 FROM generate_series(1, 1000) AS s(i);
ALTER TABLE x3 ADD PRIMARY KEY (id);

CREATE TABLE x4 (id integer NOT NULL, v integer NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO x4 (id, v)
SELECT i, (i * 17) % 100 + 1 FROM generate_series(1, 1000) AS s(i);
ALTER TABLE x4 ADD PRIMARY KEY (id);

CREATE TABLE x5 (id integer NOT NULL, v integer NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO x5 (id, v)
SELECT i, (i * 19) % 100 + 1 FROM generate_series(1, 1000) AS s(i);
ALTER TABLE x5 ADD PRIMARY KEY (id);

CREATE TABLE x6 (id integer NOT NULL, v integer NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO x6 (id, v)
SELECT i, (i * 23) % 100 + 1 FROM generate_series(1, 1000) AS s(i);
ALTER TABLE x6 ADD PRIMARY KEY (id);

CREATE TABLE x7 (id integer NOT NULL, v integer NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO x7 (id, v)
SELECT i, (i * 29) % 100 + 1 FROM generate_series(1, 1000) AS s(i);
ALTER TABLE x7 ADD PRIMARY KEY (id);

CREATE TABLE x8 (id integer NOT NULL, v integer NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO x8 (id, v)
SELECT i, (i * 31) % 100 + 1 FROM generate_series(1, 1000) AS s(i);
ALTER TABLE x8 ADD PRIMARY KEY (id);

CREATE TABLE t1 (id integer NOT NULL, p integer NOT NULL,
                 c1 integer NOT NULL, c2 integer NOT NULL,
                 c3 integer NOT NULL, c4 integer NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO t1 (id, p, c1, c2, c3, c4)
SELECT i, (i * 31) % 10000 + 1, (i * 37) % 100 + 1, (i * 41) % 100 + 1,
       (i * 43) % 100 + 1, (i * 47) % 100 + 1
  FROM generate_series(1, 10000) AS s(i);
ALTER TABLE t1 ADD PRIMARY KEY (id);
CREATE INDEX ON t1 (p);
CREATE INDEX ON t1 (c1, c2, c3, c4);

CREATE TABLE t2 (id integer NOT NULL, p integer NOT NULL,
                 c1 integer NOT NULL, c2 integer NOT NULL,
                 c3 integer NOT NULL, c4 integer NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO t2 (id, p, c1, c2, c3, c4)
SELECT i, (i * 31) % 10000 + 1, (i * 53) % 100 + 1, (i * 59) % 100 + 1,
       (i * 61) % 100 + 1, (i * 67) % 100 + 1
  FROM generate_series(1, 10000) AS s(i);
ALTER TABLE t2 ADD PRIMARY KEY (id);
CREATE INDEX ON t2 (p);
CREATE INDEX ON t2 (c1, c2, c3, c4);

CREATE TABLE t3 (id integer NOT NULL, p integer NOT NULL,
                 c1 integer NOT NULL, c2 integer NOT NULL,
                 c3 integer NOT NULL, c4 integer NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO t3 (id, p, c1, c2, c3, c4)
SELECT i, (i * 31) % 10000 + 1, (i * 71) % 100 + 1, (i * 73) % 100 + 1,
       (i * 79) % 100 + 1, (i * 83) % 100 + 1
  FROM generate_series(1, 10000) AS s(i);
ALTER TABLE t3 ADD PRIMARY KEY (id);
CREATE INDEX ON t3 (p);
CREATE INDEX ON t3 (c1, c2, c3, c4);

CREATE TABLE t4 (id integer NOT NULL, p integer NOT NULL,
                 c1 integer NOT NULL, c2 integer NOT NULL,
                 c3 integer NOT NULL, c4 integer NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO t4 (id, p, c1, c2, c3, c4)
SELECT i, (i * 31) % 10000 + 1, (i * 89) % 100 + 1, (i * 97) % 100 + 1,
       (i * 101) % 100 + 1, (i * 103) % 100 + 1
  FROM generate_series(1, 10000) AS s(i);
ALTER TABLE t4 ADD PRIMARY KEY (id);
CREATE INDEX ON t4 (p);
CREATE INDEX ON t4 (c1, c2, c3, c4);

CREATE TABLE t5 (id integer NOT NULL, p integer NOT NULL,
                 c1 integer NOT NULL, c2 integer NOT NULL,
                 c3 integer NOT NULL, c4 integer NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO t5 (id, p, c1, c2, c3, c4)
SELECT i, (i * 31) % 10000 + 1, (i * 107) % 100 + 1, (i * 109) % 100 + 1,
       (i * 113) % 100 + 1, (i * 127) % 100 + 1
  FROM generate_series(1, 10000) AS s(i);
ALTER TABLE t5 ADD PRIMARY KEY (id);
CREATE INDEX ON t5 (p);
CREATE INDEX ON t5 (c1, c2, c3, c4);

CREATE TABLE t6 (id integer NOT NULL, p integer NOT NULL,
                 c1 integer NOT NULL, c2 integer NOT NULL,
                 c3 integer NOT NULL, c4 integer NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO t6 (id, p, c1, c2, c3, c4)
SELECT i, (i * 31) % 10000 + 1, (i * 131) % 100 + 1, (i * 137) % 100 + 1,
       (i * 139) % 100 + 1, (i * 149) % 100 + 1
  FROM generate_series(1, 10000) AS s(i);
ALTER TABLE t6 ADD PRIMARY KEY (id);
CREATE INDEX ON t6 (p);
CREATE INDEX ON t6 (c1, c2, c3, c4);

VACUUM (ANALYZE) x1, x2, x3, x4, x5, x6, x7, x8, t1, t2, t3, t4, t5, t6;

-- The defaults, in case the server is configured differently.  With these,
-- the join of the 6 t's is planned as a separate subproblem.
SET geqo = on;
SET geqo_threshold = 12;
SET from_collapse_limit = 8;
SET join_collapse_limit = 8;
\set QUIET off

\timing on

-- the query (planning and execution)
SELECT count(*)
  FROM x1
  JOIN x2 ON x2.id = x1.id
  JOIN x3 ON x3.id = x2.id
  JOIN x4 ON x4.id = x3.id
  JOIN x5 ON x5.id = x4.id
  JOIN x6 ON x6.id = x5.id
  JOIN x7 ON x7.id = x6.id
  JOIN x8 ON x8.id = x7.id
  LEFT JOIN (t1
             JOIN t2 ON t2.p = t1.id
             JOIN t3 ON t3.p = t2.id
             JOIN t4 ON t4.p = t3.id
             JOIN t5 ON t5.p = t4.id
             JOIN t6 ON t6.p = t5.id)
    ON t1.c1 = x1.v AND t1.c2 = x2.v AND t1.c3 = x3.v AND t1.c4 = x4.v
   AND t2.c1 = x2.v AND t2.c2 = x3.v AND t2.c3 = x4.v AND t2.c4 = x5.v
   AND t3.c1 = x3.v AND t3.c2 = x4.v AND t3.c3 = x5.v AND t3.c4 = x6.v
   AND t4.c1 = x4.v AND t4.c2 = x5.v AND t4.c3 = x6.v AND t4.c4 = x7.v
   AND t5.c1 = x5.v AND t5.c2 = x6.v AND t5.c3 = x7.v AND t5.c4 = x8.v
   AND t6.c1 = x6.v AND t6.c2 = x7.v AND t6.c3 = x8.v AND t6.c4 = x1.v;

-- planning and execution times, planner memory, and the plan
EXPLAIN (ANALYZE, MEMORY, COSTS OFF, TIMING OFF, BUFFERS OFF)
SELECT count(*)
  FROM x1
  JOIN x2 ON x2.id = x1.id
  JOIN x3 ON x3.id = x2.id
  JOIN x4 ON x4.id = x3.id
  JOIN x5 ON x5.id = x4.id
  JOIN x6 ON x6.id = x5.id
  JOIN x7 ON x7.id = x6.id
  JOIN x8 ON x8.id = x7.id
  LEFT JOIN (t1
             JOIN t2 ON t2.p = t1.id
             JOIN t3 ON t3.p = t2.id
             JOIN t4 ON t4.p = t3.id
             JOIN t5 ON t5.p = t4.id
             JOIN t6 ON t6.p = t5.id)
    ON t1.c1 = x1.v AND t1.c2 = x2.v AND t1.c3 = x3.v AND t1.c4 = x4.v
   AND t2.c1 = x2.v AND t2.c2 = x3.v AND t2.c3 = x4.v AND t2.c4 = x5.v
   AND t3.c1 = x3.v AND t3.c2 = x4.v AND t3.c3 = x5.v AND t3.c4 = x6.v
   AND t4.c1 = x4.v AND t4.c2 = x5.v AND t4.c3 = x6.v AND t4.c4 = x7.v
   AND t5.c1 = x5.v AND t5.c2 = x6.v AND t5.c3 = x7.v AND t5.c4 = x8.v
   AND t6.c1 = x6.v AND t6.c2 = x7.v AND t6.c3 = x8.v AND t6.c4 = x1.v;
