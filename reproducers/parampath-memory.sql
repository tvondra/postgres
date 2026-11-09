-- Planning a join can take a lot of memory when the join search builds
-- many parameterized join paths.  The planner used to allocate temporary
-- relid sets and lists for each of them, and not free them until the end
-- of planning, even when add_path() rejected the path.
--
-- Creates the schema parampath_memory (dropping it first) with 14 tables,
-- fills them with deterministic data, adds primary keys and indexes,
-- analyzes the tables, and then runs this query:
--
--   SELECT count(*)
--     FROM x1 JOIN x2 ON x2.id = x1.id ... JOIN x6 ON x6.id = x5.id
--     LEFT JOIN (t1 JOIN t2 ON t2.p = t1.id ... JOIN t8 ON t8.p = t7.id)
--       ON t1.c1 = x1.v AND t1.c2 = x2.v AND t2.c1 = x2.v AND t2.c2 = x3.v
--      AND ... AND t8.c1 = x2.v AND t8.c2 = x3.v
--
-- The query joins 14 tables, more than join_collapse_limit, so the 8 t's
-- on the right-hand side of the LEFT JOIN are joined as a separate
-- subproblem.  The join condition references all the t's, so the join
-- search considers joins of all subsets of them, and the LEFT JOIN allows
-- the paths for those joins to be parameterized by any of the x's.  Each t
-- has an index on (c1, c2), and compares c1 and c2 with v of two different
-- x's, so an index scan on it can be parameterized by either or both of
-- them.  A join path's parameterization is the union of those of its input
-- paths, so the joins of the t's get many different parameterizations, up
-- to 464 for one of them.  The join search considers 12.9 million
-- parameterized join paths, add_path_precheck() rejects all but 219
-- thousand of them, and add_path() rejects most of those.
--
-- Times and memory in an -O2 build without assertions, with the default
-- configuration (medians of 3 runs; query time from \timing, planning and
-- execution times from EXPLAIN ANALYZE, and the memory used by the planner
-- from EXPLAIN (MEMORY)), before and after the change:
--
--             query   planning  execution    memory
--   before  3216 ms    3202 ms      12 ms     97 MB
--   after   3209 ms    3187 ms      12 ms     72 MB
--
-- The query returns 1000 both times, and the plan is the same too.
--
-- Run as: psql -X -f reproducers/parampath-memory.sql

\set QUIET on
SET client_min_messages = warning;
DROP SCHEMA IF EXISTS parampath_memory CASCADE;
RESET client_min_messages;
CREATE SCHEMA parampath_memory;
SET search_path = parampath_memory;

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

CREATE TABLE t1 (id integer NOT NULL, p integer NOT NULL,
                 c1 integer NOT NULL, c2 integer NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO t1 (id, p, c1, c2)
SELECT i, (i * 31) % 10000 + 1, (i * 29) % 100 + 1, (i * 31) % 100 + 1
  FROM generate_series(1, 10000) AS s(i);
ALTER TABLE t1 ADD PRIMARY KEY (id);
CREATE INDEX ON t1 (p);
CREATE INDEX ON t1 (c1, c2);

CREATE TABLE t2 (id integer NOT NULL, p integer NOT NULL,
                 c1 integer NOT NULL, c2 integer NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO t2 (id, p, c1, c2)
SELECT i, (i * 31) % 10000 + 1, (i * 37) % 100 + 1, (i * 41) % 100 + 1
  FROM generate_series(1, 10000) AS s(i);
ALTER TABLE t2 ADD PRIMARY KEY (id);
CREATE INDEX ON t2 (p);
CREATE INDEX ON t2 (c1, c2);

CREATE TABLE t3 (id integer NOT NULL, p integer NOT NULL,
                 c1 integer NOT NULL, c2 integer NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO t3 (id, p, c1, c2)
SELECT i, (i * 31) % 10000 + 1, (i * 43) % 100 + 1, (i * 47) % 100 + 1
  FROM generate_series(1, 10000) AS s(i);
ALTER TABLE t3 ADD PRIMARY KEY (id);
CREATE INDEX ON t3 (p);
CREATE INDEX ON t3 (c1, c2);

CREATE TABLE t4 (id integer NOT NULL, p integer NOT NULL,
                 c1 integer NOT NULL, c2 integer NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO t4 (id, p, c1, c2)
SELECT i, (i * 31) % 10000 + 1, (i * 53) % 100 + 1, (i * 59) % 100 + 1
  FROM generate_series(1, 10000) AS s(i);
ALTER TABLE t4 ADD PRIMARY KEY (id);
CREATE INDEX ON t4 (p);
CREATE INDEX ON t4 (c1, c2);

CREATE TABLE t5 (id integer NOT NULL, p integer NOT NULL,
                 c1 integer NOT NULL, c2 integer NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO t5 (id, p, c1, c2)
SELECT i, (i * 31) % 10000 + 1, (i * 61) % 100 + 1, (i * 67) % 100 + 1
  FROM generate_series(1, 10000) AS s(i);
ALTER TABLE t5 ADD PRIMARY KEY (id);
CREATE INDEX ON t5 (p);
CREATE INDEX ON t5 (c1, c2);

CREATE TABLE t6 (id integer NOT NULL, p integer NOT NULL,
                 c1 integer NOT NULL, c2 integer NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO t6 (id, p, c1, c2)
SELECT i, (i * 31) % 10000 + 1, (i * 71) % 100 + 1, (i * 73) % 100 + 1
  FROM generate_series(1, 10000) AS s(i);
ALTER TABLE t6 ADD PRIMARY KEY (id);
CREATE INDEX ON t6 (p);
CREATE INDEX ON t6 (c1, c2);

CREATE TABLE t7 (id integer NOT NULL, p integer NOT NULL,
                 c1 integer NOT NULL, c2 integer NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO t7 (id, p, c1, c2)
SELECT i, (i * 31) % 10000 + 1, (i * 79) % 100 + 1, (i * 83) % 100 + 1
  FROM generate_series(1, 10000) AS s(i);
ALTER TABLE t7 ADD PRIMARY KEY (id);
CREATE INDEX ON t7 (p);
CREATE INDEX ON t7 (c1, c2);

CREATE TABLE t8 (id integer NOT NULL, p integer NOT NULL,
                 c1 integer NOT NULL, c2 integer NOT NULL)
  WITH (autovacuum_enabled = off);
INSERT INTO t8 (id, p, c1, c2)
SELECT i, (i * 31) % 10000 + 1, (i * 89) % 100 + 1, (i * 97) % 100 + 1
  FROM generate_series(1, 10000) AS s(i);
ALTER TABLE t8 ADD PRIMARY KEY (id);
CREATE INDEX ON t8 (p);
CREATE INDEX ON t8 (c1, c2);

VACUUM (ANALYZE) x1, x2, x3, x4, x5, x6, t1, t2, t3, t4, t5, t6, t7, t8;

-- The defaults, in case the server is configured differently.  With these,
-- the join of the 8 t's is planned as a separate subproblem.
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
  LEFT JOIN (t1
             JOIN t2 ON t2.p = t1.id
             JOIN t3 ON t3.p = t2.id
             JOIN t4 ON t4.p = t3.id
             JOIN t5 ON t5.p = t4.id
             JOIN t6 ON t6.p = t5.id
             JOIN t7 ON t7.p = t6.id
             JOIN t8 ON t8.p = t7.id)
    ON t1.c1 = x1.v AND t1.c2 = x2.v
   AND t2.c1 = x2.v AND t2.c2 = x3.v
   AND t3.c1 = x3.v AND t3.c2 = x4.v
   AND t4.c1 = x4.v AND t4.c2 = x5.v
   AND t5.c1 = x5.v AND t5.c2 = x6.v
   AND t6.c1 = x6.v AND t6.c2 = x1.v
   AND t7.c1 = x1.v AND t7.c2 = x2.v
   AND t8.c1 = x2.v AND t8.c2 = x3.v;

-- planning and execution times, planner memory, and the plan
EXPLAIN (ANALYZE, MEMORY, COSTS OFF, TIMING OFF, BUFFERS OFF)
SELECT count(*)
  FROM x1
  JOIN x2 ON x2.id = x1.id
  JOIN x3 ON x3.id = x2.id
  JOIN x4 ON x4.id = x3.id
  JOIN x5 ON x5.id = x4.id
  JOIN x6 ON x6.id = x5.id
  LEFT JOIN (t1
             JOIN t2 ON t2.p = t1.id
             JOIN t3 ON t3.p = t2.id
             JOIN t4 ON t4.p = t3.id
             JOIN t5 ON t5.p = t4.id
             JOIN t6 ON t6.p = t5.id
             JOIN t7 ON t7.p = t6.id
             JOIN t8 ON t8.p = t7.id)
    ON t1.c1 = x1.v AND t1.c2 = x2.v
   AND t2.c1 = x2.v AND t2.c2 = x3.v
   AND t3.c1 = x3.v AND t3.c2 = x4.v
   AND t4.c1 = x4.v AND t4.c2 = x5.v
   AND t5.c1 = x5.v AND t5.c2 = x6.v
   AND t6.c1 = x6.v AND t6.c2 = x1.v
   AND t7.c1 = x1.v AND t7.c2 = x2.v
   AND t8.c1 = x2.v AND t8.c2 = x3.v;
