-- LinDP++ failed to plan queries with a placeholder that references a
-- relation laterally and is evaluated at a join of several relations.
--
-- Creates the schema lindp_indirect_lateral_phv (dropping it first) with
-- four tables, fills them with deterministic data, analyzes the tables,
-- loads lindp, and then runs this query:
--
--   SELECT x.id, ss.v
--     FROM x LEFT JOIN
--          (a CROSS JOIN LATERAL
--             (SELECT coalesce(b.x, c.y, a.x) AS v
--                FROM b JOIN c ON b.id = c.id) ss)
--          ON x.id = a.id;
--
-- The subquery is pulled up, and as coalesce() is not strict and its
-- result may have to go to NULL (it's on the nullable side of the LEFT
-- JOIN), it's wrapped in a placeholder evaluated at {b, c}, referencing a
-- laterally.  The placeholder can only be evaluated once b and c are
-- joined, so the references of b and c to a are indirect, and
-- join_is_legal() allows joining a only to a join relation including both
-- b and c.  But LinDP++ modeled the references as two separate dependent
-- joins, {a} -> {b} and {a} -> {c}, which turned the edge b - c into the
-- hyperedge {a, b} - {c}, so the query graph required joining a to b or c
-- alone, and there was no valid join tree for any linearization.
--
-- Before the change, the EXPLAIN (and then the query) fails with
--
--   ERROR:  LinDP++: no valid join tree for linearization 0 1 2 3
--
-- in builds without assertions, while in assert-enabled builds the backend
-- logs the same message and then fails an assertion (Assert(false) in
-- lindp_failure()), and the server restarts.  After the change, LinDP++
-- joins b and c as a unit before joining a, and the query returns the row
-- 10000 | 505000 | 45000, as with the standard join search
-- (lindp.enabled = off), which the script runs last.
--
-- Run as: psql -X -f reproducers/lindp-indirect-lateral-phv.sql

\set QUIET on
SET client_min_messages = warning;
DROP SCHEMA IF EXISTS lindp_indirect_lateral_phv CASCADE;
RESET client_min_messages;
CREATE SCHEMA lindp_indirect_lateral_phv;
SET search_path = lindp_indirect_lateral_phv;

CREATE TABLE x (id integer, x integer, y integer);
INSERT INTO x (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 100) AS s(i);

CREATE TABLE a (id integer, x integer, y integer);
INSERT INTO a (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 100) AS s(i);

CREATE TABLE b (id integer, x integer, y integer);
INSERT INTO b (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 100) AS s(i);

CREATE TABLE c (id integer, x integer, y integer);
INSERT INTO c (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 100) AS s(i);

ANALYZE x, a, b, c;

-- LinDP++ plans only join searches of at least lindp.min_relations
-- relations (12 by default), so lower it to have it plan this one.
LOAD 'lindp';
SET lindp.min_relations = 2;
\set QUIET off

EXPLAIN (COSTS OFF)
SELECT x.id, ss.v
  FROM x LEFT JOIN
       (a CROSS JOIN LATERAL
          (SELECT coalesce(b.x, c.y, a.x) AS v
             FROM b JOIN c ON b.id = c.id) ss)
       ON x.id = a.id;

SELECT count(*), sum(x.id), sum(ss.v)
  FROM x LEFT JOIN
       (a CROSS JOIN LATERAL
          (SELECT coalesce(b.x, c.y, a.x) AS v
             FROM b JOIN c ON b.id = c.id) ss)
       ON x.id = a.id;

-- the same query, planned by the standard join search
SET lindp.enabled = off;
SELECT count(*), sum(x.id), sum(ss.v)
  FROM x LEFT JOIN
       (a CROSS JOIN LATERAL
          (SELECT coalesce(b.x, c.y, a.x) AS v
             FROM b JOIN c ON b.id = c.id) ss)
       ON x.id = a.id;
