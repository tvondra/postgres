-- LinDP++ failed to plan queries with a placeholder that references a
-- relation laterally and is evaluated above an outer join.
--
-- Creates the schema lindp_lateral_phv_outer_join (dropping it first) with
-- four tables, fills them with deterministic data, analyzes the tables,
-- loads lindp, and then runs this query:
--
--   SELECT x.id, ss.v
--     FROM x LEFT JOIN
--          (a CROSS JOIN LATERAL
--             (SELECT coalesce(c.y, a.y) AS v
--                FROM b LEFT JOIN c ON b.x = c.x + 5) ss)
--          ON x.id = a.id;
--
-- The coalesce() is wrapped in a placeholder referencing a laterally, and
-- as it uses c.y, nulled by the join to c (oj), it's evaluated at {c, oj},
-- i.e. above that join.  So the reference of c to a is indirect, and
-- becomes direct only for a join relation including both b and c, and
-- join_is_legal() rejects joining c to a before b.  LinDP++ joins the
-- relations a lateral placeholder is evaluated at as a unit (a rigid set),
-- but it considered only the base relations in the evaluation site, i.e.
-- just c.  So there was no rigid set, c became a dependent join of a, and
-- the edge of the outer join turned into the hyperedge {a, b} - {c}, which
-- join_is_legal() rejects, so there was no valid join tree for any
-- linearization.
--
-- Before the change, the EXPLAIN (and then the query) fails with
--
--   ERROR:  LinDP++: no valid join tree for linearization 0 3 1 2
--
-- in builds without assertions, while in assert-enabled builds the backend
-- logs the same message and then fails an assertion (Assert(false) in
-- lindp_failure()), and the server restarts.  After the change, LinDP++
-- maps the outer join to its inputs, joins b and c as a unit before
-- joining a, and the query returns the row 55000 | 2777500 | 161850, as
-- with the standard join search (lindp.enabled = off), which the script
-- runs last.
--
-- Run as: psql -X -f reproducers/lindp-lateral-phv-outer-join.sql

\set QUIET on
SET client_min_messages = warning;
DROP SCHEMA IF EXISTS lindp_lateral_phv_outer_join CASCADE;
RESET client_min_messages;
CREATE SCHEMA lindp_lateral_phv_outer_join;
SET search_path = lindp_lateral_phv_outer_join;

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
          (SELECT coalesce(c.y, a.y) AS v
             FROM b LEFT JOIN c ON b.x = c.x + 5) ss)
       ON x.id = a.id;

SELECT count(*), sum(x.id), sum(ss.v)
  FROM x LEFT JOIN
       (a CROSS JOIN LATERAL
          (SELECT coalesce(c.y, a.y) AS v
             FROM b LEFT JOIN c ON b.x = c.x + 5) ss)
       ON x.id = a.id;

-- the same query, planned by the standard join search
SET lindp.enabled = off;
SELECT count(*), sum(x.id), sum(ss.v)
  FROM x LEFT JOIN
       (a CROSS JOIN LATERAL
          (SELECT coalesce(c.y, a.y) AS v
             FROM b LEFT JOIN c ON b.x = c.x + 5) ss)
       ON x.id = a.id;
