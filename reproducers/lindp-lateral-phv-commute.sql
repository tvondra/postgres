-- LinDP++ failed to plan queries with a placeholder that references a
-- relation laterally and is evaluated above an outer join commuting with
-- a lower outer join (outer join identity 3).
--
-- Creates the schema lindp_lateral_phv_commute (dropping it first) with
-- six tables, fills them with deterministic data, analyzes the tables,
-- loads lindp, and then runs this query:
--
--   SELECT a.id, b.id, x.id, f.id, s.v
--     FROM e
--          LEFT JOIN (x
--            JOIN ((a LEFT JOIN (b JOIN c ON b.y = c.id) ON a.y = b.x)
--                  LEFT JOIN f ON f.x = b.x
--                  CROSS JOIN LATERAL (SELECT coalesce(f.id, x.y) AS v) s)
--            ON x.id = a.id)
--          ON e.id = x.id;
--
-- The clause f.x = b.x is strict for b, so the join to f (oj) commutes
-- with the lower join to (b JOIN c), and the coalesce() is wrapped in a
-- placeholder evaluated at {f, oj}, referencing x laterally.  The planner
-- adds oj to a join relation only once the lower join is performed too,
-- so the placeholder can be evaluated (and the references to x become
-- direct) only for a join relation including a, b, c and f, and
-- join_is_legal() rejects joining x to a join relation including f before
-- that.  But LinDP++ mapped oj only to the inputs of the join to f,
-- {b, f}, and merged that into the right-hand side of the lower join, so
-- it joined {b, c, f} as a unit before joining x, and the edge of the
-- lower join in the query graph became {a, x} - {b, c, f}.  So the query
-- graph required joining x to a before joining a to {b, c, f}, while
-- join_is_legal() requires the opposite, and there was no valid join tree
-- for any linearization.
--
-- Before the change, the EXPLAIN (and then the query) fails with
--
--   ERROR:  LinDP++: no valid join tree for linearization 0 1 2 4 3 5
--
-- in builds without assertions, while in assert-enabled builds the backend
-- logs the same message and then fails an assertion (Assert(false) in
-- lindp_failure()), and the server restarts.  After the change, LinDP++
-- maps oj also to the inputs of the lower join, and the query returns the
-- row 528 | 5580 | 12474 | 5580 | 15474 | 15474, as with the standard
-- join search (lindp.enabled = off), which the script runs last.
--
-- Run as: psql -X -f reproducers/lindp-lateral-phv-commute.sql

\set QUIET on
SET client_min_messages = warning;
DROP SCHEMA IF EXISTS lindp_lateral_phv_commute CASCADE;
RESET client_min_messages;
CREATE SCHEMA lindp_lateral_phv_commute;
SET search_path = lindp_lateral_phv_commute;

CREATE TABLE a (id integer, x integer, y integer);
INSERT INTO a (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 100) AS s(i);

CREATE TABLE b (id integer, x integer, y integer);
INSERT INTO b (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 50) AS s(i);

CREATE TABLE c (id integer, x integer, y integer);
INSERT INTO c (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 40) AS s(i);

CREATE TABLE e (id integer, x integer, y integer);
INSERT INTO e (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 20) AS s(i);

CREATE TABLE f (id integer, x integer, y integer);
INSERT INTO f (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 60) AS s(i);

CREATE TABLE x (id integer, x integer, y integer);
INSERT INTO x (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 80) AS s(i);

ANALYZE a, b, c, e, f, x;

-- LinDP++ plans only join searches of at least lindp.min_relations
-- relations (12 by default), so lower it to have it plan this one.
LOAD 'lindp';
SET lindp.min_relations = 2;
\set QUIET off

EXPLAIN (COSTS OFF)
SELECT a.id, b.id, x.id, f.id, s.v
  FROM e
       LEFT JOIN (x
         JOIN ((a LEFT JOIN (b JOIN c ON b.y = c.id) ON a.y = b.x)
               LEFT JOIN f ON f.x = b.x
               CROSS JOIN LATERAL (SELECT coalesce(f.id, x.y) AS v) s)
         ON x.id = a.id)
       ON e.id = x.id;

SELECT count(*), sum(a.id), sum(b.id), sum(x.id), sum(f.id), sum(s.v)
  FROM e
       LEFT JOIN (x
         JOIN ((a LEFT JOIN (b JOIN c ON b.y = c.id) ON a.y = b.x)
               LEFT JOIN f ON f.x = b.x
               CROSS JOIN LATERAL (SELECT coalesce(f.id, x.y) AS v) s)
         ON x.id = a.id)
       ON e.id = x.id;

-- the same query, planned by the standard join search
SET lindp.enabled = off;
SELECT count(*), sum(a.id), sum(b.id), sum(x.id), sum(f.id), sum(s.v)
  FROM e
       LEFT JOIN (x
         JOIN ((a LEFT JOIN (b JOIN c ON b.y = c.id) ON a.y = b.x)
               LEFT JOIN f ON f.x = b.x
               CROSS JOIN LATERAL (SELECT coalesce(f.id, x.y) AS v) s)
         ON x.id = a.id)
       ON e.id = x.id;
