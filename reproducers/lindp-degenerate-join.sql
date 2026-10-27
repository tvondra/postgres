-- LinDP++ failed to plan queries with a special join whose join clause
-- references only its right-hand side, if its left-hand side includes a
-- FULL JOIN on the nullable side of an outer join.
--
-- Creates the schema lindp_degenerate_join (dropping it first) with four
-- tables, fills them with deterministic data, analyzes the tables, loads
-- lindp, and then runs this query:
--
--   SELECT a.id, b.id, c.id
--     FROM (SELECT a.*, 1 AS v FROM a) a
--          LEFT JOIN (b FULL JOIN c ON b.id = c.id)
--          ON a.x = coalesce(b.x, c.x)
--    WHERE EXISTS (SELECT 1 FROM e WHERE e.x = a.v);
--
-- The subquery a is pulled up, so the clause of the semijoin becomes
-- e.x = 1, referencing only its right-hand side.  make_outerjoininfo()
-- makes an empty min_lefthand the whole left-hand side, but first it adds
-- the FULL JOIN overlapping the left-hand side, so the min_lefthand of the
-- semijoin is just {b, c}, the min_righthand of the LEFT JOIN.
-- join_is_legal() allows joining e to {b, c} before performing the LEFT
-- JOIN only if the join to e can be associated into the right-hand side of
-- the LEFT JOIN (outer join identity 3), which requires it to be a LEFT
-- join too, not a semijoin.  But the edge of the semijoin in the query
-- graph was {b, c} - {e}, so the linearization could place e before a,
-- and there's no valid join tree for such a linearization.
--
-- Before the change, the EXPLAIN (and then the query) fails with
--
--   ERROR:  LinDP++: no valid join tree for linearization 1 2 0
--
-- in builds without assertions, while in assert-enabled builds the backend
-- logs the same message and then fails an assertion (Assert(false) in
-- lindp_failure()), and the server restarts.  After the change, LinDP++
-- extends the min_lefthand of the semijoin by both sides of the LEFT
-- JOIN, and the query returns the row 15000 | 7507500 | 505000 | 1005000,
-- as with the standard join search (lindp.enabled = off), which the
-- script runs last.
--
-- Run as: psql -X -f reproducers/lindp-degenerate-join.sql

\set QUIET on
SET client_min_messages = warning;
DROP SCHEMA IF EXISTS lindp_degenerate_join CASCADE;
RESET client_min_messages;
CREATE SCHEMA lindp_degenerate_join;
SET search_path = lindp_degenerate_join;

CREATE TABLE a (id integer, x integer);
INSERT INTO a (id, x)
SELECT i, i % 10 FROM generate_series(1, 1000) AS s(i);

CREATE TABLE b (id integer, x integer);
INSERT INTO b (id, x)
SELECT i, i % 10 FROM generate_series(1, 100) AS s(i);

CREATE TABLE c (id integer, x integer);
INSERT INTO c (id, x)
SELECT i, i % 10 FROM generate_series(51, 150) AS s(i);

CREATE TABLE e (id integer, x integer);
INSERT INTO e (id, x)
SELECT i, i FROM generate_series(1, 100) AS s(i);

ANALYZE a, b, c, e;

-- LinDP++ plans only join searches of at least lindp.min_relations
-- relations (12 by default), so lower it to have it plan this one.
LOAD 'lindp';
SET lindp.min_relations = 2;
\set QUIET off

EXPLAIN (COSTS OFF)
SELECT a.id, b.id, c.id
  FROM (SELECT a.*, 1 AS v FROM a) a
       LEFT JOIN (b FULL JOIN c ON b.id = c.id)
       ON a.x = coalesce(b.x, c.x)
 WHERE EXISTS (SELECT 1 FROM e WHERE e.x = a.v);

SELECT count(*), sum(a.id), sum(b.id), sum(c.id)
  FROM (SELECT a.*, 1 AS v FROM a) a
       LEFT JOIN (b FULL JOIN c ON b.id = c.id)
       ON a.x = coalesce(b.x, c.x)
 WHERE EXISTS (SELECT 1 FROM e WHERE e.x = a.v);

-- the same query, planned by the standard join search
SET lindp.enabled = off;
SELECT count(*), sum(a.id), sum(b.id), sum(c.id)
  FROM (SELECT a.*, 1 AS v FROM a) a
       LEFT JOIN (b FULL JOIN c ON b.id = c.id)
       ON a.x = coalesce(b.x, c.x)
 WHERE EXISTS (SELECT 1 FROM e WHERE e.x = a.v);
