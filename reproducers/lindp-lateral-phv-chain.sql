-- LinDP++ failed to plan queries with a placeholder that references a
-- relation laterally, if the relations the placeholder is evaluated at are
-- connected only through a chain of lateral references.
--
-- Creates the schema lindp_lateral_phv_chain (dropping it first) with four
-- tables, fills them with deterministic data, analyzes the tables, loads
-- lindp, and then runs this query:
--
--   SELECT a.id, ss.v
--     FROM a LEFT JOIN LATERAL
--          (SELECT coalesce(b.x, d.y, a.x) AS v
--             FROM b
--                  CROSS JOIN LATERAL
--                  (SELECT * FROM c WHERE c.id = b.id LIMIT 1) c
--                  CROSS JOIN LATERAL
--                  (SELECT * FROM d WHERE d.id = c.x LIMIT 1) d) ss
--          ON true;
--
-- The subquery ss is pulled up (but c and d are not, because of the
-- LIMIT), and the coalesce() is wrapped in a placeholder evaluated at
-- {b, d}, referencing a laterally.  LinDP++ joins the relations a lateral
-- placeholder is evaluated at as a unit (a rigid set), before joining the
-- relations it references.  But d references c, which references b, so
-- the set {b, d} can only be joined after c, which can only be joined
-- after b, i.e. after the set.  So the lateral references of the set and
-- of c depend on each other, and building the query graph failed.
--
-- Before the change, the EXPLAIN (and then the query) fails with
--
--   ERROR:  LinDP++: could not connect nodes 1 and 2
--
-- in builds without assertions, while in assert-enabled builds the backend
-- logs the same message and then fails an assertion (Assert(false) in
-- lindp_failure()), and the server restarts.  After the change, LinDP++
-- extends the set by c, to {b, c, d}, and the query returns the row
-- 4500 | 227250 | 22500, as with the standard join search
-- (lindp.enabled = off), which the script runs last.
--
-- Run as: psql -X -f reproducers/lindp-lateral-phv-chain.sql

\set QUIET on
SET client_min_messages = warning;
DROP SCHEMA IF EXISTS lindp_lateral_phv_chain CASCADE;
RESET client_min_messages;
CREATE SCHEMA lindp_lateral_phv_chain;
SET search_path = lindp_lateral_phv_chain;

CREATE TABLE a (id integer, x integer, y integer);
INSERT INTO a (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 100) AS s(i);

CREATE TABLE b (id integer, x integer, y integer);
INSERT INTO b (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 50) AS s(i);

CREATE TABLE c (id integer, x integer, y integer);
INSERT INTO c (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 100) AS s(i);

CREATE TABLE d (id integer, x integer, y integer);
INSERT INTO d (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 100) AS s(i);

ANALYZE a, b, c, d;

-- LinDP++ plans only join searches of at least lindp.min_relations
-- relations (12 by default), so lower it to have it plan this one.
LOAD 'lindp';
SET lindp.min_relations = 2;
\set QUIET off

EXPLAIN (COSTS OFF)
SELECT a.id, ss.v
  FROM a LEFT JOIN LATERAL
       (SELECT coalesce(b.x, d.y, a.x) AS v
          FROM b
               CROSS JOIN LATERAL
               (SELECT * FROM c WHERE c.id = b.id LIMIT 1) c
               CROSS JOIN LATERAL
               (SELECT * FROM d WHERE d.id = c.x LIMIT 1) d) ss
       ON true;

SELECT count(*), sum(a.id), sum(ss.v)
  FROM a LEFT JOIN LATERAL
       (SELECT coalesce(b.x, d.y, a.x) AS v
          FROM b
               CROSS JOIN LATERAL
               (SELECT * FROM c WHERE c.id = b.id LIMIT 1) c
               CROSS JOIN LATERAL
               (SELECT * FROM d WHERE d.id = c.x LIMIT 1) d) ss
       ON true;

-- the same query, planned by the standard join search
SET lindp.enabled = off;
SELECT count(*), sum(a.id), sum(ss.v)
  FROM a LEFT JOIN LATERAL
       (SELECT coalesce(b.x, d.y, a.x) AS v
          FROM b
               CROSS JOIN LATERAL
               (SELECT * FROM c WHERE c.id = b.id LIMIT 1) c
               CROSS JOIN LATERAL
               (SELECT * FROM d WHERE d.id = c.x LIMIT 1) d) ss
       ON true;
