-- LinDP++ failed to plan queries with a placeholder that references a
-- relation laterally, if the relations the placeholder is evaluated at are
-- connected through a chain of lateral references and outer joins.
--
-- Creates the schema lindp_lateral_phv_outer_chain (dropping it first)
-- with five tables, fills them with deterministic data, analyzes the
-- tables, loads lindp, and then runs this query:
--
--   SELECT x.id, s.bid, s.cid, s.v
--     FROM x
--          LEFT JOIN LATERAL
--          (SELECT b.id AS bid, c.id AS cid, coalesce(b.y, d.y, x.y) AS v
--             FROM b
--                  JOIN (c RIGHT JOIN LATERAL
--                          (SELECT * FROM e WHERE e.x = b.x OFFSET 0) e
--                        ON e.id = c.x) ON b.id = e.id
--                  JOIN LATERAL (SELECT * FROM d WHERE d.x = c.y OFFSET 0) d
--                  ON d.id = b.id) s
--          ON x.id = s.bid;
--
-- The coalesce() is wrapped in a placeholder evaluated at {b, d},
-- referencing x laterally, and LinDP++ joins b and d as a unit (a rigid
-- set), before joining x.  d references c, which does not reference the
-- set, but is on the nullable side of (e LEFT JOIN c), with e referencing
-- b.  So c can only be joined after e, i.e. after b, and the set can't be
-- joined as a unit before joining c.  LinDP++ extended the set only by the
-- relations referencing the set laterally (directly or not), so the
-- lateral references of the set could not be satisfied by any join, and
-- building the query graph failed.
--
-- Before the change, the EXPLAIN (and then the query) fails with
--
--   ERROR:  LinDP++: could not connect nodes 1 and 2
--
-- in builds without assertions, while in assert-enabled builds the backend
-- logs the same message and then fails an assertion (Assert(false) in
-- lindp_failure()), and the server restarts.  After the change, LinDP++
-- extends the set by c and then e, to {b, c, d, e}, with
-- ((b e) LEFT JOIN c) joined before d, and the query returns the row
-- 80 | 3240 | 21 | 21 | 21, as with the standard join search
-- (lindp.enabled = off), which the script runs last.
--
-- Run as: psql -X -f reproducers/lindp-lateral-phv-outer-chain.sql

\set QUIET on
SET client_min_messages = warning;
DROP SCHEMA IF EXISTS lindp_lateral_phv_outer_chain CASCADE;
RESET client_min_messages;
CREATE SCHEMA lindp_lateral_phv_outer_chain;
SET search_path = lindp_lateral_phv_outer_chain;

CREATE TABLE b (id integer, x integer, y integer);
INSERT INTO b (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 40) AS s(i);

CREATE TABLE c (id integer, x integer, y integer);
INSERT INTO c (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 30) AS s(i);

CREATE TABLE d (id integer, x integer, y integer);
INSERT INTO d (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 60) AS s(i);

CREATE TABLE e (id integer, x integer, y integer);
INSERT INTO e (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 70) AS s(i);

CREATE TABLE x (id integer, x integer, y integer);
INSERT INTO x (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 80) AS s(i);

ANALYZE b, c, d, e, x;

-- LinDP++ plans only join searches of at least lindp.min_relations
-- relations (12 by default), so lower it to have it plan this one.
LOAD 'lindp';
SET lindp.min_relations = 2;
\set QUIET off

EXPLAIN (COSTS OFF)
SELECT x.id, s.bid, s.cid, s.v
  FROM x
       LEFT JOIN LATERAL
       (SELECT b.id AS bid, c.id AS cid, coalesce(b.y, d.y, x.y) AS v
          FROM b
               JOIN (c RIGHT JOIN LATERAL
                       (SELECT * FROM e WHERE e.x = b.x OFFSET 0) e
                     ON e.id = c.x) ON b.id = e.id
               JOIN LATERAL (SELECT * FROM d WHERE d.x = c.y OFFSET 0) d
               ON d.id = b.id) s
       ON x.id = s.bid;

SELECT count(*), sum(x.id), sum(s.bid), sum(s.cid), sum(s.v)
  FROM x
       LEFT JOIN LATERAL
       (SELECT b.id AS bid, c.id AS cid, coalesce(b.y, d.y, x.y) AS v
          FROM b
               JOIN (c RIGHT JOIN LATERAL
                       (SELECT * FROM e WHERE e.x = b.x OFFSET 0) e
                     ON e.id = c.x) ON b.id = e.id
               JOIN LATERAL (SELECT * FROM d WHERE d.x = c.y OFFSET 0) d
               ON d.id = b.id) s
       ON x.id = s.bid;

-- the same query, planned by the standard join search
SET lindp.enabled = off;
SELECT count(*), sum(x.id), sum(s.bid), sum(s.cid), sum(s.v)
  FROM x
       LEFT JOIN LATERAL
       (SELECT b.id AS bid, c.id AS cid, coalesce(b.y, d.y, x.y) AS v
          FROM b
               JOIN (c RIGHT JOIN LATERAL
                       (SELECT * FROM e WHERE e.x = b.x OFFSET 0) e
                     ON e.id = c.x) ON b.id = e.id
               JOIN LATERAL (SELECT * FROM d WHERE d.x = c.y OFFSET 0) d
               ON d.id = b.id) s
       ON x.id = s.bid;
