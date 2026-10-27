-- LinDP++ failed to plan queries with a placeholder that references a
-- relation laterally, if a relation the placeholder is evaluated at
-- references the right-hand side of an outer join, which references the
-- placeholder's relations in turn.  This is a regression of the previous
-- fix (Avoid cycles of lateral references between rigid sets), which
-- could extend the min_righthand of a special join beyond its syntactic
-- right-hand side.
--
-- Creates the schema lindp_lateral_phv_min_righthand (dropping it first)
-- with five tables, fills them with deterministic data, analyzes the
-- tables, loads lindp, and then runs this query:
--
--   SELECT x.id, s.aid, s.cid, s.v
--     FROM x
--          LEFT JOIN LATERAL
--          (SELECT a.id AS aid, c.id AS cid, coalesce(a.y, c.y, x.y) AS v
--             FROM a
--                  JOIN (y LEFT JOIN LATERAL
--                          (SELECT * FROM f WHERE f.x = a.x OFFSET 0) f
--                        ON y.id = f.id) ON y.x = a.x
--                  JOIN LATERAL (SELECT * FROM c WHERE c.x = f.x OFFSET 0) c
--                  ON true) s
--          ON x.id = s.aid;
--
-- The coalesce() is wrapped in a placeholder evaluated at {a, c},
-- referencing x laterally, and LinDP++ joins a and c as a unit (a rigid
-- set), before joining x.  c references f, on the nullable side of
-- (y LEFT JOIN f), and f references a.  As a can only be joined as part
-- of the set {a, c}, i.e. after f, the previous fix extended the
-- min_righthand {f} of the LEFT JOIN to {a, c, f}.  But join_is_legal()
-- rejects joining a to f without performing the LEFT JOIN, so there was
-- no valid join tree for any linearization.
--
-- Before the change (but not before the previous fix), the EXPLAIN (and
-- then the query) fails with
--
--   ERROR:  LinDP++: no valid join tree for linearization 0 2 4 1 3
--
-- in builds without assertions, while in assert-enabled builds the backend
-- logs the same message and then fails an assertion (Assert(false) in
-- lindp_failure()), and the server restarts.  After the change, LinDP++
-- never extends the min_righthand of a special join beyond its syntactic
-- right-hand side, so the set of the placeholder absorbs the LEFT JOIN
-- instead, becoming {a, c, f, y}, and the query returns the row
-- 405 | 11340 | 9375 | 5625 | 1101, as with the standard join search
-- (lindp.enabled = off), which the script runs last.
--
-- Run as: psql -X -f reproducers/lindp-lateral-phv-min-righthand.sql

\set QUIET on
SET client_min_messages = warning;
DROP SCHEMA IF EXISTS lindp_lateral_phv_min_righthand CASCADE;
RESET client_min_messages;
CREATE SCHEMA lindp_lateral_phv_min_righthand;
SET search_path = lindp_lateral_phv_min_righthand;

CREATE TABLE a (id integer, x integer, y integer);
INSERT INTO a (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 50) AS s(i);

CREATE TABLE c (id integer, x integer, y integer);
INSERT INTO c (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 30) AS s(i);

CREATE TABLE f (id integer, x integer, y integer);
INSERT INTO f (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 45) AS s(i);

CREATE TABLE x (id integer, x integer, y integer);
INSERT INTO x (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 80) AS s(i);

CREATE TABLE y (id integer, x integer, y integer);
INSERT INTO y (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 25) AS s(i);

ANALYZE a, c, f, x, y;

-- LinDP++ plans only join searches of at least lindp.min_relations
-- relations (12 by default), so lower it to have it plan this one.
LOAD 'lindp';
SET lindp.min_relations = 2;
\set QUIET off

EXPLAIN (COSTS OFF)
SELECT x.id, s.aid, s.cid, s.v
  FROM x
       LEFT JOIN LATERAL
       (SELECT a.id AS aid, c.id AS cid, coalesce(a.y, c.y, x.y) AS v
          FROM a
               JOIN (y LEFT JOIN LATERAL
                       (SELECT * FROM f WHERE f.x = a.x OFFSET 0) f
                     ON y.id = f.id) ON y.x = a.x
               JOIN LATERAL (SELECT * FROM c WHERE c.x = f.x OFFSET 0) c
               ON true) s
       ON x.id = s.aid;

SELECT count(*), sum(x.id), sum(s.aid), sum(s.cid), sum(s.v)
  FROM x
       LEFT JOIN LATERAL
       (SELECT a.id AS aid, c.id AS cid, coalesce(a.y, c.y, x.y) AS v
          FROM a
               JOIN (y LEFT JOIN LATERAL
                       (SELECT * FROM f WHERE f.x = a.x OFFSET 0) f
                     ON y.id = f.id) ON y.x = a.x
               JOIN LATERAL (SELECT * FROM c WHERE c.x = f.x OFFSET 0) c
               ON true) s
       ON x.id = s.aid;

-- the same query, planned by the standard join search
SET lindp.enabled = off;
SELECT count(*), sum(x.id), sum(s.aid), sum(s.cid), sum(s.v)
  FROM x
       LEFT JOIN LATERAL
       (SELECT a.id AS aid, c.id AS cid, coalesce(a.y, c.y, x.y) AS v
          FROM a
               JOIN (y LEFT JOIN LATERAL
                       (SELECT * FROM f WHERE f.x = a.x OFFSET 0) f
                     ON y.id = f.id) ON y.x = a.x
               JOIN LATERAL (SELECT * FROM c WHERE c.x = f.x OFFSET 0) c
               ON true) s
       ON x.id = s.aid;
