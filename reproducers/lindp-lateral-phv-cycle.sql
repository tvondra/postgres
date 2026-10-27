-- LinDP++ failed to plan queries with placeholders that reference a
-- relation laterally, if the sets of relations the placeholders are
-- evaluated at depend on each other through lateral references.
--
-- Creates the schema lindp_lateral_phv_cycle (dropping it first) with five
-- tables, fills them with deterministic data, analyzes the tables, loads
-- lindp, and then runs this query:
--
--   SELECT x.id, d.uid, d.vp, s.v
--     FROM x
--          LEFT JOIN (LATERAL
--            (SELECT u.id AS uid, w.id AS wid, z.id AS zid,
--                    coalesce(u.y, v.y, x.y) AS vp
--               FROM u, w,
--                    LATERAL (SELECT * FROM v WHERE v.x = w.x OFFSET 0) v,
--                    LATERAL (SELECT * FROM z WHERE z.x = u.x OFFSET 0) z) d
--            JOIN LATERAL (SELECT coalesce(d.wid, d.zid, x.id) AS v) s
--            ON d.vp = s.v)
--          ON x.id = d.uid;
--
-- The coalesce() expressions are wrapped in placeholders evaluated at
-- {u, v} and {w, z}, both referencing x laterally, and LinDP++ joins the
-- relations of each placeholder as a unit (a rigid set), before joining x.
-- But v references w and z references u, so {u, v} can only be joined as
-- a unit after w, i.e. after the whole set {w, z}, which can only be
-- joined after u.  So the lateral references can't be satisfied by any
-- join, and building the query graph failed.  The standard join search
-- joins (w z) to u before joining v.
--
-- Before the change, the EXPLAIN (and then the query) fails with
--
--   ERROR:  LinDP++: could not connect nodes 1 and 2
--
-- in builds without assertions, while in assert-enabled builds the backend
-- logs the same message and then fails an assertion (Assert(false) in
-- lindp_failure()), and the server restarts.  After the change, LinDP++
-- extends {u, v} to {u, v, w, z}, with {w, z} joined to u before joining
-- v, and the query returns the row 1069 | 28057 | 25896 | 3552 | 3552, as
-- with the standard join search (lindp.enabled = off), which the script
-- runs last.
--
-- Run as: psql -X -f reproducers/lindp-lateral-phv-cycle.sql

\set QUIET on
SET client_min_messages = warning;
DROP SCHEMA IF EXISTS lindp_lateral_phv_cycle CASCADE;
RESET client_min_messages;
CREATE SCHEMA lindp_lateral_phv_cycle;
SET search_path = lindp_lateral_phv_cycle;

CREATE TABLE u (id integer, x integer, y integer);
INSERT INTO u (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 50) AS s(i);

CREATE TABLE v (id integer, x integer, y integer);
INSERT INTO v (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 40) AS s(i);

CREATE TABLE w (id integer, x integer, y integer);
INSERT INTO w (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 30) AS s(i);

CREATE TABLE x (id integer, x integer, y integer);
INSERT INTO x (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 80) AS s(i);

CREATE TABLE z (id integer, x integer, y integer);
INSERT INTO z (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 60) AS s(i);

ANALYZE u, v, w, x, z;

-- LinDP++ plans only join searches of at least lindp.min_relations
-- relations (12 by default), so lower it to have it plan this one.
LOAD 'lindp';
SET lindp.min_relations = 2;
\set QUIET off

EXPLAIN (COSTS OFF)
SELECT x.id, d.uid, d.vp, s.v
  FROM x
       LEFT JOIN (LATERAL
         (SELECT u.id AS uid, w.id AS wid, z.id AS zid,
                 coalesce(u.y, v.y, x.y) AS vp
            FROM u, w,
                 LATERAL (SELECT * FROM v WHERE v.x = w.x OFFSET 0) v,
                 LATERAL (SELECT * FROM z WHERE z.x = u.x OFFSET 0) z) d
         JOIN LATERAL (SELECT coalesce(d.wid, d.zid, x.id) AS v) s
         ON d.vp = s.v)
       ON x.id = d.uid;

SELECT count(*), sum(x.id), sum(d.uid), sum(d.vp), sum(s.v)
  FROM x
       LEFT JOIN (LATERAL
         (SELECT u.id AS uid, w.id AS wid, z.id AS zid,
                 coalesce(u.y, v.y, x.y) AS vp
            FROM u, w,
                 LATERAL (SELECT * FROM v WHERE v.x = w.x OFFSET 0) v,
                 LATERAL (SELECT * FROM z WHERE z.x = u.x OFFSET 0) z) d
         JOIN LATERAL (SELECT coalesce(d.wid, d.zid, x.id) AS v) s
         ON d.vp = s.v)
       ON x.id = d.uid;

-- the same query, planned by the standard join search
SET lindp.enabled = off;
SELECT count(*), sum(x.id), sum(d.uid), sum(d.vp), sum(s.v)
  FROM x
       LEFT JOIN (LATERAL
         (SELECT u.id AS uid, w.id AS wid, z.id AS zid,
                 coalesce(u.y, v.y, x.y) AS vp
            FROM u, w,
                 LATERAL (SELECT * FROM v WHERE v.x = w.x OFFSET 0) v,
                 LATERAL (SELECT * FROM z WHERE z.x = u.x OFFSET 0) z) d
         JOIN LATERAL (SELECT coalesce(d.wid, d.zid, x.id) AS v) s
         ON d.vp = s.v)
       ON x.id = d.uid;
