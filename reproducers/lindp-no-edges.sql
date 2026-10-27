-- LinDP++ crashed in clang builds when nothing connects the relations of
-- a join search (no join clauses, special joins or lateral references), as
-- in a crossproduct of tables.  The query graph then has no edges, and the
-- spanning tree consists only of crossproduct edges, which
-- lindp_connect_pair() inserted and looked up by
--
--   edge = lindp_get_edge(g, lindp_insert_edge(g, ...));
--
-- lindp_get_edge() was a macro, expanding to
-- list_nth(g->edges, lindp_insert_edge(g, ...)), and the order of
-- evaluating function arguments is unspecified in C.  lindp_insert_edge()
-- appends the edge to g->edges, which allocates a new list for the first
-- edge.  clang reads g->edges before calling lindp_insert_edge(), so
-- list_nth() got the stale empty list (NIL), and dereferenced it.  gcc
-- happens to call lindp_insert_edge() first, so gcc builds are not
-- affected.
--
-- Creates the schema lindp_no_edges (dropping it first) with a table of
-- two rows, analyzes it, loads lindp, and then runs this query, a
-- crossproduct of 12 aliases of the table:
--
--   SELECT count(*)
--     FROM t r1, t r2, t r3, t r4, t r5, t r6,
--          t r7, t r8, t r9, t r10, t r11, t r12;
--
-- LinDP++ plans join searches of at least lindp.min_relations relations,
-- 12 by default, and the collapse limits don't split a FROM list of
-- tables, so this happens with the default settings.
--
-- Before the change, the backend crashes with a segmentation fault in
-- clang builds, while gcc builds return 4096.  After the change, the query
-- returns 4096 in both, as with lindp.enabled = off (planned by GEQO, as
-- the query joins 12 relations, i.e. geqo_threshold), which the script
-- runs last.
--
-- Run as: psql -X -f reproducers/lindp-no-edges.sql

\set QUIET on
SET client_min_messages = warning;
DROP SCHEMA IF EXISTS lindp_no_edges CASCADE;
RESET client_min_messages;
CREATE SCHEMA lindp_no_edges;
SET search_path = lindp_no_edges;

CREATE TABLE t (id integer, x integer, y integer);
INSERT INTO t (id, x, y)
SELECT i, i % 10, i % 7 FROM generate_series(1, 2) AS s(i);
ANALYZE t;

LOAD 'lindp';
\set QUIET off

SELECT count(*)
  FROM t r1, t r2, t r3, t r4, t r5, t r6,
       t r7, t r8, t r9, t r10, t r11, t r12;

-- the same query, planned without LinDP++ (by GEQO, as 12 relations reach
-- geqo_threshold)
SET lindp.enabled = off;
SELECT count(*)
  FROM t r1, t r2, t r3, t r4, t r5, t r6,
       t r7, t r8, t r9, t r10, t r11, t r12;
