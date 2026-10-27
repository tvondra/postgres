-- LinDP++ could leave root->join_rel_hash pointing to freed memory, so
-- that the next join search of the query crashed.  lindp_join_search()
-- builds the query graph in a temporary memory context, deleted at the end
-- of the join search, and estimating the selectivity of a join clause with
-- an expression on several relations, such as (c1.a + c2.a) = c2.b, looks
-- up the join relation of the expression (find_join_rel).  If there are
-- more than 32 join relations, but no hash table for them yet,
-- find_join_rel() builds the hash table in the current memory context,
-- i.e. in the temporary one.
--
-- Creates the schema lindp_join_rel_hash (dropping it first) with a table,
-- fills it with deterministic data, analyzes it, loads lindp, and then runs
-- this query, joining 14 aliases of the table:
--
--   SELECT count(*)
--     FROM ((a1 JOIN a2 ON a2.id = a1.id ... JOIN a8 ON a8.id = a1.id)
--           FULL JOIN (b1 JOIN b2 ON b2.id = b1.id JOIN b3 ON b3.id = b1.id)
--           ON b1.id = a1.id)
--          FULL JOIN x ON x.id = b1.id
--          FULL JOIN (c1 JOIN c2 ON (c1.a + c2.a) = c2.b) ON c1.id = x.id
--
-- Each FULL JOIN is planned by a separate join search, after the join
-- searches for its inputs, and all of them add their join relations to the
-- same list.  With lindp.min_relations = 2, LinDP++ plans all of them, and
-- its DP builds a join relation for each range of the linearization that
-- can be joined: 28 for the a's (all the ranges, as the a's are joined on
-- the same column), 3 for the b's, and one for each of the first two FULL
-- JOINs.  The join search for the second FULL JOIN adds the 33rd join
-- relation after its last lookup, so there's no hash table yet when the
-- join search for c1 and c2 builds one, in its temporary memory context.
-- The join search for the last FULL JOIN then crashes in hash_search(),
-- called by find_join_rel().
--
-- Before the change, the backend crashes with a segmentation fault, in
-- builds with and without assertions.  After the change, the query returns
-- 15, as with the standard join search (lindp.enabled = off), which the
-- script runs last.
--
-- Run as: psql -X -f reproducers/lindp-join-rel-hash.sql

\set QUIET on
SET client_min_messages = warning;
DROP SCHEMA IF EXISTS lindp_join_rel_hash CASCADE;
RESET client_min_messages;
CREATE SCHEMA lindp_join_rel_hash;
SET search_path = lindp_join_rel_hash;

CREATE TABLE t (id integer, a integer, b integer);
INSERT INTO t (id, a, b)
SELECT i, i % 10, i % 7 FROM generate_series(1, 10) AS s(i);
ANALYZE t;

-- LinDP++ plans only join searches of at least lindp.min_relations
-- relations (12 by default), so lower it to have it plan all of them.
LOAD 'lindp';
SET lindp.min_relations = 2;
\set QUIET off

SELECT count(*)
  FROM ((t a1 JOIN t a2 ON a2.id = a1.id JOIN t a3 ON a3.id = a1.id
         JOIN t a4 ON a4.id = a1.id JOIN t a5 ON a5.id = a1.id
         JOIN t a6 ON a6.id = a1.id JOIN t a7 ON a7.id = a1.id
         JOIN t a8 ON a8.id = a1.id)
        FULL JOIN
        (t b1 JOIN t b2 ON b2.id = b1.id JOIN t b3 ON b3.id = b1.id)
        ON b1.id = a1.id)
       FULL JOIN t x ON x.id = b1.id
       FULL JOIN (t c1 JOIN t c2 ON (c1.a + c2.a) = c2.b) ON c1.id = x.id;

-- the same query, planned by the standard join search
SET lindp.enabled = off;
SELECT count(*)
  FROM ((t a1 JOIN t a2 ON a2.id = a1.id JOIN t a3 ON a3.id = a1.id
         JOIN t a4 ON a4.id = a1.id JOIN t a5 ON a5.id = a1.id
         JOIN t a6 ON a6.id = a1.id JOIN t a7 ON a7.id = a1.id
         JOIN t a8 ON a8.id = a1.id)
        FULL JOIN
        (t b1 JOIN t b2 ON b2.id = b1.id JOIN t b3 ON b3.id = b1.id)
        ON b1.id = a1.id)
       FULL JOIN t x ON x.id = b1.id
       FULL JOIN (t c1 JOIN t c2 ON (c1.a + c2.a) = c2.b) ON c1.id = x.id;
