-- ===========================================================================
-- A join search without any edges in the query graph, in a query found by
-- a fuzzer (lindp_bench query 405, seed 2, 8 relations, FULL joins).
--
-- The FULL JOIN is planned by a separate join search, so the top-level join
-- search only joins the result of the FULL JOIN and r8, without any join
-- clause.  The query graph has no edges, and the minimum spanning tree
-- consists of a single crossproduct edge added by lindp_connect_pair(), which
-- crashed clang builds (see lindp_fail_no_edges).
--
-- The schema and the query match the reproducer, but the tables are much
-- smaller, and without indexes or foreign keys.
-- ===========================================================================
LOAD 'lindp';

SET lindp.enabled = on;
SET lindp.min_relations = 2;

CREATE SCHEMA lindp_bench_2_8;
SET search_path = lindp_bench_2_8;

CREATE TABLE t1 (id integer NOT NULL, t2_id integer NOT NULL, t8_id integer, a1 integer NOT NULL);
CREATE TABLE t2 (id integer NOT NULL, t4_id integer NOT NULL, a1 integer NOT NULL, a2 integer, a3 integer NOT NULL);
CREATE TABLE t3 (id integer NOT NULL, t4_id integer, a1 integer NOT NULL, a2 integer NOT NULL);
CREATE TABLE t4 (id integer NOT NULL, a1 integer);
CREATE TABLE t5 (id integer NOT NULL, t4_id integer, a1 integer NOT NULL, a2 integer);
CREATE TABLE t6 (id integer NOT NULL, t3_id integer NOT NULL, a1 integer, a2 integer NOT NULL);
CREATE TABLE t7 (id integer NOT NULL, t4_id integer NOT NULL, a1 integer NOT NULL, a2 integer NOT NULL);
CREATE TABLE t8 (id integer NOT NULL, t6_id integer NOT NULL, a1 integer NOT NULL, a2 integer NOT NULL, a3 integer NOT NULL, a4 integer NOT NULL);

INSERT INTO t1 SELECT i, i % 10 + 1, i % 5 + 1, i % 3 FROM generate_series(1, 20) i;
INSERT INTO t2 SELECT i, i % 8 + 1, i % 3, i % 7, i % 4 FROM generate_series(1, 10) i;
INSERT INTO t3 SELECT i, i % 8 + 1, i % 2, i % 5 FROM generate_series(1, 4) i;
INSERT INTO t4 SELECT i, i % 6 FROM generate_series(1, 8) i;
INSERT INTO t5 SELECT i, i % 8 + 1, i % 9, i % 5 FROM generate_series(1, 3) i;
INSERT INTO t6 SELECT i, i % 4 + 1, i % 4, i % 6 FROM generate_series(1, 12) i;
INSERT INTO t7 SELECT i, i % 8 + 1, i % 3, i % 5 FROM generate_series(1, 16) i;
INSERT INTO t8 SELECT i, i % 12 + 1, i % 2, i % 3, i % 4, i % 5 FROM generate_series(1, 2) i;

ANALYZE t1, t2, t3, t4, t5, t6, t7, t8;

EXPLAIN (COSTS OFF)
SELECT r1.a2, r2.id, r3.v, r4.a1, r5.a2, r6.id, r7.a1, r8.t6_id
FROM t7 AS r1
  JOIN t4 AS r2 ON (r1.t4_id = r2.id)
  CROSS JOIN (SELECT r3.*, 2 AS v FROM t5 AS r3) AS r3
  CROSS JOIN t3 AS r4
  LEFT JOIN LATERAL (SELECT r5.* FROM t6 AS r5 WHERE r5.t3_id = r4.id AND r5.t3_id = r4.id ORDER BY r5.a2 LIMIT 4) AS r5 ON (true)
  LEFT JOIN t2 AS r6 ON (r6.t4_id = r2.id)
  FULL JOIN t1 AS r7 ON (r7.t2_id = r6.id AND r2.id BETWEEN 169 AND 346)
  CROSS JOIN t8 AS r8;

SELECT count(*)
FROM t7 AS r1
  JOIN t4 AS r2 ON (r1.t4_id = r2.id)
  CROSS JOIN (SELECT r3.*, 2 AS v FROM t5 AS r3) AS r3
  CROSS JOIN t3 AS r4
  LEFT JOIN LATERAL (SELECT r5.* FROM t6 AS r5 WHERE r5.t3_id = r4.id AND r5.t3_id = r4.id ORDER BY r5.a2 LIMIT 4) AS r5 ON (true)
  LEFT JOIN t2 AS r6 ON (r6.t4_id = r2.id)
  FULL JOIN t1 AS r7 ON (r7.t2_id = r6.id AND r2.id BETWEEN 169 AND 346)
  CROSS JOIN t8 AS r8;

RESET search_path;
DROP TABLE lindp_bench_2_8.t1, lindp_bench_2_8.t2, lindp_bench_2_8.t3,
	lindp_bench_2_8.t4, lindp_bench_2_8.t5, lindp_bench_2_8.t6,
	lindp_bench_2_8.t7, lindp_bench_2_8.t8;
DROP SCHEMA lindp_bench_2_8;
