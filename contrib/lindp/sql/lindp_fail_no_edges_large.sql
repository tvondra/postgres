-- ===========================================================================
-- A join search without any edges in the query graph, in a larger query found
-- by a fuzzer (lindp_bench query 278, seed 0, 14 relations, FULL joins).
--
-- Both FULL JOINs are planned by separate join searches, the inner one as a
-- part of the left input of the outer one.  The top-level join search only
-- joins the result of the outer FULL JOIN and r14, without any join clause
-- (the WHERE clause references only r14).  The query graph has no edges, and
-- the minimum spanning tree consists of a single crossproduct edge added by
-- lindp_connect_pair(), which crashed clang builds (see lindp_fail_no_edges).
--
-- The schema and the query match the reproducer, but the tables are much
-- smaller, and without indexes or foreign keys.
-- ===========================================================================
LOAD 'lindp';

SET lindp.enabled = on;
SET lindp.min_relations = 2;

CREATE SCHEMA lindp_bench_0_14;
SET search_path = lindp_bench_0_14;

CREATE TABLE t1 (id integer NOT NULL, t2_id integer NOT NULL, t10_id integer, a1 integer, a2 integer NOT NULL, a3 integer);
CREATE TABLE t2 (id integer NOT NULL, a1 integer NOT NULL, a2 integer);
CREATE TABLE t3 (id integer NOT NULL, t1_id integer NOT NULL, a1 integer NOT NULL, a2 integer NOT NULL, a3 integer);
CREATE TABLE t4 (id integer NOT NULL, t5_id integer NOT NULL, t14_id integer NOT NULL, a1 integer);
CREATE TABLE t5 (id integer NOT NULL, t2_id integer NOT NULL, t4_id integer NOT NULL, a1 integer NOT NULL);
CREATE TABLE t6 (id integer NOT NULL, t10_id integer, a1 integer NOT NULL, a2 integer NOT NULL);
CREATE TABLE t7 (id integer NOT NULL, t2_id integer NOT NULL, a1 integer NOT NULL, a2 integer NOT NULL);
CREATE TABLE t8 (id integer NOT NULL, t4_id integer, t6_id integer, a1 integer NOT NULL, a2 integer, a3 integer NOT NULL, a4 integer);
CREATE TABLE t9 (id integer NOT NULL, t1_id integer, a1 integer NOT NULL, a2 integer NOT NULL);
CREATE TABLE t10 (id integer NOT NULL, t2_id integer NOT NULL, a1 integer, a2 integer, a3 integer);
CREATE TABLE t11 (id integer NOT NULL, t8_id integer NOT NULL, t13_id integer NOT NULL, a1 integer, a2 integer, a3 integer NOT NULL);
CREATE TABLE t12 (id integer NOT NULL, t2_id integer NOT NULL, t3_id integer NOT NULL, t11_id integer NOT NULL, a1 integer);
CREATE TABLE t13 (id integer NOT NULL, t11_id integer NOT NULL, t12_id integer, a1 integer NOT NULL);
CREATE TABLE t14 (id integer NOT NULL, t2_id integer NOT NULL, a1 integer NOT NULL, a2 integer NOT NULL, a3 integer NOT NULL);

INSERT INTO t1 SELECT i, i % 8 + 1, i % 10 + 1, i % 20, i % 3, i % 2 FROM generate_series(1, 10) i;
INSERT INTO t2 SELECT i, i % 2, i % 3 FROM generate_series(1, 8) i;
INSERT INTO t3 SELECT i, i % 10 + 1, i % 2, i % 4, i % 3 FROM generate_series(1, 10) i;
INSERT INTO t4 SELECT i, i % 10 + 1, i % 6 + 1, i % 2 FROM generate_series(1, 6) i;
INSERT INTO t5 SELECT i, i % 8 + 1, i % 6 + 1, i % 4 FROM generate_series(1, 10) i;
INSERT INTO t6 SELECT i, i % 10 + 1, i % 2, i % 3 FROM generate_series(1, 10) i;
INSERT INTO t7 SELECT i, i % 8 + 1, i % 2, i % 3 FROM generate_series(1, 12) i;
INSERT INTO t8 SELECT i, i % 6 + 1, i % 10 + 1, i % 2, i % 3, i % 4, i % 5 FROM generate_series(1, 10) i;
INSERT INTO t9 SELECT i, i % 10 + 1, i % 3, i % 4 FROM generate_series(1, 10) i;
INSERT INTO t10 SELECT i, i % 8 + 1, i % 3, i % 2, i % 5 FROM generate_series(1, 10) i;
INSERT INTO t11 SELECT i, i % 10 + 1, i % 4 + 1, i % 3, i % 5, i % 2 FROM generate_series(1, 10) i;
INSERT INTO t12 SELECT i, i % 8 + 1, i % 10 + 1, i % 10 + 1, i % 3 FROM generate_series(1, 10) i;
INSERT INTO t13 SELECT i, i % 10 + 1, i % 10 + 1, i % 2 FROM generate_series(1, 4) i;
INSERT INTO t14 SELECT i, i % 8 + 1, i % 3, CASE WHEN i % 2 = 0 THEN 1611 ELSE i END, i % 5 FROM generate_series(1, 6) i;

ANALYZE t1, t2, t3, t4, t5, t6, t7, t8, t9, t10, t11, t12, t13, t14;

EXPLAIN (COSTS OFF)
SELECT r1.id, r2.id, r3.a2, r4.a1, r5.t2_id, r6.a3, r7.id, r8.t2_id, r9.a1, r10.id, r11.a3, r12.t12_id, r13.id, r14.t2_id
FROM t5 AS r1
  CROSS JOIN t2 AS r2
  JOIN (t11 AS r3
    JOIN t9 AS r4 ON (r3.id = r4.id)
    JOIN t1 AS r5 ON (r4.t1_id = r5.id)
    JOIN t8 AS r6 ON (r5.id = r6.id)
    JOIN t10 AS r7 ON (r6.id = r7.id)
    FULL JOIN t7 AS r8 ON (r7.id = r8.id AND r3.a3 > 0 AND r3.t8_id IN (2193, 24363) AND r5.a2 <> r5.t2_id AND r5.a1 >= 10)
    JOIN (SELECT r9.*, coalesce(r9.a1, 3) AS v FROM t12 AS r9) AS r9 ON (coalesce(r8.a2, r5.a2) = r9.a1)
    JOIN t6 AS r10 ON (r9.id = r10.id)
    JOIN t3 AS r11 ON (r10.id = r11.id)) ON (r2.id = r9.id AND r1.id = r9.id)
  JOIN t13 AS r12 ON (r11.id = r12.id)
  FULL JOIN t4 AS r13 ON (r12.id = r13.id AND r5.id = r13.id AND r4.id = r13.id AND r2.id = 6 AND r10.t10_id IN (2, 43, 159) AND r10.t10_id > 58 AND r12.t11_id IN (20475, 60368))
  CROSS JOIN t14 AS r14
WHERE r14.a2 IN (1611, 3030);

SELECT count(*)
FROM t5 AS r1
  CROSS JOIN t2 AS r2
  JOIN (t11 AS r3
    JOIN t9 AS r4 ON (r3.id = r4.id)
    JOIN t1 AS r5 ON (r4.t1_id = r5.id)
    JOIN t8 AS r6 ON (r5.id = r6.id)
    JOIN t10 AS r7 ON (r6.id = r7.id)
    FULL JOIN t7 AS r8 ON (r7.id = r8.id AND r3.a3 > 0 AND r3.t8_id IN (2193, 24363) AND r5.a2 <> r5.t2_id AND r5.a1 >= 10)
    JOIN (SELECT r9.*, coalesce(r9.a1, 3) AS v FROM t12 AS r9) AS r9 ON (coalesce(r8.a2, r5.a2) = r9.a1)
    JOIN t6 AS r10 ON (r9.id = r10.id)
    JOIN t3 AS r11 ON (r10.id = r11.id)) ON (r2.id = r9.id AND r1.id = r9.id)
  JOIN t13 AS r12 ON (r11.id = r12.id)
  FULL JOIN t4 AS r13 ON (r12.id = r13.id AND r5.id = r13.id AND r4.id = r13.id AND r2.id = 6 AND r10.t10_id IN (2, 43, 159) AND r10.t10_id > 58 AND r12.t11_id IN (20475, 60368))
  CROSS JOIN t14 AS r14
WHERE r14.a2 IN (1611, 3030);

RESET search_path;
DROP TABLE lindp_bench_0_14.t1, lindp_bench_0_14.t2, lindp_bench_0_14.t3,
	lindp_bench_0_14.t4, lindp_bench_0_14.t5, lindp_bench_0_14.t6,
	lindp_bench_0_14.t7, lindp_bench_0_14.t8, lindp_bench_0_14.t9,
	lindp_bench_0_14.t10, lindp_bench_0_14.t11, lindp_bench_0_14.t12,
	lindp_bench_0_14.t13, lindp_bench_0_14.t14;
DROP SCHEMA lindp_bench_0_14;
