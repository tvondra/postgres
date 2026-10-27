--
-- Tests for the crossproduct heuristic of LinDP++ (lindp.crossproducts).
--
-- The query graph is the example from Figure 7 in the LinDP++ paper (scaled
-- down): two chains A - B - C and D - E - F of small relations joined to a
-- large one, with the large relations B and E joined by a key.  The
-- crossproducts A x C and D x F are smaller than the joins they bypass, so
-- the heuristic adds crossproduct edges (A, C) and (D, F) to the query graph,
-- and the DP may use them (here to look up B using an index on both join
-- keys).  The graph is printed by DEBUG messages.
--

LOAD 'lindp';

SET lindp.enabled = on;
SET lindp.min_relations = 2;
SET lindp.seeds = 0;
SET max_parallel_workers_per_gather = 0;

CREATE TABLE lindp_cp_a (x int) WITH (autovacuum_enabled = off);
CREATE TABLE lindp_cp_b (id int, a int, c int) WITH (autovacuum_enabled = off);
CREATE TABLE lindp_cp_c (x int) WITH (autovacuum_enabled = off);
CREATE TABLE lindp_cp_d (x int) WITH (autovacuum_enabled = off);
CREATE TABLE lindp_cp_e (id int, b int, d int, f int) WITH (autovacuum_enabled = off);
CREATE TABLE lindp_cp_f (x int) WITH (autovacuum_enabled = off);

INSERT INTO lindp_cp_a SELECT i FROM generate_series(0, 4) s(i);
INSERT INTO lindp_cp_b SELECT i, i % 100, (i / 100) % 100 FROM generate_series(1, 20000) s(i);
INSERT INTO lindp_cp_c SELECT i FROM generate_series(0, 9) s(i);
INSERT INTO lindp_cp_d SELECT i FROM generate_series(0, 29) s(i);
INSERT INTO lindp_cp_e SELECT i, i, i % 100, (i / 100) % 100 FROM generate_series(1, 20000) s(i);
INSERT INTO lindp_cp_f SELECT i FROM generate_series(0, 19) s(i);

CREATE INDEX ON lindp_cp_b (a, c);
CREATE INDEX ON lindp_cp_e (d, f);
CREATE INDEX ON lindp_cp_e (b);

ANALYZE lindp_cp_a, lindp_cp_b, lindp_cp_c, lindp_cp_d, lindp_cp_e, lindp_cp_f;

-- without the crossproduct edges, only joins along the join predicates
SET lindp.crossproducts = off;

EXPLAIN (COSTS OFF)
SELECT count(*)
  FROM lindp_cp_a a, lindp_cp_b b, lindp_cp_c c,
       lindp_cp_d d, lindp_cp_e e, lindp_cp_f f
 WHERE a.x = b.a AND b.c = c.x AND b.id = e.b
   AND d.x = e.d AND e.f = f.x;

SELECT count(*)
  FROM lindp_cp_a a, lindp_cp_b b, lindp_cp_c c,
       lindp_cp_d d, lindp_cp_e e, lindp_cp_f f
 WHERE a.x = b.a AND b.c = c.x AND b.id = e.b
   AND d.x = e.d AND e.f = f.x;

-- with the crossproduct edges (A, C) and (D, F), the plan may use them
SET lindp.crossproducts = on;

SET client_min_messages = debug1;
EXPLAIN (COSTS OFF)
SELECT count(*)
  FROM lindp_cp_a a, lindp_cp_b b, lindp_cp_c c,
       lindp_cp_d d, lindp_cp_e e, lindp_cp_f f
 WHERE a.x = b.a AND b.c = c.x AND b.id = e.b
   AND d.x = e.d AND e.f = f.x;
RESET client_min_messages;

SELECT count(*)
  FROM lindp_cp_a a, lindp_cp_b b, lindp_cp_c c,
       lindp_cp_d d, lindp_cp_e e, lindp_cp_f f
 WHERE a.x = b.a AND b.c = c.x AND b.id = e.b
   AND d.x = e.d AND e.f = f.x;

-- the standard join search does not consider the crossproducts
SET lindp.enabled = off;

SELECT count(*)
  FROM lindp_cp_a a, lindp_cp_b b, lindp_cp_c c,
       lindp_cp_d d, lindp_cp_e e, lindp_cp_f f
 WHERE a.x = b.a AND b.c = c.x AND b.id = e.b
   AND d.x = e.d AND e.f = f.x;

SET lindp.enabled = on;

-- crossproducts must not bypass non-inner joins: A x C would be smaller
-- than the joins, but the path A - B - C goes through a left join
SET client_min_messages = debug1;
EXPLAIN (COSTS OFF)
SELECT count(*)
  FROM lindp_cp_a a
  JOIN lindp_cp_b b ON a.x = b.a
  LEFT JOIN lindp_cp_c c ON b.c = c.x;
RESET client_min_messages;

SELECT count(*)
  FROM lindp_cp_a a
  JOIN lindp_cp_b b ON a.x = b.a
  LEFT JOIN lindp_cp_c c ON b.c = c.x;

DROP TABLE lindp_cp_a, lindp_cp_b, lindp_cp_c, lindp_cp_d, lindp_cp_e,
  lindp_cp_f;
