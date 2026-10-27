--
-- Rigid hyperedges traversed in both orientations
--
-- Algorithm 2 of the LinDP++ paper follows an edge "e = (U, W) or e = (W, U)",
-- i.e. an edge is traversed in whichever direction leads away from the root of
-- the precedence graph.  This query needs that: the LEFT JOIN nests a FULL
-- JOIN inside its nullable side and a LATERAL subquery depends on relations on
-- both sides, so the only reachable precedence graphs are rooted inside the
-- head of the outer join and have to expand from there back into the tail.
--
-- Following the forward orientation only, no relation of the head group could
-- be a root and the group had no linearization at all.
--
-- (The "OFFSET 0" optimization fence keeps the subquery from being pulled up
-- into the parent query, preserving the laterality.)
--
LOAD 'lindp';

SET lindp.enabled = on;
SET lindp.min_relations = 3;    -- low, so the 6-way join really uses LinDP++
SET lindp.seeds = 1;            -- try every relation as an IKKBZ root
SET geqo = off;
SET join_collapse_limit = 100;  -- keep the whole join flat, i.e. one problem
SET from_collapse_limit = 100;

CREATE TABLE rb_a (id int, k int, v int);
CREATE TABLE rb_b (id int, k int, v int);
CREATE TABLE rb_c (id int, k int, v int);
CREATE TABLE rb_d (id int, k int, v int);
CREATE TABLE rb_e (id int, k int, v int);
CREATE TABLE rb_f (id int, k int, v int);

-- Skewed cardinalities make the IKKBZ order disagree with the order the outer
-- joins force.
INSERT INTO rb_a SELECT g, g % 10, g FROM generate_series(1,  50) g;
INSERT INTO rb_b SELECT g, g % 10, g FROM generate_series(1, 100) g;
INSERT INTO rb_c SELECT g, g % 10, g FROM generate_series(1, 200) g;
INSERT INTO rb_d SELECT g, g % 10, g FROM generate_series(1, 250) g;
INSERT INTO rb_e SELECT g, g % 10, g FROM generate_series(1, 350) g;
INSERT INTO rb_f SELECT g, g % 10, g FROM generate_series(1, 450) g;

ANALYZE rb_a, rb_b, rb_c, rb_d, rb_e, rb_f;

EXPLAIN (COSTS OFF)
SELECT count(*)
FROM ((rb_b JOIN rb_e ON rb_b.id = rb_e.id)
      LEFT JOIN (rb_f JOIN (rb_d LEFT JOIN (rb_a FULL JOIN rb_c ON rb_a.id = rb_c.id)
                            ON rb_d.id = rb_c.id)
                 ON rb_f.id = rb_c.id)
      ON rb_e.id = rb_f.id),
     LATERAL (SELECT x.id, x.k, x.v FROM rb_e x
              WHERE x.v = rb_a.v AND x.k = rb_b.k OFFSET 0) s0;

-- Correctness: the plan returns what the standard join search returns.
SELECT count(*)
FROM ((rb_b JOIN rb_e ON rb_b.id = rb_e.id)
      LEFT JOIN (rb_f JOIN (rb_d LEFT JOIN (rb_a FULL JOIN rb_c ON rb_a.id = rb_c.id)
                            ON rb_d.id = rb_c.id)
                 ON rb_f.id = rb_c.id)
      ON rb_e.id = rb_f.id),
     LATERAL (SELECT x.id, x.k, x.v FROM rb_e x
              WHERE x.v = rb_a.v AND x.k = rb_b.k OFFSET 0) s0;

SET lindp.enabled = off;

SELECT count(*)
FROM ((rb_b JOIN rb_e ON rb_b.id = rb_e.id)
      LEFT JOIN (rb_f JOIN (rb_d LEFT JOIN (rb_a FULL JOIN rb_c ON rb_a.id = rb_c.id)
                            ON rb_d.id = rb_c.id)
                 ON rb_f.id = rb_c.id)
      ON rb_e.id = rb_f.id),
     LATERAL (SELECT x.id, x.k, x.v FROM rb_e x
              WHERE x.v = rb_a.v AND x.k = rb_b.k OFFSET 0) s0;

DROP TABLE rb_a, rb_b, rb_c, rb_d, rb_e, rb_f;
