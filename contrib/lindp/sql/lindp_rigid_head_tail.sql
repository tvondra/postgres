--
-- Relations hanging off the head of a rigid hyperedge
--
-- A rigid hyperedge may be traversed in both orientations, so the head of an
-- outer join can be linearized before its tail.  Anything joined to a relation
-- of the head has to wait for that tail then, because the head is joined with
-- the whole tail in a single step: a relation squeezed in before that step
-- ends up inside the nullable side of the outer join, where it does not
-- belong.
--
-- Here the LATERAL subquery references the innermost relation of two nested
-- LEFT JOINs.  Rooting the precedence graph in the head of the outer join is
-- the cheapest choice, and the subquery must not be merged into the chain
-- before the relation the outer join needs on its non-nullable side.
--
-- (The "OFFSET 0" optimization fence keeps the subquery from being pulled up
-- into the parent query, preserving the laterality.)
--
LOAD 'lindp';

SET lindp.enabled = on;
SET lindp.min_relations = 3;    -- low, so the 5-way join really uses LinDP++
SET lindp.seeds = 1;
SET geqo = off;
SET join_collapse_limit = 100;  -- keep the whole join flat, i.e. one problem
SET from_collapse_limit = 100;

CREATE TABLE rh_a (id int, k int, v int);
CREATE TABLE rh_b (id int, k int, v int);
CREATE TABLE rh_c (id int, k int, v int);
CREATE TABLE rh_d (id int, k int, v int);

INSERT INTO rh_a SELECT g, g % 3, g % 7 FROM generate_series(1, 50) g;
INSERT INTO rh_b SELECT g, g % 3, g % 7 FROM generate_series(1, 50) g;
INSERT INTO rh_c SELECT g, g % 3, g % 7 FROM generate_series(1, 50) g;
INSERT INTO rh_d SELECT g, g % 3, g % 7 FROM generate_series(1, 50) g;

ANALYZE rh_a, rh_b, rh_c, rh_d;

EXPLAIN (COSTS OFF)
SELECT count(*)
FROM (rh_a LEFT JOIN (rh_b LEFT JOIN (rh_c JOIN rh_d ON rh_c.id = rh_d.id)
                      ON rh_b.id = rh_d.id)
      ON rh_a.k = rh_c.k),
     LATERAL (SELECT x.id FROM rh_a x WHERE x.id = rh_d.id OFFSET 0) s0;

-- Correctness: the plan returns what the standard join search returns.
SELECT count(*)
FROM (rh_a LEFT JOIN (rh_b LEFT JOIN (rh_c JOIN rh_d ON rh_c.id = rh_d.id)
                      ON rh_b.id = rh_d.id)
      ON rh_a.k = rh_c.k),
     LATERAL (SELECT x.id FROM rh_a x WHERE x.id = rh_d.id OFFSET 0) s0;

SET lindp.enabled = off;

SELECT count(*)
FROM (rh_a LEFT JOIN (rh_b LEFT JOIN (rh_c JOIN rh_d ON rh_c.id = rh_d.id)
                      ON rh_b.id = rh_d.id)
      ON rh_a.k = rh_c.k),
     LATERAL (SELECT x.id FROM rh_a x WHERE x.id = rh_d.id OFFSET 0) s0;

DROP TABLE rh_a, rh_b, rh_c, rh_d;
