--
-- Rigid hyperedges whose tail straddles a group
--
-- The head of an outer join is solved as a group, i.e. as a subproblem of its
-- own, and relations outside of that subproblem count as already joined.  That
-- makes the backwards orientation of a rigid hyperedge, the one that places
-- the tail after the head, unavailable whenever part of the tail is outside of
-- the subproblem: the tail relations that were joined before the group precede
-- the head, so the head would end up in the middle of its own tail.
--
-- The outer join below has a two relation tail, one of which also belongs to
-- the tail of the outer join nested above it.  That relation is placed before
-- the group, and only the other one is inside it.
--
LOAD 'lindp';

SET lindp.enabled = on;
SET lindp.min_relations = 3;    -- low, so the 5-way join really uses LinDP++
SET lindp.seeds = 1;
SET geqo = off;
SET join_collapse_limit = 100;  -- keep the whole join flat, i.e. one problem
SET from_collapse_limit = 100;

CREATE TABLE st_a (id int, k int, v int);
CREATE TABLE st_b (id int, k int, v int);
CREATE TABLE st_c (id int, k int, v int);
CREATE TABLE st_d (id int, k int, v int);
CREATE TABLE st_e (id int, k int, v int);

-- Skewed cardinalities make the IKKBZ order disagree with the order the outer
-- joins force.
INSERT INTO st_a SELECT g, g %  6, g % 10 FROM generate_series(1, 161) g;
INSERT INTO st_b SELECT g, g %  9, g % 13 FROM generate_series(1, 272) g;
INSERT INTO st_c SELECT g, g % 12, g % 16 FROM generate_series(1, 383) g;
INSERT INTO st_d SELECT g, g %  6, g % 10 FROM generate_series(1, 161) g;
INSERT INTO st_e SELECT g, g % 11, g % 15 FROM generate_series(1, 346) g;

ANALYZE st_a, st_b, st_c, st_d, st_e;

EXPLAIN (COSTS OFF)
SELECT count(*)
FROM ((st_a FULL JOIN st_b ON st_a.id = st_b.id)
      LEFT JOIN st_c ON st_b.id = st_c.id)
     LEFT JOIN (st_d JOIN st_e ON st_d.k = st_e.k)
     ON st_c.k = st_e.k AND st_e.v = st_a.v
WHERE st_b.k = st_c.k;

-- Correctness: the plan returns what the standard join search returns.
SELECT count(*)
FROM ((st_a FULL JOIN st_b ON st_a.id = st_b.id)
      LEFT JOIN st_c ON st_b.id = st_c.id)
     LEFT JOIN (st_d JOIN st_e ON st_d.k = st_e.k)
     ON st_c.k = st_e.k AND st_e.v = st_a.v
WHERE st_b.k = st_c.k;

SET lindp.enabled = off;

SELECT count(*)
FROM ((st_a FULL JOIN st_b ON st_a.id = st_b.id)
      LEFT JOIN st_c ON st_b.id = st_c.id)
     LEFT JOIN (st_d JOIN st_e ON st_d.k = st_e.k)
     ON st_c.k = st_e.k AND st_e.v = st_a.v
WHERE st_b.k = st_c.k;

DROP TABLE st_a, st_b, st_c, st_d, st_e;
