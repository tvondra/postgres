--
-- LATERAL dependencies as hyperedges.
--
-- A relation with LATERAL references may only be joined once every relation
-- it references is already present, and it has to end up on the inner side of
-- that join.  This is an ordering restriction just like the one imposed by an
-- outer join, so the linearization has to model it as a hyperedge (with the
-- referenced relations on the left-hand side and the lateral relation on the
-- right-hand side).  Without such hyperedges the IKKBZ pass is free to emit a
-- lateral relation before the relations it references, and such an order has
-- *no* legal contiguous split at all: any interval containing the lateral
-- relation but not its references is rejected by join_is_legal(), and so is
-- the reverse direction, so the whole seed produces no plan.
--
-- The query below is a chain of LATERAL derived tables (each one references
-- the hub relation and the preceding derived table) plus a plain join
-- predicate between the two base relations.  The derived table sizes are
-- chosen so that the single IKKBZ seed (the smallest relation) is the middle
-- element of the lateral chain, which is exactly the case where a
-- linearization ignoring the lateral dependencies emits a lateral relation
-- before the relations it references.
--
LOAD 'lindp';

SET lindp.enabled        = on;
SET lindp.min_relations  = 3;    -- low, so a 5-way join uses LinDP (not GEQO/DP)
SET lindp.seeds          = 1;    -- a single (deterministic) IKKBZ root
SET geqo                       = off;
SET join_collapse_limit        = 100;   -- keep the whole join flat (one search problem)
SET from_collapse_limit        = 100;

CREATE TABLE lchain (id int, j int, k int);

-- Only two distinct values in j/k, so the derived tables below are estimated
-- to return the full LIMIT and their sizes are what drives the IKKBZ seed.
INSERT INTO lchain SELECT g, g % 2, g % 2 FROM generate_series(1, 1000) g;

CREATE INDEX lchain_id ON lchain (id);

ANALYZE lchain;

-- The failing query.  The LIMIT keeps the derived tables from being pulled up,
-- so r2/r3/r4 really are lateral relations: r2 references r0 and r1, r3
-- references r0 and r2, r4 references r0 and r3.  r3 is the smallest relation
-- and therefore the IKKBZ root, so without the lateral hyperedges the
-- linearization starts with a relation whose references come later, and no
-- contiguous split of the order is legal.
--
-- The query is planned but not executed: the join of the whole chain produces
-- billions of rows, and it is the linearization (not the result) that is
-- interesting here.
EXPLAIN (COSTS OFF)
SELECT count(*)
  FROM lchain r0,
       lchain r1,
       LATERAL (SELECT x.id FROM lchain x
                 WHERE x.j = r0.j AND x.k = r1.k
                 ORDER BY x.id LIMIT 30) r2,
       LATERAL (SELECT y.id FROM lchain y
                 WHERE y.j = r0.j AND y.id > r2.id
                 ORDER BY y.id LIMIT 5) r3,
       LATERAL (SELECT z.id FROM lchain z
                 WHERE z.j = r0.j AND z.id > r3.id
                 ORDER BY z.id LIMIT 30) r4
 WHERE r1.k = r0.j;

-- The same query with every relation tried as an IKKBZ root.  Without the
-- lateral hyperedges some of the seeds produce a linearization with no legal
-- split at all, and the resulting NULL join relation used to crash the
-- backend.
SET lindp.seeds = 0;

EXPLAIN (COSTS OFF)
SELECT count(*)
  FROM lchain r0,
       lchain r1,
       LATERAL (SELECT x.id FROM lchain x
                 WHERE x.j = r0.j AND x.k = r1.k
                 ORDER BY x.id LIMIT 30) r2,
       LATERAL (SELECT y.id FROM lchain y
                 WHERE y.j = r0.j AND y.id > r2.id
                 ORDER BY y.id LIMIT 5) r3,
       LATERAL (SELECT z.id FROM lchain z
                 WHERE z.j = r0.j AND z.id > r3.id
                 ORDER BY z.id LIMIT 30) r4
 WHERE r1.k = r0.j;

-- Correctness: a restricted variant of the same query, small enough to be
-- executed, has to produce the same result as the in-core join search.
SELECT count(*)
  FROM lchain r0,
       lchain r1,
       LATERAL (SELECT x.id FROM lchain x
                 WHERE x.j = r0.j AND x.k = r1.k
                 ORDER BY x.id LIMIT 30) r2,
       LATERAL (SELECT y.id FROM lchain y
                 WHERE y.j = r0.j AND y.id > r2.id
                 ORDER BY y.id LIMIT 5) r3,
       LATERAL (SELECT z.id FROM lchain z
                 WHERE z.j = r0.j AND z.id > r3.id
                 ORDER BY z.id LIMIT 30) r4
 WHERE r1.k = r0.j AND r0.id < 3 AND r1.id < 3;

SET lindp.enabled = off;

SELECT count(*)
  FROM lchain r0,
       lchain r1,
       LATERAL (SELECT x.id FROM lchain x
                 WHERE x.j = r0.j AND x.k = r1.k
                 ORDER BY x.id LIMIT 30) r2,
       LATERAL (SELECT y.id FROM lchain y
                 WHERE y.j = r0.j AND y.id > r2.id
                 ORDER BY y.id LIMIT 5) r3,
       LATERAL (SELECT z.id FROM lchain z
                 WHERE z.j = r0.j AND z.id > r3.id
                 ORDER BY z.id LIMIT 30) r4
 WHERE r1.k = r0.j AND r0.id < 3 AND r1.id < 3;

DROP TABLE lchain;
