-- ===========================================================================
-- Queries where LinDP++ finds no valid join tree for a linearization,
-- because a join with a degenerate join clause (referencing only its
-- right-hand side) has to be performed after an outer join it is not
-- syntactically nested in, while the standard join search finds a plan.
--
-- Why LinDP++ fails:
--   The subquery output column a.v is a constant, so the join clause
--   e.x = a.v becomes e.x = 1, referencing only {e}.  The minimal left-hand
--   side of such a join would be all the rels on its left, but
--   make_outerjoininfo() adds to it any FULL join overlapping the left-hand
--   side (a FULL join is an optimization barrier), so in
--
--     (a LEFT JOIN (b FULL JOIN c)) SEMI JOIN e
--
--   the semijoin gets min_lefthand = {b, c}, which is in the min_righthand
--   of the LEFT join.  join_is_legal() rejects joining {b, c} to {e} before
--   the LEFT join is performed, as only a LEFT join with a clause strict for
--   its left-hand side can be associated into the right-hand side of another
--   LEFT join (outer join identity 3).  But the special join edge was
--   {b, c} - {e}, allowing IKKBZ to place {e} before {a}, in which case
--   there is no valid join tree for the linearization:
--     ERROR:  LinDP++: no valid join tree for linearization 1 2 0
--   (and aborts with Assert(false) in assert-enabled builds).
--
--   The same happens for ANTI joins, for LEFT joins with a clause not strict
--   for the left-hand side, and when the FULL join is in the right-hand side
--   of a SEMI join (which nothing can be associated into).
--
-- Fixed by extending the left-hand side of a special join by the sides of
-- the special joins with an overlapping right-hand side, unless identity 3
-- allows associating it into that right-hand side (see
-- lindp_collect_special_joins), so that the edge is {a, b, c} - {e}, and
-- the queries below now get a plan.
-- ===========================================================================

LOAD 'lindp';

DROP TABLE IF EXISTS dgj_a, dgj_b, dgj_c, dgj_e CASCADE;

CREATE TABLE dgj_a (id int, x int);
CREATE TABLE dgj_b (id int, x int);
CREATE TABLE dgj_c (id int, x int);
CREATE TABLE dgj_e (id int, x int);

INSERT INTO dgj_a SELECT g, g % 10 FROM generate_series(1, 1000) g;
INSERT INTO dgj_b SELECT g, g % 10 FROM generate_series(1, 100) g;
INSERT INTO dgj_c SELECT g, g % 10 FROM generate_series(51, 150) g;
INSERT INTO dgj_e SELECT g, g FROM generate_series(1, 100) g;

ANALYZE dgj_a, dgj_b, dgj_c, dgj_e;

SET join_collapse_limit = 100;
SET from_collapse_limit = 100;
SET lindp.min_relations = 2;

-- Query 1: SEMI join with a degenerate clause, min_lefthand = {b, c}
-- Used to fail with: ERROR:  LinDP++: no valid join tree for linearization ...
EXPLAIN (COSTS OFF)
SELECT a.id, b.id, c.id
FROM (SELECT dgj_a.*, 1 AS v FROM dgj_a) a
LEFT JOIN (dgj_b b FULL JOIN dgj_c c ON b.id = c.id) ON a.x = coalesce(b.x, c.x)
WHERE EXISTS (SELECT 1 FROM dgj_e e WHERE e.x = a.v);

SELECT count(*), sum(a.id), sum(b.id), sum(c.id)
FROM (SELECT dgj_a.*, 1 AS v FROM dgj_a) a
LEFT JOIN (dgj_b b FULL JOIN dgj_c c ON b.id = c.id) ON a.x = coalesce(b.x, c.x)
WHERE EXISTS (SELECT 1 FROM dgj_e e WHERE e.x = a.v);

-- Query 2: ANTI join with a degenerate clause, min_lefthand = {b, c}
-- Used to fail with: ERROR:  LinDP++: no valid join tree for linearization ...
EXPLAIN (COSTS OFF)
SELECT a.id, b.id, c.id
FROM (SELECT dgj_a.*, 0 AS v FROM dgj_a) a
LEFT JOIN (dgj_b b FULL JOIN dgj_c c ON b.id = c.id) ON a.x = coalesce(b.x, c.x)
WHERE NOT EXISTS (SELECT 1 FROM dgj_e e WHERE e.x = a.v);

SELECT count(*), sum(a.id), sum(b.id), sum(c.id)
FROM (SELECT dgj_a.*, 0 AS v FROM dgj_a) a
LEFT JOIN (dgj_b b FULL JOIN dgj_c c ON b.id = c.id) ON a.x = coalesce(b.x, c.x)
WHERE NOT EXISTS (SELECT 1 FROM dgj_e e WHERE e.x = a.v);

-- Query 3: LEFT join with a degenerate clause (not strict for the left-hand
-- side), min_lefthand = {b, c}
-- Used to fail with: ERROR:  LinDP++: no valid join tree for linearization ...
EXPLAIN (COSTS OFF)
SELECT a.id, b.id, c.id, e.id
FROM (SELECT dgj_a.*, 1 AS v FROM dgj_a) a
LEFT JOIN (dgj_b b FULL JOIN dgj_c c ON b.id = c.id) ON a.x = coalesce(b.x, c.x)
LEFT JOIN dgj_e e ON e.x = a.v;

SELECT count(*), sum(a.id), sum(b.id), sum(c.id), sum(e.id)
FROM (SELECT dgj_a.*, 1 AS v FROM dgj_a) a
LEFT JOIN (dgj_b b FULL JOIN dgj_c c ON b.id = c.id) ON a.x = coalesce(b.x, c.x)
LEFT JOIN dgj_e e ON e.x = a.v;

-- Query 4: LEFT join with a degenerate clause, min_lefthand = {b, c} in the
-- right-hand side of a SEMI join
-- Used to fail with: ERROR:  LinDP++: no valid join tree for linearization ...
EXPLAIN (COSTS OFF)
SELECT a.id, e.id
FROM (SELECT a.*, 1 AS v FROM dgj_a a
	  WHERE EXISTS (SELECT 1 FROM dgj_b b FULL JOIN dgj_c c ON b.id = c.id
					WHERE coalesce(b.x, c.x) = a.x)) a
LEFT JOIN dgj_e e ON e.x = a.v;

SELECT count(*), sum(a.id), sum(e.id)
FROM (SELECT a.*, 1 AS v FROM dgj_a a
	  WHERE EXISTS (SELECT 1 FROM dgj_b b FULL JOIN dgj_c c ON b.id = c.id
					WHERE coalesce(b.x, c.x) = a.x)) a
LEFT JOIN dgj_e e ON e.x = a.v;

-- Query 5: LEFT join with a clause strict for {b}, min_lefthand = {b, c}, can
-- be associated into the right-hand side of the LEFT join (identity 3), so
-- its left-hand side is not extended, and the plan joins {e} to {b, c} first
-- (just like the standard join search)
EXPLAIN (COSTS OFF)
SELECT a.id, b.id, c.id, e.id
FROM dgj_a a
LEFT JOIN (dgj_b b FULL JOIN dgj_c c ON b.id = c.id) ON a.x = coalesce(b.x, c.x)
LEFT JOIN dgj_e e ON e.x = b.x;

SELECT count(*), sum(a.id), sum(b.id), sum(c.id), sum(e.id)
FROM dgj_a a
LEFT JOIN (dgj_b b FULL JOIN dgj_c c ON b.id = c.id) ON a.x = coalesce(b.x, c.x)
LEFT JOIN dgj_e e ON e.x = b.x;

-- Results with the standard join search, for comparison
SET lindp.enabled = off;

SELECT count(*), sum(a.id), sum(b.id), sum(c.id)
FROM (SELECT dgj_a.*, 1 AS v FROM dgj_a) a
LEFT JOIN (dgj_b b FULL JOIN dgj_c c ON b.id = c.id) ON a.x = coalesce(b.x, c.x)
WHERE EXISTS (SELECT 1 FROM dgj_e e WHERE e.x = a.v);

SELECT count(*), sum(a.id), sum(b.id), sum(c.id)
FROM (SELECT dgj_a.*, 0 AS v FROM dgj_a) a
LEFT JOIN (dgj_b b FULL JOIN dgj_c c ON b.id = c.id) ON a.x = coalesce(b.x, c.x)
WHERE NOT EXISTS (SELECT 1 FROM dgj_e e WHERE e.x = a.v);

SELECT count(*), sum(a.id), sum(b.id), sum(c.id), sum(e.id)
FROM (SELECT dgj_a.*, 1 AS v FROM dgj_a) a
LEFT JOIN (dgj_b b FULL JOIN dgj_c c ON b.id = c.id) ON a.x = coalesce(b.x, c.x)
LEFT JOIN dgj_e e ON e.x = a.v;

SELECT count(*), sum(a.id), sum(e.id)
FROM (SELECT a.*, 1 AS v FROM dgj_a a
	  WHERE EXISTS (SELECT 1 FROM dgj_b b FULL JOIN dgj_c c ON b.id = c.id
					WHERE coalesce(b.x, c.x) = a.x)) a
LEFT JOIN dgj_e e ON e.x = a.v;

SELECT count(*), sum(a.id), sum(b.id), sum(c.id), sum(e.id)
FROM dgj_a a
LEFT JOIN (dgj_b b FULL JOIN dgj_c c ON b.id = c.id) ON a.x = coalesce(b.x, c.x)
LEFT JOIN dgj_e e ON e.x = b.x;

RESET lindp.enabled;

DROP TABLE dgj_a, dgj_b, dgj_c, dgj_e;
