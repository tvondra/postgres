-- ===========================================================================
-- Queries where LinDP++ finds no valid join tree for a linearization (or
-- fails to build the query graph), because a PlaceHolderVar (PHV) with
-- lateral references is evaluated above an outer join that commutes with
-- a lower outer join (outer join identity 3), while the standard join
-- search finds a plan.
--
-- Why LinDP++ fails:
--   In
--
--     x JOIN ((a LEFT JOIN (b JOIN c) ON a.y = b.x)
--             LEFT JOIN f ON f.x = b.x
--             CROSS JOIN LATERAL (SELECT coalesce(f.id, x.y) AS v) s)
--
--   the clause f.x = b.x is strict for b, so the upper LEFT join (oj2)
--   commutes with the lower one (oj1), i.e. it may be performed as
--   a LEFT JOIN ((b JOIN c) LEFT JOIN f), and oj1 is in commute_below_l of
--   oj2.  With the subquery on the nullable side of another outer join, the
--   COALESCE is wrapped in a PHV with
--     ph_eval_at = {f, oj2}
--     ph_lateral = {x}
--
--   add_outer_joins_to_relids() adds oj2 to the relids of a join rel only
--   once oj1 is performed too, so the PHV can be evaluated, and the
--   references to x become direct, only for a join rel including a, b, c
--   and f.  join_is_legal() rejects joining x to a join rel including f
--   before that.
--
--   lindp_collect_special_joins() joins the nodes a PHV with lateral
--   references is evaluated at as a unit (a rigid set), mapping the outer
--   joins in ph_eval_at to the nodes of their minimal inputs, but it did not
--   consider commute_below_l, so oj2 was mapped only to {b, f}.  That set
--   was merged into the right-hand side {b, c} of oj1, and x was joined to
--   {b, c, f} as a unit, so IKKBZ could place x between {b, c, f} and a,
--   in which case there is no valid join tree for the linearization:
--     ERROR:  LinDP++: no valid join tree for linearization 5 3 4 1 2 0
--   and in iterative DP mode (more than lindp.max_relations relations),
--   goo() fails with:
--     ERROR:  LinDP++: GOO found no valid join for 3 join trees
--   (both abort with Assert(false) in assert-enabled builds).  In query 2,
--   the upper join references d too, joined to a above oj1, so the set
--   {b, d, f} merged into the right-hand side of oj1 can't even be built
--   without a.
--
--   In query 4, the PHV is in a LATERAL subquery, and the outer join to g
--   commutes with the outer join to (c JOIN d JOIN f), which commutes with
--   the outer join to b.  The rigid set {a, c, f, g} was merged into the
--   right-hand side of the join to (c JOIN d JOIN f), so that join had b
--   on the left-hand side and a on the right-hand side, contradicting the
--   join of a to b.  The lateral references to x (of a and g, where the PHV
--   is evaluated) then didn't map to any valid join, and building the query
--   graph failed with:
--     ERROR:  LinDP++: could not connect nodes 1 and 2
--   (and aborted with Assert(idx >= 0) in lindp_add_lateral_edges() in
--   assert-enabled builds).
--
-- Fixed by mapping an outer join also to the inputs of the lower outer
-- joins in its commute_below_l (see lindp_relids_to_nodes), so that the
-- rigid set is {a, b, c, f} (with d in queries 2 and 3, and with d and g in
-- query 4), joined to x as a unit, and the queries below now get a plan.
-- ===========================================================================

LOAD 'lindp';

DROP TABLE IF EXISTS phcm_a, phcm_b, phcm_c, phcm_d, phcm_e, phcm_f, phcm_g, phcm_x CASCADE;

CREATE TABLE phcm_a (id int, x int, y int);
CREATE TABLE phcm_b (id int, x int, y int);
CREATE TABLE phcm_c (id int, x int, y int);
CREATE TABLE phcm_d (id int, x int, y int);
CREATE TABLE phcm_e (id int, x int, y int);
CREATE TABLE phcm_f (id int, x int, y int);
CREATE TABLE phcm_g (id int, x int, y int);
CREATE TABLE phcm_x (id int, x int, y int);

INSERT INTO phcm_a SELECT g, g % 10, g % 7 FROM generate_series(1, 100) g;
INSERT INTO phcm_b SELECT g, g % 10, g % 7 FROM generate_series(1, 50) g;
INSERT INTO phcm_c SELECT g, g % 10, g % 7 FROM generate_series(1, 40) g;
INSERT INTO phcm_d SELECT g, g % 10, g % 7 FROM generate_series(1, 30) g;
INSERT INTO phcm_e SELECT g, g % 10, g % 7 FROM generate_series(1, 20) g;
INSERT INTO phcm_f SELECT g, g % 10, g % 7 FROM generate_series(1, 60) g;
INSERT INTO phcm_g SELECT g, g % 10, g % 7 FROM generate_series(1, 30) g;
INSERT INTO phcm_x SELECT g, g % 10, g % 7 FROM generate_series(1, 80) g;

ANALYZE phcm_a, phcm_b, phcm_c, phcm_d, phcm_e, phcm_f, phcm_g, phcm_x;

SET join_collapse_limit = 100;
SET from_collapse_limit = 100;
SET lindp.min_relations = 2;

-- Query 1: ph_eval_at = {f, oj2}, oj2 commutes with oj1
-- Used to fail with: ERROR:  LinDP++: no valid join tree for linearization 5 3 4 1 2 0
EXPLAIN (COSTS OFF)
SELECT a.id, b.id, x.id, f.id, s.v
FROM phcm_e e
LEFT JOIN (phcm_x x
	JOIN ((phcm_a a LEFT JOIN (phcm_b b JOIN phcm_c c ON b.y = c.id) ON a.y = b.x)
		LEFT JOIN phcm_f f ON f.x = b.x
		CROSS JOIN LATERAL (SELECT coalesce(f.id, x.y) AS v) s)
	ON x.id = a.id)
ON e.id = x.id;

SELECT count(*), sum(a.id), sum(b.id), sum(x.id), sum(f.id), sum(s.v)
FROM phcm_e e
LEFT JOIN (phcm_x x
	JOIN ((phcm_a a LEFT JOIN (phcm_b b JOIN phcm_c c ON b.y = c.id) ON a.y = b.x)
		LEFT JOIN phcm_f f ON f.x = b.x
		CROSS JOIN LATERAL (SELECT coalesce(f.id, x.y) AS v) s)
	ON x.id = a.id)
ON e.id = x.id;

-- Query 2: the upper join references d too, so the set {b, d, f} merged
-- into the right-hand side of oj1 can't be built without a
-- Used to fail with: ERROR:  LinDP++: no valid join tree for linearization 5 6 2 4 1 3 0
EXPLAIN (COSTS OFF)
SELECT a.id, b.id, x.id, d.id, s.v
FROM phcm_e e
LEFT JOIN (phcm_x x
	JOIN ((phcm_d d
		JOIN (phcm_a a LEFT JOIN (phcm_b b JOIN phcm_c c ON b.y = c.id) ON a.y = b.x)
		ON d.x = a.x)
		LEFT JOIN phcm_f f ON f.x = b.x AND f.y = d.y
		CROSS JOIN LATERAL (SELECT coalesce(f.id, x.y) AS v) s)
	ON x.id = a.id)
ON e.id = x.id;

SELECT count(*), sum(a.id), sum(b.id), sum(x.id), sum(d.id), sum(s.v)
FROM phcm_e e
LEFT JOIN (phcm_x x
	JOIN ((phcm_d d
		JOIN (phcm_a a LEFT JOIN (phcm_b b JOIN phcm_c c ON b.y = c.id) ON a.y = b.x)
		ON d.x = a.x)
		LEFT JOIN phcm_f f ON f.x = b.x AND f.y = d.y
		CROSS JOIN LATERAL (SELECT coalesce(f.id, x.y) AS v) s)
	ON x.id = a.id)
ON e.id = x.id;

-- Query 3: query 2 with the PHV referenced in the join clause of the outer
-- join above it
-- Used to fail with: ERROR:  LinDP++: no valid join tree for linearization 5 6 2 4 1 3 0
EXPLAIN (COSTS OFF)
SELECT a.id, b.id, x.id, d.id, s.v
FROM phcm_e e
LEFT JOIN (phcm_x x
	JOIN ((phcm_d d
		JOIN (phcm_a a LEFT JOIN (phcm_b b JOIN phcm_c c ON b.y = c.id) ON a.y = b.x)
		ON d.x = a.x)
		LEFT JOIN phcm_f f ON f.x = b.x AND f.y = d.y
		CROSS JOIN LATERAL (SELECT coalesce(f.id, x.y) AS v) s)
	ON x.id = a.id)
ON e.id = x.id AND e.y = s.v;

SELECT count(*), sum(a.id), sum(b.id), sum(x.id), sum(d.id), sum(s.v)
FROM phcm_e e
LEFT JOIN (phcm_x x
	JOIN ((phcm_d d
		JOIN (phcm_a a LEFT JOIN (phcm_b b JOIN phcm_c c ON b.y = c.id) ON a.y = b.x)
		ON d.x = a.x)
		LEFT JOIN phcm_f f ON f.x = b.x AND f.y = d.y
		CROSS JOIN LATERAL (SELECT coalesce(f.id, x.y) AS v) s)
	ON x.id = a.id)
ON e.id = x.id AND e.y = s.v;

-- Query 4: the PHV is in a LATERAL subquery, above a chain of commuting
-- outer joins (the join to g commutes with the join to (c JOIN d JOIN f),
-- which commutes with the join to b)
-- Used to fail with: ERROR:  LinDP++: could not connect nodes 1 and 2
EXPLAIN (COSTS OFF)
SELECT e.id, x.id, s.id, s.v
FROM phcm_e e
LEFT JOIN (phcm_x x
	JOIN LATERAL (SELECT coalesce(g.y, a.id, x.id) AS v, a.id
		FROM phcm_a a
		LEFT JOIN phcm_b b ON a.x = b.x
		LEFT JOIN (phcm_c c JOIN phcm_d d ON c.id = d.x
			JOIN phcm_f f ON c.id = f.id) ON b.id = d.id
		LEFT JOIN phcm_g g ON c.x = g.id AND f.id = g.x) s
	ON x.x = s.id)
ON e.id = x.y;

SELECT count(*), sum(e.id), sum(x.id), sum(s.id), sum(s.v)
FROM phcm_e e
LEFT JOIN (phcm_x x
	JOIN LATERAL (SELECT coalesce(g.y, a.id, x.id) AS v, a.id
		FROM phcm_a a
		LEFT JOIN phcm_b b ON a.x = b.x
		LEFT JOIN (phcm_c c JOIN phcm_d d ON c.id = d.x
			JOIN phcm_f f ON c.id = f.id) ON b.id = d.id
		LEFT JOIN phcm_g g ON c.x = g.id AND f.id = g.x) s
	ON x.x = s.id)
ON e.id = x.y;

-- Queries 1 and 2 in iterative DP mode
-- Used to fail with: ERROR:  LinDP++: GOO found no valid join for 3 join trees
SET lindp.max_relations = 3;

EXPLAIN (COSTS OFF)
SELECT a.id, b.id, x.id, f.id, s.v
FROM phcm_e e
LEFT JOIN (phcm_x x
	JOIN ((phcm_a a LEFT JOIN (phcm_b b JOIN phcm_c c ON b.y = c.id) ON a.y = b.x)
		LEFT JOIN phcm_f f ON f.x = b.x
		CROSS JOIN LATERAL (SELECT coalesce(f.id, x.y) AS v) s)
	ON x.id = a.id)
ON e.id = x.id;

EXPLAIN (COSTS OFF)
SELECT a.id, b.id, x.id, d.id, s.v
FROM phcm_e e
LEFT JOIN (phcm_x x
	JOIN ((phcm_d d
		JOIN (phcm_a a LEFT JOIN (phcm_b b JOIN phcm_c c ON b.y = c.id) ON a.y = b.x)
		ON d.x = a.x)
		LEFT JOIN phcm_f f ON f.x = b.x AND f.y = d.y
		CROSS JOIN LATERAL (SELECT coalesce(f.id, x.y) AS v) s)
	ON x.id = a.id)
ON e.id = x.id;

RESET lindp.max_relations;

-- Results with the standard join search, for comparison
SET lindp.enabled = off;

SELECT count(*), sum(a.id), sum(b.id), sum(x.id), sum(f.id), sum(s.v)
FROM phcm_e e
LEFT JOIN (phcm_x x
	JOIN ((phcm_a a LEFT JOIN (phcm_b b JOIN phcm_c c ON b.y = c.id) ON a.y = b.x)
		LEFT JOIN phcm_f f ON f.x = b.x
		CROSS JOIN LATERAL (SELECT coalesce(f.id, x.y) AS v) s)
	ON x.id = a.id)
ON e.id = x.id;

SELECT count(*), sum(a.id), sum(b.id), sum(x.id), sum(d.id), sum(s.v)
FROM phcm_e e
LEFT JOIN (phcm_x x
	JOIN ((phcm_d d
		JOIN (phcm_a a LEFT JOIN (phcm_b b JOIN phcm_c c ON b.y = c.id) ON a.y = b.x)
		ON d.x = a.x)
		LEFT JOIN phcm_f f ON f.x = b.x AND f.y = d.y
		CROSS JOIN LATERAL (SELECT coalesce(f.id, x.y) AS v) s)
	ON x.id = a.id)
ON e.id = x.id;

SELECT count(*), sum(a.id), sum(b.id), sum(x.id), sum(d.id), sum(s.v)
FROM phcm_e e
LEFT JOIN (phcm_x x
	JOIN ((phcm_d d
		JOIN (phcm_a a LEFT JOIN (phcm_b b JOIN phcm_c c ON b.y = c.id) ON a.y = b.x)
		ON d.x = a.x)
		LEFT JOIN phcm_f f ON f.x = b.x AND f.y = d.y
		CROSS JOIN LATERAL (SELECT coalesce(f.id, x.y) AS v) s)
	ON x.id = a.id)
ON e.id = x.id AND e.y = s.v;

SELECT count(*), sum(e.id), sum(x.id), sum(s.id), sum(s.v)
FROM phcm_e e
LEFT JOIN (phcm_x x
	JOIN LATERAL (SELECT coalesce(g.y, a.id, x.id) AS v, a.id
		FROM phcm_a a
		LEFT JOIN phcm_b b ON a.x = b.x
		LEFT JOIN (phcm_c c JOIN phcm_d d ON c.id = d.x
			JOIN phcm_f f ON c.id = f.id) ON b.id = d.id
		LEFT JOIN phcm_g g ON c.x = g.id AND f.id = g.x) s
	ON x.x = s.id)
ON e.id = x.y;

RESET lindp.enabled;

DROP TABLE phcm_a, phcm_b, phcm_c, phcm_d, phcm_e, phcm_f, phcm_g, phcm_x CASCADE;
