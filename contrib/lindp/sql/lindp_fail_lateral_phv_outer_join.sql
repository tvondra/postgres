-- ===========================================================================
-- Queries where LinDP++ fails to find a valid join tree, because a
-- PlaceHolderVar (PHV) with lateral references is evaluated above an outer
-- join, while the standard join search finds a valid plan.
--
-- Why LinDP++ fails:
--   When a pulled-up LATERAL subquery evaluates a non-strict expression
--   (such as COALESCE) referencing an outer relation ({a}) and a relation on
--   the nullable side of an outer join within the subquery ({c} in
--   b LEFT JOIN c), PostgreSQL wraps the expression in a PHV with
--     ph_eval_at = {c, oj}   (oj being the relid of the outer join)
--     ph_lateral = {a}
--
--   The PHV can't be evaluated below the outer join.  create_lateral_join_info()
--   adds {a} to c->lateral_relids, but not to c->direct_lateral_relids, as
--   the evaluation site is a join.  The reference becomes direct only for a
--   join rel including both {b} and {c} (add_placeholders_to_joinrel), so
--   join_is_legal() rejects joining {c} to {a} before {b}.
--
--   lindp_collect_special_joins() joins the nodes a PHV with lateral
--   references is evaluated at as a unit (a rigid set), but it considers
--   only the base rels in ph_eval_at, ignoring the outer join.  Here that's
--   a single node {c}, so there's no rigid set, and {c} becomes a dependent
--   join of {a}.  The edge {b} - {c} of the outer join is then closed to
--   {a, b} - {c}, which join_is_legal() rejects, as the reference from {c}
--   to {a} is indirect.  With more rels on the nullable side
--   (b LEFT JOIN (c JOIN d)), the rigid set {c, d} is missing {b}, with the
--   same result.  Every linearization fails in linearized_dp() with:
--     ERROR:  LinDP++: no valid join tree for linearization ...
--   and in iterative DP mode (more than lindp.max_relations relations),
--   goo() fails with:
--     ERROR:  LinDP++: GOO found no valid join for 3 join trees
--   (both abort with Assert(false) in assert-enabled builds).
--
-- Fixed by mapping the outer joins in ph_eval_at to the nodes of their
-- minimal inputs, so that {b, c} (or {b, c, d}) is a rigid set, joined to
-- {a} as a unit (see lindp_collect_special_joins), and the queries below now
-- get a plan.
-- ===========================================================================

LOAD 'lindp';

DROP TABLE IF EXISTS phoj_x, phoj_a, phoj_b, phoj_c, phoj_d, phoj_e CASCADE;

CREATE TABLE phoj_x (id int, x int, y int);
CREATE TABLE phoj_a (id int, x int, y int);
CREATE TABLE phoj_b (id int, x int, y int);
CREATE TABLE phoj_c (id int, x int, y int);
CREATE TABLE phoj_d (id int, x int, y int);
CREATE TABLE phoj_e (id int, x int, y int);

INSERT INTO phoj_x SELECT g, g % 10, g % 7 FROM generate_series(1, 100) g;
INSERT INTO phoj_a SELECT g, g % 10, g % 7 FROM generate_series(1, 100) g;
INSERT INTO phoj_b SELECT g, g % 10, g % 7 FROM generate_series(1, 100) g;
INSERT INTO phoj_c SELECT g, g % 10, g % 7 FROM generate_series(1, 100) g;
INSERT INTO phoj_d SELECT g, g % 10, g % 7 FROM generate_series(1, 100) g;
INSERT INTO phoj_e SELECT g, g % 10, g % 7 FROM generate_series(1, 50) g;

ANALYZE phoj_x, phoj_a, phoj_b, phoj_c, phoj_d, phoj_e;

SET join_collapse_limit = 100;
SET from_collapse_limit = 100;
SET lindp.min_relations = 2;

-- Query 1: ph_eval_at = {c, oj}, a single base rel
-- Used to fail with: ERROR:  LinDP++: no valid join tree for linearization 3 1 2 0
EXPLAIN (COSTS OFF)
SELECT phoj_x.id, ss.v
FROM phoj_x
LEFT JOIN
	(phoj_a CROSS JOIN LATERAL
		(SELECT coalesce(phoj_c.y, phoj_a.y) AS v
		 FROM phoj_b LEFT JOIN phoj_c ON phoj_b.x = phoj_c.x + 5) ss)
ON phoj_x.id = phoj_a.id;

SELECT count(*), sum(ss.v)
FROM phoj_x
LEFT JOIN
	(phoj_a CROSS JOIN LATERAL
		(SELECT coalesce(phoj_c.y, phoj_a.y) AS v
		 FROM phoj_b LEFT JOIN phoj_c ON phoj_b.x = phoj_c.x + 5) ss)
ON phoj_x.id = phoj_a.id;

-- Query 2: nested outer joins, ph_eval_at = {d, oj1, oj2}
-- Used to fail with: ERROR:  LinDP++: no valid join tree for linearization 4 2 3 1 0
EXPLAIN (COSTS OFF)
SELECT phoj_x.id, ss.v
FROM phoj_x
LEFT JOIN
	(phoj_a CROSS JOIN LATERAL
		(SELECT coalesce(phoj_d.y, phoj_a.y) AS v
		 FROM phoj_b
		 LEFT JOIN (phoj_c LEFT JOIN phoj_d ON phoj_c.x = phoj_d.x + 3)
		 ON phoj_b.x = phoj_c.x + 5
		 WHERE phoj_b.id <= 20) ss)
ON phoj_x.id = phoj_a.id;

SELECT count(*), sum(ss.v)
FROM phoj_x
LEFT JOIN
	(phoj_a CROSS JOIN LATERAL
		(SELECT coalesce(phoj_d.y, phoj_a.y) AS v
		 FROM phoj_b
		 LEFT JOIN (phoj_c LEFT JOIN phoj_d ON phoj_c.x = phoj_d.x + 3)
		 ON phoj_b.x = phoj_c.x + 5
		 WHERE phoj_b.id <= 20) ss)
ON phoj_x.id = phoj_a.id;

-- Query 3: lateral reference to the nullable side of another outer join
-- Used to fail with: ERROR:  LinDP++: no valid join tree for linearization 4 2 1 3 0
EXPLAIN (COSTS OFF)
SELECT phoj_x.id, ss.v
FROM phoj_x
LEFT JOIN
	(phoj_a LEFT JOIN phoj_e ON phoj_a.id = phoj_e.id
	 CROSS JOIN LATERAL
		(SELECT coalesce(phoj_c.y, phoj_e.y) AS v
		 FROM phoj_b LEFT JOIN phoj_c ON phoj_b.x = phoj_c.x + 5) ss)
ON phoj_x.id = phoj_a.id;

SELECT count(*), sum(ss.v)
FROM phoj_x
LEFT JOIN
	(phoj_a LEFT JOIN phoj_e ON phoj_a.id = phoj_e.id
	 CROSS JOIN LATERAL
		(SELECT coalesce(phoj_c.y, phoj_e.y) AS v
		 FROM phoj_b LEFT JOIN phoj_c ON phoj_b.x = phoj_c.x + 5) ss)
ON phoj_x.id = phoj_a.id;

-- Query 4: ph_eval_at = {c, d, oj}, the rigid set {c, d} is missing {b}
-- Used to fail with: ERROR:  LinDP++: no valid join tree for linearization 4 3 1 2 0
EXPLAIN (COSTS OFF)
SELECT phoj_x.id, ss.v
FROM phoj_x
LEFT JOIN
	(phoj_a CROSS JOIN LATERAL
		(SELECT coalesce(phoj_c.y, phoj_d.y, phoj_a.y) AS v
		 FROM phoj_b
		 LEFT JOIN (phoj_c JOIN phoj_d ON phoj_c.id = phoj_d.id)
		 ON phoj_b.x = phoj_c.x + 5) ss)
ON phoj_x.id = phoj_a.id;

SELECT count(*), sum(ss.v)
FROM phoj_x
LEFT JOIN
	(phoj_a CROSS JOIN LATERAL
		(SELECT coalesce(phoj_c.y, phoj_d.y, phoj_a.y) AS v
		 FROM phoj_b
		 LEFT JOIN (phoj_c JOIN phoj_d ON phoj_c.id = phoj_d.id)
		 ON phoj_b.x = phoj_c.x + 5) ss)
ON phoj_x.id = phoj_a.id;

-- Queries 1 and 4 in iterative DP mode
-- Used to fail with: ERROR:  LinDP++: GOO found no valid join for 3 join trees
SET lindp.max_relations = 3;

EXPLAIN (COSTS OFF)
SELECT phoj_x.id, ss.v
FROM phoj_x
LEFT JOIN
	(phoj_a CROSS JOIN LATERAL
		(SELECT coalesce(phoj_c.y, phoj_a.y) AS v
		 FROM phoj_b LEFT JOIN phoj_c ON phoj_b.x = phoj_c.x + 5) ss)
ON phoj_x.id = phoj_a.id;

EXPLAIN (COSTS OFF)
SELECT phoj_x.id, ss.v
FROM phoj_x
LEFT JOIN
	(phoj_a CROSS JOIN LATERAL
		(SELECT coalesce(phoj_c.y, phoj_d.y, phoj_a.y) AS v
		 FROM phoj_b
		 LEFT JOIN (phoj_c JOIN phoj_d ON phoj_c.id = phoj_d.id)
		 ON phoj_b.x = phoj_c.x + 5) ss)
ON phoj_x.id = phoj_a.id;

RESET lindp.max_relations;

-- Results with the standard join search, for comparison
SET lindp.enabled = off;

SELECT count(*), sum(ss.v)
FROM phoj_x
LEFT JOIN
	(phoj_a CROSS JOIN LATERAL
		(SELECT coalesce(phoj_c.y, phoj_a.y) AS v
		 FROM phoj_b LEFT JOIN phoj_c ON phoj_b.x = phoj_c.x + 5) ss)
ON phoj_x.id = phoj_a.id;

SELECT count(*), sum(ss.v)
FROM phoj_x
LEFT JOIN
	(phoj_a CROSS JOIN LATERAL
		(SELECT coalesce(phoj_d.y, phoj_a.y) AS v
		 FROM phoj_b
		 LEFT JOIN (phoj_c LEFT JOIN phoj_d ON phoj_c.x = phoj_d.x + 3)
		 ON phoj_b.x = phoj_c.x + 5
		 WHERE phoj_b.id <= 20) ss)
ON phoj_x.id = phoj_a.id;

SELECT count(*), sum(ss.v)
FROM phoj_x
LEFT JOIN
	(phoj_a LEFT JOIN phoj_e ON phoj_a.id = phoj_e.id
	 CROSS JOIN LATERAL
		(SELECT coalesce(phoj_c.y, phoj_e.y) AS v
		 FROM phoj_b LEFT JOIN phoj_c ON phoj_b.x = phoj_c.x + 5) ss)
ON phoj_x.id = phoj_a.id;

SELECT count(*), sum(ss.v)
FROM phoj_x
LEFT JOIN
	(phoj_a CROSS JOIN LATERAL
		(SELECT coalesce(phoj_c.y, phoj_d.y, phoj_a.y) AS v
		 FROM phoj_b
		 LEFT JOIN (phoj_c JOIN phoj_d ON phoj_c.id = phoj_d.id)
		 ON phoj_b.x = phoj_c.x + 5) ss)
ON phoj_x.id = phoj_a.id;

RESET lindp.enabled;

DROP TABLE phoj_x, phoj_a, phoj_b, phoj_c, phoj_d, phoj_e CASCADE;
