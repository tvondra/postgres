-- ===========================================================================
-- Queries where LinDP++ fails to connect the query graph, because the rels
-- a lateral PlaceHolderVar (PHV) is evaluated at can't be joined as a unit,
-- while the standard join search finds a valid plan.
--
-- Why LinDP++ fails:
--   When a pulled-up LATERAL subquery evaluates a non-strict expression
--   (such as COALESCE) referencing an outer relation ({a}) and relations
--   {b} and {d} of the subquery, PostgreSQL wraps the expression in a PHV
--   with
--     ph_eval_at = {b, d}
--     ph_lateral = {a}
--
--   lindp_collect_special_joins() joins the nodes a PHV with lateral
--   references is evaluated at as a unit (a rigid set), so that {a} can be
--   joined to {b, d} (see lindp_fail_indirect_lateral_phv).  But here {d} is
--   a LATERAL subquery referencing another LATERAL subquery {c}, which
--   references {b}.  join_is_legal() rejects joining {d} to {b} before {c},
--   as {d} references {b} only indirectly, so the rigid set {b, d} can't be
--   built as a unit.  {c} has to be joined to {b} before {d}, but it's not
--   part of the rigid set, and the dependent joins of the lateral references
--   form a cycle.  Building the query graph fails with:
--     ERROR:  LinDP++: could not connect nodes 1 and 2
--   (and aborts with Assert(false) in assert-enabled builds, or with
--   Assert(idx >= 0) in lindp_add_lateral_edges() for Query 2).
--
--   Queries 1 and 3 got a plan before the rigid sets for lateral PHVs were
--   introduced, as nothing required joining {b, d} as a unit.  Query 2 failed
--   even then, with "no valid join tree for linearization ...", as it needs
--   the rigid set (see lindp_fail_indirect_lateral_phv).
--
-- Fixed by extending the rigid set by the nodes referenced laterally from
-- the set, that reference some nodes of the set themselves (directly or
-- not), so that the rigid set is {b, c, d} (see
-- lindp_collect_special_joins), and the queries below now get a plan.
-- ===========================================================================

LOAD 'lindp';

DROP TABLE IF EXISTS phch_x, phch_a, phch_b, phch_c, phch_d CASCADE;

CREATE TABLE phch_x (id int, x int, y int);
CREATE TABLE phch_a (id int, x int, y int);
CREATE TABLE phch_b (id int, x int, y int);
CREATE TABLE phch_c (id int, x int, y int);
CREATE TABLE phch_d (id int, x int, y int);

INSERT INTO phch_x SELECT g, g % 10, g % 7 FROM generate_series(1, 100) g;
INSERT INTO phch_a SELECT g, g % 10, g % 7 FROM generate_series(1, 100) g;
INSERT INTO phch_b SELECT g, g % 10, g % 7 FROM generate_series(1, 50) g;
INSERT INTO phch_c SELECT g, g % 10, g % 7 FROM generate_series(1, 100) g;
INSERT INTO phch_d SELECT g, g % 10, g % 7 FROM generate_series(1, 100) g;

ANALYZE phch_x, phch_a, phch_b, phch_c, phch_d;

SET join_collapse_limit = 100;
SET from_collapse_limit = 100;
SET lindp.min_relations = 2;

-- Query 1: lateral reference chain {b} <- {c} <- {d}, PHV evaluated at {b, d}
-- Used to fail with: ERROR:  LinDP++: could not connect nodes 1 and 2
EXPLAIN (COSTS OFF)
SELECT a.id, ss.v
FROM phch_a a
LEFT JOIN LATERAL
	(SELECT coalesce(b.x, d.y, a.x) AS v
	 FROM phch_b b
	 CROSS JOIN LATERAL
		(SELECT * FROM phch_c WHERE phch_c.id = b.id ORDER BY phch_c.x LIMIT 1) c
	 CROSS JOIN LATERAL
		(SELECT * FROM phch_d WHERE phch_d.id = c.x ORDER BY phch_d.y LIMIT 1) d) ss
ON true;

SELECT count(*), sum(ss.v)
FROM phch_a a
LEFT JOIN LATERAL
	(SELECT coalesce(b.x, d.y, a.x) AS v
	 FROM phch_b b
	 CROSS JOIN LATERAL
		(SELECT * FROM phch_c WHERE phch_c.id = b.id ORDER BY phch_c.x LIMIT 1) c
	 CROSS JOIN LATERAL
		(SELECT * FROM phch_d WHERE phch_d.id = c.x ORDER BY phch_d.y LIMIT 1) d) ss
ON true;

-- Query 2: the same subquery, with {a} on the same side of the outer join
-- Used to fail with: ERROR:  LinDP++: could not connect nodes 1 and 2
EXPLAIN (COSTS OFF)
SELECT x.id, ss.v
FROM phch_x x
LEFT JOIN
	(phch_a a CROSS JOIN LATERAL
		(SELECT coalesce(b.x, d.y, a.x) AS v
		 FROM phch_b b
		 CROSS JOIN LATERAL
			(SELECT * FROM phch_c WHERE phch_c.id = b.id ORDER BY phch_c.x LIMIT 1) c
		 CROSS JOIN LATERAL
			(SELECT * FROM phch_d WHERE phch_d.id = c.x ORDER BY phch_d.y LIMIT 1) d) ss)
ON x.id = a.id;

SELECT count(*), sum(ss.v)
FROM phch_x x
LEFT JOIN
	(phch_a a CROSS JOIN LATERAL
		(SELECT coalesce(b.x, d.y, a.x) AS v
		 FROM phch_b b
		 CROSS JOIN LATERAL
			(SELECT * FROM phch_c WHERE phch_c.id = b.id ORDER BY phch_c.x LIMIT 1) c
		 CROSS JOIN LATERAL
			(SELECT * FROM phch_d WHERE phch_d.id = c.x ORDER BY phch_d.y LIMIT 1) d) ss)
ON x.id = a.id;

-- Query 3: longer chain {b} <- {c} <- {d} <- {e}, PHV evaluated at {b, e},
-- so the rigid set has to be extended by two nodes
-- Used to fail with: ERROR:  LinDP++: could not connect nodes 1 and 2
EXPLAIN (COSTS OFF)
SELECT a.id, ss.v
FROM phch_a a
LEFT JOIN LATERAL
	(SELECT coalesce(b.x, e.y, a.x) AS v
	 FROM phch_b b
	 CROSS JOIN LATERAL
		(SELECT * FROM phch_c WHERE phch_c.id = b.id ORDER BY phch_c.x LIMIT 1) c
	 CROSS JOIN LATERAL
		(SELECT * FROM phch_d WHERE phch_d.id = c.x ORDER BY phch_d.y LIMIT 1) d
	 CROSS JOIN LATERAL
		(SELECT * FROM phch_c WHERE phch_c.id = d.y ORDER BY phch_c.y LIMIT 1) e) ss
ON true;

SELECT count(*), sum(ss.v)
FROM phch_a a
LEFT JOIN LATERAL
	(SELECT coalesce(b.x, e.y, a.x) AS v
	 FROM phch_b b
	 CROSS JOIN LATERAL
		(SELECT * FROM phch_c WHERE phch_c.id = b.id ORDER BY phch_c.x LIMIT 1) c
	 CROSS JOIN LATERAL
		(SELECT * FROM phch_d WHERE phch_d.id = c.x ORDER BY phch_d.y LIMIT 1) d
	 CROSS JOIN LATERAL
		(SELECT * FROM phch_c WHERE phch_c.id = d.y ORDER BY phch_c.y LIMIT 1) e) ss
ON true;

-- Queries 1 and 2 in iterative DP mode
-- Used to fail with: ERROR:  LinDP++: could not connect nodes 1 and 2
SET lindp.max_relations = 3;

EXPLAIN (COSTS OFF)
SELECT a.id, ss.v
FROM phch_a a
LEFT JOIN LATERAL
	(SELECT coalesce(b.x, d.y, a.x) AS v
	 FROM phch_b b
	 CROSS JOIN LATERAL
		(SELECT * FROM phch_c WHERE phch_c.id = b.id ORDER BY phch_c.x LIMIT 1) c
	 CROSS JOIN LATERAL
		(SELECT * FROM phch_d WHERE phch_d.id = c.x ORDER BY phch_d.y LIMIT 1) d) ss
ON true;

EXPLAIN (COSTS OFF)
SELECT x.id, ss.v
FROM phch_x x
LEFT JOIN
	(phch_a a CROSS JOIN LATERAL
		(SELECT coalesce(b.x, d.y, a.x) AS v
		 FROM phch_b b
		 CROSS JOIN LATERAL
			(SELECT * FROM phch_c WHERE phch_c.id = b.id ORDER BY phch_c.x LIMIT 1) c
		 CROSS JOIN LATERAL
			(SELECT * FROM phch_d WHERE phch_d.id = c.x ORDER BY phch_d.y LIMIT 1) d) ss)
ON x.id = a.id;

RESET lindp.max_relations;

-- Results with the standard join search, for comparison
SET lindp.enabled = off;

SELECT count(*), sum(ss.v)
FROM phch_a a
LEFT JOIN LATERAL
	(SELECT coalesce(b.x, d.y, a.x) AS v
	 FROM phch_b b
	 CROSS JOIN LATERAL
		(SELECT * FROM phch_c WHERE phch_c.id = b.id ORDER BY phch_c.x LIMIT 1) c
	 CROSS JOIN LATERAL
		(SELECT * FROM phch_d WHERE phch_d.id = c.x ORDER BY phch_d.y LIMIT 1) d) ss
ON true;

SELECT count(*), sum(ss.v)
FROM phch_x x
LEFT JOIN
	(phch_a a CROSS JOIN LATERAL
		(SELECT coalesce(b.x, d.y, a.x) AS v
		 FROM phch_b b
		 CROSS JOIN LATERAL
			(SELECT * FROM phch_c WHERE phch_c.id = b.id ORDER BY phch_c.x LIMIT 1) c
		 CROSS JOIN LATERAL
			(SELECT * FROM phch_d WHERE phch_d.id = c.x ORDER BY phch_d.y LIMIT 1) d) ss)
ON x.id = a.id;

SELECT count(*), sum(ss.v)
FROM phch_a a
LEFT JOIN LATERAL
	(SELECT coalesce(b.x, e.y, a.x) AS v
	 FROM phch_b b
	 CROSS JOIN LATERAL
		(SELECT * FROM phch_c WHERE phch_c.id = b.id ORDER BY phch_c.x LIMIT 1) c
	 CROSS JOIN LATERAL
		(SELECT * FROM phch_d WHERE phch_d.id = c.x ORDER BY phch_d.y LIMIT 1) d
	 CROSS JOIN LATERAL
		(SELECT * FROM phch_c WHERE phch_c.id = d.y ORDER BY phch_c.y LIMIT 1) e) ss
ON true;

RESET lindp.enabled;

DROP TABLE phch_x, phch_a, phch_b, phch_c, phch_d CASCADE;
