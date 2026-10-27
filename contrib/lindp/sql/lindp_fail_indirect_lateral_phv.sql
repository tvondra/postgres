-- ===========================================================================
-- Queries where LinDP++ fails to find a valid join tree due to indirect
-- lateral dependencies introduced by join-level PlaceHolderVars (PHVs),
-- while both standard_join_search() and GEQO find valid plans.
--
-- Why LinDP++ fails:
--   When a pulled-up LATERAL subquery on the nullable side of an outer join
--   evaluates a non-strict expression (such as COALESCE) that references both
--   relations inside the subquery ({b, c}) and an outer relation ({a}),
--   PostgreSQL wraps that expression in a PlaceHolderVar with:
--     ph_eval_at = {b, c}
--     ph_lateral = {a}
--
--   In create_lateral_join_info(), PostgreSQL adds {a} to b->lateral_relids
--   and c->lateral_relids, but leaves b->direct_lateral_relids and
--   c->direct_lateral_relids empty because the lateral reference is only
--   indirect (via the PHV evaluated at {b, c}).  Consequently, join_is_legal()
--   forbids joining {a} directly with {b} or {c} alone; {b, c} must be joined
--   first, after which the join relation {b, c} acquires {a} in its
--   direct_lateral_relids and can legally join with {a}.
--
--   However, lindp_lateral_refs() in lindp_graph.c inspects rel->lateral_relids
--   rather than rel->direct_lateral_relids, so lindp_collect_lateral_joins()
--   records dependent joins {a} -> {b} and {a} -> {c}.  lindp_close_nodes()
--   then closes any node set containing {b} or {c} to also include {a}, turning
--   the inner-join edge {b} - {c} into the hyperedge {a, b} - {c}.  In the
--   resulting hypergraph, {b} and {c} have no edge connecting them without
--   {a}, while joining {a} with {b} or {c} is rejected by join_is_legal().
--   Every linearization fails in linearized_dp() with:
--     ERROR:  LinDP++: no valid join tree for linearization ...
--   (and aborts with Assert(false) in assert-enabled builds).
--
-- Fixed by treating {b, c} as a rigid set, joined to {a} as a unit (see
-- lindp_collect_special_joins), so the queries below now get a plan.
-- ===========================================================================

LOAD 'lindp';

DROP TABLE IF EXISTS phv_x, phv_a, phv_b, phv_c,
	phv_p1, phv_p2, phv_p3, phv_p4, phv_p5, phv_p6, phv_p7, phv_p8 CASCADE;

CREATE TABLE phv_x (id int, x int, y int);
CREATE TABLE phv_a (id int, x int, y int);
CREATE TABLE phv_b (id int, x int, y int);
CREATE TABLE phv_c (id int, x int, y int);
CREATE TABLE phv_p1 (id int, x int, y int);
CREATE TABLE phv_p2 (id int, x int, y int);
CREATE TABLE phv_p3 (id int, x int, y int);
CREATE TABLE phv_p4 (id int, x int, y int);
CREATE TABLE phv_p5 (id int, x int, y int);
CREATE TABLE phv_p6 (id int, x int, y int);
CREATE TABLE phv_p7 (id int, x int, y int);
CREATE TABLE phv_p8 (id int, x int, y int);

INSERT INTO phv_x  SELECT g, g % 10, g % 7 FROM generate_series(1, 100) g;
INSERT INTO phv_a  SELECT g, g % 10, g % 7 FROM generate_series(1, 100) g;
INSERT INTO phv_b  SELECT g, g % 10, g % 7 FROM generate_series(1, 100) g;
INSERT INTO phv_c  SELECT g, g % 10, g % 7 FROM generate_series(1, 100) g;
INSERT INTO phv_p1 SELECT g, g % 10, g % 7 FROM generate_series(1, 10)  g;
INSERT INTO phv_p2 SELECT g, g % 10, g % 7 FROM generate_series(1, 10)  g;
INSERT INTO phv_p3 SELECT g, g % 10, g % 7 FROM generate_series(1, 10)  g;
INSERT INTO phv_p4 SELECT g, g % 10, g % 7 FROM generate_series(1, 10)  g;
INSERT INTO phv_p5 SELECT g, g % 10, g % 7 FROM generate_series(1, 10)  g;
INSERT INTO phv_p6 SELECT g, g % 10, g % 7 FROM generate_series(1, 10)  g;
INSERT INTO phv_p7 SELECT g, g % 10, g % 7 FROM generate_series(1, 10)  g;
INSERT INTO phv_p8 SELECT g, g % 10, g % 7 FROM generate_series(1, 10)  g;

ANALYZE phv_x, phv_a, phv_b, phv_c,
	phv_p1, phv_p2, phv_p3, phv_p4, phv_p5, phv_p6, phv_p7, phv_p8;

SET join_collapse_limit = 100;
SET from_collapse_limit = 100;

-- ---------------------------------------------------------------------------
-- Positive controls: standard join search and GEQO both succeed on all three
-- queries below.
-- ---------------------------------------------------------------------------
SET lindp.enabled = off;
SET geqo = off;

-- Query 1 (4-table minimal indirect-lateral PHV): standard search succeeds
EXPLAIN (COSTS OFF)
SELECT phv_x.id, ss.v
FROM phv_x
LEFT JOIN
	(phv_a CROSS JOIN LATERAL
		(SELECT coalesce(phv_b.x, phv_c.y, phv_a.x) AS v
		 FROM phv_b JOIN phv_c ON phv_b.id = phv_c.id) ss)
ON phv_x.id = phv_a.id;

-- Query 2 (4-table FROM-less LATERAL with reduced FULL JOIN): standard succeeds
EXPLAIN (COSTS OFF)
SELECT s2.v0
FROM phv_x r1
LEFT JOIN
	((phv_a r3
	  FULL JOIN (SELECT 3 AS v0 FROM phv_b r5, phv_c r7 WHERE r5.id = r7.y) s1
	  ON r3.y = s1.v0)
	 JOIN LATERAL (SELECT coalesce(r1.x, 2) AS v0, s1.v0 AS v1) s2
	 ON r3.y = s2.v1)
ON r1.id = r3.y
WHERE r3.id = 1;

-- Query 3 (12-relation version at default lindp.min_relations = 12): standard succeeds
EXPLAIN (COSTS OFF)
SELECT phv_x.id, ss.v
FROM phv_x
LEFT JOIN
	(phv_a CROSS JOIN LATERAL
		(SELECT coalesce(phv_b.x, phv_c.y, phv_a.x) AS v
		 FROM phv_b JOIN phv_c ON phv_b.id = phv_c.id) ss)
ON phv_x.id = phv_a.id
JOIN phv_p1 ON phv_p1.id = phv_x.id
JOIN phv_p2 ON phv_p2.id = phv_p1.id
JOIN phv_p3 ON phv_p3.id = phv_p2.id
JOIN phv_p4 ON phv_p4.id = phv_p3.id
JOIN phv_p5 ON phv_p5.id = phv_p4.id
JOIN phv_p6 ON phv_p6.id = phv_p5.id
JOIN phv_p7 ON phv_p7.id = phv_p6.id
JOIN phv_p8 ON phv_p8.id = phv_p7.id;

-- Positive controls with GEQO: all three queries also succeed under GEQO
SET geqo = on;
SET geqo_threshold = 2;

EXPLAIN (COSTS OFF)
SELECT phv_x.id, ss.v
FROM phv_x
LEFT JOIN
	(phv_a CROSS JOIN LATERAL
		(SELECT coalesce(phv_b.x, phv_c.y, phv_a.x) AS v
		 FROM phv_b JOIN phv_c ON phv_b.id = phv_c.id) ss)
ON phv_x.id = phv_a.id;

EXPLAIN (COSTS OFF)
SELECT s2.v0
FROM phv_x r1
LEFT JOIN
	((phv_a r3
	  FULL JOIN (SELECT 3 AS v0 FROM phv_b r5, phv_c r7 WHERE r5.id = r7.y) s1
	  ON r3.y = s1.v0)
	 JOIN LATERAL (SELECT coalesce(r1.x, 2) AS v0, s1.v0 AS v1) s2
	 ON r3.y = s2.v1)
ON r1.id = r3.y
WHERE r3.id = 1;

EXPLAIN (COSTS OFF)
SELECT phv_x.id, ss.v
FROM phv_x
LEFT JOIN
	(phv_a CROSS JOIN LATERAL
		(SELECT coalesce(phv_b.x, phv_c.y, phv_a.x) AS v
		 FROM phv_b JOIN phv_c ON phv_b.id = phv_c.id) ss)
ON phv_x.id = phv_a.id
JOIN phv_p1 ON phv_p1.id = phv_x.id
JOIN phv_p2 ON phv_p2.id = phv_p1.id
JOIN phv_p3 ON phv_p3.id = phv_p2.id
JOIN phv_p4 ON phv_p4.id = phv_p3.id
JOIN phv_p5 ON phv_p5.id = phv_p4.id
JOIN phv_p6 ON phv_p6.id = phv_p5.id
JOIN phv_p7 ON phv_p7.id = phv_p6.id
JOIN phv_p8 ON phv_p8.id = phv_p7.id;

-- ---------------------------------------------------------------------------
-- Previously failing queries under LinDP++
-- (Note: on assert-enabled builds, the first failing query below triggered
-- Assert(false) in lindp_failure(); on non-assert builds each raised ERROR.)
-- ---------------------------------------------------------------------------
SET geqo = off;
SET geqo_threshold = 12;
SET lindp.enabled = on;

-- Query 3 first (uses default lindp.min_relations = 12 and lindp.seeds = 10):
-- Used to fail with: ERROR:  LinDP++: no valid join tree for linearization ...
EXPLAIN (COSTS OFF)
SELECT phv_x.id, ss.v
FROM phv_x
LEFT JOIN
	(phv_a CROSS JOIN LATERAL
		(SELECT coalesce(phv_b.x, phv_c.y, phv_a.x) AS v
		 FROM phv_b JOIN phv_c ON phv_b.id = phv_c.id) ss)
ON phv_x.id = phv_a.id
JOIN phv_p1 ON phv_p1.id = phv_x.id
JOIN phv_p2 ON phv_p2.id = phv_p1.id
JOIN phv_p3 ON phv_p3.id = phv_p2.id
JOIN phv_p4 ON phv_p4.id = phv_p3.id
JOIN phv_p5 ON phv_p5.id = phv_p4.id
JOIN phv_p6 ON phv_p6.id = phv_p5.id
JOIN phv_p7 ON phv_p7.id = phv_p6.id
JOIN phv_p8 ON phv_p8.id = phv_p7.id;

-- Query 1 (4-table minimal reproducer, with lindp.min_relations = 2):
-- Used to fail with: ERROR:  LinDP++: no valid join tree for linearization 3 1 2 0
SET lindp.min_relations = 2;

EXPLAIN (COSTS OFF)
SELECT phv_x.id, ss.v
FROM phv_x
LEFT JOIN
	(phv_a CROSS JOIN LATERAL
		(SELECT coalesce(phv_b.x, phv_c.y, phv_a.x) AS v
		 FROM phv_b JOIN phv_c ON phv_b.id = phv_c.id) ss)
ON phv_x.id = phv_a.id;

-- Query 2 (4-table FROM-less LATERAL with reduced FULL JOIN):
-- Used to fail with: ERROR:  LinDP++: no valid join tree for linearization 3 2 0 1
EXPLAIN (COSTS OFF)
SELECT s2.v0
FROM phv_x r1
LEFT JOIN
	((phv_a r3
	  FULL JOIN (SELECT 3 AS v0 FROM phv_b r5, phv_c r7 WHERE r5.id = r7.y) s1
	  ON r3.y = s1.v0)
	 JOIN LATERAL (SELECT coalesce(r1.x, 2) AS v0, s1.v0 AS v1) s2
	 ON r3.y = s2.v1)
ON r1.id = r3.y
WHERE r3.id = 1;

DROP TABLE phv_x, phv_a, phv_b, phv_c,
	phv_p1, phv_p2, phv_p3, phv_p4, phv_p5, phv_p6, phv_p7, phv_p8 CASCADE;
