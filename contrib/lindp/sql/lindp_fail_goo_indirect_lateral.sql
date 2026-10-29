-- ===========================================================================
-- Queries where GOO / iterative DP (goo_dp in lindp_idp.c, used when the
-- number of relations exceeds lindp.max_relations) fails to find any legal
-- join tree, while both standard_join_search() and GEQO find valid plans.
--
-- Two distinct failure modes in GOO-DP are demonstrated below:
--
-- 1. Failure inside goo() / goo_force_join() itself:
--      ERROR:  LinDP++: GOO found no valid join for 2 join trees
--    When a pulled-up LATERAL subquery s3 over {s4, r8, r9} on the nullable
--    side of an outer join outputs a non-strict expression coalesce(r2.y, 6),
--    PostgreSQL wraps it in a PlaceHolderVar with ph_eval_at = {s4, r8, r9}
--    and ph_lateral = {r2}.  If one member of ph_eval_at (s4) also has a
--    direct lateral reference to r2 while the other members (r8, r9) only
--    reference r2 indirectly through the PHV, join_is_legal({r2}, {s4}) is
--    true.  The greedy GOO step joins {r2, s4} into a single tree T1 before
--    {s4, r8, r9} has been assembled, and joins {r8, r9} into T2.  From that
--    state, T2 = {r8, r9} is still a proper subset of ph_eval_at = {s4, r8, r9}
--    and cannot acquire direct_lateral_relids = {r2} without s4, while s4 is
--    already merged with r2 in T1.  join_is_legal(T1, T2) rejects the final
--    join ("only indirect refs"), leaving goo_force_join() stuck with 2 trees.
--
-- 2. Failure during the IDP refinement phase (goo_dp_optimize -> lindp_search):
--      ERROR:  LinDP++: no valid join tree for linearization 2 0 1
--    When none of the members of ph_eval_at has a direct lateral reference to
--    the outer relation, goo_force_join() manages to join {goo_b, goo_c} first
--    during the greedy phase, but the subsequent IDP refinement step invokes
--    lindp_search() on the 3-relation subtree {goo_a, goo_b, goo_c}, which
--    fails because lindp_close_nodes() closes {goo_b} - {goo_c} to include
--    goo_a.
--
-- Both failures were fixed by treating the rels a placeholder with lateral
-- references is evaluated at as a rigid set, joined to the referenced rels
-- as a unit (see lindp_collect_special_joins).
-- ===========================================================================

LOAD 'lindp';

DROP TABLE IF EXISTS goo_x, goo_a, goo_b, goo_c CASCADE;

CREATE TABLE goo_x (id int, x int, y int);
CREATE TABLE goo_a (id int, x int, y int);
CREATE TABLE goo_b (id int, x int, y int);
CREATE TABLE goo_c (id int, x int, y int);

INSERT INTO goo_x SELECT g, g % 10, g % 7 FROM generate_series(1, 50)  g;
INSERT INTO goo_a SELECT g, g % 10, g % 7 FROM generate_series(1, 50)  g;
INSERT INTO goo_b SELECT g, g % 10, g % 7 FROM generate_series(1, 100) g;
INSERT INTO goo_c SELECT g, g % 10, g % 7 FROM generate_series(1, 100) g;

ANALYZE goo_x, goo_a, goo_b, goo_c;

SET join_collapse_limit = 100;
SET from_collapse_limit = 100;

-- ---------------------------------------------------------------------------
-- Positive controls: standard_join_search() and GEQO both succeed on both
-- queries.
-- ---------------------------------------------------------------------------
SET lindp.enabled = off;
SET geqo = off;

-- Query 1 (greedy trap in goo()): standard search succeeds
EXPLAIN (COSTS OFF)
SELECT goo_x.id, s3.v1
FROM goo_x
FULL JOIN (
	goo_a r2
	CROSS JOIN LATERAL (
		SELECT r8.id AS v0, coalesce(r2.y, 6) AS v1
		FROM (SELECT coalesce(r2.id, 3) AS v0 FROM goo_b OFFSET 0) s4,
		     goo_b r8,
		     goo_c r9
		WHERE r9.y = r2.y AND r9.x = r9.id
	) s3
) ON goo_x.x = r2.id AND goo_x.id = s3.v0;

-- Query 2 (IDP refinement failure in goo_dp()): standard search succeeds
EXPLAIN (COSTS OFF)
SELECT goo_x.id, ss.v
FROM goo_x
LEFT JOIN
	(goo_a CROSS JOIN LATERAL
		(SELECT coalesce(goo_b.x, goo_c.y, goo_a.x) AS v
		 FROM goo_b JOIN goo_c ON goo_b.id = goo_c.id) ss)
ON goo_x.id = goo_a.id;

SET geqo = on;
SET geqo_threshold = 2;

-- Query 1: GEQO succeeds
EXPLAIN (COSTS OFF)
SELECT goo_x.id, s3.v1
FROM goo_x
FULL JOIN (
	goo_a r2
	CROSS JOIN LATERAL (
		SELECT r8.id AS v0, coalesce(r2.y, 6) AS v1
		FROM (SELECT coalesce(r2.id, 3) AS v0 FROM goo_b OFFSET 0) s4,
		     goo_b r8,
		     goo_c r9
		WHERE r9.y = r2.y AND r9.x = r9.id
	) s3
) ON goo_x.x = r2.id AND goo_x.id = s3.v0;

-- Query 2: GEQO succeeds
EXPLAIN (COSTS OFF)
SELECT goo_x.id, ss.v
FROM goo_x
LEFT JOIN
	(goo_a CROSS JOIN LATERAL
		(SELECT coalesce(goo_b.x, goo_c.y, goo_a.x) AS v
		 FROM goo_b JOIN goo_c ON goo_b.id = goo_c.id) ss)
ON goo_x.id = goo_a.id;

-- ---------------------------------------------------------------------------
-- Previously failing queries under GOO-DP (nrels = 4 > lindp.max_relations = 3)
-- ---------------------------------------------------------------------------
SET geqo = off;
SET geqo_threshold = 12;
SET lindp.enabled = on;
SET lindp.min_relations = 2;
SET lindp.max_relations = 3;
SET lindp.idp = on;

-- Query 1: used to fail inside goo_force_join() with:
--   ERROR:  LinDP++: GOO found no valid join for 2 join trees
EXPLAIN (COSTS OFF)
SELECT goo_x.id, s3.v1
FROM goo_x
FULL JOIN (
	goo_a r2
	CROSS JOIN LATERAL (
		SELECT r8.id AS v0, coalesce(r2.y, 6) AS v1
		FROM (SELECT coalesce(r2.id, 3) AS v0 FROM goo_b OFFSET 0) s4,
		     goo_b r8,
		     goo_c r9
		WHERE r9.y = r2.y AND r9.x = r9.id
	) s3
) ON goo_x.x = r2.id AND goo_x.id = s3.v0;

-- Query 2: goo() builds initial tree, then IDP window optimization used to
-- fail with:
--   ERROR:  LinDP++: no valid join tree for linearization 2 0 1
EXPLAIN (COSTS OFF)
SELECT goo_x.id, ss.v
FROM goo_x
LEFT JOIN
	(goo_a CROSS JOIN LATERAL
		(SELECT coalesce(goo_b.x, goo_c.y, goo_a.x) AS v
		 FROM goo_b JOIN goo_c ON goo_b.id = goo_c.id) ss)
ON goo_x.id = goo_a.id;

DROP TABLE goo_x, goo_a, goo_b, goo_c CASCADE;
