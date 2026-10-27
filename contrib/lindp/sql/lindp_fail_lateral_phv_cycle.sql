-- ===========================================================================
-- Queries where LinDP++ fails to build the query graph, because the sets of
-- nodes PlaceHolderVars (PHVs) with lateral references are evaluated at
-- depend on each other through lateral references, while the standard join
-- search finds a plan.
--
-- Why LinDP++ fails:
--   In
--
--     x LEFT JOIN (LATERAL (SELECT ..., coalesce(u.y, v.y, x.y) AS vp
--                  FROM u, w,
--                    LATERAL (SELECT * FROM v WHERE v.x = w.x OFFSET 0) v,
--                    LATERAL (SELECT * FROM z WHERE z.x = u.x OFFSET 0) z) d
--                  JOIN LATERAL (SELECT coalesce(d.wid, d.zid, x.id) AS v) s
--                  ON d.vp = s.v)
--     ON x.id = d.uid
--
--   the COALESCE expressions are wrapped in PHVs with
--     ph_eval_at = {u, v}, ph_lateral = {x}
--     ph_eval_at = {w, z}, ph_lateral = {x}
--
--   The references to x become direct only for a join rel including all the
--   rels a PHV is evaluated at, so lindp_collect_special_joins() joins those
--   as a unit (a rigid set).  But v references w, and z references u, so
--   the set {u, v} can only be joined after w, i.e. after the whole set
--   {w, z}, which can only be joined after u.  Neither set can be joined as
--   a unit, and building the query graph failed with:
--     ERROR:  LinDP++: could not connect nodes 1 and 2
--   (and aborted with Assert(false) in assert-enabled builds).  The standard
--   join search joins (w z) to u before joining v.  Query 2 reduces the
--   LEFT JOIN to an inner join, so that the sets have to be joined after x
--   too, which failed with:
--     ERROR:  LinDP++: could not connect nodes 0 and 1
--   (and aborted with Assert(idx >= 0) in lindp_add_lateral_edges() in
--   assert-enabled builds).
--
--   In query 3, a PHV evaluated at {m1, m2} references w, which references
--   u, and another PHV is evaluated at {u, m2}.  The overlapping sets were
--   merged into {u, m1, m2}, joined to w as a unit, even though w can only
--   be joined after u, which failed the same way as query 1.
--
-- Fixed by extending a rigid set also by the rigid sets (or right-hand sides
-- of special joins) with nodes referencing it laterally, if a node the set
-- references can only be joined after them.  So the set {u, v} is extended
-- to {u, v, w, z}, with {w, z} joined to u before joining v.  And by never
-- extending a set by the nodes it has to be joined after (the nodes a PHV
-- references, and the nodes those reference), so in query 3 the set
-- {m1, m2} does not absorb {u, m2}, but is nested in {u, w, m1, m2}.
-- ===========================================================================

LOAD 'lindp';

DROP TABLE IF EXISTS phcy_u, phcy_v, phcy_w, phcy_x, phcy_z CASCADE;

CREATE TABLE phcy_u (id int, x int, y int);
CREATE TABLE phcy_v (id int, x int, y int);
CREATE TABLE phcy_w (id int, x int, y int);
CREATE TABLE phcy_x (id int, x int, y int);
CREATE TABLE phcy_z (id int, x int, y int);

INSERT INTO phcy_u SELECT g, g % 10, g % 7 FROM generate_series(1, 50) g;
INSERT INTO phcy_v SELECT g, g % 10, g % 7 FROM generate_series(1, 40) g;
INSERT INTO phcy_w SELECT g, g % 10, g % 7 FROM generate_series(1, 30) g;
INSERT INTO phcy_x SELECT g, g % 10, g % 7 FROM generate_series(1, 80) g;
INSERT INTO phcy_z SELECT g, g % 10, g % 7 FROM generate_series(1, 60) g;

ANALYZE phcy_u, phcy_v, phcy_w, phcy_x, phcy_z;

SET join_collapse_limit = 100;
SET from_collapse_limit = 100;
SET lindp.min_relations = 2;

-- Query 1: PHVs evaluated at {u, v} and {w, z}, v references w and
-- z references u
-- Used to fail with: ERROR:  LinDP++: could not connect nodes 1 and 2
EXPLAIN (COSTS OFF)
SELECT x.id, d.uid, d.vp, s.v
FROM phcy_x x
LEFT JOIN (LATERAL (SELECT u.id AS uid, v.id AS vid, w.id AS wid, z.id AS zid,
		coalesce(u.y, v.y, x.y) AS vp
	FROM phcy_u u, phcy_w w,
		LATERAL (SELECT * FROM phcy_v v WHERE v.x = w.x OFFSET 0) v,
		LATERAL (SELECT * FROM phcy_z z WHERE z.x = u.x OFFSET 0) z) d
	JOIN LATERAL (SELECT coalesce(d.wid, d.zid, x.id) AS v) s ON d.vp = s.v)
ON x.id = d.uid;

SELECT count(*), sum(x.id), sum(d.uid), sum(d.vp), sum(s.v)
FROM phcy_x x
LEFT JOIN (LATERAL (SELECT u.id AS uid, v.id AS vid, w.id AS wid, z.id AS zid,
		coalesce(u.y, v.y, x.y) AS vp
	FROM phcy_u u, phcy_w w,
		LATERAL (SELECT * FROM phcy_v v WHERE v.x = w.x OFFSET 0) v,
		LATERAL (SELECT * FROM phcy_z z WHERE z.x = u.x OFFSET 0) z) d
	JOIN LATERAL (SELECT coalesce(d.wid, d.zid, x.id) AS v) s ON d.vp = s.v)
ON x.id = d.uid;

-- Query 2: query 1 with the LEFT JOIN reduced to an inner join
-- Used to fail with: ERROR:  LinDP++: could not connect nodes 0 and 1
EXPLAIN (COSTS OFF)
SELECT x.id, d.uid, d.vp, s.v
FROM phcy_x x
LEFT JOIN (LATERAL (SELECT u.id AS uid, v.id AS vid, w.id AS wid, z.id AS zid,
		coalesce(u.y, v.y, x.y) AS vp
	FROM phcy_u u, phcy_w w,
		LATERAL (SELECT * FROM phcy_v v WHERE v.x = w.x OFFSET 0) v,
		LATERAL (SELECT * FROM phcy_z z WHERE z.x = u.x OFFSET 0) z) d
	JOIN LATERAL (SELECT coalesce(d.wid, d.zid, x.id) AS v) s ON d.vp = s.v)
ON x.id = d.uid
WHERE d.vid > 0;

SELECT count(*), sum(x.id), sum(d.uid), sum(d.vp), sum(s.v)
FROM phcy_x x
LEFT JOIN (LATERAL (SELECT u.id AS uid, v.id AS vid, w.id AS wid, z.id AS zid,
		coalesce(u.y, v.y, x.y) AS vp
	FROM phcy_u u, phcy_w w,
		LATERAL (SELECT * FROM phcy_v v WHERE v.x = w.x OFFSET 0) v,
		LATERAL (SELECT * FROM phcy_z z WHERE z.x = u.x OFFSET 0) z) d
	JOIN LATERAL (SELECT coalesce(d.wid, d.zid, x.id) AS v) s ON d.vp = s.v)
ON x.id = d.uid
WHERE d.vid > 0;

-- Query 3: PHVs evaluated at {m1, m2} and {u, m2}, the first one references
-- w, which references u
-- Used to fail with: ERROR:  LinDP++: could not connect nodes 1 and 2
EXPLAIN (COSTS OFF)
SELECT x.id, u.id, d.v, s.v
FROM phcy_x x
LEFT JOIN ((phcy_u u
	JOIN (LATERAL (SELECT * FROM phcy_w w WHERE w.x = u.x OFFSET 0) w
		LEFT JOIN LATERAL (SELECT m1.id AS m1id, m2.id AS m2id, coalesce(w.y, 0) AS v
			FROM phcy_v m1 JOIN phcy_z m2 ON m1.id = m2.x) d ON true)
	ON u.id = w.id AND u.y = d.m1id)
	CROSS JOIN LATERAL (SELECT coalesce(u.y, d.m2id, x.y) AS v) s)
ON x.id = u.id;

SELECT count(*), sum(x.id), sum(u.id), sum(d.v), sum(s.v)
FROM phcy_x x
LEFT JOIN ((phcy_u u
	JOIN (LATERAL (SELECT * FROM phcy_w w WHERE w.x = u.x OFFSET 0) w
		LEFT JOIN LATERAL (SELECT m1.id AS m1id, m2.id AS m2id, coalesce(w.y, 0) AS v
			FROM phcy_v m1 JOIN phcy_z m2 ON m1.id = m2.x) d ON true)
	ON u.id = w.id AND u.y = d.m1id)
	CROSS JOIN LATERAL (SELECT coalesce(u.y, d.m2id, x.y) AS v) s)
ON x.id = u.id;

-- Queries 1 and 3 in iterative DP mode
-- Used to fail with: ERROR:  LinDP++: could not connect nodes 1 and 2
SET lindp.max_relations = 3;

EXPLAIN (COSTS OFF)
SELECT x.id, d.uid, d.vp, s.v
FROM phcy_x x
LEFT JOIN (LATERAL (SELECT u.id AS uid, v.id AS vid, w.id AS wid, z.id AS zid,
		coalesce(u.y, v.y, x.y) AS vp
	FROM phcy_u u, phcy_w w,
		LATERAL (SELECT * FROM phcy_v v WHERE v.x = w.x OFFSET 0) v,
		LATERAL (SELECT * FROM phcy_z z WHERE z.x = u.x OFFSET 0) z) d
	JOIN LATERAL (SELECT coalesce(d.wid, d.zid, x.id) AS v) s ON d.vp = s.v)
ON x.id = d.uid;

EXPLAIN (COSTS OFF)
SELECT x.id, u.id, d.v, s.v
FROM phcy_x x
LEFT JOIN ((phcy_u u
	JOIN (LATERAL (SELECT * FROM phcy_w w WHERE w.x = u.x OFFSET 0) w
		LEFT JOIN LATERAL (SELECT m1.id AS m1id, m2.id AS m2id, coalesce(w.y, 0) AS v
			FROM phcy_v m1 JOIN phcy_z m2 ON m1.id = m2.x) d ON true)
	ON u.id = w.id AND u.y = d.m1id)
	CROSS JOIN LATERAL (SELECT coalesce(u.y, d.m2id, x.y) AS v) s)
ON x.id = u.id;

RESET lindp.max_relations;

-- Results with the standard join search, for comparison
SET lindp.enabled = off;

SELECT count(*), sum(x.id), sum(d.uid), sum(d.vp), sum(s.v)
FROM phcy_x x
LEFT JOIN (LATERAL (SELECT u.id AS uid, v.id AS vid, w.id AS wid, z.id AS zid,
		coalesce(u.y, v.y, x.y) AS vp
	FROM phcy_u u, phcy_w w,
		LATERAL (SELECT * FROM phcy_v v WHERE v.x = w.x OFFSET 0) v,
		LATERAL (SELECT * FROM phcy_z z WHERE z.x = u.x OFFSET 0) z) d
	JOIN LATERAL (SELECT coalesce(d.wid, d.zid, x.id) AS v) s ON d.vp = s.v)
ON x.id = d.uid;

SELECT count(*), sum(x.id), sum(d.uid), sum(d.vp), sum(s.v)
FROM phcy_x x
LEFT JOIN (LATERAL (SELECT u.id AS uid, v.id AS vid, w.id AS wid, z.id AS zid,
		coalesce(u.y, v.y, x.y) AS vp
	FROM phcy_u u, phcy_w w,
		LATERAL (SELECT * FROM phcy_v v WHERE v.x = w.x OFFSET 0) v,
		LATERAL (SELECT * FROM phcy_z z WHERE z.x = u.x OFFSET 0) z) d
	JOIN LATERAL (SELECT coalesce(d.wid, d.zid, x.id) AS v) s ON d.vp = s.v)
ON x.id = d.uid
WHERE d.vid > 0;

SELECT count(*), sum(x.id), sum(u.id), sum(d.v), sum(s.v)
FROM phcy_x x
LEFT JOIN ((phcy_u u
	JOIN (LATERAL (SELECT * FROM phcy_w w WHERE w.x = u.x OFFSET 0) w
		LEFT JOIN LATERAL (SELECT m1.id AS m1id, m2.id AS m2id, coalesce(w.y, 0) AS v
			FROM phcy_v m1 JOIN phcy_z m2 ON m1.id = m2.x) d ON true)
	ON u.id = w.id AND u.y = d.m1id)
	CROSS JOIN LATERAL (SELECT coalesce(u.y, d.m2id, x.y) AS v) s)
ON x.id = u.id;

RESET lindp.enabled;

DROP TABLE phcy_u, phcy_v, phcy_w, phcy_x, phcy_z CASCADE;
