-- ===========================================================================
-- Queries where LinDP++ fails to build the query graph (or to find a join
-- tree for the linearization), because the rels a PlaceHolderVar (PHV) with
-- lateral references is evaluated at depend on each other through a chain
-- of lateral references and outer joins, while the standard join search
-- finds a plan.
--
-- Why LinDP++ fails:
--   In
--
--     x LEFT JOIN LATERAL
--       (SELECT ..., coalesce(b.y, d.y, x.y) AS v
--        FROM b
--          JOIN (c RIGHT JOIN LATERAL
--                  (SELECT * FROM e WHERE e.x = b.x OFFSET 0) e
--                ON e.id = c.x) ON b.id = e.id
--          JOIN LATERAL (SELECT * FROM d WHERE d.x = c.y OFFSET 0) d
--          ON d.id = b.id) s
--     ON x.id = s.bid
--
--   the COALESCE is wrapped in a PHV with
--     ph_eval_at = {b, d}, ph_lateral = {x}
--
--   lindp_collect_special_joins() joins the rels the PHV is evaluated at as
--   a unit (a rigid set), extended by the nodes referenced laterally from
--   the set that reference some nodes of the set themselves (see
--   lindp_fail_lateral_phv_chain).  Here d references c, which does not
--   reference the set, but is on the nullable side of (e LEFT JOIN c), with
--   e referencing b.  So c can only be joined after e, which can only be
--   joined after b, and the set {b, d} can't be built as a unit.  Building
--   the query graph failed with:
--     ERROR:  LinDP++: could not connect nodes 1 and 2
--   (and aborted with Assert(false) in assert-enabled builds).  Query 2
--   reduces the LEFT JOIN to an inner join, so that the set has to be
--   joined after x too, which failed with:
--     ERROR:  LinDP++: could not connect nodes 0 and 1
--   (and aborted with Assert(idx >= 0) in lindp_add_lateral_edges() in
--   assert-enabled builds).
--
--   In query 3, the PHV is evaluated above an outer join (a LEFT JOIN e),
--   i.e. at {a, e}, with e referencing c on the nullable side of
--   (b LEFT JOIN c), and b referencing a.  That failed with:
--     ERROR:  LinDP++: could not connect nodes 1 and 2
--   (and aborted with Assert(idx >= 0) in lindp_add_lateral_edges() in
--   assert-enabled builds).
--
--   In query 4, the PHV is evaluated at {a, c}, with c referencing f on the
--   nullable side of (y LEFT JOIN f), and f referencing a.  The min_righthand
--   of the left join {f} was extended by the PHV set, as the PHV set can
--   only be joined after f (c references f), while the node referenced from
--   f (a) is in that set.  But join_is_legal() rejects joining a to f before
--   performing the left join, so the set {a, c, f} could not be built, and
--   that failed with:
--     ERROR:  LinDP++: no valid join tree for linearization 0 2 4 1 3
--
--   Query 5 combines both: the PHV is evaluated at {a, c}, with c
--   referencing g in the min_righthand {f, g} of (y LEFT JOIN (f JOIN g)),
--   f referencing e on the nullable side of (h LEFT JOIN e), and h
--   referencing a.  Query 6 is similar, except that {f, g} are the rels
--   another PHV with lateral references is evaluated at, instead of the
--   min_righthand of a left join.  Both failed with:
--     ERROR:  LinDP++: could not connect nodes 1 and 2
--
-- Fixed by following the lateral references, the outer joins and the rels
-- of other PHVs when looking for the referenced nodes that can only be
-- joined after the set, so that the set is extended to {b, c, d, e}, with
-- ((b e) LEFT JOIN c) joined before d (to {a, b, c, e} in query 3, and the
-- set of the other PHV {f, g} to all rels of the subquery in query 6), and
-- by never extending the min_righthand of a special join beyond its
-- syntactic right-hand side, so that the PHV set is extended instead (to
-- {a, c, f, y} in query 4, and to all rels of the subquery in query 5).
-- ===========================================================================

LOAD 'lindp';

DROP TABLE IF EXISTS phoc_a, phoc_b, phoc_c, phoc_d, phoc_e, phoc_f, phoc_g,
	phoc_h, phoc_x, phoc_y CASCADE;

CREATE TABLE phoc_a (id int, x int, y int);
CREATE TABLE phoc_b (id int, x int, y int);
CREATE TABLE phoc_c (id int, x int, y int);
CREATE TABLE phoc_d (id int, x int, y int);
CREATE TABLE phoc_e (id int, x int, y int);
CREATE TABLE phoc_f (id int, x int, y int);
CREATE TABLE phoc_g (id int, x int, y int);
CREATE TABLE phoc_h (id int, x int, y int);
CREATE TABLE phoc_x (id int, x int, y int);
CREATE TABLE phoc_y (id int, x int, y int);

INSERT INTO phoc_a SELECT g, g % 10, g % 7 FROM generate_series(1, 50) g;
INSERT INTO phoc_b SELECT g, g % 10, g % 7 FROM generate_series(1, 40) g;
INSERT INTO phoc_c SELECT g, g % 10, g % 7 FROM generate_series(1, 30) g;
INSERT INTO phoc_d SELECT g, g % 10, g % 7 FROM generate_series(1, 60) g;
INSERT INTO phoc_e SELECT g, g % 10, g % 7 FROM generate_series(1, 70) g;
INSERT INTO phoc_f SELECT g, g % 10, g % 7 FROM generate_series(1, 45) g;
INSERT INTO phoc_g SELECT g, g % 10, g % 7 FROM generate_series(1, 35) g;
INSERT INTO phoc_h SELECT g, g % 10, g % 7 FROM generate_series(1, 55) g;
INSERT INTO phoc_x SELECT g, g % 10, g % 7 FROM generate_series(1, 80) g;
INSERT INTO phoc_y SELECT g, g % 10, g % 7 FROM generate_series(1, 25) g;

ANALYZE phoc_a, phoc_b, phoc_c, phoc_d, phoc_e, phoc_f, phoc_g, phoc_h,
	phoc_x, phoc_y;

SET join_collapse_limit = 100;
SET from_collapse_limit = 100;
SET lindp.min_relations = 2;

-- Query 1: PHV evaluated at {b, d}, d references c, which can only be
-- joined after e, which references b
-- Used to fail with: ERROR:  LinDP++: could not connect nodes 1 and 2
EXPLAIN (COSTS OFF)
SELECT x.id, s.bid, s.cid, s.v
FROM phoc_x x
LEFT JOIN LATERAL (SELECT b.id AS bid, c.id AS cid, d.id AS did,
		coalesce(b.y, d.y, x.y) AS v
	FROM phoc_b b
		JOIN (phoc_c c
			RIGHT JOIN LATERAL (SELECT * FROM phoc_e e WHERE e.x = b.x OFFSET 0) e
			ON e.id = c.x) ON b.id = e.id
		JOIN LATERAL (SELECT * FROM phoc_d d WHERE d.x = c.y OFFSET 0) d
		ON d.id = b.id) s
ON x.id = s.bid;

SELECT count(*), sum(x.id), sum(s.bid), sum(s.cid), sum(s.v)
FROM phoc_x x
LEFT JOIN LATERAL (SELECT b.id AS bid, c.id AS cid, d.id AS did,
		coalesce(b.y, d.y, x.y) AS v
	FROM phoc_b b
		JOIN (phoc_c c
			RIGHT JOIN LATERAL (SELECT * FROM phoc_e e WHERE e.x = b.x OFFSET 0) e
			ON e.id = c.x) ON b.id = e.id
		JOIN LATERAL (SELECT * FROM phoc_d d WHERE d.x = c.y OFFSET 0) d
		ON d.id = b.id) s
ON x.id = s.bid;

-- Query 2: query 1 with the LEFT JOIN reduced to an inner join
-- Used to fail with: ERROR:  LinDP++: could not connect nodes 0 and 1
EXPLAIN (COSTS OFF)
SELECT x.id, s.bid, s.cid, s.v
FROM phoc_x x
LEFT JOIN LATERAL (SELECT b.id AS bid, c.id AS cid, d.id AS did,
		coalesce(b.y, d.y, x.y) AS v
	FROM phoc_b b
		JOIN (phoc_c c
			RIGHT JOIN LATERAL (SELECT * FROM phoc_e e WHERE e.x = b.x OFFSET 0) e
			ON e.id = c.x) ON b.id = e.id
		JOIN LATERAL (SELECT * FROM phoc_d d WHERE d.x = c.y OFFSET 0) d
		ON d.id = b.id) s
ON x.id = s.bid
WHERE s.did > 0;

SELECT count(*), sum(x.id), sum(s.bid), sum(s.cid), sum(s.v)
FROM phoc_x x
LEFT JOIN LATERAL (SELECT b.id AS bid, c.id AS cid, d.id AS did,
		coalesce(b.y, d.y, x.y) AS v
	FROM phoc_b b
		JOIN (phoc_c c
			RIGHT JOIN LATERAL (SELECT * FROM phoc_e e WHERE e.x = b.x OFFSET 0) e
			ON e.id = c.x) ON b.id = e.id
		JOIN LATERAL (SELECT * FROM phoc_d d WHERE d.x = c.y OFFSET 0) d
		ON d.id = b.id) s
ON x.id = s.bid
WHERE s.did > 0;

-- Query 3: PHV evaluated above (a LEFT JOIN e), e references c, which can
-- only be joined after b, which references a
-- Used to fail with: ERROR:  LinDP++: could not connect nodes 1 and 2
EXPLAIN (COSTS OFF)
SELECT x.id, s.aid, s.bid, s.v
FROM phoc_x x
LEFT JOIN LATERAL (SELECT a.id AS aid, t.bid, e.id AS eid,
		coalesce(e.y, x.y) AS v
	FROM phoc_a a
		CROSS JOIN LATERAL (SELECT b.id AS bid, c.y AS cy
			FROM (SELECT * FROM phoc_b b WHERE b.x = a.x OFFSET 0) b
			LEFT JOIN phoc_c c ON b.id = c.x) t
		LEFT JOIN LATERAL (SELECT * FROM phoc_e e WHERE e.x = t.cy OFFSET 0) e
		ON a.y = e.y) s
ON x.id = s.aid;

SELECT count(*), sum(x.id), sum(s.aid), sum(s.bid), sum(s.v)
FROM phoc_x x
LEFT JOIN LATERAL (SELECT a.id AS aid, t.bid, e.id AS eid,
		coalesce(e.y, x.y) AS v
	FROM phoc_a a
		CROSS JOIN LATERAL (SELECT b.id AS bid, c.y AS cy
			FROM (SELECT * FROM phoc_b b WHERE b.x = a.x OFFSET 0) b
			LEFT JOIN phoc_c c ON b.id = c.x) t
		LEFT JOIN LATERAL (SELECT * FROM phoc_e e WHERE e.x = t.cy OFFSET 0) e
		ON a.y = e.y) s
ON x.id = s.aid;

-- Query 4: PHV evaluated at {a, c}, c references f on the nullable side of
-- (y LEFT JOIN f), which references a
-- Used to fail with:
--   ERROR:  LinDP++: no valid join tree for linearization 0 2 4 1 3
EXPLAIN (COSTS OFF)
SELECT x.id, s.aid, s.cid, s.v
FROM phoc_x x
LEFT JOIN LATERAL (SELECT a.id AS aid, c.id AS cid,
		coalesce(a.y, c.y, x.y) AS v
	FROM phoc_a a
		JOIN (phoc_y y
			LEFT JOIN LATERAL (SELECT * FROM phoc_f f WHERE f.x = a.x OFFSET 0) f
			ON y.id = f.id) ON y.x = a.x
		JOIN LATERAL (SELECT * FROM phoc_c c WHERE c.x = f.x OFFSET 0) c
		ON true) s
ON x.id = s.aid;

SELECT count(*), sum(x.id), sum(s.aid), sum(s.cid), sum(s.v)
FROM phoc_x x
LEFT JOIN LATERAL (SELECT a.id AS aid, c.id AS cid,
		coalesce(a.y, c.y, x.y) AS v
	FROM phoc_a a
		JOIN (phoc_y y
			LEFT JOIN LATERAL (SELECT * FROM phoc_f f WHERE f.x = a.x OFFSET 0) f
			ON y.id = f.id) ON y.x = a.x
		JOIN LATERAL (SELECT * FROM phoc_c c WHERE c.x = f.x OFFSET 0) c
		ON true) s
ON x.id = s.aid;

-- Query 5: PHV evaluated at {a, c}, c references g in the min_righthand of
-- (y LEFT JOIN (f JOIN g)), f references e, which can only be joined after
-- h, which references a
-- Used to fail with: ERROR:  LinDP++: could not connect nodes 1 and 2
EXPLAIN (COSTS OFF)
SELECT x.id, s.aid, s.cid, s.v
FROM phoc_x x
LEFT JOIN LATERAL (SELECT a.id AS aid, c.id AS cid,
		coalesce(a.y, c.y, x.y) AS v
	FROM phoc_a a
		JOIN LATERAL (SELECT * FROM phoc_h h WHERE h.x = a.x OFFSET 0) h ON true
		LEFT JOIN phoc_e e ON e.id = h.id
		JOIN (phoc_y y
			LEFT JOIN (LATERAL (SELECT * FROM phoc_f f WHERE f.x = e.x OFFSET 0) f
				JOIN phoc_g g ON f.id = g.id) ON y.id = g.id) ON y.x = a.x
		JOIN LATERAL (SELECT * FROM phoc_c c WHERE c.x = g.x OFFSET 0) c
		ON true) s
ON x.id = s.aid;

SELECT count(*), sum(x.id), sum(s.aid), sum(s.cid), sum(s.v)
FROM phoc_x x
LEFT JOIN LATERAL (SELECT a.id AS aid, c.id AS cid,
		coalesce(a.y, c.y, x.y) AS v
	FROM phoc_a a
		JOIN LATERAL (SELECT * FROM phoc_h h WHERE h.x = a.x OFFSET 0) h ON true
		LEFT JOIN phoc_e e ON e.id = h.id
		JOIN (phoc_y y
			LEFT JOIN (LATERAL (SELECT * FROM phoc_f f WHERE f.x = e.x OFFSET 0) f
				JOIN phoc_g g ON f.id = g.id) ON y.id = g.id) ON y.x = a.x
		JOIN LATERAL (SELECT * FROM phoc_c c WHERE c.x = g.x OFFSET 0) c
		ON true) s
ON x.id = s.aid;

-- Query 6: query 5 with {f, g} being the rels another PHV is evaluated at
-- Used to fail with: ERROR:  LinDP++: could not connect nodes 1 and 2
EXPLAIN (COSTS OFF)
SELECT x.id, s.aid, s.cid, s.v, s.w
FROM phoc_x x
LEFT JOIN LATERAL (SELECT a.id AS aid, c.id AS cid,
		coalesce(a.y, c.y, x.y) AS v, t.w
	FROM phoc_a a
		JOIN LATERAL (SELECT * FROM phoc_h h WHERE h.x = a.x OFFSET 0) h ON true
		LEFT JOIN phoc_e e ON e.id = h.id
		JOIN LATERAL (SELECT f.id AS fid, g.id AS gid, g.x AS gx,
				coalesce(f.y, g.y, x.y) AS w
			FROM (SELECT * FROM phoc_f f WHERE f.x = e.x OFFSET 0) f
				JOIN phoc_g g ON f.id = g.id) t ON t.fid = a.id
		JOIN LATERAL (SELECT * FROM phoc_c c WHERE c.x = t.gx OFFSET 0) c
		ON true) s
ON x.id = s.aid;

SELECT count(*), sum(x.id), sum(s.aid), sum(s.cid), sum(s.v), sum(s.w)
FROM phoc_x x
LEFT JOIN LATERAL (SELECT a.id AS aid, c.id AS cid,
		coalesce(a.y, c.y, x.y) AS v, t.w
	FROM phoc_a a
		JOIN LATERAL (SELECT * FROM phoc_h h WHERE h.x = a.x OFFSET 0) h ON true
		LEFT JOIN phoc_e e ON e.id = h.id
		JOIN LATERAL (SELECT f.id AS fid, g.id AS gid, g.x AS gx,
				coalesce(f.y, g.y, x.y) AS w
			FROM (SELECT * FROM phoc_f f WHERE f.x = e.x OFFSET 0) f
				JOIN phoc_g g ON f.id = g.id) t ON t.fid = a.id
		JOIN LATERAL (SELECT * FROM phoc_c c WHERE c.x = t.gx OFFSET 0) c
		ON true) s
ON x.id = s.aid;

-- Queries 1, 3 and 5 in iterative DP mode
-- Used to fail with: ERROR:  LinDP++: could not connect nodes 1 and 2
SET lindp.max_relations = 3;

EXPLAIN (COSTS OFF)
SELECT x.id, s.bid, s.cid, s.v
FROM phoc_x x
LEFT JOIN LATERAL (SELECT b.id AS bid, c.id AS cid, d.id AS did,
		coalesce(b.y, d.y, x.y) AS v
	FROM phoc_b b
		JOIN (phoc_c c
			RIGHT JOIN LATERAL (SELECT * FROM phoc_e e WHERE e.x = b.x OFFSET 0) e
			ON e.id = c.x) ON b.id = e.id
		JOIN LATERAL (SELECT * FROM phoc_d d WHERE d.x = c.y OFFSET 0) d
		ON d.id = b.id) s
ON x.id = s.bid;

EXPLAIN (COSTS OFF)
SELECT x.id, s.aid, s.bid, s.v
FROM phoc_x x
LEFT JOIN LATERAL (SELECT a.id AS aid, t.bid, e.id AS eid,
		coalesce(e.y, x.y) AS v
	FROM phoc_a a
		CROSS JOIN LATERAL (SELECT b.id AS bid, c.y AS cy
			FROM (SELECT * FROM phoc_b b WHERE b.x = a.x OFFSET 0) b
			LEFT JOIN phoc_c c ON b.id = c.x) t
		LEFT JOIN LATERAL (SELECT * FROM phoc_e e WHERE e.x = t.cy OFFSET 0) e
		ON a.y = e.y) s
ON x.id = s.aid;

EXPLAIN (COSTS OFF)
SELECT x.id, s.aid, s.cid, s.v
FROM phoc_x x
LEFT JOIN LATERAL (SELECT a.id AS aid, c.id AS cid,
		coalesce(a.y, c.y, x.y) AS v
	FROM phoc_a a
		JOIN LATERAL (SELECT * FROM phoc_h h WHERE h.x = a.x OFFSET 0) h ON true
		LEFT JOIN phoc_e e ON e.id = h.id
		JOIN (phoc_y y
			LEFT JOIN (LATERAL (SELECT * FROM phoc_f f WHERE f.x = e.x OFFSET 0) f
				JOIN phoc_g g ON f.id = g.id) ON y.id = g.id) ON y.x = a.x
		JOIN LATERAL (SELECT * FROM phoc_c c WHERE c.x = g.x OFFSET 0) c
		ON true) s
ON x.id = s.aid;

RESET lindp.max_relations;

-- Results with the standard join search, for comparison
SET lindp.enabled = off;

SELECT count(*), sum(x.id), sum(s.bid), sum(s.cid), sum(s.v)
FROM phoc_x x
LEFT JOIN LATERAL (SELECT b.id AS bid, c.id AS cid, d.id AS did,
		coalesce(b.y, d.y, x.y) AS v
	FROM phoc_b b
		JOIN (phoc_c c
			RIGHT JOIN LATERAL (SELECT * FROM phoc_e e WHERE e.x = b.x OFFSET 0) e
			ON e.id = c.x) ON b.id = e.id
		JOIN LATERAL (SELECT * FROM phoc_d d WHERE d.x = c.y OFFSET 0) d
		ON d.id = b.id) s
ON x.id = s.bid;

SELECT count(*), sum(x.id), sum(s.bid), sum(s.cid), sum(s.v)
FROM phoc_x x
LEFT JOIN LATERAL (SELECT b.id AS bid, c.id AS cid, d.id AS did,
		coalesce(b.y, d.y, x.y) AS v
	FROM phoc_b b
		JOIN (phoc_c c
			RIGHT JOIN LATERAL (SELECT * FROM phoc_e e WHERE e.x = b.x OFFSET 0) e
			ON e.id = c.x) ON b.id = e.id
		JOIN LATERAL (SELECT * FROM phoc_d d WHERE d.x = c.y OFFSET 0) d
		ON d.id = b.id) s
ON x.id = s.bid
WHERE s.did > 0;

SELECT count(*), sum(x.id), sum(s.aid), sum(s.bid), sum(s.v)
FROM phoc_x x
LEFT JOIN LATERAL (SELECT a.id AS aid, t.bid, e.id AS eid,
		coalesce(e.y, x.y) AS v
	FROM phoc_a a
		CROSS JOIN LATERAL (SELECT b.id AS bid, c.y AS cy
			FROM (SELECT * FROM phoc_b b WHERE b.x = a.x OFFSET 0) b
			LEFT JOIN phoc_c c ON b.id = c.x) t
		LEFT JOIN LATERAL (SELECT * FROM phoc_e e WHERE e.x = t.cy OFFSET 0) e
		ON a.y = e.y) s
ON x.id = s.aid;

SELECT count(*), sum(x.id), sum(s.aid), sum(s.cid), sum(s.v)
FROM phoc_x x
LEFT JOIN LATERAL (SELECT a.id AS aid, c.id AS cid,
		coalesce(a.y, c.y, x.y) AS v
	FROM phoc_a a
		JOIN (phoc_y y
			LEFT JOIN LATERAL (SELECT * FROM phoc_f f WHERE f.x = a.x OFFSET 0) f
			ON y.id = f.id) ON y.x = a.x
		JOIN LATERAL (SELECT * FROM phoc_c c WHERE c.x = f.x OFFSET 0) c
		ON true) s
ON x.id = s.aid;

SELECT count(*), sum(x.id), sum(s.aid), sum(s.cid), sum(s.v)
FROM phoc_x x
LEFT JOIN LATERAL (SELECT a.id AS aid, c.id AS cid,
		coalesce(a.y, c.y, x.y) AS v
	FROM phoc_a a
		JOIN LATERAL (SELECT * FROM phoc_h h WHERE h.x = a.x OFFSET 0) h ON true
		LEFT JOIN phoc_e e ON e.id = h.id
		JOIN (phoc_y y
			LEFT JOIN (LATERAL (SELECT * FROM phoc_f f WHERE f.x = e.x OFFSET 0) f
				JOIN phoc_g g ON f.id = g.id) ON y.id = g.id) ON y.x = a.x
		JOIN LATERAL (SELECT * FROM phoc_c c WHERE c.x = g.x OFFSET 0) c
		ON true) s
ON x.id = s.aid;

SELECT count(*), sum(x.id), sum(s.aid), sum(s.cid), sum(s.v), sum(s.w)
FROM phoc_x x
LEFT JOIN LATERAL (SELECT a.id AS aid, c.id AS cid,
		coalesce(a.y, c.y, x.y) AS v, t.w
	FROM phoc_a a
		JOIN LATERAL (SELECT * FROM phoc_h h WHERE h.x = a.x OFFSET 0) h ON true
		LEFT JOIN phoc_e e ON e.id = h.id
		JOIN LATERAL (SELECT f.id AS fid, g.id AS gid, g.x AS gx,
				coalesce(f.y, g.y, x.y) AS w
			FROM (SELECT * FROM phoc_f f WHERE f.x = e.x OFFSET 0) f
				JOIN phoc_g g ON f.id = g.id) t ON t.fid = a.id
		JOIN LATERAL (SELECT * FROM phoc_c c WHERE c.x = t.gx OFFSET 0) c
		ON true) s
ON x.id = s.aid;

RESET lindp.enabled;

DROP TABLE phoc_a, phoc_b, phoc_c, phoc_d, phoc_e, phoc_f, phoc_g, phoc_h,
	phoc_x, phoc_y CASCADE;
