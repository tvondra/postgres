-- ===========================================================================
-- Placeholders with lateral references to rels outside the join search.
--
-- When a pulled-up LATERAL subquery evaluates a non-strict expression (such
-- as COALESCE) referencing an outer relation ({a}) and several relations of
-- the subquery ({b} and {c}), PostgreSQL wraps the expression in a PHV with
--   ph_eval_at = {b, c}
--   ph_lateral = {a}
-- The references to {a} become direct only for a join rel including both {b}
-- and {c}.  So if {a} is in the same join search,
-- lindp_collect_special_joins() makes {b, c} a rigid set, joined to {a} as a
-- unit (see lindp_fail_indirect_lateral_phv).
--
-- But if the subquery's FROM list is planned as a separate join search, {a}
-- is outside of it.  That happens if the CROSS JOIN LATERAL is not flattened,
-- with join_collapse_limit = 1 (query 1), or with the default
-- join_collapse_limit (8) if the subquery has 8 relations (query 2).  It also
-- happens if the FROM list of the LATERAL subquery is not merged into the
-- FROM list of an enclosing subquery, because of from_collapse_limit (query
-- 3, referencing {x}).  The join of the subquery's relations is then
-- parameterized by {a} (or {x}) as a whole, and {b} and {c} can be joined in
-- any order.  As they're joined only through other relations ({d}, or {d}
-- ... {i}), a rigid set {b, c} would only force a crossproduct of {b} and
-- {c}.  So lindp_collect_special_joins() creates no rigid set for a
-- placeholder if none of the referenced rels is in the join search, and the
-- plans below have no crossproduct.
--
-- Making ph_eval_at a rigid set in this case too (as an alternative fix of
-- lindp_fail_indirect_lateral_phv did) forces the crossproduct:
--   Nested Loop
--     ->  Seq Scan on phos_b
--     ->  Materialize
--           ->  Seq Scan on phos_c
-- With 10000 rows per table, that plan of query 1 is estimated to be ~3000x
-- more expensive.
-- ===========================================================================

LOAD 'lindp';

DROP TABLE IF EXISTS phos_x, phos_a, phos_b, phos_c, phos_d, phos_e, phos_f,
	phos_g, phos_h, phos_i CASCADE;

CREATE TABLE phos_x (id int, x int, y int);
CREATE TABLE phos_a (id int, x int, y int);
CREATE TABLE phos_b (id int, x int, y int);
CREATE TABLE phos_c (id int, x int, y int);
CREATE TABLE phos_d (id int, x int, y int);
CREATE TABLE phos_e (id int, x int, y int);
CREATE TABLE phos_f (id int, x int, y int);
CREATE TABLE phos_g (id int, x int, y int);
CREATE TABLE phos_h (id int, x int, y int);
CREATE TABLE phos_i (id int, x int, y int);

INSERT INTO phos_x SELECT g, g % 10, g % 7 FROM generate_series(1, 100) g;
INSERT INTO phos_a SELECT g, g % 10, g % 7 FROM generate_series(1, 100) g;
INSERT INTO phos_b SELECT g, g % 10, g % 7 FROM generate_series(1, 100) g;
INSERT INTO phos_c SELECT g, g % 10, g % 7 FROM generate_series(1, 100) g;
INSERT INTO phos_d SELECT g, g % 10, g % 7 FROM generate_series(1, 100) g;
INSERT INTO phos_e SELECT g, g % 10, g % 7 FROM generate_series(1, 100) g;
INSERT INTO phos_f SELECT g, g % 10, g % 7 FROM generate_series(1, 100) g;
INSERT INTO phos_g SELECT g, g % 10, g % 7 FROM generate_series(1, 100) g;
INSERT INTO phos_h SELECT g, g % 10, g % 7 FROM generate_series(1, 100) g;
INSERT INTO phos_i SELECT g, g % 10, g % 7 FROM generate_series(1, 100) g;

ANALYZE phos_x, phos_a, phos_b, phos_c, phos_d, phos_e, phos_f,
	phos_g, phos_h, phos_i;

SET lindp.min_relations = 3;

-- Query 1: join_collapse_limit = 1, so the subquery is a separate join search
SET join_collapse_limit = 1;

EXPLAIN (COSTS OFF)
SELECT phos_x.id, ss.v
FROM phos_x
LEFT JOIN
	(phos_a CROSS JOIN LATERAL
		(SELECT coalesce(phos_b.y, phos_c.y, phos_a.y) AS v
		 FROM phos_b, phos_c, phos_d
		 WHERE phos_b.id = phos_d.id AND phos_c.id = phos_d.x) ss)
ON phos_x.id = phos_a.id;

SELECT count(*), sum(ss.v)
FROM phos_x
LEFT JOIN
	(phos_a CROSS JOIN LATERAL
		(SELECT coalesce(phos_b.y, phos_c.y, phos_a.y) AS v
		 FROM phos_b, phos_c, phos_d
		 WHERE phos_b.id = phos_d.id AND phos_c.id = phos_d.x) ss)
ON phos_x.id = phos_a.id;

RESET join_collapse_limit;

-- Query 2: 8 relations in the subquery, with the default join_collapse_limit
EXPLAIN (COSTS OFF)
SELECT phos_x.id, ss.v
FROM phos_x
LEFT JOIN
	(phos_a CROSS JOIN LATERAL
		(SELECT coalesce(phos_b.y, phos_c.y, phos_a.y) AS v
		 FROM phos_b, phos_c, phos_d, phos_e, phos_f, phos_g, phos_h, phos_i
		 WHERE phos_b.id = phos_d.id AND phos_d.id = phos_e.id
		   AND phos_e.id = phos_f.id AND phos_f.id = phos_g.id
		   AND phos_g.id = phos_h.id AND phos_h.id = phos_i.id
		   AND phos_c.id = phos_i.x) ss)
ON phos_x.id = phos_a.id;

SELECT count(*), sum(ss.v)
FROM phos_x
LEFT JOIN
	(phos_a CROSS JOIN LATERAL
		(SELECT coalesce(phos_b.y, phos_c.y, phos_a.y) AS v
		 FROM phos_b, phos_c, phos_d, phos_e, phos_f, phos_g, phos_h, phos_i
		 WHERE phos_b.id = phos_d.id AND phos_d.id = phos_e.id
		   AND phos_e.id = phos_f.id AND phos_f.id = phos_g.id
		   AND phos_g.id = phos_h.id AND phos_h.id = phos_i.id
		   AND phos_c.id = phos_i.x) ss)
ON phos_x.id = phos_a.id;

-- Query 3: from_collapse_limit = 1, so the LATERAL subquery is a separate
-- join search
SET from_collapse_limit = 1;

EXPLAIN (COSTS OFF)
SELECT phos_x.id, ss.v
FROM phos_x
LEFT JOIN LATERAL
	(SELECT s3.v
	 FROM phos_a, LATERAL
		(SELECT coalesce(phos_b.y, phos_c.y, phos_x.y) AS v
		 FROM phos_b, phos_c, phos_d
		 WHERE phos_b.id = phos_d.id AND phos_c.id = phos_d.x) s3
	 WHERE phos_a.id = 1) ss ON true;

SELECT count(*), sum(ss.v)
FROM phos_x
LEFT JOIN LATERAL
	(SELECT s3.v
	 FROM phos_a, LATERAL
		(SELECT coalesce(phos_b.y, phos_c.y, phos_x.y) AS v
		 FROM phos_b, phos_c, phos_d
		 WHERE phos_b.id = phos_d.id AND phos_c.id = phos_d.x) s3
	 WHERE phos_a.id = 1) ss ON true;

RESET from_collapse_limit;

-- Results with the standard join search, for comparison
SET lindp.enabled = off;

SET join_collapse_limit = 1;

SELECT count(*), sum(ss.v)
FROM phos_x
LEFT JOIN
	(phos_a CROSS JOIN LATERAL
		(SELECT coalesce(phos_b.y, phos_c.y, phos_a.y) AS v
		 FROM phos_b, phos_c, phos_d
		 WHERE phos_b.id = phos_d.id AND phos_c.id = phos_d.x) ss)
ON phos_x.id = phos_a.id;

RESET join_collapse_limit;

SELECT count(*), sum(ss.v)
FROM phos_x
LEFT JOIN
	(phos_a CROSS JOIN LATERAL
		(SELECT coalesce(phos_b.y, phos_c.y, phos_a.y) AS v
		 FROM phos_b, phos_c, phos_d, phos_e, phos_f, phos_g, phos_h, phos_i
		 WHERE phos_b.id = phos_d.id AND phos_d.id = phos_e.id
		   AND phos_e.id = phos_f.id AND phos_f.id = phos_g.id
		   AND phos_g.id = phos_h.id AND phos_h.id = phos_i.id
		   AND phos_c.id = phos_i.x) ss)
ON phos_x.id = phos_a.id;

SET from_collapse_limit = 1;

SELECT count(*), sum(ss.v)
FROM phos_x
LEFT JOIN LATERAL
	(SELECT s3.v
	 FROM phos_a, LATERAL
		(SELECT coalesce(phos_b.y, phos_c.y, phos_x.y) AS v
		 FROM phos_b, phos_c, phos_d
		 WHERE phos_b.id = phos_d.id AND phos_c.id = phos_d.x) s3
	 WHERE phos_a.id = 1) ss ON true;

RESET from_collapse_limit;

RESET lindp.enabled;

DROP TABLE phos_x, phos_a, phos_b, phos_c, phos_d, phos_e, phos_f,
	phos_g, phos_h, phos_i CASCADE;
