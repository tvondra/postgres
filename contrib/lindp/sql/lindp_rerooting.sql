--
-- Re-rooting of the IKKBZ precedence graph (lindp.rerooting).
--
-- If the spanning tree of the query graph has simple edges only, the
-- linearization for a start relation is derived from the linearization for
-- a neighbor, by rotating the edge between them.  The linearizations (and
-- their costs) are exactly the same as when computed from scratch, so the
-- plan must not depend on the setting, no matter how many linearizations
-- are used.  Builds with assertions enabled cross-check each linearization.
--
-- The queries cover stars and trees (including relations with the same
-- rank, ordered by the edges leading to them), chains, a snowflake, a cycle
-- (the spanning tree drops an edge), left joins, semijoins and antijoins of
-- single relations, and crossproducts.  The left join of a join and the
-- predicate on three relations add hyperedges, so the linearizations of
-- those queries are computed from scratch.
--

LOAD 'lindp';

SET lindp.enabled = on;
SET lindp.min_relations = 2;
SET join_collapse_limit = 100;
SET from_collapse_limit = 100;
SET max_parallel_workers_per_gather = 0;

CREATE TABLE rr_f (id int, d1 int, d2 int, d3 int, d4 int, d5 int, d6 int);
CREATE TABLE rr_1 (id int, x int, y int);
CREATE TABLE rr_2 (id int, x int, y int);
CREATE TABLE rr_3 (id int, x int, y int);
CREATE TABLE rr_4 (id int, x int, y int);
CREATE TABLE rr_5 (id int, x int, y int);
CREATE TABLE rr_6 (id int, x int, y int);

-- a fact table with identical columns, joined to the same dimension
CREATE TABLE rr_e (id int, e1 int, e2 int, e3 int, e4 int, e5 int);
CREATE TABLE rr_d (id int, x int);

-- a table joined to itself, every join with the same selectivity
CREATE TABLE rr_t (id int, x int, y int);

INSERT INTO rr_f
SELECT g, g % 50, g % 40, g % 30, g % 20, g % 10, g % 5
FROM generate_series(1, 500) g;

INSERT INTO rr_1 SELECT g, g % 7, g % 11 FROM generate_series(1, 50) g;
INSERT INTO rr_2 SELECT g, g % 7, g % 11 FROM generate_series(1, 40) g;
INSERT INTO rr_3 SELECT g, g % 7, g % 11 FROM generate_series(1, 30) g;
INSERT INTO rr_4 SELECT g, g % 7, g % 11 FROM generate_series(1, 20) g;
INSERT INTO rr_5 SELECT g, g % 7, g % 11 FROM generate_series(1, 10) g;
INSERT INTO rr_6 SELECT g, g % 7, g % 11 FROM generate_series(1, 5) g;

INSERT INTO rr_e SELECT g, g % 10, g % 10, g % 10, g % 10, g % 10
FROM generate_series(1, 200) g;

INSERT INTO rr_d SELECT g, g % 5 FROM generate_series(1, 20) g;

INSERT INTO rr_t SELECT g, g % 5, g % 5 FROM generate_series(1, 20) g;

ANALYZE rr_f, rr_1, rr_2, rr_3, rr_4, rr_5, rr_6, rr_e, rr_d, rr_t;

CREATE TABLE rr_queries (name text, query text);

INSERT INTO rr_queries VALUES
('star', $q$
SELECT count(*)
FROM rr_f f, rr_1 a, rr_2 b, rr_3 c, rr_4 d, rr_5 e, rr_6 g
WHERE f.d1 = a.id AND f.d2 = b.id AND f.d3 = c.id
  AND f.d4 = d.id AND f.d5 = e.id AND f.d6 = g.id
$q$),
('star_ties', $q$
SELECT count(*)
FROM rr_e e, rr_d a, rr_d b, rr_d c, rr_d d, rr_d g
WHERE e.e1 = a.x AND e.e2 = b.x AND e.e3 = c.x AND e.e4 = d.x AND e.e5 = g.x
$q$),
('tree_ties', $q$
SELECT count(*)
FROM rr_t t0, rr_t t1, rr_t t2, rr_t t3, rr_t t4, rr_t t5, rr_t t6, rr_t t7
WHERE t0.x = t7.id AND t7.x = t1.id AND t1.x = t2.id AND t7.y = t3.id
  AND t3.x = t4.id AND t3.y = t5.id AND t5.x = t6.id
$q$),
('chain', $q$
SELECT count(*)
FROM rr_1 a, rr_2 b, rr_3 c, rr_4 d, rr_5 e, rr_6 g
WHERE a.id = b.x AND b.id = c.x AND c.id = d.x
  AND d.id = e.x AND e.id = g.x
$q$),
('snowflake', $q$
SELECT count(*)
FROM rr_f f, rr_1 a, rr_2 b, rr_3 c, rr_4 d, rr_5 e, rr_6 g,
     rr_4 h, rr_5 i, rr_6 j
WHERE f.d1 = a.id AND f.d2 = b.id AND f.d3 = c.id
  AND a.x = d.id AND a.y = e.id AND b.x = g.id
  AND c.x = h.id AND c.y = i.y AND d.y = j.x
$q$),
('cycle', $q$
SELECT count(*)
FROM rr_1 a, rr_2 b, rr_3 c, rr_4 d, rr_5 e
WHERE a.x = b.x AND b.y = c.y AND c.id = d.id AND d.x = e.y AND e.id = a.id
$q$),
('left_join', $q$
SELECT count(*)
FROM rr_f f
  JOIN rr_1 a ON f.d1 = a.id
  LEFT JOIN rr_2 b ON f.d2 = b.id
  LEFT JOIN rr_3 c ON a.x = c.id
  JOIN rr_4 d ON f.d4 = d.id
  LEFT JOIN rr_5 e ON d.y = e.id
$q$),
('semi_anti_join', $q$
SELECT count(*)
FROM rr_f f
  JOIN rr_1 a ON f.d1 = a.id
  JOIN rr_4 d ON f.d4 = d.id
WHERE EXISTS (SELECT 1 FROM rr_2 b WHERE b.id = f.d2)
  AND NOT EXISTS (SELECT 1 FROM rr_3 c WHERE c.id = a.y)
  AND EXISTS (SELECT 1 FROM rr_5 e WHERE e.x = d.x)
$q$),
('crossproduct', $q$
SELECT count(*)
FROM rr_1 a, rr_2 b, rr_3 c, rr_5 e, rr_6 g
WHERE a.id = b.id AND c.x = e.x
$q$),
('left_join_group', $q$
SELECT count(*)
FROM rr_f f
  JOIN rr_1 a ON f.d1 = a.id
  LEFT JOIN (rr_2 b JOIN rr_3 c ON b.y = c.y) ON a.x = b.x
  JOIN rr_4 d ON f.d4 = d.id
  JOIN rr_5 e ON d.x = e.x
$q$),
('complex', $q$
SELECT count(*)
FROM rr_1 a, rr_2 b, rr_3 c, rr_4 d, rr_5 e
WHERE a.x + b.x < c.x AND c.id = d.id AND d.y = e.y
$q$);

-- The plan of a query with re-rooting disabled or enabled, using the given
-- number of linearizations.
CREATE FUNCTION rr_plan(query text, rerooting bool, seeds int) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE
  line text;
  plan text := '';
BEGIN
  PERFORM set_config('lindp.rerooting', rerooting::text, true);
  PERFORM set_config('lindp.seeds', seeds::text, true);
  FOR line IN EXECUTE 'EXPLAIN (COSTS OFF) ' || query
  LOOP
    plan := plan || line || E'\n';
  END LOOP;
  RETURN plan;
END;
$$;

-- The result of a query, with LinDP++ or the standard join search.
CREATE FUNCTION rr_result(query text, lindp bool) RETURNS bigint
LANGUAGE plpgsql AS $$
DECLARE
  result bigint;
BEGIN
  PERFORM set_config('lindp.enabled', lindp::text, true);
  EXECUTE query INTO result;
  RETURN result;
END;
$$;

-- The plans are the same, join all the relations, and compute the same
-- results as the standard join search.
SELECT name,
       rr_plan(query, false, 1) = rr_plan(query, true, 1) AND
       rr_plan(query, false, 3) = rr_plan(query, true, 3) AND
       rr_plan(query, false, 0) = rr_plan(query, true, 0) AS same_plan,
       (SELECT count(*)
        FROM regexp_split_to_table(rr_plan(query, true, 0), E'\n') AS line
        WHERE line ~ '(Join|Nested Loop)$') AS joins,
       rr_result(query, true) = rr_result(query, false) AS same_result
FROM rr_queries ORDER BY name;

-- The linearizations of a tree with relations of the same rank, derived by
-- re-rooting or computed from scratch.
SET lindp.seeds = 0;
SET client_min_messages = debug1;

SET lindp.rerooting = on;
EXPLAIN (COSTS OFF)
SELECT count(*)
FROM rr_t t0, rr_t t1, rr_t t2, rr_t t3, rr_t t4, rr_t t5, rr_t t6, rr_t t7
WHERE t0.x = t7.id AND t7.x = t1.id AND t1.x = t2.id AND t7.y = t3.id
  AND t3.x = t4.id AND t3.y = t5.id AND t5.x = t6.id;

SET lindp.rerooting = off;
EXPLAIN (COSTS OFF)
SELECT count(*)
FROM rr_t t0, rr_t t1, rr_t t2, rr_t t3, rr_t t4, rr_t t5, rr_t t6, rr_t t7
WHERE t0.x = t7.id AND t7.x = t1.id AND t1.x = t2.id AND t7.y = t3.id
  AND t3.x = t4.id AND t3.y = t5.id AND t5.x = t6.id;

-- a hyperedge, the linearizations are computed from scratch
SET lindp.rerooting = on;
EXPLAIN (COSTS OFF)
SELECT count(*)
FROM rr_1 a, rr_2 b, rr_3 c, rr_4 d, rr_5 e
WHERE a.x + b.x < c.x AND c.id = d.id AND d.y = e.y;

RESET client_min_messages;
RESET lindp.seeds;
RESET lindp.rerooting;

DROP FUNCTION rr_plan(text, bool, int);
DROP FUNCTION rr_result(text, bool);
DROP TABLE rr_queries;
DROP TABLE rr_f, rr_1, rr_2, rr_3, rr_4, rr_5, rr_6, rr_e, rr_d, rr_t;
