--
-- The connectivity of a split.
--
-- A split of an interval is only usable if the two halves are connected by an
-- edge of the query hypergraph.  The dynamic program does not ask
-- lindp_can_join() for that: both halves are ranges of positions, so a side of
-- an edge lies inside one of them exactly when its smallest and its largest
-- position do, and the whole test comes down to comparing the end of the
-- interval against a number tabulated per (start, split) pair.
--
-- The queries below make that table answer for every kind of edge there is: a
-- plain one, the rigid hyperedge of an outer join, the hyperedge of a lateral
-- reference with more than one relation in its tail, the hyperedge a join
-- predicate over three relations turns into, and the artificial edges that
-- connect the components of a query containing a crossproduct.
--
-- The table is derived per linearization, and the rows that describe the tail
-- two consecutive orders share are taken over rather than derived again, so
-- the plan must not depend on lindp.transfer, nor on how many seed relations
-- are tried.
--

LOAD 'lindp';

SET lindp.enabled = on;
SET lindp.min_relations = 2;
SET max_parallel_workers_per_gather = 0;
SET enable_material = off;

CREATE TABLE conn_a (id int, x int, y int);
CREATE TABLE conn_b (id int, x int, y int);
CREATE TABLE conn_c (id int, x int, y int);
CREATE TABLE conn_d (id int, x int, y int);
CREATE TABLE conn_e (id int, x int, y int);
CREATE TABLE conn_f (id int, x int, y int);

INSERT INTO conn_a SELECT g, g % 30, g % 7 FROM generate_series(1, 120) g;
INSERT INTO conn_b SELECT g, g % 25, g % 5 FROM generate_series(1, 100) g;
INSERT INTO conn_c SELECT g, g % 20, g % 4 FROM generate_series(1, 80) g;
INSERT INTO conn_d SELECT g, g % 15, g % 3 FROM generate_series(1, 60) g;
INSERT INTO conn_e SELECT g, g % 10, g % 2 FROM generate_series(1, 40) g;
INSERT INTO conn_f SELECT g, g % 5, g % 2 FROM generate_series(1, 20) g;

ANALYZE conn_a;
ANALYZE conn_b;
ANALYZE conn_c;
ANALYZE conn_d;
ANALYZE conn_e;
ANALYZE conn_f;

CREATE FUNCTION lindp_plan(query text) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE
  line text;
  plan text := '';
BEGIN
  FOR line IN EXECUTE 'EXPLAIN (COSTS OFF) ' || query
  LOOP
    plan := plan || line || E'\n';
  END LOOP;
  RETURN plan;
END;
$$;

-- The hyperedge-heavy query: conn_b and conn_c together are the head of the
-- rigid edge of the outer join, conn_e is reached through a lateral reference
-- to two relations at once, and the predicate on conn_f mentions three
-- relations, which the planner turns into an equivalence class rather than a
-- restriction on any one of them.  All three are edges with a side of more
-- than one relation, which is where the table has to project them onto the
-- positions of the linearization.
CREATE VIEW conn_plans AS
SELECT lindp_plan($q$
SELECT count(*)
FROM conn_a a
  LEFT JOIN (conn_b b JOIN conn_c c ON b.y = c.x) ON a.x = b.id
  JOIN conn_d d ON d.x = a.y
  JOIN LATERAL (SELECT * FROM conn_e e WHERE e.id = a.y + d.y) e ON true
  JOIN conn_f f ON f.x = a.y + d.x
$q$) AS hyper,
       -- and one whose graph falls apart: the two chains are only joined by
       -- an artificial edge, so most intervals of a linearization that mixes
       -- them have no plan at all.
       lindp_plan($q$
SELECT count(*)
FROM conn_a a, conn_b b, conn_c c, conn_d d, conn_e e, conn_f f
WHERE a.x = b.id AND b.x = c.id
  AND d.x = e.id AND e.x = f.id
$q$) AS crossproduct;

SET lindp.seeds = 5;

SET lindp.transfer = off;
CREATE TEMP TABLE conn_off AS SELECT * FROM conn_plans;

SET lindp.transfer = basic;
CREATE TEMP TABLE conn_basic AS SELECT * FROM conn_plans;

SET lindp.transfer = sorted;
CREATE TEMP TABLE conn_sorted AS SELECT * FROM conn_plans;

-- Trying every relation as a seed gives more linearizations, and therefore
-- more rows of the table that are taken over instead of derived.
SET lindp.seeds = 0;

SET lindp.transfer = off;
CREATE TEMP TABLE conn_all_off AS SELECT * FROM conn_plans;

SET lindp.transfer = sorted;
CREATE TEMP TABLE conn_all_sorted AS SELECT * FROM conn_plans;

SELECT (SELECT hyper FROM conn_basic) = (SELECT hyper FROM conn_off)
         AS basic_hyper_same,
       (SELECT hyper FROM conn_sorted) = (SELECT hyper FROM conn_off)
         AS sorted_hyper_same,
       (SELECT hyper FROM conn_all_sorted) = (SELECT hyper FROM conn_all_off)
         AS all_seeds_hyper_same;

SELECT (SELECT crossproduct FROM conn_basic)
         = (SELECT crossproduct FROM conn_off) AS basic_cross_same,
       (SELECT crossproduct FROM conn_sorted)
         = (SELECT crossproduct FROM conn_off) AS sorted_cross_same,
       (SELECT crossproduct FROM conn_all_sorted)
         = (SELECT crossproduct FROM conn_all_off) AS all_seeds_cross_same;

-- Both plans join everything, so a missed connection would show up as a
-- missing join rather than as a different one.
SELECT count(*) AS hyper_joins
FROM regexp_split_to_table((SELECT hyper FROM conn_sorted), E'\n') AS line
WHERE line ~ 'Join|Nested Loop';

SELECT count(*) AS cross_joins
FROM regexp_split_to_table((SELECT crossproduct FROM conn_sorted), E'\n') AS line
WHERE line ~ 'Join|Nested Loop';

-- And they compute what the standard join search computes.
SET lindp.seeds = 5;
SET lindp.transfer = sorted;

SELECT count(*) AS lindp_hyper
FROM conn_a a
  LEFT JOIN (conn_b b JOIN conn_c c ON b.y = c.x) ON a.x = b.id
  JOIN conn_d d ON d.x = a.y
  JOIN LATERAL (SELECT * FROM conn_e e WHERE e.id = a.y + d.y) e ON true
  JOIN conn_f f ON f.x = a.y + d.x;

SELECT count(*) AS lindp_cross
FROM conn_a a, conn_b b, conn_c c, conn_d d, conn_e e, conn_f f
WHERE a.x = b.id AND b.x = c.id
  AND d.x = e.id AND e.x = f.id;

SET lindp.enabled = off;

SELECT count(*) AS standard_hyper
FROM conn_a a
  LEFT JOIN (conn_b b JOIN conn_c c ON b.y = c.x) ON a.x = b.id
  JOIN conn_d d ON d.x = a.y
  JOIN LATERAL (SELECT * FROM conn_e e WHERE e.id = a.y + d.y) e ON true
  JOIN conn_f f ON f.x = a.y + d.x;

SELECT count(*) AS standard_cross
FROM conn_a a, conn_b b, conn_c c, conn_d d, conn_e e, conn_f f
WHERE a.x = b.id AND b.x = c.id
  AND d.x = e.id AND e.x = f.id;

RESET lindp.enabled;

DROP VIEW conn_plans;
DROP FUNCTION lindp_plan(text);
DROP TABLE conn_a, conn_b, conn_c, conn_d, conn_e, conn_f;
