--
-- The adaptive dynamic programming (lindp.adaptive_dp).
--
-- Instead of considering every split of every range of a linearization, the
-- adaptive DP enumerates only the ranges with a connected query graph, and
-- splits them only into pairs of such ranges linked by an edge.  The joins
-- it attempts are exactly the joins the plain DP attempts with both inputs
-- present, in the same order, so the plan must not depend on the setting.
--
-- The queries cover sparse and dense query graphs, and hyperedges whose
-- later side in a linearization may span multiple relations (a left join
-- with an inner join on its nullable side, a predicate on three relations,
-- and a lateral subquery referencing two relations).
--

LOAD 'lindp';

SET lindp.enabled = on;
SET lindp.min_relations = 2;
SET max_parallel_workers_per_gather = 0;

CREATE TABLE adp_f (id int, d1 int, d2 int, d3 int, d4 int, d5 int, d6 int);
CREATE TABLE adp_1 (id int, x int, y int);
CREATE TABLE adp_2 (id int, x int, y int);
CREATE TABLE adp_3 (id int, x int, y int);
CREATE TABLE adp_4 (id int, x int, y int);
CREATE TABLE adp_5 (id int, x int, y int);
CREATE TABLE adp_6 (id int, x int, y int);

INSERT INTO adp_f
SELECT g, g % 50, g % 40, g % 30, g % 20, g % 10, g % 5
FROM generate_series(1, 500) g;

INSERT INTO adp_1 SELECT g, g % 7, g % 11 FROM generate_series(1, 50) g;
INSERT INTO adp_2 SELECT g, g % 7, g % 11 FROM generate_series(1, 40) g;
INSERT INTO adp_3 SELECT g, g % 7, g % 11 FROM generate_series(1, 30) g;
INSERT INTO adp_4 SELECT g, g % 7, g % 11 FROM generate_series(1, 20) g;
INSERT INTO adp_5 SELECT g, g % 7, g % 11 FROM generate_series(1, 10) g;
INSERT INTO adp_6 SELECT g, g % 7, g % 11 FROM generate_series(1, 5) g;

ANALYZE adp_f, adp_1, adp_2, adp_3, adp_4, adp_5, adp_6;

CREATE TABLE adp_queries (name text, query text);

INSERT INTO adp_queries VALUES
('star', $q$
SELECT count(*)
FROM adp_f f, adp_1 a, adp_2 b, adp_3 c, adp_4 d, adp_5 e, adp_6 g
WHERE f.d1 = a.id AND f.d2 = b.id AND f.d3 = c.id
  AND f.d4 = d.id AND f.d5 = e.id AND f.d6 = g.id
$q$),
('chain', $q$
SELECT count(*)
FROM adp_1 a, adp_2 b, adp_3 c, adp_4 d, adp_5 e, adp_6 g
WHERE a.id = b.x AND b.id = c.x AND c.id = d.x
  AND d.id = e.x AND e.id = g.x
$q$),
('cycle', $q$
SELECT count(*)
FROM adp_1 a, adp_2 b, adp_3 c, adp_4 d, adp_5 e
WHERE a.x = b.x AND b.y = c.y AND c.id = d.id AND d.x = e.y AND e.id = a.id
$q$),
('clique', $q$
SELECT count(*)
FROM adp_1 a, adp_2 b, adp_3 c, adp_4 d, adp_5 e
WHERE a.x = b.x AND a.y = c.y AND a.id = d.id AND a.x = e.y
  AND b.y = c.x AND b.id = d.x AND b.id = e.id
  AND c.id = d.y AND c.x = e.x AND d.id = e.x
$q$),
('left_join', $q$
SELECT count(*)
FROM adp_f f
  JOIN adp_1 a ON f.d1 = a.id
  LEFT JOIN (adp_2 b JOIN adp_3 c ON b.y = c.y) ON a.x = b.x
  JOIN adp_4 d ON f.d4 = d.id
  LEFT JOIN (adp_5 e JOIN adp_6 g ON e.id = g.id) ON d.x = e.x AND f.d5 = g.y
$q$),
('complex', $q$
SELECT count(*)
FROM adp_1 a, adp_2 b, adp_3 c, adp_4 d, adp_5 e
WHERE a.x + b.x = c.x AND c.id = d.id AND d.y + e.y = a.y AND b.id = e.id
$q$),
('lateral', $q$
SELECT count(*)
FROM adp_1 a
  JOIN adp_2 b ON a.id = b.id
  JOIN adp_3 c ON b.x = c.x
  CROSS JOIN LATERAL (SELECT d.id FROM adp_4 d
                      WHERE d.x = a.x AND d.y = c.y OFFSET 0) l
  JOIN adp_5 e ON l.id = e.id
$q$),
('crossproduct', $q$
SELECT count(*)
FROM adp_1 a, adp_2 b, adp_3 c, adp_5 e, adp_6 g
WHERE a.id = b.id AND c.x = e.x
$q$);

-- The plan of a query with the adaptive DP disabled and enabled.
CREATE FUNCTION adp_plan(query text, adaptive bool) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE
  line text;
  plan text := '';
BEGIN
  PERFORM set_config('lindp.adaptive_dp', adaptive::text, true);
  FOR line IN EXECUTE 'EXPLAIN (COSTS OFF) ' || query
  LOOP
    plan := plan || line || E'\n';
  END LOOP;
  RETURN plan;
END;
$$;

-- The result of a query, with LinDP++ or the standard join search.
CREATE FUNCTION adp_result(query text, lindp bool) RETURNS bigint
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
       adp_plan(query, false) = adp_plan(query, true) AS same_plan,
       (SELECT count(*)
        FROM regexp_split_to_table(adp_plan(query, true), E'\n') AS line
        WHERE line ~ '(Join|Nested Loop)$') AS joins,
       adp_result(query, true) = adp_result(query, false) AS same_result
FROM adp_queries ORDER BY name;

-- Trying every relation as a seed, the rows of the DP table and the state
-- of the adaptive DP are transferred between the linearizations, depending
-- on the transfer mode.
SET lindp.seeds = 0;

SET lindp.transfer = off;
CREATE TEMP TABLE adp_off AS
SELECT name, adp_plan(query, false) AS plain, adp_plan(query, true) AS adaptive
FROM adp_queries;

SET lindp.transfer = basic;
CREATE TEMP TABLE adp_basic AS
SELECT name, adp_plan(query, false) AS plain, adp_plan(query, true) AS adaptive
FROM adp_queries;

SET lindp.transfer = sorted;
CREATE TEMP TABLE adp_sorted AS
SELECT name, adp_plan(query, false) AS plain, adp_plan(query, true) AS adaptive
FROM adp_queries;

SELECT o.name,
       o.plain = o.adaptive AND b.plain = b.adaptive AND s.plain = s.adaptive
         AS same_plan,
       o.adaptive = b.adaptive AND o.adaptive = s.adaptive
         AS same_transfer_plan
FROM adp_off o JOIN adp_basic b USING (name) JOIN adp_sorted s USING (name)
ORDER BY o.name;

DROP FUNCTION adp_plan(text, bool);
DROP FUNCTION adp_result(text, bool);
DROP TABLE adp_queries;
DROP TABLE adp_f, adp_1, adp_2, adp_3, adp_4, adp_5, adp_6;
