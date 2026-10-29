--
-- Iterative DP with LinDP++ as the inner algorithm (lindp.idp).
--
-- Joins of more than lindp.max_relations relations are planned by GOO-DP:
-- a join tree is built greedily (GOO), and then its subtrees of up to
-- lindp.max_relations relations are replaced by plans built by LinDP++,
-- until the budget (lindp.idp_budget) is exhausted.  The tests force the
-- iterative DP on small joins, by setting lindp.max_relations very low.
-- The plans have to join all the relations, and compute the same results
-- as the standard join search, with any budget (zero means the join tree
-- built by GOO is used as is).  With lindp.idp disabled, the large joins
-- use the standard join search (or GEQO).
--
-- The queries cover chains, stars, cycles, a snowflake, left joins of
-- single relations and of joins, full joins, semijoins and antijoins,
-- lateral references, crossproducts and predicates on three relations.
--

LOAD 'lindp';

SET lindp.enabled = on;
SET lindp.min_relations = 2;
SET join_collapse_limit = 100;
SET from_collapse_limit = 100;
SET max_parallel_workers_per_gather = 0;

CREATE TABLE idp_f (id int, d1 int, d2 int, d3 int, d4 int, d5 int, d6 int,
                    d7 int, d8 int);
CREATE TABLE idp_1 (id int, x int, y int);
CREATE TABLE idp_2 (id int, x int, y int);
CREATE TABLE idp_3 (id int, x int, y int);
CREATE TABLE idp_4 (id int, x int, y int);
CREATE TABLE idp_5 (id int, x int, y int);
CREATE TABLE idp_6 (id int, x int, y int);
CREATE TABLE idp_7 (id int, x int, y int);
CREATE TABLE idp_8 (id int, x int, y int);

INSERT INTO idp_f
SELECT g, g % 50, g % 40, g % 30, g % 20, g % 10, g % 5, g % 25, g % 15
FROM generate_series(1, 1000) g;

INSERT INTO idp_1 SELECT g, g % 7, g % 11 FROM generate_series(1, 50) g;
INSERT INTO idp_2 SELECT g, g % 7, g % 11 FROM generate_series(1, 40) g;
INSERT INTO idp_3 SELECT g, g % 7, g % 11 FROM generate_series(1, 30) g;
INSERT INTO idp_4 SELECT g, g % 7, g % 11 FROM generate_series(1, 20) g;
INSERT INTO idp_5 SELECT g, g % 7, g % 11 FROM generate_series(1, 10) g;
INSERT INTO idp_6 SELECT g, g % 7, g % 11 FROM generate_series(1, 5) g;
INSERT INTO idp_7 SELECT g, g % 7, g % 11 FROM generate_series(1, 25) g;
INSERT INTO idp_8 SELECT g, g % 7, g % 11 FROM generate_series(1, 15) g;

ANALYZE idp_f, idp_1, idp_2, idp_3, idp_4, idp_5, idp_6, idp_7, idp_8;

CREATE TABLE idp_queries (name text, query text);

INSERT INTO idp_queries VALUES
('chain', $q$
SELECT count(*)
FROM idp_1 a, idp_2 b, idp_3 c, idp_4 d, idp_5 e, idp_6 g, idp_7 h,
     idp_8 i, idp_1 j, idp_2 k
WHERE a.id = b.x AND b.id = c.x AND c.id = d.x AND d.id = e.x
  AND e.id = g.x AND g.id = h.x AND h.id = i.x AND i.id = j.x
  AND j.id = k.x
$q$),
('star', $q$
SELECT count(*)
FROM idp_f f, idp_1 a, idp_2 b, idp_3 c, idp_4 d, idp_5 e, idp_6 g,
     idp_7 h, idp_8 i
WHERE f.d1 = a.id AND f.d2 = b.id AND f.d3 = c.id AND f.d4 = d.id
  AND f.d5 = e.id AND f.d6 = g.id AND f.d7 = h.id AND f.d8 = i.id
$q$),
('cycle', $q$
SELECT count(*)
FROM idp_1 a, idp_2 b, idp_3 c, idp_4 d, idp_5 e, idp_6 g, idp_7 h,
     idp_8 i
WHERE a.x = b.x AND b.y = c.y AND c.id = d.id AND d.x = e.y
  AND e.id = g.id AND g.x = h.x AND h.y = i.y AND i.id = a.id
$q$),
('snowflake', $q$
SELECT count(*)
FROM idp_f f, idp_1 a, idp_2 b, idp_3 c, idp_4 d, idp_5 e, idp_6 g,
     idp_7 h, idp_8 i, idp_4 j, idp_5 k, idp_6 l
WHERE f.d1 = a.id AND f.d2 = b.id AND f.d3 = c.id
  AND a.x = d.id AND a.y = e.id AND b.x = g.id
  AND c.x = h.id AND c.y = i.y AND d.y = j.x
  AND h.y = k.id AND i.x = l.x
$q$),
('left_join', $q$
SELECT count(*)
FROM idp_f f
  JOIN idp_1 a ON f.d1 = a.id
  LEFT JOIN idp_2 b ON f.d2 = b.id
  LEFT JOIN idp_3 c ON a.x = c.id
  JOIN idp_4 d ON f.d4 = d.id
  LEFT JOIN (idp_5 e JOIN idp_6 g ON e.y = g.y) ON d.x = e.x
  JOIN idp_7 h ON f.d7 = h.id
  LEFT JOIN idp_8 i ON h.x = i.x AND c.y = i.y
$q$),
('full_join', $q$
SELECT count(*)
FROM idp_1 a
  JOIN idp_2 b ON a.x = b.x
  FULL JOIN (idp_3 c JOIN idp_4 d ON c.y = d.y) ON b.id = c.id
  JOIN idp_5 e ON e.x = a.y
  JOIN idp_6 g ON g.y = e.y
  FULL JOIN idp_7 h ON h.id = g.id
  JOIN idp_8 i ON i.x = a.x
$q$),
('semi_anti_join', $q$
SELECT count(*)
FROM idp_f f
  JOIN idp_1 a ON f.d1 = a.id
  JOIN idp_4 d ON f.d4 = d.id
  JOIN idp_7 h ON f.d7 = h.id
WHERE EXISTS (SELECT 1 FROM idp_2 b WHERE b.id = f.d2)
  AND NOT EXISTS (SELECT 1 FROM idp_3 c WHERE c.id = a.y)
  AND EXISTS (SELECT 1 FROM idp_5 e WHERE e.x = d.x)
  AND NOT EXISTS (SELECT 1 FROM idp_6 g, idp_8 i
                  WHERE g.x = i.x AND i.y = h.y)
$q$),
('lateral', $q$
SELECT count(*)
FROM idp_1 a
  JOIN idp_2 b ON a.x = b.x
  JOIN idp_3 c ON b.y = c.y
  CROSS JOIN LATERAL (SELECT d.id FROM idp_4 d WHERE d.x = a.y LIMIT 3) l
  JOIN idp_5 e ON e.id = l.id
  LEFT JOIN LATERAL generate_series(1, c.x) s(v) ON s.v = e.x
  JOIN idp_6 g ON g.x = c.x
  JOIN idp_7 h ON h.y = b.y
$q$),
('crossproduct', $q$
SELECT count(*)
FROM idp_1 a, idp_2 b, idp_3 c, idp_4 d, idp_5 e, idp_6 g, idp_7 h,
     idp_8 i
WHERE a.id = b.id AND b.x = c.x AND d.y = e.y AND e.id = g.id AND h.x = 3
$q$),
('complex', $q$
SELECT count(*)
FROM idp_1 a, idp_2 b, idp_3 c, idp_4 d, idp_5 e, idp_6 g, idp_7 h,
     idp_8 i
WHERE a.x + b.x < c.x AND c.id = d.id AND d.y = e.y AND e.x = g.x
  AND g.id + h.id = i.id AND a.id = h.y
$q$);

-- Configure the join search.  The settings last until the end of the
-- transaction, so each function sets all of them.
CREATE FUNCTION idp_config(enabled bool, idp bool, max_relations int,
                           budget int) RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
  PERFORM set_config('lindp.enabled', enabled::text, true);
  PERFORM set_config('lindp.idp', idp::text, true);
  PERFORM set_config('lindp.max_relations', max_relations::text, true);
  PERFORM set_config('lindp.idp_budget', budget::text, true);
END;
$$;

-- The plan of a query.
CREATE FUNCTION idp_plan(query text, enabled bool, idp bool,
                         max_relations int, budget int) RETURNS text
LANGUAGE plpgsql AS $$
DECLARE
  line text;
  plan text := '';
BEGIN
  PERFORM idp_config(enabled, idp, max_relations, budget);
  FOR line IN EXECUTE 'EXPLAIN (COSTS OFF) ' || query
  LOOP
    plan := plan || line || E'\n';
  END LOOP;
  RETURN plan;
END;
$$;

-- The number of joins in a plan.
CREATE FUNCTION idp_joins(plan text) RETURNS bigint
LANGUAGE sql AS $$
  SELECT count(*) FROM regexp_split_to_table(plan, E'\n') AS line
  WHERE line ~ '(Join|Nested Loop)$'
$$;

-- The result of a query.
CREATE FUNCTION idp_result(query text, enabled bool, max_relations int,
                           budget int) RETURNS bigint
LANGUAGE plpgsql AS $$
DECLARE
  result bigint;
BEGIN
  PERFORM idp_config(enabled, true, max_relations, budget);
  EXECUTE query INTO result;
  RETURN result;
END;
$$;

-- The plans join all the relations (with the join tree built by GOO, and
-- with its subtrees improved by LinDP++), and compute the same results as
-- the standard join search, for various subtree sizes and budgets.  With
-- lindp.idp disabled, the plan is the same as with LinDP++ disabled.
SELECT name,
       idp_joins(idp_plan(query, true, true, 3, 0)) AS goo_joins,
       idp_joins(idp_plan(query, true, true, 3, 10000)) AS idp_joins,
       idp_joins(idp_plan(query, false, true, 100, 10000)) AS std_joins,
       idp_plan(query, true, false, 3, 10000) =
       idp_plan(query, false, true, 100, 10000) AS idp_off,
       (SELECT count(DISTINCT r) = 1
        FROM (VALUES (idp_result(query, false, 100, 10000)),
                     (idp_result(query, true, 3, 0)),
                     (idp_result(query, true, 3, 10000)),
                     (idp_result(query, true, 2, 2147483647)),
                     (idp_result(query, true, 4, 1)),
                     (idp_result(query, true, 5, 50))) AS v(r))
       AS same_result
FROM idp_queries ORDER BY name;

-- The join tree built by GOO, and the plan with its subtrees of up to four
-- relations improved by LinDP++.  GOO joins pairs of dimensions using
-- crossproducts first.
SET lindp.max_relations = 4;

SET lindp.idp_budget = 0;
EXPLAIN (COSTS OFF)
SELECT count(*)
FROM idp_f f, idp_1 a, idp_2 b, idp_3 c, idp_4 d, idp_5 e, idp_6 g,
     idp_7 h, idp_8 i
WHERE f.d1 = a.id AND f.d2 = b.id AND f.d3 = c.id AND f.d4 = d.id
  AND f.d5 = e.id AND f.d6 = g.id AND f.d7 = h.id AND f.d8 = i.id;

RESET lindp.idp_budget;
EXPLAIN (COSTS OFF)
SELECT count(*)
FROM idp_f f, idp_1 a, idp_2 b, idp_3 c, idp_4 d, idp_5 e, idp_6 g,
     idp_7 h, idp_8 i
WHERE f.d1 = a.id AND f.d2 = b.id AND f.d3 = c.id AND f.d4 = d.id
  AND f.d5 = e.id AND f.d6 = g.id AND f.d7 = h.id AND f.d8 = i.id;

-- The same with left joins, and subtrees of up to three relations.
SET lindp.max_relations = 3;

SET lindp.idp_budget = 0;
EXPLAIN (COSTS OFF)
SELECT count(*)
FROM idp_f f
  JOIN idp_1 a ON f.d1 = a.id
  LEFT JOIN idp_2 b ON f.d2 = b.id
  LEFT JOIN idp_3 c ON a.x = c.id
  JOIN idp_4 d ON f.d4 = d.id
  LEFT JOIN (idp_5 e JOIN idp_6 g ON e.y = g.y) ON d.x = e.x
  JOIN idp_7 h ON f.d7 = h.id
  LEFT JOIN idp_8 i ON h.x = i.x AND c.y = i.y;

RESET lindp.idp_budget;
EXPLAIN (COSTS OFF)
SELECT count(*)
FROM idp_f f
  JOIN idp_1 a ON f.d1 = a.id
  LEFT JOIN idp_2 b ON f.d2 = b.id
  LEFT JOIN idp_3 c ON a.x = c.id
  JOIN idp_4 d ON f.d4 = d.id
  LEFT JOIN (idp_5 e JOIN idp_6 g ON e.y = g.y) ON d.x = e.x
  JOIN idp_7 h ON f.d7 = h.id
  LEFT JOIN idp_8 i ON h.x = i.x AND c.y = i.y;

RESET lindp.max_relations;

DROP FUNCTION idp_result(text, bool, int, int);
DROP FUNCTION idp_joins(text);
DROP FUNCTION idp_plan(text, bool, bool, int, int);
DROP FUNCTION idp_config(bool, bool, int, int);
DROP TABLE idp_queries;
DROP TABLE idp_f, idp_1, idp_2, idp_3, idp_4, idp_5, idp_6, idp_7, idp_8;
