--
-- Limiting the parameterized paths of join relations (lindp.max_param_paths).
--
-- LinDP++ keeps at most lindp.max_param_paths parameterized paths for each
-- join relation it builds, preferring the paths with the fewest required
-- outer relations.  The paths parameterized only by the lateral references
-- of the relation (the unparameterized paths, if there are none) are always
-- kept.  -1 means no limit.
--
-- The left join requires joining b and c first, and the best plan uses the
-- join of b and c parameterized by o as the inner side of a nested loop.
-- With lindp.max_param_paths = 0 the parameterized paths of the join are not
-- kept, so the plan has to join all rows of b and c.
--
-- If the join of g and c is planned as a separate join problem (because of
-- from_collapse_limit = 1), all its paths are parameterized by o, because of
-- the lateral reference.  So they have to be kept even with
-- lindp.max_param_paths = 0, otherwise there would be no plan.
--

LOAD 'lindp';

SET lindp.enabled = on;
SET lindp.min_relations = 2;
SET max_parallel_workers_per_gather = 0;

CREATE TABLE pp_o (id int, x int);
CREATE TABLE pp_b (id int, x int, c_id int);
CREATE TABLE pp_c (id int PRIMARY KEY, y int);
CREATE INDEX ON pp_b (x);

INSERT INTO pp_o SELECT g, g * 1000 FROM generate_series(1, 10) g;
INSERT INTO pp_b SELECT g, g, g FROM generate_series(1, 10000) g;
INSERT INTO pp_c SELECT g, g % 7 FROM generate_series(1, 10000) g;

ANALYZE pp_o, pp_b, pp_c;

-- the default limit
SHOW lindp.max_param_paths;

-- the join of b and c parameterized by o
EXPLAIN (COSTS OFF)
SELECT count(*), sum(c.y)
FROM pp_o o LEFT JOIN (pp_b b JOIN pp_c c ON c.id = b.c_id) ON b.x = o.x;

SELECT count(*), sum(c.y)
FROM pp_o o LEFT JOIN (pp_b b JOIN pp_c c ON c.id = b.c_id) ON b.x = o.x;

SET lindp.max_param_paths = -1;

EXPLAIN (COSTS OFF)
SELECT count(*), sum(c.y)
FROM pp_o o LEFT JOIN (pp_b b JOIN pp_c c ON c.id = b.c_id) ON b.x = o.x;

-- no parameterized paths of the join of b and c
SET lindp.max_param_paths = 0;

EXPLAIN (COSTS OFF)
SELECT count(*), sum(c.y)
FROM pp_o o LEFT JOIN (pp_b b JOIN pp_c c ON c.id = b.c_id) ON b.x = o.x;

SELECT count(*), sum(c.y)
FROM pp_o o LEFT JOIN (pp_b b JOIN pp_c c ON c.id = b.c_id) ON b.x = o.x;

-- the paths of the join of g and c parameterized by o are kept
SET from_collapse_limit = 1;

EXPLAIN (COSTS OFF)
SELECT count(*), sum(c.y)
FROM pp_o o, LATERAL generate_series(o.x, o.x + 2) g(v)
  JOIN pp_c c ON c.id = g.v;

SELECT count(*), sum(c.y)
FROM pp_o o, LATERAL generate_series(o.x, o.x + 2) g(v)
  JOIN pp_c c ON c.id = g.v;

RESET lindp.max_param_paths;
RESET from_collapse_limit;

SELECT count(*), sum(c.y)
FROM pp_o o, LATERAL generate_series(o.x, o.x + 2) g(v)
  JOIN pp_c c ON c.id = g.v;

DROP TABLE pp_o, pp_b, pp_c;
