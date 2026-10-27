--
-- A lateral reference extending the min_righthand of a left join.
--
-- The upper left join has min_righthand (a c), because of the placeholder
-- for coalesce(c.v, b.v) evaluated at c.  The rigid set is extended to
-- (a c d), as c has to be joined to d first.  But c references b laterally,
-- and b can only be joined to a, so (a c d) can't be joined as a unit
-- (join_is_legal rejects joining a to (c d) parameterized by b).  The rigid
-- set has to include b too, otherwise the lateral reference can't be
-- satisfied, and some linearizations have no valid join tree.
--

LOAD 'lindp';

SET lindp.enabled = on;
SET lindp.min_relations = 2;
SET geqo = off;
SET max_parallel_workers_per_gather = 0;

CREATE TABLE lr_x (id int, v int);
CREATE TABLE lr_a (id int, v int);
CREATE TABLE lr_b (id int, v int);
CREATE TABLE lr_c (id int, v int);
CREATE TABLE lr_d (id int, v int);

INSERT INTO lr_x SELECT i, i % 10 FROM generate_series(1, 100) i;
INSERT INTO lr_a SELECT i, i % 10 FROM generate_series(1, 50) i;
INSERT INTO lr_b SELECT i, i % 7 FROM generate_series(1, 40, 2) i;
INSERT INTO lr_c SELECT i, CASE WHEN i % 3 = 0 THEN NULL ELSE i % 7 END
  FROM generate_series(1, 60) i;
INSERT INTO lr_d SELECT i, i FROM generate_series(1, 30) i;

ANALYZE lr_x, lr_a, lr_b, lr_c, lr_d;

-- build plans for all linearizations
SET lindp.seeds = 0;

EXPLAIN (COSTS OFF)
SELECT x.id, a.id, c2.w
FROM lr_x x
  LEFT JOIN (lr_a a
             LEFT JOIN lr_b b ON a.id = b.id
             LEFT JOIN (LATERAL (SELECT c.id, coalesce(c.v, b.v) AS w
                                 FROM lr_c c) c2
                        JOIN lr_d d ON c2.id = d.id)
               ON a.id = c2.id)
    ON x.id = a.id;

SELECT count(*), count(a.id), count(c2.w), sum(c2.w)
FROM lr_x x
  LEFT JOIN (lr_a a
             LEFT JOIN lr_b b ON a.id = b.id
             LEFT JOIN (LATERAL (SELECT c.id, coalesce(c.v, b.v) AS w
                                 FROM lr_c c) c2
                        JOIN lr_d d ON c2.id = d.id)
               ON a.id = c2.id)
    ON x.id = a.id;

-- the results have to match the standard join search
SET lindp.enabled = off;

SELECT count(*), count(a.id), count(c2.w), sum(c2.w)
FROM lr_x x
  LEFT JOIN (lr_a a
             LEFT JOIN lr_b b ON a.id = b.id
             LEFT JOIN (LATERAL (SELECT c.id, coalesce(c.v, b.v) AS w
                                 FROM lr_c c) c2
                        JOIN lr_d d ON c2.id = d.id)
               ON a.id = c2.id)
    ON x.id = a.id;

RESET lindp.enabled;
RESET lindp.seeds;

DROP TABLE lr_x, lr_a, lr_b, lr_c, lr_d;
