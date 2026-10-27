--
-- The linearization transfer.
--
-- All the linearizations are optimized by a single dynamic program, and an
-- interval lying entirely inside the tail two consecutive orders share is the
-- same subproblem in both of them, so its entry is taken over instead of being
-- derived again.  On top of that, the pairs of relations make_join_rel() has
-- been called with are memoized for the whole run.
--
-- Neither mechanism changes which subproblems are solved, only how often each
-- one is solved, so lindp.transfer must not change the plan.  The queries
-- below are chains, whose linearizations differ only near their seed relation
-- and therefore share a long tail; the plan has to come out the same under all
-- three settings.
--

LOAD 'lindp';

SET lindp.enabled = on;
SET lindp.min_relations = 2;
SET lindp.seeds = 5;
SET max_parallel_workers_per_gather = 0;
SET enable_material = off;

CREATE TABLE xfer_a (id int, next_id int);
CREATE TABLE xfer_b (id int, next_id int);
CREATE TABLE xfer_c (id int, next_id int);
CREATE TABLE xfer_d (id int, next_id int);
CREATE TABLE xfer_e (id int, next_id int);
CREATE TABLE xfer_f (id int, next_id int);
CREATE TABLE xfer_g (id int, next_id int);

-- A chain of references, so that the join of all of them stays small; the
-- cardinalities differ to give the seed relations different linearizations.
INSERT INTO xfer_a SELECT g, g % 250 + 1 FROM generate_series(1, 300) g;
INSERT INTO xfer_b SELECT g, g % 200 + 1 FROM generate_series(1, 250) g;
INSERT INTO xfer_c SELECT g, g % 150 + 1 FROM generate_series(1, 200) g;
INSERT INTO xfer_d SELECT g, g % 100 + 1 FROM generate_series(1, 150) g;
INSERT INTO xfer_e SELECT g, g % 80 + 1  FROM generate_series(1, 100) g;
INSERT INTO xfer_f SELECT g, g % 40 + 1  FROM generate_series(1, 80)  g;
INSERT INTO xfer_g SELECT g, g           FROM generate_series(1, 40)  g;

ANALYZE xfer_a;
ANALYZE xfer_b;
ANALYZE xfer_c;
ANALYZE xfer_d;
ANALYZE xfer_e;
ANALYZE xfer_f;
ANALYZE xfer_g;

-- The plan itself is not interesting here, only that it does not depend on
-- how much of it is taken over from the previous linearization, so the plans
-- are compared with each other rather than pinned down in this file.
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

-- A chain of inner joins, and one with two outer joins spliced into it: the
-- rigid hyperedges of the latter go into the connectivity table, whose rows
-- the transfer takes over as well.
CREATE VIEW xfer_plans AS
SELECT lindp_plan($q$
SELECT count(*)
FROM xfer_a a, xfer_b b, xfer_c c, xfer_d d, xfer_e e, xfer_f f, xfer_g g
WHERE a.next_id = b.id AND b.next_id = c.id AND c.next_id = d.id
  AND d.next_id = e.id AND e.next_id = f.id AND f.next_id = g.id
$q$) AS chain,
       lindp_plan($q$
SELECT count(*)
FROM xfer_a a
  LEFT JOIN xfer_b b ON a.next_id = b.id
  JOIN xfer_c c ON b.next_id = c.id
  JOIN xfer_d d ON c.next_id = d.id
  LEFT JOIN xfer_e e ON d.next_id = e.id
  JOIN xfer_f f ON e.next_id = f.id
$q$) AS outer_chain;

SET lindp.transfer = off;
CREATE TEMP TABLE xfer_off AS SELECT * FROM xfer_plans;

SET lindp.transfer = basic;
CREATE TEMP TABLE xfer_basic AS SELECT * FROM xfer_plans;

SET lindp.transfer = sorted;
CREATE TEMP TABLE xfer_sorted AS SELECT * FROM xfer_plans;

SELECT (SELECT chain FROM xfer_basic) = (SELECT chain FROM xfer_off)
         AS basic_chain_same,
       (SELECT chain FROM xfer_sorted) = (SELECT chain FROM xfer_off)
         AS sorted_chain_same,
       (SELECT outer_chain FROM xfer_basic) = (SELECT outer_chain FROM xfer_off)
         AS basic_outer_same,
       (SELECT outer_chain FROM xfer_sorted) = (SELECT outer_chain FROM xfer_off)
         AS sorted_outer_same;

-- The plan is a join of all seven relations, whatever is taken over.
SELECT count(*) AS chain_joins
FROM regexp_split_to_table((SELECT chain FROM xfer_sorted), E'\n') AS line
WHERE line ~ 'Join|Nested Loop';

-- And it computes what the standard join search computes.
SET lindp.transfer = sorted;

SELECT count(*) AS lindp_count
FROM xfer_a a, xfer_b b, xfer_c c, xfer_d d, xfer_e e, xfer_f f, xfer_g g
WHERE a.next_id = b.id AND b.next_id = c.id AND c.next_id = d.id
  AND d.next_id = e.id AND e.next_id = f.id AND f.next_id = g.id;

SET lindp.enabled = off;

SELECT count(*) AS standard_count
FROM xfer_a a, xfer_b b, xfer_c c, xfer_d d, xfer_e e, xfer_f f, xfer_g g
WHERE a.next_id = b.id AND b.next_id = c.id AND c.next_id = d.id
  AND d.next_id = e.id AND e.next_id = f.id AND f.next_id = g.id;

RESET lindp.enabled;

-- Trying every relation as a seed gives more linearizations to transfer
-- between, and the plan still must not depend on the setting.
SET lindp.seeds = 0;

SET lindp.transfer = off;
CREATE TEMP TABLE xfer_all_off AS SELECT * FROM xfer_plans;

SET lindp.transfer = sorted;
CREATE TEMP TABLE xfer_all_sorted AS SELECT * FROM xfer_plans;

SELECT (SELECT chain FROM xfer_all_sorted) = (SELECT chain FROM xfer_all_off)
         AS all_seeds_chain_same,
       (SELECT outer_chain FROM xfer_all_sorted)
         = (SELECT outer_chain FROM xfer_all_off)
         AS all_seeds_outer_same;

DROP VIEW xfer_plans;
DROP FUNCTION lindp_plan(text);
DROP TABLE xfer_a, xfer_b, xfer_c, xfer_d, xfer_e, xfer_f, xfer_g;
