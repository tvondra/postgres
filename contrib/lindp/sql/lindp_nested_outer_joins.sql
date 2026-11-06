-- ===========================================================================
-- Deeply nested outer joins.
--
-- The inputs of an outer join (min_lefthand, min_righthand and
-- commute_below_l) may include the relids of the outer joins below it.  For
-- example, the min_lefthand of a full join is its whole left input, including
-- the outer joins in it.  lindp_relids_to_nodes() maps the relid of an outer
-- join that is not part of any node to the nodes covering its inputs, and so
-- it maps the relids of the lower outer joins recursively.  Without
-- memoizing the nodes of each outer join (see lindp_outer_join_nodes), that
-- took up to 2^k recursive calls for relids above k nested outer joins, for
-- each special join and join clause.  With 22 relations, planning each of
-- the queries below took over a second in a build with assertions, and
-- hundreds of MB of memory.
--
-- Query 1 is a chain of full joins.  Full joins are never flattened, so each
-- of them is planned by a separate join search of two relations (with
-- lindp.min_relations = 2).  The graph of each join search still maps the
-- inputs of all the special joins and join clauses, including those above
-- it.
--
-- Query 2 is a chain of left joins with non-strict join clauses, so the
-- joins can't be reordered, and the min_lefthand of each join includes all
-- the joins below it.  All the joins are planned by a single join search.
-- ===========================================================================

LOAD 'lindp';

SET lindp.enabled = on;
SET lindp.min_relations = 2;
SET geqo = off;
SET join_collapse_limit = 22;

CREATE TABLE noj (a int);
INSERT INTO noj VALUES (1), (2), (3);
ANALYZE noj;

-- query 1: full joins
SELECT count(*)
FROM noj t1
  FULL JOIN noj t2 ON t1.a = t2.a
  FULL JOIN noj t3 ON t1.a = t3.a
  FULL JOIN noj t4 ON t1.a = t4.a
  FULL JOIN noj t5 ON t1.a = t5.a
  FULL JOIN noj t6 ON t1.a = t6.a
  FULL JOIN noj t7 ON t1.a = t7.a
  FULL JOIN noj t8 ON t1.a = t8.a
  FULL JOIN noj t9 ON t1.a = t9.a
  FULL JOIN noj t10 ON t1.a = t10.a
  FULL JOIN noj t11 ON t1.a = t11.a
  FULL JOIN noj t12 ON t1.a = t12.a
  FULL JOIN noj t13 ON t1.a = t13.a
  FULL JOIN noj t14 ON t1.a = t14.a
  FULL JOIN noj t15 ON t1.a = t15.a
  FULL JOIN noj t16 ON t1.a = t16.a
  FULL JOIN noj t17 ON t1.a = t17.a
  FULL JOIN noj t18 ON t1.a = t18.a
  FULL JOIN noj t19 ON t1.a = t19.a
  FULL JOIN noj t20 ON t1.a = t20.a
  FULL JOIN noj t21 ON t1.a = t21.a
  FULL JOIN noj t22 ON t1.a = t22.a;

-- query 2: left joins
SELECT count(*)
FROM noj t1
  LEFT JOIN noj t2 ON coalesce(t1.a, 0) = t2.a
  LEFT JOIN noj t3 ON coalesce(t2.a, 0) = t3.a
  LEFT JOIN noj t4 ON coalesce(t3.a, 0) = t4.a
  LEFT JOIN noj t5 ON coalesce(t4.a, 0) = t5.a
  LEFT JOIN noj t6 ON coalesce(t5.a, 0) = t6.a
  LEFT JOIN noj t7 ON coalesce(t6.a, 0) = t7.a
  LEFT JOIN noj t8 ON coalesce(t7.a, 0) = t8.a
  LEFT JOIN noj t9 ON coalesce(t8.a, 0) = t9.a
  LEFT JOIN noj t10 ON coalesce(t9.a, 0) = t10.a
  LEFT JOIN noj t11 ON coalesce(t10.a, 0) = t11.a
  LEFT JOIN noj t12 ON coalesce(t11.a, 0) = t12.a
  LEFT JOIN noj t13 ON coalesce(t12.a, 0) = t13.a
  LEFT JOIN noj t14 ON coalesce(t13.a, 0) = t14.a
  LEFT JOIN noj t15 ON coalesce(t14.a, 0) = t15.a
  LEFT JOIN noj t16 ON coalesce(t15.a, 0) = t16.a
  LEFT JOIN noj t17 ON coalesce(t16.a, 0) = t17.a
  LEFT JOIN noj t18 ON coalesce(t17.a, 0) = t18.a
  LEFT JOIN noj t19 ON coalesce(t18.a, 0) = t19.a
  LEFT JOIN noj t20 ON coalesce(t19.a, 0) = t20.a
  LEFT JOIN noj t21 ON coalesce(t20.a, 0) = t21.a
  LEFT JOIN noj t22 ON coalesce(t21.a, 0) = t22.a;

DROP TABLE noj;
