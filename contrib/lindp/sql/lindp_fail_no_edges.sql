-- ===========================================================================
-- Join searches without any edges in the query graph.
--
-- When no join clauses, special joins or lateral references connect the
-- relations of a join search, the query graph has no edges at all, and the
-- minimum spanning tree consists only of crossproduct edges added by
-- lindp_connect_pair().  It inserted the first of them into the empty list
-- of edges, and looked it up using the lindp_get_edge() macro:
--
--   edge = lindp_get_edge(g, lindp_insert_edge(g, ...));
--
-- which expands to list_nth(g->edges, lindp_insert_edge(g, ...)).  The order
-- in which function arguments are evaluated is unspecified, and when the
-- compiler loaded g->edges before calling lindp_insert_edge() (as clang does),
-- list_nth() got the stale NIL list instead of the list lappend() allocated
-- for the first edge, and dereferenced it, crashing the backend.  gcc happens
-- to call lindp_insert_edge() first, so gcc builds were not affected.
--
-- Crossproducts with a FULL JOIN are a common way to get such a join search,
-- as the FULL JOIN is planned by a separate join search, leaving no edges for
-- the remaining one.  A flat list of at least lindp.min_relations relations
-- without join clauses crashes even with the default settings.
--
-- Fixed by inserting the edge before looking it up, and by turning
-- lindp_get_edge() into a function.
-- ===========================================================================
LOAD 'lindp';

SET lindp.enabled = on;
SET lindp.min_relations = 2;

CREATE TABLE ne_t1 (id int, a int);
CREATE TABLE ne_t2 (id int, a int);
CREATE TABLE ne_t3 (id int, a int);
CREATE TABLE ne_t4 (id int, a int);

INSERT INTO ne_t1 SELECT g, g % 3 FROM generate_series(1, 3) g;
INSERT INTO ne_t2 SELECT g, g % 4 FROM generate_series(1, 4) g;
INSERT INTO ne_t3 SELECT g, g % 5 FROM generate_series(1, 5) g;
INSERT INTO ne_t4 SELECT g, g % 6 FROM generate_series(1, 6) g;

ANALYZE ne_t1, ne_t2, ne_t3, ne_t4;

-- two relations without a join clause
EXPLAIN (COSTS OFF)
SELECT * FROM ne_t1 CROSS JOIN ne_t2;

SELECT count(*) FROM ne_t1 CROSS JOIN ne_t2;

-- four relations without join clauses
EXPLAIN (COSTS OFF)
SELECT * FROM ne_t1, ne_t2, ne_t3, ne_t4;

SELECT count(*) FROM ne_t1, ne_t2, ne_t3, ne_t4;

-- a relation and a FULL JOIN, which is planned by a separate join search
EXPLAIN (COSTS OFF)
SELECT * FROM ne_t1 CROSS JOIN (ne_t2 FULL JOIN ne_t3 ON ne_t2.id = ne_t3.id);

SELECT count(*)
FROM ne_t1 CROSS JOIN (ne_t2 FULL JOIN ne_t3 ON ne_t2.id = ne_t3.id);

-- two FULL JOINs, each planned by a separate join search
EXPLAIN (COSTS OFF)
SELECT *
FROM (ne_t1 FULL JOIN ne_t2 ON ne_t1.id = ne_t2.id)
	CROSS JOIN (ne_t3 FULL JOIN ne_t4 ON ne_t3.id = ne_t4.id);

SELECT count(*)
FROM (ne_t1 FULL JOIN ne_t2 ON ne_t1.id = ne_t2.id)
	CROSS JOIN (ne_t3 FULL JOIN ne_t4 ON ne_t3.id = ne_t4.id);

-- twelve relations without join clauses, with the default settings
RESET lindp.min_relations;

EXPLAIN (COSTS OFF)
SELECT *
FROM ne_t1 r1, ne_t2 r2, ne_t3 r3, ne_t4 r4,
	ne_t1 r5, ne_t2 r6, ne_t3 r7, ne_t4 r8,
	ne_t1 r9, ne_t2 r10, ne_t3 r11, ne_t4 r12;

DROP TABLE ne_t1, ne_t2, ne_t3, ne_t4;
