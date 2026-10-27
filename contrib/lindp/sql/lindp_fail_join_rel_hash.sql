-- ===========================================================================
-- Queries where LinDP++ crashes the backend with SIGSEGV due to a dangling
-- root->join_rel_hash pointer created in the temporary "LinDP++" memory
-- context during graph construction, while both standard_join_search() and
-- GEQO succeed.
--
-- Why LinDP++ crashes (both assert and non-assert builds):
--   1. A query with multiple join search sub-problems (e.g., separated by
--      FULL JOINs) shares a single PlannerInfo *root and root->join_rel_list.
--      In find_join_rel(), root->join_rel_hash is lazily built only when
--      !root->join_rel_hash && list_length(root->join_rel_list) > 32.
--   2. When a 2-way FULL JOIN transitions list_length(root->join_rel_list)
--      from 32 to 33, find_join_rel() is called once while the list length is
--      still 32 (so root->join_rel_hash remains NULL), and add_join_rel() then
--      appends the 33rd joinrel, returning with list_length(join_rel_list) = 33
--      and root->join_rel_hash = NULL.
--   3. The next sub-problem enters lindp_search(), which switches
--      CurrentMemoryContext to the temporary "LinDP++" context (lindp_context)
--      before calling lindp_build_graph().
--   4. Inside lindp_build_graph() -> lindp_compute_selectivities(), an edge
--      clause whose operand references two relations, such as
--      (c1.a + c2.a) = c2.b, invokes clauselist_selectivity() -> eqjoinsel()
--      -> get_join_variables() -> examine_variable() -> find_join_rel().
--   5. find_join_rel() sees !root->join_rel_hash && list_length(join_rel_list)
--      > 32 (33 > 32) and calls build_join_rel_hash(root), allocating
--      "JoinRelHashTable" (root->join_rel_hash) inside the temporary
--      "LinDP++" memory context.
--   6. lindp_best_linearization() saves that pointer in dp->savehash and
--      restores it in lindp_dp_destroy().
--   7. At the end of lindp_search(), MemoryContextDelete(lindp_context)
--      destroys the "LinDP++" context, freeing root->join_rel_hash while
--      leaving root->join_rel_hash non-NULL.
--   8. The subsequent join search in the same PlannerInfo *root dereferences
--      the freed root->join_rel_hash in find_join_rel() -> hash_search() and
--      segfaults.
--
-- Note: Query 1 below reproduces the SIGSEGV with 100% default PostgreSQL and
-- lindp GUC settings (lindp.min_relations = 12, lindp.seeds = 10,
-- join_collapse_limit = 8, from_collapse_limit = 8).
--
-- Fixed by restoring the original root->join_rel_hash in lindp_join_search()
-- before building the final plan.
-- ===========================================================================

DROP TABLE IF EXISTS jh_t CASCADE;

CREATE TABLE jh_t (id int, a int, b int);
INSERT INTO jh_t SELECT g, g % 10, g % 7 FROM generate_series(1, 10) g;
ANALYZE jh_t;

-- ---------------------------------------------------------------------------
-- Positive controls: standard_join_search() and GEQO both plan the query fine
-- ---------------------------------------------------------------------------
SET geqo = off;

EXPLAIN (COSTS OFF)
SELECT *
FROM (
	(
		(
			(
				(jh_t a1 JOIN jh_t a2 ON a1.a = a2.b JOIN jh_t a3 ON a2.a = a3.b
				 JOIN jh_t a4 ON a3.a = a4.b JOIN jh_t a5 ON a4.a = a5.b)
				FULL JOIN
				(jh_t b1 JOIN jh_t b2 ON b1.a = b2.b JOIN jh_t b3 ON b2.a = b3.b)
				ON a1.id = b1.id
			)
			FULL JOIN jh_t b4 ON b1.id = b4.id
		)
		FULL JOIN jh_t b5 ON b4.id = b5.id
	)
	LEFT JOIN (
		SELECT c1.id AS id, c1.a AS a
		FROM jh_t c1, jh_t c2, jh_t c3, jh_t c4, jh_t c5, jh_t c6,
		     jh_t c7, jh_t c8, jh_t c9, jh_t c10, jh_t c11, jh_t c12
		WHERE (c1.a + c2.a) = c2.b
		  AND c2.a = c3.b AND c3.a = c4.b AND c4.a = c5.b AND c5.a = c6.b
		  AND c6.a = c7.b AND c7.a = c8.b AND c8.a = c9.b AND c9.a = c10.b
		  AND c10.a = c11.b AND c11.a = c12.b
	) c ON b5.id = c.id
)
FULL JOIN (
	SELECT d1.id AS id
	FROM jh_t d1, jh_t d2, jh_t d3, jh_t d4, jh_t d5, jh_t d6,
	     jh_t d7, jh_t d8, jh_t d9, jh_t d10, jh_t d11, jh_t d12
	WHERE d1.a = d2.b AND d2.a = d3.b AND d3.a = d4.b AND d4.a = d5.b
	  AND d5.a = d6.b AND d6.a = d7.b AND d7.a = d8.b AND d8.a = d9.b
	  AND d9.a = d10.b AND d10.a = d11.b AND d11.a = d12.b
) d ON b5.id = d.id;

SET geqo = on;

EXPLAIN (COSTS OFF)
SELECT *
FROM (
	(
		(
			(
				(jh_t a1 JOIN jh_t a2 ON a1.a = a2.b JOIN jh_t a3 ON a2.a = a3.b
				 JOIN jh_t a4 ON a3.a = a4.b JOIN jh_t a5 ON a4.a = a5.b)
				FULL JOIN
				(jh_t b1 JOIN jh_t b2 ON b1.a = b2.b JOIN jh_t b3 ON b2.a = b3.b)
				ON a1.id = b1.id
			)
			FULL JOIN jh_t b4 ON b1.id = b4.id
		)
		FULL JOIN jh_t b5 ON b4.id = b5.id
	)
	LEFT JOIN (
		SELECT c1.id AS id, c1.a AS a
		FROM jh_t c1, jh_t c2, jh_t c3, jh_t c4, jh_t c5, jh_t c6,
		     jh_t c7, jh_t c8, jh_t c9, jh_t c10, jh_t c11, jh_t c12
		WHERE (c1.a + c2.a) = c2.b
		  AND c2.a = c3.b AND c3.a = c4.b AND c4.a = c5.b AND c5.a = c6.b
		  AND c6.a = c7.b AND c7.a = c8.b AND c8.a = c9.b AND c9.a = c10.b
		  AND c10.a = c11.b AND c11.a = c12.b
	) c ON b5.id = c.id
)
FULL JOIN (
	SELECT d1.id AS id
	FROM jh_t d1, jh_t d2, jh_t d3, jh_t d4, jh_t d5, jh_t d6,
	     jh_t d7, jh_t d8, jh_t d9, jh_t d10, jh_t d11, jh_t d12
	WHERE d1.a = d2.b AND d2.a = d3.b AND d3.a = d4.b AND d4.a = d5.b
	  AND d5.a = d6.b AND d6.a = d7.b AND d7.a = d8.b AND d8.a = d9.b
	  AND d9.a = d10.b AND d10.a = d11.b AND d11.a = d12.b
) d ON b5.id = d.id;

-- ---------------------------------------------------------------------------
-- Previously failing query under LinDP++ with all default GUC settings:
-- Used to crash the backend with SIGSEGV in hash_search / find_join_rel.
-- ---------------------------------------------------------------------------
LOAD 'lindp';

EXPLAIN (COSTS OFF)
SELECT *
FROM (
	(
		(
			(
				(jh_t a1 JOIN jh_t a2 ON a1.a = a2.b JOIN jh_t a3 ON a2.a = a3.b
				 JOIN jh_t a4 ON a3.a = a4.b JOIN jh_t a5 ON a4.a = a5.b)
				FULL JOIN
				(jh_t b1 JOIN jh_t b2 ON b1.a = b2.b JOIN jh_t b3 ON b2.a = b3.b)
				ON a1.id = b1.id
			)
			FULL JOIN jh_t b4 ON b1.id = b4.id
		)
		FULL JOIN jh_t b5 ON b4.id = b5.id
	)
	LEFT JOIN (
		SELECT c1.id AS id, c1.a AS a
		FROM jh_t c1, jh_t c2, jh_t c3, jh_t c4, jh_t c5, jh_t c6,
		     jh_t c7, jh_t c8, jh_t c9, jh_t c10, jh_t c11, jh_t c12
		WHERE (c1.a + c2.a) = c2.b
		  AND c2.a = c3.b AND c3.a = c4.b AND c4.a = c5.b AND c5.a = c6.b
		  AND c6.a = c7.b AND c7.a = c8.b AND c8.a = c9.b AND c9.a = c10.b
		  AND c10.a = c11.b AND c11.a = c12.b
	) c ON b5.id = c.id
)
FULL JOIN (
	SELECT d1.id AS id
	FROM jh_t d1, jh_t d2, jh_t d3, jh_t d4, jh_t d5, jh_t d6,
	     jh_t d7, jh_t d8, jh_t d9, jh_t d10, jh_t d11, jh_t d12
	WHERE d1.a = d2.b AND d2.a = d3.b AND d3.a = d4.b AND d4.a = d5.b
	  AND d5.a = d6.b AND d6.a = d7.b AND d7.a = d8.b AND d8.a = d9.b
	  AND d9.a = d10.b AND d10.a = d11.b AND d11.a = d12.b
) d ON b5.id = d.id;

DROP TABLE jh_t CASCADE;
