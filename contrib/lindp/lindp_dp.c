/*-------------------------------------------------------------------------
 *
 * lindp_dp.c
 *	  Dynamic programming over a linearization of the query graph.
 *
 * Given a linearization (a total order of the relations), linearizedDP
 * considers only join trees whose subtrees cover contiguous ranges of the
 * order.  The DP table T[i, j] holds the best join tree for the range [i, j],
 * i.e. the join relation with its paths.  So the DP builds O(n^2) join
 * relations, attempting O(n^3) joins.
 *
 * Copyright (c) 2026, PostgreSQL Global Development Group
 *
 * contrib/lindp/lindp_dp.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <limits.h>

#include "lib/stringinfo.h"
#include "lindp.h"
#include "miscadmin.h"
#include "optimizer/pathnode.h"
#include "optimizer/paths.h"
#include "utils/memutils.h"

/* positions of the sides of an edge in the linearization */
typedef struct LinDPEdgeSpan
{
	int			left_min;
	int			left_max;
	int			right_min;
	int			right_max;
} LinDPEdgeSpan;

/*
 * lindp_nodes_span
 *		Lowest and highest position of a set of nodes in the linearization.
 */
static void
lindp_nodes_span(Bitmapset *nodes, int *pos, int *min, int *max)
{
	int			i = -1;

	*min = INT_MAX;
	*max = -1;

	while ((i = bms_next_member(nodes, i)) >= 0)
	{
		*min = Min(*min, pos[i]);
		*max = Max(*max, pos[i]);
	}
}

/*
 * lindp_linked
 *		Are the ranges [i, k] and [k + 1, j] connected by an edge of the
 *		query graph (paper [1]: L can join with R, paper [3]: linked)?
 *
 * The edge (U, W) connects the ranges if one of them contains U, and the
 * other one contains W.
 */
static bool
lindp_linked(LinDPEdgeSpan *spans, int nspans, int i, int k, int j)
{
	for (int e = 0; e < nspans; e++)
	{
		LinDPEdgeSpan *span = &spans[e];

		if (span->left_min >= i && span->left_max <= k &&
			span->right_min > k && span->right_max <= j)
			return true;

		if (span->right_min >= i && span->right_max <= k &&
			span->left_min > k && span->left_max <= j)
			return true;
	}

	return false;
}

/*
 * lindp_finalize_rel
 *		Finish a join relation after all paths were added to it, the same
 *		way standard_join_search does.
 */
static void
lindp_finalize_rel(PlannerInfo *root, RelOptInfo *rel)
{
	bool		is_top_rel = bms_equal(rel->relids, root->all_query_rels);

	/* Create paths for partitionwise joins. */
	generate_partitionwise_join_paths(root, rel);

	/*
	 * Except for the topmost scan/join rel, consider gathering partial paths.
	 */
	if (!is_top_rel)
		generate_useful_gather_paths(root, rel, false);

	/* Find and save the cheapest paths for this rel */
	set_cheapest(rel);

	/*
	 * Except for the topmost scan/join rel, consider generating partial
	 * aggregation paths for the grouped relation.
	 */
	if (rel->grouped_rel != NULL && !is_top_rel)
	{
		RelOptInfo *grouped_rel = rel->grouped_rel;

		Assert(IS_GROUPED_REL(grouped_rel));

		generate_grouped_paths(root, grouped_rel, rel);
		set_cheapest(grouped_rel);
	}
}

/*
 * lindp_order_to_string
 *		Format a linearization, for error messages.
 */
static char *
lindp_order_to_string(int *order, int n)
{
	StringInfoData buf;

	initStringInfo(&buf);
	for (int i = 0; i < n; i++)
		appendStringInfo(&buf, "%s%d", (i > 0) ? " " : "", order[i]);

	return buf.data;
}


/* connectivity of a range of the linearization (paper [3]: v[i][j]) */
#define LINDP_NOT_COMPUTED		0
#define LINDP_CONNECTED			1
#define LINDP_NOT_CONNECTED		2

/*
 * State of the linearized DP: the DP table for the current linearization,
 * and the auxiliary arrays.
 *
 * In an isolated state, the join relations for each row of the DP table
 * (the ranges [i, j] starting at the same position i) are built in a
 * separate memory context, and the state can be used for any number of
 * linearizations.  When moving to the next linearization, the rows that
 * remain valid are reused (linearization transfer), and the other rows are
 * discarded, the same way geqo_eval discards the join relations built for
 * a join order.
 */
struct LinDPState
{
	PlannerInfo *root;
	LinDPGraph *g;
	int			n;				/* |V| */
	int		   *order;			/* the linearization, position -> node */
	int		   *pos;			/* node -> position in the linearization */
	RelOptInfo **T;				/* the DP table */
	char	   *v;				/* connectivity of the ranges */
	int			nspans;
	LinDPEdgeSpan *spans;		/* positions of the edges */
	bool		computed;		/* does T hold a linearization? */

	/* isolation of the rows (isolated states only) */
	MemoryContext context;		/* parent of the row contexts */
	MemoryContext *rowcxt;		/* memory context of each row */
	int		   *rowstart;		/* join_rel_list length before each row */
	int			savelength;		/* join_rel_list length on creation */
	struct HTAB *savehash;		/* join_rel_hash on creation */
};

/* cells of the DP tables (using local variables T, v and n) */
#define CELL(i, j)	T[(i) * n + (j)]
#define V(i, j)		v[(i) * n + (j)]

/*
 * lindp_dp_create
 *		Create the state of the linearized DP for a query graph.
 *
 * In a state that is not isolated, the join relations are built in the
 * memory context linearized_dp is called in, and remain registered in the
 * planner, so the state can be used for a single linearization only.  In
 * an isolated state, the join relations are built in temporary memory
 * contexts, and discarded when no longer needed (lindp_dp_destroy discards
 * all of them), so the state can be used for any number of linearizations.
 */
LinDPState *
lindp_dp_create(PlannerInfo *root, LinDPGraph *g, bool isolate)
{
	LinDPState *dp = palloc0_object(LinDPState);
	int			n = g->nnodes;

	dp->root = root;
	dp->g = g;
	dp->n = n;
	dp->order = palloc_array(int, n);
	dp->pos = palloc_array(int, n);
	dp->T = palloc0_array(RelOptInfo *, n * n);
	dp->v = palloc0_array(char, n * n);
	dp->nspans = list_length(g->edges);
	dp->spans = palloc_array(LinDPEdgeSpan, dp->nspans);
	dp->computed = false;

	if (isolate)
	{
		dp->context = AllocSetContextCreate(CurrentMemoryContext,
											"LinDP++ linearizations",
											ALLOCSET_DEFAULT_SIZES);
		dp->rowcxt = palloc0_array(MemoryContext, n);
		dp->rowstart = palloc_array(int, n);

		/*
		 * Same as geqo_eval: remember the length of join_rel_list, so that
		 * the new join relations (appended at the end) can be removed, and
		 * don't add them to the caller's hash table (a new one gets built
		 * locally, if needed).
		 */
		dp->savelength = list_length(root->join_rel_list);
		dp->savehash = root->join_rel_hash;
		Assert(root->join_rel_level == NULL);

		root->join_rel_hash = NULL;
	}

	return dp;
}

/*
 * lindp_dp_discard
 *		Discard the rows of the DP table for positions before p.
 *
 * The rows are computed in the order n - 1 ... 0, so the join relations for
 * the rows p - 1 ... 0 are at the end of join_rel_list, starting at the
 * length of the list before row p - 1 was computed.  Those join relations
 * are removed from the list, and freed with the memory contexts of the
 * rows.  When join_rel_list was empty on creation, the list itself is
 * allocated in the memory context of the first row adding a join relation
 * (all of a List is kept in the memory context of the List header), but
 * discarding that row truncates the list to be empty.
 *
 * The remaining rows don't reference the discarded ones (a range [i, j] is
 * joined from ranges starting at position i or later), so they remain
 * valid.  The planner may attach data to the input relations of a join
 * (e.g. when proving an input relation empty, or making it unique for a
 * semijoin), but it allocates the data in the memory context of the input
 * relation, as needed for base relations in GEQO.
 */
static void
lindp_dp_discard(LinDPState *dp, int p)
{
	PlannerInfo *root = dp->root;
	RelOptInfo **T = dp->T;
	char	   *v = dp->v;
	int			n = dp->n;

	if (!dp->computed || p == 0)
		return;

	Assert(dp->context != NULL);

	root->join_rel_list = list_truncate(root->join_rel_list,
										dp->rowstart[p - 1]);

	/* the hash table may be in a discarded row, so build a new one */
	root->join_rel_hash = NULL;

	for (int i = 0; i < p; i++)
	{
		MemoryContextDelete(dp->rowcxt[i]);
		dp->rowcxt[i] = NULL;

		for (int j = i; j < n; j++)
		{
			CELL(i, j) = NULL;
			V(i, j) = LINDP_NOT_COMPUTED;
		}
	}
}

/*
 * linearized_dp
 *		Construct the best bushy join tree for a linearization (paper:
 *		linearizedDP).
 *
 * This is the DP from Figure 6 in [1]:
 *
 *		T = empty DP table of size |V| * |V|
 *		for vi ∈ V
 *			T[i, i] = vi
 *		for s = 2 ... |V|
 *			for i = 0 ... |V| − s
 *				for j = 1 ... s − 1
 *					L = T[i, i + j − 1], R = T[i + j, i + s − 1]
 *					if L can join with R
 *						P = L join R
 *						if C(P) < C(T[i, i + s − 1])
 *							T[i, i + s − 1] = P
 *		return T[0, |V| − 1]
 *
 * but with the loops reordered as in Figure 9 in [3], so that we determine
 * whether L can join with R (paper [3]: linked(i, k, j)) only once for each
 * range [i, j], instead of once for each split of the range:
 *
 *		for i = |V| − 1 ... 0
 *			for k = i ... |V| − 2
 *				for j = k + 1 ... |V| − 1
 *					L = T[i, k], R = T[k + 1, j]
 *					if v[i, j] not computed
 *						v[i, j] = linked(i, k, j)
 *					if v[i, j]
 *						P = L join R
 *						if C(P) < C(T[i, j])
 *							T[i, j] = P
 *
 * By Lemma 1 in [3], if there is a join tree for the range [i, j], the
 * ranges are linked for all splits k where both L and R exist.  So it's
 * enough to determine linked(i, k, j) for the first such split, and if the
 * ranges are not linked, none of the other splits can produce a join tree.
 * (Figure 9 starts with k = i + 1, which is a typo).
 *
 * make_join_rel may reject a split (see below), so whether a range has a
 * join tree is determined by T[i, j].
 *
 * Lemma 1 in [3] is formulated for simple graphs, but it holds for
 * hyperedges too, because linked requires each side of the edge to be
 * contained in one of the ranges.  If L and R are linked, there is a join
 * tree for [i, j] where each join is justified by such an edge.  For any
 * other split k', the lowest join in that tree with inputs on both sides of
 * k' joins a subset of [i, k'] with a subset of [k' + 1, j], and the edge
 * justifying it links the two ranges.
 *
 * The splits of each range [i, j] are still considered in the order of k, so
 * the join relations (including the size estimates, determined by the first
 * pair of inputs) are the same as with the loop order of Figure 6.
 *
 * The cells of the DP table are join relations.  make_join_rel adds the
 * paths joining L and R to the join relation for the range [i, j], and
 * add_path keeps only the cheapest ones, so the cost comparison is implicit.
 * make_join_rel also rejects joins that are not legal (e.g. because of
 * special joins), in which case the cell may remain empty.  A cell T[i, j]
 * is complete once all splits k < j were considered, i.e. at the beginning
 * of the iteration for k = j (or at the end of the row), and that's when we
 * finalize the join relation.
 *
 * Consecutive linearizations often share a suffix, and the rows of the DP
 * table for the positions in the shared suffix depend only on the relations
 * in the suffix.  So when the linearization coincides with the previous one
 * (computed in the same isolated state) starting at position p, the rows
 * p ... n - 1 of the DP table are reused, and only the rows p − 1 ... 0 are
 * discarded and computed again, i.e. the outer loop starts at p − 1 instead
 * of n − 1 (paper [3], Sec. 4.6: linearization transfer).  This includes
 * the connectivity v[i, j], which is reset for the discarded rows only.
 * Without the transfer (and for the first linearization), p is n.
 *
 * This differs from [1], where a cell holds a single plan.  Here the size
 * estimates and the costs come from the planner, and the cells keep all the
 * useful paths.
 *
 * The pseudo-code in [1] (Fig. 6) has R = T[i + s, i + s − 1], which is a
 * typo for R = T[i + j, i + s − 1].
 */
RelOptInfo *
linearized_dp(LinDPState *dp, int *order, int p)
{
	PlannerInfo *root = dp->root;
	LinDPGraph *g = dp->g;
	int			n = dp->n;
	RelOptInfo **T = dp->T;
	char	   *v = dp->v;
	LinDPEdgeSpan *spans = dp->spans;
	int			nspans = dp->nspans;
	RelOptInfo *result;
	ListCell   *lc;

	/* only an isolated state can be reused for another linearization */
	Assert(p >= 0 && p <= n);
	Assert(p == n || dp->computed);
	Assert(!dp->computed || dp->context != NULL);

#ifdef USE_ASSERT_CHECKING
	/* the linearizations have to coincide starting at position p */
	for (int i = p; i < n; i++)
		Assert(order[i] == dp->order[i]);
#endif

	lindp_dp_discard(dp, p);

	/* T[i, i] = vi */
	for (int i = 0; i < p; i++)
	{
		dp->order[i] = order[i];
		dp->pos[order[i]] = i;
		CELL(i, i) = g->rels[order[i]];
	}

	foreach(lc, g->edges)
	{
		LinDPEdge  *edge = (LinDPEdge *) lfirst(lc);
		LinDPEdgeSpan *span = &spans[foreach_current_index(lc)];

		lindp_nodes_span(edge->left, dp->pos, &span->left_min,
						 &span->left_max);
		lindp_nodes_span(edge->right, dp->pos, &span->right_min,
						 &span->right_max);
	}

	for (int i = p - 1; i >= 0; i--)
	{
		MemoryContext oldcxt = NULL;

		/* in an isolated state, each row has a separate memory context */
		if (dp->context != NULL)
		{
			dp->rowstart[i] = list_length(root->join_rel_list);
			dp->rowcxt[i] = AllocSetContextCreate(dp->context,
												  "LinDP++ row",
												  ALLOCSET_DEFAULT_SIZES);
			oldcxt = MemoryContextSwitchTo(dp->rowcxt[i]);
		}

		for (int k = i; k < n - 1; k++)
		{
			RelOptInfo *L = CELL(i, k);

			CHECK_FOR_INTERRUPTS();

			if (L == NULL)
				continue;

			/* all splits of [i, k] were considered */
			if (k > i)
				lindp_finalize_rel(root, L);

			for (int j = k + 1; j < n; j++)
			{
				RelOptInfo *R = CELL(k + 1, j);
				RelOptInfo *P;

				if (R == NULL)
					continue;

				/* if L can join with R */
				if (V(i, j) == LINDP_NOT_COMPUTED)
					V(i, j) = lindp_linked(spans, nspans, i, k, j) ?
						LINDP_CONNECTED : LINDP_NOT_CONNECTED;
				else
					Assert((V(i, j) == LINDP_CONNECTED) ==
						   lindp_linked(spans, nspans, i, k, j));

				if (V(i, j) != LINDP_CONNECTED)
					continue;

				P = make_join_rel(root, L, R);
				if (P != NULL)
					CELL(i, j) = P;
			}
		}

		/* all splits of [i, n - 1] were considered */
		if (i < n - 1 && CELL(i, n - 1) != NULL)
			lindp_finalize_rel(root, CELL(i, n - 1));

		if (dp->context != NULL)
			MemoryContextSwitchTo(oldcxt);
	}

	dp->computed = true;

	result = CELL(0, n - 1);

	if (result == NULL)
		lindp_failure("LinDP++: no valid join tree for linearization %s",
					  lindp_order_to_string(order, n));

	return result;
}

/*
 * lindp_dp_destroy
 *		Release the state of the linearized DP.
 *
 * For an isolated state, this discards all the join relations built for
 * the linearizations, and restores join_rel_list and join_rel_hash.  The
 * join relations of a state that is not isolated remain in the planner.
 */
void
lindp_dp_destroy(LinDPState *dp)
{
	if (dp->context != NULL)
	{
		PlannerInfo *root = dp->root;

		root->join_rel_list = list_truncate(root->join_rel_list,
											dp->savelength);
		root->join_rel_hash = dp->savehash;

		MemoryContextDelete(dp->context);
		pfree(dp->rowcxt);
		pfree(dp->rowstart);
	}

	pfree(dp->order);
	pfree(dp->pos);
	pfree(dp->T);
	pfree(dp->v);
	pfree(dp->spans);
	pfree(dp);
}
