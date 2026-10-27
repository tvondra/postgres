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
 * The join relations are registered in the planner (join_rel_list), so the
 * caller has to make sure relations built for different linearizations do
 * not get mixed up.
 *
 * This differs from [1], where a cell holds a single plan.  Here the size
 * estimates and the costs come from the planner, and the cells keep all the
 * useful paths.
 *
 * The pseudo-code in [1] (Fig. 6) has R = T[i + s, i + s − 1], which is a
 * typo for R = T[i + j, i + s − 1].
 */
RelOptInfo *
linearized_dp(PlannerInfo *root, LinDPGraph *g, int *order)
{
	int			n = g->nnodes;
	RelOptInfo **T = palloc0_array(RelOptInfo *, n * n);
	char	   *v = palloc0_array(char, n * n);
	int		   *pos = palloc_array(int, n);
	int			nspans = list_length(g->edges);
	LinDPEdgeSpan *spans = palloc_array(LinDPEdgeSpan, nspans);
	RelOptInfo *result;
	ListCell   *lc;

#define CELL(i, j)	T[(i) * n + (j)]
#define V(i, j)		v[(i) * n + (j)]

	for (int i = 0; i < n; i++)
		pos[order[i]] = i;

	foreach(lc, g->edges)
	{
		LinDPEdge  *edge = (LinDPEdge *) lfirst(lc);
		LinDPEdgeSpan *span = &spans[foreach_current_index(lc)];

		lindp_nodes_span(edge->left, pos, &span->left_min, &span->left_max);
		lindp_nodes_span(edge->right, pos, &span->right_min,
						 &span->right_max);
	}

	/* T[i, i] = vi */
	for (int i = 0; i < n; i++)
		CELL(i, i) = g->rels[order[i]];

	for (int i = n - 1; i >= 0; i--)
	{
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
	}

	result = CELL(0, n - 1);

	if (result == NULL)
		lindp_failure("LinDP++: no valid join tree for linearization %s",
					  lindp_order_to_string(order, n));

	pfree(T);
	pfree(v);
	pfree(pos);
	pfree(spans);

	return result;
}
