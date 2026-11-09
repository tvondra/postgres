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

#include "common/int.h"
#include "lib/stringinfo.h"
#include "lindp.h"
#include "miscadmin.h"
#include "optimizer/pathnode.h"
#include "optimizer/paths.h"
#include "port/pg_bitutils.h"
#include "utils/memutils.h"

/* positions of the sides of an edge in the linearization */
typedef struct LinDPEdgeSpan
{
	int			left_min;
	int			left_max;
	int			right_min;
	int			right_max;
} LinDPEdgeSpan;

/* a parameterized path of a join relation (lindp_limit_param_paths) */
typedef struct LinDPParamPath
{
	int			nouter;			/* number of required outer relations */
	int			index;			/* position in the pathlist */
} LinDPParamPath;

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
 * lindp_compare_param_paths
 *		Order parameterized paths by the number of required outer relations,
 *		and then by the position in the pathlist (qsort comparator).
 */
static int
lindp_compare_param_paths(const void *a, const void *b)
{
	const LinDPParamPath *pa = (const LinDPParamPath *) a;
	const LinDPParamPath *pb = (const LinDPParamPath *) b;

	if (pa->nouter != pb->nouter)
		return pg_cmp_s32(pa->nouter, pb->nouter);

	return pg_cmp_s32(pa->index, pb->index);
}

/*
 * lindp_limit_param_paths
 *		Keep at most lindp.max_param_paths parameterized paths of a join
 *		relation.
 *
 * Parameterized paths allow using the relation as the inner side of a
 * nested loop, e.g. with index scans using the values from the outer side.
 * The parameterization of a join path is the union of the parameterizations
 * of its inputs (less the relations in the join).  So with many join
 * clauses, and with outer joins (allowing parameterizations by relations
 * outside the join), the number of distinct parameterizations of join
 * relations grows combinatorially.  add_path keeps a parameterized path
 * unless another path with a subset of the parameterization (and at least
 * as useful pathkeys) is as cheap and doesn't return more rows, so a join
 * relation may end up with hundreds of parameterized paths, and joining it
 * with other relations considers their combinations with all the paths of
 * the other relation.  The standard join search has the same problem, but
 * LinDP++ is meant for joins of many relations, where it gets prohibitive.
 *
 * So we keep only the parameterized paths with the fewest required outer
 * relations, which can be used in the most joins, and the cheapest ones
 * among those.  The paths parameterized only by the lateral references of
 * the relation (the unparameterized paths, if there are no lateral
 * references) are always kept, as no path can have a smaller
 * parameterization.  If there's no such path, we keep all the paths, so
 * that no join that would be possible with all the paths becomes
 * impossible.
 *
 * The pathlist remains sorted the way add_path sorted it.  The dropped paths
 * are not freed, they're discarded with the DP row's memory context.
 *
 * This is not in the papers, where a DP cell holds a single plan.
 */
static void
lindp_limit_param_paths(RelOptInfo *rel)
{
	int			npaths = list_length(rel->pathlist);
	LinDPParamPath *params;
	int			nparams = 0;
	bool	   *keep;
	List	   *pathlist = NIL;
	ListCell   *lc;

	if (lindp_max_param_paths < 0 || npaths <= lindp_max_param_paths)
		return;

	params = palloc_array(LinDPParamPath, npaths);
	keep = palloc_array(bool, npaths);

	foreach(lc, rel->pathlist)
	{
		Path	   *path = (Path *) lfirst(lc);
		int			i = foreach_current_index(lc);

		keep[i] = bms_is_subset(PATH_REQ_OUTER(path), rel->lateral_relids);

		if (!keep[i])
		{
			params[nparams].nouter = bms_num_members(PATH_REQ_OUTER(path));
			params[nparams].index = i;
			nparams++;
		}
	}

	/* no path with the minimal parameterization, or few parameterized paths */
	if (nparams == npaths || nparams <= lindp_max_param_paths)
	{
		pfree(params);
		pfree(keep);
		return;
	}

	qsort(params, nparams, sizeof(LinDPParamPath), lindp_compare_param_paths);

	for (int i = 0; i < lindp_max_param_paths; i++)
		keep[params[i].index] = true;

	foreach(lc, rel->pathlist)
	{
		if (keep[foreach_current_index(lc)])
			pathlist = lappend(pathlist, lfirst(lc));
	}

	list_free(rel->pathlist);
	rel->pathlist = pathlist;

	pfree(params);
	pfree(keep);
}

/*
 * lindp_finalize_rel
 *		Finish a join relation after all paths were added to it, the same
 *		way standard_join_search does.
 *
 * Unlike standard_join_search, this also limits the parameterized paths of
 * the relation (see lindp_limit_param_paths).
 */
void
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

	/* Keep only the most useful parameterized paths. */
	lindp_limit_param_paths(rel);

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
		lindp_limit_param_paths(grouped_rel);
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


/*
 * "Find first less than" structure (paper [3], Sec. 4.5: FFLT), an array of
 * n integers supporting these operations in O(log n) time:
 *
 *	lindp_fflt_set(f, i, value)		set f[i] to value
 *	lindp_fflt_reduce(f, i, value)	set f[i] to min(f[i], value)
 *	lindp_fflt_query(f, i, bound)	the smallest k >= i such that f[k] <=
 *									bound (n if there is no such k)
 *
 * It's a minimum segment tree, i.e. a complete binary tree with the values
 * in the leaves (padded to a power of two with infinite values), and the
 * minimum of the children in each inner node.
 */
typedef struct LinDPFFLT
{
	int			n;				/* number of values */
	int			size;			/* number of leaves (a power of two) */
	int		   *tree;			/* nodes, the root is tree[1], the leaves are
								 * tree[size] ... tree[2 * size - 1] */
} LinDPFFLT;

/*
 * lindp_fflt_reset
 *		Set all values of a FFLT structure to infinity.
 */
static void
lindp_fflt_reset(LinDPFFLT *f)
{
	for (int node = 1; node < 2 * f->size; node++)
		f->tree[node] = INT_MAX;
}

/*
 * lindp_fflt_create
 *		Create a FFLT structure with n infinite values.
 */
static LinDPFFLT *
lindp_fflt_create(int n)
{
	LinDPFFLT  *f = palloc_object(LinDPFFLT);

	f->n = n;
	f->size = pg_nextpower2_32(n);
	f->tree = palloc_array(int, 2 * f->size);
	lindp_fflt_reset(f);

	return f;
}

/*
 * lindp_fflt_free
 *		Free a FFLT structure.
 */
static void
lindp_fflt_free(LinDPFFLT *f)
{
	pfree(f->tree);
	pfree(f);
}

/*
 * lindp_fflt_get
 *		Return f[i].
 */
static int
lindp_fflt_get(LinDPFFLT *f, int i)
{
	Assert(i >= 0 && i < f->n);

	return f->tree[f->size + i];
}

/*
 * lindp_fflt_set
 *		Set f[i] to a value.
 */
static void
lindp_fflt_set(LinDPFFLT *f, int i, int value)
{
	int			node = f->size + i;

	Assert(i >= 0 && i < f->n);

	f->tree[node] = value;

	for (node /= 2; node >= 1; node /= 2)
		f->tree[node] = Min(f->tree[2 * node], f->tree[2 * node + 1]);
}

/*
 * lindp_fflt_reduce
 *		Set f[i] to a value, if the value is lower than f[i].
 *
 * The simple edges are added to firstEdge in the order of the earlier
 * position, so the values only decrease, but the order of min(U) is not the
 * order of max(U) for hyperedges.
 */
static void
lindp_fflt_reduce(LinDPFFLT *f, int i, int value)
{
	Assert(i >= 0 && i < f->n);

	/* stop at a node not higher than the value, so are all its ancestors */
	for (int node = f->size + i; node >= 1 && f->tree[node] > value; node /= 2)
		f->tree[node] = value;
}

/*
 * lindp_fflt_query
 *		Return the smallest k >= i such that f[k] <= bound, or n if there is
 *		no such k (paper [3]: query, Figure 12).
 *
 * Go up the tree from the leaf for i, until reaching a node with a value <=
 * bound, moving from a right child to the right neighbor (so that the
 * leaves below the node are always at or after i).  Then go down the tree,
 * to the first leaf with a value <= bound.
 */
static int
lindp_fflt_query(LinDPFFLT *f, int i, int bound)
{
	int			node = f->size + i;
	int			start = i;		/* the first leaf below the node */
	int			length = 1;		/* the number of leaves below the node */

	Assert(i >= 0 && i < f->n);

	while (f->tree[node] > bound)
	{
		/* no more leaves to the right */
		if (start + length >= f->size)
			return f->n;

		if (node & 1)
		{
			start += length;
			node++;
		}

		node /= 2;
		length *= 2;
	}

	while (node < f->size)
	{
		node *= 2;
		if (f->tree[node] > bound)
			node++;
	}

	Assert(node - f->size >= i && node - f->size < f->n);

	return node - f->size;
}

/*
 * lindp_lower_bound
 *		Return the index of the first element >= value in an ascending array,
 *		or nelems if there is no such element.
 */
static int
lindp_lower_bound(const int *array, int nelems, int value)
{
	int			lo = 0;
	int			hi = nelems;

	while (lo < hi)
	{
		int			mid = lo + (hi - lo) / 2;

		if (array[mid] < value)
			lo = mid + 1;
		else
			hi = mid;
	}

	return lo;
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
	int			nspans;
	LinDPEdgeSpan *spans;		/* positions of the edges */
	bool		computed;		/* does T hold a linearization? */

	/* isolation of the rows (isolated states only) */
	MemoryContext context;		/* parent of the row contexts */
	MemoryContext *rowcxt;		/* memory context of each row */
	int		   *rowstart;		/* join_rel_list length before each row */
	int			savelength;		/* join_rel_list length on creation */
	struct HTAB *savehash;		/* join_rel_hash on creation */

	/* computing the rows by lindp_bottom_up */
	char	   *v;				/* connectivity of the ranges */

	/* computing the rows by lindp_produce_valid_range_pairs */
	bool		adaptive;
	LinDPEdgeSpan *ospans;		/* edge spans, earlier side on the left */
	int		   *edges_from;		/* first edge for each earlier side start */
	int		   *next_edge;		/* next edge with the same start */
	int		   *wide;			/* edges with a wider later side */
	int			nwide;
	LinDPFFLT  *firstEdge;		/* paper [3]: firstEdge */
	LinDPFFLT  *firstValid;		/* paper [3]: firstValid */
	int		   *connected;		/* ends of the valid ranges for each start,
								 * ascending (paper [3]: connected) */
	int		   *nconnected;
	int		   *connected_rev;	/* starts of the valid ranges for each end,
								 * descending */
	int		   *nconnected_rev;
};

/* cells of the DP tables (using local variables T, v, connected, ... and n) */
#define CELL(i, j)	T[(i) * n + (j)]
#define V(i, j)		v[(i) * n + (j)]
#define CONNECTED(i, c)		connected[(i) * n + (c)]
#define CONNECTED_REV(j, c) connected_rev[(j) * n + (c)]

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
 *
 * With adaptive, the rows of the DP table are computed by
 * lindp_produce_valid_range_pairs, otherwise by lindp_bottom_up.
 */
LinDPState *
lindp_dp_create(PlannerInfo *root, LinDPGraph *g, bool isolate,
				bool adaptive)
{
	LinDPState *dp = palloc0_object(LinDPState);
	int			n = g->nnodes;

	dp->root = root;
	dp->g = g;
	dp->n = n;
	dp->order = palloc_array(int, n);
	dp->pos = palloc_array(int, n);
	dp->T = palloc0_array(RelOptInfo *, n * n);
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

	dp->adaptive = adaptive;

	if (adaptive)
	{
		dp->ospans = palloc_array(LinDPEdgeSpan, dp->nspans);
		dp->edges_from = palloc_array(int, n);
		dp->next_edge = palloc_array(int, dp->nspans);
		dp->wide = palloc_array(int, dp->nspans);
		dp->firstEdge = lindp_fflt_create(n);
		dp->firstValid = lindp_fflt_create(n);
		dp->connected = palloc_array(int, n * n);
		dp->nconnected = palloc0_array(int, n);
		dp->connected_rev = palloc_array(int, n * n);
		dp->nconnected_rev = palloc0_array(int, n);
	}
	else
		dp->v = palloc0_array(char, n * n);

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
			if (v != NULL)
				V(i, j) = LINDP_NOT_COMPUTED;
		}
	}
}

/*
 * lindp_dp_begin_row
 *		Start computing the row i of the DP table, and return the memory
 *		context to switch back to once the row is computed.
 *
 * In an isolated state, the join relations for each row are built in a
 * separate memory context, so that the row can be discarded separately.
 */
static MemoryContext
lindp_dp_begin_row(LinDPState *dp, int i)
{
	if (dp->context == NULL)
		return CurrentMemoryContext;

	dp->rowstart[i] = list_length(dp->root->join_rel_list);
	dp->rowcxt[i] = AllocSetContextCreate(dp->context,
										  "LinDP++ row",
										  ALLOCSET_DEFAULT_SIZES);

	return MemoryContextSwitchTo(dp->rowcxt[i]);
}

/*
 * lindp_bottom_up
 *		Compute the rows p − 1 ... 0 of the DP table (paper [3]: bottomUp,
 *		Figure 9).
 *
 * This is the DP from Figure 6 in [1] (see linearized_dp), but with the
 * loops reordered as in Figure 9 in [3], so that we determine whether L can
 * join with R (paper [3]: linked(i, k, j)) only once for each range [i, j],
 * instead of once for each split of the range:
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
 * make_join_rel may reject a split (see linearized_dp), so whether a range
 * has a join tree is determined by T[i, j].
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
 * pair of inputs) are the same as with the loop order of Figure 6.  A cell
 * T[i, j] is complete at the beginning of the iteration for k = j (or at the
 * end of the row).
 */
static void
lindp_bottom_up(LinDPState *dp, int p)
{
	PlannerInfo *root = dp->root;
	int			n = dp->n;
	RelOptInfo **T = dp->T;
	char	   *v = dp->v;
	LinDPEdgeSpan *spans = dp->spans;
	int			nspans = dp->nspans;

	for (int i = p - 1; i >= 0; i--)
	{
		MemoryContext oldcxt = lindp_dp_begin_row(dp, i);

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

		MemoryContextSwitchTo(oldcxt);
	}
}

/*
 * lindp_orient_edges
 *		Prepare the edges for finding the valid ranges of the linearization.
 *
 * An edge can link two adjacent ranges only if all positions of one side
 * precede all positions of the other side.  The span of such an edge is
 * oriented to have the earlier side on the left.  The edges with a single
 * position on the later side are grouped by the first position of the
 * earlier side, the other (wide) edges are collected in an array.
 */
static void
lindp_orient_edges(LinDPState *dp)
{
	for (int i = 0; i < dp->n; i++)
		dp->edges_from[i] = -1;

	dp->nwide = 0;

	for (int e = 0; e < dp->nspans; e++)
	{
		LinDPEdgeSpan *span = &dp->spans[e];
		LinDPEdgeSpan *ospan = &dp->ospans[e];

		/* both sides of an edge are non-empty */
		Assert(span->left_max >= 0 && span->right_max >= 0);

		if (span->left_max < span->right_min)
			*ospan = *span;
		else if (span->right_max < span->left_min)
		{
			ospan->left_min = span->right_min;
			ospan->left_max = span->right_max;
			ospan->right_min = span->left_min;
			ospan->right_max = span->left_max;
		}
		else
			continue;

		if (ospan->right_min == ospan->right_max)
		{
			dp->next_edge[e] = dp->edges_from[ospan->left_min];
			dp->edges_from[ospan->left_min] = e;
		}
		else
			dp->wide[dp->nwide++] = e;
	}
}

/*
 * lindp_add_edges_from
 *		Add the edges with the earlier side starting at position i to
 *		firstEdge (paper [3]: firstEdge[j] = i for each edge (i, j)).
 */
static void
lindp_add_edges_from(LinDPState *dp, int i)
{
	for (int e = dp->edges_from[i]; e >= 0; e = dp->next_edge[e])
	{
		LinDPEdgeSpan *ospan = &dp->ospans[e];

		lindp_fflt_reduce(dp->firstEdge, ospan->right_min, ospan->left_max);
	}
}

/*
 * lindp_first_linked
 *		Return the smallest j′ such that the ranges [i, j] and [j + 1, j′]
 *		are linked, or n if there is no such j′ (paper [3]:
 *		firstEdge.query(j + 1, j)).
 *
 * firstEdge has the edges with a single position on the later side, with
 * the earlier side starting at i or later.  The wide edges are checked one
 * by one.
 */
static int
lindp_first_linked(LinDPState *dp, int i, int j)
{
	int			result = lindp_fflt_query(dp->firstEdge, j + 1, j);

	for (int w = 0; w < dp->nwide; w++)
	{
		LinDPEdgeSpan *ospan = &dp->ospans[dp->wide[w]];

		if (ospan->left_min >= i && ospan->left_max <= j &&
			ospan->right_min > j)
			result = Min(result, ospan->right_max);
	}

	/* the ranges are linked for all j′ >= result, and only for those */
	Assert(result == dp->n ||
		   lindp_linked(dp->spans, dp->nspans, i, j, result));
	Assert(result == j + 1 ||
		   !lindp_linked(dp->spans, dp->nspans, i, j, result - 1));

	return result;
}

/*
 * lindp_reset_valid_ranges
 *		Forget the valid ranges starting before position p, and set
 *		firstValid and firstEdge to the state after computing the row p of
 *		the DP table (paper [3], Sec. 4.6).
 *
 * The starts before p are removed from the end of connected_rev (they are
 * the smallest ones).  Each start is removed at most once, so the cost is
 * proportional to the number of valid ranges discarded.  And firstEdge is
 * built again from the edges with the earlier side starting at p or later.
 */
static void
lindp_reset_valid_ranges(LinDPState *dp, int p)
{
	int			n = dp->n;
	int		   *connected_rev = dp->connected_rev;

	for (int j = 0; j < n; j++)
	{
		if (j < p)
		{
			/* a range ending before p starts before p too */
			dp->nconnected[j] = 0;
			dp->nconnected_rev[j] = 0;
			lindp_fflt_set(dp->firstValid, j, j);
		}
		else if (lindp_fflt_get(dp->firstValid, j) < p)
		{
			/* the starts are descending, and [j, j] is the first one */
			while (CONNECTED_REV(j, dp->nconnected_rev[j] - 1) < p)
				dp->nconnected_rev[j]--;

			Assert(dp->nconnected_rev[j] > 0);
			lindp_fflt_set(dp->firstValid, j,
						   CONNECTED_REV(j, dp->nconnected_rev[j] - 1));
		}
	}

	lindp_fflt_reset(dp->firstEdge);

	for (int i = p; i < n; i++)
		lindp_add_edges_from(dp, i);
}

/*
 * lindp_produce_valid_range_pairs
 *		Compute the rows p − 1 ... 0 of the DP table, considering only the
 *		valid ranges (paper [3]: produceValidRangePairs, Figure 11).
 *
 * A range [i, j] is valid if i = j, or if it can be split into two valid
 * ranges [i, k] and [k + 1, j] linked by an edge.  Only valid ranges may
 * have a join tree, and for sparse query graphs most ranges are not valid
 * (e.g. a star query has only O(|V|) valid ranges), but lindp_bottom_up
 * still considers all O(|V|^3) splits of all the ranges.
 *
 * This enumerates the valid ranges [i, j] starting at each position i
 * directly, in the order of j.  If [i, j] is valid, the next valid range
 * [i, j′] is the one with the smallest j′ > j such that (Lemmas 3 and 4 in
 * [3]):
 *
 *	(a) [i, j] and [j + 1, j′] are linked, and
 *	(b) [k, j′] is valid for some k ∈ [i + 1, j + 1].
 *
 * For each position j, firstEdge[j] is the smallest k >= i with an edge
 * between k and j, and firstValid[j] is the smallest k > i such that [k, j]
 * is valid (or i, once [i, j] was found valid).  So the smallest j′
 * satisfying (a) is the first position after j with firstEdge <= j, and the
 * smallest j″ >= j′ satisfying (b) is the first position at or after j′
 * with firstValid <= j + 1.  The FFLT structure finds those in O(log |V|):
 *
 *		for i = |V| − 1 ... 0
 *			for each edge (i, j) with j > i
 *				firstEdge[j] = i
 *			j = i
 *			while j < |V|
 *				// [i, j] is valid
 *				firstValid[j] = i
 *				connected[i].append(j)
 *				j′ = firstEdge.query(j + 1, j)
 *				for each j″ in connected[j + 1] with j″ >= j′
 *					// [i, j] and [j + 1, j″] are linked valid ranges
 *					P = T[i, j] join T[j + 1, j″]
 *					if C(P) < C(T[i, j″])
 *						T[i, j″] = P
 *				j = firstValid.query(j′, j + 1)
 *
 * (Figure 11 has i = |V| − 1 ... 1, which is a typo, should include i = 0.)
 * This considers the same joins as lindp_bottom_up, in the same order: the
 * splits of each range are considered in the order of the split position j.
 * The join relations that were built are a subset of the valid ranges
 * (make_join_rel may reject a join), and a valid range [i, j] is complete
 * when it's found.
 *
 * The paper assumes simple edges, but the lemmas hold for hyperedges too,
 * because they only depend on linked being monotonic (if [i, k] and
 * [k + 1, j] are linked, so are any two ranges containing them, with the
 * same split), which holds with linked as defined in lindp_linked.  An
 * edge (U, W) links ranges [i, k] and [k + 1, j] if i <= min(U),
 * max(U) <= k < min(W) and max(W) <= j (with U being the earlier side).
 * So the edge is added to firstEdge in row min(U), as an edge from max(U)
 * to max(W), which is exact if W is a single position (the query considers
 * only positions after k).  The remaining (wide) edges are checked by
 * lindp_first_linked one by one.  This handling of hyperedges is specific
 * to this implementation.
 */
static void
lindp_produce_valid_range_pairs(LinDPState *dp, int p)
{
	PlannerInfo *root = dp->root;
	int			n = dp->n;
	RelOptInfo **T = dp->T;
	int		   *connected = dp->connected;
	int		   *connected_rev = dp->connected_rev;

	lindp_orient_edges(dp);
	lindp_reset_valid_ranges(dp, p);

	for (int i = p - 1; i >= 0; i--)
	{
		MemoryContext oldcxt = lindp_dp_begin_row(dp, i);
		int			j = i;

		lindp_add_edges_from(dp, i);

		while (j < n)
		{
			RelOptInfo *L = CELL(i, j);
			int			jp;

			CHECK_FOR_INTERRUPTS();

			/* [i, j] is valid */
			lindp_fflt_reduce(dp->firstValid, j, i);
			CONNECTED(i, dp->nconnected[i]++) = j;
			CONNECTED_REV(j, dp->nconnected_rev[j]++) = i;

			/* all splits of [i, j] were considered */
			if (j > i && L != NULL)
				lindp_finalize_rel(root, L);

			if (j == n - 1)
				break;

			/* the first range [j + 1, jp] linked with [i, j] */
			jp = lindp_first_linked(dp, i, j);
			if (jp == n)
				break;

			/* join L with the valid ranges [j + 1, j2] for j2 >= jp */
			if (L != NULL)
			{
				for (int c = lindp_lower_bound(&CONNECTED(j + 1, 0),
											   dp->nconnected[j + 1], jp);
					 c < dp->nconnected[j + 1]; c++)
				{
					int			j2 = CONNECTED(j + 1, c);
					RelOptInfo *R = CELL(j + 1, j2);
					RelOptInfo *P;

					Assert(lindp_linked(dp->spans, dp->nspans, i, j, j2));

					if (R == NULL)
						continue;

					P = make_join_rel(root, L, R);
					if (P != NULL)
						CELL(i, j2) = P;
				}
			}

			/* the next valid range starting at i */
			j = lindp_fflt_query(dp->firstValid, jp, j + 1);
		}

		MemoryContextSwitchTo(oldcxt);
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
 * but computing the DP table by rows (the ranges [i, j] starting at the same
 * position i), in the order |V| − 1 ... 0, as in [3].  The rows are computed
 * either by lindp_bottom_up (Figure 9 in [3]), considering all the splits of
 * all the ranges, or by lindp_produce_valid_range_pairs (Figure 11 in [3]),
 * considering only the splits of valid ranges into linked valid ranges.
 * Both consider the same joins, in the same order.
 *
 * The cells of the DP table are join relations.  make_join_rel adds the
 * paths joining L and R to the join relation for the range [i, j], and
 * add_path keeps only the cheapest ones, so the cost comparison is implicit.
 * make_join_rel also rejects joins that are not legal (e.g. because of
 * special joins), in which case the cell may remain empty.  A cell T[i, j]
 * is complete once all splits of the range were considered, and that's
 * when we finalize the join relation.
 *
 * Consecutive linearizations often share a suffix, and the rows of the DP
 * table for the positions in the shared suffix depend only on the relations
 * in the suffix.  So when the linearization coincides with the previous one
 * (computed in the same isolated state) starting at position p, the rows
 * p ... n - 1 of the DP table are reused, and only the rows p − 1 ... 0 are
 * discarded and computed again, i.e. the outer loop starts at p − 1 instead
 * of n − 1 (paper [3], Sec. 4.6: linearization transfer).  This includes
 * the auxiliary state for computing the rows, which is reset for the
 * discarded rows only.  Without the transfer (and for the first
 * linearization), p is n.
 *
 * The size estimates and the costs come from the planner, and the cells keep
 * all the useful paths.
 *
 * The pseudo-code in [1] (Fig. 6) has R = T[i + s, i + s − 1], which is a
 * typo for R = T[i + j, i + s − 1].
 */
RelOptInfo *
linearized_dp(LinDPState *dp, int *order, int p)
{
	LinDPGraph *g = dp->g;
	int			n = dp->n;
	RelOptInfo **T = dp->T;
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
		LinDPEdgeSpan *span = &dp->spans[foreach_current_index(lc)];

		lindp_nodes_span(edge->left, dp->pos, &span->left_min,
						 &span->left_max);
		lindp_nodes_span(edge->right, dp->pos, &span->right_min,
						 &span->right_max);
	}

	if (dp->adaptive)
		lindp_produce_valid_range_pairs(dp, p);
	else
		lindp_bottom_up(dp, p);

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

	if (dp->adaptive)
	{
		pfree(dp->ospans);
		pfree(dp->edges_from);
		pfree(dp->next_edge);
		pfree(dp->wide);
		lindp_fflt_free(dp->firstEdge);
		lindp_fflt_free(dp->firstValid);
		pfree(dp->connected);
		pfree(dp->nconnected);
		pfree(dp->connected_rev);
		pfree(dp->nconnected_rev);
	}
	else
		pfree(dp->v);

	pfree(dp->order);
	pfree(dp->pos);
	pfree(dp->T);
	pfree(dp->spans);
	pfree(dp);
}
