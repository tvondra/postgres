/*-------------------------------------------------------------------------
 *
 * lindp.c
 *	  LinDP++ join order search, installed as join_search_hook.
 *
 * LinDP++ constructs bushy join trees for large join queries in polynomial
 * time, by restricting the dynamic programming to a linearized search space:
 *
 * 1. Build the query hypergraph, with edges for join predicates, non-inner
 *	  joins, lateral references and potentially beneficial crossproducts,
 *	  and compute a minimum spanning tree.
 *
 * 2. Linearize the spanning tree using the IKKBZ algorithm, generalized to
 *	  hypergraphs.  This gives a linearization for each start relation (if
 *	  the spanning tree has simple edges only, the linearizations are derived
 *	  from each other by re-rooting the precedence graph).
 *
 * 3. Run a dynamic programming algorithm, considering only join trees whose
 *	  subtrees cover contiguous ranges of the linearization, and pick the
 *	  best plan over all the linearizations.  Linearizations sharing a
 *	  suffix share the part of the DP state for the suffix.
 *
 * Joins of more than lindp.max_relations relations are planned using
 * iterative DP instead, unless lindp.idp is off (see lindp_idp.c): a join
 * tree is built greedily, and its subtrees of up to lindp.max_relations
 * relations are then improved by LinDP++, until the optimization budget is
 * exhausted.
 *
 * The algorithm is described in these papers:
 *
 * [1] Thomas Neumann, Bernhard Radke: Adaptive Optimization of Very Large
 *	   Join Queries.  SIGMOD 2018.
 *
 * [2] Bernhard Radke, Thomas Neumann: LinDP++: Generalizing Linearized DP to
 *	   Crossproducts and Non-Inner Joins.  BTW 2019.
 *
 * [3] Altan Birler, Mihail Stoian, Thomas Neumann: Optimizing Linearized
 *	   Join Enumeration by Adapting to the Query Structure.  BTW 2025.
 *
 * [1] and [2] assume the reordering constraints of non-inner joins to be
 * encoded into the query graph as described in:
 *
 * [4] Guido Moerkotte, Pit Fender, Marius Eich: On the Correct and Complete
 *	   Enumeration of the Core Search Space.  SIGMOD 2013.
 *
 * We take the constraints from the planner instead (the minimal sides of the
 * special joins, and join_is_legal), and fold them into the hyperedges using
 * the rule simplification of [4] (see lindp_graph.c).
 *
 *
 * Copyright (c) 2026, PostgreSQL Global Development Group
 *
 * contrib/lindp/lindp.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <float.h>
#include <limits.h>

#include "common/int.h"
#include "fmgr.h"
#include "lindp.h"
#include "optimizer/geqo.h"
#include "optimizer/paths.h"
#include "utils/guc.h"
#include "utils/memutils.h"

PG_MODULE_MAGIC_EXT(
					.name = "lindp",
					.version = PG_VERSION
);

/* linearization transfer modes (lindp.transfer) */
typedef enum LinDPTransfer
{
	LINDP_TRANSFER_OFF,			/* build each linearization from scratch */
	LINDP_TRANSFER_BASIC,		/* reuse the suffix shared with the previous
								 * linearization */
	LINDP_TRANSFER_SORTED,		/* the same, with linearizations sorted to
								 * maximize the shared suffixes */
} LinDPTransfer;

static const struct config_enum_entry lindp_transfer_options[] = {
	{"off", LINDP_TRANSFER_OFF, false},
	{"basic", LINDP_TRANSFER_BASIC, false},
	{"sorted", LINDP_TRANSFER_SORTED, false},
	{NULL, 0, false}
};

/* GUC variables */
static bool lindp_enabled = true;
static int	lindp_min_relations = 12;
static int	lindp_max_relations = 100;
static bool lindp_idp = true;
static int	lindp_idp_budget = 10000;
static int	lindp_transfer = LINDP_TRANSFER_SORTED;
static bool lindp_adaptive_dp = true;
static bool lindp_rerooting = true;
int			lindp_seeds = 10;
bool		lindp_crossproducts = true;
int			lindp_max_param_paths = 16;

/* a linearization to build the plan for */
typedef struct LinDPCandidate
{
	int		   *order;			/* the linearization */
	int			rank;			/* position in the IKKBZ order */
} LinDPCandidate;

static join_search_hook_type prev_join_search_hook = NULL;

static RelOptInfo *lindp_join_search(PlannerInfo *root, int levels_needed,
									 List *initial_rels);

void
_PG_init(void)
{
	DefineCustomBoolVariable("lindp.enabled",
							 "Enables the LinDP++ join search.",
							 NULL,
							 &lindp_enabled,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomIntVariable("lindp.min_relations",
							"Minimum number of relations for LinDP++ to be used.",
							"Joins of fewer relations use the standard join search (or GEQO).",
							&lindp_min_relations,
							12,
							2, INT_MAX,
							PGC_USERSET,
							0,
							NULL, NULL, NULL);

	DefineCustomIntVariable("lindp.max_relations",
							"Maximum number of relations for LinDP++ to be used.",
							"Joins of more relations use iterative DP with LinDP++ as the inner "
							"algorithm (see lindp.idp), or the standard join search (or GEQO) "
							"if that is disabled.",
							&lindp_max_relations,
							100,
							2, INT_MAX,
							PGC_USERSET,
							0,
							NULL, NULL, NULL);

	DefineCustomBoolVariable("lindp.idp",
							 "Enables iterative DP for joins too large for LinDP++.",
							 "Joins of more than lindp.max_relations relations are planned by "
							 "building a join tree greedily, and improving its subtrees of up to "
							 "lindp.max_relations relations using LinDP++.  If disabled, such "
							 "joins use the standard join search (or GEQO).",
							 &lindp_idp,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomIntVariable("lindp.idp_budget",
							"Sets the optimization budget of the iterative DP.",
							"Improving a subtree of N relations using LinDP++ consumes N*N of "
							"the budget.  Zero means the greedy join tree is used as is.",
							&lindp_idp_budget,
							10000,
							0, INT_MAX,
							PGC_USERSET,
							0,
							NULL, NULL, NULL);

	DefineCustomIntVariable("lindp.seeds",
							"Number of seed relations tried as IKKBZ roots.",
							"Every relation is used as the start relation of an IKKBZ linearization, "
							"and the plans are built for the given number of linearizations with the "
							"lowest IKKBZ cost.  Zero means all linearizations.",
							&lindp_seeds,
							10,
							0, INT_MAX,
							PGC_USERSET,
							0,
							NULL, NULL, NULL);

	DefineCustomBoolVariable("lindp.crossproducts",
							 "Enables crossproducts considered beneficial by LinDP++.",
							 "Adds a crossproduct edge between two relations joined to the same "
							 "relation, if the crossproduct is estimated to be smaller than both "
							 "joins.",
							 &lindp_crossproducts,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomEnumVariable("lindp.transfer",
							 "Sets the linearization transfer mode of LinDP++.",
							 "With \"basic\", the plans for the relations at the end of a "
							 "linearization are reused for the next linearization, if it ends "
							 "with the same relations.  With \"sorted\", the linearizations are "
							 "also sorted to make the shared ends as long as possible.",
							 &lindp_transfer,
							 LINDP_TRANSFER_SORTED,
							 lindp_transfer_options,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomBoolVariable("lindp.adaptive_dp",
							 "Enables the adaptive dynamic programming of LinDP++.",
							 "Considers only the ranges of a linearization with a connected "
							 "query graph, instead of all the ranges.",
							 &lindp_adaptive_dp,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomBoolVariable("lindp.rerooting",
							 "Enables re-rooting of the IKKBZ precedence graph in LinDP++.",
							 "Derives the IKKBZ linearization for a start relation from the "
							 "linearization for a neighbor, by rotating the edge between them, "
							 "instead of computing it from scratch.  Applies only to spanning "
							 "trees with simple edges, and produces the same linearizations.",
							 &lindp_rerooting,
							 true,
							 PGC_USERSET,
							 0,
							 NULL, NULL, NULL);

	DefineCustomIntVariable("lindp.max_param_paths",
							"Maximum number of parameterized paths kept for a join relation.",
							"LinDP++ keeps the given number of parameterized paths of each join "
							"relation it builds, preferring the paths with the fewest required "
							"outer relations, in addition to the paths parameterized only by the "
							"relation's lateral references.  -1 means no limit.",
							&lindp_max_param_paths,
							16,
							-1, INT_MAX,
							PGC_USERSET,
							0,
							NULL, NULL, NULL);

	MarkGUCPrefixReserved("lindp");

	prev_join_search_hook = join_search_hook;
	join_search_hook = lindp_join_search;
}

/*
 * lindp_compare_suffixes
 *		Compare two linearizations lexicographically on the reversed orders
 *		(qsort_arg comparator, the argument is the number of relations).
 */
static int
lindp_compare_suffixes(const void *a, const void *b, void *arg)
{
	const LinDPCandidate *ca = (const LinDPCandidate *) a;
	const LinDPCandidate *cb = (const LinDPCandidate *) b;
	int			n = *(int *) arg;

	for (int i = n - 1; i >= 0; i--)
	{
		if (ca->order[i] != cb->order[i])
			return pg_cmp_s32(ca->order[i], cb->order[i]);
	}

	return 0;
}

/*
 * lindp_best_linearization
 *		Build the plan for each linearization, and return the linearization
 *		with the best plan.
 *
 * The plans are built in an isolated DP state, and discarded before
 * returning, so that the join relations for different linearizations don't
 * get mixed up (the same join relation may be a cell in DP tables of
 * multiple linearizations).  This is the same isolation geqo_eval does for
 * each join order.  The caller has to build the plan for the returned
 * linearization again.
 *
 * With the linearization transfer (paper [3], Sec. 4.6), the DP state of a
 * linearization is reused for the next one: the rows of the DP table for
 * the suffix shared with the previous linearization are not computed again
 * (see linearized_dp).  With lindp.transfer = basic, the linearizations are
 * processed in the IKKBZ order (by the cost of the left-deep plan), with
 * lindp.transfer = sorted they are sorted lexicographically on the reversed
 * orders, which maximizes the shared suffixes of consecutive linearizations
 * (paper [3]: optimal transfer order)).
 *
 * The order of the linearizations does not affect the result: plans with
 * the same cost are ordered by the IKKBZ order of their linearizations, so
 * the result is always the first linearization (in the IKKBZ order) with
 * the cheapest plan.
 */
static int *
lindp_best_linearization(PlannerInfo *root, LinDPGraph *g, List *orders)
{
	int			n = g->nnodes;
	int			ncandidates = list_length(orders);
	LinDPCandidate *candidates = palloc_array(LinDPCandidate, ncandidates);
	LinDPCandidate *best = NULL;
	int			best_disabled_nodes = INT_MAX;
	Cost		best_cost = DBL_MAX;
	int		   *prev = NULL;
	LinDPState *dp;
	ListCell   *lc;

	foreach(lc, orders)
	{
		LinDPCandidate *candidate = &candidates[foreach_current_index(lc)];

		candidate->order = (int *) lfirst(lc);
		candidate->rank = foreach_current_index(lc);
	}

	if (lindp_transfer == LINDP_TRANSFER_SORTED)
		qsort_arg(candidates, ncandidates, sizeof(LinDPCandidate),
				  lindp_compare_suffixes, &n);

	dp = lindp_dp_create(root, g, true, lindp_adaptive_dp);

	for (int c = 0; c < ncandidates; c++)
	{
		LinDPCandidate *candidate = &candidates[c];
		int		   *order = candidate->order;
		int			p = n;
		RelOptInfo *rel;
		Path	   *path;

		/* the position starting from which the linearizations coincide */
		if (prev != NULL && lindp_transfer != LINDP_TRANSFER_OFF)
		{
			while (p > 0 && order[p - 1] == prev[p - 1])
				p--;
		}

		rel = linearized_dp(dp, order, p);
		path = rel->cheapest_total_path;

		elog(DEBUG2, "LinDP++ linearization %d: cost %g (%d disabled nodes), %d of %d rows reused",
			 candidate->rank, path->total_cost, path->disabled_nodes,
			 n - p, n);

		if (best == NULL ||
			path->disabled_nodes < best_disabled_nodes ||
			(path->disabled_nodes == best_disabled_nodes &&
			 (path->total_cost < best_cost ||
			  (path->total_cost == best_cost &&
			   candidate->rank < best->rank))))
		{
			best = candidate;
			best_disabled_nodes = path->disabled_nodes;
			best_cost = path->total_cost;
		}

		prev = order;
	}

	lindp_dp_destroy(dp);

	return best->order;
}

/*
 * lindp_search
 *		Build the join tree for a list of relations using LinDP++.
 *
 * This is also the inner algorithm of the iterative DP (see goo_dp), which
 * calls it for subsets of the initial rels (or join relations built by
 * previous calls), regardless of lindp.min_relations.
 */
static RelOptInfo *
lindp_search(PlannerInfo *root, List *rels)
{
	MemoryContext lindp_context;
	MemoryContext oldcxt;
	struct HTAB *savehash;
	LinDPGraph *g;
	List	   *orders;
	int		   *best_order;
	LinDPState *dp;
	RelOptInfo *result;

	lindp_context = AllocSetContextCreate(CurrentMemoryContext,
										  "LinDP++",
										  ALLOCSET_DEFAULT_SIZES);
	oldcxt = MemoryContextSwitchTo(lindp_context);

	/*
	 * Building the query graph may look up join relations (e.g. estimating
	 * the selectivity of a clause with an expression on multiple relations),
	 * and find_join_rel builds join_rel_hash in the current memory context
	 * once join_rel_list gets long enough.  That would leave a dangling
	 * pointer once the temporary memory context is deleted, so remember the
	 * original hash table (if any), and put it back before building the final
	 * plan (a new one gets built in the planner's context, if needed). Until
	 * then no join relations are added to join_rel_list (the linearizations
	 * are evaluated in isolation, see lindp_dp_create).
	 */
	savehash = root->join_rel_hash;

	/* Q' = minimal spanning tree of Q */
	g = lindp_build_graph(root, rels);
	lindp_compute_mst(g);

	/* O = IKKBZ(Q') */
	orders = lindp_linearizations(g, lindp_seeds, lindp_rerooting);

	/* pick the linearization with the best plan */
	if (list_length(orders) == 1)
		best_order = (int *) linitial(orders);
	else
		best_order = lindp_best_linearization(root, g, orders);

	/* build the final plan in the planner's memory context */
	root->join_rel_hash = savehash;
	dp = lindp_dp_create(root, g, false, lindp_adaptive_dp);

	MemoryContextSwitchTo(oldcxt);

	result = linearized_dp(dp, best_order, g->nnodes);

	lindp_dp_destroy(dp);
	MemoryContextDelete(lindp_context);

	return result;
}

/*
 * lindp_join_search
 *		The join search hook.
 *
 * Use LinDP++ if enabled and the number of relations is in the configured
 * range, and iterative DP with LinDP++ as the inner algorithm (GOO-DP, see
 * goo_dp) for joins of more than lindp.max_relations relations.  Otherwise
 * pass the join search to the previous hook, GEQO or the standard join
 * search.  Once LinDP++ is chosen, there's no fallback: it has to produce a
 * plan for any join.
 *
 * This differs from [1], which uses LinDP as a part of an adaptive framework:
 * DPhyp for small queries, DPhyp or LinDP for up to 100 relations (depending
 * on the number of connected subgraphs, counted by countCC), and GOO-DP for
 * larger queries.  Here the smaller joins are handled by the standard join
 * search (or GEQO), and the limits are set by lindp.min_relations and
 * lindp.max_relations.  [1] uses DPhyp as the inner algorithm of GOO-DP for
 * queries with hyperedges (with k = 10), as linearizedDP did not support
 * hypergraphs, while here the inner algorithm is always LinDP++, as [2]
 * suggests.
 */
static RelOptInfo *
lindp_join_search(PlannerInfo *root, int levels_needed, List *initial_rels)
{
	if (!lindp_enabled ||
		levels_needed < lindp_min_relations ||
		(levels_needed > lindp_max_relations && !lindp_idp))
	{
		if (prev_join_search_hook)
			return prev_join_search_hook(root, levels_needed, initial_rels);
		else if (enable_geqo && levels_needed >= geqo_threshold)
			return geqo(root, levels_needed, initial_rels);
		else
			return standard_join_search(root, levels_needed, initial_rels);
	}

	if (levels_needed > lindp_max_relations)
		return goo_dp(root, initial_rels, lindp_search, lindp_max_relations,
					  lindp_idp_budget);

	return lindp_search(root, initial_rels);
}
