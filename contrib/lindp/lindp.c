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
 *	  hypergraphs.  This gives a linearization for each start relation.
 *
 * 3. Run a dynamic programming algorithm, considering only join trees whose
 *	  subtrees cover contiguous ranges of the linearization, and pick the
 *	  best plan over all the linearizations.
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
 * The reordering constraints of non-inner joins are encoded into the query
 * graph using hyperedges, similar to the conflict detection in:
 *
 * [4] Guido Moerkotte, Pit Fender, Marius Eich: On the Correct and Complete
 *	   Enumeration of the Core Search Space.  SIGMOD 2013.
 *
 * Comments point out the places where the code differs from the papers.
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

/* GUC variables */
static bool lindp_enabled = true;
static int	lindp_min_relations = 12;
static int	lindp_max_relations = 100;
int			lindp_seeds = 10;
bool		lindp_crossproducts = true;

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
							"Joins of more relations use the standard join search (or GEQO).",
							&lindp_max_relations,
							100,
							2, INT_MAX,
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

	MarkGUCPrefixReserved("lindp");

	prev_join_search_hook = join_search_hook;
	join_search_hook = lindp_join_search;
}

/*
 * lindp_evaluate
 *		Build the plan for a linearization and return its cost, without
 *		leaving the join relations behind.
 *
 * This isolates the join relations the same way geqo_eval does, so that the
 * relations for different linearizations don't get mixed up (the same join
 * relation may be a cell in DP tables of multiple linearizations).
 *
 * The plans are thrown away, and the plan for the best linearization is built
 * once more.
 */
static void
lindp_evaluate(PlannerInfo *root, LinDPGraph *g, int *order,
			   int *disabled_nodes, Cost *cost)
{
	MemoryContext mycontext;
	MemoryContext oldcxt;
	RelOptInfo *rel;
	int			savelength;
	struct HTAB *savehash;

	mycontext = AllocSetContextCreate(CurrentMemoryContext,
									  "LinDP++ linearization",
									  ALLOCSET_DEFAULT_SIZES);
	oldcxt = MemoryContextSwitchTo(mycontext);

	savelength = list_length(root->join_rel_list);
	savehash = root->join_rel_hash;
	Assert(root->join_rel_level == NULL);

	root->join_rel_hash = NULL;

	rel = linearized_dp(root, g, order);

	*disabled_nodes = rel->cheapest_total_path->disabled_nodes;
	*cost = rel->cheapest_total_path->total_cost;

	root->join_rel_list = list_truncate(root->join_rel_list, savelength);
	root->join_rel_hash = savehash;

	MemoryContextSwitchTo(oldcxt);
	MemoryContextDelete(mycontext);
}

/*
 * lindp_join_search
 *		The join search hook.
 *
 * Use LinDP++ if enabled and the number of relations is in the configured
 * range, otherwise pass the join search to the previous hook, GEQO or the
 * standard join search.  Once LinDP++ is chosen, there's no fallback: it
 * has to produce a plan for any join.
 *
 * This differs from [1], which uses LinDP as a part of an adaptive framework:
 * DPhyp for small queries, DPhyp or LinDP for up to 100 relations (depending
 * on the number of connected subgraphs, counted by countCC), and GOO-DP for
 * larger queries.  [2] suggests iterative DP with LinDP++ as the inner
 * algorithm for queries with more than 100-150 relations.  Here the range of
 * relations is set by lindp.min_relations and lindp.max_relations, and the
 * standard join search (or GEQO) handles the other joins.
 */
static RelOptInfo *
lindp_join_search(PlannerInfo *root, int levels_needed, List *initial_rels)
{
	MemoryContext lindp_context;
	MemoryContext oldcxt;
	struct HTAB *savehash;
	LinDPGraph *g;
	List	   *orders;
	int		   *best_order = NULL;
	int			best_disabled_nodes = INT_MAX;
	Cost		best_cost = DBL_MAX;
	RelOptInfo *result;
	ListCell   *lc;

	if (!lindp_enabled ||
		levels_needed < lindp_min_relations ||
		levels_needed > lindp_max_relations)
	{
		if (prev_join_search_hook)
			return prev_join_search_hook(root, levels_needed, initial_rels);
		else if (enable_geqo && levels_needed >= geqo_threshold)
			return geqo(root, levels_needed, initial_rels);
		else
			return standard_join_search(root, levels_needed, initial_rels);
	}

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
	 * are evaluated in isolation, see lindp_evaluate).
	 */
	savehash = root->join_rel_hash;

	/* Q' = minimal spanning tree of Q */
	g = lindp_build_graph(root, initial_rels);
	lindp_compute_mst(g);

	/* O = IKKBZ(Q') */
	orders = lindp_linearizations(g, lindp_seeds);

	/*
	 * Pick the linearization with the best plan, comparing the disabled nodes
	 * first (as add_path does).  Ties go to the linearization with the lower
	 * IKKBZ cost.
	 */
	if (list_length(orders) == 1)
		best_order = (int *) linitial(orders);
	else
	{
		foreach(lc, orders)
		{
			int		   *order = (int *) lfirst(lc);
			int			disabled_nodes;
			Cost		cost;

			lindp_evaluate(root, g, order, &disabled_nodes, &cost);

			if (best_order == NULL ||
				disabled_nodes < best_disabled_nodes ||
				(disabled_nodes == best_disabled_nodes && cost < best_cost))
			{
				best_order = order;
				best_disabled_nodes = disabled_nodes;
				best_cost = cost;
			}
		}
	}

	/* build the final plan in the planner's memory context */
	MemoryContextSwitchTo(oldcxt);

	root->join_rel_hash = savehash;
	result = linearized_dp(root, g, best_order);

	MemoryContextDelete(lindp_context);

	return result;
}
