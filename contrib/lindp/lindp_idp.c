/*-------------------------------------------------------------------------
 *
 * lindp_idp.c
 *	  Iterative DP with LinDP++ as the inner algorithm (GOO-DP).
 *
 * The DP phase of LinDP++ takes O(n^3) time for each linearization, which
 * gets too expensive for joins of more than 100 or 150 relations.  For such
 * joins, [2] (Sec. 3.3) suggests to fall back to iterative DP (Kossmann,
 * Stocker: Iterative Dynamic Programming: A New Class of Query Optimization
 * Algorithms, TODS 2000), using LinDP++ as the inner algorithm, as discussed
 * in [1] (Sec. 4.3).  The idea is to construct a bushy join tree using a
 * greedy heuristic first, and then improve it by running a DP algorithm on
 * its subtrees of up to k relations, until the optimization budget is
 * exhausted (Figure 7 in [1]):
 *
 *		GOO-DP(Q = (V, E), dp, k, budget)
 *			// construct a bushy plan using GOO
 *			T = V
 *			while |T| > 1
 *				(L, R) = argmin L, R ∈ T, L can join R |L ⋈ R|
 *				T = T \ {L, R} ∪ {L ⋈ R}
 *			T = pick the single element of T
 *			// run dp on problems up to size k
 *			while budget > 0
 *				pick T′ ∈ T such that size of T′ ≤ k ∧
 *					size of T′.parent > k ∧ C(T′) is maximal
 *				replace T′ with dp(T′).  Consider new T′ as base relation.
 *				reduce budget by DP table size from last dp call
 *			return T
 *
 * The greedy phase is the greedy operator ordering (GOO, Fegaras: A New
 * Heuristic for Optimizing Large Queries, DEXA 1998).  The DP phase can't
 * move a relation out of the subtree it is optimizing, but the subtrees grow
 * towards the root, as each optimized subtree becomes a base relation of the
 * larger subtrees.  With the linearized DP as the inner algorithm, k can be
 * much larger than with an exponential DP algorithm, so the relations can
 * move much further than in the original iterative DP.
 *
 * [1] uses GOO-DP(Q, linearizedDP, 100, 10000) for queries of more than 100
 * relations, unless the query graph has hyperedges.  For those it uses
 * GOO-DP(Q, DPhyp, 10, 10000), because linearizedDP did not support
 * hypergraphs.  LinDP++ removed that limitation, so here the inner algorithm
 * is always LinDP++, k is lindp.max_relations (100 by default) and the
 * budget is lindp.idp_budget (10000 by default).
 *
 * Copyright (c) 2026, PostgreSQL Global Development Group
 *
 * contrib/lindp/lindp_idp.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "common/int.h"
#include "lindp.h"
#include "miscadmin.h"
#include "optimizer/optimizer.h"
#include "optimizer/paths.h"
#include "utils/memutils.h"

/*
 * A node of the join tree T.  The leaves are the initial rels (nodes 0 ...
 * n − 1, in the order of initial_rels), and the inner nodes are the joins,
 * in the order GOO performs them (nodes n ... 2n − 2).  So the children of a
 * node always precede it, and the last node is the root.  A subtree replaced
 * by the plan built by the inner algorithm becomes a leaf, and its nodes
 * become unreachable from the root.
 */
typedef struct LinDPTreeNode
{
	int			left;			/* children, -1 for a leaf */
	int			right;
	int			parent;			/* -1 for the root */
	int			size;			/* number of leaves (base relations) */
	int			first;			/* first initial rel in the subtree */
	double		rows;			/* estimated cardinality */
	int			disabled_nodes; /* C(T), of the cheapest total path */
	Cost		cost;
	RelOptInfo *rel;			/* the relation (leaves, and realized nodes) */
} LinDPTreeNode;

/* the join tree T */
typedef struct LinDPTree
{
	PlannerInfo *root;
	int			nrels;			/* number of initial rels */
	int			nnodes;			/* number of nodes */
	LinDPTreeNode *nodes;
} LinDPTree;

/*
 * A pair of join trees connected by edges of the query graph (in GOO).  The
 * pair is linked if an edge has one side in each of the trees.
 */
typedef struct LinDPGooPair
{
	int			a;				/* the join trees (tree nodes), a < b */
	int			b;
	int			edge;			/* first edge between the trees */
	Selectivity selectivity;	/* of all the edges between the trees */
	bool		linked;			/* L can join R */
	JoinType	jointype;		/* type of the special join linking them */
	int			outer;			/* the tree with its left-hand side */
	double		rows;			/* |L ⋈ R| */
} LinDPGooPair;

/*
 * goo_tree_of
 *		The join tree containing all the given nodes of the query graph, or
 *		-1 if they are in different join trees.
 */
static int
goo_tree_of(int *tree, Bitmapset *nodes)
{
	int			result = -1;
	int			i = -1;

	while ((i = bms_next_member(nodes, i)) >= 0)
	{
		if (result >= 0 && tree[i] != result)
			return -1;

		result = tree[i];
	}

	return result;
}

/*
 * goo_two_trees
 *		If the nodes of an edge are in exactly two join trees, return them
 *		in *a and *b.
 */
static bool
goo_two_trees(int *tree, LinDPEdge *edge, int *a, int *b)
{
	Bitmapset  *sides[2] = {edge->left, edge->right};

	*a = *b = -1;

	for (int s = 0; s < 2; s++)
	{
		int			i = -1;

		while ((i = bms_next_member(sides[s], i)) >= 0)
		{
			if (tree[i] == *a || tree[i] == *b)
				continue;

			if (*a < 0)
				*a = tree[i];
			else if (*b < 0)
				*b = tree[i];
			else
				return false;
		}
	}

	return (*b >= 0);
}

static int
goo_compare_trees(const void *a, const void *b)
{
	const LinDPGooPair *pa = (const LinDPGooPair *) a;
	const LinDPGooPair *pb = (const LinDPGooPair *) b;

	if (pa->a != pb->a)
		return pg_cmp_s32(pa->a, pb->a);
	if (pa->b != pb->b)
		return pg_cmp_s32(pa->b, pb->b);

	return pg_cmp_s32(pa->edge, pb->edge);
}

static int
goo_compare_rows(const void *a, const void *b)
{
	const LinDPGooPair *pa = (const LinDPGooPair *) a;
	const LinDPGooPair *pb = (const LinDPGooPair *) b;

	if (pa->rows != pb->rows)
		return (pa->rows < pb->rows) ? -1 : 1;

	return goo_compare_trees(a, b);
}

/*
 * goo_estimate
 *		Estimate the size of the join of a pair of join trees (paper [1]:
 *		|L ⋈ R|).
 *
 * The estimate is computed from the estimated sizes of the trees and the
 * selectivities of the edges between them (the same selectivities IKKBZ
 * uses, except that each equivalence class counts only once, see
 * goo_edge_selectivity), and adjusted for the type of the special join
 * linking the trees, the same way calc_joinrel_size_estimate does it.  For
 * inner joins with equality clauses, this is usually the estimate the
 * planner then computes for the join relation (but the planner may pick a
 * different clause of an equivalence class, with a different selectivity).
 *
 * This differs from [1], which estimates the sizes from the cardinalities
 * of the relations and the selectivities of the edges (Sec. 5.2), using
 * only the edges of a minimum spanning tree for cyclic results.  Here, the
 * sizes of the join trees are the planner's estimates.  The planner would
 * estimate the size when building the join relation, but building the join
 * relations for all the pairs would be too expensive.
 */
static double
goo_estimate(LinDPTree *t, LinDPGooPair *pair)
{
	int			inner = (pair->outer == pair->a) ? pair->b : pair->a;
	double		outer_rows = t->nodes[pair->outer].rows;
	double		inner_rows = t->nodes[inner].rows;
	double		rows = outer_rows * inner_rows * pair->selectivity;

	switch (pair->jointype)
	{
		case JOIN_LEFT:
			rows = Max(rows, outer_rows);
			break;
		case JOIN_FULL:
			rows = Max(rows, Max(outer_rows, inner_rows));
			break;
		case JOIN_SEMI:
			rows = Min(rows, outer_rows);
			break;
		case JOIN_ANTI:
			rows = outer_rows - Min(rows, outer_rows);
			break;
		default:
			break;
	}

	return clamp_row_est(rows);
}

/*
 * goo_edge_selectivity
 *		Selectivity of the clauses of an edge between two join trees,
 *		ignoring the clauses derived from the equivalence classes in *ecs.
 *
 * The edges between two join trees may have clauses derived from the same
 * equivalence class.  With a = b = c, when a and b are in one tree and c is
 * in the other, the edges (a, c) and (b, c) have the clauses a = c and
 * b = c, but the join of the trees applies only one of them (a = b holds in
 * the first tree already).  So only the first clause of each class counts,
 * and the classes of the counted clauses are added to *ecs.  Without such
 * clauses, the result is the selectivity of the edge.
 */
static Selectivity
goo_edge_selectivity(PlannerInfo *root, LinDPEdge *edge, List **ecs,
					 SpecialJoinInfo *sjinfo)
{
	Selectivity selectivity = 1.0;
	bool		redundant = false;
	ListCell   *lc;

	foreach(lc, edge->clauses)
	{
		RestrictInfo *rinfo = lfirst_node(RestrictInfo, lc);

		if (rinfo->parent_ec != NULL &&
			list_member_ptr(*ecs, rinfo->parent_ec))
			redundant = true;
	}

	foreach(lc, edge->clauses)
	{
		RestrictInfo *rinfo = lfirst_node(RestrictInfo, lc);

		if (rinfo->parent_ec != NULL)
		{
			if (list_member_ptr(*ecs, rinfo->parent_ec))
				continue;

			*ecs = lappend(*ecs, rinfo->parent_ec);
		}

		if (redundant)
			selectivity *= clause_selectivity(root, (Node *) rinfo, 0,
											  JOIN_INNER, sjinfo);
	}

	return redundant ? selectivity : edge->selectivity;
}

/*
 * goo_pairs
 *		Collect the pairs of join trees connected by edges of the query
 *		graph, with the estimated sizes of their joins.
 *
 * An edge with one side in each of two join trees links the trees.  An
 * edge with a side split between the two trees does not link them (just
 * like the DP does not consider such an edge), but its selectivity is
 * included in the estimate, as the join would apply its clauses too.
 * Edges within a join tree are marked as done, and skipped from then on.
 *
 * Returns the number of pairs.
 */
static int
goo_pairs(LinDPTree *t, LinDPGraph *g, RelOptInfo **rels, int *tree,
		  bool *done, LinDPGooPair *pairs)
{
	int			npairs = 0;
	int			nmerged = 0;
	int			nedges = 0;
	List	   *ecs = NIL;
	SpecialJoinInfo sjinfo;
	ListCell   *lc;

	foreach(lc, g->edges)
	{
		LinDPEdge  *edge = (LinDPEdge *) lfirst(lc);
		int			e = foreach_current_index(lc);
		int			u,
					w;
		bool		linked;
		LinDPGooPair *pair;

		if (done[e])
			continue;

		u = goo_tree_of(tree, edge->left);
		w = goo_tree_of(tree, edge->right);

		if (u >= 0 && u == w)
		{
			done[e] = true;
			continue;
		}

		linked = (u >= 0 && w >= 0);

		if (!linked && !goo_two_trees(tree, edge, &u, &w))
			continue;

		pair = &pairs[npairs++];
		pair->a = Min(u, w);
		pair->b = Max(u, w);
		pair->edge = e;
		pair->selectivity = edge->selectivity;
		pair->linked = linked;
		pair->jointype = JOIN_INNER;
		pair->outer = u;

		if (linked && edge->kind == LINDP_EDGE_SPECIAL)
			pair->jointype = edge->jointype;
	}

	/*
	 * Merge the edges between the same join trees.  The equivalence classes
	 * of the first edge are collected only when there's a second one.
	 */
	qsort(pairs, npairs, sizeof(LinDPGooPair), goo_compare_trees);

	for (int i = 0; i < npairs; i++)
	{
		LinDPGooPair *pair = &pairs[i];
		LinDPGooPair *prev = (nmerged > 0) ? &pairs[nmerged - 1] : NULL;
		LinDPEdge  *edge;

		if (prev == NULL || prev->a != pair->a || prev->b != pair->b)
		{
			pairs[nmerged++] = *pair;
			nedges = 1;
			continue;
		}

		if (nedges++ == 1)
		{
			list_free(ecs);
			ecs = NIL;
			init_dummy_sjinfo(&sjinfo, rels[prev->a]->relids,
							  rels[prev->b]->relids);
			(void) goo_edge_selectivity(t->root, lindp_get_edge(g, prev->edge),
										&ecs, &sjinfo);
		}

		edge = lindp_get_edge(g, pair->edge);
		prev->selectivity *= goo_edge_selectivity(t->root, edge, &ecs,
												  &sjinfo);
		prev->linked |= pair->linked;

		if (prev->jointype == JOIN_INNER && pair->jointype != JOIN_INNER)
		{
			prev->jointype = pair->jointype;
			prev->outer = pair->outer;
		}
	}

	list_free(ecs);

	for (int i = 0; i < nmerged; i++)
		pairs[i].rows = goo_estimate(t, &pairs[i]);

	return nmerged;
}

/*
 * goo_join
 *		Add a node for the join of two join trees to T.
 */
static int
goo_join(LinDPTree *t, int a, int b, RelOptInfo *joinrel)
{
	int			m = t->nnodes++;
	LinDPTreeNode *node = &t->nodes[m];
	Path	   *path = joinrel->cheapest_total_path;

	node->left = a;
	node->right = b;
	node->parent = -1;
	node->size = t->nodes[a].size + t->nodes[b].size;
	node->first = Min(t->nodes[a].first, t->nodes[b].first);
	node->rows = joinrel->rows;
	node->disabled_nodes = path->disabled_nodes;
	node->cost = path->total_cost;
	node->rel = NULL;

	t->nodes[a].parent = m;
	t->nodes[b].parent = m;

	return m;
}

static int
goo_compare_tree_rows(const void *a, const void *b, void *arg)
{
	LinDPTree  *t = (LinDPTree *) arg;
	int			ia = *(const int *) a;
	int			ib = *(const int *) b;

	if (t->nodes[ia].rows != t->nodes[ib].rows)
		return (t->nodes[ia].rows < t->nodes[ib].rows) ? -1 : 1;

	return pg_cmp_s32(ia, ib);
}

/*
 * goo_force_join
 *		Join a pair of join trees not linked by an edge, when none of the
 *		linked pairs can be joined.
 *
 * First try the pairs connected by edges with a side split between the
 * trees (from the smallest join), and then all the pairs, starting with the
 * smallest trees.  Returns the join relation, and the trees in *a and *b.
 *
 * This differs from [1], which does not say what to do if no pair of trees
 * can join.  The minimum spanning tree guarantees there is a linked pair,
 * but join_is_legal may reject the joins of all the linked pairs, as it is
 * not aware of the edges (e.g. when one of the trees includes a crossproduct
 * the edges do not allow).  GEQO also forces joins of clumps not linked by
 * join clauses in such cases.
 */
static RelOptInfo *
goo_force_join(LinDPTree *t, RelOptInfo **rels, LinDPGooPair *pairs,
			   int npairs, int *a, int *b)
{
	PlannerInfo *root = t->root;
	int		   *trees = palloc_array(int, t->nnodes);
	int			ntrees = 0;
	RelOptInfo *joinrel = NULL;

	elog(DEBUG1, "LinDP++ GOO: no linked pair of join trees can be joined, forcing a join");

	for (int i = 0; i < npairs && joinrel == NULL; i++)
	{
		if (pairs[i].linked)
			continue;

		*a = pairs[i].a;
		*b = pairs[i].b;
		joinrel = make_join_rel(root, rels[*a], rels[*b]);
	}

	for (int i = 0; i < t->nnodes; i++)
	{
		if (t->nodes[i].parent < 0)
			trees[ntrees++] = i;
	}

	qsort_arg(trees, ntrees, sizeof(int), goo_compare_tree_rows, t);

	for (int j = 1; j < ntrees && joinrel == NULL; j++)
	{
		CHECK_FOR_INTERRUPTS();

		for (int i = 0; i < j && joinrel == NULL; i++)
		{
			*a = Min(trees[i], trees[j]);
			*b = Max(trees[i], trees[j]);
			joinrel = make_join_rel(root, rels[*a], rels[*b]);
		}
	}

	if (joinrel == NULL)
		lindp_failure("LinDP++: GOO found no valid join for %d join trees",
					  ntrees);

	pfree(trees);

	return joinrel;
}

/*
 * goo
 *		Construct a bushy join tree using the greedy operator ordering.
 *
 * Starting with the initial rels, GOO repeatedly joins the pair of join
 * trees with the smallest join result, until a single join tree remains
 * (paper [1]: (L, R) = argmin L, R ∈ T, L can join R |L ⋈ R|).  L can join R
 * if they are linked by an edge of the query graph (including the edges
 * for potentially beneficial crossproducts), and if join_is_legal allows the
 * join.  The pairs are tried from the smallest estimated join (see
 * goo_estimate), until make_join_rel accepts one.
 *
 * The query graph is the same LinDP++ uses: the minimum spanning tree adds
 * crossproduct edges connecting the components of a disconnected graph, and
 * the sides of hyperedges that can't be connected otherwise.  This
 * guarantees there's a linked pair of join trees (as long as there are two
 * or more trees): the first edge added to the spanning tree that is not
 * within a join tree has each side within one join tree.
 *
 * The join relations are built in a temporary memory context, and removed
 * from the planner at the end, the same way geqo_eval builds the join
 * relations for a join order.  Only their sizes and costs are kept in the
 * join tree.  The DP phase builds different join relations for the subtrees
 * it optimizes, and the join relations for the rest of the join tree are
 * built again at the end (see goo_dp_realize).
 *
 * This differs from [1], which builds the join tree only once.
 */
static LinDPTree *
goo(PlannerInfo *root, List *initial_rels)
{
	int			n = list_length(initial_rels);
	LinDPTree  *t = palloc0_object(LinDPTree);
	MemoryContext goo_context;
	MemoryContext oldcxt;
	int			savelength;
	struct HTAB *savehash;
	LinDPGraph *g;
	RelOptInfo **rels;
	int		   *tree;
	bool	   *done;
	LinDPGooPair *pairs;

	Assert(n >= 2);

	t->root = root;
	t->nrels = n;
	t->nnodes = n;
	t->nodes = palloc0_array(LinDPTreeNode, 2 * n - 1);

	/* T = V */
	for (int i = 0; i < n; i++)
	{
		LinDPTreeNode *node = &t->nodes[i];
		RelOptInfo *rel = (RelOptInfo *) list_nth(initial_rels, i);
		Path	   *path = rel->cheapest_total_path;

		node->left = -1;
		node->right = -1;
		node->parent = -1;
		node->size = 1;
		node->first = i;
		node->rows = rel->rows;
		node->disabled_nodes = path->disabled_nodes;
		node->cost = path->total_cost;
		node->rel = rel;
	}

	goo_context = AllocSetContextCreate(CurrentMemoryContext,
										"LinDP++ GOO",
										ALLOCSET_DEFAULT_SIZES);
	oldcxt = MemoryContextSwitchTo(goo_context);

	/*
	 * Same as geqo_eval: remember the length of join_rel_list, so that the
	 * new join relations (appended at the end) can be removed, and don't add
	 * them to the caller's hash table (a new one gets built locally, if
	 * needed).
	 */
	savelength = list_length(root->join_rel_list);
	savehash = root->join_rel_hash;
	Assert(root->join_rel_level == NULL);

	root->join_rel_hash = NULL;

	g = lindp_build_graph(root, initial_rels);
	lindp_compute_mst(g);

	/* the relations of the join trees, and the tree of each graph node */
	rels = palloc_array(RelOptInfo *, 2 * n - 1);
	tree = palloc_array(int, n);
	done = palloc0_array(bool, list_length(g->edges));
	pairs = palloc_array(LinDPGooPair, list_length(g->edges));

	for (int i = 0; i < n; i++)
	{
		rels[i] = t->nodes[i].rel;
		tree[i] = i;
	}

	/* while |T| > 1 */
	while (t->nnodes < 2 * n - 1)
	{
		int			npairs = goo_pairs(t, g, rels, tree, done, pairs);
		RelOptInfo *joinrel = NULL;
		int			a = -1;
		int			b = -1;
		int			m;

		CHECK_FOR_INTERRUPTS();

		/* (L, R) = argmin L, R ∈ T, L can join R |L ⋈ R| */
		qsort(pairs, npairs, sizeof(LinDPGooPair), goo_compare_rows);

		for (int i = 0; i < npairs && joinrel == NULL; i++)
		{
			if (!pairs[i].linked)
				continue;

			a = pairs[i].a;
			b = pairs[i].b;
			joinrel = make_join_rel(root, rels[a], rels[b]);
		}

		if (joinrel == NULL)
			joinrel = goo_force_join(t, rels, pairs, npairs, &a, &b);

		lindp_finalize_rel(root, joinrel);

		/* T = T \ {L, R} ∪ {L ⋈ R} */
		m = goo_join(t, a, b, joinrel);
		rels[m] = joinrel;

		for (int i = 0; i < n; i++)
		{
			if (tree[i] == a || tree[i] == b)
				tree[i] = m;
		}

		elog(DEBUG2, "LinDP++ GOO: join %d: %s and %s, %g rows, cost %g",
			 m, bmsToString(rels[a]->relids), bmsToString(rels[b]->relids),
			 joinrel->rows, t->nodes[m].cost);
	}

	root->join_rel_list = list_truncate(root->join_rel_list, savelength);
	root->join_rel_hash = savehash;

	MemoryContextSwitchTo(oldcxt);
	MemoryContextDelete(goo_context);

	return t;
}

/*
 * goo_dp_pick
 *		Pick the subtree to optimize (paper [1]: pick T′ ∈ T such that size
 *		of T′ ≤ k ∧ size of T′.parent > k ∧ C(T′) is maximal).
 *
 * The root counts as a subtree with a parent larger than k.  Leaves are not
 * considered, as there's nothing to optimize.  With k ≥ 2 there's always a
 * subtree to pick, unless the root is a leaf: if the root is larger than k,
 * the deepest inner node larger than k has children of at most k relations,
 * and they can't be both leaves (as 2 ≤ k).
 *
 * This differs from [1], which does not say whether base relations (or the
 * root) can be picked.  Picking a base relation would only use up the
 * budget, possibly over and over again.  The disabled nodes are compared
 * first, as add_path does.
 */
static int
goo_dp_pick(LinDPTree *t, int k)
{
	bool	   *visit = palloc0_array(bool, t->nnodes);
	int			best = -1;

	/* the children precede the parent, so walk the tree from the root */
	visit[t->nnodes - 1] = true;

	for (int i = t->nnodes - 1; i >= t->nrels; i--)
	{
		LinDPTreeNode *node = &t->nodes[i];

		if (!visit[i] || node->left < 0)
			continue;

		if (node->size > k)
		{
			visit[node->left] = true;
			visit[node->right] = true;
			continue;
		}

		if (best < 0 ||
			node->disabled_nodes > t->nodes[best].disabled_nodes ||
			(node->disabled_nodes == t->nodes[best].disabled_nodes &&
			 node->cost > t->nodes[best].cost))
			best = i;
	}

	pfree(visit);

	if (best < 0)
		lindp_failure("LinDP++: GOO-DP found no subtree of at most %d relations",
					  k);

	return best;
}

static int
goo_dp_compare_first(const void *a, const void *b, void *arg)
{
	LinDPTree  *t = (LinDPTree *) arg;
	int			ia = *(const int *) a;
	int			ib = *(const int *) b;

	return pg_cmp_s32(t->nodes[ia].first, t->nodes[ib].first);
}

/*
 * goo_dp_leaves
 *		The leaves (base relations) of a subtree, in the order of the
 *		initial rels.
 */
static List *
goo_dp_leaves(LinDPTree *t, int i)
{
	int		   *stack = palloc_array(int, t->nnodes);
	int		   *leaves = palloc_array(int, t->nodes[i].size);
	int			top = 0;
	int			nleaves = 0;
	List	   *result = NIL;

	stack[top++] = i;

	while (top > 0)
	{
		LinDPTreeNode *node = &t->nodes[stack[--top]];

		if (node->left < 0)
		{
			leaves[nleaves++] = stack[top];
			continue;
		}

		stack[top++] = node->right;
		stack[top++] = node->left;
	}

	Assert(nleaves == t->nodes[i].size);

	qsort_arg(leaves, nleaves, sizeof(int), goo_dp_compare_first, t);

	for (int l = 0; l < nleaves; l++)
		result = lappend(result, t->nodes[leaves[l]].rel);

	pfree(stack);
	pfree(leaves);

	return result;
}

/*
 * goo_dp_replace
 *		Replace a subtree with the relation built by the inner algorithm, and
 *		make it a base relation (paper [1]: replace T′ with dp(T′).  Consider
 *		new T′ as base relation).
 *
 * The sizes of the ancestors are reduced accordingly, and their costs are
 * adjusted by the difference between the costs of the new and the old plan
 * for the subtree.
 *
 * This differs from [1], which does not say how the costs of the ancestors
 * change.  Costing the ancestors again would require building their join
 * relations, which only happens at the end (see goo_dp_realize).  The cost
 * of a join usually includes the costs of its inputs, so adjusting the cost
 * by the difference is a reasonable approximation, but it ignores that the
 * join itself may get cheaper or more expensive.
 */
static void
goo_dp_replace(LinDPTree *t, int i, RelOptInfo *rel)
{
	LinDPTreeNode *node = &t->nodes[i];
	Path	   *path = rel->cheapest_total_path;
	int			size = node->size - 1;
	int			disabled_nodes = path->disabled_nodes - node->disabled_nodes;
	Cost		cost = path->total_cost - node->cost;

	node->left = -1;
	node->right = -1;
	node->size = 1;
	node->rows = rel->rows;
	node->disabled_nodes = path->disabled_nodes;
	node->cost = path->total_cost;
	node->rel = rel;

	for (int p = node->parent; p >= 0; p = t->nodes[p].parent)
	{
		t->nodes[p].size -= size;
		t->nodes[p].disabled_nodes += disabled_nodes;
		t->nodes[p].cost += cost;
	}
}

/*
 * goo_dp_realize
 *		Build the join relations for the inner nodes of T, and return the
 *		relation for the root (paper [1]: return T).
 *
 * The inner nodes are the parts of the join tree built by GOO that were not
 * replaced by plans built by the inner algorithm.  Each of them joins two
 * relations covering the same relids as in GOO, so join_is_legal accepts
 * the joins again (it depends only on the relids).
 */
static RelOptInfo *
goo_dp_realize(LinDPTree *t)
{
	bool	   *visit = palloc0_array(bool, t->nnodes);

	/* the children precede the parent, so walk the tree from the root */
	visit[t->nnodes - 1] = true;

	for (int i = t->nnodes - 1; i >= t->nrels; i--)
	{
		LinDPTreeNode *node = &t->nodes[i];

		if (visit[i] && node->left >= 0)
		{
			visit[node->left] = true;
			visit[node->right] = true;
		}
	}

	/* build the join relations bottom-up */
	for (int i = t->nrels; i < t->nnodes; i++)
	{
		LinDPTreeNode *node = &t->nodes[i];
		RelOptInfo *left;
		RelOptInfo *right;

		if (!visit[i] || node->left < 0)
			continue;

		CHECK_FOR_INTERRUPTS();

		left = t->nodes[node->left].rel;
		right = t->nodes[node->right].rel;

		node->rel = make_join_rel(t->root, left, right);

		if (node->rel == NULL)
			lindp_failure("LinDP++: GOO-DP can't join %s and %s",
						  bmsToString(left->relids),
						  bmsToString(right->relids));

		lindp_finalize_rel(t->root, node->rel);
	}

	pfree(visit);

	return t->nodes[t->nnodes - 1].rel;
}

/*
 * goo_dp
 *		Build the join tree for a join too large for the inner algorithm
 *		(paper [1]: GOO-DP, Figure 7).
 *
 * The inner algorithm dp builds the join tree for a list of relations, and
 * is applied to subtrees of the join tree built by GOO with at most k
 * relations.  Each call reduces the budget by m², the size of the DP table
 * for m relations, until the budget is exhausted, or until the whole join
 * tree is optimized (the root becomes a base relation).
 *
 * The inner algorithm runs in the memory context goo_dp is called in, and
 * the join relations it builds are kept, as are the join relations built
 * for the rest of the join tree in the end.  None of those overlap: the
 * inner algorithm only builds join relations for subsets of a subtree, and
 * each subtree it optimizes becomes a base relation of later subtrees.
 *
 * This differs from [1] in several ways.  The inner algorithm is LinDP++,
 * which builds the DP table for several linearizations (lindp.seeds), but
 * the budget is reduced by the size of a single DP table.  [1] uses k = 100
 * for linearizedDP, but k = 10 with DPhyp as the inner algorithm when the
 * query graph has hyperedges.  The loop stops once the root is replaced,
 * even if some budget remains, as there's nothing left to optimize.  And
 * there is no fallback: when the inner algorithm or GOO can't find a plan,
 * that's a bug.
 */
RelOptInfo *
goo_dp(PlannerInfo *root, List *initial_rels, LinDPSearchFunction dp, int k,
	   int budget)
{
	MemoryContext context;
	MemoryContext oldcxt;
	LinDPTree  *t;
	int64		remaining = budget;
	RelOptInfo *result;

	Assert(k >= 2);

	context = AllocSetContextCreate(CurrentMemoryContext,
									"LinDP++ GOO-DP",
									ALLOCSET_DEFAULT_SIZES);
	oldcxt = MemoryContextSwitchTo(context);

	/* construct a bushy plan using GOO */
	t = goo(root, initial_rels);

	/* run dp on problems up to size k */
	while (remaining > 0 && t->nodes[t->nnodes - 1].left >= 0)
	{
		int			i = goo_dp_pick(t, k);
		List	   *leaves = goo_dp_leaves(t, i);
		int			m = list_length(leaves);
		Cost		cost = t->nodes[i].cost;
		RelOptInfo *rel;

		CHECK_FOR_INTERRUPTS();

		/* build the plan in the caller's memory context */
		MemoryContextSwitchTo(oldcxt);
		rel = dp(root, leaves);
		MemoryContextSwitchTo(context);

		goo_dp_replace(t, i, rel);

		/* reduce budget by DP table size from last dp call */
		remaining -= (int64) m * m;

		elog(DEBUG1, "LinDP++ GOO-DP: optimized subtree %d of %d relations, cost %g -> %g, remaining budget " INT64_FORMAT,
			 i, m, cost, t->nodes[i].cost, remaining);
	}

	MemoryContextSwitchTo(oldcxt);

	result = goo_dp_realize(t);

	MemoryContextDelete(context);

	return result;
}
