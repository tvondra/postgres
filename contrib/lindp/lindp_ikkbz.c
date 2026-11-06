/*-------------------------------------------------------------------------
 *
 * lindp_ikkbz.c
 *	  Linearization of the query hypergraph using the IKKBZ algorithm,
 *	  generalized to hypergraphs (Algorithm 2 in the LinDP++ paper).
 *
 * For a start relation s, IKKBZ-precedence directs the edges of the spanning
 * tree away from s, producing a precedence graph (a tree).  If the head of a
 * hyperedge consists of more than one relation (a forward hyperedge), the
 * head is a group, which is solved recursively by IKKBZ-solve-group: the
 * subgraph behind the hyperedge is linearized on its own, and the shortest
 * prefix of the linearization covering the group becomes a compound node of
 * the precedence graph.  If the tail of a hyperedge consists of more than one
 * relation (a backward hyperedge), the edge is postponed until all the tail
 * relations are in the precedence graph, and the head is attached to the
 * last of them.  If some of the tail relations are not on the path from the
 * root, the node is "partial" and the merge has to place it after the
 * missing relations.
 *
 * The precedence graph is then turned into a chain by the usual IKKBZ steps:
 * the child chains of a node are normalized (adjacent relations in the wrong
 * order of ranks are merged into a compound relation, unless the second one
 * is partial), and then merged by rank.  The ranks are based on the ASI cost
 * function C_out, with T(R) = sel(e) * |R| for a relation R joined over the
 * edge e, C(R) = T(R) for a single relation, and for a sequence S1 S2
 *
 *		T(S1 S2) = T(S1) * T(S2)
 *		C(S1 S2) = C(S1) + T(S1) * C(S2)
 *		rank(S) = (T(S) - 1) / C(S)
 *
 * If the spanning tree has simple edges only, the linearizations for all the
 * start relations are not computed independently.  Instead, the
 * linearization for a start relation is derived from the linearization for
 * a neighbor, by rotating the edge between them (paper [3], Sec. 3.2).
 *
 *
 * Copyright (c) 2026, PostgreSQL Global Development Group
 *
 * contrib/lindp/lindp_ikkbz.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <float.h>
#include <math.h>

#include "lib/stringinfo.h"
#include "lindp.h"
#include "miscadmin.h"

/*
 * An element of a chain: a single relation, the solution of a group, or a
 * compound relation (a sequence of those, created by normalization).
 */
typedef struct IkkbzItem
{
	List	   *nodes;			/* relations, in join order */
	Bitmapset  *members;		/* the same relations, as a set */
	List	   *units;			/* elements of a compound, NIL if atomic */
	double		T;				/* cardinality factor */
	double		C;				/* cost */
	bool		partial;		/* requires relations not on the path? */
	Bitmapset  *requires;		/* relations that have to be joined first */
} IkkbzItem;

/*
 * A node of the precedence graph.  The item is a relation or the solution of
 * a group, and the children are the nodes reached over edges directed away
 * from this node.
 */
typedef struct IkkbzNode
{
	IkkbzItem  *item;
	List	   *children;		/* list of IkkbzNode */
} IkkbzNode;

/*
 * Solution r of a group G, reached over a hyperedge with the tail I: the
 * shortest prefix of the best linearization of the group covering G.
 */
typedef struct IkkbzGroup
{
	Bitmapset  *I;
	Bitmapset  *G;
	List	   *nodes;			/* r, relations in join order */
	Bitmapset  *members;		/* relations in r */
	double		card;			/* estimated cardinality of r */
} IkkbzGroup;

/* a linearization for a start relation */
typedef struct IkkbzLinearization
{
	int			start;			/* start relation */
	int		   *order;			/* relations in join order */
	double		cost;			/* C_out cost of the left-deep plan */
} IkkbzLinearization;

typedef struct IkkbzContext
{
	LinDPGraph *graph;
	LinDPEdge **edges;			/* edges of the spanning tree */
	int			nedges;
	Bitmapset  *all;			/* V */
	Bitmapset  *marked;			/* relations of the current precedence graph */
	List	   *memo;			/* memoized group solutions (IkkbzGroup) */
} IkkbzContext;

static IkkbzNode *ikkbz_precedence(IkkbzContext *ctx, Bitmapset *I,
								   Bitmapset *G, Bitmapset *X,
								   LinDPEdge *edge, Bitmapset *path);

/*
 * ikkbz_compute_rank
 *		Rank of a chain element with the given T and C, (T - 1) / C.
 */
static inline double
ikkbz_compute_rank(double T, double C)
{
	return (T - 1.0) / Max(C, DBL_MIN);
}

/*
 * ikkbz_rank
 *		Rank of a chain element.
 */
static double
ikkbz_rank(IkkbzItem *item)
{
	return ikkbz_compute_rank(item->T, item->C);
}

/*
 * ikkbz_combine_costs
 *		Turn T and C of a sequence S1 into T and C of the sequence S1 S2,
 *		given T2 and C2 of the sequence S2.
 *
 *		T(S1 S2) = T(S1) * T(S2)
 *		C(S1 S2) = C(S1) + T(S1) * C(S2)
 *
 * All the costs are computed by this function.  It's not inlined, so that
 * the results are exactly the same no matter where they're computed (a
 * compiler might fuse the multiplication and the addition at some call
 * sites but not at others), see ikkbz_rotate.
 */
static pg_noinline void
ikkbz_combine_costs(double *T, double *C, double T2, double C2)
{
	*C = *C + *T * C2;
	*T = *T * T2;
}

/*
 * ikkbz_units
 *		Atomic elements (relations or group solutions) of a chain element.
 */
static List *
ikkbz_units(IkkbzItem *item)
{
	if (item->units != NIL)
		return list_copy(item->units);

	return list_make1(item);
}

/*
 * ikkbz_combine
 *		Combine two adjacent chain elements into a compound relation.
 *
 * The compound is partial if the first element is (the second one can't be
 * partial, see ikkbz_normalize), and it requires everything the elements
 * require, except for the relations provided by the first element.
 */
static IkkbzItem *
ikkbz_combine(IkkbzItem *a, IkkbzItem *b)
{
	IkkbzItem  *item = palloc0_object(IkkbzItem);

	item->nodes = list_concat_copy(a->nodes, b->nodes);
	item->members = bms_union(a->members, b->members);
	item->units = list_concat(ikkbz_units(a), ikkbz_units(b));
	item->T = a->T;
	item->C = a->C;
	ikkbz_combine_costs(&item->T, &item->C, b->T, b->C);
	item->partial = a->partial;
	item->requires = bms_union(a->requires,
							   bms_difference(b->requires, a->members));

	return item;
}

/*
 * ikkbz_edge_is_marked
 *		Are all relations of the tail U of an edge marked, i.e. in the
 *		precedence graph already? (paper: isMarked)
 */
static bool
ikkbz_edge_is_marked(IkkbzContext *ctx, Bitmapset *U)
{
	return bms_is_subset(U, ctx->marked);
}

/*
 * ikkbz_edge_is_partial
 *		Is a node attached over an edge with tail U partial, i.e. are some of
 *		the tail relations not on the path from the root? (paper: isPartial)
 */
static bool
ikkbz_edge_is_partial(Bitmapset *U, Bitmapset *path)
{
	return !bms_is_subset(U, path);
}

/*
 * ikkbz_normalize
 *		Normalize a chain of relations (paper: IKKBZ-normalize).
 *
 *		while ∃i: rank(c[i]) > rank(c[i + 1]) ∧ ¬isPartial(c[i + 1])
 *			merge c[i] and c[i + 1] into a compound relation
 *
 * The chain is processed from the left, merging the last element with its
 * predecessor until the ranks are in ascending order.  The first element of
 * the chain is the child of the node the chain is attached to.
 */
static List *
ikkbz_normalize(List *chain)
{
	List	   *result = NIL;
	ListCell   *lc;

	foreach(lc, chain)
	{
		result = lappend(result, lfirst(lc));

		while (list_length(result) >= 2)
		{
			int			n = list_length(result);
			IkkbzItem  *prev = (IkkbzItem *) list_nth(result, n - 2);
			IkkbzItem  *last = (IkkbzItem *) list_nth(result, n - 1);

			if (last->partial || ikkbz_rank(prev) <= ikkbz_rank(last))
				break;

			result = list_truncate(result, n - 2);
			result = lappend(result, ikkbz_combine(prev, last));
		}
	}

	return result;
}

/*
 * ikkbz_merge_components
 *		Merge normalized chains by rank into a single chain (paper: merge the
 *		child chains by rank).
 *
 * The element with the lowest rank among the heads of the chains is picked
 * next, but only if it does not require any relation that is still pending
 * in one of the chains (which can happen only for partial elements).
 * Requirements outside the merged chains are checked by the merge at the
 * node where they meet the chain.  As a partial element only requires
 * relations visited before it, the head of the first non-empty chain is
 * always eligible, unless the precedence graph is broken.
 *
 * The linear scan over the chains is good enough for the numbers of relations
 * we handle, and it breaks ties by the order of the chains (i.e. the order of
 * the edges).
 */
static List *
ikkbz_merge_components(List *chains)
{
	List	   *result = NIL;
	int			nchains = list_length(chains);
	int		   *pos = palloc0_array(int, nchains);
	Bitmapset  *pending = NULL;
	ListCell   *lc;

	foreach(lc, chains)
	{
		ListCell   *lc2;

		foreach(lc2, (List *) lfirst(lc))
			pending = bms_add_members(pending,
									  ((IkkbzItem *) lfirst(lc2))->members);
	}

	for (;;)
	{
		IkkbzItem  *best = NULL;
		int			best_chain = -1;
		bool		done = true;

		for (int c = 0; c < nchains; c++)
		{
			List	   *chain = (List *) list_nth(chains, c);
			IkkbzItem  *item;

			if (pos[c] >= list_length(chain))
				continue;

			done = false;
			item = (IkkbzItem *) list_nth(chain, pos[c]);

			if (bms_overlap(item->requires, pending))
				continue;

			if (best == NULL || ikkbz_rank(item) < ikkbz_rank(best))
			{
				best = item;
				best_chain = c;
			}
		}

		if (done)
			break;

		if (best == NULL)
			lindp_failure("LinDP++: cyclic dependency when merging chains");

		result = lappend(result, best);
		pending = bms_del_members(pending, best->members);
		pos[best_chain]++;
	}

	pfree(pos);

	return result;
}

/*
 * ikkbz_join_factor
 *		Cardinality factor T of joining a relation (or a group solution) with
 *		cardinality card over the edge.
 *
 * The edge is traversed forward if the relation is on the right side of the
 * edge.  The output of an outer join is at least as large as the preserved
 * side, while semijoins and antijoins can only reduce it.  The papers don't
 * specify the factors for non-inner joins, so this clamping is specific to
 * this implementation.
 */
static double
ikkbz_join_factor(LinDPEdge *edge, bool forward, double card)
{
	double		T = edge->selectivity * card;

	if (edge->kind != LINDP_EDGE_SPECIAL)
		return T;

	switch (edge->jointype)
	{
		case JOIN_LEFT:
			if (forward)
				T = Max(T, 1.0);
			break;
		case JOIN_FULL:
			T = Max(T, 1.0);
			break;
		case JOIN_SEMI:
		case JOIN_ANTI:
			if (forward)
				T = Min(T, 1.0);
			break;
		default:
			break;
	}

	return T;
}

/*
 * ikkbz_make_item
 *		Chain element for a node of the precedence graph, reached from the
 *		parent over the edge with tail I (NULL for the root).
 *
 * For a group, the factor T is the cardinality of the solution r (the
 * covering prefix), times the selectivity of the hyperedge.  This differs
 * from the example in [2] (Fig. 4), where the rank of the group {C, D}
 * (199/200) omits the selectivity of the hyperedge.  The linearization is
 * the same, though.
 */
static IkkbzItem *
ikkbz_make_item(IkkbzGroup *Pv, Bitmapset *I, LinDPEdge *edge,
				Bitmapset *path)
{
	IkkbzItem  *item = palloc0_object(IkkbzItem);

	item->nodes = Pv->nodes;
	item->members = Pv->members;

	if (edge == NULL)
	{
		item->T = item->C = Pv->card;
		return item;
	}

	item->T = ikkbz_join_factor(edge, bms_equal(I, edge->left), Pv->card);
	item->C = item->T;
	item->partial = ikkbz_edge_is_partial(I, path);
	item->requires = I;

	return item;
}

/*
 * ikkbz_chain_cost
 *		C_out cost of the left-deep plan for a chain, starting with the root.
 */
static double
ikkbz_chain_cost(List *chain)
{
	IkkbzItem  *root = (IkkbzItem *) linitial(chain);
	double		T = 1.0;
	double		C = 0.0;
	ListCell   *lc;

	for_each_from(lc, chain, 1)
	{
		IkkbzItem  *item = (IkkbzItem *) lfirst(lc);

		ikkbz_combine_costs(&T, &C, item->T, item->C);
	}

	return root->T * C;
}

/*
 * ikkbz_linearize
 *		Turn the precedence graph rooted in a node into a chain.
 *
 * This is the loop in IKKBZ-solve-group:
 *
 *		while Pv is not a chain
 *			pick v′ in Pv whose children are chains
 *			IKKBZ-normalize each child chain of v′
 *			merge the child chains by rank
 *
 * processing the nodes bottom-up, so that the children of a node are chains
 * by the time the node is processed.  The root is not normalized.
 */
static List *
ikkbz_linearize(IkkbzNode *node)
{
	List	   *chains = NIL;
	ListCell   *lc;

	check_stack_depth();
	CHECK_FOR_INTERRUPTS();

	foreach(lc, node->children)
	{
		List	   *chain = ikkbz_linearize((IkkbzNode *) lfirst(lc));

		chains = lappend(chains, ikkbz_normalize(chain));
	}

	return lcons(node->item, ikkbz_merge_components(chains));
}

/*
 * ikkbz_memoized
 *		Return the memoized solution for group G (reached from I), if any.
 *
 * This differs from [2], which memoizes the solutions by the group G alone.
 * The rigid hyperedges are traversed in both orientations, so the same group
 * can be reached from different tails, i.e. linearized on different
 * subgraphs.
 */
static IkkbzGroup *
ikkbz_memoized(IkkbzContext *ctx, Bitmapset *I, Bitmapset *G)
{
	ListCell   *lc;

	foreach(lc, ctx->memo)
	{
		IkkbzGroup *group = (IkkbzGroup *) lfirst(lc);

		if (bms_equal(group->I, I) && bms_equal(group->G, G))
			return group;
	}

	return NULL;
}

/*
 * ikkbz_memoize
 *		Memoize the solution of a group (replacing a previous one).
 */
static void
ikkbz_memoize(IkkbzContext *ctx, IkkbzGroup *group)
{
	ListCell   *lc;

	foreach(lc, ctx->memo)
	{
		IkkbzGroup *old = (IkkbzGroup *) lfirst(lc);

		if (bms_equal(old->I, group->I) && bms_equal(old->G, group->G))
		{
			lfirst(lc) = group;
			return;
		}
	}

	ctx->memo = lappend(ctx->memo, group);
}

/*
 * ikkbz_cover_group
 *		Smallest prefix r of the linearization b covering all relations of
 *		the group G.
 *
 * Compound relations created by normalization are split, but solutions of
 * nested groups are kept intact.
 */
static IkkbzGroup *
ikkbz_cover_group(IkkbzContext *ctx, List *b, Bitmapset *I, Bitmapset *G)
{
	IkkbzGroup *r = palloc0_object(IkkbzGroup);
	List	   *units = NIL;
	ListCell   *lc;

	foreach(lc, b)
		units = list_concat(units, ikkbz_units((IkkbzItem *) lfirst(lc)));

	r->I = I;
	r->G = G;
	r->card = 1.0;

	foreach(lc, units)
	{
		IkkbzItem  *unit = (IkkbzItem *) lfirst(lc);

		r->nodes = list_concat_copy(r->nodes, unit->nodes);
		r->members = bms_add_members(r->members, unit->members);
		r->card *= unit->T;

		if (bms_is_subset(G, r->members))
			break;
	}

	if (!bms_is_subset(G, r->members))
		lindp_failure("LinDP++: linearization does not cover group %s",
					  lindp_nodes_to_string(ctx->graph, G));

	return r;
}

/*
 * ikkbz_is_rigid
 *		Is the group a rigid set (e.g. the minimal right-hand side of a
 *		special join)?
 */
static bool
ikkbz_is_rigid(IkkbzContext *ctx, Bitmapset *G)
{
	ListCell   *lc;

	foreach(lc, ctx->graph->rigid)
	{
		if (bms_equal((Bitmapset *) lfirst(lc), G))
			return true;
	}

	return false;
}

/*
 * ikkbz_solve_group
 *		Solve a group G, reached over a hyperedge with tail I (paper:
 *		IKKBZ-solve-group).
 *
 *		if |G| = 1 return G
 *		if memoized(G) return memoized(G)
 *		b = ∅
 *		for each s ∈ G
 *			Pv = IKKBZ-precedence(Q, ∅, s, X ∪ I + s)
 *			(linearize Pv)
 *			if b = ∅ ∨ C(Pv) < C(b)
 *				b = Pv
 *		r = smallest subsequence of b that covers all g ∈ G
 *		memoize r as solution for G
 *		return r
 *
 * The group is linearized on the subgraph behind the hyperedge, i.e.
 * without X (which includes the tail I).  For a spanning tree, that subgraph
 * does not contain any relation of the enclosing precedence graph either,
 * so the solution does not depend on the start relation and can be reused.
 * Edges of special joins and lateral references closing a cycle in the
 * spanning tree may break that, so the relations of the enclosing precedence
 * graph are excluded explicitly, and a memoized solution is used only if it
 * does not overlap with them.  This differs from [2], which assumes the
 * spanning tree to be a tree (see lindp_compute_mst), and which reuses the
 * memoized solutions unconditionally.
 *
 * The minimal right-hand side of a special join (a rigid group) has to be
 * joined as a unit, so it's linearized on its own, without the rest of the
 * graph.  This is specific to this implementation (see lindp_graph.c).
 */
static IkkbzGroup *
ikkbz_solve_group(IkkbzContext *ctx, Bitmapset *I, Bitmapset *G,
				  Bitmapset *X)
{
	IkkbzGroup *r;
	List	   *b = NIL;
	double		b_cost = 0.0;
	Bitmapset  *marked = ctx->marked;
	int			s = -1;

	/* if |G| = 1 return G */
	if (bms_membership(G) == BMS_SINGLETON)
	{
		int			g = bms_singleton_member(G);

		r = palloc0_object(IkkbzGroup);
		r->I = I;
		r->G = G;
		r->nodes = list_make1_int(g);
		r->members = G;
		r->card = ctx->graph->card[g];

		return r;
	}

	/* if memoized(G) return memoized(G) */
	r = ikkbz_memoized(ctx, I, G);
	if (r != NULL && !bms_overlap(r->members, X) &&
		!bms_overlap(r->members, marked))
		return r;

	if (ikkbz_is_rigid(ctx, G))
		X = bms_difference(ctx->all, G);
	else
		X = bms_union(X, marked);

	while ((s = bms_next_member(G, s)) >= 0)
	{
		IkkbzNode  *Pv;
		List	   *chain;
		double		cost;

		/* Pv = IKKBZ-precedence(Q, ∅, s, X ∪ I + s) */
		ctx->marked = NULL;
		Pv = ikkbz_precedence(ctx, NULL, bms_make_singleton(s),
							  bms_add_member(bms_union(X, I), s), NULL, NULL);

		chain = ikkbz_linearize(Pv);
		cost = ikkbz_chain_cost(chain);

		if (b == NIL || cost < b_cost)
		{
			b = chain;
			b_cost = cost;
		}
	}

	ctx->marked = marked;

	/* r = smallest subsequence of b that covers all g ∈ G */
	r = ikkbz_cover_group(ctx, b, I, G);

	/* memoize r as solution for G */
	ikkbz_memoize(ctx, r);

	return r;
}

/*
 * ikkbz_edge_applies
 *		Can the edge (U, W) be used to attach W to the node Pv?
 *
 *		U ⊆ Pv ∧ ∀w ∈ W : w ∉ X
 *
 * This differs from the pseudo-code in [2] in two ways.  U ⊆ Pv is read as
 * the tail overlapping Pv, because with the literal reading a backward
 * hyperedge with tail relations in different nodes would never be used (all
 * of the tail is required only once the edge is actually used, see
 * ikkbz_edge_is_marked).  And the head must not be in the precedence graph
 * already.  That's implied for a tree of simple edges, but not when edges
 * are traversed in both orientations, or when rigid edges close cycles.
 */
static bool
ikkbz_edge_applies(IkkbzContext *ctx, Bitmapset *U, Bitmapset *W,
				   Bitmapset *Pv, Bitmapset *X)
{
	return bms_overlap(U, Pv) &&
		!bms_overlap(W, X) &&
		!bms_overlap(W, ctx->marked);
}

/*
 * ikkbz_precedence
 *		Build a precedence graph by directing edges away from a node
 *		representing the group G (paper: IKKBZ-precedence).
 *
 *		Pv = IKKBZ-solve-group((V − (G ∪ X), E), I, G, X ∪ I)
 *		mark all nodes in Pv
 *		for each e ∈ E : (e = (U, W) ∨ e = (W, U)) ∧ U ⊆ Pv ∧ ∀w ∈ W : w ∉ X
 *			if ∄u ∈ U : ¬isMarked(u)
 *				add IKKBZ-precedence(Q, U, W, X + U) as child of Pv
 *			else postpone e
 *		for each postponed edge (e = (U, W) ∨ e = (W, U)) ∧ ∀w ∈ W : w ∉ X
 *				∧ ∀u ∈ U : isMarked(u)
 *			add IKKBZ-precedence(Q, U, W, X + U) as child of Pv
 *		return Pv
 *
 * Edges are traversed in both orientations, so a hyperedge can lead from
 * its head to its tail (as a group).  The edge reaching this node is passed
 * in, so that the node's rank can be computed, along with the relations on
 * the path from the root (to recognize partial nodes).
 *
 * This differs from the pseudo-code in [2], which attaches the edge if
 * ∃!u ∈ U : ¬isMarked(u), i.e. if exactly one tail relation is not marked.
 * That contradicts the condition for the postponed edges, and the text of
 * [2], which says a backward hyperedge has to be postponed until all its
 * tail relations are in the precedence graph.  The restriction of the graph
 * in IKKBZ-solve-group((V − (G ∪ X), E), ...) is implicit: relations in X
 * are never attached.
 */
static IkkbzNode *
ikkbz_precedence(IkkbzContext *ctx, Bitmapset *I, Bitmapset *G, Bitmapset *X,
				 LinDPEdge *edge, Bitmapset *path)
{
	IkkbzNode  *node = palloc0_object(IkkbzNode);
	IkkbzGroup *Pv;
	List	   *postponed = NIL;
	ListCell   *lc;

	check_stack_depth();
	CHECK_FOR_INTERRUPTS();

	/* Pv = IKKBZ-solve-group((V − (G ∪ X), E), I, G, X ∪ I) */
	Pv = ikkbz_solve_group(ctx, I, G, bms_union(X, I));

	node->item = ikkbz_make_item(Pv, I, edge, path);

	/* mark all nodes in Pv */
	ctx->marked = bms_add_members(ctx->marked, Pv->members);
	path = bms_union(path, Pv->members);

	for (int i = 0; i < ctx->nedges; i++)
	{
		LinDPEdge  *e = ctx->edges[i];

		/* e = (U, W) ∨ e = (W, U) */
		for (int dir = 0; dir < 2; dir++)
		{
			Bitmapset  *U = (dir == 0) ? e->left : e->right;
			Bitmapset  *W = (dir == 0) ? e->right : e->left;

			if (!ikkbz_edge_applies(ctx, U, W, Pv->members, X))
				continue;

			if (ikkbz_edge_is_marked(ctx, U))
				node->children = lappend(node->children,
										 ikkbz_precedence(ctx, U, W,
														  bms_union(X, U),
														  e, path));
			else
				postponed = lappend_int(postponed, 2 * i + dir);
		}
	}

	/*
	 * In practice, this loop never attaches anything.  The node marking the
	 * last tail relation of a postponed edge is either in the subtree of this
	 * node, and attaches the head itself (so the head is attached to the last
	 * visited tail relation, as [2] says), or it's visited after this node.
	 * The loop is kept to match the pseudo-code of [2].
	 */
	foreach(lc, postponed)
	{
		LinDPEdge  *e = ctx->edges[lfirst_int(lc) / 2];
		int			dir = lfirst_int(lc) % 2;
		Bitmapset  *U = (dir == 0) ? e->left : e->right;
		Bitmapset  *W = (dir == 0) ? e->right : e->left;

		if (!ikkbz_edge_applies(ctx, U, W, Pv->members, X) ||
			!ikkbz_edge_is_marked(ctx, U))
			continue;

		node->children = lappend(node->children,
								 ikkbz_precedence(ctx, U, W, bms_union(X, U),
												  e, path));
	}

	return node;
}

/*
 * ikkbz_chain_order
 *		Flatten a chain into an array of relations, checking that it's a
 *		permutation of all relations of the query graph.
 */
static int *
ikkbz_chain_order(IkkbzContext *ctx, List *chain)
{
	LinDPGraph *g = ctx->graph;
	int		   *order = palloc_array(int, g->nnodes);
	Bitmapset  *seen = NULL;
	int			n = 0;
	ListCell   *lc;

	foreach(lc, chain)
	{
		IkkbzItem  *item = (IkkbzItem *) lfirst(lc);
		ListCell   *lc2;

		foreach(lc2, item->nodes)
		{
			int			node = lfirst_int(lc2);

			if (n >= g->nnodes || bms_is_member(node, seen))
				lindp_failure("LinDP++: relation %d appears in the linearization repeatedly",
							  node);

			seen = bms_add_member(seen, node);
			order[n++] = node;
		}
	}

	if (n != g->nnodes)
		lindp_failure("LinDP++: linearization covers only %d of %d relations",
					  n, g->nnodes);

	return order;
}

static int
ikkbz_compare_linearizations(const void *a, const void *b)
{
	const IkkbzLinearization *la = (const IkkbzLinearization *) a;
	const IkkbzLinearization *lb = (const IkkbzLinearization *) b;

	if (la->cost < lb->cost)
		return -1;
	if (la->cost > lb->cost)
		return 1;

	return (la->start > lb->start) - (la->start < lb->start);
}

/*
 * ikkbz_linearize_start
 *		Linearize the query graph for the start relation s.
 *
 * IKKBZ-precedence(Q, ∅, {s}, ∅) builds the precedence graph rooted in s,
 * which is then turned into a chain.
 */
static void
ikkbz_linearize_start(IkkbzContext *ctx, int s, IkkbzLinearization *lin)
{
	IkkbzNode  *Pv;
	List	   *chain;

	ctx->marked = NULL;
	Pv = ikkbz_precedence(ctx, NULL, bms_make_singleton(s), NULL, NULL, NULL);
	chain = ikkbz_linearize(Pv);

	lin->start = s;
	lin->order = ikkbz_chain_order(ctx, chain);
	lin->cost = ikkbz_chain_cost(chain);
}

/*
 * Re-rooting the precedence graph (paper [3], Sec. 3.2)
 *
 * If the spanning tree has simple edges only, the linearization for the
 * first relation is computed by the usual bottom-up steps, and then the
 * linearization for each neighbor c of a start relation r is derived from
 * the linearization for r, by rotating the edge {r, c} (which promotes c to
 * the root of the precedence graph).  That takes O(n) time for each start
 * relation, instead of O(n^2) for building and linearizing the precedence
 * graph from scratch.
 *
 * With simple edges only, each element of a normalized chain is headed by a
 * relation v: it is v alone, or v combined with the first elements of the
 * merged chains of the children of v (absorbed by IKKBZ-normalize, as their
 * rank is lower).  The merged chains are sorted by rank, so no other
 * elements get combined.  So each relation stores the element it heads (T
 * and C of the element, and the heads of the elements it absorbed, in
 * order), and chains are arrays of the heads of their elements.  The element
 * headed by a relation depends on the parent of the relation, so these are
 * the elements of the precedence graph for the current start relation.
 *
 * The chains are merged and normalized exactly like ikkbz_merge_components
 * and ikkbz_normalize do it, so the linearizations are exactly the same as
 * when computed from scratch, as long as all the ranks are comparable.  If
 * some rank is not a number (after an overflow), the linearizations are
 * computed from scratch instead.
 */
typedef struct IkkbzTreeNode
{
	double		T;				/* T of the element headed by the relation */
	double		C;				/* C of the element */
	int		   *absorbed;		/* heads of the elements it absorbed */
	int			nabsorbed;
} IkkbzTreeNode;

typedef struct IkkbzTree
{
	IkkbzContext *ctx;
	int			nnodes;
	int		   *left;			/* edge -> its relation in U */
	int		   *right;			/* edge -> its relation in W */
	int		   *nadj;			/* relation -> number of its edges */
	int		  **adj;			/* relation -> its edges, in the edge order */
	IkkbzTreeNode *nodes;		/* relation -> the element it heads */
	int		   *label;			/* relation -> first edge on the path to it */
	int		   *via;			/* relation -> last edge on the path to it */
	int		   *queue;			/* relations to label */
	IkkbzLinearization *lins;	/* start relation -> linearization */
	bool		nan;			/* found a rank that's not a number? */
} IkkbzTree;

/*
 * ikkbz_tree_other
 *		The relation at the other end of the edge e than relation v.
 */
static inline int
ikkbz_tree_other(IkkbzTree *tree, int e, int v)
{
	return (tree->left[e] == v) ? tree->right[e] : tree->left[e];
}

/*
 * ikkbz_tree_rank
 *		Rank of the element headed by relation v.
 */
static inline double
ikkbz_tree_rank(IkkbzTree *tree, int v)
{
	return ikkbz_compute_rank(tree->nodes[v].T, tree->nodes[v].C);
}

/*
 * ikkbz_tree_label
 *		Label each relation with the first edge on the path to it from the
 *		relation c (-1 for c itself).
 *
 * Returns the number of relations reached, or -1 if there's a cycle.
 */
static int
ikkbz_tree_label(IkkbzTree *tree, int c)
{
	int			head = 0;
	int			tail = 0;

	/* -2 means the relation was not reached yet */
	for (int v = 0; v < tree->nnodes; v++)
		tree->via[v] = -2;

	tree->label[c] = -1;
	tree->via[c] = -1;
	tree->queue[tail++] = c;

	while (head < tail)
	{
		int			v = tree->queue[head++];

		for (int i = 0; i < tree->nadj[v]; i++)
		{
			int			e = tree->adj[v][i];
			int			w = ikkbz_tree_other(tree, e, v);

			if (e == tree->via[v])
				continue;

			if (tree->via[w] != -2)
				return -1;

			tree->label[w] = (v == c) ? e : tree->label[v];
			tree->via[w] = e;
			tree->queue[tail++] = w;
		}
	}

	return tail;
}

/*
 * ikkbz_tree_create
 *		Prepare re-rooting of the spanning tree, or return NULL if it's not
 *		a tree of simple edges.
 *
 * The spanning tree may contain hyperedges, and edges of special joins and
 * lateral references closing a cycle.
 */
static IkkbzTree *
ikkbz_tree_create(IkkbzContext *ctx)
{
	int			n = ctx->graph->nnodes;
	IkkbzTree  *tree;

	if (ctx->nedges != n - 1)
		return NULL;

	for (int i = 0; i < ctx->nedges; i++)
	{
		if (!lindp_edge_is_simple(ctx->edges[i]))
			return NULL;
	}

	tree = palloc0_object(IkkbzTree);
	tree->ctx = ctx;
	tree->nnodes = n;
	tree->left = palloc_array(int, ctx->nedges);
	tree->right = palloc_array(int, ctx->nedges);
	tree->nadj = palloc0_array(int, n);
	tree->adj = palloc_array(int *, n);
	tree->nodes = palloc0_array(IkkbzTreeNode, n);
	tree->label = palloc_array(int, n);
	tree->via = palloc_array(int, n);
	tree->queue = palloc_array(int, n);
	tree->lins = palloc_array(IkkbzLinearization, n);

	for (int i = 0; i < ctx->nedges; i++)
	{
		tree->left[i] = bms_singleton_member(ctx->edges[i]->left);
		tree->right[i] = bms_singleton_member(ctx->edges[i]->right);
		tree->nadj[tree->left[i]]++;
		tree->nadj[tree->right[i]]++;
	}

	for (int v = 0; v < n; v++)
	{
		tree->adj[v] = palloc_array(int, tree->nadj[v]);
		tree->nadj[v] = 0;
	}

	for (int i = 0; i < ctx->nedges; i++)
	{
		tree->adj[tree->left[i]][tree->nadj[tree->left[i]]++] = i;
		tree->adj[tree->right[i]][tree->nadj[tree->right[i]]++] = i;
	}

	/* n - 1 edges reaching all the relations without a cycle */
	if (ikkbz_tree_label(tree, 0) != n)
		return NULL;

	return tree;
}

/*
 * ikkbz_tree_normalize
 *		Normalize the chain of relation v, reached over the edge e, i.e. v
 *		followed by the merged chains of its children (IKKBZ-normalize).
 *
 * The merged chains are sorted by rank, so only their first elements may be
 * combined (with v), as long as the rank of v is higher.  Returns the
 * normalized chain.
 */
static int *
ikkbz_tree_normalize(IkkbzTree *tree, int v, int e, int *merged, int len,
					 int *newlen)
{
	IkkbzTreeNode *node = &tree->nodes[v];
	int			k = 0;
	int		   *chain;

	/* the edge is traversed forward if the parent is in U */
	node->T = ikkbz_join_factor(tree->ctx->edges[e], tree->left[e] != v,
								tree->ctx->graph->card[v]);
	node->C = node->T;

	for (;;)
	{
		double		rank = ikkbz_tree_rank(tree, v);

		if (isnan(rank))
			tree->nan = true;

		if (k >= len || rank <= ikkbz_tree_rank(tree, merged[k]))
			break;

		ikkbz_combine_costs(&node->T, &node->C,
							tree->nodes[merged[k]].T,
							tree->nodes[merged[k]].C);
		k++;
	}

	node->absorbed = merged;
	node->nabsorbed = k;

	chain = palloc_array(int, len - k + 1);
	chain[0] = v;
	memcpy(&chain[1], &merged[k], sizeof(int) * (len - k));
	*newlen = len - k + 1;

	return chain;
}

/*
 * ikkbz_tree_merge
 *		Merge normalized chains by rank.
 *
 * The chains are given in the order of the edges leading to them, and the
 * elements with the same rank are merged in that order, just like in
 * ikkbz_merge_components.
 */
static int *
ikkbz_tree_merge(IkkbzTree *tree, int **chains, int *lens, int nchains,
				 int *len)
{
	int		   *pos = palloc0_array(int, nchains);
	int		   *merged;
	int			total = 0;

	for (int c = 0; c < nchains; c++)
		total += lens[c];

	merged = palloc_array(int, total);

	for (int i = 0; i < total; i++)
	{
		int			best = -1;

		for (int c = 0; c < nchains; c++)
		{
			if (pos[c] >= lens[c])
				continue;

			if (best < 0 ||
				ikkbz_tree_rank(tree, chains[c][pos[c]]) <
				ikkbz_tree_rank(tree, chains[best][pos[best]]))
				best = c;
		}

		merged[i] = chains[best][pos[best]++];
	}

	pfree(pos);
	*len = total;

	return merged;
}

/*
 * ikkbz_build_chain
 *		Linearize the subtree of the precedence graph rooted in relation v,
 *		reached over the edge e (-1 for the root of the precedence graph).
 *
 * Returns the normalized chain of v, or the merged chains of the children
 * for the root (which is not normalized).
 */
static int *
ikkbz_build_chain(IkkbzTree *tree, int v, int e, int *len)
{
	int		  **chains = palloc_array(int *, tree->nadj[v]);
	int		   *lens = palloc_array(int, tree->nadj[v]);
	int			nchains = 0;
	int		   *merged;
	int			nmerged;

	check_stack_depth();

	for (int i = 0; i < tree->nadj[v]; i++)
	{
		int			f = tree->adj[v][i];

		if (f == e)
			continue;

		chains[nchains] = ikkbz_build_chain(tree, ikkbz_tree_other(tree, f, v),
											f, &lens[nchains]);
		nchains++;
	}

	merged = ikkbz_tree_merge(tree, chains, lens, nchains, &nmerged);

	if (e < 0)
	{
		*len = nmerged;
		return merged;
	}

	return ikkbz_tree_normalize(tree, v, e, merged, nmerged, len);
}

/*
 * ikkbz_tree_expand
 *		Append the relations of the element headed by relation v to the
 *		order, starting at position *n.
 */
static void
ikkbz_tree_expand(IkkbzTree *tree, int v, int *order, int *n)
{
	IkkbzTreeNode *node = &tree->nodes[v];

	check_stack_depth();

	if (*n >= tree->nnodes)
		lindp_failure("LinDP++: linearization has more than %d relations",
					  tree->nnodes);

	order[(*n)++] = v;

	for (int i = 0; i < node->nabsorbed; i++)
		ikkbz_tree_expand(tree, node->absorbed[i], order, n);
}

/*
 * ikkbz_tree_linearization
 *		Store the linearization for the start relation s, given the merged
 *		chains of its children.
 *
 * The cost is computed the same way as by ikkbz_chain_cost.
 */
static void
ikkbz_tree_linearization(IkkbzTree *tree, int s, int *chain, int len)
{
	IkkbzLinearization *lin = &tree->lins[s];
	bool	   *seen = palloc0_array(bool, tree->nnodes);
	double		T = 1.0;
	double		C = 0.0;
	int			n = 0;

	lin->start = s;
	lin->order = palloc_array(int, tree->nnodes);
	lin->order[n++] = s;

	for (int i = 0; i < len; i++)
	{
		IkkbzTreeNode *node = &tree->nodes[chain[i]];

		ikkbz_combine_costs(&T, &C, node->T, node->C);
		ikkbz_tree_expand(tree, chain[i], lin->order, &n);
	}

	lin->cost = tree->ctx->graph->card[s] * C;

	if (n != tree->nnodes)
		lindp_failure("LinDP++: linearization covers only %d of %d relations",
					  n, tree->nnodes);

	for (int i = 0; i < n; i++)
	{
		if (seen[lin->order[i]])
			lindp_failure("LinDP++: relation %d appears in the linearization repeatedly",
						  lin->order[i]);

		seen[lin->order[i]] = true;
	}

	pfree(seen);
}

/*
 * ikkbz_rotate
 *		Derive the linearization for the start relation c from the
 *		linearization for its neighbor r, by rotating the edge e = {r, c}
 *		(paper [3], Fig. 2).
 *
 * The linearization for r is given by the merged chains of the children of
 * r, i.e. the chain of c and the chains of the other children.  The
 * precedence graphs for r and c differ only in the direction of the edge
 * {r, c}, so the elements below r and c stay the same:
 *
 * 1. The merged chains of the children of c are the elements absorbed by c,
 *	  followed by the rest of the chain of c.
 *
 * 2. r becomes a child of c.  Its chain is r followed by the merged chains
 *	  of its other children, normalized.
 *
 * 3. The linearization for c is c followed by the chains of all its
 *	  children, merged.  The chains of the children other than r are merged
 *	  already, so they only need to be merged with the chain of r.
 *
 * The elements with the same rank have to be merged in the order of the
 * edges leading to the chains of the children of c, so the relations are
 * labeled by the edge on the path from c leading to them.
 *
 * The elements headed by relations other than r and c are reused, and only the
 * chain of r is normalized again, so the linearization is exactly the same.
 *
 * Returns the merged chains of the children of c.
 */
static int *
ikkbz_rotate(IkkbzTree *tree, int r, int c, int e, int *chain, int len,
			 int *newlen)
{
	IkkbzTreeNode *cnode = &tree->nodes[c];
	int		   *children = palloc_array(int, tree->nnodes);
	int		   *rest = palloc_array(int, len);
	int		   *rchain;
	int		   *result;
	int			nchildren;
	int			nrest = 0;
	int			nrchain;
	int			i = 0;
	int			j = 0;
	int			k = 0;
	bool		found = false;

	ikkbz_tree_label(tree, c);

	/* split the chain of c (labeled by other edges) from the others */
	memcpy(children, cnode->absorbed, sizeof(int) * cnode->nabsorbed);
	nchildren = cnode->nabsorbed;

	for (int p = 0; p < len; p++)
	{
		int			w = chain[p];

		if (w == c)
			found = true;
		else if (tree->label[w] == e)
			rest[nrest++] = w;
		else if (found)
			children[nchildren++] = w;
		else
			lindp_failure("LinDP++: relation %d precedes relation %d heading its chain",
						  w, c);
	}

	if (!found)
		lindp_failure("LinDP++: relation %d missing in the linearization", c);

	/* the chain of r, now a child of c */
	rchain = ikkbz_tree_normalize(tree, r, e, rest, nrest, &nrchain);

	/* merge it with the merged chains of the other children of c */
	result = palloc_array(int, nchildren + nrchain);

	while (i < nchildren || j < nrchain)
	{
		bool		take_child;

		if (j >= nrchain)
			take_child = true;
		else if (i >= nchildren)
			take_child = false;
		else
		{
			double		rank_child = ikkbz_tree_rank(tree, children[i]);
			double		rank_r = ikkbz_tree_rank(tree, rchain[j]);

			/* on a tie, the chain reached over the lower edge goes first */
			if (tree->label[children[i]] < e)
				take_child = !(rank_r < rank_child);
			else
				take_child = (rank_child < rank_r);
		}

		result[k++] = take_child ? children[i++] : rchain[j++];
	}

	pfree(children);
	pfree(rchain);
	*newlen = k;

	return result;
}

/*
 * ikkbz_do_rotations
 *		Derive the linearizations for the start relations in the subtrees of
 *		relation r (reached over the edge e, -1 for the first relation), by
 *		rotations, given the linearization for r.
 */
static void
ikkbz_do_rotations(IkkbzTree *tree, int r, int e, int *chain, int len)
{
	check_stack_depth();
	CHECK_FOR_INTERRUPTS();

	for (int i = 0; i < tree->nadj[r]; i++)
	{
		int			f = tree->adj[r][i];
		int			c = ikkbz_tree_other(tree, f, r);
		IkkbzTreeNode saved;
		int		   *cchain;
		int			clen;

		if (f == e)
			continue;

		/* c heads a different element in the subtree, restore it after */
		saved = tree->nodes[c];

		cchain = ikkbz_rotate(tree, r, c, f, chain, len, &clen);
		ikkbz_tree_linearization(tree, c, cchain, clen);
		ikkbz_do_rotations(tree, c, f, cchain, clen);

		pfree(cchain);
		tree->nodes[c] = saved;
	}
}

/*
 * ikkbz_reroot
 *		Compute the linearizations for all the start relations by re-rooting
 *		the precedence graph.
 *
 * Returns NULL if the spanning tree has edges that are not simple, or if
 * some ranks are not comparable.
 *
 * [3] considers only simple edges, and always re-root the precedence graph.
 * Falling back to computing the linearizations from scratch (for other spanning
 * trees, or for ranks that are not a number) is specific to this implementation.
 * With assertions enabled, the linearizations are cross-checked with the
 * computation from scratch, and have to be exactly the same.
 */
static IkkbzLinearization *
ikkbz_reroot(IkkbzContext *ctx)
{
	IkkbzTree  *tree = ikkbz_tree_create(ctx);
	int		   *chain;
	int			len;

	if (tree == NULL)
		return NULL;

	/* the linearization for the first relation */
	chain = ikkbz_build_chain(tree, 0, -1, &len);
	ikkbz_tree_linearization(tree, 0, chain, len);

	/* the linearizations for the other relations */
	ikkbz_do_rotations(tree, 0, -1, chain, len);

	if (tree->nan)
		return NULL;

#ifdef USE_ASSERT_CHECKING
	/* the linearizations must be the same as when computed from scratch */
	for (int s = 0; s < tree->nnodes; s++)
	{
		IkkbzLinearization lin;

		ikkbz_linearize_start(ctx, s, &lin);

		if (memcmp(lin.order, tree->lins[s].order,
				   sizeof(int) * tree->nnodes) != 0 ||
			memcmp(&lin.cost, &tree->lins[s].cost, sizeof(double)) != 0)
			lindp_failure("LinDP++: re-rooting changed the linearization for start relation %d",
						  s);
	}
#endif

	return tree->lins;
}

/*
 * lindp_linearizations
 *		Linearize the query graph using IKKBZ, for each start relation.
 *
 * IKKBZ-precedence is called as IKKBZ-precedence(Q, ∅, {s}, ∅) for each start
 * relation s, and the precedence graph is linearized.  With rerooting, if
 * the spanning tree has simple edges only, the linearizations are derived
 * from each other by rotations instead (see ikkbz_reroot), with the same
 * result.  The linearizations are returned ordered by the cost of the
 * left-deep plan, so the first one is the order produced by the original
 * IKKBZ algorithm.  At most nseeds linearizations are returned (0 means
 * all).
 *
 * Running DP only for the cheapest ones is much faster for large queries,
 * but may miss a better plan.  Linearizations with the same cost are ordered
 * by the start relation.
 *
 * The spanning tree must have been computed already.
 */
List *
lindp_linearizations(LinDPGraph *g, int nseeds, bool rerooting)
{
	IkkbzContext ctx;
	IkkbzLinearization *lins = NULL;
	List	   *result = NIL;
	ListCell   *lc;

	memset(&ctx, 0, sizeof(ctx));
	ctx.graph = g;
	ctx.edges = palloc_array(LinDPEdge *, list_length(g->edges));

	foreach(lc, g->edges)
	{
		LinDPEdge  *edge = (LinDPEdge *) lfirst(lc);

		if (edge->in_mst)
			ctx.edges[ctx.nedges++] = edge;
	}

	for (int i = 0; i < g->nnodes; i++)
		ctx.all = bms_add_member(ctx.all, i);

	if (rerooting)
		lins = ikkbz_reroot(&ctx);

	if (lins != NULL)
		elog(DEBUG1, "LinDP++ linearizations derived by re-rooting");
	else
	{
		lins = palloc_array(IkkbzLinearization, g->nnodes);

		for (int s = 0; s < g->nnodes; s++)
			ikkbz_linearize_start(&ctx, s, &lins[s]);
	}

	qsort(lins, g->nnodes, sizeof(IkkbzLinearization),
		  ikkbz_compare_linearizations);

	if (nseeds <= 0 || nseeds > g->nnodes)
		nseeds = g->nnodes;

	for (int i = 0; i < nseeds; i++)
	{
		result = lappend(result, lins[i].order);

		if (message_level_is_interesting(DEBUG1))
		{
			StringInfoData buf;

			initStringInfo(&buf);
			for (int j = 0; j < g->nnodes; j++)
				appendStringInfo(&buf, "%s%d", (j > 0) ? " " : "",
								 lins[i].order[j]);

			elog(DEBUG1, "LinDP++ linearization %d (start %d, cost %g): %s",
				 i, lins[i].start, lins[i].cost, buf.data);
		}
	}

	return result;
}
