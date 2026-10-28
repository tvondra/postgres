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
 *
 * Copyright (c) 2026, PostgreSQL Global Development Group
 *
 * contrib/lindp/lindp_ikkbz.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <float.h>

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
 * ikkbz_rank
 *		Rank of a chain element, (T - 1) / C.
 */
static double
ikkbz_rank(IkkbzItem *item)
{
	return (item->T - 1.0) / Max(item->C, DBL_MIN);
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
	item->T = a->T * b->T;
	item->C = a->C + a->T * b->C;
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

		C += T * item->C;
		T *= item->T;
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
 * lindp_linearizations
 *		Linearize the query graph using IKKBZ, for each start relation.
 *
 * IKKBZ-precedence is called as IKKBZ-precedence(Q, ∅, {s}, ∅) for each start
 * relation s, and the precedence graph is linearized.  The linearizations
 * are returned ordered by the cost of the left-deep plan, so the first one
 * is the order produced by the original IKKBZ algorithm.  At most nseeds
 * linearizations are returned (0 means all).
 *
 * Running DP only for the cheapest ones is much faster for large queries,
 * but may miss a better plan.  Linearizations with the same cost are ordered
 * by the start relation.
 *
 * The spanning tree must have been computed already.
 */
List *
lindp_linearizations(LinDPGraph *g, int nseeds)
{
	IkkbzContext ctx;
	IkkbzLinearization *lins;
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

	lins = palloc_array(IkkbzLinearization, g->nnodes);

	for (int s = 0; s < g->nnodes; s++)
	{
		IkkbzNode  *Pv;
		List	   *chain;

		/* IKKBZ-precedence(Q, ∅, {s}, ∅) */
		ctx.marked = NULL;
		Pv = ikkbz_precedence(&ctx, NULL, bms_make_singleton(s), NULL, NULL,
							  NULL);
		chain = ikkbz_linearize(Pv);

		lins[s].start = s;
		lins[s].order = ikkbz_chain_order(&ctx, chain);
		lins[s].cost = ikkbz_chain_cost(chain);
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
