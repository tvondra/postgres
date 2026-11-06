/*-------------------------------------------------------------------------
 *
 * lindp_graph.c
 *	  Query hypergraph construction and minimum spanning tree for LinDP++.
 *
 * The nodes of the query graph are the initial_rels passed to the join
 * search hook.  Edges are derived from:
 *
 * - join clauses between two nodes (have_relevant_joinclause), and pairs of
 *   nodes with a join order restriction (have_join_order_restriction),
 * - complex join clauses referencing three or more nodes (hyperedges),
 * - special (non-inner) joins, from root->join_info_list (hyperedges
 *   between the minimal left-hand and right-hand sides),
 * - lateral references (rel->lateral_relids).
 *
 * The minimal right-hand side of a special join has to be joined as a unit
 * before it can be joined to anything else (see join_is_legal), so we treat
 * it as a "rigid" set of nodes: every edge crossing the boundary of a rigid
 * set is extended to include the whole set on one side.  Such edges are
 * hyperedges, which makes IKKBZ treat the rigid set as a group, and so the
 * nodes of the rigid set end up adjacent in the linearization.
 *
 * Edges that are not derived from a special join are also extended so that
 * the join they represent does not conflict with the special joins.  This is
 * the rule simplification of [4], applied to the rule join_is_legal enforces.
 * The conflicts have to be folded into the hyperedges, because IKKBZ only
 * sees the hyperedges.
 * Lateral references are handled as "dependent joins", which have to be
 * joined to all the referenced nodes at once (see
 * lindp_collect_lateral_joins).
 *
 * This differs from the papers.  Both [1] and [2] assume the reordering
 * constraints of non-inner joins to be encoded in the hyperedges as described
 * in [4], by conflict detectors working on the operator tree.  Deriving the
 * hyperedges from the rule of join_is_legal (the rigid sets and the extension
 * of the edges), and the dependent joins, are specific to this implementation.
 * They are needed because join_is_legal is stricter than the edges of the
 * special joins alone.
 *
 * Copyright (c) 2026, PostgreSQL Global Development Group
 *
 * contrib/lindp/lindp_graph.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "common/hashfn.h"
#include "common/int.h"
#include "lib/stringinfo.h"
#include "lindp.h"
#include "miscadmin.h"
#include "optimizer/joininfo.h"
#include "optimizer/optimizer.h"
#include "optimizer/paths.h"
#include "utils/hsearch.h"

/* union-find structure, used to compute the spanning tree */
typedef struct LinDPUnionFind
{
	int		   *parent;
	int		   *size;
} LinDPUnionFind;

/*
 * Union-find with path halving and union by size.
 */
static LinDPUnionFind *
lindp_uf_create(int n)
{
	LinDPUnionFind *uf = palloc_object(LinDPUnionFind);

	uf->parent = palloc_array(int, n);
	uf->size = palloc_array(int, n);
	for (int i = 0; i < n; i++)
	{
		uf->parent[i] = i;
		uf->size[i] = 1;
	}

	return uf;
}

static int
lindp_uf_find(LinDPUnionFind *uf, int x)
{
	while (uf->parent[x] != x)
	{
		int			gp = uf->parent[uf->parent[x]];

		uf->parent[x] = gp;
		x = gp;
	}

	return x;
}

static int
lindp_uf_merge(LinDPUnionFind *uf, int x, int y)
{
	x = lindp_uf_find(uf, x);
	y = lindp_uf_find(uf, y);
	if (x == y)
		return x;

	if (uf->size[x] < uf->size[y])
	{
		int			tmp = x;

		x = y;
		y = tmp;
	}

	uf->parent[y] = x;
	uf->size[x] += uf->size[y];

	return x;
}

/*
 * lindp_uf_component
 *		Component containing all nodes of the set, or -1 if the nodes are
 *		not in the same component.
 */
static int
lindp_uf_component(LinDPUnionFind *uf, Bitmapset *nodes)
{
	int			result = -1;
	int			i = -1;

	while ((i = bms_next_member(nodes, i)) >= 0)
	{
		int			c = lindp_uf_find(uf, i);

		if (result >= 0 && c != result)
			return -1;
		result = c;
	}

	return result;
}

static Bitmapset *lindp_outer_join_nodes(LinDPGraph *g, int ojrelid,
										 bool *complete);

/*
 * lindp_relids_to_nodes
 *		Map a set of relids to the set of nodes covering them.
 *
 * Base relids map to the node containing them.  Outer join relids that are
 * not part of any node (because the outer join is formed by this join
 * search) are replaced by the nodes of the minimal inputs of the join, and
 * of the lower outer joins it commutes with per outer join identity 3
 * (commute_below_l).  When the join is pushed into the right-hand side of
 * such a lower join, add_outer_joins_to_relids() adds its relid only once
 * the lower join is performed, so a join rel including the relid has to
 * include the inputs of the lower join too.  Relids that can't be mapped
 * (rels outside this join search) are ignored, and *complete is set to false
 * (if not NULL).
 */
static Bitmapset *
lindp_relids_to_nodes(LinDPGraph *g, Relids relids, bool *complete)
{
	Bitmapset  *result = NULL;
	int			relid = -1;

	check_stack_depth();
	CHECK_FOR_INTERRUPTS();

	while ((relid = bms_next_member(relids, relid)) >= 0)
	{
		if (relid < g->nrelids && g->relid_node[relid] >= 0)
		{
			result = bms_add_member(result, g->relid_node[relid]);
			continue;
		}

		if (relid < g->nrelids && g->outer_joins[relid].sjinfo != NULL)
			result = bms_add_members(result,
									 lindp_outer_join_nodes(g, relid,
															complete));
		else if (complete != NULL)
			*complete = false;
	}

	return result;
}

/*
 * lindp_outer_join_nodes
 *		Map an outer join that is not part of any node to the set of nodes
 *		covering its inputs (see lindp_relids_to_nodes).
 *
 * The inputs of an outer join often include the relids of the outer joins
 * below it (e.g. the min_lefthand of a full join is the whole left input),
 * and those are mapped recursively.  Each outer join may be reached through
 * several outer joins above it, so the number of recursive calls could grow
 * exponentially with the depth of the nesting, and the relids of a single
 * join clause above k nested outer joins could take up to 2^k calls.  So the
 * nodes are computed only once per outer join, and remembered (with the
 * completeness flag) in the graph.  The mapping of relids to nodes does not
 * change once the graph is built, so the remembered nodes remain valid.
 *
 * The returned set must not be modified.
 */
static Bitmapset *
lindp_outer_join_nodes(LinDPGraph *g, int ojrelid, bool *complete)
{
	LinDPOuterJoin *oj;

	Assert(ojrelid > 0 && ojrelid < g->nrelids);
	oj = &g->outer_joins[ojrelid];
	Assert(oj->sjinfo != NULL);

	if (!oj->done)
	{
		Relids		inputs = bms_union(oj->sjinfo->min_lefthand,
									   oj->sjinfo->min_righthand);

		inputs = bms_add_members(inputs, oj->sjinfo->commute_below_l);

		/* the inputs include only lower outer joins, so this terminates */
		oj->complete = true;
		oj->nodes = lindp_relids_to_nodes(g, inputs, &oj->complete);
		oj->done = true;
	}

	if (!oj->complete && complete != NULL)
		*complete = false;

	return oj->nodes;
}

/*
 * lindp_nodes_to_relids
 *		Union of relids of a set of nodes.
 */
static Relids
lindp_nodes_to_relids(LinDPGraph *g, Bitmapset *nodes)
{
	Relids		result = NULL;
	int			i = -1;

	while ((i = bms_next_member(nodes, i)) >= 0)
		result = bms_add_members(result, g->rels[i]->relids);

	return result;
}

/*
 * lindp_nodes_to_string
 *		Format a set of nodes, for debugging messages.
 */
char *
lindp_nodes_to_string(LinDPGraph *g, Bitmapset *nodes)
{
	StringInfoData buf;
	int			i = -1;
	bool		first = true;

	initStringInfo(&buf);
	appendStringInfoChar(&buf, '{');
	while ((i = bms_next_member(nodes, i)) >= 0)
	{
		appendStringInfo(&buf, "%s%d", first ? "" : ",", i);
		first = false;
	}
	appendStringInfoChar(&buf, '}');

	return buf.data;
}

static int
lindp_compare_set_size(const ListCell *a, const ListCell *b)
{
	int			na = bms_num_members((Bitmapset *) lfirst(a));
	int			nb = bms_num_members((Bitmapset *) lfirst(b));

	return pg_cmp_s32(na, nb);
}

/*
 * lindp_lateral_refs
 *		Nodes referenced laterally by the node, except for references that
 *		are satisfied by performing a special join (with the node in the
 *		right-hand side) as a nestloop.
 *
 * The result may be the set in g->lateral_refs, so it must not be modified.
 */
static Bitmapset *
lindp_lateral_refs(LinDPGraph *g, int i)
{
	Bitmapset  *refs;
	ListCell   *lc;

	if (!g->root->hasLateralRTEs || g->lateral_refs[i] == NULL)
		return NULL;

	refs = g->lateral_refs[i];

	foreach(lc, g->special)
	{
		LinDPSpecialJoin *sj = (LinDPSpecialJoin *) lfirst(lc);

		if (!sj->lateral && bms_is_member(i, sj->rhs) &&
			bms_overlap(refs, sj->lhs))
		{
			if (refs == g->lateral_refs[i])
				refs = bms_copy(refs);
			refs = bms_del_members(refs, sj->lhs);
		}
	}

	return refs;
}

/*
 * lindp_lateral_refs_set
 *		Nodes outside the set referenced laterally by the nodes in the set
 *		(see lindp_lateral_refs).
 */
static Bitmapset *
lindp_lateral_refs_set(LinDPGraph *g, Bitmapset *nodes)
{
	Bitmapset  *refs = NULL;
	int			i = -1;

	while ((i = bms_next_member(nodes, i)) >= 0)
		refs = bms_add_members(refs, lindp_lateral_refs(g, i));

	return bms_del_members(refs, nodes);
}

/*
 * lindp_join_plus_rhs
 *		Extend the nodes by the right-hand sides of special joins with the
 *		left-hand side overlapping them, until nothing changes.
 *
 * The result includes the nodes that can only be joined after some of the
 * given nodes, just like join_plus_rhs in join_is_legal().
 */
static Bitmapset *
lindp_join_plus_rhs(List *special, Bitmapset *nodes)
{
	bool		changed;

	nodes = bms_copy(nodes);

	do
	{
		ListCell   *lc;

		changed = false;

		foreach(lc, special)
		{
			LinDPSpecialJoin *sj = (LinDPSpecialJoin *) lfirst(lc);

			/* ordering of full joins is predetermined */
			if (sj->jointype == JOIN_FULL)
				continue;

			if (bms_overlap(sj->lhs, nodes) && !bms_is_subset(sj->rhs, nodes))
			{
				nodes = bms_add_members(nodes, sj->rhs);
				changed = true;
			}
		}
	} while (changed);

	return nodes;
}

/*
 * lindp_joined_after
 *		Can the node only be joined after some nodes of the set?
 *
 * That's the case if the node depends on some nodes of the set, i.e. if
 * those have to be joined before the node can be joined to the set.  The
 * node depends on the nodes it references laterally (directly or not).  If
 * it's in the min_righthand of a special join, it can be joined to other
 * nodes only as part of the whole min_righthand, performing the special
 * join, so it depends on all nodes of the min_righthand and of the
 * min_lefthand.  Similarly, if it's in a rigid set (of a placeholder, or of
 * a special join not formed by this join search), it depends on all nodes
 * of the set, as those have to be joined as a unit.  And the dependencies
 * chain through other nodes, alternating between the lateral references and
 * the special joins (or the rigid sets).  For example, the node may be in
 * the min_righthand of a special join with the min_lefthand referencing the
 * set laterally, or together with a node referencing a node in the
 * min_righthand of another such special join.
 *
 * Special joins (or rigid sets) with the min_righthand overlapping the set
 * are ignored.  If the min_righthand contains the whole set, the node can be
 * joined to the set within it.  Otherwise one of the sets gets extended to
 * include the other one (see lindp_collect_special_joins), and the node is
 * added to the set only if that's still needed after that.  Full joins are
 * ignored too, as their ordering is predetermined.
 */
static bool
lindp_joined_after(LinDPGraph *g, List *all, int node, Bitmapset *set)
{
	Bitmapset  *before = bms_make_singleton(node);
	bool		changed;

	do
	{
		ListCell   *lc;
		int			i = -1;

		CHECK_FOR_INTERRUPTS();

		changed = false;

		while ((i = bms_next_member(before, i)) >= 0)
		{
			Bitmapset  *refs = lindp_lateral_refs(g, i);

			if (!bms_is_subset(refs, before))
			{
				before = bms_add_members(before, refs);
				changed = true;
			}
		}

		foreach(lc, all)
		{
			LinDPSpecialJoin *sj = (LinDPSpecialJoin *) lfirst(lc);

			if (sj->jointype == JOIN_FULL || !bms_overlap(sj->rhs, before) ||
				bms_overlap(sj->rhs, set))
				continue;

			if (!bms_is_subset(sj->rhs, before))
			{
				before = bms_add_members(before, sj->rhs);
				changed = true;
			}

			if (list_member_ptr(g->special, sj) &&
				!bms_is_subset(sj->lhs, before))
			{
				before = bms_add_members(before, sj->lhs);
				changed = true;
			}
		}

		if (bms_overlap(before, set))
			return true;
	} while (changed);

	return false;
}

/*
 * lindp_collect_special_joins
 *		Collect the special joins formed by this join search, and the
 *		minimal right-hand sides of special joins (rigid sets).
 *
 * join_is_legal() only allows a join overlapping the min_righthand of a
 * special join if it's either a subset of it, or if it performs the special
 * join (with the whole min_righthand on one side).  So the nodes of the
 * min_righthand have to form a contiguous interval of the linearization, or
 * the DP would not be able to construct a plan.
 *
 * The min_righthand may not be possible to join as a unit, though.  The
 * min_righthand of a left join may include only a part of the min_lefthand
 * of a lower special join, if the other part can be associated into the
 * right-hand side later (outer join identity 3).  For example, with special
 * joins (A leftjoin B) and ((A B) leftjoin C), the min_righthand of an upper
 * left join may be (A C) without B.  But C can't be joined to A without B,
 * so the right-hand side can only be built as (A B C).  So we extend each
 * min_righthand to a set that can be joined as a unit, by adding:
 *
 * - the whole min_righthand of other special joins it overlaps (unless it's
 *	 contained in it), as those have to be joined as a unit too, and
 *
 * - the whole min_lefthand of other special joins with the min_righthand
 *	 contained in the set, as the lower special join has to be performed
 *	 within the set, and
 *
 * - the whole min_righthand of other special joins (or placeholders, see
 *	 below) that have to be joined after some nodes of the set, if a node
 *	 referenced laterally from the set can only be joined after that
 *	 min_righthand.  That's the case if the min_lefthand overlaps the set, or
 *	 if some nodes of the min_righthand reference the set laterally.  Such
 *	 references can't be satisfied by joining the set (parameterized by the
 *	 reference) as a unit, because the referenced node needs some nodes from
 *	 the set first.  For example, with special joins (A leftjoin B) and
 *	 (A leftjoin (C D)), and C referencing B laterally, the min_righthand of
 *	 an upper left join may be (A C D), but it has to be built as (A B C D),
 *	 with B joined to A before joining (C D) - join_is_legal() would reject
 *	 joining A to (C D) first, as the reference to B could not be satisfied
 *	 later.  Similarly, with placeholders evaluated at (A C) and (B D), with
 *	 C referencing B and D referencing A laterally, the first set has to be
 *	 built as (A B C D), with (B D) joined to A before joining C.
 *
 * - the nodes referenced laterally from the set, that can only be joined
 *	 after some of the nodes in the set, for the same reason.  That's the
 *	 case if they reference some of the nodes in the set themselves (directly
 *	 or not), but also if they're in the min_righthand of a special join (or
 *	 in another rigid set) with other nodes that can only be joined after the
 *	 set, e.g. with the min_lefthand referencing the set (see
 *	 lindp_joined_after).  For example, if a placeholder (see below) is
 *	 evaluated at (A C), with C referencing B laterally and B referencing A,
 *	 the set has to be built as (A B C), with B joined to A before joining
 *	 C - join_is_legal() would reject joining C to A first, as C references
 *	 A only indirectly.  And with B on the nullable side of (D leftjoin B)
 *	 instead, and D referencing A, the set has to be built as (A B C D), as
 *	 B can only be joined after D (the min_lefthand of the special join is
 *	 added by the second rule).
 *
 * The extended sets are used for both the special joins and the rigid sets,
 * which is consistent with join_is_legal(), as the right-hand side of the
 * performed special join may include more than the min_righthand.  We never
 * extend the min_righthand to overlap the min_lefthand (or the nodes it
 * references laterally), though, as the set has to be joined to those as a
 * unit.  For example, if a placeholder evaluated at (C D) references B
 * laterally, with B referencing A, and another placeholder is evaluated at
 * (A D), the first set can't absorb (A D), as B has to be joined to A before
 * joining (C D).  But the second set is extended to (A B C D), with (C D)
 * nested in it.
 *
 * Similarly, we never extend the min_righthand of a special join beyond the
 * syntactic right-hand side of the join (syn_righthand).  join_is_legal()
 * rejects joining other nodes to (a part of) the min_righthand without
 * performing the special join, unless they can be associated into the
 * right-hand side (outer join identity 3), so the extended set might not be
 * possible to build as a unit.  Sets of placeholders (see below) are not
 * restricted this way, so if the min_righthand and a placeholder set depend
 * on each other, the placeholder set absorbs the min_righthand.  For example,
 * with a special join (Y leftjoin F), F referencing A laterally, and a
 * placeholder evaluated at (A C), with C referencing F, the third and fourth
 * rules would extend the min_righthand (F) to (A C F), as A can only be
 * joined as part of the placeholder set, after F.  But (A C) is outside the
 * right-hand side of the special join, so the placeholder set is extended to
 * (A C F Y) instead, with the special join performed within it.
 *
 * The min_lefthand may overlap the min_righthand of another special join,
 * without including its min_lefthand.  make_outerjoininfo() adds any full
 * join overlapping the left-hand side to the min_lefthand, so with special
 * joins (A leftjoin (B fulljoin C)) and ((A B C) semijoin D), and a join
 * clause of the semijoin referencing only D (e.g. after replacing a Var by a
 * constant), the min_lefthand of the semijoin is (B C).  But join_is_legal()
 * allows such a join only if the other special join was performed in one of
 * the inputs, or if the join can be associated into its min_righthand (outer
 * join identity 3).  That requires both joins to be left joins, the join
 * clause to be strict for the left-hand side, and the join not to need the
 * min_lefthand of the other special join.  Otherwise the other special join
 * has to be performed first, so we extend the min_lefthand by both its
 * sides.  Without that, IKKBZ could place D before A, and there would be no
 * valid join tree for the linearization.
 *
 * The nodes a placeholder with lateral references is evaluated at (if there
 * are multiple such nodes) are treated the same way as the min_righthand of
 * a special join, with the referenced nodes as the min_lefthand, except that
 * it's only a rigid set, not a special join.  create_lateral_join_info()
 * charges the references of such a placeholder to each of those base rels as
 * indirect references (lateral_relids, but not direct_lateral_relids), and
 * join_is_legal() rejects joining a rel to the rels it references only
 * indirectly.  The references become direct only for a join rel including
 * all the rels the placeholder is evaluated at (add_placeholders_to_joinrel),
 * so those have to be joined as a unit before joining the referenced nodes
 * (see lindp_collect_lateral_joins).  Otherwise each of the nodes would be a
 * separate dependent join, and joining any of them to the referenced nodes
 * would fail.  That's stricter than join_is_legal(), which only requires
 * the references to be direct for some of the rels on that side of a join.
 *
 * The rels a placeholder is evaluated at include the outer joins nulling the
 * Vars it uses, as it can't be evaluated below them.  Those are mapped to the
 * nodes of their minimal inputs, even if the placeholder uses Vars of a
 * single base rel.  For example, coalesce(c.y, a.y) with c on the nullable
 * side of (b LEFT JOIN c) is evaluated at {c, oj}, and the references to a
 * become direct only for a join rel including both b and c.  If the outer
 * join commutes with a lower left join per outer join identity 3, the nodes
 * include the inputs of the lower join too (see lindp_relids_to_nodes).  So
 * with ((d LEFT JOIN b) LEFT JOIN c ON b.x = c.x), the references become
 * direct only for a join rel including d, b and c, even if c is joined to b
 * first (as in d LEFT JOIN (b LEFT JOIN c)).
 *
 * The rigid sets are sorted by size, so that nested sets are processed
 * first.
 */
static void
lindp_collect_special_joins(LinDPGraph *g)
{
	List	   *all = NIL;
	ListCell   *lc;
	bool		changed;

	foreach(lc, g->root->join_info_list)
	{
		SpecialJoinInfo *sjinfo = (SpecialJoinInfo *) lfirst(lc);
		LinDPSpecialJoin *sj;
		Bitmapset  *lhs;
		Bitmapset  *rhs;
		bool		complete = true;

		lhs = lindp_relids_to_nodes(g, sjinfo->min_lefthand, &complete);
		rhs = lindp_relids_to_nodes(g, sjinfo->min_righthand, &complete);

		if (bms_is_empty(rhs))
			continue;

		sj = palloc_object(LinDPSpecialJoin);
		sj->jointype = sjinfo->jointype;
		sj->lateral = false;
		sj->lhs_strict = sjinfo->lhs_strict;
		sj->lhs = bms_del_members(lhs, rhs);
		sj->rhs = rhs;
		sj->syn_rhs = lindp_relids_to_nodes(g,
											bms_intersect(sjinfo->syn_righthand,
														  g->root->all_baserels),
											NULL);
		sj->syn_rhs = bms_add_members(sj->syn_rhs, rhs);

		all = lappend(all, sj);

		/*
		 * Remember special joins formed by this join search (and not already
		 * formed inside one of the nodes).  For the other ones we only care
		 * about the min_righthand.
		 */
		if (complete && !bms_is_empty(sj->lhs))
			g->special = lappend(g->special, sj);
	}

	/*
	 * Placeholders with lateral references, evaluated at multiple nodes. Just
	 * like create_lateral_join_info(), consider only base rels (not outer
	 * joins) referenced laterally, and ignore references to rels outside this
	 * join search.  The outer joins the placeholder is evaluated at are
	 * mapped to the nodes of their minimal inputs (see above).
	 *
	 * If none of the referenced rels is in this join search (e.g. if the rels
	 * of a LATERAL subquery are planned separately, because of
	 * join_collapse_limit or from_collapse_limit), the join of the nodes is
	 * parameterized by them as a whole, so the nodes can be joined in any
	 * order.  A rigid set is not needed then, and could force a crossproduct
	 * (see the lindp_lateral_phv_outside_search test).
	 */
	if (g->root->hasLateralRTEs)
	{
		foreach(lc, g->root->placeholder_list)
		{
			PlaceHolderInfo *phinfo = (PlaceHolderInfo *) lfirst(lc);
			LinDPSpecialJoin *sj;
			Bitmapset  *lhs;
			Bitmapset  *rhs;
			bool		complete = true;

			if (!bms_overlap(phinfo->ph_lateral, g->root->all_baserels))
				continue;

			rhs = lindp_relids_to_nodes(g, phinfo->ph_eval_at, &complete);
			lhs = lindp_relids_to_nodes(g,
										bms_intersect(phinfo->ph_lateral,
													  g->root->all_baserels),
										NULL);
			lhs = bms_del_members(lhs, rhs);

			if (!complete || bms_membership(rhs) != BMS_MULTIPLE ||
				bms_is_empty(lhs))
				continue;

			sj = palloc_object(LinDPSpecialJoin);
			sj->jointype = JOIN_INNER;
			sj->lateral = true;
			sj->lhs_strict = false;
			sj->lhs = lhs;
			sj->rhs = rhs;
			sj->syn_rhs = bms_add_range(NULL, 0, g->nnodes - 1);

			all = lappend(all, sj);
		}
	}

	/*
	 * Extend the right-hand sides to sets that can be joined as a unit, and
	 * the left-hand sides by the special joins that have to be performed
	 * first.
	 */
	do
	{
		changed = false;

		foreach(lc, all)
		{
			LinDPSpecialJoin *sj = (LinDPSpecialJoin *) lfirst(lc);
			Bitmapset  *before;
			Bitmapset  *refs;
			ListCell   *lc2;
			int			i;

			CHECK_FOR_INTERRUPTS();

			/* nodes that have to be joined before the set */
			before = bms_add_members(lindp_lateral_refs_set(g, sj->lhs),
									 sj->lhs);

			foreach(lc2, all)
			{
				LinDPSpecialJoin *sj2 = (LinDPSpecialJoin *) lfirst(lc2);
				Bitmapset  *add;

				if (sj2 == sj || !bms_overlap(sj->rhs, sj2->rhs) ||
					bms_is_subset(sj->rhs, sj2->rhs))
					continue;

				if (!bms_is_subset(sj2->rhs, sj->rhs))
					add = sj2->rhs;
				else if (list_member_ptr(g->special, sj2))
					add = sj2->lhs;
				else
					continue;

				if (bms_is_subset(add, sj->rhs) || bms_overlap(add, before) ||
					!bms_is_subset(add, sj->syn_rhs))
					continue;

				sj->rhs = bms_add_members(sj->rhs, add);
				changed = true;
			}

			/* nodes referenced laterally from the set */
			refs = lindp_lateral_refs_set(g, sj->rhs);

			if (bms_is_empty(refs))
				continue;

			foreach(lc2, all)
			{
				LinDPSpecialJoin *sj2 = (LinDPSpecialJoin *) lfirst(lc2);

				if (sj2 == sj || sj2->jointype == JOIN_FULL ||
					bms_is_subset(sj2->rhs, sj->rhs) ||
					bms_overlap(sj2->rhs, before) ||
					!bms_is_subset(sj2->rhs, sj->syn_rhs))
					continue;

				/* does sj2 have to be joined after some nodes of the set? */
				if (!bms_overlap(sj2->lhs, sj->rhs) &&
					!bms_overlap(lindp_lateral_refs_set(g, sj2->rhs), sj->rhs))
					continue;

				/* can the referenced nodes be joined before sj2? */
				if (!bms_overlap(lindp_join_plus_rhs(all, sj2->rhs), refs))
					continue;

				sj->rhs = bms_add_members(sj->rhs, sj2->rhs);
				changed = true;
			}

			/* referenced nodes that can only be joined after the set */
			i = -1;
			while ((i = bms_next_member(refs, i)) >= 0)
			{
				if (bms_is_member(i, sj->rhs) || bms_is_member(i, before) ||
					!bms_is_member(i, sj->syn_rhs) ||
					!lindp_joined_after(g, all, i, sj->rhs))
					continue;

				sj->rhs = bms_add_member(sj->rhs, i);
				changed = true;
			}
		}

		/*
		 * special joins that have to be performed before the special join
		 * (g->special has no dependent joins yet)
		 */
		foreach(lc, g->special)
		{
			LinDPSpecialJoin *sj = (LinDPSpecialJoin *) lfirst(lc);
			ListCell   *lc2;

			CHECK_FOR_INTERRUPTS();

			foreach(lc2, g->special)
			{
				LinDPSpecialJoin *sj2 = (LinDPSpecialJoin *) lfirst(lc2);
				Bitmapset  *add;

				if (sj2 == sj || !bms_overlap(sj->lhs, sj2->rhs))
					continue;

				add = bms_union(sj2->lhs, sj2->rhs);
				if (bms_is_subset(add, sj->lhs) || bms_overlap(add, sj->rhs))
					continue;

				/* outer join identity 3 */
				if (sj->jointype == JOIN_LEFT && sj->lhs_strict &&
					sj2->jointype == JOIN_LEFT &&
					!bms_overlap(sj->lhs, sj2->lhs) &&
					!bms_overlap(sj->rhs, sj2->lhs))
					continue;

				sj->lhs = bms_add_members(sj->lhs, add);
				changed = true;
			}
		}
	} while (changed);

	foreach(lc, all)
	{
		Bitmapset  *rhs = ((LinDPSpecialJoin *) lfirst(lc))->rhs;
		ListCell   *lc2;
		bool		found = false;

		/* trivially contiguous */
		if (bms_num_members(rhs) < 2 || bms_num_members(rhs) == g->nnodes)
			continue;

		foreach(lc2, g->rigid)
		{
			if (bms_equal(rhs, (Bitmapset *) lfirst(lc2)))
			{
				found = true;
				break;
			}
		}

		if (!found)
			g->rigid = lappend(g->rigid, rhs);
	}

	list_sort(g->rigid, lindp_compare_set_size);
}

/*
 * lindp_add_dependent_join
 *		Add a dependent join of the "rhs" nodes on the "lhs" nodes, merging
 *		it with an existing dependent join for the same rhs.
 */
static void
lindp_add_dependent_join(LinDPGraph *g, Bitmapset *lhs, Bitmapset *rhs)
{
	LinDPSpecialJoin *sj;
	ListCell   *lc;

	foreach(lc, g->special)
	{
		sj = (LinDPSpecialJoin *) lfirst(lc);

		if (sj->lateral && bms_equal(sj->rhs, rhs))
		{
			sj->lhs = bms_add_members(sj->lhs, lhs);
			return;
		}
	}

	sj = palloc_object(LinDPSpecialJoin);
	sj->jointype = JOIN_INNER;
	sj->lateral = true;
	sj->lhs_strict = false;
	sj->lhs = bms_copy(lhs);
	sj->rhs = bms_copy(rhs);
	sj->syn_rhs = NULL;

	g->special = lappend(g->special, sj);
}

/*
 * lindp_collect_lateral_joins
 *		Collect the dependent joins implied by lateral references.
 *
 * A node with lateral references has to be joined to the referenced nodes as
 * the inner side of a nestloop.  The standard join search also allows joining
 * it to other nodes first (the join rel inherits the parameterization), as
 * long as join_is_legal() can prove the parameterization can be satisfied
 * later, and as long as it does not need a placeholder that can't be computed
 * yet (have_dangerous_phv).  That depends on the special joins and on the
 * placeholders in non-trivial ways, so we use a simpler (and stricter) rule
 * instead: a node with lateral references is a dependent join, and it has to
 * be joined to a set containing all the referenced nodes, just like the
 * min_righthand of a special join has to be joined to a set containing the
 * min_lefthand.
 *
 * If the node is part of a rigid set, and the referenced nodes are outside
 * of it, the whole rigid set has to be joined to them (the joins within the
 * rigid set may be parameterized).  So we walk the rigid sets containing the
 * node, from the smallest one, and the references to nodes in the rigid set
 * (but outside the smaller ones) make a dependent join of the smaller rigid
 * set (or the node itself).  The remaining references make a dependent join
 * of the largest rigid set.
 *
 * This also handles the indirect references of the nodes a placeholder with
 * lateral references is evaluated at, as those nodes form a rigid set (see
 * lindp_collect_special_joins), and so the references make a dependent join
 * of that rigid set (or a larger one), not of the individual nodes.
 *
 * References to nodes in the min_lefthand of a special join with the node on
 * the right-hand side are not included, those are satisfied by performing
 * the special join as a nestloop.
 */
static void
lindp_collect_lateral_joins(LinDPGraph *g)
{
	if (!g->root->hasLateralRTEs)
		return;

	for (int i = 0; i < g->nnodes; i++)
	{
		Bitmapset  *refs = bms_copy(lindp_lateral_refs(g, i));
		Bitmapset  *unit;
		ListCell   *lc;

		if (bms_is_empty(refs))
			continue;

		/* the rigid sets are sorted by size, so nested sets come first */
		unit = bms_make_singleton(i);
		foreach(lc, g->rigid)
		{
			Bitmapset  *rigid = (Bitmapset *) lfirst(lc);
			Bitmapset  *inner;

			if (!bms_is_member(i, rigid))
				continue;

			inner = bms_intersect(refs, rigid);
			if (!bms_is_empty(inner))
			{
				lindp_add_dependent_join(g, inner, unit);
				refs = bms_del_members(refs, inner);
			}

			unit = bms_add_members(unit, rigid);
		}

		if (!bms_is_empty(refs))
			lindp_add_dependent_join(g, refs, unit);
	}
}

/*
 * lindp_close_rigid_sets
 *		Extend the sides of an edge so that it does not split a rigid set.
 *
 * If an edge connects nodes inside a rigid set with nodes outside of it, the
 * whole rigid set has to be available on that side before the edge can be
 * used.  If both sides intersect the rigid set, the rigid set becomes the
 * right side and everything else the left side.
 *
 * Returns true if the edge was changed.
 */
static bool
lindp_close_rigid_sets(LinDPGraph *g, Bitmapset **left, Bitmapset **right)
{
	bool		changed = false;
	ListCell   *lc;

	foreach(lc, g->rigid)
	{
		Bitmapset  *rigid = (Bitmapset *) lfirst(lc);
		bool		in_left = bms_overlap(*left, rigid);
		bool		in_right = bms_overlap(*right, rigid);

		if (in_left && in_right)
		{
			Bitmapset  *all = bms_union(*left, *right);

			/* edge inside the rigid set */
			if (bms_is_subset(all, rigid))
				continue;

			*left = bms_del_members(all, rigid);
			*right = bms_copy(rigid);
			changed = true;
		}
		else if (in_left && !bms_is_subset(rigid, *left))
		{
			*left = bms_add_members(*left, rigid);
			changed = true;
		}
		else if (in_right && !bms_is_subset(rigid, *right))
		{
			*right = bms_add_members(*right, rigid);
			changed = true;
		}
	}

	return changed;
}

/*
 * lindp_merge_set
 *		Merge all nodes of the set into a single component.
 */
static void
lindp_merge_set(LinDPUnionFind *uf, Bitmapset *nodes)
{
	int			first = bms_next_member(nodes, -1);
	int			i = first;

	while ((i = bms_next_member(nodes, i)) >= 0)
		lindp_uf_merge(uf, first, i);
}

/*
 * lindp_touches_set
 *		Does an edge with the given nodes touch the set, without being
 *		contained in it?
 */
static inline bool
lindp_touches_set(Bitmapset *nodes, Bitmapset *set)
{
	return bms_overlap(nodes, set) && !bms_is_subset(nodes, set);
}

/* sides of a join, used by lindp_split_within */
#define LINDP_SIDE_LEFT		1
#define LINDP_SIDE_RIGHT	2
#define LINDP_SIDE_BOTH		(LINDP_SIDE_LEFT | LINDP_SIDE_RIGHT)

/*
 * lindp_close_nodes
 *		Extend a set of nodes by the special joins (and rigid sets) it
 *		touches, until nothing changes.
 *
 * A set of nodes touches a special join if it overlaps the min_righthand
 * without being contained in it.  join_is_legal() only allows such a join if
 * it performs the special join, or if the special join is performed within
 * one of the inputs, so the min_lefthand and min_righthand are added (the
 * rule simplification of [4]).  This ignores the exceptions in
 * join_is_legal(), e.g. the unique-ified right-hand side of a semijoin joined
 * to less than the min_lefthand, so such joins are not considered.
 */
static Bitmapset *
lindp_close_nodes(LinDPGraph *g, Bitmapset *nodes)
{
	bool		changed;

	do
	{
		ListCell   *lc;

		changed = false;

		foreach(lc, g->special)
		{
			LinDPSpecialJoin *sj = (LinDPSpecialJoin *) lfirst(lc);

			if (!lindp_touches_set(nodes, sj->rhs))
				continue;

			if (!bms_is_subset(sj->lhs, nodes) ||
				!bms_is_subset(sj->rhs, nodes))
			{
				nodes = bms_add_members(nodes, sj->lhs);
				nodes = bms_add_members(nodes, sj->rhs);
				changed = true;
			}
		}

		foreach(lc, g->rigid)
		{
			Bitmapset  *rigid = (Bitmapset *) lfirst(lc);

			if (lindp_touches_set(nodes, rigid) &&
				!bms_is_subset(rigid, nodes))
			{
				nodes = bms_add_members(nodes, rigid);
				changed = true;
			}
		}
	} while (changed);

	return nodes;
}

/*
 * lindp_close_ties
 *		Merge nodes that have to be on the same side of a join of the nodes
 *		into components.
 *
 * The min_lefthand of each special join touched by the join has to be on a
 * single side (whether the join performs the special join, or the special
 * join is performed within one of the inputs), and so does the min_righthand
 * and each rigid set.  With merge_sides, the min_lefthand and min_righthand
 * of each touched special join are merged too, i.e. all the special joins
 * have to be performed within one of the sides.
 */
static LinDPUnionFind *
lindp_close_ties(LinDPGraph *g, Bitmapset *nodes, bool merge_sides)
{
	LinDPUnionFind *uf = lindp_uf_create(g->nnodes);
	ListCell   *lc;

	foreach(lc, g->special)
	{
		LinDPSpecialJoin *sj = (LinDPSpecialJoin *) lfirst(lc);

		if (!lindp_touches_set(nodes, sj->rhs))
			continue;

		lindp_merge_set(uf, sj->lhs);
		lindp_merge_set(uf, sj->rhs);

		if (merge_sides)
			lindp_uf_merge(uf, bms_next_member(sj->lhs, -1),
						   bms_next_member(sj->rhs, -1));
	}

	foreach(lc, g->rigid)
	{
		Bitmapset  *rigid = (Bitmapset *) lfirst(lc);

		if (lindp_touches_set(nodes, rigid))
			lindp_merge_set(uf, rigid);
	}

	return uf;
}

/*
 * lindp_split_within
 *		Split the nodes into two sides, so that all the touched special joins
 *		are performed within one of the sides.
 *
 * The components with nodes from the original left side go to the left side,
 * the remaining components go to the right side.  If a component has nodes
 * from both original sides, the edge does not represent such a join (the
 * original sides are joined within one of the inputs).  In strict mode that's
 * a failure, otherwise the component goes to the right side (or to the left
 * side, if the left side would be empty).
 */
static bool
lindp_split_within(LinDPGraph *g, Bitmapset *nodes, bool strict,
				   Bitmapset **left, Bitmapset **right)
{
	LinDPUnionFind *uf = lindp_close_ties(g, nodes, true);
	int		   *side = palloc0_array(int, g->nnodes);
	Bitmapset  *new_left = NULL;
	Bitmapset  *new_right = NULL;
	Bitmapset  *conflict = NULL;
	int			i;

	i = -1;
	while ((i = bms_next_member(*left, i)) >= 0)
		side[lindp_uf_find(uf, i)] |= LINDP_SIDE_LEFT;

	i = -1;
	while ((i = bms_next_member(*right, i)) >= 0)
		side[lindp_uf_find(uf, i)] |= LINDP_SIDE_RIGHT;

	i = -1;
	while ((i = bms_next_member(nodes, i)) >= 0)
	{
		int			s = side[lindp_uf_find(uf, i)];

		if (s == LINDP_SIDE_BOTH)
			conflict = bms_add_member(conflict, i);
		else if (s == LINDP_SIDE_LEFT)
			new_left = bms_add_member(new_left, i);
		else
			new_right = bms_add_member(new_right, i);
	}

	if (conflict != NULL)
	{
		if (strict)
			return false;

		if (new_left == NULL)
			new_left = conflict;
		else
			new_right = bms_add_members(new_right, conflict);
	}

	if (bms_is_empty(new_left) || bms_is_empty(new_right))
		return false;

	*left = new_left;
	*right = new_right;

	return true;
}

/*
 * lindp_split_perform
 *		Split the nodes into two sides, so that the join performs one of the
 *		touched special joins, with all the other touched special joins
 *		performed within one of the sides.
 *
 * The min_righthand of the performed special join (with the original right
 * side, or the original left side) is one side of the join, everything else
 * is the other side.  The min_righthand must not be tied to any other nodes.
 * Special joins with the same min_righthand (dependent joins of the same
 * rigid set) are performed by the same join.
 */
static bool
lindp_split_perform(LinDPGraph *g, Bitmapset *nodes,
					Bitmapset **left, Bitmapset **right)
{
	LinDPUnionFind *uf = lindp_close_ties(g, nodes, false);

	/* prefer keeping the original right side on the right */
	for (int pass = 0; pass < 2; pass++)
	{
		Bitmapset  *keep = (pass == 0) ? *right : *left;
		ListCell   *lc;

		foreach(lc, g->special)
		{
			LinDPSpecialJoin *sj = (LinDPSpecialJoin *) lfirst(lc);
			Bitmapset  *other;
			ListCell   *lc2;
			bool		valid = true;
			int			c;
			int			i;

			if (!lindp_touches_set(nodes, sj->rhs) ||
				!bms_is_subset(keep, sj->rhs))
				continue;

			/* the min_righthand has to be a whole component */
			c = lindp_uf_component(uf, sj->rhs);
			if (c < 0)
				continue;

			i = -1;
			while ((i = bms_next_member(nodes, i)) >= 0)
			{
				if (lindp_uf_find(uf, i) == c && !bms_is_member(i, sj->rhs))
				{
					valid = false;
					break;
				}
			}

			other = bms_difference(nodes, sj->rhs);
			if (!valid || bms_is_empty(other))
				continue;

			foreach(lc2, g->special)
			{
				LinDPSpecialJoin *sj2 = (LinDPSpecialJoin *) lfirst(lc2);
				Bitmapset  *all;

				if (!lindp_touches_set(nodes, sj2->rhs) ||
					bms_equal(sj2->rhs, sj->rhs))
					continue;

				all = bms_union(sj2->lhs, sj2->rhs);
				if (!bms_is_subset(all, other) &&
					!bms_is_subset(all, sj->rhs))
				{
					valid = false;
					break;
				}
			}

			if (!valid)
				continue;

			if (pass == 0)
			{
				*left = other;
				*right = bms_copy(sj->rhs);
			}
			else
			{
				*left = bms_copy(sj->rhs);
				*right = other;
			}

			return true;
		}
	}

	return false;
}

/*
 * lindp_close_edge
 *		Extend the sides of an edge so that the join it represents does not
 *		conflict with the special joins (and dependent joins).
 *
 * join_is_legal() rejects a join overlapping the min_righthand of a special
 * join, unless the join is within the min_righthand, performs the special
 * join (min_lefthand in one input, min_righthand in the other), or the
 * special join was already performed within one of the inputs.
 *
 * Join clauses evaluated above an outer join have the outer join in their
 * required_relids, so their edges already cover the whole special join.  But
 * that's not the case for lateral references, nor for the pairs of nodes the
 * standard join search would consider joining.  Their edges are extended in
 * three steps:
 *
 * 1) The nodes of the edge are extended by all special joins (and rigid sets)
 *	  the edge touches, until nothing changes (see lindp_close_nodes).
 *
 * 2) The min_lefthand and min_righthand of those special joins (and the rigid
 *	  sets) are merged into components, that have to stay on one side.
 *
 * 3) The nodes are split into two sides, so that the original sides of the
 *	  edge are on different sides of the join and the join is legal, i.e. it
 *	  either performs all the touched special joins within the sides, or it
 *	  performs exactly one of them.  If neither is possible, the original
 *	  sides are allowed to end up on the same side of the join.  This
 *	  differs from [4], which takes the sides from the operator tree, but
 *	  the planner flattens the inner joins.
 *
 * Returns false if the edge can't represent any valid join.
 */
static bool
lindp_close_edge(LinDPGraph *g, Bitmapset **left, Bitmapset **right)
{
	Bitmapset  *nodes = lindp_close_nodes(g, bms_union(*left, *right));

	if (lindp_split_within(g, nodes, true, left, right))
		return true;

	if (lindp_split_perform(g, nodes, left, right))
		return true;

	return lindp_split_within(g, nodes, false, left, right);
}

/*
 * lindp_lateral_affected
 *		Does a join of the nodes touch a dependent join, without containing
 *		all the referenced nodes?
 */
static bool
lindp_lateral_affected(LinDPGraph *g, Bitmapset *nodes)
{
	ListCell   *lc;

	foreach(lc, g->special)
	{
		LinDPSpecialJoin *sj = (LinDPSpecialJoin *) lfirst(lc);

		if (sj->lateral && lindp_touches_set(nodes, sj->rhs) &&
			!bms_is_subset(sj->lhs, nodes))
			return true;
	}

	return false;
}

/*
 * lindp_find_edge
 *		Find an existing edge with the same (or swapped) sides.
 */
static int
lindp_find_edge(LinDPGraph *g, Bitmapset *left, Bitmapset *right,
				bool *swapped)
{
	ListCell   *lc;

	*swapped = false;

	if (bms_membership(left) == BMS_SINGLETON &&
		bms_membership(right) == BMS_SINGLETON)
	{
		int			u = bms_singleton_member(left);
		int			w = bms_singleton_member(right);
		int			idx = g->pair_edge[u * g->nnodes + w];

		if (idx >= 0)
			*swapped = !bms_equal(lindp_get_edge(g, idx)->left, left);

		return idx;
	}

	foreach(lc, g->edges)
	{
		LinDPEdge  *edge = (LinDPEdge *) lfirst(lc);

		if (bms_equal(edge->left, left) && bms_equal(edge->right, right))
			return foreach_current_index(lc);

		if (bms_equal(edge->left, right) && bms_equal(edge->right, left))
		{
			*swapped = true;
			return foreach_current_index(lc);
		}
	}

	return -1;
}

/*
 * lindp_close_sides
 *		Extend the sides of an edge (U, W) of the given kind, so that it
 *		respects the rigid sets and the special joins.
 *
 * Returns false if the edge is degenerate (empty or overlapping sides), i.e.
 * when it does not represent any valid join.
 */
static bool
lindp_close_sides(LinDPGraph *g, LinDPEdgeKind kind,
				  Bitmapset **left, Bitmapset **right)
{
	CHECK_FOR_INTERRUPTS();

	*left = bms_copy(*left);
	*right = bms_copy(*right);

	/*
	 * The special join edges only have to respect the rigid sets, their
	 * ordering is determined by the minimal sides (with the min_lefthand
	 * including the special joins that have to be performed first, see
	 * lindp_collect_special_joins, while join_is_legal() allows to associate
	 * left joins into the min_righthand of other left joins).  Other edges
	 * have to respect the special joins too.
	 *
	 * But if the special join touches a dependent join without the referenced
	 * nodes, the edge has to wait for them, e.g. for a lateral reference to
	 * the right-hand side of an earlier left join.  If the full closure
	 * fails, we keep the edge respecting just the rigid sets.
	 */
	if (kind == LINDP_EDGE_SPECIAL)
	{
		for (int loops = 0; lindp_close_rigid_sets(g, left, right); loops++)
		{
			/* should converge quickly (the rigid sets are usually nested) */
			if (loops >= 100)
			{
				Assert(false);
				break;
			}
		}

		if (lindp_lateral_affected(g, bms_union(*left, *right)))
		{
			Bitmapset  *closed_left = *left;
			Bitmapset  *closed_right = *right;

			if (lindp_close_edge(g, &closed_left, &closed_right))
			{
				*left = closed_left;
				*right = closed_right;
			}
		}
	}
	else if (!lindp_close_edge(g, left, right))
		return false;

	return !bms_is_empty(*left) && !bms_is_empty(*right) &&
		!bms_overlap(*left, *right);
}

/*
 * lindp_insert_edge
 *		Insert an edge (U, W) into the query graph, return its index.
 *
 * If an edge with the same sides already exists, the clauses are merged into
 * it, and it gets the higher of the two kinds.
 */
static int
lindp_insert_edge(LinDPGraph *g, LinDPEdgeKind kind, JoinType jointype,
				  Bitmapset *left, Bitmapset *right, List *clauses)
{
	LinDPEdge  *edge;
	bool		swapped;
	int			idx;

	idx = lindp_find_edge(g, left, right, &swapped);
	if (idx >= 0)
	{
		edge = lindp_get_edge(g, idx);
		edge->clauses = list_concat_unique_ptr(edge->clauses, clauses);

		if (kind > edge->kind)
		{
			edge->kind = kind;
			edge->jointype = jointype;

			/* keep the orientation of the higher-priority edge */
			if (swapped)
			{
				edge->left = left;
				edge->right = right;
			}
		}

		return idx;
	}

	edge = palloc0_object(LinDPEdge);
	edge->kind = kind;
	edge->jointype = jointype;
	edge->left = left;
	edge->right = right;
	edge->clauses = list_copy(clauses);
	edge->selectivity = 1.0;
	edge->in_mst = false;

	g->edges = lappend(g->edges, edge);
	idx = list_length(g->edges) - 1;

	if (lindp_edge_is_simple(edge))
	{
		int			u = bms_singleton_member(left);
		int			w = bms_singleton_member(right);

		g->pair_edge[u * g->nnodes + w] = idx;
		g->pair_edge[w * g->nnodes + u] = idx;
	}

	return idx;
}

/*
 * lindp_add_edge
 *		Add an edge (U, W) to the query graph, return its index.
 *
 * The sides are first extended so that the edge respects the rigid sets and
 * the special joins.  Returns -1 if the edge does not represent any valid
 * join.
 */
static int
lindp_add_edge(LinDPGraph *g, LinDPEdgeKind kind, JoinType jointype,
			   Bitmapset *left, Bitmapset *right, List *clauses)
{
	if (!lindp_close_sides(g, kind, &left, &right))
		return -1;

	return lindp_insert_edge(g, kind, jointype, left, right, clauses);
}

/*
 * lindp_add_special_edges
 *		Add a hyperedge (min_lefthand, min_righthand) for each special join
 *		formed by this join search.
 */
static void
lindp_add_special_edges(LinDPGraph *g)
{
	ListCell   *lc;

	foreach(lc, g->special)
	{
		LinDPSpecialJoin *sj = (LinDPSpecialJoin *) lfirst(lc);

		/* dependent joins get lateral edges */
		if (sj->lateral)
			continue;

		lindp_add_edge(g, LINDP_EDGE_SPECIAL, sj->jointype, sj->lhs, sj->rhs,
					   NIL);
	}
}

/*
 * lindp_add_lateral_edges
 *		Add a hyperedge (lateral_relids, rel) for each node with lateral
 *		references to other nodes.
 */
static void
lindp_add_lateral_edges(LinDPGraph *g)
{
	if (!g->root->hasLateralRTEs)
		return;

	for (int i = 0; i < g->nnodes; i++)
	{
		Bitmapset  *refs = g->lateral_refs[i];
		int			idx PG_USED_FOR_ASSERTS_ONLY;

		if (bms_is_empty(refs))
			continue;

		idx = lindp_add_edge(g, LINDP_EDGE_LATERAL, JOIN_INNER, refs,
							 bms_make_singleton(i), NIL);

		/*
		 * Every lateral reference has to be satisfiable by some join (the
		 * rigid sets and dependent joins are built to make it so).  Losing
		 * the edge would allow linearizations without a valid join tree.
		 */
		Assert(idx >= 0);
	}
}

/*
 * lindp_add_clause_edges
 *		Add edges for join clauses in the joininfo lists of the nodes.
 *
 * A clause referencing two nodes produces a simple edge, a clause
 * referencing more nodes produces a hyperedge (split by the operands of the
 * clause, if possible).
 */
static void
lindp_add_clause_edges(LinDPGraph *g)
{
	HASHCTL		ctl;
	HTAB	   *seen;

	ctl.keysize = sizeof(RestrictInfo *);
	ctl.entrysize = sizeof(RestrictInfo *);
	ctl.hcxt = CurrentMemoryContext;
	seen = hash_create("LinDP++ clauses", 256, &ctl,
					   HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);

	for (int i = 0; i < g->nnodes; i++)
	{
		ListCell   *lc;

		foreach(lc, g->rels[i]->joininfo)
		{
			RestrictInfo *rinfo = lfirst_node(RestrictInfo, lc);
			Bitmapset  *nodes;
			Bitmapset  *left;
			Bitmapset  *right;
			bool		complete = true;
			bool		found;

			hash_search(seen, &rinfo, HASH_ENTER, &found);
			if (found)
				continue;

			nodes = lindp_relids_to_nodes(g, rinfo->required_relids,
										  &complete);

			/* can't be evaluated by this join search */
			if (!complete || bms_num_members(nodes) < 2)
				continue;

			if (bms_num_members(nodes) == 2)
			{
				int			u = bms_next_member(nodes, -1);
				int			w = bms_next_member(nodes, u);

				lindp_add_edge(g, LINDP_EDGE_INNER, JOIN_INNER,
							   bms_make_singleton(u), bms_make_singleton(w),
							   list_make1(rinfo));
				continue;
			}

			left = bms_int_members(lindp_relids_to_nodes(g, rinfo->left_relids,
														 NULL), nodes);
			right = bms_int_members(lindp_relids_to_nodes(g, rinfo->right_relids,
														  NULL), nodes);

			if (!bms_is_empty(left) && !bms_is_empty(right) &&
				!bms_overlap(left, right))
			{
				/* nodes required by the clause go to the left side */
				left = bms_add_members(left,
									   bms_difference(nodes, right));
			}
			else
			{
				int			last = bms_prev_member(nodes, -1);

				right = bms_make_singleton(last);
				left = bms_del_member(bms_copy(nodes), last);
			}

			lindp_add_edge(g, LINDP_EDGE_COMPLEX, JOIN_INNER, left, right,
						   list_make1(rinfo));
		}
	}

	hash_destroy(seen);
}

/*
 * lindp_add_pair_edges
 *		Add simple edges for pairs of nodes the standard join search would
 *		consider joining.
 *
 * Join clauses derived from equivalence classes are not present in the
 * joininfo lists, so generate them for the pair (to get a selectivity).
 */
static void
lindp_add_pair_edges(LinDPGraph *g)
{
	PlannerInfo *root = g->root;

	for (int i = 0; i < g->nnodes; i++)
	{
		RelOptInfo *rel1 = g->rels[i];

		CHECK_FOR_INTERRUPTS();

		for (int j = i + 1; j < g->nnodes; j++)
		{
			RelOptInfo *rel2 = g->rels[j];
			List	   *clauses = NIL;

			if (!have_relevant_joinclause(root, rel1, rel2) &&
				!have_join_order_restriction(root, rel1, rel2))
				continue;

			if (rel1->has_eclass_joins && rel2->has_eclass_joins &&
				have_relevant_eclass_joinclause(root, rel1, rel2))
				clauses = generate_join_implied_equalities(root,
														   bms_union(rel1->relids,
																	 rel2->relids),
														   rel1->relids,
														   rel2, NULL);

			lindp_add_edge(g, LINDP_EDGE_INNER, JOIN_INNER,
						   bms_make_singleton(i), bms_make_singleton(j),
						   clauses);
		}
	}
}

/*
 * lindp_compute_selectivities
 *		Estimate selectivity of each edge, using the clauses assigned to it.
 */
static void
lindp_compute_selectivities(LinDPGraph *g)
{
	ListCell   *lc;

	foreach(lc, g->edges)
	{
		LinDPEdge  *edge = (LinDPEdge *) lfirst(lc);
		SpecialJoinInfo sjinfo;

		CHECK_FOR_INTERRUPTS();

		if (edge->clauses == NIL)
		{
			edge->selectivity = 1.0;
			continue;
		}

		init_dummy_sjinfo(&sjinfo, lindp_nodes_to_relids(g, edge->left),
						  lindp_nodes_to_relids(g, edge->right));

		edge->selectivity = clauselist_selectivity(g->root, edge->clauses, 0,
												   JOIN_INNER, &sjinfo);

		/* keep the IKKBZ ranks well-defined */
		edge->selectivity = Max(edge->selectivity, 1e-12);
		edge->selectivity = Min(edge->selectivity, 1.0);
	}
}

/*
 * lindp_get_inner_edge
 *		Return the simple inner join edge between two nodes, or NULL.
 */
static LinDPEdge *
lindp_get_inner_edge(LinDPGraph *g, int u, int w)
{
	int			idx = g->pair_edge[u * g->nnodes + w];
	LinDPEdge  *edge;

	if (idx < 0)
		return NULL;

	edge = lindp_get_edge(g, idx);

	return (edge->kind == LINDP_EDGE_INNER) ? edge : NULL;
}

/*
 * lindp_add_crossproduct_edges
 *		Add crossproduct edges for potentially beneficial crossproducts.
 *
 * This is the heuristic from Section 4 of [2]: for all pairs of neighboring
 * edges e1 = (u, v) and e2 = (v, w), add an artificial crossproduct edge
 * (u, w) with selectivity 1, if the crossproduct is smaller than the results
 * of both joins:
 *
 *		|u × w| < |u ⋈ v| ∧ |u × w| < |v ⋈ w|
 *
 * The text of [2] says the crossproduct edge is (v, w), which is a typo (see
 * the example in Fig. 7).
 *
 * This lets the DP bypass expensive joins with a large relation, by building
 * the crossproduct of small relations first.  Only paths of length two are
 * analyzed, which keeps the cost of the heuristic low.
 *
 * To not bypass non-inner joins by crossproducts, only paths of regular
 * (inner join) edges are considered.  The crossproduct edges are extended to
 * respect the special joins just like any other edge, and those that do not
 * remain simple are discarded.  That is specific to this implementation, as
 * is the lack of any updates of the edges for non-inner joins, which [1]
 * (Sec. 2) requires when adding crossproducts.  The paths of inner join
 * edges and join_is_legal guarantee the joins are valid anyway.
 *
 * The crossproduct edges never get into the minimum spanning tree (u and w
 * are connected through v by edges ordered before the crossproduct edge), so
 * they do not affect the linearization.  But the DP considers crossproducts
 * for ranges of the linearization where u and w are not connected otherwise.
 *
 * This differs from [2], which suggests using upper bounds of the
 * cardinalities, as crossproducts can be disastrous if the cardinalities are
 * underestimated.  We only have the estimates, so the heuristic can be
 * disabled by lindp.crossproducts.
 */
static void
lindp_add_crossproduct_edges(LinDPGraph *g)
{
	int			n = g->nnodes;
	int		   *neighbors = palloc_array(int, n);

	for (int v = 0; v < n; v++)
	{
		int			nneighbors = 0;

		CHECK_FOR_INTERRUPTS();

		/* nodes connected to v by inner join edges */
		for (int u = 0; u < n; u++)
		{
			if (lindp_get_inner_edge(g, u, v) != NULL)
				neighbors[nneighbors++] = u;
		}

		for (int a = 0; a < nneighbors; a++)
		{
			int			u = neighbors[a];
			LinDPEdge  *e1 = lindp_get_inner_edge(g, u, v);

			for (int b = a + 1; b < nneighbors; b++)
			{
				int			w = neighbors[b];
				LinDPEdge  *e2 = lindp_get_inner_edge(g, v, w);
				double		cross = g->card[u] * g->card[w];
				Bitmapset  *left;
				Bitmapset  *right;

				/* u and w are connected directly already */
				if (g->pair_edge[u * n + w] >= 0)
					continue;

				/* |u × w| < |u ⋈ v| ∧ |u × w| < |v ⋈ w| */
				if (cross >= g->card[u] * g->card[v] * e1->selectivity ||
					cross >= g->card[v] * g->card[w] * e2->selectivity)
					continue;

				left = bms_make_singleton(u);
				right = bms_make_singleton(w);

				if (!lindp_close_sides(g, LINDP_EDGE_CROSS, &left, &right) ||
					bms_membership(left) != BMS_SINGLETON ||
					bms_membership(right) != BMS_SINGLETON)
					continue;

				lindp_insert_edge(g, LINDP_EDGE_CROSS, JOIN_INNER,
								  left, right, NIL);
			}
		}
	}

	pfree(neighbors);
}

/*
 * lindp_build_graph
 *		Build the query hypergraph for the initial rels of a join search.
 */
LinDPGraph *
lindp_build_graph(PlannerInfo *root, List *initial_rels)
{
	LinDPGraph *g = palloc0_object(LinDPGraph);
	ListCell   *lc;
	int			n = list_length(initial_rels);

	g->root = root;
	g->nnodes = n;
	g->rels = palloc_array(RelOptInfo *, n);
	g->card = palloc_array(double, n);
	g->pair_edge = palloc_array(int, n * n);
	memset(g->pair_edge, -1, sizeof(int) * n * n);

	g->nrelids = root->simple_rel_array_size;
	g->relid_node = palloc_array(int, g->nrelids);
	memset(g->relid_node, -1, sizeof(int) * g->nrelids);
	g->outer_joins = palloc0_array(LinDPOuterJoin, g->nrelids);

	/* look up outer joins by relid (semijoins have no relid) */
	foreach(lc, root->join_info_list)
	{
		SpecialJoinInfo *sjinfo = (SpecialJoinInfo *) lfirst(lc);

		if (sjinfo->ojrelid == 0)
			continue;

		Assert(sjinfo->ojrelid < g->nrelids);
		Assert(g->outer_joins[sjinfo->ojrelid].sjinfo == NULL);
		g->outer_joins[sjinfo->ojrelid].sjinfo = sjinfo;
	}

	foreach(lc, initial_rels)
	{
		RelOptInfo *rel = (RelOptInfo *) lfirst(lc);
		int			i = foreach_current_index(lc);
		int			relid = -1;

		g->rels[i] = rel;
		g->card[i] = Max(rel->rows, 1.0);

		while ((relid = bms_next_member(rel->relids, relid)) >= 0)
		{
			Assert(relid < g->nrelids);
			g->relid_node[relid] = i;
		}
	}

	/*
	 * Map the lateral references of each node to nodes only once, as that's
	 * needed repeatedly while collecting the special joins.  References to
	 * rels outside this join search are ignored.
	 */
	if (root->hasLateralRTEs)
	{
		g->lateral_refs = palloc0_array(Bitmapset *, n);

		for (int i = 0; i < n; i++)
		{
			Bitmapset  *refs;

			refs = lindp_relids_to_nodes(g, g->rels[i]->lateral_relids, NULL);
			g->lateral_refs[i] = bms_del_member(refs, i);
		}
	}

	lindp_collect_special_joins(g);
	lindp_collect_lateral_joins(g);

	lindp_add_special_edges(g);
	lindp_add_lateral_edges(g);
	lindp_add_clause_edges(g);
	lindp_add_pair_edges(g);

	lindp_compute_selectivities(g);

	if (lindp_crossproducts)
		lindp_add_crossproduct_edges(g);

	return g;
}

typedef struct LinDPSortEdge
{
	Selectivity selectivity;
	int			index;
} LinDPSortEdge;

static int
lindp_compare_edges(const void *a, const void *b)
{
	const LinDPSortEdge *ea = (const LinDPSortEdge *) a;
	const LinDPSortEdge *eb = (const LinDPSortEdge *) b;

	if (ea->selectivity < eb->selectivity)
		return -1;
	if (ea->selectivity > eb->selectivity)
		return 1;

	return pg_cmp_s32(ea->index, eb->index);
}

/*
 * lindp_pick_endpoint
 *		Pick a node of a component as the endpoint of a crossproduct edge
 *		connecting the nodes in "nodes".
 *
 * Prefer nodes that are not inside a smaller rigid set (so that the edge
 * does not get extended to a hyperedge), and nodes with low cardinality.
 */
static int
lindp_pick_endpoint(LinDPGraph *g, LinDPUnionFind *uf, Bitmapset *nodes,
					int component)
{
	int			best = -1;
	bool		best_free = false;
	int			i = -1;

	while ((i = bms_next_member(nodes, i)) >= 0)
	{
		bool		is_free = true;
		ListCell   *lc;

		if (lindp_uf_find(uf, i) != component)
			continue;

		foreach(lc, g->rigid)
		{
			Bitmapset  *rigid = (Bitmapset *) lfirst(lc);

			if (bms_is_member(i, rigid) && bms_is_subset(rigid, nodes) &&
				!bms_equal(rigid, nodes))
			{
				is_free = false;
				break;
			}
		}

		if (best < 0 ||
			(is_free && !best_free) ||
			(is_free == best_free && g->card[i] < g->card[best]))
		{
			best = i;
			best_free = is_free;
		}
	}

	Assert(best >= 0);

	return best;
}

static void lindp_connect_nodes(LinDPGraph *g, LinDPUnionFind *uf,
								Bitmapset *nodes, int depth);

/*
 * lindp_connect_pair
 *		Try connecting the components of two nodes by a crossproduct edge.
 *
 * The crossproduct edge is extended to respect the rigid sets and the special
 * joins, just like any other edge, so its sides may need to be connected
 * first.  Returns false if the edge is not valid, or if it does not connect
 * two different components.
 */
static bool
lindp_connect_pair(LinDPGraph *g, LinDPUnionFind *uf, int u, int w,
				   int depth)
{
	Bitmapset  *left = bms_make_singleton(u);
	Bitmapset  *right = bms_make_singleton(w);
	LinDPEdge  *edge;
	int			idx;
	int			cl,
				cr;

	if (!lindp_close_sides(g, LINDP_EDGE_CROSS, &left, &right))
		return false;

	if (lindp_uf_component(uf, left) < 0)
		lindp_connect_nodes(g, uf, left, depth + 1);

	if (lindp_uf_component(uf, right) < 0)
		lindp_connect_nodes(g, uf, right, depth + 1);

	cl = lindp_uf_component(uf, left);
	cr = lindp_uf_component(uf, right);
	if (cl == cr)
		return false;

	idx = lindp_insert_edge(g, LINDP_EDGE_CROSS, JOIN_INNER, left, right, NIL);
	edge = lindp_get_edge(g, idx);
	lindp_uf_merge(uf, cl, cr);
	edge->in_mst = true;

	return true;
}

/*
 * lindp_connect_nodes
 *		Add crossproduct edges to connect a set of nodes into a single
 *		component of the spanning tree.
 *
 * Rigid sets inside the set are connected first, so that the crossproduct
 * edges (extended to cover the rigid sets) are applicable immediately.  For
 * each pair of components, we first try the preferred endpoints, and then
 * all the other pairs of nodes, until one of the crossproduct edges connects
 * the components.
 */
static void
lindp_connect_nodes(LinDPGraph *g, LinDPUnionFind *uf, Bitmapset *nodes,
					int depth)
{
	ListCell   *lc;
	int			first = bms_next_member(nodes, -1);
	int			i = first;

	check_stack_depth();

	/* each level of recursion connects a different set of nodes */
	if (depth > g->nnodes)
		lindp_failure("LinDP++: could not connect nodes %s",
					  lindp_nodes_to_string(g, nodes));

	foreach(lc, g->rigid)
	{
		Bitmapset  *rigid = (Bitmapset *) lfirst(lc);

		if (bms_is_subset(rigid, nodes) && !bms_equal(rigid, nodes) &&
			lindp_uf_component(uf, rigid) < 0)
			lindp_connect_nodes(g, uf, rigid, depth + 1);
	}

	while ((i = bms_next_member(nodes, i)) >= 0)
	{
		int			u,
					w;
		bool		connected;

		if (lindp_uf_find(uf, first) == lindp_uf_find(uf, i))
			continue;

		u = lindp_pick_endpoint(g, uf, nodes, lindp_uf_find(uf, first));
		w = lindp_pick_endpoint(g, uf, nodes, lindp_uf_find(uf, i));

		connected = lindp_connect_pair(g, uf, u, w, depth);

		u = -1;
		while (!connected && (u = bms_next_member(nodes, u)) >= 0)
		{
			if (lindp_uf_find(uf, u) != lindp_uf_find(uf, first))
				continue;

			w = -1;
			while (!connected && (w = bms_next_member(nodes, w)) >= 0)
			{
				if (lindp_uf_find(uf, w) != lindp_uf_find(uf, i))
					continue;

				lindp_connect_pair(g, uf, u, w, depth);
				connected = (lindp_uf_find(uf, first) == lindp_uf_find(uf, i));
			}
		}

		if (lindp_uf_find(uf, first) != lindp_uf_find(uf, i))
			lindp_failure("LinDP++: could not connect nodes %d and %d",
						  first, i);
	}
}

/*
 * lindp_compute_mst
 *		Compute the minimum spanning tree Q' of the query hypergraph.
 *
 * This is Kruskal's algorithm, with edges ordered by selectivity, generalized
 * to hypergraphs: a hyperedge is applicable only once all nodes on each side
 * are in the same component, so it is deferred until then.  When a merge makes
 * deferred hyperedges applicable, the scan resumes at the first deferred edge,
 * so that edges are still added in the order of selectivity.
 *
 * Edges of special joins and lateral references are kept even if they close
 * a cycle, because IKKBZ needs them to build groups for the rigid sets.
 *
 * If no deferred hyperedge can become applicable, the nodes of its sides are
 * connected using crossproduct edges.  Finally, the remaining components
 * (if the graph is not connected) are connected by crossproduct edges.
 *
 * Ties are broken by the order of the edges, not by the node numbers.  The
 * generalization to hyperedges is not described in [2].  As the rigid edges
 * may close cycles, the result may not be a tree (see ikkbz_solve_group and
 * ikkbz_edge_applies).
 */
void
lindp_compute_mst(LinDPGraph *g)
{
	LinDPUnionFind *uf = lindp_uf_create(g->nnodes);
	Bitmapset  *all = NULL;

	for (;;)
	{
		int			nedges = list_length(g->edges);
		LinDPSortEdge *order = palloc_array(LinDPSortEdge, nedges);
		int			first_pending = -1;
		int			pos;

		for (int i = 0; i < nedges; i++)
		{
			order[i].selectivity = lindp_get_edge(g, i)->selectivity;
			order[i].index = i;
		}
		qsort(order, nedges, sizeof(LinDPSortEdge), lindp_compare_edges);

		pos = 0;
		while (pos < nedges)
		{
			LinDPEdge  *edge = lindp_get_edge(g, order[pos].index);
			int			cu,
						cw;

			CHECK_FOR_INTERRUPTS();

			if (edge->in_mst)
			{
				pos++;
				continue;
			}

			cu = lindp_uf_component(uf, edge->left);
			cw = lindp_uf_component(uf, edge->right);

			/* a side spans multiple components, defer */
			if (cu < 0 || cw < 0)
			{
				if (first_pending < 0)
					first_pending = pos;
				pos++;
				continue;
			}

			if (cu != cw)
			{
				lindp_uf_merge(uf, cu, cw);
				edge->in_mst = true;

				/* deferred hyperedges may be applicable now */
				if (first_pending >= 0)
				{
					pos = first_pending;
					first_pending = -1;
					continue;
				}
			}
			else if (lindp_edge_is_rigid(edge))
				edge->in_mst = true;

			pos++;
		}

		if (first_pending < 0)
			break;

		/* stuck on a deferred hyperedge, connect its sides */
		{
			LinDPEdge  *edge = lindp_get_edge(g, order[first_pending].index);

			lindp_connect_nodes(g, uf, edge->left, 0);
			lindp_connect_nodes(g, uf, edge->right, 0);
		}
	}

	/* connect the components of a disconnected graph */
	for (int i = 0; i < g->nnodes; i++)
		all = bms_add_member(all, i);

	lindp_connect_nodes(g, uf, all, 0);

	if (message_level_is_interesting(DEBUG1))
	{
		ListCell   *lc;

		foreach(lc, g->edges)
		{
			LinDPEdge  *edge = (LinDPEdge *) lfirst(lc);

			elog(DEBUG1, "LinDP++ edge %d: %s - %s kind %d jointype %d sel %g%s",
				 foreach_current_index(lc),
				 lindp_nodes_to_string(g, edge->left),
				 lindp_nodes_to_string(g, edge->right),
				 edge->kind, edge->jointype, edge->selectivity,
				 edge->in_mst ? " (mst)" : "");
		}
	}
}
