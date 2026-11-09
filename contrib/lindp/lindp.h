/*-------------------------------------------------------------------------
 *
 * lindp.h
 *	  Shared declarations for the LinDP++ join search.
 *
 * Copyright (c) 2026, PostgreSQL Global Development Group
 *
 * contrib/lindp/lindp.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef LINDP_H
#define LINDP_H

#include "nodes/bitmapset.h"
#include "nodes/pathnodes.h"

/*
 * Report a failure to find a linearization or a plan.  LinDP++ is expected
 * to work for arbitrary join graphs, so this is always a bug: fail loudly in
 * assert-enabled builds, and raise an error otherwise (there is deliberately
 * no fallback to the standard join search).
 */
#define lindp_failure(...) \
	do { \
		elog(LOG, __VA_ARGS__); \
		Assert(false); \
		elog(ERROR, __VA_ARGS__); \
	} while (0)

/*
 * Kinds of hypergraph edges, in ascending order of priority (when two
 * sources produce the same edge, the edge keeps the highest kind).
 *
 * The hyperedges for non-inner joins and complex join predicates follow [2],
 * the edges for lateral references are specific to this implementation.
 */
typedef enum LinDPEdgeKind
{
	LINDP_EDGE_CROSS,			/* artificial crossproduct edge */
	LINDP_EDGE_INNER,			/* inner join predicate between two nodes */
	LINDP_EDGE_COMPLEX,			/* inner join predicate on 3+ nodes */
	LINDP_EDGE_LATERAL,			/* lateral reference */
	LINDP_EDGE_SPECIAL,			/* non-inner join (SpecialJoinInfo) */
} LinDPEdgeKind;

/*
 * A (hyper)edge e = (U, W) of the query graph.  Both sides are sets of
 * node indexes (positions in the initial_rels list).  An edge is "simple"
 * if both sides have a single node.  For special joins U is the
 * (minimal) left-hand side and W the (minimal) right-hand side, and for
 * lateral references W is the referencing node.
 */
typedef struct LinDPEdge
{
	LinDPEdgeKind kind;
	JoinType	jointype;		/* join type (special joins only) */
	Bitmapset  *left;			/* U */
	Bitmapset  *right;			/* W */
	List	   *clauses;		/* RestrictInfos the selectivity is based on */
	Selectivity selectivity;
	bool		in_mst;			/* part of the minimum spanning tree? */
} LinDPEdge;

#define lindp_edge_is_simple(e) \
	(bms_membership((e)->left) == BMS_SINGLETON && \
	 bms_membership((e)->right) == BMS_SINGLETON)

/* edges that must not be dropped from the spanning tree */
#define lindp_edge_is_rigid(e) \
	((e)->kind == LINDP_EDGE_SPECIAL || (e)->kind == LINDP_EDGE_LATERAL)

/*
 * A special join (outer join, semijoin or antijoin) formed by this join
 * search, with its minimal sides mapped to nodes.
 *
 * Lateral references are represented as "dependent joins" (with the lateral
 * flag set and jointype JOIN_INNER): the referencing node (or the rigid set
 * containing it) is the right-hand side, the referenced nodes are the
 * left-hand side.  No edge is created for those, but the edge closure treats
 * them just like the special joins.
 */
typedef struct LinDPSpecialJoin
{
	JoinType	jointype;
	bool		lateral;		/* dependent join (lateral reference)? */
	bool		lhs_strict;		/* join clause is strict for some LHS rel */
	Bitmapset  *lhs;			/* min_lefthand (without min_righthand) */
	Bitmapset  *rhs;			/* min_righthand */
	Bitmapset  *syn_rhs;		/* nodes the min_righthand may be extended by
								 * (syn_righthand, or all nodes for
								 * placeholders) */
} LinDPSpecialJoin;

/*
 * An outer join, and the nodes covering it if it is not part of any node,
 * computed once per graph (see lindp_outer_join_nodes).
 */
typedef struct LinDPOuterJoin
{
	SpecialJoinInfo *sjinfo;	/* the outer join with this relid, or NULL */
	bool		done;			/* nodes and complete computed? */
	bool		complete;		/* all inputs in this join search? */
	Bitmapset  *nodes;			/* nodes covering the inputs */
} LinDPOuterJoin;

/*
 * The query (hyper)graph Q = (V, E).  The nodes are the initial_rels passed
 * to the join search hook.
 */
typedef struct LinDPGraph
{
	PlannerInfo *root;
	int			nnodes;			/* |V| */
	RelOptInfo **rels;			/* node index -> RelOptInfo */
	double	   *card;			/* node index -> estimated cardinality */
	List	   *edges;			/* E, list of LinDPEdge */
	int		   *pair_edge;		/* nnodes x nnodes: simple edge index or -1 */
	List	   *special;		/* special and dependent joins, list of
								 * LinDPSpecialJoin */
	List	   *rigid;			/* min_righthand sets of special joins, and
								 * eval_at sets of lateral placeholders */
	int			nrelids;		/* size of the arrays indexed by relid */
	int		   *relid_node;		/* relid -> node index, or -1 */
	LinDPOuterJoin *outer_joins;	/* relid -> outer join, and its nodes */
	Bitmapset **lateral_refs;	/* node index -> nodes referenced laterally
								 * (NULL without lateral references) */
} LinDPGraph;

/*
 * A function, not a macro, so that the index is evaluated before reading the
 * list of edges (the index may come from a call adding an edge to the list).
 */
static inline LinDPEdge *
lindp_get_edge(LinDPGraph *g, int i)
{
	return (LinDPEdge *) list_nth(g->edges, i);
}

/* state of the linearized DP (lindp_dp.c) */
typedef struct LinDPState LinDPState;

/*
 * A join search algorithm, building the join tree for a list of relations
 * (the inner algorithm of the iterative DP, lindp_idp.c).
 */
typedef RelOptInfo *(*LinDPSearchFunction) (PlannerInfo *root, List *rels);

/* GUC variables (lindp.c) */
extern int	lindp_seeds;
extern bool lindp_crossproducts;
extern int	lindp_max_param_paths;

/* lindp_graph.c */
extern LinDPGraph *lindp_build_graph(PlannerInfo *root, List *initial_rels);
extern void lindp_compute_mst(LinDPGraph *g);
extern char *lindp_nodes_to_string(LinDPGraph *g, Bitmapset *nodes);

/* lindp_ikkbz.c */
extern List *lindp_linearizations(LinDPGraph *g, int nseeds, bool rerooting);

/* lindp_dp.c */
extern LinDPState *lindp_dp_create(PlannerInfo *root, LinDPGraph *g,
								   bool isolate, bool adaptive);
extern RelOptInfo *linearized_dp(LinDPState *dp, int *order, int p);
extern void lindp_dp_destroy(LinDPState *dp);
extern void lindp_finalize_rel(PlannerInfo *root, RelOptInfo *rel);

/* lindp_idp.c */
extern RelOptInfo *goo_dp(PlannerInfo *root, List *initial_rels,
						  LinDPSearchFunction dp, int k, int budget);

#endif							/* LINDP_H */
