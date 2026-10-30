# Lateral placeholder fix: bc649f18668 vs. patches 0001 and 0002

This document compares two proposed patches with commit bc649f18668 ("FIX:
lindp: Join the rels a lateral placeholder is evaluated at as a unit"):

- `fixes/0001-lindp-Attach-lateral-references-of-join-level-PlaceH.patch`
  ([PATCH 1/3] "Attach lateral references of join-level PlaceHolderVars to
  ph_eval_at");
- `fixes/0002-lindp-Treat-ph_eval_at-of-lateral-PlaceHolderVars-as.patch`
  ([PATCH 2/3] "Treat ph_eval_at of lateral PlaceHolderVars as rigid sets").

All three address the same class of failures: a placeholder (PHV) with
lateral references (`ph_lateral`) that is evaluated at a join of several
relations (`ph_eval_at`). The regression tests are
`lindp_fail_indirect_lateral_phv` and `lindp_fail_goo_indirect_lateral`.
Patch 3/3 was not provided, so it is not covered here.

## 1. Summary

**0002 implements the same idea as bc649f18668.** Both make the evaluation
set of a lateral placeholder a rigid set (in `lindp_collect_special_joins`),
with the referenced nodes as its left-hand side. The existing rigid-set walk
in `lindp_collect_lateral_joins` then turns the per-node references into one
dependent join of the whole set. The two differ only in how they map relids
to nodes, and in when they skip a placeholder:

| | bc649f18668 | 0002 | Effect |
|---|---|---|---|
| Outer join relids in `ph_eval_at` | dropped (`∩ all_baserels`) | mapped to the outer join's min inputs | **bc649f18668 is incomplete.** It still fails when the placeholder is evaluated above an outer join inside the subquery: 60 of 600 focused fuzz queries fail, 0 with 0002 (Sec. 4.1). |
| Referenced rels all outside the join search | placeholder skipped (empty lhs) | rigid set added anyway | **0002 is too strict.** It forces a crossproduct: about 3,000x more expensive in T1b, and 6 of 1,600 fuzz plans differ, geomean 1.20x (Sec. 4.2). |
| Outer join relids in `ph_lateral` | dropped (as in `create_lateral_join_info`) | mapped to the outer join's min inputs | No observable effect (Sec. 4.3). |
| `hasLateralRTEs` guard | yes | no | None in practice. |

**0001 takes a different approach.** It rebuilds the lateral dependencies
from `direct_lateral_relids`, transitively closed. It adds one dependent join
per lateral placeholder on its `ph_eval_at`, and one lateral hyperedge per
dependent join.

- On its own, 0001 fixes the phv test, the fuzz corpus and the outer join
  cases of Sec. 4.1.
- It does **not** fix the goo test. It derives two contradictory dependent
  joins, both lateral edges are rejected, and the graph falls apart. The
  result is `Assert("idx >= 0")` in `lindp_add_lateral_edges`, or
  `could not connect nodes 0 and 1` without assertions (Sec. 4.5).
- With 0002 applied, 0001 adds nothing for correctness: every query fixed by
  0001+0002 is also fixed by 0002 alone.
- 0001 still changes the hyperedges and therefore the linearizations. 21 of
  1,600 fuzz plans differ, slightly more expensive on average (geomean
  1.067x).

**Recommendation** (Sec. 8):

- Keep bc649f18668, but adopt 0002's mapping of `ph_eval_at`. This is a
  one-line change.
- The combined variant ("ours_fix") passes everything any variant passes:
  - regression 38/38;
  - 0 errors and 0 mismatches in the 800 fuzz runs and the 600 focused
    outer join fuzz queries;
  - plans identical to bc649f18668 on all 1,600 corpus queries.
- Adopt the hardening from the patches' tests, and add an outer join query.
- Do not apply 0001.

**Status.** The series follows up on this:

- 04dc721bf04 is the one-line change of Sec. 8.1 ("ours_fix"), with
  updated comments. It directly follows bc649f18668. REVIEW.md Sec. 3.3
  and 14 describe it.
- f669204c74e follows 04dc721bf04, with only an unrelated fix (27f917030ed)
  in between. It extends the rigid sets by the nodes on chains of lateral
  references leaving the set. For a placeholder evaluated at `{b, d}`, with
  `d` referencing `c` and `c` referencing `b`, `join_is_legal` rejects
  joining `d` to `b`, as the reference is indirect, so `{b, d}` can't be
  joined as a unit and becomes `{b, c, d}`. It was found by a random query
  after this analysis, and `lindp_fail_lateral_phv_chain` tests it. 0002
  has the same gap: with p2 and p12, all the test's queries fail, as with
  HEAD and ours_fix. p1na plans queries 1 and 3, which got a plan with pre
  too, but fails query 2, which needs a rigid set. f669204c74e leaves the
  plans of all 1,600 corpus queries (Sec. 5) unchanged.
- 19e16671604 follows f669204c74e, with only an unrelated fix
  (21578dbf9dd) in between. It extends the mapping of Sec. 8.1, taken from
  0002: an outer join relid also maps to the nodes of the min inputs of
  the lower outer joins it commutes with by identity 3
  (`commute_below_l`), recursively, as `add_outer_joins_to_relids` adds
  the relid to a join relation only once those are performed too. For a
  placeholder evaluated above `c` in
  `(a LEFT JOIN b) LEFT JOIN c ON b.x = c.x`, the rigid set becomes
  `{a, b, c}` instead of `{b, c}`, which was merged into the right-hand
  side of the lower join. It was found by a random query after this
  analysis, and `lindp_fail_lateral_phv_commute` tests it. 0002 maps the
  outer join relids the same way, so it has the same gap. 19e16671604
  leaves the plans of all 1,600 corpus queries (Sec. 5) unchanged.
- 980264a6c6b follows 19e16671604 directly. It avoids cycles of lateral
  references between rigid sets: a rigid set is also extended by the rigid
  sets with nodes referencing it laterally, if a node it references can
  only be joined after them, and never by the nodes it has to be joined
  after (its left-hand side and the nodes those reference laterally). For
  placeholders evaluated at `{u, v}` and `{w, z}`, with `v` referencing
  `w` and `z` referencing `u`, `{u, v}` becomes `{u, v, w, z}`. For a
  placeholder evaluated at `{m1, m2}` and referencing `w`, which
  references `u`, and another one evaluated at `{u, m2}`, the sets are no
  longer merged into `{u, m1, m2}`, joined to `w` as a unit, but `{u, m2}`
  becomes `{u, w, m1, m2}`. It was found by two random queries after this
  analysis, and `lindp_fail_lateral_phv_cycle` tests it. 0002 has the same
  gap: with p2 and p12, all the test's queries fail, as without
  980264a6c6b. p1na plans queries 1 and 3 (also with the iterative DP),
  but fails query 2 ("could not connect nodes 0 and 1"). pre plans query
  1, and query 3 only with the iterative DP. 980264a6c6b leaves the plans
  of all 1,600 corpus queries (Sec. 5) unchanged.
- c18c27e0f4d follows 980264a6c6b directly. It extends the rigid sets by
  the referenced nodes that can only be joined after some nodes of the set
  through a chain of lateral references and outer joins (or other rigid
  sets), not only through lateral references. For a placeholder evaluated
  at `{b, d}`, with `d` referencing `c` on the nullable side of
  `e LEFT JOIN c`, and `e` referencing `b`, `{b, d}` becomes
  `{b, c, d, e}`. It also never extends the min_righthand of a special join
  beyond its syn_righthand, which 980264a6c6b could do, so that a
  placeholder set absorbs the special join instead. It was found by two
  random queries after this analysis, and
  `lindp_fail_lateral_phv_outer_chain` tests it. 0002 has the same gap:
  with p2 and p12, all the test's queries fail, as without c18c27e0f4d. pre
  and p1na plan all of them (also with the iterative DP), except query 2
  (the inner join), which needs a rigid set ("no valid join tree for
  linearization" and "could not connect nodes 0 and 1"). c18c27e0f4d leaves
  the plans of all 1,600 corpus queries (Sec. 5) unchanged.
- The first commit, ad3aa28431e, includes two regression tests for this:
  - `lindp_fail_lateral_phv_outer_join`, with a_left, b_nested, i_both_oj
    and j_multi_oj from Appendix A, planned by the linearized DP and by
    the iterative DP. It fails until 04dc721bf04 (Sec. 4.1).
  - `lindp_lateral_phv_outside_search`: T1b, an 8-relation subquery
    planned separately with the default `join_collapse_limit`, and a
    subquery planned separately because of `from_collapse_limit`. With
    0002 instead of bc649f18668 and 04dc721bf04, all three plans have the
    crossproduct of Sec. 4.2.
- "lindp: Explain why some lateral placeholders get no rigid set", after
  the review commit, documents the empty-lhs check of Sec. 4.2.

**HEAD** below is the version of the series the analysis was done on
(e0e391cbdd7, before the series was reordered). It had all the commits up
to the review commit, with bc649f18668, but without 04dc721bf04, the two
tests, and the fixes added later: 27f917030ed and 21578dbf9dd (unrelated),
f669204c74e (for lateral reference chains), 19e16671604 (for outer joins
commuting by identity 3), 980264a6c6b (for cycles of lateral references
between rigid sets) and c18c27e0f4d (for chains of lateral references
through outer joins). Apart from comments, its code differs from this
series only by 04dc721bf04 and these fixes, so the analysis still holds.

## 2. Background

### 2.1 The failure

```sql
SELECT x.id, ss.v
FROM x LEFT JOIN
    (a CROSS JOIN LATERAL
        (SELECT coalesce(b.x, c.y, a.x) AS v
         FROM b JOIN c ON b.id = c.id) ss)
    ON x.id = a.id;
```

The subquery is pulled up. Its non-strict output is wrapped in a placeholder
with `ph_eval_at = {b, c}` and `ph_lateral = {a}`.

### 2.2 PostgreSQL semantics

- **`find_placeholder_info`** (placeholder.c:128-130):
  - `ph_lateral = rels_used - phrels`;
  - `ph_eval_at = rels_used ∩ phrels`;
  - `rels_used = pull_varnos(phexpr)`, which includes `varnullingrels`
    (var.c:103).
  - So `ph_eval_at` includes the outer joins that null the referenced Vars,
    and `ph_lateral` may include outer join relids too.
- **`create_lateral_join_info`** (initsplan.c:1283-1317):
  - It uses `ph_lateral ∩ all_baserels`.
  - For a single-rel `ph_eval_at`, the set is added to both `lateral_relids`
    and `direct_lateral_relids` of that rel.
  - For a join `ph_eval_at`, it is added only to `lateral_relids` of each
    base rel in it. Outer join relids in `ph_eval_at` are skipped ("ignore
    outer joins in eval_at").
- **`add_placeholders_to_joinrel`** (placeholder.c:388, 444-446): a join rel
  whose relids include all of `ph_eval_at` gets `ph_lateral` in its
  `direct_lateral_relids`. Containing all of `ph_eval_at` includes its outer
  join relids, and so the min inputs of those outer joins.
- **`join_is_legal`** (joinrels.c:584-598): rejects a lateral join unless
  one side references the other directly.

So the base rels of `ph_eval_at`, **plus the min inputs of the outer joins in
`ph_eval_at`**, have to be joined before any of them is joined to the
referenced rels.

### 2.3 How LinDP++ failed before the fix

"pre" is HEAD without the `lindp_graph.c` change of bc649f18668. Its
`lindp_graph.c` is the one the patches were written against (Sec. 3.4).

- **LinDP++:** `lindp_collect_lateral_joins` made one dependent join per
  node from `lateral_relids`: `{a} -> {b}` and `{a} -> {c}`.
  `lindp_close_nodes` then turned the edge `b - c` into `{a, b} - {c}`. So
  every join tree joined `a` to `b` or `c` alone, which `join_is_legal`
  rejects. The result was `no valid join tree for linearization`, or an
  assertion failure in cassert builds.
- **GOO (IDP):** GOO joined a member with a direct reference to the
  referenced rel first (`{r2, s4}`). The rest of `ph_eval_at` (`{r8, r9}`)
  could then not be joined: `GOO found no valid join for 2 join trees`.

## 3. The three fixes

### 3.1 bc649f18668 (HEAD)

`lindp_collect_special_joins` (lindp_graph.c:427-465) loops over
`placeholder_list`, but only when `hasLateralRTEs` is set. For each
placeholder with `ph_lateral ∩ all_baserels` non-empty:

- `rhs = nodes(ph_eval_at ∩ all_baserels)`, with the "complete" flag;
- `lhs = nodes(ph_lateral ∩ all_baserels) - rhs`;
- skip if the mapping is incomplete, if `rhs` is not multiple nodes, or if
  `lhs` is empty;
- append a pseudo special join (`JOIN_INNER`, `lateral = true`) to the local
  list `all` only, not to `g->special`.

The set is extended by the same rules as the min_righthand of a special
join, and becomes a rigid set. Its lhs is not added to enclosing rigid sets,
as it is not a special join.

The rest of the commit:

- `lindp_collect_lateral_joins` and the lateral edges are unchanged. The
  existing rigid-set walk lifts the per-node references to the rigid set.
- Comments are updated in the `lindp_collect_special_joins` and
  `lindp_collect_lateral_joins` headers, in `LinDPGraph.rigid` (lindp.h)
  and in `ikkbz_is_rigid` (lindp_ikkbz.c), plus the comments of the phv
  test.
- The commit does not touch REVIEW.md. The review commit documents the
  rule, and that it is stricter than `join_is_legal`, in REVIEW.md
  Sec. 2.1, 3.2, 3.3, 7, 13 and 14.
- `lindp_graph.c` +62 lines.

### 3.2 Patch 0002

The same loop in `lindp_collect_special_joins`, but:

- it has no `hasLateralRTEs` guard;
- `rhs = nodes(ph_eval_at)` and `lhs = nodes(ph_lateral) - rhs`, where
  `lindp_relids_to_nodes` maps outer join relids to the nodes of the outer
  join's min inputs;
- it skips only if the mapping is incomplete or `rhs` has at most one node.
  It has no empty-lhs check.

It adds a comment paragraph and the goo test, and extends the rigid-set
bullet of REVIEW.md Sec. 3.2 to these sets. `lindp_graph.c` +35 lines.

### 3.3 Patch 0001

- **New `lindp_add_lateral_unit(g, refs, unit)`:**
  - it drops refs inside the unit, and refs in the lhs of non-lateral
    special joins whose rhs contains the unit;
  - it walks the rigid sets containing the unit, adding dependent joins for
    the refs inside each one, and grows the unit;
  - the remaining refs make a dependent join of the final unit.
- **`lindp_collect_lateral_joins` rewritten:**
  - per-node refs come from `direct_lateral_relids`, transitively closed
    (Warshall), each added via `lindp_add_lateral_unit(direct[i], {i})`;
  - each placeholder with `ph_lateral` and more than one `ph_eval_at` node
    adds `lindp_add_lateral_unit(refs, eval_at)`, where refs =
    `nodes(ph_lateral) - eval_at`, plus the direct refs of the referenced
    nodes;
  - both mappings use `lindp_relids_to_nodes`, so outer join relids map to
    min inputs.
- **`lindp_add_lateral_edges` rewritten:** one LATERAL edge per dependent
  join in `g->special`, instead of one per node. It keeps
  `Assert(idx >= 0)`.
- It also updates REVIEW.md (the LATERAL bullet of the edge list in
  Sec. 3.1, and Sec. 3.3), and adds the phv test. `lindp_graph.c` +117/-44
  lines.

### 3.4 Side by side

| | bc649f18668 | 0001 | 0002 |
|---|---|---|---|
| Mechanism | eval_at becomes a rigid set | dependent join per placeholder; node refs from direct refs | eval_at becomes a rigid set |
| Functions changed | `lindp_collect_special_joins` | `lindp_collect_lateral_joins`, `lindp_add_lateral_edges`, new `lindp_add_lateral_unit` | `lindp_collect_special_joins` |
| Per-node references | `lateral_relids` (unchanged) | `direct_lateral_relids` + transitive closure | `lateral_relids` (unchanged) |
| Outer join relids in eval_at | dropped | min inputs | min inputs |
| Outer join relids in ph_lateral | dropped | min inputs | min inputs |
| Referenced rels outside the search | skipped | no dependent join (refs empty) | rigid set added anyway |
| Lateral edges | per node | per dependent join | per node |
| `lindp_graph.c` | +62 | +117/-44 | +35 |
| phv test / goo test | pass / pass | pass / **fail** | pass / pass |
| Outer join in eval_at (Sec. 4.1) | **fail** | pass | pass |
| Applies to HEAD | n/a | no | no |

Both patches were written against 5f62d0fd6ba, an earlier tip of the series
without the crash fixes d426de81f75 and bc649f18668 (not an ancestor of
HEAD). Its `lindp_graph.c` (blob 83228e2594e) is identical to HEAD's with
bc649f18668 reverted. On HEAD, both patches conflict:

- in `lindp_graph.c`, with bc649f18668;
- in REVIEW.md, Makefile and meson.build;
- and their test files already exist (added by a4aa6942479).

The patches' versions of the tests are the HEAD tests without our updated
comments, plus extra statements (Sec. 8.2).

## 4. Differences in detail

### 4.1 Outer joins in `ph_eval_at`: bc649f18668 is incomplete

```sql
-- T4
SELECT tx.id, s3.v
FROM tx LEFT JOIN (ta CROSS JOIN LATERAL (
    SELECT coalesce(nc.y, ta.y) AS v
    FROM nb LEFT JOIN nc ON nb.x = nc.x + 5000) s3) ON tx.id = ta.id;
```

Here `ph_eval_at = {nc, oj(nb ⟕ nc)}` and `ph_lateral = {ta}`. `nb ⟕ nc` has
to be formed before the placeholder, and with it the direct reference to
`ta`, exists. The standard join search plans `ta ⋈ (nb ⟕ nc)` as a nested
loop.

- **bc649f18668:** `ph_eval_at ∩ all_baserels = {nc}` is a single node, so
  the placeholder is skipped. `nc` keeps its own dependent join
  `{ta} -> {nc}`, and the closure turns the special edge `{nb} - {nc}` into
  `{ta, nb} - {nc}`.
  - Debug output (nodes tx = 0, ta = 1, nb = 2, nc = 3): rigid set
    `{1,2,3}`, dependent join `{1} -> {3}`, special edge `{1,2} - {3}`.
  - Every linearization fails: `ERROR: LinDP++: no valid join tree for
    linearization 3 1 2 0`, or an assertion failure in cassert builds.
  - This is the same failure as pre.
- **0002 (and 0001):** the outer join relid maps to `{nb, nc}`. This gives
  rigid set `{nb, nc}`, dependent join `{ta} -> {nb, nc}` and edge
  `{ta} - {nb, nc}`. The plan and the result are identical to the standard
  join search.

The trigger is any outer join relid in `ph_eval_at` whose min inputs are
not all among the base rels of `ph_eval_at`. Variations, compared with the
standard join search (queries in Appendix A). "Same plan" means identical
EXPLAIN output, costs included. All results (`count(*)`, `count(v)`,
`sum(v)`) equal the standard join search's.

| query | shape | pre | bc649f18668 | ours_fix / 0002 / 0001+0002 / 0001 |
|---|---|---|---|---|
| a_left | `coalesce(nc.y, ta.y)`, `nb LEFT JOIN nc` | ERROR | ERROR | same plan |
| b_nested | `coalesce(nd.y, ta.y)`, `nb LEFT JOIN (nc LEFT JOIN nd)` | ERROR | ERROR | same plan |
| c_extra | a_left plus `JOIN nd` | ERROR | ERROR | different plan, 0.93x the standard cost |
| i_both_oj | a_left, but the lateral rel is nullable (`ta LEFT JOIN te`) | ERROR | ERROR | same plan |
| j_multi_oj | `coalesce(nc.y, nd.y, ta.y)`, `nb LEFT JOIN (nc JOIN nd)` | ERROR | ERROR | same plan |
| g_both (control) | `coalesce(nb.y, nc.y, ta.y)`, `nb LEFT JOIN nc` | ERROR | same plan | same plan |
| d_onclause, e_full, f_full1, h_single (controls) | lateral ref in the ON clause; FULL JOIN; single-rel eval_at | same plan | same plan | same plan |

`j_multi_oj` shows that even a multi-node `ph_eval_at ∩ all_baserels`
(`{nc, nd}`) is not enough: bc649f18668 creates the rigid set `{nc, nd}`,
but the outer join also needs `nb`. FULL joins are not affected, because
they are planned in their own join search, where the outer join becomes a
single node.

**Focused fuzzing.** `fuzzoj.py` adds four leaf kinds to the PHV fuzzer: the
nullable side of a LEFT JOIN, nested LEFT JOINs, a LEFT JOIN of an inner
join, and a LEFT JOIN plus an inner rel. The setup:

- seeds 1-3 x 100 queries, 2-5 leaves;
- plain mode and IDP mode (`max_relations = 3`, `idp_budget = 50`);
- results compared with the standard join search, 2 s timeout.

| variant | LinDP++ errors (plain + IDP) | mismatches | crashes |
|---|---|---|---|
| pre | 75 of 600 (39 + 36) | 0 | 0 |
| bc649f18668 | **60 of 600** (30 + 30) | 0 | 0 |
| ours_fix, 0002, 0001+0002, 0001 (no assert) | 0 | 0 | 0 |

In IDP mode the HEAD failures are `GOO found no valid join for N join trees`.
32-34 queries per variant timed out and are excluded from the comparison.

A re-run with a fifth leaf kind (a LEFT JOIN with a lateral reference in its
condition) gave 68 of 600 errors (34 + 34) for ours, and 0 errors and 0
mismatches for ours_fix (committed as 04dc721bf04) and p2. GOO never had to
force a join with ours_fix.

**Why the earlier testing missed it.** The PHV fuzzer's only outer join shape
(kind 4) references both sides of the inner outer join, so the base rels of
`ph_eval_at` already cover the outer join's min inputs. Neither our tests nor
the patches' tests contain this case.

### 4.2 Referenced rels outside the join search: 0002 is too strict

```sql
-- T1b
SET join_collapse_limit = 1;
SELECT tx.id, s3.v
FROM tx LEFT JOIN (ta CROSS JOIN LATERAL (
    SELECT coalesce(nb.y, nc.y, ta.y) AS v
    FROM nb, nc, nd
    WHERE nb.x = nd.x AND nc.x = nd.y) s3) ON tx.id = ta.id;
```

The subquery's FROM list `{nb, nc, nd}` is a separate join search, and `ta`
is outside it. The placeholder (`ph_eval_at = {nb, nc}`) imposes no
constraint inside that search, because the whole join rel is parameterized
by `ta`.

- **bc649f18668** skips the placeholder, as `lhs` is empty.
- **0002** still adds the rigid set `{nb, nc}`. `nb` and `nc` are connected
  only through `nd`, so the rigid set forces a crossproduct `nb x nc`.

| T1b total cost | pre | bc649f18668 | ours_fix | 0001 | 0002 | 0001+0002 | standard |
|---|---|---|---|---|---|---|---|
| | 668,128 | 668,128 | 668,128 | 668,128 | **2,000,940,352** | **2,000,940,352** | 668,128 |

The same happens in IDP sub-searches, where the referenced rel is often in
another subtree:

- 6 of the 1,600 corpus plans differ between 0002 and bc649f18668, all in
  IDP mode, all caused by this. With the empty-lhs check added ("p2lhs"),
  0002's plans are identical to bc649f18668's on all 1,600 queries;
- 2 are cheaper and 4 more expensive; cost ratio 0.567-2.703, geomean 1.20x.

### 4.3 Outer joins in `ph_lateral`

```sql
-- T2: ph_lateral = {te, oj(ta ⟕ te)}
SELECT tx.id, s3.v
FROM tx LEFT JOIN (ta LEFT JOIN te ON ta.id = te.id
     CROSS JOIN LATERAL (SELECT coalesce(nb.y, nc.y, te.y) AS v
                         FROM nb JOIN nc ON nb.x = nc.x) s3)
  ON tx.id = ta.id;
```

- bc649f18668 uses `lhs = {te}`, as `create_lateral_join_info` does. 0002
  maps the outer join relid, so `lhs = {ta, te}`.
- The lhs of the pseudo special join is used only by the rigid-set extension
  rules, which never extend a set into its lhs.
- 0001+0002 also derives the dependent join `{ta, te} -> {nb, nc}` instead of
  `{te} -> {nb, nc}`. The edge closes to the same `{ta, te} - {nb, nc}`.
- bc649f18668, 0002 and 0001+0002 give identical rigid sets, edges, plans
  and results (count 10,000,000, sum 29,998,000). pre fails (`no valid join
  tree`).

So including the outer join's inputs in the lhs is stricter than PostgreSQL,
but harmless in practice. Apart from comments, p2lhs (0002 plus the
empty-lhs check) differs from ours_fix only in this mapping and the guard
(Sec. 4.4), and gives identical plans on all 1,600 corpus queries.

### 4.4 Other differences

- **Guard.** Placeholders with lateral references come only from LATERAL
  subqueries, so the missing `hasLateralRTEs` check in 0002 makes no
  difference. The check keeps the rule consistent with
  `lindp_collect_lateral_joins`.
- **Rigid-set size.** 0002's `bms_num_members(rhs) <= 1` is equivalent to
  `bms_membership(rhs) != BMS_MULTIPLE`.
- **Documentation.** bc649f18668 explains the PostgreSQL rule (indirect
  references, `add_placeholders_to_joinrel`), and that the rigid set is
  stricter than `join_is_legal`. The explanation is in both function
  headers, and in REVIEW.md (Sec. 2.1, 3.2, 3.3, 7, 13 and 14). 0002
  documents the rule only in `lindp_collect_special_joins`, and its
  REVIEW.md text (Sec. 3.2) does not mention the impact.

### 4.5 Patch 0001

**goo Query 1 with 0001 alone.**

```sql
SELECT goo_x.id, s3.v1
FROM goo_x
FULL JOIN (
    goo_a r2
    CROSS JOIN LATERAL (
        SELECT r8.id AS v0, coalesce(r2.y, 6) AS v1
        FROM (SELECT coalesce(r2.id, 3) AS v0 FROM goo_b OFFSET 0) s4,
             goo_b r8, goo_c r9
        WHERE r9.y = r2.y AND r9.x = r9.id) s3
) ON goo_x.x = r2.id AND goo_x.id = s3.v0;
```

- The nodes are r2 = 0, s4 = 1, r8 = 2 and r9 = 3. s4 is an `OFFSET 0`
  subquery with a direct reference to r2.
- The placeholder `v1` has no Vars in its scope, so
  `ph_eval_at = phrels = {s4, r8, r9}`, with `ph_lateral = {r2}`.
- 0001 derives `{0} -> {1}` from s4's direct reference, and `{0} -> {1,2,3}`
  from the placeholder. These contradict each other: s4 would have to be
  joined to r2 both before and after it is joined to r8 and r9.
- `lindp_close_sides` can close neither lateral edge (`lindp_add_edge`
  returns -1), so the graph is disconnected:
  - with assertions: `TRAP: failed Assert("idx >= 0")`
    (`lindp_add_lateral_edges`, lindp_graph.c:1317 in 0001);
  - without: `ERROR: LinDP++: could not connect nodes 0 and 1`.
- pre fails the same query, in plain mode (`no valid join tree for
  linearization 2 0 3 1`) and in IDP mode (`GOO found no valid join for 2
  join trees`). So 0001 does not regress it; the failure just happens
  earlier.
- With 0002, `{1,2,3}` is a rigid set, s4's reference is lifted to it, and
  the only dependent join is `{0} -> {1,2,3}`.
- Across the 1,600 corpus queries, 0001 alone never loses a lateral edge.
  The pattern is specific to the goo test.

**Redundant with 0002.** Consider a rel with a direct reference to a member
of `ph_eval_at` (T3, Appendix A):

- bc649f18668 and 0002 derive `{ta, nb} -> {d}`, from the transitively
  closed `lateral_relids`;
- 0001+0002 derives `{nb} -> {d}`;
- both close to the same edge `{ta, nb, nc} - {d}` and give the same plan
  (cost 2,580,528.59, equal to the standard join search; pre fails).

No test or fuzz query is fixed by 0001+0002 but not by 0002 alone.

**Plan changes.** 0001 adds a rigid LATERAL edge per dependent join,
including dependent joins inside rigid sets. HEAD adds one edge per node,
closed by `lindp_close_sides`. Example from plain seed 2, query 2, third join
search:

- Node 12 references nodes `{0,1,2,9,10}`, and the rigid sets are `{9,10}`
  and `{7..12}`.
- HEAD adds one edge, which closes to the special edge
  `{0,1,2} - {7..12}`. Inside the rigid set, `{9,10} - {12}` is only an inner
  pair edge (created late).
- 0001+0002 adds a separate rigid edge `{9,10} - {12}` early. The MST is
  ordered by selectivity and then by creation order, so this changes the tie
  breaking and the MST (`{11} - {9,10,12}` instead of `{7} - {11}`), and so
  the linearization.
- The rigid sets and dependent joins are identical.

Corpus results against HEAD (costs from EXPLAIN):

| | plans differing from HEAD | cheaper / same / more expensive | cost ratio range | geomean |
|---|---|---|---|---|
| 0001 alone | 61 of 1,600 | 29 / 2 / 30 | 0.020-17.9 | 1.060 |
| 0001+0002 | 21 of 1,600 | 7 / 0 / 14 | 0.020-17.9 | 1.067 |

0001+0002 differs from 0002 in 15 plans: 12 with different edge sets, 3 with
the same edges in a different order. 0001+0002 is cheaper in 5 of them and
more expensive in 10.

Relative to the exhaustive standard join search, HEAD's plans are closer
(geomean of cost / standard cost, on the differing subset):

| subset | HEAD | patch variant |
|---|---|---|
| 0001 alone (61) | 3.646 | 3.865 |
| 0002 (6) | 4.979 | 5.973 |
| 0001+0002 (21) | 10.613 | 11.327 |

The extremes are heuristic noise rather than a systematic effect:

- plain seed 3, query 49: HEAD = 0002 = pre = 2.65e9, while 0001 = 0001+0002
  = 5.4e7, standard 1.57e6. HEAD's plan here predates both fixes.
- plain seed 4, query 41: HEAD 20,126, 0001+0002 360,696, standard 21,142.

## 5. Method

**Variants.** Each variant is a `lindp_graph.c` built against HEAD for all
other files:

| name | `lindp_graph.c` |
|---|---|
| pre | HEAD without bc649f18668 (blob 83228e2594e, the patches' base) |
| ours | HEAD (bc649f18668) |
| p1 | pre + 0001 (blob 63b3e44bedf) |
| p1na | p1 without `Assert(idx >= 0)` in `lindp_add_lateral_edges` |
| p2 | pre + the `lindp_graph.c` hunk of 0002 |
| p2lhs | p2 plus the empty-lhs check of bc649f18668 (Sec. 4.2) |
| p12 | pre + 0001 + 0002 (blob 9d76f8639fd) |
| ours_fix | ours + the change in Sec. 8.1 |

`Assert(false)` was removed from `lindp_failure` in all builds, so that
failures show up as ERROR instead of crashing the server.

**Tests:**

1. **Regression:** HEAD's 36 tests, plus the patches' versions of the two
   tests (as `p_phv` and `p_goo`), using `make check`.
2. **Fuzz:** the PHV fuzzer (`fuzz_phv_lib.py` through `fuzzcmp.py`), on an
   assert-enabled server.
   - It generates random queries with pulled-up LATERAL subqueries that
     produce lateral placeholders.
   - Seeds 1-4 x 100 queries, 2-10 leaves; plain LinDP++ and IDP (seeded
     `max_relations` / `idp_budget`); 800 runs per variant.
   - Results compared with the standard join search, 2 s timeout.
3. **Plans:** the same generator, seeds 1-8 x 100 x {plain, IDP} = 1,600
   queries.
   - `EXPLAIN (COSTS OFF)` compared across variants.
   - Costs of the differing plans compared to each other and to the
     standard join search with GEQO off.
4. **Targeted queries:** T1b, T1c, T2, T3, T4 and variations, and goo
   Query 1 (plain and IDP).
   - Full EXPLAIN output (costs included) and results compared with the
     standard join search.
   - Debug builds printed the nodes (relids, `lateral_relids`,
     `direct_lateral_relids`), the rigid sets, the special and dependent
     joins, and the edges.
5. **Focused outer join fuzz:** `fuzzoj.py` (Sec. 4.1).

## 6. Results

### 6.1 Regression (38 tests)

| variant | result |
|---|---|
| pre | 4 failures: both HEAD tests, `p_phv`, `p_goo` |
| ours, p2, p12, ours_fix | 38/38, byte-identical results |
| p1 | TRAP in the goo test; the restart makes 28 tests fail. 36/36 without the goo tests. |
| p1na | `lindp_fail_goo_indirect_lateral` and `p_goo` fail (`could not connect nodes 0 and 1`) |

### 6.2 Fuzz (800 runs per variant)

| variant | LinDP++ errors | mismatches | crashes | forced GOO joins |
|---|---|---|---|---|
| pre | 147 (plain 77, IDP 70) | 147 (the errors) | 0 | 59 |
| ours, p1na, p2, p12, ours_fix | 0 | 0 | 0 | 0 |

### 6.3 Plans (1,600 queries per variant)

| variant | errors | plans differing from ours |
|---|---|---|
| pre | 263 (plain 151, IDP 112) | n/a |
| p1na | 0 | 61 |
| p2 | 0 | 6 |
| p2lhs | 0 | **0** |
| p12 | 0 | 21 |
| ours_fix | 0 | **0** |

### 6.4 Targeted queries

| query | pre | ours | ours_fix | p1 / p1na | p2 | p12 | standard |
|---|---|---|---|---|---|---|---|
| T1b (cost) | 668,128 | 668,128 | 668,128 | 668,128 | 2.0e9 | 2.0e9 | 668,128 |
| T1c (cost) | ERROR | 3.0e9 | 3.0e9 | 3.0e9 | 3.0e9 | 3.0e9 | 668,128 |
| T2 (cost) | ERROR | 530,404.05 | same plan | same plan | same plan | same plan | same plan |
| T3 (cost) | ERROR | 2,580,528.59 | same plan | same plan | same plan | same plan | same plan |
| T4 (cost) | ERROR | **ERROR** | 542,848.78 | same plan | same plan | same plan | same plan |
| T4 variations (10, Sec. 4.1) | 6 ERROR | **5 ERROR** | ok | ok | ok | ok | |
| goo Query 1 | ERROR | ok | ok | **TRAP / ERROR** | ok | ok | |

"Same plan" means EXPLAIN output (costs included) identical to the first
planned variant in the row. All planned variants return the standard join
search's results for T2, T3, T4 and the variations.

## 7. Shared limitation: the rigid set can force a crossproduct (T1c)

T1c is T1b with `join_collapse_limit = 100`, so `ta` is in the same join
search:

- every fixed variant (ours, ours_fix, 0001, 0002, 0001+0002) produces a
  plan costing 3,000,535,382;
- the standard join search costs 668,128 (about 4,500x less);
- pre fails.

The placeholder requires `{nb, nc}` to be joined before `ta`, and all fixes
model that as "`{nb, nc}` is joined as a unit". The rigid set also forces
`{nb, nc}` to be joined before `nd`, which PostgreSQL does not require:
`(nb ⋈ nd) ⋈ nc` and then `ta` is legal. `nb` and `nc` are connected only
through `nd`, so the unit needs a crossproduct.

REVIEW.md Sec. 3.3 states that the rule is stricter than `join_is_legal` and
may exclude the optimal plan, but not that it can force a crossproduct.

A possible follow-up, **not verified**: use a connected superset as the
unit. Examples are the placeholder's syntactic scope
(`ph_var->phrels`, here `{nb, nc, nd}`), or `ph_eval_at` closed over the
join graph within that scope. Another option is to require only that the
side joined to `ph_lateral` contains `ph_eval_at`, instead of a contiguous
rigid set.

## 8. Recommendation

### 8.1 Fix the `ph_eval_at` mapping of bc649f18668

Take 0002's mapping for `ph_eval_at`, but keep the base-rel intersection for
`ph_lateral`, the empty-lhs check and the guard:

```diff
    /*
     * Placeholders with lateral references, evaluated at multiple nodes. Just
     * like create_lateral_join_info(), consider only base rels (not outer
-    * joins), and ignore references to rels outside this join search.
+    * joins) referenced laterally, and ignore references to rels outside this
+    * join search.  But map outer joins in ph_eval_at to the nodes of their
+    * minimal inputs, as the placeholder (and so the direct references) is
+    * available only for a join rel including the outer join.
     */
@@
-           rhs = lindp_relids_to_nodes(g,
-                                       bms_intersect(phinfo->ph_eval_at,
-                                                     g->root->all_baserels),
-                                       &complete);
+           rhs = lindp_relids_to_nodes(g, phinfo->ph_eval_at, &complete);
```

Verified as "ours_fix":

- regression 38/38, byte-identical to HEAD;
- fuzz 0 of 800 errors;
- **plans identical to HEAD on all 1,600 corpus queries**;
- focused outer join fuzz 0 of 600 errors;
- T1b, T1c, T2, T3 and goo outputs identical to HEAD;
- T4 and all its variations planned, with the standard join search's
  results, and its plans except for c_extra (a different plan, 0.93x the
  cost).

REVIEW.md Sec. 3.3 should then say "the nodes a placeholder is evaluated at,
including the inputs of outer joins in `ph_eval_at`".

**Applied as 04dc721bf04** ("FIX: lindp: Consider outer joins in ph_eval_at
of lateral placeholders"), with different comments. The review commit
describes it in REVIEW.md Sec. 3.3 and 14. It could be folded into
bc649f18668.

### 8.2 Tests

- **Adopt the patches' hardening of both tests.**
  - `max_parallel_workers_per_gather = 0`.
  - A pinned `geqo_seed` for the GEQO comparison (reset afterwards).
  - `lindp.seeds = 0` in the phv test, so all linearizations are tried.
  - `count`/`sum` result queries compared with `lindp.enabled = off`.
  - HEAD produces exactly the patches' expected output for both files.
- **Add an outer join case** to `lindp_fail_indirect_lateral_phv`, e.g.
  a_left and b_nested from Appendix A, with result comparison. The current
  tests pass with bc649f18668 despite the gap in Sec. 4.1. Done as a
  separate test, `lindp_fail_lateral_phv_outer_join` (in ad3aa28431e).
- **Add a test for referenced rels outside the join search** (Sec. 4.2), so
  that the empty-lhs check is covered. Done as
  `lindp_lateral_phv_outside_search` (in ad3aa28431e).

### 8.3 Do not apply 0001

- It is insufficient on its own (the goo test fails).
- With 0002 or ours_fix, it adds no correctness.
- It enlarges `lindp_graph.c` by 73 lines (+117/-44).
- It changes 21 of 1,600 plans, slightly more expensive on average.

If one-edge-per-dependent-join is wanted for its own sake, evaluate it
separately as a search space change. Its `Assert(idx >= 0)` fails on the goo
pattern unless the placeholder's evaluation set is also a rigid set, as
0002 (or bc649f18668) makes it.

### 8.4 Documentation

Mention the forced crossproduct of Sec. 7 in REVIEW.md Sec. 3.3 / 13, and
re-evaluate if patch 3/3 turns up.

## Appendix A: queries

Tables in the scratch database:

- `tx`, `ta`, `te`: 1,000 rows each;
- `nb`, `nc`, `nd`: 10,000 rows each.

Each table has columns `(id, x, y)`.

```sql
-- T1b / T1c (join_collapse_limit = 1 / 100, lindp.min_relations = 3)
SELECT tx.id, s3.v FROM tx LEFT JOIN (ta CROSS JOIN LATERAL (
  SELECT coalesce(nb.y, nc.y, ta.y) AS v FROM nb, nc, nd
  WHERE nb.x = nd.x AND nc.x = nd.y) s3) ON tx.id = ta.id;

-- T3: direct reference to a member of ph_eval_at
SELECT tx.id, s3.v, d.y FROM tx LEFT JOIN (
  ta CROSS JOIN LATERAL (
    SELECT coalesce(nb.y, nc.y, ta.y) AS v, nb.id AS bid
    FROM nb JOIN nc ON nb.x = nc.x) s3
  CROSS JOIN LATERAL (SELECT nd.y FROM nd WHERE nd.id = s3.bid OFFSET 0) d
) ON tx.id = ta.id;

-- a_left (as T4, with "WHERE nb.id <= 100" and nc.x + 50)
SELECT tx.id, s3.v FROM tx LEFT JOIN (ta CROSS JOIN LATERAL (
  SELECT coalesce(nc.y, ta.y) AS v FROM nb LEFT JOIN nc ON nb.x = nc.x + 50
  WHERE nb.id <= 100) s3) ON tx.id = ta.id;

-- b_nested
SELECT tx.id, s3.v FROM tx LEFT JOIN (ta CROSS JOIN LATERAL (
  SELECT coalesce(nd.y, ta.y) AS v
  FROM nb LEFT JOIN (nc LEFT JOIN nd ON nc.x = nd.x + 30) ON nb.x = nc.x + 50
  WHERE nb.id <= 100) s3) ON tx.id = ta.id;

-- c_extra
SELECT tx.id, s3.v FROM tx LEFT JOIN (ta CROSS JOIN LATERAL (
  SELECT coalesce(nc.y, ta.y) AS v
  FROM (nb LEFT JOIN nc ON nb.x = nc.x + 50) JOIN nd ON nd.x = nb.x
  WHERE nb.id <= 100) s3) ON tx.id = ta.id;

-- i_both_oj
SELECT tx.id, s3.v FROM tx LEFT JOIN (ta LEFT JOIN te ON ta.id = te.id
  CROSS JOIN LATERAL (
  SELECT coalesce(nc.y, te.y) AS v FROM nb LEFT JOIN nc ON nb.x = nc.x + 50
  WHERE nb.id <= 100) s3) ON tx.id = ta.id;

-- j_multi_oj
SELECT tx.id, s3.v FROM tx LEFT JOIN (ta CROSS JOIN LATERAL (
  SELECT coalesce(nc.y, nd.y, ta.y) AS v
  FROM nb LEFT JOIN (nc JOIN nd ON nc.x = nd.x) ON nb.x = nc.x + 50
  WHERE nb.id <= 100) s3) ON tx.id = ta.id;
```

The controls (with `nb.id <= 100` / `nc.id <= 100` filters like the
queries above):

- `d_onclause`: a_left with `AND nc.y = ta.y` added to the ON clause;
- `e_full`: `coalesce(nb.y, nc.y, ta.y)` over a FULL JOIN;
- `f_full1`: `coalesce(nc.y, ta.y)` over a FULL JOIN;
- `g_both`: `coalesce(nb.y, nc.y, ta.y)` over `nb LEFT JOIN nc`;
- `h_single`: `coalesce(nb.y, ta.y)` over `nb LEFT JOIN nc`.
