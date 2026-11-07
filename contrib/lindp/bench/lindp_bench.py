#!/usr/bin/env python3
#
# lindp_bench.py
#     Join search benchmark comparing LinDP++ with standard_join_search.
#
# Generates a random schema with random data, and random join queries, plans
# each query with standard_join_search and with LinDP++ (contrib/lindp), and
# writes the costs of the plans into a CSV file.  The schema, the data and the
# queries are determined by the seed and the number of relations.  See README
# for details.
#
# Copyright (c) 2026, PostgreSQL Global Development Group
#
# contrib/lindp/bench/lindp_bench.py
#

import argparse
import collections
import contextlib
import csv
import datetime
import hashlib
import json
import math
import os
import random
import re
import select
import shlex
import sys
import threading
import time

try:
    import psycopg2
    import psycopg2.extensions
except ImportError:
    psycopg2 = None                 # only --dry-run works without psycopg2

# Version of the generator, included in the fingerprint of the schema.  Bump
# it whenever the generated schema or data change, so that schemas created by
# an older version are not reused.
GENERATOR_VERSION = 2

# ANALYZE samples 300 rows per unit of the statistics target (30000 rows with
# the default target), and at most 3M rows (with the maximum target).
SAMPLE_ROWS_PER_TARGET = 300
DEFAULT_SAMPLE_ROWS = 30000
MAX_STATISTICS_TARGET = 10000

CSV_FIELDS = [
    'seed', 'relations', 'worker', 'query',
    'standard_status', 'standard_cost', 'standard_rows',
    'standard_planning_ms',
    'lindp_status', 'lindp_cost', 'lindp_rows', 'lindp_planning_ms',
    'cost_ratio', 'join_problems',
    'from_items', 'shape', 'density', 'left_joins', 'right_joins',
    'full_joins', 'cross_joins',
    'lateral', 'functions', 'rows_from', 'ordinality', 'values_lists',
    'recursive_ctes', 'semi_joins', 'anti_joins', 'subplans',
    'outer_anti_joins', 'derived', 'fenced_lateral', 'wrappers', 'distinct',
    'self_joins', 'key_joins', 'partial_key_joins', 'expr_key_joins',
    'join_clauses', 'join_pairs', 'max_join_pairs', 'filters',
    'standard_error', 'lindp_error',
]


# serializes the messages of the workers (with --workers)
log_lock = threading.Lock()


def log(msg):
    with log_lock:
        print(msg, file=sys.stderr, flush=True)


class Random(random.Random):
    """
    random.Random with the methods used by the generators implemented using
    random() only.  Python guarantees the same sequence of random() values for
    a given seed in all versions, but not for the other methods, and the
    generated schema and queries should not depend on the Python version.
    """

    def below(self, n):
        """A random integer in [0, n)."""
        return min(int(self.random() * n), n - 1)

    def randrange(self, start, stop=None):
        if stop is None:
            start, stop = 0, start
        return start + self.below(stop - start)

    def randint(self, a, b):
        return a + self.below(b - a + 1)

    def uniform(self, a, b):
        return a + (b - a) * self.random()

    def choice(self, seq):
        return seq[self.below(len(seq))]

    def shuffle(self, x):
        for i in range(len(x) - 1, 0, -1):
            j = self.below(i + 1)
            x[i], x[j] = x[j], x[i]

    def sample(self, population, k):
        pool = list(population)
        for i in range(k):
            j = i + self.below(len(pool) - i)
            pool[i], pool[j] = pool[j], pool[i]
        return pool[:k]


# ---------------------------------------------------------------------------
# Schema
# ---------------------------------------------------------------------------

class Column:
    """An integer column of a generated table (or of a subquery)."""

    def __init__(self, name, kind, lo, hi, nullable, expr=None, ref=None):
        self.name = name
        self.kind = kind            # id, fk, attr, key, extra or const
        self.lo = lo                # range of the non-NULL values
        self.hi = hi
        self.nullable = nullable    # may contain NULLs
        self.expr = expr            # expression generating the values
        self.ref = ref              # table referenced by a foreign key


class Table:
    def __init__(self, num, rows):
        self.num = num
        self.name = 't%d' % num
        self.rows = rows
        self.pk = True              # is id the primary key?
        self.pad = 0                # width of the pad column
        self.dataseed = 0           # setseed() argument for the data
        self.columns = []           # integer columns (except pad and keys)
        self.indexes = []           # tuples of column names
        self.keys = []              # key columns (see generate_keys)
        self.uniques = []           # unique keys (lists of key columns)

    def fks(self):
        return [c for c in self.columns if c.kind == 'fk']


class Schema:
    def __init__(self, name, tables):
        self.name = name
        self.tables = tables


def random_values(rng, lo, hi):
    """Expression generating random values in [lo, hi], uniform or skewed."""
    n = hi - lo + 1
    if rng.random() < 0.5:
        return '%d + floor(random() * %d)::int' % (lo, n)
    skew = rng.choice(['1.5', '2', '3', '4'])
    return '%d + floor(power(random(), %s) * %d)::int' % (lo, skew, n)


def attr_values(rng, rows, nd):
    """
    Expression generating (about) nd distinct values for a table with the
    given number of rows (i is the row number), and the maximum value.
    """
    x = rng.random()
    if x < 0.15:
        # uniform, not correlated with the row order
        return '(i %% %d)' % nd, min(nd, rows) - 1
    if x < 0.3:
        # correlated with the row order
        block = -(-rows // nd)
        return '((i - 1) / %d)' % block, (rows - 1) // block
    return random_values(rng, 0, nd - 1), nd - 1


def maybe_nulls(rng, expr):
    """Make a random fraction of the values NULL (sometimes)."""
    if rng.random() < 0.3:
        frac = rng.choice(['0.01', '0.05', '0.1', '0.25', '0.5'])
        return ('CASE WHEN random() < %s THEN NULL ELSE %s END'
                % (frac, expr), True)
    return expr, False


# primes for the permutations of the row numbers (see permutation)
PRIMES = [7919, 104729, 1299709, 15485863]


def permutation(rng, rows, base):
    """
    Expression generating a permutation of base .. base + rows - 1 (i is the
    row number), in the row order, or not correlated with it.
    """
    if rng.random() < 0.3:
        return 'i' if base == 1 else '(i - 1)'
    p = rng.choice([p for p in PRIMES if rows % p])
    return '((i::bigint * %d) %% %d%s)::int' % (
        p, rows, ' + 1' if base == 1 else '')


def key_nulls(rng, column):
    """Make a fraction of the values of the key column NULL."""
    column.expr = ('CASE WHEN (i %% 100) * %d %% 100 < %d THEN NULL '
                   'ELSE %s END' % (rng.choice([13, 37, 53, 71, 97]),
                                    rng.choice([1, 5, 10, 25, 50]),
                                    column.expr))
    column.nullable = True


def generate_keys(rng, t):
    """
    Unique keys of the table (besides the primary key), with unique indexes:
    a composite one (k1, k2), sometimes with NULLs in one of the columns, and
    a column u, usually with NULLs (the index allows many NULLs).  The values
    are computed from the row number, not by random(), so that the other
    columns have the same values as without the keys.  The keys are not in
    the columns of the table (see Table.keys), the queries reference them
    only explicitly (see unique_keys).
    """
    if rng.random() < 0.5:
        # j = m * k2 + k1, j a permutation of 0 .. rows - 1
        j = permutation(rng, t.rows, 0)
        hi = max(2, t.rows // 2)
        m = int(round(math.exp(rng.uniform(math.log(2), math.log(hi)))))
        m = max(2, min(m, hi))
        k1 = Column('k1', 'key', 0, min(m, t.rows) - 1, False,
                    '%s %% %d' % (j, m))
        k2 = Column('k2', 'key', 0, (t.rows - 1) // m, False,
                    '%s / %d' % (j, m))
        if rng.random() < 0.4:
            key_nulls(rng, rng.choice([k1, k2]))
        t.keys.extend([k1, k2])
        t.uniques.append([k1, k2])
    if rng.random() < 0.5:
        u = Column('u', 'key', 1, t.rows, False, permutation(rng, t.rows, 1))
        if rng.random() < 0.7:
            key_nulls(rng, u)
        t.keys.append(u)
        t.uniques.append([u])


def generate_schema(seed, nrels, min_rows, max_rows, worker=1):
    """
    Generate the tables t1 .. tN, with an id column (usually the primary key),
    foreign keys referencing other tables (t<K>_id), attribute columns a<K>
    with a random number of distinct values, unique keys (see generate_keys)
    and a pad column.  The table sizes are distributed log-uniformly between
    min_rows and max_rows.  With --workers, each worker has its own schema
    (worker 1 the same as without --workers).  The keys are generated using
    a separate random number generator, so that the rest of the schema is
    the same as without them.
    """
    if worker == 1:
        key = 'lindp-bench/%d/%d/schema' % (seed, nrels)
        name = 'lindp_bench_%d_%d' % (seed, nrels)
    else:
        key = 'lindp-bench/%d/%d/worker/%d/schema' % (seed, nrels, worker)
        name = 'lindp_bench_%d_%d_w%d' % (seed, nrels, worker)
    rng = Random(key)
    tables = []
    lo, hi = math.log(min_rows), math.log(max_rows)

    for num in range(1, nrels + 1):
        rows = int(round(math.exp(rng.uniform(lo, hi))))
        tables.append(Table(num, min(max(rows, min_rows), max_rows)))

    # referenced tables: a random tree, and a couple random extra references
    order = list(tables)
    rng.shuffle(order)
    refs = {}
    for k, t in enumerate(order):
        refs[t.num] = []
        if k > 0 and rng.random() < 0.85:
            refs[t.num].append(rng.choice(order[:k]))
        for _ in range(rng.choice([0, 0, 0, 1, 1, 2])):
            r = rng.choice(tables)
            if r in refs[t.num] or (r is t and rng.random() < 0.8):
                continue
            refs[t.num].append(r)

    for t in tables:
        t.pk = rng.random() < 0.8
        t.pad = rng.choice([0, 10, 20, 50, 100, 200])
        t.dataseed = rng.randint(0, 2 ** 30)

        if t.pk:
            t.columns.append(Column('id', 'id', 1, t.rows, False, 'i'))
        else:
            t.columns.append(Column('id', 'id', 1, t.rows, False,
                                    random_values(rng, 1, t.rows)))

        for r in sorted(refs[t.num], key=lambda x: x.num):
            expr, nullable = maybe_nulls(rng, random_values(rng, 1, r.rows))
            t.columns.append(Column('t%d_id' % r.num, 'fk', 1, r.rows,
                                    nullable, expr, r))

        for a in range(1, rng.randint(1, 4) + 1):
            nd = int(round(math.exp(rng.uniform(0, math.log(t.rows)))))
            nd = max(1, min(nd, t.rows))
            expr, maxval = attr_values(rng, t.rows, nd)
            expr, nullable = maybe_nulls(rng, expr)
            t.columns.append(Column('a%d' % a, 'attr', 0, maxval, nullable,
                                    expr))

        for c in t.columns:
            if c.kind == 'id' and t.pk:
                continue
            if rng.random() < {'id': 0.5, 'fk': 0.5, 'attr': 0.3}[c.kind]:
                t.indexes.append((c.name,))
        if rng.random() < 0.25:
            a, b = rng.sample(t.columns, 2)
            if (a.name, b.name) not in t.indexes:
                t.indexes.append((a.name, b.name))

    krng = Random('%s/keys' % key)
    for t in tables:
        generate_keys(krng, t)

    return Schema(name, tables)


def schema_sql(schema):
    """
    SQL statements creating the schema, loading the data, and collecting the
    statistics.

    The data are deterministic, generated by random() after setseed().  So are
    the statistics: ANALYZE samples all rows of tables with up to 3M rows,
    because the pad column (not used by the queries) gets a statistics target
    high enough for that.  (With a random sample the statistics would differ
    between runs.)  The statistics targets of the other columns are not
    affected.  VACUUM sets the visibility map, so that relallvisible is
    deterministic too.
    """
    stmts = ['CREATE SCHEMA %s' % schema.name,
             'SET search_path = %s' % schema.name]

    for t in schema.tables:
        cols = ['%s integer%s' % (c.name, '' if c.nullable else ' NOT NULL')
                for c in t.columns + t.keys]
        cols.append('pad text NOT NULL')
        stmts.append('CREATE TABLE %s (%s) WITH (autovacuum_enabled = off)'
                     % (t.name, ', '.join(cols)))
        if t.rows > DEFAULT_SAMPLE_ROWS:
            target = -(-t.rows // SAMPLE_ROWS_PER_TARGET)
            stmts.append('ALTER TABLE %s ALTER COLUMN pad SET STATISTICS %d'
                         % (t.name, min(target, MAX_STATISTICS_TARGET)))

    for t in schema.tables:
        stmts.append('SELECT setseed(%.9f)' % (t.dataseed / 2.0 ** 30))
        stmts.append('INSERT INTO %s (%s, pad)\nSELECT %s, repeat(\'x\', %d)\n'
                     'FROM generate_series(1, %d) AS s(i)'
                     % (t.name, ', '.join(c.name for c in t.columns + t.keys),
                        ',\n       '.join(c.expr for c in t.columns + t.keys),
                        t.pad, t.rows))

    for t in schema.tables:
        if t.pk:
            stmts.append('ALTER TABLE %s ADD PRIMARY KEY (id)' % t.name)
        for key in t.uniques:
            stmts.append('CREATE UNIQUE INDEX ON %s (%s)'
                         % (t.name, ', '.join(c.name for c in key)))
        for idx in t.indexes:
            stmts.append('CREATE INDEX ON %s (%s)' % (t.name, ', '.join(idx)))

    for t in schema.tables:
        for c in t.fks():
            if c.ref.pk:
                stmts.append('ALTER TABLE %s ADD FOREIGN KEY (%s) '
                             'REFERENCES %s (id)'
                             % (t.name, c.name, c.ref.name))

    for t in schema.tables:
        stmts.append('VACUUM (ANALYZE) %s' % t.name)

    return stmts


def schema_fingerprint(stmts):
    h = hashlib.sha256()
    h.update(('lindp_bench %d\n' % GENERATOR_VERSION).encode())
    for s in stmts:
        h.update(s.encode())
        h.update(b'\n')
    return 'lindp_bench %s' % h.hexdigest()[:32]


# ---------------------------------------------------------------------------
# Queries
# ---------------------------------------------------------------------------

class SetFunction:
    """
    generate_series() in FROM, in place of a table: a single column v, and no
    foreign keys (nor a primary key).
    """

    pk = False
    keys = []

    def __init__(self, column):
        self.columns = [column]

    @staticmethod
    def fks():
        return []


class DistinctTable:
    """
    SELECT DISTINCT of some columns of a table (possibly key columns), in
    place of the table (see choose_distinct): only those columns, and no
    primary key.
    """

    pk = False
    keys = []

    def __init__(self, table, columns):
        self.base = table
        self.num = table.num
        self.name = table.name
        self.rows = table.rows
        self.columns = columns

    def fks(self):
        return [c for c in self.columns if c.kind == 'fk']


class Source:
    """
    A VALUES list, a set-returning function or a recursive CTE, in place of
    a table (see choose_source): its columns, some of them copied from the
    table (like) with their foreign keys, or foreign keys in the domain of
    the referenced values (see domain_of), the estimated number of rows,
    and no primary key (nor unique keys).
    """

    pk = False
    keys = []
    uniques = []

    def __init__(self, columns, rows, like=None, nfuncs=1, ordinality=False,
                 coldef=False):
        self.columns = columns
        self.rows = rows
        self.like = like            # table the columns are copied from
        self.nfuncs = nfuncs        # functions (ROWS FROM, unnest of arrays)
        self.ordinality = ordinality    # WITH ORDINALITY (the column n)
        self.coldef = coldef        # with a column definition list

    def fks(self):
        return [c for c in self.columns if c.kind == 'fk']


class Cte(Source):
    """A recursive CTE (see make_cte), with the columns of the table."""

    def __init__(self, name, columns, rows, like):
        super().__init__(columns, rows, like)
        self.name = name
        self.sql = None             # the CTE (name AS (...))


class Rel:
    """A relation (range table entry) of a generated query."""

    def __init__(self, table):
        self.table = table          # Table (SetFunction, Source, ...)
        self.alias = None
        self.pos = 0
        # plain, wrapper, lateral, function, values, cte or semi
        self.kind = 'plain'
        self.flavor = None          # kind of the lateral subquery / function
        self.distinct = None        # distinct or on (see choose_distinct)
        self.distinct_on = []       # the DISTINCT ON columns
        self.order_by = None        # ORDER BY of DISTINCT ON
        self.leaf = None            # Leaf of the join tree
        self.block = None           # SemiBlock (of a relation in a sublink)
        self.quals = []             # quals of the wrapper / lateral subquery
        self.visible = []           # relations visible to a lateral subquery
        self.anchor = []            # candidates for the first correlation
        self.extra = None           # extra column of a wrapper / lateral
        self.extra_expr = None
        self.extra_rels = set()     # other relations the extra references
        self.lateral_rels = set()   # relations the function / extra reference
        self.func = None            # the function call (or VALUES list)

    def cols(self):
        if self.extra is not None:
            return self.table.columns + [self.extra]
        return self.table.columns


class Node:
    parent = None


class Leaf(Node):
    def __init__(self, rel):
        self.rel = rel
        rel.leaf = self


class Join(Node):
    def __init__(self, kind, left, right):
        self.kind = kind            # inner, left, right, full or cross
        self.left = left
        self.right = right
        self.quals = []
        self.on_true = False        # no clause connecting the two sides
        self.anti = None            # side tested by IS NULL (anti join)
        self.anti_null = None       # (relation, column, quals, scope)
        left.parent = self
        right.parent = self


class Derived(Node):
    """
    A subquery in FROM wrapping a join tree, possibly LATERAL.  The planner
    pulls it up, except for a LATERAL one with a fence (OFFSET 0, ORDER BY
    ... LIMIT, or DISTINCT), planned as a separate join problem.
    """

    def __init__(self, alias, child):
        self.alias = alias
        self.child = child
        self.quals = []
        self.exposed = []           # (rel, column name) exposed by it
        self.fence = None           # offset, limit or distinct (not pulled up)
        self.order_by = None        # ORDER BY expression (limit)
        self.limit = None           # LIMIT (limit)
        self.lateral = False
        self.visible = []           # relations it may reference (LATERAL)
        self.anchor = []            # candidates for the first correlation
        self.refs = []              # relations it references (LATERAL)
        self.extra_expr = None      # extra column v (under an outer join)
        self.extra_rels = set()     # relations a reference to v depends on
        self.uncorrelated = False   # LATERAL only through v (no WHERE)
        child.parent = self


class Values(Node):
    """
    A FROM-less LATERAL subquery, LATERAL (SELECT expr AS v), joined to a
    subtree on the nullable side of an outer join.  The planner pulls it up
    and removes it, so v (a PlaceHolderVar) is evaluated at the subtree.
    """

    def __init__(self, alias):
        self.alias = alias
        self.refs = []              # relations it references
        self.extra_expr = None
        self.extra_rels = set()


class Block:
    """
    A query block: the query itself, or the subquery of a sublink (see
    SemiBlock), with its relations, the join trees of its FROM clause, the
    derived tables and FROM-less subqueries in them, and its WHERE clause.
    """

    def __init__(self, rels):
        self.rels = rels            # relations of the FROM clause
        self.items = []             # roots of the FROM items
        self.joins = []             # joins of the join trees
        self.derived = []           # derived tables (Derived)
        self.values = []            # FROM-less subqueries (Values)
        self.quals = []             # WHERE (quals and SemiBlocks)


class SemiBlock(Block):
    """
    An EXISTS, NOT EXISTS, IN or NOT IN sublink (pulled up as semi/anti
    join), with a join tree of its relations, and possibly other sublinks
    nested in it.  An IN sublink may compare multiple expressions, (a.x,
    b.y) IN (SELECT c.x, c.y ...), and use another operator, a.x < ANY
    (SELECT c.x ...), and a NOT IN sublink negates it, NOT (a.x < ANY ...).
    The planner pulls up a NOT IN sublink (as an anti join) only if it
    proves that neither side is null (nonnull), otherwise it's a SubPlan.
    The join tree of a rich subquery has FULL joins, derived tables,
    LATERAL items, functions and FROM-less subqueries, like the FROM clause
    of the query (see add_semi_blocks).
    """

    def __init__(self, kind, rels, parent):
        super().__init__(rels)
        self.kind = kind            # exists, not exists, in or not in
        self.parent = parent        # SemiBlock it's nested in (or None)
        self.nested = []            # SemiBlocks nested in it
        self.rich = False           # rich subquery (see add_semi_blocks)
        self.in_exprs = []          # outer expressions of IN
        self.in_outer = []          # (relation, column) of the expressions
        self.in_targets = []        # (relation, column) returned for IN
        self.in_cols = []           # the returned expressions (SQL)
        self.in_op = '='            # operator of IN (= ANY), or of ANY
        self.nonnull = None         # NOT IN provably without nulls

    @property
    def tree(self):
        """The join tree of the relations (the single FROM item)."""
        return self.items[0] if self.items else None


JOIN_KEYWORDS = {'inner': 'JOIN', 'left': 'LEFT JOIN', 'right': 'RIGHT JOIN',
                 'full': 'FULL JOIN', 'cross': 'CROSS JOIN'}


class Query:
    def __init__(self, worker, num, sql, nrels, features):
        self.worker = worker
        self.num = num
        self.sql = sql
        self.nrels = nrels
        self.features = features


class QueryGenerator:
    """
    Generates a random join query of a given number of relations.

    The relations are split between the FROM clause and sublinks in WHERE or
    in ON clauses (EXISTS, NOT EXISTS, IN, NOT IN), which the planner turns
    into semi and anti joins.  The FROM clause has one or more items, each a
    random join tree (left-deep, right-deep, bushy) of inner, left, right and
    cross joins.  Leaves of the trees are tables (sometimes many copies of
    the same table), set-returning functions (LATERAL or not), VALUES lists
    (LATERAL or not) and recursive CTEs (see choose_source), simple
    subqueries (pulled up by the planner), and LATERAL subqueries (pulled up
    or not), whose output may reference another relation (a lateral
    PlaceHolderVar, when pulled up to the nullable side of an outer join).
    Subtrees may be wrapped in subqueries (pulled up by the planner), LATERAL
    ones too, and the inner joins at the top of a subquery are sometimes
    written as a FROM list.  Some subtrees are wrapped in LATERAL subqueries
    the planner does not pull up, with OFFSET 0, ORDER BY ... LIMIT or
    DISTINCT, correlated with one to three relations they are LATERAL to,
    preferably outputs of other LATERAL items, and sometimes with the extra
    column of a preceding one (see correlate_fenced).  The LATERAL
    subqueries not pulled up and the LATERAL functions within LATERAL
    subqueries may reference the relations those are LATERAL to.  Subtrees
    on the nullable side of outer joins may be joined to FROM-less LATERAL
    subqueries (removed by the planner), and subqueries there may get an
    extra column, a constant or an expression of their relations and of the
    relations they are LATERAL to (some are then correlated only by it).
    The extra columns become PlaceHolderVars evaluated at the subtrees, and
    are referenced in the target list and in join clauses.  Each join gets a
    clause connecting its two sides (preferably a foreign key join, or a
    join of the id columns, making equivalence classes of many relations),
    except that a join of a LATERAL item may be ON true, joined only by the
    lateral references.  Extra join clauses may be added anywhere, making
    the query graph cyclic.  Some join clauses are complex, referencing
    three or four relations (a.x + c.z = b.y, a.x + c.z = b.y + d.w), some
    clauses of two relations have an expression of both on one side (a.x +
    b.z = b.y), and the clauses of outer joins may reference the nullable
    sides of lower outer joins on their non-nullable side.  Some tables are
    replaced by SELECT DISTINCT or DISTINCT ON subqueries, which the planner
    does not pull up (see choose_distinct), and some joins (and sublinks)
    get clauses matching a unique key of a relation, the primary key or a
    unique index of a table (see generate_keys), or the DISTINCT columns
    of a subquery: all the columns of the key (the planner proves the join
    unique), some of them, or all of them with one through an expression
    the planner can't prove that with (see key_join).

    The subquery of a sublink joins one or more relations, by a random join
    tree of inner, left, right and cross joins (with join clauses as above),
    and may have other sublinks nested in it, in its WHERE clause or in the
    ON clauses of its joins (e.g. an anti join with a semi join on its right
    side).  The EXISTS and NOT EXISTS sublinks are correlated in the WHERE
    clauses of their subqueries, and a sublink nested in a subquery
    references only the relations of that subquery (the planner would not
    pull it up otherwise).  The IN and NOT IN sublinks compare one or more
    expressions of the relations outside to columns of the subquery, (a.x,
    b.y) IN (SELECT c.x, c.y ...), by equality or by another operator, a.x <
    ANY (SELECT c.x ...), the columns may be unique or have many duplicates,
    and some of the subqueries are correlated too (see in_sublink).  The
    planner turns a NOT IN sublink into an anti join only if it proves that
    neither side is null, which most of them allow, the others are SubPlans
    (see not_in_nulls).  The WHERE clause of a subquery references the
    nullable side of each outer join in it, when it's a single relation, by
    a non-strict join clause, so that the planner does not remove the join
    (the target list of the query does that for the FROM clause).  Without
    semijoins, the EXISTS and IN sublinks are NOT EXISTS and NOT IN, without
    antijoins, the NOT EXISTS and NOT IN sublinks are EXISTS and IN, and
    without both, there are no sublinks.  Without correlated, the IN and NOT
    IN sublinks are not correlated, and without composite, they compare a
    single expression.

    Some left, right and FULL joins (in the FROM clause, and in subqueries of
    sublinks) are reduced to anti joins by the planner: an IS NULL qual above
    the join tests a NOT NULL column (or the whole row) of a relation on its
    nullable side, LEFT JOIN b ... WHERE b.id IS NULL (see
    choose_anti_targets).  Strict clauses referencing the nullable side of
    such a join from above it would reduce it to an inner join instead (and
    the IS NULL qual to false), so they're not generated (see hidden).
    Without antijoins, there are no such joins.

    The joins of a query are sparse or dense (density, chosen randomly if
    None).  In sparse queries, each relation is joined to a few other
    relations (the join clauses connecting the sides of the joins, and a few
    extra ones).  Dense queries are close to a clique: there are no cross
    joins, an extra join clause is added for each pair of relations not
    joined yet (with a high probability), and sublinks are correlated with
    many relations.  The extra join clauses and the sublink correlations of
    dense queries reference relations on the nullable sides of outer joins
    non-strictly, coalesce(a.x, k), where a strict reference would reduce
    the outer join (in sparse queries, such extra join clauses are mostly
    skipped).  The density is chosen using a separate random number
    generator, so a query is the same as with the density given explicitly.

    Without complex_clauses, each join clause references two relations: no
    complex clauses are generated, the columns of pulled-up LATERAL
    subqueries do not reference other relations, the extra columns of
    subqueries under outer joins reference at most one relation (within the
    subquery), and merged columns of FULL joins (see below) are
    coalesce(a.x, k).

    All the subqueries and sublinks are pulled up by the planner, and so with
    the collapse limits set high enough, the query is a single join problem
    of all its relations, except for the NOT IN sublinks that may return
    nulls (SubPlans, their subqueries are separate join problems), and the
    LATERAL subqueries with a fence wrapping joins (separate join problems,
    each a single relation of the join problem containing it, see
    choose_fence).  Lateral subqueries with OFFSET 0, LIMIT or aggregates
    are planned separately, but contain only a single table, and count as
    one relation of the join problem.  The other LATERAL subqueries wrapping
    joins (and the FROM-less ones) reference only relations within the
    lowest outer join containing them (the planner would not pull them up
    otherwise), and semi and anti joins count as outer joins in this regard.
    So they have no sublinks in WHERE, and sublinks in ON clauses above them
    are put there only if the semi or anti join includes the relations they
    reference.

    FULL joins are generated only with full_joins, because the planner plans
    the two sides of each FULL join as separate join problems, and the FULL
    join itself as a join problem of two relations, which is a single
    relation of the join problem above it.  The planner requires merge- or
    hash-joinable conditions for FULL joins (a merge join needs all clauses
    merge-joinable, a hash join needs a hash-joinable one), and it replaces
    an equality by a constant true when the merged columns (see below) are
    equal to a constant, so the ON clauses of FULL joins have only merge-
    and hash-joinable equalities of the two sides.  Strict clauses
    referencing a side of a FULL join from above (in WHERE, or in the ON
    clause of an inner join) would reduce it to a left or inner join, so
    such clauses usually reference merged columns, coalesce(a.x, b.y), like
    the columns merged by FULL JOIN ... USING.  That includes restrictions
    on the relations under FULL joins, which are put above them.  The other
    features are generated as without full_joins, except that sublinks are
    not put into the ON clauses of FULL joins (they would not be pulled up),
    and LATERAL subqueries do not reference the left side of a FULL join
    (that's not allowed).
    """

    def __init__(self, schema, seed, nrels, num, full_joins=True,
                 complex_clauses=True, density=None, semijoins=True,
                 antijoins=True, correlated=True, composite=True, worker=1):
        self.schema = schema
        self.nrels = nrels
        self.worker = worker
        self.num = num
        self.full_joins = full_joins
        self.complex_clauses = complex_clauses
        self.semijoins = semijoins
        self.antijoins = antijoins
        self.correlated_in = correlated
        self.composite_in = composite
        # each worker generates different queries (worker 1 the same as
        # without --workers)
        if worker == 1:
            self.rng_key = 'lindp-bench/%d/%d/query/%d' % (seed, nrels, num)
        else:
            self.rng_key = ('lindp-bench/%d/%d/worker/%d/query/%d'
                            % (seed, nrels, worker, num))
        if density is None:
            density = Random('%s/density' % self.rng_key).choice(['sparse',
                                                                  'dense'])
        self.density = density
        self.rng = Random(self.rng_key)
        self.top = Block([])        # the query (the FROM clause and WHERE)
        self.from_rels = self.top.rels
        self.items = self.top.items
        self.joins = self.top.joins
        self.block_joins = []       # joins in the subqueries of sublinks
        self.derived = self.top.derived
        self.values = self.top.values
        self.where = self.top.quals
        self.blocks = []            # all SemiBlocks (nested ones too)
        self.nderived = 0           # derived tables (for unique aliases)
        self.nvalues = 0            # FROM-less subqueries (likewise)
        self.ctes = []              # recursive CTEs (Cte, see make_cte)
        self.nclauses = 0
        self.nfilters = 0
        self.key_joins = collections.Counter()  # by coverage (key_cover)
        self.pairs = set()          # pairs of relations (pos) joined
        self.clause_rels = None     # relations referenced by the clause
        # Is there an equality with a constant already?  Two of them might
        # get into the same equivalence class, making the query constant-false.
        self.eq_const = False

    # -- profile ------------------------------------------------------------

    def choose_profile(self):
        """Probabilities of the features of this query."""
        rng = self.rng
        p = {
            'shape': rng.choice(['left-deep', 'right-deep', 'bushy',
                                 'random']),
            'pairing': rng.choice(['random', 'star', 'chain']),
            'walk': rng.random() < 0.6,
            'fk': rng.choice([0.5, 0.8, 0.95]),
            'key': rng.choice([0.0, 0.0, 0.3, 0.8]),
            'dup': rng.choice([0.0, 0.05, 0.15]),
            'ties': rng.choice([0.5, 0.9]) if rng.random() < 0.1 else 0.0,
            'extra': rng.choice([0.0, 0.1, 0.3, 0.6]),
            'multi': rng.choice([0.0, 0.1, 0.3]),
            'odd': rng.choice([0.0, 0.1, 0.25]),
            'hyper': rng.choice([0.0, 0.0, 0.1, 0.3]),
            'filter': rng.choice([0.1, 0.3, 0.6]),
            'nullable_ok': rng.choice([0.0, 0.05, 0.2]),
            'order_by': rng.random() < 0.1,
        }
        plain = rng.random() < 0.25
        if plain:
            # plain inner joins
            p.update(outer=0.0, right=0.0, cross=0.0, lateral=0.0, semi=0.0,
                     wrapper=0.0, derived=0.0, items=0.0, function=0.0,
                     full=0.0, phv=0.0, semi_size=0.0, nest=0.0,
                     semi_outer=0.0)
        else:
            p.update(outer=rng.choice([0.0, 0.1, 0.3, 0.5]),
                     right=rng.choice([0.0, 0.3, 0.5]),
                     cross=rng.choice([0.0, 0.0, 0.05, 0.15]),
                     lateral=rng.choice([0.0, 0.1, 0.3]),
                     semi=rng.choice([0.0, 0.1, 0.2, 0.3, 0.5]),
                     wrapper=rng.choice([0.0, 0.1, 0.3]),
                     derived=rng.choice([0.0, 0.1, 0.3]),
                     items=rng.choice([0.0, 0.2, 0.5]),
                     function=rng.choice([0.0, 0.0, 0.05, 0.15]))
            # without full_joins, don't draw, so that the queries are the same
            p['full'] = (rng.choice([0.05, 0.1, 0.2, 0.4])
                         if self.full_joins else 0.0)
            # extra columns of subqueries under outer joins (PlaceHolderVars)
            p['phv'] = rng.choice([0.0, 0.3, 0.6])
            # subqueries of sublinks: probability of each further relation in
            # a subquery, of sublinks nested in it, and of its outer joins
            p['semi_size'] = rng.choice([0.4, 0.6, 0.8])
            p['nest'] = rng.choice([0.0, 0.5, 0.8])
            p['semi_outer'] = rng.choice([0.0, 0.3, 0.6])
        if not self.semijoins and not self.antijoins:
            p['semi'] = 0.0
        # probability of an outer join reduced to an anti join (see
        # choose_anti_targets), drawn using a separate random number
        # generator, so that the other choices are the same without antijoins
        p['anti'] = 0.0
        if self.antijoins:
            p['anti'] = Random('%s/anti' % self.rng_key).choice(
                [0.0, 0.0, 0.2, 0.5])
        # probability of a join subtree wrapped in a LATERAL subquery not
        # pulled up by the planner (see wrap_derived), only in queries with
        # LATERAL subqueries, drawn using a separate random number generator
        p['fence'] = 0.0
        if p['lateral']:
            p['fence'] = Random('%s/fence' % self.rng_key).choice(
                [0.0, 0.15, 0.3, 0.5])
        # probability of a sublink with a rich subquery (see add_semi_blocks),
        # drawn using a separate random number generator
        p['rich'] = Random('%s/rich' % self.rng_key).choice(
            [0.0, 0.3, 0.6, 1.0])
        # probabilities of a table replaced by a DISTINCT or DISTINCT ON
        # subquery (see choose_distinct), and of a join matching a unique key
        # (see key_clauses), drawn using a separate random number generator
        unique = Random('%s/unique' % self.rng_key)
        p['distinct'] = unique.choice([0.0, 0.1, 0.2, 0.4])
        p['unique'] = unique.choice([0.0, 0.2, 0.4, 0.7])
        # probability of a table replaced by a VALUES list, a set-returning
        # function or a recursive CTE (see choose_source), except in queries
        # of plain inner joins, drawn using a separate random number generator
        p['source'] = 0.0
        if not plain:
            p['source'] = Random('%s/source' % self.rng_key).choice(
                [0.0, 0.0, 0.1, 0.2, 0.4])
        # probability of an extra join clause for each pair of relations
        # (drawn only for dense queries, so that sparse ones are the same)
        p['dense'] = 0.0
        if self.density == 'dense':
            p['dense'] = rng.choice([0.6, 0.8, 1.0])
            p['cross'] = 0.0
        return p

    # -- join tree helpers --------------------------------------------------

    @staticmethod
    def rels_of(node):
        if isinstance(node, Leaf):
            return [node.rel]
        if isinstance(node, Values):
            return []
        if isinstance(node, Derived):
            return QueryGenerator.rels_of(node.child)
        return QueryGenerator.rels_of(node.left) + \
            QueryGenerator.rels_of(node.right)

    @staticmethod
    def nodes(node):
        """The subtree of the join tree (preorder)."""
        result = [node]
        if isinstance(node, Join):
            result += QueryGenerator.nodes(node.left) + \
                QueryGenerator.nodes(node.right)
        elif isinstance(node, Derived):
            result += QueryGenerator.nodes(node.child)
        return result

    @staticmethod
    def chain(node):
        """Derived tables containing the node (outermost first)."""
        result = []
        node = node.parent
        while node is not None:
            if isinstance(node, Derived):
                result.append(node)
            node = node.parent
        result.reverse()
        return result

    @staticmethod
    def nullable_within(rel, root):
        """
        Is the relation on the nullable side of an outer join within the
        subtree (or anywhere, if root is None)?
        """
        return QueryGenerator.nulled(rel.leaf, root)

    @staticmethod
    def nulled(node, root):
        """
        Is the node on the nullable side of an outer join within the subtree
        (or anywhere, if root is None)?
        """
        while node is not root and node.parent is not None:
            parent = node.parent
            if isinstance(parent, Join):
                if parent.kind == 'full':
                    return True
                if parent.kind == 'left' and node is parent.right:
                    return True
                if parent.kind == 'right' and node is parent.left:
                    return True
            node = parent
        return False

    @staticmethod
    def hidden(x, root):
        """
        Is the relation (or node) on the nullable side of an outer join
        reduced to an anti join (see choose_anti_targets) within the subtree
        (or anywhere, if root is None)?  A strict reference to it from above
        the join would reduce the join to an inner join instead (and the IS
        NULL qual to false).
        """
        node = x.leaf if isinstance(x, Rel) else x
        while node is not root and node.parent is not None:
            parent = node.parent
            if isinstance(parent, Join) and parent.anti is not None and \
                    getattr(parent, parent.anti) is node:
                return True
            node = parent
        return False

    def unhidden(self, rels, node):
        """
        The relations a clause in the node (e.g. the correlation of a LATERAL
        subquery, or the ON clause of a join, for the relations of its sides)
        may reference, except those on the nullable side (not containing the
        node) of an outer join reduced to an anti join (see hidden).  They
        are null in all rows there, so the subquery would return no rows (or
        nulls), and the join would never match, or (with a non-strict
        reference) compare constants, contradicting each other.
        """
        return [r for r in rels
                if not self.hidden(r, self.lca(r.leaf, node))]

    @staticmethod
    def fenced(node, root):
        """
        Is the node within a derived table with a fence (see wrap_derived)
        within the subtree (or the subtree itself)?
        """
        while node is not root and node.parent is not None:
            node = node.parent
            if isinstance(node, Derived) and node.fence:
                return True
        return False

    @staticmethod
    def lowest_outer_join(node):
        """
        The lowest outer join containing the node (on either side), within
        the innermost derived table containing it.  None if there's none.
        """
        while node.parent is not None:
            parent = node.parent
            if isinstance(parent, Derived):
                return None
            if parent.kind in ('left', 'right', 'full'):
                return parent
            node = parent
        return None

    @staticmethod
    def semi_wrapped(join):
        """
        The subtree a sublink in the ON clause of the (inner, left or right)
        join is pulled up above, as a semi or anti join: the join itself, or
        its nullable side.
        """
        if join.kind == 'left':
            return join.right
        if join.kind == 'right':
            return join.left
        return join

    def semi_safe(self, node, block):
        """
        Can a semi or anti join be placed above the node (of the query block)?
        The planner would not pull up LATERAL derived tables (and FROM-less
        subqueries) within it, referencing relations outside of it (a semi or
        anti join is an outer join in this regard).  That does not matter for
        the derived tables with a fence, which the planner does not pull up
        anyway.
        """
        within = self.rels_of(node)
        return all(r in within for d in block.derived + block.values
                   if (isinstance(d, Values) or
                       (d.lateral and not d.fence)) and
                   self.lca(node, d) is node for r in d.refs)

    @staticmethod
    def lca(a, b):
        ancestors = set()
        node = a
        while node is not None:
            ancestors.add(node)
            node = node.parent
        node = b
        while node is not None:
            if node in ancestors:
                return node
            node = node.parent
        return None

    def item_of(self, node):
        while node.parent is not None:
            node = node.parent
        return self.items.index(node)

    def preceding_items(self, root):
        """
        The FROM items of the query preceding the root of a join tree (none
        for the join tree of a sublink).
        """
        if root in self.items:
            return self.items[:self.items.index(root)]
        return []

    def visible_rels(self, leaf):
        """
        Relations a LATERAL subquery in the leaf may reference: the left sides
        of inner and left joins the leaf is on the right side of, and the
        preceding FROM items (unless within a subquery).
        """
        visible = []
        node = leaf
        while node.parent is not None:
            parent = node.parent
            if isinstance(parent, Derived):
                return visible
            if node is parent.right and parent.kind not in ('right', 'full'):
                visible.extend(self.rels_of(parent.left))
            node = parent
        for item in self.preceding_items(node):
            visible.extend(self.rels_of(item))
        return visible

    def correlated(self, node, visible):
        """
        Relations for the first correlation of a LATERAL item in the node.
        If the item is the right side of an inner or left join, the join
        sometimes gets no join clause (ON true), and the first correlation
        then references the left side of the join.
        """
        join = node.parent
        if isinstance(join, Join) and node is join.right and \
                join.kind in ('inner', 'left') and self.rng.random() < 0.5:
            join.on_true = True
            return self.rels_of(join.left)
        return visible

    def ref(self, rel, col, scope):
        """
        Reference to a column of a relation, from a place within the given
        derived tables (outermost first).  Relations in derived tables not
        containing the place are referenced through the derived tables,
        which expose the column as <alias>_<column>.  Within a join clause,
        the relation is recorded as referenced by it (with the relations the
        column references, for an extra column of a pulled-up subquery).
        The relation may also be a derived table or a FROM-less subquery,
        with the extra column v.  The derived tables are those of the query
        block of the relation (a relation in a sublink is referenced from
        the WHERE clause of its subquery with no derived tables).
        """
        if self.clause_rels is not None:
            if isinstance(rel, Rel):
                self.clause_rels.add(rel)
            if col == 'v':
                self.clause_rels.update(rel.extra_rels)
        chain = self.chain(rel.leaf if isinstance(rel, Rel) else rel)
        k = len(scope)
        assert chain[:k] == scope
        if len(chain) == k:
            return '%s.%s' % (rel.alias, col)
        for d in chain[k:]:
            if (rel, col) not in d.exposed:
                d.exposed.append((rel, col))
        return '%s.%s_%s' % (chain[k].alias, rel.alias, col)

    def outer_ref(self, rel, col, scope):
        """
        Reference to a column of a relation, from a place within the given
        derived tables, where the relation may be outside some of them (a
        relation visible to a LATERAL derived table, referenced from within
        it).  The relation may also be a derived table or a FROM-less
        subquery, with the extra column v (as in ref).
        """
        chain = self.chain(rel.leaf if isinstance(rel, Rel) else rel)
        k = 0
        while k < min(len(chain), len(scope)) and chain[k] is scope[k]:
            k += 1
        return self.ref(rel, col, scope[:k])

    def refs(self, scope):
        return lambda rel, col: self.ref(rel, col, scope)

    def prefer_nonnullable(self, rels, root):
        """
        Relations to reference in a strict clause.  Clauses referencing the
        nullable side of an outer join from above would turn the outer join
        into an inner join, so that's done only occasionally, and never for
        the outer joins reduced to anti joins (see hidden).
        """
        ok = [r for r in rels if not self.nullable_within(r, root)]
        if ok and self.rng.random() >= self.p['nullable_ok']:
            return ok
        return [r for r in rels if not self.hidden(r, root)]

    def third_rel(self, rels, exclude, strict, root=None):
        """
        A random relation (not excluded) for the third or fourth relation of
        a complex join clause, preferably not nullable within the subtree (or
        anywhere, if root is None) for a strict clause.  None if there's no
        such relation, or without complex clauses.
        """
        if not self.complex_clauses:
            return None
        others = [r for r in rels if r not in exclude]
        if others and strict:
            others = self.prefer_nonnullable(others, root)
        return self.rng.choice(others) if others else None

    def full_partner(self, rel, root):
        """
        A random relation on the other side of the lowest FULL join with the
        relation on one side, within the subtree (or anywhere, if root is
        None).  None if there's no such FULL join.
        """
        node = rel.leaf
        while node is not root and node.parent is not None:
            parent = node.parent
            if isinstance(parent, Join) and parent.kind == 'full':
                other = parent.left if node is parent.right else parent.right
                return self.rng.choice(self.rels_of(other))
            node = parent
        return None

    def merged_refs(self, ref, places):
        """
        References for a strict clause referencing relations within subtrees,
        given as (relation, subtree root) pairs.  The references to relations
        on either side of a FULL join within the subtree are merged columns,
        coalesce(a.x, b.y) with b on the other side of the FULL join (like the
        columns merged by FULL JOIN ... USING), so that the clause does not
        reduce the FULL join to a left or inner join (except occasionally).
        Without complex clauses, the merged columns are coalesce(a.x, k), so
        that the clause does not reference more relations.
        """
        if not self.full_joins:
            return ref
        partners = {}
        for rel, root in places:
            if rel is None:
                continue
            other = self.full_partner(rel, root)
            if other is not None and \
                    self.rng.random() >= self.p['nullable_ok']:
                partners[rel] = other
        if not partners:
            return ref

        def merged(rel, col):
            other = partners.get(rel)
            if other is None:
                return ref(rel, col)
            if not self.complex_clauses:
                return 'coalesce(%s, %d)' % (ref(rel, col),
                                             self.rng.randint(0, 10))
            names = [c.name for c in other.cols()]
            ocol = col if col in names else self.rng.choice(names)
            return 'coalesce(%s, %s)' % (ref(rel, col), ref(other, ocol))
        return merged

    @staticmethod
    def fk_target(rel):
        """
        The table the foreign keys joining the relation by its id reference:
        its table, or the table a VALUES list or a CTE copies the columns of
        (see Source).
        """
        return getattr(rel.table, 'like', None) or rel.table

    @staticmethod
    def fk_linked(a, b):
        target = QueryGenerator.fk_target
        return any(c.ref is target(b) for c in a.table.fks()) or \
            any(c.ref is target(a) for c in b.table.fks())

    @staticmethod
    def domain_of(rel, col):
        """
        The table whose ids the values of the column of the relation are (a
        foreign key references it, or it's the id of the table), or None.
        """
        if col.kind == 'fk':
            return col.ref
        if col.kind == 'id':
            t = getattr(rel.table, 'base', None) or \
                QueryGenerator.fk_target(rel)
            return t if isinstance(t, Table) else None
        return None

    @staticmethod
    def key(rel):
        """The key column of the relation (id, or v of a function)."""
        return rel.table.columns[0].name

    # -- clauses ------------------------------------------------------------

    def begin_clause(self, a, b):
        """Start recording the relations referenced by a join clause."""
        self.clause_rels = {a, b}

    def end_clause(self):
        """The pairs of relations referenced by the join clause are joined."""
        pos = sorted(r.pos for r in self.clause_rels)
        for i, x in enumerate(pos):
            self.pairs.update((x, y) for y in pos[i + 1:])
        self.clause_rels = None

    def joined(self, a, b):
        return (min(a.pos, b.pos), max(a.pos, b.pos)) in self.pairs

    def join_clause(self, a, b, ref, third=None, fourth=None, equi=False,
                    own=None):
        """
        A join clause between relations a and b (a foreign key join, an
        equality or something else).  It may be a complex clause, referencing
        a third relation (on the side of a) and possibly a fourth one (on the
        side of b), e.g. a.x + c.z = b.y + d.w.  ref(rel, column) produces
        the references.  With equi, the clause is a merge- and hash-joinable
        equality of expressions of the two sides (not of constant columns,
        which the planner would substitute).  own is a subquery relation
        referenced from within the subquery, where only the columns of its
        table are available.
        """
        self.begin_clause(a, b)
        clause = self.make_join_clause(a, b, ref, third, fourth, equi, own)
        self.end_clause()
        return clause

    def make_join_clause(self, a, b, ref, third, fourth, equi, own):
        rng = self.rng
        self.nclauses += 1

        def cols(rel):
            return rel.table.columns if rel is own else rel.cols()

        fks = [(c, False) for c in a.table.fks()
               if c.ref is self.fk_target(b)] + \
            [(c, True) for c in b.table.fks() if c.ref is self.fk_target(a)]
        if fks and rng.random() < self.p['fk']:
            c, reverse = rng.choice(fks)
            if reverse:
                return '%s = %s' % (ref(b, c.name), ref(a, 'id'))
            return '%s = %s' % (ref(a, c.name), ref(b, 'id'))
        if rng.random() < self.p['key']:
            return '%s = %s' % (ref(a, self.key(a)), ref(b, self.key(b)))

        acols, bcols = cols(a), cols(b)
        if equi:
            acols = [c for c in acols if c.kind != 'const']
            bcols = [c for c in bcols if c.kind != 'const']
        x = ref(a, rng.choice(acols).name)
        y = ref(b, rng.choice(bcols).name)
        if third is not None and rng.random() < self.p['hyper']:
            kind = 3
        elif rng.random() >= self.p['odd']:
            return '%s = %s' % (x, y)
        else:
            kind = rng.choice([0, 3, 4]) if equi else rng.randrange(6)
        if kind == 0:
            if rng.random() < 0.5:
                return '%s = %s + %d' % (x, y, rng.randint(1, 10))
            m = rng.randint(2, 20)
            return '%s %% %d = %s %% %d' % (x, m, y, m)
        if kind == 1:
            if rng.random() < 0.5:
                return '%s %s %s' % (x, rng.choice(['<', '<=', '>', '<>']), y)
            k = rng.randint(1, 100)
            return '%s BETWEEN %s - %d AND %s + %d' % (x, y, k, y, k)
        if kind == 2:
            x2 = ref(a, rng.choice(cols(a)).name)
            y2 = ref(b, rng.choice(cols(b)).name)
            return '(%s = %s OR %s = %s)' % (x, y, x2, y2)
        if kind == 3 and not equi and \
                (third is None or rng.random() < 0.2):
            # a complex clause of two relations, an expression of both
            # relations on one side (not hash-joinable)
            z = ref(b, rng.choice(cols(b)).name)
            return '%s + %s %s %s' % (x, z, rng.choice(['=', '=', '<']), y)
        if kind == 3 and third is not None:
            z = ref(third, rng.choice(cols(third)).name)
            if fourth is not None and rng.random() < 0.5:
                y = '%s + %s' % (y, ref(fourth, rng.choice(cols(fourth)).name))
            op = '='
            if not equi and rng.random() < 0.3:
                op = rng.choice(['<', '<=', '>', '>=', '<>'])
            return '%s + %s %s %s' % (x, z, op, y)
        if kind == 4:
            return 'coalesce(%s, %d) = %s' % (x, rng.randint(0, 10), y)
        if kind == 5:
            return '%s IS NOT DISTINCT FROM %s' % (x, y)
        return '%s = %s' % (x, y)

    def filter_clause(self, col, x):
        """
        A restriction on the column (referenced as x).  There's at most one
        equality with a constant in a query (IN lists with a single value are
        equalities too).
        """
        rng = self.rng
        self.nfilters += 1

        def val():
            return rng.randint(col.lo, col.hi)

        if col.nullable and rng.random() < 0.15:
            return '%s IS %sNULL' % (x, rng.choice(['', 'NOT ']))
        t = rng.random()
        if t < 0.3 and not self.eq_const:
            self.eq_const = True
            return '%s = %d' % (x, val())
        if t < 0.3:
            t = 0.7
        if t < 0.55:
            return '%s %s %d' % (x, rng.choice(['<', '<=', '>', '>=']), val())
        if t < 0.7:
            lo, hi = sorted((val(), val()))
            return '%s BETWEEN %d AND %d' % (x, lo, hi)
        if t < 0.8:
            vals = sorted(set(val() for _ in range(rng.randint(2, 5))))
            if len(vals) < 2:
                vals.append(vals[0] + 1)
            return '%s IN (%s)' % (x, ', '.join(str(v) for v in vals))
        if t < 0.9:
            m = rng.randint(2, 10)
            return '%s %% %d = %d' % (x, m, rng.randint(0, m - 1))
        return '%s <> %d' % (x, val())

    # -- unique keys --------------------------------------------------------

    @staticmethod
    def unique_keys(rel):
        """
        The unique keys of the relation (lists of columns) the planner can
        prove a join to it unique with, when the join clauses match all
        columns of a key by equalities with expressions of the other side:
        the primary key and the unique keys (see generate_keys) of a table,
        referenced directly or through a pulled-up subquery, all columns of
        a SELECT DISTINCT subquery, and the ON columns of a SELECT DISTINCT
        ON one (not the keys of its table, see choose_distinct).
        """
        t = rel.table
        if rel.distinct == 'distinct':
            return [t.columns]
        if rel.distinct == 'on':
            return [rel.distinct_on]
        if rel.kind in ('plain', 'semi', 'wrapper') or \
                (rel.kind == 'lateral' and rel.flavor == 'plain'):
            return ([[t.columns[0]]] if t.pk else []) + t.uniques
        return []

    @staticmethod
    def under_full(rel, root):
        """
        Is the relation under a FULL join within the subtree (or anywhere,
        if root is None)?
        """
        node = rel.leaf
        while node is not root and node.parent is not None:
            node = node.parent
            if isinstance(node, Join) and node.kind == 'full':
                return True
        return False

    def key_rels(self, rels, root, strict):
        """
        Relations (of the subtree) to match a unique key of: those with
        unique keys, not under a FULL join, or within a derived table with
        a fence, within the subtree (the planner never joins such relation
        alone to the other side of the join then), and preferably not on
        the nullable side of an outer join for a strict clause.
        """
        if strict:
            rels = self.prefer_nonnullable(rels, root)
        return [r for r in rels if self.unique_keys(r) and
                not self.under_full(r, root) and
                not self.fenced(r.leaf, root)]

    def key_cover(self, key, max_cols=None, expr=True):
        """
        How the join clauses match the unique key: 'complete' (all its
        columns, the planner proves the join unique), 'partial' (some of
        them, at most max_cols, it does not), or 'expr' (all of them, but
        one through an expression it can't prove that with, preferably a
        nullable column, see key_clause), only with expr.  Returns that,
        the columns to match (in random order), and the column to match
        through the expression (None if there's none).
        """
        rng = self.rng
        n = len(key)
        t = rng.random()
        cover = 'complete' if t < 0.5 else 'partial' if t < 0.75 else 'expr'
        if cover == 'expr' and not expr:
            cover = 'partial'
        if cover == 'partial' and n == 1:
            cover = 'expr' if expr else 'complete'
        if max_cols is not None and n > max_cols:
            cover = 'partial'
        if cover == 'partial':
            return cover, rng.sample(key, rng.randint(
                1, min(n - 1, max_cols or n))), None
        cols = rng.sample(key, n)
        if cover == 'complete':
            return cover, cols, None
        nullable = [c for c in key if c.nullable]
        if nullable and rng.random() < 0.7:
            return cover, cols, rng.choice(nullable)
        return cover, cols, rng.choice(key)

    def key_partner(self, outer, rel, col):
        """
        The column of the outer relation to match with the key column (of
        relation rel): usually a foreign key referencing the table (for its
        id), referencing the same table or its id (for a foreign key, see
        matching), otherwise a column with overlapping values (not a
        constant, see make_join_clause).
        """
        rng = self.rng
        names = self.matching(outer, rel, col)
        if names and rng.random() < 0.8:
            return rng.choice(names)
        cols = [c for c in outer.cols() if c.kind != 'const']
        overlap = [c for c in cols if c.lo <= col.hi and col.lo <= c.hi]
        return rng.choice(overlap or cols).name

    def key_clause(self, y, x, col, defeat, equi):
        """
        A join clause matching the key column (referenced as y) with the
        expression x of the other side: an equality (where x may be an
        expression, or a cast to bigint, the planner proves the join unique
        with that too), or with defeat a clause the planner can't prove the
        join unique with.  For a nullable column, that's y IS NOT DISTINCT
        FROM x, or coalesce(y, k) = x, both matching many rows (the planner
        would simplify them to y = x for a NOT NULL column), otherwise y + 0
        = x or y::bigint = x (still unique).  With equi, the clause is a
        merge- and hash-joinable equality.
        """
        rng = self.rng
        if defeat and col.nullable:
            if not equi and rng.random() < 0.5:
                return '%s IS NOT DISTINCT FROM %s' % (y, x)
            y = 'coalesce(%s, %d)' % (y, rng.randint(col.lo, col.hi))
        elif defeat:
            y = rng.choice(['%s + 0', '%s::bigint']) % y
        else:
            t = rng.random()
            if t < 0.15:
                x = '%s + %d' % (x, rng.randint(1, 10))
            elif t < 0.25:
                x = '%s::bigint' % x
        if rng.random() < 0.5:
            return '%s = %s' % (x, y)
        return '%s = %s' % (y, x)

    def key_clauses(self, rel, outs, ref, equi=False):
        """
        Join clauses matching a random unique key of the relation (see
        unique_keys) with columns of random relations outs (see key_partner),
        completely or not (see key_cover).  ref(rel, column) produces the
        references, with equi the clauses are merge- and hash-joinable.
        """
        rng = self.rng
        cover, cols, defeat = self.key_cover(rng.choice(self.unique_keys(rel)))
        self.key_joins[cover] += 1
        clauses = []
        for col in cols:
            a = rng.choice(outs)
            self.nclauses += 1
            self.begin_clause(a, rel)
            x = ref(a, self.key_partner(a, rel, col))
            clauses.append(self.key_clause(ref(rel, col.name), x, col,
                                           col is defeat, equi))
            self.end_clause()
        return clauses

    def key_side(self, side, other, ref, equi=False):
        """
        Join clauses matching a unique key of a relation on one side of a
        join (see key_rels) with relations on the other side (see
        key_clauses).  The sides are (relations, subtree root, strict), the
        clauses are strict for the relations of a side if strict (preferably
        not on the nullable side of an outer join within it, and with the
        columns of relations under FULL joins merged, see merged_refs).
        None if there's no such relation.
        """
        rels, root, strict = side
        orels, oroot, ostrict = other
        cands = self.key_rels(rels, root, strict)
        outs = self.prefer_nonnullable(orels, oroot) if ostrict else orels
        if not cands or not outs:
            return None
        ref = self.merged_refs(ref, [(r, oroot) for r in outs]
                               if ostrict else [])
        return self.key_clauses(self.rng.choice(cands), outs, ref, equi)

    def key_join(self, sides, ref, equi=False):
        """
        Join clauses connecting the two sides of a join (or FROM items),
        matching a unique key of a relation on either side (usually the
        right one) with relations on the other side (see key_side), with
        probability p['unique'].  None if there's no such relation (or no
        clauses).
        """
        rng = self.rng
        if rng.random() >= self.p['unique']:
            return None
        order = [0, 1] if rng.random() < 0.3 else [1, 0]
        for i in order:
            clauses = self.key_side(sides[i], sides[1 - i], ref, equi)
            if clauses:
                return clauses
        return None

    # -- generation ---------------------------------------------------------

    def choose_rels(self):
        """The relations: all tables in random order, some repeated."""
        rng = self.rng
        tables = list(self.schema.tables)
        rng.shuffle(tables)
        tables = tables[:self.nrels]
        for i in range(len(tables)):
            if rng.random() < self.p['dup']:
                tables[i] = rng.choice(self.schema.tables)
        if self.p['ties']:
            # many copies of one or two tables (ties between join orders)
            pool = rng.sample(self.schema.tables,
                              min(rng.randint(1, 2), len(self.schema.tables)))
            for i in range(len(tables)):
                if rng.random() < self.p['ties']:
                    tables[i] = rng.choice(pool)
        rels = [Rel(t) for t in tables]

        # order the relations by a random walk on the foreign keys
        if self.p['walk']:
            walk = [rels.pop(0)]
            while rels:
                linked = [r for r in rels
                          if any(self.fk_linked(r, w) for w in walk)]
                r = rng.choice(linked) if linked else rels[0]
                rels.remove(r)
                walk.append(r)
            rels = walk
        return rels

    def build_tree(self, rels, joins, block=None):
        """
        A random join tree of the relations (of a FROM item, or of the
        subquery of the sublink block), adding its joins to the list.  The
        subqueries of sublinks have FULL joins only if they're rich (see
        add_semi_blocks), and their own probability of outer joins.
        """
        rng = self.rng
        if len(rels) == 1:
            return Leaf(rels[0])

        shape = self.p['shape']
        if rng.random() < 0.2:
            shape = 'random'
        if shape == 'left-deep':
            split = len(rels) - 1
        elif shape == 'right-deep':
            split = 1
        elif shape == 'bushy':
            split = (len(rels) + rng.randint(0, 1)) // 2
        else:
            split = rng.randint(1, len(rels) - 1)

        left = self.build_tree(rels[:split], joins, block)
        right = self.build_tree(rels[split:], joins, block)

        full = block is None or block.rich
        if rng.random() < self.p['cross']:
            kind = 'cross'
        elif full and self.p['full'] and rng.random() < self.p['full']:
            kind = 'full'
        elif rng.random() < (self.p['semi_outer'] if block is not None
                             else self.p['outer']):
            kind = 'right' if rng.random() < self.p['right'] else 'left'
        else:
            kind = 'inner'
        join = Join(kind, left, right)
        joins.append(join)
        return join

    def wrap_derived(self, block, key):
        """
        Wrap random join subtrees (of the query block) in subqueries.  Some
        subtrees (at most three) are wrapped in LATERAL subqueries the planner
        does not pull up (see choose_fence), chosen using separate random
        number generators (named by the key), so that the other subqueries
        are the same.
        """
        fenced = 0
        for i, join in enumerate(self.preorder_joins(block)):
            wrap = self.rng.random() < self.p['derived']
            fence = None
            if self.p['fence'] and fenced < 3:
                with self.side_rng('%s/%d' % (key, i)):
                    fence = self.choose_fence(join, block)
            if not wrap and fence is None:
                continue
            parent = join.parent
            self.nderived += 1
            d = Derived('d%d' % self.nderived, join)
            d.fence = fence
            if fence is not None:
                fenced += 1
            self.replace(join, parent, d, block)
            block.derived.append(d)

    def choose_fence(self, join, block):
        """
        The fence of a LATERAL subquery to wrap the join subtree in, or None:
        OFFSET 0, ORDER BY ... LIMIT, or DISTINCT, with which the planner
        does not pull up the subquery, and plans it as a separate join
        problem (with the references to the relations outside as parameters).
        The subtree has at most half of the relations of the query block (at
        least two), so that the rest of the query remains a large join
        problem, and some relations visible to it (see visible_rels), or it's
        within a subquery like that, which has some.
        """
        rng = self.rng
        if rng.random() >= self.p['fence'] or \
                len(self.rels_of(join)) > max(2, len(block.rels) // 2):
            return None
        if not self.visible_rels(join) and \
                not any(d.fence for d in self.chain(join)):
            return None
        return rng.choice(['offset', 'limit', 'distinct'])

    def replace(self, node, parent, new, block):
        """
        Put the new node in place of the node (a child of parent, or a root
        of the join trees of the query block).
        """
        new.parent = parent
        if parent is None:
            block.items[block.items.index(node)] = new
        elif isinstance(parent, Derived):
            parent.child = new
        elif parent.left is node:
            parent.left = new
        else:
            parent.right = new

    @staticmethod
    def preorder_joins(block):
        result = []

        def walk(node):
            if isinstance(node, Join):
                result.append(node)
                walk(node.left)
                walk(node.right)
            elif isinstance(node, Derived):
                walk(node.child)

        for item in block.items:
            walk(item)
        return result

    def outer_visible(self, node):
        """
        Relations visible to the LATERAL derived tables containing the node,
        outside of them.  The non-pulled-up LATERAL subqueries and functions
        within the derived tables may reference them too (the pulled-up ones
        may not, the planner would not pull up the derived table if their
        quals end up under an outer join within it).
        """
        result = []
        for d in self.chain(node):
            if d.lateral:
                for r in d.visible:
                    if r not in result:
                        result.append(r)
        return result

    def choose_leaf_kinds(self, block):
        rng = self.rng
        for rel in block.rels:
            rel.visible = self.visible_rels(rel.leaf)
            outer = self.outer_visible(rel.leaf)
            # more often within LATERAL derived tables, so that the relations
            # visible to them are referenced both directly (by non-pulled-up
            # subqueries) and through their extra columns (PlaceHolderVars)
            prob = self.p['lateral'] * (2 if outer else 1)
            if rng.random() < self.p['function']:
                self.make_function(rel, outer)
            elif (rel.visible or outer) and rng.random() < prob:
                rel.kind = 'lateral'
                rel.flavor = rng.choice(['plain', 'offset', 'offset', 'limit',
                                         'agg'])
                if rel.flavor == 'plain' and not rel.visible:
                    rel.flavor = 'offset'
                if rel.flavor != 'plain':
                    rel.visible = rel.visible + outer
                rel.anchor = self.correlated(rel.leaf, rel.visible)
                # the extra column of a pulled-up subquery references another
                # relation, making the clauses referencing it complex
                if rel.flavor != 'agg' and rng.random() < 0.3 and \
                        (self.complex_clauses or rel.flavor != 'plain'):
                    self.lateral_extra(rel)
            elif rng.random() < self.p['wrapper']:
                rel.kind = 'wrapper'
                attrs = [c for c in rel.table.columns if c.kind == 'attr']
                c = rng.choice(attrs)
                t = rng.random()
                if t < 0.6:
                    k = rng.randint(c.lo, c.hi)
                    rel.extra_expr = 'coalesce(%s.%s, %d)' % (rel.alias,
                                                              c.name, k)
                    rel.extra = Column('v', 'extra', c.lo, c.hi, False)
                elif t < 0.8:
                    k = rng.randint(1, 10)
                    rel.extra_expr = '%s.%s + %d' % (rel.alias, c.name, k)
                    rel.extra = Column('v', 'extra', c.lo + k, c.hi + k,
                                       c.nullable)
                elif not self.eq_const:
                    # equalities with v are equalities with a constant
                    self.eq_const = True
                    k = rng.randint(0, 10)
                    rel.extra_expr = '%d' % k
                    rel.extra = Column('v', 'const', k, k, False)
                else:
                    rel.extra_expr = '%s.%s' % (rel.alias, c.name)
                    rel.extra = Column('v', 'extra', c.lo, c.hi, c.nullable)
            if self.p['source'] and \
                    rel.kind in ('plain', 'semi', 'function'):
                with self.side_rng('source/%d' % rel.pos):
                    self.choose_source(rel, outer)

    def make_function(self, rel, outer):
        """
        Replace the table by generate_series() with a column v: a LATERAL one
        with an argument referencing a visible relation (estimated at 1000
        rows), or one with constant arguments (estimated exactly).  Within a
        LATERAL derived table, the visible relations include the relations
        visible to the derived table.
        """
        rng = self.rng
        rel.kind = 'function'
        if (rel.visible or outer) and rng.random() < 0.7:
            rel.flavor = 'lateral'
            rel.visible = rel.visible + outer
            rel.anchor = self.correlated(rel.leaf, rel.visible)
            other = rng.choice(rel.anchor)
            rel.lateral_rels.add(other)
            c = rng.choice(other.cols())
            x = self.outer_ref(other, c.name, self.chain(rel.leaf))
            if rng.random() < 0.5:
                rel.func = 'LATERAL generate_series(1, %s)' % x
                lo, hi = 1, max(c.hi, 1)
            else:
                k = rng.randint(0, 10)
                rel.func = 'LATERAL generate_series(%s, %s + %d)' % (x, x, k)
                lo, hi = c.lo, c.hi + k
        else:
            rel.flavor = 'constant'
            lo = 1
            hi = int(round(math.exp(rng.uniform(0, math.log(10000)))))
            rel.func = 'generate_series(1, %d)' % hi
        rel.table = SetFunction(Column('v', 'attr', lo, hi, False))

    def choose_source(self, rel, outer):
        """
        Replace the table of the relation (in FROM, or in a sublink) by a
        VALUES list (see make_values), a LATERAL VALUES list (see
        make_lateral_values), another set-returning function (see make_srf)
        or a reference to a recursive CTE (see make_cte), with probability
        p['source'], or add WITH ORDINALITY to its generate_series() (see
        make_function).  The LATERAL ones (when there are relations visible
        to the relation, see make_function) reference the visible relations.
        The choices are made using a separate random number generator (see
        choose_leaf_kinds), so that the queries are the same otherwise.
        """
        rng = self.rng
        if rel.kind == 'function':
            if rng.random() < 0.3:
                v = rel.table.columns[0]
                rows = max(1, v.hi - v.lo + 1)
                rel.func += ' WITH ORDINALITY'
                rel.table = Source([v, Column('n', 'attr', 1, rows, False)],
                                   rows, ordinality=True)
            return
        if rng.random() >= self.p['source']:
            return
        lateral = bool(rel.visible or outer) and rng.random() < 0.5
        t = rng.random()
        if t < 0.35 and lateral:
            self.make_lateral_values(rel, outer)
        elif t < 0.35:
            self.make_values(rel)
        elif t < 0.75:
            self.make_srf(rel, outer, lateral)
        else:
            self.make_cte(rel)

    @staticmethod
    def column_name(domain, names):
        """
        A name for a column of a VALUES list or a function, not in names
        (added to them): t<K>_id for the ids of a table (see domain_of), or
        v<N> (the position of the column).
        """
        name = 't%d_id' % domain.num if domain is not None else None
        if name is None or name in names:
            name = 'v%d' % (len(names) + 1)
        names.append(name)
        return name

    def domain_column(self, domain, col, names):
        """
        A column of a VALUES list or a function with the values of the column
        col: a foreign key referencing the table of the ids (domain, see
        domain_of), or another column with the range of col.
        """
        name = self.column_name(domain, names)
        if domain is not None:
            return Column(name, 'fk', 1, domain.rows, False, ref=domain)
        return Column(name, 'attr', col.lo, col.hi, False)

    def constant_column(self, names):
        """
        A column of a VALUES list or a function with constants in the domain
        of a random column of a random table (see domain_column).
        """
        t = self.rng.choice(self.schema.tables)
        c = self.rng.choice(t.columns)
        domain = c.ref if c.kind == 'fk' else t if c.kind == 'id' else None
        return self.domain_column(domain, c, names)

    def lateral_column(self, rel, other, names):
        """
        A column of a LATERAL VALUES list or function with the values of a
        random column of the relation other (visible to rel), and the
        candidates for its other values (see column_values): the columns of
        the relations visible to rel in the same domain (see domain_of).
        Returns the column, the candidates, and the first value (the column
        of other).
        """
        c = self.rng.choice(other.cols())
        domain = self.domain_of(other, c)
        cands = [(r, x) for r in rel.visible for x in r.cols()
                 if self.domain_of(r, x) is domain]
        return self.domain_column(domain, c, names), cands, (other, c)

    def column_values(self, rel, n, col, cands=(), first=None):
        """
        n values (SQL) of a column of a VALUES list, or the elements of an
        array: constants in the range of the column col (sometimes from a
        small pool, so that there are duplicates), NULLs, and with candidates
        (a LATERAL VALUES list or function) references to their columns, as
        (relation, column) pairs, the first value referencing first (if not
        None).  A reference to a column not in the domain of a table (see
        domain_of) is sometimes plus a constant.  At least one value is not
        NULL (the type of a column of NULLs would be text).  The referenced
        relations are referenced by rel (see lateral_rels).  Returns the
        values, and the column (col with the range of the values, nullable
        if some of them may be NULL).
        """
        rng = self.rng
        scope = self.chain(rel.leaf) if cands or first else None
        pool = None
        if rng.random() < 0.3:
            pool = [rng.randint(col.lo, col.hi)
                    for _ in range(rng.randint(1, 3))]
        nulls = rng.choice([0.0, 0.0, 0.15, 0.3])
        values, lo, hi, nullable = [], [], [], False
        for i in range(n):
            pick = None
            if i == 0 and first is not None:
                pick = first
            elif cands and rng.random() < 0.5:
                pick = rng.choice(cands)
            if pick is not None:
                r, c = pick
                rel.lateral_rels.add(r)
                if c.name == 'v':
                    rel.lateral_rels.update(r.extra_rels)
                x = self.outer_ref(r, c.name, scope)
                k = 0
                if col.kind != 'fk' and rng.random() < 0.3:
                    k = rng.randint(1, 10)
                    x = '%s + %d' % (x, k)
                values.append(x)
                lo.append(c.lo + k)
                hi.append(c.hi + k)
                nullable = nullable or c.nullable or \
                    self.nullable_within(r, None)
            elif rng.random() < nulls:
                values.append('NULL')
                nullable = True
            else:
                v = rng.choice(pool) if pool else rng.randint(col.lo, col.hi)
                values.append(str(v))
                lo.append(v)
                hi.append(v)
        if not lo:
            v = rng.randint(col.lo, col.hi)
            values[rng.below(n)] = str(v)
            lo, hi = [v], [v]
            nullable = 'NULL' in values
        return values, Column(col.name, col.kind, min(lo), max(hi),
                              nullable, ref=col.ref)

    def values_list(self, rel, n, specs):
        """
        The rows of a VALUES list (SQL) of n rows, and its columns, given as
        (column, candidates, first value) triples (see column_values),
        sometimes with some of the rows duplicated.
        """
        rng = self.rng
        dups = 0
        if rng.random() < 0.4:
            dups = rng.randint(1, max(1, n // 3))
        data, columns = [], []
        for col, cands, first in specs:
            values, col = self.column_values(rel, n - dups, col, cands, first)
            data.append(values)
            columns.append(col)
        rows = [list(r) for r in zip(*data)]
        if dups:
            rows += [rng.choice(rows) for _ in range(dups)]
            rng.shuffle(rows)
        return ', '.join('(%s)' % ', '.join(r) for r in rows), columns

    def make_values(self, rel):
        """
        Replace the table by a VALUES list of two to twenty rows, with the id
        and some of the other columns of the table (with the same names and
        foreign keys, see fk_target), constants in their ranges and NULLs
        (see column_values), and sometimes duplicate rows.  The planner pulls
        up the subquery, and plans a Values Scan (with the exact number of
        rows).
        """
        rng = self.rng
        t = rel.table
        cols = [t.columns[0]] + [c for c in t.columns[1:]
                                 if rng.random() < 0.6]
        n = rng.randint(2, 6) if rng.random() < 0.6 else rng.randint(7, 20)
        rows, columns = self.values_list(rel, n,
                                         [(c, (), None) for c in cols])
        rel.kind = 'values'
        rel.flavor = 'constant'
        rel.func = '(VALUES %s)' % rows
        rel.table = Source(columns, n, like=t)

    def make_lateral_values(self, rel, outer):
        """
        Replace the table by a LATERAL VALUES list of one to three columns
        and two to six rows, referencing the relations visible to it (see
        make_function): the first value of each column references a random
        column of a visible relation (an anchor relation, see correlated,
        for the first column), and the other values columns in the same
        domain (see lateral_column), constants and NULLs.  The planner pulls
        up the subquery, and plans a Values Scan parameterized by the
        referenced relations.
        """
        rng = self.rng
        rel.kind = 'values'
        rel.flavor = 'lateral'
        rel.visible = rel.visible + outer
        rel.anchor = self.correlated(rel.leaf, rel.visible)
        t = rng.random()
        ncols = 1 if t < 0.5 else 2 if t < 0.85 else 3
        names = []
        specs = [self.lateral_column(rel, rng.choice(rel.anchor if i == 0
                                                     else rel.visible),
                                     names)
                 for i in range(ncols)]
        n = rng.randint(2, 6)
        rows, columns = self.values_list(rel, n, specs)
        rel.func = 'LATERAL (VALUES %s)' % rows
        rel.table = Source(columns, n)

    def srf_array(self, rel, anchored, names):
        """
        An array (SQL) of one to twenty elements (see column_values) for
        unnest(): constants in the domain of a random column (see
        constant_column), or for a LATERAL function (sometimes, always if
        anchored) elements referencing the relations visible to rel (the
        first one an anchor relation, if anchored, see lateral_column).
        Returns the array, the column of unnest(), and the number of
        elements.
        """
        rng = self.rng
        n = rng.randint(1, 6) if rng.random() < 0.7 else rng.randint(7, 20)
        cands, first = (), None
        if rel.flavor == 'lateral' and (anchored or rng.random() < 0.5):
            other = rng.choice(rel.anchor if anchored else rel.visible)
            col, cands, first = self.lateral_column(rel, other, names)
        else:
            col = self.constant_column(names)
        values, col = self.column_values(rel, n, col, cands, first)
        return 'ARRAY[%s]' % ', '.join(values), col, n

    def srf_series(self, rel, anchored, names):
        """
        generate_series() (SQL) for ROWS FROM (), with constant arguments, or
        for a LATERAL function (sometimes, always if anchored) with an
        argument referencing a visible relation (an anchor relation, if
        anchored), as in make_function.  Returns the call, its column, and
        the (estimated) number of rows.
        """
        rng = self.rng
        name = self.column_name(None, names)
        if rel.flavor == 'lateral' and (anchored or rng.random() < 0.5):
            other = rng.choice(rel.anchor if anchored else rel.visible)
            rel.lateral_rels.add(other)
            c = rng.choice(other.cols())
            if c.name == 'v':
                rel.lateral_rels.update(other.extra_rels)
            x = self.outer_ref(other, c.name, self.chain(rel.leaf))
            if rng.random() < 0.5:
                call = 'generate_series(1, %s)' % x
                lo, hi = 1, max(c.hi, 1)
            else:
                k = rng.randint(0, 10)
                call = 'generate_series(%s, %s + %d)' % (x, x, k)
                lo, hi = c.lo, c.hi + k
            rows = 1000
        else:
            lo = 1
            hi = int(round(math.exp(rng.uniform(0, math.log(1000)))))
            call = 'generate_series(1, %d)' % hi
            rows = hi
        return call, Column(name, 'attr', lo, hi, False), rows

    def srf_recordset(self, names):
        """
        jsonb_to_recordset() (SQL) of one to six records of one to three
        columns (constants and NULLs, see constant_column, and the nulls of
        the keys missing in some records), without the column definition
        list.  Returns the call, the columns, and the number of records.
        """
        rng = self.rng
        n = rng.randint(1, 6)
        t = rng.random()
        ncols = 1 if t < 0.4 else 2 if t < 0.8 else 3
        cols, data = [], []
        for _ in range(ncols):
            values, col = self.column_values(None, n,
                                             self.constant_column(names))
            cols.append(col)
            data.append(values)
        records = []
        for i in range(n):
            pairs = []
            for col, values in zip(cols, data):
                if values[i] == 'NULL' and rng.random() < 0.5:
                    continue        # a missing key is null too
                pairs.append('"%s": %s' % (
                    col.name, 'null' if values[i] == 'NULL' else values[i]))
            records.append('{%s}' % ', '.join(pairs))
        return ("jsonb_to_recordset('[%s]')" % ', '.join(records), cols, n)

    @staticmethod
    def coldef(cols):
        """A column definition list of the (integer) columns."""
        return ', '.join('%s int' % c.name for c in cols)

    def make_srf(self, rel, outer, lateral):
        """
        Replace the table by a set-returning function other than
        generate_series() (see make_function), LATERAL or not: unnest() of an
        array (see srf_array), unnest() of two or three arrays (padded with
        NULLs to the longest one), ROWS FROM () of two or three functions
        (generate_series(), unnest() and jsonb_to_recordset() with a column
        definition list), or jsonb_to_recordset() alone (not LATERAL), its
        column definition list in the alias (see Source), and some of them
        WITH ORDINALITY (a column n, not allowed with jsonb_to_recordset()
        alone).  The first argument of a LATERAL function references an
        anchor relation (see correlated), the other arguments reference the
        relations visible to it (see make_function) or are constants.  The
        columns of the arrays with the ids of a table (see domain_of) are
        foreign keys referencing it.  The planner estimates the number of
        rows of unnest() of an array (constant or not) exactly, and of
        jsonb_to_recordset() as 100.
        """
        rng = self.rng
        rel.kind = 'function'
        rel.flavor = 'lateral' if lateral else 'constant'
        if lateral:
            rel.visible = rel.visible + outer
            rel.anchor = self.correlated(rel.leaf, rel.visible)
        names = []
        t = rng.random()
        nfuncs, coldef = 1, False
        if t < 0.4:
            arr, col, rows = self.srf_array(rel, True, names)
            func = 'unnest(%s)' % arr
            cols = [col]
        elif t < 0.65:
            nfuncs = rng.randint(2, 3)
            arrays = [self.srf_array(rel, i == 0, names)
                      for i in range(nfuncs)]
            rows = max(n for _, _, n in arrays)
            func = 'unnest(%s)' % ', '.join(a for a, _, _ in arrays)
            cols = [c for _, c, _ in arrays]
            for _, c, n in arrays:
                c.nullable = c.nullable or n < rows
        elif t < 0.9 or lateral:
            nfuncs = rng.randint(2, 3)
            calls, cols, counts = [], [], []
            for i in range(nfuncs):
                x = rng.random()
                if x < 0.4:
                    call, col, n = self.srf_series(rel, i == 0, names)
                    fcols = [col]
                elif x < 0.8 or (lateral and i == 0):
                    arr, col, n = self.srf_array(rel, i == 0, names)
                    call, fcols = 'unnest(%s)' % arr, [col]
                else:
                    call, fcols, n = self.srf_recordset(names)
                    call += ' AS (%s)' % self.coldef(fcols)
                calls.append(call)
                cols += fcols
                counts.append((fcols, n))
            rows = max(n for _, n in counts)
            for fcols, n in counts:
                for c in fcols:
                    c.nullable = c.nullable or n != rows or rows == 1000
            func = 'ROWS FROM (%s)' % ', '.join(calls)
        else:
            func, cols, rows = self.srf_recordset(names)
            coldef = True
        ordinality = not coldef and rng.random() < 0.3
        if ordinality:
            func += ' WITH ORDINALITY'
            cols.append(Column('n', 'attr', 1, max(rows, 1), False))
        rel.func = ('LATERAL ' if lateral else '') + func
        rel.table = Source(cols, rows, nfuncs=nfuncs, ordinality=ordinality,
                           coldef=coldef)

    def cte_link(self, x, xa, y, ya):
        """
        A join clause linking the rows of tables x and y (aliases xa and ya)
        in a recursive CTE: a foreign key of one referencing the other, or
        (sometimes, or if there's no such) foreign keys of both referencing
        the same table, otherwise an equality of other columns (with
        overlapping ranges, if possible).
        """
        rng = self.rng
        links = ['%s.%s = %s.id' % (xa, c.name, ya)
                 for c in x.fks() if c.ref is y] + \
            ['%s.id = %s.%s' % (xa, ya, c.name)
             for c in y.fks() if c.ref is x]
        if not links or rng.random() < 0.3:
            links += ['%s.%s = %s.%s' % (xa, c.name, ya, d.name)
                      for c in x.fks() for d in y.fks() if c.ref is d.ref]
        if links:
            return rng.choice(links)
        a = rng.choice(x.columns)
        cols = [c for c in y.columns if c.lo <= a.hi and a.lo <= c.hi]
        b = rng.choice(cols or y.columns)
        return '%s.%s = %s.%s' % (xa, a.name, ya, b.name)

    def make_cte(self, rel):
        """
        Replace the table by a reference to a recursive CTE (WITH RECURSIVE)
        with the columns of the table (see fk_target) and the depth of the
        recursion: the rows of the table (sometimes joined to another table,
        usually restricted, see filter_clause), and recursively the rows of
        the table linked to the rows found so far, directly or through
        another table (preferably one linked by a foreign key, see
        cte_link), by UNION ALL or UNION, up to a depth of two to five.  The
        same CTE is sometimes referenced again for another copy of the
        table.  The planner plans each term of the CTE as a separate join
        problem (with a WorkTable Scan in the recursive one), and the CTE
        once (a CTE Scan for each reference).  The restrictions of the CTE do
        not count as restrictions of the query (nor as the equality with a
        constant, see filter_clause).
        """
        rng = self.rng
        t = rel.table
        rel.kind = 'cte'
        same = [c for c in self.ctes if c.like is t]
        if same and rng.random() < 0.5:
            rel.table = rng.choice(same)
            return
        depth = rng.randint(2, 5)
        cte = Cte('c%d' % (len(self.ctes) + 1),
                  t.columns + [Column('depth', 'attr', 1, depth, False)],
                  t.rows, t)
        linked = [u for u in self.schema.tables
                  if any(c.ref is u for c in t.fks()) or
                  any(c.ref is t for c in u.fks())]

        def other():
            if linked and rng.random() < 0.8:
                return rng.choice(linked)
            return rng.choice(self.schema.tables)

        def restriction(alias, table):
            c = rng.choice(table.columns)
            return self.filter_clause(c, '%s.%s' % (alias, c.name))

        saved = self.eq_const, self.nfilters
        cols = ', '.join('s.%s' % c.name for c in t.columns)
        init = ['SELECT %s, 1 AS depth' % cols, 'FROM %s AS s' % t.name]
        if rng.random() < 0.3:
            u = other()
            init.append('  JOIN %s AS u ON (%s)'
                        % (u.name, self.cte_link(t, 's', u, 'u')))
        if rng.random() < 0.8:
            init.append('WHERE %s' % restriction('s', t))
        rec = ['SELECT %s, w.depth + 1' % cols, 'FROM %s AS w' % cte.name]
        if rng.random() < 0.6:
            rec.append('  JOIN %s AS s ON (%s)'
                       % (t.name, self.cte_link(t, 'w', t, 's')))
        else:
            u = other()
            rec.append('  JOIN %s AS u ON (%s)'
                       % (u.name, self.cte_link(t, 'w', u, 'u')))
            rec.append('  JOIN %s AS s ON (%s)'
                       % (t.name, self.cte_link(u, 'u', t, 's')))
        quals = ['w.depth < %d' % depth]
        if rng.random() < 0.3:
            quals.append(restriction('s', t))
        rec.append('WHERE %s' % ' AND '.join(quals))
        self.eq_const, self.nfilters = saved
        cte.sql = '%s AS (\n%s\n  %s\n%s)' % (
            cte.name, '\n'.join('    ' + x for x in init),
            'UNION ALL' if rng.random() < 0.7 else 'UNION',
            '\n'.join('    ' + x for x in rec))
        self.ctes.append(cte)
        rel.table = cte

    def lateral_extra(self, rel):
        """
        An extra column v of a LATERAL subquery, referencing a visible
        relation (a PlaceHolderVar, when pulled up to the nullable side of an
        outer join).
        """
        rng = self.rng
        other = rng.choice(rel.visible)
        rel.lateral_rels.add(other)
        c = rng.choice(rel.table.columns)
        oc = rng.choice(other.cols())
        x = '%s.%s' % (rel.alias, c.name)
        y = self.outer_ref(other, oc.name, self.chain(rel.leaf))
        if rel.flavor == 'plain':
            # pulled up, so the clauses referencing v reference other too
            rel.extra_rels = {other}
            if oc.name == 'v':
                rel.extra_rels.update(other.extra_rels)
        if rng.random() < 0.5:
            rel.extra_expr = 'coalesce(%s, %s)' % (x, y)
            rel.extra = Column('v', 'extra', min(c.lo, oc.lo),
                               max(c.hi, oc.hi), c.nullable and oc.nullable)
        else:
            rel.extra_expr = '%s + %s' % (x, y)
            rel.extra = Column('v', 'extra', c.lo + oc.lo, c.hi + oc.hi,
                               c.nullable or oc.nullable)

    def choose_distinct(self, block):
        """
        Replace some tables (of the query block) by subqueries the planner
        does not pull up, unique for some of their columns: SELECT DISTINCT
        of one to three columns, the first one an id, a foreign key or a key
        column (see generate_keys), or SELECT DISTINCT ON (one or two
        columns, the first one such a column) of all columns, ORDER BY the
        ON columns (and sometimes a tie-breaker).  The planner proves a join
        to the subquery unique, if the join clauses match all the DISTINCT
        (or ON) columns (see unique_keys).  The tables referenced by LATERAL
        functions and subqueries (see lateral_extra) get DISTINCT ON, which
        keeps the columns referenced.  The choices are made using separate
        random number generators, so that the queries are the same
        otherwise.
        """
        if not self.p['distinct']:
            return
        lateral = set()
        for r in self.from_rels + self.semi_rels:
            lateral |= r.lateral_rels
        for rel in block.rels:
            if rel.kind not in ('plain', 'semi'):
                continue
            with self.side_rng('distinct/%d' % rel.pos):
                rng = self.rng
                if rng.random() >= self.p['distinct']:
                    continue
                t = rel.table
                cols = t.columns + t.keys
                first = rng.choice([c for c in cols
                                    if c.kind in ('id', 'fk', 'key')])
                rest = [c for c in cols if c is not first]
                if rel in lateral or rng.random() < 0.4:
                    rel.distinct = 'on'
                    rel.distinct_on = [first]
                    if rest and rng.random() < 0.3:
                        rel.distinct_on.append(rng.choice(rest))
                    order = ['%s.%s' % (rel.alias, c.name)
                             for c in rel.distinct_on]
                    ties = [c for c in t.columns if c not in rel.distinct_on]
                    if ties and rng.random() < 0.7:
                        order.append('%s.%s%s' % (rel.alias,
                                                  rng.choice(ties).name,
                                                  rng.choice(['', ' DESC'])))
                    rel.order_by = ', '.join(order)
                else:
                    rel.distinct = 'distinct'
                    x = rng.random()
                    n = 0 if x < 0.25 else 1 if x < 0.8 else 2
                    rel.table = DistinctTable(
                        t, [first] + rng.sample(rest, min(n, len(rest))))

    def choose_lateral_derived(self, block):
        """
        Make some derived tables (of the query block) LATERAL.  They reference
        only relations within the lowest outer join containing them, so that
        the planner pulls them up (instead of planning them as separate join
        problems).  The ones on the nullable side of an outer join are made
        LATERAL more often, as their extra columns (see choose_derived_extra)
        referencing the relations they are LATERAL to make PlaceHolderVars
        with lateral references.  The derived tables with a fence (see
        choose_fence) are all LATERAL, and they may reference any relation
        visible to them, and to the LATERAL derived tables containing them
        (see outer_visible), as the planner does not pull them up anyway.
        """
        for d in block.derived:
            if d.fence:
                d.visible = self.visible_rels(d)
                for r in self.outer_visible(d):
                    if r not in d.visible:
                        d.visible.append(r)
                d.lateral = bool(d.visible)
                if d.lateral:
                    d.anchor = self.correlated(d, d.visible)
                continue
            visible = self.visible_rels(d)
            oj = self.lowest_outer_join(d)
            if oj is not None:
                within = self.rels_of(oj)
                visible = [r for r in visible if r in within]
            prob = self.p['lateral']
            if prob and self.nulled(d, None):
                prob = max(prob, self.p['phv'])
            if visible and self.rng.random() < prob:
                d.lateral = True
                d.visible = visible
                d.anchor = self.correlated(d, visible)

    def phv_expr(self, inner, outer, iref, oref, node):
        """
        The extra column v of a subquery on the nullable side of an outer
        join (a PlaceHolderVar, when referenced above the outer join): a
        constant, or coalesce() of columns of relations within the subquery
        (inner, referenced by iref) and of a relation outside it (outer,
        referenced by oref, for a LATERAL subquery).  Returns the expression,
        the relations a reference to the column depends on (the relations the
        PlaceHolderVar is evaluated at and references), and the kind of the
        expression.  Without complex clauses, it references at most one
        relation, within the subquery.  It never references the relations
        null in all rows in the node (the subquery, see unhidden), so that
        it's not null in all of them.
        """
        rng = self.rng
        irefs = self.unhidden(inner, node)
        orefs = self.unhidden(outer, node)
        kinds = ['const', 'inner', 'inner']
        if self.complex_clauses and orefs:
            kinds = ['const', 'inner', 'mixed', 'mixed', 'outer', 'outer']
        kind = rng.choice(kinds)
        k = rng.randint(0, 10)

        def col(rel):
            return rng.choice(rel.table.columns).name

        if kind == 'const':
            # evaluated at all relations of the subquery
            return str(k), set(inner), kind
        if kind == 'outer':
            o = rng.choice(orefs)
            return ('coalesce(%s, %d)' % (oref(o, col(o)), k),
                    set(inner) | {o}, kind)
        n = 1
        if self.complex_clauses and len(irefs) >= 2 and rng.random() < 0.4:
            n = 2
        rels = rng.sample(irefs, n)
        args = [iref(r, col(r)) for r in rels]
        if kind == 'mixed':
            o = rng.choice(orefs)
            args.append(oref(o, col(o)))
            rels.append(o)
        elif n == 1:
            args.append(str(k))
        return 'coalesce(%s)' % ', '.join(args), set(rels), kind

    def choose_anti_targets(self, block):
        """
        Outer joins (of the query block) reduced to anti joins by the planner,
        by an IS NULL qual above the join, testing a NOT NULL column (or the
        whole row) of a relation on its nullable side (a random side of a
        FULL join), e.g. LEFT JOIN b ... WHERE b.id IS NULL, in a random
        place the planner passes the qual down to the join from (see
        anti_hosts), up to the WHERE clause of the query block (of the query,
        or of the subquery of the sublink).
        The relation is a table (referenced directly, or through derived
        tables), or a subquery wrapping one (but not a DISTINCT one, see
        choose_distinct, the planner proves only columns of tables not
        null), not on the nullable side of another outer join within that
        side.  Strict clauses referencing that side from above the join
        would reduce it to an inner join instead (see hidden), and so would
        those referencing the extra columns of LATERAL subqueries
        referencing it.  Other references to it from outside, e.g. in
        LATERAL functions, would be null in all rows, making the query
        return no rows, so the joins with such subqueries and functions
        outside are skipped (and the join clauses above the join and the
        correlations of LATERAL subqueries avoid that side, see unhidden).
        The quals are added at the end (see add_anti_quals).
        """
        rng = self.rng
        for join in block.joins:
            if join.kind not in ('left', 'right', 'full') or \
                    rng.random() >= self.p['anti']:
                continue
            if join.kind == 'full':
                side = rng.choice(['left', 'right'])
            else:
                side = 'right' if join.kind == 'left' else 'left'
            node = getattr(join, side)
            inside = self.rels_of(node)
            cands = [r for r in inside
                     if r.kind in ('plain', 'wrapper', 'semi') and
                     not r.distinct and
                     not self.nulled(r.leaf, node) and
                     not self.fenced(r.leaf, node)]
            hosts = self.anti_hosts(join, block.quals)
            if not cands or not hosts or \
                    any((r.extra_rels | r.lateral_rels) & set(inside)
                        for r in block.rels if r not in inside):
                continue
            rel = rng.choice(cands)
            quals, scope = rng.choice(hosts)
            t = rng.random()
            col = 'id'
            if t < 0.15 and rel.kind in ('plain', 'semi') and \
                    len(self.chain(rel.leaf)) == len(scope):
                col = None
            elif t < 0.35:
                col = rng.choice([c.name for c in rel.table.columns
                                  if not c.nullable])
            join.anti = side
            join.anti_null = (rel, col, quals, scope)

    def anti_hosts(self, join, top):
        """
        Places for the IS NULL qual reducing the outer join to an anti join,
        as (quals, derived tables containing them): the WHERE clauses of
        derived tables and the ON clauses of inner joins above the join, up
        to the ON clause of the lowest outer join with the join on its
        nullable side (the planner does not pass the quals above it down to
        that side), or to the WHERE clause of the lowest derived table with a
        fence (planned separately), or else top.  None above a FULL join (the
        planner passes no quals through it).
        """
        hosts = []
        node = join
        while node.parent is not None:
            parent = node.parent
            if isinstance(parent, Derived):
                hosts.append((parent.quals, self.chain(parent) + [parent]))
                if parent.fence:
                    return hosts
            elif parent.kind == 'full':
                return hosts
            elif parent.kind == 'inner':
                hosts.append((parent.quals, self.chain(parent)))
            elif (parent.kind == 'left' and node is parent.right) or \
                    (parent.kind == 'right' and node is parent.left):
                hosts.append((parent.quals, self.chain(parent)))
                return hosts
            node = parent
        hosts.append((top, []))
        return hosts

    def add_anti_quals(self):
        """The IS NULL quals of the outer joins reduced to anti joins."""
        for join in self.joins + self.block_joins:
            if join.anti_null is None:
                continue
            rel, col, quals, scope = join.anti_null
            if col is None:
                quals.append('%s IS NULL' % rel.alias)
            else:
                quals.append('%s IS NULL' % self.ref(rel, col, scope))

    def add_values(self, block):
        """
        FROM-less LATERAL subqueries, LATERAL (SELECT expr AS v), joined to
        subtrees (of the query block) on the nullable side of outer joins (by
        CROSS JOIN, or by JOIN with a clause referencing v).  The planner
        pulls them up and removes them, so that v is a PlaceHolderVar
        evaluated at the subtree (and possibly referencing relations outside
        of it, but within the lowest outer join, so that the subquery is
        pulled up).
        """
        rng = self.rng
        cands = [n for item in block.items for n in self.nodes(item)
                 if self.nulled(n, None)]
        while cands and len(block.values) < 2 and \
                rng.random() < self.p['phv']:
            x = rng.choice(cands)
            cands.remove(x)
            self.nvalues += 1
            v = Values('s%d' % self.nvalues)
            parent = x.parent
            join = Join('cross', x, v)
            self.replace(x, parent, join, block)
            block.values.append(v)

            visible = self.visible_rels(v)
            oj = self.lowest_outer_join(v)
            if oj is not None:
                within = self.rels_of(oj)
                visible = [r for r in visible if r in within]
            inner = self.rels_of(x)
            outer = [r for r in visible if r not in inner]
            scope = self.chain(v)

            def vref(r, col, v=v, scope=scope):
                if r not in v.refs:
                    v.refs.append(r)
                return self.ref(r, col, scope)

            v.extra_expr, v.extra_rels, kind = self.phv_expr(inner, outer,
                                                             vref, vref, v)
            if kind in ('inner', 'mixed') and rng.random() < 0.5:
                # not the nullable side of an outer join reduced to an anti
                # join (there's always a relation that's not)
                a = rng.choice([r for r in inner if not self.hidden(r, x)])
                join.kind = 'inner'
                self.nclauses += 1
                self.begin_clause(a, a)
                join.quals.append('%s = %s' % (
                    self.ref(a, rng.choice(a.table.columns).name, scope),
                    self.ref(v, 'v', scope)))
                self.end_clause()

    def choose_derived_extra(self, block):
        """
        Extra columns v of derived tables (of the query block) on the nullable
        side of outer joins (see phv_expr), more often for LATERAL ones.  The
        column of a LATERAL derived table may reference its anchor relations,
        and the derived table is then sometimes correlated only through the
        column (no WHERE clause).  The derived tables with a fence (see
        choose_fence) get the column often, even when not on the nullable
        side of an outer join (a plain column of the subquery, but an output
        of a LATERAL item, see lateral_columns), and are always correlated in
        WHERE.
        """
        rng = self.rng
        for d in block.derived:
            prob = self.p['phv']
            if d.lateral:
                prob = min(1.0, 2 * prob)
            if d.fence:
                prob = max(prob, 0.5)
            elif not self.nulled(d, None):
                continue
            if rng.random() >= prob:
                continue
            scope = self.chain(d)

            def iref(r, col, scope=scope + [d]):
                return self.ref(r, col, scope)

            def oref(r, col, d=d, scope=scope):
                if r not in d.refs:
                    d.refs.append(r)
                return self.outer_ref(r, col, scope)

            d.extra_expr, d.extra_rels, kind = self.phv_expr(
                self.rels_of(d.child), d.anchor if d.lateral else [], iref,
                oref, d)
            if kind in ('mixed', 'outer') and not d.fence and \
                    rng.random() < 0.5:
                d.uncorrelated = True

    def add_phv_clauses(self):
        """
        Join clauses (in WHERE, of the query or of a rich subquery of a
        sublink) referencing the extra columns of subqueries on the nullable
        side of outer joins, i.e. PlaceHolderVars.  A strict reference to the
        column of a FROM-less subquery reduces the outer join (the
        PlaceHolderVar is evaluated at a single relation, as far as the outer
        join reduction is concerned), and so does one to the column of a
        derived table with a fence (a plain column of the subquery, not
        pulled up), so it's wrapped in coalesce() except occasionally.  The
        column of any subquery on the nullable side of an outer join reduced
        to an anti join is null in all rows (see hidden), so it's always
        wrapped then.
        """
        rng = self.rng
        for block in [self.top] + [b for b in self.blocks if b.rich]:
            for node in block.derived + block.values:
                if node.extra_expr is None or rng.random() >= 0.3:
                    continue
                if not self.complex_clauses and len(node.extra_rels) > 1:
                    continue
                cands = [r for r in block.rels if r not in node.extra_rels]
                if not cands:
                    continue
                cands = self.prefer_nonnullable(cands, None)
                if not cands:
                    continue
                a = rng.choice(cands)
                ref = self.merged_refs(self.refs([]), [(a, None)])
                self.nclauses += 1
                self.begin_clause(a, a)
                x = ref(a, rng.choice(a.cols()).name)
                y = self.ref(node, 'v', [])
                single = isinstance(node, Values) or \
                    (node.fence is not None and self.nulled(node, None))
                if (single and rng.random() >= self.p['nullable_ok']) or \
                        self.hidden(node, None):
                    y = 'coalesce(%s, %d)' % (y, rng.randint(0, 10))
                block.quals.append('%s = %s' % (x, y))
                self.end_clause()

    def connect_joins(self, joins, key):
        """
        Clauses connecting the two sides of each (non-cross) join, merge- and
        hash-joinable equalities for FULL joins.  Joins of LATERAL items with
        on_true get none (they're joined by the lateral references).  Some
        joins get clauses matching a unique key instead (see key_join),
        chosen using separate random number generators (named by key), so
        that the other joins are the same.
        """
        rng = self.rng
        for i, join in enumerate(joins):
            if join.kind == 'cross' or join.on_true:
                continue
            nclauses = 1
            while rng.random() < self.p['multi'] and nclauses < 4:
                nclauses += 1
            with self.side_rng('%s/%d' % (key, i)):
                strict_left = join.kind in ('inner', 'right')
                strict_right = join.kind in ('inner', 'left')
                clauses = self.key_join(
                    [(self.unhidden(self.rels_of(join.left), join.left),
                      join.left, strict_left),
                     (self.unhidden(self.rels_of(join.right), join.right),
                      join.right, strict_right)],
                    self.refs(self.chain(join)), join.kind == 'full')
            if clauses:
                join.quals.extend(clauses)
                continue
            for _ in range(nclauses):
                clause = self.connecting_clause(join,
                                                equi=(join.kind == 'full'))
                if clause not in join.quals:
                    join.quals.append(clause)

    def connecting_clause(self, join, equi=False):
        rng = self.rng
        left = self.unhidden(self.rels_of(join.left), join.left)
        right = self.unhidden(self.rels_of(join.right), join.right)

        # Strict references to the nullable side of a lower outer join reduce
        # it, except for references to the non-nullable side of an outer join
        # (e.g. the clause of a left join may reference the nullable side of
        # a lower left join on its left side, unless it's reduced to an anti
        # join, see unhidden).
        strict_left = join.kind in ('inner', 'right')
        strict_right = join.kind in ('inner', 'left')
        lc = self.prefer_nonnullable(left, join.left) if strict_left else left
        rc = (self.prefer_nonnullable(right, join.right) if strict_right
              else right)

        pairing = self.p['pairing']
        if pairing == 'star':
            lc = [min(lc, key=lambda r: r.pos)]
        elif pairing == 'chain':
            lc = [max(lc, key=lambda r: r.pos)]
            rc = [min(rc, key=lambda r: r.pos)]

        pairs = [(a, b) for a in lc for b in rc if self.fk_linked(a, b)]
        if pairs and rng.random() < self.p['fk']:
            a, b = rng.choice(pairs)
        else:
            a, b = rng.choice(lc), rng.choice(rc)
        third = self.third_rel(left, (a,), strict_left, join.left)
        fourth = self.third_rel(right, (b,), strict_right, join.right)

        # strict references to the nullable side of the join (to both sides
        # of an inner join) would reduce the FULL joins within it
        places = []
        if strict_left:
            places += [(a, join.left), (third, join.left)]
        if strict_right:
            places += [(b, join.right), (fourth, join.right)]
        ref = self.merged_refs(self.refs(self.chain(join)), places)
        return self.join_clause(a, b, ref, third, fourth, equi)

    def connect_items(self):
        """
        Join clauses (in WHERE) connecting the FROM items, sometimes matching
        a unique key (see key_join, as in connect_joins).
        """
        rng = self.rng
        for i in range(1, len(self.items)):
            if rng.random() < self.p['cross']:
                continue
            left = []
            for item in self.items[:i]:
                left.extend(self.rels_of(item))
            right = self.rels_of(self.items[i])
            with self.side_rng('unique/items/%d' % i):
                clauses = self.key_join([(left, None, True),
                                         (right, None, True)], self.refs([]))
            if clauses:
                self.where.extend(clauses)
                continue
            a = rng.choice(self.prefer_nonnullable(left, None))
            b = rng.choice(self.prefer_nonnullable(right, None))
            third = self.third_rel(left, (a,), True)
            fourth = self.third_rel(right, (b,), True)
            ref = self.merged_refs(self.refs([]),
                                   [(a, None), (b, None), (third, None),
                                    (fourth, None)])
            self.where.append(self.join_clause(a, b, ref, third, fourth))

    def extra_pairs(self, rels):
        """
        Pairs of the relations for the extra join clauses: each pair of
        relations not joined yet with probability p['dense'] (dense joins),
        or a few random pairs (sparse joins).
        """
        rng = self.rng
        if self.p['dense']:
            for i, a in enumerate(rels):
                for b in rels[i + 1:]:
                    if not self.joined(a, b) and \
                            rng.random() < self.p['dense']:
                        yield a, b
            return
        for _ in range(sum(1 for _ in rels
                           if rng.random() < self.p['extra'])):
            a, b = rng.sample(rels, 2)
            yield a, b

    def reduces(self, rel, join):
        """
        Would a strict reference to the relation in the ON clause of the join
        (in WHERE, if join is None) reduce an outer join?
        """
        if join is None:
            return self.nullable_within(rel, None)
        if rel in self.rels_of(join.left):
            return join.kind in ('inner', 'right') and \
                self.nullable_within(rel, join.left)
        return join.kind in ('inner', 'left') and \
            self.nullable_within(rel, join.right)

    def nonstrict_refs(self, ref, nullable):
        """
        References for a join clause of a dense query, non-strict for the
        relations a strict reference would reduce an outer join for
        (nullable(rel) is true), coalesce(a.x, k), and for the columns of
        pulled-up subqueries referencing such relations.
        """
        def nonstrict(rel, col):
            if nullable(rel) or \
                    (col == 'v' and any(nullable(r) for r in rel.extra_rels)):
                return 'coalesce(%s, %d)' % (ref(rel, col),
                                             self.rng.randint(0, 10))
            return ref(rel, col)
        return nonstrict

    def extra_refs(self, ref, a, b, join):
        """
        References for an extra join clause between relations a and b, in
        the ON clause of the join (in WHERE, if join is None).  In a dense
        query, the references reducing outer joins are non-strict.  Otherwise
        a clause referencing a or b that way is added only occasionally (None
        if it should not be added).
        """
        if self.p['dense']:
            return self.nonstrict_refs(ref, lambda r: self.reduces(r, join))
        if (self.reduces(a, join) or self.reduces(b, join)) and \
                self.rng.random() >= self.p['nullable_ok']:
            return None
        return ref

    def add_extra_clauses(self, rels):
        """
        Join clauses between pairs of the relations (cycles), merge- and
        hash-joinable equalities in the ON clauses of FULL joins.  The
        relations are those of the FROM clause, or of the subquery of a
        sublink.  Pairs with a relation on the nullable side of an outer join
        reduced to an anti join below the clause are skipped (see unhidden).
        """
        if len(rels) < 2:
            return
        for a, b in self.extra_pairs(rels):
            join = self.lca(a.leaf, b.leaf)
            if join is None:
                if self.hidden(a, None) or self.hidden(b, None):
                    continue
                ref = self.extra_refs(self.refs([]), a, b, None)
                if ref is None:
                    continue
                third = self.third_rel(rels, (a, b), True)
                fourth = self.third_rel(rels, (a, b, third), True)
                self.where.append(self.join_clause(a, b, ref, third, fourth))
                continue
            if join.kind == 'cross':
                continue
            if a not in self.rels_of(join.left):
                a, b = b, a
            left = self.unhidden(self.rels_of(join.left), join.left)
            right = self.unhidden(self.rels_of(join.right), join.right)
            if a not in left or b not in right:
                continue
            ref = self.extra_refs(self.refs(self.chain(join)), a, b, join)
            if ref is None:
                continue
            # as in connecting_clause
            strict_left = join.kind in ('inner', 'right')
            strict_right = join.kind in ('inner', 'left')
            third = self.third_rel(left, (a,), strict_left, join.left)
            fourth = self.third_rel(right, (b,), strict_right, join.right)
            join.quals.append(self.join_clause(a, b, ref, third, fourth,
                                               equi=(join.kind == 'full')))

    def add_lateral_clauses(self, block):
        """
        Correlation of the LATERAL subqueries (of the query block, the first
        one referencing the anchor relations), never referencing the nullable
        side of an outer join reduced to an anti join outside them (see
        unhidden).  The correlation of a LATERAL derived table goes into its
        WHERE clause (there's none for a derived table correlated only
        through its extra column), see correlate_fenced for those with a
        fence.
        """
        rng = self.rng
        for rel in block.rels:
            if rel.kind != 'lateral':
                continue
            scope = self.chain(rel.leaf)
            anchor = self.unhidden(rel.anchor, rel.leaf)
            visible = self.unhidden(rel.visible, rel.leaf)

            def lref(r, col, rel=rel, scope=scope):
                if r is rel:
                    return '%s.%s' % (rel.alias, col)
                return self.outer_ref(r, col, scope)

            for i in range(1 if rng.random() < 0.7 else 2):
                other = rng.choice(anchor if i == 0 else visible)
                third = self.third_rel(visible, (other,), False)
                fourth = self.third_rel(visible, (other, third), False)
                rel.quals.append(self.join_clause(rel, other, lref, third,
                                                  fourth, own=rel))

        for d in block.derived:
            if d.fence:
                self.correlate_fenced(d)
                continue
            if not d.lateral or d.uncorrelated:
                continue
            scope = self.chain(d)
            inner = self.rels_of(d.child)
            anchor = self.unhidden(d.anchor, d)
            visible = self.unhidden(d.visible, d)

            def dref(r, col, d=d, scope=scope, inner=inner):
                if r in inner:
                    return self.ref(r, col, scope + [d])
                if r not in d.refs:
                    d.refs.append(r)
                return self.ref(r, col, scope)

            for i in range(1 if rng.random() < 0.7 else 2):
                other = rng.choice(anchor if i == 0 else visible)
                a = rng.choice(self.prefer_nonnullable(inner, d.child))
                third = self.third_rel(visible, (other,), False)
                fourth = self.third_rel(visible, (other, third), False)
                ref = self.merged_refs(dref, [(a, d.child)])
                d.quals.append(self.join_clause(a, other, ref, third, fourth))

    def correlate_fenced(self, d):
        """
        Correlation of a LATERAL derived table with a fence (see choose_fence)
        in its WHERE clause: join clauses with one to three relations visible
        to it (see choose_lateral_derived), preferably outputs of LATERAL
        items (see lateral_outputs), and sometimes an equality with the extra
        column v of a LATERAL item preceding it (see lateral_columns).  The
        planner plans the subquery separately, with the references to the
        relations outside as parameters.  With LIMIT, the subquery gets ORDER
        BY a column of one of its relations.
        """
        rng = self.rng
        scope = self.chain(d)
        inner = self.rels_of(d.child)
        if d.fence == 'limit':
            r = rng.choice(inner)
            d.order_by = self.ref(r, rng.choice(r.cols()).name, scope + [d])
            t = rng.random()
            if t < 0.3:
                d.limit = 1
            elif t < 0.7:
                d.limit = rng.randint(2, 10)
            else:
                d.limit = rng.randint(10, 1000)
        visible = self.unhidden(d.visible, d)
        anchor = self.unhidden(d.anchor, d) or visible
        if not visible:
            return
        outputs = self.lateral_outputs(d, visible)

        def dref(r, col):
            if r in inner:
                return self.ref(r, col, scope + [d])
            if r not in d.refs:
                d.refs.append(r)
            return self.outer_ref(r, col, scope)

        def pick(rels):
            outs = [r for r in rels if r in outputs]
            if outs and rng.random() < 0.6:
                return rng.choice(outs)
            return rng.choice(rels)

        t = rng.random()
        n = 1 if t < 0.2 else 2 if t < 0.7 else 3
        others = [pick(anchor)]
        while len(others) < n:
            rest = [r for r in visible if r not in others]
            if not rest:
                break
            others.append(pick(rest))
        for other in others:
            a = rng.choice(self.prefer_nonnullable(inner, d.child))
            third = self.third_rel(visible, (other,), False)
            fourth = self.third_rel(visible, (other, third), False)
            ref = self.merged_refs(dref, [(a, d.child)])
            d.quals.append(self.join_clause(a, other, ref, third, fourth))

        cols = self.lateral_columns(d)
        if not self.complex_clauses:
            cols = [x for x in cols if len(x.extra_rels) <= 1]
        if cols and rng.random() < 0.5:
            x = rng.choice(cols)
            a = rng.choice(self.prefer_nonnullable(inner, d.child))
            ref = self.merged_refs(dref, [(a, d.child)])
            self.nclauses += 1
            self.begin_clause(a, a)
            d.quals.append('%s = %s' % (ref(a, rng.choice(a.cols()).name),
                                        self.outer_ref(x, 'v', scope)))
            self.end_clause()

    def expose_distinct(self):
        """
        Expose a random column (preferably not a constant) of a random
        relation of each derived table with DISTINCT (see choose_fence)
        exposing none, as SELECT DISTINCT needs a target list.  The query
        references a column of each relation of its FROM clause (see
        generate), but in the subquery of a sublink nothing may reference
        the relations of a derived table joined by a cross join or ON true
        from outside.  The choices are made using separate random number
        generators, so that the queries are the same otherwise.
        """
        for block in [self.top] + self.blocks:
            for d in block.derived:
                if d.fence != 'distinct' or d.exposed or \
                        d.extra_expr is not None:
                    continue
                with self.side_rng('expose/%s' % d.alias):
                    rel = self.rng.choice(self.rels_of(d.child))
                    cols = [c for c in rel.cols() if c.kind != 'const']
                    col = self.rng.choice(cols or rel.cols())
                    self.ref(rel, col.name, self.chain(d))

    def lateral_outputs(self, d, rels):
        """
        The relations (of the given ones, visible to the derived table) that
        are outputs of LATERAL items: LATERAL subqueries and functions, and
        the relations of LATERAL derived tables (not containing the derived
        table).
        """
        chain = self.chain(d)
        return [r for r in rels
                if r.kind == 'lateral' or
                (r.kind in ('function', 'values') and
                 r.flavor == 'lateral') or
                any(x.lateral for x in self.chain(r.leaf) if x not in chain)]

    def lateral_columns(self, d):
        """
        LATERAL items with an extra column v the derived table may reference:
        FROM-less subqueries and LATERAL derived tables on the left side of
        the inner and left joins it is on the right side of (or in the
        preceding FROM items), within the innermost derived table containing
        it, except those on the nullable side of an outer join reduced to an
        anti join (see hidden).
        """
        nodes = []
        node = d
        while node.parent is not None:
            parent = node.parent
            if isinstance(parent, Derived):
                break
            if node is parent.right and parent.kind not in ('right', 'full'):
                nodes.extend(self.nodes(parent.left))
            node = parent
        else:
            for item in self.preceding_items(node):
                nodes.extend(self.nodes(item))
        return [x for x in nodes
                if (isinstance(x, Values) or
                    (isinstance(x, Derived) and x.lateral)) and
                x.extra_expr is not None and
                not self.hidden(x, self.lca(x, d))]

    def semi_kind(self):
        """
        A random kind of sublink, EXISTS or IN (semi join) or NOT EXISTS or
        NOT IN (anti join, or a SubPlan for NOT IN, see not_in_nulls).
        Without semijoins (antijoins), it's always NOT EXISTS or NOT IN
        (EXISTS or IN).
        """
        kind = self.rng.choice(['exists', 'exists', 'not exists', 'in',
                                'not in'])
        if not self.antijoins:
            return kind.replace('not ', '')
        if not self.semijoins and not kind.startswith('not '):
            return 'not ' + kind
        return kind

    def split_blocks(self, rels, parent):
        """
        Split the relations into subqueries of sublinks (SemiBlocks), nested
        in the parent block (if not None).  Each block gets a random number
        of the relations, and sometimes some of the following relations go
        to blocks nested in it (at least one relation is then left for them).
        The blocks are added to self.blocks in preorder (each block before
        the blocks nested in it).
        """
        rng = self.rng
        while rels:
            nest = len(rels) >= 2 and rng.random() < self.p['nest']
            limit = len(rels) - 1 if nest else len(rels)
            size = 1
            while size < limit and rng.random() < self.p['semi_size']:
                size += 1
            block = SemiBlock(self.semi_kind(), rels[:size], parent)
            rels = rels[size:]
            for r in block.rels:
                r.block = block
            self.blocks.append(block)
            if parent is not None:
                parent.nested.append(block)
            if nest:
                n = rng.randint(1, len(rels))
                self.split_blocks(rels[:n], block)
                rels = rels[n:]

    def place_block(self, block):
        """
        Where to put the sublink: the quals to add it to, the derived tables
        containing them (outermost first), and the subtree the semi or anti
        join is pulled up above (None for the whole query).  The sublink may
        reference only relations of the subtree, the planner would not pull
        it up otherwise.  A top-level sublink goes to the WHERE clause of the
        query or of a derived table (not of a LATERAL one pulled up by the
        planner, see semi_safe), or to the ON clause of a join (not of a FULL
        join, the planner would not pull it up).  A nested sublink goes to
        the WHERE clause of the subquery it's nested in, or likewise to the
        WHERE clause of one of its derived tables, or to the ON clause of
        one of its joins (not of a join with a FROM-less subquery, like the
        top-level ones).
        """
        rng = self.rng
        t = rng.random()
        if block.parent is not None:
            parent = block.parent
            joins = [j for j in self.nodes(parent.tree)
                     if isinstance(j, Join) and
                     j.kind not in ('cross', 'full') and
                     not isinstance(j.right, Values) and
                     self.semi_safe(self.semi_wrapped(j), parent)]
            derived = [d for d in parent.derived if not d.lateral or d.fence]
            if joins and t < 0.4:
                join = rng.choice(joins)
                return join.quals, self.chain(join), self.semi_wrapped(join)
            if derived and t < 0.55:
                d = rng.choice(derived)
                return d.quals, self.chain(d) + [d], d.child
            return parent.quals, [], parent.tree
        joins = [j for j in self.joins if j.kind not in ('cross', 'full')
                 and self.semi_safe(self.semi_wrapped(j), self.top)]
        derived = [d for d in self.derived if not d.lateral or d.fence]
        if joins and t < 0.25:
            join = rng.choice(joins)
            return join.quals, self.chain(join), self.semi_wrapped(join)
        if derived and t < 0.35:
            d = rng.choice(derived)
            return d.quals, self.chain(d) + [d], d.child
        return self.where, [], None

    def add_semi_blocks(self):
        """
        Sublinks pulled up as semi and anti joins: the join trees of their
        subqueries (with join clauses as for the FROM clause, and outer joins
        reduced to anti joins, see choose_anti_targets), where to put them
        (see place_block), and once they're all in place, the correlation in
        the WHERE clauses of the subqueries (see correlate, or exists_key),
        and the comparison of the IN and NOT IN sublinks (see in_sublink).
        Their tables may be DISTINCT subqueries (see choose_distinct), and
        their joins may match unique keys (see connect_joins).  Strict
        references to the nullable side of an outer join within the subquery
        (or below the place the sublink is pulled up to) would reduce it, so
        the sublinks reference such relations only occasionally (non-strictly
        in dense queries, as the extra join clauses), and reference the
        relations on either side of a FULL join through merged columns (see
        merged_refs).  See keep_nullable for the other references to
        relations on the nullable side of outer joins.
        The subqueries of some sublinks (rich ones, chosen using separate
        random number generators, so that the other subqueries are the same)
        get the features of the FROM clause: FULL joins, derived tables (some
        LATERAL, some with a fence), LATERAL subqueries and functions, VALUES
        lists and recursive CTEs (see choose_source), wrappers, and FROM-less
        subqueries and extra columns of derived tables (PlaceHolderVars).
        They reference only the relations of the subquery (the correlation
        is only in its WHERE clause), as the planner would not pull up the
        sublink otherwise.
        """
        self.split_blocks(list(self.semi_rels), None)
        places = []
        for i, block in enumerate(self.blocks):
            with self.side_rng('rich/%d' % i):
                block.rich = self.rng.random() < self.p['rich']
            block.items.append(self.build_tree(block.rels, block.joins,
                                               block))
            self.block_joins.extend(block.joins)
            if block.rich:
                self.wrap_derived(block, 'fence/block/%d' % i)
                self.choose_lateral_derived(block)
                self.choose_leaf_kinds(block)
            self.choose_distinct(block)
            with self.side_rng('anti/block/%d' % i):
                self.choose_anti_targets(block)
            if block.rich:
                self.add_values(block)
                self.choose_derived_extra(block)
            self.connect_joins(block.joins, 'unique/block/%d' % i)
            self.add_extra_clauses(block.rels)
            if block.rich:
                self.add_lateral_clauses(block)
            host, scope, root = self.place_block(block)
            host.append(block)
            places.append((scope, root))

        for i, block in enumerate(self.blocks):
            scope, root = places[i]
            # the sublinks nested in WHERE go after the other quals (the list
            # is the same, the IS NULL quals of anti joins go there later)
            sublinks = block.quals[:]
            del block.quals[:]
            avail = self.from_rels if root is None else self.rels_of(root)
            avail = self.prefer_nonnullable(avail, root)
            inner = self.prefer_nonnullable(block.rels, block.tree)

            # the relations of the subquery are referenced from its WHERE
            # clause, the relations outside from the place of the sublink
            def ref(rel, col, block=block, scope=scope):
                return self.ref(rel, col, [] if rel.block is block else scope)

            if self.p['dense']:
                # the (many) correlations do not reduce outer joins
                ref = self.nonstrict_refs(
                    ref, lambda r, block=block, root=root:
                    self.nullable_within(
                        r, block.tree if r.block is block else root))
            if block.kind in ('in', 'not in'):
                self.in_sublink(block, i, avail, inner, ref, scope, root,
                                sublinks)
            else:
                with self.side_rng('unique/exists/%d' % i):
                    clauses = self.exists_key(block, avail, ref, root)
                if clauses:
                    block.quals.extend(clauses)
                else:
                    self.correlate(block, avail, inner, ref, root)
            self.keep_nullable(block)
            block.quals.extend(sublinks)

    def exists_key(self, block, avail, ref, root):
        """
        Correlation of the EXISTS (NOT EXISTS) sublink matching a unique key
        of a relation of its subquery (not on the nullable side of an outer
        join within it) with the relations outside (see key_side), instead
        of the one by correlate, with probability p['unique'].  The planner
        turns the semi join with a single relation proved unique into an
        inner join.  None if there's no such relation.
        """
        if self.rng.random() >= self.p['unique']:
            return None
        rels = [r for r in self.unhidden(block.rels, block.tree)
                if not self.nullable_within(r, block.tree)]
        return self.key_side((rels, block.tree, False), (avail, root, True),
                             ref)

    def correlate(self, block, avail, inner, ref, root):
        """
        Correlation of the sublink, join clauses in the WHERE clause of its
        subquery between its relations (preferably inner) and the relations
        outside (avail): one or two clauses, or a clause for most pairs of
        the relations, for dense joins.  A clause may be complex, referencing
        a third relation of the subquery and a fourth relation outside.
        """
        rng = self.rng
        corr = [(a, b) for a in self.unhidden(block.rels, block.tree)
                for b in avail
                if self.p['dense'] and rng.random() < self.p['dense']]
        for i in range(len(corr) or (1 if rng.random() < 0.7 else 2)):
            if corr:
                a, b = corr[i]
            else:
                a, b = rng.choice(inner), rng.choice(avail)
            third = self.third_rel(block.rels, (a,), True, block.tree)
            fourth = self.third_rel(avail, (b,), True, root)
            oref = self.merged_refs(ref, [(a, block.tree),
                                          (third, block.tree), (b, root),
                                          (fourth, root)])
            block.quals.append(self.join_clause(a, b, oref, third, fourth))

    def in_sublink(self, block, index, avail, inner, ref, scope, root,
                   sublinks):
        """
        The comparison of the IN (NOT IN) sublink: expressions of the
        relations outside (avail), compared to columns of the relations of
        the subquery (preferably inner), by = (IN, the same as = ANY), or by
        another operator, a.x < ANY (SELECT c.x ...), with which the planner
        can't unique-ify the subquery.  A composite IN compares multiple
        expressions, preferably of different relations, (a.x, b.y) IN
        (SELECT c.x, c.y ...), and the planner may then join the unique-ified
        subquery to some of them (e.g. to a, and the result to b), before
        the semi join has all its left side.  The columns of the subquery
        are random (preferably joined to the expressions by a foreign key),
        or one of them is the primary key (with a single relation, the
        subquery is then unique, and the planner may turn the semi join into
        an inner join), or all have many duplicates (few distinct values),
        and the columns of relations under FULL joins are merged (see
        merged_refs).  Some IN sublinks (by =) instead compare expressions
        to the columns of a unique key of a relation of the subquery (see
        in_key).  The subqueries of some IN sublinks are correlated (see
        correlate), but not those with sublinks in WHERE (sublinks), because
        pull_up_sublinks would put the correlation below a semi or anti join,
        and the planner would not pull up the subquery then (the sublinks in
        the ON clauses and in the WHERE clauses of derived tables are fine,
        see place_block).  Without composite, the IN sublinks compare a
        single expression, without correlated, they're not correlated.  The
        other expressions, the unique keys, the correlation and the nulls of
        NOT IN (see not_in_nulls) are generated using separate random number
        generators, so that the queries are the same otherwise.
        """
        rng = self.rng
        x = rng.random()
        ncols = 1 if x < 0.6 else 2 if x < 0.9 else 3
        if rng.random() < 0.2:
            block.in_op = rng.choice(['<', '<=', '>', '>=', '<>'])
        flavor = rng.choice([None, None, 'unique', 'dup'])
        correlate = rng.random() < 0.4
        used = []
        keyed = False
        if block.in_op == '=':
            with self.side_rng('unique/in/%d' % index):
                keyed = self.in_key(block, avail, ref, root, used)
        if not keyed:
            self.in_column(block, avail, inner, ref, root, flavor, used)
        if self.composite_in and ncols > 1 and not keyed:
            with self.side_rng('in/%d/composite' % index):
                for _ in range(ncols - 1):
                    self.in_column(block, avail, inner, ref, root, flavor,
                                   used)
        if self.correlated_in and correlate and not sublinks:
            with self.side_rng('in/%d/correlation' % index):
                self.correlate(block, avail, inner, ref, root)
        if block.kind == 'not in':
            with self.side_rng('in/%d/nulls' % index):
                self.not_in_nulls(block, scope, root)

    def not_in_nulls(self, block, scope, root):
        """
        The planner turns NOT IN into an anti join only if it proves that
        the compared expressions and the columns of the subquery are not
        null (and the operator is a btree or hash one, not <>), as a NOT IN
        with a null in the subquery is never true (and with a null compared
        expression only for an empty subquery).  For most NOT IN sublinks
        (nonnull), the expressions that the planner can't prove not null
        (see provable) are wrapped in coalesce() with a constant, and the
        columns of the subquery are either wrapped too, or restricted by IS
        NOT NULL in its WHERE clause (the planner checks those, and the quals
        of inner joins), except the merged columns (see merged_refs), always
        wrapped (IS NOT NULL proves only a plain column not null).  Otherwise
        one of the expressions is made nullable (unless it already is), a
        column the planner can't prove not null, or wrapped in nullif() if
        there's no such column, so that the sublink is a SubPlan (with the
        subquery planned separately).
        """
        rng = self.rng
        block.nonnull = rng.random() < 0.67
        exprs = block.in_exprs
        proved = [self.never_null(e) or self.provable(r, c, scope, root)
                  for e, (r, c) in zip(exprs, block.in_outer)]
        if not block.nonnull:
            if all(proved):
                i = rng.below(len(exprs))
                rel = block.in_outer[i][0]
                cols = [c.name for c in rel.cols()
                        if not self.provable(rel, c.name, scope, root)]
                if cols:
                    exprs[i] = self.ref(rel, rng.choice(cols), scope)
                else:
                    exprs[i] = 'nullif(%s, %d)' % (exprs[i],
                                                   rng.randint(0, 10))
            return
        if block.in_op == '<>':
            block.in_op = '='
        for i, ok in enumerate(proved):
            if not ok:
                exprs[i] = 'coalesce(%s, %d)' % (exprs[i], rng.randint(0, 10))
        for i, (a, y) in enumerate(block.in_targets):
            if self.provable(a, y, [], None):
                continue
            if rng.random() < 0.5 and \
                    self.coalesce_args(block.in_cols[i]) is None:
                block.quals.append('%s IS NOT NULL' % block.in_cols[i])
            else:
                block.in_cols[i] = 'coalesce(%s, %d)' % (block.in_cols[i],
                                                         rng.randint(0, 10))

    @staticmethod
    def column(rel, name):
        """The column of the table of the relation (None if no such)."""
        for c in rel.table.columns + rel.table.keys:
            if c.name == name:
                return c
        return None

    def provable(self, rel, col, scope, root):
        """
        Can the planner prove the column of the relation not null, when
        referenced by the NOT IN sublink (from within the derived tables
        scope, below the subtree root), or returned by its subquery (with no
        scope and root)?  Only a NOT NULL column of a table, referenced
        directly (pull_up_sublinks runs before the subqueries are pulled
        up), and not on the nullable side of an outer join (not a column of
        a DISTINCT subquery, see choose_distinct).
        """
        if rel.kind not in ('plain', 'semi') or rel.distinct or \
                len(self.chain(rel.leaf)) != len(scope):
            return False
        c = self.column(rel, col)
        return c is not None and not c.nullable and \
            not self.nulled(rel.leaf, root)

    @staticmethod
    def coalesce_args(expr):
        """The arguments of the coalesce() call (None if expr is not one)."""
        if not expr.startswith('coalesce(') or not expr.endswith(')'):
            return None
        args = []
        depth = 0
        start = len('coalesce(')
        for i in range(start, len(expr) - 1):
            if expr[i] == '(':
                depth += 1
            elif expr[i] == ')':
                depth -= 1
                if depth < 0:
                    return None
            elif expr[i] == ',' and depth == 0:
                args.append(expr[start:i].strip())
                start = i + 1
        if depth != 0:
            return None
        args.append(expr[start:-1].strip())
        return args

    def never_null(self, expr):
        """
        Is the expression a constant, or coalesce() with such an argument
        (e.g. a non-strict reference to a relation, or a merged column)?
        """
        if re.fullmatch(r'-?\d+', expr):
            return True
        args = self.coalesce_args(expr)
        return args is not None and any(self.never_null(a) for a in args)

    def in_column(self, block, avail, inner, ref, root, flavor, used):
        """
        An expression compared by the IN sublink (of a relation outside not
        used by the other expressions, if possible), and the column of a
        relation of the subquery returned for it (preferably not returned
        for the other expressions): a foreign key join (in either direction)
        or random columns, with flavor 'unique' the primary key (for the
        first expression), with 'dup' a column with many duplicates (and a
        matching column outside, see matching).
        """
        rng = self.rng
        first = not block.in_targets
        if first and flavor == 'unique':
            a = rng.choice([r for r in inner
                            if r.table.pk and not r.distinct] or inner)
        else:
            a = rng.choice(inner)
        outer = rng.choice([r for r in avail if r not in used] or avail)
        used.append(outer)
        oref = self.merged_refs(ref, [(outer, root)])
        self.nclauses += 1
        self.begin_clause(a, outer)
        taken = [c for r, c in block.in_targets if r is a]
        col = None
        if first and flavor == 'unique' and a.table.pk and not a.distinct:
            col = a.table.columns[0]
        elif flavor == 'dup':
            cols = self.dup_cols(a)
            col = rng.choice([c for c in cols if c.name not in taken] or cols)
        if col is not None:
            y = col.name
            match = self.matching(outer, a, col)
            if match and rng.random() < self.p['fk']:
                x = rng.choice(match)
            else:
                x = rng.choice(outer.cols()).name
        else:
            fks = [c for c in outer.table.fks()
                   if c.ref is self.fk_target(a) and 'id' not in taken]
            ifks = [c for c in a.table.fks()
                    if c.ref is self.fk_target(outer) and
                    c.name not in taken]
            if fks and rng.random() < self.p['fk']:
                x, y = rng.choice(fks).name, 'id'
            elif ifks and rng.random() < self.p['fk']:
                x, y = 'id', rng.choice(ifks).name
            else:
                x = rng.choice(outer.cols()).name
                y = rng.choice([c for c in a.cols() if c.name not in taken]
                               or a.cols()).name
        block.in_exprs.append(oref(outer, x))
        block.in_outer.append((outer, x))
        block.in_targets.append((a, y))
        block.in_cols.append(
            self.merged_refs(self.refs([]), [(a, block.tree)])(a, y))
        self.end_clause()

    def in_key(self, block, avail, ref, root, used):
        """
        The expressions compared by the IN (NOT IN) sublink matching a unique
        key of a relation of the subquery (not on the nullable side of an
        outer join within it, see key_rels), with probability p['unique']:
        the subquery returns the columns of the key, all of them, some of
        them, or one of them in an expression, coalesce(c.x, k) or c.x + 0
        (see key_cover), compared to columns of relations outside (see
        key_partner).  Not in an expression for NOT IN (see provable, which
        considers only plain columns, and the planner can't prove c.x + 0
        not null), and only one column without composite.  With a single
        relation proved unique, the planner turns the semi join into an
        inner join.  Returns whether there was such relation.
        """
        rng = self.rng
        if rng.random() >= self.p['unique']:
            return False
        cands = self.key_rels([r for r in block.rels
                               if not self.nullable_within(r, block.tree)],
                              block.tree, False)
        if not cands:
            return False
        a = rng.choice(cands)
        cover, cols, defeat = self.key_cover(
            rng.choice(self.unique_keys(a)),
            None if self.composite_in else 1, block.kind == 'in')
        self.key_joins[cover] += 1
        for col in cols:
            outer = rng.choice([r for r in avail if r not in used] or avail)
            used.append(outer)
            oref = self.merged_refs(ref, [(outer, root)])
            self.nclauses += 1
            self.begin_clause(a, outer)
            x = self.key_partner(outer, a, col)
            y = self.ref(a, col.name, [])
            if col is defeat and col.nullable:
                y = 'coalesce(%s, %d)' % (y, rng.randint(col.lo, col.hi))
            elif col is defeat:
                y = rng.choice(['%s + 0', '%s::bigint']) % y
            block.in_exprs.append(oref(outer, x))
            block.in_outer.append((outer, x))
            block.in_targets.append((a, col.name))
            block.in_cols.append(y)
            self.end_clause()
        return True

    @staticmethod
    def dup_cols(rel):
        """
        Columns of the relation with many duplicates (at least ten rows per
        distinct value), or else those with the fewest distinct values (the
        column of a function).
        """
        t = rel.table
        if isinstance(t, SetFunction):
            return t.columns

        def ndistinct(c):
            if c.kind == 'id' and t.pk:
                return t.rows
            return min(c.hi - c.lo + 1, t.rows)

        cols = [c for c in t.columns if 10 * ndistinct(c) <= t.rows]
        if not cols:
            least = min(ndistinct(c) for c in t.columns)
            cols = [c for c in t.columns if ndistinct(c) == least]
        return cols

    @staticmethod
    def matching(outer, a, col):
        """
        Columns of the outer relation matching the column of relation a, the
        foreign keys referencing the same table (or the table of a, for its
        id, the table of a DISTINCT subquery too, or the table a VALUES list
        or a CTE copies the columns of), and the id of the table referenced
        by col.
        """
        target = QueryGenerator.fk_target
        if col.kind == 'id':
            table = getattr(a.table, 'base', None) or target(a)
            return [c.name for c in outer.table.fks() if c.ref is table]
        if col.kind != 'fk':
            return []
        names = [c.name for c in outer.table.fks() if c.ref is col.ref]
        if target(outer) is col.ref:
            names.append('id')
        return names

    @contextlib.contextmanager
    def side_rng(self, name):
        """
        Make the choices within the block using a separate random number
        generator, so that the other choices are the same no matter whether
        these choices are made.
        """
        saved = self.rng
        self.rng = Random('%s/%s' % (self.rng_key, name))
        try:
            yield
        finally:
            self.rng = saved

    def keep_nullable(self, block):
        """
        Join clauses in the WHERE clause of the subquery of the sublink,
        referencing the nullable side of each left or right join in it, and
        both sides of each FULL join (a strict reference to one side reduces
        it to a left or right join, see merged_refs), when it's a single
        relation (see single_rel), non-strictly, so that the join is not
        reduced, and a random other relation of the subquery (not hidden, see
        unhidden).  Otherwise the planner would remove the join, when the
        relation is not referenced above it, and the join clauses match a
        unique index (the query has the target list referencing all
        relations for that, the subquery does not).  The joins reduced to
        anti joins are not removed (the IS NULL quals reference them).
        """
        ref = self.nonstrict_refs(
            self.refs([]), lambda r: self.nullable_within(r, block.tree))
        others = self.unhidden(block.rels, block.tree)
        for join in self.nodes(block.tree):
            if not isinstance(join, Join) or join.anti is not None:
                continue
            if join.kind == 'full':
                sides = [join.left, join.right]
            elif join.kind in ('left', 'right'):
                sides = [join.right if join.kind == 'left' else join.left]
            else:
                continue
            for side in sides:
                rel = self.single_rel(side)
                if rel is not None:
                    other = self.rng.choice([r for r in others
                                             if r is not rel])
                    block.quals.append(self.join_clause(rel, other, ref))

    def single_rel(self, node):
        """
        The relation to reference, if the subtree is a single relation after
        the planner pulls up the subqueries (a FROM-less subquery joined to
        a relation is removed), or a derived table with a fence (a random
        relation of it, not null in all rows, see unhidden).  None otherwise.
        """
        if isinstance(node, Leaf):
            return node.rel
        if isinstance(node, Join) and isinstance(node.right, Values):
            return self.single_rel(node.left)
        if isinstance(node, Derived) and node.fence:
            return self.rng.choice(self.unhidden(self.rels_of(node.child),
                                                 node.child))
        return None

    def add_filters(self):
        """
        Restrictions on random relations.  For relations on the nullable side
        of a left or right join, the restriction goes to the ON clause of the
        join (so that the join is not reduced), otherwise into the WHERE
        clause (of the query, of the derived table, or of the subquery of the
        sublink).  Restrictions on relations under FULL joins are put above
        them (see filter_place), but not above those reduced to anti joins
        with the relations on the nullable side.
        """
        rng = self.rng
        for rel in self.from_rels + self.semi_rels:
            if rng.random() >= self.p['filter']:
                continue
            for _ in range(1 if rng.random() < 0.8 else 2):
                if rel.kind in ('wrapper', 'lateral') and rng.random() < 0.7:
                    rel.quals.append(self.restriction(
                        rel.table.columns,
                        lambda c, a=rel.alias: '%s.%s' % (a, c)))
                else:
                    host, ref = self.filter_place(rel)
                    if host is None:
                        continue
                    host.append(self.restriction(
                        [c for c in rel.cols() if c.lo < c.hi] or
                        rel.table.columns,
                        lambda c, rel=rel, ref=ref: ref(rel, c)))

    def restriction(self, cols, ref):
        """
        A restriction on a relation: on one of its columns (filter_clause), or
        occasionally a comparison of two of them.  ref(column name) produces
        the references.
        """
        rng = self.rng
        if len(cols) >= 2 and rng.random() < 0.1:
            self.nfilters += 1
            a, b = rng.sample(cols, 2)
            op = rng.choice(['=', '=', '<', '<>'])
            return '%s %s %s' % (ref(a.name), op, ref(b.name))
        col = rng.choice(cols)
        return self.filter_clause(col, ref(col.name))

    def filter_place(self, rel):
        """
        Where to put a restriction on the relation (the quals), and the
        references for it.  Occasionally that's the WHERE clause of the query
        (of the subquery of the sublink, for a relation in a sublink), which
        may reduce outer joins (except those reduced to anti joins).  The ON
        clauses of FULL joins have only merge- and hash-joinable equalities,
        so a restriction on a relation under a FULL join is put above it, and
        references merged columns (see merged_refs), so that the FULL join is
        not reduced.  Except above a FULL join reduced to an anti join, with
        the relation on its nullable side (see hidden): the relation is null
        in all rows there, so the restriction would test the merged column of
        the other side (e.g. IS NULL on a NOT NULL column, false), or nulls.
        There's no place for the restriction then (None).
        """
        top = self.where if rel.block is None else rel.block.quals
        if self.rng.random() < self.p['nullable_ok'] and \
                not self.hidden(rel, None):
            return top, self.refs([])
        node = rel.leaf
        while node.parent is not None:
            parent = node.parent
            if isinstance(parent, Derived):
                scope = self.chain(parent) + [parent]
                return parent.quals, self.merged_refs(self.refs(scope),
                                                      [(rel, parent.child)])
            if (parent.kind == 'left' and node is parent.right) or \
                    (parent.kind == 'right' and node is parent.left):
                return parent.quals, self.merged_refs(
                    self.refs(self.chain(parent)), [(rel, node)])
            if parent.anti is not None and \
                    getattr(parent, parent.anti) is node:
                return None, None
            node = parent
        return top, self.merged_refs(self.refs([]), [(rel, None)])

    def generate(self):
        rng = self.rng
        self.p = p = self.choose_profile()
        rels = self.choose_rels()

        # relations in sublinks (keep at least one relation in FROM)
        self.semi_rels = []
        for i, rel in enumerate(rels):
            if i > 0 and rng.random() < p['semi']:
                rel.kind = 'semi'
                self.semi_rels.append(rel)
            else:
                self.from_rels.append(rel)
        for i, rel in enumerate(self.from_rels + self.semi_rels):
            rel.alias = 'r%d' % (i + 1)
            rel.pos = i

        # FROM items
        nitems = 1
        if len(self.from_rels) >= 2 and rng.random() < p['items']:
            nitems = rng.randint(2, min(3, len(self.from_rels)))
        cuts = sorted(rng.sample(range(1, len(self.from_rels)), nitems - 1))
        bounds = [0] + cuts + [len(self.from_rels)]
        for i in range(nitems):
            self.items.append(self.build_tree(
                self.from_rels[bounds[i]:bounds[i + 1]], self.joins))

        self.wrap_derived(self.top, 'fence')
        self.choose_lateral_derived(self.top)
        self.choose_leaf_kinds(self.top)
        self.choose_distinct(self.top)
        with self.side_rng('anti/from'):
            self.choose_anti_targets(self.top)
        self.add_values(self.top)
        self.choose_derived_extra(self.top)
        self.connect_joins(self.joins, 'unique/from')
        self.connect_items()
        self.add_extra_clauses(self.from_rels)
        self.add_lateral_clauses(self.top)
        self.add_semi_blocks()
        self.add_filters()
        self.add_phv_clauses()
        self.add_anti_quals()

        # reference a column of each relation, so that joins are not removed,
        # and the extra columns of subqueries under outer joins
        targets = []
        for rel in self.from_rels:
            targets.append(self.ref(rel, rng.choice(rel.cols()).name, []))
        for node in self.derived + self.values:
            if node.extra_expr is not None:
                targets.append(self.ref(node, 'v', []))
        self.expose_distinct()

        sql = 'SELECT %s\nFROM %s' % (
            ', '.join(targets),
            ',\n     '.join(self.render_tree(item, 0) for item in self.items))
        if self.where:
            sql += '\nWHERE %s' % '\n  AND '.join(
                self.render_qual(q, 6) for q in self.where)
        if p['order_by']:
            sql += '\nORDER BY %s' % ', '.join(
                str(i + 1) for i in range(min(2, len(targets))))
        if self.ctes:
            sql = 'WITH RECURSIVE %s\n%s' % (
                ',\n'.join(c.sql for c in self.ctes), sql)

        # the features of the FROM clause and of the subqueries of sublinks
        blocks = [self.top] + self.blocks
        derived = [d for b in blocks for d in b.derived]
        values = [v for b in blocks for v in b.values]
        lateral = [r for r in rels if r.kind == 'lateral' or
                   (r.kind in ('function', 'values') and
                    r.flavor == 'lateral')]
        tables = [r.table.num for r in rels
                  if r.kind not in ('function', 'values', 'cte')]
        functions = [r for r in rels if r.kind == 'function']
        joins = self.joins + self.block_joins
        features = {
            'from_items': len(self.items),
            'shape': p['shape'],
            'density': self.density,
            'left_joins': sum(1 for j in joins if j.kind == 'left'),
            'right_joins': sum(1 for j in joins if j.kind == 'right'),
            'full_joins': sum(1 for j in joins if j.kind == 'full'),
            'cross_joins': sum(1 for j in joins if j.kind == 'cross'),
            'lateral': (len(lateral) + len(values) +
                        sum(1 for d in derived if d.lateral)),
            'functions': len(functions),
            'rows_from': sum(1 for r in functions
                             if getattr(r.table, 'nfuncs', 1) > 1),
            'ordinality': sum(1 for r in functions
                              if getattr(r.table, 'ordinality', False)),
            'values_lists': sum(1 for r in rels if r.kind == 'values'),
            'recursive_ctes': len(self.ctes),
            'semi_joins': sum(1 for b in self.blocks
                              if not b.kind.startswith('not ')),
            'anti_joins': sum(1 for b in self.blocks
                              if b.kind == 'not exists' or b.nonnull),
            'subplans': sum(1 for b in self.blocks
                            if b.kind == 'not in' and not b.nonnull),
            'outer_anti_joins': sum(1 for j in joins if j.anti is not None),
            'derived': len(derived),
            'fenced_lateral': sum(1 for d in derived if d.fence),
            'wrappers': sum(1 for r in rels if r.kind == 'wrapper'),
            'distinct': sum(1 for r in rels if r.distinct),
            'self_joins': len(tables) - len(set(tables)),
            'key_joins': self.key_joins['complete'],
            'partial_key_joins': self.key_joins['partial'],
            'expr_key_joins': self.key_joins['expr'],
            'join_clauses': self.nclauses,
            'join_pairs': len(self.pairs),
            'max_join_pairs': len(rels) * (len(rels) - 1) // 2,
            'filters': self.nfilters,
        }
        return Query(self.worker, self.num, sql, len(rels), features)

    # -- rendering ----------------------------------------------------------

    @staticmethod
    def multi_line(qual):
        """
        Is the qual a sublink on multiple lines (with more than one relation,
        or with nested sublinks)?
        """
        return isinstance(qual, SemiBlock) and \
            not (isinstance(qual.tree, Leaf) and not qual.nested)

    def render_qual(self, qual, col):
        """
        The qual (a string, or a sublink), starting at the given column of
        the output (so that the lines of the sublink are aligned).
        """
        if isinstance(qual, str):
            return qual
        return self.render_block(qual, col)

    def render_block(self, block, col):
        """
        The sublink, starting at the given column.  A subquery of a single
        relation without nested sublinks is on a single line, otherwise its
        FROM and WHERE clauses are on separate lines, aligned with SELECT.
        The inner joins at the top of its join tree are sometimes written as
        a FROM list (see from_items).
        """
        tail = ')'
        if block.kind in ('in', 'not in'):
            lhs = ', '.join(block.in_exprs)
            if len(block.in_exprs) > 1:
                lhs = '(%s)' % lhs
            if block.in_op == '=':
                head = '%s %s (' % (lhs, block.kind.upper())
            elif block.kind == 'in':
                head = '%s %s ANY (' % (lhs, block.in_op)
            else:
                head = 'NOT (%s %s ANY (' % (lhs, block.in_op)
                tail = '))'
            target = ', '.join(block.in_cols)
        else:
            head = '%s (' % block.kind.upper()
            target = '1'
        items, quals = [block.tree], block.quals
        flat = self.from_items(block.tree)
        if flat is not None and self.rng.random() < 0.5:
            items, quals = flat[0], flat[1] + quals
        if not self.multi_line(block):
            sql = '%sSELECT %s FROM %s' % (head, target,
                                           self.render_leaf(block.tree.rel))
            if quals:
                sql += ' WHERE %s' % ' AND '.join(quals)
            return sql + tail
        c = col + len(head)
        pad = ' ' * c
        sql = '%sSELECT %s\n%sFROM %s' % (
            head, target, pad, (',\n%s     ' % pad).join(
                self.render_tree(item, c) for item in items))
        for i, q in enumerate(quals):
            sql += '\n%s%s' % (pad, '  AND ' if i else 'WHERE ')
            sql += self.render_qual(q, c + 6)
        return sql + tail

    def render_leaf(self, rel):
        t = rel.table
        a = rel.alias
        if rel.kind in ('function', 'values'):
            # the column definition list of jsonb_to_recordset() goes here
            typ = ' int' if getattr(t, 'coldef', False) else ''
            return '%s AS %s(%s)' % (rel.func, a, ', '.join(
                c.name + typ for c in t.columns))
        if rel.distinct == 'distinct':
            return '(SELECT DISTINCT %s FROM %s AS %s) AS %s' % (
                ', '.join('%s.%s' % (a, c.name) for c in t.columns), t.name,
                a, a)
        if rel.distinct == 'on':
            on = ', '.join('%s.%s' % (a, c.name) for c in rel.distinct_on)
            return '(SELECT DISTINCT ON (%s) %s.* FROM %s AS %s ' \
                'ORDER BY %s) AS %s' % (on, a, t.name, a, rel.order_by, a)
        where = ''
        if rel.quals:
            where = ' WHERE %s' % ' AND '.join(rel.quals)
        if rel.kind == 'wrapper':
            return '(SELECT %s.*, %s AS v FROM %s AS %s%s) AS %s' % (
                a, rel.extra_expr, t.name, a, where, a)
        if rel.kind == 'lateral':
            if rel.flavor == 'agg':
                cols = ', '.join('min(%s.%s) AS %s' % (a, c, c) for c in
                                 [c.name for c in t.columns] + ['pad'])
            elif rel.extra is not None:
                cols = '%s.*, %s AS v' % (a, rel.extra_expr)
            else:
                cols = '%s.*' % a
            tail = ''
            if rel.flavor == 'offset':
                tail = ' OFFSET 0'
            elif rel.flavor == 'limit':
                col = self.rng.choice(t.columns).name
                tail = ' ORDER BY %s.%s LIMIT %d' % (a, col,
                                                     self.rng.randint(1, 10))
            return 'LATERAL (SELECT %s FROM %s AS %s%s%s) AS %s' % (
                cols, t.name, a, where, tail, a)
        return '%s AS %s' % (t.name, a)

    def from_items(self, node):
        """
        The FROM list of a subquery (a derived table, or the subquery of a
        sublink) with the inner (and cross) joins at the top of its join tree
        flattened (FROM a, b WHERE ...), and the quals of the flattened joins
        (for WHERE).  Joins of FROM-less subqueries are not flattened (the
        planner would not remove them from a FROM list), nor are joins with
        sublinks (they'd be pulled up above a different subtree).  None if
        there's no such join.
        """
        if not isinstance(node, Join) or \
                node.kind not in ('inner', 'cross') or \
                isinstance(node.right, Values) or \
                any(isinstance(q, SemiBlock) for q in node.quals):
            return None
        items, quals = [], []
        for child in (node.left, node.right):
            sub = self.from_items(child)
            if sub is None:
                items.append(child)
            else:
                items.extend(sub[0])
                quals.extend(sub[1])
        return items, quals + node.quals

    def render_tree(self, node, indent):
        if isinstance(node, Leaf):
            return self.render_leaf(node.rel)
        if isinstance(node, Values):
            return 'LATERAL (SELECT %s AS v) AS %s' % (node.extra_expr,
                                                       node.alias)
        pad = ' ' * (indent + 2)
        if isinstance(node, Derived):
            scope = self.chain(node) + [node]
            cols = ['%s AS %s_%s' % (self.ref(rel, col, scope), rel.alias, col)
                    for rel, col in node.exposed]
            if node.extra_expr is not None:
                cols.append('%s AS v' % node.extra_expr)
            quals = node.quals
            flat = self.from_items(node.child)
            if flat is not None and self.rng.random() < 0.5:
                items = [self.render_tree(item, indent + 4)
                         for item in flat[0]]
                sql_from = (',\n%s       ' % pad).join(items)
                quals = flat[1] + quals
            else:
                sql_from = self.render_tree(node.child, indent + 4)
            sql = '%s(SELECT %s%s\n%s  FROM %s' % (
                'LATERAL ' if node.lateral else '',
                'DISTINCT ' if node.fence == 'distinct' else '',
                ', '.join(cols), pad, sql_from)
            if quals:
                sql += '\n%s  WHERE %s' % (pad, ('\n%s    AND ' % pad).join(
                    self.render_qual(q, len(pad) + 8) for q in quals))
            if node.fence == 'offset':
                sql += '\n%s  OFFSET 0' % pad
            elif node.fence == 'limit':
                sql += '\n%s  ORDER BY %s LIMIT %d' % (pad, node.order_by,
                                                       node.limit)
            return sql + ') AS %s' % node.alias
        left = self.render_tree(node.left, indent)
        right = self.render_tree(node.right, indent + 2)
        if isinstance(node.right, Join):
            right = '(%s)' % right
        sql = '%s\n%s%s %s' % (left, pad, JOIN_KEYWORDS[node.kind], right)
        if node.kind != 'cross':
            # multi-line sublinks start on a new line (the clause is not on
            # the first line, so the column is the absolute one)
            sql += ' ON ('
            for i, q in enumerate(node.quals):
                if self.multi_line(q):
                    sql += '%s\n%s  ' % (' AND' if i else '', pad)
                elif i:
                    sql += ' AND '
                sql += self.render_qual(q, len(sql) - sql.rfind('\n') - 1)
            sql += ')' if node.quals else 'true)'
        return sql


def generate_query(schema, seed, nrels, num, full_joins=True,
                   complex_clauses=True, density=None, semijoins=True,
                   antijoins=True, correlated=True, composite=True, worker=1):
    return QueryGenerator(schema, seed, nrels, num, full_joins,
                          complex_clauses, density, semijoins,
                          antijoins, correlated, composite,
                          worker).generate()


# ---------------------------------------------------------------------------
# Database session
# ---------------------------------------------------------------------------

# how long to wait for the server to accept connections after a crash
RECONNECT_TIMEOUT = 300

# How many times to try a statement whose backend was terminated, because
# the server restarted after a crash (e.g. of the backend of another worker).
ATTEMPTS = 10

# Retries of a statement_timeout (sqlstate 57014) on a setup statement.
# The first failure is usually a timeout left over from the previous
# statement, and the retry succeeds; see run_setup.  Further failures mean
# the server did not run even the setup statement within statement_timeout.
SETUP_ATTEMPTS = 3

# how often the workers check whether to stop, while waiting for the server
STOP_POLL = 0.1

# the message to the backends terminated because another process crashed
CRASH_OF_ANOTHER_PROCESS = ('terminating connection because of crash of '
                            'another server process')


class Fatal(Exception):
    pass


class ConnectionLost(Exception):
    """The connection was lost (e.g. because of a crash)."""

    def __init__(self, messages):
        super().__init__('connection lost')
        self.messages = messages


class Hang(Exception):
    """No response within the deadline."""


class Result:
    def __init__(self, sqlstate, rows, error, messages):
        self.sqlstate = sqlstate    # SQLSTATE of the statement
        self.rows = rows            # result rows
        self.error = error          # error message (if failed)
        self.messages = messages    # messages (notices, errors)

    @property
    def ok(self):
        return self.sqlstate == '00000'


def one_line(text, limit=1000):
    text = ' '.join(text.split())
    return text if len(text) <= limit else text[:limit] + '...'


def timestamp():
    return datetime.datetime.now().strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]


class StatementLog:
    """
    Log of the statements executed by the benchmark (--log), in the order of
    execution.  The timestamps, backend PIDs, results (with the messages from
    the server) and progress messages are in comments, so the log is an SQL
    script that psql can replay.
    """

    def __init__(self, f):
        self.f = f
        self.error = None           # error writing the log

    def write(self, text):
        if self.error is None:
            try:
                self.f.write(text)
                self.f.flush()
            except OSError as e:
                self.error = 'could not write the log: %s' % e

    def check(self):
        if self.error is not None:
            raise Fatal(self.error)

    @staticmethod
    def commented(text):
        return ''.join('-- %s\n' % line if line else '--\n'
                       for line in text.rstrip('\n').split('\n'))

    def note(self, text):
        self.write('\n' + self.commented(text))

    def statement(self, sql, pid, replay=True):
        """Log a statement, commented out if it should not be replayed."""
        info = timestamp() if pid is None else '%s pid %d' % (timestamp(),
                                                              pid)
        sql = '%s;' % sql.rstrip()
        if replay:
            sql += '\n'
        else:
            info += ' (not to be replayed)'
            sql = self.commented(sql)
        self.write('\n' + self.commented(info) + sql)

    def result(self, status, ms, messages):
        # keep the leading spaces, aligning the error cursor (^)
        lines = ['%s (%.1f ms)' % (status, ms)] + \
            [m.rstrip() for m in messages.splitlines() if m.strip()]
        self.write(self.commented('\n'.join(lines)))

    def close(self):
        self.note('finished %s' % timestamp())
        if self.f is not sys.stdout:
            try:
                self.f.close()
            except OSError as e:
                if self.error is None:
                    self.error = 'could not write the log: %s' % e


def connection_params(args):
    """
    Connection parameters for libpq.  As in psql, -d may be a connection
    string or URI, and its values override the other options.
    """
    params = {'host': args.host, 'port': args.port, 'user': args.username,
              'dbname': args.dbname,
              'fallback_application_name': 'lindp_bench'}
    if args.dbname is not None and ('=' in args.dbname or
                                    re.match(r'postgres(ql)?://',
                                             args.dbname)):
        del params['dbname']
        params.update(psycopg2.extensions.parse_dsn(args.dbname))
    return params


# the Session running a statement in the thread (for wait_callback)
current = threading.local()


def wait_callback(conn):
    """
    The wait callback of psycopg2.  It's global, so it calls the wait method
    of the Session running a statement in the thread (with --workers, each
    worker runs its Session in its own thread).
    """
    current.session.wait(conn)


class Session:
    """
    A database connection (psycopg2).  The statements are executed with a
    wait callback (the "green" mode of psycopg2), which waits for the server
    only until the deadline of the statement (to detect hangs), and cancels
    the statement on Ctrl-C.  The messages from the server (notices and
    errors) are collected for each statement.  With --workers, each worker
    has its own Session (and schema, see WorkerSchema), and the workers are
    stopped by the stop event (on Ctrl-C, which only the main thread
    receives, or when a worker fails).
    """

    def __init__(self, args, settings, worker=1):
        self.args = args
        self.settings = settings    # statements run after connecting
        self.warmup = []            # statements run after the settings
        self.worker = worker        # number of the worker (with --workers)
        self.stop = None            # threading.Event stopping the worker
        self.abandoned = False      # the worker did not stop, still running
        self.log = None             # StatementLog (--log)
        self.conn = None
        self.pid = None
        self.min_messages = None
        self.deadline = None        # deadline of the running statement

    def wait(self, conn):
        """
        The wait callback, raising Hang if the server does not respond until
        the deadline.  On Ctrl-C (or when the worker is stopped), cancel the
        statement (psycopg2 closes the connection when the callback fails).
        """
        try:
            while True:
                state = conn.poll()
                if state == psycopg2.extensions.POLL_OK:
                    return
                wait = None
                if self.deadline is not None:
                    wait = self.deadline - time.monotonic()
                    if wait <= 0:
                        raise Hang()
                if self.stop is not None:
                    self.check_stop()
                    if wait is None or wait > STOP_POLL:
                        wait = STOP_POLL
                if state == psycopg2.extensions.POLL_WRITE:
                    select.select([], [conn.fileno()], [], wait)
                else:
                    select.select([conn.fileno()], [], [], wait)
        except KeyboardInterrupt:
            try:
                conn.cancel()
            except psycopg2.Error:
                pass                # e.g. still connecting
            raise

    def check_stop(self):
        """
        Raise KeyboardInterrupt when the worker should stop (only the main
        thread gets KeyboardInterrupt on Ctrl-C).
        """
        if self.stop is not None and self.stop.is_set():
            raise KeyboardInterrupt()

    def sleep(self, secs):
        """Sleep, but stop sleeping when the worker should stop."""
        if self.stop is None:
            time.sleep(secs)
        elif self.stop.wait(secs):
            raise KeyboardInterrupt()

    def start(self):
        """Open the connection, raise ConnectionLost if that fails."""
        self.check_stop()
        self.note('%s connecting' % timestamp())
        self.pid = None
        current.session = self
        psycopg2.extensions.set_wait_callback(wait_callback)
        start = time.monotonic()
        try:
            self.conn = psycopg2.connect(**connection_params(self.args))
            self.conn.autocommit = True
            # not a list, which psycopg2 would trim to the last 50 notices
            self.conn.notices = collections.deque()
            self.pid = self.conn.get_backend_pid()
        except psycopg2.Error as e:
            self.close()
            self.log_result('could not connect', start, str(e))
            raise ConnectionLost(str(e))

    def close(self):
        if self.conn is not None:
            self.conn.close()
            self.conn = None

    def execute(self, sql, timeout=None, replay=True):
        """
        Run a statement, and return its Result.  Raises ConnectionLost if the
        connection is lost, and Hang if there's no response within timeout
        seconds.  The statement is logged (commented out if it should not be
        replayed).
        """
        self.check_stop()
        if self.conn is None:
            raise ConnectionLost('')
        self.conn.notices.clear()
        if self.log is not None:
            self.log.statement(sql, self.pid, replay)
            self.log.check()
        current.session = self
        start = time.monotonic()
        self.deadline = start + timeout if timeout else None
        try:
            cur = self.conn.cursor()
            cur.execute(sql)
            rows = cur.fetchall() if cur.description is not None else []
            sqlstate, error = '00000', ''
            messages = ''.join(self.conn.notices)
        except psycopg2.Error as e:
            # pgerror is the message with the severity, LINE, DETAIL, ...
            messages = ''.join(self.conn.notices) + (e.pgerror or str(e))
            if self.conn.closed or e.pgcode is None:
                self.close()
                self.log_result('connection lost', start, messages)
                raise ConnectionLost(messages)
            rows, sqlstate = [], e.pgcode
            error = e.diag.message_primary or str(e).strip()
        except Hang:
            self.log_result('no response in %d seconds' % timeout, start, '')
            raise
        except KeyboardInterrupt:
            self.log_result('interrupted', start, '')
            raise
        finally:
            self.deadline = None
        self.log_result('ok' if sqlstate == '00000' else 'error %s' % sqlstate,
                        start, messages)
        return Result(sqlstate, rows, error, messages)

    def log_result(self, status, start, messages):
        if self.log is not None:
            self.log.result(status, (time.monotonic() - start) * 1000,
                            messages)

    def note(self, text):
        """Write a comment into the log."""
        if self.log is not None:
            self.log.note(text)

    def check(self, sql, timeout=None):
        """Run a statement that is expected to succeed."""
        r = self.execute(sql, timeout)
        if not r.ok:
            raise Fatal('statement failed (%s): %s\n%s'
                        % (r.sqlstate, r.error, sql))
        return r

    def value(self, expr, tail=''):
        """The value of an expression (None for no rows, NULL is '')."""
        r = self.check('SELECT (%s)::text %s' % (expr, tail))
        return (r.rows[0][0] or '') if r.rows else None

    def connect(self, retry=False):
        """
        Connect, make sure lindp is loaded, and apply the settings.  With
        retry, keep trying for a while (the server may be restarting after
        a crash).
        """
        deadline = time.monotonic() + RECONNECT_TIMEOUT
        while True:
            try:
                self.start()
                self.init_session()
                return
            except ConnectionLost as e:
                self.close()
                if not retry or time.monotonic() > deadline:
                    msgs = [m.strip() for m in e.messages.splitlines()
                            if m.strip()]
                    raise Fatal('could not connect: %s'
                                % ('; '.join(msgs) or 'connection lost'))
                self.sleep(1)

    def init_session(self):
        check = ("(SELECT vartype FROM pg_settings "
                 "WHERE name = 'lindp.enabled')")
        if self.value(check) != 'bool':
            r = self.execute("LOAD 'lindp'")
            if not r.ok:
                raise Fatal('could not load lindp: %s (LOAD requires '
                            'superuser privileges, unless lindp is preloaded '
                            'using session_preload_libraries or '
                            'shared_preload_libraries)' % r.error)
            if self.value(check) != 'bool':
                raise Fatal('lindp is not loaded')

        for sql in self.settings + self.warmup:
            self.check(sql)
        self.min_messages = self.value(
            "current_setting('client_min_messages')")

    def reconnect(self):
        self.close()
        self.sleep(1)               # let the postmaster notice a crash
        self.connect(retry=True)

    def check_reconnect(self, sql, timeout=None):
        """
        Like check, but reconnect if the connection was lost before (the
        server may restart again before the statement, after a crash of the
        backend of another worker).
        """
        attempt = 1
        while True:
            try:
                return self.check(sql, timeout)
            except ConnectionLost:
                if attempt == ATTEMPTS:
                    raise
                attempt += 1
                self.reconnect()

    def recover(self):
        """
        Recover from a hang: close the connection (if still open), reconnect
        and terminate the backend (it terminates only once it checks for
        interrupts).
        """
        pid = self.pid
        self.close()
        self.connect(retry=True)
        self.execute('SELECT pg_terminate_backend(%d, 10000)' % pid,
                     replay=False)


# ---------------------------------------------------------------------------
# Benchmark
# ---------------------------------------------------------------------------

PLANNERS = ('standard', 'lindp')

# failures of the planners reproduced with --generate-reproducers (the
# timeouts only with --timeout-reproducers)
REPRODUCED = ('error', 'crash', 'hang')

# serializes the outputs of the workers (with --workers): the rows of the CSV
# file, the queries in the SQL script, and the results in the Summary
output_lock = threading.Lock()


def session_settings(args, schema):
    """
    Settings for planning the queries.  The collapse limits are increased so
    that each query is planned as a single join problem, and GEQO is disabled
    so that the standard join search is always the exhaustive DP (with
    --geqo, geqo_threshold is 2, and planner_sql enables GEQO instead of the
    standard join search).  LinDP++ is used for join problems of any size
    (when enabled).  Self-join elimination is disabled, so that all the
    relations of queries with self-joins remain in the join problem.  The
    LinDP++ failures are reported as LOG messages, which are sent to the
    client too.  lindp.seeds is set only with --seeds, and lindp.idp and
    lindp.max_relations only with --idp.
    """
    limit = max(args.relations, 8)
    stmts = [
        'SET search_path = %s' % schema.name,
        'SET geqo = off',
        'SET join_collapse_limit = %d' % limit,
        'SET from_collapse_limit = %d' % limit,
        'SET lindp.min_relations = 2',
        'SET enable_self_join_elimination = off',
        "SET statement_timeout = '%ds'" % args.timeout,
        'SET client_min_messages = log',
    ]
    if args.geqo:
        stmts.append('SET geqo_threshold = 2')
    if args.seeds is not None:
        stmts.append('SET lindp.seeds = %d' % args.seeds)
    if args.idp is not None:
        stmts += ['SET lindp.idp = on',
                  'SET lindp.max_relations = %d' % args.idp]
    for name, value in args.set:
        stmts.append("SELECT set_config('%s', '%s', false)"
                     % (name, value.replace("'", "''")))
    return stmts


def warmup_sql(schema):
    """Load the catalog caches for all the tables (relations, statistics)."""
    stmts = ['SET lindp.enabled = off']
    for t in schema.tables:
        cols = [c.name for c in t.columns + t.keys]
        stmts.append('EXPLAIN SELECT 1 FROM %s AS a JOIN %s AS b '
                     'ON %s WHERE %s'
                     % (t.name, t.name,
                        ' AND '.join('a.%s = b.%s' % (c, c) for c in cols),
                        ' AND '.join('a.%s < 1' % c for c in cols)))
    return stmts


class WorkerSchema:
    """
    The schema of a worker (with --workers, each worker plans its queries on
    its own schema), with the statements creating it, its fingerprint, and
    the settings for planning the queries on it.
    """

    def __init__(self, args, worker=1):
        self.worker = worker
        self.schema = generate_schema(args.seed, args.relations,
                                      args.min_rows, args.max_rows, worker)
        self.setup = schema_sql(self.schema)
        self.fingerprint = schema_fingerprint(self.setup)
        self.settings = session_settings(args, self.schema)


def crash_message(messages):
    """Describe a lost connection, preferably by the LinDP++ messages."""
    lines = [m.strip() for m in messages.splitlines() if m.strip()]
    lindp = [re.sub(r'^[A-Z]+:\s+', '', m) for m in lines if 'LinDP++' in m]
    if lindp:
        return one_line('; '.join(lindp))
    return one_line(lines[0] if lines else 'connection lost')


def run_statement(session, sql, timeout):
    """
    Run a statement, returning (status, Result or error message).  After a
    crash or a hang, the caller has to restore the session (restore_session).
    The status is "terminated" when the backend was terminated because
    another server process crashed (e.g. the backend of another worker), not
    because of the statement.
    """
    try:
        r = session.execute(sql, timeout)
    except ConnectionLost as e:
        status, error = 'crash', crash_message(e.messages)
        if CRASH_OF_ANOTHER_PROCESS in e.messages:
            status = 'terminated'
    except Hang:
        status, error = 'hang', 'no response in %d seconds' % timeout
    else:
        if r.ok:
            return 'ok', r
        status = 'timeout' if r.sqlstate == '57014' else 'error'
        return status, one_line('%s: %s' % (r.sqlstate, r.error))
    return status, error


def restore_session(session, status):
    """Reconnect after a crash, or recover from a hang."""
    if status in ('crash', 'terminated'):
        session.reconnect()
    elif status == 'hang':
        session.recover()


def planning_setup(session, setup):
    """
    Setup statements for one EXPLAIN.  statement_timeout is disabled around
    them and restored before the EXPLAIN, so the timeout applies to planning
    and not to the SETs (see run_setup).  With --timeout 0 it is already off.
    """
    if session.args.timeout <= 0:
        return list(setup)
    return (['SET statement_timeout = 0'] + list(setup) +
            ["SET statement_timeout = '%ds'" % session.args.timeout])


def run_setup(session, sql, watchdog):
    """
    Run one setup statement (SET lindp.enabled, SET geqo, ...), returning
    (status, Result or error message), with the status "ok" or "timeout".

    A statement_timeout here is not a failure of the worker.  When a query
    finishes just under statement_timeout, the timeout can fire after the
    last interrupt check.  It is no longer active then, so finishing the
    query does not clear the timeout indicator, and the server cancels the
    next statement (this SET) with sqlstate 57014 ("canceling statement
    due to statement timeout").  Error recovery clears the indicator, so
    retrying the SET succeeds.  If it still times out, the status is
    "timeout" (the query is recorded as a timeout, and the run continues).
    Other errors are fatal.

    A lost connection (ConnectionLost) and a hang (Hang) are raised, as by
    check.  The caller has to run all its setup statements again after
    reconnecting, as the new session has the original settings.
    """
    for attempt in range(1, SETUP_ATTEMPTS + 1):
        r = session.execute(sql, watchdog)
        if r.ok:
            return 'ok', r
        if r.sqlstate != '57014':
            raise Fatal('statement failed (%s): %s\n%s'
                        % (r.sqlstate, r.error, sql))
        if attempt < SETUP_ATTEMPTS:
            session.note('statement timeout on setup, retrying: %s'
                         % one_line(sql))
    return 'timeout', one_line('%s: %s' % (r.sqlstate, r.error))


def run_explain(session, setup, sql, watchdog):
    """
    Run the setup statements, and then the EXPLAIN planning a query (by
    run_statement, the caller has to restore the session after a crash or a
    hang).  When the backend is terminated because of a crash of another
    server process, the query did not fail, so reconnect and plan it again
    (at most ATTEMPTS times, then it's a crash).  A statement_timeout on a
    setup statement is retried and does not fail the worker (run_setup).
    When the connection is lost during the setup, reconnect and run all the
    setup statements again, as the new session has the original settings
    (e.g. lindp.enabled = off), at most ATTEMPTS times (then the worker
    fails).
    """
    attempt = 1
    lost = 1
    while True:
        try:
            for s in planning_setup(session, setup):
                status, r = run_setup(session, s, watchdog)
                if status != 'ok':
                    return status, r
        except ConnectionLost:
            if lost == ATTEMPTS:
                raise
            lost += 1
            session.reconnect()
            continue
        status, r = run_statement(session, sql, watchdog)
        if status != 'terminated':
            return status, r
        if attempt == ATTEMPTS:
            return 'crash', r
        attempt += 1
        session.note('the backend was terminated because of a crash of '
                     'another server process, planning the query again')
        session.reconnect()


def planner_sql(args, planner):
    """
    The statements selecting the planner.  With --geqo, GEQO is enabled for
    the standard case (with geqo_threshold = 2, for join problems of any
    size), and disabled for LinDP++, so that LinDP++ is not affected.
    """
    stmts = ['SET lindp.enabled = %s'
             % ('on' if planner == 'lindp' else 'off')]
    if args.geqo:
        stmts.append('SET geqo = %s' % ('off' if planner == 'lindp' else 'on'))
    return stmts


def explain_sql(query):
    return 'EXPLAIN (FORMAT JSON, SUMMARY ON)\n' + query.sql


def plan_query(session, query, planner, watchdog):
    """
    Plan the query with one of the planners, return the results.  After a
    crash or a hang, the caller has to restore the session (restore_session).
    """
    res = {'status': 'ok', 'cost': None, 'rows': None, 'ms': None,
           'error': ''}
    status, r = run_explain(session, planner_sql(session.args, planner),
                            explain_sql(query), watchdog)
    if status != 'ok':
        res['status'], res['error'] = status, r
        return res
    try:
        # the JSON is usually parsed by psycopg2 already
        plan = r.rows[0][0]
        explain = (json.loads(plan) if isinstance(plan, str) else plan)[0]
        res['cost'] = float(explain['Plan']['Total Cost'])
        res['rows'] = float(explain['Plan']['Plan Rows'])
        res['ms'] = float(explain['Planning Time'])
    except (ValueError, LookupError, TypeError) as e:
        res['status'] = 'error'
        res['error'] = one_line('unexpected EXPLAIN output (%s): %r'
                                % (e, r.rows))
    return res


def skipped_plan():
    """Result of the standard join search, skipped with --lindp-only."""
    return {'status': 'skipped', 'cost': None, 'rows': None, 'ms': None,
            'error': ''}


def join_problems(messages):
    """
    Sizes of the join problems planned by LinDP++ (e.g. "2+12"), from the
    DEBUG1 messages listing the linearizations (each join problem lists
    linearization 0).

    The iterative DP (see --idp) lists linearization 0 of each subtree
    LinDP++ replans, followed by a GOO-DP message with the number of
    relations of the subtree (a subtree replanned before counts as one) and
    the remaining budget, reduced by the square of that number.  So the
    subtrees of a join problem are those reducing the budget left by the
    previous one (the first one starts from the whole budget, more than any
    join problem leaves).  The subtrees are replanned until the whole join
    tree is, so the join problem has 1 + the sum of (relations - 1)
    relations, unless the budget runs out first (the size is unknown, "?").
    """
    problems = []       # sizes, or [size, remaining budget] (iterative DP)
    for line in messages.splitlines():
        m = re.search(r'LinDP\+\+ linearization 0 \(start \d+, cost '
                      r'[^)]*\):([\d ]*)$', line)
        if m:
            problems.append(len(m.group(1).split()))
            continue
        m = re.search(r'LinDP\+\+ GOO-DP: optimized subtree \d+ of (\d+) '
                      r'relations, .* remaining budget (-?\d+)$', line)
        if m is None:
            continue
        size, remaining = int(m.group(1)), int(m.group(2))
        if problems and isinstance(problems[-1], int):
            problems.pop()          # the subtree, not a join problem
        last = problems[-1] if problems else None
        if not isinstance(last, list) or last[1] - size * size != remaining:
            last = [1, None]
            problems.append(last)
        last[0] += size - 1
        last[1] = remaining
    return '+'.join(str(p) if isinstance(p, int) else
                    str(p[0]) if p[1] > 0 else '?'
                    for p in problems) or '0'


def verify_query(session, query, watchdog):
    """
    Sizes of the join problems planned by LinDP++ (see join_problems).
    """
    setup = planner_sql(session.args, 'lindp') + \
        ['SET client_min_messages = debug1']
    status, r = run_explain(session, setup, 'EXPLAIN\n' + query.sql,
                            watchdog)
    if status in ('crash', 'hang'):
        restore_session(session, status)
        return status               # reconnected, with the original settings
    problems = status if status != 'ok' else join_problems(r.messages)
    # restore client_min_messages, by run_setup (a statement_timeout left
    # over by the EXPLAIN cancels the SET), or by reconnecting (the new
    # session has the original settings)
    try:
        restored, _ = run_setup(session, 'SET client_min_messages = %s'
                                % session.min_messages, watchdog)
    except ConnectionLost:
        restored = 'crash'
    if restored != 'ok':
        session.reconnect()
    return problems


def fmt(value, decimals=2):
    if value is None:
        return ''
    if abs(value) >= 1e15:
        return '%.6e' % value
    return '%.*f' % (decimals, value)


def cost_ratio(std, lin):
    if std['status'] != 'ok' or lin['status'] != 'ok' or std['cost'] <= 0:
        return None
    return lin['cost'] / std['cost']


class Summary:
    def __init__(self, args, reproducers):
        self.args = args
        self.reproducers = reproducers  # Reproducers (or None)
        self.results = []           # (std, lin, join_problems)

    def add(self, std, lin, problems):
        self.results.append((std, lin, problems))

    def report(self):
        args = self.args
        # a copy, abandoned workers (see run_workers) may still add results
        res = list(self.results)
        out = ['lindp_bench: seed %d, %d relations%s, %d of %d queries '
               'planned' % (args.seed, args.relations,
                            ', %d workers' % args.workers
                            if args.workers > 1 else '',
                            len(res), args.queries * args.workers)]
        both = [(s, l) for s, l, _ in res
                if s['status'] == 'ok' and l['status'] == 'ok']
        if args.lindp_only:
            ms = [l['ms'] for _, l, _ in res if l['status'] == 'ok']
            out.append('  planned by lindp: %d' % len(ms))
            if ms:
                out.append('  planning time: lindp %.1f ms' % sum(ms))
        else:
            out.append('  planned by both: %d' % len(both))
        if both:
            cheaper = sum(1 for s, l in both if l['cost'] < s['cost'])
            equal = sum(1 for s, l in both if l['cost'] == s['cost'])
            out.append('  lindp cheaper: %d, equal: %d, more expensive: %d'
                       % (cheaper, equal, len(both) - cheaper - equal))
            ratios = sorted(cost_ratio(s, l) for s, l in both
                            if cost_ratio(s, l) is not None)
            if ratios:
                positive = [r for r in ratios if r > 0]
                gmean = math.exp(sum(math.log(r) for r in positive)
                                 / max(len(positive), 1))
                n = len(ratios)
                median = (ratios[(n - 1) // 2] + ratios[n // 2]) / 2
                out.append('  cost ratio (lindp/standard): geometric mean '
                           '%.4f, median %.4f, min %.4f, max %.4f'
                           % (gmean, median, ratios[0], ratios[-1]))
            out.append('  planning time: standard %.1f ms, lindp %.1f ms'
                       % (sum(s['ms'] for s, l in both),
                          sum(l['ms'] for s, l in both)))
        for i, planner in enumerate(PLANNERS):
            failures = {}
            for r in res:
                status = r[i]['status']
                if status not in ('ok', 'skipped'):
                    failures[status] = failures.get(status, 0) + 1
            if failures:
                out.append('  %s failures: %s' % (planner, ', '.join(
                    '%s %d' % (k, failures[k]) for k in sorted(failures))))
        if self.reproducers is not None and self.reproducers.files:
            files = self.reproducers.files
            out.append('  reproducers: %d (%s)'
                       % (len(files), files[0] if len(files) == 1
                          else '%s .. %s' % (files[0], files[-1])))
        if args.verify:
            verified = [p for _, _, p in res if p]
            single = sum(1 for p in verified if p == str(args.relations))
            out.append('  single join problem of %d relations: %d of %d '
                       'verified queries' % (args.relations, single,
                                             len(verified)))
        return '\n'.join(out)


def progress(session, msg):
    """Report the progress (unless quiet), and write it into the log."""
    if not session.args.quiet:
        log(msg)
    session.note(msg)


def comment_sql(schema, fingerprint):
    return "COMMENT ON SCHEMA %s IS '%s'" % (schema.name, fingerprint)


class Barrier:
    """
    A point the workers wait at until all of them arrive.  Unlike
    threading.Barrier (broken by a timeout), the waiting workers keep
    checking whether to stop (on Ctrl-C, or when another worker fails).
    """

    def __init__(self, parties):
        self.parties = parties
        self.arrived = 0
        self.lock = threading.Lock()
        self.done = threading.Event()

    def wait(self, session, msg=None):
        """Wait for the other workers, reporting msg if any did not arrive."""
        with self.lock:
            self.arrived += 1
            last = self.arrived == self.parties
        if last:
            self.done.set()
            return
        if msg is not None:
            progress(session, msg)
        while not self.done.wait(STOP_POLL):
            session.check_stop()


def prepare_schema(session, schema, setup, fingerprint, args, loaded):
    """
    Create the schema, unless it exists already (with the same data).

    With --workers, the workers create their schemas concurrently, but wait
    for each other (the loaded Barrier) after loading the data, before
    creating the indexes and vacuuming the tables.  VACUUM marks a page as
    all-visible only if its rows are visible to all the running transactions,
    so a transaction of another worker that started before the data were
    loaded (e.g. loading its own data) could make relallvisible, and so the
    costs, differ between runs.  After the barrier, all the transactions of
    the workers start after all the data were loaded.  The workers using an
    existing schema wait too.
    """
    label = 'worker %d: ' % session.worker if args.workers > 1 else ''
    comment = session.value("obj_description(oid, 'pg_namespace')",
                            "FROM pg_namespace WHERE nspname = '%s'"
                            % schema.name)
    if comment == fingerprint and not args.recreate:
        progress(session, '%susing existing schema %s' % (label, schema.name))
        session.note('statements creating the schema (not executed):\n\n'
                     + '\n'.join('%s;' % sql for sql in
                                 setup + [comment_sql(schema, fingerprint)]))
        loaded.wait(session)
        return
    if comment is not None:
        progress(session, '%sdropping schema %s' % (label, schema.name))
        session.check('DROP SCHEMA %s CASCADE' % schema.name)
    progress(session, '%screating schema %s (%d tables, %d rows)'
             % (label, schema.name, len(schema.tables),
                sum(t.rows for t in schema.tables)))
    rows = dict((t.name, t.rows) for t in schema.tables)
    session.check('SET statement_timeout = 0')
    session.check('SET client_min_messages = warning')
    loading = False
    for sql in setup:
        m = re.match(r'INSERT INTO (\w+)', sql)
        if m:
            name = m.group(1)
            progress(session, '%s  loading %s (%d rows)'
                     % (label, name, rows[name]))
            loading = True
        elif loading and not sql.startswith('SELECT setseed'):
            # (reached by all the workers creating a schema, schema_sql
            # always vacuums the tables after loading them)
            loaded.wait(session, '%s  waiting for the other workers to load '
                        'their data' % label)
            progress(session, '%s  creating indexes, vacuuming and analyzing'
                     % label)
            loading = False
        session.check(sql)
    session.check(comment_sql(schema, fingerprint))
    for sql in session.settings:
        session.check(sql)


def prepare_worker(args, session, ws, loaded):
    """Prepare the schema of a worker, and load the catalog caches."""
    prepare_schema(session, ws.schema, ws.setup, ws.fingerprint, args, loaded)
    session.warmup = warmup_sql(ws.schema)
    for sql in session.warmup:
        session.check(sql)


def description(args):
    queries = '%d queries' % args.queries
    if args.workers > 1:
        queries = '%d workers x %s' % (args.workers, queries)
    return 'seed %d, %d relations, %s%s%s%s%s%s%s%s' \
        % (args.seed, args.relations, queries,
           '' if args.full_joins else ', no FULL joins',
           '' if args.complex_clauses else ', no complex clauses',
           ', %s joins' % args.density if args.density else '',
           '' if args.semijoins else ', no semi joins',
           '' if args.antijoins else ', no anti joins',
           '' if args.correlated else ', no correlated IN',
           '' if args.composite else ', no composite IN')


def write_sql_schema(out, ws):
    """The statements creating the schema (dropping it first)."""
    out.write('DROP SCHEMA IF EXISTS %s CASCADE;\n' % ws.schema.name)
    for sql in ws.setup + [comment_sql(ws.schema, ws.fingerprint)]:
        out.write('%s;\n' % sql)
    out.write('\n')


def write_sql_settings(out, settings):
    """The statements loading lindp, and the settings."""
    out.write("LOAD 'lindp';\n")
    for sql in settings:
        out.write('%s;\n' % sql)
    out.write('\n')


def write_sql_header(out, args, schemas):
    """
    The statements creating the schemas (of all the workers), loading lindp,
    and the settings (with --workers, those of worker 1, and each query sets
    the search_path to the schema of its worker, see write_sql_query).
    """
    out.write('-- lindp_bench: %s\n\n' % description(args))
    for ws in schemas:
        if args.workers > 1:
            out.write('-- schema of worker %d\n' % ws.worker)
        write_sql_schema(out, ws)
    write_sql_settings(out, schemas[0].settings)
    out.flush()


def query_label(args, query):
    """The query number, and the worker (with --workers)."""
    if args.workers > 1:
        return 'worker %d, query %d' % (query.worker, query.num)
    return 'query %d' % query.num


def write_sql_query(out, args, query, schema):
    out.write('-- %s\n' % query_label(args, query))
    if args.workers > 1:
        out.write('SET search_path = %s;\n' % schema.name)
    out.write('%s;\n\n' % query.sql)
    out.flush()


class Reproducers:
    """
    Standalone SQL scripts reproducing the failed queries (with
    --generate-reproducers, and with --timeout-reproducers the queries that
    timed out too), in the current directory.  The scripts are named
    TIMESTAMP-SEQ.sql, with the start of the run (seconds since the epoch)
    and a sequential number, skipping existing files.
    """

    def __init__(self, args, schemas):
        self.args = args
        self.schemas = schemas      # WorkerSchema of each worker
        self.statuses = REPRODUCED  # statuses of the planners reproduced
        if args.timeout_reproducers:
            self.statuses += ('timeout',)
        self.timestamp = int(time.time())
        self.seq = 0
        self.files = []             # names of the scripts written
        self.last = {}              # worker => (query, script) of last script
        self.lock = threading.Lock()

    def create(self):
        """Create the next (empty) script, never overwriting a file."""
        while True:
            self.seq += 1
            name = '%d-%d.sql' % (self.timestamp, self.seq)
            try:
                open(name, 'x').close()
                return name
            except FileExistsError:
                pass

    def add(self, query, planner, res):
        """
        Write the script for a failure of the planner, creating the schema
        (of the worker of the query), setting the settings and planning the
        query with the planner (when both planners fail, the second one is
        added to the script of the first one).  Returns the name of the
        script.
        """
        ws = self.schemas[query.worker - 1]
        with self.lock:
            num, name = self.last.get(query.worker, (None, None))
            new = num != query.num
            if new:
                name = self.create()
                self.files.append(name)
                self.last[query.worker] = (query.num, name)
        with open(name, 'a') as out:
            if new:
                out.write('-- lindp_bench reproducer: %s (%s)\n'
                          '--\n'
                          '-- Creates the schema (dropping it first), loads '
                          'lindp, sets the benchmark\n'
                          '-- settings, and plans the query with each '
                          'planner that failed.\n\n'
                          % (query_label(self.args, query),
                             description(self.args)))
                write_sql_schema(out, ws)
                write_sql_settings(out, ws.settings)
            out.write('-- %s: %s (%s)\n' % (planner, res['status'],
                                            timestamp()))
            if res['error']:
                out.write('-- %s\n' % res['error'])
            for sql in planner_sql(self.args, planner) + [explain_sql(query)]:
                out.write('%s;\n' % sql)
            out.write('\n')
        return name


def progress_line(args, query, std, lin, reproducer=None):
    parts = []
    for name, r in (('standard', std), ('lindp', lin)):
        if r['status'] == 'skipped':
            continue
        if r['status'] == 'ok':
            parts.append('%s %s (%.1f ms)' % (name, fmt(r['cost']), r['ms']))
        else:
            parts.append('%s %s' % (name, r['status'].upper()))
    ratio = cost_ratio(std, lin)
    if ratio is not None:
        parts.append('ratio %.4f' % ratio)
    if reproducer is not None:
        parts.append('reproducer %s' % reproducer)
    return '%s/%d: %s' % (query_label(args, query), args.queries,
                          ', '.join(parts))


def run_queries(args, session, schema, writer, output, sqlfile, summary,
                reproducers):
    watchdog = 2 * args.timeout + 30 if args.timeout > 0 else None
    for num in range(1, args.queries + 1):
        query = generate_query(schema, args.seed, args.relations, num,
                               args.full_joins, args.complex_clauses,
                               args.density, args.semijoins, args.antijoins,
                               args.correlated, args.composite,
                               session.worker)
        if sqlfile is not None:
            with output_lock:
                write_sql_query(sqlfile, args, query, schema)
        session.note('%s/%d' % (query_label(args, query), args.queries))

        # alternate the order, so that neither planner benefits from caching
        res = {}
        reproducer = None
        for planner in (PLANNERS if num % 2 else PLANNERS[::-1]):
            if planner == 'standard' and args.lindp_only:
                res[planner] = skipped_plan()
                continue
            res[planner] = plan_query(session, query, planner, watchdog)
            # before reconnecting (in case the server does not restart)
            if (reproducers is not None
                    and res[planner]['status'] in reproducers.statuses):
                reproducer = reproducers.add(query, planner, res[planner])
            restore_session(session, res[planner]['status'])
        std, lin = res['standard'], res['lindp']

        problems = ''
        if args.verify and lin['status'] == 'ok':
            problems = verify_query(session, query, watchdog)

        ratio = cost_ratio(std, lin)
        row = {
            'seed': args.seed, 'relations': args.relations,
            'worker': session.worker, 'query': num,
            'standard_status': std['status'],
            'standard_cost': fmt(std['cost']),
            'standard_rows': fmt(std['rows'], 0),
            'standard_planning_ms': fmt(std['ms'], 3),
            'lindp_status': lin['status'],
            'lindp_cost': fmt(lin['cost']),
            'lindp_rows': fmt(lin['rows'], 0),
            'lindp_planning_ms': fmt(lin['ms'], 3),
            'cost_ratio': '' if ratio is None else '%.6f' % ratio,
            'join_problems': problems,
            'standard_error': std['error'],
            'lindp_error': lin['error'],
        }
        row.update(query.features)
        with output_lock:
            writer.writerow(row)
            output.flush()
            summary.add(std, lin, problems)
        progress(session, progress_line(args, query, std, lin, reproducer))


def write_log_header(slog, args, ws):
    slog.write('-- lindp_bench: %s\n'
               '-- command: %s\n'
               '-- started %s\n'
               % (description(args), args.command, timestamp()))
    if args.workers > 1:
        slog.write('-- worker %d of %d, schema %s\n'
                   % (ws.worker, args.workers, ws.schema.name))
    slog.write('--\n'
               '-- The statements executed by lindp_bench, each with the '
               'time and backend\n'
               '-- PID, the result and the server messages.\n')


def worker_log(args, worker):
    """The --log file of a worker (worker 1 uses the file itself)."""
    return args.log if worker == 1 else '%s.%d' % (args.log, worker)


# the exceptions failing the run (or a worker), see failure_message
FAILURES = (ConnectionLost, Hang, Fatal, OSError)


def failure_message(e):
    if isinstance(e, ConnectionLost):
        return 'connection lost: %s' % crash_message(e.messages)
    if isinstance(e, Hang):
        return 'no response from the server'
    return str(e)


def run_workers(args, sessions, schemas, task):
    """
    Run task(session, ws) for each session and the WorkerSchema of its
    worker.  Without --workers, the task runs in the main thread (and the
    failures are raised).  With --workers, each worker runs it in a separate
    thread (all started at once).  When a worker fails, the other workers
    are stopped, and the failure of the first failed worker is returned
    (None if all the workers finished).  When interrupted, the workers are
    stopped (and abandoned when interrupted again), and the KeyboardInterrupt
    is raised again.
    """
    if args.workers == 1:
        task(sessions[0], schemas[0])
        return None

    stop = threading.Event()
    failures = []                   # (worker, message), in order of failure
    errors = []                     # unexpected exceptions of the workers

    def work(session, ws):
        try:
            task(session, ws)
        except KeyboardInterrupt:
            pass                    # stopped
        except FAILURES as e:
            msg = failure_message(e)
            with output_lock:
                failures.append((session.worker, msg))
            session.note('lindp_bench: worker %d: %s' % (session.worker, msg))
            stop.set()
        except BaseException as e:
            errors.append(e)
            stop.set()

    threads = []
    for s, ws in zip(sessions, schemas):
        s.stop = stop
        t = threading.Thread(target=work, args=(s, ws),
                             name='worker %d' % s.worker, daemon=True)
        threads.append(t)
        t.start()
    try:
        for t in threads:
            while t.is_alive():
                t.join(0.5)
    except KeyboardInterrupt:
        stop.set()
        log('lindp_bench: stopping the workers (interrupt again to exit '
            'immediately)')
        try:
            for t in threads:
                while t.is_alive():
                    t.join(0.5)
        except KeyboardInterrupt:
            for s, t in zip(sessions, threads):
                s.abandoned = t.is_alive()
        raise
    if errors:
        raise errors[0]
    if failures:
        return 'worker %d: %s' % failures[0]
    return None


def run(args, schemas):
    output_name = args.output
    sqlfile = None
    output = None
    sessions = [Session(args, ws.settings, ws.worker) for ws in schemas]
    session = sessions[0]
    reproducers = None
    if args.generate_reproducers:
        reproducers = Reproducers(args, schemas)
    summary = Summary(args, reproducers)
    failure = None
    interrupted = False
    try:
        if args.log is not None:
            for s, ws in zip(sessions, schemas):
                name = worker_log(args, s.worker)
                s.log = StatementLog(sys.stdout if name == '-'
                                     else open(name, 'w'))
                write_log_header(s.log, args, ws)
        if args.sql is not None:
            sqlfile = sys.stdout if args.sql == '-' else open(args.sql, 'w')
            write_sql_header(sqlfile, args, schemas)
        for s in sessions:
            s.connect()
        # create the schemas (concurrently with --workers), before planning
        # any queries
        loaded = Barrier(args.workers)
        failure = run_workers(
            args, sessions, schemas,
            lambda s, ws: prepare_worker(args, s, ws, loaded))

        if failure is None:
            if output_name == '-':
                output = sys.stdout
            else:
                output = open(output_name, 'w', newline='')
            writer = csv.DictWriter(output, CSV_FIELDS, lineterminator='\n')
            writer.writeheader()
            output.flush()
            failure = run_workers(
                args, sessions, schemas,
                lambda s, ws: run_queries(args, s, ws.schema, writer, output,
                                          sqlfile, summary, reproducers))
    except KeyboardInterrupt:
        interrupted = True
        failure = 'interrupted'
    except FAILURES as e:
        failure = failure_message(e)

    if summary.results or (reproducers is not None and reproducers.files):
        report = summary.report()
        log(report)
        session.note(report)
    if output is not None and output is not sys.stdout:
        output.close()
        progress(session, 'results written to %s' % output_name)
    if sqlfile is not None and sqlfile is not sys.stdout:
        sqlfile.close()

    if failure is None and args.drop:
        for s, ws in zip(sessions, schemas):
            try:
                # by run_setup, as a statement_timeout left over by the last
                # EXPLAIN of the worker cancels the next statement
                status, error = run_setup(s, 'SET statement_timeout = 0',
                                          None)
                if status != 'ok':
                    raise Fatal(error)
                s.check('DROP SCHEMA %s CASCADE' % ws.schema.name)
                progress(s, 'dropped schema %s' % ws.schema.name)
            except (ConnectionLost, Hang, Fatal) as e:
                failure = 'could not drop schema %s: %s' % (ws.schema.name,
                                                            e)
                break

    # the abandoned workers may still use their sessions (and logs)
    for s in sessions:
        if not s.abandoned:
            s.close()
    if failure is not None:
        log('lindp_bench: %s' % failure)
        session.note('lindp_bench: %s' % failure)
    for s in sessions:
        if s.log is not None and not s.abandoned:
            s.log.close()
            if failure is None and s.log.error is not None:
                failure = s.log.error
                log('lindp_bench: %s' % failure)
    if failure is not None:
        return 130 if interrupted else 1
    return 0


def int_arg(minimum):
    def parse(s):
        try:
            value = int(s)
        except ValueError:
            raise argparse.ArgumentTypeError('invalid integer value: "%s"' % s)
        if value < minimum:
            raise argparse.ArgumentTypeError('must be at least %d' % minimum)
        return value
    return parse


def setting_arg(s):
    name, sep, value = s.partition('=')
    name = name.strip()
    if not sep or not re.match(r'^[A-Za-z_][A-Za-z0-9_.]*$', name):
        raise argparse.ArgumentTypeError('invalid setting "%s" (expected '
                                         'NAME=VALUE)' % s)
    return name, value


def parse_args(argv):
    p = argparse.ArgumentParser(
        prog='lindp_bench.py', add_help=False,
        description='Join search benchmark, comparing the costs of plans '
        'produced by LinDP++ (contrib/lindp) and by standard_join_search for '
        'random queries on a random schema.  The schema, the data and the '
        'queries are determined by the seed and the number of relations.')
    p.add_argument('seed', type=int_arg(0),
                   help='seed for the random number generator')
    p.add_argument('relations', type=int_arg(2),
                   help='number of relations joined by each query')
    p.add_argument('queries', type=int_arg(1),
                   help='number of queries (planned by each worker, see '
                   '--workers)')

    g = p.add_argument_group('connection options')
    g.add_argument('-h', '--host', help='database server host or socket '
                   'directory')
    g.add_argument('-p', '--port', help='database server port')
    g.add_argument('-U', '--username', help='database user name')
    g.add_argument('-d', '--dbname', help='database name, or a connection '
                   'string')

    g = p.add_argument_group('options')
    g.add_argument('-o', '--output', metavar='FILE',
                   help='CSV file for the results, "-" for stdout (default: '
                   'lindp_bench_SEED_RELATIONS_QUERIES.csv)')
    g.add_argument('--sql', metavar='FILE',
                   help='write the SQL script (schema, settings, queries) '
                   'into the file, "-" for stdout')
    g.add_argument('--log', metavar='FILE',
                   help='write all the statements executed (schema, '
                   'settings, queries) into the file, with timestamps, '
                   'results and server messages, "-" for stdout (with '
                   '--workers, the statements of worker W > 1 are written '
                   'into FILE.W)')
    g.add_argument('--generate-reproducers', action='store_true',
                   help='write a standalone SQL script reproducing each '
                   'failed query (error, crash or hang) into '
                   'TIMESTAMP-SEQ.sql in the current directory')
    g.add_argument('--timeout-reproducers', action='store_true',
                   help='write the reproducers for the queries that time out '
                   'too (implies --generate-reproducers)')
    g.add_argument('--dry-run', action='store_true',
                   help='only write the SQL script (to the --sql file or '
                   'stdout), without connecting to the database')
    g.add_argument('--no-full-joins', dest='full_joins', action='store_false',
                   help='do not generate FULL joins (each FULL join splits '
                   'the query into multiple join problems)')
    g.add_argument('--no-complex-clauses', dest='complex_clauses',
                   action='store_false',
                   help='do not generate complex join clauses, referencing '
                   'more than two relations (e.g. t1.a + t2.b = t3.c)')
    g.add_argument('--no-semijoin', dest='semijoins', action='store_false',
                   help='do not generate semi joins (EXISTS and IN '
                   'sublinks are NOT EXISTS and NOT IN instead)')
    g.add_argument('--no-antijoin', dest='antijoins', action='store_false',
                   help='do not generate anti joins (NOT EXISTS and NOT IN '
                   'sublinks are EXISTS and IN instead, and no outer joins '
                   'are reduced to anti joins by IS NULL)')
    g.add_argument('--no-correlated', dest='correlated',
                   action='store_false',
                   help='do not generate correlated IN and ANY sublinks '
                   '(only the compared expressions reference the relations '
                   'outside the subquery)')
    g.add_argument('--no-composite', dest='composite', action='store_false',
                   help='do not generate composite IN and ANY sublinks '
                   '(compare a single expression, not (a.x, b.y) IN ...)')
    m = g.add_mutually_exclusive_group()
    m.add_argument('--sparse', dest='density', action='store_const',
                   const='sparse',
                   help='generate only sparse joins, each relation joined to '
                   'a few other relations (default: both sparse and dense)')
    m.add_argument('--dense', dest='density', action='store_const',
                   const='dense',
                   help='generate only dense joins, each relation joined to '
                   'many other relations (close to a clique)')
    g.add_argument('--lindp-only', action='store_true',
                   help='plan the queries only with LinDP++, skipping the '
                   'standard join search (e.g. for join problems too large '
                   'for it)')
    g.add_argument('--geqo', action='store_true',
                   help='plan the queries with GEQO instead of the standard '
                   'join search (for join problems of any size), cannot be '
                   'used with --lindp-only')
    g.add_argument('--workers', type=int_arg(1), default=1, metavar='N',
                   help='number of workers planning queries in parallel, '
                   'each with its own connection and schema, and planning '
                   'QUERIES different queries (default: 1)')
    g.add_argument('--timeout', type=int_arg(0), default=60, metavar='SECS',
                   help='statement_timeout for planning a query, 0 disables '
                   'it (default: 60)')
    g.add_argument('--seeds', type=int_arg(0), metavar='N',
                   help='set lindp.seeds, the number of linearizations '
                   'LinDP++ builds plans for, 0 for all (default: left '
                   'unchanged)')
    g.add_argument('--idp', type=int_arg(2), metavar='N',
                   help='set lindp.idp = on and lindp.max_relations = N, to '
                   'plan the join problems of more than N relations by the '
                   'iterative DP (default: left unchanged)')
    g.add_argument('--set', type=setting_arg, action='append', default=[],
                   metavar='NAME=VALUE',
                   help='set a configuration parameter (after the benchmark '
                   'settings), may be repeated')
    g.add_argument('--verify', action='store_true',
                   help='plan each query once more with LinDP++ to check the '
                   'join problem sizes (from DEBUG1 messages)')
    g.add_argument('--min-rows', type=int_arg(1), default=1, metavar='N',
                   help='minimum number of rows in a table (default: 1)')
    g.add_argument('--max-rows', type=int_arg(1), default=1000000,
                   metavar='N',
                   help='maximum number of rows in a table (default: 1000000)')
    g.add_argument('--recreate', action='store_true',
                   help='recreate the schema (of each worker) even if it '
                   'exists already')
    g.add_argument('--drop', action='store_true',
                   help='drop the schema (of each worker) at the end')
    g.add_argument('-q', '--quiet', action='store_true',
                   help='do not print the progress')
    g.add_argument('-?', '--help', action='help',
                   help='show this help, then exit')

    args = p.parse_args(argv)
    args.command = ' '.join(shlex.quote(a) for a in
                            [p.prog] + (sys.argv[1:] if argv is None
                                        else list(argv)))
    if args.min_rows > args.max_rows:
        p.error('--min-rows must not exceed --max-rows')
    if args.geqo and args.lindp_only:
        p.error('--geqo cannot be used with --lindp-only')
    if args.dry_run:
        if args.log is not None:
            p.error('--log cannot be used with --dry-run (use --sql)')
        if args.generate_reproducers:
            p.error('--generate-reproducers cannot be used with --dry-run')
        if args.timeout_reproducers:
            p.error('--timeout-reproducers cannot be used with --dry-run')
        return args

    if args.timeout_reproducers:
        args.generate_reproducers = True

    if args.output is None:
        args.output = 'lindp_bench_%d_%d_%d.csv' % (args.seed, args.relations,
                                                    args.queries)
    if args.log == '-' and args.workers > 1:
        p.error('--log cannot be written to stdout with --workers (each '
                'worker writes its own log)')
    files = [(opt, name) for opt, name in (('--output', args.output),
                                           ('--sql', args.sql),
                                           ('--log', args.log))
             if name is not None]
    if args.log is not None:
        files += [('--log (worker %d)' % worker, worker_log(args, worker))
                  for worker in range(2, args.workers + 1)]
    if sum(1 for _, name in files if name == '-') > 1:
        p.error('only one of --output, --sql and --log can be written to '
                'stdout')
    paths = {}
    for opt, name in files:
        if name != '-':
            path = os.path.realpath(name)
            if path in paths:
                p.error('%s and %s cannot be the same file (%s)'
                        % (paths[path], opt, name))
            paths[path] = opt
    return args


def main(argv=None):
    args = parse_args(argv)
    if psycopg2 is None and not args.dry_run:
        log('lindp_bench: the psycopg2 module is required (only --dry-run '
            'works without it)')
        return 1
    schemas = [WorkerSchema(args, worker)
               for worker in range(1, args.workers + 1)]

    if not args.dry_run:
        return run(args, schemas)

    out = sys.stdout if args.sql in (None, '-') else open(args.sql, 'w')
    write_sql_header(out, args, schemas)
    for ws in schemas:
        for num in range(1, args.queries + 1):
            write_sql_query(out, args, generate_query(
                ws.schema, args.seed, args.relations, num, args.full_joins,
                args.complex_clauses, args.density, args.semijoins,
                args.antijoins, args.correlated, args.composite, ws.worker),
                ws.schema)
    if out is not sys.stdout:
        out.close()
    return 0


if __name__ == '__main__':
    sys.exit(main())
