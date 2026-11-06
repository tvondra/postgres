-- Self-join elimination (SJE) can take a long time, and without
-- CHECK_FOR_INTERRUPTS() it can't be cancelled.
--
-- The query joins N aliases of the same table, each on the primary key to
-- the first alias:
--
--   SELECT count(*) FROM sje t1, sje t2, ..., sje tN
--    WHERE t1.id = t2.id AND t1.id = t3.id AND ... AND t1.id = tN.id
--
-- SJE removes the N-1 redundant aliases one by one.  Each removal renames
-- the removed alias to the kept one in the whole query, and then
-- fixup_selfjoin_quals() looks for duplicates among the quals mentioning the
-- kept alias with list_member().  In a star like this all the remaining quals
-- mention the kept alias, so each removal is O(N^2) and SJE as a whole is
-- O(N^3).  Without a CHECK_FOR_INTERRUPTS() in SJE, statement_timeout,
-- pg_cancel_backend() and Ctrl-C only take effect once SJE is done.
--
-- Planning time (and memory, per EXPLAIN (MEMORY)) on master:
--
--      N    -O2        -O0 + cassert    memory
--    500    0.55 s                       15 MB
--   1000    4.2 s      9.7 s             81 MB
--   1500   14 s                         261 MB
--
-- With statement_timeout = '1s', the -O2 build without the
-- CHECK_FOR_INTERRUPTS() cancels the query only after 4.3 s (N = 1000) or
-- 14.2 s (N = 1500).  With a CHECK_FOR_INTERRUPTS() for each pair of
-- relations SJE looks at, it cancels after 1.0 s.
--
-- PostgreSQL 18 plans this query faster (1.2 s and 4.1 s), but it doesn't
-- check for interrupts in SJE either (cancels after 1.1 s and 3.75 s).
--
-- Run as: psql -X -f reproducers/sje.sql
--         (or with -v N=1500 to change the size)

\if :{?N}
\else
\set N 1000
\endif

DROP TABLE IF EXISTS sje;
CREATE TABLE sje (id int PRIMARY KEY, a int);

SELECT format('EXPLAIN (COSTS OFF, SUMMARY) SELECT count(*) FROM %s WHERE %s',
              string_agg(format('sje t%s', i), ', '),
              string_agg(format('t1.id = t%s.id', i), ' AND ')
                FILTER (WHERE i > 1)) AS query
  FROM generate_series(1, :N) i \gset

\timing on

-- How long does planning take?
:query;

-- statement_timeout should cancel the query after 1 second, but without
-- CHECK_FOR_INTERRUPTS() in SJE the cancel only happens once SJE is done,
-- i.e. after nearly the full planning time above.
SET statement_timeout = '1s';
:query;
RESET statement_timeout;
