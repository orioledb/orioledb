CREATE SCHEMA multi_insert;
SET SESSION search_path = 'multi_insert';
CREATE EXTENSION IF NOT EXISTS orioledb;
\getenv abs_builddir PG_ABS_BUILDDIR

CREATE FUNCTION generate_string(seed integer, length integer) RETURNS text
    AS $$
        SELECT substr(string_agg(
                          substr(encode(sha256(seed::text::bytea || '_' || i::text::bytea), 'hex'), 1, 21),
                      ''), 1, length)
          FROM generate_series(1, (length + 20) / 21) i; $$
LANGUAGE SQL IMMUTABLE;

-- The batched same-leaf primary insert path must not change visible
-- results regardless of the debug GUC.  Each scenario runs both with
-- the batched path enabled and disabled so a mishap in either branch
-- would show up as a row-count or ordering diff.

CREATE TABLE t_ord (
    id   bigint PRIMARY KEY,
    val  int,
    grp  int
) USING orioledb;
CREATE INDEX t_ord_val_idx ON t_ord(val);
CREATE INDEX t_ord_grp_idx ON t_ord(grp);

-- A) Ordered insert: the hot path.  Run with batched on then off.
SET orioledb.debug_disable_multi_insert = false;
INSERT INTO t_ord SELECT i, i * 7, i % 50 FROM generate_series(1, 2000) i;

SET orioledb.debug_disable_multi_insert = true;
INSERT INTO t_ord SELECT i, i * 7, i % 50 FROM generate_series(2001, 4000) i;

SELECT count(*), min(id), max(id), sum(val) FROM t_ord;
SELECT count(*) FROM t_ord WHERE val BETWEEN 700 AND 1400;
SELECT count(*) FROM t_ord WHERE grp = 7;

-- B) Out-of-order insertion: hikey checks must fall back cleanly.
TRUNCATE t_ord;
SET orioledb.debug_disable_multi_insert = false;
INSERT INTO t_ord
SELECT i, i * 3, i % 13
FROM   generate_series(1, 1000) i
ORDER BY md5(i::text);

SELECT count(*) FROM t_ord;
SELECT count(*) FROM t_ord WHERE val < 1500;

-- C) Unique violation still fires under the optimisation.
SET orioledb.debug_disable_multi_insert = false;
DO $$
BEGIN
    INSERT INTO t_ord VALUES (1, 99, 99);
    RAISE EXCEPTION 'duplicate accepted';
EXCEPTION WHEN unique_violation THEN
    NULL;
END$$;

-- D) Reverse-order insert: every row crosses the leaf hikey so the
-- batched helper must bail and refind_page each time.
CREATE TABLE t_rev (id bigint PRIMARY KEY, val int) USING orioledb;
INSERT INTO t_rev
SELECT i, i FROM generate_series(500, 1, -1) i;
SELECT count(*), min(id), max(id) FROM t_rev;

-- E) Unsorted COPY into explicit-PK table spanning multiple leaves.
-- This is the regression-tested case: probe must detect BeforeLeaf and
-- bail to re-find for the out-of-order key, otherwise a row would be
-- inserted onto a leaf whose lokey is greater than the row's key,
-- breaking the B-tree downlink invariant.
CREATE TABLE t_copy_unsorted (id integer PRIMARY KEY, val int) USING orioledb;
-- Build a multi-leaf tree (about ~80 rows per leaf with the default settings).
INSERT INTO t_copy_unsorted SELECT i * 10, i FROM generate_series(1, 2000) i;
SET orioledb.debug_disable_multi_insert = false;
COPY t_copy_unsorted FROM stdin;
9999	1
1	2
15555	3
3	4
12345	5
7	6
\.
SELECT count(*) FROM t_copy_unsorted;
-- Each freshly-COPYed row must be reachable via the PK index.
SELECT id FROM t_copy_unsorted WHERE id IN (1, 3, 7, 9999, 12345, 15555)
  ORDER BY id;
-- B-tree integrity: a corrupted downlink would make this fail.
SELECT orioledb_tbl_check('t_copy_unsorted'::regclass);

-- F) Larger unsorted COPY via temp file.
-- Builds a multi-leaf tree first, then COPYs an interleaving set of
-- keys in reverse order to keep the monotonicity-fallback path exercised
-- across multiple leaves.
CREATE TABLE t_copy_reverse (id integer PRIMARY KEY, val int) USING orioledb;
INSERT INTO t_copy_reverse SELECT i * 10, i FROM generate_series(1, 5000) i;
\set copyfile :abs_builddir '/results/copy_reverse.data'
COPY (SELECT 50001 + i, i FROM generate_series(999, 1, -2) i) TO :'copyfile';
SET orioledb.debug_disable_multi_insert = false;
COPY t_copy_reverse FROM :'copyfile';
SELECT count(*) FROM t_copy_reverse;
SELECT orioledb_tbl_check('t_copy_reverse'::regclass);

-- G) In-batch duplicate against existing row: must still surface a
-- unique violation when the conflict is the first probed.
CREATE TABLE t_dup_existing (id int PRIMARY KEY, v int) USING orioledb;
INSERT INTO t_dup_existing VALUES (5, 100);
SET orioledb.debug_disable_multi_insert = false;
DO $$
BEGIN
    INSERT INTO t_dup_existing VALUES (5, 200), (6, 300);
    RAISE EXCEPTION 'duplicate accepted';
EXCEPTION WHEN unique_violation THEN
    NULL;
END$$;
SELECT count(*) FROM t_dup_existing;
SELECT orioledb_tbl_check('t_dup_existing'::regclass);

-- H) Self-created table COPYed in the same transaction.  desc->createOxid
-- equals the inserting oxid so o_btree_modify_internal's "needsUndo = false"
-- shortcut fires.  The multi-insert helper mirrors that and the post-undo
-- callback receives WaitingSkUndoLoc instead of a real undo loc.
\set copyfile :abs_builddir '/results/selfcreated.data'
COPY (SELECT i, i * 3 FROM generate_series(1, 500) i) TO :'copyfile';
BEGIN;
CREATE TABLE t_selfcreated (id integer PRIMARY KEY, val int) USING orioledb;
CREATE INDEX ON t_selfcreated (val);
SET LOCAL orioledb.debug_disable_multi_insert = false;
COPY t_selfcreated FROM :'copyfile';
SELECT count(*) FROM t_selfcreated;
SELECT count(*) FROM t_selfcreated WHERE val BETWEEN 100 AND 300;
COMMIT;
SELECT orioledb_tbl_check('t_selfcreated'::regclass);

-- I) COPY of TOAST-eligible long values.  Phase 1 calls tts_orioledb_toast
-- to decide what to toast; Phase 3 calls o_toast_insert_values to write
-- the toast btree entries.  Verify both ends survive a multi-row COPY.
CREATE TABLE t_toast (id integer PRIMARY KEY, body text) USING orioledb;
\set copyfile :abs_builddir '/results/toast.data'
COPY (SELECT i, repeat('X', 6000) FROM generate_series(1, 200) i) TO :'copyfile';
SET orioledb.debug_disable_multi_insert = false;
COPY t_toast FROM :'copyfile';
SELECT count(*), min(length(body)), max(length(body)) FROM t_toast;
-- Verify TOASTed values round-trip intact for a sample of rows.
SELECT id, length(body) FROM t_toast WHERE id IN (1, 100, 200) ORDER BY id;
SELECT orioledb_tbl_check('t_toast'::regclass);

-- J) CTID-PK (no explicit PK) multi-leaf COPY.  Exercises the prefix
-- contract on monotone CTID keys at scale: Phase 1's btree_ctid_get_and_inc
-- assigns each row a monotone TID; the helper should drain runs cleanly,
-- crossing leaf hikeys via HikeyCrossed -> refind.
CREATE TABLE t_ctid_pk (val int, grp int) USING orioledb;
CREATE INDEX ON t_ctid_pk (val);
\set copyfile :abs_builddir '/results/ctid_pk.data'
COPY (SELECT i, i % 47 FROM generate_series(1, 5000) i) TO :'copyfile';
SET orioledb.debug_disable_multi_insert = false;
COPY t_ctid_pk FROM :'copyfile';
SELECT count(*), min(val), max(val) FROM t_ctid_pk;
SELECT count(*) FROM t_ctid_pk WHERE val BETWEEN 1000 AND 2000;
SELECT orioledb_tbl_check('t_ctid_pk'::regclass);

-- K) Multi-column TOAST per row: several TOAST columns in one row emit N
-- jobs sharing the same pk_tuple but distinct attn.  Phase 2's sort
-- interleaves (pk, attn, chunknum) and must produce ascending TOAST keys.
CREATE TABLE t_toast_multi (
    id  integer PRIMARY KEY,
    a   text GENERATED ALWAYS AS (generate_string(id * 3, 3000)) STORED,
    b   text GENERATED ALWAYS AS (generate_string(id * 3 + 1, 4000)) STORED,
    c   text GENERATED ALWAYS AS (generate_string(id * 3 + 2, 5000)) STORED
) USING orioledb;
\set copyfile :abs_builddir '/results/toast_multi.data'
COPY (SELECT i FROM generate_series(1, 100) i) TO :'copyfile';
SET orioledb.debug_disable_multi_insert = false;
COPY t_toast_multi (id) FROM :'copyfile';
SELECT count(*),
       sum(length(a)) AS len_a,
       sum(length(b)) AS len_b,
       sum(length(c)) AS len_c
  FROM t_toast_multi;
SELECT id, length(a), length(b), length(c)
  FROM t_toast_multi WHERE id IN (1, 50, 100) ORDER BY id;
SELECT orioledb_tbl_check('t_toast_multi'::regclass);

-- L) Mixed TOAST value sizes in one COPY: the sub-batch packer greedily
-- accumulates up to O_TOAST_MULTI_MAX_CHUNKS (128) chunks per
-- sub-batch and cuts at the boundary.  Alternating small and larger
-- bodies exercises uneven packing.
CREATE TABLE t_toast_mix (
    id integer PRIMARY KEY,
    body text GENERATED ALWAYS AS
        (generate_string(id, CASE WHEN id % 3 = 0 THEN 12000 ELSE 3000 END)) STORED
) USING orioledb;
\set copyfile :abs_builddir '/results/toast_mix.data'
COPY (SELECT i FROM generate_series(1, 200) i) TO :'copyfile';
SET orioledb.debug_disable_multi_insert = false;
COPY t_toast_mix (id) FROM :'copyfile';
SELECT count(*),
       sum(CASE WHEN length(body) > 6000 THEN 1 ELSE 0 END) AS big,
       sum(CASE WHEN length(body) <= 6000 THEN 1 ELSE 0 END) AS small
  FROM t_toast_mix;
SELECT orioledb_tbl_check('t_toast_mix'::regclass);

-- M) A huge TOAST value in a multi-row batch must span multiple sub-batches
-- between smaller neighbours.
CREATE TABLE t_toast_huge (
    id integer PRIMARY KEY,
    body text GENERATED ALWAYS AS
        (CASE WHEN id = 2 THEN generate_string(id, 300000) ELSE 'tiny' END) STORED
) USING orioledb;
\set copyfile :abs_builddir '/results/toast_huge.data'
COPY (SELECT i FROM generate_series(1, 3) i) TO :'copyfile';
SET orioledb.debug_disable_multi_insert = false;
COPY t_toast_huge (id) FROM :'copyfile';
SELECT id, length(body) FROM t_toast_huge ORDER BY id;
SELECT orioledb_tbl_check('t_toast_huge'::regclass);

-- N) Unsorted-PK COPY into a TOAST-having table: the primary phase sorts
-- explicitly, and the TOAST phase re-sorts by (pk, attn, chunknum).  A
-- multi-leaf toast btree makes the drain hit multiple leaves.
CREATE TABLE t_toast_unsorted (
    id integer PRIMARY KEY,
    body text GENERATED ALWAYS AS (generate_string(id, 6000)) STORED
) USING orioledb;
INSERT INTO t_toast_unsorted (id) SELECT i * 10 FROM generate_series(1, 200) i;
SET orioledb.debug_disable_multi_insert = false;
COPY t_toast_unsorted (id) FROM stdin;
9999
1
7777
3
5555
5
\.
SELECT count(*) FROM t_toast_unsorted;
SELECT id, length(body) FROM t_toast_unsorted
  WHERE id IN (1, 3, 5, 5555, 7777, 9999) ORDER BY id;
SELECT orioledb_tbl_check('t_toast_unsorted'::regclass);

-- O) TOAST multi-insert parity: the batched o_toast_multi_insert_values
-- path must produce identical rows to the per-slot o_toast_insert_values
-- fallback.
CREATE TABLE t_toast_par_a (
    id integer PRIMARY KEY,
    body text GENERATED ALWAYS AS (generate_string(id, 4000)) STORED
) USING orioledb;
CREATE TABLE t_toast_par_b (
    id integer PRIMARY KEY,
    body text GENERATED ALWAYS AS (generate_string(id, 4000)) STORED
) USING orioledb;
\set copyfile :abs_builddir '/results/toast_par.data'
COPY (SELECT i FROM generate_series(1, 300) i) TO :'copyfile';
SET orioledb.debug_disable_multi_insert = false;
SET orioledb.debug_disable_toast_multi_insert = false;
COPY t_toast_par_a (id) FROM :'copyfile';
SET orioledb.debug_disable_toast_multi_insert = true;
COPY t_toast_par_b (id) FROM :'copyfile';
SET orioledb.debug_disable_toast_multi_insert = false;
SELECT (SELECT count(*) FROM t_toast_par_a)
     = (SELECT count(*) FROM t_toast_par_b) AS same_count,
       (SELECT md5(string_agg(body, '' ORDER BY id)) FROM t_toast_par_a)
     = (SELECT md5(string_agg(body, '' ORDER BY id)) FROM t_toast_par_b) AS same_md5;
SELECT orioledb_tbl_check('t_toast_par_a'::regclass);
SELECT orioledb_tbl_check('t_toast_par_b'::regclass);

-- P) CTID-PK + TOAST: primaryIsCtid = true, bridging = false, so
-- o_toast_multi_insert_values computes ctid_off = 1.
CREATE TABLE t_toast_ctid (
    val int,
    body text GENERATED ALWAYS AS (generate_string(val, 6000)) STORED
) USING orioledb;
\set copyfile :abs_builddir '/results/toast_ctid.data'
COPY (SELECT i FROM generate_series(1, 150) i) TO :'copyfile';
SET orioledb.debug_disable_multi_insert = false;
COPY t_toast_ctid (val) FROM :'copyfile';
SELECT count(*), min(val), max(val), min(length(body)), max(length(body))
  FROM t_toast_ctid;
SELECT val, length(body) FROM t_toast_ctid
  WHERE val IN (1, 75, 150) ORDER BY val;
SELECT orioledb_tbl_check('t_toast_ctid'::regclass);

-- Q) Bridge index + TOAST: a non-btree secondary index (BRIN) makes the
-- primary bridging, adding one to ctid_off in the multi-toast helper.
CREATE TABLE t_toast_bridge (
    id integer PRIMARY KEY,
    body text GENERATED ALWAYS AS (generate_string(id, 6000)) STORED
) USING orioledb;
CREATE INDEX ON t_toast_bridge USING brin(id);
\set copyfile :abs_builddir '/results/toast_bridge.data'
COPY (SELECT i FROM generate_series(1, 150) i) TO :'copyfile';
SET orioledb.debug_disable_multi_insert = false;
COPY t_toast_bridge (id) FROM :'copyfile';
SELECT count(*), min(id), max(id), min(length(body)), max(length(body))
  FROM t_toast_bridge;
SELECT id, length(body) FROM t_toast_bridge
  WHERE id IN (1, 75, 150) ORDER BY id;
SELECT orioledb_tbl_check('t_toast_bridge'::regclass);

-- R) Independent GUC test: all four combinations of the two GUCs must
-- produce identical data on a TOAST table.
CREATE TABLE t_indep_both (
    id integer PRIMARY KEY,
    body text GENERATED ALWAYS AS (generate_string(id, 6000)) STORED
) USING orioledb;
CREATE TABLE t_indep_pk (
    id integer PRIMARY KEY,
    body text GENERATED ALWAYS AS (generate_string(id, 6000)) STORED
) USING orioledb;
CREATE TABLE t_indep_toast (
    id integer PRIMARY KEY,
    body text GENERATED ALWAYS AS (generate_string(id, 6000)) STORED
) USING orioledb;
CREATE TABLE t_indep_none (
    id integer PRIMARY KEY,
    body text GENERATED ALWAYS AS (generate_string(id, 6000)) STORED
) USING orioledb;
\set copyfile :abs_builddir '/results/indep.data'
COPY (SELECT i FROM generate_series(1, 200) i) TO :'copyfile';
-- Both on (default)
SET orioledb.debug_disable_multi_insert = false;
SET orioledb.debug_disable_toast_multi_insert = false;
COPY t_indep_both (id) FROM :'copyfile';
-- PK multi-insert only
SET orioledb.debug_disable_multi_insert = false;
SET orioledb.debug_disable_toast_multi_insert = true;
COPY t_indep_pk (id) FROM :'copyfile';
-- TOAST multi-insert only (PK per-row, TOAST batched)
SET orioledb.debug_disable_multi_insert = true;
SET orioledb.debug_disable_toast_multi_insert = false;
COPY t_indep_toast (id) FROM :'copyfile';
-- Both off (full per-row fallback)
SET orioledb.debug_disable_multi_insert = true;
SET orioledb.debug_disable_toast_multi_insert = true;
COPY t_indep_none (id) FROM :'copyfile';
SET orioledb.debug_disable_multi_insert = false;
SET orioledb.debug_disable_toast_multi_insert = false;
-- All four tables must have the same data
SELECT (SELECT count(*) FROM t_indep_both)
     = (SELECT count(*) FROM t_indep_pk) AS both_pk,
       (SELECT count(*) FROM t_indep_both)
     = (SELECT count(*) FROM t_indep_toast) AS both_toast,
       (SELECT count(*) FROM t_indep_both)
     = (SELECT count(*) FROM t_indep_none) AS both_none,
       (SELECT md5(string_agg(body, '' ORDER BY id)) FROM t_indep_both)
     = (SELECT md5(string_agg(body, '' ORDER BY id)) FROM t_indep_pk) AS md5_pk,
       (SELECT md5(string_agg(body, '' ORDER BY id)) FROM t_indep_both)
     = (SELECT md5(string_agg(body, '' ORDER BY id)) FROM t_indep_toast) AS md5_toast,
       (SELECT md5(string_agg(body, '' ORDER BY id)) FROM t_indep_both)
     = (SELECT md5(string_agg(body, '' ORDER BY id)) FROM t_indep_none) AS md5_none;
SELECT orioledb_tbl_check('t_indep_both'::regclass);
SELECT orioledb_tbl_check('t_indep_pk'::regclass);
SELECT orioledb_tbl_check('t_indep_toast'::regclass);
SELECT orioledb_tbl_check('t_indep_none'::regclass);

-- S) Secondary index multi-insert via COPY.  Exercises the batched
-- aminsertmulti path for non-unique and unique secondary indexes.
CREATE TABLE t_sk (
    id integer PRIMARY KEY,
    a  int NOT NULL,
    b  int NOT NULL,
    c  text NOT NULL
) USING orioledb;
CREATE INDEX t_sk_a_idx ON t_sk (a);
CREATE INDEX t_sk_b_idx ON t_sk (b);
\set copyfile :abs_builddir '/results/sk.data'
COPY (SELECT i, i * 3, i % 100, 'val_' || i FROM generate_series(1, 3000) i) TO :'copyfile';
SET orioledb.debug_disable_sk_multi_insert = false;
COPY t_sk FROM :'copyfile';
SELECT count(*) FROM t_sk;
SELECT count(*) FROM t_sk WHERE a BETWEEN 300 AND 600;
SELECT count(*) FROM t_sk WHERE b = 42;
SELECT orioledb_tbl_check('t_sk'::regclass);

-- T) SK multi-insert with unsorted PK.  Both PK and SK paths
-- must sort independently and produce correct trees.
CREATE TABLE t_sk_unsorted (
    id integer PRIMARY KEY,
    v  int NOT NULL
) USING orioledb;
CREATE INDEX t_sk_unsorted_v_idx ON t_sk_unsorted (v);
INSERT INTO t_sk_unsorted SELECT i * 10, i FROM generate_series(1, 2000) i;
\set copyfile :abs_builddir '/results/sk_unsorted.data'
COPY (SELECT 20001 + i, 999 - i FROM generate_series(1, 500, 2) i) TO :'copyfile';
SET orioledb.debug_disable_sk_multi_insert = false;
COPY t_sk_unsorted FROM :'copyfile';
SELECT count(*) FROM t_sk_unsorted;
SELECT count(*) FROM t_sk_unsorted WHERE v BETWEEN 500 AND 800;
SELECT orioledb_tbl_check('t_sk_unsorted'::regclass);

-- U) Unique SK: duplicate on SK must raise unique_violation.
CREATE TABLE t_sk_uniq (
    id integer PRIMARY KEY,
    code int NOT NULL UNIQUE
) USING orioledb;
INSERT INTO t_sk_uniq VALUES (1, 100);
SET orioledb.debug_disable_sk_multi_insert = false;
DO $$
BEGIN
    INSERT INTO t_sk_uniq VALUES (2, 100), (3, 200);
    RAISE EXCEPTION 'duplicate accepted';
EXCEPTION WHEN unique_violation THEN
    NULL;
END$$;
SELECT count(*) FROM t_sk_uniq;
SELECT orioledb_tbl_check('t_sk_uniq'::regclass);

-- V) SK multi-insert parity: batched vs per-row must produce identical
-- index content.
CREATE TABLE t_sk_par_a (
    id integer PRIMARY KEY,
    v  int NOT NULL
) USING orioledb;
CREATE INDEX ON t_sk_par_a (v);
CREATE TABLE t_sk_par_b (
    id integer PRIMARY KEY,
    v  int NOT NULL
) USING orioledb;
CREATE INDEX ON t_sk_par_b (v);
\set copyfile :abs_builddir '/results/sk_par.data'
COPY (SELECT i, i * 7 % 500 FROM generate_series(1, 2000) i) TO :'copyfile';
SET orioledb.debug_disable_sk_multi_insert = false;
COPY t_sk_par_a FROM :'copyfile';
SET orioledb.debug_disable_sk_multi_insert = true;
COPY t_sk_par_b FROM :'copyfile';
SELECT (SELECT count(*) FROM t_sk_par_a) = (SELECT count(*) FROM t_sk_par_b) AS same_count,
       (SELECT sum(v) FROM t_sk_par_a) = (SELECT sum(v) FROM t_sk_par_b) AS same_sum;
-- Both must be usable via the SK index.
SET enable_seqscan = off;
SELECT count(*) FROM t_sk_par_a WHERE v BETWEEN 100 AND 200;
SELECT count(*) FROM t_sk_par_b WHERE v BETWEEN 100 AND 200;
SET enable_seqscan = on;
SELECT orioledb_tbl_check('t_sk_par_a'::regclass);
SELECT orioledb_tbl_check('t_sk_par_b'::regclass);

-- W) Expression index: batched SK path evaluates index expressions via
-- EState threaded through aminsertmulti.
CREATE TABLE t_sk_expr (
    id integer PRIMARY KEY,
    v  int NOT NULL
) USING orioledb;
CREATE INDEX t_sk_expr_idx ON t_sk_expr ((v * 2 + 1));
\set copyfile :abs_builddir '/results/sk_expr.data'
COPY (SELECT i, i * 3 FROM generate_series(1, 2000) i) TO :'copyfile';
SET orioledb.debug_disable_sk_multi_insert = false;
COPY t_sk_expr FROM :'copyfile';
SELECT count(*) FROM t_sk_expr;
SET enable_seqscan = off;
SELECT count(*) FROM t_sk_expr WHERE (v * 2 + 1) BETWEEN 601 AND 1201;
SET enable_seqscan = on;
SELECT orioledb_tbl_check('t_sk_expr'::regclass);

-- W2) Multi-column expression index with unsorted COPY data.
CREATE TABLE t_sk_expr2 (
    id integer PRIMARY KEY,
    a  int NOT NULL,
    b  int NOT NULL
) USING orioledb;
CREATE INDEX t_sk_expr2_idx ON t_sk_expr2 ((a + b));
\set copyfile :abs_builddir '/results/sk_expr2.data'
COPY (SELECT i, (i * 7) % 500, (i * 13) % 300
      FROM generate_series(1, 3000) i ORDER BY (i * 31) % 3000) TO :'copyfile';
SET orioledb.debug_disable_sk_multi_insert = false;
COPY t_sk_expr2 FROM :'copyfile';
SELECT count(*) FROM t_sk_expr2;
SET enable_seqscan = off;
SELECT count(*) FROM t_sk_expr2 WHERE (a + b) BETWEEN 100 AND 300;
SET enable_seqscan = on;
SELECT orioledb_tbl_check('t_sk_expr2'::regclass);

-- X) INCLUDE index: batched SK path must handle non-key included columns.
CREATE TABLE t_sk_include (
    id integer PRIMARY KEY,
    a  int NOT NULL,
    b  int NOT NULL
) USING orioledb;
CREATE INDEX t_sk_include_idx ON t_sk_include (a) INCLUDE (b);
\set copyfile :abs_builddir '/results/sk_include.data'
COPY (SELECT i, i * 3, i * 7 FROM generate_series(1, 2000) i) TO :'copyfile';
SET orioledb.debug_disable_sk_multi_insert = false;
COPY t_sk_include FROM :'copyfile';
SELECT count(*) FROM t_sk_include;
SET enable_seqscan = off;
SELECT count(*) FROM t_sk_include WHERE a BETWEEN 300 AND 600;
SET enable_seqscan = on;
SELECT orioledb_tbl_check('t_sk_include'::regclass);

-- Y) SK + TOAST: table with both secondary indexes and TOASTable columns.
CREATE TABLE t_sk_toast (
    id   integer PRIMARY KEY,
    v    int NOT NULL,
    body text GENERATED ALWAYS AS (generate_string(id, 6000)) STORED
) USING orioledb;
CREATE INDEX t_sk_toast_v_idx ON t_sk_toast (v);
\set copyfile :abs_builddir '/results/sk_toast.data'
COPY (SELECT i, i * 7 FROM generate_series(1, 500) i) TO :'copyfile';
SET orioledb.debug_disable_sk_multi_insert = false;
COPY t_sk_toast (id, v) FROM :'copyfile';
SELECT count(*) FROM t_sk_toast;
SELECT count(*) FROM t_sk_toast WHERE v BETWEEN 700 AND 1400;
SELECT count(*) FROM t_sk_toast WHERE length(body) = 6000;
SELECT orioledb_tbl_check('t_sk_toast'::regclass);

-- Z) SK mode parity: debug_disable_sk_multi_insert on vs off must
-- produce identical index content.
CREATE TABLE t_sk_mode_a (
    id integer PRIMARY KEY,
    v  int NOT NULL
) USING orioledb;
CREATE INDEX ON t_sk_mode_a (v);
CREATE TABLE t_sk_mode_b (
    id integer PRIMARY KEY,
    v  int NOT NULL
) USING orioledb;
CREATE INDEX ON t_sk_mode_b (v);
\set copyfile :abs_builddir '/results/sk_mode.data'
COPY (SELECT i, i * 7 % 500 FROM generate_series(1, 2000) i) TO :'copyfile';
SET orioledb.debug_disable_sk_multi_insert = false;
COPY t_sk_mode_a FROM :'copyfile';
SET orioledb.debug_disable_sk_multi_insert = true;
COPY t_sk_mode_b FROM :'copyfile';
SELECT (SELECT count(*) FROM t_sk_mode_a) = (SELECT count(*) FROM t_sk_mode_b) AS same_count,
       (SELECT sum(v) FROM t_sk_mode_a) = (SELECT sum(v) FROM t_sk_mode_b) AS same_sum;
SET enable_seqscan = off;
SELECT count(*) FROM t_sk_mode_a WHERE v BETWEEN 100 AND 200;
SELECT count(*) FROM t_sk_mode_b WHERE v BETWEEN 100 AND 200;
SET enable_seqscan = on;
SELECT orioledb_tbl_check('t_sk_mode_a'::regclass);
SELECT orioledb_tbl_check('t_sk_mode_b'::regclass);

-- AA) Full 8-way GUC independence: all combinations of the three
-- multi-insert booleans on a table with PK, secondary index, and
-- TOASTable column.  Every combination must produce identical data.
CREATE TABLE t_indep8_000 (
    id integer PRIMARY KEY, v int NOT NULL,
    body text GENERATED ALWAYS AS (generate_string(id, 6000)) STORED
) USING orioledb;
CREATE INDEX ON t_indep8_000 (v);
CREATE TABLE t_indep8_001 (
    id integer PRIMARY KEY, v int NOT NULL,
    body text GENERATED ALWAYS AS (generate_string(id, 6000)) STORED
) USING orioledb;
CREATE INDEX ON t_indep8_001 (v);
CREATE TABLE t_indep8_010 (
    id integer PRIMARY KEY, v int NOT NULL,
    body text GENERATED ALWAYS AS (generate_string(id, 6000)) STORED
) USING orioledb;
CREATE INDEX ON t_indep8_010 (v);
CREATE TABLE t_indep8_011 (
    id integer PRIMARY KEY, v int NOT NULL,
    body text GENERATED ALWAYS AS (generate_string(id, 6000)) STORED
) USING orioledb;
CREATE INDEX ON t_indep8_011 (v);
CREATE TABLE t_indep8_100 (
    id integer PRIMARY KEY, v int NOT NULL,
    body text GENERATED ALWAYS AS (generate_string(id, 6000)) STORED
) USING orioledb;
CREATE INDEX ON t_indep8_100 (v);
CREATE TABLE t_indep8_101 (
    id integer PRIMARY KEY, v int NOT NULL,
    body text GENERATED ALWAYS AS (generate_string(id, 6000)) STORED
) USING orioledb;
CREATE INDEX ON t_indep8_101 (v);
CREATE TABLE t_indep8_110 (
    id integer PRIMARY KEY, v int NOT NULL,
    body text GENERATED ALWAYS AS (generate_string(id, 6000)) STORED
) USING orioledb;
CREATE INDEX ON t_indep8_110 (v);
CREATE TABLE t_indep8_111 (
    id integer PRIMARY KEY, v int NOT NULL,
    body text GENERATED ALWAYS AS (generate_string(id, 6000)) STORED
) USING orioledb;
CREATE INDEX ON t_indep8_111 (v);
\set copyfile :abs_builddir '/results/indep8.data'
COPY (SELECT i, i * 7 % 500 FROM generate_series(1, 200) i) TO :'copyfile';
-- pk=off  toast=off  sk=off  (all batched)
SET orioledb.debug_disable_multi_insert = false;
SET orioledb.debug_disable_toast_multi_insert = false;
SET orioledb.debug_disable_sk_multi_insert = false;
COPY t_indep8_000 (id, v) FROM :'copyfile';
-- pk=off  toast=off  sk=on
SET orioledb.debug_disable_multi_insert = false;
SET orioledb.debug_disable_toast_multi_insert = false;
SET orioledb.debug_disable_sk_multi_insert = true;
COPY t_indep8_001 (id, v) FROM :'copyfile';
-- pk=off  toast=on  sk=off
SET orioledb.debug_disable_multi_insert = false;
SET orioledb.debug_disable_toast_multi_insert = true;
SET orioledb.debug_disable_sk_multi_insert = false;
COPY t_indep8_010 (id, v) FROM :'copyfile';
-- pk=off  toast=on  sk=on
SET orioledb.debug_disable_multi_insert = false;
SET orioledb.debug_disable_toast_multi_insert = true;
SET orioledb.debug_disable_sk_multi_insert = true;
COPY t_indep8_011 (id, v) FROM :'copyfile';
-- pk=on  toast=off  sk=off
SET orioledb.debug_disable_multi_insert = true;
SET orioledb.debug_disable_toast_multi_insert = false;
SET orioledb.debug_disable_sk_multi_insert = false;
COPY t_indep8_100 (id, v) FROM :'copyfile';
-- pk=on  toast=off  sk=on
SET orioledb.debug_disable_multi_insert = true;
SET orioledb.debug_disable_toast_multi_insert = false;
SET orioledb.debug_disable_sk_multi_insert = true;
COPY t_indep8_101 (id, v) FROM :'copyfile';
-- pk=on  toast=on  sk=off
SET orioledb.debug_disable_multi_insert = true;
SET orioledb.debug_disable_toast_multi_insert = true;
SET orioledb.debug_disable_sk_multi_insert = false;
COPY t_indep8_110 (id, v) FROM :'copyfile';
-- pk=on  toast=on  sk=on  (all per-row)
SET orioledb.debug_disable_multi_insert = true;
SET orioledb.debug_disable_toast_multi_insert = true;
SET orioledb.debug_disable_sk_multi_insert = true;
COPY t_indep8_111 (id, v) FROM :'copyfile';
SET orioledb.debug_disable_multi_insert = false;
SET orioledb.debug_disable_toast_multi_insert = false;
SET orioledb.debug_disable_sk_multi_insert = false;
-- Row counts must match
SELECT (SELECT count(*) FROM t_indep8_000) AS ref,
       (SELECT count(*) FROM t_indep8_001) = (SELECT count(*) FROM t_indep8_000) AS c001,
       (SELECT count(*) FROM t_indep8_010) = (SELECT count(*) FROM t_indep8_000) AS c010,
       (SELECT count(*) FROM t_indep8_011) = (SELECT count(*) FROM t_indep8_000) AS c011,
       (SELECT count(*) FROM t_indep8_100) = (SELECT count(*) FROM t_indep8_000) AS c100,
       (SELECT count(*) FROM t_indep8_101) = (SELECT count(*) FROM t_indep8_000) AS c101,
       (SELECT count(*) FROM t_indep8_110) = (SELECT count(*) FROM t_indep8_000) AS c110,
       (SELECT count(*) FROM t_indep8_111) = (SELECT count(*) FROM t_indep8_000) AS c111;
-- TOAST content must match
SELECT (SELECT md5(string_agg(body, '' ORDER BY id)) FROM t_indep8_001)
     = (SELECT md5(string_agg(body, '' ORDER BY id)) FROM t_indep8_000) AS md5_001,
       (SELECT md5(string_agg(body, '' ORDER BY id)) FROM t_indep8_010)
     = (SELECT md5(string_agg(body, '' ORDER BY id)) FROM t_indep8_000) AS md5_010,
       (SELECT md5(string_agg(body, '' ORDER BY id)) FROM t_indep8_011)
     = (SELECT md5(string_agg(body, '' ORDER BY id)) FROM t_indep8_000) AS md5_011,
       (SELECT md5(string_agg(body, '' ORDER BY id)) FROM t_indep8_100)
     = (SELECT md5(string_agg(body, '' ORDER BY id)) FROM t_indep8_000) AS md5_100,
       (SELECT md5(string_agg(body, '' ORDER BY id)) FROM t_indep8_101)
     = (SELECT md5(string_agg(body, '' ORDER BY id)) FROM t_indep8_000) AS md5_101,
       (SELECT md5(string_agg(body, '' ORDER BY id)) FROM t_indep8_110)
     = (SELECT md5(string_agg(body, '' ORDER BY id)) FROM t_indep8_000) AS md5_110,
       (SELECT md5(string_agg(body, '' ORDER BY id)) FROM t_indep8_111)
     = (SELECT md5(string_agg(body, '' ORDER BY id)) FROM t_indep8_000) AS md5_111;
-- SK index must be usable and return the same count
SET enable_seqscan = off;
SELECT (SELECT count(*) FROM t_indep8_000 WHERE v BETWEEN 100 AND 200) AS ref,
       (SELECT count(*) FROM t_indep8_001 WHERE v BETWEEN 100 AND 200)
     = (SELECT count(*) FROM t_indep8_000 WHERE v BETWEEN 100 AND 200) AS sk001,
       (SELECT count(*) FROM t_indep8_010 WHERE v BETWEEN 100 AND 200)
     = (SELECT count(*) FROM t_indep8_000 WHERE v BETWEEN 100 AND 200) AS sk010,
       (SELECT count(*) FROM t_indep8_011 WHERE v BETWEEN 100 AND 200)
     = (SELECT count(*) FROM t_indep8_000 WHERE v BETWEEN 100 AND 200) AS sk011,
       (SELECT count(*) FROM t_indep8_100 WHERE v BETWEEN 100 AND 200)
     = (SELECT count(*) FROM t_indep8_000 WHERE v BETWEEN 100 AND 200) AS sk100,
       (SELECT count(*) FROM t_indep8_101 WHERE v BETWEEN 100 AND 200)
     = (SELECT count(*) FROM t_indep8_000 WHERE v BETWEEN 100 AND 200) AS sk101,
       (SELECT count(*) FROM t_indep8_110 WHERE v BETWEEN 100 AND 200)
     = (SELECT count(*) FROM t_indep8_000 WHERE v BETWEEN 100 AND 200) AS sk110,
       (SELECT count(*) FROM t_indep8_111 WHERE v BETWEEN 100 AND 200)
     = (SELECT count(*) FROM t_indep8_000 WHERE v BETWEEN 100 AND 200) AS sk111;
SET enable_seqscan = on;
SELECT orioledb_tbl_check('t_indep8_000'::regclass);
SELECT orioledb_tbl_check('t_indep8_001'::regclass);
SELECT orioledb_tbl_check('t_indep8_010'::regclass);
SELECT orioledb_tbl_check('t_indep8_011'::regclass);
SELECT orioledb_tbl_check('t_indep8_100'::regclass);
SELECT orioledb_tbl_check('t_indep8_101'::regclass);
SELECT orioledb_tbl_check('t_indep8_110'::regclass);
SELECT orioledb_tbl_check('t_indep8_111'::regclass);

-- AB) 8-way GUC independence on a non-TOAST table with multiple
-- secondary indexes.  Verifies SK batching is independent of PK and
-- TOAST GUCs when no TOAST is involved.
CREATE TABLE t_indep8_nt_000 (
    id integer PRIMARY KEY, a int NOT NULL, b int NOT NULL, c int NOT NULL
) USING orioledb;
CREATE INDEX ON t_indep8_nt_000 (a);
CREATE INDEX ON t_indep8_nt_000 (b, c);
CREATE TABLE t_indep8_nt_001 (
    id integer PRIMARY KEY, a int NOT NULL, b int NOT NULL, c int NOT NULL
) USING orioledb;
CREATE INDEX ON t_indep8_nt_001 (a);
CREATE INDEX ON t_indep8_nt_001 (b, c);
CREATE TABLE t_indep8_nt_010 (
    id integer PRIMARY KEY, a int NOT NULL, b int NOT NULL, c int NOT NULL
) USING orioledb;
CREATE INDEX ON t_indep8_nt_010 (a);
CREATE INDEX ON t_indep8_nt_010 (b, c);
CREATE TABLE t_indep8_nt_011 (
    id integer PRIMARY KEY, a int NOT NULL, b int NOT NULL, c int NOT NULL
) USING orioledb;
CREATE INDEX ON t_indep8_nt_011 (a);
CREATE INDEX ON t_indep8_nt_011 (b, c);
CREATE TABLE t_indep8_nt_100 (
    id integer PRIMARY KEY, a int NOT NULL, b int NOT NULL, c int NOT NULL
) USING orioledb;
CREATE INDEX ON t_indep8_nt_100 (a);
CREATE INDEX ON t_indep8_nt_100 (b, c);
CREATE TABLE t_indep8_nt_101 (
    id integer PRIMARY KEY, a int NOT NULL, b int NOT NULL, c int NOT NULL
) USING orioledb;
CREATE INDEX ON t_indep8_nt_101 (a);
CREATE INDEX ON t_indep8_nt_101 (b, c);
CREATE TABLE t_indep8_nt_110 (
    id integer PRIMARY KEY, a int NOT NULL, b int NOT NULL, c int NOT NULL
) USING orioledb;
CREATE INDEX ON t_indep8_nt_110 (a);
CREATE INDEX ON t_indep8_nt_110 (b, c);
CREATE TABLE t_indep8_nt_111 (
    id integer PRIMARY KEY, a int NOT NULL, b int NOT NULL, c int NOT NULL
) USING orioledb;
CREATE INDEX ON t_indep8_nt_111 (a);
CREATE INDEX ON t_indep8_nt_111 (b, c);
\set copyfile :abs_builddir '/results/indep8_nt.data'
COPY (SELECT i, i * 3 % 500, i * 7 % 300, i * 11 % 200 FROM generate_series(1, 2000) i) TO :'copyfile';
-- pk=off  toast=off  sk=off
SET orioledb.debug_disable_multi_insert = false;
SET orioledb.debug_disable_toast_multi_insert = false;
SET orioledb.debug_disable_sk_multi_insert = false;
COPY t_indep8_nt_000 FROM :'copyfile';
-- pk=off  toast=off  sk=on
SET orioledb.debug_disable_multi_insert = false;
SET orioledb.debug_disable_toast_multi_insert = false;
SET orioledb.debug_disable_sk_multi_insert = true;
COPY t_indep8_nt_001 FROM :'copyfile';
-- pk=off  toast=on  sk=off
SET orioledb.debug_disable_multi_insert = false;
SET orioledb.debug_disable_toast_multi_insert = true;
SET orioledb.debug_disable_sk_multi_insert = false;
COPY t_indep8_nt_010 FROM :'copyfile';
-- pk=off  toast=on  sk=on
SET orioledb.debug_disable_multi_insert = false;
SET orioledb.debug_disable_toast_multi_insert = true;
SET orioledb.debug_disable_sk_multi_insert = true;
COPY t_indep8_nt_011 FROM :'copyfile';
-- pk=on  toast=off  sk=off
SET orioledb.debug_disable_multi_insert = true;
SET orioledb.debug_disable_toast_multi_insert = false;
SET orioledb.debug_disable_sk_multi_insert = false;
COPY t_indep8_nt_100 FROM :'copyfile';
-- pk=on  toast=off  sk=on
SET orioledb.debug_disable_multi_insert = true;
SET orioledb.debug_disable_toast_multi_insert = false;
SET orioledb.debug_disable_sk_multi_insert = true;
COPY t_indep8_nt_101 FROM :'copyfile';
-- pk=on  toast=on  sk=off
SET orioledb.debug_disable_multi_insert = true;
SET orioledb.debug_disable_toast_multi_insert = true;
SET orioledb.debug_disable_sk_multi_insert = false;
COPY t_indep8_nt_110 FROM :'copyfile';
-- pk=on  toast=on  sk=on
SET orioledb.debug_disable_multi_insert = true;
SET orioledb.debug_disable_toast_multi_insert = true;
SET orioledb.debug_disable_sk_multi_insert = true;
COPY t_indep8_nt_111 FROM :'copyfile';
SET orioledb.debug_disable_multi_insert = false;
SET orioledb.debug_disable_toast_multi_insert = false;
SET orioledb.debug_disable_sk_multi_insert = false;
-- Row counts and column sums must match
SELECT (SELECT count(*) FROM t_indep8_nt_000) AS ref,
       (SELECT count(*) FROM t_indep8_nt_001) = (SELECT count(*) FROM t_indep8_nt_000) AS c001,
       (SELECT count(*) FROM t_indep8_nt_010) = (SELECT count(*) FROM t_indep8_nt_000) AS c010,
       (SELECT count(*) FROM t_indep8_nt_011) = (SELECT count(*) FROM t_indep8_nt_000) AS c011,
       (SELECT count(*) FROM t_indep8_nt_100) = (SELECT count(*) FROM t_indep8_nt_000) AS c100,
       (SELECT count(*) FROM t_indep8_nt_101) = (SELECT count(*) FROM t_indep8_nt_000) AS c101,
       (SELECT count(*) FROM t_indep8_nt_110) = (SELECT count(*) FROM t_indep8_nt_000) AS c110,
       (SELECT count(*) FROM t_indep8_nt_111) = (SELECT count(*) FROM t_indep8_nt_000) AS c111;
SELECT (SELECT sum(a) + sum(b) + sum(c) FROM t_indep8_nt_001)
     = (SELECT sum(a) + sum(b) + sum(c) FROM t_indep8_nt_000) AS sum_001,
       (SELECT sum(a) + sum(b) + sum(c) FROM t_indep8_nt_010)
     = (SELECT sum(a) + sum(b) + sum(c) FROM t_indep8_nt_000) AS sum_010,
       (SELECT sum(a) + sum(b) + sum(c) FROM t_indep8_nt_011)
     = (SELECT sum(a) + sum(b) + sum(c) FROM t_indep8_nt_000) AS sum_011,
       (SELECT sum(a) + sum(b) + sum(c) FROM t_indep8_nt_100)
     = (SELECT sum(a) + sum(b) + sum(c) FROM t_indep8_nt_000) AS sum_100,
       (SELECT sum(a) + sum(b) + sum(c) FROM t_indep8_nt_101)
     = (SELECT sum(a) + sum(b) + sum(c) FROM t_indep8_nt_000) AS sum_101,
       (SELECT sum(a) + sum(b) + sum(c) FROM t_indep8_nt_110)
     = (SELECT sum(a) + sum(b) + sum(c) FROM t_indep8_nt_000) AS sum_110,
       (SELECT sum(a) + sum(b) + sum(c) FROM t_indep8_nt_111)
     = (SELECT sum(a) + sum(b) + sum(c) FROM t_indep8_nt_000) AS sum_111;
-- Both SK indexes must be usable and return the same counts
SET enable_seqscan = off;
SELECT (SELECT count(*) FROM t_indep8_nt_000 WHERE a BETWEEN 100 AND 200) AS ref_a,
       (SELECT count(*) FROM t_indep8_nt_001 WHERE a BETWEEN 100 AND 200)
     = (SELECT count(*) FROM t_indep8_nt_000 WHERE a BETWEEN 100 AND 200) AS a001,
       (SELECT count(*) FROM t_indep8_nt_010 WHERE a BETWEEN 100 AND 200)
     = (SELECT count(*) FROM t_indep8_nt_000 WHERE a BETWEEN 100 AND 200) AS a010,
       (SELECT count(*) FROM t_indep8_nt_011 WHERE a BETWEEN 100 AND 200)
     = (SELECT count(*) FROM t_indep8_nt_000 WHERE a BETWEEN 100 AND 200) AS a011,
       (SELECT count(*) FROM t_indep8_nt_100 WHERE a BETWEEN 100 AND 200)
     = (SELECT count(*) FROM t_indep8_nt_000 WHERE a BETWEEN 100 AND 200) AS a100,
       (SELECT count(*) FROM t_indep8_nt_101 WHERE a BETWEEN 100 AND 200)
     = (SELECT count(*) FROM t_indep8_nt_000 WHERE a BETWEEN 100 AND 200) AS a101,
       (SELECT count(*) FROM t_indep8_nt_110 WHERE a BETWEEN 100 AND 200)
     = (SELECT count(*) FROM t_indep8_nt_000 WHERE a BETWEEN 100 AND 200) AS a110,
       (SELECT count(*) FROM t_indep8_nt_111 WHERE a BETWEEN 100 AND 200)
     = (SELECT count(*) FROM t_indep8_nt_000 WHERE a BETWEEN 100 AND 200) AS a111;
SELECT (SELECT count(*) FROM t_indep8_nt_000 WHERE b BETWEEN 50 AND 150 AND c < 100) AS ref_bc,
       (SELECT count(*) FROM t_indep8_nt_001 WHERE b BETWEEN 50 AND 150 AND c < 100)
     = (SELECT count(*) FROM t_indep8_nt_000 WHERE b BETWEEN 50 AND 150 AND c < 100) AS bc001,
       (SELECT count(*) FROM t_indep8_nt_010 WHERE b BETWEEN 50 AND 150 AND c < 100)
     = (SELECT count(*) FROM t_indep8_nt_000 WHERE b BETWEEN 50 AND 150 AND c < 100) AS bc010,
       (SELECT count(*) FROM t_indep8_nt_011 WHERE b BETWEEN 50 AND 150 AND c < 100)
     = (SELECT count(*) FROM t_indep8_nt_000 WHERE b BETWEEN 50 AND 150 AND c < 100) AS bc011,
       (SELECT count(*) FROM t_indep8_nt_100 WHERE b BETWEEN 50 AND 150 AND c < 100)
     = (SELECT count(*) FROM t_indep8_nt_000 WHERE b BETWEEN 50 AND 150 AND c < 100) AS bc100,
       (SELECT count(*) FROM t_indep8_nt_101 WHERE b BETWEEN 50 AND 150 AND c < 100)
     = (SELECT count(*) FROM t_indep8_nt_000 WHERE b BETWEEN 50 AND 150 AND c < 100) AS bc101,
       (SELECT count(*) FROM t_indep8_nt_110 WHERE b BETWEEN 50 AND 150 AND c < 100)
     = (SELECT count(*) FROM t_indep8_nt_000 WHERE b BETWEEN 50 AND 150 AND c < 100) AS bc110,
       (SELECT count(*) FROM t_indep8_nt_111 WHERE b BETWEEN 50 AND 150 AND c < 100)
     = (SELECT count(*) FROM t_indep8_nt_000 WHERE b BETWEEN 50 AND 150 AND c < 100) AS bc111;
SET enable_seqscan = on;
SELECT orioledb_tbl_check('t_indep8_nt_000'::regclass);
SELECT orioledb_tbl_check('t_indep8_nt_001'::regclass);
SELECT orioledb_tbl_check('t_indep8_nt_010'::regclass);
SELECT orioledb_tbl_check('t_indep8_nt_011'::regclass);
SELECT orioledb_tbl_check('t_indep8_nt_100'::regclass);
SELECT orioledb_tbl_check('t_indep8_nt_101'::regclass);
SELECT orioledb_tbl_check('t_indep8_nt_110'::regclass);
SELECT orioledb_tbl_check('t_indep8_nt_111'::regclass);

-- AC) CTID-PK + SK + TOAST: exercises all three multi-insert paths
-- together on a table with no explicit PK.
CREATE TABLE t_ctid_sk_toast (
    v    int NOT NULL,
    body text GENERATED ALWAYS AS (generate_string(v, 6000)) STORED
) USING orioledb;
CREATE INDEX t_ctid_sk_toast_v_idx ON t_ctid_sk_toast (v);
\set copyfile :abs_builddir '/results/ctid_sk_toast.data'
COPY (SELECT i FROM generate_series(1, 500) i) TO :'copyfile';
SET orioledb.debug_disable_multi_insert = false;
SET orioledb.debug_disable_sk_multi_insert = false;
COPY t_ctid_sk_toast (v) FROM :'copyfile';
SELECT count(*) FROM t_ctid_sk_toast;
SELECT count(*) FROM t_ctid_sk_toast WHERE v BETWEEN 100 AND 200;
SELECT count(*) FROM t_ctid_sk_toast WHERE length(body) = 6000;
SELECT orioledb_tbl_check('t_ctid_sk_toast'::regclass);

-- AD) CTID-PK plain: no SK, no TOAST, just the implicit ctid primary key.
CREATE TABLE t_ctid_plain (val int) USING orioledb;
\set copyfile :abs_builddir '/results/ctid_plain.data'
COPY (SELECT i FROM generate_series(1, 3000) i) TO :'copyfile';
SET orioledb.debug_disable_multi_insert = false;
COPY t_ctid_plain FROM :'copyfile';
SELECT count(*), min(val), max(val) FROM t_ctid_plain;
SELECT orioledb_tbl_check('t_ctid_plain'::regclass);

-- AE) Partial (WHERE) index: excluded from the batched set because
-- ii_Predicate != NIL, so this SK goes per-row via ExecInsertIndexTuples.
CREATE TABLE t_partial (
    id integer PRIMARY KEY,
    v  int NOT NULL
) USING orioledb;
CREATE INDEX t_partial_v_idx ON t_partial (v) WHERE v > 100;
\set copyfile :abs_builddir '/results/partial.data'
COPY (SELECT i, i * 3 FROM generate_series(1, 2000) i) TO :'copyfile';
SET orioledb.debug_disable_multi_insert = false;
COPY t_partial FROM :'copyfile';
SELECT count(*) FROM t_partial;
SET enable_seqscan = off;
SELECT count(*) FROM t_partial WHERE v > 100 AND v < 1000;
SET enable_seqscan = on;
SELECT orioledb_tbl_check('t_partial'::regclass);

-- AF) Deferred unique SK: excluded from the batched set because
-- indisunique && !indimmediate.
CREATE TABLE t_deferred (
    id   integer PRIMARY KEY,
    code int NOT NULL,
    UNIQUE (code) DEFERRABLE INITIALLY DEFERRED
) USING orioledb;
\set copyfile :abs_builddir '/results/deferred.data'
COPY (SELECT i, i * 7 FROM generate_series(1, 2000) i) TO :'copyfile';
SET orioledb.debug_disable_multi_insert = false;
COPY t_deferred FROM :'copyfile';
SELECT count(*) FROM t_deferred;
SELECT count(*) FROM t_deferred WHERE code BETWEEN 700 AND 2100;
SELECT orioledb_tbl_check('t_deferred'::regclass);

-- AG) Exclusion constraint: excluded from the batched set because
-- ii_ExclusionOps != NULL.
CREATE TABLE t_excl (
    id  integer PRIMARY KEY,
    v   int NOT NULL,
    EXCLUDE USING btree (v WITH =)
) USING orioledb;
\set copyfile :abs_builddir '/results/excl.data'
COPY (SELECT i, i * 3 FROM generate_series(1, 2000) i) TO :'copyfile';
SET orioledb.debug_disable_multi_insert = false;
COPY t_excl FROM :'copyfile';
SELECT count(*) FROM t_excl;
SELECT count(*) FROM t_excl WHERE v BETWEEN 300 AND 600;
SELECT orioledb_tbl_check('t_excl'::regclass);

-- AH) Unique SK + TOAST: exercises SK dedup together with TOAST
-- multi-insert on a table with an explicit PK.
CREATE TABLE t_sk_uniq_toast (
    id   integer PRIMARY KEY,
    code int NOT NULL UNIQUE,
    body text GENERATED ALWAYS AS (generate_string(id, 6000)) STORED
) USING orioledb;
\set copyfile :abs_builddir '/results/sk_uniq_toast.data'
COPY (SELECT i, i * 11 FROM generate_series(1, 300) i) TO :'copyfile';
SET orioledb.debug_disable_multi_insert = false;
SET orioledb.debug_disable_sk_multi_insert = false;
COPY t_sk_uniq_toast (id, code) FROM :'copyfile';
SELECT count(*) FROM t_sk_uniq_toast;
SELECT count(*) FROM t_sk_uniq_toast WHERE code BETWEEN 1000 AND 2000;
SELECT count(*) FROM t_sk_uniq_toast WHERE length(body) = 6000;
SELECT orioledb_tbl_check('t_sk_uniq_toast'::regclass);

-- AI) Expression SK + TOAST: exercises expression index evaluation
-- in the batched SK path together with TOAST values.
CREATE TABLE t_sk_expr_toast (
    id   integer PRIMARY KEY,
    v    int NOT NULL,
    body text GENERATED ALWAYS AS (generate_string(id, 6000)) STORED
) USING orioledb;
CREATE INDEX t_sk_expr_toast_idx ON t_sk_expr_toast ((v * 2 + 1));
\set copyfile :abs_builddir '/results/sk_expr_toast.data'
COPY (SELECT i, i * 5 FROM generate_series(1, 300) i) TO :'copyfile';
SET orioledb.debug_disable_multi_insert = false;
SET orioledb.debug_disable_sk_multi_insert = false;
COPY t_sk_expr_toast (id, v) FROM :'copyfile';
SELECT count(*) FROM t_sk_expr_toast;
SET enable_seqscan = off;
SELECT count(*) FROM t_sk_expr_toast WHERE (v * 2 + 1) BETWEEN 100 AND 500;
SET enable_seqscan = on;
SELECT count(*) FROM t_sk_expr_toast WHERE length(body) = 6000;
SELECT orioledb_tbl_check('t_sk_expr_toast'::regclass);

-- AJ) Batchable + non-batchable indexes on the same table: one normal SK
-- plus one partial SK.  The normal SK is batched via aminsertmulti; the
-- partial SK is masked out and goes per-row via ExecInsertIndexTuples.
CREATE TABLE t_mixed_idx (
    id integer PRIMARY KEY,
    a  int NOT NULL,
    b  int NOT NULL
) USING orioledb;
CREATE INDEX t_mixed_idx_a ON t_mixed_idx (a);
CREATE INDEX t_mixed_idx_b ON t_mixed_idx (b) WHERE b > 500;
\set copyfile :abs_builddir '/results/mixed_idx.data'
COPY (SELECT i, i * 3, i * 7 % 1000 FROM generate_series(1, 2000) i) TO :'copyfile';
SET orioledb.debug_disable_multi_insert = false;
COPY t_mixed_idx FROM :'copyfile';
SELECT count(*) FROM t_mixed_idx;
SET enable_seqscan = off;
SELECT count(*) FROM t_mixed_idx WHERE a BETWEEN 300 AND 600;
SELECT count(*) FROM t_mixed_idx WHERE b > 500 AND b < 800;
SET enable_seqscan = on;
SELECT orioledb_tbl_check('t_mixed_idx'::regclass);

-- AK) Fallback + TOAST: partial index forces SK fallback to per-tuple,
-- but PK and TOAST batching still work.
CREATE TABLE t_fallback_toast (
    id   integer PRIMARY KEY,
    v    int NOT NULL,
    body text GENERATED ALWAYS AS (generate_string(id, 6000)) STORED
) USING orioledb;
CREATE INDEX t_fallback_toast_v ON t_fallback_toast (v) WHERE v > 100;
\set copyfile :abs_builddir '/results/fallback_toast.data'
COPY (SELECT i, i * 5 FROM generate_series(1, 300) i) TO :'copyfile';
SET orioledb.debug_disable_multi_insert = false;
COPY t_fallback_toast (id, v) FROM :'copyfile';
SELECT count(*) FROM t_fallback_toast;
SET enable_seqscan = off;
SELECT count(*) FROM t_fallback_toast WHERE v > 100 AND v < 500;
SET enable_seqscan = on;
SELECT count(*) FROM t_fallback_toast WHERE length(body) = 6000;
SELECT orioledb_tbl_check('t_fallback_toast'::regclass);

-- AL) Fallback + ctid-PK: partial index on a table with no explicit PK.
CREATE TABLE t_fallback_ctid (
    v int NOT NULL
) USING orioledb;
CREATE INDEX t_fallback_ctid_v ON t_fallback_ctid (v) WHERE v > 100;
\set copyfile :abs_builddir '/results/fallback_ctid.data'
COPY (SELECT i FROM generate_series(1, 3000) i) TO :'copyfile';
SET orioledb.debug_disable_multi_insert = false;
COPY t_fallback_ctid FROM :'copyfile';
SELECT count(*) FROM t_fallback_ctid;
SET enable_seqscan = off;
SELECT count(*) FROM t_fallback_ctid WHERE v > 100 AND v < 1000;
SET enable_seqscan = on;
SELECT orioledb_tbl_check('t_fallback_ctid'::regclass);

-- AM) Multiple SK indexes (3+): each index gets its own aminsertmulti call.
CREATE TABLE t_multi_sk (
    id integer PRIMARY KEY,
    a  int NOT NULL,
    b  int NOT NULL,
    c  int NOT NULL
) USING orioledb;
CREATE INDEX t_multi_sk_a ON t_multi_sk (a);
CREATE INDEX t_multi_sk_b ON t_multi_sk (b);
CREATE INDEX t_multi_sk_c ON t_multi_sk (c);
\set copyfile :abs_builddir '/results/multi_sk.data'
COPY (SELECT i, i * 3, i * 7 % 500, i * 11 % 200 FROM generate_series(1, 3000) i) TO :'copyfile';
SET orioledb.debug_disable_multi_insert = false;
SET orioledb.debug_disable_sk_multi_insert = false;
COPY t_multi_sk FROM :'copyfile';
SELECT count(*) FROM t_multi_sk;
SET enable_seqscan = off;
SELECT count(*) FROM t_multi_sk WHERE a BETWEEN 300 AND 600;
SELECT count(*) FROM t_multi_sk WHERE b = 42;
SELECT count(*) FROM t_multi_sk WHERE c BETWEEN 50 AND 100;
SET enable_seqscan = on;
SELECT orioledb_tbl_check('t_multi_sk'::regclass);

-- AN) Dense duplicate SK values: many rows sharing the same SK key value
-- hammer the same SK leaf, stressing page splits in the SK tree.
CREATE TABLE t_dense_sk (
    id integer PRIMARY KEY,
    grp int NOT NULL
) USING orioledb;
CREATE INDEX t_dense_sk_grp ON t_dense_sk (grp);
\set copyfile :abs_builddir '/results/dense_sk.data'
COPY (SELECT i, i % 5 FROM generate_series(1, 5000) i) TO :'copyfile';
SET orioledb.debug_disable_multi_insert = false;
SET orioledb.debug_disable_sk_multi_insert = false;
COPY t_dense_sk FROM :'copyfile';
SELECT count(*) FROM t_dense_sk;
SET enable_seqscan = off;
SELECT count(*) FROM t_dense_sk WHERE grp = 0;
SELECT count(*) FROM t_dense_sk WHERE grp = 4;
SET enable_seqscan = on;
SELECT orioledb_tbl_check('t_dense_sk'::regclass);

-- AO) Nullable SK: SK column allows NULLs, some rows have NULL values.
CREATE TABLE t_null_sk (
    id  integer PRIMARY KEY,
    val int
) USING orioledb;
CREATE INDEX t_null_sk_val ON t_null_sk (val);
\set copyfile :abs_builddir '/results/null_sk.data'
COPY (SELECT i, CASE WHEN i % 3 = 0 THEN NULL ELSE i * 7 END
      FROM generate_series(1, 3000) i) TO :'copyfile';
SET orioledb.debug_disable_multi_insert = false;
SET orioledb.debug_disable_sk_multi_insert = false;
COPY t_null_sk FROM :'copyfile';
SELECT count(*) FROM t_null_sk;
SELECT count(*) FROM t_null_sk WHERE val IS NULL;
SET enable_seqscan = off;
SELECT count(*) FROM t_null_sk WHERE val BETWEEN 500 AND 1000;
SELECT count(*) FROM t_null_sk WHERE val IS NULL;
SET enable_seqscan = on;
SELECT orioledb_tbl_check('t_null_sk'::regclass);

-- AP) Unique SK via COPY: duplicate against an existing row must raise
-- unique_violation through the batched path.
CREATE TABLE t_copy_uniq (
    id   integer PRIMARY KEY,
    code int NOT NULL UNIQUE
) USING orioledb;
INSERT INTO t_copy_uniq VALUES (1, 100);
SET orioledb.debug_disable_multi_insert = false;
SET orioledb.debug_disable_sk_multi_insert = false;
\set copyfile :abs_builddir '/results/copy_uniq.data'
COPY (SELECT 2, 100) TO :'copyfile';
COPY t_copy_uniq FROM :'copyfile';
SELECT count(*) FROM t_copy_uniq;
SELECT orioledb_tbl_check('t_copy_uniq'::regclass);

-- AQ) Unique SK via COPY: in-batch duplicate must raise unique_violation.
TRUNCATE t_copy_uniq;
COPY (SELECT i, 42 FROM generate_series(1, 2) i) TO :'copyfile';
COPY t_copy_uniq FROM :'copyfile';
SELECT count(*) FROM t_copy_uniq;
SELECT orioledb_tbl_check('t_copy_uniq'::regclass);

-- AR) Bridged (non-orioledb) index alongside a batchable orioledb SK:
-- the hash index has aminsertmulti == NULL, so it is masked out and
-- goes per-row; the orioledb btree SK is still batched.
CREATE TABLE t_bridge_mixed (
    id integer PRIMARY KEY,
    a  int NOT NULL,
    b  int NOT NULL
) USING orioledb;
CREATE INDEX t_bridge_mixed_a ON t_bridge_mixed (a);
CREATE INDEX t_bridge_mixed_b ON t_bridge_mixed USING hash (b);
\set copyfile :abs_builddir '/results/bridge_mixed.data'
COPY (SELECT i, i * 3, i * 7 % 500 FROM generate_series(1, 2000) i) TO :'copyfile';
SET orioledb.debug_disable_multi_insert = false;
COPY t_bridge_mixed FROM :'copyfile';
SELECT count(*) FROM t_bridge_mixed;
SET enable_seqscan = off;
SELECT count(*) FROM t_bridge_mixed WHERE a BETWEEN 300 AND 600;
SELECT count(*) FROM t_bridge_mixed WHERE b = 42;
SET enable_seqscan = on;
SELECT orioledb_tbl_check('t_bridge_mixed'::regclass);

DROP TABLE t_sk;
DROP TABLE t_sk_unsorted;
DROP TABLE t_sk_uniq;
DROP TABLE t_sk_par_a;
DROP TABLE t_sk_par_b;
DROP TABLE t_sk_expr;
DROP TABLE t_sk_expr2;
DROP TABLE t_sk_include;
DROP TABLE t_sk_toast;
DROP TABLE t_sk_mode_a;
DROP TABLE t_sk_mode_b;
DROP TABLE t_indep8_000;
DROP TABLE t_indep8_001;
DROP TABLE t_indep8_010;
DROP TABLE t_indep8_011;
DROP TABLE t_indep8_100;
DROP TABLE t_indep8_101;
DROP TABLE t_indep8_110;
DROP TABLE t_indep8_111;
DROP TABLE t_indep8_nt_000;
DROP TABLE t_indep8_nt_001;
DROP TABLE t_indep8_nt_010;
DROP TABLE t_indep8_nt_011;
DROP TABLE t_indep8_nt_100;
DROP TABLE t_indep8_nt_101;
DROP TABLE t_indep8_nt_110;
DROP TABLE t_indep8_nt_111;
DROP TABLE t_ord;
DROP TABLE t_rev;
DROP TABLE t_copy_unsorted;
DROP TABLE t_copy_reverse;
DROP TABLE t_dup_existing;
DROP TABLE t_selfcreated;
DROP TABLE t_toast;
DROP TABLE t_ctid_pk;
DROP TABLE t_toast_multi;
DROP TABLE t_toast_mix;
DROP TABLE t_toast_huge;
DROP TABLE t_toast_unsorted;
DROP TABLE t_toast_par_a;
DROP TABLE t_toast_par_b;
DROP TABLE t_toast_ctid;
DROP TABLE t_toast_bridge;
DROP TABLE t_indep_both;
DROP TABLE t_indep_pk;
DROP TABLE t_indep_toast;
DROP TABLE t_indep_none;
DROP TABLE t_ctid_sk_toast;
DROP TABLE t_ctid_plain;
DROP TABLE t_partial;
DROP TABLE t_deferred;
DROP TABLE t_excl;
DROP TABLE t_sk_uniq_toast;
DROP TABLE t_sk_expr_toast;
DROP TABLE t_mixed_idx;
DROP TABLE t_fallback_toast;
DROP TABLE t_fallback_ctid;
DROP TABLE t_multi_sk;
DROP TABLE t_dense_sk;
DROP TABLE t_null_sk;
DROP TABLE t_copy_uniq;
DROP TABLE t_bridge_mixed;
DROP FUNCTION generate_string(integer, integer);
DROP EXTENSION orioledb CASCADE;
DROP SCHEMA multi_insert CASCADE;
