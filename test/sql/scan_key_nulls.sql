--
-- This test feeds a NULL index value to an operator that the scan code
-- calls directly.  Two cases exist.  The scan checks the membership of an
-- array (IN list) on an index column.  The scan also applies the operator
-- of an exclusion constraint.  btree operators are strict.  A NULL matches
-- no array element and conflicts with no exclusion key.  The operator must
-- not see the NULL.  For a by-reference type (text, numeric), the operator
-- reads the NULL as a value and dereferences a null pointer.  For a
-- by-value type, it reads the NULL as zero.
--
-- A forward scan stops at the range high bound.  A backward scan visits
-- the tuples above the high bound.  Only a backward scan can pass a NULL
-- to the array membership test.  o_skn holds the arrays on later columns.
-- o_skn_lead holds one on the leading column.  A serial scan turns a
-- leading-column array into per-element point ranges.  Only the parallel
-- backward scan checks rows against it.  That scan must not output a
-- NULL.
--
-- Every count below is repeated from a sequential scan.  The plans shown
-- are index scans that fetch the table row.  For an index-only scan,
-- PostgreSQL 16 checks an array on a later index column as a filter.
--
CREATE SCHEMA scan_key_nulls;
SET SESSION search_path = 'scan_key_nulls';
CREATE EXTENSION orioledb;

CREATE FUNCTION plan_has(query text, pattern text) RETURNS bool
	LANGUAGE plpgsql AS $$
DECLARE
	line text;
BEGIN
	FOR line IN EXECUTE 'EXPLAIN (COSTS OFF) ' || query LOOP
		IF line LIKE pattern THEN
			RETURN true;
		END IF;
	END LOOP;
	RETURN false;
END
$$;

-- t, n and i are each NULL in a quarter of the rows.
CREATE TABLE o_skn (
	id int PRIMARY KEY,
	a int,
	b int,
	t text,
	n numeric,
	i int
) USING orioledb;
INSERT INTO o_skn
	SELECT g, g % 3, g % 5,
		   CASE WHEN g % 4 = 0 THEN NULL ELSE 'k' || g % 7 END,
		   CASE WHEN g % 4 = 1 THEN NULL ELSE g % 7 / 2.0 END,
		   CASE WHEN g % 4 = 2 THEN NULL ELSE g % 7 END
	FROM generate_series(1, 400) g;
CREATE INDEX o_skn_t ON o_skn (a, b DESC, t, id);
CREATE INDEX o_skn_n ON o_skn (a, n NULLS FIRST, id);
CREATE INDEX o_skn_i ON o_skn (a, b, i, id);
ANALYZE o_skn;

SET enable_seqscan = off;
SET enable_bitmapscan = off;

-- text
EXPLAIN (COSTS OFF)
	SELECT count(*), count(t), sum(id), sum(i) FROM o_skn WHERE t IN ('k1', 'k5');
SELECT count(*), count(t), sum(id), sum(i) FROM o_skn WHERE t IN ('k1', 'k5');
-- backward, and from the index alone
SELECT count(*), count(t), sum(id), sum(i) FROM (
	SELECT * FROM o_skn WHERE t IN ('k1', 'k5')
	ORDER BY a DESC, b, t DESC, id DESC) s;
SELECT a, b, t, id FROM o_skn WHERE t IN ('k1', 'k5')
	ORDER BY a DESC, b, t DESC, id DESC LIMIT 3;
SELECT a, b, t, id FROM o_skn WHERE t IN ('k1', 'k5')
	ORDER BY a, b DESC, t, id LIMIT 3;

-- numeric, NULLS FIRST
EXPLAIN (COSTS OFF)
	SELECT count(*), count(n), sum(id), sum(i) FROM o_skn WHERE n IN (1.0, 3.0);
SELECT count(*), count(n), sum(id), sum(i) FROM o_skn WHERE n IN (1.0, 3.0);
SELECT count(*), count(n), sum(id), sum(i) FROM (
	SELECT * FROM o_skn WHERE n IN (1.0, 3.0)
	ORDER BY a DESC, n DESC NULLS LAST, id DESC) s;
SELECT a, n, id FROM o_skn WHERE n IN (1.0, 3.0)
	ORDER BY a DESC, n DESC NULLS LAST, id DESC LIMIT 3;

-- int: a NULL does not match the element 0
EXPLAIN (COSTS OFF)
	SELECT count(*), count(i), sum(id), count(t) FROM o_skn WHERE i IN (0, 3);
SELECT count(*), count(i), sum(id), count(t) FROM o_skn WHERE i IN (0, 3);
SELECT count(*), count(i), sum(id), count(t) FROM (
	SELECT * FROM o_skn WHERE i IN (0, 3)
	ORDER BY a DESC, b DESC, i DESC, id DESC) s;

-- an array on the leading column too
SELECT count(*), count(n), sum(id), sum(i) FROM o_skn
	WHERE a IN (0, 2) AND n IN (1.0, 3.0);

-- bitmap scan
SET enable_bitmapscan = on;
SET enable_indexscan = off;
SET enable_indexonlyscan = off;
EXPLAIN (COSTS OFF)
	SELECT count(*), count(t), sum(id), sum(i) FROM o_skn WHERE t IN ('k1', 'k5');
SELECT count(*), count(t), sum(id), sum(i) FROM o_skn WHERE t IN ('k1', 'k5');
RESET enable_indexscan;
RESET enable_indexonlyscan;
SET enable_bitmapscan = off;

-- parallel index scan, which tests each row against every array
SET parallel_setup_cost = 0;
SET parallel_tuple_cost = 0;
SET min_parallel_index_scan_size = 0;
SET max_parallel_workers_per_gather = 2;
SELECT plan_has($$SELECT count(*), count(n), sum(id) FROM o_skn
				  WHERE a IN (0, 2) AND n IN (1.0, 3.0)$$,
				'%Parallel Custom Scan (o_scan)%');
SELECT count(*), count(n), sum(id) FROM o_skn
	WHERE a IN (0, 2) AND n IN (1.0, 3.0);
RESET parallel_setup_cost;
RESET parallel_tuple_cost;
RESET min_parallel_index_scan_size;
RESET max_parallel_workers_per_gather;

-- the same from a sequential scan
SET enable_seqscan = on;
SET enable_indexscan = off;
SET enable_indexonlyscan = off;
SELECT count(*), count(t), sum(id), sum(i) FROM o_skn WHERE t IN ('k1', 'k5');
SELECT count(*), count(n), sum(id), sum(i) FROM o_skn WHERE n IN (1.0, 3.0);
SELECT count(*), count(i), sum(id), count(t) FROM o_skn WHERE i IN (0, 3);
SELECT count(*), count(n), sum(id), sum(i) FROM o_skn
	WHERE a IN (0, 2) AND n IN (1.0, 3.0);
RESET enable_indexscan;
RESET enable_indexonlyscan;
SET enable_seqscan = off;

--
-- An array on the leading index column.  A serial scan turns such an array
-- into per-element point ranges.  A parallel scan fetches rows with a
-- range-bounded cooperative scan.  No NULL leading value reaches the scan
-- output.  The always-true sqrt(id) filter makes the planner pick the
-- parallel ordered scan.
--
CREATE TABLE o_skn_lead (
	id int PRIMARY KEY,
	t text,
	i int
) USING orioledb;
INSERT INTO o_skn_lead
	SELECT g,
		   CASE WHEN g % 4 = 0 THEN NULL ELSE 'k' || g % 7 END,
		   CASE WHEN g % 4 = 2 THEN NULL ELSE g % 7 END
	FROM generate_series(1, 20000) g;
CREATE INDEX o_skn_lead_t ON o_skn_lead (t, id);
CREATE INDEX o_skn_lead_i ON o_skn_lead (i, id);
ANALYZE o_skn_lead;

SET parallel_setup_cost = 0;
SET parallel_tuple_cost = 0;
SET min_parallel_index_scan_size = 0;
SET max_parallel_workers_per_gather = 2;
SELECT plan_has($$SELECT array_agg(id) FROM (
					SELECT id FROM o_skn_lead
						WHERE i IN (0, 3) AND sqrt(id::float8) >= 0
						ORDER BY i DESC, id DESC LIMIT 30) s$$,
				'%Parallel Custom Scan (o_scan)%');
-- int: a NULL leading value must not appear in the output.  A NULL
-- compares as 0 for a by-value type, so it must not match the element 0
SELECT array_agg(id) FROM (
	SELECT id FROM o_skn_lead
		WHERE i IN (0, 3) AND sqrt(id::float8) >= 0
		ORDER BY i DESC, id DESC LIMIT 30) s;
SELECT plan_has($$SELECT array_agg(id) FROM (
					SELECT id FROM o_skn_lead
						WHERE t IN ('k1', 'k5') AND sqrt(id::float8) >= 0
						ORDER BY t DESC, id DESC LIMIT 30) s$$,
				'%Parallel Custom Scan (o_scan)%');
SELECT array_agg(id) FROM (
	SELECT id FROM o_skn_lead
		WHERE t IN ('k1', 'k5') AND sqrt(id::float8) >= 0
		ORDER BY t DESC, id DESC LIMIT 30) s;
RESET parallel_setup_cost;
RESET parallel_tuple_cost;
RESET min_parallel_index_scan_size;
RESET max_parallel_workers_per_gather;

-- the same from a sequential scan
SET enable_seqscan = on;
SET enable_indexscan = off;
SELECT count(*), count(i) FROM o_skn_lead WHERE i IN (0, 3);
SELECT count(*), count(t) FROM o_skn_lead WHERE t IN ('k1', 'k5');
RESET enable_indexscan;
SET enable_seqscan = off;

--
-- Exclusion constraints.  Checking a new row scans the constraint index
-- with the exclusion operator.  A NULL conflicts with nothing.
--
CREATE TABLE o_skn_excl (
	id int PRIMARY KEY,
	t text,
	i int,
	EXCLUDE USING btree (t WITH =),
	EXCLUDE USING btree (i WITH =)
) USING orioledb;
INSERT INTO o_skn_excl VALUES (1, 'a', 1), (2, NULL, NULL);
-- Next to the NULLs.  A NULL int compares as 0.
INSERT INTO o_skn_excl VALUES (3, 'b', 0);
-- NULLs do not conflict with each other
INSERT INTO o_skn_excl VALUES (4, NULL, NULL);
-- The checks still find real conflicts
INSERT INTO o_skn_excl VALUES (5, 'a', 5);
INSERT INTO o_skn_excl VALUES (6, 'c', 1);
UPDATE o_skn_excl SET i = 0 WHERE id = 1;
-- a NULL becomes a value
UPDATE o_skn_excl SET i = 7 WHERE id = 2;
SELECT * FROM o_skn_excl ORDER BY id;

-- an equality scan of an exclusion index passes over the NULLs
EXPLAIN (COSTS OFF) SELECT * FROM o_skn_excl WHERE t = 'b';
SELECT * FROM o_skn_excl WHERE t = 'b';
SELECT * FROM o_skn_excl WHERE i = 0;

RESET enable_seqscan;
RESET enable_bitmapscan;
DROP EXTENSION orioledb CASCADE;
DROP SCHEMA scan_key_nulls CASCADE;
RESET search_path;
