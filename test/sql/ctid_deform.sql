-- Decoding of primary index leaf tuples that start with a ctid (no primary
-- key) and/or a bridge ctid.  Every table is compared with an identical heap
-- table, through every kind of scan, with the columns taken in several steps.
CREATE SCHEMA ctid_deform;
SET SESSION search_path = 'ctid_deform';
CREATE EXTENSION orioledb;

-- Build and fill a table mixing widths, alignments, NULLs, TOAST, a dropped
-- column and an added column with a DEFAULT (rows before it miss the column).
CREATE FUNCTION build_mixed(tbl text, am text, opts text, pk text,
							idxopts text) RETURNS void AS $$
BEGIN
	EXECUTE format('CREATE TABLE %I (
		id int8 %s, a int2, b int8, c text, d numeric, e bool, x int4,
		g text) USING %s %s', tbl, pk, am, opts);
	EXECUTE format('CREATE INDEX ON %I (a) %s', tbl, idxopts);
	EXECUTE format('CREATE INDEX ON %I (b) %s', tbl, idxopts);
	EXECUTE format('INSERT INTO %I
		SELECT i,
			   CASE WHEN i %% 7 = 0 THEN NULL ELSE (i %% 1000)::int2 END,
			   i::int8 * 1000003,
			   CASE WHEN i %% 5 = 0 THEN NULL
					WHEN i %% 97 = 0 THEN repeat(md5(i::text), 400)
					ELSE ''c'' || i END,
			   CASE WHEN i %% 11 = 0 THEN NULL ELSE i / 3.0 END,
			   CASE WHEN i %% 13 = 0 THEN NULL ELSE i %% 2 = 0 END,
			   i * 2,
			   CASE WHEN i %% 3 = 0 THEN NULL
					WHEN i %% 89 = 0 THEN repeat(md5(i::text), 300)
					ELSE ''g'' || i END
		FROM generate_series(1, 2000) i', tbl);
	EXECUTE format('ALTER TABLE %I DROP COLUMN x', tbl);
	EXECUTE format('ALTER TABLE %I ADD COLUMN w int4 DEFAULT 7', tbl);
	EXECUTE format('INSERT INTO %I
		SELECT i, (i %% 1000)::int2, i::int8 * 1000003, ''n'' || i, i / 3.0,
			   i %% 2 = 0, CASE WHEN i %% 4 = 0 THEN NULL ELSE ''gg'' || i END,
			   i %% 10
		FROM generate_series(2001, 3000) i', tbl);
	EXECUTE format('ANALYZE %I', tbl);
END $$ LANGUAGE plpgsql;

-- Only fixed-width, NOT NULL columns, so tuples are in the fixed format.
CREATE FUNCTION build_fixed(tbl text, am text, opts text, pk text,
							idxopts text) RETURNS void AS $$
BEGIN
	EXECUTE format('CREATE TABLE %I (
		a int2 NOT NULL, b int4 NOT NULL, c int8 NOT NULL %s,
		d bool NOT NULL, e float8 NOT NULL) USING %s %s', tbl, pk, am, opts);
	EXECUTE format('CREATE INDEX ON %I (a) %s', tbl, idxopts);
	EXECUTE format('INSERT INTO %I
		SELECT (i %% 1000)::int2, i * 3, i::int8 * 1000003, i %% 2 = 0, i / 4.0
		FROM generate_series(1, 3000) i', tbl);
	EXECUTE format('ANALYZE %I', tbl);
END $$ LANGUAGE plpgsql;

-- Run a query template (@ stands for the table) on both tables and report
-- whether the results are the same multiset of rows (and not empty).
CREATE FUNCTION same(tmpl text, o text, h text) RETURNS text AS $$
DECLARE
	cnt bigint;
	d1 bigint;
	d2 bigint;
BEGIN
	EXECUTE format('SELECT count(*) FROM (%s) q',
				   replace(tmpl, '@', o)) INTO cnt;
	EXECUTE format('SELECT count(*) FROM ((%s) EXCEPT ALL (%s)) q',
				   replace(tmpl, '@', o), replace(tmpl, '@', h)) INTO d1;
	EXECUTE format('SELECT count(*) FROM ((%s) EXCEPT ALL (%s)) q',
				   replace(tmpl, '@', h), replace(tmpl, '@', o)) INTO d2;
	IF cnt > 0 AND d1 = 0 AND d2 = 0 THEN
		RETURN 'ok';
	END IF;
	RETURN format('MISMATCH rows=%s only_o=%s only_h=%s', cnt, d1, d2);
END $$ LANGUAGE plpgsql;

-- Run all the scans over a pair of tables built with build_mixed().
CREATE FUNCTION check_mixed(o text, h text) RETURNS SETOF text AS $$
DECLARE
	q text;
BEGIN
	FOREACH q IN ARRAY ARRAY[
		'SELECT t::text FROM @ t',
		'SELECT id, a FROM @ t',
		'SELECT id, a, b, c FROM @ t',
		'SELECT t.* FROM @ t WHERE w = 7 AND g IS NOT NULL',
		'SELECT t.* FROM @ t WHERE g LIKE ''gg2%''',
		'SELECT md5(c), md5(g), d, e, w FROM @ t WHERE a < 500',
		'SELECT id, md5(g) FROM @ t WHERE e AND w < 10 AND d > 5'
	] LOOP
		RETURN NEXT 'seqscan: ' || same(q, o, h);
	END LOOP;

	SET LOCAL enable_seqscan = off;
	SET LOCAL enable_bitmapscan = off;
	FOREACH q IN ARRAY ARRAY[
		'SELECT t::text FROM @ t WHERE a BETWEEN 10 AND 300',
		'SELECT t.* FROM @ t WHERE b BETWEEN 1000003000 AND 1000003000000 AND w = 7',
		'SELECT id, md5(g), w FROM @ t WHERE a < 100 AND g IS NOT NULL'
	] LOOP
		RETURN NEXT 'indexscan: ' || same(q, o, h);
	END LOOP;

	SET LOCAL enable_indexscan = off;
	SET LOCAL enable_bitmapscan = on;
	FOREACH q IN ARRAY ARRAY[
		'SELECT t::text FROM @ t WHERE a BETWEEN 10 AND 300',
		'SELECT t.* FROM @ t WHERE b BETWEEN 1000003000 AND 1000003000000 AND w = 7',
		'SELECT id, md5(g), w FROM @ t WHERE a < 100 AND g IS NOT NULL'
	] LOOP
		RETURN NEXT 'bitmapscan: ' || same(q, o, h);
	END LOOP;
END $$ LANGUAGE plpgsql;

CREATE FUNCTION check_fixed(o text, h text) RETURNS SETOF text AS $$
DECLARE
	q text;
BEGIN
	FOREACH q IN ARRAY ARRAY[
		'SELECT t::text FROM @ t',
		'SELECT a FROM @ t',
		'SELECT a, b FROM @ t WHERE e > 100.5',
		'SELECT t.* FROM @ t WHERE d AND e > 10'
	] LOOP
		RETURN NEXT 'seqscan: ' || same(q, o, h);
	END LOOP;

	SET LOCAL enable_seqscan = off;
	SET LOCAL enable_bitmapscan = off;
	RETURN NEXT 'indexscan: ' ||
		same('SELECT t::text FROM @ t WHERE a BETWEEN 10 AND 300', o, h);
	RETURN NEXT 'indexscan: ' ||
		same('SELECT a, e FROM @ t WHERE a < 100 AND d', o, h);

	SET LOCAL enable_indexscan = off;
	SET LOCAL enable_bitmapscan = on;
	RETURN NEXT 'bitmapscan: ' ||
		same('SELECT t::text FROM @ t WHERE a BETWEEN 10 AND 300', o, h);
END $$ LANGUAGE plpgsql;

-- heap references
SELECT build_mixed('h_mixed', 'heap', '', '', '');
SELECT build_mixed('h_mixed_pk', 'heap', '', 'PRIMARY KEY', '');
SELECT build_fixed('h_fixed', 'heap', '', '', '');
SELECT build_fixed('h_fixed_pk', 'heap', '', 'PRIMARY KEY', '');

-- ctid table (ctid_off = 1)
SELECT build_mixed('o_mixed_ctid', 'orioledb', '', '', '');
BEGIN;
SELECT * FROM check_mixed('o_mixed_ctid', 'h_mixed');
COMMIT;

-- primary key table, no ctid (ctid_off = 0)
SELECT build_mixed('o_mixed_pk', 'orioledb', '', 'PRIMARY KEY', '');
BEGIN;
SELECT * FROM check_mixed('o_mixed_pk', 'h_mixed_pk');
COMMIT;

-- bridged table with a primary key (ctid_off = 1)
SELECT build_mixed('o_mixed_br_pk', 'orioledb', 'WITH (index_bridging)',
				   'PRIMARY KEY', 'WITH (orioledb_index = off)');
BEGIN;
SELECT * FROM check_mixed('o_mixed_br_pk', 'h_mixed_pk');
COMMIT;

-- bridged table without a primary key (ctid_off = 2)
SELECT build_mixed('o_mixed_br_ctid', 'orioledb', 'WITH (index_bridging)',
				   '', 'WITH (orioledb_index = off)');
BEGIN;
SELECT * FROM check_mixed('o_mixed_br_ctid', 'h_mixed');
COMMIT;

-- all fixed-width columns
SELECT build_fixed('o_fixed_ctid', 'orioledb', '', '', '');
BEGIN;
SELECT * FROM check_fixed('o_fixed_ctid', 'h_fixed');
COMMIT;

SELECT build_fixed('o_fixed_pk', 'orioledb', '', 'PRIMARY KEY', '');
BEGIN;
SELECT * FROM check_fixed('o_fixed_pk', 'h_fixed_pk');
COMMIT;

SELECT build_fixed('o_fixed_br_pk', 'orioledb', 'WITH (index_bridging)',
				   'PRIMARY KEY', 'WITH (orioledb_index = off)');
BEGIN;
SELECT * FROM check_fixed('o_fixed_br_pk', 'h_fixed_pk');
COMMIT;

SELECT build_fixed('o_fixed_br_ctid', 'orioledb', 'WITH (index_bridging)',
				   '', 'WITH (orioledb_index = off)');
BEGIN;
SELECT * FROM check_fixed('o_fixed_br_ctid', 'h_fixed');
COMMIT;

DROP EXTENSION orioledb CASCADE;
DROP SCHEMA ctid_deform CASCADE;
RESET search_path;
