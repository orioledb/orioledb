CREATE SCHEMA fixed_key_len;
SET SESSION search_path = 'fixed_key_len';
CREATE EXTENSION orioledb;

-- o_get_key_len() caches the key length of an index whose key attributes
-- are all fixed-length.  Each table below takes enough out-of-order inserts
-- to split leaf pages and their chunks, which is where the length is asked
-- for; cassert builds cross-check every cached answer.

-- Fixed-length key, nulls only in non-key columns
CREATE TABLE o_fkl_nulls (
	id int8 PRIMARY KEY,
	n int4,
	note text
) USING orioledb;
INSERT INTO o_fkl_nulls
	SELECT (g * 7919) % 5000, NULLIF(g % 3, 0), NULL
	FROM generate_series(0, 4999) g;
SELECT orioledb_tbl_check('o_fkl_nulls'::regclass);
SELECT count(*), sum(id), count(n) FROM o_fkl_nulls;

-- Secondary indexes with null key attributes, a multi-column one and
-- INCLUDE columns
CREATE TABLE o_fkl_sk (
	id int8 PRIMARY KEY,
	a int4,
	b timestamptz,
	note text
) USING orioledb;
CREATE INDEX o_fkl_sk_a ON o_fkl_sk (a);
CREATE UNIQUE INDEX o_fkl_sk_ab ON o_fkl_sk (a, b) INCLUDE (note);
INSERT INTO o_fkl_sk
	SELECT (g * 7919) % 5000,
		   CASE WHEN g % 5 = 0 THEN NULL ELSE g % 1000 END,
		   CASE WHEN g % 7 = 0 THEN NULL
				ELSE '2026-01-01'::timestamptz + g * interval '1 minute' END,
		   CASE WHEN g % 2 = 0 THEN NULL ELSE repeat('x', g % 50) END
	FROM generate_series(0, 4999) g;
SELECT orioledb_tbl_check('o_fkl_sk'::regclass);
SET enable_seqscan = off;
SET enable_bitmapscan = off;
SELECT count(*), count(a), sum(a) FROM o_fkl_sk WHERE a IS NULL OR a >= 0;
SELECT count(*), count(b) FROM o_fkl_sk WHERE a IS NOT NULL AND b IS NULL;
RESET enable_seqscan;
RESET enable_bitmapscan;

-- Fixed-length key of differently aligned types
CREATE TABLE o_fkl_aligned (
	flag bool,
	i int4,
	u uuid,
	val text,
	PRIMARY KEY (flag, i, u)
) USING orioledb;
INSERT INTO o_fkl_aligned
	SELECT g % 2 = 0, (g * 7919) % 5000, md5(g::text)::uuid,
		   CASE WHEN g % 3 = 0 THEN NULL ELSE 'v' END
	FROM generate_series(0, 4999) g;
SELECT orioledb_tbl_check('o_fkl_aligned'::regclass);
SELECT count(*), count(val) FROM o_fkl_aligned;

-- A variable-length key attribute: the length must not be cached, though
-- the first key seen is short
CREATE TABLE o_fkl_varlena (
	a int4,
	t text,
	PRIMARY KEY (a, t)
) USING orioledb;
INSERT INTO o_fkl_varlena VALUES (-1, 'x');
INSERT INTO o_fkl_varlena
	SELECT (g * 7919) % 5000, repeat('y', 1 + g % 200)
	FROM generate_series(0, 4999) g;
SELECT orioledb_tbl_check('o_fkl_varlena'::regclass);
SELECT count(*), sum(length(t)) FROM o_fkl_varlena;

-- Key attributes added after rows exist, with and without a default
CREATE TABLE o_fkl_added (
	v int4
) USING orioledb;
INSERT INTO o_fkl_added SELECT g FROM generate_series(1, 250) g;
ALTER TABLE o_fkl_added ADD COLUMN k int8;
ALTER TABLE o_fkl_added ADD COLUMN k2 int4 DEFAULT 5;
CREATE INDEX o_fkl_added_k ON o_fkl_added (k, k2);
INSERT INTO o_fkl_added
	SELECT g, (g * 7919) % 5000, NULLIF(g % 4, 0)
	FROM generate_series(251, 5000) g;
UPDATE o_fkl_added SET k = -v WHERE v % 10 = 0 AND v <= 250;
SELECT orioledb_tbl_check('o_fkl_added'::regclass);
SELECT count(*), count(k), count(k2), sum(k2) FROM o_fkl_added;
DELETE FROM o_fkl_added WHERE k IS NULL;
ALTER TABLE o_fkl_added ADD PRIMARY KEY (v, k);
INSERT INTO o_fkl_added
	SELECT g, (g * 7919) % 5000, g % 4
	FROM generate_series(5001, 7500) g;
SELECT orioledb_tbl_check('o_fkl_added'::regclass);
SELECT count(*), count(k), count(k2), sum(k2) FROM o_fkl_added;

-- Bridged primary key: key attributes start after the bridging ctid
CREATE TABLE o_fkl_bridged (
	id int8 PRIMARY KEY,
	h int4,
	note text
) USING orioledb WITH (index_bridging);
CREATE INDEX o_fkl_bridged_h ON o_fkl_bridged USING hash (h);
INSERT INTO o_fkl_bridged
	SELECT (g * 7919) % 5000, g % 100, CASE WHEN g % 2 = 0 THEN NULL ELSE 'n' END
	FROM generate_series(0, 4999) g;
SELECT orioledb_tbl_check('o_fkl_bridged'::regclass);
SELECT count(*), count(note) FROM o_fkl_bridged WHERE h = 42;

DROP EXTENSION orioledb CASCADE;
DROP SCHEMA fixed_key_len CASCADE;
RESET search_path;
