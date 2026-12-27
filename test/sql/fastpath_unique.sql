-- A unique index orders its entries by the unique columns and then by the
-- primary key, as every secondary index does, and the downlinks of its tree
-- hold both.  An entry that shares the unique columns with a downlink key and
-- has a smaller primary key lies before that downlink.  Such entries are made
-- here next to downlinks of both internal levels, and the fast path
-- (fastpath.c) has to place and find them where the item-by-item search does.
CREATE SCHEMA fastpath_unique;
SET SESSION search_path = 'fastpath_unique';
CREATE EXTENSION orioledb;

CREATE TABLE o_test
(
	id int4 NOT NULL PRIMARY KEY,
	uniq int4 NOT NULL
) USING orioledb;
INSERT INTO o_test SELECT g, g FROM generate_series(1000001, 1150000) g;
CREATE UNIQUE INDEX o_test_uniq_idx ON o_test (uniq);
ANALYZE o_test;

SET enable_bitmapscan = off;
SET enable_hashjoin = off;
SET enable_mergejoin = off;
SET enable_material = off;

-- Load the index: its root has to lie above the parents of the leaves.
SELECT count(*) FROM o_test WHERE uniq = 1000001;
SELECT substring(orioledb_idx_structure('o_test'::regclass, 'o_test_uniq_idx',
										'ne', 1)
				 FROM 'level = (\d+)') AS root_level;

-- The keys of the root's downlinks, and a run of keys long enough to hold the
-- first keys of several leaves, which are the keys of their downlinks.
CREATE TABLE probe AS
	SELECT (regexp_matches(orioledb_idx_structure('o_test'::regclass,
												  'o_test_uniq_idx', 'ne', 1),
						   'Item \d+: [^\n]*key = \(''(\d+)''', 'g'))[1]::int4 AS k
	UNION
	SELECT g FROM generate_series(1050001, 1050600) g;
ANALYZE probe;
SELECT count(*) > 600 AS root_keys_probed FROM probe;

-- Hand every probed key over to a row with a smaller primary key.
BEGIN;
DELETE FROM o_test o USING probe p WHERE o.uniq = p.k;
INSERT INTO o_test SELECT k - 1000000, k FROM probe;
COMMIT;

-- Look each key up through the unique index: by equality, as the start of a
-- forward scan and as the start of a backward one.
EXPLAIN (COSTS OFF)
	SELECT count(*) FROM probe p JOIN o_test o ON o.uniq = p.k;
SELECT (SELECT count(*) FROM probe) -
	   (SELECT count(*) FROM probe p JOIN o_test o ON o.uniq = p.k) AS eq_missed;
SELECT count(*) AS forward_missed FROM probe p
	WHERE (SELECT o.id FROM o_test o WHERE o.uniq >= p.k
		   ORDER BY o.uniq LIMIT 1) IS DISTINCT FROM p.k - 1000000;
SELECT count(*) AS backward_missed FROM probe p
	WHERE (SELECT o.id FROM o_test o WHERE o.uniq <= p.k
		   ORDER BY o.uniq DESC LIMIT 1) IS DISTINCT FROM p.k - 1000000;

-- The item-by-item search has to find the entries in the same places.
SET orioledb.debug_disable_downlink_fastpath = on;
SELECT (SELECT count(*) FROM probe) -
	   (SELECT count(*) FROM probe p JOIN o_test o ON o.uniq = p.k) AS eq_missed;
SELECT count(*) AS forward_missed FROM probe p
	WHERE (SELECT o.id FROM o_test o WHERE o.uniq >= p.k
		   ORDER BY o.uniq LIMIT 1) IS DISTINCT FROM p.k - 1000000;
SELECT count(*) AS backward_missed FROM probe p
	WHERE (SELECT o.id FROM o_test o WHERE o.uniq <= p.k
		   ORDER BY o.uniq DESC LIMIT 1) IS DISTINCT FROM p.k - 1000000;
RESET orioledb.debug_disable_downlink_fastpath;

-- None of the keys can be taken once more.
DO $$
DECLARE
	r record;
	refused int := 0;
BEGIN
	FOR r IN SELECT k FROM probe ORDER BY k LOOP
		BEGIN
			INSERT INTO o_test VALUES (r.k + 1000000, r.k);
		EXCEPTION WHEN unique_violation THEN
			refused := refused + 1;
		END;
	END LOOP;
	RAISE NOTICE 'every taken key is refused: %',
		refused = (SELECT count(*) FROM probe);
END $$;

SELECT count(*) FROM o_test;
SELECT orioledb_tbl_check('o_test'::regclass);

RESET enable_bitmapscan;
RESET enable_hashjoin;
RESET enable_mergejoin;
RESET enable_material;
DROP SCHEMA fastpath_unique CASCADE;
