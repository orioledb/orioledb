-- print evicted tree
CREATE SCHEMA btree_print;
SET SESSION search_path = 'btree_print';
CREATE EXTENSION orioledb;

CREATE TABLE o_print_evicted (
       id integer NOT NULL,
       val text NOT NULL
) USING orioledb;
SELECT orioledb_tbl_structure('o_print_evicted'::regclass, 'e');

-- orioledb_tbl_structure options checked
CREATE TABLE o_test1 (
       id integer NOT NULL,
       val text NOT NULL
) USING orioledb;

INSERT INTO o_test1 (SELECT id, id || 'val' FROM generate_series(1, 10, 1) id);
SELECT orioledb_tbl_structure('o_test1'::regclass, 'ne');
SELECT orioledb_tbl_structure('o_test1'::regclass, 'ne');
UPDATE o_test1 SET val = 'xxx1' WHERE id BETWEEN 5 AND 10;
SELECT orioledb_tbl_structure('o_test1'::regclass, 'nue');
DELETE FROM o_test1 WHERE id BETWEEN 2 AND 4;
SELECT orioledb_tbl_structure('o_test1'::regclass, 'nue');

INSERT INTO o_test1 (SELECT id, id || 'val' FROM generate_series(-1000, 0, 1) id);
INSERT INTO o_test1 (SELECT id, id || 'val' FROM generate_series(1001, 2000, 1) id);
INSERT INTO o_test1 (SELECT id, id || 'val' FROM generate_series(11, 1000, 1) id);
SELECT orioledb_tbl_structure('o_test1'::regclass, 'nue');
DELETE FROM o_test1 WHERE id BETWEEN 11 AND 15;
SELECT level, count, ROUND(avgoccupied), ROUND(avgvacated) FROM orioledb_tree_stat('o_test1'::regclass);

CREATE TABLE o_test_is_null_assert (
	key int not null,
	val int,
	val2 int,
	filler char(84)
) USING orioledb;
ALTER TABLE o_test_is_null_assert ADD PRIMARY KEY (key);
INSERT INTO o_test_is_null_assert (key,val,val2) VALUES (2, 0, 0);
BEGIN;
SELECT * FROM o_test_is_null_assert WHERE key = 2 ORDER BY key;
SELECT orioledb_tbl_structure('o_test_is_null_assert'::regclass, 'nue');
UPDATE o_test_is_null_assert SET val2 = val2 WHERE key = 2;
UPDATE o_test_is_null_assert SET val2 = val2 WHERE key = 2;
SELECT orioledb_tbl_structure('o_test_is_null_assert'::regclass, 'nue');
COMMIT;

-- NULL arguments
SELECT orioledb_tbl_structure('o_test1'::regclass, NULL);
SELECT orioledb_idx_structure('o_test1'::regclass, NULL);
SELECT orioledb_idx_structure('o_test_is_null_assert'::regclass, 'o_test_is_null_assert_pkey', NULL);
SELECT orioledb_sys_tree_structure(1, NULL);
SELECT * FROM orioledb_index_description(0, 0, 0, NULL);

-- An empty string or a prefix of an index type name must not select that type
SELECT datoid, index_reloid, index_relnode FROM orioledb_index_oids()
	WHERE table_reloid = 'o_test1'::regclass AND index_type = 'toast' \gset
SELECT name FROM orioledb_index_description(:datoid, :index_reloid, :index_relnode, 'toast');
SELECT name FROM orioledb_index_description(:datoid, :index_reloid, :index_relnode, '');
SELECT name FROM orioledb_index_description(:datoid, :index_reloid, :index_relnode, 'toa');

DROP EXTENSION orioledb CASCADE;
DROP SCHEMA btree_print CASCADE;
RESET search_path;
