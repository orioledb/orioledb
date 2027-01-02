--
-- Test orioledb indexes:
-- 1) orioledb_tbl_indices correct only for non-unique secondary indices
-- 2) INSERT works only for non-unique secondary indices

-- create tables with base variations of indexes

-- ctid is primary index
CREATE SCHEMA indices;
SET SESSION search_path = 'indices';
CREATE EXTENSION orioledb;

SELECT split_part(setting, '.', 1) major_version
	FROM pg_settings WHERE name = 'server_version';

SELECT orioledb_parallel_debug_start();

CREATE TABLE o_test50
(
	key int8 NOT NULL,
	value int8
) USING orioledb;
SELECT orioledb_tbl_indices('o_test50'::regclass);
INSERT INTO o_test50 SELECT 100 + i, 200 + i FROM generate_series(1, 100) AS i;
EXPLAIN (COSTS off) SELECT * FROM o_test50 WHERE key BETWEEN 100 and 110;
SELECT * FROM o_test50 WHERE key BETWEEN 100 and 110;
EXPLAIN (COSTS off) SELECT * FROM o_test50 WHERE value BETWEEN 200 and 210;
SELECT * FROM o_test50 WHERE value BETWEEN 200 and 210;
EXPLAIN (COSTS off) SELECT * FROM o_test50;
SELECT count(*) FROM o_test50;
TRUNCATE o_test50;

-- value is primary index
CREATE TABLE o_test51
(
	key int8 NOT NULL,
	value int8 NOT NULL,
	PRIMARY KEY(value)
) USING orioledb;
SELECT orioledb_tbl_indices('o_test51'::regclass);
INSERT INTO o_test51 SELECT 100 + i, 200 + i FROM generate_series(1, 100) AS i;
EXPLAIN (COSTS off) SELECT * FROM o_test51 WHERE key BETWEEN 100 and 110;
SELECT * FROM o_test51 WHERE key BETWEEN 100 and 110;
EXPLAIN (COSTS off) SELECT * FROM o_test51 WHERE value BETWEEN 200 and 210;
SELECT * FROM o_test51 WHERE value BETWEEN 200 and 210;
EXPLAIN (COSTS off) SELECT * FROM o_test51;
SELECT count(*) FROM o_test51;
TRUNCATE o_test51;

-- 2 fields as primary index
CREATE TABLE o_test52
(
	key int8 NOT NULL,
	value int8 NOT NULL,
	PRIMARY KEY(key, value)
) USING orioledb;
SELECT orioledb_tbl_indices('o_test52'::regclass);
INSERT INTO o_test52 SELECT 100 + i, 200 + i FROM generate_series(1, 100) AS i;
EXPLAIN (COSTS off) SELECT * FROM o_test52 WHERE key BETWEEN 100 and 110;
SELECT * FROM o_test52 WHERE key BETWEEN 100 and 110;

SET enable_seqscan = off;
EXPLAIN (COSTS off) SELECT * FROM o_test52 WHERE value BETWEEN 200 and 210;
SELECT * FROM o_test52 WHERE value BETWEEN 200 and 210;
RESET enable_seqscan;

EXPLAIN (COSTS off) SELECT * FROM o_test52;
SELECT count(*) FROM o_test52;
TRUNCATE o_test52;

-- key is primary index
CREATE TABLE o_test53
(
	key int8 NOT NULL,
	value int8 NOT NULL,
	PRIMARY KEY(key)
) USING orioledb;
SELECT orioledb_tbl_indices('o_test53'::regclass);
INSERT INTO o_test53 SELECT 100 + i, 200 + i FROM generate_series(1, 100) AS i;
EXPLAIN (COSTS off) SELECT * FROM o_test53 WHERE key BETWEEN 100 and 110;
SELECT * FROM o_test53 WHERE key BETWEEN 100 and 110;
EXPLAIN (COSTS off) SELECT * FROM o_test53 WHERE value BETWEEN 200 and 210;
SELECT * FROM o_test53 WHERE value BETWEEN 200 and 210;
EXPLAIN (COSTS off) SELECT * FROM o_test53;
SELECT count(*) FROM o_test53;
TRUNCATE o_test53;

-- key is primary index, value is secondary
CREATE TABLE o_test54
(
	key int8 NOT NULL,
	value int8,
	PRIMARY KEY(key)
) USING orioledb;
CREATE INDEX o_test54_sec ON o_test54 (value);
SELECT orioledb_tbl_indices('o_test54'::regclass);
INSERT INTO o_test54 SELECT 100 + i, 200 + i FROM generate_series(1, 100) AS i;
ANALYZE o_test54;
SET enable_seqscan = off;
EXPLAIN (COSTS off) SELECT * FROM o_test54 WHERE key BETWEEN 100 and 110;
SELECT * FROM o_test54 WHERE key BETWEEN 100 and 110;
EXPLAIN (COSTS off) SELECT * FROM o_test54 WHERE value BETWEEN 200 and 210;
SELECT * FROM o_test54 WHERE value BETWEEN 200 and 210;
EXPLAIN (COSTS off) SELECT value, key FROM o_test54 WHERE value BETWEEN 200 and 210;
SELECT value, key FROM o_test54 WHERE value BETWEEN 200 and 210;
RESET enable_seqscan;
EXPLAIN (COSTS off) SELECT * FROM o_test54;
SELECT count(*) FROM o_test54;
TRUNCATE o_test54;

-- value is primary index, key is secondary
CREATE TABLE o_test55
(
	key int8 NOT NULL,
	value int8 NOT NULL,
	PRIMARY KEY(value)
) USING orioledb;
CREATE UNIQUE INDEX o_test55_uniq ON o_test55(key);
SELECT orioledb_tbl_indices('o_test55'::regclass);
INSERT INTO o_test55 VALUES (1, 2);
EXPLAIN (COSTS OFF) SELECT * FROM o_test55 WHERE key = 1;
SELECT * FROM o_test55 WHERE key = 1;
-- fails, secondary unique index contains key = 1
INSERT INTO o_test55 VALUES (1, 3);
-- fails, primary index contains value = 2;
INSERT INTO o_test55 VALUES (3, 2);
-- success
INSERT INTO o_test55 VALUES (3, 4);
ANALYZE o_test55;
SELECT * FROM o_test55 WHERE key >= 1;

-- key is primary index (first unique)
CREATE TABLE o_test56
(
	key int8 NOT NULL,
	value int8,
	PRIMARY KEY (key)
) USING orioledb;
CREATE UNIQUE INDEX o_test56_uniq ON o_test56(value);
SELECT orioledb_tbl_indices('o_test56'::regclass);
INSERT INTO o_test56 VALUES (1, 1);
INSERT INTO o_test56 VALUES (3, 3);
EXPLAIN (COSTS OFF) SELECT * FROM o_test56 WHERE key = 1;
SELECT * FROM o_test56 WHERE key = 1;
EXPLAIN (COSTS OFF) SELECT * FROM o_test56 WHERE value = 3;
SELECT * FROM o_test56 WHERE value = 3;
-- fails, primary index contains key = 3;
UPDATE o_test56 SET key = 3 WHERE value = 1;
-- fails, secondary unique index contains value = 3;
UPDATE o_test56 SET value = 3 WHERE value = 1;
-- success
UPDATE o_test56 SET value = 2 WHERE value = 3;
UPDATE o_test56 SET key = 2 WHERE key = 1;
SELECT * FROM o_test56;
SELECT * FROM o_test56 WHERE value > 0;

-- three indices, value is primary
CREATE TABLE o_test57
(
	key int8 NOT NULL,
	value int8 NOT NULL,
	foo int8,
	PRIMARY KEY (value)
) USING orioledb;
CREATE UNIQUE INDEX o_test57_uniq ON o_test57(key);
CREATE INDEX o_test57_reg ON o_test57(foo);
SELECT orioledb_tbl_indices('o_test57'::regclass);

CREATE OR REPLACE FUNCTION smart_explain(sql TEXT) RETURNS SETOF TEXT AS $$
	DECLARE
		row RECORD;
		line text;
		indent integer;
		skip_indent integer;
		skip_start integer;
	BEGIN
		skip_indent := 0;
		skip_start := 0;
		FOR row IN EXECUTE sql LOOP
			line := row."QUERY PLAN";
			indent := length((regexp_match(line, '^ *'))[1]);
			IF line ~ '^ *->  Result' OR line ~ '^Result' THEN
				skip_indent := 6;
				skip_start := indent;
			ELSE
				IF indent >= skip_start THEN
					line := substr(line, skip_indent + 1);
				ELSE
					skip_indent := 0;
					skip_start := 0;
				END IF;
				RETURN NEXT line;
			END IF;
		END LOOP;
	END $$
LANGUAGE plpgsql;

-- three indices, (key, value) is primary
CREATE TABLE o_test58
(
	key int8 NOT NULL,
	value int8 NOT NULL,
	foo int8,
	bar int8,
	PRIMARY KEY(key, value)
) USING orioledb;
CREATE INDEX o_test58_reg1 ON o_test58(key);
CREATE INDEX o_test58_reg2 ON o_test58(foo);
SELECT orioledb_tbl_indices('o_test58'::regclass);
INSERT INTO o_test58 SELECT 100 + i, 200 + i, 300 + i, 400 + i FROM generate_series(1, 10) AS i;
CHECKPOINT;
SELECT orioledb_tbl_check('o_test58'::regclass);

EXPLAIN (COSTS off) SELECT * FROM o_test58;
EXPLAIN (COSTS off) SELECT * FROM o_test58 WHERE foo = 301;
EXPLAIN (COSTS off) SELECT * FROM o_test58 WHERE foo > 300 and foo < 400 and
												 bar = 300;
EXPLAIN (COSTS off) SELECT * FROM o_test58 WHERE bar = 200;
SELECT smart_explain(
'EXPLAIN (COSTS off) UPDATE o_test58 SET foo = 100 WHERE foo > 102 AND
														 foo < 400;');

UPDATE o_test58 SET foo = 100 WHERE foo > 102;
--SELECT orioledb_tbl_structure('o_test58'::regclass);

UPDATE o_test58 SET key = 100 WHERE foo > 100;
--SELECT orioledb_tbl_structure('o_test58'::regclass);

-- three indices, (pri1, pri2) is primary, sec1 and sec2 - secondary
CREATE TABLE o_test59
(
	sec1 int8 NOT NULL,
	pri1 int8 NOT NULL,
	pri2 int8 NOT NULL,
	sec2 int8,
	foo int8,
	PRIMARY KEY(pri1, pri2)
) USING orioledb;
CREATE INDEX o_test59_reg1 ON o_test59(sec1);
CREATE INDEX o_test59_reg2 ON o_test59(sec2);
EXPLAIN (COSTS off) SELECT * FROM o_test59 WHERE sec1 = 100;
EXPLAIN (COSTS off) SELECT * FROM o_test59 WHERE sec1 = 100 and pri1 > 200;
EXPLAIN (COSTS off) SELECT * FROM o_test59 WHERE sec1 = 100 and pri1 = 200;
EXPLAIN (COSTS off) SELECT * FROM o_test59 WHERE pri1 = 100;
EXPLAIN (COSTS off) SELECT * FROM o_test59 WHERE sec2 = 200;
EXPLAIN (COSTS off) SELECT * FROM o_test59 WHERE sec2 = 200 and pri1 = 100;

INSERT INTO o_test59 SELECT 100 + i, 200 + i, 300 + i, 400 + i, 500 + i FROM generate_series(1, 10) AS i;
--SELECT orioledb_tbl_structure('o_test59'::regclass);

-- update not index field
SELECT smart_explain(
'EXPLAIN (COSTS off) UPDATE o_test59 SET foo = 0 WHERE sec1 > 105 AND
													   sec1 < 200;');
UPDATE o_test59 SET foo = 0 WHERE sec1 > 105;
--SELECT orioledb_tbl_structure('o_test59'::regclass);

-- update only sec1 index field
SELECT smart_explain(
'EXPLAIN (COSTS off) UPDATE o_test59 SET sec1 = 100 WHERE sec2 > 405 and sec2 < 408;');
UPDATE o_test59 SET sec1 = 100 WHERE sec2 > 405 and sec2 < 408;
--SELECT orioledb_tbl_structure('o_test59'::regclass);

-- update primary index field
SELECT smart_explain(
'EXPLAIN (COSTS off) UPDATE o_test59 SET pri1 = 50 WHERE sec1 = 100;');
UPDATE o_test59 SET pri1 = 50 WHERE sec1 = 100;
--SELECT orioledb_tbl_structure('o_test59'::regclass);

-- 1 ctid index + 2 non-unique indices
CREATE TABLE o_test61
(
	key int8 NOT NULL,
	value int8 NOT NULL
) USING orioledb;
CREATE INDEX o_test61_reg1 ON o_test61(key);
CREATE INDEX o_test61_reg2 ON o_test61(value);
SELECT orioledb_tbl_indices('o_test61'::regclass);
INSERT INTO o_test61 SELECT 100 + i, 200 + i FROM generate_series(1, 100) AS i;
ANALYZE o_test61;
SET enable_seqscan = off;
EXPLAIN (COSTS off) SELECT * FROM o_test61 WHERE key BETWEEN 100 and 110;
SELECT * FROM o_test61 WHERE key BETWEEN 100 and 110;
EXPLAIN (COSTS off) SELECT * FROM o_test61 WHERE value BETWEEN 250 and 260;
SELECT * FROM o_test61 WHERE value BETWEEN 250 and 260;
RESET enable_seqscan;
EXPLAIN (COSTS off) SELECT count(*) FROM o_test61;
SELECT count(*) FROM o_test61;

-- primary key - first field
-- secondary key - second field DESC
CREATE TABLE o_test65
(
	val text NOT NULL,
	id int8 NOT NULL,
	PRIMARY KEY(val)
) USING orioledb;
CREATE INDEX o_test65_reg1 ON o_test65(id DESC);

INSERT INTO o_test65 SELECT i+1, i FROM generate_series(1, 60) AS i;
SELECT count(*) FROM o_test65;
SELECT id, val FROM o_test65 ORDER BY id;
SET enable_seqscan = off;
EXPLAIN (COSTS off) SELECT val, id FROM o_test65 ORDER BY id;
SELECT val, id FROM o_test65 ORDER BY id;
EXPLAIN (COSTS off) SELECT id, val FROM o_test65 ORDER BY id;
SELECT id, val FROM o_test65 ORDER BY id;
EXPLAIN (COSTS off) SELECT id, val FROM o_test65 ORDER BY id DESC;
SELECT id, val FROM o_test65 ORDER BY id DESC;
EXPLAIN (COSTS off) SELECT id, val FROM o_test65 WHERE id = 30;
SELECT id, val FROM o_test65 WHERE id = 30;
EXPLAIN (COSTS off) SELECT id, val FROM o_test65 WHERE id <= 30 AND id >= 1;
SELECT id, val FROM o_test65 WHERE id <= 30 AND id >= 1;
EXPLAIN (COSTS off) SELECT id, val FROM o_test65 WHERE id >= 30 AND id < 100;
SELECT id, val FROM o_test65 WHERE id >= 30 AND id < 100;
EXPLAIN (COSTS off) SELECT id, val FROM o_test65 WHERE id <= 30 AND id > 15;
SELECT id, val FROM o_test65 WHERE id <= 30 AND id > 15;
EXPLAIN (COSTS off) SELECT id, val FROM o_test65 WHERE id >= 30 AND id < 45;
SELECT id, val FROM o_test65 WHERE id >= 30 AND id < 45;
EXPLAIN (COSTS off) SELECT id, val FROM o_test65 WHERE id <= 30 OR id > 45;
SELECT id, val FROM o_test65 WHERE id <= 30 OR id > 45;
EXPLAIN (COSTS off) SELECT id, val FROM o_test65 WHERE id >= 30 OR id < 15;
SELECT id, val FROM o_test65 WHERE id >= 30 OR id < 15;
RESET enable_seqscan;

-- 2 fields secondary index
CREATE TABLE test66
(
	idi int4 NOT NULL,
	idv varchar NOT NULL,
	PRIMARY KEY (idi, idv)
);

INSERT INTO test66
	SELECT i, j::text||k
	FROM generate_series(1,3) as i,
	     generate_series(1,3) as j,
	     generate_series(1,3) as k
	WHERE (j+k)%4 <> 0;

CREATE TABLE o_test66
(
	idi int4 NOT NULL,
	idp int4 NOT NULL,
	idv varchar NOT NULL,
	PRIMARY KEY (idp)
) USING orioledb;
CREATE INDEX o_test66_reg1 ON o_test66(idi, idv);

INSERT INTO o_test66
	SELECT i, i * 100 + j * 10 + k, j::text||k
	FROM generate_series(1,3) as i,
	     generate_series(1,3) as j,
	     generate_series(1,3) as k;
ANALYZE o_test66;
SELECT count(*) FROM o_test66;
SELECT idi, idv FROM o_test66;
SET enable_seqscan = off;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 ORDER BY idi;
SELECT idi, idv FROM o_test66 ORDER BY idi;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 ORDER BY idi DESC;
SELECT idi, idv FROM o_test66 ORDER BY idi DESC;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 ORDER BY idi, idv;
SELECT idi, idv FROM o_test66 ORDER BY idi, idv;

EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 ORDER BY idi DESC, idv;
SELECT idi, idv FROM o_test66 ORDER BY idi DESC, idv;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 ORDER BY idi, idv DESC;
SELECT idi, idv FROM o_test66 ORDER BY idi, idv DESC;

EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 ORDER BY idi DESC, idv DESC;
SELECT idi, idv FROM o_test66 ORDER BY idi DESC, idv DESC;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE idi = 2;
SELECT idi, idv FROM o_test66 WHERE idi = 2;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE idv = '22';
SELECT idi, idv FROM o_test66 WHERE idv = '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE idi = 2 AND idv = '22';
SELECT idi, idv FROM o_test66 WHERE idi = 2 AND idv = '22';

-- Test Result node processing
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE idi = 2 AND idi = 1;
SELECT idi, idv FROM o_test66 WHERE idi = 2 AND idi = 1;

EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE idi = 2 AND idv > '22';
SELECT idi, idv FROM o_test66 WHERE idi = 2 AND idv > '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE idi = 2 AND idv < '22';
SELECT idi, idv FROM o_test66 WHERE idi = 2 AND idv < '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE idi = 2 AND idv >= '22';
SELECT idi, idv FROM o_test66 WHERE idi = 2 AND idv >= '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE idi = 2 AND idv <= '22';
SELECT idi, idv FROM o_test66 WHERE idi = 2 AND idv <= '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE idi = 2 AND idv >= '12' AND idv <= '22';
SELECT idi, idv FROM o_test66 WHERE idi = 2 AND idv >= '12' AND idv <= '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE idi = 2 AND idv > '12' AND idv <= '22';
SELECT idi, idv FROM o_test66 WHERE idi = 2 AND idv > '12' AND idv <= '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE idi = 2 AND idv >= '12' AND idv < '22';
SELECT idi, idv FROM o_test66 WHERE idi = 2 AND idv >= '12' AND idv < '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE idi = 2 AND idv > '12' AND idv < '22';
SELECT idi, idv FROM o_test66 WHERE idi = 2 AND idv > '12' AND idv < '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE idi = 2 AND (idv <= '12' OR idv >= '22');
SELECT idi, idv FROM o_test66 WHERE idi = 2 AND (idv <= '12' OR idv >= '22');
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE idi = 2 AND (idv < '12' OR idv >= '22');
SELECT idi, idv FROM o_test66 WHERE idi = 2 AND (idv < '12' OR idv >= '22');
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE idi = 2 AND (idv <= '12' OR idv > '22');
SELECT idi, idv FROM o_test66 WHERE idi = 2 AND (idv <= '12' OR idv > '22');
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE idi = 2 AND (idv < '12' OR idv > '22');
SELECT idi, idv FROM o_test66 WHERE idi = 2 AND (idv < '12' OR idv > '22');
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE idi = 2 AND (idv < '12' AND idv > '22');
SELECT idi, idv FROM o_test66 WHERE idi = 2 AND (idv < '12' AND idv > '22');

EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE idi = 2 AND idv IN ('12', '22');
SELECT idi, idv FROM o_test66 WHERE idi = 2 AND idv IN ('12', '22');
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE idi IN (2, 4) AND idv IN ('12', '22');
SELECT idi, idv FROM o_test66 WHERE idi IN (2, 4) AND idv IN ('12', '22');
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE (idi = 2 AND idv = '12') OR (idi = 4 AND idv = '2_3');
SELECT idi, idv FROM o_test66 WHERE (idi = 2 AND idv = '12') OR (idi = 4 AND idv = '2_3');
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE idi > 1 AND
														idi < 100 AND
														idv < '22';
SELECT idi, idv FROM o_test66 WHERE idi > 1 AND
									idi < 100 AND
									idv < '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE idi > 1 AND
									idi < 100 AND
									idv > '22';
SELECT idi, idv FROM o_test66 WHERE idi > 1 AND
									idi < 100 AND
									idv > '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE idi > 1 AND idv = '22';
SELECT idi, idv FROM o_test66 WHERE idi > 1 AND idv = '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE idi < 3 AND
									idi > 0 AND
									idv < '22';
SELECT idi, idv FROM o_test66 WHERE idi < 3 AND
									idi > 0 AND
									idv < '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE idi < 3 AND
									idi > 0 AND
									idv > '22';
SELECT idi, idv FROM o_test66 WHERE idi < 3  AND
									idi > 0 AND
									idv > '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE idi < 3 AND idv = '22';
SELECT idi, idv FROM o_test66 WHERE idi < 3 AND idv = '22';

EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE idi > 1 AND idv IN ('12', '22');
SELECT idi, idv FROM o_test66 WHERE idi > 1 AND idv IN ('12', '22');

EXPLAIN (COSTS off) SELECT idi, idv FROM o_test66 WHERE idi > 1 AND idv IN ('12', '22') ORDER BY idi;
SELECT idi, idv FROM o_test66 WHERE idi > 1 AND idv IN ('12', '22') ORDER BY idi;

RESET enable_seqscan;

EXPLAIN (COSTS off) SELECT * FROM test66 JOIN o_test66 USING(idi, idv);
SELECT * FROM test66 JOIN o_test66 USING(idi, idv);
set enable_nestloop=off;
EXPLAIN (COSTS off) SELECT * FROM test66 JOIN o_test66 USING(idi, idv);
SELECT * FROM test66 JOIN o_test66 USING(idi, idv);
set enable_hashjoin=off;
EXPLAIN (COSTS off) SELECT * FROM test66 JOIN o_test66 USING(idi, idv);
SELECT * FROM test66 JOIN o_test66 USING(idi, idv);
set enable_nestloop=on;
set enable_hashjoin=on;

-- 2 field secondary index with second field desc
CREATE TABLE o_test67
(
	idi int4 NOT NULL,
	idp int4 NOT NULL,
	idv varchar NOT NULL,
	PRIMARY KEY (idp)
) USING orioledb;
CREATE INDEX o_test67_reg1 ON o_test67(idi, idv DESC);

INSERT INTO o_test67
	SELECT i, i * 100 + j * 10 + k, j::text||k
	FROM generate_series(1,3) as i,
	     generate_series(1,3) as j,
	     generate_series(1,3) as k;
ANALYZE o_test67;
SELECT count(*) FROM o_test67;
SELECT idi, idv FROM o_test67;
SET enable_seqscan = off;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 ORDER BY idi;
SELECT idi, idv FROM o_test67 ORDER BY idi;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 ORDER BY idi DESC;
SELECT idi, idv FROM o_test67 ORDER BY idi DESC;
RESET enable_seqscan;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 ORDER BY idi, idv;
SELECT idi, idv FROM o_test67 ORDER BY idi, idv;
SET enable_seqscan = off;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 ORDER BY idi DESC, idv;
SELECT idi, idv FROM o_test67 ORDER BY idi DESC, idv;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 ORDER BY idi, idv DESC;
SELECT idi, idv FROM o_test67 ORDER BY idi, idv DESC;
RESET enable_seqscan;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 ORDER BY idi DESC, idv DESC;
SELECT idi, idv FROM o_test67 ORDER BY idi DESC, idv DESC;
SET enable_seqscan = off;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 WHERE idi = 2;
SELECT idi, idv FROM o_test67 WHERE idi = 2;
RESET enable_seqscan;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 WHERE idv = '22';
SELECT idi, idv FROM o_test67 WHERE idv = '22';
SET enable_seqscan = off;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 WHERE idi = 2 AND idv = '22';
SELECT idi, idv FROM o_test67 WHERE idi = 2 AND idv = '22';

EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 WHERE idi = 2 AND idv > '22';
SELECT idi, idv FROM o_test67 WHERE idi = 2 AND idv > '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 WHERE idi = 2 AND idv < '22';
SELECT idi, idv FROM o_test67 WHERE idi = 2 AND idv < '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 WHERE idi = 2 AND idv >= '22';
SELECT idi, idv FROM o_test67 WHERE idi = 2 AND idv >= '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 WHERE idi = 2 AND idv <= '22';
SELECT idi, idv FROM o_test67 WHERE idi = 2 AND idv <= '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 WHERE idi = 2 AND idv >= '12' AND idv <= '22';
SELECT idi, idv FROM o_test67 WHERE idi = 2 AND idv >= '12' AND idv <= '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 WHERE idi = 2 AND idv > '12' AND idv <= '22';
SELECT idi, idv FROM o_test67 WHERE idi = 2 AND idv > '12' AND idv <= '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 WHERE idi = 2 AND idv >= '12' AND idv < '22';
SELECT idi, idv FROM o_test67 WHERE idi = 2 AND idv >= '12' AND idv < '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 WHERE idi = 2 AND idv > '12' AND idv < '22';
SELECT idi, idv FROM o_test67 WHERE idi = 2 AND idv > '12' AND idv < '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 WHERE idi = 2 AND (idv <= '12' OR idv >= '22');
SELECT idi, idv FROM o_test67 WHERE idi = 2 AND (idv <= '12' OR idv >= '22');
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 WHERE idi = 2 AND (idv < '12' OR idv >= '22');
SELECT idi, idv FROM o_test67 WHERE idi = 2 AND (idv < '12' OR idv >= '22');
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 WHERE idi = 2 AND (idv <= '12' OR idv > '22');
SELECT idi, idv FROM o_test67 WHERE idi = 2 AND (idv <= '12' OR idv > '22');
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 WHERE idi = 2 AND (idv < '12' OR idv > '22');
SELECT idi, idv FROM o_test67 WHERE idi = 2 AND (idv < '12' OR idv > '22');
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 WHERE idi = 2 AND (idv < '12' AND idv > '22');
SELECT idi, idv FROM o_test67 WHERE idi = 2 AND (idv < '12' AND idv > '22');

EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 WHERE idi = 2 AND idv IN ('12', '22');
SELECT idi, idv FROM o_test67 WHERE idi = 2 AND idv IN ('12', '22');
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 WHERE idi IN (2, 4) AND idv IN ('12', '22');
SELECT idi, idv FROM o_test67 WHERE idi IN (2, 4) AND idv IN ('12', '22');
RESET enable_seqscan;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 WHERE (idi = 2 AND idv = '12') OR (idi = 4 AND idv = '2_3');
SELECT idi, idv FROM o_test67 WHERE (idi = 2 AND idv = '12') OR (idi = 4 AND idv = '2_3');
SET enable_seqscan = off;

EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 WHERE idi > 1 AND
														idi < 100 AND
														idv < '22';
SELECT idi, idv FROM o_test67 WHERE idi > 1 AND idi < 100 AND idv < '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 WHERE idi > 1 AND
														idi < 100 AND
														idv > '22';
SELECT idi, idv FROM o_test67 WHERE idi > 1 AND idi < 100 AND idv > '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 WHERE idi > 1 AND idv = '22';
SELECT idi, idv FROM o_test67 WHERE idi > 1 AND idv = '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 WHERE idi < 3 AND
														idi > 0 AND
														idv < '22';
SELECT idi, idv FROM o_test67 WHERE idi < 3 AND idi > 0 AND idv < '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 WHERE idi < 3 AND
														idi > 0 AND
														idv > '22';
SELECT idi, idv FROM o_test67 WHERE idi < 3 AND idi > 0 AND idv > '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 WHERE idi < 3 AND idv = '22';
SELECT idi, idv FROM o_test67 WHERE idi < 3 AND idv = '22';

EXPLAIN (COSTS off) SELECT idi, idv FROM o_test67 WHERE idi > 1 AND idv IN ('12', '22');
SELECT idi, idv FROM o_test67 WHERE idi > 1 AND idv IN ('12', '22');

RESET enable_seqscan;
EXPLAIN (COSTS off) SELECT * FROM test66 JOIN o_test67 USING(idi, idv);
SELECT * FROM test66 JOIN o_test67 USING(idi, idv);
set enable_nestloop=off;
EXPLAIN (COSTS off) SELECT * FROM test66 JOIN o_test67 USING(idi, idv);
SELECT * FROM test66 JOIN o_test67 USING(idi, idv);
set enable_hashjoin=off;
EXPLAIN (COSTS off) SELECT * FROM test66 JOIN o_test67 USING(idi, idv);
SELECT * FROM test66 JOIN o_test67 USING(idi, idv);
set enable_nestloop=on;
set enable_hashjoin=on;

-- 2 field secondary index with different field order and first field desc
CREATE TABLE o_test68
(
	idv varchar NOT NULL,
	idp int4 NOT NULL,
	idi int4 NOT NULL,
	PRIMARY KEY(idp)
) USING orioledb;
CREATE INDEX o_test68_reg1 ON o_test68(idi DESC, idv);

INSERT INTO o_test68
	SELECT j::text||k, i * 100 + j * 10 + k, i
	FROM generate_series(1,3) as i,
	     generate_series(1,3) as j,
	     generate_series(1,3) as k;
ANALYZE o_test68;
SELECT count(*) FROM o_test68;
SELECT idi, idv FROM o_test68;
SET enable_seqscan = off;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 ORDER BY idi;
SELECT idi, idv FROM o_test68 ORDER BY idi;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 ORDER BY idi DESC;
SELECT idi, idv FROM o_test68 ORDER BY idi DESC;
RESET enable_seqscan;

SET enable_seqscan = off;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 ORDER BY idi, idv;
SELECT idi, idv FROM o_test68 ORDER BY idi, idv;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 ORDER BY idi DESC, idv;
SELECT idi, idv FROM o_test68 ORDER BY idi DESC, idv;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 ORDER BY idi, idv DESC;
SELECT idi, idv FROM o_test68 ORDER BY idi, idv DESC;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 ORDER BY idi DESC, idv DESC;
SELECT idi, idv FROM o_test68 ORDER BY idi DESC, idv DESC;

EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 WHERE idi = 2;
SELECT idi, idv FROM o_test68 WHERE idi = 2;
RESET enable_seqscan;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 WHERE idv = '22';
SELECT idi, idv FROM o_test68 WHERE idv = '22';
SET enable_seqscan = off;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 WHERE idi = 2 AND idv = '22';
SELECT idi, idv FROM o_test68 WHERE idi = 2 AND idv = '22';

EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 WHERE idi = 2 AND idv > '22';
SELECT idi, idv FROM o_test68 WHERE idi = 2 AND idv > '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 WHERE idi = 2 AND idv < '22';
SELECT idi, idv FROM o_test68 WHERE idi = 2 AND idv < '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 WHERE idi = 2 AND idv >= '22';
SELECT idi, idv FROM o_test68 WHERE idi = 2 AND idv >= '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 WHERE idi = 2 AND idv <= '22';
SELECT idi, idv FROM o_test68 WHERE idi = 2 AND idv <= '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 WHERE idi = 2 AND idv >= '12' AND idv <= '22';
SELECT idi, idv FROM o_test68 WHERE idi = 2 AND idv >= '12' AND idv <= '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 WHERE idi = 2 AND idv > '12' AND idv <= '22';
SELECT idi, idv FROM o_test68 WHERE idi = 2 AND idv > '12' AND idv <= '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 WHERE idi = 2 AND idv >= '12' AND idv < '22';
SELECT idi, idv FROM o_test68 WHERE idi = 2 AND idv >= '12' AND idv < '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 WHERE idi = 2 AND idv > '12' AND idv < '22';
SELECT idi, idv FROM o_test68 WHERE idi = 2 AND idv > '12' AND idv < '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 WHERE idi = 2 AND (idv <= '12' OR idv >= '22');
SELECT idi, idv FROM o_test68 WHERE idi = 2 AND (idv <= '12' OR idv >= '22');
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 WHERE idi = 2 AND (idv < '12' OR idv >= '22');
SELECT idi, idv FROM o_test68 WHERE idi = 2 AND (idv < '12' OR idv >= '22');
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 WHERE idi = 2 AND (idv <= '12' OR idv > '22');
SELECT idi, idv FROM o_test68 WHERE idi = 2 AND (idv <= '12' OR idv > '22');
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 WHERE idi = 2 AND (idv < '12' OR idv > '22');
SELECT idi, idv FROM o_test68 WHERE idi = 2 AND (idv < '12' OR idv > '22');
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 WHERE idi = 2 AND (idv < '12' AND idv > '22');
SELECT idi, idv FROM o_test68 WHERE idi = 2 AND (idv < '12' AND idv > '22');

EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 WHERE idi = 2 AND idv IN ('12', '22');
SELECT idi, idv FROM o_test68 WHERE idi = 2 AND idv IN ('12', '22');
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 WHERE idi IN (2, 4) AND idv IN ('12', '22');
SELECT idi, idv FROM o_test68 WHERE idi IN (2, 4) AND idv IN ('12', '22');
RESET enable_seqscan;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 WHERE (idi = 2 AND idv = '12') OR (idi = 4 AND idv = '2_3');
SELECT idi, idv FROM o_test68 WHERE (idi = 2 AND idv = '12') OR (idi = 4 AND idv = '2_3');
SET enable_seqscan = off;

EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 WHERE idi > 1 AND
														idi < 100 AND
														idv < '22';
SELECT idi, idv FROM o_test68 WHERE idi > 1 AND idi < 100 AND idv < '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 WHERE idi > 1 AND
														idi < 100 AND
														idv > '22';
SELECT idi, idv FROM o_test68 WHERE idi > 1 AND idi < 100 AND idv > '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 WHERE idi > 1 AND idv = '22';
SELECT idi, idv FROM o_test68 WHERE idi > 1 AND idv = '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 WHERE idi < 3 AND
														idi > 0 AND
														idv < '22';
SELECT idi, idv FROM o_test68 WHERE idi < 3 AND idi > 0 AND idv < '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 WHERE idi < 3 AND
														idi > 0 AND
														idv > '22';
SELECT idi, idv FROM o_test68 WHERE idi < 3 AND idi > 0 AND idv > '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 WHERE idi < 3 AND idv = '22';
SELECT idi, idv FROM o_test68 WHERE idi < 3 AND idv = '22';

EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 WHERE idi > 1 AND idv IN ('12', '22');
SELECT idi, idv FROM o_test68 WHERE idi > 1 AND idv IN ('12', '22');

EXPLAIN (COSTS off) SELECT idi, idv FROM o_test68 WHERE idi > 1 AND idv IN ('12', '22') ORDER BY idi;
SELECT idi, idv FROM o_test68 WHERE idi > 1 AND idv IN ('12', '22') ORDER BY idi;

RESET enable_seqscan;
EXPLAIN (COSTS off) SELECT * FROM test66 JOIN o_test68 USING(idi, idv);
SELECT * FROM test66 JOIN o_test68 USING(idi, idv);
set enable_nestloop=off;
EXPLAIN (COSTS off) SELECT * FROM test66 JOIN o_test68 USING(idi, idv);
SELECT * FROM test66 JOIN o_test68 USING(idi, idv);
set enable_hashjoin=off;
EXPLAIN (COSTS off) SELECT * FROM test66 JOIN o_test68 USING(idi, idv);
SELECT * FROM test66 JOIN o_test68 USING(idi, idv);
set enable_nestloop=on;
set enable_hashjoin=on;

-- 2 field sk with text field first
CREATE TABLE o_test69
(
	idv varchar NOT NULL,
	idi int4 NOT NULL,
	idp int4 NOT NULL,
	PRIMARY KEY(idp)
) USING orioledb;
CREATE INDEX o_test69_reg1 ON o_test69(idv, idi);

INSERT INTO o_test69
	SELECT j::text||k, i, 100 * i + 10 * j + k
	FROM generate_series(1,3) as i,
	     generate_series(1,3) as j,
	     generate_series(1,3) as k;
ANALYZE o_test69;
SELECT count(*) FROM o_test69;
SELECT idi, idv FROM o_test69;
SET enable_seqscan = off;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 ORDER BY idv;
SELECT idi, idv FROM o_test69 ORDER BY idv;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 ORDER BY idv DESC;
SELECT idi, idv FROM o_test69 ORDER BY idv DESC;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 ORDER BY idv, idi;
SELECT idi, idv FROM o_test69 ORDER BY idv, idi;

EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 ORDER BY idv DESC, idi;
SELECT idi, idv FROM o_test69 ORDER BY idv DESC, idi;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 ORDER BY idv, idi DESC;
SELECT idi, idv FROM o_test69 ORDER BY idv, idi DESC;

EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 ORDER BY idv DESC, idi DESC;
SELECT idi, idv FROM o_test69 ORDER BY idv DESC, idi DESC;
RESET enable_seqscan;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 WHERE idi = 2;
SELECT idi, idv FROM o_test69 WHERE idi = 2;
SET enable_seqscan = off;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 WHERE idv = '22';
SELECT idi, idv FROM o_test69 WHERE idv = '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 WHERE idi = 2 AND idv = '22';
SELECT idi, idv FROM o_test69 WHERE idi = 2 AND idv = '22';

EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 WHERE idi = 2 AND idv > '22';
SELECT idi, idv FROM o_test69 WHERE idi = 2 AND idv > '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 WHERE idi = 2 AND idv < '22';
SELECT idi, idv FROM o_test69 WHERE idi = 2 AND idv < '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 WHERE idi = 2 AND idv >= '22';
SELECT idi, idv FROM o_test69 WHERE idi = 2 AND idv >= '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 WHERE idi = 2 AND idv <= '22';
SELECT idi, idv FROM o_test69 WHERE idi = 2 AND idv <= '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 WHERE idi = 2 AND idv >= '12' AND idv <= '22';
SELECT idi, idv FROM o_test69 WHERE idi = 2 AND idv >= '12' AND idv <= '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 WHERE idi = 2 AND idv > '12' AND idv <= '22';
SELECT idi, idv FROM o_test69 WHERE idi = 2 AND idv > '12' AND idv <= '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 WHERE idi = 2 AND idv >= '12' AND idv < '22';
SELECT idi, idv FROM o_test69 WHERE idi = 2 AND idv >= '12' AND idv < '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 WHERE idi = 2 AND idv > '12' AND idv < '22';
SELECT idi, idv FROM o_test69 WHERE idi = 2 AND idv > '12' AND idv < '22';

EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 WHERE idi = 2 AND (idv <= '12' OR idv >= '22') ORDER BY idv;
SELECT idi, idv FROM o_test69 WHERE idi = 2 AND (idv <= '12' OR idv >= '22') ORDER BY idv;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 WHERE idi = 2 AND (idv < '12' OR idv >= '22') ORDER BY idv;
SELECT idi, idv FROM o_test69 WHERE idi = 2 AND (idv < '12' OR idv >= '22') ORDER BY idv;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 WHERE idi = 2 AND (idv <= '12' OR idv > '22') ORDER BY idv;
SELECT idi, idv FROM o_test69 WHERE idi = 2 AND (idv <= '12' OR idv > '22') ORDER BY idv;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 WHERE idi = 2 AND (idv < '12' OR idv > '22') ORDER BY idv;
SELECT idi, idv FROM o_test69 WHERE idi = 2 AND (idv < '12' OR idv > '22') ORDER BY idv;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 WHERE idi = 2 AND (idv < '12' AND idv > '22') ORDER BY idv;
SELECT idi, idv FROM o_test69 WHERE idi = 2 AND (idv < '12' AND idv > '22') ORDER BY idv;

EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 WHERE idi = 2 AND idv IN ('12', '22');
SELECT idi, idv FROM o_test69 WHERE idi = 2 AND idv IN ('12', '22');
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 WHERE idi IN (2, 4) AND idv IN ('12', '22');
SELECT idi, idv FROM o_test69 WHERE idi IN (2, 4) AND idv IN ('12', '22');
RESET enable_seqscan;
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 WHERE (idi = 2 AND idv = '12') OR (idi = 4 AND idv = '2_3');
SELECT idi, idv FROM o_test69 WHERE (idi = 2 AND idv = '12') OR (idi = 4 AND idv = '2_3');
SET enable_seqscan = off;

EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 WHERE idi > 1 AND
														idi < 100 AND
														idv < '22';
SELECT idi, idv FROM o_test69 WHERE idi > 1 AND idv < '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 WHERE idi > 1 AND
														idi < 100 AND
														idv > '22';
SELECT idi, idv FROM o_test69 WHERE idi > 1 AND idi < 100 AND idv > '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 WHERE idi > 1 AND idv = '22';
SELECT idi, idv FROM o_test69 WHERE idi > 1 AND idi < 100 AND idv = '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 WHERE idi < 3 AND
														idi > 0 AND
														idv < '22';
SELECT idi, idv FROM o_test69 WHERE idi < 3 AND idi > 0 AND idv < '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 WHERE idi < 3 AND
														idi > 0 AND
														idv > '22';
SELECT idi, idv FROM o_test69 WHERE idi < 3 AND idi > 0 AND idv > '22';
EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 WHERE idi < 3 AND idv = '22';
SELECT idi, idv FROM o_test69 WHERE idi < 3 AND idv = '22';

EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 WHERE idi > 1 AND idv IN ('12', '22');
SELECT idi, idv FROM o_test69 WHERE idi > 1 AND idv IN ('12', '22');

EXPLAIN (COSTS off) SELECT idi, idv FROM o_test69 WHERE idi > 1 AND idv IN ('12', '22') ORDER BY idi;
SELECT idi, idv FROM o_test69 WHERE idi > 1 AND idv IN ('12', '22') ORDER BY idi;

RESET enable_seqscan;
EXPLAIN (COSTS off) SELECT * FROM test66 JOIN o_test69 USING(idi, idv);
SELECT * FROM test66 JOIN o_test69 USING(idi, idv);
set enable_nestloop=off;
EXPLAIN (COSTS off) SELECT * FROM test66 JOIN o_test69 USING(idi, idv);
SELECT * FROM test66 JOIN o_test69 USING(idi, idv);
set enable_hashjoin=off;
EXPLAIN (COSTS off) SELECT * FROM test66 JOIN o_test69 USING(idi, idv);
SELECT * FROM test66 JOIN o_test69 USING(idi, idv);
set enable_nestloop=on;
set enable_hashjoin=on;

CREATE TABLE o_test70
(
	key int8 not null,
	value int8,
	PRIMARY KEY(key)
) USING orioledb;
CREATE INDEX o_test70_reg ON o_test70(value);

-- Test page split
INSERT INTO o_test70 SELECT i, i + 1 FROM generate_series(1, 1000, 4) AS i;
INSERT INTO o_test70 SELECT i, i + 1 FROM generate_series(1000, 1, -4) AS i;
INSERT INTO o_test70 SELECT i, i + 1 FROM generate_series(999, 1, -4) AS i;
INSERT INTO o_test70 SELECT i, i + 1 FROM generate_series(998, 1, -4) AS i;
SELECT (SELECT array_agg(key) FROM o_test70) =
       (SELECT array_agg(i)::int8[] FROM generate_series(1, 1000) as i);
SELECT (SELECT array_agg(value) FROM o_test70) =
       (SELECT array_agg(i+1)::int8[] FROM generate_series(1, 1000) as i);

SELECT count(*)
	FROM o_test70,
	     (SELECT array_agg(i) as keys FROM generate_series(1, 1000) as i) t
	WHERE key = ANY (keys);
TRUNCATE o_test70;

-- Test rollback for upsert
INSERT INTO o_test70 SELECT i, i + 1 FROM generate_series(1, 20, 1) AS i;
SELECT value FROM o_test70 WHERE key = 1;
--SELECT orioledb_tbl_structure('o_test70'::regclass);
BEGIN;
UPDATE o_test70 SET value = value + 2 WHERE key = 1;
--SELECT orioledb_tbl_structure('o_test70'::regclass);
ROLLBACK;
--SELECT orioledb_tbl_structure('o_test70'::regclass);
SELECT value FROM o_test70 WHERE key = 1;
BEGIN;
UPDATE o_test70 SET value = value + 2 WHERE key = 1;
UPDATE o_test70 SET value = value + 2 WHERE key = 1;
--SELECT orioledb_tbl_structure('o_test70'::regclass);
ROLLBACK;
--SELECT orioledb_tbl_structure('o_test70'::regclass);
SELECT value FROM o_test70 WHERE key = 1;

-- Test for key update
UPDATE o_test70 SET key = 1001 WHERE key = 1;
SELECT key, value FROM o_test70 WHERE key = 1 OR key = 1001;
--SELECT orioledb_tbl_structure('o_test70'::regclass);

-- Test split bug
TRUNCATE o_test70;
INSERT INTO o_test70 SELECT i, i + 1 FROM generate_series(1, 100, 4) AS i;
DELETE FROM o_test70 WHERE key % 4 = 1;
INSERT INTO o_test70 SELECT i, i + 1 FROM generate_series(2, 100, 4) AS i;
SELECT sum(key), sum(value), count(*) FROM o_test70;
--SELECT orioledb_tbl_structure('o_test70'::regclass);
TRUNCATE o_test70;

CREATE TABLE o_test71
(
	idf varchar NOT NULL,
	ids int4 NOT NULL,
	idt int4 NOT NULL,
	PRIMARY KEY (ids, idt)
) USING orioledb;
CREATE UNIQUE INDEX o_test71_uniq ON o_test71 (idf, idt);
SELECT orioledb_tbl_indices('o_test71'::regclass);
INSERT INTO o_test71 VALUES (1, 2, 3);
SELECT * FROM o_test71 WHERE idf = '1';
UPDATE o_test71 SET ids = 4 WHERE idf = '1';
SELECT * FROM o_test71;
SELECT * FROM o_test71 WHERE idf >= '1';

-- compressed index
CREATE TABLE o_test72
(
	key int8 NOT NULL,
	value int8 NOT NULL
) USING orioledb;
CREATE UNIQUE INDEX o_test72_uniq ON o_test72(value) WITH (compress);
SELECT orioledb_tbl_indices('o_test72'::regclass);
TRUNCATE o_test72;

-- compressed index with invalid compression lvl
CREATE TABLE o_test73
(
	key int8 NOT NULL,
	value int8 NOT NULL
) USING orioledb;
CREATE UNIQUE INDEX o_test73_uniq ON o_test73(value) WITH (compress = -50);
CREATE UNIQUE INDEX o_test73_uniq ON o_test73(value) WITH (compress = 500);
-- compressed index with valid compression lvl
CREATE UNIQUE INDEX o_test73_uniq ON o_test73(value) WITH (compress = 11);

SELECT orioledb_tbl_indices('o_test73'::regclass);
TRUNCATE o_test73;

-- invalid toast compression
CREATE TABLE o_test74
(
	key int8 NOT NULL,
	value text NOT NULL,
	PRIMARY KEY(key)
) USING orioledb WITH (toast_compress = -10);

CREATE TABLE o_test74
(
	key int8 NOT NULL,
	value text NOT NULL,
	PRIMARY KEY(key)
) USING orioledb WITH (toast_compress = 1000);

-- valid default toast compression
CREATE TABLE o_test74
(
	key int8 NOT NULL,
	value text NOT NULL,
	PRIMARY KEY(key)
) USING orioledb WITH (toast_compress);
SELECT orioledb_tbl_indices('o_test74'::regclass);

-- a valid toast compression
CREATE TABLE o_test75
(
	key int8 NOT NULL,
	value text NOT NULL,
	PRIMARY KEY(key)
) USING orioledb WITH (toast_compress = 11);
SELECT orioledb_tbl_indices('o_test75'::regclass);

-- a valid default compression
CREATE TABLE o_test76
(
	key int8 NOT NULL,
	value text NOT NULL,
	PRIMARY KEY(key)
) USING orioledb WITH (compress = 9);
CREATE UNIQUE INDEX o_test76_uniq ON o_test76 (key) WITH (compress);
SELECT orioledb_tbl_indices('o_test76'::regclass);

-- a valid default compression
CREATE TABLE o_test77
(
	key int8 NOT NULL,
	value text NOT NULL
) USING orioledb WITH (compress = 9);
CREATE INDEX o_test77_reg1 ON o_test77 (key);
CREATE INDEX o_test77_reg2 ON o_test77 (key);
SELECT orioledb_tbl_indices('o_test77'::regclass);

-- valid ctid compression
CREATE TABLE o_test78
(
	key int8 NOT NULL,
	value text NOT NULL
) USING orioledb WITH (primary_compress = 12);
CREATE INDEX o_test78_reg ON o_test78 (key);
SELECT orioledb_tbl_indices('o_test78'::regclass);

-- valid ctid compression
CREATE TABLE o_test79
(
	key int8 NOT NULL,
	value text NOT NULL
) USING orioledb WITH (primary_compress = 7);
SELECT orioledb_tbl_indices('o_test79'::regclass);

--- array index
CREATE TABLE o_test80
(
	arr integer[] NOT NULL,
	PRIMARY KEY (arr)
) USING orioledb;

BEGIN;
INSERT INTO o_test80 VALUES ('{1, 2}');
COMMIT;
INSERT INTO o_test80 VALUES ('{2, 3, 4}');
SELECT * FROM o_test80;
DROP TABLE o_test80;

-- disable compression value
CREATE TABLE o_test81
(
	key int8 NOT NULL,
	value text NOT NULL
) USING orioledb WITH (primary_compress = -1);
SELECT orioledb_tbl_indices('o_test81'::regclass);
DROP TABLE o_test81;

CREATE TABLE o_test81
(
	key int8 NOT NULL,
	value text NOT NULL
) USING orioledb WITH (compress = -1);
SELECT orioledb_tbl_indices('o_test81'::regclass);
DROP TABLE o_test81;

CREATE TABLE o_test81
(
	key int8 NOT NULL,
	value text NOT NULL,
	PRIMARY KEY (key)
) USING orioledb WITH (toast_compress = -1);
SELECT orioledb_tbl_indices('o_test81'::regclass);
DROP TABLE o_test81;

CREATE TABLE o_test81
(
	key int8 NOT NULL,
	value int8 NOT NULL,
	PRIMARY KEY (value)
) USING orioledb WITH (compress = -1);
SELECT orioledb_tbl_indices('o_test81'::regclass);
DROP TABLE o_test81;

CREATE TABLE o_test81
(
	key int8 NOT NULL,
	value int8 NOT NULL,
	PRIMARY KEY(value)
) USING orioledb WITH (compress = -1);
SELECT orioledb_tbl_indices('o_test81'::regclass);
DROP TABLE o_test81;

SET orioledb.default_compress = 5;
SET orioledb.default_primary_compress = 6;
SET orioledb.default_toast_compress = 7;

CREATE TABLE o_test81
(
	key int8 NOT NULL,
	value int8 NOT NULL,
	PRIMARY KEY (value)
) USING orioledb WITH (compress = -1);
SELECT orioledb_table_description('o_test81'::regclass);
SELECT orioledb_tbl_indices('o_test81'::regclass);
DROP TABLE o_test81;

RESET orioledb.default_compress;
RESET orioledb.default_primary_compress;
RESET orioledb.default_toast_compress;


-- Index rename
CREATE TABLE o_test82
(
	key bigint NOT NULL,
	val int,
	val2 int NOT NULL,
	PRIMARY KEY (key)
) USING orioledb;

CREATE INDEX o_test82_idx1 ON o_test82 (val);
INSERT INTO o_test82 SELECT 1000 + i, 3000 + i, 3000 + i FROM generate_series(1, 500) AS i;
CREATE INDEX o_test82_idx2 ON o_test82 (val2);

SELECT orioledb_tbl_indices('o_test82'::regclass);

SET enable_seqscan = off;
SET enable_bitmapscan = off;

SELECT smart_explain(
'EXPLAIN (COSTS off) WITH o_test82_all AS (
    SELECT * FROM o_test82
		WHERE val2 > 0 AND val > 0
		ORDER BY val2
) SELECT COUNT(*) FROM o_test82_all;');

WITH o_test82_all AS (
    SELECT * FROM o_test82
		WHERE val2 > 0 AND val > 0
		ORDER BY val2
) SELECT COUNT(*) FROM o_test82_all;

BEGIN;
ALTER INDEX o_test82_idx2 RENAME TO o_test82_idx2_renamed;
ROLLBACK;

SELECT orioledb_tbl_indices('o_test82'::regclass);

SELECT smart_explain(
'EXPLAIN (COSTS off) WITH o_test82_all AS (
    SELECT * FROM o_test82
		WHERE val2 > 0 AND val > 0
		ORDER BY val2
) SELECT COUNT(*) FROM o_test82_all;');

WITH o_test82_all AS (
    SELECT * FROM o_test82
		WHERE val2 > 0 AND val > 0
		ORDER BY val2
) SELECT COUNT(*) FROM o_test82_all;

ALTER INDEX o_test82_idx2 RENAME TO o_test82_idx2_renamed;

SELECT orioledb_tbl_indices('o_test82'::regclass);

SELECT smart_explain(
'EXPLAIN (COSTS off) WITH o_test82_all AS (
    SELECT * FROM o_test82
		WHERE val2 > 0 AND val > 0
		ORDER BY val2
) SELECT COUNT(*) FROM o_test82_all;');

WITH o_test82_all AS (
    SELECT * FROM o_test82
		WHERE val2 > 0 AND val > 0
		ORDER BY val2
) SELECT COUNT(*) FROM o_test82_all;

RESET enable_seqscan;
RESET enable_bitmapscan;

DROP INDEX o_test82_idx2; -- fail
DROP INDEX o_test82_idx2_renamed; -- success

SELECT orioledb_tbl_indices('o_test82'::regclass);

-- Column rename
CREATE TABLE o_test83
(
	key bigint NOT NULL,
	val int,
	val2 int NOT NULL,
	PRIMARY KEY (key)
) USING orioledb;

CREATE INDEX o_test83_idx1 ON o_test83 (val, val2);

BEGIN;
ALTER TABLE o_test83
RENAME COLUMN val TO vala;
ROLLBACK;

SELECT orioledb_table_description('o_test83'::regclass);

SELECT orioledb_tbl_indices('o_test83'::regclass);

ALTER TABLE o_test83
RENAME COLUMN val TO vala;

SELECT orioledb_table_description('o_test83'::regclass);

SELECT orioledb_tbl_indices('o_test83'::regclass);

-- Check that partial indices also updated
CREATE TABLE o_test_partial_idx_update
(
  id bigint NOT NULL,
  user_id bigint,
  am bigint,
  CONSTRAINT o_test_partial_idx_update_pkey PRIMARY KEY (id),
  CONSTRAINT o_test_partial_idx_update_amount_check CHECK (am >= 0)
) USING orioledb;
CREATE INDEX o_test_partial_idx_update_idx1
	ON o_test_partial_idx_update (user_id, am);
CREATE INDEX o_test_partial_idx_update_idx2
	ON o_test_partial_idx_update (user_id) WHERE am > 0;
INSERT INTO o_test_partial_idx_update VALUES (1, 100500, 100);
SELECT * FROM o_test_partial_idx_update;
SELECT * FROM o_test_partial_idx_update WHERE user_id=100500 and am > 0;
UPDATE o_test_partial_idx_update SET am=0 WHERE user_id=100500;
SELECT * FROM o_test_partial_idx_update;
EXPLAIN (COSTS OFF) SELECT * FROM o_test_partial_idx_update
	WHERE user_id=100500 and am > 0;
SELECT * FROM o_test_partial_idx_update WHERE user_id=100500 and am > 0;
SET enable_bitmapscan = off;
EXPLAIN (COSTS OFF) SELECT * FROM o_test_partial_idx_update
	WHERE user_id=100500 and am > 0;
SELECT * FROM o_test_partial_idx_update WHERE user_id=100500 and am > 0;
SET enable_bitmapscan = on;

-- Check that build of index with same fields as pkey succeeds
SET enable_seqscan = off;
CREATE TABLE IF NOT EXISTS o_test_unique_as_pkey (
	key integer NOT NULL,
	val integer NOT NULL,
	val2 integer NOT NULL,
	PRIMARY KEY(key, val)
) USING orioledb;
CREATE UNIQUE INDEX o_test_unique_as_pkey_ix1
	ON o_test_unique_as_pkey (val, key);
INSERT INTO o_test_unique_as_pkey (key, val, val2)
	(SELECT val, val * 100, val * 1000  FROM generate_series(1, 5) val);
\d+ o_test_unique_as_pkey
SELECT orioledb_tbl_indices('o_test_unique_as_pkey'::regclass);
EXPLAIN SELECT * FROM o_test_unique_as_pkey ORDER BY val;
SELECT * FROM o_test_unique_as_pkey ORDER BY val;
CREATE UNIQUE INDEX o_test_unique_as_pkey_ix2
	ON o_test_unique_as_pkey (val, key);
\d+ o_test_unique_as_pkey
SELECT orioledb_tbl_indices('o_test_unique_as_pkey'::regclass);
EXPLAIN SELECT * FROM o_test_unique_as_pkey ORDER BY val;
SELECT * FROM o_test_unique_as_pkey ORDER BY val;
RESET enable_seqscan;

CREATE TABLE o_test_renames
(
	key bigint NOT NULL,
	val int,
	PRIMARY KEY (key)
) USING orioledb;

CREATE INDEX o_test_renames_idx ON o_test_renames (val);

\d o_test_renames
SELECT orioledb_table_description('o_test_renames'::regclass);
SELECT description FROM orioledb_table WHERE reloid = 'o_test_renames'::regclass;
\d o_test_renames_idx
SELECT orioledb_tbl_indices('o_test_renames'::regclass);
SELECT description FROM orioledb_index WHERE index_reloid = 'o_test_renames_idx'::regclass;
ALTER TABLE o_test_renames_idx RENAME TO o_test_renames_idx_as_tbl;
\d o_test_renames
\d o_test_renames_idx
ALTER INDEX o_test_renames RENAME TO o_test_renames_as_ix;
\d o_test_renames
\d o_test_renames_as_ix
ALTER TABLE o_test_renames_as_ix RENAME COLUMN o_test_renames_idx_as_tbl TO val2;
\d o_test_renames_as_ix

CREATE TABLE o_test_subexpr_collate (
    val_1 int PRIMARY KEY,
    val_2 text COLLATE "C" NOT NULL
)USING orioledb;

INSERT INTO o_test_subexpr_collate
	SELECT v, 'XXX' || v FROM generate_series(1, 5) v;

SET enable_seqscan = off;

CREATE INDEX o_test_subexpr_collate_ix1 ON o_test_subexpr_collate (val_2);
EXPLAIN (COSTS OFF) SELECT * FROM o_test_subexpr_collate ORDER BY val_2;
SELECT * FROM o_test_subexpr_collate ORDER BY val_2;

CREATE INDEX o_test_subexpr_collate_ix2
	ON o_test_subexpr_collate (val_2 COLLATE "C");
EXPLAIN (COSTS OFF)
	SELECT * FROM o_test_subexpr_collate ORDER BY val_2 COLLATE "C";
SELECT * FROM o_test_subexpr_collate ORDER BY val_2 COLLATE "C";

CREATE INDEX o_test_subexpr_collate_ix3
	ON o_test_subexpr_collate ((val_2 COLLATE "C"));
EXPLAIN (COSTS OFF)
	SELECT * FROM o_test_subexpr_collate ORDER BY (val_2 COLLATE "C");
SELECT * FROM o_test_subexpr_collate ORDER BY (val_2 COLLATE "C");

ALTER TABLE o_test_subexpr_collate DROP CONSTRAINT o_test_subexpr_collate_pkey;

EXPLAIN (COSTS OFF)
	SELECT * FROM o_test_subexpr_collate ORDER BY (val_2 COLLATE "C");
SELECT * FROM o_test_subexpr_collate ORDER BY (val_2 COLLATE "C");

CREATE TABLE o_test_reuse_multiple_indices (
	val_1 int PRIMARY KEY,
	val_2 text COLLATE "C" NOT NULL,
	val_3 int,
	val_4 int,
	val_5 int
) USING orioledb;

CREATE INDEX o_test_reuse_multiple_indices_ix1
	ON o_test_reuse_multiple_indices(val_2);
CREATE INDEX o_test_reuse_multiple_indices_ix2
	ON o_test_reuse_multiple_indices(val_3 DESC, val_2 DESC);
CREATE INDEX o_test_reuse_multiple_indices_ix3
	ON o_test_reuse_multiple_indices(val_4) INCLUDE (val_2);
CREATE INDEX o_test_reuse_multiple_indices_ix4
	ON o_test_reuse_multiple_indices(val_5) INCLUDE (val_1, val_2);

SELECT orioledb_table_description('o_test_reuse_multiple_indices'::regclass);
SELECT orioledb_tbl_indices('o_test_reuse_multiple_indices'::regclass);

\d+ o_test_reuse_multiple_indices
\d+ o_test_reuse_multiple_indices_ix1
\d+ o_test_reuse_multiple_indices_ix2
\d+ o_test_reuse_multiple_indices_ix3
\d+ o_test_reuse_multiple_indices_ix4

INSERT INTO o_test_reuse_multiple_indices
	SELECT v, 'XXX' || v, v * 10, v * 100, v * 1000
		FROM generate_series(1, 5) v;
SELECT orioledb_tbl_structure('o_test_reuse_multiple_indices'::regclass,
							  'nue');

EXPLAIN (COSTS OFF)
	SELECT val_2 FROM o_test_reuse_multiple_indices ORDER BY val_2;
SELECT val_2 FROM o_test_reuse_multiple_indices ORDER BY val_2;
EXPLAIN (COSTS OFF)
	SELECT val_1, val_2, val_3 FROM o_test_reuse_multiple_indices
		ORDER BY val_3 DESC;
SELECT val_1, val_2, val_3 FROM o_test_reuse_multiple_indices
	ORDER BY val_3 DESC;
EXPLAIN (COSTS OFF)
	SELECT val_1, val_2, val_4 FROM o_test_reuse_multiple_indices
		ORDER BY val_4;
SELECT val_1, val_2, val_4 FROM o_test_reuse_multiple_indices
	ORDER BY val_4;
EXPLAIN (COSTS OFF)
	SELECT val_1, val_2, val_5 FROM o_test_reuse_multiple_indices
		ORDER BY val_5;
SELECT val_1, val_2, val_5 FROM o_test_reuse_multiple_indices ORDER BY val_5;

ALTER TABLE o_test_reuse_multiple_indices
	ALTER val_2 TYPE text COLLATE "C",
	ALTER val_2 TYPE text COLLATE "POSIX";

SELECT orioledb_table_description('o_test_reuse_multiple_indices'::regclass);
SELECT orioledb_tbl_indices('o_test_reuse_multiple_indices'::regclass);
SELECT orioledb_tbl_structure('o_test_reuse_multiple_indices'::regclass,
							  'nue');
\d+ o_test_reuse_multiple_indices

EXPLAIN (COSTS OFF)
	SELECT chr(ASCII('a') + val_5 / 1000) FROM o_test_reuse_multiple_indices;
SELECT chr(ASCII('a') + val_5 / 1000) FROM o_test_reuse_multiple_indices;
EXPLAIN (COSTS OFF) SELECT val_1, val_5 FROM o_test_reuse_multiple_indices ORDER BY val_5;
SELECT val_1, val_5 FROM o_test_reuse_multiple_indices ORDER BY val_5;
ALTER TABLE o_test_reuse_multiple_indices ALTER val_5 TYPE char
	USING chr(ASCII('a') + val_5 / 1000);
SELECT orioledb_table_description('o_test_reuse_multiple_indices'::regclass);
SELECT orioledb_tbl_indices('o_test_reuse_multiple_indices'::regclass);
EXPLAIN (COSTS OFF) SELECT val_1, val_5 FROM o_test_reuse_multiple_indices ORDER BY val_5;
SELECT val_1, val_5 FROM o_test_reuse_multiple_indices ORDER BY val_5;

\d+ o_test_reuse_multiple_indices
\d+ o_test_reuse_multiple_indices_ix1
\d+ o_test_reuse_multiple_indices_ix2
\d+ o_test_reuse_multiple_indices_ix3
\d+ o_test_reuse_multiple_indices_ix4

SET enable_seqscan = off;

EXPLAIN (COSTS OFF)
	SELECT val_2 FROM o_test_reuse_multiple_indices ORDER BY val_2;
SELECT val_2 FROM o_test_reuse_multiple_indices ORDER BY val_2;
EXPLAIN (COSTS OFF)
	SELECT val_1, val_2, val_3 FROM o_test_reuse_multiple_indices
		ORDER BY val_3 DESC;
SELECT val_1, val_2, val_3 FROM o_test_reuse_multiple_indices
	ORDER BY val_3 DESC;
EXPLAIN (COSTS OFF)
	SELECT val_1, val_2, val_4 FROM o_test_reuse_multiple_indices
		ORDER BY val_4;
SELECT val_1, val_2, val_4 FROM o_test_reuse_multiple_indices ORDER BY val_4;
EXPLAIN (COSTS OFF)
	SELECT val_1, val_2, val_5 FROM o_test_reuse_multiple_indices
		ORDER BY val_5;
SELECT val_1, val_2, val_5 FROM o_test_reuse_multiple_indices ORDER BY val_5;

SELECT orioledb_tbl_structure('o_test_reuse_multiple_indices'::regclass, 'nue');

ALTER TABLE o_test_reuse_multiple_indices
	DROP CONSTRAINT o_test_reuse_multiple_indices_pkey;

SELECT orioledb_table_description('o_test_reuse_multiple_indices'::regclass);
SELECT orioledb_tbl_indices('o_test_reuse_multiple_indices'::regclass);

EXPLAIN (COSTS OFF)
	SELECT val_2 FROM o_test_reuse_multiple_indices ORDER BY val_2;
SELECT val_2 FROM o_test_reuse_multiple_indices ORDER BY val_2;
EXPLAIN (COSTS OFF)
	SELECT val_1, val_2, val_3 FROM o_test_reuse_multiple_indices
		ORDER BY val_3 DESC;
SELECT val_1, val_2, val_3 FROM o_test_reuse_multiple_indices
	ORDER BY val_3 DESC;
EXPLAIN (COSTS OFF)
	SELECT val_1, val_2, val_4 FROM o_test_reuse_multiple_indices
		ORDER BY val_4;
SELECT val_1, val_2, val_4 FROM o_test_reuse_multiple_indices ORDER BY val_4;
EXPLAIN (COSTS OFF)
	SELECT val_1, val_2, val_5 FROM o_test_reuse_multiple_indices
		ORDER BY val_5;
SELECT val_1, val_2, val_5 FROM o_test_reuse_multiple_indices ORDER BY val_5;

SELECT orioledb_tbl_structure('o_test_reuse_multiple_indices'::regclass, 'nue');

\d+ o_test_reuse_multiple_indices
\d+ o_test_reuse_multiple_indices_ix1
\d+ o_test_reuse_multiple_indices_ix2
\d+ o_test_reuse_multiple_indices_ix3
\d+ o_test_reuse_multiple_indices_ix4

RESET enable_seqscan;

-- A rewrite keeps the order of the indices, whichever OIDs PostgreSQL gives
-- to the ones it re-creates
CREATE TABLE o_test_rewrite_ix_order (
	val_1 int PRIMARY KEY,
	val_2 int,
	val_3 int,
	val_4 int
) USING orioledb;
CREATE INDEX o_test_rewrite_ix_order_ix1 ON o_test_rewrite_ix_order(val_3);
CREATE INDEX o_test_rewrite_ix_order_ix2 ON o_test_rewrite_ix_order(val_2);
CREATE INDEX o_test_rewrite_ix_order_ix3 ON o_test_rewrite_ix_order(val_4);
INSERT INTO o_test_rewrite_ix_order
	SELECT v, v * 10, v * 100, v * 1000 FROM generate_series(1, 5) v;

-- ix2 is re-created before ix1
ALTER TABLE o_test_rewrite_ix_order
	ALTER val_2 TYPE bigint, ALTER val_3 TYPE bigint;
SELECT relname FROM pg_class
	WHERE relname LIKE 'o_test_rewrite_ix_order_ix%' ORDER BY oid;
SELECT orioledb_tbl_indices('o_test_rewrite_ix_order'::regclass);

-- ix1 is re-created before ix2
ALTER TABLE o_test_rewrite_ix_order
	ALTER val_3 TYPE int, ALTER val_2 TYPE int;
SELECT relname FROM pg_class
	WHERE relname LIKE 'o_test_rewrite_ix_order_ix%' ORDER BY oid;
SELECT orioledb_tbl_indices('o_test_rewrite_ix_order'::regclass);

BEGIN;
SET LOCAL enable_seqscan = off;
EXPLAIN (COSTS OFF)
	SELECT val_3 FROM o_test_rewrite_ix_order ORDER BY val_3;
SELECT val_3 FROM o_test_rewrite_ix_order ORDER BY val_3;
EXPLAIN (COSTS OFF)
	SELECT val_2 FROM o_test_rewrite_ix_order ORDER BY val_2;
SELECT val_2 FROM o_test_rewrite_ix_order ORDER BY val_2;
COMMIT;

-- Test that fields added when we create table with include indices
CREATE TABLE o_test_include_like
(
	key int8 NOT NULL PRIMARY KEY,
	value text,
	val2 int
) USING orioledb;

CREATE INDEX o_test_include_like_ix1 ON o_test_include_like (key);
CREATE INDEX o_test_include_like_ix2 on o_test_include_like (value);
CREATE UNIQUE INDEX o_test_include_like_ix_include
	ON o_test_include_like (val2) INCLUDE (value);

SELECT orioledb_tbl_indices('o_test_include_like'::regclass);
\d+ o_test_include_like

CREATE TABLE IF NOT EXISTS o_test_include_like_like
	(LIKE o_test_include_like INCLUDING INDEXES INCLUDING CONSTRAINTS)
		USING orioledb;
SELECT orioledb_tbl_indices('o_test_include_like_like'::regclass);
\d+ o_test_include_like_like
DROP TABLE o_test_include_like_like;

ALTER TABLE o_test_include_like DROP CONSTRAINT o_test_include_like_pkey;
SELECT orioledb_tbl_indices('o_test_include_like'::regclass);
\d+ o_test_include_like

CREATE TABLE IF NOT EXISTS o_test_include_like_like
	(LIKE o_test_include_like INCLUDING INDEXES INCLUDING CONSTRAINTS)
		USING orioledb;
SELECT orioledb_tbl_indices('o_test_include_like_like'::regclass);
\d+ o_test_include_like_like
DROP TABLE o_test_include_like_like;

-- Test that fields also added when we create table like postgres table
CREATE TABLE pg_test_include_like
(
	key int8 NOT NULL PRIMARY KEY,
	value text,
	val2 int
) USING heap;

CREATE INDEX pg_test_include_like_ix1 ON pg_test_include_like (key);
CREATE INDEX pg_test_include_like_ix2 on pg_test_include_like (value);
CREATE UNIQUE INDEX pg_test_include_like_ix_include
	ON pg_test_include_like (val2) INCLUDE (value);
\d+ pg_test_include_like

CREATE TABLE IF NOT EXISTS o_test_include_like_like
	(LIKE pg_test_include_like INCLUDING INDEXES INCLUDING CONSTRAINTS)
		USING orioledb;
SELECT orioledb_tbl_indices('o_test_include_like_like'::regclass);
\d+ o_test_include_like_like
DROP TABLE o_test_include_like_like;

CREATE TABLE o_test_partial_unique(
    val_1 int4,
    val_2 text
)USING orioledb;
INSERT INTO o_test_partial_unique VALUES (25, 'ac');
INSERT INTO o_test_partial_unique VALUES (26, 'bc');
INSERT INTO o_test_partial_unique VALUES (27, 'C');
INSERT INTO o_test_partial_unique VALUES (25, 'dc');
SELECT orioledb_tbl_structure('o_test_partial_unique'::regclass, 'nue');
CREATE UNIQUE INDEX o_test_partial_unique_ix ON o_test_partial_unique(val_1)
	WHERE val_2 LIKE '%c';
DELETE FROM o_test_partial_unique WHERE val_2 = 'dc';
CREATE UNIQUE INDEX o_test_partial_unique_ix ON o_test_partial_unique(val_1)
	WHERE val_2 LIKE '%c';
BEGIN;
	SET LOCAL enable_seqscan = off;
	EXPLAIN SELECT val_2 FROM o_test_partial_unique WHERE val_2 LIKE '%c';
	SELECT val_2 FROM o_test_partial_unique WHERE val_2 LIKE '%c';
COMMIT;
SELECT orioledb_tbl_structure('o_test_partial_unique'::regclass, 'nue');
SELECT orioledb_tbl_indices('o_test_partial_unique'::regclass);

CREATE TABLE o_test_unique_expr (
    val_1 int4,
    val_2 text,
    val_3 int,
    val_4 int
) USING orioledb;

CREATE UNIQUE INDEX o_test_unique_expr_ix1 ON o_test_unique_expr(val_1);
CREATE UNIQUE INDEX o_test_unique_expr_ix2 ON o_test_unique_expr(lower(val_2));
CREATE UNIQUE INDEX o_test_unique_expr_ix3 ON o_test_unique_expr(abs(val_3),
																 val_4);

SELECT orioledb_tbl_indices('o_test_unique_expr'::regclass);

INSERT INTO o_test_unique_expr VALUES (1, 'a', 1, 1);
SELECT * FROM o_test_unique_expr;

INSERT INTO o_test_unique_expr VALUES (2, 'a', 1, 1);
SELECT * FROM o_test_unique_expr;

INSERT INTO o_test_unique_expr VALUES (2, 'b', 2, 1);
SELECT * FROM o_test_unique_expr;

INSERT INTO o_test_unique_expr VALUES (3, 'c', 2, 1);
SELECT * FROM o_test_unique_expr;

CREATE TABLE o_test_reindex_empty (
  val_1 int PRIMARY KEY
) USING orioledb;

REINDEX INDEX o_test_reindex_empty_pkey;

CREATE TABLE o_test_pkey_mixed
(
	f1 int,
	f2 int,
	f3 int,
	i1 int,
	i2 int,
	pk1 int,
	pk2 int,
	pk3 int,
	pk4 int,
	PRIMARY KEY (pk1, pk2, pk3, pk4)
) USING orioledb;

CREATE INDEX o_test_pkey_mixed_ix1
	ON o_test_pkey_mixed (f1, f2, pk1, f3) INCLUDE (i1, pk4, i2);
\d+ o_test_pkey_mixed
-- f1 f2 pk1 f3 i1 pk4 i2 pk2 pk3
SELECT orioledb_tbl_indices('o_test_pkey_mixed'::regclass);

CREATE UNIQUE INDEX o_test_pkey_mixed_uniq1
	ON o_test_pkey_mixed (f2, f1, pk1, f3) INCLUDE (i1, pk4, i2);
\d+ o_test_pkey_mixed
-- f1 f2 pk1 f3 i1 pk4 i2 pk2 pk3
-- f2 f1 pk1 f3 i1 pk4 i2 pk2 pk3
SELECT orioledb_tbl_indices('o_test_pkey_mixed'::regclass);

CREATE INDEX o_test_pkey_mixed_ix3
	ON o_test_pkey_mixed (f3, f2, pk4, f1, pk4) INCLUDE (pk3);
\d+ o_test_pkey_mixed
-- f1 f2 pk1 f3 i1 pk4 i2 pk2 pk3
-- f2 f1 pk1 f3 i1 pk4 i2 pk2 pk3
-- f3 f2 pk4 f1 pk3 pk1 pk2
SELECT orioledb_tbl_indices('o_test_pkey_mixed'::regclass);

CREATE INDEX o_test_pkey_mixed_ix4
	ON o_test_pkey_mixed (i1, f1, pk4, f2, pk4) INCLUDE (pk3, i2);
\d+ o_test_pkey_mixed
-- f1 f2 pk1 f3 i1 pk4 i2 pk2 pk3
-- f2 f1 pk1 f3 i1 pk4 i2 pk2 pk3
-- f3 f2 pk4 f1 pk3 pk1 pk2
-- i1 f1 pk4 f2 pk3 i2 pk1 pk2
SELECT orioledb_tbl_indices('o_test_pkey_mixed'::regclass);

INSERT INTO o_test_pkey_mixed
	SELECT 1 * 10 ^ v, 2 * 10 ^ v, 3 * 10 ^ v, 4 * 10 ^ v, 5 * 10 ^ v,
		   6 * 10 ^ v, 7 * 10 ^ v, 8 * 10 ^ v, 9 * 10 ^ v FROM
		   generate_series(0, 2) v;
SELECT orioledb_tbl_structure('o_test_pkey_mixed'::regclass, 'nue');
EXPLAIN (COSTS OFF) SELECT * FROM o_test_pkey_mixed;
SELECT * FROM o_test_pkey_mixed;
SET enable_seqscan = off;
EXPLAIN (COSTS OFF) SELECT * FROM o_test_pkey_mixed ORDER BY f1;
SELECT * FROM o_test_pkey_mixed ORDER BY f1;
EXPLAIN (COSTS OFF) SELECT * FROM o_test_pkey_mixed ORDER BY f2;
SELECT * FROM o_test_pkey_mixed ORDER BY f2;
EXPLAIN (COSTS OFF) SELECT f3, f2, pk4, f1, pk4, pk3, pk1, pk2 FROM o_test_pkey_mixed ORDER BY f3;
SELECT f3, f2, pk4, f1, pk4, pk3, pk1, pk2 FROM o_test_pkey_mixed ORDER BY f3;
EXPLAIN (COSTS OFF) SELECT i1, f1, pk4, f2, pk4, pk3, i2, pk1, pk2 FROM o_test_pkey_mixed ORDER BY i1;
SELECT i1, f1, pk4, f2, pk4, pk3, i2, pk1, pk2 FROM o_test_pkey_mixed ORDER BY i1;
RESET enable_seqscan;

CREATE TABLE o_test_pkey_include_box
(
	pk1 int,
	pk2 box,
	f2 int,
	PRIMARY KEY (pk1) INCLUDE (pk2)
) USING orioledb;
\d+ o_test_pkey_include_box
SELECT orioledb_tbl_indices('o_test_pkey_include_box'::regclass);

INSERT INTO o_test_pkey_include_box
	SELECT 1 * 10 ^ v, box(point(2 * 10 ^ v, 3 * 10 ^ v),
						   point(4 * 10 ^ v, 5 * 10 ^ v)),
		   6 * 10 ^ v FROM generate_series(0, 2) v;
SELECT orioledb_tbl_structure('o_test_pkey_include_box'::regclass, 'nue');

SET enable_seqscan = off;
EXPLAIN (COSTS OFF) SELECT * FROM o_test_pkey_include_box ORDER BY pk1;
SELECT * FROM o_test_pkey_include_box ORDER BY pk1;
RESET enable_seqscan;

CREATE TABLE o_test_include_box (
	val_1 int,
	val_4 box
) USING orioledb;

CREATE UNIQUE INDEX o_test_include_box_ix1
	ON o_test_include_box (val_1) INCLUDE (val_4);
\d+ o_test_include_box
SELECT orioledb_tbl_indices('o_test_include_box'::regclass);

INSERT INTO o_test_include_box
	SELECT 1 * 10 ^ v, box(point(2 * 10 ^ v, 3 * 10 ^ v),
						   point(4 * 10 ^ v, 5 * 10 ^ v))
		FROM generate_series(0, 2) v;
SELECT orioledb_tbl_structure('o_test_include_box'::regclass, 'nue');

SET enable_seqscan = off;
EXPLAIN (COSTS OFF) SELECT * FROM o_test_include_box ORDER BY val_1;
SELECT * FROM o_test_include_box ORDER BY val_1;
RESET enable_seqscan;

CREATE TABLE o_test_include_box_with_pkey (
	val_1 int PRIMARY KEY,
	val_2 int,
	val_3 int,
	val_4 box
) USING orioledb;

CREATE UNIQUE INDEX o_test_include_box_with_pkey_ix1
	ON o_test_include_box_with_pkey (val_2) INCLUDE (val_4);
CREATE UNIQUE INDEX o_test_include_box_with_pkey_ix2
	ON o_test_include_box_with_pkey (val_3);
\d+ o_test_include_box_with_pkey
SELECT orioledb_tbl_indices('o_test_include_box_with_pkey'::regclass);

INSERT INTO o_test_include_box_with_pkey
	SELECT 1 * 10 ^ v, 2 * 10 ^ v, 3 * 10 ^ v,
		   box(point(4 * 10 ^ v, 5 * 10 ^ v), point(6 * 10 ^ v, 7 * 10 ^ v))
		FROM generate_series(0, 2) v;
SELECT orioledb_tbl_structure('o_test_include_box_with_pkey'::regclass, 'nue');

SET enable_seqscan = off;
EXPLAIN (COSTS OFF) SELECT * FROM o_test_include_box_with_pkey ORDER BY val_1;
SELECT * FROM o_test_include_box_with_pkey ORDER BY val_1;
EXPLAIN (COSTS OFF) SELECT * FROM o_test_include_box_with_pkey ORDER BY val_2;
SELECT * FROM o_test_include_box_with_pkey ORDER BY val_2;
EXPLAIN (COSTS OFF) SELECT * FROM o_test_include_box_with_pkey ORDER BY val_3;
SELECT * FROM o_test_include_box_with_pkey ORDER BY val_3;
RESET enable_seqscan;

CREATE TABLE o_test_drop_included_pkey_field (
    val_1 int,
    val_2 int,
    val_3 int,
    val_4 int NULL,
    PRIMARY KEY (val_4, val_2)
) USING orioledb;
CREATE INDEX o_test_drop_included_pkey_field_ix1
	ON o_test_drop_included_pkey_field (val_1);
\d o_test_drop_included_pkey_field
ALTER TABLE o_test_drop_included_pkey_field DROP COLUMN val_4;
\d o_test_drop_included_pkey_field

CREATE TABLE o_test_row_searchkey (
	val_1 int,
	val_2 int,
	PRIMARY KEY (val_1, val_2)
) USING orioledb;

INSERT INTO o_test_row_searchkey
	SELECT v % 5, (20 - v) % 6 FROM generate_series(1, 20) v;
SELECT * FROM o_test_row_searchkey ORDER BY val_1, val_2;

SET enable_seqscan = off;
EXPLAIN (COSTS OFF)
	SELECT * FROM o_test_row_searchkey
		WHERE (val_1, val_2) < (2, 3) AND val_1 > 0 AND val_2 > 0
			ORDER BY val_1, val_2;
SELECT * FROM o_test_row_searchkey
	WHERE (val_1, val_2) < (2, 3) AND val_1 > 0 AND val_2 > 0
		ORDER BY val_1, val_2;

EXPLAIN (COSTS OFF)
	SELECT * FROM o_test_row_searchkey
		WHERE (val_1 < 2 OR (val_1 = 2 AND (val_2 < 3))) AND
			  val_1 > 0 AND val_2 > 0
			ORDER BY val_1, val_2;
SELECT * FROM o_test_row_searchkey
	WHERE (val_1 < 2 OR (val_1 = 2 AND (val_2 < 3))) AND
		  val_1 > 0 AND val_2 > 0
		ORDER BY val_1, val_2;

EXPLAIN (COSTS OFF)
	SELECT * FROM o_test_row_searchkey
		WHERE (val_1, val_2) <= (2, 3) AND val_1 > 0 AND val_2 > 0
			ORDER BY val_1, val_2;
SELECT * FROM o_test_row_searchkey
	WHERE (val_1, val_2) <= (2, 3) AND val_1 > 0 AND val_2 > 0
		ORDER BY val_1, val_2;

EXPLAIN (COSTS OFF)
	SELECT * FROM o_test_row_searchkey
		WHERE (val_1 < 2 OR (val_1 = 2 AND (val_2 < 3 OR val_2 = 3))) AND
			  val_1 > 0 AND val_2 > 0
			ORDER BY val_1, val_2;
SELECT * FROM o_test_row_searchkey
	WHERE (val_1 < 2 OR (val_1 = 2 AND (val_2 < 3 OR val_2 = 3))) AND
		  val_1 > 0 AND val_2 > 0
		ORDER BY val_1, val_2;

EXPLAIN (COSTS OFF)
	SELECT * FROM o_test_row_searchkey
		WHERE (val_1, val_2) < (2, 3) AND (val_1, val_2) > (1, 2)
			ORDER BY val_1, val_2;
SELECT * FROM o_test_row_searchkey
	WHERE (val_1, val_2) < (2, 3) AND (val_1, val_2) > (1, 2)
		ORDER BY val_1, val_2;

EXPLAIN (COSTS OFF)
	SELECT * FROM o_test_row_searchkey
		WHERE (val_1 < 2 OR (val_1 = 2 AND (val_2 < 3))) AND
			  (val_1 > 1 OR (val_1 = 1 AND val_2 > 2))
			ORDER BY val_1, val_2;
SELECT * FROM o_test_row_searchkey
	WHERE (val_1 < 2 OR (val_1 = 2 AND (val_2 < 3))) AND
		  (val_1 > 1 OR (val_1 = 1 AND val_2 > 2))
		ORDER BY val_1, val_2;

EXPLAIN (COSTS OFF)
	SELECT * FROM o_test_row_searchkey
		WHERE (val_1, val_2) <= (2, 3) AND (val_1, val_2) >= (1, 2)
			ORDER BY val_1, val_2;
SELECT * FROM o_test_row_searchkey
	WHERE (val_1, val_2) <= (2, 3) AND (val_1, val_2) >= (1, 2)
		ORDER BY val_1, val_2;

EXPLAIN (COSTS OFF)
	SELECT * FROM o_test_row_searchkey
		WHERE (val_1 < 2 OR (val_1 = 2 AND (val_2 <= 3))) AND
			  (val_1 > 1 OR (val_1 = 1 AND val_2 >= 2))
			ORDER BY val_1, val_2;
SELECT * FROM o_test_row_searchkey
	WHERE (val_1 < 2 OR (val_1 = 2 AND (val_2 <= 3))) AND
		  (val_1 > 1 OR (val_1 = 1 AND val_2 >= 2))
		ORDER BY val_1, val_2;
RESET enable_seqscan;

CREATE TABLE o_test_row_searchkey_pkey_include (
	val_1 int,
	val_2 int,
	PRIMARY KEY(val_1) INCLUDE(val_2)
) USING orioledb;

INSERT INTO o_test_row_searchkey_pkey_include
	SELECT v, NULL FROM generate_series(1,5) v;

SELECT orioledb_tbl_structure('o_test_row_searchkey_pkey_include'::regclass,
							  'nue');


SET enable_seqscan = off;

EXPLAIN (COSTS OFF)
	SELECT * FROM o_test_row_searchkey_pkey_include
		WHERE (val_1) < (2);
SELECT * FROM o_test_row_searchkey_pkey_include
	WHERE (val_1) < (2);

RESET enable_seqscan;

CREATE TABLE o_test_duplicate_error (
	val_1 int,
	val_2 int,
	val_3 int,
	val_4 int,
	PRIMARY KEY (val_1,val_2) INCLUDE (val_3,val_4)
) USING orioledb;
INSERT INTO o_test_duplicate_error VALUES (1, 2, 3, 4);
INSERT INTO o_test_duplicate_error VALUES (1, 2, 5, 6);

CREATE TABLE o_test_drop_add_primary (
	val_1 int,
	val_2 int,
	val_3 int,
	val_4 int,
	CONSTRAINT const1 PRIMARY KEY (val_4)
) USING orioledb;
ALTER TABLE o_test_drop_add_primary DROP CONSTRAINT const1;
CREATE UNIQUE INDEX o_test_drop_add_primary_ix1
	ON o_test_drop_add_primary (val_1, val_2) INCLUDE (val_3, val_1);
ALTER TABLE o_test_drop_add_primary ADD PRIMARY KEY (val_4);
\d o_test_drop_add_primary
TRUNCATE TABLE o_test_drop_add_primary;

CREATE TYPE type_1 AS (
	a int,
	b int
);
CREATE TABLE o_test_add_drop_pkey_same_trx (
	val_1 type_1 NOT NULL,
	val_2 int NOT NULL DEFAULT 5,
	val_3 text DEFAULT 'abc'
) USING orioledb;
CREATE INDEX o_test_add_drop_pkey_same_trx_idx1
	ON o_test_add_drop_pkey_same_trx (val_2, val_3);
INSERT INTO o_test_add_drop_pkey_same_trx VALUES ((1, 2)), ((2, 3));
INSERT INTO o_test_add_drop_pkey_same_trx VALUES ((3, 4), 6, 'def');
SELECT * FROM o_test_add_drop_pkey_same_trx;
SELECT * FROM o_test_add_drop_pkey_same_trx WHERE val_3 = 'abc';
BEGIN;
ALTER TABLE o_test_add_drop_pkey_same_trx
    ADD CONSTRAINT o_test_add_drop_pkey_same_trx_pkey PRIMARY KEY (val_1);
ALTER TABLE o_test_add_drop_pkey_same_trx
	DROP CONSTRAINT o_test_add_drop_pkey_same_trx_pkey;
SELECT * FROM o_test_add_drop_pkey_same_trx;
SELECT * FROM o_test_add_drop_pkey_same_trx WHERE val_3 = 'abc';
COMMIT;

CREATE TABLE o_test_unique_ix_duplicate (
	c1 int,
	c2 int,
	c3 int,
	c4 int
) USING orioledb;
INSERT INTO o_test_unique_ix_duplicate VALUES (1, 2, 3, 4);
INSERT INTO o_test_unique_ix_duplicate VALUES (1, 2, 5, 6);
CREATE UNIQUE INDEX o_test_unique_ix_duplicate_uniq1
	ON o_test_unique_ix_duplicate USING btree (c1, c2) INCLUDE (c3, c4);

CREATE TABLE o_test_expr_index_on_conflict(
	val_1 text NOT NULL,
	val_2 text
)USING orioledb;

CREATE UNIQUE INDEX
	ON o_test_expr_index_on_conflict(lower(val_1));

INSERT INTO o_test_expr_index_on_conflict(val_1, val_2)
	VALUES('AaBb', 'insert1') ON CONFLICT (lower(val_1))
		DO UPDATE set val_1 = EXCLUDED.val_1;

SET enable_seqscan = off;
EXPLAIN (COSTS OFF)
	SELECT * FROM o_test_expr_index_on_conflict ORDER BY lower(val_1);
SELECT * FROM o_test_expr_index_on_conflict ORDER BY lower(val_1);

INSERT INTO o_test_expr_index_on_conflict(val_1, val_2)
	VALUES('AABB', 'insert2') ON CONFLICT (lower(val_1))
		DO UPDATE set val_1 = EXCLUDED.val_1;

SELECT * FROM o_test_expr_index_on_conflict ORDER BY lower(val_1);

CREATE TABLE o_test_expr_include_index(
	val_1 text NOT NULL,
	val_2 text
)USING orioledb;

CREATE UNIQUE INDEX ON o_test_expr_include_index(lower(val_1)) INCLUDE (val_2);

INSERT INTO o_test_expr_include_index(val_1, val_2)
	VALUES('AaBb', 'insert1') ON CONFLICT (lower(val_1))
		DO UPDATE set val_1 = EXCLUDED.val_1;

EXPLAIN (COSTS OFF)
	SELECT * FROM o_test_expr_include_index ORDER BY lower(val_1);
SELECT * FROM o_test_expr_include_index ORDER BY lower(val_1);

INSERT INTO o_test_expr_include_index(val_1, val_2)
	VALUES('AABB', 'insert2') ON CONFLICT (lower(val_1))
		DO UPDATE set val_1 = EXCLUDED.val_1;

SELECT * FROM o_test_expr_include_index ORDER BY lower(val_1);
RESET enable_seqscan;

CREATE TABLE o_test_equal_but_binary_not_equal(
  val_1 float4,
  val_2 int,
  PRIMARY KEY (val_1)
)USING orioledb;

SELECT 'NaN'::float4 = '-NaN'::float4;
SELECT '0'::float4 = '-0'::float4;

INSERT INTO o_test_equal_but_binary_not_equal VALUES ('NaN', 2);
INSERT INTO o_test_equal_but_binary_not_equal VALUES ('0', 4);
SELECT orioledb_tbl_structure('o_test_equal_but_binary_not_equal'::regclass,
							  'nue');
UPDATE o_test_equal_but_binary_not_equal
	SET val_1 = '-NaN', val_2 = 3 WHERE val_1 = 'NaN';
UPDATE o_test_equal_but_binary_not_equal
	SET val_1 = '-0', val_2 = 3 WHERE val_1 = '0';
SELECT orioledb_tbl_structure('o_test_equal_but_binary_not_equal'::regclass,
							  'nue');

CREATE TABLE o_test_pkey_include_same_fields
(
	val_1 int,
	val_2 int,
	PRIMARY KEY (val_1) INCLUDE (val_2, val_2)
) USING orioledb;
CREATE INDEX o_test_pkey_include_same_fields_ix1
	ON o_test_pkey_include_same_fields (val_1) INCLUDE (val_2, val_2);
\d+ o_test_pkey_include_same_fields
SELECT orioledb_tbl_indices('o_test_pkey_include_same_fields'::regclass);

INSERT INTO o_test_pkey_include_same_fields VALUES (1, 1);
SELECT * FROM o_test_pkey_include_same_fields;
EXPLAIN (COSTS OFF)
	UPDATE o_test_pkey_include_same_fields SET val_2 = 2 WHERE val_1 = 1;
UPDATE o_test_pkey_include_same_fields SET val_2 = 2 WHERE val_1 = 1;
SELECT * FROM o_test_pkey_include_same_fields;

CREATE TABLE o_test_include_same_as_pkey
(
	val_1 int,
	val_2 int,
	PRIMARY KEY (val_1) INCLUDE (val_1)
) USING orioledb;
CREATE INDEX o_test_include_same_as_pkey_ix1
	ON o_test_include_same_as_pkey (val_1) INCLUDE (val_1);
INSERT INTO o_test_include_same_as_pkey VALUES (1, 1);
SELECT * FROM o_test_include_same_as_pkey;
EXPLAIN (COSTS OFF)
	UPDATE o_test_include_same_as_pkey SET val_2 = 2 WHERE val_1 = 1;
UPDATE o_test_include_same_as_pkey SET val_2 = 2 WHERE val_1 = 1;

CREATE TABLE o_test_index_already_exists_skip
(
	val_1 int
) USING orioledb;

CREATE INDEX o_test_index_already_exists_skip_ix1
	ON o_test_index_already_exists_skip(val_1);
CREATE INDEX IF NOT EXISTS o_test_index_already_exists_skip_ix1
	ON o_test_index_already_exists_skip(val_1);
\d o_test_index_already_exists_skip
SELECT orioledb_tbl_indices('o_test_index_already_exists_skip'::regclass);

BEGIN;

CREATE TABLE o_test_unique_include (
  val_1 float8 NOT NULL,
  val_2 text NOT NULL,
  PRIMARY KEY(val_1, val_2)
) USING orioledb;

CREATE UNIQUE INDEX o_test_unique_include_ix1
	ON o_test_unique_include (val_1) INCLUDE (val_2);

INSERT INTO o_test_unique_include
    SELECT a, repeat('x', a) FROM generate_series(1, 1000) as a;

COMMIT;

CREATE TABLE o_test_saop (
	i int NOT NULL,
	j int NOT NULL,
	k int NOT NULL,
	PRIMARY KEY (i, j, k)
) USING orioledb;

INSERT INTO o_test_saop
	(SELECT i % 10, (i / 10) % 10, i / 100 FROM generate_series(1, 1000) i);

SET enable_seqscan = off;

EXPLAIN (COSTS OFF)
SELECT * FROM o_test_saop WHERE i < ANY(ARRAY[3, 4, 5]) AND j = ANY(ARRAY[3, 4, 5]) AND k > ALL(ARRAY[7, 8]) ORDER BY i, j, k;
SELECT * FROM o_test_saop WHERE i < ANY(ARRAY[3, 4, 5]) AND j = ANY(ARRAY[3, 4, 5]) AND k > ALL(ARRAY[7, 8]) ORDER BY i, j, k;

EXPLAIN (COSTS OFF)
SELECT * FROM o_test_saop WHERE i = ANY(ARRAY[1, 3]) AND k = ANY(ARRAY[3, 5]) ORDER BY i, j, k;
SELECT * FROM o_test_saop WHERE i = ANY(ARRAY[1, 3]) AND k = ANY(ARRAY[3, 5]) ORDER BY i, j, k;

EXPLAIN (COSTS OFF)
SELECT * FROM o_test_saop WHERE i < ANY(ARRAY[1, 2]) AND j = ANY(ARRAY[1, 3]) ORDER BY i, j, k;
SELECT * FROM o_test_saop WHERE i < ANY(ARRAY[1, 2]) AND j = ANY(ARRAY[1, 3]) ORDER BY i, j, k;

RESET enable_seqscan;

-- no doubled parameter
CREATE TABLE concur_reindex_tab (c1 int, c2 text) USING orioledb;
CREATE INDEX concur_reindex_ind ON concur_reindex_tab(c1, c2);
INSERT INTO concur_reindex_tab VALUES (1, 'a');
DROP TABLE concur_reindex_tab;

-- doubled parameter
CREATE TABLE concur_reindex_tab (c1 int, c2 text) USING orioledb;
CREATE INDEX concur_reindex_ind ON concur_reindex_tab(c1, c1, c2);
INSERT INTO concur_reindex_tab VALUES (1, 'a');
DROP TABLE concur_reindex_tab;

-- tripled parameter
CREATE TABLE concur_reindex_tab (c1 int, c2 text) USING orioledb;
CREATE INDEX concur_reindex_ind ON concur_reindex_tab(c1, c1, c1, c2);
INSERT INTO concur_reindex_tab VALUES (1, 'a');
DROP TABLE concur_reindex_tab;

-- quadruple parameter
CREATE TABLE concur_reindex_tab (c1 int, c2 text) USING orioledb;
CREATE INDEX concur_reindex_ind ON concur_reindex_tab(c1, c1, c1, c1, c2);
INSERT INTO concur_reindex_tab VALUES (1, 'a');
DROP TABLE concur_reindex_tab;

-- doubled parameter with equal parameters count
CREATE TABLE concur_reindex_tab (c1 int, c2 int, c3 text) USING orioledb;
CREATE INDEX concur_reindex_ind ON concur_reindex_tab(c1, c1, c2, c3);
INSERT INTO concur_reindex_tab VALUES (1, 1, 'a');
DROP TABLE concur_reindex_tab;

-- doubled two parameter
CREATE TABLE concur_reindex_tab (c1 int, c2 int, c3 text) USING orioledb;
CREATE INDEX concur_reindex_ind ON concur_reindex_tab(c1, c1, c2, c2, c3);
INSERT INTO concur_reindex_tab VALUES (1, 1, 'a');
DROP TABLE concur_reindex_tab;

-- Test AT_AddIndexConstraint
-- Tests adding constraint using existing index with USING INDEX clause

CREATE TABLE o_test_add_index_constraint (
	id int,
	val text
) USING orioledb;

INSERT INTO o_test_add_index_constraint VALUES (1, 'one'), (2, 'two'), (3, 'three');

-- Create a unique index first
CREATE UNIQUE INDEX o_test_idx_id ON o_test_add_index_constraint(id);

-- Check initial state (index exists but no constraint)
SELECT conname, contype, conindid::regclass
FROM pg_constraint
WHERE conrelid = 'o_test_add_index_constraint'::regclass
ORDER BY conname;

-- Test AT_AddIndexConstraint: Add PRIMARY KEY using existing index
ALTER TABLE o_test_add_index_constraint
	ADD CONSTRAINT o_test_pk PRIMARY KEY USING INDEX o_test_idx_id;

-- Verify constraint was added
SELECT conname, contype, conindid::regclass
FROM pg_constraint
WHERE conrelid = 'o_test_add_index_constraint'::regclass
ORDER BY conname;

-- Test constraint enforcement
INSERT INTO o_test_add_index_constraint VALUES (4, 'four');  -- Should succeed
INSERT INTO o_test_add_index_constraint VALUES (1, 'duplicate');  -- Should fail (PK violation)

-- Create a unique index on val column
CREATE UNIQUE INDEX o_test_idx_val ON o_test_add_index_constraint(val);

-- Check state before adding UNIQUE constraint
SELECT conname, contype, conindid::regclass
FROM pg_constraint
WHERE conrelid = 'o_test_add_index_constraint'::regclass
ORDER BY conname;

-- Test AT_AddIndexConstraint: Add UNIQUE constraint using existing index
ALTER TABLE o_test_add_index_constraint
	ADD CONSTRAINT o_test_uq UNIQUE USING INDEX o_test_idx_val;

-- Verify both constraints exist
SELECT conname, contype, conindid::regclass
FROM pg_constraint
WHERE conrelid = 'o_test_add_index_constraint'::regclass
ORDER BY conname;

-- Test UNIQUE constraint enforcement
INSERT INTO o_test_add_index_constraint VALUES (5, 'five');  -- Should succeed
INSERT INTO o_test_add_index_constraint VALUES (6, 'one');  -- Should fail (UNIQUE violation)

-- Cleanup
DROP TABLE o_test_add_index_constraint CASCADE;

-- Contradictory scan keys (e.g. "col IS NULL AND col = N") must return
-- zero rows even when an index is forced.  _bt_preprocess_keys sets
-- so->qual_ok = false; switch_to_next_range must honor that on every
-- supported PG major.  Before the fix, PG16 returned the whole table
-- (the qual_ok check was nested inside a PG17-only #ifdef).  Both the
-- index-scan and the bitmap-scan paths are exercised because they go
-- through the same switch_to_next_range entry point.
CREATE TABLE o_test_qual_contradiction (
	a int,
	b int
) USING orioledb;
INSERT INTO o_test_qual_contradiction
	SELECT i, i FROM generate_series(1, 1000) i;
INSERT INTO o_test_qual_contradiction (a, b) VALUES (NULL, -1), (NULL, NULL);
CREATE INDEX o_test_qual_contradiction_a_idx
	ON o_test_qual_contradiction (a);
ANALYZE o_test_qual_contradiction;

SET enable_seqscan = OFF;

-- IS NULL AND = N -- contradicts; expect 0
SET enable_bitmapscan = OFF;
SELECT count(*) FROM o_test_qual_contradiction WHERE a IS NULL AND a = 500;
SET enable_bitmapscan = ON;
SET enable_indexscan = OFF;
SELECT count(*) FROM o_test_qual_contradiction WHERE a IS NULL AND a = 500;
RESET enable_indexscan;

-- IS NULL AND > N -- contradicts; expect 0
SET enable_bitmapscan = OFF;
SELECT count(*) FROM o_test_qual_contradiction WHERE a IS NULL AND a > 500;
SET enable_bitmapscan = ON;
SET enable_indexscan = OFF;
SELECT count(*) FROM o_test_qual_contradiction WHERE a IS NULL AND a > 500;
RESET enable_indexscan;

-- IS NULL AND < N -- contradicts; expect 0
SET enable_bitmapscan = OFF;
SELECT count(*) FROM o_test_qual_contradiction WHERE a IS NULL AND a < 500;
SET enable_bitmapscan = ON;
SET enable_indexscan = OFF;
SELECT count(*) FROM o_test_qual_contradiction WHERE a IS NULL AND a < 500;
RESET enable_indexscan;

-- Negative control: just a = N (no contradiction) must still find row 500.
SELECT count(*) FROM o_test_qual_contradiction WHERE a = 500;

DROP TABLE o_test_qual_contradiction;
RESET enable_seqscan;
RESET enable_bitmapscan;

-- Test skip scan bounds
CREATE TABLE test_skip_bounds (
	id int,
	x int,
	y int,
	PRIMARY KEY (id)
) USING orioledb;
CREATE INDEX test_skip_xy_idx ON test_skip_bounds(x, y);

-- Out of lower bound (should not be scanned)
INSERT INTO test_skip_bounds (id, x, y) VALUES (1, 5, 42);
-- Out of upper bound (should not be scanned)
INSERT INTO test_skip_bounds (id, x, y) VALUES (7, 60, 99);
-- Inside bounds, matching equality
INSERT INTO test_skip_bounds (id, x, y) VALUES (3, 15, 42);
-- Inside bounds, NOT matching equality
INSERT INTO test_skip_bounds (id, x, y) VALUES (4, 20, 99);

SET enable_seqscan = off;
EXPLAIN (COSTS OFF)
SELECT x, y FROM test_skip_bounds
WHERE x > 10 AND x < 50 AND y = 42;

SELECT x, y FROM test_skip_bounds
WHERE x > 10 AND x < 50 AND y = 42
ORDER BY x;

RESET enable_seqscan;

-- Skip scan drives the leading column by probing for its next distinct value.
-- The probe tuple is read for that value alone, before the trailing-column
-- qualifiers are applied, so these cases deliberately make the probes land on
-- rows that do not qualify, and mix in NULLs on both columns.
CREATE TABLE o_test_skip_probe (
	a int,
	b int,
	c int
) USING orioledb;
INSERT INTO o_test_skip_probe
	SELECT g % 4, g % 7, g FROM generate_series(1, 200) g;
INSERT INTO o_test_skip_probe VALUES (NULL, 3, 1000), (2, NULL, 1001);
CREATE INDEX o_test_skip_probe_idx ON o_test_skip_probe (a, b, c);

SET enable_seqscan = off;
SET enable_bitmapscan = off;

-- leading column skipped, equality on the next one
SELECT count(*), sum(c) FROM o_test_skip_probe WHERE b = 3;
-- two columns skipped; only one row qualifies, under one leading value
SELECT count(*), sum(c) FROM o_test_skip_probe WHERE c = 137;
-- a skip array together with an array on a trailing column
SELECT count(*), sum(c) FROM o_test_skip_probe WHERE b IN (0, 6);
-- NULL on the skipped column, and on the qualified one
SELECT count(*), sum(c) FROM o_test_skip_probe WHERE b IS NULL;
SELECT count(*), sum(c) FROM o_test_skip_probe WHERE a IS NULL AND b = 3;
-- range on the leading column with equality below it
SELECT count(*), sum(c) FROM o_test_skip_probe
	WHERE a BETWEEN 1 AND 2 AND b = 5;
-- two columns skipped, qual on the third: the NULL of the second skipped
-- column sorts after its last value, beyond the bound that steps past it
SELECT count(*), sum(c) FROM o_test_skip_probe WHERE c > 5;
-- a strict qual on the second column still keeps its NULL out
SELECT count(*), sum(c) FROM o_test_skip_probe WHERE b > 2 AND c > 5;
-- the same NULL reached by a backward scan, with NULLs sorting first
CREATE INDEX o_test_skip_probe_nf_idx
	ON o_test_skip_probe (a NULLS FIRST, b NULLS FIRST, c);
SELECT count(*), sum(c) FROM
	(SELECT c FROM o_test_skip_probe WHERE c > 5
	 ORDER BY a DESC NULLS LAST, b DESC NULLS LAST, c DESC) s;
DROP INDEX o_test_skip_probe_nf_idx;

RESET enable_seqscan;
RESET enable_bitmapscan;
DROP TABLE o_test_skip_probe;

-- Combining "leading_col IS NOT NULL" with a trailing-column IS NULL
-- qualifier against a unique btree must respect both predicates.  PG18's
-- _bt_preprocess_keys rewrites a leading IS NOT NULL into a skip array
-- with null_elem=false and no low_compare/high_compare; o_key_data_to_-
-- key_range previously honored only low_compare/high_compare and lost
-- the NULL exclusion entirely, so this query returned 3 (including the
-- all-NULL row) instead of 2.  Verifies the fix in src/tableam/key_range.c.
CREATE TABLE o_test_null_mixed (
	unique1 int,
	unique2 int
) USING orioledb;
INSERT INTO o_test_null_mixed
VALUES (NULL, -1), (NULL, 2147483647), (NULL, NULL),
	   (100, NULL), (500, NULL);
CREATE UNIQUE INDEX o_test_null_mixed_idx
	ON o_test_null_mixed (unique2, unique1);
SET enable_seqscan = OFF;
SELECT count(*) FROM o_test_null_mixed
	WHERE unique1 IS NULL AND unique2 IS NOT NULL;
RESET enable_seqscan;
-- Index-only scan coverage for secondary indexes.  These all force
-- enable_seqscan = off + enable_bitmapscan = off so the planner picks
-- IOS, then verify the plan uses the secondary AND the rows are
-- returned correctly.  Together they exercise the column-count /
-- column-order alignment between OrioleDB's itupdesc layout and the
-- planner-side indextlist that set_plain_rel_pathlist_hook() builds.

SET enable_seqscan = off;
SET enable_bitmapscan = off;
SET enable_indexscan = off;

-- 1. Duplicate columns inside the secondary index (key + key, key + INCLUDE)
CREATE TABLE o_ios_sk_dup (val_2 int, val_1 int) USING orioledb;
CREATE INDEX o_ios_sk_dup_ix ON o_ios_sk_dup (val_1, val_2, val_1) INCLUDE (val_1);
INSERT INTO o_ios_sk_dup SELECT v, v * 10 FROM generate_series(1, 5) v;
EXPLAIN (COSTS OFF)
	SELECT val_1 FROM o_ios_sk_dup ORDER BY val_1;
SELECT val_1 FROM o_ios_sk_dup ORDER BY val_1;
EXPLAIN (COSTS OFF)
	SELECT val_1, val_2 FROM o_ios_sk_dup ORDER BY val_1;
SELECT val_1, val_2 FROM o_ios_sk_dup ORDER BY val_1;
DROP TABLE o_ios_sk_dup;

-- 2. Duplicate columns inside the *unique* secondary index that
-- becomes the table's primary in OrioleDB (no explicit PRIMARY KEY).
CREATE TABLE o_ios_pk_dup (a int NOT NULL, b text NOT NULL) USING orioledb;
CREATE UNIQUE INDEX o_ios_pk_dup_ix ON o_ios_pk_dup (a, b, a);
INSERT INTO o_ios_pk_dup
	SELECT v, repeat('x', v) FROM generate_series(1, 5) v;
EXPLAIN (COSTS OFF) SELECT a, b FROM o_ios_pk_dup ORDER BY a, b;
SELECT a, b FROM o_ios_pk_dup ORDER BY a, b;
DROP TABLE o_ios_pk_dup;

-- 3. Overlap between secondary index columns and PK columns.  The PK
-- column `a` appears in the SK; `c` does not.  fill_itup must produce
-- (a, b, c) on the SK side -- not (a, b) (would miss c) and not (a, b,
-- a, c) (would mis-shape).
CREATE TABLE o_ios_pk_sk_dup
	(a int NOT NULL, b int NOT NULL, c int NOT NULL,
	 PRIMARY KEY (a, c)) USING orioledb;
CREATE INDEX o_ios_pk_sk_dup_ix ON o_ios_pk_sk_dup (a, b);
INSERT INTO o_ios_pk_sk_dup
	SELECT v, v * 10, v * 100 FROM generate_series(1, 5) v;
EXPLAIN (COSTS OFF) SELECT a, b, c FROM o_ios_pk_sk_dup ORDER BY a, b;
SELECT a, b, c FROM o_ios_pk_sk_dup ORDER BY a, b;
DROP TABLE o_ios_pk_sk_dup;

-- 4. INCLUDE columns on the PK.  set_plain_rel_pathlist_hook() must
-- iterate only PK key columns (not its INCLUDE list) when extending
-- the secondary's indextlist, otherwise the INCLUDE'd column of PK
-- would be appended on the planner side but not present on the
-- orioledb-itupdesc side -- a natts mismatch on every IOS.
CREATE TABLE o_ios_pk_include
	(a int NOT NULL, b int NOT NULL, c int NOT NULL,
	 PRIMARY KEY (a) INCLUDE (c)) USING orioledb;
CREATE INDEX o_ios_pk_include_ix ON o_ios_pk_include (b);
INSERT INTO o_ios_pk_include
	SELECT v, v * 10, v * 100 FROM generate_series(1, 5) v;
EXPLAIN (COSTS OFF) SELECT a, b FROM o_ios_pk_include ORDER BY b;
SELECT a, b FROM o_ios_pk_include ORDER BY b;
DROP TABLE o_ios_pk_include;

-- 5. INCLUDE columns on the secondary index itself.
CREATE TABLE o_ios_sk_include
	(a int NOT NULL PRIMARY KEY, b int NOT NULL, c int NOT NULL)
	USING orioledb;
CREATE INDEX o_ios_sk_include_ix ON o_ios_sk_include (b) INCLUDE (c);
INSERT INTO o_ios_sk_include
	SELECT v, v * 10, v * 100 FROM generate_series(1, 5) v;
EXPLAIN (COSTS OFF) SELECT a, b, c FROM o_ios_sk_include ORDER BY b;
SELECT a, b, c FROM o_ios_sk_include ORDER BY b;
DROP TABLE o_ios_sk_include;

RESET enable_seqscan;
RESET enable_bitmapscan;
RESET enable_indexscan;

-- amnblocks: INSERT -> CREATE INDEX (no ANALYZE)
CREATE TABLE o_test_amnblocks1 (
	id int8 NOT NULL PRIMARY KEY,
	k int8 NOT NULL,
	c char(120) NOT NULL DEFAULT '',
	pad char(60) NOT NULL DEFAULT ''
) USING orioledb;
INSERT INTO o_test_amnblocks1 SELECT i, i, '', '' FROM generate_series(1, 10000) i;
CREATE INDEX o_test_amnblocks1_k ON o_test_amnblocks1(k);
SET enable_seqscan = off;
EXPLAIN (COSTS off)
	SELECT k FROM o_test_amnblocks1
		WHERE k IN (1000, 2000, 3000, 4000, 5000,
					6000, 7000, 8000, 9000, 10000);
SELECT relpages > 0 AS idx_pages_ok FROM pg_class
	WHERE relname = 'o_test_amnblocks1_k';
RESET enable_seqscan;
DROP TABLE o_test_amnblocks1;

-- amnblocks: INSERT -> CREATE INDEX -> ANALYZE
CREATE TABLE o_test_amnblocks2 (
	id int8 NOT NULL PRIMARY KEY,
	k int8 NOT NULL,
	c char(120) NOT NULL DEFAULT '',
	pad char(60) NOT NULL DEFAULT ''
) USING orioledb;
INSERT INTO o_test_amnblocks2 SELECT i, i, '', '' FROM generate_series(1, 10000) i;
CREATE INDEX o_test_amnblocks2_k ON o_test_amnblocks2(k);
ANALYZE o_test_amnblocks2;
SET enable_seqscan = off;
EXPLAIN (COSTS off)
	SELECT k FROM o_test_amnblocks2
		WHERE k IN (1000, 2000, 3000, 4000, 5000,
					6000, 7000, 8000, 9000, 10000);
SELECT relpages > 0 AS idx_pages_ok FROM pg_class
	WHERE relname = 'o_test_amnblocks2_k';
RESET enable_seqscan;
DROP TABLE o_test_amnblocks2;

-- amnblocks: CREATE INDEX -> INSERT -> ANALYZE
CREATE TABLE o_test_amnblocks3 (
	id int8 NOT NULL PRIMARY KEY,
	k int8 NOT NULL,
	c char(120) NOT NULL DEFAULT '',
	pad char(60) NOT NULL DEFAULT ''
) USING orioledb;
CREATE INDEX o_test_amnblocks3_k ON o_test_amnblocks3(k);
INSERT INTO o_test_amnblocks3 SELECT i, i, '', '' FROM generate_series(1, 10000) i;
ANALYZE o_test_amnblocks3;
SET enable_seqscan = off;
EXPLAIN (COSTS off)
	SELECT k FROM o_test_amnblocks3
		WHERE k IN (1000, 2000, 3000, 4000, 5000,
					6000, 7000, 8000, 9000, 10000);
SELECT relpages > 0 AS idx_pages_ok FROM pg_class
	WHERE relname = 'o_test_amnblocks3_k';
RESET enable_seqscan;
DROP TABLE o_test_amnblocks3;

-- amnblocks: VACUUM ANALYZE updates pg_class.relpages
CREATE TABLE o_test_amnblocks4 (
	id int8 NOT NULL PRIMARY KEY,
	k int8 NOT NULL,
	c char(120) NOT NULL DEFAULT '',
	pad char(60) NOT NULL DEFAULT ''
) USING orioledb;
CREATE INDEX o_test_amnblocks4_k ON o_test_amnblocks4(k);
INSERT INTO o_test_amnblocks4 SELECT i, i, '', '' FROM generate_series(1, 10000) i;
VACUUM ANALYZE o_test_amnblocks4;
SET enable_seqscan = off;
EXPLAIN (COSTS off)
	SELECT k FROM o_test_amnblocks4
		WHERE k IN (1000, 2000, 3000, 4000, 5000,
					6000, 7000, 8000, 9000, 10000);
SELECT relpages > 0 AS idx_pages_ok FROM pg_class
	WHERE relname = 'o_test_amnblocks4_k';
RESET enable_seqscan;
DROP TABLE o_test_amnblocks4;

-- allvisfrac: IOS preferred even with low correlation (random insert order)
-- With allvisfrac=1.0 the IOS heap-fetch cost drops to 0 so IOS wins
-- over bitmap even when csquared is near 0.
CREATE TABLE o_test_allvisfrac (
	id int8 NOT NULL PRIMARY KEY,
	k int8 NOT NULL,
	c char(120) NOT NULL DEFAULT '',
	pad char(60) NOT NULL DEFAULT ''
) USING orioledb;
INSERT INTO o_test_allvisfrac
	SELECT i, (i * 7919) % 10000, '', '' FROM generate_series(1, 10000) i;
CREATE INDEX o_test_allvisfrac_k ON o_test_allvisfrac(k);
ANALYZE o_test_allvisfrac;
SET enable_seqscan = off;
EXPLAIN (COSTS off)
	SELECT k FROM o_test_allvisfrac
		WHERE k IN (1000, 2000, 3000, 4000, 5000,
					6000, 7000, 8000, 9000, 10000);
RESET enable_seqscan;
DROP TABLE o_test_allvisfrac;

-- Skip scan tests below exercise PG18's _bt_preprocess_keys synthesizing a
-- skip array on the leading column.  On PG16/PG17 there are no skip arrays;
-- skip the whole block instead of maintaining version-specific expected
-- outputs for queries that test PG18-only optimization paths.
SELECT current_setting('server_version_num')::int >= 180000 AS skip_scan_supported \gset
\if :skip_scan_supported

-- PG18 btree skip scan: query with equality on a trailing column and NO
-- constraint on the leading column.  _bt_preprocess_keys generates a
-- skip array on the leading column; each iteration of the skip array
-- positions the index at the next distinct value of x and probes for
-- the y predicate.  Covers both the SkipSupport-aware path (int4 has
-- skip support: increment is n+1) and the post-advancement path through
-- o_key_data_to_key_range where the array's sk_argument carries a live
-- value with SK_BT_NEXT semantics.
CREATE TABLE o_test_skip_leading_int (
	x int NOT NULL,
	y int NOT NULL
) USING orioledb;
CREATE INDEX o_test_skip_leading_int_idx ON o_test_skip_leading_int(x, y);
INSERT INTO o_test_skip_leading_int
	SELECT g % 5, g FROM generate_series(1, 200) g;
ANALYZE o_test_skip_leading_int;

SET enable_seqscan = OFF;
SET enable_bitmapscan = OFF;
EXPLAIN (COSTS OFF)
SELECT x, y FROM o_test_skip_leading_int WHERE y = 42 ORDER BY x, y;
SELECT x, y FROM o_test_skip_leading_int WHERE y = 42 ORDER BY x, y;
-- Multiple matching y values across distinct x: every distinct x is
-- visited exactly once by the skip-array driver.
SELECT count(*), count(DISTINCT x) FROM o_test_skip_leading_int
	WHERE y IN (42, 84, 126);
RESET enable_bitmapscan;
RESET enable_seqscan;
DROP TABLE o_test_skip_leading_int;

-- Non-SkipSupport leading type (text): _bt_array_increment sets the
-- SK_BT_NEXT flag instead of generating the next discrete value, so the
-- iterator must honor "strictly > current sk_argument" as an exclusive
-- lower bound.  Covers o_key_data_to_key_range's SK_BT_NEXT/SK_BT_PRIOR
-- handling.
CREATE TABLE o_test_skip_leading_text (
	x text NOT NULL,
	y int NOT NULL
) USING orioledb;
CREATE INDEX o_test_skip_leading_text_idx ON o_test_skip_leading_text(x, y);
INSERT INTO o_test_skip_leading_text
	SELECT chr(65 + (g % 4)), g FROM generate_series(1, 200) g;
ANALYZE o_test_skip_leading_text;

SET enable_seqscan = OFF;
SET enable_bitmapscan = OFF;
EXPLAIN (COSTS OFF)
SELECT x, y FROM o_test_skip_leading_text WHERE y = 42 ORDER BY x, y;
SELECT x, y FROM o_test_skip_leading_text WHERE y = 42 ORDER BY x, y;
RESET enable_bitmapscan;
RESET enable_seqscan;
DROP TABLE o_test_skip_leading_text;

-- Backward scan over a skip array: each iteration must reposition to
-- the next-lower distinct leading value.  _bt_array_decrement is the
-- mirror of _bt_array_increment; SK_BT_PRIOR is the exclusive-upper
-- counterpart of SK_BT_NEXT.
CREATE TABLE o_test_skip_backward (
	x int NOT NULL,
	y int NOT NULL
) USING orioledb;
CREATE INDEX o_test_skip_backward_idx ON o_test_skip_backward(x, y);
INSERT INTO o_test_skip_backward
	SELECT g % 5, g FROM generate_series(1, 100) g;
ANALYZE o_test_skip_backward;

SET enable_seqscan = OFF;
SET enable_bitmapscan = OFF;
EXPLAIN (COSTS OFF)
SELECT x, y FROM o_test_skip_backward WHERE y = 42 ORDER BY x DESC, y DESC;
SELECT x, y FROM o_test_skip_backward WHERE y = 42 ORDER BY x DESC, y DESC;
RESET enable_bitmapscan;
RESET enable_seqscan;
DROP TABLE o_test_skip_backward;

-- Multi-row per distinct value across 10 distinct leading values: the
-- sentinel probe returns the first match, the narrow iterator walks
-- the remaining 2, advance sets SK_BT_NEXT, and the next probe opens
-- past sk_argument.  count = 30 confirms every match is emitted once.
CREATE TABLE o_test_skip_multirow (
	x int NOT NULL,
	y int NOT NULL
) USING orioledb;
CREATE INDEX o_test_skip_multirow_idx ON o_test_skip_multirow(x, y);
INSERT INTO o_test_skip_multirow
	SELECT x, 42 FROM generate_series(0, 9) x, generate_series(1, 3) r;
INSERT INTO o_test_skip_multirow
	SELECT x, y FROM generate_series(0, 9) x, generate_series(0, 5) y;
ANALYZE o_test_skip_multirow;

SET enable_seqscan = OFF;
SET enable_bitmapscan = OFF;
SELECT count(*), count(DISTINCT x) FROM o_test_skip_multirow WHERE y = 42;
RESET enable_bitmapscan;
RESET enable_seqscan;
DROP TABLE o_test_skip_multirow;

-- Nullable leading column: o_skip_arrays_observe_tuple deliberately
-- does not pin sk_argument to a NULL leading value (would collide with
-- the SK_ISNULL sentinel state) so the scan falls back to the broad
-- iterator on the NULL band.  Both non-NULL and NULL-leading matches
-- must still be returned correctly.
CREATE TABLE o_test_skip_nullable (
	x int,
	y int NOT NULL
) USING orioledb;
CREATE INDEX o_test_skip_nullable_idx ON o_test_skip_nullable(x, y);
INSERT INTO o_test_skip_nullable
	SELECT g % 5, g FROM generate_series(1, 30) g;
INSERT INTO o_test_skip_nullable
	SELECT NULL, g FROM generate_series(100, 104) g;
ANALYZE o_test_skip_nullable;

SET enable_seqscan = OFF;
SET enable_bitmapscan = OFF;
SELECT x, y FROM o_test_skip_nullable WHERE y = 25;
SELECT x, y FROM o_test_skip_nullable WHERE y = 102;
RESET enable_bitmapscan;
RESET enable_seqscan;
DROP TABLE o_test_skip_nullable;

-- Skip array with a non-null high_compare: WHERE x < 5 caps the array
-- so o_bt_advance_array_keys_increment's pre-check against high_compare
-- must terminate advance once sk_argument reaches the edge.  Every
-- distinct x in [0, 5) yields 3 matching tuples.
CREATE TABLE o_test_skip_bounded (
	x int NOT NULL,
	y int NOT NULL
) USING orioledb;
CREATE INDEX o_test_skip_bounded_idx ON o_test_skip_bounded(x, y);
INSERT INTO o_test_skip_bounded
	SELECT x, y FROM generate_series(0, 19) x, generate_series(1, 5) y;
ANALYZE o_test_skip_bounded;

SET enable_seqscan = OFF;
SET enable_bitmapscan = OFF;
SELECT count(*), count(DISTINCT x) FROM o_test_skip_bounded
	WHERE x < 5 AND y IN (2, 3, 4);
RESET enable_bitmapscan;
RESET enable_seqscan;
DROP TABLE o_test_skip_bounded;

\endif

-- A backward scan over an array (SAOP) key must cover every element, not just
-- the one the forward scan would start at.
CREATE TABLE o_test_array_backward (
	a int NOT NULL,
	b int NOT NULL
) USING orioledb;
CREATE INDEX o_test_array_backward_idx ON o_test_array_backward(a);
INSERT INTO o_test_array_backward SELECT a, a FROM generate_series(1, 1000) a;
ANALYZE o_test_array_backward;

SET enable_seqscan = OFF;
SET enable_bitmapscan = OFF;
SELECT a FROM o_test_array_backward WHERE a IN (1, 1000) ORDER BY a DESC;
SELECT a FROM o_test_array_backward WHERE a IN (1, 500, 1000) ORDER BY a DESC;
SELECT a FROM o_test_array_backward WHERE a IN (1, 1000) ORDER BY a;
SELECT a, b FROM o_test_array_backward WHERE a IN (1, 1000) ORDER BY a DESC;
RESET enable_bitmapscan;
RESET enable_seqscan;
DROP TABLE o_test_array_backward;

-- Exercise slowpath_unique_check(): the unique check walks right with
-- find_right_page() until the key range ends, navigating the parent locator
-- of a modify context.
--
-- It is reached without any concurrency: the descent goes to the lower bound of
-- the unique key, so when a value's index entry begins a leaf page the descent
-- lands on the page that *ends* at it and has to step right.  Re-inserting
-- every existing value therefore takes the slow path once per leaf page.  A
-- 400-byte key keeps the entries per page low, so 1000 rows span enough pages
-- for the tree to have an inner level -- without one there is no parent to
-- navigate and the test proves nothing.
CREATE TABLE o_test_unique_slowpath (
	id int NOT NULL PRIMARY KEY,
	u text NOT NULL
) USING orioledb;
INSERT INTO o_test_unique_slowpath
	SELECT g, lpad(g::text, 400, '0') FROM generate_series(1, 1000) g;
CREATE UNIQUE INDEX o_test_unique_slowpath_u ON o_test_unique_slowpath (u);

DO $$
DECLARE
	i int;
	conflicts int := 0;
BEGIN
	FOR i IN 1..1000 LOOP
		BEGIN
			INSERT INTO o_test_unique_slowpath
				VALUES (1000000 + i, lpad(i::text, 400, '0'));
		EXCEPTION WHEN unique_violation THEN
			conflicts := conflicts + 1;
		END;
	END LOOP;
	RAISE NOTICE 'conflicts: %', conflicts;
END $$;

-- Every duplicate must have been rejected, and the values reachable through the
-- unique index must still match the table.
SELECT count(*) FROM o_test_unique_slowpath;
SET enable_seqscan = OFF;
SELECT count(*), count(DISTINCT u) FROM o_test_unique_slowpath
	WHERE u > lpad('', 400, '0');
RESET enable_seqscan;

-- A value the table does not hold still has to pass the check and insert.
INSERT INTO o_test_unique_slowpath VALUES (2000001, lpad('2000001', 400, '0'));
SELECT count(*) FROM o_test_unique_slowpath;
DROP TABLE o_test_unique_slowpath;

SELECT orioledb_parallel_debug_stop();
DROP EXTENSION orioledb CASCADE;
DROP SCHEMA indices CASCADE;
RESET search_path;
