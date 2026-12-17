CREATE SCHEMA tablespace;
SET SESSION search_path = 'tablespace';
CREATE EXTENSION orioledb;

SET allow_in_place_tablespaces = true;
CREATE TABLESPACE regress_tblspace LOCATION '';

CREATE DATABASE tblspace_test_db TABLESPACE regress_tblspace;

CREATE TABLE foo_def (i int) USING orioledb TABLESPACE pg_default;
\d+ foo_def
INSERT INTO foo_def VALUES (54), (12), (7);
TABLE foo_def;
CREATE INDEX foo_def_ix1 ON foo_def(i) TABLESPACE regress_tblspace;
BEGIN;
SET enable_seqscan = off;
EXPLAIN (COSTS OFF) SELECT * FROM foo_def ORDER BY i;
SELECT * FROM foo_def ORDER BY i;
COMMIT;

CREATE TABLE foo_def_pg (i int) USING heap TABLESPACE pg_default;
\d+ foo_def_pg
INSERT INTO foo_def_pg VALUES (32), (73), (71);
TABLE foo_def_pg;

CREATE TABLE foo (i int) USING orioledb TABLESPACE regress_tblspace;
\d+ foo
INSERT INTO foo VALUES(3);
TABLE foo;

\c tblspace_test_db
CREATE SCHEMA tblspace_test_schema;
SET SESSION search_path = 'tblspace_test_schema';
CREATE EXTENSION orioledb;

-- Explicit pg_default differs from this database's default tablespace
CREATE TABLE pk_def (id int PRIMARY KEY) USING orioledb TABLESPACE pg_default;
DROP TABLE pk_def;
CREATE TABLE foo_def (i int) USING orioledb TABLESPACE pg_default;
\d+ foo_def
INSERT INTO foo_def VALUES (66), (17), (35);
TABLE foo_def;

CREATE TABLE foo (i int) USING orioledb;
\d+ foo
INSERT INTO foo VALUES(3);
TABLE foo;

\c regression
SET SESSION search_path = 'tablespace';

CREATE TABLE atable USING orioledb AS VALUES (1), (2);
CREATE UNIQUE INDEX anindex ON atable(column1 DESC);
\d+ atable
INSERT INTO atable VALUES(3);
TABLE atable;
BEGIN;
SET LOCAL enable_seqscan = off;
EXPLAIN (COSTS OFF) SELECT * FROM atable ORDER BY column1;
SELECT * FROM atable ORDER BY column1;
COMMIT;

ALTER TABLE atable SET TABLESPACE pg_default;
SELECT 
    CASE 
        WHEN reltablespace = 0 THEN 'pg_default'
        ELSE 'custom tablespace'
    END AS tablespace_name
FROM pg_class
WHERE relname = 'atable' AND relnamespace = 'tablespace'::regnamespace;
\d+ atable
INSERT INTO atable VALUES(4);
TABLE atable;
BEGIN;
SET LOCAL enable_seqscan = off;
EXPLAIN (COSTS OFF) SELECT * FROM atable ORDER BY column1;
SELECT * FROM atable ORDER BY column1;
COMMIT;

BEGIN;
SELECT orioledb_tbl_indices('atable'::regclass);
ALTER TABLE atable SET TABLESPACE regress_tblspace;
SELECT 
    CASE 
        WHEN reltablespace = 0 THEN 'pg_default'
        ELSE 'custom tablespace'
    END AS tablespace_name
FROM pg_class
WHERE relname = 'atable' AND relnamespace = 'tablespace'::regnamespace;
\d+ atable
INSERT INTO atable VALUES(5);
TABLE atable;
SET LOCAL enable_seqscan = off;
EXPLAIN (COSTS OFF) SELECT * FROM atable ORDER BY column1;
SELECT * FROM atable ORDER BY column1;
ROLLBACK;
SELECT 
    CASE 
        WHEN reltablespace = 0 THEN 'pg_default'
        ELSE 'custom tablespace'
    END AS tablespace_name
FROM pg_class
WHERE relname = 'atable' AND relnamespace = 'tablespace'::regnamespace;
\d+ atable

BEGIN;
ALTER TABLE atable SET TABLESPACE regress_tblspace;
SELECT 
    CASE 
        WHEN reltablespace = 0 THEN 'pg_default'
        ELSE 'custom tablespace'
    END AS tablespace_name
FROM pg_class
WHERE relname = 'atable' AND relnamespace = 'tablespace'::regnamespace;
\d+ atable
INSERT INTO atable VALUES(6);
TABLE atable;
SET LOCAL enable_seqscan = off;
EXPLAIN (COSTS OFF) SELECT * FROM atable ORDER BY column1;
SELECT * FROM atable ORDER BY column1;
COMMIT;
SELECT 
    CASE 
        WHEN reltablespace = 0 THEN 'pg_default'
        ELSE 'custom tablespace'
    END AS tablespace_name
FROM pg_class
WHERE relname = 'atable' AND relnamespace = 'tablespace'::regnamespace;
\d+ atable

SELECT orioledb_tbl_indices('atable'::regclass);
ALTER TABLE atable ADD CONSTRAINT atable_pk PRIMARY KEY (column1);
SELECT orioledb_tbl_indices('atable'::regclass);
BEGIN;
SET LOCAL enable_seqscan = off;
EXPLAIN (COSTS OFF) SELECT * FROM atable ORDER BY column1;
SELECT * FROM atable ORDER BY column1;
COMMIT;

SELECT orioledb_tbl_indices('atable'::regclass);
ALTER TABLE atable DROP CONSTRAINT atable_pk;
SELECT orioledb_tbl_indices('atable'::regclass);
BEGIN;
SET LOCAL enable_seqscan = off;
EXPLAIN (COSTS OFF) SELECT * FROM atable ORDER BY column1;
SELECT * FROM atable ORDER BY column1;
COMMIT;
SELECT orioledb_tbl_structure('atable'::regclass, 'ne');

SELECT orioledb_tbl_indices('atable'::regclass);
ALTER INDEX anindex SET TABLESPACE regress_tblspace;
SELECT orioledb_tbl_indices('atable'::regclass);
BEGIN;
EXPLAIN (COSTS OFF) SELECT * FROM atable;
SELECT * FROM atable;
SET LOCAL enable_seqscan = off;
EXPLAIN (COSTS OFF) SELECT * FROM atable ORDER BY column1;
SELECT * FROM atable ORDER BY column1;
COMMIT;
SELECT orioledb_tbl_structure('atable'::regclass, 'ne');
\d+ atable
INSERT INTO atable VALUES(7);
TABLE atable;
BEGIN;
SET LOCAL enable_seqscan = off;
EXPLAIN (COSTS OFF) SELECT * FROM atable ORDER BY column1;
SELECT * FROM atable ORDER BY column1;
COMMIT;

ALTER INDEX anindex SET TABLESPACE pg_default;
SELECT orioledb_tbl_indices('atable'::regclass);

CREATE INDEX atable_ix2 ON atable(column1) TABLESPACE regress_tblspace;
SELECT orioledb_tbl_indices('atable'::regclass);

ALTER INDEX atable_ix2 SET TABLESPACE pg_default;
SELECT orioledb_tbl_indices('atable'::regclass);

ALTER INDEX atable_ix2 SET TABLESPACE regress_tblspace;
SELECT orioledb_tbl_indices('atable'::regclass);

DROP INDEX atable_ix2;
SELECT orioledb_tbl_indices('atable'::regclass);

ALTER TABLE atable SET (fillfactor=80);
\d+ atable

DROP TABLE atable;

DROP DATABASE tblspace_test_db;

ALTER TABLE ALL IN TABLESPACE regress_tblspace SET TABLESPACE pg_default;
ALTER INDEX ALL IN TABLESPACE regress_tblspace SET TABLESPACE pg_default;
ALTER MATERIALIZED VIEW ALL IN TABLESPACE regress_tblspace SET TABLESPACE pg_default;
-- Should show notice that nothing was done
ALTER TABLE ALL IN TABLESPACE regress_tblspace SET TABLESPACE pg_default;
ALTER TABLESPACE regress_tblspace RENAME TO regress_tblspace_renamed;
ALTER MATERIALIZED VIEW ALL IN TABLESPACE regress_tblspace_renamed SET TABLESPACE pg_default;


-- The table data lives in the primary key, which is placed by its own
-- tablespace, so a PRIMARY KEY without USING INDEX TABLESPACE warns.
CREATE TABLE pk_ts_col (id int PRIMARY KEY, v text)
	USING orioledb TABLESPACE regress_tblspace_renamed;
CREATE TABLE pk_ts_tbl (id int, v text, PRIMARY KEY (id))
	USING orioledb TABLESPACE regress_tblspace_renamed;
-- No warning: PK tablespace given, no primary key, default tablespace, or heap
CREATE TABLE pk_ts_ok1 (id int PRIMARY KEY USING INDEX TABLESPACE regress_tblspace_renamed, v text)
	USING orioledb TABLESPACE regress_tblspace_renamed;
CREATE TABLE pk_ts_ok2 (id int, v text) USING orioledb TABLESPACE regress_tblspace_renamed;
CREATE TABLE pk_ts_ok3 (id int PRIMARY KEY, v text) USING orioledb;
CREATE TABLE pk_ts_ok4 (id int PRIMARY KEY, v text) USING heap TABLESPACE regress_tblspace_renamed;
CREATE TABLE pk_ts_ok5 (id int PRIMARY KEY, v text) USING orioledb TABLESPACE pg_default;
SET default_tablespace = regress_tblspace_renamed;
CREATE TABLE pk_ts_ok6 (id int PRIMARY KEY, v text) USING orioledb TABLESPACE regress_tblspace_renamed;
RESET default_tablespace;
-- The primary key can also come from LIKE, a partitioned parent or ALTER TABLE
CREATE TABLE pk_ts_src (id int PRIMARY KEY, v text) USING orioledb;
CREATE TABLE pk_ts_like (LIKE pk_ts_src INCLUDING INDEXES)
	USING orioledb TABLESPACE regress_tblspace_renamed;
CREATE TABLE pk_ts_parent (id int PRIMARY KEY, v text) PARTITION BY RANGE (id);
CREATE TABLE pk_ts_part PARTITION OF pk_ts_parent FOR VALUES FROM (0) TO (10)
	USING orioledb TABLESPACE regress_tblspace_renamed;
CREATE TABLE pk_ts_alter (id int NOT NULL) USING orioledb TABLESPACE regress_tblspace_renamed;
ALTER TABLE pk_ts_alter ADD PRIMARY KEY (id);
-- No warning: the PK tablespace is given, there is no PK (CTAS), table exists
CREATE TABLE pk_ts_alter_ok (id int NOT NULL) USING orioledb TABLESPACE regress_tblspace_renamed;
ALTER TABLE pk_ts_alter_ok ADD PRIMARY KEY (id) USING INDEX TABLESPACE regress_tblspace_renamed;
CREATE TABLE pk_ts_ctas USING orioledb TABLESPACE regress_tblspace_renamed AS SELECT 1 AS id;
CREATE TABLE pk_ts_exists (id int PRIMARY KEY) USING orioledb;
CREATE TABLE IF NOT EXISTS pk_ts_exists (id int PRIMARY KEY) USING orioledb TABLESPACE regress_tblspace_renamed;
DROP TABLE pk_ts_src, pk_ts_like, pk_ts_parent, pk_ts_alter, pk_ts_alter_ok,
	pk_ts_ctas, pk_ts_exists;
-- Only the tablespace of the primary key itself counts, not of other indexes
CREATE TABLE pk_ts_other (id int PRIMARY KEY, v text UNIQUE USING INDEX TABLESPACE regress_tblspace_renamed)
	USING orioledb TABLESPACE regress_tblspace_renamed;
-- Moving the table does not move its primary key
CREATE TABLE pk_ts_move (id int PRIMARY KEY, v text) USING orioledb;
ALTER TABLE pk_ts_move SET TABLESPACE regress_tblspace_renamed;
CREATE TABLE pk_ts_move_ok (id int PRIMARY KEY USING INDEX TABLESPACE regress_tblspace_renamed, v text)
	USING orioledb;
ALTER TABLE pk_ts_move_ok SET TABLESPACE regress_tblspace_renamed;
-- A partition attached with its primary key elsewhere, and a primary key
-- added to a partitioned table
CREATE TABLE pk_ts_aparent (id int, v text) PARTITION BY RANGE (id);
CREATE TABLE pk_ts_apart (id int PRIMARY KEY, v text)
	USING orioledb TABLESPACE regress_tblspace_renamed;
ALTER TABLE pk_ts_aparent ATTACH PARTITION pk_ts_apart FOR VALUES FROM (0) TO (10);
CREATE TABLE pk_ts_apart2 PARTITION OF pk_ts_aparent FOR VALUES FROM (10) TO (20)
	USING orioledb TABLESPACE regress_tblspace_renamed;
ALTER TABLE pk_ts_aparent ADD PRIMARY KEY (id);
DROP TABLE pk_ts_aparent, pk_ts_other, pk_ts_move, pk_ts_move_ok;
DROP TABLE pk_ts_col, pk_ts_tbl, pk_ts_ok1, pk_ts_ok2, pk_ts_ok3, pk_ts_ok4,
	pk_ts_ok5, pk_ts_ok6;

DROP TABLESPACE regress_tblspace_renamed;

-- TODO: Add tablespaces support to iterate_files
-- TODO: Add test for symlinked tablespaces, probably
-- \set cwd `echo "$PWD/tblspc"`
-- CREATE TABLESPACE regress_tblspace LOCATION :'cwd';

DROP EXTENSION orioledb CASCADE;
DROP SCHEMA tablespace CASCADE;
RESET search_path;
