CREATE SCHEMA createas;
SET SESSION search_path = 'createas';

CREATE MATERIALIZED VIEW test_matview AS SELECT 1;
DROP MATERIALIZED VIEW test_matview;

CREATE EXTENSION orioledb;

CREATE TABLE o_test_create_as (order_id, item_id, quantity, price)
	USING orioledb AS (VALUES (100, 1, 4, 100.00), (100, 3, 1, 200.00));
SELECT orioledb_tbl_indices('o_test_create_as'::regclass);
-- Should fail - exists
CREATE TABLE o_test_create_as (order_id, item_id, quantity, price)
	USING orioledb AS (VALUES (100, 1, 4, 100.00), (100, 3, 1, 200.00));
SELECT * FROM o_test_create_as;

BEGIN;
CREATE TABLE o_test_create_as_abort (order_id, item_id, quantity, price)
	USING orioledb AS (VALUES (100, 1, 4, 100.00), (100, 3, 1, 200.00));
SELECT * FROM o_test_create_as_abort;
ROLLBACK;

CREATE TABLE o_test_create_as_less_atts (order_id, item_id)
	USING orioledb AS (VALUES (100, 1, 4, 100.00), (100, 3, 1, 200.00));
SELECT * FROM o_test_create_as_less_atts;

CREATE TABLE o_test_create_as_no_atts
	USING orioledb AS (VALUES (100, 1, 4, 100.00), (100, 3, 1, 200.00));
SELECT * FROM o_test_create_as_no_atts;

CREATE TABLE o_test_create_as_with_compress (order_id, item_id, quantity, price)
	USING orioledb WITH (compress = 1) AS
		(VALUES (100, 1, 4, 100.00), (100, 3, 1, 200.00));
SELECT orioledb_tbl_indices('o_test_create_as_with_compress'::regclass);
SELECT * FROM o_test_create_as_with_compress;

CREATE TABLE o_test_create_as_with_data (order_id, item_id, quantity, price)
	USING orioledb AS (VALUES (100, 1, 4, 100.00), (100, 3, 1, 200.00))
	WITH DATA;
SELECT * FROM o_test_create_as_with_data;
SELECT relname FROM orioledb_table_oids()
	JOIN pg_class ON reloid = oid WHERE relname = 'o_test_create_as_with_data';
DROP TABLE o_test_create_as_with_data;
SELECT * FROM o_test_create_as_with_data;
SELECT relname FROM orioledb_table_oids()
	JOIN pg_class ON reloid = oid WHERE relname = 'o_test_create_as_with_data';

CREATE TABLE o_test_create_as_no_data (order_id, item_id, quantity, price)
	USING orioledb AS (VALUES (100, 1, 4, 100.00), (100, 3, 1, 200.00))
	WITH NO DATA;
SELECT * FROM o_test_create_as_no_data;
INSERT INTO o_test_create_as_no_data
	VALUES (100, 1, 4, 100.00), (100, 3, 1, 200.00);
SELECT * FROM o_test_create_as_no_data;

-- EXPLAIN ANALYZE tests

-- Wrapper function, which converts result of SQL query to the text
CREATE OR REPLACE FUNCTION query_to_text(sql TEXT, out result text)
	RETURNS SETOF TEXT AS $$
	BEGIN
		FOR result IN EXECUTE sql LOOP
			RETURN NEXT;
		END LOOP;
	END $$
LANGUAGE plpgsql;

BEGIN;
SET LOCAL default_table_access_method = 'orioledb';
SELECT regexp_replace(t, '[\d\.]+', 'x', 'g')
	FROM query_to_text($$
		EXPLAIN (ANALYZE, COSTS OFF, SUMMARY OFF, TIMING OFF)
			SELECT * INTO tbl_into FROM generate_series(1,3) a; $$) as t;
COMMIT;

BEGIN;
SET LOCAL default_table_access_method = 'orioledb';
SELECT regexp_replace(t, '[\d\.]+', 'x', 'g')
	FROM query_to_text($$
		EXPLAIN (ANALYZE, COSTS OFF, SUMMARY OFF, TIMING OFF)
			CREATE TABLE tbl_as_nodata (a)
				AS SELECT generate_series(1,3) WITH NO DATA; $$) as t;
SELECT * FROM tbl_as_nodata;
SELECT regexp_replace(t, '[\d\.]+', 'x', 'g')
	FROM query_to_text($$
		EXPLAIN (ANALYZE, COSTS OFF, SUMMARY OFF, TIMING OFF)
			CREATE TABLE tbl_as_nodata (a)
				AS SELECT generate_series(1,3) WITH NO DATA; $$) as t;
ROLLBACK;

BEGIN;
SET LOCAL default_table_access_method = 'orioledb';
SELECT regexp_replace(t, '[\d\.]+', 'x', 'g')
	FROM query_to_text($$
		EXPLAIN (ANALYZE, COSTS OFF, SUMMARY OFF, TIMING OFF)
			CREATE TABLE tbl_as_nodata (a)
				AS SELECT generate_series(1,3) WITH NO DATA; $$) as t;
COMMIT;

BEGIN;
SET LOCAL default_table_access_method = 'orioledb';
SELECT regexp_replace(t, '[\d\.]+', 'x', 'g')
	FROM query_to_text($$
		EXPLAIN (ANALYZE, COSTS OFF, SUMMARY OFF, TIMING OFF)
			CREATE TABLE tbl_as_data (a)
				AS SELECT generate_series(1,3) WITH DATA; $$) as t;
SELECT * FROM tbl_as_data;
SELECT regexp_replace(t, '[\d\.]+', 'x', 'g')
	FROM query_to_text($$
		EXPLAIN (ANALYZE, COSTS OFF, SUMMARY OFF, TIMING OFF)
			CREATE TABLE tbl_as_data (a)
				AS SELECT generate_series(1,3) WITH DATA; $$) as t;
ROLLBACK;

BEGIN;
SET LOCAL default_table_access_method = 'orioledb';
SELECT regexp_replace(t, '[\d\.]+', 'x', 'g')
	FROM query_to_text($$
		EXPLAIN (ANALYZE, COSTS OFF, SUMMARY OFF, TIMING OFF)
			CREATE TABLE tbl_as_data (a)
				AS SELECT generate_series(1,3) WITH DATA; $$) as t;
COMMIT;

SELECT * FROM tbl_into;
SELECT * FROM tbl_as_nodata;
SELECT * FROM tbl_as_data;

CREATE SEQUENCE o_matview_seq;
CREATE MATERIALIZED VIEW o_test_matview (order_id, item_id, quantity, price)
	USING orioledb AS (VALUES (100, 1, 'a',
							   nextval('o_matview_seq'::regclass)),
							  (100, 3, 'b',
							   nextval('o_matview_seq'::regclass)));
SELECT orioledb_tbl_indices('o_test_matview'::regclass);
SELECT * FROM o_test_matview;
SELECT * FROM o_test_matview;
REFRESH MATERIALIZED VIEW o_test_matview;
SELECT orioledb_tbl_indices('o_test_matview'::regclass);
SELECT * FROM o_test_matview;
SELECT * FROM o_test_matview;
REFRESH MATERIALIZED VIEW o_test_matview;
SELECT * FROM o_test_matview;
SELECT * FROM o_test_matview;

CREATE INDEX o_test_matview_ix1 ON o_test_matview (item_id DESC);
SELECT orioledb_tbl_indices('o_test_matview'::regclass);
SET enable_seqscan = off;
EXPLAIN (COSTS OFF) SELECT * FROM o_test_matview ORDER BY item_id DESC;
SELECT * FROM o_test_matview ORDER BY item_id DESC;
REINDEX INDEX o_test_matview_ix1;
EXPLAIN (COSTS OFF) SELECT * FROM o_test_matview ORDER BY item_id DESC;
SELECT * FROM o_test_matview ORDER BY item_id DESC;

CREATE INDEX o_test_matview_ix2 ON o_test_matview (quantity);
SELECT orioledb_tbl_indices('o_test_matview'::regclass);
ALTER MATERIALIZED VIEW o_test_matview RENAME quantity TO quantity2;
SELECT orioledb_tbl_indices('o_test_matview'::regclass);
SELECT orioledb_table_description('o_test_matview'::regclass);
\d+ o_test_matview
EXPLAIN (COSTS OFF) SELECT * FROM o_test_matview ORDER BY quantity2;
SELECT * FROM o_test_matview ORDER BY quantity2;

REFRESH MATERIALIZED VIEW o_test_matview WITH NO DATA;
SELECT * FROM o_test_matview;
REFRESH MATERIALIZED VIEW o_test_matview;
SELECT * FROM o_test_matview;

CREATE MATERIALIZED VIEW o_test_matview_no_data
	(order_id, item_id, quantity, price) USING orioledb
	AS (VALUES (100, 1, 4, nextval('o_matview_seq'::regclass)),
			   (100, 3, 1, nextval('o_matview_seq'::regclass)))
	WITH NO DATA;

SELECT relname FROM orioledb_table_oids() JOIN pg_class ON reloid = oid
	WHERE relname = 'o_test_matview_no_data';

SELECT * FROM o_test_matview_no_data;
REFRESH MATERIALIZED VIEW o_test_matview_no_data;
SELECT * FROM o_test_matview_no_data;
DROP MATERIALIZED VIEW o_test_matview_no_data;

SELECT relname FROM orioledb_table_oids() JOIN pg_class ON reloid = oid
	WHERE relname = 'o_test_matview_no_data';

CREATE TABLE pg_test_refresh_tbl_instead_of_matview AS SELECT 1;
REFRESH MATERIALIZED VIEW pg_test_refresh_tbl_instead_of_matview;
TABLE pg_test_refresh_tbl_instead_of_matview;

CREATE MATERIALIZED VIEW pg_test_refresh_matview_no_data AS SELECT 1;
TABLE pg_test_refresh_matview_no_data;
REFRESH MATERIALIZED VIEW pg_test_refresh_matview_no_data;
TABLE pg_test_refresh_matview_no_data;
REFRESH MATERIALIZED VIEW pg_test_refresh_matview_no_data WITH NO DATA;
TABLE pg_test_refresh_matview_no_data;
REFRESH MATERIALIZED VIEW pg_test_refresh_matview_no_data;
TABLE pg_test_refresh_matview_no_data;

-- REFRESH CONCURRENTLY is run as a plain refresh, but must still reject what
-- PostgreSQL rejects
CREATE TABLE o_test_mv_conc_tbl (a int, b int) USING orioledb;
INSERT INTO o_test_mv_conc_tbl VALUES (1, 1), (1, 2), (2, 3);
CREATE MATERIALIZED VIEW o_test_mv_conc USING orioledb
	AS SELECT a, b FROM o_test_mv_conc_tbl;
REFRESH MATERIALIZED VIEW CONCURRENTLY o_test_mv_conc;
CREATE UNIQUE INDEX o_test_mv_conc_partial ON o_test_mv_conc (b) WHERE b > 1;
REFRESH MATERIALIZED VIEW CONCURRENTLY o_test_mv_conc;
DROP INDEX o_test_mv_conc_partial;
CREATE UNIQUE INDEX o_test_mv_conc_expr ON o_test_mv_conc ((b + 1));
REFRESH MATERIALIZED VIEW CONCURRENTLY o_test_mv_conc;
DROP INDEX o_test_mv_conc_expr;
CREATE UNIQUE INDEX o_test_mv_conc_ix ON o_test_mv_conc (b);
INSERT INTO o_test_mv_conc_tbl VALUES (3, 4);
REFRESH MATERIALIZED VIEW CONCURRENTLY o_test_mv_conc;
SELECT * FROM o_test_mv_conc ORDER BY b;
REFRESH MATERIALIZED VIEW CONCURRENTLY o_test_mv_conc WITH NO DATA;

CREATE MATERIALIZED VIEW o_test_mv_conc_np USING orioledb
	AS SELECT a, b FROM o_test_mv_conc_tbl WITH NO DATA;
CREATE UNIQUE INDEX o_test_mv_conc_np_ix ON o_test_mv_conc_np (b);
REFRESH MATERIALIZED VIEW CONCURRENTLY o_test_mv_conc_np;
SELECT * FROM o_test_mv_conc_np;
DROP MATERIALIZED VIEW o_test_mv_conc, o_test_mv_conc_np;
DROP TABLE o_test_mv_conc_tbl;

-- The index predicates must be evaluated as the matview owner, not as the
-- user running the REFRESH, and since PostgreSQL 17 with a safe search_path
CREATE ROLE regress_mv_conc_owner;
GRANT ALL ON SCHEMA createas TO regress_mv_conc_owner;
CREATE FUNCTION o_test_mv_conc_pred(int) RETURNS bool LANGUAGE plpgsql IMMUTABLE
AS $$
BEGIN
	IF current_user <> 'regress_mv_conc_owner' THEN
		RAISE NOTICE 'predicate evaluated as the wrong user';
	END IF;
	IF current_setting('server_version_num')::int >= 170000 AND
	   current_setting('search_path') <> 'pg_catalog, pg_temp' THEN
		RAISE NOTICE 'predicate evaluated with the caller''s search_path';
	END IF;
	RETURN true;
END $$;
CREATE TABLE o_test_mv_conc_tbl (a int) USING orioledb;
INSERT INTO o_test_mv_conc_tbl VALUES (1);
GRANT SELECT ON o_test_mv_conc_tbl TO regress_mv_conc_owner;
CREATE MATERIALIZED VIEW o_test_mv_conc USING orioledb
	AS SELECT a FROM o_test_mv_conc_tbl;
ALTER MATERIALIZED VIEW o_test_mv_conc OWNER TO regress_mv_conc_owner;
SET ROLE regress_mv_conc_owner;
CREATE UNIQUE INDEX o_test_mv_conc_ix ON o_test_mv_conc (a)
	WHERE o_test_mv_conc_pred(1);
RESET ROLE;
-- Reconnect to drop the predicate cached in relcache by CREATE INDEX
\c
SET SESSION search_path = 'createas';
REFRESH MATERIALIZED VIEW CONCURRENTLY o_test_mv_conc;
-- The owner's search_path must not outlive the checks
SHOW search_path;
DROP MATERIALIZED VIEW o_test_mv_conc;
DROP TABLE o_test_mv_conc_tbl;
DROP FUNCTION o_test_mv_conc_pred(int);
REVOKE ALL ON SCHEMA createas FROM regress_mv_conc_owner;
DROP ROLE regress_mv_conc_owner;

RESET enable_seqscan;

SET allow_in_place_tablespaces = true;
CREATE TABLESPACE regress_tblspace LOCATION '';

CREATE SEQUENCE o_test_mv_select_seq;

CREATE TABLE o_test_mv_select_table USING orioledb
	AS VALUES (nextval('o_test_mv_select_seq'::regclass)),
			  (nextval('o_test_mv_select_seq'::regclass));
EXPLAIN (COSTS OFF) SELECT * FROM o_test_mv_select_table;
SELECT * FROM o_test_mv_select_table;
CREATE MATERIALIZED VIEW o_test_mv_select USING orioledb AS SELECT * FROM o_test_mv_select_table;
ALTER MATERIALIZED VIEW o_test_mv_select SET TABLESPACE regress_tblspace;
SELECT * FROM o_test_mv_select;
DROP MATERIALIZED VIEW o_test_mv_select;

DROP EXTENSION orioledb CASCADE;
DROP SCHEMA createas CASCADE;
DROP TABLESPACE regress_tblspace;
RESET search_path;
