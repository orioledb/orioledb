/* contrib/orioledb/sql/orioledb--1.10--1.11_dev.sql */

-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "ALTER EXTENSION orioledb UPDATE TO '1.11'" to load this file. \quit

CREATE FUNCTION orioledb_test_corrupt_toast(relid oid, mode text)
RETURNS int4
AS 'MODULE_PATHNAME'
VOLATILE LANGUAGE C;

CREATE FUNCTION orioledb_prefetch_buffers_held()
RETURNS int
AS 'MODULE_PATHNAME'
VOLATILE LANGUAGE C;

CREATE FUNCTION orioledb_prefetch_stats(OUT reads bigint, OUT pages bigint,
										OUT sync_pages bigint)
RETURNS record
AS 'MODULE_PATHNAME'
VOLATILE LANGUAGE C;
