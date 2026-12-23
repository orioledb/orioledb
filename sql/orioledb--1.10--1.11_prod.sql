/* contrib/orioledb/sql/orioledb--1.10--1.11_prod.sql */

-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "ALTER EXTENSION orioledb UPDATE TO '1.11'" to load this file. \quit

CREATE FUNCTION orioledb_pg_rewind_new_row_versions(old_rows_table oid)
RETURNS SETOF bytea
AS 'MODULE_PATHNAME'
VOLATILE LANGUAGE C;
REVOKE ALL ON FUNCTION orioledb_pg_rewind_new_row_versions(old_rows_table oid) FROM PUBLIC;

CREATE FUNCTION orioledb_pg_rewind_divergence_timeline(switchpoint pg_lsn)
RETURNS bigint
AS 'MODULE_PATHNAME'
VOLATILE LANGUAGE C;
REVOKE ALL ON FUNCTION orioledb_pg_rewind_divergence_timeline(switchpoint pg_lsn) FROM PUBLIC;

CREATE FUNCTION orioledb_pg_rewind_divergence_keys(switchpoint pg_lsn)
RETURNS SETOF bytea
AS 'MODULE_PATHNAME'
VOLATILE LANGUAGE C;
REVOKE ALL ON FUNCTION orioledb_pg_rewind_divergence_keys(switchpoint pg_lsn) FROM PUBLIC;
