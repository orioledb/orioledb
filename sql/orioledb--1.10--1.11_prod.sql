/* contrib/orioledb/sql/orioledb--1.10--1.11_prod.sql */

-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "ALTER EXTENSION orioledb UPDATE TO '1.11'" to load this file. \quit

CREATE FUNCTION orioledb_pg_rewind_add_keys(ix_type int4, datoid oid, reloid oid, relnode oid, spcoid oid, nkeys int4, keys bytea)
RETURNS void
AS 'MODULE_PATHNAME'
VOLATILE STRICT LANGUAGE C;
REVOKE ALL ON FUNCTION orioledb_pg_rewind_add_keys(ix_type int4, datoid oid, reloid oid, relnode oid, spcoid oid, nkeys int4, keys bytea) FROM PUBLIC;

CREATE FUNCTION orioledb_pg_rewind_new_row_versions()
RETURNS SETOF bytea
AS 'MODULE_PATHNAME'
VOLATILE LANGUAGE C;
REVOKE ALL ON FUNCTION orioledb_pg_rewind_new_row_versions() FROM PUBLIC;

CREATE FUNCTION orioledb_pg_rewind_leaf_attlens(datoid oid, reloid oid, relnode oid, spcoid oid, version int4)
RETURNS int2[]
AS 'MODULE_PATHNAME'
VOLATILE STRICT LANGUAGE C;
REVOKE ALL ON FUNCTION orioledb_pg_rewind_leaf_attlens(datoid oid, reloid oid, relnode oid, spcoid oid, version int4) FROM PUBLIC;

CREATE FUNCTION orioledb_pg_rewind_divergence_timeline(switchpoint pg_lsn)
RETURNS bigint
AS 'MODULE_PATHNAME'
VOLATILE LANGUAGE C;
REVOKE ALL ON FUNCTION orioledb_pg_rewind_divergence_timeline(switchpoint pg_lsn) FROM PUBLIC;

CREATE FUNCTION orioledb_pg_rewind_divergence_keys(switchpoint pg_lsn, include_header boolean DEFAULT false)
RETURNS SETOF bytea
AS 'MODULE_PATHNAME'
VOLATILE LANGUAGE C;
REVOKE ALL ON FUNCTION orioledb_pg_rewind_divergence_keys(switchpoint pg_lsn, include_header boolean) FROM PUBLIC;
