/* contrib/orioledb/sql/orioledb--1.10--1.11_dev.sql */

-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "ALTER EXTENSION orioledb UPDATE TO '1.11'" to load this file. \quit

-- This backend's B-tree page merge attempts and their outcomes
CREATE FUNCTION orioledb_merge_stats(OUT attempts int8,
									 OUT merged int8,
									 OUT no_undo int8,
									 OUT no_room int8,
									 OUT other int8,
									 OUT skipped_hint int8,
									 OUT skipped_undo int8)
RETURNS record
AS 'MODULE_PATHNAME'
VOLATILE LANGUAGE C;
