/*-------------------------------------------------------------------------
 *
 * pg_rewind_format.h
 *		Formats shared by the pg_rewind plugin and the server.
 *
 * Copyright (c) 2026, Oriole DB Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/include/recovery/pg_rewind_format.h
 *
 * Frontend-safe: only c.h types.
 *
 *-------------------------------------------------------------------------
 */
#ifndef __PG_REWIND_FORMAT_H__
#define __PG_REWIND_FORMAT_H__

/*
 * The keys the plugin sends to the source, one flags byte per key.
 *
 * REWIND_KEY_TUPLE: the plugin took a whole tuple from the target's WAL; the
 * source makes the key of it.
 * REWIND_KEY_BRIDGE_IPTR: the item pointer of a bridge index entry; the
 * source makes the key of it.
 * REWIND_KEY_INDEX_GONE: a key of SYS_TREES_O_INDICES whose index the target
 * may have dropped.  The source sends the whole tree of such an index.
 */
#define REWIND_KEY_TUPLE		(1 << 0)
#define REWIND_KEY_BRIDGE_IPTR	(1 << 1)
#define REWIND_KEY_INDEX_GONE	(1 << 2)
#define REWIND_KEY_FLAGS_MASK	(REWIND_KEY_TUPLE | REWIND_KEY_BRIDGE_IPTR | \
								 REWIND_KEY_INDEX_GONE)

/* Control rows before the tree rows carry OXids that must be resolved. */
#define REWIND_CHECK_OXIDS_TYPE  (-1)

/* The fixed part of a promotion key, excluding the key data. */
#define REWIND_KEY_ENTRY_HEADER_SIZE (sizeof(uint64) + 6 * sizeof(uint32) + 2 * sizeof(uint8))

/* Flags, format flags and length of a key */
#define REWIND_KEY_HEADER_SIZE	(2 * sizeof(uint8) + sizeof(uint32))

/*
 * The plugin sends the keys of a tree in orioledb_pg_rewind_add_keys() calls
 * of at most this size, and the source returns its answer in pieces of about
 * this size: each must fit a bytea.
 */
#define REWIND_KEYS_ROW_SIZE	(64 * 1024 * 1024)
#define REWIND_OUTPUT_CHUNK		(8 * 1024 * 1024)

/*
 * The rewind file the plugin writes into the target's orioledb_data:
 *
 *		header: magic, version, chkptrec, divXid, checkpoint number, chkptredo,
 *				the wiped tree count and OIDs, then the scan hint count and entries
 *		the answer of the source, see orioledb_pg_rewind_new_row_versions()
 *		CRC-32C of all the above
 *
 * The header and the CRC are in host byte order: the file stays on the host
 * that wrote it.  The answer of the source is in network byte order.
 */
#define REWIND_FILE_MAGIC		0x4F52574E	/* "ORWN" */
#define REWIND_FILE_VERSION		2

/* A table whose target WAL limits the possible secondary-index changes. */
typedef struct RewindScanHint
{
	Oid			datoid;
	Oid			reloid;
	Oid			relnode;
	Oid			spcoid;
	uint32		table_version;
	uint64		changed_leaf_attrs;
} RewindScanHint;

/* An item of a list that ends with REWIND_LIST_END follows */
#define REWIND_LIST_ITEM		'\1'
#define REWIND_LIST_END			'\0'

#endif							/* __PG_REWIND_FORMAT_H__ */
