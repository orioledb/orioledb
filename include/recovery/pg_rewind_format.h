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
 * REWIND_KEY_DELETED, REWIND_KEY_INSERTED: the target's WAL deletes or inserts
 * the row.  The plugin cannot tell that a deleted key and an inserted tuple
 * are the same row; the source can, and returns the flags of the row, see
 * REWIND_ROW_TARGET_DELETED.
 * REWIND_KEY_SINGLE_CHANGE: the plugin saw this exact insert or delete just
 * once.  The source uses its position in the upload (target WAL order) to
 * distinguish an insert followed by a delete from a replacement.
 */
#define REWIND_KEY_TUPLE		(1 << 0)
#define REWIND_KEY_BRIDGE_IPTR	(1 << 1)
#define REWIND_KEY_INDEX_GONE	(1 << 2)
#define REWIND_KEY_DELETED		(1 << 3)
#define REWIND_KEY_INSERTED		(1 << 4)
#define REWIND_KEY_SINGLE_CHANGE	(1 << 5)
#define REWIND_KEY_FLAGS_MASK	(REWIND_KEY_TUPLE | REWIND_KEY_BRIDGE_IPTR | \
								 REWIND_KEY_INDEX_GONE | REWIND_KEY_DELETED | \
								 REWIND_KEY_INSERTED | REWIND_KEY_SINGLE_CHANGE)
/* The flags a key keeps once the source has made it of what it got */
#define REWIND_KEY_KEPT_FLAGS	(REWIND_KEY_INDEX_GONE | REWIND_KEY_DELETED | \
								 REWIND_KEY_INSERTED)

/*
 * The first byte of a row of the source's answer.
 *
 * REWIND_ROW_FOUND: the source's row follows, otherwise the target's key.
 * REWIND_ROW_TARGET_DELETED, REWIND_ROW_TARGET_INSERTED: what the target's WAL
 * did to the row, see rewind_freeze_secondary().
 * REWIND_ROW_TARGET_INSERT_THEN_DELETE: exactly one insert preceded exactly
 * one delete of this key in the scanned target WAL.
 */
#define REWIND_ROW_FOUND			(1 << 0)
#define REWIND_ROW_TARGET_DELETED	(1 << 1)
#define REWIND_ROW_TARGET_INSERTED	(1 << 2)
#define REWIND_ROW_TARGET_INSERT_THEN_DELETE (1 << 3)

/* Control rows before the tree rows carry OXids that must be resolved. */
#define REWIND_CHECK_OXIDS_TYPE  (-1)

/*
 * Control rows before the tree rows that list the trees the target has files
 * of: each starts with the redo pointer of the last common checkpoint
 * (uint64), then (datoid, relnode) pairs.  The source sends the whole of each
 * of its trees the target does not have, and its system cache entries added
 * since that redo pointer.
 */
#define REWIND_TARGET_TREES_TYPE (-2)

/*
 * The promotion key action byte. Previously 0 meant any action other than
 * delete. Only a user table's primary insert can establish insert-only undo.
 */
#define REWIND_PROMOTION_KEY_DELETED		1
#define REWIND_PROMOTION_KEY_INSERTED	2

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
 *				the wiped tree count and OIDs, then the scan hint count
 *				each hint has its fixed part, a uint8 that says whether the
 *				old rows cover every delete, the byte length (uint64) of old
 *				rows, then those rows (uint32 length, uint8 format flags, data)
 *		the answer of the source, see orioledb_pg_rewind_new_row_versions()
 *		CRC-32C of all the above
 *
 * The header and the CRC are in host byte order: the file stays on the host
 * that wrote it.  The answer of the source is in network byte order.
 */
#define REWIND_FILE_MAGIC		0x4F52574E	/* "ORWN" */
#define REWIND_FILE_LEGACY_VERSION	3
#define REWIND_FILE_VERSION		4
#define REWIND_OLD_ROW_MAX_SIZE	BLCKSZ

/*
 * A table whose target WAL limits the possible secondary-index changes: it
 * inserts and deletes rows and updates the columns of changed_leaf_attrs,
 * which are those of table_version.  No update leaves both unset.
 */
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
