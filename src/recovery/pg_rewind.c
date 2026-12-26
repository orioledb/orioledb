/*-------------------------------------------------------------------------
 *
 * pg_rewind.c
 *		Routines for pg_rewind support.
 *
 * Copyright (c) 2026, Oriole DB Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/recovery/pg_rewind.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include <sys/stat.h>
#include <unistd.h>

#include "orioledb.h"

#include "btree/find.h"
#include "btree/io.h"
#include "btree/iterator.h"
#include "btree/page_chunks.h"
#include "btree/page_state.h"
#include "catalog/o_indices.h"
#include "catalog/o_sys_cache.h"
#include "catalog/o_tables.h"
#include "catalog/sys_trees.h"
#include "checkpoint/control.h"
#include "recovery/internal.h"
#include "recovery/pg_rewind_format.h"
#include "recovery/recovery.h"
#include "recovery/wal.h"
#include "tableam/descr.h"
#include "tableam/handler.h"
#include "tableam/toast.h"
#include "tuple/format.h"
#include "tuple/toast.h"

#include "access/timeline.h"
#include "access/xlog_internal.h"
#include "access/xloginsert.h"
#include "access/xlogrecovery.h"
#include "access/xlogutils.h"
#include "catalog/pg_type_d.h"
#include "commands/tablespace.h"
#include "fmgr.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "nodes/bitmapset.h"
#include "optimizer/optimizer.h"
#include "pgstat.h"
#include "port/pg_bswap.h"
#include "port/pg_crc32c.h"
#include "storage/fd.h"
#include "storage/proc.h"
#include "utils/array.h"
#include "utils/memutils.h"
#include "utils/page_pool.h"
#include "utils/pg_lsn.h"
#include "utils/stopevent.h"
#include "utils/tuplestore.h"

#define O_REWIND_FOUND '\1'
#define O_REWIND_NOT_FOUND '\0'

PG_FUNCTION_INFO_V1(orioledb_pg_rewind_add_keys);
PG_FUNCTION_INFO_V1(orioledb_pg_rewind_new_row_versions);
PG_FUNCTION_INFO_V1(orioledb_pg_rewind_leaf_attlens);

typedef struct KeyArrayElement
{
	/* A single insert/delete's position in the upload, or 0 if unproven. */
	uint64		insert_position;
	uint64		delete_position;
	uint8		flags;			/* REWIND_KEY_KEPT_FLAGS only, once made a key */
	uint8		tupleFormatFlags;
	uint32		dataLength;
	char		data[FLEXIBLE_ARRAY_MEMBER];
} KeyArrayElement;

/*
 * The target's keys are turned into keys of the source's tree as their rows
 * are read, and the duplicates are removed every time the array doubles:
 * the keys of a tree take the memory of its distinct keys, not of every
 * change the target made.
 */
#define REWIND_KEYS_COMPACT_MIN 1024

/* A tree of the target's keys */
typedef struct TreeKeys
{
	ORelOids	oids;
	OIndexType	ix_type;
	KeyArrayElement **keys;
	uint32		nkeys;
	uint32		allocated;
	uint32		nmade;			/* keys made by make_tree_keys() */
	uint32		compact_at;
	uint64		nreceived;
	bool		started;
	/* Set by start_tree(); 'td' is NULL if the source has no such tree */
	BTreeDescr *td;
	OTableDescr *descr;
	OIndexDescr *indexDescr;
	int			sys_tree_num;
} TreeKeys;

typedef struct KeyIterator
{
	OTuple		new_tup;
	OTuple		first_key_tup;
	OTuple		last_key_tup;
	uint8		last_deleted;
	BTreeDescr *td;
	OSnapshot	snapshot;
	BTreeIterator *iter;
} KeyIterator;

/*
 * The rows to step over on the way to the next key before a new descent of
 * the tree gets there sooner.
 */
#define REWIND_KEY_SEEK_AFTER	32

/* Indexes the source sends whole trees of, see process_key() */
typedef struct RevivedIndices
{
	OIndexChunkKey *keys;
	uint32		nkeys;
	uint32		allocated;
} RevivedIndices;

/*
 * The answer of orioledb_pg_rewind_new_row_versions() goes out as rows of
 * about REWIND_OUTPUT_CHUNK bytes: a single bytea could not hold it.  The
 * pieces make one stream.
 */
typedef struct RewindOutput
{
	StringInfoData buf;
	ReturnSetInfo *rsinfo;
} RewindOutput;

static BTreeDescr *cmp_tree_desc;

static void
appendHton16StringInfo(StringInfo str, uint16 data)
{
	uint16		u16data = pg_hton16(data);

	appendBinaryStringInfoNT(str, (const char *) &u16data, sizeof(u16data));
}

static void
appendHton32StringInfo(StringInfo str, uint32 data)
{
	uint32		u32data = pg_hton32(data);

	appendBinaryStringInfoNT(str, (const char *) &u32data, sizeof(u32data));
}

static void
appendHton64StringInfo(StringInfo str, uint64 data)
{
	uint64		u64data = pg_hton64(data);

	appendBinaryStringInfoNT(str, (const char *) &u64data, sizeof(u64data));
}

static void
rewind_output_flush(RewindOutput *out, bool force)
{
	bytea	   *piece;
	Datum		value;
	bool		isnull = false;

	if (out->buf.len == 0 || (!force && out->buf.len < REWIND_OUTPUT_CHUNK))
		return;

	piece = (bytea *) palloc(VARHDRSZ + out->buf.len);
	SET_VARSIZE(piece, VARHDRSZ + out->buf.len);
	memcpy(VARDATA(piece), out->buf.data, out->buf.len);
	value = PointerGetDatum(piece);
	tuplestore_putvalues(out->rsinfo->setResult, out->rsinfo->setDesc,
						 &value, &isnull);
	pfree(piece);
	resetStringInfo(&out->buf);
}

static void
append_tuple(StringInfo str, uint8 formatFlags, Pointer data,
			 uint32 tup_len, uint8 *deleted)
{
	if (deleted)
		appendStringInfoChar(str, *deleted);
	appendStringInfoChar(str, formatFlags);
	appendHton32StringInfo(str, tup_len);
	appendBinaryStringInfoNT(str, data, tup_len);
}

static int
key_array_cmp(const void *p1, const void *p2)
{
	KeyArrayElement *key1 = *(KeyArrayElement **) p1;
	KeyArrayElement *key2 = *(KeyArrayElement **) p2;
	OTuple		key_tup1 = {.formatFlags = key1->tupleFormatFlags,
	.data = key1->data};
	OTuple		key_tup2 = {.formatFlags = key2->tupleFormatFlags,
	.data = key2->data};

	return o_btree_cmp(cmp_tree_desc,
					   (void *) &key_tup1, BTreeKeyNonLeafKey,
					   (void *) &key_tup2, BTreeKeyNonLeafKey);
}

static KeyArrayElement *
make_key_element(uint8 flags, uint8 formatFlags, Pointer data, uint32 len)
{
	KeyArrayElement *key = palloc(offsetof(KeyArrayElement, data) + len);

	key->insert_position = 0;
	key->delete_position = 0;
	key->flags = flags;
	key->tupleFormatFlags = formatFlags;
	key->dataLength = len;
	memcpy(key->data, data, len);
	return key;
}

/*
 * A row of the target's keys: the keys of a tree, or a part of them.  The
 * plugin sends the rows with orioledb_pg_rewind_add_keys(), and they wait
 * for orioledb_pg_rewind_new_row_versions() in a temporary file of the
 * session, each as this header and 'len' bytes of keys.  Not in a temporary
 * table: a standby, which the source may be, cannot have one.
 */
typedef struct RewindKeysRow
{
	int32		ix_type;
	ORelOids	oids;
	int32		nkeys;
	uint32		len;
} RewindKeysRow;

static File rewind_target_keys = -1;
static off_t rewind_target_keys_size = 0;

static void
close_target_keys(void)
{
	if (rewind_target_keys >= 0)
		FileClose(rewind_target_keys);
	rewind_target_keys = -1;
	rewind_target_keys_size = 0;
}

static void
write_target_keys(Pointer data, uint32 len)
{
	if (OFileWrite(rewind_target_keys, data, len, rewind_target_keys_size,
				   WAIT_EVENT_BUFFILE_WRITE) != len)
		ereport(ERROR, (errcode_for_file_access(),
						errmsg("could not write the target's keys to a temporary file: %m")));
	rewind_target_keys_size += len;
}

/*
 * Reads the next row of the target's keys at *offset; the keys are palloc'd.
 * Returns false at the end.
 */
static bool
read_target_keys_row(off_t *offset, RewindKeysRow *row, Pointer *keys)
{
	if (*offset >= rewind_target_keys_size)
		return false;

	if (OFileRead(rewind_target_keys, (Pointer) row, sizeof(*row), *offset,
				  WAIT_EVENT_BUFFILE_READ) != sizeof(*row))
		ereport(ERROR, (errcode_for_file_access(),
						errmsg("could not read the target's keys from a temporary file: %m")));
	*offset += sizeof(*row);
	*keys = palloc_extended(row->len, MCXT_ALLOC_HUGE);
	if (OFileRead(rewind_target_keys, *keys, row->len, *offset,
				  WAIT_EVENT_BUFFILE_READ) != row->len)
		ereport(ERROR, (errcode_for_file_access(),
						errmsg("could not read the target's keys from a temporary file: %m")));
	*offset += row->len;
	return true;
}
