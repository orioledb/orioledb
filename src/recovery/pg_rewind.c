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

/*
 * The target's promotion rolled these transactions back. A committed
 * snapshot cannot supply their changes if they are still open on the
 * source, and some of their WAL can precede the common redo point.
 * Check them before taking any of the snapshots used to export trees.
 */
static void
check_rewind_source_oxids(int32 count, const char *data, uint32 len)
{
	int32		i;

	if (count <= 0 || (uint64) count * sizeof(uint64) != len)
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("invalid OrioleDB rewind transaction list")));
	for (i = 0; i < count; i++)
	{
		OXid		oxid;

		CHECK_FOR_INTERRUPTS();
		memcpy(&oxid, data + (size_t) i * sizeof(oxid), sizeof(oxid));
		oxid = pg_ntoh64(oxid);
		if (oxid < FirstNormalTransactionId || !OXidIsValid(oxid))
			ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							errmsg("invalid OrioleDB rewind transaction ID")));
		if (oxid >= pg_atomic_read_u64(&xid_meta->nextXid) ||
			COMMITSEQNO_IS_INPROGRESS(oxid_get_csn(oxid, false)))
			ereport(ERROR,
					(errcode(ERRCODE_OBJECT_IN_USE),
					 errmsg("OrioleDB rewind source transaction " UINT64_FORMAT " is still in progress", oxid),
					 errhint("Finish the transaction on the source, then retry pg_rewind.")));
	}
}

/*
 * The trees the target has files of, see REWIND_TARGET_TREES_TYPE.  NULL if
 * the plugin sent none.  Kept until orioledb_pg_rewind_new_row_versions().
 */
typedef struct RewindTreeId
{
	Oid			datoid;
	Oid			relnode;
} RewindTreeId;

static HTAB *rewind_target_trees = NULL;

/* The redo pointer of the last common checkpoint, sent with the tree list */
static XLogRecPtr rewind_since_lsn = InvalidXLogRecPtr;

static void
add_rewind_target_trees(int32 count, const char *data, uint32 len)
{
	int32		i;
	uint64		since;

	if (count < 0 ||
		(uint64) count * 2 * sizeof(uint32) + sizeof(since) != len)
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("invalid OrioleDB rewind target tree list")));
	memcpy(&since, data, sizeof(since));
	rewind_since_lsn = pg_ntoh64(since);
	data += sizeof(since);
	if (rewind_target_trees == NULL)
	{
		HASHCTL		ctl = {0};

		ctl.keysize = sizeof(RewindTreeId);
		ctl.entrysize = sizeof(RewindTreeId);
		ctl.hcxt = TopMemoryContext;
		rewind_target_trees = hash_create("orioledb rewind target trees",
										  Max(count, 64), &ctl,
										  HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	}
	for (i = 0; i < count; i++)
	{
		uint32		values[2];
		RewindTreeId id;

		memcpy(values, data + (size_t) i * sizeof(values), sizeof(values));
		id.datoid = pg_ntoh32(values[0]);
		id.relnode = pg_ntoh32(values[1]);
		(void) hash_search(rewind_target_trees, &id, HASH_ENTER, NULL);
	}
}

/* Whether the target lacks the tree; false if it sent no list */
static bool
rewind_target_lacks_tree(ORelOids oids)
{
	RewindTreeId id = {oids.datoid, oids.relnode};

	if (rewind_target_trees == NULL || !ORelOidsIsValid(oids))
		return false;
	return hash_search(rewind_target_trees, &id, HASH_FIND, NULL) == NULL;
}

/*
 * The definitions the source adds to the answer.  The rows of a table are the
 * source's current ones, so the target needs the source's current definition
 * of the table and of each of its trees to apply them.  A tree the source has
 * and the target does not (made after the last common checkpoint: a new
 * index, a rewritten table) cannot be rebuilt by the target's replay, which
 * has no such tree to start from: the source sends it whole, see
 * append_revived_tree().
 */
typedef struct RewindDefinitions
{
	/* the tables whose current entry goes to SYS_TREES_O_TABLES */
	ORelOids   *tables;
	uint32		ntables;
	uint32		tables_allocated;
	/* the index entries to add to SYS_TREES_O_INDICES */
	OIndexChunkKey *indices;
	uint8	   *index_flags;
	uint32		nindices;
	uint32		indices_allocated;
	/* the system trees answered, see finish_definition_trees_before() */
	bool		done[SYS_TREES_NUM + 1];
	/* outlives the trees, whose keys are freed as each is done */
	MemoryContext cxt;
} RewindDefinitions;

static RewindDefinitions rewind_defs;

static void
rewind_defs_add_table(ORelOids oids)
{
	uint32		i;

	for (i = 0; i < rewind_defs.ntables; i++)
		if (ORelOidsIsEqual(rewind_defs.tables[i], oids))
			return;
	if (rewind_defs.ntables == rewind_defs.tables_allocated)
	{
		rewind_defs.tables_allocated = rewind_defs.tables_allocated ?
			rewind_defs.tables_allocated * 2 : 16;
		rewind_defs.tables = rewind_defs.tables ?
			repalloc(rewind_defs.tables,
					 sizeof(ORelOids) * rewind_defs.tables_allocated) :
			MemoryContextAlloc(rewind_defs.cxt,
							   sizeof(ORelOids) * rewind_defs.tables_allocated);
	}
	rewind_defs.tables[rewind_defs.ntables++] = oids;
}

static void
rewind_defs_add_index(OIndexType type, ORelOids oids, uint32 version)
{
	OIndexChunkKey key;

	if (!ORelOidsIsValid(oids))
		return;
	if (rewind_defs.nindices == rewind_defs.indices_allocated)
	{
		rewind_defs.indices_allocated = rewind_defs.indices_allocated ?
			rewind_defs.indices_allocated * 2 : 16;
		rewind_defs.indices = rewind_defs.indices ?
			repalloc(rewind_defs.indices,
					 sizeof(OIndexChunkKey) * rewind_defs.indices_allocated) :
			MemoryContextAlloc(rewind_defs.cxt, sizeof(OIndexChunkKey) *
							   rewind_defs.indices_allocated);
		rewind_defs.index_flags = rewind_defs.index_flags ?
			repalloc(rewind_defs.index_flags, rewind_defs.indices_allocated) :
			MemoryContextAlloc(rewind_defs.cxt, rewind_defs.indices_allocated);
	}
	memset(&key, 0, sizeof(key));
	key.type = type;
	key.oids = oids;
	key.chunknum = 0;
	key.version = version;
	rewind_defs.indices[rewind_defs.nindices] = key;
	rewind_defs.index_flags[rewind_defs.nindices] =
		rewind_target_lacks_tree(oids) ? REWIND_KEY_INDEX_GONE : 0;
	rewind_defs.nindices++;
}

static void
lacking_tree_callback(OIndexType type, ORelOids treeOids, ORelOids tableOids,
					  void *arg)
{
	if (rewind_target_lacks_tree(treeOids))
		rewind_defs_add_table(tableOids);
}

/* Finds the tables with a tree the target lacks */
static void
rewind_defs_start(MemoryContext cxt)
{
	memset(&rewind_defs, 0, sizeof(rewind_defs));
	rewind_defs.cxt = cxt;
	if (rewind_target_trees != NULL)
		o_indices_foreach_oids(lacking_tree_callback, NULL);
}

static void
tree_append_key(TreeKeys *tree, KeyArrayElement *key)
{
	if (tree->nkeys == tree->allocated)
	{
		tree->allocated = tree->allocated ? tree->allocated * 2 : 64;
		tree->keys = tree->keys ?
			repalloc_huge(tree->keys,
						  sizeof(KeyArrayElement *) * tree->allocated) :
			palloc_extended(sizeof(KeyArrayElement *) * tree->allocated,
							MCXT_ALLOC_HUGE);
	}
	tree->keys[tree->nkeys++] = key;
}

/*
 * Adds to the keys of SYS_TREES_O_TABLES the current entry of every table it
 * has keys of or that has a tree the target lacks, and remembers the entries
 * of their trees for SYS_TREES_O_INDICES.  Temporary and unlogged tables are
 * not rewound.
 */
static void
add_definition_table_keys(TreeKeys *tree)
{
	uint32		nkeys = tree->nkeys;
	uint32		i;

	for (i = 0; i < nkeys; i++)
		rewind_defs_add_table(((OTableChunkKey *) tree->keys[i]->data)->oids);

	for (i = 0; i < rewind_defs.ntables; i++)
	{
		OTable	   *table = o_tables_get(rewind_defs.tables[i]);
		OTableChunkKey key;
		int			ix;

		if (table == NULL)
			continue;
		if (table->persistence != RELPERSISTENCE_PERMANENT)
		{
			o_table_free(table);
			continue;
		}
		memset(&key, 0, sizeof(key));
		key.oids = table->oids;
		key.chunknum = 0;
		key.version = table->version;
		tree_append_key(tree, make_key_element(0, 0, (Pointer) &key,
											   sizeof(key)));

		if (!table->has_primary)
			rewind_defs_add_index(oIndexPrimary, table->oids,
								  table->primary_ixversion);
		for (ix = 0; ix < table->nindices; ix++)
			rewind_defs_add_index(table->indices[ix].type,
								  table->indices[ix].oids,
								  table->indices[ix].version);
		rewind_defs_add_index(oIndexToast, table->toast_oids,
							  table->toast_ixversion);
		rewind_defs_add_index(oIndexBridge, table->bridge_oids,
							  table->bridge_ixversion);
		o_table_free(table);
	}
	rewind_defs.done[SYS_TREES_O_TABLES] = true;
}

/* Adds the index entries add_definition_table_keys() remembered */
static void
add_definition_index_keys(TreeKeys *tree)
{
	uint32		i;

	for (i = 0; i < rewind_defs.nindices; i++)
		tree_append_key(tree, make_key_element(rewind_defs.index_flags[i], 0,
											   (Pointer) &rewind_defs.indices[i],
											   sizeof(OIndexChunkKey)));
	rewind_defs.done[SYS_TREES_O_INDICES] = true;
}

/*
 * The system caches, and whether their entries are split into TOAST chunks.
 * The source's definitions may name objects the source cached after the last
 * common checkpoint.
 */
static const struct
{
	int			num;
	bool		is_toast;
}			rewind_sys_caches[] =

{
	{SYS_TREES_OPCLASS_CACHE, false},
	{SYS_TREES_ENUM_CACHE, false},
	{SYS_TREES_ENUMOID_CACHE, false},
	{SYS_TREES_RANGE_CACHE, false},
	{SYS_TREES_CLASS_CACHE, true},
	{SYS_TREES_PROC_CACHE, true},
	{SYS_TREES_TYPE_CACHE, false},
	{SYS_TREES_AGG_CACHE, true},
	{SYS_TREES_OPER_CACHE, false},
	{SYS_TREES_AMOP_CACHE, false},
	{SYS_TREES_AMPROC_CACHE, false},
	{SYS_TREES_COLLATION_CACHE, true},
	{SYS_TREES_DATABASE_CACHE, true},
	{SYS_TREES_AMOP_STRAT_CACHE, false},
	{SYS_TREES_MULTIRANGE_CACHE, false},
};


static int
rewind_sys_cache_index(int sys_tree_num)
{
	int			i;

	for (i = 0; i < lengthof(rewind_sys_caches); i++)
		if (rewind_sys_caches[i].num == sys_tree_num)
			return i;
	return -1;
}

/*
 * Adds the keys of the entries of a system cache that the source added since
 * the last common checkpoint.  Entries are never changed in place but added
 * with the lsn they are valid from, so these are all the target may lack.
 * The target's own ones are keyed by its WAL already.
 */
static void
add_sys_cache_keys(TreeKeys *tree, int cache)
{
	BTreeIterator *iter;
	OTuple		tup;

	rewind_defs.done[tree->sys_tree_num] = true;
	if (rewind_target_trees == NULL)
		return;

	iter = o_btree_iterator_create(tree->td, NULL, BTreeKeyNone,
								   &o_non_deleted_snapshot,
								   ForwardScanDirection);
	while (!O_TUPLE_IS_NULL(tup = o_btree_iterator_fetch(iter, NULL, NULL,
														 BTreeKeyNone, true,
														 NULL)))
	{
		OSysCacheKey *key = rewind_sys_caches[cache].is_toast ?
			&((OSysCacheToastChunkKey *) tup.data)->sys_cache_key :
			(OSysCacheKey *) tup.data;

		if (key->common.lsn >= rewind_since_lsn)
		{
			bool		allocated = false;
			OTuple		k = o_btree_tuple_make_key(tree->td, tup, NULL, true,
												   &allocated);

			tree_append_key(tree,
							make_key_element(0, k.formatFlags, k.data,
											 o_btree_len(tree->td, k,
														 OKeyLength)));
			if (allocated)
				pfree(k.data);
		}
		pfree(tup.data);
	}
	btree_iterator_free(iter);
}

/* Appends the nkeys keys of a row of the target's keys to tree.  */
static void
add_tree_keys(TreeKeys *tree, int32 nkeys, char *ptr, uint32 size)
{
	char	   *end = ptr + size;
	int32		i;

	for (i = 0; i < nkeys; i++)
	{
		uint8		flags;
		uint8		formatFlags;
		uint32		len;
		KeyArrayElement *key;

		if (end - ptr < (ptrdiff_t) REWIND_KEY_HEADER_SIZE)
			ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							errmsg("the target's keys are truncated")));
		flags = *(uint8 *) ptr++;
		formatFlags = *(uint8 *) ptr++;
		memcpy(&len, ptr, sizeof(len));
		len = pg_ntoh32(len);
		ptr += sizeof(len);

		/*
		 * A whole tuple from the WAL can be longer than any stored one: with
		 * REPLICA IDENTITY FULL its old tuple carries the TOASTed values
		 * inline.  Only its key is kept, see make_tree_keys().
		 */
		if ((flags & ~REWIND_KEY_FLAGS_MASK) != 0 || len == 0 ||
			len > ((flags & REWIND_KEY_TUPLE) ? MaxAllocSize :
				   O_BTREE_MAX_TUPLE_SIZE) ||
			end - ptr < (ptrdiff_t) len)
			ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							errmsg("invalid key in the target's keys: flags %u, length %u",
								   flags, len)));

		if (tree->nkeys == tree->allocated)
		{
			tree->allocated = tree->allocated ? tree->allocated * 2 : 64;
			tree->keys = tree->keys ?
				repalloc_huge(tree->keys,
							  sizeof(KeyArrayElement *) * tree->allocated) :
				palloc_extended(sizeof(KeyArrayElement *) * tree->allocated,
								MCXT_ALLOC_HUGE);
		}
		key = make_key_element(flags, formatFlags, ptr, len);
		if (flags & REWIND_KEY_SINGLE_CHANGE)
		{
			if (flags & REWIND_KEY_INSERTED)
				key->insert_position = tree->nreceived + i + 1;
			if (flags & REWIND_KEY_DELETED)
				key->delete_position = tree->nreceived + i + 1;
		}
		tree->keys[tree->nkeys++] = key;
		ptr += len;
	}
	if (ptr != end)
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("the target's keys have trailing bytes")));
}

static int
fill_descrs(ORelOids oids, OIndexType ix_type,
			OTableDescr **descr, OIndexDescr **indexDescr)
{
	int			sys_tree_num = -1;

	*descr = NULL;
	*indexDescr = NULL;
	if (IS_SYS_TREE_OIDS(oids))
		sys_tree_num = oids.relnode;

	if (sys_tree_num > 0)
	{
		Assert(sys_tree_get_storage_type(sys_tree_num) ==
			   BTreeStoragePersistence);
	}
	else if (ix_type == oIndexInvalid)
	{
		*descr = o_fetch_table_descr(oids);
		if (*descr)
			*indexDescr = GET_PRIMARY(*descr);
	}
	else
	{
		*indexDescr = o_fetch_index_descr(oids, ix_type,
										  false, NULL);
	}

	return sys_tree_num;
}

/*
 * Turns the keys of a tree into keys of the source's tree.  The target's WAL
 * holds whole tuples for inserts and updates, and only the item pointer for
 * bridge index erases: make their keys with the source's definition of the
 * tree.  A tree the target created after the divergence point may have the
 * same oids as a different tree of the source; the plugin does not send the
 * keys of such trees, see mark_target_created().  The lengths are checked so
 * that a key of another definition stops here rather than being compared.
 */
static void
make_tree_keys(TreeKeys *tree)
{
	BTreeDescr *td = tree->td;
	OIndexDescr *indexDescr = tree->indexDescr;
	uint32		i;

	for (i = tree->nmade; i < tree->nkeys; i++)
	{
		KeyArrayElement *elem = tree->keys[i];
		OTuple		tup = {.formatFlags = elem->tupleFormatFlags,
		.data = elem->data};
		OTuple		key;
		bool		allocated = false;

		if (elem->flags & REWIND_KEY_BRIDGE_IPTR)
		{
			Datum		value;
			bool		isnull = false;
			ItemPointerData iptr;

			if (indexDescr == NULL || td->type != oIndexBridge ||
				elem->dataLength != sizeof(ItemPointerData))
				ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
								errmsg("invalid bridge index key in the target's keys")));
			memcpy(&iptr, elem->data, sizeof(iptr));
			value = ItemPointerGetDatum(&iptr);
			key = o_form_tuple(indexDescr->nonLeafTupdesc,
							   &indexDescr->nonLeafSpec, 0, &value, &isnull,
							   NULL);
			allocated = true;
		}
		else
		{
			/*
			 * A delete carries a key, or the whole tuple if the tree logs
			 * deletes so (REPLICA IDENTITY FULL, deleteLogFullTuple of some
			 * system trees): the plugin cannot tell them apart.  A key is
			 * shorter than a tuple of the same row.
			 */
			bool		is_tuple = (elem->flags & REWIND_KEY_TUPLE) != 0;

			if (!is_tuple && o_btree_len(td, tup, OKeyLength) == elem->dataLength)
			{
				elem->flags &= REWIND_KEY_KEPT_FLAGS;
				continue;
			}
			if (o_btree_len(td, tup, OTupleLength) != elem->dataLength)
				ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
								errmsg("key of tree (%u, %u, %u) in the target's keys "
									   "does not match the source's definition",
									   td->oids.datoid, td->oids.reloid,
									   td->oids.relnode),
								errdetail("The key has %u bytes.",
										  elem->dataLength)));
			key = o_btree_tuple_make_key(td, tup, NULL, true, &allocated);
		}

		tree->keys[i] = make_key_element(elem->flags & REWIND_KEY_KEPT_FLAGS,
										 key.formatFlags, key.data,
										 o_btree_len(td, key, OKeyLength));
		tree->keys[i]->insert_position = elem->insert_position;
		tree->keys[i]->delete_position = elem->delete_position;
		if (allocated)
			pfree(key.data);
		pfree(elem);
	}
	tree->nmade = tree->nkeys;
}

static uint32
sort_key_array(KeyArrayElement **key_array, uint32 nkeys)
{
	uint32		i,
				dst;

	if (nkeys == 0)
		return 0;

	pg_qsort(key_array, nkeys, sizeof(KeyArrayElement *),
			 key_array_cmp);

	/* Remove duplicates */
	dst = 0;
	for (i = 1; i < nkeys; i++)
	{
		if (key_array_cmp(&key_array[dst], &key_array[i]) != 0)
		{
			dst++;
			key_array[dst] = key_array[i];
		}
		else
		{
			KeyArrayElement *key = key_array[dst];
			KeyArrayElement *other = key_array[i];

			/* Two records of the same kind make the sequence ambiguous. */
			if (other->flags & REWIND_KEY_INSERTED)
				key->insert_position = (key->flags & REWIND_KEY_INSERTED) ?
					0 : other->insert_position;
			if (other->flags & REWIND_KEY_DELETED)
				key->delete_position = (key->flags & REWIND_KEY_DELETED) ?
					0 : other->delete_position;
			key->flags |= other->flags;
			pfree(other);
		}
	}

	return dst + 1;
}

static TupleFetchCallbackResult
get_tup_oxid_callback(OTuple tuple, OXid tupOxid, OSnapshot *oSnapshot,
					  bool deleted, void *arg, bool oxidIsFinished)
{
	uint8	   *deleted_result = arg;

	*deleted_result = deleted;

	if (!(COMMITSEQNO_IS_INPROGRESS(oSnapshot->csn) &&
		  tupOxid == get_current_oxid_if_any()))
		return OTupleFetchNext;

	return OTupleFetchMatch;
}

/*
 * Keep the tree from being dropped or rewritten while it is read.  A source
 * transaction may hold a conflicting lock for as long as it likes, so do not
 * wait for it unless the session has lock_timeout to bound the wait.
 * Fetch the descriptor after taking the lock and accepting invalidations.
 */
static void
lock_rewind_source_tree_failed(ORelOids *oids)
{
	ereport(ERROR,
			(errcode(ERRCODE_LOCK_NOT_AVAILABLE),
			 errmsg("could not lock OrioleDB source tree (%u, %u, %u)",
					oids->datoid, oids->reloid, oids->relnode),
			 errhint("Finish transactions holding conflicting locks on the source, then retry pg_rewind.")));
}

static void
lock_rewind_source_tree(ORelOids *oids)
{
	if (LockTimeout > 0)
		o_tables_rel_lock(oids, AccessShareLock);
	else if (!o_tables_rel_try_lock(oids, AccessShareLock, NULL))
		lock_rewind_source_tree_failed(oids);
}

typedef struct
{
	ORelOids   *oids;
	int			n;
	int			allocated;
} RewindLockSet;

static bool
lock_set_has(RewindLockSet *set, ORelOids oids)
{
	int			i;

	for (i = 0; i < set->n; i++)
		if (ORelOidsIsEqual(set->oids[i], oids))
			return true;
	return false;
}

static void
lock_set_add(RewindLockSet *set, ORelOids oids)
{
	if (lock_set_has(set, oids))
		return;
	if (set->n == set->allocated)
	{
		set->allocated = set->allocated ? set->allocated * 2 : 64;
		set->oids = set->oids ?
			repalloc(set->oids, sizeof(ORelOids) * set->allocated) :
			palloc(sizeof(ORelOids) * set->allocated);
	}
	set->oids[set->n++] = oids;
}

static void
lacking_tree_lock_callback(OIndexType type, ORelOids treeOids,
						   ORelOids tableOids, void *arg)
{
	if (rewind_target_lacks_tree(treeOids))
		lock_set_add((RewindLockSet *) arg, treeOids);
}

/*
 * Locks the trees the target sent keys of and those it lacks before anything
 * is exported, so that a DDL holding a conflicting lock is over before the
 * definitions and the lacking trees are taken.  Wait for one lock at a time,
 * holding none: the DDL may want another of the trees, as REINDEX TABLE
 * does.  A DDL that committed meanwhile can leave the target lacking more
 * trees: lock those too.
 */
static void
lock_rewind_source_trees(void)
{
	MemoryContext cxt;
	MemoryContext oldcxt;
	RewindLockSet keyed = {0};
	RewindLockSet locked = {0};
	off_t		offset = 0;

	cxt = AllocSetContextCreate(CurrentMemoryContext,
								"orioledb rewind lock keys row",
								ALLOCSET_DEFAULT_SIZES);
	while (true)
	{
		RewindKeysRow row = {0};
		Pointer		keys;
		bool		has_row;

		CHECK_FOR_INTERRUPTS();
		MemoryContextReset(cxt);
		oldcxt = MemoryContextSwitchTo(cxt);
		has_row = read_target_keys_row(&offset, &row, &keys);
		MemoryContextSwitchTo(oldcxt);
		if (!has_row)
			break;
		if (!IS_SYS_TREE_OIDS(row.oids))
			lock_set_add(&keyed, row.oids);
	}
	MemoryContextDelete(cxt);

	while (true)
	{
		RewindLockSet wanted = {0};
		bool		waited = false;
		int			i;

		for (i = 0; i < keyed.n; i++)
			lock_set_add(&wanted, keyed.oids[i]);
		if (rewind_target_trees != NULL)
			o_indices_foreach_oids(lacking_tree_lock_callback, &wanted);

		for (i = 0; i < wanted.n && !waited; i++)
		{
			ORelOids	oids = wanted.oids[i];
			int			j;

			CHECK_FOR_INTERRUPTS();
			if (lock_set_has(&locked, oids))
				continue;
			if (o_tables_rel_try_lock(&oids, AccessShareLock, NULL))
			{
				lock_set_add(&locked, oids);
				continue;
			}
			if (LockTimeout <= 0)
			{
				/*
				 * A tree the target lacks may be the one an open CREATE INDEX
				 * or REINDEX builds: the target replays that build.  The
				 * export locks a tree it sends again.
				 */
				if (!lock_set_has(&keyed, oids))
					continue;
				lock_rewind_source_tree_failed(&oids);
			}

			for (j = 0; j < locked.n; j++)
				o_tables_rel_unlock(&locked.oids[j], AccessShareLock);
			locked.n = 0;
			o_tables_rel_lock(&oids, AccessShareLock);
			o_tables_rel_unlock(&oids, AccessShareLock);
			waited = true;
		}
		if (wanted.oids)
			pfree(wanted.oids);
		if (waited)
			continue;
		if (LockTimeout <= 0)
			break;

		/* Nothing was waited for, but a lock may have let a DDL commit */
		wanted.oids = NULL;
		wanted.n = wanted.allocated = 0;
		if (rewind_target_trees != NULL)
			o_indices_foreach_oids(lacking_tree_lock_callback, &wanted);
		for (i = 0; i < wanted.n; i++)
			if (!lock_set_has(&locked, wanted.oids[i]))
				break;
		if (wanted.oids)
			pfree(wanted.oids);
		if (i == wanted.n)
			break;
	}
	if (keyed.oids)
		pfree(keyed.oids);
	if (locked.oids)
		pfree(locked.oids);
}

/*
 * Appends the whole tree of an index the target may have dropped, if the
 * source has it.
 */
static void
append_revived_tree(RewindOutput *out, OIndexChunkKey *ix_key)
{
	OIndexDescr *ix_descr = NULL;
	BTreeIterator *iter;
	uint8		deleted = false;
	OTuple		tup;

	lock_rewind_source_tree(&ix_key->oids);
	ix_descr = o_fetch_index_descr(ix_key->oids, ix_key->type, false, NULL);
	if (ix_descr == NULL)
		return;

	appendStringInfoChar(&out->buf, REWIND_LIST_ITEM);
	appendHton32StringInfo(&out->buf, ix_key->type);
	appendHton32StringInfo(&out->buf, ix_key->oids.datoid);
	appendHton32StringInfo(&out->buf, ix_key->oids.reloid);
	appendHton32StringInfo(&out->buf, ix_key->oids.relnode);
	appendHton32StringInfo(&out->buf, ix_key->oids.spcoid);
	o_btree_load_shmem(&ix_descr->desc);

	iter = o_btree_iterator_create(&ix_descr->desc, NULL, BTreeKeyNone,
								   &o_non_deleted_snapshot,
								   ForwardScanDirection);

	o_btree_iterator_set_callback(iter, get_tup_oxid_callback, &deleted);
	tup = o_btree_iterator_fetch(iter, NULL, NULL, BTreeKeyNone, true, NULL);
	while (!O_TUPLE_IS_NULL(tup))
	{
		int			tup_len = o_btree_len(&ix_descr->desc, tup, OTupleLength);

		appendStringInfoChar(&out->buf, REWIND_LIST_ITEM);
		append_tuple(&out->buf, tup.formatFlags, tup.data, tup_len, &deleted);
		rewind_output_flush(out, false);
		deleted = false;
		pfree(tup.data);
		tup = o_btree_iterator_fetch(iter, NULL, NULL,
									 BTreeKeyNone, true, NULL);
	}
	appendStringInfoChar(&out->buf, REWIND_LIST_END);
	btree_iterator_free(iter);
}

static KeyIterator *
create_key_iterator(BTreeDescr *td,
					KeyArrayElement *first,
					KeyArrayElement *last)
{
	KeyIterator *result = palloc0(sizeof(KeyIterator));
	OSnapshot	committed_snapshot = {
		pg_atomic_read_u64(&TRANSAM_VARIABLES->nextCommitSeqNo),
		InvalidXLogRecPtr, 0, 0
	};

	result->last_deleted = false;
	O_TUPLE_SET_NULL(result->new_tup);
	result->first_key_tup.formatFlags = first->tupleFormatFlags;
	result->first_key_tup.data = first->data;
	result->last_key_tup.formatFlags = last->tupleFormatFlags;
	result->last_key_tup.data = last->data;
	result->td = td;
	result->snapshot = committed_snapshot;

	result->iter = o_btree_iterator_create(td, &result->first_key_tup,
										   BTreeKeyNonLeafKey,
										   &result->snapshot,
										   ForwardScanDirection);
	o_btree_iterator_set_callback(result->iter, get_tup_oxid_callback,
								  &result->last_deleted);
	return result;
}

static void
key_iterator_iterate(KeyIterator *it)
{
	it->last_deleted = false;
	if (!O_TUPLE_IS_NULL(it->new_tup))
		pfree(it->new_tup.data);
	O_TUPLE_SET_NULL(it->new_tup);
	it->new_tup = o_btree_iterator_fetch(it->iter, NULL, &it->last_key_tup,
										 BTreeKeyNonLeafKey, true, NULL);
}

/*
 * Moves to the first row not before the key with a new descent of the tree,
 * under the same snapshot.  The keys of a small divergence are far apart in
 * a big tree: stepping from one to the next would read all of it.
 */
static void
key_iterator_seek(KeyIterator *it, OTuple *key)
{
	btree_iterator_free(it->iter);
	/* the iterator keeps the pointer to its start key */
	it->first_key_tup = *key;
	it->iter = o_btree_iterator_create(it->td, &it->first_key_tup,
									   BTreeKeyNonLeafKey,
									   &it->snapshot, ForwardScanDirection);
	o_btree_iterator_set_callback(it->iter, get_tup_oxid_callback,
								  &it->last_deleted);
	key_iterator_iterate(it);
}

static void
free_key_iterator(KeyIterator *it)
{
	btree_iterator_free(it->iter);
	pfree(it);
}

static void
add_revived_index(RevivedIndices *revived, OIndexChunkKey *ix_key)
{
	uint32		i;

	/* An index has several entries if its definition has several chunks */
	for (i = 0; i < revived->nkeys; i++)
	{
		if (revived->keys[i].type == ix_key->type &&
			memcmp(&revived->keys[i].oids, &ix_key->oids,
				   sizeof(ORelOids)) == 0)
			return;
	}
	if (revived->nkeys == revived->allocated)
	{
		revived->allocated = revived->allocated ? revived->allocated * 2 : 4;
		revived->keys = revived->keys ?
			repalloc(revived->keys,
					 sizeof(OIndexChunkKey) * revived->allocated) :
			palloc(sizeof(OIndexChunkKey) * revived->allocated);
	}
	revived->keys[revived->nkeys++] = *ix_key;
}

/*
 * Appends all the TOAST chunks of a table row the source returns, right after
 * the row.  The target's WAL has the keys of the chunks the target changed
 * only, so the source's value of a row may have chunks the target lacks, or
 * the target may not have changed the value at all.  The target needs the
 * whole value: it computes the row's secondary index keys from it, see
 * replay_rewind().
 */
static void
append_row_toast(RewindOutput *out, BTreeDescr *primary, OIndexDescr *toast,
				 OTuple row)
{
	OSnapshot	committed_snapshot = {
		pg_atomic_read_u64(&TRANSAM_VARIABLES->nextCommitSeqNo),
		InvalidXLogRecPtr, 0, 0
	};
	OToastKey	start;
	OToastKey	end;
	BTreeIterator *iter;
	OTuple		key;
	OTuple		tup;
	bool		key_allocated;

	key = o_btree_tuple_make_key(primary, row, NULL, false, &key_allocated);
	start.pk_tuple = key;
	start.attnum = 0;
	start.chunknum = 0;
	end.pk_tuple = key;
	end.attnum = PG_INT16_MAX;
	end.chunknum = PG_INT32_MAX;

	o_btree_load_shmem(&toast->desc);
	iter = o_btree_iterator_create(&toast->desc, &start, BTreeKeyBound,
								   &committed_snapshot, ForwardScanDirection);
	while (true)
	{
		uint8		deleted = false;

		tup = o_btree_iterator_fetch(iter, NULL, &end, BTreeKeyBound, true,
									 NULL);
		if (O_TUPLE_IS_NULL(tup))
			break;
		appendStringInfoChar(&out->buf, REWIND_LIST_ITEM);
		append_tuple(&out->buf, tup.formatFlags, tup.data,
					 o_btree_len(&toast->desc, tup, OTupleLength), &deleted);
		rewind_output_flush(out, false);
		pfree(tup.data);
	}
	appendStringInfoChar(&out->buf, REWIND_LIST_END);
	btree_iterator_free(iter);
	if (key_allocated)
		pfree(key.data);
}

static void
process_key(RewindOutput *out, KeyArrayElement *old_key,
			KeyIterator *it, BTreeDescr *td, RevivedIndices *revived,
			bool is_table, OIndexDescr *toast)
{
	bool		found = false;
	OTuple		old_tup = {.data = old_key->data,
	.formatFlags = old_key->tupleFormatFlags};
	int			cmp = -1;
	int			steps = 0;
	StringInfo	str = &out->buf;
	uint8		row_flags = 0;

	if (old_key->flags & REWIND_KEY_DELETED)
		row_flags |= REWIND_ROW_TARGET_DELETED;
	if (old_key->flags & REWIND_KEY_INSERTED)
		row_flags |= REWIND_ROW_TARGET_INSERTED;
	if (old_key->insert_position > 0 &&
		old_key->insert_position < old_key->delete_position)
		row_flags |= REWIND_ROW_TARGET_INSERT_THEN_DELETE;

	if (O_TUPLE_IS_NULL(it->new_tup))
		key_iterator_iterate(it);

	if (!O_TUPLE_IS_NULL(it->new_tup))
		cmp = o_btree_cmp(td, (void *) &old_tup, BTreeKeyNonLeafKey,
						  (void *) &it->new_tup, BTreeKeyLeafTuple);

	while (!O_TUPLE_IS_NULL(it->new_tup) && (cmp > 0))
	{
		if (++steps > REWIND_KEY_SEEK_AFTER)
			key_iterator_seek(it, &old_tup);
		else
			key_iterator_iterate(it);
		if (!O_TUPLE_IS_NULL(it->new_tup))
			cmp = o_btree_cmp(td, (void *) &old_tup, BTreeKeyNonLeafKey,
							  (void *) &it->new_tup, BTreeKeyLeafTuple);
	}
	found = cmp == 0;

	if (found)
	{
		int			tup_len = o_btree_len(td, it->new_tup, OTupleLength);
		bool		deleted = it->last_deleted;

		appendStringInfoChar(str, row_flags | REWIND_ROW_FOUND);
		append_tuple(str, it->new_tup.formatFlags, it->new_tup.data, tup_len,
					 &it->last_deleted);
		if (is_table && !deleted)
		{
			if (toast)
				append_row_toast(out, td, toast, it->new_tup);
			else
				appendStringInfoChar(str, REWIND_LIST_END);
		}

		/* The source has the index, see append_revived_tree() */
		if (IS_SYS_TREE_OIDS(td->oids) &&
			td->oids.reloid == SYS_TREES_O_INDICES &&
			(old_key->flags & REWIND_KEY_INDEX_GONE) && !deleted)
			add_revived_index(revived, (OIndexChunkKey *) old_key->data);
		key_iterator_iterate(it);
	}
	else
	{
		uint8		deleted = true;

		appendStringInfoChar(str, row_flags);
		append_tuple(str, old_key->tupleFormatFlags,
					 old_key->data, old_key->dataLength, &deleted);
	}
	rewind_output_flush(out, false);
}

/*
 * Whether two chunk keys of SYS_TREES_O_TABLES or SYS_TREES_O_INDICES belong to
 * the same entry, i.e. differ at most in the chunk number.
 */
static bool
same_entry_chunk_key(BTreeDescr *td, int sys_tree_num, Pointer a, Pointer b)
{
	union
	{
		OTableChunkKey table;
		OIndexChunkKey index;
	}			ka,
				kb;
	OTuple		ta = {.data = (Pointer) &ka},
				tb = {.data = (Pointer) &kb};

	if (sys_tree_num == SYS_TREES_O_TABLES)
	{
		memcpy(&ka.table, a, sizeof(OTableChunkKey));
		memcpy(&kb.table, b, sizeof(OTableChunkKey));
		kb.table.chunknum = ka.table.chunknum;
	}
	else
	{
		memcpy(&ka.index, a, sizeof(OIndexChunkKey));
		memcpy(&kb.index, b, sizeof(OIndexChunkKey));
		kb.index.chunknum = ka.index.chunknum;
	}
	return o_btree_cmp(td, &ta, BTreeKeyNonLeafKey,
					   &tb, BTreeKeyNonLeafKey) == 0;
}

static uint32
entry_chunknum(int sys_tree_num, Pointer key)
{
	if (sys_tree_num == SYS_TREES_O_TABLES)
		return ((OTableChunkKey *) key)->chunknum;
	return ((OIndexChunkKey *) key)->chunknum;
}

/*
 * An entry of SYS_TREES_O_TABLES or SYS_TREES_O_INDICES is stored as chunks
 * that an update overwrites in place, so the target's keys cover only the
 * chunks its own WAL touched.  If the source's entry is longer, the rest of
 * it would be missing, and the target would read a truncated definition when
 * it starts, before replaying the source's WAL.  Add the keys of the source's
 * other chunks of every entry that has a key.
 *
 * The keys must be sorted: the chunks of an entry are adjacent.  The new keys
 * are added at the end, they need sorting again.
 */
static void
add_entry_chunks(TreeKeys *tree, BTreeDescr *td, int sys_tree_num)
{
	size_t		klen = sys_tree_num == SYS_TREES_O_TABLES ?
		sizeof(OTableChunkKey) : sizeof(OIndexChunkKey);
	uint32		nkeys = tree->nkeys;
	uint32		i = 0;

	while (i < nkeys)
	{
		uint32		end = i + 1;
		uint32		j;
		union
		{
			OTableChunkKey table;
			OIndexChunkKey index;
		}			bound;
		BTreeIterator *iter;
		OTuple		tup;

		while (end < nkeys &&
			   same_entry_chunk_key(td, sys_tree_num, tree->keys[i]->data,
									tree->keys[end]->data))
			end++;

		memcpy(&bound, tree->keys[i]->data, klen);
		if (sys_tree_num == SYS_TREES_O_TABLES)
			bound.table.chunknum = 0;
		else
			bound.index.chunknum = 0;

		iter = o_btree_iterator_create(td, &bound, BTreeKeyBound,
									   &o_non_deleted_snapshot,
									   ForwardScanDirection);
		while (true)
		{
			uint32		chunknum;
			bool		requested = false;

			tup = o_btree_iterator_fetch(iter, NULL, NULL, BTreeKeyNone,
										 true, NULL);
			if (O_TUPLE_IS_NULL(tup))
				break;
			if (!same_entry_chunk_key(td, sys_tree_num, tree->keys[i]->data,
									  tup.data))
			{
				pfree(tup.data);
				break;
			}

			chunknum = entry_chunknum(sys_tree_num, tup.data);
			for (j = i; j < end && !requested; j++)
				requested = entry_chunknum(sys_tree_num,
										   tree->keys[j]->data) == chunknum;
			if (!requested)
			{
				if (tree->nkeys == tree->allocated)
				{
					tree->allocated *= 2;
					tree->keys = repalloc_huge(tree->keys,
											   sizeof(KeyArrayElement *) *
											   tree->allocated);
				}
				/* The same flags as the keys of the entry, see process_key() */
				tree->keys[tree->nkeys++] =
					make_key_element(tree->keys[i]->flags, tup.formatFlags,
									 tup.data, klen);
			}
			pfree(tup.data);
		}
		btree_iterator_free(iter);
		i = end;
	}
}

/*
 * Starts the answer for a tree: writes its header, locks the tree and finds
 * the source's definition of it, see finish_tree() for the format.
 */
static void
start_tree(RewindOutput *out, TreeKeys *tree)
{
	StringInfo	str = &out->buf;

	appendHton32StringInfo(str, tree->ix_type);
	appendHton32StringInfo(str, tree->oids.datoid);
	appendHton32StringInfo(str, tree->oids.reloid);
	appendHton32StringInfo(str, tree->oids.relnode);
	appendHton32StringInfo(str, tree->oids.spcoid);

	if (!IS_SYS_TREE_OIDS(tree->oids))
		lock_rewind_source_tree(&tree->oids);

	tree->started = true;
	tree->compact_at = REWIND_KEYS_COMPACT_MIN;
	tree->sys_tree_num = fill_descrs(tree->oids, tree->ix_type, &tree->descr,
									 &tree->indexDescr);
	if (!tree->indexDescr && tree->sys_tree_num <= 0)
	{
		appendStringInfoChar(str, O_REWIND_NOT_FOUND);
		return;
	}

	tree->td = tree->sys_tree_num > 0 ? get_sys_tree(tree->sys_tree_num) :
		&tree->indexDescr->desc;
	o_btree_load_shmem(tree->td);
	cmp_tree_desc = tree->td;
}

/* Takes a row of the keys of a started tree */
static void
add_tree_row(TreeKeys *tree, int32 nkeys, char *ptr, uint32 size)
{
	/* The source has no such tree, its keys are of no use */
	if (tree->td == NULL)
		return;

	add_tree_keys(tree, nkeys, ptr, size);
	make_tree_keys(tree);
	tree->nreceived += nkeys;
	if (tree->nkeys >= tree->compact_at)
	{
		tree->nkeys = tree->nmade = sort_key_array(tree->keys, tree->nkeys);
		tree->compact_at = Max(REWIND_KEYS_COMPACT_MIN, tree->nkeys * 2);
	}
}

/*
 * Appends the source's version of the rows of a tree that has keys.
 *
 *		type and four oids of the tree, found (uint8)
 *		if found: the number of keys (uint32), then for each key
 *			REWIND_ROW_* flags (uint8), deleted (uint8), format flags (uint8), length
 *			(uint32), the source's row or the target's key if not found;
 *			a found row of a table tree is followed by the list of its TOAST
 *			chunks
 *		for SYS_TREES_O_INDICES: the list of the indexes revived whole, each
 *			the type and four oids followed by the list of all its rows
 *
 * A list is its items, each after REWIND_LIST_ITEM, then REWIND_LIST_END.
 */
static void
finish_tree(RewindOutput *out, TreeKeys *tree)
{
	uint32		i;
	KeyIterator *key_iter;
	BTreeDescr *td = tree->td;
	int			sys_tree_num = tree->sys_tree_num;
	RevivedIndices revived = {0};
	OIndexDescr *toast = NULL;
	bool		is_table;
	StringInfo	str = &out->buf;

	if (td == NULL)
		return;

	is_table = sys_tree_num < 0 && tree->ix_type == oIndexInvalid;
	if (is_table && tree->descr)
		toast = tree->descr->toast;

	/* process_key() walks the tree once, in its key order */
	tree->nkeys = sort_key_array(tree->keys, tree->nkeys);
	elog(DEBUG1, "orioledb rewind tree (%u, %u, %u): %u distinct keys of "
		 UINT64_FORMAT " received", tree->oids.datoid, tree->oids.reloid,
		 tree->oids.relnode, tree->nkeys, tree->nreceived);

	if (sys_tree_num == SYS_TREES_O_TABLES)
		add_definition_table_keys(tree);
	else if (sys_tree_num == SYS_TREES_O_INDICES)
		add_definition_index_keys(tree);
	else if (rewind_sys_cache_index(sys_tree_num) >= 0)
		add_sys_cache_keys(tree, rewind_sys_cache_index(sys_tree_num));
	tree->nkeys = sort_key_array(tree->keys, tree->nkeys);
	if (tree->nkeys == 0)
	{
		/* only a tree finish_definition_tree() made can be left with none */
		appendStringInfoChar(str, O_REWIND_NOT_FOUND);
		return;
	}

	if (sys_tree_num == SYS_TREES_O_TABLES ||
		sys_tree_num == SYS_TREES_O_INDICES)
	{
		add_entry_chunks(tree, td, sys_tree_num);
		tree->nkeys = sort_key_array(tree->keys, tree->nkeys);
	}

	appendStringInfoChar(str, O_REWIND_FOUND);
	appendHton32StringInfo(str, tree->nkeys);

	key_iter = create_key_iterator(td, tree->keys[0],
								   tree->keys[tree->nkeys - 1]);
	for (i = 0; i < tree->nkeys; i++)
		process_key(out, tree->keys[i], key_iter, td, &revived,
					is_table, toast);
	free_key_iterator(key_iter);

	/*
	 * The whole trees of the indexes the target may have dropped follow all
	 * the entries of SYS_TREES_O_INDICES.  The target reads an index entry to
	 * find its tree, which it can only do when all the chunks of the entry
	 * are applied.
	 */
	if (sys_tree_num == SYS_TREES_O_INDICES)
	{
		for (i = 0; i < revived.nkeys; i++)
			append_revived_tree(out, &revived.keys[i]);
		appendStringInfoChar(str, REWIND_LIST_END);
	}
	rewind_output_flush(out, false);
}

/*
 * Answers for a system tree the target sent no keys of: the source may have
 * entries to add to it, see RewindDefinitions and add_sys_cache_keys().
 */
static void
finish_definition_tree(RewindOutput *out, int sys_tree_num)
{
	TreeKeys	tree = {0};

	tree.oids.datoid = SYS_TREES_DATOID;
	tree.oids.reloid = sys_tree_num;
	tree.oids.relnode = sys_tree_num;
	tree.ix_type = oIndexPrimary;
	start_tree(out, &tree);
	finish_tree(out, &tree);
}

/*
 * The trees come in the plugin's order, the system trees first by number.
 * Before the tree of oids (NULL at the end), answer for the system trees the
 * target sent no keys of but the source may have entries to add to.
 */
static void
finish_definition_trees_before(RewindOutput *out, ORelOids *oids)
{
	int			num;

	for (num = 1; num <= SYS_TREES_NUM; num++)
	{
		if (rewind_defs.done[num] ||
			(num != SYS_TREES_O_TABLES && num != SYS_TREES_O_INDICES &&
			 rewind_sys_cache_index(num) < 0))
			continue;
		if (oids != NULL && IS_SYS_TREE_OIDS(*oids) && oids->relnode <= num)
			break;
		finish_definition_tree(out, num);
	}
}

/*
 * Tells the plugin the lengths of the primary index leaf fields of a table
 * version: it needs them to walk the fields of a WAL_REC_UPDATE_PARTIAL
 * payload, see src/recovery/wal_partial.c.  NULL if this server has no such
 * version of the table, or the table gets no such records.
 */
Datum
orioledb_pg_rewind_leaf_attlens(PG_FUNCTION_ARGS)
{
	ORelOids	oids;
	OTableFetchContext ctx = {.snapshot = &o_non_deleted_snapshot};
	OTable	   *table;
	Datum	   *lens;
	int			i;

	oids.datoid = PG_GETARG_OID(0);
	oids.reloid = PG_GETARG_OID(1);
	oids.relnode = PG_GETARG_OID(2);
	oids.spcoid = PG_GETARG_OID(3);
	ctx.version = (uint32) PG_GETARG_INT32(4);

	if (IS_SYS_TREE_OIDS(oids))
		PG_RETURN_NULL();
	table = o_tables_get_extended(oids, ctx);
	if (table == NULL)
		PG_RETURN_NULL();
	/* the leaf fields are the table's columns unless these add one */
	if (table->version != ctx.version || !table->has_primary ||
		table->index_bridging)
	{
		o_table_free(table);
		PG_RETURN_NULL();
	}

	lens = palloc(sizeof(Datum) * table->nfields);
	for (i = 0; i < table->nfields; i++)
		lens[i] = Int16GetDatum(table->fields[i].typlen);
	i = table->nfields;
	o_table_free(table);
	PG_RETURN_ARRAYTYPE_P(construct_array_builtin(lens, i, INT2OID));
}

/*
 * Takes a row of the target's keys: the keys of a tree, which may take
 * several consecutive rows.  Nothing the plugin sends is trusted.
 *
 * The rows of REWIND_CHECK_OXIDS_TYPE come first and are not kept: they name
 * the transactions that must have finished here, see
 * check_rewind_source_oxids().
 */
Datum
orioledb_pg_rewind_add_keys(PG_FUNCTION_ARGS)
{
	RewindKeysRow row = {0};
	bytea	   *keys = PG_GETARG_BYTEA_PP(6);

	row.ix_type = PG_GETARG_INT32(0);
	row.oids.datoid = PG_GETARG_OID(1);
	row.oids.reloid = PG_GETARG_OID(2);
	row.oids.relnode = PG_GETARG_OID(3);
	row.oids.spcoid = PG_GETARG_OID(4);
	row.nkeys = PG_GETARG_INT32(5);
	row.len = VARSIZE_ANY_EXHDR(keys);

	if (row.ix_type == REWIND_CHECK_OXIDS_TYPE)
	{
		if (rewind_target_keys_size > 0)
			ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							errmsg("OrioleDB rewind transaction list must precede tree keys")));
		check_rewind_source_oxids(row.nkeys, VARDATA_ANY(keys), row.len);
		PG_RETURN_VOID();
	}
	if (row.ix_type == REWIND_TARGET_TREES_TYPE)
	{
		if (rewind_target_keys_size > 0)
			ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
							errmsg("OrioleDB rewind target tree list must precede tree keys")));
		add_rewind_target_trees(row.nkeys, VARDATA_ANY(keys), row.len);
		PG_RETURN_VOID();
	}

	if (row.ix_type < oIndexInvalid || row.ix_type > oIndexExclusion)
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("invalid tree type %d in the target's keys",
							   row.ix_type)));
	if (IS_SYS_TREE_OIDS(row.oids) &&
		(row.oids.relnode < 1 || row.oids.relnode > SYS_TREES_NUM ||
		 sys_tree_get_storage_type(row.oids.relnode) != BTreeStoragePersistence))
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("invalid system tree %u in the target's keys",
							   row.oids.relnode)));
	if (row.nkeys <= 0)
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("invalid number of keys %d in the target's keys",
							   row.nkeys)));

	if (rewind_target_keys < 0)
	{
		PrepareTempTablespaces();
		rewind_target_keys = OpenTemporaryFile(true);
		rewind_target_keys_size = 0;
	}
	write_target_keys((Pointer) &row, sizeof(row));
	write_target_keys(VARDATA_ANY(keys), row.len);
	PG_RETURN_VOID();
}

/*
 * Returns the source's version of the rows the target's keys name, as pieces
 * of one stream, see finish_tree().  The keys are what the session sent with
 * orioledb_pg_rewind_add_keys(); they are gone once this returns.
 */
Datum
orioledb_pg_rewind_new_row_versions(PG_FUNCTION_ARGS)
{
	RewindOutput out;
	TreeKeys	tree = {0};
	MemoryContext tree_cxt;
	MemoryContext row_cxt;
	MemoryContext oldcxt;
	HASHCTL		ctl;
	HTAB	   *done;
	off_t		offset = 0;

	InitMaterializedSRF(fcinfo, MAT_SRF_USE_EXPECTED_DESC);
	out.rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	initStringInfo(&out.buf);

	/* The trees already processed: the rows of a tree must be consecutive */
	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = offsetof(TreeKeys, keys);
	ctl.entrysize = sizeof(TreeKeys);
	ctl.hcxt = CurrentMemoryContext;
	done = hash_create("orioledb rewind trees", 256, &ctl,
					   HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);

	tree_cxt = AllocSetContextCreate(CurrentMemoryContext,
									 "orioledb rewind tree keys",
									 ALLOCSET_DEFAULT_SIZES);
	/* The keys of a row are read before the tree before them is processed */
	row_cxt = AllocSetContextCreate(CurrentMemoryContext,
									"orioledb rewind keys row",
									ALLOCSET_DEFAULT_SIZES);
	oldcxt = MemoryContextSwitchTo(tree_cxt);

	PG_TRY();
	{
		lock_rewind_source_trees();
		rewind_defs_start(oldcxt);
		while (true)
		{
			RewindKeysRow row = {0};
			Pointer		keys = NULL;
			bool		has_row;

			CHECK_FOR_INTERRUPTS();
			MemoryContextReset(row_cxt);
			MemoryContextSwitchTo(row_cxt);
			has_row = read_target_keys_row(&offset, &row, &keys);
			MemoryContextSwitchTo(tree_cxt);

			if (tree.started &&
				(!has_row || row.ix_type != tree.ix_type ||
				 !ORelOidsIsEqual(row.oids, tree.oids)))
			{
				bool		found;

				(void) hash_search(done, &tree, HASH_ENTER, &found);
				finish_tree(&out, &tree);
				MemoryContextReset(tree_cxt);
				memset(&tree, 0, sizeof(tree));
			}
			if (!tree.started)
				finish_definition_trees_before(&out, has_row ? &row.oids : NULL);
			if (!has_row)
				break;

			if (!tree.started)
			{
				TreeKeys	probe = {0};

				probe.oids = row.oids;
				probe.ix_type = row.ix_type;
				if (hash_search(done, &probe, HASH_FIND, NULL) != NULL)
					ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
									errmsg("the keys of tree (%u, %u, %u) are not consecutive",
										   row.oids.datoid, row.oids.reloid,
										   row.oids.relnode)));
				tree.oids = row.oids;
				tree.ix_type = row.ix_type;
				start_tree(&out, &tree);
			}
			add_tree_row(&tree, row.nkeys, keys, row.len);
		}
	}
	PG_FINALLY();
	{
		close_target_keys();
		if (rewind_target_trees)
			hash_destroy(rewind_target_trees);
		rewind_target_trees = NULL;
	}
	PG_END_TRY();
	MemoryContextSwitchTo(oldcxt);
	MemoryContextDelete(tree_cxt);
	MemoryContextDelete(row_cxt);
	hash_destroy(done);

	rewind_output_flush(&out, true);
	pfree(out.buf.data);
	return (Datum) 0;
}

#define REWIND_OXID 0

/*
 * The rows are applied under REWIND_OXID, and the transaction is finished
 * every so many rows: finishing synchronizes with the recovery workers.  A
 * crash applies the whole file again, so nothing depends on the batches.
 */
#define REWIND_ROWS_PER_OXID 1024

bool		rewind_rows_applying = false;

/*
 * The recovery applied a rewind file and has not reached the consistency
 * point yet.  The trees the source built after the rows were taken are
 * missing until the replay builds them, see handle_o_tables_meta_unlock().
 * A restartpoint removes the rewind file, so the marker file keeps this for
 * the recovery after a crash.
 */
bool		rewind_applied = false;

#define REWIND_BUILDS_MARKER	ORIOLEDB_DATA_DIR "/rewind_builds"

static void
create_rewind_builds_marker(void)
{
	int			fd;

	fd = OpenTransientFile(REWIND_BUILDS_MARKER, O_CREAT | O_WRONLY | PG_BINARY);
	if (fd < 0 || pg_fsync(fd) != 0)
		ereport(FATAL, (errcode_for_file_access(),
						errmsg("could not create file \"%s\": %m",
							   REWIND_BUILDS_MARKER)));
	CloseTransientFile(fd);
	fsync_fname(ORIOLEDB_DATA_DIR, true);
}

/*
 * The recovery is consistent, or over: called by the startup process once it
 * is consistent and by the end-of-recovery checkpoint.
 */
void
rewind_builds_consistent(void)
{
	if (unlink(REWIND_BUILDS_MARKER) < 0 && errno != ENOENT)
		ereport(WARNING, (errcode_for_file_access(),
						  errmsg("could not remove file \"%s\": %m",
								 REWIND_BUILDS_MARKER)));
	rewind_applied = false;
}
static OXid rewind_xid_floor = InvalidOXid;
static int	rewind_rows_in_oxid = 0;

/*
 * The deleted row the last delete of a table row met in the primary index
 * while the first pass applied the rewind file, see rewind_take_deleted_row().
 */
static OTuple rewind_deleted_row = {0};

/* Set when a delete of a table row could not tell what the row was */
static bool rewind_old_row_unknown = false;

/* Indexes whose old keys the current rewind row cannot supply. */
static Bitmapset *rewind_old_indexes_unknown = NULL;

/*
 * Keeps the deleted row a delete met in a primary index during the first
 * pass, for rewind_take_deleted_row().  The caller holds the leaf page lock.
 */
void
rewind_keep_deleted_row(BTreeDescr *desc, OTuple tuple)
{
	Size		len;

	Assert(rewind_rows_applying);
	if (!OXidIsValid(rewind_xid_floor) || desc->type != oIndexPrimary)
		return;

	if (!O_TUPLE_IS_NULL(rewind_deleted_row))
		pfree(rewind_deleted_row.data);
	len = o_btree_len(desc, tuple, OTupleLength);
	rewind_deleted_row.data = MemoryContextAlloc(TopMemoryContext, len);
	rewind_deleted_row.formatFlags = tuple.formatFlags;
	memcpy(rewind_deleted_row.data, tuple.data, len);
}

/*
 * The target shut down cleanly, so its deletions are settled.  A repeated
 * delete would keep the target's oxid and undo chain.  Once replay reuses
 * that oxid it could mistake the deletion for its own and roll it back.
 * Keep the deletion status (including PK changes and partition moves).
 * The caller holds the leaf page lock.
 */
void
rewind_freeze_tombstone(BTreeDescr *desc, OInMemoryBlkno blkno,
						BTreeLeafTuphdr *hdr)
{
	OXid		oxid = XACT_INFO_GET_OXID(hdr->xactInfo);

	Assert(rewind_rows_applying);
	Assert(hdr->deleted != BTreeLeafTupleNonDeleted);
	if (!OXidIsValid(rewind_xid_floor) || oxid < rewind_xid_floor ||
		XACT_INFO_IS_LOCK_ONLY(hdr->xactInfo))
		return;

	START_CRIT_SECTION();
	page_block_reads(blkno);
	hdr->xactInfo = OXID_GET_XACT_INFO(REWIND_OXID, RowLockUpdate, false);
	hdr->undoLocation = InvalidUndoLocation;
	hdr->chainHasLocks = false;
	MARK_DIRTY(desc, blkno);
	END_CRIT_SECTION();
}

/*
 * A deleted row's TOAST chunks may be gone. Only the key and predicate
 * inputs are needed to find its deleted secondary entries. Match the
 * attribute numbering of pull_varattnos(), including its whole-row bit.
 */
static Bitmapset *
rewind_index_expression_attrs(OIndexDescr *index)
{
	Bitmapset  *refs = NULL;

	pull_varattnos((Node *) index->expressions, 1, &refs);
	pull_varattnos((Node *) index->predicate, 1, &refs);
	return refs;
}

static bool
rewind_old_index_needs_toast(OIndexDescr *index, const Bitmapset *toasted)
{
	Bitmapset  *refs;
	bool		needs_toast;
	int			i;

	for (i = 0; i < index->nonLeafTupdesc->natts; i++)
	{
		AttrNumber	attnum = index->tableAttnums[i];

		if (attnum > 0 && bms_is_member(attnum - FirstLowInvalidHeapAttributeNumber,
										toasted))
			return true;
	}

	refs = rewind_index_expression_attrs(index);
	needs_toast = bms_is_member(-FirstLowInvalidHeapAttributeNumber, refs) ||
		bms_overlap(refs, toasted);
	bms_free(refs);
	return needs_toast;
}

bool
rewind_deleted_row_index_needs_scan(int ix)
{
	return bms_is_member(ix, rewind_old_indexes_unknown);
}

static Bitmapset *
rewind_toasted_attrs(OIndexDescr *primary, OTuple row)
{
	OTupleReaderState reader;
	Bitmapset  *toasted = NULL;
	int			i;

	o_tuple_init_reader(&reader, row, primary->leafTupdesc,
						&primary->leafSpec);
	for (i = 0; i < primary->leafTupdesc->natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(primary->leafTupdesc, i);
		bool		isnull;
		Datum		value = o_tuple_read_next_field(&reader, &isnull);

		if (!isnull && !att->attbyval && att->attlen < 0 &&
			IS_TOAST_POINTER(DatumGetPointer(value)))
			toasted = bms_add_member(toasted, i + 1 - FirstLowInvalidHeapAttributeNumber);
	}

	return toasted;
}

/*
 * Gives the caller the deleted row its delete of a primary index tuple met,
 * and records the indexes whose keys or predicate results cannot be recovered.
 */
bool
rewind_take_deleted_row(OTableDescr *descr, OTuple *row)
{
	OIndexDescr *primary = GET_PRIMARY(descr);
	Bitmapset  *toasted;
	int			i;

	Assert(rewind_old_indexes_unknown == NULL);
	if (O_TUPLE_IS_NULL(rewind_deleted_row))
	{
		rewind_old_row_unknown = true;
		return false;
	}
	*row = rewind_deleted_row;
	O_TUPLE_SET_NULL(rewind_deleted_row);

	toasted = rewind_toasted_attrs(primary, *row);

	if (bms_is_empty(toasted))
		return true;
	if (primary->bridging || primary->primaryIsCtid ||
		primary->leafTupdesc->natts != descr->tupdesc->natts)
	{
		bms_free(toasted);
		pfree(row->data);
		O_TUPLE_SET_NULL(*row);
		rewind_old_row_unknown = true;
		return false;
	}

	for (i = PrimaryIndexNumber + 1; i < descr->nIndices; i++)
	{
		OIndexDescr *index = descr->indices[i];

		if (index->state == OINDEX_STATE_VALID && !rewind_tree_revived(index->oids) &&
			rewind_old_index_needs_toast(index, toasted))
			rewind_old_indexes_unknown = bms_add_member(rewind_old_indexes_unknown, i);
	}
	bms_free(toasted);
	return true;
}

typedef struct RewindScanHintEntry
{
	ORelOids	oids;
	uint32		table_version;
	uint64		changed_leaf_attrs;
	off_t		old_rows_start;
	off_t		old_rows_end;
	bool		all_deletes_covered;
} RewindScanHintEntry;

/*
 * Primary leaf fields are in table column order when neither bridging nor
 * the implicit CTID key adds a field. Index descriptors store all their leaf
 * fields, including INCLUDE columns and the primary-key suffix.
 */
static RewindScanHintEntry *
rewind_get_scan_hint(OTableDescr *table, HTAB *scan_hints)
{
	RewindScanHintEntry *hint;
	OIndexDescr *primary = table->indices[PrimaryIndexNumber];

	if (scan_hints == NULL || primary == NULL ||
		primary->bridging || primary->primaryIsCtid ||
		primary->leafTupdesc->natts != table->tupdesc->natts)
		return NULL;
	hint = hash_search(scan_hints, &table->oids, HASH_FIND, NULL);
	if (hint &&
		(hint->changed_leaf_attrs != 0 || hint->old_rows_start != hint->old_rows_end) &&
		hint->table_version != table->version)
		return NULL;
	return hint;
}

static bool
rewind_index_inputs_unchanged(OIndexDescr *index, uint64 changed)
{
	Bitmapset  *refs;
	int			i;
	bool		unchanged = true;

	if (changed == PG_UINT64_MAX)
		return false;
	/* No update changed a column: any index has the entries of its rows */
	if (changed == 0)
		return true;

	for (i = 0; i < index->leafTupdesc->natts; i++)
	{
		AttrNumber	attnum = index->tableAttnums[i];

		if (attnum == EXPR_ATTNUM && index->expressions != NIL)
			continue;
		if (attnum <= 0 || attnum > 64 ||
			(changed & (UINT64CONST(1) << (attnum - 1))) != 0)
			return false;
	}

	refs = rewind_index_expression_attrs(index);
	i = -1;
	while ((i = bms_next_member(refs, i)) >= 0)
	{
		AttrNumber	attnum = i + FirstLowInvalidHeapAttributeNumber;

		/* A whole-row or system-column reference is not in the mask. */
		if (attnum <= 0 || attnum > 64 ||
			(changed & (UINT64CONST(1) << (attnum - 1))) != 0)
		{
			unchanged = false;
			break;
		}
	}
	bms_free(refs);
	return unchanged;
}

/*
 * The table's rewind keys identify the primary tuples.  Deleting them also
 * reaches their current secondary keys, but older values of indexed columns
 * can have left tombstones anywhere in a secondary tree.  Walk its leaves
 * once, while the target's transaction horizons still apply.
 *
 * Only the tombstones of the transactions the source's WAL does not finish
 * the same way matter: the ones the target ran after the divergence point
 * and the ones in progress there.  The plugin's scan hints tell which
 * indexes they cannot have touched, see can_skip_secondary_scans there.
 *
 * The walk is not needed either when the tombstones can be found through the
 * rows.  An insert leaves none.  A delete leaves the ones of the row it
 * deleted: the first pass freezes them when it meets the deleted row in the
 * primary index, see apply_tbl_delete().  That fails when the row is gone
 * from the primary index or the WAL also inserts the row and cannot rule
 * out replacing it after a delete.  A single insert followed by a single
 * delete cannot overwrite the deleted row.  If the delete was rolled back,
 * its secondary entries were restored and the primary row can be read live.
 * A partial update leaves old index keys for the columns it changes, hence
 * the scan hints.
 */
static void
rewind_freeze_secondary(OIndexDescr *index)
{
	BTreeDescr *desc = &index->desc;
	OBTreeFindPageContext context;
	OFixedKey	hikey;
	bool		first = true;

	if (index->state != OINDEX_STATE_VALID || rewind_tree_revived(index->oids))
		return;

	o_btree_load_shmem_pinned(desc);
	init_page_find_context(&context, desc, COMMITSEQNO_INPROGRESS,
						   BTREE_PAGE_FIND_MODIFY);
	for (;;)
	{
		OInMemoryBlkno blkno;
		Page		page;
		BTreePageItemLocator loc;
		bool		rightmost;

		CHECK_FOR_INTERRUPTS();
		if (find_page(&context, first ? NULL : &hikey.tuple,
					  first ? BTreeKeyNone : BTreeKeyNonLeafKey, 0) != OFindPageResultSuccess)
			elog(ERROR, "could not find secondary index page during rewind");
		blkno = context.items[context.index].blkno;
		page = O_GET_IN_MEMORY_PAGE(blkno);
		rightmost = O_PAGE_IS(page, RIGHTMOST);
		if (!rightmost)
			copy_fixed_hikey(desc, &hikey, page);

		if (PAGE_GET_N_VACATED(page) > 0)
		{
			BTREE_PAGE_FOREACH_ITEMS(page, &loc)
			{
				BTreeLeafTuphdr *hdr = (BTreeLeafTuphdr *) BTREE_PAGE_LOCATOR_GET_ITEM(page, &loc);

				if (hdr->deleted != BTreeLeafTupleNonDeleted)
					rewind_freeze_tombstone(desc, blkno, hdr);
			}
		}
		unlock_page(blkno);
		if (rightmost)
			break;
		first = false;
	}
	btree_unpin_meta_page();
}

static void
start_rewind_oxid(void)
{
	advance_oxids(REWIND_OXID);
	recovery_switch_to_oxid(REWIND_OXID, -1);
}

static void
finish_rewind_oxid(void)
{
	bool		single = *recovery_single_process;
	bool		sync = false;
	XLogRecPtr	rec;

	rec = recovery_get_current_ptr();
	if (!single)
	{
		workers_send_oxid_finish(rec, false, true);
		sync = true;
		workers_synchronize(rec, false);
	}
	else
	{
		sync = true;
		pg_atomic_write_u64(recovery_ptr, rec);
	}

	recovery_finish_current_oxid(COMMITSEQNO_FROZEN, rec, -1, sync);
}

static void
apply_rewind_row(OTableDescr *descr, OIndexDescr *indexDescr,
				 int sys_tree_num,
				 OTuple rewind_row,
				 bool deleted)
{
	if (sys_tree_num < 0)
	{
		/*
		 * A row of an index tree goes to the tree without apply_tbl_insert(),
		 * which preloads the class cache entries its comparators may look up
		 * with a page locked.
		 */
		if (descr == NULL)
		{
			int			attnum;

			for (attnum = 0; attnum < indexDescr->nonLeafTupdesc->natts; attnum++)
				o_class_cache_preload_for_column(TupleDescAttr(indexDescr->nonLeafTupdesc,
															   attnum)->atttypid);
		}
		apply_modify_record(descr, indexDescr,
							deleted ? RecoveryMsgTypeDelete : RecoveryMsgTypeInsert,
							rewind_row);
	}
	else
	{
		Assert(sys_tree_supports_transactions(sys_tree_num));
		apply_sys_tree_modify_record(sys_tree_num,
									 deleted ? RecoveryMsgTypeDelete : RecoveryMsgTypeInsert,
									 rewind_row, REWIND_OXID,
									 COMMITSEQNO_INPROGRESS);
	}
}

/* Reads len bytes of the rewind file at *offset, or stops the server */
static void
rewind_file_read(File rewind_file, off_t *offset, void *buf, size_t len,
				 const char *what)
{
	int			nread = OFileRead(rewind_file, (Pointer) buf, len, *offset,
								  WAIT_EVENT_DATA_FILE_READ);

	if (nread != (int) len)
		ereport(FATAL, (errcode_for_file_access(),
						errmsg("could not read %s from rewind file %s at offset "
							   INT64_FORMAT ": read %d of %zu bytes",
							   what, FilePathName(rewind_file),
							   (int64) *offset, nread, len)));
	*offset += len;
}

static uint32
rewind_file_read_u32(File rewind_file, off_t *offset, const char *what)
{
	uint32		value;

	rewind_file_read(rewind_file, offset, &value, sizeof(value), what);
	return pg_ntoh32(value);
}

static uint8
rewind_file_read_u8(File rewind_file, off_t *offset, const char *what)
{
	uint8		value;

	rewind_file_read(rewind_file, offset, &value, sizeof(value), what);
	return value;
}

/* What replay_rewind_row() does with a row, see replay_rewind() */
typedef enum
{
	REWIND_ROW_REPLACE,			/* delete the target's row, insert the
								 * source's one */
	REWIND_ROW_DELETE,			/* only delete the target's row */
	REWIND_ROW_INSERT,			/* only insert the source's row */
} RewindRowMode;

/* Holds an item of the rewind file: a tuple or a key */
#define REWIND_READ_BUF_SIZE	O_BTREE_MAX_TUPLE_SIZE

static OTuple
replay_rewind_row(File rewind_file, char *read_buf, off_t *offset,
				  OTableDescr *descr, OIndexDescr *indexDescr,
				  int sys_tree_num, bool add_new, RewindRowMode mode)
{
	uint8		deleted;
	uint32		item_len;
	OTuple		rewind_row;

	deleted = rewind_file_read_u8(rewind_file, offset, "row header");
	rewind_row.formatFlags = rewind_file_read_u8(rewind_file, offset,
												 "row header");
	item_len = rewind_file_read_u32(rewind_file, offset, "row header");
	if (item_len == 0 || item_len > REWIND_READ_BUF_SIZE)
		ereport(FATAL, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("invalid row length %u in rewind file %s",
							   item_len, FilePathName(rewind_file))));
	rewind_file_read(rewind_file, offset, read_buf, item_len, "row");
	rewind_row.data = read_buf;

	if ((indexDescr || (sys_tree_num > 0)) &&
		(mode != REWIND_ROW_INSERT || add_new))
	{
		bool		old_toast_consistent = toast_consistent;
		bool		key_allocated = false;
		OTuple		delete_key = rewind_row;

		/*
		 * The table rows are applied with their secondary index entries.
		 * TOAST is consistent for that: the target was shut down cleanly, and
		 * the source's table rows are inserted only after the source's TOAST
		 * chunks are applied, see replay_rewind().
		 */
		toast_consistent = true;

		/*
		 * Delete the target's version of the row, which also removes its
		 * secondary index entries, and insert the source's one over it.
		 * Neither rolls anything back, see RECOVERY_WRITTEN_BY().
		 */
		if (rewind_rows_in_oxid == 0)
			start_rewind_oxid();
		/* Found rows and list items carry a leaf tuple, even if deleted. */
		if (add_new && sys_tree_num < 0 && indexDescr &&
			(mode != REWIND_ROW_INSERT || deleted))
			delete_key = o_btree_tuple_make_key(&indexDescr->desc, rewind_row,
												NULL, true, &key_allocated);
		if (mode != REWIND_ROW_INSERT)
			apply_rewind_row(descr, indexDescr, sys_tree_num,
							 delete_key,
							 true);
		if (add_new && mode != REWIND_ROW_DELETE)
			apply_rewind_row(descr, indexDescr, sys_tree_num,
							 deleted ? delete_key : rewind_row,
							 deleted);
		if (key_allocated)
			pfree(delete_key.data);
		if (++rewind_rows_in_oxid >= REWIND_ROWS_PER_OXID)
		{
			finish_rewind_oxid();
			rewind_rows_in_oxid = 0;
		}
		toast_consistent = old_toast_consistent;

#ifdef IS_DEV
		{
			static int	rows_applied = 0;

			if (unlikely(debug_rewind_crash_after_rows > 0) &&
				++rows_applied >= debug_rewind_crash_after_rows)
				elog(FATAL, "orioledb.debug_rewind_crash_after_rows reached "
					 "after %d rows", rows_applied);
		}
#endif
	}
	return rewind_row;
}

/* Applies a list of rows of a tree, see finish_tree(), or skips them */
static void
replay_rewind_list(File rewind_file, char *read_buf, off_t *offset,
				   OIndexDescr *indexDescr)
{
	while (rewind_file_read_u8(rewind_file, offset, "list item") ==
		   REWIND_LIST_ITEM)
		(void) replay_rewind_row(rewind_file, read_buf, offset,
								 NULL, indexDescr, -1, true,
								 REWIND_ROW_REPLACE);
}

/*
 * The trees replay_revived_indices() applied whole.  The later sections skip
 * them: they already hold the source's version of every row.
 */
static ORelOids *revived_trees = NULL;
static uint32 nrevived_trees = 0;
static uint32 revived_trees_allocated = 0;

bool
rewind_tree_revived(ORelOids oids)
{
	uint32		i;

	for (i = 0; i < nrevived_trees; i++)
	{
		if (ORelOidsIsEqual(revived_trees[i], oids))
			return true;
	}
	return false;
}

/*
 * Applies the whole trees of the indexes that follow the rows of
 * SYS_TREES_O_INDICES in the rewind file, see finish_tree().  All the
 * entries are applied by now, so an index entry is complete when it is read.
 */
static void
replay_revived_indices(File rewind_file, char *read_buf, off_t *offset,
					   bool apply)
{
	while (rewind_file_read_u8(rewind_file, offset, "revived index") ==
		   REWIND_LIST_ITEM)
	{
		OIndexType	type;
		ORelOids	oids;
		OIndexDescr *indexDescr = NULL;

		type = rewind_file_read_u32(rewind_file, offset, "revived index");
		oids.datoid = rewind_file_read_u32(rewind_file, offset, "revived index");
		oids.reloid = rewind_file_read_u32(rewind_file, offset, "revived index");
		oids.relnode = rewind_file_read_u32(rewind_file, offset, "revived index");
		oids.spcoid = rewind_file_read_u32(rewind_file, offset, "revived index");

		if (apply)
		{
			OIndexKey	key = {.oids = oids};

			/*
			 * The source's tree replaces the target's one, if any, together
			 * with the target's own rows in it: a delete or truncate the
			 * target rolled back leaves the tree in place, see
			 * mark_target_indices() of the plugin.  Doing it again after a
			 * crash is harmless.
			 */
			cleanup_btree(key, true, true);
			indexDescr = o_fetch_index_descr(oids, type, false, NULL);
			if (indexDescr == NULL)
				ereport(FATAL, (errcode(ERRCODE_DATA_CORRUPTED),
								errmsg("revived index (%u %u %u) of rewind file %s "
									   "has no entry",
									   oids.datoid, oids.reloid, oids.relnode,
									   FilePathName(rewind_file))));
			if (nrevived_trees == revived_trees_allocated)
			{
				revived_trees_allocated = revived_trees_allocated ?
					revived_trees_allocated * 2 : 8;
				revived_trees = revived_trees ?
					repalloc(revived_trees,
							 sizeof(ORelOids) * revived_trees_allocated) :
					palloc(sizeof(ORelOids) * revived_trees_allocated);
			}
			revived_trees[nrevived_trees++] = oids;
		}

		replay_rewind_list(rewind_file, read_buf, offset, indexDescr);
	}
}

/*
 * Keys of the rows the promotion rolled back.
 *
 * At promotion recovery_finish() rolls back the transactions still in
 * progress.  The old primary may have committed them after the divergence
 * point, so pg_rewind has to take this node's version of every row they
 * changed, including the rows changed before the last common checkpoint.
 *
 * The keys travel like this:
 *
 * 1. Every recovery process captures the keys it rolls back
 *    (rewind_keys_capture()) into a file of its own, through a small buffer
 *    (rewind_keys_finish_process()).  Nothing can be logged yet: WAL
 *    insertion is not allowed until the end of recovery.
 * 2. The startup process logs the files as ORIOLEDB_XLOG_REWIND_KEYS records
 *    shortly after the end of recovery (rewind_keys_save()), reading them a
 *    record at a time.  This is the first OrioleDB WAL of the new timeline,
 *    so the standbys get the keys too, and pg_rewind reads them from there.
 *
 * The keys are optional, the promotion is not: if anything fails on the way
 * (a write, a read), the promotion goes on without the complete set of keys,
 * and pg_rewind stops at it instead of rewinding without them.  So does a
 * crash between the end of recovery and the flush of the records: the next
 * start is crash recovery, which does not capture.
 *
 * pg_rewind reads the records of the promotion that forked at its divergence
 * point, see add_divergence_rewind_keys().
 */
bool		rewind_keys_capturing = false;
static StringInfo rewind_keys = NULL;
static int	rewind_keys_fd = -1;
static int	rewind_keys_worker_id = 0;
static bool rewind_keys_failed = false;
static bool rewind_keys_captured = false;
static XLogRecPtr rewind_keys_switchpoint = InvalidXLogRecPtr;
static OXid rewind_keys_xid_floor = InvalidOXid;

/*
 * A recovery process writes its keys to the ".tmp" file and renames it to
 * ".part" when it is complete, or leaves a ".failed" file if it could not.
 */
#define REWIND_KEYS_FILE_FORMAT		ORIOLEDB_DATA_DIR"/pg_rewind_keys.%d.%s"
/* Type, the four oids of the tree, deleted, format flags and key length */
#define REWIND_KEYS_WAL_CHUNK			(1024 * 1024)
#define REWIND_KEYS_BUFFER_SIZE			(1024 * 1024)

PG_FUNCTION_INFO_V1(orioledb_pg_rewind_divergence_keys);
PG_FUNCTION_INFO_V1(orioledb_pg_rewind_divergence_timeline);

static void
rewind_keys_path(char *path, int worker_id, const char *suffix)
{
	snprintf(path, MAXPGPATH, REWIND_KEYS_FILE_FORMAT, worker_id, suffix);
}

/* Gives up the keys of this process: they will not be logged */
static void
rewind_keys_fail(const char *what, const char *path)
{
	char		failed_path[MAXPGPATH];
	int			fd;

	ereport(WARNING,
			(errcode_for_file_access(),
			 errmsg("could not %s rewind keys file \"%s\": %m", what, path),
			 errdetail("pg_rewind will not be able to rewind the old primary "
					   "of this promotion.")));
	rewind_keys_failed = true;
	rewind_keys_capturing = false;
	if (rewind_keys_fd >= 0)
		(void) CloseTransientFile(rewind_keys_fd);
	rewind_keys_fd = -1;

	rewind_keys_path(failed_path, rewind_keys_worker_id, "failed");
	fd = OpenTransientFile(failed_path, O_WRONLY | O_CREAT | O_TRUNC | PG_BINARY);
	if (fd >= 0)
		(void) CloseTransientFile(fd);
}

/* Writes the buffered keys to the file of this process */
static void
rewind_keys_flush(void)
{
	char		path[MAXPGPATH];
	uint64		offset = 0;

	if (rewind_keys_failed || rewind_keys == NULL || rewind_keys->len == 0)
		return;

	rewind_keys_path(path, rewind_keys_worker_id, "tmp");
#ifdef IS_DEV
	if (unlikely(debug_rewind_keys_fail))
	{
		errno = ENOSPC;
		rewind_keys_fail("write", path);
		return;
	}
#endif
	if (rewind_keys_fd < 0)
	{
		rewind_keys_fd = OpenTransientFile(path,
										   O_WRONLY | O_CREAT | O_TRUNC | PG_BINARY);
		if (rewind_keys_fd < 0)
		{
			rewind_keys_fail("create", path);
			return;
		}
	}
	while (offset < rewind_keys->len)
	{
		ssize_t		written = write(rewind_keys_fd, rewind_keys->data + offset,
									rewind_keys->len - offset);

		if (written < 0 && errno == EINTR)
			continue;
		if (written <= 0)
		{
			if (written == 0)
				errno = ENOSPC;
			rewind_keys_fail("write", path);
			return;
		}
		offset += written;
	}
	resetStringInfo(rewind_keys);
}

/*
 * Called by each recovery process before it rolls back the transactions in
 * progress at the end of recovery.  Only a promotion captures the keys: its
 * switchpoint is set.
 */
void
rewind_keys_start(int worker_id)
{
	rewind_keys_capturing =
		XLogRecPtrIsValid(pg_atomic_read_u64(recovery_rewind_keys_switchpoint));
	rewind_keys_worker_id = worker_id;
	rewind_keys_failed = false;
}

void
rewind_keys_capture(BTreeDescr *desc, BTreeOperationType action, OTuple tuple,
					bool isKey, OXid oxid)
{
	OIndexType	type = desc->type;
	ORelOids	oids = desc->oids;
	OTuple		key = tuple;
	uint8		key_action = 0;
	bool		key_allocated = false;
	int			len;
	MemoryContext oldcxt;

	if (action == BTreeOperationLock)
		return;
	if (action != BTreeOperationInsert &&
		action != BTreeOperationUpdate &&
		action != BTreeOperationDelete)
		elog(ERROR, "unsupported undo action %d in rewind key capture", action);

	/* System trees are logged under their own oids.  */
	if (!IS_SYS_TREE_OIDS(oids))
	{
		/*
		 * Record only the rows of the trees whose changes go to WAL, and name
		 * their trees as WAL does, so pg_rewind takes these keys like the
		 * ones it finds in WAL.  The primary index is logged as table rows.
		 * TOAST and bridge index rows have records of their own, under their
		 * own oids, so the rewind needs their keys too.  Secondary index rows
		 * are not logged at all: apply_tbl_modify_record() updates them with
		 * the table row.
		 */
		if (type == oIndexPrimary)
		{
			oids = ((OIndexDescr *) desc->arg)->tableOids;
			type = oIndexInvalid;
		}
		else if (type != oIndexToast && type != oIndexBridge)
			return;
	}

	/*
	 * A full update undo record keeps the whole old tuple; the others,
	 * including an update difference record, keep the key.
	 */
	if (!isKey)
		key = o_btree_tuple_make_key(desc, tuple, NULL, true, &key_allocated);
	len = o_btree_len(desc, key, OKeyLength);

	oldcxt = MemoryContextSwitchTo(TopMemoryContext);
	if (rewind_keys == NULL)
		rewind_keys = makeStringInfo();
	appendHton64StringInfo(rewind_keys, oxid);
	appendHton32StringInfo(rewind_keys, (uint32) type);
	appendHton32StringInfo(rewind_keys, oids.datoid);
	appendHton32StringInfo(rewind_keys, oids.reloid);
	appendHton32StringInfo(rewind_keys, oids.relnode);
	appendHton32StringInfo(rewind_keys, oids.spcoid);
	if (action == BTreeOperationDelete)
		key_action = REWIND_PROMOTION_KEY_DELETED;
	else if (action == BTreeOperationInsert && type == oIndexInvalid &&
			 !IS_SYS_TREE_OIDS(oids))
		key_action = REWIND_PROMOTION_KEY_INSERTED;
	appendStringInfoChar(rewind_keys, key_action);
	appendStringInfoChar(rewind_keys, (char) key.formatFlags);
	appendHton32StringInfo(rewind_keys, (uint32) len);
	appendBinaryStringInfoNT(rewind_keys, key.data, len);
	MemoryContextSwitchTo(oldcxt);

	if (key_allocated)
		pfree(key.data);

	if (rewind_keys->len >= REWIND_KEYS_BUFFER_SIZE)
		rewind_keys_flush();
}

/* Removes the rewind keys files of the data dir.  */
void
rewind_keys_remove_parts(void)
{
	DIR		   *dir = AllocateDir(ORIOLEDB_DATA_DIR);
	struct dirent *de;

	while ((de = ReadDir(dir, ORIOLEDB_DATA_DIR)) != NULL)
	{
		char		path[MAXPGPATH];

		if (strncmp(de->d_name, "pg_rewind_keys.", 15) != 0)
			continue;
		snprintf(path, sizeof(path), ORIOLEDB_DATA_DIR "/%s", de->d_name);
		if (unlink(path) < 0 && errno != ENOENT)
			ereport(WARNING,
					(errcode_for_file_access(),
					 errmsg("could not remove rewind keys file \"%s\": %m", path)));
	}
	FreeDir(dir);
}

/*
 * Called by each recovery process at the end of its undo: completes its file
 * of keys.  It is read at the same start by the startup process: no need to
 * sync.
 */
void
rewind_keys_finish_process(int worker_id)
{
	char		tmp_path[MAXPGPATH];
	char		part_path[MAXPGPATH];

	if (!rewind_keys_capturing && !rewind_keys_failed)
		return;
	rewind_keys_capturing = false;
	Assert(worker_id == rewind_keys_worker_id);

	rewind_keys_flush();
	if (rewind_keys != NULL)
	{
		pfree(rewind_keys->data);
		pfree(rewind_keys);
		rewind_keys = NULL;
	}
	if (rewind_keys_failed || rewind_keys_fd < 0)
		return;

	rewind_keys_path(tmp_path, worker_id, "tmp");
	rewind_keys_path(part_path, worker_id, "part");
	if (CloseTransientFile(rewind_keys_fd) != 0)
	{
		rewind_keys_fd = -1;
		rewind_keys_fail("close", tmp_path);
		return;
	}
	rewind_keys_fd = -1;
	if (rename(tmp_path, part_path) != 0)
		rewind_keys_fail("rename", tmp_path);
}

/*
 * Called by the startup process after all the recovery processes finished.
 * Their keys stay in their files until rewind_keys_save() can log them.  The
 * switchpoint is the end of recovery.
 */
void
rewind_keys_captured_all(XLogRecPtr switchpoint, OXid xid_floor)
{
	rewind_keys_switchpoint = switchpoint;
	rewind_keys_xid_floor = xid_floor;
	rewind_keys_captured = true;

	STOPEVENT(STOPEVENT_PG_REWIND_KEYS_AFTER_CAPTURE, NULL);
}

static XLogRecPtr
log_rewind_keys_record(XLogRecPtr switchpoint, uint16 flags,
					   const char *data, uint32 len)
{
	XLogRecPtr	lsn;
	StringInfoData header;

	initStringInfo(&header);
	appendHton16StringInfo(&header, REWIND_KEYS_WAL_VERSION);
	appendHton16StringInfo(&header, flags);
	appendHton64StringInfo(&header, switchpoint);
	appendHton32StringInfo(&header, len);
	appendHton64StringInfo(&header, rewind_keys_xid_floor);
	Assert(header.len == REWIND_KEYS_WAL_HEADER_SIZE);

	XLogBeginInsert();
	XLogRegisterData(header.data, header.len);
	if (len > 0)
		XLogRegisterData((char *) data, len);
	lsn = XLogInsert(ORIOLEDB_RMGR_ID, ORIOLEDB_XLOG_REWIND_KEYS);
	pfree(header.data);
	return lsn;
}

/* Reads exactly len bytes, or warns and returns false */
static bool
rewind_keys_read(int fd, char *buf, size_t len, const char *path, bool *eof)
{
	size_t		offset = 0;

	*eof = false;
	while (offset < len)
	{
		ssize_t		done = read(fd, buf + offset, len - offset);

		if (done < 0 && errno == EINTR)
			continue;
		if (done == 0 && offset == 0)
		{
			*eof = true;
			return false;
		}
		if (done <= 0)
		{
			if (done == 0)
				ereport(WARNING,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("rewind keys file \"%s\" is truncated", path)));
			else
				ereport(WARNING,
						(errcode_for_file_access(),
						 errmsg("could not read rewind keys file \"%s\": %m", path)));
			return false;
		}
		offset += done;
	}
	return true;
}

/*
 * Logs the entries of the keys files as ORIOLEDB_XLOG_REWIND_KEYS records of
 * whole entries, and flushes them.  The first record has REWIND_KEYS_FIRST,
 * the last one REWIND_KEYS_LAST.  There is at least one record, even for no
 * keys, so pg_rewind can tell this promotion from the one without the keys.
 * Returns false if a file could not be read: the set has no last record.
 */
static bool
log_rewind_keys(XLogRecPtr switchpoint)
{
	DIR		   *dir;
	struct dirent *de;
	StringInfoData chunk;
	uint16		flags = REWIND_KEYS_FIRST;
	bool		ok = true;
	XLogRecPtr	lsn = InvalidXLogRecPtr;

	initStringInfo(&chunk);
	dir = AllocateDir(ORIOLEDB_DATA_DIR);
	while (ok && (de = ReadDir(dir, ORIOLEDB_DATA_DIR)) != NULL)
	{
		int			worker_id;
		char		stop;
		char		path[MAXPGPATH];
		int			fd;

		if (sscanf(de->d_name, "pg_rewind_keys.%d.part%c", &worker_id,
				   &stop) != 1)
			continue;
		snprintf(path, sizeof(path), ORIOLEDB_DATA_DIR "/%s", de->d_name);
		fd = OpenTransientFile(path, O_RDONLY | PG_BINARY);
		if (fd < 0)
		{
			ereport(WARNING,
					(errcode_for_file_access(),
					 errmsg("could not open rewind keys file \"%s\": %m", path)));
			ok = false;
			break;
		}
		while (true)
		{
			char		header[REWIND_KEY_ENTRY_HEADER_SIZE];
			uint32		key_len;
			bool		eof;

			if (!rewind_keys_read(fd, header, sizeof(header), path, &eof))
			{
				ok = eof;
				break;
			}
			memcpy(&key_len, header + sizeof(header) - sizeof(uint32),
				   sizeof(key_len));
			key_len = pg_ntoh32(key_len);
			if (key_len == 0 || key_len > O_BTREE_MAX_TUPLE_SIZE)
			{
				ereport(WARNING,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("invalid key length %u in rewind keys file \"%s\"",
								key_len, path)));
				ok = false;
				break;
			}

			/* Log the full chunk now that another entry follows it */
			if (chunk.len >= REWIND_KEYS_WAL_CHUNK)
			{
				lsn = log_rewind_keys_record(switchpoint, flags, chunk.data,
											 chunk.len);
				flags = 0;
				resetStringInfo(&chunk);
			}
			appendBinaryStringInfoNT(&chunk, header, sizeof(header));
			enlargeStringInfo(&chunk, key_len);
			if (!rewind_keys_read(fd, chunk.data + chunk.len, key_len, path,
								  &eof))
			{
				if (eof)
					ereport(WARNING,
							(errcode(ERRCODE_DATA_CORRUPTED),
							 errmsg("rewind keys file \"%s\" is truncated", path)));
				ok = false;
				break;
			}
			chunk.len += key_len;
		}
		(void) CloseTransientFile(fd);
	}
	FreeDir(dir);

	if (ok)
		lsn = log_rewind_keys_record(switchpoint, flags | REWIND_KEYS_LAST,
									 chunk.data, chunk.len);
	pfree(chunk.data);
	if (XLogRecPtrIsValid(lsn))
		XLogFlush(lsn);
	return ok;
}

/* Whether a recovery process left a ".failed" or an unfinished file */
static bool
rewind_keys_any_failed(void)
{
	DIR		   *dir = AllocateDir(ORIOLEDB_DATA_DIR);
	struct dirent *de;
	bool		failed = false;

	while (!failed && (de = ReadDir(dir, ORIOLEDB_DATA_DIR)) != NULL)
	{
		size_t		len = strlen(de->d_name);

		if (strncmp(de->d_name, "pg_rewind_keys.", 15) != 0)
			continue;
		failed = (len > 7 && strcmp(de->d_name + len - 7, ".failed") == 0) ||
			(len > 4 && strcmp(de->d_name + len - 4, ".tmp") == 0);
	}
	FreeDir(dir);
	return failed;
}

/*
 * Called by the startup process at the end of recovery, when WAL insertion
 * is allowed.  The end of archive recovery is a promotion, so log the keys
 * its recovery processes captured.
 */
void
rewind_keys_save(XLogRecPtr switchpoint)
{
	if (rewind_keys_captured || ArchiveRecoveryRequested)
	{
		if (rewind_keys_captured && rewind_keys_switchpoint != switchpoint)
			ereport(WARNING,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("rewind keys switchpoint %X/%X differs from the end of "
							"recovery %X/%X, the keys are not logged",
							LSN_FORMAT_ARGS(rewind_keys_switchpoint),
							LSN_FORMAT_ARGS(switchpoint))));
		else if (rewind_keys_any_failed())
			ereport(WARNING,
					(errmsg("rewind keys of the promotion at %X/%X are incomplete, "
							"they are not logged",
							LSN_FORMAT_ARGS(switchpoint)),
					 errdetail("pg_rewind will not be able to rewind the old primary "
							   "of this promotion.")));
		else
		{
			/*
			 * Recovery that replayed no records at all never ran
			 * rewind_keys_captured_all(), but it still forks a timeline: it
			 * has no keys, and no files.  Nor did it move the horizon the
			 * control file gave, which is the OXid floor then.
			 */
			if (!rewind_keys_captured)
				rewind_keys_xid_floor = pg_atomic_read_u64(&xid_meta->globalXmin);
			STOPEVENT(STOPEVENT_PG_REWIND_KEYS_BEFORE_WAL_FLUSH, NULL);
			if (log_rewind_keys(switchpoint))
				STOPEVENT(STOPEVENT_PG_REWIND_KEYS_AFTER_WAL_FLUSH, NULL);
		}
	}
	rewind_keys_captured = false;

	/* The logged files, or the ones a crashed start left */
	rewind_keys_remove_parts();
}

/*
 * Returns the timeline of this server that begins at switchpoint, or NULL if
 * none does.  pg_rewind reads the promotion's keys from that timeline's WAL
 * in the archive when this server has recycled it.
 */
Datum
orioledb_pg_rewind_divergence_timeline(PG_FUNCTION_ARGS)
{
	XLogRecPtr	switchpoint = PG_GETARG_LSN(0);
	TimeLineID	tli;
	List	   *history;
	ListCell   *lc;
	TimeLineID	result = 0;

	if (RecoveryInProgress())
		(void) GetXLogReplayRecPtr(&tli);
	else
		tli = GetWALInsertionTimeLine();
	history = readTimeLineHistory(tli);
	foreach(lc, history)
	{
		TimeLineHistoryEntry *entry = (TimeLineHistoryEntry *) lfirst(lc);

		if (entry->begin == switchpoint)
			result = entry->tli;
	}
	list_free_deep(history);
	if (result == 0)
		PG_RETURN_NULL();
	PG_RETURN_INT64((int64) result);
}

/*
 * Reads the keys the promotion that forked at switchpoint logged, for the
 * source of pg_rewind.  Returns no rows if this server is not on a timeline
 * forked at the switchpoint, so it did not promote there: pg_rewind looks
 * for the keys at the other side then. Otherwise returns each payload, or
 * the whole record including the promotion's OXid floor for pg_rewind.
 */
Datum
orioledb_pg_rewind_divergence_keys(PG_FUNCTION_ARGS)
{
	XLogRecPtr	switchpoint = PG_GETARG_LSN(0);
	bool		include_header = PG_GETARG_BOOL(1);
	TimeLineID	tli;
	List	   *history;
	ListCell   *lc;
	bool		forked = false;
	XLogReaderState *reader;
	ReadLocalXLogPageNoWaitPrivate *private_data;
	bool		complete = false;
	ReturnSetInfo *rsinfo;

	InitMaterializedSRF(fcinfo, MAT_SRF_USE_EXPECTED_DESC);
	rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;

	if (RecoveryInProgress())
		(void) GetXLogReplayRecPtr(&tli);
	else
		tli = GetWALInsertionTimeLine();
	history = readTimeLineHistory(tli);
	foreach(lc, history)
	{
		if (((TimeLineHistoryEntry *) lfirst(lc))->end == switchpoint)
			forked = true;
	}
	list_free_deep(history);
	if (!forked)
		return (Datum) 0;

	private_data = (ReadLocalXLogPageNoWaitPrivate *)
		palloc0(sizeof(ReadLocalXLogPageNoWaitPrivate));
	reader = XLogReaderAllocate(wal_segment_size, NULL,
								XL_ROUTINE(.page_read = &read_local_xlog_page_no_wait,
										   .segment_open = &wal_segment_open,
										   .segment_close = &wal_segment_close),
								private_data);
	if (reader == NULL)
		ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY),
						errmsg("out of memory")));
	XLogBeginRead(reader, switchpoint);

	while (!complete)
	{
		char	   *errormsg;
		XLogRecord *record;
		const char *rec;
		uint16		version;
		uint16		flags;
		uint32		payload_len;
		uint32		result_len;
		XLogRecPtr	rec_switchpoint;
		bytea	   *payload;
		Datum		value;
		bool		isnull = false;

		CHECK_FOR_INTERRUPTS();
		record = XLogReadRecord(reader, &errormsg);
		if (record == NULL)
			break;
		if (XLogRecGetRmid(reader) != ORIOLEDB_RMGR_ID ||
			(XLogRecGetInfo(reader) & ~XLR_INFO_MASK) != ORIOLEDB_XLOG_REWIND_KEYS)
			continue;

		rec = XLogRecGetData(reader);
		/* The switchpoint is at the same offset in earlier versions. */
		if (XLogRecGetDataLen(reader) < 12)
			ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
							errmsg("truncated OrioleDB rewind keys WAL record at %X/%X",
								   LSN_FORMAT_ARGS(reader->ReadRecPtr))));
		memcpy(&version, rec, sizeof(version));
		memcpy(&flags, rec + 2, sizeof(flags));
		memcpy(&rec_switchpoint, rec + 4, sizeof(rec_switchpoint));
		rec_switchpoint = pg_ntoh64(rec_switchpoint);
		if (rec_switchpoint != switchpoint)
			continue;
		if (XLogRecGetDataLen(reader) < REWIND_KEYS_WAL_HEADER_SIZE ||
			pg_ntoh16(version) != REWIND_KEYS_WAL_VERSION)
			ereport(ERROR,
					(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
					 errmsg("OrioleDB rewind keys lack the OXid floor of the promotion at %X/%X",
							LSN_FORMAT_ARGS(switchpoint))));
		memcpy(&payload_len, rec + 12, sizeof(payload_len));
		flags = pg_ntoh16(flags);
		payload_len = pg_ntoh32(payload_len);
		if (payload_len != XLogRecGetDataLen(reader) - REWIND_KEYS_WAL_HEADER_SIZE)
			ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
							errmsg("invalid OrioleDB rewind keys WAL record at %X/%X",
								   LSN_FORMAT_ARGS(reader->ReadRecPtr))));

		/*
		 * A set starts at its first record.  A failure or a crash between the
		 * records leaves it without the last one, and nothing logs it again:
		 * no keys.
		 */
		if (flags & REWIND_KEYS_FIRST)
			tuplestore_clear(rsinfo->setResult);
		result_len = include_header ? XLogRecGetDataLen(reader) : payload_len;
		payload = (bytea *) palloc(VARHDRSZ + result_len);
		SET_VARSIZE(payload, VARHDRSZ + result_len);
		memcpy(VARDATA(payload), include_header ? rec : rec + REWIND_KEYS_WAL_HEADER_SIZE,
			   result_len);
		value = PointerGetDatum(payload);
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, &value,
							 &isnull);
		pfree(payload);
		complete = (flags & REWIND_KEYS_LAST) != 0;
	}
	XLogReaderFree(reader);
	if (!complete)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("no complete OrioleDB rewind keys of the promotion at %X/%X in WAL",
						LSN_FORMAT_ARGS(switchpoint))));

	return (Datum) 0;
}

void
rewind_keys_desc(StringInfo buf, XLogReaderState *record)
{
	const char *rec = XLogRecGetData(record);
	uint16		flags;
	XLogRecPtr	switchpoint;

	if (XLogRecGetDataLen(record) < REWIND_KEYS_WAL_HEADER_SIZE)
	{
		appendStringInfoString(buf, "truncated rewind keys");
		return;
	}
	memcpy(&flags, rec + 2, sizeof(flags));
	memcpy(&switchpoint, rec + 4, sizeof(switchpoint));
	flags = pg_ntoh16(flags);
	switchpoint = pg_ntoh64(switchpoint);
	appendStringInfo(buf, "rewind keys of the promotion at %X/%X: %u bytes%s%s",
					 LSN_FORMAT_ARGS(switchpoint),
					 (unsigned) (XLogRecGetDataLen(record) - REWIND_KEYS_WAL_HEADER_SIZE),
					 (flags & REWIND_KEYS_FIRST) ? ", first" : "",
					 (flags & REWIND_KEYS_LAST) ? ", last" : "");
}

/* Probe index entries using the old images already present in target WAL. */
static bool
rewind_probe_old_rows(File rewind_file, OTableDescr *descr,
					  RewindScanHintEntry *hint)
{
	off_t		offset = hint->old_rows_start;
	off_t		end = hint->old_rows_end;
	OTuple		row;
	bool		known = true;

	if (offset == end)
		return true;

	row.data = palloc(REWIND_OLD_ROW_MAX_SIZE);
	while (offset < end)
	{
		uint32		len;
		Bitmapset  *toasted;

		rewind_file_read(rewind_file, &offset, &len, sizeof(len), "old row length");
		row.formatFlags = rewind_file_read_u8(rewind_file, &offset, "old row flags");
		if (len == 0 || len > REWIND_OLD_ROW_MAX_SIZE || len > end - offset)
			ereport(FATAL, (errcode(ERRCODE_DATA_CORRUPTED),
							errmsg("invalid old row in rewind file %s",
								   FilePathName(rewind_file))));
		rewind_file_read(rewind_file, &offset, row.data, len, "old row");
		if (o_btree_len(&GET_PRIMARY(descr)->desc, row, OTupleLength) != len)
		{
			known = false;
			break;
		}
		toasted = rewind_toasted_attrs(GET_PRIMARY(descr), row);
		known = bms_is_empty(toasted);
		bms_free(toasted);
		if (!known)
			break;

		if (rewind_rows_in_oxid == 0)
			start_rewind_oxid();
		apply_rewind_old_row(descr, row, REWIND_OXID);
		if (++rewind_rows_in_oxid >= REWIND_ROWS_PER_OXID)
		{
			finish_rewind_oxid();
			rewind_rows_in_oxid = 0;
		}
	}
	pfree(row.data);
	return known;
}

/*
 * Reads the trees of the rewind file from offset and applies them, see
 * replay_rewind() for the two passes and finish_tree() for the format.
 */
static void
replay_rewind_trees(File rewind_file, char *read_buf, off_t offset,
					off_t end, bool insert_pass, HTAB *scan_hints)
{
	/*
	 * Where the revived trees are, see finish_tree().  They are applied once
	 * all the system trees are, the system caches included: the definitions
	 * of their trees may need the source's entries.
	 */
	off_t		revived_offset = -1;

	while (offset < end)
	{
		OIndexType	ix_type;
		ORelOids	cur_oids;
		int			sys_tree_num = -1;
		uint8		found;
		bool		is_table;
		OTableDescr *descr = NULL;
		OIndexDescr *indexDescr = NULL;
		RewindRowMode mode = REWIND_ROW_REPLACE;
		bool		old_rows_known = true;
		Bitmapset  *indexes_needing_scan = NULL;
		uint32		nkeys;
		uint32		i;

		ix_type = rewind_file_read_u32(rewind_file, &offset, "tree header");
		cur_oids.datoid = rewind_file_read_u32(rewind_file, &offset, "tree header");
		cur_oids.reloid = rewind_file_read_u32(rewind_file, &offset, "tree header");
		cur_oids.relnode = rewind_file_read_u32(rewind_file, &offset, "tree header");
		cur_oids.spcoid = rewind_file_read_u32(rewind_file, &offset, "tree header");
		if (revived_offset >= 0 && !IS_SYS_TREE_OIDS(cur_oids))
		{
			replay_revived_indices(rewind_file, read_buf, &revived_offset,
								   true);
			revived_offset = -1;
		}
		found = rewind_file_read_u8(rewind_file, &offset, "tree header");
		if (!found)
			continue;

		if (IS_SYS_TREE_OIDS(cur_oids))
			sys_tree_num = cur_oids.relnode;
		is_table = sys_tree_num < 0 && ix_type == oIndexInvalid;
		nkeys = rewind_file_read_u32(rewind_file, &offset, "number of rows");

		sys_tree_num = fill_descrs(cur_oids, ix_type, &descr, &indexDescr);
		if (sys_tree_num < 0 && indexDescr == NULL)
			ereport(FATAL, (errcode(ERRCODE_DATA_CORRUPTED),
							errmsg("tree (%u, %u, %u) of rewind file %s has no "
								   "definition", cur_oids.datoid,
								   cur_oids.reloid, cur_oids.relnode,
								   FilePathName(rewind_file))));

		/*
		 * Only read the rows of a revived tree.  A table whose primary index
		 * is revived lost all its trees on the target (dropped or rewritten),
		 * so they are all revived.  Revived secondary indexes of other tables
		 * are skipped by apply_tbl_modify_record().
		 */
		if (indexDescr && sys_tree_num < 0 &&
			rewind_tree_revived(indexDescr->oids))
		{
#ifdef USE_ASSERT_CHECKING
			if (descr)
			{
				int			ix;

				for (ix = 0; ix < descr->nIndices; ix++)
					Assert(rewind_tree_revived(descr->indices[ix]->oids));
			}
#endif
			descr = NULL;
			indexDescr = NULL;
		}

		if (is_table)
			mode = insert_pass ? REWIND_ROW_INSERT : REWIND_ROW_DELETE;

		for (i = 0; i < nkeys; i++)
		{
			bool		apply = is_table || !insert_pass;
			uint8		row_flags;
			bool		row_found;
			off_t		row_offset;
			uint8		deleted;

			row_flags = rewind_file_read_u8(rewind_file, &offset, "row header");
			row_found = (row_flags & REWIND_ROW_FOUND) != 0;
			row_offset = offset;
			deleted = rewind_file_read_u8(rewind_file, &row_offset, "row header");

			rewind_old_row_unknown = false;
			if (!O_TUPLE_IS_NULL(rewind_deleted_row))
			{
				pfree(rewind_deleted_row.data);
				O_TUPLE_SET_NULL(rewind_deleted_row);
			}
			(void) replay_rewind_row(rewind_file, read_buf, &offset,
									 apply ? descr : NULL,
									 apply ? indexDescr : NULL,
									 apply ? sys_tree_num : -1,
									 row_found, mode);

			/* See rewind_freeze_secondary() */
			if (row_flags & REWIND_ROW_TARGET_DELETED)
			{
				if (rewind_old_row_unknown ||
					((row_flags & REWIND_ROW_TARGET_INSERTED) &&
					 !(row_flags & REWIND_ROW_TARGET_INSERT_THEN_DELETE)))
					old_rows_known = false;
				indexes_needing_scan = bms_join(indexes_needing_scan,
												rewind_old_indexes_unknown);
			}
			else
				bms_free(rewind_old_indexes_unknown);
			rewind_old_indexes_unknown = NULL;

			/*
			 * The TOAST chunks of the row, see append_row_toast().  The first
			 * pass applies them, right after the target's row is deleted: the
			 * deletion needs the target's value.
			 */
			if (is_table && row_found && !deleted)
				replay_rewind_list(rewind_file, read_buf, &offset,
								   (!insert_pass && descr) ? descr->toast : NULL);
		}

		if (descr && !insert_pass)
		{
			RewindScanHintEntry *hint = rewind_get_scan_hint(descr, scan_hints);
			uint64		changed = PG_UINT64_MAX;
			int			ix;

			if (hint && (old_rows_known || hint->all_deletes_covered) &&
				rewind_probe_old_rows(rewind_file, descr, hint))
			{
				changed = hint->changed_leaf_attrs;
				if (hint->all_deletes_covered)
				{
					bms_free(indexes_needing_scan);
					indexes_needing_scan = NULL;
				}
			}

			for (ix = PrimaryIndexNumber + 1; ix < descr->nIndices; ix++)
			{
				OIndexDescr *index = descr->indices[ix];

				if (!bms_is_member(ix, indexes_needing_scan) &&
					rewind_index_inputs_unchanged(index, changed))
					elog(DEBUG1, "orioledb rewind skipped secondary scan of %s",
						 NameStr(index->name));
				else
					rewind_freeze_secondary(index);
			}
		}

		bms_free(indexes_needing_scan);
		if (sys_tree_num == SYS_TREES_O_INDICES)
		{
			if (!insert_pass)
				revived_offset = offset;
			replay_revived_indices(rewind_file, read_buf, &offset, false);
		}
	}
	if (revived_offset >= 0)
		replay_revived_indices(rewind_file, read_buf, &revived_offset, true);
	if (offset != end)
		ereport(FATAL, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("rewind file %s ends in the middle of a tree",
							   FilePathName(rewind_file))));
	if (rewind_rows_in_oxid > 0)
	{
		finish_rewind_oxid();
		rewind_rows_in_oxid = 0;
	}
}

/*
 * Checks the CRC of the rewind file, which follows everything else.  Returns
 * where the CRC starts.
 */
static off_t
check_rewind_file_crc(File rewind_file, char *read_buf)
{
	off_t		size = FileSize(rewind_file);
	off_t		offset = 0;
	pg_crc32c	crc;
	pg_crc32c	stored;

	if (size < (off_t) sizeof(pg_crc32c))
		ereport(FATAL, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("rewind file %s is truncated",
							   FilePathName(rewind_file))));
	INIT_CRC32C(crc);
	while (offset < size - (off_t) sizeof(pg_crc32c))
	{
		size_t		len = Min(REWIND_READ_BUF_SIZE,
							  size - (off_t) sizeof(pg_crc32c) - offset);

		rewind_file_read(rewind_file, &offset, read_buf, len, "data");
		COMP_CRC32C(crc, read_buf, len);
	}
	FIN_CRC32C(crc);
	rewind_file_read(rewind_file, &offset, &stored, sizeof(stored), "CRC");
	if (!EQ_CRC32C(crc, stored))
		ereport(FATAL, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("rewind file %s has a wrong CRC",
							   FilePathName(rewind_file))));
	return size - sizeof(pg_crc32c);
}

static HTAB *
read_rewind_scan_hints(File rewind_file, off_t *offset, off_t end, uint32 version)
{
	HASHCTL		ctl = {0};
	HTAB	   *hints;
	uint32		count;
	uint32		i;

	rewind_file_read(rewind_file, offset, &count, sizeof(count), "scan hint count");
	if (count == 0)
		return NULL;
	if (*offset > end || count > (end - *offset) / sizeof(RewindScanHint))
		ereport(FATAL, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("invalid scan hint count in rewind file %s",
							   FilePathName(rewind_file))));

	ctl.keysize = sizeof(ORelOids);
	ctl.entrysize = sizeof(RewindScanHintEntry);
	hints = hash_create("orioledb rewind scan hints", Min(count, 256), &ctl,
						HASH_ELEM | HASH_BLOBS);
	for (i = 0; i < count; i++)
	{
		RewindScanHint hint;
		RewindScanHintEntry *entry;
		ORelOids	oids = {0};
		uint64		old_row_bytes = 0;
		uint8		all_deletes_covered = 0;

		if (*offset > end || sizeof(hint) > end - *offset)
			ereport(FATAL, (errcode(ERRCODE_DATA_CORRUPTED),
							errmsg("invalid scan hint in rewind file %s",
								   FilePathName(rewind_file))));
		rewind_file_read(rewind_file, offset, &hint, sizeof(hint), "scan hint");
		if (version > REWIND_FILE_LEGACY_VERSION)
		{
			all_deletes_covered = rewind_file_read_u8(rewind_file, offset, "old row coverage");
			rewind_file_read(rewind_file, offset, &old_row_bytes, sizeof(old_row_bytes),
							 "old row bytes");
		}
		if (*offset > end || old_row_bytes > end - *offset ||
			all_deletes_covered > 1 || (all_deletes_covered && old_row_bytes == 0))
			ereport(FATAL, (errcode(ERRCODE_DATA_CORRUPTED),
							errmsg("invalid old row list in rewind file %s",
								   FilePathName(rewind_file))));
		oids.datoid = hint.datoid;
		oids.reloid = hint.reloid;
		oids.relnode = hint.relnode;
		oids.spcoid = hint.spcoid;
		entry = hash_search(hints, &oids, HASH_ENTER, NULL);
		entry->table_version = hint.table_version;
		entry->changed_leaf_attrs = hint.changed_leaf_attrs;
		entry->all_deletes_covered = all_deletes_covered;
		entry->old_rows_start = *offset;
		*offset += old_row_bytes;
		entry->old_rows_end = *offset;
	}
	return hints;
}

/*
 * Replays rewind file.
 */
void
replay_rewind(void)
{
	File		rewind_file;
	char	   *read_buf;
	off_t		offset = 0;
	off_t		end;
	uint32		magic;
	uint32		version;
	XLogRecPtr	chkptrec;
	OXid		lastXid;
	uint32		checkpointNumber;
	XLogRecPtr	chkptredo;
	uint32		nwiped;
	HTAB	   *scan_hints;
	OXid		targetNextXid;
	uint32		i;

	if (access(REWIND_BUILDS_MARKER, F_OK) == 0)
		rewind_applied = true;

	rewind_file = PathNameOpenFile(ORIOLEDB_DATA_DIR "/rewind",
								   O_RDONLY | PG_BINARY);

	if (rewind_file < 0)
		return;

	read_buf = palloc(REWIND_READ_BUF_SIZE);
	end = check_rewind_file_crc(rewind_file, read_buf);

	rewind_file_read(rewind_file, &offset, &magic, sizeof(magic), "magic");
	rewind_file_read(rewind_file, &offset, &version, sizeof(version),
					 "version");
	if (magic != REWIND_FILE_MAGIC ||
		(version != REWIND_FILE_VERSION && version != REWIND_FILE_LEGACY_VERSION))
		ereport(FATAL, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("rewind file %s has magic %08X version %u, expected "
							   "magic %08X version %u",
							   FilePathName(rewind_file), magic, version,
							   REWIND_FILE_MAGIC, REWIND_FILE_VERSION)));
	rewind_file_read(rewind_file, &offset, &chkptrec, sizeof(chkptrec),
					 "chkptrec");
	rewind_file_read(rewind_file, &offset, &lastXid, sizeof(lastXid),
					 "lastXid");
	rewind_file_read(rewind_file, &offset, &checkpointNumber,
					 sizeof(checkpointNumber), "checkpoint number");
	rewind_file_read(rewind_file, &offset, &chkptredo, sizeof(chkptredo),
					 "redo pointer");

	/*
	 * The file belongs to the recovery pg_rewind prepared: from the redo
	 * pointer of the last common checkpoint, on the target's OrioleDB
	 * checkpoint of that number.  A later checkpoint already holds the
	 * applied rows; it removes the file only after it wrote the control file,
	 * so a crash in between leaves the file behind, and applying it again
	 * would overwrite rows whose undo that checkpoint released.  A recovery
	 * from another redo pointer is the target's own, after an interrupted
	 * pg_rewind, and must not get the source's rows.
	 */
	if (checkpointNumber != checkpoint_state->lastCheckpointNumber ||
		chkptredo != GetRedoRecPtr())
	{
		FileClose(rewind_file);
		pfree(read_buf);
		if (unlink(ORIOLEDB_DATA_DIR "/rewind") < 0 && errno != ENOENT)
			ereport(FATAL, (errcode_for_file_access(),
							errmsg("could not remove rewind file: %m")));
		elog(LOG, "orioledb rewind file for checkpoint %u and redo %X/%X "
			 "does not match recovery from checkpoint %u and redo %X/%X, "
			 "removed",
			 checkpointNumber, LSN_FORMAT_ARGS(chkptredo),
			 checkpoint_state->lastCheckpointNumber,
			 LSN_FORMAT_ARGS(GetRedoRecPtr()));
		return;
	}

	elog(LOG, "orioledb rewind started");

	/*
	 * Remove the trees the target created after the divergence point, see
	 * mark_target_created() of the plugin.  The source's WAL creates its own
	 * trees anew, even under the same oids.  Doing it again after a crash is
	 * harmless.
	 */
	rewind_file_read(rewind_file, &offset, &nwiped, sizeof(nwiped),
					 "number of removed trees");
	for (i = 0; i < nwiped; i++)
	{
		OIndexKey	key;

		rewind_file_read(rewind_file, &offset, &key.oids, sizeof(key.oids),
						 "removed tree");
		cleanup_btree(key, true, true);
	}

	scan_hints = read_rewind_scan_hints(rewind_file, &offset, end, version);
	rewind_rows_applying = true;

	/*
	 * Two passes.  The first one deletes the target's table rows, which
	 * removes their secondary index entries computed from the target's
	 * values, and applies all the other trees, TOAST included.  The second
	 * one inserts the source's table rows, whose secondary index entries may
	 * need their TOASTed values: those are the source's ones by then.
	 */
	rewind_xid_floor = lastXid;
	replay_rewind_trees(rewind_file, read_buf, offset, end, false, scan_hints);
	if (scan_hints)
		hash_destroy(scan_hints);
	rewind_xid_floor = InvalidOXid;
	replay_rewind_trees(rewind_file, read_buf, offset, end, true, NULL);
	rewind_rows_applying = false;
	FileClose(rewind_file);
	pfree(read_buf);

	/*
	 * What checkpoint_shmem_init() took from the target's control file and
	 * depends on the checkpoint: the replay pointers below and the xid
	 * horizons further down.  Everything else stays the target's: the
	 * checkpoint number, undo, and startupCommitSeqNo (the target's last CSN,
	 * not below any CSN the replay assigns; the rewound rows are FROZEN). The
	 * target's xids file is empty: pg_rewind needs a clean shutdown, and its
	 * checkpoint aborts the transactions in progress.
	 */
	checkpoint_state->controlToastConsistentPtr = chkptrec;
	checkpoint_state->controlReplayStartPtr = chkptrec;
	checkpoint_state->controlSysTreesStartPtr = chkptrec;
	Assert(OXidIsValid(lastXid));

	/*
	 * Seed the xid horizons from divXid (lastXid), a lower bound on the OXids
	 * in the source's WAL (see pg_rewind_orioledb.c).
	 *
	 * These replace the horizons checkpoint_shmem_init() took from the
	 * target's own control file; the rows applied above already used them, so
	 * they are written, not initialised.  checkpointRetainXmin ==
	 * checkpointRetainXmax == divXid leaves no target xidmap slots trusted:
	 * every oxid < divXid is settled below the floor (handled via the
	 * o_buffers write path, which never trips the FROZEN assert).  The rewind
	 * file stays until the first checkpoint, so a restart before it seeds
	 * these again.
	 */
	targetNextXid = pg_atomic_read_u64(&xid_meta->nextXid);
	pg_atomic_write_u64(&xid_meta->nextXid, lastXid);
	pg_atomic_write_u64(&xid_meta->runXmin, lastXid);
	pg_atomic_write_u64(&xid_meta->globalXmin, lastXid);
	pg_atomic_write_u64(&xid_meta->lastXidWhenUpdatedGlobalXmin, lastXid);
	pg_atomic_write_u64(&xid_meta->writtenXmin, lastXid);
	pg_atomic_write_u64(&xid_meta->writeInProgressXmin, lastXid);
	pg_atomic_write_u64(&xid_meta->checkpointRetainXmin, lastXid);
	pg_atomic_write_u64(&xid_meta->checkpointRetainXmax, lastXid);
	pg_atomic_write_u64(&xid_meta->cleanedXmin, lastXid);
	pg_atomic_write_u64(&xid_meta->cleanedCheckpointXmin, lastXid);
	pg_atomic_write_u64(&xid_meta->cleanedCheckpointXmax, lastXid);

	/*
	 * The oxids from divXid up to the target's nextXid are still on the
	 * tuples of its trees.  The target shut down cleanly and the rows above
	 * replaced what the source does not have, so those tuples are committed
	 * ones. A transaction in this range that finished before the common
	 * checkpoint can be absent from the source WAL. Replay would take its
	 * tuples for unfinished ones and look for their undo, which is gone.
	 * Settle these OXids. Replay puts the ones the WAL names back in
	 * progress, see unsettle_oxid().
	 */
	settle_oxids(targetNextXid);

	/*
	 * The undo metadata is left alone.  It was loaded from the target's
	 * control file and has since been advanced by the rows applied above.
	 * Other processes (e.g. the orioledb bgwriter) already reserve undo space
	 * at this point, so resetting these counters would corrupt their
	 * reservations and let new undo records overwrite existing ones.
	 */

	/*
	 * Mark the checkpoint state as finished and reset the stack so that
	 * everything is ready for the next real checkpoint.
	 */
	checkpoint_state->curKeyType = CurKeyFinished;
	checkpoint_state->completed = true;
	checkpoint_state->treeType = oIndexInvalid;
	checkpoint_state->datoid = InvalidOid;
	checkpoint_state->reloid = InvalidOid;
	checkpoint_state->relnode = InvalidOid;
	checkpoint_state->tablespace = InvalidOid;

	if (revived_trees)
		pfree(revived_trees);
	revived_trees = NULL;
	nrevived_trees = 0;
	revived_trees_allocated = 0;

	create_rewind_builds_marker();
	rewind_applied = true;
	elog(LOG, "orioledb rewind ended");
}
