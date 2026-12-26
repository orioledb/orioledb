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

static TupleFetchCallbackResult
open_definition_callback(OTuple tuple, OXid tupOxid, OSnapshot *oSnapshot,
						 bool deleted, void *arg, bool oxidIsFinished)
{
	OXid	   *open_oxid = arg;

	if (!oxidIsFinished && !OXidIsValid(*open_oxid) &&
		tupOxid != get_current_oxid_if_any() &&
		COMMITSEQNO_IS_INPROGRESS(oxid_get_csn(tupOxid, false)))
		*open_oxid = tupOxid;
	return OTupleFetchMatch;
}

/*
 * A table or index definition the source is changing in a transaction still
 * open.  The tree it builds is neither in the committed definitions sent to
 * the target nor rebuilt by the target's replay before the consistency
 * point, so the rewound index would be empty or stale.
 */
static void
check_rewind_source_definitions(void)
{
	static const int trees[] = {SYS_TREES_O_TABLES, SYS_TREES_O_INDICES};
	int			i;

	for (i = 0; i < lengthof(trees); i++)
	{
		BTreeDescr *td = get_sys_tree(trees[i]);
		BTreeIterator *iter;
		OXid		open_oxid = InvalidOXid;

		iter = o_btree_iterator_create(td, NULL, BTreeKeyNone,
									   &o_non_deleted_snapshot,
									   ForwardScanDirection);
		o_btree_iterator_set_callback(iter, open_definition_callback,
									  &open_oxid);
		while (!OXidIsValid(open_oxid) &&
			   !O_TUPLE_IS_NULL(o_btree_iterator_fetch(iter, NULL, NULL,
													   BTreeKeyNone, true,
													   NULL)))
			CHECK_FOR_INTERRUPTS();
		btree_iterator_free(iter);

		if (OXidIsValid(open_oxid))
			ereport(ERROR,
					(errcode(ERRCODE_OBJECT_IN_USE),
					 errmsg("OrioleDB rewind source transaction " UINT64_FORMAT " is changing a table or index definition", open_oxid),
					 errhint("Finish the transaction on the source, then retry pg_rewind.")));
	}
}

/*
 * Keep the tree from being dropped or rewritten while it is read.  A source
 * transaction may hold a conflicting lock for as long as it likes, so do not
 * wait for it unless the session has lock_timeout to bound the wait.
 * Fetch the descriptor after taking the lock and accepting invalidations.
 */
static void
lock_rewind_source_tree(ORelOids *oids)
{
	if (LockTimeout > 0)
		o_tables_rel_lock(oids, AccessShareLock);
	else if (!o_tables_rel_try_lock(oids, AccessShareLock, NULL))
		ereport(ERROR,
				(errcode(ERRCODE_LOCK_NOT_AVAILABLE),
				 errmsg("could not lock OrioleDB source tree (%u, %u, %u)",
						oids->datoid, oids->reloid, oids->relnode),
				 errhint("Finish transactions holding conflicting locks on the source, then retry pg_rewind.")));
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
