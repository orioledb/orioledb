/*-------------------------------------------------------------------------
 *
 * o_sys_cache.c
 *		Generic interface for sys cache duplicate trees.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/catalog/o_sys_cache.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "orioledb.h"

#include "btree/btree.h"
#include "btree/iterator.h"
#include "btree/find.h"
#include "btree/page_contents.h"
#include "btree/modify.h"
#include "catalog/o_sys_cache.h"
#include "catalog/sys_trees.h"
#include "checkpoint/checkpoint.h"
#include "recovery/recovery.h"
#include "recovery/wal.h"
#include "transam/oxid.h"
#include "tuple/toast.h"
#include "utils/page_pool.h"
#include "utils/planner.h"

#include "access/hash.h"
#include "access/heaptoast.h"
#include "access/relation.h"
#include "commands/defrem.h"
#include "catalog/pg_aggregate.h"
#include "catalog/pg_amop.h"
#include "catalog/pg_amproc.h"
#include "catalog/pg_authid.h"
#include "catalog/pg_collation.h"
#include "catalog/pg_database.h"
#include "catalog/pg_enum.h"
#include "catalog/pg_opclass.h"
#include "catalog/pg_operator.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_range.h"
#include "catalog/pg_type.h"
#include "common/hashfn.h"
#include "executor/functions.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/fmgrtab.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/syscache.h"

static void orioledb_setup_syscache_hooks(void);

typedef struct OSysCacheHashTreeEntry
{
	OSysCache  *sys_cache;		/* If NULL only link stored */
	Pointer		entry;
} OSysCacheHashTreeEntry;
typedef struct OSysCacheHashEntry
{
	OSysCacheHashKey key;
	List	   *tree_entries;	/* list of OSysCacheHashTreeEntry-s that used
								 * because we store entries for all sys caches
								 * in same fastcache for simpler invalidation
								 * of dependent objects */
} OSysCacheHashEntry;

typedef struct OCacheIdMapEntry
{
	int			cacheId;
	OSysCache  *sys_cache;
} OCacheIdMapEntry;

static Pointer o_sys_cache_get_from_tree(OSysCache *sys_cache,
										 int nkeys,
										 OSysCacheKey *key);
static Pointer o_sys_cache_get_from_toast_tree(OSysCache *sys_cache,
											   OSysCacheKey *key);
static bool o_sys_cache_add(OSysCache *sys_cache, OSysCacheKey *key,
							Pointer entry, bool transactional);
static bool o_sys_cache_update(OSysCache *sys_cache, Pointer updated_entry);
static int	o_sys_cache_key_cmp(OSysCache *sys_cache, int nkeys,
								OSysCacheKey *key1, OSysCacheKey *key2);
static void o_sys_cache_keys_to_str(StringInfo buf, OSysCache *sys_cache,
									OSysCacheKey *key);
static inline OSysCache *get_o_sys_cache(int sys_tree_num);

static BTreeDescr *oSysCacheToastGetBTreeDesc(void *arg);
static uint32 oSysCacheToastGetMaxChunkSize(void *key, void *arg);
static void oSysCacheToastUpdateKey(void *key, uint32 chunknum, void *arg);
static void *oSysCacheToastGetNextKey(void *key, void *arg);
static OTuple oSysCacheToastCreateTuple(void *key, Pointer data,
										uint32 offset, uint32 chunknum, int length,
										void *arg);
static OTuple oSysCacheToastCreateKey(void *key, uint32 chunknum, void *arg);
static Pointer oSysCacheToastGetTupleData(OTuple tuple, void *arg);
static uint32 oSysCacheToastGetTupleChunknum(OTuple tuple, void *arg);
static uint32 oSysCacheToastGetTupleDataSize(OTuple tuple, void *arg);

static HeapTuple o_auth_cache_search_htup(TupleDesc tupdesc, Oid authoid);


static ToastAPI oSysCacheToastAPI = {
	.getBTreeDesc = oSysCacheToastGetBTreeDesc,
	.getBTreeVersion = NULL,
	.getBaseBTreeVersion = NULL,
	.getMaxChunkSize = oSysCacheToastGetMaxChunkSize,
	.updateKey = oSysCacheToastUpdateKey,
	.getNextKey = oSysCacheToastGetNextKey,
	.createTuple = oSysCacheToastCreateTuple,
	.createKey = oSysCacheToastCreateKey,
	.getTupleData = oSysCacheToastGetTupleData,
	.getTupleChunknum = oSysCacheToastGetTupleChunknum,
	.getTupleDataSize = oSysCacheToastGetTupleDataSize,
	.deleteLogFullTuple = false,
	.fetchCallback = NULL
};

Oid			o_sys_cache_search_datoid = InvalidOid;

static MemoryContext sys_cache_cxt = NULL;
static HTAB *sys_cache_fastcache;
static HTAB *sys_caches;

static ResourceOwner my_owner = NULL;
static Oid	save_userid;
static int	save_sec_context;
static int	o_sys_cache_hooks_depth = 0;

/*
 * Initializes the enum B-tree memory.
 */
void
o_sys_caches_init(void)
{
	HASHCTL		ctl;

	sys_cache_cxt = AllocSetContextCreate(TopMemoryContext,
										  "OrioleDB sys_caches fastcache context",
										  ALLOCSET_DEFAULT_SIZES);

	MemSet(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(OSysCacheHashKey);
	ctl.entrysize = sizeof(OSysCacheHashEntry);
	ctl.hcxt = sys_cache_cxt;
	sys_cache_fastcache = hash_create("OrioleDB sys_caches fastcache", 8,
									  &ctl,
									  HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);

	MemSet(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(int);
	ctl.entrysize = sizeof(OCacheIdMapEntry);
	ctl.hcxt = sys_cache_cxt;
	sys_caches = hash_create("OrioleDB sys_tree_num to sys_cache map", 8, &ctl,
							 HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);

	o_aggregate_cache_init(sys_cache_cxt, sys_cache_fastcache);
	o_amop_cache_init(sys_cache_cxt, sys_cache_fastcache);
	o_amop_strat_cache_init(sys_cache_cxt, sys_cache_fastcache);
	o_amproc_cache_init(sys_cache_cxt, sys_cache_fastcache);
	o_enum_cache_init(sys_cache_cxt, sys_cache_fastcache);
	o_enumoid_cache_init(sys_cache_cxt, sys_cache_fastcache);
	o_class_cache_init(sys_cache_cxt, sys_cache_fastcache);
	o_opclass_cache_init(sys_cache_cxt, sys_cache_fastcache);
	o_operator_cache_init(sys_cache_cxt, sys_cache_fastcache);
	o_proc_cache_init(sys_cache_cxt, sys_cache_fastcache);
	o_range_cache_init(sys_cache_cxt, sys_cache_fastcache);
	o_type_cache_init(sys_cache_cxt, sys_cache_fastcache);
	o_collation_cache_init(sys_cache_cxt, sys_cache_fastcache);
	o_database_cache_init(sys_cache_cxt, sys_cache_fastcache);
	o_multirange_cache_init(sys_cache_cxt, sys_cache_fastcache);
	orioledb_setup_syscache_hooks();
}

static uint32
charhashfast(OSysCacheKey *key, int att_num)
{
	return murmurhash32((int32) DatumGetChar(key->keys[att_num]));
}

static uint32
namehashfast(OSysCacheKey *key, int att_num)
{
	char	   *name;

	name = NameStr(*O_KEY_GET_NAME(key, att_num));
	return hash_any((unsigned char *) name, strlen(name));
}

static uint32
int2hashfast(OSysCacheKey *key, int att_num)
{
	return murmurhash32((int32) DatumGetInt16(key->keys[att_num]));
}

static uint32
int4hashfast(OSysCacheKey *key, int att_num)
{
	return murmurhash32((int32) DatumGetInt32(key->keys[att_num]));
}

static uint32
texthashfast(OSysCacheKey *key, int att_num)
{
	/*
	 * The use of DEFAULT_COLLATION_OID is fairly arbitrary here.  We just
	 * want to take the fast "deterministic" path in texteq().
	 */
	return DatumGetInt32(DirectFunctionCall1Coll(hashtext,
												 DEFAULT_COLLATION_OID,
												 key->keys[att_num]));
}

static uint32
oidvectorhashfast(OSysCacheKey *key, int att_num)
{
	return DatumGetInt32(
						 DirectFunctionCall1(hashoidvector, key->keys[att_num]));
}

static void
set_hash_func(Oid keytype, O_CCHashFN *hashfunc)
{

	switch (keytype)
	{
		case BOOLOID:
			*hashfunc = charhashfast;
			break;
		case CHAROID:
			*hashfunc = charhashfast;
			break;
		case NAMEOID:
			*hashfunc = namehashfast;
			break;
		case INT2OID:
			*hashfunc = int2hashfast;
			break;
		case INT4OID:
			*hashfunc = int4hashfast;
			break;
		case TEXTOID:
			*hashfunc = texthashfast;
			break;
		case OIDOID:
		case REGPROCOID:
		case REGPROCEDUREOID:
		case REGOPEROID:
		case REGOPERATOROID:
		case REGCLASSOID:
		case REGTYPEOID:
		case REGCOLLATIONOID:
		case REGCONFIGOID:
		case REGDICTIONARYOID:
		case REGROLEOID:
		case REGNAMESPACEOID:
			*hashfunc = int4hashfast;
			break;
		case OIDVECTOROID:
			*hashfunc = oidvectorhashfast;
			break;
		default:
			elog(FATAL, "type %u not supported as catcache key", keytype);
			*hashfunc = NULL;	/* keep compiler quiet */
			break;
	}
}

/*
 * Initializes the enum B-tree memory.
 */
OSysCache *
o_create_sys_cache(int sys_tree_num, bool is_toast,
				   Oid cc_indexoid, int cacheId, int nkeys,
				   Oid *keytypes, int data_len, HTAB *fast_cache,
				   MemoryContext mcxt, OSysCacheFuncs *funcs)
{
	OSysCache  *sys_cache;
	int			i;
	OCacheIdMapEntry *entry;

	Assert(fast_cache);
	Assert(funcs);

	sys_cache = MemoryContextAllocZero(mcxt, sizeof(OSysCache));
	sys_cache->sys_tree_num = sys_tree_num;
	sys_cache->is_toast = is_toast;
	sys_cache->cc_indexoid = cc_indexoid;
	sys_cache->cacheId = cacheId;
	sys_cache->nkeys = nkeys;
	memcpy(sys_cache->keytypes, keytypes, sizeof(Oid) * sys_cache->nkeys);
	sys_cache->data_len = data_len;
	sys_cache->fast_cache = fast_cache;
	sys_cache->mcxt = mcxt;
	sys_cache->funcs = funcs;

#ifdef USE_ASSERT_CHECKING
	Assert(sys_cache->funcs->free_entry);
	Assert(sys_cache->funcs->fill_entry);
	if (sys_cache->is_toast)
	{
		Assert(sys_cache->funcs->toast_serialize_entry);
		Assert(sys_cache->funcs->toast_deserialize_entry);
	}
#endif

	for (i = 0; i < sys_cache->nkeys; i++)
	{
		set_hash_func(keytypes[i], &sys_cache->cc_hashfunc[i]);
	}

	entry = hash_search(sys_caches, &cacheId, HASH_ENTER, NULL);
	entry->sys_cache = sys_cache;
	sys_tree_set_extra(sys_tree_num, (Pointer) sys_cache);
	return sys_cache;
}

/*
 *		CatalogCacheComputeHashValue
 *
 * Compute the hash value associated with a given set of lookup keys
 */
static OSysCacheHashKey
compute_hash_value(O_CCHashFN *cc_hashfunc, int nkeys, OSysCacheKey *key)
{
	uint32		hashValue = 0;
	uint32		oneHash;

	switch (nkeys)
	{
		case 4:
			oneHash = (cc_hashfunc[3]) (key, 3);

			hashValue ^= oneHash << 24;
			hashValue ^= oneHash >> 8;
			/* FALLTHROUGH */
		case 3:
			oneHash = (cc_hashfunc[2]) (key, 2);

			hashValue ^= oneHash << 16;
			hashValue ^= oneHash >> 16;
			/* FALLTHROUGH */
		case 2:
			oneHash = (cc_hashfunc[1]) (key, 1);

			hashValue ^= oneHash << 8;
			hashValue ^= oneHash >> 24;
			/* FALLTHROUGH */
		case 1:
			oneHash = (cc_hashfunc[0]) (key, 0);

			hashValue ^= oneHash;
			break;
		default:
			elog(FATAL, "wrong number of hash keys: %d", nkeys);
			break;
	}

	return hashValue;
}

static void
invalidate_fastcache_entry(int cacheid, uint32 hashvalue)
{
	bool		found;
	OSysCacheHashEntry *fast_cache_entry;

	fast_cache_entry = (OSysCacheHashEntry *) hash_search(sys_cache_fastcache,
														  &hashvalue,
														  HASH_REMOVE,
														  &found);

	if (found)
	{
		ListCell   *lc;

		foreach(lc, fast_cache_entry->tree_entries)
		{
			OSysCacheHashTreeEntry *tree_entry;

			tree_entry = (OSysCacheHashTreeEntry *) lfirst(lc);

			if (tree_entry->sys_cache)
			{
				OSysCache  *sys_cache = tree_entry->sys_cache;

				if (!memcmp(&sys_cache->last_fast_cache_key,
							&fast_cache_entry->key,
							sizeof(OSysCacheHashKey)))
				{
					memset(&sys_cache->last_fast_cache_key, 0,
						   sizeof(OSysCacheHashKey));
					sys_cache->last_fast_cache_entry = NULL;
				}
				tree_entry->sys_cache->funcs->free_entry(tree_entry->entry);
			}
		}
		list_free_deep(fast_cache_entry->tree_entries);
	}
}

static void
orioledb_syscache_hook(Datum arg, int cacheid, uint32 hashvalue)
{
	if (sys_cache_fastcache)
		invalidate_fastcache_entry(cacheid, hashvalue);
}

static void
orioledb_setup_syscache_hooks(void)
{
	HASH_SEQ_STATUS hash_seq;
	OCacheIdMapEntry *entry;

	hash_seq_init(&hash_seq, sys_caches);

	while ((entry = (OCacheIdMapEntry *) hash_seq_search(&hash_seq)) != NULL)
	{
		OSysCache  *sys_cache = entry->sys_cache;

		CacheRegisterSyscacheCallback(sys_cache->cacheId,
									  orioledb_syscache_hook,
									  PointerGetDatum(NULL));
	}
}

Pointer
o_sys_cache_search(OSysCache *sys_cache, int nkeys, OSysCacheKey *key)
{
	bool		found = false;
	OSysCacheHashKey cur_fast_cache_key;
	OSysCacheHashEntry *fast_cache_entry;
	Pointer		tree_entry;
	MemoryContext prev_context;
	OSysCacheHashTreeEntry *new_entry;

	cur_fast_cache_key = compute_hash_value(sys_cache->cc_hashfunc,
											sys_cache->nkeys, key);

	/* fast search */
	if (!memcmp(&cur_fast_cache_key, &sys_cache->last_fast_cache_key,
				sizeof(OSysCacheHashKey)) &&
		sys_cache->last_fast_cache_entry)
	{
		OSysCacheKey *sys_cache_key;

		sys_cache_key = (OSysCacheKey *) sys_cache->last_fast_cache_entry;

		if (sys_cache_key->common.datoid == key->common.datoid &&
			o_sys_cache_key_cmp(sys_cache, sys_cache->nkeys, sys_cache_key,
								key) == 0)
			return sys_cache->last_fast_cache_entry;
	}

	/* cache search */
	fast_cache_entry = (OSysCacheHashEntry *)
		hash_search(sys_cache->fast_cache, &cur_fast_cache_key, HASH_ENTER,
					&found);
	if (found)
	{
		ListCell   *lc;

		foreach(lc, fast_cache_entry->tree_entries)
		{
			OSysCacheHashTreeEntry *tree_entry;

			tree_entry = (OSysCacheHashTreeEntry *) lfirst(lc);

			if (tree_entry->sys_cache == sys_cache)
			{
				OSysCacheKey *sys_cache_key;

				sys_cache_key = (OSysCacheKey *) tree_entry->entry;

				if (sys_cache_key->common.datoid == key->common.datoid &&
					o_sys_cache_key_cmp(sys_cache, sys_cache->nkeys,
										sys_cache_key, key) == 0)
				{
					memcpy(&sys_cache->last_fast_cache_key,
						   &cur_fast_cache_key,
						   sizeof(OSysCacheHashKey));
					sys_cache->last_fast_cache_entry = tree_entry->entry;
					return sys_cache->last_fast_cache_entry;
				}
			}
		}
	}
	else
		fast_cache_entry->tree_entries = NIL;

	prev_context = MemoryContextSwitchTo(sys_cache->mcxt);
	if (sys_cache->is_toast)
		tree_entry = o_sys_cache_get_from_toast_tree(sys_cache, key);
	else
		tree_entry = o_sys_cache_get_from_tree(sys_cache, nkeys, key);
	if (tree_entry == NULL)
	{
		MemoryContextSwitchTo(prev_context);
		return NULL;
	}
	new_entry = palloc0(sizeof(OSysCacheHashTreeEntry));
	new_entry->sys_cache = sys_cache;
	new_entry->entry = tree_entry;

	fast_cache_entry->tree_entries = lappend(fast_cache_entry->tree_entries,
											 new_entry);

	MemoryContextSwitchTo(prev_context);

	memcpy(&sys_cache->last_fast_cache_key,
		   &cur_fast_cache_key,
		   sizeof(OSysCacheHashKey));
	sys_cache->last_fast_cache_entry = new_entry->entry;
	return sys_cache->last_fast_cache_entry;
}

static TupleFetchCallbackResult
o_sys_cache_get_by_lsn_callback(OTuple tuple, OXid tupOxid,
								OSnapshot *oSnapshot, void *arg,
								bool oxidIsFinished)
{
	OSysCacheToastChunkKey *tuple_key = (OSysCacheToastChunkKey *) tuple.data;
	XLogRecPtr *cur_lsn = (XLogRecPtr *) arg;
	XLogRecPtr	lsn = tuple_key->sys_cache_key.common.lsn;

	/*
	 * The transaction that wrote an entry transactionally has to see it: the
	 * DDL itself, and the recovery replaying that DDL along with the data it
	 * wrote.  Its entries can carry the current position, as WAL of the
	 * transaction is not written out before commit.
	 */
	if (!oxidIsFinished)
	{
		if (tupOxid == get_current_oxid_if_any() && lsn <= *cur_lsn)
			return OTupleFetchMatch;
		return OTupleFetchNext;
	}

	if (lsn < *cur_lsn)
		return OTupleFetchMatch;
	else
		return OTupleFetchNext;
}

static Pointer
o_sys_cache_get_from_toast_tree(OSysCache *sys_cache, OSysCacheKey *key)
{
	Pointer		data;
	Size		dataLength;
	Pointer		result = NULL;
	BTreeDescr *td = get_sys_tree(sys_cache->sys_tree_num);
	OSysCacheToastKeyBound toast_key = {0};

	toast_key.common.chunknum = 0;
	toast_key.key = key;
	toast_key.lsn_cmp = false;

	data = generic_toast_get_any_with_callback(&oSysCacheToastAPI,
											   (Pointer) &toast_key,
											   &dataLength,
											   &o_non_deleted_snapshot,
											   td,
											   o_sys_cache_get_by_lsn_callback,
											   &key->common.lsn);
	if (data == NULL)
		return NULL;
	result = sys_cache->funcs->toast_deserialize_entry(sys_cache->mcxt,
													   data, dataLength);
	pfree(data);

	return result;
}

static Pointer
o_sys_cache_get_from_tree(OSysCache *sys_cache, int nkeys, OSysCacheKey *key)
{
	BTreeDescr *td = get_sys_tree(sys_cache->sys_tree_num);
	BTreeIterator *it;
	OTuple		last_tup;
	OSysCacheBound bound = {.key = key,.nkeys = nkeys};

	it = o_btree_iterator_create(td, (Pointer) &bound, BTreeKeyBound,
								 &o_in_progress_snapshot, ForwardScanDirection);

	O_TUPLE_SET_NULL(last_tup);
	do
	{
		OTuple		tup = o_btree_iterator_fetch(it, NULL,
												 (Pointer) &bound,
												 BTreeKeyBound, true,
												 NULL);
		OSysCacheKey *sys_cache_key;

		if (O_TUPLE_IS_NULL(tup))
			break;

		sys_cache_key = (OSysCacheKey *) tup.data;
		if (sys_cache_key->common.lsn > key->common.lsn)
		{
			pfree(tup.data);
			break;
		}

		if (!O_TUPLE_IS_NULL(last_tup))
			pfree(last_tup.data);
		last_tup = tup;
	} while (true);

	btree_iterator_free(it);

	return last_tup.data;
}

static inline void
o_sys_cache_fill_locktag(LOCKTAG *tag, Oid datoid, Oid classoid,
						 OSysCacheHashKey key_hash, int lockmode)
{
	Assert(lockmode == AccessShareLock || lockmode == AccessExclusiveLock);
	memset(tag, 0, sizeof(LOCKTAG));
	SET_LOCKTAG_OBJECT(*tag, datoid, classoid, key_hash, 0);
	tag->locktag_type = LOCKTAG_USERLOCK;
}

static void
o_sys_cache_lock(OSysCache *sys_cache, OSysCacheKey *key, int lockmode)
{
	LOCKTAG		locktag;
	OSysCacheHashKey key_hash;

	key_hash = compute_hash_value(sys_cache->cc_hashfunc, sys_cache->nkeys,
								  key);

	o_sys_cache_fill_locktag(&locktag, key->common.datoid, sys_cache->cc_indexoid,
							 key_hash, lockmode);

	LockAcquire(&locktag, lockmode, false, false);
}

static void
o_sys_cache_unlock(OSysCache *sys_cache, OSysCacheKey *key, int lockmode)
{
	LOCKTAG		locktag;
	OSysCacheHashKey key_hash;

	key_hash = compute_hash_value(sys_cache->cc_hashfunc, sys_cache->nkeys,
								  key);

	o_sys_cache_fill_locktag(&locktag, key->common.datoid, sys_cache->cc_indexoid,
							 key_hash, lockmode);

	if (!LockRelease(&locktag, lockmode, false))
	{
		StringInfo	str = makeStringInfo();

		o_sys_cache_keys_to_str(str, sys_cache, key);
		elog(ERROR, "Can not release %s catalog cache lock on datoid = %d, "
			 "key = %s", lockmode == AccessShareLock ? "share" : "exclusive",
			 key->common.datoid, str->data);
		pfree(str->data);
		pfree(str);
	}
}

/*
 * Insert the entry on behalf of oxid.  The caller decides whose transaction
 * that is: an autonomous one, or the transaction running the DDL.
 */
static bool
o_sys_cache_insert_entry(OSysCache *sys_cache, Pointer entry, OXid oxid)
{
	bool		inserted;
	BTreeDescr *desc = get_sys_tree(sys_cache->sys_tree_num);

	Assert(desc->undoType != UndoLogNone);

	if (!sys_cache->is_toast)
	{
		OTuple		tup = {0};

		tup.data = entry;
		inserted = o_btree_modify(desc, BTreeOperationInsert,
								  tup, BTreeKeyLeafTuple,
								  NULL, BTreeKeyNone,
								  oxid, COMMITSEQNO_INPROGRESS,
								  RowLockUpdate, NULL,
								  &nullCallbackInfo) ==
			OBTreeModifyResultInserted;
		/* no version is necessary here for system trees other than OTable */
		if (inserted)
			o_wal_insert(desc, tup, REPLICA_IDENTITY_DEFAULT,
						 O_TABLE_INVALID_VERSION);
	}
	else
	{
		Pointer		data;
		int			len;
		OSysCacheToastKeyBound toast_key = {0};

		toast_key.key = (OSysCacheKey *) entry;
		toast_key.common.chunknum = 0;
		toast_key.lsn_cmp = true;
		data = sys_cache->funcs->toast_serialize_entry(entry, &len);
		inserted = generic_toast_insert(&oSysCacheToastAPI,
										(Pointer) &toast_key,
										data, len, oxid,
										COMMITSEQNO_INPROGRESS, desc);
		pfree(data);
	}

	return inserted;
}

static

/* Non-key fields of entry should be filled before call */
bool
o_sys_cache_add(OSysCache *sys_cache, OSysCacheKey *key, Pointer entry,
				bool transactional)
{
	bool		inserted;
	OSysCacheKey *entry_key = (OSysCacheKey *) entry;
	BTreeDescr *desc = get_sys_tree(sys_cache->sys_tree_num);
	int			i;
	bool		allocated = false;
	OTuple		entry_tuple = {.data = entry};
	int			key_len = -1;
	int			entry_len = -1;

	entry_key->common = key->common;
	entry_key->common.dataLength = 0;
	for (i = 0; i < sys_cache->nkeys; i++)
	{
		switch (sys_cache->keytypes[i])
		{
			case NAMEOID:
				{
					Pointer		new_entry;
					int			new_entry_len;

					/*
					 * In the code below we storing fields with Name type at
					 * the end of entry. NAMEOID key fields now only used with
					 * non-toast o_enum_cache
					 */
					Assert(!sys_cache->is_toast);
					if (key_len == -1 && entry_len == -1)
					{
						key_len = o_btree_len(desc, entry_tuple, OTupleKeyLength);
						entry_len = o_btree_len(desc, entry_tuple, OTupleLength);
					}

					new_entry_len = entry_len + sizeof(NameData);
					new_entry = palloc0(new_entry_len);
					memcpy(new_entry, entry, key_len);
					memcpy(new_entry + key_len,
						   NameStr(*DatumGetName(key->keys[i])),
						   sizeof(NameData));
					memcpy(new_entry + key_len + sizeof(NameData),
						   entry + key_len,
						   entry_len - key_len);
					entry_key = (OSysCacheKey *) new_entry;
					entry_key->keys[i] = key_len;
					entry_key->common.dataLength += sizeof(NameData);

					key_len += sizeof(NameData);
					if (allocated)
						pfree(entry);
					entry = new_entry;
					allocated = true;
				}
				break;

			default:
				entry_key->keys[i] = key->keys[i];
				break;
		}
	}

	if (transactional)
	{
		/*
		 * The undo of the transaction removes the entry if it rolls back, in
		 * a backend and in recovery alike.
		 */
		Assert(!is_recovery_process());
		systrees_modify_start();
		inserted = o_sys_cache_insert_entry(sys_cache, entry,
											get_current_oxid());
		systrees_modify_end(true);
	}
	else
	{
		OAutonomousTxState state;

		start_autonomous_transaction(&state);
		PG_TRY();
		{
			inserted = o_sys_cache_insert_entry(sys_cache, entry,
												get_current_oxid());
		}
		PG_CATCH();
		{
			abort_autonomous_transaction(&state);
			PG_RE_THROW();
		}
		PG_END_TRY();
		finish_autonomous_transaction(&state);
	}
	if (allocated)
		pfree(entry);
	return inserted;
}

static OBTreeWaitCallbackAction
o_sys_cache_wait_callback(BTreeDescr *descr,
						  OTuple tup, OTuple *newtup, OXid oxid,
						  OTupleXactInfo xactInfo, UndoLocation location,
						  RowLockMode *lock_mode, BTreeLocationHint *hint,
						  void *arg)
{
	return OBTreeCallbackActionXidWait;
}

static OBTreeModifyCallbackAction
o_sys_cache_update_callback(BTreeDescr *descr,
							OTuple tup, OTuple *newtup, OXid oxid,
							OTupleXactInfo xactInfo, UndoLocation location,
							RowLockMode *lock_mode, BTreeLocationHint *hint,
							void *arg)
{
	return OBTreeCallbackActionUpdate;
}

static OBTreeModifyCallbackAction
o_sys_cache_update_deleted_callback(BTreeDescr *descr,
									OTuple tup, OTuple *newtup, OXid oxid,
									OTupleXactInfo xactInfo,
									BTreeLeafTupleDeletedStatus deleted,
									UndoLocation location,
									RowLockMode *lock_mode, BTreeLocationHint *hint,
									void *arg)
{
	return OBTreeCallbackActionUpdate;
}


static BTreeModifyCallbackInfo callbackInfo =
{
	.waitCallback = o_sys_cache_wait_callback,
	.modifyCallback = o_sys_cache_update_callback,
	.modifyDeletedCallback = o_sys_cache_update_deleted_callback,
	.arg = NULL
};

/*
 * Write the entry of the transaction: its undo puts the previous version back
 * if the transaction rolls back, in a backend and in recovery alike.
 */
static bool
o_sys_cache_update_transactional(OSysCache *sys_cache, Pointer updated_entry)
{
	bool		result;
	OSysCacheKey *sys_cache_key;
	BTreeDescr *desc = get_sys_tree(sys_cache->sys_tree_num);
	OSysCacheBound bound = {.nkeys = sys_cache->nkeys};
	OXid		oxid = get_current_oxid();

	sys_cache_key = (OSysCacheKey *) updated_entry;
	bound.key = sys_cache_key;

	systrees_modify_start();
	if (!sys_cache->is_toast)
	{
		OTuple		tup;

		tup.formatFlags = 0;
		tup.data = updated_entry;

		result = o_btree_modify(desc, BTreeOperationUpdate,
								tup, BTreeKeyLeafTuple,
								(Pointer) &bound, BTreeKeyBound,
								oxid, COMMITSEQNO_INPROGRESS,
								RowLockNoKeyUpdate, NULL,
								&callbackInfo) ==
			OBTreeModifyResultUpdated;

		if (result)
		{
			OTuple		nulltup;

			O_TUPLE_SET_NULL(nulltup);
			Assert(IS_SYS_TREE_OIDS(desc->oids));
			o_wal_update(desc, tup, nulltup, REPLICA_IDENTITY_DEFAULT,
						 O_TABLE_INVALID_VERSION);
		}
	}
	else
	{
		Pointer		data;
		int			len;
		OSysCacheToastKeyBound toast_key = {0};

		toast_key.key = sys_cache_key;
		toast_key.common.chunknum = 0;
		toast_key.lsn_cmp = true;

		data = sys_cache->funcs->toast_serialize_entry(updated_entry, &len);
		result = generic_toast_update(&oSysCacheToastAPI,
									  (Pointer) &toast_key,
									  data, len,
									  oxid,
									  COMMITSEQNO_INPROGRESS,
									  desc);
		pfree(data);
	}
	systrees_modify_end(true);

	return result;
}

static bool
o_sys_cache_update(OSysCache *sys_cache, Pointer updated_entry)
{
	bool		result;
	OSysCacheKey *sys_cache_key;
	BTreeDescr *desc = get_sys_tree(sys_cache->sys_tree_num);
	OSysCacheBound bound = {.nkeys = sys_cache->nkeys};

	sys_cache_key = (OSysCacheKey *) updated_entry;
	bound.key = sys_cache_key;

	if (!sys_cache->is_toast)
	{
		OAutonomousTxState state;
		OTuple		tup;

		tup.formatFlags = 0;
		tup.data = updated_entry;

		start_autonomous_transaction(&state);
		PG_TRY();
		{
			result = o_btree_modify(desc, BTreeOperationUpdate,
									tup, BTreeKeyLeafTuple,
									(Pointer) &bound, BTreeKeyBound,
									get_current_oxid(), COMMITSEQNO_INPROGRESS,
									RowLockNoKeyUpdate, NULL,
									&callbackInfo) ==
				OBTreeModifyResultUpdated;

			if (result)
			{
				OTuple		nulltup;

				O_TUPLE_SET_NULL(nulltup);
				Assert(IS_SYS_TREE_OIDS(desc->oids));

				/*
				 * no version is necessary here for system trees other than
				 * OTable
				 */
				o_wal_update(desc, tup, nulltup, REPLICA_IDENTITY_DEFAULT, O_TABLE_INVALID_VERSION);
			}
		}
		PG_CATCH();
		{
			abort_autonomous_transaction(&state);
			PG_RE_THROW();
		}
		PG_END_TRY();
		finish_autonomous_transaction(&state);
	}
	else
	{
		Pointer		data;
		int			len;
		OSysCacheToastKeyBound toast_key = {0};
		OAutonomousTxState state;

		toast_key.key = sys_cache_key;
		toast_key.common.chunknum = 0;
		toast_key.lsn_cmp = true;

		data = sys_cache->funcs->toast_serialize_entry(updated_entry, &len);

		start_autonomous_transaction(&state);
		PG_TRY();
		{
			result = generic_toast_update(&oSysCacheToastAPI,
										  (Pointer) &toast_key,
										  data, len,
										  get_current_oxid(),
										  COMMITSEQNO_INPROGRESS,
										  desc);
		}
		PG_CATCH();
		{
			abort_autonomous_transaction(&state);
			PG_RE_THROW();
		}
		PG_END_TRY();
		finish_autonomous_transaction(&state);
	}
	return result;
}

/*
 * Keys o_sys_cache_refresh_transactional() handled in the current
 * transaction, identified by its top-level xid.  The list is dropped
 * lazily, once another transaction looks at it.
 */
typedef struct
{
	OSysCache  *sys_cache;
	OSysCacheHashKey hash;
} RefreshedKey;

static TransactionId refreshed_keys_xid = InvalidTransactionId;
static List *refreshed_keys = NIL;

void
o_sys_cache_add_if_needed(OSysCache *sys_cache, OSysCacheKey *key, Pointer arg,
						  bool transactional)
{
	Pointer		entry = NULL;
	bool		inserted PG_USED_FOR_ASSERTS_ONLY;

	/*
	 * Promote to transactional if o_sys_cache_refresh_transactional() touched
	 * this key earlier in the transaction.  A hash collision only adds
	 * unnecessary transactional overhead.
	 */
	if (!transactional && refreshed_keys != NIL &&
		TransactionIdEquals(refreshed_keys_xid, GetTopTransactionIdIfAny()))
	{
		OSysCacheHashKey hash;
		ListCell   *lc;

		hash = compute_hash_value(sys_cache->cc_hashfunc,
								  sys_cache->nkeys, key);
		foreach(lc, refreshed_keys)
		{
			RefreshedKey *refreshed = (RefreshedKey *) lfirst(lc);

			if (refreshed->sys_cache == sys_cache &&
				refreshed->hash == hash)
			{
				transactional = true;
				break;
			}
		}
	}

	o_sys_cache_lock(sys_cache, key, AccessExclusiveLock);

	entry = o_sys_cache_search(sys_cache, sys_cache->nkeys, key);

	if (entry != NULL)
	{
		OSysCacheKey *sys_cache_key = (OSysCacheKey *) entry;

		if (!sys_cache_key->common.deleted)
		{
			o_sys_cache_unlock(sys_cache, key, AccessExclusiveLock);
			return;
		}

		/*
		 * Refresh data and re-activate the soft-deleted entry.  This happens
		 * when delete_all + add_all re-encounters an entry whose key still
		 * exists (e.g. RENAME VALUE followed by ADD VALUE reusing the old
		 * label).
		 */
		sys_cache->funcs->fill_entry(&entry, key, arg);
		sys_cache_key = (OSysCacheKey *) entry;
		sys_cache_key->common.deleted = false;
		if (transactional)
			o_sys_cache_update_transactional(sys_cache, entry);
		else
			o_sys_cache_update(sys_cache, entry);
		o_sys_cache_unlock(sys_cache, key, AccessExclusiveLock);
		return;
	}

	sys_cache->funcs->fill_entry(&entry, key, arg);

	Assert(entry);

	/*
	 * All done, now try to insert into B-tree.
	 */
	inserted = o_sys_cache_add(sys_cache, key, entry, transactional);
	Assert(inserted);
	o_sys_cache_unlock(sys_cache, key, AccessExclusiveLock);
	sys_cache->funcs->free_entry(entry);
}

void
o_sys_cache_update_if_needed(OSysCache *sys_cache, OSysCacheKey *key,
							 Pointer arg)
{
	Pointer		entry = NULL;
	OSysCacheKey *sys_cache_key;
	bool		updated PG_USED_FOR_ASSERTS_ONLY;

	o_sys_cache_lock(sys_cache, key, AccessExclusiveLock);

	o_sys_cache_set_datoid_lsn(&key->common.lsn, NULL);
	entry = o_sys_cache_search(sys_cache, sys_cache->nkeys, key);
	if (entry == NULL)
	{
		/* it's not exist in B-tree */
		o_sys_cache_unlock(sys_cache, key, AccessExclusiveLock);
		return;
	}

	sys_cache_key = (OSysCacheKey *) entry;
	sys_cache->funcs->fill_entry(&entry, sys_cache_key, arg);

	updated = o_sys_cache_update(sys_cache, entry);
	Assert(updated);
	o_sys_cache_unlock(sys_cache, key, AccessExclusiveLock);
}

/*
 * Bring the entry in line with a definition the current transaction changes.
 * The transaction writes it itself, so a rollback puts the previous entry
 * back rather than leaving the cache describing an object that never
 * committed.
 *
 * A missing entry is not added here: the object may never be cached at all.
 * But whatever caches it later in this transaction does it from the
 * uncommitted catalog, so such an add is made transactional too, see
 * o_sys_cache_add_if_needed().
 *
 * The lock on the key is kept until the end of the transaction.  Others do
 * not see the uncommitted entry, so they would otherwise add their own one
 * next to it.
 */
void
o_sys_cache_refresh_transactional(OSysCache *sys_cache, OSysCacheKey *key,
								  Pointer arg)
{
	Pointer		entry = NULL;

	Assert(!is_recovery_process());

	o_sys_cache_lock(sys_cache, key, AccessExclusiveLock);

	/* Remember the key so a later add_if_needed makes it transactional. */
	{
		TransactionId xid = GetTopTransactionId();
		RefreshedKey *refreshed;
		MemoryContext prev_context;

		if (refreshed_keys_xid != xid)
		{
			list_free_deep(refreshed_keys);
			refreshed_keys = NIL;
			refreshed_keys_xid = xid;
		}

		prev_context = MemoryContextSwitchTo(TopMemoryContext);
		refreshed = palloc(sizeof(RefreshedKey));
		refreshed->sys_cache = sys_cache;
		refreshed->hash = compute_hash_value(sys_cache->cc_hashfunc,
											 sys_cache->nkeys, key);
		refreshed_keys = lappend(refreshed_keys, refreshed);
		MemoryContextSwitchTo(prev_context);
	}

	o_sys_cache_set_datoid_lsn(&key->common.lsn, NULL);
	entry = o_sys_cache_search(sys_cache, sys_cache->nkeys, key);
	if (entry != NULL)
	{
		bool		updated PG_USED_FOR_ASSERTS_ONLY;

		sys_cache->funcs->fill_entry(&entry, (OSysCacheKey *) entry, arg);
		((OSysCacheKey *) entry)->common.deleted = false;
		updated = o_sys_cache_update_transactional(sys_cache, entry);
		Assert(updated);
	}
}

/*
 * Set the deleted flag of an entry straight on the page it lives on.
 *
 * update_deleted_value() would normally write the entry back through
 * o_btree_modify(), which needs a transaction of its own -- and the startup
 * process, which is the one rolling back a transaction a checkpoint caught
 * in progress, has none.  It does not need one either: the flag is not part
 * of the key (o_sys_cache_cmp() never looks at it), so the entry does not
 * move, and it is a bool at a fixed offset, so nothing on the page changes
 * size.  Flipping it in place needs no undo record and no WAL: replaying the
 * same undo record after another crash sets it to the same value again.
 *
 * Returns false when the entry is not in the tree, which the caller has to
 * be ready for -- it may have been cleaned up by LSN in the meantime.
 */
static bool
set_deleted_in_place(OSysCache *sys_cache, Pointer entry, bool new_value)
{
	BTreeDescr *desc = get_sys_tree(sys_cache->sys_tree_num);
	OBTreeFindPageContext context;
	OBtreePageFindItem *item;
	OSysCacheToastKeyBound toast_key = {0};
	OTuple		keyTuple;
	OTuple		pageTuple;
	BTreeKeyType keyType;
	Pointer		flag;
	Page		p;

	Assert(is_recovery_process());

	if (!sys_cache->is_toast)
	{
		/*
		 * The entry is the leaf tuple itself, so use it as the key: unlike a
		 * bound, that pins the version by lsn as well.
		 */
		keyTuple.formatFlags = 0;
		keyTuple.data = entry;
		keyType = BTreeKeyLeafTuple;
	}
	else
	{
		/* The flag is at the head of the entry, hence in its first chunk */
		toast_key.common.chunknum = 0;
		toast_key.key = (OSysCacheKey *) entry;
		toast_key.lsn_cmp = true;
		keyTuple.formatFlags = 0;
		keyTuple.data = (Pointer) &toast_key;
		keyType = BTreeKeyBound;
	}

	init_page_find_context(&context, desc, COMMITSEQNO_INPROGRESS,
						   BTREE_PAGE_FIND_MODIFY);
	if (find_page(&context, keyType == BTreeKeyBound ?
				  (Pointer) &toast_key : (Pointer) &keyTuple,
				  keyType, 0) != OFindPageResultSuccess)
		return false;

	item = &context.items[context.index];
	p = O_GET_IN_MEMORY_PAGE(item->blkno);

	if (!BTREE_PAGE_LOCATOR_IS_VALID(p, &item->locator))
	{
		unlock_page(item->blkno);
		return false;
	}

	BTREE_PAGE_READ_TUPLE(pageTuple, p, &item->locator);

	/* find_page() lands on the first item at or after the key */
	if (o_btree_cmp(desc, &pageTuple, BTreeKeyLeafTuple,
					keyType == BTreeKeyBound ?
					(Pointer) &toast_key : (Pointer) &keyTuple,
					keyType) != 0)
	{
		unlock_page(item->blkno);
		return false;
	}

	if (!sys_cache->is_toast)
		flag = pageTuple.data;
	else
		flag = oSysCacheToastGetTupleData(pageTuple, desc);

	flag += offsetof(OSysCacheKeyCommon, deleted);

	START_CRIT_SECTION();
	page_block_reads(item->blkno);
	*(bool *) flag = new_value;

	if (sys_cache->is_toast)
	{
		Pointer		chunk_flag;

		chunk_flag = pageTuple.data +
			offsetof(OSysCacheToastChunkKey, sys_cache_key) +
			offsetof(OSysCacheKeyCommon, deleted);
		*(bool *) chunk_flag = new_value;
	}

	MARK_DIRTY(desc, item->blkno);
	END_CRIT_SECTION();

	unlock_page(item->blkno);

	return true;
}

static bool
update_deleted_value(OSysCache *sys_cache, OSysCacheKey *key, bool new_value,
					 bool transactional)
{
	Pointer		entry;
	OSysCacheKey *sys_cache_key;

	/* all callers guarantee non-NULL; assert for static analysis */
	Assert(sys_cache);
	Assert(!transactional || !is_recovery_process());

	o_sys_cache_set_datoid_lsn(&key->common.lsn, NULL);
	entry = o_sys_cache_search(sys_cache, sys_cache->nkeys, key);
	if (entry == NULL)
		return false;
	sys_cache_key = (OSysCacheKey *) entry;
	sys_cache_key->common.deleted = new_value;

	if (is_recovery_process())
		return set_deleted_in_place(sys_cache, entry, new_value);

	if (transactional)
		return o_sys_cache_update_transactional(sys_cache, entry);

	return o_sys_cache_update(sys_cache, entry);
}

typedef struct
{
	UndoStackItem header;
	int			sys_tree_num;
	OSysCacheKey4 key;
} SysCacheDeleteUndoStackItem;

static void
o_add_undo_sys_cache_delete(OSysCache *sys_cache, OSysCacheKey *key)
{
	UndoLocation location;
	SysCacheDeleteUndoStackItem *item;
	LocationIndex additional_size = 0;
	LocationIndex size;
	int			i;
	int			additional_offset = sizeof(OSysCacheKey4);

	for (i = 0; i < sys_cache->nkeys; i++)
	{
		if (sys_cache->keytypes[i] == NAMEOID)
			additional_size += sizeof(NameData);
	}
	size = sizeof(SysCacheDeleteUndoStackItem) + additional_size;
	item = (SysCacheDeleteUndoStackItem *) get_undo_record_unreserved(UndoLogSystem,
																	  &location,
																	  MAXALIGN(size));
	item->header.itemSize = size;
	item->header.type = SysCacheDeleteUndoItemType;
	item->header.indexType = oIndexPrimary;
	item->sys_tree_num = sys_cache->sys_tree_num;
	item->key.common = key->common;

	for (i = 0; i < sys_cache->nkeys; i++)
	{
		switch (sys_cache->keytypes[i])
		{
			case NAMEOID:
				{
					Assert(!sys_cache->is_toast);

					item->key.keys[i] = additional_offset;
					memcpy(((Pointer) &item->key) + additional_offset,
						   NameStr(*DatumGetName(key->keys[i])),
						   sizeof(NameData));
					additional_offset += sizeof(NameData);
					item->key.common.dataLength += additional_offset;
				}
				break;

			default:
				item->key.keys[i] = key->keys[i];
				break;
		}
	}

	oxid_needs_wal_flush = true;
	add_new_undo_stack_item(UndoLogSystem, location);
	release_undo_size(UndoLogSystem);
}

void
o_sys_cache_delete_callback(UndoLogType undoType, UndoLocation location,
							UndoStackItem *baseItem, OXid oxid,
							OUndoCallbackStage stage, bool changeCountsValid)
{
	SysCacheDeleteUndoStackItem *item = (SysCacheDeleteUndoStackItem *) baseItem;
	OSysCache  *sys_cache = get_o_sys_cache(item->sys_tree_num);

	if (sys_cache == NULL)
		elog(is_recovery_in_progress() ? PANIC : FATAL,
			 "no sys cache for sys tree %d", item->sys_tree_num);

	if (!update_deleted_value(sys_cache, (OSysCacheKey *) &item->key, false,
							  false))
		return;
}

/*
 * Mark the entry deleted as a change of the current transaction.
 *
 * The flag is what o_sys_cache_delete_by_lsn() removes entries by, and it
 * only removes them once the transaction that set the flag is finished for
 * everybody.  A transaction that rolls back takes the flag back with its own
 * undo, so there is no undo item of ours to run and nothing a checkpoint in
 * between can remove too early.
 */
bool
o_sys_cache_delete(OSysCache *sys_cache, OSysCacheKey *key)
{
	return update_deleted_value(sys_cache, key, true, true);
}

/*
 * Mark the entry deleted in an autonomous transaction, the way
 * o_sys_cache_delete() did before it became transactional: the flag is
 * committed at once, and the undo item takes it back if the current
 * transaction rolls back.
 *
 * For a caller outside DDL, which should not take an oxid and the sys trees
 * lock just to replace a cache entry.  A checkpoint may remove the entry
 * before that rollback, which is harmless for a caller that adds a new
 * version of the entry right away.
 */
bool
o_sys_cache_delete_autonomous(OSysCache *sys_cache, OSysCacheKey *key)
{
	bool		res;

	res = update_deleted_value(sys_cache, key, true, false);

	if (res)
		o_add_undo_sys_cache_delete(sys_cache, key);
	return res;
}

static void
o_sys_cache_delete_by_lsn(OSysCache *sys_cache, XLogRecPtr lsn)
{
	BTreeIterator *it;
	BTreeDescr *td = get_sys_tree(sys_cache->sys_tree_num);

	it = o_btree_iterator_create(td, NULL, BTreeKeyNone,
								 &o_non_deleted_snapshot,
								 ForwardScanDirection);

	do
	{
		bool		end;
		BTreeLocationHint hint;
		BTreeLeafTuphdr *tupHdr;
		OTuple		tup = btree_iterate_all(it, NULL, BTreeKeyNone,
											false, &end, &hint, &tupHdr);
		OSysCacheKey *sys_cache_key;
		OTuple		key_tup;

		if (O_TUPLE_IS_NULL(tup))
		{
			if (end)
				break;
			else
				continue;
		}

		/* Already removed */
		if (tupHdr->deleted != BTreeLeafTupleNonDeleted)
			continue;

		/*
		 * The deleted flag is set by the transaction that drops the object,
		 * and its rollback clears it again.  Only remove the entry once that
		 * transaction is finished for everybody: an aborted one has put the
		 * previous version back on the page by then, so a deleted flag on the
		 * page is a committed one.  A lock-only header names a locker, not
		 * the writer of the flag, so leave such an entry for later.
		 */
		if (XACT_INFO_IS_LOCK_ONLY(tupHdr->xactInfo) ||
			!XACT_INFO_FINISHED_FOR_EVERYBODY(tupHdr->xactInfo))
			continue;

		if (sys_cache->is_toast)
		{
			OSysCacheToastChunkKey *chunk_key;

			chunk_key = (OSysCacheToastChunkKey *) tup.data;
			if (chunk_key->common.chunknum != 0)
				continue;
			sys_cache_key = &chunk_key->sys_cache_key;
		}
		else
			sys_cache_key = (OSysCacheKey *) tup.data;
		key_tup.formatFlags = 0;
		key_tup.data = (Pointer) sys_cache_key;

		if (sys_cache_key->common.lsn < lsn && sys_cache_key->common.deleted)
		{
			bool		result PG_USED_FOR_ASSERTS_ONLY;

			if (!sys_cache->is_toast)
			{
				result = o_btree_autonomous_delete(td, key_tup,
												   BTreeKeyNonLeafKey, &hint);
			}
			else
			{
				OSysCacheToastKeyBound toast_key = {0};
				OAutonomousTxState state;

				toast_key.key = sys_cache_key;
				toast_key.common.chunknum = 0;
				toast_key.lsn_cmp = true;

				start_autonomous_transaction(&state);
				PG_TRY();
				{
					result = generic_toast_delete(&oSysCacheToastAPI,
												  (Pointer) &toast_key,
												  get_current_oxid(),
												  COMMITSEQNO_NON_DELETED,
												  td);
				}
				PG_CATCH();
				{
					abort_autonomous_transaction(&state);
					PG_RE_THROW();
				}
				PG_END_TRY();
				finish_autonomous_transaction(&state);
			}

			Assert(result);
		}
	} while (true);

	btree_iterator_free(it);
}

void
o_sys_caches_delete_by_lsn(XLogRecPtr checkPointRedo)
{
	HASH_SEQ_STATUS hash_seq;
	OCacheIdMapEntry *entry;

	hash_seq_init(&hash_seq, sys_caches);
	while ((entry = (OCacheIdMapEntry *) hash_seq_search(&hash_seq)) != NULL)
	{
		OSysCache  *sys_cache = entry->sys_cache;

		o_sys_cache_delete_by_lsn(sys_cache, checkPointRedo);
	}
}

static OSysCacheKey *
copy_sys_cache_key(OSysCache *sys_cache, OSysCacheKey *key)
{
	Size		key_len;
	OSysCacheKey *copy;

	key_len = offsetof(OSysCacheKey, keys) +
		sizeof(Datum) * sys_cache->nkeys + key->common.dataLength;
	copy = palloc(key_len);
	memcpy(copy, key, key_len);
	return copy;
}

static void
o_sys_cache_delete_datoid(OSysCache *sys_cache, Oid datoid)
{
	BTreeDescr *td = get_sys_tree(sys_cache->sys_tree_num);
	BTreeIterator *it;
	OSysCacheKey *pending = NULL;

	it = o_btree_iterator_create(td, NULL, BTreeKeyNone,
								 &o_in_progress_snapshot, ForwardScanDirection);
	do
	{
		bool		end;
		OTuple		tup;
		OSysCacheKey *key;

		tup = btree_iterate_raw(it, NULL, BTreeKeyNone, false, &end, NULL);
		if (O_TUPLE_IS_NULL(tup))
		{
			if (end)
				break;
			continue;
		}

		if (sys_cache->is_toast)
		{
			OSysCacheToastChunkKey *chunk_key;

			chunk_key = (OSysCacheToastChunkKey *) tup.data;
			if (chunk_key->common.chunknum != 0)
				continue;
			key = &chunk_key->sys_cache_key;
		}
		else
			key = (OSysCacheKey *) tup.data;

		if (key->common.datoid != datoid)
			continue;

		if (pending != NULL &&
			o_sys_cache_key_cmp(sys_cache, sys_cache->nkeys,
							pending, key) != 0)
		{
			if (!pending->common.deleted)
				(void) o_sys_cache_delete(sys_cache, pending);
			pfree(pending);
			pending = NULL;
		}

		if (pending != NULL)
			pfree(pending);
		pending = copy_sys_cache_key(sys_cache, key);
	} while (true);

	if (pending != NULL)
	{
		if (!pending->common.deleted)
			(void) o_sys_cache_delete(sys_cache, pending);
		pfree(pending);
	}
	btree_iterator_free(it);
}

void
o_sys_caches_delete_datoid(Oid datoid)
{
	HASH_SEQ_STATUS hash_seq;
	OCacheIdMapEntry *entry;

	hash_seq_init(&hash_seq, sys_caches);
	while ((entry = (OCacheIdMapEntry *) hash_seq_search(&hash_seq)) != NULL)
		o_sys_cache_delete_datoid(entry->sys_cache, datoid);
}


static BTreeDescr *
oSysCacheToastGetBTreeDesc(void *arg)
{
	BTreeDescr *desc = (BTreeDescr *) arg;

	return desc;
}

static uint32
oSysCacheToastGetMaxChunkSize(void *key, void *arg)
{
	BTreeDescr *desc = (BTreeDescr *) arg;
	uint32		chunk_key_len;
	uint32		max_chunk_size;
	OTuple		tup = {0};

	chunk_key_len = o_btree_len(desc, tup, OKeyLength);

	max_chunk_size = MAXALIGN_DOWN((O_BTREE_MAX_TUPLE_SIZE * 3 -
									MAXALIGN(chunk_key_len)) /
								   3) -
		(chunk_key_len + sizeof(OSysCacheToastChunkCommon));

	return max_chunk_size;
}

static void
oSysCacheToastUpdateKey(void *key, uint32 chunknum, void *arg)
{
	OSysCacheToastKeyBound *ckey = (OSysCacheToastKeyBound *) key;

	ckey->common.chunknum = chunknum;
}

static inline int
nkeys_for_desc(BTreeDescr *desc)
{
	OTuple		tup = {0};
	int			key_len;
	bool		toast = desc->ops->cmp == o_sys_cache_toast_cmp;
	int			nkeys;

	if (toast)
	{
		int			chunk_key_len;

		chunk_key_len = o_btree_len(desc, tup, OKeyLength);
		key_len = chunk_key_len -
			offsetof(OSysCacheToastChunkKey, sys_cache_key);
	}
	else
	{
		key_len = o_btree_len(desc, tup, OKeyLength);
	}
	nkeys = (key_len - offsetof(OSysCacheKey, keys)) / sizeof(Datum);

	return nkeys;
}

static void *
oSysCacheToastGetNextKey(void *key, void *arg)
{
	BTreeDescr *desc = (BTreeDescr *) arg;
	OSysCacheToastKeyBound *ckey = (OSysCacheToastKeyBound *) key;
	static OSysCacheKey4 nextKey = {0};
	static OSysCacheToastKeyBound nextKeyBound = {.key =
	(OSysCacheKey *) &nextKey};
	int			nkeys;
	int			key_len;

	nkeys = nkeys_for_desc(desc);

	key_len = offsetof(OSysCacheKey, keys) + sizeof(Datum) * nkeys;

	nextKeyBound.common.chunknum = 0;
	memcpy(nextKeyBound.key, ckey->key, key_len);
	nextKeyBound.key->keys[nkeys - 1]++;

	return (Pointer) &nextKeyBound;
}

static OTuple
oSysCacheToastCreateTuple(void *key, Pointer data, uint32 offset, uint32 chunknum,
						  int length, void *arg)
{
	OSysCacheToastKeyBound *bound = (OSysCacheToastKeyBound *) key;
	Pointer		chunk;
	OTuple		result;
	OTuple		tup = {0};
	BTreeDescr *desc = (BTreeDescr *) arg;
	int			key_len;
	int			chunk_key_len;
	OSysCacheToastChunkKey *chunk_key;
	OSysCacheToastChunkCommon *common;

	bound->common.chunknum = chunknum;

	chunk_key_len = o_btree_len(desc, tup, OKeyLength);
	key_len = chunk_key_len - offsetof(OSysCacheToastChunkKey, sys_cache_key);

	chunk = palloc0(chunk_key_len + sizeof(OSysCacheToastChunkCommon) +
					length);

	common = (OSysCacheToastChunkCommon *) (chunk + chunk_key_len);
	common->dataLength = length;
	chunk_key = (OSysCacheToastChunkKey *) chunk;
	chunk_key->common = bound->common;
	memcpy(&chunk_key->sys_cache_key, bound->key, key_len);
	memcpy(chunk + chunk_key_len + sizeof(OSysCacheToastChunkCommon),
		   data + offset, length);

	result.data = (Pointer) chunk;
	result.formatFlags = 0;

	return result;
}

static OTuple
oSysCacheToastCreateKey(void *key, uint32 chunknum, void *arg)
{
	OSysCacheToastChunkKey *ckey = (OSysCacheToastChunkKey *) key;
	OSysCacheToastChunkKey *ckey_copy;
	OTuple		result;

	ckey_copy = (OSysCacheToastChunkKey *) palloc(sizeof(OSysCacheToastChunkKey));
	*ckey_copy = *ckey;

	result.data = (Pointer) ckey_copy;
	result.formatFlags = 0;

	return result;
}

static Pointer
oSysCacheToastGetTupleData(OTuple tuple, void *arg)
{
	BTreeDescr *desc = (BTreeDescr *) arg;
	int			chunk_key_len;
	OTuple		tup = {0};
	Pointer		chunk = tuple.data;

	chunk_key_len = o_btree_len(desc, tup, OKeyLength);

	return chunk + chunk_key_len + sizeof(OSysCacheToastChunkCommon);
}

static uint32
oSysCacheToastGetTupleChunknum(OTuple tuple, void *arg)
{
	Pointer		chunk = tuple.data;
	OSysCacheToastChunkKey *chunk_key;

	chunk_key = (OSysCacheToastChunkKey *) chunk;

	return chunk_key->common.chunknum;
}

static uint32
oSysCacheToastGetTupleDataSize(OTuple tuple, void *arg)
{
	Pointer		chunk = tuple.data;
	OSysCacheToastChunkCommon *common;
	BTreeDescr *desc = (BTreeDescr *) arg;
	int			chunk_key_len;
	OTuple		tup = {0};

	chunk_key_len = o_btree_len(desc, tup, OKeyLength);

	common = (OSysCacheToastChunkCommon *) (chunk + chunk_key_len);

	return common->dataLength;
}

static void
o_cache_type_opclasses(Oid datoid, Oid typoid,
					   Oid btree_opclass, Oid hash_opclass,
					   XLogRecPtr insert_lsn,
					   List **processed)
{
	if (!OidIsValid(btree_opclass))
		btree_opclass = GetDefaultOpClass(typoid, BTREE_AM_OID);
	if (OidIsValid(btree_opclass))
	{
		XLogRecPtr	sys_lsn;
		Oid			sys_datoid;
		Oid			btree_opf;
		Oid			btree_opintype;
		Oid			ssupOid;
		Oid			cmpOid;

		btree_opf = get_opclass_family(btree_opclass);
		btree_opintype = get_opclass_input_type(btree_opclass);

		o_sys_cache_set_datoid_lsn(&sys_lsn, &sys_datoid);
		o_class_cache_add_if_needed(sys_datoid, OperatorClassRelationId, sys_lsn,
									NULL);
		ssupOid = get_opfamily_proc(btree_opf, btree_opintype, btree_opintype,
									BTSORTSUPPORT_PROC);
		if (OidIsValid(ssupOid))
			o_proc_cache_validate_add(datoid, ssupOid, InvalidOid, "sort", "field",
									  processed);
		cmpOid = get_opfamily_proc(btree_opf, btree_opintype, btree_opintype,
								   BTORDER_PROC);
		o_proc_cache_validate_add(datoid, cmpOid, InvalidOid, "comparison",
								  "field", processed);
		o_opclass_cache_add_if_needed(datoid, btree_opclass, insert_lsn, NULL);
		o_class_cache_add_if_needed(sys_datoid, AccessMethodProcedureRelationId,
									sys_lsn, NULL);
		o_amproc_cache_add_if_needed(datoid, btree_opf, btree_opintype,
									 btree_opintype, BTORDER_PROC, insert_lsn,
									 NULL);
		o_class_cache_add_if_needed(sys_datoid, AccessMethodOperatorRelationId,
									sys_lsn, NULL);

		if (get_opfamily_member(btree_opf, btree_opintype, btree_opintype,
								BTLessStrategyNumber))
			o_amop_strat_cache_add_if_needed(datoid, btree_opf, btree_opintype,
											 btree_opintype, BTLessStrategyNumber,
											 insert_lsn, NULL);
		if (get_opfamily_member(btree_opf, btree_opintype, btree_opintype,
								BTLessEqualStrategyNumber))
			o_amop_strat_cache_add_if_needed(datoid, btree_opf, btree_opintype,
											 btree_opintype,
											 BTLessEqualStrategyNumber, insert_lsn,
											 NULL);
		if (get_opfamily_member(btree_opf, btree_opintype, btree_opintype,
								BTEqualStrategyNumber))
			o_amop_strat_cache_add_if_needed(datoid, btree_opf, btree_opintype,
											 btree_opintype, BTEqualStrategyNumber,
											 insert_lsn, NULL);
	}
	if (!OidIsValid(hash_opclass))
		hash_opclass = GetDefaultOpClass(typoid, HASH_AM_OID);
	if (OidIsValid(hash_opclass))
	{
		XLogRecPtr	sys_lsn;
		Oid			sys_datoid;
		Oid			hash_opf;
		Oid			hash_opintype;
		Oid			hash_extended_proc = InvalidOid;

		hash_opf = get_opclass_family(hash_opclass);
		hash_opintype = get_opclass_input_type(hash_opclass);

		o_sys_cache_set_datoid_lsn(&sys_lsn, &sys_datoid);
		o_class_cache_add_if_needed(sys_datoid, OperatorClassRelationId, sys_lsn,
									NULL);
		o_opclass_cache_add_if_needed(datoid, hash_opclass, insert_lsn, NULL);
		o_class_cache_add_if_needed(sys_datoid,
									AccessMethodProcedureRelationId, sys_lsn,
									NULL);
		o_amproc_cache_add_if_needed(datoid, hash_opf, hash_opintype,
									 hash_opintype, HASHSTANDARD_PROC,
									 insert_lsn, NULL);
		hash_extended_proc = get_opfamily_proc(hash_opf,
											   hash_opintype,
											   hash_opintype,
											   HASHEXTENDED_PROC);
		if (OidIsValid(hash_extended_proc))
			o_amproc_cache_add_if_needed(datoid, hash_opf, hash_opintype,
										 hash_opintype, HASHEXTENDED_PROC,
										 insert_lsn, NULL);

		o_class_cache_add_if_needed(sys_datoid, AccessMethodOperatorRelationId,
									sys_lsn, NULL);
		o_amop_strat_cache_add_if_needed(datoid, hash_opf, hash_opintype,
										 hash_opintype, HTEqualStrategyNumber,
										 insert_lsn, NULL);
	}
}

void
o_cache_type(Oid datoid, Oid typoid, Oid opclass, XLogRecPtr insert_lsn)
{
	List	   *processed = NIL;

	o_cache_type_safe(datoid, typoid, opclass, insert_lsn, &processed);
	list_free_deep(processed);
}

void
o_cache_type_safe(Oid datoid, Oid typoid, Oid opclass, XLogRecPtr insert_lsn,
				  List **processed)
{
	Form_pg_type typeform;
	HeapTuple	tuple = NULL;
	List	   *oids;
	MemoryContext oldcxt;

	if (!OidIsValid(opclass))
		opclass = GetDefaultOpClass(typoid, BTREE_AM_OID);

	oldcxt = MemoryContextSwitchTo(CurTransactionContext);
	/* cppcheck-suppress unknownEvaluationOrder */
	oids = list_make2_oid(typoid, opclass);
	Assert(processed);
	if (*processed && list_member(*processed, oids))
	{
		MemoryContextSwitchTo(oldcxt);
		return;
	}
	else
	{
		(*processed) = lappend(*processed, oids);
	}
	MemoryContextSwitchTo(oldcxt);

	tuple = SearchSysCache1(TYPEOID, ObjectIdGetDatum(typoid));
	Assert(tuple);
	typeform = (Form_pg_type) GETSTRUCT(tuple);

	o_type_cache_add_if_needed(datoid, typoid, insert_lsn, NULL);
	o_cache_type_opclasses(datoid, typoid, opclass, InvalidOid, insert_lsn,
						   processed);
	switch (typeform->typtype)
	{
		case TYPTYPE_COMPOSITE:
			if (typeform->typtypmod == -1)
			{
				int			i;
				Relation	rel;

				o_class_cache_add_if_needed(datoid, typeform->typrelid, insert_lsn,
											NULL);
				rel = relation_open(typeform->typrelid, AccessShareLock);
				for (i = 0; i < rel->rd_att->natts; i++)
				{
					Form_pg_attribute typcache_attr;

					typcache_attr = TupleDescAttr(rel->rd_att, i);
					if (!typcache_attr->attisdropped)
						o_cache_type_safe(datoid, typcache_attr->atttypid,
										  InvalidOid, insert_lsn,
										  processed);
				}
				relation_close(rel, AccessShareLock);
			}
			break;
		case TYPTYPE_RANGE:
			{
				HeapTuple	rangetup;
				Form_pg_range rangeform;
				XLogRecPtr	sys_lsn;
				Oid			sys_datoid;

				o_sys_cache_set_datoid_lsn(&sys_lsn, &sys_datoid);
				o_class_cache_add_if_needed(sys_datoid, RangeRelationId,
											sys_lsn, NULL);
				o_range_cache_add_if_needed(datoid, typoid, insert_lsn,
											NULL);
				rangetup = SearchSysCache1(RANGETYPE, ObjectIdGetDatum(typoid));
				if (!HeapTupleIsValid(rangetup))
					elog(ERROR, "cache lookup failed for range (%u)", typoid);
				rangeform = (Form_pg_range) GETSTRUCT(rangetup);
				o_cache_type_safe(datoid, rangeform->rngsubtype,
								  rangeform->rngsubopc, insert_lsn, processed);
				if (OidIsValid(rangeform->rngcollation))
					o_collation_cache_add_if_needed(datoid,
													rangeform->rngcollation,
													insert_lsn,
													NULL);
				ReleaseSysCache(rangetup);
			}
			break;
		case TYPTYPE_MULTIRANGE:
			{
				XLogRecPtr	sys_lsn;
				Oid			sys_datoid;
				HeapTuple	multirangetup;
				Form_pg_range multirangeform;

				multirangetup = SearchSysCache1(RANGEMULTIRANGE,
												ObjectIdGetDatum(typoid));
				if (!HeapTupleIsValid(multirangetup))
					elog(ERROR, "cache lookup failed for multirange (%u)", typoid);
				multirangeform = (Form_pg_range) GETSTRUCT(multirangetup);
				o_sys_cache_set_datoid_lsn(&sys_lsn, &sys_datoid);
				o_class_cache_add_if_needed(sys_datoid, RangeRelationId, sys_lsn,
											NULL);
				o_multirange_cache_add_if_needed(datoid, typoid, insert_lsn, NULL);
				o_cache_type_safe(datoid, multirangeform->rngtypid,
								  multirangeform->rngsubopc, insert_lsn,
								  processed);
				ReleaseSysCache(multirangetup);
			}
			break;
		case TYPTYPE_ENUM:
			{
				XLogRecPtr	sys_lsn;
				Oid			sys_datoid;

				o_sys_cache_set_datoid_lsn(&sys_lsn, &sys_datoid);
				o_class_cache_add_if_needed(sys_datoid, EnumRelationId, sys_lsn,
											NULL);
				o_enum_cache_add_all(datoid, typoid, insert_lsn, false);
			}
			break;
		case TYPTYPE_DOMAIN:
			o_cache_type_safe(datoid, typeform->typbasetype, InvalidOid,
							  insert_lsn, processed);
			break;
		default:
			if (typeform->typcategory == TYPCATEGORY_ARRAY)
			{
				o_cache_type_safe(datoid, typeform->typelem, InvalidOid,
								  insert_lsn, processed);
			}
			break;
	}
	if (tuple != NULL)
		ReleaseSysCache(tuple);
}

/*
 * Find a hash function for the type given its btree opclass.  Looks up the
 * equality operator of the btree opclass, then searches for a hash opclass
 * that uses the same equality operator, and returns the hash procedure from
 * that hash opclass.  Returns InvalidOid if no matching hash procedure exists.
 */
Oid
o_get_hash_proc_by_btree_opclass(Oid btreeOpclass)
{
	Oid			btreeOpfamily;
	Oid			inputType;
	Oid			equalOp;
	RegProcedure result;

	btreeOpfamily = get_opclass_family(btreeOpclass);
	inputType = get_opclass_input_type(btreeOpclass);
	Assert(OidIsValid(btreeOpfamily));
	equalOp = get_opfamily_member(btreeOpfamily, inputType, inputType, BTEqualStrategyNumber);
	if (!OidIsValid(equalOp))
		return InvalidOid;

	if (get_op_hash_functions(equalOp, &result, NULL))
		return result;
	else
		return InvalidOid;
}

bool
custom_type_try_add_hash_fn_if_needed(Oid typoid, Oid opclass, List **processed)
{
	bool		hashable = true;
	Form_pg_type typeform;
	HeapTuple	tuple = NULL;
	Oid			hash_fn_oid;

	tuple = SearchSysCache1(TYPEOID, ObjectIdGetDatum(typoid));
	Assert(tuple);
	typeform = (Form_pg_type) GETSTRUCT(tuple);

	hash_fn_oid = o_get_hash_proc_by_btree_opclass(opclass);
	hashable = OidIsValid(hash_fn_oid);

	if (hashable)
	{
		o_validate_function_by_oid(hash_fn_oid,
								   " should be used as hash function "
								   "for type of column used in orioledb index");
		o_collect_function_by_oid(hash_fn_oid, InvalidOid, processed);
		switch (typeform->typtype)
		{
			case TYPTYPE_COMPOSITE:
				if (typeform->typtypmod == -1)
				{
					int			i;
					Relation	rel;

					rel = relation_open(typeform->typrelid, AccessShareLock);
					for (i = 0; i < rel->rd_att->natts; i++)
					{
						Form_pg_attribute typcache_attr;

						typcache_attr = TupleDescAttr(rel->rd_att, i);
						if (!typcache_attr->attisdropped)
						{
							typoid = typcache_attr->atttypid;
							opclass = GetDefaultOpClass(typoid, BTREE_AM_OID);
							hashable = custom_type_try_add_hash_fn_if_needed(typoid, opclass, processed);
						}

						if (!hashable)
							break;
					}
					relation_close(rel, AccessShareLock);
				}
				break;
			case TYPTYPE_RANGE:
				{
					HeapTuple	rangetup;
					Form_pg_range rangeform;

					rangetup = SearchSysCache1(RANGETYPE, ObjectIdGetDatum(typoid));
					if (!HeapTupleIsValid(rangetup))
						elog(ERROR, "cache lookup failed for range (%u)", typoid);
					rangeform = (Form_pg_range) GETSTRUCT(rangetup);

					typoid = rangeform->rngsubtype;
					opclass = rangeform->rngsubopc;
					hashable = custom_type_try_add_hash_fn_if_needed(typoid, opclass, processed);
					ReleaseSysCache(rangetup);
				}
				break;
			case TYPTYPE_MULTIRANGE:
				{
					HeapTuple	rangetup;
					Form_pg_range rangeform;

					rangetup = SearchSysCache1(RANGEMULTIRANGE,
											   ObjectIdGetDatum(typoid));
					if (!HeapTupleIsValid(rangetup))
						elog(ERROR, "cache lookup failed for range (%u)", typoid);
					rangeform = (Form_pg_range) GETSTRUCT(rangetup);

					typoid = rangeform->rngsubtype;
					opclass = rangeform->rngsubopc;
					hashable = custom_type_try_add_hash_fn_if_needed(typoid, opclass, processed);
					ReleaseSysCache(rangetup);
				}
				break;
			case TYPTYPE_ENUM:
				break;
			case TYPTYPE_DOMAIN:
				{
					typoid = typeform->typbasetype;
					opclass = GetDefaultOpClass(typoid, BTREE_AM_OID);
					hashable = custom_type_try_add_hash_fn_if_needed(typoid, opclass, processed);
				}
				break;
			default:
				if (typeform->typcategory == TYPCATEGORY_ARRAY)
				{
					typoid = typeform->typelem;
					opclass = GetDefaultOpClass(typoid, BTREE_AM_OID);
					hashable = custom_type_try_add_hash_fn_if_needed(typoid, opclass, processed);
				}
				break;
		}
	}
	if (tuple != NULL)
		ReleaseSysCache(tuple);
	return hashable;
}

void
o_validate_composite_type(Oid typoid, Oid opclass)
{
	Form_pg_type typeform;
	HeapTuple	tuple = NULL;

	tuple = SearchSysCache1(TYPEOID, ObjectIdGetDatum(typoid));
	Assert(tuple);
	typeform = (Form_pg_type) GETSTRUCT(tuple);

	if (OidIsValid(opclass))
	{
		switch (typeform->typtype)
		{
			case TYPTYPE_COMPOSITE:
				if (typeform->typtypmod == -1)
				{
					int			i;
					Relation	rel;

					rel = relation_open(typeform->typrelid, AccessShareLock);
					for (i = 0; i < rel->rd_att->natts; i++)
					{
						Form_pg_attribute typcache_attr;

						typcache_attr = TupleDescAttr(rel->rd_att, i);
						if (!typcache_attr->attisdropped)
						{
							typoid = typcache_attr->atttypid;
							opclass = GetDefaultOpClass(typoid, BTREE_AM_OID);
							o_validate_composite_type(typoid, opclass);
						}
					}
					relation_close(rel, AccessShareLock);
				}
				break;
			case TYPTYPE_RANGE:
				{
					HeapTuple	rangetup;
					Form_pg_range rangeform;

					rangetup = SearchSysCache1(RANGETYPE, ObjectIdGetDatum(typoid));
					if (!HeapTupleIsValid(rangetup))
						elog(ERROR, "cache lookup failed for range (%u)", typoid);
					rangeform = (Form_pg_range) GETSTRUCT(rangetup);

					typoid = rangeform->rngsubtype;
					opclass = rangeform->rngsubopc;
					o_validate_composite_type(typoid, opclass);
					ReleaseSysCache(rangetup);
				}
				break;
			case TYPTYPE_MULTIRANGE:
				{
					HeapTuple	rangetup;
					Form_pg_range rangeform;

					rangetup = SearchSysCache1(RANGEMULTIRANGE,
											   ObjectIdGetDatum(typoid));
					if (!HeapTupleIsValid(rangetup))
						elog(ERROR, "cache lookup failed for range (%u)", typoid);
					rangeform = (Form_pg_range) GETSTRUCT(rangetup);

					typoid = rangeform->rngsubtype;
					opclass = rangeform->rngsubopc;
					o_validate_composite_type(typoid, opclass);
					ReleaseSysCache(rangetup);
				}
				break;
			case TYPTYPE_ENUM:
				break;
			case TYPTYPE_DOMAIN:
				{
					typoid = typeform->typbasetype;
					opclass = GetDefaultOpClass(typoid, BTREE_AM_OID);
					o_validate_composite_type(typoid, opclass);
				}
				break;
			default:
				if (typeform->typcategory == TYPCATEGORY_ARRAY)
				{
					typoid = typeform->typelem;
					opclass = GetDefaultOpClass(typoid, BTREE_AM_OID);
					o_validate_composite_type(typoid, opclass);
				}
				break;
		}
	}
	if (tuple != NULL)
		ReleaseSysCache(tuple);

	if (!OidIsValid(opclass))
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_FUNCTION),
				 errmsg("could not identify a comparison function for type \"%s\" used in btree index field",
						format_type_be(typoid)),
				 errdetail("not allowing it here, because any inserts in such index will break recovery for orioledb tables")));
}

/*
 * Inserts type elements for all fields of the o_table to the orioledb sys
 * cache.
 */
void
o_cache_index_types(OTable *o_table, OTableIndex *o_table_index)
{
	int			cur_field;
	XLogRecPtr	cur_lsn;
	int			expr_field = 0;

	o_sys_cache_set_datoid_lsn(&cur_lsn, NULL);
	for (cur_field = 0; cur_field < o_table_index->nfields; cur_field++)
	{
		int			attnum = o_table_index->fields[cur_field].attnum;
		Oid			opclass = o_table_index->fields[cur_field].opclass;
		Oid			typid;
		List	   *processed = NIL;

		if (attnum != EXPR_ATTNUM)
			typid = o_table->fields[attnum].typid;
		else
			typid = o_table_index->exprfields[expr_field++].typid;
		o_cache_type_safe(o_table->oids.datoid, typid, opclass, cur_lsn,
						  &processed);
		list_free_deep(processed);
	}

}

/*
 * Inserts opclasses for all fields of the o_table to the opclass B-tree.
 */
void
o_cache_table_types(OTable *o_table)
{
	XLogRecPtr	cur_lsn;
	Oid			datoid;
	XLogRecPtr	sys_lsn;
	Oid			sys_datoid;
	List	   *processed = NIL;

	o_sys_cache_set_datoid_lsn(&sys_lsn, &sys_datoid);
	o_class_cache_add_if_needed(sys_datoid, OperatorClassRelationId, sys_lsn,
								NULL);

	o_sys_cache_set_datoid_lsn(&cur_lsn, NULL);
	datoid = o_table->oids.datoid;

	o_database_cache_add_if_needed(Template1DbOid, Template1DbOid, cur_lsn, NULL);

	/*
	 * Inserts opclasses for TOAST index.
	 */
	o_cache_type(datoid, INT2OID, InvalidOid, cur_lsn);
	o_collect_function_by_oid(F_HASHINT2, InvalidOid, &processed);

	o_cache_type(datoid, INT4OID, InvalidOid, cur_lsn);
	o_collect_function_by_oid(F_HASHINT4, InvalidOid, &processed);

	/*
	 * Inserts opclass for default index.
	 */
	Assert(o_table->nindices == 0);
	o_cache_type(datoid, TIDOID, InvalidOid, cur_lsn);
	o_collect_function_by_oid(F_HASHTID, InvalidOid, &processed);
	list_free_deep(processed);
}

static CatCTup *
heap_to_catctup(CatCache *cache, TupleDesc cc_tupdesc, HeapTuple tuple,
				bool refcount)
{
	CatCTup    *ct;
	HeapTuple	dtp;
	MemoryContext oldcxt;
	int			i;

	/*
	 * If there are any out-of-line toasted fields in the tuple, expand them
	 * in-line. This saves cycles during later use of the catcache entry, and
	 * also protects us against the possibility of the toast tuples being
	 * freed before we attempt to fetch them, in case of something using a
	 * slightly stale catcache entry.
	 */
	if (HeapTupleHasExternal(tuple))
		dtp = toast_flatten_tuple(tuple, cc_tupdesc);
	else
		dtp = tuple;

	/* Allocate memory for CatCTup and the cached tuple in one go */
	oldcxt = MemoryContextSwitchTo(CacheMemoryContext);

	ct = (CatCTup *) palloc0(sizeof(CatCTup) + MAXIMUM_ALIGNOF + dtp->t_len);
	ct->tuple.t_len = dtp->t_len;
	ct->tuple.t_self = dtp->t_self;
	ct->tuple.t_tableOid = dtp->t_tableOid;
	ct->tuple.t_data = (HeapTupleHeader) MAXALIGN(((char *) ct) +
												  sizeof(CatCTup));
	/* copy tuple contents */
	memcpy((char *) ct->tuple.t_data, (const char *) dtp->t_data,
		   dtp->t_len);
	MemoryContextSwitchTo(oldcxt);

	if (dtp != tuple)
		heap_freetuple(dtp);

	/* extract keys - they'll point into the tuple if not by-value */
	for (i = 0; i < cache->cc_nkeys; i++)
	{
		Datum		atp;
		bool		isnull;

		atp = heap_getattr(&ct->tuple, cache->cc_keyno[i], cc_tupdesc,
						   &isnull);
		Assert(!isnull);
		ct->keys[i] = atp;
	}

	/*
	 * Finish initializing the CatCTup header, and add it to the cache's
	 * linked list and counts.
	 */
	ct->ct_magic = CT_MAGIC;
	ct->my_cache = cache;

	/* immediately set the refcount to 1 */
	if (refcount)
	{
		ResourceOwnerEnlargeCatCacheRefs(CurrentResourceOwner);
		ct->refcount++;
		ResourceOwnerRememberCatCacheRef(CurrentResourceOwner, &ct->tuple);
	}
	return ct;
}

static CatCTup *
o_SearchCatCacheInternal_hook(CatCache *cache, int nkeys, Datum v1, Datum v2,
							  Datum v3, Datum v4)
{
	CatCTup    *result = NULL;
	TupleDesc	tupdesc = NULL;
	HeapTuple	hook_tuple = NULL;

	switch (cache->cc_indexoid)
	{
		case AggregateFnoidIndexId:
		case AccessMethodOperatorIndexId:
		case AccessMethodStrategyIndexId:
		case AccessMethodProcedureIndexId:
		case AuthIdOidIndexId:
		case CollationOidIndexId:
		case EnumOidIndexId:
		case EnumTypIdLabelIndexId:
		case OpclassOidIndexId:
		case OperatorOidIndexId:
		case ProcedureOidIndexId:
		case RangeTypidIndexId:
		case RangeMultirangeTypidIndexId:
		case TypeOidIndexId:
			if (cache->cc_tupdesc)
				tupdesc = cache->cc_tupdesc;
			else
				tupdesc = o_class_cache_search_tupdesc(cache->cc_reloid);
			break;
		default:
			break;
	}

	switch (cache->cc_indexoid)
	{
		case AggregateFnoidIndexId:
			{
				Oid			aggfnoid;

				aggfnoid = DatumGetObjectId(v1);

				Assert(tupdesc);

				hook_tuple = o_aggregate_cache_search_htup(tupdesc, aggfnoid);
			}
			break;
		case AccessMethodOperatorIndexId:
			{
				Oid			amopopr;
				char		amoppurpose;
				Oid			amopfamily;

				amopopr = DatumGetObjectId(v1);
				amoppurpose = DatumGetChar(v2);
				amopfamily = DatumGetObjectId(v3);

				Assert(tupdesc);

				hook_tuple = o_amop_cache_search_htup(tupdesc, amopopr,
													  amoppurpose, amopfamily);
			}
			break;
		case AccessMethodStrategyIndexId:
			{
				Oid			amopfamily;
				Oid			amoplefttype;
				Oid			amoprighttype;
				int16		amopstrategy;

				amopfamily = DatumGetObjectId(v1);
				amoplefttype = DatumGetObjectId(v2);
				amoprighttype = DatumGetObjectId(v3);
				amopstrategy = DatumGetChar(v4);

				Assert(tupdesc);

				hook_tuple =
					o_amop_strat_cache_search_htup(tupdesc, amopfamily,
												   amoplefttype, amoprighttype,
												   amopstrategy);
			}
			break;
		case AccessMethodProcedureIndexId:
			{
				Oid			amprocfamily;
				Oid			amproclefttype;
				Oid			amprocrighttype;
				int16		amprocnum;

				amprocfamily = DatumGetObjectId(v1);
				amproclefttype = DatumGetObjectId(v2);
				amprocrighttype = DatumGetObjectId(v3);
				amprocnum = DatumGetChar(v4);

				Assert(tupdesc);

				hook_tuple = o_amproc_cache_search_htup(tupdesc, amprocfamily,
														amproclefttype,
														amprocrighttype,
														amprocnum);
			}
			break;
		case AuthIdOidIndexId:
			{
				Oid			authoid;

				authoid = DatumGetObjectId(v1);

				Assert(tupdesc);

				hook_tuple = o_auth_cache_search_htup(tupdesc, authoid);
			}
			break;
		case CollationOidIndexId:
			{
				Oid			colloid;

				colloid = DatumGetObjectId(v1);

				Assert(tupdesc);

				hook_tuple = o_collation_cache_search_htup(tupdesc, colloid);
			}
			break;
		case EnumOidIndexId:
			{
				Oid			enum_oid;

				enum_oid = DatumGetObjectId(v1);

				Assert(tupdesc);

				hook_tuple = o_enumoid_cache_search_htup(tupdesc, enum_oid);
			}
			break;
		case EnumTypIdLabelIndexId:
			{
				Oid			enumtypid;
				Name		enumlabel;

				enumtypid = DatumGetObjectId(v1);
				enumlabel = DatumGetName(v2);

				Assert(tupdesc);

				hook_tuple =
					o_enum_cache_search_htup(tupdesc, enumtypid, enumlabel);
			}
			break;
		case OpclassOidIndexId:
			{
				Oid			opclassoid;

				opclassoid = DatumGetObjectId(v1);

				Assert(tupdesc);

				hook_tuple = o_opclass_cache_search_htup(tupdesc, opclassoid);
			}
			break;
		case OperatorOidIndexId:
			{
				Oid			operoid;

				operoid = DatumGetObjectId(v1);

				Assert(tupdesc);

				hook_tuple = o_operator_cache_search_htup(tupdesc, operoid);
			}
			break;
		case ProcedureOidIndexId:
			{
				Oid			procoid;

				procoid = DatumGetObjectId(v1);

				Assert(tupdesc);

				hook_tuple = o_proc_cache_search_htup(tupdesc, procoid);
			}
			break;
		case RangeTypidIndexId:
			{
				Oid			rngtypid;

				rngtypid = DatumGetObjectId(v1);

				Assert(tupdesc);

				hook_tuple = o_range_cache_search_htup(tupdesc, rngtypid);
			}
			break;
		case RangeMultirangeTypidIndexId:
			{
				Oid			rngmultitypid;

				rngmultitypid = DatumGetObjectId(v1);

				Assert(tupdesc);

				hook_tuple = o_multirange_cache_search_htup(tupdesc,
															rngmultitypid);
			}
			break;
		case TypeOidIndexId:
			{
				Oid			typeoid;

				typeoid = DatumGetObjectId(v1);

				Assert(tupdesc);

				hook_tuple = o_type_cache_search_htup(tupdesc, typeoid);
			}
			break;

		default:
			break;
	}

	if (hook_tuple)
		result = heap_to_catctup(cache, tupdesc, hook_tuple, true);

	if (tupdesc && tupdesc != cache->cc_tupdesc)
		FreeTupleDesc(tupdesc);

	return result;
}

static CatCList *
o_SearchCatCacheList_hook(CatCache *cache, int nkeys, Datum v1, Datum v2,
						  Datum v3)
{
	CatCList   *cl = NULL;

	switch (cache->cc_indexoid)
	{
		case AccessMethodOperatorIndexId:
			{
				TupleDesc	tupdesc = NULL;
				List	   *htup_list;
				int			nmembers;
				Oid			amopopr;
				int			i;
				ListCell   *lc;
				MemoryContext oldcxt;

				if (cache->cc_tupdesc)
					tupdesc = cache->cc_tupdesc;
				else
					tupdesc = o_class_cache_search_tupdesc(cache->cc_reloid);

				Assert(nkeys == 1);
				amopopr = DatumGetObjectId(v1);

				Assert(tupdesc);

				htup_list = o_amop_cache_search_htup_list(tupdesc, amopopr);
				if (htup_list != NIL)
				{
					nmembers = list_length(htup_list);

					oldcxt = MemoryContextSwitchTo(CacheMemoryContext);
					cl = (CatCList *)
						palloc0(offsetof(CatCList, members) +
								nmembers * sizeof(CatCTup *));
					MemoryContextSwitchTo(oldcxt);

					cl->cl_magic = CL_MAGIC;
					cl->my_cache = cache;
					cl->n_members = nmembers;

					ResourceOwnerEnlargeCatCacheListRefs(CurrentResourceOwner);
					i = 0;
					foreach(lc, htup_list)
					{
						HeapTuple	ht = lfirst(lc);
						CatCTup    *ct;

						ct = heap_to_catctup(cache, tupdesc, ht, false);
						cl->members[i++] = ct;
						ct->c_list = cl;
					}
					Assert(i == nmembers);

					cl->refcount++;
					ResourceOwnerRememberCatCacheListRef(CurrentResourceOwner, cl);
				}

				if (tupdesc && tupdesc != cache->cc_tupdesc)
					FreeTupleDesc(tupdesc);
			}
			break;
		default:
			break;
	}

	return cl;
}

static TupleDesc
o_SysCacheGetAttr_hook(CatCache *SysCache)
{
	TupleDesc	tupdesc = NULL;

	switch (SysCache->cc_indexoid)
	{
		case AggregateFnoidIndexId:
		case AccessMethodOperatorIndexId:
		case AccessMethodProcedureIndexId:
		case AuthIdOidIndexId:
		case CollationOidIndexId:
		case OpclassOidIndexId:
		case OperatorOidIndexId:
		case ProcedureOidIndexId:
		case TypeOidIndexId:
			if (SysCache->cc_tupdesc)
				tupdesc = SysCache->cc_tupdesc;
			else
				tupdesc = o_class_cache_search_tupdesc(SysCache->cc_reloid);
			break;
		default:
			break;
	}

	return tupdesc;
}

static uint32
o_GetCatCacheHashValue_hook(CatCache *cache, int nkeys, Datum v1, Datum v2,
							Datum v3, Datum v4)
{
	OSysCacheKey4 key = {.keys = {v1, v2, v3, v4}};
	OCacheIdMapEntry *entry;

	entry = hash_search(sys_caches, &cache->id, HASH_ENTER, NULL);
	Assert(entry);
	return compute_hash_value(entry->sys_cache->cc_hashfunc, nkeys,
							  (OSysCacheKey *) &key);
}

static void
o_load_typcache_tupdesc_hook(TypeCacheEntry *typentry)
{
	typentry->tupDesc = o_class_cache_search_tupdesc(typentry->typrelid);

	/*
	 * o_class_cache_search_tupdesc() builds the tupdesc via
	 * CreateTemplateTupleDesc(), which initializes tdtypeid to RECORDOID. The
	 * real composite type OID must be set here so that datums built from this
	 * tupdesc carry the correct type id — record_cmp() and
	 * lookup_rowtype_tupdesc() rely on it to avoid "record type has not been
	 * registered" errors during recovery.
	 */
	typentry->tupDesc->tdtypeid = typentry->type_id;
	typentry->tupDesc->tdrefcount++;
}

static void
o_load_domaintype_info_hook(TypeCacheEntry *typentry)
{
	/*
	 * During recovery (non-transaction state), we can't read pg_constraint
	 * via table_open() because it asserts IsTransactionState().  Domain
	 * constraint enforcement isn't needed during recovery because we replay
	 * already-validated, committed data.  PostgreSQL releases stale
	 * domainData before calling this hook, so mark the empty constraint set
	 * as checked.
	 */
	typentry->flags |= TCFLAGS_CHECKED_DOMAIN_CONSTRAINTS;
}

static int
o_sys_cache_key_cmp(OSysCache *sys_cache, int nkeys, OSysCacheKey *key1,
					OSysCacheKey *key2)
{
	int			i;
	int			cmp = 0;

	for (i = 0; i < nkeys; i++)
	{
		Oid			keytype = sys_cache->keytypes[i];

		switch (keytype)
		{
			case NAMEOID:
				{
					char	   *arg1;
					char	   *arg2;

					arg1 = NameStr(*O_KEY_GET_NAME(key1, i));
					arg2 = NameStr(*O_KEY_GET_NAME(key2, i));
					cmp = strncmp(arg1, arg2, NAMEDATALEN);
				}
				break;
			default:
				cmp = key1->keys[i] - key2->keys[i];
				break;
		}
		if (cmp != 0)
			break;
	}
	return cmp;
}

static inline OSysCache *
get_o_sys_cache(int sys_tree_num)
{
	return (OSysCache *) sys_tree_get_extra(sys_tree_num);
}

int
o_sys_cache_key_length(BTreeDescr *desc, OTuple tuple)
{
	Pointer		data = tuple.data;
	OSysCacheKeyCommon *common;
	OSysCache  *sys_cache;
	int			key_len;

	sys_cache = get_o_sys_cache(desc->oids.reloid);
	key_len = offsetof(OSysCacheKey, keys) + sizeof(Datum) * sys_cache->nkeys;

	common = (OSysCacheKeyCommon *) data;

	return key_len + common->dataLength;
}

int
o_sys_cache_tup_length(BTreeDescr *desc, OTuple tuple)
{
	OSysCache  *sys_cache;
	int			key_len;
	int			data_len;

	key_len = o_sys_cache_key_length(desc, tuple);
	sys_cache = get_o_sys_cache(desc->oids.reloid);
	data_len = sys_cache->data_len;

	return key_len + data_len;
}

/*
 * Comparison function for non-TOAST sys cache B-tree.
 *
 * If none of the arguments is BTreeKeyBound it compares by both
 * oid and lsn. It make possible to insert values with same oid.
 * Else it compares only by oid, which is used by other operations than
 * insert, to find all rows with exact oid.
 * If key kind is not BTreeKeyBound it expects that OTuple passed.
 */
int
o_sys_cache_cmp(BTreeDescr *desc, void *p1, BTreeKeyType k1, void *p2,
				BTreeKeyType k2)
{
	OSysCacheKey *key1;
	OSysCacheKey *key2;
	bool		lsn_cmp = true;
	int			nkeys;
	int			cmp;
	OSysCache  *sys_cache;

	sys_cache = get_o_sys_cache(desc->oids.reloid);
	nkeys = sys_cache->nkeys;

	if (k1 == BTreeKeyBound)
	{
		OSysCacheBound *bound = (OSysCacheBound *) p1;

		key1 = bound->key;
		nkeys = bound->nkeys;
		lsn_cmp = false;
	}
	else
		key1 = (OSysCacheKey *) (((OTuple *) p1)->data);

	if (k2 == BTreeKeyBound)
	{
		OSysCacheBound *bound = (OSysCacheBound *) p2;

		key2 = bound->key;
		nkeys = bound->nkeys;
		lsn_cmp = false;
	}
	else
		key2 = (OSysCacheKey *) (((OTuple *) p2)->data);

	if (key1->common.datoid != key2->common.datoid)
		return key1->common.datoid < key2->common.datoid ? -1 : 1;

	cmp = o_sys_cache_key_cmp(sys_cache, nkeys, key1, key2);
	if (cmp != 0)
		return cmp;

	if (lsn_cmp)
		if (key1->common.lsn != key2->common.lsn)
			return key1->common.lsn < key2->common.lsn ? -1 : 1;

	return 0;
}

static void
o_sys_cache_keys_to_str(StringInfo buf, OSysCache *sys_cache,
						OSysCacheKey *key)
{
	int			i;

	appendStringInfo(buf, "(");
	for (i = 0; i < sys_cache->nkeys; i++)
	{
		if (i != 0)
			appendStringInfo(buf, ", ");
		switch (sys_cache->keytypes[i])
		{
			case NAMEOID:
				{
					char	   *name = NameStr(*O_KEY_GET_NAME(key, i));

					appendStringInfo(buf, "\"%s\"", name);
				}
				break;

			default:
				appendStringInfo(buf, "%lu", key->keys[i]);
				break;
		}
	}
	appendStringInfo(buf, ")");
}

/*
 * Generic non-TOAST sys cache key print function for o_print_btree_pages()
 */
void
o_sys_cache_key_print(BTreeDescr *desc, StringInfo buf, OTuple key_tup,
					  Pointer arg)
{
	OSysCacheKey *key = (OSysCacheKey *) key_tup.data;
	uint32		id,
				off;

	/* Decode ID and offset */
	id = (uint32) (key->common.lsn >> 32);
	off = (uint32) key->common.lsn;

	appendStringInfo(buf, "(%u, ", key->common.datoid);
	o_sys_cache_keys_to_str(buf, get_o_sys_cache(desc->oids.reloid), key);
	appendStringInfo(buf, ", %X/%X, %c)", id, off,
					 key->common.deleted ? 'Y' : 'N');
}

static void
o_sys_cache_keys_push_to_jsonb_state(OSysCache *sys_cache,
									 OSysCacheKey *key,
									 JsonbParseState **state)
{
	int			i;

	jsonb_push_key(state, "keys");
	(void) pushJsonbValue(state, WJB_BEGIN_ARRAY, NULL);
	for (i = 0; i < sys_cache->nkeys; i++)
	{
		switch (sys_cache->keytypes[i])
		{
			case NAMEOID:
				{
					JsonbValue	jval;
					char	   *name;

					name = NameStr(*O_KEY_GET_NAME(key, i));

					jval.type = jbvString;
					jval.val.string.len = strlen(name);
					jval.val.string.val = name;
					(void) pushJsonbValue(state, WJB_ELEM, &jval);
				}
				break;

			default:
				{
					Datum		res;
					JsonbValue	jval;

					res = DirectFunctionCall1(int8_numeric,
											  Int64GetDatum(key->keys[i]));

					jval.type = jbvNumeric;
					jval.val.numeric = DatumGetNumeric(res);
					(void) pushJsonbValue(state, WJB_ELEM, &jval);
				}
				break;
		}
	}
	(void) pushJsonbValue(state, WJB_END_ARRAY, NULL);
}

static void
o_sys_cache_key_push_to_jsonb_state(BTreeDescr *desc, OSysCacheKey *key,
									JsonbParseState **state)
{
	StringInfo	str;

	jsonb_push_int8_key(state, "datoid", key->common.datoid);
	jsonb_push_int8_key(state, "lsn", key->common.lsn);
	jsonb_push_bool_key(state, "deleted", key->common.deleted);

	str = makeStringInfo();
	o_sys_cache_keys_push_to_jsonb_state(get_o_sys_cache(desc->oids.reloid),
										 key, state);
	pfree(str->data);
	pfree(str);
}

JsonbValue *
o_sys_cache_key_to_jsonb(BTreeDescr *desc, OTuple tup, JsonbParseState **state)
{
	OSysCacheKey *key = (OSysCacheKey *) tup.data;

	(void) pushJsonbValue(state, WJB_BEGIN_OBJECT, NULL);
	o_sys_cache_key_push_to_jsonb_state(desc, key, state);
	return pushJsonbValue(state, WJB_END_OBJECT, NULL);
}

int
o_sys_cache_toast_chunk_length(BTreeDescr *desc, OTuple tuple)
{
	Pointer		chunk = tuple.data;
	int			chunk_key_len;
	OTuple		tup = {0};
	OSysCacheToastChunkCommon *common;

	chunk_key_len = o_btree_len(desc, tup, OKeyLength);

	common = (OSysCacheToastChunkCommon *) (chunk + chunk_key_len);

	return chunk_key_len + sizeof(OSysCacheToastChunkCommon) +
		common->dataLength;
}

/*
 * Comparison function for TOAST sys cache B-tree.
 *
 * If key kind BTreeKeyBound it expects OSysCacheToastKeyBound.
 * Otherwise it expects that OTuple passed.
 * It wraps OSysCacheToastChunkKey to OTuple to pass it to o_sys_cache_cmp.
 */
int
o_sys_cache_toast_cmp(BTreeDescr *desc, void *p1, BTreeKeyType k1,
					  void *p2, BTreeKeyType k2)
{
	uint32		chunknum1,
				chunknum2;
	OSysCacheKey *key1 = NULL;
	OSysCacheKey *key2 = NULL;
	OSysCacheKey4 _key = {0};
	OSysCacheBound _bound = {.key = (OSysCacheKey *) &_key};
	OTuple		key_tuple1 = {0},
				key_tuple2 = {0};
	Pointer		sys_cache_key_cmp_arg1 = NULL,
				sys_cache_key_cmp_arg2 = NULL;
	int			sys_cache_key_cmp_result;
	int			nkeys;

	nkeys = nkeys_for_desc(desc);
	_bound.nkeys = nkeys;

	if (k1 == BTreeKeyBound)
	{
		OSysCacheToastKeyBound *kb1 = (OSysCacheToastKeyBound *) p1;

		Assert(k2 != BTreeKeyBound);
		key1 = (OSysCacheKey *) &_key;
		key1->common = kb1->key->common;
		chunknum1 = kb1->common.chunknum;
		memcpy(key1->keys, kb1->key->keys, sizeof(Datum) * nkeys);
		if (kb1->lsn_cmp)
			k1 = BTreeKeyNonLeafKey;	/* make o_sys_cache_cmp to compare by
										 * lsn */
		else
			sys_cache_key_cmp_arg1 = (Pointer) &_bound;
	}
	else
	{
		OSysCacheToastChunkKey *chunk_key =
			((OSysCacheToastChunkKey *) ((OTuple *) p1)->data);

		key1 = &chunk_key->sys_cache_key;
		chunknum1 = chunk_key->common.chunknum;
	}

	if (!sys_cache_key_cmp_arg1)
	{
		key_tuple1.data = (Pointer) key1;
		sys_cache_key_cmp_arg1 = (Pointer) &key_tuple1;
	}

	if (k2 == BTreeKeyBound)
	{
		OSysCacheToastKeyBound *kb2 = (OSysCacheToastKeyBound *) p2;

		Assert(k1 != BTreeKeyBound);
		key2 = (OSysCacheKey *) &_key;
		key2->common = kb2->key->common;
		chunknum2 = kb2->common.chunknum;
		memcpy(key2->keys, kb2->key->keys, sizeof(Datum) * nkeys);
		if (kb2->lsn_cmp)
			k2 = BTreeKeyNonLeafKey;	/* make o_sys_cache_cmp to compare by
										 * lsn */
		else
			sys_cache_key_cmp_arg2 = (Pointer) &_bound;
	}
	else
	{
		OSysCacheToastChunkKey *chunk_key =
			((OSysCacheToastChunkKey *) ((OTuple *) p2)->data);

		key2 = &chunk_key->sys_cache_key;
		chunknum2 = chunk_key->common.chunknum;
	}

	if (!sys_cache_key_cmp_arg2)
	{
		key_tuple2.data = (Pointer) key2;
		sys_cache_key_cmp_arg2 = (Pointer) &key_tuple2;
	}

	sys_cache_key_cmp_result = o_sys_cache_cmp(desc,
											   sys_cache_key_cmp_arg1, k1,
											   sys_cache_key_cmp_arg2, k2);

	if (sys_cache_key_cmp_result != 0)
		return sys_cache_key_cmp_result;

	if (chunknum1 != chunknum2)
		return chunknum1 < chunknum2 ? -1 : 1;

	return 0;
}

/*
 * Generic TOAST sys cache key print function for o_print_btree_pages()
 */
void
o_sys_cache_toast_key_print(BTreeDescr *desc, StringInfo buf,
							OTuple tup, Pointer arg)
{
	OTuple		key_tup = {0};
	OSysCacheToastChunkKey *key = (OSysCacheToastChunkKey *) tup.data;

	appendStringInfo(buf, "(");
	key_tup.data = (Pointer) &key->sys_cache_key;
	o_sys_cache_key_print(desc, buf, key_tup, arg);
	appendStringInfo(buf, ", %u)",
					 key->common.chunknum);
}

JsonbValue *
o_sys_cache_toast_key_to_jsonb(BTreeDescr *desc, OTuple tup,
							   JsonbParseState **state)
{
	OSysCacheToastChunkKey *key = (OSysCacheToastChunkKey *) tup.data;

	(void) pushJsonbValue(state, WJB_BEGIN_OBJECT, NULL);
	o_sys_cache_key_push_to_jsonb_state(desc, &key->sys_cache_key, state);
	jsonb_push_int8_key(state, "chunknum", key->common.chunknum);
	return pushJsonbValue(state, WJB_END_OBJECT, NULL);
}

/*
 * A tuple print function for o_print_btree_pages()
 */
void
o_sys_cache_toast_tup_print(BTreeDescr *desc, StringInfo buf,
							OTuple tup, Pointer arg)
{
	OTuple		key_tup = {0};
	Pointer		chunk = tup.data;
	OSysCacheToastChunkCommon *common;
	int			chunk_key_len;

	chunk_key_len = o_btree_len(desc, key_tup, OKeyLength);

	common = (OSysCacheToastChunkCommon *) (chunk + chunk_key_len);

	appendStringInfo(buf, "(");
	key_tup.data = chunk;
	o_sys_cache_toast_key_print(desc, buf, key_tup, arg);
	appendStringInfo(buf, ", %u)", common->dataLength);
}

static HeapTuple
o_auth_cache_search_htup(TupleDesc tupdesc, Oid authoid)
{
	HeapTuple	result = NULL;
	Datum		values[Natts_pg_authid] = {0};
	bool		nulls[Natts_pg_authid] = {0};
	NameData	oname;

	Assert(authoid == BOOTSTRAP_SUPERUSERID);

	values[Anum_pg_authid_oid - 1] = ObjectIdGetDatum(BOOTSTRAP_SUPERUSERID);
	namestrcpy(&oname, "");
	values[Anum_pg_authid_rolname - 1] = NameGetDatum(&oname);
	values[Anum_pg_authid_rolsuper - 1] = BoolGetDatum(true);

	nulls[Anum_pg_authid_rolpassword - 1] = true;
	nulls[Anum_pg_authid_rolvaliduntil - 1] = true;

	result = heap_form_tuple(tupdesc, values, nulls);
	return result;
}

bool
o_is_syscache_hooks_set(void)
{
	return SearchCatCacheInternal_hook == o_SearchCatCacheInternal_hook;
}

void
o_set_syscache_hooks(void)
{
	o_sys_cache_hooks_depth++;
	if (!IsTransactionState() && SearchCatCacheInternal_hook == NULL)
	{
		if (!CurrentResourceOwner)
		{
			if (!my_owner)
				my_owner = ResourceOwnerCreate(NULL, "orioledb o_fmgr_sql");
			CurrentResourceOwner = my_owner;
		}

		GetUserIdAndSecContext(&save_userid, &save_sec_context);
		SetUserIdAndSecContext(BOOTSTRAP_SUPERUSERID,
							   save_sec_context |
							   SECURITY_LOCAL_USERID_CHANGE);
		SearchCatCacheInternal_hook = o_SearchCatCacheInternal_hook;
		SearchCatCacheList_hook = o_SearchCatCacheList_hook;
		SysCacheGetAttr_hook = o_SysCacheGetAttr_hook;
		GetCatCacheHashValue_hook = o_GetCatCacheHashValue_hook;
		GetDefaultOpClass_hook = o_type_cache_default_opclass;
		load_typcache_tupdesc_hook = o_load_typcache_tupdesc_hook;
		load_enum_cache_data_hook = o_load_enum_cache_data_hook;
		load_domaintype_info_hook = o_load_domaintype_info_hook;
	}
}

void
o_unset_syscache_hooks(void)
{
	o_sys_cache_hooks_depth--;
	if (SearchCatCacheInternal_hook != NULL && o_sys_cache_hooks_depth == 0)
	{
		SearchCatCacheInternal_hook = NULL;
		SearchCatCacheList_hook = NULL;
		SysCacheGetAttr_hook = NULL;
		GetCatCacheHashValue_hook = NULL;
		GetDefaultOpClass_hook = NULL;
		load_typcache_tupdesc_hook = NULL;
		load_enum_cache_data_hook = NULL;
		load_domaintype_info_hook = NULL;
		SetUserIdAndSecContext(save_userid, save_sec_context);
		if (CurrentResourceOwner == my_owner)
		{
			CurrentResourceOwner = NULL;
		}
	}
}

void
o_reset_syscache_hooks(void)
{
	o_sys_cache_hooks_depth = 1;
	o_unset_syscache_hooks();
}

static void
o_sys_cache_copy_tree(OSysCache *sys_cache, Oid src_datoid, Oid dst_datoid)
{
	BTreeIterator *it;
	BTreeDescr *td = get_sys_tree(sys_cache->sys_tree_num);
	XLogRecPtr	cur_lsn;

	o_sys_cache_set_datoid_lsn(&cur_lsn, NULL);

	it = o_btree_iterator_create(td, NULL, BTreeKeyNone, &o_non_deleted_snapshot, ForwardScanDirection);

	do
	{
		bool		end;
		OTuple		tup = btree_iterate_raw(it, NULL, BTreeKeyNone, false, &end, NULL);

		if (O_TUPLE_IS_NULL(tup))
		{
			if (end)
				break;
			else
				continue;
		}

		if (sys_cache->is_toast)
		{
			OSysCacheToastChunkKey *toast_key = (OSysCacheToastChunkKey *) tup.data;

			if (toast_key->common.chunknum == 0)
			{
				OSysCacheKey *key = &toast_key->sys_cache_key;

				if (key->common.datoid == src_datoid && !key->common.deleted)
				{
					int			key_len = offsetof(OSysCacheKey, keys) + sizeof(Datum) * sys_cache->nkeys + key->common.dataLength;
					OSysCacheKey *dst_key = palloc(key_len);
					Pointer		entry;

					memcpy(dst_key, key, key_len);
					dst_key->common.datoid = dst_datoid;
					dst_key->common.lsn = cur_lsn;
					dst_key->common.deleted = false;

					entry = o_sys_cache_get_from_toast_tree(sys_cache, key);
					if (entry != NULL)
					{
						(void) o_sys_cache_add(sys_cache, dst_key, entry, false);
						sys_cache->funcs->free_entry(entry);
					}
					pfree(dst_key);
				}
			}
		}
		else
		{
			OSysCacheKey *key = (OSysCacheKey *) tup.data;

			if (key->common.datoid == src_datoid && !key->common.deleted)
			{
				int			tup_len = o_btree_len(td, tup, OTupleLength);
				int			data_len = key->common.dataLength;
				int			base_len = tup_len - data_len;
				Pointer		entry = palloc(base_len);
				int			key_len = offsetof(OSysCacheKey, keys) +
					sizeof(Datum) * sys_cache->nkeys;
				OSysCacheKey *dst_key;
				int			i;

				/*
				 * Build an entry without inline NameData, and a key with real
				 * Name pointers, so o_sys_cache_add can process them
				 * normally.
				 */
				memcpy(entry, tup.data, key_len);
				memcpy(entry + key_len,
					   tup.data + key_len + data_len,
					   base_len - key_len);

				dst_key = (OSysCacheKey *) entry;
				dst_key->common.datoid = dst_datoid;
				dst_key->common.lsn = cur_lsn;
				dst_key->common.deleted = false;
				dst_key->common.dataLength = 0;

				for (i = 0; i < sys_cache->nkeys; i++)
				{
					if (sys_cache->keytypes[i] == NAMEOID)
						dst_key->keys[i] =
							PointerGetDatum(O_KEY_GET_NAME(key, i));
				}

				(void) o_sys_cache_add(sys_cache, dst_key, entry, false);
				pfree(entry);
			}
		}
	} while (true);
	btree_iterator_free(it);
}

void
o_sys_caches_copy_datoid(Oid src_datoid, Oid dst_datoid)
{
	HASH_SEQ_STATUS hash_seq;
	OCacheIdMapEntry *entry;
	XLogRecPtr	cur_lsn;

	o_sys_cache_set_datoid_lsn(&cur_lsn, NULL);
	o_database_cache_add_if_needed(dst_datoid, dst_datoid, cur_lsn, NULL);

	hash_seq_init(&hash_seq, sys_caches);
	while ((entry = (OCacheIdMapEntry *) hash_seq_search(&hash_seq)) != NULL)
		o_sys_cache_copy_tree(entry->sys_cache, src_datoid, dst_datoid);
}
