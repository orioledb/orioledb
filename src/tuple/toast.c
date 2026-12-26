/*-------------------------------------------------------------------------
 *
 * toast.c
 * 		Routines for orioledb TOAST implementation
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/tuple/toast.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "orioledb.h"

#include "btree/btree.h"
#include "btree/find.h"
#include "btree/insert.h"
#include "btree/modify.h"
#include "btree/page_chunks.h"
#include "btree/page_contents.h"
#include "btree/page_state.h"
#include "recovery/recovery.h"
#include "recovery/wal.h"
#include "recovery/wal_record.h"
#include "tableam/descr.h"
#include "tableam/toast.h"
#include "transam/oxid.h"
#include "tuple/slot.h"
#include "tuple/toast.h"
#include "tuple/format.h"
#include "tuple/sort.h"
#include "utils/page_pool.h"

#include "access/heapam.h"
#include "access/htup_details.h"
#include "access/detoast.h"
#include "catalog/pg_type.h"
#include "utils/builtins.h"
#include "utils/tuplesort.h"
#include "miscadmin.h"

static void generic_toast_sort_add(ToastAPI *api, void *key, Pointer data,
								   Size data_size, Tuplesortstate *sortstate,
								   void *arg);
static Pointer generic_toast_get(ToastAPI *api, void *key, Size data_size,
								 OSnapshot *snapshot, void *arg);
static Pointer o_toast_get(OTableDescr *descr,
						   OTuple pk, uint16 attn, Size data_size,
						   OSnapshot *snapshot);

typedef struct
{
	OIndexDescr *pk;
	OIndexDescr *toast;
	uint32		version;		/* base table version */
} OTableToastArg;

#define GET_BTREE_VERSION(api, arg) (api->getBTreeVersion ? api->getBTreeVersion(arg) : O_TABLE_INVALID_VERSION)
#define GET_BASE_BTREE_VERSION(api, arg) (api->getBaseBTreeVersion ? api->getBaseBTreeVersion(arg) : O_TABLE_INVALID_VERSION)

/*
 * Help functions.
 */
/* creates table tuple which can be stored in TOAST BTree */
static OTuple o_create_toast_tuple(OToastKey tkey,
								   Pointer data, Size data_length,
								   OTableToastArg *arg);

/* creates index tuple which can be stored in TOAST BTree */
static OTuple o_create_toast_key(OToastKey tkey, OTableToastArg *arg);

/*
 * prints TOAST table tuple (is_tuple = true)
 * or TOAST index tuple (is_tuple = false
 */
static void toast_tuple_print(TupleDesc tupDesc, OTupleFixedFormatSpec *spec,
							  FmgrInfo *outputFns, StringInfo buf, OTuple tup,
							  Datum *values, bool *nulls, bool is_tuple,
							  bool printRowVersion);

/* No existing callers */
void
o_toast_init_tupdescs(OIndexDescr *toast, TupleDesc ix_primary)
{
	int			i,
				pidx_natts = ix_primary->natts;

	toast->leafTupdesc = CreateTemplateTupleDesc(pidx_natts + TOAST_LEAF_FIELDS_NUM);
	toast->nonLeafTupdesc = CreateTemplateTupleDesc(pidx_natts + TOAST_NON_LEAF_FIELDS_NUM);

	/* copies entries from primary index TupleDesc */
	for (i = 0; i < pidx_natts; i++)
	{
		TupleDescCopyEntry(toast->leafTupdesc, i + 1, ix_primary, i + 1);
		TupleDescCopyEntry(toast->nonLeafTupdesc, i + 1, ix_primary, i + 1);
	}

	/*
	 * adds new entries
	 */
	/* attribute number */
	o_tables_tupdesc_init_builtin(toast->leafTupdesc, pidx_natts + ATTN_POS, "attnum", INT2OID);
	o_tables_tupdesc_init_builtin(toast->nonLeafTupdesc, pidx_natts + ATTN_POS, "attnum", INT2OID);
	/* chunk number */
	o_tables_tupdesc_init_builtin(toast->leafTupdesc, pidx_natts + CHUNKN_POS, "chunknum", INT4OID);
	o_tables_tupdesc_init_builtin(toast->nonLeafTupdesc, pidx_natts + CHUNKN_POS, "chunknum", INT4OID);
	/* data only in leaf tuples */
	o_tables_tupdesc_init_builtin(toast->leafTupdesc, pidx_natts + DATA_POS, "data", BYTEAOID);

	TupleDescFinalize(toast->leafTupdesc);
	TupleDescFinalize(toast->nonLeafTupdesc);
}

int
o_toast_cmp(BTreeDescr *desc,
			void *p1, BTreeKeyType k1,
			void *p2, BTreeKeyType k2)
{
	OIndexDescr *toastd = (OIndexDescr *) desc->arg;
	int			pkAttnum = toastd->nonLeafTupdesc->natts - TOAST_NON_LEAF_FIELDS_NUM;
	int			i;
	OTuple		pk1;
	OTuple		pk2;
	int16		attnum1,
				attnum2;
	int32		chunknum1,
				chunknum2;

	if (k1 == BTreeKeyBound)
		pk1 = ((OToastKey *) p1)->pk_tuple;
	else
		pk1 = *((OTuple *) p1);

	if (k2 == BTreeKeyBound)
		pk2 = ((OToastKey *) p2)->pk_tuple;
	else
		pk2 = *((OTuple *) p2);

	for (i = 0; i < pkAttnum; i++)
	{
		Datum		v1,
					v2;
		bool		null1,
					null2;
		OIndexField *field = &toastd->fields[i];
		int			cmp;

		v1 = o_fastgetattr(pk1, i + 1, toastd->nonLeafTupdesc, &toastd->nonLeafSpec, &null1);
		v2 = o_fastgetattr(pk2, i + 1, toastd->nonLeafTupdesc, &toastd->nonLeafSpec, &null2);

		if (null1 || null2)
		{
			if (null1 && null2)
				continue;
			else if (null1)
				return field->nullfirst ? -1 : 1;
			else
				return field->nullfirst ? 1 : -1;
		}
		cmp = o_call_comparator(field->comparator, v1, v2);
		if (cmp)
			return field->ascending ? cmp : -cmp;
	}

	if (k1 == BTreeKeyBound)
	{
		attnum1 = ((OToastKey *) p1)->attnum;
		chunknum1 = ((OToastKey *) p1)->chunknum;
	}
	else
	{
		bool		null;

		/* cppcheck-suppress unknownEvaluationOrder */
		attnum1 = DatumGetInt16(o_fastgetattr(pk1, pkAttnum + ATTN_POS, toastd->nonLeafTupdesc, &toastd->nonLeafSpec, &null));
		Assert(!null);

		/* cppcheck-suppress unknownEvaluationOrder */
		chunknum1 = DatumGetInt32(o_fastgetattr(pk1, pkAttnum + CHUNKN_POS, toastd->nonLeafTupdesc, &toastd->nonLeafSpec, &null));
		Assert(!null);
	}

	if (k2 == BTreeKeyBound)
	{
		attnum2 = ((OToastKey *) p2)->attnum;
		chunknum2 = ((OToastKey *) p2)->chunknum;
	}
	else
	{
		bool		null;

		/* cppcheck-suppress unknownEvaluationOrder */
		attnum2 = DatumGetInt16(o_fastgetattr(pk2, pkAttnum + ATTN_POS, toastd->nonLeafTupdesc, &toastd->nonLeafSpec, &null));
		Assert(!null);

		/* cppcheck-suppress unknownEvaluationOrder */
		chunknum2 = DatumGetInt32(o_fastgetattr(pk2, pkAttnum + CHUNKN_POS, toastd->nonLeafTupdesc, &toastd->nonLeafSpec, &null));
		Assert(!null);
	}

	if (attnum1 != attnum2)
		return (attnum1 < attnum2) ? -1 : 1;
	if (chunknum1 != chunknum2)
		return (chunknum1 < chunknum2) ? -1 : 1;
	return 0;
}

bool
o_toast_needs_undo(BTreeDescr *desc, BTreeOperationType action,
				   OTuple oldTuple, OTupleXactInfo oldXactInfo, bool oldDeleted,
				   OTuple newTuple, OXid newOxid)
{
	if (action == BTreeOperationDelete)
		return true;

	if (!XACT_INFO_OXID_EQ(oldXactInfo, newOxid))
		return false;

	if (oldDeleted && o_tuple_get_version(oldTuple) + 1 == o_tuple_get_version(newTuple))
		return false;

	if (!O_TUPLE_IS_NULL(newTuple) &&
		o_tuple_get_version(oldTuple) >= o_tuple_get_version(newTuple))
		return false;

	return true;
}


struct varlena *
o_detoast(struct varlena *attr)
{
	OToastExternal ote;
	ORelOids	oids;
	OTableDescr *descr;
	OFixedKey	key;
	OSnapshot	oSnapshot;

	memcpy(&ote, VARDATA_EXTERNAL(attr), O_TOAST_EXTERNAL_SZ);
	oids.datoid = ote.datoid;
	oids.reloid = ote.relid;
	oids.relnode = ote.relnode;
	oids.spcoid = InvalidOid;	/* looked up by reloid */
	descr = o_fetch_table_descr(oids);

	Assert(descr);

	key.tuple.formatFlags = ote.formatFlags;
	key.tuple.data = key.fixedData;
	memcpy(key.fixedData,
		   VARDATA_EXTERNAL(attr) + O_TOAST_EXTERNAL_SZ,
		   ote.data_size);
	O_LOAD_SNAPSHOT_CSN(&oSnapshot, ote.csn);
	return (struct varlena *) o_toast_get(descr, key.tuple, ote.attnum,
										  ote.toasted_size, &oSnapshot);
}

/*
 * Replace every TOASTed attribute of the slot's row with the value it stands
 * for, the way heap's toast_flatten_tuple() does before WAL-logging an old
 * tuple for REPLICA IDENTITY FULL.
 *
 * The value is substituted as it is stored -- still compressed if it was
 * compressed -- which is what a heap tuple holds for a de-externalized
 * attribute, and what logical decoding hands to the output plugin.
 *
 * Returns the slot's own tuple (with *allocated false) when nothing is
 * TOASTed, which is the common case.  Must be called before the TOAST chunks
 * are removed, while they are still there to be read.
 */
OTuple
o_tuple_flatten_toast(OTableDescr *descr, TupleTableSlot *slot, bool *allocated)
{
	OTableSlot *oslot = (OTableSlot *) slot;
	OIndexDescr *idx = GET_PRIMARY(descr);
	TupleDesc	tupdesc = idx->leafTupdesc;
	OTupleFixedFormatSpec *spec = &idx->leafSpec;
	ItemPointer iptr;
	BridgeData	bridge_data;
	BridgeData *bridge_data_arg = NULL;
	Datum	   *values;
	bool	   *skip_copy;
	Size	   *attr_offsets;
	int		   *toasted_deferred_atts;
	int		   *toasted_upfront_atts;
	int			ndeferred = 0;
	int			nupfront = 0;
	OTuple		result;
	Size		len;
	int			ctid_off = o_idx_ctid_off(idx);
	bool		found = false;
	int			natts;
	int			i;

	*allocated = false;

	natts = tupdesc->natts - ctid_off;

	slot_getallattrs(slot);

	for (i = 0; i < descr->ntoastable; i++)
	{
		int			attn = descr->toastable[i] - ctid_off;

		if (!slot->tts_isnull[attn] &&
			VARATT_IS_EXTERNAL_ORIOLEDB(DatumGetPointer(slot->tts_values[attn])))
		{
			found = true;
			break;
		}
	}

	if (!found)
		return oslot->tuple;

	/*
	 * Build the leaf tuple with TOASTed attributes fetched one at a time to
	 * avoid holding all detoasted values and the result tuple simultaneously.
	 *
	 * Phase 1: replace each external toast pointer in values[] with a
	 * size-only stub (4 bytes, valid VARSIZE header).  o_new_tuple_size and
	 * o_tuple_fill_ex read only VARSIZE from these, never the payload.
	 *
	 * Phase 2: detoast each attribute into the pre-computed offset in the
	 * result tuple, freeing immediately.  Peak = result + one detoasted
	 * value.
	 */
	values = (Datum *) palloc(natts * sizeof(Datum));
	skip_copy = (bool *) palloc0(natts * sizeof(bool));
	attr_offsets = (Size *) palloc(natts * sizeof(Size));
	toasted_deferred_atts = (int *) palloc(descr->ntoastable * sizeof(int));
	toasted_upfront_atts = (int *) palloc(descr->ntoastable * sizeof(int));
	memcpy(values, slot->tts_values, natts * sizeof(Datum));

	for (i = 0; i < descr->ntoastable; i++)
	{
		int			attn = descr->toastable[i] - ctid_off;
		int32		toasted_size;
		struct varlena *size_stub;

		if (slot->tts_isnull[attn])
			continue;
		if (!VARATT_IS_EXTERNAL_ORIOLEDB(DatumGetPointer(values[attn])))
			continue;

		toasted_size = o_get_src_size(slot->tts_values[attn]);
		size_stub = (struct varlena *) palloc(VARHDRSZ);
		SET_VARSIZE(size_stub, toasted_size);

		/*
		 * A stub carries nothing but a length, so o_tuple_fill_ex() has to
		 * take the four-byte-header branch for it -- while o_new_tuple_size()
		 * gets no skip_copy to consult and reserves a short varlena for
		 * anything small enough to pack.  Sizing and filling would then
		 * disagree, and the fill would run past the allocation.  Holding a
		 * value that small costs nothing, so detoast it here instead and let
		 * both sides agree on the real thing.
		 */
		if (VARATT_CAN_MAKE_SHORT(size_stub))
		{
			pfree(size_stub);
			values[attn] = PointerGetDatum(o_detoast((struct varlena *)
													 DatumGetPointer(values[attn])));
			toasted_upfront_atts[nupfront++] = attn;
		}
		else
		{
			values[attn] = PointerGetDatum(size_stub);
			skip_copy[attn] = true;
			toasted_deferred_atts[ndeferred++] = attn;
		}
	}

	iptr = idx->primaryIsCtid ? &slot->tts_tid : NULL;
	if (idx->bridging &&
		(idx->desc.type == oIndexPrimary || idx->desc.type == oIndexBridge))
	{
		bridge_data.bridge_iptr = &oslot->bridge_ctid;
		bridge_data.is_pkey = idx->desc.type == oIndexPrimary;
		bridge_data.attnum = idx->desc.type == oIndexBridge ? 1 : idx->primaryIsCtid ? 2 : 1;
		bridge_data_arg = &bridge_data;
	}

	len = o_new_tuple_size(tupdesc, spec, iptr, bridge_data_arg, 0,
						   values, slot->tts_isnull, NULL);

	result.data = (Pointer) palloc0(len);
	result.formatFlags = 0;
	o_tuple_fill_ex(tupdesc, spec, &result, len, iptr, bridge_data_arg, 0,
					values, slot->tts_isnull, NULL,
					skip_copy, attr_offsets);
	*allocated = true;

	/* Free the stubs, and the values that were detoasted up front */
	for (i = 0; i < ndeferred; i++)
		pfree(DatumGetPointer(values[toasted_deferred_atts[i]]));
	for (i = 0; i < nupfront; i++)
		pfree(DatumGetPointer(values[toasted_upfront_atts[i]]));

	/* Detoast one at a time into pre-computed positions */
	for (i = 0; i < ndeferred; i++)
	{
		int			attn = toasted_deferred_atts[i];
		struct varlena *detoasted;

		detoasted = o_detoast((struct varlena *)
							  DatumGetPointer(slot->tts_values[attn]));
		memcpy(result.data + attr_offsets[attn], detoasted, VARSIZE(detoasted));
		pfree(detoasted);
	}

	pfree(values);
	pfree(skip_copy);
	pfree(attr_offsets);
	pfree(toasted_deferred_atts);
	pfree(toasted_upfront_atts);

	return result;
}

static BTreeDescr *
tableGetBTreeDesc(void *arg)
{
	OIndexDescr *toast = ((OTableToastArg *) arg)->toast;

	return &toast->desc;
}

static uint32
tableGetMaxChunkSize(void *key, void *arg)
{
	OToastKey  *tkey = (OToastKey *) key;
	OIndexDescr *toast = ((OTableToastArg *) arg)->toast;
	OIndexDescr *primary = ((OTableToastArg *) arg)->pk;
	Datum		values[INDEX_MAX_KEYS + TOAST_LEAF_FIELDS_NUM];
	bool		isnull[INDEX_MAX_KEYS + TOAST_LEAF_FIELDS_NUM] = {false};
	int			i,
				natts;
	varattrib_4b data;
	uint32		minTupleSize;

	natts = primary->nonLeafTupdesc->natts;
	for (i = 0; i < natts; i++)
	{
		int			attnum = i + 1;

		values[i] = o_fastgetattr(tkey->pk_tuple, attnum,
								  primary->nonLeafTupdesc,
								  &primary->nonLeafSpec,
								  &isnull[i]);
	}
	values[natts] = 0;
	values[natts + 1] = 0;
	SET_VARSIZE(&data, VARHDRSZ);
	values[natts + 2] = PointerGetDatum(&data);

	minTupleSize = o_new_tuple_size(toast->leafTupdesc, &toast->leafSpec,
									NULL, NULL, 1, values, isnull, NULL);

	{
		uint32		total = O_BTREE_MAX_TUPLE_SIZE * 3;
		uint32		aligned = MAXALIGN(minTupleSize);
		uint32		available;

		if (aligned >= total)
			return 0;

		available = MAXALIGN_DOWN(total - aligned) / 3;

		if (available <= minTupleSize + sizeof(LocationIndex))
			return 0;

		return available - minTupleSize - sizeof(LocationIndex);
	}
}

static void
tableUpdateKey(void *key, uint32 chunknum, void *arg)
{
	OToastKey  *tkey = (OToastKey *) key;

	tkey->chunknum = chunknum;
}

static void *
tableGetNextKey(void *key, void *arg)
{
	OToastKey  *tkey = (OToastKey *) key;
	static OToastKey nextKey;

	nextKey = *tkey;
	nextKey.attnum += 1;
	nextKey.chunknum = 0;

	return (Pointer) &nextKey;
}

static OTuple
tableCreateTuple(void *key, Pointer data, uint32 offset, uint32 chunknum, int length, void *arg)
{
	OToastKey  *tkey = (OToastKey *) key;
	OTuple		result;

	tkey->chunknum = chunknum;

	result = o_create_toast_tuple(*tkey,
								  data + offset,
								  length,
								  (OTableToastArg *) arg);

	return result;
}

static OTuple
tableCreateKey(void *key, uint32 chunknum, void *arg)
{
	OToastKey  *tkey = (OToastKey *) key;
	OTuple		result;

	tkey->chunknum = chunknum;

	result = o_create_toast_key(*tkey, (OTableToastArg *) arg);

	return result;
}

static bytea *
get_data(OIndexDescr *toast, OTuple tuple)
{
	int			natts = toast->leafTupdesc->natts;

	return DatumGetByteaPP(PointerGetDatum(o_fastgetattr_ptr(tuple, natts, toast->leafTupdesc, &toast->leafSpec)));
}

static Pointer
tableGetTupleData(OTuple tuple, void *arg)
{
	OIndexDescr *toast = ((OTableToastArg *) arg)->toast;

	return VARDATA_ANY(get_data(toast, tuple));
}

static uint32
tableGetTupleChunknum(OTuple tuple, void *arg)
{
	OIndexDescr *toast = ((OTableToastArg *) arg)->toast;
	bool		isnull;
	Datum		result;

	result = o_fastgetattr(tuple,
						   toast->leafTupdesc->natts + CHUNKN_POS - DATA_POS,
						   toast->leafTupdesc,
						   &toast->leafSpec,
						   &isnull);
	Assert(!isnull);
	return DatumGetInt32(result);
}

static uint32
tableGetTupleDataSize(OTuple tuple, void *arg)
{
	OIndexDescr *toast = ((OTableToastArg *) arg)->toast;

	return VARSIZE_ANY_EXHDR(get_data(toast, tuple));
}

static uint32
tableGetBTreeVersion(void *arg)
{
	OIndexDescr *toast = ((OTableToastArg *) arg)->toast;

	return toast->version;
}

static uint32
tableGetBaseBTreeVersion(void *arg)
{
	return ((OTableToastArg *) arg)->version;
}

static TupleFetchCallbackResult
tableVersionCallback(OTuple tuple, OXid tupOxid, OSnapshot *oSnapshot, void *arg,
					 bool oxidIsFinished)
{
	OToastKey  *key = (OToastKey *) arg;

	if (oxidIsFinished)
		return OTupleFetchNext;

	if (!(COMMITSEQNO_IS_INPROGRESS(oSnapshot->csn) &&
		  tupOxid == get_current_oxid_if_any()))
		return OTupleFetchNext;

	if (o_tuple_get_version(tuple) <= o_tuple_get_version(key->pk_tuple))
		return OTupleFetchMatch;
	else
		return OTupleFetchNext;
}


ToastAPI	tableToastAPI = {
	.getBTreeDesc = tableGetBTreeDesc,
	.getBTreeVersion = tableGetBTreeVersion,
	.getBaseBTreeVersion = tableGetBaseBTreeVersion,
	.getKeySize = NULL,
	.getMaxChunkSize = tableGetMaxChunkSize,
	.updateKey = tableUpdateKey,
	.getNextKey = tableGetNextKey,
	.createTuple = tableCreateTuple,
	.createKey = tableCreateKey,
	.getTupleData = tableGetTupleData,
	.getTupleChunknum = tableGetTupleChunknum,
	.getTupleDataSize = tableGetTupleDataSize,
	.deleteLogFullTuple = false,
	.fetchCallback = tableVersionCallback
};

static void
generic_toast_emit_wal(ToastAPI *api, void *key, BTreeDescr *desc,
					   Pointer data, Size data_size, void *arg)
{
	uint32		max_length = api->getMaxChunkSize(key, arg);
	uint32		version = GET_BTREE_VERSION(api, arg);
	uint32		base_version = GET_BASE_BTREE_VERSION(api, arg);
	uint32		offset = 0;
	uint32		chunknum = 0;

	while (data_size > 0)
	{
		int			length = (data_size < max_length) ? data_size : max_length;
		OTuple		tup;

		tup = api->createTuple(key, data, offset, chunknum, length, arg);
		add_modify_wal_record(WAL_REC_INSERT, desc, tup,
							  o_btree_len(desc, tup, OTupleLength),
							  REPLICA_IDENTITY_DEFAULT,
							  version, base_version);
		pfree(tup.data);

		offset += length;
		chunknum++;
		data_size -= length;
	}
}

bool
generic_toast_insert_optional_wal(ToastAPI *api, void *key, Pointer data,
								  Size data_size, OXid oxid, CommitSeqNo csn,
								  void *arg, bool wal)
{
	BTreeDescr *desc = api->getBTreeDesc(arg);
	uint32		max_length = api->getMaxChunkSize(key, arg);
	uint32		offset = 0;
	uint32		chunknum = 0;
	bool		inserted;
	BTreeModifyCallbackInfo callbackInfo = nullCallbackInfo;

	inserted = false;

	Assert(data_size > 0);

	if (max_length == 0)
		return false;

	while (data_size > 0)
	{
		OTuple		tup;
		int			length = 0;

		if (data_size < max_length)
		{
			length = data_size;
		}
		else
		{
			length = max_length;
		}

		tup = api->createTuple(key, data, offset, chunknum, length, arg);

		inserted = o_btree_modify(desc, BTreeOperationInsert,
								  tup, BTreeKeyLeafTuple,
								  key, BTreeKeyBound,
								  oxid, csn, RowLockUpdate,
								  NULL, &callbackInfo) == OBTreeModifyResultInserted;

		if (!inserted)
		{
			pfree(tup.data);
			break;
		}

		if (desc->storageType == BTreeStoragePersistence && wal)
		{
			uint32		version = GET_BTREE_VERSION(api, arg);
			uint32		base_version = GET_BASE_BTREE_VERSION(api, arg);

			add_modify_wal_record(WAL_REC_INSERT, desc, tup,
								  o_btree_len(desc, tup, OTupleLength), REPLICA_IDENTITY_DEFAULT, version, base_version);
		}

		pfree(tup.data);

		offset += length;
		chunknum++;
		data_size -= length;
	}

	return inserted;
}


/*
 * Insert TOAST data with optional WAL logging.
 *
 * NB: Each chunk is inserted individually into the system tree.  Typically,
 * the atomicity is guaranteed by a snapshot.  But with a concurrent reader
 * with COMMITSEQNO_IN_PROGRESS/COMMITSEQNO_NON_DELETED can observe a
 * partially written set of chunks (e.g. chunk 0 present, chunk 1 not yet
 * inserted).
 */
bool
generic_toast_insert(ToastAPI *api, void *key, Pointer data, Size data_size,
					 OXid oxid, CommitSeqNo csn, void *arg)
{
	return generic_toast_insert_optional_wal(api, key, data, data_size, oxid,
											 csn, arg, true);
}

static void
generic_toast_sort_add(ToastAPI *api, void *key,
					   Pointer data, Size data_size,
					   Tuplesortstate *sortstate, void *arg)
{
	uint32		max_length = api->getMaxChunkSize(key, arg);
	uint32		offset = 0;
	uint32		chunknum = 0;

	Assert(data_size > 0);

	if (max_length == 0)
		return;

	while (data_size > 0)
	{
		OTuple		tup;
		int			length = 0;

		if (data_size < max_length)
		{
			length = data_size;
		}
		else
		{
			length = max_length;
		}

		tup = api->createTuple(key, data, offset, chunknum, length, arg);
		tuplesort_putotuple(sortstate, tup);
		pfree(tup.data);

		offset += length;
		chunknum++;
		data_size -= length;
	}
}

static OBTreeModifyCallbackAction
o_update_callback(BTreeDescr *descr,
				  OTuple tup, OTuple *newtup, OXid oxid,
				  OTupleXactInfo xactInfo,
				  UndoLocation location, RowLockMode *lock_mode,
				  BTreeLocationHint *hint, void *arg)
{
	return OBTreeCallbackActionUpdate;
}

static OBTreeModifyCallbackAction
o_update_deleted_callback(BTreeDescr *descr,
						  OTuple tup, OTuple *newtup, OXid oxid,
						  OTupleXactInfo xactInfo,
						  BTreeLeafTupleDeletedStatus deleted,
						  UndoLocation location, RowLockMode *lock_mode,
						  BTreeLocationHint *hint, void *arg)
{
	return OBTreeCallbackActionUpdate;
}

static OBTreeModifyCallbackAction
o_delete_callback(BTreeDescr *descr,
				  OTuple tup, OTuple *newtup, OXid oxid,
				  OTupleXactInfo xactInfo, UndoLocation location,
				  RowLockMode *lock_mode, BTreeLocationHint *hint, void *arg)
{
	return OBTreeCallbackActionDelete;
}

bool
generic_toast_update_optional_wal(ToastAPI *api, void *key, Pointer data,
								  Size data_size, OXid oxid, CommitSeqNo csn,
								  void *arg, bool wal)
{
	BTreeDescr *desc = api->getBTreeDesc(arg);
	int			max_length = api->getMaxChunkSize(key, arg);
	uint32		offset = 0,
				length;
	uint32		chunknum = 0;
	bool		success = true;
	BTreeModifyCallbackInfo callbackInfo = {
		.waitCallback = NULL,
		.modifyDeletedCallback = o_update_deleted_callback,
		.modifyCallback = o_update_callback,
		.needsUndoForSelfCreated = false,
		.arg = NULL
	};

	Assert(data_size > 0);

	if (max_length == 0)
		return false;

	while (data_size > 0)
	{
		OBTreeModifyResult result;
		OTuple		tup;

		if (data_size < max_length)
		{
			length = data_size;
		}
		else
		{
			length = max_length;
		}

		tup = api->createTuple(key, data, offset, chunknum, length, arg);

		result = o_btree_modify(desc, BTreeOperationInsert,
								tup, BTreeKeyLeafTuple,
								key, BTreeKeyBound,
								oxid, csn, RowLockUpdate,
								NULL, &callbackInfo);

		if (result != OBTreeModifyResultInserted && result != OBTreeModifyResultUpdated)
		{
			pfree(tup.data);
			return false;
		}

		if (desc->storageType == BTreeStoragePersistence && wal)
		{
			uint8		rec_type;
			uint32		version = GET_BTREE_VERSION(api, arg);
			uint32		base_version = GET_BASE_BTREE_VERSION(api, arg);

			rec_type = (result == OBTreeModifyResultUpdated) ? WAL_REC_UPDATE :
				WAL_REC_INSERT;
			add_modify_wal_record(rec_type, desc, tup,
								  o_btree_len(desc, tup, OTupleLength), REPLICA_IDENTITY_DEFAULT, version, base_version);
		}

		offset += length;
		chunknum++;
		data_size -= length;
	}

	/*
	 * There might be tailing tuples.  We need to delete them.
	 */
	api->updateKey(key, chunknum, arg);
	(void) generic_toast_delete_optional_wal(api, key, oxid, csn, arg, wal);

	return success;
}

bool
generic_toast_update(ToastAPI *api, void *key, Pointer data, Size data_size,
					 OXid oxid, CommitSeqNo csn, void *arg)
{
	return generic_toast_update_optional_wal(api, key, data, data_size, oxid,
											 csn, arg, true);
}

bool
generic_toast_delete_optional_wal(ToastAPI *api, void *key, OXid oxid,
								  CommitSeqNo csn, void *arg, bool wal)
{
	BTreeDescr *desc = api->getBTreeDesc(arg);
	void	   *nextKey;
	BTreeIterator *it;
	bool		deleted = false;
	BTreeModifyCallbackInfo callbackInfo = {
		.waitCallback = NULL,
		.modifyDeletedCallback = NULL,
		.modifyCallback = o_delete_callback,
		.needsUndoForSelfCreated = false,
		.arg = NULL
	};

	nextKey = api->getNextKey(key, arg);
	it = o_btree_iterator_create(desc, key, BTreeKeyBound,
								 &o_in_progress_snapshot, ForwardScanDirection);

	do
	{
		BTreeLocationHint hint;
		OTuple		walKey;
		OTuple		tuple;
		uint32		chunknum;
		OTuple		nullTup;

		tuple = o_btree_iterator_fetch(it, NULL, nextKey, BTreeKeyBound, false, &hint);

		/* if tuple not found */
		if (O_TUPLE_IS_NULL(tuple))
			break;

		chunknum = api->getTupleChunknum(tuple, arg);
		api->updateKey(key, chunknum, arg);

		O_TUPLE_SET_NULL(nullTup);
		if (o_btree_modify(desc, BTreeOperationDelete,
						   nullTup, BTreeKeyNone,
						   key, BTreeKeyBound, oxid, csn, RowLockUpdate,
						   &hint, &callbackInfo) != OBTreeModifyResultDeleted)
		{
			elog(ERROR, "Unexpected missing TOAST chunk");
		}
		else
		{
			deleted = true;
		}

		if (desc->storageType == BTreeStoragePersistence && wal)
		{
			uint32		version = GET_BTREE_VERSION(api, arg);
			uint32		base_version = GET_BASE_BTREE_VERSION(api, arg);

			if (!api->deleteLogFullTuple)
			{
				bool		key_allocated;

				walKey = o_btree_tuple_make_key(desc, tuple, NULL, true,
												&key_allocated);

				add_modify_wal_record(WAL_REC_DELETE, desc, walKey,
									  o_btree_len(desc, walKey, OKeyLength), REPLICA_IDENTITY_DEFAULT, version, base_version);
				if (key_allocated)
					pfree(walKey.data);
			}
			else
			{
				add_modify_wal_record(WAL_REC_DELETE, desc, tuple,
									  o_btree_len(desc, tuple, OTupleLength), REPLICA_IDENTITY_DEFAULT, version, base_version);
			}
		}

		pfree(tuple.data);
	} while (true);

	btree_iterator_free(it);

	return deleted;
}

bool
generic_toast_delete(ToastAPI *api, void *key, OXid oxid, CommitSeqNo csn,
					 void *arg)
{
	return generic_toast_delete_optional_wal(api, key, oxid, csn, arg, true);
}

static Pointer
generic_toast_get(ToastAPI *api, void *key, Size data_size,
				  OSnapshot *o_snapshot, void *arg)
{
	BTreeDescr *desc = api->getBTreeDesc(arg);
	BTreeIterator *it;
	void	   *nextKey;
	int			max_length = api->getMaxChunkSize(key, arg);
	Size		actual_size;
	uint32		expected_chunknum = 0;
	Pointer		data;

	nextKey = api->getNextKey(key, arg);

	it = o_btree_iterator_create(desc, key, BTreeKeyBound,
								 o_snapshot, ForwardScanDirection);
	if (api->fetchCallback)
		o_btree_iterator_set_callback(it, api->fetchCallback, (void *) key);

	data = palloc(data_size);
	actual_size = 0;

	do
	{
		OTuple		tup;
		int			iter_data_size;
		uint32		chunknum;

		tup = o_btree_iterator_fetch(it, NULL, nextKey, BTreeKeyBound, false, NULL);

		/* if tuple not found */
		if (O_TUPLE_IS_NULL(tup))
			break;

		chunknum = api->getTupleChunknum(tup, arg);
		if (chunknum != expected_chunknum)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg_internal("unexpected chunk number %d (expected %d)",
									 chunknum, expected_chunknum)));

		iter_data_size = api->getTupleDataSize(tup, arg);

		if (iter_data_size > max_length)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg_internal("unexpected chunk size %d (maximum %d) in chunk %d",
									 iter_data_size, max_length,
									 chunknum)));

		if (actual_size + iter_data_size > data_size)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg_internal("unexpected chunk size %d in chunk %d (total %zu, expected %zu)",
									 iter_data_size, chunknum,
									 actual_size + iter_data_size,
									 data_size)));

		memcpy(data + actual_size,
			   api->getTupleData(tup, arg),
			   iter_data_size);
		pfree(tup.data);

		actual_size += iter_data_size;
		expected_chunknum++;

		if (actual_size >= data_size)
			break;
	} while (true);

	btree_iterator_free(it);

	if (actual_size != data_size)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg_internal("missing chunk number %d (got %zu bytes, expected %zu)",
								 expected_chunknum, actual_size,
								 data_size)));

	return data;
}

/*
 * Common code for
 * generic_toast_get_any_with_callback and generic_toast_get_any_with_key
 */
static Pointer
generic_toast_get_any_common(ToastAPI *api,
							 Pointer key,
							 Size *data_size,
							 OSnapshot *o_snapshot,
							 void *arg,
							 BTreeIterator *it,
							 Pointer *found_key)
{
	Pointer		nextKey;
	OTuple		tuple;
	StringInfoData str;
	int			max_length = api->getMaxChunkSize(key, arg);
	uint32		expected_chunknum = 0;

	nextKey = api->getNextKey(key, arg);

	*data_size = 0;

	do
	{
		uint32		chunk_size;
		uint32		chunknum;

		tuple = o_btree_iterator_fetch(it, NULL, nextKey, BTreeKeyBound, false, NULL);

		/* if tuple not found */
		if (O_TUPLE_IS_NULL(tuple))
			break;

		if (*data_size == 0)
		{
			initStringInfo(&str);
			if (found_key)
			{
				Size		key_size = api->getKeySize(arg);

				*found_key = palloc(key_size);
				memcpy(*found_key, tuple.data, key_size);
			}
		}

		chunknum = api->getTupleChunknum(tuple, arg);
		if (chunknum != expected_chunknum)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg_internal("unexpected chunk number %d (expected %d)",
									 chunknum, expected_chunknum)));

		chunk_size = api->getTupleDataSize(tuple, arg);
		if ((int) chunk_size > max_length)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg_internal("unexpected chunk size %d (maximum %d) in chunk %d",
									 (int) chunk_size, max_length,
									 chunknum)));

		appendBinaryStringInfo(&str, api->getTupleData(tuple, arg),
							   chunk_size);
		*data_size += chunk_size;
		pfree(tuple.data);
		expected_chunknum++;
	} while (true);

	if (*data_size == 0)
		return NULL;

	return str.data;
}

/*
 * Queries TOAST chunks by `key`, assembles result and returns it.  The size
 * of result is set to `*data_size`.  If `fetchCallback` and `callback_arg`
 * are provided, then they are passed to the iterator and, in turn, to
 * o_find_tuple_version().
 *
 * The result is allocated in the current memory context.  It's caller's
 * responsibility to free it.
 */
Pointer
generic_toast_get_any_with_callback(ToastAPI *api, Pointer key,
									Size *data_size, OSnapshot *o_snapshot,
									void *arg,
									TupleFetchCallback fetchCallback,
									void *callback_arg)
{
	BTreeDescr *desc = api->getBTreeDesc(arg);
	BTreeIterator *it;
	Pointer		data;

	it = o_btree_iterator_create(desc, key, BTreeKeyBound,
								 o_snapshot, ForwardScanDirection);
	if (fetchCallback && callback_arg)
		o_btree_iterator_set_callback(it, fetchCallback, callback_arg);

	data = generic_toast_get_any_common(api, key, data_size,
										o_snapshot, arg, it, NULL);

	btree_iterator_free(it);

	return data;
}

/*
 * Queries TOAST chunks by `key`, assembles the result, and returns it.
 * The size of the result is set to `*data_size`.  If `found_key` is not NULL,
 * then the copy of a key from the first chunk is returned as `*found_key`.
 *
 * Both result and `*found_key` are allocated in the current memory context.
 * It's the caller's responsibility to free them.
 */
Pointer
generic_toast_get_any_with_key(ToastAPI *api, void *key, Size *data_size,
							   OSnapshot *o_snapshot, void *arg, Pointer *found_key)
{
	BTreeDescr *desc = api->getBTreeDesc(arg);
	BTreeIterator *it;
	Pointer		data;

	it = o_btree_iterator_create(desc, key, BTreeKeyBound,
								 o_snapshot, ForwardScanDirection);
	if (api->fetchCallback && found_key && *found_key)
		o_btree_iterator_set_callback(it, api->fetchCallback, (void *) *found_key);

	data = generic_toast_get_any_common(api, key, data_size, o_snapshot, arg, it,
										found_key);

	btree_iterator_free(it);

	return data;
}

/*
 * Queries TOAST chunks by `key`, assembles the result, and returns it.
 * The size of the result is set to `*data_size`.
 *
 * The result is allocated in the current memory context.  It's the caller's
 * responsibility to free it.
 */
Pointer
generic_toast_get_any(ToastAPI *api, void *key, Size *data_size,
					  OSnapshot *o_snapshot, void *arg)
{
	return generic_toast_get_any_with_key(api, key, data_size, o_snapshot, arg, NULL);
}

bool
o_toast_insert(OTableDescr *descr, OTuple pk, uint16 attn,
			   Pointer data, Size data_size,
			   OXid oxid, CommitSeqNo csn)
{
	OToastKey	tkey;
	bool		result;
	OTableToastArg arg = {GET_PRIMARY(descr), descr->toast, descr->version};

	Assert(ORelOidsIsEqual(descr->toast->tableOids, descr->oids));

	tkey.pk_tuple = pk;
	tkey.attnum = attn;
	tkey.chunknum = 0;

	Assert(descr->toast->desc.type == oIndexToast);

	if (tableGetMaxChunkSize(&tkey, &arg) == 0)
		o_btree_check_size_of_tuple(O_BTREE_MAX_TUPLE_SIZE + 1,
									NameStr(GET_PRIMARY(descr)->name),
									false);

	result = generic_toast_insert(&tableToastAPI, &tkey, data,
								  data_size, oxid, csn, &arg);

	return result;
}

/*
 * Max chunks per sub-batch in o_toast_multi_insert: batched insert
 * pre-allocates every chunk tuple in Phase 1 and holds them all until
 * Phase 4 WAL. Without a limit, a large-TOAST COPY can reserve much
 * transient memory. Processing in sub-batches keeps that peak
 * bounded by ~max_chunks * chunk_size (~256 KB at 128 chunks, chunk ~ 2 KB).
 */
#define O_TOAST_MULTI_MAX_CHUNKS 128

typedef struct OToastMultiInsertJob
{
	OTuple		pk;
	TupleTableSlot *slot;
	Datum		value;
	Pointer		data;
	Size		size;
	uint32		max_length;
	uint32		nchunks;
	uint16		attnum;
	bool		free;
} OToastMultiInsertJob;

/*
 * Multi-slot TOAST-values insert.  Extract every (pk, attn) job from the
 * slots' to_toast bitmaps, split each job into chunks and drain adjacent
 * chunks into the same TOAST leaf under one lwlock via
 * o_btree_multi_insert_item.  Three-phase shape per sub-batch: expand jobs ->
 * monotone-check-or-sort -> batched insert.
 *
 * WAL is NOT emitted here; the caller must emit per-slot TOAST WAL via
 * o_toast_emit_slot_wal interleaved with PK WAL so that logical decoding sees
 * each row's TOAST chunks before its PK record.
 *
 * Detoasting is deferred to sub-batch processing: only values whose chunks
 * belong to the current sub-batch are detoasted, and they are freed as soon
 * as their job is fully consumed.
 *
 * Jobs are processed in sub-batches of at most O_TOAST_MULTI_MAX_CHUNKS
 * chunks to limit peak transient memory.
 */
void
o_toast_multi_insert_values(Relation rel, OTableDescr *descr,
							TupleTableSlot **slots, int nslots,
							OXid oxid, CommitSeqNo csn)
{
	OIndexDescr *toastd = descr->toast;
	BTreeDescr *tdesc = &toastd->desc;
	OTableToastArg arg = {GET_PRIMARY(descr), toastd, descr->version};
	ToastAPI   *api = &tableToastAPI;
	int			ctid_off = o_idx_ctid_off(GET_PRIMARY(descr));
	OToastMultiInsertJob *jobs = NULL;
	int			njobs = 0;
	int			allocated_jobs = 0;
	int			s,
				i,
				j,
				j_start;
	uint32		chunk_start = 0;
	bool		ok = true;
	char	   *failed_colname = NULL;
	char	   *failed_pk_str = NULL;

	Assert(descr->toast->desc.type == oIndexToast);
	Assert(ORelOidsIsEqual(descr->toast->tableOids, descr->oids));

	/* Collect (pk, attn, data) jobs from slots' to_toast bitmaps. */
	for (s = 0; s < nslots; s++)
	{
		OTableSlot *oslot = (OTableSlot *) slots[s];
		TupleDesc	tupleDesc = slots[s]->tts_tupleDescriptor;
		OTuple		idx_tup;
		bool		key_recorded = false;

		if (oslot->to_toast == NULL)
			continue;

		for (i = 0; i < tupleDesc->natts; i++)
		{
			Assert(oslot->to_toast[i] != ORIOLEDB_TO_TOAST_COMPRESSION_TRIED);
			if (oslot->to_toast[i] != ORIOLEDB_TO_TOAST_ON)
				continue;

			if (!key_recorded)
			{
				idx_tup = tts_orioledb_make_key(slots[s], descr);
				key_recorded = true;
			}

			if (njobs == allocated_jobs)
			{
				allocated_jobs = allocated_jobs ? allocated_jobs * 2 : 32;
				jobs = jobs
					? (OToastMultiInsertJob *) repalloc(jobs, sizeof(OToastMultiInsertJob) * allocated_jobs)
					: (OToastMultiInsertJob *) palloc(sizeof(OToastMultiInsertJob) * allocated_jobs);
			}

			/*
			 * table_multi_insert is only called from COPY, so values are
			 * always inline, never external toast pointers.  This matters
			 * because o_toast_emit_slot_wal re-reads the value for WAL
			 * emission after sub-batch processing frees the detoasted data;
			 * for inline values o_get_src_value is just a pointer return.
			 * This condition should never appear in practice.
			 */
			if (unlikely(VARATT_IS_EXTERNAL(DatumGetPointer(slots[s]->tts_values[i]))))
				elog(ERROR, "unexpected external toast value in multi-insert");
			jobs[njobs].pk = idx_tup;
			jobs[njobs].slot = slots[s];
			jobs[njobs].attnum = i + 1 + ctid_off;
			jobs[njobs].value = slots[s]->tts_values[i];
			jobs[njobs].data = NULL;
			jobs[njobs].size = o_get_src_size(slots[s]->tts_values[i]);
			jobs[njobs].free = false;
			njobs++;
		}
	}

	/* No TOAST_ON columns found; no allocations made yet. */
	if (njobs == 0)
		return;

	o_btree_load_shmem(tdesc);

	for (j = 0; j < njobs; j++)
	{
		OToastKey	tkey;

		tkey.pk_tuple = jobs[j].pk;
		tkey.attnum = jobs[j].attnum;
		tkey.chunknum = 0;

		Assert(jobs[j].size > 0);
		jobs[j].max_length = api->getMaxChunkSize(&tkey, &arg);
		jobs[j].nchunks = (jobs[j].size + jobs[j].max_length - 1) / jobs[j].max_length;
	}

	/*
	 * Process jobs in sub-batches of at most O_TOAST_MULTI_MAX_CHUNKS chunks.
	 * Each iteration runs the full four-phase insert cycle (expand -> sort ->
	 * batched leaf insert -> WAL) for one sub-batch.
	 */
	j_start = 0;
	while (ok && j_start < njobs)
	{
		int			next_job = j_start;
		uint32		next_chunk = chunk_start;
		int			sub_total;
		OTuple	   *tuples;
		LocationIndex *tuplens;
		OToastKey  *chunkkeys;
		Pointer    *keyptrs;
		OTuple	   *use_tuples;
		LocationIndex *use_tuplens;
		Pointer    *use_keyptrs;
		int		   *idx;
		OBTreeFindPageContext ctx;
		int			pos;

		tuples = (OTuple *) palloc(sizeof(OTuple) * O_TOAST_MULTI_MAX_CHUNKS);
		tuplens = (LocationIndex *) palloc(sizeof(LocationIndex) * O_TOAST_MULTI_MAX_CHUNKS);
		chunkkeys = (OToastKey *) palloc(sizeof(OToastKey) * O_TOAST_MULTI_MAX_CHUNKS);
		keyptrs = (Pointer *) palloc(sizeof(Pointer) * O_TOAST_MULTI_MAX_CHUNKS);

		/* Phase 1: expand every chunk into the parallel arrays. */
		pos = 0;
		while (next_job < njobs && pos < O_TOAST_MULTI_MAX_CHUNKS)
		{
			Size		remaining;
			uint32		offset;
			uint32		max_length = jobs[next_job].max_length;

			/* Pointer return, no allocation: inline guard above. */
			if (jobs[next_job].data == NULL)
			{
				Datum		val;

				val = o_get_src_value(jobs[next_job].value, &jobs[next_job].free);
				jobs[next_job].data = DatumGetPointer(val);
			}

			offset = next_chunk * max_length;
			remaining = jobs[next_job].size - offset;

			while (remaining > 0 && pos < O_TOAST_MULTI_MAX_CHUNKS)
			{
				int			length = (remaining < max_length) ? remaining : max_length;
				OToastKey  *ckey = &chunkkeys[pos];

				ckey->pk_tuple = jobs[next_job].pk;
				ckey->attnum = jobs[next_job].attnum;
				ckey->chunknum = next_chunk;

				tuples[pos] = api->createTuple((void *) ckey,
											   jobs[next_job].data, offset, next_chunk,
											   length, &arg);
				tuplens[pos] = o_btree_len(tdesc, tuples[pos], OTupleLength);
				keyptrs[pos] = (Pointer) ckey;

				offset += length;
				next_chunk++;
				remaining -= length;
				pos++;
			}
			if (remaining == 0)
			{
				next_job++;
				next_chunk = 0;
			}
		}
		sub_total = pos;

		/*
		 * Phase 2: monotone-verify; fall back to a permutation sort on the
		 * first out-of-order pair.  Same rationale as o_tbl_multi_insert's
		 * Phase 2 -- the leaf probe detects "past hikey" but not "before
		 * lokey".
		 */
		use_tuples = tuples;
		use_tuplens = tuplens;
		use_keyptrs = keyptrs;
		idx = NULL;

		if (multi_insert_prepare_sort_if_needed(tdesc, keyptrs, sub_total, &idx))
		{
			OTuple	   *sorted_tuples;
			LocationIndex *sorted_tuplens;
			Pointer    *sorted_keyptrs;

			sorted_tuples = (OTuple *) palloc(sizeof(OTuple) * sub_total);
			sorted_tuplens = (LocationIndex *) palloc(sizeof(LocationIndex) * sub_total);
			sorted_keyptrs = (Pointer *) palloc(sizeof(Pointer) * sub_total);
			for (i = 0; i < sub_total; i++)
			{
				sorted_tuples[i] = tuples[idx[i]];
				sorted_tuplens[i] = tuplens[idx[i]];
				sorted_keyptrs[i] = keyptrs[idx[i]];
			}
			use_tuples = sorted_tuples;
			use_tuplens = sorted_tuplens;
			use_keyptrs = sorted_keyptrs;
			pfree(idx);
		}

		/* Phase 3: drain sorted chunks into TOAST leaves. */
		init_page_find_context(&ctx, tdesc, COMMITSEQNO_INPROGRESS,
							   BTREE_PAGE_FIND_MODIFY | BTREE_PAGE_FIND_FIX_LEAF_SPLIT);

		i = 0;
		while (i < sub_total)
		{
			OFindPageResult fr PG_USED_FOR_ASSERTS_ONLY;
			BTreeLeafProbeResult result;
			int			n;
			int			remaining = sub_total - i;
			int			batch_size;

			batch_size = multi_insert_prepare_batch(tdesc->undoType,
													use_tuplens + i, remaining);
			ppool_reserve_pages(tdesc->ppool, PPOOL_RESERVE_INSERT, 2);

			fr = find_page(&ctx, use_keyptrs[i], BTreeKeyBound, 0);
			Assert(fr == OFindPageResultSuccess);

			n = o_btree_multi_insert_item(&ctx,
										  use_tuples + i, use_tuplens + i,
										  use_keyptrs + i, BTreeKeyBound,
										  batch_size,
										  oxid, RowLockUpdate,
										  NULL, NULL, &result);
			i += n;

			if (i >= sub_total)
				break;

			if (result == BTreeLeafProbeHikeyCrossed ||
				result == BTreeLeafProbeFits)
				continue;

			/*
			 * NoFit / Duplicate: slow-path a single chunk via o_btree_modify.
			 * Matches the per-chunk contract of generic_toast_insert -- if
			 * that returns anything but Inserted the caller sees the same
			 * false result as before.
			 */
			if (o_btree_modify(tdesc, BTreeOperationInsert,
							   use_tuples[i], BTreeKeyLeafTuple,
							   use_keyptrs[i], BTreeKeyBound,
							   oxid, csn, RowLockUpdate,
							   NULL, &nullCallbackInfo) != OBTreeModifyResultInserted)
			{
				{
					OToastKey  *fkey = (OToastKey *) use_keyptrs[i];
					int			col = fkey->attnum - 1 - ctid_off;

					failed_colname = pstrdup(NameStr(TupleDescAttr(
																   RelationGetDescr(rel), col)->attname));
					for (int fj = j_start; fj <= Min(next_job, njobs - 1); fj++)
					{
						if (jobs[fj].pk.data == fkey->pk_tuple.data &&
							jobs[fj].attnum == fkey->attnum)
						{
							failed_pk_str = tss_orioledb_print_idx_key(
																	   jobs[fj].slot, GET_PRIMARY(descr));
							break;
						}
					}
				}
				ok = false;
				i++;
				break;
			}
			i++;
		}

		if (tdesc->undoType != UndoLogNone)
			release_undo_size(tdesc->undoType);
		ppool_release_reserved(tdesc->ppool, PPOOL_RESERVE_INSERT_MASK);

		if (use_tuples != tuples)
		{
			pfree(use_tuples);
			pfree(use_tuplens);
			pfree(use_keyptrs);
		}

		for (i = 0; i < sub_total; i++)
			pfree(tuples[i].data);
		pfree(tuples);
		pfree(tuplens);
		pfree(chunkkeys);
		pfree(keyptrs);

		/* No-op while the inline guard holds; kept as safety net. */
		for (i = j_start; i < next_job; i++)
		{
			if (jobs[i].free)
			{
				pfree(jobs[i].data);
				jobs[i].data = NULL;
				jobs[i].free = false;
			}
		}

		j_start = next_job;
		chunk_start = next_chunk;
	}

	/* No-op while the inline guard holds; kept as safety net. */
	for (i = 0; i < njobs; i++)
	{
		if (jobs[i].data && jobs[i].free)
			pfree(jobs[i].data);
	}
	for (i = 0; i < njobs; i++)
	{
		if (i == 0 || jobs[i].pk.data != jobs[i - 1].pk.data)
			pfree(jobs[i].pk.data);
	}

	pfree(jobs);

	if (!ok)
		ereport(ERROR,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("Unable to insert TOASTable value in \"%s\"",
						RelationGetRelationName(rel)),
				 errdetail("Column \"%s\" of the row with primary key %s.",
						   failed_colname ? failed_colname : "unknown",
						   failed_pk_str ? failed_pk_str : "unknown")));
}

/*
 * Emit per-slot TOAST WAL records.  Re-creates chunk tuples and emits
 * WAL_REC_INSERT for each, matching the per-chunk contract of
 * generic_toast_insert.  Must be called per-slot before the slot's PK WAL
 * so that logical decoding sees TOAST chunks before the PK row.
 */
void
o_toast_emit_slot_wal(OTableDescr *descr, TupleTableSlot *slot)
{
	OTableSlot *oslot = (OTableSlot *) slot;
	TupleDesc	tupleDesc = slot->tts_tupleDescriptor;
	OIndexDescr *toastd = descr->toast;
	BTreeDescr *tdesc = &toastd->desc;
	OTableToastArg arg = {GET_PRIMARY(descr), toastd, descr->version};
	ToastAPI   *api = &tableToastAPI;
	int			ctid_off = o_idx_ctid_off(GET_PRIMARY(descr));
	OTuple		idx_tup;
	int			i;

	if (tdesc->storageType != BTreeStoragePersistence)
		return;
	if (oslot->to_toast == NULL)
		return;

	idx_tup = tts_orioledb_make_key(slot, descr);

	for (i = 0; i < tupleDesc->natts; i++)
	{
		OToastKey	tkey;
		Datum		value;
		Pointer		p;
		bool		free;
		Size		sz;

		if (oslot->to_toast[i] != ORIOLEDB_TO_TOAST_ON)
			continue;

		/* Pointer return, no allocation: inline guard in multi-insert. */
		value = o_get_src_value(slot->tts_values[i], &free);
		p = DatumGetPointer(value);
		sz = toast_datum_size(value);

		tkey.pk_tuple = idx_tup;
		tkey.attnum = i + 1 + ctid_off;
		tkey.chunknum = 0;

		generic_toast_emit_wal(api, &tkey, tdesc, p, sz, &arg);

		if (free)
			pfree(p);
	}
	pfree(idx_tup.data);
}

void
o_toast_sort_add(OTableDescr *descr, OTuple pk, uint16 attn,
				 Pointer data, Size data_size,
				 Tuplesortstate *sortstate)
{
	OToastKey	tkey;
	OTableToastArg arg = {GET_PRIMARY(descr), descr->toast, O_TABLE_INVALID_VERSION};

	tkey.pk_tuple = pk;
	tkey.attnum = attn;
	tkey.chunknum = 0;

	Assert(descr->toast->desc.type == oIndexToast);

	if (tableGetMaxChunkSize(&tkey, &arg) == 0)
		o_btree_check_size_of_tuple(O_BTREE_MAX_TUPLE_SIZE + 1,
									NameStr(GET_PRIMARY(descr)->name),
									false);

	generic_toast_sort_add(&tableToastAPI, (Pointer) &tkey, data,
						   data_size, sortstate, &arg);

}

bool
o_toast_delete(OTableDescr *descr,
			   OTuple pk, uint16 attn,
			   OXid oxid, CommitSeqNo csn)
{
	OToastKey	tkey;
	bool		result;
	OTableToastArg arg = {GET_PRIMARY(descr), descr->toast, descr->version};

	Assert(ORelOidsIsEqual(descr->toast->tableOids, descr->oids));

	tkey.pk_tuple = pk;
	tkey.attnum = attn;
	tkey.chunknum = 0;

	Assert(descr->toast->desc.type == oIndexToast);

	result = generic_toast_delete(&tableToastAPI, (Pointer) &tkey,
								  oxid, csn, &arg);

	return result;
}

static Pointer
o_toast_get(OTableDescr *descr,
			OTuple pk, uint16 attn,
			Size data_size, OSnapshot *o_snapshot)
{
	OToastKey	tkey;
	Pointer		result;
	OTableToastArg arg = {GET_PRIMARY(descr), descr->toast, O_TABLE_INVALID_VERSION};

	tkey.pk_tuple = pk;
	tkey.attnum = attn;
	tkey.chunknum = 0;

	Assert(descr->toast->desc.type == oIndexToast);

	result = generic_toast_get(&tableToastAPI, (Pointer) &tkey, data_size,
							   o_snapshot, &arg);

	return result;
}

static OTuple
o_create_toast_tuple(OToastKey tkey, Pointer data_ptr, Size data_length,
					 OTableToastArg *arg)
{
	Datum		key[INDEX_MAX_KEYS + TOAST_LEAF_FIELDS_NUM];
	bool		isnull[INDEX_MAX_KEYS + TOAST_LEAF_FIELDS_NUM] = {false};
	OTuple		result;
	int			i,
				natts;
	bytea	   *data;

	natts = arg->pk->nonLeafTupdesc->natts;
	for (i = 0; i < natts; i++)
	{
		int			attnum = i + 1;

		key[i] = o_fastgetattr(tkey.pk_tuple, attnum,
							   arg->pk->nonLeafTupdesc,
							   &arg->pk->nonLeafSpec,
							   &isnull[i]);
	}
	data = (bytea *) palloc(VARHDRSZ + data_length);
	memcpy(VARDATA(data), data_ptr, data_length);
	SET_VARSIZE(data, VARHDRSZ + data_length);
	key[natts] = tkey.attnum;
	key[natts + 1] = tkey.chunknum;
	key[natts + 2] = PointerGetDatum(data);

	result = o_form_tuple(arg->toast->leafTupdesc,
						  &arg->toast->leafSpec,
						  o_tuple_get_version(tkey.pk_tuple),
						  key, isnull, NULL);
	pfree(data);

	return result;
}

static OTuple
o_create_toast_key(OToastKey tkey,
				   OTableToastArg *arg)
{
	Datum		key[INDEX_MAX_KEYS + TOAST_LEAF_FIELDS_NUM];
	bool		isnull[INDEX_MAX_KEYS + TOAST_LEAF_FIELDS_NUM] = {false};
	int			i,
				natts;

	memset(isnull, 0, sizeof(isnull));

	natts = arg->pk->nonLeafTupdesc->natts;
	for (i = 0; i < natts; i++)
	{
		int			attnum = i + 1;

		key[i] = o_fastgetattr(tkey.pk_tuple, attnum,
							   arg->pk->nonLeafTupdesc,
							   &arg->pk->nonLeafSpec,
							   &isnull[i]);
	}
	key[natts] = tkey.chunknum;
	key[natts + 1] = tkey.attnum;

	return o_form_tuple(arg->toast->nonLeafTupdesc,
						&arg->toast->nonLeafSpec,
						o_tuple_get_version(tkey.pk_tuple),
						key, isnull, NULL);
}

bool
o_toast_equal(BTreeDescr *primary, Datum left, Datum right)
{
	OToastExternal left_ote,
				right_ote;

	if (!VARATT_IS_EXTERNAL_ORIOLEDB(DatumGetPointer(left)) ||
		!VARATT_IS_EXTERNAL_ORIOLEDB(DatumGetPointer(right)))
	{
		/* left or right is not orioledb TOAST value */
		return false;
	}

	if (left == right)
	{
		/* easy case: it's same pointers */
		return true;
	}

	memcpy(&left_ote,
		   VARDATA_EXTERNAL(DatumGetPointer(left)),
		   O_TOAST_EXTERNAL_SZ);
	memcpy(&right_ote,
		   VARDATA_EXTERNAL(DatumGetPointer(right)),
		   O_TOAST_EXTERNAL_SZ);

	if (left_ote.datoid != right_ote.datoid ||
		left_ote.relid != right_ote.relid ||
		left_ote.relnode != right_ote.relnode)
	{
		/* values are not from the same index */
		return false;
	}

	if (left_ote.raw_size != right_ote.raw_size ||
		left_ote.toasted_size != right_ote.toasted_size ||
		left_ote.data_size != right_ote.data_size)
	{
		/* sizes are not equal */
		return false;
	}

	if (left_ote.attnum != right_ote.attnum ||
		left_ote.csn != right_ote.csn)
	{
		/* it's a different attribute */
		return false;
	}

	/* now we can make final check: compare primary keys */
	if (left_ote.formatFlags != right_ote.formatFlags)
		return false;

	return memcmp(VARDATA_EXTERNAL(DatumGetPointer(left)) + O_TOAST_EXTERNAL_SZ,
				  VARDATA_EXTERNAL(DatumGetPointer(right)) + O_TOAST_EXTERNAL_SZ,
				  left_ote.data_size) == 0;
}

Datum
o_get_raw_value(Datum value, bool *free)
{
	struct varlena *tmp,
			   *result;

	result = (struct varlena *) DatumGetPointer(value);
	*free = false;

	if (VARATT_IS_EXTERNAL(DatumGetPointer(value)))
	{
		if (VARATT_IS_EXTERNAL_ORIOLEDB(DatumGetPointer(value)))
		{
			result = o_detoast(result);
			*free = true;
			Assert(result != NULL);
		}
		else
		{
			result = detoast_attr(result);
			*free = true;
		}
	}

	if (VARATT_IS_COMPRESSED(result))
	{
		tmp = result;
		result = toast_decompress_datum(tmp);
		if (*free)
			pfree(tmp);
		*free = true;
	}

	Assert(VARSIZE_ANY_EXHDR(result) == o_get_raw_size(value));
	return PointerGetDatum(result);
}

Datum
o_get_src_value(Datum value, bool *free)
{
	struct varlena *result;

	result = (struct varlena *) DatumGetPointer(value);
	*free = false;

	if (VARATT_IS_EXTERNAL(DatumGetPointer(value)))
	{
		if (VARATT_IS_EXTERNAL_ORIOLEDB(DatumGetPointer(value)))
		{
			result = o_detoast(result);
			Assert(result != NULL);
		}
		else
		{
			result = detoast_external_attr(result);
		}
		*free = true;
	}

	Assert(VARSIZE_ANY(result) == o_get_src_size(value));
	return PointerGetDatum(result);
}

void
o_toast_key_print(BTreeDescr *desc, StringInfo buf, OTuple tup, Pointer arg)
{
	TuplePrintOpaque *opaque = (TuplePrintOpaque *) arg;

	toast_tuple_print(opaque->keyDesc, opaque->keySpec, opaque->keyOutputFns,
					  buf, tup, opaque->values, opaque->nulls, false, false);
}

void
o_toast_tup_print(BTreeDescr *desc, StringInfo buf, OTuple tup, Pointer arg)
{
	TuplePrintOpaque *opaque = (TuplePrintOpaque *) arg;

	toast_tuple_print(opaque->desc, opaque->spec, opaque->outputFns, buf,
					  tup, opaque->values, opaque->nulls, true, opaque->printRowVersion);
}

Datum
create_o_toast_external(OTableDescr *descr,
						OTuple idx_tup,
						AttrNumber attnum,
						OToastValue *toasted,
						CommitSeqNo csn)
{
	Pointer		result;
	OIndexDescr *id = GET_PRIMARY(descr);
	OToastExternal ote;
	uint32		tupSize = o_tuple_size(idx_tup, &id->nonLeafSpec);

	result = palloc0(VARHDRSZ_EXTERNAL + O_TOAST_EXTERNAL_SZ + tupSize);

	SET_VARTAG_EXTERNAL(result, VARTAG_ORIOLEDB);

	memset(&ote, 0, sizeof(ote));
	ote.raw_size = toasted->raw_size;
	ote.toasted_size = toasted->toasted_size;
	ote.datoid = descr->oids.datoid;
	ote.relid = descr->oids.reloid;
	ote.relnode = descr->oids.relnode;
	ote.csn = csn;
	ote.attnum = attnum;
	ote.data_size = tupSize;
	ote.formatFlags = idx_tup.formatFlags;
	ote.formatFlags |= toasted->compression << ORIOLEDB_EXT_FORMAT_FLAGS_BITS;

	memcpy(VARDATA_EXTERNAL(result), &ote, sizeof(ote));
	memcpy(VARDATA_EXTERNAL(result) + O_TOAST_EXTERNAL_SZ, idx_tup.data, tupSize);
	return PointerGetDatum(result);
}

static void
toast_tuple_print(TupleDesc tupDesc, OTupleFixedFormatSpec *spec,
				  FmgrInfo *outputFns, StringInfo buf,
				  OTuple tup, Datum *values, bool *nulls, bool is_tuple,
				  bool printRowVersion)
{
	int			attnum,
				i,
				chunkn_pos,
				attn_pos,
				datasz_pos;
	int			pk_natts = tupDesc->natts - (is_tuple ? TOAST_LEAF_FIELDS_NUM
											 : TOAST_NON_LEAF_FIELDS_NUM);

	appendStringInfo(buf, "(");
	if (printRowVersion)
		appendStringInfo(buf, "(%u) ", o_tuple_get_version(tup));
	appendStringInfo(buf, "PK: (");
	for (i = 0; i < pk_natts; i++)
	{
		if (i > 0)
			appendStringInfo(buf, ", ");
		attnum = i + 1;
		values[i] = o_fastgetattr(tup, attnum, tupDesc, spec, &nulls[i]);
		if (nulls[i])
			appendStringInfo(buf, "null");
		else
			appendStringInfo(buf, "'%s'",
							 OutputFunctionCall(&outputFns[i], values[i]));
	}
	appendStringInfo(buf, "), ");

	chunkn_pos = pk_natts + CHUNKN_POS - 1;
	attn_pos = pk_natts + ATTN_POS - 1;
	values[attn_pos] = o_fastgetattr(tup, pk_natts + ATTN_POS, tupDesc, spec,
									 &nulls[attn_pos]);
	values[chunkn_pos] = o_fastgetattr(tup, pk_natts + CHUNKN_POS, tupDesc, spec,
									   &nulls[chunkn_pos]);
	if (is_tuple)
	{
		Datum		data;

		datasz_pos = pk_natts + DATA_POS - 1;
		data = o_fastgetattr(tup, pk_natts + DATA_POS, tupDesc, spec,
							 &nulls[datasz_pos]);
		if (!nulls[datasz_pos])
			values[datasz_pos] = UInt32GetDatum(VARSIZE_ANY_EXHDR(DatumGetPointer(data)));
		appendStringInfo(buf, "attnum %hu, chunknum %u, data_length %u",
						 DatumGetUInt16(values[attn_pos]),
						 DatumGetUInt32(values[chunkn_pos]),
						 DatumGetUInt32(values[datasz_pos]));
	}
	else
	{
		appendStringInfo(buf, "attnum %hu, chunknum %u",
						 DatumGetUInt16(values[attn_pos]),
						 DatumGetUInt32(values[chunkn_pos]));
	}
	appendStringInfo(buf, ") ");
}

#ifdef IS_DEV

PG_FUNCTION_INFO_V1(orioledb_test_corrupt_toast);

/*
 * Corrupt toast B-tree page data to trigger detection checks.
 *
 * mode = 'sequence': change the second chunk's chunknum to 999 on the page,
 *                    so the reader sees chunknum 999 when expecting 1
 * mode = 'missing':  change all toast tuples' attnum to 999 on the page,
 *                    so the reader's bounded iteration finds no matching chunks
 *
 * Operates on the first leaf page of the toast tree.
 * Test-only; guarded by IS_DEV.
 */
Datum
orioledb_test_corrupt_toast(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	char	   *mode = text_to_cstring(PG_GETARG_TEXT_PP(1));
	Relation	rel;
	OTableDescr *descr;
	OIndexDescr *toast;
	BTreeDescr *toastDesc;
	OInMemoryBlkno blkno;
	int			chunknum_attno;
	int			attnum_attno;
	int			corrupted = 0;
	bool		corrupt_sequence;

	orioledb_check_shmem();

	if (strcmp(mode, "sequence") == 0)
		corrupt_sequence = true;
	else if (strcmp(mode, "missing") == 0)
		corrupt_sequence = false;
	else
		ereport(ERROR,
				(errmsg("mode must be 'sequence' or 'missing'")));

	rel = relation_open(relid, AccessShareLock);
	descr = relation_get_descr(rel);
	if (!descr)
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("relation oid %u is not orioledb", relid)));

	if (!descr->toast)
		ereport(ERROR,
				(errmsg("relation has no toast tree")));

	toast = descr->toast;
	toastDesc = &toast->desc;

	chunknum_attno = toast->leafTupdesc->natts + CHUNKN_POS - DATA_POS;
	attnum_attno = toast->leafTupdesc->natts + ATTN_POS - DATA_POS;

	o_btree_load_shmem(toastDesc);
	blkno = toastDesc->rootInfo.rootPageBlkno;

	lock_page(blkno);
	while (true)
	{
		Page		p = O_GET_IN_MEMORY_PAGE(blkno);

		if (O_PAGE_IS(p, LEAF))
		{
			BTreePageItemLocator loc;

			BTREE_PAGE_FOREACH_ITEMS(p, &loc)
			{
				OTuple		tup;
				bool		isnull;
				int32		chunknum;

				BTREE_PAGE_READ_LEAF_TUPLE(tup, p, &loc);

				chunknum = DatumGetInt32(o_fastgetattr(tup, chunknum_attno,
													   toast->leafTupdesc,
													   &toast->leafSpec,
													   &isnull));

				if (corrupt_sequence && chunknum == 1)
				{
					OTupleAttrCompact *att;
					Pointer		attr_base;
					int32	   *ptr;

					att = OTupleDescAttrFast(toast->leafTupdesc,
											 chunknum_attno - 1);
					Assert(att->attcacheoff >= 0);
					if (tup.formatFlags & O_TUPLE_FLAGS_FIXED_FORMAT)
						attr_base = tup.data;
					else
						attr_base = tup.data +
							OTupleHeaderDataOff((OTupleHeader) tup.data);
					ptr = (int32 *) (attr_base + att->attcacheoff);
					*ptr = 999;
					corrupted++;
					break;
				}
				else if (!corrupt_sequence)
				{
					OTupleAttrCompact *att;
					Pointer		attr_base;
					int16	   *ptr;

					att = OTupleDescAttrFast(toast->leafTupdesc,
											 attnum_attno - 1);
					Assert(att->attcacheoff >= 0);
					if (tup.formatFlags & O_TUPLE_FLAGS_FIXED_FORMAT)
						attr_base = tup.data;
					else
						attr_base = tup.data +
							OTupleHeaderDataOff((OTupleHeader) tup.data);
					ptr = (int16 *) (attr_base + att->attcacheoff);
					*ptr = 999;
					corrupted++;
				}
			}
			unlock_page(blkno);
			break;
		}
		else
		{
			BTreePageItemLocator loc;
			BTreeNonLeafTuphdr *tuphdr;
			OInMemoryBlkno child;

			BTREE_PAGE_LOCATOR_FIRST(p, &loc);
			tuphdr = (BTreeNonLeafTuphdr *)
				BTREE_PAGE_LOCATOR_GET_ITEM(p, &loc);

			if (!DOWNLINK_IS_IN_MEMORY(tuphdr->downlink))
			{
				unlock_page(blkno);
				ereport(ERROR,
						(errmsg("leftmost child is not in memory")));
			}
			child = DOWNLINK_GET_IN_MEMORY_BLKNO(tuphdr->downlink);
			lock_page(child);
			unlock_page(blkno);
			blkno = child;
		}
	}

	relation_close(rel, AccessShareLock);

	PG_RETURN_INT32(corrupted);
}

#endif							/* IS_DEV */
