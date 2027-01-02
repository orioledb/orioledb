/*-------------------------------------------------------------------------
 *
 * logical.c
 *		Support for logical decoding of OrioleDB tables.
 *
 * Copyright (c) 2024-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/recovery/logical.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "orioledb.h"

#include "btree/page_contents.h"
#include "catalog/sys_trees.h"
#include "recovery/logical.h"
#include "recovery/recovery.h"
#include "recovery/internal.h"
#include "recovery/wal.h"
#include "recovery/wal_reader.h"
#include "tableam/descr.h"
#include "tuple/slot.h"

#include "catalog/pg_tablespace.h"
#include "replication/origin.h"
#include "replication/reorderbuffer.h"
#include "replication/snapbuild.h"
#include "access/toast_compression.h"
#include "access/detoast.h"
#include "tuple/toast.h"

static inline bool FilterByOrigin(LogicalDecodingContext *ctx, RepOriginId origin_id);
static void o_decoding_startup(LogicalDecodingContext *ctx);

static logical_decoding_startup_hook_type prev_decoding_startup_hook = NULL;

/*
 * Copy identity attributes from srcSlot to dstSlot.
 */
static void
tts_copy_identity(TupleTableSlot *srcSlot, TupleTableSlot *dstSlot,
				  OIndexDescr *idx)
{
	int			i;
	int			nattrs = dstSlot->tts_tupleDescriptor->natts;

	slot_getallattrs(srcSlot);

	dstSlot->tts_nvalid = nattrs;
	for (i = 0; i < nattrs; i++)
	{
		dstSlot->tts_isnull[i] = true;
		dstSlot->tts_values[i] = (Datum) 0;
	}

	for (i = 0; i < idx->nonLeafTupdesc->natts; i++)
	{
		int			attnum;

		attnum = idx->tableAttnums[i] - 1;
		if (attnum >= 0)
		{
			dstSlot->tts_values[attnum] = srcSlot->tts_values[attnum];
			dstSlot->tts_isnull[attnum] = srcSlot->tts_isnull[attnum];
		}
		else if (attnum == -1)
		{
			dstSlot->tts_tid = srcSlot->tts_tid;
		}
	}

	dstSlot->tts_flags &= ~TTS_FLAG_EMPTY;
}

/*
 * Saves the heap tuple to the reorder buffer.
 */
static REORDER_BUFFER_TUPLE_TYPE
record_buffer_tuple(ReorderBuffer *reorder, HeapTuple htup, bool freeHtup)
{
	HeapTuple	changeTup;
	REORDER_BUFFER_TUPLE_TYPE result;

#if PG_VERSION_NUM >= 180000
	result = ReorderBufferAllocTupleBuf(reorder, htup->t_len);
#else
	result = ReorderBufferGetTupleBuf(reorder, htup->t_len);
#endif

#if PG_VERSION_NUM >= 170000
	changeTup = result;
#else
	changeTup = &result->tuple;
#endif
	changeTup->t_tableOid = InvalidOid;
	changeTup->t_len = htup->t_len;
	changeTup->t_self = htup->t_self;
	memcpy(changeTup->t_data, htup->t_data, htup->t_len);
	if (freeHtup)
		heap_freetuple(htup);

	return result;
}

/*
 * Saves the tuple from the slot to the reorder buffer.
 */
static REORDER_BUFFER_TUPLE_TYPE
record_buffer_tuple_slot(ReorderBuffer *reorder, TupleTableSlot *slot)
{
	HeapTuple	htup;
	bool		freeHtup;

	htup = ExecFetchSlotHeapTuple(slot, false, &freeHtup);

	return record_buffer_tuple(reorder, htup, freeHtup);
}

/* entry for a hash table we use to map from xid to our transaction state */
typedef struct ReorderBufferTXNByIdEnt
{
	TransactionId xid;
	ReorderBufferTXN *txn;
} ReorderBufferTXNByIdEnt;

static ReorderBufferTXN *
get_reorder_buffer_txn(ReorderBuffer *rb, TransactionId xid)
{
	ReorderBufferTXNByIdEnt *ent;
	bool		found;

	if (TransactionIdIsValid(rb->by_txn_last_xid) &&
		rb->by_txn_last_xid == xid)
		return rb->by_txn_last_txn;

	/* search the lookup table */
	ent = (ReorderBufferTXNByIdEnt *)
		hash_search(rb->by_txn, &xid, HASH_FIND, &found);
	if (found)
		return ent->txn;
	else
		return NULL;
}

/*
 * Convert tuples from the main relation from OrioleDB to heap format with
 * conversion of TOAST pointers to PG format.
 */
static HeapTuple
o_convert_toast_pointers(OTableDescr *descr, OIndexDescr *indexDescr,
						 OTuple tuple)
{
	int			natts = descr->tupdesc->natts;
	Datum	   *old_values = palloc0(natts * sizeof(Datum));
	Datum	   *new_values = palloc0(natts * sizeof(Datum));
	bool	   *isnull = palloc0(natts * sizeof(bool));
	int			ctid_off = 0;

	if (indexDescr->primaryIsCtid)
		ctid_off++;
	if (indexDescr->bridging)
		ctid_off++;

	/*
	 * Decode original tuple. Drop ctid attribute if exists.
	 */
	Assert(descr->toast);
	for (int i = 0; i < natts; i++)
	{
		old_values[i] = o_fastgetattr(tuple, i + ctid_off + 1,
									  indexDescr->leafTupdesc,
									  &indexDescr->leafSpec,
									  &isnull[i]);
		new_values[i] = old_values[i];
	}

	/* Convert TOAST pointers */
	for (int i = 0; i < descr->ntoastable; i++)
	{
		int			toast_attn = descr->toastable[i] - ctid_off;
		struct varlena *old_toastptr;
		struct varlena *new_toastptr;
		OToastValue otv;
		varatt_external ve;

		if (isnull[toast_attn])
		{
			elog(DEBUG4, "NULL attr %u", toast_attn);
			continue;
		}

		old_toastptr = (struct varlena *) DatumGetPointer(old_values[toast_attn]);
		if (old_toastptr == NULL || !VARATT_IS_EXTERNAL(old_toastptr))
		{
			elog(DEBUG4, "NON-toast or empty attr %u", toast_attn);
			continue;
		}

		memcpy(&otv, old_toastptr, sizeof(otv));
		elog(DEBUG4, "reloid: Old toast value: %u toast_attn: %u compression %u, raw_size, %u, toasted_size %u",
			 descr->oids.reloid, toast_attn + 1, otv.compression,
			 otv.raw_size, otv.toasted_size);

		ve.va_rawsize = otv.raw_size + VARHDRSZ;
		ve.va_extinfo = (otv.toasted_size - VARHDRSZ) | (otv.compression << VARLENA_EXTSIZE_BITS);
		ve.va_toastrelid = descr->toast->oids.reloid;

		/*
		 * Key it by the attnum the chunks were logged under, which is the
		 * TOAST tree's key column: 1-based and relative to the leaf tuple.
		 * toast_attn is something else -- an index into the arrays above,
		 * already shifted past the ctid -- so using it here made the pointer
		 * and its chunks disagree by ctid_off, and a table with no primary
		 * key never delivered a TOASTed value at all.
		 */
		ve.va_valueid = ObjectIdGetDatum(descr->toastable[i] + 1 + 8000);

		elog(DEBUG4, "New toast pointer compression: %u rawsize: %u, extinfo_size: %u, toastrelid %u, valueid %u  ",
			 (ve.va_extinfo >> VARLENA_EXTSIZE_BITS), ve.va_rawsize,
			 (ve.va_extinfo & VARLENA_EXTSIZE_MASK),
			 ve.va_toastrelid, ve.va_valueid);

		new_toastptr = palloc0(TOAST_POINTER_SIZE);
		SET_VARTAG_EXTERNAL(new_toastptr, VARTAG_ONDISK);
		memcpy(VARDATA_EXTERNAL(new_toastptr), &ve, sizeof(ve));
		new_values[toast_attn] = PointerGetDatum(new_toastptr);
	}
	return heap_form_tuple(descr->tupdesc, new_values, isnull);
}

static bool
set_snapshot(LogicalDecodingContext *ctx,
			 TransactionId logicalXid, XLogRecPtr changeXLogPtr)
{
	/*
	 * If the reorderbuffer doesn't yet have a snapshot, add one now, it will
	 * be needed to decode the change we're currently processing.
	 */
	if (!ReorderBufferXidHasBaseSnapshot(ctx->reorder, logicalXid))
	{
		Snapshot	snap;

		if (SnapBuildCurrentState(ctx->snapshot_builder) < SNAPBUILD_CONSISTENT)
			return false;

		snap = SnapBuildGetOrBuildSnapshot(ctx->snapshot_builder);
		ReorderBufferSetBaseSnapshot(ctx->reorder, logicalXid,
									 changeXLogPtr,
									 snap);
		snap->active_count++;
	}

	return true;
}

/*
 * Make reorder buffer tuple from OrioleDB tuple. Convert toast pointers is needed.
 *
 * If caller requests force_store_to_slot it warrantied that tuple is also stored into provided
 * heap slot. Also heaptuple filled by this function is left valid as the slot can depend on
 * tuple contents. heaptuple should be freed by the caller but only after the slot is not needed
 * anymore.
 *
 * If store to slot is not requested, HeapTuple is freed inside o_convert_non_toast_tuple() and this
 * function only returns reorder buffer tuple without any side effects.
 */
static REORDER_BUFFER_TUPLE_TYPE
o_convert_non_toast_tuple(ReorderBuffer *reorderbuf, OTableDescr *descr, OIndexDescr *indexDescr, OTuple tuple, bool force_store_to_slot, TupleTableSlot *store_slot, HeapTuple *heaptuple, bool leafTuple)
{
	REORDER_BUFFER_TUPLE_TYPE result;

	if (leafTuple)
	{
		if (descr->ntoastable > 0)
		{
			/*
			 * Primary table can have TOAST pointers. Convert them from Oriole
			 * to heap format
			 */
			elog(DEBUG4, "Convert LEAF NON-TOAST toastable");

			*heaptuple = o_convert_toast_pointers(descr, indexDescr, tuple);
			if (force_store_to_slot)
			{
				/*
				 * Caller should free heaptuple after slot is not needed
				 * anymore
				 */
				ExecForceStoreHeapTuple(*heaptuple, store_slot, false);
				result = record_buffer_tuple(reorderbuf, *heaptuple, false);
			}
			else
				result = record_buffer_tuple(reorderbuf, *heaptuple, true);

			Assert(result);
		}
		else
		{
			/* Primary table without TOASTable attrs */
			elog(DEBUG4, "Convert LEAF NON-TOAST plain");

			tts_orioledb_store_tuple(store_slot, tuple,
									 descr, COMMITSEQNO_INPROGRESS,
									 PrimaryIndexNumber, false,
									 NULL);
			result = record_buffer_tuple_slot(reorderbuf, store_slot);
		}
	}
	else						/* Non-leaf tuple in a primary table can't
								 * have TOAST pointers */
	{
		elog(DEBUG4, "Convert NON-LEAF");
		tts_orioledb_store_non_leaf_tuple(store_slot, tuple,
										  descr, COMMITSEQNO_INPROGRESS,
										  PrimaryIndexNumber, false,
										  NULL);
		result = record_buffer_tuple_slot(reorderbuf, store_slot);
	}

	return result;
}

/* Convert chunk in a TOAST relation from OrioleDB format to reorder buffer (heap) format */
static REORDER_BUFFER_TUPLE_TYPE
o_convert_toast_chunk(ReorderBuffer *reorderbuf, OIndexDescr *indexDescr,
					  OTuple tuple, TupleDescData *o_toast_tupDesc,
					  TupleDescData *heap_toast_tupDesc, OffsetNumber debug_length)
{
	uint16		attnum;
	uint32		chunk_seq;
	uint32		old_chunk_size, /* without header */
				new_chunk_size; /* without header */
	Pointer		old_chunk;
	Pointer		new_chunk = NULL;
	HeapTuple	toasttup;
	Datum		t_values[3];
	bool		t_isnull[3];
	bool		attnum_isnull,
				chunk_seq_isnull;
	int			pk_natts;
	bool		need_to_free = false;
	REORDER_BUFFER_TUPLE_TYPE result;

	Assert(o_toast_tupDesc);
	pk_natts = o_toast_tupDesc->natts - TOAST_LEAF_FIELDS_NUM;
	attnum = (uint16) o_fastgetattr(tuple, pk_natts + ATTN_POS, o_toast_tupDesc, &indexDescr->leafSpec, &attnum_isnull);
	chunk_seq = (uint32) o_fastgetattr(tuple, pk_natts + CHUNKN_POS, o_toast_tupDesc, &indexDescr->leafSpec, &chunk_seq_isnull);
	Assert((!attnum_isnull) && (!chunk_seq_isnull));
	Assert(attnum > 0);

	old_chunk = o_fastgetattr_ptr(tuple, pk_natts + DATA_POS, o_toast_tupDesc, &indexDescr->leafSpec);

	/*
	 * OrioleDB may store small chunks in short-header varlena (1-byte header)
	 * internally, but ReorderBufferToastReplace() requires 4-byte headers.
	 * Expand to 4B format before any size arithmetic.
	 */
	if (VARATT_IS_SHORT(old_chunk))
	{
		Size		short_data_len = VARSIZE_SHORT(old_chunk) - VARHDRSZ_SHORT;
		Pointer		expanded = palloc(short_data_len + VARHDRSZ);

		SET_VARSIZE(expanded, short_data_len + VARHDRSZ);
		memcpy(VARDATA(expanded), VARDATA_SHORT(old_chunk), short_data_len);
		old_chunk = expanded;
		need_to_free = true;
	}

	old_chunk_size = VARSIZE(old_chunk) - VARHDRSZ;

	/*
	 * ReorderBufferToastReplace() expects first toasted chunk without the
	 * header of the whole toasted value and reconstructs it itself. Cut this
	 * extra header from OrioleDB toasted chunk.
	 */
	if (chunk_seq == 0)
	{
		int			extra_header_size;
		Pointer		trimmed;

		Assert(VARATT_IS_4B(VARDATA(old_chunk)));
		extra_header_size = VARHDRSZ;
		new_chunk_size = old_chunk_size - extra_header_size;
		trimmed = palloc0(new_chunk_size + VARHDRSZ);
		SET_VARSIZE(trimmed, new_chunk_size + VARHDRSZ);
		memcpy(VARDATA(trimmed), VARDATA(old_chunk) + extra_header_size, new_chunk_size);
		if (need_to_free)
			pfree(old_chunk);
		new_chunk = trimmed;
		need_to_free = true;
	}
	else
	{
		new_chunk = old_chunk;
		new_chunk_size = old_chunk_size;
	}

	t_values[0] = ObjectIdGetDatum(attnum + 8000);
	t_values[1] = Int32GetDatum(chunk_seq);
	t_values[2] = PointerGetDatum(new_chunk);
	t_isnull[0] = false;
	t_isnull[1] = false;
	t_isnull[2] = false;
	elog(DEBUG4, "(attnum, seq, oldsize, newsize): (%u, %u, %u, %u) length_get: %u pk_natts: %u",
		 attnum,
		 chunk_seq,
		 old_chunk_size, new_chunk_size,
		 debug_length, pk_natts);

	Assert(heap_toast_tupDesc);
	toasttup = heap_form_tuple(heap_toast_tupDesc, t_values, t_isnull);

	result = record_buffer_tuple(reorderbuf, toasttup, true);

	if (need_to_free && new_chunk)
	{
		pfree(new_chunk);
		need_to_free = false;
	}

	return result;
}


static void
o_decode_modify_tuples(ReorderBuffer *reorderbuf, WalRecordType rec_type,
					   OIndexType ix_type, ReorderBufferChange *change,
					   OTableDescr *descr, OIndexDescr *indexDescr,
					   TupleDescData *o_toast_tupDesc,
					   TupleDescData *heap_toast_tupDesc,
					   OTuple tuple1, OTuple tuple2,
					   OffsetNumber debug_length, char relreplident)
{
	if (relreplident != REPLICA_IDENTITY_DEFAULT)
		elog(DEBUG4, "REPLICA IDENTITY %c", relreplident);

	Assert(!O_TUPLE_IS_NULL(tuple1));
	if (rec_type == WAL_REC_INSERT)
	{
		change->action = REORDER_BUFFER_CHANGE_INSERT;
		Assert(O_TUPLE_IS_NULL(tuple2));

		/* Decode TOAST chunks */
		if (ix_type == oIndexToast)
		{
			elog(DEBUG4, "WAL_REC_INSERT TOAST");
			change->data.tp.newtuple = o_convert_toast_chunk(reorderbuf, indexDescr,
															 tuple1, o_toast_tupDesc, heap_toast_tupDesc, debug_length);
			change->data.tp.clear_toast_afterwards = false;
		}
		else
		{
			HeapTuple	newheaptuple = NULL;

			Assert(ix_type != oIndexToast);

			elog(DEBUG4, "WAL_REC_INSERT NON-TOAST");
			/* Store full new tuple into reorderbuffer */
			change->data.tp.newtuple = o_convert_non_toast_tuple(reorderbuf, descr, indexDescr, tuple1, false, descr->newTuple, &newheaptuple, true);
			change->data.tp.clear_toast_afterwards = true;
		}
	}
	else if (rec_type == WAL_REC_UPDATE)
	{
		HeapTuple	newheaptuple = NULL;

		Assert(ix_type != oIndexToast);

		elog(DEBUG4, "WAL_REC_UPDATE NEWTUPLE");

		change->action = REORDER_BUFFER_CHANGE_UPDATE;
		change->data.tp.clear_toast_afterwards = true;
		change->data.tp.newtuple = o_convert_non_toast_tuple(reorderbuf, descr, indexDescr, tuple1, (relreplident != REPLICA_IDENTITY_FULL), descr->newTuple, &newheaptuple, true);

		if (relreplident == REPLICA_IDENTITY_FULL)
		{
			HeapTuple	oldheaptuple = NULL;

			elog(DEBUG4, "WAL_REC_UPDATE OLDTUPLE REPLIDENT FULL");

			/* Store full old tuple into reorderbuffer */
			Assert(!O_TUPLE_IS_NULL(tuple2));
			change->data.tp.oldtuple = o_convert_non_toast_tuple(reorderbuf, descr, indexDescr, tuple2, false, descr->oldTuple, &oldheaptuple, true);
		}
		else
		{
			elog(DEBUG4, "WAL_REC_UPDATE OLDTUPLE REPLIDENT DEFAULT");

			/*
			 * Reconstruct old tuple key from new tuple and store into
			 * reorderbuffer
			 */
			tts_copy_identity(descr->newTuple, descr->oldTuple, GET_PRIMARY(descr));
			change->data.tp.oldtuple = record_buffer_tuple_slot(reorderbuf, descr->oldTuple);

			if (newheaptuple)
				heap_freetuple(newheaptuple);
		}
	}
	else if (rec_type == WAL_REC_DELETE)
	{
		change->action = REORDER_BUFFER_CHANGE_DELETE;
		Assert(O_TUPLE_IS_NULL(tuple2));

		if (ix_type == oIndexToast)
		{
			elog(DEBUG4, "WAL_REC_DELETE TOAST");

			change->data.tp.clear_toast_afterwards = false;
			tts_orioledb_store_non_leaf_tuple(descr->oldTuple, tuple1,
											  descr, COMMITSEQNO_INPROGRESS,
											  PrimaryIndexNumber, false,
											  NULL);
			change->data.tp.oldtuple = record_buffer_tuple_slot(reorderbuf, descr->oldTuple);
		}
		else
		{
			HeapTuple	oldheaptuple = NULL;

			elog(DEBUG4, "WAL_REC_DELETE NON-TOAST");

			change->data.tp.clear_toast_afterwards = true;
			change->data.tp.oldtuple = o_convert_non_toast_tuple(reorderbuf, descr, indexDescr, tuple1, false, descr->oldTuple, &oldheaptuple, (relreplident == REPLICA_IDENTITY_FULL));
		}
	}
	else if (rec_type == WAL_REC_REINSERT)
	{
		HeapTuple	oldheaptuple = NULL;
		HeapTuple	newheaptuple = NULL;

		Assert(ix_type != oIndexToast);
		Assert(!O_TUPLE_IS_NULL(tuple2));

		change->action = REORDER_BUFFER_CHANGE_UPDATE;
		change->data.tp.clear_toast_afterwards = true;

		elog(DEBUG4, "WAL_REC_REINSERT");

		/* Store old tuple or key into reorderbuffer */
		change->data.tp.oldtuple = o_convert_non_toast_tuple(reorderbuf, descr, indexDescr, tuple2, false, descr->oldTuple, &oldheaptuple, (relreplident == REPLICA_IDENTITY_FULL));
		/* Store full new tuple into reorderbuffer */
		change->data.tp.newtuple = o_convert_non_toast_tuple(reorderbuf, descr, indexDescr, tuple1, false, descr->newTuple, &newheaptuple, true);
	}
	else
	{
		elog(FATAL, "Unknown modify WAL record");
	}
}

/*
 * create_skipped_dml()
 *
 * Ensure that the "skipped DML" hash exists.
 *
 * Implementation notes:
 * - The hash lives in TopMemoryContext on purpose, because orioledb_decode()
 *   is called many times and we need the state to survive between calls.
 * - Key and entry are both uint64 (OXid).  We only need presence/absence, so
 *   the entry does not carry additional payload.
 * - The expected cardinality is small: typically only transactions whose DML
 *   cannot be decoded due to missing historical metadata (e.g. rolled back and
 *   already cleaned from undo).  Initial size is intentionally tiny.
 */
static void
create_skipped_dml(HTAB **cache)
{
	Assert(cache);
	if (cache && !(*cache))
	{
		HASHCTL		ctl;

		MemSet(&ctl, 0, sizeof(ctl));
		ctl.keysize = sizeof(uint64);
		ctl.entrysize = sizeof(uint64);
		ctl.hcxt = TopMemoryContext;
		*cache = hash_create("OrioleDB logical decoder skipped DML oxids", 8,
							 &ctl, HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
		Assert(*cache);
	}
}

/*
 * register_skipped_dml()
 *
 * Mark that logical decoding had to skip at least one DML record for the given
 * Oriole transaction (OXID).
 *
 * This is a best-effort mechanism: it does not attempt to recover the missing
 * historical metadata.  Instead, it records the fact of skipping so that the
 * finish record handling can emit diagnostics and clean up the cache entry.
 */
static void
register_skipped_dml(HTAB **cache, uint64 oxid)
{
	create_skipped_dml(cache);
	Assert(cache && *cache);
	hash_search(*cache, &oxid, HASH_ENTER, NULL);
}

/*
 * remove_skipped_dml()
 *
 * Remove the "skipped DML" marker for the given OXID.
 *
 * Returns true if an entry existed (i.e. we previously skipped some DML for this
 * transaction), false otherwise.
 *
 * Called when we observe a transaction boundary record (COMMIT/ROLLBACK/etc.)
 * to ensure the state does not leak across transactions.
 */
static bool
remove_skipped_dml(HTAB **cache, uint64 oxid)
{
	bool		found = false;

	create_skipped_dml(cache);
	Assert(cache && *cache);
	hash_search(*cache, &oxid, HASH_REMOVE, &found);
	return found;
}

/*
 * Per-process cache of "skipped DML" flags for Oriole transactions
 * (OXID).
 *
 * Why this exists: During ABORT/ROLLBACK OrioleDB actively walks the undo
 * chain and removes aborted versions.  Logical decoding, however, may
 * still receive Oriole WAL records for such a transaction and might need
 * to fetch "historical" descriptors (OTable/OIndex) to decode tuples.  If
 * the transaction was rolled back, those historical versions can become
 * unreachable because the corresponding undo chain has already been
 * cleaned.
 *
 * In that case we intentionally skip decoding individual DML records
 * (INSERT/UPDATE/DELETE/REINSERT) because we cannot reliably reconstruct
 * the relation/index descriptors for the required historical snapshot.
 *
 * We must remember that we have skipped at least one DML record for a
 * given OXID, so that when the transaction finishes we can: - log/report
 * this fact, and/or - ensure the flag does not leak to subsequent
 * transactions.
 *
 * Lifetime: The cache is allocated in TopMemoryContext and stored in a
 * static pointer so it survives across multiple invocations of
 * orioledb_decode() within the same decoding backend.  (Logical decoding
 * calls decode repeatedly for many records; we need state that outlives a
 * single call.)
 *
 * Scope / semantics: The cache is local to the decoding process; it is
 * not shared between backends and not persisted.  Entries are inserted
 * when we skip a DML record for an OXID and removed when we observe the
 * transaction finish record
 * (COMMIT/ROLLBACK/ROLLBACK_TO_SAVEPOINT/JOIN_COMMIT as applicable).
 */
static HTAB *skippedDMLHash = NULL;

static WalParseResult
decode_check_version(const WalReaderState *r)
{
	Assert(r);

	if (r->container.version > ORIOLEDB_WAL_VERSION)
	{
		/* WAL from future version */
		elog(ERROR,
			 "Can't logically decode WAL version %u that is newer than supported %u",
			 r->container.version, ORIOLEDB_WAL_VERSION);
		return WALPARSE_BAD_VERSION;
	}

	return WALPARSE_OK;
}

typedef struct
{
	/* Input params */
	XLogRecPtr	xlogRecPtr;
	XLogRecPtr	xlogRecEndPtr;
	LogicalDecodingContext *decodeCtx;
	XLogRecordBuffer *decodeBuf;

	/* Decoder state params */
	OTableDescr *descr;
	OIndexDescr *indexDescr;
	OIndexType	ix_type;
	TupleDescData *o_toast_tupDesc;
	TupleDescData *heap_toast_tupDesc;
	bool		has_origin;
} DecodeWalDescCtx;

static WalParseResult
decode_on_container(WalReaderState *r)
{
	if (r->container.flags & WAL_CONTAINER_HAS_ORIGIN_INFO)
	{
		DecodeWalDescCtx *ctx = (DecodeWalDescCtx *) r->ctx;

		ctx->has_origin = r->container.origin_info.id != InvalidRepOriginId;
	}

	return WALPARSE_OK;
}

/*
 * Make childXid a subtransaction of parentXid.
 *
 * The reorder buffer only supports a single level of subtransactions, but
 * OrioleDB can report a savepoint under a logical xid that is itself later
 * (or already) attached to a heap top-level xid.  Keep the tree flat: attach
 * to the top-level transaction of parentXid, and move any children of
 * childXid up to the new top-level transaction.
 */
static void
o_assign_child(ReorderBuffer *rb, TransactionId parentXid,
			   TransactionId childXid, XLogRecPtr lsn)
{
	ReorderBufferTXN *parent = get_reorder_buffer_txn(rb, parentXid);
	ReorderBufferTXN *child = get_reorder_buffer_txn(rb, childXid);
	dlist_head	orphans;

	dlist_init(&orphans);

	if (parent && parent->toptxn)
	{
		parentXid = parent->toptxn->xid;
		if (parentXid == childXid)
			return;
	}

	if (child)
	{
		dlist_mutable_iter iter;

		dlist_foreach_modify(iter, &child->subtxns)
		{
			ReorderBufferTXN *grandchild = dlist_container(ReorderBufferTXN, node, iter.cur);

			dlist_delete(&grandchild->node);
			child->nsubtxns--;
			dlist_push_tail(&orphans, &grandchild->node);
		}

		/*
		 * Aborting a savepoint (ROLLBACK TO) frees its reorder buffer
		 * transaction without decrementing the parent's counter, so the
		 * counter can be stale; ReorderBufferAssignChild() asserts on it.
		 */
		if (dlist_is_empty(&child->subtxns))
			child->nsubtxns = 0;
	}

	ReorderBufferAssignChild(rb, parentXid, childXid, lsn);
	parent = get_reorder_buffer_txn(rb, parentXid);
	while (parent && !dlist_is_empty(&orphans))
	{
		ReorderBufferTXN *grandchild = dlist_container(ReorderBufferTXN, node,
													   dlist_pop_head_node(&orphans));

		grandchild->toptxn = parent;
		dlist_push_tail(&parent->subtxns, &grandchild->node);
		parent->nsubtxns++;
	}
}

static WalParseResult
decode_on_record(WalReaderState *r, WalRecord *rec)
{
	DecodeWalDescCtx *ctx = (DecodeWalDescCtx *) r->ctx;
	const char *recname = NULL;

	Assert(rec);

	recname = wal_type_name(rec->type);

	elog(DEBUG4, "[%s] GET RTYPE %d `%s`", __func__, rec->type, recname);

	switch (rec->type)
	{
		case WAL_REC_XID:
			{
				if (TransactionIdIsValid(rec->logicalXid))
				{
					CSNSnapshotData *csnSnapshot;

					elog(DEBUG4, "RECEIVE record type %d (%s) oxid " UINT64_FORMAT " logicalXId %u heapXid %u",
						 rec->type, recname, rec->oxid, rec->logicalXid, rec->heapXid);

					csnSnapshot = SnapBuildGetCSNSnaphot(ctx->decodeCtx->snapshot_builder);
					csnSnapshot->nextXid = Max(csnSnapshot->nextXid, rec->oxid);
				}
				else
				{
					/*
					 * Oriole logical xid stays invalid for an autonomous
					 * transactions (internal Oriole's mechanism intended for
					 * independent commit of Oriole system catalog changes)
					 */
					elog(DEBUG4, "IGNORED record type %d (%s) invalid logicalXid for oxid " UINT64_FORMAT,
						 rec->type, recname, rec->oxid);
				}
				break;
			}

		case WAL_REC_SWITCH_LOGICAL_XID:
			{
				XLogRecPtr	xlogPtr = ctx->xlogRecPtr + rec->offset;
				TransactionId topXid = rec->u.swxid.topXid;
				TransactionId subXid = rec->u.swxid.subXid;
				ReorderBufferTXN *parentTxn;

				elog(DEBUG4, "RECEIVE record type %d (%s) %u=>%u oxid " UINT64_FORMAT " logicalXId %u heapXid %u xlogPtr %X/%X",
					 rec->type, recname, topXid, subXid,
					 rec->oxid, rec->logicalXid, rec->heapXid, LSN_FORMAT_ARGS(xlogPtr));

				Assert(TransactionIdIsValid(topXid));
				Assert(TransactionIdIsValid(subXid));

				o_assign_child(ctx->decodeCtx->reorder, topXid, subXid, xlogPtr);

				parentTxn = get_reorder_buffer_txn(ctx->decodeCtx->reorder, topXid);
				if (parentTxn)
					parentTxn->txn_flags |= RBTXN_DISTR_SKIP_CLEANUP;

				break;
			}

		case WAL_REC_COMMIT:
		case WAL_REC_ROLLBACK:
			{
				dlist_iter	cur_txn_i;
				dlist_mutable_iter cur_txn_m;
				ReorderBufferTXN *txn = NULL;
				CSNSnapshotData *csnSnapshot = NULL;
				XLogRecPtr	xlogPtr = ctx->xlogRecPtr + rec->offset;

				elog(DEBUG4, "RECEIVE record type %d (%s) oxid " UINT64_FORMAT " logicalXId %u heapXid %u",
					 rec->type, recname, rec->oxid, rec->logicalXid, rec->heapXid);

				if (!TransactionIdIsValid(rec->logicalXid))
				{
					/*
					 * Oriole logical xid stays invalid for an autonomous
					 * transactions
					 */
					elog(DEBUG4, "IGNORED record type %d (%s) invalid logicalXid for oxid " UINT64_FORMAT,
						 rec->type, recname, rec->oxid);

					UpdateDecodingStats(ctx->decodeCtx);
					/* Skip */
					break;
				}

				csnSnapshot = SnapBuildGetCSNSnaphot(ctx->decodeCtx->snapshot_builder);
				csnSnapshot->snapshotcsn = rec->u.finish.csn;
				csnSnapshot->xlogptr = ctx->xlogRecEndPtr;
				csnSnapshot->xmin = rec->u.finish.xmin;

				if (!set_snapshot(ctx->decodeCtx, rec->logicalXid, xlogPtr))
				{
					/* Skip */
					break;
				}

				txn = get_reorder_buffer_txn(ctx->decodeCtx->reorder, rec->logicalXid);

				if (txn == NULL)
				{
					elog(DEBUG4, "RECEIVE record type %d (%s) oxid " UINT64_FORMAT " logicalXId %u :: unknown transaction, nothing to replay",
						 rec->type, recname, rec->oxid, rec->logicalXid);
				}

				/* unknown transaction, nothing to replay */
				if (txn != NULL)
				{
					Assert(TransactionIdIsValid(rec->logicalXid));

					if (rec->type == WAL_REC_COMMIT)
					{
						if (remove_skipped_dml(&skippedDMLHash, rec->oxid))
						{
							/*
							 * We have skipped at least one DML record for
							 * this transaction due to missing historical
							 * metadata (typically after undo cleanup on
							 * rollback paths). A COMMIT with skipped changes
							 * is unexpected from the consumer's perspective:
							 * it means we are about to finalize a transaction
							 * without having emitted some of its changes.
							 */
							elog(ERROR, "SKIPPED DML for record type %d (%s) oxid " UINT64_FORMAT " logicalXId %u heapXid %u",
								 rec->type, recname, rec->oxid, rec->logicalXid, rec->heapXid);
						}

						/*
						 * SnapBuildXactNeedsSkip() does strict comparison.
						 * So, subtract xlogRecEndPtr by one to fit snapshot
						 * just taken after commit.
						 */
						if (SnapBuildXactNeedsSkip(ctx->decodeCtx->snapshot_builder, ctx->xlogRecEndPtr - 1) || ctx->decodeCtx->fast_forward)
						{
							elog(DEBUG4, "FORGET record type %d (%s) oxid " UINT64_FORMAT " logicalXid %u heapXid %u",
								 rec->type, recname, rec->oxid, rec->logicalXid, rec->heapXid);

							dlist_foreach_modify(cur_txn_m, &txn->subtxns)
							{
								ReorderBufferTXN *cur_txn;

								cur_txn = dlist_container(ReorderBufferTXN, node, cur_txn_m.cur);
								ReorderBufferForget(ctx->decodeCtx->reorder, cur_txn->xid,
													ctx->xlogRecPtr);
							}
							ReorderBufferForget(ctx->decodeCtx->reorder, txn->xid,
												ctx->xlogRecPtr);

							rec->oxid = InvalidOXid;
							rec->logicalXid = InvalidTransactionId;

							/* Skip processing of this transaction */
							break;
						}

						/*
						 * Proceed to commit this transaction and
						 * subtransactions
						 */
						dlist_foreach(cur_txn_i, &txn->subtxns)
						{
							ReorderBufferTXN *cur_txn;

							cur_txn = dlist_container(ReorderBufferTXN, node, cur_txn_i.cur);
							ReorderBufferCommitChild(ctx->decodeCtx->reorder, txn->xid, cur_txn->xid,
													 ctx->xlogRecPtr, ctx->xlogRecEndPtr);
						}
						elog(DEBUG4, "COMMIT record type %d (%s) oxid " UINT64_FORMAT " logicalXid %u heapXid %u, origin_id %u, origin_lsn %X/%X",
							 rec->type, recname, rec->oxid, rec->logicalXid, rec->heapXid,
							 r->container.origin_info.id,
							 LSN_FORMAT_ARGS(r->container.origin_info.lsn));

						ReorderBufferCommit(ctx->decodeCtx->reorder, rec->logicalXid,
											xlogPtr, ctx->xlogRecEndPtr,
											0,
											r->container.origin_info.id,
											r->container.origin_info.lsn);
					}
					else
					{
						Assert(rec->type == WAL_REC_ROLLBACK);

						if (remove_skipped_dml(&skippedDMLHash, rec->oxid))
						{
							/*
							 * Skipped DML is expected on abort paths: if we
							 * couldn't decode some DML records (e.g. due to
							 * missing historical descriptors), and the
							 * transaction ends up rolled back, there is
							 * nothing to emit to the output plugin. We still
							 * must clear the cache to avoid leaking state.
							 */
							elog(DEBUG4, "SKIPPED DML for record type %d (%s) oxid " UINT64_FORMAT " logicalXId %u heapXid %u",
								 rec->type, recname, rec->oxid, rec->logicalXid, rec->heapXid);
						}

						dlist_foreach_modify(cur_txn_m, &txn->subtxns)
						{
							ReorderBufferTXN *cur_txn;

							cur_txn = dlist_container(ReorderBufferTXN, node, cur_txn_m.cur);
							ReorderBufferAbort(ctx->decodeCtx->reorder, cur_txn->xid, ctx->xlogRecPtr, 0);
						}
						elog(DEBUG4, "ABORT record type %d (%s) oxid " UINT64_FORMAT " logicalXid %u heapXid %u",
							 rec->type, recname, rec->oxid, rec->logicalXid, rec->heapXid);

						ReorderBufferAbort(ctx->decodeCtx->reorder, rec->logicalXid, ctx->xlogRecPtr, 0);
					}
				}

				UpdateDecodingStats(ctx->decodeCtx);

				rec->oxid = InvalidOXid;
				rec->logicalXid = InvalidTransactionId;

				break;
			}

		case WAL_REC_JOINT_COMMIT:
			{
				CSNSnapshotData *csnSnapshot = NULL;
				XLogRecPtr	xlogPtr = ctx->xlogRecPtr + rec->offset;

				elog(DEBUG4, "RECEIVE record type %d (%s) oxid " UINT64_FORMAT " logicalXId %u heapXid %u",
					 rec->type, recname, rec->oxid, rec->logicalXid, rec->heapXid);

				if (!TransactionIdIsValid(rec->logicalXid))
				{
					/*
					 * Oriole logical xid stays invalid for an autonomous
					 * transactions
					 */
					elog(DEBUG4, "IGNORED record type %d (%s) invalid logicalXid for oxid " UINT64_FORMAT,
						 rec->type, recname, rec->oxid);

					UpdateDecodingStats(ctx->decodeCtx);
					/* Skip */
					break;
				}

				if (remove_skipped_dml(&skippedDMLHash, rec->oxid))
				{
					/*
					 * We have skipped at least one DML record for this
					 * transaction due to missing historical metadata
					 * (typically after undo cleanup on rollback paths).  A
					 * COMMIT with skipped changes is unexpected from the
					 * consumer's perspective: it means we are about to
					 * finalize a transaction without having emitted some of
					 * its changes.
					 */
					elog(ERROR, "SKIPPED DML for record type %d (%s) oxid " UINT64_FORMAT " logicalXId %u heapXid %u",
						 rec->type, recname, rec->oxid, rec->logicalXid, rec->heapXid);
				}

				csnSnapshot = SnapBuildGetCSNSnaphot(ctx->decodeCtx->snapshot_builder);
				csnSnapshot->snapshotcsn = rec->u.joint_commit.csn;
				csnSnapshot->xlogptr = ctx->xlogRecEndPtr;
				csnSnapshot->xmin = rec->u.joint_commit.xmin;

				if (!set_snapshot(ctx->decodeCtx, rec->logicalXid, xlogPtr))
				{
					/* Skip */
					break;
				}

				/* Skip actual commit processing */
				if (SnapBuildXactNeedsSkip(ctx->decodeCtx->snapshot_builder, ctx->xlogRecEndPtr - 1) || ctx->decodeCtx->fast_forward)
				{
					elog(DEBUG4, "FORGET record type %d (%s) oxid " UINT64_FORMAT " logicalXid %u heapXid %u",
						 rec->type, recname, rec->oxid, rec->logicalXid, rec->heapXid);

					ReorderBufferForget(ctx->decodeCtx->reorder, rec->logicalXid, ctx->xlogRecPtr);
				}
				else
				{
					if (TransactionIdIsValid(rec->heapXid) && TransactionIdIsValid(rec->logicalXid))
					{
						/*
						 * Oriole txn acts as a sub-txn to heap txn, needs
						 * ReorderBufferCommitChild
						 */
						elog(DEBUG4, "ReorderBufferCommitChild on record type %d (%s) oxid " UINT64_FORMAT " logicalXid %u heapXid %u",
							 rec->type, recname, rec->oxid, rec->logicalXid, rec->heapXid);

						ReorderBufferCommitChild(ctx->decodeCtx->reorder, rec->heapXid, rec->logicalXid, ctx->decodeBuf->origptr, ctx->decodeBuf->endptr);
					}

					UpdateDecodingStats(ctx->decodeCtx);
				}

				rec->oxid = InvalidOXid;
				rec->logicalXid = InvalidTransactionId;

				break;
			}

		case WAL_REC_RELATION:
			{
				int			sys_tree_num = -1;
				XLogRecPtr	xlogPtr = ctx->xlogRecPtr + rec->offset;

				if (r->container.version >= 17)
					rec->u.relation.snapshot.xlogptr = xlogPtr;

				ctx->ix_type = rec->u.relation.treeType;
				rec->relreplident = REPLICA_IDENTITY_DEFAULT;
				ctx->descr = NULL;

				elog(DEBUG4,
					 "oxid " UINT64_FORMAT " logicalXid %u heapXid %u WAL_REC_RELATION latest_oids [ %u %u %u ] latest_version %u ix_type %d",
					 rec->oxid, rec->logicalXid, rec->heapXid, rec->oids.datoid,
					 rec->oids.reloid, rec->oids.relnode,
					 rec->u.relation.version, ctx->ix_type);

				if (!TransactionIdIsValid(rec->logicalXid))
				{
					/*
					 * Oriole logical xid stays invalid for an autonomous
					 * transactions
					 */
					elog(DEBUG4,
						 "IGNORED record type %d (%s) invalid logicalXid for oxid " UINT64_FORMAT,
						 rec->type, recname, rec->oxid);
					break;
				}

				/* Skip actual relation processing in fast_forward mode */
				if (ctx->decodeCtx->fast_forward)
				{
					elog(DEBUG4,
						 "IGNORED record type %d (%s) invalid logicalXid for oxid " UINT64_FORMAT,
						 rec->type, recname, rec->oxid);
					break;
				}

				if (IS_SYS_TREE_OIDS(rec->oids))
					sys_tree_num = rec->oids.relnode;
				else
					sys_tree_num = -1;

				if (sys_tree_num > 0)
				{
					ctx->descr = NULL;
					/* indexDescr = NULL; */
					Assert(sys_tree_get_storage_type(sys_tree_num) == BTreeStoragePersistence);
				}
				else if (ctx->ix_type == oIndexInvalid)
				{
					elog(DEBUG4,
						 "WAL_REC_RELATION oIndexInvalid :: FETCH RELATION [ %u %u %u ] version %u",
						 rec->oids.datoid, rec->oids.reloid, rec->oids.relnode,
						 rec->u.relation.version);

					ctx->descr = o_fetch_table_descr_extended(rec->oids,
															  build_fetch_context(&rec->u.relation.snapshot, rec->u.relation.version));
					ctx->indexDescr = ctx->descr ? GET_PRIMARY(ctx->descr) : NULL;
					if (ctx->descr)
					{
						Assert(ctx->indexDescr);
					}
				}
				else if (ctx->ix_type == oIndexToast)
				{
					elog(DEBUG4,
						 "WAL_REC_RELATION [1] oIndexToast :: FETCH INDEX oids [ %u %u %u ] version %u base_version %u",
						 rec->oids.datoid, rec->oids.reloid, rec->oids.relnode,
						 rec->u.relation.version, rec->u.relation.base_version);

					ctx->indexDescr = o_fetch_index_descr_extended(rec->oids, ctx->ix_type, false,
																   build_fetch_context(&rec->u.relation.snapshot, rec->u.relation.version),
																   build_fetch_context(&rec->u.relation.snapshot, rec->u.relation.base_version));
					if (ctx->indexDescr)
					{
						elog(DEBUG4,
							 "WAL_REC_RELATION [2] oIndexToast :: FETCH RELATION [ %u %u %u ] version %u",
							 ctx->indexDescr->tableOids.datoid,
							 ctx->indexDescr->tableOids.reloid,
							 ctx->indexDescr->tableOids.relnode,
							 rec->u.relation.base_version);

						ctx->descr = o_fetch_table_descr_extended(ctx->indexDescr->tableOids,
																  build_fetch_context(&rec->u.relation.snapshot, rec->u.relation.base_version));
						Assert(ctx->descr);

						ctx->o_toast_tupDesc = ctx->descr->toast->leafTupdesc;
					}

					/* Init heap tupledesc for toast table */
					ctx->heap_toast_tupDesc = CreateTemplateTupleDesc(3);
					o_tables_tupdesc_init_builtin(ctx->heap_toast_tupDesc, (AttrNumber) 1, "chunk_id", OIDOID);
					o_tables_tupdesc_init_builtin(ctx->heap_toast_tupDesc, (AttrNumber) 2, "chunk_seq", INT4OID);
					o_tables_tupdesc_init_builtin(ctx->heap_toast_tupDesc, (AttrNumber) 3, "chunk_data", BYTEAOID);
					/* Ensure that the toast table doesn't itself get toasted */
					TupleDescAttr(ctx->heap_toast_tupDesc, 0)->attstorage = TYPSTORAGE_PLAIN;
					TupleDescAttr(ctx->heap_toast_tupDesc, 1)->attstorage = TYPSTORAGE_PLAIN;
					TupleDescAttr(ctx->heap_toast_tupDesc, 2)->attstorage = TYPSTORAGE_PLAIN;
					/* Toast field should not be compressed */
					TupleDescAttr(ctx->heap_toast_tupDesc, 0)->attcompression = InvalidCompressionMethod;
					TupleDescAttr(ctx->heap_toast_tupDesc, 1)->attcompression = InvalidCompressionMethod;
					TupleDescAttr(ctx->heap_toast_tupDesc, 2)->attcompression = InvalidCompressionMethod;

#if PG_VERSION_NUM >= 180000
					populate_compact_attribute(ctx->heap_toast_tupDesc, 0);
					populate_compact_attribute(ctx->heap_toast_tupDesc, 1);
					populate_compact_attribute(ctx->heap_toast_tupDesc, 2);
#endif
				}
				else
				{
					Assert(ctx->ix_type == oIndexBridge);
				}

				if (ctx->descr && ctx->descr->toast)
					elog(DEBUG4, "reloid: %d natts: %u toast natts: %u",
						 rec->oids.reloid, ctx->descr->tupdesc->natts,
						 ctx->descr->toast->leafTupdesc->natts);

				break;
			}

		case WAL_REC_RELREPLIDENT:
		case WAL_REC_O_TABLES_META_LOCK:
		case WAL_REC_REPLAY_FEEDBACK:
		case WAL_REC_O_TABLES_META_UNLOCK:
		case WAL_REC_TRUNCATE:
		case WAL_REC_BRIDGE_ERASE:
		case WAL_REC_DATABASE_CREATE_COPY:
		case WAL_REC_DATABASE_TEMPLATE_CHECKPOINT:
		case WAL_REC_CIC_WRITERS_DIRECT:
		case WAL_REC_CIC_DRAIN_BARRIER:
		case WAL_REC_CIC_INDEX_VALID:
			/* Skip */
			break;

		case WAL_REC_SAVEPOINT:
			{
				ReorderBufferTXN *parentTxn;

				elog(DEBUG4, "APPLY record type %d (%s) oxid " UINT64_FORMAT " logicalXid %u parentLogicalXid %u",
					 rec->type, recname, rec->oxid, rec->logicalXid, rec->u.savepoint.parentLogicalXid);

				if (!ctx->decodeCtx->fast_forward)
				{
					o_assign_child(ctx->decodeCtx->reorder, rec->u.savepoint.parentLogicalXid, rec->logicalXid, ctx->decodeBuf->origptr);

					parentTxn = get_reorder_buffer_txn(ctx->decodeCtx->reorder, rec->u.savepoint.parentLogicalXid);
					if (parentTxn)
						parentTxn->txn_flags |= RBTXN_DISTR_SKIP_CLEANUP;
				}

				break;
			}

		case WAL_REC_ROLLBACK_TO_SAVEPOINT:
			{
				ReorderBufferTXN *txn = NULL;
				CSNSnapshotData *csnSnapshot = NULL;
				XLogRecPtr	xlogPtr = ctx->xlogRecPtr + rec->offset;

				if (r->container.version < 17)
				{
					/* Skip */
					break;
				}

				elog(DEBUG4,
					 "RECEIVE record type %d (%s) oxid " UINT64_FORMAT " logicalXId %u heapXid %u parentSubid %u",
					 rec->type, recname, rec->oxid, rec->logicalXid,
					 rec->heapXid, rec->u.rb_to_sp.parentSubid);

				if (remove_skipped_dml(&skippedDMLHash, rec->oxid))
				{
					/*
					 * This transaction performed a rollback-to-savepoint, so
					 * previously skipped changes may now be irrelevant
					 * (rolled back).  Clear the cache to keep per-OXID state
					 * consistent.
					 */
					elog(DEBUG4,
						 "SKIPPED DML for record type %d (%s) oxid " UINT64_FORMAT " logicalXId %u heapXid %u parentSubid %u",
						 rec->type, recname, rec->oxid, rec->logicalXid,
						 rec->heapXid, rec->u.rb_to_sp.parentSubid);
				}

				if (!TransactionIdIsValid(rec->logicalXid))
				{
					/*
					 * Oriole logical xid stays invalid for an autonomous
					 * transactions
					 */
					elog(DEBUG4,
						 "IGNORED record type %d (%s) invalid logicalXid for oxid " UINT64_FORMAT,
						 rec->type, recname, rec->oxid);

					UpdateDecodingStats(ctx->decodeCtx);
					/* Skip */
					break;
				}

				csnSnapshot = SnapBuildGetCSNSnaphot(ctx->decodeCtx->snapshot_builder);
				csnSnapshot->snapshotcsn = rec->u.rb_to_sp.csn;
				csnSnapshot->xlogptr = ctx->xlogRecEndPtr;
				csnSnapshot->xmin = rec->u.rb_to_sp.xmin;

				if (!set_snapshot(ctx->decodeCtx, rec->logicalXid, xlogPtr))
				{
					/* Skip */
					break;
				}

				txn = get_reorder_buffer_txn(ctx->decodeCtx->reorder, rec->logicalXid);

				if (txn == NULL)
				{
					elog(DEBUG4,
						 "RECEIVE record type %d (%s) oxid " UINT64_FORMAT " logicalXId %u heapXid %u :: unknown transaction, nothing to replay",
						 rec->type, recname, rec->oxid, rec->logicalXid, rec->heapXid);
				}

				/* unknown transaction, nothing to replay */
				if (txn != NULL)
				{
					Assert(TransactionIdIsValid(rec->logicalXid));

					elog(DEBUG4,
						 "ABORT record type %d (%s) oxid " UINT64_FORMAT " logicalXid %u heapXid %u",
						 rec->type, recname, rec->oxid, rec->logicalXid, rec->heapXid);

					ReorderBufferAbort(ctx->decodeCtx->reorder, rec->logicalXid, ctx->xlogRecPtr, 0);
				}

				UpdateDecodingStats(ctx->decodeCtx);

				rec->oxid = InvalidOXid;
				rec->logicalXid = InvalidTransactionId;

				break;
			}

		case WAL_REC_SUBXACT_ABORT:
			{
				TransactionId logicalXid = rec->u.subxact_abort.logicalXid;

				elog(DEBUG4, "ABORT record type %d (%s) logicalXid %u",
					 rec->type, recname, logicalXid);

				ReorderBufferAbort(ctx->decodeCtx->reorder, logicalXid,
								   ctx->xlogRecPtr, 0);
				UpdateDecodingStats(ctx->decodeCtx);

				break;
			}

		case WAL_REC_INSERT:
		case WAL_REC_UPDATE:
		case WAL_REC_DELETE:
		case WAL_REC_REINSERT:
			{
				OFixedTuple tuple1,
							tuple2;
				XLogRecPtr	xlogPtr = ctx->xlogRecPtr + rec->offset;
				ReorderBufferTXN *txn = NULL;

				build_fixed_tuples(rec, &tuple1, &tuple2);

				elog(DEBUG4,
					 "RECEIVE record type %d (%s) oids [ %u %u %u ] oxid " UINT64_FORMAT " logicalXId %u heapXid %u",
					 rec->type, recname,
					 rec->oids.datoid, rec->oids.reloid, rec->oids.relnode,
					 rec->oxid, rec->logicalXid, rec->heapXid);

				if (!TransactionIdIsValid(rec->logicalXid))
				{
					/*
					 * Oriole logical xid stays invalid for an autonomous
					 * transactions
					 */
					elog(DEBUG4,
						 "IGNORED record type %d (%s) invalid logicalXid for oxid " UINT64_FORMAT,
						 rec->type, recname, rec->oxid);
					/* Skip */
					break;
				}

				ReorderBufferProcessXid(ctx->decodeCtx->reorder, rec->logicalXid, xlogPtr);

				/* If the origin is defined and filtering is enabled, Skip */
				if (ctx->has_origin &&
					FilterByOrigin(ctx->decodeCtx, r->container.origin_info.id))
				{
					elog(DEBUG4,
						 "IGNORED record type %d (%s) for oxid " UINT64_FORMAT " due to origin filtering (origin_id=%u)",
						 rec->type, recname, rec->oxid,
						 r->container.origin_info.id);
					/* Skip */
					break;
				}

				if (SnapBuildCurrentState(ctx->decodeCtx->snapshot_builder) < SNAPBUILD_FULL_SNAPSHOT)
					/* Skip */
					break;

				(void) set_snapshot(ctx->decodeCtx, rec->logicalXid, xlogPtr);

				txn = get_reorder_buffer_txn(ctx->decodeCtx->reorder, rec->logicalXid);
				txn->txn_flags |= RBTXN_DISTR_SKIP_CLEANUP;

				/* Skip actual record processing in fast_forward mode */
				if (ctx->decodeCtx->fast_forward)
					break;

				if ((ctx->ix_type == oIndexInvalid || ctx->ix_type == oIndexToast) &&
					rec->oids.datoid == ctx->decodeCtx->slot->data.database)
				{
					if (!ctx->descr || !ctx->indexDescr)
					{
						/*
						 * We cannot decode this change because we failed to
						 * obtain the required relation/index descriptors for
						 * the historical snapshot of this record.
						 *
						 * One common reason is that the transaction has been
						 * rolled back and Oriole's undo cleanup removed the
						 * historical versions needed to resolve metadata at
						 * this point.  Record the fact that we skipped DML
						 * for this OXID so that the finish record handler can
						 * report it and clear the flag.
						 */
						register_skipped_dml(&skippedDMLHash, rec->oxid);
					}
					else
					{
						ReorderBufferChange *change;

						Assert(ctx->descr != NULL);
						Assert(!O_TUPLE_IS_NULL(tuple1.tuple));
#if PG_VERSION_NUM >= 180000
						change = ReorderBufferAllocChange(ctx->decodeCtx->reorder);
#else
						change = ReorderBufferGetChange(ctx->decodeCtx->reorder);
#endif
						change->data.tp.rlocator.spcOid = ctx->descr->oids.spcoid;
						change->data.tp.rlocator.dbOid = rec->oids.datoid;
						change->data.tp.rlocator.relNumber = rec->oids.relnode;
						elog(DEBUG4, "reloid: %u", rec->oids.reloid);

						o_decode_modify_tuples(ctx->decodeCtx->reorder, rec->type, ctx->ix_type, change,
											   ctx->descr, ctx->indexDescr, ctx->o_toast_tupDesc, ctx->heap_toast_tupDesc,
											   tuple1.tuple, tuple2.tuple, rec->u.modify.len1, rec->relreplident);

						ReorderBufferQueueChange(ctx->decodeCtx->reorder, rec->logicalXid,
												 xlogPtr, change, (ctx->ix_type == oIndexToast));
					}
				}
				else
				{
					/* Do nothing */
					elog(DEBUG4, "Logical decoding modify ix_type, %u", ctx->ix_type);
				}

				break;
			}

		case WAL_REC_UPDATE_PARTIAL:

			/*
			 * Only written below wal_level = logical, and a logical slot does
			 * not let the server start there.
			 */
			elog(ERROR, "cannot decode a partial update record at %X/%X",
				 LSN_FORMAT_ARGS(ctx->xlogRecPtr));
			break;

		default:
			break;
	}

	return WALPARSE_OK;
}

/*
 * Handle OrioleDB records for LogicalDecodingProcessRecord().
 */
void
orioledb_decode(LogicalDecodingContext *ctx, XLogRecordBuffer *buf)
{
	XLogReaderState *record = buf->record;
	XLogRecPtr	startXLogPtr = record->ReadRecPtr;
	XLogRecPtr	endXLogPtr = record->EndRecPtr;
	Pointer		startPtr = (Pointer) XLogRecGetData(record);
	Pointer		endPtr = startPtr + XLogRecGetDataLen(record);

	DecodeWalDescCtx dctx = {
		.xlogRecPtr = startXLogPtr,
		.xlogRecEndPtr = endXLogPtr,

		.decodeCtx = ctx,
		.decodeBuf = buf,

		.descr = NULL,
		.indexDescr = NULL,
		.ix_type = oIndexInvalid,

		.o_toast_tupDesc = NULL,
		.heap_toast_tupDesc = NULL,

		.has_origin = false
	};

	WalReaderState r = {
		.start = startPtr,
		.end = endPtr,
		.ptr = startPtr,
		.container = {0},
		.ctx = &dctx,
		.check_version = decode_check_version,
		.on_container = decode_on_container,
		.on_record = decode_on_record
	};

	WalParseResult st;

	/* Only containers carry changes to decode */
	if ((XLogRecGetInfo(record) & ~XLR_INFO_MASK) != ORIOLEDB_XLOG_CONTAINER)
		return;

	elog(DEBUG4, "OrioleDB decode started startXLogPtr %X/%X endXLogPtr %X/%X",
		 LSN_FORMAT_ARGS(startXLogPtr), LSN_FORMAT_ARGS(endXLogPtr));

	st = wal_parse_container(&r, true);

	if (st != WALPARSE_OK)
		elog(FATAL, "[WAL PARSE ERROR %d]", st);
}

static inline bool
FilterByOrigin(LogicalDecodingContext *ctx, RepOriginId origin_id)
{
	if (ctx->callbacks.filter_by_origin_cb == NULL)
		return false;

	return filter_by_origin_cb_wrapper(ctx, origin_id);
}

/*
 * Install the hook that disables streaming of in-progress transactions.
 * Done at load time, so it covers every decoding context.
 */
void
o_install_decoding_startup_hook(void)
{
	prev_decoding_startup_hook = logical_decoding_startup_hook;
	logical_decoding_startup_hook = o_decoding_startup;
}

/*
 * OrioleDB can't stream in-progress transactions: logical xids are allocated
 * from a circular buffer.  The output plugin may enable streaming in its
 * startup callback, so turn it off before any WAL record is decoded.
 */
static void
o_decoding_startup(LogicalDecodingContext *ctx)
{
	if (prev_decoding_startup_hook)
	{
		prev_decoding_startup_hook(ctx);
	}

	ctx->streaming = false;
}
