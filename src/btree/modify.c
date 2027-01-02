/*-------------------------------------------------------------------------
 *
 * modify.c
 *		Routines for OrioleDB B-tree modification.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/btree/modify.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "orioledb.h"

#include "btree/find.h"
#include "btree/insert.h"
#include "btree/io.h"
#include "btree/merge.h"
#include "btree/modify.h"
#include "btree/page_chunks.h"
#include "btree/undo.h"
#include "catalog/o_tables.h"
#include "checkpoint/checkpoint.h"
#include "recovery/recovery.h"
#include "recovery/wal.h"
#include "transam/undo.h"
#include "transam/oxid.h"
#include "tuple/format.h"
#include "utils/page_pool.h"
#include "utils/stopevent.h"

#include "common/hashfn.h"
#include "miscadmin.h"

#define IsRelationTree(desc) (ORelOidsIsValid(desc->oids) && !IS_SYS_TREE_OIDS(desc->oids))

/*
 * Context for o_btree_modify_internal()
 */
/*
 * How many fruitless conflict retries before the modify loop reports itself.
 * High enough that ordinary contention never trips it -- a real conflict is
 * resolved within a handful of retries -- and low enough that a loop which
 * will never converge says so within milliseconds.
 */
#define MODIFY_CONFLICT_RETRY_REPORT 10000

typedef struct
{
	OBTreeFindPageContext *pageFindContext;
	OTuple		tuple;
	BTreeKeyType tupleType;
	BTreeLeafTuphdr leafTuphdr;
	BTreeLeafTuphdr conflictTupHdr;
	bool		replace;
	UndoLocation conflictUndoLocation;
	OXid		opOxid;
	CommitSeqNo opCsn;
	RowLockMode lockMode;
	LOCKTAG		hwLockTag;
	LOCKMODE	hwLockMode;
	bool		needsUndo;
	int			pageReserveKind;
	int			cmp;
	BTreeModifyLockStatus lockStatus;
	bool		haveRedundantRowLocks;
	bool		pagesAreReserved;
	bool		undoIsReserved;
	BTreeOperationType action;
	Pointer		key;
	BTreeKeyType keyType;
	UndoLocation savepointUndoLocation;
	BTreeModifyCallbackInfo *callbackInfo;
	int			conflictRetries;
} BTreeModifyInternalContext;

typedef enum ConflictResolution
{
	ConflictResolutionOK,
	ConflictResolutionRetry,
	ConflictResolutionFound
} ConflictResolution;

BTreeModifyCallbackInfo nullCallbackInfo =
{
	.waitCallback = NULL,
	.modifyCallback = NULL,
	.modifyDeletedCallback = NULL,
	.needsUndoForSelfCreated = false,
	.arg = NULL
};

static const LOCKMODE hwLockModes[] = {AccessShareLock, RowShareLock, ExclusiveLock, AccessExclusiveLock};

static void unlock_release(BTreeModifyInternalContext *context, bool unlock);
static ConflictResolution o_btree_modify_handle_conflicts(BTreeModifyInternalContext *context);
static OBTreeModifyResult o_btree_modify_handle_tuple_not_found(BTreeModifyInternalContext *context);
static bool o_btree_modify_item_rollback(BTreeModifyInternalContext *context);
static void o_btree_modify_make_rollback_room(BTreeModifyInternalContext *context,
											  LocationIndex itemSize);
static void reserve_undo_for_modification(UndoLogType undoType);
static bool reserve_undo_for_lock_dispatch(BTreeModifyInternalContext *context);
static void o_btree_modify_insert_update(BTreeModifyInternalContext *context);
static void o_btree_modify_add_undo_record(BTreeModifyInternalContext *context);
static OBTreeModifyResult o_btree_modify_delete(BTreeModifyInternalContext *context);
static OBTreeModifyResult o_btree_modify_lock(BTreeModifyInternalContext *context);
static Jsonb *prepare_modify_start_params(BTreeDescr *desc);
static OBTreeModifyResult o_btree_normal_modify(BTreeDescr *desc,
												BTreeOperationType action,
												OTuple tuple, BTreeKeyType tupleType,
												Pointer key, BTreeKeyType keyType,
												OXid opOxid,
												CommitSeqNo opCsn,
												RowLockMode lockMode,
												BTreeLocationHint *hint,
												BTreeLeafTupleDeletedStatus deleted,
												BTreeModifyCallbackInfo *callbackInfo);

/*
 * Perform modification of btree leaf tuple, when page is already located
 * and locked, all reservations are done.
 */
static OBTreeModifyResult
o_btree_modify_internal(OBTreeFindPageContext *pageFindContext,
						BTreeOperationType action,
						OTuple _tuple, BTreeKeyType tupleType,
						Pointer key, BTreeKeyType keyType,
						OXid opOxid, CommitSeqNo opCsn,
						RowLockMode _lockMode,
						BTreeLeafTupleDeletedStatus deleted,
						int pageReserveKind,
						BTreeModifyCallbackInfo *callbackInfo)
{
	BTreeDescr *desc = pageFindContext->desc;
	Page		page;
	BTreePageItemLocator loc;
	OInMemoryBlkno blkno;
	OBTreeModifyResult result = OBTreeModifyResultInserted;
	OTuple		curTuple;
	BTreeLeafTuphdr *tuphdr;
	BTreeModifyInternalContext context;
	OXid		tupleOxid = OXidIsValid(opOxid) ? opOxid : BootstrapTransactionId;

	ASAN_UNPOISON_MEMORY_REGION(&context, sizeof(context));

	context.tuple = _tuple;
	context.tupleType = tupleType;
	context.pageFindContext = pageFindContext;
	context.replace = false;
	context.opOxid = opOxid;
	context.opCsn = opCsn;
	context.lockMode = _lockMode;
	context.hwLockMode = NoLock;
	context.lockStatus = BTreeModifyNoLock;
	context.action = action;
	context.key = key;
	context.keyType = keyType;
	context.savepointUndoLocation = get_subxact_undo_location(desc->undoType);
	context.pageReserveKind = pageReserveKind;
	context.callbackInfo = callbackInfo;
	context.conflictRetries = 0;

	Assert(callbackInfo);
	Assert((action != BTreeOperationInsert) || (tupleType == BTreeKeyLeafTuple));
	Assert((action == BTreeOperationLock) || (context.lockMode >= RowLockNoKeyUpdate));
	Assert((deleted == BTreeLeafTupleNonDeleted) || (action == BTreeOperationDelete));

	context.pagesAreReserved = (action != BTreeOperationDelete);
	context.undoIsReserved = (desc->undoType != UndoLogNone);

	/* Undo should be reserved for transactional operations */
	Assert(OXidIsValid(opOxid) == context.undoIsReserved);

retry:

	/*
	 * Both describe the undo chain as it is right now, and the chain changes
	 * while we wait, so they must not survive a retry.  row_lock_conflicts()
	 * only ever raises lockStatus (Max()), so a stale value would claim we
	 * still hold a row lock that a previous iteration has since removed.
	 */
	context.lockStatus = BTreeModifyNoLock;
	context.haveRedundantRowLocks = false;

	/*
	 * Keep the modify retry loop interruptible.  A row-lock conflict against
	 * a concurrent transaction can livelock here:
	 * o_btree_modify_handle_conflicts() returns ConflictResolutionRetry --
	 * e.g. a committed/aborted lock-only undo record that has not yet been
	 * removed from the chain -- and we loop with the leaf page-content lock
	 * held and without waiting, at 100% CPU.  Without an interrupt check that
	 * spin is uninterruptible: a query cancel / statement_timeout can't break
	 * it and it runs until the job/step timeout. CHECK_FOR_INTERRUPTS() is
	 * safe here even under the page lock -- page locks don't hold off
	 * interrupts, and orioledb_error_cleanup_hook() releases all held page
	 * locks on the resulting error, which also breaks the page-lock vs.
	 * apply_undo_stack() deadlock the STOPEVENT below documents.  It is a
	 * no-op inside critical sections (the actual page mutation happens
	 * later).
	 */
	CHECK_FOR_INTERRUPTS();

	context.needsUndo = desc->undoType != UndoLogNone;
	if (!(callbackInfo && callbackInfo->needsUndoForSelfCreated) &&
		OXidIsValid(desc->createOxid) &&
		desc->createOxid == opOxid &&
		!UndoLocationIsValid(context.savepointUndoLocation))
		context.needsUndo = false;
	context.leafTuphdr.deleted = deleted;
	context.leafTuphdr.undoLocation = InvalidUndoLocation;
	context.leafTuphdr.formatFlags = 0;
	context.leafTuphdr.chainHasLocks = false;
	context.leafTuphdr.xactInfo = OXID_GET_XACT_INFO(tupleOxid, context.lockMode, false);

	blkno = pageFindContext->items[pageFindContext->index].blkno;
	loc = pageFindContext->items[pageFindContext->index].locator;
	page = O_GET_IN_MEMORY_PAGE(blkno);
	Assert(page_is_locked(blkno) || O_PAGE_IS_LOCAL(blkno));

	if (!BTREE_PAGE_LOCATOR_IS_VALID(page, &loc))
		return o_btree_modify_handle_tuple_not_found(&context);

	BTREE_PAGE_READ_LEAF_ITEM(tuphdr, curTuple, page, &loc);
	Assert(tuphdr != NULL);
	context.cmp = o_btree_cmp(desc, key, keyType, &curTuple, BTreeKeyLeafTuple);

	/* Trees without undo cannot have row locks */
	if (desc->undoType == UndoLogNone)
	{
		context.conflictTupHdr = *tuphdr;
		context.conflictUndoLocation = InvalidUndoLocation;
	}
	else if (context.cmp == 0)
	{
		ConflictResolution resolution;

		resolution = o_btree_modify_handle_conflicts(&context);

		if (resolution == ConflictResolutionFound)
			return OBTreeModifyResultFound;
		else if (resolution == ConflictResolutionRetry)
			goto retry;
	}

	Assert(page_is_locked(blkno) || O_PAGE_IS_LOCAL(blkno));

	if (context.cmp != 0)
		return o_btree_modify_handle_tuple_not_found(&context);

	if (tuphdr->deleted == BTreeLeafTupleNonDeleted)
	{
		/* Existing (non-deleted) tuple is found */
		OBTreeModifyCallbackAction cbAction = OBTreeCallbackActionDoNothing;
		RowLockMode prev_lock_mode = context.lockMode;

		/*
		 * We should have set conflictTupHdr in the (cmp == 0) branch above.
		 */
		if (callbackInfo->modifyCallback)
		{
			BTreeLocationHint cbHint;

			cbHint.blkno = pageFindContext->items[pageFindContext->index].blkno;
			cbHint.pageChangeCount = pageFindContext->items[pageFindContext->index].pageChangeCount;
			cbAction = callbackInfo->modifyCallback(desc, curTuple,
													&context.tuple, opOxid, context.conflictTupHdr.xactInfo,
													context.conflictTupHdr.undoLocation,
													&context.lockMode, &cbHint, callbackInfo->arg);
			context.leafTuphdr.xactInfo = OXID_GET_XACT_INFO(tupleOxid, context.lockMode, false);
		}

		if (cbAction == OBTreeCallbackActionUndo)
		{
			(void) o_btree_modify_item_rollback(&context);
			goto retry;
		}

		Assert(page_is_locked(blkno) || O_PAGE_IS_LOCAL(blkno));

		if (callbackInfo->modifyCallback || (action == BTreeOperationInsert ||
											 action == BTreeOperationUpdate ||
											 action == BTreeOperationLock))
		{
			if (cbAction == OBTreeCallbackActionDoNothing)
			{
				unlock_release(&context, true);
				return OBTreeModifyResultFound;
			}
			else
			{
				if (context.lockMode > prev_lock_mode)
				{
					OFindPageResult result PG_USED_FOR_ASSERTS_ONLY;

					unlock_page(blkno);

					result = refind_page(pageFindContext,
										 key,
										 keyType,
										 0,
										 pageFindContext->items[pageFindContext->index].blkno,
										 pageFindContext->items[pageFindContext->index].pageChangeCount);
					Assert(result == OFindPageResultSuccess);
					goto retry;
				}

				if (cbAction == OBTreeCallbackActionUpdate)
				{
					Assert(tupleType == BTreeKeyLeafTuple);
					context.replace = true;
					result = OBTreeModifyResultUpdated;
				}
				else if (cbAction == OBTreeCallbackActionLock)
				{
					action = BTreeOperationLock;
				}
				else
				{
					Assert(cbAction == OBTreeCallbackActionDelete);
					action = BTreeOperationDelete;
				}
			}
		}

		Assert((action == BTreeOperationLock) || (context.lockMode >= RowLockNoKeyUpdate));

		/*
		 * Now that the callback has spoken, the action is final, so it is
		 * safe to drop our own redundant row-level locks: every remaining
		 * path from here writes a version that carries our lock mode.  The
		 * one exception is a lock we are about to rely on instead of writing
		 * anything.
		 */
		if (context.haveRedundantRowLocks &&
			!(action == BTreeOperationLock &&
			  context.lockStatus == BTreeModifySameOrStrongerLock))
		{
			BTREE_PAGE_READ_LEAF_ITEM(tuphdr, curTuple, page, &loc);
			remove_redundant_row_locks(tuphdr, &context.conflictTupHdr,
									   desc->undoType,
									   &context.conflictUndoLocation,
									   context.lockMode,
									   opOxid, blkno,
									   context.savepointUndoLocation);
			context.haveRedundantRowLocks = false;
		}

		if (action == BTreeOperationDelete)
			return o_btree_modify_delete(&context);
		else if (action == BTreeOperationLock)
			return o_btree_modify_lock(&context);
	}
	else if (tuphdr->deleted != BTreeLeafTupleNonDeleted)
	{
		/*
		 * We should have set conflictTupHdr in the (cmp == 0) branch above.
		 */

		if (action == BTreeOperationInsert && callbackInfo->modifyDeletedCallback)
		{
			OBTreeModifyCallbackAction cbAction = OBTreeCallbackActionDoNothing;
			BTreeLocationHint cbHint;

			cbHint.blkno = pageFindContext->items[pageFindContext->index].blkno;
			cbHint.pageChangeCount = pageFindContext->items[pageFindContext->index].pageChangeCount;
			cbAction = callbackInfo->modifyDeletedCallback(desc, curTuple,
														   &context.tuple, opOxid,
														   context.conflictTupHdr.xactInfo,
														   context.conflictTupHdr.deleted,
														   context.conflictTupHdr.undoLocation,
														   &context.lockMode, &cbHint, callbackInfo->arg);
			context.leafTuphdr.xactInfo = OXID_GET_XACT_INFO(tupleOxid, context.lockMode, false);

			if (cbAction == OBTreeCallbackActionUndo)
			{
				(void) o_btree_modify_item_rollback(&context);
				goto retry;
			}

			if (cbAction == OBTreeCallbackActionDoNothing)
			{
				unlock_release(&context, true);
				return OBTreeModifyResultNotFound;
			}
			Assert(cbAction == OBTreeCallbackActionUpdate);
		}

		/*
		 * Deleted tuple found, we only can handle insert at this point. This
		 * insert essentially becomes update.
		 */
		if (action == BTreeOperationInsert)
		{
			/*
			 * There is no anything to undo for UndoLogNone trees so just
			 * proceed with replacing while page still locked
			 */
			if (!context.needsUndo && desc->undoType != UndoLogNone)
			{
				/*
				 * If we don't need undo, just revert the deletion and then
				 * continue with normal insert (with undo).
				 */
				(void) o_btree_modify_item_rollback(&context);
				context.needsUndo = true;
			}
			else if (IsolationUsesXactSnapshot() && IsRelationTree(desc))
			{
				if (XACT_INFO_MAP_CSN(context.conflictTupHdr.xactInfo) >= opCsn)
				{
					ereport(ERROR,
							(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
							 errmsg("could not serialize access due to concurrent update")));
				}
			}
			context.replace = true;
		}
		else
		{
			/*
			 * A repeated delete normally leaves the original deleter in
			 * place.
			 */
			if (rewind_rows_applying && action == BTreeOperationDelete)
			{
				rewind_keep_deleted_row(desc, curTuple);
				rewind_freeze_tombstone(desc, blkno, tuphdr);
			}
			unlock_release(&context, true);
			if (callbackInfo->modifyDeletedCallback)
				callbackInfo->modifyDeletedCallback(desc, curTuple,
													&context.tuple, opOxid,
													context.conflictTupHdr.xactInfo,
													context.conflictTupHdr.deleted,
													context.conflictTupHdr.undoLocation,
													&context.lockMode, NULL,
													callbackInfo->arg);
			return OBTreeModifyResultNotFound;
		}
	}

	Assert(tupleType == BTreeKeyLeafTuple);

	o_btree_modify_insert_update(&context);
	unlock_release(&context, false);
	return result;
}

static void
unlock_release(BTreeModifyInternalContext *context, bool unlock)
{
	OBTreeFindPageContext *pageFindContext = context->pageFindContext;
	BTreeDescr *desc = pageFindContext->desc;
	OInMemoryBlkno blkno;

	blkno = pageFindContext->items[pageFindContext->index].blkno;

	if (unlock)
		unlock_page(blkno);
	if (context->undoIsReserved)
	{
		release_undo_size(desc->undoType);
		if (GET_PAGE_LEVEL_UNDO_TYPE(desc->undoType) != desc->undoType)
			release_undo_size(GET_PAGE_LEVEL_UNDO_TYPE(desc->undoType));
	}
	if (context->pagesAreReserved)
		ppool_release_reserved(desc->ppool,
							   PPOOL_KIND_GET_MASK(context->pageReserveKind));
	if (context->hwLockMode != NoLock)
		LockRelease(&context->hwLockTag, context->hwLockMode, false);
}

/*
 * A tuple lock id takes the 48 bits LOCKTAG_TUPLE has for the tuple: field3
 * and field4.  The top one tells an id that is the key itself from one that
 * is a hash of it.
 */
#define TUPLE_LOCK_EXACT_KEY	(UINT64CONST(1) << 47)
#define TUPLE_LOCK_ID_MASK		(TUPLE_LOCK_EXACT_KEY - 1)

/*
 * Build the tag of the heavyweight lock that queues the waiters for a tuple,
 * as heap queues them on its tuple lock.  Unlike a heap TID, the position of
 * our tuple moves under a waiter -- inserts shift the items of its page, and
 * splits, merges and eviction move the page -- so the tag identifies the
 * tuple by its key, which every waiter for it reads the same.  The keys of a
 * tree are unique, so two tuples never have the same key bytes.
 *
 * When the key fits the 47 bits, the tag carries the key itself, so it is
 * never shared with another tuple.  That takes a key whose length and layout
 * all the keys of the tree share, which a key tuple in the fixed format of a
 * table index has: no header, the same fixed-length attributes.  Its bytes,
 * read as a number, then fit for a short key, such as int4, a ctid with an
 * offset below 2^15, or an int8 below 2^47 on a little-endian machine.  Any
 * other key is represented by 47 bits of a 64-bit hash of its bytes.  A 32-bit
 * hash used to let waiters for unrelated keys queue behind each other, and a
 * waiter that holds a row lock the other one waits for then deadlocks with
 * it.
 *
 * Call it with the page locked: the tuple lives in the page, and once the
 * page is unlocked its bytes are anyone's to move or overwrite.
 */
static void
make_tuple_lock_tag(BTreeDescr *desc, OTuple tuple, LOCKTAG *tag)
{
	OFixedKey	key;
	bool		allocated;
	int			len;
	uint64		id = 0;

	key.tuple = o_btree_tuple_make_key(desc, tuple, key.fixedData, false,
									   &allocated);
	Assert(!allocated);
	len = o_btree_len(desc, key.tuple, OKeyLength);

	if (IsRelationTree(desc) &&
		desc->type != oIndexToast && desc->type != oIndexBridge &&
		(key.tuple.formatFlags & O_TUPLE_FLAGS_FIXED_FORMAT) &&
		len <= sizeof(id))
		memcpy(&id, key.tuple.data, len);
	else
		id = PG_UINT64_MAX;

	if (id <= TUPLE_LOCK_ID_MASK)
		id |= TUPLE_LOCK_EXACT_KEY;
	else
		id = hash_bytes_extended((const unsigned char *) key.tuple.data,
								 len, key.tuple.formatFlags) &
			TUPLE_LOCK_ID_MASK;

	SET_LOCKTAG_TUPLE(*tag, desc->oids.datoid, desc->oids.reloid,
					  (uint32) id, (uint16) (id >> 32));
}

/*
 * Wait for the transaction that holds the tuple we want.
 *
 * *hwLockTag must have been made by make_tuple_lock_tag() if we are going to
 * queue on the tuple lock: when we hold no lock on the tuple yet.
 */
static void
wait_for_tuple(OXid oxid, RowLockMode lockMode,
			   BTreeModifyLockStatus lockStatus,
			   LOCKTAG *hwLockTag, LOCKMODE *hwLockMode)
{
	/*
	 * Acquire the lock, if necessary (but skip it when we're requesting a
	 * lock and already have one; avoids deadlock).
	 */
	if (*hwLockMode == NoLock && lockStatus == BTreeModifyNoLock)
	{
		*hwLockMode = hwLockModes[lockMode];
		(void) LockAcquire(hwLockTag, *hwLockMode, false, false);
	}

	wait_for_oxid(oxid, false);
}

/*
 * Refuse to continue when replay meets a conflicting version it may not take
 * back.  See recovery_can_rollback_conflict(), which decides that; anything it
 * rejects is a page state replay should not have been able to reach, and
 * saying so beats spinning on it forever.
 */
static void
o_btree_modify_reject_recovery_conflict(BTreeDescr *desc, OXid oxid,
										BTreeLeafTuphdr *conflictTupHdr)
{
	UndoMeta   *meta = get_undo_meta_by_type(desc->undoType);

	ereport(ERROR,
			(errcode(ERRCODE_DATA_CORRUPTED),
			 errmsg("orioledb recovery met a conflicting version of "
					"unfinished transaction " UINT64_FORMAT,
					(uint64) oxid),
			 errdetail("Undo location " UINT64_FORMAT " against the undo "
					   "[" UINT64_FORMAT ", " UINT64_FORMAT ") the checkpoint retained.",
					   (uint64) UndoLocationGetValue(conflictTupHdr->undoLocation),
					   (uint64) pg_atomic_read_u64(&meta->checkpointRetainStartLocation),
					   (uint64) pg_atomic_read_u64(&meta->checkpointRetainEndLocation))));
}

static ConflictResolution
o_btree_modify_handle_conflicts(BTreeModifyInternalContext *context)
{
	OBTreeFindPageContext *pageFindContext = context->pageFindContext;
	BTreeDescr *desc = pageFindContext->desc;
	OInMemoryBlkno blkno;
	BTreePageItemLocator *loc;
	Page		page;
	OTuple		curTuple;
	BTreeLeafTuphdr *tuphdr;

	blkno = pageFindContext->items[pageFindContext->index].blkno;
	loc = &pageFindContext->items[pageFindContext->index].locator;
	page = O_GET_IN_MEMORY_PAGE(blkno);

	BTREE_PAGE_READ_LEAF_ITEM(tuphdr, curTuple, page, loc);

	if (row_lock_conflicts(tuphdr,
						   &context->conflictTupHdr,
						   desc->undoType,
						   &context->conflictUndoLocation,
						   context->lockMode, context->opOxid, context->opCsn,
						   blkno, context->savepointUndoLocation,
						   &context->haveRedundantRowLocks, &context->lockStatus))
	{
		OTupleXactInfo xactInfo = context->conflictTupHdr.xactInfo;
		OXid		oxid = XACT_INFO_GET_OXID(xactInfo);

		if (oxid == context->opOxid)
		{
			/*
			 * A rewind row overwrites whatever it finds: a tuple with its
			 * oxid comes from another rewind row, see RECOVERY_WRITTEN_BY().
			 */
			if (context->action == BTreeOperationLock ||
				rewind_rows_applying ||
				(UndoLocationIsValid(context->savepointUndoLocation) &&
				 (!UndoLocationIsValid(context->conflictTupHdr.undoLocation) ||
				  context->conflictTupHdr.undoLocation < context->savepointUndoLocation)) ||
				o_btree_needs_undo(desc, context->action, curTuple, xactInfo,
								   tuphdr->deleted != BTreeLeafTupleNonDeleted,
								   context->tuple, context->opOxid))
			{
				context->needsUndo = true;
			}
			else
			{
				if (XACT_INFO_GET_LOCK_MODE(xactInfo) > context->lockMode)
				{
					/*
					 * Upgrade our lock mode if we're going to replace our own
					 * undo item.
					 */
					Assert(OXidIsValid(context->opOxid));
					context->lockMode = XACT_INFO_GET_LOCK_MODE(xactInfo);
					context->leafTuphdr.xactInfo = OXID_GET_XACT_INFO(context->opOxid,
																	  context->lockMode,
																	  false);
				}
				context->needsUndo = false;
			}
		}
		else
		{
			CommitSeqNo csn;
			bool		rollbackConflict;

			/*
			 * Test hook: parks the backend here, with the leaf-page-content
			 * lock held, so a concurrent aborter that has stamped the
			 * COMMITTING bit on its oxid can deadlock with our oxid_get_csn()
			 * spin (the page-lock vs. apply_undo_stack() cycle described in
			 * undo_xact_callback's XACT_EVENT_ABORT block).
			 */
			STOPEVENT(STOPEVENT_BEFORE_MODIFY_OXID_GET_CSN, NULL);

			csn = oxid_get_csn(oxid, false);

			if (XACT_INFO_IS_LOCK_ONLY(xactInfo) && (COMMITSEQNO_IS_ABORTED(csn) ||
													 COMMITSEQNO_IS_NORMAL(csn) ||
													 COMMITSEQNO_IS_FROZEN(csn)))
			{
				/*
				 * Normally row_lock_conflicts() should have lock-only records
				 * of committed and aborted transactions already removed from
				 * the undo chain.  But if locker transaction commit or abort
				 * concurrently, then retry.
				 */
				return ConflictResolutionRetry;
			}

			/*
			 * Replay never waits for a conflicting transaction, so decide
			 * here whether this version can be taken back.  The check either
			 * approves the rollback or raises -- see its comment.
			 */
			rollbackConflict = COMMITSEQNO_IS_ABORTED(csn);
			if (!rollbackConflict && is_recovery_process() &&
				COMMITSEQNO_IS_INPROGRESS(csn))
			{
				if (!recovery_can_rollback_conflict(desc->undoType, oxid,
													context->conflictTupHdr.undoLocation))
					o_btree_modify_reject_recovery_conflict(desc, oxid,
															&context->conflictTupHdr);
				rollbackConflict = true;
			}

			if (rollbackConflict)
			{
				LocationIndex roomNeeded = 0;

				if (!reserve_undo_for_lock_dispatch(context))
					return ConflictResolutionRetry;

				/*
				 * Transaction changes should be undone by the transaction
				 * owner.  But we rollback those changes ourself instead of
				 * waiting.
				 */
				START_CRIT_SECTION();
				page_block_reads(blkno);
				if (!page_item_rollback(desc, page, loc, true,
										&context->conflictTupHdr,
										context->conflictUndoLocation,
										&roomNeeded))
					context->cmp = -1;
				MARK_DIRTY(desc, blkno);
				END_CRIT_SECTION();

				if (roomNeeded != 0)
				{
					o_btree_modify_make_rollback_room(context, roomNeeded);
					return ConflictResolutionRetry;
				}
			}
			else if (COMMITSEQNO_IS_NORMAL(csn) || COMMITSEQNO_IS_FROZEN(csn))
			{
				/*
				 * Check for serialization conflicts.
				 *
				 * TODO: check for such conflicts in page-level undo as well.
				 */
				if (csn >= context->opCsn && IsolationUsesXactSnapshot() &&
					IsRelationTree(desc))
				{
					ereport(ERROR,
							(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
							 errmsg("could not serialize access due to concurrent update")));
				}
			}
			else
			{
				/*
				 * Conflicting transaction is in-progress.  If the callback is
				 * provided, ask it what to do.  Just wait otherwise.
				 */
				OBTreeWaitCallbackAction cbAction = OBTreeCallbackActionXidWait;
				OFindPageResult result PG_USED_FOR_ASSERTS_ONLY;

				Assert(COMMITSEQNO_IS_INPROGRESS(csn));

				if (context->action == BTreeOperationLock &&
					IsolationUsesXactSnapshot() &&
					IsRelationTree(desc) &&
					tuple_is_deleted_for_csn(desc->undoType, tuphdr, context->opCsn))
					ereport(ERROR,
							(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
							 errmsg("could not serialize access due to concurrent delete")));

				if (context->callbackInfo->waitCallback)
				{
					BTreeLocationHint cbHint;

					cbHint.blkno = pageFindContext->items[pageFindContext->index].blkno;
					cbHint.pageChangeCount = pageFindContext->items[pageFindContext->index].pageChangeCount;
					cbAction = context->callbackInfo->waitCallback(desc,
																   curTuple, &context->tuple, oxid,
																   context->conflictTupHdr.xactInfo,
																   context->conflictTupHdr.undoLocation,
																   &context->lockMode, &cbHint,
																   context->callbackInfo->arg);
				}

				/*
				 * The wait below locks the tuple by its key, and curTuple
				 * points into the page -- so make the lock tag here, while
				 * the page is still ours.  See make_tuple_lock_tag().
				 */
				if (context->hwLockMode == NoLock &&
					context->lockStatus == BTreeModifyNoLock)
					make_tuple_lock_tag(desc, curTuple, &context->hwLockTag);

				unlock_page(blkno);

				/*
				 * Blocking on wait_for_oxid while holding oSysTreesLock
				 * creates an undetectable LWLock deadlock: the conflicting
				 * backend's abort undo needs the same lock SHARED. Release
				 * the lock for the wait, then re-acquire so the btree modify
				 * can retry normally.
				 */
				if (cbAction == OBTreeCallbackActionXidWait &&
					IS_SYS_TREE_OIDS(desc->oids) &&
					LWLockHeldByMe(&checkpoint_state->oSysTreesLock))
				{
					OFindPageResult refindResult PG_USED_FOR_ASSERTS_ONLY;

					LWLockRelease(&checkpoint_state->oSysTreesLock);
					wait_for_tuple(oxid,
								   context->lockMode,
								   context->lockStatus,
								   &context->hwLockTag,
								   &context->hwLockMode);
					LWLockAcquire(&checkpoint_state->oSysTreesLock,
								  LW_EXCLUSIVE);
					refindResult = refind_page(pageFindContext,
											   context->key,
											   context->keyType,
											   0,
											   pageFindContext->items[pageFindContext->index].blkno,
											   pageFindContext->items[pageFindContext->index].pageChangeCount);
					Assert(refindResult == OFindPageResultSuccess);
					return ConflictResolutionRetry;
				}

				Assert(cbAction <= OBTreeCallbackActionXidExit);

				if (cbAction == OBTreeCallbackActionXidWait)
					wait_for_tuple(oxid,
								   context->lockMode,
								   context->lockStatus,
								   &context->hwLockTag,
								   &context->hwLockMode);
				else if (cbAction == OBTreeCallbackActionXidExit)
				{
					unlock_release(context, false);
					return ConflictResolutionFound;
				}
				else
				{
					Assert(cbAction == OBTreeCallbackActionXidNoWait);
				}

				/*
				 * This retry can fail to converge.  If the conflicting
				 * transaction has no owning process -- which is what every
				 * transaction that was in flight at crash time looks like --
				 * wait_for_tuple() above returns without blocking, the
				 * conflict is still there when we look again, and we come
				 * straight back here.  A backend can at least be cancelled;
				 * the startup process cannot, so replay spins on one record
				 * at 100% CPU and the cluster never opens.
				 *
				 * Make that state observable: the loop is otherwise
				 * completely silent.  The page lock is already dropped here,
				 * so waiting is safe.
				 */
				if (++context->conflictRetries == MODIFY_CONFLICT_RETRY_REPORT)
					elog(LOG, "orioledb: modify conflict retry is not converging: "
						 "oxid " UINT64_FORMAT ", conflicting oxid " UINT64_FORMAT
						 ", %d retries, recovery %d",
						 (uint64) context->opOxid, (uint64) oxid,
						 context->conflictRetries, is_recovery_process() ? 1 : 0);

				result = refind_page(pageFindContext,
									 context->key,
									 context->keyType,
									 0,
									 pageFindContext->items[pageFindContext->index].blkno,
									 pageFindContext->items[pageFindContext->index].pageChangeCount);
				Assert(result == OFindPageResultSuccess);
				return ConflictResolutionRetry;
			}

			/*
			 * Update tuple and header pointer after page_item_rollback().
			 *
			 * Only when the item is still there.  A rollback that reverts an
			 * insertion deletes the item and reports cmp == -1; the locator
			 * then points at the following item, which is one past the end
			 * whenever the deleted item was the last of its chunk.  Reading
			 * through it picks up chunk->items[chunkItemsCount], now
			 * overlapping item data, so tuphdr would land at an arbitrary
			 * offset within the page.
			 */
			if (context->cmp == 0)
				BTREE_PAGE_READ_LEAF_ITEM(tuphdr, curTuple, page, loc);
		}
	}
	else if (IsolationUsesXactSnapshot() && IsRelationTree(desc))
	{
		/*
		 * Check for serialization conflicts.
		 *
		 * TODO: check for such conflicts in page-level undo as well.
		 */
		CommitSeqNo csn = XACT_INFO_MAP_CSN(context->conflictTupHdr.xactInfo);

		if (csn >= context->opCsn)
		{
			if (tuphdr->deleted == BTreeLeafTupleDeleted ||
				tuphdr->deleted == BTreeLeafTupleMovedPartitions)
				ereport(ERROR,
						(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
						 errmsg("could not serialize access due to concurrent delete")));
			else
				ereport(ERROR,
						(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
						 errmsg("could not serialize access due to concurrent update")));
		}
	}

	/*
	 * Redundant row-level locks are dropped by the caller, once the callback
	 * has settled what this operation actually does.  Doing it here would use
	 * the action we started with: a modify whose callback then answers
	 * OBTreeCallbackActionLock would have had its own lock record removed on
	 * the promise of writing a version that never gets written.
	 */

	/*
	 * Inheriting the chain only makes sense while there is an item to inherit
	 * it from.  After a rollback deleted the item (cmp == -1) the caller goes
	 * on to insert a fresh one, which starts its own chain -- leafTuphdr
	 * keeps the InvalidUndoLocation it was initialized with.
	 */
	if (!context->needsUndo && context->cmp == 0)
		context->leafTuphdr.undoLocation = tuphdr->undoLocation;
	return ConflictResolutionOK;
}

static OBTreeModifyResult
o_btree_modify_handle_tuple_not_found(BTreeModifyInternalContext *context)
{
	/*
	 * Matching tuple is not found.
	 *
	 * Ideally, for IsolationUsesXactSnapshot() we should also check
	 * page-level undo for conflicting tuples.  But it's not implemented so
	 * far.
	 */
	if (context->action == BTreeOperationUpdate ||
		context->action == BTreeOperationDelete ||
		context->action == BTreeOperationLock)
	{
		unlock_release(context, true);
		return OBTreeModifyResultNotFound;
	}
	else
	{
		Assert(context->tupleType == BTreeKeyLeafTuple);

		o_btree_modify_insert_update(context);
		unlock_release(context, false);
		return OBTreeModifyResultInserted;
	}
}

/*
 * A rollback below may write a lock dispatch record, see page_item_rollback().
 * Make sure undo for it is reserved on top of what the modification itself
 * may still take.  In practice that needs no wait: o_btree_modify() reserved
 * twice the largest record up front.  When it does, wait with the page
 * unlocked, find the page again and return false: the caller has to look at
 * the tuple anew.
 */
static bool
reserve_undo_for_lock_dispatch(BTreeModifyInternalContext *context)
{
	OBTreeFindPageContext *pageFindContext = context->pageFindContext;
	BTreeDescr *desc = pageFindContext->desc;
	Size		size = O_UPDATE_MAX_UNDO_SIZE + O_LOCK_DISPATCH_UNDO_SIZE;
	OFindPageResult result PG_USED_FOR_ASSERTS_ONLY;

	if (desc->undoType == UndoLogNone ||
		get_reserved_undo_size(desc->undoType) >= size ||
		reserve_undo_size_extended(desc->undoType, size, false))
		return true;

	unlock_page(pageFindContext->items[pageFindContext->index].blkno);
	reserve_undo_size(desc->undoType, size);
	result = refind_page(pageFindContext,
						 context->key,
						 context->keyType,
						 0,
						 pageFindContext->items[pageFindContext->index].blkno,
						 pageFindContext->items[pageFindContext->index].pageChangeCount);
	Assert(result == OFindPageResultSuccess);
	return false;
}

/*
 * Give the page item of our tuple the size page_item_rollback() has asked
 * for.  We assume only replay needs this: a checkpoint image might hold an
 * item which a split or a compaction has shrunk after its update committed.
 * The page might get unlocked, so the caller must look at the tuple anew.
 */
static void
o_btree_modify_make_rollback_room(BTreeModifyInternalContext *context,
								  LocationIndex itemSize)
{
	OBTreeFindPageContext *pageFindContext = context->pageFindContext;
	BTreeDescr *desc = pageFindContext->desc;
	OInMemoryBlkno blkno;
	uint32		pageChangeCount;
	BTreePageItemLocator *loc;
	Page		page;
	LocationIndex prevItemSize;
	OFindPageResult result PG_USED_FOR_ASSERTS_ONLY;

	blkno = pageFindContext->items[pageFindContext->index].blkno;
	pageChangeCount = pageFindContext->items[pageFindContext->index].pageChangeCount;
	loc = &pageFindContext->items[pageFindContext->index].locator;
	page = O_GET_IN_MEMORY_PAGE(blkno);
	prevItemSize = BTREE_PAGE_GET_ITEM_SIZE(page, loc);

	Assert(itemSize == MAXALIGN(itemSize) && itemSize > prevItemSize);
	Assert(itemSize <= BTreeLeafTuphdrSize + O_BTREE_MAX_TUPLE_SIZE);

	if (BTREE_PAGE_FREE_SPACE(page) >= itemSize - prevItemSize)
	{
		START_CRIT_SECTION();
		page_block_reads(blkno);
		page_locator_resize_item(page, loc, itemSize);
		/* What a tuple doesn't use of its item counts as vacated */
		PAGE_ADD_N_VACATED(page, itemSize - prevItemSize);
		page_split_chunk_if_needed(desc, page, loc);
		MARK_DIRTY(desc, blkno);
		END_CRIT_SECTION();

		/* page_split_chunk_if_needed() moves the locator */
		btree_page_search(desc, page, context->key, context->keyType,
						  NULL, loc);
		return;
	}

	if (!context->pagesAreReserved)
	{
		/* A deletion comes without the pages a split takes */
		unlock_page(blkno);
		ppool_reserve_pages(desc->ppool, context->pageReserveKind, 2);
		context->pagesAreReserved = true;
	}
	else
	{
		BTreeLeafTuphdr *pageTuphdr,
					tuphdr;
		OTuple		pageTuple,
					tuple;
		LocationIndex tuplen;
		char		data[O_BTREE_MAX_TUPLE_SIZE];
		uint16		flags = pageFindContext->flags;

		BTREE_PAGE_READ_LEAF_ITEM(pageTuphdr, pageTuple, page, loc);
		tuphdr = *pageTuphdr;
		tuplen = o_btree_len(desc, pageTuple, OTupleLength);
		memcpy(data, pageTuple.data, tuplen);
		memset(data + tuplen, 0, itemSize - BTreeLeafTuphdrSize - tuplen);
		tuple.formatFlags = pageTuple.formatFlags;
		tuple.data = data;

		o_btree_insert_tuple_to_leaf(pageFindContext, tuple,
									 itemSize - BTreeLeafTuphdrSize,
									 &tuphdr, true,
									 context->pageReserveKind);
		pageFindContext->flags = flags;

		/* Replace what that took from the modification's reservation */
		ppool_reserve_pages(desc->ppool, context->pageReserveKind, 2);
		reserve_undo_for_modification(desc->undoType);
	}

	result = refind_page(pageFindContext, context->key, context->keyType, 0,
						 blkno, pageChangeCount);
	Assert(result == OFindPageResultSuccess);
}

static bool
o_btree_modify_item_rollback(BTreeModifyInternalContext *context)
{
	OBTreeFindPageContext *pageFindContext = context->pageFindContext;
	BTreeDescr *desc = pageFindContext->desc;
	OInMemoryBlkno blkno;
	BTreePageItemLocator loc;
	Page		page;
	bool		applyResult;
	bool		lookAgain = false;
	LocationIndex roomNeeded;

retry:

	if (!reserve_undo_for_lock_dispatch(context) || lookAgain)
	{
		/*
		 * The page was let go while waiting.  The version to roll back is
		 * still ours, but what is above it may have changed: look again.
		 */
		blkno = pageFindContext->items[pageFindContext->index].blkno;
		loc = pageFindContext->items[pageFindContext->index].locator;
		page = O_GET_IN_MEMORY_PAGE(blkno);
		context->conflictTupHdr =
			*((BTreeLeafTuphdr *) BTREE_PAGE_LOCATOR_GET_ITEM(page, &loc));
		context->conflictUndoLocation =
			find_non_lock_only_undo_record(desc->undoType,
										   &context->conflictTupHdr);
	}

	blkno = pageFindContext->items[pageFindContext->index].blkno;
	loc = pageFindContext->items[pageFindContext->index].locator;
	page = O_GET_IN_MEMORY_PAGE(blkno);

	roomNeeded = 0;
	START_CRIT_SECTION();
	page_block_reads(blkno);
	applyResult = page_item_rollback(desc, page, &loc, false,
									 &context->conflictTupHdr,
									 context->conflictUndoLocation,
									 &roomNeeded);
	MARK_DIRTY(desc, blkno);
	END_CRIT_SECTION();

	if (roomNeeded != 0)
	{
		o_btree_modify_make_rollback_room(context, roomNeeded);
		lookAgain = true;
		goto retry;
	}

	if (!applyResult)
		btree_page_search(desc, page, context->key,
						  context->keyType, NULL, &loc);

	/*
	 * Store the locator back unconditionally.  page_item_rollback() reverts
	 * an update by shrinking the item, and page_locator_resize_item() then
	 * adjusts both the page header and the locator it was given -- but that
	 * was our local copy.  Leaving the stale copy in the find context makes
	 * the caller's next page_locator_resize_item() compute a chunk end past
	 * header->dataSize, so the memmove() length turns negative and, as a
	 * size_t, shifts the whole shared memory segment instead of the page
	 * tail.
	 */
	pageFindContext->items[pageFindContext->index].locator = loc;

	return applyResult;
}


static void
o_btree_modify_insert_update(BTreeModifyInternalContext *context)
{
	OBTreeFindPageContext *pageFindContext = context->pageFindContext;
	BTreeDescr *desc = pageFindContext->desc;
	int			tuplen;

	if (context->undoIsReserved && context->needsUndo)
	{
		o_btree_modify_add_undo_record(context);
	}
	else if (!context->needsUndo)
	{
		BTreeLeafTuphdr *leafTuphdr = &context->leafTuphdr;

		if (desc->undoType == UndoLogRegular)
		{
			leafTuphdr->undoLocation = InvalidUndoLocation;
			if (!is_recovery_process())
				leafTuphdr->undoLocation |= current_command_get_undo_location();
		}

		/*
		 * Self-created shortcut: no undo record was made.  Fire the post-undo
		 * hook with WaitingSkUndoLoc so the table AM can install a "wait for
		 * me" marker before this page lock drops.
		 */
		if (context->callbackInfo && context->callbackInfo->postUndoRecorded)
			context->callbackInfo->postUndoRecorded(WaitingSkUndoLoc,
													context->callbackInfo->arg);
	}

	if (desc->undoType == UndoLogRegular && !is_recovery_process())
	{
		Assert(undo_location_get_command(UndoLocationGetValue(context->leafTuphdr.undoLocation)) == o_get_current_command());
	}

	tuplen = o_btree_len(desc, context->tuple, OTupleLength);
	Assert(tuplen <= O_BTREE_MAX_TUPLE_SIZE);

	/* no more sense in that */
	BTREE_PAGE_FIND_UNSET(pageFindContext, FIX_LEAF_SPLIT);
	o_btree_insert_tuple_to_leaf(pageFindContext,
								 context->tuple, tuplen,
								 &context->leafTuphdr,
								 context->replace,
								 context->pageReserveKind);
}

static void
o_btree_modify_add_undo_record(BTreeModifyInternalContext *context)
{
	OBTreeFindPageContext *pageFindContext = context->pageFindContext;
	BTreeDescr *desc = pageFindContext->desc;
	BTreeLeafTuphdr *leafTuphdr = &context->leafTuphdr;
	UndoLocation undoLocation = InvalidUndoLocation;
	OInMemoryBlkno blkno;
	BTreePageItemLocator loc;
	Page		page;

	blkno = pageFindContext->items[pageFindContext->index].blkno;
	loc = pageFindContext->items[pageFindContext->index].locator;
	page = O_GET_IN_MEMORY_PAGE(blkno);

	if (context->replace)
	{
		/* Make undo item and connect it with page tuple */
		OTuple		curTuple;
		BTreeLeafTuphdr *tuphdr;

		BTREE_PAGE_READ_LEAF_ITEM(tuphdr, curTuple, page, &loc);

		undoLocation = make_update_undo_record(desc, curTuple,
											   context->tuple, blkno,
											   O_PAGE_GET_CHANGE_COUNT(page),
											   tuphdr);
		leafTuphdr->undoLocation = undoLocation;
		leafTuphdr->chainHasLocks = tuphdr->chainHasLocks ||
			XACT_INFO_IS_LOCK_ONLY(tuphdr->xactInfo);
	}
	else
	{
		/* Still need the undo item to deal with transaction rollback */
		undoLocation = make_undo_record(desc, context->tuple, true,
										BTreeOperationInsert, blkno,
										O_PAGE_GET_CHANGE_COUNT(page),
										NULL);
		if (desc->undoType == UndoLogRegular)
		{
			leafTuphdr->undoLocation = InvalidUndoLocation;
			leafTuphdr->undoLocation |= current_command_get_undo_location();
		}
	}

	/*
	 * Fire post-undo hook with the freshly created undo location, while the
	 * leaf page is still locked.  Used by the table AM to install the
	 * PK-applied/SK-pending marker before unlock.
	 */
	if (context->callbackInfo && context->callbackInfo->postUndoRecorded)
		context->callbackInfo->postUndoRecorded(undoLocation,
												context->callbackInfo->arg);
}

static OBTreeModifyResult
o_btree_modify_delete(BTreeModifyInternalContext *context)
{
	OBTreeFindPageContext *pageFindContext = context->pageFindContext;
	BTreeDescr *desc = pageFindContext->desc;
	uint32		pageChangeCount;
	UndoLocation undoLocation;
	OInMemoryBlkno blkno;
	BTreePageItemLocator loc;
	Page		page;
	OTuple		curTuple;
	BTreeLeafTuphdr *tuphdr;

	blkno = pageFindContext->items[pageFindContext->index].blkno;
	loc = pageFindContext->items[pageFindContext->index].locator;
	page = O_GET_IN_MEMORY_PAGE(blkno);

	BTREE_PAGE_READ_LEAF_ITEM(tuphdr, curTuple, page, &loc);

	if (!context->needsUndo)
	{
		bool		stillExists;

		stillExists = o_btree_modify_item_rollback(context);

		/* The rollback might have re-found the page */
		blkno = pageFindContext->items[pageFindContext->index].blkno;
		loc = pageFindContext->items[pageFindContext->index].locator;
		page = O_GET_IN_MEMORY_PAGE(blkno);

		if (stillExists)
		{
			BTREE_PAGE_READ_LEAF_ITEM(tuphdr, curTuple, page, &loc);
			Assert(tuphdr != NULL);
			stillExists = (tuphdr->deleted == BTreeLeafTupleNonDeleted);
		}

		if (!stillExists)
		{
			/* Already deleted */
			unlock_release(context, true);

			return OBTreeModifyResultDeleted;
		}
		else
		{
			/*
			 * We rollback our own changes to the version existed before.
			 * Thus, we need an undo record to modify it.
			 */
			context->needsUndo = true;
		}
	}

	if (context->undoIsReserved && context->needsUndo)
	{
		OTuple		key;
		bool		key_is_tuple;

		if (context->tupleType == BTreeKeyNonLeafKey)
		{
			key = context->tuple;
			key_is_tuple = false;
		}
		else
		{
			key = curTuple;
			key_is_tuple = true;
		}

		pageChangeCount = O_PAGE_GET_CHANGE_COUNT(page);
		undoLocation = make_undo_record(desc, key, key_is_tuple,
										BTreeOperationDelete, blkno,
										pageChangeCount, tuphdr);

		/*
		 * Fire post-undo hook with the freshly created undo location, while
		 * the leaf page is still locked.  Used by the table AM to install the
		 * PK-applied/SK-pending marker before unlock.
		 */
		if (context->callbackInfo && context->callbackInfo->postUndoRecorded)
			context->callbackInfo->postUndoRecorded(undoLocation,
													context->callbackInfo->arg);
	}
	else
	{
		undoLocation = InvalidUndoLocation;
	}

	START_CRIT_SECTION();
	page_block_reads(blkno);

	tuphdr->chainHasLocks = tuphdr->chainHasLocks ||
		XACT_INFO_IS_LOCK_ONLY(tuphdr->xactInfo);
	tuphdr->undoLocation = undoLocation;
	tuphdr->xactInfo = context->leafTuphdr.xactInfo;
	if (context->leafTuphdr.deleted == BTreeLeafTupleNonDeleted)
		tuphdr->deleted = BTreeLeafTupleDeleted;
	else
		tuphdr->deleted = context->leafTuphdr.deleted;

	/* Bridge index deleted tuples not treated as vacated */
	if (desc->type != oIndexBridge)
		PAGE_ADD_N_VACATED(page,
						   BTreeLeafTuphdrSize +
						   MAXALIGN(o_btree_len(desc, curTuple, OTupleLength)));

	MARK_DIRTY(desc, blkno);

	END_CRIT_SECTION();

	if (!OXidIsValid(context->opOxid) && is_page_worth_merging(desc, page))
	{
		(void) btree_try_merge_and_unlock(desc, blkno, false, false);
		unlock_release(context, false);
	}
	else
	{
		unlock_release(context, true);
	}

	return OBTreeModifyResultDeleted;
}

static OBTreeModifyResult
o_btree_modify_lock(BTreeModifyInternalContext *context)
{
	OBTreeFindPageContext *pageFindContext = context->pageFindContext;
	BTreeDescr *desc = pageFindContext->desc;
	UndoLocation undoLocation;
	uint32		pageChangeCount;
	OTuple		key;
	bool		key_is_tuple;
	OInMemoryBlkno blkno;
	BTreePageItemLocator loc;
	Page		page;
	OTuple		curTuple;
	BTreeLeafTuphdr *tuphdr;

	blkno = pageFindContext->items[pageFindContext->index].blkno;
	loc = pageFindContext->items[pageFindContext->index].locator;
	page = O_GET_IN_MEMORY_PAGE(blkno);

	BTREE_PAGE_READ_LEAF_ITEM(tuphdr, curTuple, page, &loc);

	if (context->lockStatus == BTreeModifySameOrStrongerLock)
	{
		unlock_release(context, true);
		return OBTreeModifyResultLocked;
	}

	Assert(context->needsUndo);
	Assert(context->undoIsReserved);
	Assert(OXidIsValid(context->opOxid));

	if (context->tupleType == BTreeKeyNonLeafKey)
	{
		key = context->tuple;
		key_is_tuple = false;
	}
	else
	{
		key = curTuple;
		key_is_tuple = true;
	}

	pageChangeCount = O_PAGE_GET_CHANGE_COUNT(page);
	undoLocation = make_undo_record(desc, key, key_is_tuple,
									BTreeOperationLock, blkno,
									pageChangeCount, tuphdr);

	START_CRIT_SECTION();
	page_block_reads(blkno);

	tuphdr->chainHasLocks = tuphdr->chainHasLocks ||
		XACT_INFO_IS_LOCK_ONLY(tuphdr->xactInfo);
	tuphdr->undoLocation = undoLocation;
	tuphdr->xactInfo = OXID_GET_XACT_INFO(context->opOxid,
										  context->lockMode,
										  true);
	tuphdr->deleted = BTreeLeafTupleNonDeleted;

	MARK_DIRTY(desc, blkno);
	END_CRIT_SECTION();
	unlock_release(context, true);

	return OBTreeModifyResultLocked;
}

static Jsonb *
prepare_modify_start_params(BTreeDescr *desc)
{
	JsonbParseState *state = NULL;
	Jsonb	   *res;

	MemoryContext mctx = MemoryContextSwitchTo(stopevents_cxt);

	pushJsonbValue(&state, WJB_BEGIN_OBJECT, NULL);
	btree_desc_stopevent_params_internal(desc, &state);
	res = JsonbValueToJsonb(pushJsonbValue(&state, WJB_END_OBJECT, NULL));
	MemoryContextSwitchTo(mctx);

	return res;
}

static void
reserve_undo_for_modification(UndoLogType undoType)
{
	if (undoType == UndoLogNone)
		return;

	if (GET_PAGE_LEVEL_UNDO_TYPE(undoType) == undoType)
	{
		(void) reserve_undo_size(undoType, O_MODIFY_UNDO_RESERVE_SIZE);
	}
	else
	{
		(void) reserve_undo_size(undoType, 2 * O_UPDATE_MAX_UNDO_SIZE);
		(void) reserve_undo_size(GET_PAGE_LEVEL_UNDO_TYPE(undoType), 2 * O_MAX_SPLIT_UNDO_IMAGE_SIZE);
	}
}

static OBTreeModifyResult
o_btree_normal_modify(BTreeDescr *desc, BTreeOperationType action,
					  OTuple tuple, BTreeKeyType tupleType,
					  Pointer key, BTreeKeyType keyType,
					  OXid opOxid, CommitSeqNo opCsn,
					  RowLockMode lockMode, BTreeLocationHint *hint,
					  BTreeLeafTupleDeletedStatus deleted,
					  BTreeModifyCallbackInfo *callbackInfo)
{
	OBTreeFindPageContext pageFindContext;
	int			pageReserveKind;
	Jsonb	   *params = NULL;
	OFindPageResult findResult;

	if (STOPEVENTS_ENABLED())
		params = prepare_modify_start_params(desc);
	STOPEVENT(STOPEVENT_MODIFY_START, params);

#ifdef IS_DEV
	/* Test hook: see orioledb.debug_modify_panic_reloid */
	if (unlikely(debug_modify_panic_reloid_guc != 0 &&
				 is_recovery_in_progress() &&
				 (Oid) debug_modify_panic_reloid_guc == desc->oids.reloid))
		elog(PANIC,
			 "debug_modify_panic_reloid: recovery PANIC on modify of "
			 "reloid %u (relnode %u)",
			 desc->oids.reloid, desc->oids.relnode);
#endif

	/* If no key is separately given, use the tuple itself */
	if (key == NULL)
	{
		key = (Pointer) &tuple;
		keyType = tupleType;
	}

	reserve_undo_for_modification(desc->undoType);

	if (OIDS_EQ_SYS_TREE(desc->oids, SYS_TREES_SHARED_ROOT_INFO))
		pageReserveKind = PPOOL_RESERVE_SHARED_INFO_INSERT;
	else
		pageReserveKind = PPOOL_RESERVE_INSERT;

	if (action != BTreeOperationDelete)
		ppool_reserve_pages(desc->ppool, pageReserveKind, 2);

	init_page_find_context(&pageFindContext, desc, COMMITSEQNO_INPROGRESS,
						   BTREE_PAGE_FIND_MODIFY | BTREE_PAGE_FIND_FIX_LEAF_SPLIT);

	if (action == BTreeOperationInsert && tupleType == BTreeKeyLeafTuple)
	{
		pageFindContext.insertTuple = tuple;
		if (OXidIsValid(opOxid))
			pageFindContext.insertXactInfo = OXID_GET_XACT_INFO(opOxid, lockMode, false);
		else
			pageFindContext.insertXactInfo = OXID_GET_XACT_INFO(BootstrapTransactionId, lockMode, false);
	}

	if (hint && OInMemoryBlknoIsValid(hint->blkno))
		findResult = refind_page(&pageFindContext, key, keyType, 0, hint->blkno, hint->pageChangeCount);
	else
		findResult = find_page(&pageFindContext, key, keyType, 0);

	/* The leaf we reached is where the caller's next insert should start */
	if (hint && action == BTreeOperationInsert &&
		(findResult == OFindPageResultSuccess ||
		 findResult == OFindPageResultInserted))
	{
		hint->blkno = pageFindContext.items[pageFindContext.index].blkno;
		hint->pageChangeCount = pageFindContext.items[pageFindContext.index].pageChangeCount;
	}

	if (findResult == OFindPageResultInserted)
	{
		Assert(action == BTreeOperationInsert);
		Assert(tupleType == BTreeKeyLeafTuple);

		if (desc->undoType != UndoLogNone)
		{
			release_undo_size(desc->undoType);
			if (GET_PAGE_LEVEL_UNDO_TYPE(desc->undoType) != desc->undoType)
				release_undo_size(GET_PAGE_LEVEL_UNDO_TYPE(desc->undoType));
		}
		ppool_release_reserved(desc->ppool, PPOOL_RESERVE_INSERT);
		Assert(!have_locked_pages());
		return OBTreeModifyResultInserted;
	}
	Assert(findResult == OFindPageResultSuccess);

	return o_btree_modify_internal(&pageFindContext, action, tuple, tupleType,
								   key, keyType, opOxid, opCsn,
								   lockMode, deleted, pageReserveKind,
								   callbackInfo);
}

#include "tableam/descr.h"
#include "tableam/key_range.h"
#include "tableam/toast.h"

#include "utils/lsyscache.h"

static bool
page_unique_check(BTreeDescr *desc, Page p, BTreePageItemLocator *locator,
				  Pointer key, OXid opOxid, OTupleXactInfo *xactInfo,
				  IndexUniqueCheck checkUnique)
{
	(void) page_locator_find_real_item(p, NULL, locator);

	while (BTREE_PAGE_LOCATOR_IS_VALID(p, locator))
	{
		int			cmp;
		OTuple		tuple;
		BTreeLeafTuphdr *pageTuphdr,
					tuphdr;

		BTREE_PAGE_READ_LEAF_ITEM(pageTuphdr, tuple, p, locator);
		cmp = o_btree_cmp(desc, &tuple, BTreeKeyLeafTuple,
						  key, BTreeKeyUniqueUpperBound);
		if (cmp > 0)
			return false;
		else if (cmp < 0 && checkUnique == UNIQUE_CHECK_EXISTING)
		{
			cmp = o_btree_cmp(desc, &tuple, BTreeKeyLeafTuple,
							  key, BTreeKeyBound);
			if (cmp == 0)
			{
				BTREE_PAGE_LOCATOR_NEXT(p, locator);
				continue;
			}
		}

		tuphdr = *pageTuphdr;
		(void) find_non_lock_only_undo_record(desc->undoType, &tuphdr);
		if (XACT_INFO_OXID_EQ(tuphdr.xactInfo, opOxid) || XACT_INFO_IS_FINISHED(tuphdr.xactInfo))
		{
			if (tuphdr.deleted != BTreeLeafTupleNonDeleted)
			{
				BTREE_PAGE_LOCATOR_NEXT(p, locator);
				continue;
			}
			*xactInfo = tuphdr.xactInfo;
			return true;
		}

		*xactInfo = tuphdr.xactInfo;
		return true;
	}
	return false;
}

static bool
slowpath_unique_check(BTreeDescr *desc, OBTreeFindPageContext *pageFindContext,
					  Pointer key, OXid opOxid, OTupleXactInfo *xactInfo,
					  IndexUniqueCheck checkUnique)
{
	Page		p;
	OFixedKey	hikey_buf;

	btree_find_context_from_modify_to_read(pageFindContext,
										   key, BTreeKeyUniqueLowerBound, 0);

	p = pageFindContext->img;

	while (true)
	{
		int			cmp;
		OTuple		hikey;

		if (page_unique_check(desc, p, &pageFindContext->items[pageFindContext->index].locator,
							  key, opOxid, xactInfo, checkUnique))
			return true;

		if (O_PAGE_IS(p, RIGHTMOST))
			break;

		BTREE_PAGE_GET_HIKEY(hikey, p);

		cmp = o_btree_cmp(desc, &hikey, BTreeKeyNonLeafKey,
						  key, BTreeKeyUniqueUpperBound);
		if (cmp > 0)
			break;

		(void) find_right_page(pageFindContext, &hikey_buf);

		/*
		 * Due to concurrent merges, some tuples might be lower than the
		 * unique key.  So, we can't just start from the beginning, but have
		 * to find the right position on the page.
		 */
		btree_page_search(desc, p, key, BTreeKeyUniqueLowerBound,
						  NULL, &pageFindContext->items[pageFindContext->index].locator);
	}
	return false;
}

OBTreeModifyResult
o_btree_insert_unique(BTreeDescr *desc, OTuple tuple, BTreeKeyType tupleType,
					  Pointer key, BTreeKeyType keyType,
					  OXid opOxid, CommitSeqNo opCsn,
					  RowLockMode lockMode, BTreeLocationHint *hint,
					  BTreeModifyCallbackInfo *callbackInfo,
					  IndexUniqueCheck checkUnique)
{
	OBTreeFindPageContext pageFindContext;
	int			pageReserveKind;
	bool		fastpath;
	Page		p;
	OInMemoryBlkno blkno;
	uint32		pageChangeCount;
	LWLock	   *uniqueLock;
	OBTreeModifyResult result;
	Jsonb	   *params = NULL;
	OFindPageResult findResult PG_USED_FOR_ASSERTS_ONLY;
	bool		found_but_insert;

	Assert(checkUnique == UNIQUE_CHECK_YES || checkUnique == UNIQUE_CHECK_EXISTING || checkUnique == UNIQUE_CHECK_PARTIAL);

	if (STOPEVENTS_ENABLED())
		params = prepare_modify_start_params(desc);
	STOPEVENT(STOPEVENT_MODIFY_START, params);

	Assert(key != NULL && keyType == BTreeKeyBound);

	reserve_undo_for_modification(desc->undoType);

	if (OIDS_EQ_SYS_TREE(desc->oids, SYS_TREES_SHARED_ROOT_INFO))
		pageReserveKind = PPOOL_RESERVE_SHARED_INFO_INSERT;
	else
		pageReserveKind = PPOOL_RESERVE_INSERT;

	ppool_reserve_pages(desc->ppool, pageReserveKind, 2);

	init_page_find_context(&pageFindContext, desc, COMMITSEQNO_INPROGRESS,
						   BTREE_PAGE_FIND_MODIFY |
						   BTREE_PAGE_FIND_IMAGE |
						   BTREE_PAGE_FIND_FIX_LEAF_SPLIT);

	if (hint && OInMemoryBlknoIsValid(hint->blkno))
		findResult = refind_page(&pageFindContext, key,
								 BTreeKeyUniqueLowerBound, 0,
								 hint->blkno, hint->pageChangeCount);
	else
		findResult = find_page(&pageFindContext, key,
							   BTreeKeyUniqueLowerBound, 0);

	Assert(findResult == OFindPageResultSuccess);

retry:

	/*
	 * Interruptible for the same reason as o_btree_modify_internal()'s retry
	 * loop: the unique-check path also retries under a row-lock conflict (the
	 * wait_for_oxid() paths below), and must remain cancellable.  Safe under
	 * the page lock -- see the note there.
	 */
	CHECK_FOR_INTERRUPTS();

	fastpath = false;
	found_but_insert = false;
	blkno = pageFindContext.items[pageFindContext.index].blkno;
	pageChangeCount = pageFindContext.items[pageFindContext.index].pageChangeCount;
	p = O_GET_IN_MEMORY_PAGE(blkno);
	if (O_PAGE_IS(p, RIGHTMOST))
	{
		fastpath = true;
	}
	else
	{
		OTuple		hikey;

		BTREE_PAGE_GET_HIKEY(hikey, p);
		fastpath = (o_btree_cmp(desc, &hikey, BTreeKeyNonLeafKey,
								key, BTreeKeyUniqueUpperBound) >= 0);
	}

	uniqueLock = &unique_locks[o_btree_unique_hash(desc, tuple) % num_unique_locks].lock;

	/*---
	 * We can do fast path unique check if we know that the required key range
	 * resides the single page, and we managed to take a unique lwlock
	 * simultaneously.
	 *
	 * It might seem that we don't need unique lwlock as soon as we see all the
	 * key range in the locked page.  However, consider the following example.
	 *
	 * s1: Unique lwlock acquire
	 * s1: Slow path check
	 * Page merge
	 * s2: Fast patch check
	 * s2: Insert
	 * s1: Insert
	 *
	 * Due to page merge, we might end up with double insert.  This even fast
	 * path check requires unique lwlock.
	 */
	if (fastpath && LWLockConditionalAcquire(uniqueLock, LW_EXCLUSIVE))
	{
		OTupleXactInfo xactInfo;
		bool		refind = false;

		if (page_unique_check(desc, p, &pageFindContext.items[pageFindContext.index].locator,
							  key, opOxid, &xactInfo, checkUnique))
		{
			OTuple		curTuple;
			BTreeLocationHint cbHint = {pageFindContext.items[pageFindContext.index].blkno, pageFindContext.items[pageFindContext.index].pageChangeCount};
			BTreeLeafTuphdr *tuphdr;

			BTREE_PAGE_READ_LEAF_ITEM(tuphdr, curTuple, p, &pageFindContext.items[pageFindContext.index].locator);

			if (XACT_INFO_OXID_EQ(xactInfo, opOxid) || XACT_INFO_IS_FINISHED(xactInfo))
			{
				OBTreeModifyCallbackAction cbAction PG_USED_FOR_ASSERTS_ONLY;

				if (callbackInfo->modifyCallback)
				{
					cbAction = callbackInfo->modifyCallback(desc,
															curTuple, &tuple, opOxid,
															xactInfo, tuphdr->undoLocation,
															&lockMode, &cbHint, callbackInfo->arg);

					/*
					 * We could support other callback actions, but it's not
					 * yet needed.
					 */
					Assert(cbAction == OBTreeCallbackActionDoNothing);
				}
				if (checkUnique == UNIQUE_CHECK_YES)
				{
					unlock_page(blkno);
					LWLockRelease(uniqueLock);
					return OBTreeModifyResultFound;
				}
				else
				{
					found_but_insert = true;
					refind = true;
				}
			}
			else
			{
				OBTreeWaitCallbackAction cbAction;

				LWLockRelease(uniqueLock);
				if (callbackInfo->waitCallback)
				{
					cbAction = callbackInfo->waitCallback(desc,
														  curTuple, &tuple, XACT_INFO_GET_OXID(xactInfo),
														  xactInfo, tuphdr->undoLocation,
														  &lockMode, &cbHint, callbackInfo->arg);
					Assert(cbAction != OBTreeCallbackActionXidNoWait);
					if (cbAction == OBTreeCallbackActionXidExit)
					{
						if (checkUnique == UNIQUE_CHECK_YES)
						{
							unlock_page(blkno);
							return OBTreeModifyResultFound;
						}
						else
						{
							found_but_insert = true;
							refind = true;
						}
					}
				}
				unlock_page(blkno);
				wait_for_oxid(XACT_INFO_GET_OXID(xactInfo), false);
				findResult = refind_page(&pageFindContext, key,
										 BTreeKeyUniqueLowerBound, 0,
										 blkno, pageChangeCount);
				Assert(findResult == OFindPageResultSuccess);
				goto retry;
			}
		}
		else
			refind = true;

		if (refind)
		{
			/*
			 * We've to find appropriate offset for the new tuple.  It should
			 * be within the page, but can not match current offset, because
			 * we've searched for BTreeUniqueMinBound.
			 */
			btree_page_search(desc, p, key, BTreeKeyBound,
							  NULL, &pageFindContext.items[pageFindContext.index].locator);
		}
	}
	else
	{
		OTupleXactInfo xactInfo;
		bool		refind = false;

		/*
		 * Evade deadlock: unlock the page before taking an unique lwlock.
		 */
		unlock_page(blkno);
		if (STOPEVENTS_ENABLED())
			params = prepare_modify_start_params(desc);
		STOPEVENT(STOPEVENT_UNIQUE_PAGE_UNLOCKED, params);

		LWLockAcquire(uniqueLock, LW_EXCLUSIVE);

		if (slowpath_unique_check(desc, &pageFindContext, key,
								  opOxid, &xactInfo, checkUnique))
		{
			BTreePageItemLocator *loc = &pageFindContext.items[pageFindContext.index].locator;
			OTuple		curTuple;
			BTreeLocationHint cbHint = {pageFindContext.items[pageFindContext.index].blkno, pageFindContext.items[pageFindContext.index].pageChangeCount};
			BTreeLeafTuphdr *tuphdr;

			p = O_GET_IN_MEMORY_PAGE(pageFindContext.items[pageFindContext.index].blkno);
			BTREE_PAGE_READ_LEAF_ITEM(tuphdr, curTuple, p, loc);
			if (XACT_INFO_OXID_EQ(xactInfo, opOxid) || XACT_INFO_IS_FINISHED(xactInfo))
			{
				OBTreeModifyCallbackAction cbAction PG_USED_FOR_ASSERTS_ONLY;

				if (callbackInfo->modifyCallback)
				{
					cbAction = callbackInfo->modifyCallback(desc,
															curTuple, &tuple, opOxid,
															xactInfo, tuphdr->undoLocation,
															&lockMode, &cbHint, callbackInfo->arg);

					/*
					 * We could support other callback actions, but it's not
					 * yet needed.
					 */
					Assert(cbAction == OBTreeCallbackActionDoNothing);
				}
				LWLockRelease(uniqueLock);
				if (checkUnique == UNIQUE_CHECK_YES)
					return OBTreeModifyResultFound;
				else
				{
					found_but_insert = true;
					refind = true;
				}
			}
			else
			{
				OBTreeWaitCallbackAction cbAction;

				LWLockRelease(uniqueLock);

				if (callbackInfo->waitCallback)
				{
					cbAction = callbackInfo->waitCallback(desc,
														  curTuple, &tuple, XACT_INFO_GET_OXID(xactInfo),
														  tuphdr->undoLocation,
														  xactInfo, &lockMode, &cbHint, callbackInfo->arg);
					Assert(cbAction != OBTreeCallbackActionXidNoWait);
					if (cbAction == OBTreeCallbackActionXidExit)
					{
						if (checkUnique == UNIQUE_CHECK_YES)
							return OBTreeModifyResultFound;
						else
						{
							found_but_insert = true;
							refind = true;
						}
					}
				}
				wait_for_oxid(XACT_INFO_GET_OXID(xactInfo), false);
				BTREE_PAGE_FIND_SET(&pageFindContext, MODIFY);
				findResult = refind_page(&pageFindContext, key,
										 BTreeKeyUniqueLowerBound, 0,
										 blkno, pageChangeCount);
				Assert(findResult == OFindPageResultSuccess);
				goto retry;
			}
		}
		else
			refind = true;

		if (refind)
		{
			BTREE_PAGE_FIND_SET(&pageFindContext, MODIFY);
			findResult = find_page(&pageFindContext, key, BTreeKeyBound, 0);
			Assert(findResult == OFindPageResultSuccess);
		}
	}

	if (checkUnique != UNIQUE_CHECK_EXISTING)
	{
		result = o_btree_modify_internal(&pageFindContext, BTreeOperationInsert,
										 tuple, tupleType, key,
										 keyType, opOxid, opCsn, lockMode,
										 BTreeLeafTupleNonDeleted, pageReserveKind,
										 callbackInfo);
	}
	else
	{
		unlock_page(blkno);
		result = found_but_insert ? OBTreeModifyResultFound : OBTreeModifyResultNotFound;
	}
	if (result == OBTreeModifyResultInserted && found_but_insert)
		result = OBTreeModifyResultFound;

	if (STOPEVENTS_ENABLED())
		params = prepare_modify_start_params(desc);
	STOPEVENT(STOPEVENT_UNIQUE_INSERT_DONE, params);
	LWLockRelease(uniqueLock);
	return result;
}

OBTreeModifyResult
o_btree_modify(BTreeDescr *desc, BTreeOperationType action,
			   OTuple tuple, BTreeKeyType tupleType,
			   Pointer key, BTreeKeyType keyType,
			   OXid oxid, CommitSeqNo csn, RowLockMode lockMode,
			   BTreeLocationHint *hint, BTreeModifyCallbackInfo *callbackInfo)
{
	return o_btree_normal_modify(desc, action, tuple, tupleType,
								 key, keyType, oxid, csn, lockMode,
								 hint, BTreeLeafTupleNonDeleted, callbackInfo);
}

OBTreeModifyResult
o_btree_delete_moved_partitions(BTreeDescr *desc, Pointer key,
								BTreeKeyType keyType, OXid oxid,
								CommitSeqNo csn,
								BTreeLocationHint *hint,
								BTreeModifyCallbackInfo *callbackInfo)
{
	OTuple		nullTup;

	O_TUPLE_SET_NULL(nullTup);

	return o_btree_normal_modify(desc, BTreeOperationDelete,
								 nullTup, BTreeKeyNone,
								 key, keyType, oxid, csn, RowLockUpdate,
								 hint, BTreeLeafTupleMovedPartitions,
								 callbackInfo);
}

OBTreeModifyResult
o_btree_delete_pk_changed(BTreeDescr *desc, Pointer key,
						  BTreeKeyType keyType, OXid oxid,
						  CommitSeqNo csn,
						  BTreeLocationHint *hint,
						  BTreeModifyCallbackInfo *callbackInfo)
{
	OTuple		nullTup;

	O_TUPLE_SET_NULL(nullTup);

	return o_btree_normal_modify(desc, BTreeOperationDelete,
								 nullTup, BTreeKeyNone,
								 key, keyType, oxid, csn, RowLockUpdate,
								 hint, BTreeLeafTuplePKChanged,
								 callbackInfo);
}

bool
o_btree_autonomous_insert(BTreeDescr *desc, OTuple tuple)
{
	OAutonomousTxState state;
	OBTreeModifyResult result;

	if (desc->undoType != UndoLogNone)
	{
		start_autonomous_transaction(&state);
		PG_TRY();
		{
			result = o_btree_normal_modify(desc, BTreeOperationInsert,
										   tuple, BTreeKeyLeafTuple,
										   NULL, BTreeKeyNone,
										   get_current_oxid(),
										   COMMITSEQNO_INPROGRESS,
										   RowLockUpdate,
										   NULL, BTreeLeafTupleNonDeleted,
										   &nullCallbackInfo);
			/* no version is necessary here for system trees other than OTable */
			if (result == OBTreeModifyResultInserted)
				o_wal_insert(desc, tuple, REPLICA_IDENTITY_DEFAULT, O_TABLE_INVALID_VERSION);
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
		result = o_btree_normal_modify(desc, BTreeOperationInsert,
									   tuple, BTreeKeyLeafTuple,
									   NULL, BTreeKeyNone,
									   InvalidOXid,
									   COMMITSEQNO_INPROGRESS,
									   RowLockUpdate,
									   NULL, BTreeLeafTupleNonDeleted,
									   &nullCallbackInfo);
	}

	return (result == OBTreeModifyResultInserted);
}

bool
o_btree_autonomous_delete(BTreeDescr *desc, OTuple key, BTreeKeyType keyType,
						  BTreeLocationHint *hint)
{
	OAutonomousTxState state;
	OBTreeModifyResult result;

	Assert(keyType == BTreeKeyLeafTuple || keyType == BTreeKeyNonLeafKey);

	if (desc->undoType != UndoLogNone)
	{
		start_autonomous_transaction(&state);
		PG_TRY();
		{
			result = o_btree_normal_modify(desc, BTreeOperationDelete,
										   key, keyType,
										   NULL, BTreeKeyNone,
										   get_current_oxid(), COMMITSEQNO_INPROGRESS,
										   RowLockUpdate,
										   hint, BTreeLeafTupleNonDeleted,
										   &nullCallbackInfo);
			Assert(IS_SYS_TREE_OIDS(desc->oids));
			/* no version is necessary here for system trees other than OTable */
			if (result == OBTreeModifyResultDeleted)
			{
				if (keyType == BTreeKeyLeafTuple)
					o_wal_delete(desc, key, REPLICA_IDENTITY_DEFAULT, O_TABLE_INVALID_VERSION);
				else if (keyType == BTreeKeyNonLeafKey)
					o_wal_delete_key(desc, key, false, O_TABLE_INVALID_VERSION);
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
		result = o_btree_normal_modify(desc, BTreeOperationDelete,
									   key, keyType,
									   NULL, BTreeKeyNone,
									   InvalidOXid, COMMITSEQNO_INPROGRESS,
									   RowLockUpdate,
									   hint, BTreeLeafTupleNonDeleted,
									   &nullCallbackInfo);
	}

	return (result == OBTreeModifyResultDeleted);
}
