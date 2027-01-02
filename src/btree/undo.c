/*-------------------------------------------------------------------------
 *
 * undo.c
 *		Routines dealing with undo records of orioledb B-tree.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/btree/undo.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "orioledb.h"

#include "btree/find.h"
#include "btree/io.h"
#include "btree/merge.h"
#include "btree/page_chunks.h"
#include "btree/scan.h"
#include "btree/undo.h"
#include "catalog/o_sys_cache.h"
#include "catalog/o_tables.h"
#include "recovery/recovery.h"
#include "rewind/rewind.h"
#include "tableam/descr.h"
#include "transam/oxid.h"
#include "transam/undo.h"
#include "utils/memutils.h"
#include "utils/palloc.h"
#include "utils/stopevent.h"
#include "utils/page_pool.h"

#include "access/transam.h"
#include "miscadmin.h"
#include "port/pg_bitutils.h"
#include "utils/inval.h"
#include "utils/wait_event.h"

static void clean_chain_has_locks_flag(UndoLogType undoType,
									   UndoLocation location,
									   BTreeLeafTuphdr *pageTuphdr,
									   OInMemoryBlkno blkno);
static bool update_leaf_header_in_undo_if_exists(UndoLogType undoType,
												 BTreeLeafTuphdr *tuphdr,
												 UndoLocation location);
static bool get_prev_leaf_header_from_undo_if_exists(UndoLogType undoType,
													 BTreeLeafTuphdr *tuphdr);
static void update_leaf_header_in_undo(UndoLogType undoType,
									   BTreeLeafTuphdr *tuphdr,
									   UndoLocation location);
static LocationIndex get_prev_leaf_tuple_size_from_undo(UndoLogType undoType,
														UndoLocation undoLocation);

static inline void
freeze_row_version(BTreeLeafTuphdr *hdr)
{
	hdr->xactInfo = OXID_GET_XACT_INFO(BootstrapTransactionId, RowLockUpdate, false);
	hdr->undoLocation = InvalidUndoLocation;
	hdr->chainHasLocks = false;
}

/* A lock cannot outlive the undo retained by its transaction. */
static inline bool
row_lock_undo_expired(UndoLogType undoType, UndoLocation location)
{
	return UndoLocationIsValid(location) && !UNDO_REC_EXISTS(undoType, location);
}

/*
 * Walking a tuple's undo chain for row-level locks.
 *
 * A reader following the chain for a version gets through a lock dispatch
 * record without noticing it: the lock-only header points at the dispatch
 * record's header, which is the version.  Whoever looks for locks follows the
 * dispatch record's lock chain instead, and takes the dispatch record's
 * version once the lock chain ends.  See BTreeLockDispatchUndoStackItem.
 */
typedef struct
{
	UndoLocation raw;			/* undoLocation as the header stores it */
	UndoLocation inner;			/* dispatch record whose lockChain leads to
								 * the header's target, or invalid */
	UndoLocation outer;			/* the first dispatch record on the way */
} LockChainLink;

typedef struct
{
	/* dispatch record whose lock chain the walk is in, or invalid */
	UndoLocation versionDispatch;
} LockChainWalk;

#define LOCK_DISPATCH_ITEM(location) \
	((location) - offsetof(BTreeModifyUndoStackItem, tuphdr))
#define LOCK_DISPATCH_CHAIN(location) \
	(LOCK_DISPATCH_ITEM(location) + \
	 offsetof(BTreeLockDispatchUndoStackItem, lockChain))

/*
 * If location is a lock dispatch record, places its lock chain into
 * *lockChain and returns true.
 */
static bool
lock_dispatch_get_chain(UndoLogType undoType, UndoLocation location,
						UndoLocation *lockChain)
{
	UndoStackItem header;

	if (!UndoLocationIsValid(location))
		return false;
	if (!undo_read_if_exists(undoType, LOCK_DISPATCH_ITEM(location),
							 sizeof(header), (Pointer) &header))
		return false;
	if (header.type != LockDispatchUndoItemType)
		return false;
	return undo_read_if_exists(undoType, LOCK_DISPATCH_CHAIN(location),
							   sizeof(*lockChain), (Pointer) lockChain);
}

/*
 * Makes *hdr lead where a lock walker goes on: past the dispatch records a
 * lock-only header points to, into their lock chain.  *link remembers the
 * way, for lock_chain_unlink() and lock_chain_stored().
 */
static void
lock_chain_resolve(UndoLogType undoType, BTreeLeafTuphdr *hdr,
				   LockChainLink *link)
{
	UndoLocation lockChain;

	link->raw = hdr->undoLocation;
	link->inner = InvalidUndoLocation;
	link->outer = InvalidUndoLocation;

	if (!XACT_INFO_IS_LOCK_ONLY(hdr->xactInfo))
		return;

	while (lock_dispatch_get_chain(undoType, hdr->undoLocation, &lockChain))
	{
		if (!UndoLocationIsValid(link->outer))
			link->outer = hdr->undoLocation;
		link->inner = hdr->undoLocation;
		hdr->undoLocation = lockChain;
	}
}

/*
 * Moves *hdr, resolved, to the header it leads to and resolves that one.
 * *location gets where the new header is stored, *raw the header the
 * record holds -- they differ when the record ends the lock chain of a
 * dispatch record, which then gives its version instead.  Returns false if
 * the undo is gone.
 */
static bool
lock_chain_step(UndoLogType undoType, LockChainWalk *walk,
				BTreeLeafTuphdr *hdr, LockChainLink *link,
				UndoLocation *location, BTreeLeafTuphdr *raw)
{
	UndoLocation loc = hdr->undoLocation;
	BTreeLeafTuphdr next = {0, 0};

	if (UndoLocationIsValid(link->outer) &&
		!UndoLocationIsValid(walk->versionDispatch))
		walk->versionDispatch = link->outer;

	if (!UndoLocationIsValid(loc) ||
		!undo_read_if_exists(undoType, loc, sizeof(next), (Pointer) &next))
	{
		/* The lock has expired, but a dispatch can still hold the version. */
		if (!XACT_INFO_IS_LOCK_ONLY(hdr->xactInfo) ||
			!row_lock_undo_expired(undoType, loc) ||
			!UndoLocationIsValid(walk->versionDispatch))
			return false;
		loc = walk->versionDispatch;
		walk->versionDispatch = InvalidUndoLocation;
		if (!undo_read_if_exists(undoType, loc, sizeof(next), (Pointer) &next))
			return false;
	}
	if (raw)
		*raw = next;

	if (UndoLocationIsValid(walk->versionDispatch) &&
		!XACT_INFO_IS_LOCK_ONLY(next.xactInfo))
	{
		loc = walk->versionDispatch;
		walk->versionDispatch = InvalidUndoLocation;
		if (!undo_read_if_exists(undoType, loc, sizeof(next), (Pointer) &next))
			return false;
	}

	*hdr = next;
	*location = loc;
	lock_chain_resolve(undoType, hdr, link);
	return true;
}

/*
 * Takes the lock record the resolved lock-only header *cur leads to out of
 * the chain: *cur takes over *raw, what the record holds.  The caller then
 * stores lock_chain_stored() where *cur came from.
 *
 * A dispatch record on the way stays, so that the page keeps leading to the
 * version it holds: the lock goes from its lock chain instead, and once no
 * lock is left there *cur becomes the version.
 */
static void
lock_chain_unlink(UndoLogType undoType, BTreeLeafTuphdr *cur,
				  LockChainLink *link, const BTreeLeafTuphdr *raw)
{
	if (!UndoLocationIsValid(link->outer))
	{
		cur->xactInfo = raw->xactInfo;
		cur->undoLocation = raw->undoLocation;
		cur->chainHasLocks = raw->chainHasLocks;
	}
	else if (XACT_INFO_IS_LOCK_ONLY(raw->xactInfo))
	{
		UndoLocation lockChain = raw->undoLocation;

		(void) undo_write_if_exists(undoType, LOCK_DISPATCH_CHAIN(link->inner),
									sizeof(lockChain), (Pointer) &lockChain);
		cur->xactInfo = raw->xactInfo;
		cur->undoLocation = link->raw;
		cur->chainHasLocks = raw->chainHasLocks;
	}
	else
	{
		BTreeLeafTuphdr version = {0, 0};

		if (!undo_read_if_exists(undoType, link->outer, sizeof(version),
								 (Pointer) &version))
			version = *raw;
		cur->xactInfo = version.xactInfo;
		cur->undoLocation = version.undoLocation;
		cur->chainHasLocks = version.chainHasLocks;
	}
	lock_chain_resolve(undoType, cur, link);
}

/*
 * The header to store for the resolved *cur.
 */
static BTreeLeafTuphdr
lock_chain_stored(const BTreeLeafTuphdr *cur, const LockChainLink *link)
{
	BTreeLeafTuphdr stored = *cur;

	stored.undoLocation = link->raw;
	return stored;
}

/*
 * The location a new record linking to the given tuple header must be past.
 */
static inline UndoLocation
undo_link_location(BTreeLeafTuphdr *tuphdr)
{
	if (tuphdr && UndoLocationIsValid(tuphdr->undoLocation))
		return tuphdr->undoLocation;
	return InvalidUndoLocation;
}

/*
 * Writes a lock dispatch record whose version is *version and whose lock
 * chain starts at lockChain.  The caller must have the undo reserved.
 */
static UndoLocation
make_lock_dispatch(BTreeDescr *desc, BTreeLeafTuphdr *version,
				   UndoLocation lockChain, OInMemoryBlkno blkno,
				   uint32 pageChangeCount)
{
	BTreeLockDispatchUndoStackItem *item;
	UndoLocation location;
	UndoLocation after = undo_link_location(version);

	if (UndoLocationIsValid(lockChain) &&
		(!UndoLocationIsValid(after) || lockChain > after))
		after = lockChain;

	item = (BTreeLockDispatchUndoStackItem *) get_undo_record_after(desc->undoType,
																	&location,
																	O_LOCK_DISPATCH_UNDO_SIZE,
																	after);
	memset(item, 0, sizeof(*item));
	item->base.header.type = LockDispatchUndoItemType;
	item->base.header.indexType = desc->type;
	item->base.header.itemSize = sizeof(*item);
	item->base.header.prev = InvalidUndoLocation;
	item->base.action = BTreeOperationLock;
	item->base.oids = desc->oids;
	item->base.blkno = blkno;
	item->base.pageChangeCount = pageChangeCount;
	item->base.tuphdr = *version;
	item->lockChain = lockChain;
	release_reserved_undo_location(desc->undoType);

	return location + offsetof(BTreeModifyUndoStackItem, tuphdr);
}

/*
 * A dispatch record is on no undo stack, so this is never called.
 */
void
lock_dispatch_undo_callback(UndoLogType undoType, UndoLocation location,
							UndoStackItem *baseItem, OXid oxid,
							OUndoCallbackStage stage, bool changeCountsValid)
{
	elog(PANIC, "lock dispatch undo record at " UINT64_FORMAT " is on an undo stack",
		 location);
}

/*
 * A merge can also be refused without looking at the siblings: no room in
 * the page-level undo log for the page images it would write.  A merge
 * reserves without waiting, and reserve_undo_size_extended() then refuses
 * when advanceReservedLocation + size is beyond either
 * minProcReservedLocation or writtenLocation plus the ring size.
 * advanceReservedLocation never goes backwards, so the answer cannot change
 * until one of those two moves.  Remember both for each undo log that
 * refused, and don't ask that log again until either moves.
 */
typedef struct
{
	uint64		minProcReservedLocation;
	uint64		writtenLocation;
	bool		valid;
} MergeUndoRefusal;

static MergeUndoRefusal mergeUndoRefusals[(int) UndoLogsCount];

static void
undo_merge_forget_undo_refusal(BTreeDescr *desc)
{
	if (desc->undoType == UndoLogNone)
		return;

	mergeUndoRefusals[(int) GET_PAGE_LEVEL_UNDO_TYPE(desc->undoType)].valid = false;
}

static void
undo_merge_remember_undo_refusal(BTreeDescr *desc)
{
	UndoLogType undoType;
	UndoMeta   *meta;
	MergeUndoRefusal *refusal;

	if (desc->undoType == UndoLogNone)
		return;

	undoType = GET_PAGE_LEVEL_UNDO_TYPE(desc->undoType);
	meta = get_undo_meta_by_type(undoType);
	refusal = &mergeUndoRefusals[(int) undoType];
	refusal->minProcReservedLocation = pg_atomic_read_u64(&meta->minProcReservedLocation);
	refusal->writtenLocation = pg_atomic_read_u64(&meta->writtenLocation);
	refusal->valid = true;
}

/*
 * Is the page-level undo log of this tree still as full as when it last
 * refused us?
 */
static bool
undo_merge_is_undo_refused(BTreeDescr *desc)
{
	UndoLogType undoType;
	UndoMeta   *meta;
	MergeUndoRefusal *refusal;

	if (desc->undoType == UndoLogNone)
		return false;

	undoType = GET_PAGE_LEVEL_UNDO_TYPE(desc->undoType);
	refusal = &mergeUndoRefusals[(int) undoType];
	if (!refusal->valid)
		return false;

	meta = get_undo_meta_by_type(undoType);
	if (pg_atomic_read_u64(&meta->minProcReservedLocation) == refusal->minProcReservedLocation &&
		pg_atomic_read_u64(&meta->writtenLocation) == refusal->writtenLocation)
	{
		btree_merge_count_skip_undo();
		return true;
	}
	return false;
}

/*
 * Add page image to the undo log.
 */
UndoLocation
page_add_image_to_undo(BTreeDescr *desc, Pointer p, CommitSeqNo imageCsn,
					   OTuple *splitKey, LocationIndex splitKeyLen)
{
	UndoLocation undoLocation;
	Pointer		ptr;
	UndoLogType undoType = GET_PAGE_LEVEL_UNDO_TYPE(desc->undoType);

	Assert(O_PAGE_IS(p, LEAF));

	Assert(desc->undoType != UndoLogNone);

	/*
	 * Differential split: when the split drops no tuple physically, the two
	 * post-split halves are an exact partition of the original page, so each
	 * half can be reconstructed from the newer half carried forward in the
	 * reader's buffer.  Store only the split key plus the original page's
	 * undo continuation instead of a full page copy.  See
	 * get_page_from_undo().
	 *
	 * A differential half only ever covers a single leaf's key range, which
	 * is all a point lookup (MVCC) needs.  A sequential scan, however,
	 * reconstructs whole historical pages and relies on the undo image
	 * covering the full pre-split key range; across multi-level splits a half
	 * cannot provide that.  So fall back to a full image whenever a
	 * sequential scan is active on this tree -- it may read this image
	 * through the undo chain.  (Index/range scans clip per-tuple to the
	 * current leaf and are unaffected.)
	 */
	if (splitKey && !page_op_drops_tuple(desc, p, imageCsn) &&
		meta_page_get_num_seq_scans(desc->rootInfo.metaPageBlkno) == 0)
	{
		BTreePageHeader *php = (BTreePageHeader *) p;
		UndoPageImageSplitDiffHeader *sdHeader;

		ptr = get_undo_record(undoType, &undoLocation,
							  O_SPLIT_DIFF_UNDO_IMAGE_SIZE(splitKeyLen));

		sdHeader = (UndoPageImageSplitDiffHeader *) ptr;
		memset(sdHeader, 0, sizeof(*sdHeader));
		sdHeader->type = UndoPageImageSplitDiff;
		sdHeader->splitKeyFlags = splitKey->formatFlags;
		sdHeader->splitKeyLen = splitKeyLen;
		sdHeader->origCsn = php->csn;
		sdHeader->origUndoLoc = php->undoLocation;
		memcpy(ptr + MAXALIGN(sizeof(*sdHeader)), splitKey->data, splitKeyLen);

		release_reserved_undo_location(undoType);
		return undoLocation;
	}

	if (splitKey)
	{
		UndoPageImageSplitHeader *splitHeader;

		ptr = get_undo_record(undoType, &undoLocation,
							  O_SPLIT_UNDO_IMAGE_SIZE(splitKeyLen));

		splitHeader = (UndoPageImageSplitHeader *) ptr;
		memset(splitHeader, 0, sizeof(*splitHeader));
		splitHeader->type = UndoPageImageSplit;
		splitHeader->splitKeyFlags = splitKey->formatFlags;
		splitHeader->splitKeyLen = splitKeyLen;
		ptr += MAXALIGN(sizeof(*splitHeader));
		memcpy(ptr, p, ORIOLEDB_BLCKSZ);
		ptr += ORIOLEDB_BLCKSZ;
		memcpy(ptr, splitKey->data, splitKeyLen);
	}
	else
	{
		UndoPageImageHeader *header;

		ptr = get_undo_record(undoType, &undoLocation,
							  O_COMPACT_UNDO_IMAGE_SIZE);

		header = (UndoPageImageHeader *) ptr;
		header->type = UndoPageImageCompact;
		ptr += MAXALIGN(sizeof(*header));
		memcpy(ptr, p, ORIOLEDB_BLCKSZ);
	}

	release_reserved_undo_location(undoType);

	return undoLocation;
}

/*
 * Given page item modified by in-progress transaction.  Rollback changes
 * using undo chain.  Specify 'wholeChain' flag to revert all in-progress
 * changes from the chain.  Otherwise, only last change item is reverted.
 *
 * Return true if page item still exists.
 *
 * 'nonLockTuphdrPtr' and 'nonLockUndoLocation' are a hint to the first
 * non-lock-only undo record in the chain.
 *
 * If 'roomNeeded' is given and the item is too short for the version to put
 * back, stop there and set *roomNeeded to the item size required.
 */
bool
page_item_rollback(BTreeDescr *desc, Page p, BTreePageItemLocator *locator,
				   bool wholeChain, BTreeLeafTuphdr *nonLockTuphdrPtr,
				   UndoLocation nonLockUndoLocation,
				   LocationIndex *roomNeeded)
{
	Pointer		item;
	BTreeLeafTuphdr *tuphdr,
				nonLockTuphdr;
	UndoLocation freshDispatch = InvalidUndoLocation;

	item = BTREE_PAGE_LOCATOR_GET_ITEM(p, locator);
	tuphdr = (BTreeLeafTuphdr *) item;

	if (!nonLockTuphdrPtr)
	{
		nonLockTuphdr = *tuphdr;
		nonLockTuphdrPtr = &nonLockTuphdr;
		nonLockUndoLocation = find_non_lock_only_undo_record(desc->undoType,
															 nonLockTuphdrPtr);
	}

retry:

	Assert(O_PAGE_IS(p, LEAF));

	if (tuphdr->deleted != BTreeLeafTupleNonDeleted)
	{
		OTuple		prev_tuple;

		/*
		 * Revert deletion.  Assuming tuple is deleted, we shouldn't have any
		 * row-level lock on this tuple.
		 */
		Assert(!UndoLocationIsValid(nonLockUndoLocation));

		/*
		 * Bridge index: the "revert insertion" branch below marks the tuple
		 * deleted in place without touching tuphdr->undoLocation (which still
		 * carries the INSERT's InvalidUndoLocation | command sentinel).  If a
		 * later rollback re-enters here on the same tuple, there is no chain
		 * to follow -- the rollback was already applied.
		 */
		if (desc->type == oIndexBridge &&
			!UndoLocationIsValid(tuphdr->undoLocation))
			return true;

		Assert(UndoLocationIsValid(tuphdr->undoLocation));
		Assert(UNDO_REC_EXISTS(desc->undoType, tuphdr->undoLocation));

		get_prev_leaf_header_from_undo(desc->undoType, tuphdr, true);
		BTREE_PAGE_READ_TUPLE(prev_tuple, p, locator);
		/* Bridge index deleted tuples not treated as vacated */
		if (desc->type != oIndexBridge)
		{
			PAGE_SUB_N_VACATED(p,
							   BTreeLeafTuphdrSize +
							   MAXALIGN(o_btree_len(desc, prev_tuple, OTupleLength)));
		}
		tuphdr->formatFlags = 0;

		if (!UndoLocationIsValid(nonLockUndoLocation))
			*nonLockTuphdrPtr = *tuphdr;

		if (!XACT_INFO_IS_FINISHED(tuphdr->xactInfo) && wholeChain)
			goto retry;
	}
	else if (UndoLocationIsValid(nonLockTuphdrPtr->undoLocation))
	{
		/*
		 * Current tuple is not deleted.  And there is a pointer to previous
		 * version in chain.  This must be update (or insert to previously
		 * deleted tuple).
		 */
		OTuple		tuple;
		int			prev_tuplen,
					tuplen,
					itemlen;
		BTreeLeafTuphdr prev_header;

		prev_header = *nonLockTuphdrPtr;
		tuple.formatFlags = BTREE_PAGE_GET_ITEM_FLAGS(p, locator);
		tuple.data = item + BTreeLeafTuphdrSize;
		prev_tuplen = o_btree_len(desc, tuple, OTupleLength);

		if (roomNeeded)
		{
			LocationIndex itemSize;

			itemSize = BTreeLeafTuphdrSize +
				MAXALIGN(get_prev_leaf_tuple_size_from_undo(desc->undoType,
															prev_header.undoLocation));
			if (itemSize > BTREE_PAGE_GET_ITEM_SIZE(p, locator))
			{
				*roomNeeded = itemSize;
				return true;
			}
		}

		tuplen = BTREE_PAGE_GET_ITEM_SIZE(p, locator) - BTreeLeafTuphdrSize;
		get_prev_leaf_header_and_tuple_from_undo(desc->undoType,
												 &prev_header,
												 &tuple,
												 prev_tuplen,
												 tuplen);
		tuplen = o_btree_len(desc, tuple, OTupleLength);
		itemlen = BTreeLeafTuphdrSize + MAXALIGN(tuplen);

		Assert(itemlen <= BTREE_PAGE_GET_ITEM_SIZE(p, locator));
		if (XACT_INFO_IS_FINISHED(prev_header.xactInfo))
		{
			PAGE_SUB_N_VACATED(p, BTREE_PAGE_GET_ITEM_SIZE(p, locator) -
							   (BTreeLeafTuphdrSize + MAXALIGN(prev_tuplen)));
			page_locator_resize_item(p, locator, itemlen);
		}
		else
		{
			PAGE_ADD_N_VACATED(p, MAXALIGN(prev_tuplen));
			PAGE_SUB_N_VACATED(p, MAXALIGN(tuplen));
		}
		/* Bridge index deleted tuples not treated as vacated */
		if (prev_header.deleted != BTreeLeafTupleNonDeleted &&
			desc->type != oIndexBridge)
			PAGE_ADD_N_VACATED(p, BTreeLeafTuphdrSize + MAXALIGN(tuplen));

		if (!UndoLocationIsValid(nonLockUndoLocation))
		{
			*nonLockTuphdrPtr = *tuphdr = prev_header;
		}
		else if (UndoLocationIsValid(freshDispatch))
		{
			/*
			 * We wrote this dispatch record in this very call, with reads of
			 * the page blocked: nobody can have followed it yet.
			 */
			tuphdr->deleted = prev_header.deleted;
			*nonLockTuphdrPtr = prev_header;
			update_leaf_header_in_undo(desc->undoType, &prev_header,
									   freshDispatch);
		}
		else
		{
			/*
			 * Row-level locks are above the version.  Don't rewrite the
			 * lock-only records to lead to the restored version: a reader
			 * working from a copy of the page taken before still follows them
			 * to the version its copy holds.  Lead the page to a dispatch
			 * record instead.  See BTreeLockDispatchUndoStackItem.
			 *
			 * The caller must have reserved undo for the dispatch record: we
			 * hold the page locked, and can't wait for undo space here.
			 */
			Assert(get_reserved_undo_size(desc->undoType) >= O_LOCK_DISPATCH_UNDO_SIZE);
			tuphdr->deleted = prev_header.deleted;
			freshDispatch = make_lock_dispatch(desc, &prev_header,
											   tuphdr->undoLocation,
											   OInvalidInMemoryBlkno,
											   InvalidOPageChangeCount);
			tuphdr->undoLocation = freshDispatch;
			*nonLockTuphdrPtr = prev_header;
		}

		BTREE_PAGE_SET_ITEM_FLAGS(p, locator, tuple.formatFlags);

		/* Follow the row-level undo chain if needed */
		if ((UndoLocationIsValid(nonLockUndoLocation) ||
			 !XACT_INFO_IS_FINISHED(prev_header.xactInfo)) && wholeChain)
		{
			/* Find the next item in the chain, starting from the page again */
			*nonLockTuphdrPtr = *tuphdr;
			nonLockUndoLocation = find_non_lock_only_undo_record(desc->undoType,
																 nonLockTuphdrPtr);
			if (XACT_INFO_IS_FINISHED(nonLockTuphdrPtr->xactInfo))
				return true;
			item = BTREE_PAGE_LOCATOR_GET_ITEM(p, locator);
			tuphdr = (BTreeLeafTuphdr *) item;
			goto retry;
		}
	}
	else
	{
		OTuple		prev_tuple;

		/*
		 * Revert insertion of new tuple.  Assuming insertion is in-progress,
		 * we shouldn't have any row-level lock on this tuple.
		 */
		Assert(!UndoLocationIsValid(nonLockUndoLocation));

		if (desc->type == oIndexBridge)
		{
			/*
			 * A special case for bridge index: we must keep entries for
			 * VACUUM purposes.  Just mark tuple as deleted.
			 */
			tuphdr->deleted = BTreeLeafTupleDeleted;
			return true;
		}

		BTREE_PAGE_READ_TUPLE(prev_tuple, p, locator);
		PAGE_SUB_N_VACATED(p, BTREE_PAGE_GET_ITEM_SIZE(p, locator) -
						   (BTreeLeafTuphdrSize + MAXALIGN(o_btree_len(desc, prev_tuple, OTupleLength))));

		page_locator_delete_item(p, locator);
		return false;
	}
	return true;
}

static Jsonb *
undo_record_key_stopevent_params(BTreeOperationType action,
								 BTreeDescr *desc,
								 OTuple tuple, bool isKey, OXid oxid)
{
	JsonbParseState *state = NULL;
	Jsonb	   *res;
	MemoryContext mctx = MemoryContextSwitchTo(stopevents_cxt);

	pushJsonbValue(&state, WJB_BEGIN_OBJECT, NULL);
	if (action == BTreeOperationInsert)
		jsonb_push_string_key(&state, "action", "insert");
	else if (action == BTreeOperationUpdate)
		jsonb_push_string_key(&state, "action", "update");
	else if (action == BTreeOperationDelete)
		jsonb_push_string_key(&state, "action", "delete");
	else if (action == BTreeOperationLock)
		jsonb_push_string_key(&state, "action", "lock");
	jsonb_push_int8_key(&state, "oxid", oxid);
	btree_desc_stopevent_params_internal(desc, &state);
	jsonb_push_key(&state, "key");
	if (action == BTreeOperationUpdate && !isKey)
	{
		OTuple		key;
		bool		allocated;

		key = o_btree_tuple_make_key(desc, tuple, NULL, true, &allocated);
		(void) o_btree_key_to_jsonb(desc, key, &state);
		if (allocated)
			pfree(key.data);
	}
	else
	{
		(void) o_btree_key_to_jsonb(desc, tuple, &state);
	}
	res = JsonbValueToJsonb(pushJsonbValue(&state, WJB_END_OBJECT, NULL));
	MemoryContextSwitchTo(mctx);

	return res;
}

static UndoLocation finish_undo_record(BTreeDescr *desc,
									   BTreeModifyUndoStackItem *item,
									   UndoLocation undoLocation,
									   BTreeLeafTuphdr *curTupHdr);

/*
 * Make undo record associated with give tuple and operation.
 */
UndoLocation
make_undo_record(BTreeDescr *desc, OTuple tuple, bool is_tuple,
				 BTreeOperationType action, OInMemoryBlkno blkno,
				 uint32 pageChangeCount,
				 BTreeLeafTuphdr *curTupHdr)
{
	LocationIndex tuplelen;
	BTreeModifyUndoStackItem *item;
	LocationIndex size;
	UndoLocation undoLocation;

	if (action == BTreeOperationUpdate)
	{
		Assert(is_tuple);
		tuplelen = o_btree_len(desc, tuple, OTupleLength);
	}
	else
	{
		tuplelen = o_btree_len(desc, tuple, is_tuple ? OTupleKeyLength : OKeyLength);
	}

	size = sizeof(BTreeModifyUndoStackItem) + tuplelen;
	item = (BTreeModifyUndoStackItem *) get_undo_record_after(desc->undoType,
															  &undoLocation,
															  MAXALIGN(size),
															  undo_link_location(curTupHdr));
	item->header.itemSize = size;
	if (action == BTreeOperationLock)
		item->header.type = RowLockUndoItemType;
	else
		item->header.type = ModifyUndoItemType;
	item->header.indexType = desc->type;
	item->action = action;
	item->blkno = blkno;
	item->pageChangeCount = pageChangeCount;
	item->oids = desc->oids;

	if (action == BTreeOperationUpdate || !is_tuple)
	{
		memcpy((Pointer) item + sizeof(BTreeModifyUndoStackItem),
			   tuple.data,
			   tuplelen);
		item->tuphdr.formatFlags = tuple.formatFlags;
	}
	else
	{
		bool		key_palloc = false;
		OTuple		key;

		memset((Pointer) item + sizeof(BTreeModifyUndoStackItem), 0, tuplelen);
		key = o_btree_tuple_make_key(desc, tuple,
									 (Pointer) item + sizeof(BTreeModifyUndoStackItem),
									 true, &key_palloc);
		item->tuphdr.formatFlags = key.formatFlags;
		Assert(!key_palloc);
	}

	return finish_undo_record(desc, item, undoLocation, curTupHdr);
}

/*
 * Fill the header of the previous version in a new undo record, put the
 * record on the undo stack, and return the location the tuple header of the
 * version made by the operation should point to.
 */
static UndoLocation
finish_undo_record(BTreeDescr *desc, BTreeModifyUndoStackItem *item,
				   UndoLocation undoLocation, BTreeLeafTuphdr *curTupHdr)
{
	CommandId	commandId;

	if (curTupHdr)
	{
		item->tuphdr.xactInfo = curTupHdr->xactInfo;
		item->tuphdr.undoLocation = curTupHdr->undoLocation;
		item->tuphdr.deleted = curTupHdr->deleted;
		item->tuphdr.chainHasLocks = curTupHdr->chainHasLocks;
	}

	add_new_undo_stack_item(desc->undoType, undoLocation);

	undoLocation += offsetof(BTreeModifyUndoStackItem, tuphdr);

	commandId = o_get_current_command();
	if (desc->undoType == UndoLogRegular &&
		commandId != InvalidCommandId &&
		!is_recovery_process())
		update_command_undo_location(commandId, undoLocation);

	return undoLocation;
}

/*
 * A fragment of BTreeUpdateDiffUndoStackItem, together with where its bytes
 * start in the older version.
 */
typedef struct
{
	LocationIndex copy;
	LocationIndex skip;
	LocationIndex len;
	LocationIndex offset;
} UpdateDiffFragment;

/*
 * The most fragments an update diff is split into.  The last one takes
 * whatever differs after the ones before.
 */
#define UPDATE_DIFF_MAX_FRAGMENTS	8

/*
 * Splitting a fragment around a run of equal bytes saves the run and costs a
 * fragment header.
 */
#define UPDATE_DIFF_MIN_RUN			(O_UPDATE_DIFF_FRAGMENT_HEADER_SIZE + 1)

/* The high bit of every nonzero byte of x */
#define U64_NONZERO_BYTES(x) \
	(((((x) & UINT64CONST(0x7F7F7F7F7F7F7F7F)) + \
	   UINT64CONST(0x7F7F7F7F7F7F7F7F)) | (x)) & \
	 UINT64CONST(0x8080808080808080))

static inline uint64
load_u64(const char *ptr)
{
	uint64		result;

	memcpy(&result, ptr, sizeof(result));
	return result;
}

/*
 * Split the difference between the older version of a row and the newer one
 * into fragments that rebuild the older version from the newer.
 *
 * The bytes both versions end with are left for the implicit copy after the
 * last fragment.  Before them the versions are compared at equal offsets,
 * which finds what an update of fixed-length fields changes, the tuple
 * version included.  Once a field changes its length, the offsets drift
 * apart and the rest up to the common ending goes to the last fragment.
 *
 * Returns the number of fragments and the number of bytes they carry, or -1
 * once the fragments with their headers would take more than budget bytes.
 */
static int
make_update_diff(Pointer oldData, LocationIndex oldLen,
				 Pointer newData, LocationIndex newLen,
				 int budget,
				 UpdateDiffFragment *fragments, LocationIndex *bytesLen)
{
	LocationIndex suffix = 0,
				minLen = Min(oldLen, newLen),
				oldEnd,
				newEnd,
				common,
				pos = 0;
	int			n = 0,
				cost = 0;

	while (suffix + sizeof(uint64) <= minLen &&
		   load_u64(oldData + oldLen - suffix - sizeof(uint64)) ==
		   load_u64(newData + newLen - suffix - sizeof(uint64)))
		suffix += sizeof(uint64);
	while (suffix < minLen &&
		   oldData[oldLen - suffix - 1] == newData[newLen - suffix - 1])
		suffix++;
	oldEnd = oldLen - suffix;
	newEnd = newLen - suffix;
	common = Min(oldEnd, newEnd);
	*bytesLen = 0;

	while (true)
	{
		LocationIndex start = pos,
					diffStart,
					next = common;

		while (pos + sizeof(uint64) <= common &&
			   load_u64(oldData + pos) == load_u64(newData + pos))
			pos += sizeof(uint64);
		while (pos < common && oldData[pos] == newData[pos])
			pos++;
		if (pos == common && oldEnd == newEnd)
			break;

		diffStart = pos;
		cost += O_UPDATE_DIFF_FRAGMENT_HEADER_SIZE;
		if (cost > budget)
			return -1;

		if (n < UPDATE_DIFF_MAX_FRAGMENTS - 1)
		{
			LocationIndex run = 0;

			/*
			 * A word at a time.  A run of UPDATE_DIFF_MIN_RUN equal bytes
			 * that doesn't cover a whole word touches one of its ends, so the
			 * equal bytes at both ends say all about the runs.  The bytes
			 * before the current run go to this fragment whatever comes next,
			 * which is what bounds its cost.
			 */
			while (pos + sizeof(uint64) <= common)
			{
				uint64		x = load_u64(oldData + pos) ^ load_u64(newData + pos);
				uint64		differ;
				int			low,
							high;

				if (x == 0)
				{
					run += sizeof(uint64);
					pos += sizeof(uint64);
					if (run >= UPDATE_DIFF_MIN_RUN)
					{
						next = pos - run;
						break;
					}
					continue;
				}

				differ = U64_NONZERO_BYTES(x);
#ifdef WORDS_BIGENDIAN
				low = (63 - pg_leftmost_one_pos64(differ)) >> 3;
				high = pg_rightmost_one_pos64(differ) >> 3;
#else
				low = pg_rightmost_one_pos64(differ) >> 3;
				high = (63 - pg_leftmost_one_pos64(differ)) >> 3;
#endif
				if (run + low >= UPDATE_DIFF_MIN_RUN)
				{
					next = pos - run;
					break;
				}
				if (high >= UPDATE_DIFF_MIN_RUN)
				{
					next = pos + sizeof(uint64) - high;
					break;
				}
				run = high;
				pos += sizeof(uint64);
				if (cost + (pos - run - diffStart) > budget)
					return -1;
			}

			for (; next == common && pos < common; pos++)
			{
				if (oldData[pos] != newData[pos])
					run = 0;
				else if (++run >= UPDATE_DIFF_MIN_RUN)
					next = pos + 1 - run;
			}
		}

		fragments[n].copy = diffStart - start;
		fragments[n].offset = diffStart;
		if (next == common)
		{
			/* The last fragment, up to the common ending */
			fragments[n].skip = newEnd - diffStart;
			fragments[n].len = oldEnd - diffStart;
			*bytesLen += fragments[n].len;
			cost += fragments[n].len;
			n++;
			if (cost > budget)
				return -1;
			break;
		}
		fragments[n].skip = next - diffStart;
		fragments[n].len = next - diffStart;
		*bytesLen += fragments[n].len;
		cost += fragments[n].len;
		n++;
		if (cost > budget)
			return -1;
		pos = next;
	}

	return n;
}

/*
 * Make the undo record of an update replacing oldTuple with newTuple.  In the
 * row-level undo log the record keeps only the difference from newTuple when
 * that is shorter, see BTreeUpdateDiffUndoStackItem.
 */
UndoLocation
make_update_undo_record(BTreeDescr *desc, OTuple oldTuple, OTuple newTuple,
						OInMemoryBlkno blkno, uint32 pageChangeCount,
						BTreeLeafTuphdr *curTupHdr)
{
	UpdateDiffFragment fragments[UPDATE_DIFF_MAX_FRAGMENTS];
	BTreeUpdateDiffUndoStackItem *item;
	LocationIndex oldLen,
				newLen,
				keyLen,
				bytesLen,
				size;
	UndoLocation undoLocation;
	OTuple		key;
	bool		key_palloc = false;
	Pointer		ptr;
	int			nfragments,
				budget,
				i;

	if (desc->undoType != UndoLogRegular)
		return make_undo_record(desc, oldTuple, true, BTreeOperationUpdate,
								blkno, pageChangeCount, curTupHdr);

	oldLen = o_btree_len(desc, oldTuple, OTupleLength);
	newLen = o_btree_len(desc, newTuple, OTupleLength);
	keyLen = o_btree_len(desc, oldTuple, OTupleKeyLength);

	/* What the fragments may take for the record to be shorter */
	budget = (int) MAXALIGN(sizeof(BTreeModifyUndoStackItem) + oldLen) -
		MAXIMUM_ALIGNOF - (int) sizeof(BTreeUpdateDiffUndoStackItem) -
		(int) keyLen;
	nfragments = budget < 0 ? -1 :
		make_update_diff(oldTuple.data, oldLen, newTuple.data, newLen,
						 budget, fragments, &bytesLen);
	if (nfragments < 0)
		return make_undo_record(desc, oldTuple, true, BTreeOperationUpdate,
								blkno, pageChangeCount, curTupHdr);

	size = sizeof(BTreeUpdateDiffUndoStackItem) + keyLen +
		nfragments * O_UPDATE_DIFF_FRAGMENT_HEADER_SIZE + bytesLen;
	Assert(MAXALIGN(size) < MAXALIGN(sizeof(BTreeModifyUndoStackItem) + oldLen));

	item = (BTreeUpdateDiffUndoStackItem *) get_undo_record_after(desc->undoType,
																  &undoLocation,
																  MAXALIGN(size),
																  undo_link_location(curTupHdr));
	memset(item, 0, sizeof(*item));
	item->base.header.itemSize = size;
	item->base.header.type = UpdateDiffUndoItemType;
	item->base.header.indexType = desc->type;
	item->base.action = BTreeOperationUpdate;
	item->base.blkno = blkno;
	item->base.pageChangeCount = pageChangeCount;
	item->base.oids = desc->oids;
	item->base.tuphdr.formatFlags = oldTuple.formatFlags;
	item->newTupleLen = newLen;
	item->tupleLen = oldLen;
	item->keyLen = keyLen;

	ptr = (Pointer) item + sizeof(BTreeUpdateDiffUndoStackItem);
	memset(ptr, 0, keyLen);
	key = o_btree_tuple_make_key(desc, oldTuple, ptr, true, &key_palloc);
	Assert(!key_palloc);
	item->keyFormatFlags = key.formatFlags;
	ptr += keyLen;

	for (i = 0; i < nfragments; i++)
	{
		LocationIndex header[3];

		header[0] = fragments[i].copy;
		header[1] = fragments[i].skip;
		header[2] = fragments[i].len;
		memcpy(ptr, header, sizeof(header));
		ptr += sizeof(header);
		memcpy(ptr, oldTuple.data + fragments[i].offset, fragments[i].len);
		ptr += fragments[i].len;
	}
	Assert(ptr == (Pointer) item + size);

	return finish_undo_record(desc, &item->base, undoLocation, curTupHdr);
}

/*
 * Create an undo record for a tuple insert on behalf of a waiting process
 * (group insert optimization).  Called by the lock holder after it decides
 * to insert the waiter's tuple into the page.
 *
 * The undo record is allocated from the current process's undo space (via
 * get_undo_record on our undoType), but then linked into the *waiter's*
 * undo stack via add_new_undo_stack_item_to_process().  The waiter's
 * autonomousNestingLevel (captured when it queued) is used to select the
 * correct undo stack slot.
 *
 * The waiter process is blocked on a semaphore in lock_page_with_tuple()
 * throughout this operation, so its shared state is stable.
 */
void
make_waiter_undo_record(BTreeDescr *desc, OInMemoryBlkno blkno, int pgprocno,
						OPageWaiterShmemState *lockerState)
{
	LocationIndex tuplelen;
	UndoLocation undoLocation;
	BTreeModifyUndoStackItem *item;
	LocationIndex size;
	OTuple		tuple;
	bool		key_palloc = false;
	OTuple		key;

	tuple.formatFlags = lockerState->tupleFlags;
	tuple.data = &lockerState->tupleData.fixedData[BTreeLeafTuphdrSize];

	tuplelen = o_btree_len(desc, tuple, OTupleKeyLength);

	size = sizeof(BTreeModifyUndoStackItem) + tuplelen;
	item = (BTreeModifyUndoStackItem *) get_undo_record_for_waiter(desc->undoType,
																   &undoLocation,
																   MAXALIGN(size),
																   lockerState->undoNode,
																   lockerState->undoLastLocation);
	item->header.itemSize = size;
	item->header.type = ModifyUndoItemType;
	item->header.indexType = desc->type;
	item->action = BTreeOperationInsert;
	item->blkno = blkno;
	item->pageChangeCount = lockerState->pageChangeCount;
	item->oids = desc->oids;

	memset((Pointer) item + sizeof(BTreeModifyUndoStackItem), 0, tuplelen);
	key = o_btree_tuple_make_key(desc, tuple,
								 (Pointer) item + sizeof(BTreeModifyUndoStackItem),
								 true, &key_palloc);
	item->tuphdr.formatFlags = key.formatFlags;
	Assert(!key_palloc);

	lockerState->undoLocation = undoLocation;
	add_new_undo_stack_item_to_process(desc->undoType, undoLocation, pgprocno,
									   lockerState->autonomousNestingLevel);
}

static BTreeDescr *
get_tree_descr(ORelOids oids, OIndexType type)
{
	if (IS_SYS_TREE_OIDS(oids))
	{
		return get_sys_tree(oids.relnode);
	}
	else
	{
		OIndexDescr *descr = o_fetch_index_descr(oids, type,
												 false, NULL);

		if (!descr)
			return NULL;
		return &descr->desc;
	}
}

/*
 * Callback for aborting B-tree record modification.
 */
void
modify_undo_callback(UndoLogType undoType, UndoLocation location,
					 UndoStackItem *baseItem, OXid oxid,
					 OUndoCallbackStage stage, bool changeCountsValid)
{
	BTreeModifyUndoStackItem *item = (BTreeModifyUndoStackItem *) baseItem;
	BTreeDescr *desc = get_tree_descr(item->oids,
									  item->header.indexType);
	OTuple		tuple;
	Page		p;
	int			cmp;
	OInMemoryBlkno blkno;
	BTreePageItemLocator *loc;
	BTreeLeafTuphdr *tupHdr,
				nonLockTupHdr;
	UndoLocation nonLockUndoLocation;
	OBTreeFindPageContext context;
	BTreeKeyType keyType;
	OFindPageResult findResult;
	bool		undoReserved = false;

	Assert(stage == OUndoCallbackStageAbort);

	if (!desc)
		return;

	if (item->header.type == UpdateDiffUndoItemType)
	{
		BTreeUpdateDiffUndoStackItem *diffItem = (BTreeUpdateDiffUndoStackItem *) item;

		/* The record holds the key of the row and a difference */
		tuple.formatFlags = diffItem->keyFormatFlags;
		tuple.data = (Pointer) diffItem + sizeof(BTreeUpdateDiffUndoStackItem);
		keyType = BTreeKeyNonLeafKey;
	}
	else
	{
		tuple.formatFlags = item->tuphdr.formatFlags;
		tuple.data = (Pointer) item + sizeof(BTreeModifyUndoStackItem);
		keyType = item->action == BTreeOperationUpdate ? BTreeKeyLeafTuple : BTreeKeyNonLeafKey;
	}

	/* A promotion rolls this row back: keep old primary for pg_rewind.  */
	if (rewind_keys_capturing)
		rewind_keys_capture(desc, item->action, tuple,
							keyType == BTreeKeyNonLeafKey, oxid);

	if (STOPEVENTS_ENABLED())
	{
		Jsonb	   *params = undo_record_key_stopevent_params(item->action,
															  desc, tuple,
															  keyType == BTreeKeyNonLeafKey,
															  oxid);

		STOPEVENT(STOPEVENT_APPLY_UNDO, params);
	}

	if (!changeCountsValid)
		item->pageChangeCount = InvalidOPageChangeCount;

retry:
	init_page_find_context(&context, desc,
						   COMMITSEQNO_INPROGRESS,
						   BTREE_PAGE_FIND_MODIFY);

	o_set_syscache_hooks();
	findResult = refind_page(&context, (Pointer) &tuple, keyType,
							 0, item->blkno, item->pageChangeCount);
	o_unset_syscache_hooks();
	if (findResult == OFindPageResultFailure)
	{
		/*
		 * BTree can be already deleted and cleaned by
		 * btree_relnode_undo_callback().
		 */
		if (undoReserved)
			release_undo_size(desc->undoType);
		return;
	}
	Assert(findResult == OFindPageResultSuccess);

	blkno = context.items[context.index].blkno;
	p = O_GET_IN_MEMORY_PAGE(blkno);
	loc = &context.items[context.index].locator;

	if (BTREE_PAGE_LOCATOR_IS_VALID(p, loc))
	{
		OTuple		leafTup;

		BTREE_PAGE_READ_LEAF_ITEM(tupHdr, leafTup, p, loc);
		cmp = o_btree_cmp(desc, &tuple, keyType, &leafTup, BTreeKeyLeafTuple);
	}
	else
		cmp = 1;

	if (cmp != 0)
	{
		/*
		 * We can't find the required key.  This might happen if operation was
		 * already "undone" earlier.
		 */
		unlock_page(blkno);
		if (undoReserved)
			release_undo_size(desc->undoType);
		return;
	}

	nonLockTupHdr = *tupHdr;
	nonLockUndoLocation = find_non_lock_only_undo_record(desc->undoType,
														 &nonLockTupHdr);

	if (!XACT_INFO_OXID_EQ(nonLockTupHdr.xactInfo, oxid))
	{
		/*
		 * The key is found, but it doesn't belong to our transaction.  Again,
		 * this might happen if operation was already "undone" earlier.
		 */
		unlock_page(blkno);
		if (undoReserved)
			release_undo_size(desc->undoType);
		return;
	}

	/*
	 * Rolling back a version with row-level locks above writes a lock
	 * dispatch record.  Reserve undo for it, which we can only wait for with
	 * the page unlocked.
	 */
	if (UndoLocationIsValid(nonLockUndoLocation) &&
		get_reserved_undo_size(desc->undoType) < O_LOCK_DISPATCH_UNDO_SIZE)
	{
		if (!reserve_undo_size_extended(desc->undoType, O_LOCK_DISPATCH_UNDO_SIZE,
										false))
		{
			unlock_page(blkno);
			reserve_undo_size(desc->undoType, O_LOCK_DISPATCH_UNDO_SIZE);
			undoReserved = true;
			goto retry;
		}
		undoReserved = true;
	}

	page_block_reads(blkno);

	/*
	 * Check that undo chain item matches to the tuple item.
	 */
	if (nonLockTupHdr.undoLocation == location + offsetof(BTreeModifyUndoStackItem, tuphdr) ||
		(!UndoLocationIsValid(nonLockTupHdr.undoLocation) && item->action == BTreeOperationInsert))
	{
		(void) page_item_rollback(desc, p, loc, false,
								  &nonLockTupHdr, nonLockUndoLocation, NULL);
	}
	if (undoReserved)
		release_undo_size(desc->undoType);

	MARK_DIRTY(desc, blkno);
	if (blkno != desc->rootInfo.rootPageBlkno &&
		!undo_merge_is_undo_refused(desc) &&
		is_page_worth_merging(desc, p))
	{
		bool		undoSpaceLacking;

		/* We can try to merge this page */
		if (btree_try_merge_and_unlock_extended(context.desc, blkno, true, true,
												&undoSpaceLacking))
			undo_merge_forget_undo_refusal(desc);
		else if (undoSpaceLacking)
			undo_merge_remember_undo_refusal(desc);
		else
			undo_merge_forget_undo_refusal(desc);
		Assert(get_reserved_undo_size(GET_PAGE_LEVEL_UNDO_TYPE(desc->undoType)) == 0);
	}
	else
		unlock_page(blkno);
}

/*
 * Callback for aborting B-tree tuple lock.
 */
void
lock_undo_callback(UndoLogType undoType, UndoLocation location,
				   UndoStackItem *baseItem, OXid oxid,
				   OUndoCallbackStage stage, bool changeCountsValid)
{
	BTreeModifyUndoStackItem *item = (BTreeModifyUndoStackItem *) baseItem;
	BTreeDescr *desc = get_tree_descr(item->oids,
									  item->header.indexType);
	OTuple		key;
	Page		p;
	int			cmp;
	OInMemoryBlkno blkno;
	BTreeLeafTuphdr *page_tuphdr,
				tuphdr;
	BTreePageItemLocator *locptr;
	OBTreeFindPageContext context;
	UndoLocation tuphdrUndoLocation,
				lastLockOnlyUndoLocation = InvalidUndoLocation;
	OFindPageResult findResult;
	LockChainLink link;
	LockChainWalk walk = {InvalidUndoLocation};

	Assert(stage == OUndoCallbackStageAbort);

	if (!desc)
		return;

	key.formatFlags = item->tuphdr.formatFlags;
	key.data = (Pointer) item + sizeof(BTreeModifyUndoStackItem);

	if (STOPEVENTS_ENABLED())
	{
		Jsonb	   *params = undo_record_key_stopevent_params(BTreeOperationLock,
															  desc, key, true,
															  oxid);

		STOPEVENT(STOPEVENT_APPLY_UNDO, params);
	}

	init_page_find_context(&context, desc, COMMITSEQNO_INPROGRESS, BTREE_PAGE_FIND_MODIFY);
	if (!changeCountsValid)
		item->pageChangeCount = InvalidOPageChangeCount;

	findResult = refind_page(&context, (Pointer) &key,
							 BTreeKeyNonLeafKey, 0, item->blkno,
							 item->pageChangeCount);

	if (findResult == OFindPageResultFailure)
	{
		/*
		 * BTree can be already deleted and cleaned by
		 * btree_relnode_undo_callback().
		 */
		return;
	}
	Assert(findResult == OFindPageResultSuccess);

	blkno = context.items[context.index].blkno;
	p = O_GET_IN_MEMORY_PAGE(blkno);
	locptr = &context.items[context.index].locator;

	if (BTREE_PAGE_LOCATOR_GET_OFFSET(p, locptr) < BTREE_PAGE_ITEMS_COUNT(p))
	{
		OTuple		leafTup;

		BTREE_PAGE_READ_TUPLE(leafTup, p, locptr);
		cmp = o_btree_cmp(desc, &key, BTreeKeyNonLeafKey, &leafTup, BTreeKeyLeafTuple);
	}
	else
		cmp = 1;

	if (cmp != 0)
	{
		/* Row already gone. Nothing to do. */
		unlock_page(blkno);
		return;
	}

	page_tuphdr = (BTreeLeafTuphdr *) BTREE_PAGE_LOCATOR_GET_ITEM(p, locptr);
	tuphdr = *page_tuphdr;
	lock_chain_resolve(desc->undoType, &tuphdr, &link);
	tuphdrUndoLocation = InvalidUndoLocation;

	while (!XACT_INFO_IS_FINISHED(tuphdr.xactInfo) || tuphdr.chainHasLocks)
	{
		bool		delete_record = false;
		BTreeLeafTuphdr prev_tuphdr = tuphdr,
					raw_tuphdr;
		LockChainLink prevLink = link;
		UndoLocation prevLocation;

		/*
		 * A concurrent transaction may have committed and released its undo
		 * while we are walking the chain.  Treat this the same as reaching a
		 * committed record — stop walking.
		 */
		if (!lock_chain_step(desc->undoType, &walk, &prev_tuphdr, &prevLink,
							 &prevLocation, &raw_tuphdr))
			break;

		if (XACT_INFO_IS_LOCK_ONLY(tuphdr.xactInfo) && XACT_INFO_GET_OXID(tuphdr.xactInfo) == oxid)
		{
			if (tuphdr.undoLocation == location + offsetof(BTreeModifyUndoStackItem, tuphdr))
				delete_record = true;
		}

		if (delete_record)
		{
			BTreeLeafTuphdr stored;

			if (!tuphdr.chainHasLocks &&
				XACT_INFO_IS_LOCK_ONLY(tuphdr.xactInfo))
				clean_chain_has_locks_flag(desc->undoType,
										   lastLockOnlyUndoLocation,
										   page_tuphdr, blkno);

			lock_chain_unlink(desc->undoType, &tuphdr, &link, &raw_tuphdr);
			stored = lock_chain_stored(&tuphdr, &link);
			if (!UndoLocationIsValid(tuphdrUndoLocation))
			{
				page_block_reads(blkno);
				page_tuphdr->xactInfo = stored.xactInfo;
				page_tuphdr->undoLocation = stored.undoLocation;
				page_tuphdr->chainHasLocks = stored.chainHasLocks;
				MARK_DIRTY(desc, blkno);
			}
			else
			{
				stored.formatFlags = tuphdr.formatFlags;
				update_leaf_header_in_undo_if_exists(desc->undoType, &stored,
													 tuphdrUndoLocation);
			}
		}

		if (XACT_INFO_IS_LOCK_ONLY(tuphdr.xactInfo))
			lastLockOnlyUndoLocation = tuphdrUndoLocation;

		tuphdr = prev_tuphdr;
		link = prevLink;
		tuphdrUndoLocation = prevLocation;
	}
	unlock_page(blkno);
}

#define PENDING_TRUNCATES_FILENAME (ORIOLEDB_DATA_DIR "/pending_truncates")

static void
add_pending_truncate(ORelOids relOids, int numTrees, OIndexKey *trees)
{
	File		pendingTruncatesFile;
	uint64		offset;
	uint64		length;

	LWLockAcquire(&pending_truncates_meta->pendingTruncatesLock, LW_EXCLUSIVE);

	pendingTruncatesFile = PathNameOpenFile(PENDING_TRUNCATES_FILENAME,
											O_RDWR | O_CREAT | PG_BINARY);
	if (pendingTruncatesFile < 0)
		ereport(FATAL, (errcode_for_file_access(),
						errmsg("could not open pending truncates file %s: %m",
							   PENDING_TRUNCATES_FILENAME)));

	offset = pending_truncates_meta->pendingTruncatesLocation;
	length = sizeof(relOids);

	if (FileWrite(pendingTruncatesFile, (Pointer) &relOids, length, offset,
				  WAIT_EVENT_BUFFILE_WRITE) != length)
		ereport(FATAL, (errcode_for_file_access(),
						errmsg("could not write pending truncates file %s: %m",
							   PENDING_TRUNCATES_FILENAME)));

	offset += length;
	length = sizeof(numTrees);

	if (FileWrite(pendingTruncatesFile, (Pointer) &numTrees, length, offset,
				  WAIT_EVENT_BUFFILE_WRITE) != length)
		ereport(FATAL, (errcode_for_file_access(),
						errmsg("could not write pending truncates file %s: %m",
							   PENDING_TRUNCATES_FILENAME)));

	offset += length;
	length = sizeof(*trees) * numTrees;

	if (FileWrite(pendingTruncatesFile, (Pointer) trees, length, offset,
				  WAIT_EVENT_BUFFILE_WRITE) != length)
		ereport(FATAL, (errcode_for_file_access(),
						errmsg("could not write pending truncates file %s: %m",
							   PENDING_TRUNCATES_FILENAME)));

	offset += length;
	pending_truncates_meta->pendingTruncatesLocation = offset;

	FileClose(pendingTruncatesFile);

	LWLockRelease(&pending_truncates_meta->pendingTruncatesLock);
}

void
check_pending_truncates(void)
{
	uint64		offset;
	uint64		maxOffset;
	OIndexKey  *trees = NULL;
	int			treesAllocated = 0;
	File		pendingTruncatesFile;

	if (have_backup_in_progress() || pending_truncates_meta->pendingTruncatesLocation == 0)
		return;

	if (!LWLockConditionalAcquire(&pending_truncates_meta->pendingTruncatesLock,
								  LW_EXCLUSIVE))
		return;

	if (have_backup_in_progress() || pending_truncates_meta->pendingTruncatesLocation == 0)
	{
		LWLockRelease(&pending_truncates_meta->pendingTruncatesLock);
		return;
	}

	pendingTruncatesFile = PathNameOpenFile(PENDING_TRUNCATES_FILENAME,
											O_RDONLY | PG_BINARY);
	if (pendingTruncatesFile < 0)
		ereport(FATAL, (errcode_for_file_access(),
						errmsg("could not open pending truncates file %s: %m",
							   PENDING_TRUNCATES_FILENAME)));

	offset = 0;
	maxOffset = pending_truncates_meta->pendingTruncatesLocation;
	while (offset < maxOffset)
	{
		uint64		length;
		int			numTrees;
		ORelOids	relOids;

		length = sizeof(relOids);
		if (FileRead(pendingTruncatesFile, (Pointer) &relOids, length, offset,
					 WAIT_EVENT_BUFFILE_READ) != length)
			ereport(FATAL, (errcode_for_file_access(),
							errmsg("could not read pending truncates file %s: %m",
								   PENDING_TRUNCATES_FILENAME)));

		offset += length;
		length = sizeof(numTrees);

		if (FileRead(pendingTruncatesFile, (Pointer) &numTrees, length, offset,
					 WAIT_EVENT_BUFFILE_READ) != length)
			ereport(FATAL, (errcode_for_file_access(),
							errmsg("could not read pending truncates file %s: %m",
								   PENDING_TRUNCATES_FILENAME)));

		if (numTrees > treesAllocated)
		{
			if (!trees)
				trees = palloc(sizeof(OIndexKey) * numTrees);
			else
				trees = repalloc(trees, sizeof(OIndexKey) * numTrees);
			treesAllocated = numTrees;
		}

		offset += length;
		length = sizeof(OIndexKey) * numTrees;

		if (FileRead(pendingTruncatesFile, (Pointer) trees, length, offset,
					 WAIT_EVENT_BUFFILE_READ) != length)
			ereport(FATAL, (errcode_for_file_access(),
							errmsg("could not read pending truncates file %s: %m",
								   PENDING_TRUNCATES_FILENAME)));

		offset += length;

		for (int i = 0; i < numTrees; i++)
			cleanup_btree_files(trees[i], true);
	}

	pending_truncates_meta->pendingTruncatesLocation = 0;

	LWLockRelease(&pending_truncates_meta->pendingTruncatesLock);

	if (trees)
		pfree(trees);
}

#ifdef IS_DEV

/*
 * SQL wrapper for pending_truncates_test.  Runs check_pending_truncates()
 * synchronously in the calling backend, instead of waiting for the
 * bgwriter's next cycle, so the test can process a pending-truncates record
 * deterministically right after a backup ends.
 */
PG_FUNCTION_INFO_V1(orioledb_check_pending_truncates);

Datum
orioledb_check_pending_truncates(PG_FUNCTION_ARGS)
{
	check_pending_truncates();
	PG_RETURN_VOID();
}

#endif

void
btree_relnode_undo_callback(UndoLogType undoType, UndoLocation location,
							UndoStackItem *baseItem,
							OXid oxid, OUndoCallbackStage stage,
							bool changeCountsValid)
{
	RelnodeUndoStackItem *relnode_item = (RelnodeUndoStackItem *) baseItem;
	Oid			datoid,
				reloid,
				dropRelnode,
				remainRelnode;
	int			dropNumTrees;
	OIndexKey  *dropTrees;
	bool		doCleanup;
	bool		cleanupFiles = true;
	Size		treesOffset;
	Size		numTrees;

	/*
	 * The two counts say how the record's flexible array is split: the old
	 * trees first, then the new ones at &trees[oldNumTrees].  Both come out
	 * of the undo log, and everything below forms pointers and loop bounds
	 * from them -- so a forged pair reads past the record and hands whatever
	 * follows to cleanup_btree() and to the relation locking as an OIndexKey.
	 * Establish they describe this record before anything uses them.
	 */
	treesOffset = offsetof(RelnodeUndoStackItem, trees);
	numTrees = (Size) relnode_item->oldNumTrees + (Size) relnode_item->newNumTrees;

	if (unlikely(relnode_item->oldNumTrees < 0 ||
				 relnode_item->newNumTrees < 0 ||
				 relnode_item->header.base.itemSize < treesOffset ||
				 numTrees > (relnode_item->header.base.itemSize - treesOffset) /
				 sizeof(OIndexKey)))
		elog(PANIC, "invalid relnode undo item at location " UINT64_FORMAT
			 ": %d old and %d new trees do not fit an item of %u bytes",
			 (uint64) location,
			 relnode_item->oldNumTrees, relnode_item->newNumTrees,
			 (unsigned) relnode_item->header.base.itemSize);

	/*
	 * Fsync new files on precommit, before the commit WAL record is written,
	 * to guarantee durability in case of a crash between WAL write and fsync.
	 */
	if (stage == OUndoCallbackStagePreCommit)
	{
		if (OidIsValid(relnode_item->newRelnode) && relnode_item->fsync)
		{
			int			numTrees = relnode_item->newNumTrees;
			OIndexKey  *trees = &relnode_item->trees[relnode_item->oldNumTrees];
			int			i;

			for (i = 0; i < numTrees; i++)
				fsync_btree_files(trees[i]);
		}

		/*
		 * Acquire here locks the commit stage below needs to drop the old
		 * trees.
		 *
		 * The commit stage runs from an XACT_EVENT_COMMIT callback, which
		 * PG's core calls between HOLD_INTERRUPTS() and RESUME_INTERRUPTS(),
		 * so the locks there cannot be interrupted.
		 *
		 * XACT_EVENT_PRE_COMMIT is called before the interrupt holdoff, so
		 * waiting here is safe and can be cancelled (using request cancel or
		 * timeout).  Once we hold the locks, the commit stage acquires them
		 * without waiting.
		 */
		if (OidIsValid(relnode_item->oldRelnode) &&
			!is_recovery_in_progress())
		{
			ORelOids	oids = {relnode_item->datoid, relnode_item->relid,
			relnode_item->oldRelnode};
			int			i;

			o_tables_rel_lock_exclusive_no_inval_no_log(&oids);

			for (i = 0; i < relnode_item->oldNumTrees; i++)
				o_tables_rel_lock_exclusive_no_inval_no_log(&relnode_item->trees[i].oids);
		}

		return;
	}

	if (!enable_rewind || stage == OUndoCallbackStageAbort)
		doCleanup = true;
	else
		doCleanup = is_rewind_worker();

	datoid = relnode_item->datoid;
	reloid = relnode_item->relid;

	if (stage == OUndoCallbackStageCommit)
	{
		remainRelnode = relnode_item->newRelnode;
		dropRelnode = relnode_item->oldRelnode;
		dropTrees = &relnode_item->trees[0];
		dropNumTrees = relnode_item->oldNumTrees;

		if (have_backup_in_progress() && doCleanup)
		{
			ORelOids	oids = {datoid, reloid, relnode_item->oldRelnode};

			dropRelnode = InvalidOid;
			add_pending_truncate(oids, relnode_item->oldNumTrees,
								 &relnode_item->trees[0]);
			cleanupFiles = false;
		}
	}
	else
	{
		remainRelnode = relnode_item->oldRelnode;
		dropRelnode = relnode_item->newRelnode;
		dropTrees = &relnode_item->trees[relnode_item->oldNumTrees];
		dropNumTrees = relnode_item->newNumTrees;
	}

	if (OidIsValid(dropRelnode))
	{
		ORelOids	oids = {datoid, reloid, dropRelnode};
		bool		recovery = is_recovery_in_progress();

		/*
		 * Skip the non-checkpoint relation lock during abort.  It uses
		 * LOCKTAG_RELATION, the same lock space as PG's standard relation
		 * locks.  During abort the virtualxid is still held (released later
		 * by ResourceOwnerRelease), so a backend waiting for our virtualxid
		 * while holding a conflicting relation lock creates a deadlock that
		 * PG's detector resolves by raising ERROR inside our abort handler,
		 * crashing the backend.  Safe to skip: the dropped relnode was never
		 * committed, so no concurrent reader can depend on it.
		 */
		bool		need_rel_lock = !recovery &&
			stage != OUndoCallbackStageAbort;
		int			i;

		if (need_rel_lock)
			o_tables_rel_lock_exclusive_no_inval_no_log(&oids);
		o_tables_rel_lock_extended_no_inval(&oids, AccessExclusiveLock, true);
		CacheInvalidateRelcacheByDbidRelid(oids.datoid, oids.reloid);
		o_invalidate_oids(oids);
		if (need_rel_lock)
			o_tables_rel_unlock_extended(&oids, AccessExclusiveLock, false);
		o_tables_rel_unlock_extended(&oids, AccessExclusiveLock, true);

		for (i = 0; i < dropNumTrees; i++)
		{
			bool		dropBridgeMarker = false;

			if (need_rel_lock)
				o_tables_rel_lock_exclusive_no_inval_no_log(&dropTrees[i].oids);
			o_tables_rel_lock_extended_no_inval(&dropTrees[i].oids,
												AccessExclusiveLock, true);
			if (doCleanup)
			{
				cleanup_btree(dropTrees[i], cleanupFiles, true);
				o_delete_chkp_num(dropTrees[i].oids.datoid,
								  dropTrees[i].oids.relnode,
								  dropTrees[i].oids.spcoid);

				/*
				 * A bridge index (reloid == relnode) reserved its relnode
				 * with a standard-path marker file (o_bridge_new_relnode).
				 * Now that the bridge is durably dropped, remove the marker
				 * so PG can reuse the relnode.  The locator is rebuilt from
				 * the undo item's (datoid, spcoid, relnode) -- all carried in
				 * ORelOids -- so this is correct in recovery too.  Only on
				 * commit: an aborted create's marker is removed by the
				 * register_delete pending-delete instead.
				 *
				 * NB: reloid == relnode identifies a bridge only by
				 * convention -- o_bridge_new_relnode() sets reloid to the
				 * relnode it allocated -- and an ordinary index matches it
				 * too until its first rewrite, since CREATE INDEX leaves
				 * relfilenode == oid.  Dropping such a tree while pg_class
				 * still points at that relnode unlinks a live relation file:
				 * that is how issue #906 turned the moved table unreadable
				 * ("could not open file ..." from every plan over it) on top
				 * of emptying the index.  Every path that drops an index tree
				 * at commit now gives the index a fresh relnode first, so the
				 * locator dropped here is always stale -- but the test itself
				 * is still a heuristic, not an identity.  Making it exact
				 * means marking the bridge in RelnodeUndoStackItem, which
				 * changes the undo record layout and so needs an
				 * ORIOLEDB_BINARY_VERSION bump; that was left out of the #906
				 * fix deliberately rather than changing an on-disk format as
				 * a side effect of a correctness fix.
				 */
				dropBridgeMarker = (stage == OUndoCallbackStageCommit &&
									dropTrees[i].oids.reloid == dropTrees[i].oids.relnode);
			}
			o_invalidate_oids(dropTrees[i].oids);
			if (need_rel_lock)
				o_tables_rel_unlock_extended(&dropTrees[i].oids, AccessExclusiveLock, false);
			o_tables_rel_unlock_extended(&dropTrees[i].oids, AccessExclusiveLock, true);

			/*
			 * Drop the marker only once the locks are gone.  It unlinks a
			 * relation file, and smgr's RegisterSyncRequest() waits for the
			 * checkpointer to drain its request queue when that queue is
			 * full.  The checkpointer takes this very lock in AccessShare
			 * while fetching an index descriptor, so holding it here is a
			 * deadlock: it cannot absorb the queue until we release, and we
			 * cannot release until it absorbs.  Neither side is visible to
			 * the deadlock detector -- ours is a latch wait, not a lock wait
			 * -- so the cluster simply stops (seen as the recurring
			 * 027_stream_regress hang).  Dropping the marker later is safe:
			 * the tree is already durably gone, and the marker only exists to
			 * keep PG from reusing the relnode until then.
			 */
			if (dropBridgeMarker)
				o_bridge_drop_relnode_marker(dropTrees[i].oids.datoid,
											 dropTrees[i].oids.spcoid,
											 dropTrees[i].oids.relnode);
		}

		if (recovery && doCleanup && cleanupFiles && STOPEVENTS_ENABLED())
		{
			JsonbParseState *state = NULL;
			Jsonb	   *params;
			MemoryContext mctx = MemoryContextSwitchTo(stopevents_cxt);

			pushJsonbValue(&state, WJB_BEGIN_OBJECT, NULL);
			jsonb_push_int8_key(&state, "datoid", datoid);
			jsonb_push_int8_key(&state, "relnode", dropRelnode);
			params = JsonbValueToJsonb(pushJsonbValue(&state, WJB_END_OBJECT, NULL));
			MemoryContextSwitchTo(mctx);

			STOPEVENT(STOPEVENT_RELNODE_FILES_DROPPED, params);
		}
	}

	if (OidIsValid(remainRelnode))
	{
		ORelOids	oids = {datoid, reloid, remainRelnode};

		o_invalidate_oids(oids);
	}
}

/*
 * oldTrees and newTrees should be allocated in CurTransactionContext.
 */
static inline void
add_undo_relnode(ORelOids oldOids, OIndexKey *oldTrees, int oldNumTrees,
				 ORelOids newOids, OIndexKey *newTrees, int newNumTrees,
				 bool fsync)
{
	LocationIndex size;
	UndoLocation location;
	RelnodeUndoStackItem *item;
	int			stepItemsCapacity = (O_MAX_UNDO_RECORD_SIZE - offsetof(RelnodeUndoStackItem, trees)) / sizeof(OIndexKey);

	/*
	 * This might happen before we accessed oxid.  So, ensure we've assigned
	 * it.
	 */
	(void) get_current_oxid();

	oxid_needs_wal_flush = true;

	Assert(oldNumTrees >= 0 && newNumTrees >= 0);

	while (oldNumTrees + newNumTrees > 0)
	{
		int			stepOldTrees;
		int			stepNewTrees;

		stepOldTrees = Min(oldNumTrees, stepItemsCapacity);
		stepNewTrees = Min(newNumTrees, stepItemsCapacity - stepOldTrees);

		size = offsetof(RelnodeUndoStackItem, trees) + sizeof(OIndexKey) * (stepOldTrees + stepNewTrees);
		item = (RelnodeUndoStackItem *) get_undo_record_unreserved(UndoLogSystem, &location, MAXALIGN(size));

		item->header.base.type = RelnodeUndoItemType;
		item->header.base.itemSize = size;
		item->header.base.indexType = oIndexPrimary;
		Assert(ORelOidsIsValid(oldOids) || ORelOidsIsValid(newOids));
		if (ORelOidsIsValid(oldOids))
		{
			item->datoid = oldOids.datoid;
			item->relid = oldOids.reloid;
		}
		else
		{
			item->datoid = newOids.datoid;
			item->relid = newOids.reloid;
		}
		item->oldRelnode = oldOids.relnode;
		item->oldNumTrees = stepOldTrees;
		item->newRelnode = newOids.relnode;
		item->newNumTrees = stepNewTrees;
		item->fsync = fsync;

		if (oldNumTrees > 0)
		{
			Assert(oldTrees);
			memcpy(item->trees,
				   oldTrees,
				   sizeof(OIndexKey) * stepOldTrees);
		}
		if (newNumTrees > 0)
		{
			Assert(newTrees);
			memcpy(&item->trees[oldNumTrees],
				   newTrees,
				   sizeof(OIndexKey) * stepNewTrees);
		}

		add_new_undo_stack_item(UndoLogSystem, location);

		release_undo_size(UndoLogSystem);

		oldTrees += stepOldTrees;
		oldNumTrees -= stepOldTrees;
		newTrees += stepNewTrees;
		newNumTrees -= stepNewTrees;
	}
}

void
add_undo_truncate_relnode(ORelOids oldOids, OIndexKey *oldTrees,
						  int oldNumTrees,
						  ORelOids newOids, OIndexKey *newTrees,
						  int newNumTrees, bool fsync)
{
	Assert(ORelOidsIsValid(oldOids) && ORelOidsIsValid(newOids));
	Assert(oldOids.datoid == newOids.datoid);
	Assert(oldOids.reloid == newOids.reloid);

	add_undo_relnode(oldOids, oldTrees, oldNumTrees,
					 newOids, newTrees, newNumTrees, fsync);
}

void
add_undo_drop_relnode(ORelOids oids, OIndexKey *trees, int numTrees)
{
	ORelOids	invalid = {InvalidOid, InvalidOid, InvalidOid};

	Assert(ORelOidsIsValid(oids));
	add_undo_relnode(oids, trees, numTrees, invalid, NULL, 0, false);
}

void
add_undo_create_relnode(ORelOids oids, OIndexKey *trees, int numTrees, bool fsync)
{
	ORelOids	invalid = {InvalidOid, InvalidOid, InvalidOid};

	Assert(ORelOidsIsValid(oids));
	add_undo_relnode(invalid, NULL, 0, oids, trees, numTrees, fsync);
}

/*
 * Validate a key length read from undo metadata.
 */
static inline void
validate_undo_key_len(LocationIndex len)
{
	if (unlikely(len > O_BTREE_MAX_KEY_SIZE))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("corrupted undo record: key length %u exceeds maximum %u",
						(unsigned) len, (unsigned) O_BTREE_MAX_KEY_SIZE)));
}

static void
read_hikey_from_undo(UndoLogType undoType, UndoLocation location,
					 Page dest, LocationIndex *loc)
{
	OffsetNumber hikeysEnd;

	undo_read(undoType, location, sizeof(BTreePageHeader), dest);
	hikeysEnd = ((BTreePageHeader *) dest)->hikeysEnd;
	if (unlikely(hikeysEnd < sizeof(BTreePageHeader) ||
				 hikeysEnd > ORIOLEDB_BLCKSZ))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("corrupted undo record: hikeysEnd %u out of range [%u, %u]",
						(unsigned) hikeysEnd,
						(unsigned) sizeof(BTreePageHeader),
						(unsigned) ORIOLEDB_BLCKSZ)));
	*loc = sizeof(BTreePageHeader);
	undo_read(undoType,
			  location + *loc,
			  hikeysEnd - *loc,
			  dest + *loc);
	*loc = hikeysEnd;
}

/*
 * Reconstruct a pre-merge half from a differential merge image.
 *
 * On entry `dest` holds the merged page (the newer page the undo chain walk
 * carried forward); it is the exact union of the pre-merge left and right
 * pages (the differential image is only written when the merge dropped no
 * tuple).  We pick the half the caller needs (by `kind`/`key`, exactly like
 * the full-merge case), trim `dest` to that half at the boundary key, and
 * synthesize its header so the undo chain continues into that half's own
 * pre-merge history.
 */
static void
reconstruct_merge_diff_half(BTreeDescr *desc, UndoLocation undoLocation,
							Pointer key, BTreeKeyType kind, Pointer dest,
							bool *is_left, bool *is_right, OFixedKey *lokey)
{
	UndoLogType undoType = GET_PAGE_LEVEL_UNDO_TYPE(desc->undoType);
	BTreePageHeader *header = (BTreePageHeader *) dest;
	UndoPageImageMergeDiffHeader mdHeader;
	OFixedKey	boundary;
	OFixedKey	rightHikey;
	LocationIndex rightHikeySize = 0;
	BTreePageItem items[BTREE_PAGE_MAX_CHUNK_ITEMS];
	BTreePageItemLocator loc;
	int			count = 0;
	bool		wantRight;
	OTuple		hikey;
	LocationIndex hikeySize;

	undo_read(undoType, undoLocation,
			  sizeof(mdHeader), (Pointer) &mdHeader);
	validate_undo_key_len(mdHeader.boundaryLen);
	undo_read(undoType, undoLocation + MAXALIGN(sizeof(mdHeader)),
			  mdHeader.boundaryLen, boundary.fixedData);
	boundary.tuple.formatFlags = mdHeader.boundaryFlags;
	boundary.tuple.data = boundary.fixedData;

	/* Choose the half exactly as the full-merge path does. */
	switch (kind)
	{
		case BTreeKeyNone:
			wantRight = false;
			break;
		case BTreeKeyRightmost:
			wantRight = true;
			break;
		default:
			{
				int			cmp_expected = (kind == BTreeKeyPageHiKey) ? 1 : 0;
				BTreeKeyType realkind = (kind == BTreeKeyPageHiKey) ?
					BTreeKeyNonLeafKey : kind;
				int			cmp = o_btree_cmp(desc, key, realkind,
											  &boundary.tuple, BTreeKeyNonLeafKey);

				wantRight = (cmp >= cmp_expected);
				break;
			}
	}

	/*
	 * Capture the merged page hikey before reorg overwrites it.  The right
	 * half inherits it; the left half's hikey is the boundary key.
	 */
	if (!O_PAGE_IS(dest, RIGHTMOST))
	{
		OTuple		mhi;

		BTREE_PAGE_GET_HIKEY(mhi, dest);
		copy_fixed_key(desc, &rightHikey, mhi);
		rightHikeySize = BTREE_PAGE_GET_HIKEY_SIZE(dest);
	}
	else
		O_TUPLE_SET_NULL(rightHikey.tuple);

	/* Collect the items of the requested half (M is sorted by key). */
	BTREE_PAGE_FOREACH_ITEMS(dest, &loc)
	{
		OTuple		tup;
		int			c;

		BTREE_PAGE_READ_LEAF_TUPLE(tup, dest, &loc);
		c = o_btree_cmp(desc, &tup, BTreeKeyLeafTuple,
						&boundary.tuple, BTreeKeyNonLeafKey);
		if ((wantRight && c >= 0) || (!wantRight && c < 0))
		{
			items[count].data = BTREE_PAGE_LOCATOR_GET_ITEM(dest, &loc);
			items[count].flags = BTREE_PAGE_GET_ITEM_FLAGS(dest, &loc);
			items[count].size = BTREE_PAGE_GET_ITEM_SIZE(dest, &loc);
			count++;
		}
	}

	if (wantRight)
	{
		header->flags &= ~O_BTREE_FLAG_LEFTMOST;
		if (O_PAGE_IS(dest, RIGHTMOST))
		{
			hikeySize = 0;
			O_TUPLE_SET_NULL(hikey);
		}
		else
		{
			hikey = rightHikey.tuple;
			hikeySize = rightHikeySize;
		}
	}
	else
	{
		header->flags &= ~O_BTREE_FLAG_RIGHTMOST;
		hikey = boundary.tuple;
		hikeySize = mdHeader.boundaryLen;
	}

	btree_page_reorg(desc, dest, items, count, hikeySize, hikey);
	o_btree_page_calculate_statistics(desc, dest);

	header->csn = wantRight ? mdHeader.rightCsn : mdHeader.leftCsn;
	header->undoLocation = wantRight ? mdHeader.rightUndoLoc : mdHeader.leftUndoLoc;

	if (is_left)
		*is_left = !wantRight;
	if (is_right)
		*is_right = wantRight;
	if (wantRight && lokey)
		copy_fixed_key(desc, lokey, boundary.tuple);
}

/*
 * Reconstruct a pre-split half from a differential split image.
 *
 * On entry `dest` holds the post-split half the undo-chain walk carried forward
 * (the left half [lo, splitKey) or the right half [splitKey, hi)); since the
 * split dropped no tuple, that half is exactly the corresponding slice of the
 * original page, so we keep `dest` as-is and only rewire its header to continue
 * the chain into the original page's pre-split history.
 *
 * If that older history is a wider image (covering the original page's full
 * range), the existing lokey/hikey machinery clips it back to this half: we set
 * lokey to the split key on the right side (so a reader positions at splitKey),
 * exactly as the full-image split path does, and the merge loop bounds the
 * upper end by the leaf hikey.
 *
 * The two halves carry the same undo location, so is_left/is_right must
 * distinguish them: the per-half image location O_UNDO_GET_IMAGE_LOCATION()
 * is used by the iterator's step-left/right shortcut as an identity token to
 * detect a single historical page spanning several current leaves.  Unlike a
 * full split image (which returns the same wide page for both halves), each
 * differential half is distinct, so they must yield distinct tokens or the
 * iterator wrongly dedups one half against the other.
 */
static void
reconstruct_split_diff(BTreeDescr *desc, UndoLocation undoLocation,
					   Pointer dest, bool *is_left, bool *is_right,
					   OFixedKey *lokey, OFixedKey *page_lokey)
{
	UndoLogType undoType = GET_PAGE_LEVEL_UNDO_TYPE(desc->undoType);
	BTreePageHeader *header = (BTreePageHeader *) dest;
	UndoPageImageSplitDiffHeader sdHeader;
	OFixedKey	splitKey;
	bool		rightHalf;

	undo_read(undoType, undoLocation,
			  sizeof(sdHeader), (Pointer) &sdHeader);
	validate_undo_key_len(sdHeader.splitKeyLen);
	undo_read(undoType, undoLocation + MAXALIGN(sizeof(sdHeader)),
			  sdHeader.splitKeyLen, splitKey.fixedData);
	splitKey.tuple.formatFlags = sdHeader.splitKeyFlags;
	splitKey.tuple.data = splitKey.fixedData;

	/*
	 * Determine which side of the split `dest` is on from its own hikey.  Its
	 * key range lies wholly within one half -- a page is a descendant of
	 * exactly one of them -- so everything left of the split ends at or
	 * before the split key and everything right of it ends after.  Being
	 * rightmost means an unbounded hikey, hence the right side.
	 *
	 * Testing for a hikey merely *different* from the split key would only
	 * tell the two halves of this very split apart: once the left half is
	 * itself split, its left part ends before the split key and would read as
	 * the right half, taking the split key as a low boundary that lies past
	 * its whole range.
	 */
	if (O_PAGE_IS(dest, RIGHTMOST))
		rightHalf = true;
	else
	{
		OTuple		destHikey;

		BTREE_PAGE_GET_HIKEY(destHikey, dest);
		rightHalf = (o_btree_cmp(desc, &destHikey, BTreeKeyNonLeafKey,
								 &splitKey.tuple, BTreeKeyNonLeafKey) > 0);
	}

	if (is_left != NULL)
		*is_left = !rightHalf;
	if (is_right != NULL)
		*is_right = rightHalf;

	/*
	 * The right half's low boundary is the split key.  Report it through both
	 * lokey (find / iterator path) and page_lokey (seq scan path) so a wider,
	 * older image down the chain is clipped to this half.  The left half
	 * starts at the original page's own low boundary, which the caller
	 * already tracks.
	 */
	if (rightHalf)
	{
		if (lokey != NULL)
			copy_fixed_key(desc, lokey, splitKey.tuple);
		if (page_lokey != NULL)
			copy_fixed_key(desc, page_lokey, splitKey.tuple);
	}

	/* Continue the chain into the original page's pre-split history. */
	header->csn = sdHeader.origCsn;
	header->undoLocation = sdHeader.origUndoLoc;
}

/*
 * Page-image undo chains only ever move backwards; a cycle means corruption.
 * Callers check only the links they follow: page-level undo restarts from
 * zero after a restart, while pages read from disk keep their old undo
 * location.  So an image made after a restart may link to a larger location,
 * but its csn is older than any snapshot and the walk stops there.
 */
void
check_page_undo_link(UndoLocation undoLocation, UndoLocation next)
{
	if (UndoLocationIsValid(next) && next >= undoLocation)
		elog(PANIC,
			 "corrupted undo chain: location " UINT64_FORMAT " links to non-decreasing location " UINT64_FORMAT,
			 undoLocation, next);
}

/*
 * Finds page image in undoLocation.
 */
void
get_page_from_undo(BTreeDescr *desc, UndoLocation undoLocation, Pointer key,
				   BTreeKeyType kind, Pointer dest,
				   bool *is_left, bool *is_right, OFixedKey *lokey,
				   OFixedKey *page_lokey, OTuple *page_hikey)
{
	/*
	 * Read enough bytes to cover the peek header and (if this is a full
	 * Split) its splitKeyFlags/splitKeyLen.  Compact/Merge/diff records are
	 * all at least this long, so a single read works regardless of type; diff
	 * types read their own larger headers in the reconstructor.
	 */
	UndoPageImageSplitHeader header = {UndoPageImageInvalid, 0, 0};
	int			cmp,
				cmp_expected;
	OTuple		hikey;
	UndoLocation left_loc,
				right_loc;
	LocationIndex loc = 0;
	UndoLogType undoType = GET_PAGE_LEVEL_UNDO_TYPE(desc->undoType);

	undo_read(undoType, undoLocation, sizeof(header), (Pointer) &header);
	left_loc = undoLocation + MAXALIGN(sizeof(header));

	if (header.type == UndoPageImageMergeDiff)
	{
		reconstruct_merge_diff_half(desc, undoLocation, key, kind, dest,
									is_left, is_right, lokey);
		return;
	}

	if (header.type == UndoPageImageSplitDiff)
	{
		reconstruct_split_diff(desc, undoLocation, dest,
							   is_left, is_right, lokey, page_lokey);
		return;
	}

	if (is_left != NULL)
		*is_left = false;

	if (is_right != NULL)
		*is_right = false;

	/* there is only one page, no need to choose */
	if (header.type == UndoPageImageSplit ||
		header.type == UndoPageImageCompact)
	{
		if (is_left != NULL)
			*is_left = true;
		if (is_right != NULL)
			*is_right = true;
		undo_read(undoType, left_loc, ORIOLEDB_BLCKSZ, dest);
		if (page_lokey && header.type == UndoPageImageSplit)
		{
			OFixedKey	splitKey;

			validate_undo_key_len(header.splitKeyLen);
			undo_read(undoType,
					  left_loc + ORIOLEDB_BLCKSZ,
					  header.splitKeyLen,
					  splitKey.fixedData);
			splitKey.tuple.formatFlags = header.splitKeyFlags;
			splitKey.tuple.data = (Pointer) &splitKey.fixedData;

			/*
			 * Which side of the split does the caller's page sit on?  Its key
			 * range lies wholly within one half -- a page is a descendant of
			 * exactly one of them -- so its hikey answers it: everything left
			 * of the split ends at or before the split key, everything right
			 * of it ends after.  Being rightmost means an unbounded hikey,
			 * hence the right side.
			 *
			 * Comparing against the pre-split page's hikey instead only tells
			 * the two halves of *this* split apart.  After the right half is
			 * itself split, its left part ends before the pre-split hikey and
			 * so read as the left half, and the reconstructed page was walked
			 * from its very first item -- re-emitting every key that belongs
			 * to a sibling the caller visits separately.
			 */
			if (!page_hikey || O_TUPLE_IS_NULL(*page_hikey) ||
				o_btree_cmp(desc, page_hikey, BTreeKeyNonLeafKey,
							&splitKey.tuple, BTreeKeyNonLeafKey) > 0)
				copy_fixed_key(desc, page_lokey, splitKey.tuple);
		}
		return;
	}

	right_loc = left_loc + ORIOLEDB_BLCKSZ;

	/*
	 * It's dual undo log page image. We should make decision which page (left
	 * or right) should be returned.
	 */
	Assert(header.type == UndoPageImageMerge);
	switch (kind)
	{
		case BTreeKeyNone:
			if (is_left != NULL)
				*is_left = true;
			undo_read(undoType, left_loc, ORIOLEDB_BLCKSZ, dest);
			break;
		case BTreeKeyRightmost:
			if (is_right != NULL)
				*is_right = true;
			if (lokey != NULL)
			{
				read_hikey_from_undo(undoType, left_loc, dest, &loc);
				copy_fixed_hikey(desc, lokey, dest);
			}
			undo_read(undoType, right_loc, ORIOLEDB_BLCKSZ, dest);
			break;
		case BTreeKeyLeafTuple:
		case BTreeKeyNonLeafKey:
		case BTreeKeyBound:
		case BTreeKeyPageHiKey:
			Assert(key != NULL);

			read_hikey_from_undo(undoType, left_loc, dest, &loc);

			cmp_expected = kind == BTreeKeyPageHiKey ? 1 : 0;
			kind = kind == BTreeKeyPageHiKey ? BTreeKeyNonLeafKey : kind;
			BTREE_PAGE_GET_HIKEY(hikey, dest);

			cmp = o_btree_cmp(desc, key, kind, &hikey, BTreeKeyNonLeafKey);

			if (cmp >= cmp_expected)
			{
				if (is_right != NULL)
					*is_right = true;
				if (lokey != NULL)
					copy_fixed_hikey(desc, lokey, dest);
				undo_read(undoType, right_loc, ORIOLEDB_BLCKSZ, dest);
			}
			else
			{
				if (is_left != NULL)
					*is_left = true;
				undo_read(undoType, left_loc + loc, ORIOLEDB_BLCKSZ - loc, dest + loc);
			}
			break;
		default:
			Assert(false);
	}
}

/*
 * Returns true if a merge or split would physically drop at least one tuple
 * from the given page (a finished+deleted tuple whose deletion is visible to
 * everybody as of imageCsn).  Mirrors the leaf drop condition in merge_pages()
 * and make_split_items().
 *
 * When nothing is dropped, the post-op page(s) are an exact partition of the
 * pre-op page(s), so a differential image (boundary/split key only) is
 * sufficient: the pre-op page can be reconstructed from the newer page(s)
 * carried forward.  When a tuple is dropped, an old snapshot may still need it,
 * so we must fall back to a full page image.
 */
bool
page_op_drops_tuple(BTreeDescr *desc, Pointer p, CommitSeqNo imageCsn)
{
	BTreePageItemLocator loc;

	Assert(O_PAGE_IS(p, LEAF));

	BTREE_PAGE_FOREACH_ITEMS(p, &loc)
	{
		BTreeLeafTuphdr *tupHdr;

		tupHdr = (BTreeLeafTuphdr *) BTREE_PAGE_LOCATOR_GET_ITEM(p, &loc);
		if (XACT_INFO_FINISHED_FOR_EVERYBODY(tupHdr->xactInfo) &&
			tupHdr->deleted)
		{
			if (COMMITSEQNO_IS_INPROGRESS(imageCsn) ||
				XACT_INFO_MAP_CSN(tupHdr->xactInfo) < imageCsn)
				return true;
		}
	}
	return false;
}

/*
 * Copy images of the left and the right pages into undo log.
 *
 * When the merge drops no tuple, write a compact differential image
 * (UndoPageImageMergeDiff) holding just the boundary key and per-half undo
 * continuation, instead of two full page copies.  get_page_from_undo()
 * reconstructs the requested half by trimming the merged page.
 */
UndoLocation
make_merge_undo_image(BTreeDescr *desc, Pointer left,
					  Pointer right, CommitSeqNo imageCsn)
{
	UndoPageImageMergeDiffHeader *mdHeader;
	UndoLocation undoLocation;
	Pointer		undo_rec;
	UndoLogType undoType = GET_PAGE_LEVEL_UNDO_TYPE(desc->undoType);
	BTreePageHeader *leftHeader = (BTreePageHeader *) left;
	BTreePageHeader *rightHeader = (BTreePageHeader *) right;
	OTuple		boundary;
	LocationIndex boundaryLen;

	Assert(O_PAGE_IS(left, LEAF) && O_PAGE_IS(right, LEAF));
	/* Left always has a right sibling here, so it is never rightmost. */
	Assert(!O_PAGE_IS(left, RIGHTMOST));
	Assert(undoType != UndoLogNone);

	if (page_op_drops_tuple(desc, left, imageCsn) ||
		page_op_drops_tuple(desc, right, imageCsn))
	{
		/*
		 * Full two-page image required: an old snapshot may need a dropped
		 * tuple.
		 */
		UndoPageImageHeader *header;

		undo_rec = get_undo_record(undoType, &undoLocation,
								   O_MERGE_UNDO_IMAGE_SIZE);

		header = (UndoPageImageHeader *) undo_rec;
		header->type = UndoPageImageMerge;
		undo_rec = undo_rec + MAXALIGN(sizeof(*header));

		memcpy(undo_rec, left, ORIOLEDB_BLCKSZ);
		memcpy(undo_rec + ORIOLEDB_BLCKSZ, right, ORIOLEDB_BLCKSZ);

		release_reserved_undo_location(undoType);
		return undoLocation;
	}

	/* Differential image: boundary key is the left page's hikey. */
	BTREE_PAGE_GET_HIKEY(boundary, left);
	boundaryLen = BTREE_PAGE_GET_HIKEY_SIZE(left);

	undo_rec = get_undo_record(undoType, &undoLocation,
							   O_MERGE_DIFF_UNDO_IMAGE_SIZE(boundaryLen));

	mdHeader = (UndoPageImageMergeDiffHeader *) undo_rec;
	memset(mdHeader, 0, sizeof(*mdHeader));
	mdHeader->type = UndoPageImageMergeDiff;
	mdHeader->boundaryFlags = boundary.formatFlags;
	mdHeader->boundaryLen = boundaryLen;
	mdHeader->leftCsn = leftHeader->csn;
	mdHeader->rightCsn = rightHeader->csn;
	mdHeader->leftUndoLoc = leftHeader->undoLocation;
	mdHeader->rightUndoLoc = rightHeader->undoLocation;
	memcpy(undo_rec + MAXALIGN(sizeof(*mdHeader)), boundary.data, boundaryLen);

	release_reserved_undo_location(undoType);
	return undoLocation;
}

/*
 * Clean `chainHasLocks` flag on given and previous undo locations.
 */
static void
clean_chain_has_locks_flag(UndoLogType undoType, UndoLocation location,
						   BTreeLeafTuphdr *pageTuphdr, OInMemoryBlkno blkno)
{
	BTreeLeafTuphdr tuphdr = {0, 0};
	UndoLocation retainedUndoLocation;

	if (!is_recovery_process())
		retainedUndoLocation = get_snapshot_retained_undo_location(undoType);
	else
		retainedUndoLocation = pg_atomic_read_u64(&get_undo_meta_by_type(undoType)->checkpointRetainStartLocation);

	/*
	 * Invalid location means that we should update starting from the
	 * pageTuphdr. Clean `chainHasLocks` flag there if needed.
	 */
	if (!UndoLocationIsValid(location) || location < retainedUndoLocation)
	{
		if (!pageTuphdr->chainHasLocks)
			return;

		page_block_reads(blkno);

		pageTuphdr->chainHasLocks = false;
		location = pageTuphdr->undoLocation;
	}

	/*
	 * Iteratively clean `chainHasLocks` flag in the rest of chain.
	 */
	while (UndoLocationIsValid(location) && location >= retainedUndoLocation)
	{
		UndoLocation lockChain;

		/*
		 * Locks under a lock dispatch record are not on the way the raw
		 * pointers lead.  A flag left set only costs a longer walk.
		 */
		if (lock_dispatch_get_chain(undoType, location, &lockChain))
			break;

		if (!undo_read_if_exists(undoType, location, sizeof(tuphdr), (Pointer) &tuphdr))
			break;

		if (!tuphdr.chainHasLocks)
			break;

		tuphdr.chainHasLocks = false;
		if (!undo_write_if_exists(undoType, location, sizeof(tuphdr), (Pointer) &tuphdr))
			break;

		location = tuphdr.undoLocation;
	}
}


/*
 * True if the row is deleted at my_csn: a committed delete lies at or below
 * the chain top, above any live version visible to my_csn.  Lets FOR UPDATE
 * short-circuit an in-progress re-inserter whose committed delete sits below
 * it.  Where the chain ends first, nothing is known about the version there,
 * so the row counts as alive and the caller waits as usual.
 */
bool
tuple_is_deleted_for_csn(UndoLogType undoType, BTreeLeafTuphdr *pageTuphdr,
						 CommitSeqNo my_csn)
{
	BTreeLeafTuphdr cur = *pageTuphdr;
	UndoLocation retainedUndoLocation = get_snapshot_retained_undo_location(undoType);

	while (true)
	{
		if (!XACT_INFO_IS_LOCK_ONLY(cur.xactInfo))
		{
			CommitSeqNo csn = oxid_get_csn(XACT_INFO_GET_OXID(cur.xactInfo), false);

			if (COMMITSEQNO_IS_NORMAL(csn) || COMMITSEQNO_IS_FROZEN(csn))
			{
				if (cur.deleted != BTreeLeafTupleNonDeleted)
					return true;
				if (csn < my_csn)
					return false;
			}
		}
		if (!UndoLocationIsValid(cur.undoLocation) ||
			cur.undoLocation < retainedUndoLocation)
			return false;
		if (!get_prev_leaf_header_from_undo_if_exists(undoType, &cur))
			return false;
	}
}

/*
 * Is a record whose mode does not conflict with ours the one the caller should
 * judge the row by?  That is the newest version committed before our snapshot,
 * or our own version.  A row lock is not a version at all.  An in-progress or
 * aborted version of another transaction is not final either: a change that
 * conflicts with us may lie below it.
 */
static inline bool
nonconflicting_record_is_final(OTupleXactInfo xactInfo, CommitSeqNo csn,
							   OXid my_oxid, CommitSeqNo my_csn)
{
	if (XACT_INFO_IS_LOCK_ONLY(xactInfo))
		return false;
	if (COMMITSEQNO_IS_NORMAL(csn) || COMMITSEQNO_IS_FROZEN(csn))
		return csn < my_csn;
	return COMMITSEQNO_IS_INPROGRESS(csn) &&
		XACT_INFO_GET_OXID(xactInfo) == my_oxid;
}

/*
 * Places the answer of a row_lock_conflicts() walk that ended where the undo
 * does: gone, or below our snapshot's retain location, under which no
 * transaction running when the snapshot was taken had written any undo.  If
 * the walk passed no version of the row, every record it saw was a row lock,
 * and the version under them was written by a transaction that had finished
 * by then -- and committed, as an aborted one takes its version back.  The
 * answer then says so, a version committed for everybody, rather than naming
 * one of the locks.  The caller would judge the row by that lock: by the
 * locker's csn, or, for a lock of our own, as a version our transaction
 * wrote, which made an upsert skip the row it had just locked.
 */
static inline void
chain_end_answer(BTreeLeafTuphdr *conflictTuphdr,
				 UndoLocation *conflictUndoLocation,
				 BTreeLeafTuphdr *finalTuphdr, UndoLocation finalUndoLocation,
				 bool haveVersion)
{
	if (haveVersion)
	{
		*conflictTuphdr = *finalTuphdr;
		*conflictUndoLocation = finalUndoLocation;
		return;
	}

	*conflictTuphdr = *finalTuphdr;
	freeze_row_version(conflictTuphdr);
	*conflictUndoLocation = InvalidUndoLocation;
}

/*
 * Check for row-level lock conflict
 *
 * Returns true if lock conflict.  On lock conflict places the conflicting undo
 * record info *conflictTuphdr.
 *
 * Otherwise, places the version the caller should judge the row by into
 * *conflictTuphdr: the newest version whose transaction is finished, when its
 * mode conflicts with ours, or else the newest version committed before
 * my_csn or written by us (see nonconflicting_record_is_final()).  Row locks
 * are never versions.  If the walk ends before it finds that version, the
 * newest version it passed is placed instead, or, if it passed none, a version
 * committed for everybody (see chain_end_answer()).
 *
 * Lock-only undo records from committed and aborted transactions are removed.
 * Own lock-only undo records of the same or weaker level are removed.
 */
bool
row_lock_conflicts(BTreeLeafTuphdr *pageTuphdr,
				   BTreeLeafTuphdr *conflictTuphdr,
				   UndoLogType undoType,
				   UndoLocation *conflictUndoLocation,
				   RowLockMode mode, OXid my_oxid, CommitSeqNo my_csn,
				   OInMemoryBlkno blkno, UndoLocation savepointUndoLocation,
				   bool *redundant_row_locks, BTreeModifyLockStatus *lock_status)
{
	OTupleXactInfo xactInfo;
	bool		xactIsFinished;
	bool		xactIsFinal;
	RowLockMode xactMode;
	UndoLocation undoLocation;
	UndoLocation lastLockOnlyUndoLocation;
	BTreeLeafTuphdr curTuphdr,
				finalTuphdr;
	UndoLocation curUndoLocation,
				finalUndoLocation;
	UndoLocation retainedUndoLocation = get_snapshot_retained_undo_location(undoType);
	bool		foundFinal;
	bool		haveVersion;
	bool		result = false;
	LockChainLink curLink;
	LockChainWalk walk = {InvalidUndoLocation};

	/*
	 * The expired lock carries no row data. With its undo gone, the row
	 * underneath it is committed for everyone, even if rewind has reused the
	 * locker's OXid. Drop the header before copying it into new undo.
	 */
	if (XACT_INFO_IS_LOCK_ONLY(pageTuphdr->xactInfo) &&
		row_lock_undo_expired(undoType, pageTuphdr->undoLocation))
	{
		page_block_reads(blkno);
		freeze_row_version(pageTuphdr);
	}

	curTuphdr = *pageTuphdr;
	lock_chain_resolve(undoType, &curTuphdr, &curLink);
	finalTuphdr = curTuphdr;
	finalUndoLocation = curUndoLocation = InvalidUndoLocation;
	lastLockOnlyUndoLocation = InvalidUndoLocation;
	xactInfo = curTuphdr.xactInfo;
	xactMode = XACT_INFO_GET_LOCK_MODE(xactInfo);
	if (ROW_LOCKS_CONFLICT(xactMode, mode))
	{
		xactIsFinal = xactIsFinished = XACT_INFO_IS_FINISHED(xactInfo);
	}
	else
	{
		CommitSeqNo csn = XACT_INFO_MAP_CSN(xactInfo);

		xactIsFinished = !COMMITSEQNO_IS_INPROGRESS(csn);
		xactIsFinal = nonconflicting_record_is_final(xactInfo, csn,
													 my_oxid, my_csn);
	}
	foundFinal = xactIsFinal && !XACT_INFO_IS_LOCK_ONLY(xactInfo);
	haveVersion = !XACT_INFO_IS_LOCK_ONLY(xactInfo);
	undoLocation = curTuphdr.undoLocation;

	while (curTuphdr.chainHasLocks ||
		   XACT_INFO_IS_LOCK_ONLY(xactInfo) ||
		   !xactIsFinal)
	{
		bool		prevChainHasLocks = false;
		bool		delete_record = false;

		if (XACT_INFO_IS_LOCK_ONLY(xactInfo) &&
			!row_lock_undo_expired(undoType, undoLocation))
		{
			OXid		oxid = XACT_INFO_GET_OXID(xactInfo);

			if (oxid == my_oxid)
			{
				/* Check if there are redundant row-level locks */
				if (xactMode <= mode &&
					(!UndoLocationIsValid(savepointUndoLocation) ||
					 (UndoLocationIsValid(undoLocation) &&
					  undoLocation >= savepointUndoLocation)))
					*redundant_row_locks = true;
				if (xactMode >= mode)
					*lock_status = Max(*lock_status, BTreeModifySameOrStrongerLock);
				else
					*lock_status = Max(*lock_status, BTreeModifyWeakerLock);
			}
			else
			{
				CommitSeqNo csn;

				/*
				 * Row-level locks make sense only for in-progress
				 * transactions. We delete RLL for both committed and aborted
				 * transactions.
				 */
				csn = oxid_get_csn(oxid, false);

				/*
				 * A locker replay cannot settle would hold its lock for the
				 * rest of recovery, and waiting for it is exactly what makes
				 * the conflict retry spin.  Where the checkpoint vouches for
				 * the locker its lock is void, so drop the record as if the
				 * transaction had finished.  Where it does not, leave the
				 * conflict standing: o_btree_modify_handle_conflicts() raises
				 * on it rather than quietly ignoring a row lock.
				 */
				if (COMMITSEQNO_IS_ABORTED(csn) ||
					COMMITSEQNO_IS_NORMAL(csn) ||
					COMMITSEQNO_IS_FROZEN(csn) ||
					(is_recovery_process() &&
					 recovery_can_rollback_conflict(undoType, oxid,
													curTuphdr.undoLocation)))
				{
					delete_record = true;
				}
				else if (ROW_LOCKS_CONFLICT(xactMode, mode) &&
						 (!result || XACT_INFO_GET_OXID(conflictTuphdr->xactInfo) == my_oxid))
				{
					*conflictTuphdr = curTuphdr;
					*conflictUndoLocation = curUndoLocation;
					result = true;
				}
			}
		}
		else if (!XACT_INFO_IS_LOCK_ONLY(xactInfo) && !xactIsFinished)
		{
			if (XACT_INFO_GET_OXID(xactInfo) == my_oxid)
			{
				if (xactMode >= mode)
					*lock_status = Max(*lock_status, BTreeModifySameOrStrongerLock);
				else
					*lock_status = Max(*lock_status, BTreeModifyWeakerLock);
			}
			if (ROW_LOCKS_CONFLICT(xactMode, mode) &&
				(!result || (XACT_INFO_GET_OXID(conflictTuphdr->xactInfo) == my_oxid &&
							 XACT_INFO_GET_OXID(xactInfo) != my_oxid)))
			{
				*conflictTuphdr = curTuphdr;
				*conflictUndoLocation = curUndoLocation;
				result = true;
			}

			/*
			 * A version of our own, at least as strong as what we ask for,
			 * with no lock-only record below it: nothing further down can
			 * change the answer.  Below are only older versions of ours and
			 * whatever we found when we wrote the oldest of them, which then
			 * conflicted with nothing in progress, or we would have waited.
			 * Walking on would make every modification of a row our
			 * transaction keeps modifying as slow as the chain is long.
			 */
			if (XACT_INFO_GET_OXID(xactInfo) == my_oxid &&
				xactMode >= mode && ROW_LOCKS_CONFLICT(xactMode, mode) &&
				!curTuphdr.chainHasLocks)
				break;
		}

		if (delete_record && undoLocation >= retainedUndoLocation)
		{
			BTreeLeafTuphdr prev_tuphdr,
						raw_tuphdr,
						newTuphdr,
						stored;
			LockChainLink prevLink = curLink,
						newLink = curLink;
			LockChainWalk peek = walk;
			UndoLocation prevLocation;

			prev_tuphdr = curTuphdr;
			if (!lock_chain_step(undoType, &peek, &prev_tuphdr, &prevLink,
								 &prevLocation, &raw_tuphdr))
			{
				/*
				 * Undo gone — end of chain.  Return like the !delete_record
				 * path; we cannot advance curTuphdr here, so falling through
				 * to next_record would spin forever when retainedUndoLocation
				 * <= undoLocation < minProcRetainLocation.
				 */
				if (curTuphdr.chainHasLocks)
				{
					clean_chain_has_locks_flag(undoType,
											   lastLockOnlyUndoLocation,
											   pageTuphdr,
											   blkno);
					lastLockOnlyUndoLocation = InvalidUndoLocation;
				}
				if (!result)
					chain_end_answer(conflictTuphdr, conflictUndoLocation,
									 &finalTuphdr, finalUndoLocation,
									 haveVersion);
				return result;
			}
			newTuphdr = curTuphdr;
			lock_chain_unlink(undoType, &newTuphdr, &newLink, &raw_tuphdr);
			stored = lock_chain_stored(&newTuphdr, &newLink);

			/*
			 * The header now stands where it stood: go on from there, never
			 * writing into the record taken out.  Readers of an older copy of
			 * the page still follow it.
			 */
			if (!UndoLocationIsValid(curUndoLocation))
			{
				bool		lastLock = XACT_INFO_IS_LOCK_ONLY(curTuphdr.xactInfo) &&
					!curTuphdr.chainHasLocks;

				page_block_reads(blkno);
				pageTuphdr->xactInfo = stored.xactInfo;
				pageTuphdr->undoLocation = stored.undoLocation;
				pageTuphdr->chainHasLocks = stored.chainHasLocks;
				curTuphdr = newTuphdr;
				curLink = newLink;

				/* That was the last lock: no chain below has any */
				if (lastLock)
				{
					clean_chain_has_locks_flag(undoType,
											   lastLockOnlyUndoLocation,
											   pageTuphdr,
											   blkno);
					lastLockOnlyUndoLocation = InvalidUndoLocation;
				}
			}
			else
			{
				/*
				 * Update chainHasLocks flag of the next undo records if
				 * needed.
				 */
				if (XACT_INFO_IS_LOCK_ONLY(curTuphdr.xactInfo) &&
					!curTuphdr.chainHasLocks)
				{
					clean_chain_has_locks_flag(undoType,
											   lastLockOnlyUndoLocation,
											   pageTuphdr,
											   blkno);
					lastLockOnlyUndoLocation = InvalidUndoLocation;
				}

				curTuphdr = newTuphdr;
				curLink = newLink;
				update_leaf_header_in_undo_if_exists(undoType,
													 &stored,
													 curUndoLocation);

			}
		}

		if (!UndoLocationIsValid(undoLocation) ||
			undoLocation < retainedUndoLocation)
		{
			/*
			 * We have reached the end of "in-progress" undo chain.  Fix tail
			 * "chainHasLocks" flag if needed.
			 */
			if (curTuphdr.chainHasLocks)
			{
				clean_chain_has_locks_flag(undoType,
										   lastLockOnlyUndoLocation,
										   pageTuphdr,
										   blkno);
				lastLockOnlyUndoLocation = InvalidUndoLocation;
			}

			if (!result)
				chain_end_answer(conflictTuphdr, conflictUndoLocation,
								 &finalTuphdr, finalUndoLocation,
								 haveVersion);
			return result;
		}

		if (!delete_record)
		{
			/*
			 * Update previous location of lock-only record.
			 */
			if (XACT_INFO_IS_LOCK_ONLY(xactInfo))
				lastLockOnlyUndoLocation = undoLocation;

			prevChainHasLocks = curTuphdr.chainHasLocks;

			/*
			 * A concurrent commit may have released the undo.  Treat as end
			 * of chain.
			 */
			if (!lock_chain_step(undoType, &walk, &curTuphdr, &curLink,
								 &curUndoLocation, NULL))
			{
				if (!result)
					chain_end_answer(conflictTuphdr, conflictUndoLocation,
									 &finalTuphdr, finalUndoLocation,
									 haveVersion);
				return result;
			}
		}

		xactInfo = curTuphdr.xactInfo;
		xactMode = XACT_INFO_GET_LOCK_MODE(xactInfo);
		if (ROW_LOCKS_CONFLICT(xactMode, mode))
		{
			xactIsFinal = xactIsFinished = XACT_INFO_IS_FINISHED(xactInfo);
		}
		else
		{
			CommitSeqNo csn = XACT_INFO_MAP_CSN(xactInfo);

			xactIsFinished = !COMMITSEQNO_IS_INPROGRESS(csn);
			xactIsFinal = nonconflicting_record_is_final(xactInfo, csn,
														 my_oxid, my_csn);
		}
		undoLocation = curTuphdr.undoLocation;

		if (prevChainHasLocks &&
			!curTuphdr.chainHasLocks &&
			!XACT_INFO_IS_LOCK_ONLY(xactInfo))
		{
			/*
			 * We have reached the end of "in-progress" undo chain.  Fix tail
			 * "chainHasLocks" flag if needed.
			 */
			clean_chain_has_locks_flag(undoType,
									   lastLockOnlyUndoLocation,
									   pageTuphdr,
									   blkno);
			lastLockOnlyUndoLocation = InvalidUndoLocation;
		}

		/*
		 * Until the final record turns up, keep the newest version as the
		 * answer, so a walk that ends early never returns a row lock.
		 */
		if (!foundFinal && !XACT_INFO_IS_LOCK_ONLY(xactInfo) &&
			(xactIsFinal || !haveVersion))
		{
			finalTuphdr = curTuphdr;
			finalUndoLocation = curUndoLocation;
			foundFinal = xactIsFinal;
			haveVersion = true;
		}
	}

	if (!result)
		chain_end_answer(conflictTuphdr, conflictUndoLocation,
						 &finalTuphdr, finalUndoLocation, haveVersion);
	return result;
}

/*
 * Remove redundant row-level locks.
 */
void
remove_redundant_row_locks(BTreeLeafTuphdr *pageTuphdr,
						   BTreeLeafTuphdr *conflictTuphdrPtr,
						   UndoLogType undoType,
						   UndoLocation *conflictTupHdrUndoLocation,
						   RowLockMode mode,
						   OXid my_oxid, OInMemoryBlkno blkno,
						   UndoLocation savepointUndoLocation)
{
	BTreeLeafTuphdr cur = *pageTuphdr;
	LockChainLink curLink;
	LockChainWalk walk = {InvalidUndoLocation};
	UndoLocation curLocation = InvalidUndoLocation,
				lastLockOnlyUndoLocation = InvalidUndoLocation;
	UndoLocation retainedUndoLocation = get_snapshot_retained_undo_location(undoType);

	lock_chain_resolve(undoType, &cur, &curLink);

	while ((!XACT_INFO_IS_FINISHED(cur.xactInfo) || cur.chainHasLocks) &&
		   UndoLocationIsValid(cur.undoLocation) &&
		   cur.undoLocation >= retainedUndoLocation)
	{
		BTreeLeafTuphdr next = cur,
					raw;
		LockChainLink nextLink = curLink;
		LockChainWalk peek = walk;
		UndoLocation nextLocation;
		UndoLocation target = cur.undoLocation;

		/*
		 * A concurrent commit may have released the undo.  Treat as end of
		 * chain.
		 */
		if (!lock_chain_step(undoType, &peek, &next, &nextLink,
							 &nextLocation, &raw))
			break;

		if (XACT_INFO_IS_LOCK_ONLY(cur.xactInfo) &&
			XACT_INFO_GET_OXID(cur.xactInfo) == my_oxid)
		{
			BTreeLeafTuphdr stored;

			if (!UNDO_REC_EXISTS(undoType, target))
				break;

			if (XACT_INFO_GET_LOCK_MODE(cur.xactInfo) <= mode &&
				(!UndoLocationIsValid(savepointUndoLocation) ||
				 target >= savepointUndoLocation))
			{
				/*
				 * Update chainHasLocks flag of the next undo records if
				 * needed.
				 */
				if (UndoLocationIsValid(curLocation) && !cur.chainHasLocks)
					clean_chain_has_locks_flag(undoType,
											   lastLockOnlyUndoLocation,
											   pageTuphdr,
											   blkno);

				/*
				 * The header now stands where it stood: look at it again
				 * there, never writing into the record taken out.  Readers of
				 * an older copy of the page still follow it.
				 */
				lock_chain_unlink(undoType, &cur, &curLink, &raw);
				stored = lock_chain_stored(&cur, &curLink);
				if (*conflictTupHdrUndoLocation == target)
				{
					*conflictTuphdrPtr = cur;
					*conflictTupHdrUndoLocation = curLocation;
				}
				if (!UndoLocationIsValid(curLocation))
				{
					page_block_reads(blkno);
					pageTuphdr->xactInfo = stored.xactInfo;
					pageTuphdr->undoLocation = stored.undoLocation;
				}
				else
					update_leaf_header_in_undo_if_exists(undoType, &stored,
														 curLocation);
				continue;
			}
		}

		/*
		 * Update last location of lock-only record.
		 */
		if (XACT_INFO_IS_LOCK_ONLY(cur.xactInfo))
			lastLockOnlyUndoLocation = curLocation;

		walk = peek;
		cur = next;
		curLink = nextLink;
		curLocation = nextLocation;
	}
}

/*
 * Finds first non-lock-only undo record and returns pointer to it.  Returns
 * NULL if such record is not found.
 */
UndoLocation
find_non_lock_only_undo_record(UndoLogType undoType, BTreeLeafTuphdr *tuphdr)
{
	OTupleXactInfo xactInfo = tuphdr->xactInfo;
	UndoLocation undoLocation = InvalidUndoLocation;

	while (XACT_INFO_IS_LOCK_ONLY(xactInfo))
	{
		undoLocation = tuphdr->undoLocation;
		if (!UndoLocationIsValid(undoLocation))
			return InvalidUndoLocation;
		if (!get_prev_leaf_header_from_undo_if_exists(undoType, tuphdr))
		{
			/* A reused OXid cannot revive an expired lock. */
			if (row_lock_undo_expired(undoType, undoLocation))
				freeze_row_version(tuphdr);
			return InvalidUndoLocation;
		}
		xactInfo = tuphdr->xactInfo;
	}

	return undoLocation;
}

void
get_prev_leaf_header_from_undo(UndoLogType undoType,
							   BTreeLeafTuphdr *tuphdr, bool inPage)
{
	BTreeLeafTuphdr prevTuphdr = {0, 0};
	UndoLocation location = tuphdr->undoLocation;

	Assert(UndoLocationIsValid(location));
	Assert(UNDO_REC_EXISTS(undoType, location));

	undo_read(undoType, location, sizeof(prevTuphdr), (Pointer) &prevTuphdr);

	/* Tuple undo chains only ever move backwards; a cycle means corruption. */
	if (UndoLocationIsValid(prevTuphdr.undoLocation) &&
		(UndoLocation) prevTuphdr.undoLocation >= location)
		elog(PANIC,
			 "corrupted undo chain: location " UINT64_FORMAT " links to non-decreasing location " UINT64_FORMAT,
			 location, (UndoLocation) prevTuphdr.undoLocation);

	if (!XACT_INFO_IS_LOCK_ONLY(tuphdr->xactInfo) || !inPage)
	{
		*tuphdr = prevTuphdr;
	}
	else
	{
		tuphdr->xactInfo = prevTuphdr.xactInfo;
		tuphdr->undoLocation = prevTuphdr.undoLocation;
		tuphdr->chainHasLocks = prevTuphdr.chainHasLocks;
	}
}

/*
 * Like get_prev_leaf_header_from_undo(), but tolerates a concurrently
 * cleaned undo record.  Returns false if the undo record no longer exists
 * (treat the chain end as if the transaction committed).
 */
static bool
get_prev_leaf_header_from_undo_if_exists(UndoLogType undoType,
										 BTreeLeafTuphdr *tuphdr)
{
	BTreeLeafTuphdr prevTuphdr = {0, 0};
	UndoLocation location = tuphdr->undoLocation;

	if (!UndoLocationIsValid(location))
		return false;

	if (!undo_read_if_exists(undoType, location,
							 sizeof(prevTuphdr), (Pointer) &prevTuphdr))
		return false;

	/* Tuple undo chains only ever move backwards; a cycle means corruption. */
	if (UndoLocationIsValid(prevTuphdr.undoLocation) &&
		(UndoLocation) prevTuphdr.undoLocation >= location)
		elog(PANIC,
			 "corrupted undo chain: location " UINT64_FORMAT " links to non-decreasing location " UINT64_FORMAT,
			 location, (UndoLocation) prevTuphdr.undoLocation);

	*tuphdr = prevTuphdr;
	return true;
}

/*
 * Rebuild the version of the row in an update difference record from the
 * version that replaced it.  See BTreeUpdateDiffUndoStackItem.
 */
static void
apply_update_diff(BTreeUpdateDiffUndoStackItem *item,
				  OTuple newTuple, LocationIndex newTupleLen,
				  Pointer dest)
{
	LocationIndex diffLen,
				newPos = 0,
				pos = 0;
	Pointer		ptr,
				end;

	if (unlikely(item->base.header.itemSize <
				 sizeof(BTreeUpdateDiffUndoStackItem) + item->keyLen))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("corrupted undo record: item size %u does not fit a key of %u bytes and a difference",
						(unsigned) item->base.header.itemSize,
						(unsigned) item->keyLen)));
	if (unlikely(item->newTupleLen != newTupleLen))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("corrupted undo record: difference from a tuple of %u bytes applied to a tuple of %u bytes",
						(unsigned) item->newTupleLen,
						(unsigned) newTupleLen)));

	diffLen = item->base.header.itemSize -
		sizeof(BTreeUpdateDiffUndoStackItem) - item->keyLen;
	ptr = (Pointer) item + sizeof(BTreeUpdateDiffUndoStackItem) + item->keyLen;
	end = ptr + diffLen;
	while (ptr < end)
	{
		LocationIndex header[3];

		if (end - ptr < sizeof(header))
			break;
		memcpy(header, ptr, sizeof(header));
		ptr += sizeof(header);
		if (end - ptr < header[2] ||
			(uint32) newPos + header[0] + header[1] > newTupleLen ||
			(uint32) pos + header[0] + header[2] > item->tupleLen)
			break;
		memcpy(dest + pos, newTuple.data + newPos, header[0]);
		pos += header[0];
		newPos += header[0] + header[1];
		memcpy(dest + pos, ptr, header[2]);
		pos += header[2];
		ptr += header[2];
	}

	if (unlikely(ptr != end ||
				 pos + (newTupleLen - newPos) != item->tupleLen))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("corrupted undo record: difference does not rebuild a tuple of %u bytes",
						(unsigned) item->tupleLen)));
	memcpy(dest + pos, newTuple.data + newPos, newTupleLen - newPos);
}

/*
 * Returns the length of the tuple version stored in the update undo record,
 * or zero if the record looks invalid.
 */
static LocationIndex
get_prev_leaf_tuple_size_from_undo(UndoLogType undoType,
								   UndoLocation undoLocation)
{
	BTreeUpdateDiffUndoStackItem item;
	UndoLocation itemLocation;
	LocationIndex tupleSize;

	if (!UNDO_REC_EXISTS(undoType, undoLocation))
		return 0;

	itemLocation = undoLocation - offsetof(BTreeModifyUndoStackItem, tuphdr);
	undo_read(undoType, itemLocation, sizeof(BTreeModifyUndoStackItem),
			  (Pointer) &item.base);

	if (item.base.header.type != UpdateDiffUndoItemType)
	{
		if (item.base.header.itemSize < sizeof(BTreeModifyUndoStackItem))
			return 0;
		tupleSize = item.base.header.itemSize - sizeof(BTreeModifyUndoStackItem);
	}
	else
	{
		if (item.base.header.itemSize < sizeof(BTreeUpdateDiffUndoStackItem))
			return 0;
		undo_read(undoType, itemLocation, sizeof(BTreeUpdateDiffUndoStackItem),
				  (Pointer) &item);
		tupleSize = item.tupleLen;
	}

	return (tupleSize <= O_BTREE_MAX_TUPLE_SIZE) ? tupleSize : 0;
}

/*
 * Step from the version of the row *tuphdr is the header of to the previous
 * one: replace *tuphdr with the header of the previous version and *tuple
 * with its data.
 *
 * *tuple, tupleLen bytes long, must be the version *tuphdr belongs to: an
 * update record may hold only the difference from it.  With sizeAvailable
 * zero, tuple->data is replaced with a palloc'd copy, and the old buffer
 * stays the caller's.  Otherwise the previous version is written over
 * tuple->data, which has room for sizeAvailable bytes.
 */
void
get_prev_leaf_header_and_tuple_from_undo(UndoLogType undoType,
										 BTreeLeafTuphdr *tuphdr,
										 OTuple *tuple,
										 LocationIndex tupleLen,
										 LocationIndex sizeAvailable)
{
	BTreeModifyUndoStackItem item = {0};
	LocationIndex tupleSize;
	UndoLocation undoLocation = tuphdr->undoLocation;

	Assert(UndoLocationIsValid(undoLocation));
	if (!UNDO_REC_EXISTS(undoType, undoLocation))
	{
		UndoLocation catalogRetainUndoLocation;
		TransactionId xmin = InvalidTransactionId;
		TransactionId catalog_xmin;
		UndoLocation retainLocation;

		catalogRetainUndoLocation = get_current_replication_catalog_retain_undo_location();

		ProcArrayGetReplicationSlotXmin(&xmin, &catalog_xmin);

		retainLocation = pg_atomic_read_u64(enable_rewind
											? &get_undo_meta_by_type(undoType)->minRewindRetainLocation
											: &get_undo_meta_by_type(undoType)->minProcRetainLocation);

		elog(PANIC, "undo record does not exist: "
			 "undoLocation = %lu, retainLocation = %lu, "
			 "replicationRetainUndoLocation = %lu, replicationXmin = %u",
			 (unsigned long) undoLocation,
			 (unsigned long) retainLocation,
			 (unsigned long) catalogRetainUndoLocation,
			 xmin);
	}

	undo_read(undoType,
			  tuphdr->undoLocation - offsetof(BTreeModifyUndoStackItem, tuphdr),
			  sizeof(BTreeModifyUndoStackItem),
			  (Pointer) &item);
	Assert(item.header.type == ModifyUndoItemType ||
		   item.header.type == UpdateDiffUndoItemType);
	Assert(item.action == BTreeOperationUpdate);

	*tuphdr = item.tuphdr;

	/* Tuple undo chains only ever move backwards; a cycle means corruption. */
	if (UndoLocationIsValid(tuphdr->undoLocation) &&
		(UndoLocation) tuphdr->undoLocation >= undoLocation)
		elog(PANIC,
			 "corrupted undo chain: location " UINT64_FORMAT " links to non-decreasing location " UINT64_FORMAT,
			 undoLocation, (UndoLocation) tuphdr->undoLocation);

	if (item.header.type == UpdateDiffUndoItemType)
	{
		/* The whole record: header, key and difference */
		union
		{
			BTreeUpdateDiffUndoStackItem item;
			char		data[sizeof(BTreeUpdateDiffUndoStackItem) +
							 O_BTREE_MAX_TUPLE_SIZE];
		}			record;
		BTreeUpdateDiffUndoStackItem *diffItem = &record.item;
		UndoLocation itemLocation;

		if (unlikely(item.header.itemSize < sizeof(BTreeUpdateDiffUndoStackItem) ||
					 item.header.itemSize > sizeof(record)))
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("corrupted undo record: update difference record of %u bytes",
							(unsigned) item.header.itemSize)));

		/* Read only what follows the part already read */
		itemLocation = undoLocation - offsetof(BTreeModifyUndoStackItem, tuphdr);
		memcpy(record.data, &item, sizeof(BTreeModifyUndoStackItem));
		undo_read(undoType, itemLocation + sizeof(BTreeModifyUndoStackItem),
				  item.header.itemSize - sizeof(BTreeModifyUndoStackItem),
				  record.data + sizeof(BTreeModifyUndoStackItem));
		tupleSize = diffItem->tupleLen;
		if (unlikely(tupleSize > O_BTREE_MAX_TUPLE_SIZE))
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("corrupted undo record: tuple size %u exceeds maximum %u",
							(unsigned) tupleSize,
							(unsigned) O_BTREE_MAX_TUPLE_SIZE)));
		if (sizeAvailable != 0 && unlikely(tupleSize > sizeAvailable))
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("corrupted undo record: tuple size %u exceeds available %u",
							(unsigned) tupleSize, (unsigned) sizeAvailable)));

		if (sizeAvailable == 0)
		{
			Pointer		dest = palloc(tupleSize);

			apply_update_diff(diffItem, *tuple, tupleLen, dest);
			tuple->data = dest;
		}
		else
		{
			char		buf[O_BTREE_MAX_TUPLE_SIZE];

			/*
			 * The previous version is written over the one it is rebuilt
			 * from, in the page, where there is no memory to allocate.
			 */
			apply_update_diff(diffItem, *tuple, tupleLen, buf);
			memcpy(tuple->data, buf, tupleSize);
		}
		tuple->formatFlags = tuphdr->formatFlags;
		tuphdr->formatFlags = 0;
		return;
	}

	tuple->formatFlags = tuphdr->formatFlags;
	tupleSize = validate_undo_item_size(item.header.itemSize);
	if (sizeAvailable == 0)
		tuple->data = palloc(tupleSize);
	else if (unlikely(tupleSize > sizeAvailable))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("corrupted undo record: tuple size %u exceeds available %u",
						(unsigned) tupleSize, (unsigned) sizeAvailable)));
	undo_read(undoType,
			  undoLocation + BTreeLeafTuphdrSize,
			  tupleSize,
			  tuple->data);
	tuphdr->formatFlags = 0;
}

static void
update_leaf_header_in_undo(UndoLogType undoType,
						   BTreeLeafTuphdr *tuphdr,
						   UndoLocation location)
{
	Assert(UndoLocationIsValid(location) && UNDO_REC_EXISTS(undoType, location));

	undo_write(undoType,
			   location,
			   sizeof(*tuphdr),
			   (Pointer) tuphdr);
}

/*
 * Like update_leaf_header_in_undo(), but tolerates a concurrently cleaned
 * undo record.  Returns false without writing if the undo is gone.
 */
static bool
update_leaf_header_in_undo_if_exists(UndoLogType undoType,
									 BTreeLeafTuphdr *tuphdr,
									 UndoLocation location)
{
	if (!UndoLocationIsValid(location))
		return false;

	return undo_write_if_exists(undoType,
								location,
								sizeof(*tuphdr),
								(Pointer) tuphdr);
}

#ifdef IS_DEV

#include "access/relation.h"
#include "btree/page_state.h"

PG_FUNCTION_INFO_V1(orioledb_test_corrupt_page_undo);

/*
 * Walk the primary index btree of the given relation, find the first leaf page
 * with a valid page-level undoLocation, and corrupt the key/hikey length field
 * in its undo image header.  Returns the undo image type name on success, NULL
 * if no page-level undo record was found.
 *
 * Test-only; guarded by IS_DEV.
 */
Datum
orioledb_test_corrupt_page_undo(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	Relation	rel;
	OTableDescr *descr;
	OIndexDescr *idx;
	BTreeDescr *desc;
	OInMemoryBlkno blkno;
	UndoLogType undoType;
	const char *type_name = NULL;

	orioledb_check_shmem();

	rel = relation_open(relid, AccessShareLock);
	descr = relation_get_descr(rel);
	if (!descr)
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("relation oid %u is not orioledb", relid)));

	idx = descr->indices[0];
	desc = &idx->desc;
	o_btree_load_shmem(desc);
	undoType = GET_PAGE_LEVEL_UNDO_TYPE(desc->undoType);
	blkno = desc->rootInfo.rootPageBlkno;

	/* Walk from root to a leaf with a valid page-level undo. */
	lock_page(blkno);
	while (true)
	{
		Page		p = O_GET_IN_MEMORY_PAGE(blkno);
		BTreePageHeader *header = (BTreePageHeader *) p;

		if (O_PAGE_IS(p, LEAF))
		{
			if (UndoLocationIsValid(header->undoLocation))
			{
				/*
				 * Split, SplitDiff and MergeDiff all start with {type, uint8
				 * flags, LocationIndex len}, so the peek header already
				 * covers the key-length field for all three.  Corrupt it with
				 * 0xFFFF (~64KB), far past the ~2.7KB OFixedKey stack buffer.
				 */
				UndoPageImageSplitHeader peekHeader;

				undo_read(undoType, header->undoLocation,
						  sizeof(peekHeader), (Pointer) &peekHeader);
				peekHeader.splitKeyLen = 0xFFFF;
				undo_write(undoType, header->undoLocation,
						   sizeof(peekHeader), (Pointer) &peekHeader);
				type_name = "key";
			}
			unlock_page(blkno);
			break;
		}
		else
		{
			/* Descend to leftmost child. */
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

	if (type_name)
		PG_RETURN_TEXT_P(cstring_to_text(type_name));
	PG_RETURN_NULL();
}

PG_FUNCTION_INFO_V1(orioledb_test_corrupt_row_undo);

/*
 * Walk the primary index btree, find the first leaf tuple with a valid
 * tuple-level undoLocation, and corrupt the itemSize field in its
 * BTreeModifyUndoStackItem header.  Returns "tuple" on success, NULL
 * if no tuple-level undo record was found.
 *
 * Test-only; guarded by IS_DEV.
 */
Datum
orioledb_test_corrupt_row_undo(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	Relation	rel;
	OTableDescr *descr;
	OIndexDescr *idx;
	BTreeDescr *desc;
	OInMemoryBlkno blkno;
	UndoLogType undoType;
	bool		found = false;

	orioledb_check_shmem();

	rel = relation_open(relid, AccessShareLock);
	descr = relation_get_descr(rel);
	if (!descr)
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("relation oid %u is not orioledb", relid)));

	idx = descr->indices[0];
	desc = &idx->desc;
	o_btree_load_shmem(desc);
	undoType = desc->undoType;
	blkno = desc->rootInfo.rootPageBlkno;

	/* Walk from root to a leaf. */
	lock_page(blkno);
	while (true)
	{
		Page		p = O_GET_IN_MEMORY_PAGE(blkno);

		if (O_PAGE_IS(p, LEAF))
		{
			BTreePageItemLocator loc;

			BTREE_PAGE_FOREACH_ITEMS(p, &loc)
			{
				BTreeLeafTuphdr *tuphdr = (BTreeLeafTuphdr *)
					BTREE_PAGE_LOCATOR_GET_ITEM(p, &loc);

				if (UndoLocationIsValid(tuphdr->undoLocation) &&
					UNDO_REC_EXISTS(undoType, tuphdr->undoLocation))
				{
					BTreeModifyUndoStackItem item;
					UndoLocation itemLoc;

					itemLoc = tuphdr->undoLocation -
						offsetof(BTreeModifyUndoStackItem, tuphdr);
					undo_read(undoType, itemLoc,
							  sizeof(item), (Pointer) &item);
					item.header.itemSize = 0xFFFF;
					undo_write(undoType, itemLoc,
							   sizeof(item), (Pointer) &item);
					found = true;
					break;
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

	if (found)
		PG_RETURN_TEXT_P(cstring_to_text("tuple"));
	PG_RETURN_NULL();
}

#endif							/* IS_DEV */
