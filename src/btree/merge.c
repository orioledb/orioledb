/*-------------------------------------------------------------------------
 *
 * merge.c
 *		Routines for implementation of B-tree pages merge.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/btree/merge.c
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
#include "checkpoint/checkpoint.h"
#include "utils/page_pool.h"
#include "utils/stopevent.h"
#include "transam/undo.h"

#include "funcapi.h"
#include "miscadmin.h"

/*
 * If the ratio of free to total space on a leaf page is greater than the value
 * then we will try to merge the node page.
 */
#define O_MERGE_LEAF_FREE_RATIO (0.7)
/*
 * If the ratio of free to total space on a node page is greater than the value
 * then we will try to merge the node page.
 */
#define O_MERGE_NODE_FREE_RATIO (0.7)

/*
 * This backend's merge attempts and why they ended as they did.  Read by
 * orioledb_merge_stats() in tests.
 */
typedef struct
{
	int64		attempts;
	int64		merged;
	int64		noUndo;			/* no room in the page-level undo log */
	int64		noRoom;			/* the siblings could not take the page */
	int64		other;			/* locks, IO, a split or a checkpoint */
	int64		skippedHint;	/* declined by the page's merge hint */
	int64		skippedUndo;	/* declined, as the undo log still has no room */
} OMergeStats;

static OMergeStats mergeStats;

static bool can_be_merged(BTreeDescr *desc, Page left, Page right,
						  CommitSeqNo csn);
static void merge_pages(BTreeDescr *desc, OInMemoryBlkno left_blkno,
						Page right, CommitSeqNo csn);

static Jsonb *
prepare_merge_before_free_extent_params(BTreeDescr *desc, int level, uint32 checkpoint_num, bool extent)
{
	JsonbParseState *state = NULL;
	Jsonb	   *res;
	MemoryContext mctx = MemoryContextSwitchTo(stopevents_cxt);

	pushJsonbValue(&state, WJB_BEGIN_OBJECT, NULL);
	btree_desc_stopevent_params_internal(desc, &state);
	jsonb_push_int8_key(&state, "level", level);
	jsonb_push_int8_key(&state, "checkpointNum", checkpoint_num);
	jsonb_push_bool_key(&state, "hadExtent", extent);
	res = JsonbValueToJsonb(pushJsonbValue(&state, WJB_END_OBJECT, NULL));
	MemoryContextSwitchTo(mctx);

	return res;
}

/*
 * Try to merge right page to the left page.  Returns true iff succeed.
 *
 * On success, all pages are unlocked.  On failure, all locks are held.
 */
bool
btree_try_merge_pages(BTreeDescr *desc,
					  OInMemoryBlkno parent_blkno, OFixedKey *parent_hikey,
					  bool *merge_parent,
					  OInMemoryBlkno left_blkno,
					  BTreePageItemLocator *right_loc,
					  OInMemoryBlkno right_blkno,
					  bool checkpoint)
{
	Page		parent = O_GET_IN_MEMORY_PAGE(parent_blkno),
				left = O_GET_IN_MEMORY_PAGE(left_blkno),
				right = O_GET_IN_MEMORY_PAGE(right_blkno);
	OrioleDBPageDesc *right_desc;
	BTreePageHeader *left_header = (BTreePageHeader *) left;
	FileExtent	right_extent;
	CommitSeqNo csn;
	CommitSeqNo headerCsn;
	UndoLocation undo_loc;
	uint32		checkpoint_number;
	bool		copy_blkno;
	bool		needsUndo;
	bool		extent;
	int			level = PAGE_GET_LEVEL(right);

	if (level >= ORIOLEDB_MAX_DEPTH)
		return false;

	if (RightLinkIsValid(BTREE_PAGE_GET_RIGHTLINK(right)))
	{
		/* concurrent split in progress */
		return false;
	}

	if (!get_checkpoint_number(desc, right_blkno,
							   &checkpoint_number, &copy_blkno))
	{
		/*
		 * page is concurrent to in progress checkpoint and can not be merged
		 */
		return false;
	}

	needsUndo = O_PAGE_IS(left, LEAF) && desc->undoType != UndoLogNone;
	if (needsUndo && OXidIsValid(desc->createOxid) &&
		!XACT_INFO_IS_FINISHED(desc->createOxid))
		needsUndo = false;

	if (needsUndo)
		csn = pg_atomic_fetch_add_u64(&TRANSAM_VARIABLES->nextCommitSeqNo, 1);
	else
		csn = COMMITSEQNO_INPROGRESS;

	if (!can_be_merged(desc, left, right, csn))
	{
		return false;
	}

	/* all checks are done, errors do not expected after this line */
	START_CRIT_SECTION();

	/* deletes downlink to right page from the parent node */
	page_block_reads(parent_blkno);

	page_locator_delete_item(parent, right_loc);
	if (checkpoint)
	{
		bool		concurrent = IS_DIRTY_CONCURRENT(parent_blkno);

		/* The checkpointer has not passed these pages; its image is right */
		MARK_DIRTY_EXTENDED(desc, parent_blkno, true);
		if (!concurrent)
			CLEAN_DIRTY_CONCURRENT(parent_blkno);
	}
	else
		MARK_DIRTY_EXTENDED(desc, parent_blkno, false);

	/* unlocks the parent page */
	if (*merge_parent && is_page_too_sparse(desc, parent))
	{
		/*
		 * We can try to merge the parent page in the loop.  No undo is
		 * required for non-leaf pages.
		 */
		if (!O_PAGE_IS(parent, RIGHTMOST))
			copy_fixed_hikey(desc, parent_hikey, parent);
		else
			O_TUPLE_SET_NULL(parent_hikey->tuple);
		unlock_page(parent_blkno);
	}
	else
	{
		/* no need to merge parent page */
		unlock_page(parent_blkno);
		parent_blkno = OInvalidInMemoryBlkno;
		*merge_parent = false;
	}

	/*
	 * Make a page-level undo item if needed.
	 *
	 * Like a no-drop split, a no-drop merge is invisible to readers: it only
	 * moves the right page's tuples onto the left page without removing any.
	 * The only reason to keep a page-level image is then to reconstruct the
	 * pre-merge pages for a reader whose snapshot predates the merge; when
	 * neither page's own undo location is still retained (or both are
	 * invalid), no such reader exists.  In that case we write no image at all
	 * and freeze the merged page with an invalid undo location: every reader
	 * reads it live and per-tuple MVCC handles visibility (see
	 * o_btree_insert_split()).
	 *
	 * If the merge physically drops a tuple, we must keep an image:
	 * droppability is xid-based (deleting xid < runXmin), so an active
	 * snapshot whose csn precedes the delete's commit still needs the tuple,
	 * and only the image preserves it.  A concurrent sequential scan is the
	 * other exception, as for a split.
	 */
	headerCsn = csn;
	if (needsUndo)
	{
		UndoMeta   *undoMeta = get_undo_meta_by_type(GET_PAGE_LEVEL_UNDO_TYPE(desc->undoType));
		UndoLocation retainLoc = pg_atomic_read_u64(enable_rewind ?
													&undoMeta->minRewindRetainLocation :
													&undoMeta->minProcRetainLocation);
		BTreePageHeader *right_header = (BTreePageHeader *) right;
		bool		noRetainedReader =
			(!UndoLocationIsValid(left_header->undoLocation) ||
			 left_header->undoLocation < retainLoc) &&
			(!UndoLocationIsValid(right_header->undoLocation) ||
			 right_header->undoLocation < retainLoc);

		if (noRetainedReader &&
			!page_op_drops_tuple(desc, left, csn) &&
			!page_op_drops_tuple(desc, right, csn) &&
			meta_page_get_num_seq_scans(desc->rootInfo.metaPageBlkno) == 0)
		{
			undo_loc = InvalidUndoLocation;
			headerCsn = COMMITSEQNO_FROZEN;
		}
		else
		{
			undo_loc = make_merge_undo_image(desc, left, right, csn);
			Assert(UndoLocationIsValid(undo_loc));

			/*
			 * Memory barrier between making undo image and setting the undo
			 * location.
			 */
			pg_write_barrier();
		}
	}
	else
	{
		undo_loc = InvalidUndoLocation;
	}

	/*
	 * Merge the pages and remove rightlink to the right page.
	 *
	 * It contains the required memory barrier between making undo image and
	 * setting the undo location.
	 */
	merge_pages(desc, left_blkno, right, csn);
	btree_page_update_max_key_len(desc, left);
	MARK_DIRTY_EXTENDED(desc, left_blkno, checkpoint);

	/* the right page can not be found in B-Tree after this line */

	left_header->undoLocation = undo_loc;

	/*
	 * Memory barrier between write undo location and csn.  See comment in the
	 * o_btree_read_page() for details.
	 */
	pg_write_barrier();
	left_header->csn = headerCsn;

	Assert(checkpoint_state->stack[level].hikeyBlkno != left_blkno);
	if (checkpoint_state->stack[level].hikeyBlkno == right_blkno)
		checkpoint_state->stack[level].hikeyBlkno = left_blkno;

	right_desc = O_GET_IN_MEMORY_PAGEDESC(right_blkno);
	right_extent = right_desc->fileExtent;
	extent = FileExtentIsValid(right_extent);

	CLEAN_DIRTY(desc->ppool, right_blkno);

	/*
	 * Block reads on the right page before retiring it.  Throughout the merge
	 * the right page is only locked, never read-blocked, so its unlock inside
	 * ppool_free_page() would otherwise not bump the page-state change count
	 * (unlock_page() bumps it only when reads were blocked).  Without that
	 * bump, a concurrent lock-free reader that already holds an in-memory
	 * downlink to the right page can't tell from the state bits that the page
	 * is gone, and has to rely solely on pageChangeCount.  Setting NO_READ
	 * here makes the change count advance as well -- symmetric with how the
	 * parent and left pages are handled.
	 */
	page_block_reads(right_blkno);
	O_PAGE_CHANGE_COUNT_INC(right);

	ppool_free_page(desc->ppool, right_blkno, true);

	if (O_PAGE_IS(left, LEAF))
	{
		BTreeMetaPage *meta_page = BTREE_GET_META(desc);
		uint32		prevLeafPagesNum PG_USED_FOR_ASSERTS_ONLY;
		bool		account_merge = copy_blkno &&
			(desc->storageType == BTreeStoragePersistence ||
			 desc->storageType == BTreeStorageUnlogged);

		/*
		 * Undo the live count decrement for a merge behind the walk. A split
		 * behind the walk already subtracted its new leaf, so a subsequent
		 * merge of that leaf cancels the split's adjustment. Keep the
		 * adjustment and decrement together against the header read.
		 */
		if (account_merge)
		{
			LWLockAcquire(&meta_page->copyBlknoLock, LW_SHARED);
			if (checkpoint_number == checkpoint_state->lastCheckpointNumber + 2 &&
				checkpoint_state->treeType == desc->type &&
				checkpoint_state->datoid == desc->oids.datoid &&
				checkpoint_state->tablespace == desc->oids.spcoid &&
				checkpoint_state->relnode == desc->oids.relnode &&
				(checkpoint_state->curKeyType == CurKeyValue ||
				 checkpoint_state->curKeyType == CurKeyGreatest))
				pg_atomic_fetch_add_u32(&meta_page->checkpointLeafPagesDelta, 1);
		}

		/*
		 * This is the only place leafPagesNum is decremented, and it is
		 * unsigned: one decrement more than the splits that incremented it
		 * wraps the count to ~4.29e9 pages, which the relation-size functions
		 * report as tens of terabytes.  The count is also checkpointed into
		 * the tree's .map header, so a wrapped value survives restart and
		 * only goes away on REINDEX -- by which point nothing points at the
		 * merge that caused it.  Catch the imbalance here instead.
		 */
		prevLeafPagesNum =
			pg_atomic_fetch_sub_u32(&meta_page->leafPagesNum, 1);
		Assert(prevLeafPagesNum > 0);

		if (account_merge)
			LWLockRelease(&meta_page->copyBlknoLock);
	}

	END_CRIT_SECTION();

	if (STOPEVENTS_ENABLED())
	{
		Jsonb	   *params;

		params = prepare_merge_before_free_extent_params(desc, level, checkpoint_number, extent);
		STOPEVENT(STOPEVENT_MERGE_BEFORE_FREE_EXTENT, params);
	}

	if (FileExtentIsValid(right_extent))
	{
		free_extent_for_checkpoint(desc, &right_extent,
								   checkpoint_number);
	}

	unlock_page(left_blkno);

	return true;
}

/*
 * can_be_merged() refuses while the target holds more than its sibling can
 * take: free(sibling) + vacated(sibling) + vacated(target) < data(target).
 * So, ignoring the target's own vacated bytes, a merge with this sibling
 * cannot succeed before the target's occupied space drops to the sibling's
 * free plus vacated space.  Track the largest such bound over the siblings
 * tried.
 */
static inline void
merge_note_sibling_capacity(Page sibling, LocationIndex *bound, bool *known)
{
	int			capacity;

	if (!*known)
		return;

	/* Only leaf pages keep a vacated-bytes counter. */
	if (!O_PAGE_IS(sibling, LEAF))
	{
		*known = false;
		return;
	}

	capacity = (int) BTREE_PAGE_FREE_SPACE(sibling) +
		(int) PAGE_GET_N_VACATED(sibling);
	capacity = Min(capacity, ORIOLEDB_BLCKSZ);

	*bound = Max(*bound, (LocationIndex) capacity);
}

/*
 * Space a leaf's tuples take, not counting what compaction would reclaim.
 */
static inline int
page_occupied_space(Page p)
{
	int			occupied;

	occupied = ORIOLEDB_BLCKSZ - (int) BTREE_PAGE_FREE_SPACE(p) -
		(int) PAGE_GET_N_VACATED(p);
	return Max(occupied, 0);
}

/*
 * A sparse leaf that failed to merge stays sparse while rows keep leaving it,
 * and each of them would try again: a rollback deleting rows one by one from
 * the page it inserted them into is the worst case.  So a leaf whose merge
 * failed for lack of room in its siblings remembers, in its header, the
 * occupied space at or below which a retry may succeed, and
 * is_page_worth_merging() declines the page until then.
 *
 * The siblings may get emptier later, which this hint cannot see.  The
 * eviction walk ignores the hint, so a stale hint delays such a merge rather
 * than preventing it.  The hint is dropped when the page is split, merged
 * into or read back from disk.
 *
 * field1 holds the bound in MAXIMUM_ALIGNOF units, plus one; zero means no
 * hint.  It is written under the page lock: it shares a word with the flags
 * and the vacated bytes counter.
 */
static void
btree_page_set_merge_hint(Page p, LocationIndex siblingCapacity)
{
	Assert(O_PAGE_IS(p, LEAF));

	PAGE_SET_MERGE_HINT(p, siblingCapacity / MAXIMUM_ALIGNOF + 1);
}

void
btree_merge_count_skip_undo(void)
{
	mergeStats.skippedUndo++;
}

void
btree_page_clear_merge_hint(Page p)
{
	if (O_PAGE_IS(p, LEAF))
		PAGE_SET_MERGE_HINT(p, 0);
}

/*
 * Returns true if page is successfully merged to the left or to the right.
 */
bool
btree_try_merge_and_unlock(BTreeDescr *desc, OInMemoryBlkno blkno,
						   bool nested, bool wait_io)
{
	return btree_try_merge_and_unlock_extended(desc, blkno, nested, wait_io,
											   NULL);
}

/*
 * Likewise btree_try_merge_and_unlock(), but also report whether the merge
 * was refused for lack of page-level undo space.
 */
bool
btree_try_merge_and_unlock_extended(BTreeDescr *desc, OInMemoryBlkno blkno,
									bool nested, bool wait_io,
									bool *undoSpaceLacking)
{
	BTreePageItemLocator target_loc,
				left_loc,
				right_loc;
	Page		target = O_GET_IN_MEMORY_PAGE(blkno),
				parent,
				right,
				left;
	OFixedKey	key;
	int			level;
	OBTreeFindPageContext find_context;
	OFindPageResult findResult;
	OInMemoryBlkno parent_blkno,
				target_blkno = OInvalidInMemoryBlkno,
				right_blkno,
				left_blkno;
	uint32		parent_change_count;
	bool		success = false;
	bool		needsUndo = desc->undoType != UndoLogNone;
	LocationIndex mergeBound = 0;
	bool		boundKnown = false;
	bool		refusedForRoom = false;

	mergeStats.attempts++;
	if (undoSpaceLacking)
		*undoSpaceLacking = false;

	/*
	 * Reserve the required undo size.  We are holding the page lock, so we
	 * can only do this with 'wait == false'.
	 */
	if (needsUndo && !reserve_undo_size_extended(GET_PAGE_LEVEL_UNDO_TYPE(desc->undoType),
												 2 * O_MERGE_UNDO_IMAGE_SIZE,
												 false))
	{
		/* unable to reserve undo location, no opportunity to resume */
		mergeStats.noUndo++;
		if (undoSpaceLacking)
			*undoSpaceLacking = true;
		unlock_page(blkno);
		Assert(!have_locked_pages());
		return false;
	}

	/* Step 1: get all the information from the parent page */
	level = PAGE_GET_LEVEL(target);

	if (level >= ORIOLEDB_MAX_DEPTH)
	{
		mergeStats.other++;
		unlock_page(blkno);
		if (needsUndo)
			release_undo_size(GET_PAGE_LEVEL_UNDO_TYPE(desc->undoType));
		Assert(!have_locked_pages());
		return false;
	}

	Assert(page_is_locked(blkno) || O_PAGE_IS_LOCAL(blkno));
	Assert(desc->rootInfo.rootPageBlkno != blkno);
	Assert(is_page_too_sparse(desc, target));
	Assert(!O_PAGE_IS(target, LEFTMOST) || !O_PAGE_IS(target, RIGHTMOST));
	Assert(!RightLinkIsValid(BTREE_PAGE_GET_RIGHTLINK(target)));

	page_block_reads(blkno);

	/* copy hikey of current page */
	if (!O_PAGE_IS(target, RIGHTMOST))
		copy_fixed_hikey(desc, &key, target);
	else
		O_TUPLE_SET_NULL(key.tuple);

	/* unlock current page */
	unlock_page(blkno);

	/*
	 * No page of this tree is locked here, so a concurrent drop can run
	 * o_btree_cleanup_pages() -> free_meta_page() to completion.  Tests park
	 * here to hold that window open.
	 */
	if (STOPEVENTS_ENABLED())
	{
		Jsonb	   *params;
		JsonbParseState *state = NULL;

		pushJsonbValue(&state, WJB_BEGIN_OBJECT, NULL);
		jsonb_push_int8_key(&state, "relnode", desc->oids.relnode);
		jsonb_push_int8_key(&state, "level", level);
		params = JsonbValueToJsonb(pushJsonbValue(&state, WJB_END_OBJECT, NULL));

		STOPEVENT(STOPEVENT_MERGE_AFTER_TARGET_UNLOCK, params);
	}

	/*
	 * Step 2: refind the parent.  We did release the target lock first: locks
	 * shouldn't go bottom-up.
	 */
	init_page_find_context(&find_context, desc,
						   COMMITSEQNO_INPROGRESS,
						   BTREE_PAGE_FIND_MODIFY |
						   BTREE_PAGE_FIND_NO_FIX_SPLIT |
						   BTREE_PAGE_FIND_TRY_LOCK |
						   BTREE_PAGE_FIND_DOWNLINK_LOCATION);

	/* get a full find context for parent page and lock it */
	if (!O_TUPLE_IS_NULL(key.tuple))
		findResult = find_page(&find_context, &key.tuple, BTreeKeyPageHiKey, level + 1);
	else
		findResult = find_page(&find_context, NULL, BTreeKeyRightmost, level + 1);

	/*
	 * The target was unlocked above, so the tree may have been dropped in the
	 * meantime and the descent has nothing to walk.  Abandon the merge: no
	 * page is locked and nothing has been modified yet.
	 */
	if (findResult != OFindPageResultSuccess)
	{
		mergeStats.other++;
		if (needsUndo)
			release_undo_size(GET_PAGE_LEVEL_UNDO_TYPE(desc->undoType));
		return false;
	}
	parent_blkno = find_context.items[find_context.index].blkno;
	parent_change_count = find_context.items[find_context.index].pageChangeCount;

	while (true)
	{
		BTreeNonLeafTuphdr *target_tuph,
				   *right_tuph,
				   *left_tuph;
		bool		merge_parent,
					merged = false;

		boundKnown = false;

		if (!page_is_locked(parent_blkno))
		{
			OFindPageResult result;

			/* refind parent page if needed */
			if (!O_TUPLE_IS_NULL(key.tuple))
				result = refind_page(&find_context, &key.tuple,
									 BTreeKeyPageHiKey, level + 1,
									 parent_blkno, parent_change_count);
			else
				result = refind_page(&find_context, NULL, BTreeKeyRightmost,
									 level + 1,
									 parent_blkno, parent_change_count);
			if (result != OFindPageResultSuccess)
				break;
		}

		/* Step 3: do all the checks with parent and target */
		parent_change_count = find_context.items[find_context.index].pageChangeCount;
		parent_blkno = find_context.items[find_context.index].blkno;
		Assert(page_is_locked(parent_blkno) || O_PAGE_IS_LOCAL(parent_blkno));
		parent = O_GET_IN_MEMORY_PAGE(parent_blkno);

		target_loc = find_context.items[find_context.index].locator;
		target_tuph = (BTreeNonLeafTuphdr *) BTREE_PAGE_LOCATOR_GET_ITEM(parent, &target_loc);

		if (!DOWNLINK_IS_IN_MEMORY(target_tuph->downlink))
		{
			/*
			 * Page with O_BTREE_FLAG_UNDER_MERGE can not be evicted. But it
			 * can be split or merged and evicted.
			 */
			unlock_page(parent_blkno);
			break;
		}

		target_blkno = DOWNLINK_GET_IN_MEMORY_BLKNO(target_tuph->downlink);

		/* all ok, lock target page */
		lock_page(target_blkno);
		target = O_GET_IN_MEMORY_PAGE(target_blkno);
		Assert((level == 0) == O_PAGE_IS(target, LEAF));

		if (BTREE_PAGE_ITEMS_COUNT(parent) == 1 ||
			RightLinkIsValid(BTREE_PAGE_GET_RIGHTLINK(target)))
		{
			/*
			 * The target page is a single child of parent node or concurrent
			 * split in progress.
			 */
			unlock_page(parent_blkno);
			unlock_page(target_blkno);
			break;
		}

		if (page_is_under_checkpoint(desc, parent_blkno, true)
			|| (level > 0 && page_is_under_checkpoint(desc, target_blkno, true)))
		{
			/* pages merge is concurrent to in progress checkpoint */
			unlock_page(parent_blkno);
			unlock_page(target_blkno);
			break;
		}

		merge_parent = (nested && find_context.index > 0);

		/* Only a leaf gets a merge hint, see btree_page_set_merge_hint() */
		boundKnown = (level == 0);
		mergeBound = 0;

		/*
		 * Step 4: try to merge to the right.  On success, all page lock are
		 * released.  On failure, target and parent page locks are held.
		 */
		if (BTREE_PAGE_LOCATOR_GET_OFFSET(parent, &target_loc) + 1 <
			BTREE_PAGE_ITEMS_COUNT(parent))
		{
			right_loc = target_loc;
			BTREE_PAGE_LOCATOR_NEXT(parent, &right_loc);
			right_tuph = (BTreeNonLeafTuphdr *) BTREE_PAGE_LOCATOR_GET_ITEM(parent, &right_loc);
			if (DOWNLINK_IS_IN_IO(right_tuph->downlink) && wait_io)
			{
				/* Wait till IO completion and retry */
				uint32		io_num = DOWNLINK_GET_IO_LOCKNUM(right_tuph->downlink);

				unlock_page(parent_blkno);
				unlock_page(target_blkno);
				target_blkno = OInvalidInMemoryBlkno;
				wait_for_io_completion(io_num);
				continue;
			}
			else if (DOWNLINK_IS_IN_MEMORY(right_tuph->downlink))
			{
				int			io_num;

				Assert(DOWNLINK_IS_IN_MEMORY(right_tuph->downlink));
				right_blkno = DOWNLINK_GET_IN_MEMORY_BLKNO(right_tuph->downlink);
				lock_page(right_blkno);
				right = O_GET_IN_MEMORY_PAGE(right_blkno);

				io_num = O_GET_IN_MEMORY_PAGEDESC(right_blkno)->ionum;
				if (io_num >= 0 && wait_io)
				{
					unlock_page(parent_blkno);
					unlock_page(target_blkno);
					unlock_page(right_blkno);
					target_blkno = OInvalidInMemoryBlkno;
					wait_for_io_completion(io_num);
					continue;
				}

				if (!O_PAGE_IS(right, PRE_CLEANUP) &&
					!RightLinkIsValid(BTREE_PAGE_GET_RIGHTLINK(right)) &&
					!page_is_under_checkpoint(desc, right_blkno, true) &&
					io_num < 0)
				{
					merged = btree_try_merge_pages(desc, parent_blkno, &key,
												   &merge_parent, target_blkno,
												   &right_loc, right_blkno,
												   false);
					if (!merged)
					{
						merge_note_sibling_capacity(right, &mergeBound, &boundKnown);
						unlock_page(right_blkno);
					}
				}
				else
				{
					merged = false;
					boundKnown = false;
					unlock_page(right_blkno);
				}
			}
			else
			{
				/* Downlink is on disk or in IO we chose not to wait for.  */
				boundKnown = false;
			}
		}

		/*
		 * Step 5: try to merge to the left.  On success, all page lock are
		 * released.  On failure, target and parent page locks are held.
		 */
		if (!merged && BTREE_PAGE_LOCATOR_GET_OFFSET(parent, &target_loc) > 0)
		{
			left_loc = target_loc;
			BTREE_PAGE_LOCATOR_PREV(parent, &left_loc);
			left_tuph = (BTreeNonLeafTuphdr *) BTREE_PAGE_LOCATOR_GET_ITEM(parent, &left_loc);
			if (DOWNLINK_IS_IN_IO(left_tuph->downlink) && wait_io)
			{
				/* Wait till IO completion and retry */
				uint32		io_num = DOWNLINK_GET_IO_LOCKNUM(left_tuph->downlink);

				unlock_page(parent_blkno);
				unlock_page(target_blkno);
				target_blkno = OInvalidInMemoryBlkno;
				wait_for_io_completion(io_num);
				continue;
			}
			else if (DOWNLINK_IS_IN_MEMORY(left_tuph->downlink))
			{
				int			io_num;

				Assert(DOWNLINK_IS_IN_MEMORY(left_tuph->downlink));
				left_blkno = DOWNLINK_GET_IN_MEMORY_BLKNO(left_tuph->downlink);

				/*
				 * Lock order right => left is dangerous for deadlocks.  So,
				 * we don't wait here, but just optimistically try to lock.
				 * Other lock waiters would need some time to wake-up and grab
				 * the lock.  So, give up and give them a chance.
				 */
				if (!try_lock_page(left_blkno))
				{
					boundKnown = false;
					unlock_page(parent_blkno);
					unlock_page(target_blkno);
					target_blkno = OInvalidInMemoryBlkno;
					break;
				}
				left = O_GET_IN_MEMORY_PAGE(left_blkno);

				io_num = O_GET_IN_MEMORY_PAGEDESC(target_blkno)->ionum;
				if (io_num >= 0 && wait_io)
				{
					unlock_page(parent_blkno);
					unlock_page(left_blkno);
					unlock_page(target_blkno);
					target_blkno = OInvalidInMemoryBlkno;
					wait_for_io_completion(io_num);
					continue;
				}

				if (!O_PAGE_IS(left, PRE_CLEANUP) &&
					!RightLinkIsValid(BTREE_PAGE_GET_RIGHTLINK(left)) &&
					!page_is_under_checkpoint(desc, left_blkno, true) &&
					io_num < 0)
				{
					merged = btree_try_merge_pages(desc, parent_blkno,
												   &key, &merge_parent,
												   left_blkno,
												   &target_loc, target_blkno,
												   false);
					if (!merged)
					{
						merge_note_sibling_capacity(left, &mergeBound, &boundKnown);
						unlock_page(left_blkno);
					}
				}
				else
				{
					merged = false;
					boundKnown = false;
					unlock_page(left_blkno);
				}
			}
			else
			{
				/* Downlink is on disk or in IO we chose not to wait for.  */
				boundKnown = false;
			}
		}

		if (!merged)
		{
			/* The siblings refused the merge: remember that */
			if (boundKnown)
			{
				btree_page_set_merge_hint(target, mergeBound);
				refusedForRoom = true;
			}
			unlock_page(parent_blkno);
			unlock_page(target_blkno);
			break;
		}
		else
		{
			success = true;
		}

		if (merge_parent)
		{
			blkno = parent_blkno;
			find_context.index--;
			parent_blkno = find_context.items[find_context.index].blkno;
			parent_change_count = find_context.items[find_context.index].pageChangeCount;
			level++;
		}
		else
		{
			break;
		}
		/* else we will try to merge the parent page in the loop */
	}

	if (needsUndo)
		release_undo_size(GET_PAGE_LEVEL_UNDO_TYPE(desc->undoType));

	if (success)
		mergeStats.merged++;
	else if (refusedForRoom)
		mergeStats.noRoom++;
	else
		mergeStats.other++;

	Assert(!have_locked_pages());
	return success;
}

/*
 * Checks is pages can be merged.
 */
static bool
can_be_merged(BTreeDescr *desc, Page left, Page right, CommitSeqNo csn)
{
	LocationIndex space_free,
				space_needed;
	bool		is_leaf = O_PAGE_IS(left, LEAF);

	Assert(O_PAGE_IS(left, LEAF) == O_PAGE_IS(right, LEAF));
	Assert(!O_PAGE_IS(left, RIGHTMOST));

	space_free = BTREE_PAGE_FREE_SPACE(left);
	space_needed = ORIOLEDB_BLCKSZ - BTREE_PAGE_FREE_SPACE(right);

	/* we can not compact a node */
	if (!is_leaf)
		return space_free >= space_needed;

	/* no need to compact page */
	if (space_free >= space_needed)
		return true;

	/* we can merge pages after the pages compaction */
	if (space_free + PAGE_GET_N_VACATED(left) +
		PAGE_GET_N_VACATED(right) < space_needed)
		return false;

	if (space_free + page_get_vacated_space(desc, left, csn) +
		page_get_vacated_space(desc, right, csn) >= space_needed)
		return true;

	/* we can not merge this pages */
	return false;
}

/*
 * Merges pages and writes result to the left page.
 */
static void
merge_pages(BTreeDescr *desc, OInMemoryBlkno left_blkno,
			Page right, CommitSeqNo csn)
{
	Page		left = O_GET_IN_MEMORY_PAGE(left_blkno);
	BTreePageHeader *left_header = (BTreePageHeader *) left,
			   *right_header = (BTreePageHeader *) right;
	OTuple		leftHikey,
				rightHikey;
	LocationIndex leftHikeySize,
				rightHikeySize;
	BTreePageItemLocator loc;
	BTreePageItem items[BTREE_PAGE_MAX_CHUNK_ITEMS];
	int			i;
	bool		leaf = O_PAGE_IS(left, LEAF);
	bool		first;
	char		newItem[Max(BTreeLeafTuphdrSize, BTreeNonLeafTuphdrSize) + O_BTREE_MAX_TUPLE_SIZE];

	Assert(O_PAGE_IS(left, LEAF) == O_PAGE_IS(right, LEAF));
	Assert(!O_PAGE_IS(left, RIGHTMOST));

	leftHikeySize = BTREE_PAGE_GET_HIKEY_SIZE(left);
	BTREE_PAGE_GET_HIKEY(leftHikey, left);
	if (O_PAGE_IS(right, RIGHTMOST))
	{
		rightHikeySize = 0;
		O_TUPLE_SET_NULL(rightHikey);
	}
	else
	{
		rightHikeySize = BTREE_PAGE_GET_HIKEY_SIZE(right);
		BTREE_PAGE_GET_HIKEY(rightHikey, right);
	}

	i = 0;
	if (leaf)
	{
		BTREE_PAGE_FOREACH_ITEMS(left, &loc)
		{
			BTreeLeafTuphdr *tupHdr;
			OTuple		tup;
			bool		finished;

			BTREE_PAGE_READ_LEAF_ITEM(tupHdr, tup, left, &loc);
			finished = XACT_INFO_FINISHED_FOR_EVERYBODY(tupHdr->xactInfo);
			if (finished && tupHdr->deleted)
			{
				if (COMMITSEQNO_IS_INPROGRESS(csn) || XACT_INFO_MAP_CSN(tupHdr->xactInfo) < csn)
					continue;
			}

			items[i].data = (Pointer) tupHdr;
			items[i].flags = tup.formatFlags;
			items[i].size = finished ? (BTreeLeafTuphdrSize + MAXALIGN(o_btree_len(desc, tup, OTupleLength))) :
				BTREE_PAGE_GET_ITEM_SIZE(left, &loc);
			i++;
		}
	}
	else
	{
		BTREE_PAGE_FOREACH_ITEMS(left, &loc)
		{
			items[i].data = BTREE_PAGE_LOCATOR_GET_ITEM(left, &loc);
			items[i].flags = BTREE_PAGE_GET_ITEM_FLAGS(left, &loc);
			items[i].size = BTREE_PAGE_GET_ITEM_SIZE(left, &loc);
			i++;
		}
	}

	if (leaf)
	{
		BTREE_PAGE_FOREACH_ITEMS(right, &loc)
		{
			BTreeLeafTuphdr *tupHdr;
			OTuple		tup;
			bool		finished;

			BTREE_PAGE_READ_LEAF_ITEM(tupHdr, tup, right, &loc);
			finished = XACT_INFO_FINISHED_FOR_EVERYBODY(tupHdr->xactInfo);
			if (finished && tupHdr->deleted)
			{
				if (COMMITSEQNO_IS_INPROGRESS(csn) || XACT_INFO_MAP_CSN(tupHdr->xactInfo) < csn)
					continue;
			}

			items[i].data = (Pointer) tupHdr;
			items[i].flags = tup.formatFlags;
			items[i].size = finished ? (BTreeLeafTuphdrSize + MAXALIGN(o_btree_len(desc, tup, OTupleLength))) :
				BTREE_PAGE_GET_ITEM_SIZE(right, &loc);
			i++;
		}
	}
	else
	{
		first = true;
		BTREE_PAGE_FOREACH_ITEMS(right, &loc)
		{
			if (first)
			{
				first = false;
				memcpy(newItem,
					   BTREE_PAGE_LOCATOR_GET_ITEM(right, &loc),
					   BTreeNonLeafTuphdrSize);
				memcpy(&newItem[BTreeNonLeafTuphdrSize],
					   leftHikey.data,
					   leftHikeySize);
				items[i].data = newItem;
				items[i].flags = leftHikey.formatFlags;
				items[i].size = MAXALIGN(BTreeNonLeafTuphdrSize + leftHikeySize);
				i++;
				continue;
			}
			items[i].data = BTREE_PAGE_LOCATOR_GET_ITEM(right, &loc);
			items[i].flags = BTREE_PAGE_GET_ITEM_FLAGS(right, &loc);
			items[i].size = BTREE_PAGE_GET_ITEM_SIZE(right, &loc);
			i++;
		}
	}

	page_block_reads(left_blkno);

	left_header->flags = left_header->flags | right_header->flags;

	btree_page_reorg(desc, left, items, i, rightHikeySize, rightHikey);

	o_btree_page_calculate_statistics(desc, left);
	btree_page_clear_merge_hint(left);

	left_header->rightLink = InvalidRightLink;
	left_header->prevInsertOffset = InvalidOffsetNumber;
}

/*
 * Returns true if page is too sparse and we can try to merge it.
 */
bool
is_page_too_sparse(BTreeDescr *desc, Page p)
{
	LocationIndex space_free;

	/* we can not merge rootPageBlkno page */
	if (O_PAGE_IS(p, RIGHTMOST) && O_PAGE_IS(p, LEFTMOST))
		return false;

	/* page should not be under split */
	if (RightLinkIsValid(BTREE_PAGE_GET_RIGHTLINK(p)))
		return false;

	if (O_PAGE_IS(p, LEAF))
	{
		/* if leaf have no items */
		if (BTREE_PAGE_ITEMS_COUNT(p) == 0)
			return true;

		space_free = BTREE_PAGE_FREE_SPACE(p) + PAGE_GET_N_VACATED(p);
		if (((double) space_free / ORIOLEDB_BLCKSZ) < O_MERGE_LEAF_FREE_RATIO)
			return false;

		space_free = BTREE_PAGE_FREE_SPACE(p) + page_get_vacated_space(desc, p, 0);
		return ((double) space_free / ORIOLEDB_BLCKSZ) >= O_MERGE_LEAF_FREE_RATIO;
	}
	else
	{
		/* if node have only one downlink */
		if (BTREE_PAGE_ITEMS_COUNT(p) == 1)
			return true;

		space_free = BTREE_PAGE_FREE_SPACE(p);
		return ((double) space_free / ORIOLEDB_BLCKSZ) >= O_MERGE_NODE_FREE_RATIO;
	}
}

/*
 * is_page_too_sparse(), unless the page's merge hint says that a merge would
 * fail again.  For the paths that run on every modification of the page; the
 * eviction walk retries regardless.
 */
bool
is_page_worth_merging(BTreeDescr *desc, Page p)
{
	int			hint;

	if (O_PAGE_IS(p, LEAF))
	{
		hint = PAGE_GET_MERGE_HINT(p);
		if (hint != 0 && page_occupied_space(p) > (hint - 1) * MAXIMUM_ALIGNOF)
		{
			mergeStats.skippedHint++;
			return false;
		}
	}

	return is_page_too_sparse(desc, p);
}

PG_FUNCTION_INFO_V1(orioledb_merge_stats);

/*
 * This backend's merge counters.  Test-only; the SQL function exists only
 * in IS_DEV builds.
 */
Datum
orioledb_merge_stats(PG_FUNCTION_ARGS)
{
	TupleDesc	tupdesc;
	Datum		values[7];
	bool		nulls[7] = {0};

	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "return type must be a row type");

	values[0] = Int64GetDatum(mergeStats.attempts);
	values[1] = Int64GetDatum(mergeStats.merged);
	values[2] = Int64GetDatum(mergeStats.noUndo);
	values[3] = Int64GetDatum(mergeStats.noRoom);
	values[4] = Int64GetDatum(mergeStats.other);
	values[5] = Int64GetDatum(mergeStats.skippedHint);
	values[6] = Int64GetDatum(mergeStats.skippedUndo);

	PG_RETURN_DATUM(HeapTupleGetDatum(heap_form_tuple(tupdesc, values, nulls)));
}
