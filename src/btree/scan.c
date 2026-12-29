/*-------------------------------------------------------------------------
 *
 * scan.c
 *		Routines for sequential scan of orioledb B-tree
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/btree/scan.c
 *
 * ALGORITHM
 *
 *		The big picture algorithm of sequential scan is following.
 *		1. Scan all the internal pages with level == 1. The total amount of
 *		   internal pages are expected to be small. So, it should be OK to
 *		   scan them in logical order.
 *		   1.1. Immediately scan children's leaves and return their contents.
 *		   1.2. Edge cases are handled using iterators. They are expected to
 *		   be very rare.
 *		   1.3. Collect on-disk downlinks into an array together with CSN at
 *		   the moment of the corresponding internal page read.
 *		2. Ascending sort array of downlinks providing as sequential access
 *		   pattern as possible.
 *		3. Scan sorted downlink and apply the corresponding CSN.
 *
 * PARALLEL SCAN
 *
 *		The parallel sequential scan is implemented as follows.
 *		1. The scan leader creates a shared DSM array for on-disk downlinks,
 *		   initially sized to TREE_NUM_LEAF_PAGES.
 *		2. Two internal page images (level == 1) are kept in shared memory.
 *		3. Workers are iterating the downlinks of these pages in parallel
 *		   one by one.  On-disk downlinks are written directly to the shared
 *		   DSM array.  If the array is full, it is reallocated under lock.
 *		4. Once the internal page is finished, one worker loads the next page in
 *		   its place.  Other workers continue to process the downlink of the
 *		   remaining page.
 *		5. Once internal page processing is finished, one worker sorts the
 *		   shared on-disk downlinks array under lock.
 *		6. Workers process on-disk downlinks in parallel one by one.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "orioledb.h"

#include "btree/btree.h"
#include "btree/find.h"
#include "btree/io.h"
#include "btree/io_aio.h"
#include "btree/iterator.h"
#include "btree/page_chunks.h"
#include "btree/scan.h"
#include "btree/undo.h"
#include "tableam/descr.h"
#include "tableam/key_range.h"
#include "transam/oxid.h"
#include "tuple/slot.h"
#include "utils/antithesis.h"
#include "utils/page_pool.h"
#include "utils/resowner.h"
#include "utils/sampling.h"
#include "utils/stopevent.h"

#include "catalog/pg_opclass_d.h"
#include "catalog/pg_type_d.h"
#include "miscadmin.h"
#include "utils/wait_event.h"

typedef enum
{
	BTreeSeqScanInMemory,
	BTreeSeqScanDisk,
	BTreeSeqScanFinished
} BTreeSeqScanStatus;

typedef struct
{
	uint64		downlink;
	CommitSeqNo csn;

	/*
	 * True when the downlink's key range is entirely within the scan's
	 * qualification range (pre-computed during collection).  Lets the disk
	 * phase skip per-tuple range checks without re-reading the hikey.
	 */
	bool		fullyInRange;
} BTreeSeqScanDiskDownlink;

#define SEQ_SCAN_SMALL_BATCH 8

struct BTreeSeqScan
{
	BTreeDescr *desc;

	/* the current leaf: leafImgBuf, or a prefetched page the ring holds */
	Pointer		leafImg;
	char		pg_attribute_aligned(sizeof(uint32)) leafImgBuf[ORIOLEDB_BLCKSZ];
	char		histImg[ORIOLEDB_BLCKSZ];

	/*
	 * FETCH-mode partial reads for bitmap scans.  When `fetch` is set (bitmap
	 * callbacks present and non-parallel scan) the in-memory leaf page is
	 * read partially into leafImg: only the chunks actually visited by the
	 * bitmap's key-driven iteration are materialized from the live shared
	 * page via `leafPartial`.  `leafPartialFailed` is raised when a chunk
	 * load detects a concurrent modification; the caller then falls back to
	 * an iterator over the current key range.  Parallel scans keep whole-page
	 * IMAGE reads (they share the page image through DSM, which a partial
	 * image can't back), and pages carrying historical/undo data are fully
	 * materialized (IMAGE).
	 */
	bool		fetch;
	PartialPageState leafPartial;
	bool		leafPartialFailed;

	/*
	 * FETCH-mode partial read of the level-1 internal page.  When `fetch` is
	 * set the internal page is read partially into scan->context.img via
	 * scan->context.partial (find_page FETCH mode): only the hikeys chunk
	 * plus the chunks holding downlinks the bitmap walk actually visits are
	 * materialized.  The bitmap-driven walk skips whole chunks of downlinks
	 * via their chunk hikeys (get_next_downlink ->
	 * internal_skip_to_next_key), exactly mirroring the leaf's
	 * adjust_location_with_next_key(). intPartialFailed is raised when an
	 * on-demand chunk load loses the race with a concurrent page
	 * modification; load_next_internal_page then re-reads the whole page
	 * (IMAGE) and the walk continues on the full image.
	 */
	bool		intPartialFailed;

	/*
	 * High key of the last downlink get_next_downlink() returned (the low
	 * bound of where the walk should resume).  When an on-demand
	 * internal-chunk load fails mid-walk, get_next_downlink() re-reads the
	 * internal page whole (IMAGE) by descending to this key, so
	 * already-returned downlinks are not revisited.  haveIntResumeKey is
	 * false before the first downlink of a scan.
	 */
	bool		haveIntResumeKey;
	OFixedKey	intResumeKey;

	/*
	 * Key of the last leaf tuple emitted from the current partially-read leaf
	 * (valid only while haveLastLeafKey).  When a partial chunk load loses
	 * the race with a concurrent modification after some tuples of the leaf
	 * were already emitted, the fallback iterator must resume strictly after
	 * this key rather than re-read the whole leaf range (which would emit
	 * those tuples a second time).  iterSkipKey asks the iterator to drop a
	 * leading tuple that is <= this key (the resume point is inclusive).
	 */
	bool		haveLastLeafKey;
	OFixedKey	lastLeafKey;
	bool		iterSkipKey;

	bool		initialized;
	bool		checkpointNumberSet;

	/*
	 * Whether this scan still holds the OIndexDescr pin taken below.  Like
	 * every other resource here, the pin has to be released exactly once:
	 * free_btree_seq_scan_internal() runs twice for a scan released from a
	 * ResourceOwner, because that path deliberately leaves the scan on
	 * listOfScans for seq_scans_cleanup() to finish off.
	 */
	bool		descrPinned;
	OSnapshot	oSnapshot;
	OBTreeFindPageContext context;
	OFixedKey	prevHikey;
	BTreeLocationHint hint;

	BTreePageItemLocator intLoc;

	/*
	 * The page offset we started with according to `prevHikey`;
	 */
	OffsetNumber intStartOffset;

	BTreePageItemLocator leafLoc;

	bool		haveHistImg;
	BTreePageItemLocator histLoc;

	BTreeSeqScanStatus status;
	MemoryContext mctx;

	BTreeSeqScanDiskDownlink *diskDownlinks;
	int64		downlinksCount; /* Used only for serial scan */
	int64		downlinkIndex;
	int64		allocatedDownlinks;

	BTreeIterator *iter;
	OTuple		iterEnd;

	/*
	 * Number of the last completed checkpoint when scan was started.  We need
	 * on-disk pages of this checkpoint to be not overridden until scan
	 * finishes.  This means we shouldn't start using free blocks of later
	 * checkpoints before this scan is finished.
	 */
	uint32		checkpointNumber;

	/*
	 * The meta page the registration above was made on, and the change count
	 * it had then.  The tree can be evicted and loaded again underneath a
	 * running scan, which gives desc->rootInfo a different meta page, so the
	 * count has to be given back to the page that took it rather than to
	 * whatever the descriptor names at release time.
	 */
	OInMemoryBlkno registeredMetaPageBlkno;
	uint32		registeredMetaPageChangeCount;

	BTreeMetaPage *metaPageBlkno;
	dlist_node	listNode;

	OFixedKey	nextKey;

	/*
	 * A bitmap scan of a primary index with a single ascending int4, int8 or
	 * tid key column compares keys as integers instead of through
	 * o_idx_cmp().  typedKeyOid is InvalidOid when that doesn't apply.
	 * nextKeyInt is the integer value of nextKey.
	 */
	Oid			typedKeyOid;
	OIndexDescr *typedId;
	int			typedLeafAttnum;
	int64		nextKeyInt;

	/*
	 * A non-parallel bitmap scan finds the next wanted key before it picks
	 * the next downlink, so it knows the first key wanted from that leaf.
	 * pendingKey is the first wanted key at or after the low bound of the
	 * downlink at intLoc, or, with intLoc invalid, of the next internal page.
	 * entryKey is that key for the downlink get_next_downlink() returned
	 * last.  leafEntryKey says nextKey holds it for the leaf just loaded, so
	 * the leaf's walk starts from it without asking the bitmap again.
	 */
	bool		havePendingKey;
	OFixedKey	pendingKey;
	bool		haveEntryKey;
	OFixedKey	entryKey;
	bool		leafEntryKey;

	bool		needSampling;
	BlockSampler sampler;
	BlockNumber samplingNumber;
	BlockNumber samplingNext;

	BTreeSeqScanCallbacks *cb;
	void	   *arg;
	bool		isSingleLeafPage;	/* Scan couldn't read first internal page */
	OFixedKey	keyRangeLow,
				keyRangeHigh;

	/*
	 * Durable copy of the current iterator's start key.
	 * o_btree_iterator_create() stores the start-key pointer (not a copy) for
	 * the iterator's whole lifetime -- iterator_refind_partial_leaf()
	 * dereferences it when a FETCH partial read fails before any tuple is
	 * returned.  The iterator outlives scan_make_iterator()'s stack frame, so
	 * the start key must live in the scan struct, not on that frame.
	 */
	OFixedKey	iterStart;
	bool		firstPageIsLoaded;

	/* Parallel index scan range filter */
	OBTreeKeyRange *scanRange;

	/*
	 * Ordered (key-order) scan.  When set, on-disk downlinks are read inline
	 * during the internal-page walk (in strict key order) instead of being
	 * deferred to a physically-sorted disk phase, so every tuple this scan
	 * emits is in scanDir order.  This lets a parallel scan feed Gather Merge
	 * (each worker's stream is individually sorted) at the cost of losing the
	 * sequential-I/O batching of the unordered path.  scanDir is Forward or
	 * Backward.
	 */
	bool		ordered;
	ScanDirection scanDir;

	/*
	 * Read on-disk leaves through the tree, which loads them into the page
	 * pool, instead of into the private image only.  See
	 * seq_scan_should_cache_leaves().
	 */
	bool		cacheLeaves;
	OBTreeFindPageContext *leafLoadContext; /* for loading those leaves */

	/*
	 * Rows handed out at once by btree_seq_scan_getnext_batch().  A batch
	 * starts small and grows as the scan goes on, so that a scan stopped
	 * after a few rows does not pay for the rest of its leaf.
	 */
	OTuple	   *batch;
	int			batchLimit;
	OTuple		batchSmall[SEQ_SCAN_SMALL_BATCH];
	OTuple		singleRow;
#ifdef USE_ASSERT_CHECKING

	/*
	 * Last tuple emitted, to assert per-worker key monotonicity in ordered
	 * mode.
	 */
	bool		haveOrderedPrev;
	OFixedTuple orderedPrevTuple;
#endif

	/*
	 * Optimization flags for range-filtered scans.  pageFullyInRange is set
	 * when the current page's key range is entirely within scanRange,
	 * allowing per-tuple range checks to be skipped.  enteredRange is set
	 * once the first tuple on the current page passes the low-bound check;
	 * subsequent key-ordered tuples only need the high-bound check.
	 */
	bool		pageFullyInRange;
	bool		enteredRange;

	/* Private parallel worker info in a backend */
	ParallelOScanDesc poscan;
	int			workerNumber;
	dsm_segment *dsmSeg;

	/* Ensures scan cleanup on transaction abort or resource owner release */
	ResourceOwner resowner;

#if PG_VERSION_NUM >= 180000

	/*
	 * Prefetch ring buffer that overlaps async reads of on-disk leaf pages
	 * with their consumption by the scan.  NULL when disabled by GUC.
	 */
	BTreePrefetchRing *prefetchRing;

	/*
	 * Leaves of a cached scan queued to prefetchRing, oldest first, by their
	 * place in the parent image: generation of the image and offset in it.
	 * The parent image is looked ahead from prefetchLoc.
	 */
	struct
	{
		uint32		intPageGen;
		OffsetNumber offset;
		uint64		downlink;
	}		   *leafQueue;
	int			leafQueueHead;
	int			leafQueueLen;
	uint32		prefetchGen;
	BTreePageItemLocator prefetchLoc;
#endif

	/* Incremented whenever a new internal page image is taken */
	uint32		intPageGen;
};

static dlist_head listOfScans = DLIST_STATIC_INIT(listOfScans);

static void release_seq_scan_registration(BTreeSeqScan *scan);
static void scan_make_iterator(BTreeSeqScan *scan, OTuple keyRangeLow, OTuple keyRangeHigh);
static inline void seq_leaf_locator_start(BTreeSeqScan *scan);
static bool get_prev_downlink_parallel(BTreeSeqScan *scan, uint64 *downlink,
									   OFixedKey *keyRangeLow, OFixedKey *keyRangeHigh);
static void seq_scan_init_typed_key(BTreeSeqScan *scan);
static inline int seq_scan_cmp_typed(BTreeSeqScan *scan, OTuple tuple,
									 BTreeKeyType keyType, OTuple key,
									 bool keyIsInt, int64 keyInt);
static inline bool seq_scan_key_int(BTreeSeqScan *scan, OTuple key,
									int64 *keyInt);
static bool seq_scan_int_page_search(BTreeSeqScan *scan, Page p, OTuple key,
									 int64 keyInt, PartialPageState *partial,
									 BTreePageItemLocator *loc);
static void get_next_key(BTreeSeqScan *scan, BTreePageItemLocator *intLoc, OFixedKey *nextKey, Page page);
static void ResourceOwnerRememberBTreeSeqScan(ResourceOwner owner, BTreeSeqScan *scan);
static void ResourceOwnerForgetBTreeSeqScan(ResourceOwner owner, BTreeSeqScan *scan);

/*
 * Resource owner integration for BTreeSeqScan.
 *
 * Previously seq_scans_cleanup() only ran after transaction finish, so seq
 * scans were not released correctly on subtransaction finish, release of
 * prepared statements, etc.  Binding seq scans to ResourceOwner solves this.
 *
 * PG >= 17 uses custom ResourceOwner resources.  PG 16 uses a release
 * callback.
 */
#if PG_VERSION_NUM >= 170000
static void ResOwnerReleaseBTreeSeqScan(Datum res);
static char *ResOwnerPrintBTreeSeqScan(Datum res);

static const ResourceOwnerDesc btree_seq_scan_resowner_desc =
{
	.name = "OrioleDB BTreeSeqScans",
	.release_phase = RESOURCE_RELEASE_BEFORE_LOCKS,
	.release_priority = RELEASE_PRIO_RELCACHE_REFS - 1,
	.ReleaseResource = ResOwnerReleaseBTreeSeqScan,
	.DebugPrint = ResOwnerPrintBTreeSeqScan
};
#endif

BTreeScanShmem *btreeScanShmem;

Size
btree_scan_shmem_needs(void)
{
	return CACHELINEALIGN(sizeof(BTreeScanShmem));
}

void
btree_scan_init_shmem(Pointer ptr, bool found)
{
	btreeScanShmem = (BTreeScanShmem *) ptr;

	if (!found)
	{
		btreeScanShmem->pageLoadTrancheId = LWLockNewTrancheId();
		btreeScanShmem->downlinksPublishTrancheId = LWLockNewTrancheId();
	}

	LWLockRegisterTranche(btreeScanShmem->pageLoadTrancheId,
						  "OBTreeScanPageLoadTrancheId");
	LWLockRegisterTranche(btreeScanShmem->downlinksPublishTrancheId,
						  "OBTreeScanDownlinksPublishTrancheId");
}


/*
 * Materialize the data chunk that `loc` points into for a partially-read leaf
 * image (bitmap FETCH scan).
 *
 * For a whole-page image -- every non-fetch scan, the historical image, and any
 * leaf we fully materialized because it carried undo -- leafPartial.isPartial
 * is false and this is a no-op.  Otherwise it copies the chunk from the live
 * shared page (rechecking the page change count); the chunk boundaries live in
 * the hikeys chunk, which o_btree_try_read_page already loaded, so the
 * locator's item offset is preserved.  A concurrent modification raises
 * scan->leafPartialFailed and returns false, and the caller must abandon the
 * partial image and re-read the current key range through an iterator (the
 * bitmap fetch layer rechecks each tuple, so over-reading the range is safe).
 */
static inline bool
seq_leaf_partial_ensure(BTreeSeqScan *scan, Page p, BTreePageItemLocator *loc)
{
	if (!scan->leafPartial.isPartial || p != scan->leafImg)
		return true;

	if (!partial_load_chunk(&scan->leafPartial, p, loc->chunkOffset, NULL))
	{
		scan->leafPartialFailed = true;
		return false;
	}
	return true;
}

/*
 * Materialize the hikeys chunk of the partially-read internal page (bitmap
 * FETCH scan).  The chunk-descriptor array and the chunk hikeys used to skip
 * downlinks live in it.  No-op for a whole-page image.  Sets
 * scan->intPartialFailed and returns false on a concurrent modification.
 */
static inline bool
seq_int_partial_ensure_hikeys(BTreeSeqScan *scan)
{
	if (!scan->context.partial.isPartial ||
		scan->context.partial.hikeysChunkIsLoaded)
		return true;

	if (!partial_load_hikeys_chunk(&scan->context.partial, scan->context.img))
	{
		scan->intPartialFailed = true;
		return false;
	}
	return true;
}

/*
 * Materialize the data chunk that `loc` points into for the partially-read
 * internal page in scan->context.img.  No-op for a whole-page image (every
 * parallel scan and any page re-read in IMAGE mode after a partial failure).
 * Sets scan->intPartialFailed and returns false on a concurrent modification.
 */
static inline bool
seq_int_partial_ensure(BTreeSeqScan *scan, BTreePageItemLocator *loc)
{
	if (!scan->context.partial.isPartial)
		return true;


	if (!partial_load_chunk(&scan->context.partial, scan->context.img,
							loc->chunkOffset, NULL))
	{
		scan->intPartialFailed = true;
		return false;
	}
	return true;
}

static void
load_first_historical_page(BTreeSeqScan *scan)
{
	BTreePageHeader *header = (BTreePageHeader *) scan->leafImg;
	Pointer		key = NULL;
	BTreeKeyType kind = BTreeKeyNone;
	OFixedKey	lokey,
			   *lokeyPtr = &lokey;
	OFixedKey	hikey;
	UndoLocation imageLoc = InvalidUndoLocation;

	scan->haveHistImg = false;
	if (!COMMITSEQNO_IS_NORMAL(scan->oSnapshot.csn))
		return;

	/* The snapshot sees the live page: nothing to reconstruct */
	if (!(COMMITSEQNO_IS_NORMAL(header->csn) &&
		  header->csn >= scan->oSnapshot.csn))
		return;

	if (!O_PAGE_IS(scan->leafImg, RIGHTMOST))
		copy_fixed_hikey(scan->desc, &hikey, scan->leafImg);
	else
		O_TUPLE_SET_NULL(hikey.tuple);
	O_TUPLE_SET_NULL(lokey.tuple);

	/*
	 * Seed histImg with the live page: differential page-level undo images
	 * (UndoPageImage*Diff) reconstruct the historical page by transforming
	 * the newer page in place, so the chain walk must start from the live
	 * page.
	 */
	memcpy(scan->histImg, scan->leafImg, ORIOLEDB_BLCKSZ);

	while (COMMITSEQNO_IS_NORMAL(header->csn) &&
		   header->csn >= scan->oSnapshot.csn)
	{
		if (!UNDO_REC_EXISTS(GET_PAGE_LEVEL_UNDO_TYPE(scan->desc->undoType),
							 header->undoLocation))
		{
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("snapshot too old")));
		}

		/* Check the link from the previous image, which we follow */
		if (UndoLocationIsValid(imageLoc))
			check_page_undo_link(imageLoc, header->undoLocation);
		imageLoc = header->undoLocation;

		(void) get_page_from_undo(scan->desc, header->undoLocation, key, kind,
								  scan->histImg, NULL, NULL, NULL,
								  lokeyPtr, &hikey.tuple);

		if (!O_PAGE_IS(scan->histImg, RIGHTMOST))
			copy_fixed_hikey(scan->desc, &hikey, scan->histImg);
		else
			O_TUPLE_SET_NULL(hikey.tuple);

		scan->haveHistImg = true;
		header = (BTreePageHeader *) scan->histImg;
		if (!O_TUPLE_IS_NULL(lokey.tuple))
		{
			key = (Pointer) &lokey.tuple;
			kind = BTreeKeyNonLeafKey;
			lokeyPtr = NULL;
		}
	}

	if (!scan->haveHistImg)
		return;

	if (!O_TUPLE_IS_NULL(lokey.tuple))
	{
		(void) btree_page_search(scan->desc, scan->histImg,
								 (Pointer) &lokey.tuple,
								 BTreeKeyNonLeafKey, NULL,
								 &scan->histLoc);
		(void) page_locator_find_real_item(scan->histImg, NULL, &scan->histLoc);
	}
	else
	{
		BTREE_PAGE_LOCATOR_FIRST(scan->histImg, &scan->histLoc);
	}

}

static void
load_next_historical_page(BTreeSeqScan *scan)
{
	BTreePageHeader *header = (BTreePageHeader *) scan->leafImg;
	OFixedKey	prevHikey;
	UndoLocation imageLoc = InvalidUndoLocation;

	copy_fixed_hikey(scan->desc, &prevHikey, scan->histImg);

	/*
	 * Re-seed histImg with the live page before reconstructing the next
	 * historical sub-page.  Differential undo images transform the page in
	 * place, so each reconstruction must restart from the live (merged) page
	 * rather than the previous sub-page left in histImg.  prevHikey above was
	 * captured from that previous sub-page first.
	 */
	memcpy(scan->histImg, scan->leafImg, ORIOLEDB_BLCKSZ);

	while (COMMITSEQNO_IS_NORMAL(header->csn) &&
		   header->csn >= scan->oSnapshot.csn)
	{
		if (!UNDO_REC_EXISTS(GET_PAGE_LEVEL_UNDO_TYPE(scan->desc->undoType),
							 header->undoLocation))
		{
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("snapshot too old")));
		}

		/* Check the link from the previous image, which we follow */
		if (UndoLocationIsValid(imageLoc))
			check_page_undo_link(imageLoc, header->undoLocation);
		imageLoc = header->undoLocation;

		(void) get_page_from_undo(scan->desc, header->undoLocation,
								  (Pointer) &prevHikey.tuple, BTreeKeyNonLeafKey,
								  scan->histImg, NULL, NULL, NULL,
								  NULL, NULL);
		header = (BTreePageHeader *) scan->histImg;
	}
	BTREE_PAGE_LOCATOR_FIRST(scan->histImg, &scan->histLoc);
}

/*
 * Params for STOPEVENT_SEQ_SCAN_LOAD_INTERNAL_PAGE_FAIL: which tree the load
 * belongs to, and whether it is the walk's first internal page -- which is
 * how a test aims the error at one load rather than all of them, since the
 * key a load descends by cannot serve for that: the first page has none.
 */
static Jsonb *
btree_int_page_load_stopevent_params(BTreeDescr *desc, bool firstPage)
{
	JsonbParseState *state = NULL;
	Jsonb	   *res;
	MemoryContext mctx = MemoryContextSwitchTo(stopevents_cxt);

	pushJsonbValue(&state, WJB_BEGIN_OBJECT, NULL);
	btree_desc_stopevent_params_internal(desc, &state);
	jsonb_push_bool_key(&state, "firstPage", firstPage);
	res = JsonbValueToJsonb(pushJsonbValue(&state, WJB_END_OBJECT, NULL));
	MemoryContextSwitchTo(mctx);

	return res;
}

static Jsonb *
btree_lokey_stopevent_params(BTreeDescr *desc, OTuple lokey,
							 bool prevIsLeftmostOrNone)
{
	JsonbParseState *state = NULL;
	Jsonb	   *res;
	MemoryContext mctx = MemoryContextSwitchTo(stopevents_cxt);

	pushJsonbValue(&state, WJB_BEGIN_OBJECT, NULL);
	btree_desc_stopevent_params_internal(desc, &state);
	jsonb_push_key(&state, "lokey");
	(void) o_btree_key_to_jsonb(desc, lokey, &state);
	jsonb_push_bool_key(&state, "prevIsLeftmostOrNone", prevIsLeftmostOrNone);
	res = JsonbValueToJsonb(pushJsonbValue(&state, WJB_END_OBJECT, NULL));
	MemoryContextSwitchTo(mctx);

	return res;
}

/*
 * Loads next internal page and. Outputs page, start locator and offset.
 *
 * In case of parallel scan the caller should hold a lock preventing the other workers from modifying
 * a page in a shared state and updating prevHikey.
 */
static bool
load_next_internal_page(BTreeSeqScan *scan, OTuple prevHikey,
						Page page,
						BTreePageItemLocator *intLoc,
						OffsetNumber *startOffset,
						const bool prevIsLeftmostOrNone,
						bool isBitmapJump)
{
	bool		has_next = false;
	OFindPageResult findResult PG_USED_FOR_ASSERTS_ONLY;

	CHECK_FOR_INTERRUPTS();
	elog(DEBUG3, "load_next_internal_page");

	/* intLoc moves: the key that positioned it no longer applies */
	scan->havePendingKey = false;

	/*
	 * A non-parallel bitmap (FETCH) scan reads the level-1 internal page
	 * partially: find_page() in FETCH mode leaves it in scan->context.img
	 * with scan->context.partial tracking the loaded chunks, and the
	 * bitmap-driven walk below skips whole chunks of downlinks it does not
	 * need.  Parallel scans (page != NULL) share the whole page through DSM,
	 * and a page whose partial read lost a race (intPartialFailed) is re-read
	 * whole; both use IMAGE.  The retry loop below re-reads whole if
	 * materializing the hikeys chunk (needed to iterate/skip) loses a race
	 * after the partial read.
	 */
	while (true)
	{
		bool		useFetch = scan->fetch && !page && !scan->intPartialFailed;

		if (useFetch)
		{
			BTREE_PAGE_FIND_UNSET(&scan->context, IMAGE);
			BTREE_PAGE_FIND_SET(&scan->context, FETCH);
		}
		else
		{
			BTREE_PAGE_FIND_UNSET(&scan->context, FETCH);
			BTREE_PAGE_FIND_SET(&scan->context, IMAGE);
		}
		scan->context.flags |= BTREE_PAGE_FIND_DOWNLINK_LOCATION;

		if (!O_TUPLE_IS_NULL(prevHikey))
		{
			STOPEVENT(STOPEVENT_SEQ_SCAN_LOAD_INTERNAL_PAGE,
					  btree_lokey_stopevent_params(scan->desc, prevHikey, prevIsLeftmostOrNone));
			findResult = find_page(&scan->context, &prevHikey, BTreeKeyNonLeafKey, 1);
		}
		else
		{
			findResult = find_page(&scan->context, NULL, BTreeKeyNone, 1);
		}
		Assert(findResult == OFindPageResultSuccess);

		if (STOPEVENT_CONDITION(STOPEVENT_SEQ_SCAN_LOAD_INTERNAL_PAGE_FAIL,
								btree_int_page_load_stopevent_params(scan->desc,
																	 O_TUPLE_IS_NULL(prevHikey))))
			elog(ERROR, "Debug condition: internal page load failed.");

		if (scan->context.partial.isPartial)
		{
			/*
			 * find_page() returns a page below targetLevel when the tree is
			 * shallower than requested (a single leaf, no level-1 page).  The
			 * level-0 branch below copies the whole page into leafImg, so
			 * re-read it in IMAGE mode.  (The fixed page header is
			 * materialized by the partial read, so PAGE_GET_LEVEL is valid
			 * here.)
			 */
			if (PAGE_GET_LEVEL(scan->context.img) != 1)
			{
				scan->intPartialFailed = true;
				continue;
			}

			/*
			 * A partial read needs the hikeys chunk materialized before we
			 * touch item offsets, iterate, or skip.  If that loses a race
			 * with a concurrent modification, fall back to a whole-page IMAGE
			 * read.
			 */
			if (!seq_int_partial_ensure_hikeys(scan))
			{
				Assert(scan->intPartialFailed);
				continue;
			}
		}
		break;
	}

	/*
	 * The page is now consistently loaded (partially in FETCH, whole after an
	 * IMAGE fallback).  Clear the failure latch so the next page can be tried
	 * partially again.
	 */
	scan->intPartialFailed = false;

	/* In case of parallel scan copy page image into shared state */
	if (page)
	{
		Assert(scan->poscan);
		Assert(!scan->context.partial.isPartial);
		memcpy(page, scan->context.img, ORIOLEDB_BLCKSZ);
	}
	else
	{
		Assert(!scan->poscan);
		scan->firstPageIsLoaded = true;
		page = scan->context.img;
	}

	if (PAGE_GET_LEVEL(page) == 1)
	{
		/*
		 * Check if the left bound of the found keyrange corresponds to the
		 * previous hikey.  Otherwise, use iterator to correct the situation.
		 */
		*intLoc = scan->context.items[scan->context.index].locator;
		*startOffset = BTREE_PAGE_LOCATOR_GET_OFFSET(page, intLoc);
		scan->intPageGen++;
		if (isBitmapJump)
		{
			/*
			 * A bitmap page skip is a fresh descent straight to the wanted
			 * key, so there is no continuity with a previous page to verify
			 * (and hence no iterator to build).  find_page() landed on the
			 * downlink covering the key; record the page's low key as
			 * prevHikey so get_current_downlink_key() derives the first
			 * downlink's low bound from it.
			 */
			if (O_TUPLE_IS_NULL(scan->context.lokey.tuple))
				clear_fixed_key(&scan->prevHikey);
			else
				copy_fixed_key(scan->desc, &scan->prevHikey,
							   scan->context.lokey.tuple);
		}
		else if (!O_TUPLE_IS_NULL(prevHikey))
		{
			OTuple		intTup;

			if (*startOffset > 0)
				BTREE_PAGE_READ_INTERNAL_TUPLE(intTup, page, intLoc);
			else
				intTup = scan->context.lokey.tuple;

			if (O_TUPLE_IS_NULL(intTup) ||
				o_btree_cmp(scan->desc,
							&prevHikey, BTreeKeyNonLeafKey,
							&intTup, BTreeKeyNonLeafKey) != 0)
			{
				get_next_key(scan, intLoc, &scan->keyRangeHigh, page);
				elog(DEBUG3, "scan_make_iterator");

				scan_make_iterator(scan, prevHikey, scan->keyRangeHigh.tuple);
			}
		}
		has_next = true;
	}
	else
	{
		Assert(PAGE_GET_LEVEL(page) == 0);
		scan->leafImg = scan->leafImgBuf;
		memcpy(scan->leafImg, page, ORIOLEDB_BLCKSZ);
		/* A whole-page leaf: no partial-read state must leak into it. */
		scan->leafPartial.isPartial = false;
		scan->haveLastLeafKey = false;
		BTREE_PAGE_LOCATOR_FIRST(scan->leafImg, &scan->leafLoc);
		scan->hint.blkno = scan->context.items[0].blkno;
		scan->hint.pageChangeCount = scan->context.items[0].pageChangeCount;
		BTREE_PAGE_LOCATOR_SET_INVALID(&scan->intLoc);
		O_TUPLE_SET_NULL(scan->nextKey.tuple);
		load_first_historical_page(scan);
		has_next = false;
	}
	return has_next;
}

/*
 * Attach to the current segment of the shared on-disk downlink array, unless
 * we already are.  Returns false if the segment is gone.
 *
 * A segment is destroyed once every process attached to it has detached, and
 * a participant only detaches when it has run out of work or stopped early
 * (a LIMIT, an error).  So a missing segment means the scan is over for us:
 * no one is left to produce the downlinks, nor to need them.
 *
 * A participant can't run out of work while we hold a downlink: we are
 * counted in downlinksWritersInProgress until it is published, and
 * switch_to_disk_scan() waits for that count to drop to zero.  Stopping early
 * means the rest of the query doesn't need our rows either, and raising an
 * error instead would fail that query, since the leader rethrows worker
 * errors while it shuts the workers down.
 */
static bool
attach_downlinks_dsm(BTreeSeqScan *scan)
{
	ParallelOScanDesc poscan = scan->poscan;

	if (scan->dsmSeg != NULL &&
		dsm_segment_handle(scan->dsmSeg) == poscan->dsmHandle)
		return true;

	if (scan->dsmSeg)
	{
		dsm_detach(scan->dsmSeg);
		scan->dsmSeg = NULL;
	}
	if (poscan->dsmHandle != DSM_HANDLE_INVALID)
		scan->dsmSeg = dsm_attach(poscan->dsmHandle);

	return scan->dsmSeg != NULL;
}

/*
 * Returns false if the shared array is gone, see attach_downlinks_dsm().
 */
static bool
add_on_disk_downlink(BTreeSeqScan *scan, uint64 downlink, CommitSeqNo csn,
					 bool fullyInRange)
{
	ParallelOScanDesc poscan = scan->poscan;

	if (!poscan)
	{
		/* Non-parallel: use local array */
		if (scan->downlinksCount >= scan->allocatedDownlinks)
		{
			scan->allocatedDownlinks *= 2;
			scan->diskDownlinks = (BTreeSeqScanDiskDownlink *) repalloc_huge(scan->diskDownlinks,
																			 sizeof(scan->diskDownlinks[0]) * scan->allocatedDownlinks);
		}
		scan->diskDownlinks[scan->downlinksCount].downlink = downlink;
		scan->diskDownlinks[scan->downlinksCount].csn = csn;
		scan->diskDownlinks[scan->downlinksCount].fullyInRange = fullyInRange;
		scan->downlinksCount++;
		return true;
	}
	else
	{
		/* Parallel: write directly to shared DSM array */
		while (true)
		{
			uint64		index;
			BTreeSeqScanDiskDownlink *shared;

			LWLockAcquire(&poscan->downlinksPublish, LW_SHARED);

			/* Re-attach to DSM if it was reallocated */
			if (!attach_downlinks_dsm(scan))
			{
				LWLockRelease(&poscan->downlinksPublish);
				return false;
			}

			index = pg_atomic_fetch_add_u64(&poscan->downlinksCount, 1);

			if (index < poscan->dsmAllocated)
			{
				shared = (BTreeSeqScanDiskDownlink *) dsm_segment_address(scan->dsmSeg);
				shared[index].downlink = downlink;
				shared[index].csn = csn;
				shared[index].fullyInRange = fullyInRange;
				LWLockRelease(&poscan->downlinksPublish);
				return true;
			}

			/* Over capacity: undo increment, grow under exclusive lock */
			pg_atomic_fetch_sub_u64(&poscan->downlinksCount, 1);
			LWLockRelease(&poscan->downlinksPublish);

			LWLockAcquire(&poscan->downlinksPublish, LW_EXCLUSIVE);

			/* Re-check: another worker may have already grown it */
			if (poscan->dsmAllocated <= (uint64) index)
			{
				dsm_segment *newSeg;
				uint64		newAllocated = poscan->dsmAllocated * 2;
				uint64		oldCount = pg_atomic_read_u64(&poscan->downlinksCount);

				newSeg = dsm_create(MAXALIGN(newAllocated * sizeof(BTreeSeqScanDiskDownlink)), DSM_CREATE_NULL_IF_MAXSEGMENTS);
				if (newSeg == NULL)
				{
					if (scan->dsmSeg)
						dsm_detach(scan->dsmSeg);
					LWLockRelease(&poscan->downlinksPublish);
					ereport(ERROR,
							(errcode(ERRCODE_INSUFFICIENT_RESOURCES),
							 errmsg("parallel scan failed: too many dynamic shared memory segments")));
				}

				if (oldCount > 0)
					memcpy(dsm_segment_address(newSeg),
						   dsm_segment_address(scan->dsmSeg),
						   oldCount * sizeof(BTreeSeqScanDiskDownlink));

				if (scan->dsmSeg)
					dsm_detach(scan->dsmSeg);
				scan->dsmSeg = newSeg;
				poscan->dsmHandle = dsm_segment_handle(newSeg);
				poscan->dsmAllocated = newAllocated;
			}

			LWLockRelease(&poscan->downlinksPublish);
			/* Retry the insert */
		}
	}
}

static int
cmp_downlinks(const void *p1, const void *p2)
{
	uint64		d1 = ((BTreeSeqScanDiskDownlink *) p1)->downlink;
	uint64		d2 = ((BTreeSeqScanDiskDownlink *) p2)->downlink;

	if (d1 < d2)
		return -1;
	else if (d1 == d2)
		return 0;
	else
		return 1;
}

static void
switch_to_disk_scan(BTreeSeqScan *scan)
{
	ParallelOScanDesc poscan = scan->poscan;

	scan->status = BTreeSeqScanDisk;
	BTREE_PAGE_LOCATOR_SET_INVALID(&scan->leafLoc);
	if (!poscan)
	{
		/* Serial scan */
		qsort(scan->diskDownlinks,
			  scan->downlinksCount,
			  sizeof(scan->diskDownlinks[0]),
			  cmp_downlinks);
	}
	else
	{
		/* Parallel scan */

		/*
		 * Wait for any in-flight add_on_disk_downlink() calls to complete. A
		 * worker that already got a disk downlink from get_next_downlink()
		 * but hasn't finished writing it yet will have incremented
		 * downlinksWritersInProgress.
		 */
		while (pg_atomic_read_u32(&poscan->downlinksWritersInProgress) > 0)
		{
			pg_usleep(10L);
			CHECK_FOR_INTERRUPTS();
		}

		/*
		 * First worker to grab the exclusive lock sorts the shared downlinks
		 * array.  Other workers wait on the lock and then see the sorted
		 * flag.
		 */
		LWLockAcquire(&poscan->downlinksPublish, LW_EXCLUSIVE);

		if (!(poscan->flags & O_PARALLEL_DOWNLINKS_SORTED))
		{
			uint64		count = pg_atomic_read_u64(&poscan->downlinksCount);

			/* Re-attach to DSM if it was reallocated */
			if (attach_downlinks_dsm(scan))
			{
				if (count > 0)
				{
					qsort(dsm_segment_address(scan->dsmSeg), count,
						  sizeof(BTreeSeqScanDiskDownlink), cmp_downlinks);
				}

				pg_atomic_write_u64(&poscan->downlinkIndex, 0);
				pg_write_barrier();
				poscan->flags |= O_PARALLEL_DOWNLINKS_SORTED;
			}
		}

		LWLockRelease(&poscan->downlinksPublish);

		/*
		 * Ensure attached to current DSM for disk scan phase.  If it is gone,
		 * dsmSeg stays NULL and load_next_disk_leaf_page() ends the scan.
		 */
		if (poscan->dsmHandle != DSM_HANDLE_INVALID)
			(void) attach_downlinks_dsm(scan);
	}
}

/*
 * Read the downlink's [low, high) interval in scan order.  Iterator starts
 * are inclusive, so a backward scan must skip an exact match on high and
 * include low at the other end.
 */
static void
scan_make_iterator(BTreeSeqScan *scan, OTuple keyRangeLow, OTuple keyRangeHigh)
{
	MemoryContext mctx;
	bool		backward = scan->scanDir == BackwardScanDirection;
	OTuple		start = backward ? keyRangeHigh : keyRangeLow;

	if (backward)
		scan->iterSkipKey = !O_TUPLE_IS_NULL(start);

	/*
	 * The iterator has to live as long as the scan does, so it goes into the
	 * scan's own context rather than the executor's: on abort
	 * AtAbort_Portals() deletes the portal's memory (scan->mctx included)
	 * before undo_xact_callback() runs seq_scans_cleanup(), which would then
	 * work through a freed iterator.  Tuples still come from the executor's
	 * context, where the scan's caller expects them.
	 */
	mctx = MemoryContextSwitchTo(btree_seqscan_context);
	if (!O_TUPLE_IS_NULL(start))
	{
		/*
		 * The iterator retains the start-key pointer across calls.
		 */
		copy_fixed_key(scan->desc, &scan->iterStart, start);
		scan->iter = o_btree_iterator_create(scan->desc, &scan->iterStart.tuple,
											 BTreeKeyNonLeafKey,
											 &scan->oSnapshot, scan->scanDir);
	}
	else
		scan->iter = o_btree_iterator_create(scan->desc, NULL, BTreeKeyNone,
											 &scan->oSnapshot, scan->scanDir);
	MemoryContextSwitchTo(mctx);
	o_btree_iterator_set_tuple_ctx(scan->iter, scan->mctx);

	BTREE_PAGE_LOCATOR_SET_INVALID(&scan->leafLoc);
	scan->haveHistImg = false;
	scan->iterEnd = backward ? keyRangeLow : keyRangeHigh;

	/*
	 * The iterator produces tuples directly; the partial leaf image (if any)
	 * is abandoned, so make on-demand chunk loads inert until the next leaf
	 * read.
	 */
	scan->leafPartial.isPartial = false;
	scan->leafPartialFailed = false;
	scan->haveLastLeafKey = false;
}

/* Output item downlink and key using provided page and current locator */
static void
get_current_downlink_key(BTreeSeqScan *scan,
						 BTreePageItemLocator *loc,
						 OffsetNumber startOffset,
						 OTuple prevHiKey,
						 OFixedKey *curKey,
						 uint64 *downlink,
						 Page page)
{
	BTreeNonLeafTuphdr *tuphdr;
	OTuple		tuple;

	/*
	 * Partial FETCH read of the internal page: materialize the chunk holding
	 * this downlink before reading it.  On a concurrent modification bail
	 * with intPartialFailed set; get_next_downlink() re-reads the page whole.
	 */
	if (!seq_int_partial_ensure(scan, loc))
	{
		*downlink = 0;
		clear_fixed_key(curKey);
		return;
	}

	STOPEVENT(STOPEVENT_STEP_DOWN, btree_downlink_stopevent_params(scan->desc,
																   page, loc));

	BTREE_PAGE_READ_INTERNAL_ITEM(tuphdr, tuple, page, loc);
	*downlink = tuphdr->downlink;

	if (BTREE_PAGE_LOCATOR_GET_OFFSET(page, loc) != startOffset)
	{
		copy_fixed_key(scan->desc, curKey, tuple);
	}
	else if (!O_PAGE_IS(page, LEFTMOST))
	{
		Assert(!O_TUPLE_IS_NULL(prevHiKey));
		copy_fixed_key(scan->desc, curKey, prevHiKey);
	}
	else
	{
		/*
		 * It might happen that due to concurrent page merge, we're visiting
		 * the leftmost page the second time.  In this case, prevHiKey is not
		 * NULL, so there is no assertion here.
		 */
		clear_fixed_key(curKey);
	}
}

/* Output next key and locator on a provided internal page */
static void
get_next_key(BTreeSeqScan *scan, BTreePageItemLocator *intLoc, OFixedKey *nextKey, Page page)
{
	BTREE_PAGE_LOCATOR_NEXT(page, intLoc);
	if (BTREE_PAGE_LOCATOR_IS_VALID(page, intLoc))
	{
		/*
		 * The chunk-descriptor array in the (loaded) hikeys chunk lets
		 * BTREE_PAGE_LOCATOR_NEXT step across a chunk boundary without the
		 * data chunk; materialize the landed chunk before reading its key.
		 */
		if (!seq_int_partial_ensure(scan, intLoc))
		{
			clear_fixed_key(nextKey);
			return;
		}
		copy_fixed_page_key(scan->desc, nextKey, page, intLoc);
	}
	else if (!O_PAGE_IS(page, RIGHTMOST))
		copy_fixed_hikey(scan->desc, nextKey, page);
	else
		clear_fixed_key(nextKey);
}

/*
 * Bitmap FETCH within-page skip.  On entry scan->intLoc points at the downlink
 * immediately following the one just returned (its low bound is `boundary`).
 * Advance scan->intLoc to the downlink covering the next bitmap key at or after
 * `boundary`, skipping whole chunks of unwanted downlinks -- btree_page_search()
 * jumps via the chunk hikeys and materializes only the target chunk, so the
 * skipped chunks are never copied out of the shared page.  Mirrors the leaf's
 * adjust_location_with_next_key().
 *
 * Leaves scan->intLoc invalid (caller loads/descends to the next page) when the
 * next wanted key is beyond this page's hikey or the bitmap is exhausted.  On a
 * concurrent modification sets scan->intPartialFailed and returns; scan->intLoc
 * is then unusable and the next get_next_downlink() call re-reads the page whole
 * before touching it.
 */
static void
internal_skip_to_next_key(BTreeSeqScan *scan, Page page,
						  BTreePageItemLocator *intLoc, OTuple boundary)
{
	OFixedKey  *probe = &scan->pendingKey;
	int64		probeInt = 0;
	bool		typed;
	bool		found;

	scan->havePendingKey = false;

	/* A leftmost gap has no key to probe with; fall back to sequential. */
	if (O_TUPLE_IS_NULL(boundary))
		return;

	copy_fixed_key(scan->desc, probe, boundary);
	if (!scan->cb->getNextKey(probe, BTreeKeyNonLeafKey, true, scan->arg))
	{
		/* Nothing left in the bitmap anywhere. */
		BTREE_PAGE_LOCATOR_SET_INVALID(intLoc);
		return;
	}
	typed = seq_scan_key_int(scan, probe->tuple, &probeInt);

	/*
	 * Beyond this page: let the caller descend to the covering page.  The key
	 * is the one it would look up from this page's hikey.
	 */
	if (!O_PAGE_IS(page, RIGHTMOST))
	{
		OTuple		hikey;

		BTREE_PAGE_GET_HIKEY(hikey, page);
		if (seq_scan_cmp_typed(scan, hikey, BTreeKeyNonLeafKey,
							   probe->tuple, typed, probeInt) <= 0)
		{
			BTREE_PAGE_LOCATOR_SET_INVALID(intLoc);
			scan->havePendingKey = true;
			return;
		}
	}

	/*
	 * Within this page: position intLoc on the downlink covering the key.
	 * btree_page_search() lands one past the covering downlink (on the first
	 * separator strictly greater than the key), so step back and materialize
	 * the landed chunk -- exactly as page_find_downlink() does during
	 * descent.
	 */
	if (typed)
		found = seq_scan_int_page_search(scan, page, probe->tuple, probeInt,
										 &scan->context.partial, intLoc);
	else
		found = btree_page_search(scan->desc, page, (Pointer) &probe->tuple,
								  BTreeKeyNonLeafKey, &scan->context.partial,
								  intLoc);
	if (!found)
	{
		scan->intPartialFailed = true;
		return;
	}
	BTREE_PAGE_LOCATOR_PREV(page, intLoc);
	if (scan->context.partial.isPartial &&
		!partial_load_chunk(&scan->context.partial, page, intLoc->chunkOffset,
							NULL))
	{
		scan->intPartialFailed = true;
		return;
	}
	scan->havePendingKey = true;
}


/*
 * Params for STOPEVENT_SEQ_SCAN_INT_NEXT_KEY: enough to tell whether the
 * get_next_key() below is about to materialize a chunk it has not read yet.
 * A test that wants the on-demand load to lose its race has to park exactly
 * there -- where the chunk boundary falls is a property of the data, not
 * something the test can arrange by choosing keys.  "firstPass" says the
 * page was loaded in this very iteration, which is when the walk's local
 * "the page is loaded" state is the one that can go stale.
 */
static Jsonb *
seq_int_next_key_stopevent_params(BTreeSeqScan *scan, Page page,
								  BTreePageItemLocator *loc, bool firstPass)
{
	JsonbParseState *state = NULL;
	PartialPageState *partial = &scan->context.partial;
	BTreePageItemLocator next = *loc;
	bool		lastInChunk;
	bool		nextChunkLoaded = true;
	Jsonb	   *res;
	MemoryContext mctx = MemoryContextSwitchTo(stopevents_cxt);

	lastInChunk = (loc->itemOffset + 1 >= loc->chunkItemsCount);
	if (lastInChunk)
	{
		BTREE_PAGE_LOCATOR_NEXT(page, &next);
		if (BTREE_PAGE_LOCATOR_IS_VALID(page, &next) && partial->isPartial)
			nextChunkLoaded = partial->chunkIsLoaded[next.chunkOffset];
	}

	pushJsonbValue(&state, WJB_BEGIN_OBJECT, NULL);
	btree_desc_stopevent_params_internal(scan->desc, &state);
	jsonb_push_int8_key(&state, "level", PAGE_GET_LEVEL(page));
	jsonb_push_int8_key(&state, "chunkOffset", loc->chunkOffset);
	jsonb_push_bool_key(&state, "isPartial", partial->isPartial);
	jsonb_push_bool_key(&state, "lastInChunk", lastInChunk);
	jsonb_push_bool_key(&state, "nextChunkLoaded", nextChunkLoaded);
	jsonb_push_bool_key(&state, "firstPass", firstPass);
	res = JsonbValueToJsonb(pushJsonbValue(&state, WJB_END_OBJECT, NULL));
	MemoryContextSwitchTo(mctx);

	return res;
}

/*
 * Gets the next downlink with it's keyrange (low and high keys of the
 * keyrange).
 *
 * Returns true on success.  False result can be caused by one of three reasons:
 * 1) The rightmost internal page is processed;
 * 2) There is just single leaf page in the tree (and it's loaded into
 *    scan->context.img);
 * 3) There is scan->iter to be processed before we can get downlinks from the
 *    current internal page.
 */
static bool
get_next_downlink(BTreeSeqScan *scan, uint64 *downlink,
				  OFixedKey *keyRangeLow, OFixedKey *keyRangeHigh)
{
	ParallelOScanDesc poscan = scan->poscan;

	if (!poscan)
	{
		/* Non-parallel case */
		bool		pageIsLoaded = scan->firstPageIsLoaded;
		bool		prevIsLeftmostOrNone = true;

		/* Ordered scanning is only ever generated as a parallel path. */
		Assert(scan->scanDir == ForwardScanDirection);

		while (true)
		{
			bool		pageLoadedAtEntry = pageIsLoaded;

			/* Try to load next internal page if needed */
			if (!pageIsLoaded)
			{
				/*
				 * A bitmap scan can skip whole internal pages that hold no
				 * wanted keys: ask the callback for the next needed key at or
				 * after the finished page's hikey and descend straight to the
				 * page covering it, instead of stepping to the immediate next
				 * page.  The landed downlink is fed to the same in-memory /
				 * on-disk handling below, so the per-leaf FETCH walk still
				 * applies.
				 */
				if (scan->cb && scan->cb->getNextKey)
				{
					OFixedKey	jumpKey;

					if (scan->firstPageIsLoaded)
					{
						/*
						 * The rightmost internal page has no hikey and no
						 * successor, so there is no "next wanted key at or
						 * after its hikey" to jump to -- the tree is fully
						 * scanned.  The non-jump path below relies on the
						 * same invariant (it Asserts !RIGHTMOST before
						 * copying the hikey), because the loop returns false
						 * at its O_PAGE_IS(RIGHTMOST) check once the
						 * rightmost page's downlinks are exhausted.  The jump
						 * path can reach here with the rightmost page still
						 * loaded, so it must make the same check itself
						 * instead of copying a non-existent hikey.
						 */
						if (O_PAGE_IS(scan->context.img, RIGHTMOST))
						{
							clear_fixed_key(keyRangeLow);
							clear_fixed_key(keyRangeHigh);
							return false;
						}
						copy_fixed_hikey(scan->desc, &jumpKey, scan->context.img);
					}
					else
						clear_fixed_key(&jumpKey);

					/*
					 * The within-page skip that ran off this page already
					 * found the key.
					 */
					if (scan->havePendingKey && scan->firstPageIsLoaded)
						copy_fixed_key(scan->desc, &jumpKey,
									   scan->pendingKey.tuple);
					else if (!scan->cb->getNextKey(&jumpKey, BTreeKeyNonLeafKey,
												   true, scan->arg))
					{
						/* Nothing left in the bitmap. */
						clear_fixed_key(keyRangeLow);
						clear_fixed_key(keyRangeHigh);
						return false;
					}

					if (!load_next_internal_page(scan, jumpKey.tuple,
												 NULL,
												 &scan->intLoc,
												 &scan->intStartOffset,
												 true,
												 true))
					{
						/* Single leaf page (tree has no internal level). */
						scan->isSingleLeafPage = true;
						clear_fixed_key(keyRangeLow);
						clear_fixed_key(keyRangeHigh);
						return false;
					}

					/* A jump is a fresh descent; it never builds an iterator. */
					Assert(!scan->iter);

					/* intLoc is on the downlink covering jumpKey */
					copy_fixed_key(scan->desc, &scan->pendingKey, jumpKey.tuple);
					scan->havePendingKey = true;
				}
				else
				{
					if (scan->firstPageIsLoaded)
					{
						Assert(!O_PAGE_IS(scan->context.img, RIGHTMOST));
						if (scan->context.img)
							prevIsLeftmostOrNone = O_PAGE_IS(scan->context.img, LEFTMOST);
						copy_fixed_hikey(scan->desc, &scan->prevHikey, scan->context.img);
					}

					if (!load_next_internal_page(scan, scan->prevHikey.tuple,
												 NULL,
												 &scan->intLoc,
												 &scan->intStartOffset,
												 prevIsLeftmostOrNone,
												 false))
					{
						/* first page only */
						Assert(O_PAGE_IS(scan->context.img, LEFTMOST));
						scan->isSingleLeafPage = true;
						clear_fixed_key(keyRangeLow);
						clear_fixed_key(keyRangeHigh);
						return false;
					}

					if (scan->iter)
						return false;
				}
			}

			/*
			 * A prior call's within-page skip lost the race with a concurrent
			 * modification after it had already returned its downlink,
			 * leaving scan->intLoc unusable.  Re-read the internal page whole
			 * (IMAGE) by descending to the resume boundary before touching
			 * it; load_next_internal_page() clears intPartialFailed and lands
			 * scan->intLoc on the downlink covering intResumeKey.
			 */
			if (pageIsLoaded && scan->intPartialFailed)
			{
				OTuple		resumeKey;

				if (scan->haveIntResumeKey)
					resumeKey = scan->intResumeKey.tuple;
				else
					O_TUPLE_SET_NULL(resumeKey);

				if (!load_next_internal_page(scan, resumeKey, NULL,
											 &scan->intLoc, &scan->intStartOffset,
											 true, true))
				{
					scan->isSingleLeafPage = true;
					clear_fixed_key(keyRangeLow);
					clear_fixed_key(keyRangeHigh);
					return false;
				}
				Assert(!scan->intPartialFailed);
			}

			if (BTREE_PAGE_LOCATOR_IS_VALID(scan->context.img, &scan->intLoc))
			{
				scan->haveEntryKey = scan->havePendingKey;
				if (scan->havePendingKey)
				{
					copy_fixed_key(scan->desc, &scan->entryKey,
								   scan->pendingKey.tuple);
					scan->havePendingKey = false;
				}

				get_current_downlink_key(scan, &scan->intLoc, scan->intStartOffset,
										 scan->prevHikey.tuple, keyRangeLow,
										 downlink, scan->context.img);

				/*
				 * construct fixed hikey of internal item and get next
				 * internal locator
				 */
				if (!scan->intPartialFailed)
				{
					STOPEVENT(STOPEVENT_SEQ_SCAN_INT_NEXT_KEY,
							  seq_int_next_key_stopevent_params(scan,
																scan->context.img,
																&scan->intLoc,
																!pageLoadedAtEntry));
					get_next_key(scan, &scan->intLoc, keyRangeHigh, scan->context.img);
				}

				if (scan->intPartialFailed)
				{
					/*
					 * A partial chunk load for the current downlink lost the
					 * race.  Re-read the page whole from the resume boundary
					 * and recompute this downlink (it has not been returned
					 * yet).
					 */
					OTuple		resumeKey;

					if (scan->haveIntResumeKey)
						resumeKey = scan->intResumeKey.tuple;
					else
						O_TUPLE_SET_NULL(resumeKey);

					if (!load_next_internal_page(scan, resumeKey, NULL,
												 &scan->intLoc, &scan->intStartOffset,
												 true, true))
					{
						scan->isSingleLeafPage = true;
						clear_fixed_key(keyRangeLow);
						clear_fixed_key(keyRangeHigh);
						return false;
					}
					Assert(!scan->intPartialFailed);

					/*
					 * The page has just been re-read and intLoc positioned on
					 * it, so say so: without this the next pass re-enters the
					 * "load the next internal page" block above, and its jump
					 * path reads firstPageIsLoaded together with a rightmost
					 * image as "the tree is fully scanned" and ends the scan
					 * with downlinks still unvisited.  For a bitmap scan that
					 * silently drops every remaining key of the walk.
					 */
					pageIsLoaded = true;
					continue;
				}

				/* Remember where the walk resumes (this downlink's high key). */
				scan->haveIntResumeKey = !O_TUPLE_IS_NULL(keyRangeHigh->tuple);
				if (scan->haveIntResumeKey)
					copy_fixed_key(scan->desc, &scan->intResumeKey,
								   keyRangeHigh->tuple);

				/*
				 * Bitmap-driven within-page skip: advance scan->intLoc
				 * straight to the downlink covering the next wanted key,
				 * skipping whole chunks of downlinks the bitmap does not
				 * need.
				 */
				if (scan->fetch && scan->cb && scan->cb->getNextKey &&
					BTREE_PAGE_LOCATOR_IS_VALID(scan->context.img, &scan->intLoc))
					internal_skip_to_next_key(scan, scan->context.img,
											  &scan->intLoc, keyRangeHigh->tuple);

				return true;
			}

			if (O_PAGE_IS(scan->context.img, RIGHTMOST))
				return false;

			pageIsLoaded = false;
		}
	}
	else
	{
		/* Parallel backward ordered walk (phase 2c). */
		if (scan->scanDir == BackwardScanDirection)
			return get_prev_downlink_parallel(scan, downlink,
											  keyRangeLow, keyRangeHigh);

		/* Parallel case */
		while (true)
		{
			BTreeIntPageParallelData *curPage;
			BTreeIntPageParallelData *nextPage;
			BTreePageItemLocator loc;

			SpinLockAcquire(&poscan->intpageAccess);
			curPage = CUR_PAGE(poscan);
			nextPage = NEXT_PAGE(poscan);

			if (poscan->flags & O_PARALLEL_IS_SINGLE_LEAF_PAGE)
			{
				SpinLockRelease(&poscan->intpageAccess);
				scan->haveHistImg = false;
				BTREE_PAGE_LOCATOR_SET_INVALID(&scan->leafLoc);
				return false;
			}

			if (curPage->status == OParallelScanPageInvalid)
			{
				bool		next_loaded;

				Assert(nextPage->status == OParallelScanPageInvalid);

				if (!(poscan->flags & O_PARALLEL_FIRST_PAGE_LOADED))
				{
					clear_fixed_shmem_key(&curPage->prevHikey);
				}
				else
				{
					Assert(O_PAGE_IS(nextPage->img, RIGHTMOST));
					SpinLockRelease(&poscan->intpageAccess);
					return false;
				}
				curPage->status = OParallelScanPageInProgress;
				LWLockAcquire(&poscan->intpageLoad, LW_EXCLUSIVE);
				SpinLockRelease(&poscan->intpageAccess);

				next_loaded = load_next_internal_page(scan,
													  fixed_shmem_key_get_tuple(&curPage->prevHikey),
													  curPage->img,
													  &loc,
													  &curPage->startOffset,
													  false,
													  false);
				if (!next_loaded)
				{
					SpinLockAcquire(&poscan->intpageAccess);
					poscan->flags |= O_PARALLEL_IS_SINGLE_LEAF_PAGE;
					clear_fixed_key(keyRangeLow);
					clear_fixed_key(keyRangeHigh);
					SpinLockRelease(&poscan->intpageAccess);
					LWLockRelease(&poscan->intpageLoad);
					return false;
				}

				SpinLockAcquire(&poscan->intpageAccess);
				curPage->imgReadCsn = scan->context.imgReadCsn;
				curPage->offset = BTREE_PAGE_LOCATOR_GET_OFFSET(curPage->img, &loc);
				curPage->status = OParallelScanPageValid;
				poscan->flags |= O_PARALLEL_FIRST_PAGE_LOADED;
				SpinLockRelease(&poscan->intpageAccess);
				LWLockRelease(&poscan->intpageLoad);

				if (scan->iter)
					return false;
				continue;
			}
			else if (curPage->status == OParallelScanPageInProgress)
			{
				SpinLockRelease(&poscan->intpageAccess);

				/*
				 * Wait for whoever is loading the page.  The lock is free
				 * when an error unwound out of the load -- LWLockReleaseAll()
				 * released it at abort and left the slot in progress -- and
				 * then this waits on nothing and becomes a spin.  That has to
				 * stay interruptible: the error takes the whole parallel
				 * group down, and a participant that never reaches an
				 * interrupt point neither ends the query nor lets the
				 * postmaster shut down.
				 */
				if (LWLockAcquireOrWait(&poscan->intpageLoad, LW_EXCLUSIVE))
					LWLockRelease(&poscan->intpageLoad);
				CHECK_FOR_INTERRUPTS();
				continue;
			}

			if (nextPage->status == OParallelScanPageInvalid &&
				!O_PAGE_IS(curPage->img, RIGHTMOST))
			{
				bool		next_loaded PG_USED_FOR_ASSERTS_ONLY;

				copy_fixed_shmem_hikey(scan->desc, &nextPage->prevHikey, curPage->img);
				nextPage->status = OParallelScanPageInProgress;
				LWLockAcquire(&poscan->intpageLoad, LW_EXCLUSIVE);
				SpinLockRelease(&poscan->intpageAccess);

				next_loaded = load_next_internal_page(scan,
													  fixed_shmem_key_get_tuple(&nextPage->prevHikey),
													  nextPage->img,
													  &loc,
													  &nextPage->startOffset,
													  false,
													  false);
				Assert(next_loaded);

				SpinLockAcquire(&poscan->intpageAccess);
				nextPage->imgReadCsn = scan->context.imgReadCsn;
				nextPage->offset = BTREE_PAGE_LOCATOR_GET_OFFSET(nextPage->img, &loc);
				nextPage->status = OParallelScanPageValid;
				SpinLockRelease(&poscan->intpageAccess);
				LWLockRelease(&poscan->intpageLoad);

				if (scan->iter)
					return false;
				continue;
			}

			BTREE_PAGE_OFFSET_GET_LOCATOR(curPage->img, curPage->offset, &loc);

			if (BTREE_PAGE_LOCATOR_IS_VALID(curPage->img, &loc))	/* inside int page */
			{
				get_current_downlink_key(scan, &loc, curPage->startOffset,
										 fixed_shmem_key_get_tuple(&curPage->prevHikey),
										 keyRangeLow, downlink, curPage->img);
				/* Get next internal page locator and next internal item hikey */
				get_next_key(scan, &loc, keyRangeHigh, curPage->img);

				/* Push next internal item page offset into shared state */
				curPage->offset = BTREE_PAGE_LOCATOR_GET_OFFSET(curPage->img, &loc);
				scan->context.imgReadCsn = curPage->imgReadCsn;

				/*
				 * Become the shared downlink writer. This is to be cleared by
				 * the caller: immediately for in-memory and in IO downlinks,
				 * after downlink is written to shared DSM array for disk
				 * downlinks.
				 */
				pg_atomic_fetch_add_u32(&poscan->downlinksWritersInProgress, 1);

				SpinLockRelease(&poscan->intpageAccess);
				return true;
			}
			else
			{
				curPage->status = OParallelScanPageInvalid;
				poscan->flags ^= O_PARALLEL_CURRENT_PAGE;
				SpinLockRelease(&poscan->intpageAccess);
			}
		}
	}
}

/*
 * Checks if loaded leaf page matches downlink of internal page.  Makes iterator
 * to read the considered key range if check failed.
 *
 * Hikey of leaf page should match to next downlink or internal page hikey if
 * we're considering the last downlink.
 */
static void
check_in_memory_leaf_page(BTreeSeqScan *scan, OTuple keyRangeLow, OTuple keyRangeHigh)
{
	OTuple		leafHikey;
	bool		result = false;

	if (!O_PAGE_IS(scan->leafImg, RIGHTMOST))
		BTREE_PAGE_GET_HIKEY(leafHikey, scan->leafImg);
	else
		O_TUPLE_SET_NULL(leafHikey);

	if (O_TUPLE_IS_NULL(keyRangeHigh) && O_TUPLE_IS_NULL(leafHikey))
		return;

	if (O_TUPLE_IS_NULL(keyRangeHigh) || O_TUPLE_IS_NULL(leafHikey))
	{
		result = true;
	}
	else
	{
		int64		highInt = 0;
		bool		typed = seq_scan_key_int(scan, keyRangeHigh, &highInt);

		if (seq_scan_cmp_typed(scan, leafHikey, BTreeKeyNonLeafKey,
							   keyRangeHigh, typed, highInt) != 0)
			result = true;
	}

	if (result)
	{
		elog(DEBUG3, "scan_make_iterator 2");
		scan_make_iterator(scan, keyRangeLow, keyRangeHigh);
	}
}

#if PG_VERSION_NUM >= 180000
/*
 * Queues reads of the on-disk leaves that follow in the parent image, as far
 * as the prefetch ring takes them.  Only for a non-parallel scan, which
 * visits every downlink of its parent images in order.
 */
static void
seq_scan_prefetch_leaves(BTreeSeqScan *scan)
{
	BTreePrefetchRing *ring = scan->prefetchRing;
	int			depth = btree_prefetch_ring_depth(ring);
	Page		img = scan->context.img;

	if (scan->leafQueue == NULL)
		scan->leafQueue = MemoryContextAlloc(btree_seqscan_context,
											 sizeof(scan->leafQueue[0]) * depth);

	/* A new parent image is looked ahead from the downlink after ours */
	if (scan->prefetchGen != scan->intPageGen)
	{
		scan->prefetchGen = scan->intPageGen;
		scan->prefetchLoc = scan->intLoc;
	}

	if (!btree_prefetch_ring_needs_refill(ring))
		return;

	while (scan->leafQueueLen < depth &&
		   BTREE_PAGE_LOCATOR_IS_VALID(img, &scan->prefetchLoc))
	{
		BTreeNonLeafTuphdr *hdr;

		hdr = (BTreeNonLeafTuphdr *) BTREE_PAGE_LOCATOR_GET_ITEM(img,
																 &scan->prefetchLoc);
		if (DOWNLINK_IS_ON_DISK(hdr->downlink))
		{
			int			tail = (scan->leafQueueHead + scan->leafQueueLen) % depth;

			if (!btree_prefetch_ring_submit(ring, scan->desc, hdr->downlink,
											scan->context.imgReadCsn, false))
				break;
			scan->leafQueue[tail].intPageGen = scan->intPageGen;
			scan->leafQueue[tail].offset =
				BTREE_PAGE_LOCATOR_GET_OFFSET(img, &scan->prefetchLoc);
			scan->leafQueue[tail].downlink = hdr->downlink;
			scan->leafQueueLen++;
		}
		BTREE_PAGE_LOCATOR_NEXT(img, &scan->prefetchLoc);
	}
}

/*
 * Returns the image of the on-disk leaf the scan has just taken downlink to,
 * if it was prefetched and read fine, or NULL.  The image stays in the
 * prefetch ring until the next leaf is taken from it.  Reads queued for
 * downlinks the scan has passed by are dropped.
 */
static Pointer
seq_scan_prefetched_leaf(BTreeSeqScan *scan, uint64 downlink)
{
	Page		img = scan->context.img;
	int			depth = btree_prefetch_ring_depth(scan->prefetchRing);
	OffsetNumber offset;
	Pointer		result = NULL;
	Pointer		readImg;

	/* scan->intLoc is already at the downlink after ours */
	if (BTREE_PAGE_LOCATOR_IS_VALID(img, &scan->intLoc))
		offset = BTREE_PAGE_LOCATOR_GET_OFFSET(img, &scan->intLoc) - 1;
	else
		offset = BTREE_PAGE_ITEMS_COUNT(img) - 1;

	seq_scan_prefetch_leaves(scan);

	while (scan->leafQueueLen > 0)
	{
		int			head = scan->leafQueueHead;
		bool		ours;
		uint64		readDownlink;
		CommitSeqNo readCsn;
		bool		fullyInRange;
		OReadPageResult readResult;

		ours = scan->leafQueue[head].intPageGen == scan->intPageGen &&
			scan->leafQueue[head].offset == offset;
		if (!ours &&
			scan->leafQueue[head].intPageGen == scan->intPageGen &&
			scan->leafQueue[head].offset > offset)
			break;				/* queued ahead of us */

		if (!btree_prefetch_ring_consume_ref(scan->prefetchRing, scan->desc,
											 &readImg, &readDownlink,
											 &readCsn, &fullyInRange,
											 &readResult))
		{
			scan->leafQueueLen = 0;
			break;
		}
		Assert(readDownlink == scan->leafQueue[head].downlink);
		scan->leafQueueHead = (head + 1) % depth;
		scan->leafQueueLen--;

		if (ours)
		{
			if (readResult == OReadPageResultOk && readDownlink == downlink)
				result = readImg;
			break;
		}
	}

	/* Keep the reads going while this leaf is loaded and returned */
	seq_scan_prefetch_leaves(scan);
	return result;
}
#endif

/*
 * Loads the leaf covering low into the page pool under its parent, which the
 * scan has just read the downlink from, and reads the leaf into leafImg as of
 * the scan's image CSN.  The parent is found by the scan's hint to it, so
 * the tree is not descended from the root for every leaf.  Returns false if
 * the leaf changed before it could be read.
 */
static bool
seq_scan_load_leaf_under_parent(BTreeSeqScan *scan, OBTreeFindPageContext *ctx,
								OTuple low, uint64 downlink, Pointer readImg)
{
	Pointer		key = O_TUPLE_IS_NULL(low) ? NULL : (Pointer) &low;
	BTreeKeyType kind = O_TUPLE_IS_NULL(low) ? BTreeKeyNone : BTreeKeyNonLeafKey;
	OInMemoryBlkno parentBlkno = OInvalidInMemoryBlkno;
	uint32		parentChangeCount = InvalidOPageChangeCount;
	OInMemoryBlkno blkno;
	uint32		changeCount;

	/* A parallel scan's internal page comes from shared memory, not a hint */
	if (!scan->poscan)
	{
		parentBlkno = scan->context.items[scan->context.index].blkno;
		parentChangeCount = scan->context.items[scan->context.index].pageChangeCount;
	}

	while (true)
	{
		OFindPageResult findResult PG_USED_FOR_ASSERTS_ONLY;
		OBtreePageFindItem *item;
		BTreeNonLeafTuphdr *hdr;
		Page		parent;

		init_page_find_context(ctx, scan->desc, COMMITSEQNO_INPROGRESS,
							   BTREE_PAGE_FIND_MODIFY |
							   BTREE_PAGE_FIND_DOWNLINK_LOCATION);
		if (OInMemoryBlknoIsValid(parentBlkno))
			findResult = refind_page(ctx, key, kind, 1,
									 parentBlkno, parentChangeCount);
		else
			findResult = find_page(ctx, key, kind, 1);
		Assert(findResult == OFindPageResultSuccess);

		item = &ctx->items[ctx->index];
		parent = O_GET_IN_MEMORY_PAGE(item->blkno);
		if (PAGE_GET_LEVEL(parent) != 1)
		{
			unlock_page(item->blkno);
			return false;
		}

		hdr = (BTreeNonLeafTuphdr *) BTREE_PAGE_LOCATOR_GET_ITEM(parent,
																 &item->locator);
		if (DOWNLINK_IS_ON_DISK(hdr->downlink))
		{
			/* Leaves the parent locked again, at the loaded downlink */
			if (readImg)
				load_page_from_image(ctx, readImg, downlink,
									 scan->checkpointNumber);
			else
				load_page(ctx);
			item = &ctx->items[ctx->index];
			parent = O_GET_IN_MEMORY_PAGE(item->blkno);
			hdr = (BTreeNonLeafTuphdr *) BTREE_PAGE_LOCATOR_GET_ITEM(parent,
																	 &item->locator);
		}

		if (DOWNLINK_IS_IN_IO(hdr->downlink))
		{
			int			ionum = DOWNLINK_GET_IO_LOCKNUM(hdr->downlink);

			unlock_page(item->blkno);
			wait_for_io_completion(ionum);
			parentBlkno = item->blkno;
			parentChangeCount = item->pageChangeCount;
			continue;
		}

		Assert(DOWNLINK_IS_IN_MEMORY(hdr->downlink));
		blkno = DOWNLINK_GET_IN_MEMORY_BLKNO(hdr->downlink);
		changeCount = DOWNLINK_GET_IN_MEMORY_CHANGECOUNT(hdr->downlink);
		unlock_page(item->blkno);
		break;
	}

	scan->leafImg = scan->leafImgBuf;
	if (o_btree_try_read_page(scan->desc, blkno, changeCount, scan->leafImg,
							  scan->context.imgReadCsn, NULL, BTreeKeyNone,
							  NULL, true, NULL) != ReadPageResultOK)
		return false;

	scan->hint.blkno = blkno;
	scan->hint.pageChangeCount = changeCount;
	return true;
}

/*
 * Reads an on-disk leaf through the tree, which loads it into the page pool
 * so the next scan finds it in memory, and then sets it up like a leaf read
 * from memory.  The leaf is found by the downlink's low key as it is now: one
 * that no longer covers the downlink's key range on either side gets its
 * range read through an iterator instead.
 */
static void
seq_scan_load_disk_leaf(BTreeSeqScan *scan, uint64 downlink)
{
	OBTreeFindPageContext *ctx = scan->leafLoadContext;
	OTuple		low = scan->keyRangeLow.tuple;
	bool		startsAtLow;
	Pointer		readImg = NULL;

	if (ctx == NULL)
		ctx = scan->leafLoadContext =
			MemoryContextAlloc(btree_seqscan_context,
							   sizeof(OBTreeFindPageContext));
#if PG_VERSION_NUM >= 180000
	if (scan->prefetchRing && !scan->poscan)
		readImg = seq_scan_prefetched_leaf(scan, downlink);
#endif
	if (!seq_scan_load_leaf_under_parent(scan, ctx, low, downlink, readImg))
	{
		OFindPageResult findResult PG_USED_FOR_ASSERTS_ONLY;

		init_page_find_context(ctx, scan->desc, scan->context.imgReadCsn,
							   BTREE_PAGE_FIND_IMAGE);
		if (O_TUPLE_IS_NULL(low))
			findResult = find_page(ctx, NULL, BTreeKeyNone, 0);
		else
			findResult = find_page(ctx, &low, BTreeKeyNonLeafKey, 0);
		Assert(findResult == OFindPageResultSuccess);
		scan->leafImg = scan->leafImgBuf;
		memcpy(scan->leafImg, ctx->img, ORIOLEDB_BLCKSZ);
		scan->hint.blkno = ctx->items[ctx->index].blkno;
		scan->hint.pageChangeCount = ctx->items[ctx->index].pageChangeCount;
	}
	scan->leafPartial.isPartial = false;
	scan->haveLastLeafKey = false;

	STOPEVENT(STOPEVENT_SCAN_DISK_PAGE,
			  btree_page_stopevent_params(scan->desc, scan->leafImg));

	/* Nothing on the leaf may come before the downlink's range */
	if (O_TUPLE_IS_NULL(low))
		startsAtLow = O_PAGE_IS(scan->leafImg, LEFTMOST);
	else
	{
		BTreePageItemLocator loc;
		OTuple		first;

		BTREE_PAGE_LOCATOR_FIRST(scan->leafImg, &loc);
		if (BTREE_PAGE_LOCATOR_IS_VALID(scan->leafImg, &loc))
		{
			BTREE_PAGE_READ_LEAF_TUPLE(first, scan->leafImg, &loc);
			startsAtLow = o_btree_cmp(scan->desc,
									  &first, BTreeKeyLeafTuple,
									  &low, BTreeKeyNonLeafKey) >= 0;
		}
		else
			startsAtLow = true;
	}
	if (!startsAtLow)
	{
		scan_make_iterator(scan, low, scan->keyRangeHigh.tuple);
		return;
	}

	/* ... nor stop short of it or go past it */
	check_in_memory_leaf_page(scan, low, scan->keyRangeHigh.tuple);
	if (scan->iter)
		return;

	seq_leaf_locator_start(scan);
	O_TUPLE_SET_NULL(scan->nextKey.tuple);
	load_first_historical_page(scan);
}

/*
 * Checks if a downlink's key range overlaps the scan's key range filter.
 * Returns:
 *   -1 if the downlink range is entirely before the scan range (skip it)
 *    0 if the downlink range overlaps the scan range (process it)
 *    1 if the downlink range is entirely after the scan range (scan is done)
 *
 * The downlink's key range is [keyRangeLow, keyRangeHigh).  The scan's
 * filter range is [scanLowBound, scanHighBound] with inclusivity encoded
 * in OBTreeValueBound.flags.
 */
static int
check_downlink_in_scan_range(BTreeSeqScan *scan, OTuple keyRangeLow,
							 OTuple keyRangeHigh)
{
	OBTreeKeyRange *scanRange = scan->scanRange;

	if (!scanRange)
		return 0;

	if (!O_TUPLE_IS_NULL(keyRangeHigh))
	{
		int			cmp;

		cmp = o_btree_cmp(scan->desc,
						  &keyRangeHigh, BTreeKeyNonLeafKey,
						  &scanRange->low, BTreeKeyBound);
		if (cmp < 0)
			return -1;
	}

	if (!O_TUPLE_IS_NULL(keyRangeLow))
	{
		int			cmp;

		cmp = o_btree_cmp(scan->desc,
						  &keyRangeLow, BTreeKeyNonLeafKey,
						  &scanRange->high, BTreeKeyBound);
		if (cmp > 0)
			return 1;
	}

	return 0;
}

/*
 * Does this side of the scan's qualification range constrain anything?
 *
 * The first unbounded key makes the whole bound infinite:
 * o_idx_cmp_key_bound_to_tuple() answers on it without looking at the rest.
 */
static inline bool
scan_range_side_is_open(OBTreeKeyBound *bound)
{
	return bound->nkeys == 0 ||
		(bound->keys[0].flags & O_VALUE_BOUND_UNBOUNDED) != 0;
}

/*
 * Checks if a page's entire key range is within the scan's qualification
 * range.  When this returns true, every tuple on the page is guaranteed to
 * be in range, so per-tuple checks can be skipped entirely.
 *
 * A page unbounded on one side (the leftmost or the rightmost page of the
 * tree) is still fully in range when the scan is unbounded on that side too,
 * which is the common case for a one-sided qualification such as "id > 100".
 */
static bool
page_fully_in_scan_range(BTreeSeqScan *scan, OTuple keyRangeLow,
						 OTuple keyRangeHigh)
{
	OBTreeKeyRange *scanRange = scan->scanRange;

	if (!scanRange)
		return false;

	if (!O_TUPLE_IS_NULL(keyRangeLow))
	{
		int			cmp;

		cmp = o_btree_cmp(scan->desc,
						  &keyRangeLow, BTreeKeyNonLeafKey,
						  &scanRange->low, BTreeKeyBound);
		if (cmp < 0)
			return false;
	}
	else if (!scan_range_side_is_open(&scanRange->low))
		return false;			/* page starts at -infinity, the scan does not */

	if (!O_TUPLE_IS_NULL(keyRangeHigh))
	{
		int			cmp;

		cmp = o_btree_cmp(scan->desc,
						  &keyRangeHigh, BTreeKeyNonLeafKey,
						  &scanRange->high, BTreeKeyBound);
		if (cmp > 0)
			return false;
	}
	else if (!scan_range_side_is_open(&scanRange->high))
		return false;			/* page ends at +infinity, the scan does not */

	return true;
}

/*
 * Checks if a leaf tuple is within the scan's qualification range.
 * Returns:
 *   -1 if the tuple is before the scan range (skip it)
 *    0 if the tuple is within the scan range (return it)
 *    1 if the tuple is after the scan range (see seq_scan_past_range())
 *
 * Inclusivity is encoded in OBTreeValueBound.flags, and o_btree_cmp
 * incorporates it into the comparison result automatically.
 *
 * Uses the enteredRange optimization: once the first tuple on the current
 * page passes the low-bound check, all subsequent key-ordered tuples only
 * need the high-bound check.
 */
static int
tuple_in_scan_range(BTreeSeqScan *scan, OTuple tuple)
{
	OBTreeKeyRange *scanRange = scan->scanRange;
	int			cmp;

	if (!scanRange)
		return 0;

	if (scan->scanDir == BackwardScanDirection)
	{
		/*
		 * Backward: tuples arrive in descending key order.  Skip tuples above
		 * the high bound until we enter the range, then finish once we drop
		 * below the low bound.
		 */
		if (!scan->enteredRange)
		{
			cmp = o_btree_cmp(scan->desc,
							  &tuple, BTreeKeyLeafTuple,
							  &scanRange->high, BTreeKeyBound);
			if (cmp > 0)
				return -1;
			scan->enteredRange = true;
		}

		cmp = o_btree_cmp(scan->desc,
						  &tuple, BTreeKeyLeafTuple,
						  &scanRange->low, BTreeKeyBound);
		if (cmp < 0)
			return 1;

		return 0;
	}

	if (!scan->enteredRange)
	{
		cmp = o_btree_cmp(scan->desc,
						  &tuple, BTreeKeyLeafTuple,
						  &scanRange->low, BTreeKeyBound);
		if (cmp < 0)
			return -1;
		scan->enteredRange = true;
	}

	cmp = o_btree_cmp(scan->desc,
					  &tuple, BTreeKeyLeafTuple,
					  &scanRange->high, BTreeKeyBound);
	if (cmp > 0)
		return 1;

	return 0;
}

/*
 * Called when tuple_in_scan_range() returns 1.  An ordered scan reads its
 * leaves in key order, so it is finished.  An unordered scan reads on-disk
 * leaves after the in-memory ones, in file order, so later leaves can still
 * hold keys in the range: drop the rest of the current leaf and its
 * historical image, and return false.
 */
static bool
seq_scan_past_range(BTreeSeqScan *scan)
{
	if (scan->ordered)
	{
		scan->status = BTreeSeqScanFinished;
		return true;
	}

	BTREE_PAGE_LOCATOR_SET_INVALID(&scan->leafLoc);
	scan->haveHistImg = false;
	return false;
}

/*
 * Validate, apply undo down to the scan snapshot's CSN, and fire the scan
 * stopevent for an on-disk leaf page just read into scan->leafImg.  The page
 * comes either from read_disk_leaf_into_img() or from the prefetch ring.
 */
static void
finish_disk_leaf_img(BTreeSeqScan *scan, uint64 downlinkLoc, CommitSeqNo csn,
					 OReadPageResult read_result)
{
	BTreePageHeader *header = (BTreePageHeader *) scan->leafImg;

	if (read_result != OReadPageResultOk)
	{
		if (read_result == OReadPageResultChecksumFailed)
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("invalid leaf page with file offset " UINT64_FORMAT " read from disk",
							DOWNLINK_GET_DISK_OFF(downlinkLoc))));
		else
			elog(ERROR, "can not read leaf page from disk");
	}

	/*
	 * Only a normal csn asks for a historical image.  COMMITSEQNO_INPROGRESS
	 * is 0, so without this test "header->csn >= csn" holds for every page
	 * and a scan on such a snapshot walks a page log it has no business in --
	 * o_btree_try_read_page() and load_first_historical_page() both make the
	 * same check.
	 */
	if (COMMITSEQNO_IS_NORMAL(csn) && header->csn >= csn)
		read_page_from_undo(scan->desc, scan->leafImg, header->undoLocation,
							csn, NULL, BTreeKeyNone, NULL);

	STOPEVENT(STOPEVENT_SCAN_DISK_PAGE,
			  btree_page_stopevent_params(scan->desc, scan->leafImg));
}

/*
 * Read one on-disk leaf page into scan->leafImg and apply undo down to the
 * scan snapshot's CSN.  Shared by the deferred, physically-sorted disk phase
 * (load_next_disk_leaf_page) and the inline ordered path (iterate_internal_
 * page): both need the exact same physical read + undo replay.
 */
static void
read_disk_leaf_into_img(BTreeSeqScan *scan, uint64 downlinkLoc, CommitSeqNo csn)
{
	FileExtent	extent;
	OReadPageResult read_result;

	scan->leafImg = scan->leafImgBuf;
	read_result = read_page_from_disk(scan->desc, scan->leafImg, downlinkLoc,
									  &extent);
	finish_disk_leaf_img(scan, downlinkLoc, csn, read_result);
}

/*
 * Position the leaf locator at the first tuple to emit for the current leaf,
 * honoring scan direction: leftmost for a forward scan, rightmost (TAIL, then
 * step back to the last valid item) for a backward scan.
 */
static inline void
seq_leaf_locator_start(BTreeSeqScan *scan)
{
	if (scan->scanDir == BackwardScanDirection)
		BTREE_PAGE_LOCATOR_LAST(scan->leafImg, &scan->leafLoc);
	else
		BTREE_PAGE_LOCATOR_FIRST(scan->leafImg, &scan->leafLoc);
}

/* Advance the leaf locator one tuple in scan direction. */
static inline void
seq_leaf_locator_advance(BTreeSeqScan *scan)
{
	if (scan->scanDir == BackwardScanDirection)
		BTREE_PAGE_LOCATOR_PREV(scan->leafImg, &scan->leafLoc);
	else
		BTREE_PAGE_LOCATOR_NEXT(scan->leafImg, &scan->leafLoc);
}

/*
 * Read the downlink at `loc` on internal `page` and its direction-independent
 * key range [low, high) for a backward walk, WITHOUT advancing loc.  The
 * leftmost item (offset 0) takes its low bound from the page's low key
 * (pageLokey/havePageLokey; -infinity on the leftmost page).
 */
static void
read_downlink_range_backward(BTreeSeqScan *scan, Page page,
							 BTreePageItemLocator *loc,
							 bool havePageLokey, OTuple pageLokey,
							 uint64 *downlink, OFixedKey *keyRangeLow,
							 OFixedKey *keyRangeHigh)
{
	BTreeNonLeafTuphdr *tuphdr;
	OTuple		tuple;
	BTreePageItemLocator next;

	BTREE_PAGE_READ_INTERNAL_ITEM(tuphdr, tuple, page, loc);
	*downlink = tuphdr->downlink;

	if (BTREE_PAGE_LOCATOR_GET_OFFSET(page, loc) > 0)
		copy_fixed_key(scan->desc, keyRangeLow, tuple);
	else if (havePageLokey)
		copy_fixed_key(scan->desc, keyRangeLow, pageLokey);
	else
		clear_fixed_key(keyRangeLow);

	next = *loc;
	BTREE_PAGE_LOCATOR_NEXT(page, &next);
	if (BTREE_PAGE_LOCATOR_IS_VALID(page, &next))
		copy_fixed_page_key(scan->desc, keyRangeHigh, page, &next);
	else if (!O_PAGE_IS(page, RIGHTMOST))
		copy_fixed_hikey(scan->desc, keyRangeHigh, page);
	else
		clear_fixed_key(keyRangeHigh);
}

/*
 * Load the level-1 page that continues a backward walk into `page` (a shared
 * parallel image, or scan->context.img when page == NULL for the serial
 * walk), position *outLoc at its rightmost downlink, and report the page's own
 * low key in *outLokey / *outHave.
 *
 *   - lokey NULL: descend to the rightmost level-1 page (walk start);
 *   - otherwise: step one page left by re-descending to `lokey` as a
 *     BTreeKeyPageHiKey (lands on the page whose hikey == lokey, i.e. the
 *     immediate left sibling), mirroring the iterator's backward step.
 *
 * The low key is the level-1 page's own low key, which the KEEP_LOKEY descent
 * establishes in context->lokey (LOKEY_EXISTS) at arbitrary tree depth: it is
 * the nearest ancestor separator to the left of the descent path.  A leftmost
 * descent (LOKEY_EXISTS unset) means the leftmost level-1 page (low bound
 * -infinity).  Returns false when the tree is a single leaf page (no level-1
 * page).
 */
static bool
load_prev_internal_page(BTreeSeqScan *scan, OTuple lokey, Page page,
						BTreePageItemLocator *outLoc, OffsetNumber *startOffset,
						OFixedKey *outLokey, bool *outHave)
{
	OFindPageResult findResult PG_USED_FOR_ASSERTS_ONLY;

	BTREE_PAGE_FIND_UNSET(&scan->context, FETCH);
	BTREE_PAGE_FIND_SET(&scan->context, IMAGE);
	scan->context.flags |= BTREE_PAGE_FIND_DOWNLINK_LOCATION |
		BTREE_PAGE_FIND_KEEP_LOKEY | BTREE_PAGE_FIND_KEEP_PARENT;

	if (O_TUPLE_IS_NULL(lokey))
		findResult = find_page(&scan->context, NULL, BTreeKeyRightmost, 1);
	else
		findResult = find_page(&scan->context, &lokey, BTreeKeyPageHiKey, 1);
	Assert(findResult == OFindPageResultSuccess);

	if (STOPEVENT_CONDITION(STOPEVENT_SEQ_SCAN_LOAD_INTERNAL_PAGE_FAIL,
							btree_int_page_load_stopevent_params(scan->desc,
																 O_TUPLE_IS_NULL(lokey))))
		elog(ERROR, "Debug condition: internal page load failed.");

	if (PAGE_GET_LEVEL(scan->context.img) != 1)
	{
		scan->isSingleLeafPage = true;
		return false;			/* single leaf page (no level-1 page) */
	}

	/*
	 * The KEEP_LOKEY descent to targetLevel == 1 stashes the target page's
	 * own low key in context->lokey and sets LOKEY_EXISTS; a fully-leftmost
	 * descent leaves it unset (low bound -infinity).  This is the recursive
	 * lokey and works at any tree height.
	 */
	if (BTREE_PAGE_FIND_IS(&scan->context, LOKEY_EXISTS))
	{
		copy_fixed_key(scan->desc, outLokey, scan->context.lokey.tuple);
		*outHave = true;
	}
	else
	{
		Assert(O_PAGE_IS(scan->context.img, LEFTMOST));
		*outHave = false;
	}

	if (page)
	{
		Assert(scan->poscan);
		memcpy(page, scan->context.img, ORIOLEDB_BLCKSZ);
	}
	else
		page = scan->context.img;

	BTREE_PAGE_LOCATOR_LAST(page, outLoc);
	*startOffset = BTREE_PAGE_LOCATOR_GET_OFFSET(page, outLoc);
	return true;
}

/*
 * Parallel backward downlink generator (phase 2c): the mirror of the forward
 * cooperative double-buffer walk.  CUR_PAGE is drained right-to-left; the
 * NEXT_PAGE buffer is prefetched with the *previous* level-1 page (re-descent
 * via the current page's low key, kept in the shared prevHikey field); the
 * walk terminates at the LEFTMOST level-1 page.
 */
static bool
get_prev_downlink_parallel(BTreeSeqScan *scan, uint64 *downlink,
						   OFixedKey *keyRangeLow, OFixedKey *keyRangeHigh)
{
	ParallelOScanDesc poscan = scan->poscan;

	while (true)
	{
		BTreeIntPageParallelData *curPage;
		BTreeIntPageParallelData *nextPage;
		BTreePageItemLocator loc;
		OFixedKey	lk;
		bool		haveLk;

		SpinLockAcquire(&poscan->intpageAccess);
		curPage = CUR_PAGE(poscan);
		nextPage = NEXT_PAGE(poscan);

		if (poscan->flags & O_PARALLEL_IS_SINGLE_LEAF_PAGE)
		{
			SpinLockRelease(&poscan->intpageAccess);
			scan->haveHistImg = false;
			BTREE_PAGE_LOCATOR_SET_INVALID(&scan->leafLoc);
			return false;
		}

		if (curPage->status == OParallelScanPageInvalid)
		{
			OffsetNumber startOffset;
			bool		loaded;

			Assert(nextPage->status == OParallelScanPageInvalid);

			if (poscan->flags & O_PARALLEL_FIRST_PAGE_LOADED)
			{
				/* Backward: the walk ends once the leftmost page is drained. */
				Assert(O_PAGE_IS(nextPage->img, LEFTMOST));
				SpinLockRelease(&poscan->intpageAccess);
				return false;
			}
			curPage->status = OParallelScanPageInProgress;
			LWLockAcquire(&poscan->intpageLoad, LW_EXCLUSIVE);
			SpinLockRelease(&poscan->intpageAccess);

			/* First page: rightmost descent (NULL step key). */
			{
				OTuple		nullKey;

				O_TUPLE_SET_NULL(nullKey);
				loaded = load_prev_internal_page(scan, nullKey, curPage->img,
												 &loc, &startOffset, &lk, &haveLk);
			}
			if (!loaded)
			{
				SpinLockAcquire(&poscan->intpageAccess);
				poscan->flags |= O_PARALLEL_IS_SINGLE_LEAF_PAGE;
				clear_fixed_key(keyRangeLow);
				clear_fixed_key(keyRangeHigh);
				SpinLockRelease(&poscan->intpageAccess);
				LWLockRelease(&poscan->intpageLoad);
				return false;
			}

			SpinLockAcquire(&poscan->intpageAccess);
			curPage->imgReadCsn = scan->context.imgReadCsn;
			curPage->startOffset = startOffset;
			curPage->offset = BTREE_PAGE_LOCATOR_GET_OFFSET(curPage->img, &loc);
			if (haveLk)
				copy_fixed_shmem_key(scan->desc, &curPage->prevHikey, lk.tuple);
			else
				clear_fixed_shmem_key(&curPage->prevHikey);
			curPage->status = OParallelScanPageValid;
			poscan->flags |= O_PARALLEL_FIRST_PAGE_LOADED;
			SpinLockRelease(&poscan->intpageAccess);
			LWLockRelease(&poscan->intpageLoad);
			continue;
		}
		else if (curPage->status == OParallelScanPageInProgress)
		{
			SpinLockRelease(&poscan->intpageAccess);

			/* Interruptible for the reason given in get_next_downlink(). */
			if (LWLockAcquireOrWait(&poscan->intpageLoad, LW_EXCLUSIVE))
				LWLockRelease(&poscan->intpageLoad);
			CHECK_FOR_INTERRUPTS();
			continue;
		}

		/* Prefetch the previous level-1 page into NEXT_PAGE. */
		if (nextPage->status == OParallelScanPageInvalid &&
			!O_PAGE_IS(curPage->img, LEFTMOST))
		{
			OffsetNumber startOffset;
			OFixedKey	stepKey;
			bool		loaded PG_USED_FOR_ASSERTS_ONLY;
			OTuple		curLokey = fixed_shmem_key_get_tuple(&curPage->prevHikey);

			/* A non-leftmost page must carry its low key. */
			Assert(!O_TUPLE_IS_NULL(curLokey));
			copy_fixed_key(scan->desc, &stepKey, curLokey);
			nextPage->status = OParallelScanPageInProgress;
			LWLockAcquire(&poscan->intpageLoad, LW_EXCLUSIVE);
			SpinLockRelease(&poscan->intpageAccess);

			loaded = load_prev_internal_page(scan, stepKey.tuple, nextPage->img,
											 &loc, &startOffset, &lk, &haveLk);
			Assert(loaded);

			SpinLockAcquire(&poscan->intpageAccess);
			nextPage->imgReadCsn = scan->context.imgReadCsn;
			nextPage->startOffset = startOffset;
			nextPage->offset = BTREE_PAGE_LOCATOR_GET_OFFSET(nextPage->img, &loc);
			if (haveLk)
				copy_fixed_shmem_key(scan->desc, &nextPage->prevHikey, lk.tuple);
			else
				clear_fixed_shmem_key(&nextPage->prevHikey);
			nextPage->status = OParallelScanPageValid;
			SpinLockRelease(&poscan->intpageAccess);
			LWLockRelease(&poscan->intpageLoad);
			continue;
		}

		BTREE_PAGE_OFFSET_GET_LOCATOR(curPage->img, curPage->offset, &loc);

		if (BTREE_PAGE_LOCATOR_IS_VALID(curPage->img, &loc))
		{
			OffsetNumber curOff = curPage->offset;
			OTuple		curLokey = fixed_shmem_key_get_tuple(&curPage->prevHikey);

			read_downlink_range_backward(scan, curPage->img, &loc,
										 !O_TUPLE_IS_NULL(curLokey), curLokey,
										 downlink, keyRangeLow, keyRangeHigh);

			/*
			 * Advance left.  Once offset 0 has been handed out, park the
			 * shared offset past the end so the next visitor sees an
			 * exhausted page and flips to NEXT_PAGE (OffsetNumber is
			 * unsigned, so we cannot step below 0).
			 */
			curPage->offset = (curOff > 0) ? (curOff - 1)
				: BTREE_PAGE_ITEMS_COUNT(curPage->img);
			scan->context.imgReadCsn = curPage->imgReadCsn;

			pg_atomic_fetch_add_u32(&poscan->downlinksWritersInProgress, 1);

			SpinLockRelease(&poscan->intpageAccess);
			return true;
		}
		else
		{
			curPage->status = OParallelScanPageInvalid;
			poscan->flags ^= O_PARALLEL_CURRENT_PAGE;
			SpinLockRelease(&poscan->intpageAccess);
		}
	}
}


/*
 * Iterates the internal page till we either:
 *  - Successfully read the next in-memory leaf page;
 *  - Made an iterator to read key range, which belongs to current downlink;
 *  - Reached the end of internal page.
 */
static bool
iterate_internal_page(BTreeSeqScan *scan)
{
	uint64		downlink = 0;

	scan->leafEntryKey = false;
	while (get_next_downlink(scan, &downlink, &scan->keyRangeLow, &scan->keyRangeHigh))
	{
		bool		valid_downlink = true;
		bool		published;

		/*
		 * Check if this downlink's key range overlaps the scan's
		 * qualification range.  Skip downlinks entirely before the scan
		 * range; abort the loop when we're past it.
		 */
		if (scan->scanRange)
		{
			int			rangeCheck;
			int			skipSide;
			int			doneSide;

			/*
			 * In a backward scan downlinks arrive in descending key order, so
			 * the roles of "before" and "after" the scan range are swapped:
			 * downlinks above the range come first and must be skipped, while
			 * the first downlink below the range means we are done.
			 */
			if (scan->scanDir == BackwardScanDirection)
			{
				skipSide = 1;	/* entirely after range: not reached yet */
				doneSide = -1;	/* entirely before range: past it */
			}
			else
			{
				skipSide = -1;	/* entirely before range: not reached yet */
				doneSide = 1;	/* entirely after range: past it */
			}

			rangeCheck = check_downlink_in_scan_range(scan,
													  scan->keyRangeLow.tuple,
													  scan->keyRangeHigh.tuple);
			if (rangeCheck == skipSide)
			{
				/*
				 * Downlink is outside scan range on the not-reached side:
				 * skip
				 */
				if (scan->poscan)
					pg_atomic_fetch_sub_u32(&scan->poscan->downlinksWritersInProgress, 1);
				continue;
			}
			else if (rangeCheck == doneSide)
			{
				/* Downlink is past the scan range: we're done */
				if (scan->poscan)
					pg_atomic_fetch_sub_u32(&scan->poscan->downlinksWritersInProgress, 1);
				break;
			}

			/*
			 * Downlink overlaps scan range.  Check if it is fully contained —
			 * if so, per-tuple range checks can be skipped for all tuples on
			 * this page.
			 */
			scan->pageFullyInRange =
				page_fully_in_scan_range(scan,
										 scan->keyRangeLow.tuple,
										 scan->keyRangeHigh.tuple);
		}
		else
			scan->pageFullyInRange = false;

		scan->enteredRange = false;

		/* The downlink was picked for a wanted key, so the range has one */
		if (scan->haveEntryKey)
			valid_downlink = true;
		else if (scan->cb && scan->cb->isRangeValid)
			valid_downlink = scan->cb->isRangeValid(scan->keyRangeLow.tuple, scan->keyRangeHigh.tuple,
													scan->arg);
		else if (scan->needSampling)
		{
			if (scan->samplingNumber < scan->samplingNext)
			{
				valid_downlink = false;
			}
			else
			{
				if (BlockSampler_HasMore(scan->sampler))
					scan->samplingNext = BlockSampler_Next(scan->sampler);
				else
					scan->samplingNext = InvalidBlockNumber;
			}
			scan->samplingNumber++;
		}

		if (valid_downlink)
		{
			if (DOWNLINK_IS_ON_DISK(downlink))
			{
				if (scan->cacheLeaves)
				{
					if (scan->poscan)
						pg_atomic_fetch_sub_u32(&scan->poscan->downlinksWritersInProgress, 1);
					seq_scan_load_disk_leaf(scan, downlink);
					return true;
				}

				if (scan->ordered)
				{
					if (scan->poscan)
						pg_atomic_fetch_sub_u32(&scan->poscan->downlinksWritersInProgress, 1);

					/*
					 * Ordered scan: read the on-disk leaf right here, in key
					 * order, instead of deferring it to the physically-sorted
					 * disk phase.  Set the leaf up exactly like an in-memory
					 * leaf and return so btree_seq_scan_getnext_internal()
					 * emits its tuples before advancing to the next downlink.
					 * The downlink already passed the scan-range check above,
					 * so no range-skip loop is needed here.
					 */
					read_disk_leaf_into_img(scan, downlink,
											scan->context.imgReadCsn);
					scan->leafPartial.isPartial = false;
					scan->haveLastLeafKey = false;
					scan->enteredRange = false;
					seq_leaf_locator_start(scan);
					scan->hint.blkno = OInvalidInMemoryBlkno;
					scan->hint.pageChangeCount = InvalidOPageChangeCount;
					O_TUPLE_SET_NULL(scan->nextKey.tuple);
					load_first_historical_page(scan);
					return true;
				}

				published = add_on_disk_downlink(scan, downlink,
												 scan->context.imgReadCsn,
												 scan->pageFullyInRange);

				/*
				 * Stay a writer until the downlink is in the shared array:
				 * switch_to_disk_scan() sorts it once the count drops to
				 * zero, and a downlink published after that is never read.
				 */
				if (scan->poscan)
					pg_atomic_fetch_sub_u32(&scan->poscan->downlinksWritersInProgress, 1);

				/*
				 * The shared array is gone: the scan is over for us, so the
				 * downlink is not needed, see attach_downlinks_dsm().
				 */
				if (!published)
					break;
			}
			else if (DOWNLINK_IS_IN_MEMORY(downlink))
			{
				ReadPageResult result;
				PartialPageState *leafPartial = NULL;

				if (scan->poscan)
					pg_atomic_fetch_sub_u32(&scan->poscan->downlinksWritersInProgress, 1);

				if (scan->fetch)
				{
					/*
					 * Read the leaf partially: only the chunks the bitmap's
					 * key-driven walk actually visits are copied from the
					 * live shared page (on demand, via
					 * seq_leaf_partial_ensure).
					 */
					scan->leafPartial.isPartial = true;
					scan->leafPartial.hikeysChunkIsLoaded = false;
					scan->leafPartial.itemOnlyChunk = -1;
					memset(scan->leafPartial.chunkIsLoaded, 0,
						   sizeof(scan->leafPartial.chunkIsLoaded));
					scan->leafPartialFailed = false;
					scan->haveLastLeafKey = false;
					leafPartial = &scan->leafPartial;
				}

				scan->leafImg = scan->leafImgBuf;
				result = o_btree_try_read_page(scan->desc,
											   DOWNLINK_GET_IN_MEMORY_BLKNO(downlink),
											   DOWNLINK_GET_IN_MEMORY_CHANGECOUNT(downlink),
											   scan->leafImg,
											   scan->context.imgReadCsn,
											   NULL,
											   BTreeKeyNone,
											   leafPartial,
											   true,
											   NULL);

				if (result == ReadPageResultOK)
				{
					check_in_memory_leaf_page(scan, scan->keyRangeLow.tuple, scan->keyRangeHigh.tuple);
					if (scan->iter)
						return true;

					/*
					 * A leaf carrying historical/undo data is read whole: the
					 * historical merge in btree_seq_scan_getnext_internal()
					 * and load_first_historical_page() walk leaf items
					 * directly and seed histImg with the full page.
					 * o_btree_try_read_page() already materialized the page
					 * for its own undo replay when imgReadCsn required it;
					 * materialize explicitly against the scan snapshot too so
					 * a partial image never reaches those paths.  A
					 * concurrent change during materialization falls back to
					 * an iterator over the current key range.
					 */
					if (leafPartial && scan->leafPartial.isPartial &&
						COMMITSEQNO_IS_NORMAL(scan->oSnapshot.csn) &&
						((BTreePageHeader *) scan->leafImg)->csn >= scan->oSnapshot.csn)
					{
						if (!partial_load_full_page(&scan->leafPartial, scan->leafImg))
						{
							scan_make_iterator(scan, scan->keyRangeLow.tuple,
											   scan->keyRangeHigh.tuple);
							Assert(scan->iter);
							return true;
						}
					}

					scan->hint.blkno = DOWNLINK_GET_IN_MEMORY_BLKNO(downlink);
					scan->hint.pageChangeCount = DOWNLINK_GET_IN_MEMORY_CHANGECOUNT(downlink);
					seq_leaf_locator_start(scan);
					O_TUPLE_SET_NULL(scan->nextKey.tuple);
					load_first_historical_page(scan);

					/*
					 * The leaf holds no wanted key below entryKey, so its
					 * walk can start from there.  Not with a historical
					 * image, whose walk apply_next_key() merges with the
					 * leaf's.
					 */
					if (scan->haveEntryKey && !scan->haveHistImg &&
						BTREE_PAGE_LOCATOR_IS_VALID(scan->leafImg, &scan->leafLoc))
					{
						copy_fixed_key(scan->desc, &scan->nextKey,
									   scan->entryKey.tuple);
						if (scan->typedKeyOid != InvalidOid &&
							!seq_scan_key_int(scan, scan->nextKey.tuple,
											  &scan->nextKeyInt))
							scan->typedKeyOid = InvalidOid;
						scan->leafEntryKey = true;
					}
					return true;
				}
				else
				{
					elog(DEBUG3, "scan_make_iterator 3");
					scan_make_iterator(scan, scan->keyRangeLow.tuple, scan->keyRangeHigh.tuple);
					Assert(scan->iter);
					return true;
				}
			}
			else if (DOWNLINK_IS_IN_IO(downlink))
			{
				/*
				 * Downlink has currently IO in-progress.  Wait for IO
				 * completion and refind this downlink.
				 */
				int			ionum = DOWNLINK_GET_IO_LOCKNUM(downlink);

				if (scan->poscan)
					pg_atomic_fetch_sub_u32(&scan->poscan->downlinksWritersInProgress, 1);

				wait_for_io_completion(ionum);

				elog(DEBUG3, "DOWNLINK_IS_IN_IO");
				scan_make_iterator(scan, scan->keyRangeLow.tuple, scan->keyRangeHigh.tuple);
				Assert(scan->iter);
				return true;
			}
		}
		else if (scan->poscan)
		{
			pg_atomic_fetch_sub_u32(&scan->poscan->downlinksWritersInProgress, 1);
		}
	}

	if (scan->iter)
		return true;

	elog(DEBUG3, "Worker %d iterate_internal_page complete", scan->workerNumber);
	return false;
}

/*
 * Claim the next on-disk downlink from either the serial scan's local array
 * or the parallel scan's shared atomic counter.  Returns false when there are
 * no more downlinks to process.
 */
static bool
claim_next_disk_downlink(BTreeSeqScan *scan, BTreeSeqScanDiskDownlink *out)
{
	ParallelOScanDesc poscan = scan->poscan;

	if (!poscan)
	{
		if (scan->downlinkIndex >= scan->downlinksCount)
			return false;
		*out = scan->diskDownlinks[scan->downlinkIndex++];
	}
	else
	{
		uint64		index;

		/* The shared array is gone: nothing is left to read. */
		if (scan->dsmSeg == NULL)
			return false;

		index = pg_atomic_fetch_add_u64(&poscan->downlinkIndex, 1);

		if (index >= pg_atomic_read_u64(&poscan->downlinksCount))
		{
			if (scan->dsmSeg)
			{
				dsm_detach(scan->dsmSeg);
				scan->dsmSeg = NULL;
			}
			return false;
		}
		*out = ((BTreeSeqScanDiskDownlink *) dsm_segment_address(scan->dsmSeg))[index];
	}
	return true;
}

#if PG_VERSION_NUM >= 180000
/*
 * Point scan->leafImg at the next disk leaf in the prefetch ring, first
 * topping the ring up to its depth.  The ring holds the page until the next
 * one is taken, which saves copying it.  Returns false when there are no
 * more downlinks to process.
 */
static bool
consume_prefetched_disk_leaf(BTreeSeqScan *scan,
							 BTreeSeqScanDiskDownlink *downlink)
{
	BTreePrefetchRing *ring = scan->prefetchRing;
	int			depth = btree_prefetch_ring_depth(ring);
	OReadPageResult read_result;

	if (btree_prefetch_ring_needs_refill(ring))
	{
		while (btree_prefetch_ring_inflight(ring) < depth)
		{
			BTreeSeqScanDiskDownlink claimed;

			if (!claim_next_disk_downlink(scan, &claimed))
				break;
			(void) btree_prefetch_ring_submit(ring, scan->desc,
											  claimed.downlink, claimed.csn,
											  claimed.fullyInRange);
		}
	}

	if (!btree_prefetch_ring_consume_ref(ring, scan->desc, &scan->leafImg,
										 &downlink->downlink, &downlink->csn,
										 &downlink->fullyInRange, &read_result))
	{
		scan->leafImg = scan->leafImgBuf;
		return false;
	}

	finish_disk_leaf_img(scan, downlink->downlink, downlink->csn, read_result);
	return true;
}
#endif

static bool
load_next_disk_leaf_page(BTreeSeqScan *scan)
{
	BTreeSeqScanDiskDownlink downlink;

	/*
	 * Loop to skip disk pages that are entirely before the scan range. Each
	 * iteration claims and reads one page; if the page's hikey shows it is
	 * before the qualification bounds, we advance and try again.
	 */
	do
	{
#if PG_VERSION_NUM >= 180000
		if (scan->prefetchRing)
		{
			if (!consume_prefetched_disk_leaf(scan, &downlink))
				return false;
		}
		else
#endif
		{
			if (!claim_next_disk_downlink(scan, &downlink))
				return false;
			read_disk_leaf_into_img(scan, downlink.downlink, downlink.csn);
		}

		/*
		 * If a scan range filter is active, check whether this disk page's
		 * key range overlaps the qualification bounds.  For a non-rightmost
		 * page, the hikey is the upper bound of all tuples on the page.  If
		 * hikey < scanLowKey, the page is entirely before the scan range;
		 * skip it and try the next page.  (Rightmost pages have no hikey, so
		 * we can't skip them here — tuple-level filtering will handle it.)
		 */
		if (scan->scanRange &&
			!O_PAGE_IS(scan->leafImg, RIGHTMOST))
		{
			OTuple		hikey;
			int			cmp;

			BTREE_PAGE_GET_HIKEY(hikey, scan->leafImg);
			cmp = o_btree_cmp(scan->desc,
							  &hikey, BTreeKeyNonLeafKey,
							  &scan->scanRange->low, BTreeKeyBound);
			if (cmp < 0)
				continue;		/* page entirely before scan range */
		}

		/* Page overlaps the scan range or no filter is active */
		break;
	} while (true);

	/*
	 * A disk leaf image is always whole, so any partial-read state left over
	 * from a previous in-memory leaf must not leak into it (it would make
	 * seq_leaf_partial_ensure() re-read chunks from a stale source).
	 */
	scan->leafPartial.isPartial = false;
	scan->haveLastLeafKey = false;
	scan->pageFullyInRange = downlink.fullyInRange;
	scan->enteredRange = false;

	BTREE_PAGE_LOCATOR_FIRST(scan->leafImg, &scan->leafLoc);
	scan->hint.blkno = OInvalidInMemoryBlkno;
	scan->hint.pageChangeCount = InvalidOPageChangeCount;
	O_TUPLE_SET_NULL(scan->nextKey.tuple);
	load_first_historical_page(scan);
	return true;
}

static inline bool
single_leaf_page_rel(BTreeSeqScan *scan)
{
	if (scan->poscan)
		return (scan->poscan->flags & O_PARALLEL_IS_SINGLE_LEAF_PAGE) != 0;
	else
		return scan->isSingleLeafPage;
}

static void
init_checkpoint_number(BTreeSeqScan *scan)
{
	uint32		checkpointNumberBefore,
				checkpointNumberAfter;
	bool		checkpointConcurrent;
	BTreeMetaPage *metaPage;
	BTreeDescr *desc = scan->desc;

	/*
	 * Register against the tree's current meta page, under a pin that keeps
	 * it the current one while we do.  Counting a scan into a page that
	 * belongs to another tree now is issue #1133; counting it into one on its
	 * way out loses the answer can_use_checkpoint_extents() needs.
	 *
	 * A refused pin means the tree is gone or going: drop what the descriptor
	 * names and load it again, which is what find_page() does when a change
	 * count does not match.  A temporary tree lives in a backend-local pool
	 * and is nobody else's to evict.
	 */
	o_btree_load_shmem_pinned(desc);

	metaPage = BTREE_GET_META(scan->desc);

	START_CRIT_SECTION();

	/*
	 * Get the checkpoint number for the scan.  There is race condition with
	 * concurrent switching tree to the next checkpoint.  So, we have to
	 * workaround this with recheck-retry loop,
	 */
	checkpointNumberBefore = get_cur_checkpoint_number(&desc->oids, desc->type,
													   &checkpointConcurrent);
	while (true)
	{
		(void) pg_atomic_fetch_add_u32(&metaPage->numSeqScans[checkpointNumberBefore % NUM_SEQ_SCANS_ARRAY_SIZE], 1);
		checkpointNumberAfter = get_cur_checkpoint_number(&desc->oids, desc->type,
														  &checkpointConcurrent);
		if (checkpointNumberAfter == checkpointNumberBefore)
		{
			scan->checkpointNumber = checkpointNumberBefore;
			scan->registeredMetaPageBlkno = desc->rootInfo.metaPageBlkno;
			scan->registeredMetaPageChangeCount = desc->rootInfo.metaPageChangeCount;
			scan->checkpointNumberSet = true;
			break;
		}
		(void) pg_atomic_fetch_sub_u32(&metaPage->numSeqScans[checkpointNumberBefore % NUM_SEQ_SCANS_ARRAY_SIZE], 1);
		checkpointNumberBefore = checkpointNumberAfter;
	}
	END_CRIT_SECTION();

	/*
	 * The count carries on from here without the pin: a meta page with
	 * registrations against it is marked toBeFreedOnSeqScanRelease rather
	 * than freed, so the last scan to leave is the one that frees it.
	 */
	btree_unpin_meta_page();
}

/*
 * Params for STOPEVENT_SEQ_SCAN_PARALLEL_JOIN and
 * STOPEVENT_SEQ_SCAN_DSM_CREATE_FAIL: which tree the parallel scan is over.
 */
static Jsonb *
btree_parallel_join_stopevent_params(BTreeDescr *desc)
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

/*
 * Should the scan bring the leaves it finds on disk into the page pool?  A
 * plain scan reads them into its private image and leaves them there, which
 * keeps a large table from flushing the pool -- but a table that fits the
 * pool easily is then read from disk again by every scan.  Like heap's
 * bulk-read strategy, cache a tree that takes at most a quarter of the pool.
 *
 * Only plain scans: a bitmap or sampling scan reads part of the leaves, and
 * an ordered one reads them inline already.
 */
static bool
seq_scan_should_cache_leaves(BTreeSeqScan *scan)
{
	BTreeDescr *desc = scan->desc;

	if (scan->ordered || scan->fetch || scan->needSampling || scan->cb)
		return false;
	return TREE_NUM_LEAF_PAGES(desc) <= ppool_size(desc->ppool) / 4;
}

static void
init_btree_seq_scan(BTreeSeqScan *scan)
{
	ParallelOScanDesc poscan = scan->poscan;
	BlockSampler sampler = scan->sampler;
	BTreeDescr *desc = scan->desc;

	if (poscan)
	{
		STOPEVENT(STOPEVENT_SEQ_SCAN_PARALLEL_JOIN,
				  btree_parallel_join_stopevent_params(desc));

		/*
		 * Scan worker numbers are assigned by the order of workers init of
		 * local seqscan. In case of call seqscan in an index build worker,
		 * the numbers of scan workers, and who is a scan leader is not
		 * related to index build leader (who merges workers sort results
		 * after all workers completed their scans).
		 */
		SpinLockAcquire(&poscan->workerStart);
#ifdef USE_ASSERT_CHECKING
		for (scan->workerNumber = 0; poscan->worker_active[scan->workerNumber] == true; scan->workerNumber++)
		{
		}

		poscan->worker_active[scan->workerNumber] = true;
		poscan->nworkers = scan->workerNumber + 1;
#else
		scan->workerNumber = poscan->nworkers;
		poscan->nworkers++;
#endif
		if (scan->workerNumber == 0)
		{
			Assert(!(poscan->flags & O_PARALLEL_LEADER_STARTED));
			poscan->flags |= O_PARALLEL_LEADER_STARTED;
		}
		SpinLockRelease(&poscan->workerStart);

		/*
		 * Scan leader.  init_checkpoint_number() and dsm_create() can raise
		 * an error (dsm_create() does when /dev/shm is out of space), so they
		 * run after workerStart is released: an error does not release a
		 * spinlock, and the participants still to take a number would spin on
		 * it until "stuck spinlock".  The others wait below for
		 * O_PARALLEL_DSM_CREATED.
		 */
		if (scan->workerNumber == 0)
		{
			uint32		numLeafPages;
			uint64		allocSize;

			init_checkpoint_number(scan);

			/*
			 * Create a shared DSM segment for on-disk downlinks upfront,
			 * sized to hold as many downlinks as there are leaf pages in the
			 * tree.
			 */
			numLeafPages = TREE_NUM_LEAF_PAGES(desc);
			if (numLeafPages < 16)
				numLeafPages = 16;
			allocSize = MAXALIGN((uint64) numLeafPages * sizeof(BTreeSeqScanDiskDownlink));
			if (STOPEVENT_CONDITION(STOPEVENT_SEQ_SCAN_DSM_CREATE_FAIL,
									btree_parallel_join_stopevent_params(desc)))
				elog(ERROR, "Debug condition: parallel scan DSM creation failed.");
			scan->dsmSeg = dsm_create(allocSize, DSM_CREATE_NULL_IF_MAXSEGMENTS);
			if (scan->dsmSeg == NULL)
				ereport(ERROR,
						(errcode(ERRCODE_INSUFFICIENT_RESOURCES),
						 errmsg("parallel scan failed: too many dynamic shared memory segments")));
			poscan->dsmHandle = dsm_segment_handle(scan->dsmSeg);
			poscan->dsmAllocated = numLeafPages;
			pg_write_barrier();
			poscan->flags |= O_PARALLEL_DSM_CREATED;
		}

		/* Non-leader workers: wait for DSM creation and attach */
		Assert(scan->workerNumber >= 0);
		if (scan->workerNumber > 0)
		{
			while (!(poscan->flags & O_PARALLEL_DSM_CREATED))
			{
				pg_usleep(100L);
				CHECK_FOR_INTERRUPTS();
			}
			pg_read_barrier();
			if (poscan->dsmHandle)
				scan->dsmSeg = dsm_attach(poscan->dsmHandle);

			/*
			 * The leader, and everyone else who attached, are done and the
			 * segment is destroyed, see attach_downlinks_dsm().  Joining now
			 * would only find an empty scan.
			 */
			if (scan->dsmSeg == NULL)
			{
				scan->status = BTreeSeqScanFinished;
				scan->initialized = true;
				return;
			}
		}

		elog(DEBUG3, "init_btree_seq_scan. %s %d started", poscan ? "Parallel worker" : "Worker", scan->workerNumber);
	}
	else
	{
		scan->workerNumber = -1;
		init_checkpoint_number(scan);
	}

	if (sampler)
	{
		scan->needSampling = true;
		if (BlockSampler_HasMore(scan->sampler))
			scan->samplingNext = BlockSampler_Next(scan->sampler);
		else
			scan->samplingNext = InvalidBlockNumber;
	}
	else
	{
		scan->needSampling = false;
		scan->samplingNext = InvalidBlockNumber;
	}

	O_TUPLE_SET_NULL(scan->nextKey.tuple);

	/*
	 * Descend with COMMITSEQNO_INPROGRESS so leaf pages come back live rather
	 * than rolled back to the snapshot csn through page-level undo.  A
	 * sequential scan produces the snapshot view itself: it reconstructs the
	 * historical page in load_first_historical_page() and merges it with the
	 * live one, and that merge is the only thing that keeps this
	 * transaction's own uncommitted versions in the result.  Handing it an
	 * already rolled-back image leaves nothing to merge them back from --
	 * which is exactly what happened when the whole tree is a single leaf
	 * page and the descent's image *is* the scan.  Internal pages are
	 * unaffected: o_btree_read_page() only applies page-level undo to leaves.
	 */
	init_page_find_context(&scan->context, desc, COMMITSEQNO_INPROGRESS,
						   BTREE_PAGE_FIND_IMAGE |
						   BTREE_PAGE_FIND_KEEP_LOKEY |
						   (sampler ? 0 : BTREE_PAGE_FIND_READ_CSN));

	/*
	 * Every page read below is made at context.imgReadCsn, which READ_CSN
	 * fills in from the image actually read -- a normal csn, even though this
	 * scan runs on COMMITSEQNO_INPROGRESS.  That is what sends the leaf reads
	 * into the page log.  A sampling scan must stay out of it: ANALYZE drops
	 * its hold on that log so a minutes-long sample does not pin the ring, so
	 * the images are free to go.  Leave the csn non-normal for it, and every
	 * read -- in memory or from disk -- takes the live page instead. Sampling
	 * may then see a row or two it would not have seen at its snapshot, which
	 * is of no consequence to a sample.
	 */
	scan->context.imgReadCsn = COMMITSEQNO_INPROGRESS;
	clear_fixed_key(&scan->prevHikey);
	clear_fixed_key(&scan->keyRangeHigh);
	clear_fixed_key(&scan->keyRangeLow);
	scan->isSingleLeafPage = false;
	o_btree_load_shmem(desc);
	scan->cacheLeaves = seq_scan_should_cache_leaves(scan);
	if (!iterate_internal_page(scan) && !single_leaf_page_rel(scan))
	{
		switch_to_disk_scan(scan);
		if (!load_next_disk_leaf_page(scan))
			scan->status = BTreeSeqScanFinished;
	}

	scan->initialized = true;
}

static BTreeSeqScan *
make_btree_seq_scan_internal(BTreeDescr *desc, OSnapshot *oSnapshot,
							 BTreeSeqScanCallbacks *cb, void *arg,
							 BlockSampler sampler, ParallelOScanDesc poscan)
{
	BTreeSeqScan *scan = (BTreeSeqScan *) MemoryContextAlloc(btree_seqscan_context,
															 sizeof(BTreeSeqScan));

	scan->poscan = poscan;
	scan->desc = desc;
	scan->leafImg = scan->leafImgBuf;
	scan->descrPinned = !IS_SYS_TREE_OIDS(desc->oids);
	if (scan->descrPinned)
		((OIndexDescr *) desc->arg)->refcnt++;
	scan->oSnapshot = *oSnapshot;
	scan->status = BTreeSeqScanInMemory;
	scan->allocatedDownlinks = 16;
	scan->downlinksCount = 0;
	scan->downlinkIndex = 0;
	scan->cacheLeaves = false;
	scan->leafLoadContext = NULL;
	scan->batch = NULL;
	scan->batchLimit = SEQ_SCAN_SMALL_BATCH;
	scan->diskDownlinks = (BTreeSeqScanDiskDownlink *) MemoryContextAlloc(btree_seqscan_context,
																		  sizeof(scan->diskDownlinks[0]) * scan->allocatedDownlinks);
	scan->mctx = CurrentMemoryContext;
	scan->iter = NULL;
	scan->cb = cb;
	scan->arg = arg;

	/*
	 * A bitmap scan (callbacks with getNextKey) that isn't parallel drives a
	 * key-directed walk of each leaf, so we can read leaves partially.  See
	 * the comment on BTreeSeqScan.fetch.
	 */
	scan->fetch = (cb != NULL && cb->getNextKey != NULL && poscan == NULL);
	seq_scan_init_typed_key(scan);
	scan->leafPartial.isPartial = false;
	scan->leafPartial.src = NULL;
	scan->leafPartialFailed = false;
	scan->haveLastLeafKey = false;
	scan->iterSkipKey = false;
	scan->intPartialFailed = false;
	scan->haveIntResumeKey = false;
	scan->havePendingKey = false;
	scan->haveEntryKey = false;
	scan->leafEntryKey = false;

	scan->firstPageIsLoaded = false;
	scan->intStartOffset = 0;
	scan->samplingNumber = 0;
	scan->sampler = sampler;
	scan->dsmSeg = NULL;
	scan->initialized = false;
	scan->checkpointNumberSet = false;
	scan->registeredMetaPageBlkno = OInvalidInMemoryBlkno;
	scan->registeredMetaPageChangeCount = 0;
	scan->haveHistImg = false;
	BTREE_PAGE_LOCATOR_SET_INVALID(&scan->leafLoc);

	scan->scanRange = NULL;
	scan->pageFullyInRange = false;
	scan->enteredRange = false;

	scan->ordered = false;
	scan->scanDir = ForwardScanDirection;
#ifdef USE_ASSERT_CHECKING
	scan->haveOrderedPrev = false;
#endif

#if PG_VERSION_NUM >= 180000
	if (btree_prefetch_depth > 0)
		scan->prefetchRing = btree_prefetch_ring_create(btree_prefetch_depth,
														btree_seqscan_context);
	else
		scan->prefetchRing = NULL;
	scan->leafQueue = NULL;
	scan->leafQueueHead = scan->leafQueueLen = 0;
	scan->prefetchGen = 0;
#endif
	scan->intPageGen = 0;

	dlist_push_tail(&listOfScans, &scan->listNode);
	scan->resowner = NULL;
#if PG_VERSION_NUM >= 170000
	ResourceOwnerEnlarge(CurrentResourceOwner);
#endif
	ResourceOwnerRememberBTreeSeqScan(CurrentResourceOwner, scan);
	scan->resowner = CurrentResourceOwner;

	return scan;
}

BTreeSeqScan *
make_btree_seq_scan(BTreeDescr *desc, OSnapshot *oSnapshot, void *poscan)
{
	return make_btree_seq_scan_internal(desc, oSnapshot, NULL, NULL, NULL, poscan);
}

/*
 * Keeps the on-disk image of the tree's current checkpoint from being
 * overwritten, the way a sequential scan reading it does, without reading
 * anything.  *chkpNum is that checkpoint.  Release with free_btree_seq_scan().
 */
BTreeSeqScan *
btree_hold_checkpoint_image(BTreeDescr *desc, uint32 *chkpNum)
{
	BTreeSeqScan *scan = make_btree_seq_scan_internal(desc,
													  &o_in_progress_snapshot,
													  NULL, NULL, NULL, NULL);

	init_checkpoint_number(scan);
	*chkpNum = scan->checkpointNumber;
	return scan;
}

BTreeSeqScan *
make_btree_seq_scan_cb(BTreeDescr *desc, OSnapshot *oSnapshot,
					   BTreeSeqScanCallbacks *cb, void *arg)
{
	return make_btree_seq_scan_internal(desc, oSnapshot, cb, arg, NULL, NULL);
}

/*
 * Parallel variant of make_btree_seq_scan_cb(): the callback-pruned scan runs
 * cooperatively across workers via `poscan`.  The bitmap-directed partial-leaf
 * "fetch" optimization is disabled in this mode (see BTreeSeqScan.fetch); the
 * scan still skips whole downlinks/pages via the isRangeValid callback, and
 * each worker independently tests the tuples of its share.
 */
BTreeSeqScan *
make_btree_seq_scan_cb_parallel(BTreeDescr *desc, OSnapshot *oSnapshot,
								BTreeSeqScanCallbacks *cb, void *arg,
								void *poscan)
{
	return make_btree_seq_scan_internal(desc, oSnapshot, cb, arg, NULL, poscan);
}

BTreeSeqScan *
make_btree_sampling_scan(BTreeDescr *desc, BlockSampler sampler)
{
	return make_btree_seq_scan_internal(desc, &o_in_progress_snapshot,
										NULL, NULL, sampler, NULL);
}

static OTuple
btree_seq_scan_get_tuple_from_iterator(BTreeSeqScan *scan,
									   CommitSeqNo *tupleCsn,
									   BTreeLocationHint *hint)
{
	OTuple		result;
	bool		backward = scan->scanDir == BackwardScanDirection;

	while (true)
	{
		if (!O_TUPLE_IS_NULL(scan->iterEnd))
			result = o_btree_iterator_fetch(scan->iter, tupleCsn,
											&scan->iterEnd, BTreeKeyNonLeafKey,
											backward, hint);
		else
			result = o_btree_iterator_fetch(scan->iter, tupleCsn,
											NULL, BTreeKeyNone,
											false, hint);

		/* Skip the backward high key or the partial-read resume key. */
		if (scan->iterSkipKey && !O_TUPLE_IS_NULL(result))
		{
			int			cmp = o_btree_cmp(scan->desc, &result, BTreeKeyLeafTuple,
										  &scan->iterStart.tuple, BTreeKeyNonLeafKey);

			if (backward ? cmp >= 0 : cmp <= 0)
			{
				pfree(result.data);
				continue;
			}
		}
		scan->iterSkipKey = false;

		/*
		 * The iterator covers the key range of a downlink, which may stick
		 * out of the scan's qualification range just like a leaf read
		 * directly.  A row past the range ends the iterator only.  The scan
		 * itself ends on a downlink past the range: the iterator might not
		 * read at the scan's current position, see load_next_internal_page().
		 */
		if (!O_TUPLE_IS_NULL(result) &&
			scan->scanRange && !scan->pageFullyInRange)
		{
			int			rangeCheck = tuple_in_scan_range(scan, result);

			if (rangeCheck == -1)
			{
				pfree(result.data);
				continue;
			}
			if (rangeCheck == 1)
			{
				pfree(result.data);
				O_TUPLE_SET_NULL(result);
			}
		}
		break;
	}

	if (O_TUPLE_IS_NULL(result))
	{
		btree_iterator_free(scan->iter);
		scan->iter = NULL;
		scan->haveHistImg = false;
	}
	return result;
}

/*
 * Enable integer comparison of bitmap keys if the index is a primary one with
 * a single ascending int4 or int8 key column in the default opclass, or is
 * the ctid key of a table without a primary key (always in tid_ops).
 */
static void
seq_scan_init_typed_key(BTreeSeqScan *scan)
{
	OIndexDescr *id;
	Oid			typeoid;

	scan->typedKeyOid = InvalidOid;
	if (scan->cb == NULL || scan->cb->getNextKey == NULL ||
		scan->desc->type != oIndexPrimary)
		return;

	id = (OIndexDescr *) scan->desc->arg;
	if (id == NULL || id->nUniqueFields != 1 || id->bridging ||
		id->nonLeafTupdesc->natts < 1 || !id->fields[0].ascending)
		return;

	typeoid = TupleDescAttr(id->nonLeafTupdesc, 0)->atttypid;
	if (!((typeoid == INT4OID && id->fields[0].opclass == INT4_BTREE_OPS_OID) ||
		  (typeoid == INT8OID && id->fields[0].opclass == INT8_BTREE_OPS_OID) ||
		  (typeoid == TIDOID && id->primaryIsCtid)))
		return;

	scan->typedKeyOid = typeoid;
	scan->typedId = id;
	scan->typedLeafAttnum = OIndexKeyAttnumToTupleAttnum(BTreeKeyLeafTuple, id, 1);
}

/* The key column of a tuple as an integer.  Returns false on NULL. */
static inline bool
seq_scan_typed_key_value(BTreeSeqScan *scan, OTuple tuple,
						 BTreeKeyType keyType, int64 *value)
{
	OIndexDescr *id = scan->typedId;
	Datum		d;
	bool		isnull;

	if (keyType == BTreeKeyLeafTuple)
		d = o_fastgetattr(tuple, scan->typedLeafAttnum, id->leafTupdesc,
						  &id->leafSpec, &isnull);
	else
		d = o_fastgetattr(tuple, 1, id->nonLeafTupdesc,
						  &id->nonLeafSpec, &isnull);
	if (isnull)
		return false;
	if (scan->typedKeyOid == INT4OID)
		*value = DatumGetInt32(d);
	else if (scan->typedKeyOid == INT8OID)
		*value = DatumGetInt64(d);
	else
	{
		/* same order as ItemPointerCompare() */
		ItemPointer tid = DatumGetItemPointer(d);

		*value = ((int64) ItemPointerGetBlockNumberNoCheck(tid) << 16) |
			ItemPointerGetOffsetNumberNoCheck(tid);
	}
	return true;
}

/*
 * Compare a tuple of a page to a key, as integers when keyIsInt says keyInt
 * is the key's value (see seq_scan_key_int()).
 */
static inline int
seq_scan_cmp_typed(BTreeSeqScan *scan, OTuple tuple, BTreeKeyType keyType,
				   OTuple key, bool keyIsInt, int64 keyInt)
{
	int64		value;

	if (keyIsInt &&
		seq_scan_typed_key_value(scan, tuple, keyType, &value))
		return (value > keyInt) - (value < keyInt);

	return o_btree_cmp(scan->desc, &tuple, keyType, &key, BTreeKeyNonLeafKey);
}

/* Compare a tuple of the page to scan->nextKey. */
static inline int
seq_scan_cmp_next_key(BTreeSeqScan *scan, OTuple tuple, BTreeKeyType keyType)
{
	return seq_scan_cmp_typed(scan, tuple, keyType, scan->nextKey.tuple,
							  scan->typedKeyOid != InvalidOid,
							  scan->nextKeyInt);
}

/*
 * The integer value of a non-leaf key for seq_scan_cmp_typed().  Returns false
 * when the key can't be compared as an integer.
 */
static inline bool
seq_scan_key_int(BTreeSeqScan *scan, OTuple key, int64 *keyInt)
{
	return scan->typedKeyOid != InvalidOid &&
		seq_scan_typed_key_value(scan, key, BTreeKeyNonLeafKey, keyInt);
}

/*
 * btree_page_search() of an internal page for a typed scan: lands on the first
 * downlink whose separator is greater than the key, comparing integers.
 */
static bool
seq_scan_int_page_search(BTreeSeqScan *scan, Page p, OTuple key, int64 keyInt,
						 PartialPageState *partial, BTreePageItemLocator *loc)
{
	BTreePageHeader *header = (BTreePageHeader *) p;
	OffsetNumber low,
				high,
				mid,
				chunkOffset;

	Assert(!O_PAGE_IS(p, LEAF));

	if (partial && partial->isPartial && !partial->hikeysChunkIsLoaded &&
		!partial_load_hikeys_chunk(partial, p))
		return false;

	low = 0;
	high = header->chunksCount - 1;
	while (high > low)
	{
		OTuple		hikey;

		mid = low + (high - low) / 2;
		hikey.formatFlags = header->chunkDesc[mid].hikeyFlags;
		hikey.data = (Pointer) p + SHORT_GET_LOCATION(header->chunkDesc[mid].hikeyShortLocation);
		if (seq_scan_cmp_typed(scan, hikey, BTreeKeyNonLeafKey, key, true, keyInt) <= 0)
			low = mid + 1;
		else
			high = mid;
	}
	chunkOffset = low;

	if (partial && !partial_load_chunk(partial, p, chunkOffset, NULL))
		return false;
	page_chunk_fill_locator(p, chunkOffset, loc);

	low = 0;
	high = loc->chunkItemsCount;
	while (high > low)
	{
		mid = low + (high - low) / 2;

		/* The first downlink of the page has no separator: -infinity */
		if (mid == 0 && chunkOffset == 0)
			low = mid + 1;
		else
		{
			OTuple		tuple;

			loc->itemOffset = mid;
			BTREE_PAGE_READ_TUPLE(tuple, p, loc);
			if (seq_scan_cmp_typed(scan, tuple, BTreeKeyNonLeafKey,
								   key, true, keyInt) <= 0)
				low = mid + 1;
			else
				high = mid;
		}
	}
	loc->itemOffset = low;
	return true;
}

/*
 * Move loc forward to the tuple equal to scan->nextKey, or to the first one
 * above it.  Returns true if the tuple is found.  With skipFirst the tuple at
 * loc is known to be below nextKey or not to matter, so it isn't read.
 */
static bool
adjust_location_with_next_key(BTreeSeqScan *scan,
							  Page p, BTreePageItemLocator *loc,
							  bool skipFirst)
{
	BTreePageHeader *header = (BTreePageHeader *) p;
	int			cmp;
	OTuple		key;

	if (!BTREE_PAGE_LOCATOR_IS_VALID(p, loc))
		return false;

	if (!skipFirst)
	{
		if (!seq_leaf_partial_ensure(scan, p, loc))
			return false;
		BTREE_PAGE_READ_LEAF_TUPLE(key, p, loc);

		cmp = seq_scan_cmp_next_key(scan, key, BTreeKeyLeafTuple);
		if (cmp == 0)
			return true;
		if (cmp > 0)
			return false;
	}

	/*
	 * The key is past the page when it isn't below the page's high key.  Say
	 * so with one comparison instead of walking all the chunks to the same
	 * answer.
	 */
	if (!O_PAGE_IS(p, RIGHTMOST))
	{
		OTuple		hikey;

		BTREE_PAGE_GET_HIKEY(hikey, p);
		if (seq_scan_cmp_next_key(scan, hikey, BTreeKeyNonLeafKey) <= 0)
		{
			BTREE_PAGE_LOCATOR_SET_INVALID(loc);
			return false;
		}
	}

	while (true)
	{
		if (loc->chunkOffset == (header->chunksCount - 1))
			break;

		key.formatFlags = header->chunkDesc[loc->chunkOffset].hikeyFlags;
		key.data = (Pointer) p + SHORT_GET_LOCATION(header->chunkDesc[loc->chunkOffset].hikeyShortLocation);
		cmp = seq_scan_cmp_next_key(scan, key, BTreeKeyNonLeafKey);
		if (cmp > 0)
			break;
		loc->itemOffset = loc->chunkItemsCount;
		if (!page_locator_next_chunk(p, loc))
		{
			BTREE_PAGE_LOCATOR_SET_INVALID(loc);
			return false;
		}
	}

	while (BTREE_PAGE_LOCATOR_IS_VALID(p, loc))
	{
		/*
		 * The chunk-skip loop above navigates via chunk hikeys (in the loaded
		 * hikeys chunk), and BTREE_PAGE_LOCATOR_NEXT below can step across a
		 * chunk boundary when nextKey falls in the gap between a chunk's last
		 * item and its hikey; materialize the current chunk before reading.
		 */
		if (!seq_leaf_partial_ensure(scan, p, loc))
			return false;
		BTREE_PAGE_READ_LEAF_TUPLE(key, p, loc);
		cmp = seq_scan_cmp_next_key(scan, key, BTreeKeyLeafTuple);
		if (cmp == 0)
			return true;
		if (cmp > 0)
			break;
		BTREE_PAGE_LOCATOR_NEXT(p, loc);
	}

	return false;
}

static void
apply_next_key(BTreeSeqScan *scan)
{
	BTreeDescr *desc = scan->desc;

	Assert(BTREE_PAGE_LOCATOR_IS_VALID(scan->leafImg, &scan->leafLoc) ||
		   (scan->haveHistImg && BTREE_PAGE_LOCATOR_IS_VALID(scan->histImg, &scan->histLoc)));

	/*
	 * A leaf just entered for a known key: find it without reading the first
	 * tuple, which would copy the first chunk for nothing.
	 */
	if (scan->leafEntryKey)
	{
		scan->leafEntryKey = false;
		Assert(!scan->haveHistImg);
		if (adjust_location_with_next_key(scan, scan->leafImg, &scan->leafLoc,
										  true) ||
			!BTREE_PAGE_LOCATOR_IS_VALID(scan->leafImg, &scan->leafLoc))
			return;
	}

	while (true)
	{
		OTuple		key;
		bool		leafResult,
					histResult;

		if (BTREE_PAGE_LOCATOR_IS_VALID(scan->leafImg, &scan->leafLoc))
		{
			if (!seq_leaf_partial_ensure(scan, scan->leafImg, &scan->leafLoc))
				return;
			BTREE_PAGE_READ_LEAF_TUPLE(key, scan->leafImg, &scan->leafLoc);
		}
		else
			O_TUPLE_SET_NULL(key);

		if (scan->haveHistImg &&
			BTREE_PAGE_LOCATOR_IS_VALID(scan->histImg, &scan->histLoc))
		{
			if (O_TUPLE_IS_NULL(key))
			{
				BTREE_PAGE_READ_LEAF_TUPLE(key, scan->histImg, &scan->histLoc);
			}
			else
			{
				OTuple		histKey;

				BTREE_PAGE_READ_LEAF_TUPLE(histKey, scan->histImg, &scan->histLoc);
				if (o_btree_cmp(desc,
								&key, BTreeKeyLeafTuple,
								&histKey, BTreeKeyNonLeafKey) > 0)
					key = histKey;
			}
		}

		scan->nextKey.tuple = key;
		if (O_TUPLE_IS_NULL(key) ||
			!scan->cb->getNextKey(&scan->nextKey, BTreeKeyLeafTuple, true,
								  scan->arg))
		{
			BTREE_PAGE_LOCATOR_SET_INVALID(&scan->leafLoc);
			return;
		}

		if (scan->typedKeyOid != InvalidOid &&
			!seq_scan_typed_key_value(scan, scan->nextKey.tuple,
									  BTreeKeyNonLeafKey, &scan->nextKeyInt))
			scan->typedKeyOid = InvalidOid;

		leafResult = adjust_location_with_next_key(scan,
												   scan->leafImg,
												   &scan->leafLoc, false);
		if (scan->haveHistImg)
		{
			histResult = adjust_location_with_next_key(scan,
													   scan->histImg,
													   &scan->histLoc, false);
			if (leafResult || histResult)
				return;
		}
		else if (leafResult)
			return;

		if (!BTREE_PAGE_LOCATOR_IS_VALID(scan->leafImg, &scan->leafLoc) &&
			!(scan->haveHistImg &&
			  BTREE_PAGE_LOCATOR_IS_VALID(scan->histImg, &scan->histLoc)))
			return;
	}
}

/*
 * The visible version of the tuple at loc on a page image of the scan.  With
 * borrowed, the tuple on the image itself is returned by reference: the
 * leaf and historical images are private to the scan and are only reloaded
 * by a later call that fetches the next tuple.
 */
static inline OTuple
seq_scan_find_tuple_version(BTreeSeqScan *scan, Page img,
							BTreePageItemLocator *loc, CommitSeqNo *tupleCsn,
							MemoryContext mctx, bool *borrowed)
{
	if (borrowed)
	{
		BTreeLeafTuphdr *tuphdr;
		OTuple		tuple;
		OXid		oxid;

		/*
		 * Most rows of a scan were written by a transaction that finished
		 * before the snapshot's xmin and are neither deleted nor merely
		 * locked: their version on the page is the visible one, as
		 * o_find_tuple_version() finds after deciding the same with
		 * oxid_match_snapshot().  Answer that here, without the call.
		 */
		BTREE_PAGE_READ_LEAF_ITEM(tuphdr, tuple, img, loc);
		oxid = XACT_INFO_GET_OXID(tuphdr->xactInfo);
		if (tuphdr->deleted == BTreeLeafTupleNonDeleted &&
			!XACT_INFO_IS_LOCK_ONLY(tuphdr->xactInfo) &&
			(oxid < scan->oSnapshot.xmin || oxid == BootstrapTransactionId))
		{
			if (tupleCsn)
				*tupleCsn = COMMITSEQNO_IS_NORMAL(scan->oSnapshot.csn) ?
					scan->oSnapshot.csn : COMMITSEQNO_MAX_NORMAL - 1;
			*borrowed = true;
			return tuple;
		}
		return o_find_tuple_version_borrowed(scan->desc, img, loc,
											 &scan->oSnapshot, tupleCsn, mctx,
											 borrowed);
	}
	return o_find_tuple_version(scan->desc, img, loc, &scan->oSnapshot,
								tupleCsn, mctx, NULL, NULL);
}

static OTuple
btree_seq_scan_getnext_internal(BTreeSeqScan *scan, MemoryContext mctx,
								CommitSeqNo *tupleCsn, BTreeLocationHint *hint,
								bool *borrowed)
{
	OTuple		tuple;

	if (borrowed)
		*borrowed = false;

	if (scan->iter)
	{
		tuple = btree_seq_scan_get_tuple_from_iterator(scan, tupleCsn, hint);
		if (!O_TUPLE_IS_NULL(tuple))
			return tuple;
	}

	while (true)
	{
		while (scan->haveHistImg)
		{
			OTuple		histTuple;

			while (!BTREE_PAGE_LOCATOR_IS_VALID(scan->histImg, &scan->histLoc))
			{
				if (O_PAGE_IS(scan->histImg, RIGHTMOST))
				{
					scan->haveHistImg = false;
					break;
				}
				if (!O_PAGE_IS(scan->leafImg, RIGHTMOST))
				{
					OTuple		leafHikey,
								histHikey;

					BTREE_PAGE_GET_HIKEY(leafHikey, scan->leafImg);
					BTREE_PAGE_GET_HIKEY(histHikey, scan->histImg);
					if (o_btree_cmp(scan->desc,
									&histHikey, BTreeKeyNonLeafKey,
									&leafHikey, BTreeKeyNonLeafKey) >= 0)
					{
						scan->haveHistImg = false;
						break;
					}
				}
				load_next_historical_page(scan);
			}

			if (!scan->haveHistImg)
				break;

			if (scan->cb && scan->cb->getNextKey)
				apply_next_key(scan);

			if (!BTREE_PAGE_LOCATOR_IS_VALID(scan->histImg, &scan->histLoc))
				continue;

			BTREE_PAGE_READ_LEAF_TUPLE(histTuple, scan->histImg,
									   &scan->histLoc);
			if (!BTREE_PAGE_LOCATOR_IS_VALID(scan->leafImg, &scan->leafLoc))
			{
				OTuple		leafHikey;

				if (!O_PAGE_IS(scan->leafImg, RIGHTMOST))
				{
					BTREE_PAGE_GET_HIKEY(leafHikey, scan->leafImg);
					if (o_btree_cmp(scan->desc,
									&histTuple, BTreeKeyLeafTuple,
									&leafHikey, BTreeKeyNonLeafKey) >= 0)
					{
						scan->haveHistImg = false;
						break;
					}
				}
			}
			else
			{
				BTreeLeafTuphdr *tuphdr;
				OTuple		leafTuple;
				int			cmp;

				BTREE_PAGE_READ_LEAF_ITEM(tuphdr, leafTuple,
										  scan->leafImg, &scan->leafLoc);

				cmp = o_btree_cmp(scan->desc,
								  &histTuple, BTreeKeyLeafTuple,
								  &leafTuple, BTreeKeyLeafTuple);
				if (cmp > 0)
					break;

				if (cmp == 0)
				{
					BTreeLeafTuphdr nonLockTuphdr = *tuphdr;

					/*
					 * The live version overrides whatever the historical page
					 * image holds for this key -- but only if it is ours, and
					 * the header on the page does not answer that on its own.
					 * A concurrent transaction may have placed a FOR KEY
					 * SHARE lock on top of our own version, which the two
					 * modes allow, and then the header describes the locker.
					 * Deciding on it emits the historical version instead,
					 * and the transaction stops seeing its own write.
					 *
					 * Resolve the chain first, exactly as
					 * fetch_our_tuple_from_page() does for the iterator. This
					 * only runs where both images hold the same key, so it
					 * costs nothing on a scan with no historical image at
					 * all.
					 */
					(void) find_non_lock_only_undo_record(scan->desc->undoType,
														  &nonLockTuphdr);

					if (!XACT_INFO_IS_LOCK_ONLY(nonLockTuphdr.xactInfo) &&
						XACT_INFO_OXID_IS_CURRENT(nonLockTuphdr.xactInfo))
					{
						BTREE_PAGE_LOCATOR_NEXT(scan->histImg, &scan->histLoc);
						break;
					}
					else
					{
						BTREE_PAGE_LOCATOR_NEXT(scan->leafImg, &scan->leafLoc);
					}
				}
			}

			tuple = seq_scan_find_tuple_version(scan, scan->histImg,
												&scan->histLoc, tupleCsn,
												mctx, borrowed);
			BTREE_PAGE_LOCATOR_NEXT(scan->histImg, &scan->histLoc);
			if (!O_TUPLE_IS_NULL(tuple))
			{
				if (scan->scanRange && !scan->pageFullyInRange)
				{
					int			rangeCheck = tuple_in_scan_range(scan, tuple);

					if (rangeCheck == -1)
						continue;	/* tuple before scan range, skip */
					if (rangeCheck == 1)
					{
						if (seq_scan_past_range(scan))
						{
							O_TUPLE_SET_NULL(tuple);
							return tuple;
						}
						continue;
					}
				}
				if (hint)
					*hint = scan->hint;
				return tuple;
			}
		}

		if (scan->cb && scan->cb->getNextKey &&
			BTREE_PAGE_LOCATOR_IS_VALID(scan->leafImg, &scan->leafLoc))
			apply_next_key(scan);

		if (scan->leafPartialFailed)
		{
			OTuple		resumeLow;

			/*
			 * A partial leaf chunk load lost its race with a concurrent page
			 * modification.  Abandon the partial image and re-read the rest
			 * of the current downlink's key range through an iterator; the
			 * bitmap fetch layer rechecks every tuple, so over-reading is
			 * safe as long as we don't re-emit tuples already returned.  If
			 * we already emitted tuples from this leaf, resume from the last
			 * of them (inclusive) and let the iterator drop that leading
			 * duplicate; otherwise re-read the whole range.
			 */
			scan->leafPartialFailed = false;
			if (scan->haveLastLeafKey)
			{
				resumeLow = scan->lastLeafKey.tuple;
				scan->iterSkipKey = true;
			}
			else
				resumeLow = scan->keyRangeLow.tuple;
			scan_make_iterator(scan, resumeLow, scan->keyRangeHigh.tuple);
			tuple = btree_seq_scan_get_tuple_from_iterator(scan, tupleCsn, hint);
			if (!O_TUPLE_IS_NULL(tuple))
				return tuple;
			continue;
		}

		if (!BTREE_PAGE_LOCATOR_IS_VALID(scan->leafImg, &scan->leafLoc))
		{
			if (scan->status == BTreeSeqScanInMemory)
			{
				if (iterate_internal_page(scan))
				{
					if (scan->iter)
					{
						tuple = btree_seq_scan_get_tuple_from_iterator(scan,
																	   tupleCsn,
																	   hint);
						if (!O_TUPLE_IS_NULL(tuple))
							return tuple;
					}
				}
				else
				{
					switch_to_disk_scan(scan);
				}
			}
			if (scan->status == BTreeSeqScanDisk)
			{
				if (!load_next_disk_leaf_page(scan))
				{
					scan->status = BTreeSeqScanFinished;
					O_TUPLE_SET_NULL(tuple);
					return tuple;
				}
			}
			continue;
		}

		/*
		 * While reading a leaf partially, remember the key we're about to
		 * process so a later partial-read failure can resume just after it
		 * instead of re-reading (and re-emitting) the whole leaf.
		 * scan->nextKey is the bitmap key positioned by apply_next_key(),
		 * i.e. the key of the tuple at leafLoc, already in the non-leaf key
		 * form comparisons use.
		 */
		if (scan->leafPartial.isPartial && !O_TUPLE_IS_NULL(scan->nextKey.tuple))
		{
			copy_fixed_key(scan->desc, &scan->lastLeafKey, scan->nextKey.tuple);
			scan->haveLastLeafKey = true;
		}

		tuple = seq_scan_find_tuple_version(scan, scan->leafImg,
											&scan->leafLoc, tupleCsn, mctx,
											borrowed);
		seq_leaf_locator_advance(scan);
		if (!O_TUPLE_IS_NULL(tuple))
		{
			if (scan->scanRange && !scan->pageFullyInRange)
			{
				int			rangeCheck = tuple_in_scan_range(scan, tuple);

				if (rangeCheck == -1)
					continue;	/* tuple before scan range, skip */
				if (rangeCheck == 1)
				{
					if (seq_scan_past_range(scan))
					{
						O_TUPLE_SET_NULL(tuple);
						return tuple;
					}
					continue;
				}
			}
			if (hint)
				*hint = scan->hint;
			return tuple;
		}
	}

	/* keep compiler quiet */
	O_TUPLE_SET_NULL(tuple);
	return tuple;
}

static OTuple
seq_scan_getnext(BTreeSeqScan *scan, MemoryContext mctx,
				 CommitSeqNo *tupleCsn, BTreeLocationHint *hint,
				 bool *borrowed)
{
	OTuple		tuple;

	Assert(scan);
	if (!scan->initialized)
		init_btree_seq_scan(scan);

	if (scan->status == BTreeSeqScanInMemory ||
		scan->status == BTreeSeqScanDisk)
	{
		tuple = btree_seq_scan_getnext_internal(scan, mctx, tupleCsn, hint,
												borrowed);

		if (!O_TUPLE_IS_NULL(tuple))
		{
#ifdef USE_ASSERT_CHECKING
			/*
			 * Ordered scan invariant: this backend must emit tuples in
			 * scanDir key order (so a parallel worker's stream is
			 * individually sorted for Gather Merge).  Assert non-decreasing
			 * keys for a forward scan.
			 */
			if (scan->ordered)
			{
				if (scan->haveOrderedPrev)
				{
					int			cmp = o_btree_cmp(scan->desc,
												  &scan->orderedPrevTuple.tuple,
												  BTreeKeyLeafTuple,
												  &tuple, BTreeKeyLeafTuple);

					/* forward: prev <= cur; backward: prev >= cur */
					if (scan->scanDir == BackwardScanDirection)
						Assert(cmp >= 0);
					else
						Assert(cmp <= 0);
				}
				copy_fixed_tuple(scan->desc, &scan->orderedPrevTuple, tuple);
				scan->haveOrderedPrev = true;
			}
#endif
			return tuple;
		}
	}
	Assert(scan->status == BTreeSeqScanFinished);

	O_TUPLE_SET_NULL(tuple);
	return tuple;
}

OTuple
btree_seq_scan_getnext(BTreeSeqScan *scan, MemoryContext mctx,
					   CommitSeqNo *tupleCsn, BTreeLocationHint *hint)
{
	return seq_scan_getnext(scan, mctx, tupleCsn, hint, NULL);
}

/*
 * Takes the rows of the current leaf that are visible as they are, up to the
 * first one that is not, in one pass: what the row-at-a-time path would
 * return for them, without its per-row bookkeeping.  Only for a leaf read
 * whole and returned without a historical image, a key callback or range
 * checks.
 */
static int
seq_scan_fill_batch(BTreeSeqScan *scan, OTuple **tuples)
{
	Page		img = scan->leafImg;
	OXid		xmin = scan->oSnapshot.xmin;
	int			limit = scan->batchLimit;
	OTuple	   *batch;
	int			n = 0;

	if (scan->status == BTreeSeqScanFinished || scan->iter ||
		scan->haveHistImg || scan->ordered || scan->leafPartialFailed ||
		scan->leafPartial.isPartial ||
		(scan->cb && scan->cb->getNextKey) ||
		(scan->scanRange && !scan->pageFullyInRange) ||
		!BTREE_PAGE_LOCATOR_IS_VALID(img, &scan->leafLoc))
		return 0;

	if (limit <= SEQ_SCAN_SMALL_BATCH)
		batch = scan->batchSmall;
	else
	{
		if (scan->batch == NULL)
			scan->batch = MemoryContextAlloc(btree_seqscan_context,
											 sizeof(OTuple) * BTREE_PAGE_MAX_ITEMS);
		batch = scan->batch;
	}

	do
	{
		BTreeLeafTuphdr *tuphdr;
		OTuple		tuple;
		OXid		oxid;

		BTREE_PAGE_READ_LEAF_ITEM(tuphdr, tuple, img, &scan->leafLoc);
		oxid = XACT_INFO_GET_OXID(tuphdr->xactInfo);
		if (tuphdr->deleted != BTreeLeafTupleNonDeleted ||
			XACT_INFO_IS_LOCK_ONLY(tuphdr->xactInfo) ||
			!(oxid < xmin || oxid == BootstrapTransactionId))
			break;
		batch[n++] = tuple;
		seq_leaf_locator_advance(scan);
	} while (n < limit && BTREE_PAGE_LOCATOR_IS_VALID(img, &scan->leafLoc));

	if (n == limit && limit < BTREE_PAGE_MAX_ITEMS)
		scan->batchLimit = Min(limit * 4, BTREE_PAGE_MAX_ITEMS);
	*tuples = batch;
	return n;
}

/*
 * Puts the next rows of the scan to *tuples and returns their number, 0 at
 * the end of the scan.  The rows share *tupleCsn, *hint and *borrowed.  With
 * *borrowed, they live in the scan's own page image: they stay valid only
 * until the next call on this scan, and must not be freed.
 */
int
btree_seq_scan_getnext_batch(BTreeSeqScan *scan, MemoryContext mctx,
							 OTuple **tuples, CommitSeqNo *tupleCsn,
							 BTreeLocationHint *hint, bool *borrowed)
{
	int			n;

	if (scan->initialized && (n = seq_scan_fill_batch(scan, tuples)) > 0)
	{
		*tupleCsn = COMMITSEQNO_IS_NORMAL(scan->oSnapshot.csn) ?
			scan->oSnapshot.csn : COMMITSEQNO_MAX_NORMAL - 1;
		*hint = scan->hint;
		*borrowed = true;
		return n;
	}

	scan->singleRow = seq_scan_getnext(scan, mctx, tupleCsn, hint, borrowed);
	if (O_TUPLE_IS_NULL(scan->singleRow))
		return 0;
	*tuples = &scan->singleRow;
	return 1;
}

static OTuple
btree_seq_scan_get_tuple_from_iterator_raw(BTreeSeqScan *scan,
										   bool *end,
										   BTreeLocationHint *hint)
{
	OTuple		result;

	if (!O_TUPLE_IS_NULL(scan->iterEnd))
		result = btree_iterate_raw(scan->iter, &scan->iterEnd, BTreeKeyNonLeafKey,
								   false, end, hint);
	else
		result = btree_iterate_raw(scan->iter, NULL, BTreeKeyNone,
								   false, end, hint);

	if (*end)
	{
		btree_iterator_free(scan->iter);
		scan->iter = NULL;
		scan->haveHistImg = false;
	}
	return result;
}

static OTuple
btree_seq_scan_getnext_raw_internal(BTreeSeqScan *scan, MemoryContext mctx,
									BTreeLocationHint *hint)
{
	BTreeLeafTuphdr *tupHdr;
	OTuple		tuple;

	if (scan->iter)
	{
		bool		end;

		tuple = btree_seq_scan_get_tuple_from_iterator_raw(scan, &end, hint);
		if (!end)
			return tuple;
	}

	while (!BTREE_PAGE_LOCATOR_IS_VALID(scan->leafImg, &scan->leafLoc))
	{
		if (scan->status == BTreeSeqScanInMemory)
		{
			elog(DEBUG3, "load_next_in_memory_leaf_page START3");
			if (iterate_internal_page(scan))
			{
				if (scan->iter)
				{
					bool		end;

					tuple = btree_seq_scan_get_tuple_from_iterator_raw(scan, &end, hint);
					if (!end)
						return tuple;
				}
			}
			else
			{
				switch_to_disk_scan(scan);
			}
		}
		if (scan->status == BTreeSeqScanDisk)
		{
			if (!load_next_disk_leaf_page(scan))
			{
				scan->status = BTreeSeqScanFinished;
				O_TUPLE_SET_NULL(tuple);
				return tuple;
			}
		}
	}

	BTREE_PAGE_READ_LEAF_ITEM(tupHdr, tuple, scan->leafImg, &scan->leafLoc);
	BTREE_PAGE_LOCATOR_NEXT(scan->leafImg, &scan->leafLoc);

	if (!tupHdr->deleted)
	{
		if (hint)
			*hint = scan->hint;

		return tuple;
	}
	else
	{
		O_TUPLE_SET_NULL(tuple);
		return tuple;
	}
}

OTuple
btree_seq_scan_getnext_raw(BTreeSeqScan *scan, MemoryContext mctx,
						   bool *end, BTreeLocationHint *hint)
{
	OTuple		tuple;

	if (!scan->initialized)
		init_btree_seq_scan(scan);

	if (scan->status == BTreeSeqScanInMemory ||
		scan->status == BTreeSeqScanDisk)
	{
		tuple = btree_seq_scan_getnext_raw_internal(scan, mctx, hint);
		if (scan->status == BTreeSeqScanInMemory ||
			scan->status == BTreeSeqScanDisk)
		{
			*end = false;
			return tuple;
		}
	}
	Assert(scan->status == BTreeSeqScanFinished);

	O_TUPLE_SET_NULL(tuple);
	*end = true;
	return tuple;
}

/*
 * Give back the registration a scan took in init_checkpoint_number().
 *
 * It goes to the page that took it, which is not necessarily the one
 * desc->rootInfo names now: the tree can be evicted and loaded again while
 * the scan runs, and then the descriptor points at a different meta page.
 * The old page is still there -- a page carrying registrations is marked
 * toBeFreedOnSeqScanRelease rather than freed, so the last scan to leave
 * frees it -- and its change count says whether it is still the page we
 * mean.  Anything else means the bookkeeping is off, and decrementing would
 * corrupt whatever tree owns that page now.
 */
static void
release_seq_scan_registration(BTreeSeqScan *scan)
{
	OInMemoryBlkno metaPageBlkno = scan->registeredMetaPageBlkno;
	BTreeMetaPage *metaPage;

	if (!OInMemoryBlknoIsValid(metaPageBlkno) ||
		O_PAGE_GET_CHANGE_COUNT(O_GET_IN_MEMORY_PAGE(metaPageBlkno)) !=
		scan->registeredMetaPageChangeCount)
	{
		scan->registeredMetaPageBlkno = OInvalidInMemoryBlkno;
		return;
	}

	metaPage = (BTreeMetaPage *) O_GET_IN_MEMORY_PAGE(metaPageBlkno);
	(void) pg_atomic_fetch_sub_u32(&metaPage->numSeqScans[scan->checkpointNumber % NUM_SEQ_SCANS_ARRAY_SIZE], 1);

	/* Complete deferred meta page free if this was the last scan. */
	if (metaPage->toBeFreedOnSeqScanRelease &&
		meta_page_get_num_seq_scans(metaPageBlkno) == 0)
		ppool_free_page(scan->desc->ppool, metaPageBlkno, false);

	scan->registeredMetaPageBlkno = OInvalidInMemoryBlkno;
}

/*
 * Move this backend's scan registrations onto the tree's current meta page.
 *
 * o_btree_load_shmem() calls this after it has installed a new incarnation:
 * the registration says "somebody is still reading the files of checkpoint
 * N", and can_use_checkpoint_extents() asks that question of the meta page
 * the descriptor names, so a registration left behind on the old page stops
 * being an answer to it.
 */
void
btree_seq_scans_reregister(BTreeDescr *desc)
{
	dlist_iter	iter;

	if (!OMetaPageIsValid(desc))
		return;

	/*
	 * Counting a scan into the meta page writes to it, and nothing keeps the
	 * tree loaded meanwhile.  A refusal means the tree is being evicted:
	 * leave the scans where they are, and the reload that follows the
	 * eviction lands here again with the next meta page.
	 */
	if (!btree_pin_meta_page(desc))
		return;

	dlist_foreach(iter, &listOfScans)
	{
		BTreeSeqScan *scan = dlist_container(BTreeSeqScan, listNode, iter.cur);
		BTreeMetaPage *metaPage;

		if (scan->desc != desc || !scan->checkpointNumberSet)
			continue;
		if (scan->registeredMetaPageBlkno == desc->rootInfo.metaPageBlkno)
			continue;

		metaPage = BTREE_GET_META(desc);
		(void) pg_atomic_fetch_add_u32(&metaPage->numSeqScans[scan->checkpointNumber % NUM_SEQ_SCANS_ARRAY_SIZE], 1);
		release_seq_scan_registration(scan);
		scan->registeredMetaPageBlkno = desc->rootInfo.metaPageBlkno;
		scan->registeredMetaPageChangeCount = desc->rootInfo.metaPageChangeCount;
	}

	btree_unpin_meta_page();
}

/*
 * Internal cleanup for a sequential scan: decrements the numSeqScans counter
 * and completes deferred meta page free if this was the last scan.  Called
 * from both the normal free path and the resource owner release callback.
 */
/*
 * Waits for the scan's reads in flight and frees its prefetch ring.  This
 * may sleep or fail, so not in a critical section.
 */
static void
seq_scan_free_prefetch(BTreeSeqScan *scan)
{
#if PG_VERSION_NUM >= 180000
	if (scan->leafQueue)
	{
		pfree(scan->leafQueue);
		scan->leafQueue = NULL;
	}
	if (scan->prefetchRing)
	{
		btree_prefetch_ring_destroy(scan->prefetchRing);
		scan->prefetchRing = NULL;
	}
#endif
}

static void
free_btree_seq_scan_internal(BTreeSeqScan *scan, bool fromResowner)
{
	BTreeDescr *desc = scan->desc;

	seq_scan_free_prefetch(scan);

	START_CRIT_SECTION();

	if (scan->resowner)
	{
		ResourceOwnerForgetBTreeSeqScan(scan->resowner, scan);
		scan->resowner = NULL;
	}

	if (scan->checkpointNumberSet)
	{
		release_seq_scan_registration(scan);
		scan->checkpointNumberSet = false;
	}

	if (scan->dsmSeg)
	{
		/*
		 * Skip dsm_detach when called from ResourceOwner release: the DSM
		 * segment is also registered as a resource and will be detached by
		 * ResourceOwner independently.  Calling dsm_detach here would attempt
		 * ResourceOwnerForget on a DSM that may have already been released.
		 */
		if (!fromResowner)
			dsm_detach(scan->dsmSeg);
		scan->dsmSeg = NULL;
	}

	/*
	 * A sequential scan only holds an iterator in fallback mode
	 * (scan_make_iterator())
	 */
	ANTITHESIS_SOMETIMES(scan->iter != NULL,
						 "sequential scan is released while a fallback iterator is attached",
						 NULL);

	if (scan->iter)
	{
		/*
		 * Pass fromResowner down: like the dsm_detach above, the iterator
		 * must not touch the ResourceOwner currently being released.
		 */
		btree_iterator_free_extended(scan->iter, fromResowner);
		scan->iter = NULL;
	}

	if (scan->diskDownlinks)
	{
		pfree(scan->diskDownlinks);
		scan->diskDownlinks = NULL;
	}

	if (scan->leafLoadContext)
	{
		pfree(scan->leafLoadContext);
		scan->leafLoadContext = NULL;
	}

	if (scan->batch)
	{
		pfree(scan->batch);
		scan->batch = NULL;
	}

	if (scan->descrPinned)
	{
		OIndexDescr *indexDescr = (OIndexDescr *) desc->arg;

		/*
		 * The scan's own pin, taken in make_btree_seq_scan_internal(). A zero
		 * refcnt here would mean some pin was dropped twice.
		 */
		ANTITHESIS_ALWAYS(indexDescr->refcnt > 0,
						  "OIndexDescr refcnt is positive when a sequential scan drops its reference",
						  NULL);
		indexDescr->refcnt--;
		scan->descrPinned = false;
	}
	scan->status = BTreeSeqScanFinished;

	if (!fromResowner)
	{
		dlist_delete_from_thoroughly(&listOfScans, &scan->listNode);
		pfree(scan);
	}

	END_CRIT_SECTION();
}

void
free_btree_seq_scan(BTreeSeqScan *scan)
{
	free_btree_seq_scan_internal(scan, false);
}

void
btree_seq_scan_set_range_filter(BTreeSeqScan *scan,
								OBTreeKeyRange *scanRange)
{
	scan->scanRange = scanRange;
}

/*
 * Attach scan callbacks after construction.
 *
 * make_btree_seq_scan_cb() takes them up front, but a parallel scan is built
 * by make_btree_seq_scan() and only then learns what it has to filter.  Only
 * meaningful before the first getnext, and it deliberately does not turn on
 * the partial-leaf (FETCH) walk: that is reserved for the non-parallel
 * key-directed scan the constructor recognises.
 */
void
btree_seq_scan_set_callbacks(BTreeSeqScan *scan,
							 BTreeSeqScanCallbacks *cb, void *arg)
{
	Assert(!scan->initialized);
	scan->cb = cb;
	scan->arg = arg;
}

/*
 * Enable ordered (key-order) scanning.  Must be called before the first
 * getnext.  In ordered mode on-disk downlinks are read inline in key order
 * (see BTreeSeqScan.ordered).  Both forward and backward directions are
 * supported, in both serial and parallel walks.
 */
void
btree_seq_scan_set_ordered(BTreeSeqScan *scan, bool ordered,
						   ScanDirection scanDir)
{
	Assert(scanDir == ForwardScanDirection ||
		   scanDir == BackwardScanDirection);
	scan->ordered = ordered;
	scan->scanDir = scanDir;
}

/*
 * Error cleanup for sequential scans.  No scans survives the error, but they
 * aren't cleaned up individually.  Thus, we have to walk through all the scans
 * and revert changes made to the metaPageBlkno->numSeqScans.
 */
void
seq_scans_cleanup(void)
{
	dlist_iter	iter;

	dlist_foreach(iter, &listOfScans)
		seq_scan_free_prefetch(dlist_container(BTreeSeqScan, listNode,
											   iter.cur));

	START_CRIT_SECTION();
	while (!dlist_is_empty(&listOfScans))
	{
		BTreeSeqScan *scan = dlist_head_element(BTreeSeqScan, listNode, &listOfScans);

		free_btree_seq_scan_internal(scan, false);
	}
	END_CRIT_SECTION();
}

/*
 * Return the total number of active sequential scans across all checkpoint
 * number slots for the given meta page.
 */
int
meta_page_get_num_seq_scans(OInMemoryBlkno metaPageBlkno)
{
	BTreeMetaPage *metaPage = (BTreeMetaPage *) O_GET_IN_MEMORY_PAGE(metaPageBlkno);
	int			result = 0;
	int			i;

	for (i = 0; i < NUM_SEQ_SCANS_ARRAY_SIZE; i++)
		result += pg_atomic_read_u32(&metaPage->numSeqScans[i]);

	return result;
}

#if PG_VERSION_NUM >= 170000

static void
ResourceOwnerRememberBTreeSeqScan(ResourceOwner owner, BTreeSeqScan *scan)
{
	ResourceOwnerRemember(owner, PointerGetDatum(scan), &btree_seq_scan_resowner_desc);
}
static void
ResourceOwnerForgetBTreeSeqScan(ResourceOwner owner, BTreeSeqScan *scan)
{
	ResourceOwnerForget(owner, PointerGetDatum(scan), &btree_seq_scan_resowner_desc);
}

static void
ResOwnerReleaseBTreeSeqScan(Datum res)
{
	BTreeSeqScan *scan = (BTreeSeqScan *) DatumGetPointer(res);

	scan->resowner = NULL;
	free_btree_seq_scan_internal(scan, true);
}

static char *
ResOwnerPrintBTreeSeqScan(Datum res)
{
	BTreeSeqScan *scan = (BTreeSeqScan *) DatumGetPointer(res);
	ORelOids	oids = scan->desc->oids;

	return psprintf("OrioleDB BTreeSeqScans (%u, %u, %u)",
					oids.datoid, oids.reloid, oids.relnode);
}

#else

/*
 * PG16 lacks the per-owner ResourceOwnerRemember API, so we fall back to
 * RegisterResourceReleaseCallback.  The callback fires for every
 * ResourceOwner release, so it filters by scan->resowner to only free the
 * scan when its own binding owner is being released.
 */
static void
ResOwnerReleaseBTreeSeqScanCallback(ResourceReleasePhase phase,
									bool isCommit, bool isTopLevel, void *arg)
{
	BTreeSeqScan *scan = (BTreeSeqScan *) arg;

	if (phase != RESOURCE_RELEASE_BEFORE_LOCKS)
		return;
	if (scan->resowner != CurrentResourceOwner)
		return;

	/*
	 * Unregister this callback before letting free_btree_seq_scan_internal
	 * clear scan->resowner.  The scan itself is not pfreed here (fromResowner
	 * skips dlist_delete/pfree and leaves cleanup to seq_scans_cleanup), and
	 * that later pfree would leave a dangling arg pointer in the global
	 * callback list if we did not drop the entry now.  Self-removal during
	 * the release walk is safe: resowner.c captures the next pointer before
	 * invoking each callback.
	 */
	UnregisterResourceReleaseCallback(ResOwnerReleaseBTreeSeqScanCallback,
									  scan);
	scan->resowner = NULL;
	free_btree_seq_scan_internal(scan, true);
}

static void
ResourceOwnerRememberBTreeSeqScan(ResourceOwner owner, BTreeSeqScan *scan)
{
	RegisterResourceReleaseCallback(ResOwnerReleaseBTreeSeqScanCallback, scan);
}

static void
ResourceOwnerForgetBTreeSeqScan(ResourceOwner owner, BTreeSeqScan *scan)
{
	UnregisterResourceReleaseCallback(ResOwnerReleaseBTreeSeqScanCallback, scan);
}

#endif
