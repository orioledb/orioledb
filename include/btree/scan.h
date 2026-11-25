/*-------------------------------------------------------------------------
 *
 * scan.h
 *		Declarations for sequential scan of OrioleDB B-tree.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/include/btree/scan.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef __BTREE_SCAN_H__
#define __BTREE_SCAN_H__

#include "btree/btree.h"
#include "btree/page_contents.h"
#include "tableam/key_range.h"

#include "executor/tuptable.h"
#include "utils/sampling.h"

typedef struct
{
	int			pageLoadTrancheId,
				downlinksPublishTrancheId;
} BTreeScanShmem;

typedef struct BTreeSeqScan BTreeSeqScan;

typedef struct BTreeSeqScanCallbacks
{
	bool		(*isRangeValid) (OTuple low, OTuple high, void *arg);

	/*
	 * Rewrite key->tuple with the smallest key the scan still needs at or
	 * after the position it carries (a NULL tuple means "from the start of
	 * the tree"), returning false when nothing is left.
	 *
	 * keyType says how to interpret the incoming position and drives the
	 * bitmap-directed walk at two levels: - BTreeKeyLeafTuple: the position
	 * is the current leaf tuple; used by the per-tuple leaf walk. -
	 * BTreeKeyNonLeafKey: the position is an internal-page boundary (a
	 * downlink separator or page hikey, an exclusive upper bound); used to
	 * skip whole internal pages / downlinks that hold no wanted keys and to
	 * descend straight to the covering one.  Always called with inclusive.
	 *
	 * When inclusive is false the result is strictly greater than the
	 * position.
	 */
	bool		(*getNextKey) (OFixedKey *key, BTreeKeyType keyType,
							   bool inclusive, void *arg);
} BTreeSeqScanCallbacks;

extern BTreeScanShmem *btreeScanShmem;

extern Size btree_scan_shmem_needs(void);
extern void btree_scan_init_shmem(Pointer ptr, bool found);
extern BTreeSeqScan *make_btree_seq_scan(BTreeDescr *desc,
										 OSnapshot *oSnapshot,
										 void *poscan);
extern BTreeSeqScan *make_btree_seq_scan_cb(BTreeDescr *desc,
											OSnapshot *oSnapshot,
											BTreeSeqScanCallbacks *cb,
											void *arg);
extern BTreeSeqScan *make_btree_seq_scan_cb_parallel(BTreeDescr *desc,
													 OSnapshot *oSnapshot,
													 BTreeSeqScanCallbacks *cb,
													 void *arg,
													 void *poscan);
extern BTreeSeqScan *make_btree_sampling_scan(BTreeDescr *desc,
											  BlockSampler sampler);
extern OTuple btree_seq_scan_getnext(BTreeSeqScan *scan, MemoryContext mctx,
									 CommitSeqNo *tupleCsn,
									 BTreeLocationHint *hint);
extern int	btree_seq_scan_getnext_batch(BTreeSeqScan *scan,
										 MemoryContext mctx, OTuple **tuples,
										 CommitSeqNo *tupleCsn,
										 BTreeLocationHint *hint,
										 bool *borrowed);
extern OTuple btree_seq_scan_getnext_raw(BTreeSeqScan *scan, MemoryContext mctx,
										 bool *end, BTreeLocationHint *hint);
extern BTreeSeqScan *btree_hold_checkpoint_image(BTreeDescr *desc,
												 uint32 *chkpNum);
extern void free_btree_seq_scan(BTreeSeqScan *scan);
extern void btree_seq_scan_set_range_filter(BTreeSeqScan *scan,
											OBTreeKeyRange *scanRange);
extern void btree_seq_scan_set_callbacks(BTreeSeqScan *scan,
										 BTreeSeqScanCallbacks *cb, void *arg);
extern void btree_seq_scan_set_ordered(BTreeSeqScan *scan, bool ordered,
									   ScanDirection scanDir);
extern void seq_scans_cleanup(void);
extern int	meta_page_get_num_seq_scans(OInMemoryBlkno metaPageBlkno);
extern void btree_seq_scans_reregister(BTreeDescr *desc);

#endif							/* __BTREE_SCAN_H__ */
