/*-------------------------------------------------------------------------
 *
 * index_scan.h
 *		Declarations for index scan of OrioleDB table.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/include/tableam/index_scan.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef __TABLEAM_INDEX_SCAN_H__
#define __TABLEAM_INDEX_SCAN_H__

#include "tableam/key_range.h"
#include "tableam/scan.h"

#include "access/nbtree.h"
#include "access/sdir.h"
#include "btree/iterator.h"
#include "btree/scan.h"

#define O_SCAN_PRIMARY_PREFETCH FASTPATH_PREFETCH_MAX

/*
 * The next rows of a batch that are looked up in the primary index, see
 * o_exec_prefetch_primary().
 */
typedef struct OScanPrimaryPrefetch
{
	/* primary leaves of the rows, being loaded into cache */
	BTreeLocationHint hints[O_SCAN_PRIMARY_PREFETCH];
	/* and the chunks of their keys, where the prefetch found them */
	FastpathLeafChunk chunks[O_SCAN_PRIMARY_PREFETCH];
	/* their keys and fast-path searches, ready for the lookups */
	OBTreeKeyBound bounds[O_SCAN_PRIMARY_PREFETCH];
	FastpathFindDownlinkMeta metas[O_SCAN_PRIMARY_PREFETCH];
} OScanPrimaryPrefetch;

typedef struct OScanState
{
	IndexScanDescData scandesc;
	OIndexNumber ixNum;
	MemoryContext cxt;

	/*
	 * set by orioledb_ambeginscan when the descriptor is absent under
	 * IsBinaryUpgrade: the scan yields no rows (see orioledb_amgettuple)
	 */
	bool		emptyScan;
	ScanDirection scanDir;
	/* parallel ordered (key-order) scan: read on-disk downlinks inline */
	bool		ordered;
	bool		addJunk;
	/* is only current index can be used in scan */
	bool		onlyCurIx;
	bool		returning;
	bool		curKeyRangeIsLoaded;

	/*
	 * False if is_tuple_valid() accepts every tuple of the current key range,
	 * so the call can be skipped.  Set wherever the range is built, and true
	 * until then.
	 */
	bool		tupleValidNeeded;
	int			numPrefixExactKeys;
	bool		exact;
#if PG_VERSION_NUM >= 180000

	/*
	 * Skip-scan probe state.  Set when the current key range was opened over
	 * a skip array still in its sentinel (MINVAL/MAXVAL/ SearchNull-initial)
	 * or transition (SK_BT_NEXT/SK_BT_PRIOR) state; in that case the iterator
	 * is positioned at a probe range (broad slice over
	 * low_compare..high_compare, or exclusive past sk_argument), and the next
	 * non-NULL fetched tuple's leading-column value is used to pin
	 * sk_argument and reopen the iterator with a narrow point-bound range. If
	 * no tuple is found, the scan terminates naturally.
	 */
	bool		skipScanProbePending;
#endif
	OBTreeKeyRange curKeyRange;
	BTreeIterator *iterator;
	/* rows from o_btree_iterator_fetch_batch() */
	BTreeIteratorBatch batch;
	/* the batch's next rows to look up in the primary; allocated on first use */
	OScanPrimaryPrefetch *primaryPrefetch;
	int			primaryHintsCount;
	int			primaryHintsPos;

	/*
	 * Set by o_exec_fetch() to have o_iterate_index() stop once it starts a
	 * new key range, before fetching from it, so that the range's rows can
	 * come as a batch; rangeStarted says it did.
	 */
	bool		rangeStartOnly;
	bool		rangeStarted;
	/* The rows of the current key range end with the batch */
	bool		rangeEndsWithBatch;
	List	   *indexQuals;
	/* used only by direct modify functions */
	CmdType		cmd;
	OSnapshot	oSnapshot;
	/* Parallel index scan state (NULL for serial scans) */
	ParallelOScanDesc pidxscan;
	BTreeSeqScan *seqScan;
} OScanState;

typedef struct OIndexPlanState
{
	OPlanState	o_plan_state;
	OScanState	ostate;
	/* Used only in o_explain_custom_scan */
	List	   *stripped_indexquals;
	bool		onlyCurIx;
	struct ScanKeyData *iss_ScanKeys;
	int			iss_NumScanKeys;
	IndexRuntimeKeyInfo *iss_RuntimeKeys;
	int			iss_NumRuntimeKeys;
	bool		iss_RuntimeKeysReady;
	ExprContext *iss_RuntimeContext;

	/*
	 * Keep the index relation open for the lifetime of the scan so that
	 * ostate.scandesc.indexRelation remains valid.  _bt_preprocess_keys and
	 * related nbtree helpers read rd_opfamily / rd_indoption through this
	 * pointer; if the relation were closed and the relcache entry evicted,
	 * the pointer would dangle.
	 */
	Relation	indexRelation;
} OIndexPlanState;

/*
 * iteration code.
 */
#if PG_VERSION_NUM >= 180000
extern void init_index_scan_state(OPlanState *o_plan_state, OScanState *ostate,
								  Relation index, ExprContext *econtext,
								  Snapshot snapshot,
								  IndexRuntimeKeyInfo **runtimeKeys,
								  int *numRuntimeKeys,
								  ScanKeyData **scanKeys, int *numScanKeys);
#else
extern void init_index_scan_state(OPlanState *o_plan_state, OScanState *ostate,
								  Relation index, ExprContext *econtext,
								  IndexRuntimeKeyInfo **runtimeKeys,
								  int *numRuntimeKeys,
								  ScanKeyData **scanKeys, int *numScanKeys);
#endif
extern OTuple o_iterate_index(OIndexDescr *indexDescr, OScanState *ostate,
							  CommitSeqNo *tupleCsn, MemoryContext tupleCxt,
							  BTreeLocationHint *hint);
extern OTuple o_index_scan_getnext(OTableDescr *descr, OScanState *ostate,
								   CommitSeqNo *tupleCsn,
								   bool scan_primary, MemoryContext tupleCxt,
								   BTreeLocationHint *hint);
extern TupleTableSlot *o_exec_fetch(OScanState *ostate, ScanState *ss);
extern bool o_exec_qual(ExprContext *econtext, ExprState *qual,
						TupleTableSlot *slot);
extern TupleTableSlot *o_exec_project(ProjectionInfo *projInfo,
									  ExprContext *econtext,
									  TupleTableSlot *scanTuple,
									  TupleTableSlot *innerTuple);

extern int	o_adjust_num_prefix_exact_keys(BTScanOpaque so, int numPrefixExactKeys);
extern void o_preprocess_keys(IndexScanDesc scan);

/* explain analyze */
extern void eanalyze_counters_init(OEACallsCounters *eacc, OTableDescr *descr);
extern void eanalyze_counters_explain(OTableDescr *descr,
									  OEACallsCounters *counters,
									  ExplainState *es);

extern int	o_get_num_prefix_exact_keys(ScanKey scankey, int nscankeys);

#endif							/* __TABLEAM_INDEX_SCAN_H__ */
