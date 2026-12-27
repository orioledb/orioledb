/*-------------------------------------------------------------------------
 *
 * indices.h
 *		Indices routines.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/include/catalog/indices.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef __INDICES_H__
#define __INDICES_H__

#include "postgres.h"

#include "orioledb.h"

#include "catalog/o_tables.h"
#include "tableam/descr.h"
#include "utils/jsonb.h"

#define recovery_first_worker 	 (0)
#define recovery_last_worker 	 (recovery_pool_size_guc - 1)
#define recovery_workers		 (recovery_pool_size_guc)
#define index_build_leader 		 (recovery_pool_size_guc)
#define index_build_first_worker (recovery_pool_size_guc + 1)
#define index_build_last_worker  (recovery_pool_size_guc + recovery_idx_pool_size_guc - 1)
#define index_build_workers 	 (recovery_idx_pool_size_guc - 1)

/*
 * Status record for spooling/sorting phase.
 */
typedef struct oIdxSpool
{
	Tuplesortstate **sortstates;	/* state data for tuplesort.c */
	Relation	index;
	OTable	   *o_table;
	OTable	   *old_o_table;
	OTableDescr *descr;
	OTableDescr *old_descr;
	bool		isunique;

} oIdxSpool;

/*
 * Status for index builds performed in parallel. This is allocated in a
 * dynamic shared memory segment or recovery workers shared memory pool.
 * Note that there is a separate tuplesort TOC entry, private to tuplesort.c
 * but allocated by this module on its behalf.
 */
typedef struct oIdxShared
{
	/*
	 * These fields are not modified during the sort.  They primarily exist
	 * for the benefit of worker processes that need to create oIdxSpool state
	 * corresponding to that used by the leader.
	 */
	bool		isunique;
	bool		isconcurrent;
	int			scantuplesortstates;

	/*
	 * workersdonecv is used to monitor the progress of workers.  All parallel
	 * participants must indicate that they are done before leader can use
	 * mutable state that workers maintain during scan (and before leader can
	 * proceed to tuplesort_performsort()).
	 */
	ConditionVariable workersdonecv;

	/* recoverycv is used to coordinate index build queue in recovery */
	ConditionVariable recoveryjoinedcv;

	/*
	 * mutex protects all fields before heapdesc.
	 *
	 * These fields contain status information of interest to B-Tree index
	 * builds that must work just the same when an index is built in parallel.
	 */
	slock_t		mutex;

	/*
	 * Mutable state that is maintained by workers, and reported back to
	 * leader at end of parallel scan.
	 *
	 * nparticipantsdone is number of worker processes finished.
	 *
	 * reltuples is the total number of input heap tuples.
	 *
	 * The total number of tuples that made it into each index is kept after
	 * the serialized tables; see o_index_shared_indtuples().
	 */
	int			nparticipantsdone;

	/*
	 * Set by a participant whose build raised, so the leader stops waiting
	 * for a report that is never coming.  A participant that swallows its
	 * error and just leaves would otherwise park the leader in
	 * _o_index_parallel_heapscan() forever.
	 */
	bool		participantfailed;
	int			nrecoveryworkersjoined;

	/*
	 * The leader's snapshot retain locations.  A recovery participant retains
	 * the same undo itself: on error the leader stops retaining without
	 * waiting for the participants.
	 */
	UndoLocation retainUndoLocations[UndoLogsCount];

	/* What a build of a single index reads the table by */
	OSnapshot	snapshot;
	/* Does it fail on a row the index cannot take? */
	bool		strict;

	double		reltuples;

	/* Oriole-specific */
	void		(*worker_heap_sort_fn) (oIdxSpool *, void *, Sharedsort **, int worker_sortmem, bool progress);
	ParallelOScanDescData poscan;
	OIndexNumber ix_num;
	Size		o_table_size;
	Size		old_o_table_size;
	bool		isrebuild;
	char		o_table_serialized[FLEXIBLE_ARRAY_MEMBER];
	/* old_o_table_serialized follows */
} oIdxShared;

/*
 * One tuple count per index of the table being built, after the serialized
 * tables.  A table can have more indexes than any fixed-size array allows.
 */
static inline double *
o_index_shared_indtuples(oIdxShared *btshared)
{
	return (double *) (void *) ((char *) btshared +
								MAXALIGN(offsetof(oIdxShared, o_table_serialized) +
										 btshared->o_table_size +
										 btshared->old_o_table_size));
}

extern void o_index_parallel_report_participant_failure(shm_toc *toc);
extern bool o_index_parallel_participant_failed(oIdxShared *btshared);

extern void o_define_index_validate(ORelOids oids, Relation index, IndexInfo *indexInfo, OTable *o_table);
extern void o_define_index(Relation heap, Relation index, Oid indoid, bool reindex,
						   OIndexNumber old_ix_num, Oid oldTblRelnode,
						   bool skip_build,
						   IndexBuildResult *result);

/*
 * Phase 3 of CIC: build the index from a fresh snapshot, drain the
 * spool, flip OIndex.state to VALID.  Called from
 * orioledb_index_validate_scan when the index is in BUILDING state.
 */
extern void o_define_index_concurrent_finish(Relation heap, Relation index,
											 Snapshot snapshot);

extern void o_index_drop(Relation tbl, OIndexNumber ix_num);
extern OIndexNumber o_find_ix_num_by_name(OTableDescr *descr,
										  char *ix_name);
extern OIndexNumber o_find_ix_num_by_reloid(OTableDescr *descr, Oid reloid);
extern Jsonb *cic_stopevent_params(ORelOids idx_oids, const char *idx_name);
extern bool is_in_indexes_rebuild(void);

extern void rebuild_indices_insert_placeholders(OTableDescr *descr);
extern void rebuild_indices(OTable *old_o_table, OTableDescr *old_descr,
							OTable *o_table, OTableDescr *descr,
							bool in_dedicated_recovery_worker,
							IndexBuildResult *result);
extern void assign_new_oids(OTable *oTable, Relation rel, bool drop_pkey);
extern void recreate_o_table(OTable *old_o_table, OTable *o_table);
extern void build_secondary_index(Oid oldTblRelnode, OTable *o_table,
								  OTableDescr *descr, OIndexNumber ix_num,
								  bool in_dedicated_recovery_worker,
								  OSnapshot *snapshot,
								  IndexBuildResult *result);
PGDLLEXPORT void _o_index_parallel_build_main(dsm_segment *seg, shm_toc *toc);
extern void _o_index_parallel_build_inner(dsm_segment *seg, shm_toc *toc,
										  OTable *recovery_o_table, OTable *recovery_old_o_table);
extern void drop_primary_index(Relation rel, OTable *o_table);
#endif							/* __INDICES_H__ */
