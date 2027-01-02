/*-------------------------------------------------------------------------
 *
 * worker.c
 *		Recovery worker process implementation for orioledb engine.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/recovery/worker.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "orioledb.h"

#include "btree/modify.h"
#include "catalog/indices.h"
#include "catalog/o_sys_cache.h"
#include "catalog/o_tablespaces.h"
#include "catalog/o_tables.h"
#include "recovery/recovery.h"
#include "recovery/internal.h"
#include "recovery/wal_partial.h"
#include "storage/itemptr.h"
#include "tableam/descr.h"
#include "tableam/operations.h"
#include "tableam/tree.h"
#include "transam/oxid.h"
#include "tuple/slot.h"
#include "utils/stopevent.h"
#include "workers/interrupt.h"

#include "miscadmin.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/condition_variable.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/pmsignal.h"
#include "storage/procsignal.h"
#include "storage/proc.h"
#include "storage/shm_mq.h"
#include "storage/sinvaladt.h"
#include "utils/inval.h"
#include "utils/syscache.h"
#include "utils/timeout.h"
#include "utils/wait_event.h"

#define QUEUE_READ_USLEEP_BASE		(10)
#define QUEUE_READ_USLEEP_MULTIPLIER	(2)
#define QUEUE_READ_USLEEP_MAX		(1024 * QUEUE_READ_USLEEP_BASE)

static bool detached = false;
static XLogRecPtr my_ptr;
static bool recovery_initialized = false;
static bool recovery_needs_feedback = false;

static void recovery_queue_process(shm_mq_handle *queue, int id);
static Jsonb *worker_apply_stopevent_params(OTableDescr *descr);
static inline Pointer recovery_queue_read(shm_mq_handle *queue, Size *data_size, int id);
static void apply_tbl_modify_record(OTableDescr *descr,
									RecoveryMsgType type,
									OTuple p, OXid oxid, CommitSeqNo csn);
static void apply_tbl_insert(OTableDescr *descr, OTuple tuple,
							 OXid oxid, CommitSeqNo csn);
static void apply_tbl_delete(OTableDescr *descr, OTuple key,
							 OXid oxid, CommitSeqNo csn);
static void apply_tbl_update(OTableDescr *descr, OTuple tuple,
							 OXid oxid, CommitSeqNo csn);
static void ReleaseWorkerResources(bool isCommit);

typedef struct
{
	OTuple		tuple;
	OTuple		key;
	CommitSeqNo csn;
	OTableDescr *descr;			/* for set_pending_sk_marker_from_tup_copy */
} CallbackTupleCopy;

static void
set_pending_sk_marker_from_tup_copy(UndoLocation pkUndoLoc, void *arg)
{
	set_pending_sk_marker(((CallbackTupleCopy *) arg)->descr, pkUndoLoc);
}

/*
 * Used by apply_tbl_insert(), where callbackInfo.arg is unused by the
 * modify callbacks themselves -- we repurpose it to carry the
 * OTableDescr for the post-undo hook.
 */
static void
set_pending_sk_marker_from_descr(UndoLocation pkUndoLoc, void *arg)
{
	set_pending_sk_marker((OTableDescr *) arg, pkUndoLoc);
}

/* Leaves the tuple as it is: the caller is after a deleted one */
static OBTreeModifyCallbackAction
recovery_keep_callback(BTreeDescr *descr,
					   OTuple tup, OTuple *newtup, OXid oxid,
					   OTupleXactInfo xactInfo, UndoLocation location,
					   RowLockMode *lock_mode, BTreeLocationHint *hint, void *arg)
{
	return OBTreeCallbackActionDoNothing;
}

/*
 * Callback examples which stores modified tuple as arg.
 */
static OBTreeModifyCallbackAction
o_delete_copy_callback(BTreeDescr *descr,
					   OTuple tup, OTuple *newtup, OXid oxid,
					   OTupleXactInfo xactInfo, UndoLocation location,
					   RowLockMode *lock_mode, BTreeLocationHint *hint, void *arg)
{
	CallbackTupleCopy *copyArg = (CallbackTupleCopy *) arg;

	if (descr->type == oIndexPrimary || descr->type == oIndexToast)
	{
		if (RECOVERY_WRITTEN_BY(xactInfo, oxid) &&
			o_tuple_get_version(tup) > o_tuple_get_version(copyArg->key))
			return OBTreeCallbackActionUndo;
	}

	if (descr->type == oIndexPrimary)
	{
		OIndexDescr *id = (OIndexDescr *) descr->arg;
		Size		sz = o_tuple_size(tup, &id->leafSpec);

		copyArg->tuple.data = (Pointer) palloc(sz);
		copyArg->tuple.formatFlags = tup.formatFlags;
		memcpy(copyArg->tuple.data, tup.data, sz);
		if (XACT_INFO_IS_FINISHED(xactInfo))
			copyArg->csn = COMMITSEQNO_MAX_NORMAL;
		else
			copyArg->csn = COMMITSEQNO_INPROGRESS;
	}
	return OBTreeCallbackActionDelete;
}

static OBTreeModifyCallbackAction
o_update_copy_callback(BTreeDescr *descr,
					   OTuple tup, OTuple *newtup, OXid oxid,
					   OTupleXactInfo xactInfo, UndoLocation location,
					   RowLockMode *lock_mode, BTreeLocationHint *hint, void *arg)
{
	CallbackTupleCopy *copyArg = (CallbackTupleCopy *) arg;

	if (descr->type == oIndexPrimary || descr->type == oIndexToast)
	{
		if (RECOVERY_WRITTEN_BY(xactInfo, oxid) &&
			o_tuple_get_version(tup) >= o_tuple_get_version(*newtup))
			return OBTreeCallbackActionUndo;
	}

	if (descr->type == oIndexPrimary)
	{
		OIndexDescr *id = (OIndexDescr *) descr->arg;
		Size		sz = o_tuple_size(tup, &id->leafSpec);

		copyArg->tuple.data = (Pointer) palloc(sz);
		copyArg->tuple.formatFlags = tup.formatFlags;
		memcpy(copyArg->tuple.data, tup.data, sz);
		if (XACT_INFO_IS_FINISHED(xactInfo))
			copyArg->csn = COMMITSEQNO_MAX_NORMAL;
		else
			copyArg->csn = COMMITSEQNO_INPROGRESS;
	}
	return OBTreeCallbackActionUpdate;
}

/*
 * Registers a new recovery worker. Returns NULL typically if no background
 * workers slots available.
 */
BackgroundWorkerHandle *
recovery_worker_register(int worker_id)
{
	char		worker_name[128];
	BackgroundWorker worker;
	BackgroundWorkerHandle *handle = NULL;

	sprintf(worker_name, "orioledb recovery worker %d", worker_id);
	/* Set up background worker parameters */
	memset(&worker, 0, sizeof(worker));
	worker.bgw_flags = BGWORKER_SHMEM_ACCESS;
	worker.bgw_start_time = BgWorkerStart_PostmasterStart;
	worker.bgw_restart_time = BGW_NEVER_RESTART;
	worker.bgw_main_arg = worker_id;
	strcpy(worker.bgw_library_name, "orioledb");
	strcpy(worker.bgw_function_name, "recovery_worker_main");
	strcpy(worker.bgw_name, worker_name);
	strcpy(worker.bgw_type, "orioledb recovery worker");

	if (MyProcPid == PostmasterPid)
	{
		RegisterBackgroundWorker(&worker);
	}
	else
	{
		worker.bgw_notify_pid = MyProcPid;
		RegisterDynamicBackgroundWorker(&worker, &handle);
	}

	return handle;
}

/*
 * Recovery worker main function.
 */
void
recovery_worker_main(Datum main_arg)
{
	shm_mq_handle *recovery_worker_queue = NULL;

	PG_TRY();
	{
		int			id = main_arg;

		elog(LOG, "orioledb recovery worker %d started.", id);

		/* enable timeout for relation lock */
		RegisterTimeout(DEADLOCK_TIMEOUT, CheckDeadLockAlert);
		/* enable relation cache invalidation (remove old table descriptors) */
		RelationCacheInitialize();
		SharedInvalBackendInit(false);

		SetProcessingMode(NormalProcessing);

		ResetLatch(MyLatch);

		pqsignal(SIGTERM, SignalHandlerForShutdownRequest);
		pqsignal(SIGUSR1, procsignal_sigusr1_handler);
		BackgroundWorkerUnblockSignals();

		shm_mq_set_receiver(GET_WORKER_QUEUE(id), MyProc);
		recovery_worker_queue = shm_mq_attach(GET_WORKER_QUEUE(id), NULL, NULL);

		/*
		 * Register before processing anything, not on the first
		 * RecoveryMsgTypeInit.  The checkpointer's shutdown wait keeps
		 * waiting on any worker that has not marked itself gone, and a worker
		 * which never receives a message would otherwise exit without the
		 * callback ever running -- wedging the shutdown restartpoint.
		 */
		before_shmem_exit(recovery_on_proc_exit, Int32GetDatum(id));

		my_ptr = pg_atomic_read_u64(&worker_ptrs[id].commitPtr);
		recovery_queue_process(recovery_worker_queue, id);

		/* Exit without calling recovery_finish() in case of interrupts */
		o_worker_handle_interrupts();

		/* In case of unexpected detach exit without calling recovery_finish() */
		if (detached)
			ereport(ERROR,
					(errmsg("orioledb recovery worker %d finished: unexpected detach from recovery messages queue.",
							id)));

		shm_mq_detach(recovery_worker_queue);
		recovery_worker_queue = NULL;

		recovery_finish(id);
		LockReleaseSession(DEFAULT_LOCKMETHOD);

		if (id <= index_build_leader)
			pg_atomic_fetch_add_u32(worker_finish_count, 1);
		else
			pg_atomic_fetch_add_u32(idx_worker_finish_count, 1);

		elog(LOG, "orioledb recovery worker %d finished.", id);
		proc_exit(0);
	}
	PG_CATCH();
	{
		/*
		 * If this worker was sleeping on a ConditionVariable (e.g. in a DSM
		 * segment during parallel index build), cancel the sleep before we
		 * detach DSM.  Otherwise ProcKill -> ConditionVariableCancelSleep
		 * will try to access already-unmapped memory and SIGSEGV.
		 */
		ConditionVariableCancelSleep();

		if (recovery_worker_queue != NULL)
		{
			/* detach from queue if attached */
			shm_mq_detach(recovery_worker_queue);
		}

		/*
		 * Release all resources. We care mostly about temporary files which
		 * are freed in RESOURCE_RELEASE_AFTER_LOCKS phase for conventional
		 * temp-files and RESOURCE_RELEASE_BEFORE_LOCKS for SharedFileSet
		 * which are tracked in dsm. But it is safer to release everything.
		 */

		ReleaseWorkerResources(false);

		/*
		 * Don't call recovery_finish().  We haven't receive the finish
		 * message from main recovery process.  So, we aren't promoted.
		 * Information about running transactions might be needed by
		 * checkpoint.
		 */
		LockReleaseSession(DEFAULT_LOCKMETHOD);
		PG_RE_THROW();
	}
	PG_END_TRY();
}

ParallelRecoveryContext *
CreateParallelRecoveryContext(int nworkers)
{
	ParallelRecoveryContext *context;

	context = palloc0(sizeof(ParallelRecoveryContext));
	context->nworkers = nworkers;
	shm_toc_initialize_estimator(&context->estimator);

	return context;
}

void
InitializeParallelRecoveryDSM(ParallelRecoveryContext *context)
{
	Size		segsize = 0;

	segsize = shm_toc_estimate(&context->estimator);

	if (context->nworkers > 0)
		context->seg = dsm_create(segsize, DSM_CREATE_NULL_IF_MAXSEGMENTS);
	if (context->seg != NULL)
		context->toc = shm_toc_create(O_PARALLEL_RECOVERY_MAGIC,
									  dsm_segment_address(context->seg),
									  segsize);
	else
	{
		context->nworkers = 0;
		context->private_memory = MemoryContextAlloc(TopMemoryContext, segsize);
		context->toc = shm_toc_create(O_PARALLEL_RECOVERY_MAGIC,
									  context->private_memory,
									  segsize);
	}
}

void
DestroyParallelRecoveryContext(ParallelRecoveryContext *context)
{
	if (context->seg != NULL)
	{
		dsm_detach(context->seg);
		context->seg = NULL;
	}

	/*
	 * If this parallel context is actually in private memory rather than
	 * shared memory, free that memory instead.
	 */
	if (context->private_memory != NULL)
	{
		pfree(context->private_memory);
		context->private_memory = NULL;
	}

	pfree(context);
}

static inline void
update_worker_ptr(int worker_id, XLogRecPtr ptr)
{
	pg_atomic_add_fetch_u32(worker_ptrs_changes, 1);

	pg_atomic_write_u64(&worker_ptrs[worker_id].commitPtr, ptr);

	pg_atomic_add_fetch_u32(worker_ptrs_changes, 1);
	my_ptr = ptr;
}

/*
 * Reads messages from recovery queue and applies modify records to BTrees.
 */
static void
recovery_queue_process(shm_mq_handle *queue, int id)
{
	RecoveryMsgOXidPtr *oxid_ptr_record;
	RecoveryMsgPtr *csn_record;
	RecoveryMsgHeader *recovery_header;
	OTableDescr *descr = NULL;
	OIndexDescr *indexDescr = NULL;
	Pointer		data;
	OIndexType	ix_type;
	ORelOids	oids = {InvalidOid, InvalidOid, InvalidOid};
	int			tuple_len;
	Size		data_size,
				data_pos;
	MemoryContext recovery_context;
	bool		finished = false;
	OXid		oxid;

	recovery_context = AllocSetContextCreate(CurrentMemoryContext,
											 "recovery worker context",
											 ALLOCSET_DEFAULT_SIZES);

	while (!finished)
	{
		data = recovery_queue_read(queue, &data_size, id);
		if (detached || ShutdownRequestPending)
			break;

		Assert(data != NULL);
		data_pos = 0;
		while (data_pos < data_size)
		{
			RecoveryMsgType type;

			recovery_header = (RecoveryMsgHeader *) (data + data_pos);
			type = (recovery_header->type & RECOVERY_MSG_OPERATION_MASK);

			if (type == RecoveryMsgTypeInsert ||
				type == RecoveryMsgTypeUpdate ||
				type == RecoveryMsgTypeUpdatePartial ||
				type == RecoveryMsgTypeDelete ||
				type == RecoveryMsgTypeBridgeErase)
			{
				OTuple		tuple;

				data_pos += sizeof(RecoveryMsgHeader);
				if (recovery_header->type & RECOVERY_MODIFY_OXID)
				{
					memcpy(&oxid, data + data_pos, sizeof(OXid));
					data_pos += sizeof(OXid);
					recovery_switch_to_oxid(oxid, id);
				}

				if (recovery_header->type & RECOVERY_MODIFY_OIDS)
				{
					char	   *prefix;
					char	   *db_prefix;

					memcpy(&oids, data + data_pos, sizeof(ORelOids));
					data_pos += sizeof(ORelOids);
					ix_type = *(data + data_pos);
					data_pos++;
					if (descr)
					{
						table_descr_dec_refcnt(descr);
						descr = NULL;
					}
					AcceptInvalidationMessages();
					if (ix_type == oIndexInvalid)
					{
						descr = o_fetch_table_descr(oids);
						table_descr_inc_refcnt(descr);
						indexDescr = GET_PRIMARY(descr);
					}
					else
					{
						indexDescr = o_fetch_index_descr(oids, ix_type,
														 false,
														 NULL);
					}
					o_get_prefixes_for_tablespace(oids.datoid,
												  indexDescr->desc.oids.spcoid,
												  &prefix, &db_prefix);
					o_verify_dir_exists_or_create(prefix, NULL, NULL);
					o_verify_dir_exists_or_create(db_prefix, NULL, NULL);
					pfree(db_prefix);
				}

				if (type == RecoveryMsgTypeBridgeErase)
				{
					ItemPointerData iptr;

					memcpy(&iptr, data + data_pos, sizeof(iptr));
					data_pos += sizeof(iptr);
					data_pos = MAXALIGN(data_pos);

					replay_erase_bridge_item(indexDescr, &iptr);
				}
				else
				{
					memcpy(&tuple_len, data + data_pos, sizeof(int));
					data_pos += sizeof(int);
					memcpy(&tuple.formatFlags, data + data_pos, 1);
					data_pos++;
					data_pos = MAXALIGN(data_pos);

					if (indexDescr != NULL)
					{
						Assert(ORelOidsIsValid(oids));

						tuple.data = data + data_pos;
						if (type == RecoveryMsgTypeUpdatePartial)
						{
							descr = recovery_partial_update_descr(descr,
																  tuple);
							indexDescr = GET_PRIMARY(descr);
						}
						STOPEVENT(STOPEVENT_RECOVERY_WORKER_APPLY,
								  worker_apply_stopevent_params(descr));
						apply_modify_record(descr, indexDescr,
											type,
											tuple);
					}
					data_pos += tuple_len;
					data_pos = MAXALIGN(data_pos);
				}
			}
			else if (type == RecoveryMsgTypeLeaderParallelIndexBuild)
			{
				RecoveryMsgLeaderIdxBuild *msg = (RecoveryMsgLeaderIdxBuild *) (data + data_pos);
				OTable	   *o_table,
						   *old_o_table = NULL;
				OTableDescr *o_descr;
				OTableDescr *old_o_descr = NULL;
				MemoryContext prev_context;

				prev_context = MemoryContextSwitchTo(recovery_context);

				o_descr = (OTableDescr *) palloc0(sizeof(OTableDescr));

				Assert(ORelOidsIsValid(msg->oids));
				recovery_oxid = msg->oxid;

				o_table = o_tables_get_extended(msg->oids, build_fetch_context(&o_non_deleted_snapshot, msg->o_table_version));
				Assert(o_table);
				Assert(o_table->version == msg->o_table_version);

				if (msg->isrebuild)
				{
					Assert(ORelOidsIsValid(msg->old_oids));

					old_o_table = o_tables_get_extended(msg->old_oids, build_fetch_context(&o_non_deleted_snapshot, msg->old_o_table_version));
					Assert(old_o_table);
					Assert(old_o_table->version == msg->old_o_table_version);
				}

				Assert(id == index_build_leader);
				Assert((msg->isrebuild && msg->ix_num == InvalidIndexNumber) || (!msg->isrebuild && msg->ix_num != InvalidIndexNumber));

				o_fill_tmp_table_descr(o_descr, o_table);

				if (msg->isrebuild)
				{
					old_o_descr = (OTableDescr *) palloc0(sizeof(OTableDescr));
					o_fill_tmp_table_descr(old_o_descr, old_o_table);
					rebuild_indices(old_o_table, old_o_descr, o_table, o_descr, true, NULL);
				}
				else
				{
					OIndex	   *fresh;
					OIndexState build_state;

					/*
					 * CIC: if this is a BUILDING secondary, the primary's own
					 * build can fail at validate-scan time (e.g. on a/b with
					 * b=0); we must not abort recovery on the replica when
					 * that happens.  Try the build, log on error, leave the
					 * placeholder in place.  Subsequent DML for this index is
					 * filtered out by apply_tbl_*.
					 */
					fresh = o_indices_get(o_table->indices[msg->ix_num].oids,
										  o_table->indices[msg->ix_num].type);
					build_state = fresh ? fresh->state : OINDEX_STATE_VALID;
					if (fresh)
						free_o_index(fresh);

					if (build_state != OINDEX_STATE_VALID)
					{
						MemoryContext saved_mctx = CurrentMemoryContext;
						ResourceOwner saved_owner = CurrentResourceOwner;
						ResourceOwner try_owner;
						ORelOids	deferred_oids = o_table->indices[msg->ix_num].oids;

						try_owner = ResourceOwnerCreate(saved_owner, "cic build try");
						CurrentResourceOwner = try_owner;
						PG_TRY();
						{
							build_secondary_index(msg->old_oids.relnode,
												  o_table, o_descr,
												  msg->ix_num, true, NULL);
						}
						PG_CATCH();
						{
							ErrorData  *edata;

							/*
							 * The build may raise while sleeping on a
							 * condition variable in its DSM segment, which
							 * the release of try_owner below unmaps.
							 */
							ConditionVariableCancelSleep();

							MemoryContextSwitchTo(saved_mctx);
							edata = CopyErrorData();
							FlushErrorState();
							ereport(LOG,
									(errmsg("CIC replay: build of BUILDING "
											"secondary (%u,%u,%u) deferred: %s",
											deferred_oids.datoid,
											deferred_oids.reloid,
											deferred_oids.relnode,
											edata->message)));
							FreeErrorData(edata);

							/*
							 * build_secondary_index() clears the retained
							 * undo locations only when it succeeds.
							 */
							for (int i = 0; i < (int) UndoLogsCount; i++)
								clear_my_snapshot_retain_location((UndoLogType) i);
						}
						PG_END_TRY();

						/*
						 * Release whatever the build accumulated under the
						 * temp owner (works for both success and the caught
						 * error path), restore the outer owner, then drop the
						 * temp.
						 */
						ResourceOwnerRelease(try_owner,
											 RESOURCE_RELEASE_BEFORE_LOCKS,
											 false, false);
						ResourceOwnerRelease(try_owner,
											 RESOURCE_RELEASE_LOCKS,
											 false, false);
						ResourceOwnerRelease(try_owner,
											 RESOURCE_RELEASE_AFTER_LOCKS,
											 false, false);
						CurrentResourceOwner = saved_owner;
						ResourceOwnerDelete(try_owner);
					}
					else
					{
						build_secondary_index(msg->old_oids.relnode,
											  o_table, o_descr,
											  msg->ix_num, true, NULL);
					}
				}

				/*
				 * Wake up the other recovery processes that may wait to do
				 * their modify operations on this relation or to do oxid
				 * update
				 */
				pg_atomic_write_u64(recovery_index_completed_pos,
									msg->current_position);
				ConditionVariableBroadcast(recovery_index_cv);

				o_free_tmp_table_descr(o_descr);
				if (msg->isrebuild)
					o_free_tmp_table_descr(old_o_descr);

				MemoryContextReset(recovery_context);
				MemoryContextSwitchTo(prev_context);

				data_pos += sizeof(RecoveryMsgLeaderIdxBuild);
			}
			else if (type == RecoveryMsgTypeWorkerParallelIndexBuild)
			{
				RecoveryMsgWorkerIdxBuild *msg = (RecoveryMsgWorkerIdxBuild *) (data + data_pos);
				dsm_segment *seg;
				shm_toc    *toc;
				MemoryContext prev_context;

				prev_context = MemoryContextSwitchTo(recovery_context);

				Assert(msg->seg_handle != DSM_HANDLE_INVALID);

				recovery_oxid = msg->oxid;

				Assert(id >= index_build_first_worker && id <= index_build_last_worker);

				/*
				 * Participate as a worker in parallel index build.
				 *
				 * The leader may have already torn down its DSM segment (e.g.
				 * CIC phase-1 replay caught a per-row error and returned
				 * through PG_CATCH).  Treat a missing DSM as "leader
				 * cancelled this build" rather than ERROR'ing out of
				 * recovery_worker_main entirely — the latter would
				 * terminate the worker, and PG's shm_mq doesn't clear
				 * mq_receiver on detach, so a restart can't reclaim the
				 * queue.  Stay alive, log, drop the message.
				 */

				seg = dsm_attach(msg->seg_handle);
				if (seg == NULL)
				{
					ereport(LOG,
							(errmsg("orioledb recovery worker %d: parallel index "
									"build DSM segment %u no longer mapped; "
									"leader must have aborted, skipping",
									id, msg->seg_handle)));
					data_pos += sizeof(RecoveryMsgWorkerIdxBuild);
					MemoryContextReset(recovery_context);
					MemoryContextSwitchTo(prev_context);
					continue;
				}

				toc = shm_toc_attach(O_PARALLEL_RECOVERY_MAGIC,
									 dsm_segment_address(seg));
				if (toc == NULL)
				{
					ereport(LOG,
							(errmsg("orioledb recovery worker %d: parallel index "
									"build DSM segment %u has invalid magic; "
									"leader must have aborted, skipping",
									id, msg->seg_handle)));
					dsm_detach(seg);
					data_pos += sizeof(RecoveryMsgWorkerIdxBuild);
					MemoryContextReset(recovery_context);
					MemoryContextSwitchTo(prev_context);
					continue;
				}

				/*
				 * Third race window: DSM was still mapped above, but the
				 * leader can still tear down its SharedFileSet before our
				 * tuplesort_attach_shared() inside the inner build picks it
				 * up.  PG core then raises ERROR ("could not attach to a
				 * SharedFileSet that is already destroyed") out of
				 * SharedFileSetAttach.  Letting that propagate exits the
				 * bgworker with code 1; the leader's
				 * recovery_workers_alive_range() probe then permanently flags
				 * the pool as incomplete and every subsequent CIC replay
				 * falls back to serial until the replica is restarted.  Treat
				 * the same way as the dsm_attach / shm_toc_attach misses
				 * above: swallow, log, drop the message, stay alive.
				 */
				PG_TRY();
				{
					_o_index_parallel_build_inner(seg, toc, NULL, NULL);
				}
				PG_CATCH();
				{
					ErrorData  *edata;
					MemoryContext ecxt;

					ecxt = MemoryContextSwitchTo(recovery_context);
					edata = CopyErrorData();
					FlushErrorState();

					/*
					 * Swallowing the error keeps this worker alive, but the
					 * leader is still counting reports.  Tell it the build
					 * failed, or it parks in _o_index_parallel_heapscan()
					 * forever and the startup process parks behind it in
					 * delay_if_queued_for_idxbuild() -- replay stops for
					 * good.  Harmless in the case this catch was written for,
					 * where the leader has already given up.
					 */
					o_index_parallel_report_participant_failure(toc);

					for (int i = 0; i < (int) UndoLogsCount; i++)
						clear_my_snapshot_retain_location((UndoLogType) i);

					ereport(LOG,
							(errmsg("orioledb recovery worker %d: parallel index "
									"build (DSM segment %u) aborted mid-flight: "
									"%s; leader must have aborted, skipping",
									id, msg->seg_handle, edata->message)));

					FreeErrorData(edata);
					MemoryContextSwitchTo(ecxt);
				}
				PG_END_TRY();

				dsm_detach(seg);

				MemoryContextReset(recovery_context);
				MemoryContextSwitchTo(prev_context);

				data_pos += sizeof(RecoveryMsgWorkerIdxBuild);
			}
			else if (type == RecoveryMsgTypeCommit)
			{
				oxid_ptr_record = (RecoveryMsgOXidPtr *) (data + data_pos);
				recovery_switch_to_oxid(oxid_ptr_record->oxid, id);
				recovery_finish_current_oxid(COMMITSEQNO_MAX_NORMAL - 1,
											 oxid_ptr_record->ptr,
											 id,
											 false);
				update_worker_ptr(id, oxid_ptr_record->ptr);
				if (oxid_ptr_record->needsFeedback)
					recovery_needs_feedback = true;
				data_pos += sizeof(RecoveryMsgOXidPtr);
			}
			else if (type == RecoveryMsgTypeRollback)
			{
				oxid_ptr_record = (RecoveryMsgOXidPtr *) (data + data_pos);
				recovery_switch_to_oxid(oxid_ptr_record->oxid, id);
				recovery_finish_current_oxid(COMMITSEQNO_ABORTED,
											 oxid_ptr_record->ptr,
											 id,
											 false);
				update_worker_ptr(id, oxid_ptr_record->ptr);
				data_pos += sizeof(RecoveryMsgOXidPtr);
			}
			else if (type == RecoveryMsgTypeSynchronize)
			{
				csn_record = (RecoveryMsgPtr *) (data + data_pos);
				update_worker_ptr(id, csn_record->ptr);
				data_pos += sizeof(RecoveryMsgPtr);
			}
			else if (type == RecoveryMsgTypeFinished)
			{
				if (id == index_build_leader)
					idx_workers_shutdown();
				finished = true;
				break;
			}
			else if (type == RecoveryMsgTypeToastConsistent)
			{
				toast_consistent = true;
				data_pos += sizeof(RecoveryMsgEmpty);
			}
			else if (type == RecoveryMsgTypeSavepoint)
			{
				RecoveryMsgSavepoint *msg;

				msg = (RecoveryMsgSavepoint *) (data + data_pos);
				recovery_switch_to_oxid(msg->oxid, id);
				recovery_savepoint(msg->parentSubId, id);
				data_pos += sizeof(RecoveryMsgSavepoint);
			}
			else if (type == RecoveryMsgTypeRollbackToSavepoint)
			{
				RecoveryMsgRollbackToSavepoint *msg;

				msg = (RecoveryMsgRollbackToSavepoint *) (data + data_pos);
				recovery_switch_to_oxid(msg->oxid, id);
				recovery_rollback_to_savepoint(msg->parentSubId, id);
				update_worker_ptr(id, msg->ptr);
				data_pos += sizeof(RecoveryMsgRollbackToSavepoint);
			}
			else if (type == RecoveryMsgTypeInit)
			{
				Assert(!recovery_initialized);
				recovery_init(id);
				recovery_initialized = true;
				data_pos += sizeof(RecoveryMsgEmpty);
			}
			else
			{
				Assert(false);
			}
			data_pos = MAXALIGN(data_pos);
		}
		pg_atomic_fetch_add_u64(&worker_ptrs[id].appliedChunks, 1);
		update_recovery_undo_loc_flush(false, id);
	}
	if (descr)
		table_descr_dec_refcnt(descr);

	MemoryContextDelete(recovery_context);
}

/*
 * Keep the bridge ctid counter ahead of the ctids the WAL has already handed
 * out (issue #1179).
 *
 * The counter lives in the primary tree's meta page, so it is only as current
 * as the last checkpoint; everything allocated since has to be recovered from
 * the records that used it.  Otherwise recovery leaves the counter inside the
 * range of ctids live rows already hold, and inserts fail against the bridge
 * index's unique constraint until it has walked past all of them -- or, where
 * the row it lands on is deleted but not yet vacuumed, succeed and give two
 * rows one bridge ctid.
 *
 * The bridge tree's own records cannot do this: they name the bridge index,
 * and the counter is not in that tree.  The primary record carries the ctid
 * as the row's first leaf field, or the second when the primary key is the
 * surrogate ctid.
 */
static void
recovery_bridge_ctid_update(OIndexDescr *id, OTuple tuple)
{
	ItemPointerData bridge_ctid;
	Datum		value;
	bool		isnull;

	Assert(id->bridging && id->desc.type == oIndexPrimary);

	value = o_fastgetattr(tuple, id->primaryIsCtid ? 2 : 1,
						  id->leafTupdesc, &id->leafSpec, &isnull);
	if (isnull)
		return;
	ItemPointerCopy((ItemPointer) DatumGetPointer(value), &bridge_ctid);

	o_btree_load_shmem(&id->desc);
	btree_bridge_ctid_update_if_needed(&id->desc, bridge_ctid);
}

/*
 * The table descriptor a partial update record has to be replayed with.
 *
 * Replay rebuilds the row from its fields, so it needs the version of the
 * table descriptor the primary built the row with.  A worker fetches the
 * descriptor only when the relation changes, so after an ALTER TABLE that
 * kept the relnode it may still hold the previous version.  Reloading keeps
 * the same hash entry, and its reference count with it.
 */
OTableDescr *
recovery_partial_update_descr(OTableDescr *descr, OTuple payload)
{
	uint32		version = o_wal_partial_update_get_version(payload.data);

	Assert(descr != NULL);
	if (descr->version != version)
	{
		OTableFetchContext ctx = {
			.snapshot = &o_non_deleted_snapshot,
			.version = version
		};
		ORelOids	oids = descr->oids;

		descr = o_fetch_table_descr_extended(oids, ctx);
		if (descr == NULL)
			elog(ERROR, "version %u of table [ %u %u %u ] for a partial update record is not found",
				 version, oids.datoid, oids.reloid, oids.relnode);
	}
	return descr;
}

/*
 * Exposes the table descriptor the worker is about to use.
 */
static Jsonb *
worker_apply_stopevent_params(OTableDescr *descr)
{
	JsonbParseState *state = NULL;
	Jsonb	   *params;
	MemoryContext mctx;

	if (descr == NULL)
		return NULL;

	mctx = MemoryContextSwitchTo(stopevents_cxt);
	pushJsonbValue(&state, WJB_BEGIN_OBJECT, NULL);
	jsonb_push_int8_key(&state, "reloid", descr->oids.reloid);
	jsonb_push_int8_key(&state, "natts", descr->tupdesc->natts);
	params = JsonbValueToJsonb(pushJsonbValue(&state, WJB_END_OBJECT, NULL));
	MemoryContextSwitchTo(mctx);

	return params;
}

/*
 * Apply the modify WAL record.
 */
void
apply_modify_record(OTableDescr *descr, OIndexDescr *id, uint16 type,
					OTuple p)
{
	OXid		oxid;

	if (type == RecoveryMsgTypeUpdatePartial)
	{
		OTuple		tuple;

		/*
		 * Replay owns the row's key, so the version found here is the one the
		 * update applies to.  No row, or a newer version, means a later
		 * record already shows in the checkpoint image.
		 */
		if (o_wal_partial_update_build(id, p.data, &tuple))
		{
			apply_modify_record(descr, id, RecoveryMsgTypeUpdate, tuple);
			pfree(tuple.data);
		}
		return;
	}

	oxid = get_current_oxid();

	if (id->bridging && id->desc.type == oIndexPrimary &&
		(type == RecoveryMsgTypeInsert || type == RecoveryMsgTypeUpdate))
		recovery_bridge_ctid_update(id, p);

	/*
	 * Don't apply changes to secondary indices before TOAST is consistent.
	 * Otherwise, values of secondary indices on TOASTed fields can be
	 * invalid.
	 */
	if (descr && toast_consistent)
	{
		/* Modify table */
		apply_tbl_modify_record(descr, type, p, oxid, COMMITSEQNO_INPROGRESS);
	}
	else
	{
		apply_btree_modify_record(&id->desc, type, p, oxid, COMMITSEQNO_INPROGRESS);
	}
}

/*
 * Reads a message from the queue.
 */
static inline Pointer
recovery_queue_read(shm_mq_handle *queue, Size *data_size, int id)
{
	shm_mq_result read_result;
	XLogRecPtr	prev_rec_ptr = InvalidXLogRecPtr,
				cur_rec_ptr;
	long		usleep_time;
	Pointer		data = NULL;

	usleep_time = QUEUE_READ_USLEEP_BASE;
	while (true)
	{
		read_result = shm_mq_receive(queue, data_size, (void **) &data, true);

		if (read_result == SHM_MQ_SUCCESS)
		{
			break;
		}
		else if (read_result == SHM_MQ_DETACHED || ShutdownRequestPending)
		{
			detached = true;
			data = NULL;
			break;
		}

		/*
		 * else the queue is empty
		 */
		Assert(read_result == SHM_MQ_WOULD_BLOCK);

		/* we can try to update our ptr if queue is empty */
		cur_rec_ptr = pg_atomic_read_u64(recovery_ptr);
		if (cur_rec_ptr > my_ptr)
		{
			if (!XLogRecPtrIsInvalid(prev_rec_ptr))
			{
				update_worker_ptr(id, prev_rec_ptr);
			}

			/*
			 * if cur_skiped is a new value than we need to recheck is queue
			 * still empty before apply it
			 */
			prev_rec_ptr = cur_rec_ptr != prev_rec_ptr ? cur_rec_ptr : InvalidXLogRecPtr;
			continue;
		}

		prev_rec_ptr = InvalidXLogRecPtr;

		/*---
		 * Wake the main recovery process (startup) when either:
		 * 1. A committed transaction requested feedback (e.g. synchronous
		 *    replication), or
		 * 2. This worker has replayed everything up to recovery_ptr but
		 *    recovery_finished_list_ptr has not yet caught up — meaning
		 *    CSN assignment and finishedPtr update are pending.  Waking
		 *    startup immediately runs update_proc_retain_undo_location()
		 *    and eliminates the up-to-10-second replay lag visible in
		 *    pg_stat_replication.
		 */
		{
			XLogRecPtr	commit_ptr = pg_atomic_read_u64(&worker_ptrs[id].commitPtr);
			XLogRecPtr	rec_ptr = pg_atomic_read_u64(recovery_ptr);

			if (recovery_needs_feedback ||
				(commit_ptr == rec_ptr &&
				 commit_ptr != pg_atomic_read_u64(recovery_finished_list_ptr)))
				WakeupRecovery();
		}

		pg_usleep(usleep_time);

		CHECK_FOR_INTERRUPTS();

		if (recovery_initialized)
		{
			update_proc_retain_undo_location(id);
			update_recovery_undo_loc_flush(false, id);
		}

		if (!PostmasterIsAlive() || ShutdownRequestPending)
		{
			detached = true;
			data = NULL;
			break;
		}

		if (usleep_time != QUEUE_READ_USLEEP_MAX)
			usleep_time *= QUEUE_READ_USLEEP_MULTIPLIER;
	}

	return data;
}

/*
 * Applies table modify records. We skip unique indices because recovery master
 * distributes it separately.
 */
static void
apply_tbl_modify_record(OTableDescr *descr, RecoveryMsgType type,
						OTuple p, OXid oxid, CommitSeqNo csn)
{
	o_set_syscache_hooks();
	switch (type)
	{
		case RecoveryMsgTypeInsert:
			apply_tbl_insert(descr, p, oxid, csn);
			break;
		case RecoveryMsgTypeDelete:
			apply_tbl_delete(descr, p, oxid, csn);
			break;
		case RecoveryMsgTypeUpdate:
			apply_tbl_update(descr, p, oxid, csn);
			break;
		default:
			Assert(false);
			elog(ERROR, "Wrong primary index modify record type %d", type);
	}
	o_unset_syscache_hooks();
}

static void
apply_tbl_insert(OTableDescr *descr, OTuple tuple,
				 OXid oxid, CommitSeqNo csn)
{
	OBTreeKeyBound keyBound;
	OTuple		stuple,
				cur_tuple;
	OIndexDescr *id;
	int			i;
	bool		isPrimary = false;
	TupleTableSlot *slot = descr->newTuple;
	BTreeModifyCallbackInfo callbackInfo = nullCallbackInfo;

	O_TUPLE_SET_NULL(stuple);

	tts_orioledb_store_tuple(slot, tuple, descr,
							 csn, PrimaryIndexNumber, false, NULL);

	if (GET_PRIMARY(descr)->primaryIsCtid)
	{
		o_btree_load_shmem(&GET_PRIMARY(descr)->desc);
		btree_ctid_update_if_needed(&GET_PRIMARY(descr)->desc,
									slot->tts_tid);
	}

	for (i = 0; i < descr->nIndices; i++)
	{
		int			attnum;

		isPrimary = (i == PrimaryIndexNumber);
		id = descr->indices[i];

		/*
		 * CIC: skip BUILDING secondaries.  On the primary they were either
		 * spooled (drained later via standard btree WAL) or not touched at
		 * all (depending on cache-state at the time of insert).  The replica
		 * has no spool and the tree is still a placeholder; the eventual
		 * phase-3 build/drain on the primary reaches us through normal btree
		 * WAL.
		 */
		if (!isPrimary && id->state != OINDEX_STATE_VALID)
			continue;

		/* pg_rewind has applied the whole tree */
		if (!isPrimary && rewind_tree_revived(id->oids))
			continue;

		if (!isPrimary)
		{
			stuple = tts_orioledb_make_secondary_tuple(slot, descr->indices[i], true);
		}

		if (!isPrimary)
		{
			if (!o_is_index_predicate_satisfied(id, slot, id->econtext))
				continue;
		}

		cur_tuple = isPrimary ? tuple : stuple;

		for (attnum = 0; attnum < id->nonLeafTupdesc->natts; attnum++)
		{
			o_class_cache_preload_for_column(TupleDescAttr(id->nonLeafTupdesc, attnum)->atttypid);
		}

		if (isPrimary)
		{
			callbackInfo.modifyCallback = recovery_insert_primary_callback;
			callbackInfo.modifyDeletedCallback = recovery_insert_deleted_primary_callback;

			/*
			 * recovery_insert_primary_callback ignores arg, so we reuse the
			 * slot to carry the OTableDescr the post-undo hook needs.
			 */
			callbackInfo.arg = descr;
			callbackInfo.postUndoRecorded = set_pending_sk_marker_from_descr;
		}
		else
		{
			callbackInfo.modifyCallback = recovery_insert_overwrite_callback;
			callbackInfo.modifyDeletedCallback = recovery_insert_deleted_overwrite_callback;
			callbackInfo.arg = NULL;
			callbackInfo.postUndoRecorded = NULL;
		}
		tts_orioledb_fill_key_bound(slot, id, &keyBound);

		/*
		 * When primary server detects secondary index tuple is too long, the
		 * WAL record for primary index is already written.  So, during WAL
		 * replay we may face this situation too.  Skip the secondary index
		 * tuple if it's too long.  (Sub)transaction must be later aborted by
		 * WAL.
		 */
		if (o_btree_len(&id->desc, cur_tuple, OTupleLength) > O_BTREE_MAX_TUPLE_SIZE)
		{
			Assert(!isPrimary);

			pfree(stuple.data);
			O_TUPLE_SET_NULL(stuple);
			continue;
		}

		/* HACK: prevent sys cache pages from loading during o_btree_modify */
		for (attnum = 0; attnum < keyBound.nkeys; attnum++)
		{
			OBTreeValueBound *bound = &keyBound.keys[attnum];

			if (!OIgnoreColumn(id, attnum) &&
				!(bound->flags & O_VALUE_BOUND_NULL))
				(void) o_call_comparator(bound->comparator, bound->value,
										 bound->value);
		}
		(void) o_btree_modify(&id->desc, BTreeOperationInsert,
							  cur_tuple, BTreeKeyLeafTuple,
							  (Pointer) &keyBound, BTreeKeyBound,
							  oxid, csn, RowLockUpdate,
							  NULL, &callbackInfo);
		if (isPrimary)
			fire_sk_modify_pending_stopevent(descr, 1, false);

		if (!isPrimary)
		{
			pfree(stuple.data);
			O_TUPLE_SET_NULL(stuple);
		}
	}

	clear_pending_sk_marker();

	if (!O_TUPLE_IS_NULL(stuple))
		pfree(stuple.data);
	ExecClearTuple(slot);
}

static void
apply_tbl_delete_secondary(OIndexDescr *index, TupleTableSlot *slot,
						   OXid oxid, CommitSeqNo csn, bool deleted_row)
{
	BTreeModifyCallbackInfo callbackInfo = {
		.waitCallback = NULL,
		.modifyCallback = deleted_row ? recovery_keep_callback :
		recovery_delete_overwrite_callback,
		.modifyDeletedCallback = NULL,
		.needsUndoForSelfCreated = false,
		.arg = NULL
	};
	OBTreeKeyBound key_bound;
	OTuple		null_tuple;

	Assert(!TTS_EMPTY(slot));
	if (!o_is_index_predicate_satisfied(index, slot, index->econtext))
		return;

	O_TUPLE_SET_NULL(null_tuple);
	tts_orioledb_fill_key_bound(slot, index, &key_bound);
	o_btree_modify(&index->desc, BTreeOperationDelete,
				   null_tuple, BTreeKeyNone,
				   (Pointer) &key_bound, BTreeKeyBound,
				   oxid, csn, RowLockUpdate, NULL, &callbackInfo);
}

void
apply_rewind_old_row(OTableDescr *descr, OTuple row, OXid oxid)
{
	TupleTableSlot *slot = descr->newTuple;
	int			i;

	Assert(rewind_rows_applying);
	o_set_syscache_hooks();
	tts_orioledb_store_tuple(slot, row, descr, COMMITSEQNO_INPROGRESS,
							 PrimaryIndexNumber, false, NULL);
	for (i = PrimaryIndexNumber + 1; i < descr->nIndices; i++)
	{
		OIndexDescr *index = descr->indices[i];

		if (index->state == OINDEX_STATE_VALID && !rewind_tree_revived(index->oids))
			apply_tbl_delete_secondary(index, slot, oxid, COMMITSEQNO_INPROGRESS, true);
	}
	ExecClearTuple(slot);
	o_unset_syscache_hooks();
}

static void
apply_tbl_delete(OTableDescr *descr, OTuple key,
				 OXid oxid, CommitSeqNo csn)
{
	OBTreeModifyResult modify_result;
	OBTreeKeyBound keyBound;
	CallbackTupleCopy tupCopy;
	OIndexDescr *id;
	int			i;
	bool		isPrimary;
	bool		deletedRow = false;
	TupleTableSlot *slot = descr->newTuple;
	OTuple		nullTup;

	O_TUPLE_SET_NULL(nullTup);
	for (i = 0; i < descr->nIndices; i++)
	{
		isPrimary = i == PrimaryIndexNumber;
		id = descr->indices[i];

		/* CIC: skip BUILDING secondaries.  See apply_tbl_insert. */
		if (!isPrimary && id->state != OINDEX_STATE_VALID)
			continue;

		/* pg_rewind has applied the whole tree */
		if (!isPrimary && rewind_tree_revived(id->oids))
			continue;

		if (isPrimary)
		{
			BTreeModifyCallbackInfo callbackInfo = {
				.waitCallback = NULL,
				.modifyCallback = o_delete_copy_callback,
				.modifyDeletedCallback = NULL,
				.needsUndoForSelfCreated = false,
				.arg = &tupCopy,
				.postUndoRecorded = set_pending_sk_marker_from_tup_copy
			};

			o_fill_key_bound(id, key, BTreeKeyNonLeafKey, &keyBound);
			O_TUPLE_SET_NULL(tupCopy.tuple);
			tupCopy.key = key;
			tupCopy.descr = descr;
			modify_result = o_btree_modify(&id->desc, BTreeOperationDelete,
										   nullTup, BTreeKeyNone,
										   (Pointer) &keyBound, BTreeKeyBound,
										   oxid, csn, RowLockUpdate,
										   NULL, &callbackInfo);
			fire_sk_modify_pending_stopevent(descr, 1, false);
			if (modify_result != OBTreeModifyResultDeleted)
			{
				/*
				 * The row is deleted already.  pg_rewind goes on to the
				 * secondary index entries that deletion left: deleting them
				 * again freezes them, see rewind_freeze_secondary().
				 */
				if (!rewind_rows_applying ||
					!rewind_take_deleted_row(descr, &tupCopy.tuple))
					return;
				tupCopy.csn = COMMITSEQNO_INPROGRESS;
				deletedRow = true;
			}

			if (descr->nIndices == 1)
			{
				pfree(tupCopy.tuple.data);
				return;
			}

			tts_orioledb_store_tuple(slot, tupCopy.tuple, descr,
									 tupCopy.csn, PrimaryIndexNumber,
									 true, NULL);
		}
		else if (!deletedRow || !rewind_deleted_row_index_needs_scan(i))
			apply_tbl_delete_secondary(id, slot, oxid, csn, deletedRow);
	}

	clear_pending_sk_marker();

	ExecClearTuple(slot);
}

static void
apply_tbl_update(OTableDescr *descr, OTuple tuple,
				 OXid oxid, CommitSeqNo csn)
{
	OBTreeModifyResult modify_result;
	OBTreeKeyBound old_key,
				new_key;
	OTuple		new_stup;
	CallbackTupleCopy tupCopy;
	OIndexDescr *tree;
	int			i;
	bool		isPrimary;
	TupleTableSlot *new_slot = descr->newTuple,
			   *old_slot = descr->oldTuple;

	for (i = 0; i < descr->nIndices; i++)
	{
		isPrimary = i == PrimaryIndexNumber;
		tree = descr->indices[i];

		/* CIC: skip BUILDING secondaries.  See apply_tbl_insert. */
		if (!isPrimary && tree->state != OINDEX_STATE_VALID)
			continue;

		if (isPrimary)
		{
			BTreeModifyCallbackInfo callbackInfo = {
				.waitCallback = NULL,
				.modifyCallback = o_update_copy_callback,
				.modifyDeletedCallback = NULL,
				.needsUndoForSelfCreated = false,
				.arg = &tupCopy,
				.postUndoRecorded = set_pending_sk_marker_from_tup_copy
			};

			tupCopy.descr = descr;
			O_TUPLE_SET_NULL(tupCopy.tuple);
			modify_result = o_btree_modify(&tree->desc, BTreeOperationUpdate,
										   tuple, BTreeKeyLeafTuple,
										   NULL, BTreeKeyNone, oxid, csn,
										   RowLockNoKeyUpdate,
										   NULL, &callbackInfo);
			fire_sk_modify_pending_stopevent(descr, 1, false);
			if (modify_result != OBTreeModifyResultUpdated)
				return;

			if (descr->nIndices == 1)
			{
				pfree(tupCopy.tuple.data);
				return;
			}

			tts_orioledb_store_tuple(new_slot, tuple, descr,
									 csn, PrimaryIndexNumber, false, NULL);
			tts_orioledb_store_tuple(old_slot, tupCopy.tuple, descr,
									 tupCopy.csn, PrimaryIndexNumber,
									 true, NULL);
		}
		else
		{
			int			cmp;

			tts_orioledb_fill_key_bound(new_slot, tree, &new_key);
			tts_orioledb_fill_key_bound(old_slot, tree, &old_key);

			cmp = o_btree_cmp(&tree->desc,
							  (Pointer) &new_key, BTreeKeyBound,
							  (Pointer) &old_key, BTreeKeyBound);

			/*
			 * An unchanged key still needs work on a partial index when the
			 * row crosses the predicate through a non-key column (e.g.
			 * "deleted = true" under an index on another column WHERE NOT
			 * deleted): the pre-image entry has to go, or the post-image
			 * entry has to appear.  The predicate checks below pick which.
			 */
			if (cmp != 0 ||
				o_is_index_predicate_satisfied(tree, old_slot, tree->econtext) !=
				o_is_index_predicate_satisfied(tree, new_slot, tree->econtext))
			{
				OTuple		nullTup;
				BTreeModifyCallbackInfo callbackInfo = nullCallbackInfo;

				O_TUPLE_SET_NULL(nullTup);

				if (o_is_index_predicate_satisfied(tree,
												   old_slot,
												   tree->econtext))
				{
					callbackInfo.modifyCallback = recovery_delete_overwrite_callback;
					(void) o_btree_modify(&tree->desc, BTreeOperationDelete,
										  nullTup, BTreeKeyNone,
										  (Pointer) &old_key, BTreeKeyBound,
										  oxid, csn, RowLockUpdate,
										  NULL, &callbackInfo);
				}

				if (o_is_index_predicate_satisfied(tree,
												   new_slot,
												   tree->econtext))
				{
					callbackInfo.modifyDeletedCallback = recovery_insert_deleted_overwrite_callback;
					callbackInfo.modifyCallback = recovery_insert_overwrite_callback;
					new_stup = tts_orioledb_make_secondary_tuple(new_slot, tree, true);

					/*
					 * When primary server detects secondary index tuple is
					 * too long, the WAL record for primary index is already
					 * written.  So, during WAL replay we may face this
					 * situation too.  Skip the secondary index tuple if it's
					 * too long.  (Sub)transaction must be later aborted by
					 * WAL.
					 */
					if (o_btree_len(&tree->desc, new_stup, OTupleLength) > O_BTREE_MAX_TUPLE_SIZE)
					{
						pfree(new_stup.data);
						continue;
					}

					(void) o_btree_modify(&tree->desc, BTreeOperationInsert,
										  new_stup, BTreeKeyLeafTuple,
										  (Pointer) &new_key, BTreeKeyBound,
										  oxid, csn, RowLockUpdate,
										  NULL, &callbackInfo);
					pfree(new_stup.data);
				}
			}
		}
	}

	clear_pending_sk_marker();

	ExecClearTuple(new_slot);
	ExecClearTuple(old_slot);
}

/*
 * Safely release all resources owned by the current background worker.
 * Mirrors ReleaseAuxProcessResources but applies to CurrentResourceOwner.
 */
static void
ReleaseWorkerResources(bool isCommit)
{
	if (CurrentResourceOwner == NULL)
		return;

	ResourceOwnerRelease(CurrentResourceOwner,
						 RESOURCE_RELEASE_BEFORE_LOCKS,
						 isCommit, true);
	ResourceOwnerRelease(CurrentResourceOwner,
						 RESOURCE_RELEASE_LOCKS,
						 isCommit, true);
	ResourceOwnerRelease(CurrentResourceOwner,
						 RESOURCE_RELEASE_AFTER_LOCKS,
						 isCommit, true);
}
