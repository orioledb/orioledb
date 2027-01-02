/*-------------------------------------------------------------------------
 *
 * internal.h
 *		Internal declarations for orioledb engine recovery.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/include/recovery/internal.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef __RECOVERY_INTERNAL_H__
#define __RECOVERY_INTERNAL_H__

#include "postgres.h"

#include "orioledb.h"

#include "btree/page_contents.h"

#include "postmaster/bgworker.h"
#include "recovery/wal_reader.h"

/*
 * Per-container replay state passed to the replay_on_* callbacks via
 * WalReaderState.ctx.
 */
typedef struct
{
	/* Input params */
	bool		single;
	bool		fate_only;		/* see replay_container_fate_only() */
	XLogRecPtr	xlogRecPtr;
	XLogRecPtr	xlogRecEndPtr;

	/* Replay state params */
	int			sys_tree_num;
	struct OTableDescr *descr;
	struct OIndexDescr *indexDescr;
} ReplayWalDescCtx;

extern WalParseResult replay_check_version(const WalReaderState *r);
extern WalParseResult replay_on_container(WalReaderState *r);
extern WalParseResult replay_on_record(WalReaderState *r, WalRecord *rec);
extern bool replay_container(Pointer startPtr, Pointer endPtr,
							 bool single, XLogRecPtr xlogRecPtr,
							 XLogRecPtr xlogRecEndPtr);
extern bool replay_container_fate_only(Pointer startPtr, Pointer endPtr,
									   XLogRecPtr xlogRecPtr,
									   XLogRecPtr xlogRecEndPtr);
extern bool recovery_oxid_is_checkpoint_xid(OXid oxid);
extern void recovery_settle_with_heap_xid(OXid oxid, TransactionId xid);

/*
 * Recovery transaction support functions.
 */
extern void recovery_init(int worker_id);
extern void recovery_switch_to_oxid(OXid oxid, int worker_id);
extern void recovery_finish_current_oxid(CommitSeqNo csn, XLogRecPtr ptr,
										 int worker_id, bool sync);
extern void recovery_savepoint(SubTransactionId parentSubid, int worker_id);
extern void recovery_rollback_to_savepoint(SubTransactionId parentSubid, int worker_id);
extern void recovery_finish(int worker_id);
extern void update_recovery_undo_loc_flush(bool single, int worker_id);
extern void recovery_on_proc_exit(int code, Datum arg);
extern void workers_send_oxid_finish(XLogRecPtr ptr, bool needsFeedback,
									 bool commit);
extern void workers_synchronize(XLogRecPtr csn, bool send_synchronize);

extern void replay_rewind(void);

/* wal_reader.c */
extern void build_fixed_tuples(const WalRecord *rec, OFixedTuple *tuple1,
							   OFixedTuple *tuple2);

extern Pointer recovery_first_queue;
extern uint64 recovery_queue_data_size;

#define GET_WORKER_QUEUE(worker_id) ((void*)(recovery_first_queue \
										+ recovery_queue_data_size * (worker_id)))
#define GET_WORKER_ID(hash) ((hash) % recovery_pool_size_guc)

/*
 * Recovery from master to workers messages format.
 */
#define RECOVERY_MSG_OPERATION_MASK (0xFF)

typedef enum
{
	RecoveryMsgTypeInsert,
	RecoveryMsgTypeUpdate,
	RecoveryMsgTypeDelete,
	RecoveryMsgTypeBridgeErase,
	RecoveryMsgTypeCommit,
	RecoveryMsgTypeRollback,
	RecoveryMsgTypeFinished,
	RecoveryMsgTypeSynchronize,
	RecoveryMsgTypeToastConsistent,
	RecoveryMsgTypeSavepoint,
	RecoveryMsgTypeRollbackToSavepoint,
	RecoveryMsgTypeLeaderParallelIndexBuild,
	RecoveryMsgTypeWorkerParallelIndexBuild,
	RecoveryMsgTypeInit,
	RecoveryMsgTypeReinsert,
	RecoveryMsgTypeUpdatePartial
} RecoveryMsgType;

#define RECOVERY_MODIFY_OXID (0x0100)
#define RECOVERY_MODIFY_OIDS (0x0200)

#define RECOVERY_QUEUE_BUF_SIZE (8 * 1024)


typedef struct
{
	uint32		type;
} RecoveryMsgHeader;

typedef struct
{
	RecoveryMsgHeader header;
	bool		needsFeedback;
	OXid		oxid;
	XLogRecPtr	ptr;
} RecoveryMsgOXidPtr;

typedef struct
{
	RecoveryMsgHeader header;
	XLogRecPtr	ptr;
} RecoveryMsgPtr;

typedef struct
{
	RecoveryMsgHeader header;
	Size		o_table_size;
	char		o_table_serialized[FLEXIBLE_ARRAY_MEMBER];
}			RecoveryMsgIdxBuild;

typedef struct
{
	RecoveryMsgHeader header;
	ORelOids	oids;
	ORelOids	old_oids;
	OIndexNumber ix_num;
	uint32		o_table_version;
	uint32		old_o_table_version;
	uint64		current_position;
	bool		isrebuild;
	OXid		oxid;
} RecoveryMsgLeaderIdxBuild;

typedef struct
{
	RecoveryMsgHeader header;
	OXid		oxid;
	dsm_handle	seg_handle;
} RecoveryMsgWorkerIdxBuild;

typedef struct
{
	RecoveryMsgHeader header;
} RecoveryMsgEmpty;

typedef struct
{
	uint32		finishRequestCheckpointNumber;
	uint32		immediateRequestCheckpointNumber;
	uint32		completedCheckpointNumber;
	uint32		recoveryMainCompletedCheckpointNumber;
	slock_t		exitLock;

	/*
	 * The startup process saved its state to a file: it exited, or it waits
	 * for a checkpoint
	 */
	pg_atomic_flag mainHasTempFile;
} RecoveryUndoLocFlush;

typedef struct
{
	pg_atomic_uint64 commitPtr;
	pg_atomic_uint64 retainPtr;
	/* Number of queue messages the worker has applied in full */
	pg_atomic_uint64 appliedChunks;
	uint32		flushedUndoLocCompletedCheckpointNumber;
	pg_atomic_flag hasTempFile;
} RecoveryWorkerPtrs;

typedef struct
{
	RecoveryMsgHeader header;
	OXid		oxid;
	SubTransactionId parentSubId;
} RecoveryMsgSavepoint;

typedef struct
{
	RecoveryMsgHeader header;
	OXid		oxid;
	XLogRecPtr	ptr;
	SubTransactionId parentSubId;
} RecoveryMsgRollbackToSavepoint;

typedef struct ParallelRecoveryContext
{
	int			nworkers;		/* Number of recovery workers except a leader */
	shm_toc_estimator estimator;
	dsm_segment *seg;
	void	   *private_memory;
	shm_toc    *toc;
} ParallelRecoveryContext;

#define O_PARALLEL_RECOVERY_MAGIC 0xD42E9F13

extern bool toast_consistent;
extern pg_atomic_uint32 *worker_finish_count;
extern pg_atomic_uint32 *idx_worker_finish_count;
extern pg_atomic_uint32 *worker_ptrs_changes;
extern RecoveryWorkerPtrs *worker_ptrs;
extern pg_atomic_uint64 *recovery_ptr;
extern bool *recovery_single_process;
extern bool *recovery_safe_process;
extern pg_atomic_uint64 *recovery_held_ptr;

/* recovery_held_ptr value that no restartpoint can satisfy */
#define RECOVERY_HELD_PTR_ALL	((XLogRecPtr) 1)

extern RecoveryUndoLocFlush *recovery_undo_loc_flush;

extern bool *was_in_recovery;
extern pg_atomic_uint32 *after_recovery_cleaned;

extern pg_atomic_uint64 *recovery_index_completed_pos;
extern ConditionVariable *recovery_index_cv;

/*
 * Recovery master/workers functions.
 */
extern BackgroundWorkerHandle *recovery_worker_register(int worker_id);
PGDLLEXPORT void recovery_worker_main(Datum main_arg);

/*
 * Functions to work with parallel recovery contexts.
 */
extern ParallelRecoveryContext *CreateParallelRecoveryContext(int nworkers);
extern void InitializeParallelRecoveryDSM(ParallelRecoveryContext *context);
extern void DestroyParallelRecoveryContext(ParallelRecoveryContext *context);

/*
 * Recovery utility.
 */
extern OTableDescr *recovery_partial_update_descr(OTableDescr *descr,
												  OTuple payload);
extern void apply_modify_record(OTableDescr *descr, OIndexDescr *id,
								uint16 type, OTuple p);
extern bool apply_sys_tree_modify_record(int sys_tree_num, RecoveryMsgType type,
										 OTuple tup, OXid oxid,
										 CommitSeqNo csn);
extern bool apply_btree_modify_record(BTreeDescr *tree,
									  RecoveryMsgType type,
									  OTuple ptr, OXid oxid, CommitSeqNo csn);
extern void replay_erase_bridge_item(OIndexDescr *bridge, ItemPointer iptr);

extern OBTreeModifyCallbackAction recovery_insert_primary_callback(BTreeDescr *descr,
																   OTuple tup, OTuple *newtup,
																   OXid oxid, OTupleXactInfo xactInfo,
																   UndoLocation location, RowLockMode *lock_mode,
																   BTreeLocationHint *hint,
																   void *arg);
extern OBTreeModifyCallbackAction recovery_insert_overwrite_callback(BTreeDescr *descr,
																	 OTuple tup, OTuple *newtup,
																	 OXid oxid, OTupleXactInfo xactInfo,
																	 UndoLocation location, RowLockMode *lock_mode,
																	 BTreeLocationHint *hint,
																	 void *arg);
extern OBTreeModifyCallbackAction recovery_delete_overwrite_callback(BTreeDescr *descr,
																	 OTuple tup, OTuple *newtup,
																	 OXid oxid, OTupleXactInfo xactInfo,
																	 UndoLocation location, RowLockMode *lock_mode,
																	 BTreeLocationHint *hint,
																	 void *arg);

extern OBTreeModifyCallbackAction recovery_insert_deleted_primary_callback(BTreeDescr *descr,
																		   OTuple tup, OTuple *newtup,
																		   OXid oxid, OTupleXactInfo xactInfo,
																		   BTreeLeafTupleDeletedStatus deleted,
																		   UndoLocation location, RowLockMode *lock_mode,
																		   BTreeLocationHint *hint,
																		   void *arg);
extern OBTreeModifyCallbackAction recovery_insert_deleted_overwrite_callback(BTreeDescr *descr,
																			 OTuple tup, OTuple *newtup,
																			 OXid oxid, OTupleXactInfo xactInfo,
																			 BTreeLeafTupleDeletedStatus deleted,
																			 UndoLocation location, RowLockMode *lock_mode,
																			 BTreeLocationHint *hint,
																			 void *arg);

#endif							/* __RECOVERY_INTERNAL_H__ */
