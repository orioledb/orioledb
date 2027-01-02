/*-------------------------------------------------------------------------
 *
 * checkpoint.c
 *		Routines for making checkpoints.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/checkpoint/checkpoint.c
 *
 *-------------------------------------------------------------------------
 */
#include "c.h"
#include "postgres.h"

#include <sys/file.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <unistd.h>
#include <sys/mman.h>

#include "orioledb.h"

#include "btree/insert.h"
#include "btree/io.h"
#include "btree/iterator.h"
#include "btree/merge.h"
#include "btree/modify.h"
#include "btree/page_chunks.h"
#include "btree/undo.h"
#include "catalog/free_extents.h"
#include "catalog/o_indices.h"
#include "catalog/o_tables.h"
#include "catalog/o_sys_cache.h"
#include "catalog/o_tablespaces.h"
#include "catalog/sys_trees.h"
#include "checkpoint/checkpoint.h"
#include "checkpoint/control.h"
#include "recovery/internal.h"
#include "recovery/recovery.h"
#include "recovery/wal.h"
#include "s3/checkpoint.h"
#include "s3/worker.h"
#include "tableam/toast.h"
#include "transam/oxid.h"
#include "transam/undo.h"
#include "utils/page_pool.h"
#include "utils/seq_buf.h"
#include "utils/stopevent.h"
#include "utils/ucm.h"

#include "access/xlog_internal.h"
#include "access/xlogarchive.h"
#include "catalog/pg_database.h"
#include "common/hashfn.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "postmaster/bgwriter.h"
#include "storage/bufmgr.h"
#include "storage/ipc.h"
#include "storage/pmsignal.h"
#include "storage/proc.h"
#include "utils/memdebug.h"
#include "utils/memutils.h"
#include "utils/rel.h"

static void before_writing_xids_file(int chkpnum);

/*
 * Single action in B-tree checkpoint loop.
 */
typedef enum WalkAction
{
	WalkUpwards,
	WalkDownwards,
	WalkContinue
} WalkAction;

typedef struct WalkMessage
{
	/* current action */
	WalkAction	action;
	union
	{
		struct
		{
			/* is we must mark upward page as dirty */
			bool		parentDirty;

			/*
			 * disk downlink to a written page, InvalidODiskDownlink if page
			 * was not written to disk
			 */
			uint64		diskDownlink;
			/* will be copied to upward level if needed */
			NextKeyType nextkeyType;
			OFixedKey	nextkey;
			/* is current internal tuple must be saved on image */
			bool		saveTuple;
		}			upwards;
		struct
		{
			/* page to process */
			OInMemoryBlkno blkno;
			uint32		pageChangeCount;
			/* lokey of downwards page */
			OFixedKey	lokey;
		}			downwards;
	}			content;
} WalkMessage;

typedef struct CheckpointWriteBack
{
	bool		isCompressed;
	int			extentsNumber;
	int			extentsAllocated;
	int			checkpointFlags;
	FileExtent *extents;
} CheckpointWriteBack;

typedef struct
{
	ORelOids	oids;
	OIndexType	type;
	bool		freeExtents;
	bool		cleanupMap;
	bool		punchHoles;
	bool		freeBufOnMap;
	uint32		lastMapChkpNum;
	uint32		freeBufMapChkpNum;
	uint32		chkpNum;
} IndexIdItem;

/*
 * A map file whose removal waits for the end of a base backup.
 */
typedef struct
{
	SeqBufTag	tag;			/* hash key, zero padded */
	OIndexType	type;
	bool		checkFreeBuf;	/* the tree may still be reading it */
} DeferredMap;

typedef struct
{
	List	   *postProcessList;
	int			flags;
} CheckpointTablesArg;

typedef struct
{
	FileExtent *extents;
	int			size;
	int			allocated;
} FileExtentsArray;

/*
 * For a checkpoint image we can add only hikey
 * or downlink to the end of the image.
 */
typedef enum
{
	StackImageAddHikey,
	StackImageAddDownlink
} StackImageAddType;

typedef struct
{
	UndoStackItem header;
	bool		lock;			/* true for lock, false for unlock */
} SysTreesLockUndoStackItem;

CheckpointState *checkpoint_state = NULL;
static MemoryContext chkp_main_context = NULL;
static MemoryContext chkp_tree_context = NULL;

/* Map files to remove once no base backup is in progress */
static HTAB *deferredMaps = NULL;

/*
 * Built with snprintf into a fixed buffer rather than psprintf'd: this name is
 * (re)built from inside write_to_xids_queue()'s critical section, where any
 * palloc trips Assert(CritSectionCount == 0 || allowInCritSection).
 */
static char xidFilename[MAXPGPATH] = "";
static uint32 xidFileCheckpointnum = 0;
static File xidFile = -1;
static S3TaskLocation maxLocation = 0;

static void init_writeback(CheckpointWriteBack *writeback, int flags, bool isCompressed);
static void writeback_put_extent(CheckpointWriteBack *writeback, FileExtent *extent);
static void perform_writeback(BTreeDescr *desc, CheckpointWriteBack *writeback);
static void free_writeback(CheckpointWriteBack *writeback);

/*
 * Batch size, in PG blocks, for the checkpoint write delay and writeback when
 * checkpoint_flush_after is 0.  Zero turns writeback off, as it does in PG,
 * but the checkpoint still has to be throttled in batches.
 */
#define CHECKPOINT_WRITEBACK_BATCH 32

static uint64 append_file_contents(File target, char *source_filename, uint64 offset);
static uint64 finalize_chkp_map(File chkp_file, uint64 len,
								char *input_filename, uint64 input_offset,
								uint32 input_num);
static int	uint32_offsets_cmp(const void *a, const void *b);
static int	file_extents_len_off_cmp(const void *a, const void *b);
static int	file_extents_off_len_cmp(const void *a, const void *b);
static int	file_extents_writeback_cmp(const void *a, const void *b);

/*
 * Set while a checkpoint has rotated part of the trees onto its checkpoint
 * number and not yet all of them.  See o_perform_checkpoint().
 */
static bool checkpoint_rotation_in_progress = false;

static void o_perform_checkpoint_guts(int flags);
static void sort_checkpoint_map_file(BTreeDescr *descr, int cur_chkp_index);
static void sort_checkpoint_tmp_file(BTreeDescr *descr, int cur_chkp_index);
static inline void checkpoint_ix_init_state(CheckpointState *state, BTreeDescr *descr);
static void checkpoint_init_new_seq_bufs(BTreeDescr *descr, int chkpNum);
static bool checkpoint_temporary_tree(int flags, BTreeDescr *descr);
static BTreeDescr *checkpoint_ix(int flags, BTreeDescr *descr);
static uint64 checkpoint_btree(BTreeDescr **descrPtr, CheckpointState *state,
							   CheckpointWriteBack *writeback);
static Jsonb *prepare_checkpoint_step_params(BTreeDescr *descr,
											 CheckpointState *chkpState,
											 WalkMessage *message,
											 int level);
static uint64 checkpoint_btree_loop(BTreeDescr **descrPtr, CheckpointState *state,
									CheckpointWriteBack *writeback,
									MemoryContext tmp_context);
static void checkpoint_internal_pass(BTreeDescr *descr, CheckpointState *state,
									 CheckpointWriteBack *writeback,
									 int level, WalkMessage *message);
static void prepare_leaf_page(BTreeDescr *descr, CheckpointState *state);
static void checkpoint_lock_page(BTreeDescr *descr, CheckpointState *state,
								 OInMemoryBlkno *blkno, uint32 page_change_count,
								 int level);
static void checkpoint_tables_callback(OIndexType type, ORelOids treeOids,
									   ORelOids tableOids, void *arg);
static inline void init_seq_buf_pages(BTreeDescr *desc, SeqBufDescShared *shared);
static inline void free_seq_buf_pages(BTreeDescr *desc, SeqBufDescShared *shared);
static FileExtentsArray *file_extents_array_init(void);
static void file_extents_array_free(FileExtentsArray *array);
static void file_extents_array_append(FileExtentsArray *array, FileExtent *extent);
static void foreach_extent_append(BTreeDescr *desc, FileExtent extent, void *arg);

static inline void
checkpoint_reset_stack(CheckpointState *state)
{
	OffsetNumber i;

	chkp_inc_changecount_before(state);

	for (i = 0; i < ORIOLEDB_MAX_DEPTH; i++)
	{
		state->stack[i].blkno = OInvalidInMemoryBlkno;
		state->stack[i].hikeyBlkno = OInvalidInMemoryBlkno;
		state->stack[i].leftmost = true;
		state->stack[i].offset = 0;
		state->stack[i].bound = CheckpointBoundNone;
		state->stack[i].autonomousTupleExist = false;
		Assert(state->stack[i].autonomous == false);
		Assert(BTREE_PAGE_ITEMS_COUNT(state->stack[i].image) == 0);
		Assert(state->stack[i].nextkeyType == NextKeyNone);
	}

	pg_atomic_write_u32(&checkpoint_state->autonomousLevel, ORIOLEDB_MAX_DEPTH);

	chkp_inc_changecount_after(state);
}

Size
checkpoint_shmem_size(void)
{
	Size		size;

	size = offsetof(CheckpointState, xidRecQueue);
	size = add_size(size, mul_size(sizeof(XidFileRec), XID_RECS_QUEUE_SIZE));

	return CACHELINEALIGN(size);
}

void
checkpoint_shmem_init(Pointer ptr, bool found)
{
	checkpoint_state = (CheckpointState *) ptr;

	if (!found)
	{
		int			i;
		CheckpointControl control;

		memset(checkpoint_state, 0, sizeof(*checkpoint_state));
		checkpoint_state->curKeyType = CurKeyFinished;
		checkpoint_state->pid = InvalidPid;
		pg_atomic_init_u64(&checkpoint_state->mmapDataLength, 0);
		pg_atomic_init_u32(&checkpoint_state->autonomousLevel, ORIOLEDB_MAX_DEPTH);

		for (i = 0; i < (int) UndoLogsCount; i++)
		{
			UndoMeta   *undo_meta = get_undo_meta_by_type((UndoLogType) i);

			pg_atomic_init_u64(&undo_meta->lastUsedLocation, 0);
			pg_atomic_init_u64(&undo_meta->advanceReservedLocation, 0);
			pg_atomic_init_u64(&undo_meta->writeInProgressLocation, 0);
			pg_atomic_init_u64(&undo_meta->writtenLocation, 0);
			pg_atomic_init_u64(&undo_meta->lastUsedUndoLocationWhenUpdatedMinLocation, 0);
			pg_atomic_init_u64(&undo_meta->minProcRetainLocation, 0);
			pg_atomic_init_u64(&undo_meta->minRewindRetainLocation, 0);
			pg_atomic_init_u64(&undo_meta->minProcTransactionRetainLocation, 0);
			pg_atomic_init_u64(&undo_meta->minProcReservedLocation, 0);
			pg_atomic_init_u64(&undo_meta->cleanedLocation, 0);
			pg_atomic_init_u64(&undo_meta->cleanedFileCursor, 0);
			pg_atomic_init_u64(&undo_meta->cleanedGapFileCursor, 0);
			pg_atomic_init_u64(&undo_meta->checkpointRetainStartLocation, 0);
			pg_atomic_init_u64(&undo_meta->checkpointRetainEndLocation, 0);
			pg_atomic_init_u64(&undo_meta->backupRetainStartLocation, InvalidUndoLocation);
			pg_atomic_init_u64(&undo_meta->cleanedCheckpointStartLocation, 0);
			pg_atomic_init_u64(&undo_meta->cleanedCheckpointEndLocation, 0);
		}

		pg_atomic_init_u64(&xid_meta->nextXid, FirstNormalTransactionId);
		pg_atomic_init_u64(&xid_meta->runXmin, FirstNormalTransactionId);
		pg_atomic_init_u64(&xid_meta->globalXmin, FirstNormalTransactionId);
		pg_atomic_init_u64(&xid_meta->lastXidWhenUpdatedGlobalXmin, FirstNormalTransactionId);
		pg_atomic_init_u64(&xid_meta->writtenXmin, FirstNormalTransactionId);
		pg_atomic_init_u64(&xid_meta->writeInProgressXmin, FirstNormalTransactionId);
		pg_atomic_init_u64(&xid_meta->checkpointRetainXmin, FirstNormalTransactionId);
		pg_atomic_init_u64(&xid_meta->checkpointRetainXmax, FirstNormalTransactionId);
		pg_atomic_init_u64(&xid_meta->backupRetainXmin, InvalidOXid);
		pg_atomic_init_u64(&xid_meta->cleanedXmin, FirstNormalTransactionId);
		pg_atomic_init_u64(&xid_meta->cleanedFileCursor, 0);
		pg_atomic_init_u64(&xid_meta->cleanedGapFileCursor, 0);
		pg_atomic_init_u64(&xid_meta->cleanedCheckpointXmin, FirstNormalTransactionId);
		pg_atomic_init_u64(&xid_meta->cleanedCheckpointXmax, FirstNormalTransactionId);

		checkpoint_reset_stack(checkpoint_state);

		checkpoint_state->oTablesMetaTrancheId = LWLockNewTrancheId();
		checkpoint_state->oSysTreesTrancheId = LWLockNewTrancheId();
		checkpoint_state->oSharedRootInfoInsertTrancheId = LWLockNewTrancheId();
		checkpoint_state->oXidQueueTrancheId = LWLockNewTrancheId();
		checkpoint_state->oXidQueueFlushTrancheId = LWLockNewTrancheId();
		checkpoint_state->copyBlknoTrancheId = LWLockNewTrancheId();
		checkpoint_state->oMetaTrancheId = LWLockNewTrancheId();
		checkpoint_state->punchHolesTrancheId = LWLockNewTrancheId();
		LWLockInitialize(&checkpoint_state->oTablesMetaLock,
						 checkpoint_state->oTablesMetaTrancheId);
		LWLockInitialize(&checkpoint_state->oSysTreesLock,
						 checkpoint_state->oSysTreesTrancheId);
		for (i = 0; i < SHARED_ROOT_INFO_INSERT_NUM_LOCKS; i++)
			LWLockInitialize(&checkpoint_state->oSharedRootInfoInsertLocks[i],
							 checkpoint_state->oSharedRootInfoInsertTrancheId);
		LWLockInitialize(&checkpoint_state->oXidQueueLock,
						 checkpoint_state->oXidQueueTrancheId);
		LWLockInitialize(&checkpoint_state->oXidQueueFlushLock,
						 checkpoint_state->oXidQueueFlushTrancheId);
		pg_atomic_init_u64(&checkpoint_state->xidRecLastPos, 0);
		pg_atomic_init_u64(&checkpoint_state->xidRecFlushPos, 0);
		memset(checkpoint_state->xidRecQueue,
			   0,
			   sizeof(XidFileRec) * XID_RECS_QUEUE_SIZE);
		for (i = 0; i < XID_RECS_QUEUE_SIZE; i++)
			checkpoint_state->xidRecQueue[i].oxid = InvalidOXid;

		pg_atomic_init_u32(&checkpoint_state->backupPinChkpNum,
						   CHECKPOINT_NO_BACKUP_PIN);

		start_from_backup_checkpoint();

		if (!get_checkpoint_control_data(&control))
			return;

		reset_checkpoint_control_copies(&control);

		orioledb_checksums_enabled = control.checksums_enabled;

		/*
		 * If the on-disk state was written by a different PG major version
		 * (e.g. carried over by pg_upgrade), the version-dependent OSysCache
		 * trees were serialized with a layout this binary can't read, so they
		 * must be rebuilt.
		 */
		checkpoint_state->resetSysCaches =
			(control.pgVersion / 10000 != PG_VERSION_NUM / 10000);

		checkpoint_state->controlIdentifier = control.controlIdentifier;
		checkpoint_state->lastCheckpointNumber = control.lastCheckpointNumber;
		checkpoint_state->controlToastConsistentPtr = control.toastConsistentPtr;
		checkpoint_state->controlReplayStartPtr = control.replayStartPtr;
		checkpoint_state->controlSysTreesStartPtr = control.sysTreesStartPtr;
		pg_atomic_write_u64(&checkpoint_state->mmapDataLength, control.mmapDataLength);

		for (i = 0; i < NUM_CHECKPOINTABLE_UNDO_LOGS; i++)
		{
			UndoLogType undoType = GetCheckpointableUndoLog(i);
			UndoMeta   *undo_meta = get_undo_meta_by_type(undoType);
			CheckpointUndoInfo *undo_info = &control.undoInfo[i];

			pg_atomic_write_u64(&undo_meta->lastUsedLocation, undo_info->lastUndoLocation);
			pg_atomic_write_u64(&undo_meta->advanceReservedLocation, undo_info->lastUndoLocation);
			pg_atomic_write_u64(&undo_meta->writeInProgressLocation, undo_info->lastUndoLocation);
			pg_atomic_write_u64(&undo_meta->writtenLocation, undo_info->lastUndoLocation);
			pg_atomic_write_u64(&undo_meta->lastUsedUndoLocationWhenUpdatedMinLocation, undo_info->lastUndoLocation);
			pg_atomic_write_u64(&undo_meta->minProcRetainLocation, undo_info->lastUndoLocation);
			pg_atomic_write_u64(&undo_meta->minProcTransactionRetainLocation, undo_info->lastUndoLocation);
			pg_atomic_write_u64(&undo_meta->minProcReservedLocation, undo_info->lastUndoLocation);
			pg_atomic_write_u64(&undo_meta->cleanedLocation, undo_info->lastUndoLocation);
			pg_atomic_write_u64(&undo_meta->checkpointRetainStartLocation, undo_info->checkpointRetainStartLocation);
			pg_atomic_write_u64(&undo_meta->checkpointRetainEndLocation, undo_info->checkpointRetainEndLocation);
			pg_atomic_write_u64(&undo_meta->cleanedCheckpointStartLocation, undo_info->checkpointRetainStartLocation);
			pg_atomic_write_u64(&undo_meta->cleanedCheckpointEndLocation, undo_info->checkpointRetainEndLocation);
		}

		/*
		 * Seed xid horizons from the checkpoint's retain range:
		 *
		 * - nextXid / writtenXmin / writeInProgressXmin =
		 * checkpointRetainXmax (master's nextXid at checkpoint time).
		 * writtenXmin stays at the high mark so the on-disk xidmap range --
		 * which may contain FROZEN slots that master's advance_global_xmin
		 * stamped for oxids < master.runXmin -- is still served via
		 * o_buffers_read.
		 *
		 * - runXmin / globalXmin / cleanedXmin / lastXidWhenUpdatedGlobalXmin
		 * = checkpointRetainXmin (master's runXmin at checkpoint time, the
		 * actual floor of in-flight oxids).  This is the conservative
		 * starting horizon that matches what subsequent WAL records will
		 * reference.
		 *
		 * On a clean shutdown master writes checkpointRetainXmin ==
		 * checkpointRetainXmax == nextXid, so all horizons collapse to a
		 * single value -- behaviour identical to the previous lastXid-based
		 * init.
		 *
		 * control.lastXid is now redundant with checkpointRetainXmax; it's
		 * retained in the control file for backward compatibility with
		 * existing data directories.
		 */
		pg_atomic_init_u64(&xid_meta->nextXid, control.checkpointRetainXmax);
		pg_atomic_init_u64(&xid_meta->runXmin, control.checkpointRetainXmin);
		pg_atomic_init_u64(&xid_meta->globalXmin, control.checkpointRetainXmin);
		pg_atomic_init_u64(&xid_meta->lastXidWhenUpdatedGlobalXmin, control.checkpointRetainXmin);
		pg_atomic_init_u64(&xid_meta->writtenXmin, control.checkpointRetainXmax);
		pg_atomic_init_u64(&xid_meta->writeInProgressXmin, control.checkpointRetainXmax);
		pg_atomic_init_u64(&xid_meta->checkpointRetainXmin, control.checkpointRetainXmin);
		pg_atomic_init_u64(&xid_meta->checkpointRetainXmax, control.checkpointRetainXmax);
		pg_atomic_init_u64(&xid_meta->cleanedXmin, control.checkpointRetainXmin);
		pg_atomic_init_u64(&xid_meta->cleanedCheckpointXmin, control.checkpointRetainXmin);
		pg_atomic_init_u64(&xid_meta->cleanedCheckpointXmax, control.checkpointRetainXmax);

		startupCommitSeqNo = control.lastCSN;
	}

	LWLockRegisterTranche(checkpoint_state->oTablesMetaTrancheId,
						  "OTablesMetaTranche");
	LWLockRegisterTranche(checkpoint_state->oSysTreesTrancheId,
						  "OSysTreesTranche");
	LWLockRegisterTranche(checkpoint_state->copyBlknoTrancheId,
						  "CopyBlknoTranche");
	LWLockRegisterTranche(checkpoint_state->oMetaTrancheId,
						  "orioledb_meta");
	LWLockRegisterTranche(checkpoint_state->punchHolesTrancheId,
						  "PunchHolesTranche");
	LWLockRegisterTranche(checkpoint_state->oXidQueueTrancheId,
						  "OXidQueueTranche");
	LWLockRegisterTranche(checkpoint_state->oXidQueueFlushTrancheId,
						  "OXidQueueFlushTrancheId");
	LWLockRegisterTranche(checkpoint_state->oSharedRootInfoInsertTrancheId,
						  "OSharedRootInfoInsertTranche");
}

static void
init_writeback(CheckpointWriteBack *writeback, int flags, bool isCompressed)
{
	writeback->isCompressed = isCompressed;
	writeback->checkpointFlags = flags;
	writeback->extentsNumber = 0;
	writeback->extentsAllocated = 16;
	writeback->extents = (FileExtent *) palloc(sizeof(FileExtent) *
											   writeback->extentsAllocated);
}

static void
writeback_put_extent(CheckpointWriteBack *writeback, FileExtent *extent)
{
	Assert(extent != NULL);

	if (writeback->extentsNumber >= writeback->extentsAllocated)
	{
		writeback->extentsAllocated *= 2;
		writeback->extents = (FileExtent *) repalloc(writeback->extents,
													 sizeof(FileExtent) * writeback->extentsAllocated);
	}
	writeback->extents[writeback->extentsNumber] = *extent;
	if (orioledb_s3_mode)
		writeback->extents[writeback->extentsNumber].off &= S3_OFFSET_MASK;
	if (!writeback->isCompressed && use_device)
		writeback->extents[writeback->extentsNumber].len *= ORIOLEDB_BLCKSZ / ORIOLEDB_COMP_BLCKSZ;
	writeback->extentsNumber++;
}

static void
perform_writeback(BTreeDescr *desc, CheckpointWriteBack *writeback)
{
	int			i,
				len = 0;
	uint64		offset = InvalidFileExtentOff;
	double		progress = 0.0;
	uint		blcksz = (writeback->isCompressed || use_mmap) ? ORIOLEDB_COMP_BLCKSZ : ORIOLEDB_BLCKSZ;
	uint32		chkpNum = checkpoint_state->lastCheckpointNumber + 1;
	bool		flush = checkpoint_flush_after > 0;

	if (use_device && !use_mmap)
	{
		writeback->extentsNumber = 0;
		return;
	}

	pg_qsort(writeback->extents, writeback->extentsNumber,
			 sizeof(FileExtent), file_extents_writeback_cmp);

	for (i = 0; i < writeback->extentsNumber; i++)
	{
		if (i > 0 && writeback->extents[i].off == writeback->extents[i - 1].off)
		{
			/* duplicate offset */
			continue;
		}

		if (writeback->extents[i].off == offset + len && len < 1024)
		{
			len += writeback->extents[i].len;
		}
		else
		{
			if (flush && len > 0)
				btree_smgr_writeback(desc, chkpNum,
									 (off_t) offset * (off_t) blcksz,
									 (off_t) len * (off_t) blcksz);
			offset = writeback->extents[i].off;
			len = writeback->extents[i].len;
		}

		if (progress < 1.0)
		{
			progress = (double) (checkpoint_state->pagesWritten + (uint64) i)
				/ (double) checkpoint_state->dirtyPagesEstimate;
			if (progress < 1.0)
			{
				progress *= o_checkpoint_completion_ratio;
				CheckpointWriteDelay(writeback->checkpointFlags, progress);
			}
		}
	}

	if (flush && len > 0)
		btree_smgr_writeback(desc, chkpNum,
							 (off_t) offset * (off_t) blcksz,
							 (off_t) len * (off_t) blcksz);
	checkpoint_state->pagesWritten += writeback->extentsNumber;
	writeback->extentsNumber = 0;
}

/*
 * Acquire a checkpointer-side LWLock exclusively while keeping the sync
 * request queue draining.
 *
 * On a hot standby the startup process can hold one of OrioleDB's
 * checkpoint-coordination LWLocks (oTablesMetaLock, oSysTreesLock, ...)
 * SHARED while replaying a WAL window — e.g. between
 * WAL_REC_O_TABLES_META_LOCK and WAL_REC_O_TABLES_META_UNLOCK for the meta
 * lock.  Concurrent (i.e. unrelated) transactions on the primary can sneak
 * XACT_COMMIT records into that window; during their replay startup may
 * call DropRelationFiles -> register_forget_request -> RegisterSyncRequest,
 * which blocks on the checkpointer-served sync queue when the queue is
 * full.  If the checkpointer is at the same time waiting for the same
 * LWLock EXCLUSIVE, we deadlock: startup holds the lock and waits for us
 * to drain the queue, we wait for the lock.
 *
 * Break the cycle by trying ConditionalAcquire and, on failure, draining
 * the sync queue (so any RegisterSyncRequest waiter — including the startup
 * process — can make progress and eventually release the lock) before
 * retrying.  Robust against new requests arriving: every iteration drains
 * everything currently queued, so the worst case is a few extra iterations
 * while startup keeps producing requests, after which it hits the matching
 * unlock record and releases the lock.
 *
 * Must only be used by the checkpointer; AbsorbSyncRequests() is a no-op
 * elsewhere, so the loop would spin without making progress.
 */
static void
acquire_chkp_lock_drain(LWLock *lock)
{
	Assert(AmCheckpointerProcess() || !IsPostmasterEnvironment);

	while (!LWLockConditionalAcquire(lock, LW_EXCLUSIVE))
	{
		AbsorbSyncRequests();
		/* Brief backoff so we don't pin a CPU while startup makes progress. */
		pg_usleep(1000L);
		CHECK_FOR_INTERRUPTS();
	}
}

/*
 * Perform writeback and re-acquire the tree lock for non-system trees.
 *
 * The caller must hold the OrioleDB checkpointer table lock (the special
 * LOCKTAG_USERLOCK variant of AccessShareLock used by the checkpointer).
 * For non-system trees, this function releases the lock to allow concurrent
 * deletions during writeback, then re-acquires it via o_fetch_index_descr().
 *
 * On success, the checkpointer lock is held and the returned descriptor is
 * valid.  On failure (NULL return), the lock has been released: either
 * because the tree was concurrently deleted (o_fetch_index_descr returned
 * NULL) or because o_btree_load_shmem_checkpoint failed (lock explicitly
 * released before returning).
 *
 * For system trees, no lock management is done — only writeback is performed.
 */
static BTreeDescr *
perform_writeback_and_relock(BTreeDescr *desc,
							 CheckpointWriteBack *writeback,
							 CheckpointState *state,
							 WalkMessage *message,
							 int level)
{
	ORelOids	treeOids = desc->oids;
	OIndexType	type = desc->type;
	OIndexDescr *indexDescr;
	OInMemoryBlkno oldMetaBlkno = desc->rootInfo.metaPageBlkno;

	if (!IS_SYS_TREE_OIDS(treeOids))
	{
		/* Unlock tree: give a chance for concurrent deletion */
		o_tables_rel_unlock_extended(&treeOids, AccessShareLock, true);

		if (STOPEVENTS_ENABLED())
		{
			Jsonb	   *params = prepare_checkpoint_step_params(desc, state,
																message, level);

			STOPEVENT(STOPEVENT_CHECKPOINT_WRITEBACK, params);
		}

		perform_writeback(desc, writeback);

		acquire_chkp_lock_drain(&checkpoint_state->oTablesMetaLock);

		indexDescr = o_fetch_index_descr(treeOids, type, true, NULL);
		if (!indexDescr)
		{
			LWLockRelease(&checkpoint_state->oTablesMetaLock);
			return NULL;
		}
		desc = &indexDescr->desc;
		if (!o_btree_load_shmem_checkpoint(desc))
		{
			o_tables_rel_unlock_extended(&treeOids, AccessShareLock, true);
			LWLockRelease(&checkpoint_state->oTablesMetaLock);
			return NULL;
		}

		/*
		 * The tree was re-created while we had it released -- which is
		 * exactly what a TRUNCATE of a table created in the current
		 * transaction does, and this window is its opportunity.
		 * checkpointable_tree_init() has already set the new tree up as one
		 * this checkpoint has passed, so drop it here: the seq bufs we opened
		 * for it are gone, and the ones it has now belong to the next
		 * checkpoint.
		 */
		if (BTREE_GET_META(desc)->reinitCheckpointNum ==
			checkpoint_state->lastCheckpointNumber + 1)
		{
			o_tables_rel_unlock_extended(&treeOids, AccessShareLock, true);
			LWLockRelease(&checkpoint_state->oTablesMetaLock);
			return NULL;
		}

		/*
		 * The caller's private seq bufs (descr->{tmpBuf,nextChkp,freeBuf}[])
		 * hold raw pointers into the meta page they were bound to before the
		 * unlock above.  Concurrent deletion -- which that unlock exists to
		 * allow -- runs cleanup_btree() -> free_meta_page(), so those
		 * pointers can now address a freed (and possibly recycled) page, and
		 * the finalize at the end of checkpoint_ix() reads pages[] out of it:
		 *
		 * r  checkpointer  lock=S   attach, binds .shared C  backend lock=X
		 * free_meta_page() F  checkpointer  lock=S seq_buf_finalize() -> TRAP
		 *
		 * (the seq buf op ring, run 31325040926 job on amd64/18/gcc/r2; the
		 * two conflicting modes coexist only because we released in between).
		 * Holding the lock again proves nothing about the meta page -- the
		 * lock manager is happy to hand out a lock on a name whose tree is
		 * gone.  Compare the page itself and give up on this tree if it
		 * moved; the caller already handles a NULL return.
		 */
		{
			SharedRootInfoKey key;
			SharedRootInfo *sharedRootInfo;
			bool		gone;

			key.datoid = desc->oids.datoid;
			key.relnode = desc->oids.relnode;
			key.tablespace = desc->oids.spcoid;
			sharedRootInfo = o_find_shared_root_info(&key);

			gone = (desc->rootInfo.metaPageBlkno != oldMetaBlkno ||
					sharedRootInfo == NULL ||
					sharedRootInfo->placeholder ||
					sharedRootInfo->rootInfo.metaPageBlkno !=
					desc->rootInfo.metaPageBlkno);

			if (sharedRootInfo)
				pfree(sharedRootInfo);

			if (gone)
			{
				o_tables_rel_unlock_extended(&treeOids, AccessShareLock, true);
				LWLockRelease(&checkpoint_state->oTablesMetaLock);
				return NULL;
			}
		}

		LWLockRelease(&checkpoint_state->oTablesMetaLock);
	}
	else
	{
		perform_writeback(desc, writeback);
	}
	return desc;
}

static void
free_writeback(CheckpointWriteBack *writeback)
{
	pfree(writeback->extents);
}

static inline List *
add_index_id_item(List *list, BTreeDescr *desc)
{
	IndexIdItem *item;
	MemoryContext old_context;

	Assert(!orioledb_s3_mode);
	Assert(desc->storageType == BTreeStoragePersistence ||
		   desc->storageType == BTreeStorageUnlogged);
	old_context = MemoryContextSwitchTo(chkp_main_context);
	item = palloc(sizeof(IndexIdItem));
	item->oids = desc->oids;
	item->type = desc->type;
	item->chkpNum = checkpoint_state->lastCheckpointNumber;
	item->freeExtents = OCompressIsValid(desc->compress);
	item->cleanupMap = false;
	item->freeBufOnMap = false;
	item->punchHoles = orioledb_use_sparse_files && !OCompressIsValid(desc->compress);
	if (remove_old_checkpoint_files)
	{
		if (!OCompressIsValid(desc->compress))
		{
			SeqBufDescShared *freeBuf = &BTREE_GET_META(desc)->freeBuf;

			/* See defer_map_removal() */
			SpinLockAcquire(&freeBuf->lock);
			item->freeBufOnMap = (freeBuf->tag.type == 'm');
			item->freeBufMapChkpNum = freeBuf->tag.num;
			SpinLockRelease(&freeBuf->lock);
		}

		item->lastMapChkpNum = o_get_latest_chkp_num(desc->oids.datoid, desc->oids.relnode,
													 desc->oids.spcoid,
													 checkpoint_state->lastCheckpointNumber,
													 NULL);
		if (!OCompressIsValid(desc->compress) &&
			desc->freeBuf.tag.type == 'm' &&
			desc->freeBuf.tag.num == item->lastMapChkpNum)
		{
			item->cleanupMap = false;
		}
		else
		{
			item->cleanupMap = true;
		}
	}

	if (item->cleanupMap || item->freeBufOnMap || item->freeExtents ||
		item->punchHoles)
		list = lappend(list, item);
	else
		pfree(item);
	MemoryContextSwitchTo(old_context);

	return list;
}

/*
 * Wait all the committing transactions to finish completely.  Ensures all the
 * transactions finished afterwards will have greater WAL position than given
 * `redo_pos`.
 *
 * Ensures every transaction, which WAL record is written before redo_pos,
 * don't go to write_to_xids_queue(),
 */
static inline void
wait_finish_active_commits(XLogRecPtr redo_pos)
{
	int			i;

	for (i = 0; i < max_procs; i++)
	{
		while (pg_atomic_read_u64(&oProcData[i].commitInProgressXlogLocation) <= redo_pos)
		{
			/*
			 * CHECK_FOR_INTERRUPTS() does not detect postmaster death.
			 * postmaster_death_handler() only sets the flag that
			 * PostmasterIsAlive() reads.
			 */
			if (IsUnderPostmaster && !PostmasterIsAlive())
				proc_exit(1);

			/*
			 * A commit we are waiting for may be inside
			 * RegisterSyncRequest(), which blocks until the checkpointer
			 * drains its request queue -- so sleeping here without draining
			 * is a deadlock, not a wait. Neither side is visible to the
			 * deadlock detector: ours is a sleep, theirs is a latch wait, so
			 * the cluster simply stops.
			 *
			 * Captured on the churn harness: three backends sat in DROP TABLE
			 * on Timeout/RegisterSyncRequest for fourteen minutes while this
			 * loop spun, with "orioledb checkpoint 8 started" and no
			 * completion.  Every other checkpointer wait already absorbs
			 * (acquire_chkp_lock_drain(), the xid queue drain); this one was
			 * missed.
			 */
			AbsorbSyncRequests();
			CHECK_FOR_INTERRUPTS();
			pg_usleep(100);
		}
	}
}

static void
unlink_xids_file(uint32 checkpointnum)
{
	char	   *xip_filename = psprintf(XID_FILENAME_FORMAT, checkpointnum);

	unlink(xip_filename);
	pfree(xip_filename);
}

/*
 * Remove the xid files of all the checkpoints but the given one.  A base
 * backup brings those its source has kept for it, see
 * checkpoint_hold_for_backup().
 */
void
remove_old_xids_files(uint32 checkpointnum)
{
	DIR		   *dir;
	struct dirent *file;

	dir = AllocateDir(ORIOLEDB_DATA_DIR);
	while ((file = ReadDir(dir, ORIOLEDB_DATA_DIR)) != NULL)
	{
		uint32		file_chkp;
		char		c;

		if (sscanf(file->d_name, "%u.xid%c", &file_chkp, &c) == 1 &&
			file_chkp != checkpointnum)
			unlink_xids_file(file_chkp);
	}
	FreeDir(dir);
}

/*
 * Start this checkpoint's xid file from scratch.
 *
 * open_xids_file() opens without O_TRUNC, because every flush reopens the
 * same file and appends at the position it is up to.  So the file has to be
 * emptied once, where the numbering restarts -- otherwise a file left by an
 * earlier life of the same checkpoint number (a crash during checkpoint N
 * leaves lastCheckpointNumber at N - 1, and the next checkpoint is N again)
 * keeps its tail past the new count.  read_xids() stops at the count and
 * never reads it, but the bytes stay on disk for as long as the file does.
 */
static void
truncate_xids_file(uint32 checkpointnum)
{
	char	   *xid_filename = psprintf(XID_FILENAME_FORMAT, checkpointnum);
	File		file;

	file = PathNameOpenFile(xid_filename,
							O_WRONLY | O_CREAT | O_TRUNC | PG_BINARY);
	if (file < 0)
		ereport(FATAL, (errcode_for_file_access(),
						errmsg("could not truncate xid file %s: %m",
							   xid_filename)));
	FileClose(file);
	pfree(xid_filename);
}

/*
 * Tells whether the checkpoint that has just written its control file has to
 * keep everything it would release otherwise.
 *
 * A base backup copies the files of a running cluster one at a time, so the
 * checkpoints whole in it are the ones that were complete when it started,
 * and only if nothing they consist of has been released since: the blocks a
 * later checkpoint freed, map and xid files, undo and the control file
 * itself.  The first checkpoint to complete during a backup pins the one it
 * replaces, and the pin stays until a checkpoint completes with no backup in
 * progress.  See start_from_backup_checkpoint() for the other side.
 */
static bool
checkpoint_hold_for_backup(uint32 chkp_num)
{
	if (!have_backup_in_progress())
	{
		remove_checkpoint_control_copies(chkp_num);

		/*
		 * A backup that has started meanwhile may have taken a copy removed
		 * just now.  Nothing else of those checkpoints is released yet.
		 */
		if (!have_backup_in_progress())
			return false;
	}

	if (!checkpoint_backup_pinned())
	{
		pg_atomic_write_u32(&checkpoint_state->backupPinChkpNum,
							checkpoint_state->lastCheckpointNumber);
		/* can_use_checkpoint_extents() reads lastCheckpointNumber first */
		pg_write_barrier();
	}
	return true;
}

/*
 * Remember a map file to remove after the base backup.
 *
 * A map a tree still reads its free blocks from is left to the tree, see
 * get_free_disk_offset().  But that one doesn't remove anything during a
 * backup, so such a map is remembered too, with checkFreeBuf set.
 */
static void
defer_map_removal(IndexIdItem *item, uint32 chkp_num, bool check_free_buf)
{
	SeqBufTag	tag;
	DeferredMap *entry;
	bool		found;

	if (deferredMaps == NULL)
	{
		HASHCTL		ctl;

		memset(&ctl, 0, sizeof(ctl));
		ctl.keysize = sizeof(SeqBufTag);
		ctl.entrysize = sizeof(DeferredMap);
		ctl.hcxt = TopMemoryContext;
		deferredMaps = hash_create("OrioleDB deferred map files", 256, &ctl,
								   HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	}

	memset(&tag, 0, sizeof(tag));
	tag.type = 'm';
	tag.num = chkp_num;
	tag.key.oids = item->oids;

	entry = (DeferredMap *) hash_search(deferredMaps, &tag, HASH_ENTER, &found);
	if (!found)
	{
		entry->type = item->type;
		entry->checkFreeBuf = check_free_buf;
	}
	else if (check_free_buf)
		entry->checkFreeBuf = true;
}

/*
 * Tells whether the tree reads its free blocks from the given map file.
 */
static bool
map_is_free_buf(DeferredMap *map)
{
	ORelOids	oids = map->tag.key.oids;
	BTreeDescr *desc;
	SeqBufDescShared *freeBuf;
	bool		result;

	if (IS_SYS_TREE_OIDS(oids))
	{
		desc = get_sys_tree(oids.reloid);
	}
	else
	{
		OIndexDescr *descr;

		descr = o_fetch_index_descr(oids, map->type, true, NULL);
		if (descr == NULL)
			return false;		/* the tree is gone */
		desc = &descr->desc;
	}

	o_btree_load_shmem_pinned(desc);
	freeBuf = &BTREE_GET_META(desc)->freeBuf;
	SpinLockAcquire(&freeBuf->lock);
	result = (freeBuf->tag.type == 'm' && freeBuf->tag.num == map->tag.num);
	SpinLockRelease(&freeBuf->lock);
	btree_unpin_meta_page();

	if (!IS_SYS_TREE_OIDS(oids))
		o_tables_rel_unlock_extended(&oids, AccessShareLock, true);

	return result;
}

/*
 * Remove the map files kept for a base backup that is over.
 */
static void
remove_deferred_maps(void)
{
	HASH_SEQ_STATUS status;
	DeferredMap *entry;
	DeferredMap *maps;
	long		count;
	long		i;

	if (deferredMaps == NULL)
		return;

	/* No scan is left open if something below fails */
	count = hash_get_num_entries(deferredMaps);
	maps = (DeferredMap *) palloc(sizeof(DeferredMap) * Max(count, 1));
	i = 0;
	hash_seq_init(&status, deferredMaps);
	while ((entry = (DeferredMap *) hash_seq_search(&status)) != NULL)
		maps[i++] = *entry;
	Assert(i == count);

	for (i = 0; i < count; i++)
	{
		DeferredMap *map = &maps[i];
		ORelOids   *oids = &map->tag.key.oids;
		uint32		latest;

		/* Never the map the next start would load the tree from */
		latest = o_get_latest_chkp_num(oids->datoid, oids->relnode,
									   oids->spcoid,
									   checkpoint_state->lastCheckpointNumber,
									   NULL);
		if (map->tag.num < latest &&
			!(map->checkFreeBuf && map_is_free_buf(map)))
			seq_buf_remove_file(&map->tag);

		(void) hash_search(deferredMaps, &map->tag, HASH_REMOVE, NULL);
	}
	pfree(maps);

	hash_destroy(deferredMaps);
	deferredMaps = NULL;
}

/*
 * Open xids file corresponding to the current checkpoint.
 */
static void
open_xids_file(void)
{
	uint32		checkpointnum = checkpoint_state->xidQueueCheckpointNum;

	if (xidFile < 0 || xidFileCheckpointnum != checkpointnum)
	{
		if (xidFile >= 0)
			FileClose(xidFile);

		snprintf(xidFilename, sizeof(xidFilename),
				 XID_FILENAME_FORMAT, checkpointnum);
		xidFile = PathNameOpenFile(xidFilename, O_WRONLY | O_CREAT | PG_BINARY);
		if (xidFile < 0)
			ereport(FATAL, (errcode_for_file_access(),
							errmsg("could not open xid file %s: %m", xidFilename)));
		xidFileCheckpointnum = checkpointnum;
	}
}

static void
flush_xids_queue(void)
{
	uint64		startPos,
				location,
				endPos;

	Assert(LWLockHeldByMeInMode(&checkpoint_state->oXidQueueFlushLock,
								LW_EXCLUSIVE));

	open_xids_file();
	startPos = pg_atomic_read_u64(&checkpoint_state->xidRecFlushPos);
	endPos = Min(pg_atomic_read_u64(&checkpoint_state->xidRecLastPos), startPos + XID_RECS_QUEUE_SIZE);
	location = startPos;
	while (OXidIsValid(checkpoint_state->xidRecQueue[location % XID_RECS_QUEUE_SIZE].oxid) &&
		   location < endPos)
		location++;
	endPos = location;

	if (endPos <= startPos)
	{
		/* Do nothing */
	}
	else if (startPos % XID_RECS_QUEUE_SIZE <= (endPos - 1) % XID_RECS_QUEUE_SIZE)
	{
		if (OFileWrite(xidFile,
					   (Pointer) &checkpoint_state->xidRecQueue[startPos % XID_RECS_QUEUE_SIZE],
					   sizeof(XidFileRec) * (endPos - startPos),
					   sizeof(uint32) + sizeof(XidFileRec) * startPos,
					   WAIT_EVENT_SLRU_WRITE) != sizeof(XidFileRec) * (endPos - startPos))
			ereport(FATAL, (errcode_for_file_access(),
							errmsg("could not write xid record to file %s: %m", xidFilename)));
	}
	else
	{
		uint64		len1,
					len2;

		len1 = XID_RECS_QUEUE_SIZE - startPos % XID_RECS_QUEUE_SIZE;
		len2 = endPos % XID_RECS_QUEUE_SIZE;
		Assert(len1 > 0);
		Assert(len2 > 0);
		if (OFileWrite(xidFile,
					   (Pointer) &checkpoint_state->xidRecQueue[startPos % XID_RECS_QUEUE_SIZE],
					   sizeof(XidFileRec) * len1,
					   sizeof(uint32) + sizeof(XidFileRec) * startPos,
					   WAIT_EVENT_SLRU_WRITE) != sizeof(XidFileRec) * len1)
			ereport(FATAL, (errcode_for_file_access(),
							errmsg("could not write xid record to file %s: %m", xidFilename)));

		if (OFileWrite(xidFile,
					   (Pointer) &checkpoint_state->xidRecQueue[0],
					   sizeof(XidFileRec) * len2,
					   sizeof(uint32) + sizeof(XidFileRec) * (startPos + len1),
					   WAIT_EVENT_SLRU_WRITE) != sizeof(XidFileRec) * len2)
			ereport(FATAL, (errcode_for_file_access(),
							errmsg("could not write xid record to file %s: %m", xidFilename)));
	}

	for (location = startPos; location < endPos; location++)
		checkpoint_state->xidRecQueue[location % XID_RECS_QUEUE_SIZE].oxid = InvalidOXid;

	pg_write_barrier();

	pg_atomic_write_u64(&checkpoint_state->xidRecFlushPos, endPos);
}

static void
try_flush_xids_queue(void)
{
	if (LWLockAcquireOrWait(&checkpoint_state->oXidQueueFlushLock, LW_EXCLUSIVE))
	{
		flush_xids_queue();
		LWLockRelease(&checkpoint_state->oXidQueueFlushLock);
	}
}

/*
 * Write single xid record to queue.
 */
void
write_to_xids_queue(XidFileRec *rec)
{
	uint64		location;
	XidFileRec *target;

	Assert(OXidIsValid(rec->oxid));

	/*
	 * The fetch_add below claims a slot, and close_xids_file() waits for
	 * every claimed slot to be published.  Leaving without publishing would
	 * strand the checkpointer on a record nobody will ever write, and the
	 * hole cannot be repaired afterwards: the file is a flat array of
	 * xidRecLastPos records whose reader feeds every one of them to
	 * advance_oxids(), so there is no value that means "skip me".  A critical
	 * section makes that impossible -- an error in here takes the cluster
	 * down instead of silently abandoning the slot.
	 */
	START_CRIT_SECTION();

	location = pg_atomic_fetch_add_u64(&checkpoint_state->xidRecLastPos, 1);
	target = &checkpoint_state->xidRecQueue[location % XID_RECS_QUEUE_SIZE];

	/*
	 * Every commit writes here while a checkpoint runs.  Drain the queue once
	 * it is half full, unless somebody already does: when it fills up, every
	 * producer waits on oXidQueueFlushLock, and each release wakes them all.
	 */
	if (location >= pg_atomic_read_u64(&checkpoint_state->xidRecFlushPos) + XID_RECS_QUEUE_SIZE / 2 &&
		LWLockConditionalAcquire(&checkpoint_state->oXidQueueFlushLock, LW_EXCLUSIVE))
	{
		flush_xids_queue();
		LWLockRelease(&checkpoint_state->oXidQueueFlushLock);
	}

	/*
	 * Flush queue to the file till our position is available for write.
	 */
	while (location >= pg_atomic_read_u64(&checkpoint_state->xidRecFlushPos) + XID_RECS_QUEUE_SIZE)
		try_flush_xids_queue();

	target->kind = rec->kind;
	target->undoLocation = rec->undoLocation;
	target->retainLocation = rec->retainLocation;

	pg_write_barrier();

	target->oxid = rec->oxid;

	END_CRIT_SECTION();

	VALGRIND_CHECK_MEM_IS_DEFINED(target, sizeof(*target));
}

/*
 * Write the record binding an in-progress oxid to its known xids.
 */
void
write_xid_binding_to_xids_queue(OXid oxid, TransactionId heapXid,
								TransactionId logicalXid)
{
	XidFileRec	rec;

	if (!TransactionIdIsValid(heapXid) && !TransactionIdIsValid(logicalXid))
		return;

	memset(&rec, 0, sizeof(rec));
	rec.oxid = oxid;
	rec.kind = XidRecXids;
	rec.heapXid = heapXid;
	rec.logicalXid = logicalXid;
	write_to_xids_queue(&rec);
}

/*
 * Prepare xids queue for writes.
 */
static void
before_writing_xids_file(int chkpnum)
{
	if (checkpoint_state->xidQueueCheckpointNum >= chkpnum)
		return;

	/*
	 * Restart the numbering -- but only from a state where the queue is
	 * provably empty, so that no producer can be holding a position from the
	 * old numbering.  Resetting unconditionally is what made the positions
	 * and the slots disagree: write_to_xids_queue() claims with a bare
	 * fetch_add, so a producer that claimed before the reset stored into a
	 * slot the new numbering never handed out, and close_xids_file() then
	 * waited forever on a hole nobody would fill.
	 *
	 * The order of the two reads matters.  lastPos is read first, so seeing
	 * flushPos == lastPos means everything claimed up to that point had been
	 * flushed -- hence published.  Any claim after that read increments
	 * lastPos and makes the exchange below fail, and we go round again.  When
	 * it succeeds, lastPos did not move between the read and the exchange, so
	 * at that instant nothing was in flight and every slot holds InvalidOXid
	 * (flush_xids_queue() clears what it flushes).  That is why there is no
	 * memset here: clearing the queue after the exchange would wipe the
	 * record of a producer that has already claimed position 0 under the new
	 * numbering.
	 *
	 * Hold the flush lock throughout: flush_xids_queue() requires it, and it
	 * also keeps a concurrent flusher from moving flushPos while we restart
	 * it.  Nothing here waits on a producer except by flushing what it
	 * published, so there is no cycle.
	 */
	LWLockAcquire(&checkpoint_state->oXidQueueFlushLock, LW_EXCLUSIVE);

	for (;;)
	{
		uint64		lastPos = pg_atomic_read_u64(&checkpoint_state->xidRecLastPos);

		if (pg_atomic_read_u64(&checkpoint_state->xidRecFlushPos) != lastPos)
		{
			/*
			 * Records queued since the previous checkpoint closed its file
			 * are drained rather than dropped: flushing is the only way to
			 * empty the queue that cannot race a producer's publishing store,
			 * since the scan stops at the first slot that is not published
			 * yet.
			 */
			flush_xids_queue();
			continue;
		}

		if (pg_atomic_compare_exchange_u64(&checkpoint_state->xidRecLastPos,
										   &lastPos, 0))
			break;
	}

	pg_atomic_write_u64(&checkpoint_state->xidRecFlushPos, 0);
	truncate_xids_file(chkpnum);
	checkpoint_state->xidQueueCheckpointNum = chkpnum;

	LWLockRelease(&checkpoint_state->oXidQueueFlushLock);
}

/*
 * Flush xids queue, fsync and close xids file.
 */
static void
close_xids_file(void)
{
	uint32		count;

	open_xids_file();

	while (pg_atomic_read_u64(&checkpoint_state->xidRecFlushPos) <
		   pg_atomic_read_u64(&checkpoint_state->xidRecLastPos))
	{
		uint64		flushedBefore = pg_atomic_read_u64(&checkpoint_state->xidRecFlushPos);

		/*
		 * Must go through try_flush_xids_queue(): flush_xids_queue() is not
		 * safe to run concurrently, and producers reach it holding
		 * oXidQueueFlushLock.  Calling it directly from here raced them --
		 * both sides read xidRecFlushPos, scan, clear the oxids they wrote
		 * and then store their own endPos unconditionally, so the one that
		 * started earlier could move xidRecFlushPos *backwards* onto slots
		 * the other had already flushed and cleared.  From there the scan
		 * meets an InvalidOXid that nobody will ever rewrite, and this loop
		 * spins forever -- the standby shutdown stall.
		 */
		try_flush_xids_queue();

		if (pg_atomic_read_u64(&checkpoint_state->xidRecFlushPos) != flushedBefore)
			continue;

		/*
		 * No progress: a producer has taken a queue slot
		 * (write_to_xids_queue() bumps xidRecLastPos before filling the
		 * record) and has not published it yet.  On a standby that producer
		 * is the startup process, which can be sitting in
		 * RegisterSyncRequest() -- xact_redo_commit() -> DropRelationFiles()
		 * -> smgrdounlinkall() -- waiting for us to drain the sync queue.
		 * Spinning here without draining wedges replay against its own
		 * restartpoint, and the tight loop was not even interruptible.  Same
		 * cycle acquire_chkp_lock_drain() breaks for the
		 * checkpoint-coordination LWLocks.
		 */
		if (AmCheckpointerProcess())
			AbsorbSyncRequests();
		pg_usleep(1000L);
		CHECK_FOR_INTERRUPTS();
	}

	STOPEVENT(STOPEVENT_CLOSE_XIDS_BEFORE_COUNT, NULL);

	/*
	 * Use xidRecFlushPos, not xidRecLastPos: a concurrent
	 * write_to_xids_queue() can claim a slot (bumping xidRecLastPos) between
	 * the drain-loop exit above and this read, without flushing the record to
	 * the file.  xidRecFlushPos tracks what was actually written.
	 */
	count = pg_atomic_read_u64(&checkpoint_state->xidRecFlushPos);

	if (OFileWrite(xidFile, (Pointer) &count,
				   sizeof(count), 0, WAIT_EVENT_SLRU_WRITE) != sizeof(count))
		ereport(FATAL, (errcode_for_file_access(),
						errmsg("could not write xid record to file %s: %m", xidFilename)));

	if (FileSync(xidFile, WAIT_EVENT_SLRU_SYNC) < 0)
		ereport(FATAL, (errcode_for_file_access(),
						errmsg("could not sync xid file %s: %m", xidFilename)));

	FileClose(xidFile);
	xidFilename[0] = '\0';
	xidFile = -1;
}

/*
 * Start writing xid records to the xid file.  After this, information about
 * committed/aborted transactions will be written by backends to the xids
 * queue.
 */
static void
start_write_xids(uint32 chkpnum)
{
	int			i;

	for (i = 0; i < max_procs; i++)
	{
		LWLockAcquire(&oProcData[i].undoStackLocationsFlushLock, LW_EXCLUSIVE);
		oProcData[i].flushUndoLocations = true;
		LWLockRelease(&oProcData[i].undoStackLocationsFlushLock);
	}
	recovery_undo_loc_flush->finishRequestCheckpointNumber = chkpnum;
}

/*
 * Write information about undo locations of in-progress transactions.
 */
static void
finish_write_xids(uint32 chkpnum, bool shutdown)
{
	XidFileRec	xidRec;
	int			i,
				j,
				k;

	memset(&xidRec, 0, sizeof(xidRec));
	ASAN_UNPOISON_MEMORY_REGION(&xidRec, sizeof(xidRec));

	for (i = 0; i < max_procs; i++)
	{
		LWLockAcquire(&oProcData[i].undoStackLocationsFlushLock, LW_EXCLUSIVE);
		for (j = 0; j < PROC_XID_ARRAY_SIZE; j++)
		{
			for (k = 0; k < NUM_CHECKPOINTABLE_UNDO_LOGS; k++)
			{
				while (true)
				{
					UndoLogType undoType = GetCheckpointableUndoLog(k);

					xidRec.oxid = oProcData[i].vxids[j].oxid;
					xidRec.kind = (XidRecKind) undoType;
					if (OXidIsValid(xidRec.oxid))
					{
						pg_read_barrier();

						read_shared_undo_locations(&xidRec.undoLocation,
												   &oProcData[i].undoStackLocations[j][undoType]);
						xidRec.retainLocation = pg_atomic_read_u64(&oProcData[i].undoRetainLocations[undoType].transactionUndoRetainLocation);

						pg_read_barrier();

						if (xidRec.oxid != oProcData[i].vxids[j].oxid)
							continue;

						write_to_xids_queue(&xidRec);
					}
					break;
				}
			}

			while (true)
			{
				OXid		oxid = oProcData[i].vxids[j].oxid;
				TransactionId heapXid,
							logicalXid;

				if (!OXidIsValid(oxid))
					break;

				pg_read_barrier();
				heapXid = oProcData[i].vxids[j].heapXid;
				logicalXid = oProcData[i].vxids[j].logicalXid;
				pg_read_barrier();

				if (oxid != oProcData[i].vxids[j].oxid)
					continue;

				write_xid_binding_to_xids_queue(oxid, heapXid, logicalXid);
				break;
			}
		}
		oProcData[i].flushUndoLocations = false;
		LWLockRelease(&oProcData[i].undoStackLocationsFlushLock);
	}

	if (enable_rewind)
		checkpoint_write_rewind_xids();

	recovery_undo_loc_flush->immediateRequestCheckpointNumber = chkpnum;
}

/*
 * Wait till the recovery undo position is flushed for `chkpnum`.  Instead of
 * waiting for exited processes, load the state they left in files.
 *
 * Split out of finish_write_xids() and called by o_perform_checkpoint() AFTER
 * oXidQueueLock is released, and it must stay that way.  On a standby this
 * waits for the startup process to run o_handle_startup_proc_interrupts_hook()
 * (recovery.c), which is the only writer of completedCheckpointNumber.  Holding
 * an LWLock raises InterruptHoldoffCount, so a checkpointer waiting here under
 * oXidQueueLock could not absorb a ProcSignalBarrier -- and the startup process
 * emits one from dbase_redo() (PROCSIGNAL_BARRIER_SMGRRELEASE) when it replays
 * DROP DATABASE and then blocks in WaitForProcSignalBarrier() until every
 * backend absorbs it.  That closed the loop: startup waited for the
 * checkpointer's barrier, the checkpointer waited for startup's progress, and
 * replay stopped forever (observed as "Replica failed to synchronize").
 */
static void
wait_recovery_undo_loc_flushed(uint32 chkpnum, bool shutdown)
{
	int			i;
	int			total_recovery_workers = recovery_pool_size_guc + recovery_idx_pool_size_guc;
	bool	   *temp_file_loaded;
	bool		main_temp_file_loaded = false;

	temp_file_loaded = (bool *) palloc0(sizeof(bool) * total_recovery_workers);
	while (recovery_undo_loc_flush->completedCheckpointNumber <
		   recovery_undo_loc_flush->immediateRequestCheckpointNumber)
	{
		bool		all_done = true;

		/*
		 * The startup process answers by itself while it runs, and leaves a
		 * file when it exits.  Check the flag before the number: the startup
		 * process sets the flag after its last answer, so a set flag with an
		 * old number means it exited without answering this request.
		 *
		 * Only single-process recovery waits for a running startup process.
		 * Otherwise the startup process may itself wait for this restartpoint
		 * (o_checkpoint_before_database_copy()), so the workers' answers are
		 * enough.
		 */
		if (!main_temp_file_loaded)
		{
			bool		exited;

			exited = !pg_atomic_unlocked_test_flag(&recovery_undo_loc_flush->mainHasTempFile);
			pg_read_barrier();
			if (recovery_undo_loc_flush->recoveryMainCompletedCheckpointNumber <
				recovery_undo_loc_flush->immediateRequestCheckpointNumber)
			{
				if (exited)
				{
					recovery_load_state_from_file(-1, chkpnum, shutdown);
					main_temp_file_loaded = true;
				}
				else if (*recovery_single_process)
					all_done = false;
			}
		}

		/* Single-process recovery has no workers */
		for (i = 0; !*recovery_single_process &&
			 i < total_recovery_workers; i++)
		{
			/* Check for exited recovery workers with temp files */
			if (!pg_atomic_unlocked_test_flag(&worker_ptrs[i].hasTempFile))
			{
				if (!temp_file_loaded[i])
				{
					recovery_load_state_from_file(i, chkpnum, shutdown);
					temp_file_loaded[i] = true;
				}
				continue;
			}

			if (worker_ptrs[i].flushedUndoLocCompletedCheckpointNumber <
				recovery_undo_loc_flush->immediateRequestCheckpointNumber)
			{
				all_done = false;
				break;
			}
		}

		if (all_done)
			break;

		/*
		 * Absorb interrupts -- notably the ProcSignalBarrier the startup
		 * process is waiting on (see the comment above).  Safe here only
		 * because the caller has already released oXidQueueLock.
		 */
		CHECK_FOR_INTERRUPTS();

		WakeupRecovery();
		pg_usleep(10000L);
	}
	pfree(temp_file_loaded);
}

/*
 * Walk every backend's ODBProcData and emit a PendingSkFixup record for
 * any backend that is in the PK-applied / SK-pending window at the
 * moment we cross over from primary indices to secondary indices.  The
 * record carries both ends of the backend's pending run, so that a
 * multi-insert whose whole batch sits in that window is fixed up row by
 * row instead of only at its last row.
 *
 * Called from checkpoint_tables_callback() just before
 * checkpoint_state->toastConsistentPtr is set so that the snapshot
 * captured here reflects the WAL state up to that boundary.
 */
static void
checkpoint_write_pending_sk_fixups(void)
{
	XidFileRec	xidRec;
	int			i;

	memset(&xidRec, 0, sizeof(xidRec));
	xidRec.kind = XidRecPendingSkFixup;
	xidRec.retainLocation = InvalidUndoLocation;
	xidRec.undoLocation.subxactLocation = InvalidUndoLocation;
	xidRec.undoLocation.onCommitLocation = InvalidUndoLocation;

	for (i = 0; i < max_procs; i++)
	{
		UndoLocation pendingLoc;
		UndoLocation firstLoc;
		OXid		oxid;
		int			level;

		/*
		 * If the backend is in the PK-applied/SK-pending window on a
		 * self-created table (signalled by WaitingSkUndoLoc), there is no
		 * undo record to point a fix-up entry at -- but the table is private
		 * to that in-progress txn, so the SK btree_modify cannot be blocked
		 * by anyone.  Spin until the sentinel clears.
		 *
		 * Spin OUTSIDE the proc's flushLock: the backend's own commit/abort
		 * path also acquires that lock (walk_undo_stack); holding it across
		 * the sleep would deadlock against any backend that would clear the
		 * sentinel at commit time.
		 */
		for (;;)
		{
			pendingLoc = pg_atomic_read_u64(&oProcData[i].pendingSkUndoTail);
			if (pendingLoc != WaitingSkUndoLoc)
				break;
			pg_usleep(100L);
		}

		LWLockAcquire(&oProcData[i].undoStackLocationsFlushLock, LW_EXCLUSIVE);

		/* Re-read under the lock; could have changed while we were spinning. */
		pendingLoc = pg_atomic_read_u64(&oProcData[i].pendingSkUndoTail);
		if (!UndoLocationIsValid(pendingLoc) || pendingLoc == WaitingSkUndoLoc)
		{
			LWLockRelease(&oProcData[i].undoStackLocationsFlushLock);
			continue;
		}

		/*
		 * Read the head after the tail, the order the backend writes them in
		 * reverse.  A head that is missing or ahead of the tail is a run we
		 * caught mid-publication: fall back to the tail alone, which is the
		 * range this record used to carry anyway.
		 */
		pg_read_barrier();
		firstLoc = pg_atomic_read_u64(&oProcData[i].pendingSkUndoHead);
		if (!UndoLocationIsValid(firstLoc) || firstLoc > pendingLoc)
			firstLoc = pendingLoc;

		/*
		 * The marker is set strictly inside a single PK->SK window; the
		 * caller cannot have nested into an autonomous transaction in the
		 * meantime.  Pick the currently-active oxid for this proc.
		 */
		level = oProcData[i].autonomousNestingLevel;
		if (level < 0 || level >= PROC_XID_ARRAY_SIZE)
		{
			LWLockRelease(&oProcData[i].undoStackLocationsFlushLock);
			continue;
		}
		oxid = oProcData[i].vxids[level].oxid;
		if (OXidIsValid(oxid))
		{
			xidRec.oxid = oxid;
			XidRecSkFixupLast(&xidRec) = pendingLoc;
			XidRecSkFixupFirst(&xidRec) = firstLoc;
			write_to_xids_queue(&xidRec);
		}

		LWLockRelease(&oProcData[i].undoStackLocationsFlushLock);
	}
}

void
checkpoint_write_rewind_item(RewindItem *rewindItem)
{
	XidFileRec	xidRec;
	int			i;

	/* Don't write subxids item */
	if (rewindItem->tag != REWIND_ITEM_TAG)
		return;

	/*
	 * Don't write rewind item for heap-only xact that doesn't contain undo
	 * locations
	 */
	if (!OXidIsValid(rewindItem->oxid))
		return;

	xidRec.oxid = rewindItem->oxid;

	for (i = 0; i < (int) UndoLogsCount; i++)
	{
		xidRec.kind = (XidRecKind) (i + XID_REC_REWIND_TYPES_OFFSET);
		xidRec.undoLocation.onCommitLocation = rewindItem->onCommitUndoLocation[i];
		xidRec.undoLocation.location = InvalidUndoLocation;
		xidRec.undoLocation.branchLocation = InvalidUndoLocation;
		xidRec.undoLocation.subxactLocation = InvalidUndoLocation;
		xidRec.retainLocation = rewindItem->minRetainLocation[i];
		write_to_xids_queue(&xidRec);
	}
}

static void
checkpoint_sys_trees(int flags, uint32 cur_chkp_num,
					 CheckpointTablesArg *chkp_tbl_arg)
{
	int			sys_tree_num;

	for (sys_tree_num = 1; sys_tree_num <= SYS_TREES_NUM; sys_tree_num++)
	{
		BTreeDescr *desc;
		bool		success PG_USED_FOR_ASSERTS_ONLY;

		if (sys_tree_get_storage_type(sys_tree_num) == BTreeStorageInMemory ||
			sys_tree_num == SYS_TREES_CHKP_NUM)
			continue;

		desc = get_sys_tree(sys_tree_num);

		checkpoint_ix_init_state(checkpoint_state, desc);
		checkpoint_init_new_seq_bufs(desc, cur_chkp_num);

		if (desc->storageType == BTreeStoragePersistence ||
			desc->storageType == BTreeStorageUnlogged)
		{
			success = checkpoint_ix(flags, desc) != NULL;
			/* System trees can't be concurrently deleted */
			Assert(success);
			if (!orioledb_s3_mode)
			{
				sort_checkpoint_map_file(desc, cur_chkp_num % 2);
				sort_checkpoint_tmp_file(desc, cur_chkp_num % 2);
				chkp_tbl_arg->postProcessList = add_index_id_item(chkp_tbl_arg->postProcessList,
																  desc);
			}
		}
		else
		{
			success = checkpoint_temporary_tree(flags, desc);
			Assert(success);
			if (!orioledb_s3_mode)
				sort_checkpoint_tmp_file(desc, cur_chkp_num % 2);
		}
	}
}

static void
checkpoint_chkp_nums(int flags, uint32 cur_chkp_num,
					 CheckpointTablesArg *chkp_tbl_arg)
{
	BTreeDescr *desc;
	bool		success PG_USED_FOR_ASSERTS_ONLY;

	desc = get_sys_tree(SYS_TREES_CHKP_NUM);

	checkpoint_ix_init_state(checkpoint_state, desc);
	checkpoint_init_new_seq_bufs(desc, cur_chkp_num);

	success = checkpoint_ix(flags, desc) != NULL;

	/* System trees can't be concurrently deleted */
	Assert(success);
	if (!orioledb_s3_mode)
	{
		sort_checkpoint_map_file(desc, cur_chkp_num % 2);
		sort_checkpoint_tmp_file(desc, cur_chkp_num % 2);
		chkp_tbl_arg->postProcessList = add_index_id_item(chkp_tbl_arg->postProcessList,
														  desc);
	}
}

uint32
o_get_latest_chkp_num(Oid datoid, Oid relnode, Oid tablespace,
					  uint32 max_chkp_num, bool *found)
{
	OTuple		key_tuple,
				result_tuple;
	SharedRootInfoKey key;
	uint32		chkp_num;
	ChkpNumTuple *result;

	if (datoid == SYS_TREES_DATOID)
	{
		if (found)
			*found = true;
		return max_chkp_num;
	}

	key.datoid = datoid;
	key.relnode = relnode;
	key.tablespace = tablespace;
	key_tuple.data = (Pointer) &key;

	result_tuple = o_btree_find_tuple_by_key(get_sys_tree(SYS_TREES_CHKP_NUM),
											 &key_tuple, BTreeKeyNonLeafKey,
											 &o_in_progress_snapshot, NULL,
											 CurrentMemoryContext, NULL);

	if (O_TUPLE_IS_NULL(result_tuple))
	{
		if (found)
			*found = false;
		return max_chkp_num;
	}
	if (found)
		*found = true;

	result = (ChkpNumTuple *) result_tuple.data;
	chkp_num = 0;
	if (result->checkpointNumbers[0] <= max_chkp_num &&
		result->checkpointNumbers[0] > chkp_num)
		chkp_num = result->checkpointNumbers[0];
	if (result->checkpointNumbers[1] <= max_chkp_num &&
		result->checkpointNumbers[1] > chkp_num)
		chkp_num = result->checkpointNumbers[1];
	pfree(result_tuple.data);

	return chkp_num;
}

void
o_update_latest_chkp_num(Oid datoid, Oid relnode, Oid tablespace,
						 uint32 chkp_num)
{
	OTuple		key_tuple,
				tuple,
				newTuple;
	SharedRootInfoKey key;
	ChkpNumTuple data;
	static BTreeModifyCallbackInfo callbackInfo =
	{
		.waitCallback = NULL,
		.modifyCallback = recovery_insert_overwrite_callback,
		.modifyDeletedCallback = NULL,
		.needsUndoForSelfCreated = false,
		.arg = NULL
	};
	BTreeDescr *desc = get_sys_tree(SYS_TREES_CHKP_NUM);
	OBTreeModifyResult result PG_USED_FOR_ASSERTS_ONLY;

	elog(DEBUG1, "o_update_latest_chkp_num: (%u, %u) chkp_num=%u",
		 datoid, relnode, chkp_num);

	key.datoid = datoid;
	key.relnode = relnode;
	key.tablespace = tablespace;
	key_tuple.data = (Pointer) &key;

	tuple = o_btree_find_tuple_by_key(desc,
									  &key_tuple, BTreeKeyNonLeafKey,
									  &o_in_progress_snapshot, NULL,
									  CurrentMemoryContext, NULL);
	if (O_TUPLE_IS_NULL(tuple))
	{
		data.key = key;
		data.checkpointNumbers[0] = chkp_num;
		data.checkpointNumbers[1] = 0;
	}
	else
	{
		data = *((ChkpNumTuple *) tuple.data);
		pfree(tuple.data);
		if (data.checkpointNumbers[0] >= chkp_num)
			data.checkpointNumbers[0] = 0;
		if (data.checkpointNumbers[1] >= chkp_num)
			data.checkpointNumbers[1] = 0;
		data.checkpointNumbers[1] = Max(data.checkpointNumbers[0],
										data.checkpointNumbers[1]);
		data.checkpointNumbers[0] = chkp_num;
	}
	newTuple.formatFlags = 0;
	newTuple.data = (Pointer) &data;

	result = o_btree_modify(desc,
							O_TUPLE_IS_NULL(tuple) ? BTreeOperationInsert : BTreeOperationUpdate,
							newTuple, BTreeKeyLeafTuple,
							(Pointer) &key_tuple, BTreeKeyNonLeafKey,
							InvalidOXid,
							COMMITSEQNO_INPROGRESS,
							RowLockUpdate,
							NULL,
							&callbackInfo);

	Assert(result == OBTreeModifyResultInserted ||
		   result == OBTreeModifyResultUpdated);
}

void
o_delete_chkp_num(Oid datoid, Oid relnode, Oid tablespace)
{
	OTuple		key_tuple;
	SharedRootInfoKey key;
	static BTreeModifyCallbackInfo nullCallbackInfo =
	{
		.waitCallback = NULL,
		.modifyCallback = NULL,
		.modifyDeletedCallback = NULL,
		.needsUndoForSelfCreated = false,
		.arg = NULL
	};

	key.datoid = datoid;
	key.relnode = relnode;
	key.tablespace = tablespace;
	key_tuple.data = (Pointer) &key;
	key_tuple.formatFlags = 0;

	(void) o_btree_modify(get_sys_tree(SYS_TREES_CHKP_NUM),
						  BTreeOperationDelete,
						  key_tuple, BTreeKeyNonLeafKey,
						  (Pointer) NULL, BTreeKeyNone,
						  InvalidOXid,
						  COMMITSEQNO_INPROGRESS,
						  RowLockUpdate,
						  NULL,
						  &nullCallbackInfo);
}

/*
 * Re-key a tree's latest-checkpoint-number record from old_tablespace to
 * new_tablespace (ALTER DATABASE ... SET TABLESPACE).
 *
 * The CHKP_NUM record is keyed by (datoid, relnode, tablespace) and tells
 * recovery which map/tmp checkpoint files to load for the tree.  If it were
 * left under the source tablespace, recovery would fail to find the moved
 * tree's checkpoint at the destination and lose its data.
 */
void
o_move_latest_chkp_num(Oid datoid, Oid relnode, Oid old_tablespace,
					   Oid new_tablespace)
{
	OTuple		key_tuple,
				new_key_tuple,
				tuple,
				newTuple;
	SharedRootInfoKey key,
				new_key;
	ChkpNumTuple data;
	static BTreeModifyCallbackInfo callbackInfo =
	{
		.waitCallback = NULL,
		.modifyCallback = recovery_insert_overwrite_callback,
		.modifyDeletedCallback = NULL,
		.needsUndoForSelfCreated = false,
		.arg = NULL
	};
	BTreeDescr *desc = get_sys_tree(SYS_TREES_CHKP_NUM);
	OBTreeModifyResult result PG_USED_FOR_ASSERTS_ONLY;

	key.datoid = datoid;
	key.relnode = relnode;
	key.tablespace = old_tablespace;
	key_tuple.data = (Pointer) &key;
	key_tuple.formatFlags = 0;

	tuple = o_btree_find_tuple_by_key(desc, &key_tuple, BTreeKeyNonLeafKey,
									  &o_in_progress_snapshot, NULL,
									  CurrentMemoryContext, NULL);
	if (O_TUPLE_IS_NULL(tuple))
		return;

	data = *((ChkpNumTuple *) tuple.data);
	pfree(tuple.data);

	/* Remove the source-tablespace record and re-insert it verbatim. */
	o_delete_chkp_num(datoid, relnode, old_tablespace);

	new_key = key;
	new_key.tablespace = new_tablespace;
	data.key = new_key;
	new_key_tuple.data = (Pointer) &new_key;
	new_key_tuple.formatFlags = 0;
	newTuple.formatFlags = 0;
	newTuple.data = (Pointer) &data;

	result = o_btree_modify(desc, BTreeOperationInsert,
							newTuple, BTreeKeyLeafTuple,
							(Pointer) &new_key_tuple, BTreeKeyNonLeafKey,
							InvalidOXid, COMMITSEQNO_INPROGRESS,
							RowLockUpdate, NULL, &callbackInfo);
	Assert(result == OBTreeModifyResultInserted ||
		   result == OBTreeModifyResultUpdated);
}

/*
 * Get appropriate xlog position to use in checkpoint control file.
 */
static XLogRecPtr
get_checkpoint_xlog_ptr(void)
{
	if (is_recovery_in_progress())
	{
		if (recovery_is_safe_mode())
		{
			XLogRecPtr	ptr,
						held;

			/*
			 * Safe recovery keeps the changes of unfinished transactions out
			 * of the trees, so replay after this checkpoint has to start
			 * before the oldest of them.  Take the end of the last completed
			 * record first: the startup process publishes the held location
			 * before it finishes a record, so it covers every container
			 * buffered up to that end.
			 */
			ptr = GetXLogReplayRecPtr(NULL);
			pg_read_barrier();
			held = recovery_restart_held_ptr();
			if (XLogRecPtrIsValid(held) && held < ptr)
				ptr = held;
			return ptr;
		}

		/*
		 * A pin must not pass a record whose replay hasn't finished, or a
		 * restart skips the part of it the checkpoint didn't capture.  That
		 * happens when a DATABASE_TEMPLATE_CHECKPOINT record makes replay
		 * request a checkpoint halfway through its container, or when a
		 * restartpoint runs while a container is being replayed.  So take the
		 * end of the last finished record: the one in progress is replayed
		 * again after a restart.  Nor may it pass a record whose changes the
		 * recovery workers haven't applied yet.
		 */
		return recovery_checkpoint_pin(GetXLogReplayRecPtr(NULL));
	}
	else
		return GetXLogInsertRecPtr();
}

/*
 * Make a checkpoint of all the OrioleDB trees.
 *
 * An error must not escape the part of this that rotates the trees onto the
 * new checkpoint number.  PostgreSQL's checkpointer treats a failed checkpoint
 * as "try again in a second", and the retry starts over with the same
 * checkpoint number -- but in the middle of the rotation part of the trees
 * have moved onto that number and the rest have not.  Each tree writes the
 * *.map / *.tmp files of checkpoint N through the seq buf in slot N % 2, whose
 * pages checkpoint_init_new_seq_bufs() allocates up front and checkpoint_ix()
 * frees once it has finalized them; a tree the failed attempt got through
 * therefore has the slots of N and N + 1 the other way round from a tree it
 * never reached.  The retry then re-allocates a slot that is still allocated
 * (issue #1053), and concurrent backends, which pick the slot to record a
 * freed extent in from how far the checkpointer has got, write into pages the
 * failed attempt has already freed.
 *
 * Rolling that back is not possible: for the trees that did complete, the map
 * file of checkpoint N is written and the seq bufs that produced it are gone.
 * So report the error and let the process exit instead, which restarts the
 * cluster and rebuilds all of this state from the last checkpoint on disk.
 * That is the same stance the seq buf failures below already take, and far
 * cheaper than the alternative: without assertions the retry silently leaks
 * the pages it re-allocates and lets backends write through a freed one.
 *
 * Outside that window an error is harmless and stays an error: before it
 * nothing has moved yet, and after it every tree has, so the retry -- with the
 * next checkpoint number by then -- finds all of them in the same state.
 */
void
o_perform_checkpoint(XLogRecPtr redo_pos, int flags)
{
	if (RecoveryInProgress())
	{
		XLogRecPtr	held = recovery_restart_held_ptr();

		/*
		 * Recovery from this restartpoint starts at redo_pos, so OrioleDB WAL
		 * it still needs from before that would never be replayed.  Fail the
		 * restartpoint before it changes anything; the next one is tried
		 * later.  A failed shutdown restartpoint is retried for ever, so that
		 * one gives up the shutdown restartpoint instead: the next start
		 * recovers from the previous restartpoint.  While recovery runs, the
		 * held location only moves forward, so checking it once here is
		 * enough.
		 */
		if (XLogRecPtrIsValid(held) && held < redo_pos)
		{
			if (held == RECOVERY_HELD_PTR_ALL)
				ereport((flags & CHECKPOINT_IS_SHUTDOWN) ? FATAL : ERROR,
						(errmsg("OrioleDB restartpoint postponed: recovery "
								"has in-progress transactions at shutdown"),
						 errdetail("The next startup will replay from the "
								   "previous restartpoint.")));
			else
				ereport((flags & CHECKPOINT_IS_SHUTDOWN) ? FATAL : ERROR,
						(errmsg("OrioleDB restartpoint postponed: recovery "
								"still needs WAL from %X/%X, before the "
								"restartpoint redo location %X/%X",
								LSN_FORMAT_ARGS(held),
								LSN_FORMAT_ARGS(redo_pos)),
						 errdetail("Recovery has a transaction in progress "
								   "that started before that location.")));
		}
	}

	/*
	 * Pins below redo_pos are worthless: a restart starts replay at redo_pos.
	 * At shutdown and at the end of recovery the workers are gone.
	 */
	if (is_recovery_in_progress() &&
		!(flags & (CHECKPOINT_IS_SHUTDOWN | CHECKPOINT_END_OF_RECOVERY)))
		recovery_wait_checkpoint_pin(redo_pos);

	PG_TRY();
	{
		o_perform_checkpoint_guts(flags);
	}
	PG_CATCH();
	{
		if (!checkpoint_rotation_in_progress)
			PG_RE_THROW();

		/*
		 * Log the original error first -- it is the one that says what
		 * actually went wrong -- and only then give up, so both ends of the
		 * story are in the log.
		 */
		EmitErrorReport();
		FlushErrorState();

		ereport(FATAL,
				(errmsg("OrioleDB checkpoint %u failed",
						checkpoint_state->lastCheckpointNumber + 1),
				 errdetail("A checkpoint that failed part way through cannot "
						   "be rolled back or retried.")));
	}
	PG_END_TRY();

	if (next_CheckPoint_hook)
		next_CheckPoint_hook(redo_pos, flags);
}

static void
o_perform_checkpoint_guts(int flags)
{
	CheckpointTablesArg chkp_tbl_arg;
	CheckpointControl control;
	int			old_enable_stopevents;
	uint32		cur_chkp_num = checkpoint_state->lastCheckpointNumber + 1,
				prev_chkp_num = checkpoint_state->lastCheckpointNumber;
	MemoryContext prev_context;
	ODBProcData *my_proc_info = GET_CUR_PROCDATA();
	UndoLocation checkpoint_start_loc[NUM_CHECKPOINTABLE_UNDO_LOGS],
				checkpoint_end_loc[NUM_CHECKPOINTABLE_UNDO_LOGS];
	OXid		checkpoint_xmin,
				checkpoint_xmax;
	int			i;
	bool		backup_hold;
	uint32		backup_pin = CHECKPOINT_NO_BACKUP_PIN;

	orioledb_check_shmem();

	STOPEVENT(STOPEVENT_CHECKPOINT_BEFORE_START, NULL);

	if (chkp_main_context == NULL)
	{
		chkp_main_context = AllocSetContextCreate(TopMemoryContext,
												  "OrioleDB checkpoint context",
												  ALLOCSET_DEFAULT_SIZES);
		chkp_tree_context = AllocSetContextCreate(chkp_main_context,
												  "OrioleDB single tree context",
												  ALLOCSET_DEFAULT_SIZES);
	}
	Assert(chkp_main_context != NULL);
	Assert(chkp_tree_context != NULL);

	prev_context = MemoryContextSwitchTo(chkp_main_context);

	for (i = 1; i <= SYS_TREES_NUM; i++)
		(void) get_sys_tree(i);

	maxLocation = 0;

	if (IsPostmasterEnvironment)
		checkpoint_state->pid = MyProcPid;

	elog(LOG, "orioledb checkpoint %u started",
		 checkpoint_state->lastCheckpointNumber + 1);

	o_set_syscache_hooks();
	if (!OidIsValid(MyDatabaseId))
	{
		o_database_cache_set_database_encoding();
#if PG_VERSION_NUM >= 170000
		o_database_cache_set_default_locale_provider();
#endif
		o_database_cache_set_lc_collate();
	}

	memset(&control, 0, sizeof(control));

	chkp_tbl_arg.postProcessList = NIL;
	chkp_tbl_arg.flags = flags;

	checkpoint_state->dirtyPagesEstimate = get_dirty_pages_count_sum();
	checkpoint_state->dirtyPagesEstimate *= (1.0 + CheckPointCompletionTarget
											 * o_checkpoint_completion_ratio);
	checkpoint_state->pagesWritten = 0;
	checkpoint_state->toastConsistentPtr = InvalidXLogRecPtr;

	old_enable_stopevents = enable_stopevents;

	/*
	 * does not count debug events from o_tables and o_opclass checkpoint
	 */
	enable_stopevents = false;

	checkpoint_xmin = pg_atomic_read_u64(&xid_meta->runXmin);
	pg_atomic_write_u64(&my_proc_info->xmin, checkpoint_xmin);
	for (i = 0; i < NUM_CHECKPOINTABLE_UNDO_LOGS; i++)
	{
		UndoLogType undoType = GetCheckpointableUndoLog(i);
		UndoMeta   *undo_meta = get_undo_meta_by_type(undoType);

		checkpoint_start_loc[i] = pg_atomic_read_u64(&undo_meta->minProcTransactionRetainLocation);

		if (undoType == UndoLogSystem)
		{
			UndoLocation catalogRetainLocation;

			/*
			 * Logical decoding reads old o_table versions out of the system
			 * undo log, and the transaction that wrote them is long gone, so
			 * minProcTransactionRetainLocation says nothing about them.  The
			 * retained range recorded here is what survives a restart: leave
			 * it above what a slot still needs and the walsender PANICs on
			 * the first record it decodes afterwards.
			 */
			catalogRetainLocation = get_current_replication_catalog_retain_undo_location();
			if (UndoLocationIsValid(catalogRetainLocation))
				checkpoint_start_loc[i] = Min(checkpoint_start_loc[i],
											  catalogRetainLocation);
		}

		pg_atomic_write_u64(&my_proc_info->undoRetainLocations[undoType].snapshotRetainUndoLocation,
							checkpoint_start_loc[i]);
	}

	pg_write_barrier();

	/*
	 * Sys trees are checkpointed as a fuzzy per-page image WITHOUT freezing
	 * concurrent DDL (no EXCLUSIVE oTablesMetaLock/oSysTreesLock across the
	 * capture).  Pin the sys-tree replay start BEFORE capturing them: any
	 * sys-tree WAL record already durable at this point is necessarily
	 * already reflected in the page the fuzzy walk will read (a buffer is
	 * modified before its XLogInsert() returns, under the same content lock
	 * the walk's own read takes), and any record from here on falls inside
	 * the forward-replay window below and gets reconciled there.  These are
	 * the same two mechanisms (forward replay from a single snapshot point,
	 * plus the xids file just armed above for anything still in flight) that
	 * already cover the PK/data walk -- no separate clamp to the oldest open
	 * DDL window is needed here either.
	 *
	 * Then wait for every commit stamped at or before sysTreesStartPtr to
	 * finish before snapshotting the in-progress xids.  Because if we miss
	 * the transaction commit WAL records, but the transaction undo stack is
	 * in xids file, we will eventually consider it as aborted (when recovery
	 * is finished or xid horizon has gone).
	 *
	 * There is a window between capturing sysTreesStartPtr and
	 * start_write_xids() meaning we will replay some transactions (or their
	 * parts), but don't have their undo stacks in xids file.  That must be
	 * OK, as effects of those transactions must be already seen in
	 * checkpointed trees.
	 */
	checkpoint_state->sysTreesStartPtr = get_checkpoint_xlog_ptr();
	wait_finish_active_commits(checkpoint_state->sysTreesStartPtr);

	/*
	 * Arm the xids-queue flush BEFORE capturing sys trees, same as it is
	 * already armed before the PK/data walk further down.  apply_undo_stack()
	 * (transam/undo.c) only records a finishing oxid into the xids file when
	 * flushUndoLocations is already true; without arming this early, a
	 * sys-tree-touching oxid that finishes (commit or abort) while the fuzzy
	 * walk below is running would be invisible to both WAL replay (abort
	 * commonly takes the no-WAL fast path) and the xids file, so a page the
	 * walk already wrote out with that oxid's not-yet-final content would
	 * have no reconciliation path left for recovery.
	 */
	LWLockAcquire(&checkpoint_state->oXidQueueLock, LW_EXCLUSIVE);
	before_writing_xids_file(cur_chkp_num);
	start_write_xids(cur_chkp_num);

	/* From here on a failure cannot be retried -- see o_perform_checkpoint() */
	checkpoint_rotation_in_progress = true;

	checkpoint_sys_trees(flags, cur_chkp_num, &chkp_tbl_arg);

#ifdef IS_DEV
	if (debug_checkpoint_error)
		ereport(ERROR,
				(errmsg("orioledb.debug_checkpoint_error is set")));
#endif

	/*
	 * Restore stop events (they were suppressed only for the sys-tree
	 * checkpoint's own debug noise) and expose a park point strictly between
	 * the sysTreesStartPtr and replayStartPtr pins, so tests can land WAL
	 * inside the sys-tree-consistency stage window [sysTreesStartPtr,
	 * replayStartPtr).
	 */
	enable_stopevents = old_enable_stopevents;
	STOPEVENT(STOPEVENT_CHECKPOINT_BEFORE_REPLAY_START, NULL);

	/*
	 * Pin replayStartPtr AFTER the sys-tree image.  This is where
	 * PK/user-data fuzzy replay starts, and also the point at which recovery
	 * declares the sys trees consistent: recovery replays sys-tree records
	 * from sysTreesStartPtr up to here before applying any PK/toast record,
	 * so descriptors are assemblable throughout PK replay.  The PK image is
	 * captured later in the table walk, so it corresponds to >=
	 * replayStartPtr and is replayed forward from here (idempotent).
	 */
	checkpoint_state->replayStartPtr = get_checkpoint_xlog_ptr();

	/*
	 * And wait for every commit stamped at or before it, exactly as
	 * sysTreesStartPtr does above.  A transaction that owns a heap xid is
	 * registered for replay by the joint commit record it writes at
	 * PRE_COMMIT, and replay settles it when the builtin commit record
	 * arrives.  Without this wait the checkpoint can pin replayStartPtr
	 * between the two, and then replay applies the transaction's changes --
	 * they are below the pin, so they come from the page images -- while
	 * never seeing the record that says whose they are.  The oxid stays
	 * COMMITSEQNO_INPROGRESS for the rest of replay and the next record
	 * touching one of its rows spins forever in
	 * o_btree_modify_handle_conflicts().
	 *
	 * commitInProgressXlogLocation is published by flush_local_wal() for the
	 * joint commit and cleared by wal_after_commit(), so waiting on it means
	 * every transaction whose joint commit is at or below the pin has already
	 * finished, and has nothing left to write above it.
	 */
	wait_finish_active_commits(checkpoint_state->replayStartPtr);

	acquire_chkp_lock_drain(&checkpoint_state->oTablesMetaLock);
	o_indices_foreach_oids(checkpoint_tables_callback, &chkp_tbl_arg);

	LWLockRelease(&checkpoint_state->oTablesMetaLock);

	checkpoint_chkp_nums(flags, cur_chkp_num, &chkp_tbl_arg);

	/*
	 * It might happen there is no oIndexRegular secondary indices in the
	 * snapshot (e.g. all secondaries are oIndexUnique / oIndexExclusion), but
	 * we still need to set toastConsistentPtr -- and emit the PendingSkFixup
	 * snapshot before publishing the boundary.
	 */
	if (XLogRecPtrIsInvalid(checkpoint_state->toastConsistentPtr))
	{
		checkpoint_state->toastConsistentPtr = get_checkpoint_xlog_ptr();
		checkpoint_write_pending_sk_fixups();
	}

	finish_write_xids(cur_chkp_num, (flags & CHECKPOINT_IS_SHUTDOWN) ? true : false);

	/*
	 * Wait for the recovery side BEFORE closing the file: the last thing
	 * finish_write_xids() does is ask the startup process and the recovery
	 * workers for their in-progress transactions, and those records belong in
	 * this checkpoint's file.  Closing first leaves a standby's restartpoint
	 * saying that nothing was in progress, while the primary's file for the
	 * same checkpoint lists the very same oxids -- and the records, written
	 * moments later, land past the count nobody reads and are dropped when
	 * the next checkpoint resets the queue.
	 *
	 * Release oXidQueueLock across the wait and take it again for the close.
	 * Holding it raises InterruptHoldoffCount, and a standby checkpointer
	 * that cannot absorb the ProcSignalBarrier dbase_redo() emits deadlocks
	 * against the startup process it is waiting for -- that is why the wait
	 * was moved out from under the lock in the first place (see
	 * wait_recovery_undo_loc_flushed()).  Nothing else takes this lock, so
	 * dropping it here only lets another checkpoint start, which cannot
	 * happen while this one is running.
	 */
	LWLockRelease(&checkpoint_state->oXidQueueLock);
	wait_recovery_undo_loc_flushed(cur_chkp_num,
								   (flags & CHECKPOINT_IS_SHUTDOWN) ? true : false);
	LWLockAcquire(&checkpoint_state->oXidQueueLock, LW_EXCLUSIVE);
	close_xids_file();
	LWLockRelease(&checkpoint_state->oXidQueueLock);

	for (i = 0; i < NUM_CHECKPOINTABLE_UNDO_LOGS; i++)
	{
		UndoLogType undoType = GetCheckpointableUndoLog(i);
		UndoMeta   *undo_meta = get_undo_meta_by_type(undoType);

		checkpoint_end_loc[i] = pg_atomic_read_u64(&undo_meta->lastUsedLocation);
	}
	checkpoint_xmax = pg_atomic_read_u64(&xid_meta->nextXid);

	if (use_mmap)
		msync(mmap_data, device_length, MS_SYNC);

	for (i = 0; i < NUM_CHECKPOINTABLE_UNDO_LOGS; i++)
	{
		UndoLogType undoType = GetCheckpointableUndoLog(i);

		fsync_undo_range(undoType,
						 checkpoint_start_loc[i],
						 checkpoint_end_loc[i],
						 WAIT_EVENT_DATA_FILE_IMMEDIATE_SYNC);

		if (orioledb_s3_mode && checkpoint_end_loc[i] > checkpoint_start_loc[i])
		{
			uint64		undoFileNum;

			for (undoFileNum = checkpoint_start_loc[i] / UNDO_FILE_SIZE;
				 undoFileNum <= (checkpoint_end_loc[i] - 1) / UNDO_FILE_SIZE;
				 undoFileNum++)
			{
				S3TaskLocation location;

				location = s3_schedule_undo_file_write(undoType,
													   undoFileNum);
				maxLocation = Max(maxLocation, location);
			}
		}
	}

	fsync_xidmap_range(checkpoint_xmin,
					   checkpoint_xmax,
					   WAIT_EVENT_DATA_FILE_IMMEDIATE_SYNC);

	if (checkpoint_state->controlIdentifier == 0)
	{
		struct timeval tv;
		uint64		controlIdentifier = 0;

		gettimeofday(&tv, NULL);
		controlIdentifier = ((uint64) tv.tv_sec) << 32;
		controlIdentifier |= ((uint64) tv.tv_usec) << 12;
		controlIdentifier |= getpid() & 0xFFF;

		checkpoint_state->controlIdentifier = controlIdentifier;
	}

	ASAN_UNPOISON_MEMORY_REGION(&control, sizeof(control));

	control.controlIdentifier = checkpoint_state->controlIdentifier;
	control.lastCheckpointNumber = checkpoint_state->lastCheckpointNumber + 1;
	control.lastCSN = pg_atomic_read_u64(&TRANSAM_VARIABLES->nextCommitSeqNo);
	control.lastXid = pg_atomic_read_u64(&xid_meta->nextXid);
	control.sysTreesStartPtr = checkpoint_state->sysTreesStartPtr;
	control.replayStartPtr = checkpoint_state->replayStartPtr;
	control.toastConsistentPtr = checkpoint_state->toastConsistentPtr;
	control.mmapDataLength = pg_atomic_read_u64(&checkpoint_state->mmapDataLength);
	for (i = 0; i < NUM_CHECKPOINTABLE_UNDO_LOGS; i++)
	{
		UndoLogType undoType = GetCheckpointableUndoLog(i);
		UndoMeta   *undo_meta = get_undo_meta_by_type(undoType);
		CheckpointUndoInfo *undo_info = &control.undoInfo[i];

		undo_info->lastUndoLocation = pg_atomic_read_u64(&undo_meta->lastUsedLocation);
		undo_info->checkpointRetainStartLocation = checkpoint_start_loc[i];
		undo_info->checkpointRetainEndLocation = checkpoint_end_loc[i];
	}
	control.checkpointRetainXmin = checkpoint_xmin;
	control.checkpointRetainXmax = checkpoint_xmax;
	control.binaryVersion = PACK_BINARY_VERSION(ORIOLEDB_BINARY_VERSION,
												ORIOLEDB_CHECKPOINT_VERSION);
	control.s3Mode = orioledb_s3_mode;
	control.checksums_enabled = orioledb_checksums_enabled;
	control.controlFileVersion = ORIOLEDB_CHECKPOINT_CONTROL_VERSION;
	control.pgVersion = PG_VERSION_NUM;

	/* The copy first: whoever reads the control file finds its copy too */
	write_checkpoint_control_copy(&control);
	write_checkpoint_control(&control);

	backup_hold = checkpoint_hold_for_backup(control.lastCheckpointNumber);

	/*
	 * Once we've written a new control file, we know that we will start
	 * recovery from a new checkpoint.  Then we can start releasing the
	 * resources.
	 */

	acquire_chkp_lock_drain(&checkpoint_state->oTablesMetaLock);

	/*
	 * This will let processes reuse data pages of previous checkpoint.
	 */
	chkp_inc_changecount_before(checkpoint_state);
	checkpoint_state->lastCheckpointNumber++;
	checkpoint_state->treeType = oIndexInvalid;
	checkpoint_state->datoid = InvalidOid;
	checkpoint_state->reloid = InvalidOid;
	checkpoint_state->relnode = InvalidOid;
	checkpoint_state->tablespace = InvalidOid;
	checkpoint_state->completed = false;
	checkpoint_state->evictBlockTreeType = oIndexInvalid;
	checkpoint_state->evictBlockDatoid = InvalidOid;
	checkpoint_state->evictBlockRelnode = InvalidOid;
	chkp_inc_changecount_after(checkpoint_state);

	/* Every tree has rotated now, so a failure below is retryable again */
	checkpoint_rotation_in_progress = false;

	LWLockRelease(&checkpoint_state->oTablesMetaLock);

	/*
	 * Also release xidmap and undo ranges retained for previous checkpoint.
	 */
	for (i = 0; i < NUM_CHECKPOINTABLE_UNDO_LOGS; i++)
	{
		UndoLogType undoType = GetCheckpointableUndoLog(i);
		UndoMeta   *undo_meta = get_undo_meta_by_type(undoType);

		SpinLockAcquire(&undo_meta->minUndoLocationsMutex);
		/* Keep the undo of the checkpoints pinned for a backup */
		if (backup_hold)
			pg_atomic_write_u64(&undo_meta->backupRetainStartLocation,
								Min(pg_atomic_read_u64(&undo_meta->backupRetainStartLocation),
									pg_atomic_read_u64(&undo_meta->checkpointRetainStartLocation)));
		else
			pg_atomic_write_u64(&undo_meta->backupRetainStartLocation,
								InvalidUndoLocation);
		/* update_min_undo_locations() may read these with no lock */
		pg_write_barrier();
		pg_atomic_write_u64(&undo_meta->checkpointRetainStartLocation,
							checkpoint_start_loc[i]);
		pg_atomic_write_u64(&undo_meta->checkpointRetainEndLocation,
							checkpoint_end_loc[i]);
		SpinLockRelease(&undo_meta->minUndoLocationsMutex);
	}

	SpinLockAcquire(&xid_meta->xminMutex);
	if (backup_hold)
		pg_atomic_write_u64(&xid_meta->backupRetainXmin,
							Min(pg_atomic_read_u64(&xid_meta->backupRetainXmin),
								pg_atomic_read_u64(&xid_meta->checkpointRetainXmin)));
	else
		pg_atomic_write_u64(&xid_meta->backupRetainXmin, InvalidOXid);
	pg_atomic_write_u64(&xid_meta->checkpointRetainXmin, checkpoint_xmin);
	pg_atomic_write_u64(&xid_meta->checkpointRetainXmax, checkpoint_xmax);
	SpinLockRelease(&xid_meta->xminMutex);

	pg_write_barrier();

	for (i = 0; i < NUM_CHECKPOINTABLE_UNDO_LOGS; i++)
	{
		UndoLogType undoType = GetCheckpointableUndoLog(i);

		pg_atomic_write_u64(&my_proc_info->undoRetainLocations[undoType].snapshotRetainUndoLocation, InvalidUndoLocation);
	}

	pg_atomic_write_u64(&my_proc_info->xmin, InvalidOXid);

	/* The backup is over: let the blocks kept for it be reused */
	if (!backup_hold)
	{
		backup_pin = checkpoint_backup_pin();
		pg_atomic_write_u32(&checkpoint_state->backupPinChkpNum,
							CHECKPOINT_NO_BACKUP_PIN);
	}

	if (STOPEVENTS_ENABLED())
		STOPEVENT(STOPEVENT_CHECKPOINT_BEFORE_POST_PROCESS, NULL);

	/*
	 * Now we can free extents for compressed indices
	 */
	if ((!(flags & CHECKPOINT_IS_SHUTDOWN) || remove_old_checkpoint_files) &&
		chkp_tbl_arg.postProcessList != NIL)
	{
		IndexIdItem *item;
		ListCell   *lc;
		OIndexDescr *descr;

		foreach(lc, chkp_tbl_arg.postProcessList)
		{
			item = (IndexIdItem *) lfirst(lc);

			if (item->freeExtents)
			{
				descr = o_fetch_index_descr(item->oids, item->type, true, NULL);
				if (descr == NULL)
				{
					/* table might be deleted */
					continue;
				}

				add_free_extents_from_tmp(&descr->desc,
										  remove_old_checkpoint_files);
				o_tables_rel_unlock_extended(&item->oids, AccessShareLock, true);
			}

			if (backup_hold)
			{
				if (item->cleanupMap)
					defer_map_removal(item, item->lastMapChkpNum, false);
				if (item->freeBufOnMap)
					defer_map_removal(item, item->freeBufMapChkpNum, true);
			}
			else if (item->cleanupMap)
			{
				SeqBufTag	cleanup_tag;

				cleanup_tag.type = 'm';
				cleanup_tag.num = item->lastMapChkpNum;
				cleanup_tag.key.oids = item->oids;
				cleanup_tag.key.oids.spcoid = item->oids.spcoid;
				seq_buf_remove_file(&cleanup_tag);
			}

			if (item->punchHoles)
			{
				BTreeDescr *desc;

				if (IS_SYS_TREE_OIDS(item->oids))
				{
					desc = get_sys_tree(item->oids.reloid);
				}
				else
				{
					OIndexDescr *id;

					id = o_fetch_index_descr(item->oids, item->type, true, NULL);
					if (id == NULL)
					{
						/* table might be deleted */
						continue;
					}
					desc = &id->desc;
				}

				try_to_punch_holes(desc);

				if (!IS_SYS_TREE_OIDS(item->oids))
					o_tables_rel_unlock_extended(&item->oids, AccessShareLock, true);
			}
		}
	}
	list_free_deep(chkp_tbl_arg.postProcessList);

	if (!backup_hold)
	{
		/* Also what was kept for a backup that is over */
		remove_deferred_maps();

		if (remove_old_checkpoint_files)
		{
			uint32		chkp_num;

			for (chkp_num = Min(backup_pin, prev_chkp_num);
				 chkp_num <= prev_chkp_num; chkp_num++)
				unlink_xids_file(chkp_num);
		}
	}

	unlink(ORIOLEDB_DATA_DIR "/rewind");

	CheckPointProgress = o_checkpoint_completion_ratio;

	o_unset_syscache_hooks();

	elog(LOG, "orioledb checkpoint %u complete",
		 checkpoint_state->lastCheckpointNumber);

	if (orioledb_s3_mode)
		s3_perform_backup(flags, maxLocation);

#if PG_VERSION_NUM >= 180000
	if (!IsPostmasterEnvironment)
		o_database_cache_restore_default_locale();
#endif

	MemoryContextResetOnly(chkp_main_context);
	MemoryContextSwitchTo(prev_context);
}

void
o_checkpoint_before_database_copy(void)
{
	RequestCheckpoint(CHECKPOINT_IMMEDIATE | CHECKPOINT_FORCE | CHECKPOINT_WAIT);
}

static void
checkpoint_init_new_seq_bufs(BTreeDescr *descr, int chkpNum)
{
	BTreeMetaPage *meta_page = BTREE_GET_META(descr);
	int			next_chkp_index = (chkpNum + 1) % 2;
	SeqBufTag	next_chkp_tag = {0},
				next_tmp_tag = {0};
	bool		success;

	if (orioledb_s3_mode)
	{
		pg_atomic_write_u64(&meta_page->datafileLength[next_chkp_index], 0);
		return;
	}

	ppool_reserve_pages(descr->ppool, PPOOL_RESERVE_META, 4);

	init_seq_buf_pages(descr, &meta_page->tmpBuf[next_chkp_index]);

	memset(&next_tmp_tag, 0, sizeof(next_tmp_tag));
	next_tmp_tag.key.oids = descr->oids;
	next_tmp_tag.key.oids.spcoid = descr->oids.spcoid;
	next_tmp_tag.num = chkpNum + 1;
	next_tmp_tag.type = 't';

	success = init_seq_buf(&descr->tmpBuf[next_chkp_index],
						   &meta_page->tmpBuf[next_chkp_index],
						   &next_tmp_tag, true, true, 0, NULL);
	if (!success)
		ereport(FATAL,
				(errcode_for_file_access(),
				 errmsg("could not init a new sequence buffer file %s: %m",
						get_seq_buf_filename(&next_tmp_tag))));

	if (descr->storageType == BTreeStorageTemporary)
		return;

	init_seq_buf_pages(descr, &meta_page->nextChkp[next_chkp_index]);

	memset(&next_chkp_tag, 0, sizeof(next_chkp_tag));
	next_chkp_tag.key.oids = descr->oids;
	next_chkp_tag.key.oids.spcoid = descr->oids.spcoid;
	next_chkp_tag.num = chkpNum + 1;
	next_chkp_tag.type = 'm';

	success = init_seq_buf(&descr->nextChkp[next_chkp_index],
						   &meta_page->nextChkp[next_chkp_index],
						   &next_chkp_tag, true, true, sizeof(CheckpointFileHeader), NULL);
	if (!success)
		ereport(FATAL,
				(errcode_for_file_access(),
				 errmsg("could not create a new sequence buffer file %s: %m",
						get_seq_buf_filename(&next_chkp_tag))));
}

/*
 * Make checkpoint of a temporary index.
 *
 * The caller must hold the OrioleDB checkpointer table lock.  On success
 * (true), the lock is still held and the caller must release it.  On
 * failure (false), the lock has already been released by
 * perform_writeback_and_relock() inside checkpoint_btree().
 */
static bool
checkpoint_temporary_tree(int flags, BTreeDescr *descr)
{
	BTreeMetaPage *meta_page;
	uint32		chkp_num = checkpoint_state->lastCheckpointNumber + 1;
	int			cur_chkp_index = chkp_num % 2;
	CheckpointWriteBack writeback;
	uint64		root_downlink;

	Assert(!OCompressIsValid(descr->compress));

	meta_page = BTREE_GET_META(descr);
	meta_page->dirtyFlag1 = false;

	Assert(ORootPageIsValid(descr) && OMetaPageIsValid(descr));

	/* Make checkpoint of the tree itself */
	init_writeback(&writeback, flags, false);
	root_downlink = checkpoint_btree(&descr, checkpoint_state, &writeback);
	if (!DiskDownlinkIsValid(root_downlink))
	{
		/* Lock already released by perform_writeback_and_relock() */
		free_writeback(&writeback);
		return false;
	}

	descr = perform_writeback_and_relock(descr, &writeback,
										 checkpoint_state, NULL, 0);
	free_writeback(&writeback);
	if (!descr)
	{
		/* Lock already released by perform_writeback_and_relock() */
		return false;
	}

	Assert(checkpoint_state->curKeyType == CurKeyGreatest);

	STOPEVENT(STOPEVENT_BEFORE_BLKNO_LOCK, NULL);

	/*
	 * Need a lock to be sure, that nobody is concurrently copying block
	 * number from previous checkpoint to current.  See write_page() for
	 * details.
	 */
	LWLockAcquire(&meta_page->copyBlknoLock, LW_EXCLUSIVE);
	chkp_inc_changecount_before(checkpoint_state);
	checkpoint_state->curKeyType = CurKeyFinished;
	chkp_inc_changecount_after(checkpoint_state);
	LWLockRelease(&meta_page->copyBlknoLock);

	if (!orioledb_s3_mode)
	{
		/* finalizes *.tmp file */
		seq_buf_finalize(&descr->tmpBuf[cur_chkp_index]);
		free_seq_buf_pages(descr, descr->tmpBuf[cur_chkp_index].shared);
	}

	chkp_inc_changecount_before(checkpoint_state);
	checkpoint_state->completed = true;
	chkp_inc_changecount_after(checkpoint_state);

	return true;
}

/*
 * Same as XLogArchiveCheckDone(), but without notifying archiver.
 */
static bool
check_archive_done(const char *xlog)
{
	char		archiveStatusPath[MAXPGPATH];
	struct stat stat_buf;

	/* The file is always deletable if archive_mode is "off". */
	if (!XLogArchivingActive())
		return true;

	/*
	 * During archive recovery, the file is deletable if archive_mode is not
	 * "always".
	 */
	if (!XLogArchivingAlways() &&
		GetRecoveryState() == RECOVERY_STATE_ARCHIVE)
		return true;

	/*
	 * At this point of the logic, note that we are either a primary with
	 * archive_mode set to "on" or "always", or a standby with archive_mode
	 * set to "always".
	 */

	/* First check for .done --- this means archiver is done with it */
	StatusFilePath(archiveStatusPath, xlog, ".done");
	if (stat(archiveStatusPath, &stat_buf) == 0)
		return true;

	return false;
}

static S3TaskLocation
after_checkpoint_sync_wal(void)
{
	DIR		   *xldir;
	struct dirent *xlde;
	S3TaskLocation maxLocation = 0;
	S3TaskLocation location;

	xldir = AllocateDir(XLOGDIR);

	while ((xlde = ReadDir(xldir, XLOGDIR)) != NULL)
	{
		/* Ignore files that are not XLOG segments */
		if (!IsXLogFileName(xlde->d_name))
			continue;

		/* Ignore already archived files */
		if (check_archive_done(xlde->d_name))
			continue;

		location = s3_schedule_wal_file_write(xlde->d_name);
		maxLocation = Max(location, maxLocation);
	}

	FreeDir(xldir);
	return maxLocation;
}

void
o_after_checkpoint_cleanup_hook(XLogRecPtr checkPointRedo, int flags)
{
	S3TaskLocation maxLocation = 0;
	S3TaskLocation location;
	uint32		chkpNum = checkpoint_state->lastCheckpointNumber;

	/*
	 * End of StartupXLOG (flags == 0).  *was_in_recovery was already set by
	 * o_recovery_cleanup when actual WAL replay happened.
	 */
	if (flags == 0)
	{
		/*
		 * After recovery, flush WAL_REC_ROLLBACK markers for in-flight oxids
		 * that recovery_finish() aborted in memory, so streaming standbys can
		 * resolve them too (issue #876).
		 */
		if (*was_in_recovery)
			o_emit_recovery_finish_rollbacks();

		/* checkPointRedo is the end of recovery: a new timeline starts here.  */
		rewind_keys_save(checkPointRedo);

		write_orioledb_version_file();
	}

	if (!(flags & (CHECKPOINT_IS_SHUTDOWN | CHECKPOINT_END_OF_RECOVERY)))
	{
		o_sys_caches_delete_by_lsn(checkPointRedo);
	}

	if (!orioledb_s3_mode)
		return;

	if (GetRecoveryState() != RECOVERY_STATE_DONE)
		return;

	if (XLogInsertAllowed())
	{
		XLogRecPtr	switchpoint;
		XLogSegNo	xlogsegno;
		char		xlogfilename[MAXFNAMELEN];

		/*
		 * Wait till archiver finishes with the checkpoint record.
		 */
		switchpoint = RequestXLogSwitch(false);
		XLByteToPrevSeg(switchpoint, xlogsegno, wal_segment_size);
		XLogFileName(xlogfilename, 1,
					 xlogsegno, wal_segment_size);
		while (!check_archive_done(xlogfilename))
		{
			pg_usleep(100000L);
		}
	}
	else
	{
		location = after_checkpoint_sync_wal();
		maxLocation = Max(maxLocation, location);
	}

	location = s3_schedule_file_write(chkpNum, XLOG_CONTROL_FILE, false);
	maxLocation = Max(maxLocation, location);
	location = s3_schedule_file_write(chkpNum, CONTROL_FILENAME, false);
	maxLocation = Max(maxLocation, location);
	location = s3_schedule_root_file_write(CONTROL_FILENAME, false);
	maxLocation = Max(maxLocation, location);
	s3_queue_wait_for_location(maxLocation);
}


static uint64
append_file_contents(File target, char *source_filename, uint64 offset)
{
	char		buf[ORIOLEDB_BLCKSZ];
	File		source;
	uint64		len = 0;
	uint32		block_len;
	uint64		target_offset = FileSize(target);

	source = PathNameOpenFile(source_filename, O_RDONLY | PG_BINARY);
	if (source < 0)
		ereport(FATAL, (errcode_for_file_access(),
						errmsg("could not open file for finalize checkpoint map %s: %m",
							   source_filename)));

	do
	{
		block_len = OFileRead(source, buf, ORIOLEDB_BLCKSZ, offset, WAIT_EVENT_DATA_FILE_READ);
		if (OFileWrite(target, buf, block_len, target_offset, WAIT_EVENT_DATA_FILE_WRITE) != block_len)
			ereport(FATAL,
					(errcode_for_file_access(),
					 errmsg("could not copy data for finalize checkpoint map %s: %m", source_filename)));
		target_offset += block_len;
		offset += block_len;
		len += block_len;
	}
	while (block_len == ORIOLEDB_BLCKSZ);

	FileClose(source);
	return len;
}

static uint64
finalize_chkp_map(File chkp_file, uint64 len, char *input_filename,
				  uint64 input_offset, uint32 input_num)
{
	SeqBufTag	tmp_tag;

	if (FileSize(chkp_file) != len)
		ereport(FATAL, (errcode_for_file_access(),
						errmsg("could not move to offset " UINT64_FORMAT " for making finalize checkpoint map %s: %m",
							   len, FilePathName(chkp_file))));

	if (input_filename != NULL)
		len += append_file_contents(chkp_file, input_filename, input_offset);

	input_num++;
	while (input_num <= checkpoint_state->lastCheckpointNumber)
	{
		char	   *tmp_filename;

		tmp_tag.key.oids.datoid = checkpoint_state->datoid;
		tmp_tag.key.oids.relnode = checkpoint_state->relnode;
		tmp_tag.key.oids.spcoid = checkpoint_state->tablespace;
		tmp_tag.num = input_num;
		tmp_tag.type = 't';
		if (seq_buf_file_exist(&tmp_tag))
		{
			tmp_filename = get_seq_buf_filename(&tmp_tag);
			len += append_file_contents(chkp_file, tmp_filename, 0);
			pfree(tmp_filename);
		}
		input_num++;
	}

	return len;
}

/*
 * Comparator for sort ascending.
 */
static int
uint32_offsets_cmp(const void *a, const void *b)
{
	uint32		val1 = *(uint32 *) a;
	uint32		val2 = *(uint32 *) b;

	if (val1 != val2)
		return val1 > val2 ? 1 : -1;
	return 0;
}

/*
 * Comparator for FileExtent.len sort descending.
 */
static int
file_extents_len_off_cmp(const void *a, const void *b)
{
	FileExtent *val1 = (FileExtent *) a;
	FileExtent *val2 = (FileExtent *) b;

	if (val1->len != val2->len)
		return val1->len > val2->len ? -1 : 1;
	else if (val1->off != val2->off)
		return val1->off > val2->off ? 1 : -1;

	return 0;
}

/*
 * Comparator for FileExtent.off sort ascending.
 */
static int
file_extents_off_len_cmp(const void *a, const void *b)
{
	FileExtent *val1 = (FileExtent *) a;
	FileExtent *val2 = (FileExtent *) b;

	if (val1->off != val2->off)
		return val1->off > val2->off ? 1 : -1;
	if (val1->len != val2->len)
		return val1->len > val2->len ? 1 : -1;

	return 0;
}

/*
 * Comparator for FileExtent.off sort ascending.
 */
static int
file_extents_writeback_cmp(const void *a, const void *b)
{
	FileExtent *val1 = (FileExtent *) a;
	FileExtent *val2 = (FileExtent *) b;

	if (val1->off != val2->off)
		return val1->off > val2->off ? 1 : -1;

	if (val1->len != val2->len)
	{
		/*
		 * The sort order helps in perform_writeback().
		 */
		return val1->len > val2->len ? -1 : 1;
	}
	return 0;
}

/*
 * Sort lists of free blocks in .map file to optimize disk access.
 */
static void
sort_checkpoint_map_file(BTreeDescr *descr, int cur_chkp_index)
{
	Pointer		free_blocks;
	uint64		free_blocks_size;
	File		file;
	char	   *filename;
	CheckpointFileHeader header = {0};
	bool		ferror = false,
				is_compressed = OCompressIsValid(descr->compress);
	int			read_size;

	filename = get_seq_buf_filename(&descr->nextChkp[cur_chkp_index].tag);
	file = PathNameOpenFile(filename, O_RDWR | PG_BINARY);
	if (file < 0)
	{
		ereport(FATAL, (errcode_for_file_access(),
						errmsg("Could not open checkpoint map file %s: %m",
							   filename)));
	}

	/* reads header and blocks from map file */
	ferror = OFileRead(file, (Pointer) &header,
					   sizeof(header), 0, WAIT_EVENT_DATA_FILE_READ) != sizeof(header);
	if (ferror)
	{
		ereport(FATAL, (errcode_for_file_access(),
						errmsg("Could not read data from checkpoint map file %s: %m",
							   filename)));
	}

	if (is_compressed || use_device)
	{
		free_blocks_size = sizeof(FileExtent) * header.numFreeBlocks;
	}
	else
	{
		free_blocks_size = sizeof(uint32) * header.numFreeBlocks;
	}

	if (free_blocks_size > FileSize(file) - sizeof(header))
		ereport(FATAL, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("Corrupt checkpoint map file %s: "
							   "numFreeBlocks %lu exceeds file size",
							   filename,
							   (unsigned long) header.numFreeBlocks)));

	free_blocks = palloc(free_blocks_size);
	if (free_blocks_size > 0)
	{
		read_size = OFileRead(file, (Pointer) free_blocks,
							  (int) free_blocks_size,
							  sizeof(header), WAIT_EVENT_DATA_FILE_READ);

		if (read_size != (int) free_blocks_size)
		{
			ereport(FATAL, (errcode_for_file_access(),
							errmsg("Could not read data from checkpoint map file %s: %m",
								   filename)));
		}
	}

	/* sorts blocks */
	if (is_compressed || use_device)
		pg_qsort(free_blocks, header.numFreeBlocks, sizeof(FileExtent), file_extents_len_off_cmp);
	else
		pg_qsort(free_blocks, header.numFreeBlocks, sizeof(uint32), uint32_offsets_cmp);

	/* writes sorted blocks to map file. */
	if (OFileWrite(file, (Pointer) free_blocks, free_blocks_size,
				   sizeof(header), WAIT_EVENT_DATA_FILE_WRITE) != free_blocks_size ||
		FileSync(file, WAIT_EVENT_SLRU_SYNC) != 0)
	{
		ereport(FATAL, (errcode_for_file_access(),
						errmsg("Could not write sorted data to checkpoint map file %s: %m",
							   filename)));
	}
	FileClose(file);
	pfree(filename);
	pfree(free_blocks);
}

/*
 * Sort lists of free blocks in .map file to optimize disk access.
 */
static void
sort_checkpoint_tmp_file(BTreeDescr *descr, int cur_chkp_index)
{
	Pointer		free_blocks;
	uint64		free_blocks_size;
	File		file;
	char	   *filename;
	bool		is_compressed = OCompressIsValid(descr->compress);
	int			read_size;

	filename = get_seq_buf_filename(&descr->tmpBuf[cur_chkp_index].tag);
	file = PathNameOpenFile(filename, O_RDWR | PG_BINARY);
	if (file < 0)
	{
		/*
		 * *.tmp file does not exist, nothing to sort
		 */
		return;
	}

	free_blocks_size = FileSize(file);
	free_blocks = palloc(free_blocks_size);

	if (free_blocks_size > 0)
	{
		read_size = OFileRead(file, (Pointer) free_blocks,
							  free_blocks_size, 0, WAIT_EVENT_DATA_FILE_READ);
		if (read_size != free_blocks_size)
		{
			ereport(FATAL, (errcode_for_file_access(),
							errmsg("Could not read data from checkpoint tmp file: %s %d " UINT64_FORMAT ": %m",
								   filename, read_size, free_blocks_size)));
		}
	}

	/* sorts blocks */
	if (is_compressed || use_device)
	{
		pg_qsort(free_blocks, free_blocks_size / sizeof(FileExtent),
				 sizeof(FileExtent), file_extents_len_off_cmp);
	}
	else
	{
		pg_qsort(free_blocks, free_blocks_size / sizeof(uint32),
				 sizeof(uint32), uint32_offsets_cmp);
	}

	/* writes sorted blocks to tmp file */
	if (OFileWrite(file, (Pointer) free_blocks,
				   free_blocks_size, 0, WAIT_EVENT_DATA_FILE_WRITE) != free_blocks_size ||
		FileSync(file, WAIT_EVENT_SLRU_SYNC) != 0)
	{
		ereport(FATAL, (errcode_for_file_access(),
						errmsg("Could not write sorted data to checkpoint tmp file %s: %m",
							   filename)));
	}

	FileClose(file);
	pfree(filename);
	pfree(free_blocks);
}

static inline void
checkpoint_ix_init_state(CheckpointState *state, BTreeDescr *descr)
{
	chkp_inc_changecount_before(checkpoint_state);
	checkpoint_state->treeType = descr->type;
	checkpoint_state->datoid = descr->oids.datoid;
	checkpoint_state->reloid = descr->oids.reloid;
	checkpoint_state->relnode = descr->oids.relnode;
	checkpoint_state->tablespace = descr->oids.spcoid;
	checkpoint_state->completed = false;
	checkpoint_state->curKeyType = CurKeyLeast;
	chkp_inc_changecount_after(checkpoint_state);
}

/*
 * Marks an offset as free for given checkpoint number, throws an error on failure.
 *
 * It adds the offset to *.map and *.tmp files.
 */
void
free_extent_for_checkpoint(BTreeDescr *desc, FileExtent *extent, uint32 chkp_num)
{
	SeqBufDescPrivate *bufs[2] = {&desc->nextChkp[chkp_num % 2], &desc->tmpBuf[chkp_num % 2]};
	int			i;
	bool		success;

	if (orioledb_s3_mode)
	{
		extent->len = InvalidFileExtentLen;
		extent->off = InvalidFileExtentOff;
		return;
	}

	/*
	 * User temporary trees have no shared checkpoint state.  Stash freed
	 * extents on a backend-local list so that subsequent allocations can
	 * recycle them without touching the checkpoint-tagged seq bufs.
	 */
	if (btree_desc_is_local_temp(desc))
	{
		local_free_extents_push(desc, *extent);
		extent->len = InvalidFileExtentLen;
		extent->off = InvalidFileExtentOff;
		return;
	}

	for (i = 0; i < 2; i++)
	{
		/* Don't have *.map files for BTreeStorageTemporary */
		if (i == 0 && desc->storageType == BTreeStorageTemporary)
			continue;

		if (OCompressIsValid(desc->compress) || use_device)
		{
			success = seq_buf_write_file_extent(bufs[i], *extent);
		}
		else
		{
			uint32		offset = extent->off;

			Assert(extent->off < UINT32_MAX);
			success = seq_buf_write_u32(bufs[i], offset);
		}

		if (!success)
		{
			ereport(ERROR, (errcode_for_file_access(),
							errmsg("could not write offset %lu to file %s: %m",
								   (unsigned long) extent->off,
								   get_seq_buf_filename(&bufs[i]->shared->tag))));
		}
	}
	extent->len = InvalidFileExtentLen;
	extent->off = InvalidFileExtentOff;
	pg_atomic_fetch_add_u64(&BTREE_GET_META(desc)->extentsChangeCount, 1);
}

/*
 * Returns true if page with given page number is under in-progress
 * checkpointing.
 */
bool
page_is_under_checkpoint(BTreeDescr *desc, OInMemoryBlkno blkno,
						 bool includingHikeyBlkno)
{
	Page		p = O_GET_IN_MEMORY_PAGE(blkno);
	Oid			datoid,
				relnode;
	int			level = PAGE_GET_LEVEL(p),
				before_changecount,
				after_changecount;
	CurKeyType	cur_key;
	OInMemoryBlkno blkno_on_checkpoint;
	OInMemoryBlkno hikey_blkno_on_checkpoint;
	OIndexType	type;
	bool		result;

	while (true)
	{
		chkp_save_changecount_before(checkpoint_state, before_changecount);
		if (before_changecount & 1)
			continue;

		type = checkpoint_state->treeType;
		datoid = checkpoint_state->datoid;
		relnode = checkpoint_state->relnode;
		blkno_on_checkpoint = checkpoint_state->stack[level].blkno;
		hikey_blkno_on_checkpoint = checkpoint_state->stack[level].hikeyBlkno;
		cur_key = checkpoint_state->curKeyType;

		chkp_save_changecount_after(checkpoint_state, after_changecount);
		if (before_changecount != after_changecount)
			continue;

		if (desc->oids.datoid != datoid ||
			desc->oids.relnode != relnode ||
			desc->type != type)
		{
			/* BTree is not under checkpoint */
			result = false;
		}
		else if (cur_key == CurKeyFinished)
		{
			/* checkpoint already finished */
			result = false;
		}
		else if (blkno_on_checkpoint == blkno ||
				 (includingHikeyBlkno && hikey_blkno_on_checkpoint == blkno))
		{
			/* page is under checkpoint */
			result = true;
		}
		else if (blkno_on_checkpoint == desc->rootInfo.rootPageBlkno && O_PAGE_IS(p, LEFTMOST))
		{
			/* concurrent rootPageBlkno split may happens */
			result = true;
		}
		else
		{
			/* page is not under checkpoint */
			Assert(blkno_on_checkpoint != blkno);
			result = false;
		}

		chkp_save_changecount_after(checkpoint_state, after_changecount);
		if (before_changecount != after_changecount)
			continue;

		return result;
	}
}

/*
 * Announce that the checkpointer holds this tree; see evictBlock* in
 * CheckpointState.
 */
static void
checkpoint_block_tree_eviction(BTreeDescr *desc)
{
	chkp_inc_changecount_before(checkpoint_state);
	checkpoint_state->evictBlockTreeType = desc->type;
	checkpoint_state->evictBlockDatoid = desc->oids.datoid;
	checkpoint_state->evictBlockRelnode = desc->oids.relnode;
	chkp_inc_changecount_after(checkpoint_state);
}

/*
 * May an evictor take this tree apart?  Not while the checkpointer works on
 * it, nor once it has announced that it is about to load it.
 *
 * Trees are told apart without the tablespace, as tree_is_under_checkpoint()
 * does.  Two trees of one database share a relnode only across tablespaces
 * after OID wraparound, and a false match only makes eviction pass a tree
 * over until the checkpointer moves on.
 */
bool
tree_is_held_by_checkpoint(BTreeDescr *desc)
{
	OIndexType	type;
	Oid			datoid,
				relnode;
	int			before_changecount,
				after_changecount;

	if (tree_is_under_checkpoint(desc))
		return true;

	while (true)
	{
		chkp_save_changecount_before(checkpoint_state, before_changecount);
		if (before_changecount & 1)
			continue;

		type = checkpoint_state->evictBlockTreeType;
		datoid = checkpoint_state->evictBlockDatoid;
		relnode = checkpoint_state->evictBlockRelnode;

		chkp_save_changecount_after(checkpoint_state, after_changecount);
		if (before_changecount == after_changecount)
			break;
	}

	return desc->oids.datoid == datoid && desc->oids.relnode == relnode &&
		desc->type == type;
}

/*
 * Returns true if btree is under in-progress checkpointing.
 */
bool
tree_is_under_checkpoint(BTreeDescr *desc)
{
	Oid			datoid,
				relnode;
	int			before_changecount,
				after_changecount;
	OIndexType	type;
	bool		result;

	while (true)
	{
		chkp_save_changecount_before(checkpoint_state, before_changecount);
		if (before_changecount & 1)
			continue;

		type = checkpoint_state->treeType;
		datoid = checkpoint_state->datoid;
		relnode = checkpoint_state->relnode;

		chkp_save_changecount_after(checkpoint_state, after_changecount);
		if (before_changecount != after_changecount)
			continue;

		if (desc->oids.datoid != datoid ||
			desc->oids.relnode != relnode ||
			desc->type != type)
		{
			/* BTree is not under checkpoint */
			result = false;
		}
		else
		{
			result = true;
		}

		chkp_save_changecount_after(checkpoint_state, after_changecount);
		if (before_changecount != after_changecount)
			continue;

		return result;
	}
}

/*
 * Returns -1 if page must be evicted to current in progress checkpoint.
 * Returns 1 if page must be evicted to next checkpoint.
 * Return 0 if page can not be evicted.
 *
 * We can't evict page if its hikey is in range [cur_key, lvl_hikey]:
 *
 * If we evict it to the current checkpoint (last_checkpoint_number + 1),
 * we may lost the page offset on concurrent split case.
 *
 * If we evict it to the next checkpoint (last_checkpoint_number + 2)
 * a page offset will be marked as free for current checkpoint,
 * than if we add downlink with the offset to an autonomous page, and restart
 * we will have the offset both free and busy for the current checkpoint.
 */
static inline int
side_of_checkpoint_bound(BTreeDescr *descr, Page page,
						 OTuple cur_key, CurKeyType cur_key_type,
						 OTuple lvl_hikey, CheckpointBound bound)
{
	int			cmp;
	OTuple		hikey;
	bool		page_is_rightmost = O_PAGE_IS(page, RIGHTMOST);

	Assert(cur_key_type == CurKeyValue || cur_key_type == CurKeyGreatest);

	/* fast checks, helps to exclusive rightmost case */

	if (cur_key_type == CurKeyGreatest)
	{
		/* left bound on rightmost pages */
		if (page_is_rightmost)
			return 0;
		return 1;
	}

	Assert(cur_key_type == CurKeyValue);
	if (page_is_rightmost)
	{
		/* case for rightmost page (no hikey to compare) */
		if (bound == CheckpointBoundRightmost)
			return 0;
		return -1;
	}

	/*
	 * left bound comparison
	 */
	Assert(!page_is_rightmost && cur_key_type == CurKeyValue);
	BTREE_PAGE_GET_HIKEY(hikey, page);
	cmp = o_btree_cmp(descr, &hikey, BTreeKeyNonLeafKey, &cur_key, BTreeKeyNonLeafKey);

	if (cmp == 0)
		return 0;

	if (cmp < 0)
		return 1;

	/* need to check right bound */
	Assert(cmp > 0);
	if (bound == CheckpointBoundNone)
	{
		/* right bound does not exist */
		return -1;
	}

	if (bound == CheckpointBoundRightmost)
	{
		/* right bound to the end of the BTree level */
		return 0;
	}

	/*
	 * right bound comparison
	 */
	Assert(!page_is_rightmost && bound == CheckpointBoundHikey);
	cmp = o_btree_cmp(descr, &hikey, BTreeKeyNonLeafKey, &lvl_hikey, BTreeKeyNonLeafKey);
	if (cmp <= 0)
		return 0;
	return -1;
}

/*
 * Compare tree identifiers in the same order we process them on checkpoint.
 */
static int
chkp_ordering_cmp(OIndexType type1, Oid datoid1, Oid tablespace1, Oid relnode1,
				  OIndexType type2, Oid datoid2, Oid tablespace2, Oid relnode2)
{
	if (datoid1 == SYS_TREES_DATOID && relnode1 == SYS_TREES_CHKP_NUM &&
		!(datoid2 == SYS_TREES_DATOID && relnode2 == SYS_TREES_CHKP_NUM))
		return 1;

	if (datoid2 == SYS_TREES_DATOID && relnode2 == SYS_TREES_CHKP_NUM &&
		!(datoid1 == SYS_TREES_DATOID && relnode1 == SYS_TREES_CHKP_NUM))
		return -1;

	if (datoid1 <= SYS_TREES_DATOID && datoid2 > SYS_TREES_DATOID)
		return -1;

	if (datoid1 > SYS_TREES_DATOID && datoid2 <= SYS_TREES_DATOID)
		return 1;

	if (type1 != type2)
		return type1 < type2 ? -1 : 1;
	if (datoid1 != datoid2)
		return datoid1 < datoid2 ? -1 : 1;

	/*
	 * Tablespace before relnode, matching o_index_chunk_cmp() (the order in
	 * which o_indices_foreach_oids drives the checkpoint): relfilenumber
	 * uniqueness is per-tablespace, so two trees can share (datoid, relnode)
	 * in different tablespaces and must be ordered distinctly, else
	 * get_cur_checkpoint_number() confuses them.
	 */
	if (tablespace1 != tablespace2)
		return tablespace1 < tablespace2 ? -1 : 1;
	if (relnode1 != relnode2)
		return relnode1 < relnode2 ? -1 : 1;

	return 0;
}

/*
 * Determine which checkpoint `blkno` should be written to.
 */
bool
get_checkpoint_number(BTreeDescr *desc, OInMemoryBlkno blkno,
					  uint32 *checkpoint_number, bool *copy_blkno)
{
	CheckpointBound bound;
	CurKeyType	cur_key_type;
	OFixedKey	lvl_hikey,
				cur_key;
	Page		page = O_GET_IN_MEMORY_PAGE(blkno);
	Oid			datoid,
				relnode,
				tablespace;
	int			level = PAGE_GET_LEVEL(page),
				before_changecount,
				after_changecount,
				cmp;
	uint32		last_checkpoint_number;
	OInMemoryBlkno chkp_lvl_blkno,
				chkp_lvl_hikey_blkno;
	OIndexType	type;
	bool		under_checkpoint;

	while (true)
	{
		chkp_save_changecount_before(checkpoint_state, before_changecount);
		if ((before_changecount & 1) != 0)
			continue;

		last_checkpoint_number = checkpoint_state->lastCheckpointNumber;
		type = checkpoint_state->treeType;
		datoid = checkpoint_state->datoid;
		relnode = checkpoint_state->relnode;
		tablespace = checkpoint_state->tablespace;
		chkp_lvl_blkno = checkpoint_state->stack[level].blkno;
		chkp_lvl_hikey_blkno = checkpoint_state->stack[level].hikeyBlkno;
		bound = checkpoint_state->stack[level].bound;
		cur_key_type = checkpoint_state->curKeyType;

		chkp_save_changecount_after(checkpoint_state, after_changecount);
		if (before_changecount != after_changecount)
			continue;

		cmp = chkp_ordering_cmp(desc->type, desc->oids.datoid,
								desc->oids.spcoid, desc->oids.relnode,
								type, datoid, tablespace, relnode);

		if (cmp != 0)
		{
			/* easy case: BTree is not under checkpoint */
			if (cmp < 0)
			{
				/* Already passed checkpoint */
				*checkpoint_number = last_checkpoint_number + 2;
				*copy_blkno = false;
			}
			else
			{
				/* Not yet passed by checkpoint */
				*checkpoint_number = last_checkpoint_number + 1;
				*copy_blkno = false;
			}

			chkp_save_changecount_after(checkpoint_state, after_changecount);
			if (before_changecount != after_changecount)
				continue;

			return true;
		}

		under_checkpoint = (chkp_lvl_blkno == blkno || chkp_lvl_hikey_blkno == blkno);
		if (!under_checkpoint && O_PAGE_IS(page, LEFTMOST))
		{
			/*
			 * Page can be under checkpoint if concurrent rootPageBlkno split
			 * happens.
			 */
			under_checkpoint = chkp_lvl_blkno == desc->rootInfo.rootPageBlkno;
		}

		/*
		 * Can't evict page which is now under checkpoint: checkpoint
		 * algorithm does not allow this.
		 *
		 * That is reason why this check before curKeyType check.
		 */
		if (under_checkpoint)
		{
			chkp_save_changecount_after(checkpoint_state, after_changecount);
			if (before_changecount != after_changecount)
				continue;
			return false;
		}

		/* the checkpointer does not write any page */
		if (cur_key_type == CurKeyLeast || cur_key_type == CurKeyFinished)
		{
			if (cur_key_type == CurKeyLeast)
				*checkpoint_number = last_checkpoint_number + 1;
			else
				*checkpoint_number = last_checkpoint_number + 2;
			*copy_blkno = false;

			chkp_save_changecount_after(checkpoint_state, after_changecount);
			if (before_changecount != after_changecount)
				continue;

			return true;
		}

		if (cur_key_type == CurKeyValue)
			copy_from_fixed_shmem_key(&cur_key, &checkpoint_state->curKeyValue);

		if (bound == CheckpointBoundHikey)
			copy_from_fixed_shmem_key(&lvl_hikey, &checkpoint_state->stack[level].hikey);

		chkp_save_changecount_after(checkpoint_state, after_changecount);
		if (before_changecount != after_changecount)
			continue;

		cmp = side_of_checkpoint_bound(desc, page, cur_key.tuple, cur_key_type,
									   lvl_hikey.tuple, bound);

		chkp_save_changecount_after(checkpoint_state, after_changecount);
		if (before_changecount != after_changecount)
			continue;

		if (cmp > 0)
		{
			*checkpoint_number = last_checkpoint_number + 2;
			*copy_blkno = true;
			return true;
		}
		else if (cmp < 0)
		{
			*checkpoint_number = last_checkpoint_number + 1;
			*copy_blkno = false;
			return true;
		}
		Assert(cmp == 0);
		return false;
	}
}

/*
 * Sets the autonomous level by backend. It should not be called for leafs.
 */
void
backend_set_autonomous_level(CheckpointState *state, uint32 level)
{
	uint32		cur_level = ORIOLEDB_MAX_DEPTH;

	/* no sense in autonomous level for leafs */
	Assert(level != 0);

	/*
	 * setups a new autonomous level if it less than current value of
	 * state->autonomousLevel
	 */
	while (!pg_atomic_compare_exchange_u32(&state->autonomousLevel,
										   &cur_level,
										   level))
	{
		if (cur_level <= level)
			break;
	}
}

/*
 * Make checkpoint of an index (persistent or unlogged).
 *
 * The caller must hold the OrioleDB checkpointer table lock.  On success the
 * lock is still held and the (possibly re-fetched) descriptor is returned; the
 * caller MUST switch to it, because checkpoint_btree() /
 * perform_writeback_and_relock() re-fetch the descriptor after each
 * unlock/relock cycle and the descriptor passed in may have been freed by a
 * concurrent invalidation in the meantime.  On failure NULL is returned and
 * the lock has already been released by perform_writeback_and_relock() inside
 * checkpoint_btree().
 */
static BTreeDescr *
checkpoint_ix(int flags, BTreeDescr *descr)
{
	FileExtentsArray *free_extents = NULL;
	char	   *filename,
			   *finalize_filename;
	BTreeMetaPage *meta_page;
	uint64		map_len = 0,
				offset = 0,
				root_downlink;
	CheckpointFileHeader header = {0};
	File		file = -1;
	SeqBufTag	free_buf_tag;
	bool		is_compressed = OCompressIsValid(descr->compress);
	CheckpointWriteBack writeback;
	off_t		file_length;
	uint32		chkpNum = checkpoint_state->lastCheckpointNumber + 1;
	int			cur_chkp_index = (chkpNum) % 2;

	Assert(ORootPageIsValid(descr) && OMetaPageIsValid(descr));
	meta_page = BTREE_GET_META(descr);
	meta_page->dirtyFlag1 = false;

	/* Make checkpoint of the tree itself */
	init_writeback(&writeback, flags, is_compressed);
	root_downlink = checkpoint_btree(&descr, checkpoint_state, &writeback);
	if (!DiskDownlinkIsValid(root_downlink))
	{
		/* Lock already released by perform_writeback_and_relock() */
		free_writeback(&writeback);
		return NULL;
	}
	descr = perform_writeback_and_relock(descr, &writeback,
										 checkpoint_state, NULL, 0);
	free_writeback(&writeback);
	if (!descr)
	{
		/* Lock already released by perform_writeback_and_relock() */
		return NULL;
	}

	/*
	 * perform_writeback_and_relock() unlocks the tree and re-fetches the
	 * descriptor, so `descr` may be a different object than the one we
	 * derived meta_page from.  A tree under checkpoint is supposed to be
	 * protected from eviction, so the meta page must be the same one -- but
	 * everything below still uses the meta_page captured before the unlock:
	 * the copyBlknoLock that serialises us against the concurrent
	 * get_free_disk_extent_copy_blkno() writers appending into
	 * nextChkp[cur_chkp_index] (btree/io.c), and the datafileLength /
	 * leafPagesNum / ctid / bridge_ctid values written into the map file
	 * header.  If it ever diverged we would silently take the wrong lock and
	 * persist another meta page's numbers, so assert the invariant instead of
	 * trusting it.
	 */
	Assert(meta_page == BTREE_GET_META(descr));

	Assert(checkpoint_state->curKeyType == CurKeyGreatest);
	Assert(DiskDownlinkIsValid(root_downlink));

	if (!use_device)
	{
		int			index = orioledb_s3_mode ? (chkpNum % 2) : 0;

		if (is_compressed)
			file_length = pg_atomic_read_u64(&meta_page->datafileLength[index]) * ORIOLEDB_COMP_BLCKSZ;
		else
			file_length = pg_atomic_read_u64(&meta_page->datafileLength[index]) * ORIOLEDB_BLCKSZ;
		btree_smgr_sync(descr, chkpNum, file_length);

		if (orioledb_s3_mode)
		{
			S3TaskLocation location = BTREE_GET_META(descr)->partsInfo[chkpNum % 2].writeMaxLocation;

			maxLocation = Max(maxLocation, location);
		}
	}

	if (is_compressed)
	{
		free_extents = file_extents_array_init();
		foreach_free_extent(descr, foreach_extent_append, (void *) free_extents);
	}

	STOPEVENT(STOPEVENT_BEFORE_BLKNO_LOCK, NULL);

	/*
	 * Need a lock to be sure, that nobody is concurrently copying block
	 * number from previous checkpoint to current.  See write_page() for
	 * details.
	 */
	LWLockAcquire(&meta_page->copyBlknoLock, LW_EXCLUSIVE);

	chkp_inc_changecount_before(checkpoint_state);
	checkpoint_state->curKeyType = CurKeyFinished;
	chkp_inc_changecount_after(checkpoint_state);

	/* Make header for the map file... */
	header.rootDownlink = root_downlink;
	if (orioledb_s3_mode)
		header.datafileLength = pg_atomic_read_u64(&meta_page->datafileLength[chkpNum % 2]);
	else
		header.datafileLength = pg_atomic_read_u64(&meta_page->datafileLength[0]);
	header.leafPagesNum = pg_atomic_read_u32(&meta_page->leafPagesNum);
	header.ctid = pg_atomic_read_u64(&meta_page->ctid);
	header.bridgeCtid = pg_atomic_read_u64(&meta_page->bridge_ctid);

	if (!orioledb_s3_mode && !is_compressed)
	{
		offset = seq_buf_get_offset(&descr->freeBuf);
		free_buf_tag = descr->freeBuf.shared->tag;
	}
	LWLockRelease(&meta_page->copyBlknoLock);

	if (!orioledb_s3_mode)
	{
		/* finalizes *.tmp file */
		seq_buf_finalize(&descr->tmpBuf[cur_chkp_index]);
		free_seq_buf_pages(descr, descr->tmpBuf[cur_chkp_index].shared);

		/* finalizes *.map file */
		map_len = seq_buf_finalize(&descr->nextChkp[cur_chkp_index]);
		Assert(map_len >= sizeof(CheckpointFileHeader));
		free_seq_buf_pages(descr, descr->nextChkp[cur_chkp_index].shared);
		filename = get_seq_buf_filename(&descr->nextChkp[cur_chkp_index].tag);
		file = PathNameOpenFile(filename, O_RDWR | PG_BINARY);
	}
	else
	{
		SeqBufTag	next_chkp_tag;

		memset(&next_chkp_tag, 0, sizeof(next_chkp_tag));
		next_chkp_tag.key.oids = descr->oids;
		next_chkp_tag.key.oids.spcoid = descr->oids.spcoid;
		next_chkp_tag.num = chkpNum;
		next_chkp_tag.type = 'm';

		filename = get_seq_buf_filename(&next_chkp_tag);
		file = PathNameOpenFile(filename, O_CREAT | O_RDWR | PG_BINARY);
	}
	if (file < 0)
	{
		ereport(FATAL,
				(errcode_for_file_access(),
				 errmsg("could not open checkpoint file %s: %m", filename)));
	}

	if (is_compressed && free_extents->size != 0 && !orioledb_s3_mode)
	{
		/*
		 * We need to combine a *.map file content and the free_extents array
		 * and remove all intersections
		 */
		FileExtent *map_extents = NULL;
		off_t		map_extents_size,
					write_offset = sizeof(CheckpointFileHeader);

		Assert(free_extents != NULL);

		Assert(map_len >= sizeof(CheckpointFileHeader));
		map_extents_size = (map_len - sizeof(CheckpointFileHeader))
			/ sizeof(FileExtent);
		if (map_extents_size > 0)
		{
			/* read and sort *.map file data */
			off_t		map_extents_bytes;

			map_extents_bytes = sizeof(FileExtent) * map_extents_size;

			map_extents = (FileExtent *) palloc(map_extents_bytes);
			if (OFileRead(file, (char *) map_extents, map_extents_bytes,
						  sizeof(CheckpointFileHeader),
						  WAIT_EVENT_DATA_FILE_READ) != map_extents_bytes)
			{
				ereport(FATAL, (errcode_for_file_access(),
								errmsg("could not read extents from file %s: %m",
									   filename)));
			}

			/* sort it */
			pg_qsort(map_extents, map_extents_size,
					 sizeof(FileExtent), file_extents_off_len_cmp);

			/* and truncate the file because it may be less than original */
			if (FileTruncate(file, sizeof(CheckpointFileHeader),
							 WAIT_EVENT_DATA_FILE_TRUNCATE) < 0)
			{
				ereport(FATAL, (errcode_for_file_access(),
								errmsg("could not truncate file %s: %m",
									   filename)));
			}
		}

		Assert(free_extents->size != 0);	/* checked above */
		if (map_extents_size == 0)
		{
			/* easy case - just write sorted file extents */
			int			write_bytes = free_extents->size * sizeof(FileExtent);

			if (OFileWrite(file, (char *) free_extents->extents,
						   write_bytes, write_offset, WAIT_EVENT_SLRU_WRITE) != write_bytes)
			{
				ereport(FATAL, (errcode_for_file_access(),
								errmsg("could not write extents to file %s: %m",
									   filename)));
			}
			header.numFreeBlocks = free_extents->size;
		}
		else
		{
			/* create a new combined *.map file */
			FileExtent *cur = NULL;
			char		write_buf[ORIOLEDB_BLCKSZ];
			int			f_i = 0,
						m_i = 0,
						write_buf_len = 0;

			header.numFreeBlocks = 0;
			while (f_i < free_extents->size || m_i < map_extents_size)
			{
				if (f_i == free_extents->size)
				{
					cur = &map_extents[m_i++];
				}
				else if (m_i == map_extents_size)
				{
					cur = &free_extents->extents[f_i++];
				}
				else if (map_extents[m_i].off < free_extents->extents[f_i].off)
				{
					cur = &map_extents[m_i++];
				}
				else
				{
					cur = &free_extents->extents[f_i++];
					while (m_i < map_extents_size
						   && map_extents[m_i].off < cur->off + cur->len)
					{
						/* skip intersection */
						m_i++;
					}
				}

				if (write_buf_len + sizeof(FileExtent) > ORIOLEDB_BLCKSZ)
				{
					/* flush the buffer */
					if (OFileWrite(file, write_buf, write_buf_len, write_offset,
								   WAIT_EVENT_SLRU_WRITE) != write_buf_len)
					{
						ereport(FATAL, (errcode_for_file_access(),
										errmsg("could not write extents to file %s: %m",
											   filename)));
					}
					write_offset += write_buf_len;
					write_buf_len = 0;
				}

				memcpy(write_buf + write_buf_len, cur, sizeof(FileExtent));
				write_buf_len += sizeof(FileExtent);
				header.numFreeBlocks++;
			}

			if (write_buf_len > 0)
			{
				if (OFileWrite(file, write_buf, write_buf_len, write_offset,
							   WAIT_EVENT_SLRU_WRITE) != write_buf_len)
				{
					ereport(FATAL, (errcode_for_file_access(),
									errmsg("could not write extents to file %s: %m",
										   filename)));
				}
			}
		}

		/* free allocated bytes */
		if (map_extents_size > 0)
			pfree(map_extents);
		file_extents_array_free(free_extents);
	}
	else if (!is_compressed && !orioledb_s3_mode)
	{
		Assert(!is_compressed);
		finalize_filename = seq_buf_file_exist(&free_buf_tag)
			? get_seq_buf_filename(&free_buf_tag)
			: NULL;
		map_len = finalize_chkp_map(file, map_len, finalize_filename, offset,
									free_buf_tag.num);
		if (finalize_filename)
			pfree(finalize_filename);
		Assert(map_len >= sizeof(CheckpointFileHeader));
		header.numFreeBlocks = (map_len - sizeof(CheckpointFileHeader)) / (use_device ? sizeof(FileExtent) : sizeof(uint32));
	}
	else if (orioledb_s3_mode)
	{
		header.numFreeBlocks = 0;
	}
	else
	{
		/* nothing to do */
		Assert(is_compressed && free_extents->size == 0);
		Assert(map_len >= sizeof(CheckpointFileHeader));
		header.numFreeBlocks = (map_len - sizeof(CheckpointFileHeader)) / sizeof(FileExtent);
	}

	Assert(!DiskDownlinkIsValid(header.rootDownlink) ||
		   FileExtentLenIsValid(DOWNLINK_GET_DISK_LEN(header.rootDownlink)));

	elog(DEBUG1, "checkpoint_map_write_header: (%u, %u) chkp=%u "
		 "rootDownlink=%lu datafileLength=%lu numFreeBlocks=%lu "
		 "leafPagesNum=%u",
		 descr->oids.datoid, descr->oids.relnode, chkpNum,
		 (unsigned long) header.rootDownlink,
		 (unsigned long) header.datafileLength,
		 (unsigned long) header.numFreeBlocks,
		 header.leafPagesNum);

	if (OFileWrite(file, (Pointer) &header, sizeof(header), 0,
				   WAIT_EVENT_SLRU_WRITE) != sizeof(header) ||
		FileSync(file, WAIT_EVENT_SLRU_SYNC) != 0)
	{
		ereport(FATAL, (errcode_for_file_access(),
						errmsg("could not write checkpoint header to file %s: %m", filename)));
	}

	FileClose(file);
	pfree(filename);

	if (orioledb_s3_mode)
	{
		OIndexKey	key = {.oids = descr->oids};
		S3TaskLocation location;

		location = s3_schedule_file_part_write(chkpNum, key, -1, -1);
		maxLocation = Max(maxLocation, location);
	}

	chkp_inc_changecount_before(checkpoint_state);
	checkpoint_state->completed = true;
	BTREE_GET_META(descr)->dirtyFlag2 = false;
	chkp_inc_changecount_after(checkpoint_state);

	if (!IS_SYS_TREE_OIDS(descr->oids))
		o_update_latest_chkp_num(descr->oids.datoid,
								 descr->oids.relnode,
								 descr->oids.spcoid,
								 chkpNum);
	return descr;
}


/*
 * Checkpointer walk over particular B-tree. Returns rootPageBlkno page offset.
 */
static uint64
checkpoint_btree(BTreeDescr **descrPtr, CheckpointState *state,
				 CheckpointWriteBack *writeback)
{
	uint64		root_downlink;
	MemoryContext tmp_context,
				prev_context;

	tmp_context = AllocSetContextCreate(CurrentMemoryContext,
										"checkpoint temporary context",
										ALLOCSET_DEFAULT_SIZES);
	prev_context = MemoryContextSwitchTo(tmp_context);

	skip_ucm = true;
	/* Walk the tree recursively starting from rootPageBlkno */
	root_downlink = checkpoint_btree_loop(descrPtr,
										  state,
										  writeback,
										  tmp_context);
	skip_ucm = false;

	checkpoint_reset_stack(state);

	MemoryContextSwitchTo(prev_context);
	MemoryContextDelete(tmp_context);

	return root_downlink;
}

/*
 * Resets autonomous level to default value and returns previous value.
 */
static inline uint32
checkpointer_reset_autonomous_level(CheckpointState *state)
{
	uint32		cur_level = ORIOLEDB_MAX_DEPTH;

	/*
	 * CAS read of current autonomous level and setup it to default value
	 */
	while (!pg_atomic_compare_exchange_u32(&state->autonomousLevel,
										   &cur_level,
										   ORIOLEDB_MAX_DEPTH));
	return cur_level;
}

/*
 * Setups autonomous flag for stack items from state->autonomousLevel.
 *
 * Should be used only under lock_page() for avoid concurrent issues in
 * min_level == autonomous_level case.
 *
 * min_level used only for assertion.
 */
static inline void
checkpointer_update_autonomous(BTreeDescr *desc, CheckpointState *state)
{
	int			i,
				cur_chkp_num = state->lastCheckpointNumber + 1,
				autonomous_level;

	autonomous_level = checkpointer_reset_autonomous_level(state);
	if (autonomous_level == ORIOLEDB_MAX_DEPTH)
	{
		/*
		 * autonomous level is default value, no need to setup autonomous
		 * flags
		 */
		return;
	}

	if (state->curKeyType == CurKeyLeast)
	{
		/*
		 * we do not make any leaf write, no sense yet.
		 */
		return;
	}

	Assert(autonomous_level > 0);
	Assert(OInMemoryBlknoIsValid(state->stack[autonomous_level].blkno));

	/* go upwards for the stack and setup autonomous flag if needed */
	for (i = autonomous_level; OInMemoryBlknoIsValid(state->stack[i].blkno); i++)
	{
		OrioleDBPageDesc *page_desc;
		BTreePageHeader *header;

		if (!state->stack[i].autonomous)
		{
			state->stack[i].autonomous = true;
			state->stack[i].autonomousLeftmost = state->stack[i].leftmost;

			page_desc = O_GET_IN_MEMORY_PAGEDESC(state->stack[i].blkno);
			header = (BTreePageHeader *) O_GET_IN_MEMORY_PAGE(state->stack[i].blkno);

			header->o_header.checkpointNum = 0;
			if (FileExtentIsValid(page_desc->fileExtent))
			{
				/* the offset will not be used in current checkpoint */
				free_extent_for_checkpoint(desc, &page_desc->fileExtent, cur_chkp_num);
				MARK_DIRTY(desc, state->stack[i].blkno);
			}
		}
	}

	/* stack last item must be the rootPageBlkno page */
	Assert(state->stack[i - 1].blkno == desc->rootInfo.rootPageBlkno);
}

/*
 * Locks page, updates autonomous flags and stack after rootPageBlkno split.
 */
static void
checkpoint_lock_page(BTreeDescr *descr, CheckpointState *state,
					 OInMemoryBlkno *blkno, uint32 page_change_count, int level)
{
	Page		page,
				img;
	int			l,
				page_level;
	OInMemoryBlkno next_blkno;
	bool		autonomous;

	lock_page(*blkno);
	page = O_GET_IN_MEMORY_PAGE(*blkno);
	page_level = PAGE_GET_LEVEL(page);
	if (page_level == level)
	{
		checkpointer_update_autonomous(descr, state);
		return;
	}

	if (*blkno != descr->rootInfo.rootPageBlkno)
	{
		Assert(page_change_count != InvalidOPageChangeCount);
		Assert(page_change_count != O_PAGE_GET_CHANGE_COUNT(page));
		return;
	}

	/*
	 * only rootPageBlkno page split increases page level (and only for
	 * rootPageBlkno page)
	 */
	Assert(page_level > level && *blkno == descr->rootInfo.rootPageBlkno);

	/*
	 * Concurrent rootPageBlkno spit happens. We need to fill stack from a new
	 * rootPageBlkno level (page_level) to old rootPageBlkno level (level).
	 */

	/* we need to setup autonomous flag the same to old rootPageBlkno level */
	autonomous = state->stack[level].autonomous;

	chkp_inc_changecount_before(state);
	for (l = page_level; l > level; l--)
	{
		BTreePageItemLocator pageLoc,
					imageLoc;
		LocationIndex itemsize;
		BTreeNonLeafTuphdr *tuphdr;
		uint64		downlink;

		BTREE_PAGE_LOCATOR_FIRST(page, &pageLoc);
		itemsize = BTREE_PAGE_GET_ITEM_SIZE(page, &pageLoc);

		Assert(l > 0);
		Assert(!OInMemoryBlknoIsValid(state->stack[l].blkno));

		state->stack[l].autonomous = autonomous;
		if (!autonomous && !O_PAGE_IS(page, RIGHTMOST))
		{
			/* we did not forget about merge */
			copy_fixed_shmem_hikey(descr, &state->stack[l].hikey, page);
			state->stack[l].bound = CheckpointBoundHikey;
		}

		state->stack[l].blkno = *blkno;
		state->stack[l].hikeyBlkno = *blkno;
		state->stack[l].offset = BTREE_PAGE_LOCATOR_GET_OFFSET(page, &pageLoc) + 1;
		state->stack[l].nextkeyType = NextKeyNone;
		state->stack[l].leftmost = true;
		state->stack[l].autonomousLeftmost = true;
		chkp_inc_changecount_after(state);

		img = state->stack[l].image;
		memset(img, 0, ORIOLEDB_BLCKSZ);
		init_page_first_chunk(descr, img, 0);
		BTREE_PAGE_LOCATOR_FIRST(img, &imageLoc);
		page_locator_insert_item(img, &imageLoc, itemsize);
		memcpy(BTREE_PAGE_LOCATOR_GET_ITEM(img, &imageLoc),
			   BTREE_PAGE_LOCATOR_GET_ITEM(page, &pageLoc),
			   itemsize);
		BTREE_PAGE_SET_ITEM_FLAGS(img, &imageLoc, BTREE_PAGE_GET_ITEM_FLAGS(page, &pageLoc));

		tuphdr = (BTreeNonLeafTuphdr *) BTREE_PAGE_LOCATOR_GET_ITEM(page, &pageLoc);
		downlink = tuphdr->downlink;

		/* Page under checkpoint shouldn't be evicted... */
		Assert(DOWNLINK_IS_IN_MEMORY(downlink));

		next_blkno = DOWNLINK_GET_IN_MEMORY_BLKNO(downlink);
		unlock_page(*blkno);

		*blkno = next_blkno;
		lock_page(*blkno);
		page = O_GET_IN_MEMORY_PAGE(*blkno);
		chkp_inc_changecount_before(state);
	}

	Assert(l == level);
	Assert(!O_PAGE_IS(page, RIGHTMOST));	/* can not be merged */

	state->stack[level].blkno = *blkno;
	state->stack[level].hikeyBlkno = *blkno;

	checkpointer_update_autonomous(descr, state);
	if (!state->stack[level].autonomous)
	{
		copy_fixed_shmem_hikey(descr, &state->stack[level].hikey, page);
		state->stack[level].bound = CheckpointBoundHikey;
	}
	else if (!autonomous)
	{
		/*
		 * autonomous state of the level updated while we traverse down,
		 * update parents state
		 */
		Assert(state->stack[level].bound == CheckpointBoundRightmost);
		for (l = page_level; l > level; l--)
		{
			state->stack[l].autonomous = true;
			state->stack[l].bound = CheckpointBoundRightmost;
		}
	}
	chkp_inc_changecount_after(state);

}

static void
checkpoint_reserve_undo(UndoLogType undoType, bool release)
{
	UndoLogType pageUndoType = GET_PAGE_LEVEL_UNDO_TYPE(undoType);

	if (undoType == UndoLogNone)
		return;

	if (undoType == pageUndoType)
	{
		if (release)
		{
			release_undo_size(undoType);
			free_retained_undo_location(undoType);
		}
		reserve_undo_size(undoType, 2 * O_MERGE_UNDO_IMAGE_SIZE);
	}
	else
	{

		if (release)
		{
			release_undo_size(undoType);
			free_retained_undo_location(undoType);
			release_undo_size(pageUndoType);
			free_retained_undo_location(pageUndoType);
		}
		reserve_undo_size(pageUndoType, 2 * O_MERGE_UNDO_IMAGE_SIZE);
		reserve_undo_size(undoType, 2 * O_UPDATE_MAX_UNDO_SIZE);
	}
}

static bool
checkpoint_try_merge_page(BTreeDescr *descr, CheckpointState *state,
						  OInMemoryBlkno blkno, int level)
{
	OInMemoryBlkno parentBlkno = state->stack[level + 1].blkno,
				rightBlkno;
	Page		parentPage = O_GET_IN_MEMORY_PAGE(parentBlkno),
				rightPage,
				page = O_GET_IN_MEMORY_PAGE(blkno);
	BTreePageItemLocator loc;
	BTreeNonLeafTuphdr *tuphdr = NULL;
	OrioleDBPageDesc *rpage_desc = NULL;
	OTuple		key PG_USED_FOR_ASSERTS_ONLY;
	bool		mergeParent = false;

	if (RightLinkIsValid(BTREE_PAGE_GET_RIGHTLINK(page)))
		return false;

	if (state->stack[level].hikeyBlkno == blkno)
		return false;

	if (!try_lock_page(parentBlkno))
		return false;

	if (state->stack[level + 1].offset < 1 ||
		state->stack[level + 1].offset >= BTREE_PAGE_ITEMS_COUNT(parentPage))
	{
		unlock_page(parentBlkno);
		return false;
	}

	BTREE_PAGE_OFFSET_GET_LOCATOR(parentPage, state->stack[level + 1].offset - 1, &loc);
	Assert(BTREE_PAGE_LOCATOR_IS_VALID(parentPage, &loc));
	BTREE_PAGE_READ_INTERNAL_ITEM(tuphdr, key, parentPage, &loc);
	Assert(!O_TUPLE_IS_NULL(key));

	if (!DOWNLINK_IS_IN_MEMORY(tuphdr->downlink) ||
		DOWNLINK_GET_IN_MEMORY_BLKNO(tuphdr->downlink) != blkno)
	{
		unlock_page(parentBlkno);
		return false;
	}

	BTREE_PAGE_LOCATOR_NEXT(parentPage, &loc);
	Assert(BTREE_PAGE_LOCATOR_IS_VALID(parentPage, &loc));
	BTREE_PAGE_READ_INTERNAL_ITEM(tuphdr, key, parentPage, &loc);
	Assert(!O_TUPLE_IS_NULL(key));

	if (!DOWNLINK_IS_IN_MEMORY(tuphdr->downlink))
	{
		unlock_page(parentBlkno);
		return false;
	}

	rightBlkno = DOWNLINK_GET_IN_MEMORY_BLKNO(tuphdr->downlink);

	if (!try_lock_page(rightBlkno))
	{
		unlock_page(parentBlkno);
		return false;
	}

	rightPage = O_GET_IN_MEMORY_PAGE(rightBlkno);
	rpage_desc = O_GET_IN_MEMORY_PAGEDESC(rightBlkno);

	/*
	 * Check there is no IO in progress for the right page.
	 */
	if (rpage_desc->ionum >= 0)
	{
		unlock_page(parentBlkno);
		unlock_page(rightBlkno);
		return false;
	}

	if (RightLinkIsValid(BTREE_PAGE_GET_RIGHTLINK(rightPage)))
	{
		unlock_page(parentBlkno);
		unlock_page(rightBlkno);
		return false;
	}

	if (btree_try_merge_pages(descr, parentBlkno, NULL, &mergeParent,
							  blkno, &loc, rightBlkno, true))
	{
		checkpoint_reserve_undo(descr->undoType, true);
		return true;
	}
	else
	{
		unlock_page(parentBlkno);
		unlock_page(rightBlkno);
		return false;
	}
}

/*
 * Locks a given page for safely processing by the checkpointer.
 */
static void
checkpoint_fix_split_and_lock_page(BTreeDescr *descr, CheckpointState *state,
								   OInMemoryBlkno *blkno, uint32 page_change_count, int level)
{
	OInMemoryBlkno old_blkno;

	checkpoint_reserve_undo(descr->undoType, false);

	while (true)
	{
		bool		relocked = false;

		old_blkno = *blkno;

		checkpoint_lock_page(descr, state, blkno, page_change_count, level);

		if (old_blkno == *blkno && page_change_count != InvalidOPageChangeCount &&
			O_GET_IN_MEMORY_PAGE_CHANGE_COUNT(*blkno) != page_change_count)
			break;

		Assert(level >= 0 && level < ORIOLEDB_MAX_DEPTH);

		if (o_btree_split_is_incomplete(*blkno,
										page_change_count,
										&relocked))
		{
			o_btree_split_fix_and_unlock(descr, *blkno);
			checkpoint_reserve_undo(descr->undoType, false);
		}
		/* cppcheck-suppress arrayIndexOutOfBoundsCond */
		else if (!(level > 0 && *blkno == state->stack[level].hikeyBlkno) &&
				 is_page_too_sparse(descr, O_GET_IN_MEMORY_PAGE(*blkno)))
		{
			/*
			 * Try merge page to the right.  Skip merge for autonomous pages,
			 * because we could miss the expected hikey then.
			 */

			if (!checkpoint_try_merge_page(descr, state, *blkno, level))
				break;
		}
		else if (relocked)
			unlock_page(*blkno);
		else
			break;
	}

	if (descr->undoType != UndoLogNone)
	{
		UndoLogType pageUndoType = GET_PAGE_LEVEL_UNDO_TYPE(descr->undoType);

		release_undo_size(descr->undoType);
		free_retained_undo_location(descr->undoType);
		if (pageUndoType != descr->undoType)
		{
			release_undo_size(pageUndoType);
			free_retained_undo_location(pageUndoType);
		}
	}
}

static void
next_key_to_jsonb(JsonbParseState **state, BTreeDescr *descr,
				  NextKeyType keyType, OTuple keyValue)
{
	pushJsonbValue(state, WJB_BEGIN_OBJECT, NULL);
	if (keyType == NextKeyGreatest)
		jsonb_push_string_key(state, "type", "greatest");
	else if (keyType == NextKeyNone)
		jsonb_push_string_key(state, "type", "none");
	else if (keyType == NextKeyValue)
	{
		jsonb_push_string_key(state, "type", "value");
		jsonb_push_key(state, "value");
		o_btree_key_to_jsonb(descr, keyValue, state);
	}
	pushJsonbValue(state, WJB_END_OBJECT, NULL);
}

static Jsonb *
prepare_checkpoint_step_params(BTreeDescr *descr,
							   CheckpointState *chkpState,
							   WalkMessage *message,
							   int level)
{
	JsonbParseState *state = NULL;
	Jsonb	   *res;

	MemoryContext mctx = MemoryContextSwitchTo(stopevents_cxt);

	pushJsonbValue(&state, WJB_BEGIN_OBJECT, NULL);
	btree_desc_stopevent_params_internal(descr, &state);
	jsonb_push_int8_key(&state, "level", level);
	if (!message)
	{
		jsonb_push_string_key(&state, "action", "none");
	}
	else if (message->action == WalkDownwards)
	{
		jsonb_push_string_key(&state, "action", "walkDownwards");
		jsonb_push_int8_key(&state, "blkno", message->content.downwards.blkno);
		jsonb_push_int8_key(&state, "pageChangeCount", message->content.downwards.pageChangeCount);
		if (!O_TUPLE_IS_NULL(message->content.downwards.lokey.tuple))
		{
			jsonb_push_key(&state, "lokey");
			o_btree_key_to_jsonb(descr, message->content.downwards.lokey.tuple, &state);
		}
		else
		{
			jsonb_push_null_key(&state, "lokey");
		}
	}
	else if (message->action == WalkUpwards)
	{
		jsonb_push_string_key(&state, "action", "walkUpwards");
		jsonb_push_bool_key(&state, "parentDirty", message->content.upwards.parentDirty);
		jsonb_push_bool_key(&state, "saveTuple", message->content.upwards.saveTuple);
		jsonb_push_key(&state, "downlink");
		pushJsonbValue(&state, WJB_BEGIN_OBJECT, NULL);
		jsonb_push_int8_key(&state, "offset", DOWNLINK_GET_DISK_OFF(message->content.upwards.diskDownlink));
		jsonb_push_int8_key(&state, "length", DOWNLINK_GET_DISK_LEN(message->content.upwards.diskDownlink));
		pushJsonbValue(&state, WJB_END_OBJECT, NULL);
		if (message->content.upwards.saveTuple || DiskDownlinkIsValid(message->content.upwards.diskDownlink))
		{
			jsonb_push_key(&state, "nextKey");
			next_key_to_jsonb(&state, descr, message->content.upwards.nextkeyType,
							  message->content.upwards.nextkey.tuple);
		}
	}
	else if (message->action == WalkContinue)
	{
		CheckpointPageInfo *pageInfo = &chkpState->stack[level];

		jsonb_push_string_key(&state, "action", "walkContinue");
		jsonb_push_bool_key(&state, "autonomous", pageInfo->autonomous);
		jsonb_push_bool_key(&state, "leftmost", pageInfo->leftmost);
		jsonb_push_int8_key(&state, "blkno", pageInfo->blkno);
		jsonb_push_int8_key(&state, "offset", pageInfo->offset);
		jsonb_push_key(&state, "nextKey");
		next_key_to_jsonb(&state, descr, pageInfo->nextkeyType,
						  fixed_shmem_key_get_tuple(&pageInfo->nextkey));
	}

	res = JsonbValueToJsonb(pushJsonbValue(&state, WJB_END_OBJECT, NULL));
	MemoryContextSwitchTo(mctx);

	return res;
}

static Jsonb *
prepare_checkpoint_table_start_params(ORelOids tableOids, ORelOids treeOids)
{
	JsonbParseState *state = NULL;
	Jsonb	   *res;

	MemoryContext mctx = MemoryContextSwitchTo(stopevents_cxt);

	pushJsonbValue(&state, WJB_BEGIN_OBJECT, NULL);
	jsonb_push_key(&state, "table");
	pushJsonbValue(&state, WJB_BEGIN_OBJECT, NULL);
	jsonb_push_int8_key(&state, "datoid", tableOids.datoid);
	jsonb_push_int8_key(&state, "reloid", tableOids.reloid);
	jsonb_push_int8_key(&state, "relnode", tableOids.relnode);
	pushJsonbValue(&state, WJB_END_OBJECT, NULL);
	jsonb_push_key(&state, "tree");
	pushJsonbValue(&state, WJB_BEGIN_OBJECT, NULL);
	jsonb_push_int8_key(&state, "datoid", treeOids.datoid);
	jsonb_push_int8_key(&state, "reloid", treeOids.reloid);
	jsonb_push_int8_key(&state, "relnode", treeOids.relnode);
	pushJsonbValue(&state, WJB_END_OBJECT, NULL);
	res = JsonbValueToJsonb(pushJsonbValue(&state, WJB_END_OBJECT, NULL));
	MemoryContextSwitchTo(mctx);

	return res;
}

static Jsonb *
prepare_checkpoint_tree_start_params(BTreeDescr *desc)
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

static uint64
checkpoint_btree_loop(BTreeDescr **descrPtr,
					  CheckpointState *state,
					  CheckpointWriteBack *writeback,
					  MemoryContext tmp_context)
{
	WalkMessage message;
	Page		page;
	uint64		downlink;
	int			level,
				i;
	BTreeDescr *descr = *descrPtr;
	OInMemoryBlkno blkno = descr->rootInfo.rootPageBlkno;
	uint32		page_change_count = InvalidOPageChangeCount;
	uint		blcksz = OCompressIsValid(descr->compress) ? ORIOLEDB_COMP_BLCKSZ : ORIOLEDB_BLCKSZ;
	uint32		chkpNum = checkpoint_state->lastCheckpointNumber + 1;

	memset(&message, 0, sizeof(WalkMessage));

	/* Prepare message start walk from the rootPageBlkno */
	page = O_GET_IN_MEMORY_PAGE(blkno);
	lock_page(blkno);
	level = PAGE_GET_LEVEL(page);
	if (level < 0 || level >= ORIOLEDB_MAX_DEPTH)
		ereport(FATAL,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("invalid B-tree root page level %d in relfile (%u, %u)",
						level, descr->oids.datoid, descr->oids.relnode)));
	message.action = WalkDownwards;
	message.content.downwards.blkno = blkno;
	message.content.downwards.pageChangeCount = O_PAGE_GET_CHANGE_COUNT(page);
	clear_fixed_key(&message.content.downwards.lokey);

	chkp_inc_changecount_before(state);
	for (i = level; i < ORIOLEDB_MAX_DEPTH; i++)
	{
		state->stack[i].bound = CheckpointBoundRightmost;
		state->stack[i].hikeyBlkno = OInvalidInMemoryBlkno;
	}
	/* avoid fail on first traverse to rootPageBlkno */
	state->stack[level].blkno = blkno;
	chkp_inc_changecount_after(state);

	level++;
	unlock_page(blkno);

	while (true)
	{
		Assert(!have_locked_pages());
		Assert(!have_retained_undo_location());

		MemoryContextReset(tmp_context);

		if (STOPEVENTS_ENABLED())
		{
			Jsonb	   *params = prepare_checkpoint_step_params(descr, state,
																&message, level);

			STOPEVENT(STOPEVENT_CHECKPOINT_STEP, params);
		}

		if (message.action == WalkDownwards &&
			level >= 4 &&
			writeback->extentsNumber >= (checkpoint_flush_after > 0 ?
										 checkpoint_flush_after :
										 CHECKPOINT_WRITEBACK_BATCH) * (BLCKSZ / blcksz))
		{
			descr = perform_writeback_and_relock(descr, writeback, state,
												 &message, level);
			if (!descr)
				return InvalidDiskDownlink;
			*descrPtr = descr;
		}

		if (message.action == WalkDownwards)
		{
			bool		was_dirty,
						parent_dirty;
			Page		img;
			OrioleDBPageDesc *page_desc = NULL;

			Assert(level > 0);
			level--;

			blkno = message.content.downwards.blkno;
			page_change_count = message.content.downwards.pageChangeCount;

			checkpoint_fix_split_and_lock_page(descr, state, &blkno, page_change_count, level);

			page = O_GET_IN_MEMORY_PAGE(blkno);

			/*
			 * Check if it not the page we expected, because it might
			 * disappear due to concurrent eviction.
			 */
			if (O_PAGE_GET_CHANGE_COUNT(page) != message.content.downwards.pageChangeCount
				&& blkno == message.content.downwards.blkno)	/* rootPageBlkno level
																 * does not change */
			{
				unlock_page(blkno);
				message.action = WalkUpwards;
				message.content.upwards.parentDirty = false;
				message.content.upwards.diskDownlink = InvalidDiskDownlink;
				message.content.upwards.saveTuple = false;
				continue;
			}

			img = state->stack[level].image;
			if (!state->stack[level].autonomous)
			{
				/* Updates right checkpoint bound. */
				chkp_inc_changecount_before(state);
				if (!O_PAGE_IS(page, RIGHTMOST))
				{
					copy_fixed_shmem_hikey(descr, &state->stack[level].hikey,
										   page);
					state->stack[level].bound = CheckpointBoundHikey;
					state->stack[level].hikeyBlkno = blkno;
				}
				else
				{
					state->stack[level].bound = CheckpointBoundRightmost;
					state->stack[level].hikeyBlkno = OInvalidInMemoryBlkno;
				}
				chkp_inc_changecount_after(state);
			}

			if (level != 0 && state->stack[level].autonomous)
			{
				/*
				 * Downwards to autonomous node, we must free file offset if
				 * it exist.
				 */
				BTreePageHeader *header = (BTreePageHeader *) O_GET_IN_MEMORY_PAGE(blkno);

				page_desc = O_GET_IN_MEMORY_PAGEDESC(blkno);

				header->o_header.checkpointNum = 0;
				if (FileExtentIsValid(page_desc->fileExtent))
				{
					if (orioledb_s3_mode)
					{
						page_desc->fileExtent.len = InvalidFileExtentLen;
						page_desc->fileExtent.off = InvalidFileExtentOff;
					}
					else
					{
						/* the offset will not be used in current checkpoint */
						free_extent_for_checkpoint(descr, &page_desc->fileExtent,
												   chkpNum);
						MARK_DIRTY(descr, blkno);
					}
				}
			}

			/*
			 * Leaf pages are going to be written immediately.  So, check
			 * there is no IO in progress.
			 */
			if (level == 0)
			{
				int			ionum;

				page_desc = O_GET_IN_MEMORY_PAGEDESC(blkno);
				ionum = page_desc->ionum;
				if (ionum >= 0)
				{
					unlock_page(blkno);
					wait_for_io_completion(ionum);
					level++;
					continue;
				}
			}

			chkp_inc_changecount_before(state);
			state->stack[level].blkno = blkno;
			chkp_inc_changecount_after(state);
			state->stack[level].offset = 0;

			/*
			 * A child we pass may move later on.  Its new location then marks
			 * the page dirty concurrently, and the page must stay dirty.
			 */
			if (level > 0)
				CLEAN_DIRTY_CONCURRENT(blkno);

			if (level == 0)
			{
				memcpy(img, page, ORIOLEDB_BLCKSZ);
				was_dirty = IS_DIRTY(blkno);
				if (was_dirty)
				{
					/* Code above ensured there is no IO in progress */
					Assert(page_desc->ionum < 0);
					page_desc->ionum = assign_io_num(blkno, InvalidOffsetNumber);

					/*
					 * we assume that concurrent eviction of the parent is
					 * forbidden by get_checkpoint_number() in walk_page()
					 */
					CLEAN_DIRTY(descr->ppool, blkno);

					/* prepare_leaf_page() unlocks page */
					prepare_leaf_page(descr, state);

					downlink = perform_page_io(descr,
											   blkno,
											   state->stack[level].image,
											   chkpNum,
											   false,
											   &parent_dirty);

					if (!DiskDownlinkIsValid(downlink))
					{
						uint64		offset = page_desc->fileExtent.off;

						if (orioledb_s3_mode)
							offset &= S3_OFFSET_MASK;

						elog(ERROR, "unable to perform page IO for page %d to file %s with offset " UINT64_FORMAT,
							 blkno,
							 btree_smgr_filename(descr, offset, chkpNum),
							 offset);
					}

					writeback_put_extent(writeback, &page_desc->fileExtent);
					unlock_io(page_desc->ionum);
					page_desc->ionum = -1;
				}
				else
				{
					Assert(state->stack[level].autonomous == false);
					parent_dirty = false;
					Assert(FileExtentIsValid(O_GET_IN_MEMORY_PAGEDESC(blkno)->fileExtent));
					downlink = MAKE_ON_DISK_DOWNLINK(O_GET_IN_MEMORY_PAGEDESC(blkno)->fileExtent);

					/* prepare_leaf_page() unlocks page */
					prepare_leaf_page(descr, state);
				}

				/* Indicate that we've finished that page image */
				message.action = WalkUpwards;
				Assert(DiskDownlinkIsValid(downlink));
				message.content.upwards.parentDirty = parent_dirty;
				message.content.upwards.diskDownlink = downlink;
				message.content.upwards.saveTuple = false;
				if (O_PAGE_IS(img, RIGHTMOST))
				{
					message.content.upwards.nextkeyType = NextKeyGreatest;
				}
				else
				{
					message.content.upwards.nextkeyType = NextKeyValue;
					copy_fixed_hikey(descr, &message.content.upwards.nextkey, img);
				}
				BTREE_PAGE_ITEMS_COUNT(img) = 0;
				state->stack[level].nextkeyType = NextKeyNone;
				continue;
			}
			/* else level != 0 */

			if (BTREE_PAGE_ITEMS_COUNT(img) == 0)
			{
				memset(img, 0, ORIOLEDB_BLCKSZ);
				init_page_first_chunk(descr, img, 0);
			}

			/* saves lokey for the node */
			if (O_TUPLE_IS_NULL(message.content.downwards.lokey.tuple))
			{
				state->stack[level].leftmost = true;
			}
			else
			{
				state->stack[level].leftmost = false;
				copy_fixed_shmem_key(descr,
									 &state->stack[level].lokey,
									 message.content.downwards.lokey.tuple);
			}
		}
		else if (message.action == WalkUpwards)
		{
			BTreeNonLeafTuphdr *tuphdr;
			Page		img;
			bool		save_item,
						valid_doff;

			save_item = message.content.upwards.saveTuple;
			valid_doff = DiskDownlinkIsValid(message.content.upwards.diskDownlink);

			level = level + 1;
			page_change_count = InvalidOPageChangeCount;

			state->stack[level].autonomousTupleExist = save_item;
			/* Is everything done? */
			if (!OInMemoryBlknoIsValid(state->stack[level].blkno))
			{
				Assert(valid_doff);
				return message.content.upwards.diskDownlink;
			}

			img = state->stack[level].image;
			Assert(BTREE_PAGE_ITEMS_COUNT(img) > 0);

			/* Did we manage to write the page? */
			if (!valid_doff && !save_item)
			{
				/* Setup next key */
				if (BTREE_PAGE_ITEMS_COUNT(img) == 1)
				{
					BTREE_PAGE_ITEMS_COUNT(img) = 0;
					memset(img, 0, ORIOLEDB_BLCKSZ);
					init_page_first_chunk(descr, img, 0);
					state->stack[level].nextkeyType = NextKeyNone;
				}
				else
				{
					BTreePageItemLocator loc;

					BTREE_PAGE_LOCATOR_LAST(img, &loc);
					state->stack[level].nextkeyType = NextKeyValue;
					copy_fixed_shmem_page_key(descr,
											  &state->stack[level].nextkey,
											  img, &loc);
					page_locator_delete_item(img, &loc);
				}

				if (state->stack[level].offset > 0)
					state->stack[level].offset--;
			}
			else
			{
				state->stack[level].nextkeyType = message.content.upwards.nextkeyType;
				if (state->stack[level].nextkeyType == NextKeyValue)
					copy_fixed_shmem_key(descr,
										 &state->stack[level].nextkey,
										 message.content.upwards.nextkey.tuple);

				if (!save_item)
				{
					/* make downlink */
					BTreePageItemLocator loc;

					Assert(valid_doff);
					BTREE_PAGE_LOCATOR_LAST(img, &loc);
					tuphdr = (BTreeNonLeafTuphdr *)
						BTREE_PAGE_LOCATOR_GET_ITEM(img, &loc);
					tuphdr->downlink = message.content.upwards.diskDownlink;
				}
			}

			blkno = state->stack[level].blkno;
			checkpoint_fix_split_and_lock_page(descr, state, &blkno, page_change_count, level);
			page = O_GET_IN_MEMORY_PAGE(blkno);

			if (message.content.upwards.parentDirty)
			{
				bool		concurrent = IS_DIRTY_CONCURRENT(blkno);

				/* The image has the child's new location */
				MARK_DIRTY_EXTENDED(descr, blkno, true);
				if (!concurrent)
					CLEAN_DIRTY_CONCURRENT(blkno);
			}
		}
		else if (message.action == WalkContinue)
		{
			checkpoint_fix_split_and_lock_page(descr, state, &blkno, page_change_count, level);
		}
		else
		{
			Assert(false);
		}

		checkpoint_internal_pass(descr, state, writeback, level, &message);

	}
}

/*
 * Return true if an item successfully added to checkpoint image.
 * Returns false if no enough space at the image for the item. It may happens
 * only for autonomous images.
 */
static inline bool
checkpoint_image_add_item(CheckpointPageInfo *page_info,
						  StackImageAddType type,
						  OTuple key,
						  uint key_size)
{
	Page		img = page_info->image;
	int			img_count = BTREE_PAGE_ITEMS_COUNT(img);
	uint		item_size;

	if (type == StackImageAddHikey)
	{
		/* hikey insert case */
		Assert(key_size != 0);
		item_size = MAXALIGN(key_size);

		if (!page_info->autonomous || img_count == 0 ||
			page_fits_hikey(img, item_size))
		{
			OTuple		hikey;

			page_resize_hikey(img, item_size);
			BTREE_PAGE_SET_HIKEY_FLAGS(img, key.formatFlags);
			BTREE_PAGE_GET_HIKEY(hikey, img);
			memcpy(hikey.data, key.data, key_size);
			return true;
		}
	}
	else
	{
		BTreePageItemLocator loc;

		/* downlink insert case */
		Assert(type == StackImageAddDownlink);
		/* we need additional space for BTreeNonLeafTuphdr */
		item_size = MAXALIGN(BTreeNonLeafTuphdrSize + key_size);
		BTREE_PAGE_LOCATOR_TAIL(img, &loc);

		if (!page_info->autonomous || img_count == 0 ||
			page_locator_fits_new_item(img, &loc, item_size))
		{
			page_locator_insert_item(img, &loc, item_size);

			if (key_size != 0)
			{
				Pointer		image_key;

				image_key = BTREE_PAGE_LOCATOR_GET_ITEM(img, &loc) + BTreeNonLeafTuphdrSize;
				memcpy(image_key, key.data, key_size);
				BTREE_PAGE_SET_ITEM_FLAGS(img, &loc, key.formatFlags);
			}
			return true;
		}
	}

	Assert(page_info->autonomous);
	return false;
}

/*
 * Splits the autonomous image. Last tuple is divided into two parts:
 *
 * 1. Key will be set as hikey of split image.
 * 2. BTreeNonLeafTuphdr will be returned.
 */
static BTreeNonLeafTuphdr
autonomous_image_split(BTreeDescr *descr, CheckpointPageInfo *page_info)
{
	BTreeNonLeafTuphdr result;
	OFixedKey	saved_key;
	OTuple		hikey;
	Page		img = page_info->image;
	int			key_len;
	BTreePageItemLocator loc;

	Assert(page_info->autonomous);
	/* page must contain a full node tuple (downlink + key) */
	Assert(BTREE_PAGE_ITEMS_COUNT(img) > 1);

	BTREE_PAGE_LOCATOR_LAST(img, &loc);

	/* save internal header */
	memcpy(&result,
		   BTREE_PAGE_LOCATOR_GET_ITEM(img, &loc),
		   sizeof(BTreeNonLeafTuphdr));

	/* save key to the buffer */
	copy_fixed_page_key(descr, &saved_key, img, &loc);
	key_len = MAXALIGN(o_btree_len(descr, saved_key.tuple, OKeyLength));

	/* remove tuple */
	page_locator_delete_item(img, &loc);

	/* add a new hikey */
	page_resize_hikey(img, key_len);
	BTREE_PAGE_SET_HIKEY_FLAGS(img, saved_key.tuple.formatFlags);
	BTREE_PAGE_GET_HIKEY(hikey, img);
	memcpy(hikey.data, saved_key.tuple.data, key_len);
	return result;
}

/*
 * Writes the autonomous image of given stack level to disk.
 */
static uint64
autonomous_image_write(BTreeDescr *descr, CheckpointState *state,
					   CheckpointWriteBack *writeback, int level, uint32 flags)
{
	Page		img = state->stack[level].image;
	BTreePageHeader *img_header;
	uint64		downlink;
	uint32		chkpNum = state->lastCheckpointNumber + 1;
	FileExtent	extent;

	/* prepare the image header */
	img_header = (BTreePageHeader *) img;
	img_header->o_header.checkpointNum = chkpNum;
	img_header->undoLocation = InvalidUndoLocation;
	img_header->csn = COMMITSEQNO_FROZEN;
	img_header->rightLink = InvalidRightLink;
	img_header->flags = flags;
	PAGE_SET_N_ONDISK(img, BTREE_PAGE_ITEMS_COUNT(img));
	PAGE_SET_LEVEL(img, level);

	extent.len = InvalidFileExtentLen;
	extent.off = InvalidFileExtentOff;

	/* write the image to disk */
	split_page_by_chunks(descr, img);

	downlink = perform_page_io_autonomous(descr, chkpNum, img, &extent);
	writeback_put_extent(writeback, &extent);

	Assert(DiskDownlinkIsValid(downlink));

	/*
	 * The BTree is not contain a page with the offset, so we need to free it
	 * for next checkpoint because it will not be possible in the future.
	 */
	free_extent_for_checkpoint(descr, &extent, chkpNum + 1);

	/* the next page no more can be leftmost for the current level */
	state->stack[level].autonomousLeftmost = false;
	return downlink;
}

/*
 * Updates lowest level hikeys and reset autonomous flag if needed.
 */
static inline void
update_lowest_level_hikey(BTreeDescr *descr, CheckpointState *state, int to_level,
						  OTuple hikey)
{
	CheckpointPageInfo *page_info;
	bool		autonomous;
	int			i;

	for (i = 0; i < to_level; i++)
	{
		OTuple		pageHikey;

		page_info = &state->stack[i];
		if (O_TUPLE_IS_NULL(hikey))
		{
			/* no more pages on the level */
			page_info->autonomous = false;
			page_info->bound = CheckpointBoundRightmost;
			page_info->hikeyBlkno = OInvalidInMemoryBlkno;
			continue;
		}

		autonomous = page_info->autonomous;
		pageHikey = fixed_shmem_key_get_tuple(&page_info->hikey);
		if (!autonomous || (page_info->bound == CheckpointBoundHikey &&
							o_btree_cmp(descr,
										&pageHikey,
										BTreeKeyNonLeafKey,
										&hikey, BTreeKeyNonLeafKey) <= 0))
		{
			/* update hikey if no need in autonomous flag */
			page_info->bound = CheckpointBoundHikey;
			page_info->autonomous = false;
			page_info->hikeyBlkno = OInvalidInMemoryBlkno;
			copy_fixed_shmem_key(descr, &page_info->hikey, hikey);
		}
	}
}

/*
 * There is no free space left on the current autonomous image. The image
 * should be split and then written. Downlink to written image should be
 * inserted into parent image.
 *
 * But there are also may no left free space. All upper images should be
 * split until not found image in which downlink to child image
 * will be successfully inserted.
 */
static void
checkpoint_stack_image_split_flush(BTreeDescr *descr, CheckpointState *state,
								   CheckpointWriteBack *writeback, int level)
{
	uint64		downlink = 0;
	int			cur_level;
	bool		inserted = false;
	BTreeNonLeafTuphdr *header,
				savedHeader;
	OFixedKey	hikey[2];
	LocationIndex hikeySize[2];
	OTuple		curKey;
	LocationIndex curKeySize;

	O_TUPLE_SET_NULL(curKey);
	curKeySize = 0;

	Assert(state->stack[level].autonomous);
	cur_level = level;

	while (true)
	{
		BTreePageItemLocator curLoc;
		CheckpointPageInfo *curItem = &state->stack[cur_level];
		uint32		flags = curItem->autonomousLeftmost ? O_BTREE_FLAG_LEFTMOST : 0;

		/*
		 * It might happen that "checkpointed" tree grow up higher than
		 * original tree.  Thus, we might need to initialize the new
		 * rootPageBlkno here.
		 */
		if (BTREE_PAGE_ITEMS_COUNT(curItem->image) == 0)
		{
			BTreePageItemLocator loc;

			init_page_first_chunk(descr, curItem->image, 0);

			BTREE_PAGE_LOCATOR_FIRST(curItem->image, &loc);
			page_locator_insert_item(curItem->image, &loc, BTreeNonLeafTuphdrSize);
			curItem->autonomous = true;
			curItem->autonomousLeftmost = true;
			curItem->blkno = OInvalidInMemoryBlkno;
			curItem->hikeyBlkno = OInvalidInMemoryBlkno;
		}

		if (cur_level != level)
		{
			BTREE_PAGE_LOCATOR_LAST(curItem->image, &curLoc);
			header = (BTreeNonLeafTuphdr *) BTREE_PAGE_LOCATOR_GET_ITEM(curItem->image, &curLoc);
			header->downlink = downlink;

			inserted = checkpoint_image_add_item(curItem,
												 StackImageAddDownlink,
												 curKey,
												 curKeySize);
			if (inserted)
				break;

			/* It still might happen, that we can insert item as a hikey */
			inserted = checkpoint_image_add_item(curItem,
												 StackImageAddHikey,
												 curKey,
												 curKeySize);
			savedHeader.downlink = 0;
		}

		if (!inserted)
			savedHeader = autonomous_image_split(descr, &state->stack[cur_level]);

		downlink = autonomous_image_write(descr, state, writeback, cur_level, flags);

		copy_fixed_hikey(descr, &hikey[cur_level % 2], curItem->image);
		hikeySize[cur_level % 2] = BTREE_PAGE_GET_HIKEY_SIZE(curItem->image);

		init_page_first_chunk(descr, curItem->image, 0);
		BTREE_PAGE_LOCATOR_FIRST(curItem->image, &curLoc);
		page_locator_insert_item(curItem->image, &curLoc, BTreeNonLeafTuphdrSize);
		header = (BTreeNonLeafTuphdr *) BTREE_PAGE_LOCATOR_GET_ITEM(curItem->image, &curLoc);
		*header = savedHeader;

		if (cur_level != level && !inserted)
		{
			inserted = checkpoint_image_add_item(curItem,
												 StackImageAddDownlink,
												 curKey,
												 curKeySize);
			Assert(inserted);
		}

		curKey = hikey[cur_level % 2].tuple;
		curKeySize = hikeySize[cur_level % 2];

		cur_level++;
		Assert(cur_level < ORIOLEDB_MAX_DEPTH);
	}
}

/*
 * For regular pages just add a new item to current level image.
 *
 * For autonomous pages it can modify stack if on the page is not enough space.
 */
static void
checkpoint_stack_image_add_item(BTreeDescr *descr, CheckpointState *state,
								CheckpointWriteBack *writeback, int level,
								StackImageAddType type, OTuple item, int item_size)
{
	bool		inserted PG_USED_FOR_ASSERTS_ONLY;

	if (checkpoint_image_add_item(&state->stack[level], type, item, item_size))
		return;

	/* no space for the item */
	checkpoint_stack_image_split_flush(descr, state, writeback, level);

	/* repeat insert must be success */
	inserted = checkpoint_image_add_item(&state->stack[level], type,
										 item, item_size);
	Assert(inserted);
}

/*
 * Flushes autonomous stack to the disk with the hikey to a given level
 * as upper stack limit.
 */
static void
autonomous_stack_flush_to_disk(BTreeDescr *descr, CheckpointState *state,
							   CheckpointWriteBack *writeback,
							   int to_level, OTuple hikey, int hikey_size)
{
	uint64		downlink;
	int			cur_level;

	/*
	 * Finds the lowest level on which images has tuples.
	 */
	for (cur_level = 1; cur_level < to_level; cur_level++)
	{
		if (BTREE_PAGE_ITEMS_COUNT(state->stack[cur_level].image) != 0)
		{
			/* It must be autonomous */
			Assert(state->stack[cur_level].autonomous);
			break;
		}
	}

	/*
	 * Loops had been separated just for simplicity and it can be merged.
	 */
	for (; cur_level < to_level; cur_level++)
	{
		BTreeNonLeafTuphdr *tuphdr;
		Page		parent_img = state->stack[cur_level + 1].image;
		int			flags;
		BTreePageItemLocator loc;

		/* write the autonomous image with given hikey */
		checkpoint_stack_image_add_item(descr, state, writeback, cur_level,
										StackImageAddHikey, hikey, hikey_size);

		flags = state->stack[cur_level].leftmost ? O_BTREE_FLAG_LEFTMOST : 0;
		downlink = autonomous_image_write(descr, state, writeback,
										  cur_level, flags);

		/* update last parent downlink with the offset */

		/* we do not loose a valid downlink here */
		Assert(cur_level + 1 == to_level
			   || state->stack[cur_level + 1].autonomousTupleExist);
		BTREE_PAGE_LOCATOR_LAST(parent_img, &loc);
		tuphdr = (BTreeNonLeafTuphdr *) BTREE_PAGE_LOCATOR_GET_ITEM(parent_img, &loc);
		tuphdr->downlink = downlink;

		/* reset stack values for the current level */

		BTREE_PAGE_ITEMS_COUNT(state->stack[cur_level].image) = 0;
		state->stack[cur_level].nextkeyType = NextKeyNone;
		state->stack[cur_level].autonomousTupleExist = false;
	}
}


static void
checkpoint_internal_pass(BTreeDescr *descr, CheckpointState *state,
						 CheckpointWriteBack *writeback,
						 int level, WalkMessage *message)
{
	OrioleDBPageDesc *page_desc = NULL;
	OTuple		write_hikey;
	Page		page,
				img;
	uint64		downlink;
	int			page_count,
				ionum;
	OInMemoryBlkno blkno;
	bool		was_dirty,
				autonomous,
				write_img,
				write_rightmost,
				prev_less = false,
				tuple_processed;
	BTreePageItemLocator loc;
	uint32		chkpNum = state->lastCheckpointNumber + 1;

	autonomous = state->stack[level].autonomous;
	blkno = state->stack[level].blkno;
	page = O_GET_IN_MEMORY_PAGE(blkno);
	BTREE_PAGE_OFFSET_GET_LOCATOR(page, state->stack[level].offset, &loc);
	img = state->stack[level].image;
	page_count = BTREE_PAGE_ITEMS_COUNT(page);

	Assert(level > 0);
	Assert(PAGE_GET_LEVEL(page) == level);

	if (state->stack[level].nextkeyType == NextKeyGreatest)
	{
		/* no sense in the while loop */
		BTREE_PAGE_LOCATOR_SET_INVALID(&loc);
	}

	tuple_processed = false;
	while (BTREE_PAGE_LOCATOR_IS_VALID(page, &loc))
	{
		BTreeNonLeafTuphdr *tuphdr;
		OTuple		key;

		BTREE_PAGE_READ_INTERNAL_ITEM(tuphdr, key, page, &loc);
		Assert(tuphdr != NULL);
		downlink = tuphdr->downlink;

		if (BTREE_PAGE_LOCATOR_GET_OFFSET(page, &loc) == 0)
		{
			if (state->stack[level].leftmost)
				O_TUPLE_SET_NULL(key);
			else
				key = fixed_shmem_key_get_tuple(&state->stack[level].lokey);
		}

		if (state->stack[level].nextkeyType != NextKeyNone)
		{
			int			cmp;

			Assert(state->stack[level].nextkeyType == NextKeyValue);
			if (O_TUPLE_IS_NULL(key))
			{
				cmp = -1;
			}
			else
			{
				OTuple		levelNextKey = fixed_shmem_key_get_tuple(&state->stack[level].nextkey);

				cmp = o_btree_cmp(descr,
								  &key, BTreeKeyNonLeafKey,
								  &levelNextKey,
								  BTreeKeyNonLeafKey);
			}

			if (cmp < 0)
			{
				/*
				 * The key we met is less than nextkey.  That may happen due
				 * to concurrent inserts.  So, skip it.
				 */
				OTuple		hikey;
				OTuple		levelHikey;

				BTREE_PAGE_LOCATOR_NEXT(page, &loc);
				prev_less = true;

				if (BTREE_PAGE_LOCATOR_IS_VALID(page, &loc) || !autonomous)
					continue;

				if (!O_PAGE_IS(page, RIGHTMOST))
				{
					BTREE_PAGE_GET_HIKEY(hikey, page);
					levelHikey = fixed_shmem_key_get_tuple(&state->stack[level].nextkey);
				}

				if (O_PAGE_IS(page, RIGHTMOST) ||
					o_btree_cmp(descr, &hikey, BTreeKeyNonLeafKey,
								&levelHikey,
								BTreeKeyNonLeafKey) > 0)
				{
					/*
					 * the page is autonomous and nextkey location is last
					 * page downlink
					 */
					BTREE_PAGE_LOCATOR_PREV(page, &loc);
				}
				else
				{
					continue;
				}
			}
			else if (cmp > 0)
			{
				if (BTREE_PAGE_LOCATOR_GET_OFFSET(page, &loc) > 0)
				{
					BTREE_PAGE_LOCATOR_PREV(page, &loc);
					if (!prev_less)
						continue;
				}
				Assert(autonomous);
			}
		}
		prev_less = false;
		tuple_processed = true;

		/* the offset may change */
		if (autonomous)
		{
			tuphdr = (BTreeNonLeafTuphdr *) BTREE_PAGE_LOCATOR_GET_ITEM(page, &loc);
			downlink = tuphdr->downlink;
		}

		if (DOWNLINK_IS_IN_MEMORY(downlink) || DOWNLINK_IS_ON_DISK(downlink))
		{
			if (!state->stack[level].autonomousTupleExist)
			{
				/* we need to add a new downlink to img */
				OTuple		downlink_key;
				uint		downlink_key_size;
				bool		nextkey = state->stack[level].nextkeyType == NextKeyValue,
							first_off = BTREE_PAGE_LOCATOR_GET_OFFSET(page, &loc) == 0,
							page_key = !autonomous || !(nextkey || first_off);

				if (BTREE_PAGE_ITEMS_COUNT(img) == 0)
				{
					O_TUPLE_SET_NULL(downlink_key);
					downlink_key_size = 0;
				}
				else if (page_key)
				{
					/* easy case */
					BTREE_PAGE_READ_INTERNAL_TUPLE(downlink_key, page, &loc);
					downlink_key_size = BTREE_PAGE_GET_ITEM_SIZE(page, &loc)
						- BTreeNonLeafTuphdrSize;
				}
				else if (nextkey)
				{
					downlink_key = fixed_shmem_key_get_tuple(&state->stack[level].nextkey);
					downlink_key_size = o_btree_len(descr, downlink_key, OKeyLength);
				}
				else
				{
					Assert(first_off);
					Assert(BTREE_PAGE_ITEMS_COUNT(img) != 0);
					Assert(!state->stack[level].leftmost);
					downlink_key = fixed_shmem_key_get_tuple(&state->stack[level].lokey);
					downlink_key_size = o_btree_len(descr, downlink_key, OKeyLength);
				}

				if (!checkpoint_image_add_item(&state->stack[level],
											   StackImageAddDownlink,
											   downlink_key, downlink_key_size))
				{
					/*
					 * unable to add downlink into the image, we need to write
					 * autonomous image data
					 */
					Assert(autonomous);

					/*
					 * but we need to unlock page first and be ready to
					 * continue
					 */
					if (first_off)
					{
						state->stack[level].nextkeyType = NextKeyNone;
					}
					else
					{
						state->stack[level].nextkeyType = NextKeyValue;
						copy_fixed_shmem_page_key(descr,
												  &state->stack[level].nextkey,
												  page, &loc);
					}
					unlock_page(blkno);

					checkpoint_stack_image_split_flush(descr, state, writeback, level);

					/*
					 * and repeat try to add downlink
					 */
					message->action = WalkContinue;
					state->stack[level].offset = BTREE_PAGE_LOCATOR_GET_OFFSET(page, &loc);
					return;
				}
			}
			else
			{
				/* downlink may be saved only for autonomous pages */
				Assert(autonomous);
			}
			state->stack[level].autonomousTupleExist = false;
		}

		if (DOWNLINK_IS_IN_MEMORY(downlink))
		{
			BTreePageItemLocator nextLoc = loc;

			BTREE_PAGE_LOCATOR_NEXT(page, &nextLoc);
			if (BTREE_PAGE_LOCATOR_IS_VALID(page, &nextLoc))
			{
				state->stack[level].nextkeyType = NextKeyValue;
				copy_fixed_shmem_page_key(descr, &state->stack[level].nextkey,
										  page, &nextLoc);
			}
			else
			{
				if (O_PAGE_IS(page, RIGHTMOST))
				{
					state->stack[level].nextkeyType = NextKeyGreatest;
				}
				else
				{
					state->stack[level].nextkeyType = NextKeyValue;
					copy_fixed_shmem_hikey(descr, &state->stack[level].nextkey,
										   page);
				}
			}

			if (BTREE_PAGE_LOCATOR_GET_OFFSET(page, &loc) == 0)
			{
				if (state->stack[level].leftmost)
					clear_fixed_key(&message->content.downwards.lokey);
				else
				{
					OFixedKey  *lokey = &message->content.downwards.lokey;

					copy_from_fixed_shmem_key(lokey, &state->stack[level].lokey);
				}
			}
			else
			{
				copy_fixed_page_key(descr, &message->content.downwards.lokey,
									page, &loc);
			}

			unlock_page(blkno);
			message->action = WalkDownwards;
			message->content.downwards.blkno = DOWNLINK_GET_IN_MEMORY_BLKNO(downlink);
			message->content.downwards.pageChangeCount = DOWNLINK_GET_IN_MEMORY_CHANGECOUNT(downlink);

			BTREE_PAGE_LOCATOR_NEXT(page, &loc);
			state->stack[level].offset = BTREE_PAGE_LOCATOR_GET_OFFSET(page, &loc);
			return;
		}
		else if (DOWNLINK_IS_ON_DISK(downlink))
		{
			BTreePageItemLocator nextLoc,
						imgLastLoc;

			/* copy internal header with downlink */
			BTREE_PAGE_LOCATOR_LAST(img, &imgLastLoc);
			memcpy(BTREE_PAGE_LOCATOR_GET_ITEM(img, &imgLastLoc),
				   BTREE_PAGE_LOCATOR_GET_ITEM(page, &loc),
				   BTreeNonLeafTuphdrSize);

			if (BTREE_PAGE_ITEMS_COUNT(state->stack[level - 1].image) > 0)
			{
				OTuple		hikey;
				int			hikey_size;

				/*
				 * Lowest levels of the stack have autonomous images with
				 * tuples. We need to flush it to disk.
				 */
				Assert(autonomous);

				if (BTREE_PAGE_LOCATOR_GET_OFFSET(page, &loc) == 0)
				{
					Assert(!state->stack[level].leftmost);
					state->stack[level].nextkeyType = NextKeyNone;
					hikey = fixed_shmem_key_get_tuple(&state->stack[level].lokey);
				}
				else
				{
					state->stack[level].nextkeyType = NextKeyValue;
					copy_fixed_shmem_page_key(descr,
											  &state->stack[level].nextkey,
											  page, &loc);
					hikey = fixed_shmem_key_get_tuple(&state->stack[level].nextkey);
				}
				unlock_page(blkno);
				hikey_size = MAXALIGN(o_btree_len(descr, hikey, OKeyLength));

				autonomous_stack_flush_to_disk(descr, state, writeback,
											   level, hikey, hikey_size);

				/* after this we can repeat */
				message->action = WalkContinue;
				state->stack[level].offset = BTREE_PAGE_LOCATOR_GET_OFFSET(page, &loc);
				return;
			}

			/*
			 * Page is already on the disk, but we have to advance current key
			 * ourselves...
			 */
			nextLoc = loc;
			BTREE_PAGE_LOCATOR_NEXT(page, &nextLoc);
			if (BTREE_PAGE_LOCATOR_IS_VALID(page, &nextLoc) || !O_PAGE_IS(page, RIGHTMOST))
			{
				chkp_inc_changecount_before(state);
				state->curKeyType = CurKeyValue;
				if (BTREE_PAGE_LOCATOR_IS_VALID(page, &nextLoc))
					copy_fixed_shmem_page_key(descr, &state->curKeyValue, page,
											  &nextLoc);
				else
					copy_fixed_shmem_hikey(descr, &state->curKeyValue, page);

				update_lowest_level_hikey(descr, state, level,
										  fixed_shmem_key_get_tuple(&state->curKeyValue));
				chkp_inc_changecount_after(state);
			}
			else
			{
				OTuple		nullTup;

				chkp_inc_changecount_before(state);
				state->curKeyType = CurKeyGreatest;

				O_TUPLE_SET_NULL(nullTup);
				update_lowest_level_hikey(descr, state, level, nullTup);
				chkp_inc_changecount_after(state);
			}

			if (autonomous && BTREE_PAGE_LOCATOR_GET_OFFSET(page, &loc) + 1 == page_count)
			{
				if (!O_PAGE_IS(page, RIGHTMOST))
				{
					copy_fixed_shmem_hikey(descr, &state->stack[level].nextkey,
										   page);
					state->stack[level].nextkeyType = NextKeyValue;
				}
				else
				{
					state->stack[level].nextkeyType = NextKeyGreatest;
				}
			}
			else
			{
				state->stack[level].nextkeyType = NextKeyNone;
			}
			BTREE_PAGE_LOCATOR_NEXT(page, &loc);
		}
		else if (DOWNLINK_IS_IN_IO(downlink))
		{
			/* Save the key we need to continue from */
			if (BTREE_PAGE_LOCATOR_GET_OFFSET(page, &loc) == 0)
			{
				state->stack[level].nextkeyType = NextKeyNone;
			}
			else
			{
				state->stack[level].nextkeyType = NextKeyValue;
				copy_fixed_shmem_page_key(descr, &state->stack[level].nextkey,
										  page, &loc);
			}

			message->action = WalkContinue;
			state->stack[level].offset = BTREE_PAGE_LOCATOR_GET_OFFSET(page, &loc);

			unlock_page(blkno);
			/* IO is in-progress.  So, wait for completeness and retry. */
			wait_for_io_completion(DOWNLINK_GET_IO_LOCKNUM(downlink));
			return;
		}
	}

	write_rightmost = O_PAGE_IS(page, RIGHTMOST) ||
		state->stack[level].nextkeyType == NextKeyGreatest;

	write_img = !autonomous || write_rightmost;
	O_TUPLE_SET_NULL(write_hikey);
	if (autonomous && !write_rightmost && state->stack[level].bound == CheckpointBoundHikey)
	{
		/* we may need to write the autonomous image if hikeys is equal */
		int			cmp;
		OTuple		hikey;
		OTuple		levelHikey;

		BTREE_PAGE_GET_HIKEY(hikey, page);
		levelHikey = fixed_shmem_key_get_tuple(&state->stack[level].hikey);
		cmp = o_btree_cmp(descr, &levelHikey, BTreeKeyNonLeafKey,
						  &hikey, BTreeKeyNonLeafKey);
		Assert(cmp >= 0);
		write_img = cmp == 0;
		if (write_img)
		{
			write_hikey = levelHikey;
		}
		else if (!tuple_processed)
		{
			OTuple		levelNextKey = fixed_shmem_key_get_tuple(&state->stack[level].nextkey);

			cmp = o_btree_cmp(descr, &levelHikey, BTreeKeyNonLeafKey,
							  &levelNextKey, BTreeKeyNonLeafKey);
			Assert(cmp >= 0);
			if (cmp == 0)
			{
				/* we already write the child with the hikey */
				write_hikey = levelHikey;
				write_img = true;
			}
		}
	}

	if (autonomous)
	{
		/* no more need in page data */
		chkp_inc_changecount_before(state);
		state->stack[level].blkno = OInvalidInMemoryBlkno;
		if (write_img)
			state->stack[level].hikeyBlkno = OInvalidInMemoryBlkno;
		chkp_inc_changecount_after(state);
		unlock_page(blkno);

		if (!write_img)
		{
			/* no need to write the autonomous image */
			message->action = WalkUpwards;
			copy_from_fixed_shmem_key(&message->content.upwards.nextkey,
									  &state->stack[level].nextkey);
			message->content.upwards.nextkeyType = NextKeyValue;
			message->content.upwards.parentDirty = false;
			message->content.upwards.diskDownlink = InvalidDiskDownlink;
			message->content.upwards.saveTuple = true;
			state->stack[level].nextkeyType = NextKeyValue;
			return;
		}
	}
	else
	{
		/* If IO is in-progress then wait for its completion */
		page_desc = O_GET_IN_MEMORY_PAGEDESC(blkno);
		ionum = page_desc->ionum;
		if (ionum >= 0)
		{
			/* Save the key we need to continue from */
			if (O_PAGE_IS(page, RIGHTMOST))
			{
				state->stack[level].nextkeyType = NextKeyGreatest;
			}
			else
			{
				state->stack[level].nextkeyType = NextKeyValue;
				copy_fixed_shmem_hikey(descr, &state->stack[level].nextkey,
									   page);
			}
			message->action = WalkContinue;
			state->stack[level].offset = BTREE_PAGE_LOCATOR_GET_OFFSET(page, &loc);
			unlock_page(blkno);
			wait_for_io_completion(ionum);
			return;
		}
	}

	/* we should write the image */
	Assert(write_img);

	/* but first add a hikey to the image if needed */
	if (!write_rightmost)
	{
		int			hikey_len;

		if (!O_TUPLE_IS_NULL(write_hikey))
		{
			Assert(autonomous);
			hikey_len = o_btree_len(descr, write_hikey, OKeyLength);
		}
		else
		{
			Assert(!autonomous);
			BTREE_PAGE_GET_HIKEY(write_hikey, page);
			hikey_len = BTREE_PAGE_GET_HIKEY_SIZE(page);
		}

		checkpoint_stack_image_add_item(descr, state,
										writeback, level, StackImageAddHikey,
										write_hikey,
										hikey_len);
	}
	state->stack[level].autonomous = false;

	/* Indicate that we've finished that page image */
	message->action = WalkUpwards;
	message->content.upwards.saveTuple = false;
	if (autonomous)
	{
		uint64		written_downlink;
		uint32		flags = 0;

		if (state->stack[level].autonomousLeftmost)
			flags |= O_BTREE_FLAG_LEFTMOST;

		if (write_rightmost)
			flags |= O_BTREE_FLAG_RIGHTMOST;

		written_downlink = autonomous_image_write(descr, state, writeback, level, flags);
		message->content.upwards.diskDownlink = written_downlink;
		message->content.upwards.parentDirty = false;
	}
	else
	{
		BTreePageHeader *img_header,
				   *page_header;
		uint64		written_downlink;
		bool		parent_dirty;

		page_header = (BTreePageHeader *) page;
		img_header = (BTreePageHeader *) img;
		img_header->undoLocation = page_header->undoLocation;
		img_header->csn = page_header->csn;
		img_header->o_header.checkpointNum = page_header->o_header.checkpointNum;
		img_header->flags = page_header->flags;
		img_header->rightLink = InvalidRightLink;
		PAGE_SET_N_ONDISK(img, BTREE_PAGE_ITEMS_COUNT(img));
		PAGE_SET_LEVEL(img, level);

		/*
		 * Concurrent downlink inserts make the page autonomous, so the image
		 * has the items of the page.  But a child we have passed may have
		 * moved since: then the page was marked dirty concurrently, and it
		 * stays dirty.
		 */
		was_dirty = IS_DIRTY(blkno);
		if (was_dirty)
		{
			page_desc = O_GET_IN_MEMORY_PAGEDESC(blkno);
			Assert(page_desc->ionum < 0);	/* already checked above */
			page_desc->ionum = assign_io_num(blkno, InvalidOffsetNumber);

			/*
			 * we assume that concurrent eviction of the parent is forbidden
			 * by get_checkpoint_number() in walk_page()
			 */
			if (!IS_DIRTY_CONCURRENT(blkno))
				CLEAN_DIRTY(descr->ppool, blkno);
		}

		/* We've finished operation with the page, allow concurrent operations */
		chkp_inc_changecount_before(state);
		state->stack[level].blkno = OInvalidInMemoryBlkno;
		state->stack[level].hikeyBlkno = OInvalidInMemoryBlkno;
		chkp_inc_changecount_after(state);
		unlock_page(blkno);

		if (was_dirty)
		{
			/*
			 * TODO: Non-leaf page isn't modified during checkpoint.  We can
			 * reuse original chunks layout/max key length.
			 */
			split_page_by_chunks(descr, img);

			written_downlink = perform_page_io(descr,
											   blkno,
											   img,
											   chkpNum,
											   false,
											   &parent_dirty);

			if (!DiskDownlinkIsValid(written_downlink))
			{
				uint64		offset = page_desc->fileExtent.off;

				if (orioledb_s3_mode)
					offset &= S3_OFFSET_MASK;

				Assert(page_desc != NULL);
				elog(ERROR, "Unable to perform page IO for page %d to file %s with offset " UINT64_FORMAT,
					 blkno,
					 btree_smgr_filename(descr, offset, chkpNum),
					 offset);
			}

			writeback_put_extent(writeback, &page_desc->fileExtent);

			unlock_io(page_desc->ionum);
			page_desc->ionum = -1;
		}
		else
		{
			parent_dirty = false;
			Assert(FileExtentIsValid(O_GET_IN_MEMORY_PAGEDESC(blkno)->fileExtent));
			written_downlink = MAKE_ON_DISK_DOWNLINK(O_GET_IN_MEMORY_PAGEDESC(blkno)->fileExtent);
		}
		Assert(FileExtentIsValid(O_GET_IN_MEMORY_PAGEDESC(blkno)->fileExtent));
		Assert(DiskDownlinkIsValid(written_downlink));
		message->content.upwards.diskDownlink = written_downlink;
		message->content.upwards.parentDirty = parent_dirty;
	}

	if (write_rightmost)
	{
		message->content.upwards.nextkeyType = NextKeyGreatest;
	}
	else
	{
		message->content.upwards.nextkeyType = NextKeyValue;
		copy_fixed_hikey(descr, &message->content.upwards.nextkey, img);
	}

	state->stack[level].nextkeyType = NextKeyNone;
	BTREE_PAGE_ITEMS_COUNT(img) = 0;
}


/*
 * Prepare particular leaf B-tree page for checkpointing.  Checkpointer
 * state stack item is already filled and page is locked.
 *
 * Unlocks page.
 */
static void
prepare_leaf_page(BTreeDescr *descr, CheckpointState *state)
{
	Page		page;
	OInMemoryBlkno blkno = state->stack[0].blkno;

	/*
	 * Update checkpoint bound key.
	 */
	page = O_GET_IN_MEMORY_PAGE(blkno);

	chkp_inc_changecount_before(state);
	if (O_PAGE_IS(page, RIGHTMOST))
	{
		state->curKeyType = CurKeyGreatest;
	}
	else
	{
		state->curKeyType = CurKeyValue;
		copy_fixed_shmem_hikey(descr, &state->curKeyValue, page);
	}
	chkp_inc_changecount_after(state);

	unlock_page(blkno);
}

/*
 * Check if tree needs to be passed during checkpointing.  Is should be
 * presented in SYS_TREES_SHARED_ROOT_INFO or in SYS_TREES_EVICTED_DATA.  That
 * is, it should be either loaded to memory or evicted.  Others are guaranteed
 * to be unmodified since last checkpoint.  If tree is to be skipped, updates
 * checkpoint_state.
 */
static bool
check_tree_needs_checkpointing(OIndexType type, ORelOids treeOids)
{
	SharedRootInfoKey key;
	OTuple		keyTuple;
	OTuple		resultTuple;
	LWLock	   *insertLock;

	if (!skip_unmodified_trees)
		return true;

	/*
	 * Check if we need to deal with this tree.  If tress have no shared root
	 * info and no evicted data, skip it.
	 */
	key.datoid = treeOids.datoid;
	key.relnode = treeOids.relnode;
	key.tablespace = treeOids.spcoid;

	insertLock = acquire_shared_root_info_insert_lock(&key);

	keyTuple.formatFlags = 0;
	keyTuple.data = (Pointer) &key;
	resultTuple = o_btree_find_tuple_by_key(get_sys_tree(SYS_TREES_EVICTED_DATA),
											&keyTuple, BTreeKeyNonLeafKey,
											&o_in_progress_snapshot, NULL,
											CurrentMemoryContext, NULL);

	if (O_TUPLE_IS_NULL(resultTuple))
	{
		resultTuple = o_btree_find_tuple_by_key(get_sys_tree(SYS_TREES_SHARED_ROOT_INFO),
												&keyTuple, BTreeKeyNonLeafKey,
												&o_in_progress_snapshot, NULL,
												CurrentMemoryContext, NULL);
		if (O_TUPLE_IS_NULL(resultTuple))
		{
			elog(DEBUG1, "check_tree_needs_checkpointing: skip (%u, %u) "
				 "no shared_root_info, no evicted_data",
				 treeOids.datoid, treeOids.relnode);

			chkp_inc_changecount_before(checkpoint_state);
			checkpoint_state->treeType = type;
			checkpoint_state->datoid = treeOids.datoid;
			checkpoint_state->reloid = treeOids.reloid;
			checkpoint_state->relnode = treeOids.relnode;
			checkpoint_state->tablespace = treeOids.spcoid;
			checkpoint_state->completed = true;
			checkpoint_state->curKeyType = CurKeyFinished;
			chkp_inc_changecount_after(checkpoint_state);
			LWLockRelease(insertLock);
			return false;
		}
	}
	LWLockRelease(insertLock);

	elog(DEBUG1, "check_tree_needs_checkpointing: checkpoint (%u, %u) "
		 "has_evicted=%d",
		 treeOids.datoid, treeOids.relnode,
		 !O_TUPLE_IS_NULL(resultTuple));

	return true;
}

static void
checkpoint_tables_callback(OIndexType type, ORelOids treeOids,
						   ORelOids tableOids, void *arg)
{
	CheckpointTablesArg *tbl_arg = (CheckpointTablesArg *) arg;
	OIndexDescr *descr;
	uint32		chkpNum = (checkpoint_state->lastCheckpointNumber + 1);
	int			cur_chkp_index = chkpNum % 2;
	MemoryContext prev_context;
	bool		loaded = false;

	prev_context = MemoryContextSwitchTo(chkp_tree_context);

	if (!check_tree_needs_checkpointing(type, treeOids))
	{
		MemoryContextSwitchTo(prev_context);
		MemoryContextResetOnly(chkp_tree_context);
		return;
	}

	if (STOPEVENTS_ENABLED())
	{
		Jsonb	   *params = prepare_checkpoint_table_start_params(tableOids, treeOids);

		STOPEVENT(STOPEVENT_CHECKPOINT_TABLE_START, params);
	}

	descr = o_fetch_index_descr(treeOids, type, true, NULL);
	if (descr != NULL)
	{
		/*
		 * Skip temporary tables - they use a per-backend local page pool
		 * which is not accessible from the checkpointer process.
		 */
		if (descr->desc.storageType == BTreeStorageTemporary)
		{
			o_tables_rel_unlock_extended(&treeOids, AccessShareLock, true);
			MemoryContextSwitchTo(prev_context);
			MemoryContextResetOnly(chkp_tree_context);
			return;
		}

		/*
		 * Announce the tree before touching it.  Eviction takes no relation
		 * lock, so this announcement is all that keeps an evictor from taking
		 * the tree apart while we load and checkpoint it; see
		 * o_btree_load_shmem_checkpoint_start() and evict_btree().
		 */
		checkpoint_block_tree_eviction(&descr->desc);
		loaded = o_btree_load_shmem_checkpoint_start(&descr->desc);
	}
	if (loaded)
	{
		BTreeDescr *td = &descr->desc;
		BTreeMetaPage *meta = BTREE_GET_META(td);
		bool		success;
		bool		skip = false;

		elog(DEBUG3, "CHKP %u, (%u, %u, %u) => (%u, %u, %u)",
			 type, treeOids.datoid, treeOids.reloid, treeOids.relnode,
			 tableOids.datoid, tableOids.reloid, tableOids.relnode);

		Assert(!have_locked_pages());
		Assert(!have_retained_undo_location());

		if (td->type >= oIndexUnique &&
			XLogRecPtrIsInvalid(checkpoint_state->toastConsistentPtr))
		{
			/*
			 * Snapshot every backend's PK-applied/SK-pending marker before
			 * publishing the toast-consistent boundary so that recovery's
			 * later fix-up pass sees exactly the in-flight rows that this
			 * checkpoint cut across.
			 */
			checkpoint_state->toastConsistentPtr = get_checkpoint_xlog_ptr();
			checkpoint_write_pending_sk_fixups();
		}

		LWLockRelease(&checkpoint_state->oTablesMetaLock);

		if (STOPEVENTS_ENABLED())
		{
			Jsonb	   *params = prepare_checkpoint_tree_start_params(td);

			STOPEVENT(STOPEVENT_CHECKPOINT_INDEX_START, params);
		}

		checkpoint_ix_init_state(checkpoint_state, td);
		checkpoint_init_new_seq_bufs(td, chkpNum);

		if (!meta->dirtyFlag1 && !meta->dirtyFlag2)
		{
			chkp_inc_changecount_before(checkpoint_state);
			if (!meta->dirtyFlag1 && !meta->dirtyFlag2)
			{
				checkpoint_state->treeType = td->type;
				checkpoint_state->datoid = td->oids.datoid;
				checkpoint_state->reloid = td->oids.reloid;
				checkpoint_state->relnode = td->oids.relnode;
				checkpoint_state->tablespace = td->oids.spcoid;
				checkpoint_state->completed = true;
				checkpoint_state->curKeyType = CurKeyFinished;
				skip = true;
			}
			chkp_inc_changecount_after(checkpoint_state);
		}

		if (skip)
		{
			if (!orioledb_s3_mode)
			{
				if (td->storageType == BTreeStoragePersistence ||
					td->storageType == BTreeStorageUnlogged)
				{
					free_seq_buf_pages(td, td->nextChkp[cur_chkp_index].shared);
					seq_buf_close_file(&td->nextChkp[cur_chkp_index]);
				}
				free_seq_buf_pages(td, td->tmpBuf[cur_chkp_index].shared);
				seq_buf_close_file(&td->tmpBuf[cur_chkp_index]);
			}
			o_tables_rel_unlock_extended(&treeOids, AccessShareLock, true);
		}
		else
		{
			/*
			 * BTreeStorageTemporary tables are skipped above.
			 * BTreeStorageInMemory is only used by system trees, which are
			 * checkpointed separately in checkpoint_sys_trees().  So only
			 * persistent and unlogged trees should reach here.
			 */
			Assert(td->storageType == BTreeStoragePersistence ||
				   td->storageType == BTreeStorageUnlogged);

			/*
			 * checkpoint_ix() may have re-fetched the descriptor after an
			 * unlock/relock cycle (a concurrent invalidation could have freed
			 * the one we passed in), so adopt the returned descriptor for the
			 * post-checkpoint steps below (sort_checkpoint_*_file / the
			 * postProcessList entry) instead of the now-possibly-stale td.
			 */
			td = checkpoint_ix(tbl_arg->flags, td);
			success = (td != NULL);

			if (success)
			{
				if (!orioledb_s3_mode)
				{
					sort_checkpoint_map_file(td, cur_chkp_index);
					sort_checkpoint_tmp_file(td, cur_chkp_index);
					tbl_arg->postProcessList = add_index_id_item(tbl_arg->postProcessList, td);
				}
				o_tables_rel_unlock_extended(&treeOids, AccessShareLock, true);
			}
		}


		acquire_chkp_lock_drain(&checkpoint_state->oTablesMetaLock);
	}
	else if (descr != NULL)
	{
		o_tables_rel_unlock_extended(&treeOids, AccessShareLock, true);
	}

	MemoryContextSwitchTo(prev_context);
	MemoryContextResetOnly(chkp_tree_context);
}

/*
 * Returns actual lastCheckpointNumber for current tree.
 */
uint32
get_cur_checkpoint_number(ORelOids *oids, OIndexType type,
						  bool *checkpoint_concurrent)
{
	OIndexType	chkp_tree_type = oIndexInvalid;
	Oid			datoid = InvalidOid,
				relnode = InvalidOid,
				chkp_tablespace = InvalidOid;
	int			before_changecount,
				after_changecount;
	uint32		result,
				completed;

	do
	{
		chkp_save_changecount_before(checkpoint_state, before_changecount);
		if ((before_changecount & 1) != 0)
			continue;

		chkp_tree_type = checkpoint_state->treeType;
		datoid = checkpoint_state->datoid;
		relnode = checkpoint_state->relnode;
		chkp_tablespace = checkpoint_state->tablespace;
		result = checkpoint_state->lastCheckpointNumber;
		completed = checkpoint_state->completed;

		chkp_save_changecount_after(checkpoint_state, after_changecount);
		if (before_changecount != after_changecount)
			continue;

		if (OidIsValid(datoid))
		{
			int			cmp;

			/* datoid, relnode and ix_num setups inside changecount section */
			Assert(OidIsValid(relnode));

			cmp = chkp_ordering_cmp(type, oids->datoid, oids->spcoid, oids->relnode,
									chkp_tree_type, datoid, chkp_tablespace, relnode);

			if (cmp < 0 || (cmp == 0 && completed))
			{
				/* BTree is already processed by current checkpoint */
				result += 1;
			}

			*checkpoint_concurrent = (cmp == 0) && !completed;
		}
		else
		{
			*checkpoint_concurrent = false;
		}
		/* else checkpoint is not in progress */
		chkp_save_changecount_after(checkpoint_state, after_changecount);
		if (before_changecount == after_changecount)
			break;
	} while (true);

	return result;
}

/*
 * Check if we can already re-use space freed in given checkpoint.
 */
bool
can_use_checkpoint_extents(BTreeDescr *desc, uint32 chkp_num)
{
	BTreeMetaPage *metaPageBlkno = BTREE_GET_META(desc);

	if (chkp_num > checkpoint_state->lastCheckpointNumber)
		return false;

	/*
	 * Prevent situation when checkpoint was finished and new sequential scan
	 * started between our checks for numSeqScans and lastCheckpointNumber.
	 */
	pg_read_barrier();

	/* The pinned checkpoint consists of what the later ones have freed */
	if (chkp_num > checkpoint_backup_pin())
		return false;

	if (pg_atomic_read_u32(&metaPageBlkno->numSeqScans[(chkp_num - 1) % NUM_SEQ_SCANS_ARRAY_SIZE]) != 0)
		return false;
	return true;
}

static inline void
init_seq_buf_pages(BTreeDescr *desc, SeqBufDescShared *shared)
{
	Assert(!OInMemoryBlknoIsValid(shared->pages[0]));
	Assert(!OInMemoryBlknoIsValid(shared->pages[1]));

	shared->pages[0] = ppool_alloc_page(desc->ppool, PPOOL_RESERVE_META);
	shared->pages[1] = ppool_alloc_page(desc->ppool, PPOOL_RESERVE_META);

	Assert(OInMemoryBlknoIsValid(shared->pages[0]));
	Assert(OInMemoryBlknoIsValid(shared->pages[1]));
}

static inline void
free_seq_buf_pages(BTreeDescr *desc, SeqBufDescShared *shared)
{
	FREE_PAGE_IF_VALID(desc->ppool, shared->pages[0]);
	FREE_PAGE_IF_VALID(desc->ppool, shared->pages[1]);
}

static bool
checkpointable_tree_fill_seq_buffers(BTreeDescr *td, bool init,
									 EvictedTreeData *evicted_tree_data,
									 uint32 chkp_num, uint32 map_chkp_num,
									 bool map_file_exists)
{
	EvictedSeqBufData *evicted_free,
			   *evicted_next,
			   *evicted_tmp;
	SeqBufTag	prev_chkp_tag,
				cur_chkp_tag,
				tmp_tag;
	BTreeMetaPage *meta_page = BTREE_GET_META(td);
	int			chkp_index = (chkp_num + 1) % 2;
	bool		is_compressed = OCompressIsValid(td->compress);

	evicted_free = evicted_tree_data == NULL ? NULL : &evicted_tree_data->freeBuf;
	evicted_next = evicted_tree_data == NULL ? NULL : &evicted_tree_data->nextChkp;
	evicted_tmp = evicted_tree_data == NULL ? NULL : &evicted_tree_data->tmpBuf;

	memset(&prev_chkp_tag, 0, sizeof(SeqBufTag));
	memset(&cur_chkp_tag, 0, sizeof(SeqBufTag));
	memset(&tmp_tag, 0, sizeof(SeqBufTag));

	if (evicted_free)
	{
		prev_chkp_tag = evicted_free->tag;
	}
	else if (init)
	{
		prev_chkp_tag.key.oids = td->oids;
		prev_chkp_tag.key.oids.spcoid = td->oids.spcoid;
		prev_chkp_tag.num = map_chkp_num;
		prev_chkp_tag.type = map_file_exists ? 'm' : 't';
	}
	else
	{
		prev_chkp_tag = meta_page->freeBuf.tag;
	}

	cur_chkp_tag.key.oids = td->oids;
	cur_chkp_tag.key.oids.spcoid = td->oids.spcoid;
	cur_chkp_tag.num = chkp_num + 1;
	cur_chkp_tag.type = 'm';
	Assert(evicted_next == NULL || SeqBufTagEqual(&cur_chkp_tag, &evicted_next->tag));

	tmp_tag = cur_chkp_tag;
	tmp_tag.type = 't';
	Assert(evicted_tmp == NULL || SeqBufTagEqual(&tmp_tag, &evicted_tmp->tag));

	if (init)
	{
		SeqBufDescShared *shareds[3] = {&meta_page->nextChkp[chkp_index],
			&meta_page->tmpBuf[chkp_index],
		&meta_page->freeBuf};
		int			i;

		for (i = 0; i < (is_compressed ? 2 : 3); i++)
			init_seq_buf_pages(td, shareds[i]);
	}

	if (is_compressed)
	{
		/* no need to initialize freeBuf shared memory */
		td->freeBuf.tag = prev_chkp_tag;
		if (init)
			meta_page->freeBuf.tag = prev_chkp_tag;
	}
	else
	{
		if (!init_seq_buf(&td->freeBuf,
						  &meta_page->freeBuf,
						  &prev_chkp_tag, false, init,
						  prev_chkp_tag.type == 'm' ? sizeof(CheckpointFileHeader) : 0,
						  evicted_free))
			return false;
	}

	if (!init_seq_buf(&td->nextChkp[chkp_index],
					  &meta_page->nextChkp[chkp_index],
					  &cur_chkp_tag, true, init, sizeof(CheckpointFileHeader), evicted_next))
		return false;



	if (!init_seq_buf(&td->nextChkp[1 - chkp_index],
					  &meta_page->nextChkp[1 - chkp_index],
					  NULL, true, false, sizeof(CheckpointFileHeader), NULL))
		return false;

	if (!init_seq_buf(&td->tmpBuf[chkp_index],
					  &meta_page->tmpBuf[chkp_index],
					  &tmp_tag, true, init, 0, evicted_tmp))
		return false;

	if (!init_seq_buf(&td->tmpBuf[1 - chkp_index],
					  &meta_page->tmpBuf[1 - chkp_index],
					  NULL, true, false, 0, NULL))
		return false;

	return true;
}

/*
 * Initializes metaPageBlkno information for a B-tree with pages eviction support.
 *
 * We can try to use exist on-disk data for the B-tree metaPageBlkno information or
 * initialize clear tree.
 *
 * Returns true if map file existed.
 */
static bool
evictable_tree_init_meta(BTreeDescr *desc, EvictedTreeData **evicted_data,
						 uint32 *map_chkp_num, bool clear_tree)
{
	CheckpointFileHeader file_header = {0};
	BTreeMetaPage *meta_page;
	uint32		chkp_num = *map_chkp_num;
	bool		result = false;

	Assert(TREE_HAS_OIDS(desc));
	Assert(evicted_data);

	*evicted_data = read_evicted_data(desc->oids.datoid,
									  desc->oids.relnode,
									  desc->oids.spcoid,
									  true);

	if (*evicted_data != NULL)
	{
		file_header = (*evicted_data)->file_header;
	}
	else if (clear_tree)
	{
		/* No need to create or read a map file */
		file_header.rootDownlink = InvalidDiskDownlink;
		file_header.datafileLength = 0;
		file_header.numFreeBlocks = 0;
		file_header.leafPagesNum = 1;
		file_header.ctid = 0;
	}
	else
	{
		char	   *prev_chkp_fname;
		File		prev_chkp_file;
		SeqBufTag	prev_chkp_tag;
		bool		prev_chkp_file_exist,
					ferror = false,
					found;

		memset(&prev_chkp_tag, 0, sizeof(prev_chkp_tag));
		prev_chkp_tag.key.oids = desc->oids;
		prev_chkp_tag.key.oids.spcoid = desc->oids.spcoid;
		prev_chkp_tag.num = o_get_latest_chkp_num(desc->oids.datoid,
												  desc->oids.relnode,
												  desc->oids.spcoid,
												  chkp_num,
												  &found);
		prev_chkp_tag.type = 'm';
		prev_chkp_fname = get_seq_buf_filename(&prev_chkp_tag);
		prev_chkp_file = PathNameOpenFile(prev_chkp_fname, O_RDONLY | PG_BINARY);
		prev_chkp_file_exist = prev_chkp_file >= 0;

		if (orioledb_s3_mode &&
			!prev_chkp_file_exist &&
			prev_chkp_tag.num < chkp_num)
		{
			s3_load_map_file(prev_chkp_tag.num, prev_chkp_tag.key);

			prev_chkp_file = PathNameOpenFile(prev_chkp_fname, O_RDONLY | PG_BINARY);
			prev_chkp_file_exist = prev_chkp_file >= 0;
		}

		if (!IS_SYS_TREE_OIDS(desc->oids) && !found && prev_chkp_file_exist)
			o_update_latest_chkp_num(desc->oids.datoid,
									 desc->oids.relnode,
									 desc->oids.spcoid,
									 chkp_num);

		if (!prev_chkp_file_exist)
		{
			/*
			 * Creates file with default header
			 */
			file_header.rootDownlink = InvalidDiskDownlink;
			file_header.datafileLength = 0;
			file_header.numFreeBlocks = 0;
			file_header.leafPagesNum = 1;
			file_header.ctid = 0;
		}
		else					/* if checkpoint file exist */
		{
			*map_chkp_num = prev_chkp_tag.num;
			ferror = OFileRead(prev_chkp_file, (Pointer) &file_header,
							   sizeof(file_header), 0, WAIT_EVENT_SLRU_READ) != sizeof(file_header);
			if (ferror)
			{
				ereport(FATAL, (errcode_for_file_access(),
								errmsg("could not read header of map file %s: %m",
									   prev_chkp_fname)));
			}
			FileClose(prev_chkp_file);

			elog(DEBUG1, "evictable_tree_init_meta: read header from %s: "
				 "rootDownlink=%lu datafileLength=%lu leafPagesNum=%u",
				 prev_chkp_fname,
				 (unsigned long) file_header.rootDownlink,
				 (unsigned long) file_header.datafileLength,
				 file_header.leafPagesNum);

			/*
			 * The .map file may exist but have an unwritten header when a
			 * tree was created, evicted, and the checkpoint skipped it (no
			 * dirty pages).  Detect this and fall back to the default
			 * empty-tree header.
			 */
			if (DiskDownlinkIsValid(file_header.rootDownlink) &&
				!FileExtentLenIsValid(DOWNLINK_GET_DISK_LEN(file_header.rootDownlink)))
			{
				elog(DEBUG1, "evictable_tree_init_meta: corrupt header "
					 "in %s, using default",
					 prev_chkp_fname);
				file_header.rootDownlink = InvalidDiskDownlink;
				file_header.datafileLength = 0;
				file_header.numFreeBlocks = 0;
				file_header.leafPagesNum = 1;
				file_header.ctid = 0;
				file_header.bridgeCtid = 0;
			}
			else if (!DiskDownlinkIsValid(file_header.rootDownlink) &&
					 file_header.datafileLength == 0 &&
					 file_header.leafPagesNum != 1)
			{
				/*
				 * Header with all zeros but wrong leafPagesNum is also a sign
				 * of unwritten header.
				 */
				elog(DEBUG1, "evictable_tree_init_meta: uninitialized header "
					 "in %s, using default",
					 prev_chkp_fname);
				file_header.rootDownlink = InvalidDiskDownlink;
				file_header.datafileLength = 0;
				file_header.numFreeBlocks = 0;
				file_header.leafPagesNum = 1;
				file_header.ctid = 0;
				file_header.bridgeCtid = 0;
			}
		}

		/*
		 * The tree's data is present as long as its first data file is (see
		 * unlink_callback()): dropping a tree durably deletes that file
		 * first, and a crash before its map files are gone too leaves maps
		 * naming pages of a file that is not there.  btree_open_smgr() has
		 * already re-created it empty by now.  The drop is in the WAL ahead
		 * of us, so recovery replays it again; until then the tree has no
		 * data, as tbl_data_exists() says too.
		 */
		if (!orioledb_s3_mode && DiskDownlinkIsValid(file_header.rootDownlink))
		{
			char	   *data_fname = btree_smgr_filename(desc, 0, chkp_num);
			struct stat st;
			int			rc = lstat(data_fname, &st);

			if ((rc != 0 && errno == ENOENT) || (rc == 0 && st.st_size == 0))
			{
				elog(LOG, "evictable_tree_init_meta: %s names pages of an "
					 "empty data file %s, loading the tree empty",
					 prev_chkp_fname, data_fname);
				file_header.rootDownlink = InvalidDiskDownlink;
				file_header.datafileLength = 0;
				file_header.numFreeBlocks = 0;
				file_header.leafPagesNum = 1;
				file_header.ctid = 0;
				file_header.bridgeCtid = 0;
			}
			pfree(data_fname);
		}
		pfree(prev_chkp_fname);
		result = prev_chkp_file_exist;
	}

	o_btree_init(desc);

	meta_page = BTREE_GET_META(desc);
	pg_atomic_write_u64(&meta_page->numFreeBlocks, file_header.numFreeBlocks);
	if (orioledb_s3_mode)
		pg_atomic_write_u64(&meta_page->datafileLength[chkp_num % 2], file_header.datafileLength);
	else
		pg_atomic_write_u64(&meta_page->datafileLength[0], file_header.datafileLength);
	pg_atomic_write_u32(&meta_page->leafPagesNum, file_header.leafPagesNum);
	pg_atomic_write_u64(&meta_page->ctid, file_header.ctid);
	pg_atomic_write_u64(&meta_page->bridge_ctid, file_header.bridgeCtid);

	if (*evicted_data)
	{
		meta_page->dirtyFlag1 = (*evicted_data)->dirtyFlag1;
		meta_page->dirtyFlag2 = (*evicted_data)->dirtyFlag2;
		meta_page->partsInfo[0].writeMaxLocation = (*evicted_data)->maxLocation[0];
		meta_page->partsInfo[1].writeMaxLocation = (*evicted_data)->maxLocation[1];
		meta_page->punchHolesChkpNum = (*evicted_data)->punchHolesChkpNum;
	}

	VALGRIND_CHECK_MEM_IS_DEFINED(meta_page, ORIOLEDB_BLCKSZ);

	if (DiskDownlinkIsValid(file_header.rootDownlink))
	{
		OrioleDBPageDesc *root_desc;
		char		pg_attribute_aligned(sizeof(uint32)) buf[ORIOLEDB_BLCKSZ];
		OReadPageResult read_result;

		lock_page(desc->rootInfo.rootPageBlkno);
		page_block_reads(desc->rootInfo.rootPageBlkno);
		root_desc = O_GET_IN_MEMORY_PAGEDESC(desc->rootInfo.rootPageBlkno);

		read_result = read_page_from_disk(desc, buf, file_header.rootDownlink,
										  &root_desc->fileExtent);

		if (read_result != OReadPageResultOk)
		{
			/* unlock_page() must not change what %m reports */
			int			save_errno = errno;

			unlock_page(desc->rootInfo.rootPageBlkno);
			if (read_result == OReadPageResultChecksumFailed)
				ereport(FATAL, (errcode(ERRCODE_DATA_CORRUPTED),
								errmsg("invalid rootPageBlkno page in %s",
									   btree_smgr_filename(desc,
														   DOWNLINK_GET_DISK_OFF(file_header.rootDownlink),
														   chkp_num))));
			else if (read_result == OReadPageResultShortRead)
				ereport(FATAL, (errcode(ERRCODE_DATA_CORRUPTED),
								errmsg("could not read rootPageBlkno page from %s: unexpected end of file",
									   btree_smgr_filename(desc,
														   DOWNLINK_GET_DISK_OFF(file_header.rootDownlink),
														   chkp_num))));
			else
			{
				errno = save_errno;
				ereport(FATAL, (errcode_for_file_access(),
								errmsg("could not read rootPageBlkno page from %s: %m",
									   btree_smgr_filename(desc,
														   DOWNLINK_GET_DISK_OFF(file_header.rootDownlink),
														   chkp_num))));
			}
		}

		put_page_image(desc->rootInfo.rootPageBlkno, buf);
		CLEAN_DIRTY(desc->ppool, desc->rootInfo.rootPageBlkno);
		if (!*evicted_data)
		{
			meta_page->dirtyFlag1 = false;
			meta_page->dirtyFlag2 = false;
		}
		Assert(root_desc->flags == 0);

		unlock_page(desc->rootInfo.rootPageBlkno);
	}

	return result;
}

/* TODO: move this method ? */
bool
tbl_data_exists(ORelOids *oids)
{
	char	   *filename;
	File		file;
	SharedRootInfoKey key;
	OTuple		keyTuple;
	OTuple		resultTuple;
	char	   *db_prefix;
	OIndexKey	ix_key = {.oids = *oids};

	key.datoid = oids->datoid;
	key.relnode = oids->relnode;
	key.tablespace = oids->spcoid;
	keyTuple.formatFlags = 0;
	keyTuple.data = (Pointer) &key;

	resultTuple = o_btree_find_tuple_by_key(get_sys_tree(SYS_TREES_SHARED_ROOT_INFO),
											&keyTuple, BTreeKeyNonLeafKey,
											&o_in_progress_snapshot, NULL,
											CurrentMemoryContext, NULL);
	if (!O_TUPLE_IS_NULL(resultTuple))
	{
		pfree(resultTuple.data);
		return true;
	}

	o_get_prefixes_for_tablespace(ix_key.oids.datoid, ix_key.oids.spcoid,
								  NULL, &db_prefix);

	/* TODO: more smart check */
	filename = psprintf("%s/%u", db_prefix, oids->relnode);
	file = PathNameOpenFile(filename, O_RDONLY | PG_BINARY);
	pfree(filename);
	pfree(db_prefix);

	if (file >= 0)
	{
		FileClose(file);
		return true;
	}

	return false;
}

/*
 * Initializes B-tree with a page eviction support, but without checkpoint support.
 */
void
evictable_tree_init(BTreeDescr *desc, bool init_shmem, bool *was_evicted)
{
	uint32		chkp_num,
				map_chkp_num;
	int			chkp_index;
	SeqBufTag	tmp_tag = {0};
	bool		checkpoint_concurrent;
	BTreeMetaPage *meta_page;
	EvictedTreeData *evicted_tree_data = NULL;
	bool		is_compressed = OCompressIsValid(desc->compress);

	btree_open_smgr(desc);

	chkp_num = get_cur_checkpoint_number(&desc->oids, desc->type,
										 &checkpoint_concurrent);
	map_chkp_num = chkp_num;
	if (init_shmem)
		(void) evictable_tree_init_meta(desc, &evicted_tree_data,
										&map_chkp_num, true);

	chkp_index = (chkp_num + 1) % 2;
	tmp_tag.key.oids = desc->oids;
	tmp_tag.key.oids.spcoid = desc->oids.spcoid;
	tmp_tag.num = chkp_num + 1;
	tmp_tag.type = 't';
	meta_page = BTREE_GET_META(desc);

	if (init_shmem)
	{
		SeqBufDescShared *shareds[3] = {&meta_page->nextChkp[chkp_index],
			&meta_page->tmpBuf[chkp_index],
		&meta_page->freeBuf};
		int			i = 0;

		/*
		 * BTreeStorageTemporary trees do not maintain a .map file, so skip
		 * nextChkp initialization.  User temporary trees also rely on a
		 * backend-local free space map (see free_extents.c) and do not
		 * consult the tmpBuf / freeBuf seq bufs for allocations, but the seq
		 * bufs are still initialized so that the regular eviction teardown in
		 * btree_finalize_private_seq_bufs works uniformly.
		 */
		if (desc->storageType == BTreeStorageTemporary)
			i = 1;

		for (; i < (is_compressed ? 2 : 3); i++)
			init_seq_buf_pages(desc, shareds[i]);
	}

	if (is_compressed)
	{
		/* no need to initialize freeBuf shared memory */
		desc->freeBuf.tag = tmp_tag;
		if (init_shmem)
			meta_page->freeBuf.tag = tmp_tag;
	}
	else
	{
		if (!init_seq_buf(&desc->freeBuf,
						  &meta_page->freeBuf,
						  &tmp_tag, false, init_shmem, 0, NULL))
		{
			ereport(FATAL, (errcode_for_file_access(),
							errmsg("could not fill sequence buffers: %m")));
		}
	}

	if (!init_seq_buf(&desc->tmpBuf[chkp_index],
					  &meta_page->tmpBuf[chkp_index],
					  &tmp_tag, true, init_shmem, 0, NULL))
	{
		ereport(FATAL, (errcode_for_file_access(),
						errmsg("could not fill sequence buffers: %m")));
	}

	if (!init_seq_buf(&desc->tmpBuf[1 - chkp_index],
					  &meta_page->tmpBuf[1 - chkp_index],
					  NULL, true, false, 0, NULL))
	{
		ereport(FATAL, (errcode_for_file_access(),
						errmsg("could not fill sequence buffers: %m")));
	}

	if (init_shmem && was_evicted)
		*was_evicted = evicted_tree_data != NULL;

	if (evicted_tree_data != NULL)
		pfree(evicted_tree_data);
}

/*
 * Initializes B-tree with checkpoint support.
 */
void
checkpointable_tree_init(BTreeDescr *desc, bool init_shmem, bool *was_evicted)
{
	bool		checkpoint_concurrent;
	uint32		chkp_num;
	uint32		map_chkp_num;
	uint32		skip_chkp_num = 0;
	EvictedTreeData *evicted_tree_data = NULL;
	bool		map_file_exists = false;

	chkp_num = get_cur_checkpoint_number(&desc->oids, desc->type,
										 &checkpoint_concurrent);

	/*
	 * Initializing shared memory while a checkpoint is working on this very
	 * tree used to be simply forbidden -- the checkpointer set that memory up
	 * before it started, so re-creating it underneath leaves the checkpointer
	 * finalizing seq bufs whose pages were freed by init_meta_page().  But it
	 * does happen: a TRUNCATE of a table created in the current transaction
	 * frees the trees right away, and perform_writeback_and_relock() hands it
	 * exactly the window to do so.
	 *
	 * Treat the tree as one the running checkpoint has already passed, the
	 * same way get_cur_checkpoint_number() does for a tree behind the
	 * checkpointer's position, and record which checkpoint must ignore it.
	 * The checkpointer picks that up after its relock and skips the tree; the
	 * next checkpoint sees a normally initialized one.
	 */
	if (init_shmem && checkpoint_concurrent)
	{
		skip_chkp_num = checkpoint_state->lastCheckpointNumber + 1;
		chkp_num += 1;
		checkpoint_concurrent = false;
	}

	map_chkp_num = chkp_num;

	elog(DEBUG1, "checkpointable_tree_init: (%u, %u) chkp_num=%u concurrent=%d",
		 desc->oids.datoid, desc->oids.relnode,
		 chkp_num, checkpoint_concurrent);

	Assert(!init_shmem || !checkpoint_concurrent);

	btree_open_smgr(desc);

	if (init_shmem)
		map_file_exists = evictable_tree_init_meta(desc, &evicted_tree_data,
												   &map_chkp_num, false);

	if (!orioledb_s3_mode &&
		!checkpointable_tree_fill_seq_buffers(desc, init_shmem,
											  evicted_tree_data, chkp_num,
											  map_chkp_num,
											  map_file_exists))
	{
		ereport(FATAL, (errcode_for_file_access(),
						errmsg("could not fill sequence buffers: %m")));
	}

	/*
	 * init_meta_page() zeroed the meta page, so this has to land after the
	 * initialization above.
	 */
	if (skip_chkp_num != 0)
		BTREE_GET_META(desc)->reinitCheckpointNum = skip_chkp_num;

	if (init_shmem && was_evicted)
		*was_evicted = evicted_tree_data != NULL;

	if (evicted_tree_data != NULL)
		pfree(evicted_tree_data);
}

void
checkpointable_tree_free(BTreeDescr *desc)
{
	btree_close_smgr(desc);
	seq_buf_close_file(&desc->freeBuf);
	seq_buf_close_file(&desc->nextChkp[0]);
	seq_buf_close_file(&desc->nextChkp[1]);
	seq_buf_close_file(&desc->tmpBuf[0]);
	seq_buf_close_file(&desc->tmpBuf[1]);
	local_free_extents_cleanup(desc);
	desc->rootInfo.rootPageBlkno = OInvalidInMemoryBlkno;
	desc->rootInfo.metaPageBlkno = OInvalidInMemoryBlkno;

}

static FileExtentsArray *
file_extents_array_init()
{
	FileExtentsArray *result = palloc0(sizeof(FileExtentsArray));

	return result;
}

static void
file_extents_array_free(FileExtentsArray *array)
{
	if (array->extents != NULL)
		pfree(array->extents);
	pfree(array);
}

static void
file_extents_array_append(FileExtentsArray *array, FileExtent *extent)
{
	Assert(array != NULL);

	if (array->allocated == array->size)
	{
		if (array->allocated == 0)
		{
			array->allocated = 16;
			array->extents = (FileExtent *) palloc(sizeof(FileExtent) * array->allocated);
		}
		else
		{
			array->allocated *= 2;
			array->extents = (FileExtent *) repalloc(array->extents,
													 sizeof(FileExtent) * array->allocated);
		}
	}

	Assert(array->extents != NULL);
	array->extents[array->size++] = *extent;
}

static void
foreach_extent_append(BTreeDescr *desc, FileExtent extent, void *arg)
{
	FileExtentsArray *array = (FileExtentsArray *) arg;
	FileExtent *prev = array->size > 0 ? &array->extents[array->size - 1] : NULL;
	bool		append;

	if (prev != NULL && prev->off + prev->len > extent.off)
	{
		/* cutting in progress, skip this part */
		Assert(prev->off + prev->len == extent.off + extent.len);
		append = false;
	}
	else
	{
		append = true;
	}

	if (append)
	{
		file_extents_array_append(array, &extent);

		/*
		 * we expect that the array will be sorted in ascending sort order
		 * (off, len)
		 */
		Assert(array->size == 1
			   || (array->extents[array->size - 2].off < array->extents[array->size - 1].off));
	}
}

void
systrees_lock_callback(UndoLogType undoType, UndoLocation location,
					   UndoStackItem *baseItem, OXid oxid,
					   OUndoCallbackStage stage, bool changeCountsValid)
{
	SysTreesLockUndoStackItem *lockItem = (SysTreesLockUndoStackItem *) baseItem;

	Assert(stage == OUndoCallbackStageAbort);

	if (lockItem->lock)
	{
		LWLockAcquire(&checkpoint_state->oSysTreesLock, LW_SHARED);
	}
	else
	{
		if (LWLockHeldByMe(&checkpoint_state->oSysTreesLock))
			LWLockRelease(&checkpoint_state->oSysTreesLock);
	}
}

static void
add_systrees_lock_undo(bool lock)
{
	UndoLocation location;
	SysTreesLockUndoStackItem *item;
	LocationIndex size = sizeof(SysTreesLockUndoStackItem);

	item = (SysTreesLockUndoStackItem *) get_undo_record_unreserved(UndoLogSystem,
																	&location,
																	MAXALIGN(size));
	item->lock = lock;
	item->header.type = SysTreesLockUndoItemType;
	item->header.indexType = oIndexPrimary;
	item->header.itemSize = size;

	add_new_undo_stack_item(UndoLogSystem, location);
	release_undo_size(UndoLogSystem);
}

/*
 * systrees_modify_start() and systrees_modify_end() should surround code
 * blocks, which modifies system trees and shouldn't be done concurrently to
 * checkpoint.
 *
 * oSysTreesLock is held during undo replay.
 */
void
systrees_modify_start(void)
{
	LWLockAcquire(&checkpoint_state->oSysTreesLock, LW_EXCLUSIVE);
	add_systrees_lock_undo(false);
}

void
systrees_modify_end(bool any_wal)
{
	if (any_wal)
		(void) flush_local_wal(false, false);
	LWLockRelease(&checkpoint_state->oSysTreesLock);
	add_systrees_lock_undo(true);
}
