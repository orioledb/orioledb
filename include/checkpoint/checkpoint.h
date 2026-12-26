/*-------------------------------------------------------------------------
 *
 * checkpoint.h
 * 		Declarations for checkpoint.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/include/checkpoint/checkpoint.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef __CHECKPOINT_H__
#define __CHECKPOINT_H__

#include "orioledb.h"

#include "btree/page_contents.h"
#include "rewind/rewind.h"

#include "access/xlogdefs.h"

struct CheckpointFileHeader
{
	uint64		ctid;
	uint64		bridgeCtid;
	uint64		rootDownlink;
	uint64		datafileLength;
	uint64		numFreeBlocks;
	uint32		leafPagesNum;
};

typedef enum
{
	NextKeyNone,
	NextKeyValue,
	NextKeyGreatest
} NextKeyType;

typedef enum
{
	CheckpointBoundNone,
	CheckpointBoundHikey,
	CheckpointBoundRightmost
} CheckpointBound;

typedef struct
{
	/*
	 * Checkpoint bound type for current level, helps to determine the
	 * checkpoint number for eviction
	 */
	CheckpointBound bound;

	/*
	 * Type of next key which will be added to image.
	 */
	NextKeyType nextkeyType;

	/*
	 * Contains data which will be written to disk.
	 */
	char		image[ORIOLEDB_BLCKSZ];

	/*
	 * Hikey of current page. It helps to determine checkpoint number for
	 * eviction and filling bound for autonomous pages.
	 */
	OFixedShmemKey hikey;
	/* Next key which can be added to current node. */
	OFixedShmemKey nextkey;
	/* Lokey of current BTree page */
	OFixedShmemKey lokey;

	/*
	 * Current the BTree page number. OInvalidInMemoryBlkno if no page
	 * processing at now.
	 */
	OInMemoryBlkno blkno;

	/*
	 * Number page containing the relevant hikey. Might be different from
	 * `blkno` for autonomous pages.
	 */
	OInMemoryBlkno hikeyBlkno;

	/* Current valid offset on BTree page. */
	OffsetNumber offset;
	/* Is current in memory page leftmost on a BTree level. */
	bool		leftmost;

	/*
	 * Is current page autonomous.
	 *
	 * Autonomous pages do not equal to in memory BTree pages and written to
	 * disk as far as filling or reach CheckpointPageInfo.hikey.
	 */
	bool		autonomous;

	/*
	 * Is the image already contains an internal tuple with a valid key.
	 *
	 * If autonomous stack[level - 1].image was not written to disk no sense
	 * to reinsert the same internal tuple key to the current level (with
	 * autonomous image too).
	 *
	 * We can avoid reinsert of an internal tuple in this case.
	 *
	 * Although this approach helps to flush autonomous images stack to disk
	 * if needed.
	 */
	bool		autonomousTupleExist;

	/*
	 * Helps to setup O_BTREE_FLAG_LEFTMOST for autonomous pages. We can not
	 * use CheckpointPageInfo.leftmost flag because it used for navigation
	 * through OrioleDB BTree.
	 */
	bool		autonomousLeftmost;
} CheckpointPageInfo;

typedef enum
{
	CurKeyLeast,
	CurKeyValue,
	CurKeyGreatest,
	CurKeyFinished
} CurKeyType;

#define SHARED_ROOT_INFO_INSERT_NUM_LOCKS 128

/*
 * Every commit writes here while a checkpoint runs: a few records per backend
 * would fill up within a millisecond.
 */
#define XID_RECS_QUEUE_SIZE			(max_procs * 64)

/*
 * Tag stored in an XidFileRec to distinguish the kinds of records the file
 * carries.  The first UndoLogsCount values are 1:1 with UndoLogType for
 * "active undo at checkpoint time" records.  The next UndoLogsCount values
 * are the "rewind" variants (same UndoLogType, but the record describes a
 * not-yet-applied rewind cleanup) and are at offset UndoLogsCount.  Values
 * beyond that are independent kinds carried in the same file, the only one
 * today being XidRecPendingSkFixup, written by the checkpointer to record
 * a transaction that had applied its primary index change but had not yet
 * updated the corresponding secondary indices at the checkpoint boundary.
 *
 * The numeric layout matches the pre-XidRecKind file format, so existing
 * on-disk values keep their meaning.
 */
typedef enum
{
	XidRecUndoRegular = UndoLogRegular,
	XidRecUndoRegularPageLevel = UndoLogRegularPageLevel,
	XidRecUndoSystem = UndoLogSystem,
	XidRecRewindUndoRegular = UndoLogsCount + UndoLogRegular,
	XidRecRewindUndoRegularPageLevel = UndoLogsCount + UndoLogRegularPageLevel,
	XidRecRewindUndoSystem = UndoLogsCount + UndoLogSystem,
	XidRecPendingSkFixup = 2 * UndoLogsCount,
	XidRecXids
} XidRecKind;

/*
 * An XidRecXids record binds an in-progress oxid to the PostgreSQL xids its
 * WAL_REC_XID records name.  Recovery that starts after the transaction's
 * last WAL record learns them from here alone, and needs them to announce
 * the transaction's rollback to logical decoding.
 */
typedef struct
{
	OXid		oxid;
	XidRecKind	kind;
	union
	{
		struct
		{
			UndoStackLocations undoLocation;
			UndoLocation retainLocation;
		};
		struct
		{
			TransactionId heapXid;
			TransactionId logicalXid;
		};
	};
} XidFileRec;

StaticAssertDecl(sizeof(XidFileRec) == 56,
				 "XidFileRec is a part of the on-disk xid file format");

/*
 * An XidRecPendingSkFixup record describes a run of PK modifications whose
 * secondary-index entries a checkpoint cut across, and reuses two of the
 * UndoStackLocations slots -- the kind has no undo stack of its own -- to
 * name its ends.  The last modification keeps the .location slot it had
 * when a run was always one row long, so the record still reads correctly
 * as "fix up this one row" to anything that does not know about runs.
 */
#define XidRecSkFixupLast(rec)	((rec)->undoLocation.location)
#define XidRecSkFixupFirst(rec) ((rec)->undoLocation.branchLocation)

/* Rewind kinds are shifted by UndoLogsCount compared to their UndoLogType base */
#define XID_REC_REWIND_TYPES_OFFSET UndoLogsCount

typedef struct
{
	uint64		controlIdentifier;
	uint32		changecount;
	uint32		lastCheckpointNumber;

	/*
	 * The oldest checkpoint whose image is kept whole for a base backup in
	 * progress: nothing a later checkpoint has freed is reused or removed.
	 * CHECKPOINT_NO_BACKUP_PIN when there is none.
	 */
	pg_atomic_uint32 backupPinChkpNum;
	OIndexType	treeType;
	Oid			datoid;
	Oid			reloid;
	Oid			relnode;
	Oid			tablespace;
	bool		completed;
	CurKeyType	curKeyType;
	OFixedShmemKey curKeyValue;

	/*
	 * The tree the checkpointer holds apart from the one above: announced
	 * before it loads a tree, so that no eviction takes it apart meanwhile,
	 * and kept until the next tree or the end of the checkpoint.  It is not
	 * part of the checkpoint position -- get_cur_checkpoint_number() must not
	 * see a tree the checkpointer has not started as one it is working on.
	 */
	OIndexType	evictBlockTreeType;
	Oid			evictBlockDatoid;
	Oid			evictBlockRelnode;
	CheckpointPageInfo stack[ORIOLEDB_MAX_DEPTH];
	/* pid of the worker */
	pid_t		pid;
	double		dirtyPagesEstimate;
	uint64		pagesWritten;
	/* helps to avoid skip a new table for the checkpoint in progress */
	int			oTablesMetaTrancheId;
	LWLock		oTablesMetaLock;
	int			oSysTreesTrancheId;
	LWLock		oSysTreesLock;
	int			oSharedRootInfoInsertTrancheId;
	LWLock		oSharedRootInfoInsertLocks[SHARED_ROOT_INFO_INSERT_NUM_LOCKS];
	struct Latch *checkpointerLatch;
	pg_atomic_uint32 autonomousLevel;
	XLogRecPtr	replayStartPtr;
	XLogRecPtr	controlReplayStartPtr;
	XLogRecPtr	sysTreesStartPtr;
	XLogRecPtr	controlSysTreesStartPtr;
	XLogRecPtr	toastConsistentPtr;
	XLogRecPtr	controlToastConsistentPtr;
	pg_atomic_uint64 mmapDataLength;

	/*
	 * Shared memory queue of records for writing to the xids file.  Backends
	 * write to this queue last undo position on transaction commit/abort.
	 * Checkpoint writes current undo positions for in-progress transactions.
	 */
	uint32		xidQueueCheckpointNum;
	int			oXidQueueTrancheId;
	LWLock		oXidQueueLock;
	int			oXidQueueFlushTrancheId;
	LWLock		oXidQueueFlushLock;
	int			copyBlknoTrancheId;
	int			oMetaTrancheId;
	int			punchHolesTrancheId;
	pg_atomic_uint64 xidRecLastPos;
	pg_atomic_uint64 xidRecFlushPos;

	/*
	 * Set at startup when the control file was written by a different PG
	 * major version: the version-dependent OSysCache trees must be rebuilt
	 * rather than read with a mismatching on-disk layout.  Consumed when the
	 * cache sys-trees are first initialized.
	 */
	bool		resetSysCaches;
	XidFileRec	xidRecQueue[FLEXIBLE_ARRAY_MEMBER];
} CheckpointState;

#define XID_FILENAME_FORMAT (ORIOLEDB_DATA_DIR"/%u.xid")

#define chkp_inc_changecount_before(state)	\
	do {	\
		state->changecount++;	\
		pg_write_barrier(); \
	} while (0)

#define chkp_inc_changecount_after(state) \
	do {	\
		pg_write_barrier(); \
		state->changecount++;	\
		Assert((state->changecount & 1) == 0); \
	} while (0)

#define chkp_save_changecount_before(state, save_changecount)	\
	do {	\
		save_changecount = state->changecount; \
		pg_read_barrier();	\
	} while (0)

#define chkp_save_changecount_after(state, save_changecount)	\
	do {	\
		pg_read_barrier();	\
		save_changecount = state->changecount; \
	} while (0)

extern CheckpointState *checkpoint_state;

extern Size checkpoint_shmem_size(void);
extern void checkpoint_shmem_init(Pointer ptr, bool found);
extern uint32 o_get_latest_chkp_num(Oid datoid, Oid relnode, Oid tablespace,
									uint32 max_chkp_num, bool *found);
extern void o_update_latest_chkp_num(Oid datoid, Oid relnode, Oid tablespace,
									 uint32 chkp_num);
extern void o_delete_chkp_num(Oid datoid, Oid relnode, Oid tablespace);
extern void o_move_latest_chkp_num(Oid datoid, Oid relnode, Oid old_tablespace,
								   Oid new_tablespace);

extern void o_perform_checkpoint(XLogRecPtr redo_pos, int flags);
extern void o_checkpoint_before_database_copy(void);
extern void o_after_checkpoint_cleanup_hook(XLogRecPtr checkPointRedo,
											int flags);

extern bool page_is_under_checkpoint(BTreeDescr *desc, OInMemoryBlkno blkno,
									 bool includingHikeyBlkno);
extern bool tree_is_under_checkpoint(BTreeDescr *desc);
extern bool tree_is_held_by_checkpoint(BTreeDescr *desc);
extern bool get_checkpoint_number(BTreeDescr *desc, OInMemoryBlkno blkno, uint32 *checkpoint_number, bool *copy_blkno);
extern uint32 get_cur_checkpoint_number(ORelOids *oids, OIndexType type, bool *checkpoint_concurrent);
extern bool can_use_checkpoint_extents(BTreeDescr *desc, uint32 chkp_num);

#define CHECKPOINT_NO_BACKUP_PIN	PG_UINT32_MAX
#define checkpoint_backup_pin() \
	pg_atomic_read_u32(&checkpoint_state->backupPinChkpNum)
#define checkpoint_backup_pinned() \
	(checkpoint_backup_pin() != CHECKPOINT_NO_BACKUP_PIN)
extern void free_extent_for_checkpoint(BTreeDescr *desc, FileExtent *extent, uint32 chkp_num);
extern void backend_set_autonomous_level(CheckpointState *state, uint32 level);
extern bool tbl_data_exists(ORelOids *oids);
extern bool tree_build_on_disk(ORelOids oids, OIndexType type,
							   OCompress compress);
extern void evictable_tree_init(BTreeDescr *desc, bool init_shmem,
								bool *was_evicted);
extern void checkpointable_tree_init(BTreeDescr *desc, bool init_shmem,
									 bool *was_evicted);
extern void checkpointable_tree_free(BTreeDescr *desc);
extern void systrees_modify_start(void);
extern void systrees_modify_end(bool any_wal);
extern void systrees_lock_callback(UndoLogType undoType,
								   UndoLocation location,
								   UndoStackItem *baseItem, OXid oxid,
								   OUndoCallbackStage stage, bool changeCountsValid);
extern void write_to_xids_queue(XidFileRec *rec);
extern void write_xid_binding_to_xids_queue(OXid oxid, TransactionId heapXid,
											TransactionId logicalXid);
void		checkpoint_write_rewind_item(RewindItem *rewindItem);

#endif							/* __CHECKPOINT_H__ */
