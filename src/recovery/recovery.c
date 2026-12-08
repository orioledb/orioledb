/*-------------------------------------------------------------------------
 *
 * recovery.c
 *		General routines for orioledb recovery.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/recovery/recovery.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "orioledb.h"

#include "btree/btree.h"
#include "btree/io.h"
#include "btree/modify.h"
#include "btree/page_chunks.h"
#include "btree/undo.h"
#include "catalog/free_extents.h"
#include "catalog/indices.h"
#include "catalog/o_indices.h"
#include "catalog/o_sys_cache.h"
#include "catalog/o_tables.h"
#include "catalog/o_tablespaces.h"
#include "checkpoint/checkpoint.h"
#include "checkpoint/control.h"
#include "recovery/recovery.h"
#include "recovery/internal.h"
#include "recovery/safe_recovery.h"
#include "recovery/wal.h"
#include "recovery/wal_partial.h"
#include "recovery/wal_reader.h"
#include "replication/walreceiver.h"
#include "storage/itemptr.h"
#include "storage/copydir.h"
#include "tableam/descr.h"
#include "tableam/operations.h"
#include "tableam/tree.h"
#include "transam/oxid.h"
#include "transam/undo.h"
#include "tuple/slot.h"
#include "utils/dsa.h"
#include "utils/elog.h"
#include "utils/inval.h"
#include "utils/page_pool.h"
#include "utils/stopevent.h"
#include "utils/syscache.h"
#include "workers/interrupt.h"

#include "access/hash.h"
#include "access/xlog_internal.h"
#include "access/xlogrecovery.h"
#include "access/xlogutils.h"
#include "lib/ilist.h"
#include "lib/pairingheap.h"
#include "miscadmin.h"
#include "postmaster/postmaster.h"
#include "postmaster/startup.h"
#include "pgstat.h"
#include "replication/message.h"
#include "storage/fd.h"
#include "storage/ipc.h"
#include "storage/shm_mq.h"
#include "storage/standby.h"
#include "storage/lmgr.h"
#include "utils/memdebug.h"
#include "utils/memutils.h"
#include "utils/typcache.h"
#include "catalog/pg_database.h"
#include "catalog/pg_tablespace_d.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

static pg_atomic_uint64 *recovery_main_retain_ptr;
static pg_atomic_uint64 *recovery_index_next_pos;
static OBTreeModifyCallbackAction recovery_delete_primary_callback(BTreeDescr *descr,
																   OTuple tup, OTuple *newtup,
																   OXid oxid, OTupleXactInfo xactInfo,
																   UndoLocation location, RowLockMode *lock_mode,
																   BTreeLocationHint *hint,
																   void *arg);
static OBTreeModifyCallbackAction recovery_delete_deleted_primary_callback(BTreeDescr *descr,
																		   OTuple tup, OTuple *newtup,
																		   OXid oxid, OTupleXactInfo xactInfo,
																		   BTreeLeafTupleDeletedStatus deleted,
																		   UndoLocation location, RowLockMode *lock_mode,
																		   BTreeLocationHint *hint,
																		   void *arg);
static OBTreeModifyCallbackAction recovery_delete_deleted_overwrite_callback(BTreeDescr *descr,
																			 OTuple tup, OTuple *newtup,
																			 OXid oxid, OTupleXactInfo xactInfo,
																			 BTreeLeafTupleDeletedStatus deleted,
																			 UndoLocation location, RowLockMode *lock_mode,
																			 BTreeLocationHint *hint,
																			 void *arg);
static void worker_send_msg(int worker_id, Pointer msg, uint64 msg_size);
static void worker_queue_flush(int worker_id);
static void recovery_send_leader_oids(ORelOids oids, OIndexNumber ix_num,
									  uint32 o_table_version,
									  ORelOids old_oids, uint32 old_o_table_version,
									  bool isrebuild);
static void workers_send_finish(bool send_to_idx_pool);
static XLogRecPtr recovery_get_retain_ptr(void);
static void track_applied_record(XLogRecPtr start);
static void flush_requested_worker_queues(void);

/*
 * Recovery worker state in pool.
 */
typedef struct
{
	/* Pointer to the worker queue */
	shm_mq_handle *queue;
	char		queue_buf[RECOVERY_QUEUE_BUF_SIZE];
	int			queue_buf_len;
	/* Number of queue messages sent, see RecoveryAppliedRing */
	uint64		sentChunks;
	/* Current oids */
	ORelOids	oids;
	/* Current oxid */
	OXid		oxid;
	/* Current index type */
	OIndexType	type;
	/* Handle for the worker */
	BackgroundWorkerHandle *handle;
} RecoveryWorkerState;

static RecoveryWorkerState *workers_pool;

/*
 * WAL records whose changes the workers may not have applied yet, oldest
 * first.  A checkpoint taken during recovery must not pin replay past such a
 * record: a worker can still change a page after the checkpoint has written
 * it, and a restart would not replay the change.
 *
 * The leader counts the queue messages it sends to each worker, and a worker
 * counts the messages it has applied in full.  An entry holds the start of a
 * record and, per worker, how many messages carry its changes.  The record is
 * applied once every worker has applied that many.  Changes still in the
 * leader's buffer count as the message the buffer will become.
 */
#define RECOVERY_APPLIED_RING_SIZE 1024

typedef struct
{
	XLogRecPtr	start;
	uint64		targets[FLEXIBLE_ARRAY_MEMBER];
} RecoveryAppliedEntry;

typedef struct
{
	slock_t		lock;
	int			nworkers;
	int			head;
	int			count;
	/* A checkpoint waits for the changes in the leader's buffers */
	pg_atomic_uint32 flushRequested;
	/* RecoveryAppliedEntry array, uint64 for its alignment */
	uint64		entries[FLEXIBLE_ARRAY_MEMBER];
} RecoveryAppliedRing;

static RecoveryAppliedRing *applied_ring;
static Size applied_entry_size;
static uint64 *applied_last_targets;

/* Inside code that fills or sends the workers' queue buffers */
static int	queue_buf_busy = 0;

static Size
applied_ring_entry_size(void)
{
	return MAXALIGN(add_size(offsetof(RecoveryAppliedEntry, targets),
							 mul_size(sizeof(uint64),
									  recovery_pool_size_guc + recovery_idx_pool_size_guc)));
}

static inline RecoveryAppliedEntry *
applied_ring_entry(int i)
{
	return (RecoveryAppliedEntry *) ((char *) applied_ring->entries +
									 (Size) (i % RECOVERY_APPLIED_RING_SIZE) * applied_entry_size);
}

typedef struct
{
	ORelOids	oids;			/* hash table key */
	uint64		position;
} RecoveryIdxBuildQueueState;

/*
 * Recovery transaction state.
 */
typedef struct
{
	OXid		oxid;			/* hash table key */

	TransactionId xid;			/* builtin transaction identifier for joint
								 * commit */
	TransactionId logicalXid;	/* first OrioleDB logical xid seen for this
								 * oxid */

	bool		needs_wal_flush;
	UndoLocation retain_locs[(int) UndoLogsCount];
	UndoStackLocations undo_stacks[(int) UndoLogsCount];
	dlist_head	checkpoint_undo_stacks;
	CommitSeqNo csn;
	XLogRecPtr	ptr;

	bool		in_finished_list;
	bool		in_joint_commit_list;
	bool		in_retain_undo_heaps[(int) UndoLogsCount];
	bool		needs_feedback;

	dlist_node	joint_commit_list_node;
	dlist_node	finished_list_node;
	pairingheap_node retain_undo_ph_nodes[(int) UndoLogsCount];
	pairingheap_node xmin_ph_node;

	/* is any system tree modified by oxid */
	bool		systree_modified;
	/* is typecache invalidation needed after this transaction */
	bool		invalidate_typcache;

	/*
	 * meta window open: this xid replayed WAL_REC_O_TABLES_META_LOCK and not
	 * yet its matching WAL_REC_O_TABLES_META_UNLOCK.  The enclosed
	 * O_TABLES/O_INDICES modifies are applied in place.  With the fuzzy
	 * sys-tree checkpoint, recovery can legitimately start past a window's
	 * META_LOCK (its sys-tree changes already fully in the checkpoint image);
	 * handle_o_tables_meta_unlock() uses this flag to tell that case apart
	 * from a window whose META_LOCK it did see, and skips the (already
	 * unnecessary) descriptor reconciliation for the former.
	 */
	bool		o_tables_meta_locked;
	/* is provided by checkpoint xids file */
	bool		checkpoint_xid;
	/* is started from wal stream */
	bool		wal_xid;

	/*
	 * Replay applied an INSERT/UPDATE/DELETE/REINSERT on behalf of this
	 * transaction.  These are exactly the records that set
	 * local_wal.has_material_changes on the primary, and therefore exactly
	 * the ones that guarantee it wrote a finish record -- see the floor
	 * branch of recovery_finish().
	 */
	bool		wal_modify;
	/* usage map */
	bool	   *used_by;
} RecoveryXidState;

#define RetainUndoNodeGetRecoveryXidState(node, undoType) \
	((RecoveryXidState *) ((Pointer) (node) - \
		offsetof(RecoveryXidState, retain_undo_ph_nodes) - \
		sizeof(pairingheap_node) * (int) (undoType)))

typedef struct
{
	XidRecKind	kind;
	UndoStackLocations undoStack;
	dlist_node	node;
} CheckpointUndoStack;

#define WORKER_UNDO_TEMP_FILE (ORIOLEDB_DATA_DIR"/recovery_worker_%d.undotmp")
#define MAIN_UNDO_TEMP_FILE (ORIOLEDB_DATA_DIR"/recovery_main.undotmp")

/* worker_id < 0 stands for the startup process */
#define UNDO_TEMP_FILE_NAME(worker_id) \
	((worker_id) < 0 ? pstrdup(MAIN_UNDO_TEMP_FILE) : \
	 psprintf(WORKER_UNDO_TEMP_FILE, (worker_id)))

typedef struct WorkerUndoTempHeader
{
	int			worker_id;
	uint32		num_transactions;
} WorkerUndoTempHeader;

typedef struct WorkerUndoTempEntry
{
	OXid		oxid;
	CommitSeqNo csn;
	UndoStackLocations undoStacks[UndoLogsCount];
	UndoLocation undoRetainLocs[UndoLogsCount];
	uint32		numCheckpointStacks;
	/* How many checkpoint stacks follow */
} WorkerUndoTempEntry;

typedef struct WorkerUndoTempCheckpointStack
{
	XidRecKind	kind;
	UndoStackLocations undoStack;
} WorkerUndoTempCheckpointStack;

PG_FUNCTION_INFO_V1(orioledb_recovery_synchronized);

/*
 * Comparator for undo retain min-heap.
 *
 * See pairingheap.c/pairingheap_comparator description.
 */
static int
retain_undo_pairingheap_cmp(const pairingheap_node *a,
							const pairingheap_node *b,
							void *arg)
{
	int			num = *((int *) arg);
	const RecoveryXidState *l = RetainUndoNodeGetRecoveryXidState(a, num);
	const RecoveryXidState *r = RetainUndoNodeGetRecoveryXidState(b, num);

	if (l->retain_locs[num] < r->retain_locs[num])
		return 1;
	else if (l->retain_locs[num] > r->retain_locs[num])
		return -1;
	else
		return 0;
}

/*
 * Comparator for xmin min-heap.
 *
 * See pairingheap.c/pairingheap_comparator description.
 */
static int
xmin_pairingheap_cmp(const pairingheap_node *a,
					 const pairingheap_node *b,
					 void *arg)
{
	const RecoveryXidState *l = pairingheap_const_container(RecoveryXidState, xmin_ph_node, a);
	const RecoveryXidState *r = pairingheap_const_container(RecoveryXidState, xmin_ph_node, b);

	if (l->oxid < r->oxid)
		return 1;
	else if (l->oxid > r->oxid)
		return -1;
	else
		return 0;
}

/* Current recovery transaction state. */
static RecoveryXidState *cur_recovery_xid_state = NULL;

/* Recovery transaction hash for the current process. */
static HTAB *recovery_xid_state_hash = NULL;

static HTAB *idxbuild_oids_hash = NULL;

/* Queues of undo retain locations */
static pairingheap *retain_undo_queues[(int) UndoLogsCount] =
{
	NULL
};
static int	retain_undo_queue_numbers[(int) UndoLogsCount];

/* Queue of xmin's */
static pairingheap *xmin_queue = NULL;

/*
 * List of locally finished transaction, which aren't yet knows as finished
 * for every recovery process.
 */
static dlist_head finished_list;

/*
 * List of transactions waiting for joint commit with builtin transaction.
 */
static dlist_head joint_commit_list;

/* orioledb checkpoint number from which we start recovery */
static uint32 startup_chkp_num;

/* is recovery main process has error */
static bool unexpected_worker_detach = false;

/*
 * How long worker_queue_flush() sleeps between asking whether the worker it
 * is waiting for is still alive.  Short enough that a shutdown is not
 * noticeably delayed, long enough that the question is never asked often.
 */
#define RECOVERY_QUEUE_FLUSH_WAIT_MS 100L

/* PostgreSQL 17 generated the wait event names, and renamed this one. */
#if PG_VERSION_NUM >= 170000
#define O_WAIT_EVENT_MQ_SEND WAIT_EVENT_MESSAGE_QUEUE_SEND
#else
#define O_WAIT_EVENT_MQ_SEND WAIT_EVENT_MQ_SEND
#endif

/*
 * True if current process is a recovery process (worker or master).
 */
static bool iam_recovery = false;

/*
 * In-flight oxids that recovery_finish() aborted in memory.  These were left
 * COMMITSEQNO_INPROGRESS at end-of-redo with no COMMIT/ROLLBACK on the wire,
 * so a streaming standby cannot resolve them on its own.  Captured here for
 * the after-checkpoint hook to flush as WAL_REC_ROLLBACK once
 * LocalSetXLogInsertAllowed() has run (issue #876).
 */
typedef struct
{
	OXid		oxid;
	TransactionId xid;
	TransactionId logicalXid;
} RecoveryFinishAbortedOxid;

static RecoveryFinishAbortedOxid *recovery_finish_aborted_oxids = NULL;
static int	recovery_finish_aborted_count = 0;
static int	recovery_finish_aborted_capacity = 0;

/*
 * Undo operations of the in-progress transactions that recovery_finish()
 * aborts in memory are captured (via modify_undo_callback()) so that
 * o_emit_recovery_finish_undo_wal() can re-emit them as a committed cleanup
 * transaction.  In parallel recovery the undo is applied by the worker
 * processes, so the capture buffer lives in shared memory: each worker
 * appends one entry per undo item under a spinlock, and the leader scans it
 * once XLog inserts are allowed again.
 *
 * A bare WAL_REC_ROLLBACK marker replayed on a pg_rewound standby (whose undo
 * log was reset) has no undo to apply and leaves the pre-divergence in-progress
 * rows in place; replaying these committed DELETEs removes them instead.
 */
#define RECOVERY_UNDO_CAPTURE_BUF_SIZE (4 * 1024 * 1024)

typedef struct
{
	slock_t		lock;
	uint64		writeoff;		/* bytes consumed so far */
	bool		overflow;		/* buffer exhausted; capture is incomplete */
} RecoveryUndoCaptureCtl;

typedef struct
{
	ORelOids	tableOids;
	OIndexType	indexType;
	BTreeOperationType action;
	uint8		formatFlags;
	uint32		keyLen;			/* size of the key bytes that follow */
} RecoveryUndoCaptureEntry;

static RecoveryUndoCaptureCtl *recovery_undo_capture_ctl = NULL;
static char *recovery_undo_capture_buf = NULL;

bool		recovery_finish_undo_capturing = false;

/*
 * Current orioledb transaction recovery id
 */
OXid		recovery_oxid = InvalidOXid;

/*
 * Full size of a recovery queue.
 */
uint64		recovery_queue_data_size = 0;

/*
 * The pointer to a first recovery queue.
 */
Pointer		recovery_first_queue = NULL;

/*
 * GUC value, number of recovery workers.
 */
int			recovery_pool_size_guc;
int			recovery_idx_pool_size_guc;

/*
 * GUC value, size of a single recovery queue in KB.
 */
int			recovery_queue_size_guc;

/*
 * Are TOAST trees consistent with primary indices.
 */
bool		toast_consistent = false;

/*
 * Deferred data-log undo application for the fuzzy sys-tree checkpoint's
 * stage-0 window [sysTreesStartPtr, replayStartPtr).
 *
 * A checkpoint xid (one read out of the xids file into checkpoint_undo_stacks)
 * can commit or abort while recovery is still inside stage 0.  Applying its
 * captured data-log (UndoLogRegular/UndoLogRegularPageLevel) undo right there
 * would fetch a data tree descriptor (O_TABLES/O_INDICES) before the sys trees
 * are consistent, which is not allowed.  walk_checkpoint_stacks() therefore
 * parks such an entry on this list instead of applying it; the list is
 * drained -- in FIFO order, so each xid's Regular/RegularPageLevel pair and
 * the cross-xid finish order are preserved -- the moment recovery crosses
 * controlReplayStartPtr, before any forward data record is replayed (see the
 * crossing block in orioledb_redo()).  UndoLogSystem entries are always
 * applied in place: sys-tree undo is exactly what stage 0 is bringing to
 * consistency.  A savepoint record in stage 0 is already reflected in the
 * captured stacks, so walk_checkpoint_stacks() skips it.
 *
 * Leader only: checkpoint_undo_stacks are populated only for worker_id < 0.
 */
typedef struct DeferredCheckpointUndo
{
	OXid		oxid;
	bool		needs_wal_flush;
	XidRecKind	kind;
	UndoStackLocations undoStack;
	CommitSeqNo csn;
	bool		flush_undo_pos;
	dlist_node	node;
} DeferredCheckpointUndo;

static dlist_head deferred_checkpoint_undo;

/*
 * False while recovery is inside the stage-0 sys-tree-consistency window
 * [sysTreesStartPtr, replayStartPtr); flipped true once recovery crosses
 * controlReplayStartPtr and deferred_checkpoint_undo has been drained.
 */
static bool replay_start_reached = false;

/*
 * Pending PK->SK fix-ups, populated from XidRecPendingSkFixup records read
 * out of the xid file at recovery start.  The list is drained once the
 * recovery hits the toast-consistent boundary, at which point every entry
 * is turned into synthesised secondary-index modify records.  See
 * record_pending_sk_fixup() / apply_pending_sk_fixups().
 */
typedef struct PendingSkFixup
{
	OXid		oxid;
	UndoLocation firstLocation;
	UndoLocation lastLocation;
	struct PendingSkFixup *next;
} PendingSkFixup;

static PendingSkFixup *pending_sk_fixups_head = NULL;

static void
record_pending_sk_fixup(OXid oxid, UndoLocation firstLocation,
						UndoLocation lastLocation)
{
	PendingSkFixup *entry;

	entry = (PendingSkFixup *) MemoryContextAlloc(TopMemoryContext,
												  sizeof(*entry));
	entry->oxid = oxid;
	entry->firstLocation = firstLocation;
	entry->lastLocation = lastLocation;
	entry->next = pending_sk_fixups_head;
	pending_sk_fixups_head = entry;
}

/*
 * Rebuild the version of the row an update undo record holds, by following
 * the undo chain of the row from the page down to the record at target.
 * The record may hold a difference from the version above it, and the page
 * may have moved on since.  Returns false if the chain doesn't lead there.
 */
static bool
rebuild_version_from_undo(BTreeDescr *desc, Page page,
						  BTreePageItemLocator *loc, UndoLocation target,
						  OTuple *result)
{
	BTreeLeafTuphdr *pageTuphdr,
				tuphdr;
	OTuple		tuple;
	bool		allocated = false;

	BTREE_PAGE_READ_LEAF_ITEM(pageTuphdr, tuple, page, loc);
	tuphdr = *pageTuphdr;
	(void) find_non_lock_only_undo_record(desc->undoType, &tuphdr);

	while (UndoLocationIsValid(tuphdr.undoLocation) &&
		   tuphdr.undoLocation >= target &&
		   UNDO_REC_EXISTS(desc->undoType, tuphdr.undoLocation))
	{
		bool		isTarget = tuphdr.undoLocation == target;

		if (tuphdr.deleted != BTreeLeafTupleNonDeleted ||
			XACT_INFO_IS_LOCK_ONLY(tuphdr.xactInfo))
		{
			if (isTarget)
				break;
			get_prev_leaf_header_from_undo(desc->undoType, &tuphdr, false);
		}
		else
		{
			OTuple		newer = tuple;

			get_prev_leaf_header_and_tuple_from_undo(desc->undoType, &tuphdr,
													 &tuple,
													 o_btree_len(desc, newer,
																 OTupleLength),
													 0);
			if (allocated)
				pfree(newer.data);
			allocated = true;
			if (isTarget)
			{
				*result = tuple;
				return true;
			}
		}
	}

	if (allocated)
		pfree(tuple.data);
	return false;
}

/*
 * Apply the fix-up owed by one PK undo record at itemLoc: read the record
 * back, locate the current PK tuple, and for every secondary index whose
 * key differs between the pre-image and the post-image, dispatch a
 * synthesised DELETE old / INSERT new pair through the recovery_workers'
 * modify path.  Mirrors apply_tbl_update()'s per-SK logic.
 *
 * Reports the previous record of the owning transaction's undo stack
 * through prevLoc so the caller can walk the rest of the run, and returns
 * false only when the record itself could not be read -- there is nothing
 * behind an unreadable record either, so that ends the walk.  A record
 * that is readable but not ours (the undo stack interleaves other item
 * types) yields true with nothing done.
 */
static bool
apply_one_pending_sk_fixup(OXid entryOxid, UndoLocation itemLoc,
						   UndoLocation *prevLoc)
{
	BTreeModifyUndoStackItem item = {0};
	UndoStackItem header = {0};
	LocationIndex oldTupleSize;
	OTableDescr *descr;
	OIndexDescr *primary;
	OBTreeKeyBound pkKey;
	OTuple		oldTuple;
	OTuple		newTuple;
	OFindPageResult findResult;
	OBTreeFindPageContext context;
	BTreePageItemLocator pageLoc;
	Page		pkPage;
	OTuple		pkOnPage;
	LocationIndex newTupleLen;
	TupleTableSlot *newSlot;
	TupleTableSlot *oldSlot;
	bool		isDiff;
	int			i;

	*prevLoc = InvalidUndoLocation;

	if (!UNDO_REC_EXISTS(UndoLogRegular, itemLoc))
	{
		/* recycled in the meantime; nothing we can do */
		elog(DEBUG2,
			 "pending-SK fix-up: undo record at %X/%X recycled, skipping",
			 (uint32) (itemLoc >> 32), (uint32) itemLoc);
		return false;
	}

	/*
	 * Read the common header on its own: the record may be of any item type,
	 * and only a modify item is as long as a BTreeModifyUndoStackItem.
	 */
	undo_read(UndoLogRegular, itemLoc, sizeof(header), (Pointer) &header);
	*prevLoc = header.prev;
	if (header.type != ModifyUndoItemType &&
		header.type != UpdateDiffUndoItemType)
		return true;
	isDiff = header.type == UpdateDiffUndoItemType;

	undo_read(UndoLogRegular, itemLoc, sizeof(item), (Pointer) &item);

	/*
	 * Only PK modifications carry SK-side obligations; tuple inserts /
	 * updates / deletes are the only relevant actions.
	 */
	if (item.action != BTreeOperationUpdate &&
		item.action != BTreeOperationInsert &&
		item.action != BTreeOperationDelete)
		return true;

	/*
	 * item.oids is the PK index's relation OIDs (make_undo_record stores
	 * desc->oids).  Resolve the table descr through the index descr's
	 * tableOids back-pointer.
	 */
	{
		OIndexDescr *indexDescr;

		indexDescr = o_fetch_index_descr(item.oids, oIndexPrimary,
										 false, NULL);
		if (indexDescr == NULL)
			return true;
		descr = o_fetch_table_descr(indexDescr->tableOids);
	}
	if (descr == NULL || descr->nIndices < 2)
		return true;
	primary = GET_PRIMARY(descr);

	if (isDiff)
	{
		BTreeUpdateDiffUndoStackItem diffItem;

		/*
		 * The pre-image is a difference from the version that replaced it,
		 * and is rebuilt below.  Find the row by the key the record keeps.
		 */
		undo_read(UndoLogRegular, itemLoc, sizeof(diffItem),
				  (Pointer) &diffItem);
		if (diffItem.keyLen == 0 ||
			diffItem.keyLen > item.header.itemSize - sizeof(diffItem))
			return true;
		oldTuple.formatFlags = diffItem.keyFormatFlags;
		oldTuple.data = palloc(diffItem.keyLen);
		undo_read(UndoLogRegular, itemLoc + sizeof(diffItem),
				  diffItem.keyLen, oldTuple.data);
	}
	else
	{
		/* The undo entry stores the pre-image tuple right after the header. */
		oldTupleSize = validate_undo_item_size(item.header.itemSize);
		if (oldTupleSize == 0)
			return true;
		oldTuple.formatFlags = item.tuphdr.formatFlags;
		oldTuple.data = palloc(oldTupleSize);
		undo_read(UndoLogRegular,
				  itemLoc + sizeof(BTreeModifyUndoStackItem),
				  oldTupleSize,
				  oldTuple.data);
	}

	o_btree_load_shmem(&primary->desc);
	O_TUPLE_SET_NULL(newTuple);

	/*
	 * The DELETE undo record stores only the PK key (make_undo_record
	 * extracts the key portion when action == BTreeOperationDelete with
	 * is_tuple=true), which is not enough to derive secondary-index keys.
	 * Look the row up on the PK page: at this point in recovery the leaf
	 * still carries the full tuple data even though tuphdr->deleted is set,
	 * since neither vacuum nor page compaction has reclaimed it yet.
	 *
	 * For INSERT/UPDATE the on-page PK row is the post-image we want to feed
	 * into the SK loop as newSlot.
	 *
	 * For DELETE the on-page row is the row to be removed; we copy it back
	 * into oldTuple so the SK loop can derive the SK key from full attrs.
	 */
	if (item.action == BTreeOperationDelete || isDiff)
	{
		OTuple		keyTuple;

		/* oldTuple currently holds just the PK key.  Build a key bound. */
		keyTuple = oldTuple;
		o_fill_key_bound(primary, keyTuple, BTreeKeyNonLeafKey, &pkKey);
	}
	else
	{
		o_fill_key_bound(primary, oldTuple, BTreeKeyLeafTuple, &pkKey);
	}

	init_page_find_context(&context, &primary->desc,
						   COMMITSEQNO_INPROGRESS,
						   BTREE_PAGE_FIND_MODIFY);
	findResult = find_page(&context, &pkKey, BTreeKeyBound, 0);
	if (findResult != OFindPageResultSuccess)
	{
		pfree(oldTuple.data);
		return true;
	}

	pkPage = O_GET_IN_MEMORY_PAGE(context.items[context.index].blkno);
	pageLoc = context.items[context.index].locator;

	if (!BTREE_PAGE_LOCATOR_IS_VALID(pkPage, &pageLoc))
	{
		unlock_page(context.items[context.index].blkno);
		pfree(oldTuple.data);
		return true;
	}

	BTREE_PAGE_READ_TUPLE(pkOnPage, pkPage, &pageLoc);

	/* Materialise a private copy before releasing the page lock. */
	newTupleLen = o_btree_len(&primary->desc, pkOnPage, OTupleLength);

	if (item.action == BTreeOperationDelete)
	{
		/*
		 * Swap the key-only oldTuple for the full leaf tuple read off the
		 * page; we need full column attrs to derive the SK key.
		 */
		pfree(oldTuple.data);
		oldTuple.formatFlags = pkOnPage.formatFlags;
		oldTuple.data = palloc(newTupleLen);
		memcpy(oldTuple.data, pkOnPage.data, newTupleLen);
	}
	else
	{
		newTuple.formatFlags = pkOnPage.formatFlags;
		newTuple.data = palloc(newTupleLen);
		memcpy(newTuple.data, pkOnPage.data, newTupleLen);
	}

	if (isDiff)
	{
		OTuple		preImage;

		if (!rebuild_version_from_undo(&primary->desc, pkPage, &pageLoc,
									   itemLoc + offsetof(BTreeModifyUndoStackItem, tuphdr),
									   &preImage))
		{
			unlock_page(context.items[context.index].blkno);
			pfree(oldTuple.data);
			pfree(newTuple.data);
			return true;
		}
		pfree(oldTuple.data);
		oldTuple = preImage;
	}

	unlock_page(context.items[context.index].blkno);

	newSlot = descr->newTuple;
	oldSlot = descr->oldTuple;

	/*
	 * INSERT's undo record carries only the PK key (not a full leaf tuple),
	 * so feeding it into oldSlot would expose junk to anything that reads
	 * past the key columns.  Only populate oldSlot when the action actually
	 * has a pre-image -- UPDATE (full tuple from undo) or DELETE (full tuple
	 * we just read off the PK page).
	 */
	if (!O_TUPLE_IS_NULL(newTuple))
		tts_orioledb_store_tuple(newSlot, newTuple, descr,
								 COMMITSEQNO_INPROGRESS, PrimaryIndexNumber,
								 true, NULL);
	if (item.action != BTreeOperationInsert)
		tts_orioledb_store_tuple(oldSlot, oldTuple, descr,
								 COMMITSEQNO_INPROGRESS, PrimaryIndexNumber,
								 true, NULL);

	/*
	 * For each secondary index, DELETE the pre-image entry and INSERT the
	 * post-image entry when they differ.  Same shape as apply_tbl_update() so
	 * workers' overwrite callbacks make these idempotent against any later
	 * WAL records.
	 */
	for (i = 1; i < descr->nIndices; i++)
	{
		OIndexDescr *sk = descr->indices[i];
		OBTreeKeyBound oldSkKey,
					newSkKey;
		BTreeModifyCallbackInfo cbInfo = nullCallbackInfo;
		OTuple		nullTup;
		bool		needDelete = false;
		bool		needInsert = false;

		/* CIC: skip BUILDING secondaries.  See apply_tbl_insert. */
		if (sk->state != OINDEX_STATE_VALID)
			continue;

		O_TUPLE_SET_NULL(nullTup);

		if (item.action == BTreeOperationInsert)
		{
			tts_orioledb_fill_key_bound(newSlot, sk, &newSkKey);
			needInsert = true;
		}
		else if (item.action == BTreeOperationDelete)
		{
			tts_orioledb_fill_key_bound(oldSlot, sk, &oldSkKey);
			needDelete = true;
		}
		else					/* UPDATE */
		{
			int			cmp;

			tts_orioledb_fill_key_bound(oldSlot, sk, &oldSkKey);
			tts_orioledb_fill_key_bound(newSlot, sk, &newSkKey);
			cmp = o_btree_cmp(&sk->desc,
							  (Pointer) &oldSkKey, BTreeKeyBound,
							  (Pointer) &newSkKey, BTreeKeyBound);

			/*
			 * An unchanged key still needs work on a partial index when the
			 * row crosses the predicate through a non-key column: the
			 * pre-image entry has to go, or the post-image entry has to
			 * appear.  The predicate checks below then pick the right one.
			 */
			if (cmp != 0 ||
				o_is_index_predicate_satisfied(sk, oldSlot, sk->econtext) !=
				o_is_index_predicate_satisfied(sk, newSlot, sk->econtext))
			{
				needDelete = true;
				needInsert = true;
			}
		}

		o_btree_load_shmem(&sk->desc);

		if (needDelete &&
			o_is_index_predicate_satisfied(sk, oldSlot, sk->econtext))
		{
			cbInfo.modifyCallback = recovery_delete_overwrite_callback;
			(void) o_btree_modify(&sk->desc, BTreeOperationDelete,
								  nullTup, BTreeKeyNone,
								  (Pointer) &oldSkKey, BTreeKeyBound,
								  entryOxid, COMMITSEQNO_INPROGRESS,
								  RowLockUpdate, NULL, &cbInfo);
		}

		if (needInsert &&
			o_is_index_predicate_satisfied(sk, newSlot, sk->econtext))
		{
			OTuple		newSkTup;

			newSkTup = tts_orioledb_make_secondary_tuple(newSlot, sk, true);
			if (o_btree_len(&sk->desc, newSkTup, OTupleLength)
				<= O_BTREE_MAX_TUPLE_SIZE)
			{
				cbInfo.modifyCallback = recovery_insert_overwrite_callback;
				cbInfo.modifyDeletedCallback = recovery_insert_deleted_overwrite_callback;
				(void) o_btree_modify(&sk->desc, BTreeOperationInsert,
									  newSkTup, BTreeKeyLeafTuple,
									  (Pointer) &newSkKey, BTreeKeyBound,
									  entryOxid, COMMITSEQNO_INPROGRESS,
									  RowLockUpdate, NULL, &cbInfo);
			}
			pfree(newSkTup.data);
		}
	}

	/*
	 * Both slots took ownership of their tuple data via shouldFree=true, so
	 * ExecClearTuple is responsible for the pfree -- don't free the local
	 * OTuple structs again.  For INSERT we never stored oldTuple in the slot,
	 * so its undo-read buffer is still ours to release.
	 */
	ExecClearTuple(newSlot);
	ExecClearTuple(oldSlot);
	if (item.action == BTreeOperationInsert)
		pfree(oldTuple.data);

	return true;
}

/*
 * Fix up every row of one pending run.
 *
 * The checkpoint recorded the run's ends; the rows in between are found by
 * following UndoStackItem.prev back from the last one, since the undo
 * stack of a transaction chains its records in the order they were made.
 * Records of other item types can be interleaved and are stepped over.
 *
 * Walking backwards is what makes the run self-delimiting: the chain is
 * strictly descending and ends at the transaction's first record, so both
 * a first location that never arrived and a chain that was recycled out
 * from under us simply stop the walk early, having already fixed up the
 * newest rows -- the ones a later record cannot repair.
 */
static void
apply_pending_sk_fixup_run(PendingSkFixup *entry)
{
	UndoLocation firstItemLoc;
	UndoLocation itemLoc;

	if (!UndoLocationIsValid(entry->lastLocation))
		return;

	/*
	 * Both ends name the BTreeLeafTuphdr field inside the record (that is
	 * what make_undo_record() hands out); back up to the record itself.
	 */
	itemLoc = entry->lastLocation - offsetof(BTreeModifyUndoStackItem, tuphdr);
	if (UndoLocationIsValid(entry->firstLocation) &&
		entry->firstLocation <= entry->lastLocation)
		firstItemLoc = entry->firstLocation -
			offsetof(BTreeModifyUndoStackItem, tuphdr);
	else
		firstItemLoc = itemLoc;

	for (;;)
	{
		UndoLocation prevLoc;

		if (!apply_one_pending_sk_fixup(entry->oxid, itemLoc, &prevLoc))
			break;
		if (itemLoc <= firstItemLoc)
			break;
		if (!UndoLocationIsValid(prevLoc) || prevLoc >= itemLoc)
			break;
		itemLoc = prevLoc;
	}
}

/*
 * Turn every PendingSkFixup record gathered by record_pending_sk_fixup()
 * into synthesised secondary-index modifications.  Called once, by the
 * master recovery process, at the moment WAL replay first crosses the
 * toast-consistent boundary, so the SK trees catch up to PK before any
 * post-boundary WAL records get applied.
 */
static void
apply_pending_sk_fixups(void)
{
	PendingSkFixup *entry = pending_sk_fixups_head;
	OXid		saved_oxid = recovery_oxid;

	while (entry != NULL)
	{
		PendingSkFixup *next = entry->next;

		recovery_switch_to_oxid(entry->oxid, -1);
		set_oxid_csn(entry->oxid, COMMITSEQNO_INPROGRESS);

		apply_pending_sk_fixup_run(entry);

		pfree(entry);
		entry = next;
	}

	pending_sk_fixups_head = NULL;
	if (OXidIsValid(saved_oxid))
		recovery_switch_to_oxid(saved_oxid, -1);
	else
		recovery_oxid = InvalidOXid;
}

/*
 * Checkpoint requests for flushing undo positions and their completion.
 */
RecoveryUndoLocFlush *recovery_undo_loc_flush;

/*
 * The last xmin we received from primary.
 */
static OXid recovery_xmin = InvalidOXid;

static bool recheck_workers_commit_ptrs = false;

/*
 * Number of successfully finished recovery workers.
 */
pg_atomic_uint32 *worker_finish_count;
pg_atomic_uint32 *idx_worker_finish_count;
pg_atomic_uint32 *worker_ptrs_changes;
RecoveryWorkerPtrs *worker_ptrs;
pg_atomic_uint64 *recovery_ptr;
static pg_atomic_uint64 *recovery_main_retain_ptr;
pg_atomic_uint64 *recovery_finished_list_ptr;
bool	   *recovery_single_process;
bool	   *recovery_safe_process;
pg_atomic_uint64 *recovery_held_ptr;
bool	   *was_in_recovery;
pg_atomic_uint32 *after_recovery_cleaned;

static pg_atomic_uint64 *recovery_index_next_pos;
pg_atomic_uint64 *recovery_index_completed_pos;
ConditionVariable *recovery_index_cv;

/* TransactionId for system trees modification for using in recovery */
TransactionId recoveryHeapTransactionId = InvalidTransactionId;

static void delay_rels_queued_for_idxbuild(ORelOids oids);
static void delay_if_queued_for_idxbuild(void);
static void update_run_xmin(void);
static void free_run_xmin(void);
static bool need_flush_undo_pos(int worker_id);
static void flush_current_undo_stack(void);
static void apply_deferred_checkpoint_undo(void);
static void o_handle_startup_proc_interrupts_hook(void);
static void abort_recovery(RecoveryWorkerState *workers_pool, bool send_to_idx_pool);


static void worker_send_modify(int worker_id, BTreeDescr *desc,
							   RecoveryMsgType recType,
							   OTuple tuple, int tuple_len);
static void workers_send_savepoint(SubTransactionId parentSubId);
static void workers_send_rollback_to_savepoint(XLogRecPtr ptr,
											   SubTransactionId parentSubId);
static void workers_notify_toast_consistent(void);
static void worker_wait_shutdown(RecoveryWorkerState *worker);

static inline void spread_idx_modify(BTreeDescr *desc,
									 RecoveryMsgType recType,
									 OTuple rec);
static void spread_partial_update(BTreeDescr *desc, OTuple payload,
								  int length);

static inline RecoveryMsgType recovery_msg_from_wal_record(WalRecordType rec_type);
static void recovery_send_init(int worker_num);

/*
 * Returns full size of the shared memory needed to recovery.
 */
Size
recovery_shmem_needs(void)
{
	Size		size = 0;

	size = add_size(size, mul_size(CACHELINEALIGN((Size) recovery_queue_size_guc * 1024),
								   recovery_pool_size_guc + recovery_idx_pool_size_guc));
	size = add_size(size, CACHELINEALIGN(sizeof(bool)));
	size = add_size(size, CACHELINEALIGN(sizeof(bool)));
	size = add_size(size, CACHELINEALIGN(sizeof(pg_atomic_uint64)));
	size = add_size(size, CACHELINEALIGN(sizeof(pg_atomic_uint32)));
	size = add_size(size, CACHELINEALIGN(sizeof(pg_atomic_uint32)));
	size = add_size(size, CACHELINEALIGN(sizeof(pg_atomic_uint32)));
	size = add_size(size, CACHELINEALIGN(sizeof(RecoveryUndoLocFlush)));
	size = add_size(size, CACHELINEALIGN(mul_size(sizeof(RecoveryWorkerPtrs),
												  recovery_pool_size_guc + recovery_idx_pool_size_guc)));
	size = add_size(size, CACHELINEALIGN(mul_size(sizeof(pg_atomic_uint64), 3)));
	size = add_size(size, CACHELINEALIGN(sizeof(bool)));
	size = add_size(size, CACHELINEALIGN(sizeof(pg_atomic_uint32)));
	size = add_size(size, CACHELINEALIGN(sizeof(pg_atomic_uint64)));
	size = add_size(size, CACHELINEALIGN(sizeof(pg_atomic_uint64)));
	size = add_size(size, CACHELINEALIGN(sizeof(ConditionVariable)));
	size = add_size(size, CACHELINEALIGN(add_size(offsetof(RecoveryAppliedRing, entries),
												  mul_size(applied_ring_entry_size(),
														   RECOVERY_APPLIED_RING_SIZE))));
	size = add_size(size, CACHELINEALIGN(sizeof(RecoveryUndoCaptureCtl)));
	size = add_size(size, CACHELINEALIGN(RECOVERY_UNDO_CAPTURE_BUF_SIZE));

	return size;
}

/*
 * Initializes recovery shared memory.
 *
 * Must be called after checkpoint_shmem_init() because it initializes
 * startupCommitSeqNo.
 */
void
recovery_shmem_init(Pointer ptr, bool found)
{
	recovery_queue_data_size = (Size) recovery_queue_size_guc * 1024;

	recovery_first_queue = ptr;
	ptr += mul_size(CACHELINEALIGN(recovery_queue_data_size),
					recovery_pool_size_guc + recovery_idx_pool_size_guc);

	recovery_single_process = (bool *) ptr;
	ptr += CACHELINEALIGN(sizeof(bool));

	recovery_safe_process = (bool *) ptr;
	ptr += CACHELINEALIGN(sizeof(bool));

	recovery_held_ptr = (pg_atomic_uint64 *) ptr;
	ptr += CACHELINEALIGN(sizeof(pg_atomic_uint64));

	worker_finish_count = (pg_atomic_uint32 *) ptr;
	ptr += CACHELINEALIGN(sizeof(pg_atomic_uint32));

	idx_worker_finish_count = (pg_atomic_uint32 *) ptr;
	ptr += CACHELINEALIGN(sizeof(pg_atomic_uint32));

	worker_ptrs_changes = (pg_atomic_uint32 *) ptr;
	ptr += CACHELINEALIGN(sizeof(pg_atomic_uint32));

	recovery_undo_loc_flush = (RecoveryUndoLocFlush *) ptr;
	ptr += CACHELINEALIGN(sizeof(RecoveryUndoLocFlush));

	worker_ptrs = (RecoveryWorkerPtrs *) ptr;
	ptr += CACHELINEALIGN(mul_size(sizeof(RecoveryWorkerPtrs), recovery_pool_size_guc + recovery_idx_pool_size_guc));

	recovery_ptr = (pg_atomic_uint64 *) ptr;
	recovery_main_retain_ptr = recovery_ptr + 1;
	recovery_finished_list_ptr = recovery_ptr + 2;

	ptr += CACHELINEALIGN(mul_size(sizeof(pg_atomic_uint64), 3));

	was_in_recovery = (bool *) ptr;
	ptr += CACHELINEALIGN(sizeof(bool));

	after_recovery_cleaned = (pg_atomic_uint32 *) ptr;
	ptr += CACHELINEALIGN(sizeof(pg_atomic_uint32));

	recovery_index_next_pos = (pg_atomic_uint64 *) ptr;
	ptr += CACHELINEALIGN(sizeof(pg_atomic_uint64));

	recovery_index_completed_pos = (pg_atomic_uint64 *) ptr;
	ptr += CACHELINEALIGN(sizeof(pg_atomic_uint64));

	recovery_index_cv = (ConditionVariable *) ptr;
	ptr += CACHELINEALIGN(sizeof(ConditionVariable));

	applied_entry_size = applied_ring_entry_size();
	applied_ring = (RecoveryAppliedRing *) ptr;
	ptr += CACHELINEALIGN(add_size(offsetof(RecoveryAppliedRing, entries),
								   mul_size(applied_entry_size,
											RECOVERY_APPLIED_RING_SIZE)));
	recovery_undo_capture_ctl = (RecoveryUndoCaptureCtl *) ptr;
	ptr += CACHELINEALIGN(sizeof(RecoveryUndoCaptureCtl));

	recovery_undo_capture_buf = (char *) ptr;
	ptr += CACHELINEALIGN(RECOVERY_UNDO_CAPTURE_BUF_SIZE);

	if (!found)
	{
		int			i;

		SpinLockInit(&recovery_undo_capture_ctl->lock);
		recovery_undo_capture_ctl->writeoff = 0;
		recovery_undo_capture_ctl->overflow = false;

		recovery_undo_loc_flush->finishRequestCheckpointNumber = 0;
		recovery_undo_loc_flush->immediateRequestCheckpointNumber = 0;
		recovery_undo_loc_flush->completedCheckpointNumber = UINT32_MAX;
		recovery_undo_loc_flush->recoveryMainCompletedCheckpointNumber = 0;
		SpinLockInit(&recovery_undo_loc_flush->exitLock);
		pg_atomic_init_flag(&recovery_undo_loc_flush->mainHasTempFile);

		pg_atomic_init_u32(worker_finish_count, 0);
		pg_atomic_init_u32(idx_worker_finish_count, 0);
		pg_atomic_init_u32(worker_ptrs_changes, 0);

		for (i = 0; i < recovery_pool_size_guc + recovery_idx_pool_size_guc; i++)
		{
			shm_mq_create(GET_WORKER_QUEUE(i), recovery_queue_data_size);
			pg_atomic_init_u64(&worker_ptrs[i].commitPtr, InvalidXLogRecPtr);
			pg_atomic_init_u64(&worker_ptrs[i].retainPtr, InvalidXLogRecPtr);
			pg_atomic_init_u64(&worker_ptrs[i].appliedChunks, 0);
			worker_ptrs[i].flushedUndoLocCompletedCheckpointNumber = 0;
			pg_atomic_init_flag(&worker_ptrs[i].hasTempFile);
		}
		pg_atomic_init_u64(recovery_ptr, InvalidXLogRecPtr);
		pg_atomic_init_u64(recovery_main_retain_ptr, InvalidXLogRecPtr);
		pg_atomic_init_u64(recovery_finished_list_ptr, InvalidXLogRecPtr);

		*was_in_recovery = false;
		*recovery_safe_process = false;
		pg_atomic_init_u64(recovery_held_ptr, InvalidXLogRecPtr);
		pg_atomic_init_u32(after_recovery_cleaned, 0);

		pg_atomic_init_u64(recovery_index_next_pos, 0);
		pg_atomic_init_u64(recovery_index_completed_pos, 0);
		ConditionVariableInit(recovery_index_cv);

		SpinLockInit(&applied_ring->lock);
		applied_ring->nworkers = 0;
		applied_ring->head = 0;
		applied_ring->count = 0;
		pg_atomic_init_u32(&applied_ring->flushRequested, 0);
	}
}

static void
undo_stack_locations_set_invalid(UndoStackLocations *location)
{
	location->location = InvalidUndoLocation;
	location->subxactLocation = InvalidUndoLocation;
	location->branchLocation = InvalidUndoLocation;
	location->onCommitLocation = InvalidUndoLocation;
}

/*
 * Complain about a read of the xid file that did not deliver what it was
 * asked for.
 *
 * A short read is not an errno condition: FileRead() returns the byte count
 * and leaves errno alone, so "%m" prints whatever the last failing syscall
 * happened to leave behind.  That is how a truncated file came to be
 * reported three different ways by three recovery workers in one log -- "No
 * such file or directory", "Resource temporarily unavailable", "Interrupted
 * system call" -- with the file sitting right there.  Say which it is.
 */
static void
report_short_xid_read(int nbytes, size_t expected, const char *filename,
					  const char *what)
{
	if (nbytes < 0)
		ereport(FATAL,
				(errcode_for_file_access(),
				 errmsg("could not read %s from xid file \"%s\": %m",
						what, filename)));
	else
		ereport(FATAL,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("xid file \"%s\" is too short: reading %s returned %d of %zu bytes",
						filename, what, nbytes, expected)));
}

/*
 * Read information about undo locations of in-progress transactions.
 */
static void
read_xids(int checkpointnum, bool recovery_single, int worker_id)
{
	char	   *xidFilename = psprintf(XID_FILENAME_FORMAT, checkpointnum);
	File		xidFile;
	off_t		offset = 0;
	uint32		count = 0,
				i;
	int			nbytes;

	xidFile = PathNameOpenFile(xidFilename, O_RDONLY | PG_BINARY);
	if (xidFile < 0)
		ereport(FATAL, (errcode_for_file_access(),
						errmsg("could not open xid file %s: %m", xidFilename)));

	nbytes = OFileRead(xidFile, (Pointer) &count, sizeof(count), offset,
					   WAIT_EVENT_SLRU_READ);
	if (nbytes != sizeof(count))
		report_short_xid_read(nbytes, sizeof(count), xidFilename,
							  "record count");
	offset += sizeof(count);

	for (i = 0; i < count; i++)
	{
		RecoveryXidState *state;
		XidFileRec	xidRec = {0};
		bool		found;

		nbytes = OFileRead(xidFile, (Pointer) &xidRec, sizeof(xidRec), offset,
						   WAIT_EVENT_SLRU_READ);
		if (nbytes != sizeof(xidRec))
			report_short_xid_read(nbytes, sizeof(xidRec), xidFilename,
								  psprintf("record %u of %u", i + 1, count));

		advance_oxids(xidRec.oxid);
		state = (RecoveryXidState *) hash_search(recovery_xid_state_hash,
												 &xidRec.oxid,
												 HASH_ENTER,
												 &found);

		if (!found)
		{
			int			j;

			state->xid = InvalidTransactionId;
			state->logicalXid = InvalidTransactionId;
			state->needs_wal_flush = false;
			for (j = 0; j < (int) UndoLogsCount; j++)
				state->retain_locs[j] = InvalidUndoLocation;	/* undo locations are
																 * held by checkpoint */
			state->csn = COMMITSEQNO_INPROGRESS;
			state->ptr = InvalidXLogRecPtr;
			state->in_finished_list = false;
			state->in_joint_commit_list = false;
			state->needs_feedback = false;
			for (j = 0; j < (int) UndoLogsCount; j++)
				state->in_retain_undo_heaps[j] = false;
			memset(state->undo_stacks, 0, sizeof(state->undo_stacks));
			for (j = 0; j < (int) UndoLogsCount; j++)
				undo_stack_locations_set_invalid(&state->undo_stacks[j]);
			dlist_init(&state->checkpoint_undo_stacks);
			if (worker_id < 0)
				pairingheap_add(xmin_queue, &state->xmin_ph_node);

			state->systree_modified = false;
			state->invalidate_typcache = false;
			state->o_tables_meta_locked = false;
			state->checkpoint_xid = true;
			state->wal_xid = false;
			state->wal_modify = false;
			if (!recovery_single && worker_id < 0)
				state->used_by = palloc0((recovery_pool_size_guc + recovery_idx_pool_size_guc) * sizeof(bool));
			else
				state->used_by = NULL;
		}

		if (xidRec.kind == XidRecXids)
		{
			if (!TransactionIdIsValid(state->xid))
				state->xid = xidRec.heapXid;
			if (!TransactionIdIsValid(state->logicalXid))
				state->logicalXid = xidRec.logicalXid;
			offset += sizeof(xidRec);
			continue;
		}

		if (worker_id < 0)
		{
			ODBProcData *curProcData = GET_CUR_PROCDATA();
			CheckpointUndoStack *stack;
			UndoLocation retainUndoLocation;
			XidRecKind	kind = xidRec.kind;

			if ((int) kind < 0 || (int) kind > (int) XidRecXids)
				ereport(FATAL,
						(errcode(ERRCODE_DATA_CORRUPTED),
						 errmsg("corrupted checkpoint xid file: invalid kind %d",
								(int) kind)));

			if (kind == XidRecPendingSkFixup)
			{
				/*
				 * Stash the pending PK->SK fix-up; it will be turned into
				 * synthesised secondary-index modify records once the
				 * recovery hits the toast-consistent boundary.
				 */
				record_pending_sk_fixup(xidRec.oxid,
										XidRecSkFixupFirst(&xidRec),
										XidRecSkFixupLast(&xidRec));
				offset += sizeof(xidRec);
				continue;
			}

			stack = (CheckpointUndoStack *) MemoryContextAlloc(TopMemoryContext,
															   sizeof(CheckpointUndoStack));
			stack->kind = kind;
			stack->undoStack = xidRec.undoLocation;
			dlist_push_tail(&state->checkpoint_undo_stacks, &stack->node);
			set_oxid_csn(xidRec.oxid, COMMITSEQNO_INPROGRESS);

			/*
			 * We will probably need to retain this till the next checkpoint.
			 */
			retainUndoLocation = xidRec.retainLocation;
			if ((int) kind < (int) UndoLogsCount &&
				retainUndoLocation < state->retain_locs[(UndoLogType) kind])
			{
				UndoLogType undoType = (UndoLogType) kind;
				UndoMeta   *undoMeta = get_undo_meta_by_type(undoType);

				if (state->in_retain_undo_heaps[undoType])
					pairingheap_remove(retain_undo_queues[undoType], &state->retain_undo_ph_nodes[undoType]);
				state->retain_locs[undoType] = retainUndoLocation;
				pairingheap_add(retain_undo_queues[undoType], &state->retain_undo_ph_nodes[undoType]);
				state->in_retain_undo_heaps[undoType] = true;

				if (state->retain_locs[undoType] < pg_atomic_read_u64(&curProcData->undoRetainLocations[undoType].transactionUndoRetainLocation))
					pg_atomic_write_u64(&curProcData->undoRetainLocations[undoType].transactionUndoRetainLocation, state->retain_locs[undoType]);

				/*
				 * Keep the paired global frontiers ordered against a
				 * concurrent update_min_undo_locations().
				 */
				SpinLockAcquire(&undoMeta->minUndoLocationsMutex);
				if (state->retain_locs[undoType] < pg_atomic_read_u64(&undoMeta->minProcRetainLocation))
					pg_atomic_write_u64(&undoMeta->minProcRetainLocation, state->retain_locs[undoType]);

				if (state->retain_locs[undoType] < pg_atomic_read_u64(&undoMeta->minProcTransactionRetainLocation))
					pg_atomic_write_u64(&undoMeta->minProcTransactionRetainLocation, state->retain_locs[undoType]);
				Assert(pg_atomic_read_u64(&undoMeta->minProcRetainLocation) <=
					   pg_atomic_read_u64(&undoMeta->minProcTransactionRetainLocation));
				SpinLockRelease(&undoMeta->minUndoLocationsMutex);
			}
		}

		offset += sizeof(xidRec);
	}

	if (worker_id < 0)
		update_run_xmin();
	FileClose(xidFile);
	pfree(xidFilename);
}

/*
 * Apply undo records "hidden" in undo branches.
 *
 * These records are intended to be already aborted.  But checkpointer could
 * "see" tuples which still reference those records.  This routine is du
 */
static void
apply_xids_branches(void)
{
	RecoveryXidState *state;
	HASH_SEQ_STATUS hash_seq;

	hash_seq_init(&hash_seq, recovery_xid_state_hash);
	while ((state = (RecoveryXidState *) hash_seq_search(&hash_seq)) != NULL)
	{
		dlist_iter	iter;

		oxid_needs_wal_flush = state->needs_wal_flush;
		recovery_oxid = state->oxid;

		dlist_foreach(iter, &state->checkpoint_undo_stacks)
		{
			CheckpointUndoStack *stack = dlist_container(CheckpointUndoStack,
														 node,
														 iter.cur);

			if ((int) stack->kind < (int) UndoLogsCount)
			{
				UndoLogType undoType = (UndoLogType) stack->kind;

				set_cur_undo_locations(undoType, stack->undoStack);
				apply_undo_branches(undoType, recovery_oxid);
			}
			else
			{
				uint64		location PG_USED_FOR_ASSERTS_ONLY;

				Assert(!UndoLocationIsValid(stack->undoStack.location));
				Assert(!UndoLocationIsValid(stack->undoStack.branchLocation));
				Assert(!UndoLocationIsValid(stack->undoStack.subxactLocation));
				location = walk_undo_range_with_buf((UndoLogType) ((int) stack->kind - XID_REC_REWIND_TYPES_OFFSET),
													stack->undoStack.onCommitLocation,
													InvalidUndoLocation, recovery_oxid,
													OUndoCallbackStageCommit, NULL, true);
				/* NB rewindItem->oxid is not used in recovery */
				Assert(!UndoLocationIsValid(location));
			}
		}
	}

	oxid_needs_wal_flush = false;
	recovery_oxid = InvalidOXid;
	reset_cur_undo_locations();
	cur_recovery_xid_state = NULL;
}

void
idx_workers_shutdown(void)
{
	int			i;

	workers_send_finish(true);
	for (i = index_build_first_worker; i <= index_build_last_worker; i++)
	{
		worker_wait_shutdown(&workers_pool[i]);
	}

	if (pg_atomic_read_u32(idx_worker_finish_count) != index_build_workers)
		elog(ERROR, "orioledb recovery idx worker died.");
}

void
o_recovery_start_hook(void)
{
	RecoveryWorkerState *state;
	int			i;
	bool		recovery_single;

	before_shmem_exit(recovery_on_proc_exit, (Datum) -1);
	pg_atomic_write_u64(recovery_held_ptr, InvalidXLogRecPtr);
	*recovery_safe_process = safe_recovery_guc;
	recovery_single = *recovery_single_process = IsFatalError() || safe_recovery_guc;
	if (*recovery_safe_process)
	{
		elog(LOG, "orioledb recovery started in safe recovery mode (single-process).");
		safe_recovery_startup();
	}
	else if (recovery_single)
	{
		elog(LOG, "orioledb recovery after fatal error started.  Unable to make multiprocess recovery.");
	}
	else
	{
		elog(LOG, "orioledb recovery started.");
	}

	{
		CheckpointControl control;

		if (get_checkpoint_control_data(&control) &&
			UNPACK_CHECKPOINT_VERSION(control.binaryVersion) > ORIOLEDB_CHECKPOINT_VERSION)
			ereport(FATAL,
					(errmsg("database files are incompatible with server"),
					 errdetail("OrioleDB cluster has checkpoint version %d,"
							   " but the extension supports checkpoint version %d.",
							   UNPACK_CHECKPOINT_VERSION(control.binaryVersion),
							   ORIOLEDB_CHECKPOINT_VERSION),
					 errhint("Upgrade the OrioleDB extension.")));
	}

	startup_chkp_num = checkpoint_state->lastCheckpointNumber;
	recovery_cleanup_old_files(startup_chkp_num, true);

	if (!recovery_single)
	{
		int			finish = recovery_idx_pool_size_guc ? index_build_leader : recovery_last_worker;

		workers_pool = palloc0(sizeof(RecoveryWorkerState) * (finish + 1));

		for (i = recovery_first_worker; i <= finish; i++)
		{
			state = &workers_pool[i];
			shm_mq_set_sender(GET_WORKER_QUEUE(i), MyProc);
			state->type = oIndexInvalid;
			ORelOidsSetInvalid(state->oids);
			state->oxid = InvalidOXid;

			workers_pool[i].handle = recovery_worker_register(i);
			if (workers_pool[i].handle == NULL)
			{
				/*
				 * Not enough slots for background workers.
				 */
				for (i--; i >= 0; i--)
					TerminateBackgroundWorker(workers_pool[i].handle);

				recovery_single = *recovery_single_process = true;
				finish = -1;

				ereport(WARNING,
						(errcode(ERRCODE_CONFIGURATION_LIMIT_EXCEEDED),
						 errmsg("unable to start recovery workers"),
						 errdetail("You must increase max_worker_processes value or decrease orioledb.recovery_pool_size value.  Falling back to recovery in single-process mode.")));

				break;
			}
			state->queue = shm_mq_attach(GET_WORKER_QUEUE(i), NULL, workers_pool[i].handle);
			state->queue_buf_len = 0;
		}
		for (i = recovery_first_worker; i <= finish; i++)
		{
			if (shm_mq_wait_for_attach(workers_pool[i].queue) != SHM_MQ_SUCCESS)
				elog(ERROR, "unable to attach recovery workers to shm queue");
			recovery_send_init(i);
		}

		if (!recovery_single)
		{
			applied_last_targets = palloc0(sizeof(uint64) * (finish + 1));
			SpinLockAcquire(&applied_ring->lock);
			applied_ring->nworkers = finish + 1;
			applied_ring->head = 0;
			applied_ring->count = 0;
			SpinLockRelease(&applied_ring->lock);
		}
	}

/*	if (enable_stopevents)
	{
		wait_for_stopevent_enabled(STOPEVENT_RECOVERY_START);
		STOPEVENT(STOPEVENT_RECOVERY_START, NULL);
	}*/

	recovery_undo_loc_flush->completedCheckpointNumber = 0;

	pg_write_barrier();

	recovery_init(-1);

	if (checkpoint_state->lastCheckpointNumber > 0)
		apply_xids_branches();
	replay_rewind();
}

void
orioledb_redo(XLogReaderState *record)
{
	Pointer		msg_start = (Pointer) XLogRecGetData(record);
	int			msg_len = XLogRecGetDataLen(record);
	bool		recovery_single;

	Assert((XLogRecGetInfo(record) & ~XLR_INFO_MASK) == ORIOLEDB_XLOG_CONTAINER);
	recovery_single = *recovery_single_process;

	/*
	 * Simulate a crash in the middle of replay.  PANIC leaves the control
	 * file pointing at the same checkpoint, so the next start replays this
	 * range again -- which is the window several recovery bugs need and that
	 * no amount of load can be made to hit on purpose.  Test-only; the GUC
	 * defaults to unset.
	 */
#ifdef IS_DEV
	if (unlikely(XLogRecPtrIsValid(debug_recovery_crash_lsn)) &&
		record->ReadRecPtr >= debug_recovery_crash_lsn)
		elog(PANIC, "orioledb.debug_recovery_crash_lsn reached at %X/%X",
			 LSN_FORMAT_ARGS(record->ReadRecPtr));
#endif

	if (unlikely(XLogRecPtrIsValid(replay_until_lsn)))
	{
		/* Scoped to the lifetime of the Startup process. */
		static bool needs_init = true;
		static bool is_stop_lsn_active = true;
		static bool skip_all_future_records = false;

		/* Short circuit: once the flag is set no further work is required */
		if (skip_all_future_records)
		{
			elog(DEBUG4, "OrioleDB recovery skips WAL container [%X/%X-%X/%X]",
				 LSN_FORMAT_ARGS(record->ReadRecPtr),
				 LSN_FORMAT_ARGS(record->ReadRecPtr + msg_len));
			return;
		}

		/* On the first pass we perform all the necessary sanity checks */
		if (unlikely(needs_init))
		{
			needs_init = false;

			if (replay_until_lsn <= checkpoint_state->replayStartPtr)
			{
				is_stop_lsn_active = false;
				ereport(WARNING,
						(errmsg("value for orioledb.replay_until_lsn (%X/%X) "
								"is in the past",
								LSN_FORMAT_ARGS(replay_until_lsn)),
						 errdetail("The last checkpoint redo LSN is %X/%X. The "
								   "orioledb.replay_until_lsn setting will be "
								   "ignored.",
								   LSN_FORMAT_ARGS(checkpoint_state->replayStartPtr)),
						 errhint("Unset the orioledb.replay_until_lsn "
								 "parameter to prevent this warning.")));
			}
		}

		if (unlikely(is_stop_lsn_active &&
					 record->ReadRecPtr >= replay_until_lsn))
		{
			ereport(WARNING,
					(errmsg("OrioleDB recovery has reached LSN %X/%X. "
							"All future OrioleDB transactions will not be "
							"replayed",
							LSN_FORMAT_ARGS(record->ReadRecPtr)),
					 errdetail("orioledb.replay_until_lsn is %X/%X",
							   LSN_FORMAT_ARGS(replay_until_lsn)),
					 errhint("Unset the orioledb.replay_until_lsn parameter to"
							 " prevent warnings on subsequent startups.")));
			skip_all_future_records = true;
			return;
		}

	}


	if (record->ReadRecPtr >= checkpoint_state->controlReplayStartPtr &&
		!replay_start_reached)
	{
		/*
		 * Crossing out of the stage-0 sys-tree-consistency window
		 * [sysTreesStartPtr, replayStartPtr): the sys trees are now
		 * consistent, so data-tree descriptors are assemblable.  Drain the
		 * worker queues up to here (stage 0 dispatches no data modifies, but
		 * this is also the barrier the leader-side undo below needs), then
		 * apply the data-log undo of every checkpoint xid that finished
		 * inside stage 0 -- parked on deferred_checkpoint_undo precisely
		 * because applying it earlier would have fetched a data descriptor
		 * before the sys trees were consistent.  Must run before the first
		 * forward data record is replayed.
		 */
		if (!recovery_single)
			workers_synchronize(record->ReadRecPtr, true);

		apply_deferred_checkpoint_undo();

		replay_start_reached = true;
	}

	if (record->ReadRecPtr >= checkpoint_state->controlToastConsistentPtr && !toast_consistent)
	{
		/*
		 * Before running the PK->SK fix-up pass we need every pre-toast WAL
		 * record to have been applied to PK by the workers, otherwise the PK
		 * state we inspect below is stale.  Drain the worker queues up to the
		 * current point, then process the pending fix-ups, then notify
		 * workers to start applying records on the post-toast (whole-table)
		 * path.
		 */
		if (!recovery_single)
			workers_synchronize(record->ReadRecPtr, true);

		apply_pending_sk_fixups();

		toast_consistent = true;
		if (!recovery_single)
			workers_notify_toast_consistent();
	}

	if (record->ReadRecPtr >= checkpoint_state->controlSysTreesStartPtr)
	{
		bool		ok;

		queue_buf_busy++;
		if (*recovery_safe_process)
			ok = safe_recovery_replay_container(msg_start, msg_start + msg_len,
												record->ReadRecPtr,
												record->EndRecPtr);
		else
			ok = replay_container(msg_start, msg_start + msg_len, recovery_single,
								  record->ReadRecPtr, record->EndRecPtr);
		queue_buf_busy--;
		if (!ok)
		{
			abort_recovery(workers_pool, false);
			elog(ERROR, "orioledb recovery worker failed to replay WAL container.");
		}
		if (!recovery_single)
			track_applied_record(record->ReadRecPtr);
	}

	if (unexpected_worker_detach)
	{
		abort_recovery(workers_pool, false);
		elog(ERROR, "orioledb recovery worker detached unexpectedly.");
	}
}

/*
 * Synchronize recovery workers without finalizing transactions.
 *
 * Called at a recovery-target pause so the replica can serve queries.
 * Workers drain their queues and stay alive, so if recovery resumes
 * via pg_wal_replay_resume() they continue processing new WAL.
 * In-flight transactions are left INPROGRESS: if the replica
 * restarts, the shutdown checkpoint preserves them and the next
 * recovery resolves them when the commit/abort WAL arrives.
 */
void
o_recovery_pause_sync(void)
{
	int			i;
	XLogRecPtr	ptr;
	XLogRecPtr	current_ptr;
	XLogRecPtr	retain_ptr;

	if (!*recovery_single_process)
	{
		workers_synchronize(GetXLogReplayRecPtr(NULL), true);

		recheck_workers_commit_ptrs = true;

		if (unexpected_worker_detach)
			elog(ERROR, "orioledb recovery worker died.");

		for (i = 0; i < recovery_pool_size_guc; i++)
		{
			BgwHandleStatus status;
			pid_t		pid;

			status = GetBackgroundWorkerPid(workers_pool[i].handle, &pid);
			if (status != BGWH_STARTED && status != BGWH_NOT_YET_STARTED)
				elog(ERROR, "orioledb recovery worker died.");
		}

		for (i = 0; i < recovery_pool_size_guc; i++)
			pg_atomic_write_u64(&worker_ptrs[i].retainPtr,
								pg_atomic_read_u64(&worker_ptrs[i].commitPtr));
	}

	update_proc_retain_undo_location(-1);

	ptr = pg_atomic_read_u64(recovery_ptr);
	if (XLogRecPtrIsValid(ptr))
	{
		current_ptr = recovery_get_current_ptr();
		retain_ptr = recovery_get_retain_ptr();

		if (current_ptr != ptr)
			elog(WARNING, "orioledb recovery pause sync: "
				 "current_ptr %X/%X != recovery_ptr %X/%X",
				 LSN_FORMAT_ARGS(current_ptr), LSN_FORMAT_ARGS(ptr));
		if (retain_ptr != ptr)
			elog(DEBUG1, "orioledb recovery pause sync: "
				 "retain_ptr %X/%X != recovery_ptr %X/%X",
				 LSN_FORMAT_ARGS(retain_ptr), LSN_FORMAT_ARGS(ptr));
		Assert(current_ptr == ptr);
	}

}

void
o_recovery_finish_hook(bool cleanup)
{
	RecoveryWorkerState *state;
	int			i,
				num_workers = recovery_idx_pool_size_guc ? recovery_pool_size_guc + 1 : recovery_pool_size_guc;
	bool		recovery_single;

	recovery_single = *recovery_single_process;

	if (*recovery_safe_process)
		safe_recovery_finish(cleanup);

	if (!recovery_single)
	{
		workers_send_finish(false);
		for (i = 0; i < num_workers; i++)
			worker_wait_shutdown(&workers_pool[i]);

		/* The workers have applied everything */
		SpinLockAcquire(&applied_ring->lock);
		applied_ring->count = 0;
		SpinLockRelease(&applied_ring->lock);
	}

	update_proc_retain_undo_location(-1);
	recovery_finish(-1);

	if (!recovery_single)
	{
		for (i = 0; i < num_workers; i++)
		{
			state = &workers_pool[i];
			shm_mq_detach(state->queue);
		}
		pfree(workers_pool);
	}

	/* Release all the locks.  All of them are acquired at statement-level. */
	LockReleaseCurrentOwner(NULL, 0);

	/*
	 * No sense to check worker error state, because shm_mq_sendv() can return
	 * SHM_MQ_DETACHED even if finish message was successfully sent.
	 */
	if (!recovery_single && pg_atomic_read_u32(worker_finish_count) != num_workers)
	{
		elog(ERROR, "orioledb recovery worker died.");
	}

	if (cleanup && remove_old_checkpoint_files)
		recovery_cleanup_old_files(startup_chkp_num, false);

#if PG_VERSION_NUM >= 180000
	if (!IsPostmasterEnvironment)
		o_database_cache_restore_default_locale();
#endif

	elog(LOG, "orioledb recovery finished.");
	recovery_undo_loc_flush->completedCheckpointNumber = UINT32_MAX;
}

static XLogRecPtr
get_workers_commit_ptr(void)
{
	static XLogRecPtr prev_ptr = InvalidXLogRecPtr;
	static uint64 prev_changes = UINT64_MAX;
	uint64		old_changes;

	/* fast check - nothing changed */
	old_changes = pg_atomic_read_u32(worker_ptrs_changes);
	if (old_changes == prev_changes && !recheck_workers_commit_ptrs)
		return prev_ptr;
	recheck_workers_commit_ptrs = false;

	pg_read_barrier();

	/* we need to find a new ptr */
	while (true)
	{
		XLogRecPtr	min_ptr;
		uint64		new_changes;
		int			i;

		min_ptr = pg_atomic_read_u64(&worker_ptrs[0].commitPtr);
		for (i = 1; i < recovery_pool_size_guc; i++)
			min_ptr = Min(min_ptr, pg_atomic_read_u64(&worker_ptrs[i].commitPtr));

		pg_read_barrier();

		new_changes = pg_atomic_read_u32(worker_ptrs_changes);
		if (old_changes != new_changes)
		{
			old_changes = new_changes;
			pg_read_barrier();
			continue;
		}

		prev_changes = new_changes;
		prev_ptr = min_ptr;
		return prev_ptr;
	}
}

/*
 * Returns minimum ptr which is already reached by all recovery workers.
 */
XLogRecPtr
recovery_get_current_ptr(void)
{
	Assert(RecoveryInProgress());

	/* fast check - single process recovery */
	if (*recovery_single_process)
		return pg_atomic_read_u64(recovery_ptr);

	return get_workers_commit_ptr();
}

XLogRecPtr
recovery_get_effective_replay_ptr(void)
{
	XLogRecPtr	ptr,
				finishedPtr;

	if (*recovery_single_process)
		return InvalidXLogRecPtr;

	ptr = pg_atomic_read_u64(recovery_ptr);
	finishedPtr = pg_atomic_read_u64(recovery_finished_list_ptr);
	if (ptr == finishedPtr)
		return InvalidXLogRecPtr;
	else
		return finishedPtr;
}

static bool
applied_entry_done(RecoveryAppliedEntry *entry)
{
	int			i;

	for (i = 0; i < applied_ring->nworkers; i++)
	{
		if (pg_atomic_read_u64(&worker_ptrs[i].appliedChunks) < entry->targets[i])
			return false;
	}
	return true;
}

/*
 * Remember the record the leader has just replayed if it gave the workers
 * anything to apply.  Called before the record's replay is over, so before
 * GetXLogReplayRecPtr() can pass it.
 */
static void
track_applied_record(XLogRecPtr start)
{
	int			nworkers = applied_ring->nworkers;
	uint64	   *targets = palloc(sizeof(uint64) * nworkers);
	RecoveryAppliedEntry *entry;
	bool		changed = false;
	int			i;

	for (i = 0; i < nworkers; i++)
	{
		targets[i] = workers_pool[i].sentChunks +
			(workers_pool[i].queue_buf_len > 0 ? 1 : 0);
		if (targets[i] != applied_last_targets[i])
			changed = true;
	}

	if (changed)
	{
		SpinLockAcquire(&applied_ring->lock);
		while (applied_ring->count > 0 &&
			   applied_entry_done(applied_ring_entry(applied_ring->head)))
		{
			applied_ring->head = (applied_ring->head + 1) % RECOVERY_APPLIED_RING_SIZE;
			applied_ring->count--;
		}

		/* When full, the newest entry covers this record too */
		if (applied_ring->count < RECOVERY_APPLIED_RING_SIZE)
		{
			entry = applied_ring_entry(applied_ring->head + applied_ring->count);
			entry->start = start;
			applied_ring->count++;
		}
		else
			entry = applied_ring_entry(applied_ring->head + applied_ring->count - 1);
		memcpy(entry->targets, targets, sizeof(uint64) * nworkers);
		SpinLockRelease(&applied_ring->lock);

		memcpy(applied_last_targets, targets, sizeof(uint64) * nworkers);
	}
	pfree(targets);
}

/*
 * The position a checkpoint taken during recovery may pin replay to:
 * replayPtr, or the start of the oldest record the workers haven't applied
 * yet if that is earlier.  The caller reads replayPtr first, so a record
 * replayed in between has already been remembered.
 */
XLogRecPtr
recovery_checkpoint_pin(XLogRecPtr replayPtr)
{
	XLogRecPtr	result = replayPtr;
	int			i;

	if (*recovery_single_process)
		return result;

	SpinLockAcquire(&applied_ring->lock);
	for (i = 0; i < applied_ring->count; i++)
	{
		RecoveryAppliedEntry *entry = applied_ring_entry(applied_ring->head + i);

		if (!applied_entry_done(entry))
		{
			result = Min(result, entry->start);
			break;
		}
	}
	SpinLockRelease(&applied_ring->lock);

	return result;
}

/*
 * Wait until a checkpoint taken during recovery can pin replay at or after
 * redoPtr.  Replay after a restart starts no earlier than redoPtr, so changes
 * the workers still owe from before it would be lost.
 *
 * A worker gets ahead on its own unless its changes are still in the leader's
 * buffer, so ask the leader to send them.  No locks may be held here: the
 * startup process can wait for this one to absorb a ProcSignalBarrier.
 */
void
recovery_wait_checkpoint_pin(XLogRecPtr redoPtr)
{
	bool		logged = false;

	while (RecoveryInProgress())
	{
		XLogRecPtr	replayPtr = GetXLogReplayRecPtr(NULL);
		bool		exited = false;
		int			i;

		/* No pin gets past what replay has reached */
		if (recovery_checkpoint_pin(replayPtr) >= Min(redoPtr, replayPtr))
			break;

		for (i = 0; i < applied_ring->nworkers; i++)
		{
			if (!pg_atomic_unlocked_test_flag(&worker_ptrs[i].hasTempFile))
				exited = true;
		}
		if (exited)
			break;

		if (!logged)
		{
			elog(LOG, "orioledb checkpoint waits for recovery workers to apply WAL before %X/%X",
				 LSN_FORMAT_ARGS(redoPtr));
			logged = true;
		}

		pg_atomic_write_u32(&applied_ring->flushRequested, 1);
		WakeupRecovery();
		CHECK_FOR_INTERRUPTS();
		pg_usleep(10000L);
	}
}

/*
 * Send the workers what the leader has buffered if a checkpoint waits for
 * it.  Not while a buffer is being filled or sent.
 */
static void
flush_requested_worker_queues(void)
{
	int			i;

	if (workers_pool == NULL || *recovery_single_process || queue_buf_busy > 0 ||
		pg_atomic_read_u32(&applied_ring->flushRequested) == 0)
		return;

	pg_atomic_write_u32(&applied_ring->flushRequested, 0);
	for (i = 0; i < applied_ring->nworkers; i++)
	{
		if (workers_pool[i].queue_buf_len > 0)
			worker_queue_flush(i);
	}
}

static WalParseResult
recovery_check_version(const WalReaderState *r)
{
	Assert(r);

	if (r->container.version > ORIOLEDB_WAL_VERSION)
	{
		/* Unexpected new WAL record which we cannot read */
		elog(PANIC, "cannot read WAL record of version %u newer than supported %u",
			 r->container.version, ORIOLEDB_WAL_VERSION);

		return WALPARSE_BAD_VERSION;
	}

	/*
	 * If the WAL record is too old just return false and decide not to stop
	 * applying WAL records further.
	 */
	else if (r->container.version < ORIOLEDB_CONTAINER_FLAGS_WAL_VERSION)
		return WALPARSE_BAD_VERSION;

	return WALPARSE_OK;
}

static WalParseResult
recovery_on_container(WalReaderState *r)
{
	if (r->container.flags & WAL_CONTAINER_HAS_XACT_INFO)
		return WALPARSE_STOP;

	return WALPARSE_EOF;		/* Stop parser */
}

static WalParseResult
recovery_on_record(WalReaderState *r, WalRecord *rec)
{
	return WALPARSE_EOF;		/* Stop parser */
}

/*
 * This function is called by the RecoveryStopsHook. It decides whether we want
 * to stop applying WAL records.
 *
 * Returns true if we are stopping, false otherwise.
 */
bool
orioledb_recovery_stops_before_hook(XLogReaderState *record,
									TransactionId *recordXid,
									TimestampTz *recordXtime)
{
	Pointer		startPtr = (Pointer) XLogRecGetData(record);
	Pointer		endPtr = startPtr + XLogRecGetDataLen(record);

	WalParseResult st;

	WalReaderState r = {
		.start = startPtr,
		.end = endPtr,
		.ptr = startPtr,
		.container = {0},
		.ctx = NULL,
		.check_version = recovery_check_version,
		.on_container = recovery_on_container,
		.on_record = recovery_on_record
	};

	/* Currently we consider only recovery_target_time */
	if (recoveryTarget != RECOVERY_TARGET_TIME)
		return false;

	/* If for some reason data is empty just exit */
	if (XLogRecGetDataLen(record) == 0)
		return false;

	st = wal_parse_container(&r, true);

	if (st == WALPARSE_STOP)	/* WAL_CONTAINER_HAS_XACT_INFO is present */
	{
		Assert(r.container.flags & WAL_CONTAINER_HAS_XACT_INFO);

		*recordXid = r.container.xact_info.xid;
		*recordXtime = r.container.xact_info.xactTime;

		if (recoveryTargetInclusive)
			return r.container.xact_info.xactTime > recoveryTargetTime;
		else
			return r.container.xact_info.xactTime >= recoveryTargetTime;
	}

	return false;
}

static XLogRecPtr
recovery_get_retain_ptr(void)
{
	/* fast check - single process recovery */
	if (*recovery_single_process)
	{
		return pg_atomic_read_u64(recovery_ptr);
	}

	/* we need to find a new ptr */
	while (true)
	{
		XLogRecPtr	result;
		int			i;

		result = pg_atomic_read_u64(recovery_main_retain_ptr);
		for (i = 0; i < recovery_pool_size_guc; i++)
			result = Min(result, pg_atomic_read_u64(&worker_ptrs[i].retainPtr));

		return result;
	}
}

/*
 * Returns true if current process is recovery process.
 */
bool
is_recovery_process(void)
{
	return iam_recovery;
}

/*
 * May replay take back a version left by an unfinished transaction?
 *
 * Replay never waits for one: it is serialized, so nobody is going to finish
 * that transaction while the startup process holds still, and the startup
 * process cannot even be cancelled -- the wait degenerates into a spin that
 * never ends and the cluster never opens.
 *
 * A version replay did not apply itself can only have come from a checkpoint
 * image, put there by a transaction that was in flight when the checkpoint
 * captured the page.  The checkpoint names those transactions in its xids
 * file and retains exactly their undo, so both halves of that story are
 * checkable, and both must hold.  Relative to the record being replayed such
 * a version is the future: take it back, and let forward replay put it there
 * again if WAL says so.
 *
 * The undo position is filled in even for an insertion, which has no previous
 * version to point at: it is stored alongside the InvalidUndoLocation flag
 * rather than instead of it.
 */
bool
recovery_can_rollback_conflict(UndoLogType undoType, OXid oxid,
							   UndoLocation undoLocation)
{
	RecoveryXidState *state;
	UndoMeta   *meta;
	UndoLocation location;
	bool		found;

	Assert(is_recovery_process());

	state = hash_search(recovery_xid_state_hash, &oxid, HASH_FIND, &found);
	if (!found || !state->checkpoint_xid)
		return false;

	location = UndoLocationGetValue(undoLocation);
	meta = get_undo_meta_by_type(undoType);

	return location >= pg_atomic_read_u64(&meta->checkpointRetainStartLocation) &&
		location < pg_atomic_read_u64(&meta->checkpointRetainEndLocation);
}

CommitSeqNo
recovery_map_oxid_csn(OXid oxid, bool *found)
{
	RecoveryXidState *state;

	state = hash_search(recovery_xid_state_hash, &oxid, HASH_FIND, found);
	if (*found)
	{
		if (!state->wal_xid)
			return COMMITSEQNO_ABORTED;
		return state->csn;
	}
	return 0;
}


/*
 * Initializes a new recovery process, recovery transaction support.
 */
void
recovery_init(int worker_id)
{
	HASHCTL		ctl;
	RecoveryWorkerState *state;
	int			i;

	/*
	 * Reset the shared undo capture buffer at the start of each recovery.
	 * Only the leader does this; workers are started afterwards.
	 */
	if (worker_id < 0 && recovery_undo_capture_ctl != NULL)
	{
		SpinLockAcquire(&recovery_undo_capture_ctl->lock);
		recovery_undo_capture_ctl->writeoff = 0;
		recovery_undo_capture_ctl->overflow = false;
		SpinLockRelease(&recovery_undo_capture_ctl->lock);
	}

	MemSet(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(OXid);
	ctl.entrysize = sizeof(RecoveryXidState);
	ctl.hcxt = TopMemoryContext;
	recovery_xid_state_hash = hash_create("orioledb recovery xid state hash",
										  16, &ctl,
										  HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	iam_recovery = true;
	for (i = 0; i < (int) UndoLogsCount; i++)
	{
		retain_undo_queue_numbers[i] = i;
		retain_undo_queues[i] = pairingheap_allocate(retain_undo_pairingheap_cmp,
													 &retain_undo_queue_numbers[i]);
	}

	/*
	 * Only the recovery leader maintains the runXmin horizon via xmin_queue;
	 * recovery workers never touch it, so leave it NULL for them.
	 */
	if (worker_id < 0)
		xmin_queue = pairingheap_allocate(xmin_pairingheap_cmp, NULL);
	dlist_init(&finished_list);
	dlist_init(&joint_commit_list);
	dlist_init(&deferred_checkpoint_undo);
	replay_start_reached = false;
	CurTransactionContext = AllocSetContextCreate(TopMemoryContext,
												  "orioledb recovery current transaction context",
												  ALLOCSET_DEFAULT_SIZES);
	TopTransactionContext = AllocSetContextCreate(TopMemoryContext,
												  "orioledb recovery top transaction context",
												  ALLOCSET_DEFAULT_SIZES);
	RelationCacheInitialize();	/* needed for OTableDescr invalidation */
	InitCatalogCache();

	o_set_syscache_hooks();

	/*
	 * Seed recovery_xmin with the checkpoint-era floor *before* read_xids()
	 * runs its first update_run_xmin().  read_xids() pushes runXmin to
	 * nextXid when the on-disk xids file is empty -- which it routinely is on
	 * a streaming standby whose master had only long-running oxids with
	 * modify records buffered in the master backend's private local_wal
	 * (never reaching the wire, hence absent from the standby's recovery xid
	 * hash and its own restartpoint's xids file).  With recovery_xmin left at
	 * InvalidOXid (effectively unbounded), update_run_xmin's Min(...) cap is
	 * ineffective and runXmin / globalXmin sail past the real master floor; a
	 * later WAL_REC_XID(X) + WAL_REC_ROLLBACK(X) then drags globalXmin
	 * backwards.
	 *
	 * Pinning recovery_xmin to checkpointRetainXmin keeps the floor honest
	 * until a WAL commit/rollback record explicitly bumps it (see the Max()
	 * in WAL_REC_COMMIT/ROLLBACK / WAL_REC_JOINT_COMMIT).
	 */
	if (worker_id < 0)
		recovery_xmin = pg_atomic_read_u64(&xid_meta->checkpointRetainXmin);

	if (checkpoint_state->lastCheckpointNumber > 0)
		read_xids(checkpoint_state->lastCheckpointNumber,
				  *recovery_single_process,
				  worker_id);

	if (worker_id < 0)
	{
		HASHCTL		reloid_ctl;

		MemSet(&reloid_ctl, 0, sizeof(reloid_ctl));

		/*
		 * Key by tree identity (datoid, reloid, relnode) only -- spcoid is
		 * excluded so a modify and the queued index build match regardless of
		 * which resolves the tablespace, keeping data applies delayed behind
		 * an in-progress build (else they race into the unbuilt placeholder).
		 */
		reloid_ctl.keysize = offsetof(ORelOids, spcoid);
		reloid_ctl.entrysize = sizeof(RecoveryIdxBuildQueueState);
		reloid_ctl.hcxt = TopMemoryContext;
		idxbuild_oids_hash = hash_create("orioledb recovery index build queue relations hash",
										 16, &reloid_ctl,
										 HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	}

	if (worker_id == index_build_leader)
	{
		workers_pool = palloc0(sizeof(RecoveryWorkerState) * (recovery_idx_pool_size_guc + recovery_pool_size_guc));

		for (i = index_build_first_worker; i <= index_build_last_worker; i++)
		{
			state = &workers_pool[i];
			shm_mq_set_sender(GET_WORKER_QUEUE(i), MyProc);
			state->type = oIndexInvalid;
			ORelOidsSetInvalid(state->oids);
			state->oxid = InvalidOXid;

			workers_pool[i].handle = recovery_worker_register(i);

			if (workers_pool[i].handle == NULL)
			{
				/*
				 * Not enough slots for background workers.
				 */
				for (i--; i >= index_build_first_worker; i--)
					TerminateBackgroundWorker(workers_pool[i].handle);

				recovery_idx_pool_size_guc = 1;

				ereport(WARNING,
						(errcode(ERRCODE_CONFIGURATION_LIMIT_EXCEEDED),
						 errmsg("unable to start recovery workers"),
						 errdetail("You must increase max_worker_processes value or decrease orioledb.recovery_idx_pool_size value. Falling back to index build in single-process mode.")));
			}
			state->queue = shm_mq_attach(GET_WORKER_QUEUE(i), NULL, workers_pool[i].handle);
			state->queue_buf_len = 0;
		}

		for (i = index_build_first_worker; i <= index_build_last_worker; i++)
		{
			if (shm_mq_wait_for_attach(workers_pool[i].queue) != SHM_MQ_SUCCESS)
				elog(ERROR, "unable to attach recovery workers to shm queue");
			recovery_send_init(i);
		}
	}

	HandleStartupProcInterrupts_hook = o_handle_startup_proc_interrupts_hook;
}

static void
walk_checkpoint_stacks(RecoveryXidState *recovery_xid_state, CommitSeqNo csn,
					   SubTransactionId parentSubid,
					   bool flushUndoPos)
{
	dlist_mutable_iter miter;

	oxid_needs_wal_flush = recovery_xid_state->needs_wal_flush;
	recovery_oxid = recovery_xid_state->oxid;

	dlist_foreach_modify(miter, &recovery_xid_state->checkpoint_undo_stacks)
	{
		CheckpointUndoStack *stack = dlist_container(CheckpointUndoStack,
													 node,
													 miter.cur);

		/*
		 * A rollback to savepoint leaves the part of the stack below the
		 * savepoint alive: the transaction can still abort or commit, and
		 * that part must be settled then.
		 */
		bool		keepStack = (COMMITSEQNO_IS_ABORTED(csn) &&
								 parentSubid != InvalidSubTransactionId &&
								 (int) stack->kind < (int) UndoLogsCount);

		/*
		 * A savepoint record below replayStartPtr was applied before the
		 * checkpoint captured this stack, at its very end.  Rolling the stack
		 * back to the savepoint again would reach a later subtransaction with
		 * the same parent, whose changes below replayStartPtr come from the
		 * checkpoint images and are never replayed.  That holds for the
		 * System log too: its abort callbacks delete relation files, which
		 * replay doesn't restore.
		 */
		if (keepStack && !replay_start_reached)
			continue;

		if ((int) stack->kind < (int) UndoLogsCount)
		{
			UndoLogType undoType = (UndoLogType) stack->kind;

			if (!replay_start_reached && undoType != UndoLogSystem)
			{
				/*
				 * Stage-0 finish of a checkpoint xid: park the data-log undo
				 * until the sys trees are consistent.  It is drained at the
				 * controlReplayStartPtr crossing
				 * (apply_deferred_checkpoint_undo). recovery_oxid /
				 * oxid_needs_wal_flush carry this xid's values here (set at
				 * the top of the function), so capture them.
				 */
				DeferredCheckpointUndo *d;

				d = (DeferredCheckpointUndo *)
					MemoryContextAlloc(TopMemoryContext, sizeof(*d));
				d->oxid = recovery_oxid;
				d->needs_wal_flush = oxid_needs_wal_flush;
				d->kind = stack->kind;
				d->undoStack = stack->undoStack;
				d->csn = csn;
				d->flush_undo_pos = flushUndoPos;
				dlist_push_tail(&deferred_checkpoint_undo, &d->node);
			}
			else
			{
				set_cur_undo_locations(undoType, stack->undoStack);
				if (flushUndoPos)
					flush_current_undo_stack();
				if (COMMITSEQNO_IS_ABORTED(csn))
				{
					if (parentSubid == InvalidSubTransactionId)
						apply_undo_stack(undoType, recovery_oxid,
										 NULL, false);
					else
					{
						rollback_to_savepoint(undoType, UndoStackHead,
											  parentSubid, false);
						get_cur_undo_locations(&stack->undoStack, undoType);
					}
				}
				else
				{
					precommit_undo_stack(undoType, recovery_oxid, false);
					on_commit_undo_stack(undoType, recovery_oxid, false);
				}
			}
		}
		if (keepStack)
			continue;
		dlist_delete(miter.cur);
		pfree(stack);
	}
}

/*
 * Drain deferred_checkpoint_undo (see its comment): apply the data-log undo of
 * every checkpoint xid that finished inside stage 0, now that recovery has
 * crossed controlReplayStartPtr and the sys trees are consistent.  Called once
 * from orioledb_redo()'s crossing block, before any forward data record is
 * replayed.
 *
 * walk_checkpoint_stacks() clobbers recovery_oxid / oxid_needs_wal_flush /
 * curUndoLocations[]; this does too, so save and restore them around the drain
 * exactly as the update_run_xmin() caller of walk_checkpoint_stacks() does.
 */
static void
apply_deferred_checkpoint_undo(void)
{
	dlist_mutable_iter miter;
	OXid		saved_recovery_oxid = recovery_oxid;
	bool		saved_oxid_needs_wal_flush = oxid_needs_wal_flush;
	UndoStackLocations saved_undo_locations[(int) UndoLogsCount];
	int			j;

	if (dlist_is_empty(&deferred_checkpoint_undo))
		return;

	for (j = 0; j < (int) UndoLogsCount; j++)
		get_cur_undo_locations(&saved_undo_locations[j], (UndoLogType) j);

	dlist_foreach_modify(miter, &deferred_checkpoint_undo)
	{
		DeferredCheckpointUndo *d = dlist_container(DeferredCheckpointUndo,
													node, miter.cur);
		UndoLogType undoType = (UndoLogType) d->kind;

		recovery_oxid = d->oxid;
		oxid_needs_wal_flush = d->needs_wal_flush;
		set_cur_undo_locations(undoType, d->undoStack);
		if (d->flush_undo_pos)
			flush_current_undo_stack();
		if (COMMITSEQNO_IS_ABORTED(d->csn))
			apply_undo_stack(undoType, recovery_oxid, NULL, false);
		else
		{
			precommit_undo_stack(undoType, recovery_oxid, false);
			on_commit_undo_stack(undoType, recovery_oxid, false);
		}
		dlist_delete(miter.cur);
		pfree(d);
	}

	for (j = 0; j < (int) UndoLogsCount; j++)
		set_cur_undo_locations((UndoLogType) j, saved_undo_locations[j]);
	recovery_oxid = saved_recovery_oxid;
	oxid_needs_wal_flush = saved_oxid_needs_wal_flush;
}

/*
 * Finishes a recovery process, close all recovery transactions.
 */
void
recovery_finish(int worker_id)
{
	bool		flush_undo_pos = need_flush_undo_pos(worker_id);
	RecoveryXidState *cur_state;
	HASH_SEQ_STATUS hash_seq;
	int			i;

	delay_if_queued_for_idxbuild();

	if (cur_recovery_xid_state)
	{
		cur_recovery_xid_state->needs_wal_flush = oxid_needs_wal_flush;
		for (i = 0; i < (int) UndoLogsCount; i++)
		{
			get_cur_undo_locations(&cur_recovery_xid_state->undo_stacks[i],
								   (UndoLogType) i);
			cur_recovery_xid_state->retain_locs[i] = curRetainUndoLocations[i];
		}
		cur_recovery_xid_state = NULL;
	}

	/*
	 * If WAL replay never crossed replayStartPtr -- e.g. nothing was logged
	 * past the checkpoint that pinned it, so orioledb_redo()'s crossing block
	 * never ran -- any data-log undo deferred during stage 0 is still parked,
	 * and the in-progress aborts below would keep deferring into a list
	 * nobody drains.  Recovery replay is over and the sys trees are now
	 * consistent, so drain the deferred undo and stop deferring.  Leader only
	 * (deferred_checkpoint_undo / replay_start_reached are leader state).
	 */
	if (worker_id < 0 && !replay_start_reached)
	{
		apply_deferred_checkpoint_undo();
		replay_start_reached = true;
	}

	/*
	 * While aborting the in-progress transactions below, capture their undo
	 * modify items so o_emit_recovery_finish_undo_wal() can re-emit them as a
	 * committed cleanup transaction.  In parallel recovery the undo is applied
	 * by the worker processes, so every process must capture its own items
	 * into the shared buffer; only the leader later emits the WAL.
	 */
	recovery_finish_undo_capturing = true;

	hash_seq_init(&hash_seq, recovery_xid_state_hash);
	while ((cur_state = (RecoveryXidState *) hash_seq_search(&hash_seq)) != NULL)
	{
		/* window never closed (no UNLOCK replayed): reset the flag */
		cur_state->o_tables_meta_locked = false;

		if (COMMITSEQNO_IS_INPROGRESS(cur_state->csn))
		{
			bool		heap_committed = false;

			oxid_needs_wal_flush = cur_state->needs_wal_flush;
			recovery_oxid = cur_state->oxid;
			for (i = 0; i < (int) UndoLogsCount; i++)
				set_cur_undo_locations((UndoLogType) i, cur_state->undo_stacks[i]);
			if (flush_undo_pos)
				flush_current_undo_stack();

			/*
			 * No finish record ever arrived for this oxid, but it may still
			 * have committed: an oxid born after XACT_EVENT_PRE_COMMIT gets
			 * no finish record of its own, and its verdict is the verdict of
			 * the heap transaction it rode on.  Replay of the clog is
			 * complete by now, so ask it.  Rolling such a transaction back
			 * would undo changes PostgreSQL considers committed.
			 *
			 * Done here rather than from o_xact_redo_hook() on the builtin
			 * commit record: several oxids can share one heap xid, most of
			 * them resolve themselves (possibly through the deferred
			 * finished_list), and settling an already settled oxid again
			 * spins set_oxid_xlog_ptr() forever.  At this point every oxid
			 * still INPROGRESS is one nobody resolved.
			 */
			if (TransactionIdIsValid(cur_state->xid) &&
				TransactionIdDidCommit(cur_state->xid))
			{
				CommitSeqNo csn;

				for (i = 0; i < (int) UndoLogsCount; i++)
					precommit_undo_stack((UndoLogType) i, recovery_oxid, true);
				for (i = 0; i < (int) UndoLogsCount; i++)
					on_commit_undo_stack((UndoLogType) i, recovery_oxid, true);
				set_oxid_csn(recovery_oxid, COMMITSEQNO_COMMITTING);
				csn = pg_atomic_fetch_add_u64(&TRANSAM_VARIABLES->nextCommitSeqNo, 1);
				set_oxid_csn(recovery_oxid, csn);
				walk_checkpoint_stacks(cur_state, csn,
									   InvalidSubTransactionId,
									   flush_undo_pos);
				cur_state->csn = csn;
				heap_committed = true;
				elog(LOG, "OrioleDB recovery committed oxid " UINT64_FORMAT
					 " from the verdict of heap xid %u",
					 recovery_oxid, cur_state->xid);
			}

			if (!heap_committed)
			{
				for (i = 0; i < (int) UndoLogsCount; i++)
					apply_undo_stack((UndoLogType) i, recovery_oxid, NULL, true);
				walk_checkpoint_stacks(cur_state, COMMITSEQNO_ABORTED,
									   InvalidSubTransactionId,
									   flush_undo_pos);

				/*
				 * Remember this oxid so the after-checkpoint hook can emit a
				 * WAL_REC_ROLLBACK for it once XLog inserts are allowed.
				 * Workers don't write WAL: only the main recovery process
				 * does. See issue #876.
				 */
				if (worker_id < 0)
				{
					if (cur_state->oxid >= recovery_xmin)
					{
						MemoryContext oldcxt = MemoryContextSwitchTo(TopMemoryContext);

						if (recovery_finish_aborted_count == recovery_finish_aborted_capacity)
						{
							int			new_cap = recovery_finish_aborted_capacity == 0
								? 16 : recovery_finish_aborted_capacity * 2;

							if (recovery_finish_aborted_oxids == NULL)
								recovery_finish_aborted_oxids =
									palloc(new_cap * sizeof(RecoveryFinishAbortedOxid));
							else
								recovery_finish_aborted_oxids =
									repalloc(recovery_finish_aborted_oxids,
											 new_cap * sizeof(RecoveryFinishAbortedOxid));
							recovery_finish_aborted_capacity = new_cap;
						}
						recovery_finish_aborted_oxids[recovery_finish_aborted_count].oxid =
							cur_state->oxid;
						recovery_finish_aborted_oxids[recovery_finish_aborted_count].xid =
							cur_state->xid;
						recovery_finish_aborted_oxids[recovery_finish_aborted_count].logicalXid =
							cur_state->logicalXid;
						recovery_finish_aborted_count++;
						MemoryContextSwitchTo(oldcxt);
					}
					else
					{
						/*
						 * Below the floor there is nothing to announce: every
						 * observer's xmin is already past this oxid, so no
						 * WAL_REC_ROLLBACK is needed -- and emitting one
						 * would drag a settled horizon backwards
						 * (orioledb/orioledb#889).
						 *
						 * Such an entry can carry wal_xid, contrary to what
						 * this used to assert.  The primary emits WAL_REC_XID
						 * lazily, before the transaction's first record, and
						 * can then finish with no finish record at all:
						 * wal_rollback() discards a local buffer that holds
						 * no material changes.  The floor moves past the oxid
						 * as soon as the next transaction's finish record
						 * reports the primary's advanced runXmin.
						 *
						 * What must still hold is the reason that fast path
						 * was taken: only a modify record sets
						 * has_material_changes, so a transaction whose
						 * changes we replayed cannot have skipped its finish
						 * record. Getting here with wal_modify would mean we
						 * replayed changes for a transaction nobody will ever
						 * resolve.
						 */
						Assert(!cur_state->wal_modify);
					}
				}
			}
		}
		if (cur_state->in_finished_list && COMMITSEQNO_IS_COMMITTED(cur_state->csn) && worker_id < 0)
		{
			set_oxid_csn(cur_state->oxid, COMMITSEQNO_COMMITTING);
			cur_state->csn = pg_atomic_fetch_add_u64(&TRANSAM_VARIABLES->nextCommitSeqNo, 1);
			set_oxid_csn(cur_state->oxid, cur_state->csn);
		}
		if (cur_state->used_by)
			pfree(cur_state->used_by);
	}
	recovery_finish_undo_capturing = false;
	HandleStartupProcInterrupts_hook = NULL;
	hash_destroy(recovery_xid_state_hash);
	recovery_xid_state_hash = NULL;

	if (worker_id < 0)
	{
		hash_destroy(idxbuild_oids_hash);
		idxbuild_oids_hash = NULL;
	}
	for (i = 0; i < (int) UndoLogsCount; i++)
	{
		release_undo_size((UndoLogType) i);
		free_retained_undo_location((UndoLogType) i);
		pairingheap_free(retain_undo_queues[i]);
	}
	if (worker_id < 0)
		pairingheap_free(xmin_queue);

	/*
	 * Do NOT advance runXmin here.  Recovery has just aborted in-flight oxids
	 * in memory; if recovery_finish_aborted_oxids is non-empty, the
	 * after-checkpoint hook will emit a WAL_REC_ROLLBACK for each, stamping
	 * the record's xmin with the current runXmin.  If we advanced runXmin to
	 * nextXid here, the post-recovery checkpoint that runs between
	 * recovery_finish() and o_emit_recovery_finish_rollbacks() would persist
	 * the advanced horizon as control.checkpointRetainXmin, and the standby
	 * would replay that checkpoint before seeing the ROLLBACK records that
	 * justify it.  After the standby's globalXmin slid forward, the ROLLBACK
	 * records would then drag it back across slots already stamped FROZEN,
	 * breaking oxid_get_csn()'s fast-path (orioledb/orioledb#889).
	 * free_run_xmin() is deferred to o_emit_recovery_finish_rollbacks() so
	 * the WAL records and the runXmin advance are atomic with respect to
	 * checkpoint observers.
	 */
	if (worker_id >= 0)
		pg_atomic_write_u64(&worker_ptrs[worker_id].retainPtr,
							pg_atomic_read_u64(&worker_ptrs[worker_id].commitPtr));
	else
		pg_atomic_write_u64(recovery_main_retain_ptr,
							pg_atomic_read_u64(recovery_ptr));

	oxid_needs_wal_flush = false;
	recovery_oxid = InvalidOXid;
	reset_cur_undo_locations();
	MemoryContextDelete(CurTransactionContext);
	MemoryContextDelete(TopTransactionContext);
	TopTransactionContext = NULL;
	CurTransactionContext = NULL;
	iam_recovery = false;

	o_unset_syscache_hooks();
}

/*
 * Emit a WAL_REC_ROLLBACK for every oxid that recovery_finish() aborted in
 * memory.  Called from the after_checkpoint_cleanup_hook at end of recovery,
 * once LocalSetXLogInsertAllowed() has run so XLogInsert is permitted.
 *
 * Without this, streaming standbys that eagerly applied the in-flight txn's
 * modify records hold the oxid INPROGRESS forever, and any later replayed
 * modify targeting the same row spins in o_btree_modify_handle_conflicts
 * (issue #876).
 */

/*
 * Append one undo modify item to the shared capture buffer, so it can be
 * re-emitted as WAL once XLog inserts are allowed again.  Called from
 * modify_undo_callback() (btree/undo.c) while recovery_finish_undo_capturing
 * is set, i.e. while recovery_finish() aborts the in-progress transactions
 * in memory.  In parallel recovery this runs in the worker processes, hence
 * the shared buffer + spinlock.  The key bytes are copied inline so the entry
 * no longer depends on the undo log buffer (which may be recycled).
 */
void
recovery_finish_capture_undo_row(ORelOids tableOids, OIndexType indexType,
								 BTreeOperationType action, uint8 formatFlags,
								 LocationIndex tupleLen, Pointer tupleData)
{
	RecoveryUndoCaptureEntry entry;
	Size		entrySize;
	uint64		off;

	if (!recovery_finish_undo_capturing)
		return;

	if (recovery_undo_capture_ctl == NULL)
		return;

	entry.tableOids = tableOids;
	entry.indexType = indexType;
	entry.action = action;
	entry.formatFlags = formatFlags;
	entry.keyLen = tupleLen;
	entrySize = MAXALIGN(sizeof(RecoveryUndoCaptureEntry) + tupleLen);

	SpinLockAcquire(&recovery_undo_capture_ctl->lock);
	off = recovery_undo_capture_ctl->writeoff;
	if (off + entrySize > RECOVERY_UNDO_CAPTURE_BUF_SIZE)
	{
		recovery_undo_capture_ctl->overflow = true;
		SpinLockRelease(&recovery_undo_capture_ctl->lock);
		return;
	}
	memcpy(recovery_undo_capture_buf + off, &entry, sizeof(entry));
	if (tupleLen > 0)
		memcpy(recovery_undo_capture_buf + off + sizeof(entry), tupleData, tupleLen);
	recovery_undo_capture_ctl->writeoff = off + entrySize;
	SpinLockRelease(&recovery_undo_capture_ctl->lock);
}

/*
 * Re-emit the undo of the in-progress transactions that recovery_finish()
 * aborted as a single committed cleanup transaction: one WAL_REC_XID, a
 * WAL_REC_DELETE per inserted (now-aborted) row, and a WAL_REC_COMMIT.
 *
 * On the just-promoted primary this performs no real btree changes -- the
 * rows were already removed from its btrees by recovery_finish()'s
 * apply_undo_stack() -- the WAL alone is what matters.  pg_rewind reads these
 * DELETEs from the post-divergence WAL and puts their keys into the rewind
 * file; more importantly, the rewound old master has its undo log reset, so
 * the bare WAL_REC_ROLLBACK markers emitted above have no undo to apply and
 * leave the pre-divergence in-progress rows in place.  Replaying these
 * committed DELETEs removes them instead.
 */
void
o_emit_recovery_finish_undo_wal(void)
{
	uint64		off,
				endoff;
	int			nDeletes = 0;
	bool		overflow;
	OXid		cleanupOxid;
	XLogRecPtr	flushPos;

	if (recovery_undo_capture_ctl == NULL)
		return;

	SpinLockAcquire(&recovery_undo_capture_ctl->lock);
	endoff = recovery_undo_capture_ctl->writeoff;
	overflow = recovery_undo_capture_ctl->overflow;
	SpinLockRelease(&recovery_undo_capture_ctl->lock);

	elog(LOG, "orioledb: o_emit_recovery_finish_undo_wal: captured %llu bytes%s",
		 (unsigned long long) endoff, overflow ? " (overflow)" : "");

	/* First pass: count INSERT-on-primary entries we will emit. */
	for (off = 0; off < endoff; )
	{
		RecoveryUndoCaptureEntry *e = (RecoveryUndoCaptureEntry *)
			(recovery_undo_capture_buf + off);
		Size		entrySize = MAXALIGN(sizeof(RecoveryUndoCaptureEntry) + e->keyLen);

		if (e->action == BTreeOperationInsert && e->indexType == oIndexPrimary)
			nDeletes++;
		off += entrySize;
	}

	if (nDeletes == 0)
		return;

	/*
	 * Allocate a fresh oxid for the cleanup transaction but deliberately do
	 * NOT run it through get_current_oxid()/current_oxid_commit(): those would
	 * register the oxid in this primary's xidmap and push runXmin, which jams
	 * the post-recovery checkpoint on the still-in-flight subtransaction oxids
	 * and would desynchronise this primary's horizon from the rewound
	 * standby's.  We only emit WAL here -- the cleanup performs no real btree
	 * changes on this primary -- so, like wal_emit_recovery_finish_rollback(),
	 * we assemble the records by hand and flush, leaving the primary's xid
	 * state untouched.  The standby registers/commits the oxid while replaying
	 * this WAL, advancing its own horizon in lockstep.
	 */
	cleanupOxid = pg_atomic_fetch_add_u64(&xid_meta->nextXid, 1);
	add_xid_wal_record(cleanupOxid, InvalidTransactionId);

	/*
	 * Emit a DELETE per inserted (now-aborted) row directly into the local WAL
	 * buffer.  We cannot use o_fetch_table_descr() here: this runs in the
	 * startup process at end-of-recovery, where the per-process table
	 * descriptor hash is empty.  Instead build a minimal BTreeDescr carrying
	 * the captured table oids and emit the (already key-form) tuple via
	 * add_modify_wal_record(); the standby resolves the table from the
	 * WAL_REC_RELATION record we emit alongside.
	 */
	for (off = 0; off < endoff; )
	{
		RecoveryUndoCaptureEntry *e = (RecoveryUndoCaptureEntry *)
			(recovery_undo_capture_buf + off);
		Size		entrySize = MAXALIGN(sizeof(RecoveryUndoCaptureEntry) + e->keyLen);
		BTreeDescr	bd;
		OTuple		tup;

		if (e->action == BTreeOperationInsert && e->indexType == oIndexPrimary)
		{
			MemSet(&bd, 0, sizeof(bd));
			bd.oids = e->tableOids;
			bd.type = oIndexInvalid;	/* primary: stored as table relation */
			tup.formatFlags = e->formatFlags;
			tup.data = recovery_undo_capture_buf + off + sizeof(*e);
			add_modify_wal_record(WAL_REC_DELETE, &bd, tup,
								  (OffsetNumber) e->keyLen,
								  REPLICA_IDENTITY_DEFAULT,
								  O_TABLE_INVALID_VERSION,
								  O_TABLE_INVALID_VERSION);
		}
		off += entrySize;
	}

	add_finish_wal_record(WAL_REC_COMMIT,
						  pg_atomic_read_u64(&xid_meta->runXmin));
	flushPos = flush_local_wal(false, false);
	set_local_wal_has_material_changes(false);
	if (!XLogRecPtrIsInvalid(flushPos))
		XLogFlush(flushPos);

	elog(LOG, "orioledb: emitted cleanup transaction oxid " UINT64_FORMAT
		 " with %d undo deletes for in-progress transactions aborted by recovery_finish",
		 cleanupOxid, nDeletes);
}

void
o_emit_recovery_finish_rollbacks(void)
{
	int			i;

	for (i = 0; i < recovery_finish_aborted_count; i++)
	{
		OXid		oxid = recovery_finish_aborted_oxids[i].oxid;
		TransactionId xid = recovery_finish_aborted_oxids[i].xid;
		TransactionId logicalXid = recovery_finish_aborted_oxids[i].logicalXid;

		elog(LOG, "orioledb: emitting WAL_REC_ROLLBACK for in-flight oxid " UINT64_FORMAT " xid %u logicalXid %u aborted by recovery_finish",
			 oxid, xid, logicalXid);

		/*
		 * Emit ROLLBACK for the oriole logical xid when present.  For
		 * oriole-first mixed transactions SWITCH_LOGICAL_XID may not have
		 * been emitted before the crash, so the reorder buffer knows the
		 * oriole changes under this xid alone.
		 */
		if (TransactionIdIsValid(logicalXid))
			wal_emit_recovery_finish_rollback(oxid, logicalXid);

		/*
		 * Also emit ROLLBACK for the heap xid when it differs.  In heap-first
		 * mixed transactions SWITCH_LOGICAL_XID made the heap xid the parent
		 * with RBTXN_DISTR_SKIP_CLEANUP, so it won't be cleaned by
		 * ReorderBufferAbortOld and needs an explicit abort.
		 */
		if (TransactionIdIsValid(xid) && xid != logicalXid)
			wal_emit_recovery_finish_rollback(oxid, xid);

		/*
		 * Neither xid is known, e.g. the xid file predates the records that
		 * carry them.  Standbys still hold the oxid in progress, so announce
		 * the rollback by oxid alone.
		 */
		if (!TransactionIdIsValid(xid) && !TransactionIdIsValid(logicalXid))
			wal_emit_recovery_finish_rollback(oxid, InvalidTransactionId);
	}

	/*
	 * Re-emit the undo content of the aborted in-progress transactions as a
	 * committed cleanup transaction, so a pg_rewound standby (whose undo log
	 * is reset) can remove the pre-divergence in-progress rows by replaying
	 * these DELETEs.
	 */
	o_emit_recovery_finish_undo_wal();

	if (recovery_finish_aborted_oxids != NULL)
	{
		pfree(recovery_finish_aborted_oxids);
		recovery_finish_aborted_oxids = NULL;
		recovery_finish_aborted_count = 0;
		recovery_finish_aborted_capacity = 0;
	}

	/*
	 * Now that every WAL_REC_ROLLBACK has been stamped with the
	 * checkpoint-era runXmin, it is safe to lift the horizon to nextXid.
	 * Deferred from recovery_finish() so the post-recovery checkpoint (which
	 * sits between the two phases) observes the original floor and standbys
	 * never see a checkpointRetainXmin that gets out from under the ROLLBACK
	 * records that explain it (orioledb/orioledb#889).
	 */
	free_run_xmin();
}

/*
 * Switches recovery process to other orioledb transaction.
 */
void
recovery_switch_to_oxid(OXid oxid, int worker_id)
{
	int			i;

	if (recovery_oxid != oxid)
	{
		RecoveryXidState *cur_state = cur_recovery_xid_state;
		bool		found;

		if (cur_state)
		{
			cur_state->needs_wal_flush = oxid_needs_wal_flush;
			for (i = 0; i < (int) UndoLogsCount; i++)
			{
				get_cur_undo_locations(&cur_state->undo_stacks[i],
									   (UndoLogType) i);

				if (!UndoLocationIsValid(cur_state->retain_locs[i]) &&
					UndoLocationIsValid(curRetainUndoLocations[i]))
				{
					cur_state->retain_locs[i] = curRetainUndoLocations[i];
					Assert(!cur_recovery_xid_state->in_retain_undo_heaps[i]);
					cur_state->in_retain_undo_heaps[i] = true;
					pairingheap_add(retain_undo_queues[i], &cur_state->retain_undo_ph_nodes[i]);
				}
			}
		}

		recovery_oxid = oxid;
		cur_state = (RecoveryXidState *) hash_search(recovery_xid_state_hash,
													 &oxid,
													 HASH_ENTER,
													 &found);
		cur_state->wal_xid = true;

		if (found)
		{
			oxid_needs_wal_flush = cur_state->needs_wal_flush;
			for (i = 0; i < (int) UndoLogsCount; i++)
			{
				set_cur_undo_locations((UndoLogType) i, cur_state->undo_stacks[i]);
				curRetainUndoLocations[i] = cur_state->retain_locs[i];
			}
		}
		else
		{
			cur_state->xid = InvalidTransactionId;
			cur_state->logicalXid = InvalidTransactionId;
			for (i = 0; i < (int) UndoLogsCount; i++)
			{
				cur_state->retain_locs[i] = InvalidUndoLocation;
				cur_state->in_retain_undo_heaps[i] = false;
			}
			cur_state->csn = COMMITSEQNO_INPROGRESS;
			cur_state->ptr = InvalidXLogRecPtr;
			cur_state->needs_wal_flush = false;
			cur_state->in_finished_list = false;
			cur_state->in_joint_commit_list = false;
			cur_state->needs_feedback = false;

			/*
			 * undo_stacks might be copied into a temp file, so initialize it
			 * with InvalidUndoLocation.
			 */
			memset(cur_state->undo_stacks, 0, sizeof(cur_state->undo_stacks));
			for (i = 0; i < (int) UndoLogsCount; i++)
				undo_stack_locations_set_invalid(&cur_state->undo_stacks[i]);

			dlist_init(&cur_state->checkpoint_undo_stacks);
			oxid_needs_wal_flush = false;
			reset_cur_undo_locations();
			for (i = 0; i < (int) UndoLogsCount; i++)
				curRetainUndoLocations[i] = InvalidUndoLocation;
			if (worker_id < 0)
				pairingheap_add(xmin_queue, &cur_state->xmin_ph_node);
			cur_state->systree_modified = false;
			cur_state->invalidate_typcache = false;
			cur_state->o_tables_meta_locked = false;
			cur_state->checkpoint_xid = false;
			cur_state->wal_modify = false;
			if (worker_id < 0 && !*recovery_single_process)
				cur_state->used_by = palloc0((recovery_pool_size_guc + recovery_idx_pool_size_guc) *
											 sizeof(bool));
			else
				cur_state->used_by = NULL;
		}
		cur_recovery_xid_state = cur_state;
		update_proc_retain_undo_location(worker_id);
	}
}

/*
 * Delete recovery xid item if it's already deleted from both retain undo
 * location heap and finished list.
 */
static void
check_delete_xid_state(RecoveryXidState *state, int worker_id)
{
	int			i;
	bool		in_retain_heaps = false;

	for (i = 0; i < (int) UndoLogsCount; i++)
		if (state->in_retain_undo_heaps[i])
			in_retain_heaps = true;

	if (!in_retain_heaps &&
		!state->in_finished_list &&
		!state->in_joint_commit_list)
	{
		OXid		oxid = state->oxid;
		bool		found;

		if (state->used_by)
			pfree(state->used_by);
		if (worker_id < 0)
		{
			pairingheap_remove(xmin_queue, &state->xmin_ph_node);
			update_run_xmin();
		}
		hash_search(recovery_xid_state_hash, &oxid, HASH_REMOVE, &found);
		Assert(found);
	}
}

static bool
need_flush_undo_pos(int worker_id)
{
	if (worker_id < 0)
	{
		return recovery_undo_loc_flush->recoveryMainCompletedCheckpointNumber <
			recovery_undo_loc_flush->finishRequestCheckpointNumber;
	}
	else
	{
		return worker_ptrs[worker_id].flushedUndoLocCompletedCheckpointNumber <
			recovery_undo_loc_flush->finishRequestCheckpointNumber;
	}
}

static void
flush_current_undo_stack(void)
{
	XidFileRec	rec;
	int			i;

	rec.oxid = recovery_oxid;
	for (i = 0; i < (int) UndoLogsCount; i++)
	{
		rec.kind = (XidRecKind) i;
		get_cur_undo_locations(&rec.undoLocation, (UndoLogType) i);
		rec.retainLocation = curRetainUndoLocations[i];
		write_to_xids_queue(&rec);
	}
}

/*
 * Finishes the current recovery transaction for the current recovery process.
 */
void
recovery_finish_current_oxid(CommitSeqNo csn, XLogRecPtr ptr,
							 int worker_id, bool sync)
{
	OXid		oxid = recovery_oxid;
	bool		flush_undo_pos = need_flush_undo_pos(worker_id);
	int			i;

	Assert(cur_recovery_xid_state != NULL);

	delay_if_queued_for_idxbuild();

	/*
	 * The callbacks below drop the relnodes this transaction left behind, and
	 * once their files are gone there is no going back.  Update the minimum
	 * recovery point to cover this record first, as xact_redo_commit() does
	 * before it drops relation files itself -- and which it does only after
	 * calling us.  Otherwise a crash right after the drop restarts recovery
	 * with an earlier consistency point, and the table rewrite before this
	 * record is rebuilt from the dropped tree. Only a transaction that
	 * changed the system trees drops relnodes.
	 */
	if (worker_id < 0 && cur_recovery_xid_state->systree_modified)
		XLogFlush(ptr);

	if (!COMMITSEQNO_IS_ABORTED(csn) && sync)
	{
		Assert(worker_id < 0);
		if (flush_undo_pos)
			flush_current_undo_stack();
		for (i = 0; i < (int) UndoLogsCount; i++)
			precommit_undo_stack((UndoLogType) i, oxid, true);
		for (i = 0; i < (int) UndoLogsCount; i++)
			on_commit_undo_stack((UndoLogType) i, oxid, true);
		walk_checkpoint_stacks(cur_recovery_xid_state, csn,
							   InvalidSubTransactionId, flush_undo_pos);
		set_oxid_csn(oxid, COMMITSEQNO_COMMITTING);
		csn = pg_atomic_fetch_add_u64(&TRANSAM_VARIABLES->nextCommitSeqNo, 1);
		set_oxid_csn(oxid, csn);
		set_oxid_xlog_ptr(oxid, XLOG_PTR_ALIGN(ptr));
	}
	else if (!COMMITSEQNO_IS_ABORTED(csn) && !sync)
	{
		if (flush_undo_pos)
			flush_current_undo_stack();
		for (i = 0; i < (int) UndoLogsCount; i++)
			precommit_undo_stack((UndoLogType) i, oxid, true);
		for (i = 0; i < (int) UndoLogsCount; i++)
			on_commit_undo_stack((UndoLogType) i, oxid, true);
		walk_checkpoint_stacks(cur_recovery_xid_state, csn,
							   InvalidSubTransactionId, flush_undo_pos);
		cur_recovery_xid_state->in_finished_list = true;
		dlist_push_tail(&finished_list,
						&cur_recovery_xid_state->finished_list_node);
	}
	else
	{
		if (flush_undo_pos)
			flush_current_undo_stack();
		for (i = 0; i < (int) UndoLogsCount; i++)
			apply_undo_stack((UndoLogType) i, oxid, NULL, true);
		walk_checkpoint_stacks(cur_recovery_xid_state, csn,
							   InvalidSubTransactionId, flush_undo_pos);
		if (worker_id < 0)
		{
			if (sync)
			{
				set_oxid_csn(oxid, COMMITSEQNO_ABORTED);
				set_oxid_xlog_ptr(oxid, InvalidXLogRecPtr);
			}
			else
			{
				/*
				 * Postpone transaction abort until it will be aborted by all
				 * the workers.  Otherwise, workers can consider it as
				 * committed due to runXmin.
				 */
				cur_recovery_xid_state->in_finished_list = true;
				dlist_push_tail(&finished_list,
								&cur_recovery_xid_state->finished_list_node);
			}
		}
	}

	cur_recovery_xid_state->csn = csn;
	cur_recovery_xid_state->ptr = ptr;

	/* window never closed (no UNLOCK replayed): reset the flag */
	cur_recovery_xid_state->o_tables_meta_locked = false;

	oxid_needs_wal_flush = false;
	reset_cur_undo_locations();
	recovery_oxid = InvalidOXid;

	for (i = 0; i < (int) UndoLogsCount; i++)
	{
		if (!UndoLocationIsValid(cur_recovery_xid_state->retain_locs[i]) &&
			UndoLocationIsValid(curRetainUndoLocations[i]))
		{
			cur_recovery_xid_state->retain_locs[i] = curRetainUndoLocations[i];
			pairingheap_add(retain_undo_queues[i],
							&cur_recovery_xid_state->retain_undo_ph_nodes[i]);
			cur_recovery_xid_state->in_retain_undo_heaps[i] = true;
		}
		curRetainUndoLocations[i] = InvalidUndoLocation;
	}

	for (i = 0; i < (int) UndoLogsCount; i++)
		release_undo_size((UndoLogType) i);

	/*
	 * The transaction is settled, so it must not be settled a second time by
	 * a builtin commit record naming the same heap xid.  An oxid stays on
	 * joint_commit_list from its WAL_REC_JOINT_COMMIT until the builtin
	 * record arrives, and in that window it can perfectly well reach a finish
	 * record of its own: a subtransaction's joint commit is written long
	 * before the transaction ends, and the transaction may then abort.
	 * Deleting the current node here is safe for the dlist_foreach_modify()
	 * in o_xact_redo_hook(), which is the other caller.
	 */
	if (cur_recovery_xid_state->in_joint_commit_list)
	{
		dlist_delete_from_thoroughly(&joint_commit_list,
									 &cur_recovery_xid_state->joint_commit_list_node);
		cur_recovery_xid_state->in_joint_commit_list = false;
	}

	check_delete_xid_state(cur_recovery_xid_state, worker_id);

	cur_recovery_xid_state = NULL;

	update_proc_retain_undo_location(worker_id);
}

static void
checkpoint_rollback_to_savepoint(SubTransactionId parentSubid)
{
	int			i;

	for (i = 0; i < (int) UndoLogsCount; i++)
		get_cur_undo_locations(&cur_recovery_xid_state->undo_stacks[i],
							   (UndoLogType) i);
	walk_checkpoint_stacks(cur_recovery_xid_state, COMMITSEQNO_ABORTED,
						   parentSubid, false);
	for (i = 0; i < (int) UndoLogsCount; i++)
		set_cur_undo_locations((UndoLogType) i,
							   cur_recovery_xid_state->undo_stacks[i]);
}

void
recovery_savepoint(SubTransactionId parentSubid, int worker_id)
{
	if (worker_id == -1)
		checkpoint_rollback_to_savepoint(parentSubid);

	add_subxact_undo_item(parentSubid);
}

void
recovery_rollback_to_savepoint(SubTransactionId parentSubid, int worker_id)
{
	int			i;

	for (i = 0; i < (int) UndoLogsCount; i++)
		rollback_to_savepoint((UndoLogType) i, UndoStackTail,
							  parentSubid, true);

	if (worker_id == -1)
		checkpoint_rollback_to_savepoint(parentSubid);
}

OBTreeModifyCallbackAction
recovery_insert_primary_callback(BTreeDescr *descr,
								 OTuple tup, OTuple *newtup, OXid oxid,
								 OTupleXactInfo xactInfo,
								 UndoLocation location, RowLockMode *lock_mode,
								 BTreeLocationHint *hint, void *arg)
{
	if (XACT_INFO_WRITTEN_BY(xactInfo, oxid) &&
		o_tuple_get_version(tup) >= o_tuple_get_version(*newtup))
		return OBTreeCallbackActionUndo;
	return OBTreeCallbackActionUpdate;
}

static OBTreeModifyCallbackAction
recovery_delete_primary_callback(BTreeDescr *descr,
								 OTuple tup, OTuple *newtup, OXid oxid,
								 OTupleXactInfo xactInfo,
								 UndoLocation location,
								 RowLockMode *lock_mode,
								 BTreeLocationHint *hint, void *arg)
{
	OTuple	   *key = (OTuple *) arg;

	if (XACT_INFO_WRITTEN_BY(xactInfo, oxid) &&
		o_tuple_get_version(tup) > o_tuple_get_version(*key))
		return OBTreeCallbackActionUndo;

	return OBTreeCallbackActionDelete;
}

OBTreeModifyCallbackAction
recovery_insert_overwrite_callback(BTreeDescr *descr,
								   OTuple tup, OTuple *newtup, OXid oxid,
								   OTupleXactInfo xactInfo,
								   UndoLocation location,
								   RowLockMode *lock_mode,
								   BTreeLocationHint *hint, void *arg)
{
	if (XACT_INFO_WRITTEN_BY(xactInfo, oxid))
		return OBTreeCallbackActionUndo;

	return OBTreeCallbackActionUpdate;
}

OBTreeModifyCallbackAction
recovery_delete_overwrite_callback(BTreeDescr *descr,
								   OTuple tup, OTuple *newtup, OXid oxid,
								   OTupleXactInfo xactInfo,
								   UndoLocation location,
								   RowLockMode *lock_mode,
								   BTreeLocationHint *hint, void *arg)
{
	if (XACT_INFO_WRITTEN_BY(xactInfo, oxid))
		return OBTreeCallbackActionUndo;

	return OBTreeCallbackActionDelete;
}

static OBTreeModifyCallbackAction
recovery_insert_systree_callback(BTreeDescr *descr,
								 OTuple tup, OTuple *newtup, OXid oxid,
								 OTupleXactInfo xactInfo,
								 UndoLocation location, RowLockMode *lock_mode,
								 BTreeLocationHint *hint, void *arg)
{
	return OBTreeCallbackActionUpdate;
}

OBTreeModifyCallbackAction
recovery_insert_deleted_primary_callback(BTreeDescr *descr,
										 OTuple tup, OTuple *newtup, OXid oxid,
										 OTupleXactInfo xactInfo,
										 BTreeLeafTupleDeletedStatus deleted,
										 UndoLocation location, RowLockMode *lock_mode,
										 BTreeLocationHint *hint, void *arg)
{
	if (XACT_INFO_WRITTEN_BY(xactInfo, oxid) &&
		o_tuple_get_version(tup) >= o_tuple_get_version(*newtup))
		return OBTreeCallbackActionUndo;
	return OBTreeCallbackActionUpdate;
}

static OBTreeModifyCallbackAction
recovery_delete_deleted_primary_callback(BTreeDescr *descr,
										 OTuple tup, OTuple *newtup, OXid oxid,
										 OTupleXactInfo xactInfo,
										 BTreeLeafTupleDeletedStatus deleted,
										 UndoLocation location,
										 RowLockMode *lock_mode,
										 BTreeLocationHint *hint, void *arg)
{
	OTuple	   *key = (OTuple *) arg;

	if (XACT_INFO_WRITTEN_BY(xactInfo, oxid) &&
		o_tuple_get_version(tup) > o_tuple_get_version(*key))
		return OBTreeCallbackActionUndo;

	return OBTreeCallbackActionDelete;
}

OBTreeModifyCallbackAction
recovery_insert_deleted_overwrite_callback(BTreeDescr *descr,
										   OTuple tup, OTuple *newtup, OXid oxid,
										   OTupleXactInfo xactInfo,
										   BTreeLeafTupleDeletedStatus deleted,
										   UndoLocation location,
										   RowLockMode *lock_mode,
										   BTreeLocationHint *hint, void *arg)
{
	if (XACT_INFO_WRITTEN_BY(xactInfo, oxid))
		return OBTreeCallbackActionUndo;

	return OBTreeCallbackActionUpdate;
}

static OBTreeModifyCallbackAction
recovery_delete_deleted_overwrite_callback(BTreeDescr *descr,
										   OTuple tup, OTuple *newtup, OXid oxid,
										   OTupleXactInfo xactInfo,
										   BTreeLeafTupleDeletedStatus deleted,
										   UndoLocation location,
										   RowLockMode *lock_mode,
										   BTreeLocationHint *hint, void *arg)
{
	if (XACT_INFO_WRITTEN_BY(xactInfo, oxid))
		return OBTreeCallbackActionUndo;

	return OBTreeCallbackActionDelete;
}

static OBTreeModifyCallbackAction
recovery_insert_deleted_systree_callback(BTreeDescr *descr,
										 OTuple tup, OTuple *newtup, OXid oxid,
										 OTupleXactInfo xactInfo,
										 BTreeLeafTupleDeletedStatus deleted,
										 UndoLocation location, RowLockMode *lock_mode,
										 BTreeLocationHint *hint, void *arg)
{
	return OBTreeCallbackActionUpdate;
}

/*
 * Applies modify recovery record to the BTree.
 */
bool
apply_btree_modify_record(BTreeDescr *tree, RecoveryMsgType type,
						  OTuple ptr, OXid oxid, CommitSeqNo csn)
{
	OBTreeModifyResult modifyResult;
	BTreeModifyCallbackInfo callbackInfo = nullCallbackInfo;
	bool		result;

	callbackInfo.arg = &ptr;

	if (IS_SYS_TREE_OIDS(tree->oids))
	{
		if (type == RecoveryMsgTypeInsert || type == RecoveryMsgTypeUpdate)
		{
			callbackInfo.modifyCallback = recovery_insert_systree_callback;
			callbackInfo.modifyDeletedCallback = recovery_insert_deleted_systree_callback;
		}
	}
	else if (tree->type == oIndexPrimary || tree->type == oIndexToast || tree->type == oIndexBridge)
	{
		if (type == RecoveryMsgTypeInsert || type == RecoveryMsgTypeUpdate)
		{
			callbackInfo.modifyCallback = recovery_insert_primary_callback;
			callbackInfo.modifyDeletedCallback = recovery_insert_deleted_primary_callback;
		}
		else if (type == RecoveryMsgTypeDelete)
		{
			callbackInfo.modifyCallback = recovery_delete_primary_callback;
			callbackInfo.modifyDeletedCallback = recovery_delete_deleted_primary_callback;
		}
	}
	else
	{
		if (type == RecoveryMsgTypeInsert || type == RecoveryMsgTypeUpdate)
		{
			callbackInfo.modifyCallback = recovery_insert_overwrite_callback;
			callbackInfo.modifyDeletedCallback = recovery_insert_deleted_overwrite_callback;
		}
		else if (type == RecoveryMsgTypeDelete)
		{
			callbackInfo.modifyCallback = recovery_delete_overwrite_callback;
			callbackInfo.modifyDeletedCallback = recovery_delete_deleted_overwrite_callback;
		}
	}

	switch (type)
	{
		case RecoveryMsgTypeInsert:
			modifyResult = o_btree_modify(tree, BTreeOperationInsert,
										  ptr, BTreeKeyLeafTuple,
										  NULL, BTreeKeyNone,
										  oxid, csn, RowLockUpdate,
										  NULL, &callbackInfo);
			result = modifyResult == OBTreeModifyResultInserted || modifyResult == OBTreeModifyResultUpdated;
			break;
		case RecoveryMsgTypeUpdate:
			result = o_btree_modify(tree, BTreeOperationInsert,
									ptr, BTreeKeyLeafTuple,
									NULL, BTreeKeyNone,
									oxid, csn, RowLockNoKeyUpdate,
									NULL, &callbackInfo) == OBTreeModifyResultUpdated;
			break;
		case RecoveryMsgTypeDelete:
			result = o_btree_modify(tree, BTreeOperationDelete,
									ptr, BTreeKeyNonLeafKey,
									NULL, BTreeKeyNone, oxid, csn, RowLockUpdate,
									NULL, &callbackInfo) == OBTreeModifyResultDeleted;
			break;
		default:
			Assert(false);
			elog(ERROR, "Wrong recovery record type %d", type);
	}

	return result;
}

void
replay_erase_bridge_item(OIndexDescr *bridge, ItemPointer iptr)
{
	OBTreeFindPageContext context;
	OBTreeKeyBound bound;
	OBtreePageFindItem *item;
	OFindPageResult findResult PG_USED_FOR_ASSERTS_ONLY;
	OTuple		tuple;
	Page		p;

	bound.nkeys = 1;
	bound.n_row_keys = 0;
	bound.row_keys = NULL;
	bound.keys[0].type = TIDOID;
	bound.keys[0].flags = O_VALUE_BOUND_PLAIN_VALUE;
	bound.keys[0].comparator = bridge->fields[0].comparator;
	bound.keys[0].exclusion_fn = NULL;
	bound.keys[0].value = ItemPointerGetDatum(iptr);

	o_btree_load_shmem(&bridge->desc);
	init_page_find_context(&context, &bridge->desc,
						   COMMITSEQNO_INPROGRESS,
						   BTREE_PAGE_FIND_MODIFY);

	findResult = find_page(&context, &bound, BTreeKeyBound, 0);
	Assert(findResult == OFindPageResultSuccess);

	item = &context.items[context.index];
	p = O_GET_IN_MEMORY_PAGE(item->blkno);

	if (!BTREE_PAGE_LOCATOR_IS_VALID(p, &item->locator))
	{
		unlock_page(context.items[context.index].blkno);
		return;
	}

	BTREE_PAGE_READ_TUPLE(tuple, p, &item->locator);

	if (o_btree_cmp(&bridge->desc,
					&bound, BTreeKeyBound,
					&tuple, BTreeKeyLeafTuple) != 0)
	{
		unlock_page(context.items[context.index].blkno);
		return;
	}

	START_CRIT_SECTION();
	page_block_reads(item->blkno);
	page_locator_delete_item(p, &item->locator);
	MARK_DIRTY(&bridge->desc, item->blkno);
	END_CRIT_SECTION();
	unlock_page(context.items[context.index].blkno);
}

/* Insert WAL record always stores one tuple, not a key. */
OTuple
recovery_rec_insert(BTreeDescr *desc, OTuple tuple, bool *allocated, int *size)
{
	*allocated = false;
	*size = o_btree_len(desc, tuple, OTupleLength);
	return tuple;
}

/*
 *  Update WAL record always stores tuples, not keys. For REPLICA_IDENTITY_FULL
 *  new and old tuples, otherwise only new tuple.
 */
OTuple
recovery_rec_update(BTreeDescr *desc, OTuple tuple, bool *allocated, int *size)
{
	*allocated = false;
	*size = o_btree_len(desc, tuple, OTupleLength);
	return tuple;
}

/*
 *  This function should be used for WAL recording for real tables that can be logically replicated.
 *  For them it depends on replica identity what should be contained in wal record: key or full tuple.
 */
OTuple
recovery_rec_delete(BTreeDescr *desc, OTuple tuple, bool *allocated, int *size, char relreplident)
{
	OTuple		key;

	if (relreplident == REPLICA_IDENTITY_FULL)
	{
		*allocated = false;
		*size = o_btree_len(desc, tuple, OTupleLength);
		return tuple;
	}
	else
	{
		key = o_btree_tuple_make_key(desc, tuple, NULL, true, allocated);
		*size = o_btree_len(desc, key, OKeyLength);
		return key;
	}
}

/*
 * This function could be used only for system trees and bridge indices, that could not be logically
 * replicated and can't have replica identity.
 */
OTuple
recovery_rec_delete_key(BTreeDescr *desc, OTuple key, bool *allocated, int *size)
{
	*allocated = false;
	*size = o_btree_len(desc, key, OKeyLength);
	return key;
}

/*
 * Debug method checks is recovery main process and recovery workers
 * transactions is synchronized.
 */
Datum
orioledb_recovery_synchronized(PG_FUNCTION_ARGS)
{
	XLogRecPtr	ptr = pg_atomic_read_u64(recovery_ptr);

	if (!ptr)
		PG_RETURN_BOOL(true);

	if (ptr != recovery_get_current_ptr())
		PG_RETURN_BOOL(false);

	if (ptr != recovery_get_retain_ptr())
		PG_RETURN_BOOL(false);

	WakeupRecovery();

	if (ptr != pg_atomic_read_u64(recovery_finished_list_ptr))
		PG_RETURN_BOOL(false);

	PG_RETURN_BOOL(true);
}

/*
 * Recompute and publish xid_meta->runXmin from the recovery leader's in-flight
 * oxids.
 *
 * Must be called only by the recovery leader (worker_id < 0).  It reads and
 * mutates the leader-only xmin_queue / retain_undo_queues and is the single
 * writer of runXmin during recovery; recovery workers never touch these
 * structures, so calling it from a worker would corrupt the horizon.
 *
 * This is invoked after every transaction finishes and after every
 * recovery_xmin shift, so the published horizon is kept continuously
 * up to date.  There is deliberately no full "scan the whole queue" pass:
 * the queue is a pairing heap with no cheap ordered traversal, so we only
 * ever inspect its top and advance the horizon as far as the current
 * recovery_xmin allows.
 */
static void
update_run_xmin(void)
{
	OXid		xmin;
	int			i;
	bool		found;

	/* Leader-only: xmin_queue is allocated only when worker_id < 0. */
	Assert(xmin_queue != NULL);

	/*
	 * Drain any fast-path-aborted oxids off the top of xmin_queue.  An entry
	 * that is in xmin_queue because the checkpoint's xids file named it
	 * (state->checkpoint_xid) but for which no WAL_REC_XID ever streamed
	 * (!state->wal_xid), and whose oxid lies below recovery_xmin, can only be
	 * a wal_rollback() fast-path abort on the master: the abort wrote no WAL
	 * record and a later WAL_REC_COMMIT/ROLLBACK has since carried the
	 * master's post-abort runXmin past its oxid.  Mark it ABORTED in shmem so
	 * visibility checks see a settled txn rather than the
	 * COMMITSEQNO_INPROGRESS that read_xids() stamped, apply any
	 * checkpoint_undo_stacks the master captured (lock-only undo can be
	 * present even though the abort took the no-WAL fast path), and drop it
	 * from the heap so it stops pinning runXmin.
	 */
	while (!pairingheap_is_empty(xmin_queue))
	{
		RecoveryXidState *state;

		state = pairingheap_container(RecoveryXidState, xmin_ph_node,
									  pairingheap_first(xmin_queue));

		/*
		 * Only oxids strictly below recovery_xmin may be settled here: an
		 * oxid below recovery_xmin is guaranteed finished on the primary
		 * (recovery_xmin tracks the primary's advanced runXmin) and no
		 * further WAL will arrive for it.  The heap top is the smallest oxid,
		 * so once it reaches recovery_xmin there is nothing left to drain --
		 * stop.  We never scan deeper into the heap: it is a pairing heap
		 * with no cheap ordered traversal, and since update_run_xmin() runs
		 * after every transaction finish and recovery_xmin shift, draining
		 * just the eligible prefix each time keeps runXmin continuously up to
		 * date.
		 */
		if (state->oxid >= recovery_xmin)
			break;
		if (!state->checkpoint_xid || state->wal_xid)
			break;

		set_oxid_csn(state->oxid, COMMITSEQNO_ABORTED);

		/*
		 * walk_checkpoint_stacks() clobbers recovery_oxid /
		 * curUndoLocations[] / oxid_needs_wal_flush, but update_run_xmin()
		 * can be re-entered from inside orioledb_redo() (via the
		 * o_handle_startup_proc_interrupts_hook ->
		 * update_proc_retain_undo_location -> check_delete_xid_state path)
		 * while another oxid is being applied -- so save those globals around
		 * the call and put them back.
		 */
		{
			OXid		saved_recovery_oxid = recovery_oxid;
			bool		saved_oxid_needs_wal_flush = oxid_needs_wal_flush;
			UndoStackLocations saved_undo_locations[(int) UndoLogsCount];
			int			j;

			for (j = 0; j < (int) UndoLogsCount; j++)
				get_cur_undo_locations(&saved_undo_locations[j],
									   (UndoLogType) j);

			walk_checkpoint_stacks(state, COMMITSEQNO_ABORTED,
								   InvalidSubTransactionId, false);

			for (j = 0; j < (int) UndoLogsCount; j++)
				set_cur_undo_locations((UndoLogType) j,
									   saved_undo_locations[j]);
			recovery_oxid = saved_recovery_oxid;
			oxid_needs_wal_flush = saved_oxid_needs_wal_flush;
		}

		/*
		 * The entry is a pure checkpoint-only oxid (checkpoint_xid &&
		 * !wal_xid) that has now been settled as ABORTED;
		 * checkpoint_undo_stacks is empty (walk_checkpoint_stacks emptied
		 * it), and in_finished_list / in_joint_commit_list are necessarily
		 * false (those flags are only raised by WAL_REC_COMMIT /
		 * WAL_REC_ROLLBACK / WAL_REC_JOINT_COMMIT processing, which never
		 * touched this oxid).  Tear the entry down fully so nothing --
		 * recovery_finish(), update_proc_retain_undo_location(), or anything
		 * else iterating the hash -- has to consider it again.
		 */
		state->csn = COMMITSEQNO_ABORTED;
		for (i = 0; i < (int) UndoLogsCount; i++)
		{
			if (state->in_retain_undo_heaps[i])
			{
				pairingheap_remove(retain_undo_queues[i],
								   &state->retain_undo_ph_nodes[i]);
				state->in_retain_undo_heaps[i] = false;
			}
		}
		pairingheap_remove(xmin_queue, &state->xmin_ph_node);
		if (state->used_by)
			pfree(state->used_by);
		hash_search(recovery_xid_state_hash, &state->oxid, HASH_REMOVE, &found);
		Assert(found);
	}

	if (!pairingheap_is_empty(xmin_queue))
	{
		RecoveryXidState *state;

		state = pairingheap_container(RecoveryXidState, xmin_ph_node,
									  pairingheap_first(xmin_queue));
		xmin = state->oxid;
	}
	else
	{
		xmin = pg_atomic_read_u64(&xid_meta->nextXid);
	}
	xmin = Min(xmin, recovery_xmin);
	pg_atomic_write_u64(&xid_meta->runXmin, xmin);

	/*
	 * globalXmin must move monotonically forward.  The pre-existing "write
	 * down if xmin < globalXmin" branch existed to publish the checkpoint-era
	 * floor on the first read_xids() call, but checkpoint_shmem_init() now
	 * seeds globalXmin from control.checkpointRetainXmin -- the same floor --
	 * so any later downward move would be a regression we must never publish.
	 * Make monotonicity an explicit invariant instead.
	 */
	Assert(xmin >= pg_atomic_read_u64(&xid_meta->globalXmin));
}

static void
free_run_xmin(void)
{
	OXid		xmin;

	xmin = pg_atomic_read_u64(&xid_meta->nextXid);
	pg_atomic_write_u64(&xid_meta->runXmin, xmin);

	/*
	 * globalXmin is the actual horizon, including any live read-only sessions
	 * that survive a promote -- their oProcData[].xmin can sit well below
	 * nextXid.  Pulling globalXmin down to nextXid here would publish a
	 * horizon higher than the real floor and break MVCC for those sessions.
	 * Leave globalXmin alone; advance_global_xmin() will bring it forward
	 * (only upward) once proc xmins clear.
	 */
	Assert(xmin >= pg_atomic_read_u64(&xid_meta->globalXmin));
}

/*
 * Update process transactionUndoRetainLocation according to the state of
 * retain_undo_queues[undoType].  Removes finished transactions from the top
 * of the heap when appropriate.
 */
static bool
update_retain_location_with_heap(UndoLogType undoType, int worker_id,
								 XLogRecPtr recoveryPtr)
{
	ODBProcData *curProcData = GET_CUR_PROCDATA();
	RecoveryXidState *state;

	if (pairingheap_is_empty(retain_undo_queues[undoType]))
		return false;

	state = RetainUndoNodeGetRecoveryXidState(pairingheap_first(retain_undo_queues[undoType]), undoType);

	if (state->retain_locs[undoType] > pg_atomic_read_u64(&curProcData->undoRetainLocations[undoType].transactionUndoRetainLocation))
		pg_atomic_write_u64(&curProcData->undoRetainLocations[undoType].transactionUndoRetainLocation, state->retain_locs[undoType]);
	if (state->csn == COMMITSEQNO_ABORTED ||
		(COMMITSEQNO_IS_NORMAL(state->csn) && !state->in_finished_list && state->ptr <= recoveryPtr))
	{
		Assert(state->in_retain_undo_heaps[undoType]);
		pairingheap_remove(retain_undo_queues[undoType], &state->retain_undo_ph_nodes[undoType]);
		state->in_retain_undo_heaps[undoType] = false;
		check_delete_xid_state(state, worker_id);
		return true;
	}
	else
	{
		return false;
	}
}

/*
 * Updates advanceReservedLocation for a recovery process. Searches min
 * transactionUndoRetainLocation for active transactions.
 */
void
update_proc_retain_undo_location(int worker_id)
{
	XLogRecPtr	recoveryPtr = InvalidXLogRecPtr,
				listPtr;
	RecoveryXidState *state;
	dlist_mutable_iter miter;
	int			i;
	bool		allRetainQueuesEmpty = true;
	bool		needsFeedback = false;

	if (cur_recovery_xid_state != NULL)
	{
		/*
		 * Update current recovery Xid state with retain undo locations if
		 * needed.
		 */
		for (i = 0; i < (int) UndoLogsCount; i++)
		{
			if (!UndoLocationIsValid(cur_recovery_xid_state->retain_locs[i]) &&
				UndoLocationIsValid(curRetainUndoLocations[i]))
			{
				cur_recovery_xid_state->retain_locs[i] = curRetainUndoLocations[i];
				Assert(!cur_recovery_xid_state->in_retain_undo_heaps[i]);
				cur_recovery_xid_state->in_retain_undo_heaps[i] = true;
				pairingheap_add(retain_undo_queues[i],
								&cur_recovery_xid_state->retain_undo_ph_nodes[i]);
			}
		}
	}

	if (worker_id < 0)
		listPtr = recoveryPtr = recovery_get_current_ptr();
	else
		listPtr = pg_atomic_read_u64(recovery_finished_list_ptr);

	dlist_foreach_modify(miter, &finished_list)
	{
		state = dlist_container(RecoveryXidState, finished_list_node, miter.cur);
		if (state->ptr > listPtr)
			break;

		if (worker_id < 0)
		{
			if (!COMMITSEQNO_IS_ABORTED(state->csn))
			{
				set_oxid_csn(state->oxid, COMMITSEQNO_COMMITTING);
				state->csn = pg_atomic_fetch_add_u64(&TRANSAM_VARIABLES->nextCommitSeqNo, 1);
				set_oxid_csn(state->oxid, state->csn);
				set_oxid_xlog_ptr(state->oxid, XLOG_PTR_ALIGN(state->ptr));
			}
			else
			{
				set_oxid_csn(state->oxid, COMMITSEQNO_ABORTED);
				set_oxid_xlog_ptr(state->oxid, InvalidXLogRecPtr);
			}
			if (state->needs_feedback)
				needsFeedback = true;
		}
		dlist_delete(miter.cur);
		state->in_finished_list = false;
		check_delete_xid_state(state, worker_id);
	}
	if (worker_id < 0)
	{
		pg_atomic_write_u64(recovery_finished_list_ptr, recoveryPtr);

		/*
		 * If at least one transaction required feedback to the primary, wake
		 * up WAL receiver to provide it.
		 */
		if (needsFeedback)
			WalRcvForceReply();
	}

	/*
	 * Remove transactions, visible for all, from the retain queue.
	 */
	for (i = 0; i < (int) UndoLogsCount; i++)
	{
		if (pairingheap_is_empty(retain_undo_queues[i]))
			free_retained_undo_location(i);
		else
			allRetainQueuesEmpty = false;
	}

	if (allRetainQueuesEmpty)
	{
		if (worker_id >= 0)
			pg_atomic_write_u64(&worker_ptrs[worker_id].retainPtr,
								pg_atomic_read_u64(&worker_ptrs[worker_id].commitPtr));
		else
			pg_atomic_write_u64(recovery_main_retain_ptr,
								pg_atomic_read_u64(recovery_ptr));
		return;
	}

	if (XLogRecPtrIsInvalid(recoveryPtr))
		recoveryPtr = recovery_get_current_ptr();

	while (true)
	{
		bool		removed = false;

		allRetainQueuesEmpty = true;
		for (i = 0; i < (int) UndoLogsCount; i++)
		{
			if (pairingheap_is_empty(retain_undo_queues[i]))
				free_retained_undo_location(i);
			else
				allRetainQueuesEmpty = false;
		}

		if (allRetainQueuesEmpty)
		{
			if (worker_id >= 0)
				pg_atomic_write_u64(&worker_ptrs[worker_id].retainPtr,
									pg_atomic_read_u64(&worker_ptrs[worker_id].commitPtr));
			else
				pg_atomic_write_u64(recovery_main_retain_ptr,
									pg_atomic_read_u64(recovery_ptr));
			return;
		}

		for (i = 0; i < (int) UndoLogsCount; i++)
		{
			bool		result;

			result = update_retain_location_with_heap(i, worker_id, recoveryPtr);
			removed = removed || result;
		}

		if (!removed)
			break;

	}
	if (worker_id >= 0)
		pg_atomic_write_u64(&worker_ptrs[worker_id].retainPtr, recoveryPtr);
	else
		pg_atomic_write_u64(recovery_main_retain_ptr, recoveryPtr);
}

static void
recovery_write_to_xids_queue(int worker_id, uint32 requestNumber)
{
	HASH_SEQ_STATUS hash_seq;
	RecoveryXidState *state;
	int			i;

	if (cur_recovery_xid_state)
	{
		RecoveryXidState *cur_state = cur_recovery_xid_state;

		for (i = 0; i < (int) UndoLogsCount; i++)
		{
			get_cur_undo_locations(&cur_state->undo_stacks[i],
								   (UndoLogType) i);
			if (!UndoLocationIsValid(cur_state->retain_locs[i]) &&
				UndoLocationIsValid(curRetainUndoLocations[i]))
			{
				cur_state->retain_locs[i] = curRetainUndoLocations[i];
				Assert(!cur_state->in_retain_undo_heaps[i]);
				cur_state->in_retain_undo_heaps[i] = true;
				pairingheap_add(retain_undo_queues[i], &cur_state->retain_undo_ph_nodes[i]);
			}
		}
	}

	hash_seq_init(&hash_seq, recovery_xid_state_hash);
	while ((state = (RecoveryXidState *) hash_seq_search(&hash_seq)) != NULL)
	{
		XidFileRec	rec;
		dlist_iter	iter;

		if (!COMMITSEQNO_IS_INPROGRESS(state->csn))
			continue;

		rec.oxid = state->oxid;
		for (i = 0; i < (int) UndoLogsCount; i++)
		{
			rec.kind = (XidRecKind) i;
			rec.undoLocation = state->undo_stacks[i];
			rec.retainLocation = state->retain_locs[i];
			write_to_xids_queue(&rec);
		}
		write_xid_binding_to_xids_queue(state->oxid, state->xid,
										state->logicalXid);

		dlist_foreach(iter, &state->checkpoint_undo_stacks)
		{
			CheckpointUndoStack *stack = dlist_container(CheckpointUndoStack,
														 node,
														 iter.cur);

			rec.kind = stack->kind;
			rec.undoLocation = stack->undoStack;
			rec.retainLocation = ((int) stack->kind < (int) UndoLogsCount)
				? state->retain_locs[(UndoLogType) stack->kind]
				: InvalidUndoLocation;
			write_to_xids_queue(&rec);
		}
	}

	if (worker_id < 0)
		recovery_undo_loc_flush->recoveryMainCompletedCheckpointNumber = requestNumber;
	else
		worker_ptrs[worker_id].flushedUndoLocCompletedCheckpointNumber = requestNumber;
}

static void
update_undo_loc_flush_completed_number(bool single)
{
	uint32		completedNumber;

	completedNumber = recovery_undo_loc_flush->recoveryMainCompletedCheckpointNumber;
	if (!single)
	{
		int			i;

		for (i = 0; i < recovery_pool_size_guc; i++)
			completedNumber = Min(completedNumber, worker_ptrs[i].flushedUndoLocCompletedCheckpointNumber);
	}
	recovery_undo_loc_flush->completedCheckpointNumber = completedNumber;
}

/*
 * Handles immediate undo positions flush request from checkpointer.
 */
void
update_recovery_undo_loc_flush(bool single, int worker_id)
{
	uint32		myCompletedNumber,
				requestNumber;

	requestNumber = recovery_undo_loc_flush->immediateRequestCheckpointNumber;
	if (recovery_undo_loc_flush->completedCheckpointNumber >= requestNumber)
		return;

	if (worker_id < 0)
		myCompletedNumber = recovery_undo_loc_flush->recoveryMainCompletedCheckpointNumber;
	else
		myCompletedNumber = worker_ptrs[worker_id].flushedUndoLocCompletedCheckpointNumber;

	/*
	 * Process immediate request if any.
	 */
	if (myCompletedNumber < requestNumber)
		recovery_write_to_xids_queue(worker_id, requestNumber);

	if (worker_id >= 0)
		return;

	update_undo_loc_flush_completed_number(single);
}

/*
 * Save the recovery worker state to the temporary file.
 */
static void
save_state_to_file(int worker_id)
{
	char	   *filename;
	File		tempFile;
	WorkerUndoTempHeader header;
	HASH_SEQ_STATUS hash_seq;
	RecoveryXidState *state;
	off_t		offset = sizeof(header);

	filename = UNDO_TEMP_FILE_NAME(worker_id);
	tempFile = PathNameOpenFile(filename, O_WRONLY | O_CREAT | O_TRUNC | PG_BINARY);
	if (tempFile < 0)
		ereport(FATAL,
				(errcode_for_file_access(),
				 errmsg("could not open file %s: %m", filename)));

	/* Write header */
	memset(&header, 0, sizeof(header));
	header.worker_id = worker_id;
	header.num_transactions = hash_get_num_entries(recovery_xid_state_hash);
	if (OFileWrite(tempFile, (char *) &header, sizeof(header), 0,
				   WAIT_EVENT_DATA_FILE_WRITE) != sizeof(header))
		ereport(FATAL,
				(errcode_for_file_access(),
				 errmsg("could not write recovery worker undo header to file \"%s\": %m",
						filename)));

	/* Update current undo locations if needed */
	if (cur_recovery_xid_state != NULL)
	{
		for (int i = 0; i < UndoLogsCount; i++)
		{
			get_cur_undo_locations(&cur_recovery_xid_state->undo_stacks[i],
								   (UndoLogType) i);
			if (!UndoLocationIsValid(cur_recovery_xid_state->retain_locs[i]) &&
				UndoLocationIsValid(curRetainUndoLocations[i]))
			{
				Assert(!cur_recovery_xid_state->in_retain_undo_heaps[i]);
				cur_recovery_xid_state->retain_locs[i] = curRetainUndoLocations[i];
				pairingheap_add(retain_undo_queues[i], &cur_recovery_xid_state->retain_undo_ph_nodes[i]);
				cur_recovery_xid_state->in_retain_undo_heaps[i] = true;
			}
		}
	}

	/* Write all transaction states */
	hash_seq_init(&hash_seq, recovery_xid_state_hash);
	while ((state = hash_seq_search(&hash_seq)) != NULL)
	{
		WorkerUndoTempEntry entry;
		dlist_iter	iter;

		/* Save complete transaction state */
		memset(&entry, 0, sizeof(entry));
		entry.oxid = state->oxid;
		entry.csn = state->csn;
		entry.numCheckpointStacks = 0;

		/* read_xids() gives checkpoint stacks to the startup process only */
		Assert(worker_id < 0 || dlist_is_empty(&state->checkpoint_undo_stacks));
		dlist_foreach(iter, &state->checkpoint_undo_stacks)
			entry.numCheckpointStacks++;

		memcpy(entry.undoStacks, state->undo_stacks, sizeof(entry.undoStacks));
		memcpy(entry.undoRetainLocs, state->retain_locs, sizeof(entry.undoRetainLocs));

		if (OFileWrite(tempFile, (char *) &entry, sizeof(entry), offset,
					   WAIT_EVENT_DATA_FILE_WRITE) != sizeof(entry))
			ereport(FATAL,
					(errcode_for_file_access(),
					 errmsg("could not write file \"%s\": %m",
							filename)));
		offset += sizeof(entry);

		/* Also write checkpoint stacks */
		dlist_foreach(iter, &state->checkpoint_undo_stacks)
		{
			CheckpointUndoStack *stack = dlist_container(CheckpointUndoStack,
														 node,
														 iter.cur);
			WorkerUndoTempCheckpointStack tempStack;

			memset(&tempStack, 0, sizeof(tempStack));
			tempStack.kind = stack->kind;
			tempStack.undoStack = stack->undoStack;

			if (OFileWrite(tempFile, (char *) &tempStack, sizeof(tempStack),
						   offset, WAIT_EVENT_DATA_FILE_WRITE) != sizeof(tempStack))
				ereport(FATAL,
						(errcode_for_file_access(),
						 errmsg("could not write file \"%s\": %m", filename)));

			offset += sizeof(tempStack);
		}
	}

	if (FileSync(tempFile, WAIT_EVENT_DATA_FILE_WRITE) < 0)
		ereport(FATAL,
				(errcode_for_file_access(),
				 errmsg("could not sync file \"%s\": %m", filename)));

	FileClose(tempFile);
	pfree(filename);
}

/*
 * Read the recovery worker state from the temporary file.
 */
void
recovery_load_state_from_file(int worker_id, uint32 chkpnum, bool shutdown)
{
	char	   *filename = UNDO_TEMP_FILE_NAME(worker_id);
	File		tempFile = PathNameOpenFile(filename, O_RDONLY | PG_BINARY);
	WorkerUndoTempHeader header;
	off_t		offset;

	if (tempFile < 0)
	{
		if (errno != ENOENT)
			ereport(FATAL,
					(errcode_for_file_access(),
					 errmsg("could not open file \"%s\": %m", filename)));
		return;
	}

	/* Read header */
	if (OFileRead(tempFile, (char *) &header, sizeof(header), 0,
				  WAIT_EVENT_DATA_FILE_READ) != sizeof(header))
		ereport(FATAL,
				(errcode_for_file_access(),
				 errmsg("could not read recovery worker undo header from file \"%s\": %m",
						filename)));

	offset = sizeof(header);

	/* Process each transaction entry */
	for (int i = 0; i < header.num_transactions; i++)
	{
		WorkerUndoTempEntry entry;

		/* Read main entry */
		if (OFileRead(tempFile, (char *) &entry, sizeof(entry), offset,
					  WAIT_EVENT_DATA_FILE_READ) != sizeof(entry))
			ereport(FATAL,
					(errcode_for_file_access(),
					 errmsg("could not read file \"%s\": %m",
							filename)));
		offset += sizeof(entry);

		/* Skip if transaction is finished */
		if (!COMMITSEQNO_IS_INPROGRESS(entry.csn))
		{
			/* Still need to skip checkpoint stack entries */
			offset += entry.numCheckpointStacks * sizeof(WorkerUndoTempCheckpointStack);
			continue;
		}

		/* Process main undo stacks (Regular, PageLevel, System) */
		for (int j = 0; j < UndoLogsCount; j++)
		{
			XidFileRec	rec;

			rec.oxid = entry.oxid;
			rec.kind = (XidRecKind) j;
			rec.undoLocation = entry.undoStacks[j];
			rec.retainLocation = entry.undoRetainLocs[j];
			write_to_xids_queue(&rec);
		}

		/* Process checkpoint stacks */
		for (int j = 0; j < entry.numCheckpointStacks; j++)
		{
			XidFileRec	rec;
			WorkerUndoTempCheckpointStack stack;

			if (OFileRead(tempFile, (char *) &stack, sizeof(stack), offset,
						  WAIT_EVENT_DATA_FILE_READ) != sizeof(stack))
				ereport(FATAL,
						(errcode_for_file_access(),
						 errmsg("could not read file \"%s\": %m",
								filename)));
			offset += sizeof(stack);

			/* Write checkpoint stack to XID queue */
			rec.oxid = entry.oxid;
			rec.kind = stack.kind;
			rec.undoLocation = stack.undoStack;
			rec.retainLocation = ((int) stack.kind < (int) UndoLogsCount)
				? entry.undoRetainLocs[(UndoLogType) stack.kind]
				: InvalidUndoLocation;
			write_to_xids_queue(&rec);
		}
	}

	FileClose(tempFile);

	/*
	 * We no longer need the temporary file if it's shutdown (last)
	 * checkpoint. So, cleanup.
	 */
	if (shutdown)
		unlink(filename);
	pfree(filename);
}

/*
 * The startup process of a safe recovery exits before recovery has finished:
 * a standby or a recovery is being shut down.
 *
 * save_state_to_file() hands the startup process's transactions to the
 * checkpointer, but not the containers safe recovery buffered for them.  If
 * any transaction is still in progress, the shutdown restartpoint must not
 * happen: hold its start at the very beginning of WAL, so that
 * o_perform_checkpoint() refuses it and the next start replays from the
 * previous restartpoint.
 */
static void
recovery_safe_process_exit(void)
{
	bool		in_progress = false;

	if (recovery_xid_state_hash != NULL)
	{
		HASH_SEQ_STATUS hash_seq;
		RecoveryXidState *state;

		hash_seq_init(&hash_seq, recovery_xid_state_hash);
		while ((state = (RecoveryXidState *) hash_seq_search(&hash_seq)) != NULL)
		{
			if (COMMITSEQNO_IS_INPROGRESS(state->csn))
			{
				in_progress = true;
				hash_seq_term(&hash_seq);
				break;
			}
		}
	}

	if (in_progress)
		pg_atomic_write_u64(recovery_held_ptr, RECOVERY_HELD_PTR_ALL);
}

void
recovery_on_proc_exit(int code, Datum arg)
{
	int			worker_id = (int) arg;

	/*
	 * The checkpointer performs the shutdown restartpoint after the startup
	 * process has exited, so the startup process can't answer that
	 * restartpoint's request for its in-progress transactions.  Hand them to
	 * the checkpointer in a file, as the workers do.  In single-process
	 * recovery these are all the transactions; otherwise these are the
	 * checkpoint undo stacks read_xids() gave to the startup process.
	 */
	if (worker_id < 0)
	{
		if (recovery_xid_state_hash && RecoveryInProgress())
		{
			save_state_to_file(worker_id);
			/* wait_recovery_undo_loc_flushed() relies on this order */
			pg_write_barrier();
			pg_atomic_test_set_flag(&recovery_undo_loc_flush->mainHasTempFile);
		}
		if (*recovery_safe_process && RecoveryInProgress())
			recovery_safe_process_exit();
		return;
	}

	elog(LOG, "recovery on exit: %d", worker_id);

	/* Only a worker that built its xid state has anything to hand over. */
	if (recovery_xid_state_hash)
		save_state_to_file(worker_id);

	/*
	 * Mark the worker gone even when it had no state to save.  The flag is
	 * what tells the checkpointer's shutdown wait
	 * (wait_recovery_undo_loc_flushed()) that this worker no longer owes an
	 * undo-location flush; without it the wait treats the worker as still
	 * running and spins forever.  A worker that never received a
	 * RecoveryMsgTypeInit has neither state nor a flushed counter, so it is
	 * exactly the one that would wedge the shutdown restartpoint.
	 * recovery_load_state_from_file() tolerates the missing file.
	 */
	pg_atomic_test_set_flag(&worker_ptrs[worker_id].hasTempFile);
}

static void
o_handle_startup_proc_interrupts_hook(void)
{
	static bool version_file_written = false;

	if (is_recovery_in_progress())
		update_proc_retain_undo_location(-1);

	update_recovery_undo_loc_flush(*recovery_single_process, -1);
	flush_requested_worker_queues();

	/* One-shot: this hook fires repeatedly, avoid re-writing each time. */
	if (!version_file_written && reachedConsistency)
	{
		write_orioledb_version_file();
		version_file_written = true;
	}
}

static void
abort_recovery(RecoveryWorkerState *workers_pool, bool send_to_idx_pool)
{
	int			i;
	int			start,
				finish;

	if (send_to_idx_pool)
	{
		Assert(recovery_idx_pool_size_guc);
		start = index_build_first_worker;
		finish = index_build_last_worker;
	}
	else
	{
		start = 0;
		finish = recovery_idx_pool_size_guc ? index_build_leader : recovery_last_worker;
	}

	for (i = start; i <= finish; i++)
	{
		if (workers_pool[i].queue != NULL)
			shm_mq_detach(workers_pool[i].queue);

		if (workers_pool[i].handle != NULL)
		{
			TerminateBackgroundWorker(workers_pool[i].handle);
			worker_wait_shutdown(&workers_pool[i]);
		}
	}

	elog(LOG, "orioledb recovery finished: abort recovery.");
}

/*
 * WaitForBackgroundWorkerShutdown() does not work in this context. We need
 * an analog.
 */
static void
worker_wait_shutdown(RecoveryWorkerState *worker)
{
	BgwHandleStatus status;
	pid_t		not_used;

	Assert(worker != NULL);
	Assert(worker->handle != NULL);

	while (true)
	{
		o_worker_handle_interrupts();

		status = GetBackgroundWorkerPid(worker->handle, &not_used);

		if (status == BGWH_POSTMASTER_DIED)
			break;
		else if (status == BGWH_STOPPED)
			break;

		pg_usleep(200);
	}
}

typedef struct CleanupOldFilesArg
{
	uint32		chkp_num;
	bool		before_recovery;
} CleanupOldFilesArg;

static bool
cleanup_old_file(Oid tablespace, Oid dbOid, const char *db_path,
				 const char *filename, CleanupOldFilesArg *c)
{
	uint32		file_reloid,
				file_chkp,
				file_segno;
	bool		cleanup = false;
	char		ext[5];

	if (orioledb_s3_mode &&
		(sscanf(filename, "%10u-%10u",
				&file_reloid, &file_chkp) == 2 ||
		 sscanf(filename, "%10u.%10u-%10u",
				&file_reloid, &file_segno, &file_chkp) == 3) &&
		file_chkp > c->chkp_num)
	{
		cleanup = true;
	}

	if (sscanf(filename, "%10u-%10u.%4s",
			   &file_reloid, &file_chkp, ext) == 3)
	{
		if (c->before_recovery)
		{
			/*---
			 * Before recovery we should cleanup:
			 *
			 * 1. *.map and *.tmp files which were not created by
			 * checkpointer.
			 * 2. All free extents tree files.
			 *
			 * Otherwise:
			 *
			 * 1. In some cases wrong *.map files will be created.
			 * (if size of old *.map or *.tmp file is more than will
			 * be created by checkpointer).
			 */
			if (!strcmp(ext, "tmp"))
			{
				cleanup = (file_chkp > c->chkp_num);
			}
			else if (!strcmp(ext, "map"))
			{
				uint32		my_chkp_num;
				bool		found;

				my_chkp_num = o_get_latest_chkp_num(dbOid, file_reloid,
													tablespace,
													c->chkp_num, &found);

				cleanup = (file_chkp > my_chkp_num);

				if (!found && file_chkp == c->chkp_num)
					o_update_latest_chkp_num(dbOid, file_reloid,
											 tablespace, file_chkp);
			}

			if (!cleanup)
			{
				ORelOids	oids = {dbOid, file_reloid, file_reloid};

				cleanup = IS_SYS_TREE_OIDS(oids) && sys_tree_get_storage_type(oids.relnode) == BTreeStorageTemporary;
			}
		}
		else
		{
			/*
			 * After recovery we should cleanup old *.tmp and *.map files.
			 */
			if (!strcmp(ext, "tmp"))
			{
				cleanup = (file_chkp <= c->chkp_num);
			}
			else if (!strcmp(ext, "map"))
			{
				uint32		my_chkp_num;

				my_chkp_num = o_get_latest_chkp_num(dbOid, file_reloid,
													tablespace,
													c->chkp_num, NULL);

				cleanup = (file_chkp < my_chkp_num);
			}
		}
	}
	else if (c->before_recovery &&
			 sscanf(filename, "%10u", &file_reloid) == 1)
	{
		/*
		 * Removes free extents tree data files.
		 */
		ORelOids	oids = {dbOid, file_reloid, file_reloid};

		cleanup = IS_SYS_TREE_OIDS(oids) && sys_tree_get_storage_type(oids.relnode) == BTreeStorageTemporary;
	}

	if (cleanup)
	{
		char	   *file_path = psprintf("%s/%s", db_path, filename);

		if (unlink(file_path) < 0)
		{
			ereport(FATAL,
					(errcode_for_file_access(),
					 errmsg("could not remove file \"%s\": %m",
							file_path)));
		}
		pfree(file_path);
		return true;
	}
	return false;
}

static void
cleanup_database_old_files_cb(Oid tablespace, Oid dbOid,
							  const char *db_path, void *arg)
{
	CleanupOldFilesArg *c = (CleanupOldFilesArg *) arg;
	DIR		   *dir;
	struct dirent *file;
	bool		fsync_db_dir = false;

	dir = AllocateDir(db_path);
	if (dir == NULL)
		return;

	while (errno = 0, (file = readdir(dir)) != NULL)
		fsync_db_dir |= cleanup_old_file(tablespace, dbOid, db_path,
										 file->d_name, c);
	FreeDir(dir);
	if (fsync_db_dir)
		fsync_fname_ext(db_path, true, false, FATAL);
}

static void
cleanup_old_files_cb(Oid tablespace, const char *prefix, void *arg)
{
	(void) o_tablespace_foreach_database(tablespace, prefix,
										 cleanup_database_old_files_cb,
										 arg, ERROR);
}

void
recovery_cleanup_old_files(uint32 chkp_num, bool before_recovery)
{
	CleanupOldFilesArg arg;

	if (!before_recovery && chkp_num == 0)
		return;

	arg.chkp_num = chkp_num;
	arg.before_recovery = before_recovery;
	o_tablespaces_foreach_prefix(cleanup_old_files_cb, &arg, ERROR);
}

static OIndexKey *
o_indices_get_trees(Pointer tuple, LocationIndex tuple_len,
					ORelOids *tableOids)
{
	OIndexChunk chunk;
	OIndexKey  *trees;

	if (unlikely(tuple_len < offsetof(OIndexChunk, data)))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("corrupted O_INDEXES WAL tuple: length %u smaller than header %u",
						(unsigned) tuple_len,
						(unsigned) offsetof(OIndexChunk, data))));

	memcpy(&chunk, tuple, offsetof(OIndexChunk, data));

	if (chunk.key.chunknum != 0)
		return NULL;

	if (unlikely(chunk.dataLength < sizeof(*tableOids) ||
				 chunk.dataLength > tuple_len - offsetof(OIndexChunk, data)))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("corrupted O_INDEXES WAL tuple: dataLength %u, tuple length %u",
						(unsigned) chunk.dataLength, (unsigned) tuple_len)));

	memcpy(tableOids, tuple + offsetof(OIndexChunk, data), sizeof(*tableOids));
	trees = (OIndexKey *) MemoryContextAlloc(CurTransactionContext, sizeof(OIndexKey));

	/*
	 * The tablespace is part of the tree identity (ORelOids.spcoid) and is
	 * stored in OIndexChunkKey.oids, so copying the key oids carries it too
	 * -- no need to read it back out of the serialized OIndex blob.
	 */
	trees->oids = chunk.key.oids;

	return trees;
}

static void
clean_workers_oids(void)
{
	int			i;

	for (i = 0; i < recovery_pool_size_guc; i++)
	{
		RecoveryWorkerState *state = &workers_pool[i];

		ORelOidsSetInvalid(state->oids);
		state->type = oIndexInvalid;
	}
}

static void
recovery_send_leader_oids(ORelOids oids, OIndexNumber ix_num,
						  uint32 o_table_version,
						  ORelOids old_oids, uint32 old_o_table_version,	/* Non-zero only for
																			 * rebuild */
						  bool isrebuild)
{
	RecoveryMsgLeaderIdxBuild msg;
	RecoveryIdxBuildQueueState *state;

	Assert(!(*recovery_single_process));
	Assert(ORelOidsIsValid(oids));

	memset(&msg, 0, sizeof(msg));

	msg.header.type = RecoveryMsgTypeLeaderParallelIndexBuild;
	msg.oids = oids;
	msg.old_oids = old_oids;
	msg.ix_num = ix_num;
	msg.o_table_version = o_table_version;
	msg.old_o_table_version = old_o_table_version;

	Assert(o_tables_get_extended(oids, build_fetch_context(&o_non_deleted_snapshot, o_table_version)) != NULL);

	/* Remember oids of index build added to a queue in a hash table */
	state = (RecoveryIdxBuildQueueState *) hash_search(idxbuild_oids_hash,
													   &oids,
													   HASH_ENTER,
													   NULL);

	state->position = pg_atomic_add_fetch_u64(recovery_index_next_pos, 1);
	msg.isrebuild = isrebuild;
	msg.oxid = recovery_oxid;
	msg.current_position = state->position;

	worker_send_msg(index_build_leader, (Pointer) &msg, sizeof(msg));
	worker_queue_flush(index_build_leader);
}

void
recovery_send_worker_oids(dsm_handle seg_handle)
{
	RecoveryMsgWorkerIdxBuild msg;

	Assert(!(*recovery_single_process));

	msg.header.type = RecoveryMsgTypeWorkerParallelIndexBuild;
	msg.oxid = recovery_oxid;
	msg.seg_handle = seg_handle;

	for (int i = index_build_first_worker; i <= index_build_last_worker; i++)
	{
		worker_send_msg(i, (Pointer) &msg, sizeof(msg));
		worker_queue_flush(i);
	}
}

/*
 * Probe a half-open slot range [first, lastInclusive] in workers_pool and
 * return false if any handle is missing or the worker has permanently
 * exited.  Transient states (BGWH_NOT_YET_STARTED) are treated as alive --
 * recovery workers are registered with BGW_NEVER_RESTART, so only
 * BGWH_STOPPED / BGWH_POSTMASTER_DIED are permanent failures that need
 * caller intervention.
 *
 * workers_pool is allocated separately in two processes:
 *
 *   - The startup process allocates it with slots 0..index_build_leader
 *     in o_recovery_start_hook and registers workers 0..index_build_leader.
 *   - The index_build_leader worker, when it starts, allocates a larger
 *     workers_pool (0..index_build_last_worker) and registers the
 *     remaining workers index_build_first_worker..index_build_last_worker.
 *
 * Each process therefore only has live BackgroundWorkerHandle's for the
 * slots it itself registered; probing past those is undefined.  Callers
 * must pass a range that fits their workers_pool.
 */
static bool
recovery_workers_alive_range(int first, int lastInclusive)
{
	int			i;

	if (workers_pool == NULL)
		return true;

	for (i = first; i <= lastInclusive; i++)
	{
		BackgroundWorkerHandle *handle = workers_pool[i].handle;
		pid_t		pid;
		BgwHandleStatus status;

		if (handle == NULL)
			return false;

		status = GetBackgroundWorkerPid(handle, &pid);
		if (status == BGWH_STOPPED || status == BGWH_POSTMASTER_DIED)
			return false;
	}
	return true;
}

/*
 * Check that every idx-build worker the LEADER spawned is still alive.
 *
 * Call from inside _o_index_begin_parallel (which runs in the
 * index_build_leader worker process): the leader sends the DSM segment
 * handle to each index_build_first_worker..index_build_last_worker via
 * recovery_send_worker_oids and then waits for each to increment
 * nrecoveryworkersjoined.  If any of those workers has exited
 * (BGW_NEVER_RESTART means the postmaster won't bring them back), that
 * increment is never going to arrive and the leader hangs forever.
 *
 * Returns true if every index_build_first_worker..index_build_last_worker has a
 * live pid; false if any of them is missing or has stopped.
 */
bool
recovery_idx_workers_all_alive(void)
{
	if (recovery_idx_pool_size_guc == 0 || *recovery_single_process)
		return true;
	return recovery_workers_alive_range(index_build_first_worker,
										index_build_last_worker);
}

/*
 * Check, from the startup process, that the index-build leader is still
 * alive.
 *
 * The startup process queues build_secondary_index work for the leader
 * via the recovery message queue and then waits in
 * delay_if_queued_for_idxbuild() for recovery_index_completed_pos to
 * catch up.  If the leader itself has exited, no one will ever advance
 * that position and the startup loops forever.  Use this to fail the
 * recovery instead of spinning.
 */
bool
recovery_idx_leader_alive(void)
{
	if (recovery_idx_pool_size_guc == 0 || *recovery_single_process)
		return true;
	return recovery_workers_alive_range(index_build_leader,
										index_build_leader);
}

static void
recovery_send_init(int worker_num)
{
	RecoveryMsgEmpty msg;

	Assert(!(*recovery_single_process));

	msg.header.type = RecoveryMsgTypeInit;

	worker_send_msg(worker_num, (Pointer) &msg, sizeof(msg));
	worker_queue_flush(worker_num);
}

/*
 * Apply one O_TABLES/O_INDICES modify to the system trees, including the
 * O_INDICES relnode side effects (create/drop-relnode undo + data-dir
 * creation).  Applied in place as each sys-tree modify is replayed; the
 * overwrite recovery callbacks make it idempotent against the fuzzy sys-tree
 * checkpoint image.
 */
static bool
recovery_apply_systree_modify(int sys_tree_num, uint16 type, OTuple tuple,
							  LocationIndex tuple_len, OXid oxid,
							  XLogRecPtr xlogPtr, bool single)
{
	bool		success;

	if (!single)
		workers_synchronize(xlogPtr, true);

	success = apply_sys_tree_modify_record(sys_tree_num, type, tuple, oxid,
										   COMMITSEQNO_INPROGRESS);

	if (sys_tree_num == SYS_TREES_O_INDICES && success)
	{
		OIndexKey  *trees = NULL;
		ORelOids	tmp_oids;

		if (type == RecoveryMsgTypeDelete)
		{
			trees = o_indices_get_trees(tuple.data, tuple_len, &tmp_oids);
			if (trees)
				add_undo_drop_relnode(tmp_oids, trees, 1);
		}
		else if (type == RecoveryMsgTypeInsert)
		{
			trees = o_indices_get_trees(tuple.data, tuple_len, &tmp_oids);
			if (trees)
			{
				char	   *prefix;
				char	   *db_prefix;

				o_get_prefixes_for_tablespace(trees->oids.datoid,
											  trees->oids.spcoid,
											  &prefix, &db_prefix);
				o_verify_dir_exists_or_create(prefix, NULL, NULL);
				o_verify_dir_exists_or_create(db_prefix, NULL, NULL);
				pfree(db_prefix);
				add_undo_create_relnode(tmp_oids, trees, 1, true);
			}
		}
	}

	return success;
}

static void
handle_o_tables_meta_unlock(ORelOids oids, Oid oldRelnode)
{
	if (!cur_recovery_xid_state->o_tables_meta_locked)
	{
		/*
		 * It might happen that we didn't replay WAL_REC_O_TABLES_META_LOCK
		 * wal record.  That means we've finished index build before
		 * checkpoint of a tree was actually started.
		 */
		return;
	}

	/*
	 * The O_TABLES/O_INDICES modifies were already applied in place during
	 * the window.  Take oTablesMetaLock (it was NOT held across the window)
	 * only for the descriptor reconciliation below, which reads the freshly
	 * applied metadata; the body releases the lock at its usual points.
	 */
	o_tables_meta_lock_no_wal();

	if (ORelOidsIsValid(oids))
		recreate_table_descr_by_oids(oids);

	if (reachedConsistency && ORelOidsIsValid(oids))
	{
		OTable	   *new_o_table = NULL;
		OTable	   *old_o_table = NULL;
		OTableDescr *old_descr;
		OIndexNumber ix_num;
		uint16		nindices;
		bool		changed_tablespace = false;

		new_o_table = o_tables_get(oids);
		Assert(new_o_table);

		if (!OidIsValid(oldRelnode))
		{
			uint32		version;

			/* new_o_table->version may be 0 */
			if (new_o_table->version == O_TABLE_INVALID_VERSION || new_o_table->version == 0)
			{
				version = O_TABLE_INVALID_VERSION;
			}
			else
			{
				version = new_o_table->version - 1;
			}

			old_o_table = o_tables_get_extended(oids, build_fetch_context(&o_non_deleted_snapshot, version));
		}
		else
		{
			ORelOids	oldOids = {oids.datoid, oids.reloid, oldRelnode};

			old_o_table = o_tables_get(oldOids);
		}
		Assert(old_o_table);


		nindices = Max(old_o_table->nindices, new_o_table->nindices);
		for (ix_num = 0; ix_num < nindices - 1; ix_num++)
		{
			if (!ORelOidsIsEqual(old_o_table->indices[ix_num].oids,
								 new_o_table->indices[ix_num].oids))
				break;
		}

		if (new_o_table->oids.spcoid != old_o_table->oids.spcoid)
			changed_tablespace = true;
		if (new_o_table->nindices > old_o_table->nindices)
		{
			OTableDescr tmp_descr;

			o_fill_tmp_table_descr(&tmp_descr, new_o_table);
			if (new_o_table->indices[ix_num].type == oIndexPrimary)
			{
				if (tbl_data_exists(&old_o_table->oids))
				{
					old_descr = o_fetch_table_descr(old_o_table->oids);
					if (!changed_tablespace)
						rebuild_indices_insert_placeholders(&tmp_descr);
					o_tables_meta_unlock_no_wal();

					Assert(is_recovery_in_progress());

					/*
					 * In main recovery worker send message to main index
					 * creation worker in dedicated recovery workers pool and
					 * exit
					 */
					if (!*recovery_single_process)
					{
						Assert(new_o_table->nindices == nindices);
						/* Send recovery message to become a leader */
						recovery_send_leader_oids(oids, InvalidIndexNumber,
												  new_o_table->version,
												  old_o_table->oids,
												  old_o_table->version,
												  true);
					}
					else
						rebuild_indices(old_o_table, old_descr,
										new_o_table, &tmp_descr, false, NULL);
				}
				else
				{
					o_tables_meta_unlock_no_wal();
				}
			}
			else
			{
				OIndex	   *fresh;
				OIndexState new_state;

				if (!changed_tablespace)
					o_insert_shared_root_placeholder(new_o_table->indices[ix_num].oids.datoid,
													 new_o_table->indices[ix_num].oids.relnode,
													 new_o_table->indices[ix_num].oids.spcoid);
				o_tables_meta_unlock_no_wal();

				Assert(is_recovery_in_progress());

				/*
				 * CREATE INDEX CONCURRENTLY: at phase-1 commit the new OIndex
				 * appears in BUILDING_PHASE_2 state.  The build may
				 * legitimately fail on individual rows (e.g. `a/b` with b=0 —
				 * exactly the lazy-validation case CIC's phase-3 validate
				 * handles in upstream Postgres).  On the primary that failure
				 * aborts CIC and the OIndex stays at BUILDING; the user gets
				 * an invalid index until they DROP it.  We must mirror that
				 * on the replica: don't abort recovery on a build error —
				 * leave the placeholder in place, the OIndex already says
				 * BUILDING.  Subsequent DML capture paths and apply_tbl_* hot
				 * paths skip BUILDING secondaries (see worker.c,
				 * apply_tbl_insert).
				 */
				fresh = o_indices_get(new_o_table->indices[ix_num].oids,
									  new_o_table->indices[ix_num].type);
				new_state = fresh ? fresh->state : OINDEX_STATE_VALID;
				if (fresh)
					free_o_index(fresh);

				/*
				 * In main recovery worker send message to main index creation
				 * worker in dedicated recovery workers pool and exit.  The
				 * leader takes care of the BUILDING case (CIC phase-1) by
				 * forcing a serial build under a PG_TRY so a primary-side
				 * per-row error (a/b with b=0) doesn't take down the
				 * parallel-index workers.
				 */
				if (!*recovery_single_process)
				{
					ORelOids	old_oids;

					Assert(new_o_table->nindices == nindices);
					/* Send recovery message to become a leader */
					ORelOidsSetInvalid(old_oids);
					if (changed_tablespace)
						old_oids.relnode = old_o_table->oids.relnode;
					recovery_send_leader_oids(oids, ix_num, new_o_table->version,
											  old_oids, 0, false);
				}
				else if (new_state != OINDEX_STATE_VALID)
				{
					MemoryContext oldcontext = CurrentMemoryContext;
					ResourceOwner saved_owner = CurrentResourceOwner;
					ResourceOwner try_owner;

					/*
					 * Single-worker recovery + CIC: try to build; swallow the
					 * per-row error so recovery doesn't stall.  The startup
					 * process releases its resource owner only at exit, so
					 * the build gets a temporary one. build_secondary_index()
					 * clears the retained undo locations only when it
					 * succeeds.
					 */
					try_owner = ResourceOwnerCreate(saved_owner, "cic build try");
					CurrentResourceOwner = try_owner;
					PG_TRY();
					{
						build_secondary_index(changed_tablespace ?
											  old_o_table->oids.relnode :
											  InvalidOid,
											  new_o_table, &tmp_descr, ix_num,
											  false, NULL);
					}
					PG_CATCH();
					{
						ErrorData  *edata;

						MemoryContextSwitchTo(oldcontext);
						edata = CopyErrorData();
						FlushErrorState();
						ereport(LOG,
								(errmsg("CIC replay: build of BUILDING secondary "
										"(%u,%u,%u) deferred: %s",
										new_o_table->indices[ix_num].oids.datoid,
										new_o_table->indices[ix_num].oids.reloid,
										new_o_table->indices[ix_num].oids.relnode,
										edata->message)));
						FreeErrorData(edata);
						for (int i = 0; i < (int) UndoLogsCount; i++)
							clear_my_snapshot_retain_location((UndoLogType) i);
					}
					PG_END_TRY();

					ResourceOwnerRelease(try_owner, RESOURCE_RELEASE_BEFORE_LOCKS,
										 false, false);
					ResourceOwnerRelease(try_owner, RESOURCE_RELEASE_LOCKS,
										 false, false);
					ResourceOwnerRelease(try_owner, RESOURCE_RELEASE_AFTER_LOCKS,
										 false, false);
					CurrentResourceOwner = saved_owner;
					ResourceOwnerDelete(try_owner);
				}
				else
					build_secondary_index(changed_tablespace ?
										  old_o_table->oids.relnode :
										  InvalidOid,
										  new_o_table, &tmp_descr, ix_num,
										  false, NULL);
			}
			o_free_tmp_table_descr(&tmp_descr);
		}
		else if (new_o_table->nindices < old_o_table->nindices)
		{
			if (old_o_table->indices[ix_num].type == oIndexPrimary)
			{
				OTableDescr tmp_descr;

				o_fill_tmp_table_descr(&tmp_descr, new_o_table);
				if (tbl_data_exists(&old_o_table->indices[ix_num].oids))
				{
					old_descr = o_fetch_table_descr(old_o_table->oids);
					if (!changed_tablespace)
						rebuild_indices_insert_placeholders(&tmp_descr);
					o_tables_meta_unlock_no_wal();

					/*
					 * In main recovery worker send message to main index
					 * creation worker in dedicated recovery workers pool and
					 * exit
					 */
					if (!*recovery_single_process)
					{
						/* Send recovery message to become a leader */
						recovery_send_leader_oids(oids, InvalidIndexNumber,
												  new_o_table->version,
												  old_o_table->oids,
												  old_o_table->version,
												  true);
					}
					else
						rebuild_indices(old_o_table, old_descr,
										new_o_table, &tmp_descr, false, NULL);
				}
				else
				{
					o_tables_meta_unlock_no_wal();
				}
				o_free_tmp_table_descr(&tmp_descr);
			}
			else
			{
				o_tables_meta_unlock_no_wal();
			}
		}
		else if (ORelOidsIsValid(new_o_table->bridge_oids) !=
				 ORelOidsIsValid(old_o_table->bridge_oids))
		{
			/*
			 * Bridge index was added or dropped.  The table data is stored
			 * under new OIDs, so we need a full rebuild.
			 *
			 * On a replica, the intermediate table created by
			 * recreate_o_table() has no data because rebuild_indices() writes
			 * directly without WAL.  Check primary index oids first, then
			 * fall back to table oids.
			 */
			OTableDescr tmp_descr;
			ORelOids	srcOids;

			srcOids = old_o_table->has_primary ?
				old_o_table->indices[PrimaryIndexNumber].oids :
				old_o_table->oids;

			/*
			 * o_fill_tmp_table_descr() already initializes shared root info
			 * for the new trees via o_btree_try_use_shmem(), so we must not
			 * call rebuild_indices_insert_placeholders() afterwards.
			 */
			o_fill_tmp_table_descr(&tmp_descr, new_o_table);
			if (tbl_data_exists(&srcOids))
			{
				old_descr = o_fetch_table_descr(old_o_table->oids);
				o_tables_meta_unlock_no_wal();

				if (!*recovery_single_process)
				{
					recovery_send_leader_oids(oids, InvalidIndexNumber,
											  new_o_table->version,
											  old_o_table->oids,
											  old_o_table->version,
											  true);
				}
				else
					rebuild_indices(old_o_table, old_descr,
									new_o_table, &tmp_descr, false, NULL);
			}
			else
			{
				o_tables_meta_unlock_no_wal();
			}
			o_free_tmp_table_descr(&tmp_descr);
		}
		else
		{
			OTableDescr tmp_descr;

			o_fill_tmp_table_descr(&tmp_descr, new_o_table);

			o_tables_meta_unlock_no_wal();
			if (ix_num < nindices && old_o_table->indices[ix_num].type != oIndexPrimary &&
				old_o_table->indices[ix_num].oids.reloid == new_o_table->indices[ix_num].oids.reloid &&
				old_o_table->indices[ix_num].oids.relnode != new_o_table->indices[ix_num].oids.relnode)
			{
				Assert(is_recovery_in_progress());

				/*
				 * In main recovery worker send message to main index creation
				 * worker in dedicated recovery workers pool and exit
				 */
				if (!*recovery_single_process)
				{
					ORelOids	invalid_oids;

					/* Send recovery message to become a leader */
					ORelOidsSetInvalid(invalid_oids);
					recovery_send_leader_oids(oids, ix_num, new_o_table->version,
											  invalid_oids, 0, false);
				}
				else
					build_secondary_index(changed_tablespace ?
										  old_o_table->oids.relnode :
										  InvalidOid,
										  new_o_table, &tmp_descr, ix_num,
										  false, NULL);
			}
			o_free_tmp_table_descr(&tmp_descr);
		}

		pfree(old_o_table);
		pfree(new_o_table);
	}
	else
	{
		o_tables_meta_unlock_no_wal();
	}

	cur_recovery_xid_state->o_tables_meta_locked = false;
}

static void
handle_movedb(Oid dbOid, Oid src_tblspcoid, Oid dst_tblspcoid)
{
	char	   *src_dbpath = NULL;
	char	   *dst_dbpath = NULL;
	char	   *dst_prefix = NULL;
	char	   *dst_prefix_copy = NULL;
	DIR		   *dstdir;
	struct dirent *xlde;
	List	   *evicted = NIL;
	ListCell   *lc;

	/*
	 * Prepare stage of moving: check destination directory.
	 */
	o_get_prefixes_for_tablespace(dbOid, src_tblspcoid, NULL, &src_dbpath);
	o_get_prefixes_for_tablespace(dbOid, dst_tblspcoid, &dst_prefix, &dst_dbpath);

	dstdir = AllocateDir(dst_dbpath);
	if (dstdir != NULL)
	{
		while ((xlde = ReadDir(dstdir, dst_dbpath)) != NULL)
		{
			if (strcmp(xlde->d_name, ".") == 0 ||
				strcmp(xlde->d_name, "..") == 0)
				continue;

			ereport(ERROR,
					(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					 errmsg("some relations of database \"%d\" are already in tablespace \"%d\"",
							dbOid, dst_tblspcoid),
					 errhint("You must move them back to the database's default tablespace before using this command.")));
		}

		FreeDir(dstdir);

		/*
		 * The directory exists but is empty. We must remove it before using
		 * the copydir function.
		 */
		if (rmdir(dst_dbpath) != 0)
			elog(ERROR, "could not remove directory \"%s\": %m",
				 dst_dbpath);
	}

	if (InHotStandby)
	{
		/*
		 * Lock database while we resolve conflicts to ensure that
		 * InitPostgres() cannot fully re-execute concurrently. This avoids
		 * backends re-connecting automatically to same database, which can
		 * happen in some cases.
		 *
		 * This will lock out walsenders trying to connect to db-specific
		 * slots for logical decoding too, so it's safe for us to drop slots.
		 */
		LockSharedObjectForSession(DatabaseRelationId, dbOid, 0, AccessExclusiveLock);
		ResolveRecoveryConflictWithDatabase(dbOid);
	}

	/*
	 * Evict all relation related to the moved database. As soon as all
	 * backends are terminated and LockSharedObjectForSession is acquired, no
	 * new pages will appear in page pool till the and of moving database.
	 */
	dst_prefix_copy = pstrdup(dst_prefix);
	o_tables_evict(dbOid, &evicted);

	o_verify_dir_exists_or_create(dst_prefix_copy, NULL, NULL);
	copydir(src_dbpath, dst_dbpath, false);

	/*
	 * Change tablespace in evicted meta data as well.
	 */
	foreach(lc, evicted)
	{
		EvictedTreeData *evicted_data = NULL;
		Oid			relnode = lfirst_oid(lc);

		/* Clean trees may have only a checkpoint map, not evicted data. */
		o_move_latest_chkp_num(dbOid, relnode, src_tblspcoid, dst_tblspcoid);

		evicted_data = read_evicted_data(dbOid, relnode, src_tblspcoid, true);

		if (evicted_data != NULL)
		{
			/*
			 * Re-key the EVICTED_DATA entry (and its seq_buf tags) to the
			 * destination tablespace: tablespace is part of the tree
			 * identity, so the entry must move with the tree.
			 */
			evicted_data->key.tablespace = dst_tblspcoid;
			evicted_data->freeBuf.tag.key.oids.spcoid = dst_tblspcoid;
			evicted_data->nextChkp.tag.key.oids.spcoid = dst_tblspcoid;
			evicted_data->tmpBuf.tag.key.oids.spcoid = dst_tblspcoid;
			insert_evicted_data(evicted_data);
		}
	}

	list_free(evicted);
	rmtree(src_dbpath, true);

	if (InHotStandby)
	{
		/*
		 * Release locks prior to commit. XXX There is a race condition here
		 * that may allow backends to reconnect, but the window for this is
		 * small because the gap between here and commit is mostly fairly
		 * small and it is unlikely that people will be dropping databases
		 * that we are trying to connect to anyway.
		 */
		UnlockSharedObjectForSession(DatabaseRelationId, dbOid, 0, AccessExclusiveLock);
	}
	pfree(dst_prefix_copy);
	pfree(src_dbpath);
	pfree(dst_dbpath);
}

static void
invalidate_typcache(void)
{
	SharedInvalidationMessage msg;

	msg.cc.id = TYPEOID;
	msg.cc.dbId = InvalidOid;
	msg.cc.hashValue = 0;

	/*
	 * check AddCatcacheInvalidationMessage() for an explanation
	 */
	VALGRIND_MAKE_MEM_DEFINED(&msg, sizeof(msg));

	SendSharedInvalidMessages(&msg, 1);
}

WalParseResult
replay_check_version(const WalReaderState *r)
{
	Assert(r);

	if (r->container.version > ORIOLEDB_WAL_VERSION)
	{
		/* WAL from future version */
		return WALPARSE_BAD_VERSION;
	}

	recoveryHeapTransactionId = InvalidTransactionId;

	return WALPARSE_OK;
}

WalParseResult
replay_on_container(WalReaderState *r)
{
	if (r->container.flags & WAL_CONTAINER_HAS_XACT_INFO)
	{
		/*
		 * Store PG xid from WAL_CONTAINER_XACT_INFO to build
		 * SYS_TREES_CATALOG_XID_UNDO_LOCATION mapping in recovery for
		 * following logical decoding
		 */
		recoveryHeapTransactionId = r->container.xact_info.xid;
	}

	return WALPARSE_OK;
}

/*
 * Params of the replay_on_record stop event: the record about to be replayed,
 * and the sys tree it names when it is a WAL_REC_RELATION for one (-1
 * otherwise, including for user relations).
 */
static Jsonb *
replay_record_stopevent_params(WalRecord *rec)
{
	JsonbParseState *state = NULL;
	Jsonb	   *res;
	int			sysTreeNum = -1;
	MemoryContext mctx = MemoryContextSwitchTo(stopevents_cxt);

	if (rec->type == WAL_REC_RELATION && IS_SYS_TREE_OIDS(rec->oids))
		sysTreeNum = rec->oids.relnode;

	pushJsonbValue(&state, WJB_BEGIN_OBJECT, NULL);
	jsonb_push_string_key(&state, "type", wal_type_name(rec->type));
	jsonb_push_int8_key(&state, "systree", sysTreeNum);
	res = JsonbValueToJsonb(pushJsonbValue(&state, WJB_END_OBJECT, NULL));
	MemoryContextSwitchTo(mctx);

	return res;
}

WalParseResult
replay_on_record(WalReaderState *r, WalRecord *rec)
{
	ReplayWalDescCtx *ctx = (ReplayWalDescCtx *) r->ctx;

	Assert(rec);

	elog(DEBUG4, "[%s] GET RTYPE %d `%s`", __func__, rec->type, wal_type_name(rec->type));

	if (ctx->fate_only &&
		rec->type != WAL_REC_XID &&
		rec->type != WAL_REC_ROLLBACK &&
		rec->type != WAL_REC_JOINT_COMMIT)
		return WALPARSE_OK;

	/*
	 * Stall hook for the
	 * test_checkpoint_abort_snapshot_resurrects_aborted_oxid). Blocking the
	 * recovery leader here stops WAL dispatch to the recovery workers while
	 * the walreceiver keeps writing the incoming stream to disk, so a backlog
	 * accumulates.  When released, the leader bursts through the backlog
	 * (dispatch is cheap) far ahead of the workers (apply is not), so
	 * get_workers_commit_ptr() stays low and the finished_list drain cannot
	 * remove a resurrected in-flight oxid before the deferred
	 * WAL_REC_ROLLBACK re-finds it (found=1) on the leader.  That test parks
	 * on the next record after arming, so it arms match-all with
	 * pg_stopevent_set('replay_on_record', 'true').
	 *
	 * The record's type and, for a sys tree, the tree it is about to switch
	 * to are pushed as params, which is what lets a test park at a chosen
	 * point inside a DDL's replay -- '$.type == "RELATION" && $.systree == 2'
	 * stops just before the O_TABLES modifies, with the O_INDICES ones for
	 * the same statement already applied.  Runtime-gated by
	 * orioledb.enable_stopevents (off in production).
	 */
	if (STOPEVENTS_ENABLED())
	{
		Jsonb	   *params = replay_record_stopevent_params(rec);

		STOPEVENT(STOPEVENT_REPLAY_ON_RECORD, params);
	}

	switch (rec->type)
	{
		case WAL_REC_XID:
			advance_oxids(rec->oxid);
			recovery_switch_to_oxid(rec->oxid, -1);

			/*
			 * Remember the heap xid this transaction rides on.  A transaction
			 * that reaches its commit without an oxid -- a read-only
			 * statement, say -- and only acquires one afterwards, inside
			 * PreCommit_on_commit_actions(), can never get a finish record of
			 * its own: wal_joint_commit() is emitted from
			 * XACT_EVENT_PRE_COMMIT, already past, and XACT_EVENT_COMMIT runs
			 * after RecordTransactionCommit().  Its verdict lives in the heap
			 * xid alone, and recovery_finish() reads it from there.
			 */
			if (TransactionIdIsValid(rec->heapXid) &&
				!TransactionIdIsValid(cur_recovery_xid_state->xid))
				cur_recovery_xid_state->xid = rec->heapXid;
			if (TransactionIdIsValid(rec->logicalXid) &&
				!TransactionIdIsValid(cur_recovery_xid_state->logicalXid))
				cur_recovery_xid_state->logicalXid = rec->logicalXid;
			break;

		case WAL_REC_SWITCH_LOGICAL_XID:
		case WAL_REC_SUBXACT_ABORT:
			/* Ignore */
			break;

		case WAL_REC_COMMIT:
		case WAL_REC_ROLLBACK:
			{
				bool		commit,
							sync = false,
							needsFeedback;

				XLogRecPtr	xlogPtr = ctx->xlogRecPtr + rec->offset;

				recovery_xmin = Max(recovery_xmin, rec->u.finish.xmin);
				update_run_xmin();

				Assert(ctx->sys_tree_num <= 0 || sys_tree_supports_transactions(ctx->sys_tree_num));

				commit = (rec->type == WAL_REC_COMMIT);

				Assert(rec->oxid != InvalidOXid);

				if (cur_recovery_xid_state == NULL)
				{
					elog(LOG, "WAL record %s lacks XID state", wal_type_name(rec->type));
					return WALPARSE_BAD_TYPE;
				}

				/*
				 * A transaction that rides on a heap xid is settled by
				 * o_xact_redo_hook() on the builtin record, and on the abort
				 * path that record comes *first*: RecordTransactionAbort()
				 * runs before XACT_EVENT_ABORT, where wal_rollback() writes
				 * this record.  Settling it a second time would push the same
				 * state onto finished_list twice -- which closes that list
				 * into a cycle, so its drain walks an entry it already freed.
				 * The verdicts always agree (a builtin abort record and an
				 * OrioleDB rollback record describe the same abort), so the
				 * second settle is simply dropped.
				 */
				if (!COMMITSEQNO_IS_INPROGRESS(cur_recovery_xid_state->csn))
				{
					rec->oxid = InvalidOXid;
					break;
				}

				if (!ctx->single)
				{
					workers_send_oxid_finish(ctx->xlogRecEndPtr,
											 cur_recovery_xid_state->needs_feedback,
											 commit);
					if (cur_recovery_xid_state->systree_modified || cur_recovery_xid_state->checkpoint_xid)
					{
						sync = true;
						workers_synchronize(xlogPtr, false);
						if (cur_recovery_xid_state->invalidate_typcache)
							invalidate_typcache();
					}
				}
				else
				{
					sync = true;
					pg_atomic_write_u64(recovery_ptr, xlogPtr);
					if (cur_recovery_xid_state->invalidate_typcache)
						invalidate_typcache();

				}

				needsFeedback = ctx->single && cur_recovery_xid_state->needs_feedback;

				recovery_finish_current_oxid(commit ? COMMITSEQNO_MAX_NORMAL - 1 : COMMITSEQNO_ABORTED,
											 xlogPtr, -1, sync);
				elog(DEBUG1, "OrioleDB recovery %s transaction with oxid=" UINT64_FORMAT ". "
					 "Next WAL record starts at LSN %X/%X",
					 commit ? "committed" : "aborted", rec->oxid,
					 LSN_FORMAT_ARGS(ctx->xlogRecEndPtr));
				rec->oxid = InvalidOXid;

				if (needsFeedback)
					WalRcvForceReply();

				break;
			}

		case WAL_REC_JOINT_COMMIT:
			if (cur_recovery_xid_state == NULL)
			{
				elog(LOG, "WAL record %s lacks XID state", wal_type_name(rec->type));
				return WALPARSE_BAD_TYPE;
			}

			cur_recovery_xid_state->xid = rec->u.joint_commit.xid;
			elog(DEBUG1, "OrioleDB recovery committed transaction (xid, oxid)="
				 "(%u, " UINT64_FORMAT "). Next WAL record starts at LSN %X/%X",
				 cur_recovery_xid_state->xid, rec->oxid,
				 LSN_FORMAT_ARGS(ctx->xlogRecEndPtr));

			recovery_xmin = Max(recovery_xmin, rec->u.joint_commit.xmin);
			update_run_xmin();
			if (!cur_recovery_xid_state->in_joint_commit_list)
			{
				dlist_push_tail(&joint_commit_list,
								&cur_recovery_xid_state->joint_commit_list_node);
				cur_recovery_xid_state->in_joint_commit_list = true;
			}
			break;

		case WAL_REC_REPLAY_FEEDBACK:
			if (cur_recovery_xid_state == NULL)
			{
				elog(LOG, "WAL record %s lacks XID state", wal_type_name(rec->type));
				return WALPARSE_BAD_TYPE;
			}
			cur_recovery_xid_state->needs_feedback = true;
			break;

		case WAL_REC_RELATION:
			{
				OIndexType	ix_type = rec->u.relation.treeType;

				rec->relreplident = REPLICA_IDENTITY_DEFAULT;

				if (IS_SYS_TREE_OIDS(rec->oids))
				{
					if (rec->oids.relnode < 1 || rec->oids.relnode > SYS_TREES_NUM)
					{
						elog(LOG, "WAL record %s has out-of-range sys tree number %u",
							 wal_type_name(rec->type), rec->oids.relnode);
						return WALPARSE_BAD_TYPE;
					}
					ctx->sys_tree_num = rec->oids.relnode;
				}
				else
					ctx->sys_tree_num = -1;

				if (ctx->sys_tree_num > 0)
				{
					ctx->descr = NULL;
					ctx->indexDescr = NULL;
					Assert(sys_tree_get_storage_type(ctx->sys_tree_num) == BTreeStoragePersistence);
				}
				else if (ix_type == oIndexInvalid)
				{
					ctx->descr = o_fetch_table_descr(rec->oids);
					ctx->indexDescr = ctx->descr ? GET_PRIMARY(ctx->descr) : NULL;
				}
				else
				{
					Assert(ix_type == oIndexToast || ix_type == oIndexBridge);
					ctx->descr = NULL;
					ctx->indexDescr = o_fetch_index_descr(rec->oids, ix_type,
														  false, NULL);
				}

				if (ctx->sys_tree_num == -1 && (ctx->descr || ctx->indexDescr))
				{
					char	   *prefix;
					char	   *db_prefix;
					ORelOids	oids;
					Oid			tablespace;

					if (ctx->descr)
					{
						oids = GET_PRIMARY(ctx->descr)->desc.oids;
						tablespace = GET_PRIMARY(ctx->descr)->desc.oids.spcoid;
					}
					else
					{
						Assert(ctx->indexDescr);
						oids = ctx->indexDescr->oids;
						tablespace = ctx->indexDescr->desc.oids.spcoid;
					}
					o_get_prefixes_for_tablespace(oids.datoid, tablespace,
												  &prefix, &db_prefix);
					o_verify_dir_exists_or_create(prefix, NULL, NULL);
					o_verify_dir_exists_or_create(db_prefix, NULL, NULL);
					pfree(db_prefix);
				}

				break;
			}

		case WAL_REC_RELREPLIDENT:
			/* Unused yet */
			break;

		case WAL_REC_O_TABLES_META_LOCK:
			if (cur_recovery_xid_state == NULL)
			{
				elog(LOG, "WAL record %s lacks XID state", wal_type_name(rec->type));
				return WALPARSE_BAD_TYPE;
			}
			Assert(!cur_recovery_xid_state->o_tables_meta_locked);

			/*
			 * Do NOT take oTablesMetaLock here.  The enclosed
			 * O_TABLES/O_INDICES modifies are applied in place (the overwrite
			 * recovery callbacks are idempotent against the fuzzy sys-tree
			 * image); we only track that the window is open, for
			 * handle_o_tables_meta_unlock()'s own guard.
			 */
			cur_recovery_xid_state->o_tables_meta_locked = true;
			elog(DEBUG3, "[%s] META_LOCK for [ %u %u %u ] ctx->sys_tree_num %d", __func__,
				 rec->oids.datoid, rec->oids.reloid, rec->oids.relnode, ctx->sys_tree_num);
			break;

		case WAL_REC_DATABASE_COPY:
			{
				XLogRecPtr	xlogPtr = ctx->xlogRecPtr + rec->offset;

				if (!ctx->single)
					workers_synchronize(xlogPtr, true);

				if (OidIsValid(rec->u.dbcopy.dst_tblspc))
					handle_movedb(rec->u.dbcopy.datOid,
								  rec->u.dbcopy.src_tblspc,
								  rec->u.dbcopy.dst_tblspc);
				else
					(void) destroy_tablespace_directories(rec->u.dbcopy.src_tblspc,
														  true);

				if (!ctx->single)
					workers_synchronize(xlogPtr + 1, true);

				break;
			}

		case WAL_REC_DATABASE_TEMPLATE_CHECKPOINT:
			{
				XLogRecPtr	xlogPtr = ctx->xlogRecPtr + rec->offset;

				if (!ctx->single)
					workers_synchronize(xlogPtr, true);

				o_checkpoint_before_database_copy();

				if (!ctx->single)
					workers_synchronize(xlogPtr + 1, true);

				break;
			}

		case WAL_REC_DATABASE_CREATE_COPY:
			{
				XLogRecPtr	xlogPtr = ctx->xlogRecPtr + rec->offset;

				if (!ctx->single)
					workers_synchronize(xlogPtr, true);

				o_tables_copy_database_files(rec->u.dbcreate_copy.src_datoid, rec->u.dbcreate_copy.dst_datoid);

				if (!ctx->single)
					workers_synchronize(xlogPtr + 1, true);

				break;
			}

		case WAL_REC_O_TABLES_META_UNLOCK:
			{
				XLogRecPtr	xlogPtr = ctx->xlogRecPtr + rec->offset;

				elog(DEBUG3, "[%s] META_UNLOCK for [ %u %u %u; old: %u ] ctx->sys_tree_num %d", __func__,
					 rec->u.unlock.oids.datoid, rec->u.unlock.oids.reloid, rec->u.unlock.oids.relnode, rec->u.unlock.oldRelnode, ctx->sys_tree_num);

				if (!ctx->single)
					workers_synchronize(xlogPtr, true);

				/*
				 * No Assert(o_tables_meta_locked) here: with the fuzzy
				 * sys-tree checkpoint, recovery legitimately starts at a
				 * sysTreesStartPtr that is past some window's META_LOCK (a
				 * window whose sys-tree changes are already fully in the
				 * checkpoint image).  We then see its UNLOCK with no matching
				 * META_LOCK; handle_o_tables_meta_unlock() returns early in
				 * that case (nothing to reconcile).  The old exact-cut
				 * invariant that an UNLOCK always had its META_LOCK no longer
				 * holds.
				 */
				handle_o_tables_meta_unlock(rec->u.unlock.oids, rec->u.unlock.oldRelnode);

				if (!ctx->single)
					workers_synchronize(xlogPtr + 1, true);

				if (!ctx->single)
					clean_workers_oids();

				break;
			}

		case WAL_REC_TRUNCATE:
			{
				XLogRecPtr	xlogPtr = ctx->xlogRecPtr + rec->offset;

				if (!ctx->single)
					workers_synchronize(xlogPtr, true);

				o_truncate_table(rec->u.truncate.oids, true);

				AcceptInvalidationMessages();
				if (!ctx->single)
					clean_workers_oids();

				break;
			}

		case WAL_REC_SAVEPOINT:
			if (cur_recovery_xid_state == NULL)
			{
				elog(LOG, "WAL record %s lacks XID state", wal_type_name(rec->type));
				return WALPARSE_BAD_TYPE;
			}
			recovery_savepoint(rec->u.savepoint.parentSubid, -1);
			if (!ctx->single)
				workers_send_savepoint(rec->u.savepoint.parentSubid);
			break;

		case WAL_REC_ROLLBACK_TO_SAVEPOINT:
			{
				XLogRecPtr	xlogPtr = ctx->xlogRecPtr + rec->offset;

				if (cur_recovery_xid_state == NULL)
				{
					elog(LOG, "WAL record %s lacks XID state", wal_type_name(rec->type));
					return WALPARSE_BAD_TYPE;
				}

				if (!ctx->single)
				{
					workers_send_rollback_to_savepoint(xlogPtr, rec->u.rb_to_sp.parentSubid);
					workers_synchronize(xlogPtr, false);
				}
				recovery_rollback_to_savepoint(rec->u.rb_to_sp.parentSubid, -1);
				break;
			}

		case WAL_REC_CIC_WRITERS_DIRECT:
		case WAL_REC_CIC_DRAIN_BARRIER:
		case WAL_REC_CIC_INDEX_VALID:
			{
				/*
				 * Phase-transition record for CREATE INDEX CONCURRENTLY. Real
				 * handling (catchup-mode switch, drain barrier, state flip)
				 * is wired in by task #49.  For now we just log so the
				 * records are observable in standby logs.
				 */
				elog(DEBUG1,
					 "OrioleDB CIC phase record %d for index (%u,%u,%u) table (%u,%u,%u) version=%u",
					 rec->type,
					 rec->oids.datoid, rec->oids.reloid, rec->oids.relnode,
					 rec->u.cic_phase.tableOids.datoid,
					 rec->u.cic_phase.tableOids.reloid,
					 rec->u.cic_phase.tableOids.relnode,
					 rec->u.cic_phase.indexVersion);
				break;
			}

		case WAL_REC_BRIDGE_ERASE:
			{
				if (ctx->indexDescr == NULL)
				{
					/* nothing to do here */
					return WALPARSE_OK;
				}

				if (ctx->single)
				{
					replay_erase_bridge_item(ctx->indexDescr, &rec->u.bridge_erase.iptr);
				}
				else
				{
					uint32		hash;
					OTuple		tuple;

					hash = o_hash_iptr(ctx->indexDescr, &rec->u.bridge_erase.iptr);
					tuple.formatFlags = 0;
					tuple.data = (Pointer) &rec->u.bridge_erase.iptr;
					worker_send_modify(GET_WORKER_ID(hash), &ctx->indexDescr->desc,
									   RecoveryMsgTypeBridgeErase, tuple, sizeof(ItemPointerData));
				}
				break;
			}

		case WAL_REC_INSERT:
		case WAL_REC_UPDATE:
		case WAL_REC_DELETE:
		case WAL_REC_REINSERT:
		case WAL_REC_UPDATE_PARTIAL:
			{
				OFixedTuple tuple1,
							tuple2;
				XLogRecPtr	xlogPtr = ctx->xlogRecPtr + rec->offset;
				uint16		type = recovery_msg_from_wal_record(rec->type);

				Assert(rec->oxid != InvalidOXid);

				/*
				 * Record that this transaction actually changed something on
				 * the wire.  recovery_finish() asserts on it below the xmin
				 * floor: no such record means the primary took the no-WAL
				 * fast path out of wal_rollback(), which is the only way an
				 * entry can get there having streamed a WAL_REC_XID.
				 */
				Assert(cur_recovery_xid_state == NULL ||
					   cur_recovery_xid_state->oxid == rec->oxid);
				if (cur_recovery_xid_state != NULL)
					cur_recovery_xid_state->wal_modify = true;

				build_fixed_tuples(rec, &tuple1, &tuple2);

				if (ctx->sys_tree_num > 0 && ctx->xlogRecPtr >= checkpoint_state->controlSysTreesStartPtr)
				{
					Assert(sys_tree_supports_transactions(ctx->sys_tree_num));
					recovery_switch_to_oxid(rec->oxid, -1);

					cur_recovery_xid_state->systree_modified = true;
					if (IS_TYPCACHE_SYSTREE(ctx->sys_tree_num))
						cur_recovery_xid_state->invalidate_typcache = true;

					/*
					 * No Assert(o_tables_meta_locked) for O_TABLES modifies:
					 * with the fuzzy sys-tree checkpoint recovery can start
					 * past a window's META_LOCK, so an O_TABLES modify may be
					 * replayed with the flag unset.  Applying it in place is
					 * still correct -- the overwrite recovery callback is
					 * idempotent.
					 */

					/*
					 * Apply the sys-tree modify in place.  Recovery's
					 * overwrite callbacks make re-application idempotent
					 * against the fuzzy sys-tree checkpoint image, so no
					 * deferred atomic-window apply is needed.
					 */
					recovery_apply_systree_modify(ctx->sys_tree_num, type,
												  tuple1.tuple,
												  rec->u.modify.len1,
												  rec->oxid,
												  xlogPtr, ctx->single);
				}

				if (ctx->sys_tree_num > 0 || ctx->indexDescr == NULL)
				{
					/* nothing to do here */
					break;
				}

				/*
				 * Data (PK/toast/SK) records below replayStartPtr are already
				 * in the fuzzy PK image; only sys-tree records are applied in
				 * the [sysTreesStartPtr, replayStartPtr) sys-tree-consistency
				 * stage. Start applying data at replayStartPtr.
				 *
				 * Skipping the data modify here keeps the *current* oxid's
				 * rebuilt UndoLogRegular / UndoLogRegularPageLevel stack
				 * empty throughout stage 0, so an abort of the current oxid
				 * in stage 0 finds nothing to undo.  That is NOT enough on
				 * its own, though: a checkpoint xid (read out of the xids
				 * file into checkpoint_undo_stacks) can also finish inside
				 * stage 0, and *its* captured data-log undo stack is not
				 * empty.  Applying that stack would fetch a data descriptor
				 * before the sys trees are consistent, so
				 * walk_checkpoint_stacks() parks it on
				 * deferred_checkpoint_undo and orioledb_redo() drains it at
				 * the replayStartPtr crossing.  See deferred_checkpoint_undo.
				 */
				if (ctx->xlogRecPtr < checkpoint_state->controlReplayStartPtr)
					break;

				if (ctx->indexDescr->desc.type == oIndexBridge)
				{
					elog(DEBUG3, "WAL change for bridge index");
				}

				Assert(!O_TUPLE_IS_NULL(tuple1.tuple));

				/* Reinsert is processed as DELETE + INSERT */
				if (rec->type == WAL_REC_REINSERT)
				{
					Assert(type == RecoveryMsgTypeReinsert);
					Assert(!O_TUPLE_IS_NULL(tuple2.tuple));

					if (rec->relreplident == REPLICA_IDENTITY_FULL)
					{
						bool		allocated;

						/*
						 * tuple2 (old tuple) representation is full tuple,
						 * not a key. We need to rewrite it with a key.
						 */
						tuple2.tuple = o_btree_tuple_make_key(&(GET_PRIMARY(ctx->descr))->desc, tuple2.tuple, tuple2.tuple.data, true, &allocated);
						Assert(!allocated);
					}

					if (ctx->single)
					{
						recovery_switch_to_oxid(rec->oxid, -1);
						apply_modify_record(ctx->descr, ctx->indexDescr, RecoveryMsgTypeDelete, tuple2.tuple);
						apply_modify_record(ctx->descr, ctx->indexDescr, RecoveryMsgTypeInsert, tuple1.tuple);
					}
					else
					{
						spread_idx_modify(&ctx->indexDescr->desc, RecoveryMsgTypeDelete, tuple2.tuple);
						spread_idx_modify(&ctx->indexDescr->desc, RecoveryMsgTypeInsert, tuple1.tuple);
					}
				}
				else			/* WAL_REC_INSERT, WAL_REC_UPDATE or
								 * WAL_REC_DELETE */
				{
					if (rec->relreplident == REPLICA_IDENTITY_FULL)
					{
						if (rec->type == WAL_REC_DELETE)
						{
							bool		allocated;

							/*
							 * tuple1 representation is full tuple, not a key.
							 * We need to rewrite it with a key.
							 */
							tuple1.tuple = o_btree_tuple_make_key(&(GET_PRIMARY(ctx->descr))->desc, tuple1.tuple, tuple1.tuple.data, true, &allocated);
							Assert(!allocated);
							Assert(O_TUPLE_IS_NULL(tuple2.tuple));
						}
						else if (rec->type == WAL_REC_UPDATE)
						{
							/*
							 * tuple2 from WAL record could be safely ignored
							 * (it's needed only for logical decoding).
							 */
							Assert(!O_TUPLE_IS_NULL(tuple2.tuple));
						}
						else
						{
							Assert(O_TUPLE_IS_NULL(tuple2.tuple));
						}
					}
					else
					{
						Assert(O_TUPLE_IS_NULL(tuple2.tuple));
					}

					if (ctx->single)
					{
						recovery_switch_to_oxid(rec->oxid, -1);
						if (type == RecoveryMsgTypeUpdatePartial)
						{
							ctx->descr = recovery_partial_update_descr(ctx->descr,
																	   tuple1.tuple);
							ctx->indexDescr = GET_PRIMARY(ctx->descr);
						}
						apply_modify_record(ctx->descr, ctx->indexDescr, type, tuple1.tuple);
					}
					else if (type == RecoveryMsgTypeUpdatePartial)
					{
						spread_partial_update(&ctx->indexDescr->desc,
											  tuple1.tuple,
											  rec->u.modify.len1);
					}
					else
					{
						spread_idx_modify(&ctx->indexDescr->desc, type, tuple1.tuple);
					}
				}

				break;
			}

		default:
			break;
	}

	return WALPARSE_OK;
}

/*
 * Replays a single orioledb WAL container.
 */
bool
replay_container(Pointer startPtr, Pointer endPtr,
				 bool single, XLogRecPtr xlogRecPtr, XLogRecPtr xlogRecEndPtr)
{
	ReplayWalDescCtx dctx = {
		.single = single,
		.fate_only = false,
		.xlogRecPtr = xlogRecPtr,
		.xlogRecEndPtr = xlogRecEndPtr,
		.sys_tree_num = -1,
		.descr = NULL,
		.indexDescr = NULL
	};

	WalReaderState r = {
		.start = startPtr,
		.end = endPtr,
		.ptr = startPtr,
		.container = {0},
		.ctx = &dctx,
		.check_version = replay_check_version,
		.on_container = replay_on_container,
		.on_record = replay_on_record
	};

	WalParseResult st = wal_parse_container(&r, true);

	if (st != WALPARSE_OK)
		return false;

	update_recovery_undo_loc_flush(single, -1);
	return true;
}

/*
 * Replays only what tells the rest of recovery that the transaction exists
 * and how it ended: its WAL_REC_XID, and its WAL_REC_ROLLBACK or
 * WAL_REC_JOINT_COMMIT.  Safe recovery uses it for the transactions whose
 * changes it rejects.  The oxid is still accounted for (next oxid, rollback
 * of what a checkpoint captured, the rollback record recovery_finish() emits
 * for in-flight oxids), but none of its changes is applied.
 */
bool
replay_container_fate_only(Pointer startPtr, Pointer endPtr,
						   XLogRecPtr xlogRecPtr, XLogRecPtr xlogRecEndPtr)
{
	ReplayWalDescCtx dctx = {
		.single = true,
		.fate_only = true,
		.xlogRecPtr = xlogRecPtr,
		.xlogRecEndPtr = xlogRecEndPtr,
		.sys_tree_num = -1,
		.descr = NULL,
		.indexDescr = NULL
	};

	WalReaderState r = {
		.start = startPtr,
		.end = endPtr,
		.ptr = startPtr,
		.container = {0},
		.ctx = &dctx,
		.check_version = replay_check_version,
		.on_container = replay_on_container,
		.on_record = replay_on_record
	};

	if (wal_parse_container(&r, true) != WALPARSE_OK)
		return false;

	update_recovery_undo_loc_flush(true, -1);
	return true;
}

/*
 * Is the oxid a transaction the checkpoint recovery started from caught in
 * progress?  Its earlier changes are in the checkpointed trees already.
 */
bool
recovery_oxid_is_checkpoint_xid(OXid oxid)
{
	RecoveryXidState *state;

	if (recovery_xid_state_hash == NULL)
		return false;

	state = (RecoveryXidState *) hash_search(recovery_xid_state_hash, &oxid,
											 HASH_FIND, NULL);
	return state != NULL && state->checkpoint_xid;
}

/*
 * Make the heap transaction xid settle the oxid, as WAL_REC_JOINT_COMMIT
 * does.  For an oxid whose WAL has no finish record of its own.
 */
void
recovery_settle_with_heap_xid(OXid oxid, TransactionId xid)
{
	recovery_switch_to_oxid(oxid, -1);
	cur_recovery_xid_state->xid = xid;
	if (!cur_recovery_xid_state->in_joint_commit_list)
	{
		dlist_push_tail(&joint_commit_list,
						&cur_recovery_xid_state->joint_commit_list_node);
		cur_recovery_xid_state->in_joint_commit_list = true;
	}
}

/*
 * The oldest WAL location an OrioleDB restartpoint must still replay from,
 * or InvalidXLogRecPtr when there is none beyond the replay position.
 */
XLogRecPtr
recovery_restart_held_ptr(void)
{
	return pg_atomic_read_u64(recovery_held_ptr);
}

bool
recovery_is_safe_mode(void)
{
	return *recovery_safe_process;
}

/*
 * Hook for replaying builtin commit record.  Performs joint commit.
 */
void
o_xact_redo_hook(TransactionId xid, XLogRecPtr lsn, bool commit)
{
	dlist_mutable_iter miter;
	bool		single = *recovery_single_process;

	if (*recovery_safe_process)
		safe_recovery_xact_redo(xid, lsn, commit);

	dlist_foreach_modify(miter, &joint_commit_list)
	{
		RecoveryXidState *state;
		bool		sync = false;

		state = dlist_container(RecoveryXidState, joint_commit_list_node, miter.cur);
		Assert(state->in_joint_commit_list);

		if (state->xid != xid)
			continue;

		recovery_switch_to_oxid(state->oxid, -1);

		Assert(cur_recovery_xid_state != NULL);
		if (!single)
		{
			workers_send_oxid_finish(lsn,
									 cur_recovery_xid_state->needs_feedback,
									 commit);
			if (cur_recovery_xid_state->systree_modified ||
				cur_recovery_xid_state->checkpoint_xid)
			{
				sync = true;
				workers_synchronize(lsn, false);
				if (cur_recovery_xid_state->invalidate_typcache)
					invalidate_typcache();
			}
		}
		else
		{
			sync = true;
			pg_atomic_write_u64(recovery_ptr, lsn);
			if (cur_recovery_xid_state->invalidate_typcache)
				invalidate_typcache();
		}

		/* unlinks the entry from joint_commit_list */
		recovery_finish_current_oxid(commit ? COMMITSEQNO_MAX_NORMAL - 1 : COMMITSEQNO_ABORTED,
									 lsn, -1, sync);

		/*
		 * Keep going: several oxids can ride on one heap xid, and all of them
		 * are settled by this record.
		 */
	}

	/* A rollback makes the workers apply undo */
	if (!single && workers_pool != NULL)
		track_applied_record(GetXLogReplayRecPtr(NULL));
}

/*
 * Sends the message to a worker.
 */
static void
worker_send_msg(int worker_id, Pointer msg, uint64 msg_size)
{
	RecoveryWorkerState *state = &workers_pool[worker_id];

	Assert(workers_pool);
	Assert(state);
	Assert(state->handle);
	if ((RECOVERY_QUEUE_BUF_SIZE - state->queue_buf_len) < msg_size)
		worker_queue_flush(worker_id);

	memcpy(state->queue_buf + state->queue_buf_len, msg, msg_size);
	state->queue_buf_len += msg_size;
}

static void
delay_if_queued_for_idxbuild(void)
{
	while (idxbuild_oids_hash)
	{
		HASH_SEQ_STATUS hash_seq;
		RecoveryIdxBuildQueueState *cur;

		o_worker_handle_interrupts();

		/* Remove hash entries for completed indexes */
		hash_seq_init(&hash_seq, idxbuild_oids_hash);
		while ((cur = (RecoveryIdxBuildQueueState *) hash_seq_search(&hash_seq)) != NULL)
		{
			if (cur->position <= pg_atomic_read_u64(recovery_index_completed_pos))
				hash_search(idxbuild_oids_hash, &cur->oids, HASH_REMOVE, NULL);
		}

		/* All completed ? */
		if (hash_get_num_entries(idxbuild_oids_hash) == 0)
			break;

		/*
		 * If the index-build leader has exited (BGW_NEVER_RESTART; the
		 * postmaster won't bring it back), no one will ever advance
		 * recovery_index_completed_pos for the still-queued builds and this
		 * loop would spin forever.  Surface the failure -- ereport(FATAL)
		 * from the startup process exits recovery, which is exactly the right
		 * behavior here: a dead leader leaves the replica permanently broken,
		 * and the only safe recovery is a fresh postmaster startup.
		 *
		 * We can only check the leader from the startup process: the
		 * idx-build pool workers are registered (and their handles tracked in
		 * workers_pool) by the leader's own process, not by startup, so
		 * probing them here would read past the end of startup's smaller
		 * workers_pool allocation.
		 */
		if (AmStartupProcess() && !recovery_idx_leader_alive())
			ereport(FATAL,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("orioledb: recovery idx-build leader exited; "
							"cannot complete queued index build")));

		/*
		 * We wait on a condition variable that will wake us as soon as the
		 * pause ends, but we use a timeout so we can check for interrupts
		 * periodically too.
		 */
		ConditionVariableTimedSleep(recovery_index_cv, 1000,
									WAIT_EVENT_PARALLEL_CREATE_INDEX_SCAN);
	}
	ConditionVariableCancelSleep();
}

static void
delay_rels_queued_for_idxbuild(ORelOids oids)
{
	RecoveryIdxBuildQueueState *hash_elem;
	bool		found;

	/*
	 * Delay modify requests if indexes for the relation are requested to be
	 * build but haven't been built yet
	 */
	while (true)
	{
		o_worker_handle_interrupts();

		hash_elem = (RecoveryIdxBuildQueueState *) hash_search(idxbuild_oids_hash,
															   &oids,
															   HASH_FIND,
															   &found);
		if (!found)
		{
			ConditionVariableBroadcast(recovery_index_cv);
			break;
		}

		if (hash_elem->position <= pg_atomic_read_u64(recovery_index_completed_pos))
		{
			/* Remove completed index build and repeat hash search */
			hash_elem = (RecoveryIdxBuildQueueState *) hash_search(idxbuild_oids_hash,
																   &oids,
																   HASH_REMOVE,
																   &found);
		}
		else
		{
			/*
			 * We wait on a condition variable that will wake us as soon as
			 * the pause ends, but we use a timeout so we can check the
			 * HandleStartupProcInterrupts() periodically too.
			 */
			ConditionVariableTimedSleep(recovery_index_cv, 1000,
										WAIT_EVENT_PARALLEL_CREATE_INDEX_SCAN);
		}
	}
	ConditionVariableCancelSleep();
}

/*
 * Sends modify message to a worker.
 */
static void
worker_send_modify(int worker_id, BTreeDescr *desc,
				   RecoveryMsgType recType,
				   OTuple tuple, int tuple_len)
{
	RecoveryMsgHeader *header;
	RecoveryWorkerState *state = &workers_pool[worker_id];
	Pointer		data;
	int			max_msg_size;
	ORelOids	oids;
	OIndexType	type;

	if (!IS_SYS_TREE_OIDS(desc->oids))
	{
		if (desc->type == oIndexPrimary)
		{
			OIndexDescr *id = (OIndexDescr *) desc->arg;

			oids = id->tableOids;
			type = oIndexInvalid;
		}
		else
		{
			Assert(desc->type == oIndexToast || desc->type == oIndexBridge);
			oids = desc->oids;
			type = desc->type;
		}
	}
	else
	{
		oids = desc->oids;
		type = oIndexPrimary;
		Assert(desc->type == oIndexPrimary);
	}

	delay_rels_queued_for_idxbuild(oids);

	max_msg_size = MAXALIGN(sizeof(RecoveryMsgHeader) + sizeof(OXid)
							+ sizeof(ORelOids) + 1
							+ sizeof(int) + 1) + MAXALIGN(tuple_len);

	Assert(recType == RecoveryMsgTypeInsert ||
		   recType == RecoveryMsgTypeUpdate ||
		   recType == RecoveryMsgTypeUpdatePartial ||
		   recType == RecoveryMsgTypeDelete ||
		   recType == RecoveryMsgTypeBridgeErase);

	/*
	 * A message that does not fit the queue at all has to be refused here.
	 * Flushing below only empties the buffer; the copies after it are not
	 * bounded by anything, so an oversized message walks off the end of
	 * queue_buf and over the rest of RecoveryWorkerState.  The assertion at
	 * the end of this function reports that after the fact, and only in a
	 * cassert build.
	 *
	 * No legitimate message reaches this: tuple_len comes from a tuple that
	 * fitted a B-tree page, so it is at most O_BTREE_MAX_TUPLE_SIZE, a third
	 * of a page.  A WAL record whose tuple header claims more than that has
	 * been damaged or tampered with, and the queue is the wrong place to find
	 * out.
	 */
	if (unlikely(max_msg_size > RECOVERY_QUEUE_BUF_SIZE))
		ereport(FATAL,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("OrioleDB recovery message of %d bytes does not fit the %d byte worker queue",
						max_msg_size, RECOVERY_QUEUE_BUF_SIZE),
				 errdetail("Tuple length is %d, at most %d is possible.",
						   tuple_len, (int) O_BTREE_MAX_TUPLE_SIZE)));

	if (RECOVERY_QUEUE_BUF_SIZE - state->queue_buf_len < max_msg_size)
		worker_queue_flush(worker_id);

	data = state->queue_buf + state->queue_buf_len;
	header = (RecoveryMsgHeader *) data;
	header->type = recType;
	data += sizeof(RecoveryMsgHeader);
	state->queue_buf_len += sizeof(RecoveryMsgHeader);

	Assert(cur_recovery_xid_state || recType == RecoveryMsgTypeBridgeErase);
	if (recType != RecoveryMsgTypeBridgeErase &&
		state->oxid != cur_recovery_xid_state->oxid)
	{
		memcpy(data, &cur_recovery_xid_state->oxid, sizeof(OXid));
		data += sizeof(OXid);
		state->queue_buf_len += sizeof(OXid);
		header->type |= RECOVERY_MODIFY_OXID;
		state->oxid = cur_recovery_xid_state->oxid;
		cur_recovery_xid_state->used_by[worker_id] = true;
	}

	if (!ORelOidsIsEqual(state->oids, oids) || state->type != type)
	{
		memcpy(data, &oids, sizeof(ORelOids));
		data += sizeof(ORelOids);
		*data = type;
		data++;
		state->queue_buf_len += sizeof(ORelOids) + 1;
		header->type |= RECOVERY_MODIFY_OIDS;
		state->oids = oids;
		state->type = type;
	}

	if (recType != RecoveryMsgTypeBridgeErase)
	{
		memcpy(data, &tuple_len, sizeof(int));
		data += sizeof(int);
		memcpy(data, &tuple.formatFlags, 1);

		state->queue_buf_len += sizeof(int) + 1;
		state->queue_buf_len = MAXALIGN(state->queue_buf_len);
		data = state->queue_buf + state->queue_buf_len;

		memcpy(data, tuple.data, tuple_len);
		state->queue_buf_len += tuple_len;
		state->queue_buf_len = MAXALIGN(state->queue_buf_len);
	}
	else
	{
		memcpy(data, tuple.data, sizeof(ItemPointerData));
		state->queue_buf_len += sizeof(ItemPointerData);
		state->queue_buf_len = MAXALIGN(state->queue_buf_len);
	}
	Assert(state->queue_buf_len <= RECOVERY_QUEUE_BUF_SIZE);
}

/*
 * Sends recovery finish message to all workers in the pool.
 */
static void
workers_send_finish(bool send_to_idx_pool)
{
	RecoveryMsgEmpty finish_msg;
	RecoveryWorkerState *state;
	int			i;
	int			start,
				finish;

	if (send_to_idx_pool)
	{
		Assert(recovery_idx_pool_size_guc);
		start = index_build_first_worker;
		finish = index_build_last_worker;
	}
	else
	{
		start = 0;
		finish = recovery_idx_pool_size_guc ? index_build_leader : recovery_last_worker;
	}

	for (i = start; i <= finish; i++)
	{
		state = &workers_pool[i];

		finish_msg.header.type = RecoveryMsgTypeFinished;
		if (RECOVERY_QUEUE_BUF_SIZE - state->queue_buf_len < sizeof(RecoveryMsgEmpty))
			worker_queue_flush(i);

		memcpy(state->queue_buf + state->queue_buf_len, &finish_msg, sizeof(RecoveryMsgEmpty));
		state->queue_buf_len += sizeof(RecoveryMsgEmpty);
		worker_queue_flush(i);
	}
}

/*
 * Sends savepoint message to workers with active the oxid in the pool.
 */
static void
workers_send_savepoint(SubTransactionId parentSubId)
{
	RecoveryWorkerState *state;
	RecoveryMsgSavepoint msg;
	int			i;

	Assert(cur_recovery_xid_state);

	msg.header.type = RecoveryMsgTypeSavepoint;
	msg.oxid = cur_recovery_xid_state->oxid;
	msg.parentSubId = parentSubId;

	for (i = 0; i < recovery_pool_size_guc; i++)
	{
		if (cur_recovery_xid_state->used_by[i])
		{
			state = &workers_pool[i];
			state->oxid = InvalidOXid;

			worker_send_msg(i, (Pointer) &msg, sizeof(msg));

			if (EnableHotStandby)
			{
				/* we need to apply recovery records as fast as we can */
				worker_queue_flush(i);
			}
		}
	}
}

/*
 * Sends rollback to savepoint message to workers with active the oxid in the pool.
 */
static void
workers_send_rollback_to_savepoint(XLogRecPtr ptr,
								   SubTransactionId parentSubId)
{
	RecoveryWorkerState *state;
	RecoveryMsgRollbackToSavepoint msg;
	int			i;

	Assert(cur_recovery_xid_state);

	msg.header.type = RecoveryMsgTypeRollbackToSavepoint;
	msg.oxid = cur_recovery_xid_state->oxid;
	msg.ptr = ptr;
	msg.parentSubId = parentSubId;

	for (i = 0; i < recovery_pool_size_guc; i++)
	{
		if (cur_recovery_xid_state->used_by[i])
		{
			state = &workers_pool[i];
			state->oxid = InvalidOXid;

			worker_send_msg(i, (Pointer) &msg, sizeof(msg));

			if (EnableHotStandby)
			{
				/* we need to apply recovery records as fast as we can */
				worker_queue_flush(i);
			}
		}
	}
	pg_atomic_write_u64(recovery_ptr, ptr);
}

/*
 * Sends commit or rollback message to workers with active the oxid in the pool.
 */
void
workers_send_oxid_finish(XLogRecPtr ptr, bool needsFeedback, bool commit)
{
	RecoveryWorkerState *state;
	RecoveryMsgOXidPtr oxid_ptr_record;
	int			i;

	oxid_ptr_record.header.type = commit ? RecoveryMsgTypeCommit : RecoveryMsgTypeRollback;
	oxid_ptr_record.oxid = cur_recovery_xid_state->oxid;
	oxid_ptr_record.ptr = ptr;
	oxid_ptr_record.needsFeedback = needsFeedback;

	for (i = 0; i < recovery_pool_size_guc; i++)
	{
		/*
		 * Notify workers who participated in the current transaction.  For
		 * transactions that participated in the checkpoint xids file, we
		 * notify them by phone because all the works read the xids file and
		 * need to update their local hashes.
		 */
		if (cur_recovery_xid_state->used_by[i] ||
			cur_recovery_xid_state->checkpoint_xid)
		{
			state = &workers_pool[i];

			/*
			 * Unconditionally reset cached oxid.  The worker will call
			 * recovery_switch_to_oxid() when processing this message,
			 * changing its recovery_oxid regardless of what was cached. We
			 * must invalidate our cache to match, so that the next modify
			 * message always sends the oxid explicitly.
			 */
			state->oxid = InvalidOXid;

			worker_send_msg(i, (Pointer) &oxid_ptr_record, sizeof(oxid_ptr_record));

			if (EnableHotStandby)
			{
				/* we need to apply recovery records as fast as we can */
				worker_queue_flush(i);
			}
		}
	}
	pg_atomic_write_u64(recovery_ptr, ptr);
}

/*
 * Synchronize execution with workers.
 *
 * Actually used only before delete a relnode. We can hold a list of relnodes
 * used by workers and synchronize only with needed workers. But we assume that
 * it does not happen too often and we can use this simple solution.
 */
void
workers_synchronize(XLogRecPtr ptr, bool send_synchronize)
{
	int			i;

	if (send_synchronize)
	{
		RecoveryMsgPtr sync_msg;

		sync_msg.header.type = RecoveryMsgTypeSynchronize;
		sync_msg.ptr = ptr;
		for (i = 0; i < recovery_pool_size_guc; i++)
		{
			worker_send_msg(i, (Pointer) &sync_msg, sizeof(sync_msg));
			worker_queue_flush(i);
		}
		pg_atomic_write_u64(recovery_ptr, ptr);
	}

	for (i = 0; i < recovery_pool_size_guc && !unexpected_worker_detach; i++)
	{
		int			j = 0;

		while (pg_atomic_read_u64(&worker_ptrs[i].commitPtr) < ptr &&
			   workers_pool[i].queue)
		{
			BgwHandleStatus status;
			pid_t		pid;

			o_worker_handle_interrupts();

			pg_usleep(10);

			if (j % 100 == 0)
			{
				status = GetBackgroundWorkerPid(workers_pool[i].handle, &pid);
				if (status != BGWH_STARTED && status != BGWH_NOT_YET_STARTED)
				{
					unexpected_worker_detach = true;
					break;
				}
			}
			j++;
		}
	}
}


/*
 * Notify workers that toast reached consistent state.
 */
static void
workers_notify_toast_consistent(void)
{
	RecoveryMsgEmpty msg;
	int			i;

	msg.header.type = RecoveryMsgTypeToastConsistent;

	for (i = 0; i < recovery_pool_size_guc; i++)
	{
		worker_send_msg(i, (Pointer) &msg, sizeof(msg));
		worker_queue_flush(i);
	}
}

/*
 * Flushes a queue buffer to the queue.
 *
 * A full queue is ordinary backpressure and the wait for room is the
 * ordinary answer to it, but the wait must not be one we cannot come back
 * from.  shm_mq wakes a blocked sender when the reader detaches, and that is
 * the whole of its answer: a worker that goes away without the detach
 * reaching us leaves this waiting for ever.  On a standby that is the
 * startup process, and the startup process does not act on a shutdown
 * request from CHECK_FOR_INTERRUPTS() -- it acts on it in the redo loop it
 * is no longer in -- so the node then cannot be stopped at all.  Issue #1197
 * is that, costing a valgrind cell its full timeout twice.
 *
 * So wait in steps, and at each step ask what the code just above already
 * asks while waiting for a worker to catch up: is the worker still there?
 * That answer does not depend on the queue handshake.  The wait itself stays
 * a latch wait, which the reader sets on every read, so backpressure costs
 * no more than it did.
 */
static void
worker_queue_flush(int worker_id)
{
	RecoveryWorkerState *state = &workers_pool[worker_id];
	shm_mq_result result;

	queue_buf_busy++;
	for (;;)
	{
		int			rc;
		BgwHandleStatus status;
		pid_t		pid;

		/*
		 * Retrying with the same buffer is how shm_mq means a non-waiting
		 * send to be finished: a partial message is remembered in the handle,
		 * so state->queue_buf_len must not move until we are done.
		 */
		result = shm_mq_send(state->queue, state->queue_buf_len,
							 state->queue_buf, true, true);
		if (result != SHM_MQ_WOULD_BLOCK)
			break;

		rc = WaitLatch(MyLatch,
					   WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
					   RECOVERY_QUEUE_FLUSH_WAIT_MS,
					   O_WAIT_EVENT_MQ_SEND);
		ResetLatch(MyLatch);
		o_worker_handle_interrupts();

		if (!(rc & WL_TIMEOUT))
			continue;

		status = GetBackgroundWorkerPid(state->handle, &pid);
		if (status != BGWH_STARTED && status != BGWH_NOT_YET_STARTED)
		{
			result = SHM_MQ_DETACHED;
			break;
		}
	}

	queue_buf_busy--;
	state->queue_buf_len = 0;
	if (result == SHM_MQ_DETACHED)
	{
		unexpected_worker_detach = true;
		return;
	}
	Assert(result == SHM_MQ_SUCCESS);
	state->sentChunks++;
}

/*
 * Applies recovery record to o_tables.
 *
 * We do it by master process to avoid concurrent issues such as:
 *
 * Worker can not fetch table description because another worker does not
 * commit transaction yet.
 */
bool
apply_sys_tree_modify_record(int sys_tree_num, RecoveryMsgType recType, OTuple tup,
							 OXid oxid, CommitSeqNo csn)
{
	bool		result;

	result = apply_btree_modify_record(get_sys_tree(sys_tree_num),
									   recType, tup, oxid, csn);

	return result;
}

/*
 * Spreads the index modify recovery record to the recovery workers pool.
 *
 * Tuples with a same key will be processed by a same worker. This approach
 * helps to apply recovery records for tuples in the right order.
 */
static inline void
spread_idx_modify(BTreeDescr *desc, RecoveryMsgType recType, OTuple rec)
{
	OTuple		key PG_USED_FOR_ASSERTS_ONLY;
	uint32		hash;
	int			key_len,
				tup_len;
	bool		key_pfree PG_USED_FOR_ASSERTS_ONLY;

	switch (recType)
	{
		case RecoveryMsgTypeInsert:
		case RecoveryMsgTypeUpdate:
			tup_len = o_btree_len(desc, rec, OTupleLength);
			hash = o_btree_hash(desc, rec, BTreeKeyLeafTuple);
#ifdef USE_ASSERT_CHECKING
			key = o_btree_tuple_make_key(desc, rec, NULL, true, &key_pfree);
			Assert(hash == o_btree_hash(desc, key, BTreeKeyNonLeafKey));
			if (key_pfree)
				pfree(key.data);
#endif
			worker_send_modify(GET_WORKER_ID(hash), desc,
							   recType, rec, tup_len);
			break;
		case RecoveryMsgTypeDelete:
			key_len = o_btree_len(desc, rec, OKeyLength);
			hash = o_btree_hash(desc, rec, BTreeKeyNonLeafKey);
			worker_send_modify(GET_WORKER_ID(hash), desc, recType,
							   rec, key_len);
			break;
		default:
			Assert(false);
	}
}

/*
 * Sends a WAL_REC_UPDATE_PARTIAL payload to the worker owning its key.
 */
static void
spread_partial_update(BTreeDescr *desc, OTuple payload, int length)
{
	OTuple		key;
	uint32		hash;

	Assert(desc->type == oIndexPrimary);
	key = o_wal_partial_update_get_key(payload.data);
	hash = o_btree_hash(desc, key, BTreeKeyNonLeafKey);
	pfree(key.data);
	worker_send_modify(GET_WORKER_ID(hash), desc,
					   RecoveryMsgTypeUpdatePartial, payload, length);
}

/*
 * Converts wal record type to recovery message type.
 */
static inline RecoveryMsgType
recovery_msg_from_wal_record(WalRecordType rec_type)
{
	switch (rec_type)
	{
		case WAL_REC_INSERT:
			return RecoveryMsgTypeInsert;
		case WAL_REC_DELETE:
			return RecoveryMsgTypeDelete;
		case WAL_REC_UPDATE:
			return RecoveryMsgTypeUpdate;
		case WAL_REC_UPDATE_PARTIAL:
			return RecoveryMsgTypeUpdatePartial;
		case WAL_REC_BRIDGE_ERASE:
			return RecoveryMsgTypeBridgeErase;
		case WAL_REC_REINSERT:

			/*
			 * Temporary one for convenience. Splits down to
			 * RecoveryMsgTypeInsert + RecoveryMsgTypeDelete
			 */
			return RecoveryMsgTypeReinsert;
		default:
			Assert(false);
			elog(ERROR, "Wrong WAL record modify type %d", rec_type);
	}
	return (uint16) 0;			/* keep compiler quiet */
}

static bool
is_process_running(pid_t pid)
{
	if (kill(pid, 0) == 0)
		return true;

	if (errno == ESRCH)
		return false;
	else if (errno == EPERM)
		return true;
	else
		return false;
}

/*
 * Check from non-recovery process that recovery workers are finished.
 */
bool
check_recovery_workers_finished(void)
{
	int			finish = recovery_idx_pool_size_guc ? index_build_leader : recovery_last_worker;
	int			i;

	for (i = recovery_first_worker; i <= finish; i++)
	{
		shm_mq	   *mq = GET_WORKER_QUEUE(i);
		PGPROC	   *receiver = shm_mq_get_receiver(mq);

		if (receiver && receiver->pid > 0 && is_process_running(receiver->pid))
		{
			return false;
		}
	}
	return true;
}
