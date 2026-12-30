/*-------------------------------------------------------------------------
 *
 * undo.c
 *		Implementation of OrioleDB undo log.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/transam/undo.c
 *
 *-------------------------------------------------------------------------
 */
#include "c.h"
#include "postgres.h"

#include <sys/stat.h>
#include <unistd.h>

#include "orioledb.h"

#include "btree/scan.h"
#include "btree/undo.h"
#include "btree/find.h"
#include "btree/page_chunks.h"
#include "catalog/cic_spool.h"
#include "catalog/storage.h"
#include "catalog/o_sys_cache.h"
#include "checkpoint/checkpoint.h"
#include "recovery/recovery.h"
#include "recovery/wal.h"
#include "storage/procarray.h"
#include "tableam/descr.h"
#include "tableam/handler.h"
#include "transam/oxid.h"
#include "transam/undo.h"
#include "utils/o_buffers.h"
#include "utils/page_pool.h"
#include "utils/snapshot.h"
#include "utils/stopevent.h"
#include "replication/syncrep.h"
#include "rewind/rewind.h"
#include "catalog/sys_trees.h"
#include "btree/modify.h"

#include "access/transam.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "storage/fd.h"
#include "storage/lmgr.h"
#include "storage/md.h"
#include "storage/proc.h"
#include "utils/memutils.h"
#include "btree/iterator.h"
#include "replication/slot.h"

#include <ctype.h>
#include <dirent.h>
#include <sched.h>
#include <unistd.h>

/*
 * Regular undo per NUMA node.
 *
 * Handing out every regular undo record from the shared lastUsedLocation,
 * and reserving its location against update_min_undo_locations() one by one,
 * makes a few cache lines of UndoMeta the busiest in the system once many
 * backends modify data -- on a multi-socket machine they bounce between the
 * sockets on every record.  Instead, each NUMA node takes a chunk of the log
 * at a time, and its backends carve their records out of it with an atomic
 * local to the node.
 *
 * update_min_undo_locations() takes the chunks into account in place of the
 * per-record reservations: a backend writing a record from a chunk publishes
 * where it took it in its own proc slot, which keeps the shared chunk line to
 * a single atomic per record, and the current chunk of a node keeps its
 * cursor.  An idle chunk that has fallen behind, or that somebody waits for,
 * is closed at its cursor instead, so that it doesn't hold back what may be
 * evicted.
 *
 * Undo locations must keep growing along a row's version chain and within a
 * transaction (undo stacks, savepoints, command ids).  So a record comes from
 * a chunk whose cursor is past both the record of the previous version and
 * the transaction's last record: its own node's if possible, otherwise
 * another node's, and the shared lastUsedLocation as the last resort.
 *
 * A chunk is reserved from advanceReservedLocation as a whole when it is
 * taken.  What a backend reserves for its records comes from a pool of credit
 * per node and only gets used up by records that come from lastUsedLocation
 * after all.
 */
#define UNDO_NODES_MAX			8
#define UNDO_NODES_MAX_CPUS		1024
#define UNDO_CHUNKS_PER_NODE	2
#define UNDO_CREDIT_REFILL		(1024 * 1024)
#define UNDO_CREDIT_TYPES		2	/* regular and its page-level undo */

/*
 * Neither the chunks nor the credit of the nodes may take more than a small
 * part of the ring: credit stays reserved while nobody uses it, and a chunk
 * is pinned while records are written into it.
 *
 * A node holds at most two refills of credit plus one refill in flight, so
 * the credit of all the nodes takes at most UNDO_CREDIT_RING_SHARES parts of
 * UNDO_RING_SHARE_PARTS.  The backends' own reservations must fit in the
 * rest; undo_shmem_needs() sizes the ring for that.
 */
#define UNDO_RING_SHARE_PARTS	16
#define UNDO_CREDIT_RING_SHARES	3
#define UNDO_NODE_RING_SHARE(undoType) \
	(o_undo_circular_sizes[(int) (undoType)] / \
	 (UNDO_RING_SHARE_PARTS * undoNodes->numNodes))

typedef struct UndoChunk
{
	pg_atomic_uint64 cursor;	/* next location to hand out */
	pg_atomic_uint64 end;		/* end of the chunk, or where it was closed */
	pg_atomic_uint32 gen;		/* odd while the chunk is taken anew */
} UndoChunk;

/*
 * Each part of a node gets a cache line of its own: the credit and the
 * chunks are written by different backends at different times.
 *
 * The memory itself isn't bound to the node.  All nodes share one piece of
 * the main shared memory segment, placed where the postmaster first touches
 * it.  A node's lines are written by its own CPUs and stay in their caches,
 * so the home node of the page matters little: binding each node's part to
 * its node with mbind() made no difference beyond run-to-run noise on a
 * two-socket machine.  With huge pages it would also take a 2MB page per
 * node.
 */
typedef union UndoChunkPadded
{
	UndoChunk	chunk;
	char		pad[PG_CACHE_LINE_SIZE];
} UndoChunkPadded;

typedef union UndoNodeStatePadded
{
	struct
	{
		pg_atomic_uint32 current;	/* index of the chunk to take records from */
		slock_t		lock;		/* serializes taking a new chunk */
	}			s;
	char		pad[PG_CACHE_LINE_SIZE];
} UndoNodeStatePadded;

typedef union UndoNodeCreditPadded
{
	struct
	{
		pg_atomic_uint64 credit;	/* reserved space, not yet given out */
		pg_atomic_uint32 refilling; /* somebody refills the credit */
	}			s;
	char		pad[PG_CACHE_LINE_SIZE];
} UndoNodeCreditPadded;

typedef struct UndoNode
{
	UndoNodeStatePadded state;
	UndoNodeCreditPadded credit[UNDO_CREDIT_TYPES];
	UndoChunkPadded chunks[UNDO_CHUNKS_PER_NODE];
} UndoNode;

/* Allocated at a cache line boundary, nodes first to keep them aligned */
typedef struct UndoNodes
{
	UndoNode	nodes[UNDO_NODES_MAX];

	/*
	 * An idle chunk whose cursor is below this gets closed: somebody waits
	 * for the reserved location to pass it.
	 */
	pg_atomic_uint64 closeBelow;
	int			numNodes;
	int			numCpus;
	uint8		cpuNode[UNDO_NODES_MAX_CPUS];
} UndoNodes;

static UndoNodes *undoNodes = NULL;

/* Node the current transaction takes its regular undo from, or -1 */
static int	undoTxNode = -1;

/* The current transaction's last regular undo record */
static UndoLocation undoTxLastLocation = InvalidUndoLocation;

/* We write a record taken from a chunk */
static bool undoWritingChunk = false;

/* A retain location was set from a chunk record we still publish */
static bool undoRetainFromChunk = false;

/* The node whose credit we refill, if any */
static UndoNodeCreditPadded *undoRefillingCredit = NULL;

static void set_my_reserved_location(UndoLogType undoType, bool forRecord);
static Jsonb *undo_write_stopevent_params(UndoLogType undoType);
static Pointer get_undo_record_shared(UndoLogType undoType,
									  UndoLocation *undoLocation, Size size);
static bool reserve_undo_size_shared(UndoLogType undoType, Size size,
									 bool waitForUndoLocation);

static const char *get_undo_type_name(UndoLogType undoType);
static void write_shared_undo_locations(UndoStackSharedLocations *to, UndoStackLocations *from);
static void o_add_rewind_relfilenode_undo_item(RelFileNode *onCommit,
											   RelFileNode *onAbort,
											   int nOnCommit, int nOnAbort);
static void reset_command_undo_locations(void);

PG_FUNCTION_INFO_V1(orioledb_undo_size);
PG_FUNCTION_INFO_V1(orioledb_get_undo_meta);
PG_FUNCTION_INFO_V1(orioledb_get_proc_retain_undo_locations);
PG_FUNCTION_INFO_V1(orioledb_slot_retain_undo_location);
PG_FUNCTION_INFO_V1(orioledb_insert_sys_xid_undo_location);
PG_FUNCTION_INFO_V1(orioledb_read_sys_xid_undo_location);

#define GET_UNDO_REC(undoType, loc) (o_undo_buffers[(int) (undoType)] + \
	(loc) % o_undo_circular_sizes[(int) (undoType)])

static int	undoLocCmp(const pairingheap_node *a, const pairingheap_node *b, void *arg);

static pairingheap retainUndoLocHeaps[(int) UndoLogsCount] =
{
	{
		&undoLocCmp, NULL, NULL
	},
	{
		&undoLocCmp, NULL, NULL
	},
	{
		&undoLocCmp, NULL, NULL
	}
};

/* A minimal subtransaction id, where OrioleDB got involved */
static SubTransactionId minParentSubId = InvalidSubTransactionId;
static XLogRecPtr xidless_commit_lsn = InvalidXLogRecPtr;

/*
 * System undo location a logical slot may retain from once its restart_lsn
 * reaches lsn.  One per slot, indexed like ReplicationSlotCtl.
 */
typedef struct
{
	XLogRecPtr	lsn;
	UndoLocation location;
} SlotRetainCandidate;

static SlotRetainCandidate *slot_retain_candidates = NULL;

typedef void (*UndoCallback) (UndoLogType undoType, UndoLocation location,
							  UndoStackItem *item, OXid oxid,
							  OUndoCallbackStage stage,
							  bool changeCountsValid);

static void init_undo_meta(UndoMeta *meta, bool found);
static bool undo_write_internal(UndoLogType undoType, UndoLocation location,
								Size size, Pointer buf, bool must_exist);
static void o_stub_item_callback(UndoLogType undoType, UndoLocation location,
								 UndoStackItem *baseItem,
								 OXid oxid, OUndoCallbackStage stage,
								 bool changeCountsValid);
static void o_rewind_relfilenode_item_callback(UndoLogType undoType,
											   UndoLocation location,
											   UndoStackItem *baseItem,
											   OXid oxid,
											   OUndoCallbackStage stage,
											   bool changeCountsValid);

/*
 * Descriptor of undo item type.
 */
typedef struct
{
	UndoItemType type;
	bool		callOnCommit;	/* call the callback on commit */
	UndoCallback callback;		/* callback to be called on transaction finish */
} UndoItemTypeDescr;

typedef struct
{
	OnCommitUndoStackItem header;
	int			nCommitRels;
	int			nAbortRels;
	RelFileNode rels[FLEXIBLE_ARRAY_MEMBER];
} RewindRelFileNodeUndoStackItem;

static UndoItemTypeDescr undoItemTypeDescrs[] = {
	{
		.type = ModifyUndoItemType,
		.callback = modify_undo_callback,
		.callOnCommit = false
	},
	{
		.type = RowLockUndoItemType,
		.callback = lock_undo_callback,
		.callOnCommit = false
	},
	{
		.type = RelnodeUndoItemType,
		.callback = btree_relnode_undo_callback,
		.callOnCommit = true
	},
	{
		.type = SysTreesLockUndoItemType,
		.callback = systrees_lock_callback,
		.callOnCommit = false
	},
	{
		.type = InvalidateUndoItemType,
		.callback = o_invalidate_undo_item_callback,
		.callOnCommit = true
	},
	{
		.type = BranchUndoItemType,
		.callback = o_stub_item_callback,
		.callOnCommit = false
	},
	{
		.type = SubXactUndoItemType,
		.callback = o_stub_item_callback,
		.callOnCommit = false
	},
	{
		.type = RewindRelFileNodeUndoItemType,
		.callback = o_rewind_relfilenode_item_callback,
		.callOnCommit = true
	},
	{
		.type = SysCacheDeleteUndoItemType,
		.callback = o_sys_cache_delete_callback,
		.callOnCommit = false
	},
	{
		.type = InvalidateComparatorUndoItemType,
		.callback = o_invalidate_comparator_callback,
		.callOnCommit = true
	},
	{
		.type = CICCaptureUndoItemType,
		.callback = cic_capture_undo_callback,
		.callOnCommit = false
	},
	{
		.type = LockDispatchUndoItemType,
		.callback = lock_dispatch_undo_callback,
		.callOnCommit = false
	},
	{
		.type = UpdateDiffUndoItemType,
		.callback = modify_undo_callback,
		.callOnCommit = false
	},
};


PG_FUNCTION_INFO_V1(orioledb_has_retained_undo);

static UndoMeta *undo_metas = NULL;
static Pointer o_undo_buffers[(int) UndoLogsCount] =
{
	NULL
};
static Size o_undo_circular_sizes[(int) UndoLogsCount] =
{
	0
};

/*
 * Per-page dirty bitmap, one entry per undo log type.  A single bit covers
 * one ORIOLEDB_BLCKSZ-sized page of the circular buffer at offset
 * (page * ORIOLEDB_BLCKSZ); the page is at address
 *   o_undo_buffers[type] + (loc % circular_size) where loc is page-aligned.
 *
 * Set with release semantics by writers AFTER they have stored data into
 * the page.  Cleared with acquire semantics by the checkpoint-time flush
 * (flush_dirty_undo_range), and also cleared by evict_undo_to_disk() once
 * the page has been pushed out to o_buffers.  A late-setting writer (set
 * bit after the checkpointer cleared it) leaves the bit set, so the next
 * flush catches the update; worst case is one redundant page write.
 */
static pg_atomic_uint32 *o_undo_dirty_bitmaps[(int) UndoLogsCount] =
{
	NULL
};
static Size o_undo_dirty_words[(int) UndoLogsCount] =
{
	0
};

/* # of pages of size ORIOLEDB_BLCKSZ in undoType's circular buffer. */
#define UNDO_BUFFER_NPAGES(undoType) \
	(o_undo_circular_sizes[(int) (undoType)] / ORIOLEDB_BLCKSZ)

/* Ring-relative page index for a location. */
#define UNDO_PAGE_INDEX(undoType, location) \
	(((location) % o_undo_circular_sizes[(int) (undoType)]) / ORIOLEDB_BLCKSZ)

static inline void
mark_undo_page_dirty(UndoLogType undoType, uint32 page)
{
	uint32		mask = 1U << (page % 32);

	/*
	 * Release fence so the writer's preceding store in the page is visible to
	 * a checkpointer that observes the bit set via the fetch_and.
	 */
	pg_atomic_fetch_or_u32(&o_undo_dirty_bitmaps[(int) undoType][page / 32],
						   mask);
}

/*
 * Mark every page touched by an undo record at [location, location+size)
 * as dirty.  Most records sit within a single page; cross-page writes are
 * rare but still possible at the boundary, so handle both.
 */
static inline void
mark_undo_range_dirty(UndoLogType undoType, UndoLocation location, Size size)
{
	UndoLocation end = location + size;
	UndoLocation pageLoc;

	Assert(size > 0);
	Assert(size <= o_undo_circular_sizes[(int) undoType]);
	/* Walk page-aligned locations covering [location, end). */
	for (pageLoc = location - (location % ORIOLEDB_BLCKSZ);
		 pageLoc < end;
		 pageLoc += ORIOLEDB_BLCKSZ)
		mark_undo_page_dirty(undoType, UNDO_PAGE_INDEX(undoType, pageLoc));
}

/*
 * Atomic test-and-clear of one page's dirty bit.  Returns true if the bit
 * was set (caller must persist the page to disk).
 */
static inline bool
test_clear_undo_page_dirty(UndoLogType undoType, uint32 page)
{
	uint32		mask = 1U << (page % 32);
	uint32		old = pg_atomic_fetch_and_u32(
											  &o_undo_dirty_bitmaps[(int) undoType][page / 32], ~mask);

	return (old & mask) != 0;
}

/*
 * Non-destructive read of one page's dirty bit.  Used for partial boundary
 * pages, whose bit must be left intact (their tail may still belong to undo
 * records beyond the range being written).
 */
static inline bool
undo_page_dirty(UndoLogType undoType, uint32 page)
{
	uint32		mask = 1U << (page % 32);

	return (pg_atomic_read_u32(&o_undo_dirty_bitmaps[(int) undoType][page / 32])
			& mask) != 0;
}

PendingTruncatesMeta *pending_truncates_meta;

UndoLocation curRetainUndoLocations[(int) UndoLogsCount] =
{
	InvalidUndoLocation
};
bool		oxid_needs_wal_flush = false;

static Size reserved_undo_sizes[(int) UndoLogsCount] =
{
	0
};

static OBuffersDesc undoBuffersDesc =
{
	.singleFileSize = UNDO_FILE_SIZE,
	.filenameTemplate = {ORIOLEDB_UNDO_DATA_ROW_FILENAME_TEMPLATE, ORIOLEDB_UNDO_DATA_PAGE_FILENAME_TEMPLATE, ORIOLEDB_UNDO_SYSTEM_FILENAME_TEMPLATE},
	.groupCtlTrancheName = "undoBuffersGroupCtlTranche",
	.bufferCtlTrancheName = "undoBuffersCtlTranche"
};

static void wait_for_reserved_location(UndoLogType undoType,
									   UndoLocation undoLocationToWait);

/*
 * Assign a durable WAL lsn for an independent Oriole commit.
 * Valid xidless_commit_lsn is never changed at repeated calls.
 */
static XLogRecPtr
assign_xidless_commit_lsn(OXid oxid, bool *wrote_xlog)
{
	Assert(OXidIsValid(oxid));

	if (XLogRecPtrIsInvalid(xidless_commit_lsn))
	{
		current_oxid_xlog_precommit();
		xidless_commit_lsn = wal_commit(oxid, get_current_logical_xid(), false);
		set_oxid_xlog_ptr(oxid, xidless_commit_lsn);
		*wrote_xlog = true;
	}

	return xidless_commit_lsn;
}

/*
 * Supply PG with the durable local commit LSN for the current xid-less,
 * top-level non-autonomous Oriole transaction that participate in logical
 * apply/origin tracking. Returns InvalidXLogRecPtr otherwise.
 *
 * Autonomous transactions use their own commit path and must
 * stay invisible to this hook.
 */
XLogRecPtr
orioledb_get_xidless_commit_lsn(bool *wrote_xlog)
{
	OXid		oxid = get_current_oxid_if_any();

	if (OXidIsValid(oxid) &&
		GET_CUR_PROCDATA()->autonomousNestingLevel == 0 &&
		!TransactionIdIsValid(GetTopTransactionIdIfAny()) &&
		TransactionIdIsValid(get_current_logical_xid()))
		return assign_xidless_commit_lsn(oxid, wrote_xlog);
	else
		return InvalidXLogRecPtr;
}

/*
 * A sorted array comprising a map from CommandId to the UndoLocation of the
 * first undo record for that command.  It is used to determine visibility
 * within the same transaction and to detect "self-updated" tuples.  That is
 * a bit tricky, assuming PostgreSQL can switch execution between commands.
 * However, that could only happen for "subcommands," such as trigger
 * execution.  However, the execution of a command finishes after all of its
 * subcommands, so a comparison of undo positions should be fine for checking
 * if the given change belongs to some of the previous commands.
 */
typedef struct
{
	CommandId	cid;
	UndoLocation undoLocation;
} CommandIdInfo;

static CommandIdInfo commandInfosStatic[16];
static CommandIdInfo *commandInfos = commandInfosStatic;
static int	commandIndex = -1,
			commandInfosLength = lengthof(commandInfosStatic);
static CommandId currentCommandId;

Size
undo_shmem_needs(void)
{
	Size		size;
	Size		minRegularSize;
	double		regular_row_undo_circular_buffer_fraction;

	/* Room for what every process may reserve, besides the node credit */
	minRegularSize = (Size) max_procs * 2 * O_MAX_UNDO_RECORD_SIZE;
	if (undo_numa_chunks)
		minRegularSize = minRegularSize * UNDO_RING_SHARE_PARTS /
			(UNDO_RING_SHARE_PARTS - UNDO_CREDIT_RING_SHARES) + 1;

	regular_row_undo_circular_buffer_fraction = 1.0 - regular_block_undo_circular_buffer_fraction - system_undo_circular_buffer_fraction;
	o_undo_circular_sizes[UndoLogRegular] = regular_row_undo_circular_buffer_fraction * undo_circular_buffer_size;
	o_undo_circular_sizes[UndoLogRegular] = Max(o_undo_circular_sizes[UndoLogRegular], minRegularSize);
	o_undo_circular_sizes[UndoLogRegular] = TYPEALIGN(ORIOLEDB_BLCKSZ, o_undo_circular_sizes[UndoLogRegular]);
	o_undo_circular_sizes[UndoLogRegularPageLevel] = regular_block_undo_circular_buffer_fraction * undo_circular_buffer_size;
	o_undo_circular_sizes[UndoLogRegularPageLevel] = Max(o_undo_circular_sizes[UndoLogRegularPageLevel], minRegularSize);
	o_undo_circular_sizes[UndoLogRegularPageLevel] = TYPEALIGN(ORIOLEDB_BLCKSZ, o_undo_circular_sizes[UndoLogRegularPageLevel]);
	o_undo_circular_sizes[UndoLogSystem] = system_undo_circular_buffer_fraction * undo_circular_buffer_size;
	o_undo_circular_sizes[UndoLogSystem] = Max(o_undo_circular_sizes[UndoLogSystem], max_procs * 2 * O_MAX_UNDO_RECORD_SIZE);
	o_undo_circular_sizes[UndoLogSystem] = TYPEALIGN(ORIOLEDB_BLCKSZ, o_undo_circular_sizes[UndoLogSystem]);
	undoBuffersDesc.buffersCount = undo_buffers_count;

	size = CACHELINEALIGN(sizeof(UndoMeta) * (int) UndoLogsCount);
	size = add_size(size, CACHELINEALIGN(sizeof(PendingTruncatesMeta)));
	size = add_size(size, o_undo_circular_sizes[UndoLogRegular]);
	size = add_size(size, o_undo_circular_sizes[UndoLogRegularPageLevel]);
	size = add_size(size, o_undo_circular_sizes[UndoLogSystem]);

	/* Dirty bitmaps, one cacheline-aligned chunk per undo log type. */
	{
		int			t;

		for (t = 0; t < (int) UndoLogsCount; t++)
		{
			Size		npages = o_undo_circular_sizes[t] / ORIOLEDB_BLCKSZ;
			Size		nwords = (npages + 31) / 32;

			Assert(o_undo_circular_sizes[t] % ORIOLEDB_BLCKSZ == 0);

			o_undo_dirty_words[t] = nwords;
			size = add_size(size,
							CACHELINEALIGN(mul_size(nwords,
													sizeof(pg_atomic_uint32))));
		}
	}

	size = add_size(size,
					CACHELINEALIGN(mul_size(max_replication_slots,
											sizeof(SlotRetainCandidate))));

	size = add_size(size, o_buffers_shmem_needs(&undoBuffersDesc));
	size = add_size(size, sizeof(UndoNodes) + PG_CACHE_LINE_SIZE);

	return size;
}

/*
 * Map CPUs to NUMA nodes.  Without the information everything is one node,
 * which still spares the per-record work on the shared state.
 */
static void
undo_nodes_detect(UndoNodes *un)
{
	int			numCpus = 1;
	int			maxNode = 0;
	int			cpu;

#ifdef __linux__
	numCpus = (int) sysconf(_SC_NPROCESSORS_CONF);
	numCpus = Max(numCpus, 1);
	numCpus = Min(numCpus, UNDO_NODES_MAX_CPUS);
	for (cpu = 0; cpu < numCpus; cpu++)
	{
		char		path[MAXPGPATH];
		DIR		   *dir;
		struct dirent *de;
		int			node = 0;

		snprintf(path, sizeof(path), "/sys/devices/system/cpu/cpu%d", cpu);
		dir = opendir(path);
		if (dir)
		{
			while ((de = readdir(dir)) != NULL)
			{
				if (strncmp(de->d_name, "node", 4) == 0 &&
					isdigit((unsigned char) de->d_name[4]))
					node = atoi(de->d_name + 4);
			}
			closedir(dir);
		}
		if (node < 0 || node >= UNDO_NODES_MAX)
			node = 0;
		un->cpuNode[cpu] = (uint8) node;
		maxNode = Max(maxNode, node);
	}
#else
	un->cpuNode[0] = 0;
	(void) cpu;
#endif
	un->numCpus = numCpus;
	un->numNodes = maxNode + 1;
#ifdef IS_DEV
	if (debug_undo_numa_nodes > 0)
		un->numNodes = debug_undo_numa_nodes;
#endif
}

static void
undo_nodes_init(UndoNodes *un)
{
	int			n,
				i;

	memset(un, 0, sizeof(UndoNodes));
	undo_nodes_detect(un);
	pg_atomic_init_u64(&un->closeBelow, 0);
	for (n = 0; n < UNDO_NODES_MAX; n++)
	{
		UndoNode   *node = &un->nodes[n];

		pg_atomic_init_u32(&node->state.s.current, 0);
		SpinLockInit(&node->state.s.lock);
		for (i = 0; i < UNDO_CREDIT_TYPES; i++)
		{
			pg_atomic_init_u64(&node->credit[i].s.credit, 0);
			pg_atomic_init_u32(&node->credit[i].s.refilling, 0);
		}
		for (i = 0; i < UNDO_CHUNKS_PER_NODE; i++)
		{
			pg_atomic_init_u64(&node->chunks[i].chunk.cursor, 0);
			pg_atomic_init_u64(&node->chunks[i].chunk.end, 0);
			pg_atomic_init_u32(&node->chunks[i].chunk.gen, 0);
		}
	}
}

static inline bool
undo_chunks_enabled(UndoLogType undoType)
{
	return undoType == UndoLogRegular && undo_numa_chunks &&
		undoNodes != NULL && !is_recovery_process();
}

/*
 * Every modification reserves page-level undo for a split it rarely does, so
 * that reservation goes through the node credit too, even though page-level
 * records still come from the shared lastUsedLocation.
 */
static inline bool
undo_credit_enabled(UndoLogType undoType)
{
	return (undoType == UndoLogRegular ||
			undoType == UndoLogRegularPageLevel) && undo_numa_chunks &&
		undoNodes != NULL && !is_recovery_process();
}

static inline UndoNodeCreditPadded *
undo_node_credit(UndoNode *node, UndoLogType undoType)
{
	Assert(undoType == UndoLogRegular || undoType == UndoLogRegularPageLevel);
	return &node->credit[undoType == UndoLogRegular ? 0 : 1];
}

static int
undo_cpu_node(void)
{
#ifdef __linux__
	int			cpu;
#endif

#ifdef IS_DEV
	if (debug_undo_numa_nodes > 0)
		return (int) (random() % undoNodes->numNodes);
#endif
#ifdef __linux__
	cpu = sched_getcpu();
	if (cpu >= 0 && cpu < undoNodes->numCpus)
		return undoNodes->cpuNode[cpu];
#endif
	return 0;
}

/*
 * Node the current transaction's regular undo comes from: the one it first
 * wrote regular undo on.  -1 when records come from lastUsedLocation.
 */
int
undo_tx_node(UndoLogType undoType)
{
	if (!undo_chunks_enabled(undoType))
		return -1;
	if (undoTxNode < 0)
		undoTxNode = undo_cpu_node();
	return undoTxNode;
}

/*
 * Location the current transaction's next regular undo record must be past.
 */
UndoLocation
undo_tx_last_location(UndoLogType undoType)
{
	return undoType == UndoLogRegular ? undoTxLastLocation : InvalidUndoLocation;
}

/*
 * Remember a record another process wrote for the current transaction.
 */
void
undo_tx_note_location(UndoLogType undoType, UndoLocation location)
{
	if (undoType == UndoLogRegular && UndoLocationIsValid(location) &&
		(!UndoLocationIsValid(undoTxLastLocation) || location > undoTxLastLocation))
		undoTxLastLocation = location;
}

static void
undo_chunk_writing_done(void)
{
	if (undoWritingChunk)
	{
		ODBProcData *curProcData = GET_CUR_PROCDATA();

		/* The retain location set from the record goes first */
		if (undoRetainFromChunk)
		{
			pg_write_barrier();
			undoRetainFromChunk = false;
		}
		pg_atomic_write_u64(&curProcData->undoRetainLocations[UndoLogRegular].chunkWriteLocation,
							InvalidUndoLocation);
		undoWritingChunk = false;
	}
}

static Size
undo_chunk_bytes(UndoLogType undoType)
{
	return MAXALIGN_DOWN(Min(undo_chunk_size, UNDO_NODE_RING_SHARE(undoType)));
}

/*
 * Make update_min_undo_locations() close the idle chunks below the location,
 * which somebody waits for the reserved location to pass.
 */
static void
undo_chunks_close_below(UndoLogType undoType, UndoLocation location)
{
	uint64		cur;

	if (undoType != UndoLogRegular || undoNodes == NULL)
		return;

	cur = pg_atomic_read_u64(&undoNodes->closeBelow);
	while (cur < location &&
		   !pg_atomic_compare_exchange_u64(&undoNodes->closeBelow, &cur, location))
		;
}

/*
 * Lowest location the chunks may still write to: the cursor of a node's
 * current chunk, and what the writers published in chunkWriteLocation.
 *
 * Closing a chunk throws away the rest of it, so a current chunk is only
 * closed when it has fallen behind the others, or somebody waits for it.  A
 * writer that comes later finds a closed chunk full and takes a new one.
 *
 * The chunks are read before the writers.  A writer publishes a location not
 * above the cursor before it moves the cursor, so if we miss its publication,
 * its record is at or past the cursor we read, and we either counted that
 * cursor or closed the chunk under it.  The caller reads the reserved
 * locations before us: a chunk switcher holds its reservation until the new
 * chunk is published, so a new chunk we miss is past what the caller saw.
 * The caller reads the retain locations after us: a writer withdraws its
 * publication only after the retain location of the record's transaction
 * covers the record.
 */
static UndoLocation
undo_chunks_min_location(UndoLogType undoType, UndoLocation lastUsedLocation)
{
	UndoLocation result = InvalidUndoLocation;
	UndoLocation closeBelow;
	Size		lag;
	uint8		nodeActive = 0;
	int			n,
				i;

	lag = (Size) UNDO_CHUNKS_PER_NODE * undoNodes->numNodes * undo_chunk_bytes(undoType);
	closeBelow = pg_atomic_read_u64(&undoNodes->closeBelow);
	if (lastUsedLocation > lag)
		closeBelow = Max(closeBelow, lastUsedLocation - lag);

	pg_read_barrier();
	for (n = 0; n < undoNodes->numNodes; n++)
	{
		UndoNode   *node = &undoNodes->nodes[n];
		uint32		current = pg_atomic_read_u32(&node->state.s.current);

		pg_read_barrier();
		for (i = 0; i < UNDO_CHUNKS_PER_NODE; i++)
		{
			UndoChunk  *chunk = &node->chunks[i].chunk;
			uint32		gen = pg_atomic_read_u32(&chunk->gen);
			UndoLocation end,
						cursor;

			/*
			 * A chunk being taken anew is still covered by its taker's
			 * reserved location, which our caller has read.
			 */
			if ((gen & 1) != 0)
			{
				nodeActive |= (1 << n);
				continue;
			}
			pg_read_barrier();
			end = pg_atomic_read_u64(&chunk->end);
			cursor = pg_atomic_read_u64(&chunk->cursor);
			pg_read_barrier();
			if ((uint32) i == current && end != 0)
				nodeActive |= (1 << n);
			if (end == 0 || cursor >= end ||
				pg_atomic_read_u32(&chunk->gen) != gen)
				continue;

			if ((uint32) i == current && cursor >= closeBelow)
			{
				nodeActive |= (1 << n);
				if (!UndoLocationIsValid(result) || cursor < result)
					result = cursor;
				continue;
			}

			/* The node has moved on, or the chunk is behind: close it. */
			(void) pg_atomic_compare_exchange_u64(&chunk->end, &end, cursor);
		}
	}

	/* Drain credit from nodes whose chunks are all inactive */
	for (n = 0; n < undoNodes->numNodes; n++)
	{
		UndoNode   *node = &undoNodes->nodes[n];
		int			ct;

		if (nodeActive & (1 << n))
			continue;
		for (ct = 0; ct < UNDO_CREDIT_TYPES; ct++)
		{
			uint64		old = pg_atomic_read_u64(&node->credit[ct].s.credit);

			while (old > 0)
			{
				if (pg_atomic_compare_exchange_u64(&node->credit[ct].s.credit,
												   &old, 0))
				{
					UndoLogType creditType = (ct == 0) ? UndoLogRegular
						: UndoLogRegularPageLevel;

					pg_atomic_fetch_sub_u64(&get_undo_meta_by_type(creditType)->advanceReservedLocation,
											old);
					break;
				}
			}
		}
	}

	pg_memory_barrier();
	for (i = 0; i < max_procs; i++)
	{
		UndoLocation loc;

		loc = pg_atomic_read_u64(&oProcData[i].undoRetainLocations[undoType].chunkWriteLocation);
		if (UndoLocationIsValid(loc) &&
			(!UndoLocationIsValid(result) || loc < result))
			result = loc;
	}
	return result;
}

/*
 * Take a new chunk for the node, unless somebody already did.  Returns false
 * if it can't be done without waiting.
 */
static bool
undo_chunk_switch(UndoLogType undoType, UndoNode *node, uint32 oldIndex)
{
	UndoMeta   *meta = get_undo_meta_by_type(undoType);
	Size		circularBufferSize = o_undo_circular_sizes[(int) undoType];
	ODBProcData *curProcData = GET_CUR_PROCDATA();
	uint32		newIndex = (oldIndex + 1) % UNDO_CHUNKS_PER_NODE;
	UndoChunk  *chunk = &node->chunks[newIndex].chunk;
	UndoLocation start,
				end;
	Size		chunkSize;
	uint32		gen;

	SpinLockAcquire(&node->state.s.lock);
	if (pg_atomic_read_u32(&node->state.s.current) != oldIndex)
	{
		SpinLockRelease(&node->state.s.lock);
		return true;
	}

	/*
	 * The chunk is reserved as a whole, the way get_undo_record_shared()
	 * relies on: lastUsedLocation never runs ahead of
	 * advanceReservedLocation, so a record taken from it always finds its
	 * ring slot written out.  We may hold page locks, so we don't wait for
	 * the room.
	 */
	chunkSize = undo_chunk_bytes(undoType);
	if (pg_atomic_fetch_add_u64(&meta->advanceReservedLocation, chunkSize) + chunkSize >
		pg_atomic_read_u64(&meta->writtenLocation) + circularBufferSize)
	{
		pg_atomic_fetch_sub_u64(&meta->advanceReservedLocation, chunkSize);
		SpinLockRelease(&node->state.s.lock);
		return false;
	}

	/*
	 * Our reserved location covers the new chunk until
	 * update_min_undo_locations() can see it through the node.  It must not
	 * start our transaction's retain location: the record we end up with may
	 * come from an older chunk of another node, or be a waiter's.
	 */
	set_my_reserved_location(undoType, false);
	start = pg_atomic_fetch_add_u64(&meta->lastUsedLocation, chunkSize);
	end = start + chunkSize;
	if (start % circularBufferSize + chunkSize > circularBufferSize)
		end = start + (circularBufferSize - start % circularBufferSize);

	/*
	 * The advanceReservedLocation check above passed, lastUsedLocation <=
	 * advanceReservedLocation, and writtenLocation only advances, so end <=
	 * start + chunkSize <= writtenLocation + circularBufferSize always holds.
	 */
	Assert(end <= pg_atomic_read_u64(&meta->writtenLocation) + circularBufferSize);

	/*
	 * Simulate the window where a transaction's first chunk allocation enters
	 * undo_chunk_switch() before any snapshot or write location is published.
	 * Only do it for a backend the stopevent actually stops: whoever just has
	 * stopevents enabled would otherwise open the window on every switch. The
	 * transaction's retain location is left alone, as it protects the undo
	 * the transaction wrote before.
	 */
	if (STOPEVENTS_ENABLED())
	{
		Jsonb	   *params = undo_write_stopevent_params(undoType);

		if (check_stopevent(STOPEVENT_UNDO_CHUNK_SWITCH_AFTER_BUMP, params))
		{
			UndoRetainSharedLocations *locs = &curProcData->undoRetainLocations[(int) undoType];
			UndoLocation savedSnapRetain = pg_atomic_read_u64(&locs->snapshotRetainUndoLocation);
			UndoLocation savedChunkWrite = pg_atomic_read_u64(&locs->chunkWriteLocation);

			pg_atomic_write_u64(&locs->snapshotRetainUndoLocation,
								InvalidUndoLocation);
			pg_atomic_write_u64(&locs->chunkWriteLocation,
								InvalidUndoLocation);

			STOPEVENT(STOPEVENT_UNDO_CHUNK_SWITCH_AFTER_BUMP, params);

			pg_atomic_write_u64(&locs->snapshotRetainUndoLocation,
								savedSnapRetain);
			pg_atomic_write_u64(&locs->chunkWriteLocation,
								savedChunkWrite);
		}
	}

	gen = pg_atomic_read_u32(&chunk->gen);

	/* A writer still holding the old chunk retries, see undo_chunk_take() */
	pg_atomic_write_u32(&chunk->gen, gen + 1);
	pg_write_barrier();
	pg_atomic_write_u64(&chunk->cursor, start);
	pg_atomic_write_u64(&chunk->end, end);
	pg_write_barrier();
	pg_atomic_write_u32(&chunk->gen, gen + 2);
	pg_write_barrier();
	pg_atomic_write_u32(&node->state.s.current, newIndex);
	pg_memory_barrier();

	pg_atomic_write_u64(&curProcData->undoRetainLocations[(int) undoType].reservedUndoLocation,
						InvalidUndoLocation);
	SpinLockRelease(&node->state.s.lock);
	return true;
}

/*
 * Take a record from the node's current chunk, past the given location.
 */
static bool
undo_chunk_take(UndoLogType undoType, UndoNode *node, Size size,
				UndoLocation after, UndoLocation *location, bool *tooLow)
{
	ODBProcData *curProcData = GET_CUR_PROCDATA();
	pg_atomic_uint64 *published = &curProcData->undoRetainLocations[(int) undoType].chunkWriteLocation;
	int			attempts;

	*tooLow = false;
	for (attempts = 0; attempts < 4; attempts++)
	{
		uint32		index = pg_atomic_read_u32(&node->state.s.current);
		UndoChunk  *chunk = &node->chunks[index].chunk;
		uint32		gen;
		UndoLocation cursor,
					end,
					loc;

		pg_read_barrier();
		gen = pg_atomic_read_u32(&chunk->gen);
		pg_read_barrier();
		cursor = pg_atomic_read_u64(&chunk->cursor);
		end = pg_atomic_read_u64(&chunk->end);

		if ((gen & 1) == 0 && cursor < end)
		{
			/* The cursor only grows, so this keeps what we take past "after". */
			if (UndoLocationIsValid(after) && cursor <= after)
			{
				*tooLow = true;
				return false;
			}

			/*
			 * Publish a location not above what we take before we take it,
			 * see undo_chunks_min_location().  A chunk taken anew starts past
			 * the end of the old one, so a cursor below that end does.
			 */
			if (!undoWritingChunk || cursor < pg_atomic_read_u64(published))
			{
				pg_atomic_write_u64(published, cursor);
				undoWritingChunk = true;
			}
			pg_memory_barrier();

			loc = pg_atomic_fetch_add_u64(&chunk->cursor, size);
			end = pg_atomic_read_u64(&chunk->end);
			pg_read_barrier();

			/*
			 * Somebody took the chunk anew since we read the cursor: the
			 * location may belong to either chunk, and the end to the new
			 * one.  The cursor bump from fetch_add is harmless: the switcher
			 * overwrites cursor and end of the new chunk.
			 */
			if (pg_atomic_read_u32(&chunk->gen) != gen)
				continue;

			if (loc + size <= end)
			{
				*location = loc;
				return true;
			}
		}
		else if ((gen & 1) != 0)
			continue;

		if (!undo_chunk_switch(undoType, node, index))
			break;
	}
	undo_chunk_writing_done();
	return false;
}

/*
 * Get a regular undo record of the given size past "after" from the chunks,
 * starting with the given node's.  Updates *node to the node the record came
 * from.  Returns NULL if the record has to come from lastUsedLocation.
 */
static Pointer
get_undo_record_from_chunks(UndoLogType undoType, UndoLocation *undoLocation,
							Size size, UndoLocation after, int *nodeNum)
{
	bool		tooLow;
	int			n;

	Assert(size == MAXALIGN(size) && size <= O_MAX_UNDO_RECORD_SIZE);

	/* Large records would waste the rest of too many chunks. */
	if (size * 4 > Min(undo_chunk_size, UNDO_NODE_RING_SHARE(undoType)))
		return NULL;

	if (!undo_chunk_take(undoType, &undoNodes->nodes[*nodeNum], size, after,
						 undoLocation, &tooLow))
	{
		if (!tooLow)
			return NULL;

		/*
		 * Our node's chunk is behind the location.  Some other node's is at
		 * least as new as the one it came from.
		 */
		for (n = 0; n < undoNodes->numNodes; n++)
		{
			if (n == *nodeNum)
				continue;
			if (undo_chunk_take(undoType, &undoNodes->nodes[n], size, after,
								undoLocation, &tooLow))
				break;
		}
		if (n >= undoNodes->numNodes)
			return NULL;
		*nodeNum = n;
	}

	/*
	 * The chunk was reserved when it was taken.  What the caller reserved for
	 * the record stays for the case it has to come from lastUsedLocation, and
	 * goes back to the node's credit when released.
	 */
	mark_undo_range_dirty(undoType, *undoLocation, size);
	return GET_UNDO_REC(undoType, *undoLocation);
}

/*
 * get_undo_record() for a record the page lock holder writes for a waiter:
 * from the waiter's node, past the waiter's last record.
 */
Pointer
get_undo_record_for_waiter(UndoLogType undoType, UndoLocation *undoLocation,
						   Size size, int waiterNode,
						   UndoLocation waiterLastLocation)
{
	if (undo_chunks_enabled(undoType) && waiterNode >= 0)
	{
		Pointer		result;

		result = get_undo_record_from_chunks(undoType, undoLocation, size,
											 waiterLastLocation, &waiterNode);
		if (result)
			return result;
	}
	return get_undo_record_shared(undoType, undoLocation, size);
}

void
undo_shmem_init(Pointer buf, bool found)
{
	Pointer		ptr = buf;
	int			i;

	undo_metas = (UndoMeta *) ptr;
	Assert(ptr == (Pointer) CACHELINEALIGN(ptr));
	ptr += CACHELINEALIGN(sizeof(UndoMeta) * (int) UndoLogsCount);

	pending_truncates_meta = (PendingTruncatesMeta *) ptr;
	ptr += CACHELINEALIGN(sizeof(PendingTruncatesMeta));

	o_undo_buffers[UndoLogRegular] = ptr;
	ptr += o_undo_circular_sizes[UndoLogRegular];
	o_undo_buffers[UndoLogRegularPageLevel] = ptr;
	ptr += o_undo_circular_sizes[UndoLogRegularPageLevel];
	o_undo_buffers[UndoLogSystem] = ptr;
	ptr += o_undo_circular_sizes[UndoLogSystem];

	for (i = 0; i < (int) UndoLogsCount; i++)
	{
		o_undo_dirty_bitmaps[i] = (pg_atomic_uint32 *) ptr;
		ptr += CACHELINEALIGN(o_undo_dirty_words[i] *
							  sizeof(pg_atomic_uint32));
	}

	slot_retain_candidates = (SlotRetainCandidate *) ptr;
	ptr += CACHELINEALIGN(mul_size(max_replication_slots,
								   sizeof(SlotRetainCandidate)));

	if (!found)
	{
		memset(slot_retain_candidates, 0,
			   mul_size(max_replication_slots, sizeof(SlotRetainCandidate)));
	}

	for (i = 0; i < (int) UndoLogsCount; i++)
		init_undo_meta(&undo_metas[i], found);

	if (!found)
	{
		for (i = 0; i < (int) UndoLogsCount; i++)
		{
			Size		w;

			for (w = 0; w < o_undo_dirty_words[i]; w++)
				pg_atomic_init_u32(&o_undo_dirty_bitmaps[i][w], 0);
		}
	}

	o_buffers_shmem_init(&undoBuffersDesc, ptr, found);
	ptr += o_buffers_shmem_needs(&undoBuffersDesc);

	undoNodes = (UndoNodes *) TYPEALIGN(PG_CACHE_LINE_SIZE, ptr);
	ptr += sizeof(UndoNodes) + PG_CACHE_LINE_SIZE;
	if (!found)
		undo_nodes_init(undoNodes);
	Assert(ptr - buf <= undo_shmem_needs());

	if (!found)
	{
		pending_truncates_meta->pendingTruncatesTrancheId = LWLockNewTrancheId();
		LWLockInitialize(&pending_truncates_meta->pendingTruncatesLock,
						 pending_truncates_meta->pendingTruncatesTrancheId);
	}
	LWLockRegisterTranche(pending_truncates_meta->pendingTruncatesTrancheId,
						  "OPendingTruncatesTranche");
}

static void
init_undo_meta(UndoMeta *meta, bool found)
{
	if (!found)
	{
		SpinLockInit(&meta->minUndoLocationsMutex);
		meta->minUndoLocationsChangeCount = 0;
		meta->sysXidUndoLocationChangeCount = 0;
		meta->undoWriteTrancheId = LWLockNewTrancheId();
		meta->undoStackLocationsFlushLockTrancheId = LWLockNewTrancheId();
		LWLockInitialize(&meta->undoWriteLock,
						 meta->undoWriteTrancheId);

		/* Undo locations are initialized in checkpoint_shmem_init() */
	}
	LWLockRegisterTranche(meta->undoWriteTrancheId,
						  "OUndoWriteTranche");
	LWLockRegisterTranche(meta->undoStackLocationsFlushLockTrancheId,
						  "UndoStackPosFlushTranche");
}

static UndoItemTypeDescr *
item_type_get_descr(UndoItemType type)
{
	UndoItemTypeDescr *result;

	/*
	 * The type is read from the undo log too, and it indexes a static table
	 * of callbacks -- so an out-of-range value picks up whatever follows the
	 * table and calls it.  Checked at runtime for the same reason as the item
	 * size in undo_item_buf_read_item().
	 */
	if (unlikely((int) type < 1 ||
				 (int) type > (int) lengthof(undoItemTypeDescrs)))
		elog(PANIC, "invalid undo item type %d: must be between 1 and %d",
			 (int) type, (int) lengthof(undoItemTypeDescrs));

	result = &undoItemTypeDescrs[(int) type - 1];

	if (unlikely(result->type != type))
		elog(PANIC, "undo item type %d does not match the descriptor at its index",
			 (int) type);

	return result;
}

UndoMeta *
get_undo_meta_by_type(UndoLogType undoType)
{
	int			index = (int) undoType;

	Assert(index >= 0 && index < (int) UndoLogsCount);

	return &undo_metas[index];
}

static const char *
get_undo_type_name(UndoLogType undoType)
{
	switch (undoType)
	{
		case UndoLogRegular:
			return "row";
		case UndoLogRegularPageLevel:
			return "page";
		case UndoLogSystem:
			return "system";
		default:
			elog(ERROR, "Unknown undo log type: %d", undoType);
	}
}

/*
 * Wait until undo up to writtenTarget has reached disk.
 *
 * A wake-up from LWLockAcquireOrWait() only says undoWriteLock was free at
 * some moment; it does not say the write covering our location has landed.
 * Several actors evict -- the bgwriter, any backend that finds the ring
 * tight, the checkpoint flush -- so the holder we were queued behind need not
 * be the one that published the frontier we read, and a release by any of
 * them wakes us.  Acting on a single wake-up is how a caller ends up
 * concluding its undo is on disk when writtenLocation is still short of it.
 *
 * So loop.  Finding the lock free with the write still missing means nobody
 * is going to do it for us; report that instead of spinning, and let the
 * caller write it itself.
 *
 * Returns true once writtenLocation covers writtenTarget.
 */
static bool
wait_for_undo_written(UndoMeta *meta, UndoLocation writtenTarget)
{
	for (;;)
	{
		if (pg_atomic_read_u64(&meta->writtenLocation) >= writtenTarget)
			return true;

		if (LWLockAcquireOrWait(&meta->undoWriteLock, LW_SHARED))
		{
			LWLockRelease(&meta->undoWriteLock);
			return pg_atomic_read_u64(&meta->writtenLocation) >= writtenTarget;
		}
	}
}

/*
 * Parameters for the undo_write_* stop events: which undo log we are in.
 */
static Jsonb *
undo_write_stopevent_params(UndoLogType undoType)
{
	JsonbParseState *state = NULL;
	JsonbValue	key,
				val,
			   *res;
	MemoryContext oldcxt = MemoryContextSwitchTo(stopevents_cxt);

	pushJsonbValue(&state, WJB_BEGIN_OBJECT, NULL);
	key.type = jbvString;
	key.val.string.len = strlen("undoType");
	key.val.string.val = "undoType";
	pushJsonbValue(&state, WJB_KEY, &key);
	val.type = jbvNumeric;
	val.val.numeric = DatumGetNumeric(DirectFunctionCall1(int8_numeric,
														  Int64GetDatum((int64) undoType)));
	pushJsonbValue(&state, WJB_VALUE, &val);
	res = pushJsonbValue(&state, WJB_END_OBJECT, NULL);
	MemoryContextSwitchTo(oldcxt);
	return JsonbValueToJsonb(res);
}

/*
 * In case of undoEviction the function increments writeInProgressChangeCount,
 * but doesn't release minUndoLocationsMutex. Releasing this mutex should be
 * done by a caller.
 */
void
update_min_undo_locations(UndoLogType undoType,
						  bool undoEviction, bool do_cleanup)
{
	UndoLocation minReservedLocation,
				minRetainLocation,
				minTransactionRetainLocation,
				lastUsedLocation;
	UndoLocation oldCleanedLocation = InvalidUndoLocation,
				oldCheckpointStartLocation = InvalidUndoLocation,
				oldCheckpointEndLocation = InvalidUndoLocation,
				newCheckpointStartLocation = InvalidUndoLocation,
				newCheckpointEndLocation = InvalidUndoLocation;
	int			i;
	UndoMeta   *meta = get_undo_meta_by_type(undoType);
	UndoLocation replicationCatalogUndoRetainLocation = InvalidUndoLocation;

	Assert(!undoEviction || !do_cleanup);

	if (undoType == UndoLogSystem)
		replicationCatalogUndoRetainLocation = get_current_replication_catalog_retain_undo_location();

	SpinLockAcquire(&meta->minUndoLocationsMutex);

	if (undoEviction)
	{
		Assert((meta->writeInProgressChangeCount & 1) == 0);

		meta->writeInProgressChangeCount++;
		pg_write_barrier();
	}

	START_CRIT_SECTION();

	Assert((meta->minUndoLocationsChangeCount & 1) == 0);

	meta->minUndoLocationsChangeCount++;

	/*
	 * A full barrier, not pg_write_barrier(): what needs ordering here is a
	 * store followed by loads, and a write barrier only orders stores against
	 * stores.  On x86-64 pg_write_barrier() is a compiler barrier that emits
	 * no instruction at all, because the one ordering x86 does not give for
	 * free is exactly StoreLoad.
	 *
	 * set_my_reserved_location() publishes its location, fences, waits for
	 * this counter to be even, and then refuses to proceed if the published
	 * minimums already run above it.  For that handshake to hold, our loads
	 * of everyone's locations below must not run until this increment is
	 * visible to them. Otherwise we read a proc's location from before it
	 * reserved while that proc reads the counter from before we bumped it,
	 * and both sides conclude they agreed: the minimum we publish is then too
	 * high, and undo somebody still needs can be written out or recycled
	 * underneath them.
	 */
	pg_memory_barrier();

	lastUsedLocation = pg_atomic_read_u64(&meta->lastUsedLocation);
	minTransactionRetainLocation = minRetainLocation = minReservedLocation = lastUsedLocation;

	for (i = 0; i < max_procs; i++)
	{
		UndoLocation tmp;

		tmp = pg_atomic_read_u64(&oProcData[i].undoRetainLocations[undoType].reservedUndoLocation);
		minReservedLocation = Min(minReservedLocation, tmp);
	}

	/*
	 * During recovery undoNodes is non-NULL but all chunks have cursor=0 and
	 * end=0, so undo_chunks_min_location returns InvalidUndoLocation.
	 */
	if (undoType == UndoLogRegular && undoNodes)
	{
		UndoLocation chunksLocation = undo_chunks_min_location(undoType,
															   lastUsedLocation);

		if (UndoLocationIsValid(chunksLocation))
		{
			minReservedLocation = Min(minReservedLocation, chunksLocation);
			minRetainLocation = Min(minRetainLocation, chunksLocation);
			minTransactionRetainLocation = Min(minTransactionRetainLocation, chunksLocation);
		}
	}

	/*
	 * A record from a chunk sets its transaction's retain location only after
	 * it is taken, and stops being published in chunkWriteLocation after
	 * that, so the retain locations are read after the chunks.
	 */
	pg_read_barrier();
	for (i = 0; i < max_procs; i++)
	{
		UndoLocation tmp;

		tmp = pg_atomic_read_u64(&oProcData[i].undoRetainLocations[undoType].transactionUndoRetainLocation);
		minRetainLocation = Min(minRetainLocation, tmp);
		minTransactionRetainLocation = Min(minTransactionRetainLocation, tmp);
		tmp = pg_atomic_read_u64(&oProcData[i].undoRetainLocations[undoType].snapshotRetainUndoLocation);
		minRetainLocation = Min(minRetainLocation, tmp);
		tmp = pg_atomic_read_u64(&oProcData[i].undoRetainLocations[undoType].logicalWalRetainUndoLocation);
		minRetainLocation = Min(minRetainLocation, tmp);
	}

	if (undoType == UndoLogSystem)
	{
		if (UndoLocationIsValid(replicationCatalogUndoRetainLocation))
			minRetainLocation = Min(minRetainLocation, replicationCatalogUndoRetainLocation);
	}

	/*
	 * A reservation covers any new allocation not yet visible through the
	 * node's chunks, e.g. during undo_chunk_switch() between the
	 * lastUsedLocation bump and the chunk setup becoming visible.  Cap the
	 * retain boundaries by the minimum reservation so that neither jumps past
	 * the new chunk's base.
	 */
	minRetainLocation = Min(minRetainLocation, minReservedLocation);
	minTransactionRetainLocation = Min(minTransactionRetainLocation, minReservedLocation);

	/*
	 * Make sure none of calculated variables goes backwards.
	 */
	minRetainLocation = Max(pg_atomic_read_u64(&meta->minProcRetainLocation),
							minRetainLocation);
	minTransactionRetainLocation = Max(pg_atomic_read_u64(&meta->minProcTransactionRetainLocation),
									   minTransactionRetainLocation);

	/*
	 * minProcReservedLocation is not monotonic the way the two above are, so
	 * it must not be clamped against its own previous value: a reservation is
	 * taken at the current frontier, which sits far below what this minimum
	 * reads when nobody holds one, and hiding such a live reservation would
	 * let eviction recycle the slot its owner is about to write into.
	 *
	 * Clamp it to the drain frontier instead.  undo_write_internal() computes
	 * its reservation from the writeInProgressLocation it read a moment
	 * earlier, publishes it, and only then re-checks that frontier and
	 * retries if it has moved; a scan landing in that window would otherwise
	 * publish a location the frontier has already passed.
	 * evict_undo_to_disk() clamps its target to this value, so that would
	 * drag writeInProgressLocation and then writtenLocation *down*, and a
	 * backend that had already concluded from the higher frontier that its
	 * undo was on disk trips the assert in reserve_undo_size_extended().
	 *
	 * A live reservation can never be below the frontier -- eviction may not
	 * pass one -- so only the stale kind is dropped here, and its owner takes
	 * the retry path anyway.
	 */
	minReservedLocation = Max(pg_atomic_read_u64(&meta->writeInProgressLocation),
							  minReservedLocation);


	pg_atomic_write_u64(&meta->minProcReservedLocation, minReservedLocation);
	pg_atomic_write_u64(&meta->minProcRetainLocation, minRetainLocation);
	pg_atomic_write_u64(&meta->minProcTransactionRetainLocation, minTransactionRetainLocation);
	pg_atomic_write_u64(&meta->lastUsedUndoLocationWhenUpdatedMinLocation, lastUsedLocation);

	pg_write_barrier();

	meta->minUndoLocationsChangeCount++;

	minRetainLocation = Min(pg_atomic_read_u64(enable_rewind ? &meta->minRewindRetainLocation : &meta->minProcRetainLocation),
							minRetainLocation);

	Assert((meta->minUndoLocationsChangeCount & 1) == 0);

	if (!undoEviction)
	{
		UndoLocation writeInProgressLocation,
					writtenLocation;

		writeInProgressLocation = pg_atomic_read_u64(&meta->writeInProgressLocation);
		writtenLocation = pg_atomic_read_u64(&meta->writtenLocation);
		if (writtenLocation == writeInProgressLocation && writtenLocation < minRetainLocation &&
			LWLockConditionalAcquire(&meta->undoWriteLock, LW_EXCLUSIVE))
		{
			Assert(minRetainLocation >= pg_atomic_read_u64(&meta->writeInProgressLocation));
			Assert(minRetainLocation >= pg_atomic_read_u64(&meta->writtenLocation));
			pg_atomic_write_u64(&meta->writeInProgressLocation, minRetainLocation);
			pg_atomic_write_u64(&meta->writtenLocation, minRetainLocation);
			LWLockRelease(&meta->undoWriteLock);
		}
	}

	if (do_cleanup)
	{
		oldCleanedLocation = pg_atomic_read_u64(&meta->cleanedLocation);
		oldCheckpointStartLocation = pg_atomic_read_u64(&meta->cleanedCheckpointStartLocation);
		oldCheckpointEndLocation = pg_atomic_read_u64(&meta->cleanedCheckpointEndLocation);
		newCheckpointStartLocation = pg_atomic_read_u64(&meta->checkpointRetainStartLocation);
		newCheckpointEndLocation = pg_atomic_read_u64(&meta->checkpointRetainEndLocation);

		if (oldCleanedLocation != minRetainLocation ||
			oldCheckpointStartLocation != newCheckpointStartLocation ||
			oldCheckpointEndLocation != newCheckpointEndLocation)
		{
			pg_atomic_write_u64(&meta->cleanedCheckpointStartLocation, newCheckpointStartLocation);
			pg_atomic_write_u64(&meta->cleanedCheckpointEndLocation, newCheckpointEndLocation);
			pg_atomic_write_u64(&meta->cleanedLocation, minRetainLocation);
		}
		else
		{
			do_cleanup = false;
		}
	}

	END_CRIT_SECTION();

	if (!undoEviction)
	{
		SpinLockRelease(&meta->minUndoLocationsMutex);
	}

	if (do_cleanup)
	{
		Assert(oldCheckpointStartLocation <= newCheckpointStartLocation || undoType == UndoLogSystem);
		Assert(oldCheckpointEndLocation <= newCheckpointEndLocation);
		Assert(oldCheckpointStartLocation <= oldCheckpointEndLocation);
		Assert(newCheckpointStartLocation <= newCheckpointEndLocation);

		/*
		 * After recovery, transactions that were in-progress during the
		 * previous checkpoint have their retain locations in the
		 * [checkpointRetainStartLocation, checkpointRetainEndLocation] range.
		 * These get loaded into minProcRetainLocation during recovery replay,
		 * which can push minRetainLocation below oldCleanedLocation (which
		 * was initialized from the control file's lastUndoLocation). This is
		 * safe because the undo files in the checkpoint retain range were
		 * persisted during the previous checkpoint and were never cleaned.
		 */
		Assert(oldCleanedLocation / UNDO_FILE_SIZE <= minRetainLocation / UNDO_FILE_SIZE ||
			   minRetainLocation / UNDO_FILE_SIZE >= oldCheckpointStartLocation / UNDO_FILE_SIZE);

		/*
		 * Drop every undo file that holds nothing still retained.  The retain
		 * set alone decides, so it does not matter how the cleaned boundary
		 * happens to fall inside a file.
		 */
		o_buffers_unlink_dead_files(&undoBuffersDesc, (uint32) undoType,
									ORIOLEDB_BLCKSZ,
									&meta->cleanedFileCursor,
									&meta->cleanedGapFileCursor,
									newCheckpointStartLocation,
									newCheckpointEndLocation,
									minRetainLocation);
	}
}

/*
 * Guarantees that concurrent update_min_undo_locations() finishes.
 */
static void
wait_for_even_min_undo_locations_changecount(UndoMeta *meta)
{
	SpinDelayStatus status;

	init_local_spin_delay(&status);
	while (meta->minUndoLocationsChangeCount & 1)
	{
		perform_spin_delay(&status);
		pg_read_barrier();
	}
	finish_spin_delay(&status);
}

/*
 * Guarantees that concurrent update_min_undo_locations() finishes.
 */
static void
wait_for_even_write_in_progress_changecount(UndoMeta *meta)
{
	SpinDelayStatus status;

	init_local_spin_delay(&status);
	while (meta->writeInProgressChangeCount & 1)
	{
		perform_spin_delay(&status);
		pg_read_barrier();
	}
	finish_spin_delay(&status);
}

/*
 * What logical decoding may still need of the system undo log, were a slot
 * to be created (or to catch up) right now.
 *
 * A decoder reads the system trees at the CommitSeqNo carried by each WAL
 * record, which means undoing everything committed after it -- the same
 * thing the reader of a snapshot with that CSN does, and answered with the
 * same location.  Records already written but not decoded yet belong to
 * transactions that are running now, and their retain is in
 * logicalWalRetainUndoLocation; a record they have stamped but not flushed
 * yet reaches back to where that retain points.
 */
static uint64
logical_retain_now(void)
{
	UndoMeta   *meta = get_undo_meta_by_type(UndoLogSystem);
	UndoLocation result;
	int			i;

	result = pg_atomic_read_u64(&meta->minProcTransactionRetainLocation);

	for (i = 0; i < max_procs; i++)
	{
		UndoLocation tmp;

		tmp = pg_atomic_read_u64(&oProcData[i].undoRetainLocations[UndoLogSystem].logicalWalRetainUndoLocation);
		result = Min(result, tmp);
	}

	if (!UndoLocationIsValid(result))
		return 0;

	/*
	 * Zero is how the caller says "nothing to retain", so a location of zero
	 * -- which does happen, right after start -- has to say something else.
	 * One is below every record and retains just as much.
	 */
	return result == 0 ? 1 : result;
}

/*
 * What the slot has to retain of the system undo log, or zero to keep what
 * it has.
 *
 * Decoding restarts at restart_lsn, which lags behind confirmed_flush, and
 * reads every record from there again, even of transactions already sent.
 * So, like catalog_xmin, the retain location follows restart_lsn: when the
 * slot catches up, remember what decoding from the current WAL position
 * needs, and hand it over once restart_lsn has reached that position.
 *
 * Zero leaves the slot's ext_retain_location as it is, so a new, copied or
 * restored slot stays at zero until it has caught up once to take a
 * candidate, and again after an xl_running_xacts record has moved its
 * restart_lsn past it.  Until then,
 * get_current_replication_catalog_retain_undo_location() answers the zero
 * with minProcRetainLocation, which update_min_undo_locations() never
 * lowers: no system undo is cleaned up for the whole server, not just for
 * this slot.
 */
static uint64
o_slot_retain_location(ReplicationSlot *slot)
{
	SlotRetainCandidate *cand;
	XLogRecPtr	restart_lsn;
	pid_t		active_pid;
	uint64		result = 0;

	if (!XLogLogicalInfoActive() || oProcData == NULL)
		return 0;

#if PG_VERSION_NUM >= 170000
	if (slot->data.synced)
	{
		UndoMeta   *meta = get_undo_meta_by_type(UndoLogSystem);

		/*
		 * A slot synchronised from a primary has decoded nothing here, and
		 * its restart_lsn points into WAL this server replayed rather than
		 * wrote.  Whatever it will ask for after a failover is somewhere
		 * behind that, so hold everything we still have and let it move on
		 * once it starts decoding for real.
		 *
		 * Defensive as things stand: a standby's floor does not move while it
		 * is replaying, so the answer below would be just as low.  It is the
		 * assumption that would be silently wrong if that ever changed.
		 */
		return Max(pg_atomic_read_u64(&meta->minProcRetainLocation), 1);
	}
#endif

	cand = &slot_retain_candidates[slot - ReplicationSlotCtl->replication_slots];

	SpinLockAcquire(&slot->mutex);
	restart_lsn = slot->data.restart_lsn;
	active_pid = slot->active_pid;
	SpinLockRelease(&slot->mutex);

	/*
	 * A slot being created.  A copy gets the source's restart_lsn later, and
	 * decodes from there, so "from now on" is too late for it.  Keep what we
	 * have until the slot catches up.
	 */
	if (XLogRecPtrIsInvalid(restart_lsn))
	{
		cand->lsn = InvalidXLogRecPtr;
		return 0;
	}

	/* Restored at startup: we know nothing yet, keep what we have */
	if (active_pid != MyProcPid)
		return 0;

	if (!XLogRecPtrIsInvalid(cand->lsn) && cand->lsn <= restart_lsn)
	{
		result = cand->location;
		cand->lsn = InvalidXLogRecPtr;
	}

	if (XLogRecPtrIsInvalid(cand->lsn))
	{
		/*
		 * Read the retain locations of other backends before the WAL
		 * position.  A backend clears its logicalWalRetainUndoLocation only
		 * once its records are inserted or dropped, so a record whose retain
		 * location we did not see is below the WAL position read next.  A
		 * record at or above it was stamped either later or while we saw its
		 * retain location.  The barrier keeps the two reads in that order.
		 */
		cand->location = logical_retain_now();
		pg_read_barrier();
		cand->lsn = RecoveryInProgress() ? GetXLogReplayRecPtr(NULL) :
			GetXLogInsertRecPtr();
	}

	return result;
}

/*
 * Let the replication slots ask us what they have to retain.  Installed at
 * load time, because a slot can be created -- or restored at startup --
 * before anything else of ours runs.
 */
void
o_install_slot_retain_hook(void)
{
	slot_ext_retain_hook = o_slot_retain_location;
}

/*
 * What the replication slots are holding of the system undo log right now, or
 * NULL when they hold nothing.  For tests: this is the number the slots
 * answer with, before we read anything else into it.
 */
Datum
orioledb_slot_retain_undo_location(PG_FUNCTION_ARGS)
{
	uint64		location = ReplicationSlotsComputeMinExtRetainLocation();

	if (location == PG_UINT64_MAX)
		PG_RETURN_NULL();

	PG_RETURN_INT64((int64) location);
}

Datum
orioledb_insert_sys_xid_undo_location(PG_FUNCTION_ARGS)
{
	elog(ERROR, "orioledb_insert_sys_xid_undo_location is no longer supported");
	PG_RETURN_VOID();
}

Datum
orioledb_read_sys_xid_undo_location(PG_FUNCTION_ARGS)
{
	elog(ERROR, "orioledb_read_sys_xid_undo_location is no longer supported");
	PG_RETURN_INT64(0);
}

UndoLocation
get_current_replication_catalog_retain_undo_location(void)
{
	UndoMeta   *meta = get_undo_meta_by_type(UndoLogSystem);
	uint64		location;

	if (!XLogLogicalInfoActive())
		return InvalidUndoLocation;

	location = ReplicationSlotsComputeMinExtRetainLocation();

	/* No logical slot is around to ask for anything */
	if (location == PG_UINT64_MAX)
		return InvalidUndoLocation;

	/*
	 * A slot that has not told us what it needs -- it was restored at
	 * startup, before we knew our own locations.  Keep what we have until it
	 * decodes something and says.
	 */
	if (location == 0)
		return pg_atomic_read_u64(&meta->minProcRetainLocation);

	return location;
}

/*
 * Reserve an undo location for the current process.  Called from
 * get_undo_record() before actually allocating the undo record.
 *
 * Sets reservedUndoLocation to prevent concurrent
 * update_min_undo_locations() from advancing past our position.
 *
 * If forRecord and transactionUndoRetainLocation is not yet set (first undo
 * record in this transaction for this undoType), we also set it.  In that
 * case the undo stack must be empty — otherwise the retain location and the
 * undo stack are out of sync, which means something wrote to our undo stack
 * without setting the retain location (a bug).
 *
 * Note: transactionUndoRetainLocation is per-process (not per nesting
 * level), while the undo stack is indexed by autonomousNestingLevel.
 * Both can be set by another process via add_new_undo_stack_item_to_process()
 * during the group insert optimization.
 */
static void
set_my_reserved_location(UndoLogType undoType, bool forRecord)
{
	ODBProcData *curProcData = GET_CUR_PROCDATA();
	UndoLocation lastUsedLocation;
	bool		overwriteTransactionRetainUndoLoc;
	UndoMeta   *meta = get_undo_meta_by_type(undoType);
	UndoRetainSharedLocations *shared = &curProcData->undoRetainLocations[undoType];

	Assert(!UndoLocationIsValid(pg_atomic_read_u64(&shared->reservedUndoLocation)));

	/*
	 * If transactionUndoRetainLocation is invalid on start - overwrite it on
	 * continue, else if transactionUndoRetainLocation is valid on start - do
	 * not modify.
	 */
	overwriteTransactionRetainUndoLoc = forRecord &&
		!UndoLocationIsValid(pg_atomic_read_u64(&shared->transactionUndoRetainLocation));

	while (true)
	{
		lastUsedLocation = pg_atomic_read_u64(&meta->lastUsedLocation);

		pg_atomic_write_u64(&shared->reservedUndoLocation, lastUsedLocation);

		if (overwriteTransactionRetainUndoLoc)
		{
			/*
			 * We're going to setup our retain undo location.  Our transaction
			 * undo chain must be empty at the moment.
			 */
			Assert(!UndoLocationIsValid(pg_atomic_read_u64(&GET_CUR_UNDO_STACK_LOCATIONS(undoType)->location)));
			pg_atomic_write_u64(&shared->transactionUndoRetainLocation, lastUsedLocation);
		}

		pg_memory_barrier();

		wait_for_even_min_undo_locations_changecount(meta);

		pg_read_barrier();

		/*
		 * Retry if minimal positions run higher due to concurrent
		 * update_min_undo_locations(). Protection for write operation:
		 * prevent starting write op on busy locations.
		 */
		if (pg_atomic_read_u64(&meta->minProcReservedLocation) > lastUsedLocation)
			continue;
		if (pg_atomic_read_u64(&meta->minProcTransactionRetainLocation) > lastUsedLocation)
			continue;

		break;
	}
	if (forRecord && !UndoLocationIsValid(curRetainUndoLocations[undoType]))
		curRetainUndoLocations[undoType] = lastUsedLocation;
}

UndoLocation
set_my_snapshot_retain_location(UndoLogType undoType)
{
	ODBProcData *curProcData = GET_CUR_PROCDATA();
	UndoLocation curSnapshotRetainUndoLocation,
				retainUndoLocation;
	UndoMeta   *meta = get_undo_meta_by_type(undoType);

	while (true)
	{
		retainUndoLocation = pg_atomic_read_u64(&meta->minProcTransactionRetainLocation);
		curSnapshotRetainUndoLocation = pg_atomic_read_u64(&curProcData->undoRetainLocations[undoType].snapshotRetainUndoLocation);

		if (!UndoLocationIsValid(curSnapshotRetainUndoLocation) ||
			retainUndoLocation < curSnapshotRetainUndoLocation)
			pg_atomic_write_u64(&curProcData->undoRetainLocations[undoType].snapshotRetainUndoLocation, retainUndoLocation);

		pg_memory_barrier();

		wait_for_even_min_undo_locations_changecount(meta);

		/*
		 * Retry if minimal positions run higher due to concurrent
		 * update_min_undo_locations().
		 */
		if (pg_atomic_read_u64(&meta->minProcRetainLocation) > retainUndoLocation)
			continue;

		break;
	}
	return retainUndoLocation;
}

/*
 * Retain the system undo log the way a snapshot taken right now would, and
 * keep it retained until the WAL record we are about to stamp with a CommitSeqNo
 * has reached WAL.
 *
 * Logical decoding reads the system trees at the CSN the record carries, which
 * means undoing everything committed after it -- the same thing the reader of a
 * snapshot with that CSN does, and retained the same way.  The record's own
 * transaction is no help here: it holds its snapshot only for the statement
 * that built the record, while the record itself waits in the local WAL buffer
 * until the transaction commits.  Anything that runs
 * update_min_undo_locations() in between would otherwise be free to release
 * the undo the record's CSN still needs.
 *
 * Must be called before reading the CSN, so that the retained location is no
 * newer than the CSN itself.
 */
void
set_my_logical_wal_retain_location(void)
{
	ODBProcData *curProcData = GET_CUR_PROCDATA();
	UndoMeta   *meta = get_undo_meta_by_type(UndoLogSystem);
	UndoLocation curRetainLocation,
				retainUndoLocation;

	while (true)
	{
		retainUndoLocation = pg_atomic_read_u64(&meta->minProcTransactionRetainLocation);
		curRetainLocation = pg_atomic_read_u64(&curProcData->undoRetainLocations[UndoLogSystem].logicalWalRetainUndoLocation);

		if (!UndoLocationIsValid(curRetainLocation) ||
			retainUndoLocation < curRetainLocation)
			pg_atomic_write_u64(&curProcData->undoRetainLocations[UndoLogSystem].logicalWalRetainUndoLocation,
								retainUndoLocation);
		else
			retainUndoLocation = curRetainLocation;

		pg_memory_barrier();

		wait_for_even_min_undo_locations_changecount(meta);

		/*
		 * Retry if minimal positions run higher due to concurrent
		 * update_min_undo_locations().
		 */
		if (pg_atomic_read_u64(&meta->minProcRetainLocation) > retainUndoLocation)
			continue;

		break;
	}
}

/*
 * Release what set_my_logical_wal_retain_location() retained.  Called once
 * the local WAL buffer has been handed to WAL: from there on the records are
 * covered by the xid -> undo location mapping instead.
 */
void
clear_my_logical_wal_retain_location(void)
{
	ODBProcData *curProcData = GET_CUR_PROCDATA();

	/* Nothing set it: see add_rel_wal_record() */
	if (wal_level < WAL_LEVEL_LOGICAL)
		return;

	pg_atomic_write_u64(&curProcData->undoRetainLocations[UndoLogSystem].logicalWalRetainUndoLocation,
						InvalidUndoLocation);
}

void
clear_my_snapshot_retain_location(UndoLogType undoType)
{
	ODBProcData *curProcData = GET_CUR_PROCDATA();

	pg_atomic_write_u64(&curProcData->undoRetainLocations[undoType].snapshotRetainUndoLocation,
						InvalidUndoLocation);
}

/*
 * The location from which our snapshot retain location keeps undo now.  The
 * location itself may lag behind minProcRetainLocation: a retry in
 * set_my_snapshot_retain_location() doesn't raise it, and the minimum never
 * goes backwards.  But the minimum stays put while the location is set.
 */
UndoLocation
get_my_snapshot_retain_location(UndoLogType undoType)
{
	ODBProcData *curProcData = GET_CUR_PROCDATA();
	UndoMeta   *meta = get_undo_meta_by_type(undoType);
	UndoLocation location;

	location = pg_atomic_read_u64(&curProcData->undoRetainLocations[undoType].snapshotRetainUndoLocation);
	Assert(UndoLocationIsValid(location));

	return Max(location, pg_atomic_read_u64(&meta->minProcRetainLocation));
}

/*
 * Retain undo from a location another process retains now, so we keep it
 * after that process lets go.  Returns false if undo cleanup has already
 * passed the location.
 */
bool
adopt_snapshot_retain_location(UndoLogType undoType, UndoLocation location)
{
	ODBProcData *curProcData = GET_CUR_PROCDATA();
	UndoMeta   *meta = get_undo_meta_by_type(undoType);

	Assert(UndoLocationIsValid(location));
	pg_atomic_write_u64(&curProcData->undoRetainLocations[undoType].snapshotRetainUndoLocation,
						location);

	pg_memory_barrier();

	wait_for_even_min_undo_locations_changecount(meta);

	if (pg_atomic_read_u64(&meta->minProcRetainLocation) > location)
	{
		clear_my_snapshot_retain_location(undoType);
		return false;
	}
	return true;
}

static void
wait_for_reserved_location(UndoLogType undoType,
						   UndoLocation undoLocationToWait)
{
	SpinDelayStatus delay;
	bool		delay_inited;
	int			i;

	for (i = 0; i < max_procs; i++)
	{
		delay_inited = false;
		while (undoLocationToWait > pg_atomic_read_u64(&oProcData[i].undoRetainLocations[undoType].reservedUndoLocation) + o_undo_circular_sizes[(int) undoType])
		{
			if (!delay_inited)
			{
				init_local_spin_delay(&delay);
				delay_inited = true;
			}
			else
			{
				perform_spin_delay(&delay);
			}
		}

		if (delay_inited)
			finish_spin_delay(&delay);
	}
}

#define UNDO_ITEM_BUF_SIZE	2048

typedef struct
{
	char		staticData[UNDO_ITEM_BUF_SIZE];
	Pointer		data;
	Size		length;
} UndoItemBuf;

static void
init_undo_item_buf(UndoItemBuf *buf)
{
	buf->data = buf->staticData;
	buf->length = UNDO_ITEM_BUF_SIZE;
}

static UndoStackItem *
undo_item_buf_read_item(UndoItemBuf *buf,
						UndoLogType undoType,
						UndoLocation location)
{
	LocationIndex itemSize;

	if (!UNDO_REC_EXISTS(undoType, location))
	{
		UndoMeta   *undoMeta = get_undo_meta_by_type(undoType);
		ODBProcData *curProcData = GET_CUR_PROCDATA();

		elog(PANIC,
			 "undo_item_buf_read_item(): read of nonexistent undo record with "
			 "undoType = %d, location = %llu, "
			 "transactionUndoRetainLocation = %llu, "
			 "minProcRetainLocation = %llu, "
			 "checkpointRetainStartLocation = %llu, "
			 "checkpointRetainEndLocation = %llu",
			 (int) undoType,
			 (unsigned long long) location,
			 (unsigned long long) pg_atomic_read_u64(&curProcData->undoRetainLocations[undoType].transactionUndoRetainLocation),
			 (unsigned long long) pg_atomic_read_u64(&undoMeta->minProcRetainLocation),
			 (unsigned long long) pg_atomic_read_u64(&undoMeta->checkpointRetainStartLocation),
			 (unsigned long long) pg_atomic_read_u64(&undoMeta->checkpointRetainEndLocation));
	}

	ASAN_UNPOISON_MEMORY_REGION(buf->data, buf->length);
	undo_read(undoType, location, sizeof(UndoStackItem), buf->data);

	itemSize = ((UndoStackItem *) buf->data)->itemSize;

	/*
	 * The size comes out of the undo log, which is a file that may have been
	 * damaged or replaced, and it is not checksummed.  Establish it can be an
	 * item size before using it: the subtraction below is unsigned, so
	 * anything under sizeof(UndoStackItem) asks undo_read() for about 4 GB
	 * into a 2 kB buffer, and the Assert that used to stand for this check is
	 * not there in a production build.
	 *
	 * The walker runs during transaction abort and during recovery, where an
	 * ERROR would unwind into the very code that is failing, so this is a
	 * PANIC: the record cannot be skipped and its chain cannot be trusted.
	 */
	if (unlikely(itemSize < sizeof(UndoStackItem) ||
				 itemSize > O_MAX_UNDO_RECORD_SIZE))
		elog(PANIC, "invalid undo item size %u at location " UINT64_FORMAT
			 " of undo log %d: must be between %u and %u",
			 (unsigned) itemSize, (uint64) location, (int) undoType,
			 (unsigned) sizeof(UndoStackItem),
			 (unsigned) O_MAX_UNDO_RECORD_SIZE);

	if (itemSize > buf->length)
	{
		buf->length = pg_nextpower2_32(itemSize);
		if (buf->data == buf->staticData)
		{
			buf->data = palloc(buf->length);
			memcpy(buf->data, buf->staticData, sizeof(UndoStackItem));
		}
		else
		{
			buf->data = repalloc(buf->data, buf->length);
		}
	}

	Assert(itemSize >= sizeof(UndoStackItem));
	undo_read(undoType,
			  location + sizeof(UndoStackItem),
			  itemSize - sizeof(UndoStackItem),
			  buf->data + sizeof(UndoStackItem));

	return (UndoStackItem *) buf->data;
}

static void
free_undo_item_buf(UndoItemBuf *buf)
{
	if (buf->data != buf->staticData)
		pfree(buf->data);
}

static UndoLocation
o_add_branch_undo_item(UndoLogType undoType, UndoLocation newLocation)
{
	UndoLocation location;
	UndoStackSharedLocations *sharedLocations = GET_CUR_UNDO_STACK_LOCATIONS(undoType);
	BranchUndoStackItem *item;
	LocationIndex size;

	size = sizeof(BranchUndoStackItem);
	item = (BranchUndoStackItem *) get_undo_record_unreserved(undoType,
															  &location,
															  MAXALIGN(size));

	item->longPathLocation = pg_atomic_read_u64(&sharedLocations->location);
	item->prevBranchLocation = pg_atomic_read_u64(&sharedLocations->branchLocation);
	item->header.type = BranchUndoItemType;
	item->header.indexType = oIndexPrimary;
	item->header.itemSize = size;
	item->header.prev = newLocation;

	release_reserved_undo_location(undoType);
	release_undo_size(undoType);

	return location;
}

/*
 * Walk through the undo stack calling the callbacks for each item.
 */
static UndoLocation
walk_undo_range(UndoLogType undoType,
				UndoLocation location, UndoLocation toLoc, UndoItemBuf *buf,
				OXid oxid, OUndoCallbackStage stage, UndoLocation *onCommitLocation,
				bool changeCountsValid)
{
	UndoStackItem *item;
	UndoItemTypeDescr *descr;
	UndoLocation next;

	while (UndoLocationIsValid(location) && (location > toLoc || !UndoLocationIsValid(toLoc)))
	{
		item = undo_item_buf_read_item(buf, undoType, location);
		descr = item_type_get_descr(item->type);
		descr->callback(undoType, location, item, oxid,
						stage, changeCountsValid);

		/*
		 * Update location of the last item, which needs an action on commit,
		 * if needed.
		 */
		if (onCommitLocation && *onCommitLocation == location)
		{
			OnCommitUndoStackItem *fItem = (OnCommitUndoStackItem *) item;

			*onCommitLocation = fItem->onCommitLocation;
		}

		/*
		 * On commit/precommit, we only walk through the specific items. On
		 * abort, we walk through all the items.
		 */
		if (stage != OUndoCallbackStageAbort)
		{
			OnCommitUndoStackItem *fItem = (OnCommitUndoStackItem *) item;

			next = fItem->onCommitLocation;
		}
		else
		{
			next = item->prev;
		}

		/* Undo chains only ever move backwards; a cycle means corruption. */
		if (UndoLocationIsValid(next) && next >= location)
			elog(PANIC,
				 "corrupted undo chain: location " UINT64_FORMAT " links to non-decreasing location " UINT64_FORMAT,
				 location, next);

		location = next;
	}

	return location;
}

UndoLocation
walk_undo_range_with_buf(UndoLogType undoType,
						 UndoLocation location, UndoLocation toLoc,
						 OXid oxid, OUndoCallbackStage stage,
						 UndoLocation *onCommitLocation,
						 bool changeCountsValid)
{
	UndoItemBuf buf;

	ASAN_UNPOISON_MEMORY_REGION(&buf, sizeof(buf));

	init_undo_item_buf(&buf);
	location = walk_undo_range(undoType, location, toLoc, &buf, oxid, stage,
							   onCommitLocation, changeCountsValid);
	free_undo_item_buf(&buf);
	return location;
}


/*
 * Apply undo branches: parts of transaction undo chain, which should be already
 * aborted.  This is used during recovery: despite some parts of chain are
 * already aborted, checkpointed items could still reference them.
 */
void
apply_undo_branches(UndoLogType undoType, OXid oxid)
{
	UndoItemBuf buf;
	UndoStackSharedLocations *sharedLocations = GET_CUR_UNDO_STACK_LOCATIONS(undoType);
	BranchUndoStackItem *item;
	UndoLocation location;
	UndoLocation prevBranchLocation;

	init_undo_item_buf(&buf);

	location = pg_atomic_read_u64(&sharedLocations->branchLocation);
	while (UndoLocationIsValid(location))
	{
		item = (BranchUndoStackItem *) undo_item_buf_read_item(&buf, undoType,
															   location);
		prevBranchLocation = item->prevBranchLocation;

		/* Branch chains only ever move backwards; a cycle means corruption. */
		if (UndoLocationIsValid(prevBranchLocation) && prevBranchLocation >= location)
			elog(PANIC,
				 "corrupted undo branch chain: location " UINT64_FORMAT " links to non-decreasing location " UINT64_FORMAT,
				 location, prevBranchLocation);

		location = prevBranchLocation;
		walk_undo_range(undoType, item->longPathLocation, item->header.prev,
						&buf, oxid, OUndoCallbackStageAbort, NULL, false);
	}
	free_undo_item_buf(&buf);
}



/*
 * Walk transaction undo stack chain during (sub)transaction abort or
 * transaction commit.
 */
static void
walk_undo_stack(UndoLogType undoType, OXid oxid,
				UndoStackLocations *toLocation, bool abortTrx,
				bool changeCountsValid)
{
	UndoLocation location,
				newOnCommitLocation;
	ODBProcData *curProcData = GET_CUR_PROCDATA();
	UndoStackSharedLocations *sharedLocations = GET_CUR_UNDO_STACK_LOCATIONS(undoType);

	if (STOPEVENTS_ENABLED())
	{
		Jsonb	   *params;
		JsonbParseState *state = NULL;

		pushJsonbValue(&state, WJB_BEGIN_OBJECT, NULL);
		jsonb_push_bool_key(&state, "commit", !abortTrx);
		params = JsonbValueToJsonb(pushJsonbValue(&state, WJB_END_OBJECT, NULL));

		STOPEVENT(STOPEVENT_BEFORE_APPLY_UNDO, params);
	}

	if (!abortTrx)
	{
		/*
		 * One could only do the "on commit" action for the whole transaction
		 * chain.
		 */
		Assert(!toLocation);
		location = pg_atomic_read_u64(&sharedLocations->onCommitLocation);

		location = walk_undo_range_with_buf(undoType, location, InvalidUndoLocation,
											oxid, OUndoCallbackStageCommit, NULL,
											changeCountsValid);
		Assert(!UndoLocationIsValid(location));
		newOnCommitLocation = InvalidUndoLocation;
	}
	else
	{
		/*
		 * Abort can relate to part of transaction chain.  "On commit"
		 * location needs to be updated accordingly.
		 */
		location = pg_atomic_read_u64(&sharedLocations->location);
		newOnCommitLocation = pg_atomic_read_u64(&sharedLocations->onCommitLocation);
		location = walk_undo_range_with_buf(undoType, location,
											toLocation ? toLocation->location : InvalidUndoLocation,
											oxid, OUndoCallbackStageAbort, &newOnCommitLocation,
											changeCountsValid);
	}

	/*
	 * Create special branch item, which allows finding aborted items.
	 */
	if (toLocation)
		location = o_add_branch_undo_item(undoType, location);

	LWLockAcquire(&curProcData->undoStackLocationsFlushLock, LW_EXCLUSIVE);
	if (toLocation)
		pg_atomic_write_u64(&sharedLocations->branchLocation, location);

	/*
	 * Flush undo location to checkpoint if concurrent checkpointing requires
	 * that.
	 */
	if (!toLocation && curProcData->flushUndoLocations)
	{
		XidFileRec	rec;

		rec.oxid = oxid;
		rec.kind = (XidRecKind) undoType;
		rec.retainLocation = pg_atomic_read_u64(&curProcData->undoRetainLocations[(int) undoType].transactionUndoRetainLocation);
		read_shared_undo_locations(&rec.undoLocation, sharedLocations);
		write_to_xids_queue(&rec);
	}

	pg_atomic_write_u64(&sharedLocations->location, location);
	pg_atomic_write_u64(&sharedLocations->onCommitLocation, newOnCommitLocation);

	LWLockRelease(&curProcData->undoStackLocationsFlushLock);
}

void
apply_undo_stack(UndoLogType undoType, OXid oxid, UndoStackLocations *toLocation,
				 bool changeCountsValid)
{
	walk_undo_stack(undoType, oxid, toLocation, true, changeCountsValid);
}

void
precommit_undo_stack(UndoLogType undoType, OXid oxid, bool changeCountsValid)
{
	UndoStackSharedLocations *sharedLocations = GET_CUR_UNDO_STACK_LOCATIONS(undoType);
	UndoLocation location;

	location = pg_atomic_read_u64(&sharedLocations->onCommitLocation);
	walk_undo_range_with_buf(undoType, location, InvalidUndoLocation,
							 oxid, OUndoCallbackStagePreCommit, NULL,
							 changeCountsValid);
}

void
on_commit_undo_stack(UndoLogType undoType, OXid oxid, bool changeCountsValid)
{
	walk_undo_stack(undoType, oxid, NULL, false, changeCountsValid);
}

bool
undo_type_has_retained_location(UndoLogType undoType)
{
	ODBProcData *curProcData = GET_CUR_PROCDATA();

	return UndoLocationIsValid(pg_atomic_read_u64(&curProcData->undoRetainLocations[(int) undoType].transactionUndoRetainLocation));
}

bool
have_retained_undo_location(void)
{
	int			i;

	for (i = 0; i < (int) UndoLogsCount; i++)
	{
		if (undo_type_has_retained_location((UndoLogType) i))
			return true;
	}

	return false;
}

UndoLocation
get_snapshot_retained_undo_location(UndoLogType undoType)
{
	ODBProcData *curProcData = GET_CUR_PROCDATA();

	Assert(undoType != UndoLogNone);

	return pg_atomic_read_u64(&curProcData->undoRetainLocations[(int) undoType].snapshotRetainUndoLocation);
}

/*
 * Clear transactionUndoRetainLocation for the given undo type.  This allows
 * update_min_undo_locations() to advance past our previously retained
 * position.
 *
 * Note: this does NOT clear the undo stack (undoStackLocations[...].location).
 * Callers are responsible for ensuring the undo stack is already empty (e.g.,
 * via apply_undo_stack / on_commit_undo_stack / reset_cur_undo_locations)
 * before calling this.  If the undo stack still has items while the retain
 * location is cleared, a subsequent set_my_reserved_location() will hit an
 * assertion failure.
 */
void
free_retained_undo_location(UndoLogType undoType)
{
	ODBProcData *curProcData = GET_CUR_PROCDATA();

	Assert(pg_atomic_read_u64(&curProcData->undoRetainLocations[(int) undoType].reservedUndoLocation) == InvalidUndoLocation);
	pg_atomic_write_u64(&curProcData->undoRetainLocations[(int) undoType].transactionUndoRetainLocation, InvalidUndoLocation);
	curRetainUndoLocations[undoType] = InvalidUndoLocation;
	if (undoType == UndoLogRegular)
	{
		undo_chunk_writing_done();
		undoTxNode = -1;
		undoTxLastLocation = InvalidUndoLocation;
	}
}

static bool
check_reserved_undo_location(UndoLogType undoType, UndoLocation location,
							 uint64 *minProcReservedLocation,
							 bool waitForUndoLocation)
{
	UndoMeta   *meta = get_undo_meta_by_type(undoType);

	*minProcReservedLocation = pg_atomic_read_u64(&meta->minProcReservedLocation);
	while (location > *minProcReservedLocation + o_undo_circular_sizes[(int) undoType])
	{
		undo_chunks_close_below(undoType,
								location - o_undo_circular_sizes[(int) undoType]);
		if (!waitForUndoLocation)
			return false;

		wait_for_reserved_location(undoType, location);

		*minProcReservedLocation = pg_atomic_read_u64(&meta->minProcReservedLocation);
		if (location <= *minProcReservedLocation + o_undo_circular_sizes[(int) undoType])
			return true;

		update_min_undo_locations(undoType, false, waitForUndoLocation);
		*minProcReservedLocation = pg_atomic_read_u64(&meta->minProcReservedLocation);
	}

	return true;
}

static void
write_undo_range(OBuffersDesc *desc, Pointer buf, UndoLogType undoType,
				 UndoLocation minLoc, UndoLocation maxLoc)
{
	if (maxLoc > minLoc)
		o_buffers_write(desc, buf, (uint32) undoType, minLoc, maxLoc - minLoc,
						false, false);
}

/*
 * Like write_undo_range(), but for a page whose dirty bit is already clear:
 * the page is durable on disk (a checkpoint-time flush pushed it out), so we
 * only refresh the o_buffers cache copy as clean.  Without this, eviction
 * would skip the page entirely and a stale partial copy left in the cache by
 * an earlier eviction could be read back after writtenLocation advances past
 * it.
 */
static void
write_undo_range_clean(OBuffersDesc *desc, Pointer buf, UndoLogType undoType,
					   UndoLocation minLoc, UndoLocation maxLoc)
{
	if (maxLoc > minLoc)
		o_buffers_write(desc, buf, (uint32) undoType, minLoc, maxLoc - minLoc,
						false, true);
}

static void
read_undo_range(OBuffersDesc *desc, Pointer buf, UndoLogType undoType,
				UndoLocation minLoc, UndoLocation maxLoc)
{
	Assert(maxLoc > minLoc);
	o_buffers_read(desc, buf, (uint32) undoType, minLoc, maxLoc - minLoc, false);
}

static bool
write_undo_range_if_exists(OBuffersDesc *desc, Pointer buf, UndoLogType undoType,
						   UndoLocation minLoc, UndoLocation maxLoc)
{
	if (maxLoc > minLoc)
		return o_buffers_write(desc, buf, (uint32) undoType, minLoc,
							   maxLoc - minLoc, true, false);
	return true;
}

static bool
read_undo_range_if_exists(OBuffersDesc *desc, Pointer buf, UndoLogType undoType,
						  UndoLocation minLoc, UndoLocation maxLoc)
{
	Assert(maxLoc > minLoc);
	return o_buffers_read(desc, buf, (uint32) undoType, minLoc,
						  maxLoc - minLoc, true);
}

/*
 * Walk pages overlapping [fromLoc, toLoc) and write to disk any whose dirty
 * bit is set, leaving the ring buffer untouched (slots keep their data,
 * writtenLocation does not advance).  This is the checkpoint-time flush:
 * it makes the on-disk copy current without forcing future undo_read() of
 * the same locations onto the slow disk path.
 *
 * Pages whose bit was clear by the time we look at them are already on
 * disk (or were never written since the last flush) and are skipped.  A
 * writer that re-sets the bit after we cleared it leaves it set, so the
 * next flush catches the update.
 *
 * The function works in short batches of UNDO_FLUSH_BATCH_PAGES under
 * undoWriteLock in EXCLUSIVE mode, releasing the lock between batches.
 * This keeps us serialised with the slot-pressure eviction path
 * (evict_undo_to_disk), which mutates the same pages and writtenLocation
 * and would otherwise produce torn snapshots; at the same time the brief
 * release windows let backends waiting on the lock (eviction triggered by
 * reserve_undo_size_extended, or set_my_reserved_location waiters) make
 * progress instead of stalling for the whole flush.
 */
/*
 * Upper bound on how much one eviction writes while holding undoWriteLock
 * exclusively.  Without it the "write at least 5% of the ring" floor grows
 * with undo_buffers and so does the stall it imposes on every backend that
 * needs undo space.
 */
#define UNDO_EVICT_MAX_CHUNK ((UndoLocation) 16 * 1024 * 1024)

#define UNDO_FLUSH_BATCH_PAGES 128
static void
flush_dirty_undo_range(UndoLogType undoType,
					   UndoLocation fromLoc, UndoLocation toLoc,
					   UndoLocation minProcReservedLocation)
{
	UndoMeta   *meta = get_undo_meta_by_type(undoType);
	Pointer		circularBuffer = o_undo_buffers[(int) undoType];
	Size		circularBufferSize = o_undo_circular_sizes[(int) undoType];
	UndoLocation pageLoc,
				alignedFrom,
				alignedTo;

	/*
	 * Staging area for the page straddling writtenLocation.  Static rather
	 * than on the stack: this runs on the abort/longjmp-reachable path where
	 * a large frame trips ASAN's stale stack poison, and the function is not
	 * recursive.
	 *
	 * A bare char[] would do for the memcpy()s, but
	 * o_buffers_write_page_direct() requires its buffer to be 8-byte aligned
	 * and a char array carries no such guarantee -- clang put one at an
	 * address 4 bytes off an 8-byte boundary and the assert fired on the
	 * first checkpoint.  Union it with the widest scalars, the way
	 * PGAlignedBlock does.
	 */
	static union
	{
		char		data[ORIOLEDB_BLCKSZ];
		double		force_align_d;
		int64		force_align_i64;
	}			staging;
	char	   *stagingPage = staging.data;

	/* Enforced in undo_shmem_needs() via TYPEALIGN. */
	Assert(circularBufferSize % ORIOLEDB_BLCKSZ == 0);

	/*
	 * Only locations at or above writtenLocation still own their ring slot.
	 * Below it the undo was drained to disk and the slots were recycled by
	 * newer (location + ring size) records; persisting those bytes back to
	 * the old location's absolute on-disk offset would corrupt an
	 * already-drained record.  writtenLocation only advances, so clamping
	 * here is safe -- it is re-read per batch under the lock below, because
	 * it can advance while we hold no lock between batches.
	 */
	fromLoc = Max(fromLoc, pg_atomic_read_u64(&meta->writtenLocation));

	if (fromLoc >= toLoc)
		return;

	alignedFrom = fromLoc - (fromLoc % ORIOLEDB_BLCKSZ);
	alignedTo = ((toLoc + ORIOLEDB_BLCKSZ - 1) / ORIOLEDB_BLCKSZ)
		* ORIOLEDB_BLCKSZ;

	/* Cap to ring size: revisiting the same physical page is pointless. */
	if (alignedTo - alignedFrom > circularBufferSize)
		alignedTo = alignedFrom + circularBufferSize;

	pageLoc = alignedFrom;
	while (pageLoc < alignedTo)
	{
		int			processed;
		UndoLocation writtenNow;

		LWLockAcquire(&meta->undoWriteLock, LW_EXCLUSIVE);

		/*
		 * Re-read the drained frontier under the lock: evict_undo_to_disk()
		 * (also under undoWriteLock) may have advanced writtenLocation while
		 * we held no lock between batches, recycling more ring slots.
		 */
		writtenNow = pg_atomic_read_u64(&meta->writtenLocation);

		for (processed = 0;
			 processed < UNDO_FLUSH_BATCH_PAGES && pageLoc < alignedTo;
			 processed++, pageLoc += ORIOLEDB_BLCKSZ)
		{
			uint32		page = UNDO_PAGE_INDEX(undoType, pageLoc);
			UndoLocation pageEnd = pageLoc + ORIOLEDB_BLCKSZ;
			Pointer		src = circularBuffer + (pageLoc % circularBufferSize);
			Size		liveOff;

			/*
			 * A page wholly below writtenNow is fully drained: its on-disk
			 * copy is already current and its ring slots now belong to newer
			 * records.  Skip it -- writing those recycled bytes to this
			 * page's offset is exactly how an old record's undo turns into
			 * garbage.
			 */
			if (pageEnd <= writtenNow)
				continue;

			/*
			 * The dirty bit may only be trusted -- and consumed -- for a page
			 * lying ENTIRELY below minProcReservedLocation.  At or above that
			 * frontier a backend may still be filling a record it reserved:
			 * get_undo_record() publishes the pages dirty BEFORE its caller
			 * writes the payload, so clearing the bit here would strand that
			 * payload (the page would look clean to every later flush and
			 * eviction, and the record would never reach disk).  For such
			 * pages write unconditionally and leave the bit set, so the
			 * completed record gets flushed again later.
			 */
			if (pageEnd <= minProcReservedLocation)
			{
				if (!test_clear_undo_page_dirty(undoType, page))
					continue;
			}

			/*
			 * Assemble the page in a staging buffer instead of handing the
			 * live ring page to the write: writers do not hold undoWriteLock,
			 * so the ring bytes can shift under o_buffers_write_page_direct()
			 * and yield a torn page image.  That is not hypothetical for
			 * pages at or above minProcReservedLocation -- those are exactly
			 * the ones a backend may be filling right now.
			 *
			 * The page straddling writtenNow additionally holds
			 * already-drained bytes (< writtenNow) whose ring slots now
			 * belong to newer records.  Preload the current on-disk page so
			 * that prefix is preserved verbatim, and take only the live tail
			 * from the ring.
			 */
			if (pageLoc < writtenNow)
			{
				liveOff = writtenNow - pageLoc;
				if (!o_buffers_read(&undoBuffersDesc, stagingPage,
									(uint32) undoType, pageLoc,
									ORIOLEDB_BLCKSZ, true))
					memset(stagingPage, 0, liveOff);
			}
			else
			{
				liveOff = 0;
			}
			memcpy(stagingPage + liveOff, src + liveOff,
				   ORIOLEDB_BLCKSZ - liveOff);

			/*
			 * In-place undo_write_internal writes (BTreeLeafTuphdr fixups)
			 * may still race with the copy; they are loss-tolerant -- 8-byte
			 * halves are atomic, WAL replay rebuilds the affected fields.
			 *
			 * Bypass the o_buffers cache: future reads of these locations
			 * answer from the ring (writtenLocation does not advance), so
			 * populating the cache here would only duplicate the bytes.
			 *
			 * The acquire pairing with mark_undo_range_dirty() lives inside
			 * test_clear_undo_page_dirty()'s fetch_and; the page we read
			 * reflects every store the writer made before it set the bit.
			 */
			if (STOPEVENTS_ENABLED())
				STOPEVENT(STOPEVENT_UNDO_FLUSH, NULL);
			o_buffers_write_page_direct(&undoBuffersDesc, stagingPage,
										(uint32) undoType, pageLoc);
		}

		LWLockRelease(&meta->undoWriteLock);

		/*
		 * Persisting the pages is not enough when the ring itself is running
		 * out: the slots stay occupied because writtenLocation does not move,
		 * so producers still block.  Once free space drops to what makes a
		 * backend evict, turn this pass into a drain of what we have just
		 * made durable.
		 *
		 * Hand the range to evict_undo_to_disk() rather than advancing
		 * writtenLocation here.  Moving that frontier requires the
		 * writeInProgressLocation handshake -- publish the target, let
		 * in-place writers see it, wait out reserved locations -- and doing
		 * it correctly is exactly what that function is.  It also rewrites
		 * the pages we flushed through the o_buffers cache (their dirty bit
		 * is clear now, so they take the write_undo_range_clean path), which
		 * matters: the flush above deliberately bypasses that cache, and once
		 * reads start answering from disk a stale cached page must not be
		 * left behind.
		 */
		if (undo_free_space(meta, circularBufferSize) <
			circularBufferSize / UNDO_FREE_FRACTION_BACKEND)
		{
			/*
			 * Re-read the reserved frontier instead of reusing the one the
			 * caller sampled: evictions since then may have pushed
			 * writtenLocation past that older value, and evict_undo_to_disk()
			 * clamps its target to what we pass, which would then land below
			 * writtenLocation and trip its writeInProgressLocation assert.
			 */
			UndoLocation reservedNow = pg_atomic_read_u64(&meta->minProcReservedLocation);

			evict_undo_to_disk(undoType, Min(pageLoc, reservedNow),
							   reservedNow, true);
		}
	}
}

/*
 * Evict some part of undo to the disk.
 */
void
evict_undo_to_disk(UndoLogType undoType,
				   UndoLocation targetUndoLocation,
				   UndoLocation minProcReservedLocation,
				   bool attempt)
{
	UndoLocation retainUndoLocation,
				writtenLocation,
				tmpLocation;
	UndoMeta   *meta = get_undo_meta_by_type(undoType);
	Pointer		circularBuffer = o_undo_buffers[(int) undoType];
	Size		circularBufferSize = o_undo_circular_sizes[(int) undoType];

	Assert(targetUndoLocation <= minProcReservedLocation);

	if (attempt)
	{
		if (!LWLockConditionalAcquire(&meta->undoWriteLock, LW_EXCLUSIVE))
			return;
	}
	else
	{
		LWLockAcquire(&meta->undoWriteLock, LW_EXCLUSIVE);
	}

	update_min_undo_locations(undoType, true, false);

	(void) check_reserved_undo_location(undoType, minProcReservedLocation,
										&tmpLocation, true);

	retainUndoLocation = pg_atomic_read_u64(enable_rewind ? &meta->minRewindRetainLocation : &meta->minProcRetainLocation);

	if (targetUndoLocation <= retainUndoLocation ||
		targetUndoLocation <= pg_atomic_read_u64(&meta->writtenLocation))
	{
		/* We don't have to really write undo. */
		if (pg_atomic_read_u64(&meta->writeInProgressLocation) < retainUndoLocation)
		{
			pg_atomic_write_u64(&meta->writeInProgressLocation, retainUndoLocation);
			pg_atomic_write_u64(&meta->writtenLocation, retainUndoLocation);
		}

		pg_write_barrier();

		meta->writeInProgressChangeCount++;
		Assert((meta->writeInProgressChangeCount & 1) == 0);

		SpinLockRelease(&meta->minUndoLocationsMutex);
		LWLockRelease(&meta->undoWriteLock);
		return;
	}

	/*
	 * Write a decent chunk at a time rather than exactly what was asked for,
	 * but do not let that minimum scale with the ring: at undo_buffers = 1GB
	 * a flat 5% is 50MB written under the exclusive lock, and every backend
	 * that needs undo space waits it out.  Cap it so the worst-case hold
	 * stays bounded however large the buffer is configured.
	 */
	writtenLocation = pg_atomic_read_u64(&meta->writtenLocation);
	retainUndoLocation = Max(retainUndoLocation, writtenLocation);
	targetUndoLocation = Max(targetUndoLocation,
							 writtenLocation + Min(circularBufferSize / 20,
												   UNDO_EVICT_MAX_CHUNK));
	targetUndoLocation = Min(targetUndoLocation, minProcReservedLocation);

	Assert(targetUndoLocation >= pg_atomic_read_u64(&meta->writeInProgressLocation));
	pg_atomic_write_u64(&meta->writeInProgressLocation, targetUndoLocation);

	pg_write_barrier();

	meta->writeInProgressChangeCount++;
	Assert((meta->writeInProgressChangeCount & 1) == 0);

	SpinLockRelease(&meta->minUndoLocationsMutex);

	minProcReservedLocation = pg_atomic_read_u64(&meta->minProcReservedLocation);
	if (minProcReservedLocation < targetUndoLocation)
		wait_for_reserved_location(undoType, targetUndoLocation + circularBufferSize);


	/*
	 * Persist [retainUndoLocation, targetUndoLocation) page by page.  A page
	 * whose dirty bit is set is written to o_buffers dirty as usual.  A page
	 * whose bit is already clear was pushed straight to disk by a
	 * checkpoint-time flush (flush_dirty_undo_range), so its on-disk copy is
	 * current; we still write it into the o_buffers cache as *clean* rather
	 * than skipping it, so that a stale partial copy an earlier eviction may
	 * have left resident is refreshed to the ring's current bytes before
	 * writtenLocation advances past it (otherwise a later read could return
	 * that stale copy).  A single page never wraps the ring -- pages are
	 * ORIOLEDB_BLCKSZ-aligned and the ring is a whole number of pages -- so
	 * each maps to a contiguous slice of the circular buffer.
	 *
	 * For a fully covered page consume the bit (test-and-clear) so a later
	 * flush can skip it.  A partial boundary page is only peeked and left
	 * dirty: its tail may still belong to undo records beyond
	 * targetUndoLocation that other backends are actively writing, and
	 * clearing the bit could mask their updates.
	 */
	{
		UndoLocation loc;

		for (loc = retainUndoLocation; loc < targetUndoLocation;)
		{
			UndoLocation pageBase = loc - (loc % ORIOLEDB_BLCKSZ);
			UndoLocation writeStart = loc;
			UndoLocation writeEnd = Min(pageBase + ORIOLEDB_BLCKSZ,
										targetUndoLocation);
			uint32		page = UNDO_PAGE_INDEX(undoType, loc);
			bool		isFull = (writeStart == pageBase &&
								  writeEnd == pageBase + ORIOLEDB_BLCKSZ);
			bool		dirty;

			if (isFull)
				dirty = test_clear_undo_page_dirty(undoType, page);
			else
				dirty = undo_page_dirty(undoType, page);

			if (dirty)
				write_undo_range(&undoBuffersDesc,
								 circularBuffer + writeStart % circularBufferSize,
								 undoType, writeStart, writeEnd);
			else
				write_undo_range_clean(&undoBuffersDesc,
									   circularBuffer + writeStart % circularBufferSize,
									   undoType, writeStart, writeEnd);

			loc = writeEnd;
		}
	}

	SpinLockAcquire(&meta->minUndoLocationsMutex);
	Assert(targetUndoLocation >= pg_atomic_read_u64(&meta->writtenLocation));
	pg_atomic_write_u64(&meta->writtenLocation, targetUndoLocation);
	SpinLockRelease(&meta->minUndoLocationsMutex);

	LWLockRelease(&meta->undoWriteLock);
}

/*
 * Opportunistic undo eviction from a backend.
 *
 * The bgwriter runs this very check, but it is a single process that also
 * maintains the page pool, so under heavy undo production it falls behind.
 * Backends then reach the point below with no headroom left, where eviction
 * is mandatory and undoWriteLock is taken unconditionally -- so all of them
 * queue up behind one multi-megabyte write.  Attempting the eviction here
 * with a conditional acquire starts that write earlier, from whichever
 * backend notices first, and lets the rest proceed untouched.
 */
static void
try_evict_undo_opportunistically(UndoLogType undoType)
{
	UndoMeta   *meta = get_undo_meta_by_type(undoType);
	Size		circularBufferSize = o_undo_circular_sizes[(int) undoType];
	UndoLocation lastUsedLocation,
				minProcReservedLocation,
				targetLocation;

	/*
	 * The bgwriter drains towards a tenth of the ring free; a backend only
	 * steps in once even half of that is gone, so in a healthy system this
	 * costs nothing and the background drain does the work.
	 */
	if (undo_free_space(meta, circularBufferSize) >=
		circularBufferSize / UNDO_FREE_FRACTION_BACKEND)
		return;

	lastUsedLocation = pg_atomic_read_u64(&meta->lastUsedLocation);
	targetLocation = undo_evict_target(lastUsedLocation, circularBufferSize,
									   UNDO_FREE_FRACTION_BACKEND);
	minProcReservedLocation = pg_atomic_read_u64(&meta->minProcReservedLocation);

	if (targetLocation < minProcReservedLocation)
		evict_undo_to_disk(undoType, targetLocation, minProcReservedLocation,
						   true);
}

static Size
undo_node_credit_refill(UndoLogType undoType)
{
	return MAXALIGN_DOWN(Min(UNDO_CREDIT_REFILL, UNDO_NODE_RING_SHARE(undoType)));
}

static void
undo_node_refill_done(void)
{
	if (undoRefillingCredit)
	{
		pg_atomic_write_u32(&undoRefillingCredit->s.refilling, 0);
		undoRefillingCredit = NULL;
	}
}

/*
 * Add reserved space to the credit of the node.  Credit is taken on one node
 * and returned on another -- backends move, and the page lock holder takes
 * over what its waiters reserved -- so a node may collect more than it hands
 * out while the others keep refilling.  What a node has beyond two refills
 * goes back to advanceReservedLocation.
 */
static void
undo_node_credit_add(UndoLogType undoType, UndoNode *node, Size size)
{
	Size		limit = 2 * undo_node_credit_refill(undoType);
	uint64		credit = pg_atomic_add_fetch_u64(&undo_node_credit(node, undoType)->s.credit, size);

	while (credit > limit)
	{
		if (pg_atomic_compare_exchange_u64(&undo_node_credit(node, undoType)->s.credit, &credit, limit))
		{
			pg_atomic_fetch_sub_u64(&get_undo_meta_by_type(undoType)->advanceReservedLocation,
									credit - limit);
			break;
		}
	}
}

bool
reserve_undo_size_extended(UndoLogType undoType, Size size,
						   bool waitForUndoLocation)
{
	Assert(size <= 2 * O_MAX_UNDO_RECORD_SIZE);
	Assert(reserved_undo_sizes[(int) undoType] <= 2 * O_MAX_UNDO_RECORD_SIZE);

	if (undo_credit_enabled(undoType))
	{
		UndoNode   *node = &undoNodes->nodes[undo_cpu_node()];
		Size		refill = undo_node_credit_refill(undoType);
		Size		need;

		if (reserved_undo_sizes[(int) undoType] >= size)
			return true;
		need = size - reserved_undo_sizes[(int) undoType];

		for (;;)
		{
			uint64		credit = pg_atomic_read_u64(&undo_node_credit(node, undoType)->s.credit);
			bool		refilled;

			while (credit >= need)
			{
				if (pg_atomic_compare_exchange_u64(&undo_node_credit(node, undoType)->s.credit,
												   &credit, credit - need))
				{
					reserved_undo_sizes[(int) undoType] += need;
					return true;
				}
			}

			/*
			 * Refill the node's credit from the shared reservation.  Only one
			 * backend at a time and by one refill, which keeps the credit
			 * within the share the ring is sized for.  The others reserve
			 * from the shared reservation directly in the meantime.
			 */
			if (need > refill ||
				pg_atomic_exchange_u32(&undo_node_credit(node, undoType)->s.refilling, 1) != 0)
				break;
			undoRefillingCredit = undo_node_credit(node, undoType);

			/* What's reserved lands in reserved_undo_sizes until moved */
			refilled = reserve_undo_size_shared(undoType,
												reserved_undo_sizes[(int) undoType] + refill,
												waitForUndoLocation);
			if (refilled)
			{
				/* Not while holding page locks */
				if (waitForUndoLocation && STOPEVENTS_ENABLED())
					STOPEVENT(STOPEVENT_UNDO_CREDIT_REFILL,
							  undo_write_stopevent_params(undoType));
				reserved_undo_sizes[(int) undoType] -= refill;
				undo_node_credit_add(undoType, node, refill);
			}
			undo_node_refill_done();
			if (!refilled)
				return false;
		}
	}
	return reserve_undo_size_shared(undoType, size, waitForUndoLocation);
}

/*
 * Reserve undo space from the shared advanceReservedLocation.
 */
static bool
reserve_undo_size_shared(UndoLogType undoType, Size size,
						 bool waitForUndoLocation)
{
	UndoLocation location;
	uint64		minProcReservedLocation;
	UndoMeta   *meta = get_undo_meta_by_type(undoType);
	Size		circularBufferSize = o_undo_circular_sizes[(int) undoType];
	ODBProcData *curProcData PG_USED_FOR_ASSERTS_ONLY = GET_CUR_PROCDATA();

	Assert(!waitForUndoLocation || !have_locked_pages());
	Assert(undoType != UndoLogNone);
	Assert(size > 0);
	Assert(pg_atomic_read_u64(&curProcData->undoRetainLocations[(int) undoType].reservedUndoLocation) == InvalidUndoLocation);

	if (reserved_undo_sizes[(int) undoType] >= size)
		return true;

	size -= reserved_undo_sizes[(int) undoType];

	location = pg_atomic_fetch_add_u64(&meta->advanceReservedLocation, size);
	reserved_undo_sizes[(int) undoType] += size;

	if (location + size <=
		pg_atomic_read_u64(&meta->writtenLocation) + circularBufferSize)
	{
		/* We have room, but help evict if the buffer is nearly full. */
		if (waitForUndoLocation &&
			(undoType != UndoLogSystem || !have_locked_pages()))
			try_evict_undo_opportunistically(undoType);
		return true;
	}

	undo_chunks_close_below(undoType, location + size - circularBufferSize);
	if (undoType != UndoLogSystem || !have_locked_pages())
		update_min_undo_locations(undoType, false, waitForUndoLocation);

	if (!check_reserved_undo_location(undoType, location + size,
									  &minProcReservedLocation,
									  waitForUndoLocation))
	{
		/*
		 * we add size to reserved_undo_sizes and
		 * meta->advanceReservedLocation and must revert this action
		 */
		pg_atomic_fetch_sub_u64(&meta->advanceReservedLocation, size);
		reserved_undo_sizes[(int) undoType] -= size;
		return false;
	}

	/* Recheck if the required location was already written */
	if (location + size <=
		pg_atomic_read_u64(&meta->writtenLocation) + circularBufferSize)
		return true;

	if (!waitForUndoLocation)
	{
		/*
		 * No more chances to succeed without waiting.
		 */
		pg_atomic_fetch_sub_u64(&meta->advanceReservedLocation, size);
		reserved_undo_sizes[(int) undoType] -= size;
		return false;
	}

	if (location + size <=
		pg_atomic_read_u64(&meta->writeInProgressLocation) + circularBufferSize)
	{
		/*
		 * A write in progress should cover our required location, so waiting
		 * for it to land is enough -- when it really does land.  If it turns
		 * out nobody is writing it, fall through and do the eviction below.
		 */
		if (wait_for_undo_written(meta,
								  location + size - circularBufferSize))
			return true;
	}

	/*
	 * Try to make the room without queueing for the exclusive lock first.  If
	 * somebody else is already writing, waiting for that write to land is
	 * both cheaper and more likely to be enough than adding one more
	 * exclusive acquisition behind it.
	 */
	evict_undo_to_disk(undoType, location + size - circularBufferSize,
					   minProcReservedLocation, true);
	if (location + size <=
		pg_atomic_read_u64(&meta->writtenLocation) + circularBufferSize)
		return true;

	if (location + size <=
		pg_atomic_read_u64(&meta->writeInProgressLocation) + circularBufferSize &&
		wait_for_undo_written(meta, location + size - circularBufferSize))
		return true;

	evict_undo_to_disk(undoType, location + size - circularBufferSize,
					   minProcReservedLocation, false);
	Assert(location + size <= pg_atomic_read_u64(&meta->writtenLocation) + circularBufferSize);

	return true;
}

/*
 * "Owns" undo size reserved by another process.  That process is intended to
 * call giveup_reserved_undo_size().
 */
void
steal_reserved_undo_size(UndoLogType undoType, Size size)
{
	Assert(undoType != UndoLogNone);

	reserved_undo_sizes[(int) undoType] += size;
}

/*
 * "Forgets" reserved by this process, because another process calls
 * steal_reserved_undo_size().
 */
void
giveup_reserved_undo_size(UndoLogType undoType)
{
	ODBProcData *curProcData = GET_CUR_PROCDATA();

	Assert(undoType != UndoLogNone);

	reserved_undo_sizes[(int) undoType] = 0;
	pg_atomic_write_u64(&curProcData->undoRetainLocations[(int) undoType].reservedUndoLocation,
						InvalidUndoLocation);
}

void
fsync_undo_range(UndoLogType undoType,
				 UndoLocation fromLoc, UndoLocation toLoc,
				 uint32 wait_event_info)
{
	UndoLocation minProcReservedLocation;

	(void) check_reserved_undo_location(undoType,
										toLoc + o_undo_circular_sizes[(int) undoType],
										&minProcReservedLocation,
										true);

	/*
	 * Push dirty pages overlapping [fromLoc, toLoc) out to o_buffers without
	 * touching the ring or advancing writtenLocation.  Pages already on disk
	 * (bit cleared by a prior eviction or flush) are skipped, but only where
	 * the bit can be trusted -- hence minProcReservedLocation is passed down:
	 * at or above it a backend may still be filling a record whose pages were
	 * published dirty ahead of the payload.
	 *
	 * The flush clamps fromLoc up to writtenLocation itself (and re-reads it
	 * per batch).  It acquires undoWriteLock in EXCLUSIVE mode in short
	 * batches and releases it between them; that keeps it serialised with
	 * evict_undo_to_disk() while letting concurrent eviction make progress
	 * instead of waiting for the whole flush.
	 */
	flush_dirty_undo_range(undoType, fromLoc, toLoc, minProcReservedLocation);

	o_buffers_sync(&undoBuffersDesc, (uint32) undoType,
				   fromLoc, toLoc, wait_event_info);
}

Pointer
get_undo_record(UndoLogType undoType, UndoLocation *undoLocation, Size size)
{
	return get_undo_record_after(undoType, undoLocation, size, InvalidUndoLocation);
}

/*
 * get_undo_record() for a record that must be past the given location: the
 * record of the previous version of the row it links to.
 */
Pointer
get_undo_record_after(UndoLogType undoType, UndoLocation *undoLocation,
					  Size size, UndoLocation after)
{
	Pointer		result = NULL;

	if (undo_chunks_enabled(undoType))
	{
		int			nodeNum = undo_tx_node(undoType);

		if (!UndoLocationIsValid(after) ||
			(UndoLocationIsValid(undoTxLastLocation) && undoTxLastLocation > after))
			after = undoTxLastLocation;

		result = get_undo_record_from_chunks(undoType, undoLocation, size,
											 after, &nodeNum);
		if (result)
		{
			ODBProcData *curProcData = GET_CUR_PROCDATA();
			UndoRetainSharedLocations *shared = &curProcData->undoRetainLocations[(int) undoType];

			undoTxNode = nodeNum;
			if (!UndoLocationIsValid(pg_atomic_read_u64(&shared->transactionUndoRetainLocation)))
			{
				pg_atomic_write_u64(&shared->transactionUndoRetainLocation, *undoLocation);
				undoRetainFromChunk = true;
			}
			/* Nothing else keeps the record once we stop publishing it */
			Assert(*undoLocation >= pg_atomic_read_u64(&shared->transactionUndoRetainLocation));
			if (!UndoLocationIsValid(curRetainUndoLocations[undoType]))
				curRetainUndoLocations[undoType] = *undoLocation;
		}
	}

	if (!result)
		result = get_undo_record_shared(undoType, undoLocation, size);

	if (undoType == UndoLogRegular)
		undo_tx_note_location(undoType, *undoLocation);
	return result;
}

/*
 * Get an undo record from the shared lastUsedLocation.
 */
static Pointer
get_undo_record_shared(UndoLogType undoType, UndoLocation *undoLocation, Size size)
{
	UndoMeta   *meta = get_undo_meta_by_type(undoType);
	Size		circularBufferSize = o_undo_circular_sizes[(int) undoType];

	Assert(size == MAXALIGN(size) && size <= O_MAX_UNDO_RECORD_SIZE);
	Assert(undoType != UndoLogNone);

	set_my_reserved_location(undoType, true);

	while (true)
	{
		UndoLocation location;

		if (reserved_undo_sizes[(int) undoType] < size)
			elog(PANIC, "get_undo_record(): not enough reserved undo (undoType: %d, reservedSize: %u, requestedSize: %u)",
				 (int) undoType,
				 (unsigned int) reserved_undo_sizes[(int) undoType],
				 (unsigned int) size);

		location = pg_atomic_fetch_add_u64(&meta->lastUsedLocation, size);
		reserved_undo_sizes[(int) undoType] -= size;

		/*
		 * We might hit the boundary of circular buffer.  If so then just
		 * retry. Thankfully we've reserved twice more space than required.
		 *
		 * This situation shouldn't happen twice, since we've reserved undo
		 * location.
		 */
		if ((location + size) % circularBufferSize >
			location % circularBufferSize)
		{
			/*
			 * Publish the pages this record occupies as dirty so a later
			 * checkpoint-time flush or slot-pressure eviction persists them.
			 * Marking ahead of the caller's payload write is safe: our
			 * reserved location pins [location, location+size) until
			 * release_reserved_undo_location(), and both the flush and the
			 * eviction wait for every backend's reserved location to advance
			 * past their range before touching it -- so neither can read
			 * these pages until the payload is in place.
			 */
			mark_undo_range_dirty(undoType, location, size);
			*undoLocation = location;
			return GET_UNDO_REC(undoType, location);
		}
	}
}

Pointer
get_undo_record_unreserved(UndoLogType type, UndoLocation *undoLocation, Size size)
{
	Assert(size == MAXALIGN(size));
	Assert(reserved_undo_sizes[(int) type] == 0);

	reserve_undo_size(type, 2 * size);
	return get_undo_record(type, undoLocation, size);
}

void
release_undo_size(UndoLogType undoType)
{
	ODBProcData *curProcData PG_USED_FOR_ASSERTS_ONLY = GET_CUR_PROCDATA();
	UndoMeta   *meta = get_undo_meta_by_type(undoType);

	Assert(undoType != UndoLogNone);
	Assert(pg_atomic_read_u64(&curProcData->undoRetainLocations[(int) undoType].reservedUndoLocation) == InvalidUndoLocation);

	/* An error might have interrupted a refill */
	undo_node_refill_done();

	if (reserved_undo_sizes[(int) undoType] != 0)
	{
		if (undo_credit_enabled(undoType))
			undo_node_credit_add(undoType,
								 &undoNodes->nodes[undo_cpu_node()],
								 reserved_undo_sizes[(int) undoType]);
		else
			pg_atomic_fetch_sub_u64(&meta->advanceReservedLocation, reserved_undo_sizes[(int) undoType]);
		reserved_undo_sizes[(int) undoType] = 0;
	}
}

Size
get_reserved_undo_size(UndoLogType undoType)
{
	Assert(undoType != UndoLogNone);

	return reserved_undo_sizes[(int) undoType];
}

void
release_reserved_undo_location(UndoLogType undoType)
{
	ODBProcData *curProcData = GET_CUR_PROCDATA();

	if (undoType == UndoLogRegular)
		undo_chunk_writing_done();

	pg_atomic_write_u64(&curProcData->undoRetainLocations[(int) undoType].reservedUndoLocation,
						InvalidUndoLocation);
}

void
add_new_undo_stack_item(UndoLogType undoType, UndoLocation location)
{
	UndoStackItem *item = (UndoStackItem *) GET_UNDO_REC(undoType, location);
	UndoStackSharedLocations *sharedLocations = GET_CUR_UNDO_STACK_LOCATIONS(undoType);
	UndoItemTypeDescr *descr = item_type_get_descr(item->type);

	item->prev = pg_atomic_read_u64(&sharedLocations->location);
	pg_atomic_write_u64(&sharedLocations->location, location);

	if (descr->callOnCommit)
	{
		OnCommitUndoStackItem *fItem = (OnCommitUndoStackItem *) item;

		fItem->onCommitLocation = pg_atomic_read_u64(&sharedLocations->onCommitLocation);
		pg_atomic_write_u64(&sharedLocations->onCommitLocation, location);
	}

	/* The item's pages were marked dirty when get_undo_record() allocated it. */
	release_reserved_undo_location(undoType);
}

/*
 * Add an undo stack item on behalf of another process (identified by
 * pgprocno).  Called by the group insert optimization when the lock holder
 * inserts tuples for waiting processes.
 *
 * The undo record has already been written by the current process via
 * get_undo_record(), but the stack item must be linked into the target
 * process's undo chain, not ours.
 *
 * autonomousNestingLevel selects which undoStackLocations slot to use for
 * the target process — this must be the value captured from the target
 * process when it queued as a waiter.  GET_CUR_UNDO_STACK_LOCATIONS()
 * indexes by autonomousNestingLevel, so we must use the same index here
 * to keep the undo chain consistent.
 *
 * Also sets transactionUndoRetainLocation on the target process if it
 * wasn't set yet, so that the undo data is retained until the target
 * process's transaction completes.
 */
void
add_new_undo_stack_item_to_process(UndoLogType undoType,
								   UndoLocation location,
								   int pgprocno,
								   int autonomousNestingLevel)
{
	UndoStackItem *item = (UndoStackItem *) GET_UNDO_REC(undoType, location);
	UndoStackSharedLocations *sharedLocations;
	UndoItemTypeDescr *descr PG_USED_FOR_ASSERTS_ONLY = item_type_get_descr(item->type);

	Assert(!descr->callOnCommit);

	sharedLocations = &oProcData[pgprocno].undoStackLocations[autonomousNestingLevel][undoType];
	item->prev = pg_atomic_read_u64(&sharedLocations->location);
	pg_atomic_write_u64(&sharedLocations->location, location);

	if (!UndoLocationIsValid(pg_atomic_read_u64(&oProcData[pgprocno].undoRetainLocations[undoType].transactionUndoRetainLocation)))
	{
		pg_atomic_write_u64(&oProcData[pgprocno].undoRetainLocations[undoType].transactionUndoRetainLocation, location);
		if (undoWritingChunk)
			undoRetainFromChunk = true;
	}

	/* The item's pages were marked dirty when get_undo_record() allocated it. */
	release_reserved_undo_location(undoType);
}

UndoLocation
get_subxact_undo_location(UndoLogType undoType)
{
	if (undoType != UndoLogNone)
	{
		UndoStackSharedLocations *sharedLocations = GET_CUR_UNDO_STACK_LOCATIONS(undoType);

		return pg_atomic_read_u64(&sharedLocations->subxactLocation);
	}
	else
	{
		return InvalidUndoLocation;
	}
}

void
read_shared_undo_locations(UndoStackLocations *to, UndoStackSharedLocations *from)
{
	ASAN_UNPOISON_MEMORY_REGION(to, sizeof(*to));
	to->location = pg_atomic_read_u64(&from->location);
	to->branchLocation = pg_atomic_read_u64(&from->branchLocation);
	to->subxactLocation = pg_atomic_read_u64(&from->subxactLocation);
	to->onCommitLocation = pg_atomic_read_u64(&from->onCommitLocation);
}

static void
write_shared_undo_locations(UndoStackSharedLocations *to, UndoStackLocations *from)
{
	ASAN_UNPOISON_MEMORY_REGION(from, sizeof(*from));
	pg_atomic_write_u64(&to->location, from->location);
	pg_atomic_write_u64(&to->branchLocation, from->branchLocation);
	pg_atomic_write_u64(&to->subxactLocation, from->subxactLocation);
	pg_atomic_write_u64(&to->onCommitLocation, from->onCommitLocation);
}

void
get_cur_undo_locations(UndoStackLocations *locations, UndoLogType undoType)
{
	UndoStackSharedLocations *sharedLocations = GET_CUR_UNDO_STACK_LOCATIONS(undoType);

	read_shared_undo_locations(locations, sharedLocations);
}

void
set_cur_undo_locations(UndoLogType undoType, UndoStackLocations locations)
{
	UndoStackSharedLocations *sharedLocations = GET_CUR_UNDO_STACK_LOCATIONS(undoType);

	write_shared_undo_locations(sharedLocations, &locations);
}

void
reset_cur_undo_locations(void)
{
	UndoStackLocations location = {InvalidUndoLocation, InvalidUndoLocation, InvalidUndoLocation, InvalidUndoLocation};
	int			i;

	for (i = 0; i < (int) UndoLogsCount; i++)
		set_cur_undo_locations((UndoLogType) i, location);
}

#define RetainUndoLocationPHNodeGetSnapshot(location, undoType) \
	(Snapshot) ((Pointer) (location) - offsetof(SnapshotData, undoRegularRowLocationPhNode) - sizeof(RetainUndoLocationPHNode) * (int) (undoType))

void
orioledb_reset_xmin_hook(void)
{
	ODBProcData *curProcData = GET_CUR_PROCDATA();
	RetainUndoLocationPHNode *location;
	OXid		xmin = InvalidOXid;
	int			i;

	if (ActiveSnapshotSet())
		return;

	for (i = 0; i < (int) UndoLogsCount; i++)
	{
		UndoLogType undoType = (UndoLogType) i;

		if (pairingheap_is_empty(&retainUndoLocHeaps[undoType]))
		{
			pg_atomic_write_u64(&curProcData->undoRetainLocations[undoType].snapshotRetainUndoLocation, InvalidUndoLocation);
		}
		else
		{
			Snapshot	snapshot;

			location = pairingheap_container(RetainUndoLocationPHNode, ph_node,
											 pairingheap_first(&retainUndoLocHeaps[undoType]));
			snapshot = RetainUndoLocationPHNodeGetSnapshot(location, undoType);
			if (location->undoLocation > pg_atomic_read_u64(&curProcData->undoRetainLocations[undoType].snapshotRetainUndoLocation))
				pg_atomic_write_u64(&curProcData->undoRetainLocations[undoType].snapshotRetainUndoLocation, location->undoLocation);
			if (!OXidIsValid(xmin) || snapshot->csnSnapshotData.xmin < xmin)
				xmin = snapshot->csnSnapshotData.xmin;
		}
	}

	if (xmin > pg_atomic_read_u64(&curProcData->xmin))
		pg_atomic_write_u64(&curProcData->xmin, xmin);
}

static void
rewind_handle_pending_deletes(void)
{
	RelFileNode *onCommitRels,
			   *onAbortRels;
	int			nOnCommitRels,
				nOnAbortRels;

	nOnCommitRels = smgrGetPendingDeletes(true, &onCommitRels);
	nOnAbortRels = smgrGetPendingDeletes(false, &onAbortRels);

	if (nOnCommitRels + nOnAbortRels > 0)
		o_add_rewind_relfilenode_undo_item(onCommitRels,
										   onAbortRels,
										   nOnCommitRels,
										   nOnAbortRels);

	if (onCommitRels)
		pfree(onCommitRels);
	if (onAbortRels)
		pfree(onAbortRels);
	PostPrepare_smgr();
}

void
undo_xact_callback(XactEvent event, void *arg)
{
	OXid		oxid = get_current_oxid_if_any();
	CommitSeqNo csn;
	ODBProcData *curProcData = GET_CUR_PROCDATA();
	bool		isParallelWorker;
	int			i;
	TransactionId xid1 = InvalidTransactionId;
	int			nsubxids = 0;
	TransactionId *subxids = NULL;
	TransactionId heapXid;
	XLogRecPtr	flushPos;
	LogicalXidCtx logicalXidContext;

	/* elog(LOG, "UNDO XACT CALLBACK"); */
	isParallelWorker = (MyProc->lockGroupLeader != NULL &&
						MyProc->lockGroupLeader != MyProc) ||
		IsInParallelMode();

	/*
	 * Cleanup EXPLAIN ANALYZE counters pointer to handle case when execution
	 * of node was interrupted by exception.
	 */
	ea_counters = NULL;

	if (event == XACT_EVENT_COMMIT || event == XACT_EVENT_ABORT)
		seq_scans_cleanup();

	if (enable_rewind && event == XACT_EVENT_PRE_COMMIT)
	{
		save_precommit_xid_subxids();
		rewind_handle_pending_deletes();
	}

	if (!OXidIsValid(oxid) || isParallelWorker)
	{
		if (event == XACT_EVENT_COMMIT || event == XACT_EVENT_ABORT)
		{
			clear_my_logical_wal_retain_location();
			reset_cur_undo_locations();
			orioledb_reset_xmin_hook();
			reset_command_undo_locations();
			oxid_needs_wal_flush = false;
			xidless_commit_lsn = InvalidXLogRecPtr;
			minParentSubId = InvalidSubTransactionId;
		}

		if (enable_rewind && event == XACT_EVENT_COMMIT)
		{
			xid1 = get_precommit_xid_subxids(&nsubxids, &subxids);
			if (TransactionIdIsValid(xid1))
			{
				elog(DEBUG3, "ADD_TO_REWIND_BUFFER_HEAP");
				add_to_rewind_buffer(oxid, xid1, nsubxids, subxids);
				reset_precommit_xid_subxids();
			}
		}
	}
	else
	{
		heapXid = GetTopTransactionIdIfAny();

		flushPos = InvalidXLogRecPtr;
		get_current_logical_xid_ctx(&logicalXidContext);

		if (TransactionIdIsValid(heapXid) && TransactionIdIsValid(logicalXidContext.xid))
		{
			if (event == XACT_EVENT_PRE_COMMIT)
			{
				if (!logicalXidContext.useHeap)
				{
					elog(DEBUG4, "event %d oxid " UINT64_FORMAT " SWITCH_LOGICAL_XID O2H heap xid %u -> oriole xid %u",
						 event, oxid, heapXid, logicalXidContext.xid);

					add_switch_logical_xid_wal_record(heapXid, logicalXidContext.xid);
				}
			}
		}
		else
		{
			if (TransactionIdIsValid(heapXid))
			{
				elog(DEBUG4, "event %d oxid " UINT64_FORMAT " top heapXid %u independent heap transaction",
					 event, oxid, heapXid);
			}
			else if (TransactionIdIsValid(logicalXidContext.xid))
			{
				elog(DEBUG4, "event %d oxid " UINT64_FORMAT " logicalXid %u independent Oriole transaction",
					 event, oxid, logicalXidContext.xid);
			}
		}

		/*
		 * Transaction cases:
		 *
		 * h - h : independent heap transaction
		 *
		 * o - o : independent Oriole transaction
		 *
		 * h - o - o - h : SWITCH_LOGICAL_XID H2O: Oriole txn acts as a
		 * sub-txn of a top heap txn
		 *
		 * o - h - o - h : SWITCH_LOGICAL_XID O2H: Oriole txn acts as a
		 * sub-txn of a top heap txn
		 */

		Assert(!RecoveryInProgress());
		switch (event)
		{
			case XACT_EVENT_PRE_COMMIT:

				/*
				 * PRE_COMMIT means that Oriole transaction is going to be
				 * committed BEFORE corresponding heap transaction. This can
				 * only happen in a case when Oriole transaction acts as
				 * sub-transaction of heap transaction. This is the case for
				 * SWITCH_LOGICAL_XID.
				 */

				elog(DEBUG4, "XACT_EVENT_PRE_COMMIT oxid " UINT64_FORMAT " logicalXid %u top heapXid %u current heapXid %u useHeap %d",
					 oxid, logicalXidContext.xid, heapXid,
					 GetCurrentTransactionIdIfAny(), logicalXidContext.useHeap);

				for (i = 0; i < (int) UndoLogsCount; i++)
					precommit_undo_stack((UndoLogType) i, oxid, true);

				if (TransactionIdIsValid(heapXid))
					current_oxid_xlog_precommit();

				if (TransactionIdIsValid(logicalXidContext.xid) && TransactionIdIsValid(heapXid))
				{
					Assert(logicalXidContext.xid != heapXid);

					elog(DEBUG4, "XACT_EVENT_PRE_COMMIT wal_joint_commit for SWITCH_LOGICAL_XID %s oxid "
						 UINT64_FORMAT " logicalXid %u top heapXid %u current heapXid %u",
						 logicalXidContext.useHeap ? "H2O" : "O2H", oxid,
						 logicalXidContext.xid, heapXid,
						 GetCurrentTransactionIdIfAny());

					wal_joint_commit(oxid,
									 get_current_logical_xid(),
									 heapXid, false);
				}

				break;

			case XACT_EVENT_PRE_PROC_ARRAY:

				/*
				 * A transaction that carries a heap xid takes its CSN from
				 * the heap, and ProcArrayEndTransaction() -- which runs right
				 * after this callback -- is what makes that CSN visible to
				 * everybody else.  Mark ourselves as committing here, so that
				 * a snapshot whose csn is already above ours cannot be taken
				 * while OrioleDB still answers "in progress" for our oxid.
				 * Readers of our tuples then wait for the
				 * current_oxid_commit() in XACT_EVENT_COMMIT instead of
				 * silently missing them.
				 *
				 * The mark cannot leak: the commit is already durable, and
				 * the only thing standing between here and XACT_EVENT_COMMIT
				 * is ProcArrayEndTransaction(), which does not throw.
				 *
				 * A transaction without a heap xid is not marked here.  It
				 * allocates its CSN itself in XACT_EVENT_COMMIT, and nothing
				 * has published it early, so marking it now would only make
				 * readers spin through the WAL flush and the synchronous
				 * replication wait that come first.
				 */
				if (TransactionIdIsValid(heapXid))
					current_oxid_precommit();

				break;

			case XACT_EVENT_COMMIT:

				elog(DEBUG4, "XACT_EVENT_COMMIT oxid " UINT64_FORMAT
					 " logicalXid %u top heapXid %u current heapXid %u useHeap %d",
					 oxid, logicalXidContext.xid, heapXid,
					 GetCurrentTransactionIdIfAny(), logicalXidContext.useHeap);

				/*
				 * Critical section wraps the code of commit flow that appears
				 * to be not fully durable, but already partly visible for
				 * replica. WAL_COMMIT record already in wal, but primary's
				 * side commit flow not yet finished. So any error within that
				 * section mast not lead to primary-replica desync.
				 */
				START_CRIT_SECTION();

				if (!TransactionIdIsValid(heapXid))
				{
					bool		wrote_xlog;

					/* Commit o - o : independent Oriole transaction */
					flushPos = Max(assign_xidless_commit_lsn(oxid, &wrote_xlog), XactLastCommitEnd);

					/* Flush WAL if needed */
					if (!XLogRecPtrIsInvalid(flushPos) &&
						(synchronous_commit > SYNCHRONOUS_COMMIT_OFF ||
						 oxid_needs_wal_flush))
						XLogFlush(flushPos);

					/* Wait for synchronous replication if needed */
					if (!XLogRecPtrIsInvalid(flushPos))
						SyncRepWaitForLSN(flushPos, true);
				}
				else
				{
					Assert(TransactionIdIsValid(heapXid));

					/*
					 * Case h - h : independent heap transaction
					 */

					set_oxid_xlog_ptr(oxid, XactLastCommitEnd);
				}

#ifdef IS_DEV

				/*
				 * PROBE.  ProcArrayEndTransaction() has already made the
				 * heap's CSN visible; the mark that makes readers wait is
				 * only set below.  Widen that window on demand so a test can
				 * land a reader in it.
				 */
				if (debug_commit_window_ms > 0)
					pg_usleep(debug_commit_window_ms * 1000L);
#endif

				/*
				 * The heap-xid case marked itself in
				 * XACT_EVENT_PRE_PROC_ARRAY already, before its CSN became
				 * visible; see the comment there.
				 */
				if (!TransactionIdIsValid(heapXid))
					current_oxid_precommit();

				csn = GetCurrentCSN();
				if (csn == COMMITSEQNO_INPROGRESS)
					csn = pg_atomic_fetch_add_u64(&TRANSAM_VARIABLES->nextCommitSeqNo, 1);

				current_oxid_commit(csn);

				END_CRIT_SECTION();

				Assert(enable_rewind || !csn_is_retained_for_rewind(csn));

				if (enable_rewind)
				{
					elog(DEBUG3, "ADD_TO_REWIND_BUFFER_ORIOLE");
					xid1 = get_precommit_xid_subxids(&nsubxids, &subxids);

					add_to_rewind_buffer(oxid, xid1, nsubxids, subxids);
					reset_precommit_xid_subxids();
				}

				for (i = 0; i < (int) UndoLogsCount; i++)
				{
					on_commit_undo_stack((UndoLogType) i, oxid, true);
				}

				STOPEVENT(STOPEVENT_BEFORE_WAL_AFTER_COMMIT, NULL);
				wal_after_commit();
				clear_my_logical_wal_retain_location();
				reset_cur_undo_locations();
				reset_command_undo_locations();
				oxid_needs_wal_flush = false;
				xidless_commit_lsn = InvalidXLogRecPtr;
				minParentSubId = InvalidSubTransactionId;

				/*
				 * TODO: Find a better place or add a hook at the end of
				 * heap_truncate_one_rel
				 */
				in_nontransactional_truncate = false;

				break;

			case XACT_EVENT_ABORT:

				elog(DEBUG4, "XACT_EVENT_ABORT oxid " UINT64_FORMAT
					 " logicalXid %u top heapXid %u current heapXid %u useHeap %d",
					 oxid, logicalXidContext.xid, heapXid,
					 GetCurrentTransactionIdIfAny(), logicalXidContext.useHeap);


				if (!RecoveryInProgress())
					wal_rollback(oxid, logicalXidContext.xid, false);

				/*
				 * If current_oxid_precommit() / current_oxid_xlog_precommit()
				 * ran but we reached XACT_EVENT_ABORT before
				 * current_oxid_commit() got a chance to write the actual CSN,
				 * the in-buffer CSN for our oxid is still flagged with
				 * COMMITSEQNO_STATUS_CSN_COMMITTING (and the xlog ptr with
				 * XLOG_PTR_COMMITTING).  Every other backend that finds a
				 * tuple modified by us busy-spins in oxid_get_csn() /
				 * oxid_match_snapshot() / oxid_get_xlog_ptr() until that bit
				 * clears.  apply_undo_stack() below acquires page-content
				 * locks held by such spinners, closing the cycle: A holds
				 * page P, spins on our COMMITTING bit; we wait for page P
				 * inside apply_undo_stack(). A's spin runs out of NUM_DELAYS
				 * budget and the cluster PANICs at oxid_get_csn /
				 * oxid_match_snapshot.
				 *
				 * Reverting the bit back to IN_PROGRESS here releases every
				 * spinner before we go after their page locks.  We don't jump
				 * straight to COMMITSEQNO_ABORTED because the actual abort
				 * sequencing (advance_run_xmin, undo cleanup) still needs to
				 * run.  current_oxid_abort() below performs that final flip
				 * in its proper place.
				 */
				current_oxid_clear_committing();

				for (i = 0; i < (int) UndoLogsCount; i++)
					apply_undo_stack((UndoLogType) i, oxid, NULL, true);

				/*
				 * XACT_EVENT_ABORT may follow XACT_EVENT_PRE_COMMIT.  So we
				 * still need the cleanup.
				 */
				wal_after_commit();

				reset_cur_undo_locations();
				reset_command_undo_locations();
				current_oxid_abort();
				set_oxid_xlog_ptr(oxid, InvalidXLogRecPtr);
				oxid_needs_wal_flush = false;
				xidless_commit_lsn = InvalidXLogRecPtr;

				/*
				 * TODO: Find a better place or add a hook at the end of
				 * heap_truncate_one_rel
				 */
				in_nontransactional_truncate = false;

				/*
				 * Remove registered snapshot one-by-one, so that we can avoid
				 * double removing in undo_snapshot_deregister_hook().
				 */
				for (i = 0; i < (int) UndoLogsCount; i++)
					while (!pairingheap_is_empty(&retainUndoLocHeaps[i]))
						pairingheap_remove_first(&retainUndoLocHeaps[i]);

				for (i = 0; i < (int) UndoLogsCount; i++)
					pg_atomic_write_u64(&curProcData->undoRetainLocations[i].snapshotRetainUndoLocation, InvalidUndoLocation);

				clear_my_logical_wal_retain_location();

				minParentSubId = InvalidSubTransactionId;

				break;

			default:
				break;
		}
	}

	if (event == XACT_EVENT_COMMIT || event == XACT_EVENT_ABORT)
	{
		for (i = 0; i < (int) UndoLogsCount; i++)
			release_undo_size((UndoLogType) i);

		for (i = 0; i < OPagePoolTypesCount; i++)
		{
			PagePool   *pool = get_ppool((OPagePoolType) i);

			ppool_release_reserved(pool, PPOOL_RESERVE_MASK_ALL);
		}

		for (i = 0; i < (int) UndoLogsCount; i++)
			free_retained_undo_location((UndoLogType) i);
	}

	if (event == XACT_EVENT_COMMIT && isParallelWorker)
		parallel_worker_set_oxid();
}

void
add_subxact_undo_item(SubTransactionId parentSubid)
{
	SubXactUndoStackItem *item;
	UndoStackSharedLocations *sharedLocations;
	UndoLocation location;
	Size		size;
	int			i;

	for (i = 0; i < (int) UndoLogsCount; i++)
	{
		UndoLogType undoType = (UndoLogType) i;

		if (undoType == UndoLogRegularPageLevel)
			continue;

		sharedLocations = GET_CUR_UNDO_STACK_LOCATIONS(undoType);
		size = sizeof(SubXactUndoStackItem);

		item = (SubXactUndoStackItem *) get_undo_record_unreserved(undoType,
																   &location,
																   MAXALIGN(size));
		item->prevSubLocation = pg_atomic_read_u64(&sharedLocations->subxactLocation);
		item->parentSubid = parentSubid;
		item->header.type = SubXactUndoItemType;
		item->header.indexType = oIndexPrimary;
		item->header.itemSize = size;
		add_new_undo_stack_item(undoType, location);
		release_undo_size(undoType);
		pg_atomic_write_u64(&sharedLocations->subxactLocation, location);
	}
}

static bool
search_for_undo_sub_location(UndoLogType undoType,
							 UndoStackKind kind, UndoLocation location,
							 UndoItemBuf *buf, SubTransactionId parentSubid,
							 UndoLocation *toLoc, UndoLocation *toSubLoc)
{
	SubXactUndoStackItem *item;

	Assert(undoType != UndoLogRegularPageLevel);

	if (!UndoLocationIsValid(location))
	{
		if (kind == UndoStackFull)
		{
			elog(FATAL, "subxact goes out of order");
		}
		else if (kind == UndoStackTail)
		{
			*toLoc = InvalidUndoLocation;
			*toSubLoc = InvalidUndoLocation;
			return true;
		}
		else
		{
			return false;
		}
	}

	while (true)
	{
		item = (SubXactUndoStackItem *) undo_item_buf_read_item(buf, undoType,
																location);
		if (item->parentSubid != parentSubid)
		{
			if (kind == UndoStackFull)
			{
				elog(FATAL, "subxact goes out of order");
			}
			else if (kind == UndoStackTail)
			{
				*toLoc = InvalidUndoLocation;
				*toSubLoc = InvalidUndoLocation;
				return true;
			}
			else if (kind == UndoStackHead)
			{
				if (item->parentSubid > parentSubid)
				{
					UndoLocation prevSubLocation = item->prevSubLocation;

					/*
					 * Subxact chains only ever move backwards; a cycle means
					 * corruption.
					 */
					if (UndoLocationIsValid(prevSubLocation) && prevSubLocation >= location)
						elog(PANIC,
							 "corrupted undo subxact chain: location " UINT64_FORMAT " links to non-decreasing location " UINT64_FORMAT,
							 location, prevSubLocation);

					location = prevSubLocation;
					continue;
				}
				else
				{
					return false;
				}
			}
		}
		*toLoc = location;
		*toSubLoc = item->prevSubLocation;
		return true;
	}
}

/*
 * Returns parent subids of the current transaction's savepoints, the
 * outermost first.
 */
List *
get_subxact_undo_parent_subids(UndoLogType undoType)
{
	UndoLocation location = get_subxact_undo_location(undoType);
	UndoItemBuf buf;
	List	   *result = NIL;

	if (!UndoLocationIsValid(location))
		return NIL;

	init_undo_item_buf(&buf);
	while (UndoLocationIsValid(location))
	{
		SubXactUndoStackItem *item;

		item = (SubXactUndoStackItem *) undo_item_buf_read_item(&buf, undoType,
																location);
		/* The chain goes from the innermost savepoint */
		result = lcons_oid(item->parentSubid, result);
		location = item->prevSubLocation;
	}
	free_undo_item_buf(&buf);

	return result;
}

static void
update_subxact_undo_location(UndoLogType undoType, UndoLocation subxactLocation)
{
	ODBProcData *curProcData = GET_CUR_PROCDATA();
	UndoStackSharedLocations *sharedLocations = GET_CUR_UNDO_STACK_LOCATIONS(undoType);

	LWLockAcquire(&curProcData->undoStackLocationsFlushLock, LW_EXCLUSIVE);

	pg_atomic_write_u64(&sharedLocations->subxactLocation, subxactLocation);

	LWLockRelease(&curProcData->undoStackLocationsFlushLock);
}

void
rollback_to_savepoint(UndoLogType undoType, UndoStackKind kind,
					  SubTransactionId parentSubid, bool changeCountsValid)
{
	UndoStackLocations toLoc;
	UndoLocation location;
	UndoStackSharedLocations *sharedLocations;
	UndoItemBuf buf;
	OXid		oxid;
	bool		applyResult;

	if (undoType == UndoLogRegularPageLevel)
		return;

	if (parentSubid != InvalidSubTransactionId)
	{
		sharedLocations = GET_CUR_UNDO_STACK_LOCATIONS(undoType);
		init_undo_item_buf(&buf);
		location = pg_atomic_read_u64(&sharedLocations->subxactLocation);
		applyResult = search_for_undo_sub_location(undoType, kind, location, &buf, parentSubid,
												   &toLoc.location, &toLoc.subxactLocation);
		free_undo_item_buf(&buf);

		if (!applyResult)
			return;
	}
	else
	{
		toLoc.location = InvalidUndoLocation;
		toLoc.subxactLocation = InvalidUndoLocation;

	}

	oxid = get_current_oxid_if_any();
	if (OXidIsValid(oxid))
		walk_undo_stack(undoType, oxid, &toLoc, true, changeCountsValid);
	update_subxact_undo_location(undoType, toLoc.subxactLocation);
}

static void
update_subxact_undo_location_on_commit(SubTransactionId parentSubid)
{
	UndoStackLocations toLoc;
	UndoLocation location;
	UndoStackSharedLocations *sharedLocations;
	UndoItemBuf buf;
	int			i;

	for (i = 0; i < (int) UndoLogsCount; i++)
	{
		UndoLogType undoType = (UndoLogType) i;

		if (undoType == UndoLogRegularPageLevel)
			continue;

		sharedLocations = GET_CUR_UNDO_STACK_LOCATIONS(undoType);
		init_undo_item_buf(&buf);
		location = pg_atomic_read_u64(&sharedLocations->subxactLocation);
		search_for_undo_sub_location(undoType, UndoStackFull, location,
									 &buf, parentSubid,
									 &toLoc.location, &toLoc.subxactLocation);
		free_undo_item_buf(&buf);
		update_subxact_undo_location(undoType, toLoc.subxactLocation);
	}
}

void
undo_subxact_callback(SubXactEvent event, SubTransactionId mySubid,
					  SubTransactionId parentSubid, void *arg)
{
	TransactionId parentLogicalXid;
	int			i;
	LogicalXidCtx logicalXidContext;

	/*
	 * No subtransaction starts inside an autonomous transaction.  The
	 * released xid bookkeeping in oxid_subxact_callback() relies on it: it
	 * belongs to the outer transaction and would mix two subid spaces
	 * otherwise.
	 */
	Assert(GET_CUR_PROCDATA()->autonomousNestingLevel == 0);

	/*
	 * Cleanup EXPLAIN ANALYZE counters pointer to handle case when execution
	 * of node was interrupted by exception.
	 */
	ea_counters = NULL;

	switch (event)
	{
		case SUBXACT_EVENT_START_SUB:

			if (have_retained_undo_location())
			{
				(void) get_current_oxid();
				add_subxact_undo_item(parentSubid);

				/*
				 * Name the top-level transaction without assigning it a heap
				 * xid -- see get_savepoint_parent_xid().
				 */
				parentLogicalXid = get_savepoint_parent_xid();
				assign_subtransaction_logical_xid(mySubid);
				add_savepoint_wal_record(parentSubid, parentLogicalXid);
				if (minParentSubId == InvalidSubTransactionId)
					minParentSubId = parentSubid;
			}

			break;

		case SUBXACT_EVENT_COMMIT_SUB:
			if (parentSubid >= minParentSubId && minParentSubId != InvalidSubTransactionId)
				update_subxact_undo_location_on_commit(parentSubid);
			break;

		case SUBXACT_EVENT_ABORT_SUB:
			if (parentSubid < minParentSubId || minParentSubId == InvalidSubTransactionId)
				parentSubid = InvalidSubTransactionId;

			if (have_retained_undo_location())
			{
				(void) get_current_oxid();
				for (i = 0; i < (int) UndoLogsCount; i++)
					rollback_to_savepoint((UndoLogType) i, UndoStackFull,
										  parentSubid, true);

				get_current_logical_xid_ctx(&logicalXidContext);
				if (TransactionIdIsValid(logicalXidContext.xid))
				{
					if (!RecoveryInProgress())
					{
						log_released_xids_abort(mySubid);
						add_rollback_to_savepoint_wal_record(parentSubid);
					}
				}

				/*
				 * It might happen that we've released some row-level locks.
				 * Some waiters must be woken up.  We currently can't
				 * distinguish them and just wake up everybody.
				 */
				oxid_notify_all();
			}

			break;

		default:
			break;
	}

	oxid_subxact_callback(event, mySubid, parentSubid, arg);
}

/*
 * Check if the current transaction has items in undo chain of given type.
 */
bool
have_current_undo(UndoLogType undoType)
{
	if (undoType == UndoLogNone)
	{
		return false;
	}
	else
	{
		UndoStackLocations locations;

		get_cur_undo_locations(&locations, undoType);

		return UndoLocationIsValid(locations.location);
	}
}

Datum
orioledb_has_retained_undo(PG_FUNCTION_ARGS)
{
	UndoLocation location;
	bool		result = false;
	int			i,
				j;

	for (i = 0; i < max_procs; i++)
	{
		for (j = 0; j < (int) UndoLogsCount; j++)
		{
			location = pg_atomic_read_u64(&oProcData[i].undoRetainLocations[(UndoLogType) j].transactionUndoRetainLocation);
			if (UndoLocationIsValid(location))
			{
				result = true;
				break;
			}
		}
	}

	PG_RETURN_BOOL(result);
}

void
start_autonomous_transaction(OAutonomousTxState *state)
{
	int			i;

	Assert(!is_recovery_process());

	state->needs_wal_flush = oxid_needs_wal_flush;
	state->saved_xidless_commit_lsn = xidless_commit_lsn;
	state->oxid = get_current_oxid_if_any();
	get_current_logical_xid_ctx(&state->logicalXidContext);
	for (i = 0; i < (int) UndoLogsCount; i++)
		state->has_retained_undo_location[i] = undo_type_has_retained_location((UndoLogType) i);
	state->local_wal_has_material_changes = get_local_wal_has_material_changes();

	if (!is_recovery_process() && !local_wal_is_empty())
		flush_local_wal(false, false);

	oxid_needs_wal_flush = false;
	xidless_commit_lsn = InvalidXLogRecPtr;
	reset_current_oxid();
	GET_CUR_PROCDATA()->autonomousNestingLevel++;
}

void
abort_autonomous_transaction(OAutonomousTxState *state)
{
	OXid		oxid = get_current_oxid_if_any();

	if (OXidIsValid(oxid))
	{
		int			i;

		if (!is_recovery_process())
			wal_rollback(oxid, get_current_logical_xid(), true);

		/*
		 * Take our changes back before current_oxid_abort(), as the
		 * XACT_EVENT_ABORT path does.  current_oxid_abort() clears our vxids
		 * slot and may advance runXmin past our oxid, and an oxid below xmin
		 * reads as COMMITSEQNO_FROZEN: a snapshot taken after that would see
		 * the versions we have not taken back yet as committed.  Also,
		 * lock_undo_callback() only removes the row locks of an oxid that is
		 * not finished yet.
		 */
		for (i = 0; i < (int) UndoLogsCount; i++)
			apply_undo_stack((UndoLogType) i, oxid, NULL, true);
		current_oxid_abort();

		for (i = 0; i < (int) UndoLogsCount; i++)
			release_undo_size((UndoLogType) i);
		for (i = 0; i < (int) UndoLogsCount; i++)
		{
			if (!state->has_retained_undo_location[i])
				free_retained_undo_location((UndoLogType) i);
		}
	}

	oxid_needs_wal_flush = state->needs_wal_flush;
	xidless_commit_lsn = state->saved_xidless_commit_lsn;
	GET_CUR_PROCDATA()->autonomousNestingLevel--;
	set_current_oxid(state->oxid);
	set_current_logical_xid(&state->logicalXidContext);
	set_local_wal_has_material_changes(state->local_wal_has_material_changes);
}

void
finish_autonomous_transaction(OAutonomousTxState *state)
{
	OXid		oxid = get_current_oxid_if_any();

	if (OXidIsValid(oxid))
	{
		CommitSeqNo csn;
		int			i;

		for (i = 0; i < (int) UndoLogsCount; i++)
			precommit_undo_stack((UndoLogType) i, oxid, true);

		/*
		 * Wraps the commit flow until full durability. See comment inside
		 * undo_xact_callback:XACT_EVENT_COMMIT
		 */
		START_CRIT_SECTION();

		if (!is_recovery_process())
			wal_commit(oxid, get_current_logical_xid(), true);

		current_oxid_precommit();
		csn = pg_atomic_fetch_add_u64(&TRANSAM_VARIABLES->nextCommitSeqNo, 1);
		current_oxid_commit(csn);

		END_CRIT_SECTION();

		for (i = 0; i < (int) UndoLogsCount; i++)
			on_commit_undo_stack((UndoLogType) i, oxid, true);
		wal_after_commit();

		for (i = 0; i < (int) UndoLogsCount; i++)
			release_undo_size((UndoLogType) i);
		for (i = 0; i < (int) UndoLogsCount; i++)
		{
			if (!state->has_retained_undo_location[i])
				free_retained_undo_location((UndoLogType) i);
		}
	}

	oxid_needs_wal_flush = state->needs_wal_flush;
	xidless_commit_lsn = state->saved_xidless_commit_lsn;
	GET_CUR_PROCDATA()->autonomousNestingLevel--;
	set_current_oxid(state->oxid);
	set_current_logical_xid(&state->logicalXidContext);
	set_local_wal_has_material_changes(state->local_wal_has_material_changes);
}

void
undo_read(UndoLogType undoType, UndoLocation location, Size size, Pointer buf)
{
	UndoLocation writtenLocation;
	UndoMeta   *meta = get_undo_meta_by_type(undoType);

	writtenLocation = pg_atomic_read_u64(&meta->writtenLocation);

	if (location + size > writtenLocation)
	{
		UndoLocation maxLoc,
					minLoc;

		pg_read_barrier();

		maxLoc = location + size;
		minLoc = Max(writtenLocation, location);
		memcpy(buf + (minLoc - location), GET_UNDO_REC(undoType, minLoc), maxLoc - minLoc);

		pg_read_barrier();

		writtenLocation = pg_atomic_read_u64(&meta->writtenLocation);
		if (writtenLocation > location)
			read_undo_range(&undoBuffersDesc, buf, undoType, location,
							Min(location + size, writtenLocation));
	}
	else
	{
		read_undo_range(&undoBuffersDesc, buf, undoType, location,
						location + size);
	}

	/*
	 * Re-check that the record is still retained, now that we have read it.
	 * Callers test UNDO_REC_EXISTS() *before* the read (see
	 * undo_item_buf_read_item()), which is not enough: the retain floor can
	 * advance past `location` while we copy, freeing the ring slot for reuse
	 * and unlinking the on-disk file, so what we handed back is garbage from
	 * a recycled circular-buffer slot.  Without this check the bogus bytes
	 * propagate outwards and only fail much later as an out-of-range item
	 * type in walk_undo_range() or a bad itemSize in
	 * undo_item_buf_read_item(), naming neither the concurrent clean nor the
	 * location that lost its data.
	 *
	 * This mirrors map_oxid()'s post-read globalXmin re-check and the
	 * identical re-check in undo_read_if_exists(); unlike that one,
	 * undo_read() is the must-exist variant, so a concurrent clean is a
	 * broken retain invariant rather than an expected outcome.
	 */
	if (!UNDO_REC_EXISTS(undoType, location))
	{
		ODBProcData *curProcData = GET_CUR_PROCDATA();

		elog(PANIC,
			 "undo_read(): undo record was cleaned concurrently with the read: "
			 "undoType=%d location=%llu size=%u "
			 "transactionUndoRetainLocation=%llu snapshotRetainUndoLocation=%llu "
			 "minProcRetainLocation=%llu writtenLocation=%llu "
			 "checkpointRetain=[%llu,%llu) pid=%d",
			 (int) undoType, (unsigned long long) location, (unsigned) size,
			 (unsigned long long) pg_atomic_read_u64(&curProcData->undoRetainLocations[(int) undoType].transactionUndoRetainLocation),
			 (unsigned long long) pg_atomic_read_u64(&curProcData->undoRetainLocations[(int) undoType].snapshotRetainUndoLocation),
			 (unsigned long long) pg_atomic_read_u64(&meta->minProcRetainLocation),
			 (unsigned long long) pg_atomic_read_u64(&meta->writtenLocation),
			 (unsigned long long) pg_atomic_read_u64(&meta->checkpointRetainStartLocation),
			 (unsigned long long) pg_atomic_read_u64(&meta->checkpointRetainEndLocation),
			 MyProcPid);
	}
}

/*
 * Like undo_read(), but tolerates a concurrently cleaned undo record.
 * Does not create files that don't exist.  Returns false if the undo
 * record was cleaned (the buffer contents are unreliable).
 */
bool
undo_read_if_exists(UndoLogType undoType, UndoLocation location, Size size, Pointer buf)
{
	UndoLocation writtenLocation;
	UndoMeta   *meta = get_undo_meta_by_type(undoType);

	if (!UNDO_REC_EXISTS(undoType, location))
		return false;

	writtenLocation = pg_atomic_read_u64(&meta->writtenLocation);

	if (location + size > writtenLocation)
	{
		UndoLocation maxLoc,
					minLoc;

		pg_read_barrier();

		maxLoc = location + size;
		minLoc = Max(writtenLocation, location);
		memcpy(buf + (minLoc - location), GET_UNDO_REC(undoType, minLoc), maxLoc - minLoc);

		pg_read_barrier();

		writtenLocation = pg_atomic_read_u64(&meta->writtenLocation);
		if (writtenLocation > location)
		{
			if (!read_undo_range_if_exists(&undoBuffersDesc, buf, undoType,
										   location,
										   Min(location + size, writtenLocation)))
				return false;
		}
	}
	else
	{
		if (!read_undo_range_if_exists(&undoBuffersDesc, buf, undoType,
									   location, location + size))
			return false;
	}

	/*
	 * Re-check after read: if the undo was cleaned concurrently, the data we
	 * just read may be garbage from a reused circular buffer.
	 */
	if (!UNDO_REC_EXISTS(undoType, location))
		return false;

	return true;
}

/*
 * Write buffer to the given undo location.
 */
void
undo_write(UndoLogType undoType, UndoLocation location, Size size, Pointer buf)
{
	undo_write_internal(undoType, location, size, buf, true);
}

/*
 * Like undo_write(), but tolerates a concurrently cleaned undo record.
 * Returns false without writing if the location is no longer retained.
 */
bool
undo_write_if_exists(UndoLogType undoType, UndoLocation location,
					 Size size, Pointer buf)
{
	return undo_write_internal(undoType, location, size, buf, false);
}

static bool
undo_write_internal(UndoLogType undoType, UndoLocation location,
					Size size, Pointer buf, bool must_exist)
{
	UndoLocation writeInProgressLocation,
				memoryUndoLocation;
	ODBProcData *curProcData = GET_CUR_PROCDATA();
	UndoRetainSharedLocations *sharedLocations = &curProcData->undoRetainLocations[(int) undoType];
	UndoMeta   *meta = get_undo_meta_by_type(undoType);

#ifdef USE_ASSERT_CHECKING
	if (must_exist)
		Assert(location >= pg_atomic_read_u64(&sharedLocations->snapshotRetainUndoLocation) ||
			   location >= pg_atomic_read_u64(&sharedLocations->transactionUndoRetainLocation) ||
			   (location >= pg_atomic_read_u64(&meta->checkpointRetainStartLocation) &&
				location < pg_atomic_read_u64(&meta->checkpointRetainEndLocation)));
#endif

	while (true)
	{
		writeInProgressLocation = pg_atomic_read_u64(&meta->writeInProgressLocation);
		if (writeInProgressLocation >= location + size)
		{
			/* Nothing we can write to the memory */
			memoryUndoLocation = location + size;
			break;
		}

		/* Reserve the location we're going to write into */
		memoryUndoLocation = Max(location, writeInProgressLocation);
		Assert(pg_atomic_read_u64(&sharedLocations->reservedUndoLocation) == InvalidUndoLocation);

		/*
		 * memoryUndoLocation was computed from the writeInProgressLocation
		 * read just above, and nothing is published yet, so the frontier is
		 * free to move on while a test holds us here -- which is what makes
		 * the value we are about to publish stale.
		 */
		if (STOPEVENTS_ENABLED())
			STOPEVENT(STOPEVENT_UNDO_WRITE_BEFORE_RESERVE,
					  undo_write_stopevent_params(undoType));

		pg_atomic_write_u64(&sharedLocations->reservedUndoLocation, memoryUndoLocation);

		/*
		 * The reservation is visible to update_min_undo_locations() from here
		 * on, but this process has not re-checked the frontier yet.  A scan
		 * landing in this window takes minProcReservedLocation from a
		 * location the frontier may already have passed.
		 */
		if (STOPEVENTS_ENABLED())
			STOPEVENT(STOPEVENT_UNDO_WRITE_AFTER_RESERVE,
					  undo_write_stopevent_params(undoType));

		pg_memory_barrier();

		/*
		 * This ensures there is no concurrent process updating
		 * writeInProgressLocation.  After this point, anybody trying to
		 * update writeInProgressLocation will notice our
		 * reservedUndoLocation.
		 */
		wait_for_even_write_in_progress_changecount(meta);

		/* Recheck if writeInProgressLocation was advanced concurrently */
		writeInProgressLocation = pg_atomic_read_u64(&meta->writeInProgressLocation);
		if (writeInProgressLocation > memoryUndoLocation)
		{
			pg_atomic_write_u64(&sharedLocations->reservedUndoLocation, InvalidUndoLocation);
			continue;
		}

		/*
		 * At this point we should either detect concurrent writing of undo
		 * log. Or concurrent writing of undo log should wait for our reserved
		 * location.  So, it should be safe to write to the memory.
		 *
		 * Loss-tolerant in-place path: a concurrent flush may tear the pair
		 * we write; WAL replay reconstructs the affected tuphdr fields.
		 */
		memcpy(GET_UNDO_REC(undoType, memoryUndoLocation),
			   buf + (memoryUndoLocation - location),
			   size - (memoryUndoLocation - location));
		mark_undo_range_dirty(undoType, memoryUndoLocation,
							  size - (memoryUndoLocation - location));
		break;
	}

	pg_atomic_write_u64(&sharedLocations->reservedUndoLocation, InvalidUndoLocation);

	if (memoryUndoLocation == location)
	{
		/* Everything is written to the in-memory buffer */
		return true;
	}

	/* Wait for in-progress write if needed */
	undo_chunks_close_below(undoType, memoryUndoLocation);
	while (!wait_for_undo_written(meta, memoryUndoLocation))
	{
		/*
		 * Nobody is writing it, so make it happen: this path needs the record
		 * on disk before it can rewrite it in place.
		 */
		evict_undo_to_disk(undoType, memoryUndoLocation,
						   pg_atomic_read_u64(&meta->minProcReservedLocation),
						   false);
	}

	/* Finally perform writing to the file */
	if (must_exist)
	{
		write_undo_range(&undoBuffersDesc, buf, undoType,
						 location, memoryUndoLocation);
	}
	else
	{
		if (!write_undo_range_if_exists(&undoBuffersDesc, buf, undoType,
										location, memoryUndoLocation))
			return false;
	}

	return true;
}

/*
 * Comparison function for retainUndoLocHeap.  Smallest undo location at the
 * top.
 */
static int
undoLocCmp(const pairingheap_node *a, const pairingheap_node *b, void *arg)
{
	const RetainUndoLocationPHNode *aloc = pairingheap_const_container(RetainUndoLocationPHNode, ph_node, a);
	const RetainUndoLocationPHNode *bloc = pairingheap_const_container(RetainUndoLocationPHNode, ph_node, b);

	if (aloc->undoLocation < bloc->undoLocation)
		return 1;
	else if (aloc->undoLocation > bloc->undoLocation)
		return -1;
	else
		return 0;
}

void
undo_snapshot_register_hook(Snapshot snapshot)
{
	pairingheap_add(&retainUndoLocHeaps[UndoLogRegular], &snapshot->undoRegularRowLocationPhNode.ph_node);
	pairingheap_add(&retainUndoLocHeaps[UndoLogRegularPageLevel], &snapshot->undoRegularPageLocationPhNode.ph_node);
	pairingheap_add(&retainUndoLocHeaps[UndoLogSystem], &snapshot->undoSystemLocationPhNode.ph_node);
}

void
undo_snapshot_deregister_hook(Snapshot snapshot)
{
	/*
	 * Skip if it was already removed during transaction abort.
	 */
	if (snapshot->undoRegularRowLocationPhNode.ph_node.prev_or_parent != NULL ||
		&snapshot->undoRegularRowLocationPhNode.ph_node == retainUndoLocHeaps[UndoLogRegular].ph_root)
		pairingheap_remove(&retainUndoLocHeaps[UndoLogRegular], &snapshot->undoRegularRowLocationPhNode.ph_node);

	if (snapshot->undoRegularPageLocationPhNode.ph_node.prev_or_parent != NULL ||
		&snapshot->undoRegularPageLocationPhNode.ph_node == retainUndoLocHeaps[UndoLogRegularPageLevel].ph_root)
		pairingheap_remove(&retainUndoLocHeaps[UndoLogRegularPageLevel], &snapshot->undoRegularPageLocationPhNode.ph_node);

	if (snapshot->undoSystemLocationPhNode.ph_node.prev_or_parent != NULL ||
		&snapshot->undoSystemLocationPhNode.ph_node == retainUndoLocHeaps[UndoLogSystem].ph_root)
		pairingheap_remove(&retainUndoLocHeaps[UndoLogSystem], &snapshot->undoSystemLocationPhNode.ph_node);
}

/*
 * Advance the minimal undo locations of a log once its lastUsedLocation has
 * run more than a tenth of its circular buffer past the last update.
 *
 * The check reads lastUsedLocation of every undo log, a cache line that every
 * undo reservation writes, so doing it on each snapshot is a cross-socket
 * cache miss per log for every backend.  It is only a hint: reserving undo
 * space updates the minimal locations itself when the buffer runs out.  So
 * the snapshot hook samples it.
 */
#define SNAPSHOT_UNDO_CHECK_INTERVAL 16

static uint32 snapshot_undo_check_counter = 0;

static void
maybe_update_min_undo_locations(void)
{
	UndoLocation lastUsedLocation,
				lastUsedUndoLocationWhenUpdatedMinLocation;
	int			i;

	for (i = 0; i < (int) UndoLogsCount; i++)
	{
		UndoLogType undoType = (UndoLogType) i;
		UndoMeta   *meta = get_undo_meta_by_type(undoType);

		lastUsedLocation = pg_atomic_read_u64(&meta->lastUsedLocation);
		lastUsedUndoLocationWhenUpdatedMinLocation = pg_atomic_read_u64(&meta->lastUsedUndoLocationWhenUpdatedMinLocation);
		if (lastUsedLocation - lastUsedUndoLocationWhenUpdatedMinLocation > o_undo_circular_sizes[(int) undoType] / 10)
		{
			/*
			 * Every backend taking a snapshot arrives here at once, and each
			 * one would then contend for minUndoLocationsMutex to compute the
			 * same answer.  An odd changecount means somebody is already
			 * doing the scan, so skip it -- this is only a hint, and a later
			 * snapshot re-checks.
			 */
			pg_read_barrier();
			if ((meta->minUndoLocationsChangeCount & 1) == 0)
				update_min_undo_locations(undoType, false, true);
		}
	}
}

void
orioledb_snapshot_hook(Snapshot snapshot)
{
	OXid		curXmin,
				xmin;
	ODBProcData *curProcData = GET_CUR_PROCDATA();

	/*
	 * It means that there was a crash recovery and we need to cleanup. This
	 * is probably not the best place for this kind of work, but here we can
	 * do truncate of unlogged tables.
	 */
	if (*was_in_recovery &&
		!pg_atomic_exchange_u32(after_recovery_cleaned, true))
	{
		o_tables_truncate_all_unlogged();
	}

	if ((++snapshot_undo_check_counter % SNAPSHOT_UNDO_CHECK_INTERVAL) == 0)
		maybe_update_min_undo_locations();


	snapshot->undoRegularRowLocationPhNode.undoLocation = set_my_snapshot_retain_location(UndoLogRegular);
	snapshot->undoRegularPageLocationPhNode.undoLocation = set_my_snapshot_retain_location(UndoLogRegularPageLevel);
	snapshot->undoSystemLocationPhNode.undoLocation = set_my_snapshot_retain_location(UndoLogSystem);
	xmin = pg_atomic_read_u64(&xid_meta->runXmin);
	curXmin = pg_atomic_read_u64(&curProcData->xmin);
	if (!OXidIsValid(curXmin))
		pg_atomic_write_u64(&curProcData->xmin, xmin);

	/*
	 * Snapshot CSN could be newer than retained location, not older.  Enforce
	 * this with barrier.
	 */
	pg_read_barrier();

	snapshot->csnSnapshotData.snapshotcsn = pg_atomic_read_u64(&TRANSAM_VARIABLES->nextCommitSeqNo);
	snapshot->csnSnapshotData.xlogptr = InvalidXLogRecPtr;
	snapshot->csnSnapshotData.xmin = xmin;
}

static void
o_stub_item_callback(UndoLogType undoType, UndoLocation location,
					 UndoStackItem *baseItem, OXid oxid,
					 OUndoCallbackStage stage, bool changeCountsValid)
{
	Assert(stage == OUndoCallbackStageAbort);
	return;
}

static void
reset_command_undo_locations(void)
{
	commandIndex = -1;
	if (commandInfos != commandInfosStatic)
		pfree(commandInfos);
	commandInfos = commandInfosStatic;
	commandInfosLength = lengthof(commandInfosStatic);
}

/*
 * Return the undo location for the first entry of commandInfos whose cid is
 * greater than or equal to the requested `cid`.
 *
 * If every stored `cid` is smaller than the requested one,
 * `MaxUndoLocation` is returned.
 */
CommandId
undo_location_get_command(UndoLocation location)
{
	int			lo = 0;			/* left bound (inclusive)  */
	int			hi = commandIndex + 1;	/* right bound (not inclusive) */

	/*
	 * XXX: Parallel workers don't have valid commandInfos array.  Do they
	 * need it?
	 */
	if (IsParallelWorker())
		return 0;

	Assert(commandIndex >= 0);

	while (lo < hi)
	{
		int			mid = lo + (hi - lo) / 2;

		if (commandInfos[mid].undoLocation <= location)
			lo = mid + 1;
		else
			hi = mid;
	}
	lo--;
	Assert(lo >= 0 && lo <= commandIndex);
	return commandInfos[lo].cid;
}

UndoLocation
current_command_get_undo_location(void)
{
	CommandId	cid = o_get_current_command();

	if (commandIndex < 0 || commandInfos[commandIndex].cid != cid)
	{
		UndoLocation loc;

		(void) get_undo_record(UndoLogRegular, &loc, MAXIMUM_ALIGNOF);
		release_reserved_undo_location(UndoLogRegular);
		update_command_undo_location(cid, loc);
	}

	Assert(commandIndex >= 0 && commandInfos[commandIndex].cid == cid);
	return commandInfos[commandIndex].undoLocation;
}

void
update_command_undo_location(CommandId commandId, UndoLocation undoLocation)
{
	if (commandIndex < 0 || commandInfos[commandIndex].cid != commandId)
	{
		commandIndex++;
		if (commandIndex >= commandInfosLength)
		{
			if (commandInfos == commandInfosStatic)
			{
				commandInfosLength = 2 * lengthof(commandInfosStatic);
				commandInfos = MemoryContextAlloc(TopMemoryContext,
												  sizeof(*commandInfos) * commandInfosLength);
				memcpy(commandInfos, commandInfosStatic, sizeof(commandInfosStatic));
			}
			else
			{
				commandInfosLength *= 2;
				commandInfos = repalloc(commandInfos, sizeof(*commandInfos) * commandInfosLength);
			}
		}
		Assert(commandIndex < commandInfosLength);
		commandInfos[commandIndex].cid = commandId;
		commandInfos[commandIndex].undoLocation = undoLocation;
	}
}

void
o_set_current_command(CommandId commandId)
{
	currentCommandId = commandId;
}

CommandId
o_get_current_command(void)
{
	return currentCommandId;
}

static void
o_rewind_relfilenode_item_callback(UndoLogType undoType,
								   UndoLocation location,
								   UndoStackItem *baseItem,
								   OXid oxid, OUndoCallbackStage stage,
								   bool changeCountsValid)
{
	RewindRelFileNodeUndoStackItem *item = (RewindRelFileNodeUndoStackItem *) baseItem;

	if (stage == OUndoCallbackStagePreCommit)
		return;

	if (enable_rewind && !is_rewind_worker())
		return;

	if (stage == OUndoCallbackStageCommit)
		DropRelationFiles(item->rels, item->nCommitRels, false);
	else
		DropRelationFiles(&item->rels[item->nCommitRels], item->nAbortRels, false);
}

static void
o_add_rewind_relfilenode_undo_item(RelFileNode *onCommit, RelFileNode *onAbort,
								   int nOnCommit, int nOnAbort)
{
	LocationIndex size;
	UndoLocation location;
	RewindRelFileNodeUndoStackItem *item;
	int			stepItemsCapacity = (O_MAX_UNDO_RECORD_SIZE - offsetof(RewindRelFileNodeUndoStackItem, rels)) / sizeof(RelFileNode);

	Assert(nOnCommit >= 0 && nOnAbort >= 0);

	while (nOnCommit + nOnAbort > 0)
	{
		int			stepOnCommit;
		int			stepOnAbort;

		stepOnCommit = Min(nOnCommit, stepItemsCapacity);
		stepOnAbort = Min(nOnAbort, stepItemsCapacity - stepOnCommit);

		size = offsetof(RewindRelFileNodeUndoStackItem, rels) + sizeof(RelFileNode) * (stepOnCommit + stepOnAbort);
		item = (RewindRelFileNodeUndoStackItem *) get_undo_record_unreserved(UndoLogSystem, &location, MAXALIGN(size));

		item->header.base.type = RewindRelFileNodeUndoItemType;
		item->header.base.itemSize = size;
		item->header.base.indexType = oIndexPrimary;

		item->nCommitRels = stepOnCommit;
		item->nAbortRels = stepOnAbort;

		memcpy(item->rels, onCommit, sizeof(RelFileNode) * stepOnCommit);
		memcpy(&item->rels[stepOnCommit], onAbort, sizeof(RelFileNode) * stepOnAbort);

		add_new_undo_stack_item(UndoLogSystem, location);

		release_undo_size(UndoLogSystem);

		onCommit += stepOnCommit;
		nOnCommit -= stepOnCommit;
		onAbort += stepOnAbort;
		nOnAbort -= stepOnAbort;
	}
}

/*
 * Output OrioleDB undo sizes per each undo type.
 * There is a single undo dir for all tablespaces and databases.
 */
Datum
orioledb_undo_size(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	struct dirent *direntry;
	DIR		   *dirdesc;
	char		filename[MAXPGPATH * 2];
	const char	path[15] = "orioledb_undo";
	int64		totalsize[UndoLogsCount];

	InitMaterializedSRF(fcinfo, 0);

	memset(totalsize, 0, sizeof(totalsize));

	dirdesc = AllocateDir(path);

	if (!dirdesc)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not open directory \"%s\": %m", path)));

	while ((direntry = ReadDir(dirdesc, path)) != NULL)
	{
		struct stat fst;
		char		undo_type[7];

		CHECK_FOR_INTERRUPTS();

		if (strcmp(direntry->d_name, ".") == 0 ||
			strcmp(direntry->d_name, "..") == 0)
			continue;

		snprintf(filename, sizeof(filename), "%s/%s", path, direntry->d_name);

		if (stat(filename, &fst) < 0)
		{
			if (errno == ENOENT)
				continue;
			else
				ereport(ERROR,
						(errcode_for_file_access(),
						 errmsg("could not stat file \"%s\": %m", filename)));
		}

		snprintf(undo_type, 7, "%s", direntry->d_name + 10);

		if (strcmp(undo_type, "row") == 0)
		{
			totalsize[UndoLogRegular] += fst.st_size;
		}
		else if (strcmp(undo_type, "page") == 0)
		{
			totalsize[UndoLogRegularPageLevel] += fst.st_size;
		}
		else if (strcmp(undo_type, "system") == 0)
		{
			totalsize[UndoLogSystem] += fst.st_size;
		}
	}

	FreeDir(dirdesc);

	for (int i = 0; i < UndoLogsCount; i++)
	{
		Datum		values[2];
		bool		nulls[2];

		nulls[0] = false;
		values[0] = PointerGetDatum(cstring_to_text(get_undo_type_name(i)));
		nulls[1] = false;
		values[1] = Int64GetDatum(totalsize[i]);

		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}

	return (Datum) 0;
}

Datum
orioledb_get_undo_meta(PG_FUNCTION_ARGS)
{
#define UNDO_META_NATTS 14
	Datum		values[UNDO_META_NATTS];
	bool		nulls[UNDO_META_NATTS];
	TupleDesc	tupdesc;
	Tuplestorestate *tupstore;
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	MemoryContext per_query_ctx;
	MemoryContext oldcontext;
	int			i;

	orioledb_check_shmem();

	per_query_ctx = rsinfo->econtext->ecxt_per_query_memory;
	oldcontext = MemoryContextSwitchTo(per_query_ctx);

	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "return type must be a row type");

	tupstore = tuplestore_begin_heap(true, false, work_mem);
	rsinfo->returnMode = SFRM_Materialize;
	rsinfo->setResult = tupstore;
	rsinfo->setDesc = tupdesc;

	MemoryContextSwitchTo(oldcontext);

	for (i = 0; i < (int) UndoLogsCount; i++)
	{
		UndoMeta   *meta = get_undo_meta_by_type((UndoLogType) i);

		update_min_undo_locations((UndoLogType) i, false, true);

		MemSet(nulls, 0, sizeof(nulls));

		values[0] = PointerGetDatum(cstring_to_text(get_undo_type_name(i)));
		values[1] = Int64GetDatum(pg_atomic_read_u64(&meta->lastUsedLocation));
		values[2] = Int64GetDatum(pg_atomic_read_u64(&meta->advanceReservedLocation));
		values[3] = Int64GetDatum(pg_atomic_read_u64(&meta->writeInProgressLocation));
		values[4] = Int64GetDatum(pg_atomic_read_u64(&meta->writtenLocation));
		values[5] = Int64GetDatum(pg_atomic_read_u64(&meta->minProcTransactionRetainLocation));
		values[6] = Int64GetDatum(pg_atomic_read_u64(&meta->minProcRetainLocation));
		values[7] = Int64GetDatum(pg_atomic_read_u64(&meta->minProcReservedLocation));
		values[8] = Int64GetDatum(pg_atomic_read_u64(&meta->checkpointRetainStartLocation));
		values[9] = Int64GetDatum(pg_atomic_read_u64(&meta->checkpointRetainEndLocation));
		values[10] = Int64GetDatum(pg_atomic_read_u64(&meta->cleanedLocation));
		values[11] = Int64GetDatum(pg_atomic_read_u64(&meta->cleanedCheckpointStartLocation));
		values[12] = Int64GetDatum(pg_atomic_read_u64(&meta->cleanedCheckpointEndLocation));
		values[13] = Int64GetDatum(pg_atomic_read_u64(&meta->minRewindRetainLocation));

		tuplestore_putvalues(tupstore, tupdesc, values, nulls);
	}

	return (Datum) 0;
}

Datum
orioledb_get_proc_retain_undo_locations(PG_FUNCTION_ARGS)
{
#define PROC_RETAIN_NATTS 7
	Datum		values[PROC_RETAIN_NATTS];
	bool		nulls[PROC_RETAIN_NATTS];
	TupleDesc	tupdesc;
	Tuplestorestate *tupstore;
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	MemoryContext per_query_ctx;
	MemoryContext oldcontext;
	int			i,
				j;

	orioledb_check_shmem();

	per_query_ctx = rsinfo->econtext->ecxt_per_query_memory;
	oldcontext = MemoryContextSwitchTo(per_query_ctx);

	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "return type must be a row type");

	tupstore = tuplestore_begin_heap(true, false, work_mem);
	rsinfo->returnMode = SFRM_Materialize;
	rsinfo->setResult = tupstore;
	rsinfo->setDesc = tupdesc;

	MemoryContextSwitchTo(oldcontext);

	for (i = 0; i < max_procs; i++)
	{
		PGPROC	   *proc = GetPGProcByNumber(i);

		for (j = 0; j < (int) UndoLogsCount; j++)
		{
			UndoLocation reserved,
						transaction,
						snapshot;

			reserved = pg_atomic_read_u64(&oProcData[i].undoRetainLocations[j].reservedUndoLocation);
			transaction = pg_atomic_read_u64(&oProcData[i].undoRetainLocations[j].transactionUndoRetainLocation);
			snapshot = pg_atomic_read_u64(&oProcData[i].undoRetainLocations[j].snapshotRetainUndoLocation);

			/* Skip rows where all locations are InvalidUndoLocation */
			if (!UndoLocationIsValid(reserved) &&
				!UndoLocationIsValid(transaction) &&
				!UndoLocationIsValid(snapshot))
				continue;

			MemSet(nulls, 0, sizeof(nulls));

			values[0] = Int32GetDatum(proc->pid);
			values[1] = Int32GetDatum(i);
			values[2] = PointerGetDatum(cstring_to_text(get_undo_type_name(j)));
			values[3] = Int64GetDatum(reserved);
			values[4] = Int64GetDatum(transaction);
			values[5] = Int64GetDatum(snapshot);

			/* Show the effective minimum retain for this proc/type */
			{
				UndoLocation effective = InvalidUndoLocation;

				if (UndoLocationIsValid(reserved))
					effective = Min(effective, reserved);
				if (UndoLocationIsValid(transaction))
					effective = Min(effective, transaction);
				if (UndoLocationIsValid(snapshot))
					effective = Min(effective, snapshot);
				values[6] = Int64GetDatum(effective);
			}

			tuplestore_putvalues(tupstore, tupdesc, values, nulls);
		}
	}

	return (Datum) 0;
}
