/*-------------------------------------------------------------------------
 *
 * orioledb.c
 *		Main file: setup shared memory, hooks and other general-purpose
 *		routines.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/orioledb.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "orioledb.h"

#include "btree/find.h"
#include "btree/io.h"
#include "btree/io_aio.h"
#include "btree/scan.h"
#include "catalog/cic_spool.h"
#include "catalog/o_tables.h"
#include "catalog/o_sys_cache.h"
#include "catalog/sys_trees.h"
#include "checkpoint/checkpoint.h"
#include "commands/defrem.h"
#include "common/file_perm.h"
#include "indexam/handler.h"
#include "recovery/internal.h"
#include "recovery/logical.h"
#include "recovery/recovery.h"
#include "recovery/wal.h"
#include "recovery/wal_reader.h"
#include "replication/snapbuild.h"
#include "s3/control.h"
#include "s3/headers.h"
#include "s3/queue.h"
#include "s3/requests.h"
#include "s3/worker.h"
#include "storage/standby.h"
#include "tableam/bitmap_scan.h"
#include "tableam/handler.h"
#include "tableam/operations.h"
#include "tableam/scan.h"
#include "tableam/toast.h"
#include "transam/oxid.h"
#include "transam/undo.h"
#include "tuple/toast.h"
#include "utils/compress.h"
#include "utils/dsa.h"
#include "utils/guc.h"
#include "utils/memdebug.h"
#include "utils/page_pool.h"
#include "utils/stopevent.h"
#include "utils/ucm.h"
#include "workers/bgwriter.h"
#include "rewind/rewind.h"

#include "access/heapam.h"
#include "access/table.h"
#include "access/xlog_internal.h"
#include "access/xlogrecovery.h"
#include "catalog/pg_enum.h"
#include "executor/execExpr.h"
#include "funcapi.h"
#include "libpq/auth.h"
#include "miscadmin.h"
#include "optimizer/optimizer.h"
#include "optimizer/plancat.h"
#include "postmaster/autovacuum.h"
#include "postmaster/bgwriter.h"
#include "postmaster/postmaster.h"
#include "postmaster/startup.h"
#include "replication/message.h"
#include "replication/walsender.h"
#include "storage/fd.h"
#include "storage/ipc.h"
#include "storage/lwlock.h"
#include "storage/proclist.h"
#include "utils/builtins.h"
#include "utils/pg_lsn.h"
#include "utils/inval.h"
#include "utils/rangetypes.h"
#include "utils/pg_locale.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"

#include <dirent.h>
#include <sys/stat.h>
#include <sys/mman.h>

PG_MODULE_MAGIC;

static bool debug_disable_pools_limit = false;
static int	min_pool_size;
static Pointer shared_segment = NULL;
static bool shared_segment_initialized = false;
static int	free_tree_buffers_guc;
static Size free_tree_buffers_count;
static int	catalog_buffers_guc;
static Size catalog_buffers_count;
static Size main_buffers_offset;

Pointer		o_shared_buffers = NULL;
OrioleDBPageDesc *page_descs = NULL;
Page	   *local_ppool_pages = NULL;
OrioleDBPageDesc *local_ppool_page_descs = NULL;

/* Custom GUC variables */
int			orioledb_serializable_mode = O_SERIALIZABLE_TABLE_LOCK;
bool		orioledb_debug_disable_multi_insert = false;
bool		orioledb_debug_disable_toast_multi_insert = false;
bool		orioledb_debug_disable_sk_multi_insert = false;
bool		orioledb_debug_disable_downlink_fastpath = false;

static const struct config_enum_entry serializable_mode_options[] = {
	{"table_lock", O_SERIALIZABLE_TABLE_LOCK, false},
	{"error", O_SERIALIZABLE_ERROR, false},
	{"repeatable_read", O_SERIALIZABLE_REPEATABLE_READ, false},
	{NULL, 0, false}
};

static int	main_buffers_guc;
static int	undo_buffers_guc;
static int	xid_buffers_guc;
static int	rewind_buffers_guc;
static int	temp_buffers_guc;
int			max_procs;
Size		orioledb_buffers_size;
Size		orioledb_buffers_count;
Size		orioledb_temp_buffers_count;
static Size page_descs_size;
Size		undo_circular_buffer_size;
uint32		undo_buffers_count;
double		regular_block_undo_circular_buffer_fraction;
bool		undo_numa_chunks = true;
static int	undo_chunk_size_guc;
Size		undo_chunk_size;
double		system_undo_circular_buffer_fraction;
Size		xid_circular_buffer_size;
uint32		xid_buffers_count;
Size		rewind_circular_buffer_size;
uint32		rewind_buffers_count;
bool		remove_old_checkpoint_files = true;
bool		skip_unmodified_trees = true;
bool		debug_disable_bgwriter = false;
bool		use_mmap = false;
bool		use_device = false;
bool		orioledb_use_sparse_files = false;
bool		orioledb_checksums_enabled = true;
char	   *device_filename = NULL;
Pointer		mmap_data = NULL;
int			device_fd;
int			device_length_guc = 0;
Size		device_length = 0;
double		o_checkpoint_completion_ratio;
int			bgwriter_num_workers = 1;
int			max_io_concurrency = 0;
int			btree_prefetch_depth = 0;
int			btree_prefetch_buffers = -1;
ODBProcData *oProcData;
int			default_compress = InvalidOCompress;
int			default_primary_compress = InvalidOCompress;
int			default_toast_compress = InvalidOCompress;
bool		orioledb_table_description_compress = false;
char	   *max_bridge_ctid_string = NULL;
BlockNumber max_bridge_ctid_blkno = 0;
bool		orioledb_s3_mode = false;
int			s3_num_workers = 3;
int			s3_desired_size = 10000;
int			s3_queue_size_guc;
char	   *s3_host = NULL;
bool		s3_use_https = true;
char	   *s3_region = NULL;
char	   *s3_prefix = NULL;
char	   *s3_accesskey = NULL;
char	   *s3_secretkey = NULL;
char	   *s3_cainfo = NULL;
bool		enable_rewind = false;
int			rewind_max_time = 0;
int			rewind_max_transactions = 0;
int			logical_xid_buffers_guc = 64;
bool		safe_recovery_guc = false;
int			safe_recovery_buf_size_guc = 262144;	/* 256 MB in KB */
int			safe_recovery_log_per_xact_guc = 100;
bool		orioledb_strict_mode = false;
XLogRecPtr	replay_until_lsn = InvalidXLogRecPtr;
static char *replay_until_lsn_string;
#ifdef IS_DEV
int			debug_modify_panic_reloid_guc = 0;
XLogRecPtr	debug_recovery_crash_lsn = InvalidXLogRecPtr;
static char *debug_recovery_crash_lsn_string;
int			debug_commit_window_ms = 0;
bool		debug_checkpoint_error = false;
int			debug_undo_numa_nodes = 0;
int			debug_rewind_crash_after_rows = 0;
bool		debug_rewind_keys_fail = false;
#endif

/* For page eviction/read checkpoint test only */
uint32		min_read_page_checkpoint = UINT32_MAX;
uint32		max_read_page_checkpoint = 0;

/* Previous values of hooks to chain call them */
static shmem_startup_hook_type prev_shmem_startup_hook = NULL;
static void (*prev_shmem_request_hook) (void) = NULL;
static base_init_startup_hook_type prev_base_init_startup_hook = NULL;
static get_relation_info_hook_type prev_get_relation_info_hook = NULL;
database_size_hook_type prev_database_size_hook = NULL;
static ReindexConcurrentlySkipHook_type prev_reindex_concurrently_skip_hook = NULL;
static AcceptInvalidationMessagesHookType prev_AcceptInvalidationMessagesHook = NULL;

#if PG_VERSION_NUM < 180000
static skip_tree_height_hook_type prev_skip_tree_height_hook = NULL;
#endif

CheckPoint_hook_type next_CheckPoint_hook = NULL;
static bool o_newlocale_from_collation(void);

/*
 * Temporary memory context for BTree operations. Helps us to avoid
 * excessive code complexity.
 */
MemoryContext btree_insert_context = NULL;

/*
 * Memory context for btree sequential scans.  Scans needs to survive till
 * seq_scans_cleanup().
 */
MemoryContext btree_seqscan_context = NULL;

static OPagePool page_pools[OPagePoolTypesCount];
LocalPagePool local_ppool;

static size_t page_pools_size[OPagePoolTypesCount];

static void o_base_init_startup_hook(void);
static Size o_proc_shmem_needs(void);
static void o_proc_shmem_init(Pointer ptr, bool found);
static Size ppools_shmem_needs(void);
static void ppools_shmem_init(Pointer ptr, bool found);

typedef struct
{
	Size		(*shmem_size) (void);
	void		(*shmem_init) (Pointer ptr, bool found);
} ShmemItem;

/*
 * checkpoint_shmem_init() should be before recovery_shmem_init().
 * See recovery_shmem_init() for description.
 */
static ShmemItem shmemItems[] = {
	{btree_io_shmem_needs, btree_io_shmem_init},
	{page_state_shmem_needs, page_state_shmem_init},
	{oxid_shmem_needs, oxid_init_shmem},
	{sys_trees_shmem_needs, sys_trees_shmem_init},
	{StopEventShmemSize, StopEventShmemInit},
	{undo_shmem_needs, undo_shmem_init},
	{checkpoint_shmem_size, checkpoint_shmem_init},
	{recovery_shmem_needs, recovery_shmem_init},
	{o_proc_shmem_needs, o_proc_shmem_init},
	{ppools_shmem_needs, ppools_shmem_init},
	{btree_scan_shmem_needs, btree_scan_init_shmem},
	{s3_queue_shmem_needs, s3_queue_init_shmem},
	{s3_workers_shmem_needs, s3_workers_init_shmem},
	{s3_headers_shmem_needs, s3_headers_shmem_init},
	{rewind_shmem_needs, rewind_init_shmem},
#if PG_VERSION_NUM >= 180000
	{btree_prefetch_shmem_needs, btree_prefetch_shmem_init},
#endif
};


static Size orioledb_memsize(void);
static void orioledb_shmem_request(void);
static void orioledb_shmem_startup(void);
static void orioledb_AcceptInvalidationMessagesHook(void);
static void orioledb_usercache_hook(Datum arg, Oid arg1, Oid arg2, Oid arg3);
static void orioledb_error_cleanup_hook(void);
static void orioledb_get_relation_info_hook(PlannerInfo *root,
											Oid relationObjectId,
											bool inhparent,
											RelOptInfo *rel);
#if PG_VERSION_NUM < 180000
static bool orioledb_skip_tree_height_hook(Relation indexRelation);
#endif
static void orioledb_get_running_transactions_extension(RunningTransactionsExtension *extension);
static void orioledb_wait_snapshot(RunningTransactionsExtension *extension);

static bool check_debug_max_bridge_ctid(char **newval, void **extra, GucSource source);
static void assign_debug_max_bridge_ctid(const char *newval, void *extra);

PG_FUNCTION_INFO_V1(orioledb_page_stats);
PG_FUNCTION_INFO_V1(orioledb_print_pool_pages);
PG_FUNCTION_INFO_V1(orioledb_version);
PG_FUNCTION_INFO_V1(orioledb_commit_hash);
PG_FUNCTION_INFO_V1(orioledb_ucm_check);
PG_FUNCTION_INFO_V1(orioledb_parallel_debug_start);
PG_FUNCTION_INFO_V1(orioledb_parallel_debug_stop);

#ifdef IS_DEV
typedef struct WalDescCtx
{
	StringInfo	buf;

} WalDescCtx;

static WalParseResult
wal_desc_check_version(const WalReaderState *r)
{
	Assert(r);

	if (r->container.version > ORIOLEDB_WAL_VERSION)
	{
		/* WAL from future version */
		return WALPARSE_BAD_VERSION;
	}

	return WALPARSE_OK;
}

static WalParseResult
wal_desc_on_record(WalReaderState *r, WalRecord *rec)
{
	WalDescCtx *ctx = (WalDescCtx *) r->ctx;

	Assert(ctx);
	Assert(rec);

	appendStringInfo(ctx->buf, " %s", wal_type_name(rec->type));

	switch (rec->type)
	{
		case WAL_REC_XID:
			appendStringInfo(ctx->buf, " (%lu %u %u);", rec->oxid, rec->logicalXid, rec->heapXid);
			break;
		case WAL_REC_COMMIT:
		case WAL_REC_ROLLBACK:
			appendStringInfo(ctx->buf, " (%lu %u %u - xmin %lu csn %lu);",
							 rec->oxid, rec->logicalXid, rec->heapXid,
							 rec->u.finish.xmin, rec->u.finish.csn);
			break;
		case WAL_REC_RELATION:
			appendStringInfo(ctx->buf, " ([ %u %u %u ] treeType %u);",
							 rec->oids.datoid, rec->oids.reloid, rec->oids.relnode,
							 rec->u.relation.treeType);
			break;
		case WAL_REC_INSERT:
		case WAL_REC_UPDATE:
		case WAL_REC_DELETE:
		case WAL_REC_REINSERT:
		case WAL_REC_UPDATE_PARTIAL:
			appendStringInfo(ctx->buf, " ([ %u %u %u ]);",
							 rec->oids.datoid, rec->oids.reloid, rec->oids.relnode);
			break;
		case WAL_REC_SAVEPOINT:
			appendStringInfo(ctx->buf, " (lxid %u parent lxid %u subid %u);",
							 rec->logicalXid, rec->u.savepoint.parentLogicalXid, rec->u.savepoint.parentSubid);
			break;
		case WAL_REC_ROLLBACK_TO_SAVEPOINT:
			appendStringInfo(ctx->buf, " (lxid %u parent subid %u xmin %lu csn %lu);",
							 rec->logicalXid, rec->u.rb_to_sp.parentSubid, rec->u.rb_to_sp.xmin, rec->u.rb_to_sp.csn);
			break;
		case WAL_REC_SUBXACT_ABORT:
			appendStringInfo(ctx->buf, " (lxid %u);",
							 rec->u.subxact_abort.logicalXid);
			break;
		case WAL_REC_JOINT_COMMIT:
			appendStringInfo(ctx->buf, " (xmin %lu xid %u csn %lu%s);",
							 rec->u.joint_commit.xmin, rec->u.joint_commit.xid,
							 rec->u.joint_commit.csn,
							 rec->u.joint_commit.subTransaction ? " subxact" : "");
			break;
		case WAL_REC_TRUNCATE:
			appendStringInfo(ctx->buf, " ([ %u %u %u ]);",
							 rec->u.truncate.oids.datoid, rec->u.truncate.oids.reloid, rec->u.truncate.oids.relnode);
			break;
		case WAL_REC_CIC_WRITERS_DIRECT:
		case WAL_REC_CIC_DRAIN_BARRIER:
		case WAL_REC_CIC_INDEX_VALID:
			appendStringInfo(ctx->buf, " (idx [ %u %u %u ] tbl [ %u %u %u ] v%u);",
							 rec->oids.datoid, rec->oids.reloid, rec->oids.relnode,
							 rec->u.cic_phase.tableOids.datoid,
							 rec->u.cic_phase.tableOids.reloid,
							 rec->u.cic_phase.tableOids.relnode,
							 rec->u.cic_phase.indexVersion);
			break;
		case WAL_REC_SWITCH_LOGICAL_XID:
			appendStringInfo(ctx->buf, " (%u %u);", rec->u.swxid.topXid, rec->u.swxid.subXid);
			break;
		default:
			appendStringInfo(ctx->buf, ";");
			break;
	}
	return WALPARSE_OK;
}

/*
 * Minimal on_record callback for the WAL parse test helper: accept every
 * delivered record without touching its fields.
 */
static WalParseResult
test_wal_on_record(WalReaderState *r, WalRecord *rec)
{
	return WALPARSE_OK;
}

PG_FUNCTION_INFO_V1(orioledb_test_wal_parse_relation);

/*
 * Test-only (IS_DEV): feed a hand-built WAL container holding a single
 * WAL_REC_RELATION record to wal_parse_container() and return the parse
 * result as text.  This exercises the relnode bounds check in
 * wal_parse_rec_relation() without needing a running recovery stream.
 *
 * A forged container is assembled with version = ORIOLEDB_WAL_VERSION,
 * no flags, and one RELATION record whose (datoid, relnode) come from
 * the caller.  When datoid == SYS_TREES_DATOID and relnode is outside
 * 1..SYS_TREES_NUM, the parser must reject it with WALPARSE_BAD_TYPE
 * instead of accepting an out-of-range system-tree number that would
 * index fixed arrays out of bounds.
 */
Datum
orioledb_test_wal_parse_relation(PG_FUNCTION_ARGS)
{
	Oid			datoid = PG_GETARG_OID(0);
	Oid			relnode = PG_GETARG_OID(1);
	StringInfoData buf;
	WalReaderState r;
	WalParseResult st;
	const char *result_name;

	uint16		version = ORIOLEDB_WAL_VERSION;
	uint8		flags = 0;
	uint8		rec_type = WAL_REC_RELATION;
	uint8		tree_type = 0;
	Oid			reloid = relnode;
	OXid		xmin = 0;
	CommitSeqNo csn = COMMITSEQNO_FROZEN;
	CommandId	cid = 0;
	uint32		rel_version = 0;
	uint32		base_version = 0;
	Oid			spcoid = 0;

	initStringInfo(&buf);

	/* Container header: version + flags */
	appendBinaryStringInfo(&buf, (char *) &version, sizeof(version));
	appendBinaryStringInfo(&buf, (char *) &flags, sizeof(flags));

	/* Record tag */
	appendBinaryStringInfo(&buf, (char *) &rec_type, sizeof(rec_type));

	/*
	 * WAL_REC_RELATION payload (layout since ORIOLEDB_WAL_VERSION >= 17).
	 * WR_PARSE() copies raw bytes via memcpy, so field order must match
	 * wal_parse_rec_relation() exactly.
	 */
	appendBinaryStringInfo(&buf, (char *) &tree_type, sizeof(tree_type));
	appendBinaryStringInfo(&buf, (char *) &datoid, sizeof(datoid));
	appendBinaryStringInfo(&buf, (char *) &reloid, sizeof(reloid));
	appendBinaryStringInfo(&buf, (char *) &relnode, sizeof(relnode));
	appendBinaryStringInfo(&buf, (char *) &xmin, sizeof(xmin));
	appendBinaryStringInfo(&buf, (char *) &csn, sizeof(csn));
	appendBinaryStringInfo(&buf, (char *) &cid, sizeof(cid));
	appendBinaryStringInfo(&buf, (char *) &rel_version, sizeof(rel_version));
	appendBinaryStringInfo(&buf, (char *) &base_version, sizeof(base_version));
	/* spcoid (since ORIOLEDB_REL_TABLESPACE_WAL_VERSION) */
	appendBinaryStringInfo(&buf, (char *) &spcoid, sizeof(spcoid));

	memset(&r, 0, sizeof(r));
	r.start = (Pointer) buf.data;
	r.end = (Pointer) (buf.data + buf.len);
	r.ptr = (Pointer) buf.data;
	r.on_record = test_wal_on_record;

	st = wal_parse_container(&r, false);

	switch (st)
	{
		case WALPARSE_OK:
			result_name = "ok";
			break;
		case WALPARSE_STOP:
			result_name = "stop";
			break;
		case WALPARSE_EOF:
			result_name = "eof";
			break;
		case WALPARSE_BAD_TYPE:
			result_name = "bad_type";
			break;
		case WALPARSE_BAD_VERSION:
			result_name = "bad_version";
			break;
		default:
			result_name = "unknown";
			break;
	}

	PG_RETURN_TEXT_P(cstring_to_text(result_name));
}
#endif

static void
orioledb_rm_desc(StringInfo buf, XLogReaderState *record)
{
	if ((XLogRecGetInfo(record) & ~XLR_INFO_MASK) == ORIOLEDB_XLOG_REWIND_KEYS)
		rewind_keys_desc(buf, record);
#ifdef IS_DEV
	else
	{
		Pointer		startPtr = (Pointer) XLogRecGetData(record);
		Pointer		endPtr = startPtr + XLogRecGetDataLen(record);
		WalDescCtx	dctx;
		WalReaderState r;
		WalParseResult st;

		/*
		 * Redo error context callbacks can run right after an error was
		 * caught.  When only orioledb.so is built with ASAN, the longjmp of
		 * that error leaves the redzones of the frames it skipped, and these
		 * locals can land on them.
		 */
		ASAN_UNPOISON_MEMORY_REGION(&dctx, sizeof(dctx));
		ASAN_UNPOISON_MEMORY_REGION(&r, sizeof(r));

		memset(&dctx, 0, sizeof(dctx));
		dctx.buf = buf;

		memset(&r, 0, sizeof(r));
		r.start = startPtr;
		r.end = endPtr;
		r.ptr = startPtr;
		/* Consumer */
		r.ctx = &dctx;
		r.check_version = wal_desc_check_version;
		r.on_container = NULL;
		r.on_record = wal_desc_on_record;

		st = wal_parse_container(&r, false);

		if (st != WALPARSE_OK)
			appendStringInfo(buf, " [PARSE ERROR %d]", (int) st);
	}
#endif
}

static const char *
orioledb_rm_identify(uint8 info)
{
	if ((info & ~XLR_INFO_MASK) == ORIOLEDB_XLOG_REWIND_KEYS)
		return "OrioleDB rewind keys";
	return "OrioleDB WAL container";
}

static void
o_recovery_shutdown_hook(void)
{
	o_recovery_finish_hook(false);
}

static void
o_recovery_cleanup(void)
{
	*was_in_recovery = true;
	o_recovery_finish_hook(true);
	cic_spool_cleanup_orphans();
}

static RmgrData rmgr =
{
	.rm_name = "OrioleDB resource manager",
	.rm_startup = o_recovery_start_hook,
	.rm_cleanup = o_recovery_cleanup,
	.rm_redo = orioledb_redo,
	.rm_desc = orioledb_rm_desc,
	.rm_identify = orioledb_rm_identify,
	.rm_mask = NULL,
	.rm_decode = orioledb_decode
};

/*
 * Raises the size of a shared page pool to the minimum, with a warning as the
 * server starts.
 */
static void
raise_pool_size(const char *name, int *newval)
{
	if (*newval >= min_pool_size || debug_disable_pools_limit)
		return;

	/* A reload checks the setting again in every process: don't repeat */
	if (process_shared_preload_libraries_in_progress && !IsUnderPostmaster)
		ereport(WARNING,
				errmsg("\"%s\" is raised from %d kB to %d kB",
					   name, *newval * (BLCKSZ / 1024),
					   min_pool_size * (BLCKSZ / 1024)),
				errdetail("A page pool has to hold what %d processes can reserve at once.",
						  max_procs));
	*newval = min_pool_size;
}

static bool
check_main_buffers(int *newval, void **extra, GucSource source)
{
	raise_pool_size("orioledb.main_buffers", newval);
	return true;
}

static bool
check_free_tree_buffers(int *newval, void **extra, GucSource source)
{
	raise_pool_size("orioledb.free_tree_buffers", newval);
	return true;
}

static bool
check_catalog_buffers(int *newval, void **extra, GucSource source)
{
	raise_pool_size("orioledb.catalog_buffers", newval);
	return true;
}

static bool
orioledb_enable_s3_check_hook(bool *newval, void **extra, GucSource source)
{
#ifndef IS_DEV
	if (*newval)
	{
		ereport(WARNING,
				errmsg("orioledb.s3_mode is only available in development builds (IS_DEV=1), ignoring"));
		*newval = false;
	}
#endif
	return true;
}

static bool
orioledb_enable_rewind_check_hook(bool *newval, void **extra, GucSource source)
{
#ifndef IS_DEV
	if (*newval)
	{
		ereport(WARNING,
				errmsg("orioledb.enable_rewind is only available in development builds (IS_DEV=1), ignoring"));
		*newval = false;
	}
/*
	 * We currently do not support restarting PG instance from within the
	 * extension on certain systems.
	 */
#elif defined(WIN32)
	if (*newval)
	{
		ereport(WARNING,
				errmsg("orioledb.enable_rewind is not supported on Windows, ignoring"));
		*newval = false;
	}
#elif !defined(HAVE_SETSID)
	if (*newval)
	{
		ereport(WARNING,
				errmsg("orioledb.enable_rewind is not supported on systems without setsid(2), ignoring"));
		*newval = false;
	}
#endif
	return true;
}


/*
 * GUC check_hook for orioledb.replay_until_lsn
 */
static bool
orioledb_replay_until_lsn_check_hook(char **newval, void **extra, GucSource source)
{
	if (strcmp(*newval, "") != 0)
	{
		XLogRecPtr	lsn;
		XLogRecPtr *myextra;
		bool		have_error = false;

		lsn = pg_lsn_in_internal(*newval, &have_error);
		if (have_error)
			return false;

		myextra = (XLogRecPtr *) guc_malloc(ERROR, sizeof(XLogRecPtr));
		*myextra = lsn;
		*extra = (void *) myextra;
	}
	return true;
}

static void
orioledb_replay_until_lsn_assign_hook(const char *newval, void *extra)
{
	if (newval && strcmp(newval, "") != 0)
		replay_until_lsn = *((XLogRecPtr *) extra);
}

#ifdef IS_DEV
/*
 * GUC check_hook for orioledb.debug_recovery_crash_lsn
 */
static bool
orioledb_debug_recovery_crash_lsn_check_hook(char **newval, void **extra,
											 GucSource source)
{
	if (strcmp(*newval, "") != 0)
	{
		XLogRecPtr	lsn;
		XLogRecPtr *myextra;
		bool		have_error = false;

		lsn = pg_lsn_in_internal(*newval, &have_error);
		if (have_error)
			return false;

		myextra = (XLogRecPtr *) guc_malloc(ERROR, sizeof(XLogRecPtr));
		*myextra = lsn;
		*extra = (void *) myextra;
	}
	return true;
}

static void
orioledb_debug_recovery_crash_lsn_assign_hook(const char *newval, void *extra)
{
	if (newval && strcmp(newval, "") != 0)
		debug_recovery_crash_lsn = *((XLogRecPtr *) extra);
}
#endif							/* IS_DEV */

void
_PG_init(void)
{
	Size		main_buffers_count;
	int			i;

	if (!process_shared_preload_libraries_in_progress)
		return;

	o_install_slot_retain_hook();
	o_install_decoding_startup_hook();

	o_verify_dir_exists_or_create(pstrdup(ORIOLEDB_DATA_DIR), NULL, NULL);
	o_verify_dir_exists_or_create(pstrdup(ORIOLEDB_UNDO_DIR), NULL, NULL);
	o_verify_dir_exists_or_create(psprintf("%s/1", ORIOLEDB_DATA_DIR), NULL, NULL);

	/* See InitializeMaxBackends(), InitProcGlobal() */
#if PG_VERSION_NUM >= 180000
	max_procs = MaxConnections + autovacuum_worker_slots + 1 +
		max_worker_processes + max_wal_senders + NUM_SPECIAL_WORKER_PROCS + NUM_AUXILIARY_PROCS;
#elif PG_VERSION_NUM >= 170000
	max_procs = MaxConnections + autovacuum_max_workers + 1 +
		max_worker_processes + max_wal_senders + NUM_SPECIAL_WORKER_PROCS + NUM_AUXILIARY_PROCS;
#else
	max_procs = MaxConnections + autovacuum_max_workers + 2 +
		max_worker_processes + max_wal_senders + NUM_AUXILIARY_PROCS;
#endif

	/* Every process might hold its largest reservation at the same time */
	min_pool_size = (int) Min((Size) INT_MAX,
							  ((Size) PPOOL_MIN_SIZE +
							   (Size) max_procs * PPOOL_MAX_RESERVED_PAGES) *
							  ORIOLEDB_BLCKSZ / BLCKSZ);

	DefineCustomBoolVariable("orioledb.debug_disable_pools_limit",
							 "Disables pools minimal limit for debug.",
							 NULL,
							 &debug_disable_pools_limit,
							 false,
							 PGC_POSTMASTER,
							 0,
							 NULL,
							 NULL,
							 NULL);

	DefineCustomEnumVariable("orioledb.serializable",
							 "How OrioleDB handles SERIALIZABLE isolation.",
							 "table_lock acquires a coarse ExclusiveLock per touched relation; "
							 "error rejects SERIALIZABLE transactions; "
							 "repeatable_read silently downgrades them to REPEATABLE READ.",
							 &orioledb_serializable_mode,
							 O_SERIALIZABLE_TABLE_LOCK,
							 serializable_mode_options,
							 PGC_USERSET,
							 0,
							 NULL,
							 NULL,
							 NULL);

	DefineCustomBoolVariable("orioledb.debug_disable_multi_insert",
							 "Disable the batched same-leaf primary insert path.",
							 NULL,
							 &orioledb_debug_disable_multi_insert,
							 false,
							 PGC_USERSET,
							 0,
							 NULL,
							 NULL,
							 NULL);

	DefineCustomBoolVariable("orioledb.debug_disable_toast_multi_insert",
							 "Disable the batched TOAST insert path.",
							 NULL,
							 &orioledb_debug_disable_toast_multi_insert,
							 false,
							 PGC_USERSET,
							 0,
							 NULL,
							 NULL,
							 NULL);

	DefineCustomBoolVariable("orioledb.debug_disable_sk_multi_insert",
							 "Disable the batched secondary-index insert path.",
							 NULL,
							 &orioledb_debug_disable_sk_multi_insert,
							 false,
							 PGC_USERSET,
							 0,
							 NULL,
							 NULL,
							 NULL);

	DefineCustomIntVariable("orioledb.main_buffers",
							"Size of orioledb engine shared buffers for main data.",
							NULL,
							&main_buffers_guc,
							Max(8192, min_pool_size),
							1,
							INT_MAX,
							PGC_POSTMASTER,
							GUC_UNIT_BLOCKS,
							check_main_buffers,
							NULL,
							NULL);

	DefineCustomIntVariable("orioledb.free_tree_buffers",
							"Size of orioledb engine shared buffers for free extents BTrees.",
							NULL,
							&free_tree_buffers_guc,
							min_pool_size,
							1,
							INT_MAX,
							PGC_POSTMASTER,
							GUC_UNIT_BLOCKS,
							check_free_tree_buffers,
							NULL,
							NULL);

	DefineCustomIntVariable("orioledb.catalog_buffers",
							"Size of orioledb engine shared buffers for catalog BTrees.",
							NULL,
							&catalog_buffers_guc,
							min_pool_size,
							1,
							INT_MAX,
							PGC_POSTMASTER,
							GUC_UNIT_BLOCKS,
							check_catalog_buffers,
							NULL,
							NULL);

	DefineCustomIntVariable("orioledb.undo_buffers",
							"Size of orioledb engine undo log buffers.",
							"Each undo type's circular buffer is at least "
							"max_procs * 2 * O_MAX_UNDO_RECORD_SIZE bytes, so "
							"the actual buffer at startup may be larger than "
							"what this GUC requested when max_procs is high.",
							&undo_buffers_guc,
							Max(128, 16 * max_procs),
							16 * max_procs,
							INT_MAX,
							PGC_POSTMASTER,
							GUC_UNIT_BLOCKS,
							NULL,
							NULL,
							NULL);

	DefineCustomIntVariable("orioledb.temp_buffers",
							"Size of orioledb engine buffers for temporary tables.",
							NULL,
							&temp_buffers_guc,
							PPOOL_MIN_SIZE * 8,
							debug_disable_pools_limit ? 1 : PPOOL_MIN_SIZE,
							INT_MAX,
							PGC_POSTMASTER,
							GUC_UNIT_BLOCKS,
							NULL,
							NULL,
							NULL);


	DefineCustomBoolVariable("orioledb.undo_numa_chunks",
							 "Hand out row-level undo in chunks per NUMA node.",
							 NULL,
							 &undo_numa_chunks,
							 true,
							 PGC_POSTMASTER,
							 0,
							 NULL,
							 NULL,
							 NULL);

	DefineCustomIntVariable("orioledb.undo_chunk_size",
							"Size of the row-level undo chunks handed out per NUMA node.",
							NULL,
							&undo_chunk_size_guc,
							64,
							8,
							1024 * 1024,
							PGC_POSTMASTER,
							GUC_UNIT_KB,
							NULL,
							NULL,
							NULL);

	DefineCustomRealVariable("orioledb.regular_block_undo_circular_buffer_fraction",
							 "Fraction of circular buffer for block-level undo of regular tables.",
							 NULL,
							 &regular_block_undo_circular_buffer_fraction,
							 0.45,
							 0.05,
							 0.95,
							 PGC_POSTMASTER,
							 0,
							 NULL,
							 NULL,
							 NULL);

	DefineCustomRealVariable("orioledb.system_undo_circular_buffer_fraction",
							 "Fraction of circular buffer for undo of system trees.",
							 NULL,
							 &system_undo_circular_buffer_fraction,
							 0.10,
							 0.05,
							 0.95,
							 PGC_POSTMASTER,
							 0,
							 NULL,
							 NULL,
							 NULL);

	DefineCustomIntVariable("orioledb.xid_buffers",
							"Size of orioledb engine xid buffers.",
							NULL,
							&xid_buffers_guc,
							128,
							128,
							INT_MAX,
							PGC_POSTMASTER,
							GUC_UNIT_BLOCKS,
							NULL,
							NULL,
							NULL);

	DefineCustomIntVariable("orioledb.rewind_buffers",
							"Size of orioledb engine rewind buffers.",
							NULL,
							&rewind_buffers_guc,
							128,
							6,
							INT_MAX,
							PGC_POSTMASTER,
							GUC_UNIT_BLOCKS,
							NULL,
							NULL,
							NULL);

	DefineCustomBoolVariable("orioledb.debug_disable_downlink_fastpath",
							 "Disable the fastpath downlink search.",
							 "Debug switch.  When on, find_page() descends "
							 "level by level instead of jumping straight to "
							 "a cached downlink.  A descent that takes the "
							 "fastpath reads leaves without their hikeys "
							 "chunk and passes no downlink stop events, so a "
							 "test that needs either has to turn the "
							 "fastpath off.",
							 &orioledb_debug_disable_downlink_fastpath,
							 false,
							 PGC_USERSET,
							 0,
							 NULL,
							 NULL,
							 NULL);

	DefineCustomBoolVariable("orioledb.enable_stopevents",
							 "Enable stop events.",
							 NULL,
							 &enable_stopevents,
							 false,
							 PGC_SUSET,
							 0,
							 NULL,
							 NULL,
							 NULL);

	DefineCustomBoolVariable("orioledb.trace_stopevents",
							 "Trace all the stop events to the system log.",
							 NULL,
							 &trace_stopevents,
							 false,
							 PGC_SUSET,
							 0,
							 NULL,
							 NULL,
							 NULL);

	DefineCustomBoolVariable("orioledb.remove_old_checkpoint_files",
							 "Remove temporary *.tmp and *.map files after checkpoint.",
							 NULL,
							 &remove_old_checkpoint_files,
							 true,
							 PGC_POSTMASTER,
							 0,
							 NULL,
							 NULL,
							 NULL);

	DefineCustomBoolVariable("orioledb.skip_unmodified_trees",
							 "Skip reading of unmodified trees during checkpointing.",
							 NULL,
							 &skip_unmodified_trees,
							 true,
							 PGC_POSTMASTER,
							 0,
							 NULL,
							 NULL,
							 NULL);

	DefineCustomBoolVariable("orioledb.debug_disable_bgwriter",
							 "Disables bgwriter for debug.",
							 NULL,
							 &debug_disable_bgwriter,
							 false,
							 PGC_POSTMASTER,
							 0,
							 NULL,
							 NULL,
							 NULL);

	DefineCustomIntVariable("orioledb.recovery_queue_size",
							"Size of orioledb recovery queue per worker.",
							NULL,
							&recovery_queue_size_guc,
							1024,
							512,
							MAX_KILOBYTES,
							PGC_POSTMASTER,
							GUC_UNIT_KB,
							NULL,
							NULL,
							NULL);

	DefineCustomIntVariable("orioledb.recovery_pool_size",
							"Sets the number of recovery workers.",
							NULL,
							&recovery_pool_size_guc,
							3,
							1,
							128,
							PGC_POSTMASTER,
							0,
							NULL,
							NULL,
							NULL);

	DefineCustomIntVariable("orioledb.recovery_idx_pool_size",
							"Sets the number of recovery index build workers.",
							NULL,
							&recovery_idx_pool_size_guc,
							3,
							1,
							128,
							PGC_POSTMASTER,
							0,
							NULL,
							NULL,
							NULL);

	DefineCustomIntVariable("orioledb.logical_xid_buffers",
							"Size of shared memory buffers for subtransaction logical XIDs.",
							NULL,
							&logical_xid_buffers_guc,
							64,
							1,
							1024,
							PGC_POSTMASTER,
							GUC_UNIT_BLOCKS,
							NULL,
							NULL,
							NULL);

	DefineCustomBoolVariable("orioledb.safe_recovery",
							 "Defer applying OrioleDB WAL records until COMMIT is observed.",
							 "When on, recovery buffers per-OXID records and applies them "
							 "only after a COMMIT (or joint commit) is seen. Operations "
							 "from transactions that never commit are skipped and LOGged. "
							 "Use this to recover from a crash loop where the legacy "
							 "redo path re-applies abandoned modifies.",
							 &safe_recovery_guc,
							 false,
							 PGC_POSTMASTER,
							 0,
							 NULL,
							 NULL,
							 NULL);

	DefineCustomIntVariable("orioledb.safe_recovery_buf_size",
							"In-memory cap for safe recovery per-OXID buffers.",
							"When the total bytes buffered exceed this limit, the "
							"largest buffer is spilled to a file under "
							"orioledb_data/safe_recovery/ until the limit is satisfied.",
							&safe_recovery_buf_size_guc,
							262144, /* 256 MB */
							1024,	/* 1 MB lower bound */
							MAX_KILOBYTES,
							PGC_POSTMASTER,
							GUC_UNIT_KB,
							NULL,
							NULL,
							NULL);

	DefineCustomIntVariable("orioledb.safe_recovery_log_per_xact",
							"Max per-record LOG lines emitted for one rejected transaction.",
							"Set to 0 to log only a summary line per rejected oxid.",
							&safe_recovery_log_per_xact_guc,
							100,
							0,
							INT_MAX,
							PGC_POSTMASTER,
							0,
							NULL,
							NULL,
							NULL);

#ifdef IS_DEV

	/*
	 * Test hook: when set to a non-zero reloid, a modify of that tree
	 * replayed by recovery panics.  Used by test/t/safe_recovery_test.py to
	 * reproduce the crash loop the safe recovery feature targets.
	 */
	DefineCustomIntVariable("orioledb.debug_modify_panic_reloid",
							"PANIC when recovery replays a modify of this pg_class oid.",
							"For tests of a crash loop in recovery.  Set to 0 to"
							" disable.  Never set this on a real cluster.",
							&debug_modify_panic_reloid_guc,
							0,
							0,
							INT_MAX,
							PGC_SIGHUP,
							0,
							NULL,
							NULL,
							NULL);
#endif

	/*
	 * This variable added because we need values less than minimum value of
	 * checkpoint_timeout(30s) for tests.
	 */
	DefineCustomIntVariable("orioledb.debug_checkpoint_timeout",
							"Sets the maximum time between automatic WAL checkpoints.",
							NULL,
							&CheckPointTimeout,
							CheckPointTimeout,
							1,
							86400,
							PGC_POSTMASTER,
							GUC_UNIT_S,
							NULL,
							NULL,
							NULL);

	/*
	 * How much time orioledb checkpoint can take relative to PostgreSQL
	 * checkpoint.
	 */
	DefineCustomRealVariable("orioledb.checkpoint_completion_ratio",
							 "ratio of orioledb checkpoint to postgres checkpoint.",
							 NULL,
							 &o_checkpoint_completion_ratio,
							 0.5,
							 0.0,
							 1.0,
							 PGC_POSTMASTER,
							 0,
							 NULL,
							 NULL,
							 NULL);

	DefineCustomIntVariable("orioledb.bgwriter_num_workers",
							"Number of background writers.",
							NULL,
							&bgwriter_num_workers,
							1,
							1,
							MAX_BACKENDS,
							PGC_POSTMASTER,
							0,
							NULL,
							NULL,
							NULL);

	DefineCustomIntVariable("orioledb.max_io_concurrency",
							"Number of maximum concurrent IO operations.",
							NULL,
							&max_io_concurrency,
							0,
							0,
							INT_MAX,
							PGC_POSTMASTER,
							0,
							NULL,
							NULL,
							NULL);

	DefineCustomIntVariable("orioledb.btree_prefetch_depth",
							"Number of leaf pages prefetched ahead during a "
							"btree sequential scan.  Zero disables the "
							"streaming-read prefetch path.",
							NULL,
							&btree_prefetch_depth,
							0,
							0,
							1024,
							PGC_USERSET,
							0,
							NULL,
							NULL,
							NULL);

	DefineCustomIntVariable("orioledb.btree_prefetch_buffers",
							"Number of shared buffers for prefetched leaf pages "
							"with io_method = worker.",
							"An io worker can only read into shared memory.  "
							"With other io methods no buffers are allocated.  "
							"-1 allocates 1024 if orioledb.btree_prefetch_depth "
							"is set at startup, otherwise none.",
							&btree_prefetch_buffers,
							-1,
							-1,
							65536,
							PGC_POSTMASTER,
							0,
							NULL,
							NULL,
							NULL);

	DefineCustomBoolVariable("orioledb.use_mmap",
							 "Store data in the mmap'ed file.",
							 NULL,
							 &use_mmap,
							 false,
							 PGC_POSTMASTER,
							 0,
							 NULL,
							 NULL,
							 NULL);

	DefineCustomStringVariable("orioledb.device_filename",
							   "Data file for mmap.",
							   NULL,
							   &device_filename,
							   NULL,
							   PGC_POSTMASTER,
							   0,
							   NULL,
							   NULL,
							   NULL);

	DefineCustomIntVariable("orioledb.device_length",
							"Size of mmap.",
							NULL,
							&device_length_guc,
							0,
							0,
							INT_MAX,
							PGC_POSTMASTER,
							GUC_UNIT_BLOCKS,
							NULL,
							NULL,
							NULL);

	DefineCustomIntVariable("orioledb.default_compress",
							"Default compression level.",
							NULL,
							&default_compress,
							-1,
							-1,
							o_compress_max_lvl(),
							PGC_USERSET,
							0,
							NULL,
							NULL,
							NULL);

	DefineCustomIntVariable("orioledb.default_primary_compress",
							"Default compression level of primary index.",
							NULL,
							&default_primary_compress,
							-1,
							-1,
							o_compress_max_lvl(),
							PGC_USERSET,
							0,
							NULL,
							NULL,
							NULL);

	DefineCustomIntVariable("orioledb.default_toast_compress",
							"Default compression level of TOAST.",
							NULL,
							&default_toast_compress,
							-1,
							-1,
							o_compress_max_lvl(),
							PGC_USERSET,
							0,
							NULL,
							NULL,
							NULL);

	DefineCustomBoolVariable("orioledb.table_description_compress",
							 "Display compression column in "
							 "orioledb_table_description",
							 NULL,
							 &orioledb_table_description_compress,
							 false,
							 PGC_USERSET,
							 0,
							 NULL,
							 NULL,
							 NULL);

	DefineCustomBoolVariable("orioledb.use_sparse_files",
							 "Punch sparse file holes for free blocks",
							 NULL,
							 &orioledb_use_sparse_files,
							 false,
							 PGC_POSTMASTER,
							 0,
							 NULL,
							 NULL,
							 NULL);

	/*
	 * Read-only and currently always on.
	 */
	DefineCustomBoolVariable("orioledb.checksums_enabled",
							 "Shows whether OrioleDB page checksums are enabled.",
							 NULL,
							 &orioledb_checksums_enabled,
							 true,
							 PGC_INTERNAL,
							 GUC_NOT_IN_SAMPLE,
							 NULL,
							 NULL,
							 NULL);
	DefineCustomStringVariable("orioledb.debug_max_bridge_ctid_blkno",
							   "Sets maximum value for bridge ctid for its overflow testing",
							   NULL,
							   &max_bridge_ctid_string,
							   "",
							   PGC_POSTMASTER,
							   0,
							   check_debug_max_bridge_ctid,
							   assign_debug_max_bridge_ctid,
							   NULL);

	DefineCustomBoolVariable("orioledb.s3_mode",
							 "The OrioleDB function mode on top of S3 storage",
							 NULL,
							 &orioledb_s3_mode,
							 false,
							 PGC_POSTMASTER,
							 0,
							 orioledb_enable_s3_check_hook,
							 NULL,
							 NULL);

	DefineCustomIntVariable("orioledb.s3_queue_size",
							"The size of queue for S3 tasks",
							NULL,
							&s3_queue_size_guc,
							1024,
							128,
							MAX_KILOBYTES,
							PGC_POSTMASTER,
							GUC_UNIT_KB,
							NULL,
							NULL,
							NULL);

	DefineCustomIntVariable("orioledb.s3_headers_buffers",
							"The size of buffers for S3 meta-information",
							NULL,
							&s3_headers_buffers_size,
							1024,
							128,
							MAX_KILOBYTES,
							PGC_POSTMASTER,
							GUC_UNIT_KB,
							NULL,
							NULL,
							NULL);

	DefineCustomIntVariable("orioledb.s3_num_workers",
							"The number of workers to make S3 requests",
							NULL,
							&s3_num_workers,
							3,
							1,
							MAX_BACKENDS,
							PGC_POSTMASTER,
							GUC_UNIT_KB,
							NULL,
							NULL,
							NULL);

	DefineCustomIntVariable("orioledb.s3_desired_size",
							"The desired size of local OrioleDB data.",
							NULL,
							&s3_desired_size,
							10000,
							1,
							INT_MAX,
							PGC_SIGHUP,
							GUC_UNIT_MB,
							NULL,
							NULL,
							NULL);

	DefineCustomStringVariable("orioledb.s3_host",
							   "S3 host",
							   NULL,
							   &s3_host,
							   NULL,
							   PGC_POSTMASTER,
							   0,
							   NULL,
							   NULL,
							   NULL);

	DefineCustomStringVariable("orioledb.s3_region",
							   "S3 region",
							   NULL,
							   &s3_region,
							   NULL,
							   PGC_POSTMASTER,
							   0,
							   NULL,
							   NULL,
							   NULL);

	DefineCustomStringVariable("orioledb.s3_prefix",
							   "Prefix to prepend to S3 object name",
							   NULL,
							   &s3_prefix,
							   NULL,
							   PGC_POSTMASTER,
							   0,
							   NULL,
							   NULL,
							   NULL);

	DefineCustomBoolVariable("orioledb.s3_use_https",
							 "Use https for S3 connections (or http otherwise)",
							 NULL,
							 &s3_use_https,
							 true,
							 PGC_POSTMASTER,
							 0,
							 NULL,
							 NULL,
							 NULL);

	DefineCustomStringVariable("orioledb.s3_accesskey",
							   "S3 access key",
							   NULL,
							   &s3_accesskey,
							   NULL,
							   PGC_POSTMASTER,
							   GUC_SUPERUSER_ONLY,
							   NULL,
							   NULL,
							   NULL);

	DefineCustomStringVariable("orioledb.s3_secretkey",
							   "S3 secret key",
							   NULL,
							   &s3_secretkey,
							   NULL,
							   PGC_POSTMASTER,
							   GUC_SUPERUSER_ONLY,
							   NULL,
							   NULL,
							   NULL);

	DefineCustomStringVariable("orioledb.s3_cainfo",
							   "S3 CApath or CAfile path used to validate "
							   "the peer certificate. For tests only!",
							   NULL,
							   &s3_cainfo,
							   NULL,
							   PGC_POSTMASTER,
							   0,
							   NULL,
							   NULL,
							   NULL);

	DefineCustomBoolVariable("orioledb.enable_rewind",
							 "Enable rewind for OrioleDB tables",
							 NULL,
							 &enable_rewind,
							 false,
							 PGC_POSTMASTER,
							 0,
							 orioledb_enable_rewind_check_hook,
							 NULL,
							 NULL);

	DefineCustomIntVariable("orioledb.rewind_max_time",
							"Sets the maximum time to hold information for OrioleDB rewind.",
							NULL,
							&rewind_max_time,
							500,
							1,
							86400,
							PGC_POSTMASTER,
							GUC_UNIT_S,
							NULL,
							NULL,
							NULL);
	DefineCustomIntVariable("orioledb.rewind_max_transactions",
							"Maximum number of xacts (Orioledb + heap) retained for orioledb rewind.",
							NULL,
							&rewind_max_transactions,
							86400,
							1,
							INT_MAX,
							PGC_POSTMASTER,
							0,
							NULL,
							NULL,
							NULL);

	DefineCustomBoolVariable("orioledb.strict_mode",
							 "Always throw an explicit error when a feature is not supported.",
							 NULL,
							 &orioledb_strict_mode,
							 false,
							 PGC_POSTMASTER,
							 0,
							 NULL,
							 NULL,
							 NULL);

	DefineCustomStringVariable("orioledb.replay_until_lsn",
							   "Sets the LSN of the write-ahead log location up"
							   " to which OrioleDB recovery will proceed.",
							   "Danger: use only as a last resort",
							   &replay_until_lsn_string,
							   "",
							   PGC_POSTMASTER,
							   0,
							   orioledb_replay_until_lsn_check_hook,
							   orioledb_replay_until_lsn_assign_hook,
							   NULL);

#ifdef IS_DEV
	DefineCustomStringVariable("orioledb.debug_recovery_crash_lsn",
							   "Makes recovery PANIC once replay reaches this"
							   " write-ahead log location.",
							   "For tests that need a crash in the middle of"
							   " replay, so that the next start replays the"
							   " same range again.  Never set this on a real"
							   " cluster.",
							   &debug_recovery_crash_lsn_string,
							   "",
							   PGC_POSTMASTER,
							   0,
							   orioledb_debug_recovery_crash_lsn_check_hook,
							   orioledb_debug_recovery_crash_lsn_assign_hook,
							   NULL);

	DefineCustomIntVariable("orioledb.debug_commit_window_ms",
							"Sleeps between the heap making our CSN visible and"
							" OrioleDB marking us as committing.",
							"For tests of the window in which a transaction's CSN"
							" is already below a reader's snapshot while OrioleDB"
							" still reports it in progress.  Never set this on a"
							" real cluster.",
							&debug_commit_window_ms,
							0, 0, 60000,
							PGC_USERSET,
							GUC_UNIT_MS,
							NULL, NULL, NULL);
	DefineCustomIntVariable("orioledb.debug_undo_numa_nodes",
							"Pretends there are this many NUMA nodes for the"
							" row-level undo chunks.",
							"Each transaction then takes its undo from a"
							" random node.  For tests of undo coming from"
							" several nodes; 0 means the real topology.",
							&debug_undo_numa_nodes,
							0,
							0,
							8,
							PGC_POSTMASTER,
							0,
							NULL,
							NULL,
							NULL);
	DefineCustomBoolVariable("orioledb.debug_checkpoint_error",
							 "Makes every checkpoint fail once it is done with"
							 " the system trees.",
							 "For tests of what an error part way through a"
							 " checkpoint leaves behind.  Never set this on a"
							 " real cluster.",
							 &debug_checkpoint_error,
							 false,
							 PGC_SIGHUP,
							 0,
							 NULL,
							 NULL,
							 NULL);
	DefineCustomIntVariable("orioledb.debug_rewind_crash_after_rows",
							"Makes the start after pg_rewind fail once it has"
							" applied this many rows of the rewind file.",
							"For tests of a crash in the middle of applying the"
							" rewind file, so that the next start applies it"
							" again.  Never set this on a real cluster.",
							&debug_rewind_crash_after_rows,
							0, 0, INT_MAX,
							PGC_POSTMASTER,
							0,
							NULL, NULL, NULL);
	DefineCustomBoolVariable("orioledb.debug_rewind_keys_fail",
							 "Makes a promotion fail to write the rewind keys.",
							 "For tests of a promotion that cannot save the keys"
							 " of the rows it rolled back.  Never set this on a"
							 " real cluster.",
							 &debug_rewind_keys_fail,
							 false,
							 PGC_POSTMASTER,
							 0,
							 NULL, NULL, NULL);
#endif							/* IS_DEV */

	if (orioledb_s3_mode)
	{
		if (!s3_host || !s3_region || !s3_accesskey || !s3_secretkey)
		{
			ereport(FATAL, (errcode(ERRCODE_CONFIG_FILE_ERROR),
							errmsg("missing options for S3 connection"),
							errdetail("For OrioleDB S3 mode you need to specify "
									  "orioledb.s3_host, orioledb.s3_region, "
									  "orioledb.s3_accesskey and "
									  "orioledb.s3_secretkey.")));
		}
	}

	main_buffers_count = ((Size) main_buffers_guc * (Size) BLCKSZ) / ORIOLEDB_BLCKSZ;
	free_tree_buffers_count = ((Size) free_tree_buffers_guc * (Size) BLCKSZ) / ORIOLEDB_BLCKSZ;
	catalog_buffers_count = ((Size) catalog_buffers_guc * (Size) BLCKSZ) / ORIOLEDB_BLCKSZ;
	orioledb_temp_buffers_count = ((Size) temp_buffers_guc * (Size) BLCKSZ) / ORIOLEDB_BLCKSZ;

	main_buffers_offset = free_tree_buffers_count + catalog_buffers_count;

	orioledb_buffers_count = main_buffers_count + free_tree_buffers_count + catalog_buffers_count;
	orioledb_buffers_size = mul_size(orioledb_buffers_count, ORIOLEDB_BLCKSZ);

	undo_circular_buffer_size = ((Size) undo_buffers_guc * BLCKSZ) / 2;
	undo_chunk_size = (Size) undo_chunk_size_guc * 1024;
	undo_circular_buffer_size /= ORIOLEDB_BLCKSZ;
	undo_buffers_count = (uint32) undo_circular_buffer_size;
	undo_circular_buffer_size *= ORIOLEDB_BLCKSZ;

	xid_circular_buffer_size = ((Size) xid_buffers_guc * BLCKSZ) / 2;
	xid_circular_buffer_size /= ORIOLEDB_BLCKSZ;
	xid_buffers_count = (uint32) xid_circular_buffer_size;
	xid_circular_buffer_size *= ORIOLEDB_BLCKSZ / sizeof(OXidMapItem);

	if (enable_rewind)
	{
		rewind_circular_buffer_size = ((Size) rewind_buffers_guc * BLCKSZ) / 2;
		rewind_circular_buffer_size /= ORIOLEDB_BLCKSZ;
		rewind_buffers_count = (uint32) rewind_circular_buffer_size;
		rewind_circular_buffer_size *= ORIOLEDB_BLCKSZ / sizeof(RewindItem);
	}

	page_descs_size = CACHELINEALIGN(mul_size(orioledb_buffers_count, sizeof(OrioleDBPageDesc)));

	memset(page_pools, 0, OPagePoolTypesCount * sizeof(OPagePool));
	page_pools_size[OPagePoolFreeTree] = o_ppool_estimate_space(&page_pools[OPagePoolFreeTree],
																0,
																free_tree_buffers_count,
																debug_disable_pools_limit);

	page_pools_size[OPagePoolCatalog] = o_ppool_estimate_space(&page_pools[OPagePoolCatalog],
															   free_tree_buffers_count,
															   catalog_buffers_count,
															   debug_disable_pools_limit);

	page_pools_size[OPagePoolMain] = o_ppool_estimate_space(&page_pools[OPagePoolMain],
															main_buffers_offset,
															main_buffers_count,
															debug_disable_pools_limit);

	for (i = 0; i < OPagePoolTypesCount; i++)
		page_pools_size[i] = CACHELINEALIGN(page_pools_size[i]);

	local_ppool_init(&local_ppool);

	if (device_filename)
	{
		device_fd = BasicOpenFile(device_filename, O_RDWR);
		device_length = (Size) device_length_guc * BLCKSZ;
		if (device_fd < 0)
		{
			elog(LOG, "can't open device file %s", device_filename);
		}
		else if (use_mmap)
		{
			mmap_data = mmap(NULL,
							 device_length,
							 PROT_READ | PROT_WRITE,
							 MAP_FILE | MAP_SHARED,
							 device_fd,
							 0);
			if (!mmap_data)
				elog(LOG, "can't map device file %s", device_filename);

		}
		if (device_fd >= 0)
			use_device = true;
		if (!mmap_data)
			use_mmap = false;
	}
	else
	{
		use_mmap = false;
		use_device = false;
	}

	/* Register background writers */
	for (i = 0; i < bgwriter_num_workers; i++)
		register_bgwriter(i);

	if (enable_rewind)
		register_rewind_worker();

	if (orioledb_s3_mode)
	{
		const char *check_errmsg = NULL;
		const char *check_errdetail = NULL;

		s3_put_lock_file();
		if (!s3_check_control(&check_errmsg, &check_errdetail))
		{
			s3_delete_lock_file();

			ereport(FATAL,
					(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
					 errmsg("%s", check_errmsg),
					 errdetail("%s", check_errdetail)));
		}
	}

	/* Register S3 workers */
	for (i = 0; orioledb_s3_mode && (i < s3_num_workers); i++)
		register_s3worker(i);

	/* Register custom deTOAST function */
	register_o_detoast_func(o_detoast);

	o_tableam_descr_init();
	o_compress_init();
	o_sys_caches_init();
	RegisterCustomScanMethods(&o_scan_methods);

	btree_insert_context = AllocSetContextCreate(TopMemoryContext,
												 "orioledb B-tree insert context",
												 ALLOCSET_DEFAULT_SIZES);

	btree_seqscan_context = AllocSetContextCreate(TopMemoryContext,
												  "orioledb B-tree sequential scans context",
												  ALLOCSET_DEFAULT_SIZES);

	/* Setup the required hooks. */
	prev_shmem_request_hook = shmem_request_hook;
	shmem_request_hook = orioledb_shmem_request;
	prev_shmem_startup_hook = shmem_startup_hook;
	shmem_startup_hook = orioledb_shmem_startup;
	next_CheckPoint_hook = CheckPoint_hook;
	old_set_rel_pathlist_hook = set_rel_pathlist_hook;
	prev_AcceptInvalidationMessagesHook = AcceptInvalidationMessagesHook;
	AcceptInvalidationMessagesHook = orioledb_AcceptInvalidationMessagesHook;
	set_rel_pathlist_hook = orioledb_set_rel_pathlist_hook;
	set_plain_rel_pathlist_hook = orioledb_set_plain_rel_pathlist_hook;
	RegisterXactCallback(orioledb_drop_database_xact_callback, NULL);
	RegisterXactCallback(undo_xact_callback, NULL);
	RegisterSubXactCallback(undo_subxact_callback, NULL);
	get_xidless_commit_lsn_hook = orioledb_get_xidless_commit_lsn;
	CacheRegisterUsercacheCallback(orioledb_usercache_hook, PointerGetDatum(NULL));
	CheckPoint_hook = o_perform_checkpoint;
	after_checkpoint_cleanup_hook = o_after_checkpoint_cleanup_hook;

	RegisterCustomRmgr(ORIOLEDB_RMGR_ID, &rmgr);
	RedoShutdownHook = o_recovery_shutdown_hook;
	RecoveryPauseSyncHook = o_recovery_pause_sync;
	snapshot_hook = orioledb_snapshot_hook;
	CustomErrorCleanupHook = orioledb_error_cleanup_hook;
	snapshot_register_hook = undo_snapshot_register_hook;
	snapshot_deregister_hook = undo_snapshot_deregister_hook;
	reset_xmin_hook = orioledb_reset_xmin_hook;
	prev_get_relation_info_hook = get_relation_info_hook;
	get_relation_info_hook = orioledb_get_relation_info_hook;
#if PG_VERSION_NUM < 180000
	prev_skip_tree_height_hook = skip_tree_height_hook;
	skip_tree_height_hook = orioledb_skip_tree_height_hook;
#endif
	xact_redo_hook = o_xact_redo_hook;
	pg_newlocale_from_collation_hook = o_newlocale_from_collation;
	prev_base_init_startup_hook = base_init_startup_hook;
	base_init_startup_hook = o_base_init_startup_hook;
	IndexAMRoutineHook = orioledb_indexam_routine_hook;
	getRunningTransactionsExtension = orioledb_get_running_transactions_extension;
	waitSnapshotHook = orioledb_wait_snapshot;
	GetReplayXlogPtrHook = recovery_get_effective_replay_ptr;

	prev_database_size_hook = database_size_hook;
	database_size_hook = orioledb_calculate_database_size;
	prev_reindex_concurrently_skip_hook = ReindexConcurrentlySkipHook;
	ReindexConcurrentlySkipHook = orioledb_reindex_concurrently_skip;
	RecoveryStopsBeforeHook = orioledb_recovery_stops_before_hook;

	if (enable_rewind)
		VacuumHorizonHook = orioledb_vacuum_horizon_hook;
	orioledb_setup_ddl_hooks();
	stopevents_make_cxt();

#if PG_VERSION_NUM >= 180000
	orioledb_aio_init();
#endif
}

static void
o_base_init_startup_hook(void)
{
	if (MyBackendType == B_STARTUP)
	{
		if (remove_old_checkpoint_files)
		{
			elog(LOG, "Cleanup of old files at startup. Checkpoint %d",
				 checkpoint_state->lastCheckpointNumber);
			recovery_cleanup_old_files(checkpoint_state->lastCheckpointNumber,
									   true);
			recovery_cleanup_old_files(checkpoint_state->lastCheckpointNumber,
									   false);
		}
	}

	if (prev_base_init_startup_hook)
		prev_base_init_startup_hook();
}

static Size
o_proc_shmem_needs(void)
{
	return mul_size(max_procs, sizeof(ODBProcData));
}

static void
o_proc_shmem_init(Pointer ptr, bool found)
{
	oProcData = (ODBProcData *) ptr;
	if (!found)
	{
		int			i;

		for (i = 0; i < max_procs; i++)
		{
			int			j,
						k;

			for (j = 0; j < (int) UndoLogsCount; j++)
			{
				pg_atomic_init_u64(&oProcData[i].undoRetainLocations[j].reservedUndoLocation, InvalidUndoLocation);
				pg_atomic_init_u64(&oProcData[i].undoRetainLocations[j].snapshotRetainUndoLocation, InvalidUndoLocation);
				pg_atomic_init_u64(&oProcData[i].undoRetainLocations[j].transactionUndoRetainLocation, InvalidUndoLocation);
				pg_atomic_init_u64(&oProcData[i].undoRetainLocations[j].logicalWalRetainUndoLocation, InvalidUndoLocation);
				pg_atomic_init_u64(&oProcData[i].undoRetainLocations[j].chunkWriteLocation, InvalidUndoLocation);
			}
			pg_atomic_init_u64(&oProcData[i].commitInProgressXlogLocation, OWalInvalidCommitPos);
			pg_atomic_init_u64(&oProcData[i].xmin, InvalidOXid);
			pg_atomic_init_u64(&oProcData[i].pendingSkUndoHead, InvalidUndoLocation);
			pg_atomic_init_u64(&oProcData[i].pendingSkUndoTail, InvalidUndoLocation);
			for (j = 0; j < ORIOLEDB_META_PAGE_PIN_SLOTS; j++)
				pg_atomic_init_u32(&oProcData[i].pinnedMetaPageBlkno[j],
								   (uint32) OInvalidInMemoryBlkno);
			oProcData[i].autonomousNestingLevel = 0;
			memset(&oProcData[i].vxids, 0, sizeof(oProcData[i].vxids));
			LWLockInitialize(&oProcData[i].undoStackLocationsFlushLock,
							 get_undo_meta_by_type(UndoLogRegular)->undoStackLocationsFlushLockTrancheId);
			oProcData[i].flushUndoLocations = false;
			for (j = 0; j < PROC_XID_ARRAY_SIZE; j++)
			{
				for (k = 0; k < (int) UndoLogsCount; k++)
				{
					pg_atomic_init_u64(&oProcData[i].undoStackLocations[j][k].location, InvalidUndoLocation);
					pg_atomic_init_u64(&oProcData[i].undoStackLocations[j][k].branchLocation, InvalidUndoLocation);
					pg_atomic_init_u64(&oProcData[i].undoStackLocations[j][k].subxactLocation, InvalidUndoLocation);
					pg_atomic_init_u64(&oProcData[i].undoStackLocations[j][k].onCommitLocation, InvalidUndoLocation);
				}
				oProcData[i].vxids[j].oxid = InvalidOXid;
			}
		}
	}
}

static Size
ppools_shmem_needs(void)
{
	Size		size = 0;
	int			i;

	for (i = 0; i < OPagePoolTypesCount; i++)
		size = add_size(size, page_pools_size[i]);
	size = add_size(size, orioledb_buffers_size);
	size = add_size(size, page_descs_size);
	return size;
}

static void
ppools_shmem_init(Pointer ptr, bool found)
{
	int64		i;
	Pointer		page_pools_ptr[OPagePoolTypesCount];

	for (i = 0; i < OPagePoolTypesCount; i++)
	{
		page_pools_ptr[i] = ptr;
		ptr += page_pools_size[i];
	}
	o_shared_buffers = ptr;
	ptr += orioledb_buffers_size;
	page_descs = (OrioleDBPageDesc *) ptr;

	for (i = 0; i < OPagePoolTypesCount; i++)
		o_ppool_shmem_init(&page_pools[i], page_pools_ptr[i], found);

	if (!found)
	{
		for (i = 0; i < orioledb_buffers_count; i++)
		{
			Page		p = O_GET_IN_MEMORY_PAGE(i);
			OrioleDBPageHeader *header = (OrioleDBPageHeader *) p;

			pg_atomic_init_u64(&(O_PAGE_HEADER(p)->state), O_PAGE_STATE_SET_USAGE_COUNT(PAGE_STATE_INVALID_PROCNO, UCM_FREE_PAGES_LEVEL));
			header->pageChangeCount = 0;
		}

		for (i = 0; i < page_descs_size / sizeof(OrioleDBPageDesc); i++)
		{
			o_page_desc_init(&page_descs[i]);
		}
	}
}

/*
 * Estimate amount of shared memory required by OrioleDB extension.
 */
static Size
orioledb_memsize(void)
{
	Size		size = 0;
	int			i,
				count = sizeof(shmemItems) / sizeof(shmemItems[0]);

	for (i = 0; i < count; i++)
		size = add_size(size, CACHELINEALIGN(shmemItems[i].shmem_size()));

	return size;
}

static void
orioledb_on_shmem_exit(int code, Datum arg)
{
	if (MyProc)
	{
		pg_atomic_write_u64(&oProcData[MYPROCNUMBER].xmin, InvalidOXid);

		/*
		 * Both are held only across a few statements, but dying inside one of
		 * them would leave a page nobody can ever evict again: a slot naming
		 * a meta page that nothing clears, or a claim on a tree that nothing
		 * drops.
		 */
		btree_unpin_all_meta_pages();
		btree_release_meta_page_claim();
	}

	if (orioledb_s3_mode)
		s3_delete_lock_file();
}

/*
 * Request for shared memory and lwlocks
 */
static void
orioledb_shmem_request(void)
{
	if (prev_shmem_request_hook)
		prev_shmem_request_hook();

	RequestAddinShmemSpace(orioledb_memsize());
	request_btree_io_lwlocks();
	RequestNamedLWLockTranche("orioledb_unique_locks", max_procs * 4);
}

/*
 * Initialize OrioleDB's shared memory.  Called on database instance start
 * or restart.
 */
static void
orioledb_shmem_startup(void)
{
	Pointer		ptr;
	bool		found;
	int			i,
				count = sizeof(shmemItems) / sizeof(shmemItems[0]);

	if (prev_shmem_startup_hook)
		prev_shmem_startup_hook();
	shared_segment = NULL;

	/*
	 * We must hold AddinShmemInitLock while initialization of our shared
	 * memory.
	 */
	LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);

	shared_segment = ShmemInitStruct("orioledb_engine",
									 orioledb_memsize(),
									 &found);
	ptr = shared_segment;

	for (i = 0; i < count; i++)
	{
		shmemItems[i].shmem_init(ptr, found);
		ptr += CACHELINEALIGN(shmemItems[i].shmem_size());
	}

	init_btree_io_lwlocks();
	o_btree_init_unique_lwlocks();

	before_shmem_exit(orioledb_on_shmem_exit, (Datum) 0);

	LWLockRelease(AddinShmemInitLock);

	shared_segment_initialized = true;
}

void
o_page_desc_init(OrioleDBPageDesc *desc)
{
	desc->fileExtent.len = InvalidFileExtentLen;
	desc->fileExtent.off = InvalidFileExtentOff;
	ORelOidsSetInvalid(desc->oids);
	desc->ionum = -1;
	desc->type = 0;
	desc->flags = 0;
}

uint64
orioledb_device_alloc(struct BTreeDescr *descr, uint32 size)
{
	uint64		result;

	result = pg_atomic_fetch_add_u64(&checkpoint_state->mmapDataLength, size);

	if (result + size > device_length)
		elog(ERROR, "device file overflow");

	return result;
}

void
orioledb_check_shmem(void)
{
	if (!shared_segment_initialized)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("orioledb must be loaded via shared_preload_libraries")));
}

/*
 * Test to see if a directory exists.
 *
 * Returns:
 *		0 if nonexistent
 *		1 if exists
 *		-1 if trouble accessing directory (errno reflects the error)
 */
static int
o_check_dir(const char *dir)
{
	DIR		   *chkdir;

	chkdir = opendir(dir);
	if (chkdir == NULL)
		return (errno == ENOENT) ? 0 : -1;

	if (closedir(chkdir))
		return -1;				/* error executing closedir */

	return 1;
}

/*
 * Verify that the given directory exists. If it does not exist, it is created.
 */
/* TODO: Add some kind of caching for calling mkdir */
void
o_verify_dir_exists_or_create(char *dirname, bool *created, bool *found)
{
	const char *errstr;

	switch (o_check_dir(dirname))
	{
		case 0:

			/*
			 * Does not exist, so create
			 */
			if (pg_mkdir_p(dirname, pg_dir_create_mode) == -1)
			{
				if (errno == EEXIST)
				{
					if (found)
						*found = true;
					return;
				}
				errstr = strerror(errno);
				elog(ERROR, "could not access directory \"%s\": %s",
					 dirname, errstr);
			}
			if (created)
				*created = true;
			return;
		case 1:

			/*
			 * Exists
			 */
			if (found)
				*found = true;
			return;
		case -1:

			/*
			 * Access problem
			 */
			errstr = strerror(errno);
			elog(ERROR, "could not access directory \"%s\": %s",
				 dirname, errstr);
			return;
		default:
			Assert(false);
	}
}

Datum
orioledb_page_stats(PG_FUNCTION_ARGS)
{
	Datum		values[5];
	bool		nulls[5];
	int			i;
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	TupleDesc	tupdesc;
	Tuplestorestate *tupstore;
	MemoryContext per_query_ctx;
	MemoryContext oldcontext;

	orioledb_check_shmem();

	per_query_ctx = rsinfo->econtext->ecxt_per_query_memory;
	oldcontext = MemoryContextSwitchTo(per_query_ctx);

	/* Build a tuple descriptor for our result type */
	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "return type must be a row type");

	tupstore = tuplestore_begin_heap(true, false, work_mem);
	rsinfo->returnMode = SFRM_Materialize;
	rsinfo->setResult = tupstore;
	rsinfo->setDesc = tupdesc;

	MemoryContextSwitchTo(oldcontext);

	/*
	 * Build and return the tuple
	 */
	MemSet(nulls, 0, sizeof(nulls));
	for (i = 0; i < OPagePoolTypesCount; i++)
	{
		int64		num_free_pages,
					total_num_pages;

		total_num_pages = (int64) page_pools[i].size;

		if (i == OPagePoolMain)
			values[0] = PointerGetDatum(cstring_to_text("main"));
		else if (i == OPagePoolFreeTree)
			values[0] = PointerGetDatum(cstring_to_text("free_tree"));
		else if (i == OPagePoolCatalog)
			values[0] = PointerGetDatum(cstring_to_text("catalog"));
		num_free_pages = (int64) (*page_pools[i].base.ops->free_pages_count) ((PagePool *) &page_pools[i]);
		values[1] = Int64GetDatum(total_num_pages - num_free_pages);
		values[2] = Int64GetDatum(num_free_pages);
		values[3] = Int64GetDatum((int64) (*page_pools[i].base.ops->dirty_pages_count) ((PagePool *) &page_pools[i]));
		values[4] = Int64GetDatum(total_num_pages);
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}

	return (Datum) 0;
}

Datum
orioledb_print_pool_pages(PG_FUNCTION_ARGS)
{
	OInMemoryBlkno blkno,
				start_blkno,
				end_blkno;
	Datum		values[7];
	bool		nulls[7];
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	TupleDesc	tupdesc;
	Tuplestorestate *tupstore;
	MemoryContext per_query_ctx;
	MemoryContext oldcontext;
	int32		ppool_arg = OPagePoolMain;
	OPagePoolType ppool_type;

	/* optional first argument: page pool type (int) */
	if (PG_NARGS() > 0 && !PG_ARGISNULL(0))
		ppool_arg = PG_GETARG_INT32(0);

	if (ppool_arg < 0 || ppool_arg >= OPagePoolTypesCount)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("invalid page pool type: %d", ppool_arg)));

	ppool_type = (OPagePoolType) ppool_arg;

	orioledb_check_shmem();

	per_query_ctx = rsinfo->econtext->ecxt_per_query_memory;
	oldcontext = MemoryContextSwitchTo(per_query_ctx);

	/* Build a tuple descriptor for our result type */
	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "return type must be a row type");

	tupstore = tuplestore_begin_heap(true, false, work_mem);
	rsinfo->returnMode = SFRM_Materialize;
	rsinfo->setResult = tupstore;
	rsinfo->setDesc = tupdesc;

	MemoryContextSwitchTo(oldcontext);

	/* compute start and end blkno for requested pool */
	switch (ppool_type)
	{
		case OPagePoolFreeTree:
			start_blkno = 0;
			end_blkno = page_pools[OPagePoolFreeTree].size;
			break;
		case OPagePoolCatalog:
			start_blkno = (OInMemoryBlkno) free_tree_buffers_count;
			end_blkno = start_blkno + page_pools[OPagePoolCatalog].size;
			break;
		case OPagePoolMain:
			start_blkno = (OInMemoryBlkno) main_buffers_offset;
			end_blkno = start_blkno + page_pools[OPagePoolMain].size;
			break;
		default:
			/* defensive fallback */
			start_blkno = 0;
			end_blkno = 0;
			break;
	}

	for (blkno = start_blkno; blkno < end_blkno; blkno++)
	{
		OrioleDBPageDesc *page_desc = O_GET_IN_MEMORY_PAGEDESC(blkno);
		OrioleDBPageHeader *header = (OrioleDBPageHeader *) O_GET_IN_MEMORY_PAGE(blkno);
		uint64		state;

		MemSet(nulls, 0, sizeof(nulls));

		values[0] = Int64GetDatum(blkno);
		if (IS_SYS_TREE_OIDS(page_desc->oids))
		{
			values[1] = PointerGetDatum(cstring_to_text("sys tree"));
		}
		else if (ORelOidsIsValid(page_desc->oids))
		{
			Relation	rel = try_relation_open(page_desc->oids.reloid, AccessShareLock);

			if (rel)
			{
				char	   *relname = RelationGetRelationName(rel);

				values[1] = PointerGetDatum(cstring_to_text(relname));
				relation_close(rel, AccessShareLock);
			}
			else
			{
				values[1] = PointerGetDatum(cstring_to_text("unknown"));
			}
		}
		else if (page_desc->type == oIndexInvalid)
		{
			values[1] = PointerGetDatum(cstring_to_text("seq buffer"));
		}
		else
		{
			values[1] = PointerGetDatum(cstring_to_text("unknown"));
		}
		values[2] = Int64GetDatum(page_desc->oids.datoid);
		values[3] = Int64GetDatum(page_desc->oids.reloid);
		values[4] = Int64GetDatum(page_desc->oids.relnode);

		switch (page_desc->type)
		{
			case oIndexInvalid:
				values[5] = PointerGetDatum(cstring_to_text("invalid"));
				break;
			case oIndexToast:
				values[5] = PointerGetDatum(cstring_to_text("toast"));
				break;
			case oIndexPrimary:
				values[5] = PointerGetDatum(cstring_to_text("primary"));
				break;
			case oIndexUnique:
				values[5] = PointerGetDatum(cstring_to_text("unique"));
				break;
			case oIndexRegular:
				values[5] = PointerGetDatum(cstring_to_text("regular"));
				break;
			case oIndexBridge:
				values[5] = PointerGetDatum(cstring_to_text("bridge"));
				break;
			case oIndexExclusion:
				values[5] = PointerGetDatum(cstring_to_text("exclusion"));
				break;
			default:
				values[5] = PointerGetDatum(cstring_to_text("unknown"));
				break;
		}

		state = pg_atomic_read_u64(&header->state);
		values[6] = Int64GetDatum(O_PAGE_STATE_GET_USAGE_COUNT(state));

		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}

	return (Datum) 0;
}

Datum
orioledb_ucm_check(PG_FUNCTION_ARGS)
{
	bool		result = true;
	int			i;

	for (i = 0; i < OPagePoolTypesCount && result; i++)
		result = ucm_check_map(&page_pools[i].ucm);

	PG_RETURN_BOOL(result);
}

static void
orioledb_AcceptInvalidationMessagesHook(void)
{
	if (prev_AcceptInvalidationMessagesHook)
		prev_AcceptInvalidationMessagesHook();

	o_replay_saved_inval_messages();
}

static void
orioledb_usercache_hook(Datum arg, Oid arg1, Oid arg2, Oid arg3)
{
	o_invalidate_descrs(arg1, arg2, arg3);
}

void
o_invalidate_oids(ORelOids oids)
{
	SharedInvalidationMessage msg;

	Assert(ORelOidsIsValid(oids));

	msg.usr.id = SHAREDINVALUSERCACHE_ID;
	msg.usr.arg1 = oids.datoid;
	msg.usr.arg2 = oids.reloid;
	msg.usr.arg3 = oids.relnode;

	/* check AddCatcacheInvalidationMessage() for an explanation */
	VALGRIND_MAKE_MEM_DEFINED(&msg, sizeof(msg));

	SendSharedInvalidMessages(&msg, 1);
}

Datum
orioledb_version(PG_FUNCTION_ARGS)
{
	PG_RETURN_TEXT_P(cstring_to_text(ORIOLEDB_VERSION));
}

#define COMMIT_HASH_STRING #COMMIT_HASH

#define STRINGIZE2(s) #s
#define STRINGIZE(s) STRINGIZE2(s)

Datum
orioledb_commit_hash(PG_FUNCTION_ARGS)
{
	PG_RETURN_TEXT_P(cstring_to_text(STRINGIZE(COMMIT_HASH)));
}

/*
 * Returns a page pool by the type.
 */
PagePool *
get_ppool(OPagePoolType type)
{
	Assert((int) type < OPagePoolTypesCount);
	return (PagePool *) &page_pools[type];
}

/*
 * Returns a page pool for the page number.
 */
PagePool *
get_ppool_by_blkno(OInMemoryBlkno blkno)
{
	if (O_PAGE_IS_LOCAL(blkno))
		return (PagePool *) &local_ppool;

	Assert(blkno < orioledb_buffers_count);

	if (blkno >= main_buffers_offset)
		return (PagePool *) &page_pools[OPagePoolMain];

	if (blkno < free_tree_buffers_count)
		return (PagePool *) &page_pools[OPagePoolFreeTree];

	return (PagePool *) &page_pools[OPagePoolCatalog];
}

/*
 * Returns count of all dirty pages (sum of dirty pages for all page pools).
 */
OInMemoryBlkno
get_dirty_pages_count_sum(void)
{
	OInMemoryBlkno result = 0;
	int			i;

	for (i = 0; i < OPagePoolTypesCount; i++)
		result += ppool_dirty_pages_count((PagePool *) &page_pools[i]);

	return result;
}

void
jsonb_push_key(JsonbParseState **state, char *key)
{
	JsonbValue	jval;

	memset(&jval, 0, sizeof(jval));
	ASAN_UNPOISON_MEMORY_REGION(&jval, sizeof(jval));
	jval.type = jbvString;
	jval.val.string.len = strlen(key);
	jval.val.string.val = key;
	(void) pushJsonbValue(state, WJB_KEY, &jval);
}

void
jsonb_push_int8_key(JsonbParseState **state, char *key, int64 value)
{
	JsonbValue	jval;

	ASAN_UNPOISON_MEMORY_REGION(&jval, sizeof(jval));

	jsonb_push_key(state, key);

	jval.type = jbvNumeric;
	jval.val.numeric = DatumGetNumeric(DirectFunctionCall1(int8_numeric, Int64GetDatum(value)));
	(void) pushJsonbValue(state, WJB_VALUE, &jval);

}

void
jsonb_push_null_key(JsonbParseState **state, char *key)
{
	JsonbValue	jval;

	jsonb_push_key(state, key);

	jval.type = jbvNull;
	(void) pushJsonbValue(state, WJB_VALUE, &jval);

}

void
jsonb_push_bool_key(JsonbParseState **state, char *key, bool value)
{
	JsonbValue	jval;

	jsonb_push_key(state, key);

	ASAN_UNPOISON_MEMORY_REGION(&jval, sizeof(jval));

	jval.type = jbvBool;
	jval.val.boolean = value;
	(void) pushJsonbValue(state, WJB_VALUE, &jval);

}

void
jsonb_push_string_key(JsonbParseState **state, const char *key,
					  const char *value)
{
	JsonbValue	jval;

	jsonb_push_key(state, (char *) key);

	ASAN_UNPOISON_MEMORY_REGION(&jval, sizeof(jval));
	jval.type = jbvString;
	jval.val.string.len = strlen(value);
	jval.val.string.val = (char *) value;
	(void) pushJsonbValue(state, WJB_VALUE, &jval);
}

static void
orioledb_error_cleanup_hook(void)
{
	int			i;

	GET_CUR_PROCDATA()->waitingForOxid = false;
	clear_pending_sk_marker();
	btree_unpin_all_meta_pages();
	btree_release_meta_page_claim();
	release_all_page_locks();
	ppool_release_all_pages();
	for (i = 0; i < (int) UndoLogsCount; i++)
		release_undo_size((UndoLogType) i);
	btree_mark_incomplete_splits();
	skip_ucm = false;
	ppool_run_clock_depth = 0;
	btree_io_error_cleanup();
	o_reset_syscache_hooks();
	o_ddl_cleanup();
	if (orioledb_s3_mode)
		s3_headers_error_cleanup();
	in_nontransactional_truncate = false;
	reset_saving_inval_messages();
	reset_filling_descrs();
}

static void
orioledb_get_relation_info_hook(PlannerInfo *root,
								Oid relationObjectId,
								bool inhparent,
								RelOptInfo *rel)
{
	Relation	relation;

	relation = table_open(relationObjectId, NoLock);

	if (is_orioledb_rel(relation))
	{
		/* Evade parallel scan of OrioleDB's tables */
		rel->rel_parallel_workers = RelationGetParallelWorkers(relation, -1);
		if (rel->rel_parallel_workers > 0)
			elog(DEBUG3, "Rel parallel workers = %d", rel->rel_parallel_workers);

		if (relation->rd_rel->relhasindex)
		{
			ListCell   *lc;
			OTableDescr *descr = relation_get_descr(relation);
			OIndexDescr *primary;

			if (descr)
			{
				primary = GET_PRIMARY(descr);

				foreach(lc, rel->indexlist)
				{
					IndexOptInfo *info = lfirst_node(IndexOptInfo, lc);
					bool		hasbitmap;
					OIndexNumber ix_num;
					OIndexDescr *index_descr = NULL;
					OInMemoryBlkno rootPageBlkno;
					Page		root_page;
					Relation	index;
					OBTOptions *options;

					/*
					 * Only the single-field uint64 encoding is enabled in the
					 * planner for now.  The composite (fixed-key) path is
					 * fully implemented and unit-tested, but choosing it well
					 * needs a bitmap-heap cost that reflects orioledb's
					 * primary-index scan at plan-generation time (a
					 * patched-PG change); until then it stays out of
					 * amhasgetbitmap.
					 */

					/*
					 * Offer a bitmap scan whenever the primary key can back
					 * one (single int/ctid, or a composite of small ints).
					 * This covers row-array IN() on a composite primary key,
					 * planned as a BitmapOr of per-tuple primary-index scans,
					 * which on large tables beats the common-prefix scan.
					 */
					hasbitmap = o_keybitmap_pk_mode(primary, NULL) != O_KEYBITMAP_NONE;
					info->amhasgetbitmap = hasbitmap;

					/* Not in the catalog, so there is nothing to open */
					if (info->hypothetical)
						continue;

					index = index_open(info->indexoid, AccessShareLock);

					options = (OBTOptions *) index->rd_options;

					if (index->rd_rel->relam != BTREE_AM_OID || (options && !options->orioledb_index))
					{
						index_close(index, AccessShareLock);
						continue;
					}

					index_close(index, AccessShareLock);

					index_descr = NULL;
					for (ix_num = 0; ix_num < descr->nIndices; ix_num++)
					{
						if (descr->indices[ix_num]->oids.reloid == info->indexoid)
						{
							index_descr = descr->indices[ix_num];
							break;
						}
					}

					/*
					 * During a binary upgrade the OrioleDB descr is not yet
					 * populated -- the storage and its system trees are
					 * carried over from the old cluster afterwards -- so an
					 * index present in the catalog may be missing here.
					 * Planner estimates are irrelevant during the upgrade, so
					 * just skip it.
					 */
					if (index_descr == NULL)
					{
						Assert(IsBinaryUpgrade);
						continue;
					}
					o_btree_load_shmem_pinned(&index_descr->desc);
					rootPageBlkno = index_descr->desc.rootInfo.rootPageBlkno;
					root_page = O_GET_IN_MEMORY_PAGE(rootPageBlkno);
					info->tree_height = PAGE_GET_LEVEL(root_page);
					info->pages = TREE_NUM_LEAF_PAGES(&index_descr->desc);
					btree_unpin_meta_page();
				}
			}
		}
	}

	table_close(relation, NoLock);
}

#if PG_VERSION_NUM < 180000
static bool
orioledb_skip_tree_height_hook(Relation indexRelation)
{
	bool		result = false;
	Relation	tbl;

	tbl = table_open(indexRelation->rd_index->indrelid, NoLock);

	if (is_orioledb_rel(tbl))
		result = true;

	table_close(tbl, NoLock);
	return result;
}
#endif

static void
orioledb_get_running_transactions_extension(RunningTransactionsExtension *extension)
{
	extension->csn = pg_atomic_read_u64(&TRANSAM_VARIABLES->nextCommitSeqNo);
	extension->runXmin = pg_atomic_read_u64(&xid_meta->runXmin);

	pg_read_barrier();

	extension->nextXid = pg_atomic_read_u64(&xid_meta->nextXid);
}

static void
orioledb_wait_snapshot(RunningTransactionsExtension *extension)
{
	OXid		oxid;

	oxid = pg_atomic_read_u64(&xid_meta->runXmin);
	while (oxid < extension->nextXid)
	{
		while (!wait_for_oxid(oxid, true));
		oxid++;
	}
}

Datum
orioledb_parallel_debug_start(PG_FUNCTION_ARGS)
{
	debug_parallel_query = DEBUG_PARALLEL_REGRESS;
	PG_RETURN_VOID();
}

Datum
orioledb_parallel_debug_stop(PG_FUNCTION_ARGS)
{
	debug_parallel_query = DEBUG_PARALLEL_OFF;
	PG_RETURN_VOID();
}

static bool
o_newlocale_from_collation()
{
	return shared_segment_initialized;
}

bool
is_bump_memory_context(MemoryContext mcxt)
{
#if PG_VERSION_NUM >= 170000
	return IsA(mcxt, BumpContext);
#else
	return false;
#endif
}

static bool
check_debug_max_bridge_ctid(char **newval, void **extra, GucSource source)
{
	if (strcmp(*newval, "") != 0)
	{
		BlockNumber *myextra;
		BlockNumber blockNumber;
		char	   *badp;
		unsigned long cvt;

		errno = 0;
		cvt = strtoul(*newval, &badp, 10);
		if (errno)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_TEXT_REPRESENTATION),
					 errmsg("invalid input syntax for block number: \"%s\"",
							*newval)));
		blockNumber = (BlockNumber) cvt;

		/*
		 * Cope with possibility that unsigned long is wider than BlockNumber,
		 * in which case strtoul will not raise an error for some values that
		 * are out of the range of BlockNumber.  (See similar code in
		 * oidin().)
		 */
#if SIZEOF_LONG > 4
		if (cvt != (unsigned long) blockNumber &&
			cvt != (unsigned long) ((int32) blockNumber))
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_TEXT_REPRESENTATION),
					 errmsg("invalid input syntax for block number: \"%s\"",
							*newval)));
#endif

		myextra = (BlockNumber *) guc_malloc(ERROR, sizeof(BlockNumber));
		*myextra = blockNumber;
		*extra = (void *) myextra;
	}
	return true;
}

static void
assign_debug_max_bridge_ctid(const char *newval, void *extra)
{
	if (newval && strcmp(newval, "") != 0)
		max_bridge_ctid_blkno = *((BlockNumber *) extra);
	else
		max_bridge_ctid_blkno = InvalidBlockNumber;
}
