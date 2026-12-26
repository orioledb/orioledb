/*-------------------------------------------------------------------------
 *
 * safe_recovery.c
 *		Per-OXID buffering recovery for OrioleDB.
 *
 * The legacy redo path applies every modify-class WAL record the moment
 * it is parsed, before the transaction's fate (COMMIT/ROLLBACK/joint
 * commit) is known.  A crash that flushed Oriole containers but never
 * reached the COMMIT leaves a crash loop on subsequent recoveries.
 *
 * In safe recovery mode we instead:
 *   - hash buffer raw container payloads per OXID,
 *   - on COMMIT, replay the buffered containers via the unchanged
 *     replay_container() path,
 *   - on JOINT_COMMIT, mark the buffer pending until heap recovery fires
 *     o_xact_redo_hook for the matching xid,
 *   - on ROLLBACK or end-of-WAL with no commit, discard and LOG the
 *     rejected operations.
 *
 * A rejected transaction still has its WAL_REC_XID and finish records
 * replayed (replay_container_fate_only()), so the rest of recovery accounts
 * for its oxid as if it had changed nothing.
 *
 * Two kinds of transaction are not buffered.  One that the checkpoint caught
 * in progress already has its earlier changes in the trees, and the undo to
 * roll them back, so its containers are replayed as they come.  A container
 * without a WAL_REC_XID belongs to no transaction and is replayed at once too.
 *
 * Buffered changes are in no checkpointed tree, so a restartpoint must not
 * start OrioleDB replay after the oldest of them.  The startup process
 * publishes its location in recovery_held_ptr; see get_checkpoint_xlog_ptr()
 * and o_perform_checkpoint().
 *
 * One WAL container belongs to one OXID by construction (wal.c emits
 * WAL_REC_XID at most once per container; reset_local_wal_buffer() clears
 * the per-backend state on every flush_local_wal()).  Therefore the
 * buffering "splitter" is trivial: walk the container once to extract
 * oxid + fate, then append the whole container payload to that oxid's
 * buffer.
 *
 * Copyright (c) 2026, Oriole DB Inc.
 * Copyright (c) 2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/recovery/safe_recovery.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "orioledb.h"

#include "recovery/internal.h"
#include "recovery/recovery.h"
#include "recovery/safe_recovery.h"
#include "recovery/wal.h"
#include "recovery/wal_reader.h"

#include "access/xlog.h"
#include "btree/io.h"
#include "lib/ilist.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "storage/fd.h"
#include "utils/hsearch.h"
#include "utils/memutils.h"
#include "utils/wait_event.h"

#include <unistd.h>

#define SAFE_RECOVERY_DIR	ORIOLEDB_DATA_DIR "/safe_recovery"
#define SAFE_RECOVERY_FILE_FMT	SAFE_RECOVERY_DIR "/oxid_" UINT64_FORMAT ".buf"

/*
 * One flushed container belonging to a single OXID.  The payload is the
 * complete WAL record data delivered to safe_recovery_replay_container():
 * version + flags + container-flag payloads + record stream.  Stored raw
 * so the apply path can call replay_container() directly without any
 * re-encoding.
 */
typedef struct BufferedContainer
{
	dlist_node	node;
	XLogRecPtr	xlogRecPtr;
	XLogRecPtr	xlogRecEndPtr;
	Size		len;
	/* payload bytes follow inline */
} BufferedContainer;

#define BUFFERED_CONTAINER_PAYLOAD(c) ((Pointer) (((BufferedContainer *) (c)) + 1))

typedef enum
{
	SAFE_FATE_NONE,
	SAFE_FATE_COMMIT,
	SAFE_FATE_ROLLBACK,
	SAFE_FATE_JOINT_COMMIT
} SafeFate;

/*
 * Per-OXID buffer entry.
 *
 * The containers are either all in memory, in a list allocated in mcxt, or
 * all in the spill file.
 */
typedef struct SafeXactBuf
{
	OXid		oxid;			/* hash key */

	MemoryContext mcxt;
	dlist_head	containers;		/* in-memory list (empty when spilled) */
	int			container_count;
	Size		total_bytes;

	XLogRecPtr	first_lsn;
	XLogRecPtr	last_lsn;

	/* The heap xid WAL_REC_XID names, if any */
	TransactionId heap_xid;

	/*
	 * Set when WAL_REC_JOINT_COMMIT is buffered.  We wait until heap recovery
	 * fires o_xact_redo_hook for joint_heap_xid before applying.
	 */
	bool		joint_commit_pending;
	TransactionId joint_heap_xid;

	/* Spill state.  When spilled == true, containers list is empty. */
	bool		spilled;
	File		spill_file;
	char	   *spill_path;		/* palloc'd in safe_recovery_mcxt */
	off_t		spill_offset;
} SafeXactBuf;

/* On-disk header per container. */
typedef struct
{
	XLogRecPtr	xlogRecPtr;
	XLogRecPtr	xlogRecEndPtr;
	Size		len;
} SpillHeader;

static HTAB *safe_xact_hash = NULL;
static MemoryContext safe_recovery_mcxt = NULL;

/* Bytes of the buffers kept in memory */
static Size safe_recovery_mem_bytes = 0;

/* The oldest first_lsn of the buffers, as published in recovery_held_ptr */
static XLogRecPtr safe_held_lsn = InvalidXLogRecPtr;

typedef struct
{
	OXid		oxid;
	TransactionId heap_xid;
	TransactionId joint_heap_xid;
	SafeFate	fate;
	int			record_count;
} SafeScanCtx;

typedef struct
{
	OXid		oxid;
	XLogRecPtr	containerLsn;
	int			emitted;		/* per-record lines emitted */
	int			counted;		/* per-record lines that would have been
								 * emitted */
	int			max_emit;		/* rate limit (from GUC) */
} SafeLogCtx;

typedef void (*ContainerCallback) (void *arg, Pointer payload, Size len,
								   XLogRecPtr xlogRecPtr, XLogRecPtr xlogRecEndPtr);

/*
 * Reuse the same version check as the normal replay path so incompatible
 * containers are rejected early rather than buffered and then rejected
 * during apply.
 */
#define safe_scan_check_version replay_check_version

/* ---- buffering pass: extract oxid + fate from a container ---- */

/*
 * Lightweight counterpart of replay_on_record() in recovery.c.
 * Only extracts OXID and transaction fate; does not apply records.
 */
static WalParseResult
safe_scan_on_record(WalReaderState *r, WalRecord *rec)
{
	SafeScanCtx *ctx = (SafeScanCtx *) r->ctx;

	ctx->record_count++;

	switch (rec->type)
	{
		case WAL_REC_XID:
			ctx->oxid = rec->oxid;
			ctx->heap_xid = rec->heapXid;
			break;

		case WAL_REC_COMMIT:
			ctx->fate = SAFE_FATE_COMMIT;
			break;

		case WAL_REC_ROLLBACK:
			ctx->fate = SAFE_FATE_ROLLBACK;
			break;

		case WAL_REC_JOINT_COMMIT:
			ctx->fate = SAFE_FATE_JOINT_COMMIT;
			ctx->joint_heap_xid = rec->u.joint_commit.xid;
			break;

		default:
			break;
	}

	return WALPARSE_OK;
}

/* ---- log-only pass for rejected transactions ---- */

/* WalReaderState on_record callback: log each data-modifying record from a rejected container. */
static WalParseResult
safe_log_on_record(WalReaderState *r, WalRecord *rec)
{
	SafeLogCtx *ctx = (SafeLogCtx *) r->ctx;

	switch (rec->type)
	{
		case WAL_REC_XID:
		case WAL_REC_COMMIT:
		case WAL_REC_ROLLBACK:
		case WAL_REC_JOINT_COMMIT:
		case WAL_REC_RELATION:
		case WAL_REC_RELREPLIDENT:
		case WAL_REC_REPLAY_FEEDBACK:
		case WAL_REC_SWITCH_LOGICAL_XID:
			/* not user-visible mutations; skip */
			break;

		default:
			ctx->counted++;
			if (ctx->emitted < ctx->max_emit)
			{
				ereport(LOG,
						(errmsg("safe recovery: rejecting oxid=" UINT64_FORMAT
								" lsn=%X/%X op=%s oids=[%u %u %u]",
								ctx->oxid,
								LSN_FORMAT_ARGS(ctx->containerLsn),
								wal_type_name(rec->type),
								rec->oids.datoid,
								rec->oids.reloid,
								rec->oids.relnode)));
				ctx->emitted++;
			}
			break;
	}

	return WALPARSE_OK;
}

/* ---- the location restartpoints must replay from ---- */

static void
safe_held_publish(void)
{
	pg_write_barrier();
	pg_atomic_write_u64(recovery_held_ptr, safe_held_lsn);
}

/* A new buffer can't be older than the ones already there. */
static void
safe_held_add(SafeXactBuf *buf)
{
	if (XLogRecPtrIsValid(safe_held_lsn))
		return;
	safe_held_lsn = buf->first_lsn;
	safe_held_publish();
}

/*
 * Called once the buffer's changes are applied or rejected, so a
 * restartpoint that sees the location move past the buffer finds them done.
 */
static void
safe_held_remove(SafeXactBuf *buf)
{
	HASH_SEQ_STATUS seq;
	SafeXactBuf *cur;

	if (buf->first_lsn != safe_held_lsn)
		return;

	safe_held_lsn = InvalidXLogRecPtr;
	hash_seq_init(&seq, safe_xact_hash);
	while ((cur = (SafeXactBuf *) hash_seq_search(&seq)) != NULL)
	{
		if (cur == buf)
			continue;
		if (!XLogRecPtrIsValid(safe_held_lsn) || cur->first_lsn < safe_held_lsn)
			safe_held_lsn = cur->first_lsn;
	}
	safe_held_publish();
}

/* ---- spill to disk ---- */

static void
safe_spill_write_container(SafeXactBuf *buf, Pointer payload, Size len,
						   XLogRecPtr xlogRecPtr, XLogRecPtr xlogRecEndPtr)
{
	SpillHeader header;

	header.xlogRecPtr = xlogRecPtr;
	header.xlogRecEndPtr = xlogRecEndPtr;
	header.len = len;

	if (OFileWrite(buf->spill_file, (char *) &header, sizeof(header),
				   buf->spill_offset, WAIT_EVENT_DATA_FILE_WRITE) != sizeof(header) ||
		OFileWrite(buf->spill_file, (char *) payload, len,
				   buf->spill_offset + sizeof(header),
				   WAIT_EVENT_DATA_FILE_WRITE) != (int) len)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("safe recovery: could not write to \"%s\": %m",
						buf->spill_path)));
	buf->spill_offset += sizeof(header) + len;
}

/*
 * Move the buffer's containers to its spill file.  The file only lives as
 * long as this recovery, so it is never synced.
 */
static void
safe_buf_spill(SafeXactBuf *buf)
{
	dlist_iter	iter;
	Size		mem_bytes = 0;

	Assert(!buf->spilled);

	buf->spill_path = MemoryContextAlloc(safe_recovery_mcxt, MAXPGPATH);
	snprintf(buf->spill_path, MAXPGPATH, SAFE_RECOVERY_FILE_FMT, buf->oxid);
	buf->spill_file = PathNameOpenFile(buf->spill_path,
									   O_RDWR | O_CREAT | O_TRUNC | PG_BINARY);
	if (buf->spill_file < 0)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("safe recovery: could not open \"%s\": %m",
						buf->spill_path)));
	buf->spill_offset = 0;

	dlist_foreach(iter, &buf->containers)
	{
		BufferedContainer *c = dlist_container(BufferedContainer, node, iter.cur);

		safe_spill_write_container(buf, BUFFERED_CONTAINER_PAYLOAD(c), c->len,
								   c->xlogRecPtr, c->xlogRecEndPtr);
		mem_bytes += c->len;
	}

	MemoryContextReset(buf->mcxt);
	dlist_init(&buf->containers);
	safe_recovery_mem_bytes -= mem_bytes;
	buf->spilled = true;

	elog(DEBUG1,
		 "safe recovery: spilled oxid=" UINT64_FORMAT " (%d containers, "
		 UINT64_FORMAT " bytes) to %s",
		 buf->oxid, buf->container_count,
		 (uint64) buf->total_bytes, buf->spill_path);
}

/*
 * Make room in memory for a container of len bytes about to be added to buf,
 * spilling the largest in-memory buffers first.
 */
static void
safe_make_room(SafeXactBuf *buf, Size len)
{
	Size		limit = (Size) safe_recovery_buf_size_guc * (Size) 1024;

	while (!buf->spilled && safe_recovery_mem_bytes + len > limit)
	{
		HASH_SEQ_STATUS seq;
		SafeXactBuf *cur;
		SafeXactBuf *victim = NULL;

		hash_seq_init(&seq, safe_xact_hash);
		while ((cur = (SafeXactBuf *) hash_seq_search(&seq)) != NULL)
		{
			if (cur->spilled || dlist_is_empty(&cur->containers))
				continue;
			if (victim == NULL || cur->total_bytes > victim->total_bytes)
				victim = cur;
		}

		/* Nothing else to spill: the container alone exceeds the limit */
		if (victim == NULL)
			victim = buf;

		safe_buf_spill(victim);
	}
}

/* Iterate every container in a buffer (in-memory or spilled), calling cb for each. */
static void
safe_buf_foreach_container(SafeXactBuf *buf, ContainerCallback cb, void *arg)
{
	if (!buf->spilled)
	{
		dlist_iter	iter;

		dlist_foreach(iter, &buf->containers)
		{
			BufferedContainer *c = dlist_container(BufferedContainer, node, iter.cur);

			cb(arg, BUFFERED_CONTAINER_PAYLOAD(c), c->len,
			   c->xlogRecPtr, c->xlogRecEndPtr);
		}
	}
	else
	{
		off_t		offset = 0;

		while (offset < buf->spill_offset)
		{
			SpillHeader header;
			Pointer		payload;

			if (OFileRead(buf->spill_file, (char *) &header, sizeof(header),
						  offset, WAIT_EVENT_DATA_FILE_READ) != sizeof(header))
				ereport(ERROR,
						(errcode_for_file_access(),
						 errmsg("safe recovery: could not read header from \"%s\": %m",
								buf->spill_path)));
			offset += sizeof(header);

			payload = palloc(header.len);
			if (OFileRead(buf->spill_file, (char *) payload, header.len,
						  offset, WAIT_EVENT_DATA_FILE_READ) != (int) header.len)
				ereport(ERROR,
						(errcode_for_file_access(),
						 errmsg("safe recovery: could not read payload from \"%s\": %m",
								buf->spill_path)));
			offset += header.len;

			cb(arg, payload, header.len, header.xlogRecPtr, header.xlogRecEndPtr);
			pfree(payload);
		}
	}
}

/* Release all resources for a per-OXID buffer and remove it from the hash. */
static void
safe_buf_free(SafeXactBuf *buf)
{
	safe_held_remove(buf);

	if (buf->spilled)
	{
		FileClose(buf->spill_file);
		if (unlink(buf->spill_path) != 0 && errno != ENOENT)
			ereport(WARNING,
					(errcode_for_file_access(),
					 errmsg("safe recovery: could not unlink \"%s\": %m",
							buf->spill_path)));
		pfree(buf->spill_path);
	}
	else
		safe_recovery_mem_bytes -= buf->total_bytes;

	MemoryContextDelete(buf->mcxt);
	hash_search(safe_xact_hash, &buf->oxid, HASH_REMOVE, NULL);
}

/* ---- apply / discard ---- */

/* Replay one buffered container via replay_container() in recovery.c. */
static void
safe_replay_buffered_container(void *arg, Pointer payload, Size len,
							   XLogRecPtr xlogRecPtr, XLogRecPtr xlogRecEndPtr)
{
	OXid		oxid = *(OXid *) arg;

	if (!replay_container(payload, payload + len, true,
						  xlogRecPtr, xlogRecEndPtr))
		elog(ERROR,
			 "safe recovery: replay_container failed for oxid="
			 UINT64_FORMAT " at %X/%X",
			 oxid, LSN_FORMAT_ARGS(xlogRecPtr));
}

/* Replay all containers buffered for a committed OXID. */
static void
safe_buf_apply(SafeXactBuf *buf)
{
	OXid		oxid = buf->oxid;

	elog(DEBUG1,
		 "safe recovery: applying oxid=" UINT64_FORMAT
		 " containers=%d bytes=" UINT64_FORMAT " lsn=%X/%X..%X/%X spilled=%d",
		 buf->oxid, buf->container_count, (uint64) buf->total_bytes,
		 LSN_FORMAT_ARGS(buf->first_lsn), LSN_FORMAT_ARGS(buf->last_lsn),
		 buf->spilled);

	safe_buf_foreach_container(buf, safe_replay_buffered_container, &oxid);
	safe_buf_free(buf);
}

/* Log records from one rejected container for diagnostics. */
static void
safe_log_rejected_container(void *arg, Pointer payload, Size len,
							XLogRecPtr xlogRecPtr, XLogRecPtr xlogRecEndPtr)
{
	SafeLogCtx *logctx = (SafeLogCtx *) arg;
	WalReaderState r = {
		.start = payload,
		.end = payload + len,
		.ptr = payload,
		.container = {0},
		.ctx = logctx,
		.check_version = safe_scan_check_version,
		.on_container = NULL,
		.on_record = safe_log_on_record
	};

	logctx->containerLsn = xlogRecPtr;
	(void) wal_parse_container(&r, false);
}

/* Replay the oxid and fate records of one rejected container. */
static void
safe_replay_rejected_container(void *arg, Pointer payload, Size len,
							   XLogRecPtr xlogRecPtr, XLogRecPtr xlogRecEndPtr)
{
	OXid		oxid = *(OXid *) arg;

	if (!replay_container_fate_only(payload, payload + len,
									xlogRecPtr, xlogRecEndPtr))
		elog(ERROR,
			 "safe recovery: replay_container_fate_only failed for oxid="
			 UINT64_FORMAT " at %X/%X",
			 oxid, LSN_FORMAT_ARGS(xlogRecPtr));
}

/* Reject all containers for an uncommitted OXID, logging the discarded records. */
static void
safe_buf_discard(SafeXactBuf *buf, const char *reason)
{
	OXid		oxid = buf->oxid;
	SafeLogCtx	logctx = {
		.oxid = buf->oxid,
		.containerLsn = InvalidXLogRecPtr,
		.emitted = 0,
		.counted = 0,
		.max_emit = safe_recovery_log_per_xact_guc
	};

	ereport(LOG,
			(errmsg("safe recovery: rejecting transaction oxid=" UINT64_FORMAT
					" (%d containers, lsn %X/%X..%X/%X, spilled=%d): %s",
					buf->oxid, buf->container_count,
					LSN_FORMAT_ARGS(buf->first_lsn),
					LSN_FORMAT_ARGS(buf->last_lsn),
					buf->spilled, reason)));

	safe_buf_foreach_container(buf, safe_log_rejected_container, &logctx);

	if (logctx.counted > logctx.emitted)
		elog(LOG,
			 "safe recovery: rejected oxid=" UINT64_FORMAT
			 " total_data_records=%d (first %d logged, %d elided)",
			 buf->oxid, logctx.counted, logctx.emitted,
			 logctx.counted - logctx.emitted);
	else
		elog(LOG,
			 "safe recovery: rejected oxid=" UINT64_FORMAT
			 " total_data_records=%d",
			 buf->oxid, logctx.counted);

	safe_buf_foreach_container(buf, safe_replay_rejected_container, &oxid);
	safe_buf_free(buf);
}

static int
safe_buf_cmp_first_lsn(const void *a, const void *b)
{
	XLogRecPtr	la = (*(SafeXactBuf *const *) a)->first_lsn;
	XLogRecPtr	lb = (*(SafeXactBuf *const *) b)->first_lsn;

	return (la > lb) - (la < lb);
}

/*
 * The buffers in WAL order, which is the order their transactions started.
 * Applying or rejecting them can't reorder the hash under us this way.
 */
static SafeXactBuf **
safe_collect_buffers(TransactionId xid, int *nbufs)
{
	HASH_SEQ_STATUS seq;
	SafeXactBuf *cur;
	SafeXactBuf **bufs;
	int			n = 0;

	bufs = palloc(sizeof(SafeXactBuf *) *
				  Max(hash_get_num_entries(safe_xact_hash), 1));
	hash_seq_init(&seq, safe_xact_hash);
	while ((cur = (SafeXactBuf *) hash_seq_search(&seq)) != NULL)
	{
		if (TransactionIdIsValid(xid) &&
			!TransactionIdEquals(cur->joint_commit_pending ?
								 cur->joint_heap_xid : cur->heap_xid, xid))
			continue;
		bufs[n++] = cur;
	}
	qsort(bufs, n, sizeof(SafeXactBuf *), safe_buf_cmp_first_lsn);
	*nbufs = n;
	return bufs;
}

/* ---- public entry points ---- */

/* Remove stale spill files from a previous run. */
static void
safe_recovery_clean_dir(void)
{
	DIR		   *dir;
	struct dirent *de;

	dir = AllocateDir(SAFE_RECOVERY_DIR);
	if (dir == NULL)
	{
		if (errno == ENOENT)
			return;
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("safe recovery: could not open \"%s\": %m",
						SAFE_RECOVERY_DIR)));
		return;
	}

	while ((de = ReadDir(dir, SAFE_RECOVERY_DIR)) != NULL)
	{
		char		path[MAXPGPATH];

		if (strcmp(de->d_name, ".") == 0 || strcmp(de->d_name, "..") == 0)
			continue;

		snprintf(path, sizeof(path), "%s/%s", SAFE_RECOVERY_DIR, de->d_name);
		if (unlink(path) != 0 && errno != ENOENT)
			ereport(WARNING,
					(errcode_for_file_access(),
					 errmsg("safe recovery: could not unlink \"%s\": %m",
							path)));
	}

	FreeDir(dir);
}

/* Initialize the per-OXID hash and spill directory for safe recovery. */
void
safe_recovery_startup(void)
{
	HASHCTL		ctl;

	if (safe_xact_hash != NULL)
		return;

	o_verify_dir_exists_or_create(pstrdup(SAFE_RECOVERY_DIR), NULL, NULL);
	safe_recovery_clean_dir();

	safe_recovery_mcxt = AllocSetContextCreate(TopMemoryContext,
											   "safe_recovery",
											   ALLOCSET_DEFAULT_SIZES);

	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(OXid);
	ctl.entrysize = sizeof(SafeXactBuf);
	ctl.hcxt = safe_recovery_mcxt;
	safe_xact_hash = hash_create("safe_recovery oxid buffers",
								 256, &ctl,
								 HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);

	safe_recovery_mem_bytes = 0;
	safe_held_lsn = InvalidXLogRecPtr;
	safe_held_publish();
}

/*
 * Safe-recovery counterpart of replay_container() in recovery.c.
 * Instead of applying records immediately, buffers them per-OXID and
 * defers replay until the transaction's fate is known.
 */
bool
safe_recovery_replay_container(Pointer startPtr, Pointer endPtr,
							   XLogRecPtr xlogRecPtr, XLogRecPtr xlogRecEndPtr)
{
	SafeScanCtx scan = {
		.oxid = InvalidOXid,
		.heap_xid = InvalidTransactionId,
		.joint_heap_xid = InvalidTransactionId,
		.fate = SAFE_FATE_NONE,
		.record_count = 0
	};
	WalReaderState r = {
		.start = startPtr,
		.end = endPtr,
		.ptr = startPtr,
		.container = {0},
		.ctx = &scan,
		.check_version = safe_scan_check_version,
		.on_container = NULL,
		.on_record = safe_scan_on_record
	};
	WalParseResult st;
	SafeXactBuf *buf;
	bool		found;
	Size		len;

	if (safe_xact_hash == NULL)
		safe_recovery_startup();

	/* Scan the container to extract OXID and transaction fate. */
	st = wal_parse_container(&r, true);
	if (st != WALPARSE_OK)
		return false;

	if (!OXidIsValid(scan.oxid) || recovery_oxid_is_checkpoint_xid(scan.oxid))
	{
		elog(DEBUG2, "safe recovery: replaying container at %X/%X directly",
			 LSN_FORMAT_ARGS(xlogRecPtr));
		return replay_container(startPtr, endPtr, true,
								xlogRecPtr, xlogRecEndPtr);
	}

	/* Find or create the per-OXID buffer entry. */
	buf = (SafeXactBuf *) hash_search(safe_xact_hash, &scan.oxid,
									  HASH_ENTER, &found);
	if (!found)
	{
		char		ident[64];

		buf->mcxt = AllocSetContextCreate(safe_recovery_mcxt,
										  "safe_recovery oxid",
										  ALLOCSET_DEFAULT_SIZES);
		snprintf(ident, sizeof(ident), UINT64_FORMAT, scan.oxid);
		MemoryContextCopyAndSetIdentifier(buf->mcxt, ident);
		dlist_init(&buf->containers);
		buf->container_count = 0;
		buf->total_bytes = 0;
		buf->first_lsn = xlogRecPtr;
		buf->last_lsn = InvalidXLogRecPtr;
		buf->heap_xid = scan.heap_xid;
		buf->joint_commit_pending = false;
		buf->joint_heap_xid = InvalidTransactionId;
		buf->spilled = false;
		buf->spill_file = -1;
		buf->spill_path = NULL;
		buf->spill_offset = 0;
		safe_held_add(buf);
	}
	else if (!TransactionIdIsValid(buf->heap_xid))
		buf->heap_xid = scan.heap_xid;

	/* Append this container to the per-OXID buffer. */
	len = endPtr - startPtr;
	safe_make_room(buf, len);

	if (buf->spilled)
		safe_spill_write_container(buf, startPtr, len,
								   xlogRecPtr, xlogRecEndPtr);
	else
	{
		BufferedContainer *c;

		c = (BufferedContainer *) MemoryContextAlloc(buf->mcxt,
													 sizeof(BufferedContainer) + len);
		c->xlogRecPtr = xlogRecPtr;
		c->xlogRecEndPtr = xlogRecEndPtr;
		c->len = len;
		memcpy(BUFFERED_CONTAINER_PAYLOAD(c), startPtr, len);
		dlist_push_tail(&buf->containers, &c->node);
		safe_recovery_mem_bytes += len;
	}

	buf->container_count++;
	buf->total_bytes += len;
	buf->last_lsn = xlogRecEndPtr;

	/* Act on the transaction's fate if it was determined in this container. */
	switch (scan.fate)
	{
		case SAFE_FATE_NONE:
			break;

		case SAFE_FATE_COMMIT:
			safe_buf_apply(buf);
			break;

		case SAFE_FATE_ROLLBACK:
			safe_buf_discard(buf, "explicit ROLLBACK");
			break;

		case SAFE_FATE_JOINT_COMMIT:
			buf->joint_commit_pending = true;
			buf->joint_heap_xid = scan.joint_heap_xid;
			break;
	}

	return true;
}

/*
 * Safe-recovery counterpart of the joint-commit logic in
 * o_xact_redo_hook() in recovery.c, which runs right after this.
 *
 * Besides the buffers with WAL_REC_JOINT_COMMIT for xid, the heap record
 * also settles the buffers whose WAL_REC_XID names xid but which have no
 * finish record: a transaction that only got its oxid after its
 * XACT_EVENT_PRE_COMMIT never writes one.  Those are put on
 * joint_commit_list too, so o_xact_redo_hook() finishes them now.
 */
void
safe_recovery_xact_redo(TransactionId xid, XLogRecPtr lsn, bool commit)
{
	SafeXactBuf **bufs;
	int			nbufs,
				i;

	if (safe_xact_hash == NULL || !TransactionIdIsValid(xid))
		return;

	bufs = safe_collect_buffers(xid, &nbufs);
	for (i = 0; i < nbufs; i++)
	{
		SafeXactBuf *buf = bufs[i];
		OXid		oxid = buf->oxid;
		bool		joint = buf->joint_commit_pending;

		if (commit)
			safe_buf_apply(buf);
		else
			safe_buf_discard(buf, joint ? "joint heap ROLLBACK" :
							 "heap ROLLBACK");

		if (!joint)
			recovery_settle_with_heap_xid(oxid, xid);
	}
	pfree(bufs);
}

/*
 * Reject any OXIDs still buffered at end-of-WAL (implicit abort).
 *
 * Without cleanup, recovery only stops (recovery_target_action = shutdown)
 * and the next start continues it: the buffered transactions may still
 * finish, so leave them, and recovery_held_ptr keeps the shutdown
 * restartpoint from passing them.
 */
void
safe_recovery_finish(bool cleanup)
{
	SafeXactBuf **bufs;
	int			nbufs,
				i;

	if (safe_xact_hash == NULL || !cleanup)
		return;

	/*
	 * Anything still buffered at end-of-WAL never committed.  Treat as
	 * implicit abort and emit LOG output.  The fate records replayed for them
	 * leave their oxids in progress, for recovery_finish() to abort them or
	 * settle them with their heap transaction.
	 */
	bufs = safe_collect_buffers(InvalidTransactionId, &nbufs);
	for (i = 0; i < nbufs; i++)
		safe_buf_discard(bufs[i], bufs[i]->joint_commit_pending ?
						 "no heap COMMIT observed for JOINT_COMMIT" :
						 "no COMMIT observed");
	pfree(bufs);

	Assert(!XLogRecPtrIsValid(safe_held_lsn));
	MemoryContextDelete(safe_recovery_mcxt);
	safe_recovery_mcxt = NULL;
	safe_xact_hash = NULL;
	safe_recovery_mem_bytes = 0;

	safe_recovery_clean_dir();
}
