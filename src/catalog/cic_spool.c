/*-------------------------------------------------------------------------
 *
 * cic_spool.c
 *		Per-backend spool files for CREATE INDEX CONCURRENTLY.
 *
 * See include/catalog/cic_spool.h for the high-level model.  This file
 * implements:
 *
 *	 - Path construction and directory creation/destruction.
 *	 - Backend-local file caching: each backend lazily opens its
 *	   spool_<backendid>.bin on first append and holds the FD until the
 *	   transaction ends.
 *	 - K-way merge reader over the stream readers, ordered by the entries'
 *	   sequence numbers.
 *
 * Spool data is NOT WAL-logged and NOT crash-recoverable: if CIC does
 * not finish, the half-built index plus the entire CIC directory are
 * discarded at startup.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/catalog/cic_spool.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "orioledb.h"
#include "catalog/cic_spool.h"

#include "btree/iterator.h"
#include "btree/modify.h"
#include "miscadmin.h"
#include "recovery/wal.h"
#include "storage/fd.h"
#include "tableam/descr.h"
#include "tableam/tree.h"
#include "utils/datum.h"
#include "utils/memutils.h"
#include "utils/wait_event.h"

#include <dirent.h>
#include <sys/stat.h>
#include <unistd.h>

/* ---------------------------------------------------------------------------
 * Local writer state.  One per backend.
 * ---------------------------------------------------------------------------
 */
typedef struct
{
	bool		valid;			/* fields below are populated */
	ORelOids	tableOids;		/* identifies which CIC this fd belongs to */
	OXid		builderOxid;	/* completes the CIC identity */
	File		file;			/* PG VFD; -1 if the CIC has no spool */
	off_t		offset;			/* current end of file */
} CICSpoolWriter;

static CICSpoolWriter local_writer = {.valid = false,.file = -1};

/*
 * The spools this backend has created as a CIC builder and has not dropped
 * yet.  An abort of the builder drops them: the CIC does not go on.
 */
typedef struct
{
	ORelOids	tableOids;
	OXid		builderOxid;
} CICSpoolDir;

static List *my_spool_dirs = NIL;

/*
 * Numbers the spool entries of all backends.
 *
 * The replay needs the changes of one index entry in the order they happened.
 * The row lock of the primary tuple serializes them, and a backend appends
 * while it holds that lock, so the order of the appends is that order.  Undo
 * locations do not give it: with per-node undo chunks a later record can get
 * a lower location.
 */
static pg_atomic_uint64 *cic_spool_seq = NULL;

/* ---------------------------------------------------------------------------
 * Reader state.
 * ---------------------------------------------------------------------------
 */
typedef struct
{
	File		file;
	off_t		offset;
	off_t		endOffset;
	bool		atEnd;
	/* lookahead */
	bool		havePeek;
	CICSpoolEntry peek;
	char	   *keyBuf;
	Size		keyBufCap;
	char	   *tupBuf;
	Size		tupBufCap;
} CICSpoolStream;

struct CICSpoolReader
{
	int			nStreams;
	CICSpoolStream *streams;
};

Size
cic_spool_shmem_needs(void)
{
	return CACHELINEALIGN(sizeof(pg_atomic_uint64));
}

void
cic_spool_shmem_init(Pointer ptr, bool found)
{
	cic_spool_seq = (pg_atomic_uint64 *) ptr;

	if (!found)
		pg_atomic_init_u64(cic_spool_seq, 0);
}

/* ---------------------------------------------------------------------------
 * Path helpers.
 * ---------------------------------------------------------------------------
 */
void
cic_spool_build_dirpath(char *buf, Size buflen,
						ORelOids tableOids, OXid builderOxid)
{
	int			n;

	n = snprintf(buf, buflen,
				 ORIOLEDB_DATA_DIR "/cic_%u_%u_%lu",
				 tableOids.datoid, tableOids.relnode,
				 (unsigned long) builderOxid);
	if (n < 0 || (Size) n >= buflen)
		elog(ERROR, "cic_spool: path buffer too small (%d/%zu)", n, buflen);
}

static void
build_filepath(char *buf, Size buflen,
			   ORelOids tableOids, OXid builderOxid, int backendId)
{
	int			n;

	n = snprintf(buf, buflen,
				 ORIOLEDB_DATA_DIR "/cic_%u_%u_%lu/spool_%d.bin",
				 tableOids.datoid, tableOids.relnode,
				 (unsigned long) builderOxid, backendId);
	if (n < 0 || (Size) n >= buflen)
		elog(ERROR, "cic_spool: file path buffer too small (%d/%zu)", n, buflen);
}

void
cic_spool_ensure_dir(ORelOids tableOids, OXid builderOxid)
{
	char		dirpath[MAXPGPATH];
	MemoryContext oldcxt;
	CICSpoolDir *spoolDir;

	oldcxt = MemoryContextSwitchTo(TopMemoryContext);
	spoolDir = palloc(sizeof(CICSpoolDir));
	spoolDir->tableOids = tableOids;
	spoolDir->builderOxid = builderOxid;
	my_spool_dirs = lappend(my_spool_dirs, spoolDir);
	MemoryContextSwitchTo(oldcxt);

	cic_spool_build_dirpath(dirpath, sizeof(dirpath), tableOids, builderOxid);
	o_verify_dir_exists_or_create(dirpath, NULL, NULL);
}

/* ---------------------------------------------------------------------------
 * Append path.
 * ---------------------------------------------------------------------------
 */

/*
 * Open this backend's spool file of the CIC.  Returns false if the CIC has
 * no spool directory: it has failed or was cut by a restart, so nothing
 * will ever replay the changes of its index.
 */
static bool
ensure_writer_open(ORelOids tableOids, OXid builderOxid)
{
	char		filepath[MAXPGPATH];
	File		file;
	off_t		size = 0;

	if (local_writer.valid &&
		local_writer.builderOxid == builderOxid &&
		ORelOidsIsEqual(local_writer.tableOids, tableOids))
		return local_writer.file >= 0;

	cic_spool_close_local();

	build_filepath(filepath, sizeof(filepath),
				   tableOids, builderOxid, MyBackendId);

	file = PathNameOpenFile(filepath, O_RDWR | O_CREAT | PG_BINARY);
	if (file < 0 && errno != ENOENT)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not open CIC spool file \"%s\": %m",
						filepath)));

	if (file >= 0)
	{
		size = FileSize(file);
		if (size < 0)
		{
			int			save_errno = errno;

			FileClose(file);
			errno = save_errno;
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("could not determine size of CIC spool file \"%s\": %m",
							filepath)));
		}
	}

	local_writer.valid = true;
	local_writer.tableOids = tableOids;
	local_writer.builderOxid = builderOxid;
	local_writer.file = file;
	local_writer.offset = size;

	return file >= 0;
}

/*
 * Append one entry to this backend's spool file of the CIC.
 */
static void
cic_spool_append(ORelOids tableOids, OXid builderOxid,
				 CICOpType opType,
				 OTuple key, uint16 keyLen,
				 OTuple tuple, uint16 tupleLen)
{
	CICSpoolEntryHdr *hdr;
	char	   *rec;
	int			recLen = sizeof(CICSpoolEntryHdr) + keyLen + tupleLen;
	int			written;

	if (!ensure_writer_open(tableOids, builderOxid))
		return;

	/* Zeroed, so that the padding of the header is defined on disk. */
	rec = palloc0(recLen);
	hdr = (CICSpoolEntryHdr *) rec;
	hdr->seq = pg_atomic_fetch_add_u64(cic_spool_seq, 1);
	hdr->opType = (uint8) opType;
	hdr->keyFormatFlags = O_TUPLE_IS_NULL(key) ? 0 : key.formatFlags;
	hdr->tupleFormatFlags = O_TUPLE_IS_NULL(tuple) ? 0 : tuple.formatFlags;
	hdr->keyLength = keyLen;
	hdr->tupleLength = tupleLen;
	if (keyLen > 0)
		memcpy(rec + sizeof(CICSpoolEntryHdr), key.data, keyLen);
	if (tupleLen > 0)
		memcpy(rec + sizeof(CICSpoolEntryHdr) + keyLen, tuple.data, tupleLen);

	written = FileWrite(local_writer.file, rec, recLen,
						local_writer.offset, WAIT_EVENT_DATA_FILE_WRITE);
	pfree(rec);
	if (written != recLen)
	{
		int			save_errno = errno;

		/* The reader takes the file size for the end of the last entry. */
		(void) FileTruncate(local_writer.file, local_writer.offset,
							WAIT_EVENT_DATA_FILE_TRUNCATE);
		errno = save_errno;
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not write CIC spool entry: %m")));
	}
	local_writer.offset += recLen;
}

void
cic_spool_close_local(void)
{
	if (!local_writer.valid)
		return;

	if (local_writer.file >= 0)
		FileClose(local_writer.file);

	local_writer.valid = false;
	local_writer.file = -1;
	local_writer.offset = 0;
	ORelOidsSetInvalid(local_writer.tableOids);
	local_writer.builderOxid = InvalidOXid;
}

/* ---------------------------------------------------------------------------
 * Reader (k-way merge).
 * ---------------------------------------------------------------------------
 */

static bool
stream_read_one(CICSpoolStream *s, CICSpoolEntry *out)
{
	int			n;
	Size		needed;
	char	   *keyBuf = NULL;
	char	   *tupBuf = NULL;

	if (s->atEnd)
		return false;
	if (s->offset >= s->endOffset)
	{
		s->atEnd = true;
		return false;
	}

	n = FileRead(s->file, (char *) &out->hdr, sizeof(out->hdr),
				 s->offset, WAIT_EVENT_DATA_FILE_READ);
	if (n != sizeof(out->hdr))
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("short CIC spool read (header): got %d of %zu",
						n, sizeof(out->hdr))));
	s->offset += sizeof(out->hdr);

	if (out->hdr.keyLength > 0)
	{
		needed = (Size) out->hdr.keyLength;
		if (s->keyBufCap < needed)
		{
			if (s->keyBuf)
				pfree(s->keyBuf);
			s->keyBuf = MemoryContextAlloc(TopMemoryContext, needed);
			s->keyBufCap = needed;
		}
		keyBuf = s->keyBuf;
		n = FileRead(s->file, keyBuf, needed,
					 s->offset, WAIT_EVENT_DATA_FILE_READ);
		if ((Size) n != needed)
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("short CIC spool read (key): got %d of %zu", n, needed)));
		s->offset += needed;
	}

	if (out->hdr.tupleLength > 0)
	{
		needed = (Size) out->hdr.tupleLength;
		if (s->tupBufCap < needed)
		{
			if (s->tupBuf)
				pfree(s->tupBuf);
			s->tupBuf = MemoryContextAlloc(TopMemoryContext, needed);
			s->tupBufCap = needed;
		}
		tupBuf = s->tupBuf;
		n = FileRead(s->file, tupBuf, needed,
					 s->offset, WAIT_EVENT_DATA_FILE_READ);
		if ((Size) n != needed)
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("short CIC spool read (tuple): got %d of %zu", n, needed)));
		s->offset += needed;
	}

	out->keyData = keyBuf;
	out->tupleData = tupBuf;
	return true;
}

static bool
stream_peek(CICSpoolStream *s)
{
	if (s->havePeek)
		return true;
	if (s->atEnd)
		return false;
	if (!stream_read_one(s, &s->peek))
		return false;
	s->havePeek = true;
	return true;
}

CICSpoolReader *
cic_spool_open_reader(ORelOids tableOids, OXid builderOxid)
{
	char		dirpath[MAXPGPATH];
	DIR		   *dir;
	struct dirent *de;
	CICSpoolReader *reader;
	int			cap = 8;
	int			n = 0;
	CICSpoolStream *streams = NULL;

	cic_spool_build_dirpath(dirpath, sizeof(dirpath), tableOids, builderOxid);

	/* The builder has created the directory, so a missing one is an error. */
	dir = AllocateDir(dirpath);

	streams = palloc(sizeof(CICSpoolStream) * cap);

	while ((de = ReadDir(dir, dirpath)) != NULL)
	{
		char		filepath[MAXPGPATH];
		File		file;
		struct stat st;

		if (strncmp(de->d_name, "spool_", 6) != 0)
			continue;

		snprintf(filepath, sizeof(filepath), "%s/%s", dirpath, de->d_name);

		file = PathNameOpenFile(filepath, O_RDONLY | PG_BINARY);
		if (file < 0)
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("could not open CIC spool \"%s\": %m", filepath)));

		if (fstat(FileGetRawDesc(file), &st) != 0)
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("could not stat CIC spool \"%s\": %m", filepath)));

		if (n >= cap)
		{
			cap *= 2;
			streams = repalloc(streams, sizeof(CICSpoolStream) * cap);
		}
		streams[n].file = file;
		streams[n].offset = 0;
		streams[n].endOffset = st.st_size;
		streams[n].atEnd = (st.st_size == 0);
		streams[n].havePeek = false;
		memset(&streams[n].peek, 0, sizeof(CICSpoolEntry));
		streams[n].keyBuf = NULL;
		streams[n].keyBufCap = 0;
		streams[n].tupBuf = NULL;
		streams[n].tupBufCap = 0;
		n++;
	}
	FreeDir(dir);

	if (n == 0)
	{
		pfree(streams);
		return NULL;
	}

	reader = palloc0(sizeof(*reader));
	reader->nStreams = n;
	reader->streams = streams;
	return reader;
}

bool
cic_spool_read_next(CICSpoolReader *reader, CICSpoolEntry *out)
{
	int			i;
	int			bestIdx = -1;

	if (reader == NULL)
		return false;

	for (i = 0; i < reader->nStreams; i++)
	{
		CICSpoolStream *s = &reader->streams[i];

		if (!stream_peek(s))
			continue;
		if (bestIdx < 0)
			bestIdx = i;
		else
		{
			CICSpoolStream *best = &reader->streams[bestIdx];

			if (s->peek.hdr.seq < best->peek.hdr.seq)
				bestIdx = i;
		}
	}

	if (bestIdx < 0)
		return false;

	/* Materialise the chosen stream's peek into `out`. */
	*out = reader->streams[bestIdx].peek;
	reader->streams[bestIdx].havePeek = false;
	return true;
}

void
cic_spool_close_reader(CICSpoolReader *reader)
{
	int			i;

	if (reader == NULL)
		return;
	for (i = 0; i < reader->nStreams; i++)
	{
		if (reader->streams[i].file >= 0)
			FileClose(reader->streams[i].file);
		if (reader->streams[i].keyBuf)
			pfree(reader->streams[i].keyBuf);
		if (reader->streams[i].tupBuf)
			pfree(reader->streams[i].tupBuf);
	}
	pfree(reader->streams);
	pfree(reader);
}

/* ---------------------------------------------------------------------------
 * Abort-side REVERSE-op emission via the orioledb undo stack.
 * ---------------------------------------------------------------------------
 *
 * Each user DML that captures a forward op first pushes a small undo
 * item carrying the same payload.  On txn / subxact abort,
 * apply_undo_stack walks the chain and fires cic_capture_undo_callback,
 * which writes a REVERSE_* entry into the spool.  The abort walks the stack
 * from the top, so the reverse entries land in the spool in the reverse
 * order of their forward ones, and the replay of both leaves the index
 * entry as it was before the transaction.
 *
 * Nothing is written if the CIC has no spool directory any more.
 */
typedef struct
{
	UndoStackItem header;
	ORelOids	tableOids;
	OXid		builderOxid;
	uint64		unused;			/* keeps the layout of items already in undo */
	uint8		opType;
	uint8		keyFormatFlags;
	uint8		tupleFormatFlags;
	uint8		pad0;
	uint16		keyLength;
	uint16		tupleLength;
	/* keyLength bytes, then tupleLength bytes, follow */
} CICCaptureUndoStackItem;

/*
 * Push an undo item whose abort callback spools the reverse of the entry.
 */
static void
cic_spool_track_for_abort(ORelOids tableOids, OXid builderOxid,
						  CICOpType opType,
						  OTuple key, uint16 keyLen,
						  OTuple tuple, uint16 tupleLen)
{
	UndoLocation location;
	CICCaptureUndoStackItem *item;
	LocationIndex size;
	char	   *payload;

	size = MAXALIGN(sizeof(CICCaptureUndoStackItem) + keyLen + tupleLen);

	item = (CICCaptureUndoStackItem *) get_undo_record_unreserved(UndoLogRegular,
																  &location,
																  size);
	item->header.type = CICCaptureUndoItemType;
	item->header.indexType = 0;
	item->header.itemSize = size;

	item->tableOids = tableOids;
	item->builderOxid = builderOxid;
	item->unused = 0;
	item->opType = (uint8) opType;
	item->keyFormatFlags = O_TUPLE_IS_NULL(key) ? 0 : key.formatFlags;
	item->tupleFormatFlags = O_TUPLE_IS_NULL(tuple) ? 0 : tuple.formatFlags;
	item->pad0 = 0;
	item->keyLength = keyLen;
	item->tupleLength = tupleLen;

	payload = (char *) item + sizeof(CICCaptureUndoStackItem);
	if (keyLen > 0)
		memcpy(payload, key.data, keyLen);
	if (tupleLen > 0)
		memcpy(payload + keyLen, tuple.data, tupleLen);

	add_new_undo_stack_item(UndoLogRegular, location);
	release_undo_size(UndoLogRegular);
}

/*
 * The undo item goes first: if the append then fails, the abort writes a
 * reverse entry with no forward one, which the replay tolerates, while a
 * forward entry nothing reverses would stay in the index.
 */
void
cic_spool_capture(ORelOids tableOids, OXid builderOxid, CICOpType opType,
				  OTuple tuple, uint16 tupleLen)
{
	OTuple		nullKey = {NULL, 0};

	if (!ensure_writer_open(tableOids, builderOxid))
		return;

	cic_spool_track_for_abort(tableOids, builderOxid, opType,
							  nullKey, 0, tuple, tupleLen);
	cic_spool_append(tableOids, builderOxid, opType,
					 nullKey, 0, tuple, tupleLen);
}

void
cic_capture_undo_callback(UndoLogType undoType,
						  UndoLocation location,
						  UndoStackItem *baseItem,
						  OXid oxid,
						  OUndoCallbackStage stage,
						  bool changeCountsValid)
{
	CICCaptureUndoStackItem *item = (CICCaptureUndoStackItem *) baseItem;
	OTuple		key;
	OTuple		tup;
	CICOpType	reverseOp;
	char	   *payload;

	if (stage != OUndoCallbackStageAbort)
		return;

	/*
	 * Validate payload sizes to prevent corrupt undo logs from causing
	 * out-of-bounds reads and leaking memory into the spool file. We must
	 * PANIC (not ERROR) because throwing an ERROR during abort or recovery is
	 * unsafe.
	 */
	if (item->header.itemSize < sizeof(CICCaptureUndoStackItem) ||
		(Size) item->keyLength + item->tupleLength >
		item->header.itemSize - sizeof(CICCaptureUndoStackItem))
		elog(PANIC, "invalid CIC undo item at location " UINT64_FORMAT,
			 (uint64) location);

	payload = (char *) item + sizeof(CICCaptureUndoStackItem);

	if (item->keyLength > 0)
	{
		key.data = payload;
		key.formatFlags = item->keyFormatFlags;
	}
	else
		O_TUPLE_SET_NULL(key);

	if (item->tupleLength > 0)
	{
		tup.data = payload + item->keyLength;
		tup.formatFlags = item->tupleFormatFlags;
	}
	else
		O_TUPLE_SET_NULL(tup);

	switch ((CICOpType) item->opType)
	{
		case CIC_OP_INSERT:
			reverseOp = CIC_OP_REVERSE_INSERT;
			break;
		case CIC_OP_DELETE:
			reverseOp = CIC_OP_REVERSE_DELETE;
			break;
		default:
			/* Reverse-of-reverse is not meaningful. */
			return;
	}

	cic_spool_append(item->tableOids, item->builderOxid,
					 reverseOp,
					 key, item->keyLength,
					 tup, item->tupleLength);
}

/* ---------------------------------------------------------------------------
 * Spool replay into the new index.
 * ---------------------------------------------------------------------------
 */

/*
 * Permissive insert callback for the *deleted*-side path: when the slot
 * we land on already holds a tombstone (deleted=true), resurrect it
 * with the new tuple bytes (Update).  This is the right thing for
 * non-unique drain (two distinct rows with the same secondary value
 * end up on different leaf keys anyway, since the leaf key includes
 * the primary key) and for unique drain (a tombstone never represents
 * a live duplicate).
 */
static OBTreeModifyCallbackAction
cic_replay_insert_callback(BTreeDescr *descr, OTuple tup, OTuple *newtup,
						   OXid oxid, OTupleXactInfo xactInfo,
						   BTreeLeafTupleDeletedStatus deleted,
						   UndoLocation location, RowLockMode *lock_mode,
						   BTreeLocationHint *hint, void *arg)
{
	return OBTreeCallbackActionUpdate;
}

static OBTreeModifyCallbackAction
cic_replay_delete_callback(BTreeDescr *descr, OTuple tup, OTuple *newtup,
						   OXid oxid, OTupleXactInfo xactInfo,
						   UndoLocation location, RowLockMode *lock_mode,
						   BTreeLocationHint *hint, void *arg)
{
	return OBTreeCallbackActionDelete;
}


uint64
cic_spool_replay_into(OIndexDescr *idx, OXid replayOxid, CommitSeqNo replayCsn)
{
	CICSpoolReader *reader;
	CICSpoolEntry entry;
	uint64		applied = 0;
	BTreeModifyCallbackInfo insertCb = {
		.waitCallback = NULL,
		.modifyCallback = NULL,
		.modifyDeletedCallback = cic_replay_insert_callback,
		.needsUndoForSelfCreated = false,
		.arg = NULL,
	};
	BTreeModifyCallbackInfo deleteCb = {
		.waitCallback = NULL,
		.modifyCallback = cic_replay_delete_callback,
		.modifyDeletedCallback = NULL,
		.needsUndoForSelfCreated = false,
		.arg = NULL,
	};

	reader = cic_spool_open_reader(idx->tableOids, idx->builderOxid);
	if (reader == NULL)
		return 0;

	while (cic_spool_read_next(reader, &entry))
	{
		OTuple		leafTup = {.data = entry.tupleData,.formatFlags = entry.hdr.tupleFormatFlags};
		OBTreeKeyBound bound;
		bool		isInsert;
		bool		isDelete;

		if (entry.hdr.tupleLength == 0 || entry.tupleData == NULL)
			continue;			/* malformed; skip defensively */

		o_fill_key_bound(idx, leafTup, BTreeKeyLeafTuple, &bound);

		switch ((CICOpType) entry.hdr.opType)
		{
			case CIC_OP_INSERT:
			case CIC_OP_REVERSE_DELETE:
				isInsert = true;
				isDelete = false;
				break;
			case CIC_OP_DELETE:
			case CIC_OP_REVERSE_INSERT:
				isInsert = false;
				isDelete = true;
				break;
			default:
				isInsert = false;
				isDelete = false;
				break;
		}

		/*
		 * Every entry is logged, also one that changes nothing here: the tree
		 * the record is replayed over comes from another scan of the table.
		 */
		if (isInsert)
		{
			(void) o_btree_modify(&idx->desc, BTreeOperationInsert,
								  leafTup, BTreeKeyLeafTuple,
								  (Pointer) &bound, BTreeKeyBound,
								  replayOxid, replayCsn, RowLockUpdate,
								  NULL, &insertCb);
			if (idx->desc.storageType == BTreeStoragePersistence)
				o_wal_insert(&idx->desc, leafTup, REPLICA_IDENTITY_DEFAULT,
							 O_TABLE_INVALID_VERSION);
		}
		else if (isDelete)
		{
			OTuple		nullTup;

			O_TUPLE_SET_NULL(nullTup);
			(void) o_btree_modify(&idx->desc, BTreeOperationDelete,
								  nullTup, BTreeKeyNone,
								  (Pointer) &bound, BTreeKeyBound,
								  replayOxid, replayCsn, RowLockUpdate,
								  NULL, &deleteCb);
			if (idx->desc.storageType == BTreeStoragePersistence)
				o_wal_delete(&idx->desc, leafTup, REPLICA_IDENTITY_DEFAULT,
							 O_TABLE_INVALID_VERSION);
		}

		applied++;
	}

	cic_spool_close_reader(reader);
	return applied;
}

/*
 * Is the unique key of the tuple in the index more than once?
 */
static bool
cic_key_is_duplicated(OIndexDescr *idx, OTuple leafTup)
{
	OBTreeKeyBound bound;
	BTreeIterator *it;
	int			found = 0;
	int			i;

	o_fill_key_bound(idx, leafTup, BTreeKeyLeafTuple, &bound);

	if (!idx->nulls_not_distinct)
	{
		for (i = 0; i < idx->nUniqueFields; i++)
		{
			if (!OIgnoreColumn(idx, i) &&
				(bound.keys[i].flags & O_VALUE_BOUND_NULL))
				return false;
		}
	}

	it = o_btree_iterator_create(&idx->desc, &bound, BTreeKeyUniqueLowerBound,
								 &o_in_progress_snapshot,
								 ForwardScanDirection);
	while (found < 2)
	{
		OTuple		tup;

		tup = o_btree_iterator_fetch(it, NULL, &bound,
									 BTreeKeyUniqueUpperBound, true, NULL);
		if (O_TUPLE_IS_NULL(tup))
			break;
		pfree(tup.data);
		found++;
	}
	btree_iterator_free(it);

	return found > 1;
}

void
cic_spool_check_unique(OIndexDescr *idx)
{
	CICSpoolReader *reader;
	CICSpoolEntry entry;
	bool		duplicated = false;

	reader = cic_spool_open_reader(idx->tableOids, idx->builderOxid);
	if (reader == NULL)
		return;

	while (!duplicated && cic_spool_read_next(reader, &entry))
	{
		OTuple		leafTup = {.data = entry.tupleData,.formatFlags = entry.hdr.tupleFormatFlags};

		CHECK_FOR_INTERRUPTS();

		if (entry.hdr.tupleLength == 0 || entry.tupleData == NULL)
			continue;

		if (entry.hdr.opType == CIC_OP_INSERT ||
			entry.hdr.opType == CIC_OP_REVERSE_DELETE)
			duplicated = cic_key_is_duplicated(idx, leafTup);
	}

	cic_spool_close_reader(reader);

	if (duplicated)
		ereport(ERROR,
				(errcode(ERRCODE_UNIQUE_VIOLATION),
				 errmsg("could not create unique index \"%s\"",
						idx->name.data),
				 errdetail("Duplicate keys exist.")));
}

/* ---------------------------------------------------------------------------
 * Cleanup.
 * ---------------------------------------------------------------------------
 */
/*
 * Remove a spool directory no writer can find any more.  Reports failures
 * as warnings: this also runs while a transaction aborts.
 */
static void
cic_remove_dir(const char *dirpath)
{
	DIR		   *dir;
	struct dirent *de;

	dir = AllocateDir(dirpath);
	if (dir == NULL)
		return;

	while ((de = ReadDirExtended(dir, dirpath, WARNING)) != NULL)
	{
		char		filepath[MAXPGPATH];

		if (strcmp(de->d_name, ".") == 0 || strcmp(de->d_name, "..") == 0)
			continue;

		snprintf(filepath, sizeof(filepath), "%s/%s", dirpath, de->d_name);
		if (unlink(filepath) != 0)
			ereport(WARNING,
					(errcode_for_file_access(),
					 errmsg("could not unlink CIC spool file \"%s\": %m",
							filepath)));
	}
	FreeDir(dir);

	if (rmdir(dirpath) != 0)
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("could not remove CIC spool directory \"%s\": %m",
						dirpath)));
}

void
cic_spool_drop_dir(ORelOids tableOids, OXid builderOxid)
{
	char		dirpath[MAXPGPATH];
	char		droppath[MAXPGPATH];
	ListCell   *lc;

	foreach(lc, my_spool_dirs)
	{
		CICSpoolDir *spoolDir = (CICSpoolDir *) lfirst(lc);

		if (spoolDir->builderOxid == builderOxid &&
			ORelOidsIsEqual(spoolDir->tableOids, tableOids))
		{
			my_spool_dirs = foreach_delete_current(my_spool_dirs, lc);
			pfree(spoolDir);
		}
	}

	cic_spool_build_dirpath(dirpath, sizeof(dirpath), tableOids, builderOxid);
	snprintf(droppath, sizeof(droppath), "%s.drop", dirpath);

	/*
	 * Writers may be creating their files right now, and only an empty
	 * directory can be removed.  Under another name no writer finds it.
	 */
	if (rename(dirpath, droppath) != 0)
	{
		if (errno != ENOENT)
			ereport(WARNING,
					(errcode_for_file_access(),
					 errmsg("could not rename CIC spool directory \"%s\": %m",
							dirpath)));
		return;
	}

	cic_remove_dir(droppath);
}

/*
 * Close the spool file a transaction has written to, so that a backend does
 * not keep the file of a finished CIC.  The abort of a CIC builder also
 * drops the spools it has created.
 */
void
cic_spool_at_xact_end(bool isCommit)
{
	cic_spool_close_local();

	while (!isCommit && my_spool_dirs != NIL)
	{
		CICSpoolDir *spoolDir = (CICSpoolDir *) linitial(my_spool_dirs);

		cic_spool_drop_dir(spoolDir->tableOids, spoolDir->builderOxid);
	}
}

void
cic_spool_cleanup_orphans(void)
{
	DIR		   *root;
	struct dirent *de;

	root = AllocateDir(ORIOLEDB_DATA_DIR);
	if (root == NULL)
		return;					/* nothing to do */

	while ((de = ReadDir(root, ORIOLEDB_DATA_DIR)) != NULL)
	{
		char		path[MAXPGPATH];

		if (strncmp(de->d_name, "cic_", 4) != 0)
			continue;

		snprintf(path, sizeof(path), "%s/%s", ORIOLEDB_DATA_DIR, de->d_name);
		cic_remove_dir(path);
	}

	FreeDir(root);
}
