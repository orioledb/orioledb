/*-------------------------------------------------------------------------
 *
 * cic_spool.h
 *		Per-backend spool files for CREATE INDEX CONCURRENTLY (CIC).
 *
 * During CIC, every backend that touches a row in the table being indexed
 * appends a capture entry to its own spool file under
 *
 *	   orioledb_data/cic_<datoid>_<reloid>_<builderOxid>/spool_<backendid>.bin
 *
 * Every entry takes a number from a counter all backends share, so the CIC
 * builder can do a k-way merge across all per-backend files and replay them
 * into the new index in the order they were appended.
 *
 * Spool files are NOT crash-recoverable.  If CIC does not finish the
 * whole directory is dropped at startup along with the half-built index
 * record.  See spec section 2 (architectural principles).
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/include/catalog/cic_spool.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef __CIC_SPOOL_H__
#define __CIC_SPOOL_H__

#include "orioledb.h"

#include "btree/btree.h"
#include "transam/undo.h"

/*
 * Op type stored in each spool entry.  REVERSE_* are produced when a
 * concurrent writer's transaction aborts and apply_undo_stack walks back
 * one of its DML records; they cancel the forward op when merged.
 */
typedef enum
{
	CIC_OP_INSERT = 0,
	CIC_OP_DELETE = 1,
	CIC_OP_REVERSE_INSERT = 2,	/* abort path: cancels a prior INSERT */
	CIC_OP_REVERSE_DELETE = 3	/* abort path: cancels a prior DELETE */
} CICOpType;

/*
 * On-disk header of one spool entry.  Followed by `keyLength` bytes of
 * the key tuple's data, then `tupleLength` bytes of the leaf tuple's
 * data.  `keyFormatFlags` / `tupleFormatFlags` carry the OTuple flags so
 * the bytes can be reconstituted at read time.
 */
typedef struct
{
	uint64		seq;			/* number of this append among those of all
								 * backends */
	uint8		opType;			/* CICOpType */
	uint8		keyFormatFlags;
	uint8		tupleFormatFlags;
	uint8		pad0;
	uint16		keyLength;		/* OffsetNumber-range */
	uint16		tupleLength;
} CICSpoolEntryHdr;

/*
 * In-memory representation of a fully-read entry.  `keyData` and
 * `tupleData` are owned by the reader and live until cic_spool_read_next
 * is called again or cic_spool_close_reader() is invoked.
 */
typedef struct
{
	CICSpoolEntryHdr hdr;
	char	   *keyData;		/* keyLength bytes (or NULL when keyLength ==
								 * 0) */
	char	   *tupleData;		/* tupleLength bytes (or NULL when tupleLength
								 * == 0) */
} CICSpoolEntry;

extern Size cic_spool_shmem_needs(void);
extern void cic_spool_shmem_init(Pointer ptr, bool found);

/*
 * Build the per-CIC spool directory path under ORIOLEDB_DATA_DIR.  The
 * caller-owned buffer is filled in and `*size` returned by the helper.
 */
extern void cic_spool_build_dirpath(char *buf, Size buflen,
									ORelOids tableOids, OXid builderOxid);

/*
 * Create the spool directory of the CIC this backend is starting.  It lives
 * until cic_spool_drop_dir() or the abort of a transaction of this backend.
 */
extern void cic_spool_ensure_dir(ORelOids tableOids, OXid builderOxid);

/*
 * Spool a change of an index that is being built concurrently, and make the
 * abort of the (sub)transaction spool the reverse of it.  Does nothing if
 * the CIC has no spool directory any more.
 */
extern void cic_spool_capture(ORelOids tableOids, OXid builderOxid,
							  CICOpType opType,
							  OTuple tuple, uint16 tupleLen);

/*
 * Public undo callback (registered in undoItemTypeDescrs).  Declared
 * here so undo.c can grab the function pointer at module init.
 */
struct UndoStackItem;
extern void cic_capture_undo_callback(UndoLogType undoType,
									  UndoLocation location,
									  struct UndoStackItem *baseItem,
									  OXid oxid,
									  OUndoCallbackStage stage,
									  bool changeCountsValid);

/*
 * Close this backend's cached fd, if any.
 */
extern void cic_spool_close_local(void);

extern void cic_spool_at_xact_end(bool isCommit);

/*
 * Open a k-way merge reader over every spool file in the CIC directory.
 * cic_spool_read_next yields entries in the order they were appended.
 * Returns NULL when there are no spool files (nothing to replay).
 */
typedef struct CICSpoolReader CICSpoolReader;

extern CICSpoolReader *cic_spool_open_reader(ORelOids tableOids, OXid builderOxid);
extern bool cic_spool_read_next(CICSpoolReader *reader, CICSpoolEntry *out);
extern void cic_spool_close_reader(CICSpoolReader *reader);

/*
 * Drop the entire CIC directory and all files inside.  From then on the
 * writers do not spool the changes of the index.
 */
extern void cic_spool_drop_dir(ORelOids tableOids, OXid builderOxid);

/*
 * Scan ORIOLEDB_DATA_DIR for any `cic_*` directories and remove them.
 * Called once at the end of WAL recovery (via the rmgr cleanup hook):
 * a CIC that crashed before flipping its OIndex to VALID left its spool
 * dir behind, and the OIndex record itself is rolled back by the
 * surrounding xact abort during redo, so the spool is unreachable.
 */
extern void cic_spool_cleanup_orphans(void);

/*
 * Drain the spool into a (still-being-built) index in append order
 * using a permissive modify callback (collisions become no-ops).  Both
 * forward and REVERSE_* entries are applied in their natural order: a
 * REVERSE_INSERT cancels its INSERT, etc.  Returns the number of spool
 * entries applied.  Callers run this once after the build snapshot
 * (phase 4 drain).
 */
struct OIndexDescr;
extern uint64 cic_spool_replay_into(struct OIndexDescr *idx,
									OXid replayOxid,
									CommitSeqNo replayCsn);

/*
 * Fail if a unique key the replayed spool has inserted is in the index more
 * than once.  The build has checked the rows it read against each other, so
 * this finds every duplicate the index is left with.
 */
extern void cic_spool_check_unique(struct OIndexDescr *idx);

#endif							/* __CIC_SPOOL_H__ */
