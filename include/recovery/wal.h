/*-------------------------------------------------------------------------
 *
 * wal.h
 * 		WAL declarations for orioledb.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/include/recovery/wal.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef __WAL_H__
#define __WAL_H__

#include "btree/btree.h"
#include "storage/itemptr.h"

#define WAL_REC_NONE           (0)

#define WAL_CONTAINER_HAS_XACT_INFO		(1U << 0)
#define WAL_CONTAINER_HAS_ORIGIN_INFO	(1U << 1)

/*
 * Current WAL version of OrioleDB.
 * Bump it when WAL format changes compared to previous release.
 * ORIOLEDB_WAL_VERSION makes sense and should be converted even between
 * different ORIOLEDB_BINARY_VERSION's. This is unlike
 * ORIOLEDB_SYS_TREE_VERSION, ORIOLEDB_PAGE_VERSION and
 * ORIOLEDB_COMPRESS_VERSION (see big comment on versioning
 * in include/orioledb.h)
 */
#define ORIOLEDB_WAL_VERSION (21)

/*
 * ORIOLEDB_XLOG_REWIND_KEYS record: the header, then the entries of the keys
 * the promotion rolled back, see rewind_keys_capture().  The header is
 * network byte order:
 *
 *	uint16 version, uint16 flags, uint64 switchpoint, uint32 payload length
 *
 * A promotion logs one or more records: the first one has
 * REWIND_KEYS_FIRST, the last one has REWIND_KEYS_LAST.
 */
#define REWIND_KEYS_WAL_VERSION		2
#define REWIND_KEYS_WAL_HEADER_SIZE	16
#define REWIND_KEYS_FIRST	(1 << 0)
#define REWIND_KEYS_LAST	(1 << 1)

/*
 * Value has been fixed at the moment of introducing WAL versioning.
 * WAL versions before FIRST_ORIOLEDB_WAL_VERSION are treated as zero
 * and still supported for on-the fly conversion to the current
 * ORIOLEDB_WAL_VERSION. (Exact value follows the fact that before
 * WAL version was introduced in the beginning of the WAL container,
 * WAL container started from rec_type byte with at most 4 lower bits
 * occupied. So it's a way to distinguish pre-WAL version container
 * from the container with WAL version.)
 *
 * We should never change this value.
 */
#define FIRST_ORIOLEDB_WAL_VERSION (16)

/*
 * Particular WAL version when per-container flags were added to WAL container.
 *
 * We should never change this value.
 */
#define ORIOLEDB_CONTAINER_FLAGS_WAL_VERSION (17)

/*
 * Particular WAL version when the relation's tablespace was added to the
 * WAL_REC_RELATION record (tablespace became part of the tree identity).
 *
 * We should never change this value.
 */
#define ORIOLEDB_REL_TABLESPACE_WAL_VERSION (18)

/*
 * WAL_REC_JOINT_COMMIT says whether it was written for a subtransaction.
 * Replay ignores the subtransaction ones: they are emitted at RELEASE
 * SAVEPOINT, long before the transaction ends, and treating them as the
 * transaction's registration leaves it registered across a window in which it
 * keeps writing -- and in which a checkpoint can pin replayStartPtr past the
 * record replay needed to see.
 */
#define ORIOLEDB_SUBXACT_JOINT_COMMIT_WAL_VERSION (19)

/*
 * WAL version that made the old tuple of a REPLICA IDENTITY FULL modify
 * record carry the TOASTed attributes inline instead of the compact
 * placeholder, the way heap's toast_flatten_tuple() does.  Such a tuple has
 * no useful bound, so the modify records' length fields grew to uint32 in the
 * same version.
 *
 * We should never change this value.
 */
#define ORIOLEDB_FLAT_OLD_TUPLE_WAL_VERSION (20)

/* Constants for commitInProgressXlogLocation */
#define OWalTmpCommitPos			(0)
#define OWalInvalidCommitPos		UINT64_MAX


/*
 * Data structures for transactions in-progress recording.
 */
typedef struct
{
	uint8		recType;
} WALRec;

typedef struct
{
	uint8		recType;
	uint8		oxid[sizeof(OXid)];
	uint8		logicalXid[sizeof(TransactionId)];
	/* Since ORIOLEDB_WAL_VERSION = 17 */
	uint8		heapXid[sizeof(TransactionId)];
} WALRecXid;

typedef struct
{
	uint8		recType;
	uint8		topXid[sizeof(TransactionId)];
	uint8		subXid[sizeof(TransactionId)];
} WALRecSwitchLogicalXid;

typedef struct
{
	uint8		recType;
	uint8		treeType;
	uint8		datoid[sizeof(Oid)];
	uint8		reloid[sizeof(Oid)];
	uint8		relnode[sizeof(Oid)];
	/* Since ORIOLEDB_WAL_VERSION = 17 */
	uint8		xmin[sizeof(OXid)];
	uint8		csn[sizeof(CommitSeqNo)];
	uint8		cid[sizeof(CommandId)];
	uint8		version[sizeof(uint32)];
	uint8		baseVersion[sizeof(uint32)];
	/* Since ORIOLEDB_REL_TABLESPACE_WAL_VERSION */
	uint8		tablespace[sizeof(Oid)];
} WALRecRelation;

/* WAL_REC_RELATION without the fields only logical decoding needs */
typedef struct
{
	uint8		recType;
	uint8		treeType;
	uint8		datoid[sizeof(Oid)];
	uint8		reloid[sizeof(Oid)];
	uint8		relnode[sizeof(Oid)];
	uint8		tablespace[sizeof(Oid)];
} WALRecRelationShort;

/*
 * WAL_REC_XID without the logical and heap xids, written below
 * wal_level = logical when the transaction has no heap xid.
 */
typedef struct
{
	uint8		recType;
	uint8		oxid[sizeof(OXid)];
} WALRecXidShort;

typedef struct
{
	uint8		recType;
	uint8		relreplident;
	uint8		relreplident_ix_oid[sizeof(Oid)];
} WALRecRelReplident;

typedef struct
{
	uint8		recType;
	uint8		datoid[sizeof(Oid)];
	uint8		reloid[sizeof(Oid)];
	uint8		old_relnode[sizeof(Oid)];
	uint8		new_relnode[sizeof(Oid)];
} WALRecOTablesUnlockMeta;

/*
 * Modify record that contains one tuple.
 *
 * The length is 32-bit because a REPLICA IDENTITY FULL old tuple carries its
 * TOASTed attributes inline and can be arbitrarily large; everything stored
 * in a B-tree still fits in O_BTREE_MAX_TUPLE_SIZE.
 */
typedef struct
{
	uint8		recType;
	uint8		tupleFormatFlags;
	uint8		length[sizeof(uint32)];
	/* tuple[length] */
} WALRecModify1;

/* Modify records that contains 2 tuples, old and new. Needed for REINSERT and for REPLICA IDENTITY FULL */
typedef struct
{
	uint8		recType;
	uint8		tupleFormatFlags1;
	uint8		tupleFormatFlags2;
	uint8		length1[sizeof(uint32)];
	uint8		length2[sizeof(uint32)];
	/* tuple1[length1] */
	/* tuple2[length2] */
} WALRecModify2;

typedef struct
{
	uint8		recType;
	uint8		parentSubid[sizeof(SubTransactionId)];
	uint8		logicalXid[sizeof(TransactionId)];
	uint8		parentLogicalXid[sizeof(TransactionId)];
} WALRecSavepoint;

typedef struct
{
	uint8		recType;
	uint8		parentSubid[sizeof(SubTransactionId)];
	uint8		xmin[sizeof(OXid)]; /* Since ORIOLEDB_WAL_VERSION = 17 */
	uint8		csn[sizeof(CommitSeqNo)];	/* Since ORIOLEDB_WAL_VERSION = 17 */
} WALRecRollbackToSavepoint;

typedef struct
{
	uint8		recType;
	uint8		logicalXid[sizeof(TransactionId)];
} WALRecSubxactAbort;

typedef struct
{
	uint8		recType;
	uint8		xid[sizeof(TransactionId)];
	uint8		xmin[sizeof(OXid)];
	uint8		csn[sizeof(CommitSeqNo)];
	/* Since ORIOLEDB_SUBXACT_JOINT_COMMIT_WAL_VERSION */
	uint8		subTransaction;
} WALRecJointCommit;

typedef struct
{
	uint8		recType;
	uint8		xmin[sizeof(OXid)];
	uint8		csn[sizeof(CommitSeqNo)];
} WALRecFinish;

typedef struct
{
	uint8		recType;
	uint8		datoid[sizeof(Oid)];
	uint8		reloid[sizeof(Oid)];
	uint8		relnode[sizeof(Oid)];
} WALRecTruncate;

/*
 * Phase-transition record for CREATE INDEX CONCURRENTLY.  recType
 * distinguishes WRITERS_DIRECT / DRAIN_BARRIER / INDEX_VALID; payload is the
 * same in all three.  See spec section 7.
 */
typedef struct
{
	uint8		recType;
	uint8		datoid[sizeof(Oid)];
	uint8		reloid[sizeof(Oid)];	/* index reloid */
	uint8		relnode[sizeof(Oid)];	/* index relnode */
	uint8		tableReloid[sizeof(Oid)];
	uint8		tableRelnode[sizeof(Oid)];
	uint8		indexVersion[sizeof(uint32)];
} WALRecCICPhase;

typedef struct
{
	uint8		recType;
	uint8		iptr[sizeof(ItemPointerData)];
} WALRecBridgeErase;

typedef struct
{
	uint8		xactTime[sizeof(TimestampTz)];
	uint8		xid[sizeof(TransactionId)];
} WALRecXactInfo;

typedef struct
{
	uint8		origin_id[sizeof(RepOriginId)];
	uint8		origin_lsn[sizeof(XLogRecPtr)];
} WALRecOriginInfo;

typedef struct
{
	uint8		recType;
	uint8		datid[sizeof(Oid)];
	uint8		src_tblspc[sizeof(Oid)];
	uint8		dst_tblspc[sizeof(Oid)];
} WALRecDbCopy;

typedef struct
{
	uint8		recType;
	uint8		src_datoid[sizeof(Oid)];
	uint8		dst_datoid[sizeof(Oid)];
} WALRecDbCreateCopy;

#define LOCAL_WAL_BUFFER_SIZE	(8192)
#define ORIOLEDB_WAL_PREFIX	"o_wal"
#define ORIOLEDB_WAL_PREFIX_SIZE (5)

#ifndef FRONTEND

extern void add_modify_wal_record(uint8 rec_type, BTreeDescr *desc,
								  OTuple tuple, uint32 length, char relreplident, uint32 version, uint32 base_version);
extern void add_bridge_erase_wal_record(BTreeDescr *desc, ItemPointer iptr, uint32 version, uint32 base_version);
extern void add_o_tables_meta_lock_wal_record(void);
extern void add_o_tables_meta_unlock_wal_record(ORelOids oids, Oid oldRelnode);
extern void add_switch_logical_xid_wal_record(TransactionId logicalXid_top, TransactionId logicalXid_sub);
extern void add_savepoint_wal_record(SubTransactionId parentSubid,
									 TransactionId parentLogicalXid);
extern void add_rollback_to_savepoint_wal_record(SubTransactionId parentSubid);
extern void add_subxact_abort_wal_record(TransactionId logicalXid);
extern void add_database_copy_wal_record(Oid dboid, Oid src_tblspc, Oid dst_tblspc);
extern void add_database_create_copy_wal_record(Oid src_datoid, Oid dst_datoid);
extern void add_database_template_checkpoint_wal_record(Oid src_datoid);
extern void wal_reset_xid_record(void);
extern bool local_wal_is_empty(void);
extern XLogRecPtr flush_local_wal(bool isCommit, bool withXactTime);
extern XLogRecPtr wal_commit(OXid oxid, TransactionId logicalXid,
							 bool isAutonomous);
extern XLogRecPtr wal_joint_commit(OXid oxid, TransactionId logicalXid,
								   TransactionId xid, bool subTransaction);
extern void wal_after_commit(void);
extern void wal_rollback(OXid oxid, TransactionId logicalXid,
						 bool isAutonomous);
extern void wal_emit_recovery_finish_rollback(OXid oxid,
											  TransactionId logicalXid);
extern void o_wal_insert(BTreeDescr *desc, OTuple tuple, char relreplident, uint32 version);
extern void o_wal_update(BTreeDescr *desc, OTuple tuple, OTuple oldtuple, char relreplident, uint32 version);
extern void o_wal_update_row(OIndexDescr *primary, OTuple tuple,
							 OTuple oldTuple, OTuple oldWalTuple,
							 char relreplident, uint32 version);
extern void o_wal_delete(BTreeDescr *desc, OTuple tuple, char relreplident, uint32 version);
extern void o_wal_delete_key(BTreeDescr *desc, OTuple key, bool is_bridge_index, uint32 version);
extern void o_wal_reinsert(BTreeDescr *desc, OTuple oldtuple, OTuple newtuple, char relreplident, uint32 version);
extern void add_truncate_wal_record(ORelOids oids);
extern void add_cic_phase_wal_record(uint8 recType,
									 ORelOids indexOids, ORelOids tableOids,
									 uint32 indexVersion);
extern bool get_local_wal_has_material_changes(void);
extern void set_local_wal_has_material_changes(bool value);
#endif							/* FRONTEND */

#endif							/* __WAL_H__ */
