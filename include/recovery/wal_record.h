/*-------------------------------------------------------------------------
 *
 * wal_record.h
 *	  WAL records list. The exact representation of a WAL record is determined
 *	  by a X-Macro, which is not defined in this file; it can be defined by the
 *	  caller for special purposes.
 *
 * Copyright (c) 2026, Oriole DB Inc.
 * Copyright (c) 2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/include/recovery/wal_record.h
 *
 *-------------------------------------------------------------------------
 */

#ifndef __WAL_RECORD_H__
#define __WAL_RECORD_H__

/* Flags of a WAL container */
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
 *	uint16 version, uint16 flags, uint64 switchpoint, uint64 xmin,
 *	uint32 payload length
 *
 * xmin is the promoted node's globalXmin at the switchpoint: no WAL after
 * the switchpoint names an oxid below it, on either timeline.
 *
 * A promotion logs one or more records: the first one has
 * REWIND_KEYS_FIRST, the last one has REWIND_KEYS_LAST.
 */
#define REWIND_KEYS_WAL_VERSION		3
#define REWIND_KEYS_WAL_HEADER_SIZE	24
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

/*
 * WAL record types
 *
 * WAL_REC_REINSERT:
 *   UPDATE with changed pkey represented as DELETE + INSERT in OrioleDB but
 *   externally exported as an UPDATE in logical decoding
 *
 * WAL_REC_SWITCH_LOGICAL_XID:
 *   Record type for a case when both heap and Oriole apply changes within a
 *   single transaction, so one logical xid is assigned by heap, and the other
 *   is assigned by Oriole.
 *   This record defines a connection between Oriole's sub-transaction xid and
 *   a xid of the top heap transaction which is needed for logical decoder.
 *   Otherwise, without this connection, main transaction suddenly becomes
 *   split into two independent parts.
 *   From logical decoder's point of view this looks like two independent
 *   transactions but in fact internally related to each other. This situation
 *   outcomes in troubles for logical decoder with visibility of heap
 *   modifications in Oriole's sub-part due to incorrect state of the
 *   MVCC-historical snapshot.
 *
 * WAL_REC_SUBXACT_ABORT:
 *   Aborts a released subtransaction whose enclosing savepoint is rolled
 *   back.  The reorder buffer keeps every savepoint as a child of the
 *   top-level transaction, so the rollback of the enclosing savepoint does
 *   not reach a savepoint released inside it.  Recovery ignores the record:
 *   undo already rolls back the changes.
 */

#define ORIOLE_WAL_RECORDS(X) \
	X(WAL_REC_XID,                   1, "XID",                wal_parse_rec_xid) \
	X(WAL_REC_COMMIT,                2, "COMMIT",             wal_parse_rec_finish) \
	X(WAL_REC_ROLLBACK,              3, "ROLLBACK",           wal_parse_rec_finish) \
	X(WAL_REC_RELATION,              4, "RELATION",           wal_parse_rec_relation) \
	X(WAL_REC_INSERT,                5, "INSERT",             wal_parse_rec_modify) \
	X(WAL_REC_UPDATE,                6, "UPDATE",             wal_parse_rec_modify) \
	X(WAL_REC_DELETE,                7, "DELETE",             wal_parse_rec_modify) \
	X(WAL_REC_O_TABLES_META_LOCK,    8, "META_LOCK",          wal_parse_empty) \
	X(WAL_REC_O_TABLES_META_UNLOCK,  9, "META_UNLOCK",        wal_parse_rec_o_tables_meta_unlock) \
	X(WAL_REC_SAVEPOINT,            10, "SAVEPOINT",          wal_parse_rec_savepoint) \
	X(WAL_REC_ROLLBACK_TO_SAVEPOINT,11, "RB_TO_SP",           wal_parse_rec_rollback_to_savepoint) \
	X(WAL_REC_JOINT_COMMIT,         12, "JOINT_COMMIT",       wal_parse_rec_joint_commit) \
	X(WAL_REC_TRUNCATE,             13, "TRUNCATE",           wal_parse_rec_truncate) \
	X(WAL_REC_BRIDGE_ERASE,         14, "BRIDGE_ERASE",       wal_parse_rec_bridge_erase) \
	X(WAL_REC_REINSERT,             15, "REINSERT",           wal_parse_rec_modify) \
	X(WAL_REC_REPLAY_FEEDBACK,      16, "REPLAY_FEEDBACK",    wal_parse_empty) \
	X(WAL_REC_SWITCH_LOGICAL_XID,   17, "SWITCH_LOGICAL_XID", wal_parse_rec_switch_logical_xid) \
	X(WAL_REC_RELREPLIDENT,         18, "RELREPLIDENT",       wal_parse_rec_relreplident) \
	X(WAL_REC_DATABASE_COPY,        19, "DATABASE_COPY",      wal_parse_rec_dbcopy) \
	X(WAL_REC_DATABASE_CREATE_COPY, 20, "DATABASE_CREATE_COPY", wal_parse_rec_dbcreate_copy) \
	X(WAL_REC_DATABASE_TEMPLATE_CHECKPOINT, 21, "DATABASE_TEMPLATE_CHECKPOINT", wal_parse_rec_dbcreate_copy) \
	X(WAL_REC_CIC_WRITERS_DIRECT,   22, "CIC_WRITERS_DIRECT", wal_parse_rec_cic_phase) \
	X(WAL_REC_CIC_DRAIN_BARRIER,    23, "CIC_DRAIN_BARRIER",  wal_parse_rec_cic_phase) \
	X(WAL_REC_CIC_INDEX_VALID,      24, "CIC_INDEX_VALID",    wal_parse_rec_cic_phase) \
	X(WAL_REC_UPDATE_PARTIAL,       25, "UPDATE_PARTIAL",     wal_parse_rec_modify) \
	X(WAL_REC_SUBXACT_ABORT,        26, "SUBXACT_ABORT",      wal_parse_rec_subxact_abort) \
	X(WAL_REC_RELATION_SHORT,       27, "RELATION_SHORT",     wal_parse_rec_relation_short) \
	X(WAL_REC_XID_SHORT,            28, "XID_SHORT",          wal_parse_rec_xid_short)

/*
 * Of the CIC records above only CIC_INDEX_VALID is emitted; the other two
 * reserve the numbering a future catchup mode needs.  See OIndexState in
 * include/catalog/o_indices.h.
 */
typedef enum
{
#define X(sym, val, name, fn) sym = (val),
	ORIOLE_WAL_RECORDS(X)
#undef X
} WalRecordType;

#endif							/* __WAL_RECORD_H__ */
