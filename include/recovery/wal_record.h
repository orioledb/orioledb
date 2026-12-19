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
