/*-------------------------------------------------------------------------
 *
 * wal.c
 *		Routines dealing with WAL for orioledb.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/recovery/wal.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "orioledb.h"

#include "access/xlog.h"
#include "access/xloginsert.h"
#include "catalog/sys_trees.h"
#include "recovery/recovery.h"
#include "recovery/wal.h"
#include "recovery/wal_partial.h"
#include "recovery/wal_record.h"
#include "tableam/descr.h"
#include "transam/oxid.h"
#include "utils/stopevent.h"

#include "replication/message.h"
#include "replication/origin.h"
#include "storage/proc.h"

static void add_rel_wal_record(ORelOids oids, OIndexType type, uint32 version, uint32 base_version);

typedef struct
{
	int			buffer_offset;
	bool		has_material_changes;
	bool		contains_xid;
	bool		contains_switch_xid;
	ORelOids	oids;
	OIndexType	ix_type;
	char		buffer[LOCAL_WAL_BUFFER_SIZE];
} LocalWal;

static LocalWal local_wal;

static void add_finish_wal_record(uint8 rec_type, OXid xmin);
static void add_joint_commit_wal_record(TransactionId xid, OXid xmin,
										bool subTransaction);
static void add_xid_wal_record(OXid oxid, TransactionId logicalXid);
static void add_xid_wal_record_if_needed(void);
static void flush_local_wal_if_needed(int required_length);
static inline void add_local_modify(uint8 record_type, OTuple record, uint32 length, OTuple record2, uint32 length2);
static void add_modify_wal_record_extended(uint8 rec_type, BTreeDescr *desc,
										   OTuple tuple, uint32 length, OTuple tuple2, uint32 length2, char relreplident, uint32 version, uint32 base_version);
static void add_oversized_modify_wal_record(uint8 rec_type, ORelOids oids,
											OIndexType type, OTuple tuple,
											uint32 length, OTuple tuple2,
											uint32 length2, bool write_two_tuples,
											char relreplident, uint32 version,
											uint32 base_version);
static void add_relreplident_wal_record(char relreplident);
static XLogRecPtr log_logical_wal_container(Pointer ptr, int length, bool withXactTime);
static XLogRecPtr log_logical_wal_container_with_payload(Pointer ptr, int length,
														 Pointer payload1, int payload1_length,
														 Pointer payload2, int payload2_length,
														 bool withXactTime);
static void flush_local_wal_buffer(void);
static void reset_local_wal_buffer(void);
static inline void add_local_modify_header(uint8 record_type, OTuple record1,
										   uint32 length1, OTuple record2,
										   uint32 length2);

#define XID_RESERVED_LENGTH ((local_wal.contains_xid) ? 0 : sizeof(WALRecXid))

void
add_modify_wal_record(uint8 rec_type, BTreeDescr *desc,
					  OTuple tuple, uint32 length, char relreplident, uint32 version, uint32 base_version)
{
	OTuple		nulltup;

	O_TUPLE_SET_NULL(nulltup);
	add_modify_wal_record_extended(rec_type, desc, tuple, length, nulltup, 0, relreplident, version, base_version);
}

/*
 * Extended version of add_modify_wal_record for WAL records that can accommodate two tuples.
 * This is used for UPDATE/DELETE with REPLICA IDENTITY FULL and for REINSERT
 */
static void
add_modify_wal_record_extended(uint8 rec_type, BTreeDescr *desc,
							   OTuple tuple, uint32 length, OTuple tuple2, uint32 length2, char relreplident, uint32 version, uint32 base_version)
{
	int			required_length;
	ORelOids	oids = desc->oids;
	OIndexType	type = desc->type;
	bool		write_two_tuples;

	elog(DEBUG4, "[%s] rec_type %d oids [ %u %u %u ]", __func__, rec_type, oids.datoid, oids.reloid, oids.relnode);

	/* Do not write WAL during recovery */
	if (OXidIsValid(recovery_oxid))
		return;

	if (!IS_SYS_TREE_OIDS(oids) && type == oIndexPrimary)
	{
		OIndexDescr *id = (OIndexDescr *) desc->arg;

		oids = id->tableOids;
		type = oIndexInvalid;
	}

	Assert(!is_recovery_process());
	Assert(rec_type == WAL_REC_INSERT || rec_type == WAL_REC_UPDATE ||
		   rec_type == WAL_REC_DELETE || rec_type == WAL_REC_REINSERT ||
		   rec_type == WAL_REC_UPDATE_PARTIAL);
	Assert(!O_TUPLE_IS_NULL(tuple));

	write_two_tuples = (rec_type == WAL_REC_REINSERT || (rec_type == WAL_REC_UPDATE && relreplident == REPLICA_IDENTITY_FULL));

	if (!write_two_tuples)
	{
		Assert(length2 == 0);
		Assert(O_TUPLE_IS_NULL(tuple2));
		required_length = sizeof(WALRecModify1) + length;
	}
	else
	{
		Assert(length2 > 0);
		Assert(!O_TUPLE_IS_NULL(tuple2));
		required_length = sizeof(WALRecModify2) + length + length2;
	}


	elog(DEBUG4, "add_modify_wal_record_extended length1 %u length2 %u", length, length2);
	if (!ORelOidsIsEqual(local_wal.oids, oids) || type != local_wal.ix_type)
		required_length += sizeof(WALRecRelation);

	if (relreplident != REPLICA_IDENTITY_DEFAULT)
		required_length += sizeof(WALRecRelReplident);

	/*
	 * A REPLICA IDENTITY FULL old tuple carries its TOASTed attributes
	 * inline, so a modify record has no bound the local buffer could satisfy.
	 * Such a record gets a WAL container of its own.
	 */
	if (sizeof(WALRecXid) + sizeof(WALRecRelation) + sizeof(WALRecRelReplident) +
		required_length > LOCAL_WAL_BUFFER_SIZE)
	{
		add_oversized_modify_wal_record(rec_type, oids, type, tuple, length,
										tuple2, length2, write_two_tuples,
										relreplident, version, base_version);
		return;
	}

	flush_local_wal_if_needed(required_length);
	Assert(local_wal.buffer_offset + required_length + XID_RESERVED_LENGTH <= LOCAL_WAL_BUFFER_SIZE);

	add_xid_wal_record_if_needed();

	if (!ORelOidsIsEqual(local_wal.oids, oids) || type != local_wal.ix_type)
	{
		add_rel_wal_record(oids, type, version, base_version);
		if (relreplident != REPLICA_IDENTITY_DEFAULT)
			add_relreplident_wal_record(relreplident);
	}

	add_local_modify(rec_type, tuple, length, tuple2, length2);
}

/*
 * Write a modify record that the local WAL buffer cannot hold.
 *
 * The record gets a container of its own: the buffer holds only its headers,
 * and the tuple bytes go straight into the XLog record, so a large old tuple
 * is never copied.  Everything already buffered is flushed first, so WAL
 * order is unchanged.
 */
static void
add_oversized_modify_wal_record(uint8 rec_type, ORelOids oids, OIndexType type,
								OTuple tuple, uint32 length, OTuple tuple2,
								uint32 length2, bool write_two_tuples,
								char relreplident, uint32 version,
								uint32 base_version)
{
	OTuple		nulltup;

	O_TUPLE_SET_NULL(nulltup);

	flush_local_wal_buffer();
	Assert(local_wal.buffer_offset == 0);

	add_xid_wal_record_if_needed();
	add_rel_wal_record(oids, type, version, base_version);
	if (relreplident != REPLICA_IDENTITY_DEFAULT)
		add_relreplident_wal_record(relreplident);

	add_local_modify_header(rec_type, tuple, length,
							write_two_tuples ? tuple2 : nulltup, length2);

	START_CRIT_SECTION();
	log_logical_wal_container_with_payload(local_wal.buffer,
										   local_wal.buffer_offset,
										   tuple.data, length,
										   write_two_tuples ? tuple2.data : NULL,
										   write_two_tuples ? length2 : 0,
										   false);
	reset_local_wal_buffer();
	local_wal.has_material_changes = true;
	END_CRIT_SECTION();
}

void
add_bridge_erase_wal_record(BTreeDescr *desc, ItemPointer iptr, uint32 version, uint32 base_version)
{
	int			required_length;
	ORelOids	oids = desc->oids;
	OIndexType	type = desc->type;
	WALRecBridgeErase *rec;

	/* Do not write WAL during recovery */
	if (OXidIsValid(recovery_oxid))
		return;

	if (!IS_SYS_TREE_OIDS(oids) && type == oIndexPrimary)
	{
		OIndexDescr *id = (OIndexDescr *) desc->arg;

		oids = id->tableOids;
		type = oIndexInvalid;
	}

	Assert(!is_recovery_process());

	required_length = sizeof(WALRecBridgeErase);

	if (!ORelOidsIsEqual(local_wal.oids, oids) || type != local_wal.ix_type)
		required_length += sizeof(WALRecRelation);

	flush_local_wal_if_needed(required_length);
	Assert(local_wal.buffer_offset + required_length + XID_RESERVED_LENGTH <= LOCAL_WAL_BUFFER_SIZE);

	if (OXidIsValid(get_current_oxid_if_any()))
		add_xid_wal_record_if_needed();

	if (!ORelOidsIsEqual(local_wal.oids, oids) || type != local_wal.ix_type)
		add_rel_wal_record(oids, type, version, base_version);

	Assert(local_wal.buffer_offset + sizeof(*rec) + XID_RESERVED_LENGTH <= LOCAL_WAL_BUFFER_SIZE);

	rec = (WALRecBridgeErase *) (&local_wal.buffer[local_wal.buffer_offset]);
	rec->recType = WAL_REC_BRIDGE_ERASE;
	memcpy(rec->iptr, iptr, sizeof(rec->iptr));
	local_wal.buffer_offset += sizeof(*rec);
}

/*
 * Adds the record to the local_wal.buffer.
 */
static inline void
add_local_modify_header(uint8 record_type, OTuple record1, uint32 length1,
						OTuple record2, uint32 length2)
{
	Assert(!O_TUPLE_IS_NULL(record1));
	Assert(length1);

	if (!O_TUPLE_IS_NULL(record2))
	{
		/* Two-tuple modify record */
		WALRecModify2 *wal_rec;

		Assert(length2);
		Assert(local_wal.buffer_offset + sizeof(*wal_rec) + XID_RESERVED_LENGTH <= LOCAL_WAL_BUFFER_SIZE);
		wal_rec = (WALRecModify2 *) (&local_wal.buffer[local_wal.buffer_offset]);
		wal_rec->recType = record_type;
		wal_rec->tupleFormatFlags1 = record1.formatFlags;
		wal_rec->tupleFormatFlags2 = record2.formatFlags;
		memcpy(wal_rec->length1, &length1, sizeof(wal_rec->length1));
		memcpy(wal_rec->length2, &length2, sizeof(wal_rec->length2));
		local_wal.buffer_offset += sizeof(*wal_rec);
	}
	else
	{
		/* One-tuple modify record */
		WALRecModify1 *wal_rec;

		Assert(local_wal.buffer_offset + sizeof(*wal_rec) + XID_RESERVED_LENGTH <= LOCAL_WAL_BUFFER_SIZE);
		Assert(length2 == 0);

		wal_rec = (WALRecModify1 *) (&local_wal.buffer[local_wal.buffer_offset]);
		wal_rec->recType = record_type;
		wal_rec->tupleFormatFlags = record1.formatFlags;
		memcpy(wal_rec->length, &length1, sizeof(wal_rec->length));
		local_wal.buffer_offset += sizeof(*wal_rec);
	}

	local_wal.has_material_changes = true;
}

/*
 * Same, with the tuple bytes appended to the buffer.  Only for records the
 * buffer can hold; see add_oversized_modify_wal_record() for the rest.
 */
static inline void
add_local_modify(uint8 record_type, OTuple record1, uint32 length1, OTuple record2, uint32 length2)
{
	add_local_modify_header(record_type, record1, length1, record2, length2);

	Assert(local_wal.buffer_offset + length1 + length2 + XID_RESERVED_LENGTH <= LOCAL_WAL_BUFFER_SIZE);

	memcpy(&local_wal.buffer[local_wal.buffer_offset], record1.data, length1);
	local_wal.buffer_offset += length1;
	if (!O_TUPLE_IS_NULL(record2))
	{
		memcpy(&local_wal.buffer[local_wal.buffer_offset], record2.data, length2);
		local_wal.buffer_offset += length2;
	}
}

XLogRecPtr
wal_commit(OXid oxid, TransactionId logicalXid, bool isAutonomous)
{
	XLogRecPtr	walPos;
	int			recLength;

	Assert(!is_recovery_process());

	if (!local_wal.has_material_changes)
	{
		local_wal.buffer_offset = 0;
		local_wal.ix_type = oIndexInvalid;
		ORelOidsSetInvalid(local_wal.oids);
		return InvalidXLogRecPtr;
	}

	recLength = sizeof(WALRecFinish) + ((synchronous_commit >= SYNCHRONOUS_COMMIT_REMOTE_APPLY) ? sizeof(WALRec) : 0);
	flush_local_wal_if_needed(recLength);
	Assert(local_wal.buffer_offset + recLength + XID_RESERVED_LENGTH <= LOCAL_WAL_BUFFER_SIZE);

	if (!local_wal.contains_xid)
		add_xid_wal_record(oxid, logicalXid);

	if (STOPEVENT_CONDITION(STOPEVENT_BEFORE_PRE_COMMIT_WAL_FINISH, NULL))
		elog(PANIC, "stop event \"before_pre_commit_wal_finish\" fired");

	add_finish_wal_record(WAL_REC_COMMIT, pg_atomic_read_u64(&xid_meta->runXmin));
	walPos = flush_local_wal(true, !isAutonomous);

	if (STOPEVENT_CONDITION(STOPEVENT_AFTER_FLUSH_LOCAL_WAL, NULL))
		elog(ERROR, "stop event \"after_flush_local_wal\" fired");

	local_wal.has_material_changes = false;

	return walPos;
}

XLogRecPtr
wal_joint_commit(OXid oxid, TransactionId logicalXid, TransactionId xid,
				 bool subTransaction)
{
	XLogRecPtr	walPos;

	Assert(!is_recovery_process());

	flush_local_wal_if_needed(sizeof(WALRecJointCommit));
	Assert(local_wal.buffer_offset + sizeof(WALRecJointCommit) + XID_RESERVED_LENGTH <= LOCAL_WAL_BUFFER_SIZE);

	if (!local_wal.contains_xid)
		add_xid_wal_record(oxid, logicalXid);

	add_joint_commit_wal_record(xid, pg_atomic_read_u64(&xid_meta->runXmin),
								subTransaction);
	walPos = flush_local_wal(!subTransaction, false);
	local_wal.has_material_changes = false;

	/*
	 * Don't need to flush local WAL, because we only commit if builtin
	 * transaction commits.
	 */
	return walPos;
}

void
wal_after_commit()
{
	ODBProcData *curProcData = GET_CUR_PROCDATA();

	pg_atomic_write_u64(&curProcData->commitInProgressXlogLocation, OWalInvalidCommitPos);
}

void
wal_rollback(OXid oxid, TransactionId logicalXid, bool isAutonomous)
{
	XLogRecPtr	wait_pos;

	if (!local_wal.has_material_changes)
	{
		local_wal.buffer_offset = 0;
		local_wal.ix_type = oIndexInvalid;
		ORelOidsSetInvalid(local_wal.oids);
		return;
	}

	Assert(!is_recovery_process());

	/*
	 * An ERROR after the ROLLBACK is buffered would re-run the abort and
	 * buffer a second one.
	 */
	START_CRIT_SECTION();
	flush_local_wal_if_needed(sizeof(WALRecFinish));
	Assert(local_wal.buffer_offset + sizeof(WALRecFinish) + XID_RESERVED_LENGTH <= LOCAL_WAL_BUFFER_SIZE);

	if (!local_wal.contains_xid)
		add_xid_wal_record(oxid, logicalXid);

	add_finish_wal_record(WAL_REC_ROLLBACK,
						  pg_atomic_read_u64(&xid_meta->runXmin));
	wait_pos = flush_local_wal(false, !isAutonomous);
	local_wal.has_material_changes = false;

	elog(DEBUG4, "ROLLBACK oxid " UINT64_FORMAT " logicalXid %u",
		 oxid, logicalXid);

	if (synchronous_commit > SYNCHRONOUS_COMMIT_OFF)
		XLogFlush(wait_pos);
	END_CRIT_SECTION();
}

/*
 * Emit a stand-alone WAL_REC_ROLLBACK on behalf of an in-flight oxid that
 * recovery_finish() aborted in memory after end-of-redo.
 *
 * Streaming standbys eagerly apply each modify record marked
 * COMMITSEQNO_INPROGRESS and rely on a later WAL_REC_COMMIT/ROLLBACK to
 * resolve the verdict.  The primary's normal abort path (wal_rollback) gates
 * on local_wal.has_material_changes — but the startup process that runs
 * recovery_finish() never wrote those records into its own local_wal buffer
 * (the original primary did, before it crashed), so wal_rollback() would
 * silently no-op.  Without an explicit ROLLBACK marker on the wire, the
 * standby holds the oxid INPROGRESS forever and livelocks on the next
 * conflicting modify (orioledb/orioledb#876).
 *
 * Must be called after LocalSetXLogInsertAllowed() — i.e. from the
 * after_checkpoint_cleanup_hook with flags=0, not from inside rm_cleanup
 * itself, which still runs with XLogInsertAllowed() == false.
 */
void
wal_emit_recovery_finish_rollback(OXid oxid, TransactionId logicalXid)
{
	XLogRecPtr	wait_pos;

	Assert(!is_recovery_process());
	Assert(local_wal.buffer_offset == 0);
	Assert(!local_wal.contains_xid);

	add_xid_wal_record(oxid, logicalXid);
	add_finish_wal_record(WAL_REC_ROLLBACK,
						  pg_atomic_read_u64(&xid_meta->runXmin));
	wait_pos = flush_local_wal(false, false);
	local_wal.has_material_changes = false;

	elog(DEBUG1, "recovery-finish ROLLBACK oxid " UINT64_FORMAT " logicalXid %u %X/%X",
		 oxid, logicalXid, LSN_FORMAT_ARGS(wait_pos));

	XLogFlush(wait_pos);
}

static void
add_finish_wal_record(uint8 rec_type, OXid xmin)
{
	WALRecFinish *rec;
	int			recLength PG_USED_FOR_ASSERTS_ONLY;
	CommitSeqNo csn;

	Assert(!is_recovery_process());
	Assert(rec_type == WAL_REC_COMMIT || rec_type == WAL_REC_ROLLBACK);

	if (STOPEVENT_CONDITION(STOPEVENT_ADD_FINISH_WAL, NULL))
		elog(ERROR, "stop event \"add_finish_wal\" fired");

	recLength = sizeof(WALRecFinish);
	if (rec_type == WAL_REC_COMMIT &&
		synchronous_commit >= SYNCHRONOUS_COMMIT_REMOTE_APPLY)
		recLength += sizeof(WALRec);

	Assert(local_wal.buffer_offset + recLength + XID_RESERVED_LENGTH <= LOCAL_WAL_BUFFER_SIZE);

	if (rec_type == WAL_REC_COMMIT &&
		synchronous_commit >= SYNCHRONOUS_COMMIT_REMOTE_APPLY)
	{
		WALRec	   *feedbackRec = (WALRec *) (&local_wal.buffer[local_wal.buffer_offset]);

		feedbackRec->recType = WAL_REC_REPLAY_FEEDBACK;
		local_wal.buffer_offset += sizeof(*feedbackRec);
	}

	rec = (WALRecFinish *) (&local_wal.buffer[local_wal.buffer_offset]);
	rec->recType = rec_type;
	memcpy(rec->xmin, &xmin, sizeof(xmin));
	csn = pg_atomic_read_u64(&TRANSAM_VARIABLES->nextCommitSeqNo);
	memcpy(rec->csn, &csn, sizeof(csn));

	local_wal.buffer_offset += sizeof(*rec);

	local_wal.contains_switch_xid = false;
}

static void
add_joint_commit_wal_record(TransactionId xid, OXid xmin, bool subTransaction)
{
	WALRecJointCommit *rec;
	CommitSeqNo csn;

	Assert(!is_recovery_process());

	flush_local_wal_if_needed(sizeof(*rec));

	Assert(local_wal.buffer_offset + sizeof(*rec) + XID_RESERVED_LENGTH <= LOCAL_WAL_BUFFER_SIZE);

	add_xid_wal_record_if_needed();

	rec = (WALRecJointCommit *) (&local_wal.buffer[local_wal.buffer_offset]);
	rec->recType = WAL_REC_JOINT_COMMIT;
	memcpy(rec->xid, &xid, sizeof(xid));
	memcpy(rec->xmin, &xmin, sizeof(xmin));
	csn = pg_atomic_read_u64(&TRANSAM_VARIABLES->nextCommitSeqNo);
	memcpy(rec->csn, &csn, sizeof(csn));
	rec->subTransaction = subTransaction ? 1 : 0;
	local_wal.buffer_offset += sizeof(*rec);

	local_wal.contains_switch_xid = false;
}

/*
 * Returns size of a new record.
 */
static void
add_xid_wal_record(OXid oxid, TransactionId logicalXid)
{
	WALRecXid  *rec;
	TransactionId heapXid;
	ODBProcData *procData = GET_CUR_PROCDATA();
	XidVXidMapElement *vxidElem;

	Assert(!local_wal.contains_xid);
	local_wal.contains_xid = true;
	Assert(!is_recovery_process());
	Assert(OXidIsValid(oxid));
	Assert(local_wal.buffer_offset + sizeof(*rec) <= LOCAL_WAL_BUFFER_SIZE);

	heapXid = GetTopTransactionIdIfAny();

	/*
	 * Let a checkpoint record what recovery would have learned from this
	 * record, had it started before it.
	 */
	vxidElem = &procData->vxids[procData->autonomousNestingLevel];
	if (vxidElem->oxid == oxid)
	{
		if (!TransactionIdIsValid(vxidElem->heapXid))
			vxidElem->heapXid = heapXid;
		if (!TransactionIdIsValid(vxidElem->logicalXid))
			vxidElem->logicalXid = logicalXid;
		pg_write_barrier();
	}

	/* Only logical decoding reads the logical xid */
	if (wal_level < WAL_LEVEL_LOGICAL && !TransactionIdIsValid(heapXid))
	{
		WALRecXidShort *srec;

		srec = (WALRecXidShort *) (&local_wal.buffer[local_wal.buffer_offset]);
		srec->recType = WAL_REC_XID_SHORT;
		memcpy(srec->oxid, &oxid, sizeof(OXid));
		local_wal.buffer_offset += sizeof(*srec);
		return;
	}

	rec = (WALRecXid *) (&local_wal.buffer[local_wal.buffer_offset]);
	rec->recType = WAL_REC_XID;
	memcpy(rec->oxid, &oxid, sizeof(OXid));
	memcpy(rec->logicalXid, &logicalXid, sizeof(TransactionId));
	memcpy(rec->heapXid, &heapXid, sizeof(TransactionId));

	local_wal.buffer_offset += sizeof(*rec);
}

static void
add_xid_wal_record_if_needed(void)
{
	if (!local_wal.contains_xid)
	{
		OXid		oxid = get_current_oxid_if_any();
		TransactionId logicalXid = get_current_logical_xid();

		Assert(oxid != InvalidOXid);
		add_xid_wal_record(oxid, logicalXid);
	}
}

static void
add_relreplident_wal_record(char relreplident)
{
	WALRecRelReplident *rec = (WALRecRelReplident *) (&local_wal.buffer[local_wal.buffer_offset]);
	Oid			ix_oid = InvalidOid;

	Assert(!is_recovery_process());
	Assert(local_wal.buffer_offset + sizeof(*rec) + XID_RESERVED_LENGTH <= LOCAL_WAL_BUFFER_SIZE);

	rec->recType = WAL_REC_RELREPLIDENT;
	rec->relreplident = relreplident;
	memcpy(rec->relreplident_ix_oid, &ix_oid, sizeof(Oid));

	local_wal.buffer_offset += sizeof(*rec);
}

static void
add_rel_wal_record(ORelOids oids, OIndexType type, uint32 version, uint32 base_version)
{
	OXid		runXmin;
	CommitSeqNo csn;
	CommandId	cid;

	WALRecRelation *rec = (WALRecRelation *) (&local_wal.buffer[local_wal.buffer_offset]);

	Assert(!is_recovery_process());
	Assert(local_wal.buffer_offset + sizeof(*rec) + XID_RESERVED_LENGTH <= LOCAL_WAL_BUFFER_SIZE);

	/*
	 * xmin, csn, cid, version and base_version are only read by logical
	 * decoding, and without wal_level = logical no slot can decode this WAL:
	 * a slot only reads WAL written after it is created.  Leaving them out
	 * saves 28 bytes on every relation switch of every transaction.
	 */
	if (wal_level < WAL_LEVEL_LOGICAL)
	{
		WALRecRelationShort *srec = (WALRecRelationShort *) rec;

		srec->recType = WAL_REC_RELATION_SHORT;
		srec->treeType = type;
		memcpy(srec->datoid, &oids.datoid, sizeof(Oid));
		memcpy(srec->reloid, &oids.reloid, sizeof(Oid));
		memcpy(srec->relnode, &oids.relnode, sizeof(Oid));
		memcpy(srec->tablespace, &oids.spcoid, sizeof(Oid));
		local_wal.buffer_offset += sizeof(*srec);
		local_wal.ix_type = type;
		local_wal.oids = oids;
		return;
	}

	rec->recType = WAL_REC_RELATION;
	rec->treeType = type;
	memcpy(rec->datoid, &oids.datoid, sizeof(Oid));
	memcpy(rec->reloid, &oids.reloid, sizeof(Oid));
	memcpy(rec->relnode, &oids.relnode, sizeof(Oid));

	/* Since ORIOLEDB_WAL_VERSION = 17 */
	runXmin = pg_atomic_read_u64(&xid_meta->runXmin);
	memcpy(rec->xmin, &runXmin, sizeof(runXmin));

	/*
	 * Logical decoding will read the system trees at the CSN below, so retain
	 * the system undo that takes.  Before reading the CSN: the other order
	 * retains from a location that is already newer than what the CSN needs.
	 */
	if (XLogLogicalInfoActive())
	{
		set_my_logical_wal_retain_location();
		pg_read_barrier();
	}

	csn = pg_atomic_read_u64(&TRANSAM_VARIABLES->nextCommitSeqNo);
	memcpy(rec->csn, &csn, sizeof(csn));

	cid = o_get_current_command();
	memcpy(rec->cid, &cid, sizeof(cid));

	memcpy(rec->version, &version, sizeof(version));
	memcpy(rec->baseVersion, &base_version, sizeof(base_version));

	/* Since ORIOLEDB_REL_TABLESPACE_WAL_VERSION */
	memcpy(rec->tablespace, &oids.spcoid, sizeof(Oid));

	elog(DEBUG4, "[%s] WAL_REC_RELATION ADD oids [ %u %u %u ] type %d xmin/csn/cid " UINT64_FORMAT "/" UINT64_FORMAT "/%u version %u base_version %u", __func__,
		 oids.datoid, oids.reloid, oids.relnode,
		 type, runXmin, csn, cid, version, base_version);

	local_wal.buffer_offset += sizeof(*rec);

	local_wal.ix_type = type;
	local_wal.oids = oids;
}

void
add_o_tables_meta_lock_wal_record(void)
{
	WALRec	   *rec;

	Assert(!is_recovery_process());
	flush_local_wal_if_needed(sizeof(*rec));
	Assert(local_wal.buffer_offset + sizeof(*rec) + XID_RESERVED_LENGTH <= LOCAL_WAL_BUFFER_SIZE);

	add_xid_wal_record_if_needed();

	rec = (WALRec *) (&local_wal.buffer[local_wal.buffer_offset]);

	rec->recType = WAL_REC_O_TABLES_META_LOCK;

	local_wal.buffer_offset += sizeof(*rec);
}

void
add_o_tables_meta_unlock_wal_record(ORelOids oids, Oid oldRelnode)
{
	WALRecOTablesUnlockMeta *rec;

	Assert(!is_recovery_process());
	flush_local_wal_if_needed(sizeof(*rec));
	Assert(local_wal.buffer_offset + sizeof(*rec) + XID_RESERVED_LENGTH <= LOCAL_WAL_BUFFER_SIZE);

	add_xid_wal_record_if_needed();

	rec = (WALRecOTablesUnlockMeta *) (&local_wal.buffer[local_wal.buffer_offset]);

	rec->recType = WAL_REC_O_TABLES_META_UNLOCK;
	memcpy(rec->datoid, &oids.datoid, sizeof(Oid));
	memcpy(rec->reloid, &oids.reloid, sizeof(Oid));
	memcpy(rec->old_relnode, &oldRelnode, sizeof(Oid));
	memcpy(rec->new_relnode, &oids.relnode, sizeof(Oid));

	local_wal.buffer_offset += sizeof(*rec);
}

void
add_database_copy_wal_record(Oid dboid, Oid src_tblspc, Oid dst_tblspc)
{
	WALRecDbCopy *rec;

	Assert(!is_recovery_process());
	flush_local_wal_if_needed(sizeof(*rec));
	Assert(local_wal.buffer_offset + sizeof(*rec) + XID_RESERVED_LENGTH <= LOCAL_WAL_BUFFER_SIZE);

	add_xid_wal_record_if_needed();

	rec = (WALRecDbCopy *) (&local_wal.buffer[local_wal.buffer_offset]);

	rec->recType = WAL_REC_DATABASE_COPY;
	memcpy(rec->datid, &dboid, sizeof(Oid));
	memcpy(rec->src_tblspc, &src_tblspc, sizeof(Oid));
	memcpy(rec->dst_tblspc, &dst_tblspc, sizeof(Oid));

	local_wal.buffer_offset += sizeof(*rec);
}

void
add_database_create_copy_wal_record(Oid src_datoid, Oid dst_datoid)
{
	WALRecDbCreateCopy *rec;

	Assert(!is_recovery_process());
	flush_local_wal_if_needed(sizeof(*rec));
	Assert(local_wal.buffer_offset + sizeof(*rec) + XID_RESERVED_LENGTH <= LOCAL_WAL_BUFFER_SIZE);

	add_xid_wal_record_if_needed();

	rec = (WALRecDbCreateCopy *) (&local_wal.buffer[local_wal.buffer_offset]);

	rec->recType = WAL_REC_DATABASE_CREATE_COPY;
	memcpy(rec->src_datoid, &src_datoid, sizeof(Oid));
	memcpy(rec->dst_datoid, &dst_datoid, sizeof(Oid));

	local_wal.buffer_offset += sizeof(*rec);
}

void
add_database_template_checkpoint_wal_record(Oid src_datoid)
{
	WALRecDbCreateCopy *rec;
	Oid			invalid_datoid = InvalidOid;

	Assert(!is_recovery_process());
	flush_local_wal_if_needed(sizeof(*rec));
	Assert(local_wal.buffer_offset + sizeof(*rec) + XID_RESERVED_LENGTH <= LOCAL_WAL_BUFFER_SIZE);

	(void) get_current_oxid();
	add_xid_wal_record_if_needed();

	rec = (WALRecDbCreateCopy *) (&local_wal.buffer[local_wal.buffer_offset]);

	rec->recType = WAL_REC_DATABASE_TEMPLATE_CHECKPOINT;
	memcpy(rec->src_datoid, &src_datoid, sizeof(Oid));
	memcpy(rec->dst_datoid, &invalid_datoid, sizeof(Oid));

	local_wal.buffer_offset += sizeof(*rec);
}


void
add_switch_logical_xid_wal_record(TransactionId logicalXid_top, TransactionId logicalXid_sub)
{
	WALRecSwitchLogicalXid *rec;

	if (local_wal.contains_switch_xid)
		return;

	local_wal.contains_switch_xid = true;

	Assert(!is_recovery_process());
	Assert(TransactionIdIsValid(logicalXid_top));
	Assert(TransactionIdIsValid(logicalXid_sub));
	flush_local_wal_if_needed(sizeof(*rec));
	Assert(local_wal.buffer_offset + sizeof(*rec) <= LOCAL_WAL_BUFFER_SIZE);

	rec = (WALRecSwitchLogicalXid *) (&local_wal.buffer[local_wal.buffer_offset]);

	rec->recType = WAL_REC_SWITCH_LOGICAL_XID;
	memcpy(rec->topXid, &logicalXid_top, sizeof(TransactionId));
	memcpy(rec->subXid, &logicalXid_sub, sizeof(TransactionId));

	local_wal.buffer_offset += sizeof(*rec);
}

void
add_savepoint_wal_record(SubTransactionId parentSubid,
						 TransactionId parentLogicalXid)
{
	WALRecSavepoint *rec;
	TransactionId logicalXid = get_current_logical_xid();

	Assert(!is_recovery_process());
	flush_local_wal_if_needed(sizeof(*rec));
	Assert(local_wal.buffer_offset + sizeof(*rec) + XID_RESERVED_LENGTH <= LOCAL_WAL_BUFFER_SIZE);

	add_xid_wal_record_if_needed();

	rec = (WALRecSavepoint *) (&local_wal.buffer[local_wal.buffer_offset]);

	rec->recType = WAL_REC_SAVEPOINT;
	memcpy(rec->parentSubid, &parentSubid, sizeof(SubTransactionId));
	memcpy(rec->parentLogicalXid, &parentLogicalXid, sizeof(TransactionId));
	memcpy(rec->logicalXid, &logicalXid, sizeof(TransactionId));

	local_wal.buffer_offset += sizeof(*rec);
}

void
add_rollback_to_savepoint_wal_record(SubTransactionId parentSubid)
{
	WALRecRollbackToSavepoint *rec;
	OXid		runXmin;
	CommitSeqNo csn;

	Assert(!is_recovery_process());

	/*
	 * Drop the buffer's xid before sizing the flush, not after.
	 * XID_RESERVED_LENGTH is what flush_local_wal_if_needed() sets aside for
	 * the xid record, and it reads as zero while contains_xid is set, so
	 * clearing the flag afterwards asks add_xid_wal_record_if_needed() for
	 * sizeof(WALRecXid) bytes that nothing reserved.
	 */
	local_wal.contains_xid = false;
	flush_local_wal_if_needed(sizeof(*rec));
	Assert(local_wal.buffer_offset + sizeof(*rec) + XID_RESERVED_LENGTH <= LOCAL_WAL_BUFFER_SIZE);

	add_xid_wal_record_if_needed();

	rec = (WALRecRollbackToSavepoint *) (&local_wal.buffer[local_wal.buffer_offset]);

	rec->recType = WAL_REC_ROLLBACK_TO_SAVEPOINT;
	memcpy(rec->parentSubid, &parentSubid, sizeof(SubTransactionId));

	runXmin = pg_atomic_read_u64(&xid_meta->runXmin);
	memcpy(rec->xmin, &runXmin, sizeof(runXmin));
	csn = pg_atomic_read_u64(&TRANSAM_VARIABLES->nextCommitSeqNo);
	memcpy(rec->csn, &csn, sizeof(csn));

	elog(DEBUG4, "[%s] xmin " UINT64_FORMAT " csn " UINT64_FORMAT,
		 __func__, runXmin, csn);

	local_wal.buffer_offset += sizeof(*rec);

	flush_local_wal(false, false);

	/*
	 * Force adding xid record on future changes going after this rollback to
	 * sp, this is necessary for correct xids restoring in logical decoder
	 */
	local_wal.contains_xid = false;
}

void
add_subxact_abort_wal_record(TransactionId logicalXid)
{
	WALRecSubxactAbort *rec;

	Assert(!is_recovery_process());
	Assert(TransactionIdIsValid(logicalXid));
	flush_local_wal_if_needed(sizeof(*rec));
	Assert(local_wal.buffer_offset + sizeof(*rec) + XID_RESERVED_LENGTH <= LOCAL_WAL_BUFFER_SIZE);

	add_xid_wal_record_if_needed();

	rec = (WALRecSubxactAbort *) (&local_wal.buffer[local_wal.buffer_offset]);

	rec->recType = WAL_REC_SUBXACT_ABORT;
	memcpy(rec->logicalXid, &logicalXid, sizeof(TransactionId));

	local_wal.buffer_offset += sizeof(*rec);
}

/*
 * Make the next change carry a fresh xid record.
 *
 * The decoder attributes every record of a container, the commit record
 * included, to the logical xid of the last xid or savepoint record before it.
 * After a subtransaction ends and the parent's logical xid is restored, the
 * records that follow must name the parent again.
 */
void
wal_reset_xid_record(void)
{
	local_wal.contains_xid = false;
}

bool
local_wal_is_empty(void)
{
	return (local_wal.buffer_offset == 0);
}

static inline void
reset_local_wal_buffer(void)
{
	local_wal.buffer_offset = 0;
	local_wal.contains_xid = false;
	local_wal.contains_switch_xid = false;
	local_wal.ix_type = oIndexInvalid;
	ORelOidsSetInvalid(local_wal.oids);
}

/*
 * Returns end position of a new WAL container.
 */
XLogRecPtr
flush_local_wal(bool isCommit, bool withXactTime)
{
	XLogRecPtr	location;
	int			length = local_wal.buffer_offset;

	Assert(!is_recovery_process());
	Assert(length > 0);

	if (STOPEVENT_CONDITION(STOPEVENT_WAL_FLUSH, NULL))
		elog(ERROR, "stop event \"wal_flush\" fired");

	/*
	 * Put the xlog location of our commit record to the shared memory.  This
	 * will help concurrent checkpointer to wait till we do
	 * write_to_xids_queue().
	 */
	if (isCommit)
		pg_atomic_write_u64(&GET_CUR_PROCDATA()->commitInProgressXlogLocation, OWalTmpCommitPos);

	/*
	 * The buffer already holds a finish record (COMMIT/ROLLBACK/JOINT_COMMIT)
	 * at this point, it's too late to append another ROLLBACK in case of
	 * error. Mirror RecordTransactionCommit() and escalate any failure to
	 * PANIC.
	 */
	START_CRIT_SECTION();

	location = log_logical_wal_container(local_wal.buffer, length, withXactTime);

	if (isCommit)
		pg_atomic_write_u64(&GET_CUR_PROCDATA()->commitInProgressXlogLocation, location);

	reset_local_wal_buffer();
	local_wal.has_material_changes = true;

	END_CRIT_SECTION();

	return location;
}

/*
 * Hand whatever is buffered to WAL.  A no-op on an empty buffer, so it is
 * safe to call just to establish ordering.
 */
static void
flush_local_wal_buffer(void)
{
	Assert(!is_recovery_process());

	if (local_wal.buffer_offset == 0)
		return;

	if (STOPEVENT_CONDITION(STOPEVENT_WAL_FLUSH, NULL))
		elog(ERROR, "stop event \"wal_flush\" fired");

	START_CRIT_SECTION();
	log_logical_wal_container(local_wal.buffer, local_wal.buffer_offset, false);
	reset_local_wal_buffer();
	local_wal.has_material_changes = true;
	END_CRIT_SECTION();
}

static void
flush_local_wal_if_needed(int required_length)
{
	Assert(!is_recovery_process());
	if (local_wal.buffer_offset + required_length + XID_RESERVED_LENGTH > LOCAL_WAL_BUFFER_SIZE)
		flush_local_wal_buffer();
}

/*
 * Emit one WAL container.  The tuple bytes of an oversized modify record are
 * passed as payload rather than copied into a buffer first, so the container
 * is byte-identical to a buffered one.
 */
static XLogRecPtr
log_logical_wal_container_with_payload(Pointer ptr, int length,
									   Pointer payload1, int payload1_length,
									   Pointer payload2, int payload2_length,
									   bool withXactTime)
{
	uint16		wal_version = ORIOLEDB_WAL_VERSION;
	uint8		flags = 0;
	WALRecXactInfo rec;
	WALRecOriginInfo origin;
	bool		hasOrigin = replorigin_session_origin != InvalidRepOriginId;

	Assert(ORIOLEDB_WAL_VERSION >= FIRST_ORIOLEDB_WAL_VERSION);

	XLogBeginInsert();
	XLogRegisterData((char *) (&wal_version), sizeof(wal_version));

	if (withXactTime)
		flags |= WAL_CONTAINER_HAS_XACT_INFO;

	if (hasOrigin)
		flags |= WAL_CONTAINER_HAS_ORIGIN_INFO;

	XLogRegisterData((char *) (&flags), sizeof(flags));

	if (withXactTime)
	{
		TimestampTz xactTime = GetCurrentTransactionStopTimestamp();
		TransactionId xid = GetTopTransactionIdIfAny();

		memcpy(rec.xactTime, &xactTime, sizeof(xactTime));
		memcpy(rec.xid, &xid, sizeof(xid));

		XLogRegisterData((char *) &rec, sizeof(rec));
	}

	if (hasOrigin)
	{
		RepOriginId origin_id = replorigin_session_origin;
		XLogRecPtr	origin_lsn = replorigin_session_origin_lsn;

		memcpy(origin.origin_id, &origin_id, sizeof(origin_id));
		memcpy(origin.origin_lsn, &origin_lsn, sizeof(origin_lsn));
		XLogRegisterData((char *) &origin, sizeof(origin));
	}

	XLogRegisterData(ptr, length);

	if (payload1 != NULL && payload1_length > 0)
		XLogRegisterData(payload1, payload1_length);
	if (payload2 != NULL && payload2_length > 0)
		XLogRegisterData(payload2, payload2_length);

	if (STOPEVENT_CONDITION(STOPEVENT_BEFORE_XLOG_INSERT, NULL))
		elog(PANIC, "stop event \"before_xlog_insert\" fired");

	return XLogInsert(ORIOLEDB_RMGR_ID, ORIOLEDB_XLOG_CONTAINER);
}

/*
 * A container whose whole content is `ptr`.
 */
static XLogRecPtr
log_logical_wal_container(Pointer ptr, int length, bool withXactTime)
{
	return log_logical_wal_container_with_payload(ptr, length, NULL, 0, NULL, 0,
												  withXactTime);
}

/*
 * Makes WAL insert record.
 */
void
o_wal_insert(BTreeDescr *desc, OTuple tuple, char relreplident, uint32 version)
{
	OTuple		wal_record;
	bool		call_pfree;
	int			size;

	elog(DEBUG4, "[%s] [ %u %u %u ] version %u", __func__,
		 desc->oids.datoid, desc->oids.reloid, desc->oids.relnode,
		 version);

	Assert(!O_TUPLE_IS_NULL(tuple));
	wal_record = recovery_rec_insert(desc, tuple, &call_pfree, &size);
	Assert(desc->type != oIndexToast);
	add_modify_wal_record(WAL_REC_INSERT, desc, wal_record, size, relreplident,
						  version, O_TABLE_INVALID_VERSION	/* Asserted no base
						    * version for non TOAST */ );
	if (call_pfree)
		pfree(wal_record.data);
}

/*
 * Makes WAL update record.
 */
void
o_wal_update(BTreeDescr *desc, OTuple tuple, OTuple oldtuple, char relreplident, uint32 version)
{
	OTuple		wal_record1;
	OTuple		wal_record2;
	bool		call_pfree1;
	bool		call_pfree2 = false;
	int			size1;
	int			size2;

	elog(DEBUG4, "[%s] [ %u %u %u ] version %u", __func__,
		 desc->oids.datoid, desc->oids.reloid, desc->oids.relnode,
		 version);

	Assert(!O_TUPLE_IS_NULL(tuple));
	wal_record1 = recovery_rec_update(desc, tuple, &call_pfree1, &size1);
	Assert(desc->type != oIndexToast);

	/*
	 * For REPLICA_IDENTITY_FULL include new and old tuples into
	 * WAL_REC_UPDATE
	 */
	if (relreplident != REPLICA_IDENTITY_FULL)
	{
		add_modify_wal_record(WAL_REC_UPDATE, desc, wal_record1, size1, relreplident,
							  version, O_TABLE_INVALID_VERSION	/* Asserted no base
							    * version for non TOAST */ );
	}
	else
	{
		Assert(!O_TUPLE_IS_NULL(oldtuple));
		wal_record2 = recovery_rec_update(desc, oldtuple, &call_pfree2, &size2);
		add_modify_wal_record_extended(WAL_REC_UPDATE, desc, wal_record1, size1, wal_record2, size2, relreplident,
									   version, O_TABLE_INVALID_VERSION /* Asserted no base
									     * version for non TOAST */ );
		if (call_pfree2)
			pfree(wal_record2.data);
	}

	if (call_pfree1)
		pfree(wal_record1.data);
}

/*
 * Makes WAL record for an update of a table row from oldTuple, as stored in
 * the primary index, to tuple.
 *
 * Below wal_level = logical only replay reads the record, so it can carry the
 * changed fields alone, see src/recovery/wal_partial.c.  oldWalTuple is what
 * a full record carries as the old tuple.
 */
void
o_wal_update_row(OIndexDescr *primary, OTuple tuple, OTuple oldTuple,
				 OTuple oldWalTuple, char relreplident, uint32 version)
{
	BTreeDescr *desc = &primary->desc;

	if (!XLogLogicalInfoActive() &&
		!primary->bridging && !primary->primaryIsCtid &&
		!O_TUPLE_IS_NULL(oldTuple))
	{
		StringInfoData buf;
		OTuple		payload;

		initStringInfo(&buf);
		if (o_wal_partial_update_payload(primary, version, oldTuple, tuple,
										 &buf) &&
			buf.len < o_btree_len(desc, tuple, OTupleLength))
		{
			payload.formatFlags = 0;
			payload.data = buf.data;
			add_modify_wal_record(WAL_REC_UPDATE_PARTIAL, desc, payload,
								  buf.len, relreplident, version,
								  O_TABLE_INVALID_VERSION);
			pfree(buf.data);
			return;
		}
		pfree(buf.data);
	}

	o_wal_update(desc, tuple, oldWalTuple, relreplident, version);
}

/*
 * Makes WAL delete record.
 */
void
o_wal_delete(BTreeDescr *desc, OTuple tuple, char relreplident, uint32 version)
{
	OTuple		wal_record;
	bool		call_pfree;
	int			size;

	elog(DEBUG4, "[%s] [ %u %u %u ] version %u", __func__,
		 desc->oids.datoid, desc->oids.reloid, desc->oids.relnode,
		 version);

	Assert(!O_TUPLE_IS_NULL(tuple));
	wal_record = recovery_rec_delete(desc, tuple, &call_pfree, &size, relreplident);
	Assert(desc->type != oIndexToast);
	add_modify_wal_record(WAL_REC_DELETE, desc, wal_record, size, relreplident,
						  version, O_TABLE_INVALID_VERSION	/* Asserted no base
						    * version for non TOAST */ );

	if (call_pfree)
		pfree(wal_record.data);
}

/*
 * Makes WAL delete+insert record.
 */
void
o_wal_reinsert(BTreeDescr *desc, OTuple oldtuple, OTuple newtuple, char relreplident, uint32 version)
{
	OTuple		oldrecord;
	OTuple		newrecord;
	bool		new_call_pfree;
	bool		old_call_pfree;
	int			newsize;
	int			oldsize;

	Assert(!O_TUPLE_IS_NULL(newtuple));
	Assert(!O_TUPLE_IS_NULL(oldtuple));

	oldrecord = recovery_rec_delete(desc, oldtuple, &old_call_pfree, &oldsize, relreplident);
	newrecord = recovery_rec_insert(desc, newtuple, &new_call_pfree, &newsize);
	Assert(desc->type != oIndexToast);
	add_modify_wal_record_extended(WAL_REC_REINSERT, desc, newrecord, newsize, oldrecord, oldsize, relreplident,
								   version, O_TABLE_INVALID_VERSION /* Asserted no base
								     * version for non TOAST */ );
	if (old_call_pfree)
	{
		pfree(oldrecord.data);
	}
	if (new_call_pfree)
	{
		pfree(newrecord.data);
	}
}

/* Could be used only for system trees and bridge trees that are not replicated logically */
void
o_wal_delete_key(BTreeDescr *desc, OTuple key, bool is_bridge_index, uint32 version)
{
	OTuple		wal_record;
	bool		call_pfree;
	int			size;

	Assert(IS_SYS_TREE_OIDS(desc->oids) || is_bridge_index);
	Assert(!O_TUPLE_IS_NULL(key));
	wal_record = recovery_rec_delete_key(desc, key, &call_pfree, &size);
	Assert(desc->type != oIndexToast);
	add_modify_wal_record(WAL_REC_DELETE, desc, wal_record, size, REPLICA_IDENTITY_DEFAULT,
						  version, O_TABLE_INVALID_VERSION	/* Asserted no base
						    * version for non TOAST */ );

	if (call_pfree)
		pfree(wal_record.data);
}

void
add_truncate_wal_record(ORelOids oids)
{
	WALRecTruncate *rec;

	Assert(!is_recovery_process());
	flush_local_wal_if_needed(sizeof(*rec));
	Assert(local_wal.buffer_offset + sizeof(*rec) + XID_RESERVED_LENGTH <= LOCAL_WAL_BUFFER_SIZE);

	add_xid_wal_record_if_needed();

	rec = (WALRecTruncate *) (&local_wal.buffer[local_wal.buffer_offset]);

	rec->recType = WAL_REC_TRUNCATE;
	memcpy(rec->datoid, &oids.datoid, sizeof(Oid));
	memcpy(rec->reloid, &oids.reloid, sizeof(Oid));
	memcpy(rec->relnode, &oids.relnode, sizeof(Oid));

	local_wal.buffer_offset += sizeof(*rec);
}

/*
 * Emit a CIC phase-transition record.  The record rides along on the issuing
 * transaction's oxid, so the usual add_xid_wal_record_if_needed() prefix
 * applies.
 *
 * Only WAL_REC_CIC_INDEX_VALID is emitted by this revision, when the index
 * becomes visible to readers.  WAL_REC_CIC_WRITERS_DIRECT and
 * WAL_REC_CIC_DRAIN_BARRIER exist so that the record numbering a future
 * catchup mode needs is reserved now; nothing writes them yet.  See
 * OIndexState in include/catalog/o_indices.h.
 */
void
add_cic_phase_wal_record(uint8 recType,
						 ORelOids indexOids, ORelOids tableOids,
						 uint32 indexVersion)
{
	WALRecCICPhase *rec;

	Assert(!is_recovery_process());
	Assert(recType == WAL_REC_CIC_WRITERS_DIRECT ||
		   recType == WAL_REC_CIC_DRAIN_BARRIER ||
		   recType == WAL_REC_CIC_INDEX_VALID);
	Assert(indexOids.datoid == tableOids.datoid);

	flush_local_wal_if_needed(sizeof(*rec));
	Assert(local_wal.buffer_offset + sizeof(*rec) + XID_RESERVED_LENGTH <= LOCAL_WAL_BUFFER_SIZE);

	add_xid_wal_record_if_needed();

	rec = (WALRecCICPhase *) (&local_wal.buffer[local_wal.buffer_offset]);
	rec->recType = recType;
	memcpy(rec->datoid, &indexOids.datoid, sizeof(Oid));
	memcpy(rec->reloid, &indexOids.reloid, sizeof(Oid));
	memcpy(rec->relnode, &indexOids.relnode, sizeof(Oid));
	memcpy(rec->tableReloid, &tableOids.reloid, sizeof(Oid));
	memcpy(rec->tableRelnode, &tableOids.relnode, sizeof(Oid));
	memcpy(rec->indexVersion, &indexVersion, sizeof(uint32));

	local_wal.buffer_offset += sizeof(*rec);

	local_wal.ix_type = oIndexInvalid;
	ORelOidsSetInvalid(local_wal.oids);
}

bool
get_local_wal_has_material_changes(void)
{
	return local_wal.has_material_changes;
}

void
set_local_wal_has_material_changes(bool value)
{
	local_wal.has_material_changes = value;
}
