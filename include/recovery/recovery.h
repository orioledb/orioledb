/*-------------------------------------------------------------------------
 *
 * recovery.h
 *		External declarations for orioledb engine recovery.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/include/recovery/recovery.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef __RECOVERY_H__
#define __RECOVERY_H__

#include "btree/btree.h"
#include "recovery/internal.h"
#include "btree/page_contents.h"

extern void o_recovery_start_hook(void);
extern void orioledb_redo(XLogReaderState *record);
extern void o_xact_redo_hook(TransactionId xid, XLogRecPtr lsn, bool commit);
extern void o_recovery_pause_sync(void);
extern void o_recovery_finish_hook(bool cleanup);
extern void o_emit_recovery_finish_rollbacks(void);

/* Keys of the rows recovery_finish() rolls back, for pg_rewind */
extern bool rewind_keys_capturing;
extern void rewind_keys_capture(BTreeDescr *desc, BTreeOperationType action,
								OTuple tuple, bool isKey, OXid oxid);
extern void rewind_keys_start(int worker_id);
extern void rewind_keys_remove_parts(void);
extern void rewind_keys_finish_process(int worker_id);
extern void rewind_keys_captured_all(XLogRecPtr switchpoint, OXid xid_floor);
extern void rewind_keys_save(XLogRecPtr switchpoint);
extern bool rewind_tree_revived(ORelOids oids);

/*
 * Whether a redo callback meets a tuple its own transaction wrote, and so
 * must roll it back instead of overwriting it.  Not while replay_rewind()
 * applies the rewind file: every row there is the source's version and
 * overwrites the target's, and all of them run under REWIND_OXID, so a tuple
 * with that oxid may be left by another row or by an earlier rewind, whose
 * undo is gone.
 */
extern bool rewind_rows_applying;
extern void rewind_freeze_tombstone(BTreeDescr *desc, OInMemoryBlkno blkno,
									BTreeLeafTuphdr *hdr);
extern void rewind_keep_deleted_row(BTreeDescr *desc, OTuple tuple);
extern bool rewind_take_deleted_row(OTableDescr *descr, OTuple *row);
extern bool rewind_deleted_row_index_needs_scan(int ix);
extern void apply_rewind_old_row(OTableDescr *descr, OTuple row, OXid oxid);
#define RECOVERY_WRITTEN_BY(xactInfo, oxid) \
	(!rewind_rows_applying && XACT_INFO_WRITTEN_BY((xactInfo), (oxid)))
extern void rewind_keys_desc(StringInfo buf, XLogReaderState *record);

extern Size recovery_shmem_needs(void);
extern void recovery_shmem_init(Pointer ptr, bool found);
extern bool is_recovery_process(void);
extern CommitSeqNo recovery_map_oxid_csn(OXid oxid, bool *found);
extern bool recovery_can_rollback_conflict(UndoLogType undoType, OXid oxid,
										   UndoLocation undoLocation);
extern void idx_workers_shutdown(void);
extern void recovery_send_worker_oids(dsm_handle seg_handle);
extern bool recovery_idx_workers_all_alive(void);
extern bool recovery_idx_leader_alive(void);
extern void update_proc_retain_undo_location(int worker_id);

static inline bool
is_recovery_in_progress(void)
{
	return is_recovery_process() || RecoveryInProgress();
}

extern XLogRecPtr recovery_get_effective_replay_ptr(void);
extern XLogRecPtr recovery_restart_held_ptr(void);
extern bool recovery_is_safe_mode(void);
extern XLogRecPtr recovery_checkpoint_pin(XLogRecPtr replayPtr);
extern void recovery_wait_checkpoint_pin(XLogRecPtr redoPtr);

extern bool orioledb_recovery_stops_before_hook(XLogReaderState *record,
												TransactionId *recordXid,
												TimestampTz *recordXtime);

extern int	recovery_queue_size_guc;
extern int	recovery_pool_size_guc;
extern int	recovery_idx_pool_size_guc;
extern OXid recovery_oxid;
extern TransactionId recoveryHeapTransactionId;
extern pg_atomic_uint64 *recovery_finished_list_ptr;
extern pg_atomic_uint64 *recovery_rewind_keys_switchpoint;

typedef struct BTreeDescr BTreeDescr;

extern OTuple recovery_rec_insert(BTreeDescr *desc, OTuple tuple, bool *allocated, int *size);
extern OTuple recovery_rec_update(BTreeDescr *desc, OTuple tuple, bool *allocated, int *size);
extern OTuple recovery_rec_delete(BTreeDescr *desc, OTuple tuple, bool *allocated, int *size, char relreplident);
extern OTuple recovery_rec_delete_key(BTreeDescr *desc, OTuple key, bool *allocated, int *size);

extern void recovery_cleanup_old_files(uint32 max_chkp_num,
									   bool before_recovery);

extern void recovery_load_state_from_file(int worker_id, uint32 chkpnum, bool shutdown);
extern void recovery_main_before_checkpoint_wait(void);
extern void recovery_main_after_checkpoint_wait(void);
extern bool check_recovery_workers_finished(void);
extern XLogRecPtr recovery_get_current_ptr(void);

#endif							/* __RECOVERY_H__ */
