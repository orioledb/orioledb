/*-------------------------------------------------------------------------
 *
 * control.h
 *		Declarations for control file.
 *
 * Copyright (c) 2024-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/include/checkpoint/control.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef __CHECKPOINT_CONTROL_H__
#define __CHECKPOINT_CONTROL_H__

#include "postgres.h"

#include "orioledb.h"

typedef struct
{
	UndoLocation lastUndoLocation;
	UndoLocation checkpointRetainStartLocation;
	UndoLocation checkpointRetainEndLocation;
} CheckpointUndoInfo;

#define NUM_CHECKPOINTABLE_UNDO_LOGS	2

/*
 * Bump every time CheckpointControl structure changes its format.
 * Also on-the-flight conversion routine should be added to
 * check_checkpoint_control()
 */
#define ORIOLEDB_CHECKPOINT_CONTROL_VERSION	2

/*
 * CheckpointControl.binaryVersion packs two 16-bit values into one uint32,
 * following the PG_PROTOCOL(major,minor) pattern from libpq/pqcomm.h.
 * Old clusters wrote just ORIOLEDB_BINARY_VERSION, so checkpointVersion reads as 0.
 */
#define PACK_BINARY_VERSION(bin, chkp) \
	(((uint32) (bin)) | ((uint32) (chkp) << 16))
#define UNPACK_BINARY_VERSION(v)		((v) & 0xFFFF)
#define UNPACK_CHECKPOINT_VERSION(v)	((v) >> 16)

/*
 * To ensure correct reading of controlFileVersion, changes in struct layout
 * are permitted only between .controlFileVersion and .crc, that
 * should be the last.
 */
typedef struct
{
	uint64		controlIdentifier;
	uint32		lastCheckpointNumber;
	uint32		controlFileVersion;
	CommitSeqNo lastCSN;
	OXid		lastXid;
	UndoLocation lastUndoLocation;
	XLogRecPtr	toastConsistentPtr;
	XLogRecPtr	replayStartPtr;
	XLogRecPtr	sysTreesStartPtr;
	uint64		mmapDataLength;
	CheckpointUndoInfo undoInfo[NUM_CHECKPOINTABLE_UNDO_LOGS];
	UndoLocation checkpointRetainStartLocation;
	UndoLocation checkpointRetainEndLocation;
	OXid		checkpointRetainXmin;
	OXid		checkpointRetainXmax;
	uint32		binaryVersion;
	bool		s3Mode;

	/*
	 * orioledb_checksums_enabled
	 */
	bool		checksums_enabled;

	/*
	 * PG_VERSION_NUM of the server that wrote this control file.  A change of
	 * the major version means the version-dependent system caches (the
	 * OSysCache trees) were serialized by a different PG and must be rebuilt
	 * -- see reset of rebuildable sys-cache trees at startup.
	 */
	uint32		pgVersion;
	/* CRC of all fields above. It should be last */
	pg_crc32c	crc;
} CheckpointControl;

#define CONTROL_FILENAME    ORIOLEDB_DATA_DIR"/control"

#define REWIND_KEYS_FILENAME_FORMAT	ORIOLEDB_DATA_DIR"/pg_rewind_keys_%08X%08X"
#define REWIND_KEYS_READY_FORMAT		ORIOLEDB_DATA_DIR"/pg_rewind_keys.%08X%08X.ready"
#define REWIND_KEYS_PART_FORMAT		ORIOLEDB_DATA_DIR"/pg_rewind_keys.%08X%08X.%d.part"
#define REWIND_KEYS_WRITING_FORMAT	ORIOLEDB_DATA_DIR"/pg_rewind_keys.%08X%08X.%d.writing"
#define REWIND_KEYS_MAGIC			0x4F524B32U /* "ORK2" */
#define REWIND_KEYS_PART_MAGIC		0x4F525032U /* "ORP2" */
#define REWIND_KEYS_FORMAT_VERSION	1
#define REWIND_KEYS_FINAL_HEADER_SIZE	36
#define REWIND_KEYS_PART_HEADER_SIZE	48

#define GetCheckpointableUndoLog(i) \
	(AssertMacro((i) >= 0 && (i) < 2), \
		(i) == 0 ? UndoLogRegular : UndoLogSystem)

/*
 * Physical size of the orioledb_data/control file.  Note that this is considerably
 * bigger than the actually used size (ie, sizeof(CheckpointControl)).
 * The idea is to keep the physical size constant independent of format
 * changes, so that get_checkpoint_control_data will deliver a suitable wrong-version
 * message instead of a read error if it's looking at an incompatible file.
 */
#define CHECKPOINT_CONTROL_FILE_SIZE	8192

extern bool get_checkpoint_control_data(CheckpointControl *control);
extern void check_checkpoint_control(CheckpointControl *control);
extern void write_checkpoint_control(CheckpointControl *control);
extern void write_orioledb_version_file(void);

#endif							/* __CHECKPOINT_CONTROL_H__ */
