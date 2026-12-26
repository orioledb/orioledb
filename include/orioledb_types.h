/*-------------------------------------------------------------------------
 *
 * orioledb_types.h
 *		Basic types and constants of OrioleDB.
 *
 * Frontend programs (the pg_rewind plugin) include this header too: keep it
 * free of anything that needs the backend.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/include/orioledb_types.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef __ORIOLEDB_TYPES_H__
#define __ORIOLEDB_TYPES_H__

#include "access/xlogdefs.h"

#define ORIOLEDB_DATA_DIR "orioledb_data"
#define ORIOLEDB_UNDO_DIR "orioledb_undo"
#define ORIOLEDB_VERSION_FILENAME ORIOLEDB_DATA_DIR "/ORIOLEDB_VERSION"
#define ORIOLEDB_RMGR_ID (129)
#define ORIOLEDB_XLOG_CONTAINER (0x00)
/* Keys of the rows a promotion rolled back, see rewind_keys_save() */
#define ORIOLEDB_XLOG_REWIND_KEYS (0x10)

/* Undo log location */
typedef uint64 UndoLocation;
#define	InvalidUndoLocation		UINT64CONST(0x2000000000000000)
#define	MaxUndoLocation			UINT64CONST(0x1FFFFFFFFFFFFFFE)
#define	UndoLocationValueMask	UINT64CONST(0x1FFFFFFFFFFFFFFF)
#define UndoLocationIsValid(loc)	(((loc) & InvalidUndoLocation) == 0)
#define UndoLocationGetValue(loc)	((loc) & UndoLocationValueMask)

/* Identifier for orioledb transaction */
typedef uint64 OXid;
#define	InvalidOXid					UINT64CONST(0x7FFFFFFFFFFFFFFF)
#define OXidIsValid(oxid)			((oxid) != InvalidOXid)
#define LXID_NORMAL_FROM			(1)

/* Index type */
typedef enum
{
	oIndexInvalid = 0,
	oIndexToast = 1,
	oIndexBridge = 2,
	oIndexPrimary = 3,
	oIndexUnique = 4,
	oIndexRegular = 5,
	oIndexExclusion = 6,
} OIndexType;

typedef struct
{
	Oid			datoid;
	Oid			reloid;
	Oid			relnode;
	Oid			spcoid;			/* tablespace: part of the tree identity,
								 * since relfilenumber uniqueness is only
								 * per-tablespace */
} ORelOids;

#define ORelOidsIsValid(oids) (OidIsValid((oids).datoid) && OidIsValid((oids).reloid) && OidIsValid((oids).relnode))
/*
 * Tree identity: (datoid, reloid, relnode).  spcoid (tablespace) is
 * deliberately NOT compared here -- reloid is already unique per relation, so
 * this triple never suffers the cross-tablespace relnode collision.  spcoid
 * matters only for the reloid-omitting keys (sys trees, seq_buf), which
 * compare it explicitly.
 */
#define ORelOidsIsEqual(l, r) ((l).datoid == (r).datoid && (l).reloid == (r).reloid && (l).relnode == (r).relnode)
#define ORelOidsSetInvalid(oids) \
	((oids).datoid = (oids).reloid = (oids).relnode = (oids).spcoid = InvalidOid)

typedef struct
{
	Pointer		data;
	uint8		formatFlags;
} OTuple;

#define O_TUPLE_IS_NULL(tup) ((tup).data == NULL)
#define O_TUPLE_SET_NULL(tup) \
	do { \
        (tup).data = NULL; \
        (tup).formatFlags = 0; \
    } while (false)

typedef struct OSnapshot
{
	CommitSeqNo csn;
	XLogRecPtr	xlogptr;
	XLogRecPtr	xmin;
	CommandId	cid;
} OSnapshot;

#endif							/* __ORIOLEDB_TYPES_H__ */
