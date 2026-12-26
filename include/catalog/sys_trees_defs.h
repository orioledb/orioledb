/*-------------------------------------------------------------------------
 *
 * sys_trees_defs.h
 *		Numbers of the system trees and the keys of their chunked entries.
 *
 * Frontend programs (the pg_rewind plugin) include this header too: keep it
 * free of anything that needs the backend.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/include/catalog/sys_trees_defs.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef __SYS_TREES_DEFS_H__
#define __SYS_TREES_DEFS_H__

#include "orioledb_types.h"

#define SYS_TREES_DATOID				(1)

#define SYS_TREES_SHARED_ROOT_INFO		(1)
#define SYS_TREES_O_TABLES				(2)
#define SYS_TREES_O_INDICES				(3)
#define SYS_TREES_OPCLASS_CACHE			(4)
#define SYS_TREES_ENUM_CACHE			(5)
#define SYS_TREES_ENUMOID_CACHE			(6)
#define SYS_TREES_RANGE_CACHE			(7)
#define SYS_TREES_CLASS_CACHE			(8)
#define SYS_TREES_EXTENTS_OFF_LEN		(9)
#define SYS_TREES_EXTENTS_LEN_OFF		(10)
#define SYS_TREES_PROC_CACHE			(11)
#define SYS_TREES_TYPE_CACHE			(12)
#define SYS_TREES_AGG_CACHE				(13)
#define SYS_TREES_OPER_CACHE			(14)
#define SYS_TREES_AMOP_CACHE			(15)
#define SYS_TREES_AMPROC_CACHE			(16)
#define SYS_TREES_COLLATION_CACHE		(17)
#define SYS_TREES_DATABASE_CACHE		(18)
#define SYS_TREES_AMOP_STRAT_CACHE		(19)
#define SYS_TREES_EVICTED_DATA			(20)
#define SYS_TREES_CHKP_NUM				(21)
#define SYS_TREES_MULTIRANGE_CACHE		(22)
#define SYS_TREES_CATALOG_XID_UNDO_LOCATION		(23)
#define SYS_TREES_NUM					(23)

#define IS_SYS_TREE_OIDS(oids) \
	((oids).datoid == SYS_TREES_DATOID)

#define OIDS_EQ_SYS_TREE(oids, systree) \
	((oids).datoid == SYS_TREES_DATOID && \
	 (oids).reloid == (systree) && \
	 (oids).relnode == (systree))

#define O_TABLE_INVALID_VERSION UINT32_MAX

typedef struct
{
	ORelOids	oids;
	uint32		chunknum;
	uint32		version;
} OTableChunkKey;

typedef struct
{
	OTableChunkKey key;
	OXid		oxid;
} OTableChunkBoundKey;

typedef struct
{
	OTableChunkKey key;
	uint32		dataLength;
	char		data[FLEXIBLE_ARRAY_MEMBER];
} OTableChunk;

typedef struct
{
	OIndexType	type;
	ORelOids	oids;
	uint32		chunknum;
	uint32		version;
} OIndexChunkKey;

typedef struct
{
	OIndexChunkKey key;
	OXid		oxid;
} OIndexChunkBoundKey;

typedef struct
{
	OIndexChunkKey key;
	uint32		dataLength;
	char		data[FLEXIBLE_ARRAY_MEMBER];
} OIndexChunk;

#endif							/* __SYS_TREES_DEFS_H__ */
