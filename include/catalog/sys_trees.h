/*-------------------------------------------------------------------------
 *
 * sys_trees.h
 *		Headers for system trees
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/include/catalog/sys_trees.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef __SYS_TREES_H__
#define __SYS_TREES_H__

#include "btree/btree.h"
#include "btree/print.h"

#include "catalog/sys_trees_defs.h"

#include "utils/catcache.h"

#define IS_TYPCACHE_SYSTREE(systree) \
	((systree) == SYS_TREES_ENUM_CACHE || \
	 (systree) == SYS_TREES_ENUMOID_CACHE || \
	 (systree) == SYS_TREES_TYPE_CACHE || \
	 (systree) == SYS_TREES_MULTIRANGE_CACHE)

#define O_OPCLASS_PROSRC_MAXLEN 512

typedef struct
{
	Oid			datoid;
	Oid			relnode;
	Oid			tablespace;
} SharedRootInfoKey;

typedef struct
{
	SharedRootInfoKey key;
	BTreeRootInfo rootInfo;
	bool		placeholder;
} SharedRootInfo;

/*
 * FileExtent type stores length of an extent inside unsigned 16-bit value.
 * It enough for FileExtent purposes but extents inside free B-trees
 * can be more than 2^16.
 */
typedef struct
{
	uint64		offset;
	uint64		length;
} FreeTreeFileExtent;

/*
 * Tuple stored in a free B-tree nodes and tuples.
 */
typedef struct
{
	FreeTreeFileExtent extent;
	OIndexType	ixType;
	Oid			datoid;
	Oid			relnode;
} FreeTreeTuple;

typedef struct
{
	SharedRootInfoKey key;
	uint32		checkpointNumbers[2];
} ChkpNumTuple;

typedef struct
{
	TransactionId xid;
	UndoLocation undoLocation;
}			ReplicationRetainUndoTuple;

extern Size sys_trees_shmem_needs(void);
extern void sys_trees_shmem_init(Pointer ptr, bool found);
extern BTreeDescr *get_sys_tree(int tree_num);
extern BTreeDescr *get_sys_tree_no_init(int tree_num);
extern BTreeStorageType sys_tree_get_storage_type(int tree_num);
extern bool sys_tree_supports_transactions(int tree_num);
extern PrintFunc sys_tree_key_print(BTreeDescr *desc);
extern PrintFunc sys_tree_tup_print(BTreeDescr *desc);
extern void sys_tree_set_extra(int tree_num, Pointer extra);
extern Pointer sys_tree_get_extra(int tree_num);
#ifdef IS_DEV
extern const text *inspect_sys_tree_structure(int systree, int depth);
#endif

#endif							/* __SYS_TREES_H__ */
