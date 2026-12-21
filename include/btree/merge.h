/*-------------------------------------------------------------------------
 *
 * merge.h
 * 		Declarations for B-tree pages merge.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/include/btree/merge.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef __BTREE_MERGE_H__
#define __BTREE_MERGE_H__

#include "btree/btree.h"
#include "btree/page_contents.h"

extern bool btree_try_merge_pages(BTreeDescr *desc,
								  OInMemoryBlkno parent_blkno,
								  OFixedKey *parent_hikey,
								  bool *merge_parent,
								  OInMemoryBlkno left_blkno,
								  BTreePageItemLocator *right_loc,
								  OInMemoryBlkno right_blkno,
								  bool checkpoint);
extern bool btree_try_merge_and_unlock(BTreeDescr *desc, OInMemoryBlkno blkno,
									   bool nested, bool wait_io);
extern bool is_page_too_sparse(BTreeDescr *desc, Page p);
extern bool is_page_worth_merging(BTreeDescr *desc, Page p);
extern void btree_page_clear_merge_hint(Page p);
extern void btree_merge_count_skip_undo(void);
extern bool btree_try_merge_and_unlock_extended(BTreeDescr *desc,
												OInMemoryBlkno blkno,
												bool nested, bool wait_io,
												bool *undoSpaceLacking);

#endif							/* __BTREE_MERGE_H__ */
