/*-------------------------------------------------------------------------
 *
 * checksum.c
 *		Checksums of orioledb B-tree disk pages.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * Built with the flags PostgreSQL uses for its checksum.c: without loop
 * unrolling the partial sums don't stay in vector registers, and a page
 * takes about 40% longer to checksum.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/btree/checksum.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "orioledb.h"

#include "btree/io.h"

#include "storage/checksum.h"
#include "storage/checksum_impl.h"

StaticAssertDecl(ORIOLEDB_BLCKSZ % (sizeof(uint32) * N_SUMS) == 0,
				 "ORIOLEDB_BLCKSZ is not a multiple of sizeof(uint32) * N_SUMS");
StaticAssertDecl(ORIOLEDB_COMP_BLCKSZ % (sizeof(uint32) * N_SUMS) == 0,
				 "ORIOLEDB_COMP_BLCKSZ is not a multiple of sizeof(uint32) * N_SUMS");

/*
 * Block checksum algorithm over the first size bytes of page, a multiple of
 * sizeof(uint32) * N_SUMS.  The page must be adequately aligned (at least on
 * 4-byte boundary).
 */
uint32
oriole_checksum_block(const void *page, uint32 size)
{
	const uint32 (*data)[N_SUMS] = page;
	uint32		len = size / (sizeof(uint32) * N_SUMS);
	uint32		sums[N_SUMS];
	uint32		result = 0;
	uint32		i,
				j;

	Assert(size % (sizeof(uint32) * N_SUMS) == 0);

	/* initialize partial checksums to their corresponding offsets */
	memcpy(sums, checksumBaseOffsets, sizeof(checksumBaseOffsets));

	/* main checksum calculation */
	for (i = 0; i < len; i++)
		for (j = 0; j < N_SUMS; j++)
			CHECKSUM_COMP(sums[j], data[i][j]);

	/* finally add in two rounds of zeroes for additional mixing */
	for (i = 0; i < 2; i++)
		for (j = 0; j < N_SUMS; j++)
			CHECKSUM_COMP(sums[j], 0);

	/* xor fold partial checksums together */
	for (i = 0; i < N_SUMS; i++)
		result ^= sums[i];

	return result;
}
