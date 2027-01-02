/*-------------------------------------------------------------------------
 *
 * io.c
 *		Routines for orioledb B-tree disk IO.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/btree/io.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <sys/mman.h>
#include <common/hashfn.h>

#include "orioledb.h"

#include "btree/io.h"
#include "btree/find.h"
#include "btree/merge.h"
#include "btree/page_chunks.h"
#include "btree/scan.h"
#include "btree/undo.h"
#include "checkpoint/checkpoint.h"
#include "catalog/free_extents.h"
#include "catalog/o_tablespaces.h"
#include "recovery/recovery.h"
#include "s3/headers.h"
#include "s3/worker.h"
#include "tableam/descr.h"
#include "tableam/handler.h"
#include "utils/compress.h"
#include "utils/elog.h"
#include "utils/page_pool.h"
#include "utils/seq_buf.h"
#include "utils/stopevent.h"
#include "utils/ucm.h"
#include "workers/bgwriter.h"

#include "access/transam.h"
#include "access/relation.h"
#include "pgstat.h"
#include "storage/bufmgr.h"
#include "storage/checksum.h"
#include "storage/checksum_impl.h"
#include "utils/memutils.h"
#include "utils/inval.h"
#include "utils/syscache.h"
#include "funcapi.h"

static int	btree_smgr_read(BTreeDescr *desc, char *buffer, uint32 chkpNum,
							int amount, off_t offset);

typedef struct
{
	pg_atomic_uint64 writesStarted;
	pg_atomic_uint64 writesFinished;
	ConditionVariable cv[FLEXIBLE_ARRAY_MEMBER];
} IOShmem;

typedef struct TreeOffset
{
	OIndexKey	key;
	int			segno;
	uint32		chkpNum;
	FileExtent	fileExtent;
	bool		compressed;
} TreeOffset;

typedef struct IOWriteBack
{
	int			extentsNumber;
	int			extentsAllocated;
	TreeOffset *extents;
} IOWriteBack;

typedef union
{
	OrioleDBOndiskPageHeader phdr;
	uint32		data[ORIOLEDB_BLCKSZ / (sizeof(uint32) * N_SUMS)][N_SUMS];
} OrioleDBChecksummablePage;


StaticAssertDecl(sizeof(OrioleDBChecksummablePage) == ORIOLEDB_BLCKSZ,
				 "OrioleDBChecksummablePage size doesn't match ORIOLEDB_BLCKSZ");

StaticAssertDecl(ORIOLEDB_BLCKSZ % (sizeof(uint32) * N_SUMS) == 0,
				 "ORIOLEDB_BLCKSZ is not a multiple of sizeof(uint32) * N_SUMS");
StaticAssertDecl(ORIOLEDB_COMP_BLCKSZ % (sizeof(uint32) * N_SUMS) == 0,
				 "ORIOLEDB_COMP_BLCKSZ is not a multiple of sizeof(uint32) * N_SUMS");

static IOWriteBack io_writeback =
{
	0, 0, NULL
};
static LWLockPadded *io_locks;
static IOShmem *ioShmem = NULL;
static int	num_io_lwlocks;
static bool io_in_progress = false;

static bool prepare_non_leaf_page(Page p);
static uint64 get_free_disk_offset(BTreeDescr *desc);
static bool get_free_disk_extent(BTreeDescr *desc, uint32 chkpNum,
								 off_t page_size, FileExtent *extent);
static bool get_free_disk_extent_copy_blkno(BTreeDescr *desc, off_t page_size,
											FileExtent *extent, uint32 checkpoint_number);

static bool write_page_to_disk(BTreeDescr *desc, FileExtent *extent,
							   uint32 curChkpNum,
							   Pointer page, off_t page_size);
static void write_page(OBTreeFindPageContext *context,
					   OInMemoryBlkno blkno, Page img,
					   uint32 checkpoint_number,
					   bool evict, bool copy_blkno);
static int	tree_offsets_cmp(const void *a, const void *b);
static void writeback_put_extent(IOWriteBack *writeback, BTreeDescr *desc,
								 uint64 downlink);
static void perform_writeback(IOWriteBack *writeback);

PG_FUNCTION_INFO_V1(orioledb_evict_pages);
PG_FUNCTION_INFO_V1(orioledb_write_pages);

Size
btree_io_shmem_needs(void)
{
	return CACHELINEALIGN(offsetof(IOShmem, cv) +
						  sizeof(ConditionVariable) * max_procs);
}

void
btree_io_shmem_init(Pointer buf, bool found)
{
	Pointer		ptr = buf;

	ioShmem = (IOShmem *) ptr;
	if (!found)
	{
		int			i;

		pg_atomic_init_u64(&ioShmem->writesStarted, 0);
		pg_atomic_init_u64(&ioShmem->writesFinished, 0);

		for (i = 0; i < max_procs; i++)
			ConditionVariableInit(&ioShmem->cv[i]);
	}
}

static void
io_start(void)
{
	uint64		startNum;
	bool		slept = false;

	if (max_io_concurrency == 0)
		return;

	startNum = pg_atomic_add_fetch_u64(&ioShmem->writesStarted, 1);
	io_in_progress = true;
	while (startNum > pg_atomic_read_u64(&ioShmem->writesFinished) + max_io_concurrency)
	{
		ConditionVariableSleep(&ioShmem->cv[startNum % max_procs], WAIT_EVENT_PG_SLEEP);
		slept = true;
	}
	if (slept)
		ConditionVariableCancelSleep();
}

static void
io_finish(void)
{
	uint64		finishNum;

	if (max_io_concurrency == 0)
		return;

	finishNum = pg_atomic_add_fetch_u64(&ioShmem->writesFinished, 1);
	io_in_progress = false;
	ConditionVariableBroadcast(&ioShmem->cv[(finishNum + max_io_concurrency) % max_procs]);
}

int
OFileRead(File file, char *buffer, int amount, off_t offset,
		  uint32 wait_event_info)
{
	int			result;

	io_start();
	result = FileRead(file, buffer, amount, offset, wait_event_info);
	io_finish();
	return result;
}

int
OFileWrite(File file, char *buffer, int amount, off_t offset,
		   uint32 wait_event_info)
{
	int			result;

	io_start();
	result = FileWrite(file, buffer, amount, offset, wait_event_info);
	io_finish();
	return result;
}

typedef struct
{
	uint32		checkpointNumber;
	uint32		segmentNumber;
} FileHashKey;

typedef struct
{
	FileHashKey key;
	File		file;
	uint32		loadId;
	char		status;			/* for simplehash use */
} FileHashElement;

#define SH_PREFIX s3Files
#define SH_ELEMENT_TYPE FileHashElement
#define SH_KEY_TYPE FileHashKey
#define SH_KEY key
#define SH_HASH_KEY(tb, key) hash_any((unsigned char *) &key, sizeof(FileHashKey))
#define SH_EQUAL(tb, a, b) memcmp(&a, &b, sizeof(FileHashKey)) == 0
#define SH_SCOPE static inline
#define SH_DEFINE
#define SH_DECLARE
#include "lib/simplehash.h"

char *
btree_filename(OIndexKey key, int segno, uint32 chkpNum)
{
	char	   *result;
	char	   *db_prefix;

	o_get_prefixes_for_tablespace(key.oids.datoid, key.oids.spcoid,
								  NULL, &db_prefix);

	if (orioledb_s3_mode)
	{
		if (segno == 0)
			result = psprintf("%s/%u-%u",
							  db_prefix,
							  key.oids.relnode,
							  chkpNum);
		else
			result = psprintf("%s/%u.%u-%u",
							  db_prefix,
							  key.oids.relnode,
							  segno,
							  chkpNum);
	}
	else
	{
		if (segno == 0)
			result = psprintf("%s/%u",
							  db_prefix,
							  key.oids.relnode);
		else
			result = psprintf("%s/%u.%u",
							  db_prefix,
							  key.oids.relnode,
							  segno);
	}

	pfree(db_prefix);
	return result;
}

char *
btree_smgr_filename(BTreeDescr *desc, off_t offset, uint32 chkpNum)
{
	int			segno = offset / ORIOLEDB_SEGMENT_SIZE;
	OIndexKey	key = {.oids = desc->oids};

	return btree_filename(key, segno, chkpNum);
}

/*
 * Ensure the data directory for the tree with these oids exists.
 *
 * A primary tree can resolve to the database's default tablespace
 * even when the table lives in a user tablespace, and nothing else
 * may have created that default directory yet.
 * See https://github.com/orioledb/orioledb/issues/986
 */
void
btree_ensure_dir(ORelOids oids)
{
	char	   *prefix,
			   *db_prefix;

	o_get_prefixes_for_tablespace(oids.datoid, oids.spcoid,
								  &prefix, &db_prefix);
	o_verify_dir_exists_or_create(prefix, NULL, NULL);
	o_verify_dir_exists_or_create(db_prefix, NULL, NULL);
	pfree(db_prefix);
}

static void
btree_smgr_ensure_dir(BTreeDescr *desc)
{
	btree_ensure_dir(desc->oids);
}

static File
btree_open_smgr_file(BTreeDescr *desc, uint32 num, uint32 chkpNum,
					 uint32 loadId)
{
	if (orioledb_s3_mode)
	{
		FileHashElement *hashElem;
		FileHashKey key;
		bool		found;
		char	   *filename;

		key.checkpointNumber = chkpNum;
		key.segmentNumber = num;
		hashElem = s3Files_insert(desc->smgr.hash, key, &found);
		if (found)
		{
			if (hashElem->loadId == loadId)
				return hashElem->file;
			else
				FileClose(hashElem->file);
		}

		filename = btree_smgr_filename(desc,
									   (off_t) num * ORIOLEDB_SEGMENT_SIZE,
									   chkpNum);
		hashElem->file = PathNameOpenFile(filename, O_RDWR | O_CREAT | PG_BINARY);
		if (hashElem->file <= 0 && errno == ENOENT)
		{
			/* The data directory may not exist - create and retry. */
			btree_smgr_ensure_dir(desc);
			hashElem->file = PathNameOpenFile(filename, O_RDWR | O_CREAT | PG_BINARY);
		}
		hashElem->loadId = loadId;
		if (hashElem->file <= 0)
			ereport(FATAL,
					(errcode_for_file_access(),
					 errmsg("could not open data file %s: %m", filename)));
		pfree(filename);
		return hashElem->file;
	}
	else
	{
		char	   *filename;

		if (num >= desc->smgr.array.filesAllocated)
		{
			int			i = desc->smgr.array.filesAllocated;

			/*
			 * btree_open_smgr should have been called before, so
			 * filesAllocated should be greater than 0
			 */
			Assert(desc->smgr.array.filesAllocated > 0);

			while (num >= desc->smgr.array.filesAllocated)
				desc->smgr.array.filesAllocated *= 2;

			desc->smgr.array.files = (File *) repalloc(desc->smgr.array.files,
													   sizeof(File) * desc->smgr.array.filesAllocated);
			for (; i < desc->smgr.array.filesAllocated; i++)
				desc->smgr.array.files[i] = -1;
		}

		if (desc->smgr.array.files[num] >= 0)
			return desc->smgr.array.files[num];

		filename = btree_smgr_filename(desc,
									   (off_t) num * ORIOLEDB_SEGMENT_SIZE,
									   chkpNum);
		desc->smgr.array.files[num] = PathNameOpenFile(filename, O_RDWR | O_CREAT | PG_BINARY);
		if (desc->smgr.array.files[num] <= 0 && errno == ENOENT)
		{
			/* The data directory may not exist - create and retry. */
			btree_smgr_ensure_dir(desc);
			desc->smgr.array.files[num] = PathNameOpenFile(filename, O_RDWR | O_CREAT | PG_BINARY);
		}

		if (desc->smgr.array.files[num] <= 0)
			ereport(FATAL,
					(errcode_for_file_access(),
					 errmsg("could not open data file %s: %m", filename)));
		pfree(filename);
		return desc->smgr.array.files[num];
	}
}

/*
 * The segment file a tree's page reads go to, kept open by the tree like the
 * one btree_smgr_read() uses.  Not for S3 mode, where files depend on the
 * load.
 */
File
btree_smgr_segment_file(BTreeDescr *desc, int segno)
{
	Assert(!orioledb_s3_mode);
	return btree_open_smgr_file(desc, segno, 0, 0);
}

void
btree_init_smgr(BTreeDescr *descr)
{
	if (orioledb_s3_mode)
	{
		descr->smgr.hash = NULL;
	}
	else
	{
		descr->smgr.array.files = NULL;
		descr->smgr.array.filesAllocated = 0;
	}
}

void
btree_open_smgr(BTreeDescr *descr)
{
	if (orioledb_s3_mode)
	{
		int			i;
		int			j;

		descr->smgr.hash = s3Files_create(TopMemoryContext, 16, NULL);

		for (i = 0; i < 2; i++)
		{
			descr->buildPartsInfo[i].writeMaxLocation = 0;
			for (j = 0; j < MAX_NUM_DIRTY_PARTS; j++)
			{
				descr->buildPartsInfo[i].dirtyParts[j].segNum = -1;
				descr->buildPartsInfo[i].dirtyParts[j].partNum = -1;
			}
		}
	}
	else
	{
		int			i;

		if (descr->smgr.array.files)
			return;

		descr->smgr.array.filesAllocated = 16;
		descr->smgr.array.files = (File *) MemoryContextAlloc(TopMemoryContext,
															  sizeof(File) * descr->smgr.array.filesAllocated);
		for (i = 0; i < descr->smgr.array.filesAllocated; i++)
			descr->smgr.array.files[i] = -1;
		(void) btree_open_smgr_file(descr, 0, 0, 0);
	}
}

void
btree_close_smgr(BTreeDescr *descr)
{
	int			i;

	if (orioledb_s3_mode)
	{
		int			j;

		for (j = 0; j < 2; j++)
		{
			for (i = 0; i < MAX_NUM_DIRTY_PARTS; i++)
			{
				S3TaskLocation location;
				uint32		chkpNum;
				int32		segNum,
							partNum;

				chkpNum = descr->buildPartsInfo[j].dirtyParts[i].chkpNum;
				segNum = descr->buildPartsInfo[j].dirtyParts[i].segNum;
				partNum = descr->buildPartsInfo[j].dirtyParts[i].partNum;
				if (segNum >= 0 && partNum >= 0)
				{
					OIndexKey	key = {.oids = descr->oids};

					location = s3_schedule_file_part_write(chkpNum, key, segNum,
														   partNum);
					descr->buildPartsInfo[j].writeMaxLocation =
						Max(descr->buildPartsInfo[j].writeMaxLocation, location);
				}
				descr->buildPartsInfo[j].dirtyParts[i].chkpNum = 0;
				descr->buildPartsInfo[j].dirtyParts[i].segNum = -1;
				descr->buildPartsInfo[j].dirtyParts[i].partNum = -1;
			}
		}

		if (descr->smgr.hash)
		{
			s3Files_iterator i;
			FileHashElement *hashElem;

			s3Files_start_iterate(descr->smgr.hash, &i);
			while ((hashElem = s3Files_iterate(descr->smgr.hash, &i)) != NULL)
				FileClose(hashElem->file);

			s3Files_destroy(descr->smgr.hash);
		}
	}
	else if (descr->smgr.array.files)
	{
		for (i = 0; i < descr->smgr.array.filesAllocated; i++)
		{
			if (descr->smgr.array.files[i] >= 0)
				FileClose(descr->smgr.array.files[i]);
		}
		pfree(descr->smgr.array.files);
	}
	descr->smgr.array.filesAllocated = 0;
	descr->smgr.array.files = NULL;
}

static void
btree_s3_flush(BTreeDescr *desc, uint32 chkpNum)
{
	int			i;
	BTreeMetaPage *meta = BTREE_GET_META(desc);

	for (i = 0; i < MAX_NUM_DIRTY_PARTS; i++)
	{
		S3TaskLocation location;
		int32		segNum,
					partNum;

		segNum = meta->partsInfo[chkpNum % 2].dirtyParts[i].segNum;
		partNum = meta->partsInfo[chkpNum % 2].dirtyParts[i].partNum;
		if (segNum >= 0 && partNum >= 0)
		{
			OIndexKey	key = {.oids = desc->oids};

			Assert(chkpNum == meta->partsInfo[chkpNum % 2].dirtyParts[i].chkpNum);
			location = s3_schedule_file_part_write(chkpNum, key, segNum, partNum);
			meta->partsInfo[chkpNum % 2].writeMaxLocation =
				Max(meta->partsInfo[chkpNum % 2].writeMaxLocation, location);
		}
		meta->partsInfo[chkpNum % 2].dirtyParts[i].segNum = -1;
		meta->partsInfo[chkpNum % 2].dirtyParts[i].partNum = -1;
	}
}

static void
btree_smgr_schedule_s3_write(BTreeDescr *desc, uint32 chkpNum,
							 int32 segNum, int32 partNum)
{
	int			i;
	int32		curSegNum,
				curPartNum,
				curChkpNum,
				tmpSegNum,
				tmpPartNum,
				tmpChkpNum;
	BTreeS3PartsInfo *partsInfo = NULL;

	if (OInMemoryBlknoIsValid(desc->rootInfo.metaPageBlkno))
	{
		BTreeMetaPage *meta = BTREE_GET_META(desc);

		partsInfo = meta->partsInfo;
	}
	else
	{
		partsInfo = desc->buildPartsInfo;
	}

	curSegNum = segNum;
	curPartNum = partNum;
	curChkpNum = chkpNum;
	for (i = 0; i < MAX_NUM_DIRTY_PARTS; i++)
	{
		tmpSegNum = partsInfo[chkpNum % 2].dirtyParts[i].segNum;
		tmpPartNum = partsInfo[chkpNum % 2].dirtyParts[i].partNum;
		tmpChkpNum = partsInfo[chkpNum % 2].dirtyParts[i].chkpNum;
		partsInfo[chkpNum % 2].dirtyParts[i].segNum = curSegNum;
		partsInfo[chkpNum % 2].dirtyParts[i].partNum = curPartNum;
		partsInfo[chkpNum % 2].dirtyParts[i].chkpNum = curChkpNum;
		curSegNum = tmpSegNum;
		curPartNum = tmpPartNum;
		curChkpNum = tmpChkpNum;

		if ((curSegNum == segNum &&
			 curPartNum == partNum &&
			 curChkpNum == chkpNum) ||
			curSegNum < 0)
			break;

		if (i == MAX_NUM_DIRTY_PARTS - 1)
		{
			S3TaskLocation location;
			OIndexKey	key = {.oids = desc->oids};

			location = s3_schedule_file_part_write(curChkpNum, key, curSegNum,
												   curPartNum);
			partsInfo[chkpNum % 2].writeMaxLocation =
				Max(partsInfo[chkpNum % 2].writeMaxLocation, location);
		}
	}
}

static int
btree_smgr_write(BTreeDescr *desc, char *buffer, uint32 chkpNum,
				 int amount, off_t offset)
{
	int			result = 0;
	off_t		curOffset = offset,
				granularity;
	S3HeaderTag tag = {0};

	if (use_mmap)
	{
		if (unlikely(offset + amount > device_length))
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("device write offset %lld + %d exceeds device length %lld",
							(long long) offset, amount, (long long) device_length)));
		memcpy(mmap_data + offset, buffer, amount);
		return amount;
	}
	else if (use_device)
	{
		if (unlikely(offset + amount > device_length))
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("device write offset %lld + %d exceeds device length %lld",
							(long long) offset, amount, (long long) device_length)));
		pgstat_report_wait_start(WAIT_EVENT_DATA_FILE_WRITE);
		result = pg_pwrite(device_fd, buffer, amount, offset);
		pgstat_report_wait_end();
		return result;
	}

	if (orioledb_s3_mode)
	{
		granularity = ORIOLEDB_S3_PART_SIZE;
		tag.key.oids = desc->oids;
		tag.key.oids.spcoid = desc->oids.spcoid;
		tag.checkpointNum = chkpNum;
	}
	else
	{
		granularity = ORIOLEDB_SEGMENT_SIZE;
	}

	while (amount > 0)
	{
		int			segno = curOffset / ORIOLEDB_SEGMENT_SIZE;
		int			partno = 0;
		File		file;
		uint32		loadId = 0;

		if (orioledb_s3_mode)
		{
			tag.segNum = segno;
			partno = (curOffset % ORIOLEDB_SEGMENT_SIZE) / ORIOLEDB_S3_PART_SIZE;
			s3_header_lock_part(tag, partno, &loadId);
		}

		file = btree_open_smgr_file(desc, segno, chkpNum, loadId);
		if ((curOffset + amount) / granularity == curOffset / granularity)
		{
			result += OFileWrite(file, buffer, amount,
								 curOffset % ORIOLEDB_SEGMENT_SIZE + (orioledb_s3_mode ? ORIOLEDB_BLCKSZ : 0),
								 WAIT_EVENT_DATA_FILE_WRITE);
			if (orioledb_s3_mode)
				s3_header_unlock_part(tag, partno, true);
			break;
		}
		else
		{
			int			stepAmount = granularity - curOffset % granularity;

			Assert(amount >= stepAmount);
			result += OFileWrite(file, buffer, stepAmount,
								 curOffset % ORIOLEDB_SEGMENT_SIZE + (orioledb_s3_mode ? ORIOLEDB_BLCKSZ : 0),
								 WAIT_EVENT_DATA_FILE_WRITE);
			buffer += stepAmount;
			curOffset += stepAmount;
			amount -= stepAmount;
		}

		if (orioledb_s3_mode)
			s3_header_unlock_part(tag, partno, true);
	}

	if (orioledb_s3_mode)
	{
		btree_smgr_schedule_s3_write(desc,
									 chkpNum,
									 offset / ORIOLEDB_SEGMENT_SIZE,
									 (offset % ORIOLEDB_SEGMENT_SIZE) / ORIOLEDB_S3_PART_SIZE);
		if (offset / ORIOLEDB_S3_PART_SIZE != (offset + amount - 1) / ORIOLEDB_S3_PART_SIZE)
			btree_smgr_schedule_s3_write(desc,
										 chkpNum,
										 (offset + amount - 1) / ORIOLEDB_SEGMENT_SIZE,
										 ((offset + amount - 1) % ORIOLEDB_SEGMENT_SIZE) / ORIOLEDB_S3_PART_SIZE);
	}

	return result;
}

static int
btree_smgr_read(BTreeDescr *desc, char *buffer, uint32 chkpNum,
				int amount, off_t offset)
{
	int			result = 0;
	off_t		granularity;
	S3HeaderTag tag = {0};

	if (use_mmap)
	{
		if (unlikely(offset + amount > device_length))
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("device read offset %lld + %d exceeds device length %lld",
							(long long) offset, amount, (long long) device_length)));
		memcpy(buffer, mmap_data + offset, amount);
		return amount;
	}
	else if (use_device)
	{
		if (unlikely(offset + amount > device_length))
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("device read offset %lld + %d exceeds device length %lld",
							(long long) offset, amount, (long long) device_length)));
		pgstat_report_wait_start(WAIT_EVENT_DATA_FILE_READ);
		result = pg_pread(device_fd, buffer, amount, offset);
		pgstat_report_wait_end();
		return result;
	}

	if (orioledb_s3_mode)
	{
		granularity = ORIOLEDB_S3_PART_SIZE;
		tag.key.oids = desc->oids;
		tag.key.oids.spcoid = desc->oids.spcoid;
		tag.checkpointNum = chkpNum;
	}
	else
	{
		granularity = ORIOLEDB_SEGMENT_SIZE;
	}

	while (amount > 0)
	{
		int			segno = offset / ORIOLEDB_SEGMENT_SIZE;
		int			partno = 0;
		File		file;
		uint32		loadId = 0;

		if (orioledb_s3_mode)
		{
			tag.segNum = segno;
			partno = (offset % ORIOLEDB_SEGMENT_SIZE) / ORIOLEDB_S3_PART_SIZE;
			s3_header_lock_part(tag, partno, &loadId);
		}

		file = btree_open_smgr_file(desc, segno, chkpNum, loadId);
		if ((offset + amount) / granularity == offset / granularity)
		{
			result += OFileRead(file, buffer, amount,
								offset % ORIOLEDB_SEGMENT_SIZE + (orioledb_s3_mode ? ORIOLEDB_BLCKSZ : 0),
								WAIT_EVENT_DATA_FILE_READ);
			if (orioledb_s3_mode)
				s3_header_unlock_part(tag, partno, false);
			break;
		}
		else
		{
			int			stepAmount = granularity - offset % granularity;

			Assert(amount >= stepAmount);
			result += OFileRead(file, buffer, stepAmount,
								offset % ORIOLEDB_SEGMENT_SIZE + (orioledb_s3_mode ? ORIOLEDB_BLCKSZ : 0),
								WAIT_EVENT_DATA_FILE_READ);
			buffer += stepAmount;
			offset += stepAmount;
			amount -= stepAmount;
		}

		if (orioledb_s3_mode)
			s3_header_unlock_part(tag, partno, false);
	}

	return result;
}

void
btree_smgr_writeback(BTreeDescr *desc, uint32 chkpNum,
					 off_t offset, int amount)
{
	if (use_mmap)
	{
		if (unlikely(offset + amount > device_length))
			ereport(ERROR,
					(errcode(ERRCODE_DATA_CORRUPTED),
					 errmsg("device writeback offset %lld + %d exceeds device length %lld",
							(long long) offset, amount, (long long) device_length)));
		msync(mmap_data + offset, amount, MS_ASYNC);
		return;
	}
	else if (use_device)
	{
		return;
	}

	while (amount > 0)
	{
		int			segno = offset / ORIOLEDB_SEGMENT_SIZE;
		File		file;
		uint32		loadId = 0;

		if (orioledb_s3_mode)
		{
			S3HeaderTag tag = {
				.key = {.oids = desc->oids},
				.checkpointNum = chkpNum,
			.segNum = segno};

			loadId = s3_header_get_load_id(tag);
		}

		file = btree_open_smgr_file(desc, segno, chkpNum, loadId);
		if ((offset + amount) / ORIOLEDB_SEGMENT_SIZE == segno)
		{
			FileWriteback(file,
						  offset % ORIOLEDB_SEGMENT_SIZE + (orioledb_s3_mode ? ORIOLEDB_BLCKSZ : 0),
						  amount, WAIT_EVENT_DATA_FILE_FLUSH);
			break;
		}
		else
		{
			int			stepAmount = ORIOLEDB_SEGMENT_SIZE - offset % ORIOLEDB_SEGMENT_SIZE;

			Assert(amount >= stepAmount);
			FileWriteback(file,
						  offset % ORIOLEDB_SEGMENT_SIZE + (orioledb_s3_mode ? ORIOLEDB_BLCKSZ : 0),
						  stepAmount, WAIT_EVENT_DATA_FILE_FLUSH);
			offset += stepAmount;
			amount -= stepAmount;
		}
	}
}

void
btree_smgr_sync(BTreeDescr *desc, uint32 chkpNum, off_t length)
{
	int			num;

	if (orioledb_s3_mode)
		btree_s3_flush(desc, chkpNum);

	if (use_mmap || use_device)
		return;

	for (num = 0; (off_t) num * ORIOLEDB_SEGMENT_SIZE < length; num++)
	{
		File		file;
		uint32		loadId = 0;

		if (orioledb_s3_mode)
		{
			S3HeaderTag tag = {
				.key = {.oids = desc->oids},
				.checkpointNum = chkpNum,
			.segNum = num};

			loadId = s3_header_get_load_id(tag);
		}

		file = btree_open_smgr_file(desc, num, chkpNum, loadId);
		FileSync(file, WAIT_EVENT_DATA_FILE_SYNC);
	}
}

/*
 * Set once a filesystem has told us it cannot punch holes.  This is asked of
 * it for every freed block, so without the flag a filesystem without hole
 * punching produces one WARNING per 8 kB of reclaimed space.
 */
static bool punch_hole_unsupported = false;

/*
 * Punch a hole in a raw OS file descriptor. Logs a WARNING on failure and
 * returns; callers don't need to handle the return value because the data
 * is being discarded either way.
 */
void
punch_fd_hole(int fd, off_t offset, off_t length, const char *fileName)
{
	int			ret;

	if (punch_hole_unsupported)
		return;

#ifdef __APPLE__
	{
		fpunchhole_t hole;

		memset(&hole, 0, sizeof(hole));
		hole.fp_offset = offset;
		hole.fp_length = length;
		ret = fcntl(fd, F_PUNCHHOLE, &hole);
	}
#else
	ret = fallocate(fd, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE,
					offset, length);
#endif
	if (ret < 0)
	{
		int			save_errno = errno;

		/*
		 * The answer will not change for the next block, so say it once and
		 * stop asking.  Everything keeps working; the space freed by
		 * copy-on-write simply stays allocated until it is reused.
		 */
		if (save_errno == EOPNOTSUPP || save_errno == ENOSYS)
		{
			punch_hole_unsupported = true;
			ereport(WARNING,
					(errcode_for_file_access(),
					 errmsg("could not punch hole in file \"%s\": %m", fileName),
					 errdetail("The filesystem does not support hole punching."),
					 errhint("Set orioledb.use_sparse_files to off to stop trying. "
							 "Space freed by copy-on-write will then stay allocated "
							 "until OrioleDB reuses it.")));
			return;
		}

		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("could not punch hole in file %s offset=%lld length=%lld (%d %s)",
						fileName, (long long) offset, (long long) length,
						save_errno, strerror(save_errno))));
	}
}

void
btree_smgr_punch_hole(BTreeDescr *desc, uint32 chkpNum,
					  off_t offset, int length)
{
	Assert(!orioledb_s3_mode && !use_mmap && !use_device);

	while (length > 0)
	{
		File		file;
		int			segno = offset / ORIOLEDB_SEGMENT_SIZE;
		off_t		segoffset;
		int			seglength;

		file = btree_open_smgr_file(desc, segno, chkpNum, 0);

		segoffset = offset % ORIOLEDB_SEGMENT_SIZE;
		if ((offset + length) / ORIOLEDB_SEGMENT_SIZE == segno)
		{
			seglength = length;
			length = 0;
		}
		else
		{
			seglength = ORIOLEDB_SEGMENT_SIZE - segoffset;
			Assert(length >= seglength);

			offset += seglength;
			length -= seglength;
		}
		punch_fd_hole(FileGetRawDesc(file), segoffset, seglength,
					  FilePathName(file));
	}
}

void
btree_io_error_cleanup(void)
{
	if (io_in_progress)
		io_finish();
}

void
request_btree_io_lwlocks(void)
{
	num_io_lwlocks = max_procs * 4;
	RequestNamedLWLockTranche("orioledb_btree_io", num_io_lwlocks);
}

void
init_btree_io_lwlocks(void)
{
	io_locks = GetNamedLWLockTranche("orioledb_btree_io");
}

/*
 * Assign number of IO operation to particular (blkno; offnum) pair.
 */
int
assign_io_num(OInMemoryBlkno blkno, OffsetNumber offnum)
{
	int			locknum;
	int			i;
	pg_crc32c	crc;

	INIT_CRC32C(crc);
	COMP_CRC32C(crc, &blkno, sizeof(blkno));
	COMP_CRC32C(crc, &offnum, sizeof(offnum));
	FIN_CRC32C(crc);

	locknum = crc % num_io_lwlocks;

	for (i = 0; i < num_io_lwlocks; i++)
	{
		if (LWLockConditionalAcquire(&io_locks[locknum].lock, LW_EXCLUSIVE))
			return locknum;
		locknum = (locknum + 1) % num_io_lwlocks;
	}

	LWLockAcquire(&io_locks[locknum].lock, LW_EXCLUSIVE);
	return locknum;
}

/*
 * Wait until particular IO operation is completed.
 */
void
wait_for_io_completion(int ionum)
{
	LWLockAcquire(&io_locks[ionum].lock, LW_SHARED);
	LWLockRelease(&io_locks[ionum].lock);
}

/*
 * Report given IO operation to be finished.
 */
void
unlock_io(int ionum)
{
	LWLockRelease(&io_locks[ionum].lock);
}

/*
 * Get next disk free offset for uncompressed on disk B-tree.
 * Returns InvalidFileExtentOff if fails.
 */
static uint64
get_free_disk_offset(BTreeDescr *desc)
{
	BTreeMetaPage *metaPage = BTREE_GET_META(desc);
	LWLock	   *metaLock = &metaPage->metaLock;
	uint64		result,
				numFreeBlocks;
	uint32		free_buf_num;
	bool		gotBlock;

	Assert(!orioledb_s3_mode);

	/*
	 * Switch to the next sequential buffer with free blocks numbers in
	 * needed.
	 */
	numFreeBlocks = pg_atomic_read_u64(&metaPage->numFreeBlocks);
	free_buf_num = metaPage->freeBuf.tag.num;
	while (numFreeBlocks == 0 &&
		   can_use_checkpoint_extents(desc, free_buf_num + 1))
	{
		SeqBufTag	tag = {0},
					old_tag = desc->freeBuf.shared->tag;
		SeqBufReplaceResult replaceResult;

		if (orioledb_use_sparse_files)
		{
			try_to_punch_holes(desc);
			Assert(free_buf_num + 1 <= metaPage->punchHolesChkpNum);
		}

		tag.key.oids = desc->oids;
		tag.key.oids.spcoid = desc->oids.spcoid;
		tag.num = free_buf_num + 1;
		tag.type = 't';

		LWLockAcquire(metaLock, LW_EXCLUSIVE);
		replaceResult = seq_buf_try_replace(&desc->freeBuf,
											&tag,
											&metaPage->numFreeBlocks,
											use_device ? sizeof(FileExtent) : sizeof(uint32));
		if (replaceResult == SeqBufReplaceSuccess)
		{
			if (old_tag.type == 'm')
			{
				uint32		chkpNum = o_get_latest_chkp_num(tag.key.oids.datoid,
															tag.key.oids.relnode,
															tag.key.oids.spcoid,
															checkpoint_state->lastCheckpointNumber,
															NULL);

				if (old_tag.num < chkpNum)
					seq_buf_remove_file(&old_tag);
			}
			else
			{
				Assert(old_tag.type == 't');
				if (!orioledb_use_sparse_files ||
					old_tag.num <= metaPage->punchHolesChkpNum)
					seq_buf_remove_file(&old_tag);
			}
		}
		LWLockRelease(metaLock);
		if (replaceResult == SeqBufReplaceError)
		{
			return InvalidFileExtentOff;
		}
		/* SeqBufReplaceAlready requires no action, just retry if needed */

		numFreeBlocks = pg_atomic_read_u64(&metaPage->numFreeBlocks);
		free_buf_num = metaPage->freeBuf.tag.num;
	}

	/*
	 * Try to get free block number from the buffer.  If not success, then
	 * extend the file.
	 */
	LWLockAcquire(metaLock, LW_SHARED);
	gotBlock = false;
	while (numFreeBlocks > 0)
	{
		if (pg_atomic_compare_exchange_u64(&metaPage->numFreeBlocks,
										   &numFreeBlocks,
										   numFreeBlocks - 1))
		{
			gotBlock = true;
			break;
		}
	}

	if (gotBlock)
	{
		if (use_device)
		{
			FileExtent	extent;

			if (seq_buf_read_file_extent(&desc->freeBuf, &extent))
				result = extent.off;
			else
				result = InvalidFileExtentOff;
		}
		else
		{
			uint32		offset;

			if (seq_buf_read_u32(&desc->freeBuf, &offset))
				result = offset;
			else
				result = InvalidFileExtentOff;
		}

		/* Reject free-map offsets beyond the data file bounds */
		if (FileExtentOffIsValid(result) &&
			result >= pg_atomic_read_u64(&metaPage->datafileLength[0]))
		{
			elog(WARNING, "free-map offset " UINT64_FORMAT " beyond "
				 "data file length " UINT64_FORMAT,
				 result,
				 pg_atomic_read_u64(&metaPage->datafileLength[0]));
			result = InvalidFileExtentOff;
		}
	}
	else
	{
		if (use_device)
			result = orioledb_device_alloc(desc, ORIOLEDB_BLCKSZ) / ORIOLEDB_COMP_BLCKSZ;
		else
			result = pg_atomic_fetch_add_u64(&metaPage->datafileLength[0], 1);
	}
	LWLockRelease(metaLock);
	return result;
}

/*
 * Fills free file extent for B-tree.
 *
 * FileExtentIsValid(extent) == false if fails.
 */
static bool
get_free_disk_extent(BTreeDescr *desc, uint32 chkpNum,
					 off_t page_size, FileExtent *extent)
{
	if (orioledb_s3_mode)
	{
		int			len = OCompressIsValid(desc->compress) ? FileExtentLen(page_size) : 1;
		int			threshold = ORIOLEDB_S3_PART_SIZE / (OCompressIsValid(desc->compress) ? ORIOLEDB_COMP_BLCKSZ : ORIOLEDB_BLCKSZ);
		BTreeMetaPage *metaPage = BTREE_GET_META(desc);

		extent->off = pg_atomic_fetch_add_u64(&metaPage->datafileLength[chkpNum % 2], len);
		extent->len = len;

		if ((extent->off + threshold - 1) / threshold !=
			(extent->off + threshold - 1 + len) / threshold)
		{
			Assert((extent->off + threshold - 1) / threshold + 1 ==
				   (extent->off + threshold - 1 + len) / threshold);
			s3_headers_increase_loaded_parts(1);
		}

		extent->off |= (uint64) chkpNum << S3_CHKP_NUM_SHIFT;

		return FileExtentIsValid(*extent);
	}

	/*
	 * User temporary trees maintain a pure backend-local free space map.
	 * Serve the allocation from that list first, falling back to extending
	 * the data file.  This avoids any dependency on checkpoint-tagged seq
	 * bufs.
	 */
	if (btree_desc_is_local_temp(desc))
	{
		BTreeMetaPage *metaPage = BTREE_GET_META(desc);
		uint16		len = OCompressIsValid(desc->compress) ? FileExtentLen(page_size) : 1;

		if (!local_free_extents_pop(desc, len, extent))
		{
			extent->len = len;
			if (use_device)
				extent->off = orioledb_device_alloc(desc, len * ORIOLEDB_COMP_BLCKSZ) / ORIOLEDB_COMP_BLCKSZ;
			else
				extent->off = pg_atomic_fetch_add_u64(&metaPage->datafileLength[0], len);
		}
		return FileExtentIsValid(*extent);
	}

	if (!OCompressIsValid(desc->compress))
	{
		Assert(page_size == ORIOLEDB_BLCKSZ);

		extent->off = get_free_disk_offset(desc);
		extent->len = 1;
	}
	else
	{
		/* Try to add free extents if we didn't manage to do after checkpoint */
		add_free_extents_from_tmp(desc, remove_old_checkpoint_files);
		*extent = get_extent(desc, FileExtentLen(page_size));
	}
	pg_atomic_fetch_add_u64(&BTREE_GET_META(desc)->extentsChangeCount, 1);

	return FileExtentIsValid(*extent);
}

/*
 * Fills free file extent for B-tree under copy blkno lock.
 *
 * FileExtentIsValid(extent) == false if fails.
 */
static bool
get_free_disk_extent_copy_blkno(BTreeDescr *desc, off_t page_size,
								FileExtent *extent, uint32 checkpoint_number)
{
	BTreeMetaPage *metaPage = BTREE_GET_META(desc);

	LWLockAcquire(&metaPage->copyBlknoLock, LW_SHARED);

	if (!get_free_disk_extent(desc, checkpoint_number, page_size, extent))
	{
		LWLockRelease(&metaPage->copyBlknoLock);
		return false;
	}

	if ((desc->storageType == BTreeStoragePersistence || desc->storageType == BTreeStorageUnlogged) &&
		checkpoint_state->treeType == desc->type &&
		checkpoint_state->datoid == desc->oids.datoid &&
		checkpoint_state->relnode == desc->oids.relnode &&
		checkpoint_state->curKeyType != CurKeyFinished)
	{
		/*
		 * We're writing to the next checkpoint, while current checkpoint is
		 * concurrently taking.  So, indicate this page is free in the
		 * checkpoint currently taking.  We have to take a lock in order to be
		 * sure that checkpoint map file will be finishing concurrently.
		 * Otherwise we might loose this block number.
		 */
		int			prev_chkp_index = (checkpoint_number - 1) % 2;
		bool		success;

		if (OCompressIsValid(desc->compress) || use_device)
		{
			success = seq_buf_write_file_extent(&desc->nextChkp[prev_chkp_index], *extent);
		}
		else
		{
			uint32		offset = extent->off;

			Assert(offset < UINT32_MAX);
			success = seq_buf_write_u32(&desc->nextChkp[prev_chkp_index], offset);
		}

		if (!success)
		{
			LWLockRelease(&metaPage->copyBlknoLock);
			return false;
		}
	}

	LWLockRelease(&metaPage->copyBlknoLock);

	return FileExtentIsValid(*extent);
}

#ifdef IS_DEV

/* Functions for eviction_page_checkpoint_numbers test included under IS_DEV */
PG_FUNCTION_INFO_V1(reset_read_page_checkpoint_stats);
PG_FUNCTION_INFO_V1(fetch_read_page_checkpoint_stats);

Datum
reset_read_page_checkpoint_stats(PG_FUNCTION_ARGS)
{
	min_read_page_checkpoint = UINT32_MAX;
	max_read_page_checkpoint = 0;
	PG_RETURN_VOID();
}

Datum
fetch_read_page_checkpoint_stats(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	bool		nulls[2] = {false};
	Datum		values[2];

	InitMaterializedSRF(fcinfo, 0);

	values[0] = UInt32GetDatum(min_read_page_checkpoint);
	values[1] = UInt32GetDatum(max_read_page_checkpoint);

	tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);

	return (Datum) 0;
}

/* Store checkpoint statistics for page reads for eviction_page_checkpoint_numbers test */
static void
store_read_page_checkpoint_stats(uint32 checkpointNum)
{
	/* Remember for checkpoint read test only */
	max_read_page_checkpoint = Max(max_read_page_checkpoint, checkpointNum);
	min_read_page_checkpoint = Min(min_read_page_checkpoint, checkpointNum);
	elog(DEBUG1, "Remember read_page_checkpoint: min %u max %u", min_read_page_checkpoint, max_read_page_checkpoint);
}

#endif

/*
 * Now we have only one page version (1). When we have
 * different versions we'll need to bump
 * ORIOLEDB_PAGE_VERSION and implement on-the-fly conversion
 * function from all previous page versions to use _after_
 * decompression.
 */
static bool
check_orioledb_page_version(OrioleDBOndiskPageHeader ondisk_page_header)
{
	if (ondisk_page_header.page_version != ORIOLEDB_PAGE_VERSION)
		elog(FATAL, "Page version %u of OrioleDB cluster is not among supported for conversion %u", ondisk_page_header.page_version, ORIOLEDB_PAGE_VERSION);

	return false;
}

static void
convert_orioledb_page_version(Pointer img)
{
	Assert(ORIOLEDB_PAGE_VERSION == 1);
	elog(FATAL, "Page version conversion is not implemented");
}

static inline uint32
oriole_checksum_block_len(uint32 blk_size)
{
	return (uint32) (blk_size / (sizeof(uint32) * N_SUMS));
}

/*
 * Block checksum algorithm.  The page must be adequately aligned
 * (at least on 4-byte boundary).
 */
static inline uint32
oriole_checksum_block(const OrioleDBChecksummablePage *page, uint32 len)
{
	uint32		sums[N_SUMS];
	uint32		result = 0;
	uint32		i,
				j;

	/* initialize partial checksums to their corresponding offsets */
	memcpy(sums, checksumBaseOffsets, sizeof(checksumBaseOffsets));

	/* main checksum calculation */
	for (i = 0; i < len; i++)
		for (j = 0; j < N_SUMS; j++)
			CHECKSUM_COMP(sums[j], page->data[i][j]);

	/* finally add in two rounds of zeroes for additional mixing */
	for (i = 0; i < 2; i++)
		for (j = 0; j < N_SUMS; j++)
			CHECKSUM_COMP(sums[j], 0);

	/* xor fold partial checksums together */
	for (i = 0; i < N_SUMS; i++)
		result ^= sums[i];

	return result;
}

static bool
check_orioledb_page_checksum(OrioleDBOndiskPageHeader ondisk_page_header,
							 char *buf, const char *label, uint32 len)
{
	uint16		computedCheckSum = 0;

	((OrioleDBOndiskPageHeader *) buf)->checkSum = 0;

	computedCheckSum = (uint16) ((oriole_checksum_block((const OrioleDBChecksummablePage *) buf, len) % 65535) + 1);

	elog(DEBUG1, "Read %s disk page: stored checksum %u, computed checksum %u",
		 label, ondisk_page_header.checkSum, computedCheckSum);

	if (computedCheckSum != ondisk_page_header.checkSum)
	{
		ereport(WARNING,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("%s page checksum mismatch: stored %u, computed %u",
						label, ondisk_page_header.checkSum, computedCheckSum)));
		/* TODO: maybe ereport(ERROR) here once caller cleanup is safe */
		return false;
	}
	return true;
}

/*
 * Now we have only one compress version (1). When we have
 * different versions we'll need to bump
 * ORIOLEDB_COMPRESS_VERSION and add other variants of
 * decompress function from all previous page versions in
 * this function
 */
static bool
check_orioledb_compress_version(OrioleDBOndiskPageHeader ondisk_page_header)
{
	if (ondisk_page_header.compress_version != ORIOLEDB_COMPRESS_VERSION)
		elog(FATAL, "Page version %u of OrioleDB cluster is not among supported for conversion %u", ondisk_page_header.compress_version, ORIOLEDB_PAGE_VERSION);

	return false;
}

/*
 * Reads exactly amount bytes of a page image.
 *
 * A read that fails sets errno, but one that stops at the end of the file
 * does not, so tell the two apart: reporting the latter with %m would print
 * whatever an unrelated earlier call left in errno.
 */
static OReadPageResult
read_page_part(BTreeDescr *desc, char *buffer, uint32 chkpNum,
			   int amount, off_t offset)
{
	int			nbytes = btree_smgr_read(desc, buffer, chkpNum, amount, offset);

	if (nbytes == amount)
		return OReadPageResultOk;
	return nbytes < 0 ? OReadPageResultIOError : OReadPageResultShortRead;
}

/*
 * At this point, page is fully read and decompressed.  Do conversion of
 * needed data from OrioleDBOndiskPageHeader to OrioleDBPageHeader, and of the
 * page version (not implemented yet).
 */
static void
finish_page_read(Pointer img, OrioleDBOndiskPageHeader *ondisk_page_header,
				 bool needs_page_version_convert)
{
	if (needs_page_version_convert)
		convert_orioledb_page_version(img);

	/* Erase what's unused to be safe. */
	memset(img, 0, O_PAGE_HEADER_SIZE);
	((BTreePageHeader *) img)->o_header.checkpointNum = ondisk_page_header->checkpointNum;

#ifdef IS_DEV
	/* For eviction/page checkpoint number test */
	store_read_page_checkpoint_stats(((BTreePageHeader *) img)->o_header.checkpointNum);
#endif
}

/*
 * Turns the raw image of an uncompressed page, just read from disk into img,
 * into an in-memory page: verifies its checksum and converts its header.
 * Also used for pages read through AIO, which bypass read_page_from_disk().
 */
OReadPageResult
btree_finish_plain_page_read(Pointer img, bool checksumVerified)
{
	OrioleDBOndiskPageHeader ondisk_page_header;
	bool		needs_page_version_convert;

	/* for the checksum computation we need aligned buffer */
	Assert(((uintptr_t) img % sizeof(uint32)) == 0);

	ondisk_page_header = *((OrioleDBOndiskPageHeader *) img);
	needs_page_version_convert = check_orioledb_page_version(ondisk_page_header);

	if (orioledb_checksums_enabled && !checksumVerified &&
		!check_orioledb_page_checksum(ondisk_page_header, img, "plain",
									  oriole_checksum_block_len(ORIOLEDB_BLCKSZ)))
		return OReadPageResultChecksumFailed;

	elog(DEBUG1, "Read plain disk page: checkpoint %u", ondisk_page_header.checkpointNum);

	finish_page_read(img, &ondisk_page_header, needs_page_version_convert);
	return OReadPageResultOk;
}

/*
 * Whether the raw image of an uncompressed page carries the checksum of its
 * contents.  Leaves the image as it was and reports nothing, so that it can
 * run in an io worker; a page that fails is verified again by
 * btree_finish_plain_page_read(), which reports it.
 */
bool
btree_plain_page_checksum_ok(Pointer img)
{
	OrioleDBOndiskPageHeader *header = (OrioleDBOndiskPageHeader *) img;
	uint16		stored = header->checkSum;
	uint16		computed;

	if (!orioledb_checksums_enabled)
		return true;

	Assert(((uintptr_t) img % sizeof(uint32)) == 0);
	header->checkSum = 0;
	computed = (uint16) ((oriole_checksum_block((const OrioleDBChecksummablePage *) img,
												oriole_checksum_block_len(ORIOLEDB_BLCKSZ)) % 65535) + 1);
	header->checkSum = stored;
	return computed == stored;
}

/*
 * Reads a page from disk to the img from a valid downlink. It's fills an empty
 * array of offsets for the page.
 */
OReadPageResult
read_page_from_disk(BTreeDescr *desc, Pointer img, uint64 downlink,
					FileExtent *extent)
{
	off_t		byte_offset,
				read_size;
	uint64		offset = DOWNLINK_GET_DISK_OFF(downlink);
	uint32		chkpNum = 0;
	uint16		len = DOWNLINK_GET_DISK_LEN(downlink);
	OReadPageResult result;
	OrioleDBOndiskPageHeader ondisk_page_header = {0};
	bool		needs_page_version_convert;

	/* for the checksum computation we need aligned buffer */
	Assert(((uintptr_t) img % sizeof(uint32)) == 0);
	Assert(FileExtentOffIsValid(offset));
	Assert(FileExtentLenIsValid(len));

	extent->off = offset;
	extent->len = len;

	if (orioledb_s3_mode)
	{
		chkpNum = S3_GET_CHKP_NUM(offset);
		offset &= S3_OFFSET_MASK;
	}

	if (!OCompressIsValid(desc->compress))
	{
		/* easy case, read page from uncompressed index */
		Assert(len == 1);

		if (use_device)
			byte_offset = (off_t) offset * (off_t) ORIOLEDB_COMP_BLCKSZ;
		else
			byte_offset = (off_t) offset * (off_t) ORIOLEDB_BLCKSZ;
		read_size = ORIOLEDB_BLCKSZ;

		result = read_page_part(desc, img, chkpNum, read_size, byte_offset);
		if (result != OReadPageResultOk)
			return result;

		return btree_finish_plain_page_read(img, false);
	}
	else
	{
		OrioleDBChecksummablePage cp;
		char	   *buf = (char *) &cp;

		bool		compressed = len != (ORIOLEDB_BLCKSZ / ORIOLEDB_COMP_BLCKSZ);

		if (compressed)
		{
			bool		needs_compress_version_convert PG_USED_FOR_ASSERTS_ONLY;

			byte_offset = (off_t) offset * (off_t) ORIOLEDB_COMP_BLCKSZ;
			read_size = len * ORIOLEDB_COMP_BLCKSZ;

			result = read_page_part(desc, buf, chkpNum, read_size, byte_offset);
			if (result != OReadPageResultOk)
				return result;

			ondisk_page_header = *((OrioleDBOndiskPageHeader *) buf);
			needs_page_version_convert = check_orioledb_page_version(ondisk_page_header);

			if (orioledb_checksums_enabled &&
				!check_orioledb_page_checksum(ondisk_page_header, buf, "compressed", oriole_checksum_block_len(read_size)))
				return OReadPageResultChecksumFailed;

			needs_compress_version_convert = check_orioledb_compress_version(ondisk_page_header);
			Assert(!needs_compress_version_convert);
			o_decompress_page(buf + O_PAGE_HEADER_SIZE, ondisk_page_header.compress_page_size, img);
			elog(DEBUG1, "Read disk page: checkpoint %u size %d", ondisk_page_header.checkpointNum, ondisk_page_header.compress_page_size);

			/*
			 * Decompressed page has its own OrioleDBPageHeader with the same
			 * checkpointNum as is external OrioleDBOndiskPageHeader. It is
			 * redundant and unused, just check it.
			 */
			Assert(((BTreePageHeader *) img)->o_header.checkpointNum == ondisk_page_header.checkpointNum);
		}
		else
		{
			byte_offset = (off_t) offset * (off_t) ORIOLEDB_COMP_BLCKSZ;
			read_size = O_PAGE_HEADER_SIZE;

			/* details about written image parts are in write_page_to_disk */
			result = read_page_part(desc, (Pointer) &ondisk_page_header, chkpNum, read_size, byte_offset);
			byte_offset += read_size;

			if (result != OReadPageResultOk)
				return result;

			read_size = ORIOLEDB_BLCKSZ - O_PAGE_HEADER_SIZE;
			result = read_page_part(desc, img + O_PAGE_HEADER_SIZE, chkpNum, read_size, byte_offset);
			if (result != OReadPageResultOk)
				return result;

			needs_page_version_convert = check_orioledb_page_version(ondisk_page_header);

			if (orioledb_checksums_enabled)
			{
				/*
				 * The body is already in place at img + O_PAGE_HEADER_SIZE;
				 * put the header back in front of it so img holds the whole
				 * on-disk image, then verify.  img's header area is
				 * overwritten below.
				 */
				memcpy(img, &ondisk_page_header, O_PAGE_HEADER_SIZE);

				if (!check_orioledb_page_checksum(ondisk_page_header, img, "compressed (len=1)", oriole_checksum_block_len(ORIOLEDB_BLCKSZ)))
					return OReadPageResultChecksumFailed;
			}

			elog(DEBUG1, "Read disk page: checkpoint %u size %d", ondisk_page_header.checkpointNum, ORIOLEDB_BLCKSZ);
		}
	}

	finish_page_read(img, &ondisk_page_header, needs_page_version_convert);
	return OReadPageResultOk;
}

/*
 * Writes a page to the disk. An array of file offsets must be valid.
 */
static bool
write_page_to_disk(BTreeDescr *desc, FileExtent *extent, uint32 curChkpNum,
				   Pointer page, off_t page_size)
{

	off_t		byte_offset,
				write_size;
	bool		err = false;
	uint32		chkpNum = 0;
	OrioleDBChecksummablePage cp;
	char	   *buf = (char *) &cp;

	Assert(FileExtentOffIsValid(extent->off));

	byte_offset = (off_t) extent->off;

	if (orioledb_s3_mode)
	{
		chkpNum = S3_GET_CHKP_NUM(byte_offset);
		byte_offset &= S3_OFFSET_MASK;
	}

	if (!OCompressIsValid(desc->compress))
	{
		OrioleDBOndiskPageHeader *ondisk_page_header;

		/*
		 * Easy case, write whole page to uncompressed index.
		 */
		Assert(extent->len == 1);
		Assert(page_size == ORIOLEDB_BLCKSZ);

		if (use_device)
			byte_offset *= (off_t) ORIOLEDB_COMP_BLCKSZ;
		else
			byte_offset *= (off_t) ORIOLEDB_BLCKSZ;
		write_size = ORIOLEDB_BLCKSZ;

		memset(buf, 0, O_PAGE_HEADER_SIZE);
		ondisk_page_header = (OrioleDBOndiskPageHeader *) buf;
		ondisk_page_header->checkpointNum = curChkpNum;
		ondisk_page_header->page_version = ORIOLEDB_PAGE_VERSION;
		memcpy(&buf[O_PAGE_HEADER_SIZE], page + O_PAGE_HEADER_SIZE, ORIOLEDB_BLCKSZ - O_PAGE_HEADER_SIZE);

		if (orioledb_checksums_enabled)
			ondisk_page_header->checkSum = (uint16) ((oriole_checksum_block(&cp, oriole_checksum_block_len(write_size)) % 65535) + 1);

		err = btree_smgr_write(desc, buf, chkpNum, write_size, byte_offset) != write_size;

		elog(DEBUG1, "Wrote plain disk page: checkpoint %u", curChkpNum);
	}
	else
	{
		OrioleDBOndiskPageHeader ondisk_page_header = {0};

		byte_offset *= (off_t) ORIOLEDB_COMP_BLCKSZ;

		/*
		 * overflow protection
		 */
		Assert(sizeof(((OrioleDBOndiskPageHeader *) 0)->compress_page_size) == sizeof(uint16));
		Assert(ORIOLEDB_BLCKSZ < UINT16_MAX);

		/* Write header first */
		ondisk_page_header.compress_page_size = page_size;
		ondisk_page_header.checkpointNum = curChkpNum;
		ondisk_page_header.compress_version = ORIOLEDB_COMPRESS_VERSION;
		ondisk_page_header.page_version = ORIOLEDB_PAGE_VERSION;

		if (orioledb_checksums_enabled)
		{
			off_t		image_size;
			char	   *body;

			if (page_size != ORIOLEDB_BLCKSZ)
			{
				image_size = extent->len * ORIOLEDB_COMP_BLCKSZ;
				body = page;
			}
			else
			{
				/*
				 * Compression freed less than one ORIOLEDB_COMP_BLCKSZ, so
				 * the page is stored full and its header is inline in page.
				 */
				image_size = ORIOLEDB_BLCKSZ;
				body = page + O_PAGE_HEADER_SIZE;
			}

			memcpy(buf, &ondisk_page_header, O_PAGE_HEADER_SIZE);
			memcpy(&buf[O_PAGE_HEADER_SIZE], body, image_size - O_PAGE_HEADER_SIZE);
			ondisk_page_header.checkSum = (uint16) ((oriole_checksum_block(&cp, oriole_checksum_block_len(image_size)) % 65535) + 1);
		}

		write_size = O_PAGE_HEADER_SIZE;
		err = btree_smgr_write(desc, (char *) &ondisk_page_header, chkpNum, write_size, byte_offset) != write_size;
		byte_offset += write_size;

		if (err)
			return false;

		/* Write everything left except header, which is already written */
		if (page_size != ORIOLEDB_BLCKSZ)
		{
			/*
			 * Compressed chunks don't have external header, just make up for
			 * length
			 */
			write_size = extent->len * ORIOLEDB_COMP_BLCKSZ - O_PAGE_HEADER_SIZE;
			err = btree_smgr_write(desc, page, chkpNum, write_size, byte_offset) != write_size;
		}
		else
		{
			/*
			 * For non-compresses page cut already written header and make up
			 * for length
			 */
			page += O_PAGE_HEADER_SIZE;
			write_size = ORIOLEDB_BLCKSZ - O_PAGE_HEADER_SIZE;
			err = btree_smgr_write(desc, page, chkpNum, write_size, byte_offset) != write_size;
		}

		elog(DEBUG1, "Wrote disk page: checkpoint %u size %d", curChkpNum, (int) page_size);

	}

	return !err;
}

/*
 * Load the page where context is pointing from disk to memory, assuming parent
 * page is locked.
 */
static void load_page_internal(OBTreeFindPageContext *context,
							   Pointer readImg, uint64 readDownlink,
							   uint32 readChkpNum);

void
load_page(OBTreeFindPageContext *context)
{
	load_page_internal(context, NULL, 0, 0);
}

/*
 * Like load_page(), but takes the page from img, already read from disk by
 * the caller and verified as read_page_from_disk() does, if the parent still
 * refers to it by downlink and the extent cannot have been written since.
 * Otherwise the page is read as usual.
 *
 * The same downlink does not mean the same page image: a page written twice
 * in one checkpoint interval is rewritten in place, and a freed extent can be
 * handed out again.  chkpNum is a checkpoint the caller holds since before
 * it copied the parent image it took downlink from, as a seq scan does, so
 * that extents freed after it are not reused while no later checkpoint is
 * complete.
 */
void
load_page_from_image(OBTreeFindPageContext *context, Pointer img,
					 uint64 downlink, uint32 chkpNum)
{
	load_page_internal(context, img, downlink, chkpNum);
}

/*
 * Whether the image read from the page's extent is still what the extent
 * holds, see load_page_from_image().  Called with the parent's downlink
 * marked as IO in progress, so the page can no longer be written.
 */
static bool
read_image_is_current(BTreeDescr *desc, Pointer img, uint32 chkpNum)
{
	uint32		lastChkpNum;

	if (desc->storageType != BTreeStoragePersistence &&
		desc->storageType != BTreeStorageUnlogged)
		return false;

	/*
	 * A page is rewritten in place only by a write numbered at most its own
	 * checkpoint number, and every write after the caller took chkpNum is
	 * numbered above it.  An eviction may have taken its number earlier, but
	 * then the page was in memory, and the parent image the caller took the
	 * on-disk downlink from was copied after that.
	 */
	if (O_PAGE_HEADER(img)->checkpointNum > chkpNum)
		return false;

	/* An extent freed after chkpNum is not reused until a later checkpoint */
	pg_read_barrier();
	lastChkpNum = checkpoint_state->lastCheckpointNumber;
	return lastChkpNum <= chkpNum;
}

/*
 * Find and lock the parent of a page under load again: it was unlocked for
 * the read, and might have changed due to concurrent operations.  hikey is
 * the hikey of the page under load, NULL for the rightmost one, and level is
 * its level.
 *
 * That descent is a scratch use of the caller's context: it needs its own
 * flags, and nothing it does to them may be visible to the caller afterwards
 * -- find_page() maintains parentImg for a KEEP_PARENT caller, clears the
 * LOKEY_* results a KEEP_LOKEY caller is about to read, and leaves
 * refind_page() handing back a parent slot that belongs to neither descent.
 *
 * So save the whole flags word and put it back, rather than listing the flags
 * to preserve one by one: that list is what went wrong here, and a flag added
 * later would silently join the ones already missing from it.
 */
static void
load_page_refind_parent(OBTreeFindPageContext *context, OTuple *hikey,
						int level, OInMemoryBlkno parent_blkno,
						uint32 parent_change_count)
{
	uint16		saved_flags = context->flags;
	CommitSeqNo csn = context->csn;
	OFindPageResult result PG_USED_FOR_ASSERTS_ONLY;

	if (!BTREE_PAGE_FIND_IS(context, MODIFY))
	{
		Assert(BTREE_PAGE_FIND_IS(context, FETCH) ||
			   BTREE_PAGE_FIND_IS(context, IMAGE));
		BTREE_PAGE_FIND_UNSET(context, FETCH);
		BTREE_PAGE_FIND_SET(context, MODIFY);
	}
	BTREE_PAGE_FIND_UNSET(context, IMAGE);
	BTREE_PAGE_FIND_UNSET(context, KEEP_LOKEY);
	BTREE_PAGE_FIND_UNSET(context, KEEP_PARENT);
	BTREE_PAGE_FIND_SET(context, DOWNLINK_LOCATION);
	context->csn = COMMITSEQNO_INPROGRESS;

	result = refind_page(context, hikey,
						 hikey ? BTreeKeyPageHiKey : BTreeKeyRightmost,
						 level + 1, parent_blkno, parent_change_count);
	Assert(result == OFindPageResultSuccess);

	/* restore context state */
	context->csn = csn;
	context->flags = saved_flags;
}

/*
 * An error has cut short the IO that the downlink MAKE_IO_DOWNLINK(ionum)
 * stands for.  Lock the page holding that downlink and return its header, so
 * that the caller can put there what the others can work with.
 *
 * Call it before the IO lock is released: while it is held, the IO downlink
 * is ours alone.  That lets us find it by value on the page it was put to,
 * without the key comparisons that might be what has failed.  If it is not
 * there any more, we are left with the search by key.  hikey is the hikey of
 * the page under IO, NULL for the rightmost one, and level is its level.
 *
 * Without the downlink the tree can't be repaired, and everybody who meets
 * the downlink would wait for our IO forever.
 */
static BTreeNonLeafTuphdr *
find_failed_io_downlink(OBTreeFindPageContext *context, int ionum,
						OTuple *hikey, int level,
						OInMemoryBlkno *parent_blkno,
						uint32 parent_change_count)
{
	Page		parent = O_GET_IN_MEMORY_PAGE(*parent_blkno);
	BTreePageItemLocator *loc;
	BTreeNonLeafTuphdr *tuphdr;

	/* The change count tells whether the block is still that page */
	if (try_lock_page_and_check(*parent_blkno, level + 1, parent_change_count))
	{
		BTreePageItemLocator iloc;

		BTREE_PAGE_FOREACH_ITEMS(parent, &iloc)
		{
			tuphdr = (BTreeNonLeafTuphdr *) BTREE_PAGE_LOCATOR_GET_ITEM(parent, &iloc);
			if (tuphdr->downlink == MAKE_IO_DOWNLINK(ionum))
				return tuphdr;
		}
		unlock_page(*parent_blkno);
	}

	PG_TRY();
	{
		load_page_refind_parent(context, hikey, level,
								*parent_blkno, parent_change_count);
	}
	PG_CATCH();
	{
		EmitErrorReport();
		ereport(PANIC,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("could not find the downlink of a page whose IO has failed")));
	}
	PG_END_TRY();

	*parent_blkno = context->items[context->index].blkno;
	loc = &context->items[context->index].locator;
	parent = O_GET_IN_MEMORY_PAGE(*parent_blkno);
	tuphdr = (BTreeNonLeafTuphdr *) BTREE_PAGE_LOCATOR_GET_ITEM(parent, loc);
	if (tuphdr->downlink != MAKE_IO_DOWNLINK(ionum))
		ereport(PANIC,
				(errcode(ERRCODE_INTERNAL_ERROR),
				 errmsg("could not find the downlink of a page whose IO has failed")));
	return tuphdr;
}

/*
 * Take back what load_page() has put into shared memory for a load that an
 * error has cut short: the parent gets its on-disk downlink again, and the
 * page taken for the load, if any, returns to the pool.
 */
static void
load_page_abort_io(OBTreeFindPageContext *context, int ionum, uint64 downlink,
				   OInMemoryBlkno blkno, OTuple *hikey, int level,
				   OInMemoryBlkno parent_blkno, uint32 parent_change_count)
{
	BTreeNonLeafTuphdr *tuphdr;

	/* The IO lock held interrupts, until errfinish() has reset the count */
	HOLD_INTERRUPTS();

	/* Whatever the error has left locked, the page under load included */
	release_all_page_locks();

	/* Nothing refers to that page: the downlink is still an IO one */
	if (OInMemoryBlknoIsValid(blkno))
		ppool_free_page(context->desc->ppool, blkno, false);

	tuphdr = find_failed_io_downlink(context, ionum, hikey, level,
									 &parent_blkno, parent_change_count);
	page_block_reads(parent_blkno);
	tuphdr->downlink = downlink;
	PAGE_INC_N_ONDISK(O_GET_IN_MEMORY_PAGE(parent_blkno));
	unlock_page(parent_blkno);

	unlock_io(ionum);
}

/*
 * Params for STOPEVENT_LOAD_PAGE_FAIL: which tree the page is of, and whether
 * the page has been read already.
 */
static Jsonb *
load_page_fail_stopevent_params(BTreeDescr *desc, bool loaded)
{
	JsonbParseState *state = NULL;
	Jsonb	   *res;
	MemoryContext mctx = MemoryContextSwitchTo(stopevents_cxt);

	pushJsonbValue(&state, WJB_BEGIN_OBJECT, NULL);
	btree_desc_stopevent_params_internal(desc, &state);
	jsonb_push_bool_key(&state, "loaded", loaded);
	res = JsonbValueToJsonb(pushJsonbValue(&state, WJB_END_OBJECT, NULL));
	MemoryContextSwitchTo(mctx);

	return res;
}

static void
load_page_internal(OBTreeFindPageContext *context, Pointer readImg,
				   uint64 readDownlink, uint32 readChkpNum)
{
	OrioleDBPageDesc *page_desc;
	BTreeDescr *desc = context->desc;
	OInMemoryBlkno parent_blkno;
	Page		parent_page;
	BTreePageItemLocator *parent_loc;
	uint64		downlink;
	int			context_index,
				ionum;
	uint32		parent_change_count;
	BTreeNonLeafTuphdr *int_hdr;
	volatile OInMemoryBlkno blkno = OInvalidInMemoryBlkno;
	OFixedKey	target_hikey;
	int			target_level;
	Page		page;
	char		pg_attribute_aligned(sizeof(uint32)) buf[ORIOLEDB_BLCKSZ];
	OReadPageResult read_result;
	uint32		chkpNum = 0;

	context_index = context->index;
	parent_blkno = context->items[context_index].blkno;
	parent_loc = &context->items[context_index].locator;
	parent_change_count = context->items[context_index].pageChangeCount;
	parent_page = O_GET_IN_MEMORY_PAGE(parent_blkno);

	ionum = assign_io_num(parent_blkno, BTREE_PAGE_LOCATOR_GET_OFFSET(parent_page, parent_loc));

	/* Modify parent downlink: indicate that IO is in-progress */
	page_block_reads(parent_blkno);
	int_hdr = (BTreeNonLeafTuphdr *) BTREE_PAGE_LOCATOR_GET_ITEM(parent_page, parent_loc);
	Assert(DOWNLINK_IS_ON_DISK(int_hdr->downlink));

	downlink = int_hdr->downlink;

	int_hdr->downlink = MAKE_IO_DOWNLINK(ionum);
	Assert(PAGE_GET_N_ONDISK(parent_page) > 0);
	PAGE_DEC_N_ONDISK(parent_page);

	BTREE_PAGE_LOCATOR_NEXT(parent_page, parent_loc);
	if (BTREE_PAGE_LOCATOR_IS_VALID(parent_page, parent_loc))
		copy_fixed_page_key(desc, &target_hikey, parent_page, parent_loc);
	else if (!O_PAGE_IS(parent_page, RIGHTMOST))
		copy_fixed_hikey(desc, &target_hikey, parent_page);
	else
		clear_fixed_key(&target_hikey);
	target_level = PAGE_GET_LEVEL(parent_page) - 1;

	unlock_page(parent_blkno);

	PG_TRY();
	{
		if (STOPEVENT_CONDITION(STOPEVENT_LOAD_PAGE_FAIL,
								load_page_fail_stopevent_params(desc, false)))
			elog(ERROR, "Debug condition: page load failed before the read.");

		/* Prepare new page metaPage-data */
		ppool_reserve_pages(desc->ppool, PPOOL_RESERVE_FIND, 1);
		blkno = ppool_alloc_page(desc->ppool, PPOOL_RESERVE_FIND);
		lock_page(blkno);
		page_block_reads(blkno);

		Assert(OInMemoryBlknoIsValid(blkno));
		page = O_GET_IN_MEMORY_PAGE(blkno);
		page_desc = O_GET_IN_MEMORY_PAGEDESC(blkno);

		page_desc->flags = 0;

		/* Read page data and put it to the page */
		if (readImg != NULL && downlink == readDownlink &&
			read_image_is_current(desc, readImg, readChkpNum))
		{
			page_desc->fileExtent.off = DOWNLINK_GET_DISK_OFF(downlink);
			page_desc->fileExtent.len = DOWNLINK_GET_DISK_LEN(downlink);
			read_result = OReadPageResultOk;
		}
		else
		{
			readImg = buf;
			read_result = read_page_from_disk(desc, buf, downlink,
											  &page_desc->fileExtent);
		}
		if (read_result != OReadPageResultOk)
		{
			/* the cleanup below must not change what %m reports */
			int			save_errno = errno;

			if (orioledb_s3_mode)
				chkpNum = S3_GET_CHKP_NUM(page_desc->fileExtent.off);

			/*
			 * Nothing refers to the page taken for the read, so hand it back.
			 * Error cleanup would only release its lock: the page would stay
			 * at UCM_INVALID_LEVEL, which neither the clock sweep nor
			 * ucm_occupy_free_page() ever picks, and be lost to the pool for
			 * good.
			 */
			ppool_free_page(desc->ppool, blkno, true);

			blkno = OInvalidInMemoryBlkno;

			if (read_result == OReadPageResultChecksumFailed)
				ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
								errmsg("invalid page with file offset " UINT64_FORMAT " in %s",
									   DOWNLINK_GET_DISK_OFF(downlink),
									   btree_smgr_filename(desc, DOWNLINK_GET_DISK_OFF(downlink), chkpNum))));
			else if (read_result == OReadPageResultShortRead)
				ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
								errmsg("could not read page with file offset " UINT64_FORMAT " from %s: unexpected end of file",
									   DOWNLINK_GET_DISK_OFF(downlink),
									   btree_smgr_filename(desc, DOWNLINK_GET_DISK_OFF(downlink), chkpNum))));
			else
			{
				errno = save_errno;
				ereport(ERROR, (errcode_for_file_access(),
								errmsg("could not read page with file offset " UINT64_FORMAT " from %s: %m",
									   DOWNLINK_GET_DISK_OFF(downlink),
									   btree_smgr_filename(desc, DOWNLINK_GET_DISK_OFF(downlink), chkpNum))));
			}
		}

		put_page_image(blkno, readImg);
		ppool_ucm_init(desc->ppool, blkno);

		/* The merge hint was about siblings this page no longer has in memory */
		btree_page_clear_merge_hint(O_GET_IN_MEMORY_PAGE(blkno));

		/*
		 * Stamp the page's identity from the descriptor of the tree we are
		 * descending, not from the parent's page descriptor: the parent was
		 * unlocked above and may have been evicted/reused (potentially by the
		 * reentrant eviction inside ppool_alloc_page() just above), in which
		 * case its page descriptor's oids would be invalid (0,0,0) or belong
		 * to another tree.  The loaded page belongs to desc, so use desc's
		 * oids/type -- which is exactly what init_new_btree_page() does.
		 */
		page_desc->type = desc->type;
		page_desc->oids = desc->oids;
		page_desc->oids.spcoid = desc->oids.spcoid;

		Assert(O_PAGE_IS(page, LEAF) ||
			   (PAGE_GET_N_ONDISK(page) == BTREE_PAGE_ITEMS_COUNT(page)));

		if (orioledb_s3_mode && !O_PAGE_IS(page, LEAF))
		{
			BTreePageItemLocator loc;

			/*
			 * In S3 mode schedule load of all the page children for faster
			 * warmup.
			 */
			BTREE_PAGE_FOREACH_ITEMS(page, &loc)
			{
				BTreeNonLeafTuphdr *tupHdr;

				tupHdr = (BTreeNonLeafTuphdr *) BTREE_PAGE_LOCATOR_GET_ITEM(page, &loc);
				(void) s3_schedule_downlink_load(desc, tupHdr->downlink);
			}
		}

		unlock_page(blkno);

		EA_LOAD_INC(blkno);

		if (STOPEVENTS_ENABLED())
		{
			Jsonb	   *params;

			params = btree_page_stopevent_params(desc, page);
			STOPEVENT(STOPEVENT_LOAD_PAGE_REFIND, params);
		}

		if (STOPEVENT_CONDITION(STOPEVENT_LOAD_PAGE_FAIL,
								load_page_fail_stopevent_params(desc, true)))
			elog(ERROR, "Debug condition: page load failed after the read.");

		if (PAGE_GET_LEVEL(page) != target_level)
			ereport(PANIC, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
							errmsg("error reading downlink %X/%X in relfile (%u, %u)",
								   (uint32) (downlink >> 32), (uint32) (downlink),
								   desc->oids.datoid, desc->oids.relnode),
							errdetail("Level mismatch, expected: %d, found: %d",
									  PAGE_GET_LEVEL(page), target_level)));

		if (O_PAGE_IS(page, RIGHTMOST))
		{
			if (!O_TUPLE_IS_NULL(target_hikey.tuple))
				ereport(PANIC, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
								errmsg("error reading downlink %X/%X in relfile (%u, %u)",
									   (uint32) (downlink >> 32), (uint32) (downlink),
									   desc->oids.datoid, desc->oids.relnode),
								errdetail("Hikeys don't match.")));
			load_page_refind_parent(context, NULL, PAGE_GET_LEVEL(page),
									parent_blkno, parent_change_count);
		}
		else
		{
			OTuple		hikey;

			BTREE_PAGE_GET_HIKEY(hikey, page);

			if (O_TUPLE_IS_NULL(target_hikey.tuple) ||
				o_btree_cmp(desc, &hikey, BTreeKeyNonLeafKey, &target_hikey, BTreeKeyNonLeafKey) != 0)
				ereport(PANIC, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
								errmsg("error reading downlink %X/%X in relfile (%u, %u)",
									   (uint32) (downlink >> 32), (uint32) (downlink),
									   desc->oids.datoid, desc->oids.relnode),
								errdetail("Hikeys don't match.")));
			load_page_refind_parent(context, &hikey, PAGE_GET_LEVEL(page),
									parent_blkno, parent_change_count);
		}
	}
	PG_CATCH();
	{
		load_page_abort_io(context, ionum, downlink, blkno,
						   O_TUPLE_IS_NULL(target_hikey.tuple) ? NULL : &target_hikey.tuple,
						   target_level, parent_blkno, parent_change_count);
		PG_RE_THROW();
	}
	PG_END_TRY();

	context_index = context->index;
	parent_blkno = context->items[context_index].blkno;
	parent_loc = &context->items[context_index].locator;
	parent_change_count = context->items[context_index].pageChangeCount;

	/* Replace parent downlink with orioledb downlink */
	page_block_reads(parent_blkno);
	parent_page = O_GET_IN_MEMORY_PAGE(parent_blkno);
	int_hdr = (BTreeNonLeafTuphdr *) BTREE_PAGE_LOCATOR_GET_ITEM(parent_page, parent_loc);
	Assert(int_hdr->downlink == MAKE_IO_DOWNLINK(ionum));
	int_hdr->downlink = MAKE_IN_MEMORY_DOWNLINK(blkno, O_PAGE_HEADER(page)->pageChangeCount);

	unlock_io(ionum);
}

/*
 * Returns pointer to writable image. It compresses page if needed.
 */
static inline Pointer
get_write_img(BTreeDescr *desc, Page page, size_t *size)
{
	Pointer		result;

	if (OCompressIsValid(desc->compress))
	{
		result = o_compress_page(page, size, desc->compress);
		if (*size > (ORIOLEDB_BLCKSZ - ORIOLEDB_COMP_BLCKSZ - O_PAGE_HEADER_SIZE))
		{
			/*
			 * No sense to write compressed page
			 */
			result = page;
			*size = ORIOLEDB_BLCKSZ;
		}
	}
	else
	{
		result = page;
		*size = ORIOLEDB_BLCKSZ;
	}
	return result;
}

#ifdef USE_ASSERT_CHECKING
static void
prewrite_image_check(Page p)
{
	if (!O_PAGE_IS(p, LEAF))
	{
		BTreePageItemLocator loc;

		BTREE_PAGE_FOREACH_ITEMS(p, &loc)
		{
			BTreeNonLeafTuphdr *tuphdr = (BTreeNonLeafTuphdr *) BTREE_PAGE_LOCATOR_GET_ITEM(p, &loc);

			Assert(DOWNLINK_IS_ON_DISK(tuphdr->downlink));
		}
	}
}
#endif

/*
 * A cached descriptor named a meta page that the page pool has since handed to
 * another tree.  Make the descriptor forget the incarnation.
 *
 * Forgetting matters as much as not using the page: a descriptor that keeps
 * naming the wrong pages would skip the tree on every later pass, and its
 * dirty pages would never be written.  Clearing the block numbers is enough --
 * the next o_btree_try_use_shmem() then takes its slow path, reads the current
 * root info out of shared memory and re-runs the tree init, which is what
 * re-points the seq bufs at the meta page the tree has now.
 *
 * This is the repair that a cached descriptor otherwise never gets.  A backend
 * gets it from the invalidation message an eviction sends
 * (o_invalidate_oids() -> o_invalidate_descrs() ->
 * index_descr_delete_from_hash() -> checkpointable_tree_free()) and from the
 * change count check in find_page() on its next descent.  The orioledb
 * bgwriter gets neither: it runs no statements, so it accepts no invalidation
 * messages, and it reaches pages from the clock sweep rather than through a
 * descent.
 */
void
forget_stale_tree_incarnation(BTreeDescr *desc)
{
	desc->rootInfo.rootPageBlkno = OInvalidInMemoryBlkno;
	desc->rootInfo.metaPageBlkno = OInvalidInMemoryBlkno;
	desc->rootInfo.rootPageChangeCount = 0;
	desc->rootInfo.metaPageChangeCount = 0;
}

/*
 * Returns downlink to the page or InvalidDiskDownlink if fails.
 */
uint64
perform_page_io(BTreeDescr *desc, OInMemoryBlkno blkno,
				Page img, uint32 checkpoint_number, bool copy_blkno,
				bool *dirty_parent)
{
	Page		page = O_GET_IN_MEMORY_PAGE(blkno);
	BTreePageHeader *header = (BTreePageHeader *) page;
	OrioleDBPageDesc *page_desc = O_GET_IN_MEMORY_PAGEDESC(blkno);
	Pointer		write_img;
	size_t		write_size;
	int			chkp_index;
	bool		less_num,
				err = false;

#ifdef USE_ASSERT_CHECKING
	prewrite_image_check(img);

	/*
	 * Everything below reaches the seq bufs through desc->nextChkp[] and
	 * desc->tmpBuf[], which live in the meta page, so every caller has to
	 * have established that the page is still this incarnation's: walk_page()
	 * does it under the page lock and evict_btree() again after
	 * walk_page_evict_root() released it.  State that here, at the use site
	 * -- this is the line issue #1113 reported, and asserting the invariant
	 * where it is relied on is what makes the regression test fail if the
	 * checks above ever stop covering a path.
	 *
	 * Local temporary trees are exempt for the same reason they are exempt
	 * from the seq buf assertions further down: they keep a backend-local
	 * free space map and never touch these shared buffers.
	 */
	Assert(btree_desc_is_local_temp(desc) || BTREE_META_PAGE_IS_OURS(desc));
#endif

	EA_WRITE_INC(blkno);

	less_num = header->o_header.checkpointNum < checkpoint_number;
	if (less_num)
	{
		/*
		 * Page wasn't yet written during given checkpoint, so we have to
		 * relocate it in order to implement copy-on-write checkpointing.
		 */
		if ((uintptr_t) page != (uintptr_t) img)
		{
			/*
			 * we need to update the written checkpoint number for the img too
			 */
			header = (BTreePageHeader *) img;
			header->o_header.checkpointNum = checkpoint_number;
			header = (BTreePageHeader *) page;
		}
		header->o_header.checkpointNum = checkpoint_number;
	}
	else
	{
		Assert(header->o_header.checkpointNum == checkpoint_number);
	}

	write_img = get_write_img(desc, img, &write_size);

	/*
	 * Determine the file position to write this page.
	 */
	chkp_index = checkpoint_number % 2;
	if (orioledb_s3_mode)
	{
		if (less_num)
		{
			err = !get_free_disk_extent(desc, checkpoint_number, write_size, &page_desc->fileExtent);
			*dirty_parent = true;
		}
		else
		{
			if (!OCompressIsValid(desc->compress))
			{
				/* easy case: no compression */
				*dirty_parent = false;
			}
			else
			{
				uint16		old_len = page_desc->fileExtent.len,
							new_len = FileExtentLen(write_size);

				if (old_len < new_len)
				{
					err = !get_free_disk_extent(desc, checkpoint_number, write_size, &page_desc->fileExtent);
					*dirty_parent = true;
				}
				else if (old_len > new_len)
				{
					page_desc->fileExtent.len = new_len;
					*dirty_parent = true;
				}
				else
				{
					*dirty_parent = false;
				}
			}
		}
	}
	else if (less_num)
	{
		/*
		 * Page wasn't yet written during given checkpoint, so we have to
		 * relocate it in order to implement copy-on-write checkpointing.
		 */

		if (FileExtentIsValid(page_desc->fileExtent))
		{
#ifdef USE_ASSERT_CHECKING

			/*
			 * Shared seq_bufs should be initialized by checkpointer.  User
			 * temporary trees keep their own backend-local free space map and
			 * do not use these shared buffers at all; system trees that
			 * happen to be BTreeStorageTemporary still share a pool and only
			 * skip the nextChkp assertion (no .map file).
			 */
			if (!btree_desc_is_local_temp(desc))
			{
				if (desc->storageType != BTreeStorageTemporary)
				{
					SpinLockAcquire(&desc->nextChkp[chkp_index].shared->lock);
					Assert(desc->nextChkp[chkp_index].shared->tag.num == checkpoint_number);
					SpinLockRelease(&desc->nextChkp[chkp_index].shared->lock);
				}
				SpinLockAcquire(&desc->tmpBuf[chkp_index].shared->lock);
				Assert(desc->tmpBuf[chkp_index].shared->tag.num == checkpoint_number);
				SpinLockRelease(&desc->tmpBuf[chkp_index].shared->lock);
			}
#endif
			free_extent_for_checkpoint(desc, &page_desc->fileExtent, checkpoint_number);
		}

		/* Get free disk page to locate new page image */
		if (copy_blkno)
		{
			err = !get_free_disk_extent_copy_blkno(desc, write_size,
												   &page_desc->fileExtent,
												   checkpoint_number);
		}
		else
		{
			err = !get_free_disk_extent(desc, checkpoint_number, write_size, &page_desc->fileExtent);
		}

		*dirty_parent = true;
	}
	else
	{
		/*
		 * Has been already written during given checkpoint, so rewrite page
		 * in-place.
		 */
		Assert(FileExtentIsValid(page_desc->fileExtent));
		if (!OCompressIsValid(desc->compress))
		{
			/* easy case: no compression */
			*dirty_parent = false;
		}
		else
		{
			uint16		old_len = page_desc->fileExtent.len,
						new_len = FileExtentLen(write_size);

			/*
			 * check: is current image take as much space as previous written
			 * page?
			 */
			if (old_len < new_len)
			{
				free_extent_for_checkpoint(desc, &page_desc->fileExtent, checkpoint_number);
				/* allocate more file blocks */
				if (copy_blkno)
				{
					err = !get_free_disk_extent_copy_blkno(desc, write_size,
														   &page_desc->fileExtent,
														   checkpoint_number);
				}
				else
				{
					err = !get_free_disk_extent(desc, checkpoint_number,
												write_size, &page_desc->fileExtent);
				}
			}
			else if (old_len > new_len)
			{
				/*
				 * free space
				 */
				FileExtent	free_extent;

				free_extent.len = page_desc->fileExtent.len - new_len;
				free_extent.off = page_desc->fileExtent.off + new_len;

				if (!seq_buf_write_file_extent(&desc->nextChkp[chkp_index], free_extent) ||
					!seq_buf_write_file_extent(&desc->tmpBuf[chkp_index], free_extent))
				{
					err = true;
				}
				page_desc->fileExtent.len = new_len;
				pg_atomic_fetch_add_u64(&BTREE_GET_META(desc)->extentsChangeCount, 1);
			}

			*dirty_parent = old_len != new_len;
		}
	}

	if (err)
	{
		ereport(PANIC, (errcode_for_file_access(),
						errmsg("could not (re) allocate file blocks for page %d to file %s: %m",
							   blkno, btree_smgr_filename(desc, 0, checkpoint_number))));
	}

	Assert(FileExtentIsValid(page_desc->fileExtent));

	if (!write_page_to_disk(desc, &page_desc->fileExtent, checkpoint_number, write_img, write_size))
	{
		ereport(PANIC, (errcode_for_file_access(),
						errmsg("could not write page %d to file %s with offset %lu: %m",
							   blkno,
							   btree_smgr_filename(desc, page_desc->fileExtent.off, checkpoint_number),
							   (unsigned long) page_desc->fileExtent.off)));

		return InvalidDiskDownlink;
	}

	Assert(FileExtentIsValid(page_desc->fileExtent));
	return MAKE_ON_DISK_DOWNLINK(page_desc->fileExtent);
}

/*
 * Performs page write for autonomous checkpoint images.
 *
 * Returns downlink to the page.
 */
uint64
perform_page_io_autonomous(BTreeDescr *desc, uint32 chkpNum, Page img, FileExtent *extent)
{
	Pointer		write_img;
	size_t		write_size;

#ifdef USE_ASSERT_CHECKING
	prewrite_image_check(img);
#endif

	write_img = get_write_img(desc, img, &write_size);

	if (!get_free_disk_extent(desc, chkpNum, write_size, extent))
	{
		ereport(PANIC, (errcode_for_file_access(),
						errmsg("could not get free file offset for write page to file %s: %m",
							   btree_smgr_filename(desc, 0, 0))));

		return InvalidDiskDownlink;
	}

	Assert(FileExtentIsValid(*extent));

	if (!write_page_to_disk(desc, extent, chkpNum, write_img, write_size))
	{
		uint64		offset;

		if (orioledb_s3_mode)
		{
			offset = extent->off & S3_OFFSET_MASK;
			chkpNum = S3_GET_CHKP_NUM(extent->off);
		}
		else
		{
			offset = extent->off;
			chkpNum = 0;
		}

		ereport(PANIC, (errcode_for_file_access(),
						errmsg("could not write autonomous page to file %s with offset %lu: %m",
							   btree_smgr_filename(desc, offset, chkpNum),
							   (unsigned long) offset)));

		return InvalidDiskDownlink;
	}

	Assert(FileExtentIsValid(*extent));
	return MAKE_ON_DISK_DOWNLINK(*extent);
}

/*
 * Performs page write for tree build.
 *
 * Returns downlink to the page.
 */
uint64
perform_page_io_build(BTreeDescr *desc, Page img,
					  FileExtent *extent, BTreeMetaPage *metaPage)
{
	Pointer		write_img;
	size_t		write_size;
	uint32		chkpNum;

	btree_page_update_max_key_len(desc, img);

#ifdef USE_ASSERT_CHECKING
	prewrite_image_check(img);
#endif

	write_img = get_write_img(desc, img, &write_size);

	if (orioledb_s3_mode)
		chkpNum = checkpoint_state->lastCheckpointNumber;
	else
		chkpNum = 0;

	if (!OCompressIsValid(desc->compress))
	{
		Assert(write_size == ORIOLEDB_BLCKSZ);

		extent->len = 1;
		if (use_device)
			extent->off = orioledb_device_alloc(desc, ORIOLEDB_BLCKSZ) / ORIOLEDB_COMP_BLCKSZ;
		else
			extent->off = pg_atomic_fetch_add_u64(&metaPage->datafileLength[chkpNum % 2], 1);
	}
	else
	{
		extent->len = FileExtentLen(write_size);
		if (use_device)
			extent->off = orioledb_device_alloc(desc, ORIOLEDB_BLCKSZ) / ORIOLEDB_COMP_BLCKSZ;
		else
			extent->off = pg_atomic_fetch_add_u64(&metaPage->datafileLength[chkpNum % 2], extent->len);
	}

	if (orioledb_s3_mode)
	{
		uint64		blcksz = OCompressIsValid(desc->compress) ? ORIOLEDB_COMP_BLCKSZ : ORIOLEDB_BLCKSZ;
		int			threshold = ORIOLEDB_S3_PART_SIZE / blcksz;

		if ((extent->off + threshold - 1) / threshold !=
			(extent->off + threshold - 1 + extent->len) / threshold)
		{
			S3HeaderTag tag;
			uint64		offset = (extent->off + extent->len - 1) * blcksz;
			int			index;

			Assert((extent->off + threshold - 1) / threshold + 1 ==
				   (extent->off + threshold - 1 + extent->len) / threshold);

			tag.key.oids = desc->oids;
			tag.key.oids.spcoid = desc->oids.spcoid;
			tag.checkpointNum = chkpNum;
			tag.segNum = offset / ORIOLEDB_SEGMENT_SIZE;
			index = (offset % ORIOLEDB_SEGMENT_SIZE) / ORIOLEDB_S3_PART_SIZE;

			/*
			 * The allocation ran into a part the file did not have yet, so
			 * its contents are here and nothing has to be fetched -- but only
			 * if we are the ones who claimed it.  After a crash restart the
			 * datafile length rewinds into a part the previous run had
			 * already uploaded and evicted, so a reader can have a download
			 * of exactly this part in flight; forcing it to Loaded from here
			 * leaves the s3 worker to fail Assert(status ==
			 * S3PartStatusLoading) when that download finishes, and hands
			 * eviction a part somebody is still writing into.
			 *
			 * s3_header_mark_part_loading() counts the part in
			 * numberOfLoadedParts on the transition it makes, so there is
			 * nothing to add here either.
			 */
			if (s3_header_mark_part_loading(tag, index) == S3PartStatusNotLoaded)
				s3_header_mark_part_loaded(tag, index);
		}

		extent->off |= (uint64) chkpNum << S3_CHKP_NUM_SHIFT;
	}

	Assert(FileExtentIsValid(*extent));

	if (!write_page_to_disk(desc, extent, 0, write_img, write_size))
	{
		ereport(PANIC, (errcode_for_file_access(),
						errmsg("could not write autonomous page to file %s with offset %lu: %m",
							   btree_smgr_filename(desc, extent[0].off, chkpNum),
							   (unsigned long) extent[0].off)));

		return InvalidDiskDownlink;
	}

	Assert(FileExtentIsValid(*extent));
	return MAKE_ON_DISK_DOWNLINK(*extent);
}

/*
 * Prepare internal page for writing to disk.
 */
static bool
prepare_non_leaf_page(Page p)
{
	BTreePageItemLocator loc;

	BTREE_PAGE_FOREACH_ITEMS(p, &loc)
	{
		BTreeNonLeafTuphdr *tuphdr = (BTreeNonLeafTuphdr *) BTREE_PAGE_LOCATOR_GET_ITEM(p, &loc);

		if (DOWNLINK_IS_IN_IO(tuphdr->downlink))
			return false;

		if (DOWNLINK_IS_IN_MEMORY(tuphdr->downlink))
		{
			OInMemoryBlkno child = DOWNLINK_GET_IN_MEMORY_BLKNO(tuphdr->downlink);
			OrioleDBPageDesc *desc = O_GET_IN_MEMORY_PAGEDESC(child);

			if (!try_lock_page(child))
				return false;

			/*
			 * It's worth less to write non-leaf page, if it's going to anyway
			 * become dirty after writing of child.
			 */
			if (IS_DIRTY(child) || desc->ionum >= 0)
			{
				unlock_page(child);
				return false;
			}

			/* XXX: should we also consider checkpoint number of child page? */
			Assert(FileExtentIsValid(desc->fileExtent));
			tuphdr->downlink = MAKE_ON_DISK_DOWNLINK(desc->fileExtent);
			unlock_page(child);
		}
	}

	PAGE_SET_N_ONDISK(p, BTREE_PAGE_ITEMS_COUNT(p));
	return true;
}

/*
 * Take what the search for the parent of a locked page needs.  write_page()
 * searches after it has unlocked the page, and a pointer into the page is no
 * good then: a concurrent split moves the hikey.
 */
static void
write_page_parent_key(BTreeDescr *desc, Page p, bool is_root,
					  OFixedKey *hikey, bool *rightmost, int *level)
{
	if (is_root)
		return;

	*level = PAGE_GET_LEVEL(p);
	*rightmost = O_PAGE_IS(p, RIGHTMOST);
	if (!*rightmost)
		copy_fixed_hikey(desc, hikey, p);
}

/*
 * Take back what write_page() has put into shared memory for a write that an
 * error has cut short: the parent gets its in-memory downlink again, if we
 * were evicting the page, and the page stops being under IO.
 *
 * The page may have been given a new extent that its parent knows nothing
 * about.  Forget that the page was written during this checkpoint: the next
 * write gives it a new extent again and marks the parent dirty.
 */
static void
write_page_abort_io(OBTreeFindPageContext *context, OInMemoryBlkno blkno,
					int ionum, bool evict, OTuple *hikey, int level,
					OInMemoryBlkno parent_blkno, uint32 parent_change_count)
{
	Page		p = O_GET_IN_MEMORY_PAGE(blkno);
	OrioleDBPageDesc *page_desc = O_GET_IN_MEMORY_PAGEDESC(blkno);

	/* The IO lock held interrupts, until errfinish() has reset the count */
	HOLD_INTERRUPTS();

	/* Whatever the failed search for the parent has left locked */
	release_all_page_locks();

	if (evict)
	{
		BTreeNonLeafTuphdr *tuphdr;

		tuphdr = find_failed_io_downlink(context, ionum, hikey, level,
										 &parent_blkno, parent_change_count);
		page_block_reads(parent_blkno);
		tuphdr->downlink = MAKE_IN_MEMORY_DOWNLINK(blkno, O_PAGE_GET_CHANGE_COUNT(p));
		unlock_page(parent_blkno);
	}

	lock_page(blkno);
	((BTreePageHeader *) p)->o_header.checkpointNum = 0;
	MARK_DIRTY(context->desc, blkno);
	page_desc->ionum = -1;
	unlock_page(blkno);

	unlock_io(ionum);
}

/*
 * Params for STOPEVENT_WRITE_PAGE_REFIND_PARENT_FAIL: which tree the page is
 * of, and whether it is being evicted.
 */
static Jsonb *
write_page_fail_stopevent_params(BTreeDescr *desc, bool evict)
{
	JsonbParseState *state = NULL;
	Jsonb	   *res;
	MemoryContext mctx = MemoryContextSwitchTo(stopevents_cxt);

	pushJsonbValue(&state, WJB_BEGIN_OBJECT, NULL);
	btree_desc_stopevent_params_internal(desc, &state);
	jsonb_push_bool_key(&state, "evict", evict);
	res = JsonbValueToJsonb(pushJsonbValue(&state, WJB_END_OBJECT, NULL));
	MemoryContextSwitchTo(mctx);

	return res;
}

/*
 * Evict the page, assuming target page and its parent are locked.
 */
static void
write_page(OBTreeFindPageContext *context, OInMemoryBlkno blkno, Page img,
		   uint32 checkpoint_number,
		   bool evict, bool copy_blkno)
{
	BTreeDescr *desc = context->desc;
	OInMemoryBlkno parent_blkno = OInvalidInMemoryBlkno;
	Page		parent_page = NULL;
	Page		p = O_GET_IN_MEMORY_PAGE(blkno);
	BTreePageItemLocator *parent_loc;
	int			ionum = -1,
				context_index;
	BTreeNonLeafTuphdr *int_hdr = NULL;
	uint32		parent_change_count = 0;
	OrioleDBPageDesc *page_desc = O_GET_IN_MEMORY_PAGEDESC(blkno);
	bool		is_root = desc->rootInfo.rootPageBlkno == blkno;
	OFixedKey	hikey;
	bool		rightmost = false;
	int			level = 0;

	/* rootPageBlkno can not be evicted here */
	Assert(!evict || !is_root);
	Assert(OInMemoryBlknoIsValid(desc->rootInfo.rootPageBlkno));
	Assert(page_is_locked(blkno) || O_PAGE_IS_LOCAL(blkno));
	EA_EVICT_INC(blkno);

	if (!is_root)
	{
		context_index = context->index;
		parent_blkno = context->items[context_index].blkno;
		parent_loc = &context->items[context_index].locator;
		parent_change_count = context->items[context_index].pageChangeCount;

		parent_page = O_GET_IN_MEMORY_PAGE(parent_blkno);

		ionum = assign_io_num(parent_blkno, BTREE_PAGE_LOCATOR_GET_OFFSET(parent_page, parent_loc));

		/* Prepare to modify downlink in parent page */
		page_block_reads(parent_blkno);
		int_hdr = (BTreeNonLeafTuphdr *) BTREE_PAGE_LOCATOR_GET_ITEM(parent_page, parent_loc);
	}
	else
	{
		/*
		 * Root page still need ionum to prevent changing of checkpoint
		 * number.
		 */
		ionum = assign_io_num(blkno, MaxOffsetNumber);
	}

	if (!IS_DIRTY(blkno))
	{
		Assert(evict);

		/*
		 * Easy case: page isn't dirty and doesn't need to be written to the
		 * disk.  Then we just have to change downlink in the parent.
		 */
		Assert(FileExtentIsValid(page_desc->fileExtent));
		int_hdr->downlink = MAKE_ON_DISK_DOWNLINK(page_desc->fileExtent);
		PAGE_INC_N_ONDISK(parent_page);

		/* Concurrent readers should give up when we release the lock... */
		O_PAGE_CHANGE_COUNT_INC(p);
		unlock_page(blkno);
		unlock_io(ionum);
	}
	else
	{
		uint64		new_downlink,
					old_downlink = 0;
		bool		dirty_parent;

		/* Mark parent downlink as IO in-progress. */
		if (evict)
		{
			old_downlink = int_hdr->downlink;
			int_hdr->downlink = MAKE_IO_DOWNLINK(ionum);
			O_PAGE_CHANGE_COUNT_INC(p);
		}
		/* Caller (walk_page()) ensured that there is no IO in progress */
		Assert(page_desc->ionum < 0);
		page_desc->ionum = ionum;
		if (!is_root)
			unlock_page(parent_blkno);

		/* Perform actual IO */
		if (evict)
		{
			write_page_parent_key(desc, p, is_root, &hikey, &rightmost, &level);
			unlock_page(blkno);

			/*
			 * Unlike after_ionum_set, the parent's downlink is IN_IO here,
			 * which is what makes the readers wait for us.
			 */
			PG_TRY();
			{
				if (STOPEVENTS_ENABLED())
				{
					Jsonb	   *params;

					params = btree_page_stopevent_params(desc, p);
					STOPEVENT(STOPEVENT_AFTER_EVICT_IONUM_SET, params);
				}
				new_downlink = perform_page_io(desc, blkno, p,
											   checkpoint_number, copy_blkno, &dirty_parent);

				if (DiskDownlinkIsValid(new_downlink))
					writeback_put_extent(&io_writeback, desc, new_downlink);
			}
			PG_CATCH();
			{
				write_page_abort_io(context, blkno, ionum, evict,
									rightmost ? NULL : &hikey.tuple, level,
									parent_blkno, parent_change_count);
				PG_RE_THROW();
			}
			PG_END_TRY();

			/* Page is not dirty anymore */
			CLEAN_DIRTY(desc->ppool, blkno);
		}
		else
		{
			/* Non-leaf pages are already copied by caller */
			if (O_PAGE_IS(p, LEAF))
				memcpy(img, p, ORIOLEDB_BLCKSZ);

			CLEAN_DIRTY_CONCURRENT(blkno);
			unlock_page(blkno);

			PG_TRY();
			{
				if (STOPEVENTS_ENABLED())
				{
					Jsonb	   *params;

					params = btree_page_stopevent_params(desc, p);
					STOPEVENT(STOPEVENT_AFTER_IONUM_SET, params);
				}
				new_downlink = perform_page_io(desc, blkno, img,
											   checkpoint_number, copy_blkno, &dirty_parent);

				if (DiskDownlinkIsValid(new_downlink))
					writeback_put_extent(&io_writeback, desc, new_downlink);
			}
			PG_CATCH();
			{
				write_page_abort_io(context, blkno, ionum, evict,
									rightmost ? NULL : &hikey.tuple, level,
									parent_blkno, parent_change_count);
				PG_RE_THROW();
			}
			PG_END_TRY();

			/* Clean dirty only if there are no concurrent writes */
			lock_page(blkno);
			if (!IS_DIRTY_CONCURRENT(blkno))
				CLEAN_DIRTY(desc->ppool, blkno);
			write_page_parent_key(desc, p, is_root, &hikey, &rightmost, &level);
			unlock_page(blkno);

			if (!DiskDownlinkIsValid(new_downlink))
			{
				page_desc->ionum = -1;
				unlock_io(ionum);
				ereport(ERROR, (errcode_for_file_access(),
								errmsg("could not evict page %d to disk: %m", blkno)));
			}
			else if (!dirty_parent)
			{
				page_desc->ionum = -1;
				unlock_io(ionum);
				perform_writeback(&io_writeback);
				return;
			}
		}

		if (!is_root)
		{
			OFindPageResult result PG_USED_FOR_ASSERTS_ONLY = OFindPageResultFailure;

			PG_TRY();
			{
				STOPEVENT(STOPEVENT_WRITE_PAGE_REFIND_PARENT, NULL);

				if (STOPEVENT_CONDITION(STOPEVENT_WRITE_PAGE_REFIND_PARENT_FAIL,
										write_page_fail_stopevent_params(desc, evict)))
					elog(ERROR, "Debug condition: the search for the parent of a written page failed.");

				/* Refind parent */
				BTREE_PAGE_FIND_SET(context, DOWNLINK_LOCATION);
				if (rightmost)
					result = refind_page(context, NULL, BTreeKeyRightmost,
										 level + 1,
										 parent_blkno, parent_change_count);
				else
					result = refind_page(context, &hikey.tuple, BTreeKeyPageHiKey,
										 level + 1,
										 parent_blkno, parent_change_count);
			}
			PG_CATCH();
			{
				write_page_abort_io(context, blkno, ionum, evict,
									rightmost ? NULL : &hikey.tuple, level,
									parent_blkno, parent_change_count);
				PG_RE_THROW();
			}
			PG_END_TRY();
			Assert(result == OFindPageResultSuccess);

			BTREE_PAGE_FIND_UNSET(context, DOWNLINK_LOCATION);

			context_index = context->index;
			parent_blkno = context->items[context_index].blkno;
			parent_loc = &context->items[context_index].locator;
			parent_change_count = context->items[context_index].pageChangeCount;

			/* Replace parent downlink with on-disk link */
			parent_page = O_GET_IN_MEMORY_PAGE(parent_blkno);
			page_block_reads(parent_blkno);
			int_hdr = (BTreeNonLeafTuphdr *) BTREE_PAGE_LOCATOR_GET_ITEM(parent_page, parent_loc);

			if (!DiskDownlinkIsValid(new_downlink))
			{
				/* error happens on write, rollback changes in shared memory */
				if (evict)
					int_hdr->downlink = old_downlink;
				page_desc->ionum = -1;
				unlock_io(ionum);
				unlock_page(parent_blkno);
				ereport(ERROR, (errcode_for_file_access(),
								errmsg("could not evict page %d to disk: %m", blkno)));
			}
			else
			{
				if (dirty_parent)
					MARK_DIRTY(desc, parent_blkno);

				if (evict)
				{
					int_hdr->downlink = new_downlink;
					PAGE_INC_N_ONDISK(parent_page);
				}
			}
		}
		page_desc->ionum = -1;
		unlock_io(ionum);
	}

	if (!is_root)
		unlock_page(parent_blkno);

	if (evict)
		ppool_free_page(desc->ppool, blkno, false);

	perform_writeback(&io_writeback);
}

static void
btree_finalize_private_seq_bufs(BTreeDescr *desc, EvictedTreeData *evicted_data)
{
	int			chkp_index;
	bool		is_compressed = OCompressIsValid(desc->compress);

	Assert(desc->storageType == BTreeStorageTemporary ||
		   desc->storageType == BTreeStoragePersistence ||
		   desc->storageType == BTreeStorageUnlogged);

	/* we must not evict BTree under checkpoint */

	if (desc->storageType == BTreeStoragePersistence || desc->storageType == BTreeStorageUnlogged)
	{
		chkp_index = SEQ_BUF_SHARED_EXIST(desc->nextChkp[0].shared) ? 0 : 1;

		Assert(!SEQ_BUF_SHARED_EXIST(desc->nextChkp[1 - chkp_index].shared));
		Assert(!SEQ_BUF_SHARED_EXIST(desc->tmpBuf[1 - chkp_index].shared));
		Assert(is_compressed || SEQ_BUF_SHARED_EXIST(desc->freeBuf.shared));
		Assert(SEQ_BUF_SHARED_EXIST(desc->nextChkp[chkp_index].shared));
		Assert(SEQ_BUF_SHARED_EXIST(desc->tmpBuf[chkp_index].shared));
	}
	else
	{
		chkp_index = SEQ_BUF_SHARED_EXIST(desc->tmpBuf[0].shared) ? 0 : 1;

		Assert(!SEQ_BUF_SHARED_EXIST(desc->tmpBuf[1 - chkp_index].shared));
		Assert(is_compressed || SEQ_BUF_SHARED_EXIST(desc->freeBuf.shared));
		Assert(SEQ_BUF_SHARED_EXIST(desc->tmpBuf[chkp_index].shared));
	}

	if (is_compressed)
	{
		evicted_data->freeBuf.tag = desc->freeBuf.tag;
		evicted_data->freeBuf.offset = 0;
	}
	else
	{
		evicted_data->freeBuf.tag = desc->freeBuf.shared->tag;
		evicted_data->freeBuf.offset = seq_buf_finalize(&desc->freeBuf);
		FREE_PAGE_IF_VALID(desc->ppool, desc->freeBuf.shared->pages[0]);
		FREE_PAGE_IF_VALID(desc->ppool, desc->freeBuf.shared->pages[1]);
	}

	/*
	 * We must always finalize seq bufs (not just close them) to save the
	 * correct offset into evicted data.  On restore, init_seq_buf() uses a
	 * non-NULL evicted pointer to skip the skip_len reservation (e.g.
	 * CheckpointFileHeader).  If the offset is left at 0, the header space
	 * won't be reserved, and seq_buf_finalize() at checkpoint time will
	 * return a size smaller than sizeof(CheckpointFileHeader).
	 */
	if (desc->storageType == BTreeStoragePersistence || desc->storageType == BTreeStorageUnlogged)
	{
		evicted_data->nextChkp.tag = desc->nextChkp[chkp_index].shared->tag;
		evicted_data->nextChkp.offset = seq_buf_finalize(&desc->nextChkp[chkp_index]);
		FREE_PAGE_IF_VALID(desc->ppool, desc->nextChkp[chkp_index].shared->pages[0]);
		FREE_PAGE_IF_VALID(desc->ppool, desc->nextChkp[chkp_index].shared->pages[1]);

		evicted_data->tmpBuf.tag = desc->tmpBuf[chkp_index].shared->tag;
		evicted_data->tmpBuf.offset = seq_buf_finalize(&desc->tmpBuf[chkp_index]);
		FREE_PAGE_IF_VALID(desc->ppool, desc->tmpBuf[chkp_index].shared->pages[0]);
		FREE_PAGE_IF_VALID(desc->ppool, desc->tmpBuf[chkp_index].shared->pages[1]);
	}
	else
	{
		evicted_data->tmpBuf.tag = desc->tmpBuf[chkp_index].shared->tag;
		evicted_data->tmpBuf.offset = seq_buf_finalize(&desc->tmpBuf[chkp_index]);
		FREE_PAGE_IF_VALID(desc->ppool, desc->tmpBuf[chkp_index].shared->pages[0]);
		FREE_PAGE_IF_VALID(desc->ppool, desc->tmpBuf[chkp_index].shared->pages[1]);
	}
}

/*
 * Evict the tree, assuming rootPageBlkno page is locked.
 */
static bool
evict_btree(BTreeDescr *desc, uint32 checkpoint_number)
{
	OInMemoryBlkno root_blkno = desc->rootInfo.rootPageBlkno;
	Page		rootPageBlkno = O_GET_IN_MEMORY_PAGE(root_blkno);
	OrioleDBPageDesc *root_desc = O_GET_IN_MEMORY_PAGEDESC(root_blkno);
	BTreeMetaPage *metaPage = BTREE_GET_META(desc);
	CheckpointFileHeader file_header = {0};
	EvictedTreeData evicted_tree_data = {{0}};
	uint64		new_downlink;
	char		img[ORIOLEDB_BLCKSZ];
	bool		was_dirty;
	uint32		chkpNum = 0;
	bool		notModified;
	bool		storeEvictedData;
	bool		hasMetaLock = LWLockHeldByMe(&checkpoint_state->oTablesMetaLock);
	SharedRootInfoKey evict_key;
	int			evict_lockNo;

	Assert(ORootPageIsValid(desc) && OMetaPageIsValid(desc) &&
		   (O_PAGE_STATE_IS_LOCKED(pg_atomic_read_u64(&(O_PAGE_HEADER(rootPageBlkno)->state))) || O_PAGE_IS_LOCAL(root_blkno)));

	/*
	 * walk_page() asked the same question before it got here, but it released
	 * the page lock in between -- walk_page_evict_root() has to, to take the
	 * evict locks in the right order -- so ask again before this function
	 * starts changing anything.  Everything below finalizes the seq bufs in
	 * the meta page, and doing that to whatever tree holds that page now is
	 * the damage issue #1113 reported.  Skipping is what the caller does with
	 * a false return.
	 */
	if (unlikely(!BTREE_META_PAGE_IS_OURS(desc)))
	{
		unlock_page(root_blkno);
		ereport(LOG,
				(errmsg("OrioleDB skipped evicting tree (%u, %u, %u): its meta page %u belongs to another tree now",
						desc->oids.datoid, desc->oids.reloid,
						desc->oids.relnode,
						desc->rootInfo.metaPageBlkno)));
		forget_stale_tree_incarnation(desc);
		return false;
	}

	/*
	 * Try to acquire oSharedRootInfoInsertLocks early to avoid deadlocks. If
	 * we can't get it, bail out — the page will be evicted later.
	 */
	evict_key.datoid = desc->oids.datoid;
	evict_key.relnode = desc->oids.relnode;
	evict_key.tablespace = desc->oids.spcoid;
	evict_lockNo = tag_hash(&evict_key, sizeof(evict_key)) % SHARED_ROOT_INFO_INSERT_NUM_LOCKS;
	if (!LWLockConditionalAcquire(&checkpoint_state->oSharedRootInfoInsertLocks[evict_lockNo],
								  LW_EXCLUSIVE))
	{
		unlock_page(root_blkno);
		return false;
	}

	/*
	 * Ask again, now under the insert lock, whether the checkpointer has this
	 * tree.  The answers walk_page_evict_root() got came without it, and
	 * nothing else keeps the checkpointer out: it announces a tree in
	 * checkpoint_state and then waits out whoever holds this lock before it
	 * loads the tree (checkpoint_tables_callback()), so from here on either
	 * we see its announcement or it waits for us to finish.
	 */
	if (tree_is_held_by_checkpoint(desc))
	{
		LWLockRelease(&checkpoint_state->oSharedRootInfoInsertLocks[evict_lockNo]);
		unlock_page(root_blkno);
		return false;
	}

	/*
	 * Claim the tree, and give up if a backend is reaching into its meta
	 * page.  Descending readers need nothing from us -- every page they touch
	 * is checked by change count -- but a process holding the page itself has
	 * no such check, so it says so in its own slot and we look.
	 */
	if (!btree_claim_meta_page_for_eviction(desc))
	{
		LWLockRelease(&checkpoint_state->oSharedRootInfoInsertLocks[evict_lockNo]);
		unlock_page(root_blkno);
		return false;
	}

	/*
	 * Take the last lock that can refuse us now, while the root is still
	 * locked and untouched: past the change count bump below there is no way
	 * back.
	 */
	if (!hasMetaLock &&
		!LWLockConditionalAcquire(&checkpoint_state->oTablesMetaLock,
								  LW_SHARED))
	{
		btree_release_meta_page_claim();
		LWLockRelease(&checkpoint_state->oSharedRootInfoInsertLocks[evict_lockNo]);
		unlock_page(root_blkno);
		return false;
	}

	/*
	 * Make whoever meets the root after we unlock it give up and reload, the
	 * way write_page() does for a page it evicts.  No relation lock keeps
	 * writers out while the page is being written, so without this a writer
	 * could lock the root, find its change count still good, and modify a
	 * page that is about to be freed.
	 */
	O_PAGE_CHANGE_COUNT_INC(rootPageBlkno);

	/* we check it before */
	Assert(!RightLinkIsValid(BTREE_PAGE_GET_RIGHTLINK(rootPageBlkno)));
	if (orioledb_s3_mode)
	{
		btree_s3_flush(desc, checkpoint_number);
	}

	was_dirty = IS_DIRTY(root_blkno);

	/*
	 * Checking FileExtentIsValid() is essential for just created temporary
	 * trees which aren't dirty, but don't have fileExtent initialized.
	 */
	if (was_dirty || !FileExtentIsValid(root_desc->fileExtent))
	{
		bool		not_used;

		CLEAN_DIRTY(desc->ppool, root_blkno);

		/* Code above ensured there is no IO in progress */
		Assert(root_desc->ionum < 0);
		root_desc->ionum = assign_io_num(root_blkno, InvalidOffsetNumber);
		memcpy(img, rootPageBlkno, ORIOLEDB_BLCKSZ);
		unlock_page(root_blkno);

		new_downlink = perform_page_io(desc, root_blkno, img, checkpoint_number,
									   false, &not_used);
		if (!DiskDownlinkIsValid(new_downlink))
		{
			elog(FATAL, "Can not evict rootPageBlkno page on disk.");
		}

		writeback_put_extent(&io_writeback, desc, new_downlink);
		unlock_io(root_desc->ionum);
		root_desc->ionum = -1;
	}
	else
	{
		Assert(FileExtentIsValid(root_desc->fileExtent));
		new_downlink = MAKE_ON_DISK_DOWNLINK(root_desc->fileExtent);
		unlock_page(root_blkno);
	}

	/*
	 * The root page is written and unlocked, and the tree is still whole:
	 * everything below takes it apart.  A test parks here to sit in the gap
	 * between the two questions this function asks about sequential scans --
	 * it declined the eviction above if it saw one, and asserts below that
	 * none appeared meanwhile.
	 */
	if (STOPEVENTS_ENABLED())
	{
		JsonbParseState *state = NULL;
		Jsonb	   *params;
		MemoryContext mctx = MemoryContextSwitchTo(stopevents_cxt);

		pushJsonbValue(&state, WJB_BEGIN_OBJECT, NULL);
		btree_desc_stopevent_params_internal(desc, &state);
		params = JsonbValueToJsonb(pushJsonbValue(&state, WJB_END_OBJECT, NULL));
		MemoryContextSwitchTo(mctx);
		STOPEVENT(STOPEVENT_AFTER_TREE_ROOT_PAGE_WRITE, params);
	}

	file_header.rootDownlink = new_downlink;

	ppool_free_page(desc->ppool, root_blkno, false);

	if (orioledb_s3_mode)
		chkpNum = S3_GET_CHKP_NUM(DOWNLINK_GET_DISK_OFF(new_downlink));

	file_header.datafileLength = pg_atomic_read_u64(&metaPage->datafileLength[chkpNum % 2]);
	file_header.leafPagesNum = pg_atomic_read_u32(&metaPage->leafPagesNum);
	file_header.ctid = pg_atomic_read_u64(&metaPage->ctid);
	file_header.bridgeCtid = pg_atomic_read_u64(&metaPage->bridge_ctid);
	file_header.numFreeBlocks = pg_atomic_read_u64(&metaPage->numFreeBlocks);

	evicted_tree_data.key.datoid = desc->oids.datoid;
	evicted_tree_data.key.relnode = desc->oids.relnode;
	evicted_tree_data.key.tablespace = desc->oids.spcoid;
	evicted_tree_data.file_header = file_header;
	evicted_tree_data.maxLocation[0] = metaPage->partsInfo[0].writeMaxLocation;
	evicted_tree_data.maxLocation[1] = metaPage->partsInfo[1].writeMaxLocation;
	evicted_tree_data.dirtyFlag1 = metaPage->dirtyFlag1;
	evicted_tree_data.dirtyFlag2 = metaPage->dirtyFlag2;
	evicted_tree_data.punchHolesChkpNum = metaPage->punchHolesChkpNum;

	notModified = (!metaPage->dirtyFlag1 && !metaPage->dirtyFlag2);

	/*
	 * Free all private seq buf pages and get their offsets
	 */
	if (!orioledb_s3_mode || desc->storageType == BTreeStorageTemporary)
		btree_finalize_private_seq_bufs(desc, &evicted_tree_data);

	/*
	 * Hand the meta page back only if nothing is registered against it.  A
	 * sequential scan counts itself there to say it is still reading the
	 * files of a checkpoint, and can_use_checkpoint_extents() reads that
	 * count; freeing the page underneath would lose the answer and let the
	 * page be handed to another tree while a scan still means to decrement
	 * it.  The last scan to leave frees it instead -- the same bargain
	 * cleanup_btree() already strikes.
	 */
	if (meta_page_get_num_seq_scans(desc->rootInfo.metaPageBlkno) == 0)
		ppool_free_page(desc->ppool, desc->rootInfo.metaPageBlkno, false);
	else
		metaPage->toBeFreedOnSeqScanRelease = true;

	/*
	 * The claim held the page from the moment this eviction started until
	 * now, so that nobody could pin a page about to be handed away.  It goes
	 * with the page rather than being written back; see
	 * btree_forget_meta_page_claim().
	 */
	btree_forget_meta_page_claim();

	desc->rootInfo.rootPageBlkno = OInvalidInMemoryBlkno;
	desc->rootInfo.metaPageBlkno = OInvalidInMemoryBlkno;

	perform_writeback(&io_writeback);

	/*
	 * Check if we can skip the evicted data if tree has no modification after
	 * writing the last *.map file.
	 *
	 * For compressed trees we must always store evicted data.  Otherwise, on
	 * reload was_evicted will be false and o_tree_init_free_extents() will
	 * try to re-insert free extents that are already present in the in-memory
	 * system trees (they are not cleaned up on eviction), causing assertion
	 * failures in free_extent().
	 */
	storeEvictedData = desc->storageType != BTreeStoragePersistence ||
		!notModified || OCompressIsValid(desc->compress);

	/*
	 * Nor can the *.map file of a checkpoint that is still running stand in
	 * for the evicted data.  Its free list is the one the tree has once that
	 * checkpoint is complete: it names the blocks the checkpoint relocated
	 * pages from, which the previous checkpoint's image keeps until then.  A
	 * tree reloaded from it would write over them, and the checkpoint would
	 * punch them out of the file on completion.
	 */
	if (!storeEvictedData)
	{
		bool		found;
		uint32		mapChkpNum;

		mapChkpNum = o_get_latest_chkp_num(desc->oids.datoid,
										   desc->oids.relnode,
										   desc->oids.spcoid,
										   PG_UINT32_MAX, &found);
		if (found && mapChkpNum > checkpoint_state->lastCheckpointNumber)
			storeEvictedData = true;
	}

	if (storeEvictedData)
		insert_evicted_data(&evicted_tree_data);

	elog(DEBUG1, "evict_btree: (%u, %u) chkpNum=%u notModified=%d",
		 desc->oids.datoid, desc->oids.relnode,
		 chkpNum, notModified);

	/*
	 * Shared descr drops to signalize other backends that tree is evicted.
	 * Backends and workers can create a new SharedRootInfo* after this.
	 */
	o_drop_shared_root_info(desc->oids.datoid, desc->oids.relnode,
							desc->oids.spcoid);

	LWLockRelease(&checkpoint_state->oSharedRootInfoInsertLocks[evict_lockNo]);

	if (!hasMetaLock)
		LWLockRelease(&checkpoint_state->oTablesMetaLock);

	return true;
}

BTreeDescr *
index_oids_get_btree_descr(ORelOids oids, OIndexType type)
{
	OIndexDescr *indexDescr = NULL;
	BTreeDescr *desc;
	bool		nested;

	/* Check is this table is visible for us */
	indexDescr = o_fetch_index_descr(oids, type,
									 false, &nested);

	if (indexDescr == NULL)
		return NULL;

	desc = &indexDescr->desc;

	if (!o_btree_try_use_shmem(desc))
		return NULL;

	return desc;
}

/*
 * Like index_oids_get_btree_descr(), but never builds or rebuilds the
 * descriptor: it only returns one that is already cached for the tablespace in
 * oids.spcoid.  This avoids the O_INDICES TOAST read (a multi-kilobyte palloc)
 * that get_index_descr() performs on a cache miss / tablespace mismatch, so it
 * is safe to call from a critical section.  Used by the CHECK_PAGE_STATS
 * diagnostic in unlock_check_page(); the checked page is locked in memory, so
 * the tree's shared root is already loaded and o_btree_try_use_shmem() below
 * hits its fast path without reserving pages.  Returns NULL when no suitable
 * cached descriptor exists (the diagnostic then simply skips the page).
 */
BTreeDescr *
index_oids_get_btree_descr_cached(ORelOids oids)
{
	OIndexDescr *indexDescr;
	BTreeDescr *desc;

	indexDescr = get_cached_index_descr(oids);
	if (indexDescr == NULL)
		return NULL;

	desc = &indexDescr->desc;

	if (!o_btree_try_use_shmem(desc))
		return NULL;

	return desc;
}

/*
 * Find the descriptor of a tree whose root page is to be evicted, or say that
 * this tree is not to be evicted now.
 *
 * Eviction takes no relation lock.  Other processes are kept safe without
 * one: a descent checks every page by change count, whoever reaches into the
 * tree's shared state directly pins its meta page (which the claim in
 * evict_btree() respects), the checkpointer announces the tree in
 * checkpoint_state before it loads it, and cleanup_btree() takes the same
 * insert lock evict_btree() holds throughout.  A heavyweight lock would add
 * nothing to that but a way to block eviction: every transaction that has so
 * much as read a table holds one on it until it ends.
 *
 * What is left is this process, and transactions that have written.  This
 * process may be evicting from inside an operation on the very tree -- page
 * reservation runs the clock sweep -- with state a descent would not
 * revalidate for it, so decline a tree whose relation it has locked at all.
 * A transaction that has written to a tree (or locked rows in it, or is
 * altering it) needs the tree for its abort, which must not have to load it
 * back: an abort that runs out of pages fails again and again until the
 * error stack overflows.  So decline a tree whose relation somebody holds
 * more than AccessShareLock on -- looking, not locking.  A transaction that
 * has only read keeps nothing loaded.  For a primary index the table counts
 * too: a sequential scan locks only the table.
 */
static BTreeDescr *
get_evict_btree_descr(OInMemoryBlkno blkno, ORelOids oids, OIndexType type)
{
	BTreeDescr *desc;
	OIndexDescr *id;

	if (o_tables_rel_is_locked_by_me(&oids))
		return NULL;
	if (!is_recovery_in_progress() && o_tables_rel_has_nonread_lockers(&oids))
		return NULL;

	AcceptInvalidationMessages();

	desc = index_oids_get_btree_descr(oids, type);

	if (desc == NULL ||
		desc->rootInfo.rootPageBlkno != blkno)
		return NULL;

	if (desc->type != oIndexPrimary)
		return desc;

	/* A ctid primary index is the table itself. */
	id = (OIndexDescr *) desc->arg;
	if (!id->primaryIsCtid &&
		(o_tables_rel_is_locked_by_me(&id->tableOids) ||
		 (!is_recovery_in_progress() &&
		  o_tables_rel_has_nonread_lockers(&id->tableOids))))
		return NULL;

	return desc;
}

/*
 * Pre-lock checks for walk_page().  Validates page state and resolves the
 * btree descriptor before the page lock is acquired.
 *
 * Returns the BTreeDescr pointer on success (caller should proceed to lock),
 * or NULL if the page should be skipped.  Sets *oids as a side effect.
 */
static BTreeDescr *
walk_page_prelock_check(OInMemoryBlkno blkno, bool evict,
						OrioleDBPageDesc *page_desc, Page p,
						ORelOids *oids)
{
	BTreeDescr *desc;

	if (!ORelOidsIsValid(page_desc->oids) || page_desc->type == oIndexInvalid)
		return NULL;

	/*
	 * Read field2 directly rather than via PAGE_GET_N_ONDISK(): we don't hold
	 * the page lock here, so a concurrent leaf/non-leaf transition could fire
	 * the macro's debug assert even though the outer flag check just passed.
	 * The result of this comparison is racy by design and gets re-validated
	 * once the page is locked.
	 */
	if (!O_PAGE_IS(p, LEAF) && evict &&
		((BTreePageHeader *) p)->field2 != BTREE_PAGE_ITEMS_COUNT(p))
		return NULL;

	if (!evict && !IS_DIRTY(blkno))
		return NULL;

	/* Important to access the shared memory once */
	*oids = *((volatile ORelOids *) &page_desc->oids);

	/*
	 * index_oids_get_btree_descr() might imply page eviction.  We shouldn't
	 * do this while holding a page lock.  So, we need to do this before
	 * locking the page.
	 */
	if (IS_SYS_TREE_OIDS(*oids))
	{
		/*
		 * Defensively reject an out-of-range system-tree number before it
		 * indexes fixed arrays.  Under normal operation the page descriptor
		 * oids are stamped from a valid BTreeDescr, but a corrupted shared
		 * memory state could carry a forged value.
		 */
		if (oids->relnode < 1 || oids->relnode > SYS_TREES_NUM)
			return NULL;
		if (sys_tree_get_storage_type(oids->relnode) != BTreeStorageInMemory)
			desc = get_sys_tree(oids->relnode);
		else
			return NULL;
	}
	else
	{
		/* Check is this index is visible for us */
		desc = index_oids_get_btree_descr(*oids,
										  page_desc->type);

		if (desc == NULL)
			return NULL;
	}

	return desc;
}

typedef enum WalkPageCheckResult
{
	WalkPageCheckPassed,
	WalkPageCheckFailed,
	WalkPageCheckWaitIO
} WalkPageCheckResult;

/*
 * Locked-page validity checks for walk_page().  Must be called with the page
 * lock held.
 *
 * Returns WalkPageCheckPassed if all checks pass (page remains locked).
 * Returns WalkPageCheckFailed if a check fails (page is unlocked).
 * Returns WalkPageCheckWaitIO if IO is in progress (page is unlocked,
 *         *ionum is set for the caller to wait on).
 *
 * When !evict, also prepares the non-leaf page image into img.
 */
static WalkPageCheckResult
walk_page_check_locked(OInMemoryBlkno blkno, bool evict,
					   OrioleDBPageDesc *page_desc, Page p,
					   ORelOids oids, char *img, int *ionum)
{
	if (!ORelOidsIsValid(page_desc->oids) ||
		page_desc->type == oIndexInvalid ||
		!ORelOidsIsEqual(oids, page_desc->oids))
	{
		unlock_page(blkno);
		return WalkPageCheckFailed;
	}

	if (!evict && !IS_DIRTY(blkno))
	{
		unlock_page(blkno);
		return WalkPageCheckFailed;
	}

	if (O_PAGE_IS(p, PRE_CLEANUP))
	{
		unlock_page(blkno);
		return WalkPageCheckFailed;
	}

	/* On concurrent IO, unlock and let the caller decide to wait or skip */
	*ionum = page_desc->ionum;
	if (*ionum >= 0)
	{
		unlock_page(blkno);
		return WalkPageCheckWaitIO;
	}

	if (!O_PAGE_IS(p, LEAF) && evict && PAGE_GET_N_ONDISK(p) != BTREE_PAGE_ITEMS_COUNT(p))
	{
		unlock_page(blkno);
		return WalkPageCheckFailed;
	}

	if (!O_PAGE_IS(p, LEAF) && !evict)
	{
		memcpy(img, p, ORIOLEDB_BLCKSZ);
		if (!prepare_non_leaf_page(img))
		{
			unlock_page(blkno);
			return WalkPageCheckFailed;
		}
	}

	if (RightLinkIsValid(BTREE_PAGE_GET_RIGHTLINK(p)))
	{
		unlock_page(blkno);
		return WalkPageCheckFailed;
	}

	return WalkPageCheckPassed;
}

/*
 * Handle root page eviction in walk_page().  Called with the page lock held.
 * Manages all lock/unlock internally, including the two-pass protocol:
 * release page lock, look the descriptor up, re-lock and re-validate.
 */
static OWalkPageResult
walk_page_evict_root(BTreeDescr *desc, OInMemoryBlkno blkno,
					 OrioleDBPageDesc *page_desc, Page p,
					 ORelOids oids)
{
	uint32		checkpoint_number;
	bool		copy_blkno;
	bool		result = false;
	int			ionum;

	if (tree_is_held_by_checkpoint(desc))
	{
		unlock_page(blkno);
		return OWalkPageSkipped;
	}

	/*
	 * Release the page lock before accepting invalidations and looking the
	 * descriptor up, which may read the catalog.
	 */
	unlock_page(blkno);

	desc = get_evict_btree_descr(blkno, oids, page_desc->type);
	if (!desc)
		return OWalkPageSkipped;

	/* Re-lock the page and re-validate all checks. */
	if (!try_lock_page(blkno))
		return OWalkPageSkipped;

	if (walk_page_check_locked(blkno, true, page_desc, p,
							   oids, NULL, &ionum) != WalkPageCheckPassed)
		return OWalkPageSkipped;

	if (tree_is_held_by_checkpoint(desc))
	{
		unlock_page(blkno);
		return OWalkPageSkipped;
	}

	if (desc->rootInfo.rootPageBlkno != blkno)
	{
		unlock_page(blkno);
		return OWalkPageSkipped;
	}

	if (!get_checkpoint_number(desc, blkno, &checkpoint_number, &copy_blkno))
	{
		unlock_page(blkno);
		return OWalkPageSkipped;
	}

	result = evict_btree(desc, checkpoint_number);

	if (result && STOPEVENTS_ENABLED())
	{
		JsonbParseState *state = NULL;
		Jsonb	   *params;
		MemoryContext mctx = MemoryContextSwitchTo(stopevents_cxt);

		pushJsonbValue(&state, WJB_BEGIN_OBJECT, NULL);
		btree_desc_stopevent_params_internal(desc, &state);
		params = JsonbValueToJsonb(pushJsonbValue(&state, WJB_END_OBJECT, NULL));
		MemoryContextSwitchTo(mctx);

		STOPEVENT(STOPEVENT_EVICT_BEFORE_INVALIDATION, params);
	}

	o_invalidate_oids(oids);

	/*
	 * The tree is gone from shared memory and its pages are back in the pool,
	 * and this process holds nothing.  A test parks here to stop the pool
	 * from moving on: the block numbers the tree just gave up are the ones
	 * its next incarnation will be handed.
	 */
	if (result && STOPEVENTS_ENABLED())
	{
		JsonbParseState *state = NULL;
		Jsonb	   *params;
		MemoryContext mctx = MemoryContextSwitchTo(stopevents_cxt);

		pushJsonbValue(&state, WJB_BEGIN_OBJECT, NULL);
		jsonb_push_int8_key(&state, "datoid", oids.datoid);
		jsonb_push_int8_key(&state, "reloid", oids.reloid);
		jsonb_push_int8_key(&state, "relnode", oids.relnode);
		params = JsonbValueToJsonb(pushJsonbValue(&state, WJB_END_OBJECT, NULL));
		MemoryContextSwitchTo(mctx);

		STOPEVENT(STOPEVENT_AFTER_TREE_EVICT, params);
	}

	return result ? OWalkPageEvicted : OWalkPageSkipped;
}

/*
 * Examine single page and evict it if possible.
 *
 * Note that here we skip seq buf pages, as we will evict them together with the
 * tree in evict_btree() when we evict the root page.
 */
OWalkPageResult
walk_page(OInMemoryBlkno blkno, bool evict)
{
	OrioleDBPageDesc *page_desc = O_GET_IN_MEMORY_PAGEDESC(blkno);
	OBTreeFindPageContext context;
	BTreeDescr *desc;
	Page		p = O_GET_IN_MEMORY_PAGE(blkno),
				parent_page;
	ORelOids	oids;
	BTreeNonLeafTuphdr *int_hdr;
	uint32		checkpoint_number;
	bool		copy_blkno,
				merge_tried = false;
	OFindPageResult findResult;
	int			ionum;
	char		img[ORIOLEDB_BLCKSZ];
	bool		is_root;
	WalkPageCheckResult checkResult;

	p = O_GET_IN_MEMORY_PAGE(blkno);
retry:

	desc = walk_page_prelock_check(blkno, evict, page_desc, p, &oids);
	if (!desc)
		return OWalkPageSkipped;

	if (!try_lock_page(blkno))
		return OWalkPageSkipped;

	checkResult = walk_page_check_locked(blkno, evict, page_desc, p,
										 oids, img, &ionum);
	if (checkResult == WalkPageCheckWaitIO)
	{
		wait_for_io_completion(ionum);
		CHECK_FOR_INTERRUPTS();
		goto retry;
	}
	if (checkResult == WalkPageCheckFailed)
		return OWalkPageSkipped;

	/*
	 * The write below reaches the seq bufs through desc->nextChkp[] and
	 * desc->tmpBuf[], which live in the tree's meta page -- so before using
	 * them, ask whether that page is still this tree's.  This walk arrived
	 * from the clock sweep with a descriptor cached in this process, and
	 * nothing kept the tree loaded in the meantime: the meta page may have
	 * gone back to the pool and been handed to another tree, whose data then
	 * reads as a seq buf, including a "spinlock" word that is really a block
	 * number and never becomes free.  That is issue #1113.
	 *
	 * The answer holds for the rest of the walk because the page is locked: a
	 * concurrent eviction of the tree would have to take the same page --
	 * this one if it is the root, or a parent downlink that stays in memory
	 * while this page is -- and the in-flight IO the write leaves behind
	 * keeps it out just as well.
	 */
	if (unlikely(!BTREE_META_PAGE_IS_OURS(desc)))
	{
		unlock_page(blkno);
		ereport(LOG,
				(errmsg("OrioleDB skipped writing page %u of tree (%u, %u, %u): its meta page %u belongs to another tree now",
						blkno, desc->oids.datoid, desc->oids.reloid,
						desc->oids.relnode,
						desc->rootInfo.metaPageBlkno)));
		forget_stale_tree_incarnation(desc);
		return OWalkPageSkipped;
	}

	/* Try to merge sparse page instead of eviction */
	if (!merge_tried && is_page_too_sparse(desc, p))
	{
		bool		result;

		result = btree_try_merge_and_unlock(desc, blkno, true, false);

		/* Merge shouldn't leave us with locked pages. */
		Assert(!have_locked_pages());

		if (result)
		{
			return OWalkPageMerged;
		}
		else
		{
			merge_tried = true;
			goto retry;
		}
	}

	Assert(desc != NULL);
	Assert(ORootPageIsValid(desc) && OMetaPageIsValid(desc));
	is_root = desc->rootInfo.rootPageBlkno == blkno;

	/* If page is rootPageBlkno, we don't need to search parent page. */
	context.desc = desc;
	context.index = 0;
	if (!is_root)
	{
		init_page_find_context(&context, desc, COMMITSEQNO_INPROGRESS, BTREE_PAGE_FIND_MODIFY
							   | BTREE_PAGE_FIND_TRY_LOCK
							   | BTREE_PAGE_FIND_DOWNLINK_LOCATION
							   | BTREE_PAGE_FIND_NO_FIX_SPLIT);
		if (O_PAGE_IS(p, RIGHTMOST))
		{
			findResult = find_page(&context, NULL, BTreeKeyRightmost, PAGE_GET_LEVEL(p) + 1);
		}
		else
		{
			OTuple		hikey;

			BTREE_PAGE_GET_HIKEY(hikey, p);
			findResult = find_page(&context, &hikey, BTreeKeyPageHiKey, PAGE_GET_LEVEL(p) + 1);
		}

		if (findResult != OFindPageResultSuccess)
		{
			Assert(findResult == OFindPageResultFailure);
			unlock_page(blkno);
			Assert(!have_locked_pages());
			return OWalkPageSkipped;
		}

		BTREE_PAGE_FIND_UNSET(&context, TRY_LOCK);
		parent_page = O_GET_IN_MEMORY_PAGE(context.items[context.index].blkno);

		int_hdr = (BTreeNonLeafTuphdr *) BTREE_PAGE_LOCATOR_GET_ITEM(parent_page, &context.items[context.index].locator);

		if (!DOWNLINK_IS_IN_MEMORY(int_hdr->downlink) ||
			DOWNLINK_GET_IN_MEMORY_BLKNO(int_hdr->downlink) != blkno)
		{
			/*
			 * We didn't find downlink pointing to this page.  This could
			 * happened because of concurrent split.  Give up then...
			 */
			unlock_page(blkno);
			unlock_page(context.items[context.index].blkno);
			return OWalkPageSkipped;
		}
	}
	else if (IS_SYS_TREE_OIDS(oids))
	{
		Assert(is_root);
		unlock_page(blkno);
		return OWalkPageSkipped;
	}

	if (!get_checkpoint_number(desc, blkno, &checkpoint_number, &copy_blkno))
	{
		unlock_page(blkno);

		if (!is_root)
		{
			unlock_page(context.items[context.index].blkno);
		}
		return OWalkPageSkipped;
	}

	if (evict && is_root)
		return walk_page_evict_root(desc, blkno, page_desc, p, oids);

	STOPEVENT(STOPEVENT_BEFORE_WRITE_PAGE, NULL);

	write_page(&context, blkno, img, checkpoint_number, evict, copy_blkno);

	STOPEVENT(STOPEVENT_AFTER_WRITE_PAGE, NULL);

	return evict ? OWalkPageEvicted : OWalkPageWritten;
}

/*
 * Recursively write pages in the tree. Stop recursion if we reach maxLevel,
 * when it has non-negative value. To write all pages, set maxLevel to -1.
 */
static bool
write_tree_pages_recursive(UndoLogType undoType,
						   OInMemoryBlkno blkno, uint32 loadId,
						   int maxLevel, bool evict)
{
	Page		p;
	int			level;
	OInMemoryBlkno childPageNumbers[BTREE_PAGE_MAX_CHUNK_ITEMS];
	uint32		childPageChangeCounts[BTREE_PAGE_MAX_CHUNK_ITEMS];
	int			childPagesCount = 0;
	int			i;
	BTreePageItemLocator loc;

	if (!OInMemoryBlknoIsValid(blkno))
		return false;

	lock_page(blkno);
	p = O_GET_IN_MEMORY_PAGE(blkno);

	/*
	 * For local pool pages, the slot may have been reclaimed by a reentrant
	 * eviction triggered while we were processing a sibling downlink
	 * collected earlier.  Treat a NULL slot as a missing page.
	 */
	if (O_PAGE_IS_LOCAL(blkno) && p == NULL)
	{
		unlock_page(blkno);
		return false;
	}
	if (O_PAGE_GET_CHANGE_COUNT(p) != loadId)
	{
		unlock_page(blkno);
		return false;
	}
	level = PAGE_GET_LEVEL(p);

	if (!O_PAGE_IS(p, LEAF))
	{
		BTREE_PAGE_FOREACH_ITEMS(p, &loc)
		{
			BTreeNonLeafTuphdr *tuphdr = (BTreeNonLeafTuphdr *) BTREE_PAGE_LOCATOR_GET_ITEM(p, &loc);

			if (DOWNLINK_IS_IN_MEMORY(tuphdr->downlink))
			{
				childPageNumbers[childPagesCount] = DOWNLINK_GET_IN_MEMORY_BLKNO(tuphdr->downlink);
				childPageChangeCounts[childPagesCount] = DOWNLINK_GET_IN_MEMORY_CHANGECOUNT(tuphdr->downlink);
				childPagesCount++;
			}
		}
	}

	unlock_page(blkno);

	for (i = 0; i < childPagesCount; i++)
		(void) write_tree_pages_recursive(undoType,
										  childPageNumbers[i],
										  childPageChangeCounts[i],
										  maxLevel,
										  evict);

	if (level <= maxLevel || maxLevel == -1)
	{
		while (true)
		{
			reserve_undo_size(GET_PAGE_LEVEL_UNDO_TYPE(undoType),
							  2 * O_MERGE_UNDO_IMAGE_SIZE);
			if (walk_page(blkno, evict) != OWalkPageMerged)
				break;
		}
		release_undo_size(GET_PAGE_LEVEL_UNDO_TYPE(undoType));
	}

	return true;
}

void
write_tree_pages(BTreeDescr *desc, int maxLevel, bool evict)
{
	o_btree_load_shmem(desc);
	if (!write_tree_pages_recursive(desc->undoType,
									desc->rootInfo.rootPageBlkno,
									desc->rootInfo.rootPageChangeCount,
									maxLevel, evict))
	{
		desc->rootInfo.rootPageBlkno = OInvalidInMemoryBlkno;
		desc->rootInfo.metaPageBlkno = OInvalidInMemoryBlkno;
		desc->rootInfo.rootPageChangeCount = 0;
		desc->rootInfo.metaPageChangeCount = 0;
		o_btree_load_shmem(desc);
		(void) write_tree_pages_recursive(desc->undoType,
										  desc->rootInfo.rootPageBlkno,
										  desc->rootInfo.rootPageChangeCount,
										  maxLevel, evict);
	}
}

static void
write_relation_pages(Oid relid, int maxLevel, bool evict)
{
	OTableDescr *descr;
	BTreeDescr *td;
	Relation	rel;
	int			treen;

	orioledb_check_shmem();

	rel = relation_open(relid, AccessShareLock);

	if (!rel)
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("relation oid %u does not exist", relid)));

	descr = relation_get_descr(rel);

	for (treen = 0; treen < descr->nIndices; treen++)
	{
		td = &descr->indices[treen]->desc;
		write_tree_pages(td, maxLevel, evict);
	}
	td = &descr->toast->desc;
	write_tree_pages(td, maxLevel, evict);

	relation_close(rel, AccessShareLock);
}

Datum
orioledb_evict_pages(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	int			maxLevel = PG_GETARG_INT32(1);

	write_relation_pages(relid, maxLevel, true);

	PG_RETURN_VOID();
}

Datum
orioledb_write_pages(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	int			maxLevel = ORIOLEDB_MAX_DEPTH;

	write_relation_pages(relid, maxLevel, false);

	PG_RETURN_VOID();
}

static int
tree_offsets_cmp(const void *a, const void *b)
{
	TreeOffset	val1 = *(TreeOffset *) a;
	TreeOffset	val2 = *(TreeOffset *) b;

	if (val1.key.oids.datoid != val2.key.oids.datoid)
		return (val1.key.oids.datoid < val2.key.oids.datoid) ? -1 : 1;
	else if (val1.key.oids.relnode != val2.key.oids.relnode)
		return (val1.key.oids.relnode < val2.key.oids.relnode) ? -1 : 1;
	else if (val1.chkpNum != val2.chkpNum)
		return (val1.chkpNum < val2.chkpNum) ? -1 : 1;
	else if (val1.segno != val2.segno)
		return (val1.segno < val2.segno) ? -1 : 1;
	else if (val1.fileExtent.off != val2.fileExtent.off)
		return val1.fileExtent.off < val2.fileExtent.off ? -1 : 1;
	else if (val1.fileExtent.len != val2.fileExtent.len)
	{
		/*
		 * an extent with bigger length will be placed first, it helps to
		 * simplify process this case in perform_writeback()
		 */
		return val1.fileExtent.len > val2.fileExtent.len ? -1 : 1;
	}

	return 0;
}

static void
writeback_put_extent(IOWriteBack *writeback, BTreeDescr *desc,
					 uint64 downlink)
{
	TreeOffset	offset;
	off_t		blcksz = 0;
	int			last_segno;
	FileExtent	extent;

	Assert(DOWNLINK_IS_ON_DISK(downlink));
	extent.len = DOWNLINK_GET_DISK_LEN(downlink);
	extent.off = DOWNLINK_GET_DISK_OFF(downlink);

	if (!ORelOidsIsValid(desc->oids) || desc->type == oIndexInvalid)
		return;

	if (orioledb_s3_mode)
	{
		offset.chkpNum = S3_GET_CHKP_NUM(extent.off);
		extent.off &= S3_OFFSET_MASK;
	}
	else
	{
		offset.chkpNum = 0;
	}

	Assert(extent.len > 0);
	Assert(extent.len <= (ORIOLEDB_BLCKSZ / ORIOLEDB_COMP_BLCKSZ));

	offset.key.oids = desc->oids;
	offset.key.oids.spcoid = desc->oids.spcoid;
	offset.compressed = OCompressIsValid(desc->compress);
	blcksz = offset.compressed ? ORIOLEDB_COMP_BLCKSZ : ORIOLEDB_BLCKSZ;
	offset.segno = blcksz * extent.off / ORIOLEDB_SEGMENT_SIZE;
	last_segno = blcksz * (extent.off + extent.len - 1) / ORIOLEDB_SEGMENT_SIZE;

	while (offset.segno <= last_segno)
	{
		if (writeback->extents == NULL)
		{
			writeback->extentsNumber = 0;
			writeback->extentsAllocated = 16;
			writeback->extents = (TreeOffset *) MemoryContextAlloc(TopMemoryContext,
																   sizeof(TreeOffset) * writeback->extentsAllocated);
		}
		else if (writeback->extentsNumber >= writeback->extentsAllocated)
		{
			writeback->extentsAllocated *= 2;
			writeback->extents = (TreeOffset *) repalloc(writeback->extents,
														 sizeof(TreeOffset) * writeback->extentsAllocated);
		}

		offset.fileExtent = extent;
		if (offset.segno != last_segno)
			offset.fileExtent.len = ORIOLEDB_SEGMENT_SIZE / blcksz - extent.off % (ORIOLEDB_SEGMENT_SIZE / blcksz);
		writeback->extents[writeback->extentsNumber] = offset;
		writeback->extentsNumber++;
		offset.segno++;
		extent.off += offset.fileExtent.len;
		extent.len -= offset.fileExtent.len;
	}
}

static void
perform_writeback(IOWriteBack *writeback)
{
	int			i,
				len = 0,
				flushAfter;
	uint64		offset = InvalidFileExtentOff - 1;
	off_t		blcksz = 0;
	ORelOids	oids = {0};
	File		file = -1;
	int			segno = 0;
	int			chkpNum = 0;

	if (use_device && !use_mmap)
	{
		writeback->extentsNumber = 0;
		return;
	}

	flushAfter = IsBGWriter ? bgwriter_flush_after : backend_flush_after;
	flushAfter *= BLCKSZ / ORIOLEDB_BLCKSZ;

	/* PG defaults: flushAfter == 0 turns off writeback */
	if (flushAfter == 0)
	{
		writeback->extentsNumber = 0;
		return;
	}

	if (writeback->extentsNumber < flushAfter)
		return;

	pg_qsort(writeback->extents, writeback->extentsNumber,
			 sizeof(TreeOffset), tree_offsets_cmp);

	for (i = 0; i < writeback->extentsNumber; i++)
	{
		TreeOffset	cur = writeback->extents[i];

		if (oids.datoid != cur.key.oids.datoid ||
			oids.relnode != cur.key.oids.relnode ||
			segno != cur.segno || chkpNum != cur.chkpNum)
		{
			if (use_mmap)
			{
				if (len > 0)
					msync(mmap_data + (off_t) segno * ORIOLEDB_SEGMENT_SIZE + (off_t) offset * blcksz, (off_t) len * blcksz, MS_ASYNC);
			}
			else
			{
				if (len > 0 && file >= 0)
				{
					FileWriteback(file, (off_t) offset * blcksz,
								  (off_t) len * blcksz,
								  WAIT_EVENT_DATA_FILE_FLUSH);
				}
				if (file >= 0)
					FileClose(file);
			}

			blcksz = cur.compressed ? ORIOLEDB_COMP_BLCKSZ : ORIOLEDB_BLCKSZ;
			oids = cur.key.oids;
			segno = cur.segno;
			chkpNum = cur.chkpNum;
			if (!use_mmap)
			{
				char	   *filename;

				/*
				 * DROP DATABASE may remove the parent after this extent was
				 * queued.
				 */
				filename = btree_filename(cur.key, segno, chkpNum);
				file = PathNameOpenFile(filename, O_RDWR | O_CREAT | PG_BINARY);
				if (file < 0 && errno != ENOENT)
					ereport(ERROR,
							(errcode_for_file_access(),
							 errmsg("could not open data file %s: %m", filename)));
				pfree(filename);
				offset = cur.fileExtent.off;
				len = cur.fileExtent.len;
			}
		}
		else
		{
			if (cur.fileExtent.off == offset)
			{
				continue;
			}
			else if (cur.fileExtent.off == offset + len)
			{
				len += cur.fileExtent.len;
			}
			else
			{
				if (use_mmap)
					msync(mmap_data + (off_t) segno * ORIOLEDB_SEGMENT_SIZE + (off_t) offset * blcksz, (off_t) len * blcksz, MS_ASYNC);
				else if (file >= 0)
					FileWriteback(file, (off_t) offset * blcksz,
								  (off_t) len * blcksz,
								  WAIT_EVENT_DATA_FILE_FLUSH);
				offset = cur.fileExtent.off;
				len = cur.fileExtent.len;
			}
		}
	}

	if (len > 0)
	{
		Assert(blcksz != 0);
		if (use_mmap)
			msync(mmap_data + (off_t) segno * ORIOLEDB_SEGMENT_SIZE + (off_t) offset * blcksz, (off_t) len * blcksz, MS_ASYNC);
		else if (file >= 0)
			FileWriteback(file, (off_t) offset * blcksz,
						  (off_t) len * blcksz,
						  WAIT_EVENT_DATA_FILE_FLUSH);
	}

	if (!use_mmap && file >= 0)
		FileClose(file);

	writeback->extentsNumber = 0;
}

typedef void (*RelnodeFileCallback) (const char *filename, uint32 segno,
									 char *ext, void *arg);

/*
 * Iterate all the files belonging to given (datoid, relnode) pair and call
 * the callback for each filename.
 *
 * Guarantees that at first we process the first data file.
 */
static bool
iterate_relnode_files(OIndexKey key, RelnodeFileCallback callback, void *arg)
{
	struct dirent *file;
	DIR		   *dir;
	char	   *filename;
	bool		first_file_deleted = false;
	char	   *db_prefix;

	o_get_prefixes_for_tablespace(key.oids.datoid, key.oids.spcoid,
								  NULL, &db_prefix);

	dir = opendir(db_prefix);

	if (dir == NULL)
		return false;

	while (errno = 0, (file = readdir(dir)) != NULL)
	{
		uint32		file_relnode,
					file_chkp = 0,
					file_segno = 0;
		char		file_ext[5];
		char	   *file_ext_p = NULL;

		if ((sscanf(file->d_name, "%10u-%10u.%4s",
					&file_relnode, &file_chkp, file_ext) == 3 &&
			 (!strcmp(file_ext, "tmp") || !strcmp(file_ext, "map") ||
			  !strcmp(file_ext, "evt")) &&
			 (file_ext_p = file_ext)) ||
			sscanf(file->d_name, "%10u.%10u", &file_relnode, &file_segno) == 2 ||
			sscanf(file->d_name, "%10u", &file_relnode) == 1)
		{
			if (key.oids.relnode == file_relnode)
			{
				if (!orioledb_s3_mode && !first_file_deleted)
				{
					filename = psprintf("%s/%u", db_prefix, key.oids.relnode);

					/*
					 * The first-file callback exists for callers that care
					 * about ordering the base file relative to its segments
					 * (e.g. durable unlink, precommit fsync).  Skip it when
					 * the base file is absent: after a crash, a secondary
					 * file like "<relnode>.1" or "<relnode>-<chkp>.map" can
					 * exist on disk while the base file was never durably
					 * created, and fsync/unlink of a missing path would
					 * ereport ERROR (PANIC during startup recovery).
					 */
					if (access(filename, F_OK) == 0)
						callback(filename, 0, NULL, arg);
					pfree(filename);
					first_file_deleted = true;
				}

				if (file_segno != 0 || file_ext_p != NULL)
				{
					filename = psprintf("%s/%s", db_prefix, file->d_name);
					callback(filename, file_segno, file_ext_p, arg);
					pfree(filename);
				}
			}
		}
	}

	closedir(dir);
	pfree(db_prefix);
	return true;
}

static void
unlink_callback(const char *filename, uint32 segno, char *ext, void *arg)
{
	/*
	 * Recovery determines relation data presence by presence of the first
	 * data file.  So, we durably delete the first data file to avoid
	 * situation when partially deleted file data is visible.
	 */
	bool		fsync = *(bool *) arg;

	if (segno == 0 && ext == NULL && fsync)
		durable_unlink(filename, ERROR);
	else
		unlink(filename);
}

bool
cleanup_btree_files(OIndexKey key, bool fsync)
{
	return iterate_relnode_files(key, unlink_callback, (void *) &fsync);
}

static void
fsync_callback(const char *filename, uint32 segno, char *ext, void *arg)
{
	File		file;

	if (ext != NULL && strcmp(ext, "tmp") == 0)
		return;

	/*
	 * A secondary file (a segment, or a "-<chkp>.map"/".evt" checkpoint
	 * sidecar) that readdir listed can be unlinked concurrently before we
	 * fsync it -- the checkpointer's superseded-map cleanup unlinks the old
	 * map once a newer one is durable.  Open it ourselves and return quietly
	 * if it has already vanished (ENOENT): a pre-check with access() would
	 * only narrow the race (the file can still go between the check and the
	 * open), whereas tolerating ENOENT on the open closes it.  Skipping a
	 * vanished sidecar is safe -- the current map is durable and the
	 * transaction's data durability rests on the base and segment files,
	 * which are not removed concurrently.  A genuine I/O error on a present
	 * file still ERRORs (a PANIC at the PreCommit undo callback).  Open it
	 * O_RDWR, not O_RDONLY: pg_fsync() forbids fsyncing a read-only
	 * descriptor.
	 */
	file = PathNameOpenFile(filename, O_RDWR | PG_BINARY);
	if (file < 0)
	{
		if (errno == ENOENT)
			return;
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not open file %s: %m", filename)));
	}

	if (FileSync(file, WAIT_EVENT_DATA_FILE_SYNC) != 0)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not fsync file %s: %m", filename)));

	FileClose(file);
}

bool
fsync_btree_files(OIndexKey key)
{
	return iterate_relnode_files(key, fsync_callback, NULL);
}

void
try_to_punch_holes(BTreeDescr *desc)
{
	BTreeMetaPage *metaPage;
	File		file;
	uint64		file_size;
	char	   *filename,
				buf[ORIOLEDB_BLCKSZ];
	uint64		len = 0,
				i,
				buf_len;
	uint32		chkp_num;
	LWLock	   *metaLock;
	LWLock	   *punchHolesLock;

	Assert(orioledb_use_sparse_files);
	Assert(!OCompressIsValid(desc->compress));

	/*
	 * Two of this page's own LWLocks are taken below, and its
	 * punchHolesChkpNum is advanced, so the page must stay this tree's
	 * throughout -- see add_free_extents_from_tmp().
	 */
	o_btree_load_shmem_pinned(desc);
	metaPage = BTREE_GET_META(desc);
	metaLock = &metaPage->metaLock;
	punchHolesLock = &metaPage->punchHolesLock;

	chkp_num = metaPage->punchHolesChkpNum + 1;
	while (can_use_checkpoint_extents(desc, chkp_num))
	{
		SeqBufTag	tag;
		bool		removeFile = false;

		LWLockAcquire(punchHolesLock, LW_EXCLUSIVE);

		if (chkp_num == metaPage->punchHolesChkpNum + 1)
		{
			if (chkp_num < metaPage->freeBuf.tag.num)
				removeFile = true;
		}
		else
		{
			chkp_num = metaPage->punchHolesChkpNum + 1;
			/* Try for next checkpoint number */
			LWLockRelease(punchHolesLock);
			continue;
		}

		tag.key.oids = desc->oids;
		tag.key.oids.spcoid = desc->oids.spcoid;
		tag.type = 't';
		tag.num = chkp_num;
		if (!seq_buf_file_exist(&tag))
		{
			/* table may be deleted or *.tmp file not created */
			LWLockAcquire(metaLock, LW_EXCLUSIVE);
			Assert(chkp_num == metaPage->punchHolesChkpNum + 1);
			metaPage->punchHolesChkpNum = chkp_num;
			LWLockRelease(metaLock);
			LWLockRelease(punchHolesLock);
			chkp_num++;
			continue;
		}

		/* free extents from *.tmp file */
		filename = get_seq_buf_filename(&tag);
		file = PathNameOpenFile(filename, O_RDONLY | PG_BINARY);
		if (file < 0)
			ereport(FATAL, (errcode_for_file_access(),
							errmsg("could not open file %s: %m", filename)));
		file_size = FileSize(file);

		/*
		 * Each -N.tmp file is a self-contained list of freed block offsets
		 * and must be read from its own offset 0.  Reset the read cursor /
		 * byte counter for every file: when a single try_to_punch_holes()
		 * call drains more than one checkpoint's tmp file (several
		 * checkpoints accumulated undrained files), a stale len would seek
		 * past the next file's EOF and trip the file_size != len check below.
		 * (add_free_extents_from_tmp() declares len inside its loop for the
		 * same reason.)
		 */
		len = 0;

		while (true)
		{
			BlockNumber *cur_off;

			buf_len = OFileRead(file, buf, ORIOLEDB_BLCKSZ, len, WAIT_EVENT_DATA_FILE_READ);
			if (buf_len <= 0)
				break;

			cur_off = (BlockNumber *) buf;
			for (i = 0; i < buf_len; i += sizeof(BlockNumber))
			{
				btree_smgr_punch_hole(desc, chkp_num,
									  (off_t) (*cur_off) * (off_t) ORIOLEDB_BLCKSZ,
									  ORIOLEDB_BLCKSZ);
				cur_off++;
			}
			len += buf_len;
		}
		if (file_size != len)
			ereport(FATAL, (errcode_for_file_access(),
							errmsg("could not read data from checkpoint tmp file: %s " UINT64_FORMAT " " UINT64_FORMAT ": %m",
								   filename, len, file_size)));

		pfree(filename);
		FileClose(file);

		if (removeFile)
			seq_buf_remove_file(&tag);

		LWLockAcquire(metaLock, LW_EXCLUSIVE);
		Assert(chkp_num == metaPage->punchHolesChkpNum + 1);
		metaPage->punchHolesChkpNum = chkp_num;
		LWLockRelease(metaLock);

		LWLockRelease(punchHolesLock);

		/* Try for next checkpoint number */
		chkp_num++;
	}
	btree_unpin_meta_page();
}
