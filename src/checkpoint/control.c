/*-------------------------------------------------------------------------
 *
 * control.c
 *		Routines to work with control file.
 *
 * Copyright (c) 2024-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/checkpoint/control.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include <unistd.h>

#include "orioledb.h"

#include "btree/io.h"
#include "checkpoint/control.h"

#include "access/xlog.h"
#include "storage/fd.h"
#include "utils/wait_event.h"

/*
 * Read checkpoint control file data from the disk.
 *
 * Returns false if the control file doesn't exist.
 */
bool
get_checkpoint_control_data(CheckpointControl *control)
{
	int			controlFile;
	Size		readBytes;

	controlFile = BasicOpenFile(CONTROL_FILENAME, O_RDONLY | PG_BINARY);
	if (controlFile < 0)
	{
		/*
		 * If we couldn't find the control file the we consider this case as
		 * if there wasn't any checkpoint before.
		 */
		if (errno == ENOENT)
			return false;

		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not open file \"%s\": %m",
						CONTROL_FILENAME)));
	}

	readBytes = read(controlFile, (Pointer) control, sizeof(CheckpointControl));

	/*
	 * Handle special case when the control file is empty.  We consider this
	 * case as if there wasn't created the control file and checkpoint never
	 * finished successfully.
	 */
	if (readBytes == 0)
		return false;
	else if (readBytes != sizeof(CheckpointControl))
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not read data from control file \"%s\": %m",
						CONTROL_FILENAME)));

	close(controlFile);

	check_checkpoint_control(control);

	return true;
}

/*
 * Check checkpoint control data
 *   - Check control version
 *   - Check CRC
 *   - Check control parameters
 */
void
check_checkpoint_control(CheckpointControl *control)
{
	pg_crc32c	crc;

	/*
	 * Check the version before the CRC: a version bump can move
	 * offsetof(CheckpointControl, crc), which would otherwise fail as a
	 * misleading "Wrong CRC" rather than a version mismatch.
	 */
	if (control->controlFileVersion != ORIOLEDB_CHECKPOINT_CONTROL_VERSION)
	{
		/*
		 * Now we have only one control version. When we bump
		 * ORIOLEDB_CHECKPOINT_CONTROL_VERSION this is the place to write
		 * routine for on-the-fly conversion of data read from control file to
		 * CheckpointControl contents.
		 */
		ereport(FATAL,
				(errmsg("checkpoint files are incompatible with server"),
				 errdetail("OrioleDB checkpoint control file was initialized with version %d,"
						   " but the currently required version is %d.",
						   control->controlFileVersion, ORIOLEDB_CHECKPOINT_CONTROL_VERSION)));
	}

	INIT_CRC32C(crc);
	COMP_CRC32C(crc, control, offsetof(CheckpointControl, crc));
	FIN_CRC32C(crc);

	if (crc != control->crc)
		elog(ERROR, "Wrong CRC in control file");

	if (UNPACK_BINARY_VERSION(control->binaryVersion) != ORIOLEDB_BINARY_VERSION)
		ereport(FATAL,
				(errmsg("database files are incompatible with server"),
				 errdetail("OrioleDB was initialized with binary version %d,"
						   " but the extension is compiled with binary version %d.",
						   UNPACK_BINARY_VERSION(control->binaryVersion),
						   ORIOLEDB_BINARY_VERSION),
				 errhint("It looks like you need to initdb.")));

	if (control->s3Mode != orioledb_s3_mode)
		ereport(FATAL,
				(errmsg("database files are incompatible with server"),
				 errdetail("OrioleDB was initialized with S3 mode %s,"
						   " but the extension is configured with S3 mode %s.",
						   control->s3Mode ? "on" : "off",
						   orioledb_s3_mode ? "on" : "off")));
}

/*
 * Write checkpoint control file to the disk (and sync).
 */
void
write_checkpoint_control(CheckpointControl *control)
{
	File		controlFile;
	char		buffer[CHECKPOINT_CONTROL_FILE_SIZE];

	/* Stamp the writing server's PG version (see CheckpointControl). */
	control->pgVersion = PG_VERSION_NUM;

	INIT_CRC32C(control->crc);
	COMP_CRC32C(control->crc, control, offsetof(CheckpointControl, crc));
	FIN_CRC32C(control->crc);

	memset(buffer, 0, CHECKPOINT_CONTROL_FILE_SIZE);
	memcpy(buffer, control, sizeof(CheckpointControl));

	controlFile = PathNameOpenFile(CONTROL_FILENAME, O_RDWR | O_CREAT | PG_BINARY);
	if (controlFile < 0)
		ereport(FATAL, (errcode_for_file_access(),
						errmsg("could not open checkpoint control file %s: %m", CONTROL_FILENAME)));

	if (OFileWrite(controlFile, buffer, CHECKPOINT_CONTROL_FILE_SIZE, 0,
				   WAIT_EVENT_SLRU_WRITE) != CHECKPOINT_CONTROL_FILE_SIZE ||
		FileSync(controlFile, WAIT_EVENT_SLRU_SYNC) != 0)
		ereport(FATAL, (errcode_for_file_access(),
						errmsg("could not write checkpoint control to file %s: %m", CONTROL_FILENAME)));

	FileClose(controlFile);
}

/*
 * Write a control file image to the given path and sync it.
 */
static void
write_control_image(const char *path, const CheckpointControl *control)
{
	char		buffer[CHECKPOINT_CONTROL_FILE_SIZE];
	int			fd;

	memset(buffer, 0, CHECKPOINT_CONTROL_FILE_SIZE);
	memcpy(buffer, control, sizeof(CheckpointControl));

	fd = BasicOpenFile(path, O_RDWR | O_CREAT | PG_BINARY);
	if (fd < 0)
		ereport(FATAL, (errcode_for_file_access(),
						errmsg("could not open file \"%s\": %m", path)));
	if (pg_pwrite(fd, buffer, CHECKPOINT_CONTROL_FILE_SIZE, 0) != CHECKPOINT_CONTROL_FILE_SIZE ||
		pg_fsync(fd) != 0)
		ereport(FATAL, (errcode_for_file_access(),
						errmsg("could not write file \"%s\": %m", path)));
	close(fd);
}

/*
 * Read a copy of the control file.  Returns false unless it is a valid image
 * of the checkpoint the file is named after.
 */
static bool
read_control_copy(const char *path, uint32 chkp_num,
				  CheckpointControl *control)
{
	pg_crc32c	crc;
	int			fd;
	int			nbytes;

	fd = BasicOpenFile(path, O_RDONLY | PG_BINARY);
	if (fd < 0)
		return false;
	nbytes = read(fd, (Pointer) control, sizeof(CheckpointControl));
	close(fd);

	if (nbytes != sizeof(CheckpointControl) ||
		control->controlFileVersion != ORIOLEDB_CHECKPOINT_CONTROL_VERSION ||
		control->lastCheckpointNumber != chkp_num)
		return false;

	INIT_CRC32C(crc);
	COMP_CRC32C(crc, control, offsetof(CheckpointControl, crc));
	FIN_CRC32C(crc);

	return crc == control->crc;
}

/*
 * Keep a copy of the control file under the name of its checkpoint.  A base
 * backup taken across later checkpoints starts from such a copy, see
 * start_from_backup_checkpoint().
 */
void
write_checkpoint_control_copy(const CheckpointControl *control)
{
	CheckpointControl copy = *control;
	char		path[MAXPGPATH];

	INIT_CRC32C(copy.crc);
	COMP_CRC32C(copy.crc, &copy, offsetof(CheckpointControl, crc));
	FIN_CRC32C(copy.crc);

	/* A backup must not get a half-written copy */
	write_control_image(CONTROL_COPY_TMP_FILENAME, &copy);
	snprintf(path, sizeof(path), CONTROL_COPY_FILENAME_FORMAT,
			 copy.lastCheckpointNumber);
	durable_rename(CONTROL_COPY_TMP_FILENAME, path, FATAL);
}

/*
 * Remove the copies of the control file made by the checkpoints before the
 * given one, but for the "keep" one.
 */
static void
unlink_control_copies(uint32 below, uint32 keep)
{
	DIR		   *dir;
	struct dirent *file;
	bool		removed = false;

	dir = AllocateDir(ORIOLEDB_DATA_DIR);
	while ((file = ReadDir(dir, ORIOLEDB_DATA_DIR)) != NULL)
	{
		uint32		chkp_num;
		char		c;
		char		path[MAXPGPATH];

		if (sscanf(file->d_name, "control.%u%c", &chkp_num, &c) != 1 ||
			chkp_num >= below || chkp_num == keep)
			continue;

		snprintf(path, sizeof(path), ORIOLEDB_DATA_DIR "/%s", file->d_name);
		if (unlink(path) < 0 && errno != ENOENT)
			ereport(FATAL, (errcode_for_file_access(),
							errmsg("could not remove file \"%s\": %m", path)));
		removed = true;
	}
	FreeDir(dir);

	if (removed)
		fsync_fname_ext(ORIOLEDB_DATA_DIR, true, false, FATAL);
}

void
remove_checkpoint_control_copies(uint32 below)
{
	unlink_control_copies(below, PG_UINT32_MAX);
}

/*
 * At startup the only checkpoint to have a copy is the one we start from:
 * no base backup has survived the restart, and one taken later may need the
 * copy before the next checkpoint makes it.
 */
void
reset_checkpoint_control_copies(const CheckpointControl *control)
{
	char		path[MAXPGPATH];

	unlink_control_copies(PG_UINT32_MAX, control->lastCheckpointNumber);

	snprintf(path, sizeof(path), CONTROL_COPY_FILENAME_FORMAT,
			 control->lastCheckpointNumber);
	if (access(path, F_OK) != 0)
		write_checkpoint_control_copy(control);
}

/*
 * Get the start location of the base backup this data directory was restored
 * from.  Returns false if it is not a base backup about to start.
 */
static bool
read_backup_start_location(XLogRecPtr *redo)
{
	FILE	   *lfp;
	char		line[MAXPGPATH];
	bool		have_start = false;
	bool		streamed = false;

	lfp = AllocateFile(BACKUP_LABEL_FILE, "r");
	if (lfp == NULL)
	{
		if (errno != ENOENT)
			ereport(FATAL, (errcode_for_file_access(),
							errmsg("could not read file \"%s\": %m",
								   BACKUP_LABEL_FILE)));
		return false;
	}

	while (fgets(line, sizeof(line), lfp) != NULL)
	{
		uint32		hi,
					lo;

		if (sscanf(line, "START WAL LOCATION: %X/%X", &hi, &lo) == 2)
		{
			*redo = ((uint64) hi << 32) | lo;
			have_start = true;
		}
		else if (strncmp(line, "BACKUP METHOD: streamed", 23) == 0)
			streamed = true;
	}
	FreeFile(lfp);

	/* pg_rewind writes a backup label as well, but it pins nothing */
	return have_start && streamed;
}

/*
 * A base backup holds files copied at different moments, so its control file
 * may belong to a checkpoint that completed after some of the data files were
 * copied.  The checkpoints whole in the backup are those that were complete
 * when it started; the source keeps them so, see checkpoint_hold_for_backup().
 * So when starting from a base backup, replace the control file with the copy
 * made by the oldest checkpoint the WAL of the backup can be replayed onto.
 *
 * Every copy in the backup that is older than the checkpoint current at the
 * backup start was kept for another backup, and so is whole too.  The copy of
 * that current checkpoint is always there, which makes the oldest one a safe
 * choice.
 */
void
start_from_backup_checkpoint(void)
{
	XLogRecPtr	redo;
	DIR		   *dir;
	struct dirent *file;
	CheckpointControl best = {0};
	bool		found = false;

	if (!read_backup_start_location(&redo))
		return;

	dir = AllocateDir(ORIOLEDB_DATA_DIR);
	if (dir == NULL)
		return;
	while ((file = ReadDir(dir, ORIOLEDB_DATA_DIR)) != NULL)
	{
		uint32		chkp_num;
		char		c;
		char		path[MAXPGPATH];
		CheckpointControl control;

		if (sscanf(file->d_name, "control.%u%c", &chkp_num, &c) != 1)
			continue;

		snprintf(path, sizeof(path), ORIOLEDB_DATA_DIR "/%s", file->d_name);
		if (!read_control_copy(path, chkp_num, &control))
			continue;

		/* PostgreSQL replays from "redo", so we can't start after it */
		if (control.sysTreesStartPtr < redo)
			continue;

		if (!found || control.lastCheckpointNumber < best.lastCheckpointNumber)
		{
			best = control;
			found = true;
		}
	}
	FreeDir(dir);

	if (!found)
	{
		/* A backup of a server that makes no copies: nothing to choose from */
		return;
	}

	ereport(LOG,
			(errmsg("orioledb starts the base backup from checkpoint %u",
					best.lastCheckpointNumber),
			 errdetail("Backup start location is %X/%X, checkpoint replay starts at %X/%X.",
					   LSN_FORMAT_ARGS(redo),
					   LSN_FORMAT_ARGS(best.sysTreesStartPtr))));

	write_control_image(CONTROL_FILENAME, &best);
}

#define ORIOLEDB_VERSION_TMP_FILENAME	ORIOLEDB_VERSION_FILENAME ".tmp"

void
write_orioledb_version_file(void)
{
	FILE	   *f;

	f = AllocateFile(ORIOLEDB_VERSION_TMP_FILENAME, "w");
	if (f == NULL)
	{
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("could not open file \"%s\" for writing: %m",
						ORIOLEDB_VERSION_TMP_FILENAME)));
		return;
	}

	fprintf(f, "%s\n", ORIOLEDB_VERSION);

	if (fflush(f) || fsync(fileno(f)))
	{
		FreeFile(f);
		ereport(WARNING,
				(errcode_for_file_access(),
				 errmsg("could not flush file \"%s\": %m",
						ORIOLEDB_VERSION_TMP_FILENAME)));
		return;
	}
	FreeFile(f);

	durable_rename(ORIOLEDB_VERSION_TMP_FILENAME,
				   ORIOLEDB_VERSION_FILENAME, WARNING);
}
