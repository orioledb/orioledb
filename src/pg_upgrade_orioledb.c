/*-------------------------------------------------------------------------
 *
 * pg_upgrade_orioledb.c
 *		pg_upgrade library that upgrades OrioleDB files.
 *
 * Loaded by "pg_upgrade -e pg_upgrade_orioledb".  pg_upgrade preserves
 * database OIDs and relfilenodes, and OrioleDB names its files after them, so
 * the old cluster's orioledb_data and orioledb_undo are valid as-is in the new
 * cluster.  The new cluster's own OrioleDB files, created while pg_upgrade
 * restored the schema, are discarded.
 *
 * Copyright (c) 2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/pg_upgrade_orioledb.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres_fe.h"

#include <dirent.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include "access/xlogdefs.h"
#include "common/file_perm.h"
#include "common/file_utils.h"
#include "port/pg_crc32c.h"

#include "orioledb.h"
#include "checkpoint/control.h"

#include "pg_upgrade_ext.h"

/*
 * Check that the old cluster's OrioleDB files can be used by the new server.
 * Mirrors check_checkpoint_control().
 */
void
_PG_upgrade_check(void)
{
	char		path[MAXPGPATH];
	CheckpointControl control;
	pg_crc32c	crc;
	int			fd;
	int			nread;

	snprintf(path, sizeof(path), "%s/%s", old_cluster.pgdata, CONTROL_FILENAME);
	fd = open(path, O_RDONLY | PG_BINARY, 0);
	if (fd < 0)
		pg_fatal("could not open OrioleDB control file \"%s\": %m", path);
	nread = read(fd, &control, sizeof(control));
	if (nread != sizeof(control))
		pg_fatal("could not read OrioleDB control file \"%s\": read %d of %zu bytes",
				 path, nread, sizeof(control));
	close(fd);

	if (control.controlFileVersion != ORIOLEDB_CHECKPOINT_CONTROL_VERSION)
		pg_fatal("OrioleDB control file of the old cluster has version %u, but the new server requires version %d",
				 control.controlFileVersion,
				 ORIOLEDB_CHECKPOINT_CONTROL_VERSION);

	INIT_CRC32C(crc);
	COMP_CRC32C(crc, &control, offsetof(CheckpointControl, crc));
	FIN_CRC32C(crc);
	if (crc != control.crc)
		pg_fatal("OrioleDB control file \"%s\" has a wrong CRC", path);

	if (UNPACK_BINARY_VERSION(control.binaryVersion) != ORIOLEDB_BINARY_VERSION)
		pg_fatal("OrioleDB files of the old cluster have binary version %u, but the new server requires binary version %d",
				 UNPACK_BINARY_VERSION(control.binaryVersion),
				 ORIOLEDB_BINARY_VERSION);

	/* In S3 mode the data lives in the bucket, not in the local files */
	if (control.s3Mode)
		pg_fatal("upgrading an OrioleDB cluster in S3 mode is not supported");
}

static void
transfer_dir(const char *old_dir, const char *new_dir)
{
	DIR		   *dir;
	struct dirent *de;

	if (mkdir(new_dir, pg_dir_create_mode) != 0)
		pg_fatal("could not create directory \"%s\": %m", new_dir);

	dir = opendir(old_dir);
	if (dir == NULL)
		pg_fatal("could not open directory \"%s\": %m", old_dir);

	while (errno = 0, (de = readdir(dir)) != NULL)
	{
		char		old_path[MAXPGPATH];
		char		new_path[MAXPGPATH];
		struct stat st;

		if (strcmp(de->d_name, ".") == 0 || strcmp(de->d_name, "..") == 0)
			continue;

		snprintf(old_path, sizeof(old_path), "%s/%s", old_dir, de->d_name);
		snprintf(new_path, sizeof(new_path), "%s/%s", new_dir, de->d_name);
		if (lstat(old_path, &st) != 0)
			pg_fatal("could not stat file \"%s\": %m", old_path);

		if (S_ISDIR(st.st_mode))
		{
			transfer_dir(old_path, new_path);
			continue;
		}
		if (!S_ISREG(st.st_mode))
			pg_fatal("unexpected file type of \"%s\"", old_path);

		switch (user_opts.transfer_mode)
		{
			case TRANSFER_MODE_CLONE:
				cloneFile(old_path, new_path, "orioledb", de->d_name);
				break;
			case TRANSFER_MODE_COPY:
				copyFile(old_path, new_path, "orioledb", de->d_name);
				break;
			case TRANSFER_MODE_COPY_FILE_RANGE:
				copyFileByRange(old_path, new_path, "orioledb", de->d_name);
				break;
			case TRANSFER_MODE_LINK:
				linkFile(old_path, new_path, "orioledb", de->d_name);
				break;
#if PG_VERSION_NUM >= 180000
			case TRANSFER_MODE_SWAP:
				/* transfer_location() renames the whole directory */
				pg_fatal("unexpected swap mode");
				break;
#endif
		}
	}
	if (errno != 0)
		pg_fatal("could not read directory \"%s\": %m", old_dir);
	closedir(dir);
}

/*
 * Replace new_dir with the contents of old_dir.  A missing old_dir is fine
 * unless it is required.
 */
static void
transfer_location(const char *old_dir, const char *new_dir, bool required)
{
	struct stat st;

	if (stat(old_dir, &st) != 0)
	{
		if (errno == ENOENT && !required)
			return;
		pg_fatal("could not stat directory \"%s\": %m", old_dir);
	}

	pg_log(PG_VERBOSE, "transferring \"%s\" to \"%s\"", old_dir, new_dir);

	/* Files the new server created while pg_upgrade restored the schema */
	if (!rmtree(new_dir, true) && errno != ENOENT)
		pg_fatal("could not remove directory \"%s\"", new_dir);

#if PG_VERSION_NUM >= 180000
	if (user_opts.transfer_mode == TRANSFER_MODE_SWAP)
	{
		/* pg_upgrade checked that both clusters share a file system */
		if (rename(old_dir, new_dir) != 0)
			pg_fatal("could not rename directory \"%s\" to \"%s\": %m",
					 old_dir, new_dir);
		if (fsync_parent_path(new_dir) != 0 || fsync_parent_path(old_dir) != 0)
			pg_fatal("could not synchronize parent directory of \"%s\": %m",
					 new_dir);
		return;
	}
#endif

	transfer_dir(old_dir, new_dir);
}

/*
 * Runs after pg_upgrade has transferred the relation files and before the new
 * cluster is started.
 */
void
_PG_upgrade_transfer(void)
{
	char		old_dir[MAXPGPATH];
	char		new_dir[MAXPGPATH];

	snprintf(old_dir, sizeof(old_dir), "%s/%s", old_cluster.pgdata, ORIOLEDB_DATA_DIR);
	snprintf(new_dir, sizeof(new_dir), "%s/%s", new_cluster.pgdata, ORIOLEDB_DATA_DIR);
	transfer_location(old_dir, new_dir, true);

	snprintf(old_dir, sizeof(old_dir), "%s/%s", old_cluster.pgdata, ORIOLEDB_UNDO_DIR);
	snprintf(new_dir, sizeof(new_dir), "%s/%s", new_cluster.pgdata, ORIOLEDB_UNDO_DIR);
	transfer_location(old_dir, new_dir, false);

	/* See o_get_prefixes_for_tablespace() */
	for (int i = 0; i < os_info.num_old_tablespaces; i++)
	{
		snprintf(old_dir, sizeof(old_dir), "%s%s/%s", os_info.old_tablespaces[i],
				 old_cluster.tablespace_suffix, ORIOLEDB_DATA_DIR);
		snprintf(new_dir, sizeof(new_dir), "%s%s/%s", os_info.old_tablespaces[i],
				 new_cluster.tablespace_suffix, ORIOLEDB_DATA_DIR);
		transfer_location(old_dir, new_dir, false);
	}
}

/*
 * Runs while the upgraded cluster is up for the last time under pg_upgrade.
 * The new server notices the cross-major upgrade only at its first start
 * after the transfer, which happens inside pg_upgrade, so rewrite the
 * carried-over index expressions now instead of relying on the first use
 * after pg_upgrade.
 */
void
_PG_upgrade_finish(void)
{
	for (int dbnum = 0; dbnum < new_cluster.dbarr.ndbs; dbnum++)
	{
		PGconn	   *conn = connectToServer(&new_cluster,
										   new_cluster.dbarr.dbs[dbnum].db_name);

		PQclear(executeQueryOrDie(conn,
								  "DO $$\n"
								  "DECLARE\n"
								  "	nsp name;\n"
								  "BEGIN\n"
								  "	SELECT n.nspname INTO nsp\n"
								  "	FROM pg_catalog.pg_extension e\n"
								  "	JOIN pg_catalog.pg_namespace n ON n.oid = e.extnamespace\n"
								  "	WHERE e.extname = 'orioledb';\n"
								  "	IF FOUND THEN\n"
								  "		EXECUTE pg_catalog.format('SELECT %%I.orioledb_upgrade_refresh()', nsp);\n"
								  "	END IF;\n"
								  "END\n"
								  "$$"));
		PQfinish(conn);
	}
}
