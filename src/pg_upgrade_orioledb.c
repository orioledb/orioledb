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
#include <limits.h>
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
 * Tell pg_upgrade which old cluster directories _PG_upgrade_transfer()
 * transfers, so that it doesn't warn about them.
 */
static void
claim_orioledb_dirs(void)
{
	char		path[MAXPGPATH];

	snprintf(path, sizeof(path), "%s/%s", old_cluster.pgdata, ORIOLEDB_DATA_DIR);
	claim_old_cluster_path(path);
	snprintf(path, sizeof(path), "%s/%s", old_cluster.pgdata, ORIOLEDB_UNDO_DIR);
	claim_old_cluster_path(path);
	for (int i = 0; i < os_info.num_old_tablespaces; i++)
	{
		snprintf(path, sizeof(path), "%s%s/%s", os_info.old_tablespaces[i],
				 old_cluster.tablespace_suffix, ORIOLEDB_DATA_DIR);
		claim_old_cluster_path(path);
	}
}

/*
 * Check that the old cluster's OrioleDB files can be used by the new server.
 * Mirrors get_checkpoint_control_data() and check_checkpoint_control().
 */
void
_PG_upgrade_check(void)
{
	char		path[MAXPGPATH];
	CheckpointControl control;
	pg_crc32c	crc;
	int			fd;
	int			nread;

	claim_orioledb_dirs();

	snprintf(path, sizeof(path), "%s/%s", old_cluster.pgdata, CONTROL_FILENAME);
	fd = open(path, O_RDONLY | PG_BINARY, 0);
	if (fd < 0)
		pg_fatal("could not open OrioleDB control file \"%s\": %m", path);
	nread = read(fd, &control, sizeof(control));
	if (nread < 0)
		pg_fatal("could not read OrioleDB control file \"%s\": %m", path);
	close(fd);

	/* Like get_checkpoint_control_data(): no checkpoint has finished yet */
	if (nread == 0)
		return;
	if (nread != sizeof(control))
		pg_fatal("could not read OrioleDB control file \"%s\": read %d of %zu bytes",
				 path, nread, sizeof(control));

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

	/*
	 * Only crash recovery checks this in the server, and the new cluster
	 * starts without it.
	 */
	if (UNPACK_CHECKPOINT_VERSION(control.binaryVersion) > ORIOLEDB_CHECKPOINT_VERSION)
		pg_fatal("OrioleDB files of the old cluster have checkpoint version %u, but the new server supports checkpoint version %d at most",
				 UNPACK_CHECKPOINT_VERSION(control.binaryVersion),
				 ORIOLEDB_CHECKPOINT_VERSION);

	/* In S3 mode the data lives in the bucket, not in the local files */
	if (control.s3Mode)
		pg_fatal("upgrading an OrioleDB cluster in S3 mode is not supported");

	/* Likewise for the data in orioledb.device_filename */
	if (control.mmapDataLength != 0)
		pg_fatal("upgrading an OrioleDB cluster that uses orioledb.device_filename is not supported");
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

/* Remove files the new server created while pg_upgrade restored the schema. */
static void
remove_transfer_destination(const char *new_dir)
{
	struct stat st;

	if (lstat(new_dir, &st) != 0)
	{
		if (errno == ENOENT)
			return;
		pg_fatal("could not stat directory \"%s\": %m", new_dir);
	}
	if (!S_ISDIR(st.st_mode))
		pg_fatal("\"%s\" is not a directory", new_dir);
	if (!rmtree(new_dir, true))
		pg_fatal("could not remove directory \"%s\"", new_dir);
}

/*
 * Replace new_dir with the contents of old_dir.  If an optional old_dir is
 * missing, discard the destination files anyway.  old_dir may be a symlink
 * to a directory elsewhere.
 */
static void
transfer_location(const char *old_dir, const char *new_dir, bool required)
{
	struct stat st;
	bool		is_link;

	if (lstat(old_dir, &st) != 0)
	{
		if (errno == ENOENT && !required)
		{
			remove_transfer_destination(new_dir);
			return;
		}
		pg_fatal("could not stat directory \"%s\": %m", old_dir);
	}
	is_link = S_ISLNK(st.st_mode);
	if (is_link && stat(old_dir, &st) != 0)
		pg_fatal("could not stat directory \"%s\": %m", old_dir);
	if (!S_ISDIR(st.st_mode))
		pg_fatal("\"%s\" is not a directory", old_dir);

	pg_log(PG_VERBOSE, "transferring \"%s\" to \"%s\"", old_dir, new_dir);

	remove_transfer_destination(new_dir);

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

	if (is_link && user_opts.transfer_mode == TRANSFER_MODE_LINK)
	{
		/*
		 * Hard links can't cross file systems.  The new cluster takes over
		 * the target, as it takes over the old cluster's linked files.
		 *
		 * Pass a buffer: with the sanitizer runtime loaded by this library,
		 * realpath(path, NULL) resolves to glibc's old version on x86_64,
		 * which fails with EINVAL.
		 */
		char		target[PATH_MAX];

		if (realpath(old_dir, target) == NULL)
			pg_fatal("could not resolve symbolic link \"%s\": %m", old_dir);
		if (symlink(target, new_dir) != 0)
			pg_fatal("could not create symbolic link \"%s\": %m", new_dir);
		if (fsync_parent_path(new_dir) != 0)
			pg_fatal("could not synchronize parent directory of \"%s\": %m",
					 new_dir);
		return;
	}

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
 * after the transfer, which happens here, so rewrite the carried-over index
 * expressions now: the shutdown checkpoint stamps the new major, so the
 * first-use refresh won't happen after pg_upgrade.
 *
 * orioledb_upgrade_refresh() is called through a temporary function because
 * the SQL one exists only since extension version 1.8.  The files are
 * already transferred, so a failing database is reported instead of failing
 * the upgrade; its stale indexes raise an error that names the fix.
 */
void
_PG_upgrade_finish(void)
{
	for (int dbnum = 0; dbnum < new_cluster.dbarr.ndbs; dbnum++)
	{
		const char *dbname = new_cluster.dbarr.dbs[dbnum].db_name;
		PGconn	   *conn = connectToServer(&new_cluster, dbname);
		PGresult   *res;

		/* Use plain SQL so the finish hook works without plpgsql. */
		res = PQexec(conn,
					 "SELECT 1 FROM pg_catalog.pg_extension "
					 "WHERE extname = 'orioledb'");
		if (PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) > 0)
		{
			PQclear(res);
			res = PQexec(conn,
						 "CREATE FUNCTION pg_temp.orioledb_upgrade_refresh() RETURNS void "
						 "AS '$libdir/orioledb', 'orioledb_upgrade_refresh' LANGUAGE C; "
						 "SELECT pg_temp.orioledb_upgrade_refresh()");
		}
		if (PQresultStatus(res) != PGRES_TUPLES_OK)
			pg_log(PG_WARNING,
				   "\nwarning: could not refresh OrioleDB expressions in database \"%s\": %s",
				   dbname, PQerrorMessage(conn));
		PQclear(res);
		PQfinish(conn);
	}
}
