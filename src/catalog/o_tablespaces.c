/*-------------------------------------------------------------------------
 *
 * o_tablespaces.c
 * 		Tablespace data directory routines
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/catalog/o_tablespaces.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "orioledb.h"

#include "btree/undo.h"
#include "catalog/o_tablespaces.h"
#include "tableam/descr.h"

#include "catalog/pg_tablespace_d.h"
#include "common/relpath.h"
#include "nodes/miscnodes.h"
#include "recovery/recovery.h"
#include "storage/fd.h"
#include "utils/syscache.h"

#include <sys/stat.h>
#include <unistd.h>

/* Silent cppcheck */
#ifndef TABLESPACE_VERSION_DIRECTORY
#define TABLESPACE_VERSION_DIRECTORY
#endif

#ifndef PG_TBLSPC_DIR
#define PG_TBLSPC_DIR "pg_tblspc"
#endif

void
o_get_prefixes_for_tablespace(Oid datoid, Oid tablespace,
							  char **prefix, char **db_prefix)
{
	static char pathbuf[MAXPGPATH];

	/*
	 * Treat InvalidOid as the default tablespace.  System trees and trees
	 * whose tablespace has not been set yet use tablespace = 0.
	 */
	if (!OidIsValid(tablespace))
		tablespace = DEFAULTTABLESPACE_OID;

	/*
	 * Like GetRelationPath(), go through the pg_tblspc/<oid> link instead of
	 * resolving it.  Recovery can replay changes to a tablespace that is
	 * already gone: a standby restarted after it had replayed DROP TABLESPACE
	 * starts from a restartpoint before it.  The callers take missing files
	 * for removed ones.
	 */
	if (tablespace == DEFAULTTABLESPACE_OID ||
		tablespace == GLOBALTABLESPACE_OID)
		snprintf(pathbuf, sizeof(pathbuf), "%s", ORIOLEDB_DATA_DIR);
	else
		snprintf(pathbuf, sizeof(pathbuf),
				 PG_TBLSPC_DIR "/%u/" TABLESPACE_VERSION_DIRECTORY "/%s",
				 tablespace, ORIOLEDB_DATA_DIR);
	if (prefix)
		*prefix = pathbuf;
	if (db_prefix)
		*db_prefix = psprintf("%s/%u", pathbuf, datoid);
}

void
o_tablespaces_foreach_prefix(OTablespacesPrefixCallback callback, void *arg,
							 int elevel)
{
	DIR		   *dir;
	char		path[MAXPGPATH];
	char		targetpath[MAXPGPATH];
	struct dirent *file;
	struct stat st;
	int			rllen;
	int			saved_errno;
	Oid			tablespace;

	path[0] = '\0';
	strlcat(path, ORIOLEDB_DATA_DIR, MAXPGPATH);
	callback(DEFAULTTABLESPACE_OID, path, arg);

	dir = AllocateDir(PG_TBLSPC_DIR);
	if (dir == NULL)
	{
		ereport(elevel,
				(errcode_for_file_access(),
				 errmsg("could not open directory \"%s\": %m",
						PG_TBLSPC_DIR)));
		return;
	}

	while (errno = 0, (file = readdir(dir)) != NULL)
	{
		ErrorSaveContext escontext = {T_ErrorSaveContext};
		int64		val;

		if (strcmp(file->d_name, ".") == 0 ||
			strcmp(file->d_name, "..") == 0)
			continue;

		/*
		 * pg_tblspc entries are expected to be named after tablespace OIDs.
		 * Skip anything that isn't a valid OID rather than erroring out.
		 */
		val = pg_strtoint64_safe(file->d_name, (Node *) &escontext);
		if (SOFT_ERROR_OCCURRED(&escontext) ||
			val <= 0 || val > PG_UINT32_MAX)
			continue;
		tablespace = (Oid) val;
		Assert(OidIsValid(tablespace));

		path[0] = '\0';
		pg_snprintf(path, MAXPGPATH,
					PG_TBLSPC_DIR "/%s/" TABLESPACE_VERSION_DIRECTORY,
					file->d_name);
		if (lstat(path, &st) < 0)
		{
			/*
			 * A pg_tblspc entry without its version directory contains
			 * nothing of ours, so skip it.
			 */
			if (errno == ENOENT)
				continue;

			ereport(elevel,
					(errcode_for_file_access(),
					 errmsg("could not stat file \"%s\": %m", path)));
			continue;
		}

		if (!S_ISLNK(st.st_mode))
		{
			strlcat(path, "/" ORIOLEDB_DATA_DIR, MAXPGPATH);
		}
		else
		{
			rllen = readlink(path, targetpath, sizeof(targetpath));
			if (rllen < 0)
			{
				ereport(elevel,
						(errcode_for_file_access(),
						 errmsg("could not read symbolic link \"%s\": %m",
								path)));
				continue;
			}
			if (rllen >= (int) sizeof(targetpath))
			{
				ereport(elevel,
						(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
						 errmsg("symbolic link \"%s\" target is too long",
								path)));
				continue;
			}
			targetpath[rllen] = '\0';

			path[0] = '\0';
			pg_snprintf(path, MAXPGPATH,
						"%s/" ORIOLEDB_DATA_DIR,
						targetpath);
		}
		callback(tablespace, path, arg);
	}
	saved_errno = errno;
	FreeDir(dir);
	if (saved_errno != 0)
	{
		errno = saved_errno;
		ereport(elevel,
				(errcode_for_file_access(),
				 errmsg("could not read directory \"%s\": %m",
						PG_TBLSPC_DIR)));
	}
}

bool
o_tablespace_foreach_database(Oid tablespace, const char *prefix,
							  OTablespaceDatabaseCallback callback,
							  void *arg, int elevel)
{
	DIR		   *dir;
	struct dirent *file;
	int			saved_errno;

	dir = AllocateDir(prefix);
	if (dir == NULL)
		return false;

	while (errno = 0, (file = readdir(dir)) != NULL)
	{
		Oid			datoid;
		char	   *db_path;

		if (sscanf(file->d_name, "%u", &datoid) != 1)
			continue;

		db_path = psprintf("%s/%u", prefix, datoid);
		callback(tablespace, datoid, db_path, arg);
		pfree(db_path);
	}

	saved_errno = errno;
	FreeDir(dir);
	if (saved_errno != 0)
	{
		errno = saved_errno;
		ereport(elevel,
				(errcode_for_file_access(),
				 errmsg("could not read directory \"%s\": %m", prefix)));
	}

	return true;
}
