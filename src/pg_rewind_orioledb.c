#include <unistd.h>

#include "postgres_fe.h"
#include "postgres.h"			/* Still needed for headers below to use Datum */

#include "orioledb.h"

#include "catalog/sys_trees.h"
#include "recovery/wal.h"
#include "recovery/wal_reader.h"
#include "port/pg_crc32c.h"
#include "checkpoint/control.h"

#include "access/transam.h"
#include "access/xlogreader.h"
#include "common/file_perm.h"
#include "common/logging.h"
#include "fe_utils/string_utils.h"
#include "fmgr.h"
#include "libpq-fe.h"
#include "pqexpbuffer.h"
#include "pg_rewind_ext.h"
#include "replication/message.h"

typedef struct OrioledbKey
{
	uint8		tupleFormatFlags;
	uint32		dataLength;
	char		data[FLEXIBLE_ARRAY_MEMBER];
} OrioledbKey;

typedef struct
{
	OIndexType	type;
	Oid			datoid;
	Oid			reloid;
	Oid			relnode;
	Oid			spcoid;
} OrioledbTreeKey;

typedef struct OrioledbTree
{
	OrioledbTreeKey tree_key;
	uint32		nkeys;
	int			allocated;
	OrioledbKey **keys;
} OrioledbTree;

typedef struct OrioledbKeyMap
{
	int			ntrees;
	int			allocated;
	OXid		divXid;

	/*
	 * Smallest OXid carried by a WAL_REC_XID record in the replayed WAL range
	 * (i.e. the source's first transaction after the divergence point).  It
	 * is the lowest xid recovery will ever reference during replay, so it is
	 * a safe -- and tight -- floor for seeding globalXmin /
	 * checkpointRetainXmin after rewind.
	 */
	OXid		minReplayXid;
	OrioledbTree *trees;
	bool		fill_map;
	OrioledbTreeKey tree_key;
} OrioledbKeyMap;

static void orioledb_tree_add(OrioledbTree *tree, OrioledbKey *key);

static char copy_header[11] = "PGCOPY\n\377\r\n\0";

static const char *orioledb_exclude_dir_contents[] =
{
	"orioledb_data",
	"orioledb_undo",
	/* end of  list */
	NULL
};

static OrioledbKeyMap *
create_orioledb_key_map(void)
{
	OrioledbKeyMap *result = palloc0(sizeof(OrioledbKeyMap));

	result->allocated = 8;
	result->ntrees = 0;
	result->divXid = InvalidOXid;
	result->minReplayXid = InvalidOXid;
	result->fill_map = false;
	result->trees = palloc0(sizeof(OrioledbTree) * result->allocated);
	return result;
}

static void
fill_orioledb_tree(OrioledbTree *tree, OrioledbTreeKey tree_key)
{
	tree->tree_key = tree_key;
	tree->allocated = 8;
	tree->nkeys = 0;
	tree->keys = palloc0(sizeof(OrioledbKey *) * tree->allocated);
}

static OrioledbKey *
create_orioledb_key(size_t dataLength, char data[], uint8 tupleFormatFlags)
{
	OrioledbKey *result = palloc0(offsetof(OrioledbKey, data) + dataLength);

	result->tupleFormatFlags = tupleFormatFlags;
	result->dataLength = dataLength;
	memcpy(&result->data, data, dataLength);
	return result;
}

static void
free_orioledb_key_map(OrioledbKeyMap *map)
{
	int			i;

	for (i = 0; i < map->ntrees; i++)
	{
		int			j;
		OrioledbTree *tree = &map->trees[i];

		for (j = 0; j < tree->nkeys; j++)
			pfree(tree->keys[j]);
		pfree(tree->keys);
	}
	pfree(map->trees);
	pfree(map);
}

static int
orioledb_key_cmp(const void *k1, const void *k2)
{
	OrioledbTreeKey *key1 = (OrioledbTreeKey *) k1;
	OrioledbTreeKey *key2 = (OrioledbTreeKey *) k2;

	if (key1->datoid <= SYS_TREES_DATOID && key2->datoid > SYS_TREES_DATOID)
		return -1;

	if (key1->datoid > SYS_TREES_DATOID && key2->datoid <= SYS_TREES_DATOID)
		return 1;

	if (key1->type != key2->type)
		return key1->type < key2->type ? -1 : 1;

	if (key1->datoid != key2->datoid)
		return key1->datoid < key2->datoid ? -1 : 1;

	if (key1->reloid != key2->reloid)
		return key1->reloid < key2->reloid ? -1 : 1;

	if (key1->relnode != key2->relnode)
		return key1->relnode < key2->relnode ? -1 : 1;

	if (key1->spcoid != key2->spcoid)
		return key1->spcoid < key2->spcoid ? -1 : 1;

	return 0;
}

typedef struct
{
	const void *key;
	int			(*const compar) (const void *, const void *);
	void	   *last_visited;
	int			last_compar_result;
} bsearch_insertion_state;

static int
bsearch_insertion_compare(const void *a, const void *b)
{
	bsearch_insertion_state *state = (bsearch_insertion_state *) a;

	state->last_visited = (void *) b;
	state->last_compar_result = state->compar(state->key, b);
	return state->last_compar_result;
}

static void
orioledb_key_map_add_tree(OrioledbKeyMap *map, OrioledbTreeKey tree_key)
{
	int			insert_index = 0;

	if (map->ntrees > 0)
	{
		bsearch_insertion_state state = {&tree_key, orioledb_key_cmp, NULL};
		void	   *result = bsearch(&state, map->trees, map->ntrees,
									 sizeof(OrioledbTree), bsearch_insertion_compare);

		if (result != NULL)
			return;
		insert_index = (((char *) state.last_visited - (char *) map->trees) /
						sizeof(OrioledbTree)) +
			(state.last_compar_result > 0 ? 1 : 0);
	}

	map->ntrees++;
	if (map->ntrees == map->allocated)
	{
		map->allocated *= 2;
		map->trees = repalloc(map->trees,
							  sizeof(OrioledbTree) * map->allocated);
	}
	if (insert_index < map->ntrees - 1)
	{
		memmove(&map->trees[insert_index + 1], &map->trees[insert_index],
				sizeof(OrioledbTree) * (map->ntrees - insert_index));
	}
	fill_orioledb_tree(&map->trees[insert_index], tree_key);
}

static void
orioledb_key_map_add_key(OrioledbKeyMap *map, OrioledbKey *key)
{
	void	   *result = bsearch(&map->tree_key, map->trees, map->ntrees,
								 sizeof(OrioledbTree), orioledb_key_cmp);

	Assert(result != NULL);
	orioledb_tree_add(result, key);
}

static void
orioledb_key_map_print(OrioledbKeyMap *map)
{
	int			i;

	for (i = 0; i < map->ntrees; i++)
	{
		OrioledbTreeKey *key = &map->trees[i].tree_key;

		pg_log_debug("(%d, %d, %d, %d): %d keys",
					 key->type, key->datoid, key->reloid, key->relnode,
					 map->trees[i].nkeys);
	}
}

static void
orioledb_tree_add(OrioledbTree *tree, OrioledbKey *key)
{
	tree->keys[tree->nkeys] = key;
	tree->nkeys++;
	if (tree->nkeys == tree->allocated)
	{
		tree->allocated *= 2;
		tree->keys = repalloc(tree->keys,
							  sizeof(OrioledbKey *) * tree->allocated);
	}
}

static void
appendHton16StringInfo(StringInfo str, uint16 data)
{
	uint16		u16data = pg_hton16(data);

	appendBinaryStringInfoNT(str, (const char *) &u16data, sizeof(u16data));
}

static void
appendHton32StringInfo(StringInfo str, uint32 data)
{
	uint32		u32data = pg_hton32(data);

	appendBinaryStringInfoNT(str, (const char *) &u32data, sizeof(u32data));
}

static void
appendOidStringInfo(StringInfo str, Oid oid)
{
	appendHton32StringInfo(str, sizeof(Oid));
	appendHton32StringInfo(str, oid);
}

static void
serialize_tree(StringInfo str, OrioledbTree *tree)
{
	int			j;
	StringInfo	keys_str;

	/* type, datoid, reloid, relnode, spcoid, nkeys, keys */
	appendHton16StringInfo(str, 7);

	appendHton32StringInfo(str, sizeof(tree->tree_key.type));
	appendHton32StringInfo(str, tree->tree_key.type);

	appendOidStringInfo(str, tree->tree_key.datoid);
	appendOidStringInfo(str, tree->tree_key.reloid);
	appendOidStringInfo(str, tree->tree_key.relnode);
	appendOidStringInfo(str, tree->tree_key.spcoid);

	appendHton32StringInfo(str, sizeof(tree->nkeys));
	appendHton32StringInfo(str, tree->nkeys);

	keys_str = makeStringInfo();
	pg_log_debug("serialize_tree: (%u %u %u): nkeys: %d",
				 tree->tree_key.datoid,
				 tree->tree_key.reloid,
				 tree->tree_key.relnode,
				 tree->nkeys);
	for (j = 0; j < tree->nkeys; j++)
	{
		pg_log_debug("serialize_key: %d: %u", j, tree->keys[j]->dataLength);
		appendStringInfoChar(keys_str, tree->keys[j]->tupleFormatFlags);
		appendHton32StringInfo(keys_str, tree->keys[j]->dataLength);
		appendBinaryStringInfoNT(keys_str, tree->keys[j]->data,
								 tree->keys[j]->dataLength);
	}
	appendHton32StringInfo(str, keys_str->len);
	appendBinaryStringInfoNT(str, keys_str->data, keys_str->len);
	pfree(keys_str->data);
	pfree(keys_str);
}

static void
serialize_key_map(StringInfo str, OrioledbKeyMap *map)
{
	int			i;

	pg_log_debug("serialize_key_map: ntrees: %d", map->ntrees);
	for (i = 0; i < map->ntrees; i++)
	{
		serialize_tree(str, &map->trees[i]);
	}

	appendHton16StringInfo(str, -1);
}

static void
run_pg_ctl(const char *argv0, const char *target_args[])
{
#define PGCTL_VERSIONSTR "pg_ctl (PostgreSQL) " PG_VERSION "\n"
	PQExpBuffer cmd;
	int			ret;
	char		exec_path[MAXPGPATH + 1];
	const char *progname;
	const char **target_arg;

	progname = get_progname(argv0);

	if ((ret = find_other_exec(argv0, "pg_ctl",
							   PGCTL_VERSIONSTR,
							   exec_path)) < 0)
	{
		char		full_path[MAXPGPATH];

		if (find_my_exec(argv0, full_path) < 0)
			strlcpy(full_path, progname, sizeof(full_path));

		if (ret == -1)
			pg_fatal("The program \"%s\" is needed by %s but was not found in the\n"
					 "same directory as \"%s\".\n"
					 "Check your installation.",
					 "postgres", progname, full_path);
		else
			pg_fatal("The program \"%s\" was found by \"%s\"\n"
					 "but was not the same version as %s.\n"
					 "Check your installation.",
					 "postgres", full_path, progname);
	}

	cmd = createPQExpBuffer();
	appendShellString(cmd, exec_path);
	for (target_arg = target_args; *target_arg; target_arg++)
	{
		appendPQExpBufferChar(cmd, ' ');
		appendShellString(cmd, *target_arg);
	}

	pg_log_debug("executing \"%s\"", cmd->data);
	if (system(cmd->data) != 0)
		pg_fatal("failed command: %s", cmd->data);
	destroyPQExpBuffer(cmd);
}

static void
start_target_postgres(const char *argv0, const char *datadir)
{
	const char **pg_ctl_args;
	char	   *orioledb_rewind_log;
	const char *log_file;

	orioledb_rewind_log = getenv("ORIOLEDB_REWIND_LOG");
	log_file = orioledb_rewind_log ? orioledb_rewind_log : DEVNULL;
	pg_ctl_args =
		(const char *[])
	{
		"start", "-D", datadir, "-l", log_file, NULL
	};
	run_pg_ctl(argv0, pg_ctl_args);
}

static void
stop_target_postgres(const char *argv0, const char *datadir)
{
	const char *args[] = {"stop", "-D", datadir, NULL};

	run_pg_ctl(argv0, args);
}

/*
 * Runs a command.
 * In the event of a failure, exit immediately.
 */
static void
run_simple_command(PGconn *connection, const char *sql, bool target)
{
	PGresult   *res;

	res = PQexec(connection, sql);

	if (PQresultStatus(res) != PGRES_COMMAND_OK)
		pg_fatal("error running query (%s) in %s server: %s",
				 sql, target ? "target" : "source",
				 PQresultErrorMessage(res));

	PQclear(res);
}

static void
libpq_create_table_and_copy_data(PGconn *connection,
								 StringInfo str,
								 bool target)
{
	PGresult   *res;

	run_simple_command(connection, "create temporary table target_keys("
					   "	ix_type int4,"
					   "	datoid Oid,"
					   "	reloid Oid,"
					   "	relnode Oid,"
					   "	spcoid Oid,"
					   "	nkeys int4,"
					   "	keys bytea"
					   ");",
					   target);
	res = PQexec(connection, "COPY target_keys FROM STDIN (FORMAT binary);");
	if (PQresultStatus(res) != PGRES_COPY_IN)
	{
		pg_fatal("could not send key map: %s", PQresultErrorMessage(res));
	}
	else
	{
		int			flag = 0;
		int			extension = 0;
		int			copyRes;

		PQclear(res);

		PQputCopyData(connection, copy_header, sizeof(copy_header));
		PQputCopyData(connection, (const char *) &flag, sizeof(flag));
		PQputCopyData(connection, (const char *) &extension, sizeof(extension));
		copyRes = PQputCopyData(connection, str->data, str->len);
		if (copyRes == 1)
		{
			if (PQputCopyEnd(connection, NULL) == 1)
			{
				res = PQgetResult(connection);
				if (PQresultStatus(res) != PGRES_COMMAND_OK)
					pg_fatal("unexpected result while sending key map: %s",
							 PQresultErrorMessage(res));
				PQclear(res);
			}
			else
			{
				pg_fatal("could not send end-of-COPY: %s",
						 PQerrorMessage(connection));
			}
		}
		else
		{
			pg_fatal("could not send COPY data: %s",
					 PQerrorMessage(connection));
		}
	}
}

static void
libpq_function_copy_out(PGconn *connection, const char *query,
						StringInfo result_str)
{
	PGresult   *res;
	StringInfo	str;

	str = makeStringInfo();
	appendStringInfo(str, "COPY (SELECT %s) TO stdout (FORMAT binary);",
					 query);
	res = PQexec(connection, str->data);
	pfree(str->data);
	pfree(str);
	if (PQresultStatus(res) != PGRES_COPY_OUT)
	{
		pg_fatal("could not recieve COPY data: %s",
				 PQresultErrorMessage(res));
	}
	else
	{
		bool		first = true;
		char	   *copybuf = NULL;
		int			row_len;

		PQclear(res);

		while ((row_len = PQgetCopyData(connection, &copybuf, 0)) > 0)
		{
			if (first)
			{
				const int	result_header_size = sizeof(copy_header) +
					sizeof(uint32) +
					sizeof(uint32) +
					sizeof(uint16) +
					sizeof(uint32);

				appendBinaryStringInfoNT(result_str,
										 copybuf + result_header_size,
										 row_len - result_header_size);
				first = false;
			}
			else
				appendBinaryStringInfoNT(result_str, copybuf, row_len);
			if (copybuf != NULL)
			{
				PQfreemem(copybuf);
				copybuf = NULL;
			}
		}
		if (copybuf != NULL)
		{
			PQfreemem(copybuf);
			copybuf = NULL;
		}
		if (row_len == -2)
			pg_fatal("could not receive COPY data: %s",
					 PQerrorMessage(connection));
	}
}

typedef struct TargetInfo
{
	long		port;
	bool		is_tcp;
	char		host[FLEXIBLE_ARRAY_MEMBER];
} TargetInfo;

static TargetInfo *
get_target_info(const char *datadir)
{
	FILE	   *postmaster_pid_file;
	long		port = 0;
	TargetInfo *info = NULL;
	char		fullpath[MAXPGPATH];

#define			MAX_LINE 1024
	char		buffer[MAX_LINE];
	int			linenum;

	snprintf(fullpath, sizeof(fullpath), "%s/%s", datadir, "postmaster.pid");
	if ((postmaster_pid_file = fopen(fullpath, "r")) == NULL)
		pg_fatal("could not open file \"%s\" for reading: %m",
				 fullpath);
	linenum = 0;
	while (fgets(buffer, MAX_LINE, postmaster_pid_file))
	{
		if (linenum == 3)
			port = strtol(buffer, NULL, 10);
		else if (linenum == 4 || linenum == 5)
		{
			int			len = strnlen(buffer, MAX_LINE);

			if (buffer[len - 1] == '\n')
				buffer[len - 1] = '\0';
			len--;
			if (len > 0)
			{
				info = palloc0(offsetof(TargetInfo, host) + (len + 1));
				info->is_tcp = linenum == 5;
				Assert(port != 0);
				info->port = port;
				strncpy(info->host, buffer, len);
				break;
			}
		}
		linenum++;
	}

	fclose(postmaster_pid_file);
	Assert(info);
	return info;
}

static bool
libpq_is_orioledb_available(PGconn *connection, bool target)
{
	bool		result = true;
	PGresult   *res;

	res = PQexec(connection, "select name from pg_available_extensions "
				 "WHERE name = 'orioledb';");
	if (PQresultStatus(res) != PGRES_TUPLES_OK)
		result = false;
	else
		result = PQntuples(res) != 0;
	PQclear(res);

	if (!result)
		pg_log_debug("extension 'orioledb' is not available on %s",
					 target ? "target" : "source");
	return result;
}

static bool
libpq_is_readonly(PGconn *connection, bool target)
{
	bool		result = true;
	PGresult   *res;

	res = PQexec(connection, "SHOW transaction_read_only;");
	if (PQresultStatus(res) != PGRES_TUPLES_OK)
		result = false;
	else
	{
		result = strcmp(PQgetvalue(res, 0, 0), "on") == 0;
	}
	PQclear(res);

	if (result)
		pg_log_debug("%s is in read-only mode", target ? "target" : "source");
	return result;
}

static bool
libpq_is_orioledb_installed(PGconn *connection, bool target)
{
	bool		result = true;
	PGresult   *res;

	res = PQexec(connection, "select extname from pg_extension "
				 "WHERE extname = 'orioledb';");
	if (PQresultStatus(res) != PGRES_TUPLES_OK)
		result = false;
	else
		result = PQntuples(res) != 0;
	PQclear(res);

	if (!result)
		pg_log_debug("extension 'orioledb' is not installed on %s",
					 target ? "target" : "source");
	return result;
}

static bool
sort_rows_on_target(OrioledbKeyMap *orioledb_map, const char *argv0,
					const char *datadir, bool debug, StringInfo result)
{
	PGconn	   *target_conn;
	StringInfo	str;
	PGresult   *res;
	TargetInfo *target_info;
	bool		sorted = false;

	start_target_postgres(argv0, datadir);
	str = makeStringInfo();
	target_info = get_target_info(datadir);
	appendStringInfo(str, "host='%s' port=%ld dbname=template1",
					 target_info->host,
					 target_info->port);
	target_conn = PQconnectdb(str->data);
	if (PQstatus(target_conn) == CONNECTION_BAD)
		pg_fatal("%s: %s",
				 str->data,
				 PQerrorMessage(target_conn));
	pfree(target_info);
	pfree(str->data);
	pfree(str);

	if (libpq_is_orioledb_available(target_conn, true) &&
		!libpq_is_readonly(target_conn, true))
	{
		res = PQexec(target_conn, "CREATE EXTENSION orioledb;");
		if (PQresultStatus(res) != PGRES_COMMAND_OK)
			pg_fatal("could not create extension on target: %d: %s",
					 PQresultStatus(res),
					 PQresultErrorMessage(res));
		PQclear(res);

		str = makeStringInfo();
		serialize_key_map(str, orioledb_map);
		libpq_create_table_and_copy_data(target_conn, str, true);
		pfree(str->data);
		pfree(str);
		libpq_function_copy_out(target_conn,
								"public.orioledb_pg_rewind_sorted_keys("
								"'target_keys'::regclass)",
								result);

		res = PQexec(target_conn, "DROP EXTENSION orioledb;");
		if (PQresultStatus(res) != PGRES_COMMAND_OK)
			pg_fatal("could not drop extension on target: %s",
					 PQresultErrorMessage(res));
		PQclear(res);
		sorted = true;
	}

	stop_target_postgres(argv0, datadir);
	return sorted;
}

static void
write_binary(int fd, char *path, const void *buf, size_t nbyte)
{
	int			writeleft = nbyte;
	char	   *p = (char *) buf;

	while (writeleft > 0)
	{
		int			writelen;

		errno = 0;
		writelen = write(fd, p, writeleft);
		if (writelen < 0)
		{
			/* if write didn't set errno, assume problem is no disk space */
			if (errno == 0)
				errno = ENOSPC;
			pg_fatal("could not write file \"%s\": %m",
					 path);
		}

		p += writelen;
		writeleft -= writelen;
	}
}

/*
 * Read the target's orioledb_data/control file and extract lastXid.
 * Returns InvalidOXid if the file cannot be read or CRC is invalid.
 */
static OXid
read_target_last_xid(const char *datadir_target)
{
	char		path[MAXPGPATH];
	int			fd;
	CheckpointControl control;
	pg_crc32c	expected_crc;

	snprintf(path, sizeof(path), "%s/orioledb_data/control", datadir_target);

	fd = open(path, O_RDONLY | PG_BINARY);
	if (fd < 0)
	{
		pg_log_debug("could not open orioledb control file \"%s\": %m", path);
		return InvalidOXid;
	}

	if (read(fd, &control, sizeof(CheckpointControl)) != sizeof(CheckpointControl))
	{
		pg_log_debug("could not read orioledb control file \"%s\": %m", path);
		close(fd);
		return InvalidOXid;
	}
	close(fd);

	/* Verify CRC to ensure the file contents are valid */
	expected_crc = control.crc;
	INIT_CRC32C(control.crc);
	COMP_CRC32C(control.crc,
				(char *) &control,
				offsetof(CheckpointControl, crc));
	FIN_CRC32C(control.crc);

	if (!EQ_CRC32C(expected_crc, control.crc))
	{
		pg_log_debug("orioledb control file \"%s\" has invalid CRC", path);
		return InvalidOXid;
	}

	return control.lastXid;
}

static void
patch_orioledb_control_file(const char *datadir, OXid divXid)
{
	char		path[MAXPGPATH];
	int			fd;
	CheckpointControl control;
	pg_crc32c	expected_crc;

	snprintf(path, sizeof(path), "%s/orioledb_data/control", datadir);

	fd = open(path, O_RDWR | PG_BINARY);
	if (fd < 0)
	{
		pg_log_debug("could not open orioledb control file \"%s\" for patching: %m", path);
		return;
	}

	if (read(fd, &control, sizeof(CheckpointControl)) != sizeof(CheckpointControl))
	{
		pg_log_debug("could not read orioledb control file \"%s\": %m", path);
		close(fd);
		return;
	}

	/* Verify CRC before modifying */
	expected_crc = control.crc;
	INIT_CRC32C(control.crc);
	COMP_CRC32C(control.crc,
				(char *) &control,
				offsetof(CheckpointControl, crc));
	FIN_CRC32C(control.crc);

	if (!EQ_CRC32C(expected_crc, control.crc))
	{
		pg_log_debug("orioledb control file \"%s\" has invalid CRC, skipping patch", path);
		close(fd);
		return;
	}

	/*
	 * Patch xid retain range to divXid so that globalXmin/runXmin are
	 * initialized to a value <= the divergence point xmin, allowing WAL
	 * replay to proceed without asserting xmin >= globalXmin.
	 *
	 * divXid is the xmin from the last commit/rollback record at or before
	 * the divergence point, so it is safe to use as both Xmin and Xmax:
	 * recovery will advance these forward as it replays WAL.
	 */
	control.checkpointRetainXmin = divXid;
	control.checkpointRetainXmax = divXid;
	control.lastXid = divXid;

	/* Recompute CRC */
	INIT_CRC32C(control.crc);
	COMP_CRC32C(control.crc,
				(char *) &control,
				offsetof(CheckpointControl, crc));
	FIN_CRC32C(control.crc);

	if (lseek(fd, 0, SEEK_SET) < 0)
	{
		pg_log_debug("could not seek orioledb control file \"%s\": %m", path);
		close(fd);
		return;
	}

	write_binary(fd, path, &control, sizeof(CheckpointControl));

	if (close(fd) != 0)
		pg_fatal("could not close orioledb control file \"%s\": %m", path);

	pg_log_debug("patched orioledb control file: checkpointRetainXmin/Xmax/lastXid -> %lu",
				 (unsigned long) divXid);
}

static void
orioledb_process_row_map(OrioledbKeyMap *orioledb_map, const char *argv0,
						 const char *datadir, bool debug, PGconn *conn,
						 XLogRecPtr startpoint, OXid lastXid)
{
	StringInfo	str;
	int			fd = -1;
	char		path[MAXPGPATH] = "";
	uint32		datalen;
	bool		sorted;

	str = makeStringInfo();
	pg_log_debug("Sorting rows on target");
	sorted = sort_rows_on_target(orioledb_map, argv0, datadir, debug, str);

	if (sorted &&
		libpq_is_orioledb_available(conn, false) &&
		libpq_is_orioledb_installed(conn, false))
	{
		pg_log_debug("Copying sorted rows to source");
		libpq_create_table_and_copy_data(conn, str, false);
		pfree(str->data);
		pfree(str);

		str = makeStringInfo();
		pg_log_debug("Getting new versions of changed rows from source");
		libpq_function_copy_out(conn,
								"public.orioledb_pg_rewind_new_row_versions("
								"'target_keys'::regclass)", str);

		snprintf(path, sizeof(path), "%s/%s", datadir, "orioledb_data/rewind");
		fd = open(path, O_WRONLY | O_CREAT | PG_BINARY | O_TRUNC,
				  pg_file_create_mode);
		if (fd < 0)
			pg_fatal("could not open target file \"%s\": %m",
					 path);

		datalen = str->len - sizeof(uint16);	/* - COPY OUT message end */

		write_binary(fd, path, &startpoint, sizeof(XLogRecPtr));
		write_binary(fd, path, &lastXid, sizeof(OXid));
		write_binary(fd, path, str->data, datalen);

		if (close(fd) != 0)
			pg_fatal("could not close target file \"%s\": %m",
					 path);
		pfree(str->data);
		pfree(str);
	}
	patch_orioledb_control_file(datadir, lastXid);
}

/* Read u32 by address, advance the address on sizeof(u32).  */
static uint32
read_ntoh32(char **ptr)
{
	uint32		u32data;

	memcpy(&u32data, *ptr, sizeof(u32data));
	*ptr += sizeof(u32data);
	return pg_ntoh32(u32data);
}

static uint16
read_ntoh16(char **ptr)
{
	uint16		u16data;

	memcpy(&u16data, *ptr, sizeof(u16data));
	*ptr += sizeof(u16data);
	return pg_ntoh16(u16data);
}

static uint64
read_ntoh64(char **ptr)
{
	uint64		u64data;

	memcpy(&u64data, *ptr, sizeof(u64data));
	*ptr += sizeof(u64data);
	return pg_ntoh64(u64data);
}

typedef struct RewindKeysFileInfo
{
	uint64		count;
	uint64		payload_length;
	uint32		checksum;
} RewindKeysFileInfo;

/*
 * Add the keys of a rewind keys file (see rewind_keys_save()) to the key map.
 * Returns the number of keys.
 */
static int
add_rewind_keys(OrioledbKeyMap *map, char *ptr, char *end,
				const char *what, XLogRecPtr switchpoint, bool add,
				RewindKeysFileInfo *info)
{
	int			nkeys = 0;
	char	   *payload;
	pg_crc32c	crc;
	uint32		magic;
	uint16		version;
	uint16		header_length;
	XLogRecPtr	file_switchpoint;

	if (end - ptr < REWIND_KEYS_FINAL_HEADER_SIZE)
		pg_fatal("%s is truncated", what);
	magic = read_ntoh32(&ptr);
	version = read_ntoh16(&ptr);
	header_length = read_ntoh16(&ptr);
	file_switchpoint = read_ntoh64(&ptr);
	info->count = read_ntoh64(&ptr);
	info->payload_length = read_ntoh64(&ptr);
	info->checksum = read_ntoh32(&ptr);
	if (magic != REWIND_KEYS_MAGIC ||
		version != REWIND_KEYS_FORMAT_VERSION ||
		header_length != REWIND_KEYS_FINAL_HEADER_SIZE ||
		file_switchpoint != switchpoint)
		pg_fatal("unexpected contents of %s", what);
	if ((uint64) (end - ptr) != info->payload_length)
		pg_fatal("invalid payload length in %s", what);
	payload = ptr;
	INIT_CRC32C(crc);
	COMP_CRC32C(crc, payload, info->payload_length);
	FIN_CRC32C(crc);
	if ((uint32) crc != info->checksum)
		pg_fatal("checksum mismatch in %s", what);

	while (ptr < end)
	{
		OrioledbTreeKey tree_key = {0};
		ORelOids	tree_oids;
		uint8		formatFlags;
		uint32		len;

		if (end - ptr < (int) (6 * sizeof(uint32) + sizeof(uint8)))
			pg_fatal("%s is truncated", what);

		tree_key.type = (OIndexType) read_ntoh32(&ptr);
		tree_key.datoid = read_ntoh32(&ptr);
		tree_key.reloid = read_ntoh32(&ptr);
		tree_key.relnode = read_ntoh32(&ptr);
		tree_key.spcoid = read_ntoh32(&ptr);
		tree_oids.datoid = tree_key.datoid;
		tree_oids.reloid = tree_key.reloid;
		tree_oids.relnode = tree_key.relnode;
		tree_oids.spcoid = tree_key.spcoid;
		if (tree_key.type < oIndexInvalid || tree_key.type > oIndexExclusion ||
			(!IS_SYS_TREE_OIDS(tree_oids) &&
			 tree_key.type != oIndexInvalid &&
			 tree_key.type != oIndexToast &&
			 tree_key.type != oIndexBridge))
			pg_fatal("unsupported tree type in %s", what);

		formatFlags = *(uint8 *) ptr;
		ptr += sizeof(uint8);

		/* Get the length of key and check the rest of block.  */
		len = read_ntoh32(&ptr);
		if (end - ptr < (int) len)
			pg_fatal("%s is truncated", what);

		if (add)
		{
			orioledb_key_map_add_tree(map, tree_key);
			map->tree_key = tree_key;
			orioledb_key_map_add_key(map,
									 create_orioledb_key(len, ptr, formatFlags));
		}
		ptr += len;
		nkeys++;
	}
	if ((uint64) nkeys != info->count)
		pg_fatal("entry count mismatch in %s", what);

	return nkeys;
}


/*
 * Add the keys of the rows the promotion at the divergence point rolled
 * back.  The target could commit the transaction (let T) after the divergence
 * point:
 *                                              [A: COMMIT T]
 *                                                    v
 *                                            ------- * ------ (A: old primary)
 *                                           /
 * ----- * -------- | ----------- * ---------
 *       ^          ^             ^          \
 *  [T begins] [startpoint] [switchpoint]     -- * --- (B: promoted)
 *                                               ^
 *                                [B: recovery_finish(), rolls T back]
 *
 * We can't easily roll the already-committed transaction back.  The promotion
 * is usually the source's, but it is the target's when a promoted standby is
 * rewound back into its old primary.  So here we look at both: the promoted
 * server and its standbys keep the keys under the switchpoint, which is the
 * divergence point.
 */
static void
add_divergence_rewind_keys(OrioledbKeyMap *orioledb_map, PGconn *conn,
						   const char *datadir_target, XLogRecPtr divergerec)
{
	char		path[MAXPGPATH];
	char		target_path[MAXPGPATH];
	char		what[MAXPGPATH + 32];
	const char *params[1];
	PGresult   *res;
	bool		found = false;
	int			nkeys = 0;
	int			fd;
	RewindKeysFileInfo source_info = {0};
	RewindKeysFileInfo target_info = {0};
	char	   *source_buf = NULL;
	int			source_len = 0;

	snprintf(path, sizeof(path), REWIND_KEYS_FILENAME_FORMAT,
			 LSN_FORMAT_ARGS(divergerec));

	params[0] = path;
	res = PQexecParams(conn,
					   "SELECT pg_catalog.pg_read_binary_file($1, 0, s.size, true) "
					   "FROM pg_catalog.pg_stat_file($1, true) s",
					   1, NULL, params, NULL, NULL, 1);
	if (PQresultStatus(res) != PGRES_TUPLES_OK)
		pg_fatal("could not read \"%s\" from the source server: %s",
				 path, PQresultErrorMessage(res));
	if (PQntuples(res) == 1 && !PQgetisnull(res, 0, 0))
	{
		char	   *ptr = PQgetvalue(res, 0, 0);

		snprintf(what, sizeof(what), "\"%s\" on the source server", path);
		source_len = PQgetlength(res, 0, 0);
		source_buf = pg_malloc(source_len);
		memcpy(source_buf, ptr, source_len);
		nkeys += add_rewind_keys(orioledb_map, source_buf,
								 source_buf + source_len, what, divergerec,
								 true, &source_info);
		found = true;
	}
	PQclear(res);

	snprintf(target_path, sizeof(target_path), "%s/%s", datadir_target, path);
	fd = open(target_path, O_RDONLY | PG_BINARY, 0);
	if (fd >= 0)
	{
		struct stat st;
		char	   *buf;

		if (fstat(fd, &st) != 0)
			pg_fatal("could not stat file \"%s\": %m", target_path);
		buf = pg_malloc(st.st_size);
		if (read(fd, buf, st.st_size) != st.st_size)
			pg_fatal("could not read file \"%s\": %m", target_path);
		close(fd);

		snprintf(what, sizeof(what), "\"%s\"", target_path);
		if (found)
		{
			(void) add_rewind_keys(orioledb_map, buf, buf + st.st_size, what,
								   divergerec, false, &target_info);
			if (source_info.payload_length != target_info.payload_length ||
				source_info.count != target_info.count ||
				source_info.checksum != target_info.checksum)
				pg_fatal("source and target rewind key files for %X/%X do not match",
						 LSN_FORMAT_ARGS(divergerec));
		}
		else
			nkeys += add_rewind_keys(orioledb_map, buf, buf + st.st_size, what,
									 divergerec, true, &target_info);
		pg_free(buf);
		found = true;
	}
	else if (errno != ENOENT)
		pg_fatal("could not open file \"%s\": %m", target_path);

	if (source_buf != NULL)
		pg_free(source_buf);
	if (!found)
		pg_fatal("source and target servers do not have the OrioleDB rewind keys "
				 "for divergence point %X/%X", LSN_FORMAT_ARGS(divergerec));
	else
		pg_log_info("added %d keys of rows rolled back at the divergence point", nkeys);
}

static WalParseResult
pg_rewind_check_version(const WalReaderState *r)
{
	Assert(r);

	if (r->container.version > ORIOLEDB_WAL_VERSION)
	{
		/* WAL from future version */
		return WALPARSE_BAD_VERSION;
	}

	return WALPARSE_OK;
}

/* Reads a varint of a WAL_REC_UPDATE_PARTIAL payload, see wal_partial.c */
static uint32
read_partial_varint(char **ptr, char *end)
{
	uint32		value = 0;
	int			shift = 0;
	uint8		byte;

	do
	{
		if (*ptr >= end || shift > 28)
			pg_fatal("malformed partial update record");
		byte = *((uint8 *) *ptr);
		(*ptr)++;
		value |= (uint32) (byte & 0x7F) << shift;
		shift += 7;
	} while (byte & 0x80);

	return value;
}

static WalParseResult
pg_rewind_on_record(WalReaderState *r, WalRecord *rec)
{
	OrioledbKeyMap *orioledb_map = (OrioledbKeyMap *) r->ctx;

	Assert(rec);

	switch (rec->type)
	{
		case WAL_REC_RELATION:
			{
				if (orioledb_map->fill_map)
				{
					orioledb_map->tree_key.type = rec->u.relation.treeType;
					orioledb_map->tree_key.datoid = rec->oids.datoid;
					orioledb_map->tree_key.reloid = rec->oids.reloid;
					orioledb_map->tree_key.relnode = rec->oids.relnode;
					orioledb_map->tree_key.spcoid = rec->oids.spcoid;

					orioledb_key_map_add_tree(orioledb_map, orioledb_map->tree_key);
				}
			}
			break;

		case WAL_REC_INSERT:
		case WAL_REC_UPDATE:
		case WAL_REC_DELETE:
		case WAL_REC_REINSERT:
			{
				/*
				 * Check if works without this for now; TODO:	add support for
				 * read_two_tuples
				 */
				Assert(!rec->u.modify.read_two_tuples);
				if (orioledb_map->fill_map)
				{
					OrioledbKey *key;

					key = create_orioledb_key(rec->u.modify.len1,
											  rec->u.modify.t1.data,
											  rec->u.modify.t1.formatFlags);
					orioledb_key_map_add_key(orioledb_map, key);
				}
			}
			break;

		case WAL_REC_UPDATE_PARTIAL:
			{
				/*
				 * The payload starts with the primary key of the row, see the
				 * layout in wal_partial.c.
				 */
				if (orioledb_map->fill_map)
				{
					char	   *ptr = rec->u.modify.t1.data;
					char	   *end = ptr + rec->u.modify.len1;
					uint32		keyLength;
					uint8		formatFlags;
					OrioledbKey *key;

					(void) read_partial_varint(&ptr, end);	/* table version */
					(void) read_partial_varint(&ptr, end);	/* row version */
					keyLength = read_partial_varint(&ptr, end);
					if (end - ptr < 1 + (ptrdiff_t) keyLength)
						pg_fatal("truncated partial update record");
					formatFlags = *((uint8 *) ptr);
					ptr++;
					key = create_orioledb_key(keyLength, ptr, formatFlags);
					orioledb_key_map_add_key(orioledb_map, key);
				}
			}
			break;

		case WAL_REC_XID:
			{
				/*
				 * Track the lowest xid the source emitted after the
				 * divergence point.  rec->oxid is freshly parsed for every
				 * WAL_REC_XID record (the first record of each transaction
				 * container), so this is the minimum xid recovery will have
				 * to handle.
				 */
				if (!OXidIsValid(orioledb_map->minReplayXid) ||
					rec->oxid < orioledb_map->minReplayXid)
					orioledb_map->minReplayXid = rec->oxid;
			}
			break;
		default:
			break;
	}

	return WALPARSE_OK;
}

/*
 * Extract information on which rows the current record modifies.
 */
static void
extract_row_info(XLogReaderState *record, void *arg)
{
	RmgrId		rmid = XLogRecGetRmid(record);

	/* Only containers carry changes; skip ORIOLEDB_XLOG_REWIND_KEYS */
	if (rmid == ORIOLEDB_RMGR_ID &&
		(XLogRecGetInfo(record) & ~XLR_INFO_MASK) == ORIOLEDB_XLOG_CONTAINER)
	{
		Pointer		startPtr = (Pointer) XLogRecGetData(record);
		int			msg_len = XLogRecGetDataLen(record);
		Pointer		endPtr = startPtr + msg_len;
		WalReaderState r = {
			.start = startPtr,
			.end = endPtr,
			.ptr = startPtr,
			.container = {0},
			.ctx = arg,
			.check_version = pg_rewind_check_version,
			.on_container = NULL,
			.on_record = pg_rewind_on_record
		};
		WalParseResult st;

		st = wal_parse_container(&r, true);

		if (st != WALPARSE_OK)
			pg_log_error("[ORIOLEDB WAL PARSE ERROR %d]", st);
	}
}

void
_PG_rewind(const char *datadir_target, char *datadir_source,
		   char *connstr_source, XLogRecPtr startpoint, XLogRecPtr divergerec,
		   int tliIndex, XLogRecPtr endpoint, const char *restoreCommand,
		   const char *argv0, bool debug)
{
	OrioledbKeyMap *orioledb_map;
	PGconn	   *source_conn;
	OXid		targetLastXid;

	/*
	 * The row-level rewind below fetches new row versions from a running
	 * source server.  With --source-pgdata there is no server to ask, but the
	 * source is shut down cleanly, so its OrioleDB files cannot change while
	 * pg_rewind runs.  Leave the OrioleDB directories to pg_rewind, which
	 * then copies them from the source in full.
	 */
	if (connstr_source == NULL)
	{
		pg_log_info("source is a data directory, OrioleDB files will be copied in full");
		return;
	}

	orioledb_map = create_orioledb_key_map();

	source_conn = PQconnectdb(connstr_source);

	if (PQstatus(source_conn) == CONNECTION_BAD)
		pg_fatal("%s", PQerrorMessage(source_conn));

	/* Read target's control file NOW, before source files overwrite it */
	targetLastXid = read_target_last_xid(datadir_target);
	pg_log_debug("target lastXid from control file: %lu",
				 (unsigned long) targetLastXid);

	orioledb_map->fill_map = true;
	SimpleXLogRead(datadir_target, startpoint, tliIndex, endpoint,
				   restoreCommand, extract_row_info, orioledb_map);
	add_divergence_rewind_keys(orioledb_map, source_conn, datadir_target,
							   divergerec);

	/*
	 * Choose the xid floor (divXid) used to seed globalXmin /
	 * checkpointRetainXmin after rewind.  Recovery pins recovery_xmin to
	 * checkpointRetainXmin and asserts that runXmin / globalXmin never move
	 * below their seed, so divXid must be a true floor: it has to be <= every
	 * xid recovery will reference.
	 *
	 * The lowest WAL_REC_XID oxid seen in the replayed range (minReplayXid)
	 * is exactly that floor: it is the source's first transaction after the
	 * divergence point, so no replayed xid is below it.  It is also strictly
	 * above every in-progress oxid named by the common checkpoint's xids file
	 * (those started before the divergence point), which lets recovery drain
	 * them via the fast-path-abort path in update_run_xmin().
	 *
	 * The target's own checkpoint lastXid (nextXid at the target's last
	 * checkpoint) is NOT a safe floor in general: if the target
	 * auto-checkpointed after divergence, its nextXid advances past xids that
	 * the source's WAL still references, which would trip the monotonicity
	 * invariant.  It is only used as a fallback when the replayed range
	 * carries no orioledb transactions at all -- then no replayed xid can
	 * violate the invariant, and the (necessarily higher) lastXid still lets
	 * recovery drain any in-progress checkpoint oxids.
	 */
	if (OXidIsValid(orioledb_map->minReplayXid))
		orioledb_map->divXid = orioledb_map->minReplayXid;
	else if (OXidIsValid(targetLastXid))
		orioledb_map->divXid = targetLastXid;
	else if (!OXidIsValid(orioledb_map->divXid))
		pg_fatal("could not determine lastXid for orioledb rewind");
	pg_log_debug("divXid: %lu (minReplayXid=%lu, targetLastXid=%lu)",
				 (unsigned long) orioledb_map->divXid,
				 (unsigned long) orioledb_map->minReplayXid,
				 (unsigned long) targetLastXid);
	if (debug)
		orioledb_key_map_print(orioledb_map);
	orioledb_process_row_map(orioledb_map, argv0, datadir_target, debug,
							 source_conn, startpoint,
							 orioledb_map->divXid);
	free_orioledb_key_map(orioledb_map);
	PQfinish(source_conn);

	extensions_exclude_add((char **) orioledb_exclude_dir_contents);
}
