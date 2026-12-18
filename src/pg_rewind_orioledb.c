#include <dirent.h>
#include <sys/stat.h>
#include <unistd.h>

#include "postgres_fe.h"
#include "postgres.h"			/* Still needed for headers below to use Datum */

#include "orioledb.h"

#include "catalog/sys_trees.h"
#include "recovery/wal.h"
#include "recovery/wal_reader.h"
#include "port/pg_crc32c.h"
#include "checkpoint/control.h"

#include "access/rmgr.h"
#include "access/transam.h"
#include "access/xlog_internal.h"
#include "access/xlogreader.h"
#include "catalog/pg_control.h"
#include "common/file_perm.h"
#include "common/logging.h"
#include "fe_utils/archive.h"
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

	/*
	 * The keys the promotion at the divergence point rolled back.  They are
	 * logged on the promoted node's timeline: the target's WAL scan finds
	 * them there if the target is the promoted node.  'rewind_keys' holds the
	 * records of the attempt being read.
	 */
	XLogRecPtr	divergerec;

	/*
	 * The last common checkpoint and its redo pointer, read from its record.
	 * Recovery of the rewound target starts there.
	 */
	XLogRecPtr	startpoint;
	XLogRecPtr	startRedo;

	StringInfo	rewind_keys;
	bool		rewind_keys_found;

	/*
	 * SYS_TREES_O_INDICES entries the target's WAL deletes.  The source sends
	 * the whole tree of such an index, because the target may have dropped
	 * it.
	 */
	OIndexChunkKey *deleted_indices;
	int			ndeleted_indices;
	int			deleted_indices_allocated;
} OrioledbKeyMap;

static void orioledb_tree_add(OrioledbTree *tree, OrioledbKey *key);
static bool is_o_indices_tree(OrioledbTreeKey *tree_key);
static void mark_target_indices(OrioledbKeyMap *map);
static void remember_deleted_index(OrioledbKeyMap *map, char *data,
								   uint32 len);

/* pg_rewind's WAL segment size */
extern int	WalSegSz;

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
	result->divergerec = InvalidXLogRecPtr;
	result->startpoint = InvalidXLogRecPtr;
	result->startRedo = InvalidXLogRecPtr;
	result->rewind_keys = NULL;
	result->rewind_keys_found = false;
	result->deleted_indices_allocated = 8;
	result->ndeleted_indices = 0;
	result->deleted_indices = palloc(sizeof(OIndexChunkKey) *
									 result->deleted_indices_allocated);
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
 * Read the target's orioledb_data/control file and extract lastXid and the
 * checkpoint number.  Returns InvalidOXid and sets the number to 0 if the
 * file cannot be read or CRC is invalid.
 */
static OXid
read_target_last_xid(const char *datadir_target, uint32 *checkpointNumber)
{
	char		path[MAXPGPATH];
	int			fd;
	CheckpointControl control;
	pg_crc32c	expected_crc;

	*checkpointNumber = 0;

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

	*checkpointNumber = control.lastCheckpointNumber;
	return control.lastXid;
}

static void
orioledb_process_row_map(OrioledbKeyMap *orioledb_map, const char *argv0,
						 const char *datadir, bool debug, PGconn *conn,
						 XLogRecPtr startpoint, XLogRecPtr startRedo,
						 OXid lastXid, uint32 checkpointNumber)
{
	StringInfo	str;
	int			fd = -1;
	char		path[MAXPGPATH] = "";
	char		final_path[MAXPGPATH];
	uint32		datalen;

	str = makeStringInfo();
	mark_target_indices(orioledb_map);
	serialize_key_map(str, orioledb_map);

	if (libpq_is_orioledb_available(conn, false) &&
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

		/*
		 * Write the file under a temporary name and rename it, so that the
		 * target never has a partly written rewind file, e.g. when pg_rewind
		 * is killed while writing it.
		 */
		snprintf(path, sizeof(path), "%s/%s", datadir,
				 "orioledb_data/rewind.tmp");
		snprintf(final_path, sizeof(final_path), "%s/%s", datadir,
				 "orioledb_data/rewind");
		fd = open(path, O_WRONLY | O_CREAT | PG_BINARY | O_TRUNC,
				  pg_file_create_mode);
		if (fd < 0)
			pg_fatal("could not open target file \"%s\": %m",
					 path);

		datalen = str->len - sizeof(uint16);	/* - COPY OUT message end */

		write_binary(fd, path, &startpoint, sizeof(XLogRecPtr));
		write_binary(fd, path, &lastXid, sizeof(OXid));
		write_binary(fd, path, &checkpointNumber, sizeof(uint32));
		write_binary(fd, path, &startRedo, sizeof(XLogRecPtr));
		write_binary(fd, path, str->data, datalen);

		if (fsync(fd) != 0)
			pg_fatal("could not fsync target file \"%s\": %m", path);
		if (close(fd) != 0)
			pg_fatal("could not close target file \"%s\": %m",
					 path);
		if (rename(path, final_path) != 0)
			pg_fatal("could not rename target file \"%s\" to \"%s\": %m",
					 path, final_path);
		pfree(str->data);
		pfree(str);
	}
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

/*
 * Add the entries of the keys the promotion rolled back (see
 * rewind_keys_capture()) to the key map.  Returns the number of keys.
 */
static int
add_rewind_key_entries(OrioledbKeyMap *map, char *ptr, char *end,
					   const char *what)
{
	int			nkeys = 0;

	while (ptr < end)
	{
		OrioledbTreeKey tree_key = {0};
		ORelOids	tree_oids;
		uint8		deleted;
		uint8		formatFlags;
		uint32		len;

		if (end - ptr < (int) (6 * sizeof(uint32) + 2 * sizeof(uint8)))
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

		deleted = *(uint8 *) ptr;
		ptr += sizeof(uint8);
		formatFlags = *(uint8 *) ptr;
		ptr += sizeof(uint8);

		/* Get the length of key and check the rest of block.  */
		len = read_ntoh32(&ptr);
		if (end - ptr < (int) len)
			pg_fatal("%s is truncated", what);

		orioledb_key_map_add_tree(map, tree_key);
		map->tree_key = tree_key;
		orioledb_key_map_add_key(map,
								 create_orioledb_key(len, ptr, formatFlags));

		/*
		 * A transaction open at the fork may have dropped the index on the
		 * target before the last common checkpoint, where the target's WAL
		 * scan does not look.
		 */
		if (deleted)
			remember_deleted_index(map, ptr, len);
		ptr += len;
		nkeys++;
	}
	return nkeys;
}

/*
 * Handle ORIOLEDB_XLOG_REWIND_KEYS record of the target's WAL.  The records
 * of the promotion at the divergence point are put together here; this is the
 * promoted target case.  A promotion logs its keys in one or several records
 * which come first after the switchpoint.  Take the first complete set: the
 * one a crash interrupted has no last record, and a restart logs them over.
 */
static void
extract_rewind_keys(XLogReaderState *record, OrioledbKeyMap *map,
					const char *where)
{
	char	   *ptr = XLogRecGetData(record);
	uint32		len = XLogRecGetDataLen(record);
	uint16		version;
	uint16		flags;
	XLogRecPtr	switchpoint;
	uint32		payload_len;

	if (len < REWIND_KEYS_WAL_HEADER_SIZE)
		pg_fatal("truncated OrioleDB rewind keys WAL record at %X/%X",
				 LSN_FORMAT_ARGS(record->ReadRecPtr));
	version = read_ntoh16(&ptr);
	flags = read_ntoh16(&ptr);
	switchpoint = read_ntoh64(&ptr);
	payload_len = read_ntoh32(&ptr);
	if (version != REWIND_KEYS_WAL_VERSION ||
		len != REWIND_KEYS_WAL_HEADER_SIZE + payload_len)
		pg_fatal("invalid OrioleDB rewind keys WAL record at %X/%X",
				 LSN_FORMAT_ARGS(record->ReadRecPtr));
	if (switchpoint != map->divergerec || map->rewind_keys_found)
		return;

	if (map->rewind_keys == NULL)
		map->rewind_keys = makeStringInfo();
	if (flags & REWIND_KEYS_FIRST)
		resetStringInfo(map->rewind_keys);
	appendBinaryStringInfoNT(map->rewind_keys, ptr, payload_len);
	if (flags & REWIND_KEYS_LAST)
	{
		int			nkeys;

		nkeys = add_rewind_key_entries(map, map->rewind_keys->data,
									   map->rewind_keys->data +
									   map->rewind_keys->len,
									   "OrioleDB rewind keys");
		map->rewind_keys_found = true;
		pg_log_info("added %d keys of rows rolled back at the divergence point, "
					"found in %s", nkeys, where);
	}
}

/*
 * Whether the target's own timeline history switches at the switchpoint, so
 * the target is the node promoted there.  Only the history of the target's
 * current timeline counts: other history files in its pg_wal may have come
 * from the archive.
 */
static bool
target_promoted_at(const char *datadir, XLogRecPtr switchpoint)
{
	char		path[MAXPGPATH];
	char		line[1024];
	int			fd;
	ControlFileData control;
	FILE	   *history;
	bool		found = false;

	snprintf(path, sizeof(path), "%s/global/pg_control", datadir);
	fd = open(path, O_RDONLY | PG_BINARY);
	if (fd < 0)
		return false;
	if (read(fd, &control, sizeof(ControlFileData)) != sizeof(ControlFileData))
	{
		close(fd);
		return false;
	}
	close(fd);

	snprintf(path, sizeof(path), "%s/pg_wal/%08X.history", datadir,
			 control.checkPointCopy.ThisTimeLineID);
	history = fopen(path, "r");
	if (history == NULL)
		return false;
	while (!found && fgets(line, sizeof(line), history) != NULL)
	{
		TimeLineID	tli;
		uint32		hi,
					lo;

		if (sscanf(line, "%u\t%X/%X", &tli, &hi, &lo) == 3 &&
			(((XLogRecPtr) hi << 32) | lo) == switchpoint)
			found = true;
	}
	fclose(history);
	return found;
}

typedef struct ArchivePageReadPrivate
{
	TimeLineID	tli;
	const char *restoreCommand;
	int			fd;
	XLogSegNo	segno;
} ArchivePageReadPrivate;

/*
 * Reads a page of the source's timeline from the archive: restores each
 * segment through the target's restore_command into the reader's directory.
 */
static int
archive_page_read(XLogReaderState *xlogreader, XLogRecPtr targetPagePtr,
				  int reqLen, XLogRecPtr targetRecPtr, char *readBuf)
{
	ArchivePageReadPrivate *private = xlogreader->private_data;
	XLogSegNo	segno;

	XLByteToSeg(targetPagePtr, segno, WalSegSz);
	if (private->fd >= 0 && segno != private->segno)
	{
		close(private->fd);
		private->fd = -1;
	}
	if (private->fd < 0)
	{
		char		fname[MAXFNAMELEN];

		XLogFileName(fname, private->tli, segno, WalSegSz);
		private->fd = RestoreArchivedFile(xlogreader->segcxt.ws_dir, fname,
										  WalSegSz, private->restoreCommand);
		if (private->fd < 0)
			return -1;
		private->segno = segno;
	}
	if (pg_pread(private->fd, readBuf, XLOG_BLCKSZ,
				 XLogSegmentOffset(targetPagePtr, WalSegSz)) != XLOG_BLCKSZ)
		return -1;
	return XLOG_BLCKSZ;
}

static void
remove_dir(const char *path)
{
	DIR		   *dir = opendir(path);
	struct dirent *de;
	char		file[MAXPGPATH];

	if (dir == NULL)
		return;
	while ((de = readdir(dir)) != NULL)
	{
		if (strcmp(de->d_name, ".") == 0 || strcmp(de->d_name, "..") == 0)
			continue;
		snprintf(file, sizeof(file), "%s/%s", path, de->d_name);
		if (unlink(file) != 0)
			pg_fatal("could not remove file \"%s\": %m", file);
	}
	closedir(dir);
	if (rmdir(path) != 0)
		pg_fatal("could not remove directory \"%s\": %m", path);
}

/*
 * Reads the promotion's keys from the source's timeline in the archive, for
 * a source that recycled the segment holding them.  The target's
 * restore_command points at that archive: the rewound target replays the
 * same WAL through it.
 */
static void
read_rewind_keys_from_archive(OrioledbKeyMap *map, PGconn *conn,
							  const char *switchpoint,
							  const char *datadir_target,
							  const char *restoreCommand)
{
	const char *params[1] = {switchpoint};
	PGresult   *res;
	ArchivePageReadPrivate private;
	XLogReaderState *reader;
	char		dir[MAXPGPATH];
	char		waldir[MAXPGPATH];

	res = PQexecParams(conn,
					   "SELECT public.orioledb_pg_rewind_divergence_timeline($1::pg_lsn)",
					   1, NULL, params, NULL, NULL, 0);
	if (PQresultStatus(res) != PGRES_TUPLES_OK)
		pg_fatal("could not get the timeline of the divergence point %s "
				 "from the source server: %s",
				 switchpoint, PQresultErrorMessage(res));
	if (PQntuples(res) != 1 || PQgetisnull(res, 0, 0))
	{
		PQclear(res);
		return;
	}
	private.tli = (TimeLineID) strtoul(PQgetvalue(res, 0, 0), NULL, 10);
	PQclear(res);
	private.restoreCommand = restoreCommand;
	private.fd = -1;
	private.segno = 0;

	snprintf(dir, sizeof(dir), "%s/orioledb_data/pg_rewind_archive",
			 datadir_target);
	snprintf(waldir, sizeof(waldir), "%s/" XLOGDIR, dir);
	remove_dir(waldir);
	remove_dir(dir);
	if (mkdir(dir, pg_dir_create_mode) != 0 ||
		mkdir(waldir, pg_dir_create_mode) != 0)
		pg_fatal("could not create directory \"%s\": %m", waldir);

	reader = XLogReaderAllocate(WalSegSz, dir,
								XL_ROUTINE(.page_read = &archive_page_read),
								&private);
	if (reader == NULL)
		pg_fatal("out of memory while allocating a WAL reading processor");
	XLogBeginRead(reader, map->divergerec);
	if (map->rewind_keys != NULL)
		resetStringInfo(map->rewind_keys);
	while (!map->rewind_keys_found)
	{
		char	   *errormsg;

		if (XLogReadRecord(reader, &errormsg) == NULL)
			break;
		if (XLogRecGetRmid(reader) == ORIOLEDB_RMGR_ID &&
			(XLogRecGetInfo(reader) & ~XLR_INFO_MASK) == ORIOLEDB_XLOG_REWIND_KEYS)
			extract_rewind_keys(reader, map, "the archive");
	}
	XLogReaderFree(reader);
	if (private.fd >= 0)
		close(private.fd);
	remove_dir(waldir);
	remove_dir(dir);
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
 * logs the keys of the rows it rolled back to WAL right after the switchpoint.
 * It is usually the source's, so ask the source server to read them.  It is
 * the target's when a promoted standby is rewound back into its old primary:
 * extract_rewind_keys() takes them from the target's WAL then.
 */
static void
add_divergence_rewind_keys(OrioledbKeyMap *map, PGconn *conn,
						   const char *datadir_target,
						   const char *restoreCommand)
{
	char		switchpoint[32];
	const char *params[1];
	PGresult   *res;

	snprintf(switchpoint, sizeof(switchpoint), "%X/%X",
			 LSN_FORMAT_ARGS(map->divergerec));
	params[0] = switchpoint;

	if (libpq_is_orioledb_installed(conn, false))
	{
		res = PQexecParams(conn,
						   "SELECT public.orioledb_pg_rewind_divergence_keys($1::pg_lsn)",
						   1, NULL, params, NULL, NULL, 1);
		if (PQresultStatus(res) != PGRES_TUPLES_OK)
		{
			char	   *error = pg_strdup(PQresultErrorMessage(res));

			PQclear(res);
			if (restoreCommand == NULL)
			{
				pg_log_error("could not read the OrioleDB rewind keys of the divergence point %s "
							 "from the source server: %s", switchpoint, error);
				pg_log_error_hint("If the source's WAL is archived, use --restore-target-wal "
								  "to read the keys from the archive.");
				exit(1);
			}
			read_rewind_keys_from_archive(map, conn, switchpoint,
										  datadir_target, restoreCommand);
			if (!map->rewind_keys_found)
				pg_fatal("could not read the OrioleDB rewind keys of the divergence point %s "
						 "from the source server (%s) nor from the archive",
						 switchpoint, error);
			pg_free(error);
			return;
		}
		if (PQntuples(res) == 1 && !PQgetisnull(res, 0, 0))
		{
			char	   *keys = PQgetvalue(res, 0, 0);
			int			nkeys;

			nkeys = add_rewind_key_entries(map, keys,
										   keys + PQgetlength(res, 0, 0),
										   "OrioleDB rewind keys of the source");
			map->rewind_keys_found = true;
			pg_log_info("added %d keys of rows rolled back at the divergence point, "
						"found on the source", nkeys);
		}
		PQclear(res);
	}

	if (!map->rewind_keys_found &&
		target_promoted_at(datadir_target, map->divergerec))
	{
		pg_log_error("the target server was promoted at divergence point %s, "
					 "but its promotion did not log the OrioleDB rewind keys",
					 switchpoint);
		pg_log_error_detail("The promotion was interrupted before the keys were flushed.");
		pg_log_error_hint("Make a fresh copy of the source instead of using pg_rewind.");
		exit(1);
	}
	if (!map->rewind_keys_found)
		pg_fatal("neither source nor target server has the OrioleDB rewind keys "
				 "for divergence point %s", switchpoint);
}

static bool
is_o_indices_tree(OrioledbTreeKey *tree_key)
{
	return tree_key->datoid == SYS_TREES_DATOID &&
		tree_key->reloid == SYS_TREES_O_INDICES;
}

/*
 * Remembers an entry of SYS_TREES_O_INDICES, the tree of map->tree_key, whose
 * index the target may have dropped: its chunk 0 is deleted.  An update of
 * an entry deletes only the chunks past its new length, never chunk 0.
 */
static void
remember_deleted_index(OrioledbKeyMap *map, char *data, uint32 len)
{
	OIndexChunkKey ix_key;

	if (!is_o_indices_tree(&map->tree_key) || len < sizeof(OIndexChunkKey))
		return;

	memcpy(&ix_key, data, sizeof(OIndexChunkKey));
	if (ix_key.chunknum != 0)
		return;

	if (map->ndeleted_indices == map->deleted_indices_allocated)
	{
		map->deleted_indices_allocated *= 2;
		map->deleted_indices = repalloc(map->deleted_indices,
										sizeof(OIndexChunkKey) *
										map->deleted_indices_allocated);
	}
	map->deleted_indices[map->ndeleted_indices++] = ix_key;
}

/*
 * Appends to every SYS_TREES_O_INDICES key whether its index may still exist
 * on the target: not if the target's WAL deletes an entry of that index.
 * Then the source sends the whole tree.  That is a superset when the index
 * does exist on the target (the deletion was rolled back, or the entry was
 * written again): the target upserts the source's rows.
 */
static void
mark_target_indices(OrioledbKeyMap *map)
{
	int			i;

	for (i = 0; i < map->ntrees; i++)
	{
		OrioledbTree *tree = &map->trees[i];
		uint32		j;

		if (!is_o_indices_tree(&tree->tree_key))
			continue;

		for (j = 0; j < tree->nkeys; j++)
		{
			OrioledbKey *key = tree->keys[j];
			OrioledbKey *marked;
			OIndexChunkKey ix_key;
			uint8		exists = true;
			int			k;

			if (key->dataLength < sizeof(OIndexChunkKey))
				pg_fatal("invalid OrioleDB index entry key of length %u",
						 key->dataLength);
			memcpy(&ix_key, key->data, sizeof(OIndexChunkKey));
			for (k = 0; k < map->ndeleted_indices; k++)
			{
				OIndexChunkKey *deleted = &map->deleted_indices[k];

				if (deleted->type == ix_key.type &&
					memcmp(&deleted->oids, &ix_key.oids, sizeof(ORelOids)) == 0)
				{
					exists = false;
					break;
				}
			}

			marked = palloc0(offsetof(OrioledbKey, data) + key->dataLength + 1);
			marked->tupleFormatFlags = key->tupleFormatFlags;
			marked->dataLength = key->dataLength + 1;
			memcpy(marked->data, key->data, key->dataLength);
			marked->data[key->dataLength] = (char) exists;
			pfree(key);
			tree->keys[j] = marked;
		}
	}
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
				if (orioledb_map->fill_map && rec->type == WAL_REC_DELETE)
					remember_deleted_index(orioledb_map,
										   rec->u.modify.t1.data,
										   rec->u.modify.len1);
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
	OrioledbKeyMap *map = (OrioledbKeyMap *) arg;
	uint8		info = XLogRecGetInfo(record) & ~XLR_INFO_MASK;

	if (rmid == RM_XLOG_ID && record->ReadRecPtr == map->startpoint &&
		(info == XLOG_CHECKPOINT_SHUTDOWN || info == XLOG_CHECKPOINT_ONLINE))
	{
		CheckPoint	checkpoint;

		memcpy(&checkpoint, XLogRecGetData(record), sizeof(CheckPoint));
		map->startRedo = checkpoint.redo;
	}
	else if (rmid == ORIOLEDB_RMGR_ID &&
			 (XLogRecGetInfo(record) & ~XLR_INFO_MASK) == ORIOLEDB_XLOG_REWIND_KEYS)
		extract_rewind_keys(record, (OrioledbKeyMap *) arg, "the target's WAL");
	/* Only containers carry changes */
	else if (rmid == ORIOLEDB_RMGR_ID &&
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
	uint32		targetCheckpointNumber;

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
	targetLastXid = read_target_last_xid(datadir_target,
										 &targetCheckpointNumber);
	pg_log_debug("target lastXid from control file: %lu",
				 (unsigned long) targetLastXid);

	orioledb_map->fill_map = true;
	orioledb_map->divergerec = divergerec;
	orioledb_map->startpoint = startpoint;
	SimpleXLogRead(datadir_target, startpoint, tliIndex, endpoint,
				   restoreCommand, extract_row_info, orioledb_map);
	if (XLogRecPtrIsInvalid(orioledb_map->startRedo))
		pg_fatal("could not read the last common checkpoint record at %X/%X",
				 LSN_FORMAT_ARGS(startpoint));
	add_divergence_rewind_keys(orioledb_map, source_conn, datadir_target,
							   restoreCommand);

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
							 source_conn, startpoint, orioledb_map->startRedo,
							 orioledb_map->divXid, targetCheckpointNumber);
	free_orioledb_key_map(orioledb_map);
	PQfinish(source_conn);

	extensions_exclude_add((char **) orioledb_exclude_dir_contents);
}
