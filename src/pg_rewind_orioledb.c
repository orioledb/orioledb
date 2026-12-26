/*-------------------------------------------------------------------------
 *
 * pg_rewind_orioledb.c
 *		OrioleDB plugin of pg_rewind.
 *
 * pg_rewind copies the blocks the target changed after the divergence point.
 * OrioleDB files are not made of such blocks, so the plugin rewinds rows
 * instead: it collects the keys of the rows the target's WAL changes since
 * the last common checkpoint, asks the source for its versions of these rows
 * and leaves them in the target's orioledb_data/rewind file, which the target
 * applies at startup, see replay_rewind().
 *
 * Copyright (c) 2026, Oriole DB Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/pg_rewind_orioledb.c
 *
 *-------------------------------------------------------------------------
 */
#include <dirent.h>
#include <limits.h>
#include <sys/stat.h>
#include <unistd.h>

#include "postgres_fe.h"
#include "postgres.h"			/* Still needed for headers below to use Datum */

#include "orioledb_types.h"

#include "catalog/sys_trees_defs.h"
#include "checkpoint/control.h"
#include "recovery/pg_rewind_format.h"
#include "recovery/wal_reader.h"

#include "access/rmgr.h"
#include "access/transam.h"
#include "access/xlog_internal.h"
#include "access/xlogreader.h"
#include "catalog/pg_class_d.h"
#include "catalog/pg_control.h"
#include "catalog/pg_type_d.h"
#include "common/connect.h"
#include "common/file_perm.h"
#include "common/hashfn.h"
#include "common/logging.h"
#include "common/relpath.h"
#include "fe_utils/archive.h"
#include "fe_utils/string_utils.h"
#include "fmgr.h"
#include "libpq-fe.h"
#include "pqexpbuffer.h"
#include "pg_rewind_ext.h"
#include "replication/message.h"
#include "varatt.h"

/* Kept in the target hint, never uploaded as a source lookup key. */
#define REWIND_KEY_LOCAL_OLD_ROW (1 << 7)

/* Probe sparse changes without letting old row images dominate memory. */
#define REWIND_OLD_ROW_BUFFER_LIMIT (64 * 1024 * 1024)

typedef struct OrioledbKey
{
	uint8		flags;			/* REWIND_KEY_* */
	uint8		tupleFormatFlags;
	bool		repeated;		/* exact WAL image occurred more than once */
	uint32		dataLength;
	char		data[FLEXIBLE_ARRAY_MEMBER];
} OrioledbKey;

/*
 * The distinct keys of a tree.  A row changed many times leaves one entry per
 * distinct image of it in the WAL: the plugin cannot make keys of whole tuples
 * (it has no tuple descriptors), so only equal bytes are recognized as
 * duplicates, the source does the rest.
 */
typedef struct OrioledbKeyEntry
{
	OrioledbKey *key;
	uint32		hash;
	char		status;
} OrioledbKeyEntry;

static inline uint32
orioledb_key_hash(const OrioledbKey *key)
{
	uint32		hash = 2166136261u ^ key->flags;
	uint32		i;

	/* FNV-1a: pg_rewind does not export hash_bytes() */
	hash = (hash * 16777619u) ^ key->tupleFormatFlags;
	for (i = 0; i < key->dataLength; i++)
		hash = (hash * 16777619u) ^ (uint8) key->data[i];
	return murmurhash32(hash);
}

static inline bool
orioledb_key_equal(const OrioledbKey *a, const OrioledbKey *b)
{
	return a->flags == b->flags &&
		a->tupleFormatFlags == b->tupleFormatFlags &&
		a->dataLength == b->dataLength &&
		memcmp(a->data, b->data, a->dataLength) == 0;
}

#define SH_PREFIX		keyset
#define SH_ELEMENT_TYPE	OrioledbKeyEntry
#define SH_KEY_TYPE		OrioledbKey *
#define SH_KEY			key
#define SH_HASH_KEY(tb, key)	orioledb_key_hash(key)
#define SH_EQUAL(tb, a, b)		orioledb_key_equal(a, b)
#define SH_STORE_HASH
#define SH_GET_HASH(tb, a)		(a)->hash
#define SH_SCOPE		static inline
#define SH_RAW_ALLOCATOR	pg_malloc0
#define SH_DECLARE
#define SH_DEFINE
#include "lib/simplehash.h"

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
	keyset_hash *keyset;

	/*
	 * What the target's WAL does to the rows of a table, for the scan hints:
	 * which old index entries can be probed and which columns were changed by
	 * partial updates, all in one version of the table.
	 */
	bool		has_scan_hint_version;
	uint64		old_row_bytes;
	bool		has_covered_deletes;
	bool		has_uncovered_deletes;
	bool		unknown_changes;
	uint32		table_version;
	uint64		changed_leaf_attrs;

	/* lengths of the leaf fields at table_version, once the source told them */
	bool		attlens_asked;
	int			nattlens;
	int16	   *attlens;
} OrioledbTree;

typedef struct OrioledbKeyMap
{
	int			ntrees;
	int			allocated;
	OXid		divXid;

	/* Smallest OXid named in the common WAL since the common checkpoint. */
	OXid		minCommonXid;
	OrioledbTree *trees;
	bool		fill_map;

	/*
	 * Whether the target may skip the walk of the secondary indexes whose
	 * deleted entries it can find without it, see rewind_freeze_secondary().
	 * The walk is for the entries of the transactions whose oxids the
	 * source's WAL gives to other transactions, or finishes another way: the
	 * ones the target ran after the divergence point, all in the WAL we scan,
	 * and the ones in progress at the divergence point, whose rows are the
	 * rollback keys.  The scan hints name the tables where we know the old
	 * rows or the columns partial updates changed, and whose rollback keys
	 * only name fresh inserts.  A transaction that finished before the
	 * divergence point is the same on both servers, so are the entries it
	 * deleted, before the last common checkpoint as well as after it.
	 */
	bool		can_skip_secondary_scans;

	/* The open metadata WAL window and the table named by its catalog rows. */
	OXid		meta_lock_oxid;
	Oid			meta_datoid;
	Oid			meta_reloid;
	bool		meta_indices_unscoped;

	/* The most recent scoped TRUNCATE and tables affected by metadata WAL. */
	OXid		truncate_oxid;
	OrioledbTreeKey truncate_scope;
	OrioledbTreeKey *metadata_tables;
	int			nmetadata_tables;
	int			metadata_tables_allocated;

	OrioledbTreeKey tree_key;
	uint32		wal_table_version;	/* from the current relation record */
	uint64		old_row_bytes;

	/* the source, to ask for what the WAL scan needs to know */
	PGconn	   *source_conn;
	const char *schema;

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
	XLogRecPtr	chkptrec;
	XLogRecPtr	chkptredo;

	/*
	 * The payloads of the ORIOLEDB_XLOG_REWIND_KEYS records of the set being
	 * read, each in its own buffer: the set may be bigger than one could be.
	 */
	StringInfo *rewind_keys;
	int			nrewind_keys;
	int			rewind_keys_allocated;
	bool		rewind_keys_found;
	OXid	   *source_oxids;
	size_t		nsource_oxids;
	size_t		source_oxids_allocated;

	/* The start of the target's WAL record being read */
	XLogRecPtr	cur_lsn;

	/*
	 * Trees the target created after the divergence point, by their oids, see
	 * mark_target_created().
	 */
	ORelOids   *created;
	int			ncreated;
	int			created_allocated;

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
static bool tree_has_scan_hint(const OrioledbTree *tree);
static bool is_o_indices_tree(OrioledbTreeKey *tree_key);
static void mark_target_indices(OrioledbKeyMap *map);
static void remember_deleted_index(OrioledbKeyMap *map, char *data,
								   uint32 len);
static void remember_created_tree(OrioledbKeyMap *map, char *data,
								  uint32 len);
static void mark_target_created(OrioledbKeyMap *map);

/* pg_rewind's --dry-run */
extern bool dry_run;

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
	result->minCommonXid = InvalidOXid;
	result->meta_lock_oxid = InvalidOXid;
	result->truncate_oxid = InvalidOXid;
	result->fill_map = false;
	result->divergerec = InvalidXLogRecPtr;
	result->chkptrec = InvalidXLogRecPtr;
	result->chkptredo = InvalidXLogRecPtr;
	result->rewind_keys = NULL;
	result->nrewind_keys = 0;
	result->rewind_keys_allocated = 0;
	result->rewind_keys_found = false;
	result->cur_lsn = InvalidXLogRecPtr;
	result->created = NULL;
	result->ncreated = 0;
	result->created_allocated = 0;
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
	memset(tree, 0, sizeof(*tree));
	tree->tree_key = tree_key;
	tree->allocated = 8;
	tree->nkeys = 0;
	tree->keys = palloc0(sizeof(OrioledbKey *) * tree->allocated);
}

static OrioledbKey *
create_orioledb_key(uint8 flags, size_t dataLength, char data[],
					uint8 tupleFormatFlags)
{
	OrioledbKey *result = palloc0(offsetof(OrioledbKey, data) + dataLength);

	result->flags = flags;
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
		if (tree->keyset)
			keyset_destroy(tree->keyset);
		if (tree->attlens)
			pfree(tree->attlens);
	}
	pfree(map->trees);
	pg_free(map->metadata_tables);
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
				sizeof(OrioledbTree) * (map->ntrees - 1 - insert_index));
	}
	fill_orioledb_tree(&map->trees[insert_index], tree_key);
}

static OrioledbTree *
orioledb_key_map_current_tree(OrioledbKeyMap *map)
{
	OrioledbTree *tree = bsearch(&map->tree_key, map->trees, map->ntrees,
								 sizeof(OrioledbTree), orioledb_key_cmp);

	Assert(tree != NULL);
	return tree;
}

static void
orioledb_key_map_add_key(OrioledbKeyMap *map, OrioledbKey *key)
{
	orioledb_tree_add(orioledb_key_map_current_tree(map), key);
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
		if (map->can_skip_secondary_scans && tree_has_scan_hint(&map->trees[i]))
			pg_log_debug("(%d, %d, %d, %d): rows were only inserted, deleted and updated in the columns of mask %llx",
						 key->type, key->datoid, key->reloid, key->relnode,
						 (unsigned long long) map->trees[i].changed_leaf_attrs);
	}
}

/* Adds the key to the tree, or frees it if the tree already has it */
static void
orioledb_tree_add(OrioledbTree *tree, OrioledbKey *key)
{
	OrioledbKeyEntry *entry;
	bool		found;

	if (tree->keyset == NULL)
		tree->keyset = keyset_create(64, NULL);
	entry = keyset_insert(tree->keyset, key, &found);
	if (found)
	{
		entry->key->repeated = true;
		pfree(key);
		return;
	}

	if (key->flags & REWIND_KEY_LOCAL_OLD_ROW)
		tree->old_row_bytes += sizeof(key->dataLength) +
			sizeof(key->tupleFormatFlags) + key->dataLength;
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
appendHton32StringInfo(StringInfo str, uint32 data)
{
	uint32		u32data = pg_hton32(data);

	appendBinaryStringInfoNT(str, (const char *) &u32data, sizeof(u32data));
}

/*
 * Sends a row of the target's keys to the source: the tree, the number of
 * keys and the keys, see orioledb_pg_rewind_add_keys().
 */
static void
send_key_row(PGconn *connection, const char *schema,
			 OrioledbTreeKey *tree_key, uint32 nkeys, StringInfo keys)
{
	static const Oid types[7] = {INT4OID, OIDOID, OIDOID, OIDOID, OIDOID,
	INT4OID, BYTEAOID};
	static const int formats[7] = {1, 1, 1, 1, 1, 1, 1};
	uint32		numbers[6];
	const char *values[7];
	int			lengths[7];
	char		query[NAMEDATALEN * 2 + 128];
	PGresult   *res;
	int			i;

	numbers[0] = pg_hton32((uint32) tree_key->type);
	numbers[1] = pg_hton32(tree_key->datoid);
	numbers[2] = pg_hton32(tree_key->reloid);
	numbers[3] = pg_hton32(tree_key->relnode);
	numbers[4] = pg_hton32(tree_key->spcoid);
	numbers[5] = pg_hton32(nkeys);
	for (i = 0; i < 6; i++)
	{
		values[i] = (const char *) &numbers[i];
		lengths[i] = sizeof(uint32);
	}
	values[6] = keys->data;
	lengths[6] = keys->len;

	snprintf(query, sizeof(query),
			 "SELECT %s.orioledb_pg_rewind_add_keys($1, $2, $3, $4, $5, $6, $7)",
			 schema);
	res = PQexecParams(connection, query, 7, types, values, lengths, formats,
					   0);
	if (PQresultStatus(res) != PGRES_TUPLES_OK)
		pg_fatal("could not send the target's keys to the source server: %s",
				 PQresultErrorMessage(res));
	PQclear(res);
}

static int
compare_oxids(const void *a, const void *b)
{
	OXid		left = *(const OXid *) a;
	OXid		right = *(const OXid *) b;

	return (left > right) - (left < right);
}

/*
 * Sends the distinct common-history transactions, before any tree keys: the
 * source refuses the rewind while one of them is still open there.
 */
static void
send_source_oxids(PGconn *connection, const char *schema, OrioledbKeyMap *map)
{
	OrioledbTreeKey row = {.type = REWIND_CHECK_OXIDS_TYPE};
	StringInfoData data;
	size_t		i;

	if (map->nsource_oxids == 0)
		return;
	qsort(map->source_oxids, map->nsource_oxids, sizeof(OXid), compare_oxids);
	initStringInfo(&data);
	for (i = 0; i < map->nsource_oxids; i++)
	{
		uint64		oxid;

		if (i > 0 && map->source_oxids[i] == map->source_oxids[i - 1])
			continue;
		if (data.len == REWIND_KEYS_ROW_SIZE)
		{
			send_key_row(connection, schema, &row, data.len / sizeof(oxid),
						 &data);
			resetStringInfo(&data);
		}
		oxid = pg_hton64(map->source_oxids[i]);
		appendBinaryStringInfoNT(&data, (const char *) &oxid, sizeof(oxid));
	}
	send_key_row(connection, schema, &row, data.len / sizeof(uint64), &data);
	pfree(data.data);
}

/*
 * Sends the keys of a tree, as many rows as needed for every row to fit a
 * bytea.  The source takes consecutive rows of a tree as one and uses the
 * order of the first occurrence of each key.
 */
static void
send_tree(PGconn *connection, const char *schema, OrioledbTree *tree)
{
	StringInfoData keys;
	uint32		nkeys = 0;
	uint32		j;

	if (tree->nkeys == 0)
		return;

	pg_log_debug("send_tree: (%u %u %u): nkeys: %d",
				 tree->tree_key.datoid,
				 tree->tree_key.reloid,
				 tree->tree_key.relnode,
				 tree->nkeys);
	initStringInfo(&keys);
	for (j = 0; j < tree->nkeys; j++)
	{
		OrioledbKey *key = tree->keys[j];
		uint8		flags = key->flags;

		if (flags & REWIND_KEY_LOCAL_OLD_ROW)
			continue;

		if (nkeys > 0 &&
			keys.len + REWIND_KEY_HEADER_SIZE + key->dataLength >
			REWIND_KEYS_ROW_SIZE)
		{
			send_key_row(connection, schema, &tree->tree_key, nkeys, &keys);
			resetStringInfo(&keys);
			nkeys = 0;
		}
		if (!key->repeated && (flags & (REWIND_KEY_DELETED | REWIND_KEY_INSERTED)))
			flags |= REWIND_KEY_SINGLE_CHANGE;
		appendStringInfoChar(&keys, flags);
		appendStringInfoChar(&keys, key->tupleFormatFlags);
		appendHton32StringInfo(&keys, key->dataLength);
		appendBinaryStringInfoNT(&keys, key->data, key->dataLength);
		nkeys++;
	}
	send_key_row(connection, schema, &tree->tree_key, nkeys, &keys);
	pfree(keys.data);
}

typedef struct TargetTree
{
	uint32		datoid;
	uint32		relnode;
} TargetTree;

typedef struct TargetTrees
{
	TargetTree *trees;
	size_t		ntrees;
	size_t		allocated;
} TargetTrees;

static int
target_tree_cmp(const void *a, const void *b)
{
	const TargetTree *ta = (const TargetTree *) a;
	const TargetTree *tb = (const TargetTree *) b;

	if (ta->datoid != tb->datoid)
		return ta->datoid < tb->datoid ? -1 : 1;
	if (ta->relnode != tb->relnode)
		return ta->relnode < tb->relnode ? -1 : 1;
	return 0;
}

/* Parses a decimal OID that starts the name, or returns false */
static bool
parse_name_oid(const char *name, uint32 *oid, char **end)
{
	unsigned long value;

	if (*name < '0' || *name > '9')
		return false;
	errno = 0;
	value = strtoul(name, end, 10);
	if (errno != 0 || value == 0 || value > PG_UINT32_MAX)
		return false;
	*oid = (uint32) value;
	return true;
}

/*
 * Adds the trees that have files in prefix/<datoid>/: a tree's files are
 * named by its relnode, followed by '.', '-' or nothing.
 */
static void
collect_target_trees(const char *prefix, TargetTrees *result)
{
	DIR		   *dir;
	struct dirent *de;

	dir = opendir(prefix);
	if (dir == NULL)
	{
		if (errno == ENOENT)
			return;
		pg_fatal("could not open directory \"%s\": %m", prefix);
	}
	while (errno = 0, (de = readdir(dir)) != NULL)
	{
		char		path[MAXPGPATH];
		uint32		datoid;
		char	   *end;
		DIR		   *dbdir;
		struct dirent *file;

		if (!parse_name_oid(de->d_name, &datoid, &end) || *end != '\0')
			continue;
		snprintf(path, sizeof(path), "%s/%s", prefix, de->d_name);
		dbdir = opendir(path);
		if (dbdir == NULL)
		{
			if (errno == ENOTDIR || errno == ENOENT)
				continue;
			pg_fatal("could not open directory \"%s\": %m", path);
		}
		while (errno = 0, (file = readdir(dbdir)) != NULL)
		{
			uint32		relnode;

			if (!parse_name_oid(file->d_name, &relnode, &end) ||
				(*end != '\0' && *end != '.' && *end != '-'))
				continue;
			if (result->ntrees == result->allocated)
			{
				result->allocated = result->allocated ? result->allocated * 2 : 64;
				result->trees = pg_realloc(result->trees,
										   sizeof(TargetTree) * result->allocated);
			}
			result->trees[result->ntrees].datoid = datoid;
			result->trees[result->ntrees].relnode = relnode;
			result->ntrees++;
		}
		if (errno != 0)
			pg_fatal("could not read directory \"%s\": %m", path);
		closedir(dbdir);
	}
	if (errno != 0)
		pg_fatal("could not read directory \"%s\": %m", prefix);
	closedir(dir);
}

static void
append_target_trees_header(StringInfo data, OrioledbKeyMap *map)
{
	uint64		since = pg_hton64(map->chkptredo);

	appendBinaryStringInfoNT(data, (const char *) &since, sizeof(since));
}

/*
 * Sends the trees the target has files of, see REWIND_TARGET_TREES_TYPE.
 * The target shut down cleanly, so every tree it has is checkpointed to its
 * files.  The trees the target created after the divergence point are left
 * out: it removes them, see mark_target_created().
 */
static void
send_target_trees(PGconn *connection, const char *schema,
				  OrioledbKeyMap *map, const char *datadir)
{
	OrioledbTreeKey row = {.type = REWIND_TARGET_TREES_TYPE};
	TargetTrees trees = {0};
	StringInfoData data;
	char		path[MAXPGPATH];
	DIR		   *dir;
	struct dirent *de;
	uint32		nrows = 0;
	uint32		total = 0;
	size_t		i;

	snprintf(path, sizeof(path), "%s/orioledb_data", datadir);
	collect_target_trees(path, &trees);

	snprintf(path, sizeof(path), "%s/pg_tblspc", datadir);
	dir = opendir(path);
	if (dir == NULL)
		pg_fatal("could not open directory \"%s\": %m", path);
	while (errno = 0, (de = readdir(dir)) != NULL)
	{
		char		prefix[MAXPGPATH];
		uint32		spcoid;
		char	   *end;

		if (!parse_name_oid(de->d_name, &spcoid, &end) || *end != '\0')
			continue;
		snprintf(prefix, sizeof(prefix), "%s/%s/%s/orioledb_data", path,
				 de->d_name, TABLESPACE_VERSION_DIRECTORY);
		collect_target_trees(prefix, &trees);
	}
	if (errno != 0)
		pg_fatal("could not read directory \"%s\": %m", path);
	closedir(dir);

	if (trees.ntrees > 0)
		qsort(trees.trees, trees.ntrees, sizeof(TargetTree), target_tree_cmp);

	initStringInfo(&data);
	for (i = 0; i < trees.ntrees; i++)
	{
		TargetTree *tree = &trees.trees[i];
		bool		created = false;
		int			k;

		if (i > 0 && target_tree_cmp(tree, &trees.trees[i - 1]) == 0)
			continue;
		for (k = 0; k < map->ncreated && !created; k++)
			created = map->created[k].datoid == tree->datoid &&
				map->created[k].relnode == tree->relnode;
		if (created)
			continue;
		if (data.len + 2 * sizeof(uint32) > REWIND_KEYS_ROW_SIZE)
		{
			send_key_row(connection, schema, &row, nrows, &data);
			resetStringInfo(&data);
			nrows = 0;
		}
		if (data.len == 0)
			append_target_trees_header(&data, map);
		appendHton32StringInfo(&data, tree->datoid);
		appendHton32StringInfo(&data, tree->relnode);
		nrows++;
		total++;
	}
	if (data.len == 0)
		append_target_trees_header(&data, map);
	pg_log_debug("the target has the files of %u trees", total);
	send_key_row(connection, schema, &row, nrows, &data);
	pfree(data.data);
	pg_free(trees.trees);
}

/* Sends the keys of the map to the source */
static void
libpq_send_key_map(PGconn *connection, const char *schema,
				   OrioledbKeyMap *map, const char *datadir)
{
	int			i;

	send_source_oxids(connection, schema, map);
	send_target_trees(connection, schema, map, datadir);
	for (i = 0; i < map->ntrees; i++)
		send_tree(connection, schema, &map->trees[i]);
}

/* Writes to the rewind file, adding to its CRC */
static void
write_rewind_file(int fd, const char *path, const void *buf, size_t nbyte,
				  pg_crc32c *crc)
{
	const char *p = (const char *) buf;
	size_t		writeleft = nbyte;

	COMP_CRC32C(*crc, buf, nbyte);
	while (writeleft > 0)
	{
		ssize_t		writelen;

		errno = 0;
		writelen = write(fd, p, writeleft);
		if (writelen < 0)
		{
			if (errno == EINTR)
				continue;
			/* if write didn't set errno, assume problem is no disk space */
			if (errno == 0)
				errno = ENOSPC;
			pg_fatal("could not write file \"%s\": %m", path);
		}
		p += writelen;
		writeleft -= writelen;
	}
}

/*
 * Copies the answer of the source to the rewind file as it comes: the rows of
 * one bytea column in the binary COPY format, see
 * orioledb_pg_rewind_new_row_versions().  Fails unless the whole answer came
 * and the command completed.
 */
static void
libpq_copy_out_to_file(PGconn *connection, const char *query, int fd,
					   const char *path, pg_crc32c *crc)
{
	const size_t header_size = sizeof(copy_header) + 2 * sizeof(uint32);
	PGresult   *res;
	StringInfoData pending;
	bool		header_done = false;
	bool		trailer_done = false;
	char	   *copybuf = NULL;
	int			len;

	res = PQexec(connection, query);
	if (PQresultStatus(res) != PGRES_COPY_OUT)
		pg_fatal("could not receive COPY data: %s", PQresultErrorMessage(res));
	PQclear(res);

	initStringInfo(&pending);
	while ((len = PQgetCopyData(connection, &copybuf, 0)) > 0)
	{
		int			pos = 0;

		appendBinaryStringInfoNT(&pending, copybuf, len);
		PQfreemem(copybuf);
		copybuf = NULL;

		while (!trailer_done)
		{
			char	   *ptr = pending.data + pos;
			int			avail = pending.len - pos;
			int16		nfields;
			int32		field_len;

			if (!header_done)
			{
				uint32		ext_len;

				if (avail < (int) header_size)
					break;
				if (memcmp(ptr, copy_header, sizeof(copy_header)) != 0)
					pg_fatal("invalid COPY header from the source server");
				memcpy(&ext_len, ptr + sizeof(copy_header) + sizeof(uint32),
					   sizeof(ext_len));
				if (ext_len != 0)
					pg_fatal("unexpected COPY header extension from the source server");
				pos += header_size;
				header_done = true;
				continue;
			}
			if (avail < (int) sizeof(int16))
				break;
			memcpy(&nfields, ptr, sizeof(nfields));
			nfields = (int16) pg_ntoh16(nfields);
			if (nfields == -1)
			{
				pos += sizeof(int16);
				trailer_done = true;
				break;
			}
			if (nfields != 1)
				pg_fatal("unexpected number of columns %d from the source server",
						 nfields);
			if (avail < (int) (sizeof(int16) + sizeof(int32)))
				break;
			memcpy(&field_len, ptr + sizeof(int16), sizeof(field_len));
			field_len = (int32) pg_ntoh32(field_len);
			if (field_len < 0)
				pg_fatal("unexpected null from the source server");
			if (avail < (int) (sizeof(int16) + sizeof(int32)) + field_len)
				break;
			write_rewind_file(fd, path, ptr + sizeof(int16) + sizeof(int32),
							  field_len, crc);
			pos += sizeof(int16) + sizeof(int32) + field_len;
		}

		/* Keep the incomplete rest */
		if (pos > 0)
		{
			memmove(pending.data, pending.data + pos, pending.len - pos);
			pending.len -= pos;
		}
	}
	if (len == -2)
		pg_fatal("could not receive COPY data: %s",
				 PQerrorMessage(connection));

	res = PQgetResult(connection);
	if (PQresultStatus(res) != PGRES_COMMAND_OK)
		pg_fatal("could not get the new row versions from the source server: %s",
				 PQresultErrorMessage(res));
	PQclear(res);
	if (!trailer_done || pending.len != 0)
		pg_fatal("incomplete COPY data from the source server");
	pfree(pending.data);
}

/*
 * Returns the quoted schema of the OrioleDB extension in the database the
 * source connection is to.  The functions pg_rewind calls are there.
 */
static char *
libpq_orioledb_schema(PGconn *connection)
{
	PGresult   *res;
	char	   *schema;

	res = PQexec(connection,
				 "SELECT n.nspname FROM pg_catalog.pg_extension e "
				 "JOIN pg_catalog.pg_namespace n ON n.oid = e.extnamespace "
				 "WHERE e.extname = 'orioledb'");
	if (PQresultStatus(res) != PGRES_TUPLES_OK)
		pg_fatal("could not find the OrioleDB extension on the source server: %s",
				 PQresultErrorMessage(res));
	if (PQntuples(res) != 1)
	{
		pg_log_error("the OrioleDB extension is not installed in database \"%s\" "
					 "of the source server", PQdb(connection));
		pg_log_error_hint("Connect pg_rewind to a database where the extension is "
						  "created, with dbname in the connection string.");
		exit(1);
	}
	schema = PQescapeIdentifier(connection, PQgetvalue(res, 0, 0),
								strlen(PQgetvalue(res, 0, 0)));
	if (schema == NULL)
		pg_fatal("could not quote the schema of the OrioleDB extension: %s",
				 PQerrorMessage(connection));
	PQclear(res);
	return schema;
}

/*
 * Read the target's OrioleDB checkpoint number before pg_rewind copies the
 * source's control files. A missing control file leaves the number at zero.
 */
static uint32
read_target_checkpoint_number(const char *datadir_target)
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
		return 0;
	}

	if (read(fd, &control, sizeof(CheckpointControl)) != sizeof(CheckpointControl))
	{
		pg_log_debug("could not read orioledb control file \"%s\": %m", path);
		close(fd);
		return 0;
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
		return 0;
	}

	return control.lastCheckpointNumber;
}

static bool
tree_has_scan_hint(const OrioledbTree *tree)
{
	return tree->tree_key.type == oIndexInvalid && tree->nkeys > 0 &&
		!tree->unknown_changes;
}

static void
write_rewind_scan_hints(OrioledbKeyMap *map, int fd, const char *path,
						pg_crc32c *crc, uint32 version)
{
	uint32		count = 0;
	int			i;

	if (map->can_skip_secondary_scans)
	{
		for (i = 0; i < map->ntrees; i++)
			count += tree_has_scan_hint(&map->trees[i]);
	}
	write_rewind_file(fd, path, &count, sizeof(count), crc);
	if (count == 0)
		return;

	for (i = 0; i < map->ntrees; i++)
	{
		const OrioledbTree *tree = &map->trees[i];
		RewindScanHint hint;
		uint8		all_deletes_covered;

		if (!tree_has_scan_hint(tree))
			continue;

		memset(&hint, 0, sizeof(hint));
		hint.datoid = tree->tree_key.datoid;
		hint.reloid = tree->tree_key.reloid;
		hint.relnode = tree->tree_key.relnode;
		hint.spcoid = tree->tree_key.spcoid;
		hint.table_version = tree->has_scan_hint_version ? tree->table_version :
			O_TABLE_INVALID_VERSION;
		hint.changed_leaf_attrs = tree->changed_leaf_attrs;
		write_rewind_file(fd, path, &hint, sizeof(hint), crc);
		if (version == REWIND_FILE_LEGACY_VERSION)
			continue;

		all_deletes_covered = tree->has_covered_deletes && !tree->has_uncovered_deletes;
		write_rewind_file(fd, path, &all_deletes_covered, sizeof(all_deletes_covered), crc);
		write_rewind_file(fd, path, &tree->old_row_bytes,
						  sizeof(tree->old_row_bytes), crc);
		if (tree->old_row_bytes != 0)
		{
			for (uint32 j = 0; j < tree->nkeys; j++)
			{
				const OrioledbKey *row = tree->keys[j];

				if (!(row->flags & REWIND_KEY_LOCAL_OLD_ROW))
					continue;
				write_rewind_file(fd, path, &row->dataLength, sizeof(row->dataLength), crc);
				write_rewind_file(fd, path, &row->tupleFormatFlags, sizeof(row->tupleFormatFlags), crc);
				write_rewind_file(fd, path, row->data, row->dataLength, crc);
			}
		}
	}
}

/*
 * Asks the source for its version of the rows the map has the keys of, and
 * writes the rewind file into the target's orioledb_data, see
 * pg_rewind_format.h.
 */
static void
orioledb_process_row_map(OrioledbKeyMap *orioledb_map, const char *datadir,
						 PGconn *conn, const char *schema,
						 XLogRecPtr chkptrec, XLogRecPtr chkptredo,
						 OXid lastXid, uint32 checkpointNumber)
{
	int			fd = -1;
	char		path[MAXPGPATH] = "";
	char		final_path[MAXPGPATH];
	char	   *query;
	uint32		magic = REWIND_FILE_MAGIC;
	uint32		version = orioledb_map->old_row_bytes > 0 ?
		REWIND_FILE_VERSION : REWIND_FILE_LEGACY_VERSION;
	uint32		nwiped = orioledb_map->ncreated;
	pg_crc32c	crc;
	size_t		query_len;

	mark_target_indices(orioledb_map);

	pg_log_debug("Sending the target's keys to source");
	libpq_send_key_map(conn, schema, orioledb_map, datadir);

	/*
	 * Write the file under a temporary name and rename it, so that the target
	 * never has a partly written rewind file, e.g. when pg_rewind is killed
	 * while writing it.
	 */
	snprintf(path, sizeof(path), "%s/%s", datadir,
			 "orioledb_data/rewind.tmp");
	snprintf(final_path, sizeof(final_path), "%s/%s", datadir,
			 "orioledb_data/rewind");
	fd = open(path, O_WRONLY | O_CREAT | PG_BINARY | O_TRUNC,
			  pg_file_create_mode);
	if (fd < 0)
		pg_fatal("could not open target file \"%s\": %m", path);

	INIT_CRC32C(crc);
	write_rewind_file(fd, path, &magic, sizeof(magic), &crc);
	write_rewind_file(fd, path, &version, sizeof(version), &crc);
	write_rewind_file(fd, path, &chkptrec, sizeof(XLogRecPtr), &crc);
	write_rewind_file(fd, path, &lastXid, sizeof(OXid), &crc);
	write_rewind_file(fd, path, &checkpointNumber, sizeof(uint32), &crc);
	write_rewind_file(fd, path, &chkptredo, sizeof(XLogRecPtr), &crc);
	write_rewind_file(fd, path, &nwiped, sizeof(nwiped), &crc);
	if (nwiped > 0)
		write_rewind_file(fd, path, orioledb_map->created,
						  sizeof(ORelOids) * nwiped, &crc);

	write_rewind_scan_hints(orioledb_map, fd, path, &crc, version);

	pg_log_debug("Getting new versions of changed rows from source");
	query_len = strlen(schema) + 256;
	query = pg_malloc(query_len);
	snprintf(query, query_len,
			 "COPY (SELECT r FROM %s.orioledb_pg_rewind_new_row_versions() r) "
			 "TO STDOUT (FORMAT binary);",
			 schema);
	libpq_copy_out_to_file(conn, query, fd, path, &crc);
	pg_free(query);

	FIN_CRC32C(crc);
	if (write(fd, &crc, sizeof(crc)) != sizeof(crc))
	{
		if (errno == 0)
			errno = ENOSPC;
		pg_fatal("could not write file \"%s\": %m", path);
	}
	if (fsync(fd) != 0)
		pg_fatal("could not fsync target file \"%s\": %m", path);
	if (close(fd) != 0)
		pg_fatal("could not close target file \"%s\": %m", path);
	if (rename(path, final_path) != 0)
		pg_fatal("could not rename target file \"%s\" to \"%s\": %m",
				 path, final_path);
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
					   const char *what, bool from_target)
{
	int			nkeys = 0;

	while (ptr < end)
	{
		OrioledbTreeKey tree_key = {0};
		ORelOids	tree_oids;
		uint8		key_action;
		uint8		formatFlags;
		uint32		len;
		OXid		rolled_back_oxid;

		if (end - ptr < (ptrdiff_t) REWIND_KEY_ENTRY_HEADER_SIZE)
			pg_fatal("%s is truncated", what);

		rolled_back_oxid = read_ntoh64(&ptr);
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

		key_action = *(uint8 *) ptr;
		ptr += sizeof(uint8);
		formatFlags = *(uint8 *) ptr;
		ptr += sizeof(uint8);

		/* Get the length of key and check the rest of block.  */
		len = read_ntoh32(&ptr);
		if ((size_t) (end - ptr) < len)
			pg_fatal("%s is truncated", what);

		orioledb_key_map_add_tree(map, tree_key);
		map->tree_key = tree_key;
		orioledb_key_map_add_key(map,
								 create_orioledb_key(0, len, ptr, formatFlags));

		/*
		 * Changes before our scan can leave secondary tombstones. An insert
		 * that added a fresh primary tuple leaves none, but an update or
		 * delete of it would have its own rollback key.
		 */
		if (!IS_SYS_TREE_OIDS(tree_oids) && tree_key.type == oIndexInvalid)
		{
			if (key_action != REWIND_PROMOTION_KEY_INSERTED)
				orioledb_key_map_current_tree(map)->unknown_changes = true;
		}
		else
			map->can_skip_secondary_scans = false;

		if (from_target)
		{
			if (map->nsource_oxids == map->source_oxids_allocated)
			{
				map->source_oxids_allocated = map->source_oxids_allocated ?
					map->source_oxids_allocated * 2 : 64;
				map->source_oxids = pg_realloc_array(map->source_oxids, OXid,
													 map->source_oxids_allocated);
			}
			map->source_oxids[map->nsource_oxids++] = rolled_back_oxid;
		}

		/*
		 * A transaction open at the fork may have dropped the index on the
		 * target before the last common checkpoint, where the target's WAL
		 * scan does not look.
		 */
		if (key_action == REWIND_PROMOTION_KEY_DELETED)
			remember_deleted_index(map, ptr, len);
		ptr += len;
		nkeys++;
	}
	return nkeys;
}

static void
reset_rewind_keys(OrioledbKeyMap *map)
{
	int			i;

	for (i = 0; i < map->nrewind_keys; i++)
	{
		pfree(map->rewind_keys[i]->data);
		pfree(map->rewind_keys[i]);
	}
	map->nrewind_keys = 0;
}

/*
 * Handle ORIOLEDB_XLOG_REWIND_KEYS record of the target's WAL.  The records
 * of the promotion at the divergence point are put together here; this is the
 * promoted target case.  A promotion logs its keys in one or several records
 * after the switchpoint.  A set a crash cut short has no last record, and
 * nothing logs it again: the promotion has no keys.
 */
static void
extract_rewind_keys(OrioledbKeyMap *map, char *ptr, uint32 len,
					const char *where, bool from_target, int *source_nkeys)
{
	uint16		version;
	uint16		flags;
	XLogRecPtr	switchpoint;
	uint32		payload_len;
	OXid		xid_floor;

	if (len < 12)
		pg_fatal("truncated OrioleDB rewind keys WAL record in %s", where);
	version = read_ntoh16(&ptr);
	flags = read_ntoh16(&ptr);
	switchpoint = read_ntoh64(&ptr);
	if (switchpoint != map->divergerec || map->rewind_keys_found)
		return;
	if (version != REWIND_KEYS_WAL_VERSION || len < REWIND_KEYS_WAL_HEADER_SIZE)
		pg_fatal("OrioleDB rewind keys lack the OXid floor of the promotion at %X/%X",
				 LSN_FORMAT_ARGS(switchpoint));
	payload_len = read_ntoh32(&ptr);
	xid_floor = read_ntoh64(&ptr);
	if (payload_len != len - REWIND_KEYS_WAL_HEADER_SIZE ||
		xid_floor == 0 || !OXidIsValid(xid_floor))
		pg_fatal("invalid OrioleDB rewind keys WAL record in %s", where);

	if (flags & REWIND_KEYS_FIRST)
	{
		reset_rewind_keys(map);
		map->divXid = xid_floor;
	}
	else if (map->divXid != xid_floor)
		pg_fatal("inconsistent OXid floor in OrioleDB rewind keys in %s", where);

	/* The source has already checked that it returned a complete set. */
	if (source_nkeys != NULL)
	{
		*source_nkeys += add_rewind_key_entries(map, ptr, ptr + payload_len,
												"OrioleDB rewind keys of the source", false);
		map->rewind_keys_found = (flags & REWIND_KEYS_LAST) != 0;
		return;
	}
	if (map->nrewind_keys == map->rewind_keys_allocated)
	{
		map->rewind_keys_allocated = map->rewind_keys_allocated ?
			map->rewind_keys_allocated * 2 : 8;
		map->rewind_keys = map->rewind_keys ?
			repalloc(map->rewind_keys,
					 sizeof(StringInfo) * map->rewind_keys_allocated) :
			palloc(sizeof(StringInfo) * map->rewind_keys_allocated);
	}
	map->rewind_keys[map->nrewind_keys] = makeStringInfo();
	appendBinaryStringInfoNT(map->rewind_keys[map->nrewind_keys], ptr,
							 payload_len);
	map->nrewind_keys++;
	if (flags & REWIND_KEYS_LAST)
	{
		int			nkeys = 0;
		int			i;

		/* A record holds whole entries */
		for (i = 0; i < map->nrewind_keys; i++)
			nkeys += add_rewind_key_entries(map, map->rewind_keys[i]->data,
											map->rewind_keys[i]->data +
											map->rewind_keys[i]->len,
											"OrioleDB rewind keys", from_target);
		reset_rewind_keys(map);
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

/* Return the source timeline that starts at divergerec, if it has one. */
static TimeLineID
source_promotion_timeline(PGconn *conn, const char *schema, const char *divergerec)
{
	const char *params[1] = {divergerec};
	PGresult   *res;
	char		query[NAMEDATALEN * 2 + 128];
	TimeLineID	tli;

	snprintf(query, sizeof(query),
			 "SELECT %s.orioledb_pg_rewind_divergence_timeline($1::pg_catalog.pg_lsn)",
			 schema);
	res = PQexecParams(conn, query, 1, NULL, params, NULL, NULL, 0);
	if (PQresultStatus(res) != PGRES_TUPLES_OK)
		pg_fatal("could not get the timeline of the divergence point %s "
				 "from the source server: %s",
				 divergerec, PQresultErrorMessage(res));
	if (PQntuples(res) != 1 || PQgetisnull(res, 0, 0))
	{
		PQclear(res);
		return 0;
	}
	tli = (TimeLineID) strtoul(PQgetvalue(res, 0, 0), NULL, 10);
	PQclear(res);
	return tli;
}

/*
 * Reads the promotion's keys from the source's timeline in the archive, for
 * a source that recycled the segment holding them.  The target's
 * restore_command points at that archive: the rewound target replays the
 * same WAL through it.
 */
static void
read_rewind_keys_from_archive(OrioledbKeyMap *map, PGconn *conn,
							  const char *schema, const char *divergerec,
							  const char *datadir_target,
							  const char *restoreCommand)
{
	ArchivePageReadPrivate private;
	XLogReaderState *reader;
	char		dir[MAXPGPATH];
	char		waldir[MAXPGPATH];

	private.tli = source_promotion_timeline(conn, schema, divergerec);
	if (private.tli == 0)
		return;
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
	reset_rewind_keys(map);
	while (!map->rewind_keys_found)
	{
		char	   *errormsg;

		if (XLogReadRecord(reader, &errormsg) == NULL)
			break;
		if (XLogRecGetRmid(reader) == ORIOLEDB_RMGR_ID &&
			(XLogRecGetInfo(reader) & ~XLR_INFO_MASK) == ORIOLEDB_XLOG_REWIND_KEYS)
			extract_rewind_keys(map, XLogRecGetData(reader), XLogRecGetDataLen(reader),
								"the archive", false, NULL);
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
 *  [T begins] [chkptrec]   [divergerec]      -- * --- (B: promoted)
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
						   const char *schema, const char *datadir_target,
						   const char *restoreCommand)
{
	char		divergerec[32];
	const char *params[1];
	PGresult   *res;
	char		query[NAMEDATALEN * 2 + 128];

	snprintf(divergerec, sizeof(divergerec), "%X/%X",
			 LSN_FORMAT_ARGS(map->divergerec));
	params[0] = divergerec;

	/* The keys from the target's WAL, see extract_rewind_keys() */
	if (map->rewind_keys_found)
	{
		/*
		 * A source whose history also forks here ended recovery at the same
		 * point and rolled back the same open transactions.  Those OXids may
		 * already identify unrelated transactions on its new timeline, so
		 * check their status only on the original timeline.
		 */
		if (map->nsource_oxids > 0 &&
			source_promotion_timeline(conn, schema, divergerec) != 0)
			map->nsource_oxids = 0;
		return;
	}

	snprintf(query, sizeof(query),
			 "SELECT k FROM %s.orioledb_pg_rewind_divergence_keys($1::pg_catalog.pg_lsn, true) k",
			 schema);
	res = PQexecParams(conn, query, 1, NULL, params, NULL, NULL, 1);
	if (PQresultStatus(res) != PGRES_TUPLES_OK)
	{
		char	   *error = pg_strdup(PQresultErrorMessage(res));

		PQclear(res);
		if (restoreCommand == NULL || dry_run)
		{
			pg_log_error("could not read the OrioleDB rewind keys of the divergence point %s "
						 "from the source server: %s", divergerec, error);
			pg_log_error_hint("If the source's WAL is archived, use --restore-target-wal "
							  "to read the keys from the archive.");
			exit(1);
		}
		read_rewind_keys_from_archive(map, conn, schema, divergerec,
									  datadir_target, restoreCommand);
		if (!map->rewind_keys_found)
			pg_fatal("could not read the OrioleDB rewind keys of the divergence point %s "
					 "from the source server (%s) nor from the archive",
					 divergerec, error);
		pg_free(error);
		return;
	}
	if (PQntuples(res) > 0)
	{
		int			nkeys = 0;
		int			i;

		/* A row is one WAL record of the complete set. */
		for (i = 0; i < PQntuples(res); i++)
		{
			char	   *keys = PQgetvalue(res, i, 0);

			if (PQgetisnull(res, i, 0))
				pg_fatal("null OrioleDB rewind keys from the source server");
			extract_rewind_keys(map, keys, PQgetlength(res, i, 0),
								"the source's WAL", false, &nkeys);
		}
		if (!map->rewind_keys_found)
			pg_fatal("incomplete OrioleDB rewind keys from the source server");
		pg_log_info("added %d keys of rows rolled back at the divergence point, "
					"found on the source", nkeys);
	}
	PQclear(res);

	if (!map->rewind_keys_found &&
		target_promoted_at(datadir_target, map->divergerec))
	{
		pg_log_error("the target server was promoted at divergence point %s, "
					 "but its promotion did not log the OrioleDB rewind keys",
					 divergerec);
		pg_log_error_detail("The promotion was interrupted, or could not save the "
							"keys, before the keys were flushed.");
		pg_log_error_hint("Make a fresh copy of the source instead of using pg_rewind.");
		exit(1);
	}
	if (!map->rewind_keys_found)
		pg_fatal("neither source nor target server has the OrioleDB rewind keys "
				 "for divergence point %s", divergerec);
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
 * Remembers the tree of an entry of SYS_TREES_O_TABLES or SYS_TREES_O_INDICES
 * (the tree of map->tree_key) the target created after the divergence point.
 * Only a creation inserts chunk 0 of version 0: an update of a table writes a
 * new version, an update of an index rewrites the chunks of its version.
 */
static void
remember_created_tree(OrioledbKeyMap *map, char *data, uint32 len)
{
	ORelOids	oids;
	uint32		chunknum;
	uint32		version;

	if (map->cur_lsn < map->divergerec ||
		map->tree_key.datoid != SYS_TREES_DATOID)
		return;

	if (map->tree_key.reloid == SYS_TREES_O_TABLES &&
		len >= sizeof(OTableChunkKey))
	{
		OTableChunkKey key;

		memcpy(&key, data, sizeof(key));
		oids = key.oids;
		chunknum = key.chunknum;
		version = key.version;
	}
	else if (map->tree_key.reloid == SYS_TREES_O_INDICES &&
			 len >= sizeof(OIndexChunkKey))
	{
		OIndexChunkKey key;

		memcpy(&key, data, sizeof(key));
		oids = key.oids;
		chunknum = key.chunknum;
		version = key.version;
	}
	else
		return;

	if (chunknum != 0 || version != 0)
		return;

	if (map->ncreated == map->created_allocated)
	{
		map->created_allocated = map->created_allocated ?
			map->created_allocated * 2 : 8;
		map->created = map->created ?
			repalloc(map->created, sizeof(ORelOids) * map->created_allocated) :
			palloc(sizeof(ORelOids) * map->created_allocated);
	}
	map->created[map->ncreated++] = oids;
}

/*
 * The trees the target created after the divergence point are of no use:
 * the source has none of them, or a different tree under the same oids,
 * which the source would read the target's keys with.  Do not send their
 * keys, and have the target remove the trees, see replay_rewind(): the
 * source's WAL creates the source's ones anew.  The entries of their
 * definitions stay keyed, the source deletes or replaces them.
 */
static void
mark_target_created(OrioledbKeyMap *map)
{
	int			i;

	for (i = 0; i < map->ntrees; i++)
	{
		OrioledbTree *tree = &map->trees[i];
		ORelOids	oids = {tree->tree_key.datoid, tree->tree_key.reloid,
		tree->tree_key.relnode, tree->tree_key.spcoid};
		int			k;

		if (IS_SYS_TREE_OIDS(oids))
			continue;
		for (k = 0; k < map->ncreated; k++)
		{
			if (ORelOidsIsEqual(map->created[k], oids))
			{
				uint32		j;

				pg_log_debug("tree (%u, %u, %u) was created by the target, "
							 "dropping its %u keys",
							 oids.datoid, oids.reloid, oids.relnode,
							 tree->nkeys);
				for (j = 0; j < tree->nkeys; j++)
					pfree(tree->keys[j]);
				tree->nkeys = 0;
				if (tree->keyset)
					keyset_destroy(tree->keyset);
				tree->keyset = NULL;
				break;
			}
		}
	}
}

/*
 * Flags every SYS_TREES_O_INDICES key whose index may no longer exist on the
 * target: the target's WAL deletes an entry of that index.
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

			if (!exists)
				key->flags |= REWIND_KEY_INDEX_GONE;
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

/*
 * Asks the source for the lengths of the leaf fields of the table at
 * tree->table_version.  The versions the skip of the scans is possible for
 * exist at the divergence point, so the source has them unless it dropped
 * the table since.
 */
static bool
fetch_leaf_attlens(OrioledbKeyMap *map, OrioledbTree *tree)
{
	char	   *query;
	char		datoid[16],
				reloid[16],
				relnode[16],
				spcoid[16],
				version[16];
	const char *values[5] = {datoid, reloid, relnode, spcoid, version};
	PGresult   *res;

	if (tree->attlens_asked)
		return tree->attlens != NULL;
	tree->attlens_asked = true;

	snprintf(datoid, sizeof(datoid), "%u", tree->tree_key.datoid);
	snprintf(reloid, sizeof(reloid), "%u", tree->tree_key.reloid);
	snprintf(relnode, sizeof(relnode), "%u", tree->tree_key.relnode);
	snprintf(spcoid, sizeof(spcoid), "%u", tree->tree_key.spcoid);
	snprintf(version, sizeof(version), "%d", (int32) tree->table_version);
	query = psprintf("SELECT pg_catalog.array_to_string("
					 "%s.orioledb_pg_rewind_leaf_attlens($1, $2, $3, $4, $5), ',')",
					 map->schema);
	res = PQexecParams(map->source_conn, query, 5, NULL, values, NULL, NULL, 0);
	if (PQresultStatus(res) != PGRES_TUPLES_OK)
		pg_fatal("could not get the field lengths of a table from the source server: %s",
				 PQresultErrorMessage(res));
	pfree(query);

	if (PQntuples(res) == 1 && !PQgetisnull(res, 0, 0))
	{
		char	   *value = PQgetvalue(res, 0, 0);
		int			allocated = 1;

		for (char *c = value; *c; c++)
			allocated += (*c == ',');
		tree->attlens = pg_malloc(sizeof(int16) * allocated);
		while (*value)
		{
			char	   *next;
			long		attlen = strtol(value, &next, 10);

			if (next == value || tree->nattlens >= allocated)
				pg_fatal("unexpected field lengths of a table from the source server");
			tree->attlens[tree->nattlens++] = (int16) attlen;
			value = (*next == ',') ? next + 1 : next;
		}
	}
	PQclear(res);
	return tree->attlens != NULL;
}

/*
 * Steps over the value of a field of a WAL_REC_UPDATE_PARTIAL payload, as
 * field_length() of wal_partial.c measures it.  False if it does not fit.
 */
static bool
skip_partial_field(int16 attlen, char **ptr, char *end)
{
	size_t		len;

	if (attlen > 0)
		len = attlen;
	else if (attlen == -1)
	{
		varattrib_4b header = {0};

		if (*ptr >= end)
			return false;
		if (VARATT_IS_1B(*ptr))
			len = VARSIZE_1B(*ptr);
		else
		{
			if (end - *ptr < (ptrdiff_t) sizeof(uint32))
				return false;
			memcpy(&header, *ptr, sizeof(uint32));
			len = VARSIZE_4B(&header);
		}
	}
	else
		len = strnlen(*ptr, end - *ptr) + 1;

	if (len == 0 || len > (size_t) (end - *ptr))
		return false;
	*ptr += len;
	return true;
}

/*
 * Old row images and partial update masks must use one table definition.
 */
static bool
set_scan_hint_version(OrioledbTree *tree, uint32 version)
{
	if (tree->unknown_changes)
		return false;
	if (version == O_TABLE_INVALID_VERSION ||
		(tree->has_scan_hint_version && tree->table_version != version))
	{
		tree->unknown_changes = true;
		return false;
	}
	tree->has_scan_hint_version = true;
	tree->table_version = version;
	return true;
}

static bool
record_wal_old_row(OrioledbKeyMap *map, OrioledbTree *tree, OTuple row, uint32 len)
{
	uint64		previous_bytes = tree->old_row_bytes;

	if (len == 0 || len > REWIND_OLD_ROW_MAX_SIZE ||
		map->old_row_bytes + len + sizeof(len) + sizeof(row.formatFlags) >
		REWIND_OLD_ROW_BUFFER_LIMIT ||
		!set_scan_hint_version(tree, map->wal_table_version))
		return false;

	orioledb_tree_add(tree, create_orioledb_key(REWIND_KEY_LOCAL_OLD_ROW, len,
												row.data, row.formatFlags));
	map->old_row_bytes += tree->old_row_bytes - previous_bytes;
	return true;
}

/*
 * Notes the columns a WAL_REC_UPDATE_PARTIAL payload changes.  The fields
 * follow each other with no lengths, so all but a single field take the
 * lengths of the table's fields to find; the payload must then end where
 * its last field does.
 */
static void
record_partial_update_columns(OrioledbKeyMap *map, OrioledbTree *tree,
							  uint32 version, char *ptr, char *end)
{
	uint32		nfields;
	uint64		changed = 0;
	uint32		i;

	if (!set_scan_hint_version(tree, version))
		return;

	nfields = read_partial_varint(&ptr, end);
	for (i = 0; i < nfields; i++)
	{
		uint32		field = read_partial_varint(&ptr, end);
		uint32		attnum = field >> 1;

		if (attnum >= sizeof(changed) * CHAR_BIT)
		{
			tree->unknown_changes = true;
			return;
		}
		changed |= UINT64CONST(1) << attnum;

		if (nfields == 1 || (field & 1))
			continue;
		if (!fetch_leaf_attlens(map, tree) ||
			attnum >= (uint32) tree->nattlens ||
			!skip_partial_field(tree->attlens[attnum], &ptr, end))
		{
			tree->unknown_changes = true;
			return;
		}
	}
	if (nfields > 1 && ptr != end)
	{
		tree->unknown_changes = true;
		return;
	}
	tree->changed_leaf_attrs |= changed;
}

static void
record_metadata_scope(OrioledbKeyMap *map, OrioledbTreeKey scope)
{
	if (map->nmetadata_tables == map->metadata_tables_allocated)
	{
		map->metadata_tables_allocated = map->metadata_tables_allocated ?
			map->metadata_tables_allocated * 2 : 8;
		map->metadata_tables = pg_realloc_array(map->metadata_tables,
												OrioledbTreeKey,
												map->metadata_tables_allocated);
	}
	map->metadata_tables[map->nmetadata_tables++] = scope;
}

static void
record_meta_unlock(OrioledbKeyMap *map, const WalRecord *rec)
{
	ORelOids	oids = rec->u.unlock.oids;
	OrioledbTreeKey scope = {
		.type = oIndexInvalid,
		.datoid = oids.datoid,
		.reloid = oids.reloid
	};
	bool		truncate_marker;

	if (!map->can_skip_secondary_scans)
		return;

	if (!OXidIsValid(map->meta_lock_oxid) ||
		rec->oxid != map->meta_lock_oxid ||
		oids.datoid <= SYS_TREES_DATOID || !OidIsValid(oids.reloid) ||
		(OidIsValid(map->meta_reloid) &&
		 (oids.datoid != map->meta_datoid || oids.reloid != map->meta_reloid)) ||
		(map->meta_indices_unscoped && !OidIsValid(map->meta_reloid)))
	{
		map->can_skip_secondary_scans = false;
		return;
	}
	map->meta_lock_oxid = InvalidOXid;

	/*
	 * TRUNCATE first replaces the relfilenode, then reindexes the table. The
	 * replacement's marker has both relnodes invalid. A subsequent window can
	 * use that scope if the same transaction still names the same table, even
	 * when some index chunks do not name their owner.
	 */
	truncate_marker = !OidIsValid(oids.relnode) &&
		!OidIsValid(rec->u.unlock.oldRelnode);
	if (truncate_marker)
	{
		map->truncate_oxid = rec->oxid;
		map->truncate_scope = scope;
	}
	else if (!OidIsValid(oids.relnode) || !OidIsValid(map->meta_reloid) ||
			 map->meta_indices_unscoped)
	{
		if (!OidIsValid(oids.relnode) || rec->oxid != map->truncate_oxid ||
			orioledb_key_cmp(&scope, &map->truncate_scope) != 0)
			map->can_skip_secondary_scans = false;
		return;
	}

	record_metadata_scope(map, scope);
}

static void
record_metadata_change(OrioledbKeyMap *map, const WalRecord *rec)
{
	ORelOids	owner;

	if (!OXidIsValid(map->meta_lock_oxid) || rec->oxid != map->meta_lock_oxid ||
		rec->type == WAL_REC_REINSERT)
	{
		map->can_skip_secondary_scans = false;
		return;
	}

	if (map->tree_key.relnode == SYS_TREES_O_INDICES)
	{
		OIndexChunkKey key;
		uint32		data_length;

		if (rec->u.modify.len1 < sizeof(key))
		{
			map->can_skip_secondary_scans = false;
			return;
		}
		memcpy(&key, rec->u.modify.t1.data, sizeof(key));

		/*
		 * serialize_o_index() writes the table's OIDs first. A key-only
		 * record or a later chunk cannot identify its owner by itself.
		 */
		if (key.chunknum != 0 ||
			rec->u.modify.len1 < offsetof(OIndexChunk, data) + sizeof(owner))
		{
			map->meta_indices_unscoped = true;
			return;
		}
		memcpy(&data_length, rec->u.modify.t1.data + offsetof(OIndexChunk, dataLength),
			   sizeof(data_length));
		if (data_length < sizeof(owner) ||
			data_length > rec->u.modify.len1 - offsetof(OIndexChunk, data))
		{
			map->meta_indices_unscoped = true;
			return;
		}
		memcpy(&owner, rec->u.modify.t1.data + offsetof(OIndexChunk, data),
			   sizeof(owner));
	}
	else
	{
		if (rec->u.modify.len1 < sizeof(OTableChunkKey))
		{
			map->can_skip_secondary_scans = false;
			return;
		}
		memcpy(&owner, rec->u.modify.t1.data + offsetof(OTableChunkKey, oids),
			   sizeof(owner));
	}

	if (owner.datoid <= SYS_TREES_DATOID || !OidIsValid(owner.reloid) ||
		(OidIsValid(map->meta_reloid) &&
		 (map->meta_reloid != owner.reloid || map->meta_datoid != owner.datoid)))
		map->can_skip_secondary_scans = false;
	map->meta_datoid = owner.datoid;
	map->meta_reloid = owner.reloid;
}

static void
mark_metadata_tables(OrioledbKeyMap *map)
{
	if (OXidIsValid(map->meta_lock_oxid))
		map->can_skip_secondary_scans = false;
	if (!map->can_skip_secondary_scans || map->nmetadata_tables == 0)
		return;

	/* Apply the fallback to every physical generation of each affected table. */
	qsort(map->metadata_tables, map->nmetadata_tables,
		  sizeof(OrioledbTreeKey), orioledb_key_cmp);
	for (int i = 0; i < map->ntrees; i++)
	{
		OrioledbTree *tree = &map->trees[i];
		OrioledbTreeKey scope = tree->tree_key;

		if (scope.type != oIndexInvalid)
			continue;
		scope.relnode = scope.spcoid = InvalidOid;
		if (bsearch(&scope, map->metadata_tables, map->nmetadata_tables,
					sizeof(OrioledbTreeKey), orioledb_key_cmp) != NULL)
			tree->unknown_changes = true;
	}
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
				/* WAL_REC_RELREPLIDENT follows if the relation has another */
				rec->relreplident = REPLICA_IDENTITY_DEFAULT;

				if (orioledb_map->fill_map)
				{
					orioledb_map->tree_key.type = rec->u.relation.treeType;
					orioledb_map->tree_key.datoid = rec->oids.datoid;
					orioledb_map->tree_key.reloid = rec->oids.reloid;
					orioledb_map->tree_key.relnode = rec->oids.relnode;
					orioledb_map->tree_key.spcoid = rec->oids.spcoid;
					orioledb_map->wal_table_version = rec->u.relation.version;

					orioledb_key_map_add_tree(orioledb_map, orioledb_map->tree_key);
				}
			}
			break;

		case WAL_REC_O_TABLES_META_LOCK:
			/* Ambiguous or overlapping windows still require the global scan. */
			if (OXidIsValid(orioledb_map->meta_lock_oxid) ||
				!OXidIsValid(rec->oxid))
				orioledb_map->can_skip_secondary_scans = false;
			else
			{
				orioledb_map->meta_lock_oxid = rec->oxid;
				orioledb_map->meta_datoid = InvalidOid;
				orioledb_map->meta_reloid = InvalidOid;
				orioledb_map->meta_indices_unscoped = false;
			}
			break;

		case WAL_REC_O_TABLES_META_UNLOCK:
			record_meta_unlock(orioledb_map, rec);
			break;

		case WAL_REC_COMMIT:
		case WAL_REC_JOINT_COMMIT:
		case WAL_REC_ROLLBACK:
		case WAL_REC_ROLLBACK_TO_SAVEPOINT:
			if (rec->oxid == orioledb_map->meta_lock_oxid)
				orioledb_map->can_skip_secondary_scans = false;
			if (rec->oxid == orioledb_map->truncate_oxid)
				orioledb_map->truncate_oxid = InvalidOXid;
			break;

		case WAL_REC_TRUNCATE:
			{
				ORelOids	oids = rec->u.truncate.oids;
				OrioledbTreeKey scope = {
					.type = oIndexInvalid,
					.datoid = oids.datoid,
					.reloid = oids.reloid
				};

				/*
				 * In-place truncate names the table it reset. Any catalog
				 * windows the operation also emits are checked separately.
				 */
				if (oids.datoid <= SYS_TREES_DATOID ||
					!OidIsValid(oids.reloid) || !OidIsValid(oids.relnode))
					orioledb_map->can_skip_secondary_scans = false;
				else if (orioledb_map->can_skip_secondary_scans)
					record_metadata_scope(orioledb_map, scope);
				break;
			}

		case WAL_REC_DATABASE_COPY:
		case WAL_REC_DATABASE_CREATE_COPY:
		case WAL_REC_CIC_INDEX_VALID:
			orioledb_map->can_skip_secondary_scans = false;
			break;

		case WAL_REC_INSERT:
		case WAL_REC_UPDATE:
		case WAL_REC_DELETE:
		case WAL_REC_REINSERT:
			{
				/*
				 * An insert or an update carries the whole new tuple, so does
				 * a delete of a REPLICA IDENTITY FULL table; the source makes
				 * their keys.  A reinsert, a change of the primary key, also
				 * carries the old key (the old tuple with REPLICA IDENTITY
				 * FULL): the row under it is gone too.  The old tuple of an
				 * update with REPLICA IDENTITY FULL has the key of the new
				 * one.
				 */
				bool		full = rec->relreplident == REPLICA_IDENTITY_FULL;
				bool		table_row;
				uint8		t1_flags;
				uint8		t2_flags = full ? REWIND_KEY_TUPLE : 0;

				if (!orioledb_map->fill_map)
					break;

				table_row = orioledb_map->tree_key.datoid > SYS_TREES_DATOID &&
					orioledb_map->tree_key.type == oIndexInvalid;

				if (orioledb_map->can_skip_secondary_scans)
				{
					if (table_row && rec->type != WAL_REC_INSERT)
					{
						OrioledbTree *tree = orioledb_key_map_current_tree(orioledb_map);
						bool		saved = false;

						if (full)
						{
							OTuple		old_row = rec->type == WAL_REC_DELETE ?
								rec->u.modify.t1 : rec->u.modify.t2;
							uint32		old_len = rec->type == WAL_REC_DELETE ?
								rec->u.modify.len1 : rec->u.modify.len2;

							saved = record_wal_old_row(orioledb_map, tree, old_row, old_len);
						}

						if (rec->type == WAL_REC_UPDATE)
							tree->unknown_changes |= !saved;
						else
						{
							tree->has_covered_deletes |= saved;
							tree->has_uncovered_deletes |= !saved;
						}
					}
					if (orioledb_map->tree_key.datoid <= SYS_TREES_DATOID &&
						(orioledb_map->tree_key.relnode == SYS_TREES_O_TABLES ||
						 orioledb_map->tree_key.relnode == SYS_TREES_O_INDICES))
						record_metadata_change(orioledb_map, rec);
				}

				t1_flags = (rec->type != WAL_REC_DELETE || full) ?
					REWIND_KEY_TUPLE : 0;
				if (table_row && rec->type == WAL_REC_DELETE)
					t1_flags |= REWIND_KEY_DELETED;
				else if (table_row && (rec->type == WAL_REC_INSERT ||
									   rec->type == WAL_REC_REINSERT))
					t1_flags |= REWIND_KEY_INSERTED;
				if (table_row && rec->type == WAL_REC_REINSERT)
					t2_flags |= REWIND_KEY_DELETED;
				if (rec->type == WAL_REC_DELETE)
					remember_deleted_index(orioledb_map,
										   rec->u.modify.t1.data,
										   rec->u.modify.len1);
				if (rec->type == WAL_REC_INSERT)
					remember_created_tree(orioledb_map,
										  rec->u.modify.t1.data,
										  rec->u.modify.len1);
				orioledb_key_map_add_key(orioledb_map,
										 create_orioledb_key(t1_flags,
															 rec->u.modify.len1,
															 rec->u.modify.t1.data,
															 rec->u.modify.t1.formatFlags));
				if (rec->type == WAL_REC_REINSERT)
					orioledb_key_map_add_key(orioledb_map,
											 create_orioledb_key(t2_flags,
																 rec->u.modify.len2,
																 rec->u.modify.t2.data,
																 rec->u.modify.t2.formatFlags));
			}
			break;

		case WAL_REC_BRIDGE_ERASE:
			{
				/*
				 * VACUUM erased a bridge index entry the source may still
				 * have.  The record has only its item pointer.
				 */
				if (orioledb_map->fill_map &&
					orioledb_map->tree_key.type == oIndexBridge)
					orioledb_key_map_add_key(orioledb_map,
											 create_orioledb_key(REWIND_KEY_BRIDGE_IPTR,
																 sizeof(ItemPointerData),
																 (char *) &rec->u.bridge_erase.iptr,
																 0));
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
					uint32		table_version;
					uint32		keyLength;
					uint8		formatFlags;
					OrioledbKey *key;

					table_version = read_partial_varint(&ptr, end);
					(void) read_partial_varint(&ptr, end);	/* row version */
					keyLength = read_partial_varint(&ptr, end);
					if (end - ptr < 1 + (ptrdiff_t) keyLength)
						pg_fatal("truncated partial update record");
					formatFlags = *((uint8 *) ptr);
					ptr++;
					key = create_orioledb_key(0, keyLength, ptr, formatFlags);
					orioledb_key_map_add_key(orioledb_map, key);
					if (orioledb_map->can_skip_secondary_scans)
						record_partial_update_columns(orioledb_map,
													  orioledb_key_map_current_tree(orioledb_map),
													  table_version, ptr + keyLength, end);
				}
			}
			break;

		case WAL_REC_XID:
			if (orioledb_map->cur_lsn < orioledb_map->divergerec)
				orioledb_map->minCommonXid = Min(orioledb_map->minCommonXid, rec->oxid);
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

	map->cur_lsn = record->ReadRecPtr;

	if (rmid == RM_XLOG_ID && record->ReadRecPtr == map->chkptrec &&
		(info == XLOG_CHECKPOINT_SHUTDOWN || info == XLOG_CHECKPOINT_ONLINE))
	{
		CheckPoint	checkpoint;

		memcpy(&checkpoint, XLogRecGetData(record), sizeof(CheckPoint));
		map->chkptredo = checkpoint.redo;
	}
	else if (rmid == ORIOLEDB_RMGR_ID &&
			 (XLogRecGetInfo(record) & ~XLR_INFO_MASK) == ORIOLEDB_XLOG_REWIND_KEYS)
		extract_rewind_keys(map, XLogRecGetData(record), XLogRecGetDataLen(record),
							"the target's WAL", true, NULL);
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

		/* An incomplete key map would leave rows of the target behind */
		if (st != WALPARSE_OK)
			pg_fatal("could not parse OrioleDB WAL record at %X/%X: error %d",
					 LSN_FORMAT_ARGS(record->ReadRecPtr), st);
	}
}

void
_PG_rewind(const char *datadir_target, char *datadir_source,
		   char *connstr_source, XLogRecPtr chkptrec, XLogRecPtr divergerec,
		   int lastcommontliIndex, XLogRecPtr target_wal_endrec,
		   const char *restoreCommand, const char *argv0, bool debug)
{
	OrioledbKeyMap *orioledb_map;
	PGconn	   *source_conn;
	char	   *schema;
	uint32		targetCheckpointNumber;
	PGresult   *res;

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

	/* As pg_rewind's own connection: the session is a superuser's */
	res = PQexec(source_conn, ALWAYS_SECURE_SEARCH_PATH_SQL);
	if (PQresultStatus(res) != PGRES_TUPLES_OK)
		pg_fatal("could not clear \"search_path\": %s",
				 PQresultErrorMessage(res));
	PQclear(res);
	schema = libpq_orioledb_schema(source_conn);

	targetCheckpointNumber = read_target_checkpoint_number(datadir_target);

	orioledb_map->can_skip_secondary_scans = true;
	orioledb_map->source_conn = source_conn;
	orioledb_map->schema = schema;
	orioledb_map->fill_map = true;
	orioledb_map->divergerec = divergerec;
	orioledb_map->chkptrec = chkptrec;
	SimpleXLogRead(datadir_target, chkptrec, lastcommontliIndex,
				   target_wal_endrec, restoreCommand, extract_row_info,
				   orioledb_map);
	if (XLogRecPtrIsInvalid(orioledb_map->chkptredo))
		pg_fatal("could not read the last common checkpoint record at %X/%X",
				 LSN_FORMAT_ARGS(chkptrec));
	add_divergence_rewind_keys(orioledb_map, source_conn, schema,
							   datadir_target, restoreCommand);
	mark_target_created(orioledb_map);
	mark_metadata_tables(orioledb_map);

	/*
	 * The promotion supplies a floor for both timelines after divergence.
	 * Replay also reads the common WAL from the checkpoint to divergence. The
	 * target's diverged WAL and its control file cannot bound the source:
	 * transactions that only lock rows take OXids without writing WAL.
	 */
	orioledb_map->divXid = Min(orioledb_map->divXid, orioledb_map->minCommonXid);
	pg_log_debug("divXid: %lu", (unsigned long) orioledb_map->divXid);
	if (debug)
		orioledb_key_map_print(orioledb_map);
	if (dry_run)
	{
		/* The check the real run fails on, see check_rewind_source_oxids() */
		send_source_oxids(source_conn, schema, orioledb_map);
		pg_log_info("dry run: the OrioleDB rows of %d trees are not fetched",
					orioledb_map->ntrees);
	}
	else
		orioledb_process_row_map(orioledb_map, datadir_target, source_conn,
								 schema, chkptrec, orioledb_map->chkptredo,
								 orioledb_map->divXid, targetCheckpointNumber);
	free_orioledb_key_map(orioledb_map);
	PQfreemem(schema);
	PQfinish(source_conn);

	extensions_exclude_add((char **) orioledb_exclude_dir_contents);
}
