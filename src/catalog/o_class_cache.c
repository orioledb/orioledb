/*-------------------------------------------------------------------------
 *
 *  o_class_cache.c
 *		Routines for orioledb class sys cache.
 *
 * class_cache is tree that contains cached range metadata from pg_type.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/catalog/o_class_cache.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "orioledb.h"

#include "catalog/o_sys_cache.h"
#include "catalog/sys_trees.h"
#include "recovery/recovery.h"

#include "access/htup_details.h"
#include "access/relation.h"
#include "access/xlogrecovery.h"
#include "catalog/pg_class.h"
#include "catalog/pg_enum.h"
#include "catalog/pg_range.h"
#include "commands/defrem.h"
#include "miscadmin.h"
#include "storage/sinval.h"
#include "tuple/format.h"
#include "utils/catcache.h"
#include "utils/inval.h"
#include "utils/memdebug.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/syscache.h"

static OSysCache *class_cache = NULL;

static Pointer o_class_cache_serialize_entry(Pointer entry,
											 int *len);
static Pointer o_class_cache_deserialize_entry(MemoryContext mcxt,
											   Pointer data,
											   Size length);
static void o_class_cache_free_entry(Pointer entry);
static void o_class_cache_fill_entry(Pointer *entry_ptr, OSysCacheKey *key,
									 Pointer arg);

struct OClass
{
	OSysCacheKey1 key;
	uint16		data_version;
	Oid			reltype;
	int			natts;
	FormData_pg_attribute *attrs;
#ifdef O_HAVE_ATTR_VERSIONS
	XLogRecPtr *attVersions;
#endif
};

O_SYS_CACHE_FUNCS(class_cache, OClass, 1);

static OSysCacheFuncs class_cache_funcs =
{
	.free_entry = o_class_cache_free_entry,
	.fill_entry = o_class_cache_fill_entry,
	.toast_serialize_entry = o_class_cache_serialize_entry,
	.toast_deserialize_entry = o_class_cache_deserialize_entry
};

/*
 * Initializes the record sys cache memory.
 */
O_SYS_CACHE_INIT_FUNC(class_cache)
{
	Oid			keytypes[] = {OIDOID};

	class_cache = o_create_sys_cache(SYS_TREES_CLASS_CACHE, true,
									 ClassOidIndexId, RELOID, 1, keytypes, 0,
									 fastcache, mcxt, &class_cache_funcs);
}

static void
o_class_cache_fill_entry(Pointer *entry_ptr, OSysCacheKey *key, Pointer arg)
{
	Relation	rel;
	MemoryContext prev_context;
	int			i;
	Size		len;
	OClass	   *o_class = (OClass *) *entry_ptr;
	OClassArg  *carg = (OClassArg *) arg;
	Oid			classoid = DatumGetObjectId(key->keys[0]);
#ifdef O_HAVE_ATTR_VERSIONS
	Size		versions_len;
#endif

	rel = relation_open(classoid, AccessShareLock);

	prev_context = MemoryContextSwitchTo(class_cache->mcxt);
	len = rel->rd_att->natts * sizeof(FormData_pg_attribute);
#ifdef O_HAVE_ATTR_VERSIONS
	versions_len = rel->rd_att->natts * sizeof(XLogRecPtr);
#endif
	if (o_class != NULL)		/* Existed o_class updated */
	{
		o_class->attrs = (FormData_pg_attribute *) repalloc(o_class->attrs,
															len);
		memset(o_class->attrs, 0, len);
#ifdef O_HAVE_ATTR_VERSIONS
		o_class->attVersions = (XLogRecPtr *) repalloc(o_class->attVersions,
													   versions_len);
#endif
		carg->found = true;
	}
	else
	{
		o_class = palloc0(sizeof(OClass));
		*entry_ptr = (Pointer) o_class;
		o_class->attrs = (FormData_pg_attribute *) palloc0(len);
#ifdef O_HAVE_ATTR_VERSIONS
		o_class->attVersions = (XLogRecPtr *) palloc(versions_len);
#endif
	}
	o_class->data_version = ORIOLEDB_SYS_TREE_VERSION;
	o_class->reltype = rel->rd_rel->reltype;
	o_class->natts = rel->rd_att->natts;
	for (i = 0; i < o_class->natts; i++)
	{
		FormData_pg_attribute *class_attr,
				   *typcache_attr;

		class_attr = &o_class->attrs[i];
		typcache_attr = TupleDescAttr(rel->rd_att, i);

		class_attr->attrelid = typcache_attr->attrelid;
		class_attr->attname = typcache_attr->attname;
		class_attr->atttypid = typcache_attr->atttypid;
#if PG_VERSION_NUM < 170000
		class_attr->attstattarget = typcache_attr->attstattarget;
#endif
		class_attr->attlen = typcache_attr->attlen;
		class_attr->attnum = typcache_attr->attnum;
		class_attr->attndims = typcache_attr->attndims;
#if PG_VERSION_NUM < 180000
		class_attr->attcacheoff = typcache_attr->attcacheoff;
#endif
		class_attr->atttypmod = typcache_attr->atttypmod;
		class_attr->attbyval = typcache_attr->attbyval;
		class_attr->attstorage = typcache_attr->attstorage;
		class_attr->attalign = typcache_attr->attalign;
		class_attr->attnotnull = typcache_attr->attnotnull;
		class_attr->atthasdef = typcache_attr->atthasdef;
		class_attr->atthasmissing = typcache_attr->atthasmissing;
		class_attr->attidentity = typcache_attr->attidentity;
		class_attr->attgenerated = typcache_attr->attgenerated;
		class_attr->attislocal = typcache_attr->attislocal;
		class_attr->attinhcount = typcache_attr->attinhcount;
		class_attr->attcollation = typcache_attr->attcollation;

		class_attr->attisdropped = typcache_attr->attisdropped ||
			(carg && carg->column_drop &&
			 carg->dropped - 1 == i);
#ifdef O_HAVE_ATTR_VERSIONS
		o_class->attVersions[i] = TupleDescGetAttrVersion(rel->rd_att, i + 1);
#endif
	}
	MemoryContextSwitchTo(prev_context);
	relation_close(rel, AccessShareLock);
}

static void
o_class_cache_free_entry(Pointer entry)
{
	OClass	   *o_class = (OClass *) entry;

	pfree(o_class->attrs);
#ifdef O_HAVE_ATTR_VERSIONS
	pfree(o_class->attVersions);
#endif
	pfree(o_class);
}

static Pointer
o_class_cache_serialize_entry(Pointer entry, int *len)
{
	StringInfoData str;
	OClass	   *o_class = (OClass *) entry;

	if (o_class->data_version != ORIOLEDB_SYS_TREE_VERSION)
		elog(FATAL,
			 "ORIOLEDB_SYS_TREE_VERSION %u of OrioleDB cluster is not among supported for conversion from %u",
			 o_class->data_version, ORIOLEDB_SYS_TREE_VERSION);

	initStringInfo(&str);
	appendBinaryStringInfo(&str, (Pointer) o_class,
						   offsetof(OClass, attrs));
	appendBinaryStringInfo(&str, (Pointer) o_class->attrs,
						   o_class->natts * sizeof(FormData_pg_attribute));
#ifdef O_HAVE_ATTR_VERSIONS
	appendBinaryStringInfo(&str, (Pointer) o_class->attVersions,
						   o_class->natts * sizeof(XLogRecPtr));
#endif

	*len = str.len;
	return str.data;

}

static Pointer
o_class_cache_deserialize_entry(MemoryContext mcxt, Pointer data, Size length)
{
	Pointer		ptr = data;
	OClass	   *o_class = (OClass *) data;
	int			len;

	o_class = (OClass *) palloc(sizeof(OClass));
	len = offsetof(OClass, attrs);
	Assert((ptr - data) + len <= length);
	memcpy(o_class, ptr, len);
	ptr += len;
	if (o_class->data_version != ORIOLEDB_SYS_TREE_VERSION)
		elog(FATAL,
			 "ORIOLEDB_SYS_TREE_VERSION %u of OrioleDB cluster is not among supported for conversion to %u",
			 o_class->data_version, ORIOLEDB_SYS_TREE_VERSION);

	len = o_class->natts * sizeof(FormData_pg_attribute);
	o_class->attrs = MemoryContextAlloc(mcxt, len);
	Assert((ptr - data) + len <= length);
	memcpy(o_class->attrs, ptr, len);
	ptr += len;

#ifdef O_HAVE_ATTR_VERSIONS
	len = o_class->natts * sizeof(XLogRecPtr);
	o_class->attVersions = MemoryContextAllocZero(mcxt, len);

	/*
	 * An entry written before the attribute versions existed lacks them.
	 * PostgreSQL treats such attributes as having version 0.
	 */
	if ((ptr - data) + len <= length)
	{
		memcpy(o_class->attVersions, ptr, len);
		ptr += len;
	}
#endif
	Assert((ptr - data) == length);

	return (Pointer) o_class;
}

/*
 * Refresh the entry of a composite type the current transaction alters, see
 * o_sys_cache_refresh_transactional().  Recovery and background processes
 * compare stored values of the type by this entry, so a rollback that left
 * the altered definition behind would make them disagree with backends.
 */
void
o_class_cache_refresh(Oid datoid, Oid classoid, Pointer arg)
{
	OSysCacheKey1 key = {0};

	key.common.datoid = datoid;
	key.keys[0] = ObjectIdGetDatum(classoid);
	o_sys_cache_refresh_transactional(class_cache, (OSysCacheKey *) &key, arg);
}

/*
 * Make every process forget what it cached about the class, including the
 * descriptor of its composite type in the typcache.
 *
 * Recovery does this for each entry it replays or rolls back.  The
 * invalidations of the transaction's commit record come too late for the
 * rows it inserted itself, and don't come at all without hot standby.
 */
void
o_class_cache_invalidate(Oid classoid)
{
	SharedInvalidationMessage msgs[2];

	msgs[0].cc.id = RELOID;
	msgs[0].cc.dbId = InvalidOid;
	msgs[0].cc.hashValue = GetSysCacheHashValue1(RELOID,
												 ObjectIdGetDatum(classoid));
	msgs[1].rc.id = SHAREDINVALRELCACHE_ID;
	msgs[1].rc.dbId = InvalidOid;
	msgs[1].rc.relId = classoid;

	/* check AddCatcacheInvalidationMessage() for an explanation */
	VALGRIND_MAKE_MEM_DEFINED(msgs, sizeof(msgs));

	SendSharedInvalidMessages(msgs, lengthof(msgs));

	/* The startup process doesn't receive messages without hot standby. */
	for (int i = 0; i < lengthof(msgs); i++)
		LocalExecuteInvalidationMessage(&msgs[i]);
}

/*
 * Get the descriptor of a class.  With reltype given, the descriptor is of that
 * composite type.  Otherwise, it's of an anonymous record.
 */
TupleDesc
o_class_cache_search_tupdesc(Oid cc_reloid, Oid reltype)
{
	TupleDesc	result = NULL;
	Oid			datoid;
	XLogRecPtr	cur_lsn;
	OClass	   *o_class;

	o_sys_cache_set_datoid_lsn(&cur_lsn, &datoid);

	o_class = o_class_cache_search(datoid, cc_reloid, cur_lsn,
								   class_cache->nkeys);
	if (o_class)
	{
		MemoryContext oldcxt;

#if PG_VERSION_NUM >= 180000
		Form_pg_attribute *attrs;

		/* Prepare the pointer array in CurrentMemoryContext */
		attrs = (Form_pg_attribute *) palloc(o_class->natts * sizeof(Form_pg_attribute));
		for (int i = 0; i < o_class->natts; i++)
			attrs[i] = &o_class->attrs[i];

		oldcxt = MemoryContextSwitchTo(CacheMemoryContext);
		result = CreateTupleDesc(o_class->natts, attrs);
		MemoryContextSwitchTo(oldcxt);

		pfree(attrs);
#else
		oldcxt = MemoryContextSwitchTo(CacheMemoryContext);
		result = CreateTemplateTupleDesc(o_class->natts);
		MemoryContextSwitchTo(oldcxt);

		memcpy(&result->attrs, o_class->attrs,
			   o_class->natts * sizeof(FormData_pg_attribute));
#endif

		result->tdrefcount = 0;

		if (OidIsValid(reltype))
		{
			result->tdtypeid = reltype;
#ifdef O_HAVE_ATTR_VERSIONS
			for (int i = 0; i < o_class->natts; i++)
				TupleDescSetAttrVersion(result, i + 1, o_class->attVersions[i]);
			if (o_class->natts > 0)
				TupleDescSetVersion(result,
									o_class->attVersions[o_class->natts - 1]);
#endif
		}
	}
	return result;
}

void
o_class_cache_preload_for_column(Oid typoid)
{
	Oid			datoid;
	XLogRecPtr	cur_lsn;
	OClass	   *o_class PG_USED_FOR_ASSERTS_ONLY;
	bool		found;
	char		typtype;

	o_sys_cache_set_datoid_lsn(&cur_lsn, &datoid);

	found = o_type_cache_get_typtype(typoid, &typtype);

	/* if not found this is probably an array type */
	if (found)
	{
		o_class = o_class_cache_search(datoid, TypeRelationId, cur_lsn,
									   class_cache->nkeys);
		Assert(o_class);
		switch (typtype)
		{
			case TYPTYPE_RANGE:
			case TYPTYPE_MULTIRANGE:
				{
					o_class = o_class_cache_search(datoid, RangeRelationId, cur_lsn,
												   class_cache->nkeys);
					Assert(o_class);
				}
				break;
			case TYPTYPE_ENUM:
				{
					o_class = o_class_cache_search(datoid, EnumRelationId, cur_lsn,
												   class_cache->nkeys);
					Assert(o_class);
				}
				break;
			default:
				break;
		}
	}
}
