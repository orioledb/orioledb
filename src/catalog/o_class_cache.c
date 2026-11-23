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
#include "tuple/format.h"
#include "utils/catcache.h"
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
	XLogRecPtr *attr_versions;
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
	Size		attrs_size;
	Size		alloc_size;
	OClass	   *o_class = (OClass *) *entry_ptr;
	OClassArg  *carg = (OClassArg *) arg;
	Oid			classoid = DatumGetObjectId(key->keys[0]);

	rel = relation_open(classoid, AccessShareLock);

	prev_context = MemoryContextSwitchTo(class_cache->mcxt);
	attrs_size = MAXALIGN(rel->rd_att->natts * sizeof(FormData_pg_attribute));
	alloc_size = attrs_size + rel->rd_att->natts * sizeof(XLogRecPtr);
	if (o_class != NULL)		/* Existed o_class updated */
	{
		o_class->attrs = (FormData_pg_attribute *) repalloc(o_class->attrs,
															alloc_size);
		memset(o_class->attrs, 0, alloc_size);
		carg->found = true;
	}
	else
	{
		o_class = palloc0(sizeof(OClass));
		*entry_ptr = (Pointer) o_class;
		o_class->attrs = (FormData_pg_attribute *) palloc0(alloc_size);
	}
	/* The versions follow the attributes at an aligned offset. */
	o_class->attr_versions = (XLogRecPtr *) ((char *) o_class->attrs + attrs_size);
	o_class->data_version = ORIOLEDB_SYS_TREE_VERSION;
	o_class->reltype = rel->rd_rel->reltype;
	o_class->natts = rel->rd_att->natts;
	for (i = 0; i < o_class->natts; i++)
	{
		FormData_pg_attribute *class_attr,
				   *typcache_attr;

		class_attr = &o_class->attrs[i];
		typcache_attr = TupleDescAttr(rel->rd_att, i);

		/* Versions are not part of FormData_pg_attribute in back branches. */
#ifdef HEAP_IS_DATUM
		o_class->attr_versions[i] = TupleDescGetAttrVersion(rel->rd_att, i + 1);
#else
		o_class->attr_versions[i] = InvalidXLogRecPtr;
#endif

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
	}
	MemoryContextSwitchTo(prev_context);
	relation_close(rel, AccessShareLock);
}

static void
o_class_cache_free_entry(Pointer entry)
{
	OClass	   *o_class = (OClass *) entry;

	pfree(o_class->attrs);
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
	/* Added in ORIOLEDB_SYS_TREE_VERSION 2 */
	appendBinaryStringInfo(&str, (Pointer) o_class->attr_versions,
						   o_class->natts * sizeof(XLogRecPtr));

	*len = str.len;
	return str.data;

}

static Pointer
o_class_cache_deserialize_entry(MemoryContext mcxt, Pointer data, Size length)
{
	Pointer		ptr = data;
	OClass	   *o_class = (OClass *) data;
	int			len;
	Size		attrs_size;
	Size		vers_size;
	uint16		data_version;

	o_class = (OClass *) palloc(sizeof(OClass));
	len = offsetof(OClass, attrs);
	Assert((ptr - data) + len <= length);
	memcpy(o_class, ptr, len);
	ptr += len;
	if (o_class->data_version > ORIOLEDB_SYS_TREE_VERSION)
		elog(FATAL,
			 "ORIOLEDB_SYS_TREE_VERSION %u of OrioleDB cluster is not among supported for conversion to %u",
			 o_class->data_version, ORIOLEDB_SYS_TREE_VERSION);
	data_version = o_class->data_version;
	o_class->data_version = ORIOLEDB_SYS_TREE_VERSION;

	attrs_size = o_class->natts * sizeof(FormData_pg_attribute);
	vers_size = o_class->natts * sizeof(XLogRecPtr);

	/* The versions follow the attributes at an aligned offset. */
	o_class->attrs = MemoryContextAlloc(mcxt, MAXALIGN(attrs_size) + vers_size);
	o_class->attr_versions = (XLogRecPtr *) ((char *) o_class->attrs +
											 MAXALIGN(attrs_size));
	Assert((ptr - data) + attrs_size <= length);
	memcpy(o_class->attrs, ptr, attrs_size);
	ptr += attrs_size;
	if (data_version >= 2)
	{
		Assert((ptr - data) + vers_size == length);
		memcpy(o_class->attr_versions, ptr, vers_size);
		ptr += vers_size;
	}
	else
	{
		/* version 1 entries have no attribute versions */
		Assert((ptr - data) == length);
		memset(o_class->attr_versions, 0, vers_size);
	}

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

TupleDesc
o_class_cache_search_tupdesc(Oid cc_reloid)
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

#ifdef HEAP_IS_DATUM
		/* Restore the identity and versions used to form stored composites. */
		if (OidIsValid(o_class->reltype))
		{
			result->tdtypeid = o_class->reltype;
			for (int i = 0; i < o_class->natts; i++)
				TupleDescSetAttrVersion(result, i + 1, o_class->attr_versions[i]);
			TupleDescSetVersion(result, o_class->natts > 0 ?
								o_class->attr_versions[o_class->natts - 1] : InvalidXLogRecPtr);
		}
#endif

		result->tdrefcount = 0;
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
