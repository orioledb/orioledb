/*-------------------------------------------------------------------------
 *
 *  o_database_cache.c
 *		Routines for orioledb database cache.
 *
 * database_cache is tree that contains cached metadata from pg_database.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/catalog/o_database_cache.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "orioledb.h"

#include "catalog/o_sys_cache.h"

#include "catalog/pg_collation.h"
#include "catalog/pg_database.h"
#if PG_VERSION_NUM >= 180000
#include "utils/memutils.h"
#endif
#include "utils/syscache.h"
#include "mb/pg_wchar.h"

static OSysCache *database_cache = NULL;

typedef struct ODatabase
{
	OSysCacheKey1 key;
	uint16		data_version;
	int32		encoding;
	char		datlocprovider;
#if PG_VERSION_NUM >= 170000
	char	   *datlocale;
	char	   *daticurules;
#endif
	char	   *datcollate;
#if PG_VERSION_NUM >= 180000
	char	   *datctype;
#endif
} ODatabase;

static void o_database_cache_fill_entry(Pointer *entry_ptr, OSysCacheKey *key,
										Pointer arg);
static void o_database_cache_free_entry(Pointer entry);
static Pointer o_database_cache_serialize_entry(Pointer entry, int *len);
static Pointer o_database_cache_deserialize_entry(MemoryContext mcxt,
												  Pointer data, Size length);

O_SYS_CACHE_FUNCS(database_cache, ODatabase, 1);

static OSysCacheFuncs database_cache_funcs =
{
	.free_entry = o_database_cache_free_entry,
	.fill_entry = o_database_cache_fill_entry,
	.toast_serialize_entry = o_database_cache_serialize_entry,
	.toast_deserialize_entry = o_database_cache_deserialize_entry,
};

/*
 * Initializes the database sys cache memory.
 */
O_SYS_CACHE_INIT_FUNC(database_cache)
{
	Oid			keytypes[] = {OIDOID};

	database_cache = o_create_sys_cache(SYS_TREES_DATABASE_CACHE, true,
										DatabaseOidIndexId, DATABASEOID, 1,
										keytypes, 0, fastcache, mcxt,
										&database_cache_funcs);
}

static void
o_database_cache_fill_entry(Pointer *entry_ptr, OSysCacheKey *key,
							Pointer arg)
{
	HeapTuple	databasetup;
	Form_pg_database dbform;
	ODatabase  *o_database = (ODatabase *) *entry_ptr;
	MemoryContext prev_context;
	Oid			dboid;
	Datum		datum;
	bool		isNull;

	dboid = DatumGetObjectId(key->keys[0]);

	databasetup = SearchSysCache1(DATABASEOID, key->keys[0]);
	if (!HeapTupleIsValid(databasetup))
		elog(ERROR, "cache lookup failed for database (%u)", dboid);
	dbform = (Form_pg_database) GETSTRUCT(databasetup);

	prev_context = MemoryContextSwitchTo(database_cache->mcxt);
	if (o_database != NULL)		/* Existed o_database updated */
	{
		Assert(false);
	}
	else
	{
		o_database = palloc0(sizeof(ODatabase));
		*entry_ptr = (Pointer) o_database;
	}

	o_database->data_version = ORIOLEDB_SYS_TREE_VERSION;
	o_database->encoding = dbform->encoding;
	o_database->datlocprovider = dbform->datlocprovider;

	datum = SysCacheGetAttr(DATABASEOID, databasetup,
							Anum_pg_database_datcollate, &isNull);
	if (!isNull)
		o_database->datcollate = TextDatumGetCString(datum);
	else
		o_database->datcollate = NULL;

#if PG_VERSION_NUM >= 170000
	datum = SysCacheGetAttr(DATABASEOID, databasetup,
							Anum_pg_database_datlocale, &isNull);
	if (!isNull)
		o_database->datlocale = TextDatumGetCString(datum);
	else
		o_database->datlocale = NULL;

	datum = SysCacheGetAttr(DATABASEOID, databasetup,
							Anum_pg_database_daticurules, &isNull);
	if (!isNull)
		o_database->daticurules = TextDatumGetCString(datum);
	else
		o_database->daticurules = NULL;
#endif

#if PG_VERSION_NUM >= 180000
	datum = SysCacheGetAttr(DATABASEOID, databasetup,
							Anum_pg_database_datctype, &isNull);
	if (!isNull)
		o_database->datctype = TextDatumGetCString(datum);
	else
		o_database->datctype = NULL;
#endif

	MemoryContextSwitchTo(prev_context);
	ReleaseSysCache(databasetup);
}

static void
o_database_cache_free_entry(Pointer entry)
{
	pfree(entry);
}

int32
o_database_cache_get_database_encoding(void)
{
	XLogRecPtr	cur_lsn;
	ODatabase  *o_database;

	o_sys_cache_set_datoid_lsn(&cur_lsn, NULL);
	o_database = o_database_cache_search(Template1DbOid, Template1DbOid, cur_lsn,
										 database_cache->nkeys);
	return o_database ? o_database->encoding : PG_SQL_ASCII;
}

void
o_database_cache_set_database_encoding(void)
{
	int32		encoding = o_database_cache_get_database_encoding();

	SetDatabaseEncoding(encoding);
}

#if PG_VERSION_NUM >= 180000
static struct pg_locale_struct o_default_locale;
static pg_locale_t prev_default_locale = NULL;
static bool o_default_locale_installed = false;
static bool o_default_locale_initialized = false;

/* Remember the previous value of default_locale.  */
static pg_locale_t
o_database_cache_install_default_locale(void)
{
	if (!o_default_locale_installed)
	{
		prev_default_locale = default_locale;
		o_default_locale_installed = true;
	}

	default_locale = &o_default_locale;
	return default_locale;
}

/* Restore the previous default_locale.  */
void
o_database_cache_restore_default_locale(void)
{
	/* We didn't change default locale.  */
	if (!o_default_locale_installed)
		return;

	default_locale = prev_default_locale;
	prev_default_locale = NULL;
	o_default_locale_installed = false;
}
#endif

#if PG_VERSION_NUM >= 170000
void
o_database_cache_set_default_locale_provider(void)
{
	XLogRecPtr	cur_lsn;
	ODatabase  *o_database;

	o_sys_cache_set_datoid_lsn(&cur_lsn, NULL);
	o_database = o_database_cache_search(Template1DbOid, Template1DbOid, cur_lsn,
										 database_cache->nkeys);
	if (o_database)
	{
#if PG_VERSION_NUM >= 180000
		pg_locale_t loc = o_database_cache_install_default_locale();

		/*
		 * template1's locale is constant for the life of the process, so
		 * initialize the shared struct only once.  Re-running
		 * init_pg_locale_*() on every checkpoint would leak the previously
		 * allocated locale resources (e.g. the ICU collator), since
		 * pg_locale_t has no public deinitializer.
		 */
		if (!o_default_locale_initialized)
		{
			if (o_database->datlocprovider == COLLPROVIDER_BUILTIN)
			{
				init_pg_locale_builtin(loc, o_database->datlocale,
									   TopMemoryContext);
			}
			else if (o_database->datlocprovider == COLLPROVIDER_ICU)
			{
				init_pg_locale_icu(loc, o_database->datlocale,
								   o_database->daticurules, true,
								   TopMemoryContext);
			}
			else if (o_database->datlocprovider == COLLPROVIDER_LIBC)
			{
				init_pg_locale_libc(loc, o_database->datcollate,
									o_database->datctype);
			}
#if PG_VERSION_NUM >= 190000
			loc->is_default = true;
#endif
			o_default_locale_initialized = true;
		}
#else
		if (o_database->datlocprovider == COLLPROVIDER_BUILTIN)
		{
			default_locale.info.builtin.locale = MemoryContextStrdup(TopMemoryContext,
																	 o_database->datlocale);
		}
		else if (o_database->datlocprovider == COLLPROVIDER_ICU)
		{
			make_icu_collator(o_database->datlocale, o_database->daticurules,
							  &default_locale);
		}
		default_locale.provider = o_database->datlocprovider;
		default_locale.deterministic = true;
#endif
	}
	else
	{
#if PG_VERSION_NUM >= 180000
		pg_locale_t loc = o_default_locale_installed ? &o_default_locale : NULL;
#else
		pg_locale_t loc = &default_locale;
#endif
		if (loc != NULL)
		{
#if PG_VERSION_NUM < 190000
			loc->provider = COLLPROVIDER_DEFAULT;
#endif
			loc->deterministic = true;
		}
	}
}
#endif

void
o_database_cache_set_lc_collate(void)
{
	XLogRecPtr	cur_lsn;
	ODatabase  *o_database;

	o_sys_cache_set_datoid_lsn(&cur_lsn, NULL);
	o_database = o_database_cache_search(Template1DbOid, Template1DbOid, cur_lsn,
										 database_cache->nkeys);
	if (o_database && o_database->datcollate)
	{
		if (pg_perm_setlocale(LC_COLLATE, o_database->datcollate) == NULL)
			ereport(FATAL,
					(errmsg("database locale is incompatible with operating system"),
					 errdetail("The database was initialized with LC_COLLATE \"%s\", "
							   " which is not recognized by setlocale().", o_database->datcollate),
					 errhint("Recreate the database with another locale or install the missing locale.")));
	}
}

static Pointer
o_database_cache_serialize_entry(Pointer entry, int *len)
{
	StringInfoData str;
	ODatabase  *o_database = (ODatabase *) entry;

	if (o_database->data_version != ORIOLEDB_SYS_TREE_VERSION)
		elog(FATAL,
			 "ORIOLEDB_SYS_TREE_VERSION %u of OrioleDB cluster is not among supported for conversion from %u",
			 o_database->data_version, ORIOLEDB_SYS_TREE_VERSION);

	initStringInfo(&str);
	appendBinaryStringInfo(&str, (Pointer) o_database,
						   offsetof(ODatabase, datlocprovider));

#if PG_VERSION_NUM >= 170000
	appendBinaryStringInfo(&str, ((Pointer) o_database) + offsetof(ODatabase, datlocprovider),
						   offsetof(ODatabase, datlocale) - offsetof(ODatabase, datlocprovider));
	o_serialize_string(o_database->datlocale, &str);
	o_serialize_string(o_database->daticurules, &str);
#else
	appendBinaryStringInfo(&str, ((Pointer) o_database) + offsetof(ODatabase, datlocprovider),
						   offsetof(ODatabase, datcollate) - offsetof(ODatabase, datlocprovider));
#endif
	o_serialize_string(o_database->datcollate, &str);

#if PG_VERSION_NUM >= 180000
	o_serialize_string(o_database->datctype, &str);
#endif

	*len = str.len;
	return str.data;
}

static Pointer
o_database_cache_deserialize_entry(MemoryContext mcxt, Pointer data,
								   Size length)
{
	Pointer		ptr = data;
	ODatabase  *o_database;
	int			len;

	o_database = (ODatabase *) palloc0(sizeof(ODatabase));
	len = offsetof(ODatabase, datlocprovider);
	Assert((ptr - data) + len <= length);
	memcpy(o_database, ptr, len);
	ptr += len;
	if (o_database->data_version != ORIOLEDB_SYS_TREE_VERSION)
		elog(FATAL,
			 "ORIOLEDB_SYS_TREE_VERSION %u of OrioleDB cluster is not among supported for conversion to %u",
			 o_database->data_version, ORIOLEDB_SYS_TREE_VERSION);

#if PG_VERSION_NUM >= 170000
	len = offsetof(ODatabase, datlocale) - offsetof(ODatabase, datlocprovider);
#else
	len = offsetof(ODatabase, datcollate) - offsetof(ODatabase, datlocprovider);
#endif
	Assert((ptr - data) + len <= length);
	memcpy(((Pointer) o_database) + offsetof(ODatabase, datlocprovider), ptr, len);
	ptr += len;

#if PG_VERSION_NUM >= 170000
	o_database->datlocale = o_deserialize_string(&ptr);
	o_database->daticurules = o_deserialize_string(&ptr);
#endif

	if ((ptr - data) != length)
		o_database->datcollate = o_deserialize_string(&ptr);

#if PG_VERSION_NUM >= 180000
	if ((ptr - data) != length)
		o_database->datctype = o_deserialize_string(&ptr);
#endif

	return (Pointer) o_database;
}
