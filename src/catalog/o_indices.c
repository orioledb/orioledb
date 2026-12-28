/*-------------------------------------------------------------------------
 *
 * o_indices.c
 * 		Routines for orioledb indices system tree.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/catalog/o_indices.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "orioledb.h"

#include "btree/btree.h"
#include "catalog/indices.h"
#include "catalog/o_indices.h"
#include "catalog/o_sys_cache.h"
#include "catalog/o_tables.h"
#include "checkpoint/checkpoint.h"
#include "commands/defrem.h"
#include "recovery/recovery.h"
#include "tableam/descr.h"
#include "tuple/slot.h"
#include "tuple/toast.h"
#include "utils/planner.h"

#include "access/genam.h"
#include "access/relation.h"
#include "access/table.h"
#include "executor/execExpr.h"
#include "executor/functions.h"
#include "catalog/pg_opclass_d.h"
#include "catalog/pg_tablespace_d.h"
#include "catalog/pg_type_d.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "optimizer/optimizer.h"
#include "utils/builtins.h"
#include "utils/lsyscache.h"
#include "utils/rel.h"

PG_FUNCTION_INFO_V1(orioledb_index_oids);
PG_FUNCTION_INFO_V1(orioledb_index_description);
PG_FUNCTION_INFO_V1(orioledb_index_rows);

static uint32 increment_or_reset_o_index_version(uint32 version, OIndexVersionMode ixVerMode);

static OIndex *make_ctid_o_index(OTable *table, OIndexVersionMode ixVerMode);

static BTreeDescr *
oIndicesGetBTreeDesc(void *arg)
{
	BTreeDescr *desc = (BTreeDescr *) arg;

	return desc;
}

static uint32
oIndicesGetKeySize(void *arg)
{
	return sizeof(OIndexChunkKey);
}

static uint32
oIndicesGetMaxChunkSize(void *key, void *arg)
{
	uint32		max_chunk_size;

	max_chunk_size = MAXALIGN_DOWN((O_BTREE_MAX_TUPLE_SIZE * 3 - MAXALIGN(sizeof(OIndexChunkKey))) / 3) - offsetof(OIndexChunk, data);

	return max_chunk_size;
}

static void
oIndicesUpdateKey(void *key, uint32 chunknum, void *arg)
{
	OIndexChunkKey *ckey = (OIndexChunkKey *) key;

	ckey->chunknum = chunknum;
}

static void *
oIndicesGetNextKey(void *key, void *arg)
{
	OIndexChunkKey *ckey = (OIndexChunkKey *) key;
	static OIndexChunkKey nextKey;

	nextKey = *ckey;
	if (likely(nextKey.oids.relnode != UINT32_MAX))
	{
		nextKey.oids.relnode++;
		nextKey.chunknum = 0;
	}
	else
	{
		/*
		 * There is no relnode above this one to name, and incrementing it
		 * wraps the bound round to zero -- below the very key it is supposed
		 * to sit above, so the caller reads or deletes none of this value's
		 * chunks.  Bound the key from above within itself instead: chunks are
		 * numbered upwards from zero, so no real one reaches UINT32_MAX, and
		 * the first key at or after that is whatever follows this tree.
		 */
		nextKey.chunknum = UINT32_MAX;
	}

	return &nextKey;
}

static OTuple
oIndicesCreateTuple(void *key, Pointer data, uint32 offset, uint32 chunknum,
					int length, void *arg)
{
	OIndexChunkKey *ckey = (OIndexChunkKey *) key;
	OIndexChunk *chunk;
	OTuple		result;

	ckey->chunknum = chunknum;

	chunk = (OIndexChunk *) palloc(offsetof(OIndexChunk, data) + length);
	chunk->key = *ckey;
	chunk->dataLength = length;
	memcpy(chunk->data, data + offset, length);

	result.data = (Pointer) chunk;
	result.formatFlags = 0;
	return result;
}

static OTuple
oIndicesCreateKey(void *key, uint32 chunknum, void *arg)
{
	OIndexChunkKey *ckey = (OIndexChunkKey *) key;
	OIndexChunkKey *ckeyCopy;
	OTuple		result;

	ckeyCopy = (OIndexChunkKey *) palloc(sizeof(OIndexChunkKey));
	*ckeyCopy = *ckey;

	result.data = (Pointer) ckeyCopy;
	result.formatFlags = 0;

	return result;
}

static Pointer
oIndicesGetTupleData(OTuple tuple, void *arg)
{
	OIndexChunk *chunk = (OIndexChunk *) tuple.data;

	return chunk->data;
}

static uint32
oIndicesGetTupleChunknum(OTuple tuple, void *arg)
{
	OIndexChunk *chunk = (OIndexChunk *) tuple.data;

	return chunk->key.chunknum;
}

static uint32
oIndicesGetTupleDataSize(OTuple tuple, void *arg)
{
	OIndexChunk *chunk = (OIndexChunk *) tuple.data;

	return chunk->dataLength;
}

static TupleFetchCallbackResult
oIndicesFetchCallback(OTuple tuple, OXid tupOxid, OSnapshot *oSnapshot,
					  bool deleted, void *arg, bool oxidIsFinished)
{
	OIndexChunkKey *tupleKey = (OIndexChunkKey *) tuple.data;
	OIndexChunkBoundKey *boundKey = (OIndexChunkBoundKey *) arg;

	/*
	 * reloid must match: relfilenumbers are reused, so a differing reloid on
	 * the same (datoid, relnode) means a DIFFERENT relation took over that
	 * relnode after a drop -- exactly the collision we must not resolve to.
	 */
	if (tupleKey->oids.datoid == boundKey->key.oids.datoid &&
		tupleKey->oids.reloid == boundKey->key.oids.reloid &&
		tupleKey->oids.relnode == boundKey->key.oids.relnode &&
		tupleKey->oids.spcoid == boundKey->key.oids.spcoid &&
		tupleKey->type == boundKey->key.type)
	{
		if (COMMITSEQNO_IS_INPROGRESS(oSnapshot->csn) &&
			(boundKey->key.version == O_TABLE_INVALID_VERSION ||
			 OXidIsValid(boundKey->oxid)))
		{
			if (!OXidIsValid(boundKey->oxid))
				boundKey->oxid = tupOxid;
			else if (boundKey->oxid != tupOxid)
				return OTupleFetchNotMatch;

			if (boundKey->key.version == O_TABLE_INVALID_VERSION)
				boundKey->key.version = tupleKey->version;
			else if (boundKey->key.version != tupleKey->version)
				return OTupleFetchNotMatch;

			if (boundKey->key.chunknum == tupleKey->chunknum)
			{
				boundKey->key.chunknum++;
				return OTupleFetchMatch;
			}
			else
				return OTupleFetchNotMatch;
		}

		if (boundKey->key.version == O_TABLE_INVALID_VERSION)
			boundKey->key.version = tupleKey->version;

		if (tupleKey->version > boundKey->key.version)
		{
			/*
			 * With an in-progress snapshot find_tuple_version() returns a
			 * committed tuple as it is and does not step back to an older
			 * version.  For the first chunk the caller gets that newer
			 * version, so the rest of the entry must be of it too.  A later
			 * chunk of a newer version is left over from a longer later
			 * version: recovery meets it when it replays an earlier version
			 * of an entry over chunks of a later one, e.g. after pg_rewind.
			 */
			if (oxidIsFinished && COMMITSEQNO_IS_INPROGRESS(oSnapshot->csn))
			{
				if (tupleKey->chunknum == 0)
				{
					boundKey->key.version = tupleKey->version;
					return OTupleFetchMatch;
				}
				return OTupleFetchNotMatch;
			}
			return OTupleFetchNext;
		}
		else if (tupleKey->version == boundKey->key.version)
			return OTupleFetchMatch;
		else
			return OTupleFetchNotMatch;
	}

	/*
	 * Return current tuple with unmatched key to iterator immediately to
	 * finish the scan.
	 */
	return OTupleFetchMatch;
}

static ToastAPI oIndicesToastAPI = {
	.getBTreeDesc = oIndicesGetBTreeDesc,
	.getBTreeVersion = NULL,
	.getBaseBTreeVersion = NULL,
	.getKeySize = oIndicesGetKeySize,
	.getMaxChunkSize = oIndicesGetMaxChunkSize,
	.updateKey = oIndicesUpdateKey,
	.getNextKey = oIndicesGetNextKey,
	.createTuple = oIndicesCreateTuple,
	.createKey = oIndicesCreateKey,
	.getTupleData = oIndicesGetTupleData,
	.getTupleChunknum = oIndicesGetTupleChunknum,
	.getTupleDataSize = oIndicesGetTupleDataSize,
	.deleteLogFullTuple = true,
	.fetchCallback = oIndicesFetchCallback
};

static void
make_builtin_field(OTableField *leafField, OTableIndexField *internalField,
				   Oid type, const char *name, int attnum, Oid opclass,
				   Oid hash_fn_oid)
{
	if (leafField)
	{
		*leafField = *o_tables_get_builtin_field(type);
		namestrcpy(&leafField->name, name);
	}
	if (internalField)
	{
		internalField->attnum = attnum;
		internalField->collation = InvalidOid;
		internalField->opclass = opclass;
		internalField->ordering = SORTBY_ASC;
		internalField->hash_fn_oid = hash_fn_oid;
	}
}

/*
 * Increment or reset index version according to OIndexVersionMode provided.
 *
 * Version is used as part of the sys-tree key for OIndex records.
 * Incrementing it guarantees that a newly created/recreated index metadata record
 * will not collide with an older incarnation that might still be visible under some
 * snapshot during recovery / logical decoding.
 *
 * If the previous version is invalid / uninitialized, start from 0.
 */
static uint32
increment_or_reset_o_index_version(uint32 version, OIndexVersionMode ixVerMode)
{
	if (ixVerMode == OIndexVersionReset)
		return 0;
	else if (ixVerMode == OIndexVersionPass)
		return (version == O_TABLE_INVALID_VERSION) ? 0 : (version + 1);
	else
	{
		Assert(false);
		return 0;
	}
}

static OIndex *
make_ctid_o_index(OTable *table, OIndexVersionMode ixVerMode)
{
	OIndex	   *result = (OIndex *) palloc0(sizeof(OIndex));
	int			i;
	int			nadded = 0;
	uint32		new_version;

	Assert(!table->has_primary);
	result->indexOids = table->oids;
	result->indexType = oIndexPrimary;
	namestrcpy(&result->name, "ctid_primary");
	result->tableOids = table->oids;
	result->table_persistence = table->persistence;
	result->primaryIsCtid = true;
	result->compress = table->primary_compress;
	result->fillfactor = table->fillfactor;
	result->indexOids.spcoid = table->oids.spcoid;
	Assert(result->indexOids.spcoid);
	result->nLeafFields = table->nfields + 1;
	if (table->index_bridging)
		result->nLeafFields++;
	result->nNonLeafFields = 1;
	result->nPrimaryFields = 0;
	result->nKeyFields = 1;
	result->nUniqueFields = 1;

	new_version = increment_or_reset_o_index_version(table->primary_ixversion, ixVerMode);
	result->indexVersion = new_version;

	/*
	 * Persist the current index incarnation version in OTable so that
	 * subsequent reads (recovery / decoding) can fetch the matching OIndex
	 * record by version.
	 */
	table->primary_ixversion = new_version;

	elog(DEBUG2, "[%s] oids [ %u %u %u ] version %u", __func__,
		 table->oids.datoid, table->oids.reloid, table->oids.relnode,
		 new_version);

	result->immediate = true;
	result->leafTableFields = (OTableField *) palloc0(sizeof(OTableField) * result->nLeafFields);
	result->leafFields = (OTableIndexField *) palloc0(sizeof(OTableIndexField) * result->nLeafFields);

	make_builtin_field(&result->leafTableFields[nadded++], &result->leafFields[0],
					   TIDOID, "ctid", SelfItemPointerAttributeNumber,
					   table->tid_btree_ops_oid,
					   table->tid_hash_fn_oid);

	result->bridging = table->index_bridging;
	if (table->index_bridging)
		make_builtin_field(&result->leafTableFields[nadded++], NULL,
						   TIDOID, "index_bridging_ctid", FirstLowInvalidHeapAttributeNumber,
						   table->tid_btree_ops_oid,
						   table->tid_hash_fn_oid);

	for (i = 0; i < table->nfields; i++)
		result->leafTableFields[nadded++] = table->fields[i];

	return result;
}

static int
find_existing_field(OIndex *index, int maxIndex, OTableIndexField *field)
{
	int			i;

	for (i = 0; i < maxIndex; i++)
	{
		if (field->attnum != EXPR_ATTNUM &&
			field->attnum == index->leafFields[i].attnum &&
			field->opclass == index->leafFields[i].opclass)
		{
			return i;
		}
	}
	return -1;
}

static OIndex *
make_primary_o_index(OTable *table, OIndexVersionMode ixVerMode)
{
	OTableIndex *tableIndex;
	OIndex	   *result = (OIndex *) palloc0(sizeof(OIndex));
	int			i;
	int			saved_nLeafFields;
	int			nadded = 0;
	uint32		new_version;
	MemoryContext mcxt;
	MemoryContext old_mcxt;

	Assert(table->has_primary && table->nindices >= 1);
	tableIndex = &table->indices[0];
	result->indexOids = tableIndex->oids;
	result->indexType = oIndexPrimary;
	namestrcpy(&result->name, tableIndex->name.data);
	Assert(tableIndex->type == oIndexPrimary);
	result->tableOids = table->oids;
	result->table_persistence = table->persistence;
	result->primaryIsCtid = false;
	if (OCompressIsValid(tableIndex->compress))
		result->compress = tableIndex->compress;
	else
		result->compress = table->primary_compress;
	result->fillfactor = table->fillfactor;
	result->indexOids.spcoid = tableIndex->oids.spcoid;
	Assert(result->indexOids.spcoid);
	saved_nLeafFields = table->nfields;
	result->nLeafFields = table->nfields;
	if (table->index_bridging)
		result->nLeafFields++;
	result->nNonLeafFields = tableIndex->nfields;
	result->nIncludedFields = tableIndex->nfields - tableIndex->nkeyfields;
	result->nPrimaryFields = 0;
	result->nKeyFields = tableIndex->nkeyfields;

	new_version = increment_or_reset_o_index_version(table->primary_ixversion, ixVerMode);
	result->indexVersion = new_version;

	/*
	 * Persist the current index incarnation version in OTable so that
	 * subsequent reads (recovery / decoding) can fetch the matching OIndex
	 * record by version.
	 */
	table->primary_ixversion = new_version;
	tableIndex->version = new_version;

	elog(DEBUG2, "[%s] oids [ %u %u %u ] version %u", __func__,
		 table->oids.datoid, table->oids.reloid, table->oids.relnode,
		 new_version);

	result->immediate = tableIndex->immediate;
	result->leafTableFields = (OTableField *) palloc0(sizeof(OTableField) * result->nLeafFields);
	result->leafFields = (OTableIndexField *) palloc0(sizeof(OTableIndexField) * result->nLeafFields);

	result->bridging = table->index_bridging;
	if (table->index_bridging)
		make_builtin_field(&result->leafTableFields[nadded++], NULL,
						   TIDOID, "index_bridging_ctid", FirstLowInvalidHeapAttributeNumber,
						   table->tid_btree_ops_oid,
						   table->tid_hash_fn_oid);

	/*
	 * TODO: We should probably use add_index_fields to not duplicate code,
	 * but now it should be rewritten
	 */
	for (i = 0; i < saved_nLeafFields; i++)
		result->leafTableFields[nadded++] = table->fields[i];

	/* Switching context to store duplicates */
	mcxt = OGetIndexContext(result);
	old_mcxt = MemoryContextSwitchTo(mcxt);

	nadded = 0;
	for (i = 0; i < result->nNonLeafFields; i++)
	{
		int			found_attnum;

		found_attnum = find_existing_field(result, nadded, &tableIndex->fields[i]);
		if (found_attnum >= 0)
		{
			List	   *duplicate;

			if (i < result->nKeyFields)
				result->nKeyFields--;
			else
				result->nIncludedFields--;

			/* (fieldnum, original fieldnum) */
			/* cppcheck-suppress unknownEvaluationOrder */
			duplicate = list_make2_int(nadded, found_attnum);
			result->duplicates = lappend(result->duplicates, duplicate);
			continue;
		}

		result->leafFields[nadded++] = tableIndex->fields[i];
	}
	MemoryContextSwitchTo(old_mcxt);
	Assert(nadded <= result->nNonLeafFields);
	result->nUniqueFields = result->nKeyFields;
	result->nNonLeafFields = nadded;

	return result;
}

static void
add_index_fields(OIndex *index, OTable *table, OTableIndex *tableIndex, int *nadded, bool fillPrimary)
{
	int			i;
	int			expr_field = 0;
	int			init_nKeyFields = index->nKeyFields;

	if (tableIndex)
	{
		int			nFields = fillPrimary ? tableIndex->nkeyfields : tableIndex->nfields;

		for (i = 0; i < nFields; i++)
		{
			int			attnum = tableIndex->fields[i].attnum;
			int			found_attnum;

			found_attnum = find_existing_field(index, *nadded, &tableIndex->fields[i]);
			if (found_attnum >= 0)
			{
				if (fillPrimary)
					index->primaryFieldsAttnums[index->nPrimaryFields++] = found_attnum + 1;
				else
				{
					List	   *duplicate;

					if (i < init_nKeyFields)
						index->nKeyFields--;
					else
						index->nIncludedFields--;

					Assert(CurrentMemoryContext == index->index_mctx);
					/* (fieldnum, original fieldnum) */
					/* cppcheck-suppress unknownEvaluationOrder */
					duplicate = list_make2_int(*nadded, found_attnum);
					index->duplicates = lappend(index->duplicates, duplicate);
				}

				continue;
			}

			if (attnum != EXPR_ATTNUM)
				index->leafTableFields[*nadded] = table->fields[attnum];
			else
				index->leafTableFields[*nadded] = tableIndex->exprfields[expr_field++];
			Assert(index->leafTableFields[*nadded].typid);
			index->leafFields[*nadded] = tableIndex->fields[i];
			if (fillPrimary)
				index->primaryFieldsAttnums[index->nPrimaryFields++] = *nadded + 1;
			(*nadded)++;
		}
	}
	else
	{
		make_builtin_field(&index->leafTableFields[*nadded], &index->leafFields[*nadded],
						   TIDOID, "ctid", SelfItemPointerAttributeNumber,
						   table->tid_btree_ops_oid,
						   table->tid_hash_fn_oid);
		if (fillPrimary)
			index->primaryFieldsAttnums[index->nPrimaryFields++] = *nadded + 1;
		(*nadded)++;
	}
}

static OIndex *
make_secondary_o_index(OTable *table, OTableIndex *tableIndex, OIndexVersionMode ixVerMode)
{
	OTableIndex *primary = NULL;
	OIndex	   *result = (OIndex *) palloc0(sizeof(OIndex));
	uint32		new_version;
	int			nadded;
	MemoryContext mcxt;
	MemoryContext old_mcxt;

	result->indexOids = tableIndex->oids;
	result->indexType = tableIndex->type;

	new_version = increment_or_reset_o_index_version(tableIndex->version, ixVerMode);
	result->indexVersion = new_version;
	tableIndex->version = new_version;

	elog(DEBUG2, "[%s] oids [ %u %u %u ] version %u", __func__,
		 tableIndex->oids.datoid, tableIndex->oids.reloid, tableIndex->oids.relnode,
		 new_version);

	namestrcpy(&result->name, tableIndex->name.data);
	result->tableOids = table->oids;
	result->table_persistence = table->persistence;
	result->primaryIsCtid = !table->has_primary;
	result->bridging = table->index_bridging;
	result->compress = tableIndex->compress;
	result->fillfactor = tableIndex->fillfactor;
	result->indexOids.spcoid = tableIndex->oids.spcoid;
	Assert(result->indexOids.spcoid);
	result->nulls_not_distinct = tableIndex->nulls_not_distinct;
	result->nIncludedFields = tableIndex->nfields - tableIndex->nkeyfields;
	result->nLeafFields = tableIndex->nfields;

	if (table->has_primary)
	{
		primary = &table->indices[0];
		Assert(primary->type == oIndexPrimary);
		result->nLeafFields += primary->nfields;
	}
	else
		result->nLeafFields++;

	result->nNonLeafFields = result->nLeafFields;
	result->leafTableFields = (OTableField *) palloc0(sizeof(OTableField) * result->nLeafFields);
	result->leafFields = (OTableIndexField *) palloc0(sizeof(OTableIndexField) * result->nLeafFields);
	result->nKeyFields = tableIndex->nkeyfields;
	result->immediate = tableIndex->immediate;

	nadded = 0;
	/* Switching context to store duplicates */
	mcxt = OGetIndexContext(result);
	old_mcxt = MemoryContextSwitchTo(mcxt);
	result->predicate = list_copy_deep(tableIndex->predicate);
	if (result->predicate)
		result->predicate_str = pstrdup(tableIndex->predicate_str);
	result->expressions = list_copy_deep(tableIndex->expressions);
	if (tableIndex->type == oIndexExclusion)
	{
		result->exclops = palloc0(tableIndex->nkeyfields * sizeof(Oid));
		memcpy(result->exclops, tableIndex->exclops, tableIndex->nkeyfields * sizeof(Oid));
	}
	add_index_fields(result, table, tableIndex, &nadded, false);
	if (tableIndex->nfields == tableIndex->nkeyfields)
		result->nKeyFields = nadded;
	Assert(nadded <= tableIndex->nfields);
	add_index_fields(result, table, primary, &nadded, true);
	Assert(nadded <= result->nLeafFields);
	MemoryContextSwitchTo(old_mcxt);
	result->nLeafFields = nadded;
	result->nNonLeafFields = nadded;

	if (tableIndex->type == oIndexUnique)
		result->nUniqueFields = result->nKeyFields;
	else
		result->nUniqueFields = result->nNonLeafFields;

	return result;
}

static OIndex *
make_toast_o_index(OTable *table, OIndexVersionMode ixVerMode)
{
	OTableIndex *primary = NULL;
	OIndex	   *result = (OIndex *) palloc0(sizeof(OIndex));
	uint32		new_version;
	int			nadded;

	new_version = increment_or_reset_o_index_version(table->toast_ixversion, ixVerMode);
	result->indexVersion = new_version;

	/*
	 * Persist the current index incarnation version in OTable so that
	 * subsequent reads (recovery / decoding) can fetch the matching OIndex
	 * record by version.
	 */
	table->toast_ixversion = new_version;

	result->indexOids = table->toast_oids;
	result->indexType = oIndexToast;
	namestrcpy(&result->name, "toast");
	result->tableOids = table->oids;
	result->table_persistence = table->persistence;
	result->primaryIsCtid = !table->has_primary;
	result->compress = table->toast_compress;
	result->fillfactor = HEAP_DEFAULT_FILLFACTOR;
	result->indexOids.spcoid = table->oids.spcoid;
	Assert(result->indexOids.spcoid);
	if (table->has_primary)
	{
		primary = &table->indices[0];
		Assert(primary->type == oIndexPrimary);
		result->nLeafFields = primary->nfields;
		result->nNonLeafFields = primary->nkeyfields;
		result->nKeyFields = primary->nkeyfields;
	}
	else
	{
		/* ctid_primary case */
		result->nLeafFields = 1;
		result->nNonLeafFields = 1;
		result->nKeyFields = 1;
	}
	result->nLeafFields += TOAST_LEAF_FIELDS_NUM;
	result->nNonLeafFields += TOAST_NON_LEAF_FIELDS_NUM;
	result->immediate = true;

	elog(DEBUG2, "[%s] oids [ %u %u %u ] version %u", __func__,
		 table->oids.datoid, table->oids.reloid, table->oids.relnode,
		 new_version);

	result->leafTableFields = (OTableField *) palloc0(sizeof(OTableField) * result->nLeafFields);
	result->leafFields = (OTableIndexField *) palloc0(sizeof(OTableIndexField) * result->nLeafFields);

	nadded = 0;
	add_index_fields(result, table, primary, &nadded, true);
	make_builtin_field(&result->leafTableFields[nadded], &result->leafFields[nadded],
					   INT2OID, "attnum", FirstLowInvalidHeapAttributeNumber,
					   INT2_BTREE_OPS_OID,
					   table->int2_hash_fn_oid);
	nadded++;
	make_builtin_field(&result->leafTableFields[nadded], &result->leafFields[nadded],
					   INT4OID, "chunknum", FirstLowInvalidHeapAttributeNumber,
					   INT4_BTREE_OPS_OID,
					   table->int4_hash_fn_oid);
	nadded++;
	Assert(nadded <= result->nNonLeafFields);
	result->nUniqueFields = nadded;
	result->nNonLeafFields = nadded;
	make_builtin_field(&result->leafTableFields[nadded], NULL,
					   BYTEAOID, "data", FirstLowInvalidHeapAttributeNumber,
					   InvalidOid, InvalidOid);
	nadded++;
	Assert(nadded <= result->nLeafFields);
	result->nLeafFields = nadded;

	return result;
}

static OIndex *
make_bridge_o_index(OTable *table, OIndexVersionMode ixVerMode)
{
	OTableIndex *primary = NULL;
	OIndex	   *result = (OIndex *) palloc0(sizeof(OIndex));
	uint32		new_version;
	int			nadded;

	new_version = increment_or_reset_o_index_version(table->bridge_ixversion, ixVerMode);
	result->indexVersion = new_version;

	/*
	 * Persist the current index incarnation version in OTable so that
	 * subsequent reads (recovery / decoding) can fetch the matching OIndex
	 * record by version.
	 */
	table->bridge_ixversion = new_version;

	result->indexOids = table->bridge_oids;
	result->indexType = oIndexBridge;
	namestrcpy(&result->name, "index_bridge");
	result->tableOids = table->oids;
	result->bridging = true;
	result->table_persistence = table->persistence;
	result->primaryIsCtid = !table->has_primary;
	result->compress = table->primary_compress;
	result->nLeafFields = 1;
	result->indexOids.spcoid = table->oids.spcoid;
	if (table->has_primary)
	{
		primary = &table->indices[0];
		Assert(primary->type == oIndexPrimary);
		result->nLeafFields += primary->nfields;
	}
	else
		result->nLeafFields++;
	result->nNonLeafFields = 1;
	result->nKeyFields = 1;
	result->nUniqueFields = 1;
	result->leafTableFields = (OTableField *) palloc0(sizeof(OTableField) * result->nLeafFields);
	result->leafFields = (OTableIndexField *) palloc0(sizeof(OTableIndexField) * result->nLeafFields);

	nadded = 0;
	make_builtin_field(&result->leafTableFields[0], &result->leafFields[0],
					   TIDOID, "index_bridging_ctid", FirstLowInvalidHeapAttributeNumber,
					   table->tid_btree_ops_oid,
					   table->tid_hash_fn_oid);
	nadded++;

	add_index_fields(result, table, primary, &nadded, true);
	Assert(nadded == result->nLeafFields);
	result->nLeafFields = nadded;

	return result;
}

void
free_o_index(OIndex *o_index)
{
	Assert(o_index != NULL);

	pfree(o_index->leafTableFields);
	pfree(o_index->leafFields);
	if (o_index->index_mctx)
	{
		MemoryContextDelete(o_index->index_mctx);
	}
	pfree(o_index);
}

void
o_serialize_string(char *serialized, StringInfo str)
{
	size_t		str_len = serialized ? strlen(serialized) + 1 : 0;

	appendBinaryStringInfo(str, (Pointer) &str_len, sizeof(size_t));
	if (serialized)
		appendBinaryStringInfo(str, serialized, str_len);
}

char *
o_deserialize_string(Pointer *ptr)
{
	char	   *result = NULL;
	size_t		str_len;
	int			len;

	len = sizeof(size_t);
	memcpy(&str_len, *ptr, len);
	*ptr += len;

	if (str_len != 0)
	{
		len = str_len;
		result = (char *) palloc(len);
		memcpy(result, *ptr, len);
		*ptr += len;
	}

	return result;
}

/*
 * Bounds-checking variant of o_deserialize_string().  Returns false if the
 * remaining data is too short, leaving *ptr and *out unchanged.
 */
bool
o_deserialize_string_safe(Pointer *ptr, Pointer data, Size length, char **out)
{
	size_t		str_len;
	Pointer		next = *ptr;
	Size		used = (Size) (next - data);

	if (used > length || sizeof(size_t) > length - used)
		return false;
	memcpy(&str_len, next, sizeof(size_t));
	next += sizeof(size_t);

	if (str_len != 0)
	{
		used = (Size) (next - data);
		if (used > length || str_len > length - used ||
			((char *) next)[str_len - 1] != '\0')
			return false;
		*out = (char *) palloc(str_len);
		memcpy(*out, next, str_len);
		next += str_len;
	}
	else
		*out = NULL;

	*ptr = next;
	return true;
}

#ifdef IS_DEV

/*
 * How much of the blob a test wrapper tells the deserializer it may read.
 *
 * A wrapper builds a well-formed blob and hands over its real length, which
 * only ever exercises the terminator check -- the bounds checks cannot fire
 * on input that is exactly the right size.  A negative claim means "the real
 * length"; anything else is passed through as the caller wrote it, so a test
 * can claim a blob is shorter than it is and reach the truncation paths.
 */
static Size
o_test_claimed_length(int32 claimed, int real)
{
	return claimed < 0 ? (Size) real : (Size) claimed;
}

PG_FUNCTION_INFO_V1(orioledb_test_deserialize_string);

/*
 * Test-only wrapper for o_deserialize_string_safe().  The bytea contains the
 * string payload; add its native length prefix but no implicit terminator.
 */
Datum
orioledb_test_deserialize_string(PG_FUNCTION_ARGS)
{
	bytea	   *value = PG_GETARG_BYTEA_PP(0);
	int32		claimed = PG_GETARG_INT32(1);
	size_t		str_len = VARSIZE_ANY_EXHDR(value);
	StringInfoData serialized;
	Pointer		ptr;
	char	   *out = NULL;
	bool		valid;

	initStringInfo(&serialized);
	appendBinaryStringInfo(&serialized, (Pointer) &str_len, sizeof(str_len));
	appendBinaryStringInfo(&serialized, VARDATA_ANY(value), str_len);
	ptr = serialized.data;
	valid = o_deserialize_string_safe(&ptr, serialized.data,
									  o_test_claimed_length(claimed,
															serialized.len),
									  &out);

	if (out != NULL)
		pfree(out);
	pfree(serialized.data);
	PG_FREE_IF_COPY(value, 0);

	PG_RETURN_BOOL(valid);
}

PG_FUNCTION_INFO_V1(orioledb_test_deserialize_node);

/*
 * Test-only wrapper for o_deserialize_node_safe(), in the same shape.  The
 * version stamp is a parameter so that a test can ask for the branch that
 * does not parse the blob: stringToNode() on a deliberately malformed one
 * would elog before the return value could be examined, while the
 * incompatible-version branch still reads the string to the terminator and
 * is therefore just as good at showing an overread.
 */
Datum
orioledb_test_deserialize_node(PG_FUNCTION_ARGS)
{
	bytea	   *value = PG_GETARG_BYTEA_PP(0);
	int32		pg_version = PG_GETARG_INT32(1);
	int32		claimed = PG_GETARG_INT32(2);
	size_t		node_str_len = VARSIZE_ANY_EXHDR(value);
	StringInfoData serialized;
	Pointer		ptr;
	Node	   *out = NULL;
	bool		valid;

	initStringInfo(&serialized);
	appendBinaryStringInfo(&serialized, (Pointer) &pg_version,
						   sizeof(pg_version));
	appendBinaryStringInfo(&serialized, (Pointer) &node_str_len,
						   sizeof(node_str_len));
	appendBinaryStringInfo(&serialized, VARDATA_ANY(value), node_str_len);
	ptr = serialized.data;
	valid = o_deserialize_node_safe(&ptr, serialized.data,
									o_test_claimed_length(claimed,
														  serialized.len),
									&out);

	pfree(serialized.data);
	PG_FREE_IF_COPY(value, 0);

	PG_RETURN_BOOL(valid);
}
#endif							/* IS_DEV */

/*
 * Set while deserializing an OTable/OIndex whose persisted node trees were
 * written by a different PostgreSQL major version: PostgreSQL's nodeToString
 * format is not stable across majors, so we can't (and must not, e.g. in a
 * catalog-free recovery worker) stringToNode such a blob.  We skip it and
 * record that the expressions need to be re-derived from the catalog and
 * rewritten -- see o_refresh_table_expressions().
 */
bool		o_node_deserialize_format_changed = false;

/*
 * Each serialized node blob is prefixed with the PG_VERSION_NUM that wrote it,
 * so a reader on a different major version can detect the incompatible
 * nodeToString format instead of parsing garbage.
 */
void
o_serialize_node(Node *node, StringInfo str)
{
	char	   *node_str;
	size_t		node_str_len;
	int32		pg_version = PG_VERSION_NUM;

	node_str = nodeToString(node);
	node_str_len = strlen(node_str) + 1;
	appendBinaryStringInfo(str, (Pointer) &pg_version, sizeof(pg_version));
	appendBinaryStringInfo(str, (Pointer) &node_str_len, sizeof(size_t));
	appendBinaryStringInfo(str, node_str, node_str_len);
	pfree(node_str);
}

/* True if a node blob written by pg_version can be parsed by this binary. */
static inline bool
o_node_version_compatible(int32 pg_version)
{
	return pg_version / 10000 == PG_VERSION_NUM / 10000;
}

/*
 * True if a serialized node string carries no actual node.  nodeToString()
 * renders an empty/NULL list as "<>", so such a blob loses nothing when it
 * cannot be parsed across majors -- only a non-empty tree marks the owning
 * index as needing orioledb_upgrade_refresh().
 */
static inline bool
o_node_str_is_empty(const char *node_str)
{
	return node_str[0] == '\0' || strcmp(node_str, "<>") == 0;
}

Node *
o_deserialize_node(Pointer *ptr)
{
	Node	   *result;
	size_t		node_str_len;
	int32		pg_version;

	memcpy(&pg_version, *ptr, sizeof(pg_version));
	*ptr += sizeof(pg_version);
	memcpy(&node_str_len, *ptr, sizeof(size_t));
	*ptr += sizeof(size_t);

	if (o_node_version_compatible(pg_version))
		result = stringToNode(*ptr);
	else
	{
		if (!o_node_str_is_empty(*ptr))
			o_node_deserialize_format_changed = true;
		result = NULL;
	}
	*ptr += node_str_len;
	return result;
}

/*
 * Bounds-checking variant of o_deserialize_node().  Returns false if the
 * remaining data is too short, leaving *ptr and *out unchanged.
 */
bool
o_deserialize_node_safe(Pointer *ptr, Pointer data, Size length, Node **out)
{
	size_t		node_str_len;
	int32		pg_version;
	Pointer		next = *ptr;
	Size		used = (Size) (next - data);

	if (used > length ||
		sizeof(pg_version) + sizeof(size_t) > length - used)
		return false;
	memcpy(&pg_version, next, sizeof(pg_version));
	next += sizeof(pg_version);
	memcpy(&node_str_len, next, sizeof(size_t));
	next += sizeof(size_t);

	/*
	 * Both readers below run to a terminator rather than to node_str_len:
	 * stringToNode() parses until the string ends, and o_node_str_is_empty()
	 * compares one.  A blob whose last byte is not \0 would take them past
	 * the end of the data, so the terminator has to be there before either of
	 * them sees the buffer.  o_serialize_node() writes strlen + 1, so a
	 * length of zero cannot be ours either.
	 *
	 * Do the arithmetic by subtraction in unsigned Size: a corrupted
	 * node_str_len near SIZE_MAX would wrap a sum and pass the check.
	 */
	used = (Size) (next - data);
	if (node_str_len == 0 || used > length ||
		node_str_len > length - used ||
		((char *) next)[node_str_len - 1] != '\0')
		return false;

	if (o_node_version_compatible(pg_version))
		*out = stringToNode(next);
	else
	{
		if (!o_node_str_is_empty(next))
			o_node_deserialize_format_changed = true;
		*out = NULL;
	}

	*ptr = next + node_str_len;
	return true;
}

static Pointer
serialize_o_index(OIndex *o_index, int *size)
{
	StringInfoData str;

	initStringInfo(&str);

	if (o_index->data_version != ORIOLEDB_SYS_TREE_VERSION)
		elog(FATAL,
			 "ORIOLEDB_SYS_TREE_VERSION %u of OrioleDB cluster is not among supported for conversion from %u",
			 o_index->data_version, ORIOLEDB_SYS_TREE_VERSION);

	appendBinaryStringInfo(&str,
						   (Pointer) o_index + offsetof(OIndex, tableOids),
						   offsetof(OIndex, leafTableFields) - offsetof(OIndex, tableOids));
	appendBinaryStringInfo(&str, (Pointer) o_index->leafTableFields,
						   o_index->nLeafFields * sizeof(o_index->leafTableFields[0]));
	appendBinaryStringInfo(&str, (Pointer) o_index->leafFields,
						   o_index->nLeafFields * sizeof(o_index->leafFields[0]));
	o_serialize_node((Node *) o_index->predicate, &str);
	/* always present, see serialize_o_table_index for the rationale */
	o_serialize_string(o_index->predicate_str, &str);
	o_serialize_node((Node *) o_index->expressions, &str);
	o_serialize_node((Node *) o_index->duplicates, &str);

	if (o_index->indexType == oIndexExclusion)
		appendBinaryStringInfo(&str, (Pointer) o_index->exclops, sizeof(Oid) * o_index->nKeyFields);
	appendBinaryStringInfo(&str, (Pointer) &o_index->immediate, sizeof(bool));

	/*
	 * CIC lifecycle state.  Encoded as a single trailing byte so records
	 * written before this field was introduced read back as
	 * OINDEX_STATE_VALID.  See deserialize_o_index().
	 */
	{
		uint8		state_byte = (uint8) o_index->state;

		appendBinaryStringInfo(&str, (Pointer) &state_byte, sizeof(state_byte));
	}

	*size = str.len;
	return str.data;
}

/*
 * Deserialize OIndex from toast data.  Returns NULL if the data is truncated
 * (e.g. due to missing toast chunks from a concurrent write race condition).
 */
static OIndex *
deserialize_o_index(OIndexChunkKey *key, Pointer data, Size length)
{
	Pointer		ptr = data;
	OIndex	   *oIndex;
	int			len;
	MemoryContext mcxt,
				old_mcxt;

	oIndex = (OIndex *) palloc0(sizeof(OIndex));
	oIndex->indexOids = key->oids;
	oIndex->indexType = key->type;
	oIndex->indexVersion = key->version;

	len = offsetof(OIndex, leafTableFields) - offsetof(OIndex, tableOids);
	if ((ptr - data) + len > length)
		goto truncated;
	memcpy((Pointer) oIndex + offsetof(OIndex, tableOids), ptr, len);
	ptr += len;
	if (oIndex->data_version != ORIOLEDB_SYS_TREE_VERSION)
		elog(FATAL,
			 "ORIOLEDB_SYS_TREE_VERSION %u of OrioleDB cluster is not among supported for conversion to %u",
			 oIndex->data_version, ORIOLEDB_SYS_TREE_VERSION);

	len = oIndex->nLeafFields * sizeof(OTableField);
	if ((ptr - data) + len > length)
		goto truncated;
	oIndex->leafTableFields = (OTableField *) palloc(len);
	memcpy(oIndex->leafTableFields, ptr, len);
	ptr += len;

	len = oIndex->nLeafFields * sizeof(OTableIndexField);
	if ((ptr - data) + len > length)
		goto truncated;
	oIndex->leafFields = (OTableIndexField *) palloc(len);
	memcpy(oIndex->leafFields, ptr, len);
	ptr += len;

	mcxt = OGetIndexContext(oIndex);
	old_mcxt = MemoryContextSwitchTo(mcxt);

	o_node_deserialize_format_changed = false;
	if (!o_deserialize_node_safe(&ptr, data, length,
								 (Node **) &oIndex->predicate))
	{
		MemoryContextSwitchTo(old_mcxt);
		goto truncated;
	}
	/* predicate_str is always present (see serialize_o_index) */
	if (!o_deserialize_string_safe(&ptr, data, length,
								   &oIndex->predicate_str))
	{
		MemoryContextSwitchTo(old_mcxt);
		goto truncated;
	}
	if (!o_deserialize_node_safe(&ptr, data, length,
								 (Node **) &oIndex->expressions))
	{
		MemoryContextSwitchTo(old_mcxt);
		goto truncated;
	}
	if (!o_deserialize_node_safe(&ptr, data, length,
								 (Node **) &oIndex->duplicates))
	{
		MemoryContextSwitchTo(old_mcxt);
		goto truncated;
	}
	MemoryContextSwitchTo(old_mcxt);

	/*
	 * If any of the node trees above was written by a different PG major it
	 * was skipped (its nodeToString format is unreadable here), leaving the
	 * list NULL.  Flag the index so o_index_fill_descr() refuses to use it
	 * until orioledb_upgrade_refresh() rewrites the trees.
	 */
	oIndex->refresh_exprs = o_node_deserialize_format_changed;

	if (oIndex->indexType == oIndexExclusion)
	{
		mcxt = OGetIndexContext(oIndex);
		old_mcxt = MemoryContextSwitchTo(mcxt);
		len = sizeof(Oid) * oIndex->nKeyFields;
		if ((ptr - data) + len > length)
		{
			MemoryContextSwitchTo(old_mcxt);
			goto truncated;
		}
		oIndex->exclops = (Oid *) palloc0(len);
		memcpy(oIndex->exclops, ptr, len);
		ptr += len;
		MemoryContextSwitchTo(old_mcxt);
	}

	len = sizeof(bool);
	if ((ptr - data) + len > length)
		goto truncated;
	memcpy(&oIndex->immediate, ptr, len);
	ptr += len;

	/*
	 * Trailing OIndexState byte.  Records written before this field was
	 * introduced have nothing here; default to OINDEX_STATE_VALID.
	 */
	if ((Size) (ptr - data) < length)
	{
		uint8		state_byte;

		if ((ptr - data) + sizeof(state_byte) > length)
			goto truncated;
		memcpy(&state_byte, ptr, sizeof(state_byte));
		ptr += sizeof(state_byte);
		oIndex->state = (OIndexState) state_byte;
	}
	else
		oIndex->state = OINDEX_STATE_VALID;

	if ((ptr - data) != length)
		goto truncated;

	return oIndex;

truncated:
	if (oIndex->leafTableFields)
		pfree(oIndex->leafTableFields);
	if (oIndex->leafFields)
		pfree(oIndex->leafFields);
	if (oIndex->index_mctx)
		MemoryContextDelete(oIndex->index_mctx);
	pfree(oIndex);
	return NULL;
}

/*
 * Make OIndex structure for provided OTable. OIndexVersionPass is used
 * to specify if OIndex is created by a DDL operation that may need old
 * OIndex to be used later in logical decoding. Otherwise
 * OIndexVersionReset should be passed.
 */
OIndexState o_index_initial_state_override = OINDEX_STATE_VALID;

OIndex *
make_o_index(OTable *table, OIndexNumber ixNum, OIndexVersionMode ixVerMode)
{
	bool		primaryIsCtid = table->nindices == 0 || table->indices[0].type != oIndexPrimary;
	OIndex	   *index;

	if (ixNum == PrimaryIndexNumber)
	{
		if (primaryIsCtid)
			index = make_ctid_o_index(table, ixVerMode);
		else
			index = make_primary_o_index(table, ixVerMode);
	}
	else if (ixNum == TOASTIndexNumber)
	{
		index = make_toast_o_index(table, ixVerMode);
	}
	else if (ixNum == BridgeIndexNumber)
	{
		index = make_bridge_o_index(table, ixVerMode);
	}
	else
	{
		OTableIndex *tableIndex;
		int			ctid_idx_off = 0;

		if (primaryIsCtid)
			ctid_idx_off++;

		Assert(ixNum - ctid_idx_off >= 0);
		tableIndex = &table->indices[ixNum - ctid_idx_off];

		index = make_secondary_o_index(table, tableIndex, ixVerMode);
	}

	index->data_version = ORIOLEDB_SYS_TREE_VERSION;

	/*
	 * Carry the table's "expressions written by another PG major" flag onto
	 * the index built from it.  The normal table-access path builds index
	 * descriptors from the OTable (not from the SYS_TREES_O_INDICES copy), so
	 * without this o_index_fill_descr() would not know to refuse the index
	 * after a cross-major pg_upgrade.  See OTable.refresh_exprs.
	 */
	index->refresh_exprs = table->refresh_exprs;

	/*
	 * Optional initial-state override for CREATE INDEX CONCURRENTLY. For
	 * ix_num == InvalidIndexNumber (when the caller is reusing an existing
	 * OIndex) and for primary/toast/bridge indexes we leave it alone; CIC
	 * only ever overrides for the fresh secondary it just appended to
	 * table->indices[].
	 */
	if (o_index_initial_state_override != OINDEX_STATE_VALID)
		index->state = o_index_initial_state_override;

	return index;
}

static void
fillFixedFormatSpec(TupleDesc tupdesc, OTupleFixedFormatSpec *spec,
					bool mayHaveToast, uint16 *primary_init_nfields)
{
	int			i,
				len = 0;
	int			natts;

	if (primary_init_nfields)
		natts = *primary_init_nfields;
	else
		natts = tupdesc->natts;
	for (i = 0; i < natts; i++)
	{
		Form_pg_attribute attr = TupleDescAttr(tupdesc, i);

		if (attr->attlen <= 0)
			break;

		len = att_align_nominal(len, attr->attalign);
		len += attr->attlen;
	}
	spec->natts = i;
	spec->len = len;
}

static int
attrnumber_cmp(const void *p1, const void *p2)
{
	AttrNumberMap n1 = *(const AttrNumberMap *) p1;
	AttrNumberMap n2 = *(const AttrNumberMap *) p2;

	if (n1.key != n2.key)
		return n1.key > n2.key ? 1 : -1;
	return 0;
}

static void
cache_scan_tupdesc_and_slot(OIndexDescr *index_descr, OIndex *oIndex)
{
	ListCell   *lc = NULL;
	List	   *duplicate = NIL;
	int			nfields;
	int			pk_nfields;
	int			i;
	int			pk_from = oIndex->nKeyFields + oIndex->nIncludedFields;
	int			nduplicates = list_length(oIndex->duplicates);
	int			cur_attr;

	/*
	 * TODO: Check why this called multiple times for ctid_primary during
	 * single CREATE INDEX
	 */

	if (!index_descr->primaryIsCtid)
	{

		pk_nfields = oIndex->nPrimaryFields;
		for (i = 0; i < oIndex->nPrimaryFields; i++)
		{
			AttrNumber	pk_attnum = oIndex->primaryFieldsAttnums[i] - 1;

			if (pk_attnum < pk_from)
				pk_nfields--;
		}
	}
	else
	{
		pk_nfields = 0;
	}

	nfields = pk_from + nduplicates + pk_nfields;
	index_descr->itupdesc = CreateTemplateTupleDesc(nfields);

	if (oIndex->duplicates != NIL)
		lc = list_head(oIndex->duplicates);
	if (lc != NULL)
		duplicate = (List *) lfirst(lc);

	cur_attr = 0;
	for (i = 0; i < nfields; i++)
	{
		if (duplicate != NIL && linitial_int(duplicate) == cur_attr)
		{
			int			src_attnum = lsecond_int(duplicate);

			lc = lnext(oIndex->duplicates, lc);
			if (lc != NULL)
				duplicate = (List *) lfirst(lc);
			else
				duplicate = NIL;

			TupleDescCopyEntry(index_descr->itupdesc, i + 1, index_descr->itupdesc, src_attnum + 1);
		}
		else
		{
			TupleDescCopyEntry(index_descr->itupdesc, i + 1, index_descr->nonLeafTupdesc, cur_attr + 1);
			cur_attr++;
		}
	}

	index_descr->index_slot = MakeSingleTupleTableSlot(index_descr->itupdesc, &TTSOpsOrioleDB);
}

/*
 * Redirect SQL-function calls in a compiled index expression/predicate to
 * o_fmgr_sql.
 *
 * ExecInitExpr/ExecInitQual give a SQL function PostgreSQL's native fmgr_sql,
 * which parses and executes the function body against the catalog.  In a
 * catalog-free context (recovery, checkpointer) there is no catalog, so such a
 * call crashes (native fmgr_sql segfaults in the executor).  o_fmgr_sql instead
 * evaluates the function from the parse trees cached in the OrioleDB proc
 * cache.  This mirrors the comparator fixup in descr.c; only relevant when the
 * syscache hooks are active (installed only outside a transaction), so the
 * caller gates on o_is_syscache_hooks_set().  fn_extra is cleared because the
 * SQLFunctionCache layout differs between fmgr_sql and o_fmgr_sql.
 */
static void
o_index_expr_redirect_sql_funcs(ExprState *state)
{
	int			i;

	if (state == NULL || !o_is_syscache_hooks_set())
		return;

	for (i = 0; i < state->steps_len; i++)
	{
		ExprEvalStep *step = &state->steps[i];
		FmgrInfo   *finfo = NULL;

		switch (ExecEvalStepOp(state, step))
		{
			case EEOP_FUNCEXPR:
			case EEOP_FUNCEXPR_STRICT:
			case EEOP_FUNCEXPR_FUSAGE:
			case EEOP_FUNCEXPR_STRICT_FUSAGE:
#if PG_VERSION_NUM >= 180000
			case EEOP_FUNCEXPR_STRICT_1:
			case EEOP_FUNCEXPR_STRICT_2:
#endif
			case EEOP_DISTINCT:
			case EEOP_NOT_DISTINCT:
			case EEOP_NULLIF:
				finfo = step->d.func.finfo;
				break;
			default:
				break;
		}

		if (finfo != NULL && step->d.func.fn_addr == fmgr_sql)
		{
			/*
			 * ExecInterpExpr calls the cached step->d.func.fn_addr directly
			 * (the finfo indirection is bypassed for speed), so redirect that
			 * copy; keep finfo consistent too.  fn_extra is cleared because
			 * the SQLFunctionCache layout differs between fmgr_sql and
			 * o_fmgr_sql.
			 */
			step->d.func.fn_addr = o_fmgr_sql;
			finfo->fn_addr = o_fmgr_sql;
			finfo->fn_extra = NULL;
		}
	}
}

/*
 * o_index_fill_descr()
 *
 * Initialize *descr from the catalog OIndex entry.
 *
 * The function resets the descriptor, copies identity fields (OIDs/name/version),
 * builds leaf/non-leaf tuple descriptors, fills per-field metadata (collation,
 * ordering, opclasses, comparators), and initializes predicate/expressions state.
 *
 * Base table dependency:
 * - For oIndexPrimary, additional data is taken from OTable (constraints and
 *   primary_init_nfields). The table is obtained using o_table_source/source).
 * - For other index types, o_table_source/source are currently unused.
 *
 * Memory/ownership:
 * - Descriptor-owned allocations are made in OGetIndexContext(descr).
 * - If OTable loaded from OTableFetchContext (when source == oTableSourceContext)
 *   it is freed before return.
 *
 * Requirements:
 * - oIndex != NULL, descr points to writable memory.
 */
void
o_index_fill_descr(OIndexDescr *descr, OIndex *oIndex, void *o_table_source, OTableSource source)
{
	int			i;
	int			maxTableAttnum = 0;
	uint16	   *primary_init_nfields = NULL;
	ListCell   *lc;
	MemoryContext mcxt,
				old_mcxt;
	bool		was_saving;

	Assert(oIndex != NULL);

	/*
	 * The index's expression/predicate node trees were carried over from a
	 * different PostgreSQL major by a cross-major pg_upgrade and dropped on
	 * read (their nodeToString format is not portable).  Using the index now
	 * would evaluate against missing trees and crash, so refuse until
	 * orioledb_upgrade_refresh() rewrites them in this server's format.
	 */
	if (oIndex->refresh_exprs)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("OrioleDB index \"%s\" has expressions stored by another PostgreSQL major version",
						oIndex->name.data),
				 errdetail("This happens after a cross-major pg_upgrade, before the carried-over index expressions have been rewritten."),
				 errhint("Run \"SELECT orioledb_upgrade_refresh();\" in this database before using the index.")));

	/*
	 * Defer invalidation messages while filling the index descriptor. Catalog
	 * lookups in oFillFieldOpClassAndComparator() can trigger
	 * AcceptInvalidationMessages(), which could free this descriptor while
	 * it's still being initialized.
	 */
	was_saving = o_start_saving_inval_messages();

	memset(descr, 0, sizeof(*descr));
	descr->oids = oIndex->indexOids;
	descr->tableOids = oIndex->tableOids;
	descr->version = oIndex->indexVersion;
	descr->refcnt = 0;
	descr->valid = true;
	descr->state = oIndex->state;
	descr->builderOxid = oIndex->createOxid;
	namestrcpy(&descr->name, oIndex->name.data);
	descr->leafTupdesc = o_table_fields_make_tupdesc(oIndex->leafTableFields,
													 oIndex->nLeafFields);

	if (oIndex->indexType == oIndexPrimary)
	{
		bool		free_oTable = false;
		OTable	   *oTable = NULL;

		Assert(o_table_source);

		if (source == oTableSourceContext)
		{
			oTable = o_tables_get_extended(descr->tableOids, *((OTableFetchContext *) o_table_source));
			free_oTable = (oTable != NULL);
		}
		else
		{
			oTable = (OTable *) o_table_source;
			Assert(oTable);
			free_oTable = false;
		}

		if (oTable)
		{
			/*
			 * The leaf tuple descriptor above came from the OIndex record;
			 * the constraints and primary_init_nfields come from the OTable
			 * record.  Those are two separate sys-tree rows, and a DDL
			 * updates them one after the other -- o_indices_update() first,
			 * o_tables_update() second.
			 *
			 * A caller that handed us the OTable it already holds always sees
			 * the pair whole.  A caller that named the table by OIDs alone
			 * re-reads it here under o_non_deleted_snapshot, which shows
			 * uncommitted rows, so it can catch a DDL between those two
			 * writes and pair the new OIndex with the old OTable.  On the
			 * primary oTablesMetaLock keeps the checkpointer out of that
			 * window; recovery applies the enclosed modifies without taking
			 * it, so on a standby a restartpoint walks right into it.
			 *
			 * A torn pair is not merely inaccurate.  o_tupdesc_load_constr()
			 * would size missing[] from the OTable while FreeTupleDesc()
			 * frees it by the descriptor, and fillFixedFormatSpec() would
			 * read primary_init_nfields attributes out of a shorter
			 * descriptor.  Everything those callers actually need comes from
			 * the OIndex alone, so build that much and mark the descriptor
			 * invalid: nobody gets handed it again, and the next fetch
			 * re-reads a settled pair.
			 *
			 * The index incarnation version says whether the pair is whole.
			 * make_primary_o_index()/make_ctid_o_index() stamp the new OIndex
			 * and the OTable's primary_ixversion with the same value, and
			 * every o_indices_update() call site writes the OTable right
			 * after, so the two rows carry equal versions once both writes
			 * have landed and unequal ones for exactly the window in between.
			 *
			 * Both caller kinds can see a torn pair.  An OID-only caller
			 * re-reads the OTable here and can land between the two writes. A
			 * caller that supplies its own OTable read the OTable and OIndex
			 * in separate sys-tree fetches; a concurrent DDL that commits
			 * between those fetches updates both rows, and the OIndex fetch
			 * returns the committed newer version under
			 * o_non_deleted_snapshot even though a specific older version was
			 * requested, because o_find_tuple_version() accepts any committed
			 * row when the snapshot CSN is INPROGRESS.
			 */
			if (descr->version == oTable->primary_ixversion)
			{
				o_tupdesc_load_constr(descr->leafTupdesc, oTable, descr);
				primary_init_nfields = palloc(sizeof(*primary_init_nfields));
				*primary_init_nfields = oTable->primary_init_nfields;
			}
			else
			{
				descr->valid = false;
			}
			if (free_oTable)
				o_table_free(oTable);
		}
	}

	if (oIndex->indexType == oIndexPrimary)
	{
		descr->nonLeafTupdesc = CreateTemplateTupleDesc(oIndex->nNonLeafFields);
		if (oIndex->primaryIsCtid)
		{
			Assert(oIndex->nNonLeafFields == 1);
			Assert(oIndex->leafFields[0].attnum == SelfItemPointerAttributeNumber);
			TupleDescCopyEntry(descr->nonLeafTupdesc, 1,
							   descr->leafTupdesc, 1);
		}
		else
		{
			for (i = 0; i < oIndex->nNonLeafFields; i++)
			{
				int			ctid_off = oIndex->bridging ? 1 : 0;
				int			attnum = oIndex->leafFields[i].attnum + ctid_off;

				Assert(attnum >= 0 && attnum < oIndex->nLeafFields);
				TupleDescCopyEntry(descr->nonLeafTupdesc,
								   i + 1,
								   descr->leafTupdesc,
								   attnum + 1);
			}
		}
	}
	else if (oIndex->indexType == oIndexRegular ||
			 oIndex->indexType == oIndexUnique ||
			 oIndex->indexType == oIndexBridge ||
			 oIndex->indexType == oIndexExclusion)
	{
		if (oIndex->nNonLeafFields == oIndex->nLeafFields)
			descr->nonLeafTupdesc = CreateTupleDescCopy(descr->leafTupdesc);
		else
		{
			Assert(strncmp(oIndex->name.data, "index_bridge", NAMEDATALEN) == 0);
			Assert(oIndex->nNonLeafFields == 1);
			descr->nonLeafTupdesc = CreateTemplateTupleDesc(oIndex->nNonLeafFields);
			TupleDescCopyEntry(descr->nonLeafTupdesc, 1,
							   descr->leafTupdesc, 1);
		}
	}
	else if (oIndex->indexType == oIndexToast)
	{
		Assert(oIndex->nLeafFields - TOAST_LEAF_FIELDS_NUM == oIndex->nNonLeafFields - TOAST_NON_LEAF_FIELDS_NUM);
		descr->nonLeafTupdesc = CreateTemplateTupleDesc(oIndex->nNonLeafFields);
		for (i = 0; i < oIndex->nNonLeafFields; i++)
			TupleDescCopyEntry(descr->nonLeafTupdesc, i + 1,
							   descr->leafTupdesc, i + 1);
	}
	descr->primaryIsCtid = oIndex->primaryIsCtid;
	descr->bridging = oIndex->bridging;
	descr->insertHint.blkno = OInvalidInMemoryBlkno;
	descr->insertHint.pageChangeCount = InvalidOPageChangeCount;
	descr->unique = (oIndex->indexType == oIndexUnique ||
					 oIndex->indexType == oIndexPrimary);
	descr->immediate = oIndex->immediate;
	descr->nulls_not_distinct = oIndex->nulls_not_distinct;
	descr->nUniqueFields = oIndex->nUniqueFields;
	descr->nFields = oIndex->nNonLeafFields;

	mcxt = OGetIndexContext(descr);
	descr->fields = (OIndexField *) MemoryContextAllocZero(mcxt,
														   sizeof(OIndexField) * descr->nFields);
	descr->tableAttnums = (AttrNumber *) MemoryContextAllocZero(mcxt, sizeof(AttrNumber) * oIndex->nLeafFields);
	descr->pk_comparators = (OComparator **) MemoryContextAllocZero(mcxt, sizeof(OComparator *) * oIndex->nPrimaryFields);

	descr->nKeyFields = oIndex->nKeyFields;
	descr->nIncludedFields = oIndex->nIncludedFields;

	/*
	 * Flag the fields that carry primary key columns.  OIgnoreColumn() reads
	 * the flag, so it has to be set before the opclass/comparator loop below.
	 */
	for (i = 0; i < oIndex->nPrimaryFields; i++)
	{
		AttrNumber	pk_attnum = oIndex->primaryFieldsAttnums[i] - 1;

		if (pk_attnum >= 0 && pk_attnum < oIndex->nNonLeafFields)
			descr->fields[pk_attnum].primary = true;
	}

	for (i = 0; i < oIndex->nLeafFields; i++)
	{
		OTableIndexField *iField = &oIndex->leafFields[i];
		int			attnum = iField->attnum;

		if (attnum == SelfItemPointerAttributeNumber)
		{
			Assert(oIndex->primaryIsCtid);
			attnum = 1;
		}
		else if (attnum == FirstLowInvalidHeapAttributeNumber)
		{
			attnum = -1;
		}
		else if (attnum != EXPR_ATTNUM)
		{
			Assert(attnum >= 0);
			attnum += oIndex->primaryIsCtid ? 2 : 1;
		}

		descr->tableAttnums[i] = attnum;
		maxTableAttnum = Max(maxTableAttnum, attnum);
	}

	for (i = 0; i < oIndex->nNonLeafFields; i++)
	{
		OIndexField *field = &descr->fields[i];
		OTableIndexField *iField = &oIndex->leafFields[i];
		bool		add_opclass = false;
		bool		needs_exclop = false;

		field->collation = TupleDescAttr(descr->nonLeafTupdesc, i)->attcollation;
		if (OidIsValid(iField->collation))
			field->collation = iField->collation;
		field->ascending = iField->ordering != SORTBY_DESC;

		if (iField->nullsOrdering == SORTBY_NULLS_DEFAULT)
		{
			/* default null ordering is LAST for ASC, FIRST for DESC */
			field->nullfirst = !field->ascending;
		}
		else
		{
			field->nullfirst = (iField->nullsOrdering == SORTBY_NULLS_FIRST);
		}

		add_opclass = !OIgnoreColumn(descr, i);
		needs_exclop = oIndex->exclops && i < oIndex->nKeyFields;
		if (add_opclass)
			oFillFieldOpClassAndComparator(field, oIndex->tableOids.datoid,
										   iField->opclass,
										   oIndex->leafTableFields[i].typid,
										   needs_exclop ? oIndex->exclops[i] : InvalidOid,
										   iField->hash_fn_oid);
	}

	for (i = 0; i < oIndex->nPrimaryFields; i++)
	{
		OIndexField temp_field = {0};
		AttrNumber	attnum = oIndex->primaryFieldsAttnums[i] - 1;
		OTableIndexField *iField = &oIndex->leafFields[attnum];

		temp_field.collation = TupleDescAttr(descr->leafTupdesc, i)->attcollation;
		if (OidIsValid(iField->collation))
			temp_field.collation = iField->collation;

		oFillFieldOpClassAndComparator(&temp_field, oIndex->tableOids.datoid,
									   iField->opclass,
									   oIndex->leafTableFields[attnum].typid,
									   InvalidOid,
									   iField->hash_fn_oid);
		descr->pk_comparators[i] = temp_field.comparator;
	}

	old_mcxt = MemoryContextSwitchTo(mcxt);
	descr->predicate = list_copy_deep(oIndex->predicate);
	descr->duplicates = list_copy_deep(oIndex->duplicates);
	if (descr->predicate)
		descr->predicate_str = pstrdup(oIndex->predicate_str);
	descr->expressions = list_copy_deep(oIndex->expressions);
	if (!(oIndex->indexType == oIndexToast || (oIndex->indexType == oIndexPrimary && oIndex->primaryIsCtid)))
	{
		descr->old_leaf_slot = MakeSingleTupleTableSlot(descr->leafTupdesc, &TTSOpsOrioleDB);
		descr->new_leaf_slot = MakeSingleTupleTableSlot(descr->leafTupdesc, &TTSOpsOrioleDB);
		if (oIndex->indexType != oIndexBridge)
			cache_scan_tupdesc_and_slot(descr, oIndex);
	}

	descr->predicate_state = NULL;
	descr->expressions_state = NIL;

	/*
	 * In a transaction the lookups below go to the catalog of our database.
	 * It does not describe the functions of an index of another one, which we
	 * can meet when a page of it is the one to evict.  Reading and writing
	 * pages takes no expression, and nothing else can be done to such an
	 * index from here.
	 */
	if (!IsTransactionState() ||
		oIndex->tableOids.datoid == MyDatabaseId)
	{
		o_set_syscache_hooks();
		descr->predicate_state = ExecInitQual(descr->predicate, NULL);
		o_index_expr_redirect_sql_funcs(descr->predicate_state);
		foreach(lc, descr->expressions)
		{
			Expr	   *node = (Expr *) lfirst(lc);
			ExprState  *expr_state;

			expr_state = ExecInitExpr(node, NULL);
			o_index_expr_redirect_sql_funcs(expr_state);

			descr->expressions_state = lappend(descr->expressions_state,
											   expr_state);
		}
		o_unset_syscache_hooks();
	}
	if (oIndex->indexType == oIndexPrimary)
	{
		descr->pk_tbl_field_map = palloc0(sizeof(AttrNumberMap) * descr->nFields);
		for (i = 0; i < descr->nFields; i++)
		{
			descr->pk_tbl_field_map[i].key = descr->tableAttnums[i] - 1;
			descr->pk_tbl_field_map[i].value = i;
		}
		pg_qsort(descr->pk_tbl_field_map, descr->nFields, sizeof(AttrNumberMap), attrnumber_cmp);
	}
	descr->econtext = CreateStandaloneExprContext();
	MemoryContextSwitchTo(old_mcxt);

	descr->maxTableAttnum = maxTableAttnum;

	descr->nPrimaryFields = oIndex->nPrimaryFields;
	memcpy(descr->primaryFieldsAttnums,
		   oIndex->primaryFieldsAttnums,
		   descr->nPrimaryFields * sizeof(descr->primaryFieldsAttnums[0]));
	descr->compress = oIndex->compress;
	if (oIndex->fillfactor > 0 && oIndex->fillfactor < 100)
		descr->fillfactor = oIndex->fillfactor;
	else if (oIndex->indexType == oIndexToast)
		descr->fillfactor = HEAP_DEFAULT_FILLFACTOR;
	else
		descr->fillfactor = BTREE_DEFAULT_FILLFACTOR;

	fillFixedFormatSpec(descr->leafTupdesc, &descr->leafSpec,
						(oIndex->indexType == oIndexPrimary),
						primary_init_nfields);
	fillFixedFormatSpec(descr->nonLeafTupdesc, &descr->nonLeafSpec,
						false, NULL);
	if (primary_init_nfields)
		pfree(primary_init_nfields);

	o_stop_saving_inval_messages(was_saving);
}

bool
o_indices_add(OTable *table, OIndexNumber ixNum, OXid oxid, CommitSeqNo csn)
{
	OIndexChunkKey key;
	bool		result;
	OIndex	   *oIndex;
	Pointer		data;
	int			len;
	BTreeDescr *sys_tree;

	oIndex = make_o_index(table, ixNum, OIndexVersionReset);

	oIndex->createOxid = oxid;
	key.oids = oIndex->indexOids;
	key.oids.spcoid = oIndex->indexOids.spcoid;
	key.type = oIndex->indexType;
	key.chunknum = 0;
	key.version = 0;

	elog(DEBUG2, "[%s] key oids [ %u %u %u ] ixNum %u type %u chunknum %u version %u", __func__,
		 key.oids.datoid, key.oids.reloid, key.oids.relnode,
		 ixNum,
		 key.type,
		 key.chunknum,
		 key.version);

	data = serialize_o_index(oIndex, &len);
	free_o_index(oIndex);

	sys_tree = get_sys_tree(SYS_TREES_O_INDICES);
	result = generic_toast_insert_optional_wal(&oIndicesToastAPI,
											   (Pointer) &key, data, len, oxid,
											   csn, sys_tree, table->persistence != RELPERSISTENCE_TEMP);
	pfree(data);
	return result;
}

bool
o_indices_del(OTable *table, OIndexNumber ixNum, OXid oxid, CommitSeqNo csn)
{
	OIndexChunkKey key;
	bool		result;
	OIndex	   *oIndex;
	BTreeDescr *sys_tree;

	oIndex = make_o_index(table, ixNum, OIndexVersionPass);
	key.oids = oIndex->indexOids;
	key.oids.spcoid = oIndex->indexOids.spcoid;
	key.type = oIndex->indexType;
	key.chunknum = 0;
	key.version = oIndex->indexVersion;

	elog(DEBUG2, "[%s] key oids [ %u %u %u ] type %u chunknum %u version %u", __func__,
		 key.oids.datoid, key.oids.reloid, key.oids.relnode,
		 key.type,
		 key.chunknum,
		 key.version);

	free_o_index(oIndex);

	sys_tree = get_sys_tree(SYS_TREES_O_INDICES);
	result = generic_toast_delete_optional_wal(&oIndicesToastAPI,
											   (Pointer) &key, oxid, csn,
											   sys_tree, table->persistence != RELPERSISTENCE_TEMP);
	return result;
}

OIndex *
o_indices_get(ORelOids oids, OIndexType type)
{
	return o_indices_get_extended(oids, type,
								  default_table_fetch_context);
}

/*
 * If deserialization fails due to truncated toast data (missing chunks from a
 * concurrent write), retries with exponential backoff up to
 * O_DESERIALIZE_MAX_RETRIES times before reporting an error.
 */
OIndex *
o_indices_get_extended(ORelOids oids, OIndexType type,
					   OTableFetchContext ctx)
{
	OIndexChunkKey key;
	int			retry;

	/*
	 * Stale-shadow unpoison: with inlining the by-value parameters and locals
	 * may land in a stack region whose shadow still carries redzones left by
	 * a prior longjmp-aborted query (mixed ASAN build).  Loop-body locals
	 * (deserKey, boundKey) are unpoisoned inside the loop.
	 */
	ASAN_UNPOISON_MEMORY_REGION(&oids, sizeof(oids));
	ASAN_UNPOISON_MEMORY_REGION(&ctx, sizeof(ctx));
	ASAN_UNPOISON_MEMORY_REGION(&key, sizeof(key));

	key.type = type;
	key.oids = oids;
	key.chunknum = 0;
	key.version = ctx.version;

	elog(DEBUG2, "[%s] key oids [ %u %u %u ] type %u chunknum %u version %u", __func__,
		 key.oids.datoid, key.oids.reloid, key.oids.relnode,
		 key.type,
		 key.chunknum,
		 key.version);

	for (retry = 0;; retry++)
	{
		OIndexChunkBoundKey boundKey;
		OIndexChunkBoundKey *found_key = NULL;
		OIndexChunkKey deserKey;
		Size		dataLength;
		Pointer		result;
		OIndex	   *oIndex;

		ASAN_UNPOISON_MEMORY_REGION(&deserKey, sizeof(deserKey));
		ASAN_UNPOISON_MEMORY_REGION(&boundKey, sizeof(boundKey));

		boundKey.key = key;
		boundKey.oxid = InvalidOXid;
		found_key = &boundKey;
		result = generic_toast_get_any_with_key(&oIndicesToastAPI,
												(Pointer) &key,
												&dataLength,
												ctx.snapshot,
												get_sys_tree(SYS_TREES_O_INDICES),
												(Pointer *) &found_key);

		if (result == NULL)
			return NULL;

		/*
		 * Take the incarnation version from the chunk we actually read, and
		 * everything else from the key we asked with.
		 *
		 * A caller that names no particular incarnation asks with
		 * O_TABLE_INVALID_VERSION; deserializing against that would stamp the
		 * OIndex -- and every OIndexDescr built from it -- as
		 * version-unknown, which is no basis for deciding whether an OIndex
		 * and an OTable are the same incarnation.  *found_key is the key of
		 * the first chunk returned, so it carries the row's real version.
		 *
		 * Its OIDs, though, are not necessarily the ones we asked for.  The
		 * O_INDICES key comparator does not separate two rows that share
		 * (datoid, relnode) but differ in reloid, so a lookup for an index
		 * whose reloid a DDL has just changed lands on the row still keyed by
		 * the old reloid, and oIndicesFetchCallback() hands that tuple back
		 * rather than rejecting it.  Callers identify the descriptor by the
		 * OIDs they asked for, so keep those.  o_tables_get_extended() takes
		 * the same narrow slice for OTable.
		 */
		deserKey = key;
		deserKey.version = found_key->key.version;
		oIndex = deserialize_o_index(&deserKey, result, dataLength);
		pfree(result);

		if (oIndex != NULL)
		{
			pfree(found_key);
			return oIndex;
		}

		/* Truncated data — concurrent chunk write in progress, retry */
		pfree(found_key);

		if (retry >= O_DESERIALIZE_MAX_RETRIES ||
			!COMMITSEQNO_IS_INPROGRESS(ctx.snapshot->csn))
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("failed to deserialize OIndex (%u, %u, %u) type %u after %d retries",
							oids.datoid, oids.reloid, oids.relnode,
							type, retry + 1)));

		pg_usleep(o_deserialize_retry_delay(retry));
	}
}

bool
o_indices_update(OTable *table, OIndexNumber ixNum, OXid oxid, CommitSeqNo csn)
{
	OIndex	   *oIndex;
	OIndex	   *oIndexOld;
	OIndexChunkKey key;
	bool		result;
	Pointer		data;
	int			len;
	BTreeDescr *sys_tree;

	oIndex = make_o_index(table, ixNum, OIndexVersionPass);
	oIndexOld = o_indices_get_extended(oIndex->indexOids,
									   oIndex->indexType,
									   default_table_fetch_context);
	if (oIndexOld)
	{
		oIndex->createOxid = oIndexOld->createOxid;
		free_o_index(oIndexOld);
	}
	data = serialize_o_index(oIndex, &len);
	key.oids = oIndex->indexOids;
	key.oids.spcoid = oIndex->indexOids.spcoid;
	key.type = oIndex->indexType;
	key.chunknum = 0;
	key.version = oIndex->indexVersion;

	elog(DEBUG2, "[%s] key oids [ %u %u %u ] type %u chunknum %u version %u", __func__,
		 key.oids.datoid, key.oids.reloid, key.oids.relnode,
		 key.type,
		 key.chunknum,
		 key.version);

	free_o_index(oIndex);
	systrees_modify_start();
	sys_tree = get_sys_tree(SYS_TREES_O_INDICES);
	result = generic_toast_update_optional_wal(&oIndicesToastAPI,
											   (Pointer) &key, data, len, oxid,
											   csn, sys_tree, table->persistence != RELPERSISTENCE_TEMP);
	systrees_modify_end(table->persistence != RELPERSISTENCE_TEMP);

	pfree(data);

	return result;
}

/*
 * Re-key an OIndex chunk from old_tablespace to the tablespace currently set
 * on `table` (used by ALTER DATABASE ... SET TABLESPACE).
 *
 * The tablespace is now part of OIndexChunkKey, so a plain o_indices_update()
 * keyed by the new tablespace would insert a fresh entry and leave the old
 * entry orphaned at the source tablespace, making the tree resolvable at both
 * (or neither) tablespace.  We therefore delete the old-tablespace-keyed chunk
 * and insert a new-tablespace-keyed one, preserving the index incarnation
 * version and createOxid so concurrent catalog MVCC and logical decoding keep
 * seeing a consistent OIndex.
 */
bool
o_indices_move(OTable *table, OIndexNumber ixNum, Oid old_tablespace,
			   OXid oxid, CommitSeqNo csn)
{
	OIndex	   *oIndex;
	OIndex	   *oIndexOld;
	OIndexChunkKey oldKey;
	OIndexChunkKey newKey;
	bool		result;
	bool		wal = table->persistence != RELPERSISTENCE_TEMP;
	Pointer		data;
	int			len;
	BTreeDescr *sys_tree;

	/* `table` already carries the destination tablespace */
	oIndex = make_o_index(table, ixNum, OIndexVersionPass);
	Assert(oIndex->indexOids.spcoid != old_tablespace);

	oIndexOld = o_indices_get_extended(oIndex->indexOids,
									   oIndex->indexType,
									   default_table_fetch_context);
	if (oIndexOld)
	{
		oIndex->createOxid = oIndexOld->createOxid;
		free_o_index(oIndexOld);
	}
	data = serialize_o_index(oIndex, &len);

	oldKey.oids = oIndex->indexOids;
	oldKey.oids.spcoid = old_tablespace;
	oldKey.type = oIndex->indexType;
	oldKey.chunknum = 0;
	oldKey.version = oIndex->indexVersion;

	newKey = oldKey;
	newKey.oids.spcoid = oIndex->indexOids.spcoid;

	free_o_index(oIndex);

	systrees_modify_start();
	sys_tree = get_sys_tree(SYS_TREES_O_INDICES);
	(void) generic_toast_delete_optional_wal(&oIndicesToastAPI,
											 (Pointer) &oldKey, oxid, csn,
											 sys_tree, wal);
	result = generic_toast_insert_optional_wal(&oIndicesToastAPI,
											   (Pointer) &newKey, data, len,
											   oxid, csn, sys_tree, wal);
	systrees_modify_end(wal);

	pfree(data);

	return result;
}

/*
 * Update only the OIndexState field of an existing OIndex sys-tree entry.
 * Used by CREATE INDEX CONCURRENTLY to transition through phases.
 * Reads the current record, mutates state, writes it back.  The
 * sys-tree entry itself is identified by (indexOids, type), with its
 * current version preserved.
 */
bool
o_indices_set_state(ORelOids indexOids, OIndexType type,
					char table_persistence,
					OIndexState newState, OXid oxid, CommitSeqNo csn)
{
	OIndex	   *oIndex;
	OIndexChunkKey key;
	bool		result;
	Pointer		data;
	int			len;
	BTreeDescr *sys_tree;

	oIndex = o_indices_get_extended(indexOids, type, default_table_fetch_context);
	if (!oIndex)
		return false;

	oIndex->state = newState;

	data = serialize_o_index(oIndex, &len);
	key.oids = oIndex->indexOids;
	key.type = oIndex->indexType;
	key.chunknum = 0;
	key.version = oIndex->indexVersion;

	free_o_index(oIndex);
	systrees_modify_start();
	sys_tree = get_sys_tree(SYS_TREES_O_INDICES);
	result = generic_toast_update_optional_wal(&oIndicesToastAPI,
											   (Pointer) &key, data, len, oxid,
											   csn, sys_tree,
											   table_persistence != RELPERSISTENCE_TEMP);
	systrees_modify_end(table_persistence != RELPERSISTENCE_TEMP);

	pfree(data);
	return result;
}

/*
 * This method is used by o_tables_get_by_tree only, which is unused
 */
bool
o_indices_find_table_oids(ORelOids indexOids, OIndexType type,
						  OSnapshot *oSnapshot, ORelOids *tableOids)
{
	OIndexChunkKey key;
	Pointer		data;
	Size		dataSize;

	key.oids = indexOids;
	key.type = type;
	key.chunknum = 0;
	key.version = O_TABLE_INVALID_VERSION;

	data = generic_toast_get_any(&oIndicesToastAPI, (Pointer) &key, &dataSize,
								 oSnapshot, get_sys_tree(SYS_TREES_O_INDICES));
	if (data)
	{
		memcpy(tableOids, data, sizeof(ORelOids));
		pfree(data);
		return true;
	}
	return false;
}

void
o_indices_foreach_oids(OIndexOidsCallback callback, void *arg)
{
	OIndexChunkKey chunkKey;
	ORelOids	oids = {0, 0, 0},
				old_oids PG_USED_FOR_ASSERTS_ONLY;
	Oid			old_tablespace PG_USED_FOR_ASSERTS_ONLY = InvalidOid;
	OIndexType	type = oIndexInvalid;
	BTreeIterator *it;
	OTuple		tuple;
	BTreeDescr *desc = get_sys_tree(SYS_TREES_O_INDICES);

	chunkKey.type = type;
	chunkKey.oids = oids;
	chunkKey.oids.spcoid = 0;
	chunkKey.chunknum = 0;
	chunkKey.version = O_TABLE_INVALID_VERSION;

	/*
	 * Only actual versions are needed here, so it's fine to use
	 * o_non_deleted_snapshot and O_TABLE_INVALID_VERSION
	 */

	it = o_btree_iterator_create(desc, (Pointer) &chunkKey, BTreeKeyBound,
								 &o_non_deleted_snapshot, ForwardScanDirection);

	tuple = o_btree_iterator_fetch(it, NULL, NULL,
								   BTreeKeyNone, false, NULL);
	old_oids = oids;
	while (!O_TUPLE_IS_NULL(tuple))
	{
		OIndexChunk *chunk = (OIndexChunk *) tuple.data;
		ORelOids	tableOids;
		bool		temp_table;

		type = chunk->key.type;
		oids = chunk->key.oids;
		Assert(chunk->dataLength >= sizeof(tableOids));
		memcpy(&tableOids, chunk->data, sizeof(tableOids));
		memcpy(&temp_table, chunk->data + sizeof(tableOids), sizeof(bool));
		Assert(chunk->key.chunknum == 0);
		Assert(ORelOidsIsValid(oids));

		/*
		 * The same (datoid, relnode) can appear under different tablespaces,
		 * so only a full (oids, tablespace) repeat means we failed to
		 * advance.
		 */
		Assert(!(ORelOidsIsEqual(old_oids, oids) &&
				 old_tablespace == chunk->key.oids.spcoid));
		old_oids = oids;
		old_tablespace = chunk->key.oids.spcoid;

		callback(type, oids, tableOids, arg);

		pfree(tuple.data);
		btree_iterator_free(it);

		/*
		 * Advance to the next tree.  tablespace sorts above relnode, so
		 * bumping relnode within the current tablespace lands on the next
		 * tree (a higher relnode in this tablespace, or the first tree of the
		 * next tablespace).
		 */
		if (likely(oids.relnode != UINT32_MAX))
		{
			oids.relnode += 1;
			chunkKey.chunknum = 0;
		}
		else
		{
			/*
			 * The largest relnode has no successor to step onto, and the sum
			 * wraps to zero -- which restarts the scan at the first tree of
			 * this tablespace and walks the same set for ever (a cassert
			 * build trips the repeat assertion above first).  Step past this
			 * tree by its chunk number instead, which no real chunk reaches,
			 * and let the tree order carry us into the next tablespace,
			 * database or index type.
			 */
			chunkKey.chunknum = UINT32_MAX;
		}
		chunkKey.oids = oids;
		chunkKey.type = type;

		it = o_btree_iterator_create(desc, (Pointer) &chunkKey, BTreeKeyBound,
									 &o_non_deleted_snapshot, ForwardScanDirection);
		tuple = o_btree_iterator_fetch(it, NULL, NULL,
									   BTreeKeyNone, false, NULL);
	}
	btree_iterator_free(it);
}

static const char *
index_type_to_str(OIndexType type)
{
	switch (type)
	{
		case oIndexToast:
			return "toast";
		case oIndexPrimary:
			return "primary";
		case oIndexUnique:
			return "unique";
		case oIndexRegular:
			return "regular";
		case oIndexBridge:
			return "bridge";
		case oIndexExclusion:
			return "exclusion";
		default:
			return "invalid";
	}
}

static OIndexType
index_type_from_str(const char *s, int len)
{
	if (!strncmp(s, "toast", len))
		return oIndexToast;
	else if (!strncmp(s, "primary", len))
		return oIndexPrimary;
	else if (!strncmp(s, "unique", len))
		return oIndexUnique;
	else if (!strncmp(s, "regular", len))
		return oIndexRegular;
	else if (!strncmp(s, "bridge", len))
		return oIndexBridge;
	else if (!strncmp(s, "exclusion", len))
		return oIndexExclusion;
	else
		return oIndexInvalid;
}

static void
o_index_oids_array_callback(OIndexType type, ORelOids treeOids,
							ORelOids tableOids, void *arg)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) arg;
	Datum		values[6];
	bool		nulls[6] = {false};

	Assert(tableOids.datoid == treeOids.datoid);
	values[0] = tableOids.datoid;
	values[1] = tableOids.reloid;
	values[2] = tableOids.relnode;
	values[3] = treeOids.reloid;
	values[4] = treeOids.relnode;
	values[5] = PointerGetDatum(cstring_to_text(index_type_to_str(type)));
	tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
}

Datum
orioledb_index_oids(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	TupleDesc	tupdesc;
	Tuplestorestate *tupstore;
	MemoryContext per_query_ctx;
	MemoryContext oldcontext;

	per_query_ctx = rsinfo->econtext->ecxt_per_query_memory;
	oldcontext = MemoryContextSwitchTo(per_query_ctx);

	/* Build a tuple descriptor for our result type */
	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "return type must be a row type");

	tupstore = tuplestore_begin_heap(true, false, work_mem);
	rsinfo->returnMode = SFRM_Materialize;
	rsinfo->setResult = tupstore;
	rsinfo->setDesc = tupdesc;

	MemoryContextSwitchTo(oldcontext);

	o_indices_foreach_oids(o_index_oids_array_callback, rsinfo);

	return (Datum) 0;
}

static HeapTuple
describe_index(TupleDesc tupdesc, ORelOids oids, OIndexType type)
{
	OIndex	   *index;
	StringInfoData buf,
				format,
				title;
	char	   *column_str = "Column",
			   *type_str = "Type",
			   *collation_str = "Collation";
	int			i,
				max_column_str,
				max_type_str,
				max_collation_str;
	Datum		values[2];
	bool		isnull[2] = {false};

	/* Only actual versions are needed here */
	index = o_indices_get(oids, type);
	if (index == NULL)
		elog(ERROR, "unable to find orioledb index description.");

	max_column_str = strlen(column_str);
	max_type_str = strlen(type_str);
	max_collation_str = strlen(collation_str);
	for (i = 0; i < index->nLeafFields; i++)
	{
		OTableField *field = &index->leafTableFields[i];
		char	   *typename = o_get_type_name(field->typid, field->typmod);
		char	   *colname = get_collation_name(field->collation);

		if (max_column_str < strlen(NameStr(field->name)))
			max_column_str = strlen(NameStr(field->name));
		if (max_type_str < strlen(typename))
			max_type_str = strlen(typename);
		if (colname != NULL)
		{
			if (max_collation_str < strlen(colname))
				max_collation_str = strlen(colname);
		}
	}

	initStringInfo(&title);
	appendStringInfo(&title, " %%%ds | %%%ds | %%%ds | Nullable | Dropped \n",
					 max_column_str,
					 max_type_str,
					 max_collation_str);
	initStringInfo(&format);
	appendStringInfo(&format, " %%%ds | %%%ds | %%%ds | %%8s | %%7s \n",
					 max_column_str,
					 max_type_str,
					 max_collation_str);
	initStringInfo(&buf);
	appendStringInfo(&buf, title.data, column_str, type_str, collation_str);

	for (i = 0; i < index->nLeafFields; i++)
	{
		OTableField *field = &index->leafTableFields[i];
		char	   *typename = o_get_type_name(field->typid, field->typmod);
		char	   *colname = get_collation_name(field->collation);

		appendStringInfo(&buf, format.data,
						 NameStr(field->name),
						 typename,
						 colname ? colname : "(null)",
						 field->notnull ? "false" : "true",
						 field->dropped ? "true" : "false");
	}

	appendStringInfo(&buf, "\nKey fields: (");
	for (i = 0; i < index->nNonLeafFields; i++)
	{
		OTableIndexField *nonLeafField = &index->leafFields[i];
		OTableField *leafField;

		if (type == oIndexPrimary)
		{
			if (nonLeafField->attnum == SelfItemPointerAttributeNumber)
			{
				Assert(index->primaryIsCtid);
				leafField = &index->leafTableFields[0];
			}
			if (index->primaryIsCtid)
				leafField = &index->leafTableFields[nonLeafField->attnum + 1];
			else
				leafField = &index->leafTableFields[nonLeafField->attnum];
		}
		else
		{
			leafField = &index->leafTableFields[i];
		}
		if (i != 0)
			appendStringInfo(&buf, ", ");
		appendStringInfo(&buf, "%s", NameStr(leafField->name));
		if (i + 1 == index->nUniqueFields)
			appendStringInfo(&buf, ")");
	}
	appendStringInfo(&buf, "\n");

	values[0] = PointerGetDatum(cstring_to_text(NameStr(index->name)));
	values[1] = PointerGetDatum(cstring_to_text(buf.data));

	return heap_form_tuple(tupdesc, values, isnull);
}

Datum
orioledb_index_description(PG_FUNCTION_ARGS)
{
	ORelOids	oids;
	text	   *indexTypeText;
	OIndexType	indexType;
	TupleDesc	tupdesc;

	if (PG_ARGISNULL(3))
		PG_RETURN_NULL();
	indexTypeText = PG_GETARG_TEXT_PP(3);

	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "return type must be a row type");

	indexType = index_type_from_str(VARDATA_ANY(indexTypeText),
									VARSIZE_ANY_EXHDR(indexTypeText));
	oids.datoid = PG_GETARG_OID(0);
	oids.reloid = PG_GETARG_OID(1);
	oids.relnode = PG_GETARG_OID(2);

	oids.spcoid = get_rel_tablespace(oids.reloid);
	if (!OidIsValid(oids.spcoid))
		oids.spcoid = MyDatabaseTableSpace;

	PG_RETURN_DATUM(HeapTupleGetDatum(describe_index(tupdesc, oids,
													 indexType)));
}

/*
 * Returns amount of all rows and dead rows
 */
Datum
orioledb_index_rows(PG_FUNCTION_ARGS)
{
	Oid			ix_reloid = PG_GETARG_OID(0);
	Relation	idx,
				tbl;
	OTableDescr *descr;
	OIndexNumber ix_num;
	int64		total = 0,
				dead = 0;
	BTreeIterator *it;
	BTreeDescr *td;
	HeapTuple	tuple;
	TupleDesc	tupleDesc;
	Datum		values[2];
	bool		nulls[2];

	idx = index_open(ix_reloid, AccessShareLock);
	tbl = table_open(idx->rd_index->indrelid, AccessShareLock);
	descr = relation_get_descr(tbl);
	ix_num = o_find_ix_num_by_name(descr, idx->rd_rel->relname.data);
	relation_close(tbl, AccessShareLock);
	relation_close(idx, AccessShareLock);

	if (ix_num == InvalidIndexNumber)
		elog(ERROR, "Invalid index");

	td = &descr->indices[ix_num]->desc;
	o_btree_load_shmem(td);

	/*
	 * Build a tuple descriptor for our result type
	 */
	if (get_call_result_type(fcinfo, NULL, &tupleDesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "return type must be a row type");

	it = o_btree_iterator_create(td, NULL, BTreeKeyNone,
								 &o_in_progress_snapshot, ForwardScanDirection);

	do
	{
		bool		end;
		OTuple		tup = btree_iterate_raw(it, NULL, BTreeKeyNone,
											false, &end, NULL);

		if (end)
			break;
		if (O_TUPLE_IS_NULL(tup))
			dead += 1;
		total += 1;
	} while (true);

	btree_iterator_free(it);

	tupleDesc = BlessTupleDesc(tupleDesc);

	/*
	 * Build and return the tuple
	 */
	MemSet(nulls, 0, sizeof(nulls));
	values[0] = Int64GetDatum(total);
	values[1] = Int64GetDatum(dead);
	tuple = heap_form_tuple(tupleDesc, values, nulls);

	PG_RETURN_DATUM(HeapTupleGetDatum(tuple));
}
