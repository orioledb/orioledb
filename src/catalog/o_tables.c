/*-------------------------------------------------------------------------
 *
 * o_tables.c
 * 		Routines for orioledb tables system tree.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/catalog/o_tables.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "orioledb.h"

#include "btree/btree.h"
#include "btree/io.h"
#include "btree/undo.h"
#include "checkpoint/checkpoint.h"
#include "catalog/o_indices.h"
#include "catalog/o_tables.h"
#include "catalog/o_sys_cache.h"
#include "catalog/o_tablespaces.h"
#include "catalog/pg_amop.h"
#include "postgres_ext.h"
#include "recovery/recovery.h"
#include "recovery/wal.h"
#include "tableam/operations.h"
#include "transam/oxid.h"
#include "tuple/toast.h"
#include "utils/elog.h"
#include "utils/planner.h"
#include "utils/stopevent.h"

#include "access/hash.h"
#include "access/heapam.h"
#include "access/transam.h"
#include "access/xlogutils.h"
#include "catalog/heap.h"
#include "catalog/namespace.h"
#include "catalog/pg_am.h"
#include "catalog/pg_collation.h"
#include "catalog/pg_language.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_range.h"
#include "catalog/pg_tablespace_d.h"
#include "catalog/pg_type.h"
#include "catalog/storage.h"
#include "storage/smgr.h"
#include "commands/defrem.h"
#include "commands/tablespace.h"
#include "executor/execExpr.h"
#include "executor/functions.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/optimizer.h"
#include "parser/parse_relation.h"
#include "pgstat.h"
#include "postmaster/bgwriter.h"
#include "storage/copydir.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/datum.h"
#include "utils/fmgrtab.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/ruleutils.h"
#include "utils/syscache.h"
#include "sys/stat.h"

/*
 * Relation locks from recovery workers may conflict with PostgreSQL WAL locks
 * that leads to deadlocks. We need to have own relation locks for
 * checkpoint process to avoid this.
 */
#define CHECKPOINT_LOCK_BIT ((uint32) 1 << (32 - 1))

PG_FUNCTION_INFO_V1(orioledb_table_description);
PG_FUNCTION_INFO_V1(orioledb_table_oids);

typedef struct
{
	OTablesCallback callback;
	void	   *arg;
} OTablesForeachArg;

typedef struct
{
	OXid		oxid;
	CommitSeqNo csn;
	Oid			datoid;
} OTablesDropAllArg;

typedef struct
{
	OXid		oxid;
	CommitSeqNo csn;
	Oid			datoid;
	Oid			old_tablespace;
	Oid			new_tablespace;
} OTablesMoveAllArg;

typedef struct
{
	Oid			datoid;
	List	   *evicted;
} OTablesEvictDBArg;

typedef struct
{
	OXid		oxid;
	CommitSeqNo csn;
	Oid			datoid;
	Oid			type_oid;
	Form_pg_type type_data;
} OTablesDropAllWithTypeArg;

typedef struct
{
	OIndexType	type;
	ORelOids	oids;
	OIndexNumber ixNum;
} OTableIndexOidsKey;

typedef struct OTablesNumArg
{
	Oid			datoid;
	int			result;
} OTablesNumArg;

static void o_table_tupdesc_init_entry(TupleDesc desc, AttrNumber att_num, char *name, OTableField *field);
static void o_tables_foreach_callback(ORelOids oids, void *arg);
static void o_tables_drop_all_callback(ORelOids oids, void *arg);
static void o_tables_truncate_unlogged_callback(OTable *o_table, void *arg);
static void o_table_oids_array_callback(ORelOids oids, void *arg);
static void o_tables_num_callback(ORelOids oids, void *arg);
static inline void o_tables_rel_fill_locktag(LOCKTAG *tag, ORelOids *oids, int lockmode, bool checkpoint);

static BTreeDescr *
oTablesGetBTreeDesc(void *arg)
{
	BTreeDescr *desc = (BTreeDescr *) arg;

	return desc;
}

static uint32
oTablesGetKeySize(void *arg)
{
	return sizeof(OTableChunkKey);
}

static uint32
oTablesGetMaxChunkSize(void *key, void *arg)
{
	uint32		max_chunk_size;

	max_chunk_size = MAXALIGN_DOWN((O_BTREE_MAX_TUPLE_SIZE * 3 - MAXALIGN(sizeof(OTableChunkKey))) / 3) - offsetof(OTableChunk, data);

	return max_chunk_size;
}

static void
oTablesUpdateKey(void *key, uint32 chunknum, void *arg)
{
	OTableChunkKey *ckey = (OTableChunkKey *) key;

	ckey->chunknum = chunknum;
}

static void *
oTablesGetNextKey(void *key, void *arg)
{
	OTableChunkKey *ckey = (OTableChunkKey *) key;
	static OTableChunkKey nextKey;

	nextKey = *ckey;
	if (likely(nextKey.oids.relnode != UINT32_MAX))
	{
		nextKey.oids.relnode++;
		nextKey.chunknum = 0;
	}
	else
	{
		/* See oIndicesGetNextKey() for why the bound moves sideways here. */
		nextKey.chunknum = UINT32_MAX;
	}

	return (Pointer) &nextKey;
}

static OTuple
oTablesCreateTuple(void *key, Pointer data, uint32 offset, uint32 chunknum,
				   int length, void *arg)
{
	OTableChunkKey *ckey = (OTableChunkKey *) key;
	OTableChunk *chunk;
	OTuple		result;

	ckey->chunknum = chunknum;

	chunk = (OTableChunk *) palloc(offsetof(OTableChunk, data) + length);
	chunk->key = *ckey;
	chunk->dataLength = length;
	memcpy(chunk->data, data + offset, length);

	result.data = (Pointer) chunk;
	result.formatFlags = 0;

	return result;
}

static OTuple
oTablesCreateKey(void *key, uint32 chunknum, void *arg)
{
	OTableChunkKey *ckey = (OTableChunkKey *) key;
	OTableChunkKey *ckey_copy;
	OTuple		result;

	ckey_copy = (OTableChunkKey *) palloc(sizeof(OTableChunkKey));
	*ckey_copy = *ckey;

	result.data = (Pointer) ckey_copy;
	result.formatFlags = 0;

	return result;
}

static Pointer
oTablesGetTupleData(OTuple tuple, void *arg)
{
	OTableChunk *chunk = (OTableChunk *) tuple.data;

	return chunk->data;
}

static uint32
oTablesGetTupleChunknum(OTuple tuple, void *arg)
{
	OTableChunk *chunk = (OTableChunk *) tuple.data;

	return chunk->key.chunknum;
}

static uint32
oTablesGetTupleDataSize(OTuple tuple, void *arg)
{
	OTableChunk *chunk = (OTableChunk *) tuple.data;

	return chunk->dataLength;
}

static TupleFetchCallbackResult
oTablesFetchCallback(OTuple tuple, OXid tupOxid, OSnapshot *oSnapshot,
					 bool deleted, void *arg, bool oxidIsFinished)
{
	OTableChunkKey *tupleKey = (OTableChunkKey *) tuple.data;
	OTableChunkBoundKey *boundKey = (OTableChunkBoundKey *) arg;

	if (ORelOidsIsEqual(tupleKey->oids, boundKey->key.oids))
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
	 * The O_TABLES comparator orders by (datoid, relnode, chunknum) and omits
	 * reloid, so a lookup can land on a chunk whose full relation OIDs do not
	 * match the requested key (e.g. on a relnode collision). Reject such a
	 * chunk instead of returning it: the iterator turns NotMatch into a NULL
	 * result, preventing foreign metadata from being deserialized.
	 */
	if (!ORelOidsIsEqual(tupleKey->oids, boundKey->key.oids))
		return OTupleFetchNotMatch;

	return OTupleFetchMatch;
}

static ToastAPI oTablesToastAPI = {
	.getBTreeDesc = oTablesGetBTreeDesc,
	.getBTreeVersion = NULL,
	.getBaseBTreeVersion = NULL,
	.getKeySize = oTablesGetKeySize,
	.getMaxChunkSize = oTablesGetMaxChunkSize,
	.updateKey = oTablesUpdateKey,
	.getNextKey = oTablesGetNextKey,
	.createTuple = oTablesCreateTuple,
	.createKey = oTablesCreateKey,
	.getTupleData = oTablesGetTupleData,
	.getTupleChunknum = oTablesGetTupleChunknum,
	.getTupleDataSize = oTablesGetTupleDataSize,
	.deleteLogFullTuple = false,
	.fetchCallback = oTablesFetchCallback
};

static void
o_tables_foreach_oids(OTablesOidsCallback callback,
					  OSnapshot *oSnapshot,
					  void *arg)
{
	OTableChunkKey chunk_key;
	ORelOids	oids = {0, 0, 0},
				old_oids PG_USED_FOR_ASSERTS_ONLY;
	BTreeIterator *it;
	OTuple		tuple;
	BTreeDescr *desc = get_sys_tree(SYS_TREES_O_TABLES);

	chunk_key.oids = oids;
	chunk_key.chunknum = 0;

	it = o_btree_iterator_create(desc, (Pointer) &chunk_key, BTreeKeyBound,
								 oSnapshot, ForwardScanDirection);

	tuple = o_btree_iterator_fetch(it, NULL, NULL,
								   BTreeKeyNone, false, NULL);
	old_oids = oids;
	while (!O_TUPLE_IS_NULL(tuple))
	{
		OTableChunk *chunk = (OTableChunk *) tuple.data;

		oids = chunk->key.oids;
		Assert(ORelOidsIsValid(oids));
		Assert(!ORelOidsIsEqual(old_oids, oids));
		old_oids = oids;

		callback(oids, arg);

		pfree(tuple.data);
		btree_iterator_free(it);

		/* go to the next oid; see o_indices_foreach_oids() on the wrap */
		if (likely(oids.relnode != UINT32_MAX))
		{
			oids.relnode += 1;
			chunk_key.chunknum = 0;
		}
		else
			chunk_key.chunknum = UINT32_MAX;
		chunk_key.oids = oids;

		it = o_btree_iterator_create(desc, (Pointer) &chunk_key, BTreeKeyBound,
									 oSnapshot, ForwardScanDirection);
		tuple = o_btree_iterator_fetch(it, NULL, NULL,
									   BTreeKeyNone, false, NULL);
	}
	btree_iterator_free(it);
}

/*
 * It can be much more efficient.
 */
static void
o_tables_foreach(OTablesCallback callback,
				 OSnapshot *oSnapshot,
				 void *arg)
{
	OTablesForeachArg foreach_arg;

	foreach_arg.callback = callback;
	foreach_arg.arg = arg;

	o_tables_foreach_oids(o_tables_foreach_callback, oSnapshot, &foreach_arg);
}

static char *
o_deparse_expression(char *expr_str, Oid relid)
{
	Datum		expr;
	text	   *expr_text = cstring_to_text(expr_str);

	expr = DirectFunctionCall2(pg_get_expr, (Datum) expr_text,
							   ObjectIdGetDatum(relid));
	return TextDatumGetCString(expr);
}

/*
 * Replace constants of anonymous record types with row constructors.  The
 * typmod of such a constant refers to the record type cache of the backend,
 * which has built it, and means nothing to other processes.
 */
static Node *
expand_record_consts_mutator(Node *node, void *context)
{
	if (node == NULL)
		return NULL;

	if (IsA(node, Const) &&
		((Const *) node)->consttype == RECORDOID &&
		!((Const *) node)->constisnull)
	{
		Const	   *con = (Const *) node;
		HeapTupleHeader rec = DatumGetHeapTupleHeader(con->constvalue);
		TupleDesc	tupdesc;
		HeapTupleData tuple;
		Datum	   *values;
		bool	   *nulls;
		RowExpr    *row = makeNode(RowExpr);
		int			i;

		tupdesc = lookup_rowtype_tupdesc_copy(HeapTupleHeaderGetTypeId(rec),
											  HeapTupleHeaderGetTypMod(rec));
		values = palloc_array(Datum, tupdesc->natts);
		nulls = palloc_array(bool, tupdesc->natts);

		tuple.t_len = HeapTupleHeaderGetDatumLength(rec);
		ItemPointerSetInvalid(&tuple.t_self);
		tuple.t_tableOid = InvalidOid;
		tuple.t_data = rec;
		heap_deform_tuple(&tuple, tupdesc, values, nulls);

		for (i = 0; i < tupdesc->natts; i++)
		{
			Form_pg_attribute attr = TupleDescAttr(tupdesc, i);
			Const	   *arg;

			arg = makeConst(attr->atttypid, attr->atttypmod,
							attr->attcollation, attr->attlen,
							values[i], nulls[i], attr->attbyval);
			row->args = lappend(row->args,
								expand_record_consts_mutator((Node *) arg,
															 context));
			row->colnames = lappend(row->colnames,
									makeString(pstrdup(NameStr(attr->attname))));
		}
		row->row_typeid = RECORDOID;
		row->row_format = COERCE_EXPLICIT_CALL;
		row->location = con->location;

		return (Node *) row;
	}

	return expression_tree_mutator(node, expand_record_consts_mutator,
								   context);
}

/*
 * Prepare an index expression or predicate for storing in OTable.
 */
static Node *
plan_index_expr(Node *expr)
{
	return expand_record_consts_mutator((Node *) expression_planner((Expr *) expr),
										NULL);
}

void
o_table_fill_index(OTable *o_table, OIndexNumber ix_num, Relation index_rel)
{
	OTableIndex *index = &o_table->indices[ix_num];
	ListCell   *index_expr_elem;
	int			ix_exprfield_num;
	ListCell   *lc;
	MemoryContext mcxt,
				old_mcxt;
	int			keyno;
	Datum		datum;
	oidvector  *indclass;
	bool		isnull;
	int			i;

	if (index->index_mctx)
	{
		MemoryContextDelete(index->index_mctx);
		index->index_mctx = NULL;
	}
	mcxt = OGetIndexContext(index);
	old_mcxt = MemoryContextSwitchTo(mcxt);
	RelationGetIndexExpressions(index_rel);
	RelationGetIndexPredicate(index_rel);
	index_expr_elem = list_head(index_rel->rd_indexprs);
	if (index_rel->rd_indexprs != NIL)
	{
		index->nexprfields = list_length(index_rel->rd_indexprs);
		index->exprfields = palloc0(index->nexprfields * sizeof(OTableField));
	}
	index->immediate = index_rel->rd_index->indimmediate;
	index->predicate = (List *)
		plan_index_expr((Node *) index_rel->rd_indpred);
	if (index->predicate)
	{
		index->predicate_str =
			o_deparse_expression(nodeToString(index->predicate),
								 o_table->oids.reloid);
	}
	o_collect_funcexpr((Node *) index->predicate);
	index->expressions = NIL;
	foreach(lc, index_rel->rd_indexprs)
	{
		index->expressions = lappend(index->expressions,
									 plan_index_expr((Node *) lfirst(lc)));
	}
	o_collect_funcexpr((Node *) index->expressions);
	if (index->type == oIndexExclusion)
	{
		Oid		   *op_operators,
				   *op_procs;
		uint16	   *op_strats;

		Assert(index_rel->rd_index->indisexclusion);
		RelationGetExclusionInfo(index_rel, &op_operators, &op_procs, &op_strats);

		index->exclops = palloc0(index->nkeyfields * sizeof(Oid));
		for (i = 0; i < index->nkeyfields; i++)
		{
			index->exclops[i] = index_rel->rd_exclops[i];
			o_collect_op_by_oid(index->exclops[i]);
		}
	}
	MemoryContextSwitchTo(old_mcxt);

	/* Must get indclass the hard way */
	datum = SysCacheGetAttr(INDEXRELID, index_rel->rd_indextuple,
							Anum_pg_index_indclass, &isnull);
	Assert(!isnull);
	indclass = (oidvector *) DatumGetPointer(datum);

	ix_exprfield_num = 0;
	for (keyno = 0; keyno < index->nfields; keyno++)
	{
		AttrNumber	attnum = index_rel->rd_index->indkey.values[keyno];
		OTableIndexField *ix_field;
		OTableField *exprField = NULL;

		ix_field = &index->fields[keyno];
		if (AttributeNumberIsValid(attnum))
		{
			/* Field validation performed in o_validate_index_elements */
			ix_field->attnum = attnum - 1;
		}
		else
		{
			/* Expressional index */
			Node	   *indexkey;
			HeapTuple	tuple;
			Form_pg_type typeTup;
			Oid			field_typeid;

			Assert(index_rel->rd_indexprs);
			indexkey = lfirst(index_expr_elem);
			index_expr_elem = lnext(index_rel->rd_indexprs, index_expr_elem);
			exprField = &index->exprfields[ix_exprfield_num++];

			/*
			 * Lookup the expression type in pg_type for the type length etc.
			 */
			field_typeid = exprType(indexkey);
			tuple = SearchSysCache1(TYPEOID, ObjectIdGetDatum(field_typeid));
			if (!HeapTupleIsValid(tuple))
				elog(ERROR, "cache lookup failed for type %u", field_typeid);
			typeTup = (Form_pg_type) GETSTRUCT(tuple);

			/*
			 * Assign some of the attributes values. Leave the rest.
			 */
			namestrcpy(&(exprField->name),
					   o_deparse_expression(nodeToString(indexkey),
											o_table->oids.reloid));
			exprField->typid = field_typeid;
			exprField->typlen = typeTup->typlen;
			exprField->byval = typeTup->typbyval;
			exprField->storage = typeTup->typstorage;
			exprField->align = typeTup->typalign;
			exprField->typmod = exprTypmod(indexkey);
			exprField->collation = exprCollation(indexkey);

			orioledb_save_collation(exprField->collation);

			ReleaseSysCache(tuple);

			/*
			 * Make sure the expression yields a type that's safe to store in
			 * an index.  We need this defense because we have index opclasses
			 * for pseudo-types such as "record", and the actually stored type
			 * had better be safe; eg, a named composite type is okay, an
			 * anonymous record type is not.  The test is the same as for
			 * whether a table column is of a safe type (which is why we
			 * needn't check for the non-expression case).
			 */
			CheckAttributeType("EXPR_FIELD",
							   exprField->typid, exprField->collation,
							   NIL, 0);

			ix_field->attnum = EXPR_ATTNUM;
		}

		if (keyno >= index->nkeyfields)
		{
			OTableIndex *primary = NULL;
			bool		pk_member = false;
			OTableIndexField *primary_field = NULL;
			int			pk_field;

			if (o_table->has_primary)
			{
				primary = &o_table->indices[PrimaryIndexNumber];

				for (pk_field = 0; pk_field < primary->nfields; pk_field++)
				{
					primary_field = &primary->fields[pk_field];

					if (primary_field->attnum == ix_field->attnum)
					{
						pk_member = true;
						break;
					}
				}
			}

			if (pk_member)
			{
				ix_field->collation = primary_field->collation;
				ix_field->opclass = primary_field->opclass;
				ix_field->ordering = primary_field->ordering;
				ix_field->nullsOrdering = primary_field->nullsOrdering;
				ix_field->hash_fn_oid = primary_field->hash_fn_oid;
			}
			else
			{
				/*
				 * Included columns have no collation, no opclass and no
				 * ordering options.
				 */
				ix_field->collation = InvalidOid;
				ix_field->opclass = InvalidOid;
				ix_field->ordering = SORTBY_DEFAULT;
				ix_field->nullsOrdering = SORTBY_NULLS_DEFAULT;
				ix_field->hash_fn_oid = InvalidOid;
			}
		}
		else
		{
			int16		opt = index_rel->rd_indoption[keyno];
			Oid			typid;
			bool		hashable = true;
			List	   *processed = NIL;

			if (AttributeNumberIsValid(attnum))
			{
				typid = o_table->fields[ix_field->attnum].typid;
			}
			else
			{
				Assert(exprField != NULL);
				Assert(OidIsValid(exprField->typid));
				typid = exprField->typid;
			}
			ix_field->collation = index_rel->rd_indcollation[keyno];
			ix_field->opclass = indclass->values[keyno];

			o_validate_composite_type(typid, ix_field->opclass);

			ix_field->ordering = SORTBY_DEFAULT;
			ix_field->nullsOrdering = SORTBY_NULLS_DEFAULT;
			if (opt & INDOPTION_DESC)
			{
				ix_field->ordering = SORTBY_DESC;
				if ((opt & INDOPTION_NULLS_FIRST) == 0)
					ix_field->nullsOrdering = SORTBY_NULLS_LAST;
			}
			else if (opt & INDOPTION_NULLS_FIRST)
			{
				ix_field->nullsOrdering = SORTBY_NULLS_FIRST;
			}

			hashable = custom_type_try_add_hash_fn_if_needed(typid,
															 ix_field->opclass,
															 &processed);
			list_free_deep(processed);

			if (hashable)
			{
				ix_field->hash_fn_oid = o_get_hash_proc_by_btree_opclass(ix_field->opclass);
			}
			else
			{
				ix_field->hash_fn_oid = O_DEFAULT_HASH_FN_OID;
				ereport(WARNING,
						(errmsg("failed to fetch the hash function for btree opclass %s", generate_opclass_name(ix_field->opclass)),
						 errdetail("Recovery might be slow due to inability to distribute values among the workers.")));
			}
		}
		orioledb_save_collation(ix_field->collation);
	}
}

/*
 * Re-derive only the node-tree members (expressions and predicate) of an
 * index from the catalog and replant them into the index's memory context.
 *
 * Used by orioledb_upgrade_refresh() after a cross-major pg_upgrade: the
 * carried-over node trees were written in another PostgreSQL major's
 * nodeToString format and are dropped on read (see o_deserialize_node),
 * leaving these lists NULL.  Everything else in the OTableIndex (fields,
 * exprfields, opclasses, collations, ...) deserializes unchanged because it
 * has a fixed binary layout, so -- unlike o_table_fill_index -- we
 * deliberately do *not* re-run the type/opclass/hash machinery.  That work is
 * both unnecessary here (those fields are already correct) and unsafe to run
 * against carried-over data, as it consults the version-specific class cache
 * which may not be readable in the running major.
 *
 * Returns true if the index actually carries node trees (and was thus
 * rewritten), false if it has none.
 */
bool
o_table_refresh_index_exprs(OTable *o_table, OIndexNumber ix_num,
							Relation index_rel)
{
	OTableIndex *index = &o_table->indices[ix_num];
	MemoryContext mcxt,
				old_mcxt;
	ListCell   *lc;

	RelationGetIndexExpressions(index_rel);
	RelationGetIndexPredicate(index_rel);

	/* No node trees were persisted for this index: nothing to rewrite. */
	if (index_rel->rd_indexprs == NIL && index_rel->rd_indpred == NIL)
		return false;

	mcxt = OGetIndexContext(index);
	old_mcxt = MemoryContextSwitchTo(mcxt);

	index->predicate = (List *)
		plan_index_expr((Node *) index_rel->rd_indpred);
	if (index->predicate)
		index->predicate_str =
			o_deparse_expression(nodeToString(index->predicate),
								 o_table->oids.reloid);

	index->expressions = NIL;
	foreach(lc, index_rel->rd_indexprs)
	{
		index->expressions = lappend(index->expressions,
									 plan_index_expr((Node *) lfirst(lc)));
	}

	/*
	 * Repopulate the sys caches these expressions/predicates reference
	 * (types, operators, procedures, ...).  This runs in a normal
	 * transaction, so the class cache -- dropped by the cross-major reset
	 * because its FormData_pg_attribute layout is version-dependent -- is
	 * refilled from the relcache in the running server's format.  Recovery
	 * and the checkpointer later read these entries via the syscache hook
	 * without a catalog of their own, so they must be present and
	 * current-format before then.
	 *
	 * Use the refresh variant: a referenced SQL function's proc-cache entry
	 * may already exist but hold parse trees in the old major's node-tree
	 * format (unreadable here), and the proc cache forbids in-place updates,
	 * so the stale entry is dropped and re-created from the current catalog
	 * in this server's format.  This is safe now that the class cache is
	 * reset first: rebuilding a proc entry collects its referenced types into
	 * an empty class-cache tree, which refills from the relcache instead of
	 * deserializing a stale old-major entry -- the deserialize that crashed
	 * the earlier walker-based rebuild before the class cache was reset.
	 */
	o_collect_funcexpr_refresh((Node *) index->predicate);
	o_collect_funcexpr_refresh((Node *) index->expressions);

	MemoryContextSwitchTo(old_mcxt);
	return true;
}

void
o_table_resize_constr(OTable *o_table)
{
	MemoryContext oldcxt;
	MemoryContext tbl_cxt;

	tbl_cxt = OGetTableContext(o_table);
	oldcxt = MemoryContextSwitchTo(tbl_cxt);

	if (o_table->nfields > 0)
	{
		if (!o_table->missing)
			o_table->missing = palloc0(o_table->nfields * sizeof(AttrMissing));
		else
			o_table->missing = repalloc(o_table->missing,
										o_table->nfields *
										sizeof(AttrMissing));
		o_table->missing[o_table->nfields - 1].am_present = false;
		o_table->missing[o_table->nfields - 1].am_value = 0;
	}

	MemoryContextSwitchTo(oldcxt);
}

Datum
o_eval_default(OTable *o_table, Relation rel, Node *expr, TupleTableSlot *scantuple,
			   bool byval, int16 typlen, bool *isNull)
{
	MemoryContext oldcxt;
	MemoryContext tbl_cxt = OGetTableContext(o_table);
	Datum		new_val;
	Expr	   *expr2;
	ParseNamespaceItem *nsitem;
	ParseState *pstate;
	EState	   *estate = NULL;
	ExprContext *econtext;
	ExprState  *exprState;
	Datum		result = 0;

	if (!expr)
	{
		*isNull = true;
		return result;
	}

	pstate = make_parsestate(NULL);
	pstate->p_sourcetext = NULL;
	nsitem = addRangeTableEntryForRelation(pstate, rel, AccessShareLock,
										   NULL, false, true);
	addNSItemToQuery(pstate, nsitem, true, true, true);

	expr2 = expression_planner((Expr *) expr);

	oldcxt = MemoryContextSwitchTo(tbl_cxt);
	estate = CreateExecutorState();
	exprState = ExecPrepareExpr(expr2, estate);
	econtext = GetPerTupleExprContext(estate);

	if (scantuple)
		econtext->ecxt_scantuple = scantuple;
	new_val = ExecEvalExpr(exprState, econtext, isNull);

	FreeExecutorState(estate);
	free_parsestate(pstate);

	if (!*isNull)
		result = datumCopy(new_val, byval, typlen);
	MemoryContextSwitchTo(oldcxt);
	return result;
}

void
o_table_fill_constr(OTable *o_table, Relation rel, int fieldnum,
					OTableField *old_field, OTableField *field)
{
	MemoryContext oldcxt;
	MemoryContext tbl_cxt = OGetTableContext(o_table);
	AttrMissing attrmiss_temp;
	Node	   *defaultexpr;
	AttrMissing *attrmiss = NULL;
	bool		missingIsNull = true;
	bool		has_domain_constraints = false;
	bool		is_domain_override;

	if (field->hasdef || get_typtype(field->typid) == TYPTYPE_DOMAIN)
		defaultexpr = build_column_default(rel, fieldnum + 1);
	else
		defaultexpr = NULL;

	has_domain_constraints = DomainHasConstraints(field->typid);

	/*
	 * is_domain_override detects the late call that must override a domain
	 * default recorded by the early call for the same column.  Checking it
	 * separately from o_in_add_column lets us clear o_in_add_column
	 * unconditionally, so it cannot leak to unrelated calls within the same
	 * statement (e.g. SET DEFAULT processed in a later ALTER TABLE pass).
	 */
	is_domain_override = (old_field &&
						  OidIsValid(o_add_column_early_reloid) &&
						  RelationGetRelid(rel) == o_add_column_early_reloid &&
						  fieldnum == o_add_column_early_fieldnum);

	if ((o_in_add_column || is_domain_override) &&
		!field->generated &&
		!has_domain_constraints &&
		!contain_volatile_functions((Node *) defaultexpr))
	{
		attrmiss_temp.am_value = o_eval_default(o_table, rel, defaultexpr, NULL,
												field->byval, field->typlen,
												&missingIsNull);
		attrmiss_temp.am_present = true;

		if (!old_field ||
			(!missingIsNull &&
			 (!old_field->hasmissing || is_domain_override)))
		{
			attrmiss = &attrmiss_temp;

			/*
			 * A missing value exists only when the evaluated default is
			 * non-null.  For ADD COLUMN (!old_field) the guard above is
			 * short-circuited, so gate hasmissing on missingIsNull here too;
			 * otherwise a null default (e.g. adding a domain column with no
			 * default) would mark the missing value present and datumCopy() a
			 * NULL varlena below -> crash.  attrmiss stays set so the new
			 * column's missing slot is still initialized (am_present =
			 * false).
			 */
			field->hasmissing = !missingIsNull;
		}
	}
	o_in_add_column = false;
	if (old_field)
	{
		o_add_column_early_reloid = InvalidOid;
		o_add_column_early_fieldnum = -1;
	}
	else
	{
		o_add_column_early_reloid = RelationGetRelid(rel);
		o_add_column_early_fieldnum = fieldnum;
	}

	oldcxt = MemoryContextSwitchTo(tbl_cxt);

	if (attrmiss)
	{
		o_table->missing[fieldnum].am_present = field->hasmissing &&
			attrmiss->am_present;
		if (o_table->missing[fieldnum].am_present)
			o_table->missing[fieldnum].am_value = datumCopy(attrmiss->am_value,
															field->byval,
															field->typlen);
		else
			o_table->missing[fieldnum].am_value = 0;
	}
	MemoryContextSwitchTo(oldcxt);
}

void
orioledb_attr_to_field(OTableField *field, Form_pg_attribute attr)
{
	strlcpy(NameStr(field->name), NameStr(attr->attname), NAMEDATALEN);
	field->typid = attr->atttypid;
	field->collation = attr->attcollation;
	field->typmod = attr->atttypmod;
	field->typlen = attr->attlen;
	field->ndims = attr->attndims;
	field->byval = attr->attbyval;
	field->align = attr->attalign;
	field->storage = attr->attstorage;
	field->compression = attr->attcompression;
	field->dropped = attr->attisdropped;
	field->notnull = attr->attnotnull;
	field->hasmissing = attr->atthasmissing;
	field->hasdef = attr->atthasdef;
	field->generated = attr->attgenerated;
}

OTable *
o_table_tableam_create(ORelOids oids, TupleDesc tupdesc, char relpersistence,
					   uint8 fillfactor, Oid tablespace, bool bridging)
{
	OTable	   *o_table;
	int			i;
	Oid			hash_opclass;
	Oid			hash_opfamily;
	char	   *prefix;
	char	   *db_prefix;

	if (tablespace == 0)
		tablespace = MyDatabaseTableSpace;
	Assert(tablespace);

	o_get_prefixes_for_tablespace(oids.datoid, tablespace, &prefix, &db_prefix);
	o_verify_dir_exists_or_create(prefix, NULL, NULL);
	o_verify_dir_exists_or_create(db_prefix, NULL, NULL);
	pfree(db_prefix);

	o_table = palloc0(sizeof(OTable));
	o_table->nfields = tupdesc->natts;
	o_table->primary_init_nfields = o_table->nfields + 1;	/* + ctid field */
	o_table->fields = palloc0(o_table->nfields * sizeof(OTableField));
	o_table->oids = oids;
	o_table->oids.spcoid = tablespace;
	Assert(o_table->oids.spcoid);
	o_table->tid_btree_ops_oid = GetDefaultOpClass(TIDOID, BTREE_AM_OID);

	hash_opclass = GetDefaultOpClass(TIDOID, HASH_AM_OID);
	hash_opfamily = get_opclass_family(hash_opclass);
	o_table->tid_hash_fn_oid = get_opfamily_proc(hash_opfamily, TIDOID, TIDOID, HASHSTANDARD_PROC);

	hash_opclass = GetDefaultOpClass(INT2OID, HASH_AM_OID);
	hash_opfamily = get_opclass_family(hash_opclass);
	o_table->int2_hash_fn_oid = get_opfamily_proc(hash_opfamily, INT2OID, INT2OID, HASHSTANDARD_PROC);

	hash_opclass = GetDefaultOpClass(INT4OID, HASH_AM_OID);
	hash_opfamily = get_opclass_family(hash_opclass);
	o_table->int4_hash_fn_oid = get_opfamily_proc(hash_opfamily, INT4OID, INT4OID, HASHSTANDARD_PROC);

	o_table->default_compress = InvalidOCompress;
	o_table->primary_compress = InvalidOCompress;
	o_table->toast_compress = InvalidOCompress;
	o_table->fillfactor = fillfactor;
	o_table->persistence = relpersistence;
	o_table->data_version = ORIOLEDB_SYS_TREE_VERSION;
	/* No index incarnations yet for a freshly created table. */
	o_table->toast_ixversion = O_TABLE_INVALID_VERSION; /* uninitialized */
	o_table->primary_ixversion = O_TABLE_INVALID_VERSION;	/* uninitialized */
	o_table->bridge_ixversion = O_TABLE_INVALID_VERSION;	/* uninitialized */
	o_table->index_bridging = bridging;

	for (i = 0; i < tupdesc->natts; i++)
	{
		OTableField *field = &o_table->fields[i];

		orioledb_attr_to_field(field, TupleDescAttr(tupdesc, i));
		orioledb_save_collation(field->collation);
	}
	o_table->nindices = 0;
	o_table_resize_constr(o_table);

	return o_table;
}

static OTableField builtin_fields[] =
{
	{{{0}}, INT2OID, InvalidOid, -1, 0, true, false, true, 2, 's', 'p'},
	{{{0}}, INT4OID, InvalidOid, -1, 0, true, false, true, 4, 'i', 'p'},
	{{{0}}, OIDOID, InvalidOid, -1, 0, true, false, true, 4, 'i', 'p'},
	{{{0}}, TIDOID, InvalidOid, -1, 0, false, false, true, 6, 's', 'p'},
	{{{0}}, BYTEAOID, InvalidOid, -1, 0, false, false, true, -1, 'i', 'x'}
};

OTableField *
o_tables_get_builtin_field(Oid type)
{
	int			i;

	for (i = 0; i < sizeof(builtin_fields) / sizeof(builtin_fields[0]); i++)
	{
		if (type == builtin_fields[i].typid)
		{
			return &builtin_fields[i];
		}
	}
	Assert(false);				/* shouldn't get there */
	return NULL;
}

/*
 * We hold data of some types itself because they used inside o_tables.
 */
void
o_tables_tupdesc_init_builtin(TupleDesc desc, AttrNumber att_num, char *name, Oid type)
{
	o_table_tupdesc_init_entry(desc, att_num, name, o_tables_get_builtin_field(type));
}

/*
 * Returns tuple descriptor made from array
 */
TupleDesc
o_table_fields_make_tupdesc(OTableField *fields, int nfields)
{
	OTableField *field;
	TupleDesc	tupdesc = CreateTemplateTupleDesc(nfields);
	int			i;

	for (i = 0; i < nfields; i++)
	{
		field = &fields[i];
		o_table_tupdesc_init_entry(tupdesc, i + 1, NameStr(field->name), field);
	}
	return tupdesc;
}

/*
 * Where in a leaf tuple descriptor the OTable's own fields begin: after the
 * synthetic ctid field of a table without a primary key, and after the bridge
 * ctid field of a table with a bridged index.
 */
static inline int
o_tupdesc_fields_start(OTable *o_table)
{
	int			fields_start = o_table->has_primary ? 0 : 1;

	if (o_table->index_bridging)
		fields_start++;

	return fields_start;
}

#ifdef USE_ASSERT_CHECKING
/*
 * Does this leaf tuple descriptor describe exactly the fields of *o_table?
 *
 * The descriptor is built from an OIndex record and the constraints from an
 * OTable record.  o_tupdesc_load_constr() reads the two together -- it sizes
 * missing[] from the OTable and copies each Datum by the OTable's
 * byval/typlen, while FreeTupleDesc() later frees it by the descriptor's --
 * so they have to be the same incarnation of the relation.  Callers establish
 * that from the index incarnation version (see o_index_fill_descr()); this is
 * what it buys them, and what the assertion below spells out.
 */
static bool
o_tupdesc_matches_o_table(TupleDesc tupdesc, OTable *o_table)
{
	int			fields_start = o_tupdesc_fields_start(o_table);
	int			i;

	if (tupdesc->natts != o_table->nfields + fields_start)
		return false;

	for (i = 0; i < o_table->nfields; i++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, i + fields_start);
		OTableField *field = &o_table->fields[i];

		if (att->attbyval != field->byval || att->attlen != field->typlen)
			return false;
	}

	return true;
}
#endif							/* USE_ASSERT_CHECKING */

void
o_tupdesc_load_constr(TupleDesc tupdesc, OTable *o_table, OIndexDescr *descr)
{
	MemoryContext oldcxt;
	MemoryContext idx_cxt;
	int			i;
	int			fields_start;
	int			all_attrs = o_table->nfields;

	idx_cxt = OGetIndexContext(descr);
	oldcxt = MemoryContextSwitchTo(idx_cxt);
	fields_start = o_tupdesc_fields_start(o_table);

	all_attrs += fields_start;

	/*
	 * FreeTupleDesc() walks missing[] over the whole [0, natts) range and
	 * decides how to free each entry from TupleDescAttr(tupdesc,
	 * i)->attbyval. So the array we build here must cover natts exactly, and
	 * entry i must describe attribute i.  Both hold only while the OTable we
	 * were handed and the OIndex that produced this tupdesc are the same
	 * incarnation of the relation -- which o_index_fill_descr() establishes
	 * from the index incarnation version before it calls us, and which
	 * o_tupdesc_matches_o_table() states in terms of the two records
	 * themselves.  If they ever diverge the mismatch is silent here and only
	 * surfaces much later, as a pfree() of a bogus pointer inside
	 * FreeTupleDesc().
	 */
	Assert(o_tupdesc_matches_o_table(tupdesc, o_table));
	Assert(tupdesc->natts == all_attrs);

	tupdesc->constr = (TupleConstr *) palloc0(sizeof(TupleConstr));
	tupdesc->constr->missing = (AttrMissing *) palloc0(all_attrs * sizeof(AttrMissing));

	if (!o_table->has_primary)
		tupdesc->constr->missing[0].am_present = false;

	for (i = 0; i < o_table->nfields; i++)
	{
		OTableField *field = &o_table->fields[i];
		AttrMissing *tupdesc_miss = &tupdesc->constr->missing[i + fields_start];

		/*
		 * The predicate used to copy the Datum here must be the one
		 * FreeTupleDesc() will use to free it, or a by-value Datum gets
		 * pfree()d as if it were a pointer.
		 */
		Assert(i + fields_start < tupdesc->natts);
		Assert(TupleDescAttr(tupdesc, i + fields_start)->attbyval == field->byval);
		Assert(TupleDescAttr(tupdesc, i + fields_start)->attlen == field->typlen);

		tupdesc_miss->am_present = o_table->missing[i].am_present;

		if (o_table->missing[i].am_present)
		{
			tupdesc_miss->am_value =
				datumCopy(o_table->missing[i].am_value, field->byval,
						  field->typlen);
		}
	}

	if (o_table->index_bridging)
	{
		AttrMissing *tupdesc_miss = &tupdesc->constr->missing[fields_start - 1];

		tupdesc_miss->am_present = false;
		tupdesc_miss->am_value = 0;
	}
	MemoryContextSwitchTo(oldcxt);
}

TupleDesc
o_table_tupdesc(OTable *o_table)
{
	TupleDesc	tupdesc;

	tupdesc = o_table_fields_make_tupdesc(o_table->fields, o_table->nfields);
	if (IsTransactionState())
		tupdesc->tdtypeid = get_rel_type_id(o_table->oids.reloid);
	else if (OidIsValid(o_table->oids.reloid))

		/*
		 * During recovery there is no active transaction, so we can't call
		 * get_rel_type_id().  Set tdtypeid to the reloid directly as a proxy
		 * to ensure it is not left as RECORDOID.  Any non-RECORDOID value is
		 * sufficient because the sole consumer of tdtypeid in the orioledb
		 * slot code (tts_orioledb_getsomeattrs) only checks whether it equals
		 * RECORDOID to decide if the tuple is stored in index column order.
		 * Table leaf tuples are always stored in table column order, so
		 * index_order must be false; leaving tdtypeid as RECORDOID would
		 * incorrectly flip index_order to true for tables where all columns
		 * happen to form the primary key, causing attribute-position
		 * scrambling and B-tree corruption on the replica.
		 */
		tupdesc->tdtypeid = o_table->oids.reloid;
	return tupdesc;
}

static int
index_keys_cmp(const void *p1, const void *p2)
{
	const OTableIndexOidsKey *key1 = (const OTableIndexOidsKey *) p1;
	const OTableIndexOidsKey *key2 = (const OTableIndexOidsKey *) p2;

	if (key1->type < key2->type)
		return -1;
	else if (key1->type > key2->type)
		return 1;

	if (key1->oids.datoid < key2->oids.datoid)
		return -1;
	else if (key1->oids.datoid > key2->oids.datoid)
		return 1;

	if (key1->oids.reloid < key2->oids.reloid)
		return -1;
	else if (key1->oids.reloid > key2->oids.reloid)
		return 1;

	if (key1->oids.relnode < key2->oids.relnode)
		return -1;
	else if (key1->oids.relnode > key2->oids.relnode)
		return 1;

	return 0;
}

static OTableIndexOidsKey *
o_table_make_index_oids_keys(OTable *table, int *num)
{
	OTableIndexOidsKey *keys;
	int			keys_num = 0;
	int			i;

	if (!table)
	{
		*num = 0;
		return NULL;
	}

	keys = (OTableIndexOidsKey *) palloc(sizeof(OTableIndexOidsKey) *
										 (table->nindices + 3));

	/* ctid primary index if needed */
	if (table->nindices == 0 ||
		table->indices[PrimaryIndexNumber].type != oIndexPrimary)
	{
		keys[keys_num].type = oIndexPrimary;
		keys[keys_num].ixNum = keys_num;
		keys[keys_num++].oids = table->oids;
	}

	for (i = 0; i < table->nindices; i++)
	{
		keys[keys_num].type = table->indices[i].type;
		keys[keys_num].ixNum = keys_num;
		keys[keys_num++].oids = table->indices[i].oids;
	}

	if (ORelOidsIsValid(table->bridge_oids))
	{
		keys[keys_num].type = oIndexBridge;
		keys[keys_num].ixNum = BridgeIndexNumber;
		keys[keys_num++].oids = table->bridge_oids;
	}

	if (ORelOidsIsValid(table->toast_oids))
	{
		keys[keys_num].type = oIndexToast;
		keys[keys_num].ixNum = TOASTIndexNumber;
		keys[keys_num++].oids = table->toast_oids;
	}

	qsort(keys, keys_num, sizeof(OTableIndexOidsKey), index_keys_cmp);

	*num = keys_num;
	return keys;
}

/*
 * Returns array of OIndexKey for each table index (including TOAST).
 *
 * Array is allocated in CurTransactionContext.
 */
OIndexKey *
o_table_make_index_keys(OTable *table, int *num)
{
	OIndexKey  *trees;
	int			trees_num;
	int			i;

	Assert(table && num);

	trees_num = table->nindices;
	trees = (OIndexKey *) palloc(sizeof(OIndexKey) * (trees_num + 3));
	for (i = 0; i < trees_num; i++)
	{
		trees[i].oids = table->indices[i].oids;
		trees[i].oids.spcoid = table->indices[i].oids.spcoid;
	}

	if (ORelOidsIsValid(table->bridge_oids))
	{
		trees[trees_num].oids = table->bridge_oids;
		trees[trees_num].oids.spcoid = table->oids.spcoid;
		trees_num++;
	}

	if (ORelOidsIsValid(table->toast_oids))
	{
		trees[trees_num].oids = table->toast_oids;
		trees[trees_num].oids.spcoid = table->oids.spcoid;
		trees_num++;
	}

	/* ctid primary index if needed */
	if (table->nindices == 0 ||
		table->indices[PrimaryIndexNumber].type != oIndexPrimary)
	{
		trees[trees_num].oids = table->oids;
		trees[trees_num].oids.spcoid = table->oids.spcoid;
		trees_num++;
	}

	*num = trees_num;
	return trees;
}

/*
 * Synchronizes SYS_TREES_O_INDICES with the old and new OTable index lists:
 * deletes entries absent in new_table, inserts entries absent in old_table.
 * When allow_missing_indices is true, silently skips o_indices_del failures
 * instead of raising ERROR; the OTable may reference indices whose o_indices
 * entries no longer exist.
 */
static void
o_tables_oids_indexes(OTable *old_table, OTable *new_table,
					  OXid oxid, CommitSeqNo csn,
					  bool allow_missing_indices)
{
	OTableIndexOidsKey *old_keys = NULL;
	OTableIndexOidsKey *new_keys = NULL;
	int			old_keys_num = 0,
				new_keys_num = 0,
				i = 0,
				j = 0;
	bool		reuse_relnode = false;

	old_keys = o_table_make_index_oids_keys(old_table, &old_keys_num);
	new_keys = o_table_make_index_oids_keys(new_table, &new_keys_num);

	while (i < old_keys_num || j < new_keys_num)
	{
		int			cmp;

		if (i >= old_keys_num)
		{
			cmp = 1;
		}
		else if (j >= new_keys_num)
		{
			cmp = -1;
		}
		else
		{
			cmp = index_keys_cmp(&old_keys[i], &new_keys[j]);

			if (cmp == 0)
			{
				i++;
				j++;
				continue;
			}
			else if (new_keys_num == old_keys_num &&
					 old_keys[i].oids.datoid == new_keys[j].oids.datoid &&
					 old_keys[i].oids.reloid != new_keys[j].oids.reloid &&
					 old_keys[i].oids.relnode == new_keys[j].oids.relnode)
			{
				reuse_relnode = true;
			}
		}

		if (cmp < 0)
		{
			bool		result;

			Assert(old_table);
			if (!reuse_relnode)
			{
				elog(DEBUG2, "o_indices del (%u, %u, %u, %u) - (%u, %u, %u)",
					 old_keys[i].type,
					 old_keys[i].oids.datoid,
					 old_keys[i].oids.reloid,
					 old_keys[i].oids.relnode,
					 old_table->oids.datoid,
					 old_table->oids.reloid,
					 old_table->oids.relnode);

				result = o_indices_del(old_table, old_keys[i].ixNum,
									   oxid, csn);
				if (!result && !allow_missing_indices)
					elog(ERROR, "missing entries in o_indices");
			}
			i++;
		}

		if (cmp > 0)
		{
			bool		result PG_USED_FOR_ASSERTS_ONLY;

			Assert(new_table);
			if (!reuse_relnode)
			{
				elog(DEBUG2, "o_indices add (%u, %u, %u, %u) - (%u, %u, %u)",
					 new_keys[j].type,
					 new_keys[j].oids.datoid,
					 new_keys[j].oids.reloid,
					 new_keys[j].oids.relnode,
					 new_table->oids.datoid,
					 new_table->oids.reloid,
					 new_table->oids.relnode);

				result = o_indices_add(new_table, new_keys[j].ixNum,
									   oxid, csn);
				Assert(result || allow_missing_indices);
			}
			reuse_relnode = false;
			j++;
		}
	}
}

OTable *
o_tables_drop_by_oids(ORelOids oids, OXid oxid, CommitSeqNo csn)
{
	OTableChunkKey key;
	OTable	   *table = NULL;
	bool		result = false,
				any_wal = false;
	BTreeDescr *sys_tree = NULL;

	key.oids = oids;
	key.chunknum = 0;

	systrees_modify_start();
	table = o_tables_get(oids);
	Assert(table);
	if (table)
	{
		o_tables_oids_indexes(table, NULL, oxid, csn, true);
		sys_tree = get_sys_tree(SYS_TREES_O_TABLES);
		any_wal = table->persistence != RELPERSISTENCE_TEMP;
		result = generic_toast_delete_optional_wal(&oTablesToastAPI,
												   (Pointer) &key, oxid, csn,
												   sys_tree, any_wal);
	}
	else
	{
		ereport(ERROR,
				errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				errmsg("[%s]: table == NULL", __func__));
	}
	systrees_modify_end(any_wal);

	if (result)
	{
		return table;
	}
	else
	{
		if (table)
			o_table_free(table);
		return NULL;
	}
}

void
o_tables_drop_all(OXid oxid, CommitSeqNo csn, Oid database_id)
{
	OTablesDropAllArg arg;

	arg.oxid = oxid;
	arg.csn = csn;
	arg.datoid = database_id;

	o_tables_foreach_oids(o_tables_drop_all_callback,
						  &o_non_deleted_snapshot, &arg);
}

static void
o_tables_move_all_callback(OTable *o_table, void *arg)
{
	OTablesMoveAllArg *move_arg = (OTablesMoveAllArg *) arg;
	int			ctid_idx_off = o_table->has_primary ? 0 : 1;
	bool		table_moved = false;

	Assert(o_table);

	if (move_arg->datoid != o_table->oids.datoid)
		return;

	/*
	 * The tablespace is part of the tree-identity keys (OIndexChunkKey,
	 * SharedRootInfo, seq_buf, ...), so moving a tree between tablespaces
	 * must delete the old-tablespace-keyed OIndex entry and insert a
	 * new-tablespace-keyed one (o_indices_move), rather than an in-place
	 * update keyed by the new tablespace which would orphan the old entry.
	 */
	if (o_table->oids.spcoid == move_arg->old_tablespace)
	{
		o_table->oids.spcoid = move_arg->new_tablespace;
		if (!o_table->has_primary)
		{
			o_indices_move(o_table, PrimaryIndexNumber, move_arg->old_tablespace,
						   move_arg->oxid, move_arg->csn);
			o_move_tree_meta(o_table->oids.datoid, o_table->oids.relnode,
							 move_arg->old_tablespace, move_arg->new_tablespace);
			table_moved = true;
		}
		if (ORelOidsIsValid(o_table->toast_oids))
		{
			o_table->toast_oids.spcoid = move_arg->new_tablespace;
			o_indices_move(o_table, TOASTIndexNumber, move_arg->old_tablespace,
						   move_arg->oxid, move_arg->csn);
			o_move_tree_meta(o_table->toast_oids.datoid, o_table->toast_oids.relnode,
							 move_arg->old_tablespace, move_arg->new_tablespace);
			table_moved = true;
		}
		if (ORelOidsIsValid(o_table->bridge_oids))
		{
			o_table->bridge_oids.spcoid = move_arg->new_tablespace;
			o_indices_move(o_table, BridgeIndexNumber, move_arg->old_tablespace,
						   move_arg->oxid, move_arg->csn);
			o_move_tree_meta(o_table->bridge_oids.datoid, o_table->bridge_oids.relnode,
							 move_arg->old_tablespace, move_arg->new_tablespace);
			table_moved = true;
		}
	}

	for (int ixnum = 0; ixnum < o_table->nindices; ixnum++)
	{
		OTableIndex *ix_table;

		ix_table = &o_table->indices[ixnum];
		if (ix_table->oids.spcoid != move_arg->old_tablespace)
			continue;
		ix_table->oids.spcoid = move_arg->new_tablespace;
		o_indices_move(o_table, ixnum + ctid_idx_off, move_arg->old_tablespace,
					   move_arg->oxid, move_arg->csn);
		o_move_tree_meta(ix_table->oids.datoid, ix_table->oids.relnode,
						 move_arg->old_tablespace, move_arg->new_tablespace);
		/* A secondary index can move while its table stays behind. */
		table_moved = true;
	}

	if (table_moved)
	{
		/*
		 * Persist the OTable carrying the new per-tree tablespaces before
		 * invalidating descriptors: a rebuild fetches each OIndex using the
		 * table's tablespace as part of the key, so it must already resolve
		 * to the destination tablespace.
		 */
		o_tables_update(o_table, move_arg->oxid, move_arg->csn);

		/*
		 * Drop cached descriptors of the moved trees so the next fetch
		 * rebuilds them (and their seq_buf tags / file paths) at the
		 * destination tablespace.  Invalidating the table descr recreates the
		 * whole table descriptor, including primary/toast/bridge and
		 * secondary indices.
		 */
		for (int ixnum = 0; ixnum < o_table->nindices; ixnum++)
		{
			o_invalidate_oids(o_table->indices[ixnum].oids);
			o_invalidate_descrs(o_table->indices[ixnum].oids.datoid,
								o_table->indices[ixnum].oids.reloid,
								o_table->indices[ixnum].oids.relnode);
		}
		o_invalidate_oids(o_table->oids);
		o_invalidate_descrs(o_table->oids.datoid, o_table->oids.reloid,
							o_table->oids.relnode);
	}
	o_tables_after_update(o_table, move_arg->oxid, move_arg->csn);
}

void
o_tables_move_all(OXid oxid, CommitSeqNo csn, Oid database_id, Oid old_tspcoid, Oid new_tspcoid)
{
	OTablesMoveAllArg arg;

	arg.oxid = oxid;
	arg.csn = csn;
	arg.datoid = database_id;
	arg.old_tablespace = old_tspcoid;
	arg.new_tablespace = new_tspcoid;

	add_database_copy_wal_record(database_id, old_tspcoid, new_tspcoid);
	o_tables_foreach(o_tables_move_all_callback,
					 &o_non_deleted_snapshot, &arg);
}

static void
o_tables_evict_callback(OTable *o_table, void *arg)
{
	OTablesEvictDBArg *args = (OTablesEvictDBArg *) arg;
	OTableDescr *descr;
	BTreeDescr *td;

	if (args->datoid != o_table->oids.datoid)
		return;

	descr = o_fetch_table_descr(o_table->oids);

	if (!descr)
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("relation oid %u does not exist", o_table->oids.reloid)));

	table_descr_inc_refcnt(descr);

	for (int treen = 0; treen < descr->nIndices; treen++)
	{
		td = &descr->indices[treen]->desc;
		write_tree_pages(td, -1, true);
		args->evicted = lappend_oid(args->evicted, td->oids.relnode);
	}
	if (descr->bridge)
	{
		td = &descr->bridge->desc;
		write_tree_pages(td, -1, true);
		args->evicted = lappend_oid(args->evicted, td->oids.relnode);
	}
	td = &descr->toast->desc;
	write_tree_pages(td, -1, true);
	args->evicted = lappend_oid(args->evicted, td->oids.relnode);

	table_descr_dec_refcnt(descr);
	o_invalidate_descrs(descr->oids.datoid, descr->oids.reloid, descr->oids.relnode);
}

void
o_tables_evict(Oid datoid, List **evicted)
{
	OTablesEvictDBArg arg;

	arg.datoid = datoid;
	arg.evicted = NIL;
	o_tables_foreach(o_tables_evict_callback, &o_non_deleted_snapshot, &arg);
	*evicted = arg.evicted;
}

void
o_tables_truncate_all_unlogged()
{
	OTablesDropAllArg arg = {0};

	/*
	 * Assign no oxid here.  The callback truncates through
	 * o_truncate_table(), which takes its own, and it never reads
	 * arg.oxid/arg.csn -- so an oxid taken here is consumed by nothing.
	 * Taking one anyway is actively harmful: this runs from the snapshot hook
	 * on the first snapshot after recovery, which on a promote is concurrent
	 * with the end-of-recovery checkpoint.  The checkpoint asks every backend
	 * to flush its undo locations, so the very act of committing this
	 * transaction files it in the checkpoint's xids file as in-flight, while
	 * checkpoint_xmin -- read before the commit advanced runXmin -- is
	 * published below it.  Since a cluster with no unlogged tables writes no
	 * WAL under that oxid, nothing in the WAL stream can ever resolve it:
	 * every later start resurrects it from the xids file, and the next
	 * promote announces it to the peer with a WAL_REC_ROLLBACK whose xmin
	 * sits below the peer's own globalXmin.
	 */
	o_tables_foreach(o_tables_truncate_unlogged_callback,
					 &o_non_deleted_snapshot, &arg);
}

bool
o_tables_add(OTable *table, OXid oxid, CommitSeqNo csn)
{
	OTableChunkKey key;
	bool		result;
	Pointer		data;
	int			len;
	BTreeDescr *sys_tree;

	key.oids = table->oids;
	key.chunknum = 0;
	key.version = 0;

	systrees_modify_start();
	o_tables_oids_indexes(NULL, table, oxid, csn, false);
	sys_tree = get_sys_tree(SYS_TREES_O_TABLES);
	data = serialize_o_table(table, &len);
	result = generic_toast_insert_optional_wal(&oTablesToastAPI,
											   (Pointer) &key, data, len, oxid,
											   csn, sys_tree, table->persistence != RELPERSISTENCE_TEMP);
	systrees_modify_end(table->persistence != RELPERSISTENCE_TEMP);
	pfree(data);

	return result;
}

/*
 * Same as o_tables_get, if version not NULL find o_tables with passed version.
 *
 * If deserialization fails due to truncated toast data (missing chunks from a
 * concurrent write), retries with exponential backoff up to
 * O_DESERIALIZE_MAX_RETRIES times before reporting an error.
 */
OTable *
o_tables_get_extended(ORelOids oids, OTableFetchContext ctx)
{
	OTableChunkKey key;
	int			retry;

	key.oids = oids;
	key.chunknum = 0;
	key.version = ctx.version;

	for (retry = 0;; retry++)
	{
		OTableChunkBoundKey boundKey;
		OTableChunkBoundKey *found_key = NULL;
		Pointer		result;
		Size		dataLength;
		OTable	   *oTable;

		boundKey.key = key;
		boundKey.oxid = InvalidOXid;
		found_key = &boundKey;
		result = generic_toast_get_any_with_key(&oTablesToastAPI,
												(Pointer) &key,
												&dataLength,
												ctx.snapshot,
												get_sys_tree(SYS_TREES_O_TABLES),
												(Pointer *) &found_key);

		if (result == NULL)
			return NULL;

		oTable = deserialize_o_table(result, dataLength);
		pfree(result);

		if (oTable != NULL)
		{
			oTable->version = found_key->key.version;
			pfree(found_key);
			return oTable;
		}

		/* Truncated data — concurrent chunk write in progress, retry */
		pfree(found_key);

		if (retry >= O_DESERIALIZE_MAX_RETRIES ||
			!COMMITSEQNO_IS_INPROGRESS(ctx.snapshot->csn))
			ereport(ERROR,
					(errcode(ERRCODE_INTERNAL_ERROR),
					 errmsg("failed to deserialize OTable (%u, %u, %u) after %d retries",
							oids.datoid, oids.reloid, oids.relnode,
							retry + 1)));

		pg_usleep(o_deserialize_retry_delay(retry));
	}
}

/*
 * Find OTable by its oids
 */
OTable *
o_tables_get(ORelOids oids)
{
	return o_tables_get_extended(oids, default_table_fetch_context);
}

/*
 * Find OTable by tree oids
 */
OTable *
o_tables_get_by_tree(ORelOids oids, OIndexType type)
{
	ORelOids	tableOids;
	bool		result;

	/* See if it's index oid first */
	result = o_indices_find_table_oids(oids, type,
									   &o_in_progress_snapshot,
									   &tableOids);
	if (!result)
		return NULL;

	return o_tables_get(tableOids);
}

/* Returns number of OrioleDB tables in the database */
int
o_tables_num(Oid datoid)
{
	OTablesNumArg num_arg;

	num_arg.datoid = datoid;
	num_arg.result = 0;
	o_tables_foreach_oids(o_tables_num_callback, &o_non_deleted_snapshot,
						  &num_arg);

	return num_arg.result;
}

void
o_table_free(OTable *table)
{
	int			i;

	Assert(table != NULL);

	for (i = 0; i < table->nindices; i++)
	{
		if (table->indices[i].index_mctx)
			MemoryContextDelete(table->indices[i].index_mctx);
	}
	if (table->tbl_mctx)
		MemoryContextDelete(table->tbl_mctx);
	pfree(table);
}

bool
o_tables_update_locked(OTable *table, OXid oxid, CommitSeqNo csn,
					   bool allow_missing_indices)
{
	OTableChunkKey key;
	OTable	   *old_table;
	bool		result;
	Pointer		data;
	int			len;
	BTreeDescr *sys_tree;

	key.oids = table->oids;
	key.chunknum = 0;
	key.version = table->version + 1;

	old_table = o_tables_get(table->oids);
	o_tables_oids_indexes(old_table, table, oxid, csn, allow_missing_indices);
	sys_tree = get_sys_tree(SYS_TREES_O_TABLES);
	data = serialize_o_table(table, &len);
	result = generic_toast_update_optional_wal(&oTablesToastAPI,
											   (Pointer) &key, data, len, oxid,
											   csn, sys_tree, table->persistence != RELPERSISTENCE_TEMP);

	pfree(data);
	o_table_free(old_table);

	return result;
}

bool
o_tables_update(OTable *table, OXid oxid, CommitSeqNo csn)
{
	bool		result;

	systrees_modify_start();
	result = o_tables_update_locked(table, oxid, csn, false);
	systrees_modify_end(table->persistence != RELPERSISTENCE_TEMP);

	return result;
}

void
o_tables_after_update(OTable *o_table, OXid oxid, CommitSeqNo csn)
{
	/*
	 * @NOTE o_indices_update(o_table, PrimaryIndexNumber, oxid, csn); moved
	 * out from here
	 */

	if (o_table->has_primary)
	{
		o_add_invalidate_undo_item(o_table->indices[PrimaryIndexNumber].oids,
								   O_INVALIDATE_OIDS_ON_ABORT);
		o_invalidate_oids(o_table->indices[PrimaryIndexNumber].oids);
	}
	o_add_invalidate_undo_item(o_table->oids,
							   O_INVALIDATE_OIDS_ON_ABORT);
	o_invalidate_oids(o_table->oids);
	if (ORelOidsIsValid(o_table->toast_oids))
	{
		o_add_invalidate_undo_item(o_table->toast_oids,
								   O_INVALIDATE_OIDS_ON_ABORT);
		o_invalidate_oids(o_table->toast_oids);
	}
}

/*
 * Does this backend hold a lock on the relation, of either flavour?  Only
 * looks at the local lock table, so it says nothing about other backends and
 * never waits.  (A lock taken with NO_LOG_LOCKMETHOD is recorded under
 * DEFAULT_LOCKMETHOD: LockAcquireExtended() rewrites the tag.)
 */
bool
o_tables_rel_is_locked_by_me(ORelOids *oids)
{
	LOCKTAG		locktag;

	o_tables_rel_fill_locktag(&locktag, oids, AccessShareLock, false);
	if (DoLocalLockExist(&locktag))
		return true;
	o_tables_rel_fill_locktag(&locktag, oids, AccessShareLock, true);
	return DoLocalLockExist(&locktag);
}

/*
 * Does some other backend hold a lock on the relation stronger than
 * AccessShareLock -- that is, is anybody but a plain reader in it?  Takes no
 * lock itself, only looks at who holds one.
 */
bool
o_tables_rel_has_nonread_lockers(ORelOids *oids)
{
	LOCKTAG		locktag;
	VirtualTransactionId *vxids;
	int			count;

	o_tables_rel_fill_locktag(&locktag, oids, AccessShareLock, false);
	vxids = GetLockConflicts(&locktag, ExclusiveLock, &count);
	if (!InHotStandby)
		pfree(vxids);
	return count > 0;
}

/*
 * LockAcquire() with dontWait, that also declines to raise an error when the
 * shared lock table has no room left: the caller gets LOCKACQUIRE_NOT_AVAIL
 * for that too and can retry.
 */
static LockAcquireResult
lock_acquire_no_wait_no_memory_error(const LOCKTAG *locktag, LOCKMODE lockmode)
{
	return LockAcquireExtended(locktag, lockmode,
							   false,	/* sessionLock */
							   true,	/* dontWait */
							   false,	/* reportMemoryError */
							   NULL /* locallockp */
#if PG_VERSION_NUM >= 180000
							   ,false	/* logLockFailure */
#endif
		);
}

bool
o_tables_rel_try_lock_extended(ORelOids *oids, int lockmode,
							   bool *nested, bool checkpoint)
{
	LOCKTAG		locktag;
	LockAcquireResult result;

	o_tables_rel_fill_locktag(&locktag, oids, lockmode, checkpoint);

	if (nested != NULL)
		*nested = DoLocalLockExist(&locktag);

	if (lockmode == AccessExclusiveLock &&
		locktag.locktag_lockmethodid == DEFAULT_LOCKMETHOD)
		locktag.locktag_lockmethodid = NO_LOG_LOCKMETHOD;
	result = lock_acquire_no_wait_no_memory_error(&locktag, lockmode);

	if (result != LOCKACQUIRE_NOT_AVAIL)
	{
		AcceptInvalidationMessages();
		return true;
	}
	return false;
}

void
o_tables_rel_lock_extended(ORelOids *oids, int lockmode, bool checkpoint)
{
	LOCKTAG		locktag;

	o_tables_rel_fill_locktag(&locktag, oids, lockmode, checkpoint);

	if (lockmode == AccessExclusiveLock && checkpoint)
		locktag.locktag_lockmethodid = NO_LOG_LOCKMETHOD;

	if (checkpoint && AmCheckpointerProcess())
	{
		/*
		 * The holder of this lock may be blocked in RegisterSyncRequest()
		 * waiting for us to drain the sync request queue -- an undo callback
		 * unlinking a relation file does exactly that.  Plain waiting would
		 * then deadlock, and invisibly: our wait is a lock wait, theirs is a
		 * latch wait, so the deadlock detector sees no cycle.  Keep draining
		 * between attempts, like acquire_chkp_lock_drain() does for the
		 * checkpoint-coordination LWLocks.
		 *
		 * Ask for no memory error either, so that a lock table with no room
		 * left is one more reason to come back in a moment rather than an
		 * ERROR.  The checkpointer cannot take one: it would be caught by the
		 * checkpointer's own sigsetjmp and turned into a retry of the same
		 * checkpoint number, which o_perform_checkpoint() explains it cannot
		 * survive.  And the room is transient -- it is other backends' locks
		 * that filled the table.
		 */
		while (lock_acquire_no_wait_no_memory_error(&locktag, lockmode) ==
			   LOCKACQUIRE_NOT_AVAIL)
		{
			AbsorbSyncRequests();
			pg_usleep(1000L);
			CHECK_FOR_INTERRUPTS();
		}
	}
	else
		LockAcquire(&locktag, lockmode, false, false);
	AcceptInvalidationMessages();
}

void
o_tables_rel_lock_extended_no_inval(ORelOids *oids, int lockmode,
									bool checkpoint)
{
	LOCKTAG		locktag;

	o_tables_rel_fill_locktag(&locktag, oids, lockmode, checkpoint);

	if (lockmode == AccessExclusiveLock && checkpoint)
		locktag.locktag_lockmethodid = NO_LOG_LOCKMETHOD;

	LockAcquire(&locktag, lockmode, false, false);
}

void
o_tables_rel_lock_exclusive_no_inval_no_log(ORelOids *oids)
{
	LOCKTAG		locktag;

	o_tables_rel_fill_locktag(&locktag, oids, AccessExclusiveLock, false);
	locktag.locktag_lockmethodid = NO_LOG_LOCKMETHOD;

	LockAcquire(&locktag, AccessExclusiveLock, false, false);
}

void
o_tables_rel_unlock_extended(ORelOids *oids, int lockmode, bool checkpoint)
{
	LOCKTAG		locktag;

	o_tables_rel_fill_locktag(&locktag, oids, lockmode, checkpoint);

	if (!LockRelease(&locktag, lockmode, false))
	{
		elog(ERROR, "Can not release %s table lock on datoid = %d, "

			 "relnode = %d",
			 lockmode == AccessShareLock ? "share" : "exclusive",
			 oids->datoid, oids->relnode);
	}
}

char *
o_get_type_name(Oid typid, int32 typmod)
{
	return format_type_extended(typid,
								typmod,
								FORMAT_TYPE_TYPEMOD_GIVEN |
								FORMAT_TYPE_ALLOW_INVALID);
}

static text *
describe_table(ORelOids oids)
{
	OTable	   *table;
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

	table = o_tables_get(oids);
	if (table == NULL)
		elog(ERROR, "unable to find orioledb table description.");

	max_column_str = strlen(column_str);
	max_type_str = strlen(type_str);
	max_collation_str = strlen(collation_str);
	for (i = 0; i < table->nfields; i++)
	{
		OTableField *field = &table->fields[i];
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
	appendStringInfo(&title, "Compress = %d, Primary compress = %d, TOAST compress = %d\n",
					 table->default_compress,
					 table->primary_compress,
					 table->toast_compress);
	appendStringInfo(&title, " %%%ds | %%%ds | %%%ds | Nullable | Dropped ",
					 max_column_str,
					 max_type_str,
					 max_collation_str);
	if (orioledb_table_description_compress)
		appendStringInfo(&title, "| Compression ");
	appendStringInfo(&title, "\n");
	initStringInfo(&format);
	appendStringInfo(&format, " %%%ds | %%%ds | %%%ds | %%8s | %%7s ",
					 max_column_str,
					 max_type_str,
					 max_collation_str);
	initStringInfo(&buf);
	appendStringInfo(&buf, title.data, column_str, type_str, collation_str);

	for (i = 0; i < table->nfields; i++)
	{
		OTableField *field = &table->fields[i];
		char	   *typename = o_get_type_name(field->typid, field->typmod);
		char	   *colname = get_collation_name(field->collation);

		appendStringInfo(&buf, format.data,
						 NameStr(field->name),
						 typename,
						 colname ? colname : "(null)",
						 field->notnull ? "false" : "true",
						 field->dropped ? "true" : "false");
		if (orioledb_table_description_compress)
		{
			const char *compression = "";

			if (CompressionMethodIsValid(field->compression))
				compression = GetCompressionMethodName(field->compression);
			appendStringInfo(&buf, "| %11s ", compression);
		}
		appendStringInfo(&buf, "\n");
	}

	return cstring_to_text(buf.data);
}

Datum
orioledb_table_description(PG_FUNCTION_ARGS)
{
	ORelOids	oids;
	Relation	rel;

	if (PG_NARGS() == 1)
	{
		Oid			relid = PG_GETARG_OID(0);

		rel = relation_open(relid, AccessShareLock);
		ORelOidsSetFromRel(oids, rel);
		relation_close(rel, AccessShareLock);
	}
	else if (PG_NARGS() == 3)
	{
		oids.datoid = PG_GETARG_OID(0);
		oids.reloid = PG_GETARG_OID(1);
		oids.relnode = PG_GETARG_OID(2);
		/* describe_table() looks up by reloid, so spcoid is not consulted. */
		oids.spcoid = InvalidOid;
	}
	else
	{
		PG_RETURN_NULL();
	}

	PG_RETURN_POINTER(describe_table(oids));
}

Datum
orioledb_table_oids(PG_FUNCTION_ARGS)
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

	o_tables_foreach_oids(o_table_oids_array_callback,
						  &o_non_deleted_snapshot, rsinfo);

	return (Datum) 0;
}

static void
o_tables_foreach_callback(ORelOids oids, void *arg)
{
	OTablesForeachArg *foreach_arg = (OTablesForeachArg *) arg;
	OTable	   *table;

	Assert(ORelOidsIsValid(oids));

	table = o_tables_get(oids);
	if (table != NULL)
	{
		foreach_arg->callback(table, foreach_arg->arg);
		o_table_free(table);
	}
}

static void
o_tables_drop_all_callback(ORelOids oids, void *arg)
{
	OTablesDropAllArg *drop_arg = (OTablesDropAllArg *) arg;

	if (drop_arg->datoid == oids.datoid)
	{
		OTable	   *table;

		table = o_tables_drop_by_oids(oids, drop_arg->oxid, drop_arg->csn);

		if (table)
		{
			OIndexKey  *trees;
			int			numTrees;

			trees = o_table_make_index_keys(table, &numTrees);
			add_undo_drop_relnode(oids, trees, numTrees);
			pfree(trees);
			o_table_free(table);
		}
	}
}

static void
o_tables_truncate_unlogged_callback(OTable *o_table, void *arg)
{
	if (o_table->persistence == RELPERSISTENCE_UNLOGGED)
	{
		o_truncate_table(o_table->oids, false);
		AcceptInvalidationMessages();
	}
}

static void
o_table_oids_array_callback(ORelOids oids, void *arg)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) arg;
	Datum		values[3];
	bool		nulls[3] = {false};

	values[0] = oids.datoid;
	values[1] = oids.reloid;
	values[2] = oids.relnode;
	tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
}

static void
o_tables_num_callback(ORelOids oids, void *arg)
{
	OTablesNumArg *num_arg = (OTablesNumArg *) arg;

	if (oids.datoid == num_arg->datoid)
		num_arg->result++;
}

/* No existing callers */
OTableField *
o_table_field_by_name(OTable *table, const char *name)
{
	int			i;

	if (name == NULL)
		return NULL;

	i = o_table_fieldnum(table, name);

	if (i < table->nfields)
		return &table->fields[i];
	else
		return NULL;
}

/*
 * Copy of TupleDescInitEntry() without SysCache usage.
 */
static void
o_table_tupdesc_init_entry(TupleDesc desc, AttrNumber att_num, char *name,
						   OTableField *field)
{
	Form_pg_attribute att;

	/*
	 * sanity checks
	 */
	Assert(PointerIsValid(desc));
	Assert(att_num >= 1);
	Assert(att_num <= desc->natts);
	Assert(field != NULL);

	/*
	 * initialize the attribute fields
	 */
	att = TupleDescAttr(desc, att_num - 1);

	att->attrelid = 0;			/* dummy value */

	/*
	 * Note: name can be NULL, because the planner doesn't always fill in
	 * valid resname values in targetlists, particularly for resjunk
	 * attributes. Also, do nothing if caller wants to re-use the old attname.
	 */
	if (name == NULL)
		MemSet(NameStr(att->attname), 0, NAMEDATALEN);
	else if (name != NameStr(att->attname))
		namestrcpy(&(att->attname), name);

#if PG_VERSION_NUM < 170000
	att->attstattarget = -1;
#endif
#if PG_VERSION_NUM < 180000
	att->attcacheoff = -1;
#endif
	att->atttypmod = field->typmod;

	att->attnum = att_num;
	att->attndims = field->ndims;

	att->attnotnull = field->notnull;
	att->atthasdef = field->hasdef;
	att->attgenerated = field->generated;
	att->atthasmissing = field->hasmissing;
	att->attidentity = '\0';
	att->attisdropped = field->dropped;
	att->attislocal = true;
	att->attinhcount = 0;

	/* attacl, attoptions and attfdwoptions are not present in tupledescs */
	att->atttypid = field->typid;
	att->attlen = field->typlen;
	att->attbyval = field->byval;
	att->attalign = field->align;
	att->attstorage = field->storage;
	att->attcompression = field->compression;
	att->attcollation = field->collation;

#if PG_VERSION_NUM >= 180000
	populate_compact_attribute(desc, att_num - 1);
#endif
}

static inline void
o_tables_rel_fill_locktag(LOCKTAG *tag, ORelOids *oids, int lockmode, bool checkpoint)
{
	Oid			datoid = checkpoint ? (oids->datoid | CHECKPOINT_LOCK_BIT) : oids->datoid;

	Assert(lockmode == AccessShareLock || lockmode == AccessExclusiveLock);
	Assert(ORelOidsIsValid(*oids) && !IS_SYS_TREE_OIDS(*oids));
	memset(tag, 0, sizeof(LOCKTAG));

	/*
	 * The checkpoint namespace protects a tree's shared state -- its shared
	 * root info, meta page, seq bufs and files -- and every one of those is
	 * keyed by (datoid, relnode, tablespace), never by reloid.  Key the lock
	 * the same way.  Keying it by reloid meant two ORelOids naming the same
	 * tree under different reloids took *different* locks and did not exclude
	 * each other at all, while cleanup_btree() -- which looks the tree up by
	 * relnode alone -- happily freed the meta page of the tree the
	 * checkpointer was finalizing.  That is the
	 * Assert(OInMemoryBlknoIsValid(shared->pages[curPageNum])) in
	 * seq_buf_finalize(), whose op ring showed the freeing backend and the
	 * finalizing checkpointer on one shared seq buf with the tree named
	 * (73256, 107092, 107108) by one and (73256, 107111, 107108) by the
	 * other.
	 *
	 * Nothing is lost by dropping reloid: two trees sharing a reloid but not
	 * a relnode share no shared state, and descriptors are identified by
	 * relnode as well.  Tablespace is still absent from the tag, which can
	 * only merge two locks that would not have conflicted -- conservative,
	 * not unsafe.
	 */
	SET_LOCKTAG_RELATION(*tag, datoid,
						 checkpoint ? oids->relnode : oids->reloid);
	if (checkpoint)
		tag->locktag_type = LOCKTAG_USERLOCK;
}

static void
serialize_o_table_index(OTableIndex *o_table_index, StringInfo str)
{
	appendBinaryStringInfo(str, (Pointer) o_table_index,
						   offsetof(OTableIndex, exprfields));
	appendBinaryStringInfo(str, (Pointer) o_table_index->exprfields,
						   o_table_index->nexprfields * sizeof(OTableField));
	o_serialize_node((Node *) o_table_index->predicate, str);

	/*
	 * Always serialize predicate_str (even when NULL) so the record layout is
	 * fixed: a reader on a different PG major skips the predicate node
	 * without being able to tell whether predicate_str follows, so it must
	 * always be there to keep the stream aligned.
	 */
	o_serialize_string(o_table_index->predicate_str, str);
	o_serialize_node((Node *) o_table_index->expressions, str);
	appendBinaryStringInfo(str, (Pointer) &o_table_index->oids.spcoid, sizeof(Oid));
	if (o_table_index->type == oIndexExclusion)
		appendBinaryStringInfo(str, (Pointer) o_table_index->exclops, sizeof(Oid) * o_table_index->nkeyfields);
	appendBinaryStringInfo(str, &o_table_index->immediate, sizeof(bool));
}

Pointer
serialize_o_table(OTable *o_table, int *size)
{
	StringInfoData str;
	int			i;

	Assert(o_table != NULL);
	if (o_table->data_version != ORIOLEDB_SYS_TREE_VERSION)
		elog(FATAL,
			 "ORIOLEDB_SYS_TREE_VERSION %u of OrioleDB cluster is not among supported for conversion from %u",
			 o_table->data_version, ORIOLEDB_SYS_TREE_VERSION);

	initStringInfo(&str);
	appendBinaryStringInfo(&str, (Pointer) o_table,
						   offsetof(OTable, indices));
	for (i = 0; i < o_table->nindices; i++)
	{
		serialize_o_table_index(&o_table->indices[i], &str);
	}
	appendBinaryStringInfo(&str, (Pointer) o_table->fields,
						   o_table->nfields * sizeof(OTableField));

	for (i = 0; i < o_table->nfields; i++)
	{
		Size		field_size;
		Pointer		buf,
					buf_start;

		field_size = datumEstimateSpace(o_table->missing[i].am_value,
										!o_table->missing[i].am_present,
										o_table->fields[i].byval,
										o_table->fields[i].typlen);
		appendBinaryStringInfo(&str, (Pointer) &o_table->missing[i].am_present,
							   sizeof(bool));
		buf = palloc(field_size);
		buf_start = buf;		/* copied because datumSerialize moves buf ptr */
		datumSerialize(o_table->missing[i].am_value,
					   !o_table->missing[i].am_present,
					   o_table->fields[i].byval,
					   o_table->fields[i].typlen,
					   &buf);
		appendBinaryStringInfo(&str, buf_start, field_size);
	}

	appendBinaryStringInfo(&str, (Pointer) &o_table->oids.spcoid, sizeof(Oid));

	*size = str.len;
	return str.data;
}

/*
 * Returns false if the data is truncated (missing toast chunks).
 */
static bool
deserialize_o_table_index(OTableIndex *o_table_index, Pointer *ptr,
						  Pointer data, Size length, uint16 data_version)
{
	int			len;
	MemoryContext mcxt,
				old_mcxt;

	len = offsetof(OTableIndex, exprfields);
	if ((*ptr - data) + len > length)
		return false;
	memcpy(o_table_index, *ptr, len);
	*ptr += len;

	o_table_index->index_mctx = NULL;
	mcxt = OGetIndexContext(o_table_index);
	old_mcxt = MemoryContextSwitchTo(mcxt);
	len = o_table_index->nexprfields * sizeof(OTableField);
	if ((*ptr - data) + len > length)
	{
		MemoryContextSwitchTo(old_mcxt);
		return false;
	}
	o_table_index->exprfields = (OTableField *) palloc0(len);
	memcpy(o_table_index->exprfields, *ptr, len);
	*ptr += len;

	if (!o_deserialize_node_safe(ptr, data, length,
								 (Node **) &o_table_index->predicate))
	{
		MemoryContextSwitchTo(old_mcxt);
		return false;
	}
	/* predicate_str is always present (see serialize_o_table_index) */
	if (!o_deserialize_string_safe(ptr, data, length,
								   &o_table_index->predicate_str))
	{
		MemoryContextSwitchTo(old_mcxt);
		return false;
	}
	if (!o_deserialize_node_safe(ptr, data, length,
								 (Node **) &o_table_index->expressions))
	{
		MemoryContextSwitchTo(old_mcxt);
		return false;
	}

	len = sizeof(Oid);
	if ((*ptr - data) + len > length)
	{
		MemoryContextSwitchTo(old_mcxt);
		return false;
	}
	memcpy(&o_table_index->oids.spcoid, *ptr, len);
	*ptr += len;

	if (o_table_index->type == oIndexExclusion)
	{
		len = sizeof(Oid) * o_table_index->nkeyfields;
		if ((*ptr - data) + len > length)
		{
			MemoryContextSwitchTo(old_mcxt);
			return false;
		}
		o_table_index->exclops = (Oid *) palloc0(len);
		memcpy(o_table_index->exclops, *ptr, len);
		*ptr += len;
	}

	len = sizeof(bool);
	if ((*ptr - data) + len > length)
	{
		MemoryContextSwitchTo(old_mcxt);
		return false;
	}
	memcpy(&o_table_index->immediate, *ptr, len);
	*ptr += len;

	MemoryContextSwitchTo(old_mcxt);
	return true;
}

/*
 * A truncation-tolerant version of datumRestore().  Returns false if there
 * isn't enough data remaining in the buffer to read the full datum, so the
 * caller can bail out gracefully instead of crashing.
 */
static bool
datumRestoreSafe(char **start_address, bool *isnull, Datum *result,
				 Pointer data, Size length)
{
	int			header;
	void	   *d;
	char	   *ptr = *start_address;

	/* Need at least sizeof(int) for the header word. */
	if ((ptr - data) + (int) sizeof(int) > length)
		return false;

	memcpy(&header, ptr, sizeof(int));
	ptr += sizeof(int);

	/* NULL datum. */
	if (header == -2)
	{
		*isnull = true;
		*result = (Datum) 0;
		*start_address = ptr;
		return true;
	}

	*isnull = false;

	/* Pass-by-value datum. */
	if (header == -1)
	{
		Datum		val;

		if ((ptr - data) + (int) sizeof(Datum) > length)
			return false;

		memcpy(&val, ptr, sizeof(Datum));
		ptr += sizeof(Datum);
		*result = val;
		*start_address = ptr;
		return true;
	}

	/* Pass-by-reference: header is the byte count. */
	Assert(header > 0);
	if ((ptr - data) + header > length)
		return false;

	d = palloc(header);
	memcpy(d, ptr, header);
	ptr += header;
	*result = PointerGetDatum(d);
	*start_address = ptr;
	return true;
}

/*
 * Deserialize OTable from toast data.  Returns NULL if the data is truncated
 * (e.g. due to missing toast chunks from a concurrent write race condition).
 */
OTable *
deserialize_o_table(Pointer data, Size length)
{
	Pointer		ptr = data;
	OTable	   *o_table;
	int			len;
	int			i;
	MemoryContext oldcxt;
	MemoryContext tbl_cxt;

	o_table = (OTable *) palloc0(sizeof(OTable));
	len = offsetof(OTable, indices);
	if ((ptr - data) + len > length)
	{
		pfree(o_table);
		return NULL;
	}
	memcpy(o_table, ptr, len);
	ptr += len;

	tbl_cxt = OGetTableContext(o_table);
	oldcxt = MemoryContextSwitchTo(tbl_cxt);

	len = o_table->nindices * sizeof(OTableIndex);
	o_table->indices = (OTableIndex *) palloc0(len);
	o_node_deserialize_format_changed = false;
	for (i = 0; i < o_table->nindices; i++)
	{
		if (!deserialize_o_table_index(&o_table->indices[i], &ptr,
									   data, length, o_table->data_version))
		{
			MemoryContextSwitchTo(oldcxt);
			o_table_free(o_table);
			return NULL;
		}
	}

	/*
	 * If any index expression/predicate was written by a different PG major
	 * version it was skipped above (its nodeToString format is unreadable
	 * here); flag the table so the expressions get re-derived from the
	 * catalog and rewritten before use.
	 */
	o_table->refresh_exprs = o_node_deserialize_format_changed;
	if ((ptr - data) > length)
	{
		MemoryContextSwitchTo(oldcxt);
		o_table_free(o_table);
		return NULL;
	}

	len = o_table->nfields * sizeof(OTableField);
	if ((ptr - data) + len > length)
	{
		MemoryContextSwitchTo(oldcxt);
		o_table_free(o_table);
		return NULL;
	}
	o_table->fields = (OTableField *) palloc(len);
	memcpy(o_table->fields, ptr, len);
	ptr += len;

	o_table->missing = (AttrMissing *)
		palloc(o_table->nfields * sizeof(AttrMissing));

	for (i = 0; i < o_table->nfields; i++)
	{
		AttrMissing *miss = &o_table->missing[i];
		bool		isnull;

		if ((ptr - data) + (int) sizeof(bool) > length)
		{
			MemoryContextSwitchTo(oldcxt);
			o_table_free(o_table);
			return NULL;
		}
		memcpy(&miss->am_present, ptr, sizeof(bool));
		ptr += sizeof(bool);
		if (!datumRestoreSafe(&ptr, &isnull, &miss->am_value, data, length))
		{
			MemoryContextSwitchTo(oldcxt);
			o_table_free(o_table);
			return NULL;
		}
	}
	MemoryContextSwitchTo(oldcxt);

	len = sizeof(Oid);
	if ((ptr - data) + len > length)
	{
		o_table_free(o_table);
		return NULL;
	}
	memcpy(&o_table->oids.spcoid, ptr, len);
	ptr += len;

	if (ptr - data != length)
	{
		o_table_free(o_table);
		return NULL;
	}
	return o_table;
}

static void
o_tables_drop_columns_with_type_callback(OTable *o_table, void *arg)
{
	int			i;
	bool		updated = false;
	OTablesDropAllWithTypeArg *drop_arg = (OTablesDropAllWithTypeArg *) arg;

	if (drop_arg->datoid != o_table->oids.datoid)
		return;

	/* Ignore search for rows of own class in table and base types */
	if (drop_arg->type_data->typtype == TYPTYPE_BASE ||
		(drop_arg->type_data->typtype == TYPTYPE_COMPOSITE &&
		 drop_arg->type_data->typrelid == o_table->oids.reloid))
		return;

	/* Drop columns containing type */
	for (i = 0; i < o_table->nfields; i++)
	{
		OTableField *o_field = &o_table->fields[i];

		if (drop_arg->type_oid == o_field->typid && !o_field->dropped)
		{
			o_field->dropped = true;
			updated = true;
		}
	}

	if (updated)
	{
		o_tables_table_meta_lock(o_table);
		o_tables_update(o_table, drop_arg->oxid, drop_arg->csn);
		o_tables_table_meta_unlock(o_table, InvalidOid);
	}
}

/*
 * Drops all columns of a specific type
 */
void
o_tables_drop_columns_by_type(OXid oxid, CommitSeqNo csn, Oid datoid,
							  Oid type_oid)
{
	OTablesDropAllWithTypeArg arg;
	HeapTuple	tuple;

	tuple = SearchSysCache1(TYPEOID, ObjectIdGetDatum(type_oid));
	Assert(HeapTupleIsValid(tuple));

	ASAN_UNPOISON_MEMORY_REGION(&arg, sizeof(arg));

	arg.oxid = oxid;
	arg.csn = csn;
	arg.datoid = datoid;
	arg.type_oid = type_oid;
	arg.type_data = (Form_pg_type) GETSTRUCT(tuple);

	o_tables_foreach(o_tables_drop_columns_with_type_callback,
					 &o_in_progress_snapshot, &arg);

	ReleaseSysCache(tuple);
}

/*
 * Build the RelFileLocator of a bridge relnode's standard-path marker file.
 *
 * The marker lives in the bridge's own tablespace, resolving an unset (0)
 * tablespace to DEFAULTTABLESPACE_OID -- the same rule
 * o_get_prefixes_for_tablespace() uses -- so that the create side and the drop
 * side (which runs the marker unlink from btree_relnode_undo_callback, possibly
 * during recovery) agree on the path using only values carried in the undo item
 * (datoid, tablespace, relnode).  No dependence on MyDatabaseId /
 * MyDatabaseTableSpace, which are unset while applying undo in recovery.
 */
static RelFileLocator
o_bridge_marker_locator(Oid datoid, Oid tablespace, Oid relnode)
{
	RelFileLocator locator;

	locator.spcOid = OidIsValid(tablespace) ? tablespace : DEFAULTTABLESPACE_OID;
	locator.dbOid = (locator.spcOid == GLOBALTABLESPACE_OID) ? InvalidOid : datoid;
	locator.relNumber = relnode;

	return locator;
}

/*
 * Assign a fresh relnode for a bridge index and reserve it against PG's
 * GetNewRelFileNumber() uniqueness probe.
 *
 * The bridge index is the only OrioleDB tree that self-assigns its
 * relfilenumber via GetNewRelFileNumber() and, unlike every other tree, has no
 * pg_class row.  GetNewRelFileNumber() guarantees uniqueness solely by probing
 * for an existing main-fork file at the standard path (access(relpath(...),
 * F_OK)); OrioleDB keeps the bridge in orioledb_data/, so that probe is blind to
 * it.  Since the relnode comes from the wrapping OID counter and the counter can
 * regress on crash recovery, PG can then hand the same relnode out again to
 * another relation in the same tablespace -- two relations end up sharing a
 * (tablespace, relnode) and the tree-identity layer (descr / SharedRootInfo /
 * seq_bufs / files) corrupts (observed as the SEQBUF_BADPAGE nextChkp
 * double-finalize).
 *
 * Regular OrioleDB tables avoid this because orioledb_relation_set_new_filenode
 * creates the standard-path storage (RelationCreateStorage), which the probe
 * detects.  Mirror that for the bridge: create the main-fork file so the probe
 * sees the relnode and never reuses it.  register_delete = true unlinks it if
 * the creating transaction aborts.  o_bridge_drop_relnode_marker() removes it
 * when the bridge is durably dropped.
 */
Oid
o_bridge_new_relnode(Oid tablespace, char relpersistence)
{
	RelFileLocator locator;
	SMgrRelation srel;
	Oid			spcOid;
	Oid			relnode;

	spcOid = OidIsValid(tablespace) ? tablespace : DEFAULTTABLESPACE_OID;
	relnode = GetNewRelFileNumber(spcOid, NULL, relpersistence);

	locator = o_bridge_marker_locator(MyDatabaseId, tablespace, relnode);
	srel = RelationCreateStorage(locator, relpersistence, true);
	smgrclose(srel);

	return relnode;
}

/*
 * Drop the standard-path marker file that o_bridge_new_relnode() created, once
 * the bridge is durably dropped, so PG can reuse the relnode.  Called from
 * btree_relnode_undo_callback(); the locator is rebuilt purely from the undo
 * item's (datoid, tablespace, relnode), so it is correct while applying undo in
 * recovery too.
 */
void
o_bridge_drop_relnode_marker(Oid datoid, Oid tablespace, Oid relnode)
{
	RelFileLocator locator = o_bridge_marker_locator(datoid, tablespace, relnode);
	SMgrRelation srel;

	srel = smgropen(locator, O_INVALID_PROCNUMBER);
	smgrdounlinkall(&srel, 1, false);
	smgrclose(srel);
}

void
o_table_fill_oids(OTable *oTable, Relation rel, const RelFileNode *newrnode, bool drop_pkey)
{
	Relation	toastRel,
				indexRel;
	int			i;

	oTable->oids.datoid = MyDatabaseId;
	oTable->oids.reloid = rel->rd_id;
	oTable->oids.relnode = RelFileNodeGetNode(newrnode);
	oTable->oids.spcoid = OidIsValid(rel->rd_rel->reltablespace) ?
		rel->rd_rel->reltablespace : MyDatabaseTableSpace;

	if (rel->rd_rel->reltoastrelid)
	{
		toastRel = table_open(rel->rd_rel->reltoastrelid, AccessShareLock);
		ORelOidsSetFromRel(oTable->toast_oids, toastRel);
		table_close(toastRel, AccessShareLock);
	}
	else
	{
		/* Parent partition can't have toast_oids */
		ORelOidsSetInvalid(oTable->toast_oids);
	}
	if (oTable->index_bridging)
	{
		oTable->bridge_oids.datoid = MyDatabaseId;
		/* A bridge index lives in its table's tablespace. */
		oTable->bridge_oids.spcoid = oTable->oids.spcoid;

		/*
		 * Under pg_upgrade fresh relfilenumber allocation is forbidden and
		 * the real bridge is carried over with the data; this OTable is
		 * discarded after the schema restore, so leave it invalid.
		 */
		oTable->bridge_oids.relnode = IsBinaryUpgrade ? InvalidOid :
			o_bridge_new_relnode(oTable->bridge_oids.spcoid,
								 rel->rd_rel->relpersistence);
		oTable->bridge_oids.reloid = oTable->bridge_oids.relnode;
	}

	for (i = 0; i < oTable->nindices; i++)
	{
		/*
		 * There is a memmove in drop_primary_index, and also when dropping
		 * pkey for partition tables it calls this function after removing
		 * index from system catalogs
		 */
		if (!drop_pkey || oTable->indices[i].type != oIndexPrimary)
		{
			indexRel = relation_open(oTable->indices[i].oids.reloid, AccessShareLock);
			ORelOidsSetFromRel(oTable->indices[i].oids, indexRel);
			relation_close(indexRel, AccessShareLock);
		}
	}
}

static int	recovery_num_o_tables_meta_locks = 0;

void
o_tables_meta_lock(void)
{
	if (!is_recovery_process())
	{
		Assert(!LWLockHeldByMe(&checkpoint_state->oTablesMetaLock));
		LWLockAcquire(&checkpoint_state->oTablesMetaLock, LW_SHARED);

		/* Make sure we've acquired oxid */
		(void) get_current_oxid();
		add_o_tables_meta_lock_wal_record();
	}
	else
	{
		if (recovery_num_o_tables_meta_locks++ == 0)
			LWLockAcquire(&checkpoint_state->oTablesMetaLock, LW_SHARED);
	}
}

void
o_tables_meta_lock_no_wal(void)
{
	if (!is_recovery_process())
	{
		LWLockAcquire(&checkpoint_state->oTablesMetaLock, LW_SHARED);
	}
	else
	{
		if (recovery_num_o_tables_meta_locks++ == 0)
			LWLockAcquire(&checkpoint_state->oTablesMetaLock, LW_SHARED);
	}
}

/*
 * Release oTablesMetaLock and WAL-log the information required to replay
 * DDL changes.
 */
void
o_tables_meta_unlock(ORelOids oids, Oid oldRelnode)
{
	if (!is_recovery_process())
	{
		/*
		 * Test hook: park here holding oTablesMetaLock, after the
		 * WAL_REC_O_TABLES_META_LOCK (+ the sys-tree modify) container has
		 * already been flushed by systrees_modify_end but before
		 * WAL_REC_O_TABLES_META_UNLOCK is written.  A concurrent DROP
		 * DATABASE issued while we are parked then lands its dbase_redo WAL
		 * record between META_LOCK and META_UNLOCK -- the interleaving that
		 * makes the standby recovery leader replay dbase_redo while holding
		 * the meta lock.
		 */
		STOPEVENT(STOPEVENT_BEFORE_O_TABLES_META_UNLOCK, NULL);

		add_o_tables_meta_unlock_wal_record(oids, oldRelnode);
		(void) flush_local_wal(false, false);

		LWLockRelease(&checkpoint_state->oTablesMetaLock);
	}
	else
	{
		if (--recovery_num_o_tables_meta_locks == 0)
			LWLockRelease(&checkpoint_state->oTablesMetaLock);
	}
}

void
o_tables_meta_unlock_no_wal(void)
{
	if (!is_recovery_process())
	{
		LWLockRelease(&checkpoint_state->oTablesMetaLock);
	}
	else
	{
		if (--recovery_num_o_tables_meta_locks == 0)
			LWLockRelease(&checkpoint_state->oTablesMetaLock);
	}
}

typedef struct
{
	OXid		oxid;
	CommitSeqNo csn;
	Oid			src_datoid;
	Oid			dst_datoid;
} OTablesCopyAllArg;

typedef struct
{
	Oid			src_datoid;
	List	   *tablespace;
} OTablesCopyDatabaseFilesArg;

static void
o_tables_copy_database_files_collect_tablespace(ORelOids oids, void *arg)
{
	OTablesCopyDatabaseFilesArg *copy_arg = (OTablesCopyDatabaseFilesArg *) arg;
	OTable	   *o_table;
	Oid			tablespace;
	int			i;

	if (oids.datoid != copy_arg->src_datoid)
		return;

	o_table = o_tables_get(oids);
	if (o_table == NULL)
		return;

	tablespace = OidIsValid(o_table->oids.spcoid) ? o_table->oids.spcoid : DEFAULTTABLESPACE_OID;
	if (!list_member_oid(copy_arg->tablespace, tablespace))
		copy_arg->tablespace = lappend_oid(copy_arg->tablespace, tablespace);

	for (i = 0; i < o_table->nindices; i++)
	{
		tablespace = OidIsValid(o_table->indices[i].oids.spcoid) ? o_table->indices[i].oids.spcoid : DEFAULTTABLESPACE_OID;
		if (!list_member_oid(copy_arg->tablespace, tablespace))
			copy_arg->tablespace = lappend_oid(copy_arg->tablespace, tablespace);
	}

	o_table_free(o_table);
}

static void
o_tables_copy_database_tablespace_files(Oid src_datoid, Oid dst_datoid, Oid tablespace)
{
	char	   *src_path = NULL;
	char	   *dst_path = NULL;
	char	   *dst_prefix = NULL;
	struct stat st;

	o_get_prefixes_for_tablespace(src_datoid, tablespace, NULL, &src_path);
	o_get_prefixes_for_tablespace(dst_datoid, tablespace, &dst_prefix, &dst_path);

	if (stat(src_path, &st) < 0 || !S_ISDIR(st.st_mode) || directory_is_empty(src_path))
	{
		pfree(src_path);
		pfree(dst_path);
		return;
	}

	if (stat(dst_path, &st) == 0)
	{
		if (!rmtree(dst_path, true))
			elog(ERROR, "could not remove directory \"%s\": %m",
				 dst_path);
	}

	o_verify_dir_exists_or_create(dst_prefix, NULL, NULL);
	copydir(src_path, dst_path, false);

	pfree(src_path);
	pfree(dst_path);
}

typedef struct
{
	Oid			src_datoid;
	Oid			dst_datoid;
} OTablesCopyDatabaseChkpNumArg;

static void
o_tables_copy_database_chkp_num_callback(ORelOids oids, void *arg)
{
	OTablesCopyDatabaseChkpNumArg *chkp_arg = (OTablesCopyDatabaseChkpNumArg *) arg;
	OTable	   *o_table;
	OIndexKey  *trees;
	int			numTrees;
	int			i;

	if (oids.datoid != chkp_arg->src_datoid)
		return;

	o_table = o_tables_get(oids);
	if (o_table == NULL)
		return;

	trees = o_table_make_index_keys(o_table, &numTrees);
	for (i = 0; i < numTrees; i++)
	{
		bool		found;
		uint32		chkp_num;

		chkp_num = o_get_latest_chkp_num(chkp_arg->src_datoid,
										 trees[i].oids.relnode,
										 trees[i].oids.spcoid,
										 checkpoint_state->lastCheckpointNumber,
										 &found);
		if (found)
		{
			o_update_latest_chkp_num(chkp_arg->dst_datoid,
									 trees[i].oids.relnode,
									 trees[i].oids.spcoid,
									 chkp_num);
		}
	}

	pfree(trees);
	o_table_free(o_table);
}

void
o_tables_copy_database_files(Oid src_datoid, Oid dst_datoid)
{
	OTablesCopyDatabaseFilesArg arg;
	OTablesCopyDatabaseChkpNumArg chkp_arg;
	ListCell   *lc;

	arg.src_datoid = src_datoid;
	arg.tablespace = NIL;

	o_tables_foreach_oids(o_tables_copy_database_files_collect_tablespace,
						  &o_non_deleted_snapshot, &arg);

	foreach(lc, arg.tablespace)
		o_tables_copy_database_tablespace_files(src_datoid, dst_datoid, lfirst_oid(lc));

	list_free(arg.tablespace);

	chkp_arg.src_datoid = src_datoid;
	chkp_arg.dst_datoid = dst_datoid;
	o_tables_foreach_oids(o_tables_copy_database_chkp_num_callback,
						  &o_non_deleted_snapshot, &chkp_arg);
}

void
o_tables_cleanup_database_files(Oid src_datoid, Oid dst_datoid)
{
	OTablesCopyDatabaseFilesArg arg;
	ListCell   *lc;

	arg.src_datoid = src_datoid;
	arg.tablespace = NIL;

	o_tables_foreach_oids(o_tables_copy_database_files_collect_tablespace,
						  &o_non_deleted_snapshot, &arg);

	foreach(lc, arg.tablespace)
	{
		Oid			tablespaces = lfirst_oid(lc);
		char	   *dst_path = NULL;

		o_get_prefixes_for_tablespace(dst_datoid, tablespaces, NULL, &dst_path);
		(void) rmtree(dst_path, true);
		pfree(dst_path);
	}

	list_free(arg.tablespace);
}

static void
o_tables_copy_all_callback(ORelOids oids, void *arg)
{
	OTable	   *o_table;
	OTablesCopyAllArg *copy_arg = (OTablesCopyAllArg *) arg;

	if (copy_arg->src_datoid != oids.datoid)
		return;

	o_table = o_tables_get(oids);
	if (o_table)
	{
		OIndexKey  *trees;
		int			numTrees;
		int			i;
		bool		is_temp;

		o_table->oids.datoid = copy_arg->dst_datoid;
		for (i = 0; i < o_table->nindices; i++)
		{
			o_table->indices[i].oids.datoid = copy_arg->dst_datoid;
		}
		if (ORelOidsIsValid(o_table->bridge_oids))
			o_table->bridge_oids.datoid = copy_arg->dst_datoid;
		if (ORelOidsIsValid(o_table->toast_oids))
			o_table->toast_oids.datoid = copy_arg->dst_datoid;

		trees = o_table_make_index_keys(o_table, &numTrees);

		is_temp = o_table->persistence == RELPERSISTENCE_TEMP;
		add_undo_create_relnode(o_table->oids, trees, numTrees, !is_temp);
		o_tables_add(o_table, copy_arg->oxid, copy_arg->csn);

		pfree(trees);
		o_table_free(o_table);
	}
}

void
o_tables_copy_all(OXid oxid, CommitSeqNo csn, Oid src_datoid, Oid dst_datoid)
{
	OTablesCopyAllArg arg;

	arg.oxid = oxid;
	arg.csn = csn;
	arg.src_datoid = src_datoid;
	arg.dst_datoid = dst_datoid;

	o_tables_foreach_oids(o_tables_copy_all_callback,
						  &o_non_deleted_snapshot, &arg);
}
