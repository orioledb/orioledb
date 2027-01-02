/*-------------------------------------------------------------------------
 *
 * handler.c
 *		Implementation of btree index access method handler and
 *		generic bridged index access method handler
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/indexam/handler.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "orioledb.h"

#include "btree/insert.h"
#include "btree/iterator.h"
#include "btree/modify.h"
#include "catalog/cic_spool.h"
#include "catalog/indices.h"
#include "catalog/o_indices.h"
#include "catalog/o_tables.h"
#include "indexam/handler.h"

#include "utils/inval.h"
#include "tableam/index_scan.h"
#include "tableam/operations.h"
#include "tableam/tree.h"
#include "tuple/slot.h"
#include "utils/compress.h"
#include "utils/planner.h"
#include "utils/relcache.h"
#include "utils/stopevent.h"

#include "access/amapi.h"
#include "catalog/index.h"
#include "access/multixact.h"
#include "access/relation.h"
#include "commands/progress.h"
#include "commands/vacuum.h"
#include "miscadmin.h"
#include "nodes/pathnodes.h"
#include "optimizer/optimizer.h"
#include "parser/parsetree.h"
#include "utils/fmgroids.h"
#include "utils/index_selfuncs.h"
#include "utils/selfuncs.h"
#include "utils/syscache.h"
#include "utils/lsyscache.h"
#include "nodes/pg_list.h"

#include <math.h>

#define DEFAULT_PAGE_CPU_MULTIPLIER 50.0

static IndexBuildResult *orioledb_ambuild(Relation heap, Relation index, IndexInfo *indexInfo);
static void orioledb_amreuse(Relation index);
static void orioledb_ambuildempty(Relation index);
static bool orioledb_aminsert(Relation rel, Datum *values, bool *isnull,
							  Datum tupleid, Relation heapRel,
							  IndexUniqueCheck checkUnique,
							  bool indexUnchanged,
							  IndexInfo *indexInfo);
static void orioledb_aminsertmulti(Relation rel,
								   TupleTableSlot **slots, int nslots,
								   Datum *tupleidsDatum,
								   Relation heapRel,
								   IndexUniqueCheck checkUnique,
								   IndexInfo *indexInfo,
								   EState *estate);
static bool orioledb_amupdate(Relation rel, bool new_valid, bool old_valid,
							  Datum *values, bool *isnull, Datum tupleid,
							  Datum *valuesOld, bool *isnullOld,
							  Datum oldTupleid,
							  Relation heapRel,
							  IndexUniqueCheck checkUnique,
							  bool indexUnchanged,
							  IndexInfo *indexInfo);
static bool orioledb_amdelete(Relation rel,
							  Datum *values, bool *isnull,
							  Datum tupleid,
							  Relation heapRel,
							  IndexInfo *indexInfo);
static IndexBulkDeleteResult *orioledb_ambulkdelete(IndexVacuumInfo *info,
													IndexBulkDeleteResult *stats,
													IndexBulkDeleteCallback callback,
													void *callback_state);
static IndexBulkDeleteResult *orioledb_amvacuumcleanup(IndexVacuumInfo *info, IndexBulkDeleteResult *stats);
static bool orioledb_amcanreturn(Relation index, int attno);
static void orioledb_amcostestimate(PlannerInfo *root, IndexPath *path, double loop_count,
									Cost *indexStartupCost, Cost *indexTotalCost,
									Selectivity *indexSelectivity, double *indexCorrelation,
									double *indexPages);
static bytea *orioledb_amoptions(Datum reloptions, bool validate);
static bool orioledb_amproperty(Oid index_oid, int attno, IndexAMProperty prop,
								const char *propname, bool *res, bool *isnull);
static char *orioledb_ambuildphasename(int64 phasenum);
static bool orioledb_amvalidate(Oid opclassoid);
static void orioledb_amadjustmembers(Oid opfamilyoid, Oid opclassoid,
									 List *operators, List *functions);
static IndexScanDesc orioledb_ambeginscan(Relation rel, int nkeys, int norderbys);
static void orioledb_amrescan(IndexScanDesc scan, ScanKey scankey,
							  int nscankeys, ScanKey orderbys, int norderbys);
static bool orioledb_amgettuple(IndexScanDesc scan, ScanDirection dir);
static int64 orioledb_amgetbitmap(IndexScanDesc scan, TIDBitmap *tbm);
static void orioledb_amendscan(IndexScanDesc scan);
#if PG_VERSION_NUM >= 180000
static Size orioledb_amestimateparallelscan(Relation indexRelation, int nkeys,
											int norderbys);
#elif PG_VERSION_NUM >= 170000
static Size orioledb_amestimateparallelscan(int nkeys, int norderbys);
#else
static Size orioledb_amestimateparallelscan(void);
#endif
static void orioledb_aminitparallelscan(void *target);
static void orioledb_amparallelrescan(IndexScanDesc scan);
static BlockNumber orioledb_amnblocks(Relation indexRelation, ForkNumber forkNum);

static IndexBuildResult *bridged_ambuild(Relation heap, Relation index, IndexInfo *indexInfo);
static bool bridged_aminsert(Relation rel, Datum *values, bool *isnull,
							 Datum tupleid, Relation heapRel,
							 IndexUniqueCheck checkUnique,
							 bool indexUnchanged,
							 IndexInfo *indexInfo);
static IndexScanDesc bridged_ambeginscan(Relation rel, int nkeys, int norderbys);

typedef struct BridgedIndexAmRoutine
{
	IndexAmRoutine *original_routine;
	IndexAmRoutine routine;
	Oid			amhandler;
} BridgedIndexAmRoutine;

static List *bridged_ams = NIL;

static IndexAmRoutine *
orioledb_btree_handler(void)
{
	IndexAmRoutine *amroutine = makeNode(IndexAmRoutine);

	orioledb_check_shmem();

	amroutine->amstrategies = BTMaxStrategyNumber;
	amroutine->amsupport = BTNProcs;
	amroutine->amoptsprocnum = BTOPTIONS_PROC;
	amroutine->amcanorder = true;
	amroutine->amcanorderbyop = false;
	amroutine->amcanbackward = false;
	amroutine->amcanunique = true;
	amroutine->amcanmulticol = true;
	amroutine->amoptionalkey = true;
	amroutine->amsearcharray = true;
	amroutine->amsearchnulls = true;
	amroutine->amstorage = false;
	amroutine->amclusterable = true;
	amroutine->ampredlocks = true;
	amroutine->amcanparallel = true;
	amroutine->amcaninclude = true;
	amroutine->amusemaintenanceworkmem = false;
	amroutine->amsummarizing = false;
	amroutine->ammvccaware = true;
	amroutine->amparallelvacuumoptions =
		VACUUM_OPTION_PARALLEL_BULKDEL | VACUUM_OPTION_PARALLEL_COND_CLEANUP;
	amroutine->amkeytype = InvalidOid;

	amroutine->ambuild = orioledb_ambuild;
	amroutine->amreuse = orioledb_amreuse;
	amroutine->ambuildempty = orioledb_ambuildempty;
	amroutine->aminsert = NULL;
	amroutine->aminsertextended = orioledb_aminsert;
	amroutine->aminsertmulti = orioledb_aminsertmulti;
	amroutine->amupdate = orioledb_amupdate;
	amroutine->amdelete = orioledb_amdelete;
	amroutine->ambulkdelete = orioledb_ambulkdelete;
	amroutine->amvacuumcleanup = orioledb_amvacuumcleanup;
	amroutine->amcanreturn = orioledb_amcanreturn;
	amroutine->amcostestimate = orioledb_amcostestimate;
#if PG_VERSION_NUM >= 180000
	amroutine->amgettreeheight = NULL;
#endif
	amroutine->amoptions = orioledb_amoptions;
	amroutine->amproperty = orioledb_amproperty;
	amroutine->ambuildphasename = orioledb_ambuildphasename;
	amroutine->amvalidate = orioledb_amvalidate;
	amroutine->amadjustmembers = orioledb_amadjustmembers;
	amroutine->ambeginscan = orioledb_ambeginscan;
	amroutine->amrescan = orioledb_amrescan;
	amroutine->amgettuple = orioledb_amgettuple;
	amroutine->amgetbitmap = orioledb_amgetbitmap;
	amroutine->amendscan = orioledb_amendscan;
	amroutine->ammarkpos = NULL;
	amroutine->amrestrpos = NULL;
	amroutine->amestimateparallelscan = orioledb_amestimateparallelscan;
	amroutine->aminitparallelscan = orioledb_aminitparallelscan;
	amroutine->amparallelrescan = orioledb_amparallelrescan;
	amroutine->amnblocks = orioledb_amnblocks;

	return amroutine;
}

IndexAmRoutine *
orioledb_indexam_routine_hook(Oid tamoid, Oid amhandler)
{
	static Oid	orioledb_tam_oid = InvalidOid;

	if (tamoid == HEAP_TABLE_AM_OID)
		return NULL;

	if (!OidIsValid(orioledb_tam_oid))
		orioledb_tam_oid = GetSysCacheOid1(AMNAME, Anum_pg_am_oid,
										   CStringGetDatum("orioledb"));

	if (tamoid == orioledb_tam_oid)
	{
		if (amhandler == F_BTHANDLER)
		{
			return orioledb_btree_handler();
		}
		else
		{
			IndexAmRoutine *amroutine = NULL;
			ListCell   *lc;

			foreach(lc, bridged_ams)
			{
				BridgedIndexAmRoutine *bridged = lfirst(lc);

				if (bridged->amhandler == amhandler)
				{
					amroutine = palloc0(sizeof(IndexAmRoutine));
					memcpy(amroutine, &bridged->routine, sizeof(IndexAmRoutine));
					break;
				}
			}

			if (amroutine == NULL)
			{
				BridgedIndexAmRoutine *bridged;
				MemoryContext old_mcxt;
				Datum		datum;

				old_mcxt = MemoryContextSwitchTo(TopMemoryContext);
				bridged = palloc0(sizeof(BridgedIndexAmRoutine));
				datum = OidFunctionCall0(amhandler);
				bridged_ams = lappend(bridged_ams, bridged);
				bridged->amhandler = amhandler;
				bridged->original_routine = (IndexAmRoutine *) DatumGetPointer(datum);
				bridged->routine = *bridged->original_routine;
				bridged->routine.ambuild = bridged_ambuild;
				bridged->routine.aminsert = NULL;
				bridged->routine.aminsertextended = bridged_aminsert;
				bridged->routine.ambeginscan = bridged_ambeginscan;
				bridged->routine.amcanreturn = NULL;
				MemoryContextSwitchTo(old_mcxt);
				amroutine = palloc0(sizeof(IndexAmRoutine));
				memcpy(amroutine, &bridged->routine, sizeof(IndexAmRoutine));
			}
			return amroutine;
		}
	}

	return NULL;
}


/* Check if name is used */


static void
orioledb_amreuse(Relation index)
{
	if (o_reuse_indices)
	{
		o_reuse_indices = lappend_oid(o_reuse_indices, index->rd_id);
	}
	else
	{
		o_reuse_indices = list_make1_oid(index->rd_id);
	}
}


/*
 * Ends phase 2 of a concurrent build of a bridged index.
 *
 * The reference snapshot of phase 3 has to see every writer that does not
 * maintain the index yet.  WaitForLockers() does not give us that: a
 * transaction with no heap xid gets its CSN after ProcArrayEndTransaction()
 * has cleared its lxid, and in between GetLockConflicts() takes it for
 * finished.  So wait for such writers to release their locks, and keep new
 * ones out until the commit that sets indisready.
 */
static void
bridged_concurrent_build_done(Relation heap)
{
	LOCKTAG		heaplocktag;

	SET_LOCKTAG_RELATION(heaplocktag, MyDatabaseId, RelationGetRelid(heap));

	/* Let the running writers go first: new ones queue behind our request. */
	WaitForLockers(heaplocktag, ShareLock, false);
	LockRelationOid(RelationGetRelid(heap), ShareLock);
}

static IndexBuildResult *
orioledb_ambuild(Relation heap, Relation index, IndexInfo *indexInfo)
{
	bool		reindex = false;
	IndexBuildResult *result;
	String	   *relname;
	OBTOptions *options = (OBTOptions *) index->rd_options;

	/*
	 * Under pg_upgrade the index data is carried over with the rest of the
	 * storage -- orioledb_data/ for native indexes, the transferred
	 * relfilenode for bridged ones -- so build nothing here.  Reorganizing
	 * the table (e.g. ADD PRIMARY KEY) or re-inserting shared-root
	 * placeholders for the preserved relnodes would corrupt or duplicate the
	 * carried-over state.
	 */
	if (IsBinaryUpgrade)
		return (IndexBuildResult *) palloc0(sizeof(IndexBuildResult));

	if (options && !options->orioledb_index)
	{
		OTableDescr *descr;

		descr = relation_get_descr(heap);

		/*
		 * During rewrite we are ignoring first ambuild, because we need descr
		 * to exist in orioledb_index_build_range_scan, but descr for table
		 * created later. So we performing new reindex_index in
		 * redefine_indices after descr created.
		 */
		if (descr == NULL)
		{
			result = (IndexBuildResult *) palloc(sizeof(IndexBuildResult));

			result->heap_tuples = 0.0;
			result->index_tuples = 0.0;

			return result;
		}

		result = btbuild(heap, index, indexInfo);
		if (indexInfo->ii_Concurrent)
			bridged_concurrent_build_done(heap);
		return result;
	}

	relname = makeString(index->rd_rel->relname.data);
	if (!in_nontransactional_truncate && list_member(reindex_list, relname))
	{
		reindex = true;
		reindex_list = list_delete(reindex_list, relname);
	}

	(void) btbuild(heap, index, indexInfo);

	result = (IndexBuildResult *) palloc(sizeof(IndexBuildResult));

	result->heap_tuples = 0.0;
	result->index_tuples = 0.0;

	if (in_nontransactional_truncate || !OidIsValid(o_saved_relrewrite))
	{
		ORelOids	tbl_oids;
		OTable	   *o_table;

		ORelOidsSetFromRel(tbl_oids, heap);
		o_table = o_tables_get(tbl_oids);

		if (index->rd_index->indisprimary && o_table->has_primary)
		{
			/* If table already has primary index, redefine it */
			drop_primary_index(heap, o_table);
			redefine_pkey_for_rel(heap);
			result->heap_tuples = heap->rd_rel->reltuples;
			result->index_tuples = heap->rd_rel->reltuples;
		}
		else
		{
			/*
			 * For CREATE INDEX CONCURRENTLY we install only the catalog
			 * metadata here and defer the actual build to
			 * orioledb_index_validate_scan (phase 3 of PG's CIC).
			 *
			 * Concurrency contract:
			 *
			 * 1. The OIndex must be inserted with state=BUILDING_PHASE_2 from
			 * the start (using the o_index_initial_state_override
			 * thread-local so we don't change make_secondary_o_index's
			 * signature).  Inserting as VALID and then updating would let any
			 * reader hitting the in-progress snapshot between the two
			 * operations see VALID for a half-built tree.
			 *
			 * 2. We escalate to ShareLock on the heap around the OTable
			 * update.  ShareLock conflicts with the RowExclusive that every
			 * DML holds, so concurrent writers' next statement blocks here.
			 * When PG commits this phase, the lock is released and the SI
			 * invalidation we send below has been globally visible for at
			 * least the time writers spent waiting -- their next
			 * AcceptInvalidationMessages drops the cached OTableDescr and
			 * they refetch with the new BUILDING secondary in place.  Without
			 * this serialization point, a writer in the middle of a long
			 * INSERT could bypass the new index and miss being captured to
			 * the spool.
			 */
			bool		is_concurrent = indexInfo->ii_Concurrent;
			bool		secondary_only = is_concurrent && !index->rd_index->indisprimary;

			if (!in_nontransactional_truncate)
				o_define_index_validate(tbl_oids, index, indexInfo, NULL);

			if (secondary_only)
			{
				OXid		oxid;
				OSnapshot	snap;

				/*
				 * Create the spool dir BEFORE the OIndex insert so any
				 * concurrent writer who picks up the new OIndex via the
				 * in-progress snapshot finds the dir already in place when
				 * its capture hook fires.
				 */
				fill_current_oxid_osnapshot(&oxid, &snap);
				cic_spool_ensure_dir(tbl_oids, oxid);

				o_index_initial_state_override = OINDEX_STATE_BUILDING_PHASE_2;

				/* Block in-flight DML until ambuild's txn commits. */
				LockRelationOid(heap->rd_id, ShareLock);
			}

			PG_TRY();
			{
				o_define_index(heap, index, InvalidOid, reindex,
							   InvalidIndexNumber, InvalidOid,
							   is_concurrent, result);
			}
			PG_FINALLY();
			{
				o_index_initial_state_override = OINDEX_STATE_VALID;
			}
			PG_END_TRY();

			if (secondary_only)
			{
				ORelOids	idx_oids;

				ORelOidsSetFromRel(idx_oids, index);
				o_invalidate_oids(tbl_oids);
				o_invalidate_oids(idx_oids);
				/* PG-side: drop rd_amcache on next AcceptInval call. */
				CacheInvalidateRelcacheByRelid(heap->rd_id);

				/*
				 * The OIndex is now installed in BUILDING_PHASE_2.  Tests can
				 * pause here to inject DML that exercises the spool capture
				 * path before validate_scan kicks in.
				 */
				if (STOPEVENTS_ENABLED())
				{
					Jsonb	   *params;

					params = cic_stopevent_params(idx_oids,
												  index->rd_rel->relname.data);
					STOPEVENT(STOPEVENT_CIC_AFTER_AMBUILD, params);
				}
			}
		}
	}

	return result;
}

static void
orioledb_ambuildempty(Relation index)
{
	btbuildempty(index);
}

static OBTreeModifyCallbackAction
o_insert_callback(BTreeDescr *descr, OTuple tup, OTuple *newtup,
				  OXid oxid, OTupleXactInfo xactInfo,
				  BTreeLeafTupleDeletedStatus deleted,
				  UndoLocation location, RowLockMode *lock_mode,
				  BTreeLocationHint *hint, void *arg)
{
	OTableSlot *oslot = (OTableSlot *) arg;

	if (descr->type == oIndexPrimary &&
		XACT_INFO_OXID_IS_CURRENT(xactInfo))
	{
		OIndexDescr *id = (OIndexDescr *) descr->arg;

		o_tuple_set_version(&id->leafSpec, newtup,
							o_tuple_get_version(tup) + 1);
		oslot->tuple = *newtup;
	}
	return OBTreeCallbackActionUpdate;
}

static void
o_report_duplicate(Relation rel, OIndexDescr *id, TupleTableSlot *slot)
{
	bool		is_ctid = id->primaryIsCtid;
	bool		is_primary = id->desc.type == oIndexPrimary;

	if (is_primary && is_ctid)
	{
		ereport(ERROR, (errcode(ERRCODE_INTERNAL_ERROR),
						errmsg("ctid index key duplicate.")));
	}
	else
	{
		StringInfo	str = makeStringInfo();
		int			i;

		appendStringInfo(str, "(");
		for (i = 0; i < id->nKeyFields; i++)
		{
			if (i != 0)
				appendStringInfo(str, ", ");
			appendStringInfo(str, "%s",
							 TupleDescAttr(id->nonLeafTupdesc, i)->attname.data);
		}
		appendStringInfo(str, ")=");

		slot_getallattrs(slot);

		appendStringInfo(str, "(");
		for (i = 0; i < id->nUniqueFields; i++)
		{
			Datum		value = slot->tts_values[i];
			bool		isnull = slot->tts_isnull[i];

			if (i != 0)
				appendStringInfo(str, ", ");
			if (isnull)
				appendStringInfo(str, "null");
			else
			{
				Oid			typoutput;
				bool		typisvarlena;
				char	   *res;

				getTypeOutputInfo(TupleDescAttr(id->nonLeafTupdesc, i)->atttypid,
								  &typoutput, &typisvarlena);
				res = OidOutputFunctionCall(typoutput, value);
				appendStringInfo(str, "%s", res);
			}
		}
		appendStringInfo(str, ")");

		ereport(ERROR,
				(errcode(ERRCODE_UNIQUE_VIOLATION),
				 errmsg("duplicate key value violates unique "
						"constraint \"%s\"", id->name.data),
				 errdetail("Key %s already exists.", str->data),
				 errtableconstraint(rel, id->desc.type == oIndexPrimary ?
									"pk" : "sk")));
	}
}


static void
append_rowid_values(OIndexDescr *id,
					TupleDesc pk_tupdesc, OTupleFixedFormatSpec *pk_spec,
					Datum pkDatum, Datum *values, bool *isnull,
					CommitSeqNo *csn, uint32 *version)
{
	bytea	   *rowid;
	Pointer		p;

	rowid = DatumGetByteaP(pkDatum);
	p = (Pointer) rowid + MAXALIGN(VARHDRSZ);

	/*
	 * values[] and isnull[] live on the stack of ExecInsertIndexTuples (or
	 * ExecUpdateIndexTuples), which is compiled without ASAN.  Stale stack
	 * shadow from a prior ASAN-instrumented callee can survive sigsetjmp /
	 * longjmp error unwinding and poison those slots.  Unpoison the full
	 * range so that both the writes below and the reads in downstream callers
	 * (o_form_tuple, detoast_passed_values) are safe.  No-op in non-ASAN
	 * builds.
	 */
	ASAN_UNPOISON_MEMORY_REGION(values, id->nFields * sizeof(Datum));
	ASAN_UNPOISON_MEMORY_REGION(isnull, id->nFields * sizeof(bool));

	if (!id->primaryIsCtid)
	{
		ORowIdAddendumNonCtid *add;
		ORowIdAddendumNonCtid addbuf;
		OTuple		tuple;

		/*
		 * The rowid varlena may be only 4-byte aligned in storage, so decode
		 * the addendum through an aligned copy rather than a misaligned typed
		 * pointer (whose 8-byte csn would be a misalignment UB).
		 */
		memcpy(&addbuf, p, sizeof(addbuf));
		add = &addbuf;
		p += MAXALIGN(sizeof(ORowIdAddendumNonCtid));
		*csn = add->csn;

		tuple.data = p;
		if (id->bridging)
			tuple.data += MAXALIGN(sizeof(ORowIdBridgeData));

		tuple.formatFlags = add->flags;
		*version = o_tuple_get_version(tuple);

		if (id->nPrimaryFields <= id->nFields)
		{
			int			i;
			int			pk_from;

			pk_from = id->nFields - id->nPrimaryFields;

			/* Amount of index fields checked in o_define_index_validate */
			for (i = 0; i < id->nPrimaryFields; i++)
			{
				AttrNumber	attnum = id->primaryFieldsAttnums[i] - 1;

				if (attnum >= pk_from)
					values[attnum] = o_fastgetattr(tuple, i + 1, pk_tupdesc, pk_spec, &isnull[attnum]);
			}
		}
	}
	else
	{
		ORowIdAddendumCtid *add;
		ORowIdAddendumCtid addbuf;
		AttrNumber	attnum = id->nFields - 1;

		/* Decode through an aligned copy; see the non-ctid branch above. */
		memcpy(&addbuf, p, sizeof(addbuf));
		add = &addbuf;
		*csn = add->csn;
		*version = add->version;
		p += MAXALIGN(sizeof(ORowIdAddendumCtid));
		values[attnum] = PointerGetDatum(p);
		isnull[attnum] = false;
	}
}

static void
detoast_passed_values(OIndexDescr *index_descr, Datum *values, bool *isnull, bool *vfree)
{
	int			i;
	int			pk_from;

	pk_from = index_descr->nFields - index_descr->nPrimaryFields;

	for (i = 0; i < pk_from; i++)
	{
		Form_pg_attribute att = TupleDescAttr(index_descr->nonLeafTupdesc, i);
		Datum		tmp;

		if (!isnull[i] && att->attlen == -1 &&
			VARATT_IS_EXTENDED(values[i]))
		{
			tmp = PointerGetDatum(PG_DETOAST_DATUM(values[i]));
			Assert(values[i] != tmp);
			values[i] = tmp;
			vfree[i] = true;
		}
	}
}

/*
 * Form an SK leaf tuple from pre-extracted values/isnull: remove duplicate
 * columns, append the rowid, build the OTuple, and store it in the index
 * descriptor's reusable slot.  Returns the formed tuple; caller owns it.
 */
static OTuple
form_sk_leaf_tuple(OIndexDescr *index_descr, OTableDescr *descr,
				   int natts, Datum tupleid,
				   Datum *values, bool *isnull,
				   OIndexNumber ix_num,
				   CommitSeqNo *csn, uint32 *version)
{
	OTuple		tuple;

	/*
	 * An SK index may reference the same table column in multiple index
	 * positions.  Compact the values/isnull arrays by skipping duplicates so
	 * the leaf tuple contains each column value only once.
	 */
	if (index_descr->duplicates != NIL)
	{
		ListCell   *lc = list_head(index_descr->duplicates);
		List	   *duplicate = lc ? (List *) lfirst(lc) : NIL;
		int			cur_attr = 0;

		for (int i = 0; i < natts; i++)
		{
			if (duplicate != NIL && linitial_int(duplicate) == cur_attr)
			{
				lc = lnext(index_descr->duplicates, lc);
				duplicate = lc ? (List *) lfirst(lc) : NIL;
			}
			else
			{
				values[cur_attr] = values[i];
				isnull[cur_attr] = isnull[i];
				cur_attr++;
			}
		}
	}

	append_rowid_values(index_descr,
						GET_PRIMARY(descr)->nonLeafTupdesc,
						&GET_PRIMARY(descr)->nonLeafSpec,
						tupleid, values, isnull,
						csn, version);

	tuple = o_form_tuple(index_descr->leafTupdesc,
						 &index_descr->leafSpec,
						 *version, values, isnull, NULL);
	tts_orioledb_store_tuple(index_descr->old_leaf_slot, tuple,
							 descr, *csn, ix_num, false, NULL);
	return tuple;
}

static bool
orioledb_aminsert(Relation rel, Datum *values, bool *isnull,
				  Datum tupleid, Relation heapRel,
				  IndexUniqueCheck checkUnique,
				  bool indexUnchanged,
				  IndexInfo *indexInfo)
{
	ORelOids	oids;
	OIndexType	ix_type;
	OIndexDescr *index_descr;
	OTableDescr *descr;
	OIndexNumber ix_num;
	OBTreeModifyResult iresult;
	bool		success;
	BTreeModifyCallbackInfo callbackInfo =
	{
		.waitCallback = NULL,
		.modifyDeletedCallback = o_insert_callback,
		.modifyCallback = NULL,
		.needsUndoForSelfCreated = true
	};
	OSnapshot	o_snapshot;
	OXid		oxid;
	TupleTableSlot *slot;
	uint32		version;
	OTuple		tuple;
	CommitSeqNo csn;
	OBTOptions *options = (OBTOptions *) rel->rd_options;

	if (options && !options->orioledb_index)
	{
		bytea	   *rowid;
		Pointer		p;
		bool		result;
		ORowIdBridgeData *bridgeData;

		ORelOidsSetFromRel(oids, heapRel);

		descr = o_fetch_table_descr(oids);
		Assert(descr != NULL);

		rowid = DatumGetByteaP(tupleid);
		p = (Pointer) rowid + MAXALIGN(VARHDRSZ);

		if (!GET_PRIMARY(descr)->primaryIsCtid)
		{
			p += MAXALIGN(sizeof(ORowIdAddendumNonCtid));
			bridgeData = (ORowIdBridgeData *) p;
		}
		else
		{
			p += MAXALIGN(sizeof(ORowIdAddendumCtid));
			p += MAXALIGN(sizeof(ItemPointerData));
			bridgeData = (ORowIdBridgeData *) p;
		}
		tupleid = PointerGetDatum(&bridgeData->bridgeCtid);

		/*
		 * A new bridge ctid needs an entry here even if this index's own
		 * columns are unchanged: another bridged index's column has changed.
		 * The recheck of a deferrable constraint inserts nothing, and comes
		 * with the row as it has been read back.
		 */
		if (bridgeData->bridgeChanged || checkUnique == UNIQUE_CHECK_EXISTING)
			result = btinsert(rel, values, isnull, tupleid, heapRel,
							  checkUnique, indexUnchanged, indexInfo);
		else
			result = true;

		return result;
	}

	if (OidIsValid(rel->rd_rel->relrewrite))
		return true;

	if (rel->rd_index->indisprimary)
		return true;

	ORelOidsSetFromRel(oids, rel);
	ix_type = o_index_rel_get_ix_type(rel);
	index_descr = o_fetch_index_descr(oids, ix_type,
									  false, NULL);
	Assert(index_descr != NULL);
	descr = o_fetch_table_descr(index_descr->tableOids);
	Assert(descr != NULL);
	/* Find ix_num */
	for (ix_num = 0; ix_num < descr->nIndices; ix_num++)
	{
		OIndexDescr *index;

		index = descr->indices[ix_num];
		if (index->oids.reloid == rel->rd_rel->oid)
			break;
	}
	Assert(ix_num < descr->nIndices);

	/*
	 * Stale-shadow unpoison, see append_rowid_values(); needed before
	 * duplicate removal reads values[] prior to append_rowid_values().
	 */
	ASAN_UNPOISON_MEMORY_REGION(values, rel->rd_att->natts * sizeof(Datum));
	ASAN_UNPOISON_MEMORY_REGION(isnull, rel->rd_att->natts * sizeof(bool));

	tuple = form_sk_leaf_tuple(index_descr, descr, rel->rd_att->natts,
							   tupleid, values, isnull, ix_num,
							   &csn, &version);
	slot = index_descr->old_leaf_slot;
	callbackInfo.arg = slot;

	fill_current_oxid_osnapshot(&oxid, &o_snapshot);

	iresult = o_tbl_index_insert(descr, descr->indices[ix_num], &tuple, slot,
								 oxid, o_snapshot.csn, &callbackInfo,
								 checkUnique);

	if (checkUnique != UNIQUE_CHECK_EXISTING)
		success = (iresult == OBTreeModifyResultInserted);
	else
		success = (iresult == OBTreeModifyResultNotFound);

	if (!success)
	{
		if (checkUnique == UNIQUE_CHECK_YES || checkUnique == UNIQUE_CHECK_EXISTING)
			o_report_duplicate(heapRel, descr->indices[ix_num], slot);
	}

	if (tuple.data)
		pfree(tuple.data);

	return success;
}

/*
 * Batched secondary-index insert during COPY.  Builds SK leaf tuples and
 * key bounds for the whole batch, sorts by key, and drains into SK leaves.
 * Falls back to per-row aminsert for non-orioledb indexes or when disabled.
 */
static void
orioledb_aminsertmulti(Relation rel,
					   TupleTableSlot **slots, int nslots,
					   Datum *tupleidsDatum,
					   Relation heapRel,
					   IndexUniqueCheck checkUnique,
					   IndexInfo *indexInfo,
					   EState *estate)
{
	ORelOids	oids;
	OIndexType	ix_type;
	OIndexDescr *index_descr;
	OTableDescr *descr;
	OIndexNumber ix_num;
	OSnapshot	o_snapshot;
	OXid		oxid;
	OTuple	   *tuples;
	LocationIndex *tuplens;
	OBTreeKeyBound *keys;
	Pointer    *keyptrs;
	BTreeModifyCallbackInfo callbackInfo =
	{
		.waitCallback = NULL,
		.modifyDeletedCallback = o_insert_callback,
		.modifyCallback = NULL,
		.needsUndoForSelfCreated = true
	};
	int			i;
	Datum		per_slot_values[INDEX_MAX_KEYS];
	bool		per_slot_isnull[INDEX_MAX_KEYS];
	ItemPointerData *tids = NULL;

	OBTOptions *options = (OBTOptions *) rel->rd_options;

	if (nslots <= 0)
		return;

	if (options && !options->orioledb_index)
		goto fallback;

	if (orioledb_debug_disable_sk_multi_insert)
		goto fallback;

	if (OidIsValid(rel->rd_rel->relrewrite))
		return;

	if (rel->rd_index->indisprimary)
		return;

	Assert(checkUnique == UNIQUE_CHECK_NO);

	ORelOidsSetFromRel(oids, rel);
	ix_type = o_index_rel_get_ix_type(rel);
	index_descr = o_fetch_index_descr(oids, ix_type, false, NULL);
	Assert(index_descr != NULL);
	descr = o_fetch_table_descr(index_descr->tableOids);
	Assert(descr != NULL);

	/* During CIC the per-row path spools into the builder's capture file. */
	if (index_descr->state != OINDEX_STATE_VALID)
		goto fallback;

	for (ix_num = 0; ix_num < descr->nIndices; ix_num++)
	{
		if (descr->indices[ix_num]->oids.reloid == rel->rd_rel->oid)
			break;
	}
	Assert(ix_num < descr->nIndices);

	o_btree_load_shmem(&index_descr->desc);

	tuples = (OTuple *) palloc(sizeof(OTuple) * nslots);
	tuplens = (LocationIndex *) palloc(sizeof(LocationIndex) * nslots);
	keys = (OBTreeKeyBound *) palloc(sizeof(OBTreeKeyBound) * nslots);
	keyptrs = (Pointer *) palloc(sizeof(Pointer) * nslots);
	if (index_descr->primaryIsCtid)
		tids = (ItemPointerData *) palloc(sizeof(ItemPointerData) * nslots);

	fill_current_oxid_osnapshot(&oxid, &o_snapshot);

	/* Phase 1: per-slot prep (extract values, form leaf tuple, key bound). */
	for (i = 0; i < nslots; i++)
	{
		CommitSeqNo csn;
		uint32		version;

		if (estate)
			GetPerTupleExprContext(estate)->ecxt_scantuple = slots[i];
		FormIndexDatum(indexInfo, slots[i], estate, per_slot_values, per_slot_isnull);

		tuples[i] = form_sk_leaf_tuple(index_descr, descr,
									   rel->rd_att->natts,
									   tupleidsDatum[i],
									   per_slot_values, per_slot_isnull,
									   ix_num, &csn, &version);
		tuplens[i] = o_tuple_size(tuples[i], &index_descr->leafSpec);
		o_btree_check_size_of_tuple(tuplens[i], index_descr->name.data, true);

		fill_key_bound(index_descr->old_leaf_slot, index_descr, &keys[i]);

		/*
		 * fill_key_bound stores PointerGetDatum(&slot->tts_tid) for TIDOID
		 * columns, i.e. all key bounds share the same pointer.  Copy each
		 * ctid into per-tuple storage so the sort sees distinct values.
		 */
		if (tids)
		{
			int			j;

			tids[i] = index_descr->old_leaf_slot->tts_tid;
			for (j = 0; j < keys[i].nkeys; j++)
			{
				if (keys[i].keys[j].type == TIDOID)
					keys[i].keys[j].value = PointerGetDatum(&tids[i]);
			}
		}

		keyptrs[i] = (Pointer) &keys[i];
	}

	/* Phase 2+3: sort and drain into SK leaves. */
	{
		OMultiInsertSKContext sk_ctx = {
			.tupleidsDatum = tupleidsDatum,
			.indexInfo = indexInfo,
			.indexRel = rel,
			.checkUnique = checkUnique,
			.estate = estate,
		};

		o_btree_multi_insert_loop(tuples, tuplens, keyptrs,
								  nslots,
								  index_descr, slots, descr, heapRel,
								  &callbackInfo, oxid, o_snapshot.csn,
								  &sk_ctx);
	}

	pfree(tuples);
	pfree(tuplens);
	pfree(keys);
	pfree(keyptrs);
	if (tids)
		pfree(tids);
	return;

	/* Non-orioledb index or GUC-disabled: insert one at a time. */
fallback:
	for (i = 0; i < nslots; i++)
	{
		Datum		values[INDEX_MAX_KEYS];
		bool		isnull[INDEX_MAX_KEYS];

		if (estate)
			GetPerTupleExprContext(estate)->ecxt_scantuple = slots[i];
		FormIndexDatum(indexInfo, slots[i], estate, values, isnull);
		orioledb_aminsert(rel, values, isnull, tupleidsDatum[i],
						  heapRel, checkUnique, false, indexInfo);
	}
}

static bool
orioledb_amupdate(Relation rel, bool new_valid, bool old_valid,
				  Datum *values, bool *isnull, Datum tupleid,
				  Datum *valuesOld, bool *isnullOld, Datum oldTupleid,
				  Relation heapRel,
				  IndexUniqueCheck checkUnique,
				  bool indexUnchanged,
				  IndexInfo *indexInfo)
{
	OTableModifyResult result;
	ORelOids	oids;
	OIndexType	ix_type;
	OIndexDescr *index_descr;
	OTableDescr *descr;
	OIndexNumber ix_num;
	CommitSeqNo csn;
	OSnapshot	oSnapshot;
	OXid		oxid;
	TupleTableSlot *new_slot;
	TupleTableSlot *old_slot;
	uint32		version;
	OTuple		new_tuple;
	OTuple		old_tuple;
	bool	   *vfree;
	int			i;
	OBTOptions *options = (OBTOptions *) rel->rd_options;

	if (options && !options->orioledb_index)
	{
		bool		satisfiesConstraint;

		/*
		 * Call index_insert here, to mimic non MVCC aware part of
		 * ExecUpdateIndexTuples
		 */
		satisfiesConstraint = index_insert(rel, /* index relation */
										   values,	/* array of index Datums */
										   isnull,	/* null flags */
										   tupleid, /* tid of heap tuple */
										   heapRel, /* heap relation */
										   checkUnique, /* type of uniqueness
														 * check to do */
										   indexUnchanged,	/* UPDATE without
															 * logical change? */
										   indexInfo);	/* index AM may need
														 * this */

		return satisfiesConstraint;
	}

	if (rel->rd_index->indisprimary)
		return true;

	ORelOidsSetFromRel(oids, rel);
	ix_type = o_index_rel_get_ix_type(rel);
	index_descr = o_fetch_index_descr(oids, ix_type,
									  false, NULL);
	Assert(index_descr != NULL);
	descr = o_fetch_table_descr(index_descr->tableOids);
	Assert(descr != NULL);

	/* Find ix_num */
	for (ix_num = 0; ix_num < descr->nIndices; ix_num++)
	{
		OIndexDescr *index;

		index = descr->indices[ix_num];
		if (index->oids.reloid == rel->rd_rel->oid)
			break;
	}
	Assert(ix_num < descr->nIndices);

	append_rowid_values(index_descr,
						GET_PRIMARY(descr)->nonLeafTupdesc,
						&GET_PRIMARY(descr)->nonLeafSpec,
						oldTupleid, valuesOld, isnullOld,
						&csn, &version);
	vfree = palloc0(sizeof(bool) * index_descr->leafTupdesc->natts);
	/* TODO: Probably there is a better way than detoasting here */
	detoast_passed_values(index_descr, valuesOld, isnullOld, vfree);
	old_tuple = o_form_tuple(index_descr->leafTupdesc, &index_descr->leafSpec,
							 version, valuesOld, isnullOld, NULL);
	old_slot = index_descr->old_leaf_slot;
	tts_orioledb_store_non_leaf_tuple(old_slot, old_tuple, descr, csn, ix_num, false, NULL);

	append_rowid_values(index_descr,
						GET_PRIMARY(descr)->nonLeafTupdesc,
						&GET_PRIMARY(descr)->nonLeafSpec,
						tupleid, values, isnull,
						&csn, &version);
	new_tuple = o_form_tuple(index_descr->leafTupdesc, &index_descr->leafSpec, version, values, isnull, NULL);
	new_slot = index_descr->new_leaf_slot;
	tts_orioledb_store_non_leaf_tuple(new_slot, new_tuple, descr, csn, ix_num, false, NULL);

	fill_current_oxid_osnapshot(&oxid, &oSnapshot);
	result = o_update_secondary_index(index_descr, ix_num,
									  new_valid, old_valid,
									  new_slot, new_tuple,
									  old_slot, oxid, oSnapshot.csn,
									  checkUnique);

	/*
	 * The error report below prints valuesOld[], so the detoasted copies that
	 * detoast_passed_values() made must outlive it.  Freeing them first
	 * turned a failed secondary-index delete into a use-after-free: the text
	 * output function read a clobbered varlena header and the backend
	 * segfaulted instead of raising the error.  ereport(ERROR) never returns,
	 * so the copies are released by the per-query context reset on that path.
	 */
	if (!result.success)
	{
		switch (result.action)
		{
			case BTreeOperationUpdate:
				{
					StringInfo	str = makeStringInfo();

					if (result.failedIxNum == PrimaryIndexNumber)
						break;	/* it is ok */

					appendStringInfo(str, "(");
					for (i = 0; i < index_descr->nUniqueFields; i++)
					{
						if (i != 0)
							appendStringInfo(str, ", ");
						if (isnull[i])
							appendStringInfo(str, "null");
						else
						{
							Oid			typoutput;
							bool		typisvarlena;
							char	   *res;

							getTypeOutputInfo(TupleDescAttr(index_descr->leafTupdesc, i)->atttypid,
											  &typoutput, &typisvarlena);
							res = OidOutputFunctionCall(typoutput, valuesOld[i]);
							appendStringInfo(str, "'%s'", res);
						}
					}

					if (old_tuple.data)
						pfree(old_tuple.data);
					if (new_tuple.data)
						pfree(new_tuple.data);

					appendStringInfo(str, ")");
					ereport(ERROR,
							(errcode(ERRCODE_INTERNAL_ERROR),
							 errmsg("unable to remove tuple from secondary index in \"%s\"",
									RelationGetRelationName(rel)),
							 errdetail("Unable to remove %s from index \"%s\"",
									   str->data,
									   index_descr->name.data),
							 errtableconstraint(rel, "sk")));
					break;
				}
			case BTreeOperationInsert:
				if (checkUnique == UNIQUE_CHECK_YES || checkUnique == UNIQUE_CHECK_EXISTING)
					o_report_duplicate(heapRel, index_descr, new_slot);
				break;
			default:
				if (old_tuple.data)
					pfree(old_tuple.data);
				if (new_tuple.data)
					pfree(new_tuple.data);
				ereport(ERROR,
						(errcode(ERRCODE_INTERNAL_ERROR),
						 errmsg("Unsupported BTreeOperationType.")));
				break;
		}
	}

	for (i = 0; i < index_descr->leafTupdesc->natts; i++)
	{
		if (vfree[i])
			pfree(DatumGetPointer(valuesOld[i]));
	}
	pfree(vfree);

	if (old_tuple.data)
		pfree(old_tuple.data);
	if (new_tuple.data)
		pfree(new_tuple.data);

	return result.success;
}
static bool
orioledb_amdelete(Relation rel, Datum *values, bool *isnull,
				  Datum tupleid, Relation heapRel, IndexInfo *indexInfo)
{
	OTableModifyResult result;
	ORelOids	oids;
	OIndexType	ix_type;
	OIndexDescr *index_descr;
	OTableDescr *descr;
	OIndexNumber ix_num;
	CommitSeqNo csn;
	OSnapshot	oSnapshot;
	OXid		oxid;
	uint32		version;
	TupleTableSlot *slot;
	OTuple		tuple;
	bool	   *vfree;
	int			i;
	OBTOptions *options = (OBTOptions *) rel->rd_options;

	if (options && !options->orioledb_index)
		return true;

	if (rel->rd_index->indisprimary)
		return true;

	ORelOidsSetFromRel(oids, rel);
	ix_type = o_index_rel_get_ix_type(rel);
	index_descr = o_fetch_index_descr(oids, ix_type,
									  false, NULL);
	Assert(index_descr != NULL);
	descr = o_fetch_table_descr(index_descr->tableOids);
	Assert(descr != NULL);

	/* Find ix_num */
	for (ix_num = 0; ix_num < descr->nIndices; ix_num++)
	{
		OIndexDescr *index;

		index = descr->indices[ix_num];
		if (index->oids.reloid == rel->rd_rel->oid)
			break;
	}
	Assert(ix_num < descr->nIndices);

	slot = index_descr->old_leaf_slot;
	append_rowid_values(index_descr,
						GET_PRIMARY(descr)->nonLeafTupdesc,
						&GET_PRIMARY(descr)->nonLeafSpec,
						tupleid, values, isnull,
						&csn, &version);
	vfree = palloc0(sizeof(bool) * index_descr->nonLeafTupdesc->natts);
	detoast_passed_values(index_descr, values, isnull, vfree);
	tuple = o_form_tuple(index_descr->leafTupdesc, &index_descr->leafSpec,
						 version, values, isnull, NULL);
	tts_orioledb_store_tuple(slot, tuple, descr, csn, ix_num, false, NULL);

	fill_current_oxid_osnapshot(&oxid, &oSnapshot);

	result = o_tbl_index_delete(index_descr, ix_num, slot, oxid, oSnapshot.csn);

	/* See orioledb_amupdate(): the error report prints values[]. */
	if (!result.success)
	{
		switch (result.action)
		{
			case BTreeOperationUpdate:
				{
					StringInfo	str = makeStringInfo();

					if (result.failedIxNum == PrimaryIndexNumber)
						break;	/* it is ok */

					appendStringInfo(str, "(");
					for (i = 0; i < index_descr->nUniqueFields; i++)
					{
						if (i != 0)
							appendStringInfo(str, ", ");
						if (isnull[i])
							appendStringInfo(str, "null");
						else
						{
							Oid			typoutput;
							bool		typisvarlena;
							char	   *res;

							getTypeOutputInfo(TupleDescAttr(index_descr->nonLeafTupdesc, i)->atttypid,
											  &typoutput, &typisvarlena);
							res = OidOutputFunctionCall(typoutput, values[i]);
							appendStringInfo(str, "'%s'", res);
						}
					}
					appendStringInfo(str, ")");

					if (tuple.data)
						pfree(tuple.data);
					ereport(ERROR,
							(errcode(ERRCODE_INTERNAL_ERROR),
							 errmsg("unable to remove tuple from secondary index in \"%s\"",
									RelationGetRelationName(rel)),
							 errdetail("Unable to remove %s from index \"%s\"",
									   str->data,
									   index_descr->name.data),
							 errtableconstraint(rel, "sk")));
					break;
				}
			case BTreeOperationInsert:
				break;
			default:
				if (tuple.data)
					pfree(tuple.data);

				ereport(ERROR,
						(errcode(ERRCODE_INTERNAL_ERROR),
						 errmsg("Unsupported BTreeOperationType.")));
				break;
		}
	}

	for (i = 0; i < index_descr->nonLeafTupdesc->natts; i++)
	{
		if (vfree[i])
			pfree(DatumGetPointer(values[i]));
	}
	pfree(vfree);

	if (tuple.data)
		pfree(tuple.data);

	return result.success;
}

IndexBulkDeleteResult *
orioledb_ambulkdelete(IndexVacuumInfo *info, IndexBulkDeleteResult *stats,
					  IndexBulkDeleteCallback callback, void *callback_state)
{
	OBTOptions *options = (OBTOptions *) info->index->rd_options;

	if (options && !options->orioledb_index)
		return btbulkdelete(info, stats, callback, callback_state);

	/*
	 * No-op for orioledb-managed indexes: their MVCC and cleanup happen
	 * inside the orioledb storage layer, not via the standard ambulkdelete
	 * path.  We must not error here because parallel vacuum iterates every
	 * index in the relation.
	 */
	return stats;
}

IndexBulkDeleteResult *
orioledb_amvacuumcleanup(IndexVacuumInfo *info, IndexBulkDeleteResult *stats)
{
	OBTOptions *options = (OBTOptions *) info->index->rd_options;
	OTableDescr *descr;
	ORelOids	idxOids;
	OIndexNumber ixnum;

	if (options && !options->orioledb_index)
		return btvacuumcleanup(info, stats);

	if (stats == NULL)
		stats = (IndexBulkDeleteResult *) palloc0(sizeof(IndexBulkDeleteResult));

	descr = relation_get_descr(info->heaprel);
	if (descr != NULL)
	{
		ORelOidsSetFromRel(idxOids, info->index);
		ixnum = find_tree_in_descr(descr, idxOids);
		if (ixnum != InvalidIndexNumber)
		{
			BTreeDescr *td = &descr->indices[ixnum]->desc;

			o_btree_load_shmem_pinned(td);
			stats->num_pages = TREE_NUM_LEAF_PAGES(td);
			btree_unpin_meta_page();
		}
	}
	stats->num_index_tuples = info->num_heap_tuples;
	stats->estimated_count = info->estimated_count;

	return stats;
}

static bool
orioledb_amcanreturn(Relation index, int attno)
{
	OBTOptions *options = (OBTOptions *) index->rd_options;

	if (options && !options->orioledb_index)
		return false;

	return true;
}

/* TODO: Rewrite to be more orioledb-specific */
static void
orioledb_amcostestimate(PlannerInfo *root, IndexPath *path, double loop_count,
						Cost *indexStartupCost, Cost *indexTotalCost,
						Selectivity *indexSelectivity, double *indexCorrelation,
						double *indexPages)
{
	IndexOptInfo *index = path->indexinfo;
	GenericCosts costs = {0};
	Oid			relid;
	AttrNumber	colnum;
	VariableStatData vardata = {0};
	double		numIndexTuples;
	Cost		descentCost;
	List	   *indexBoundQuals;
	int			indexcol;
	bool		eqQualHere;
	bool		found_saop;
	bool		found_is_null_op;
	double		num_sa_scans;
	ListCell   *lc;

	/*
	 * For a btree scan, only leading '=' quals plus inequality quals for the
	 * immediately next attribute contribute to index selectivity (these are
	 * the "boundary quals" that determine the starting and stopping points of
	 * the index scan).  Additional quals can suppress visits to the heap, so
	 * it's OK to count them in indexSelectivity, but they should not count
	 * for estimating numIndexTuples.  So we must examine the given indexquals
	 * to find out which ones count as boundary quals.  We rely on the
	 * knowledge that they are given in index column order.
	 *
	 * For a RowCompareExpr, we consider only the first column, just as
	 * rowcomparesel() does.
	 *
	 * If there's a ScalarArrayOpExpr in the quals, we'll actually perform N
	 * index scans not one, but the ScalarArrayOpExpr's operator can be
	 * considered to act the same as it normally does.
	 */
	indexBoundQuals = NIL;
	indexcol = 0;
	eqQualHere = false;
	found_saop = false;
	found_is_null_op = false;
	num_sa_scans = 1;
	foreach(lc, path->indexclauses)
	{
		IndexClause *iclause = lfirst_node(IndexClause, lc);
		ListCell   *lc2;

		if (indexcol != iclause->indexcol)
		{
			/* Beginning of a new column's quals */
			if (!eqQualHere)
				break;			/* done if no '=' qual for indexcol */
			eqQualHere = false;
			indexcol++;
			if (indexcol != iclause->indexcol)
				break;			/* no quals at all for indexcol */
		}

		/* Examine each indexqual associated with this index clause */
		foreach(lc2, iclause->indexquals)
		{
			RestrictInfo *rinfo = lfirst_node(RestrictInfo, lc2);
			Expr	   *clause = rinfo->clause;
			Oid			clause_op = InvalidOid;
			int			op_strategy;

			if (IsA(clause, OpExpr))
			{
				OpExpr	   *op = (OpExpr *) clause;

				clause_op = op->opno;
			}
			else if (IsA(clause, RowCompareExpr))
			{
				RowCompareExpr *rc = (RowCompareExpr *) clause;

				clause_op = linitial_oid(rc->opnos);
			}
			else if (IsA(clause, ScalarArrayOpExpr))
			{
				ScalarArrayOpExpr *saop = (ScalarArrayOpExpr *) clause;
				Node	   *other_operand = (Node *) lsecond(saop->args);
#if PG_VERSION_NUM >= 170000
				int			alength = estimate_array_length(root, other_operand);
#else
				int			alength = estimate_array_length(other_operand);
#endif
				clause_op = saop->opno;
				found_saop = true;
				/* count number of SA scans induced by indexBoundQuals only */
				if (alength > 1)
					num_sa_scans *= alength;
			}
			else if (IsA(clause, NullTest))
			{
				NullTest   *nt = (NullTest *) clause;

				if (nt->nulltesttype == IS_NULL)
				{
					found_is_null_op = true;
					/* IS NULL is like = for selectivity purposes */
					eqQualHere = true;
				}
			}
			else
				elog(ERROR, "unsupported indexqual type: %d",
					 (int) nodeTag(clause));

			/* check for equality operator */
			if (OidIsValid(clause_op))
			{
				op_strategy = get_op_opfamily_strategy(clause_op,
													   index->opfamily[indexcol]);
				Assert(op_strategy != 0);	/* not a member of opfamily?? */
				if (op_strategy == BTEqualStrategyNumber)
					eqQualHere = true;
			}

			indexBoundQuals = lappend(indexBoundQuals, rinfo);
		}
	}

	/*
	 * If index is unique and we found an '=' clause for each column, we can
	 * just assume numIndexTuples = 1 and skip the expensive
	 * clauselist_selectivity calculations.  However, a ScalarArrayOp or
	 * NullTest invalidates that theory, even though it sets eqQualHere.
	 */
	if (index->unique &&
		indexcol == index->nkeycolumns - 1 &&
		eqQualHere &&
		!found_saop &&
		!found_is_null_op)
		numIndexTuples = 1.0;
	else
	{
		List	   *selectivityQuals;
		Selectivity btreeSelectivity;

		/*
		 * If the index is partial, AND the index predicate with the
		 * index-bound quals to produce a more accurate idea of the number of
		 * rows covered by the bound conditions.
		 */
		selectivityQuals = add_predicate_to_index_quals(index, indexBoundQuals);

		btreeSelectivity = clauselist_selectivity(root, selectivityQuals,
												  index->rel->relid,
												  JOIN_INNER,
												  NULL);
		numIndexTuples = btreeSelectivity * index->rel->tuples;

#if PG_VERSION_NUM >= 170000

		/*
		 * btree automatically combines individual ScalarArrayOpExpr primitive
		 * index scans whenever the tuples covered by the next set of array
		 * keys are close to tuples covered by the current set.  That puts a
		 * natural ceiling on the worst case number of descents -- there
		 * cannot possibly be more than one descent per leaf page scanned.
		 *
		 * Clamp the number of descents to at most 1/3 the number of index
		 * pages.  This avoids implausibly high estimates with low selectivity
		 * paths, where scans usually require only one or two descents.  This
		 * is most likely to help when there are several SAOP clauses, where
		 * naively accepting the total number of distinct combinations of
		 * array elements as the number of descents would frequently lead to
		 * wild overestimates.
		 *
		 * We somewhat arbitrarily don't just make the cutoff the total number
		 * of leaf pages (we make it 1/3 the total number of pages instead) to
		 * give the btree code credit for its ability to continue on the leaf
		 * level with low selectivity scans.
		 */
		num_sa_scans = Min(num_sa_scans, ceil(index->pages * 0.3333333));
		num_sa_scans = Max(num_sa_scans, 1);
#endif

		/*
		 * As in genericcostestimate(), we have to adjust for any
		 * ScalarArrayOpExpr quals included in indexBoundQuals, and then round
		 * to integer.
		 */
		numIndexTuples = rint(numIndexTuples / num_sa_scans);
	}

	/*
	 * Now do generic index cost estimation.
	 */
	costs.numIndexTuples = numIndexTuples;
#if PG_VERSION_NUM >= 170000
	costs.num_sa_scans = num_sa_scans;
#endif

	genericcostestimate(root, path, loop_count, &costs);

	/*
	 * Add a CPU-cost component to represent the costs of initial btree
	 * descent.  We don't charge any I/O cost for touching upper btree levels,
	 * since they tend to stay in cache, but we still have to do about log2(N)
	 * comparisons to descend a btree of N leaf tuples.  We charge one
	 * cpu_operator_cost per comparison.
	 *
	 * If there are ScalarArrayOpExprs, charge this once per SA scan.  The
	 * ones after the first one are not startup cost so far as the overall
	 * plan is concerned, so add them only to "total" cost.
	 */
	if (index->tuples > 1)		/* avoid computing log(0) */
	{
		descentCost = ceil(log(index->tuples) / log(2.0)) * cpu_operator_cost;
		costs.indexStartupCost += descentCost;
		costs.indexTotalCost += costs.num_sa_scans * descentCost;
	}

	/*
	 * Even though we're not charging I/O cost for touching upper btree pages,
	 * it's still reasonable to charge some CPU cost per page descended
	 * through.  Moreover, if we had no such charge at all, bloated indexes
	 * would appear to have the same search cost as unbloated ones, at least
	 * in cases where only a single leaf page is expected to be visited.  This
	 * cost is somewhat arbitrarily set at 50x cpu_operator_cost per page
	 * touched.  The number of such pages is btree tree height plus one (ie,
	 * we charge for the leaf page too).  As above, charge once per SA scan.
	 */
	descentCost = (index->tree_height + 1) * DEFAULT_PAGE_CPU_MULTIPLIER * cpu_operator_cost;
	costs.indexStartupCost += descentCost;
	costs.indexTotalCost += costs.num_sa_scans * descentCost;

	/*
	 * If we can get an estimate of the first column's ordering correlation C
	 * from pg_statistic, estimate the index correlation as C for a
	 * single-column index, or C * 0.75 for multiple columns. (The idea here
	 * is that multiple columns dilute the importance of the first column's
	 * ordering, but don't negate it entirely.  Before 8.0 we divided the
	 * correlation by the number of columns, but that seems too strong.)
	 */
	if (index->indexkeys[0] != 0)
	{
		/* Simple variable --- look to stats for the underlying table */
		RangeTblEntry *rte = planner_rt_fetch(index->rel->relid, root);

		Assert(rte->rtekind == RTE_RELATION);
		relid = rte->relid;
		Assert(relid != InvalidOid);
		colnum = index->indexkeys[0];

		if (get_relation_stats_hook &&
			(*get_relation_stats_hook) (root, rte, colnum, &vardata))
		{
			/*
			 * The hook took control of acquiring a stats tuple.  If it did
			 * supply a tuple, it'd better have supplied a freefunc.
			 */
			if (HeapTupleIsValid(vardata.statsTuple) &&
				!vardata.freefunc)
				elog(ERROR, "no function provided to release variable stats with");
		}
		else
		{
			vardata.statsTuple = SearchSysCache3(STATRELATTINH,
												 ObjectIdGetDatum(relid),
												 Int16GetDatum(colnum),
												 BoolGetDatum(rte->inh));
			vardata.freefunc = ReleaseSysCache;
		}
	}
	else
	{
		/* Expression --- maybe there are stats for the index itself */
		relid = index->indexoid;
		colnum = 1;

		if (get_index_stats_hook &&
			(*get_index_stats_hook) (root, relid, colnum, &vardata))
		{
			/*
			 * The hook took control of acquiring a stats tuple.  If it did
			 * supply a tuple, it'd better have supplied a freefunc.
			 */
			if (HeapTupleIsValid(vardata.statsTuple) &&
				!vardata.freefunc)
				elog(ERROR, "no function provided to release variable stats with");
		}
		else
		{
			vardata.statsTuple = SearchSysCache3(STATRELATTINH,
												 ObjectIdGetDatum(relid),
												 Int16GetDatum(colnum),
												 BoolGetDatum(false));
			vardata.freefunc = ReleaseSysCache;
		}
	}

	if (HeapTupleIsValid(vardata.statsTuple))
	{
		Oid			sortop;
		AttStatsSlot sslot;

		sortop = get_opfamily_member(index->opfamily[0],
									 index->opcintype[0],
									 index->opcintype[0],
									 BTLessStrategyNumber);
		if (OidIsValid(sortop) &&
			get_attstatsslot(&sslot, vardata.statsTuple,
							 STATISTIC_KIND_CORRELATION, sortop,
							 ATTSTATSSLOT_NUMBERS))
		{
			double		varCorrelation;

			Assert(sslot.nnumbers == 1);
			varCorrelation = sslot.numbers[0];

			if (index->reverse_sort[0])
				varCorrelation = -varCorrelation;

			if (index->nkeycolumns > 1)
				costs.indexCorrelation = varCorrelation * 0.75;
			else
				costs.indexCorrelation = varCorrelation;

			free_attstatsslot(&sslot);
		}
	}

	ReleaseVariableStats(vardata);

	/*
	 * These out-params are cost_index()'s stack locals.  ASAN can report the
	 * stores below as writes to poisoned stack: PostgreSQL's
	 * sigsetjmp/longjmp error unwinding leaves stack shadow stale, so a
	 * reused caller stack slot trips a false stack-use-after-scope.  The
	 * writes are legitimate; unpoison first.  No-op in non-ASAN builds.
	 */
	ASAN_UNPOISON_MEMORY_REGION(indexStartupCost, sizeof(*indexStartupCost));
	ASAN_UNPOISON_MEMORY_REGION(indexTotalCost, sizeof(*indexTotalCost));
	ASAN_UNPOISON_MEMORY_REGION(indexSelectivity, sizeof(*indexSelectivity));
	ASAN_UNPOISON_MEMORY_REGION(indexCorrelation, sizeof(*indexCorrelation));
	ASAN_UNPOISON_MEMORY_REGION(indexPages, sizeof(*indexPages));

	*indexStartupCost = costs.indexStartupCost;
	*indexTotalCost = costs.indexTotalCost;
	*indexSelectivity = costs.indexSelectivity;
	*indexCorrelation = costs.indexCorrelation;
	*indexPages = costs.numIndexPages;
}

static void
validate_index_compress(const char *value)
{
	if (value)
		validate_compress(o_parse_compress(value), "Index");
}

static bytea *
orioledb_amoptions(Datum reloptions, bool validate)
{
	static bool relopts_set = false;
	static local_relopts relopts = {0};

	if (!relopts_set)
	{
		MemoryContext oldcxt;

		oldcxt = MemoryContextSwitchTo(TopMemoryContext);
		init_local_reloptions(&relopts, sizeof(OBTOptions));

		add_local_int_reloption(&relopts, "fillfactor",
								"Packs btree index pages only to "
								"this percentage",
								BTREE_DEFAULT_FILLFACTOR, BTREE_MIN_FILLFACTOR,
								100,
								offsetof(OBTOptions, bt_options) +
								offsetof(BTOptions, fillfactor));
		add_local_real_reloption(&relopts, "vacuum_cleanup_index_scale_factor",
								 "Deprecated B-Tree parameter.",
								 -1, 0.0, 1e10,
								 offsetof(OBTOptions, bt_options) +
								 offsetof(BTOptions,
										  vacuum_cleanup_index_scale_factor));
		add_local_bool_reloption(&relopts, "deduplicate_items",
								 "Enables \"deduplicate items\" feature for "
								 "this btree index",
								 false,
								 offsetof(OBTOptions, bt_options) +
								 offsetof(BTOptions, deduplicate_items));

		/* Options for orioledb tables */
		add_local_string_reloption(&relopts, "compress",
								   "Compression level of a particular index",
								   NULL, validate_index_compress, NULL,
								   offsetof(OBTOptions, compress_offset));
		add_local_bool_reloption(&relopts, "orioledb_index",
								 "Use orioledb own implementation of index",
								 true,
								 offsetof(OBTOptions, orioledb_index));
		MemoryContextSwitchTo(oldcxt);
		relopts_set = true;
	}

	return (bytea *) build_local_reloptions(&relopts, reloptions, validate);
}

static bool
orioledb_amproperty(Oid index_oid, int attno, IndexAMProperty prop,
					const char *propname, bool *res, bool *isnull)
{
	switch (prop)
	{
		case AMPROP_RETURNABLE:
			/* answer only for columns, not AM or whole index */
			if (attno == 0)
				return false;
			/* otherwise, btree can always return data */
			*res = true;
			return true;

		default:
			return false;		/* punt to generic code */
	}
}

static char *
orioledb_ambuildphasename(int64 phasenum)
{
	switch (phasenum)
	{
		case PROGRESS_CREATEIDX_SUBPHASE_INITIALIZE:
			return "initializing";
		case PROGRESS_BTREE_PHASE_INDEXBUILD_TABLESCAN:
			return "scanning table";
		case PROGRESS_BTREE_PHASE_PERFORMSORT_1:
			return "sorting live tuples";
		case PROGRESS_BTREE_PHASE_PERFORMSORT_2:
			return "sorting dead tuples";
		case PROGRESS_BTREE_PHASE_LEAF_LOAD:
			return "loading tuples in tree";
		default:
			return NULL;
	}
}

static bool
orioledb_amvalidate(Oid opclassoid)
{
	return true;
}

static void
orioledb_amadjustmembers(Oid opfamilyoid, Oid opclassoid, List *operators,
						 List *functions)
{
}

static IndexScanDesc
orioledb_ambeginscan(Relation rel, int nkeys, int norderbys)
{
	OScanState *o_scan;
	IndexScanDesc scan;
	ORelOids	oids;
	OIndexType	ix_type;
	OIndexDescr *index_descr;
	OTableDescr *descr;
	OIndexNumber ix_num;
	OBTOptions *options = (OBTOptions *) rel->rd_options;

	if (options && !options->orioledb_index)
	{
		return btbeginscan(rel, nkeys, norderbys);
	}

	o_scan = (OScanState *) palloc0(sizeof(OScanState));

	/* get the scan */
	scan = btbeginscan(rel, nkeys, norderbys);
	scan->xs_snapshot = NULL;
	o_scan->scandesc = *scan;
	pfree(scan);

	scan = &o_scan->scandesc;

	scan->parallel_scan = NULL;
	scan->xs_temp_snap = false;
	scan->xs_want_rowid = true;

	ORelOidsSetFromRel(oids, rel);
	ix_type = o_index_rel_get_ix_type(rel);
	index_descr = o_fetch_index_descr(oids, ix_type,
									  false, NULL);

	/*
	 * Under pg_upgrade's binary-upgrade restore the carried-over OrioleDB
	 * trees are migrated only after pg_upgrade finishes, so a relation
	 * created during the restore has no descriptor yet and holds no live
	 * data.  A scan over it must behave like the empty relation it currently
	 * is -- this is how a heap FK re-validation (RI_Initial_Check for ALTER
	 * TABLE ... ADD CONSTRAINT ... FOREIGN KEY) works against the
	 * not-yet-swapped files too. Return a scan that yields nothing instead of
	 * dereferencing a NULL descriptor.  Outside binary upgrade a missing
	 * descriptor is a real bug.
	 */
	if (index_descr == NULL && IsBinaryUpgrade)
	{
		o_scan->emptyScan = true;
		o_scan->cxt = AllocSetContextCreate(CurrentMemoryContext,
											"orioledb_cs plan data",
											ALLOCSET_DEFAULT_SIZES);
		return scan;
	}

	Assert(index_descr != NULL);
	descr = o_fetch_table_descr(index_descr->tableOids);
	Assert(descr != NULL);
	/* Find ix_num */
	for (ix_num = 0; ix_num < descr->nIndices; ix_num++)
	{
		OIndexDescr *index;

		index = descr->indices[ix_num];
		if (index->oids.reloid == rel->rd_rel->oid)
			break;
	}
	Assert(ix_num < descr->nIndices);
	o_scan->ixNum = ix_num;

	o_scan->cxt = AllocSetContextCreate(CurrentMemoryContext,
										"orioledb_cs plan data",
										ALLOCSET_DEFAULT_SIZES);
	return scan;
}

int
o_get_num_prefix_exact_keys(ScanKey scankey, int nscankeys)
{
	AttrNumber	prevAttr = 0;
	int			i;

	for (i = 0; i < nscankeys; i++)
	{
		if (scankey[i].sk_attno != prevAttr + 1 ||
			scankey[i].sk_strategy != BTEqualStrategyNumber)
			break;

		prevAttr = scankey[i].sk_attno;
	}
	return i;
}

int
o_adjust_num_prefix_exact_keys(BTScanOpaque so, int numPrefixExactKeys)
{
	int			adjusted = numPrefixExactKeys;

#if PG_VERSION_NUM >= 180000
	for (int i = 0; i < so->numArrayKeys; i++)
	{
		BTArrayKeyInfo *arrayKey = &so->arrayKeys[i];

		if (arrayKey->num_elems <= 0 && arrayKey->scan_key < adjusted)
			adjusted = arrayKey->scan_key;
	}
#endif

	return adjusted;
}

static void
orioledb_amrescan(IndexScanDesc scan, ScanKey scankey, int nscankeys,
				  ScanKey orderbys, int norderbys)
{
	OScanState *o_scan = (OScanState *) scan;
	OBTOptions *options = (OBTOptions *) scan->indexRelation->rd_options;

	if (options && !options->orioledb_index)
		return btrescan(scan, scankey, nscankeys, orderbys, norderbys);

	if (o_scan->iterator != NULL)
		btree_iterator_free(o_scan->iterator);
	MemoryContextReset(o_scan->cxt);
	o_scan->iterator = NULL;
	o_scan->curKeyRangeIsLoaded = false;
	o_scan->tupleValidNeeded = true;
	o_scan->numPrefixExactKeys = o_get_num_prefix_exact_keys(scankey, nscankeys);
	btrescan(scan, scankey, nscankeys, orderbys, norderbys);
}

static void
fill_hitup(IndexScanDesc scan, OTuple tuple, OTableDescr *descr,
		   CommitSeqNo tupleCsn, BTreeLocationHint *hint)
{
	TupleTableSlot *slot;

	scan->xs_hitupdesc = descr->tupdesc;
	slot = descr->oldTuple;
	tts_orioledb_store_tuple(slot, tuple, descr, tupleCsn, PrimaryIndexNumber, true, hint);
	if (!scan->xs_rowid.isnull)
	{
		/* free previously returned rowid */
		pfree(DatumGetPointer(scan->xs_rowid.value));
		scan->xs_rowid.isnull = true;
	}
	scan->xs_rowid.value = slot_getsysattr(slot, RowIdAttributeNumber, &scan->xs_rowid.isnull);
	if (scan->xs_hitup)
	{
		/* free previously returned tuple */
		pfree(scan->xs_hitup);
		scan->xs_hitup = NULL;
	}
	scan->xs_hitup = ExecCopySlotHeapTuple(slot);

	/*
	 * ExecCopySlotHeapTuple above produced an independent HeapTuple, and
	 * o_new_rowid() (called via slot_getsysattr) already palloc'd its own
	 * bytea, so neither xs_hitup nor xs_rowid retains a reference to the
	 * source tuple buffer.  Clear the slot immediately:
	 * tts_orioledb_store_tuple() above was called with shouldfree=true, so
	 * tts_orioledb_clear() now pfrees tuple.data.  Doing the clear at the end
	 * of fill_hitup() (rather than deferring to the next
	 * tts_orioledb_store_tuple()) is what makes shouldfree=true safe here —
	 * descr->oldTuple outlives es_query_cxt, so a stale owning pointer in the
	 * slot would dangle into a freed context across queries.
	 */
	ExecClearTuple(slot);
}

/* Search all duplicates with same original attrnum */
static inline void
search_next_dup_range(List *duplicates, int dup_range_lc_id, int *dup_range_start, int *dup_range_end)
{
	List	   *duplicate = NIL;
	ListCell   *dup_range_lc = NULL;
	int			dup_range_src_attnum = -1;

	*dup_range_start = -1;
	*dup_range_end = -1;
	do
	{
		if (dup_range_lc_id >= 0)
			dup_range_lc = list_nth_cell(duplicates, dup_range_lc_id);
		else
			dup_range_lc = NULL;

		if (dup_range_lc != NULL)
		{
			duplicate = (List *) lfirst(dup_range_lc);
			if (*dup_range_end < 0)
			{
				*dup_range_end = dup_range_lc_id;
				dup_range_src_attnum = linitial_int(duplicate);
			}
			else if (linitial_int(duplicate) != dup_range_src_attnum)
			{
				*dup_range_start = dup_range_lc_id + 1;
			}
		}
		else
		{
			*dup_range_start = dup_range_lc_id + 1;
		}
		dup_range_lc_id--;
	} while (*dup_range_start < 0);
}

bytea *
o_new_rowid(OIndexDescr *primary, TupleTableSlot *slot,
			Datum *rowid_values, bool *rowid_isnull,
			CommitSeqNo tupleCsn, BTreeLocationHint *hint)
{
	OTableSlot *oslot = (OTableSlot *) slot;
	Pointer		ptr;
	int			result_size,
				tuple_size = 0;
	bytea	   *rowid;

	if (primary->primaryIsCtid)
	{
		ORowIdAddendumCtid addCtid;

		addCtid.hint = *hint;
		addCtid.csn = tupleCsn;
		addCtid.version = oslot->version;

		/* Ctid primary key: give hint + tid as rowid */
		result_size = MAXALIGN(VARHDRSZ) +
			MAXALIGN(sizeof(ORowIdAddendumCtid)) +
			MAXALIGN(sizeof(ItemPointerData));
		if (primary->bridging)
			result_size += MAXALIGN(sizeof(ORowIdBridgeData));
		rowid = (bytea *) MemoryContextAllocZero(slot->tts_mcxt, result_size);
		SET_VARSIZE(rowid, result_size);
		ptr = (Pointer) rowid + MAXALIGN(VARHDRSZ);
		memcpy(ptr, &addCtid, sizeof(ORowIdAddendumCtid));
		ptr += MAXALIGN(sizeof(ORowIdAddendumCtid));
		memcpy(ptr, &slot->tts_tid, sizeof(ItemPointerData));
		ptr += MAXALIGN(sizeof(ItemPointerData));

		if (primary->bridging)
		{
			ORowIdBridgeData *bridgedData = (ORowIdBridgeData *) ptr;

			bridgedData->bridgeCtid = oslot->bridge_ctid;
			bridgedData->bridgeChanged = oslot->bridgeChanged;
		}
	}
	else
	{
		ORowIdAddendumNonCtid addNonCtid;
		OTuple		temp_tuple = {0};
		TupleDesc	pk_tupdesc = NULL;
		OTupleFixedFormatSpec *pk_spec = NULL;

		/*
		 * General-case primary key: prepend tuple with maxaligned hint.
		 */

		result_size = MAXALIGN(VARHDRSZ) + MAXALIGN(sizeof(ORowIdAddendumNonCtid));
		if (primary->bridging)
			result_size += MAXALIGN(sizeof(ItemPointerData));

		pk_tupdesc = primary->nonLeafTupdesc;
		pk_spec = &primary->nonLeafSpec;

		tuple_size = o_new_tuple_size(pk_tupdesc, pk_spec, NULL, NULL, oslot->version,
									  rowid_values, rowid_isnull, NULL);
		result_size += MAXALIGN(tuple_size);

		rowid = (bytea *) MemoryContextAllocZero(slot->tts_mcxt, result_size);
		SET_VARSIZE(rowid, result_size);
		ptr = (Pointer) rowid + MAXALIGN(VARHDRSZ);
		if (primary->bridging)
		{
			ORowIdBridgeData *bridgedData = (ORowIdBridgeData *) (ptr + MAXALIGN(sizeof(ORowIdAddendumNonCtid)));

			bridgedData->bridgeCtid = oslot->bridge_ctid;
			bridgedData->bridgeChanged = oslot->bridgeChanged;
		}

		temp_tuple.data = ptr + MAXALIGN(sizeof(ORowIdAddendumNonCtid));
		if (primary->bridging)
			temp_tuple.data += MAXALIGN(sizeof(ORowIdBridgeData));
		o_tuple_fill(pk_tupdesc, pk_spec,
					 &temp_tuple, tuple_size, NULL, NULL, oslot->version, rowid_values, rowid_isnull, NULL);

		addNonCtid.hint = *hint;
		addNonCtid.flags = temp_tuple.formatFlags;
		addNonCtid.csn = tupleCsn;

		memcpy(ptr, &addNonCtid, sizeof(ORowIdAddendumNonCtid));
	}

	return rowid;
}


/* TODO: Rewrite */
static void
fill_itup(IndexScanDesc scan, OTuple tuple, OTableDescr *descr,
		  CommitSeqNo tupleCsn, BTreeLocationHint *hint)
{
	OScanState *o_scan = (OScanState *) scan;
	TupleTableSlot *slot;
	bytea	   *rowid;
	OIndexDescr *index_descr = descr->indices[o_scan->ixNum];
	Datum	   *rowid_values = NULL;
	bool	   *rowid_isnull = NULL;
	Datum		temp_rowid_values[2 * INDEX_MAX_KEYS];
	bool		temp_rowid_isnull[2 * INDEX_MAX_KEYS];

	slot = index_descr->index_slot;
	tts_orioledb_store_tuple(slot, tuple, descr, tupleCsn, o_scan->ixNum, true, hint);
	slot_getallattrs(slot);

	/*
	 * moving values from duplicate field places that will be filled during
	 * index_form_tuple
	 */
	if (index_descr->duplicates != NIL)
	{
		int			lc_id = 0;
		ListCell   *lc = NULL;
		List	   *duplicate = NIL;
		int			i;
		int			cur_attr;
		int			ctid_off = index_descr->primaryIsCtid ? 1 : 0;
		int			dup_range_start = -1;
		int			dup_range_end = -1;
		int			dup_range_diff = -1;

		lc_id = list_length(index_descr->duplicates) - 1;

		search_next_dup_range(index_descr->duplicates, lc_id, &dup_range_start, &dup_range_end);
		lc = list_nth_cell(index_descr->duplicates, dup_range_end);
		Assert(lc != NULL);
		duplicate = (List *) lfirst(lc);
		dup_range_diff = dup_range_end - dup_range_start + 1;

		lc = list_nth_cell(index_descr->duplicates, lc_id);
		Assert(lc != NULL);
		duplicate = (List *) lfirst(lc);

		cur_attr = index_descr->leafTupdesc->natts - 1 - ctid_off;
		for (i = index_descr->itupdesc->natts - 1; i >= 0; i--)
		{
			if (duplicate != NIL &&
				i >= linitial_int(duplicate) + dup_range_start &&
				i <= linitial_int(duplicate) + dup_range_start - 1 + dup_range_diff)
			{
				slot->tts_values[i] = 0;
				slot->tts_isnull[i] = true;
			}
			else
			{
				if (duplicate != NIL && i == linitial_int(duplicate) + dup_range_start - 1)
				{
					lc_id = dup_range_start - 1;

					if (lc_id >= 0)
					{
						search_next_dup_range(index_descr->duplicates, lc_id, &dup_range_start, &dup_range_end);
						lc = list_nth_cell(index_descr->duplicates, dup_range_end);
						Assert(lc != NULL);
						duplicate = (List *) lfirst(lc);
						dup_range_diff = dup_range_end - dup_range_start + 1;
					}
					else
					{
						lc = NULL;
						duplicate = NIL;
					}
				}
				slot->tts_values[i] = slot->tts_values[cur_attr];
				slot->tts_isnull[i] = slot->tts_isnull[cur_attr];
				cur_attr--;
			}
		}
	}

	if (!index_descr->primaryIsCtid)
	{
		int			i;

		/*
		 * Amount of index fields checked in o_define_index_validate
		 */
		for (i = 0; i < index_descr->nPrimaryFields; i++)
		{
			AttrNumber	attnum = index_descr->primaryFieldsAttnums[i] - 1;

			temp_rowid_values[i] = slot->tts_values[attnum];
			temp_rowid_isnull[i] = slot->tts_isnull[attnum];
		}

		/*
		 * primaryFieldsAttnums covers PK key columns only (see
		 * add_index_fields(fillPrimary=true), nFields = nkeyfields), but
		 * o_new_rowid() formats the rowid against primary->nonLeafTupdesc
		 * whose natts is nkeyfields + nIncludedFields when the PK has INCLUDE
		 * columns.  Those INCLUDE columns aren't part of the secondary's leaf
		 * either, so we have no value to plug in -- and refind only matches
		 * against the key columns anyway.  Fill the tail of
		 * temp_rowid_isnull[] with `true`s so that o_new_tuple_size doesn't
		 * read uninitialised memory while computing the rowid tuple's null
		 * bitmap.
		 */
		for (; i < GET_PRIMARY(descr)->nonLeafTupdesc->natts; i++)
		{
			temp_rowid_values[i] = (Datum) 0;
			temp_rowid_isnull[i] = true;
		}

		if (o_scan->ixNum == PrimaryIndexNumber)
		{
			rowid_values = slot->tts_values;
			rowid_isnull = slot->tts_isnull;
		}
		else
		{
			rowid_values = temp_rowid_values;
			rowid_isnull = temp_rowid_isnull;
		}
	}

	rowid = o_new_rowid(GET_PRIMARY(descr), slot,
						rowid_values, rowid_isnull, tupleCsn, hint);

	if (!scan->xs_rowid.isnull)
	{
		/* free previously returned rowid */
		pfree(DatumGetPointer(scan->xs_rowid.value));
		scan->xs_rowid.isnull = true;
	}
	scan->xs_rowid.isnull = false;
	scan->xs_rowid.value = PointerGetDatum(rowid);

	if (scan->xs_itup)
	{
		/* free previously returned tuple */
		pfree(scan->xs_itup);
		scan->xs_itup = NULL;
	}

	/*--
	 * OrioleDB's internal itupdesc already matches the planner-side
	 * indextlist layout in both column count and column order:
	 *
	 *   itupdesc = [non-duplicate secondary key cols
	 *               | non-duplicate INCLUDE cols
	 *               | duplicate cols (refilled from their source columns)
	 *               | extra PK key cols not already in the secondary],
	 *
	 *   planner indextlist = rd_att (all declared cols, including dups)
	 *                       + (when has_primary, PK key cols not in
	 *                          rd_att.indexkeys, added by
	 *                          set_plain_rel_pathlist_hook()).
	 *
	 * Their natts agree because the duplicate slots in itupdesc account
	 * for exactly the same columns as the duplicates inside rd_att, and
	 * because scan.c's hook only adds PK *key* cols (matching the
	 * !primaryIsCtid path that populates the PK tail of itupdesc).  The
	 * duplicate-slot rearrangement done by the block right above this
	 * comment leaves slot->tts_values in itupdesc order, so we hand the
	 * pair directly to index_form_tuple.
	 */
	scan->xs_itupdesc = index_descr->itupdesc;
	scan->xs_itup = index_form_tuple(index_descr->itupdesc,
									 slot->tts_values,
									 slot->tts_isnull);

	ItemPointerCopy(&slot->tts_tid, &scan->xs_itup->t_tid);

	/*
	 * index_form_tuple above produced an independent IndexTuple by copying
	 * each Datum from slot->tts_values (varlenas are deep-copied by
	 * heap_compute_data_size/heap_fill_tuple), and o_new_rowid() palloc'd its
	 * own bytea for xs_rowid.  Neither holds a reference to the source tuple
	 * buffer.  Clear the slot immediately: tts_orioledb_store_tuple() above
	 * was called with shouldfree=true, so tts_orioledb_clear() now pfrees
	 * tuple.data.  Doing the clear at the end of fill_itup() (rather than
	 * deferring to the next tts_orioledb_store_tuple()) is what makes
	 * shouldfree=true safe here — index_descr->index_slot outlives
	 * es_query_cxt, so a stale owning pointer in the slot would dangle into a
	 * freed context across queries.
	 */
	ExecClearTuple(slot);
}


static bool
orioledb_amgettuple(IndexScanDesc scan, ScanDirection dir)
{
	bool		res;
	OScanState *o_scan = (OScanState *) scan;
	OTableDescr *descr;
	OTuple		tuple;
	bool		scan_primary;
	MemoryContext tupleCxt = CurrentMemoryContext;
	BTreeLocationHint hint = {OInvalidInMemoryBlkno, 0};
	CommitSeqNo csn;
	OBTOptions *options = (OBTOptions *) scan->indexRelation->rd_options;

	if (options && !options->orioledb_index)
	{
		return btgettuple(scan, dir);
	}

	/* Binary-upgrade restore: carried-over relation has no data yet. */
	if (o_scan->emptyScan)
		return false;

	o_scan->scanDir = dir;

	if (scan->xs_snapshot->snapshot_type == SNAPSHOT_DIRTY)
		o_scan->oSnapshot = o_in_progress_snapshot;
	else if (scan->xs_snapshot->snapshot_type == SNAPSHOT_NON_VACUUMABLE)
		o_scan->oSnapshot = o_non_deleted_snapshot;
	else
		O_LOAD_SNAPSHOT(&o_scan->oSnapshot, scan->xs_snapshot);

	/* btree indexes are never lossy */
	scan->xs_recheck = false;

	descr = relation_get_descr(scan->heapRelation);
	scan_primary = o_scan->ixNum == PrimaryIndexNumber || !scan->xs_want_itup;
	tuple = o_index_scan_getnext(descr, o_scan, &csn, scan_primary,
								 tupleCxt, &hint);

	if (O_TUPLE_IS_NULL(tuple))
	{
		if (!scan->xs_rowid.isnull)
		{
			/* free previously returned rowid */
			pfree(DatumGetPointer(scan->xs_rowid.value));
			scan->xs_rowid.isnull = true;
		}
		if (scan->xs_itup)
		{
			/* free previously returned tuple */
			pfree(scan->xs_itup);
			scan->xs_itup = NULL;
		}
		if (scan->xs_hitup)
		{
			/* free previously returned tuple */
			pfree(scan->xs_hitup);
			scan->xs_hitup = NULL;
		}
		scan->xs_rowid.isnull = true;
		res = false;
	}
	else
	{
		if (scan->xs_want_itup)
			fill_itup(scan, tuple, descr, csn, &hint);
		else
			fill_hitup(scan, tuple, descr, csn, &hint);
		res = true;
	}
	return res;
}

static int64
orioledb_amgetbitmap(IndexScanDesc scan, TIDBitmap *tbm)
{
	OBTOptions *options = (OBTOptions *) scan->indexRelation->rd_options;

	if (options && !options->orioledb_index)
		return btgetbitmap(scan, tbm);
	return 0;
}

static void
orioledb_amendscan(IndexScanDesc scan)
{
	OScanState *o_scan = (OScanState *) scan;
	OBTOptions *options = (OBTOptions *) scan->indexRelation->rd_options;

	if (options && !options->orioledb_index)
		return btendscan(scan);

	STOPEVENT(STOPEVENT_SCAN_END, NULL);

	if (o_scan->iterator != NULL)
		btree_iterator_free(o_scan->iterator);
	MemoryContextDelete(o_scan->cxt);
}

static Size
#if PG_VERSION_NUM >= 180000
orioledb_amestimateparallelscan(Relation indexRelation, int nkeys, int norderbys)
#elif PG_VERSION_NUM >= 170000
orioledb_amestimateparallelscan(int nkeys, int norderbys)
#else
orioledb_amestimateparallelscan(void)
#endif
{
	return sizeof(uint8);
}

static void
orioledb_aminitparallelscan(void *target)
{
}

static void
orioledb_amparallelrescan(IndexScanDesc scan)
{
}

static BlockNumber
orioledb_amnblocks(Relation indexRelation, ForkNumber forkNum)
{
	OIndexDescr *indexDescr;
	ORelOids	idxOids;
	bool		found;

	if (oIndexDescrHash == NULL)
		return InvalidBlockNumber;

	ORelOidsSetFromRel(idxOids, indexRelation);
	indexDescr = hash_search(oIndexDescrHash, &idxOids, HASH_FIND, &found);
	if (found && OMetaPageIsValid(&indexDescr->desc))
		return TREE_NUM_LEAF_PAGES(&indexDescr->desc);

	return InvalidBlockNumber;
}

static IndexAmRoutine *
find_bridged_am(Relation index)
{
	IndexAmRoutine *amroutine = NULL;
	ListCell   *lc;

	foreach(lc, bridged_ams)
	{
		BridgedIndexAmRoutine *bridged = lfirst(lc);

		if (bridged->amhandler == index->rd_amhandler)
		{
			amroutine = bridged->original_routine;
			break;
		}
	}

	return amroutine;
}

static IndexBuildResult *
bridged_ambuild(Relation heap, Relation index, IndexInfo *indexInfo)
{
	IndexBuildResult *result;
	OTableDescr *descr;

	descr = relation_get_descr(heap);

	/*
	 * During rewrite we are ignoring first ambuild, because we need descr to
	 * exist in orioledb_index_build_range_scan, but descr for table created
	 * later. So we performing new reindex_index in redefine_indices after
	 * descr created.
	 */
	if (descr == NULL)
	{
		result = (IndexBuildResult *) palloc(sizeof(IndexBuildResult));

		result->heap_tuples = 0.0;
		result->index_tuples = 0.0;

		return result;
	}
	else
	{
		IndexAmRoutine *amroutine = find_bridged_am(index);

		Assert(amroutine != NULL);

		result = amroutine->ambuild(heap, index, indexInfo);
		if (indexInfo->ii_Concurrent)
			bridged_concurrent_build_done(heap);
		return result;
	}
}

static bool
bridged_aminsert(Relation rel, Datum *values, bool *isnull,
				 Datum tupleid, Relation heapRel,
				 IndexUniqueCheck checkUnique,
				 bool indexUnchanged,
				 IndexInfo *indexInfo)
{
	ORelOids	oids;
	OTableDescr *descr;
	bytea	   *rowid;
	Pointer		p;
	IndexAmRoutine *amroutine = NULL;
	ORowIdBridgeData *bridgeData;

	ORelOidsSetFromRel(oids, heapRel);

	descr = o_fetch_table_descr(oids);
	Assert(descr != NULL);

	rowid = DatumGetByteaP(tupleid);
	p = (Pointer) rowid + MAXALIGN(VARHDRSZ);

	if (!GET_PRIMARY(descr)->primaryIsCtid)
	{
		p += MAXALIGN(sizeof(ORowIdAddendumNonCtid));
		bridgeData = (ORowIdBridgeData *) p;
	}
	else
	{
		p += MAXALIGN(sizeof(ORowIdAddendumCtid));
		p += MAXALIGN(sizeof(ItemPointerData));
		bridgeData = (ORowIdBridgeData *) p;
	}

	if (!bridgeData->bridgeChanged)
		return true;

	tupleid = PointerGetDatum(&bridgeData->bridgeCtid);

	amroutine = find_bridged_am(rel);

	Assert(amroutine != NULL);

	if (amroutine->aminsertextended)
		return amroutine->aminsertextended(rel, values, isnull, tupleid,
										   heapRel, checkUnique,
										   indexUnchanged, indexInfo);

	return amroutine->aminsert(rel, values, isnull,
							   DatumGetItemPointer(tupleid), heapRel,
							   checkUnique, indexUnchanged, indexInfo);
}

/*
 * Insert an entry for the row with the given bridge ctid into a bridged
 * index, whatever the executor would have decided about it.
 */
bool
o_bridged_index_insert(Relation index, Datum *values, bool *isnull,
					   ItemPointer bridgeCtid, Relation heapRel,
					   IndexUniqueCheck checkUnique, IndexInfo *indexInfo)
{
	Datum		tupleid = ItemPointerGetDatum(bridgeCtid);
	IndexAmRoutine *amroutine;

	if (index->rd_rel->relam == BTREE_AM_OID)
		return btinsert(index, values, isnull, tupleid, heapRel,
						checkUnique, false, indexInfo);

	amroutine = find_bridged_am(index);
	Assert(amroutine != NULL);

	if (amroutine->aminsertextended)
		return amroutine->aminsertextended(index, values, isnull, tupleid,
										   heapRel, checkUnique, false,
										   indexInfo);

	return amroutine->aminsert(index, values, isnull, bridgeCtid, heapRel,
							   checkUnique, false, indexInfo);
}

static IndexScanDesc
bridged_ambeginscan(Relation rel, int nkeys, int norderbys)
{
	IndexAmRoutine *amroutine = find_bridged_am(rel);

	Assert(amroutine != NULL);

	return amroutine->ambeginscan(rel, nkeys, norderbys);
}
