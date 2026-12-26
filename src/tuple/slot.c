/*-------------------------------------------------------------------------
 *
 * slot.c
 * 		Routines for orioledb tuple slot implementation
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/tuple/slot.c
 *
 *-------------------------------------------------------------------------
 */
#include "c.h"
#include "postgres.h"

#include "orioledb.h"

#include "btree/btree.h"
#include "tableam/toast.h"
#include "tuple/toast.h"
#include "tuple/slot.h"

#include "access/detoast.h"
#include "access/toast_internals.h"
#include "catalog/heap.h"
#include "catalog/pg_type_d.h"
#include "storage/itemptr.h"
#include "utils/expandeddatum.h"
#include "utils/datum.h"
#include "utils/lsyscache.h"

#include "nodes/nodeFuncs.h"

static void tts_orioledb_init_reader(TupleTableSlot *slot);
static void tts_orioledb_get_index_values(TupleTableSlot *slot,
										  OIndexDescr *idx, Datum *values,
										  bool *isnull, bool leaf);

static void
tts_orioledb_init(TupleTableSlot *slot)
{
	OTableSlot *oslot = (OTableSlot *) slot;

	oslot->data = NULL;
	O_TUPLE_SET_NULL(oslot->tuple);
	oslot->descr = NULL;
	oslot->rowid = NULL;
	oslot->to_toast = NULL;
	oslot->version = 0;
	oslot->hint.blkno = OInvalidInMemoryBlkno;
	oslot->hint.pageChangeCount = 0;
	oslot->isfilled = NULL;
	oslot->isfilledLen = 0;
}

static void
tts_orioledb_release(TupleTableSlot *slot)
{
	OTableSlot *oslot = (OTableSlot *) slot;

	if (oslot->to_toast)
		pfree(oslot->to_toast);
	if (oslot->isfilled)
	{
		pfree(oslot->isfilled);
		oslot->isfilled = NULL;
		oslot->isfilledLen = 0;
	}
}

static void
tts_orioledb_clear(TupleTableSlot *slot)
{
	OTableSlot *oslot = (OTableSlot *) slot;

	if (unlikely(TTS_SHOULDFREE(slot)))
	{
		if (!O_TUPLE_IS_NULL(oslot->tuple))
			pfree(oslot->tuple.data);
		if (oslot->data)
			pfree(oslot->data);
		slot->tts_flags &= ~TTS_FLAG_SHOULDFREE;
	}

	if (oslot->to_toast)
	{
		int			i,
					natts = slot->tts_tupleDescriptor->natts;

		Assert(oslot->vfree);
		for (i = 0; i < natts; i++)
		{
			if (oslot->detoasted[i])
			{
				pfree(DatumGetPointer(oslot->detoasted[i]));
				oslot->detoasted[i] = (Datum) 0;
			}
			if (oslot->vfree[i])
				pfree(DatumGetPointer(slot->tts_values[i]));
		}
		memset(oslot->vfree, 0, natts * sizeof(bool));
		memset(oslot->to_toast, ORIOLEDB_TO_TOAST_OFF, natts * sizeof(bool));
	}

	oslot->data = NULL;
	O_TUPLE_SET_NULL(oslot->tuple);
	if (oslot->rowid)
	{
		pfree(oslot->rowid);
		oslot->rowid = NULL;
	}
	oslot->descr = NULL;
	oslot->hint.blkno = OInvalidInMemoryBlkno;
	oslot->hint.pageChangeCount = 0;

	slot->tts_nvalid = 0;
	slot->tts_flags |= TTS_FLAG_EMPTY;
	ItemPointerSetInvalid(&slot->tts_tid);
}

OTuple
tts_orioledb_make_key(TupleTableSlot *slot, OTableDescr *descr)
{
	OIndexDescr *id = GET_PRIMARY(descr);
	Datum		key[INDEX_MAX_KEYS];
	bool		isnull[INDEX_MAX_KEYS] = {false};
	int			i,
				ctid_off = id->primaryIsCtid ? 1 : 0;
	OTuple		result;

	for (i = 0; i < id->nonLeafTupdesc->natts; i++)
	{
		int			attnum = id->tableAttnums[i];

		if (attnum == 1 && ctid_off == 1)
		{
			key[i] = PointerGetDatum(&slot->tts_tid);
			isnull[i] = false;
		}
		else
		{
			int			attindex = attnum - 1 - ctid_off;
#ifdef USE_ASSERT_CHECKING
			/* PK attributes shouldn't be external or compressed */
			Form_pg_attribute att;

			att = TupleDescAttr(slot->tts_tupleDescriptor,
								attnum - 1 - ctid_off);
			if (!slot->tts_isnull[attindex] && att->attlen < 0)
			{
				Assert(!VARATT_IS_EXTERNAL(DatumGetPointer(slot->tts_values[attindex])));
				Assert(!VARATT_IS_COMPRESSED(DatumGetPointer(slot->tts_values[attindex])));
			}
#endif
			key[i] = slot->tts_values[attindex];
			isnull[i] = slot->tts_isnull[attindex];
		}
	}

	result = o_form_tuple(id->nonLeafTupdesc, &id->nonLeafSpec,
						  ((OTableSlot *) slot)->version, key, isnull,
						  NULL);
	return result;
}

static OTuple
make_key_from_secondary_slot(TupleTableSlot *slot, OIndexDescr *idx, OTableDescr *descr)
{
	Datum		key[INDEX_MAX_KEYS];
	bool		isnull[INDEX_MAX_KEYS] = {false};
	int			i;
	OTuple		result;

	for (i = 0; i < idx->nPrimaryFields; i++)
	{
		int			pk_attnum = idx->primaryFieldsAttnums[i];
		int			attindex = pk_attnum - 1;

#ifdef USE_ASSERT_CHECKING
		/* PK attributes shouldn't be external or compressed */
		Form_pg_attribute att;

		att = TupleDescAttr(slot->tts_tupleDescriptor, pk_attnum - 1);
		if (!slot->tts_isnull[attindex] && att->attlen < 0)
		{
			Assert(!VARATT_IS_EXTERNAL(DatumGetPointer(slot->tts_values[attindex])));
			Assert(!VARATT_IS_COMPRESSED(DatumGetPointer(slot->tts_values[attindex])));
		}
#endif
		key[i] = slot->tts_values[attindex];
		isnull[i] = slot->tts_isnull[attindex];
	}

	result = o_form_tuple(GET_PRIMARY(descr)->nonLeafTupdesc, &GET_PRIMARY(descr)->nonLeafSpec,
						  ((OTableSlot *) slot)->version, key, isnull, NULL);
	return result;
}

static void
alloc_to_toast_vfree_detoasted(TupleTableSlot *slot)
{
	OTableSlot *oslot = (OTableSlot *) slot;
	int			totalNatts = slot->tts_tupleDescriptor->natts;

	Assert(!oslot->to_toast && !oslot->vfree);
	oslot->to_toast = MemoryContextAllocZero(slot->tts_mcxt,
											 MAXALIGN(sizeof(bool) * totalNatts * 2) +
											 sizeof(Datum) * totalNatts);
	oslot->vfree = (bool *) (oslot->to_toast + totalNatts);
	oslot->detoasted = (Datum *) ((Pointer) oslot->to_toast + MAXALIGN(sizeof(char) * totalNatts + sizeof(bool) * totalNatts));
}

/*
 * This function is designed to populate the attributes of a tuple table slot
 * from an OrioleDB tuple.  It selectively retrieves attributes based on
 * the provided number of attributes (__natts) and updates the slot's values
 * and null flags accordingly.
 */
static void
tts_orioledb_deform(TupleTableSlot *slot, int __natts)
{
	/*
	 * Cast the generic TupleTableSlot to an OTableSlot for OrioleDB specific
	 * operations.
	 */
	OTableSlot *oslot = (OTableSlot *) slot;

	/* Declaration of variables used throughout the function. */
	int			natts,
				attnum,
				ctid_off = 0;
	OTableDescr *descr = oslot->descr;	/* Descriptor for the table. */
	Datum	   *values = slot->tts_values;	/* Array to store attribute
											 * values. */
	bool	   *isnull = slot->tts_isnull;	/* Array to store null flags for
											 * attributes. */
	bool		hastoast = false;	/* Flag to indicate presence of TOASTed
									 * attributes. */
	OIndexDescr *idx;
	bool		index_order;
	int			cur_tbl_attnum = 0;
	bool	   *isfilled = NULL;
	bool		directMapping;

	/*
	 * Early return if the requested number of attributes is already valid or
	 * the tuple is null.
	 */
	if (__natts <= slot->tts_nvalid || O_TUPLE_IS_NULL(oslot->tuple))
		return;

	/* Ensure the descriptor is not NULL. */
	Assert(descr);
	if (oslot->ixnum == BridgeIndexNumber)
		idx = descr->bridge;
	else
		idx = descr->indices[oslot->ixnum];

	/* Determine if the attributes should be fetched in index order. */
	index_order = slot->tts_tupleDescriptor->tdtypeid == RECORDOID;
	if (oslot->ixnum == PrimaryIndexNumber)
		index_order = index_order &&
			slot->tts_tupleDescriptor->natts == idx->nFields;

	/*
	 * Ensure that if there are valid attributes, the slot is for the primary
	 * index.
	 */
	Assert(slot->tts_nvalid == 0 || oslot->ixnum == PrimaryIndexNumber);

	/*
	 * Determine the offset of the attributes due to the possible presence of
	 * ctid column.
	 */
	if (GET_PRIMARY(descr)->primaryIsCtid && oslot->ixnum == PrimaryIndexNumber)
		ctid_off++;

	/*
	 * Determine the offset of the attributes due to the possible presence of
	 * index_bridging_ctid column.
	 */
	if (GET_PRIMARY(descr)->bridging && oslot->ixnum == PrimaryIndexNumber)
		ctid_off++;

	/*
	 * Determine the number of attributes to process based on the index type
	 * and the order of attributes.
	 */
	if (oslot->ixnum == PrimaryIndexNumber && oslot->leafTuple)
	{
		if (index_order)
		{
			/*
			 * The attributes are stored in the index order.  So fetch all the
			 * attributes at once.
			 */
			natts = descr->tupdesc->natts;
		}
		else
		{
			natts = Min(__natts, descr->tupdesc->natts);
		}
	}
	else
	{
		/*
		 * For secondary indexes, the attributes are also stored in the index
		 * order.  So fetch all the attributes at once.
		 */
		natts = oslot->state.desc->natts;
	}

	/*
	 * Fast path for a fixed-format secondary index tuple read in index order.
	 * o_tuple_fill() sets O_TUPLE_FLAGS_FIXED_FORMAT only if all the
	 * attributes are fixed-length and non-NULL, so the offsets are a running
	 * sum and there are no NULLs or TOAST pointers to check.
	 *
	 * The flag covers leafSpec.natts attributes, while the loop below reads
	 * natts of them, so check that they agree.
	 */
	if ((oslot->tuple.formatFlags & O_TUPLE_FLAGS_FIXED_FORMAT) &&
		index_order &&
		oslot->leafTuple &&
		oslot->ixnum != PrimaryIndexNumber &&
		oslot->ixnum != BridgeIndexNumber &&
		natts == idx->leafSpec.natts &&
		slot->tts_nvalid == 0 &&
		oslot->state.attnum == 0)
	{
		TupleDesc	leafTupdesc = idx->leafTupdesc;
		char	   *tp = oslot->state.tp;
		uint32		off = 0;
		int			nvalues = natts;

		/*
		 * Skip the trailing ctid: it's not a table column, and
		 * tts_orioledb_init_reader() has already set tts_tid from it.
		 */
		if (GET_PRIMARY(descr)->primaryIsCtid)
			nvalues--;

		for (attnum = 0; attnum < nvalues; attnum++)
		{
			OTupleAttrCompact *att = OTupleDescAttrFast(leafTupdesc, attnum);

			Assert(att->attlen > 0);
			off = o_att_align_nominal(att, off);
			values[attnum] = fetchatt(att, tp + off);
			isnull[attnum] = false;
			off += att->attlen;
		}

		slot->tts_nvalid = nvalues;
		return;
	}

	/*
	 * The same for a primary leaf tuple read in table order: its attributes
	 * are the table's one for one when there is no ctid ahead of them.  All
	 * of them are taken apart at once, as above, so that no later call needs
	 * the reader this one leaves where it was; that takes a tuple holding
	 * every column of the table.
	 */
	if ((oslot->tuple.formatFlags & O_TUPLE_FLAGS_FIXED_FORMAT) &&
		!index_order &&
		oslot->leafTuple &&
		oslot->ixnum == PrimaryIndexNumber &&
		ctid_off == 0 &&
		slot->tts_nvalid == 0 &&
		oslot->state.attnum == 0 &&
		descr->tupdesc->natts == idx->leafSpec.natts &&
		slot->tts_tupleDescriptor->natts == idx->leafSpec.natts)
	{
		TupleDesc	leafTupdesc = idx->leafTupdesc;
		char	   *tp = oslot->state.tp;
		uint32		off = 0;

		natts = idx->leafSpec.natts;
		for (attnum = 0; attnum < natts; attnum++)
		{
			OTupleAttrCompact *att = OTupleDescAttrFast(leafTupdesc, attnum);

			Assert(att->attlen > 0);
			off = o_att_align_nominal(att, off);
			values[attnum] = fetchatt(att, tp + off);
			isnull[attnum] = false;
			off += att->attlen;
		}

		slot->tts_nvalid = natts;
		return;
	}

	/*
	 * A leaf tuple of the primary index, read in table order, maps position
	 * for position onto the slot: attribute i of the tuple is attribute i of
	 * the result.  That is the ordinary case, and knowing it up front keeps
	 * the mapping decisions out of the loop -- and, because every attribute
	 * from tts_nvalid up is then filled in turn, removes the need to track
	 * which ones were.
	 */
	directMapping = (oslot->ixnum == PrimaryIndexNumber &&
					 oslot->leafTuple &&
					 !index_order &&
					 ctid_off == 0 &&
					 idx->duplicates == NIL);

	/*
	 * With the mapping direct, take the attributes apart in one tight loop,
	 * as heap's slot_deform_heap_tuple() does, instead of a call per
	 * attribute into the generic reader.  It keeps the reader state exactly
	 * as o_tuple_read_next_field() would, so it can stop anywhere and leave
	 * the rest to the loop below: at a TOAST pointer, which needs the primary
	 * key to resolve, and past the attributes the tuple holds.
	 */
	if (directMapping && oslot->state.attnum == slot->tts_nvalid)
	{
		OTupleReaderState *state = &oslot->state;
		int			limit = Min(natts, (int) state->natts);

		for (attnum = slot->tts_nvalid; attnum < limit; attnum++)
		{
			OTupleAttrCompact *att = OTupleDescAttrFast(state->desc, attnum);
			uint32		off;
			char	   *p;

			if (state->hasnulls && att_isnull(attnum, state->bp))
			{
				values[attnum] = (Datum) 0;
				isnull[attnum] = true;
				state->slow = true;
				state->attnum++;
				continue;
			}

			if (!state->slow && att->attcacheoff >= 0)
				off = att->attcacheoff;
			else if (att->attlen == -1)
			{
				if (!state->slow &&
					state->off == o_att_align_nominal(att, state->off))
				{
					att->attcacheoff = state->off;
					off = state->off;
				}
				else
				{
					off = o_att_align_pointer(att, state->off, -1,
											  state->tp + state->off);
					state->slow = true;
				}
			}
			else
			{
				off = o_att_align_nominal(att, state->off);
				if (!state->slow)
					att->attcacheoff = off;
			}

			p = state->tp + off;
			if (att->attlen < 0 && IS_TOAST_POINTER(p))
				break;

			state->off = att_addlength_pointer(off, att->attlen, p);
			if (att->attlen <= 0)
				state->slow = true;
			state->attnum++;

			values[attnum] = fetchatt(att, p);
			isnull[attnum] = false;
		}
		slot->tts_nvalid = attnum;
		if (attnum >= natts)
			return;
	}

	if (!directMapping)
	{
		int			needed = Max(natts, __natts);

		if (oslot->isfilledLen < needed)
		{
			if (oslot->isfilled)
				pfree(oslot->isfilled);
			oslot->isfilled = MemoryContextAlloc(slot->tts_mcxt,
												 sizeof(bool) * needed);
			oslot->isfilledLen = needed;
		}
		isfilled = oslot->isfilled;
		memset(isfilled, 0, sizeof(bool) * needed);
	}

	/* Iterate over the attributes to populate values and null flags. */
	for (attnum = slot->tts_nvalid; attnum < natts; attnum++)
	{
		Form_pg_attribute thisatt;
		int			res_attnum = 0;

		if (directMapping)
		{
			res_attnum = attnum;
		}

		/*
		 * Determine the result attribute number based on the index type and
		 * the order of attributes.
		 */
		else if (oslot->ixnum == PrimaryIndexNumber)
		{
			if (index_order)
			{
				if (cur_tbl_attnum >= idx->nFields ||
					attnum != idx->pk_tbl_field_map[cur_tbl_attnum].key)
					res_attnum = -2;
				else
				{
					res_attnum = idx->pk_tbl_field_map[cur_tbl_attnum].value;
					cur_tbl_attnum++;
				}
			}
			else
			{
				/*
				 * Map leaf position to table column position using
				 * tableAttnums.  For normal tables where index order matches
				 * table order this is identity.  For attached partitions with
				 * reordered columns, this correctly remaps to the right table
				 * column.
				 *
				 * tableAttnums values are 1-based and offset by +2 for
				 * ctid-based PKs or +1 otherwise (see o_index_fill_descr).
				 */
				res_attnum = (oslot->leafTuple) ? attnum : (idx->tableAttnums[attnum] - (idx->primaryIsCtid ? 2 : 1));
			}
		}
		else if (index_order)
		{
			if (GET_PRIMARY(descr)->primaryIsCtid && attnum == natts - 1)
				res_attnum = -1;
			else
				res_attnum = attnum;
		}
		else
		{
			Assert(false);
		}

		/* Ensure the result attribute number is valid. */
		Assert(res_attnum >= -2);
		if (res_attnum >= 0)
		{
			if (oslot->ixnum == BridgeIndexNumber && attnum == 0)
			{
				/*
				 * first bridge_ctid attribute was already read in
				 * tts_orioledb_init_reader
				 */
				values[res_attnum] = PointerGetDatum(&oslot->bridge_ctid);
				isnull[res_attnum] = false;
				continue;
			}

			/*
			 * Read the next field value and update the slot's value and null
			 * arrays.
			 */
			values[res_attnum] = o_tuple_read_next_field(&oslot->state,
														 &isnull[res_attnum]);
			if (!directMapping)
				isfilled[res_attnum] = true;

			/* Determine the attribute metadata based on the index and order. */
			if (oslot->ixnum == PrimaryIndexNumber && !index_order)
				thisatt = TupleDescAttr(slot->tts_tupleDescriptor, res_attnum);
			else
				thisatt = TupleDescAttr(idx->leafTupdesc, attnum);

			/*
			 * Check for TOASTed attributes and adjust the number of
			 * attributes if necessary.
			 */
			if (!isnull[res_attnum] && !thisatt->attbyval && thisatt->attlen < 0)
			{
				Pointer		p = DatumGetPointer(values[res_attnum]);

				Assert(p);
				if (IS_TOAST_POINTER(p) && !VARATT_IS_EXTERNAL_ORIOLEDB(p))
				{
					hastoast = true;
					natts = Max(natts, idx->maxTableAttnum - ctid_off);
				}
			}
		}
		else if (res_attnum == -1)
		{
			if (!idx->bridging)
			{
				/* Special handling for ctid attribute. */
				Datum		iptr_value PG_USED_FOR_ASSERTS_ONLY;
				bool		iptr_null;

				iptr_value = o_tuple_read_next_field(&oslot->state,
													 &iptr_null);

				Assert(iptr_null == false);
				Assert(memcmp(&slot->tts_tid,
							  (ItemPointer) iptr_value, sizeof(ItemPointerData)) == 0);
			}
		}
		else if (res_attnum == -2)
		{
			/* Handle dropped attributes by reading and ignoring the value. */
			bool		dropped_null;

			(void) o_tuple_read_next_field(&oslot->state, &dropped_null);
		}
	}

	/* Process TOASTed attributes if any were found. */
	if (hastoast)
	{
		OTuple		pkey;

		/* Allocate memory for TOASTed attributes if not already done. */
		if (!oslot->to_toast)
			alloc_to_toast_vfree_detoasted(slot);

		/* Generate a primary key for the TOASTed attributes. */
		if (oslot->ixnum == PrimaryIndexNumber)
			pkey = tts_orioledb_make_key(slot, descr);
		else
			pkey = make_key_from_secondary_slot(slot, idx, descr);

		/* Iterate over attributes to process TOASTed values. */
		for (attnum = 0; attnum < natts; attnum++)
		{
			Form_pg_attribute thisatt;

			thisatt = TupleDescAttr(slot->tts_tupleDescriptor, attnum);
			if (!isnull[attnum] && !thisatt->attbyval && thisatt->attlen < 0)
			{
				Pointer		p = DatumGetPointer(values[attnum]);

				if (IS_TOAST_POINTER(p))
				{
					/* Replace TOASTed value with a detoasted version. */
					MemoryContext mcxt = MemoryContextSwitchTo(slot->tts_mcxt);
					OToastValue toastValue;

					memcpy(&toastValue, p, sizeof(toastValue));
					values[attnum] = create_o_toast_external(descr, pkey,
															 attnum + 1 + ctid_off,
															 &toastValue,
															 oslot->csn);
					if (!directMapping)
						isfilled[attnum] = true;
					oslot->vfree[attnum] = true;
					MemoryContextSwitchTo(mcxt);
				}
			}
		}
		/* Free the primary key memory except for bump context */
		if (!is_bump_memory_context(CurrentMemoryContext))
			pfree(pkey.data);
	}

	/* Ensure the number of processed attributes matches the expected count. */
	Assert(attnum == natts);

	if (directMapping)
	{
		/* Every attribute up to natts was filled in turn */
		slot->tts_nvalid = natts;
	}
	else
	{
		int			first_unfilled = slot->tts_nvalid;

		for (attnum = slot->tts_nvalid; attnum < Max(natts, __natts); ++attnum)
		{
			if (isfilled[attnum])
			{
				slot_getmissingattrs(slot, first_unfilled, attnum);
				first_unfilled = attnum + 1;
			}
		}

		/* Update the slot's valid attribute count. */
		slot->tts_nvalid = first_unfilled;
	}

}

static void
tts_orioledb_getsomeattrs(TupleTableSlot *slot, int natts)
{
	tts_orioledb_deform(slot, natts);

#if PG_VERSION_NUM >= 190000
	/* Before PostgreSQL 19, it's up to slot_getsomeattrs_int() */
	if (slot->tts_nvalid < natts)
	{
		slot_getmissingattrs(slot, slot->tts_nvalid, natts);
		slot->tts_nvalid = natts;
	}
#endif
}

static Datum
tts_orioledb_getsysattr(TupleTableSlot *slot, int attnum, bool *isnull)
{
	OTableSlot *oslot = (OTableSlot *) slot;
	const FormData_pg_attribute *att;

	ASAN_UNPOISON_MEMORY_REGION(isnull, sizeof(*isnull));

	if (attnum == RowIdAttributeNumber)
	{
		Datum		values[2 * INDEX_MAX_KEYS];
		bool		isnulls[2 * INDEX_MAX_KEYS];
		bytea	   *result;
		OTableDescr *descr = oslot->descr;
		OIndexDescr *primary;
		int			ctid_off;

		if (oslot->rowid)
		{
			*isnull = false;
			return datumCopy(PointerGetDatum(oslot->rowid), false, -1);
		}

		if (!descr)
		{
			*isnull = true;
			return (Datum) 0;
		}

		primary = GET_PRIMARY(descr);
		ctid_off = primary->primaryIsCtid ? 1 : 0;

		if (!primary->primaryIsCtid)
		{
			tts_orioledb_deform(slot, primary->maxTableAttnum - ctid_off);
			tts_orioledb_get_index_values(slot, primary, values, isnulls, false);
		}
		result = o_new_rowid(primary, slot, values, isnulls,
							 oslot->csn, &oslot->hint);

		*isnull = false;
		oslot->rowid = result;
		return datumCopy(PointerGetDatum(result), false, -1);
	}

	att = SystemAttributeDefinition(attnum);
	elog(ERROR, "orioledb tuples do not have system attribute: %s",
		 att->attname.data);

	return 0;					/* silence compiler warnings */
}

/*
 * To materialize a virtual slot all the datums that aren't passed by value
 * have to be copied into the slot's memory context.  To do so, compute the
 * required size, and allocate enough memory to store all attributes.  That's
 * good for cache hit ratio, but more importantly requires only memory
 * allocation/deallocation.
 */
static void
tts_orioledb_materialize(TupleTableSlot *slot)
{
	OTableSlot *oslot = (OTableSlot *) slot;
	TupleDesc	desc = slot->tts_tupleDescriptor;
	Size		sz = 0;
	char	   *data;

	/* already materialized */
	if (TTS_SHOULDFREE(slot))
		return;

	slot_getallattrs(slot);

	/*
	 * A tuple the slot does not own, such as one in a sequential scan's page
	 * image, changes when its owner moves on, and tts_orioledb_clear() frees
	 * the tuple of a slot that owns its contents.  Take a copy.
	 */
	if (!O_TUPLE_IS_NULL(oslot->tuple))
	{
		OIndexDescr *idx;
		uint32		len;
		Pointer		copy;

		if (oslot->ixnum == BridgeIndexNumber)
			idx = oslot->descr->bridge;
		else
			idx = oslot->descr->indices[oslot->ixnum];
		len = o_tuple_size(oslot->tuple,
						   oslot->leafTuple ? &idx->leafSpec : &idx->nonLeafSpec);
		copy = MemoryContextAlloc(slot->tts_mcxt, len);
		memcpy(copy, oslot->tuple.data, len);
		oslot->tuple.data = copy;
		slot->tts_flags |= TTS_FLAG_SHOULDFREE;
	}

	/* compute size of memory required */
	for (int natt = 0; natt < desc->natts; natt++)
	{
		Form_pg_attribute att = TupleDescAttr(desc, natt);
		Datum		val;

		if (att->attbyval || slot->tts_isnull[natt])
			continue;

		val = slot->tts_values[natt];

		if (att->attlen == -1 &&
			VARATT_IS_EXTERNAL_EXPANDED(DatumGetPointer(val)))
		{
			/*
			 * We want to flatten the expanded value so that the materialized
			 * slot doesn't depend on it.
			 */
			sz = att_align_nominal(sz, att->attalign);
			sz += EOH_get_flat_size(DatumGetEOHP(val));
		}
		else
		{
			sz = att_align_nominal(sz, att->attalign);
			sz = att_addlength_datum(sz, att->attlen, val);
		}
	}

	/* all data is byval */
	if (sz == 0)
		return;

	/* allocate memory */
	oslot->data = data = MemoryContextAlloc(slot->tts_mcxt, sz);
	slot->tts_flags |= TTS_FLAG_SHOULDFREE;

	/* and copy all attributes into the pre-allocated space */
	for (int natt = 0; natt < desc->natts; natt++)
	{
		Form_pg_attribute att = TupleDescAttr(desc, natt);
		Datum		val;

		if (att->attbyval || slot->tts_isnull[natt])
			continue;

		val = slot->tts_values[natt];

		if (att->attlen == -1 &&
			VARATT_IS_EXTERNAL_EXPANDED(DatumGetPointer(val)))
		{
			Size		data_length;

			/*
			 * We want to flatten the expanded value so that the materialized
			 * slot doesn't depend on it.
			 */
			ExpandedObjectHeader *eoh = DatumGetEOHP(val);

			data = (char *) att_align_nominal(data,
											  att->attalign);
			data_length = EOH_get_flat_size(eoh);
			EOH_flatten_into(eoh, data, data_length);

			slot->tts_values[natt] = PointerGetDatum(data);
			data += data_length;
		}
		else
		{
			Size		data_length = 0;

			data = (char *) att_align_nominal(data, att->attalign);
			data_length = att_addlength_datum(data_length, att->attlen, val);

			memcpy(data, DatumGetPointer(val), data_length);

			slot->tts_values[natt] = PointerGetDatum(data);
			data += data_length;
		}
	}

	if (oslot->to_toast)
	{
		memset(oslot->vfree, 0, desc->natts * sizeof(bool));
		memset(oslot->to_toast, 0, desc->natts * sizeof(char));
	}
}

/*
 * Decompress/detoast the primary key attributes in place.
 *
 * Key attributes have to be plain values: they are compared against keys
 * already in the tree, and their length is what O_BTREE_MAX_TUPLE_SIZE is
 * checked against.  A value that arrives still compressed -- which is what
 * happens when a statement moves one column into the key, as in
 * "UPDATE t SET k = body" -- measures as its compressed length, so the tuple
 * sails past the size check and only expands later, when the key is actually
 * formed.  Expanding here makes the size the caller computes the real one.
 */
static void
detoast_key_attrs(TupleTableSlot *slot, OTableDescr *descr)
{
	OTableSlot *oslot = (OTableSlot *) slot;
	OIndexDescr *id = GET_PRIMARY(descr);
	TupleDesc	tupleDesc = slot->tts_tupleDescriptor;
	int			i;
	int			ctid_off = o_idx_ctid_off(id);

	for (i = 0; i < id->nonLeafTupdesc->natts; i++)
	{
		int			attnum = id->tableAttnums[i];
		int			attindex = attnum - 1 - ctid_off;
		Form_pg_attribute att;
		Datum		tmp;
		MemoryContext mctx;

		/* ctid and bridge ctid are not stored among the slot's values */
		if (attindex < 0 || attindex >= tupleDesc->natts)
			continue;

		att = TupleDescAttr(tupleDesc, attindex);
		if (slot->tts_isnull[attindex] || att->attlen != -1)
			continue;

		/*
		 * Only compressed and external values need expanding.  NOT
		 * VARATT_IS_EXTENDED(): that is also true of a short-header varlena,
		 * and rewriting those into 4-byte form would change the layout of
		 * every short key -- which shifted tuple sizes enough to alter
		 * row-lock and serialization outcomes in the isolation suite.
		 */
		if (!VARATT_IS_COMPRESSED(DatumGetPointer(slot->tts_values[attindex])) &&
			!VARATT_IS_EXTERNAL(DatumGetPointer(slot->tts_values[attindex])))
			continue;

		if (!oslot->vfree)
			alloc_to_toast_vfree_detoasted(slot);

		mctx = MemoryContextSwitchTo(slot->tts_mcxt);
		tmp = PointerGetDatum(PG_DETOAST_DATUM(slot->tts_values[attindex]));
		MemoryContextSwitchTo(mctx);
		if (oslot->vfree[attindex])
			pfree(DatumGetPointer(slot->tts_values[attindex]));
		slot->tts_values[attindex] = tmp;
		oslot->vfree[attindex] = true;
	}
}

void
tts_orioledb_detoast(TupleTableSlot *slot)
{
	OTableSlot *oslot = (OTableSlot *) slot;
	TupleDesc	tupleDesc = slot->tts_tupleDescriptor;
	int			natts = tupleDesc->natts;
	int			i;

	slot_getallattrs(slot);

	for (i = 0; i < natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(tupleDesc, i);
		Datum		tmp;

		if (!slot->tts_isnull[i] && att->attlen == -1 &&
			VARATT_IS_EXTENDED(DatumGetPointer(slot->tts_values[i])))
		{
			MemoryContext mctx;

			if (!oslot->vfree)
				alloc_to_toast_vfree_detoasted(slot);

			mctx = MemoryContextSwitchTo(slot->tts_mcxt);
			tmp = PointerGetDatum(PG_DETOAST_DATUM(slot->tts_values[i]));
			MemoryContextSwitchTo(mctx);
			Assert(slot->tts_values[i] != tmp);
			if (oslot->vfree[i])
				pfree(DatumGetPointer(slot->tts_values[i]));
			slot->tts_values[i] = tmp;
			oslot->vfree[i] = true;
		}
	}
}

static void
tts_orioledb_copyslot(TupleTableSlot *dstslot, TupleTableSlot *srcslot)
{
	TupleDesc	srcdesc = srcslot->tts_tupleDescriptor;
	OTableSlot *dstoslot = (OTableSlot *) dstslot;

	Assert(srcdesc->natts <= dstslot->tts_tupleDescriptor->natts);

	if (srcslot->tts_ops == &TTSOpsOrioleDB &&
		(((OTableSlot *) srcslot)->descr == dstoslot->descr ||
		 ((OTableSlot *) dstslot)->descr == NULL))
	{
		OTableSlot *srcoslot = (OTableSlot *) srcslot;

		tts_orioledb_clear(dstslot);
		dstoslot->version = srcoslot->version;
		if (!O_TUPLE_IS_NULL(srcoslot->tuple))
		{
			MemoryContext mctx = MemoryContextSwitchTo(dstslot->tts_mcxt);
			OTuple		tup = srcoslot->tuple;
			uint32		tupLen = o_tuple_size(tup, &GET_PRIMARY(srcoslot->descr)->leafSpec);

			dstoslot->tuple.data = (Pointer) palloc(tupLen);
			memcpy(dstoslot->tuple.data, srcoslot->tuple.data, tupLen);
			dstoslot->tuple.formatFlags = srcoslot->tuple.formatFlags;
			dstoslot->descr = srcoslot->descr;
			if (srcoslot->rowid)
			{
				dstoslot->rowid = (bytea *) palloc(VARSIZE_ANY(srcoslot->rowid));
				memcpy(dstoslot->rowid, srcoslot->rowid,
					   VARSIZE_ANY(srcoslot->rowid));
			}
			MemoryContextSwitchTo(mctx);
			dstslot->tts_flags &= ~TTS_FLAG_EMPTY;
			dstslot->tts_flags |= TTS_FLAG_SHOULDFREE;
			dstslot->tts_nvalid = 0;
			dstoslot->csn = srcoslot->csn;
			dstoslot->ixnum = srcoslot->ixnum;
			dstoslot->leafTuple = srcoslot->leafTuple;
			tts_orioledb_init_reader(dstslot);
			return;
		}
	}

	tts_orioledb_clear(dstslot);
	slot_getallattrs(srcslot);

	for (int natt = 0; natt < srcdesc->natts; natt++)
	{
		dstslot->tts_values[natt] = srcslot->tts_values[natt];
		dstslot->tts_isnull[natt] = srcslot->tts_isnull[natt];
	}

	dstslot->tts_nvalid = srcdesc->natts;
	dstslot->tts_flags &= ~TTS_FLAG_EMPTY;

	/* make sure storage doesn't depend on external memory */
	tts_orioledb_materialize(dstslot);
}

static HeapTuple
tts_orioledb_copy_heap_tuple(TupleTableSlot *slot)
{
	HeapTuple	result;

	Assert(!TTS_EMPTY(slot));

	slot_getallattrs(slot);

	result = heap_form_tuple(slot->tts_tupleDescriptor,
							 slot->tts_values,
							 slot->tts_isnull);
	o_heap_tuple_clear_datum(result);

	ItemPointerCopy(&slot->tts_tid, &result->t_self);

	return result;
}

static MinimalTuple
#if PG_VERSION_NUM >= 180000
tts_orioledb_copy_minimal_tuple(TupleTableSlot *slot, Size extra)
#else
tts_orioledb_copy_minimal_tuple(TupleTableSlot *slot)
#endif
{
	Assert(!TTS_EMPTY(slot));

	slot_getallattrs(slot);

	return heap_form_minimal_tuple(slot->tts_tupleDescriptor,
								   slot->tts_values,
#if PG_VERSION_NUM >= 180000
								   slot->tts_isnull, extra);
#else
								   slot->tts_isnull);
#endif
}

static void
tts_orioledb_init_reader(TupleTableSlot *slot)
{
	OTableSlot *oslot = (OTableSlot *) slot;
	OIndexDescr *idx;

	if (oslot->ixnum == BridgeIndexNumber)
		idx = oslot->descr->bridge;
	else
		idx = oslot->descr->indices[oslot->ixnum];

	if (oslot->leafTuple)
		o_tuple_init_reader(&oslot->state, oslot->tuple,
							idx->leafTupdesc, &idx->leafSpec);
	else
		o_tuple_init_reader(&oslot->state, oslot->tuple,
							idx->nonLeafTupdesc, &idx->nonLeafSpec);

	if (idx->primaryIsCtid)
	{
		if (oslot->ixnum == PrimaryIndexNumber && oslot->leafTuple)
		{
			Datum		value;
			bool		isnull;

			value = o_tuple_read_next_field(&oslot->state, &isnull);
			slot->tts_tid = *((ItemPointer) value);
		}
		else if (!(idx->bridging && oslot->leafTuple &&
				   (oslot->ixnum == BridgeIndexNumber || oslot->ixnum == PrimaryIndexNumber)))
		{
			ItemPointer iptr;
			bool		isnull;

			if (oslot->leafTuple)
				iptr = o_tuple_get_last_iptr(idx->leafTupdesc, &idx->leafSpec,
											 oslot->tuple, &isnull);
			else
				iptr = o_tuple_get_last_iptr(idx->nonLeafTupdesc,
											 &idx->nonLeafSpec,
											 oslot->tuple, &isnull);
			Assert(!isnull && iptr);
			slot->tts_tid = *iptr;
		}
	}

	if (idx->bridging && oslot->leafTuple && (oslot->ixnum == BridgeIndexNumber || oslot->ixnum == PrimaryIndexNumber))
	{
		Datum		value;
		bool		isnull;

		value = o_tuple_read_next_field(&oslot->state, &isnull);
		oslot->bridge_ctid = *((ItemPointer) value);
	}

	slot->tts_tableOid = oslot->descr->oids.reloid;
}

static void
tts_orioledb_store_tuple_internal(TupleTableSlot *slot, OTuple tuple,
								  OTableDescr *descr, CommitSeqNo csn,
								  int ixnum, bool leafTuple, bool shouldfree,
								  BTreeLocationHint *hint)
{
	OTableSlot *oslot = (OTableSlot *) slot;

	Assert(COMMITSEQNO_IS_NORMAL(csn) || COMMITSEQNO_IS_INPROGRESS(csn));
	Assert(slot->tts_ops == &TTSOpsOrioleDB);

	/*
	 * A scan stores row after row of one index into the same slot.  When the
	 * previous row came from the same place and left nothing for
	 * tts_orioledb_clear() to release, the slot needs only the new tuple:
	 * skip clearing it and looking the index up again.  Indexes keyed by ctid
	 * or bridged read extra fields first, so they take the full path.
	 */
	if (likely(oslot->descr == descr && oslot->ixnum == ixnum &&
			   oslot->leafTuple == leafTuple &&
			   ixnum != BridgeIndexNumber &&
			   !TTS_SHOULDFREE(slot) && oslot->to_toast == NULL &&
			   oslot->rowid == NULL && oslot->data == NULL))
	{
		OIndexDescr *idx = descr->indices[ixnum];

		if (!idx->primaryIsCtid && !idx->bridging)
		{
			slot->tts_flags &= ~TTS_FLAG_EMPTY;
			slot->tts_nvalid = 0;
			ItemPointerSetInvalid(&slot->tts_tid);
			oslot->tuple = tuple;
			oslot->csn = csn;
			oslot->version = o_tuple_get_version(tuple);
			if (hint)
				oslot->hint = *hint;
			else
			{
				oslot->hint.blkno = OInvalidInMemoryBlkno;
				oslot->hint.pageChangeCount = 0;
			}
			if (leafTuple)
				o_tuple_init_reader(&oslot->state, tuple,
									idx->leafTupdesc, &idx->leafSpec);
			else
				o_tuple_init_reader(&oslot->state, tuple,
									idx->nonLeafTupdesc, &idx->nonLeafSpec);
			if (shouldfree)
				slot->tts_flags |= TTS_FLAG_SHOULDFREE;
			return;
		}
	}

	tts_orioledb_clear(slot);

	Assert(!TTS_SHOULDFREE(slot));
	Assert(TTS_EMPTY(slot));

	slot->tts_flags &= ~TTS_FLAG_EMPTY;
	slot->tts_nvalid = 0;

	oslot->tuple = tuple;
	oslot->descr = descr;
	oslot->csn = csn;
	oslot->ixnum = ixnum;
	oslot->leafTuple = leafTuple;
	oslot->version = o_tuple_get_version(tuple);

	if (hint)
		oslot->hint = *hint;

	tts_orioledb_init_reader(slot);

	if (shouldfree)
		slot->tts_flags |= TTS_FLAG_SHOULDFREE;
}

/*
 * Store the attributes of a secondary index leaf tuple in the slot, without
 * keeping the tuple: it may be in a page image that is overwritten by the
 * next fetch.  By-reference values point into the tuple, so they are valid
 * only as long as it is.
 *
 * The slot must have as many attributes as the leaf tuple.  The caller must
 * also make sure there's no ctid to skip, no bridge column and no TOAST
 * pointers (see o_scan_can_batch()).
 */
void
tts_orioledb_store_index_values(TupleTableSlot *slot, OTuple tuple,
								OTableDescr *descr, CommitSeqNo csn, int ixnum)
{
	OTableSlot *oslot = (OTableSlot *) slot;
	OIndexDescr *idx = descr->indices[ixnum];
	TupleDesc	leafTupdesc = idx->leafTupdesc;
	int			natts = leafTupdesc->natts;
	Datum	   *values = slot->tts_values;
	bool	   *isnull = slot->tts_isnull;
	int			attnum;

	Assert(slot->tts_ops == &TTSOpsOrioleDB);
	Assert(ixnum != PrimaryIndexNumber && ixnum != BridgeIndexNumber);

	if (slot->tts_tupleDescriptor->natts != natts)
		elog(ERROR, "slot has %d attributes, index \"%s\" leaf tuple has %d",
			 slot->tts_tupleDescriptor->natts, idx->name.data, natts);

	/* Clear only if the previous row left something to release */
	if (TTS_SHOULDFREE(slot) || oslot->to_toast || oslot->rowid ||
		!O_TUPLE_IS_NULL(oslot->tuple))
		tts_orioledb_clear(slot);

	/* See the fast path in tts_orioledb_deform() */
	if ((tuple.formatFlags & O_TUPLE_FLAGS_FIXED_FORMAT) &&
		natts == idx->leafSpec.natts)
	{
		uint32		off = 0;

		for (attnum = 0; attnum < natts; attnum++)
		{
			OTupleAttrCompact *att = OTupleDescAttrFast(leafTupdesc, attnum);

			off = o_att_align_nominal(att, off);
			values[attnum] = fetchatt(att, tuple.data + off);
			isnull[attnum] = false;
			off += att->attlen;
		}
	}
	else
	{
		OTupleReaderState state;

		o_tuple_init_reader(&state, tuple, leafTupdesc, &idx->leafSpec);
		/* A leaf tuple of an index always carries all of its attributes */
		Assert(state.natts == natts);
		for (attnum = 0; attnum < natts; attnum++)
			values[attnum] = o_tuple_read_next_field(&state, &isnull[attnum]);
	}

	/*
	 * tts_orioledb_clear() may have been skipped above.  Reset the ctid and
	 * page hint, which these values don't have.
	 */
	ItemPointerSetInvalid(&slot->tts_tid);
	oslot->hint.blkno = OInvalidInMemoryBlkno;
	oslot->hint.pageChangeCount = 0;

	slot->tts_flags &= ~TTS_FLAG_EMPTY;
	slot->tts_nvalid = natts;
	oslot->descr = descr;
	oslot->csn = csn;
	oslot->ixnum = ixnum;
	oslot->leafTuple = true;
	oslot->version = o_tuple_get_version(tuple);
	slot->tts_tableOid = descr->oids.reloid;
}

void
tts_orioledb_store_tuple(TupleTableSlot *slot, OTuple tuple,
						 OTableDescr *descr, CommitSeqNo csn,
						 int ixnum, bool shouldfree, BTreeLocationHint *hint)
{
	tts_orioledb_store_tuple_internal(slot, tuple, descr, csn, ixnum, true,
									  shouldfree, hint);
}

void
tts_orioledb_store_non_leaf_tuple(TupleTableSlot *slot, OTuple tuple,
								  OTableDescr *descr, CommitSeqNo csn,
								  int ixnum, bool shouldfree,
								  BTreeLocationHint *hint)
{
	tts_orioledb_store_tuple_internal(slot, tuple, descr, csn, ixnum, false,
									  shouldfree, hint);
}

Datum
o_get_tbl_att(TupleTableSlot *slot, int attnum, bool primaryIsCtid,
			  bool *isnull, Oid *typid, bool decompress)
{
	int			i;
	Datum		value;
	Form_pg_attribute att;
	OTableSlot *oSlot = (OTableSlot *) slot;

	if (primaryIsCtid)
	{
		if (attnum == 1)
		{
			*isnull = false;
			if (typid)
				*typid = TIDOID;
			return PointerGetDatum(&slot->tts_tid);
		}
		else if (attnum == -1)
		{
			*isnull = false;
			if (typid)
				*typid = TIDOID;
			return PointerGetDatum(&oSlot->bridge_ctid);
		}
		else
		{
			i = attnum - 2;
		}
	}
	else
	{
		if (attnum == -1)
		{
			*isnull = false;
			if (typid)
				*typid = TIDOID;
			return PointerGetDatum(&oSlot->bridge_ctid);
		}
		else
			i = attnum - 1;
	}

	att = TupleDescAttr(slot->tts_tupleDescriptor, i);
	if (typid)
		*typid = att->atttypid;
	*isnull = slot->tts_isnull[i];
	value = slot->tts_values[i];

	if (!*isnull && att->attlen < 0 &&
		(VARATT_IS_EXTENDED(DatumGetPointer(value)) && (decompress || !VARATT_IS_COMPRESSED(DatumGetPointer(value)))))
	{
		if (!oSlot->to_toast)
			alloc_to_toast_vfree_detoasted(&oSlot->base);

		if (!oSlot->detoasted[i])
		{
			MemoryContext mcxt = MemoryContextSwitchTo(slot->tts_mcxt);

			oSlot->detoasted[i] = PointerGetDatum(PG_DETOAST_DATUM(value));
			MemoryContextSwitchTo(mcxt);

		}
		value = oSlot->detoasted[i];
	}
	return value;
}

Datum
o_get_idx_expr_att(TupleTableSlot *slot, OIndexDescr *idx,
				   ExprState *exp_state, bool *isnull)
{
	Datum		result;

	idx->econtext->ecxt_scantuple = slot;

	result = ExecEvalExprSwitchContext(exp_state,
									   idx->econtext, isnull);
	return result;
}

/*
 * Prepares values for index tuple.  Works for leaf and non-leaf tuples of
 * secondary index and non-leaf tuple of primary index.
 *
 * Detoasts all the values and marks detoasted values in 'detoasted' array.
 * If 'detoasted' array isn't given, asserts not values are toasted.
 */
static void
tts_orioledb_get_index_values(TupleTableSlot *slot, OIndexDescr *idx,
							  Datum *values, bool *isnull, bool leaf)
{
	TupleDesc	tupleDesc = leaf ? idx->leafTupdesc : idx->nonLeafTupdesc;
	int			natts = tupleDesc->natts;
	int			i;
	ListCell   *indexpr_item = list_head(idx->expressions_state);

	Assert(natts <= 2 * INDEX_MAX_KEYS);

	for (i = 0; i < natts; i++)
	{
		int			attnum = idx->tableAttnums[i];

		if (attnum != EXPR_ATTNUM)
			values[i] = o_get_tbl_att(slot, attnum, idx->primaryIsCtid,
									  &isnull[i], NULL, false);
		else
		{
			values[i] = o_get_idx_expr_att(slot, idx,
										   (ExprState *) lfirst(indexpr_item),
										   &isnull[i]);
			indexpr_item = lnext(idx->expressions_state, indexpr_item);
		}
	}
}

OTuple
tts_orioledb_make_secondary_tuple(TupleTableSlot *slot, OIndexDescr *idx, bool leaf)
{
	Datum		values[2 * INDEX_MAX_KEYS];
	bool		isnull[2 * INDEX_MAX_KEYS];
	TupleDesc	tupleDesc;
	OTupleFixedFormatSpec *spec;
	int			ctid_off = idx->primaryIsCtid ? 1 : 0;
	OTableSlot *oslot = (OTableSlot *) slot;
	BridgeData	bridge_data;
	BridgeData *bridge_data_arg = NULL;

	slot_getsomeattrs(slot, idx->maxTableAttnum - ctid_off);

	tts_orioledb_get_index_values(slot, idx, values, isnull, leaf);

	if (leaf)
	{
		tupleDesc = idx->leafTupdesc;
		spec = &idx->leafSpec;
	}
	else
	{
		tupleDesc = idx->nonLeafTupdesc;
		spec = &idx->nonLeafSpec;
	}

	if (leaf && idx->bridging && idx->desc.type == oIndexBridge)
	{
		bridge_data.bridge_iptr = &oslot->bridge_ctid;
		bridge_data.is_pkey = false;
		bridge_data.attnum = 1;
		bridge_data_arg = &bridge_data;
	}

	return o_form_tuple(tupleDesc, spec, 0, values, isnull, bridge_data_arg);
}

/* fills key bound from tuple or index tuple that belongs to current BTree */
void
tts_orioledb_fill_key_bound(TupleTableSlot *slot, OIndexDescr *idx,
							OBTreeKeyBound *bound)
{
	int			i;
	int			ctid_off = idx->primaryIsCtid ? 1 : 0;
	ListCell   *indexpr_item = list_head(idx->expressions_state);

	slot_getsomeattrs(slot, idx->maxTableAttnum - ctid_off);

	bound->nkeys = idx->nonLeafTupdesc->natts;
	for (i = 0; i < bound->nkeys; i++)
	{
		Datum		value;
		bool		isnull;
		int			attnum;
		Oid			typid;

		attnum = idx->tableAttnums[i];

		if (attnum != EXPR_ATTNUM)
			value = o_get_tbl_att(slot, attnum, idx->primaryIsCtid,
								  &isnull, &typid, true);
		else
		{
			value = o_get_idx_expr_att(slot, idx,
									   (ExprState *) lfirst(indexpr_item),
									   &isnull);
			typid = TupleDescAttr(idx->nonLeafTupdesc, i)->atttypid;
			indexpr_item = lnext(idx->expressions_state, indexpr_item);
		}

		bound->keys[i].value = value;
		bound->keys[i].type = typid;
		bound->keys[i].flags = O_VALUE_BOUND_PLAIN_VALUE;
		if (isnull)
			bound->keys[i].flags |= O_VALUE_BOUND_NULL;
		bound->keys[i].comparator = idx->fields[i].comparator;
		bound->keys[i].exclusion_fn = NULL;
	}
}

/*
 * Appends index key stored in the tuple slot to the given string.
 */
void
appendStringInfoIndexKey(StringInfo str, TupleTableSlot *slot, OIndexDescr *id)
{
	int			i;
	ListCell   *indexpr_item = list_head(id->expressions_state);

	slot_getallattrs(slot);

	appendStringInfo(str, "(");
	for (i = 0; i < id->nUniqueFields; i++)
	{
		Datum		value;
		bool		isnull;
		int			attnum = id->tableAttnums[i];

		if (attnum != EXPR_ATTNUM)
			value = o_get_tbl_att(slot, attnum, id->primaryIsCtid,
								  &isnull, NULL, true);
		else
		{
			value = o_get_idx_expr_att(slot, id,
									   (ExprState *) lfirst(indexpr_item),
									   &isnull);
			indexpr_item = lnext(id->expressions_state, indexpr_item);
		}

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
}

/*
 * Returns a string representation of the index key that is stored in the
 * tuple slot.
 */
char *
tss_orioledb_print_idx_key(TupleTableSlot *slot, OIndexDescr *id)
{
	StringInfoData buf;

	initStringInfo(&buf);
	appendStringInfoIndexKey(&buf, slot, id);

	return buf.data;
}

/*
 * Returns the expected length of the tuple that will be stored in the primary
 * key index.
 */
static inline int
expected_tuple_len(TupleTableSlot *slot, OTableDescr *descr)
{
	OTableSlot *oslot = (OTableSlot *) slot;
	OIndexDescr *idx = GET_PRIMARY(descr);
	int			tup_size;
	BridgeData	bridge_data;
	BridgeData *bridge_data_arg = NULL;

	if (idx->bridging)
	{
		bridge_data.bridge_iptr = &oslot->bridge_ctid;
		bridge_data.is_pkey = true;
		bridge_data.attnum = idx->primaryIsCtid ? 2 : 1;
		bridge_data_arg = &bridge_data;
	}
	tup_size = o_new_tuple_size(idx->leafTupdesc,
								&idx->leafSpec,
								idx->primaryIsCtid ? &slot->tts_tid : NULL,
								bridge_data_arg,
								oslot->version,
								slot->tts_values,
								slot->tts_isnull,
								oslot->to_toast);

	return tup_size;
}

/*
 * Returns true if the tuple stored in the slot fits the maximum size to be
 * stored in the index.
 */
static inline bool
can_be_stored_in_index(TupleTableSlot *slot, OTableDescr *descr)
{
	int			tup_size = expected_tuple_len(slot, descr);

	Assert(tup_size > 0);

	if (tup_size <= O_BTREE_MAX_TUPLE_SIZE)
		return true;
	return false;
}

/*
 * Apply TOAST including compression and out-of-line storage to the tuple
 * stored in the slot if necessary.
 */
void
tts_orioledb_toast(TupleTableSlot *slot, OTableDescr *descr)
{
	OTableSlot *oslot = (OTableSlot *) slot;
	Form_pg_attribute att;
	int			i,
				full_size = 0,
				to_toastn,
				natts;
	AttrNumber	toast_attn;
	bool		has_toasted = false;
	TupleDesc	tupdesc = slot->tts_tupleDescriptor;
	int			ctid_off = o_idx_ctid_off(GET_PRIMARY(descr));

	slot_getallattrs(slot);

	/* the size computed below must be the one the key really occupies */
	detoast_key_attrs(slot, descr);

	/* temporary, pointers to TupleDesc attributes */
	natts = tupdesc->natts;
	for (i = 0; i < natts; i++)
	{
		att = TupleDescAttr(tupdesc, i);
		if (att->attlen <= 0 && !slot->tts_isnull[i]
			&& (VARATT_IS_EXTERNAL_ONDISK(DatumGetPointer(slot->tts_values[i])) ||
				VARATT_IS_EXTERNAL_ORIOLEDB(DatumGetPointer(slot->tts_values[i]))))
			has_toasted = true;
	}

	if (!has_toasted)
		full_size = expected_tuple_len(slot, descr);

	/* we do not need use TOAST */
	if (full_size <= O_BTREE_MAX_TUPLE_SIZE && !has_toasted)
	{
		return;
	}

	/* if we there than tuple's values should be TOASTed or compressed */
	if (!oslot->to_toast)
		alloc_to_toast_vfree_detoasted(slot);

	full_size = 0;
	for (i = 0; i < descr->ntoastable; i++)
		oslot->to_toast[descr->toastable[i] - ctid_off] = ORIOLEDB_TO_TOAST_ON;

	full_size = expected_tuple_len(slot, descr);

	memset(oslot->to_toast, ORIOLEDB_TO_TOAST_OFF, sizeof(bool) * natts);

	/* if we can not compress tuple, we do not try do it */
	if (full_size > O_BTREE_MAX_TUPLE_SIZE)
	{
		return;
	}

	/*
	 * If we there than we must calculate which values should be compressed or
	 * TOASTed.
	 */
	to_toastn = 0;
	/* to make it easy now all values must be reTOASTed */
	for (i = 0; i < descr->ntoastable; i++)
	{
		toast_attn = descr->toastable[i] - ctid_off;

		if (slot->tts_isnull[toast_attn])
			continue;

		if (VARATT_IS_EXTERNAL_ONDISK(DatumGetPointer(slot->tts_values[toast_attn])) ||
			VARATT_IS_EXTERNAL_ORIOLEDB(DatumGetPointer(slot->tts_values[toast_attn])))
		{
			oslot->to_toast[toast_attn] = ORIOLEDB_TO_TOAST_ON;
			to_toastn++;
		}
	}

	while (to_toastn < descr->ntoastable &&
		   !can_be_stored_in_index(slot, descr))
	{
		Datum		tmp;
		int			max = 0,
					max_attn = -1,
					var_size;
		MemoryContext oldMctx;

		/* search max unprocessed value */
		for (i = 0; i < descr->ntoastable; i++)
		{
			toast_attn = descr->toastable[i] - ctid_off;
			if (!slot->tts_isnull[toast_attn] &&
				oslot->to_toast[toast_attn] == ORIOLEDB_TO_TOAST_OFF)
			{
				att = TupleDescAttr(tupdesc, toast_attn);

				Assert(att->attstorage != TYPSTORAGE_PLAIN);

				if (att->attstorage == TYPSTORAGE_MAIN &&
					VARATT_IS_COMPRESSED(DatumGetPointer(slot->tts_values[toast_attn])))
					continue;

				var_size = VARSIZE_ANY(DatumGetPointer(slot->tts_values[toast_attn]));
				if (var_size > max)
				{
					max = var_size;
					max_attn = toast_attn;
				}
			}
			/* else we already process it or it is NULL */
		}

		/* we have no values which can be toasted */
		if (max_attn == -1)
			break;

		att = TupleDescAttr(tupdesc, max_attn);

		/*
		 * If the value is already compressed or can not be compressed - it
		 * must be toasted
		 */
		if (VARATT_IS_COMPRESSED(DatumGetPointer(slot->tts_values[max_attn]))
			|| att->attstorage == TYPSTORAGE_EXTERNAL)
		{
			oslot->to_toast[max_attn] = ORIOLEDB_TO_TOAST_ON;
			to_toastn++;
			continue;
		}

		oldMctx = MemoryContextSwitchTo(slot->tts_mcxt);
		tmp = toast_compress_datum(slot->tts_values[max_attn],
								   TOAST_PGLZ_COMPRESSION);
		MemoryContextSwitchTo(oldMctx);

		if (DatumGetPointer(tmp) != NULL)
		{
			/* Successfully compressed, replace the value */

			/* free the old value */
			if (oslot->vfree[max_attn])
				pfree(DatumGetPointer(slot->tts_values[max_attn]));
			/* store the new value and mark to free it later */
			slot->tts_values[max_attn] = tmp;
			oslot->vfree[max_attn] = true;
		}
		else if (att->attstorage != TYPSTORAGE_MAIN)
		{
			/* Compression failed, try to TOAST it */
			oslot->to_toast[max_attn] = ORIOLEDB_TO_TOAST_ON;
			to_toastn++;
		}
		else
		{
			/*
			 * Compression failed for STORAGE MAIN attribute. Mark it as
			 * compression-tried for now; we may need to force out-of-line
			 * storage below if the tuple still doesn't fit.
			 */
			Assert(att->attstorage == TYPSTORAGE_MAIN);
			oslot->to_toast[max_attn] = ORIOLEDB_TO_TOAST_COMPRESSION_TRIED;
			to_toastn++;
		}
	}

	/*
	 * If the tuple is still oversized after compression attempts, we need to
	 * force STORAGE MAIN attributes to be stored out-of-line in the TOAST
	 * table. Process them largest-first to minimize the number of attributes
	 * that need out-of-line storage.
	 */
	while (!can_be_stored_in_index(slot, descr))
	{
		int			max = 0;
		int			max_attn = -1;
		int			var_size;

		for (i = 0; i < descr->ntoastable; i++)
		{
			toast_attn = descr->toastable[i] - ctid_off;

			if (slot->tts_isnull[toast_attn])
				continue;

			/* Skip attributes already marked for out-of-line storage */
			if (oslot->to_toast[toast_attn] == ORIOLEDB_TO_TOAST_ON)
				continue;

			att = TupleDescAttr(tupdesc, toast_attn);

			/* Only consider STORAGE MAIN attributes in this pass */
			if (att->attstorage != TYPSTORAGE_MAIN)
				continue;

			var_size = VARSIZE_ANY(DatumGetPointer(slot->tts_values[toast_attn]));
			if (var_size > max)
			{
				max = var_size;
				max_attn = toast_attn;
			}
		}

		/* No more MAIN attributes to toast - nothing more we can do */
		if (max_attn == -1)
			break;

		oslot->to_toast[max_attn] = ORIOLEDB_TO_TOAST_ON;
	}

	/*
	 * Reset any remaining COMPRESSION_TRIED flags to OFF. These are MAIN
	 * attributes that were compressed or didn't need out-of-line storage.
	 */
	for (i = 0; i < descr->ntoastable; i++)
	{
		toast_attn = descr->toastable[i] - ctid_off;
		if (oslot->to_toast[toast_attn] == ORIOLEDB_TO_TOAST_COMPRESSION_TRIED)
			oslot->to_toast[toast_attn] = ORIOLEDB_TO_TOAST_OFF;
	}
}

OTuple
tts_orioledb_form_tuple(TupleTableSlot *slot,
						OTableDescr *descr)
{
	OTableSlot *oslot = (OTableSlot *) slot;
	OTuple		tuple;			/* return tuple */
	Size		len;
	OIndexDescr *idx = GET_PRIMARY(descr);
	TupleDesc	tupleDescriptor = idx->leafTupdesc;
	OTupleFixedFormatSpec *spec = &idx->leafSpec;
	bool		primaryIsCtid = idx->primaryIsCtid;
	ItemPointer iptr;
	BridgeData	bridge_data;
	BridgeData *bridge_data_arg = NULL;

	if (!O_TUPLE_IS_NULL(oslot->tuple) && oslot->descr == descr &&
		oslot->ixnum == PrimaryIndexNumber && oslot->leafTuple)
		return oslot->tuple;

	if (idx->leafTupdesc->natts > MaxTupleAttributeNumber)
		ereport(ERROR,
				(errcode(ERRCODE_TOO_MANY_COLUMNS),
				 errmsg("number of columns (%d) exceeds limit (%d)",
						idx->leafTupdesc->natts, MaxTupleAttributeNumber)));

	if (primaryIsCtid)
		iptr = &slot->tts_tid;
	else
		iptr = NULL;

	if (idx->bridging && (idx->desc.type == oIndexPrimary || idx->desc.type == oIndexBridge))
	{
		bridge_data.bridge_iptr = &oslot->bridge_ctid;
		bridge_data.is_pkey = idx->desc.type == oIndexPrimary;
		bridge_data.attnum = idx->desc.type == oIndexBridge ? 1 : idx->primaryIsCtid ? 2 : 1;
		bridge_data_arg = &bridge_data;
	}

	len = o_new_tuple_size(tupleDescriptor, spec, iptr, bridge_data_arg,
						   0, slot->tts_values, slot->tts_isnull,
						   oslot->to_toast);

	tuple.data = (Pointer) MemoryContextAllocZero(slot->tts_mcxt, len);

	o_tuple_fill(tupleDescriptor, spec, &tuple, len,
				 iptr, bridge_data_arg, 0,
				 slot->tts_values, slot->tts_isnull, oslot->to_toast);

	oslot->tuple = tuple;
	oslot->descr = descr;
	oslot->ixnum = PrimaryIndexNumber;
	oslot->leafTuple = true;
	slot->tts_flags |= TTS_FLAG_SHOULDFREE;
	tts_orioledb_init_reader(slot);

	return tuple;
}

OTuple
tts_orioledb_form_orphan_tuple(TupleTableSlot *slot,
							   OTableDescr *descr)
{
	OTableSlot *oslot = (OTableSlot *) slot;
	OTuple		tuple;
	Size		len;
	OIndexDescr *idx = GET_PRIMARY(descr);
	TupleDesc	tupleDescriptor = idx->leafTupdesc;
	OTupleFixedFormatSpec *spec = &idx->leafSpec;
	bool		primaryIsCtid = idx->primaryIsCtid;
	ItemPointer iptr;
	BridgeData	bridge_data;
	BridgeData *bridge_data_arg = NULL;

	if (idx->leafTupdesc->natts > MaxTupleAttributeNumber)
		ereport(ERROR,
				(errcode(ERRCODE_TOO_MANY_COLUMNS),
				 errmsg("number of columns (%d) exceeds limit (%d)",
						idx->leafTupdesc->natts, MaxTupleAttributeNumber)));

	if (primaryIsCtid)
		iptr = &slot->tts_tid;
	else
		iptr = NULL;

	if (idx->bridging)
	{
		bridge_data.bridge_iptr = &oslot->bridge_ctid;
		bridge_data.is_pkey = true;
		bridge_data.attnum = idx->primaryIsCtid ? 2 : 1;
		bridge_data_arg = &bridge_data;
	}

	len = o_new_tuple_size(tupleDescriptor, spec,
						   iptr, bridge_data_arg, oslot->version,
						   slot->tts_values, slot->tts_isnull, oslot->to_toast);

	tuple.data = (Pointer) palloc0(len);

	o_tuple_fill(tupleDescriptor, spec, &tuple, len,
				 iptr, bridge_data_arg, oslot->version,
				 slot->tts_values, slot->tts_isnull, oslot->to_toast);

	return tuple;
}

bool
tts_orioledb_insert_toast_values(TupleTableSlot *slot,
								 OTableDescr *descr,
								 OXid oxid, CommitSeqNo csn)
{
	OTableSlot *oslot = (OTableSlot *) slot;
	TupleDesc	tupleDesc = slot->tts_tupleDescriptor;
	OTuple		idx_tup;
	int			i;
	bool		result = true;
	int			ctid_off = o_idx_ctid_off(GET_PRIMARY(descr));

	if (oslot->to_toast == NULL)
		return true;

	idx_tup = tts_orioledb_make_key(slot, descr);

	for (i = 0; i < tupleDesc->natts; i++)
	{
		/*
		 * Only TOAST attributes explicitly marked ON. COMPRESSION_TRIED
		 * should have been reset to OFF by tts_orioledb_toast().
		 */
		Assert(oslot->to_toast[i] != ORIOLEDB_TO_TOAST_COMPRESSION_TRIED);

		if (oslot->to_toast[i] == ORIOLEDB_TO_TOAST_ON)
		{
			Datum		value;
			Pointer		p;
			bool		free;

			value = o_get_src_value(slot->tts_values[i], &free);
			p = DatumGetPointer(value);

			result = o_toast_insert(descr,
									idx_tup, i + 1 + ctid_off, p,
									toast_datum_size(value), oxid, csn);
			if (free)
				pfree(p);
			if (!result)
				break;
		}
	}
	pfree(idx_tup.data);
	return result;
}

void
tts_orioledb_toast_sort_add(TupleTableSlot *slot,
							OTableDescr *descr,
							Tuplesortstate *sortstate)
{
	OTableSlot *oslot = (OTableSlot *) slot;
	TupleDesc	tupleDesc = slot->tts_tupleDescriptor;
	OTuple		idx_tup;
	int			i;
	int			ctid_off = o_idx_ctid_off(GET_PRIMARY(descr));

	if (oslot->to_toast == NULL)
		return;

	idx_tup = tts_orioledb_make_key(slot, descr);

	for (i = 0; i < tupleDesc->natts; i++)
	{
		/*
		 * Only TOAST attributes explicitly marked ON. COMPRESSION_TRIED
		 * should have been reset to OFF by tts_orioledb_toast().
		 */
		Assert(oslot->to_toast[i] != ORIOLEDB_TO_TOAST_COMPRESSION_TRIED);

		if (oslot->to_toast[i] == ORIOLEDB_TO_TOAST_ON)
		{
			Datum		value;
			Pointer		p;
			bool		free;

			value = o_get_src_value(slot->tts_values[i], &free);
			p = DatumGetPointer(value);

			o_toast_sort_add(descr, idx_tup, i + 1 + ctid_off, p,
							 toast_datum_size(value), sortstate);
			if (free)
				pfree(p);
		}
	}
	pfree(idx_tup.data);
}

bool
tts_orioledb_remove_toast_values(TupleTableSlot *slot,
								 OTableDescr *descr,
								 OXid oxid, CommitSeqNo csn)
{
	int			i;
	bool		result = true;
	int			ctid_off = o_idx_ctid_off(GET_PRIMARY(descr));

	slot_getallattrs(slot);

	for (i = 0; i < descr->ntoastable; i++)
	{
		int			toast_attn;
		Datum		value;

		toast_attn = descr->toastable[i] - ctid_off;

		if (slot->tts_isnull[toast_attn])
			continue;

		value = slot->tts_values[toast_attn];
		if (VARATT_IS_EXTERNAL_ORIOLEDB(DatumGetPointer(value)))
		{
			OToastExternal ote;
			OFixedKey	key;

			memcpy(&ote, VARDATA_EXTERNAL(DatumGetPointer(value)), O_TOAST_EXTERNAL_SZ);
			key.tuple.formatFlags = ote.formatFlags;
			key.tuple.data = key.fixedData;
			memcpy(key.fixedData,
				   VARDATA_EXTERNAL(DatumGetPointer(value)) + O_TOAST_EXTERNAL_SZ,
				   ote.data_size);

			result = o_toast_delete(descr,
									key.tuple,
									toast_attn + 1 + ctid_off,
									oxid,
									csn);
			if (!result)
				break;
		}
	}
	return result;
}

bool
tts_orioledb_update_toast_values(TupleTableSlot *oldSlot,
								 TupleTableSlot *newSlot,
								 OTableDescr *descr,
								 OXid oxid, CommitSeqNo csn)
{
	OTableSlot *newOSlot = (OTableSlot *) newSlot;
	OTuple		idx_tup;
	OTuple		old_idx_tup PG_USED_FOR_ASSERTS_ONLY;
	int			i;
	bool		result = true;
	OIndexDescr *primary = GET_PRIMARY(descr);
	int			ctid_off = o_idx_ctid_off(primary);

	slot_getallattrs(oldSlot);

	idx_tup = tts_orioledb_make_key(newSlot, descr);

#ifdef USE_ASSERT_CHECKING
	{
		int			natts;

		old_idx_tup = tts_orioledb_make_key(oldSlot, descr);
		o_tuple_set_version(&primary->nonLeafSpec, &old_idx_tup,
							o_tuple_get_version(idx_tup));

		/*
		 * old_idx_tup and idx_tup are equal using comparator, but some
		 * collations could consider equal tuples of different sizes. E.g.
		 * when we update tuple on logical subscriber key could be equal in a
		 * subscriber collation, but size of old and new keys could be
		 * different. (see PG test src/test/subscription/012_collation.pl)
		 *
		 * So we refrain from checking size equality here.
		 */

		Assert(old_idx_tup.formatFlags == idx_tup.formatFlags);

		/*
		 * Cannot use simple memcmp(old_idx_tup.data, idx_tup.data, ...)
		 * because of included fields and also equality of such special values
		 * as '0.0' and '-0.0' for float
		 */
		if (old_idx_tup.formatFlags & O_TUPLE_FLAGS_FIXED_FORMAT)
			natts = primary->nonLeafSpec.natts;
		else
			natts = primary->nonLeafTupdesc->natts;
		for (i = 0; i < natts; i++)
		{
			if (!OIgnoreColumn(primary, i))
			{
				Datum		old_value;
				Datum		new_value;
				bool		isnull;
				OIndexField *pkfield = &primary->fields[i];
				int			cmp;

				old_value = o_fastgetattr(old_idx_tup, i + 1,
										  primary->nonLeafTupdesc,
										  &primary->nonLeafSpec, &isnull);
				Assert(!isnull);
				new_value = o_fastgetattr(idx_tup, i + 1,
										  primary->nonLeafTupdesc,
										  &primary->nonLeafSpec, &isnull);
				Assert(!isnull);

				cmp = o_call_comparator(pkfield->comparator,
										old_value, new_value);
				Assert(cmp == 0);
			}
		}
		pfree(old_idx_tup.data);
	}
#endif

	for (i = 0; i < descr->ntoastable; i++)
	{
		int			toast_attn;
		Datum		oldValue = 0,
					newValue = 0;
		bool		newToast = false,
					oldToast = false;
		bool		insertNew = false;
		bool		deleteOld = false;

		toast_attn = descr->toastable[i] - ctid_off;
		if (!oldSlot->tts_isnull[toast_attn])
		{
			oldValue = oldSlot->tts_values[toast_attn];
			if (VARATT_IS_EXTERNAL_ORIOLEDB(DatumGetPointer(oldValue)))
				oldToast = true;
		}

		if (newOSlot->to_toast)
		{
			/*
			 * Only TOAST attributes explicitly marked ON. COMPRESSION_TRIED
			 * should have been reset to OFF by tts_orioledb_toast().
			 */
			Assert(newOSlot->to_toast[toast_attn] != ORIOLEDB_TO_TOAST_COMPRESSION_TRIED);

			if (newOSlot->to_toast[toast_attn] == ORIOLEDB_TO_TOAST_ON)
			{
				newToast = true;
				newValue = newSlot->tts_values[toast_attn];
			}
		}

		if (!newToast && !oldToast)
			continue;

		if (newToast && !oldToast)
		{
			insertNew = true;
		}
		else if (!newToast && oldToast)
		{
			deleteOld = true;
		}
		else if (o_toast_equal(&GET_PRIMARY(descr)->desc,
							   newValue,
							   oldValue))
		{
			/* if it is the same toast value than nothing to do */
			continue;
		}
		else
		{
			/* update value if it does not equal */
			bool		equal;
			int			rawSize;

			rawSize = o_get_raw_size(newValue);
			equal = (rawSize == o_get_raw_size(oldValue));
			if (equal)
			{
				Datum		newRawValue;
				Datum		oldRawValue;
				Pointer		newPtr;
				Pointer		oldPtr;
				bool		freeNew;
				bool		freeOld;

				newRawValue = o_get_raw_value(newValue, &freeNew);
				oldRawValue = o_get_raw_value(oldValue, &freeOld);
				newPtr = DatumGetPointer(newRawValue);
				oldPtr = DatumGetPointer(oldRawValue);

				Assert(VARSIZE_ANY_EXHDR(newPtr) == VARSIZE_ANY_EXHDR(oldPtr));
				Assert(VARSIZE_ANY_EXHDR(newPtr) == rawSize);
				equal = memcmp(VARDATA_ANY(oldPtr),
							   VARDATA_ANY(newPtr),
							   rawSize) == 0;
				if (freeNew)
					pfree(newPtr);
				if (freeOld)
					pfree(oldPtr);

				if (equal)
					continue;
			}

			insertNew = true;
			deleteOld = true;
		}

		if (deleteOld)
		{
			OToastExternal ote;
			OFixedKey	key;

			memcpy(&ote, VARDATA_EXTERNAL(DatumGetPointer(oldValue)), O_TOAST_EXTERNAL_SZ);
			key.tuple.formatFlags = ote.formatFlags;
			key.tuple.data = key.fixedData;
			memcpy(key.fixedData,
				   VARDATA_EXTERNAL(DatumGetPointer(oldValue)) + O_TOAST_EXTERNAL_SZ,
				   ote.data_size);

			result = o_toast_delete(descr,
									key.tuple,
									toast_attn + 1 + ctid_off,
									oxid,
									csn);
			if (!result)
				break;
		}

		if (insertNew)
		{
			Datum		value;
			Pointer		p;
			bool		free;

			value = o_get_src_value(newValue, &free);
			p = DatumGetPointer(value);

			result = o_toast_insert(descr,
									idx_tup,
									toast_attn + 1 + ctid_off,
									p,
									toast_datum_size(value),
									oxid,
									csn);
			if (free)
				pfree(p);
			if (!result)
				break;
		}
	}

	pfree(idx_tup.data);
	return result;
}

/*
 * tts_orioledb_modified - Check if specified attributes were modified between two tuples
 *
 * Compares the values of specific attributes between an old and new tuple slot
 * to determine if any modifications have occurred. This is primarily used during
 * UPDATE operations to distinguish between key and non-key updates.
 *
 * Parameters:
 *   oldSlot - The original tuple slot before modification
 *   newSlot - The new tuple slot with pending changes
 *   attrs   - Bitmap set indicating which attributes to check for modifications.
 *
 * Returns:
 *   true if any of the specified attributes have different values between
 *   the old and new slots, false if all specified attributes are unchanged.
 */
bool
tts_orioledb_modified(TupleTableSlot *oldSlot,
					  TupleTableSlot *newSlot,
					  Bitmapset *attrs)
{
	TupleDesc	tupdesc = oldSlot->tts_tupleDescriptor;
	int			attnum,
				maxAttr;

	maxAttr = bms_prev_member(attrs, -1) + FirstLowInvalidHeapAttributeNumber - 1;

	if (maxAttr < 0)
		return false;

	slot_getsomeattrs(oldSlot, maxAttr + 1);
	slot_getsomeattrs(newSlot, maxAttr + 1);

	attnum = -1;
	while ((attnum = bms_next_member(attrs, attnum)) >= 0)
	{
		int			i = attnum + FirstLowInvalidHeapAttributeNumber - 1;

		if (unlikely(i < 0))
			elog(ERROR, "invalid attribute number %d", i);
		else
		{
			Form_pg_attribute att = TupleDescAttr(tupdesc, i);
			Datum		val1 = oldSlot->tts_values[i],
						val2 = newSlot->tts_values[i];
			bool		isnull1 = oldSlot->tts_isnull[i],
						isnull2 = newSlot->tts_isnull[i];

			if (isnull1 != isnull2)
				return true;

			if (isnull1)
				continue;

			if (!datumIsEqual(val1, val2, att->attbyval, att->attlen))
				return true;
		}
	}
	return false;
}

void
tts_orioledb_set_ctid(TupleTableSlot *slot, ItemPointer iptr)
{
	OTableSlot *oslot = (OTableSlot *) slot;

	slot->tts_tid = *iptr;
	if (!O_TUPLE_IS_NULL(oslot->tuple) &&
		oslot->ixnum == PrimaryIndexNumber &&
		oslot->leafTuple)
		o_tuple_set_ctid(oslot->tuple, iptr);
}

const TupleTableSlotOps TTSOpsOrioleDB = {
	.base_slot_size = sizeof(OTableSlot),
	.init = tts_orioledb_init,
	.release = tts_orioledb_release,
	.clear = tts_orioledb_clear,
	.getsomeattrs = tts_orioledb_getsomeattrs,
	.getsysattr = tts_orioledb_getsysattr,
	.materialize = tts_orioledb_materialize,
	.copyslot = tts_orioledb_copyslot,

	/*
	 * A virtual tuple table slot can not "own" a heap tuple or a minimal
	 * tuple.
	 */
	.get_heap_tuple = NULL,
	.get_minimal_tuple = NULL,
	.copy_heap_tuple = tts_orioledb_copy_heap_tuple,
	.copy_minimal_tuple = tts_orioledb_copy_minimal_tuple
};
