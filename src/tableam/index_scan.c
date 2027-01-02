/*-------------------------------------------------------------------------
 *
 * index_scan.c
 *		Routines for index scan of orioledb table
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/tableam/index_scan.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "orioledb.h"

#include "btree/io.h"
#include "btree/fastpath.h"
#include "btree/iterator.h"
#include "tableam/bitmap_scan.h"
#include "tableam/index_scan.h"
#include "tableam/descr.h"
#include "tableam/key_range.h"
#include "tableam/tree.h"
#include "tuple/slot.h"

#include "access/nbtree.h"
#include "access/skey.h"
#include "executor/nodeIndexscan.h"
#if PG_VERSION_NUM >= 180000
#include "commands/explain_format.h"
#include "utils/datum.h"
#endif
#include "parser/parse_coerce.h"
#include "pgstat.h"

static void eanalyze_counter_explain(OEACallsCounter *counter, char *label,
									 char *ix_name, ExplainState *es);

#if PG_VERSION_NUM >= 180000
void
init_index_scan_state(OPlanState *o_plan_state, OScanState *ostate,
					  Relation index, ExprContext *econtext, Snapshot snapshot,
					  IndexRuntimeKeyInfo **runtimeKeys, int *numRuntimeKeys,
					  ScanKeyData **scanKeys, int *numScanKeys)
#else
void
init_index_scan_state(OPlanState *o_plan_state, OScanState *ostate,
					  Relation index, ExprContext *econtext,
					  IndexRuntimeKeyInfo **runtimeKeys, int *numRuntimeKeys,
					  ScanKeyData **scanKeys, int *numScanKeys)
#endif
{
	IndexScanDesc scan;

	ExecIndexBuildScanKeys(o_plan_state->plan_state, index, ostate->indexQuals, false, scanKeys,
						   numScanKeys, runtimeKeys, numRuntimeKeys, NULL,
						   NULL);

	scan = btbeginscan(index, *numScanKeys, 0);
	ostate->scandesc = *scan;
	pfree(scan);
	scan = &ostate->scandesc;

	/*
	 * For parallel-aware index scans, the parallel state is managed through
	 * OScanState.pidxscan rather than the standard IndexScanDescData
	 * parallel_scan.  Leave parallel_scan NULL in that case since we don't
	 * use the standard parallel index scan infrastructure.
	 */
	scan->parallel_scan = NULL;
	scan->xs_temp_snap = false;
#if PG_VERSION_NUM >= 180000
	scan->xs_snapshot = snapshot;
#endif
}

static bool
row_key_tuple_is_valid(OBtreeRowKeyBound *row_key, OTuple tup, OIndexDescr *id,
					   bool low)
{
	int			rowkeynum;
	bool		valid = true;

	for (rowkeynum = 0; rowkeynum < row_key->nkeys; rowkeynum++)
	{
		OBTreeValueBound *subkey1 = &row_key->keys[rowkeynum];
		uint8		flags = subkey1->flags;
		int			keynum = row_key->keynums[rowkeynum];

		if (!(flags & O_VALUE_BOUND_UNBOUNDED))
		{
			int			attnum;
			bool		isnull;
			Datum		value;
			int			cmp;
			int			valid_cmp;

			attnum = OIndexKeyAttnumToTupleAttnum(BTreeKeyLeafTuple,
												  id, keynum + 1);
			value = o_fastgetattr(tup, attnum, id->leafTupdesc,
								  &id->leafSpec, &isnull);
			cmp = o_idx_cmp_range_key_to_value(subkey1,
											   &id->fields[keynum],
											   value, isnull);
			if (!(flags & O_VALUE_BOUND_NULL) && isnull)
				valid = false;

			valid_cmp = low ? cmp > 0 : cmp < 0;

			if (valid_cmp)
				valid = false;
			else if (!valid_cmp && cmp != 0 && rowkeynum < row_key->nkeys - 1)
				break;
		}
		if (!valid)
			break;
	}

	return valid;
}

/*
 * Returns false if is_tuple_valid() accepts every tuple of the key range:
 * there are no array keys or row keys, and the columns it checks are
 * unbounded.
 */
static bool
tuple_valid_check_needed(OBTreeKeyRange *range, BTScanOpaque so,
						 int numPrefixExactKeys)
{
	int			i;

	if (so->numArrayKeys != 0)
		return true;
	if (range->low.n_row_keys != 0 || range->high.n_row_keys != 0)
		return true;

	for (i = numPrefixExactKeys + 1; i < range->low.nkeys; i++)
	{
		if (!(range->low.keys[i].flags & O_VALUE_BOUND_UNBOUNDED) ||
			!(range->high.keys[i].flags & O_VALUE_BOUND_UNBOUNDED))
			return true;
	}

	return false;
}

static bool
is_tuple_valid(OTuple tup, OIndexDescr *id, OBTreeKeyRange *range,
			   BTScanOpaque so, int numPrefixExactKeys)
{
	int			i;
	OBTreeKeyBound *low = &range->low;
	OBTreeKeyBound *high = &range->high;
	bool		valid = true;
	int			keynum;
	BTArrayKeyInfo *arrayKeys = so->arrayKeys;

	Assert(low->nkeys == high->nkeys);

	for (i = numPrefixExactKeys + 1; valid && i < low->nkeys; i++)
	{
		int			attnum;
		bool		isnull;
		Datum		value;

		/* A column unbounded on both sides can't fail; don't fetch it */
		if ((low->keys[i].flags & O_VALUE_BOUND_UNBOUNDED) &&
			(high->keys[i].flags & O_VALUE_BOUND_UNBOUNDED))
			continue;

		attnum = OIndexKeyAttnumToTupleAttnum(BTreeKeyLeafTuple, id, i + 1);
		value = o_fastgetattr(tup, attnum, id->leafTupdesc,
							  &id->leafSpec, &isnull);

		if (!(low->keys[i].flags & O_VALUE_BOUND_UNBOUNDED))
		{
			if (!(low->keys[i].flags & (O_VALUE_BOUND_NULL |
										O_VALUE_BOUND_NULLS_IN_ORDER)) &&
				isnull)
				valid = false;
			if (valid &&
				(o_idx_cmp_range_key_to_value(&low->keys[i], &id->fields[i],
											  value, isnull) > 0))
				valid = false;
		}

		if (valid && !(high->keys[i].flags & O_VALUE_BOUND_UNBOUNDED))
		{
			if (!(high->keys[i].flags & (O_VALUE_BOUND_NULL |
										 O_VALUE_BOUND_NULLS_IN_ORDER)) &&
				isnull)
				valid = false;
			if (valid &&
				(o_idx_cmp_range_key_to_value(&high->keys[i], &id->fields[i],
											  value, isnull) < 0))
				valid = false;
		}
	}

	for (keynum = 0; valid && keynum < low->n_row_keys; keynum++)
	{
		if (!row_key_tuple_is_valid(&low->row_keys[keynum],
									tup, id, true))
			valid = false;
	}

	for (keynum = 0; valid && keynum < high->n_row_keys; keynum++)
	{
		if (!row_key_tuple_is_valid(&high->row_keys[keynum],
									tup, id, false))
			valid = false;
	}

	/*
	 * Array membership test.  Like the checks above, it runs only while the
	 * tuple is still valid.  A binary search wastes time on a tuple that the
	 * bounds already rejected.  Such a tuple usually has a NULL in the array
	 * column.
	 */
	for (i = 0; valid && i < so->numArrayKeys; i++)
	{
		BTArrayKeyInfo *arrayKey = arrayKeys + i;
		ScanKey		key = so->keyData + arrayKey->scan_key;

		Assert((key->sk_flags & SK_SEARCHARRAY) &&
			   key->sk_strategy == BTEqualStrategyNumber);

#if PG_VERSION_NUM >= 180000

		/*
		 * Skip scan bounds are dynamic and checked earlier, no need for array
		 * element matches
		 */
		if (key->sk_flags & SK_BT_SKIP)
		{
			Assert(arrayKey->num_elems == -1);
			continue;
		}
#endif

		if (arrayKey->scan_key >= numPrefixExactKeys)
		{
			int			lo = 0;
			int			hi = arrayKey->num_elems - 1;
			bool		isnull;
			int			attnum = OIndexKeyAttnumToTupleAttnum(BTreeKeyLeafTuple,
															  id,
															  key->sk_attno);
			Datum		value = o_fastgetattr(tup, attnum, id->leafTupdesc,
											  &id->leafSpec, &isnull);
			bool		found = false;
			OBTreeValueBound *bound = &low->keys[key->sk_attno - 1];
			OIndexField *field = &id->fields[key->sk_attno - 1];
			OComparator *comparator;

			Assert(arrayKey->num_elems > 0);

			/*
			 * btree operators are strict.  A NULL matches no element, and
			 * preprocessing already removed the NULL elements.  The
			 * comparator must not see the NULL.  For a by-reference type, the
			 * comparator reads the NULL as a value and dereferences a null
			 * pointer.
			 */
			if (isnull)
			{
				valid = false;
				break;
			}

			/*
			 * The array elements are sorted in index-column order, so the
			 * membership test is a binary search rather than a linear scan.
			 * Pick the comparator once (out of the loop): a coercible bound
			 * uses the field comparator, otherwise the bound's own one.  The
			 * comparator orders by the datum's ascending value, so flip its
			 * result for a descending column to match the element order.
			 */
			if (o_bound_is_coercible(bound, field))
				comparator = field->comparator;
			else
				comparator = bound->comparator;

			while (lo <= hi)
			{
				int			mid = lo + (hi - lo) / 2;
				int			cmp;

				cmp = o_call_comparator(comparator, value,
										arrayKey->elem_values[mid]);
				if (!field->ascending)
					cmp = -cmp;
				if (cmp == 0)
				{
					found = true;
					break;
				}
				else if (cmp < 0)
					hi = mid - 1;
				else
					lo = mid + 1;
			}

			if (!found)
				valid = false;
		}
	}

	return valid;
}

#if PG_VERSION_NUM >= 180000
/*
 * Vendored copies of nbtree's static array-advancement primitives.
 *
 * Upstream PG18 (commit 92fe23d93aa) added btree skip scan via the static
 * helpers _bt_array_set_low_or_high and _bt_skiparray_set_element in
 * nbtutils.c.  OrioleDB drives its scan loop from key-range bounds rather
 * than per-tuple btree callbacks and needs to call these primitives directly
 * to reset and pin skip arrays between ranges; they are not exported via
 * nbtree.h.
 *
 * The copies below are kept structurally identical to upstream so future
 * rebases can diff them mechanically.  They only touch public fields of
 * BTArrayKeyInfo / ScanKey; no nbtree internals beyond the public header.
 */
static void
o_bt_array_set_low_or_high(Relation rel, ScanKey skey, BTArrayKeyInfo *array,
						   bool low_not_high)
{
	Assert(skey->sk_flags & SK_SEARCHARRAY);

	if (array->num_elems != -1)
	{
		int			set_elem = 0;

		Assert(!(skey->sk_flags & SK_BT_SKIP));

		if (!low_not_high)
			set_elem = array->num_elems - 1;

		array->cur_elem = set_elem;
		skey->sk_argument = array->elem_values[set_elem];
		return;
	}

	Assert(skey->sk_flags & SK_BT_SKIP);
	Assert(array->num_elems == -1);

	if (!array->attbyval && skey->sk_argument)
		pfree(DatumGetPointer(skey->sk_argument));

	skey->sk_argument = (Datum) 0;
	skey->sk_flags &= ~(SK_SEARCHNULL | SK_ISNULL |
						SK_BT_MINVAL | SK_BT_MAXVAL |
						SK_BT_NEXT | SK_BT_PRIOR);

	if (array->null_elem &&
		(low_not_high == ((skey->sk_flags & SK_BT_NULLS_FIRST) != 0)))
		skey->sk_flags |= (SK_SEARCHNULL | SK_ISNULL);
	else if (low_not_high)
		skey->sk_flags |= SK_BT_MINVAL;
	else
		skey->sk_flags |= SK_BT_MAXVAL;
}

/*
 * Pin a skip array to a concrete leading-column value from an in-flight
 * tuple.  This is the orioledb counterpart of upstream's
 * _bt_skiparray_set_element: it clears the MINVAL/MAXVAL/NEXT/PRIOR
 * sentinel/transition flags and copies the tuple's datum into
 * sk_argument so that the next o_key_data_to_key_range() call computes a
 * point bound at this distinct leading value.
 */
static void
o_bt_skiparray_set_element_from_tuple(ScanKey skey, BTArrayKeyInfo *array,
									  Datum tupdatum, bool tupnull)
{
	Assert(skey->sk_flags & SK_BT_SKIP);
	Assert(skey->sk_flags & SK_SEARCHARRAY);
	Assert(array->num_elems == -1);

	if (tupnull)
	{
		Assert(array->null_elem);

		if (!array->attbyval && skey->sk_argument)
			pfree(DatumGetPointer(skey->sk_argument));
		skey->sk_argument = (Datum) 0;
		skey->sk_flags &= ~(SK_BT_MINVAL | SK_BT_MAXVAL |
							SK_BT_NEXT | SK_BT_PRIOR);
		skey->sk_flags |= (SK_SEARCHNULL | SK_ISNULL);
		return;
	}

	if (!array->attbyval && skey->sk_argument)
		pfree(DatumGetPointer(skey->sk_argument));
	skey->sk_flags &= ~(SK_SEARCHNULL | SK_ISNULL |
						SK_BT_MINVAL | SK_BT_MAXVAL |
						SK_BT_NEXT | SK_BT_PRIOR);
	skey->sk_argument = datumCopy(tupdatum, array->attbyval, array->attlen);
}
#endif

static bool
o_bt_advance_array_keys_increment(OScanState *ostate, ScanDirection dir)
{
	IndexScanDesc scan = &ostate->scandesc;
	BTScanOpaque so = (BTScanOpaque) scan->opaque;
#if PG_VERSION_NUM >= 180000
	Relation	rel = scan->indexRelation;
#endif
	int			i;
	bool		have_array_keys = false;

	/*
	 * We must advance the last array key most quickly, since it will
	 * correspond to the lowest-order index column among the available
	 * qualifications
	 */
	for (i = so->numArrayKeys - 1; i >= 0; i--)
	{
		BTArrayKeyInfo *curArrayKey = &so->arrayKeys[i];
		ScanKey		skey = &so->keyData[curArrayKey->scan_key];
		int			cur_elem = curArrayKey->cur_elem;
		int			num_elems = curArrayKey->num_elems;
		bool		rolled = false;

		have_array_keys = true;

#if PG_VERSION_NUM >= 180000

		/*
		 * Skip arrays (PG18+) drive per-distinct-value iteration. Handle them
		 * before the trailing-array check because numPrefixExactKeys caps
		 * itself at the skip array's scan_key (via
		 * o_adjust_num_prefix_exact_keys), so the trailing check would
		 * otherwise short-circuit the skip array's own advancement.
		 *
		 * Strategy: surface SK_BT_NEXT (forward) / SK_BT_PRIOR (backward) on
		 * the skip array's scan key instead of using SkipSupport's
		 * increment/decrement directly.  The flag makes
		 * o_key_data_to_key_range produce an exclusive bound past
		 * sk_argument; the iterator then probes for the next actual leading
		 * value present in the index, and o_iterate_index pins sk_argument to
		 * that tuple's value. Termination is natural: if no tuple is found
		 * past sk_argument (within low_compare..high_compare), the iterator
		 * returns NULL and the scan ends.
		 *
		 * Pre-check the relevant compare bound before setting the transition
		 * flag so we don't keep iterating once sk_argument has reached the
		 * global edge of the skip array.
		 */
		if (skey->sk_flags & SK_BT_SKIP)
		{
			ScanKey		bound_key;
			bool		exhausted;

			if (skey->sk_flags & (SK_BT_MINVAL | SK_BT_MAXVAL | SK_ISNULL))
			{
				/*
				 * Still on the initial sentinel: either o_iterate_index never
				 * saw a tuple from the broad probe, or it saw only
				 * NULL-leading tuples (which observe_tuple does not
				 * transition through -- see comment there).  Either way there
				 * is no concrete sk_argument to advance from, so reset for
				 * direction reversal and report exhaustion.
				 *
				 * Critically, ISNULL must be handled here and not fall
				 * through to the "concrete state" path below: that path sets
				 * SK_BT_NEXT/PRIOR on top of sk_argument, but sentinel-ISNULL
				 * state has sk_argument == 0, and a subsequent
				 * o_key_data_to_key_range build would pass that NULL datum
				 * into o_fill_key_bounds -> comparator, segfaulting on
				 * by-reference types (text, etc.).
				 */
				o_bt_array_set_low_or_high(rel, skey, curArrayKey,
										   ScanDirectionIsForward(dir));
				continue;
			}

			if (skey->sk_flags & (SK_BT_NEXT | SK_BT_PRIOR))
			{
				/*
				 * Already in transition state and the probe failed to find
				 * another tuple.  Reset and report exhaustion.
				 */
				skey->sk_flags &= ~(SK_BT_NEXT | SK_BT_PRIOR);
				o_bt_array_set_low_or_high(rel, skey, curArrayKey,
										   ScanDirectionIsForward(dir));
				continue;
			}

			bound_key = ScanDirectionIsForward(dir)
				? curArrayKey->high_compare
				: curArrayKey->low_compare;
			exhausted = false;
			if (bound_key)
			{
				/*
				 * Strategy <= for high_compare in forward scan, >= for
				 * low_compare in backward scan: if sk_argument already fails
				 * the bound, we've walked past the skip array's global edge.
				 */
				if (!DatumGetBool(FunctionCall2Coll(&bound_key->sk_func,
													bound_key->sk_collation,
													skey->sk_argument,
													bound_key->sk_argument)))
					exhausted = true;
			}

			if (exhausted)
			{
				o_bt_array_set_low_or_high(rel, skey, curArrayKey,
										   ScanDirectionIsForward(dir));
				continue;
			}

			/*
			 * Signal advancement to the next distinct value via the upstream
			 * NEXT/PRIOR flag mechanism.  sk_argument stays at the previous
			 * distinct value -- the iterator will probe past it.
			 */
			if (ScanDirectionIsForward(dir))
				skey->sk_flags |= SK_BT_NEXT;
			else
				skey->sk_flags |= SK_BT_PRIOR;
			return true;
		}
#endif

		if (curArrayKey->scan_key >= ostate->numPrefixExactKeys)
			continue;

		if (ScanDirectionIsForward(dir) && ++cur_elem >= num_elems)
		{
			cur_elem = 0;
			rolled = true;
		}
		else if (ScanDirectionIsBackward(dir) && --cur_elem < 0)
		{
			cur_elem = num_elems - 1;
			rolled = true;
		}

		curArrayKey->cur_elem = cur_elem;
		skey->sk_argument = curArrayKey->elem_values[cur_elem];
		if (!rolled)
			return true;

		/* Need to advance next array key, if any */
	}

	/*
	 * The array keys are now exhausted.  (There isn't actually a distinct
	 * state that represents array exhaustion, since index scans don't always
	 * end after btgettuple returns "false".)
	 *
	 * Restore the array keys to the state they were in immediately before we
	 * were called.  This ensures that the arrays only ever ratchet in the
	 * current scan direction.  Without this, scans would overlook matching
	 * tuples if and when the scan's direction was subsequently reversed.
	 */
	if (have_array_keys)
		_bt_start_array_keys(scan, -dir);

	return false;
}

#if PG_VERSION_NUM >= 180000
/*
 * Does the scan have any PG18 skip array?  A skip array (num_elems == -1)
 * carries a dynamic range (low_compare / high_compare) that changes from one
 * range to the next, so the o_key_data_update_array_key_range() shortcut --
 * which only refreshes fixed array element values -- cannot represent it and
 * switch_to_next_range() must rebuild the full key range instead.
 */
static bool
scan_has_skip_array(BTScanOpaque so)
{
	int			i;

	for (i = 0; i < so->numArrayKeys; i++)
		if (so->arrayKeys[i].num_elems == -1)
			return true;
	return false;
}
#endif

static bool
switch_to_next_range(OIndexDescr *indexDescr, OScanState *ostate,
					 MemoryContext tupleCxt)
{
	OBTreeKeyBound *bound;
	IndexScanDesc scan = &ostate->scandesc;
	BTScanOpaque so = (BTScanOpaque) scan->opaque;
	MemoryContext oldcontext;
	bool		result = true;

	if (!so->qual_ok)
		return false;

#if PG_VERSION_NUM >= 170000

	if (so->numArrayKeys)
	{
		if (ostate->curKeyRangeIsLoaded)
		{
			result = o_bt_advance_array_keys_increment(ostate, ostate->scanDir);
		}
		else
		{
			_bt_start_array_keys(scan, ostate->scanDir);
			result = true;
		}
	}
	else
	{
		if (ostate->curKeyRangeIsLoaded)
		{
			result = false;
			so->needPrimScan = false;
			so->scanBehind = false;
			/* elog(LOG, "no array keys"); */
		}
		else
		{
			result = true;
		}
	}
#else
	if (ostate->curKeyRangeIsLoaded)
		result = o_bt_advance_array_keys_increment(ostate, ostate->scanDir);
	else if (so->numArrayKeys)

		/*
		 * First range of an array scan: position the array keys at the
		 * scan-direction start (last element for a backward scan, first for
		 * forward).  Without this a backward scan starts on the smallest
		 * element and the first o_bt_advance_array_keys_increment() rolls off
		 * the low end, dropping every element but the smallest.  (PG17+ does
		 * this in the branch above.)
		 */
		_bt_start_array_keys(scan, ostate->scanDir);
#endif

	if (!result)
	{
		ostate->curKeyRangeIsLoaded = true;
		return false;
	}

	oldcontext = MemoryContextSwitchTo(ostate->cxt);

	if (!ostate->curKeyRangeIsLoaded
#if PG_VERSION_NUM >= 180000
	/* skip arrays have dynamic ranges: rebuild fully, see comment above */
		|| (so->numArrayKeys > 0 && scan_has_skip_array(so))
#endif
		)
		ostate->exact = o_key_data_to_key_range(&ostate->curKeyRange,
												so->keyData,
												so->numberOfKeys,
												(so->numArrayKeys > 0) ? so->arrayKeys : NULL,
												ostate->numPrefixExactKeys,
												indexDescr->nonLeafTupdesc->natts,
												indexDescr->fields,
												indexDescr->oids.datoid);
	else
		o_key_data_update_array_key_range(&ostate->curKeyRange,
										  so->keyData,
										  so->numberOfKeys,
										  (so->numArrayKeys > 0) ? so->arrayKeys : NULL,
										  ostate->numPrefixExactKeys,
										  indexDescr->nonLeafTupdesc->natts,
										  indexDescr->fields);
	ostate->curKeyRangeIsLoaded = true;
	ostate->tupleValidNeeded = tuple_valid_check_needed(&ostate->curKeyRange,
														so,
														ostate->numPrefixExactKeys);

	if (!ostate->exact)
	{
		bound = (ostate->scanDir == ForwardScanDirection
				 ? &ostate->curKeyRange.low
				 : &ostate->curKeyRange.high);

		/* Re-use the existing iterator when possible */
		if (!ostate->iterator)
			ostate->iterator = o_btree_iterator_create(&indexDescr->desc,
													   (Pointer) bound,
													   BTreeKeyBound,
													   &ostate->oSnapshot,
													   ostate->scanDir);
		else
			o_btree_iterator_advance(ostate->iterator,
									 (Pointer) bound,
									 BTreeKeyBound);
		o_btree_iterator_set_tuple_ctx(ostate->iterator, tupleCxt);
		o_btree_iterator_set_interruptible(ostate->iterator);
	}

#if PG_VERSION_NUM >= 180000

	/*
	 * Mark the iterator as a probe range when any skip array is in its
	 * sentinel (MINVAL/MAXVAL/SearchNull-initial) or transition
	 * (SK_BT_NEXT/SK_BT_PRIOR) state.  o_iterate_index will use the first
	 * non-NULL tuple to pin sk_argument and reopen with a narrow point bound.
	 * If no tuple is found, the iterator simply returns NULL and the scan
	 * terminates.
	 */
	ostate->skipScanProbePending = false;
	if (so->numArrayKeys > 0)
	{
		for (int i = 0; i < so->numArrayKeys; i++)
		{
			ScanKey		skey = &so->keyData[so->arrayKeys[i].scan_key];

			if ((skey->sk_flags & SK_BT_SKIP) &&
				(skey->sk_flags & (SK_BT_MINVAL | SK_BT_MAXVAL | SK_ISNULL |
								   SK_BT_NEXT | SK_BT_PRIOR)))
			{
				ostate->skipScanProbePending = true;
				break;
			}
		}
	}
#endif

	MemoryContextSwitchTo(oldcontext);

	return true;
}

#if PG_VERSION_NUM >= 180000
/*
 * After o_iterate_index fetches the first tuple over a probe range,
 * use the tuple's leading-column value to pin each prefix skip
 * array's sk_argument.  The next iterator reopen with the updated
 * scan-key state will build a narrow point bound on that value via
 * o_key_data_to_key_range.
 *
 * Returns true if at least one skip array was transitioned (caller
 * should reopen the iterator); false otherwise.
 */
static bool
o_skip_arrays_observe_tuple(OIndexDescr *indexDescr, OScanState *ostate,
							OTuple tup)
{
	IndexScanDesc scan = &ostate->scandesc;
	BTScanOpaque so = (BTScanOpaque) scan->opaque;
	bool		transitioned = false;

	if (so->numArrayKeys == 0)
		return false;

	for (int i = 0; i < so->numArrayKeys; i++)
	{
		BTArrayKeyInfo *array = &so->arrayKeys[i];
		ScanKey		skey = &so->keyData[array->scan_key];
		AttrNumber	attnum;
		Datum		value;
		bool		isnull;

		if (!(skey->sk_flags & SK_BT_SKIP))
			continue;

		/* Only act on a skip array that is in sentinel or transition. */
		if (!(skey->sk_flags &
			  (SK_BT_MINVAL | SK_BT_MAXVAL | SK_ISNULL |
			   SK_BT_NEXT | SK_BT_PRIOR)))
			continue;

		attnum = OIndexKeyAttnumToTupleAttnum(BTreeKeyLeafTuple, indexDescr,
											  skey->sk_attno);
		value = o_fastgetattr(tup, attnum, indexDescr->leafTupdesc,
							  &indexDescr->leafSpec, &isnull);

		/*
		 * Don't transition on a NULL leading-column value.  Pinning
		 * sk_argument to NULL via set_element_from_tuple lands the skip array
		 * in the SK_ISNULL state, which is flag-indistinguishable from the
		 * initial sentinel-NULL state that _bt_start_array_keys uses for
		 * nulls-last + null_elem=true.  Without a way to tell those apart,
		 * o_key_data_to_key_range falls back to the broad range -- which
		 * would re-open the same iterator and re-emit the same NULL-leading
		 * tuple, infinite-looping.  Leave the array in its current
		 * (transition or sentinel) state and let the active iterator continue
		 * from this position, emitting any further NULL-leading tuples that
		 * match the trailing predicates and then exhausting.  Skip-scan
		 * optimization is forfeited for the NULL band, but correctness is
		 * preserved.
		 */
		if (isnull)
			continue;

		o_bt_skiparray_set_element_from_tuple(skey, array, value, isnull);
		transitioned = true;
	}

	return transitioned;
}
#endif

OTuple
o_iterate_index(OIndexDescr *indexDescr, OScanState *ostate,
				CommitSeqNo *tupleCsn, MemoryContext tupleCxt,
				BTreeLocationHint *hint)
{
	OTuple		tup = {0};
	bool		tup_fetched = false;
	IndexScanDesc scan = &ostate->scandesc;
	BTScanOpaque so = (BTScanOpaque) scan->opaque;

	if (ostate->exact || ostate->curKeyRange.empty)
	{
		if (!switch_to_next_range(indexDescr, ostate, tupleCxt))
		{
			O_TUPLE_SET_NULL(tup);
			return tup;
		}

		/* The caller takes the range's rows from here, as a batch if it can */
		if (ostate->rangeStartOnly && !ostate->exact &&
			!ostate->curKeyRange.empty && ostate->iterator != NULL
#if PG_VERSION_NUM >= 180000
			&& !ostate->skipScanProbePending
#endif
			)
		{
			ostate->rangeStarted = true;
			O_TUPLE_SET_NULL(tup);
			return tup;
		}
	}

	do
	{
		OBTreeKeyBound *bound;
		bool		tup_is_valid = true;

		/*
		 * Check for interrupts between key ranges (array elements, skip scan
		 * probes).  The per-tuple path relies on the per-page-step check
		 * inside the iterator, matching nbtree's granularity.
		 */
		CHECK_FOR_INTERRUPTS();

		if (ostate->exact)
		{
			if (hint)
				hint->blkno = OInvalidInMemoryBlkno;

			if (!so->numArrayKeys)
			{
				tup = o_btree_find_tuple_by_key(&indexDescr->desc,
												&ostate->curKeyRange.low,
												BTreeKeyBound, &ostate->oSnapshot,
												tupleCsn, tupleCxt, hint);
			}
			else
			{
				if (!ostate->iterator)
				{
					tup = o_btree_find_tuples_start(&indexDescr->desc,
													&ostate->curKeyRange.low,
													BTreeKeyBound, &ostate->oSnapshot,
													ostate->scanDir,
													tupleCsn, tupleCxt, hint,
													NULL, NULL, NULL, &ostate->iterator);
					o_btree_iterator_set_interruptible(ostate->iterator);
				}
				else
				{
					tup = o_btree_find_tuples_continue(ostate->iterator,
													   &ostate->curKeyRange.low,
													   BTreeKeyBound,
													   tupleCsn, hint, NULL);
				}
			}
			if (!O_TUPLE_IS_NULL(tup))
				tup_fetched = true;
		}
		else if (ostate->iterator)
		{
			bound = (ostate->scanDir == ForwardScanDirection
					 ? &ostate->curKeyRange.high : &ostate->curKeyRange.low);

			do
			{
				tup = o_btree_iterator_fetch(ostate->iterator, tupleCsn,
											 bound, BTreeKeyBound,
											 true, hint);

				if (O_TUPLE_IS_NULL(tup))
					tup_is_valid = true;
				else
				{
					if (ostate->tupleValidNeeded)
						tup_is_valid = is_tuple_valid(tup, indexDescr,
													  &ostate->curKeyRange,
													  so,
													  ostate->numPrefixExactKeys);
					else
					{
						/* is_tuple_valid() has nothing to check */
						tup_is_valid = true;
						Assert(is_tuple_valid(tup, indexDescr,
											  &ostate->curKeyRange,
											  so,
											  ostate->numPrefixExactKeys));
					}
					if (tup_is_valid && indexDescr->desc.type == oIndexExclusion)
					{
						TupleDesc	tupdesc;
						OTupleFixedFormatSpec *spec;
						int			i,
									attnum;
						Datum		value;
						bool		isnull;

						tupdesc = indexDescr->leafTupdesc;
						spec = &indexDescr->leafSpec;

						for (i = 0; i < indexDescr->nKeyFields; i++)
						{
							OBTreeKeyBound *low = &ostate->curKeyRange.low;
							OBTreeValueBound *key = &low->keys[i];
							int			cmp;

							attnum = i + 1;
							value = o_fastgetattr(tup, attnum, tupdesc, spec, &isnull);

							if (!key->exclusion_fn)
								continue;

							/*
							 * Index operators are strict.  A NULL satisfies
							 * no scan key, so it matches no key and conflicts
							 * with no row.  The operator must not see it. For
							 * a by-reference type, the operator reads it as a
							 * value and dereferences a null pointer. For a
							 * by-value type, it reads the NULL as zero.
							 */
							if (isnull)
							{
								tup_is_valid = false;
								break;
							}

							cmp = o_call_exclusion_fn(key->exclusion_fn, key->value, value, indexDescr->fields[i].collation);

							if (cmp != 0)
							{
								tup_is_valid = false;
								break;
							}
						}
					}
					if (tup_is_valid)
						tup_fetched = true;
				}
			} while (!tup_is_valid);
		}
		else
		{
			O_TUPLE_SET_NULL(tup);
			tup_fetched = true;
		}

#if PG_VERSION_NUM >= 180000

		/*
		 * Probe-then-narrow.  The just-fetched tuple came from a range opened
		 * over one or more skip arrays in sentinel (initial broad probe) or
		 * transition (post-advance) state. Pin each such skip array's
		 * sk_argument to this tuple's leading-column value, drop the
		 * broad/probe iterator, and reopen with a narrow point-bound range
		 * for that distinct value via inline key-range rebuild.  Subsequent
		 * matching tuples come from the narrow iterator; when it exhausts,
		 * o_bt_advance_array_keys_increment sets SK_BT_NEXT (or SK_BT_PRIOR
		 * for backward) so the next probe range opens past sk_argument.
		 * Termination is natural: if a probe finds no tuple within
		 * low_compare..high_compare, the iterator returns NULL and the scan
		 * ends.
		 *
		 * Do not emit this probe tuple yet -- the narrow iterator's first
		 * fetch will return the same row.  Loop back and let the narrow
		 * iterator drive emission.
		 */
		if (tup_fetched && !O_TUPLE_IS_NULL(tup) &&
			ostate->skipScanProbePending)
		{
			MemoryContext oldcontext;

			ostate->skipScanProbePending = false;

			/*
			 * Switch to scan-lifetime context before observe_tuple so
			 * datumCopy() into sk_argument lands in ostate->cxt, not in
			 * whatever short-lived context the executor called us from --
			 * sk_argument must survive across iterator rebuild.
			 */
			oldcontext = MemoryContextSwitchTo(ostate->cxt);
			if (o_skip_arrays_observe_tuple(indexDescr, ostate, tup))
			{
				/*
				 * Rebuild iterator inline.  Avoid switch_to_next_range: its
				 * curKeyRangeIsLoaded=false branch would call
				 * _bt_start_array_keys and overwrite the pin; its
				 * curKeyRangeIsLoaded=true branch would advance past it.
				 */
				if (ostate->iterator != NULL)
				{
					btree_iterator_free(ostate->iterator);
					ostate->iterator = NULL;
				}

				ostate->exact = o_key_data_to_key_range(&ostate->curKeyRange,
														so->keyData,
														so->numberOfKeys,
														(so->numArrayKeys > 0) ? so->arrayKeys : NULL,
														ostate->numPrefixExactKeys,
														indexDescr->nonLeafTupdesc->natts,
														indexDescr->fields,
														indexDescr->oids.datoid);

				/* Recompute for the new range */
				ostate->tupleValidNeeded =
					tuple_valid_check_needed(&ostate->curKeyRange, so,
											 ostate->numPrefixExactKeys);

				if (!ostate->exact && !ostate->curKeyRange.empty)
				{
					OBTreeKeyBound *new_bound;

					new_bound = (ostate->scanDir == ForwardScanDirection
								 ? &ostate->curKeyRange.low
								 : &ostate->curKeyRange.high);
					ostate->iterator = o_btree_iterator_create(&indexDescr->desc,
															   (Pointer) new_bound,
															   BTreeKeyBound,
															   &ostate->oSnapshot,
															   ostate->scanDir);
					o_btree_iterator_set_tuple_ctx(ostate->iterator, tupleCxt);
					o_btree_iterator_set_interruptible(ostate->iterator);
				}
				MemoryContextSwitchTo(oldcontext);

				tup_fetched = false;
				O_TUPLE_SET_NULL(tup);
				continue;
			}
			MemoryContextSwitchTo(oldcontext);
		}
#endif

		if (!tup_fetched &&
			!switch_to_next_range(indexDescr, ostate, tupleCxt))
		{
			O_TUPLE_SET_NULL(tup);
			tup_fetched = true;
		}
	} while (!tup_fetched);
	return tup;
}

/*
 * _bt_preprocess_keys() looks up the catalog to compare cross-type keys, and
 * that processes invalidations.  The callers hold pointers into the
 * descriptors those would rebuild, so the invalidations have to wait.
 */
void
o_preprocess_keys(IndexScanDesc scan)
{
	bool		was_saving = o_start_saving_inval_messages();

	_bt_preprocess_keys(scan);
	o_stop_saving_inval_messages(was_saving);
}

OTuple
o_index_scan_getnext(OTableDescr *descr, OScanState *ostate,
					 CommitSeqNo *tupleCsn, bool scan_primary,
					 MemoryContext tupleCxt, BTreeLocationHint *hint)
{
	OIndexDescr *id = descr->indices[ostate->ixNum];
	OTuple		tup;

	/*
	 * Cleared below, or by reset_filling_descrs() if an error, such as a
	 * query cancel taken in o_iterate_index(), skips that.
	 */
	descr->noInvalidation = true;

	if (!ostate->curKeyRangeIsLoaded)
	{
		BTScanOpaque so = (BTScanOpaque) ostate->scandesc.opaque;

		if (so->numArrayKeys)
		{
			/* punt if we have any unsatisfiable array keys */
			if (so->numArrayKeys < 0)
			{
				O_TUPLE_SET_NULL(tup);
				descr->noInvalidation = false;
				/* cppcheck-suppress uninitvar */
				return tup;
			}
		}
		o_preprocess_keys(&ostate->scandesc);
		ostate->numPrefixExactKeys =
			o_adjust_num_prefix_exact_keys(so, ostate->numPrefixExactKeys);
		ostate->curKeyRange.empty = true;

		pgstat_count_index_scan(ostate->scandesc.indexRelation);
#if PG_VERSION_NUM >= 180000

		/*
		 * Match upstream AMs (nbtsearch.c::_bt_first et al.) and bump the
		 * PG18 EXPLAIN ANALYZE "Index Searches" counter once per descent from
		 * root.  This is the same point at which we account a logical index
		 * scan for pgstat.
		 */
		if (ostate->scandesc.instrument)
			ostate->scandesc.instrument->nsearches++;
#endif
	}

	while (true)
	{
		tup = o_iterate_index(id, ostate, tupleCsn, tupleCxt,
							  ostate->ixNum == PrimaryIndexNumber ? hint : NULL);
		if (!scan_primary || O_TUPLE_IS_NULL(tup))
			break;

		/*
		 * if we should fetch tuple from primary and the current index is
		 * secondary
		 *
		 * o_exec_parallel_idx_scan() repeats this lookup for the parallel
		 * scan; keep the two in sync.
		 */
		if (ostate->ixNum != PrimaryIndexNumber)
		{
			OBTreeKeyBound bound;
			OTuple		ptup;
			OIndexDescr *primary = GET_PRIMARY(descr);

			/* fetch primary index key from tuple and search raw tuple */
			o_fill_pindex_tuple_key_bound(&id->desc, tup, &bound);

			if (hint)
			{
				hint->blkno = OInvalidInMemoryBlkno;
				hint->pageChangeCount = 0;
			}

			ptup = o_btree_find_tuple_by_key(&primary->desc,
											 (Pointer) &bound, BTreeKeyBound,
											 &ostate->oSnapshot, tupleCsn,
											 tupleCxt, hint);
			pfree(tup.data);
			tup = ptup;

			/*
			 * in concurrent DELETE/UPDATE it might happen, we should to try
			 * fetch next tuple
			 */
			if (O_TUPLE_IS_NULL(tup))
				continue;
		}
		break;
	}
	descr->noInvalidation = false;
	return tup;
}

/*
 * Downlink filter for a parallel scan over "col = ANY (array)".
 *
 * A parallel scan hands out level-1 downlinks, so it cannot turn an array
 * into one descent per element the way the serial scan does (see
 * switch_to_next_range()); its key range is the union
 * [smallest element, largest element].  For a sparse array -- IN (1, 1000000)
 * -- that union spans nearly the whole index, and every leaf in between would
 * be read only to have all of its rows rejected by is_tuple_valid().
 *
 * A leaf whose key range holds no array element cannot hold a matching row,
 * so it does not have to be read at all.  Rejecting those downlinks brings
 * the pages read back to what the per-element scan reads, leaving only the
 * level-1 internal chain -- a small fraction of the tree -- walked in full.
 *
 * This applies to an array on the index's leading column.  An array on a
 * later column is interleaved with every value of the leading column, so page
 * granularity buys nothing there and the union range stands.
 */
typedef struct
{
	OIndexDescr *indexDescr;
	BTArrayKeyInfo *arrayKey;
	OComparator *comparator;
	bool		ascending;
} OArrayDownlinkFilter;

/*
 * Compare an array element against a boundary value in index order (the order
 * elem_values is sorted in), mirroring the membership test in
 * is_tuple_valid().
 */
static inline int
array_elem_cmp(OArrayDownlinkFilter *filter, Datum elem, Datum boundary)
{
	int			cmp = o_call_comparator(filter->comparator, elem, boundary);

	return filter->ascending ? cmp : -cmp;
}

/*
 * Does the key range [low, high) hold any array element?
 *
 * A NULL boundary is the corresponding infinity.  The test is on the leading
 * key column alone, which makes it conservative on the high side -- high is
 * an exclusive whole-key bound, while a leading value equal to high's leading
 * value may still sort below it -- and conservative is the safe direction: it
 * can admit a page with no match, never reject one with a match.
 */
static bool
o_array_downlink_is_valid(OTuple low, OTuple high, void *arg)
{
	OArrayDownlinkFilter *filter = (OArrayDownlinkFilter *) arg;
	OIndexDescr *id = filter->indexDescr;
	BTArrayKeyInfo *arrayKey = filter->arrayKey;
	int			attnum = OIndexKeyAttnumToTupleAttnum(BTreeKeyNonLeafKey, id, 1);
	Datum		boundary;
	bool		isnull;
	int			lo = 0,
				hi = arrayKey->num_elems - 1;

	Assert(arrayKey->num_elems > 0);

	/*
	 * Find the first element at or after the low boundary.  Elements are
	 * sorted in index order, so this is a binary search.
	 */
	if (!O_TUPLE_IS_NULL(low))
	{
		boundary = o_fastgetattr(low, attnum, id->nonLeafTupdesc,
								 &id->nonLeafSpec, &isnull);

		/* A NULL boundary sorts outside the elements; do not filter on it. */
		if (isnull)
			return true;

		while (lo <= hi)
		{
			int			mid = lo + (hi - lo) / 2;

			if (array_elem_cmp(filter, arrayKey->elem_values[mid], boundary) < 0)
				lo = mid + 1;
			else
				hi = mid - 1;
		}
	}

	/* Every element sorts below the page. */
	if (lo >= arrayKey->num_elems)
		return false;

	if (O_TUPLE_IS_NULL(high))
		return true;

	boundary = o_fastgetattr(high, attnum, id->nonLeafTupdesc,
							 &id->nonLeafSpec, &isnull);
	if (isnull)
		return true;

	return array_elem_cmp(filter, arrayKey->elem_values[lo], boundary) <= 0;
}

static BTreeSeqScanCallbacks arrayDownlinkCallbacks = {
	.isRangeValid = o_array_downlink_is_valid,
	.getNextKey = NULL
};

/*
 * Build the downlink filter, or return NULL when this scan cannot use one:
 * no array on the leading column, or a leading skip array (PG18), whose
 * elements are not enumerated.
 */
static OArrayDownlinkFilter *
o_make_array_downlink_filter(OScanState *ostate, OIndexDescr *indexDescr)
{
	BTScanOpaque so = (BTScanOpaque) ostate->scandesc.opaque;
	OIndexField *field = &indexDescr->fields[0];
	OBTreeValueBound *bound = &ostate->curKeyRange.low.keys[0];
	int			i;

	if (so->numArrayKeys <= 0 || ostate->curKeyRange.empty)
		return NULL;

	for (i = 0; i < so->numArrayKeys; i++)
	{
		BTArrayKeyInfo *arrayKey = &so->arrayKeys[i];
		ScanKey		key = so->keyData + arrayKey->scan_key;
		OArrayDownlinkFilter *filter;

		/* Only the leading index column gives page-level selectivity. */
		if (key->sk_attno != 1)
			continue;

		/* A skip array does not enumerate its elements. */
		if (arrayKey->num_elems <= 0)
			continue;

		/*
		 * ostate->cxt outlives the scan it is attached to: a rescan frees the
		 * scan before resetting the context (o_rescan_custom_scan()).
		 */
		filter = (OArrayDownlinkFilter *)
			MemoryContextAlloc(ostate->cxt, sizeof(OArrayDownlinkFilter));
		filter->indexDescr = indexDescr;
		filter->arrayKey = arrayKey;
		filter->ascending = field->ascending;

		/* Same comparator choice as the per-tuple test in is_tuple_valid(). */
		if (o_bound_is_coercible(bound, field))
			filter->comparator = field->comparator;
		else
			filter->comparator = bound->comparator;

		return filter;
	}

	return NULL;
}

static BTreeSeqScan *
o_exec_parallel_idx_scan_new_seqscan(OScanState *ostate,
									 OIndexDescr *indexDescr)
{
	BTreeSeqScan *seqScan;
	OArrayDownlinkFilter *filter;

	seqScan = make_btree_seq_scan(&indexDescr->desc,
								  &ostate->oSnapshot,
								  ostate->pidxscan);

	if (!ostate->curKeyRange.empty)
		btree_seq_scan_set_range_filter(seqScan, &ostate->curKeyRange);

	filter = o_make_array_downlink_filter(ostate, indexDescr);
	if (filter)
		btree_seq_scan_set_callbacks(seqScan, &arrayDownlinkCallbacks, filter);

	/*
	 * An ordered parallel path reads on-disk downlinks inline in the plan's
	 * scan direction so each worker emits a sorted stream (for Gather Merge).
	 */
	if (ostate->ordered)
		btree_seq_scan_set_ordered(seqScan, true, ostate->scanDir);

	return seqScan;
}

static void
o_exec_parallel_idx_scan_load_keyrange(OScanState *ostate,
									   OIndexDescr *indexDescr,
									   MemoryContext tupleCxt)
{
	BTScanOpaque so = (BTScanOpaque) ostate->scandesc.opaque;
	MemoryContext oldcontext;

	if (ostate->curKeyRangeIsLoaded)
		return;

	ostate->curKeyRangeIsLoaded = true;

	if (so->numArrayKeys)
	{
		/* punt if we have any unsatisfiable array keys */
		if (so->numArrayKeys < 0)
		{
			ostate->curKeyRange.empty = true;
			return;
		}

		_bt_start_array_keys(&ostate->scandesc, ostate->scanDir);
	}
	o_preprocess_keys(&ostate->scandesc);
	ostate->numPrefixExactKeys =
		o_adjust_num_prefix_exact_keys(so, ostate->numPrefixExactKeys);
	ostate->curKeyRange.empty = true;

	pgstat_count_index_scan(ostate->scandesc.indexRelation);
#if PG_VERSION_NUM >= 180000

	/*
	 * Match upstream AMs (nbtsearch.c::_bt_first et al.) and bump the PG18
	 * EXPLAIN ANALYZE "Index Searches" counter once per descent from root.
	 * This is the same point at which we account a logical index scan for
	 * pgstat.
	 */
	if (ostate->scandesc.instrument)
		ostate->scandesc.instrument->nsearches++;
#endif

	oldcontext = MemoryContextSwitchTo(ostate->cxt);
	ostate->exact = o_key_data_to_key_range(&ostate->curKeyRange,
											so->keyData,
											so->numberOfKeys,
											(so->numArrayKeys > 0) ? so->arrayKeys : NULL,
											0,
											indexDescr->nonLeafTupdesc->natts,
											indexDescr->fields,
											indexDescr->oids.datoid);
	MemoryContextSwitchTo(oldcontext);
}

static TupleTableSlot *
o_exec_parallel_idx_scan(OScanState *ostate, ScanState *ss)
{
	OTableDescr *descr = relation_get_descr(ss->ss_currentRelation);
	OIndexDescr *indexDescr = descr->indices[ostate->ixNum];
	MemoryContext tupleCxt = ss->ss_ScanTupleSlot->tts_mcxt;

	if (ostate->seqScan == NULL)
	{
		Assert(ostate->pidxscan != NULL);
		Assert(ostate->scanDir == ForwardScanDirection ||
			   ostate->scanDir == BackwardScanDirection);

		o_exec_parallel_idx_scan_load_keyrange(ostate, indexDescr, tupleCxt);

		if (ostate->curKeyRange.empty)
			return ExecClearTuple(ss->ss_ScanTupleSlot);

		ostate->seqScan = o_exec_parallel_idx_scan_new_seqscan(ostate,
															   indexDescr);
	}

	while (true)
	{
		BTreeLocationHint hint = {OInvalidInMemoryBlkno, 0};
		CommitSeqNo tupleCsn;
		OTuple		tuple;
		BTScanOpaque so = (BTScanOpaque) ostate->scandesc.opaque;

		tuple = btree_seq_scan_getnext(ostate->seqScan, tupleCxt,
									   &tupleCsn, &hint);

		if (O_TUPLE_IS_NULL(tuple))
			return ExecClearTuple(ss->ss_ScanTupleSlot);

		if (!ostate->curKeyRange.empty)
		{
			/*
			 * For parallel scans with SAOP, we use a union range covering all
			 * array elements (see o_exec_parallel_idx_scan_load_keyrange
			 * passing numPrefixExactKeys=0).  Filter each tuple against the
			 * actual array elements by passing 0 here too, so that
			 * is_tuple_valid checks every array key regardless of position.
			 */
			int			numPrefix = so->numArrayKeys > 0 ? 0 :
				ostate->numPrefixExactKeys;

			/*
			 * tupleValidNeeded isn't set for this key range, which doesn't
			 * come from switch_to_next_range().
			 */
			if (!is_tuple_valid(tuple, indexDescr, &ostate->curKeyRange,
								so, numPrefix))
				continue;
		}

		if (ostate->ixNum == PrimaryIndexNumber || ostate->onlyCurIx)
		{
			tts_orioledb_store_tuple(ss->ss_ScanTupleSlot, tuple,
									 descr, tupleCsn, ostate->ixNum,
									 true, &hint);
		}
		else
		{
			OBTreeKeyBound bound;
			OTuple		ptup;
			OIndexDescr *primary = GET_PRIMARY(descr);

			/*
			 * Same secondary-to-primary lookup that o_index_scan_getnext()
			 * performs for the serial scan; keep the two in sync.
			 */
			o_fill_pindex_tuple_key_bound(&indexDescr->desc, tuple, &bound);

			ptup = o_btree_find_tuple_by_key(&primary->desc,
											 (Pointer) &bound, BTreeKeyBound,
											 &ostate->oSnapshot, &tupleCsn,
											 tupleCxt, NULL);
			pfree(tuple.data);

			if (O_TUPLE_IS_NULL(ptup))
				continue;

			tts_orioledb_store_tuple(ss->ss_ScanTupleSlot, ptup,
									 descr, tupleCsn, PrimaryIndexNumber,
									 true, NULL);
		}

		if (!o_exec_qual(ss->ps.ps_ExprContext,
						 ss->ps.qual, ss->ss_ScanTupleSlot))
			continue;

		return ss->ss_ScanTupleSlot;
	}
}

/*
 * Can rows of this scan be taken from a batch (o_btree_iterator_fetch_batch())?
 * Only for a scan of a secondary index whose rows need nothing per row
 * beyond what the batch has checked -- no array or skip keys, no key
 * condition is_tuple_valid() would test.  An index-only scan stores the leaf
 * values in the slot one for one (tts_orioledb_store_index_values()), so it
 * needs a leaf the slot takes that way; any other looks each row up in the
 * primary index.
 */
static bool
o_scan_can_batch(OTableDescr *descr, OScanState *ostate, TupleTableSlot *slot)
{
	OIndexDescr *id;
	int			i;

	if (ostate->ixNum == PrimaryIndexNumber ||
		ostate->iterator == NULL || ostate->exact ||
		ostate->curKeyRange.empty || !ostate->curKeyRangeIsLoaded ||
		ostate->scanDir != ForwardScanDirection)
		return false;
#if PG_VERSION_NUM >= 180000
	if (ostate->skipScanProbePending)
		return false;
#endif
	if (ostate->tupleValidNeeded)
		return false;

	id = descr->indices[ostate->ixNum];
	if (id->desc.type == oIndexExclusion || id->bridging ||
		GET_PRIMARY(descr)->bridging)
		return false;
	if (!ostate->onlyCurIx)
		return true;

	if (GET_PRIMARY(descr)->primaryIsCtid ||
		slot->tts_tupleDescriptor->natts != id->leafTupdesc->natts)
		return false;

	for (i = 0; i < id->leafTupdesc->natts; i++)
		if (TupleDescAttr(id->leafTupdesc, i)->attlen <= 0)
			return false;

	return true;
}

/* Take the next batch from the iterator; false when none applies */
static inline bool
o_exec_fetch_next_batch(OTableDescr *descr, OScanState *ostate, ScanState *ss)
{
	bool		found;

	/*
	 * The last batch ended where the range's end bound falls, so its iterator
	 * has nothing more to give: go on to the next range as when it returns
	 * nothing.
	 */
	if (ostate->rangeEndsWithBatch)
	{
		ostate->rangeEndsWithBatch = false;
		ostate->curKeyRange.empty = true;
		return false;
	}

	if (!o_scan_can_batch(descr, ostate, ss->ss_ScanTupleSlot))
		return false;

	/* As o_index_scan_getnext(): the iterator may step pages */
	descr->noInvalidation = true;
	found = o_btree_iterator_fetch_batch(ostate->iterator,
										 &ostate->curKeyRange.high,
										 BTreeKeyBound, true, &ostate->batch);
	descr->noInvalidation = false;
	ostate->rangeEndsWithBatch = found && ostate->batch.endReached &&
		ostate->scanDir == ForwardScanDirection
#if PG_VERSION_NUM >= 180000
		&& !ostate->skipScanProbePending
#endif
		;
	return found;
}

/*
 * Take the batch's next rows into a window, their primary leaves found
 * together and prefetched, for o_exec_fetch_batch_primary() to look them up
 * from.
 */
static void
o_exec_prefetch_primary(OTableDescr *descr, OScanState *ostate)
{
	OIndexDescr *primary = GET_PRIMARY(descr);
	BTreeIteratorBatch *batch = &ostate->batch;
	OScanPrimaryPrefetch *window = ostate->primaryPrefetch;
	int			n = 0;

	/*
	 * A bound's by-reference values point into the batch's tuples, which stay
	 * put until the next batch is fetched, so the bounds and the metas may be
	 * kept for the lookups: that waits for the window to be used up.
	 */
	while (n < O_SCAN_PRIMARY_PREFETCH && batch->count > 0)
	{
		o_fill_pindex_tuple_key_bound(&descr->indices[ostate->ixNum]->desc,
									  o_btree_iterator_batch_tuple(batch),
									  &window->bounds[n]);
		/* Not set above, and fastpath_rebind_meta() reads it */
		window->bounds[n].n_row_keys = 0;
		/* The bounds of a batch differ in their values only, mostly */
		if (n == 0 ||
			!fastpath_rebind_meta(&window->metas[0],
								  &window->bounds[0],
								  &window->bounds[n],
								  &window->metas[n]))
			(void) fastpath_prepare_prefetch(&primary->desc,
											 (Pointer) &window->bounds[n],
											 BTreeKeyBound,
											 &window->metas[n]);
		o_btree_iterator_batch_next(batch);
		n++;
	}
	fastpath_prefetch_leaves(&primary->desc, n, window->metas,
							 window->hints, window->chunks);
	ostate->primaryHintsCount = n;
	ostate->primaryHintsPos = 0;
}

/*
 * The next row of a batch of a scan that is not index-only: looked up in the
 * primary index, as o_index_scan_getnext() looks a secondary row up.
 */
static pg_noinline bool
o_exec_fetch_batch_primary(OTableDescr *descr, OScanState *ostate,
						   ScanState *ss)
{
	OIndexDescr *primary = GET_PRIMARY(descr);

	while (ostate->primaryHintsPos < ostate->primaryHintsCount ||
		   ostate->batch.count > 0 ||
		   o_exec_fetch_next_batch(descr, ostate, ss))
	{
		OTuple		tuple;
		CommitSeqNo tupleCsn;
		OScanPrimaryPrefetch *window;
		BTreeLocationHint hint;
		int			pos;

		/*
		 * Look the leaves of the next rows up together, so that waiting for
		 * them overlaps.  A window never outlives its batch: a new batch
		 * comes only once the window is used up.
		 */
		if (ostate->primaryHintsPos >= ostate->primaryHintsCount)
		{
			/* Only a scan that gets here needs the window */
			if (ostate->primaryPrefetch == NULL)
				ostate->primaryPrefetch = (OScanPrimaryPrefetch *)
					MemoryContextAlloc(ss->ps.state->es_query_cxt,
									   sizeof(OScanPrimaryPrefetch));
			o_exec_prefetch_primary(descr, ostate);
		}
		window = ostate->primaryPrefetch;
		pos = ostate->primaryHintsPos++;
		hint = window->hints[pos];

		descr->noInvalidation = true;
		if (!window->metas[pos].enabled ||
			!fastpath_fetch_leaf_tuple(&primary->desc,
									   &window->metas[pos], &hint,
									   &window->chunks[pos],
									   &ostate->oSnapshot,
									   ss->ss_ScanTupleSlot->tts_mcxt,
									   &tuple, &tupleCsn))
			tuple = o_btree_find_tuple_by_key_meta(&primary->desc,
												   (Pointer) &window->bounds[pos],
												   BTreeKeyBound, &ostate->oSnapshot,
												   &tupleCsn,
												   ss->ss_ScanTupleSlot->tts_mcxt,
												   &hint,
												   window->metas[pos].enabled ?
												   &window->metas[pos] : NULL);
		descr->noInvalidation = false;

		/* Deleted or updated concurrently: go on to the next one */
		if (O_TUPLE_IS_NULL(tuple))
			continue;

		tts_orioledb_store_tuple(ss->ss_ScanTupleSlot, tuple, descr, tupleCsn,
								 PrimaryIndexNumber, true, &hint);
		return true;
	}
	return false;
}

/* Put the next row of the scan's batch into the slot; false when none */
static bool
o_exec_fetch_batch(OTableDescr *descr, OScanState *ostate, ScanState *ss)
{
	if (!ostate->onlyCurIx)
		return o_exec_fetch_batch_primary(descr, ostate, ss);

	if (ostate->batch.count == 0 &&
		!o_exec_fetch_next_batch(descr, ostate, ss))
		return false;

	tts_orioledb_store_index_values(ss->ss_ScanTupleSlot,
									o_btree_iterator_batch_tuple(&ostate->batch),
									descr, ostate->batch.csn, ostate->ixNum);
	o_btree_iterator_batch_next(&ostate->batch);
	return true;
}

/* fetches next tuple for oIterateDirectModify */
TupleTableSlot *
o_exec_fetch(OScanState *ostate, ScanState *ss)
{
	OTableDescr *descr = relation_get_descr(ss->ss_currentRelation);
	TupleTableSlot *slot;
	OTuple		tuple;
	bool		scan_primary = ostate->ixNum == PrimaryIndexNumber ||
		!ostate->onlyCurIx;
	MemoryContext tupleCxt = ss->ss_ScanTupleSlot->tts_mcxt;

	if (ostate->pidxscan)
		return o_exec_parallel_idx_scan(ostate, ss);

	do
	{
		BTreeLocationHint hint = {OInvalidInMemoryBlkno, 0};
		CommitSeqNo tupleCsn;

		if (o_exec_fetch_batch(descr, ostate, ss))
		{
			slot = ss->ss_ScanTupleSlot;
			continue;
		}

		if (!ostate->curKeyRangeIsLoaded)
			ostate->curKeyRange.empty = true;

		/*
		 * A range about to start is started first, without a row fetched from
		 * it, so that its first rows can come as a batch too.
		 */
		ostate->rangeStartOnly = ostate->curKeyRange.empty;
		ostate->rangeStarted = false;
		tuple = o_index_scan_getnext(descr, ostate, &tupleCsn, scan_primary, tupleCxt, &hint);
		ostate->rangeStartOnly = false;
		if (ostate->rangeStarted)
		{
			ostate->rangeStarted = false;
			if (o_exec_fetch_batch(descr, ostate, ss))
			{
				slot = ss->ss_ScanTupleSlot;
				continue;
			}
			tuple = o_index_scan_getnext(descr, ostate, &tupleCsn, scan_primary,
										 tupleCxt, &hint);
		}

		if (O_TUPLE_IS_NULL(tuple))
		{
			slot = ExecClearTuple(ss->ss_ScanTupleSlot);
		}
		else
		{
			tts_orioledb_store_tuple(ss->ss_ScanTupleSlot, tuple,
									 descr, tupleCsn,
									 scan_primary ? PrimaryIndexNumber : ostate->ixNum,
									 true, &hint);
			slot = ss->ss_ScanTupleSlot;
		}
	} while (!TupIsNull(slot) &&
			 !o_exec_qual(ss->ps.ps_ExprContext,
						  ss->ps.qual, slot));

	return slot;
}

/* checks quals for a tuple slot */
bool
o_exec_qual(ExprContext *econtext, ExprState *qual, TupleTableSlot *slot)
{
	if (qual == NULL)
		return true;

	econtext->ecxt_scantuple = slot;
	return ExecQual(qual, econtext);
}

/*
 * executes a project for a slot fetched by o_exec_bitmap_fetch function if it
 * needed.
 */
TupleTableSlot *
o_exec_project(ProjectionInfo *projInfo, ExprContext *econtext,
			   TupleTableSlot *scanTuple, TupleTableSlot *innerTuple)
{
	if (!projInfo || TupIsNull(scanTuple))
		return scanTuple;

	econtext->ecxt_scantuple = scanTuple;
	econtext->ecxt_innertuple = innerTuple;
	econtext->ecxt_outertuple = NULL;
	return ExecProject(projInfo);
}

/* explain analyze */

/* initialize explain analyze counters */
void
eanalyze_counters_init(OEACallsCounters *eacc, OTableDescr *descr)
{
	memset(eacc, 0, sizeof(*eacc));
	eacc->oids = descr->oids;
	eacc->descr = descr;
	eacc->nindices = descr->nIndices;
	eacc->indices = (OEACallsCounter *) palloc0(sizeof(OEACallsCounter) *
												eacc->nindices);
}

/* adds explain analyze info for particular index */
static void
eanalyze_counter_explain(OEACallsCounter *counter, char *label,
						 char *ix_name, ExplainState *es)
{
	StringInfoData explain;
	char	   *fnames[EA_COUNTERS_NUM] = {"read", "lock", "evict",
	"write", "load"};
	uint32		counts[EA_COUNTERS_NUM],
				i;
	bool		is_first,
				is_null;
	char	   *label_upcase = NULL;

	Assert(counter != NULL);

	counts[0] = counter->read;
	counts[1] = counter->lock;
	counts[2] = counter->evict;
	counts[3] = counter->write;
	counts[4] = counter->load;

	is_null = true;
	for (i = 0; i < EA_COUNTERS_NUM; i++)
		if (counts[i] > 0)
			is_null = false;

	/* do not print empty counters */
	if (is_null)
		return;

	switch (es->format)
	{
		case EXPLAIN_FORMAT_TEXT:
			break;
		case EXPLAIN_FORMAT_JSON:
		case EXPLAIN_FORMAT_XML:
		case EXPLAIN_FORMAT_YAML:
			{
				int			i;
				bool		after_space = true;
				int			len = strlen(label);

				label_upcase = pstrdup(label);
				for (i = 0; i < len; i++)
				{
					if (after_space)
						label_upcase[i] = toupper(label_upcase[i]);
					after_space = label_upcase[i] == ' ';
				}

				ExplainOpenGroup(label_upcase, label_upcase, true, es);
				if (ix_name)
					ExplainPropertyText("Index Name", ix_name, es);
			}
			break;
	}

	is_first = true;
	for (i = 0; i < EA_COUNTERS_NUM; i++)
	{
		if (counts[i] > 0)
		{
			switch (es->format)
			{
				case EXPLAIN_FORMAT_TEXT:
					if (!is_first)
						appendStringInfo(&explain, ", ");
					else
						initStringInfo(&explain);
					appendStringInfo(&explain, "%s=%d", fnames[i], counts[i]);
					break;
				case EXPLAIN_FORMAT_JSON:
				case EXPLAIN_FORMAT_XML:
				case EXPLAIN_FORMAT_YAML:
					{
						char	   *fname = pstrdup(fnames[i]);

						fname[0] = toupper(fname[0]);
						ExplainPropertyUInteger(fname, NULL, counts[i], es);
						pfree(fname);
					}
					break;
			}
			is_first = false;
		}
	}

	switch (es->format)
	{
		case EXPLAIN_FORMAT_TEXT:
			if (!is_first)
				ExplainPropertyText(label, explain.data, es);
			break;
		case EXPLAIN_FORMAT_JSON:
		case EXPLAIN_FORMAT_XML:
		case EXPLAIN_FORMAT_YAML:
			ExplainCloseGroup(label_upcase, label_upcase, true, es);
			pfree(label_upcase);
			break;
	}
}

/* adds explain analyze info for particular index */
void
eanalyze_counters_explain(OTableDescr *descr, OEACallsCounters *counters,
						  ExplainState *es)
{
	StringInfoData label;
	int			i;

	initStringInfo(&label);

	eanalyze_counter_explain(&counters->indices[PrimaryIndexNumber],
							 "Primary pages", NULL, es);

	for (i = PrimaryIndexNumber + 1; i < counters->nindices; i++)
	{
		resetStringInfo(&label);
		appendStringInfo(&label, "Secondary index");
		if (es->format == EXPLAIN_FORMAT_TEXT)
		{
			appendStringInfo(&label, " (%s)", descr->indices[i]->name.data);
		}
		appendStringInfo(&label, " pages");

		eanalyze_counter_explain(&counters->indices[i], label.data,
								 descr->indices[i]->name.data, es);
	}

	eanalyze_counter_explain(&counters->toast, "TOAST pages", NULL, es);
	eanalyze_counter_explain(&counters->others, "Other pages", NULL, es);
}
