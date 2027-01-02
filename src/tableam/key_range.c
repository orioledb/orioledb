/*-------------------------------------------------------------------------
 *
 * key_range.c
 *		Function dealing with key ranges for planning and execution stage
 *		in OrioleDB.
 *
 * Copyright (c) 2021-2026, Oriole DB Inc.
 * Copyright (c) 2025-2026, Supabase Inc.
 *
 * IDENTIFICATION
 *	  contrib/orioledb/src/tableam/key_range.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include "orioledb.h"

#include "btree/btree.h"
#include "tableam/key_range.h"
#include "tableam/tree.h"

#include "access/stratnum.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_type.h"
#include "optimizer/optimizer.h"
#include "parser/parse_coerce.h"
#include "utils/array.h"
#include "utils/arrayaccess.h"
#include "utils/lsyscache.h"

static bool o_key_range_is_unbounded(OBTreeKeyRange *range, int attnum);
static void o_fill_key_bounds(Datum v, Oid type,
							  OBTreeValueBound *low, OBTreeValueBound *high,
							  OIndexField *field, Oid datoid);

static OBTreeValueBound *
o_fill_row_key_bound(OBTreeKeyBound *bound,
					 bool first_subkey,
					 AttrNumber subattnum, uint8 flags)
{
	OBtreeRowKeyBound *rowkey;
	OBTreeValueBound *result;

	if (first_subkey)
	{
		bound->n_row_keys++;
		if (bound->n_row_keys - 1 == 0)
			bound->row_keys = palloc0(sizeof(OBtreeRowKeyBound) *
									  bound->n_row_keys);
		else
			bound->row_keys = repalloc(bound->row_keys,
									   sizeof(OBtreeRowKeyBound) *
									   bound->n_row_keys);
	}
	rowkey = &bound->row_keys[bound->n_row_keys - 1];
	if (first_subkey)
		rowkey->nkeys = 0;
	rowkey->nkeys++;
	if (rowkey->nkeys - 1 == 0)
	{
		rowkey->keys = palloc0(sizeof(OBTreeValueBound) * rowkey->nkeys);
		rowkey->keynums = palloc0(sizeof(int) * rowkey->nkeys);
	}
	else
	{
		rowkey->keys = repalloc(rowkey->keys, sizeof(OBTreeValueBound) *
								rowkey->nkeys);
		rowkey->keynums = repalloc(rowkey->keynums, sizeof(int) *
								   rowkey->nkeys);
	}
	result = &rowkey->keys[rowkey->nkeys - 1];
	rowkey->keynums[rowkey->nkeys - 1] = subattnum;
	result->flags = flags;

	return result;
}

void
o_key_data_update_array_key_range(OBTreeKeyRange *res, ScanKeyData *keyData,
								  int numberOfKeys, BTArrayKeyInfo *arrayKeys,
								  int numPrefixExactKeys,
								  int resultNKeys, OIndexField *fields)
{
	int			i;

	for (i = 0; i < numberOfKeys; i++)
	{
		ScanKeyData *key = &keyData[i];
		AttrNumber	attnum = key->sk_attno - 1;

		if ((key->sk_flags & SK_SEARCHARRAY) &&
			key->sk_strategy == BTEqualStrategyNumber)
		{
			Assert(arrayKeys && arrayKeys->num_elems > 0);
			if (i < numPrefixExactKeys)
			{
				res->low.keys[attnum].value = arrayKeys->elem_values[arrayKeys->cur_elem];
				res->high.keys[attnum].value = arrayKeys->elem_values[arrayKeys->cur_elem];
			}
			arrayKeys++;
		}
	}
}

bool
o_key_data_to_key_range(OBTreeKeyRange *res, ScanKeyData *keyData,
						int numberOfKeys, BTArrayKeyInfo *arrayKeys,
						int numPrefixExactKeys,
						int resultNKeys, OIndexField *fields, Oid datoid)
{
	int			i;
	bool		exact = true;

	res->empty = false;
	res->low.nkeys = resultNKeys;
	res->high.nkeys = resultNKeys;
	res->low.n_row_keys = 0;
	res->high.n_row_keys = 0;

	for (i = 0; i < resultNKeys; i++)
	{
		memset(&res->low.keys[i], 0, sizeof(OBTreeValueBound));
		memset(&res->high.keys[i], 0, sizeof(OBTreeValueBound));
		res->low.keys[i].flags = O_VALUE_BOUND_MINUS_INFINITY;
		res->high.keys[i].flags = O_VALUE_BOUND_PLUS_INFINITY;
	}

	for (i = 0; i < numberOfKeys; i++)
	{
		bool		setLow = false,
					setHigh = false;
		ScanKeyData *key = &keyData[i];
		AttrNumber	attnum = key->sk_attno - 1;
		OBTreeValueBound low = {0, 0, O_VALUE_BOUND_MINUS_INFINITY, NULL, NULL};
		OBTreeValueBound high = {0, 0, O_VALUE_BOUND_PLUS_INFINITY, NULL, NULL};
		OIndexField *field = &fields[attnum];

		switch (key->sk_strategy)
		{
			case BTLessStrategyNumber:
			case BTLessEqualStrategyNumber:
				if (key->sk_flags & SK_SEARCHNOTNULL)
				{
					if (!field->nullfirst)
						high.flags = O_VALUE_BOUND_UPPER | O_VALUE_BOUND_NULL;
				}
				else
				{
					setHigh = true;
					high.flags = O_VALUE_BOUND_UPPER;
					if (key->sk_strategy == BTLessEqualStrategyNumber)
						high.flags |= O_VALUE_BOUND_INCLUSIVE;
					if (field->nullfirst)
					{
						setLow = true;
						low.flags = O_VALUE_BOUND_LOWER | O_VALUE_BOUND_NULL;
					}
				}
				break;
			case BTEqualStrategyNumber:
				if (key->sk_flags & SK_SEARCHNULL)
				{
					low.flags = O_VALUE_BOUND_LOWER |
						O_VALUE_BOUND_INCLUSIVE |
						O_VALUE_BOUND_NULL;
					high.flags = O_VALUE_BOUND_UPPER |
						O_VALUE_BOUND_INCLUSIVE |
						O_VALUE_BOUND_NULL;
				}
				else if (field->exclusion_fn)
				{
					low.exclusion_fn = field->exclusion_fn;
					low.value = key->sk_argument;
					low.type = field->inputtype;
				}
				else
				{
					low.flags = O_VALUE_BOUND_LOWER | O_VALUE_BOUND_INCLUSIVE;
					high.flags = O_VALUE_BOUND_UPPER | O_VALUE_BOUND_INCLUSIVE;
					setLow = true;
					setHigh = true;
				}
				break;
			case BTGreaterStrategyNumber:
			case BTGreaterEqualStrategyNumber:
				if (key->sk_flags & SK_SEARCHNOTNULL)
				{
					if (field->nullfirst)
						low.flags = O_VALUE_BOUND_LOWER | O_VALUE_BOUND_NULL;

				}
				else
				{
					setLow = true;
					low.flags = O_VALUE_BOUND_LOWER;
					if (key->sk_strategy == BTGreaterEqualStrategyNumber)
						low.flags |= O_VALUE_BOUND_INCLUSIVE;
					if (!field->nullfirst)
					{
						setHigh = true;
						high.flags = O_VALUE_BOUND_UPPER | O_VALUE_BOUND_NULL;
					}
				}
				break;

			default:
				Assert(false);
				break;
		}

		if ((key->sk_flags & SK_SEARCHARRAY) &&
			key->sk_strategy == BTEqualStrategyNumber)
		{
			Assert(arrayKeys && (arrayKeys->num_elems > 0 || arrayKeys->num_elems == -1));

#if PG_VERSION_NUM >= 180000

			/*
			 * Handle skip scan keys (PG18+). They use dynamic ranges instead
			 * of specific array elements.
			 */
			if (key->sk_flags & SK_BT_SKIP)
			{
				bool		have_minval = (key->sk_flags & SK_BT_MINVAL) != 0;
				bool		have_maxval = (key->sk_flags & SK_BT_MAXVAL) != 0;
				bool		have_next = (key->sk_flags & SK_BT_NEXT) != 0;
				bool		have_prior = (key->sk_flags & SK_BT_PRIOR) != 0;
				bool		have_isnull = (key->sk_flags & SK_ISNULL) != 0;
				bool		sentinel = have_minval || have_maxval || have_isnull;

				Assert(arrayKeys->num_elems == -1);

				/*
				 * Post-advancement state: SkipSupport produced a concrete
				 * next leading value (no MINVAL/MAXVAL, no NEXT/PRIOR, no
				 * ISNULL).  Pin both bounds to sk_argument so the iterator
				 * visits only the tuples for this distinct value.
				 */
				if (!sentinel && !have_next && !have_prior)
				{
					low.flags = O_VALUE_BOUND_LOWER | O_VALUE_BOUND_INCLUSIVE;
					high.flags = O_VALUE_BOUND_UPPER | O_VALUE_BOUND_INCLUSIVE;
					o_fill_key_bounds(key->sk_argument,
									  OidIsValid(key->sk_subtype) ? key->sk_subtype : field->inputtype,
									  &low, &high, field, datoid);
					res->low.keys[attnum] = low;
					res->high.keys[attnum] = high;
					arrayKeys++;
					continue;
				}

				/*
				 * Sentinel (MINVAL/MAXVAL/SearchNull-initial) or NEXT/PRIOR
				 * transition.  Use the global low_compare/high_compare
				 * bounds, lifting them past sk_argument when NEXT/PRIOR
				 * signals an exclusive advance from the just-visited value.
				 *
				 * Note: SK_ISNULL appears here as a *sentinel* state too --
				 * _bt_start_array_keys uses it when the direction-appropriate
				 * sentinel of a skip array with null_elem=true falls on the
				 * NULL band of the leading column (e.g. backward scan +
				 * nulls-last). Without tuple-aware advancement OrioleDB can't
				 * tell that apart from a real NULL position, so we keep the
				 * same broad bound behavior the pre-skip-scan path used --
				 * the trailing-column predicate inside is_tuple_valid() then
				 * filters the actual rows.
				 */
				if (have_next)
				{
					low.flags = O_VALUE_BOUND_LOWER;	/* exclusive */
					if (arrayKeys->null_elem)
						low.flags |= O_VALUE_BOUND_NULLS_IN_ORDER;
					o_fill_key_bounds(key->sk_argument,
									  OidIsValid(key->sk_subtype) ? key->sk_subtype : field->inputtype,
									  &low, NULL, field, datoid);
					res->low.keys[attnum] = low;
				}
				else if (arrayKeys->low_compare)
				{
					ScanKey		lk = arrayKeys->low_compare;

					low.flags = O_VALUE_BOUND_LOWER |
						(lk->sk_strategy == BTGreaterEqualStrategyNumber ?
						 O_VALUE_BOUND_INCLUSIVE : 0);
					o_fill_key_bounds(lk->sk_argument,
									  OidIsValid(lk->sk_subtype) ? lk->sk_subtype : field->inputtype,
									  &low, NULL, field, datoid);
					res->low.keys[attnum] = low;
				}
				else if (!arrayKeys->null_elem && field->nullfirst)
				{
					/*
					 * IS NOT NULL on the leading column gets rewritten by
					 * _bt_preprocess_keys into a skip array with
					 * null_elem=false and no low/high_compare; mirror the
					 * SK_SEARCHNOTNULL handling so we still cap the scan
					 * boundary just past the NULL band.
					 */
					res->low.keys[attnum].flags =
						O_VALUE_BOUND_LOWER | O_VALUE_BOUND_NULL;
				}

				if (have_prior)
				{
					high.flags = O_VALUE_BOUND_UPPER;	/* exclusive */
					if (arrayKeys->null_elem)
						high.flags |= O_VALUE_BOUND_NULLS_IN_ORDER;
					o_fill_key_bounds(key->sk_argument,
									  OidIsValid(key->sk_subtype) ? key->sk_subtype : field->inputtype,
									  NULL, &high, field, datoid);
					res->high.keys[attnum] = high;
				}
				else if (arrayKeys->high_compare)
				{
					ScanKey		hk = arrayKeys->high_compare;

					high.flags = O_VALUE_BOUND_UPPER |
						(hk->sk_strategy == BTLessEqualStrategyNumber ?
						 O_VALUE_BOUND_INCLUSIVE : 0);
					o_fill_key_bounds(hk->sk_argument,
									  OidIsValid(hk->sk_subtype) ? hk->sk_subtype : field->inputtype,
									  NULL, &high, field, datoid);
					res->high.keys[attnum] = high;
				}
				else if (!arrayKeys->null_elem && !field->nullfirst)
				{
					res->high.keys[attnum].flags =
						O_VALUE_BOUND_UPPER | O_VALUE_BOUND_NULL;
				}
				arrayKeys++;
				continue;
			}
#endif
			if (o_key_range_is_unbounded(res, attnum))
			{
				if (i < numPrefixExactKeys)
				{
					o_fill_key_bounds(arrayKeys->elem_values[arrayKeys->cur_elem],
									  key->sk_subtype,
									  setLow ? &low : NULL,
									  setHigh ? &high : NULL,
									  field, datoid);
				}
				else
				{
					o_fill_key_bounds(arrayKeys->elem_values[0],
									  key->sk_subtype,
									  setLow ? &low : NULL,
									  NULL,
									  field, datoid);
					o_fill_key_bounds(arrayKeys->elem_values[arrayKeys->num_elems - 1],
									  key->sk_subtype,
									  NULL,
									  setHigh ? &high : NULL,
									  field, datoid);
				}
				if (setLow)
					res->low.keys[attnum] = low;
				if (setHigh)
					res->high.keys[attnum] = high;
			}
			arrayKeys++;
		}
		else if (key->sk_flags & SK_ROW_HEADER)
		{
			ScanKeyData *subkey;
			bool		first_subkey = true;
			bool		last_subkey = false;
			OBTreeKeyBound *bound;

			/* The key range itself doesn't imply the row comparison */
			exact = false;

			bound = (key->sk_strategy == BTGreaterStrategyNumber ||
					 key->sk_strategy == BTGreaterEqualStrategyNumber) ?
				&res->low : &res->high;

			subkey = (ScanKey) DatumGetPointer(key->sk_argument);

			while (!last_subkey)
			{
				AttrNumber	subattnum;
				OBTreeValueBound *subbound;
				bool		lower;
				uint8		flags;

				last_subkey = subkey->sk_flags & SK_ROW_END;

				Assert(subkey->sk_flags & SK_ROW_MEMBER);

				/*
				 * Columns of different sort order have different strategies
				 * in the same row comparison.
				 */
				lower = (subkey->sk_strategy == BTGreaterStrategyNumber ||
						 subkey->sk_strategy == BTGreaterEqualStrategyNumber);
				flags = lower ? O_VALUE_BOUND_LOWER : O_VALUE_BOUND_UPPER;
				if (subkey->sk_flags & SK_ISNULL)
					flags |= O_VALUE_BOUND_NULL;
				else if (!last_subkey ||
						 subkey->sk_strategy == BTLessEqualStrategyNumber ||
						 subkey->sk_strategy == BTGreaterEqualStrategyNumber)
					flags |= O_VALUE_BOUND_INCLUSIVE;

				subattnum = subkey->sk_attno - 1;
				subbound = o_fill_row_key_bound(bound, first_subkey,
												subattnum, flags);

				if (!(subkey->sk_flags & SK_ISNULL))
					o_fill_key_bounds(subkey->sk_argument, subkey->sk_subtype,
									  lower ? subbound : NULL,
									  lower ? NULL : subbound,
									  &fields[subattnum], datoid);
				first_subkey = false;
				if (!last_subkey)
					subkey++;
			}
		}
		else
		{
			Oid			type = key->sk_subtype;

			if (!OidIsValid(type))
				type = field->inputtype;

			o_fill_key_bounds(key->sk_argument, type,
							  setLow ? &low : NULL,
							  setHigh ? &high : NULL,
							  field, datoid);
			if (o_idx_cmp_value_bounds(&low, &res->low.keys[attnum],
									   field, datoid, NULL) >= 0)
				res->low.keys[attnum] = low;
			if (o_idx_cmp_value_bounds(&high, &res->high.keys[attnum],
									   field, datoid, NULL) <= 0)
				res->high.keys[attnum] = high;
		}
	}

	for (i = 0; i < resultNKeys; i++)
	{
		bool		equals;

		if (o_idx_cmp_value_bounds(&res->low.keys[i],
								   &res->high.keys[i],
								   &fields[i],
								   datoid,
								   &equals) >= 0)
		{
			res->empty = true;
			return false;
		}

		if (!equals)
			exact = false;
	}
	return exact;
}

static void
o_fill_key_bounds(Datum v, Oid type,
				  OBTreeValueBound *low, OBTreeValueBound *high,
				  OIndexField *field, Oid datoid)
{
	bool		coercible = false;
	OComparator *comparator = NULL;

	if (!low && !high)
		return;

	if (type == field->opclass || type == field->inputtype ||
		IsBinaryCoercible(type, field->inputtype))
		coercible = true;
	else
		comparator = o_find_comparator(field->opfamily, type,
									   field->inputtype,
									   field->collation,
									   datoid);

	if (low != NULL)
	{
		low->value = v;
		low->type = type;
		low->comparator = comparator;
		low->exclusion_fn = NULL;
		low->flags |= coercible ? O_VALUE_BOUND_COERCIBLE : O_VALUE_BOUND_NON_COERCIBLE;
	}
	if (high != NULL)
	{
		high->value = v;
		high->type = type;
		high->comparator = comparator;
		high->exclusion_fn = NULL;
		high->flags |= coercible ? O_VALUE_BOUND_COERCIBLE : O_VALUE_BOUND_NON_COERCIBLE;
	}
}

static bool
o_key_range_is_unbounded(OBTreeKeyRange *range, int attnum)
{
	if (range->low.keys[attnum].flags == O_VALUE_BOUND_MINUS_INFINITY &&
		range->high.keys[attnum].flags == O_VALUE_BOUND_PLUS_INFINITY)
		return true;
	else
		return false;
}
