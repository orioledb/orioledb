#!/usr/bin/env python3
# coding: utf-8

import unittest

from . import rr_stress_test

# The small bank has N_ROWS accounts.  Its ids start at FIRST_ID, as the ids
# of the stress test do.  An intact account has the token equal to its id,
# so its SK entry is (id, id).
FIRST_ID = 1
N_ROWS = 8
# The two accounts that swap their tokens.
ID_A = 5
ID_B = 7
# The account that loses its SK entry.  It is not one of the two accounts
# that swap their tokens.
ID_C = ID_A + 1
# An id that no PK row has.
ORPHAN_ID = FIRST_ID + N_ROWS

GHOST_LABEL = 'sk_ghost_rows (sk_token, id, pk_token_now) = '
MISSING_LABEL = 'sk_missing_rows (pk_token, id) = '
# The SK entries that stay when the swap reached the PK only.  The third
# element of each is the token of the PK row.
SWAP_GHOST_ROWS = [(ID_A, ID_A, ID_B), (ID_B, ID_B, ID_A)]
# The PK rows of that swap.  Each has no SK entry.
SWAP_MISSING_ROWS = [(ID_A, ID_B), (ID_B, ID_A)]
# The same rows and the PK row of the account that lost its SK entry.
SWAP_AND_LOST_MISSING_ROWS = [(ID_A, ID_B), (ID_C, ID_C), (ID_B, ID_A)]


def _intact_bank():
	"""PK and SK of the bank where every account keeps token equal to id."""
	pk_by_id = {_id: _id for _id in range(FIRST_ID, FIRST_ID + N_ROWS)}
	sk_pairs = {(tok, _id) for _id, tok in pk_by_id.items()}
	return pk_by_id, sk_pairs


def _swap_pk_tokens(bank):
	"""Two accounts swap their tokens on the PK only."""
	pk_by_id, sk_pairs = bank
	pk_by_id[ID_A] = ID_B
	pk_by_id[ID_B] = ID_A
	return pk_by_id, sk_pairs


def _swap_sk_entries(sk_pairs):
	"""Replace the old SK entries of the two accounts by the new ones."""
	sk_pairs.difference_update({(ID_A, ID_A), (ID_B, ID_B)})
	sk_pairs.update({(ID_B, ID_A), (ID_A, ID_B)})


class SkRowVerdictTest(unittest.TestCase):
	"""The row-by-row rule of the final check of the stress test: each SK
	entry (token, id) agrees with the PK row of that id, and each PK row has
	its SK entry."""

	def test_ghost_rows_of_a_token_swap(self):
		pk_by_id, sk_pairs = _swap_pk_tokens(_intact_bank())
		# The token sets and the row counts are equal.  Thus the checks of
		# the token set and of the row count cannot see this defect.
		self.assertEqual({tok for tok, _ in sk_pairs}, set(pk_by_id.values()))
		self.assertEqual(len(sk_pairs), len(pk_by_id))

		verdicts = rr_stress_test._sk_row_violations(pk_by_id, sk_pairs)

		self.assertEqual(verdicts, [
		    f'{GHOST_LABEL}{SWAP_GHOST_ROWS}',
		    f'{MISSING_LABEL}{SWAP_MISSING_ROWS}'
		])

	def test_missing_sk_entry(self):
		pk_by_id, sk_pairs = _intact_bank()
		sk_pairs.remove((ID_A, ID_A))

		verdicts = rr_stress_test._sk_row_violations(pk_by_id, sk_pairs)

		self.assertEqual(verdicts, [f'{MISSING_LABEL}[{(ID_A, ID_A)}]'])

	def test_sk_entry_without_pk_row(self):
		pk_by_id, sk_pairs = _intact_bank()
		sk_pairs.add((ORPHAN_ID, ORPHAN_ID))

		verdicts = rr_stress_test._sk_row_violations(pk_by_id, sk_pairs)

		self.assertEqual(verdicts,
		                 [f'{GHOST_LABEL}[{(ORPHAN_ID, ORPHAN_ID, None)}]'])

	def test_agreeing_rows_give_no_violation(self):
		# The swap reached the SK too.
		pk_by_id, sk_pairs = _swap_pk_tokens(_intact_bank())
		_swap_sk_entries(sk_pairs)

		verdicts = rr_stress_test._sk_row_violations(pk_by_id, sk_pairs)

		self.assertEqual(verdicts, [])

	def test_ghost_rows_and_missing_entry_in_one_trial(self):
		pk_by_id, sk_pairs = _swap_pk_tokens(_intact_bank())
		sk_pairs.remove((ID_C, ID_C))

		verdicts = rr_stress_test._sk_row_violations(pk_by_id, sk_pairs)

		self.assertEqual(verdicts, [
		    f'{GHOST_LABEL}{SWAP_GHOST_ROWS}',
		    f'{MISSING_LABEL}{SWAP_AND_LOST_MISSING_ROWS}'
		])
