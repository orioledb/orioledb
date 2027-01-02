#!/usr/bin/env python3
# coding: utf-8
"""
Reading an old snapshot through every shape of page-level undo chain.

A page-level undo record either carries page bytes or it does not:

    UndoPageImageCompact    full   page compaction
    UndoPageImageSplit      full   split, when it drops a tuple or a sequential
                                   scan is registered on the tree
    UndoPageImageSplitDiff  diff   split, otherwise -- split key only
    UndoPageImageMerge      full   merge, when it drops a tuple
    UndoPageImageMergeDiff  diff   merge, otherwise -- boundary key only

Applying a full record overwrites the image the chain walk carries; a
differential one transforms it in place.  So what matters is the composition of
a chain and, just as much, *where the reader's snapshot sits in it*: the walk
applies records while the page csn is at or above the snapshot csn and stops
below, so the same chain gives a reader that predates its full image a shared
page, and a reader that postdates it the narrow halves.  Both readings have to
be right, and #1055 was the first of them going wrong.

Two facts, both measured with elog probes at the five write sites, shape these
cases:

  * A page's *first* image is always a full one.  A differential record is only
    written when the page already carries a retained undo location, and an
    operation on a page that has none writes no image at all (it freezes the
    page instead).  So there is no such thing as a purely differential chain,
    and every case that wants a differential record has to seed a full one
    first.
  * Which is why the snapshot position is the interesting axis: seeded before
    the full image, a reader walks through it; seeded after, it stops above it.

Every case therefore checks both positions.  A snapshot's own view, captured
when it is taken, must come back unchanged through every read path -- payload
included, since a read that returns the right keys with a stale version is
exactly what an isolation checker reports.
"""

import re
import unittest

from .base_test import BaseTest, tbl_structure_to_json

ROWS = 2000
PAD = 100
SAMPLE_COUNT = 5

# Compaction without a dropped tuple: a small table of one leaf, scattered
# update sizes (every update changes a row size, so the leaf compacts), and
# enough updates for the leaf to compact more than once.  SIZE_SPAN bounds the
# payloads to SIZE_MIN..SIZE_MIN+SIZE_SPAN-1, which keeps the rows in one
# leaf; SIZE_STRIDE scatters consecutive sizes over that range.  Consecutive
# sizes would make every row large at once, and the leaf would split after its
# first compaction.
SMALL_ROWS = 50
SMALL_PAD = 100
SIZE_MIN = 20
SIZE_SPAN = 130
SIZE_STRIDE = 37
UPDATES = 1000
DELETE_MODULUS = 3
# Three leaves of SMALL_PAD rows, and the rows of the second leaf that the
# updates hit.
THREE_LEAF_ROWS = 120
HOT_ROWS = 30
# Arguments of orioledb_tbl_structure(): the flags and the depth to print.
STRUCTURE_FLAGS = 'nue'
STRUCTURE_DEPTH = 4
# A compaction drops a committed deleted tuple only if its leaf holds one:
# deleting every DROP_EVERY-th live row gives each leaf some.
DROP_EVERY = 8


class UndoImageChainTest(BaseTest):
	# Readers that wrote something themselves; see UndoImageChainOwnWriteTest.
	OWN_WRITE = False

	def setUp(self):
		super().setUp()
		self.own_key = 0
		self.node.start()
		self.node.safe_psql('postgres',
		                    "CREATE EXTENSION IF NOT EXISTS orioledb;")

	# ------------------------------------------------------------------ helpers

	def _make(self, table, fillfactor=None, step=1):
		with_clause = ("WITH (fillfactor = %d)" %
		               fillfactor if fillfactor is not None else "")
		self.node.safe_psql(
		    'postgres', "DROP TABLE IF EXISTS %s;"
		    "CREATE TABLE %s ("
		    "    id int NOT NULL,"
		    "    payload text NOT NULL,"
		    "    PRIMARY KEY (id)"
		    ") USING orioledb %s;" % (table, table, with_clause))
		self.node.execute("INSERT INTO %s "
		                  "(SELECT id * %d, repeat('v0', %d) "
		                  "FROM generate_series(1, %d) id);" %
		                  (table, step, PAD, ROWS))

	def _snapshot(self, table):
		"""
		Open a REPEATABLE READ snapshot and capture the view it must keep.

		The capturing read finishes, so the snapshot leaves no sequential scan
		registered on the tree: only its retained undo matters from here on.
		"""
		con = self.node.connect()
		con.begin()
		con.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;")
		view = con.execute("SELECT id, payload FROM %s ORDER BY id;" % table)
		self.assertTrue(len(view) > 0)
		if self.OWN_WRITE:
			# A reader with undo of its own merges the page with its undo
			# image instead of walking the image alone.  Each reader gets a
			# distinct key below the table's: they must not wait on each other.
			self.own_key -= 1
			con.execute("INSERT INTO %s VALUES (%d, 'own');" %
			            (table, self.own_key))
			view = [(self.own_key, 'own')] + list(view)
		return con, view

	class _ParkedSeqScan:
		"""A sequential scan parked on a cursor keeps numSeqScans raised, which
		is what makes a split write a full image instead of a differential one."""

		def __init__(self, test, table):
			self.con = test.node.connect()
			self.con.begin()
			self.con.execute("SET enable_indexscan = off;")
			self.con.execute("SET enable_bitmapscan = off;")
			self.con.execute("DECLARE ch NO SCROLL CURSOR FOR "
			                 "SELECT id FROM %s;" % table)
			test.assertEqual(len(self.con.execute("FETCH 1 FROM ch;")), 1)

		def __enter__(self):
			return self

		def __exit__(self, *exc):
			try:
				self.con.execute("CLOSE ch;")
				self.con.rollback()
			finally:
				self.con.close()
			return False

	def _park_seq_scan(self, table):
		return self._ParkedSeqScan(self, table)

	def _interleave(self, table, offset, step, payload):
		"""Insert keys between the existing ones, splitting every leaf."""
		self.node.execute("INSERT INTO %s "
		                  "(SELECT id * %d + %d, repeat('%s', %d) "
		                  "FROM generate_series(1, %d) id);" %
		                  (table, step, offset, payload, PAD, ROWS))

	def _delete_every_nth(self, table):
		"""
		Commit deletes for the next compaction to drop: a compaction that drops
		no tuple writes no page image.  Removes every DROP_EVERY-th live row.
		"""
		self.node.safe_psql(
		    'postgres', "DELETE FROM %s WHERE id IN ("
		    "SELECT id FROM (SELECT id, row_number() OVER (ORDER BY id) AS n "
		    "FROM %s) s WHERE mod(n, %d) = 0);" % (table, table, DROP_EVERY))

	def _rewrite(self, table, payload):
		"""Grow every row: compacts the leaves and splits some of them."""
		self.node.execute("UPDATE %s SET payload = repeat('%s', %d);" %
		                  (table, payload, PAD + 10))

	def _rewrite_dropping(self, table, payload):
		"""Rewrite every row after deletes, so the compactions drop tuples."""
		self._delete_every_nth(table)
		self._rewrite(table, payload)

	def _rewrite_by(self, table, payload, pad):
		"""Rewrite every row at a given length."""
		self.node.execute("UPDATE %s SET payload = repeat('%s', %d);" %
		                  (table, payload, pad))

	def _rounds(self, table, pattern, step, first_offset=1):
		"""
		One operation per character of `pattern`, in order:

		    'd'  interleave a round of keys: a split that writes a differential
		         image, nothing having parked a sequential scan
		    'f'  the same with a cursor parking a sequential scan, so the split
		         has to write a full image instead
		    'r'  rewrite every row a little longer: compaction, a full image

		Returns the next free interleave offset, so a caller can split a pattern
		across two calls without the two colliding.
		"""
		offset = first_offset
		for i, kind in enumerate(pattern, start=first_offset):
			if kind in 'df':
				payload = 'v%d' % (i % 10)
				if kind == 'f':
					self._parked_interleave(table, offset, step, payload)
				else:
					self._interleave(table, offset, step, payload)
				offset += 1
			else:
				self._delete_every_nth(table)
				self._rewrite_by(table, 'w%d' % (i % 10), PAD + i)
		return offset

	def _deep(self, table, pattern, step=16):
		"""Run a pattern as one chain: its first round seeds the full image."""
		self._run(
		    table,
		    seed=lambda t: self._rounds(t, pattern[:1], step),
		    rest=lambda t: self._rounds(t, pattern[1:], step, first_offset=2),
		    step=step)

	def _drop_third(self, table):
		"""Settled deletes, so a later merge has tuples to drop."""
		self.node.safe_psql(
		    'postgres',
		    "DELETE FROM %s WHERE MOD(id, %d) = 0;" % (table, DELETE_MODULUS))

	def _merge(self, table):
		"""CHECKPOINT's page-merge pass, on a table sparse enough to merge."""
		self.node.execute("CHECKPOINT;")

	def _verify(self, con, table, view, label):
		"""The snapshot's captured view must come back through every path."""
		ids = [r[0] for r in view]
		pairs = sorted((r[0], r[1]) for r in view)

		plans = (
		    ("seq", "SET LOCAL enable_indexscan = off;"
		     "SET LOCAL enable_bitmapscan = off;"),
		    ("index", "SET LOCAL enable_seqscan = off;"
		     "SET LOCAL enable_bitmapscan = off;"),
		    ("bitmap", "SET LOCAL enable_seqscan = off;"
		     "SET LOCAL enable_indexscan = off;"),
		)
		for plan, prep in plans:
			where = "%s/%s" % (label, plan)
			rows, distinct = con.execute(
			    prep +
			    "SELECT count(*), count(DISTINCT id) FROM %s;" % table)[0]
			self.assertEqual((where, rows), (where, len(ids)))
			self.assertEqual((where, distinct), (where, len(ids)))
			got = sorted(
			    (r[0], r[1])
			    for r in con.execute(prep +
			                         "SELECT id, payload FROM %s;" % table))
			self.assertEqual((where, got == pairs), (where, True))

		# Ordered reads in both directions.  A dropped range or a duplicate
		# shows up in the length first, which keeps the message short.
		con.execute("SET enable_seqscan = off;")
		con.execute("SET enable_bitmapscan = off;")
		forward = [
		    r[0] for r in con.execute("SELECT id FROM %s ORDER BY id;" % table)
		]
		backward = [
		    r[0]
		    for r in con.execute("SELECT id FROM %s ORDER BY id DESC;" % table)
		]
		self.assertEqual((label, 'forward', len(forward)),
		                 (label, 'forward', len(ids)))
		self.assertEqual((label, 'backward', len(backward)),
		                 (label, 'backward', len(ids)))
		self.assertEqual(forward, ids)
		self.assertEqual(backward, list(reversed(ids)))

		# The same with an end bound inside the range: the iterator then checks
		# whether the image it holds already covers the rest of the range.
		lo = ids[len(ids) // 3]
		hi = ids[2 * len(ids) // 3]
		inner = [i for i in ids if lo <= i <= hi]
		forward = [
		    r[0] for r in con.execute(
		        "SELECT id FROM %s WHERE id BETWEEN %d AND %d ORDER BY id;" %
		        (table, lo, hi))
		]
		backward = [
		    r[0] for r in con.execute(
		        "SELECT id FROM %s WHERE id BETWEEN %d AND %d "
		        "ORDER BY id DESC;" % (table, lo, hi))
		]
		self.assertEqual((label, 'bounded forward', forward),
		                 (label, 'bounded forward', inner))
		self.assertEqual((label, 'bounded backward', backward),
		                 (label, 'bounded backward', list(reversed(inner))))

		# Array keys: each element is a lookup of its own that reuses the
		# iterator, and the undo image it holds, from the previous element.
		keys = ids[::max(1, len(ids) // SAMPLE_COUNT)]
		array = f"ARRAY[{','.join(str(k) for k in keys)}]"
		forward = [
		    r[0] for r in con.execute(
		        f"SELECT id FROM {table} WHERE id = ANY({array}) ORDER BY id;")
		]
		backward = [
		    r[0]
		    for r in con.execute(f"SELECT id FROM {table} "
		                         f"WHERE id = ANY({array}) ORDER BY id DESC;")
		]
		self.assertEqual((label, 'array forward', forward),
		                 (label, 'array forward', keys))
		self.assertEqual((label, 'array backward', backward),
		                 (label, 'array backward', list(reversed(keys))))

		# Point lookups: the shape a key/value workload reads with.
		stride = max(1, len(view) // SAMPLE_COUNT)
		for key, payload in view[::stride][:SAMPLE_COUNT]:
			self.assertEqual(
			    [(payload, )],
			    con.execute("SELECT payload FROM %s WHERE id = %d;" %
			                (table, key)))
		con.execute("RESET enable_seqscan;")
		con.execute("RESET enable_bitmapscan;")

	def _run(self, table, seed, rest, fillfactor=None, step=1):
		"""
		Run a chain shape against two readers.

		`seed` writes the chain's full image; `rest` stacks the rest on top.
		One snapshot is taken before the seed, so its walk applies that full
		image, and one after it, so its walk stops above it.  Both must read
		their own view back.
		"""
		self._make(table, fillfactor=fillfactor, step=step)
		before, before_view = self._snapshot(table)
		try:
			seed(table)
			after, after_view = self._snapshot(table)
			try:
				rest(table)
				self._verify(before, table, before_view, 'before-seed')
				self._verify(after, table, after_view, 'after-seed')
			finally:
				self._close(after)
		finally:
			self._close(before)
		self.assertTrue(
		    self.node.execute(
		        "SELECT orioledb_tbl_check('%s'::regclass, true)" %
		        table)[0][0])

	@staticmethod
	def _close(con):
		# An assert-enabled build can catch the defect inside the backend before
		# it returns rows, so the connection may already be gone.
		try:
			con.rollback()
			con.close()
		except Exception:
			pass

	# --------------------------------------------------- split-only chains

	def test_split_diff_above_split_full(self):
		"""
		The #1055 shape.  Measured: SplitFull=194, then SplitDiff=97.

		Several current leaves resolve to the one full historical page, so the
		identity a sideways step deduplicates on must name that page -- for the
		reader that predates it.  The reader that postdates it stops above the
		full image and sees the narrow halves, which must stay distinct.
		"""
		self._run('o_uic_diff_over_full',
		          seed=lambda t: self._parked_interleave(t, 1, 4, 'v1'),
		          rest=lambda t: self._interleave(t, 2, 4, 'v2'),
		          step=4)

	def test_split_full_above_split_full(self):
		"""Two full split images, no differential record.  Measured: SplitFull."""
		self._run('o_uic_full_over_full',
		          seed=lambda t: self._parked_interleave(t, 1, 4, 'v1'),
		          rest=lambda t: self._parked_interleave(t, 2, 4, 'v2'),
		          step=4)

	def test_split_diff_above_compact(self):
		"""
		A differential split above a full compaction image.

		The rewrite drops the rows deleted before it, so its compactions write
		full images.  Measured walks: SplitDiff>Compact and
		SplitDiff>SplitDiff>Compact.
		"""
		self._run('o_uic_diff_over_compact',
		          seed=lambda t: self._rewrite_dropping(t, 'v1'),
		          rest=lambda t: self._interleave(t, 1, 4, 'v2'),
		          step=4)

	def test_two_split_diffs_above_split_full(self):
		"""
		Two differential splits stacked on one full image -- the case where each
		record names its own split key and the walk must keep the tightest bound
		rather than the oldest (#1036).

		Measured: SplitFull, then SplitDiff twice.
		"""

		def rest(table):
			self._interleave(table, 2, 8, 'v2')
			self._interleave(table, 3, 8, 'v3')

		self._run('o_uic_two_diffs',
		          seed=lambda t: self._parked_interleave(t, 1, 8, 'v1'),
		          rest=rest,
		          step=8)

	def test_long_alternating_chain(self):
		"""
		Four records deep, alternating full and differential.

		Measured: SplitFull=386 and SplitDiff=195 over the same leaves.  A rule
		that looks only at the newest differential record, or only at the record
		the walk stops on, gets this wrong at some depth.
		"""

		def rest(table):
			self._interleave(table, 2, 8, 'v2')
			self._parked_interleave(table, 3, 8, 'v3')
			self._interleave(table, 4, 8, 'v4')

		self._run('o_uic_long_alt',
		          seed=lambda t: self._parked_interleave(t, 1, 8, 'v1'),
		          rest=rest,
		          step=8)

	# --------------------------------------------------- merge chains

	def test_merge_full_alone(self):
		"""
		A full merge image: settled deletes give the merge tuples to drop.

		Measured: MergeFull=792.
		"""
		self._run('o_uic_merge_full',
		          seed=self._drop_third,
		          rest=self._merge,
		          fillfactor=10)

	def test_merge_diff_above_full(self):
		"""
		A differential merge image above the full images that seeded it.

		Measured: SplitFull from the rewrite (its compactions drop nothing, so
		they write no image), then MergeDiff -- the merge drops nothing, and the
		pages already carry a retained image, so it writes the boundary key
		only.  Measured walk: MergeDiff>Split.
		"""
		self._run('o_uic_merge_diff',
		          seed=lambda t: self._rewrite(t, 'v1'),
		          rest=self._merge,
		          fillfactor=10)

	def test_split_diff_above_merge_full(self):
		"""A differential split above a full merge image.  Measured: MergeFull=792,
		then SplitDiff=14."""

		def seed(table):
			self._drop_third(table)
			self._merge(table)

		self._run('o_uic_diff_over_mergefull',
		          seed=seed,
		          rest=lambda t: self._interleave(t, 1, 4, 'v2'),
		          fillfactor=10,
		          step=4)

	def test_split_diff_above_merge_diff(self):
		"""A differential split above a differential merge.  Measured: MergeDiff,
		then SplitDiff=9."""

		def seed(table):
			self._rewrite(table, 'v1')
			self._merge(table)

		self._run('o_uic_diff_over_mergediff',
		          seed=seed,
		          rest=lambda t: self._interleave(t, 1, 4, 'v2'),
		          fillfactor=10,
		          step=4)

	def test_merge_diff_above_split_full(self):
		"""
		A differential merge above a full split image.  Measured: SplitFull=12,
		then MergeDiff=8.

		The two merge halves walk into their own predecessors' histories and
		converge on the seed's one full image, so a sideways step that identified
		a historical page by the record it stopped on took them for one page and
		skipped a half: twelve rows of four thousand, on the backward scan only.
		Issue #1056.
		"""
		self._run('o_uic_mergediff_over_full',
		          seed=lambda t: self._parked_interleave(t, 1, 4, 'v1'),
		          rest=lambda t: (self._rewrite(t, 'v2'), self._merge(t)),
		          fillfactor=10,
		          step=4)

	def test_merge_then_split_chain(self):
		"""
		Merge and split records in one chain: the pages are merged and then
		split again under the same readers.

		Measured: SplitFull, MergeDiff, then SplitDiff.
		"""

		def rest(table):
			self._merge(table)
			self._interleave(table, 1, 4, 'v2')

		self._run('o_uic_merge_and_split',
		          seed=lambda t: self._parked_rewrite(t, 'v1'),
		          rest=rest,
		          fillfactor=10,
		          step=4)

	# --------------------------------------------------- deep chains

	def test_deep_chain_mixed(self):
		"""
		Fifteen rounds, alternating differential splits and compactions above the
		seeding full image.

		Measured walk depth 8, distributed over 3, 4, 5, 6, 7 and 8 --
		different leaves reach different depths in one run, so a single pass
		covers a range of them rather than one number.
		"""
		self._deep('o_uic_deep_mixed', 'fddrrddrrddrrdd')

	def test_deep_chain_full_in_the_middle(self):
		"""
		The same depth with a whole-page image half way down the chain, so the
		walk applies differential records, then a record that overwrites the page
		whole, then more differential ones.  The whole-page record is a
		compaction image: the rewrite rounds drop deleted tuples.

		Measured walk depth 8.  This is the shape a rule keyed on "did the walk
		pass a differential record" gets wrong: by the time the walk ends, the
		narrowing those records applied is long overwritten.
		"""
		self._deep('o_uic_deep_middle_full', 'fddrrddfrddrrdd')

	def test_deep_chain_all_full(self):
		"""
		Control at the same depth with no differential record at all: parked
		splits and compactions only.

		Measured walk depth 8.  Every leaf that reaches a given record holds its
		bytes, so the identity is unambiguous -- if this one ever fails, the
		defect is not in telling differential records apart.
		"""
		self._deep('o_uic_deep_all_full', 'frfrfrfrfrfrfrf')

	# --------------------------------------------------- restart

	def test_link_across_restart(self):
		"""
		Page-level undo locations restart from zero after a restart, but leaves
		read from disk keep their old, larger undo location.  So an image made
		after the restart links to a larger location.  Its csn is older than any
		new snapshot, so the walk stops there and must not report corruption.
		"""
		table = 'o_uic_restart'
		self._make(table, step=2)

		# Grow page-level undo well past what the split below writes
		con, _ = self._snapshot(table)
		for i in range(20):
			self._rewrite_by(table, 'w%d' % (i % 10), PAD + 10 * i)
		self._close(con)

		self.node.safe_psql('postgres', "CHECKPOINT;")
		self.node.stop()
		self.node.start()

		# Split the leaves under a pinned snapshot.  An insert, not an update:
		# an update reads its own new images, so the reads would not be reached.
		con, view = self._snapshot(table)
		try:
			self._interleave(table, 1, 2, 'x0')
			self._verify(con, table, view, 'after-restart')
		finally:
			self._close(con)
		self.assertTrue(
		    self.node.execute(
		        "SELECT orioledb_tbl_check('%s'::regclass, true)" %
		        table)[0][0])

	# ---------------------------------------- combined-iteration edge cases

	def test_nested_split_diff_both_sides(self):
		"""
		Two SplitDiff records where a page falls on opposite sides:
		right of the older split, left of the newer one.

		After the first split at key B, a right child P_right is itself
		split at key C.  Leaf P_right_left (range [B, C)) is the left
		half of the second split and the right half of the first.  The
		chain walk clears both rightmost (at SplitDiff #2, left half)
		and leftmost (at SplitDiff #1, right half).

		undo_it_next_page re-finds the same page and must return false
		even with both flags cleared.

		The combined-iteration path that calls undo_it_next_page is only
		entered when have_current_undo() is true in the reading backend,
		so the snapshot connection writes to an auxiliary table.

		Pre-fix: Assert(undoIt->rightmost || undoIt->leftmost) fired.
		"""
		table = 'o_uic_nested_sd_sides'
		self._make(table, step=8)
		self.node.safe_psql(
		    'postgres', "CREATE TABLE o_uic_aux"
		    " (id int NOT NULL PRIMARY KEY) USING orioledb;")

		self._parked_interleave(table, 1, 8, 'v1')

		con, view = self._snapshot(table)
		try:
			con.execute("INSERT INTO o_uic_aux VALUES (1);")
			self._interleave(table, 2, 8, 'v2')
			self._interleave(table, 3, 8, 'v3')
			self._verify(con, table, view, 'nested-sd-sides')
		finally:
			self._close(con)
		self.assertTrue(
		    self.node.execute(
		        "SELECT orioledb_tbl_check('%s'::regclass, true)" %
		        table)[0][0])

	def test_combined_switch_repeats_last_row(self):
		"""
		The #1581 failure: a combined iteration returns the same key twice in
		a row.

		A forward combined iteration that switches to a wider image resumes at
		that image's first item, which can be the first item of the narrow
		image it has just finished.  Every visible row in between comes back a
		second time.  If the reader sees only one row there, the repeat is
		exactly the row it has just returned.  Here the reader sees one base
		row in four: the others, and the first interleave, are committed after
		its snapshot, but sit on the pages when the splits take their images.
		"""
		table = 'o_uic_repeat_last'
		self.node.safe_psql(
		    'postgres', "CREATE TABLE %s ("
		    "    id int NOT NULL,"
		    "    payload text NOT NULL,"
		    "    PRIMARY KEY (id)"
		    ") USING orioledb;"
		    "CREATE TABLE o_uic_repeat_aux"
		    " (id int NOT NULL PRIMARY KEY) USING orioledb;" % table)
		self.node.execute("INSERT INTO %s (SELECT id * 8, repeat('v0', %d) "
		                  "FROM generate_series(1, %d) id "
		                  "WHERE mod(id, 4) = 0);" % (table, PAD, ROWS))

		older, _ = self._snapshot(table)
		try:
			hider = self.node.connect()
			try:
				hider.begin()
				hider.execute(
				    "INSERT INTO %s (SELECT id * 8, repeat('v0', %d) "
				    "FROM generate_series(1, %d) id "
				    "WHERE mod(id, 4) <> 0);" % (table, PAD, ROWS))
				with self._park_seq_scan(table):
					hider.execute(
					    "INSERT INTO %s (SELECT id * 8 + 1, repeat('v1', %d) "
					    "FROM generate_series(1, %d) id);" %
					    (table, PAD, ROWS))
				con, view = self._snapshot(table)
				hider.commit()
			finally:
				hider.close()
			try:
				con.execute("INSERT INTO o_uic_repeat_aux VALUES (1);")
				self._interleave(table, 2, 8, 'v2')
				self._parked_interleave(table, 3, 8, 'v3')
				self._interleave(table, 4, 8, 'v4')
				self._verify(con, table, view, 'repeat-last')
			finally:
				self._close(con)
		finally:
			self._close(older)
		self.assertTrue(
		    self.node.execute(
		        "SELECT orioledb_tbl_check('%s'::regclass, true)" %
		        table)[0][0])

	# --------------------------------------------------- composed helpers

	def _parked_interleave(self, table, offset, step, payload):
		with self._park_seq_scan(table):
			self._interleave(table, offset, step, payload)

	def _parked_rewrite(self, table, payload):
		with self._park_seq_scan(table):
			self._rewrite(table, payload)

	# ---------------------------------- compaction without a dropped tuple

	def _page_undo_used(self):
		return self.node.execute(
		    "SELECT lastUsedLocation FROM orioledb_get_undo_meta() "
		    "WHERE undo_type = 'page'")[0][0]

	def _leaf_count(self, table):
		structure = self.node.execute(
		    "SELECT orioledb_tbl_structure('%s'::regclass, '%s', %d);" %
		    (table, STRUCTURE_FLAGS, STRUCTURE_DEPTH))[0][0]
		return structure, len(
		    tbl_structure_to_json(structure)[table + '_pkey'][0])

	def _make_small(self, table):
		self.node.safe_psql(
		    'postgres', "CREATE TABLE %s ("
		    "    id int NOT NULL,"
		    "    payload text NOT NULL,"
		    "    PRIMARY KEY (id)"
		    ") USING orioledb;"
		    "INSERT INTO %s "
		    "(SELECT id, repeat('a', %d) FROM generate_series(1, %d) id);" %
		    (table, table, SMALL_PAD, SMALL_ROWS))

	def _scatter_updates(self, table, ids):
		"""
		Update the rows one by one, each time to a different size.  The
		stride scatters consecutive sizes over SIZE_MIN..SIZE_MIN+SIZE_SPAN-1,
		so the leaf compacts instead of splitting.
		"""
		con = self.node.connect(autocommit=True)
		try:
			for i in range(1, UPDATES + 1):
				con.execute(
				    "UPDATE %s SET payload = repeat('b', %d + mod(%d * %d, %d)) "
				    "WHERE id = %d;" % (table, SIZE_MIN, i, SIZE_STRIDE,
				                        SIZE_SPAN, ids[i % len(ids)]))
		finally:
			con.close()

	def _cursor_reader(self, table, seq_scan=False):
		"""
		An RR reader that has read its view and holds a scan open on the table:
		an index scan, or a sequential scan when seq_scan.
		"""
		con = self.node.connect()
		con.begin()
		con.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;")
		view = con.execute("SELECT id, payload FROM %s ORDER BY id;" % table)
		if seq_scan:
			con.execute("SET enable_indexscan = off;")
			con.execute("SET enable_bitmapscan = off;")
			query = "SELECT id, payload FROM %s" % table
		else:
			con.execute("SET enable_seqscan = off;")
			con.execute("SET enable_bitmapscan = off;")
			query = "SELECT id, payload FROM %s ORDER BY id" % table
		con.execute("DECLARE ch NO SCROLL CURSOR FOR %s;" % query)
		first = con.execute("FETCH 1 FROM ch;")
		self.assertEqual(len(first), 1)
		return con, view, first

	def _compaction_keeps_reader(self, table, index_cursor):
		"""
		No tuple is deleted, so compaction has nothing to drop: the reader
		keeps its view, and the compactions write no page image.
		"""
		self._make_small(table)
		self.assertEqual(self._leaf_count(table)[1], 1)
		if index_cursor:
			con, view, first = self._cursor_reader(table)
		else:
			con, view = self._snapshot(table)
			first = []
		try:
			used = self._page_undo_used()
			self._scatter_updates(table, list(range(1, SMALL_ROWS + 1)))
			self.assertEqual(self._page_undo_used(), used)
			if index_cursor:
				rest = con.execute("FETCH ALL FROM ch;")
				self.assertEqual(sorted(first + rest), sorted(view))
				con.execute("CLOSE ch;")
			self._verify(con, table, view, 'compaction-no-drop')
		finally:
			self._close(con)

	def test_compaction_without_drop_writes_no_image(self):
		self._compaction_keeps_reader('o_uic_nodrop', False)

	def test_compaction_without_drop_index_scan_open(self):
		self._compaction_keeps_reader('o_uic_nodrop_idx', True)

	def _three_leaf_seq_cursor(self, table, drop):
		"""
		A sequential scan copies a leaf when it reaches it, so the cursor reads
		the first leaf at FETCH 1 and the second one only at FETCH ALL.  The
		updates hit the second leaf only and compact it without a split.  With
		committed deletes among them the compactions drop tuples and must write
		an image; without, they must write none.  Either way the cursor returns
		the rows of its snapshot.
		"""
		self.node.safe_psql(
		    'postgres', "CREATE TABLE %s ("
		    "    id int NOT NULL,"
		    "    payload text NOT NULL,"
		    "    PRIMARY KEY (id)"
		    ") USING orioledb;"
		    "INSERT INTO %s "
		    "(SELECT id, repeat('a', %d) FROM generate_series(1, %d) id);" %
		    (table, table, SMALL_PAD, THREE_LEAF_ROWS))
		structure, leaves = self._leaf_count(table)
		self.assertGreaterEqual(leaves, 3)
		bounds = [
		    int(key) for key in re.findall(
		        r"downlink = \d+, key = \('(\d+)'\)", structure)
		]
		self.assertGreaterEqual(bounds[1] - HOT_ROWS, bounds[0])
		con, view, first = self._cursor_reader(table, seq_scan=True)
		try:
			# The second leaf ends where the second downlink key starts.
			hot = list(range(bounds[1] - HOT_ROWS, bounds[1]))
			if drop:
				self.node.safe_psql(
				    'postgres', "DELETE FROM %s WHERE id IN (%s) "
				    "AND mod(id, %d) = 0;" %
				    (table, ','.join(map(str, hot)), DELETE_MODULUS))
				hot = [i for i in hot if i % DELETE_MODULUS != 0]
			used = self._page_undo_used()
			self._scatter_updates(table, hot)
			if drop:
				self.assertGreater(self._page_undo_used(), used)
			else:
				self.assertEqual(self._page_undo_used(), used)
			self.assertEqual(self._leaf_count(table)[1], leaves)
			rest = con.execute("FETCH ALL FROM ch;")
			self.assertEqual(sorted(first + rest), sorted(view))
			con.execute("CLOSE ch;")
		finally:
			self._close(con)

	def _compaction_drops_keep_reader(self, table, index_cursor):
		"""
		Committed deletes after the reader's snapshot: a compaction drops
		those tuples, so it must write an image the reader can read them from.
		"""
		self._make_small(table)
		self.assertEqual(self._leaf_count(table)[1], 1)
		if index_cursor:
			con, view, first = self._cursor_reader(table)
		else:
			con, view = self._snapshot(table)
			first = []
		try:
			self._drop_third(table)
			live = [
			    r[0]
			    for r in self.node.execute("SELECT id FROM %s ORDER BY id;" %
			                               table)
			]
			used = self._page_undo_used()
			self._scatter_updates(table, live)
			self.assertGreater(self._page_undo_used(), used)
			if index_cursor:
				rest = con.execute("FETCH ALL FROM ch;")
				self.assertEqual(sorted(first + rest), sorted(view))
				con.execute("CLOSE ch;")
			self._verify(con, table, view, 'compaction-drop')
		finally:
			self._close(con)

	def test_compaction_with_drop_writes_image(self):
		self._compaction_drops_keep_reader('o_uic_drop', False)

	def test_compaction_with_drop_index_scan_open(self):
		self._compaction_drops_keep_reader('o_uic_drop_idx', True)

	def test_compaction_without_drop_seq_scan_open(self):
		self._three_leaf_seq_cursor('o_uic_nodrop_seq', False)

	def test_compaction_with_drop_seq_scan_open(self):
		self._three_leaf_seq_cursor('o_uic_drop_seq', True)


class UndoImageChainOwnWriteTest(UndoImageChainTest):
	"""
	The same chains, read by transactions that have written.

	A reader with undo of its own does not walk the page's undo image alone: it
	merges its own tuples on the current page with the image.  That is another
	code path through the same chains, and every check above has to hold on it.
	"""
	OWN_WRITE = True


if __name__ == '__main__':
	unittest.main()
