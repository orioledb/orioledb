#!/usr/bin/env python3
# coding: utf-8

import os
import unittest
import testgres
import string
import time

from threading import Event, Thread

from testgres.enums import NodeStatus
from testgres.connection import NodeConnection

from .base_test import BaseTest
from .base_test import ThreadQueryExecutor
from .base_test import wait_checkpointer_stopevent
from .base_test import wait_stopevent

# The only session test_merge_into_concurrently_dropped_tree lets park at
# merge_after_target_unlock.
PRESSER_APP = 'merge_test_presser'

# Under Valgrind every step of that test costs tens of times more, so the wait
# for someone to reach the merge window has to be given that much more room --
# a cell reported "nothing parked in the merge window" after 90 seconds while
# the presser was still working through its first scan.
VALGRIND = os.environ.get('USE_VALGRIND', '') == '1'
PARK_TIMEOUT = 900 if VALGRIND else 90


class MergeTest(BaseTest):

	def setUp(self):
		super().setUp()
		self.node.append_conf(
		    'postgresql.conf', "log_min_messages = notice\n"
		    "orioledb.enable_stopevents = true\n")

		self.node.start()  # start PostgreSQL
		self.node.safe_psql(
		    'postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;"
		    "CREATE TABLE IF NOT EXISTS o_merge ("
		    "     id int NOT NULL,"
		    "     PRIMARY KEY (id)"
		    ") USING orioledb;"
		    "TRUNCATE o_merge;")

	def test_merge_into_concurrently_dropped_tree(self):
		"""btree_try_merge_and_unlock() must not merge a tree that has been dropped.

		Step 1 of the merge releases the target page so that locks are not
		taken bottom-up, and only then re-finds the parent.  In that window the
		merging process holds no page of the tree, so a concurrent DROP runs
		o_btree_cleanup_pages() -> free_meta_page() to completion.  The merge
		then descends into a tree that is gone.

		The evictor only merges a page it finds too sparse, so nearly every
		o_mNN leaf is made sparse below: the scan that drives the eviction
		evicts only a few pages, and they must not have to be particular ones.
		Only the o_mNN trees are left sparse, so every merge the evictor
		attempts is one of them; the scan runs over o_filler and therefore
		holds no lock on any of them.
		"""
		NTABLES = 16
		node = self.node
		node.append_conf(
		    'postgresql.conf',
		    "orioledb.main_buffers = 8MB\n"
		    "orioledb.undo_buffers = 32MB\n"
		    # Not bgwriter_num_workers = 0: its minimum is 1, so that leaves
		    # the worker running -- and running it reaches the window below.
		    # Thanks to #1171 for finding this.
		    "orioledb.debug_disable_bgwriter = true\n")
		node.restart()

		node.safe_psql(
		    'postgres', "CREATE TABLE o_filler (id int PRIMARY KEY, pad text)"
		    " USING orioledb;"
		    "INSERT INTO o_filler"
		    " SELECT g, repeat('f', 400) FROM generate_series(1, 150000) g;")
		for i in range(NTABLES):
			node.safe_psql(
			    'postgres',
			    "CREATE TABLE o_m%02d (id int PRIMARY KEY, pad text)"
			    " USING orioledb;"
			    "INSERT INTO o_m%02d"
			    " SELECT g, repeat('x', 400) FROM generate_series(1, 25000) g;"
			    % (i, i))
		node.safe_psql('postgres', "CHECKPOINT;")

		# Keep one row in 18, about one per leaf, so that nearly every o_mNN
		# leaf is sparse and any of them the clock sweep picks starts a merge,
		# wherever the sweep starts.  Merges before the stopevent is armed
		# only join sparse leaves into leaves that are still sparse.
		with node.connect() as maker:
			for i in range(NTABLES):
				maker.execute("DELETE FROM o_m%02d WHERE id %%%% 18 <> 0" % i)
				maker.commit()

		ctrl = node.connect()

		# Under Valgrind the delete phase is slow enough for the clock sweep
		# to evict every sparse o_mNN page before the stopevent is armed.
		# Reload one leaf per tree so the presser can evict them.
		with node.connect() as warmer:
			for i in range(NTABLES):
				warmer.execute("SELECT 1 FROM o_m%02d ORDER BY id LIMIT 1;" %
				               i)

		presser = node.connect()
		presser.execute("SET application_name = '%s';" % PRESSER_APP)

		# Everything that runs page pool maintenance reaches this window, but
		# only the presser may park in it.  It scans o_filler, so it holds no
		# lock on the o_mNN tables.  Anything else parked there can hold what
		# the DROP below waits for, and the event is only reset after the
		# DROP: an autovacuum worker analyzing an o_mNN table holds its
		# relation lock, and the checkpointer holds the tree's checkpoint lock
		# that the DROP's undo callback takes.  CI hung on both.
		ctrl.execute("SELECT pg_stopevent_set('merge_after_target_unlock', "
		             "'$applicationName == \"%s\"');" % PRESSER_APP)

		running = {'go': True}

		def press():
			while running['go']:
				try:
					presser.execute("SELECT count(pad) FROM o_filler;")
				except Exception:
					return

		thread = Thread(target=press)
		thread.start()
		try:
			deadline = time.time() + PARK_TIMEOUT
			parked = None
			while time.time() < deadline:
				pids = [
				    p for row in ctrl.execute(
				        "SELECT waiter_pids FROM pg_stopevents();") if row[0]
				    for p in row[0]
				]
				if pids:
					parked = pids[0]
					break
				time.sleep(0.2)
			if parked is None:
				# Say what everyone was doing, so that a report of this can be
				# told apart from one where the sparse pages were gone.  The
				# doubled %% is not a typo: the execute() wrapper always hands
				# psycopg2 a parameter tuple, so a literal per cent in the SQL
				# has to be escaped or it is read as a placeholder.
				state = ctrl.execute(
				    "SELECT backend_type, state, wait_event_type, wait_event,"
				    " left(query, 40) FROM pg_stat_activity"
				    " WHERE backend_type <> 'client backend'"
				    "    OR query NOT LIKE '%%pg_stat_activity%%';")
				msg = ("nothing parked in the merge window within %d s;"
				       " activity: %s" % (PARK_TIMEOUT, state))
				if VALGRIND:
					# Under Valgrind the presser is slow enough that the
					# window can stay out of reach for the whole budget, and
					# the bgwriter -- which used to wander into it as well --
					# is switched off above.  Nothing about the code under
					# test follows from that, so say so and move on.
					self.skipTest(msg)
				self.fail(msg)

			# the merging tree is one of these; the presser holds no lock on any
			names = ", ".join("o_m%02d" % i for i in range(NTABLES))
			with node.connect() as dropper:
				dropper.execute("DROP TABLE %s;" % names)
				dropper.commit()

			ctrl.execute(
			    "SELECT pg_stopevent_reset('merge_after_target_unlock');")
			time.sleep(10)
		finally:
			running['go'] = False
			try:
				ctrl.execute(
				    "SELECT pg_stopevent_reset('merge_after_target_unlock');")
			except Exception:
				pass
			thread.join(timeout=30)

		with open(node.pg_log_file, errors='replace') as f:
			log = f.read()
		crashed = [
		    line for line in log.splitlines()
		    if 'TRAP' in line or 'terminated by signal' in line
		]
		self.assertEqual(
		    crashed, [],
		    "merge continued into the dropped tree: %s" % (crashed[:1], ))

	def test_non_concurrent_merge_and_checkpoint(self):
		node = self.node
		node.execute("INSERT INTO o_merge"
		             "(SELECT id FROM generate_series(1, 10000, 1) id);")
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_merge'::regclass)")[0]
		    [0])
		node.execute("CHECKPOINT;")
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_merge'::regclass)")[0]
		    [0])

		node.execute("DELETE FROM o_merge WHERE id <= 5000;")
		node.execute("CHECKPOINT;")
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_merge'::regclass)")[0]
		    [0])
		node.stop()

		node.start()
		self.assertEqual(
		    node.execute("SELECT COUNT(*) FROM o_merge;")[0][0], 5000)
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_merge'::regclass)")[0]
		    [0])

	def _open_merge_diff_snapshot(self, table):
		"""
		Shared setup for the test_merge_diff_old_snapshot_* cases: populate a
		low-fillfactor table, open a REPEATABLE READ snapshot, then CHECKPOINT
		so its page-merge pass writes differential merge images above the
		snapshot's csn.
		"""
		node = self.node
		node.safe_psql(
		    'postgres', "CREATE TABLE IF NOT EXISTS %s ("
		    "    id int NOT NULL,"
		    "    payload text NOT NULL,"
		    "    PRIMARY KEY (id)"
		    ") USING orioledb WITH (fillfactor = 10);"
		    "TRUNCATE %s;" % (table, table))
		node.execute(
		    "INSERT INTO %s "
		    "(SELECT id, repeat('x', 100) FROM generate_series(1, 3000) id);" %
		    table)

		con_snap = node.connect()
		con_snap.begin()
		con_snap.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;")
		self.assertEqual(
		    con_snap.execute("SELECT count(*) FROM %s;" % table)[0][0], 3000)

		# CHECKPOINT merges the sparse, co-resident leaves (no deletes -> the
		# merge drops nothing -> differential images), with a fresh csn above
		# the snapshot's.
		node.execute("CHECKPOINT;")
		return con_snap

	def test_merge_diff_old_snapshot_read(self):
		"""
		Exercises the differential merge undo image and its read path.

		A low-fillfactor table keeps leaf pages sparse without any deletes, so
		CHECKPOINT's page-merge pass (checkpoint_try_merge_page ->
		btree_try_merge_pages) merges adjacent resident siblings while dropping
		no tuple -> the merge writes a differential image (boundary key only).
		A REPEATABLE READ snapshot taken before the CHECKPOINT has a csn below
		the merge csn, so its reads of the merged pages route through the
		page-level undo chain and must reconstruct the pre-merge halves by
		trimming the merged page at the boundary key -- returning the exact
		original key set.
		"""
		table = 'o_merge_diff'
		con_snap = self._open_merge_diff_snapshot(table)

		# The old snapshot reads the merged pages through undo and must
		# reconstruct the exact original key set.
		self.assertEqual(
		    con_snap.execute("SELECT count(*) FROM %s;" % table)[0][0], 3000)
		self.assertEqual(
		    con_snap.execute("SELECT count(*) FROM %s "
		                     "WHERE id BETWEEN 1000 AND 2000;" % table)[0][0],
		    1001)
		self.assertEqual(
		    con_snap.execute(
		        "SELECT min(id), max(id), sum(id::bigint) FROM %s;" %
		        table)[0], (1, 3000, 4501500))
		con_snap.rollback()
		con_snap.close()

		self.assertTrue(
		    self.node.execute("SELECT orioledb_tbl_check('%s'::regclass)" %
		                      table)[0][0])

	def test_merge_diff_old_snapshot_index_read(self):
		"""
		Like test_merge_diff_old_snapshot_read, but the old snapshot reads the
		merged pages through an *index* (ordered) scan, which routes the
		page-level undo walk through the iterator (undo_it_find_internal) rather
		than the seq-scan path.  Confirms the iterator seeds its working image
		from the live merged leaf before reconstructing differential halves.
		"""
		table = 'o_merge_diff_idx'
		con_snap = self._open_merge_diff_snapshot(table)
		con_snap.execute("SET enable_seqscan = off;")
		con_snap.execute("SET enable_bitmapscan = off;")

		# Ordered/range index reads route through the page-level undo iterator.
		self.assertEqual(
		    con_snap.execute("SELECT count(*) FROM %s "
		                     "WHERE id BETWEEN 1000 AND 2000;" % table)[0][0],
		    1001)
		self.assertEqual(
		    con_snap.execute("SELECT id FROM %s "
		                     "WHERE id BETWEEN 500 AND 2500 ORDER BY id;" %
		                     table), [(i, ) for i in range(500, 2501)])
		self.assertEqual(
		    con_snap.execute(
		        "SELECT id FROM %s "
		        "WHERE id BETWEEN 500 AND 2500 ORDER BY id DESC;" % table),
		    [(i, ) for i in range(2500, 499, -1)])
		self.assertEqual(
		    con_snap.execute(
		        "SELECT min(id), max(id), sum(id::bigint) FROM %s;" %
		        table)[0], (1, 3000, 4501500))
		con_snap.rollback()
		con_snap.close()

		self.assertTrue(
		    self.node.execute("SELECT orioledb_tbl_check('%s'::regclass)" %
		                      table)[0][0])

	def test_merge_diff_old_snapshot_point_read(self):
		"""
		Like test_merge_diff_old_snapshot_read, but the old snapshot reads the
		merged pages through *point* and *bitmap* lookups, which route through
		o_btree_find_tuple_by_key_cb -> find_page -> o_btree_read_page with a
		partially-loaded page (BTREE_PAGE_FIND_FETCH).  A differential image must
		fully materialize that page before reconstructing in place; this test
		guards the partial-page materialization fix.
		"""
		table = 'o_merge_diff_pt'
		con_snap = self._open_merge_diff_snapshot(table)

		# Point lookups (index scan) over merged pages through undo.
		con_snap.execute("SET enable_seqscan = off;")
		con_snap.execute("SET enable_bitmapscan = off;")
		for pk in (1, 2, 1500, 1501, 2999, 3000):
			self.assertEqual(
			    con_snap.execute(
			        "SELECT id, payload = repeat('x', 100) FROM %s "
			        "WHERE id = %d;" % (table, pk)), [(pk, True)])
		self.assertEqual(
		    con_snap.execute("SELECT count(*) FROM %s "
		                     "WHERE id IN (700, 1300, 2200, 2900);" %
		                     table)[0][0], 4)

		# Bitmap scan over merged pages through undo.
		con_snap.execute("SET enable_bitmapscan = on;")
		con_snap.execute("SET enable_indexscan = off;")
		self.assertEqual(
		    con_snap.execute("SELECT count(*) FROM %s "
		                     "WHERE id < 100 OR id > 2950;" % table)[0][0],
		    99 + 50)
		con_snap.rollback()
		con_snap.close()

		self.assertTrue(
		    self.node.execute("SELECT orioledb_tbl_check('%s'::regclass)" %
		                      table)[0][0])

	def test_split_diff_old_snapshot_read(self):
		"""
		Exercises a no-drop split's read paths under an old snapshot.

		An old REPEATABLE READ snapshot is taken over a fully-populated table.
		Then a second transaction inserts keys interleaved between the existing
		ones, forcing the pre-existing (full) leaves to split.  Each split drops
		no tuple and the leaves carry no retained pre-split history, so it writes
		no page-level undo image at all: both halves are frozen with an invalid
		undo location and read live.  The old snapshot then reads the split
		leaves through seq, index, point and bitmap scans -- each must return the
		exact original key set, with the newly inserted interleaved keys filtered
		out by per-tuple MVCC (physically present on the live halves but
		invisible to the old snapshot).

		Also covers UPDATE-driven splits (a single UPDATE that grows rows and
		re-fetches them through undo), which routes the page-level undo walk
		through the partially-loaded combined-fetch path.
		"""
		node = self.node
		node.safe_psql(
		    'postgres', "CREATE TABLE IF NOT EXISTS o_split_diff ("
		    "    id int NOT NULL,"
		    "    payload text NOT NULL,"
		    "    PRIMARY KEY (id)"
		    ") USING orioledb;"
		    "TRUNCATE o_split_diff;")
		# Even keys 2..10000 fill the leaves.
		node.execute("INSERT INTO o_split_diff "
		             "(SELECT id * 2, repeat('x', 100) "
		             "FROM generate_series(1, 5000) id);")

		con_snap = node.connect()
		con_snap.begin()
		con_snap.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;")
		self.assertEqual(
		    con_snap.execute("SELECT count(*) FROM o_split_diff;")[0][0], 5000)

		# Odd keys 1..9999 interleave between the existing even keys, forcing the
		# pre-existing full leaves to split (no deletes -> no page-level undo
		# image; the halves are frozen with an invalid undo location).
		node.execute("INSERT INTO o_split_diff "
		             "(SELECT id * 2 - 1, repeat('y', 100) "
		             "FROM generate_series(1, 5000) id);")
		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_split_diff;")[0][0], 10000)

		# Seq scan through undo.
		self.assertEqual(
		    con_snap.execute("SELECT count(*) FROM o_split_diff;")[0][0], 5000)
		self.assertEqual(
		    con_snap.execute(
		        "SELECT min(id), max(id), sum(id::bigint), count(*) "
		        "FROM o_split_diff WHERE MOD(id, 2) = 1;")[0],
		    (None, None, None, 0))
		self.assertEqual(
		    con_snap.execute("SELECT min(id), max(id), sum(id::bigint) "
		                     "FROM o_split_diff;")[0], (2, 10000, 25005000))

		# Point + index reads through undo (partial-page combined-fetch path).
		con_snap.execute("SET enable_seqscan = off;")
		con_snap.execute("SET enable_bitmapscan = off;")
		for pk in (2, 1000, 5000, 9998, 10000):
			self.assertEqual(
			    con_snap.execute("SELECT id FROM o_split_diff WHERE id = %d;" %
			                     pk), [(pk, )])
		for odd in (1, 4999, 9999):
			self.assertEqual(
			    con_snap.execute(
			        "SELECT count(*) FROM o_split_diff WHERE id = %d;" %
			        odd)[0][0], 0)
		self.assertEqual(
		    con_snap.execute("SELECT count(*) FROM o_split_diff "
		                     "WHERE id BETWEEN 1000 AND 2000;")[0][0], 501)

		# Bitmap scan through undo.
		con_snap.execute("SET enable_bitmapscan = on;")
		con_snap.execute("SET enable_indexscan = off;")
		self.assertEqual(
		    con_snap.execute("SELECT count(*) FROM o_split_diff "
		                     "WHERE id < 200 OR id > 9800;")[0][0], 99 + 100)
		con_snap.rollback()
		con_snap.close()

		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_split_diff'::regclass)")
		    [0][0])

	def test_split_diff_scan_during_split(self):
		"""
		A sequential scan on an old snapshot must not return a row twice while
		the leaves under it are splitting.

		Scanning keeps a page-level undo image alive for every split, so each
		live leaf reconstructs the page it came from.  A leaf produced by two
		splits sits strictly inside the older image, and the walk has to start
		at that leaf's own low boundary -- otherwise it re-emits the keys that
		went to a sibling the scan visits on its own.
		"""
		node = self.node
		node.safe_psql(
		    'postgres', "CREATE TABLE IF NOT EXISTS o_split_conc ("
		    "    id int NOT NULL,"
		    "    payload text NOT NULL,"
		    "    PRIMARY KEY (id)"
		    ") USING orioledb;"
		    "TRUNCATE o_split_conc;")
		node.execute("INSERT INTO o_split_conc "
		             "(SELECT id * 2, repeat('x', 100) "
		             "FROM generate_series(1, 5000) id);")

		# The scan has to be in flight when the pages split -- that is what
		# makes the split keep a page-level undo image at all -- so it runs
		# from its own thread, started before the interleaving insert and
		# stopped after it.
		stop = Event()
		outcome = {}

		def scanner():
			con = node.connect()
			try:
				con.begin()
				con.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;")
				con.execute("SET enable_indexscan = off;")
				con.execute("SET enable_bitmapscan = off;")
				outcome['first'] = con.execute(
				    "SELECT count(*) FROM o_split_conc;")[0][0]
				while not stop.is_set():
					# Any key the scan hands out twice shows up here.
					dups = con.execute("SELECT id, count(*) FROM o_split_conc "
					                   "GROUP BY id HAVING count(*) > 1 "
					                   "ORDER BY id;")
					if dups:
						outcome['bad'] = dups[:5]
						return
				outcome['last'] = con.execute(
				    "SELECT count(*), min(id), max(id), sum(id::bigint) "
				    "FROM o_split_conc;")[0]
			except Exception as e:
				outcome['error'] = repr(e)
			finally:
				con.rollback()
				con.close()

		t = Thread(target=scanner)
		t.start()
		try:
			deadline = time.time() + 30
			while ('first' not in outcome and t.is_alive()
			       and time.time() < deadline):
				time.sleep(0.01)
			time.sleep(0.3)

			node.execute("INSERT INTO o_split_conc "
			             "(SELECT id * 2 - 1, repeat('y', 100) "
			             "FROM generate_series(1, 5000) id);")
			time.sleep(0.2)
		finally:
			stop.set()
			t.join(timeout=60)

		self.assertNotIn('error', outcome)
		self.assertEqual(outcome.get('first'), 5000)
		self.assertNotIn('bad', outcome)
		self.assertEqual(outcome.get('last'), (5000, 2, 10000, 25005000))

		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_split_conc;")[0][0], 10000)
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_split_conc'::regclass)")
		    [0][0])

	def test_split_diff_backward_scan_across_split(self):
		"""
		A backward ordered scan must not lose rows to a split under it.

		A cursor holds the scan in flight between two FETCHes, so the split
		lands at an exactly reproducible point rather than by timing.  While
		the scan is parked, interleaved keys split every leaf under it, twice
		over: the leaf the scan is standing on ends up as the right half of one
		split whose own history is another split.

		Both halves of a differential split image (UndoPageImageSplitDiff) keep
		their own narrow contents but their undo chains converge on the same
		older history.  A backward step that identified a historical image by
		where its chain stopped therefore could not tell the two halves apart,
		took the left one for already covered, and stepped past it -- dropping
		every row on it.  Issue #1036.
		"""
		node = self.node
		node.safe_psql(
		    'postgres', "CREATE TABLE IF NOT EXISTS o_backscan ("
		    "    id int NOT NULL,"
		    "    payload text NOT NULL,"
		    "    PRIMARY KEY (id)"
		    ") USING orioledb;"
		    "TRUNCATE o_backscan;")
		node.execute("INSERT INTO o_backscan "
		             "(SELECT id * 2, repeat('x', 100) "
		             "FROM generate_series(1, 2000) id);")

		con = node.connect()
		try:
			con.begin()
			con.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;")
			con.execute("SET enable_seqscan = off;")
			con.execute("SET enable_bitmapscan = off;")
			con.execute("DECLARE c NO SCROLL CURSOR FOR "
			            "SELECT id FROM o_backscan ORDER BY id DESC;")
			# Park the scan a few leaves in, still far from the low keys.
			got = [r[0] for r in con.execute("FETCH 100 FROM c;")]

			# Split every leaf under the parked scan.
			node.execute("INSERT INTO o_backscan "
			             "(SELECT id * 2 - 1, repeat('y', 100) "
			             "FROM generate_series(1, 2000) id);")

			got += [r[0] for r in con.execute("FETCH ALL FROM c;")]
			self.assertEqual(got, [i * 2 for i in range(2000, 0, -1)])
		finally:
			con.rollback()
			con.close()

	def test_split_diff_over_full_image_chain(self):
		"""
		A page-level undo chain must not mix a full image with a differential one.

		A full image (UndoPageImageSplit) carries the whole page, so applying it
		overwrites whatever the chain walk has built.  A differential split
		(UndoPageImageSplitDiff) carries no page bytes at all and transforms the
		image the walk is holding, in place.  Mixed, the differential record is
		applied to a base it was not computed against, and the bound the walk
		narrowed from its split key survives into a page the full image has
		since widened back -- so a backward scan re-reads the same leaves and
		returns every row several times.  Issue #1055.

		page_add_image_to_undo() picks the kind at write time: a split that
		drops no tuple writes a differential image, unless a sequential scan is
		registered on the tree, in which case it writes a full one.  So a cursor
		held open over a sequential scan decides the first split, and closing it
		decides the second -- no timing involved.  The old REPEATABLE READ
		snapshot held throughout retains the undo, so neither split may take the
		branch that writes no image at all.
		"""
		node = self.node
		node.safe_psql(
		    'postgres', "CREATE TABLE IF NOT EXISTS o_mixed_chain ("
		    "    id int NOT NULL,"
		    "    payload text NOT NULL,"
		    "    PRIMARY KEY (id)"
		    ") USING orioledb;"
		    "TRUNCATE o_mixed_chain;")
		# Two free slots between each pair of keys, so both rounds of
		# interleaved inserts split the same leaves.
		node.execute("INSERT INTO o_mixed_chain "
		             "(SELECT id * 4, repeat('x', 100) "
		             "FROM generate_series(1, 5000) id);")
		expected = [i * 4 for i in range(1, 5001)]

		con_snap = node.connect()
		try:
			con_snap.begin()
			con_snap.execute(
			    "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;")
			# Takes the snapshot and starts retaining undo.  The read finishes,
			# so it leaves no sequential scan registered.
			self.assertEqual(
			    con_snap.execute("SELECT count(*) FROM o_mixed_chain;")[0][0],
			    len(expected))

			# Round one: split every leaf while a sequential scan is parked on
			# the tree, which forces a full image.
			con_hold = node.connect()
			try:
				con_hold.begin()
				con_hold.execute("SET enable_indexscan = off;")
				con_hold.execute("SET enable_bitmapscan = off;")
				con_hold.execute("DECLARE ch NO SCROLL CURSOR FOR "
				                 "SELECT id FROM o_mixed_chain;")
				self.assertEqual(len(con_hold.execute("FETCH 1 FROM ch;")), 1)
				node.execute("INSERT INTO o_mixed_chain "
				             "(SELECT id * 4 + 1, repeat('y', 100) "
				             "FROM generate_series(1, 5000) id);")
				con_hold.execute("CLOSE ch;")
			finally:
				con_hold.rollback()
				con_hold.close()

			# Round two: nothing is parked now, so the same leaves split into
			# differential images stacked on the full ones.
			node.execute("INSERT INTO o_mixed_chain "
			             "(SELECT id * 4 + 2, repeat('z', 100) "
			             "FROM generate_series(1, 5000) id);")

			con_snap.execute("SET enable_seqscan = off;")
			con_snap.execute("SET enable_bitmapscan = off;")
			forward = [
			    r[0] for r in con_snap.execute(
			        "SELECT id FROM o_mixed_chain ORDER BY id;")
			]
			backward = [
			    r[0] for r in con_snap.execute(
			        "SELECT id FROM o_mixed_chain ORDER BY id DESC;")
			]
			# Compare the sizes first: the failure is a flood of duplicates, and
			# the count says so in one line.
			self.assertEqual(len(forward), len(expected))
			self.assertEqual(len(backward), len(expected))
			self.assertEqual(forward, expected)
			self.assertEqual(backward, list(reversed(expected)))
		finally:
			# An assert-enabled build catches the same defect as an ordering
			# assertion in the backend instead of returning the rows, so the
			# connection may already be gone by now.  Don't let tearing it down
			# mask what failed.
			try:
				con_snap.rollback()
				con_snap.close()
			except Exception:
				pass

	def _split_diff_base(self, table):
		"""
		Fill a table, then split every leaf once into full page-level images
		while an older snapshot retains the undo.  Every leaf then carries a
		page-level history, so later splits keep an image instead of freezing
		both halves; with no sequential scan registered those are
		differential.  Returns the older snapshot's connection and the key
		set a snapshot taken now sees.
		"""
		node = self.node
		node.safe_psql(
		    'postgres', f"CREATE TABLE IF NOT EXISTS {table} ("
		    "    id int NOT NULL,"
		    "    payload text NOT NULL,"
		    "    PRIMARY KEY (id)"
		    ") USING orioledb;"
		    f"TRUNCATE {table};"
		    f"CREATE TABLE IF NOT EXISTS {table}_aux (id int PRIMARY KEY) "
		    "USING orioledb;"
		    f"TRUNCATE {table}_aux;")
		# Free slots between the keys, so every round below splits the same
		# leaves again.
		node.execute(f"INSERT INTO {table} "
		             "(SELECT id * 4, repeat('x', 100) "
		             "FROM generate_series(1, 2000) id);")

		con_old = node.connect()
		con_old.begin()
		con_old.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;")
		con_old.execute(f"SELECT count(*) FROM {table};")

		# A sequential scan parked on the tree forces full images.
		con_hold = node.connect()
		try:
			con_hold.begin()
			con_hold.execute("SET enable_indexscan = off;")
			con_hold.execute("SET enable_bitmapscan = off;")
			con_hold.execute("DECLARE ch NO SCROLL CURSOR FOR "
			                 f"SELECT id FROM {table};")
			self.assertEqual(len(con_hold.execute("FETCH 1 FROM ch;")), 1)
			node.execute(f"INSERT INTO {table} "
			             "(SELECT id * 4 + 1, repeat('y', 100) "
			             "FROM generate_series(1, 2000) id);")
			con_hold.execute("CLOSE ch;")
		finally:
			con_hold.rollback()
			con_hold.close()

		expected = sorted([i * 4 for i in range(1, 2001)] +
		                  [i * 4 + 1 for i in range(1, 2001)])
		return con_old, expected

	def _open_writing_reader(self, table, expected):
		"""
		A REPEATABLE READ reader that has written something of its own: only
		then do its iterators merge the live leaf with the undo image
		(combinedResult).
		"""
		con = self.node.connect()
		con.begin()
		con.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;")
		self.assertEqual(
		    con.execute(f"SELECT count(*) FROM {table};")[0][0], len(expected))
		con.execute(f"INSERT INTO {table}_aux VALUES (1);")
		return con

	def test_split_diff_twice_seq_scan(self):
		"""
		A sequential scan of a writing reader must survive a differential
		split whose left half was split differentially again.  This is the
		route an Antithesis run took (ORI-336).

		The second split is parked on the page_split stop event after it chose
		a differential image but before the parent has the new right sibling's
		downlink.  A sequential scan that registers in that window follows the
		stale downlink, finds the leaf's hikey short of it and falls back to a
		tree iterator, which steps across both halves.  Both halves walk back
		to the first split's record, so undo_it_next_page() finds the same
		page again with neither rightmost nor leftmost set; it used to assert
		that this could only happen at an edge.
		"""
		node = self.node
		con_old, expected = self._split_diff_base('o_diff2s')
		con = self._open_writing_reader('o_diff2s', expected)
		con_split = node.connect()
		con_ctl = node.connect()
		splitter = None
		try:
			# Round one: differential splits of the leftmost leaf.
			node.execute("INSERT INTO o_diff2s "
			             "(SELECT -id, repeat('z', 100) "
			             "FROM generate_series(1, 150) id);")

			# Round two, parked right after its first leaf split.
			con_split.execute("SET orioledb.enable_stopevents = true;")
			split_pid = con_split.pid
			con_ctl.execute("SELECT pg_stopevent_set('page_split', 'true');")
			splitter = ThreadQueryExecutor(
			    con_split, "INSERT INTO o_diff2s "
			    "(SELECT -id, repeat('w', 100) "
			    "FROM generate_series(151, 300) id);")
			splitter.start()
			wait_stopevent(node, split_pid)

			con.execute("SET enable_indexscan = off;")
			con.execute("SET enable_bitmapscan = off;")
			self.assertEqual(
			    con.execute(
			        "SELECT count(*), min(id), max(id), sum(id::bigint) "
			        "FROM o_diff2s;")[0],
			    (len(expected), min(expected), max(expected), sum(expected)))
		finally:
			con_ctl.execute("SELECT pg_stopevent_reset('page_split');")
			if splitter is not None:
				splitter.join()
			con_split.commit()
			# An assert-enabled build may abort the backend instead, so the
			# connections may be gone; don't mask what failed.
			for c in (con, con_old, con_split, con_ctl):
				try:
					c.rollback()
					c.close()
				except Exception:
					pass

	def test_split_diff_update_grow(self):
		"""
		A single UPDATE that grows every row, forcing in-statement page splits
		and re-fetches of the rows being updated through the (partially-loaded)
		combined-fetch undo path.  Regression guard for the differential split
		image + partial-page materialization.
		"""
		node = self.node
		node.safe_psql(
		    'postgres', "CREATE TABLE IF NOT EXISTS o_split_upd ("
		    "    key int PRIMARY KEY, val int, spacer text"
		    ") USING orioledb;"
		    "TRUNCATE o_split_upd;")
		node.execute("INSERT INTO o_split_upd "
		             "(SELECT i, i, '' FROM generate_series(1, 100) i);")
		node.execute("UPDATE o_split_upd SET spacer = repeat('a', 96) "
		             "WHERE key > 1;")
		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_split_upd;")[0][0], 100)
		self.assertEqual(
		    node.execute("SELECT bool_and(spacer = repeat('a', 96)) "
		                 "FROM o_split_upd WHERE key > 1;")[0][0], True)
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_split_upd'::regclass)")
		    [0][0])

	def test_merge_empty_leaves_combined_scan(self):
		"""
		A combined scan stepping onto a leaf merged from empty leaves must not
		return its own row before older rows from the same leaf (#1581).

		A rolled-back insert leaves a run of empty leaves; a parked checkpoint
		keeps them from being merged right away.  After the reader takes its
		snapshot and inserts its own row past them, they merge with the leaf
		holding that row.  Stepping onto the merged leaf, the scan finds the
		reader's snapshot of the empty leaf first and must go on to the next
		historical page before merging in its own tuples.
		"""
		node = self.node
		node.safe_psql(
		    'postgres', "CREATE TABLE o_merge_empty ("
		    "    id int PRIMARY KEY, payload text"
		    ") USING orioledb;"
		    "INSERT INTO o_merge_empty SELECT i * 10, repeat('b', 200)"
		    " FROM generate_series(1, 300) i;"
		    "INSERT INTO o_merge_empty SELECT i * 10, repeat('b', 200)"
		    " FROM generate_series(701, 1000) i;")
		# The checkpoint only walks into a tree with dirty pages.
		node.execute("UPDATE o_merge_empty SET payload = 'c' WHERE id = 10;")

		# A checkpoint parked on the tree defers merges under the root.
		ctl = node.connect(autocommit=True)
		ctl.execute("SELECT pg_stopevent_set('checkpoint_step', "
		            "'$.action == \"walkDownwards\" && "
		            "$.treeName == \"o_merge_empty_pkey\"');")
		chk_con = node.connect(autocommit=True)
		chk = ThreadQueryExecutor(chk_con, "CHECKPOINT;")
		chk.start()
		wait_checkpointer_stopevent(node)

		con = node.connect()
		con.begin()
		con.execute("INSERT INTO o_merge_empty SELECT i, repeat('a', 200)"
		            " FROM generate_series(3001, 6999) i;")
		con.rollback()
		con.close()

		reader = node.connect()
		reader.begin()
		reader.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;")
		view = [
		    r[0] for r in reader.execute(
		        "SELECT id FROM o_merge_empty WHERE id >= 2500 ORDER BY id;")
		]
		reader.execute("INSERT INTO o_merge_empty VALUES (7015, 'own');")

		# A registered sequential scan makes the merges keep page images.
		hold = node.connect()
		hold.begin()
		hold.execute("SET enable_indexscan = off;"
		             "SET enable_bitmapscan = off;")
		hold.execute("DECLARE ch NO SCROLL CURSOR FOR "
		             "SELECT id FROM o_merge_empty;")
		hold.execute("FETCH 1 FROM ch;")
		ctl.execute("SELECT pg_stopevent_reset('checkpoint_step');")
		chk.join()
		node.execute("CHECKPOINT;")
		hold.execute("CLOSE ch;")
		hold.rollback()
		hold.close()

		reader.execute("SET enable_seqscan = off;"
		               "SET enable_bitmapscan = off;")
		got = [
		    r[0] for r in reader.execute(
		        "SELECT id FROM o_merge_empty WHERE id >= 2500 ORDER BY id;")
		]
		self.assertEqual(got, sorted(view + [7015]))
		reader.rollback()
		reader.close()
		chk_con.close()
		ctl.close()

	def test_merge_under_range_scan_end_bound(self):
		"""
		A range scan decides once per leaf whether its end bound may fall on
		that leaf.  A merge with the right sibling brings keys past the bound
		into the leaf, and the scan must not return them.
		"""
		node = self.node
		table = 'o_merge_bound'
		node.safe_psql(
		    'postgres', f"CREATE TABLE {table} ("
		    "    id int NOT NULL,"
		    "    payload text NOT NULL,"
		    "    PRIMARY KEY (id)"
		    ") USING orioledb WITH (fillfactor = 10);"
		    f"INSERT INTO {table} "
		    "(SELECT id, repeat('x', 100) FROM generate_series(1, 3000) id);")
		leaves = (f"SELECT count FROM orioledb_tree_stat('{table}'::regclass) "
		          "WHERE level = 0;")
		leaves_before = node.execute(leaves)[0][0]

		con = node.connect()
		con.begin()
		con.execute("SET LOCAL enable_seqscan = off;")
		con.execute("SET LOCAL enable_bitmapscan = off;")
		# Which leaves survive the merges isn't known in advance, so stop a
		# scan after every row of a few adjacent leaves.  The bound is 8 rows
		# further, on one of the next leaves.
		stops = range(104, 122)
		rows = {}
		for stop in stops:
			con.execute(f"DECLARE c{stop} CURSOR FOR SELECT id FROM {table} "
			            f"WHERE id BETWEEN 1 AND {stop + 8} ORDER BY id;")
			rows[stop] = con.execute(f"FETCH {stop} FROM c{stop};")

		# the sparse leaves are merged with no undo image: the scans go on
		# reading the pages as they are now
		node.execute("CHECKPOINT;")
		self.assertLess(node.execute(leaves)[0][0], leaves_before)

		for stop in stops:
			rows[stop] += con.execute(f"FETCH ALL FROM c{stop};")
			self.assertEqual([row[0] for row in rows[stop]],
			                 list(range(1, stop + 9)))
		con.commit()
		con.close()

	def test_non_concurrent_merge(self):
		node = self.node
		node.execute("INSERT INTO o_merge"
		             "(SELECT id FROM generate_series(1, 10000, 1) id);")
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_merge'::regclass)")[0]
		    [0])
		node.execute("CHECKPOINT;")
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_merge'::regclass)")[0]
		    [0])

		node.execute("DELETE FROM o_merge WHERE id <= 5000;")
		node.stop()

		node.start()
		self.assertEqual(
		    node.execute("SELECT COUNT(*) FROM o_merge;")[0][0], 5000)
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_merge'::regclass)")[0]
		    [0])

	def test_rollback_merge_attempts_per_page(self):
		"""
		Rollback removes a transaction's rows page by page.  A leaf it empties
		gets a few merge attempts, not one per row removed after it turned
		sparse: a failed attempt is retried only once the page fits into
		what its siblings had room for.
		"""
		node = self.node
		# A merge reserves its page-level undo without waiting, and rollback
		# gives up on merges once that is refused.  The ring has to hold all
		# the page-level undo of the transaction for none to be refused.
		node.stop()
		node.append_conf('postgresql.conf', "orioledb.undo_buffers = 128MB\n")
		node.start()
		con = node.connect()
		con.execute("INSERT INTO o_merge"
		            " (SELECT id FROM generate_series(1, 20000) id);")
		con.commit()
		con.execute("INSERT INTO o_merge"
		            " (SELECT id FROM generate_series(20001, 120000) id);")
		stats = ("SELECT attempts, merged, no_undo + skipped_undo"
		         " FROM orioledb_merge_stats();")
		before = con.execute(stats)[0]
		con.rollback()
		after = con.execute(stats)[0]
		con.close()

		attempts = after[0] - before[0]
		merged = after[1] - before[1]
		self.assertEqual(after[2] - before[2], 0)
		self.assertGreater(merged, 100)
		self.assertLessEqual(attempts, 3 * merged)
		self.assertEqual(
		    node.execute("SELECT COUNT(*) FROM o_merge;")[0][0], 20000)
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_merge'::regclass)")[0]
		    [0])

	def test_merge_free_extent_concurrent_checkpoint(self):
		"""
		btree_try_merge_pages() captures the right page's checkpoint number while
		parent, left and right are all locked, then reports the retired page's
		extent via free_extent_for_checkpoint().  If the left page is unlocked
		before that report, the checkpointer can finish the checkpoint
		(checkpoint_ix() -> seq_buf_finalize() + free_seq_buf_pages()), so
		shared->pages[i] becomes OInvalidInMemoryBlkno and the report writes into
		a freed seq_buf.  The fix reports under the left page lock, which blocks
		the checkpointer until the report is done.
		"""
		node = self.node
		node.execute(
		    "INSERT INTO o_merge SELECT g FROM generate_series(1, 20000) g;")

		node.execute("CHECKPOINT;")

		node.execute("DELETE FROM o_merge WHERE mod(id, 8) <> 0;")

		con1 = node.connect()
		con2 = node.connect()
		con3 = node.connect()
		con2_pid = con2.pid

		con1.execute("SELECT pg_stopevent_set('merge_before_free_extent',\n"
		             "'$.treeName == \"o_merge_pkey\" && "
		             "$.hadExtent == true && "
		             "$backendType == \"client backend\"');")

		t2 = ThreadQueryExecutor(
		    con2, "SELECT orioledb_write_pages('o_merge'::regclass);")
		t2.start()
		wait_stopevent(node, con2_pid)

		# Checkpointer should be blocked, because the left page is blocked
		t3 = ThreadQueryExecutor(con3, "CHECKPOINT;")
		t3.start()
		t3.join(10)
		self.assertTrue(
		    t3.is_alive(),
		    "checkpointer must block on the left page lock held by the merge")

		self.assertTrue(
		    con1.execute(
		        "SELECT pg_stopevent_reset('merge_before_free_extent')")[0][0])
		try:
			t2.join()
			t3.join()
		except Exception as e:
			raise AssertionError("The released merge lost its connection!")

		con1.close()
		con2.close()
		con3.close()

		node.stop()
		node.start()
		self.assertEqual(
		    node.execute("SELECT COUNT(*) FROM o_merge;")[0][0], 2500)
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_merge'::regclass)")[0]
		    [0])

	def test_concurrent_checkpoint_begin(self):
		self.concurrent_checkpoint_base(0, 2600, 1)

	def test_concurrent_checkpoint_middle(self):
		self.concurrent_checkpoint_base(2500, 5000, 0)

	def test_concurrent_checkpoint_end(self):
		self.concurrent_checkpoint_base(4000, 800, 5)

	def concurrent_checkpoint_base(self, delete_offset, bp_value,
	                               checkpoint_after_count):
		node = self.node
		node.execute("INSERT INTO o_merge"
		             "(SELECT id FROM generate_series(1, 10000, 1) id);")

		con1 = node.connect()
		con2 = node.connect()
		con3 = node.connect()

		con3.execute("SELECT pg_stopevent_set('checkpoint_step',\n"
		             "'$.action == \"walkDownwards\" && "
		             "$.treeName == \"o_merge_pkey\" && "
		             "$.lokey.id > %d');" % (bp_value))

		t1 = ThreadQueryExecutor(con1, "CHECKPOINT;")
		t1.start()

		wait_checkpointer_stopevent(node)

		con2.begin()
		con2.execute("DELETE FROM o_merge WHERE id > %d AND id <= %d;" %
		             (delete_offset, 5000 + delete_offset))

		t2 = ThreadQueryExecutor(con2, "COMMIT;")
		t2.start()

		con3.execute("SELECT pg_stopevent_reset('checkpoint_step')")

		t1.join()
		t2.join()

		for i in range(checkpoint_after_count):
			node.execute("CHECKPOINT;")
			self.assertTrue(
			    node.execute("SELECT orioledb_tbl_check('o_merge'::regclass)")
			    [0][0])

		con1.close()
		con2.close()
		con3.close()
		node.stop()

		node.start()
		self.assertEqual(
		    node.execute("SELECT COUNT(*) FROM o_merge;")[0][0], 5000)
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_merge'::regclass)")[0]
		    [0])
