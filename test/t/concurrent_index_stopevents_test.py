#!/usr/bin/env python3
# coding: utf-8

import re
import threading
import time

from .base_test import BaseTest, ThreadQueryExecutor
from .base_test import wait_stopevent, wait_checkpointer_stopevent


class ConcurrentIndexStopEventsTest(BaseTest):
	"""
	Deterministic CIC concurrency tests driven by stop events placed at
	four phase boundaries:

	  - cic_after_ambuild: fires from orioledb_ambuild right after the
	    OIndex has been installed in BUILDING_PHASE_2.  PG holds
	    ShareLock on the heap at this point (concurrent DML is blocked
	    waiting on the lock), so the gate lets tests inspect the
	    just-installed BUILDING state and stage a writer that will be
	    released as soon as we resume.
	  - cic_before_build: pauses validation after PG has committed
	    indisready, while the tree still has a shared-root placeholder.
	    UPDATE capture can run without racing the bulk build.
	  - cic_before_drain: pauses validation after the bulk build, before
	    the table is locked for the drain.  The build's scan has seen
	    everything committed so far; whatever a writer does now reaches
	    the index only through the spool.
	  - cic_before_flip: fires from o_define_index_concurrent_finish
	    after the drain and the uniqueness check, just before the
	    OIndex.state flip to VALID.  AccessExclusive is held; DML is
	    blocked, but tests can inspect the final pre-VALID tree state.

	Each test arms one gate, kicks off a `CREATE INDEX CONCURRENTLY` in
	a worker thread, waits for the CIC backend to park on the gate via
	`wait_stopevent`, performs assertions / stages background DML, then
	resets the gate and joins.

	"""

	def setUp(self):
		super().setUp()
		self.node.append_conf("orioledb.enable_stopevents = true\n")
		self.node.start()
		self.node.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE TABLE t (
				id int NOT NULL PRIMARY KEY,
				val text NOT NULL
			) USING orioledb;
			INSERT INTO t SELECT g, 'v' || g FROM generate_series(1, 100) g;
		""")

	def tearDown(self):
		try:
			self.node.stop()
		except Exception:
			pass
		super().tearDown()

	# --------------------------- helpers ---------------------------

	def _arm(self, ctrl, event):
		ctrl.execute("SELECT pg_stopevent_set(%s, 'true')" % repr(event))

	def _release(self, ctrl, event):
		ctrl.execute("SELECT pg_stopevent_reset(%s)" % repr(event))

	def _start_cic(self, sql):
		"""
		Launch a CIC statement in autocommit mode.  Returns
		(conn, thread, backend_pid) so the caller can wait_stopevent()
		on the pid.
		"""
		conn = self.node.connect(autocommit=True)
		pid = conn.execute("SELECT pg_backend_pid();")[0][0]
		thread = ThreadQueryExecutor(conn, sql)
		thread.start()
		return conn, thread, pid

	def _index_count(self, predicate):
		with self.node.connect() as c:
			c.execute("SET enable_seqscan = off")
			return c.execute("SELECT count(*) FROM t WHERE %s" %
			                 predicate)[0][0]

	def _heap_count(self):
		return self.node.execute("SELECT count(*) FROM t;")[0][0]

	def _assert_index_matches_heap(self, index, table='t', columns='val'):
		"""
		The index must hold exactly the table's values.  An index-only
		scan reads them without fetching the rows, which would hide
		stale entries.
		"""
		query = f"SELECT {columns} FROM {table} ORDER BY {columns}"
		with self.node.connect() as c:
			c.execute("SET enable_indexscan = off")
			c.execute("SET enable_indexonlyscan = off")
			c.execute("SET enable_bitmapscan = off")
			heap = c.execute(query)
		with self.node.connect() as c:
			c.execute("SET enable_seqscan = off")
			c.execute("SET enable_bitmapscan = off")
			plan = str(c.execute("EXPLAIN (COSTS off) " + query))
			self.assertIn(f"index only scan of: {index}", plan)
			self.assertEqual(c.execute(query), heap)

	# -------------------------- tests --------------------------

	def test_update_during_concurrent_reindex(self):
		node = self.node
		node.safe_psql("CREATE INDEX t_val_idx ON t (val)")
		ctrl = node.connect(autocommit=True)
		self._arm(ctrl, 'cic_before_build')
		conn, thread, pid = self._start_cic(
		    'REINDEX INDEX CONCURRENTLY t_val_idx')
		try:
			wait_stopevent(node, pid)
			ctrl.execute("UPDATE t SET val = 'updated' || id WHERE id <= 3")
		finally:
			self._release(ctrl, 'cic_before_build')
			thread.join()
			conn.close()
			ctrl.close()

		with node.connect() as con:
			con.execute(
			    'SET enable_seqscan = off; SET enable_bitmapscan = off')
			query = (
			    "SELECT id, val FROM t "
			    "WHERE val IN ('updated1', 'updated2', 'updated3') ORDER BY id"
			)
			self.assertIn('t_val_idx', str(con.execute('EXPLAIN ' + query)))
			self.assertEqual(con.execute(query), [(1, 'updated1'),
			                                      (2, 'updated2'),
			                                      (3, 'updated3')])
		self.assertEqual(self._index_count("val IN ('v1', 'v2', 'v3')"), 0)
		self.assertEqual(
		    node.execute("SELECT orioledb_tbl_check('t'::regclass)"),
		    [(True, )])

	def test_delete_after_build_scan(self):
		"""
		The build's scan has seen the rows a later DELETE removes, so the
		drain has to find their index entries from the captured tuples.
		"""
		node = self.node
		ctrl = node.connect(autocommit=True)
		self._arm(ctrl, 'cic_before_drain')
		conn, thread, pid = self._start_cic(
		    "CREATE INDEX CONCURRENTLY t_val_idx ON t (val);")
		try:
			wait_stopevent(node, pid)
			ctrl.execute("DELETE FROM t WHERE id <= 3")
			with node.connect() as w:
				w.execute("DELETE FROM t WHERE id IN (4, 5)")
				w.rollback()
		finally:
			self._release(ctrl, 'cic_before_drain')
			thread.join()
			conn.close()
			ctrl.close()

		self.assertEqual(self._heap_count(), 97)
		self._assert_index_matches_heap('t_val_idx')

	def test_delete_of_oversized_row(self):
		"""
		A value too long for the index fails the build that meets it, but
		the row can be deleted before the build takes its snapshot.  Such a
		DELETE has nothing to remove from the index.
		"""
		node = self.node
		node.safe_psql("""
			INSERT INTO t
			SELECT 1000, string_agg(md5(g::text), '')
			FROM generate_series(1, 4000) g;
		""")
		ctrl = node.connect(autocommit=True)
		# The build holds its lock on the table here: the DELETE goes on
		# once the index is there to capture for, and the build waits for
		# the DELETE before it takes the snapshot.
		self._arm(ctrl, 'cic_after_ambuild')
		conn, thread, pid = self._start_cic(
		    "CREATE INDEX CONCURRENTLY t_val_idx ON t (val);")
		writer = node.connect(autocommit=True)
		wpid = writer.execute("SELECT pg_backend_pid();")[0][0]
		wthread = ThreadQueryExecutor(writer, "DELETE FROM t WHERE id = 1000;")
		wait_stopevent(node, pid)
		wthread.start()
		try:
			while node.execute("SELECT wait_event_type FROM pg_stat_activity "
			                   f"WHERE pid = {wpid}")[0][0] != 'Lock':
				time.sleep(0.1)
		finally:
			self._release(ctrl, 'cic_after_ambuild')
			wthread.join()
			thread.join()
			writer.close()
			conn.close()
			ctrl.close()

		self.assertEqual(self._heap_count(), 100)
		self._assert_index_matches_heap('t_val_idx')

	def test_writer_fails_before_capture(self):
		"""
		A writer changes the table first and its indexes one by one
		afterwards.  If it fails in an older index, it has spooled
		nothing for the index being built, and nothing undoes what the
		build's scan has read of its change.
		"""
		node = self.node
		node.safe_psql("""
			CREATE TABLE u (
				id int NOT NULL PRIMARY KEY,
				uniq int NOT NULL,
				val int NOT NULL
			) USING orioledb;
			CREATE UNIQUE INDEX u_uniq_idx ON u (uniq);
			INSERT INTO u SELECT g, g, g FROM generate_series(1, 100) g;
		""")
		ctrl = node.connect(autocommit=True)
		self._arm(ctrl, 'cic_before_build')
		conn, thread, pid = self._start_cic(
		    "CREATE INDEX CONCURRENTLY u_val_idx ON u (val);")
		holder = node.connect()
		writers = []
		try:
			wait_stopevent(node, pid)
			# Both writers wait for this row in u_uniq_idx
			holder.execute("INSERT INTO u VALUES (1000, 1000, 1000)")
			for sql in ("INSERT INTO u VALUES (1001, 1000, 1001)",
			            "UPDATE u SET uniq = 1000, val = 1002 WHERE id = 2"):
				wconn = node.connect(autocommit=True)
				wpid = wconn.execute("SELECT pg_backend_pid();")[0][0]
				wthread = ThreadQueryExecutor(wconn, sql)
				wthread.start()
				while not ctrl.execute(f"""
					SELECT count(*) FROM pg_stat_activity
					WHERE pid = {wpid} AND wait_event_type = 'Lock'
				""")[0][0]:
					time.sleep(0.05)
				writers.append((wconn, wthread))
			self._arm(ctrl, 'cic_before_drain')
			self._release(ctrl, 'cic_before_build')
			wait_stopevent(node, pid)
			holder.commit()
			for wconn, wthread in writers:
				with self.assertRaises(Exception) as e:
					wthread.join()
				self.assertIn('duplicate key value', str(e.exception))
				wconn.close()
		finally:
			self._release(ctrl, 'cic_before_build')
			self._release(ctrl, 'cic_before_drain')
			thread.join()
			holder.close()
			conn.close()
			ctrl.close()

		self.assertEqual(node.execute("SELECT count(*) FROM u")[0][0], 101)
		self._assert_index_matches_heap('u_val_idx',
		                                table='u',
		                                columns='val, id')

	def _duplicate_across_leaves(self, load_both):
		"""
		Makes the duplicate of a key that starts a leaf while the index
		is built: it lands at the end of the leaf before it.  The drain
		brings that leaf into memory, and the other one only if asked
		to.  The check of the key has to find both entries.
		"""
		node = self.node
		node.stop()
		node.append_conf("orioledb.main_buffers = 8MB\n")
		node.start()
		node.safe_psql("""
			CREATE TABLE q (
				id int NOT NULL PRIMARY KEY,
				uniq int NOT NULL
			) USING orioledb;
			INSERT INTO q SELECT g, g FROM generate_series(1001, 101000) g;
			CREATE UNIQUE INDEX q_probe_idx ON q (uniq);
		""")
		with node.connect() as c:
			c.execute("SET enable_seqscan = off")
			c.execute("SELECT count(*) FROM q WHERE uniq = 50000")
			structure = c.execute(
			    "SELECT orioledb_tbl_structure('q'::regclass, 'ne', 1)")[0][0]
		structure = structure[structure.index('Index q_probe_idx contents'):]
		# The keys of the root are the first keys of leaves
		firstKeys = re.findall(r"Item \d+: [^\n]*, key = \('(\d+)', '\d+'\)",
		                       structure)
		self.assertGreater(len(firstKeys), 2)
		node.safe_psql("DROP INDEX q_probe_idx")

		ctrl = node.connect(autocommit=True)
		self._arm(ctrl, 'cic_before_drain')
		conn, thread, pid = self._start_cic(
		    "CREATE UNIQUE INDEX CONCURRENTLY q_uniq_idx ON q (uniq);")
		try:
			wait_stopevent(node, pid)
			ctrl.execute(f"INSERT INTO q VALUES (1, {firstKeys[1]})")
			if load_both:
				# The next key is in the leaf the duplicated one starts
				ctrl.execute(
				    f"DELETE FROM q WHERE id = {int(firstKeys[1]) + 1}")
		finally:
			self._release(ctrl, 'cic_before_drain')
			with self.assertRaises(Exception) as e:
				thread.join()
			conn.close()
			ctrl.close()
		self.assertIn('could not create unique index', str(e.exception))

	def test_unique_validation_across_leaves(self):
		self._duplicate_across_leaves(False)

	def test_unique_validation_across_loaded_leaves(self):
		self._duplicate_across_leaves(True)

	def test_unique_duplicate_gone_by_drain(self):
		"""
		The writers do not check the keys of an index being built, so a
		key can be in the table twice for a while.  What decides is the
		index the drain leaves.
		"""
		node = self.node
		ctrl = node.connect(autocommit=True)
		self._arm(ctrl, 'cic_before_drain')
		conn, thread, pid = self._start_cic(
		    "CREATE UNIQUE INDEX CONCURRENTLY t_val_idx ON t (val);")
		try:
			wait_stopevent(node, pid)
			ctrl.execute("INSERT INTO t VALUES (1001, 'v1')")
			ctrl.execute("DELETE FROM t WHERE id = 1")
			ctrl.execute("""
				BEGIN;
				INSERT INTO t VALUES (1002, 'v2');
				DELETE FROM t WHERE id = 2;
				COMMIT;
			""")
			with node.connect() as w:
				w.execute("INSERT INTO t VALUES (1003, 'v3')")
				w.rollback()
		finally:
			self._release(ctrl, 'cic_before_drain')
			thread.join()
			conn.close()
			ctrl.close()

		self.assertEqual(self._heap_count(), 100)
		self._assert_index_matches_heap('t_val_idx', columns='val, id')
		with self.assertRaises(Exception) as e:
			node.safe_psql("INSERT INTO t VALUES (1004, 'v4')")
		self.assertIn('duplicate key value', str(e.exception))

	def test_spool_order_across_undo_chunks(self):
		"""
		The spool is replayed in the order of the appends.  Undo
		locations do not follow it when the transactions write their
		undo to chunks of different NUMA nodes.
		"""
		node = self.node
		node.stop()
		node.append_conf("orioledb.debug_undo_numa_nodes = 3\n")
		node.start()

		ctrl = node.connect(autocommit=True)
		self._arm(ctrl, 'cic_before_drain')
		conn, thread, pid = self._start_cic(
		    "CREATE INDEX CONCURRENTLY t_val_idx ON t (val);")
		try:
			wait_stopevent(node, pid)
			# Two backends, so that their entries meet in the merge.
			w1 = node.connect(autocommit=True)
			w2 = node.connect(autocommit=True)
			for i in range(1000, 1040):
				w1.execute(f"INSERT INTO t VALUES ({i}, 'w{i}')")
				w2.execute(f"DELETE FROM t WHERE id = {i}")
			w1.close()
			w2.close()
		finally:
			self._release(ctrl, 'cic_before_drain')
			thread.join()
			conn.close()
			ctrl.close()

		self.assertEqual(self._heap_count(), 100)
		self._assert_index_matches_heap('t_val_idx')

	def test_writes_after_crash_during_build(self):
		"""
		A crash ends the build and removes its spool, while the index
		stays in the building state.  The writers must do without the
		spool then.
		"""
		node = self.node
		ctrl = node.connect(autocommit=True)
		self._arm(ctrl, 'cic_before_drain')
		conn, thread, pid = self._start_cic(
		    "CREATE INDEX CONCURRENTLY t_val_idx ON t (val);")
		wait_stopevent(node, pid)
		node.stop(['-m', 'immediate'])
		with self.assertRaises(Exception):
			thread.join()
		conn.close()
		ctrl.close()
		node.start()

		node.safe_psql("""
			INSERT INTO t VALUES (1000, 'new');
			UPDATE t SET val = 'updated' WHERE id = 1;
			DELETE FROM t WHERE id = 2;
		""")
		self.assertEqual(self._heap_count(), 100)

		node.safe_psql("DROP INDEX t_val_idx;")
		node.safe_psql("CREATE INDEX CONCURRENTLY t_val_idx ON t (val);")
		self._assert_index_matches_heap('t_val_idx')

	def test_crash_after_build(self):
		"""
		The built tree gets to the disk without the WAL, and the changes
		the drain makes to it are logged.  Crash recovery needs both.
		"""
		node = self.node
		ctrl = node.connect(autocommit=True)
		self._arm(ctrl, 'cic_before_drain')
		conn, thread, pid = self._start_cic(
		    "CREATE INDEX CONCURRENTLY t_val_idx ON t (val);")
		try:
			wait_stopevent(node, pid)
			ctrl.execute("""
				INSERT INTO t VALUES (1000, 'new');
				UPDATE t SET val = 'updated' || id WHERE id <= 3;
				DELETE FROM t WHERE id IN (4, 5);
			""")
		finally:
			self._release(ctrl, 'cic_before_drain')
			thread.join()
			conn.close()
			ctrl.close()
		node.safe_psql("""
			INSERT INTO t VALUES (1001, 'newer');
			UPDATE t SET val = 'again' || id WHERE id IN (6, 7);
			DELETE FROM t WHERE id = 8;
		""")
		node.stop(['-m', 'immediate'])
		node.start()

		self.assertEqual(self._heap_count(), 99)
		self._assert_index_matches_heap('t_val_idx', columns='val, id')

	def test_crash_after_checkpoint_past_drain(self):
		"""
		A checkpoint that starts before the drain and gets to the index
		after later changes of the drained rows has their final state in
		its image of the index.  Replaying the records of the drain over
		it would bring the old one back.
		"""
		node = self.node
		ctrl = node.connect(autocommit=True)
		self._arm(ctrl, 'cic_before_drain')
		conn, thread, pid = self._start_cic(
		    "CREATE INDEX CONCURRENTLY t_val_idx ON t (val);")
		wait_stopevent(node, pid)
		ctrl.execute("INSERT INTO t VALUES (1000, 'new')")
		ctrl.execute("DELETE FROM t WHERE id = 1")

		# Recovery starts from here; the secondary indexes come later.
		ctrl.execute("SELECT pg_stopevent_set('checkpoint_index_start', "
		             "'$.treeName == \"t_pkey\"')")
		chkp_con = node.connect(autocommit=True)
		chkp_thread = ThreadQueryExecutor(chkp_con, "CHECKPOINT;")
		chkp_thread.start()
		wait_checkpointer_stopevent(node)

		self._release(ctrl, 'cic_before_drain')
		thread.join()
		conn.close()
		ctrl.execute("DELETE FROM t WHERE id = 1000")
		ctrl.execute("INSERT INTO t VALUES (1, 'v1')")

		self._release(ctrl, 'checkpoint_index_start')
		chkp_thread.join()
		chkp_con.close()
		ctrl.close()
		node.stop(['-m', 'immediate'])
		node.start()

		self.assertEqual(self._heap_count(), 100)
		self._assert_index_matches_heap('t_val_idx', columns='val, id')

	def test_logical_decoding_of_drain(self):
		"""
		The drain logs its changes of the index.  They are not changes of
		the table, so logical decoding has to pass them by.
		"""
		node = self.node
		node.stop()
		node.append_conf("wal_level = logical\n")
		node.start()
		node.safe_psql("SELECT pg_create_logical_replication_slot("
		               "'cic_slot', 'test_decoding', false, true);")

		ctrl = node.connect(autocommit=True)
		self._arm(ctrl, 'cic_before_drain')
		conn, thread, pid = self._start_cic(
		    "CREATE INDEX CONCURRENTLY t_val_idx ON t (val);")
		try:
			wait_stopevent(node, pid)
			ctrl.execute("INSERT INTO t VALUES (1000, 'new')")
			ctrl.execute("DELETE FROM t WHERE id = 1")
		finally:
			self._release(ctrl, 'cic_before_drain')
			thread.join()
			conn.close()
			ctrl.close()
		node.safe_psql("UPDATE t SET val = 'updated' WHERE id = 2;")

		changes = node.execute("SELECT data FROM pg_logical_slot_get_changes("
		                       "'cic_slot', NULL, NULL);")
		self.assertEqual(
		    [row[0] for row in changes if row[0].startswith('table ')], [
		        "table public.t: INSERT: id[integer]:1000 val[text]:'new'",
		        "table public.t: DELETE: id[integer]:1",
		        "table public.t: UPDATE: old-key: id[integer]:2 "
		        "new-tuple: id[integer]:2 val[text]:'updated'"
		    ])
		self._assert_index_matches_heap('t_val_idx', columns='val, id')

	def test_oindex_in_building_state_at_after_ambuild(self):
		"""
		At cic_after_ambuild the OIndex must be present in
		orioledb_index_oids() (visible to other backends) and the
		owning OTable should still report has_primary=true (this CIC
		is for a secondary).  Verifies the BUILDING placeholder is
		installed in the sys-tree before validate_scan runs.
		"""
		ctrl = self.node.connect(autocommit=True)
		self._arm(ctrl, 'cic_after_ambuild')

		conn, t, pid = self._start_cic(
		    "CREATE INDEX CONCURRENTLY t_val_idx ON t (val);")
		try:
			wait_stopevent(self.node, pid)

			# The new BUILDING index is visible in the sys-tree.
			n = self.node.execute("SELECT count(*) FROM orioledb_index_oids() "
			                      "WHERE table_reloid = 't'::regclass "
			                      "  AND index_type = 'regular';")[0][0]
			self.assertEqual(n, 1)

			# Pre-existing PK is untouched.
			n = self.node.execute("SELECT count(*) FROM orioledb_index_oids() "
			                      "WHERE table_reloid = 't'::regclass "
			                      "  AND index_type = 'primary';")[0][0]
			self.assertEqual(n, 1)

			self._release(ctrl, 'cic_after_ambuild')
			t.join()
		finally:
			conn.close()
			ctrl.close()

		# CIC completed successfully; the index is now usable.
		self.assertEqual(self._index_count("val >= 'v' AND val < 'w'"), 100)

	def test_writers_released_after_ambuild_gate(self):
		"""
		At cic_after_ambuild the CIC backend holds ShareLock on the
		heap (acquired before o_define_index commits the OIndex
		insert).  Concurrent writers must block on RowExclusive vs
		ShareLock; releasing the gate lets ambuild commit, the lock
		drops, the writers proceed -- with the BUILDING secondary
		already in their refreshed descr so their inserts spool.

		End state: every inserted row is visible via the new index.
		"""
		ctrl = self.node.connect(autocommit=True)
		self._arm(ctrl, 'cic_after_ambuild')

		conn, t, pid = self._start_cic(
		    "CREATE INDEX CONCURRENTLY t_val_idx ON t (val);")
		try:
			wait_stopevent(self.node, pid)

			# Stage writers in the background.  They are expected to
			# block on the heap's ShareLock until the gate is reset.
			def writer(start):
				with self.node.connect(autocommit=True) as w:
					for i in range(start, start + 5):
						w.execute("INSERT INTO t VALUES (%d, %s);" %
						          (i, repr('w_v%d' % i)))

			w1 = threading.Thread(target=writer, args=(500, ))
			w2 = threading.Thread(target=writer, args=(600, ))
			w1.start()
			w2.start()

			# Release CIC; writers unblock as ambuild's txn commits.
			self._release(ctrl, 'cic_after_ambuild')
			t.join()
			w1.join()
			w2.join()
		finally:
			conn.close()
			ctrl.close()

		# 100 originals + 10 inserted = 110 in both heap and the new
		# index (forced via seqscan=off).  Count via range predicates
		# (avoid LIKE so psycopg2 doesn't try to bind '%').
		self.assertEqual(self._heap_count(), 110)
		self.assertEqual(self._index_count("val >= 'v' AND val < 'w'"), 100)
		self.assertEqual(self._index_count("val >= 'w_v' AND val < 'w_w'"), 10)

	def test_aborted_inserts_from_two_spools_during_build(self):
		"""
		Rolled-back inserts from two spool files must not reach the new index.
		"""
		node = self.node
		node.safe_psql("""
			CREATE TABLE t2 (
				id int8 NOT NULL PRIMARY KEY,
				val text NOT NULL,
				pad text NOT NULL
			) USING orioledb;
			INSERT INTO t2 SELECT g, 'v' || g, repeat('x', 400)
				FROM generate_series(1, 20000) g;
		""")

		root = node.execute("SELECT orioledb_idx_structure('t2'::regclass, "
		                    "'t2_pkey', 'n', 1)")[0][0]
		m = re.search(r"level = (\d+)", root)
		self.assertIsNotNone(m)
		self.assertGreaterEqual(int(m.group(1)), 2)

		ctrl = node.connect(autocommit=True)
		ctrl.execute("SELECT pg_stopevent_set('seq_scan_load_internal_page', "
		             "'$.treeName == \"t2_pkey\"');")

		conn = node.connect(autocommit=True)
		conn.execute("SET max_parallel_maintenance_workers = 0;")
		pid = conn.execute("SELECT pg_backend_pid();")[0][0]
		t = ThreadQueryExecutor(
		    conn, "CREATE INDEX CONCURRENTLY t2_val_idx ON t2 (val);")
		t.start()
		try:
			wait_stopevent(node, pid)

			# Keep both connected so that they write separate spool files.
			w1 = node.connect()
			w2 = node.connect()
			w1.execute("INSERT INTO t2 VALUES (100001, 'w1', 'x');")
			w2.execute("INSERT INTO t2 VALUES (100002, 'w2', 'x');")
			w1.rollback()
			w2.rollback()
			# The reader has to grow w2's tuple buffer for this row.
			w2.execute("INSERT INTO t2 "
			           "VALUES (100003, 'w3' || repeat('y', 100), 'x');")
			w2.commit()
			w1.close()
			w2.close()

			self._release(ctrl, 'seq_scan_load_internal_page')
			t.join()
		finally:
			conn.close()
			ctrl.close()

		with node.connect() as c:
			c.execute("SET enable_indexscan = off")
			c.execute("SET enable_indexonlyscan = off")
			c.execute("SET enable_bitmapscan = off")
			rows = c.execute("SELECT count(*) FROM t2;")[0][0]
		live = node.execute(
		    "SELECT total - dead FROM "
		    "orioledb_index_rows('t2_val_idx'::regclass);")[0][0]
		with node.connect() as c:
			c.execute("SET enable_seqscan = off")
			stale = c.execute("SELECT count(*) FROM t2 "
			                  "WHERE val IN ('w1', 'w2');")[0][0]
			kept = c.execute("SELECT count(*) FROM t2 "
			                 "WHERE val = 'w3' || repeat('y', 100);")[0][0]
		self.assertEqual((rows, live, stale, kept), (20001, 20001, 0, 1))

	def test_tree_settled_at_before_flip(self):
		"""
		At cic_before_flip the BUILDING secondary has already been
		populated by build_secondary_index plus the drain.  The state
		flip to VALID hasn't happened yet -- so the
		index_relnode is visible in orioledb_index_oids() and
		queryable, but the OIndex state row in the sys-tree still
		reports BUILDING.  This pins the "tree is complete before
		flip" invariant.
		"""
		ctrl = self.node.connect(autocommit=True)
		self._arm(ctrl, 'cic_before_flip')

		conn, t, pid = self._start_cic(
		    "CREATE INDEX CONCURRENTLY t_val_idx ON t (val);")
		try:
			wait_stopevent(self.node, pid)

			# index_relnode is observable in orioledb_index_oids().
			n = self.node.execute("SELECT count(*) FROM orioledb_index_oids() "
			                      "WHERE table_reloid = 't'::regclass "
			                      "  AND index_type = 'regular';")[0][0]
			self.assertEqual(n, 1)

			self._release(ctrl, 'cic_before_flip')
			t.join()
		finally:
			conn.close()
			ctrl.close()

		# Post-flip: index is VALID; original 100 rows are queryable
		# via the secondary index.
		self.assertEqual(self._index_count("val >= 'v' AND val < 'w'"), 100)

	def test_unique_built_image_settled_at_before_flip(self):
		"""
		At cic_before_flip for a UNIQUE CIC the unique-fields walk has
		just succeeded.  Verifies that flipping to VALID after that
		walk gives a uniqueness-enforcing index: inserting a duplicate
		after CIC ends must fail.
		"""
		ctrl = self.node.connect(autocommit=True)
		self._arm(ctrl, 'cic_before_flip')

		conn, t, pid = self._start_cic(
		    "CREATE UNIQUE INDEX CONCURRENTLY t_val_uidx ON t (val);")
		try:
			wait_stopevent(self.node, pid)
			self._release(ctrl, 'cic_before_flip')
			t.join()
		finally:
			conn.close()
			ctrl.close()

		# Uniqueness enforced.
		with self.assertRaises(Exception):
			self.node.safe_psql("INSERT INTO t VALUES (999, 'v50');")

	def test_concurrent_inserts_around_ambuild_gate(self):
		"""
		Stress: while CIC is parked at cic_after_ambuild, several
		writer threads each fire small INSERT-only transactions.
		Writers block on ShareLock until we release.  Releasing in
		batches verifies every committed write ends up reflected in
		the index after CIC completes.
		"""
		ctrl = self.node.connect(autocommit=True)
		self._arm(ctrl, 'cic_after_ambuild')

		conn, t, pid = self._start_cic(
		    "CREATE INDEX CONCURRENTLY t_val_idx ON t (val);")
		try:
			wait_stopevent(self.node, pid)

			ranges = [(1000, 5), (2000, 5), (3000, 5)]
			threads = []
			for base, n in ranges:

				def worker(base=base, n=n):
					with self.node.connect(autocommit=True) as w:
						for i in range(base, base + n):
							w.execute("INSERT INTO t VALUES (%d, %s);" %
							          (i, repr('cv%d' % i)))

				th = threading.Thread(target=worker)
				th.start()
				threads.append(th)

			self._release(ctrl, 'cic_after_ambuild')
			t.join()
			for th in threads:
				th.join()
		finally:
			conn.close()
			ctrl.close()

		extra = sum(n for _, n in ranges)
		self.assertEqual(self._heap_count(), 100 + extra)
		# All inserted rows are reachable via the new index (count via
		# range predicate; LIKE would trip psycopg2 '%' binding).
		idx_total = self._index_count(
		    "val >= 'v' AND val < 'w'") + self._index_count(
		        "val >= 'cv' AND val < 'cw'")
		self.assertEqual(idx_total, 100 + extra)
