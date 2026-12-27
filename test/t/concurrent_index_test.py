#!/usr/bin/env python3
# coding: utf-8

import glob
import os
import time
import unittest

from .base_test import BaseTest, ThreadQueryExecutor


class ConcurrentIndexTest(BaseTest):
	"""
	Coverage for CREATE INDEX CONCURRENTLY on orioledb tables.

	Native btree CIC path:
	  - PG's DefineIndex(concurrent=true) drives the standard CIC
	    orchestration.
	  - orioledb_ambuild installs OIndex with
	    state=BUILDING_PHASE_2 and skips the actual build.  Other
	    backends see BUILDING via the in-progress snapshot the
	    OIndex sys-tree uses by default; their DML routes through
	    the spool.
	  - PG's phase-3 validate_index calls
	    orioledb_index_validate_scan, which runs the real build,
	    drains the spool under AccessExclusiveLock, checks the
	    unique keys the drain has inserted, and flips state to
	    VALID.

	Bridged indexes (any non-btree AM, or btree with
	WITH(orioledb_index=false), or btree on a table with
	index_bridging enabled) are stock-PG indexes keyed by
	bridge_ctid.  Non-unique CIC flows through PG's standard
	machinery.  UNIQUE CIC is downgraded to a plain build because
	OrioleDB does not yet provide the bridged phase-3 catch-up scan.
	"""

	def test_cic_basic(self):
		"""
		CIC on a small table without concurrent DML.  Should produce
		a queryable, complete index.
		"""
		node = self.node
		node.start()
		try:
			node.safe_psql("""
				CREATE EXTENSION orioledb;
				CREATE TABLE o_cic_basic (
					id int NOT NULL,
					val text NOT NULL,
					PRIMARY KEY (id)
				) USING orioledb;
				INSERT INTO o_cic_basic
				SELECT g, 'v' || g FROM generate_series(1, 1000) g;
			""")
			node.safe_psql("CREATE INDEX CONCURRENTLY o_cic_basic_val_idx "
			               "ON o_cic_basic (val);")
			cnt = node.execute("SET enable_seqscan = off; "
			                   "SELECT count(*) FROM o_cic_basic "
			                   "WHERE val = 'v500';")[0][0]
			self.assertEqual(cnt, 1)
			cnt = node.execute("SELECT count(*) FROM o_cic_basic;")[0][0]
			self.assertEqual(cnt, 1000)
		finally:
			try:
				node.stop()
			except Exception:
				pass

	def test_cic_no_leftover_spool_dir(self):
		"""
		Once a CIC build finishes normally, the cic_<...> spool
		directory made for it must be gone. Otherwise, running CIC
		over and over would keep leaving empty directories behind and
		slowly use up disk space.
		"""
		node = self.node
		node.start()
		try:
			node.safe_psql("""
				CREATE EXTENSION orioledb;
				CREATE TABLE o_cic_no_leftover (
					id int NOT NULL,
					val text NOT NULL,
					PRIMARY KEY (id)
				) USING orioledb;
				INSERT INTO o_cic_no_leftover
				SELECT g, 'v' || g FROM generate_series(1, 100) g;
			""")
			node.safe_psql(
			    "CREATE INDEX CONCURRENTLY o_cic_no_leftover_val_idx "
			    "ON o_cic_no_leftover (val);")

			data_dir = os.path.join(node.data_dir, "orioledb_data")
			leftover = glob.glob(os.path.join(data_dir, "cic_*"))
			self.assertEqual(
			    leftover, [], "CIC left a spool directory behind after "
			    "a successful build: %s" % leftover)
		finally:
			try:
				node.stop()
			except Exception:
				pass

	def test_cic_failed_build_drops_spool_dir(self):
		"""
		A failed build leaves an invalid index behind.  Its spool goes
		away with the build: nothing would ever replay what the writers
		put there.
		"""
		node = self.node
		node.start()
		try:
			node.safe_psql("""
				CREATE EXTENSION orioledb;
				CREATE TABLE o_cic_failed (
					id int NOT NULL,
					val text NOT NULL,
					PRIMARY KEY (id)
				) USING orioledb;
				INSERT INTO o_cic_failed VALUES (1, 'a'), (2, 'a');
			""")
			_, _, err = node.psql(
			    "CREATE UNIQUE INDEX CONCURRENTLY o_cic_failed_val_uidx "
			    "ON o_cic_failed (val);")
			self.assertIn(b"could not create unique index", err)

			data_dir = os.path.join(node.data_dir, "orioledb_data")
			self.assertEqual(glob.glob(os.path.join(data_dir, "cic_*")), [])

			node.safe_psql("""
				INSERT INTO o_cic_failed VALUES (3, 'b');
				UPDATE o_cic_failed SET val = 'c' WHERE id = 1;
				DELETE FROM o_cic_failed WHERE id = 2;
			""")
			self.assertEqual(glob.glob(os.path.join(data_dir, "cic_*")), [])
			self.assertEqual(
			    node.execute("SELECT * FROM o_cic_failed ORDER BY id"),
			    [(1, 'c'), (3, 'b')])
		finally:
			try:
				node.stop()
			except Exception:
				pass

	def test_cic_unique_native(self):
		"""
		UNIQUE CIC on a native orioledb btree: the build phase
		(tuplesort) catches snapshot-side duplicates, the drain
		errors on concurrent-side duplicates via
		o_btree_insert_unique semantics, and uniqueness is enforced
		after CIC completes.
		"""
		node = self.node
		node.start()
		try:
			node.safe_psql("""
				CREATE EXTENSION orioledb;
				CREATE TABLE o_cic_uniq (
					id int NOT NULL,
					val text NOT NULL,
					PRIMARY KEY (id)
				) USING orioledb;
				INSERT INTO o_cic_uniq
				SELECT g, 'v' || g FROM generate_series(1, 200) g;
			""")
			node.safe_psql(
			    "CREATE UNIQUE INDEX CONCURRENTLY o_cic_uniq_val_uidx "
			    "ON o_cic_uniq (val);")
			# Index is now VALID; uniqueness is enforced.
			with self.assertRaises(Exception):
				node.safe_psql("INSERT INTO o_cic_uniq VALUES (201, 'v1');")
			# A new non-duplicate insert works.
			node.safe_psql("INSERT INTO o_cic_uniq VALUES (201, 'v201');")
		finally:
			try:
				node.stop()
			except Exception:
				pass

	def test_cic_unique_nulls_not_distinct(self):
		"""
		NULLS NOT DISTINCT makes two NULL keys duplicates of each other,
		not a NULL key a duplicate of its neighbour in the index.
		"""
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE TABLE o_cic_nnd (
				id int NOT NULL PRIMARY KEY,
				a int,
				b int
			) USING orioledb;
			INSERT INTO o_cic_nnd
			SELECT g, g, g FROM generate_series(1, 100) g;
			INSERT INTO o_cic_nnd VALUES (101, NULL, NULL), (102, 5, NULL),
										 (103, NULL, 5);
		""")
		node.safe_psql("""
			CREATE UNIQUE INDEX CONCURRENTLY o_cic_nnd_idx
				ON o_cic_nnd (a, b) NULLS NOT DISTINCT;
		""")
		self.assertEqual(
		    node.execute("""
				SELECT indisvalid FROM pg_index
				WHERE indexrelid = 'o_cic_nnd_idx'::regclass
			""")[0][0], True)
		with self.assertRaises(Exception) as e:
			node.safe_psql("INSERT INTO o_cic_nnd VALUES (104, 5, NULL)")
		self.assertIn('duplicate key value', str(e.exception))

		node.safe_psql("""
			DROP INDEX o_cic_nnd_idx;
			INSERT INTO o_cic_nnd VALUES (104, 5, NULL);
		""")
		with self.assertRaises(Exception) as e:
			node.safe_psql("""
				CREATE UNIQUE INDEX CONCURRENTLY o_cic_nnd_idx
					ON o_cic_nnd (a, b) NULLS NOT DISTINCT;
			""")
		self.assertIn('could not create unique index', str(e.exception))
		node.safe_psql("DROP INDEX o_cic_nnd_idx")
		node.safe_psql("""
			CREATE UNIQUE INDEX CONCURRENTLY o_cic_nnd_idx
				ON o_cic_nnd (a, b);
		""")
		node.stop()

	def test_cic_unique_native_rejects_concurrent_dup(self):
		"""
		Two concurrent xacts that each insert a different PK with the
		same secondary-key value land as two separate spool entries
		with different leaf keys (val, pk1) and (val, pk2), so drain
		inserts both without conflict.  The post-drain unique walk
		then sees adjacent leaf tuples that share unique-fields and
		aborts CIC.

		Notably it does NOT abort when a single xact's spool
		intermediately holds duplicates that the xact itself resolves
		(deferred-style INSERT/INSERT/DELETE), because the walk only
		inspects the final settled image.
		"""
		import threading

		node = self.node
		node.start()
		try:
			node.safe_psql("""
				CREATE EXTENSION orioledb;
				CREATE TABLE o_cic_uniq_conc (
					id int NOT NULL,
					val text NOT NULL,
					PRIMARY KEY (id)
				) USING orioledb;
			""")

			ready = threading.Event()
			done = threading.Event()

			def writer():
				with node.connect() as c:
					ready.wait()
					try:
						c.begin()
						c.execute("INSERT INTO o_cic_uniq_conc VALUES "
						          "(2, 'dup');")
						c.commit()
					finally:
						done.set()

			node.safe_psql("INSERT INTO o_cic_uniq_conc VALUES (1, 'dup');")
			t = threading.Thread(target=writer)
			t.start()
			try:
				ready.set()
				done.wait()
				_, _, err = node.psql(
				    "CREATE UNIQUE INDEX CONCURRENTLY o_cic_uniq_conc_val_uidx "
				    "ON o_cic_uniq_conc (val);")
				self.assertIn(b"could not create unique index", err)
			finally:
				t.join()
		finally:
			try:
				node.stop()
			except Exception:
				pass

	def test_cic_unique_native_rejects_existing_dup(self):
		"""
		UNIQUE CIC must fail if the snapshot data already has
		duplicates — tuplesort detects them and the build errors
		out.  The OIndex is left in BUILDING; user should DROP it.
		"""
		node = self.node
		node.start()
		try:
			node.safe_psql("""
				CREATE EXTENSION orioledb;
				CREATE TABLE o_cic_uniq_dup (
					id int NOT NULL,
					val text NOT NULL,
					PRIMARY KEY (id)
				) USING orioledb;
				INSERT INTO o_cic_uniq_dup VALUES
				  (1, 'a'), (2, 'a');
			""")
			_, _, err = node.psql(
			    "CREATE UNIQUE INDEX CONCURRENTLY o_cic_uniq_dup_val_uidx "
			    "ON o_cic_uniq_dup (val);")
			self.assertIn(b"could not create unique index", err)
		finally:
			try:
				node.stop()
			except Exception:
				pass

	def test_cic_bridged_gin(self):
		"""
		CIC on a bridged GIN index (built via PG's CIC machinery
		through orioledb's bridge) should just work — no native
		BUILDING state, no spool, no rejection.  The orioledb
		AM-resolution hook turns the index into a bridged one
		because the AM is non-btree.
		"""
		node = self.node
		node.start()
		try:
			node.safe_psql("""
				CREATE EXTENSION orioledb;
				CREATE TABLE o_cic_gin (
					id int NOT NULL,
					tags text[] NOT NULL,
					PRIMARY KEY (id)
				) USING orioledb;
				INSERT INTO o_cic_gin
				SELECT g, ARRAY['t'||g, 't'||(g % 7)]
				FROM generate_series(1, 500) g;
			""")
			node.safe_psql("CREATE INDEX CONCURRENTLY o_cic_gin_tags_idx "
			               "ON o_cic_gin USING gin (tags);")
			with node.connect() as c:
				c.execute("SET enable_seqscan = off")
				hits = c.execute("SELECT count(*) FROM o_cic_gin "
				                 "WHERE tags @> ARRAY['t3'];")[0][0]
			# Rows whose g%7 == 3 (i.e. g in {3,10,17,...,500}) plus
			# the single row with tag 't3' (g=3, already in the @> ['t3'] set).
			self.assertEqual(hits, sum(1 for g in range(1, 501) if g % 7 == 3))
		finally:
			try:
				node.stop()
			except Exception:
				pass

	def test_cic_bridged_unique_btree(self):
		"""
		UNIQUE CIC on a bridged orioledb table is downgraded to a
		plain build, which still enforces uniqueness.
		"""
		node = self.node
		node.start()
		try:
			node.safe_psql("""
				CREATE EXTENSION orioledb;
				CREATE TABLE o_cic_b_uniq (
					id int NOT NULL,
					val text NOT NULL,
					PRIMARY KEY (id)
				) USING orioledb WITH (index_bridging = true);
				INSERT INTO o_cic_b_uniq
				SELECT g, 'v' || g FROM generate_series(1, 200) g;
			""")
			_, _, err = node.psql(
			    "CREATE UNIQUE INDEX CONCURRENTLY o_cic_b_uniq_val_uidx "
			    "ON o_cic_b_uniq (val);")
			self.assertIn(b"using a plain CREATE UNIQUE INDEX instead", err)
			# Uniqueness enforced post-build.
			with self.assertRaises(Exception):
				node.safe_psql("INSERT INTO o_cic_b_uniq VALUES (201, 'v1');")
		finally:
			try:
				node.stop()
			except Exception:
				pass

	def test_cic_bridged_unique_concurrent_insert(self):
		"""
		A row committed after the bridged UNIQUE build takes its snapshot
		must not be omitted from the finished index.  Pause expression
		evaluation during the build so the writer lands in that window.
		"""
		node = self.node
		node.start()
		ctrl = None
		cic_conn = None
		writer_conn = None
		cic = None
		writer = None
		try:
			node.safe_psql("""
				CREATE EXTENSION orioledb;
				CREATE FUNCTION o_cic_pause(value text) RETURNS text
				LANGUAGE plpgsql IMMUTABLE AS $$
				BEGIN
					IF value = 'v1' THEN
						PERFORM pg_advisory_xact_lock(292);
					END IF;
					RETURN value;
				END;
				$$;
				CREATE TABLE o_cic_b_race (
					id int NOT NULL PRIMARY KEY,
					val text NOT NULL
				) USING orioledb;
				INSERT INTO o_cic_b_race
				SELECT g, 'v' || g FROM generate_series(1, 200) g;
			""")

			ctrl = node.connect()
			ctrl.begin()
			ctrl.execute("SELECT pg_advisory_xact_lock(292)")

			cic_conn = node.connect(autocommit=True)
			cic_pid = cic_conn.execute("SELECT pg_backend_pid()")[0][0]
			cic = ThreadQueryExecutor(
			    cic_conn,
			    "CREATE UNIQUE INDEX CONCURRENTLY o_cic_b_race_val_uidx "
			    "ON o_cic_b_race (o_cic_pause(val)) "
			    "WITH (orioledb_index = off);")
			cic.start()

			deadline = time.time() + 10
			while time.time() < deadline:
				waiting = node.execute(
				    "SELECT wait_event = 'advisory' FROM pg_stat_activity "
				    "WHERE pid = %d" % cic_pid)
				if waiting and waiting[0][0]:
					break
				time.sleep(0.1)
			else:
				self.fail("bridged index build did not reach advisory lock")

			writer_conn = node.connect(autocommit=True)
			writer_pid = writer_conn.execute("SELECT pg_backend_pid()")[0][0]
			writer = ThreadQueryExecutor(
			    writer_conn, "INSERT INTO o_cic_b_race "
			    "SELECT g, 'late' || g FROM generate_series(201, 210) g;")
			writer.start()

			# CIC permits the insert immediately; the safe plain build blocks it
			# on its table lock.  Wait for either outcome before resuming build.
			deadline = time.time() + 10
			while time.time() < deadline:
				settled = node.execute(
				    "SELECT EXISTS (SELECT 1 FROM o_cic_b_race "
				    "WHERE id = 210) OR EXISTS (SELECT 1 "
				    "FROM pg_stat_activity WHERE pid = %d "
				    "AND wait_event_type = 'Lock')" % writer_pid)[0][0]
				if settled:
					break
				time.sleep(0.1)
			else:
				self.fail("concurrent insert neither committed nor blocked")

			ctrl.commit()
			cic.join()
			writer.join()

			expected = [(i, ) for i in range(201, 211)]
			heap_rows = node.execute(
			    "SELECT id FROM o_cic_b_race "
			    "WHERE id BETWEEN 201 AND 210 ORDER BY id")
			self.assertEqual(heap_rows, expected)
			with node.connect() as c:
				c.execute("SET enable_seqscan = off")
				index_rows = c.execute(
				    "SELECT id FROM o_cic_b_race "
				    "WHERE o_cic_pause(val) >= 'late' "
				    "AND o_cic_pause(val) < 'latf' ORDER BY id")
			self.assertEqual(index_rows, expected)
			with self.assertRaises(Exception):
				node.safe_psql(
				    "INSERT INTO o_cic_b_race VALUES (211, 'late201');")
		finally:
			if ctrl is not None:
				try:
					ctrl.rollback()
				except Exception:
					pass
			for thread in (cic, writer):
				if thread is not None:
					try:
						thread.join(10)
					except Exception:
						pass
			for conn in (cic_conn, writer_conn, ctrl):
				if conn is not None:
					conn.close()
			try:
				node.stop()
			except Exception:
				pass

	def test_cic_concurrent_writes(self):
		"""
		Writers during the build snapshot should be captured to the
		spool and applied at validate-scan drain.  Acceptance: every
		row visible via PK equals one row visible via the new index.
		"""
		node = self.node
		node.start()
		try:
			node.safe_psql("""
				CREATE EXTENSION orioledb;
				CREATE TABLE o_cic_conc (id int NOT NULL,
					val text NOT NULL, PRIMARY KEY (id)) USING orioledb;
				INSERT INTO o_cic_conc
				SELECT g, 'v' || g FROM generate_series(1, 5000) g;
			""")

			# Implicit autocommit on testgres connections is False, so
			# wrap the INSERT in BEGIN/COMMIT to make the writes
			# visible after the thread exits.
			writer_conn = node.connect()
			writer = ThreadQueryExecutor(
			    writer_conn, "BEGIN;"
			    "INSERT INTO o_cic_conc "
			    "SELECT g, 'v' || g FROM generate_series(5001, 10000) g;"
			    "COMMIT;")
			writer.start()

			node.safe_psql("CREATE INDEX CONCURRENTLY o_cic_conc_val_idx "
			               "ON o_cic_conc (val);")
			writer.join()
			writer_conn.close()

			pk_cnt = node.execute("SELECT count(*) FROM o_cic_conc;")[0][0]
			with node.connect() as c:
				c.execute("SET enable_seqscan = off")
				# Use a range predicate (avoids psycopg2's '%' format-arg
				# parsing, which trips on 'v%').
				idx_cnt = c.execute("SELECT count(*) FROM o_cic_conc "
				                    "WHERE val >= 'v' AND val < 'w';")[0][0]
			self.assertEqual(pk_cnt, idx_cnt)
			self.assertEqual(pk_cnt, 10000)
		finally:
			try:
				node.stop()
			except Exception:
				pass

	def test_cic_writer_spans_all_phases(self):
		"""
		Stress test for the would-be micro-window between PG's phase-1
		commit and our ambuild's OIndex insert.  A writer connection is
		BEGIN'd before CIC starts and continues inserting throughout
		CIC's life.  Expectation: every row visible via PK is also
		visible via the new index, even if the writer commits at any
		point during phases 1/2/3.
		"""
		import threading

		node = self.node
		node.start()
		try:
			node.safe_psql("""
				CREATE EXTENSION orioledb;
				CREATE TABLE o_cic_span (
					id int NOT NULL,
					val text NOT NULL,
					PRIMARY KEY (id)
				) USING orioledb;
				INSERT INTO o_cic_span
				SELECT g, 'v' || g FROM generate_series(1, 1000) g;
			""")

			# Writer in a separate thread that streams INSERTs in tiny
			# transactions for 3 seconds.  Some commits will land in
			# pre-CIC, some in phase 1, some in phase 2 (ambuild), some
			# in phase 3 (validate_scan build+drain), some after VALID.
			stop = threading.Event()
			inserted = [1000]  # next id

			def writer():
				with node.connect() as c:
					while not stop.is_set():
						i = inserted[0]
						inserted[0] = i + 1
						c.begin()
						c.execute("INSERT INTO o_cic_span(id, val) "
						          "VALUES (" + str(i + 1) + ", 'v" +
						          str(i + 1) + "')")
						c.commit()

			t = threading.Thread(target=writer)
			t.start()
			try:
				# Let some writes accumulate then run CIC.
				time.sleep(0.5)
				node.safe_psql("CREATE INDEX CONCURRENTLY o_cic_span_val_idx "
				               "ON o_cic_span (val);")
				time.sleep(0.5)
			finally:
				stop.set()
				t.join()

			pk_cnt = node.execute("SELECT count(*) FROM o_cic_span;")[0][0]
			with node.connect() as c:
				c.execute("SET enable_seqscan = off")
				idx_cnt = c.execute("SELECT count(*) FROM o_cic_span "
				                    "WHERE val >= 'v' AND val < 'w';")[0][0]
			self.assertEqual(
			    pk_cnt, idx_cnt,
			    f"pk={pk_cnt} idx={idx_cnt}: rows missing from "
			    f"index built concurrently with writer")
		finally:
			try:
				node.stop()
			except Exception:
				pass

	def test_cic_crash_orphan_cleanup(self):
		"""
		A stale cic_<...>/spool_<...>.bin left in orioledb_data from a
		crashed CIC must be removed by the WAL recovery cleanup hook on
		next startup.  Simulated here by planting the dir while the node
		is stopped, then starting it.
		"""
		node = self.node
		node.start()
		try:
			node.safe_psql("""
				CREATE EXTENSION orioledb;
				CREATE TABLE o_cic_orphan (
					id int NOT NULL,
					val text NOT NULL,
					PRIMARY KEY (id)
				) USING orioledb;
				INSERT INTO o_cic_orphan
				SELECT g, 'v' || g FROM generate_series(1, 10) g;
				CHECKPOINT;
			""")
		finally:
			# SIGKILL: ensures actual WAL replay is needed on next start so
			# the rmgr cleanup callback (orphan dropper) fires.
			node.stop(['-m', 'immediate'])

		data_dir = os.path.join(node.data_dir, "orioledb_data")
		orphan_dir = os.path.join(data_dir, "cic_99999_99999_99999")
		os.makedirs(orphan_dir, exist_ok=True)
		spool_path = os.path.join(orphan_dir, "spool_0.bin")
		with open(spool_path, "wb") as f:
			f.write(b"\x00" * 64)
		self.assertTrue(os.path.isdir(orphan_dir))

		node.start()
		try:
			node.execute("SELECT 1")
			self.assertFalse(os.path.exists(orphan_dir),
			                 "orphan CIC spool dir not cleaned up at startup")
		finally:
			try:
				node.stop()
			except Exception:
				pass

	def test_cic_streaming_replica(self):
		"""
		CIC on master must produce a queryable index on a streaming
		standby, which builds its own copy of the index when it replays
		the start of the build.
		"""
		master = self.node
		master.start()
		try:
			with self.getReplica().start() as replica:
				master.safe_psql("""
					CREATE EXTENSION orioledb;
					CREATE TABLE o_cic_repl (
						id int NOT NULL,
						val text NOT NULL,
						PRIMARY KEY (id)
					) USING orioledb;
					INSERT INTO o_cic_repl
					SELECT g, 'v' || g FROM generate_series(1, 2000) g;
				""")
				self.catchup_orioledb(replica)

				master.safe_psql(
				    "CREATE INDEX CONCURRENTLY o_cic_repl_val_idx "
				    "ON o_cic_repl (val);")

				self.catchup_orioledb(replica)

				with replica.connect() as c:
					c.execute("SET enable_seqscan = off")
					cnt = c.execute("SELECT count(*) FROM o_cic_repl "
					                "WHERE val >= 'v' AND val < 'w';")[0][0]
				self.assertEqual(cnt, 2000)

				with replica.connect() as c:
					c.execute("SET enable_seqscan = off")
					one = c.execute("SELECT id FROM o_cic_repl "
					                "WHERE val = 'v1234';")[0][0]
				self.assertEqual(one, 1234)
		finally:
			try:
				master.stop()
			except Exception:
				pass

	def _wait_cic_parked(self, node, pid, event):
		while not node.execute(
		    "SELECT EXISTS(SELECT 1 FROM pg_stopevents() "
		    f"WHERE stopevent = '{event}' AND waiter_pids @> ARRAY[{pid}]);"
		)[0][0]:
			time.sleep(0.1)

	def _assert_index_matches_table(self, node, index, table, columns):
		"""
		The index must hold exactly the table's values.  An index-only
		scan reads them without fetching the rows, which would hide
		stale entries.
		"""
		query = f"SELECT {columns} FROM {table} ORDER BY {columns}"
		with node.connect() as c:
			c.execute("SET enable_indexscan = off")
			c.execute("SET enable_indexonlyscan = off")
			c.execute("SET enable_bitmapscan = off")
			rows = c.execute(query)
		with node.connect() as c:
			c.execute("SET enable_seqscan = off")
			c.execute("SET enable_bitmapscan = off")
			plan = str(c.execute("EXPLAIN (COSTS off) " + query))
			self.assertIn(f"index only scan of: {index}", plan)
			self.assertEqual(c.execute(query), rows)

	def _check_replica_writes(self,
	                          during_build,
	                          after_build,
	                          single_process=False):
		master = self.node
		master.append_conf('orioledb.enable_stopevents = true\n')
		master.start()
		try:
			replica = self.getReplica()
			if single_process:
				# More recovery workers than max_worker_processes has slots
				# for: recovery falls back to single-process mode.
				replica.append_conf("orioledb.recovery_pool_size = 12\n")
			with replica.start():
				master.safe_psql("""
					CREATE EXTENSION orioledb;
					CREATE TABLE o_cic_repl (
						id int NOT NULL,
						val text NOT NULL,
						pad int NOT NULL,
						PRIMARY KEY (id)
					) USING orioledb;
					INSERT INTO o_cic_repl
					SELECT g, 'v' || g, 0 FROM generate_series(1, 2000) g;
				""")

				ctrl = master.connect(autocommit=True)
				conn = master.connect(autocommit=True)
				pid = conn.execute("SELECT pg_backend_pid();")[0][0]
				thread = ThreadQueryExecutor(
				    conn, "CREATE INDEX CONCURRENTLY o_cic_repl_val_idx "
				    "ON o_cic_repl (val);")
				# Before the scan of the build, and after it.
				events = ['cic_before_build', 'cic_before_drain']
				for event in events:
					ctrl.execute(f"SELECT pg_stopevent_set('{event}', 'true')")
				thread.start()
				for n, event in enumerate(events):
					self._wait_cic_parked(master, pid, event)
					if during_build:
						ctrl.execute(f"""
							INSERT INTO o_cic_repl
							SELECT g, 'w' || g, 0
							FROM generate_series({3001 + n * 100},
												 {3100 + n * 100}) g;
							UPDATE o_cic_repl SET val = 'u' || id
							WHERE mod(id, 10) = {n};
							DELETE FROM o_cic_repl WHERE mod(id, 10) = {n + 2};
						""")
						with master.connect() as w:
							w.execute("UPDATE o_cic_repl SET val = 'r' || id "
							          f"WHERE mod(id, 10) = {n + 4}")
							w.rollback()
					else:
						# Every recovery worker gets rows of the table, none
						# of them changes the index.
						ctrl.execute("UPDATE o_cic_repl SET pad = pad + 1")
					ctrl.execute(f"SELECT pg_stopevent_reset('{event}')")
				thread.join()
				conn.close()

				if after_build:
					ctrl.execute("""
						UPDATE o_cic_repl SET val = 'a' || id
						WHERE mod(id, 2) = 0;
						DELETE FROM o_cic_repl WHERE mod(id, 7) = 0;
						INSERT INTO o_cic_repl
						SELECT g, 'b' || g, 0
						FROM generate_series(4001, 4100) g;
					""")
				ctrl.close()

				self._assert_index_matches_table(master, 'o_cic_repl_val_idx',
				                                 'o_cic_repl', 'val, id')
				self.catchup_orioledb(replica)
				count_sql = "SELECT count(*) FROM o_cic_repl;"
				self.assertEqual(replica.execute(count_sql),
				                 master.execute(count_sql))
				self._assert_index_matches_table(replica, 'o_cic_repl_val_idx',
				                                 'o_cic_repl', 'val, id')
				if single_process:
					with open(replica.pg_log_file) as f:
						self.assertIn("unable to start recovery workers",
						              f.read())
		finally:
			try:
				master.stop()
			except Exception:
				pass

	def test_cic_streaming_replica_writes_during_build(self):
		"""
		The replica builds the index when the build starts on the master.
		What the writers change after that, it gets from the WAL records
		of the drain.
		"""
		self._check_replica_writes(during_build=True, after_build=False)

	def test_cic_streaming_replica_writes_after_build(self):
		"""
		Once the index is valid, the replica maintains it with the changes
		of the table.  That includes the recovery workers which applied
		changes of this table while the index was being built.
		"""
		self._check_replica_writes(during_build=False, after_build=True)

	def test_cic_streaming_replica_writes_single_process(self):
		"""
		The same with a replica whose startup process replays everything
		itself.
		"""
		self._check_replica_writes(during_build=True,
		                           after_build=True,
		                           single_process=True)

	def _check_replica_row_gone_before_snapshot(self, val, unique=''):
		"""
		The table has a row the index cannot take, which is deleted after
		the start of the build and before the master takes the snapshot to
		build from.  The replica builds from the table as of the start.
		"""
		master = self.node
		master.append_conf('orioledb.enable_stopevents = true\n')
		master.start()
		try:
			with self.getReplica().start() as replica:
				master.safe_psql(f"""
					CREATE EXTENSION orioledb;
					CREATE TABLE o_cic_repl (
						id int NOT NULL,
						val text NOT NULL,
						PRIMARY KEY (id)
					) USING orioledb;
					INSERT INTO o_cic_repl
					SELECT g, 'v' || g FROM generate_series(1, 2000) g;
					INSERT INTO o_cic_repl SELECT 3000, {val};
				""")

				ctrl = master.connect(autocommit=True)
				conn = master.connect(autocommit=True)
				pid = conn.execute("SELECT pg_backend_pid();")[0][0]
				thread = ThreadQueryExecutor(
				    conn, f"CREATE {unique} INDEX CONCURRENTLY "
				    "o_cic_repl_val_idx ON o_cic_repl (val);")
				# The build holds its lock on the table here, and waits
				# for the DELETE before it takes the snapshot.
				event = 'cic_after_ambuild'
				ctrl.execute(f"SELECT pg_stopevent_set('{event}', 'true')")
				thread.start()
				self._wait_cic_parked(master, pid, event)
				writer = master.connect(autocommit=True)
				wpid = writer.execute("SELECT pg_backend_pid();")[0][0]
				wthread = ThreadQueryExecutor(
				    writer, "DELETE FROM o_cic_repl WHERE id = 3000;")
				wthread.start()
				while master.execute(
				    "SELECT wait_event_type FROM pg_stat_activity "
				    f"WHERE pid = {wpid}")[0][0] != 'Lock':
					time.sleep(0.1)
				ctrl.execute(f"SELECT pg_stopevent_reset('{event}')")
				wthread.join()
				thread.join()
				writer.close()
				conn.close()
				ctrl.close()

				self._assert_index_matches_table(master, 'o_cic_repl_val_idx',
				                                 'o_cic_repl', 'val, id')
				self.catchup_orioledb(replica)
				self._assert_index_matches_table(replica, 'o_cic_repl_val_idx',
				                                 'o_cic_repl', 'val, id')
		finally:
			try:
				master.stop()
			except Exception:
				pass

	def test_cic_streaming_replica_duplicate_gone_before_snapshot(self):
		"""
		The replica must not fail on a duplicate the master's build does
		not see.
		"""
		self._check_replica_row_gone_before_snapshot("'v1'", unique='UNIQUE')

	def test_cic_streaming_replica_oversized_gone_before_snapshot(self):
		"""
		The same with a value too long for the index.
		"""
		self._check_replica_row_gone_before_snapshot(
		    "(SELECT string_agg(md5(g::text), '') "
		    "FROM generate_series(1, 100) g)")

	def test_cic_streaming_replica_participant_fails(self):
		"""
		Same failing expression as above, but with the ordering forced so a
		*participant* of the replica's parallel build evaluates the bad row,
		not the leader.  The participant swallows the error to survive a
		leader that already tore the segment down, so it must still report the
		failure -- otherwise the leader waits for a report that never comes,
		the startup process waits behind the leader, and replay stops for
		good.
		"""
		master = self.node
		master.append_conf('orioledb.enable_stopevents = true\n')
		master.start()
		try:
			with self.getReplica().start() as replica:
				master.safe_psql("""
					CREATE EXTENSION orioledb;
					CREATE TABLE o_cic_part (a int, b int) USING orioledb;
					INSERT INTO o_cic_part VALUES (1, 0);
				""")
				self.catchup_orioledb(replica)

				# Hold the replica's build leader out of its own scan, so the
				# single failing row falls to a participant.
				replica.safe_psql(
				    "SELECT pg_stopevent_set('index_build_leader_participate', 'true')"
				)

				_, _, err = master.psql(
				    "CREATE INDEX CONCURRENTLY o_cic_part_idx "
				    "ON o_cic_part ((a/b));")
				self.assertIn(b"division by zero", err)

				# Wait until the leader is actually parked, then let it go.
				while replica.execute(
				    "SELECT count(*) FROM pg_stopevents() "
				    "WHERE stopevent = 'index_build_leader_participate' "
				    "AND waiter_pids <> '{}'")[0][0] == 0:
					time.sleep(0.1)
				replica.safe_psql(
				    "SELECT pg_stopevent_reset('index_build_leader_participate')"
				)

				# Replay must go on.
				master.safe_psql("INSERT INTO o_cic_part VALUES (5, 1);")
				self.catchup_orioledb(replica)
				self.assertEqual(
				    replica.execute("SELECT count(*) FROM o_cic_part;")[0][0],
				    2)
		finally:
			try:
				master.stop()
			except Exception:
				pass

	def test_cic_streaming_replica_failing_expr_undo_retain(self):
		"""
		Same failing expression as test_cic_streaming_replica_failing_expr.
		The recovery worker whose build fails must not keep the replica's
		undo retain location from advancing.
		"""
		master = self.node
		master.start()
		try:
			with self.getReplica().start() as replica:
				master.safe_psql("""
					CREATE EXTENSION orioledb;
					CREATE TABLE o_cic_bad (a int, b int) USING orioledb;
					INSERT INTO o_cic_bad VALUES (1, 0);
					CREATE TABLE o_cic_churn (id int PRIMARY KEY, v int)
						USING orioledb;
					INSERT INTO o_cic_churn
						SELECT i, 0 FROM generate_series(1, 2000) i;
				""")
				self.catchup_orioledb(replica)

				_, _, err = master.psql(
				    "CREATE INDEX CONCURRENTLY o_cic_bad_idx "
				    "ON o_cic_bad ((a/b));")
				self.assertIn(b"division by zero", err)
				master.safe_psql("INSERT INTO o_cic_bad VALUES (5, 1);")
				self.catchup_orioledb(replica)
				with open(replica.pg_log_file) as f:
					log = f.read()
				self.assertNotIn("unable to start recovery workers", log)
				self.assertIn("CIC replay: build of BUILDING secondary", log)

				undo_sql = ("SELECT lastUsedLocation, minProcRetainLocation "
				            "FROM orioledb_get_undo_meta() "
				            "WHERE undo_type = 'row';")
				used_before = replica.execute(undo_sql)[0][0]
				for _ in range(20):
					master.safe_psql("UPDATE o_cic_churn SET v = v + 1;")
				self.catchup_orioledb(replica)
				retain_after = replica.execute(undo_sql)[0][1]
				self.assertGreater(retain_after, used_before)
		finally:
			try:
				master.stop()
			except Exception:
				pass

	def test_cic_streaming_replica_leader_fails_participants_retain(self):
		"""
		The replica's build leader fails on the bad row while the other
		participants have yet to scan.  The leader stops retaining undo
		without waiting for them, so they must retain it themselves: they
		read leaves at the leader's image CSN of the internal page.
		"""
		master = self.node
		master.append_conf('orioledb.enable_stopevents = true\n')
		master.start()
		try:
			with self.getReplica().start() as replica:
				master.safe_psql("""
					CREATE EXTENSION orioledb;
					CREATE TABLE o_cic_lead (id int PRIMARY KEY, a int, b int,
											 pad text) USING orioledb;
					INSERT INTO o_cic_lead VALUES (1, 1, 0, '');
					INSERT INTO o_cic_lead
						SELECT i, i, 1, repeat('x', 100)
						FROM generate_series(2, 20000) i;
				""")
				self.catchup_orioledb(replica)

				replica.safe_psql(
				    "SELECT pg_stopevent_set('seq_scan_parallel_join', 'true')"
				)
				replica.safe_psql(
				    "SELECT pg_stopevent_set('index_build_leader_participate', "
				    "'true')")

				_, _, err = master.psql(
				    "CREATE INDEX CONCURRENTLY o_cic_lead_idx "
				    "ON o_cic_lead ((a/b));")
				self.assertIn(b"division by zero", err)

				nparticipants = int(
				    replica.execute("SHOW orioledb.recovery_idx_pool_size")[0]
				    [0]) - 1
				self.assertGreater(nparticipants, 0)

				def waiters(event):
					return replica.execute(
					    "SELECT waiter_pids FROM pg_stopevents() "
					    f"WHERE stopevent = '{event}'")[0][0]

				deadline = time.time() + 60
				while (len(waiters('index_build_leader_participate')) == 0 or
				       len(waiters('seq_scan_parallel_join')) < nparticipants):
					self.assertLess(time.time(), deadline)
					time.sleep(0.1)
				leader_pid = waiters('index_build_leader_participate')[0]

				# Let only the leader into the scan: it loads the internal
				# page, takes the first leaf and fails on its bad row.
				replica.safe_psql(
				    "SELECT pg_stopevent_set('seq_scan_parallel_join', "
				    f"'$pid != {leader_pid}')")
				replica.safe_psql(
				    "SELECT pg_stopevent_reset('index_build_leader_participate')"
				)
				while True:
					with open(replica.pg_log_file) as f:
						if "CIC replay: build of BUILDING secondary" in f.read(
						):
							break
					self.assertLess(time.time(), deadline)
					time.sleep(0.1)

				undo_sql = ("SELECT lastUsedLocation, minProcRetainLocation "
				            "FROM orioledb_get_undo_meta() "
				            "WHERE undo_type = 'row';")
				used_before = replica.execute(undo_sql)[0][0]
				for _ in range(5):
					master.safe_psql(
					    "UPDATE o_cic_lead SET a = a + 1 WHERE id > 1;")
				self.catchup_orioledb(replica)
				self.assertLessEqual(
				    replica.execute(undo_sql)[0][1], used_before)

				replica.safe_psql(
				    "SELECT pg_stopevent_reset('seq_scan_parallel_join')")

				# The participants finish and release the undo.
				used_before = replica.execute(undo_sql)[0][0]
				deadline = time.time() + 60
				while True:
					master.safe_psql(
					    "UPDATE o_cic_lead SET a = a + 1 WHERE id > 1;")
					self.catchup_orioledb(replica)
					if replica.execute(undo_sql)[0][1] > used_before:
						break
					self.assertLess(time.time(), deadline)
				self.assertEqual(
				    replica.execute("SELECT count(*) FROM o_cic_lead;")[0][0],
				    20000)
		finally:
			try:
				master.stop()
			except Exception:
				pass

	def test_cic_streaming_replica_failing_expr(self):
		"""
		CIC on the primary may fail at validate-scan when the index
		expression raises on some row (e.g. `a/b` with b=0).  On
		the primary the index is left in OINDEX_STATE_BUILDING_PHASE_2
		and PG marks pg_index.indisvalid=false.  The replica must
		mirror that state without aborting recovery.
		"""
		master = self.node
		master.start()
		try:
			with self.getReplica().start() as replica:
				master.safe_psql("""
					CREATE EXTENSION orioledb;
					CREATE TABLE o_cic_bad (a int, b int) USING orioledb;
					INSERT INTO o_cic_bad VALUES (1, 0);
				""")
				self.catchup_orioledb(replica)

				# CIC fails on master; ignore the expected ERROR.
				_, _, err = master.psql(
				    "CREATE INDEX CONCURRENTLY o_cic_bad_idx "
				    "ON o_cic_bad ((a/b));")
				self.assertIn(b"division by zero", err)

				# After more DML, the replica must still catch up
				# (i.e. recovery did not stall on the failed build).
				master.safe_psql("INSERT INTO o_cic_bad VALUES (5, 1);")
				self.catchup_orioledb(replica)

				cnt = replica.execute("SELECT count(*) FROM o_cic_bad;")[0][0]
				self.assertEqual(cnt, 2)
		finally:
			try:
				master.stop()
			except Exception:
				pass

	def test_cic_streaming_replica_failing_expr_single_process(self):
		"""
		Same failing expression, but the replica replays in single-process
		mode, so the startup process builds the BUILDING index itself.  It
		must log the failed build and keep replaying.
		"""
		master = self.node
		master.start()
		try:
			replica = self.getReplica()
			# More recovery workers than max_worker_processes has slots for:
			# recovery falls back to single-process mode.
			replica.append_conf("orioledb.recovery_pool_size = 12\n")
			with replica.start():
				master.safe_psql("""
					CREATE EXTENSION orioledb;
					CREATE TABLE o_cic_bad (a int, b int) USING orioledb;
					INSERT INTO o_cic_bad VALUES (1, 0);
				""")
				self.catchup_orioledb(replica)

				_, _, err = master.psql(
				    "CREATE INDEX CONCURRENTLY o_cic_bad_idx "
				    "ON o_cic_bad ((a/b));")
				self.assertIn(b"division by zero", err)

				master.safe_psql("INSERT INTO o_cic_bad VALUES (5, 1);")
				self.catchup_orioledb(replica)

				cnt = replica.execute("SELECT count(*) FROM o_cic_bad;")[0][0]
				self.assertEqual(cnt, 2)
				with open(replica.pg_log_file) as f:
					log = f.read()
				self.assertIn("unable to start recovery workers", log)
				self.assertIn("CIC replay: build of BUILDING secondary", log)

				master.safe_psql("""
					CREATE TABLE o_cic_churn (id int PRIMARY KEY, v int)
						USING orioledb;
					INSERT INTO o_cic_churn
						SELECT i, 0 FROM generate_series(1, 2000) i;
				""")
				self.catchup_orioledb(replica)
				retain_sql = ("SELECT minProcRetainLocation "
				              "FROM orioledb_get_undo_meta() "
				              "WHERE undo_type = 'row';")
				retain_before = replica.execute(retain_sql)[0][0]
				for _ in range(20):
					master.safe_psql("UPDATE o_cic_churn SET v = v + 1;")
				self.catchup_orioledb(replica)
				retain_after = replica.execute(retain_sql)[0][0]
				self.assertGreater(retain_after, retain_before)

				replica.stop()
				with open(replica.pg_log_file) as f:
					log = f.read()
				self.assertNotIn("terminated by signal", log)
		finally:
			try:
				master.stop()
			except Exception:
				pass
