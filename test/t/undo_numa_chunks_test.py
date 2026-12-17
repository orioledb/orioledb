#!/usr/bin/env python3
# coding: utf-8

import random
import threading
import time

from .base_test import BaseTest, wait_stopevent


class UndoNumaChunksTest(BaseTest):
	"""Row-level undo handed out in chunks per NUMA node.

	The tests pretend there are three nodes and make the chunks and the undo
	ring small, so that records of one row's versions and of one transaction
	come from different chunks of different nodes all the time.
	"""

	def setUp(self):
		super().setUp()
		self.node.append_conf(
		    'postgresql.conf', "orioledb.debug_undo_numa_nodes = 3\n"
		    "orioledb.undo_chunk_size = 16kB\n"
		    "orioledb.undo_buffers = 128\n")

	def test_idle_chunk_does_not_hold_checkpoint(self):
		# A checkpoint waits for the undo up to lastUsedLocation to be
		# written.  The current chunk of a node nobody writes to any more
		# must not keep it waiting.
		node = self.node
		node.start()
		node.safe_psql("CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		               "CREATE TABLE o_test (id int PRIMARY KEY, v int)"
		               " USING orioledb;\n"
		               "INSERT INTO o_test SELECT g, 0"
		               " FROM generate_series(1, 100) g;")
		for i in range(10):
			node.safe_psql(f"UPDATE o_test SET v = v + 1 WHERE id = {i + 1};")
		node.safe_psql("SET statement_timeout = '60s'; CHECKPOINT;")
		node.safe_psql("UPDATE o_test SET v = v + 1;")
		node.safe_psql("SET statement_timeout = '60s'; CHECKPOINT;")
		self.assertEqual(node.execute("SELECT sum(v) FROM o_test;")[0][0], 110)
		node.stop()

	def test_polling_does_not_waste_chunks(self):
		# orioledb_get_undo_meta() computes the minimum undo locations.  Doing
		# that between the records of an update must not close the chunk the
		# update writes to and throw away the rest of it.
		node = self.node
		node.start()
		node.safe_psql("CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		               "CREATE TABLE o_test (id int PRIMARY KEY, v int8)"
		               " USING orioledb;\n"
		               "INSERT INTO o_test SELECT g, 0"
		               " FROM generate_series(1, 2000) g;")
		stop = threading.Event()

		def poll():
			con = node.connect()
			while not stop.is_set():
				con.execute("SELECT count(*) FROM orioledb_get_undo_meta();")
			con.close()

		def undo_used():
			sql = ("SELECT lastUsedLocation FROM orioledb_get_undo_meta()"
			       " WHERE undo_type = 'row';")
			with node.connect() as con:
				con.begin()
				start = con.execute(sql)[0][0]
				con.execute("UPDATE o_test SET v = v + 1;")
				used = con.execute(sql)[0][0] - start
				con.rollback()
			return used

		quiet = undo_used()
		poller = threading.Thread(target=poll)
		poller.start()
		try:
			polled = undo_used()
		finally:
			stop.set()
			poller.join()
		self.assertLess(polled, 2 * quiet)
		node.stop()

	def test_hot_rows_across_nodes(self):
		node = self.node
		node.start()
		node.safe_psql("CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		               "CREATE TABLE o_hot (id int PRIMARY KEY, v int,"
		               " pad text) USING orioledb;\n"
		               "INSERT INTO o_hot SELECT g, 0, repeat('x', 100)"
		               " FROM generate_series(1, 10) g;")

		# A snapshot taken before all the updates must keep seeing the
		# rows as they were, through version chains whose records come
		# from many chunks.
		reader = node.connect()
		reader.execute("BEGIN ISOLATION LEVEL REPEATABLE READ;")
		self.assertEqual(reader.execute("SELECT sum(v) FROM o_hot;")[0][0], 0)

		nthreads = 8
		iterations = 300
		committed = [0] * nthreads
		errors = []

		def worker(n):
			rnd = random.Random(n)
			try:
				con = node.connect()
				for _ in range(iterations):
					# Rows in ascending order, so that no deadlocks come up.
					ids = sorted(rnd.sample(range(1, 11), rnd.randint(1, 4)))
					con.begin()
					for i in ids:
						con.execute(
						    f"UPDATE o_hot SET v = v + 1, pad = repeat('y', "
						    f"{rnd.randint(1, 200)}) WHERE id = {i};")
					if rnd.random() < 0.3:
						con.execute("SAVEPOINT s;")
						con.execute("UPDATE o_hot SET v = v + 1000 "
						            f"WHERE id = {ids[-1]};")
						con.execute("ROLLBACK TO SAVEPOINT s;")
					if rnd.random() < 0.2:
						con.rollback()
					else:
						con.commit()
						committed[n] += len(ids)
				con.close()
			except Exception as e:
				errors.append(e)

		threads = [
		    threading.Thread(target=worker, args=(n, ))
		    for n in range(nthreads)
		]
		for t in threads:
			t.start()
		for t in threads:
			t.join()
		self.assertEqual(errors, [])

		self.assertEqual(reader.execute("SELECT sum(v) FROM o_hot;")[0][0], 0)
		reader.commit()
		reader.close()

		expected = sum(committed)
		self.assertEqual(
		    node.execute("SELECT sum(v) FROM o_hot;")[0][0], expected)

		node.safe_psql("SET statement_timeout = '60s'; CHECKPOINT;")
		node.safe_psql("UPDATE o_hot SET v = v + 1;")
		node.stop(['-m', 'immediate'])
		node.start()
		self.assertEqual(
		    node.execute("SELECT sum(v) FROM o_hot;")[0][0], expected + 10)
		node.stop()

	def test_retain_during_chunk_switch(self):
		# During undo_chunk_switch(), lastUsedLocation is bumped before the
		# new chunk is visible.  If update_min_undo_locations() scans in
		# that window, minRetainLocation jumps to lastUsedLocation because
		# nothing bounds it.  The fix caps it by minReservedLocation.
		#
		# The stopevent undo_chunk_switch_after_bump parks a backend inside
		# the switch, after the bump but before the chunk setup.  A second
		# connection then triggers update_min_undo_locations() via
		# orioledb_get_undo_meta() and checks the invariant:
		# minProcRetainLocation must not exceed minProcReservedLocation.
		#
		# The worker uses single-UPDATE autocommit transactions so that the
		# chunk switch always happens on the first row-level allocation,
		# when transactionUndoRetainLocation is genuinely Invalid and there
		# is no old undo that clearing it would leave unprotected.
		node = self.node
		node.append_conf(
		    'postgresql.conf', "orioledb.debug_undo_numa_nodes = 1\n"
		    "orioledb.undo_chunk_size = 8kB\n"
		    "orioledb.enable_stopevents = true\n"
		    "statement_timeout = '60s'\n")
		node.start()
		node.safe_psql("CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		               "CREATE TABLE o_retain (id int PRIMARY KEY, v int,"
		               " pad text) USING orioledb;\n"
		               "INSERT INTO o_retain SELECT g, 0, repeat('x', 500)"
		               " FROM generate_series(1, 50) g;")

		# Advance undo past the first chunk.  With 8kB chunks and
		# ~550-byte records, ~15 updates fill one chunk.
		for i in range(1, 21):
			node.safe_psql(f"UPDATE o_retain SET v = v + 1 WHERE id = {i};")

		ctl = node.connect(autocommit=True)
		errors = []

		def trigger_switch():
			try:
				con = node.connect()
				for i in range(1, 200):
					con.begin()
					con.execute(f"UPDATE o_retain SET v = v + 1,"
					            f" pad = repeat('z', 500)"
					            f" WHERE id = {(i % 50) + 1};")
					con.commit()
				con.close()
			except Exception as e:
				errors.append(e)

		# Park the first backend that enters undo_chunk_switch after
		# bumping lastUsedLocation.  Row-level undo only.
		ctl.execute("SELECT pg_stopevent_set("
		            "'undo_chunk_switch_after_bump',"
		            " '$.undoType == 0');")

		t = threading.Thread(target=trigger_switch)
		t.start()

		# Wait for a backend to park at the stopevent.
		deadline = time.time() + 60
		while time.time() < deadline:
			pids = [
			    p for row in ctl.execute(
			        "SELECT waiter_pids FROM pg_stopevents();") if row[0]
			    for p in row[0]
			]
			if pids:
				break
			time.sleep(0.05)
		self.assertTrue(len(pids) > 0, "no backend parked at stopevent")

		# While the parked backend holds the race window open,
		# trigger update_min_undo_locations() via orioledb_get_undo_meta().
		# Two calls: the first advances minProcTransactionRetainLocation
		# to lastUsedLocation (no active transactionRetainUndoLocation),
		# the second call's snapshot picks up that high value, exposing
		# the gap between minRetainLocation and minReservedLocation.
		ctl.execute("SELECT 1 FROM orioledb_get_undo_meta()"
		            " WHERE undo_type = 'row';")
		row = ctl.execute("SELECT minprocretainlocation,"
		                  " minprocreservedlocation"
		                  " FROM orioledb_get_undo_meta()"
		                  " WHERE undo_type = 'row';")[0]
		retain = row[0]
		reserved = row[1]

		# Release the parked backend.
		ctl.execute("SELECT pg_stopevent_reset("
		            "'undo_chunk_switch_after_bump');")
		t.join(timeout=60)
		self.assertEqual(errors, [])

		# The invariant: retain must not jump past the reservation.
		self.assertLessEqual(
		    retain, reserved, f"minProcRetainLocation ({retain}) jumped past "
		    f"minProcReservedLocation ({reserved})")

		ctl.close()
		node.stop()

	def test_chunk_switch_stopevent_keeps_transaction_retain(self):
		# The undo_chunk_switch_after_bump stopevent hides the retain
		# locations of the backend it stops.  It must leave the retain
		# location of the backend's transaction alone: a scan of
		# update_min_undo_locations() meanwhile would move the minimal retain
		# location past the undo the transaction wrote before, and its
		# rollback would read records that are gone.
		node = self.node
		node.append_conf(
		    'postgresql.conf', "orioledb.debug_undo_numa_nodes = 1\n"
		    "orioledb.undo_chunk_size = 8kB\n"
		    "orioledb.enable_stopevents = true\n"
		    "statement_timeout = '60s'\n")
		node.start()
		node.safe_psql("CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		               "CREATE TABLE o_test (id int PRIMARY KEY)"
		               " USING orioledb;")

		ctl = node.connect(autocommit=True)
		writer = node.connect()
		writer_pid = writer.pid
		writer.begin()
		# Spans several chunks
		writer.execute("INSERT INTO o_test SELECT g"
		               " FROM generate_series(1, 1000) g;")

		ctl.execute("SELECT pg_stopevent_set("
		            "'undo_chunk_switch_after_bump', '$.undoType == 0');")
		errors = []

		def insert_more():
			try:
				writer.execute("INSERT INTO o_test SELECT g"
				               " FROM generate_series(1001, 2000) g;")
			except Exception as e:
				errors.append(e)

		t = threading.Thread(target=insert_more)
		t.start()
		wait_stopevent(node, writer_pid)

		# Two scans: the second one reads what the first one published
		for _ in range(2):
			ctl.execute("SELECT 1 FROM orioledb_get_undo_meta()"
			            " WHERE undo_type = 'row';")
		ctl.execute("SELECT pg_stopevent_reset("
		            "'undo_chunk_switch_after_bump');")
		t.join(timeout=60)
		self.assertEqual(errors, [])

		writer.rollback()
		self.assertEqual(ctl.execute("SELECT count(*) FROM o_test;")[0][0], 0)
		writer.close()
		ctl.close()
		node.stop()

	def test_rollback_across_chunks(self):
		node = self.node
		node.start()
		node.safe_psql("CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		               "CREATE TABLE o_test (id int PRIMARY KEY, v text)"
		               " USING orioledb;\n"
		               "INSERT INTO o_test SELECT g, 'a'"
		               " FROM generate_series(1, 2000) g;\n"
		               "CREATE TABLE o_other (id int PRIMARY KEY, v int)"
		               " USING orioledb;\n"
		               "INSERT INTO o_other SELECT g, 0"
		               " FROM generate_series(1, 20) g;")

		other = node.connect()
		con = node.connect()
		con.begin()
		for i in range(20):
			con.execute(f"UPDATE o_test SET v = repeat('{i % 10}', 50)"
			            f" WHERE mod(id, 20) = {i};")
			# Another transaction keeps moving the chunks on.
			other.execute(f"UPDATE o_other SET v = v + 1 WHERE id = {i + 1};")
			other.commit()
			if i == 10:
				con.execute("SAVEPOINT s;")
		con.execute("ROLLBACK TO SAVEPOINT s;")
		self.assertEqual(
		    con.execute("SELECT count(*) FROM o_test WHERE v = 'a';")[0][0],
		    2000 - 11 * 100)
		con.rollback()
		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_test WHERE v = 'a';")[0][0],
		    2000)
		con.close()
		other.close()
		node.stop()

	def test_one_credit_refill_per_node(self):
		# The ring is sized for one refill of a node's credit in flight.  While
		# one backend refills, the others of its node must reserve from the
		# shared reservation instead of refilling too, and a refill cut short
		# by an error must let the next one happen.
		node = self.node
		node.append_conf(
		    'postgresql.conf', "orioledb.debug_undo_numa_nodes = 1\n"
		    "orioledb.undo_chunk_size = 8kB\n"
		    "orioledb.enable_stopevents = true\n"
		    "statement_timeout = '60s'\n")
		node.start()
		workers = 8
		rows = 50
		# Fixed-width columns can't be compressed or TOASTed, so the undo
		# record of an update of all of them is too big for the chunks: it
		# comes from lastUsedLocation and uses up the credit.  Chunk records
		# don't, and what the others reserve directly while one refills goes
		# to the credit when released, so without this the credit would never
		# run out again.
		ncols = 40
		columns = ', '.join(f"c{i} name NOT NULL DEFAULT repeat('a', 63)"
		                    for i in range(ncols))
		bump = ', '.join(
		    f"c{i} = CASE WHEN c{i} = repeat('a', 63) THEN repeat('b', 63)"
		    " ELSE repeat('a', 63) END" for i in range(ncols))
		node.safe_psql("SET statement_timeout = 0;\n"
		               "CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		               f"CREATE TABLE o_refill (id int PRIMARY KEY, {columns})"
		               " USING orioledb;\n"
		               "INSERT INTO o_refill (id) SELECT g"
		               f" FROM generate_series(1, {workers * rows}) g;")
		# A node's credit starts empty, so the first reservation of row-level
		# undo after the restart refills it, and none can happen before the
		# stop event is set.
		node.restart()

		ctl = node.connect(autocommit=True)
		stop = threading.Event()
		commits = [0] * workers
		failures = []
		canceled = threading.Event()

		def parked_pids():
			return [
			    p for row in ctl.execute(
			        "SELECT waiter_pids FROM pg_stopevents();") if row[0]
			    for p in row[0]
			]

		def wait_parked():
			deadline = time.time() + 60
			while time.time() < deadline:
				parked = parked_pids()
				if parked:
					return parked
				time.sleep(0.1)
			self.fail("nobody refilled the node's credit")

		def update(worker):
			low = 1 + worker * rows
			high = low + rows - 1
			try:
				con = node.connect()
				while not stop.is_set():
					try:
						con.begin()
						con.execute(f"UPDATE o_refill SET {bump}"
						            f" WHERE id BETWEEN {low} AND {high};")
						con.commit()
						commits[worker] += 1
					except Exception as e:
						con.rollback()
						if "canceling statement" not in str(e):
							raise
						canceled.set()
				con.close()
			except Exception as e:
				failures.append(f"worker {worker}: {e}")

		# Row-level undo only: page-level undo has a credit of its own.
		ctl.execute("SELECT pg_stopevent_set('undo_credit_refill',"
		            " '$.undoType == 0');")
		threads = [
		    threading.Thread(target=update, args=(worker, ))
		    for worker in range(workers)
		]
		for t in threads:
			t.start()
		try:
			parked = wait_parked()
			time.sleep(1)
			before = sum(commits)
			time.sleep(2)
			self.assertEqual(len(parked_pids()), 1)
			self.assertGreater(sum(commits), before,
			                   "the others wait for the refill")

			ctl.execute(f"SELECT pg_cancel_backend({parked[0]});")
			self.assertTrue(canceled.wait(60))
			self.assertEqual(len(wait_parked()), 1)
		finally:
			ctl.execute("SELECT pg_stopevent_reset('undo_credit_refill');")
			stop.set()
			for t in threads:
				t.join()
		self.assertEqual(failures, [])
		ctl.close()
		node.stop()

	def test_churn_through_small_ring(self):
		# Updates of wide rows go round the small undo ring many times over,
		# and the readers walk back through the older versions, which by then
		# have been written out of the ring.
		node = self.node
		node.append_conf('postgresql.conf', "statement_timeout = '60s'\n")
		node.start()
		rows = 2000
		workers = 4
		node.safe_psql("CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		               "CREATE TABLE o_churn (id int PRIMARY KEY, pad text)"
		               " USING orioledb;\n"
		               "INSERT INTO o_churn SELECT g, repeat('x', 2000)"
		               f" FROM generate_series(1, {rows}) g;")

		stop = threading.Event()
		failures = []

		def churn(worker):
			low = 1 + worker * (rows // workers)
			high = low + rows // workers - 1
			try:
				con = node.connect()
				round = 0
				while not stop.is_set():
					round += 1
					con.begin('repeatable read')
					count = con.execute(
					    "SELECT count(*) FROM o_churn "
					    f"WHERE id BETWEEN {low} AND {high};")[0][0]
					if count != rows // workers:
						failures.append(f"worker {worker}: {count} rows")
					con.execute(
					    f"UPDATE o_churn SET pad = repeat('{round % 10}', 2000) "
					    f"WHERE id BETWEEN {low} AND {high};")
					con.commit()
				con.close()
			except Exception as e:
				failures.append(f"worker {worker}: {e}")

		threads = [
		    threading.Thread(target=churn, args=(worker, ))
		    for worker in range(workers)
		]
		for t in threads:
			t.start()
		try:
			for _ in range(5):
				time.sleep(1)
				node.safe_psql("CHECKPOINT;")
		finally:
			stop.set()
			for t in threads:
				t.join()
		self.assertEqual(failures, [])
		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_churn;")[0][0], rows)
		node.stop()
