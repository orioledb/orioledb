#!/usr/bin/env python3
# coding: utf-8

import time

from .base_test import BaseTest, ThreadQueryExecutor

# o_pause() stops the session named 'builder' that evaluates it: at the first
# row of o_test for as long as advisory lock 1 is taken, and at the row with
# val = 'late' for as long as advisory lock 2 is.
SETUP = """
	CREATE EXTENSION IF NOT EXISTS orioledb;
	CREATE FUNCTION o_pause(value text) RETURNS text
	LANGUAGE plpgsql IMMUTABLE AS $$
	BEGIN
		IF current_setting('application_name') = 'builder' THEN
			IF value = 'v1' THEN
				PERFORM pg_advisory_lock(1);
				PERFORM pg_advisory_unlock(1);
			ELSIF value = 'late' THEN
				PERFORM pg_advisory_lock(2);
				PERFORM pg_advisory_unlock(2);
			END IF;
		END IF;
		RETURN value;
	END;
	$$;
	CREATE TABLE o_test (
		id int PRIMARY KEY,
		val text COLLATE "C"
	) USING orioledb WITH (index_bridging);
	INSERT INTO o_test SELECT g, 'v' || g FROM generate_series(1, 100) g;
"""

BTREE = "o_test (o_pause(val)) WITH (orioledb_index = false)"
GIN = "o_test USING gin ((ARRAY[o_pause(val)]))"


class BridgedConcurrentIndexTest(BaseTest):
	"""
	CREATE INDEX CONCURRENTLY and REINDEX CONCURRENTLY of bridged indexes.

	The access method builds the index in phase 2 from what the table holds
	at that time, and the writers only maintain it once that phase has
	committed.  The rows written in between are added in phase 3.
	"""

	def start_builder(self, node, sql):
		"""
		Runs sql in the 'builder' session; returns when it waits for lock 1.
		"""
		con = node.connect(autocommit=True)
		con.execute("SET application_name = 'builder'")
		pid = con.execute("SELECT pg_backend_pid()")[0][0]
		thread = ThreadQueryExecutor(con, sql)
		thread.start()
		self.wait_for_advisory_lock(node, pid, 1)
		return con, pid, thread

	def wait_for_advisory_lock(self, node, pid, key):
		for _ in range(600):
			if node.execute(f"SELECT count(*) FROM pg_locks WHERE pid = {pid} "
			                f"AND locktype = 'advisory' AND objid = {key} "
			                "AND NOT granted")[0][0] > 0:
				return
			time.sleep(0.1)
		self.fail(f"the builder does not wait for advisory lock {key}")

	def index_ids(self, node, cond):
		"""
		The ids of the rows matching cond, as the index gives them.
		"""
		with node.connect() as con:
			con.execute("SET enable_seqscan = off")
			query = f"SELECT id FROM o_test WHERE {cond}"
			plan = con.execute(f"EXPLAIN (COSTS OFF) {query}")
			self.assertIn("o_test_val", " ".join(row[0] for row in plan))
			return sorted(row[0] for row in con.execute(query))

	def check_row_missed_by_build(self, definition, cond):
		node = self.node
		node.start()
		node.safe_psql(SETUP)
		ctrl = node.connect(autocommit=True)
		ctrl.execute("SELECT pg_advisory_lock(1)")
		con, _, build = self.start_builder(
		    node, f"CREATE INDEX CONCURRENTLY o_test_val ON {definition}")
		# The build has read the first row already, so it does not see this.
		node.safe_psql("INSERT INTO o_test VALUES (0, 'behind')")
		ctrl.execute("SELECT pg_advisory_unlock(1)")
		build.join()
		con.close()
		ctrl.close()
		self.assertEqual(self.index_ids(node, cond), [0])
		node.stop()

	def test_cic_btree_row_missed_by_build(self):
		self.check_row_missed_by_build(BTREE, "o_pause(val) = 'behind'")

	def test_cic_gin_row_missed_by_build(self):
		self.check_row_missed_by_build(
		    GIN, "ARRAY[o_pause(val)] @> ARRAY['behind']")

	def test_cic_row_updated_behind_build(self):
		"""
		An update of the indexed column gives the row a new bridge ctid, and
		the build has read the row already.  The table has no primary key,
		so its rows are found by ctid.
		"""
		node = self.node
		node.start()
		node.safe_psql(SETUP.replace("id int PRIMARY KEY", "id int"))
		ctrl = node.connect(autocommit=True)
		ctrl.execute("SELECT pg_advisory_lock(1)")
		con, _, build = self.start_builder(
		    node, f"CREATE INDEX CONCURRENTLY o_test_val ON {BTREE}")
		node.safe_psql("UPDATE o_test SET val = 'behind' WHERE id = 1")
		ctrl.execute("SELECT pg_advisory_unlock(1)")
		build.join()
		con.close()
		ctrl.close()
		self.assertEqual(self.index_ids(node, "o_pause(val) = 'behind'"), [1])
		self.assertEqual(self.index_ids(node, "o_pause(val) = 'v1'"), [])
		node.stop()

	def test_reindex_concurrently_row_missed_by_build(self):
		"""
		The row phase 3 adds to a unique index is deleted, and its value is
		taken by another row, after the reference snapshot.
		"""
		node = self.node
		node.start()
		node.safe_psql(SETUP)
		node.safe_psql(f"CREATE UNIQUE INDEX o_test_val ON {BTREE}")
		ctrl = node.connect(autocommit=True)
		ctrl.execute("SELECT pg_advisory_lock(1)")
		con, pid, build = self.start_builder(
		    node, "REINDEX INDEX CONCURRENTLY o_test_val")
		node.safe_psql("INSERT INTO o_test VALUES (0, 'late')")
		ctrl.execute("SELECT pg_advisory_lock(2)")
		ctrl.execute("SELECT pg_advisory_unlock(1)")
		# Phase 3 has its snapshot and is about to add the row
		self.wait_for_advisory_lock(node, pid, 2)
		node.safe_psql("DELETE FROM o_test WHERE id = 0")
		node.safe_psql("INSERT INTO o_test VALUES (1000, 'late')")
		ctrl.execute("SELECT pg_advisory_unlock(2)")
		build.join()
		con.close()
		ctrl.close()
		self.assertEqual(self.index_ids(node, "o_pause(val) = 'late'"), [1000])
		with self.assertRaises(Exception) as e:
			node.safe_psql("INSERT INTO o_test VALUES (1001, 'late')")
		self.assertIn("duplicate key", str(e.exception))
		node.stop()

	def test_cic_writer_inside_commit(self):
		"""
		A transaction with no heap xid gets its CSN after
		ProcArrayEndTransaction() has cleared its lxid.  In between
		WaitForLockers() takes it for finished, while the reference snapshot
		of phase 3 does not see it yet.
		"""
		node = self.node
		node.start()
		node.safe_psql(SETUP)
		ctrl = node.connect(autocommit=True)
		ctrl.execute("SELECT pg_advisory_lock(1)")
		con, _, build = self.start_builder(
		    node, f"CREATE INDEX CONCURRENTLY o_test_val ON {BTREE}")
		writer_con = node.connect(autocommit=True)
		writer_con.execute("SET orioledb.debug_commit_window_ms = 4000")
		writer = ThreadQueryExecutor(
		    writer_con, "INSERT INTO o_test VALUES (0, 'behind')")
		writer.start()
		# The writer is between the two by now
		time.sleep(1)
		ctrl.execute("SELECT pg_advisory_unlock(1)")
		build.join()
		writer.join()
		for c in (con, writer_con, ctrl):
			c.close()
		self.assertEqual(self.index_ids(node, "o_pause(val) = 'behind'"), [0])
		node.stop()
