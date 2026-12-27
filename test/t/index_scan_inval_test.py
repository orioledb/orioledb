#!/usr/bin/env python3
# coding: utf-8

import time

from .base_test import BaseTest, ThreadQueryExecutor


class IndexScanInvalTest(BaseTest):
	"""
	An index scan turns its keys into a key range on the first fetch.  For
	keys of another type than the column that takes catalog lookups, and a
	catalog lookup that misses the cache processes invalidations.  The scan
	reads through the table and index descriptors at that time, so they must
	not be rebuilt under it.
	"""

	def check_scan(self, cond, expected):
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE o_test (
				id bigint PRIMARY KEY,
				val bigint
			) USING orioledb;
			CREATE INDEX o_test_val ON o_test (val);
			INSERT INTO o_test SELECT g, g FROM generate_series(1, 100) g;
		""")
		query = f"SELECT id FROM o_test WHERE {cond}"
		ctrl = node.connect(autocommit=True)
		# A new backend: its catalog caches have nothing on the int4 keys
		con = node.connect(autocommit=True)
		for c in (ctrl, con):
			c.execute("SET enable_seqscan = off")
			c.execute("SET enable_bitmapscan = off")
		plan = ctrl.execute(f"EXPLAIN (COSTS OFF) {query}")
		self.assertIn("o_test_val", " ".join(row[0] for row in plan))
		ctrl.execute("SELECT pg_advisory_lock(1)")
		pid = con.execute("SELECT pg_backend_pid()")[0][0]
		scan = ThreadQueryExecutor(con, query)
		scan.start()
		# The key comes from an InitPlan, which the scan runs right before
		# its first fetch.
		for _ in range(600):
			if node.execute("SELECT count(*) FROM pg_locks "
			                f"WHERE pid = {pid} AND locktype = 'advisory' "
			                "AND NOT granted")[0][0] > 0:
				break
			time.sleep(0.1)
		else:
			self.fail("the scan does not wait for the advisory lock")
		# Invalidates the descriptors of the table in every backend
		node.safe_psql("CREATE INDEX o_test_id_val ON o_test (id, val)")
		ctrl.execute("SELECT pg_advisory_unlock(1)")
		self.assertEqual(sorted(row[0] for row in scan.join()), expected)
		con.close()
		ctrl.close()
		node.stop()

	def test_key_of_another_type(self):
		"""
		The comparator of bigint with int4 is looked up to make the key range.
		"""
		self.check_scan("val = (SELECT 5 FROM pg_advisory_xact_lock(1))", [5])

	def test_redundant_keys_of_another_type(self):
		"""
		_bt_preprocess_keys() looks up the int4 comparison operator to tell
		which of the two lower bounds is the stricter one.
		"""
		self.check_scan(
		    "val >= (SELECT 5 FROM pg_advisory_xact_lock(1)) "
		    "AND val > 3 AND val < 8", [5, 6, 7])
