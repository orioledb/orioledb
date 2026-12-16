#!/usr/bin/env python3
# coding: utf-8

from .base_test import BaseTest


class ParallelScanLimitDsmTest(BaseTest):
	"""A parallel seq scan worker that stops early because of a LIMIT detaches
	the on-disk downlink DSM segment.  If it was the scan leader and nobody else
	had attached yet, the segment is destroyed, and a worker that joins later
	gets NULL from dsm_attach() and dereferences it.

	With the first leaves in memory and the rest on disk, the leader finishes
	its LIMIT on in-memory leaves, and the late worker's first downlink is an
	on-disk one, so it crashes in add_on_disk_downlink().  With every leaf on
	disk it crashes later, in load_next_disk_leaf_page().
	"""

	ROWS = 400000
	WARM_ROWS = 110

	def setUp(self):
		super().setUp()
		self.node.append_conf(
		    'postgresql.conf', "max_worker_processes = 16\n"
		    "max_parallel_workers = 8\n"
		    "max_parallel_workers_per_gather = 3\n"
		    "parallel_setup_cost = 0\n"
		    "parallel_tuple_cost = 0\n"
		    "min_parallel_table_scan_size = 0\n"
		    "parallel_leader_participation = off\n")

	def test_limit_with_late_worker(self):
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		    "CREATE TABLE o_late (id int NOT NULL, val text NOT NULL, "
		    "PRIMARY KEY (id)) USING orioledb;\n"
		    "INSERT INTO o_late SELECT g, repeat('x', 100) "
		    "FROM generate_series(1, %d) g;\n" % self.ROWS)
		# leaf pages go to disk, so the scan has on-disk downlinks to publish
		node.stop()
		node.start()
		# bring only the first few leaves back into memory
		node.safe_psql(
		    'postgres', "SET enable_seqscan = off;\n"
		    "SELECT sum(length(val)) FROM o_late WHERE id <= %d;\n" %
		    self.WARM_ROWS)

		plan = "\n".join(r[0] for r in node.execute(
		    "EXPLAIN (COSTS OFF) SELECT * FROM o_late LIMIT 101;"))
		self.assertIn("Parallel Seq Scan", plan)

		for _ in range(300):
			with node.connect() as con:
				con.execute("SELECT * FROM o_late LIMIT 101;")
				con.commit()
		node.stop()
