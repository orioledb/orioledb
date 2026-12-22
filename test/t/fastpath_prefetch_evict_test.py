#!/usr/bin/env python3
# coding: utf-8

import time

from threading import Thread

from .base_test import BaseTest


class FastpathPrefetchEvictTest(BaseTest):
	"""A batch's leaf prefetch must not follow a downlink into a reused page.

	The prefetch goes down the primary index holding nothing, so an internal
	page it is about to read can be evicted and its block handed to another
	tree.  A leaf found through such a page is another table's leaf, and the
	lookup that starts from it cannot tell.
	"""

	KEY = 59001

	def setUp(self):
		super().setUp()
		self.node.append_conf('postgresql.conf',
		                      "orioledb.enable_stopevents = true\n")

	def _pages(self, con, rel, level):
		return sorted(r[0] for r in con.execute(
		    f"SELECT blkno FROM orioledb_table_pages('{rel}'::regclass)"
		    f" WHERE level = {level};"))

	def _lookup(self, rel):
		con = self.node.connect()
		try:
			con.execute("SET enable_seqscan = off;")
			con.execute(f"SELECT id FROM {rel} WHERE id = {self.KEY};")
			con.commit()
		finally:
			con.close()

	def _wait_park(self, con, pid):
		deadline = time.time() + 60
		while time.time() < deadline:
			if con.execute("SELECT count(*) FROM pg_stopevents()"
			               f" WHERE waiter_pids @> ARRAY[{pid}];")[0][0]:
				return
			time.sleep(0.05)
		self.fail("the scan did not reach the prefetch")

	def test_prefetch_internal_page_reused(self):
		node = self.node
		node.start()
		# Same key type and the same keys in both tables, three levels each.
		node.safe_psql(
		    'postgres', """
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE o_scan (id int8 NOT NULL, sk int8 NOT NULL,
				v text NOT NULL, PRIMARY KEY (id)) USING orioledb;
			INSERT INTO o_scan SELECT g, g, 's' || g || repeat('x', 200)
				FROM generate_series(1, 60000) g;
			CREATE INDEX o_scan_sk ON o_scan (sk);
			CREATE TABLE o_grab (id int8 NOT NULL, sk int8 NOT NULL,
				v text NOT NULL, PRIMARY KEY (id)) USING orioledb;
			INSERT INTO o_grab SELECT g, g, 'g' || g || repeat('x', 200)
				FROM generate_series(1, 60000) g;
			CHECKPOINT;
		""")
		ctrl = node.connect()
		ctrl.autocommit = True
		self.assertEqual(len(self._pages(ctrl, 'o_grab', 2)), 1)

		# Leave only the roots, then load the path to the key: its internal
		# page comes first and takes the first free block a new backend
		# finds, which the next new backend finds too once the page is
		# evicted again.
		ctrl.execute("SELECT orioledb_evict_pages('o_grab'::regclass, 1);")
		ctrl.execute("SELECT orioledb_evict_pages('o_scan'::regclass, 1);")
		self._lookup('o_scan')
		internal = self._pages(ctrl, 'o_scan', 1)
		self.assertEqual(len(internal), 1)

		reader = node.connect()
		reader.execute("SET enable_seqscan = off;"
		               " SET enable_bitmapscan = off;")
		ctrl.execute("SELECT pg_stopevent_set('prefetch_leaves_level',"
		             " 'true');")
		reader_pid = reader.pid
		result = []

		def read():
			try:
				result.append(
				    reader.execute("SELECT id, sk, left(v, 1) FROM o_scan"
				                   f" WHERE sk BETWEEN {self.KEY}"
				                   f" AND {self.KEY + 99} ORDER BY sk;"))
			except Exception as e:  # noqa: BLE001 - reported below
				result.append(e)

		thread = Thread(target=read)
		thread.start()
		try:
			# The scan has the downlink to the internal page and is about to
			# read it.
			self._wait_park(ctrl, reader_pid)
			ctrl.execute("SELECT orioledb_evict_pages('o_scan'::regclass, 1);")
			self._lookup('o_grab')
			grabbed = self._pages(ctrl, 'o_grab', 1)
		finally:
			ctrl.execute("SELECT pg_stopevent_reset('prefetch_leaves_level');")
			thread.join()

		if grabbed != internal:
			self.skipTest(f"the pool gave o_grab block {grabbed},"
			              f" not {internal}")
		if isinstance(result[0], Exception):
			raise result[0]
		self.assertEqual(result[0], [(i, i, 's')
		                             for i in range(self.KEY, self.KEY + 100)])
		node.stop()
