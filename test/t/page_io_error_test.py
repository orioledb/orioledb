#!/usr/bin/env python3
# coding: utf-8

import re

from .base_test import BaseTest
from .base_test import ThreadQueryExecutor
from .base_test import wait_stopevent

# A 400-byte filler keeps fewer than 20 rows on a leaf while the int8 keys
# keep internal pages wide, so these rows give a root over a few internal
# pages over about a thousand leaves.
ROWS = 20000
PAD = 400
# The ids leave room for new rows between any two of them.
STEP = 1000000
# A row of one of the first leaves.
FIRST_ID = 5 * STEP
# A row of the rightmost leaf, and a row a few leaves to the left of it: new
# rows next to the latter fill the parent of both leaves, and what the parent
# then splits off takes the downlink of the rightmost leaf along.
LAST_ID = ROWS * STEP
NEIGHBOUR_ID = (ROWS - 40) * STEP
# How long something that must not wait for the failed IO may take.
NO_WAIT_TIMEOUT = 60


class PageIOErrorTest(BaseTest):
	"""
	Reading a page in or writing it out fails after the tree was told that
	the IO is in progress.  The others must not be left waiting for that IO,
	and a page that was written must not lose its new location.
	"""

	def setUp(self):
		super().setUp()
		self.node.append_conf(
		    'postgresql.conf', "checkpoint_timeout = 1d\n"
		    "orioledb.main_buffers = 64MB\n"
		    "orioledb.enable_stopevents = true\n"
		    "orioledb.debug_disable_bgwriter = true\n")
		self.node.start()
		self.node.safe_psql(
		    'postgres', f"""
				CREATE EXTENSION IF NOT EXISTS orioledb;
				CREATE TABLE o_fail (
					id int8 NOT NULL,
					val int8 NOT NULL,
					pad text NOT NULL,
					PRIMARY KEY (id)
				) USING orioledb;
				INSERT INTO o_fail
					SELECT i::int8 * {STEP}, i, repeat('x', {PAD})
					FROM generate_series(1, {ROWS}) i;
				CHECKPOINT;
		""")
		self.changed_id = None
		self.extra_rows = 0

		root = self.node.execute(
		    "SELECT orioledb_idx_structure('o_fail'::regclass, "
		    "'o_fail_pkey', 'n', 1)")[0][0]
		m = re.search(r"level = (\d+)", root)
		self.assertIsNotNone(m, "could not read the root level")
		self.assertGreaterEqual(int(m.group(1)), 2,
		                        "tree is too shallow to have internal pages")

	def no_wait(self, sql):
		"""
		Run a statement that would wait forever for an IO nobody is going to
		finish.
		"""
		con = self.node.connect()
		t = ThreadQueryExecutor(con, sql)
		t.daemon = True
		t.start()
		result = t.join(NO_WAIT_TIMEOUT)
		self.assertFalse(t.is_alive(),
		                 f"still waiting for the failed IO: {sql}")
		con.commit()
		con.close()
		return result

	def change_row(self, row_id):
		"""
		Change a row since the last checkpoint, so that writing its leaf moves
		the leaf to a new location.
		"""
		self.node.safe_psql(
		    f"UPDATE o_fail SET val = val + 1000 WHERE id = {row_id};")
		self.changed_id = row_id

	def set_failure(self, event, condition):
		self.node.safe_psql(
		    f"SELECT pg_stopevent_set('{event}', "
		    f"'$.treeName == \"o_fail_pkey\" && {condition}');")

	def reset_event(self, event):
		self.node.safe_psql(f"SELECT pg_stopevent_reset('{event}');")

	def assert_fails(self, sql):
		with self.assertRaises(Exception) as cm:
			self.node.safe_psql(sql)
		self.assertIn("Debug condition", str(cm.exception))

	def rightmost_internal_page(self):
		structure = self.node.execute(
		    "SELECT orioledb_idx_structure('o_fail'::regclass, "
		    "'o_fail_pkey', '', 2)")[0][0]
		return re.findall(r"Page (\d+): level = 1", structure)[-1]

	def split_parent_of_last_leaf(self):
		"""
		Add leaves under the parent of the rightmost leaf until the downlink
		of that leaf is on another page.
		"""
		node = self.node
		before = self.rightmost_internal_page()
		batch = 2000
		for _ in range(10):
			node.safe_psql(f"""
				INSERT INTO o_fail
					SELECT {NEIGHBOUR_ID} + {self.extra_rows} + j, 0,
						   repeat('x', {PAD})
					FROM generate_series(1, {batch}) j;
			""")
			self.extra_rows += batch
			if self.rightmost_internal_page() != before:
				return
		self.fail("the parent of the rightmost leaf did not split")

	def fail_parked(self, sql, park_event, park_condition, fail_event,
	                fail_condition):
		"""
		Stop the statement where it is about to look for the parent of the
		page under IO, move the downlink of that page to another page and
		fail the statement.
		"""
		node = self.node
		node.safe_psql(
		    f"SELECT pg_stopevent_set('{park_event}', '{park_condition}');")
		con = node.connect()
		pid = con.pid
		t = ThreadQueryExecutor(con, sql)
		t.start()
		wait_stopevent(node, pid)

		self.split_parent_of_last_leaf()

		self.set_failure(fail_event, fail_condition)
		self.reset_event(park_event)
		with self.assertRaises(Exception) as cm:
			t.join()
		self.assertIn("Debug condition", str(cm.exception))
		con.rollback()
		con.close()
		self.reset_event(fail_event)

	def check_rows(self):
		node = self.node
		self.assertEqual(
		    node.execute(
		        f"SELECT val FROM o_fail WHERE id = {self.changed_id};")[0][0],
		    self.changed_id // STEP + 1000)
		self.assertEqual(
		    node.execute("SELECT count(*), sum(val) FROM o_fail;")[0],
		    (ROWS + self.extra_rows, ROWS * (ROWS + 1) // 2 + 1000))
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_fail'::regclass);")[0]
		    [0])

	def check_after_failure(self):
		"""
		Nobody waits for the failed IO, and the changed row survives both
		leaving the memory and a restart.
		"""
		node = self.node
		self.assertEqual(
		    self.no_wait(
		        f"SELECT val FROM o_fail WHERE id = {self.changed_id};")[0][0],
		    self.changed_id // STEP + 1000)
		self.no_wait("SELECT orioledb_write_pages('o_fail'::regclass);")
		self.no_wait("SELECT orioledb_evict_pages('o_fail'::regclass, 1);")
		self.check_rows()

		self.no_wait("CHECKPOINT;")
		node.stop()
		node.start()
		self.check_rows()

	def test_write_fails_looking_for_parent(self):
		"""
		The leaf stays in memory, marked as being written.
		"""
		self.change_row(FIRST_ID)
		self.set_failure('write_page_refind_parent_fail', '$.evict == false')
		self.assert_fails("SELECT orioledb_write_pages('o_fail'::regclass);")
		self.reset_event('write_page_refind_parent_fail')
		self.check_after_failure()

	def test_write_fails_then_checkpoint(self):
		"""
		The checkpointer is the first to meet the leaf after the failure.
		"""
		self.change_row(FIRST_ID)
		self.set_failure('write_page_refind_parent_fail', '$.evict == false')
		self.assert_fails("SELECT orioledb_write_pages('o_fail'::regclass);")
		self.reset_event('write_page_refind_parent_fail')
		self.no_wait("CHECKPOINT;")
		self.node.safe_psql(
		    "SELECT orioledb_evict_pages('o_fail'::regclass, 1);")
		self.check_rows()
		self.node.stop()
		self.node.start()
		self.check_rows()

	def test_eviction_fails_looking_for_parent(self):
		"""
		The parent is left with a downlink that says the leaf is being
		written.
		"""
		self.change_row(FIRST_ID)
		self.set_failure('write_page_refind_parent_fail', '$.evict == true')
		self.assert_fails(
		    "SELECT orioledb_evict_pages('o_fail'::regclass, 0);")
		self.reset_event('write_page_refind_parent_fail')
		self.check_after_failure()

	def test_eviction_fails_after_parent_split(self):
		"""
		By the time the eviction fails, the downlink that says the leaf is
		being written is not on the page it was put to.
		"""
		self.change_row(LAST_ID)
		self.fail_parked("SELECT orioledb_evict_pages('o_fail'::regclass, 0);",
		                 'write_page_refind_parent', 'true',
		                 'write_page_refind_parent_fail', '$.evict == true')
		self.check_after_failure()

	def test_load_fails_before_read(self):
		"""
		The parent is left with a downlink that says the leaf is being read,
		as when no page can be freed for it.
		"""
		node = self.node
		self.change_row(FIRST_ID)
		node.safe_psql("SELECT orioledb_evict_pages('o_fail'::regclass, 0);")
		self.set_failure('load_page_fail', '$.loaded == false')
		self.assert_fails(f"SELECT val FROM o_fail WHERE id = {FIRST_ID};")
		self.reset_event('load_page_fail')
		self.check_after_failure()

	def test_load_fails_looking_for_parent(self):
		"""
		The leaf is in memory already, and nothing leads to it.
		"""
		node = self.node
		self.change_row(FIRST_ID)
		node.safe_psql("SELECT orioledb_evict_pages('o_fail'::regclass, 0);")
		self.set_failure('load_page_fail', '$.loaded == true')
		self.assert_fails(f"SELECT val FROM o_fail WHERE id = {FIRST_ID};")
		self.reset_event('load_page_fail')
		self.check_after_failure()

	def test_load_fails_after_parent_split(self):
		"""
		By the time the load fails, the downlink that says the leaf is being
		read is not on the page it was put to.
		"""
		node = self.node
		self.change_row(LAST_ID)
		node.safe_psql("SELECT orioledb_evict_pages('o_fail'::regclass, 0);")
		# the new rows must not need a leaf read in
		node.safe_psql(f"SELECT val FROM o_fail WHERE id = {NEIGHBOUR_ID};")
		self.fail_parked(f"SELECT val FROM o_fail WHERE id = {LAST_ID};",
		                 'load_page_refind',
		                 '$.treeName == "o_fail_pkey" && $.level == 0',
		                 'load_page_fail', '$.loaded == true')
		self.check_after_failure()
