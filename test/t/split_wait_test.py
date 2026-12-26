#!/usr/bin/env python3
# coding: utf-8

import re
import time

from .base_test import PAGE_LOCK_WAIT_EVENT, BaseTest
from .base_test import ThreadQueryExecutor


class SplitWaitTest(BaseTest):

	def setUp(self):
		super().setUp()
		# Keep every page of the table in memory
		self.node.append_conf('postgresql.conf',
		                      "orioledb.main_buffers = 128MB\n")

	def leftmost_node_change_count(self):
		structure = self.node.execute(
		    "SELECT orioledb_tbl_structure('o_sw'::regclass, 'S', 2);")[0][0]
		for page in re.split(r"\n(?=Page \d+: level = )", structure):
			if re.match(r"Page \d+: level = 1,", page) and 'Leftmost' in page:
				state = int(re.search(r"state = (\d+)", page).group(1))
				# The change count is bits 20-51 of the page state
				return (state >> 20) & 0xFFFFFFFF
		raise AssertionError("no leftmost level 1 page")

	def wait_stopevent_or_finish(self, pid, thread):
		while thread.is_alive():
			if self.node.execute("SELECT EXISTS(SELECT 1 FROM pg_stopevents() "
			                     f"WHERE waiter_pids @> ARRAY[{pid}]);")[0][0]:
				return True
			time.sleep(0.1)
		return False

	def test_downlink_insert_sleeps_on_incomplete_split(self):
		node = self.node
		node.start()
		# Inserting in descending key order splits only the leftmost leaf,
		# and each split adds a downlink to the leftmost node page.  That
		# page keeps its block when it splits.
		node.safe_psql(
		    'postgres', """
			CREATE EXTENSION orioledb;
			CREATE TABLE o_sw (
				id int PRIMARY KEY,
				val text
			) USING orioledb;
			INSERT INTO o_sw (SELECT id, repeat('x', 700)
							  FROM generate_series(200000, 140001, -1) id);
			""")
		self.assertGreater(self.leftmost_node_change_count(), 4096)

		splitter = node.connect()
		waiter = node.connect()
		for con in (splitter, waiter):
			con.execute("SET orioledb.enable_stopevents = true;")
		splitter_pid = splitter.pid
		waiter_pid = waiter.pid

		# Split the leftmost node page and stop before the downlink to its
		# right page is inserted
		node.execute("SELECT pg_stopevent_set('page_split', "
		             f"'$pid == {splitter_pid} && $.level == 1');")
		node.execute("SELECT pg_stopevent_set('relock_page', "
		             f"'$pid == {waiter_pid}');")
		threads = []
		try:
			t = ThreadQueryExecutor(
			    splitter, "INSERT INTO o_sw (SELECT id, repeat('x', 700) "
			    "FROM generate_series(140000, 130001, -1) id);")
			threads.append(t)
			t.start()
			self.assertTrue(self.wait_stopevent_or_finish(splitter_pid, t),
			                "the node page did not split")

			t = ThreadQueryExecutor(
			    waiter, "INSERT INTO o_sw (SELECT id, repeat('x', 700) "
			    "FROM generate_series(130000, 129001, -1) id);")
			threads.append(t)
			t.start()
			self.assertTrue(self.wait_stopevent_or_finish(waiter_pid, t),
			                "the downlink insert did not wait for the split")
			node.execute("SELECT pg_stopevent_reset('relock_page');")

			for _ in range(600):
				wait_event = node.execute(
				    "SELECT wait_event FROM pg_stat_activity "
				    f"WHERE pid = {waiter_pid};")[0][0]
				if wait_event == PAGE_LOCK_WAIT_EVENT:
					break
				time.sleep(0.1)
			self.assertEqual(wait_event, PAGE_LOCK_WAIT_EVENT)
		finally:
			node.execute("SELECT pg_stopevent_reset('relock_page');")
			node.execute("SELECT pg_stopevent_reset('page_split');")
			for t in threads:
				t.join()
			for con in (splitter, waiter):
				con.commit()

		self.assertEqual(
		    node.execute("SELECT count(*), min(id), max(id) FROM o_sw;")[0],
		    (71000, 129001, 200000))
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_sw'::regclass);")[0][0])
		for con in (splitter, waiter):
			con.close()
		node.stop()
