#!/usr/bin/env python3
# coding: utf-8

import re
import time

from .base_test import BaseTest
from .base_test import ThreadQueryExecutor
from .base_test import wait_stopevent


class RightlinkChangeCountTest(BaseTest):

	def leaves(self):
		"""(lokey, pageChangeCount) of the in-memory leaves under the root."""
		structure = self.node.execute(
		    "SELECT orioledb_tbl_structure('o_rl'::regclass, 'i', 1);")[0][0]
		return [(int(m.group(2)), int(m.group(1))) for m in re.finditer(
		    r"downlink = \d+ \((\d+)\), key = \('(\d+)'\)", structure)]

	def wait_stopevent_or_finish(self, pid, thread):
		while thread.is_alive():
			if self.node.execute("SELECT EXISTS(SELECT 1 FROM pg_stopevents() "
			                     f"WHERE waiter_pids @> ARRAY[{pid}]);")[0][0]:
				return True
			time.sleep(0.1)
		return False

	def test_insert_follows_rightlink_to_locked_page(self):
		"""
		An insert that follows a rightlink onto a locked page must read that
		page against the rightlink's change count, not the left page's.
		Otherwise it can't queue on the right page and keeps refinding, or,
		if the block was reused, reads a page of another tree.
		"""
		node = self.node
		node.start()
		# About ten rows per leaf, all leaves under the root
		node.safe_psql(
		    'postgres', """
			CREATE EXTENSION orioledb;
			CREATE TABLE o_rl (
				id int PRIMARY KEY,
				val text
			) USING orioledb;
			INSERT INTO o_rl (SELECT id, repeat('x', 700)
							  FROM generate_series(1000, 2996, 4) id);
			""")
		lokeys = [lokey for lokey, _ in self.leaves()]
		node.safe_psql(
		    'postgres', """
			CHECKPOINT;
			SELECT orioledb_evict_pages('o_rl'::regclass, 0);
			""")
		# Load and evict one leaf again, so its block gets a higher change
		# count than the blocks that stayed free.
		node.execute(f"SELECT * FROM o_rl WHERE id = {lokeys[0]};")
		node.execute("SELECT orioledb_evict_pages('o_rl'::regclass, 0);")

		splitter = node.connect()
		holder = node.connect()
		waiter = node.connect()
		for con in (splitter, holder, waiter):
			con.execute("SET orioledb.enable_stopevents = true;")
		splitter_pid = splitter.pid
		holder_pid = holder.pid
		waiter_pid = waiter.pid

		# Reload one evicted leaf.  The pool blocks it and the right page of
		# its split land on have different histories, so different change
		# counts; otherwise the stale count would be right by chance.
		lokey, hikey = lokeys[0], lokeys[1]
		node.execute(f"SELECT * FROM o_rl WHERE id = {lokey};")
		left_count = dict(self.leaves())[lokey]

		# Split the leaf and stop before the downlink to the right page is
		# inserted, so the right page is reachable only by rightlink.  The
		# holder then reaches the right page and stops holding its lock.
		node.execute("SELECT pg_stopevent_set('page_split', "
		             f"'$pid == {splitter_pid}');")
		node.execute(
		    "SELECT pg_stopevent_set('before_get_waiters_with_tuples', "
		    f"'$pid == {holder_pid} && "
		    f"$.pageChangeCount != {left_count}');")
		threads = []
		try:
			t = ThreadQueryExecutor(
			    splitter, "INSERT INTO o_rl (SELECT id, repeat('x', 700) "
			    f"FROM generate_series({lokey + 1}, {lokey + 3}) id);")
			threads.append(t)
			t.start()
			wait_stopevent(node, splitter_pid)

			t = ThreadQueryExecutor(
			    holder, f"INSERT INTO o_rl VALUES ({hikey - 3}, 'h');")
			threads.append(t)
			t.start()
			self.assertTrue(self.wait_stopevent_or_finish(holder_pid, t),
			                "split halves got equal change counts")

			# Must queue on the right page instead of refinding forever.
			t = ThreadQueryExecutor(
			    waiter, f"INSERT INTO o_rl VALUES ({hikey - 1}, 'w');")
			threads.append(t)
			t.start()
			for _ in range(100):
				wait_event = node.execute(
				    "SELECT wait_event FROM pg_stat_activity "
				    f"WHERE pid = {waiter_pid};")[0][0]
				if wait_event == 'BufferContent':
					break
				time.sleep(0.1)
			self.assertEqual(wait_event, 'BufferContent')
		finally:
			node.execute("SELECT pg_stopevent_reset('page_split');")
			node.execute("SELECT pg_stopevent_reset("
			             "'before_get_waiters_with_tuples');")
			for t in threads:
				t.join()
			for con in (splitter, holder, waiter):
				con.commit()

		self.assertEqual(
		    node.execute("SELECT array_agg(id ORDER BY id) FROM o_rl "
		                 "WHERE mod(id, 4) != 0;")[0][0],
		    [lokey + 1, lokey + 2, lokey + 3, hikey - 3, hikey - 1])
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_rl'::regclass);")[0][0])
		for con in (splitter, holder, waiter):
			con.close()
		node.stop()
