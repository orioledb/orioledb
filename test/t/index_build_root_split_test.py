#!/usr/bin/env python3
# coding: utf-8
"""
Sorted index build must link every page of the tree, including the right
half of a root split that happens while the build flushes its final pages.

btree_write_index_data() finishes by writing out the rightmost page of each
level and putting its downlink into the parent.  Putting that downlink can
split the parent, and when the parent is the root this adds a level.  The
right half of that split still has to be written and linked; when it was
not, every key right of the left half was unreachable, and a descent there
PANICked in load_page() with "error reading downlink ... Hikeys don't match".

Whether the final flush splits the root depends on the exact page layout, so
the tests do not hardcode row counts.  The build reports the case as the
index_build_flush_root_split stop event, traced to the log.  Each test adds
rows one at a time and rebuilds the index until the event shows up, then
checks the index it got.  Keys take a quarter of a page, so the tree grows a
level every few rows and the search is short.
"""

import json
import os
import re
import time

from testgres.exceptions import NodeConnectionOperationalException

from .base_test import BaseTest

# md5() gives 32 bytes: keys of 1920 bytes, about four to a page
KEY_REPEAT = 60
MAX_ROWS = 2000

EVENT_RE = re.compile(
    r'stop event "index_build_flush_root_split", params "(.*)"$', re.M)


class IndexBuildRootSplitTest(BaseTest):

	def setUp(self):
		super().setUp()
		self.node.start()
		self.node.safe_psql("CREATE EXTENSION orioledb;")
		self.markers = 0
		self.con = None
		self.reconnect()

	def tearDown(self):
		if self.con is not None:
			self.con.close()
		super().tearDown()

	def reconnect(self):
		if self.con is not None:
			self.con.close()
		self.con = self.node.connect(autocommit=True)
		self.con.execute("SET orioledb.trace_stopevents = on;")

	def log_size(self):
		return os.path.getsize(self.node.pg_log_file)

	def log_since(self, start):
		"""
		The log written since start, up to a marker statement of this
		backend: the lines it wrote before the marker are all there then.
		"""
		self.markers += 1
		marker = f"index build marker {self.markers}"
		self.con.execute(f"SELECT '{marker}';")
		deadline = time.time() + 30
		while True:
			with open(self.node.pg_log_file, errors='replace') as f:
				f.seek(start)
				log = f.read()
			if marker in log:
				return log
			self.assertLess(time.time(), deadline,
			                "the marker statement never reached the log")
			time.sleep(0.05)

	def create_index(self, table):
		"""
		Build the index, and return the root levels of the root splits its
		final flush made.
		"""
		start = self.log_size()
		self.con.execute(f"CREATE INDEX {table}_payload ON {table} (payload) "
		                 "WITH (compress = -1);")
		levels = []
		for params in EVENT_RE.findall(self.log_since(start)):
			params = json.loads(params)
			if params['treeName'] == f"{table}_payload":
				levels.append(params['rootLevel'])
		return levels

	def build_with_flush_root_split(self, table, root_level):
		"""
		Add rows until the final flush of the index build splits the root,
		making it root_level.  Returns the number of rows.
		"""
		self.con.execute(f"""
			CREATE TABLE {table} (id int PRIMARY KEY, payload text)
				USING orioledb
				WITH (compress = -1, primary_compress = -1,
				      toast_compress = -1);
		""")
		for nrows in range(1, MAX_ROWS + 1):
			self.con.execute(
			    f"INSERT INTO {table} VALUES "
			    f"({nrows}, repeat(md5('{nrows}'), {KEY_REPEAT}));")
			if root_level in self.create_index(table):
				return nrows
			self.con.execute(f"DROP INDEX {table}_payload;")
		self.fail(f"no index build up to {MAX_ROWS} rows split the root "
		          f"into level {root_level} in its final flush")

	def query(self, sql):
		return self.con.execute("SET enable_seqscan = off; " + sql)

	def assert_index_only_scan(self, table, sql):
		plan = '\n'.join(r[0]
		                 for r in self.query("EXPLAIN (COSTS OFF) " + sql))
		self.assertIn(f"index only scan of: {table}_payload", plan,
		              "the query does not use the index:\n" + plan)

	def check_index(self, table, nrows):
		# Every key, by a point lookup through the index
		sql = (f"SELECT id FROM {table} "
		       f"WHERE payload = repeat(md5('1'), {KEY_REPEAT})")
		self.assert_index_only_scan(table, sql)
		for i in range(1, nrows + 1):
			self.assertEqual(
			    self.query(f"SELECT id FROM {table} WHERE payload = "
			               f"repeat(md5('{i}'), {KEY_REPEAT})"), [(i, )],
			    f"id {i} not found through the index")

		# Whole index, both ways: backward enters from the root's right side
		for direction in ('ASC', 'DESC'):
			sql = f"SELECT payload FROM {table} ORDER BY payload {direction}"
			self.assert_index_only_scan(table, sql)
			self.assertEqual(
			    self.query(f"SELECT count(*) FROM ({sql}) s;")[0][0], nrows)

		self.assertTrue(
		    self.con.execute(
		        f"SELECT orioledb_tbl_check('{table}'::regclass, true);")[0]
		    [0])

	def check_index_or_show_crash(self, table, nrows):
		"""
		A broken index PANICs the server: show why, which is only in the log.
		"""
		start = self.log_size()
		try:
			self.check_index(table, nrows)
		except NodeConnectionOperationalException as e:
			with open(self.node.pg_log_file, errors='replace') as f:
				f.seek(start)
				crash = [
				    line for line in f if re.search(r'PANIC|DETAIL|TRAP', line)
				]
			self.fail(f"{e}\n" + ''.join(crash[:10]))

	def check_root_split(self, table, root_level):
		nrows = self.build_with_flush_root_split(table, root_level)
		self.check_index_or_show_crash(table, nrows)

		# The same from disk
		self.node.restart()
		self.reconnect()
		self.check_index_or_show_crash(table, nrows)

	def test_flush_splits_root_at_level_1(self):
		self.check_root_split('t_level_1', 2)

	def test_flush_splits_root_at_level_2(self):
		self.check_root_split('t_level_2', 3)

	def test_flush_splits_root_at_level_3(self):
		self.check_root_split('t_level_3', 4)

	def test_report_reproducer(self):
		"""Exact steps from the bug report: 384-byte keys, 5000 rows."""
		table = 'index_restart'
		self.con.execute(f"""
			CREATE TABLE {table} (id int PRIMARY KEY, payload text)
				USING orioledb
				WITH (compress = -1, primary_compress = -1,
				      toast_compress = -1);
			INSERT INTO {table}
				SELECT i, repeat(md5(i::text), 12)
				FROM generate_series(1, 5000) i;
			CREATE INDEX {table}_payload ON {table} (payload)
				WITH (compress = -1);
			CHECKPOINT;
		""")
		self.assertEqual(
		    self.con.execute(f"""
			SELECT count(*), sum(id),
			       bool_and(payload = repeat(md5(id::text), 12))
			FROM {table};
		""")[0], (5000, 12502500, True))
		for pid in (1, 123, 2500, 5000):
			sql = (f"SELECT id FROM {table} "
			       f"WHERE payload = repeat(md5('{pid}'), 12)")
			self.assert_index_only_scan(table, sql)
			self.assertEqual(self.query(sql), [(pid, )],
			                 f"wrong result for id {pid}")
		for direction in ('ASC', 'DESC'):
			sql = f"SELECT payload FROM {table} ORDER BY payload {direction}"
			self.assert_index_only_scan(table, sql)
			self.assertEqual(
			    self.query(f"SELECT count(*) FROM ({sql}) s;")[0][0], 5000)
		self.assertTrue(
		    self.con.execute(
		        f"SELECT orioledb_tbl_check('{table}'::regclass, true);")[0]
		    [0])
		self.node.restart()
		self.reconnect()
		for pid in (123, 4999):
			sql = (f"SELECT id FROM {table} "
			       f"WHERE payload = repeat(md5('{pid}'), 12)")
			self.assertEqual(self.query(sql), [(pid, )],
			                 f"wrong result for id {pid} after restart")
