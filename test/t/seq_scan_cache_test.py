#!/usr/bin/env python3
# coding: utf-8

import glob
import os
import struct
import unittest

from .base_test import BaseTest
from .base_test import ThreadQueryExecutor
from .base_test import wait_stopevent


class SeqScanCacheTest(BaseTest):
	"""
	A sequential scan loads the on-disk leaves of a tree that takes at most a
	quarter of the page pool into the pool, so that the next scan reads them
	from memory; a larger tree is left on disk.
	"""

	def setUp(self):
		super().setUp()
		self.node.append_conf(
		    'postgresql.conf', "orioledb.main_buffers = 8MB\n"
		    "max_parallel_workers_per_gather = 0\n")

	def make_table(self, name, rows):
		self.node.safe_psql(
		    'postgres', f"""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE {name} (id int PRIMARY KEY, v text NOT NULL)
				USING orioledb;
			INSERT INTO {name}
				SELECT i, repeat(md5(i::text), 2)
				FROM generate_series(1, {rows}) i;
			CHECKPOINT;
		""")

	def scan_reads_pages(self, con, name, rows):
		"""Scans the table and tells whether that read any page from disk."""
		con.execute("SELECT reset_read_page_checkpoint_stats();")
		self.assertEqual(
		    con.execute(f"SELECT count(*), sum(id::bigint) FROM {name};")[0],
		    (rows, rows * (rows + 1) // 2))
		_, max_chkp = con.execute(
		    "SELECT * FROM fetch_read_page_checkpoint_stats();")[0]
		return max_chkp != 0

	def test_small_table_cached(self):
		node = self.node
		node.start()
		self.make_table('o_small', 5000)
		node.restart()
		with node.connect() as con:
			self.assertTrue(self.scan_reads_pages(con, 'o_small', 5000))
			self.assertFalse(self.scan_reads_pages(con, 'o_small', 5000))
		node.stop()

	def test_large_table_not_cached(self):
		node = self.node
		node.start()
		self.make_table('o_large', 60000)
		node.restart()
		with node.connect() as con:
			self.assertTrue(self.scan_reads_pages(con, 'o_large', 60000))
			self.assertTrue(self.scan_reads_pages(con, 'o_large', 60000))
		node.stop()

	def test_parallel_scan_loads_leaves(self):
		"""
		Participants of a parallel scan load the leaves they claim into the
		pool, each leaf once, and return every row once.
		"""
		node = self.node
		node.start()
		self.make_table('o_par', 8000)
		node.restart()
		with node.connect() as con:
			con.execute("SET max_parallel_workers_per_gather = 2;"
			            "SET parallel_setup_cost = 0;"
			            "SET parallel_tuple_cost = 0;"
			            "SET min_parallel_table_scan_size = 0;")
			query = ("SELECT count(*), sum(id::bigint), count(DISTINCT id) "
			         "FROM o_par;")
			plan = '\n'.join(
			    r[0] for r in con.execute("EXPLAIN (COSTS OFF) " + query))
			self.assertIn("Parallel Seq Scan", plan)
			self.assertEqual(
			    con.execute(query)[0], (8000, 8000 * 8001 // 2, 8000))
			con.execute("SET max_parallel_workers_per_gather = 0;")
			self.assertFalse(self.scan_reads_pages(con, 'o_par', 8000))
		node.stop()

	def test_concurrent_scans_load_leaves(self):
		"""
		Scans that load the same leaves at once wait for each other's reads
		and all return every row.
		"""
		node = self.node
		node.start()
		self.make_table('o_conc', 8000)
		node.restart()
		query = "SELECT count(*), sum(id::bigint) FROM o_conc;"
		connections = [node.connect() for _ in range(8)]
		scanners = [ThreadQueryExecutor(con, query) for con in connections]
		for t in scanners:
			t.start()
		for t in scanners:
			self.assertEqual(t.join()[0], (8000, 8000 * 8001 // 2))
		for con in connections:
			con.close()
		node.stop()

	def test_leaf_split_before_load(self):
		"""
		The scan reads the downlinks of an internal page first and loads the
		leaves later.  Leaves split in between must still give every row of
		the scan's snapshot exactly once.
		"""
		node = self.node
		node.start()
		self.make_table('o_split', 5000)
		node.restart()

		con = node.connect()
		con.execute("SET orioledb.enable_stopevents = true;")
		pid = con.pid
		with node.connect() as ctl:
			ctl.execute("SELECT pg_stopevent_set('step_down', 'true');")
			ctl.commit()
			scanner = ThreadQueryExecutor(
			    con, "SELECT count(*), sum(id::bigint), count(DISTINCT id) "
			    "FROM o_split;")
			scanner.start()
			wait_stopevent(node, pid)
			ctl.execute("SELECT pg_stopevent_reset('step_down');")
			# split leaves all over the key range while the scan waits
			ctl.execute("INSERT INTO o_split "
			            "SELECT i + 100000, repeat('y', 200) "
			            "FROM generate_series(1, 5000) i;")
			ctl.execute("UPDATE o_split SET v = repeat('z', 300) "
			            "WHERE id %% 3 = 0;")
			ctl.commit()
			result = scanner.join()
		self.assertEqual(result[0], (5000, 5000 * 5001 // 2, 5000))
		con.close()
		node.stop()

	def test_rows_survive_the_scan_moving_on(self):
		"""
		Rows a cached scan hands out refer to its page image until the next
		row; whatever keeps one longer has to have copied it.
		"""
		node = self.node
		node.start()
		self.make_table('o_src', 5000)
		node.restart()
		node.safe_psql(
		    'postgres', """
			CREATE TABLE o_dst (id int PRIMARY KEY, v text NOT NULL)
				USING orioledb;
			INSERT INTO o_dst SELECT * FROM o_src;
		""")
		self.assertEqual(
		    node.execute("""
			SELECT count(*) FROM o_src s
				FULL JOIN o_dst d USING (id)
			WHERE s.v IS DISTINCT FROM d.v;
		""")[0][0], 0)
		self.assertEqual(
		    node.execute("""
			WITH m AS MATERIALIZED (SELECT * FROM o_src)
			SELECT count(*), sum(length(v)) FROM m;
		""")[0], (5000, 5000 * 64))
		self.assertEqual(
		    node.execute("""
			WITH u AS (UPDATE o_src SET v = v || 'x' WHERE id %% 100 = 0
			           RETURNING id, v)
			SELECT count(*), min(length(v)) FROM u;
		""")[0], (50, 65))
		node.stop()


@unittest.skipIf(BaseTest.get_pg_version() < 18,
                 'AIO prefetch needs PostgreSQL 18')
class SeqScanCachePrefetchTest(SeqScanCacheTest):
	"""
	The same with the leaves read ahead through io workers: a cached scan
	loads them from the images the prefetch read.
	"""

	def setUp(self):
		super().setUp()
		self.node.append_conf(
		    'postgresql.conf', "io_method = worker\n"
		    "orioledb.btree_prefetch_depth = 16\n")

	def test_leaf_rewritten_in_place_after_read_ahead(self):
		"""
		A leaf written twice in one checkpoint interval keeps its place on
		disk, so its downlink looks the same after the second write.  A
		cached scan must not load the image it read ahead before that.
		"""
		node = self.node
		# one page per read, so reads go out as soon as they are queued
		node.append_conf('postgresql.conf', "io_combine_limit = 1\n")
		node.start()
		self.make_table('o_inplace', 5000)
		node.restart()
		# write every leaf once in the interval after the last checkpoint
		node.safe_psql(
		    'postgres', """
			UPDATE o_inplace SET v = v || '1';
			SELECT orioledb_evict_pages('o_inplace'::regclass, 0);
		""")

		con = node.connect()
		con.execute("SET orioledb.enable_stopevents = true;")
		pid = con.pid
		with node.connect() as ctl:
			ctl.execute("SELECT pg_stopevent_set('scan_disk_page', 'true');")
			ctl.commit()
			scanner = ThreadQueryExecutor(con,
			                              "SELECT count(*) FROM o_inplace;")
			scanner.start()
			wait_stopevent(node, pid)
			# the leaves ahead are read; change some and write them again
			ctl.execute("UPDATE o_inplace SET v = 'new' "
			            "WHERE id BETWEEN 200 AND 600;")
			ctl.commit()
			ctl.execute(
			    "SELECT orioledb_evict_pages('o_inplace'::regclass, 0);")
			ctl.commit()
			ctl.execute("SELECT pg_stopevent_reset('scan_disk_page');")
			ctl.commit()
			self.assertEqual(scanner.join()[0][0], 5000)
		con.close()
		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_inplace WHERE v = 'new';")[0]
		    [0], 401)
		node.stop()

	def test_checkpoint_after_read_ahead(self):
		"""
		Once a checkpoint completes, an extent freed before it can be handed
		out again, so a cached scan does not load what it read ahead before
		that: it reads the leaves again.
		"""
		node = self.node
		node.append_conf('postgresql.conf', "io_combine_limit = 1\n")
		node.start()
		self.make_table('o_chkp', 5000)
		node.restart()

		con = node.connect()
		con.execute("SET orioledb.enable_stopevents = true;")
		pid = con.pid
		with node.connect() as ctl:
			ctl.execute("SELECT pg_stopevent_set('scan_disk_page', 'true');")
			ctl.commit()
			scanner = ThreadQueryExecutor(
			    con, "SELECT count(*), sum(id::bigint) FROM o_chkp;")
			scanner.start()
			wait_stopevent(node, pid)
			# the leaves ahead are read; change some and checkpoint them
			ctl.execute("UPDATE o_chkp SET v = 'new' "
			            "WHERE id BETWEEN 200 AND 600;")
			ctl.commit()
			ctl.execute("CHECKPOINT;")
			ctl.execute("SELECT orioledb_evict_pages('o_chkp'::regclass, 0);")
			ctl.commit()
			ctl.execute("SELECT pg_stopevent_reset('scan_disk_page');")
			ctl.commit()
			self.assertEqual(scanner.join()[0], (5000, 5000 * 5001 // 2))
		con.close()
		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_chkp WHERE v = 'new';")[0][0],
		    401)
		node.stop()

	def test_checksum_failure_on_cached_leaf(self):
		"""
		A leaf read ahead with a bad checksum is not loaded from its image:
		the load reads it again and reports it.
		"""
		node = self.node
		node.start()
		self.make_table('o_corrupt', 5000)
		datoid, relnode = node.execute("""
			SELECT (SELECT oid FROM pg_database WHERE datname = 'postgres'),
			       (SELECT relfilenode FROM pg_class
			        WHERE relname = 'o_corrupt_pkey');
		""")[0]
		node.stop()
		path = os.path.join(node.data_dir, 'orioledb_data', str(datoid),
		                    str(relnode))
		files = sorted(glob.glob(path))
		self.assertTrue(files, f"no data file matched {path}")
		with open(files[-1], 'r+b') as f:
			# corrupt the data area of the second page, a leaf
			f.seek(8192 + 64)
			f.write(struct.pack('<Q', 0xDEADBEEF))

		node.start()
		with node.connect() as con:
			with self.assertRaises(Exception) as cm:
				con.execute("SELECT count(*) FROM o_corrupt;")
			self.assertIn("invalid page with file offset", str(cm.exception))
			con.rollback()
		with open(node.pg_log_file) as f:
			self.assertIn("page checksum mismatch", f.read())
		node.stop()
