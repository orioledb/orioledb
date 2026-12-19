#!/usr/bin/env python3
# coding: utf-8

import glob
import os
import struct
import unittest

from .base_test import BaseTest
from .base_test import ThreadQueryExecutor
from .base_test import wait_stopevent

ROWS = 150000


@unittest.skipIf(BaseTest.get_pg_version() < 18,
                 'AIO prefetch needs PostgreSQL 18')
class BtreePrefetchTest(BaseTest):
	"""
	Leaf prefetch of a sequential scan through the AIO subsystem with
	io_method = worker, where the reads go into shared buffers of a pool so
	that an io worker can perform them.
	"""
	io_method = 'worker'

	def setUp(self):
		super().setUp()
		self.node.append_conf(
		    'postgresql.conf', f"io_method = {self.io_method}\n"
		    "orioledb.main_buffers = 8MB\n"
		    "orioledb.btree_prefetch_buffers = 64\n"
		    "max_parallel_workers_per_gather = 0\n")

	def make_table(self):
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', f"""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE o_prefetch (id int PRIMARY KEY, v text NOT NULL)
				USING orioledb;
			INSERT INTO o_prefetch
				SELECT i, repeat(md5(i::text), 4)
				FROM generate_series(1, {ROWS}) i;
			CHECKPOINT;
		""")

	def scan(self, con, depth):
		con.execute(f"SET orioledb.btree_prefetch_depth = {depth};")
		return con.execute("SELECT count(*), sum(id::bigint), sum(length(v)) "
		                   "FROM o_prefetch;")[0]

	def held(self):
		return self.node.execute(
		    "SELECT orioledb_prefetch_buffers_held();")[0][0]

	def uses_pool(self):
		return self.io_method == 'worker'

	def prefetch_stats(self, con):
		return con.execute("SELECT * FROM orioledb_prefetch_stats();")[0]

	def data_file(self, index):
		"""The only segment file of the index."""
		datoid, relnode = self.node.execute(f"""
			SELECT (SELECT oid FROM pg_database WHERE datname = 'postgres'),
			       (SELECT relfilenode FROM pg_class
			        WHERE relname = '{index}');
		""")[0]
		path = os.path.join(self.node.data_dir, 'orioledb_data', str(datoid),
		                    str(relnode))
		files = glob.glob(path)
		self.assertEqual(len(files), 1, f"expected one file at {path}")
		return files[0]

	def test_prefetch_reads_go_async(self):
		"""
		The reads of a prefetching scan go out async and cover several
		adjacent pages each.
		"""
		node = self.node
		self.make_table()
		node.restart()
		expected = (ROWS, ROWS * (ROWS + 1) // 2, ROWS * 128)
		with node.connect() as con:
			reads0, pages0, sync0 = self.prefetch_stats(con)
			self.assertEqual(self.scan(con, 16), expected)
			reads, pages, sync = self.prefetch_stats(con)
			reads, pages, sync = reads - reads0, pages - pages0, sync - sync0
			self.assertGreater(reads, 0)
			self.assertGreater(pages, 2 * reads)
			self.assertLess(sync, pages)
		self.assertEqual(self.held(), 0)
		node.stop()

	def test_prefetch_pool_share(self):
		"""
		A scan takes at most a quarter of the pool, also while it waits in a
		cursor.  Once cursors hold the whole pool, a scan reads its pages
		synchronously.
		"""
		if not self.uses_pool():
			self.skipTest('only io workers read into the pool')
		node = self.node
		self.make_table()
		node.restart()
		expected = (ROWS, ROWS * (ROWS + 1) // 2, ROWS * 128)
		with node.connect() as con:
			con.execute("SET orioledb.btree_prefetch_depth = 64;")
			for i in range(4):
				con.execute(
				    f"DECLARE c{i} CURSOR FOR SELECT id FROM o_prefetch;")
				con.execute(f"FETCH 1 FROM c{i};")
				self.assertEqual(self.held(), 16 * (i + 1))
			sync0 = self.prefetch_stats(con)[2]
			self.assertEqual(self.scan(con, 16), expected)
			self.assertGreater(self.prefetch_stats(con)[2], sync0)
			con.commit()
		self.assertEqual(self.held(), 0)
		node.stop()

	def test_prefetch_pool_auto_size(self):
		"""
		By default the pool is only allocated when reading ahead is on in the
		configuration at startup; a session enabling it alone reads
		synchronously then.
		"""
		if not self.uses_pool():
			self.skipTest('only io workers read into the pool')
		node = self.node
		node.append_conf('postgresql.conf',
		                 "orioledb.btree_prefetch_buffers = -1\n")
		self.make_table()
		expected = (ROWS, ROWS * (ROWS + 1) // 2, ROWS * 128)
		for depth_in_conf in (False, True):
			if depth_in_conf:
				node.append_conf('postgresql.conf',
				                 "orioledb.btree_prefetch_depth = 16\n")
			node.restart()
			with node.connect() as con:
				self.assertEqual(self.scan(con, 16), expected)
				reads = self.prefetch_stats(con)[0]
				if depth_in_conf:
					self.assertGreater(reads, 0)
				else:
					self.assertEqual(reads, 0)
		node.stop()

	def test_prefetch_short_read(self):
		"""
		A read that returns fewer bytes than asked for is reported, and the
		buffers are given back.  A page past the end may also be read
		synchronously first, such as an internal page evicted since.
		"""
		node = self.node
		self.make_table()
		with node.connect() as con:
			# loads the internal pages, so only leaves get read below
			self.assertEqual(self.scan(con, 0)[0], ROWS)
			path = self.data_file('o_prefetch_pkey')
			os.truncate(path, os.path.getsize(path) // 2 // 8192 * 8192)
			with self.assertRaises(Exception) as cm:
				self.scan(con, 16)
			self.assertRegex(
			    str(cm.exception),
			    r"orioledb async read of .* returned \d+ of \d+ bytes|"
			    r"could not read page .*: unexpected end of file")
			con.rollback()
		self.assertEqual(self.held(), 0)
		node.stop(['-m', 'immediate'])

	@unittest.skipIf(os.geteuid() == 0, 'root ignores file permissions')
	def test_prefetch_reopen_failure(self):
		"""
		An io worker that cannot reopen the segment file fails the read, which
		the scan reports, and the worker goes on serving other reads.
		"""
		if self.io_method != 'worker':
			self.skipTest('only io workers reopen the file')
		node = self.node
		self.make_table()
		with node.connect() as con:
			# opens the segment file in the backend, which the reads use
			expected = self.scan(con, 0)
			path = self.data_file('o_prefetch_pkey')
			os.chmod(path, 0)
			try:
				with self.assertRaises(Exception) as cm:
					self.scan(con, 16)
			finally:
				os.chmod(path, 0o600)
			self.assertRegex(str(cm.exception),
			                 r"orioledb async read of .* failed: ")
			con.rollback()
			self.assertEqual(self.scan(con, 16), expected)
		self.assertEqual(self.held(), 0)
		node.stop()

	@unittest.skipIf(os.geteuid() == 0, 'root ignores file permissions')
	def test_prefetch_backend_reopen_failure(self):
		"""
		A backend that has to reopen the segment file fd.c closed to stay
		under its open-file limit, and cannot, reads synchronously and
		reports that.
		"""
		node = self.node
		node.append_conf('postgresql.conf', "max_files_per_process = 64\n")
		self.make_table()
		node.safe_psql(
		    'postgres', """
			DO $$ BEGIN
				FOR i IN 1..100 LOOP
					EXECUTE format('CREATE TABLE h%s (i int)', i);
				END LOOP;
			END $$;
		""")
		with node.connect() as con:
			expected = self.scan(con, 0)
			path = self.data_file('o_prefetch_pkey')
			# opens more files than fd.c keeps, closing the tree's one
			con.execute("""
				DO $$ BEGIN
					FOR i IN 1..100 LOOP
						EXECUTE format('INSERT INTO h%%s VALUES (1)', i);
					END LOOP;
				END $$;
			""")
			os.chmod(path, 0)
			try:
				with self.assertRaises(Exception) as cm:
					self.scan(con, 16)
			finally:
				os.chmod(path, 0o600)
			# an internal page evicted since may be the first to be read
			self.assertRegex(
			    str(cm.exception), r"can not read leaf page from disk|"
			    r"could not read page .*: Permission denied")
			con.rollback()
			self.assertEqual(self.scan(con, 16), expected)
		self.assertEqual(self.held(), 0)
		node.stop()

	def test_prefetch_matches_plain_scan(self):
		"""
		A prefetching scan returns what a plain one does, also from an older
		snapshot that needs the pages' undo, and gives its buffers back.
		Adjacent pages are read together, several per read.
		"""
		node = self.node
		self.make_table()
		expected = (ROWS, ROWS * (ROWS + 1) // 2, ROWS * 128)
		with node.connect() as con:
			self.assertEqual(self.scan(con, 0), expected)
			self.assertEqual(self.scan(con, 16), expected)
			# deeper than a scan's share of the pool
			self.assertEqual(self.scan(con, 64), expected)

			con.commit()
			con.begin()
			con.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;")
			self.assertEqual(self.scan(con, 16), expected)
			node.safe_psql(
			    'postgres', "UPDATE o_prefetch SET v = 'x' "
			    "WHERE id % 1000 = 0; CHECKPOINT;")
			self.assertEqual(self.scan(con, 16), expected)
			con.commit()

			self.assertEqual(self.scan(con, 16),
			                 (ROWS, expected[1], expected[2] - 150 * 127))
		self.assertEqual(self.held(), 0)
		node.stop()

	def test_prefetch_error_releases_buffers(self):
		"""
		A scan that fails with reads still in flight waits for them and
		gives the buffers they target back.
		"""
		node = self.node
		self.make_table()
		with node.connect() as con:
			con.execute("SET orioledb.btree_prefetch_depth = 16;")
			with self.assertRaises(Exception) as cm:
				con.execute("SELECT sum(1 / (id - 50000)) FROM o_prefetch;")
			self.assertIn("division by zero", str(cm.exception))
			con.rollback()
		self.assertEqual(self.held(), 0)
		node.stop()

	def interrupt_parked_scan(self, signal_function):
		"""
		Parks a prefetching scan on a disk page, when its ring holds pool
		buffers, signals it and lets it go.  A parked backend does not act on
		the signal, so the interrupt lands in the middle of the scan.
		"""
		node = self.node
		self.make_table()
		con = node.connect()
		con.execute("SET orioledb.enable_stopevents = true;")
		con.execute("SET orioledb.btree_prefetch_depth = 16;")
		pid = con.pid
		with node.connect() as ctl:
			ctl.execute("SELECT pg_stopevent_set('scan_disk_page', 'true');")
			ctl.commit()
			scanner = ThreadQueryExecutor(
			    con, "SELECT count(*) FROM o_prefetch WHERE v = 'none';")
			scanner.start()
			wait_stopevent(node, pid)
			if self.uses_pool():
				self.assertGreater(self.held(), 0)
			ctl.execute(f"SELECT {signal_function}({pid});")
			ctl.execute("SELECT pg_stopevent_reset('scan_disk_page');")
			ctl.commit()
			with self.assertRaises(Exception):
				scanner.join()
		node.poll_query_until("SELECT orioledb_prefetch_buffers_held() = 0;")
		try:
			con.close()
		except Exception:
			pass
		node.stop()

	def test_prefetch_cancel_releases_buffers(self):
		self.interrupt_parked_scan('pg_cancel_backend')

	def test_prefetch_backend_exit_releases_buffers(self):
		self.interrupt_parked_scan('pg_terminate_backend')

	def test_prefetch_concurrent_scans(self):
		"""
		Multiple backends scanning with prefetch contend for the shared
		pool (64 buffers, each backend wants up to 16).  All must get
		correct results and release their buffers.
		"""
		node = self.node
		self.make_table()
		expected = (ROWS, ROWS * (ROWS + 1) // 2, ROWS * 128)
		n_backends = 6
		connections = [node.connect() for _ in range(n_backends)]
		scanners = []
		for con in connections:
			con.execute("SET orioledb.btree_prefetch_depth = 16;")
			t = ThreadQueryExecutor(
			    con, "SELECT count(*), sum(id::bigint), sum(length(v)) "
			    "FROM o_prefetch;")
			scanners.append(t)
		for t in scanners:
			t.start()
		for t in scanners:
			result = t.join()
			self.assertEqual(result[0], expected)
		for con in connections:
			con.close()
		self.assertEqual(self.held(), 0)
		node.stop()

	def test_prefetch_checksum_failure(self):
		"""
		A page read through an io worker gets its checksum verified like a
		page read synchronously.
		"""
		node = self.node
		self.make_table()
		datoid, relnode = node.execute("""
			SELECT (SELECT oid FROM pg_database WHERE datname = 'postgres'),
			       (SELECT relfilenode FROM pg_class
			        WHERE relname = 'o_prefetch_pkey');
		""")[0]
		node.stop()

		path = os.path.join(node.data_dir, 'orioledb_data', str(datoid),
		                    str(relnode))
		files = sorted(glob.glob(path))
		self.assertTrue(files, f"no data file matched {path}")
		BLCKSZ = 8192
		with open(files[-1], 'r+b') as f:
			# Corrupt data area of the second page
			f.seek(BLCKSZ + 64)
			f.write(struct.pack('<Q', 0xDEADBEEF))

		node.start()
		with node.connect() as con:
			con.execute("SET orioledb.btree_prefetch_depth = 16;")
			with self.assertRaises(Exception) as cm:
				con.execute("SELECT count(*), sum(length(v)) FROM o_prefetch;")
			self.assertIn("invalid leaf page", str(cm.exception))
			con.rollback()
		with open(os.path.join(node.logs_dir, 'postgresql.log')) as f:
			self.assertIn("page checksum mismatch", f.read())
		self.assertEqual(self.held(), 0)
		node.stop()

	def test_prefetch_parallel_scan(self):
		"""
		Participants of a parallel scan read ahead the leaves they claim from
		the shared array and still return every row once.
		"""
		node = self.node
		self.make_table()
		node.restart()
		with node.connect() as con:
			expected = self.scan(con, 0)
			con.execute("SET max_parallel_workers_per_gather = 2;"
			            "SET parallel_setup_cost = 0;"
			            "SET parallel_tuple_cost = 0;"
			            "SET min_parallel_table_scan_size = 0;")
			plan = '\n'.join(r[0] for r in con.execute(
			    "EXPLAIN SELECT count(*), sum(id::bigint), sum(length(v)) "
			    "FROM o_prefetch;"))
			self.assertIn("Parallel Seq Scan", plan)
			self.assertEqual(self.scan(con, 16), expected)
		node.restart()
		with node.connect() as con:
			con.execute("SET max_parallel_workers_per_gather = 2;"
			            "SET parallel_setup_cost = 0;"
			            "SET parallel_tuple_cost = 0;"
			            "SET min_parallel_table_scan_size = 0;")
			self.assertEqual(self.scan(con, 16), expected)
		self.assertEqual(self.held(), 0)
		node.stop()

	def test_prefetch_compressed_tree(self):
		"""
		Pages of a compressed tree can't be read through AIO: a prefetching
		scan reads them synchronously and returns the same rows.
		"""
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', f"""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE o_prefetch (id int PRIMARY KEY, v text NOT NULL)
				USING orioledb WITH (compress = 1);
			INSERT INTO o_prefetch
				SELECT i, repeat(md5(i::text), 4)
				FROM generate_series(1, {ROWS}) i;
			CHECKPOINT;
		""")
		node.restart()
		with node.connect() as con:
			expected = self.scan(con, 0)
		node.restart()
		with node.connect() as con:
			self.assertEqual(self.scan(con, 16), expected)
		self.assertEqual(expected[0], ROWS)
		node.stop()


@unittest.skipIf(BaseTest.get_pg_version() < 18,
                 'AIO prefetch needs PostgreSQL 18')
@unittest.skipIf(not BaseTest.pg_with_liburing(),
                 'PostgreSQL is built without liburing')
class BtreePrefetchUringTest(BtreePrefetchTest):
	"""
	The same with io_method = io_uring, where the reads go into the ring's own
	buffers in backend memory.
	"""
	io_method = 'io_uring'

	def test_prefetch_with_shared_buffer_reads(self):
		"""
		A backend that waits for an async buffer read of another backend
		completes that backend's finished reads too, prefetch reads included.
		Their pages are in the other backend's memory, which only it may
		touch.
		"""
		node = self.node
		self.make_table()
		node.safe_psql(
		    'postgres', f"""
			CREATE TABLE h (id int, v text NOT NULL);
			INSERT INTO h SELECT i, repeat(md5(i::text), 4)
				FROM generate_series(1, {ROWS}) i;
		""")
		node.append_conf('postgresql.conf', "shared_buffers = 1MB\n")
		node.restart()

		# Other backends scan h, which synchronized scans keep on the pages
		# the backend below reads, so they wait for its reads.
		heap_scan = """
			DO $$ BEGIN
				FOR i IN 1..40 LOOP PERFORM count(*) FROM h; END LOOP;
			END $$;
		"""
		others = [node.connect() for _ in range(4)]
		scanners = [ThreadQueryExecutor(con, heap_scan) for con in others]
		for t in scanners:
			t.start()

		# One backend alternates between a prefetching scan of o_prefetch,
		# whose reads complete while it reads h, and a read stream over h.
		with node.connect() as con:
			con.execute("SET orioledb.btree_prefetch_depth = 16;")
			con.execute("DECLARE o CURSOR FOR "
			            "SELECT id::bigint, length(v) FROM o_prefetch;")
			con.execute("DECLARE hc SCROLL CURSOR FOR SELECT id FROM h;")
			count, total = 0, 0
			while True:
				rows = con.execute("FETCH 200 FROM o;")
				if not rows:
					break
				count += len(rows)
				total += sum(r[0] for r in rows)
				if not con.execute("FETCH 2000 FROM hc;"):
					con.execute("MOVE ABSOLUTE 0 IN hc;")
			con.commit()
		for t in scanners:
			t.join()
		for c in others:
			c.close()
		self.assertEqual((count, total), (ROWS, ROWS * (ROWS + 1) // 2))
		node.stop()
