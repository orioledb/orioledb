#!/usr/bin/env python3
# coding: utf-8
"""
Tests for amcheck / pg_amcheck integration with orioledb tables.
"""

import glob
import os
import subprocess
import time

from .base_test import BaseTest, ThreadQueryExecutor, wait_checkpointer_stopevent, wait_stopevent


class AmcheckTest(BaseTest):

	def test_verify_orioledb(self):
		"""verify_orioledb returns no rows on a healthy relation"""
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', """
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE o_t (
				k int PRIMARY KEY,
				v text NOT NULL
			) USING orioledb;
			CREATE INDEX o_t_v_idx ON o_t (v);
			INSERT INTO o_t SELECT i, 'v' || i FROM generate_series(1, 100) i;
			CHECKPOINT;
		""")

		rows = node.execute('postgres',
		                    "SELECT * FROM verify_orioledb('o_t'::regclass);")
		self.assertEqual(rows, [])

		# Thorough variant (force_file_check) also clean.
		rows = node.execute(
		    'postgres',
		    "SELECT * FROM verify_orioledb('o_t'::regclass, true);")
		self.assertEqual(rows, [])

	def test_verify_orioledb_no_false_positive_with_broken_split(self):
		"""Pre-fix, a rightlink pointing to a BROKEN_SPLIT page made
		verify_orioledb emit 'BTree has a broken split.' and return a
		spurious ('o_t_pkey', 'check failed') row, even though a broken
		split is a benign in-progress state finished by the next inserter
		or checkpoint. This test forces a split failure via the split_fail
		stopevent and asserts the default mode is clean both before and
		after the fixup checkpoint."""
		node = self.node
		node.append_conf('postgresql.conf',
		                 "orioledb.enable_stopevents = true\n")
		node.start()
		node.safe_psql(
		    'postgres', """
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE o_t (id text PRIMARY KEY) USING orioledb;
			INSERT INTO o_t SELECT repeat('x', 400) || id
				FROM generate_series(1, 20) id;
			CHECKPOINT;
		""")

		con_set = node.connect()
		con_set.execute("SELECT pg_stopevent_set('split_fail', 'true');")

		# An INSERT that triggers a split now errors out; the error
		# cleanup hook marks the in-progress split as broken.
		con_ins = node.connect()
		con_ins.execute("SET orioledb.enable_stopevents = true;")
		with self.assertRaises(Exception):
			con_ins.execute("INSERT INTO o_t SELECT repeat('x', 400) || id "
			                "FROM generate_series(131, 139) id;")
		con_ins.close()
		con_set.execute("SELECT pg_stopevent_reset('split_fail');")
		con_set.close()

		# Pre-fix, the broken-split walk emits a NOTICE and the function
		# returns a 'check failed' row.
		rows = node.execute("SELECT * FROM verify_orioledb('o_t'::regclass);")
		self.assertEqual(rows, [], f"verify returned false positive: {rows!r}")

		# A CHECKPOINT completes the pending split. Both modes clean now.
		node.safe_psql('postgres', "CHECKPOINT;")
		self.assertEqual(
		    node.execute("SELECT * FROM verify_orioledb('o_t'::regclass);"),
		    [])
		self.assertEqual(
		    node.execute(
		        "SELECT * FROM verify_orioledb('o_t'::regclass, true);"), [])
		node.stop()

	def test_verify_heapam_rejects_orioledb(self):
		"""verify_heapam() must error on non-heap relations"""
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', """
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE EXTENSION IF NOT EXISTS amcheck;
			CREATE TABLE o_t (k int PRIMARY KEY) USING orioledb;
		""")
		with self.assertRaises(Exception) as cm:
			node.execute('postgres',
			             "SELECT * FROM verify_heapam('o_t'::regclass);")
		self.assertIn("only heap AM is supported", str(cm.exception))

	def test_pg_amcheck(self):
		"""pg_amcheck on a healthy orioledb table exits 0 with no output"""
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', """
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE EXTENSION IF NOT EXISTS amcheck;
			CREATE TABLE o_t (
				k int PRIMARY KEY,
				v text NOT NULL
			) USING orioledb;
			INSERT INTO o_t SELECT i, 'v' || i FROM generate_series(1, 50) i;
			CHECKPOINT;
		""")

		res = subprocess.run([
		    'pg_amcheck', '-d', 'postgres', '-t', 'public.o_t', '-p',
		    str(node.port), '-h', node.host
		],
		                     capture_output=True,
		                     text=True)
		self.assertEqual(
		    res.returncode, 0, f"pg_amcheck failed: stdout={res.stdout!r} "
		    f"stderr={res.stderr!r}")
		self.assertEqual(res.stdout, '')

	def test_pg_amcheck_whole_database(self):
		"""pg_amcheck on a whole clean database mixing heap/orioledb tables,
		secondary indexes and sequences"""
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', """
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE EXTENSION IF NOT EXISTS amcheck;

			CREATE SEQUENCE h_seq;
			CREATE TABLE h_t (
				k int PRIMARY KEY DEFAULT nextval('h_seq'),
				v text NOT NULL
			);
			CREATE INDEX h_t_v_idx ON h_t (v);
			INSERT INTO h_t (v)
				SELECT 'h' || i FROM generate_series(1, 100) i;

			CREATE SEQUENCE o_seq;
			CREATE TABLE o_t (
				k int PRIMARY KEY DEFAULT nextval('o_seq'),
				v text NOT NULL
			) USING orioledb;
			CREATE INDEX o_t_v_idx ON o_t (v);
			INSERT INTO o_t (v)
				SELECT 'o' || i FROM generate_series(1, 100) i;

			CHECKPOINT;
		""")

		res = subprocess.run([
		    'pg_amcheck', '-d', 'postgres', '-p',
		    str(node.port), '-h', node.host
		],
		                     capture_output=True,
		                     text=True)
		self.assertEqual(
		    res.returncode, 0, f"pg_amcheck failed: stdout={res.stdout!r} "
		    f"stderr={res.stderr!r}")
		self.assertEqual(res.stdout, '')

	def test_verify_orioledb_corruption(self):
		"""
		Corrupting the on-disk CheckpointFileHeader.datafileLength of an
		index's .map file makes check_btree see a mismatch between the
		in-memory busy/free extent counts and the loaded data_file_len.
		The function then emits one row per failed index.
		"""
		import struct

		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', """
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE o_corrupt (
				k int PRIMARY KEY,
				v text NOT NULL
			) USING orioledb;
			INSERT INTO o_corrupt
				SELECT i, repeat('x', 200) FROM generate_series(1, 1000) i;
			CHECKPOINT;
		""")

		datoid, pkey_relnode = node.execute(
		    'postgres', """
			SELECT (SELECT oid FROM pg_database WHERE datname='postgres'),
			       (SELECT relfilenode FROM pg_class
			        WHERE relname='o_corrupt_pkey');
		""")[0]

		node.stop()

		# Pick the latest .map file and overwrite its datafileLength field
		# (offset 24 in struct CheckpointFileHeader) with a bogus value.
		# On restart, recovery loads this wrong length into the meta page;
		# the next check_btree finds busy+free != data_file_len.
		pattern = os.path.join(node.data_dir, 'orioledb_data', str(datoid),
		                       f'{pkey_relnode}-*.map')
		map_files = sorted(glob.glob(pattern))
		self.assertTrue(map_files, f"no .map files matched {pattern}")
		with open(map_files[-1], 'r+b') as f:
			f.seek(24)
			f.write(struct.pack('<Q', 0xDEADBEEF))

		node.start()
		rows = node.execute(
		    'postgres',
		    "SELECT * FROM verify_orioledb('o_corrupt'::regclass);")
		self.assertTrue(
		    rows, "verify_orioledb should have reported at least one "
		    "corrupt index")
		self.assertTrue(any('check failed' in r[1] for r in rows),
		                f"unexpected verify_orioledb output: {rows!r}")

	def verify_orioledb_page_checksum_base(self, corrupt, compress=False):
		"""
		Shared helper for the page-checksum tests. OrioleDB page checksums are
		always enabled, so we create + checkpoint a table, optionally corrupt a
		page byte on disk, restart, and assert on the log: a corrupted page
		must yield a 'page checksum mismatch' WARNING, a clean one must not.

		With compress=True the table is created WITH (compress = 1) and filled
		with both compressible and incompressible rows, so the on-disk image
		exercises both the compressed-extent path and the full-block
		(len == 1) path in read_page_from_disk / write_page_to_disk.
		"""
		import random
		import struct

		node = self.initNode(self.getBasePort(),
		                     initdb_args=["--no-locale", "--encoding=UTF8"])
		self.node = node

		node.start()
		if compress:
			row_count = 1400
			node.safe_psql(
			    'postgres', """
				CREATE EXTENSION IF NOT EXISTS orioledb;
				CREATE TABLE o_corrupt (
					k int PRIMARY KEY,
					v bytea NOT NULL
				) USING orioledb WITH (compress = 1);
				INSERT INTO o_corrupt
					SELECT i, decode(repeat('78', 200), 'hex')
					FROM generate_series(1, 1000) i;
			""")
			# Incompressible rows so some leaf pages stay above the block size
			# and get stored full-block (the len == 1 path). A fixed-seed PRNG
			# keeps the run reproducible; the assertions don't depend on the
			# actual bytes, only on the pages being incompressible.
			rnd = random.Random(1234)
			con = node.connect()
			for i in range(1001, row_count + 1):
				con.execute("INSERT INTO o_corrupt VALUES (%s, %s)", i,
				            rnd.randbytes(2560))
			con.commit()
			con.close()
			node.safe_psql('postgres', "CHECKPOINT;")
		else:
			row_count = 1000
			node.safe_psql(
			    'postgres', """
				CREATE EXTENSION IF NOT EXISTS orioledb;
				CREATE TABLE o_corrupt (
					k int PRIMARY KEY,
					v text NOT NULL
				) USING orioledb;
				INSERT INTO o_corrupt
					SELECT i, repeat('x', 200) FROM generate_series(1, 1000) i;
				CHECKPOINT;
			""")

		datoid, pkey_relnode = node.execute(
		    'postgres', """
			SELECT (SELECT oid FROM pg_database WHERE datname='postgres'),
			       (SELECT relfilenode FROM pg_class
			        WHERE relname='o_corrupt_pkey');
		""")[0]

		node.stop()

		if corrupt:
			# Pick the page file and write garbage somewhere. On restart we
			# should get a checksum error (checksums are always on).
			pattern = os.path.join(node.data_dir, 'orioledb_data', str(datoid),
			                       f'{pkey_relnode}')
			page_files = sorted(glob.glob(pattern))
			self.assertTrue(page_files, f"no page files matched {pattern}")
			with open(page_files[-1], 'r+b') as f:
				if compress:
					# Compressed extents are variably sized and the file is
					# sparse, so a fixed offset can land in a hole. Flip the
					# last non-zero byte instead: it is guaranteed to sit inside
					# a written extent's checksummed region.
					data = f.read()
					pos = len(data)
					while pos > 0 and data[pos - 1] == 0:
						pos -= 1
					self.assertGreater(pos, 0, "page file is all zeroes")
					f.seek(pos - 1)
					f.write(bytes([data[pos - 1] ^ 0xFF]))
				else:
					f.seek(16000)
					f.write(struct.pack('<Q', 0xDEADBEEF))

		node.start()
		if corrupt:
			# The checksum error is emitted as a WARNING inside
			# read_page_from_disk because WARNING doesn't longjmp.
			# After the cleanup, load_page raises the generic
			# ereport(errcode_for_file_access, "could not read page ...: %m"),
			# whose SQLSTATE comes from errcode_for_file_access() reading
			# errno. The checksum path doesn't set errno, so whatever value
			# happens to be there gets mapped (in practice ENOENT,
			# surfaced as UndefinedFile).
			#
			# Assert on any Exception and grep the server log for the
			# WARNING text to confirm the checksum path fired.
			with self.assertRaises(Exception):
				node.execute(
				    'postgres',
				    "SELECT * FROM verify_orioledb('o_corrupt'::regclass);")
			with open(os.path.join(node.logs_dir, 'postgresql.log')) as f:
				self.assertIn("page checksum mismatch", f.read())
		else:
			# Clean round-trip: reading every page back from cold cache must
			# not report a checksum mismatch.
			self.assertEqual(
			    node.execute('postgres',
			                 "SELECT count(*) FROM o_corrupt;")[0][0],
			    row_count)
			with open(os.path.join(node.logs_dir, 'postgresql.log')) as f:
				self.assertNotIn("page checksum mismatch", f.read())

	def test_verify_orioledb_page_corruption(self):
		"""
		Corrupting an on-disk page must produce a 'page checksum mismatch'
		WARNING in the log.
		"""
		self.verify_orioledb_page_checksum_base(corrupt=True)

	def test_verify_orioledb_page_corruption_compressed(self):
		"""
		Corrupting an on-disk page of a compressed table must produce a
		'page checksum mismatch' WARNING, exercising the compressed read path
		in read_page_from_disk.
		"""
		self.verify_orioledb_page_checksum_base(corrupt=True, compress=True)

	def test_verify_orioledb_compressed_checksums_clean(self):
		"""
		A compressed table mixing compressed and full-block (len == 1) pages
		must round-trip through disk with no checksum mismatch.
		"""
		self.verify_orioledb_page_checksum_base(corrupt=False, compress=True)

	def test_verify_orioledb_during_checkpoint(self):
		"""
		With the checkpointer parked inside our pkey tree via a stopevent,
		verify_orioledb must block on the gate (rather than spuriously
		emit "Tree is under checkpoint now") and only complete after the
		checkpoint releases the boundary.
		"""
		node = self.node
		node.append_conf('postgresql.conf',
		                 "orioledb.enable_stopevents = true\n")
		node.start()
		node.safe_psql(
		    'postgres', """
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE o_chkp (
				k int PRIMARY KEY,
				v int NOT NULL
			) USING orioledb;
			INSERT INTO o_chkp
				SELECT i, i FROM generate_series(1, 2000) i;
			CHECKPOINT;
			-- dirty pages so the next CHECKPOINT walks o_chkp_pkey
			UPDATE o_chkp SET v = v + 1;
		""")

		con_chkp = node.connect(autocommit=True)
		con_set = node.connect()

		# Park the next checkpointer inside o_chkp_pkey at first descent.
		con_set.execute("SELECT pg_stopevent_set('checkpoint_step',\n"
		                "'$.action == \"walkDownwards\" && "
		                "$.treeName == \"o_chkp_pkey\"');")

		t_chkp = ThreadQueryExecutor(con_chkp, "CHECKPOINT;")
		t_chkp.start()
		wait_checkpointer_stopevent(node)

		# Capture stderr from psql so any "Tree is under checkpoint now"
		# NOTICE would be visible if the wait failed to kick in.
		verify_proc = subprocess.Popen([
		    'psql', '-p',
		    str(node.port), '-h', node.host, '-d', 'postgres', '-At', '-c',
		    "SELECT * FROM verify_orioledb('o_chkp'::regclass);"
		],
		                               stdout=subprocess.PIPE,
		                               stderr=subprocess.PIPE,
		                               text=True)

		# Must block on the gate while the stopevent holds.
		time.sleep(0.5)
		self.assertIsNone(
		    verify_proc.poll(),
		    "verify_orioledb returned before checkpoint released")

		con_set.execute("SELECT pg_stopevent_reset('checkpoint_step');")
		t_chkp.join()
		stdout, stderr = verify_proc.communicate(timeout=10)

		self.assertNotIn(
		    "Tree is under checkpoint now", stderr,
		    f"verify_orioledb emitted spurious gate notice: {stderr!r}")

		con_chkp.close()
		con_set.close()

	def check_io_setup(self):
		node = self.node
		node.append_conf(
		    'postgresql.conf', "orioledb.enable_stopevents = true\n"
		    "orioledb.debug_disable_bgwriter = true\n"
		    "orioledb.main_buffers = 8MB\n")
		node.start()
		node.safe_psql(
		    "CREATE EXTENSION orioledb;\n"
		    "CREATE TABLE o_check_io (id int PRIMARY KEY, v text NOT NULL)"
		    " USING orioledb;\n"
		    "INSERT INTO o_check_io SELECT g, repeat('x', 400)"
		    " FROM generate_series(1, 2000) g;\n"
		    "CHECKPOINT;\n"
		    "UPDATE o_check_io SET v = v || 'y';\n")

	def check_io_park_eviction(self, ctrl, writer, condition):
		"""Start evicting the leaves, stop on the first one matching condition
		with its downlink IN_IO."""
		writer_pid = writer.pid
		ctrl.execute("SELECT pg_stopevent_set('after_evict_ionum_set',"
		             " '$.treeName == \"o_check_io_pkey\" && $.level == 0 &&"
		             "%s $pid == %d');" % (condition, writer_pid))
		write = ThreadQueryExecutor(
		    writer, "SELECT orioledb_evict_pages('o_check_io'::regclass, 0);")
		write.start()
		wait_stopevent(self.node, writer_pid)
		return write

	def check_io_wait(self, ctrl, checker_pid):
		deadline = time.time() + 30
		last_wait = None
		while time.time() < deadline:
			waiting = ctrl.execute(
			    "SELECT wait_event_type, wait_event FROM pg_stat_activity"
			    " WHERE pid = %d;" % checker_pid)
			if waiting:
				last_wait = waiting[0]
			if last_wait == ('LWLock', 'orioledb_btree_io'):
				return
			time.sleep(0.05)
		self.fail("B-tree check did not wait for page I/O; last wait was %s" %
		          (last_wait, ))

	def check_io_finish(self, ctrl, threads):
		ctrl.execute("SELECT pg_stopevent_reset('after_evict_ionum_set');")
		for t in threads:
			t.join(timeout=30)
		if any(t.is_alive() for t in threads):
			# Backends stuck on LWLocks ignore cancellation
			self.node.stop(['-m', 'immediate'])
			self.fail("B-tree check deadlocked with page eviction")
		for t in threads:
			t.join()

	def test_verify_orioledb_waits_for_page_io_without_parent_lock(self):
		"""The checker must not hold a page needed to finish its child I/O."""
		node = self.node
		self.check_io_setup()
		ctrl = node.connect()
		writer = node.connect()
		checker = node.connect()

		write = self.check_io_park_eviction(ctrl, writer, "")
		checker_pid = checker.pid
		check = ThreadQueryExecutor(
		    checker, "SELECT * FROM verify_orioledb('o_check_io'::regclass);")
		check.start()
		self.check_io_wait(ctrl, checker_pid)
		self.check_io_finish(ctrl, [write, check])

		writer.commit()
		checker.commit()
		self.assertTrue(
		    ctrl.execute(
		        "SELECT orioledb_tbl_check('o_check_io'::regclass, false);")[0]
		    [0])
		ctrl.close()
		writer.close()
		checker.close()

	def test_verify_orioledb_finds_item_after_merges_during_io(self):
		"""Merges remove the downlinks before the one the checker waits on,
		without a change of the parent's change count."""
		node = self.node
		self.check_io_setup()
		ctrl = node.connect()
		writer = node.connect()
		checker = node.connect()
		merger = node.connect()

		# A leaf right of the ones we are going to empty
		write = self.check_io_park_eviction(ctrl, writer,
		                                    "$.hikey.id > 1500 &&")

		# Make the leaves left of it sparse, so eviction merges them.  By the
		# index: a seq scan would wait for the leaf being evicted.
		ctrl.execute("SET enable_seqscan = off;")
		ctrl.execute("DELETE FROM o_check_io WHERE id <= 1200;")
		ctrl.commit()

		checker_pid = checker.pid
		check = ThreadQueryExecutor(
		    checker, "SELECT * FROM verify_orioledb('o_check_io'::regclass);")
		check.start()
		self.check_io_wait(ctrl, checker_pid)

		merger.execute("SET orioledb.trace_stopevents = true;")
		with open(node.pg_log_file, errors='replace') as f:
			log_start = len(f.read())
		merge = ThreadQueryExecutor(
		    merger, "SELECT orioledb_evict_pages('o_check_io'::regclass, 0);")
		merge.start()
		merge.join(timeout=30)
		if merge.is_alive():
			self.check_io_finish(ctrl, [merge, write, check])
		with open(node.pg_log_file, errors='replace') as f:
			merges = f.read()[log_start:].count(
			    'stop event "merge_after_target_unlock"')
		self.assertGreater(merges, 0, "no leaves were merged during the wait")

		self.check_io_finish(ctrl, [write, check])
		self.assertEqual(check.join(), [])

		writer.commit()
		checker.commit()
		self.assertTrue(
		    ctrl.execute(
		        "SELECT orioledb_tbl_check('o_check_io'::regclass, false);")[0]
		    [0])
		ctrl.close()
		writer.close()
		checker.close()
		merger.commit()
		merger.close()
