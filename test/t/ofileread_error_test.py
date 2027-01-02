#!/usr/bin/env python3
# coding: utf-8

import glob
import os
import time

from testgres.enums import NodeStatus

from .base_test import BaseTest
from .base_test import ThreadQueryExecutor
from .base_test import wait_checkpointer_stopevent


class OFileReadErrorTest(BaseTest):
	"""
	OFileRead() returns -1 when a read fails.  These tests make one read of a
	checkpoint .tmp file fail and check that the caller reports it.  Each test
	replaces the file with a directory of the same name, which
	PathNameOpenFile() still opens read-only and read() rejects with EISDIR.
	"""

	def prepare(self, compress=False, checkpoints=1):
		node = self.node
		node.append_conf(
		    'postgresql.conf', "orioledb.enable_stopevents = true\n"
		    "checkpoint_timeout = 1d\n")
		node.start()
		node.safe_psql("CREATE EXTENSION orioledb;")
		node.safe_psql(
		    "CREATE TABLE o_test (id int PRIMARY KEY, v text) USING orioledb%s;"
		    % (" WITH (compress = 1)" if compress else ""))
		node.safe_psql("INSERT INTO o_test SELECT g, repeat(md5(g::text), 8) "
		               "FROM generate_series(1, 20000) g;")
		for i in range(checkpoints):
			node.safe_psql("CHECKPOINT;")
			node.safe_psql(
			    "UPDATE o_test SET v = repeat(md5((id + %d)::text), 12);" % i)

	def db_dir(self):
		node = self.node
		datoid = node.execute(
		    "SELECT oid FROM pg_database WHERE datname = current_database();"
		)[0][0]
		return os.path.join(node.data_dir, 'orioledb_data', str(datoid))

	def rel_files(self, ext):
		relnodes = self.node.execute(
		    "SELECT relfilenode FROM pg_class WHERE relname IN ('o_test', 'o_test_pkey');"
		)
		files = []
		for (relnode, ) in relnodes:
			files += glob.glob(
			    os.path.join(self.db_dir(), '%d-*.%s' % (relnode, ext)))
		self.assertTrue(files)
		return sorted(files)

	def skip_unless_directory_has_size(self):
		"""
		The checkpointer reports a failed read of a .tmp file only when what it
		read differs from FileSize() of the file, and for the directory that
		replaces it FileSize() is whatever lseek(SEEK_END) gives for a
		directory on this filesystem: a large value on ext4.  Where it is 0,
		the failed first read cannot be told from an empty file, and there is
		nothing to test.
		"""
		probe = os.path.join(self.db_dir(), 'ofileread_error_probe')
		os.mkdir(probe)
		try:
			fd = os.open(probe, os.O_RDONLY)
			try:
				size = os.lseek(fd, 0, os.SEEK_END)
			finally:
				os.close(fd)
		except OSError:
			size = -1
		finally:
			os.rmdir(probe)
		if size == 0:
			self.skipTest("lseek(SEEK_END) of a directory gives 0 here")

	def make_unreadable(self, files):
		for f in files:
			os.rename(f, f + '.saved')
			os.mkdir(f)

	def restore(self, files):
		for f in files:
			os.rmdir(f)
			os.rename(f + '.saved', f)

	def wait_stopped(self):
		deadline = time.time() + 60
		while self.node.status() == NodeStatus.Running and time.time(
		) < deadline:
			time.sleep(0.1)
		self.assertNotEqual(self.node.status(), NodeStatus.Running)
		# Before testgres 1.18, start() trusts the node's own is_started flag,
		# which a server that stopped by itself leaves set.  From 1.18 on it
		# is a read-only property.
		try:
			self.node.is_started = False
		except AttributeError:
			pass

	def log_text(self):
		with open(self.node.pg_log_file) as f:
			return f.read()

	def check_data(self):
		node = self.node
		node.start()
		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_test;")[0][0], 20000)
		self.assertTrue(
		    node.execute(
		        "SELECT orioledb_tbl_check('o_test'::regclass, true);")[0][0])
		node.stop()

	def post_process_read_error(self, compress):
		"""
		The checkpoint's post-processing reads the .tmp file the checkpoint
		has just finished: try_to_punch_holes() for a tree that is not
		compressed (orioledb.use_sparse_files is on in these tests), and
		add_free_extents_from_tmp() for a compressed one.  The checkpointer is
		held before it gets there, so the file can be swapped in between.
		"""
		node = self.node
		self.prepare(compress=compress)
		self.skip_unless_directory_has_size()
		con1 = node.connect()
		con2 = node.connect()
		con2.execute(
		    "SELECT pg_stopevent_set('checkpoint_before_post_process', 'true');"
		)
		t1 = ThreadQueryExecutor(con1, "CHECKPOINT;")
		t1.start()
		wait_checkpointer_stopevent(node)
		files = self.rel_files('tmp')
		self.make_unreadable(files)
		con2.execute(
		    "SELECT pg_stopevent_reset('checkpoint_before_post_process');")
		try:
			t1.join()
		except Exception:
			pass
		self.wait_stopped()
		self.assertRegex(
		    self.log_text(),
		    r"FATAL: .*could not read data from checkpoint tmp file: .*\.tmp 0 \d+: Is a directory"
		)
		self.restore(files)
		self.check_data()

	def test_punch_holes_read_error(self):
		self.post_process_read_error(compress=False)

	def test_free_extents_read_error(self):
		self.post_process_read_error(compress=True)

	def test_finalize_map_read_error(self):
		"""
		finalize_chkp_map() appends the .tmp files of earlier checkpoints to
		the map file it writes.  The updates here are small, so the tree keeps
		taking blocks from its current free-block buffer and does not open the
		newest .tmp file.  Only finalize_chkp_map() of the next checkpoint
		reads it.
		"""
		node = self.node
		self.prepare(checkpoints=1)
		node.safe_psql("CHECKPOINT;")
		node.safe_psql("UPDATE o_test SET v = v || 'a' WHERE id <= 10;")
		node.safe_psql("CHECKPOINT;")
		node.safe_psql("UPDATE o_test SET v = v || 'b' WHERE id <= 10;")
		files = sorted(
		    self.rel_files('tmp'),
		    key=lambda f: int(os.path.basename(f).split('-')[1].split('.')[0]
		                      ))[-1:]
		self.make_unreadable(files)
		try:
			node.safe_psql("CHECKPOINT;")
		except Exception:
			pass
		self.wait_stopped()
		self.assertRegex(
		    self.log_text(),
		    r"FATAL: .*could not read data for finalize checkpoint map .*\.tmp: Is a directory"
		)
		self.restore(files)
		self.check_data()

	def test_tbl_check_read_error(self):
		"""
		orioledb_tbl_check() reads the free extents back from the .tmp files.
		A read error there is reported and the check goes on.
		"""
		node = self.node
		self.prepare(checkpoints=3)
		node.safe_psql("CHECKPOINT;")
		files = self.rel_files('tmp')
		self.make_unreadable(files)
		con = node.connect()
		con.execute("SELECT orioledb_tbl_check('o_test'::regclass, true);")
		notices = ''.join(con.connection.notices)
		self.assertRegex(notices,
		                 r"could not read map file .*\.tmp: Is a directory")
		con.close()
		self.assertEqual(node.status(), NodeStatus.Running)
		self.restore(files)
		node.stop()
		self.check_data()
