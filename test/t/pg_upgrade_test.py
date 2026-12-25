#!/usr/bin/env python3
# coding: utf-8

import os
import shutil
import struct
import subprocess
import tempfile
import unittest

from testgres.utils import get_pg_config

from .base_test import BaseTest
from .checkpoint_version_test import (BINARY_VERSION_OFFSET,
                                      patch_checkpoint_version)


@unittest.skipUnless(BaseTest.extension_installed('pg_upgrade_orioledb'),
                     "pg_upgrade doesn't support extension modules")
class PgUpgradeTest(BaseTest):
	"""
	Same-major pg_upgrade of an OrioleDB cluster in every transfer mode.
	pg_upgrade loads pg_upgrade_orioledb, which moves orioledb_data and
	orioledb_undo into the new cluster.  Cross-major upgrades are covered by
	ci/pg_upgrade.sh.
	"""

	def setUp(self):
		super().setUp()
		self.node.start()
		self.node.safe_psql("""
			CREATE EXTENSION orioledb;

			CREATE TABLE o_test (
				id int PRIMARY KEY,
				val text,
				big text
			) USING orioledb;
			CREATE INDEX o_test_val_idx ON o_test (val);
			CREATE INDEX o_test_expr_idx ON o_test ((val || '_x'))
				WHERE id > 5;
			INSERT INTO o_test
				SELECT i, 'v_' || i,
					   CASE WHEN i % 100 = 0 THEN repeat(md5(i::text), 1000) END
				FROM generate_series(1, 5000) i;
			DELETE FROM o_test WHERE id % 7 = 0;
			UPDATE o_test SET val = val || '_u' WHERE id % 5 = 0;

			CREATE TABLE heap_test (id int PRIMARY KEY, val text) USING heap;
			INSERT INTO heap_test SELECT i, 'h_' || i
				FROM generate_series(1, 100) i;
		""")

	def snapshot(self, node):
		return node.execute("""
			SELECT
				(SELECT md5(string_agg(id || ':' || val || ':' ||
									   coalesce(md5(big), ''), ','
									   ORDER BY id)) FROM o_test),
				(SELECT count(*) FROM o_test WHERE big IS NOT NULL),
				(SELECT md5(string_agg(id || ':' || val, ',' ORDER BY id))
				 FROM heap_test);
		""")

	def index_lookups(self, node):
		return node.execute("""
			SET enable_seqscan = off;
			SELECT
				(SELECT id FROM o_test WHERE val = 'v_42'),
				(SELECT id FROM o_test WHERE val || '_x' = 'v_43_x');
		""")

	def pg_upgrade(self, old, new, mode, check=False, module=True):
		bindir = get_pg_config()["BINDIR"]
		cmd = [
		    os.path.join(bindir, 'pg_upgrade'), '-b', bindir, '-B', bindir,
		    '-d', old.data_dir, '-D', new.data_dir, '-p',
		    str(old.port), '-P',
		    str(new.port), f'--{mode}', '--socketdir', self.socketdir
		]
		if module:
			cmd += ['-e', 'pg_upgrade_orioledb']
		if check:
			cmd.append('--check')
		return subprocess.run(cmd,
		                      cwd=new.base_dir,
		                      stdout=subprocess.PIPE,
		                      stderr=subprocess.STDOUT,
		                      text=True)

	def upgrade(self, mode):
		old = self.node
		expected = self.snapshot(old)
		lookups = self.index_lookups(old)
		old.stop()

		new = self.initNode(self.getBasePort() + 1, 'new_tgsn')
		# tearDown stops and cleans up restoredNode
		self.restoredNode = new

		with tempfile.TemporaryDirectory() as self.socketdir:
			res = self.pg_upgrade(old, new, mode, check=True)
			unsupported = ('not supported' in res.stdout
			               or 'Unrecognized' in res.stdout)
			if res.returncode != 0 and unsupported:
				self.skipTest(f"--{mode} is not supported here")
			self.assertEqual(res.returncode, 0, res.stdout)
			self.assertIn('Checking extension library "pg_upgrade_orioledb"',
			              res.stdout)
			# The module claims the OrioleDB directories
			self.assertRegex(
			    res.stdout,
			    r'Checking for unknown directories in the old cluster +ok')

			res = self.pg_upgrade(old, new, mode)
			self.assertEqual(res.returncode, 0, res.stdout)
			self.assertIn(
			    'Transferring files of extension library "pg_upgrade_orioledb"',
			    res.stdout)
			self.assertIn('Finishing extension library "pg_upgrade_orioledb"',
			              res.stdout)

		new.start()
		self.assertEqual(self.snapshot(new), expected)
		self.assertEqual(self.index_lookups(new), lookups)
		self.assertTrue(
		    new.execute("SELECT orioledb_tbl_check('o_test'::regclass)")[0][0])

		# The upgraded cluster keeps working, including crash recovery
		new.safe_psql("""
			INSERT INTO o_test SELECT i, 'n_' || i, NULL
				FROM generate_series(10001, 11000) i;
			CHECKPOINT;
			UPDATE o_test SET val = val || '_r' WHERE id > 10500;
		""")
		new.stop(['-m', 'immediate'])
		new.start()
		self.assertEqual(
		    new.execute("SELECT count(*) FROM o_test WHERE id > 10000"),
		    [(1000, )])
		self.assertEqual(
		    new.execute(
		        "SELECT count(*) FROM o_test WHERE right(val, 2) = '_r'"),
		    [(500, )])
		self.assertTrue(
		    new.execute("SELECT orioledb_tbl_check('o_test'::regclass)")[0][0])
		return old, new

	@staticmethod
	def same_file(path1, path2):
		return os.stat(path1).st_ino == os.stat(path2).st_ino

	def test_copy(self):
		old, new = self.upgrade('copy')
		control = os.path.join('orioledb_data', 'control')
		self.assertFalse(
		    self.same_file(os.path.join(old.data_dir, control),
		                   os.path.join(new.data_dir, control)))

	def test_link(self):
		datoid = self.node.execute(
		    "SELECT oid FROM pg_database WHERE datname = current_database()"
		)[0][0]
		db_dir = os.path.join('orioledb_data', str(datoid))

		old, new = self.upgrade('link')
		# pg_upgrade disables the old cluster, whose files now are the new one's
		self.assertTrue(
		    os.path.exists(
		        os.path.join(old.data_dir, 'global', 'pg_control.old')))
		linked = [
		    name for name in os.listdir(os.path.join(old.data_dir, db_dir))
		    if os.path.exists(os.path.join(new.data_dir, db_dir, name))
		    and self.same_file(os.path.join(old.data_dir, db_dir, name),
		                       os.path.join(new.data_dir, db_dir, name))
		]
		self.assertNotEqual(linked, [])

	def test_clone(self):
		self.upgrade('clone')

	def test_copy_file_range(self):
		if self.get_pg_version() < 17:
			self.skipTest("--copy-file-range requires PostgreSQL 17")
		self.upgrade('copy-file-range')

	def test_swap(self):
		if self.get_pg_version() < 18:
			self.skipTest("--swap requires PostgreSQL 18")
		old, new = self.upgrade('swap')
		self.assertFalse(
		    os.path.exists(os.path.join(old.data_dir, 'orioledb_data')))

	def move_undo_out(self):
		"""Turn orioledb_undo into a symlink to a directory elsewhere."""
		self.node.stop()
		target = tempfile.mkdtemp(prefix='orioledb_undo_')
		self.addCleanup(shutil.rmtree, target, True)
		target = os.path.join(target, 'undo')
		undo = os.path.join(self.node.data_dir, 'orioledb_undo')
		shutil.move(undo, target)
		os.symlink(target, undo)
		self.node.start()
		return target

	def test_symlinked_undo_copy(self):
		self.move_undo_out()
		old, new = self.upgrade('copy')
		undo = os.path.join(new.data_dir, 'orioledb_undo')
		self.assertFalse(os.path.islink(undo))
		self.assertTrue(os.path.isdir(undo))

	def test_symlinked_undo_link(self):
		target = self.move_undo_out()
		old, new = self.upgrade('link')
		undo = os.path.join(new.data_dir, 'orioledb_undo')
		self.assertTrue(os.path.islink(undo))
		self.assertEqual(os.path.realpath(undo), os.path.realpath(target))

	def test_checkpoint_version_too_new(self):
		# A stopped old cluster would be started and stopped by pg_upgrade,
		# and the shutdown checkpoint would rewrite the control file before
		# the check.  A live check leaves the running old cluster alone, so
		# patch the control file under it, with no checkpoint in between.
		old = self.node
		old.safe_psql("ALTER SYSTEM SET checkpoint_timeout = '1d';")
		old.safe_psql("SELECT pg_reload_conf();")
		old.safe_psql("CHECKPOINT;")
		control = os.path.join(old.data_dir, 'orioledb_data', 'control')
		with open(control, 'rb') as f:
			binary_version = struct.unpack_from('<I', f.read(),
			                                    BINARY_VERSION_OFFSET)[0]
		patch_checkpoint_version(control, (binary_version >> 16) + 1)

		new = self.initNode(self.getBasePort() + 1, 'new_tgsn')
		self.restoredNode = new
		with tempfile.TemporaryDirectory() as self.socketdir:
			res = self.pg_upgrade(old, new, 'copy', check=True)
		self.assertNotEqual(res.returncode, 0, res.stdout)
		self.assertIn('checkpoint version', res.stdout)

	def test_old_extension_version(self):
		# orioledb_upgrade_refresh() appeared in 1.8
		self.node.safe_psql("CREATE DATABASE old_ext;")
		self.node.safe_psql("CREATE EXTENSION orioledb VERSION '1.7';",
		                    dbname='old_ext')
		self.upgrade('copy')

	def test_database_without_plpgsql(self):
		old = self.node
		old.safe_psql("CREATE DATABASE no_plpgsql;")
		old.safe_psql("DROP EXTENSION plpgsql;", dbname='no_plpgsql')
		old.stop()

		new = self.initNode(self.getBasePort() + 1, 'new_tgsn')
		self.restoredNode = new
		new.start()
		# pg_upgrade recreates databases from the new cluster's template0.
		new.safe_psql("ALTER DATABASE template0 ALLOW_CONNECTIONS true;")
		new.safe_psql("DROP EXTENSION plpgsql;", dbname='template0')
		new.safe_psql("ALTER DATABASE template0 ALLOW_CONNECTIONS false;")
		new.stop()

		with tempfile.TemporaryDirectory() as self.socketdir:
			res = self.pg_upgrade(old, new, 'copy')
			self.assertEqual(res.returncode, 0, res.stdout)
			self.assertNotIn('could not refresh OrioleDB expressions', res.stdout)

		new.start()
		self.assertEqual(new.execute(
		    "SELECT extname FROM pg_extension WHERE extname = 'plpgsql';",
		    dbname='no_plpgsql'), [])

	def test_check_without_module(self):
		# A forgotten -e leaves the OrioleDB files behind, so pg_upgrade warns
		old = self.node
		old.stop()
		new = self.initNode(self.getBasePort() + 1, 'new_tgsn')
		self.restoredNode = new
		with tempfile.TemporaryDirectory() as self.socketdir:
			res = self.pg_upgrade(old, new, 'copy', check=True, module=False)
		self.assertEqual(res.returncode, 0, res.stdout)
		self.assertRegex(
		    res.stdout,
		    r'Checking for unknown directories in the old cluster +warning')
		for name in ('orioledb_data', 'orioledb_undo'):
			self.assertIn(os.path.join(old.data_dir, name), res.stdout)
