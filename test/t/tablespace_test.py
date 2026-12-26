#!/usr/bin/env python3
# coding: utf-8
"""
An OrioleDB table in a non-default tablespace must keep its primary key tree
in that tablespace.
A large insert forces the PK tree to be backed on disk.
Check that primary key tree is kept in the same non default tablespace
and is properly resolved.
Before the fix its tablespace defaulted to the database
default and the backend died with
"could not open data file orioledb_data/<db>/<relnode>: No such file or directory".
"""

import os
import shutil
import tempfile

from .base_test import BaseTest


class TablespaceTest(BaseTest):

	def test_primary_tree_follows_table_tablespace(self):
		tbsp_dir = tempfile.mkdtemp(prefix='oriole_tbsp_')
		self.addCleanup(shutil.rmtree, tbsp_dir, ignore_errors=True)

		node = self.node
		# Small pool so insert overflows it and forces the PK tree onto disk.
		node.append_conf('postgresql.conf', "orioledb.main_buffers = 8MB\n")
		node.start()

		node.safe_psql('postgres', "CREATE EXTENSION orioledb;")
		node.safe_psql('postgres',
		               f"CREATE TABLESPACE ots LOCATION '{tbsp_dir}';")
		node.safe_psql(
		    'postgres', """
			CREATE TABLE o_ts (k int PRIMARY KEY, v text NOT NULL)
				USING orioledb TABLESPACE ots;
		""")
		node.safe_psql(
		    'postgres', """
			INSERT INTO o_ts
				SELECT i, repeat('x', 2000) FROM generate_series(1, 20000) i;
		""")

		self.assertEqual(
		    node.execute('postgres', "SELECT count(*) FROM o_ts;")[0][0],
		    20000)
		node.stop()

	def test_secondary_index_survives_table_tablespace_move(self):
		"""
		ALTER TABLE ... SET TABLESPACE moves only the table's own storage;
		a secondary index keeps its own tablespace and must keep working.
		The move rewrites the table under a new relnode, so the index is
		rebuilt -- but it must be rebuilt in the tablespace it still lives in
		instead of being unlinked and left behind, which made even a plain
		count(*) fail with "could not open file ...".
		"""
		ts1_dir = tempfile.mkdtemp(prefix='oriole_ts1_')
		ts2_dir = tempfile.mkdtemp(prefix='oriole_ts2_')
		self.addCleanup(shutil.rmtree, ts1_dir, ignore_errors=True)
		self.addCleanup(shutil.rmtree, ts2_dir, ignore_errors=True)

		node = self.node
		node.start()

		node.safe_psql('postgres',
		               f"CREATE TABLESPACE ots1 LOCATION '{ts1_dir}';")
		node.safe_psql('postgres',
		               f"CREATE TABLESPACE ots2 LOCATION '{ts2_dir}';")
		# The database itself lives in ots1, so the table and its index both
		# default to ots1 and only the table is moved away.
		node.safe_psql('postgres',
		               "CREATE DATABASE ts_move_db TABLESPACE ots1;")
		node.safe_psql('ts_move_db', "CREATE EXTENSION orioledb;")
		node.safe_psql(
		    'ts_move_db', """
			CREATE TABLE test_tbl (id int, val int, data text) USING orioledb;
			CREATE INDEX test_tbl_data_idx ON test_tbl (data);
			INSERT INTO test_tbl
				SELECT x, 2 * x, 'test' || x FROM generate_series(1, 1000) x;
		""")
		node.safe_psql('ts_move_db', "CHECKPOINT;")

		node.safe_psql('ts_move_db',
		               "ALTER TABLE test_tbl SET TABLESPACE ots2;")

		self.assertEqual(
		    node.execute('ts_move_db', "SELECT count(*) FROM test_tbl;")[0][0],
		    1000)
		with node.connect('ts_move_db') as con:
			con.execute("SET enable_seqscan = off;")
			self.assertEqual(
			    con.execute("SELECT count(*) FROM test_tbl "
			                "WHERE data = 'test500';")[0][0], 1)

		# The rebuilt index must also survive a checkpoint and a restart.
		node.safe_psql('ts_move_db', "CHECKPOINT;")
		node.restart()

		self.assertEqual(
		    node.execute('ts_move_db', "SELECT count(*) FROM test_tbl;")[0][0],
		    1000)
		with node.connect('ts_move_db') as con:
			con.execute("SET enable_seqscan = off;")
			self.assertEqual(
			    con.execute("SELECT count(*) FROM test_tbl "
			                "WHERE data = 'test500';")[0][0], 1)
		node.stop()

	def test_secondary_index_in_own_tablespace_survives_table_move(self):
		"""
		The index's own tablespace is the one it must be rebuilt in, which is
		not necessarily either side of the table's move.  Here the table goes
		ots1 -> pg_default while the index stays pinned to ots2.
		"""
		ts1_dir = tempfile.mkdtemp(prefix='oriole_ts1_')
		ts2_dir = tempfile.mkdtemp(prefix='oriole_ts2_')
		self.addCleanup(shutil.rmtree, ts1_dir, ignore_errors=True)
		self.addCleanup(shutil.rmtree, ts2_dir, ignore_errors=True)

		node = self.node
		node.start()

		node.safe_psql('postgres',
		               f"CREATE TABLESPACE ots1 LOCATION '{ts1_dir}';")
		node.safe_psql('postgres',
		               f"CREATE TABLESPACE ots2 LOCATION '{ts2_dir}';")
		node.safe_psql('postgres', "CREATE EXTENSION orioledb;")
		node.safe_psql(
		    'postgres', """
			CREATE TABLE t_split (id int, data text)
				USING orioledb TABLESPACE ots1;
			CREATE INDEX t_split_data_idx ON t_split (data) TABLESPACE ots2;
			INSERT INTO t_split
				SELECT x, 'w' || x FROM generate_series(1, 500) x;
		""")
		node.safe_psql('postgres', "CHECKPOINT;")

		node.safe_psql('postgres',
		               "ALTER TABLE t_split SET TABLESPACE pg_default;")

		# The index stayed in ots2 and must still resolve rows there.
		self.assertEqual(
		    node.execute(
		        'postgres', """
			SELECT ts.spcname FROM pg_class c
				JOIN pg_tablespace ts ON ts.oid = c.reltablespace
				WHERE c.relname = 't_split_data_idx';
		""")[0][0], 'ots2')
		with node.connect('postgres') as con:
			con.execute("SET enable_seqscan = off;")
			self.assertEqual(
			    con.execute("SELECT count(*) FROM t_split "
			                "WHERE data = 'w250';")[0][0], 1)

		node.safe_psql('postgres', "CHECKPOINT;")
		node.restart()

		with node.connect('postgres') as con:
			con.execute("SET enable_seqscan = off;")
			self.assertEqual(
			    con.execute("SELECT count(*) FROM t_split "
			                "WHERE data = 'w250';")[0][0], 1)
		self.assertEqual(
		    node.execute('postgres', "SELECT count(*) FROM t_split;")[0][0],
		    500)
		node.stop()

	def test_rolled_back_tablespace_drop(self):
		tbsp_dir = tempfile.mkdtemp(prefix='oriole_relnode_abort_')
		self.addCleanup(shutil.rmtree, tbsp_dir, ignore_errors=True)

		node = self.node
		node.start()

		node.safe_psql('postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;")
		node.safe_psql('postgres',
		               f"CREATE TABLESPACE ots LOCATION '{tbsp_dir}';")

		con = node.connect()
		con.execute("""
			CREATE TABLE o_rolled_back (k int PRIMARY KEY)
				USING orioledb TABLESPACE ots;
		""")
		self.assertGreater(self._count_files(tbsp_dir), 0,
		                   "CREATE TABLE must create relfilenode files")

		con.rollback()
		con.close()

		node.safe_psql('postgres', "DROP TABLESPACE ots;")
		node.stop()

	def test_startup_skips_tablespace_without_version_directory(self):
		"""
		Replaying a DROP TABLESPACE can leave its pg_tblspc entry behind
		without the version directory inside (PostgreSQL's
		033_replay_tsp_drops does it on a standby).  PostgreSQL itself only
		logs that and goes on; the startup cleanup of old OrioleDB files
		must skip such a tablespace too instead of failing the startup
		process with "could not stat file".
		"""
		ext_dir = tempfile.mkdtemp(prefix='oriole_ts_ext_')
		self.addCleanup(shutil.rmtree, ext_dir, ignore_errors=True)

		node = self.node
		node.append_conf('postgresql.conf',
		                 "allow_in_place_tablespaces = on\n")
		node.start()
		node.safe_psql('postgres', "CREATE EXTENSION orioledb;")
		node.safe_psql('postgres', "CREATE TABLESPACE in_place LOCATION '';")
		node.safe_psql('postgres',
		               f"CREATE TABLESPACE external LOCATION '{ext_dir}';")
		node.safe_psql(
		    'postgres', """
			CREATE TABLE o_test (id int PRIMARY KEY) USING orioledb;
			INSERT INTO o_test SELECT generate_series(1, 100);
		""")
		version_dir = node.execute(
		    'postgres',
		    "SELECT 'PG_' || current_setting('server_version_num')::int / 10000"
		    " || '_' || catalog_version_no FROM pg_control_system();")[0][0]
		oids = node.execute(
		    'postgres', "SELECT oid FROM pg_tablespace "
		    "WHERE spcname IN ('in_place', 'external');")
		node.safe_psql('postgres', "CHECKPOINT;")
		node.stop(['-m', 'immediate'])

		for (oid, ) in oids:
			shutil.rmtree(
			    os.path.join(node.data_dir, 'pg_tblspc', str(oid),
			                 version_dir))

		node.start()
		self.assertEqual(
		    node.execute('postgres', "SELECT count(*) FROM o_test;")[0][0],
		    100)
		node.stop()

	def test_standby_replays_table_of_dropped_tablespace_again(self):
		"""
		A standby that restarts replays its WAL again from the last
		restartpoint.  A tablespace that WAL has dropped is already gone by
		then, and the replay of a table in it must take the table's files
		for removed ones instead of failing to resolve the tablespace.
		"""
		node = self.node
		node.append_conf('postgresql.conf',
		                 "allow_in_place_tablespaces = on\n")
		node.start()
		node.safe_psql('postgres', "CREATE EXTENSION orioledb;")
		node.safe_psql(
		    'postgres', """
			CREATE TABLE o_keep (id int PRIMARY KEY) USING orioledb;
			INSERT INTO o_keep SELECT generate_series(1, 100);
		""")

		with self.getReplica() as replica:
			replica.start()
			node.safe_psql('postgres', "CREATE TABLESPACE ots LOCATION '';")
			node.safe_psql(
			    'postgres', """
				CREATE TABLE o_ts (id int PRIMARY KEY, val text)
					USING orioledb TABLESPACE ots;
				CREATE INDEX o_ts_val ON o_ts (val);
			""")
			node.safe_psql('postgres', "CHECKPOINT;")
			self.catchup_orioledb(replica)
			# the restartpoint the standby starts from again
			replica.safe_psql('postgres', "CHECKPOINT;")

			node.safe_psql(
			    'postgres', """
				INSERT INTO o_ts
					SELECT i, 'v' || i FROM generate_series(1, 1000) i;
			""")
			node.safe_psql('postgres', "UPDATE o_ts SET val = val || 'x';")
			node.safe_psql('postgres', "DROP TABLE o_ts;")
			node.safe_psql('postgres', "DROP TABLESPACE ots;")
			node.safe_psql('postgres', "INSERT INTO o_keep VALUES (101);")
			self.catchup_orioledb(replica)

			replica.stop(['-m', 'immediate'])
			replica.start()
			self.catchup_orioledb(replica)
			self.assertEqual(
			    replica.execute('postgres',
			                    "SELECT count(*) FROM o_keep;")[0][0], 101)
			replica.stop()
		node.stop()

	def _count_files(self, tbsp_dir):
		"""Count regular files under tbsp_dir (recursive)."""
		n = 0
		for _dirpath, _dirnames, filenames in os.walk(tbsp_dir):
			n += len(filenames)
		return n

	def test_savepoint_rollback_cleans_relfilenode_in_tablespace(self):
		tbsp_dir = tempfile.mkdtemp(prefix='oriole_relnode_svp_')
		self.addCleanup(shutil.rmtree, tbsp_dir, ignore_errors=True)

		node = self.node
		node.start()

		node.safe_psql('postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;")
		node.safe_psql('postgres',
		               f"CREATE TABLESPACE ots LOCATION '{tbsp_dir}';")

		con = node.connect()
		con.execute("SAVEPOINT sp;")
		con.execute("""
			CREATE TABLE o_svp_rolled_back (k int PRIMARY KEY)
				USING orioledb TABLESPACE ots;
		""")
		self.assertGreater(self._count_files(tbsp_dir), 0,
		                   "CREATE TABLE must create relfilenode files")

		con.execute("ROLLBACK TO sp;")
		con.commit()
		con.close()

		node.safe_psql('postgres', "DROP TABLESPACE ots;")
		node.stop()

	def test_truncate_rollback_cleans_relfilenode_in_tablespace(self):
		tbsp_dir = tempfile.mkdtemp(prefix='oriole_relnode_trunc_')
		self.addCleanup(shutil.rmtree, tbsp_dir, ignore_errors=True)

		node = self.node
		node.start()

		node.safe_psql('postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;")
		node.safe_psql('postgres',
		               f"CREATE TABLESPACE ots LOCATION '{tbsp_dir}';")
		node.safe_psql(
		    'postgres', """
				CREATE TABLE o_trunc_target (k int PRIMARY KEY)
					USING orioledb TABLESPACE ots;
				INSERT INTO o_trunc_target VALUES (1);
		""")

		before = self._count_files(tbsp_dir)

		con = node.connect()
		con.execute("TRUNCATE o_trunc_target;")
		self.assertGreater(self._count_files(tbsp_dir), before,
		                   "TRUNCATE must create new relfilenode files")

		con.rollback()
		con.close()

		self.assertEqual(
		    node.execute('postgres', "SELECT * FROM o_trunc_target;")[0][0], 1)

		node.safe_psql('postgres', "DROP TABLE o_trunc_target;")
		node.safe_psql('postgres', "DROP TABLESPACE ots;")
		node.stop()
