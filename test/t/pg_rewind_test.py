import copy
from itertools import chain
from collections import Counter
import os
from shutil import rmtree
import subprocess
from tempfile import mkdtemp
from typing import List
from unittest import result
import unittest
import testgres
from testgres.defaults import default_dbname
from testgres.utils import file_tail, get_bin_path, options_string
from testgres.consts import PG_AUTO_CONF_FILE
from testgres.enums import NodeStatus
from sys import platform

from .base_test import BaseTest, generate_string
from .pg_rewind_base import PgRewindBase


class PgRewindTest(PgRewindBase):

	def test_pg_rewind_remove_rows(self):
		with self.node as master:
			self.enable_archive(master)
			master.start()

			with self.getReplica() as replica:
				master.safe_psql("""
					CREATE EXTENSION orioledb;
					CREATE TABLE test_table (
						x integer,
						y integer DEFAULT 1
					) USING orioledb;
					CREATE INDEX test_table_ix1 ON test_table (y);
					INSERT INTO test_table (x)
						SELECT id FROM generate_series(1, 100) id;
					select * from
						pg_create_physical_replication_slot('replica');
				""")
				replica.append_conf(primary_slot_name='replica')
				replica.start()
				master.safe_psql("""INSERT INTO test_table (x, y)
										SELECT id, 2 FROM
											generate_series(1, 100) id;""")
				master.safe_psql("CHECKPOINT")
				self.catchup_orioledb(replica)
				self.assertEqual(
				    replica.execute("SELECT COUNT(*) FROM test_table")[0][0],
				    200)
				replica.promote()
				replica.safe_psql("CHECKPOINT;")
				master.safe_psql("""INSERT INTO test_table (x, y)
										SELECT id, 3 FROM
											generate_series(1, 100) id;""")
				self.assertEqual(
				    master.execute("SELECT COUNT(*) FROM test_table")[0][0],
				    300)
				self.assertEqual(
				    replica.execute("SELECT COUNT(*) FROM test_table")[0][0],
				    200)

				master_slot = 'origin'
				replica.safe_psql(f"""
					select
						pg_create_physical_replication_slot('{master_slot}');
				""")
				primary_conninfo = {
				    "host": replica.host,
				    "port": replica.port,
				    "gssencmode": 'disable',
				    "target_session_attrs": 'any'
				}
				self.pg_rewind_master(master, replica.port, master_slot)
				self.start_master_as_standby(master, replica, primary_conninfo,
				                             master_slot)
				self.assertEqual(
				    master.execute("SELECT COUNT(*) FROM test_table")[0][0],
				    200)

	def test_pg_rewind_apply_new_rows(self):
		with self.node as master:
			self.enable_archive(master)
			master.start()

			with self.getReplica() as replica:
				master.safe_psql("""
					CREATE EXTENSION orioledb;
					CREATE TABLE test_table (
						x integer NOT NULL PRIMARY KEY,
						y integer
					) USING orioledb;
					CREATE INDEX test_table_ix1 ON test_table (y);
					INSERT INTO test_table (x, y)
						SELECT id, 1 FROM generate_series(1, 2) id;
					select * from
						pg_create_physical_replication_slot('replica');
				""")

				replica.append_conf(primary_slot_name='replica')
				replica.start()
				master.safe_psql("""INSERT INTO test_table (x, y)
					SELECT id, 2 FROM generate_series(3, 4) id""")
				master.safe_psql("CHECKPOINT")
				self.catchup_orioledb(replica)
				self.assertEqual(
				    replica.execute("SELECT COUNT(*) FROM test_table")[0][0],
				    4)
				replica.promote()
				replica.safe_psql("CHECKPOINT;")
				master.safe_psql("""INSERT INTO test_table (x, y)
					SELECT id, 3 FROM generate_series(5, 8) id""")
				master.safe_psql("""INSERT INTO test_table (x, y)
					VALUES (10, 3)""")
				master.safe_psql("""UPDATE test_table SET y = 5 WHERE x < 4""")
				master.safe_psql("""DELETE FROM test_table WHERE x < 2""")
				replica.safe_psql("""INSERT INTO test_table (x, y)
					SELECT id, 4 FROM generate_series(5, 6) id""")
				replica.safe_psql("""INSERT INTO test_table (x, y)
					SELECT id, 4 FROM generate_series(11, 12) id""")
				replica.safe_psql(
				    """UPDATE test_table SET y = 7 WHERE x = 5""")
				replica.safe_psql("""DELETE FROM test_table WHERE x = 2""")
				self.assertEqual(
				    master.execute("SELECT * FROM test_table ORDER BY x"),
				    [(2, 5), (3, 5), (4, 2), (5, 3), (6, 3), (7, 3), (8, 3),
				     (10, 3)])
				self.assertEqual(
				    replica.execute("SELECT * FROM test_table ORDER BY x"),
				    [(1, 1), (3, 2), (4, 2), (5, 7), (6, 4), (11, 4), (12, 4)])

				master_slot = 'origin'
				replica.safe_psql(f"""
					select
						pg_create_physical_replication_slot('{master_slot}');
				""")
				primary_conninfo = {
				    "host": replica.host,
				    "port": replica.port,
				    "gssencmode": 'disable',
				    "target_session_attrs": 'any'
				}
				self.pg_rewind_master(master, replica.port, master_slot)
				self.start_master_as_standby(master, replica, primary_conninfo,
				                             master_slot)
				self.assertEqual(
				    master.execute("SELECT * FROM test_table ORDER BY x"),
				    [(1, 1), (3, 2), (4, 2), (5, 7), (6, 4), (11, 4), (12, 4)])
				replica.safe_psql("""UPDATE test_table
									 SET y = 6 WHERE x = 1""")
				self.catchup_orioledb(master)
				self.assertEqual(
				    master.execute("SELECT * FROM test_table ORDER BY x"),
				    [(1, 6), (3, 2), (4, 2), (5, 7), (6, 4), (11, 4), (12, 4)])

	def test_pg_rewind_multiple_relations(self):
		with self.node as master:
			self.enable_archive(master)
			rewind_file = os.path.join(master.data_dir, "orioledb_data",
			                           "rewind")
			master.start()

			with self.getReplica() as replica:
				master.safe_psql("""
					CREATE EXTENSION orioledb;
					CREATE TABLE test1 (
						x integer NOT NULL PRIMARY KEY,
						y integer
					) USING orioledb;
					CREATE TABLE test2 (
						x integer NOT NULL PRIMARY KEY,
						y integer
					) USING orioledb;
					CREATE TABLE test3 (
						x integer NOT NULL PRIMARY KEY,
						y integer
					) USING orioledb;
					CREATE INDEX test1_ix1 ON test1 (y);
					CREATE INDEX test2_ix1 ON test2 (y);
					CREATE INDEX test3_ix1 ON test3 (y);
					INSERT INTO test1 (x, y)
						SELECT id, 1 FROM generate_series(1, 2) id;
					INSERT INTO test2 (x, y)
						SELECT id, 1 FROM generate_series(1, 2) id;
					INSERT INTO test3 (x, y)
						SELECT id, 1 FROM generate_series(1, 2) id;
					select * from
						pg_create_physical_replication_slot('replica');
				""")

				replica.append_conf(primary_slot_name='replica')
				replica.start()

				master.safe_psql("""
					INSERT INTO test1 (x, y)
						SELECT id, 2 FROM generate_series(3, 4) id;
					INSERT INTO test2 (x, y)
						SELECT id, 2 FROM generate_series(3, 4) id;
					INSERT INTO test3 (x, y)
						SELECT id, 2 FROM generate_series(3, 4) id;
				""")
				master.safe_psql("CHECKPOINT")

				self.catchup_orioledb(replica)
				self.assertEqual(replica.execute("SELECT * FROM test1"),
				                 [(1, 1), (2, 1), (3, 2), (4, 2)])
				self.assertEqual(replica.execute("SELECT * FROM test2"),
				                 [(1, 1), (2, 1), (3, 2), (4, 2)])
				self.assertEqual(replica.execute("SELECT * FROM test3"),
				                 [(1, 1), (2, 1), (3, 2), (4, 2)])
				replica.promote()
				replica.safe_psql("CHECKPOINT;")

				master.safe_psql("""
					INSERT INTO test1 (x, y)
						SELECT id, 3 FROM generate_series(5, 8) id;
					INSERT INTO test2 (x, y)
						SELECT id, 3 FROM generate_series(5, 8) id;
					INSERT INTO test3 (x, y)
						SELECT id, 3 FROM generate_series(5, 8) id;
				""")

				replica.safe_psql("""
				INSERT INTO test1 (x, y)
					SELECT id, 4 FROM generate_series(5, 6) id;
				INSERT INTO test2 (x, y)
					SELECT id, 4 FROM generate_series(5, 6) id;
				INSERT INTO test3 (x, y)
					SELECT id, 4 FROM generate_series(5, 6) id;""")

				replica.safe_psql("""
					UPDATE test1 SET y = 7 WHERE x = 5;
					UPDATE test2 SET y = 7 WHERE x = 5;
					UPDATE test3 SET y = 7 WHERE x = 5;
				""")
				replica.safe_psql("""
					DELETE FROM test1 WHERE x = 2;
					DELETE FROM test2 WHERE x = 2;
					DELETE FROM test3 WHERE x = 2;
				""")
				self.assertEqual(
				    replica.execute("SELECT * FROM test1 ORDER BY x"),
				    [(1, 1), (3, 2), (4, 2), (5, 7), (6, 4)])
				self.assertEqual(
				    replica.execute("SELECT * FROM test2 ORDER BY x"),
				    [(1, 1), (3, 2), (4, 2), (5, 7), (6, 4)])
				self.assertEqual(
				    replica.execute("SELECT * FROM test3 ORDER BY x"),
				    [(1, 1), (3, 2), (4, 2), (5, 7), (6, 4)])

				self.assertEqual(
				    master.execute("SELECT * FROM test1 ORDER BY x"), [(1, 1),
				                                                       (2, 1),
				                                                       (3, 2),
				                                                       (4, 2),
				                                                       (5, 3),
				                                                       (6, 3),
				                                                       (7, 3),
				                                                       (8, 3)])
				self.assertEqual(
				    master.execute("SELECT * FROM test2 ORDER BY x"), [(1, 1),
				                                                       (2, 1),
				                                                       (3, 2),
				                                                       (4, 2),
				                                                       (5, 3),
				                                                       (6, 3),
				                                                       (7, 3),
				                                                       (8, 3)])
				self.assertEqual(
				    master.execute("SELECT * FROM test3 ORDER BY x"), [(1, 1),
				                                                       (2, 1),
				                                                       (3, 2),
				                                                       (4, 2),
				                                                       (5, 3),
				                                                       (6, 3),
				                                                       (7, 3),
				                                                       (8, 3)])

				self.assertEqual(
				    master.execute("SELECT * FROM test1 ORDER BY y"), [(1, 1),
				                                                       (2, 1),
				                                                       (3, 2),
				                                                       (4, 2),
				                                                       (5, 3),
				                                                       (6, 3),
				                                                       (7, 3),
				                                                       (8, 3)])
				self.assertEqual(
				    master.execute("SELECT * FROM test2 ORDER BY y"), [(1, 1),
				                                                       (2, 1),
				                                                       (3, 2),
				                                                       (4, 2),
				                                                       (5, 3),
				                                                       (6, 3),
				                                                       (7, 3),
				                                                       (8, 3)])
				self.assertEqual(
				    master.execute("SELECT * FROM test3 ORDER BY y"), [(1, 1),
				                                                       (2, 1),
				                                                       (3, 2),
				                                                       (4, 2),
				                                                       (5, 3),
				                                                       (6, 3),
				                                                       (7, 3),
				                                                       (8, 3)])

				master_slot = 'origin'
				replica.safe_psql(f"""
					select
						pg_create_physical_replication_slot('{master_slot}');
				""")
				primary_conninfo = {
				    "host": replica.host,
				    "port": replica.port,
				    "gssencmode": 'disable',
				    "target_session_attrs": 'any'
				}

				self.pg_rewind_master(master, replica.port, master_slot)
				self.assertTrue(os.path.isfile(rewind_file))
				self.start_master_as_standby(master, replica, primary_conninfo,
				                             master_slot)
				self.catchup_orioledb(master)
				self.assertEqual(
				    master.execute("SELECT * FROM test1 ORDER BY x"), [(1, 1),
				                                                       (3, 2),
				                                                       (4, 2),
				                                                       (5, 7),
				                                                       (6, 4)])
				self.assertEqual(
				    master.execute("SELECT * FROM test2 ORDER BY x"), [(1, 1),
				                                                       (3, 2),
				                                                       (4, 2),
				                                                       (5, 7),
				                                                       (6, 4)])
				self.assertEqual(
				    master.execute("SELECT * FROM test3 ORDER BY x"), [(1, 1),
				                                                       (3, 2),
				                                                       (4, 2),
				                                                       (5, 7),
				                                                       (6, 4)])

				self.assertEqual(
				    master.execute("SELECT * FROM test1 ORDER BY y"), [(1, 1),
				                                                       (3, 2),
				                                                       (4, 2),
				                                                       (6, 4),
				                                                       (5, 7)])
				self.assertEqual(
				    master.execute("SELECT * FROM test2 ORDER BY y"), [(1, 1),
				                                                       (3, 2),
				                                                       (4, 2),
				                                                       (6, 4),
				                                                       (5, 7)])
				self.assertEqual(
				    master.execute("SELECT * FROM test3 ORDER BY y"), [(1, 1),
				                                                       (3, 2),
				                                                       (4, 2),
				                                                       (6, 4),
				                                                       (5, 7)])

				replica.safe_psql("""
					UPDATE test1 SET y = 6 WHERE x = 1;
					UPDATE test2 SET y = 6 WHERE x = 1;
					UPDATE test3 SET y = 6 WHERE x = 1;
				""")

				self.catchup_orioledb(master)
				self.assertEqual(
				    master.execute("SELECT * FROM test1 ORDER BY x"), [(1, 6),
				                                                       (3, 2),
				                                                       (4, 2),
				                                                       (5, 7),
				                                                       (6, 4)])
				self.assertEqual(
				    master.execute("SELECT * FROM test2 ORDER BY x"), [(1, 6),
				                                                       (3, 2),
				                                                       (4, 2),
				                                                       (5, 7),
				                                                       (6, 4)])
				self.assertEqual(
				    master.execute("SELECT * FROM test3 ORDER BY x"), [(1, 6),
				                                                       (3, 2),
				                                                       (4, 2),
				                                                       (5, 7),
				                                                       (6, 4)])

				replica.safe_psql("""
					UPDATE test1 SET y = 7 WHERE x = 1;
					UPDATE test2 SET y = 7 WHERE x = 1;
					UPDATE test3 SET y = 7 WHERE x = 1;
				""")

				self.catchup_orioledb(master)
				self.assertEqual(
				    master.execute("SELECT * FROM test1 ORDER BY x"), [(1, 7),
				                                                       (3, 2),
				                                                       (4, 2),
				                                                       (5, 7),
				                                                       (6, 4)])
				master.stop(["-m", 'immediate'])
				self.assertTrue(os.path.isfile(rewind_file))
				# check that rewind running again if no checkpoint
				master.start()

				self.catchup_orioledb(master)
				self.assertEqual(
				    master.execute("SELECT * FROM test1 ORDER BY x"), [(1, 7),
				                                                       (3, 2),
				                                                       (4, 2),
				                                                       (5, 7),
				                                                       (6, 4)])
				self.assertEqual(
				    master.execute("SELECT * FROM test2 ORDER BY x"), [(1, 7),
				                                                       (3, 2),
				                                                       (4, 2),
				                                                       (5, 7),
				                                                       (6, 4)])
				self.assertEqual(
				    master.execute("SELECT * FROM test3 ORDER BY x"), [(1, 7),
				                                                       (3, 2),
				                                                       (4, 2),
				                                                       (5, 7),
				                                                       (6, 4)])

				replica.safe_psql("""
					INSERT INTO test1 VALUES (8, 8);
					INSERT INTO test2 VALUES (8, 8);
					INSERT INTO test3 VALUES (8, 8);
				""")
				self.catchup_orioledb(master)
				master.stop()
				self.assertFalse(os.path.isfile(rewind_file))
				master.start()
				self.assertEqual(
				    master.execute("SELECT * FROM test1 ORDER BY x"), [(1, 7),
				                                                       (3, 2),
				                                                       (4, 2),
				                                                       (5, 7),
				                                                       (6, 4),
				                                                       (8, 8)])
				self.assertEqual(
				    master.execute("SELECT * FROM test2 ORDER BY x"), [(1, 7),
				                                                       (3, 2),
				                                                       (4, 2),
				                                                       (5, 7),
				                                                       (6, 4),
				                                                       (8, 8)])
				self.assertEqual(
				    master.execute("SELECT * FROM test3 ORDER BY x"), [(1, 7),
				                                                       (3, 2),
				                                                       (4, 2),
				                                                       (5, 7),
				                                                       (6, 4),
				                                                       (8, 8)])

	def test_pg_rewind_toast(self):
		with self.node as master:
			self.enable_archive(master)
			master.start()

			with self.getReplica() as replica:
				master.safe_psql("""
					CREATE EXTENSION orioledb;
					CREATE TABLE test_table (
						x integer NOT NULL PRIMARY KEY,
						y text
					) USING orioledb;
					select * from
						pg_create_physical_replication_slot('replica');
				""")
				master.safe_psql("CHECKPOINT;")

				for i in range(0, 10):
					master.safe_psql("""
						INSERT INTO test_table VALUES (%d, '%s')
					""" % (i + 1, generate_string(10000, i)))

				replica.append_conf(primary_slot_name='replica')
				replica.start()
				for i in range(10, 20):
					master.safe_psql("""
						INSERT INTO test_table VALUES (%d, '%s')
					""" % (i + 1, generate_string(10000, i)))
				self.catchup_orioledb(replica)
				self.assertEqual(
				    replica.execute("SELECT COUNT(*) FROM test_table")[0][0],
				    20)
				replica.promote()
				replica.safe_psql("CHECKPOINT;")
				for i in range(20, 30):
					master.safe_psql("""
						INSERT INTO test_table VALUES (%d, '%s')
					""" % (i + 1, generate_string(10000, i)))
				replica_rows = []
				for i in range(20, 25):
					replica_rows += [(i + 1, generate_string(10000, i + 10))]
					replica.safe_psql("""
						INSERT INTO test_table VALUES (%d, '%s')
					""" % replica_rows[-1])
				self.assertEqual(
				    master.execute("SELECT COUNT(*) FROM test_table")[0][0],
				    30)
				self.assertEqual(
				    replica.execute("SELECT COUNT(*) FROM test_table")[0][0],
				    25)

				master_slot = 'origin'
				replica.safe_psql(f"""
					select
						pg_create_physical_replication_slot('{master_slot}');
				""")
				primary_conninfo = {
				    "host": replica.host,
				    "port": replica.port,
				    "gssencmode": 'disable',
				    "target_session_attrs": 'any'
				}
				self.pg_rewind_master(master, replica.port, master_slot)
				self.start_master_as_standby(master, replica, primary_conninfo,
				                             master_slot)
				master.execute("SELECT * FROM test_table")
				self.assertEqual(
				    master.execute("SELECT COUNT(*) FROM test_table")[0][0],
				    25)

				for i in range(20, 25):
					self.assertEqual(
					    master.execute("""
							SELECT * FROM test_table WHERE x = %d
						""" % (i + 1))[0], replica_rows[i - 20])
