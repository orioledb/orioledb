import copy
from itertools import chain
from collections import Counter
import os
from shutil import rmtree
import socket
import subprocess
from tempfile import mkdtemp
from typing import List
from unittest import result
import unittest
import glob
import testgres
from testgres.defaults import default_dbname
from testgres.utils import file_tail, get_bin_path, options_string
from testgres.consts import PG_AUTO_CONF_FILE
from testgres.enums import NodeStatus
from sys import platform

from .base_test import BaseTest, generate_string
from .pg_rewind_base import PgRewindBase, REWIND_KEYS_WARNING


class PgRewindInProgressTest(PgRewindBase):

	def test_pg_rewind_in_progress_target_trx(self):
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
                    INSERT INTO test_table (x, y)
                        SELECT id, 1 FROM generate_series(1, 5) id;
                    select * from
                        pg_create_physical_replication_slot('replica');
                """)
				master.safe_psql("CHECKPOINT;")

				replica.append_conf(primary_slot_name='replica')
				replica.start()
				con1 = master.connect()
				con2 = master.connect()
				con3 = master.connect()

				con2.begin()
				con2.execute("""INSERT INTO test_table (x, y)
                    SELECT id, 10 FROM generate_series(4001, 4010) id""")

				con1.begin()
				con1.execute("""INSERT INTO test_table (x, y)
                    SELECT id, 2 FROM generate_series(6, 1000) id""")
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)
				self.assertEqual(
				    replica.execute("SELECT COUNT(*) FROM test_table")[0][0],
				    5)
				replica.promote()
				replica.safe_psql("CHECKPOINT;")
				con1.execute("""INSERT INTO test_table (x, y)
                    SELECT id, 3 FROM generate_series(1001, 2000) id""")
				con1.execute("SELECT orioledb_flush_local_wal()")
				master.safe_psql("""INSERT INTO test_table (x, y)
                    SELECT id, 4 FROM generate_series(2001, 3000) id""")
				con3.execute("""INSERT INTO test_table (x, y)
                    SELECT id, 5 FROM generate_series(3001, 3500) id""")
				con1.commit()
				con3.rollback()
				con2.commit()
				con1.close()
				con2.close()
				con3.close()
				self.assertEqual(
				    master.execute("SELECT COUNT(*) FROM test_table")[0][0],
				    3010)
				self.assertEqual(
				    replica.execute("SELECT COUNT(*) FROM test_table")[0][0],
				    5)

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
				    master.execute("SELECT COUNT(*) FROM test_table")[0][0], 5)

	def test_pg_rewind_in_progress_target_trx_update(self):
		"""
        The same rows are updated twice, so replica records each key twice: the
        duplicates must be collapsed by pg_rewind keys sort.
        """
		self.check_in_progress_trx_rewind(
		    "UPDATE {t} SET val = 'trx1' WHERE mod(id, 10) = 1;"
		    "UPDATE {t} SET val = 'trx2' WHERE mod(id, 10) = 1;")

	def test_pg_rewind_in_progress_target_trx_delete(self):
		"""
        Rows the master just deleted comes back, because this transaction was
        rolled back in replica.
        """
		self.check_in_progress_trx_rewind(
		    "DELETE FROM {t} WHERE mod(id, 10) = 2;")

	def test_pg_rewind_in_progress_target_trx_drop(self):
		"""
        The master commits DROP TABLE, but the promoted replica rolls it back.
        The table must come back with all its rows.
        """
		self.check_in_progress_trx_rewind("DROP TABLE {t};")

	def test_pg_rewind_in_progress_target_trx_keeps_committed(self):
		"""
        A transaction that commits while the rewound one is in progress
        stays on both nodes
        """
		self.check_in_progress_trx_rewind(
		    "UPDATE {t} SET val = 'trx' WHERE mod(id, 10) = 1;",
		    "UPDATE {t} SET val = 'committed' WHERE mod(id, 10) = 3;",
		    orig_rows=900)

	def test_pg_rewind_in_progress_trx_promoted_target(self):
		"""
        The promoted replica rolls back a transaction the master commits
        afterwards, then the replica is rewound back onto the master.  The
        replica has the keys of the rows it rolled back itself.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    SELECT pg_create_physical_replication_slot('replica');
                """)
				self.run_sql(master, self.create_table_sql('o_test', 1000))
				replica.append_conf(primary_slot_name='replica')
				replica.start()
				self.catchup_orioledb(replica)

				con = master.connect()
				con.begin()
				con.execute("""
                    UPDATE o_test SET val = 'trx' WHERE mod(id, 10) = 1;
                    DELETE FROM o_test WHERE mod(id, 10) = 2;
                    INSERT INTO o_test SELECT id, 'trx', 'x'
                        FROM generate_series(1001, 1100) id;
                """)
				con.execute("SELECT orioledb_flush_local_wal()")
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)
				replica.promote()
				replica.safe_psql("CHECKPOINT;")
				con.commit()
				con.close()

				master_slot = 'origin'
				master.safe_psql(
				    f"SELECT pg_create_physical_replication_slot('{master_slot}');"
				)
				_, _, err = self.pg_rewind_master(replica, master.port,
				                                  master_slot)
				self.assertNotIn(REWIND_KEYS_WARNING, err.decode())
				# Stay on the master's timeline, not the replica's own one
				replica.append_conf(recovery_target_timeline='current')
				primary_conninfo = {
				    "host": master.host,
				    "port": master.port,
				    "gssencmode": 'disable',
				    "target_session_attrs": 'any'
				}
				self.start_master_as_standby(replica, master, primary_conninfo,
				                             master_slot)
				self.catchup_orioledb(replica)

				query = "SELECT count(*), count(*) FILTER (WHERE val = 'trx') FROM o_test"
				self.assertEqual(master.execute(query), [(1000, 200)])
				self.assertEqual(replica.execute(query), [(1000, 200)])

				# No timeline of the replica begins at its old switchpoint
				# anymore: its next restartpoint removes the keys
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)
				replica.safe_psql("CHECKPOINT;")
				wal = os.path.join(replica.data_dir, 'pg_wal')
				self.assertEqual(self.rewind_keys_files(replica), [])

	def test_rewind_keys_removed_with_wal(self):
		"""
        Without WAL archiving the keys of a promotion go away together with
        the WAL around its switchpoint: nobody could catch up from it.
        """
		with self.node as master:
			master.start()
			with self.getReplica() as replica:
				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    CREATE TABLE h_test (id int);
                """)
				replica.append_conf(wal_keep_size='0')
				replica.start()
				self.catchup_orioledb(replica)
				replica.promote()
				self.assertEqual(len(self.rewind_keys_files(replica)), 1)
				replica.safe_psql("CHECKPOINT;")
				self.assertEqual(len(self.rewind_keys_files(replica)), 1)

				for i in range(4):
					replica.safe_psql("INSERT INTO h_test VALUES (1);")
					replica.safe_psql("SELECT pg_switch_wal();")
					replica.safe_psql("CHECKPOINT;")
				self.assertEqual(self.rewind_keys_files(replica), [])

	def test_in_progress_trx_replication(self):
		with self.node as master:
			master.start()

			with self.getReplica() as replica:
				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    CREATE TABLE test_table (
                        x integer NOT NULL PRIMARY KEY,
                        y integer
                    ) USING orioledb;
                    INSERT INTO test_table (x, y)
                        SELECT id, 1 FROM generate_series(1, 5) id;
                    select * from
                        pg_create_physical_replication_slot('replica');
                """)
				master.safe_psql("CHECKPOINT;")

				replica.append_conf(primary_slot_name='replica')
				replica.start()
				self.catchup_orioledb(replica)

				con1 = master.connect()
				con1.begin()
				con1.execute("""INSERT INTO test_table (x, y)
                    SELECT id, 3 FROM generate_series(7, 15) id""")
				con1.execute("""UPDATE test_table SET y = 4 WHERE x = 9""")
				con1.execute("""DELETE FROM test_table WHERE x = 10""")
				con1.execute("""SAVEPOINT s1;""")
				con1.execute("""UPDATE test_table SET y = 5 WHERE x = 9""")
				con1.execute("""SAVEPOINT s2;""")
				con1.execute("""INSERT INTO test_table VALUES (10, 5)""")
				con1.execute("""UPDATE test_table SET y = 6 WHERE x = 8""")
				con1.execute("""SAVEPOINT s3;""")
				con1.execute("""UPDATE test_table SET y = 8 WHERE x = 8""")
				con1.execute("""DELETE FROM test_table WHERE x = 10""")
				con1.execute("""SAVEPOINT s4;""")
				con1.execute("""UPDATE test_table SET y = 8 WHERE x = 9""")
				con1.execute("SELECT orioledb_flush_local_wal()")

				self.catchup_orioledb(replica)
				self.assertEqual(
				    replica.execute("SELECT COUNT(*) FROM test_table")[0][0],
				    5)

				con1.commit()
				self.catchup_orioledb(replica)
				self.assertEqual(
				    replica.execute("SELECT COUNT(*) FROM test_table")[0][0],
				    13)

	def test_pg_rewind_in_progress_replica_trx(self):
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
                    INSERT INTO test_table (x, y)
                        SELECT id, 1 FROM generate_series(1, 5) id;
                    select * from
                        pg_create_physical_replication_slot('replica');
                """)
				master.safe_psql("CHECKPOINT;")

				replica.append_conf(primary_slot_name='replica')
				replica.start()

				self.catchup_orioledb(replica)
				self.assertEqual(
				    replica.execute("SELECT COUNT(*) FROM test_table")[0][0],
				    5)
				replica.promote()
				replica.safe_psql("CHECKPOINT;")

				master.safe_psql("""INSERT INTO test_table (x, y)
                    SELECT id, 2 FROM generate_series(6, 12) id""")
				self.assertEqual(
				    master.execute("SELECT COUNT(*) FROM test_table")[0][0],
				    12)
				self.assertEqual(
				    replica.execute("SELECT COUNT(*) FROM test_table")[0][0],
				    5)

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
				con1 = replica.connect()
				con1.begin()
				con1.execute("""INSERT INTO test_table (x, y)
                    SELECT id, 3 FROM generate_series(7, 15) id""")
				con1.execute("""UPDATE test_table SET y = 4 WHERE x = 9""")
				con1.execute("""DELETE FROM test_table WHERE x = 10""")
				con1.execute("""SAVEPOINT s1;""")
				con1.execute("""UPDATE test_table SET y = 5 WHERE x = 9""")
				con1.execute("""SAVEPOINT s2;""")
				con1.execute("""INSERT INTO test_table VALUES (10, 5)""")
				con1.execute("""UPDATE test_table SET y = 6 WHERE x = 8""")
				con1.execute("""SAVEPOINT s3;""")
				con1.execute("""UPDATE test_table SET y = 8 WHERE x = 8""")
				con1.execute("""DELETE FROM test_table WHERE x = 10""")
				con1.execute("""SAVEPOINT s4;""")
				con1.execute("""UPDATE test_table SET y = 8 WHERE x = 9""")
				self.pg_rewind_master(master,
				                      replica.port,
				                      master_slot,
				                      verbose=True,
				                      rewind_log_file=master.pg_log_file)
				self.start_master_as_standby(master, replica, primary_conninfo,
				                             master_slot)
				con1.execute("SELECT orioledb_flush_local_wal()")
				con2 = replica.connect()
				self.catchup_orioledb(master)
				self.assertEqual(
				    replica.execute("SELECT COUNT(*) FROM test_table")[0][0],
				    5)
				self.assertEqual(
				    master.execute("SELECT COUNT(*) FROM test_table")[0][0], 5)
				con1.execute("""ROLLBACK TO SAVEPOINT s2;""")
				con1.execute("""DELETE FROM test_table WHERE x = 4""")
				con1.commit()
				con1.close()
				self.catchup_orioledb(master)
				self.assertEqual(
				    master.execute("SELECT COUNT(*) FROM test_table")[0][0],
				    12)
				self.assertEqual(
				    replica.execute("SELECT COUNT(*) FROM test_table")[0][0],
				    12)
