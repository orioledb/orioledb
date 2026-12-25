import copy
from itertools import chain
from collections import Counter
import os
import re
from shutil import rmtree
import socket
import struct
import subprocess
import threading
import time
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

from .base_test import BaseTest, generate_string, ThreadQueryExecutor, \
    wait_checkpointer_stopevent, wait_stopevent
from .pg_rewind_base import PgRewindBase


class PgRewindTest(PgRewindBase):

	def check_rewind_row_layout(self, setup, changes, check):
		with self.node as target:
			self.enable_archive(target)
			target.start()
			with self.getReplica() as source:
				self.rewind_diverged(target, source, setup, [], changes)
				check(target, source)

	def test_pg_rewind_composite_key_preserves_other_row(self):

		def check(target, source):
			query = "SELECT count(*) FROM t"
			target_count = target.execute(query)
			self.assertEqual(
			    target.execute(
			        "SELECT a,b,v FROM t WHERE (a,b) IN ((1,2),(2,1)) ORDER BY a"
			    ), [(1, 2, 'orig'), (2, 1, 'orig')])
			source_count = source.execute(query)
			self.assertEqual(target_count, source_count)

		self.check_rewind_row_layout(
		    """
			CREATE TABLE t(a int, b int, v text, PRIMARY KEY (b,a)) USING orioledb;
			INSERT INTO t SELECT a,b,'orig' FROM generate_series(1,30) a, generate_series(1,30) b;
		""", "UPDATE t SET v='master' WHERE a=1 AND b=2", check)

	def check_stale_index(self, layout, selector):

		def check(target, source):
			query = "SELECT count(*) FROM t WHERE val >= 'master' AND val < 'mastes'"
			with target.connect() as con:
				con.execute(
				    "SET enable_indexscan=off; SET enable_bitmapscan=off; SET enable_indexonlyscan=off"
				)
				seq = con.execute(query)
				con.execute(
				    "SET enable_seqscan=off; SET enable_indexscan=on; SET enable_indexonlyscan=on"
				)
				idx = con.execute(query)
			self.assertEqual(seq, idx)

		self.check_rewind_row_layout(
		    layout + "CREATE INDEX t_val ON t(val);",
		    f"UPDATE t SET val='master' || {selector} WHERE {selector} % 10 = 1",
		    check)

	def test_pg_rewind_non_leading_key_secondary_index(self):
		self.check_stale_index(
		    """
			CREATE TABLE t(val text, pad text, a int, b text, PRIMARY KEY(b,a)) USING orioledb;
			INSERT INTO t SELECT 'orig', 'p', i, 'k'||i FROM generate_series(1,1000) i;
		""", "a")

	def test_pg_rewind_bridged_secondary_index(self):
		self.check_stale_index(
		    """
			CREATE TABLE t(id int PRIMARY KEY, val text, arr int[]) USING orioledb WITH (index_bridging=true);
			CREATE INDEX t_gin ON t USING gin (arr);
			INSERT INTO t SELECT i, 'orig', ARRAY[i] FROM generate_series(1,1000) i;
		""", "id")

	def test_pg_rewind_mixed_composite_key(self):

		def check(target, source):
			self.assertEqual(target.execute("SELECT * FROM t ORDER BY k,id"),
			                 source.execute("SELECT * FROM t ORDER BY k,id"))

		self.check_rewind_row_layout(
		    """
			CREATE TYPE mood AS ENUM ('happy', 'sad');
			CREATE TABLE t(id int, k text, m mood, val text, PRIMARY KEY(k,id)) USING orioledb;
			CREATE INDEX t_val ON t(val,m);
			INSERT INTO t SELECT i,'k'||i,'happy','orig' FROM generate_series(1,1000) i;
		""", [
		        "UPDATE t SET val='master' WHERE id%10=1",
		        "DELETE FROM t WHERE id%10=2",
		        "INSERT INTO t VALUES (1001,'new','sad','inserted')"
		    ], check)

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

	def test_pg_rewind_short_option(self):
		"""
        Check this option works as well as full version '--extension'
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				replica_sql, master_sql = self.divergence_sql('o_test')
				self.rewind_diverged(master,
				                     replica,
				                     self.create_table_sql('o_test', 1000),
				                     replica_sql,
				                     master_sql,
				                     extension_option="-e")
				self.assertEqual(self.table_digest(master, 'o_test'),
				                 self.table_digest(replica, 'o_test'))

	def test_pg_rewind_removes_stale_slot(self):
		"""
        The master had the slot before switchover.  pg_rewind must remove
        the target's replication slot contents, so the rewound master
        has not slots.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				replica_sql, master_sql = self.divergence_sql('o_test')
				self.rewind_diverged(master, replica,
				                     self.create_table_sql('o_test', 1000),
				                     replica_sql, master_sql)
				self.assertEqual(
				    master.execute(
				        "SELECT slot_name FROM pg_replication_slots"), [])

	def test_pg_rewind_source_pgdata(self):
		"""
        Rewind from the data directory of a cleanly shut down source.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				replica_sql, master_sql = self.divergence_sql('o_test')
				self.rewind_diverged(master,
				                     replica,
				                     self.create_table_sql('o_test', 1000),
				                     replica_sql,
				                     master_sql,
				                     source_pgdata=True)
				self.assertEqual(self.table_digest(master, 'o_test'),
				                 self.table_digest(replica, 'o_test'))

	def test_pg_rewind_tablespace(self):
		"""
        OrioleDB keeps the data under tablespace at pg_tblspc/<oid>/<version>/orioleb_data,
        outside the top-level orioledb_data directory, so pg_rewind should handle
        it separately.
        """
		with self.node as master:
			master.append_conf(allow_in_place_tablespaces=True)
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				replica_sql, master_sql = self.divergence_sql('o_test')
				self.rewind_diverged(master, replica, [
				    "CREATE TABLESPACE o_ts LOCATION '';",
				    "SET default_tablespace = o_ts;" +
				    self.create_table_sql('o_test', 10000)
				], replica_sql, master_sql)
				self.assertNotEqual(
				    glob.glob(
				        os.path.join(replica.data_dir, 'pg_tblspc', '*', '*',
				                     'orioledb_data', '*', '*')), [])
				self.assertEqual(self.table_digest(master, 'o_test'),
				                 self.table_digest(replica, 'o_test'))

	def test_pg_rewind_tablespace_created_on_source(self):
		"""
        Just-promoted replica creates a tablespace and table in it; hence,
        the master must get both from the replica.
        """
		with self.node as master:
			master.append_conf(allow_in_place_tablespaces=True)
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				replica_sql, master_sql = self.divergence_sql('o_test')
				replica_sql += [
				    "CREATE TABLESPACE o_ts LOCATION '';",
				    "SET default_tablespace = o_ts;" +
				    self.create_table_sql('o_new', 10000), "CHECKPOINT;"
				]
				self.rewind_diverged(master, replica,
				                     self.create_table_sql('o_test', 10000),
				                     replica_sql, master_sql)
				for table in ['o_test', 'o_new']:
					self.assertEqual(self.table_digest(master, table),
					                 self.table_digest(replica, table))

	def test_pg_rewind_tablespace_created_on_target(self):
		"""
        Master creates a tablespace and a table in it;  hence, the pg_rewind
        must remove both.
        """
		with self.node as master:
			master.append_conf(allow_in_place_tablespaces=True)
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				replica_sql, master_sql = self.divergence_sql('o_test')
				master_sql += [
				    "CREATE TABLESPACE o_ts LOCATION '';",
				    "SET default_tablespace = o_ts;" +
				    self.create_table_sql('o_new', 10000), "CHECKPOINT;"
				]
				self.rewind_diverged(master, replica,
				                     self.create_table_sql('o_test', 10000),
				                     replica_sql, master_sql)
				self.assertEqual(self.table_digest(master, 'o_test'),
				                 self.table_digest(replica, 'o_test'))
				self.assertEqual(
				    master.execute("""
                        SELECT to_regclass('o_new'),
                            (SELECT count(*) FROM pg_tablespace
                                WHERE spcname = 'o_ts')
                    """), [(None, 0)])

	def test_pg_rewind_apply_new_rows(self):
		"""
        Both nodes insert, update and delete rows, partly the same keys:
        5 and 6 are inserted on both with different values, and 2 is
        updated on the master but deleted on the replica.  After the rewind
        the master must have exactly the replica's rows.
        """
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
		"""
        Like test_pg_rewind_apply_new_rows, for three tables with a
        secondary index each, so the rewind file holds several trees.
        """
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

	def test_pg_rewind_tablespace_dropped_on_source(self):
		# The promoted replica drops a tablespace and the table in it, while
		# the master keeps changing that table, so the rewind must remove
		# both.
		with self.node as master:
			master.append_conf(allow_in_place_tablespaces=True)
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				replica_sql, master_sql = self.divergence_sql('o_test')
				replica_sql += ["DROP TABLE o_old;", "DROP TABLESPACE o_ts;"]
				master_sql += [
				    "UPDATE o_old SET val = 'master' WHERE id % 100 = 5;",
				    "CHECKPOINT;"
				]
				self.rewind_diverged(master, replica, [
				    self.create_table_sql('o_test', 10000),
				    "CREATE TABLESPACE o_ts LOCATION '';",
				    "SET default_tablespace = o_ts;" +
				    self.create_table_sql('o_old', 10000)
				], replica_sql, master_sql)
				self.assertEqual(self.table_digest(master, 'o_test'),
				                 self.table_digest(replica, 'o_test'))
				self.assertEqual(
				    master.execute("""
                        SELECT to_regclass('o_old'),
                            (SELECT count(*) FROM pg_tablespace
                                WHERE spcname = 'o_ts')
                    """), [(None, 0)])

	def test_pg_rewind_heap_and_orioledb(self):
		# Every transaction changes a heap table and an OrioleDB table the
		# same way, so after the rewind both must match the source and each
		# other.
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				replica_sql, master_sql = self.divergence_sql(
				    'o_test', 'h_test')
				self.rewind_diverged(
				    master, replica,
				    self.create_table_sql('o_test', 10000) +
				    self.create_table_sql('h_test', 10000, 'heap'),
				    replica_sql, master_sql)
				for table in ['o_test', 'h_test']:
					self.assertEqual(self.table_digest(master, table),
					                 self.table_digest(replica, table))
				self.assertEqual(
				    master.execute("""
                        SELECT count(*) FROM o_test o FULL JOIN h_test h USING (id)
                            WHERE o.val IS DISTINCT FROM h.val
                    """), [(0, )])

	def test_pg_rewind_source_pgdata_tablespace(self):
		"""
        OrioleDB data in a tablespace, rewound from the data directory of a
        cleanly shut down source.
        """
		with self.node as master:
			master.append_conf(allow_in_place_tablespaces=True)
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				replica_sql, master_sql = self.divergence_sql('o_test')
				self.rewind_diverged(
				    master,
				    replica, [
				        "CREATE TABLESPACE o_ts LOCATION '';",
				        "SET default_tablespace = o_ts;" +
				        self.create_table_sql('o_test', 10000)
				    ],
				    replica_sql,
				    master_sql,
				    source_pgdata=True)
				self.assertEqual(self.table_digest(master, 'o_test'),
				                 self.table_digest(replica, 'o_test'))

	def test_pg_rewind_large_divergence(self):
		"""
        The rewind deletes and inserts again about 3000 rows.  Small buffers
        and a short bgwriter_delay make the bgwriter advance the undo
        locations often meanwhile, which must not remove undo records the
        rewind still needs.
        """
		with self.node as master:
			master.append_conf(
			    'postgresql.conf', "orioledb.main_buffers = 8MB\n"
			    "bgwriter_delay = 10ms\n")
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				replica_sql, master_sql = self.divergence_sql('o_test')
				self.rewind_diverged(master, replica,
				                     self.create_table_sql('o_test', 100000),
				                     replica_sql, master_sql)
				self.assertEqual(self.table_digest(master, 'o_test'),
				                 self.table_digest(replica, 'o_test'))
				replica.stop()
				master.promote()
				# Check the table on a quiet server: the restart also makes a
				# checkpoint, after which the free extents are consistent.
				self.run_sql(master, [
				    "ALTER SYSTEM SET orioledb.main_buffers = '64MB';",
				    "ALTER SYSTEM SET bgwriter_delay = '200ms';"
				])
				master.restart()
				with master.connect() as con:
					self.assertTrue(
					    con.execute("""
                            SELECT orioledb_tbl_check('o_test'::regclass, true)
                        """)[0][0])
					notices = [
					    n for n in con.connection.notices
					    if n.startswith('NOTICE')
					]
					self.assertEqual(notices, [])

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

	def test_pg_rewind_source_default_am_orioledb(self):
		"""
        default_table_access_method = orioledb on the source must not turn the
        table of the target's keys into an OrioleDB table, which the source
        cannot read them from.
        """
		replica_sql, master_sql = self.divergence_sql('o_test')
		replica_sql += [
		    "ALTER SYSTEM SET default_table_access_method = 'orioledb'",
		    "SELECT pg_reload_conf()"
		]
		self.check_diverged_rows(self.create_table_sql('o_test', 1000),
		                         replica_sql, master_sql)

	def test_pg_rewind_source_error(self):
		"""
        An error of the source fails pg_rewind instead of leaving the target
        with its own rows: here the source cannot lock a table it reads.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    SELECT pg_create_physical_replication_slot('replica');
                """)
				self.run_sql(master, self.create_table_sql('o_test', 100))
				replica.append_conf(primary_slot_name='replica')
				replica.start()
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)
				replica.promote()
				replica.safe_psql("CHECKPOINT;")
				master.safe_psql("UPDATE o_test SET val = 'master'")
				replica.safe_psql(
				    "SELECT pg_create_physical_replication_slot('origin')")
				with replica.connect() as con:
					con.begin()
					con.execute("LOCK TABLE o_test IN ACCESS EXCLUSIVE MODE")
					_, _, err = self.pg_rewind_master(master,
					                                  replica.port,
					                                  'origin',
					                                  expect_error=True)
					con.rollback()
				self.assertIn(b'could not lock OrioleDB source tree', err)
				self.assertFalse(
				    os.path.exists(
				        os.path.join(master.data_dir, 'orioledb_data',
				                     'rewind')))

	def test_pg_rewind_waits_for_source_lock(self):
		"""
        With lock_timeout set for its connections, pg_rewind waits for a
        conflicting lock of the source instead of failing at once.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    SELECT pg_create_physical_replication_slot('replica');
                """)
				self.run_sql(master, self.create_table_sql('o_test', 100))
				replica.append_conf(primary_slot_name='replica')
				replica.start()
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)
				replica.promote()
				replica.safe_psql("CHECKPOINT;")
				master.safe_psql("UPDATE o_test SET val = 'master'")
				replica.safe_psql(
				    "SELECT pg_create_physical_replication_slot('origin')")
				con = replica.connect()
				con.begin()
				con.execute("LOCK TABLE o_test IN ACCESS EXCLUSIVE MODE")

				rewind_ended = threading.Event()

				def unlock():
					# the plugin asks for the lock after it has read the WAL
					while not (rewind_ended.is_set() or replica.execute(
					    "SELECT count(*) FROM pg_locks WHERE NOT granted")[0]
					           [0]):
						time.sleep(0.1)
					con.rollback()

				# Not while the thread runs: its connections read the
				# environment, which is not safe against a change of it
				os.environ['PGOPTIONS'] = '-c lock_timeout=5min'
				unlocker = threading.Thread(target=unlock)
				unlocker.start()
				try:
					self.pg_rewind_master(master, replica.port, 'origin')
				finally:
					rewind_ended.set()
					unlocker.join()
					del os.environ['PGOPTIONS']
					con.close()
				primary_conninfo = {
				    "host": replica.host,
				    "port": replica.port,
				    "gssencmode": 'disable',
				    "target_session_attrs": 'any'
				}
				self.start_master_as_standby(master, replica, primary_conninfo,
				                             'origin')
				self.catchup_orioledb(master)
				self.assert_same_tables(master, replica)

	def test_pg_rewind_keys_far_apart(self):
		"""
        The source finds the rows of the target's keys with a new descent of
        the tree when the next key is far from the previous one, with or
        without a row of its own there, and steps to a near one.
        """
		replica_sql = [
		    "DELETE FROM o_test WHERE id IN (1500, 2999);"
		    "UPDATE o_test SET val = 'replica' WHERE id IN (100, 2000);"
		    "INSERT INTO o_test VALUES (6000, 'replica', 'x');"
		]
		master_sql = [
		    "UPDATE o_test SET val = 'master'"
		    "    WHERE id IN (1, 100, 101, 1500, 2999, 3000);"
		    "DELETE FROM o_test WHERE id IN (700, 2000);"
		    "INSERT INTO o_test VALUES (5000, 'master', 'x'),"
		    "    (5001, 'master', 'x'), (9000, 'master', 'x');"
		]
		self.check_diverged_rows(self.create_table_sql('o_test', 3000),
		                         replica_sql, master_sql)

	def test_pg_rewind_non_leading_primary_key(self):
		"""
        The primary key is not the leading columns of the table: the source
        makes the keys of the target's tuples.
        """
		setup = """
            CREATE TABLE o_test (val text, pad text, a int, b text,
                                 PRIMARY KEY (b, a)) USING orioledb;
            INSERT INTO o_test SELECT 'orig', repeat('x', 60), i, 'k' || i
                FROM generate_series(1, 1000) i;
        """
		self.check_diverged_rows(
		    setup, ["UPDATE o_test SET val = 'replica' WHERE a % 100 = 0"], [
		        "UPDATE o_test SET val = 'master', pad = 'p' "
		        "WHERE a % 100 = 1", "DELETE FROM o_test WHERE a % 100 = 2",
		        "INSERT INTO o_test SELECT 'new', 'p', i, 'k' || i "
		        "FROM generate_series(2001, 2010) i"
		    ])

	def test_pg_rewind_bridged_index(self):
		"""
        A table with a bridged index: its tuples start with the bridge ctid.
        VACUUM on the target erases bridge entries the source still has.
        """
		setup = """
            CREATE TABLE o_test (id int PRIMARY KEY, val text, arr int[])
                USING orioledb WITH (index_bridging = true);
            CREATE INDEX o_test_gin ON o_test USING gin (arr);
            INSERT INTO o_test SELECT i, 'orig', ARRAY[i, i + 1]
                FROM generate_series(1, 1000) i;
        """
		self.check_diverged_rows(
		    setup, ["UPDATE o_test SET val = 'replica' WHERE id % 100 = 0"], [
		        "UPDATE o_test SET val = 'master' WHERE id % 100 = 1",
		        "DELETE FROM o_test WHERE id % 10 = 0", "VACUUM o_test"
		    ])

	def test_pg_rewind_primary_key_update(self):
		"""
        An update of the primary key is logged as a reinsert with the old
        key: the row under the old key comes back.
        """
		replica_sql, _ = self.divergence_sql('o_test')
		self.check_diverged_rows(
		    self.create_table_sql('o_test', 1000), replica_sql,
		    ["UPDATE o_test SET id = id + 100000 WHERE id % 100 = 5"])

	def test_pg_rewind_replica_identity_full(self):
		"""
        Updates and deletes of a REPLICA IDENTITY FULL table carry whole old
        tuples.
        """
		replica_sql, _ = self.divergence_sql('o_test')
		self.check_diverged_rows(
		    self.create_table_sql('o_test', 1000) +
		    "ALTER TABLE o_test REPLICA IDENTITY FULL;",
		    replica_sql, [
		        "UPDATE o_test SET val = 'master' WHERE id % 100 = 1",
		        "UPDATE o_test SET id = id + 100000 WHERE id % 100 = 3",
		        "DELETE FROM o_test WHERE id % 100 = 2"
		    ],
		    conf={'wal_level': 'logical'})

	def test_pg_rewind_replica_identity_full_then_default(self):
		"""
        One transaction changes a REPLICA IDENTITY FULL table and then a
        table with the default identity: the records of the second one carry
        keys and single tuples again.
        """
		replica_sql, _ = self.divergence_sql('o_test')
		self.check_diverged_rows(
		    self.create_table_sql('o_test', 1000) +
		    self.create_table_sql('o_full', 100) +
		    "ALTER TABLE o_full REPLICA IDENTITY FULL;",
		    replica_sql, [
		        "BEGIN;"
		        "UPDATE o_full SET val = 'master' WHERE id = 1;"
		        "UPDATE o_test SET val = 'master' WHERE id % 100 = 1;"
		        "DELETE FROM o_test WHERE id % 100 = 2;"
		        "COMMIT;"
		    ],
		    conf={'wal_level': 'logical'})

	def test_pg_rewind_extension_in_other_database(self):
		"""
        The extension is not in the database pg_rewind connects to: a clear
        error.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				master.safe_psql(
				    "SELECT pg_create_physical_replication_slot('replica')")
				master.safe_psql("CREATE DATABASE db2")
				master.safe_psql("CREATE EXTENSION orioledb", dbname='db2')
				replica.append_conf(primary_slot_name='replica')
				replica.start()
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)
				replica.promote()
				replica.safe_psql("CHECKPOINT;")
				replica.safe_psql(
				    "SELECT pg_create_physical_replication_slot('origin')")
				master.stop()
				_, _, err = self.pg_rewind_master(master,
				                                  replica.port,
				                                  'origin',
				                                  expect_error=True)
				self.assertIn(
				    'the OrioleDB extension is not installed in database '
				    '"postgres"', err.decode())

	def test_pg_rewind_dry_run(self):
		"""
        --dry-run neither asks the source for rows nor writes the rewind file.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				replica_sql, master_sql = self.divergence_sql('o_test')
				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    SELECT pg_create_physical_replication_slot('replica');
                """)
				self.run_sql(master, self.create_table_sql('o_test', 100))
				replica.append_conf(primary_slot_name='replica')
				replica.start()
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)
				replica.promote()
				replica.safe_psql("CHECKPOINT;")
				self.run_sql(replica, replica_sql)
				self.run_sql(master, master_sql)
				master.stop()
				params = [
				    get_bin_path("pg_rewind"), "-e",
				    f"pg_rewind_orioledb.{self.dlsuffix()}", "--dry-run",
				    "--target-pgdata", master.data_dir, "--source-server",
				    f"port={replica.port} dbname={default_dbname()}"
				]
				p = subprocess.run(params, capture_output=True)
				self.assertEqual(p.returncode, 0, p.stderr.decode())
				self.assertFalse(
				    os.path.exists(
				        os.path.join(master.data_dir, 'orioledb_data',
				                     'rewind')))
				with open(replica.pg_log_file) as f:
					self.assertNotIn('orioledb_pg_rewind_add_keys', f.read())

	def test_pg_rewind_standby_source(self):
		"""
        The source may be a standby of the promoted node: it takes the
        target's keys without a temporary table.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				replica_sql, master_sql = self.divergence_sql('o_test')
				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    SELECT pg_create_physical_replication_slot('replica');
                """)
				self.run_sql(
				    master,
				    self.create_table_sql('o_test', 1000) +
				    "CREATE INDEX o_test_val ON o_test (val);")
				replica.append_conf(primary_slot_name='replica')
				replica.start()
				self.catchup_orioledb(replica)
				# A cascading standby follows the replica through its promotion
				standby = self.spawn_standby_of(replica, 'standby')
				standby.start()
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)
				replica.promote()
				replica.safe_psql("CHECKPOINT;")
				self.run_sql(replica, replica_sql)
				self.run_sql(master, master_sql)
				standby.catchup()
				self.assertTrue(
				    standby.execute("SELECT pg_is_in_recovery()")[0][0])
				# pg_rewind takes the source's timeline from its control file
				standby.safe_psql("CHECKPOINT;")

				master_slot = 'origin'
				replica.safe_psql(
				    f"SELECT pg_create_physical_replication_slot('{master_slot}');"
				)
				_, _, err = self.pg_rewind_master(master, standby.port,
				                                  master_slot)
				self.assertIn('servers diverged at', err.decode())
				primary_conninfo = {
				    "host": replica.host,
				    "port": replica.port,
				    "gssencmode": 'disable',
				    "target_session_attrs": 'any'
				}
				self.start_master_as_standby(master, replica, primary_conninfo,
				                             master_slot)
				self.catchup_orioledb(master)
				self.check_scans_agree(
				    master,
				    ["SELECT id, val FROM o_test WHERE val > 'm' ORDER BY id"])
				self.exercise_rewound(master, replica)

	def test_pg_rewind_repeated_keys(self):
		"""
        A row the target changed many times: the plugin sends equal keys
        once, and the source reduces the different tuples of a row to its
        key while it reads them.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				replica_sql, master_sql = self.divergence_sql('o_test')
				master_sql += [
				    """
                    DO $$ BEGIN
                        FOR i IN 1..3000 LOOP
                            UPDATE o_hot SET pad = 'hot' || i WHERE id = 7;
                            DELETE FROM o_hot WHERE id = 8;
                            INSERT INTO o_hot VALUES (8, 'new' || i, 'pad');
                        END LOOP;
                    END $$;
                    """
				]
				replica_sql += [
				    "ALTER SYSTEM SET log_min_messages = debug1;",
				    "SELECT pg_reload_conf();"
				]
				self.rewind_diverged(master,
				                     replica,
				                     self.create_table_sql('o_test', 1000) +
				                     self.create_table_sql('o_hot', 10),
				                     replica_sql,
				                     master_sql,
				                     verbose=True,
				                     rewind_log_file=master.pg_log_file)
				reloid = replica.execute("SELECT 'o_hot'::regclass::oid")[0][0]
				# the key of the deletes, the tuples of the updates and inserts
				with open(master.pg_log_file) as f:
					self.assertRegex(
					    f.read(),
					    rf"send_tree: \(\d+ {reloid} \d+\): nkeys: 6001\n")
				with open(replica.pg_log_file) as f:
					self.assertRegex(
					    f.read(),
					    rf"orioledb rewind tree \(\d+, {reloid}, \d+\): "
					    "2 distinct keys of 6001 received")
				self.exercise_rewound(master,
				                      replica,
				                      tables=('o_test', 'o_hot'))
