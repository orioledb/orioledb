import copy
from itertools import chain
from collections import Counter
import os
import re
from shutil import rmtree
import socket
import struct
import subprocess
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

	def test_pg_rewind_in_progress_primary_key_update_single_worker(self):
		self.check_in_progress_trx_rewind(
		    "UPDATE {t} SET id = id + 10000 WHERE mod(id, 10) = 4;",
		    recovery_pool_size=1)

	def test_pg_rewind_in_progress_toast_update(self):
		self.check_in_progress_trx_rewind(
		    "UPDATE {t} SET val = repeat('unfinished', 2000) "
		    "WHERE mod(id, 10) = 5;")

	def test_pg_rewind_more_than_four_mb_of_keys(self):
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				self.rewind_in_progress_trx(
				    master, replica, """
                        CREATE TABLE o_large_keys (
                            id text PRIMARY KEY,
                            val text
                        ) USING orioledb;
                        INSERT INTO o_large_keys
                            SELECT lpad(id::text, 2000, 'x'), 'orig'
                                FROM generate_series(1, 2500) id;
                    """, "UPDATE o_large_keys SET val = 'unfinished'")
				expected = [(2500, 2500)]
				query = """
                    SELECT count(*), count(*) FILTER (WHERE val = 'orig')
                        FROM o_large_keys
                """
				self.assertEqual(master.execute(query), expected)
				self.assertEqual(replica.execute(query), expected)

	def test_pg_rewind_in_progress_target_trx_drop(self):
		"""
        The master commits DROP TABLE, but the promoted replica rolls it back.
        The table must come back with all its rows.
        """
		self.check_in_progress_trx_rewind("DROP TABLE {t};")

	def test_pg_rewind_in_progress_target_trx_update_drop(self):
		"""
        The master updates fork-time rows and drops the table in one
        transaction, the promoted replica rolls it back.
        """
		self.check_in_progress_trx_rewind(
		    "UPDATE {t} SET val = 'trx' WHERE mod(id, 10) = 1;"
		    "DROP TABLE {t};")

	def test_pg_rewind_in_progress_target_trx_update_drop_index(self):
		"""
        The master updates fork-time rows and drops their secondary index in
        one transaction, the promoted replica rolls it back.
        """
		self.check_in_progress_trx_rewind(
		    "UPDATE {t} SET val = 'trx' WHERE mod(id, 10) = 1;"
		    "DROP INDEX {t}_val_idx;")

	def test_pg_rewind_target_update_drop(self):
		"""
        After the fork the master updates fork-time rows, then drops the
        table.
        """
		self.check_update_drop_rewind("DROP TABLE o_test;")

	def test_pg_rewind_target_update_drop_index(self):
		"""
        After the fork the master updates fork-time rows, then drops their
        secondary index.
        """
		self.check_update_drop_rewind("DROP INDEX o_test_val_idx;")

	def test_pg_rewind_in_progress_target_trx_keeps_committed(self):
		"""
        A transaction that commits while the rewound one is in progress
        stays on both nodes
        """
		self.check_in_progress_trx_rewind(
		    "UPDATE {t} SET val = 'trx' WHERE mod(id, 10) = 1;",
		    "UPDATE {t} SET val = 'committed' WHERE mod(id, 10) = 3;",
		    orig_rows=900)

	def test_pg_rewind_zero_entry_file(self):
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    CREATE TABLE o_test (id integer PRIMARY KEY) USING orioledb;
                    INSERT INTO o_test VALUES (1);
                    SELECT pg_create_physical_replication_slot('replica');
                """)
				replica.append_conf(primary_slot_name='replica')
				replica.start()
				master.safe_psql("CHECKPOINT")
				self.catchup_orioledb(replica)
				replica.promote()
				replica.safe_psql("CHECKPOINT")

				self.assertEqual(self.divergence_keys(replica), b'')

				replica.safe_psql("INSERT INTO o_test VALUES (2)")
				master.safe_psql("INSERT INTO o_test VALUES (3)")
				self.rewind_and_follow(master, replica)
				self.assertEqual(
				    master.execute("SELECT * FROM o_test ORDER BY id"),
				    [(1, ), (2, )])

	def test_pg_rewind_zero_entry_file_without_replay(self):
		with self.node as master:
			self.enable_archive(master)
			master.start()
			master.safe_psql("CREATE EXTENSION orioledb;")
			master.stop()

			# A clean shutdown checkpoint needs no WAL replay. PostgreSQL
			# therefore skips RmgrCleanup() when this node enters standby and
			# is promoted immediately.
			signal_name = os.path.join(master.data_dir, "standby.signal")
			with open(signal_name, 'a'):
				os.utime(signal_name, None)
			master.start()
			master.promote()

			self.assertEqual(self.divergence_keys(master), b'')

	def test_pg_rewind_promoted_target_without_keys(self):
		"""
        The promotion of the replica is interrupted before its rewind keys
        are flushed, so the promoted replica has none.  Rewinding it back
        onto the old primary must stop and say that the target's promotion
        has no keys.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				replica.append_conf("orioledb.enable_stopevents = true\n"
				                    "orioledb.restart_after_crash = off")
				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    CREATE TABLE o_test (
                        id integer PRIMARY KEY,
                        val text
                    ) USING orioledb;
                    INSERT INTO o_test SELECT id, 'orig'
                        FROM generate_series(1, 100) id;
                    SELECT pg_create_physical_replication_slot('replica');
                """)
				replica.append_conf(primary_slot_name='replica')
				replica.start()
				self.catchup_orioledb(replica)

				con = master.connect()
				con.begin()
				con.execute("UPDATE o_test SET val = 'unfinished'")
				con.execute("SELECT orioledb_flush_local_wal()")
				master.safe_psql("CHECKPOINT")
				self.catchup_orioledb(replica)
				event = 'pg_rewind_keys_before_wal_flush'
				replica.safe_psql(
				    f"SELECT pg_stopevent_set('{event}', 'true')")
				subprocess.run([
				    get_bin_path('pg_ctl'), '-D', replica.data_dir, '-W',
				    'promote'
				],
				               check=True)
				replica.poll_query_until(
				    "SELECT coalesce(array_length(waiter_pids, 1), 0) > 0 "
				    "FROM pg_stopevents() "
				    f"WHERE stopevent = '{event}'",
				    expected=True)
				replica.stop(['-m', 'immediate'])
				replica.start()
				if replica.execute("SELECT pg_is_in_recovery()")[0][0]:
					replica.promote()
				con.commit()
				con.close()

				replica.stop()
				_, _, err = self.pg_rewind(replica.data_dir,
				                           master.port,
				                           expect_error=True)
				self.assertIn(
				    'the target server was promoted at divergence point',
				    err.decode())

	def test_pg_rewind_missing_rewind_keys_fails(self):
		"""
        The keys of the promotion are gone with the WAL around its
        switchpoint: pg_rewind must stop instead of taking it for a promotion
        without keys.
        """
		with self.node as master:
			self.enable_archive(master)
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
				for i in range(4):
					replica.safe_psql("INSERT INTO h_test VALUES (1);")
					replica.safe_psql("SELECT pg_switch_wal();")
					replica.safe_psql("CHECKPOINT;")
				master.safe_psql("INSERT INTO h_test VALUES (2);")

				replica.safe_psql(
				    "SELECT pg_create_physical_replication_slot('origin')")
				_, _, err = self.pg_rewind_master(master,
				                                  replica.port,
				                                  'origin',
				                                  expect_error=True)
				self.assertIn('could not read the OrioleDB rewind keys',
				              err.decode())
				self.assertIn('use --restore-target-wal', err.decode())

	def test_pg_rewind_keys_from_archive(self):
		"""
        The promoted replica recycled the segment holding its rewind keys,
        which is still in the archive: with --restore-target-wal pg_rewind
        reads the keys from there.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				replica.append_conf(wal_keep_size='0')
				start = self.start_master_as_standby

				def start_with_archive(master, *args, **kwargs):
					# pg_rewind copied the source's postgresql.conf: the
					# rewound node needs the archive to catch up too
					master.append_conf(
					    restore_command=f'cp {self.archive_dir}/%f %p',
					    filename=PG_AUTO_CONF_FILE)
					start(master, *args, **kwargs)

				self.start_master_as_standby = start_with_archive

				def recycle():
					for i in range(4):
						replica.safe_psql(
						    f"UPDATE o_test SET pad = 'r{i}' WHERE id = 7;"
						    "SELECT pg_switch_wal(); CHECKPOINT;")

				_, _, err = self.rewind_in_progress_trx(
				    master,
				    replica,
				    self.create_table_sql('o_test', 1000),
				    "UPDATE o_test SET val = 'trx' WHERE mod(id, 10) = 1;",
				    before_rewind=recycle,
				    restore_target_wal=True)
				self.assertIn('found in the archive', err.decode())
				self.assert_same_tables(master, replica)
				self.assertEqual(
				    master.execute("SELECT count(*) FROM o_test "
				                   "WHERE val = 'orig'")[0][0], 1000)
				self.exercise_rewound(master, replica)

	def test_pg_rewind_in_progress_trx_promoted_target(self):
		self.check_promoted_target_source_transaction(True)

	def test_pg_rewind_aborted_source_trx_promoted_target(self):
		self.check_promoted_target_source_transaction(False)

	def check_promoted_target_source_transaction(self, commit):
		"""
        A promoted replica can be rewound onto the master after the
        transaction it rolled back has finished on the master.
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

				master_slot = 'origin'
				master.safe_psql(
				    f"SELECT pg_create_physical_replication_slot('{master_slot}');"
				)
				try:
					for dry_run in (True, False):
						_, _, err = self.pg_rewind_master(replica,
						                                  master.port,
						                                  master_slot,
						                                  expect_error=True,
						                                  dry_run=dry_run)
						self.assertIn("is still in progress", err.decode())
					self.assertFalse(
					    os.path.exists(
					        os.path.join(replica.data_dir, 'orioledb_data',
					                     'rewind')))
					if commit:
						con.commit()
					else:
						con.rollback()
				finally:
					con.close()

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
				expected = [(1000, 200 if commit else 0)]
				self.assertEqual(master.execute(query), expected)
				self.assertEqual(replica.execute(query), expected)

	def test_pg_rewind_same_node_twice(self):
		"""
        The first rewind writes rows into the master under oxid 0.  The
        master follows the replica, which updates the same rows in a
        transaction that the master's promotion rolls back: the rows get
        their oxid 0 versions back.  The replica commits the transaction and
        the master is rewound onto it again, with those rows in its keys.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				self.rewind_in_progress_trx(
				    master, replica, self.create_table_sql('o_test', 1000),
				    "UPDATE o_test SET val = 'trx' WHERE mod(id, 10) = 1;")
				self.assert_same_tables(master, replica)

				con = replica.connect()
				con.begin()
				con.execute(
				    "UPDATE o_test SET val = 'trx2' WHERE mod(id, 10) = 1;")
				con.execute("SELECT orioledb_flush_local_wal()")
				self.catchup_orioledb(master)
				master.promote()
				master.safe_psql("CHECKPOINT;")
				con.commit()
				con.close()

				master_slot = 'origin2'
				replica.safe_psql(
				    f"SELECT pg_create_physical_replication_slot('{master_slot}');"
				)
				_, _, err = self.pg_rewind_master(master, replica.port,
				                                  master_slot)
				self.assertNotIn(REWIND_KEYS_WARNING, err.decode())
				# Stay on the replica's timeline, not the master's own one
				master.append_conf(recovery_target_timeline='current')
				primary_conninfo = {
				    "host": replica.host,
				    "port": replica.port,
				    "gssencmode": 'disable',
				    "target_session_attrs": 'any'
				}
				self.start_master_as_standby(master, replica, primary_conninfo,
				                             master_slot)
				self.catchup_orioledb(master)
				self.assert_same_tables(master, replica)
				query = "SELECT count(*), count(*) FILTER (WHERE val = 'trx2') FROM o_test"
				self.assertEqual(replica.execute(query), [(1000, 100)])
				self.assertEqual(master.execute(query), [(1000, 100)])

	# 1100 keys of about 2 kB: the promotion logs them in three WAL records
	WIDE_KEYS_ROWS = 1100
	WIDE_KEYS_SQL = f"""
        CREATE EXTENSION pg_walinspect;
        CREATE TABLE o_test (
            id text PRIMARY KEY,
            val text
        ) USING orioledb;
        INSERT INTO o_test SELECT id || repeat(md5(id::text), 62), 'orig'
            FROM generate_series(1, {WIDE_KEYS_ROWS}) id;
    """

	def assert_keys_records(self, promoted):
		switchpoint = self.switchpoint_of(promoted)
		self.assertEqual(
		    promoted.execute(f"""
                SELECT count(*)
                    FROM pg_get_wal_records_info(
                        '{switchpoint}', pg_current_wal_insert_lsn())
                    WHERE record_type = 'OrioleDB rewind keys'
            """), [(3, )])

	def assert_keys_added(self, err):
		# pg_rewind put all the records together
		self.assertEqual(
		    re.findall(r'added (\d+) keys of rows rolled back', err.decode()),
		    [str(self.WIDE_KEYS_ROWS)])

	def test_pg_rewind_keys_several_records(self):
		"""
        The keys of the promotion take several WAL records.  The master is
        rewound onto the promoted replica, which hands the keys over.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				_, _, err = self.rewind_in_progress_trx(
				    master, replica, self.WIDE_KEYS_SQL,
				    "UPDATE o_test SET val = 'trx';")
				self.assert_keys_records(replica)
				self.assert_keys_added(err)
				self.assert_same_tables(master, replica)
				query = "SELECT count(*) FILTER (WHERE val = 'orig') FROM o_test"
				self.assertEqual(master.execute(query),
				                 [(self.WIDE_KEYS_ROWS, )])

	def test_pg_rewind_keys_several_records_promoted_target(self):
		"""
        The same, but the promoted replica is rewound back onto the master:
        pg_rewind reads the keys from the replica's own WAL.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    SELECT pg_create_physical_replication_slot('replica');
                """)
				self.run_sql(master, self.WIDE_KEYS_SQL)
				replica.append_conf(primary_slot_name='replica')
				replica.start()
				self.catchup_orioledb(replica)

				con = master.connect()
				con.begin()
				con.execute("UPDATE o_test SET val = 'trx'")
				con.execute("SELECT orioledb_flush_local_wal()")
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)
				replica.promote()
				replica.safe_psql("CHECKPOINT;")
				con.commit()
				con.close()
				self.assert_keys_records(replica)

				master_slot = 'origin'
				master.safe_psql(
				    f"SELECT pg_create_physical_replication_slot('{master_slot}');"
				)
				_, _, err = self.pg_rewind_master(replica, master.port,
				                                  master_slot)
				self.assert_keys_added(err)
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
				self.assert_same_tables(master, replica)
				query = "SELECT count(*) FILTER (WHERE val = 'trx') FROM o_test"
				self.assertEqual(replica.execute(query),
				                 [(self.WIDE_KEYS_ROWS, )])

	def test_pg_rewind_in_progress_trx_standby_follows_promoted(self):
		"""
        A standby of the replica holds the transaction in progress just like
        the replica does.  The replica is promoted and rolls the transaction
        back; the standby gets the rollback and the rewind keys through WAL.
        It replays the keys without applying them, keeps replaying what the
        promoted node does next, and has the keys in its own WAL.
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

				standby = self.spawn_standby_of(replica, 'standby')
				standby.start()
				lsn = replica.execute("SELECT pg_last_wal_replay_lsn()")[0][0]
				standby.poll_query_until(
				    f"SELECT pg_last_wal_replay_lsn() >= '{lsn}'::pg_lsn",
				    expected=True)

				replica.promote()
				replica.safe_psql("CHECKPOINT;")
				con.commit()
				con.close()

				lsn = replica.execute("SELECT pg_current_wal_lsn()")[0][0]
				standby.poll_query_until(
				    f"SELECT pg_last_wal_replay_lsn() >= '{lsn}'::pg_lsn",
				    expected=True)
				query = "SELECT count(*), count(*) FILTER (WHERE val = 'trx') FROM o_test"
				self.assertEqual(replica.execute(query), [(1000, 0)])
				self.assertEqual(standby.execute(query), [(1000, 0)])

				keys = self.divergence_keys(replica)
				self.assertTrue(keys)
				self.assertEqual(self.divergence_keys(standby, replica), keys)

				# What the promoted node does next reaches the standby
				replica.safe_psql(
				    "INSERT INTO o_test VALUES (2000, 'new', 'x')")
				lsn = replica.execute("SELECT pg_current_wal_lsn()")[0][0]
				standby.poll_query_until(
				    f"SELECT pg_last_wal_replay_lsn() >= '{lsn}'::pg_lsn",
				    expected=True)
				self.assertEqual(standby.execute(query), [(1001, 0)])

	def test_pg_rewind_keys_physical_slot_passes_record(self):
		"""
        A standby of the replica streams through a physical slot of the
        replica.  The replica is promoted and logs the rewind keys; the
        slot's restart_lsn moves past them and the standby replays them.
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
                """)
				con.execute("SELECT orioledb_flush_local_wal()")
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)

				replica.safe_psql(
				    "SELECT pg_create_physical_replication_slot('standby')")
				standby = self.spawn_standby_of(replica, 'standby')
				standby.append_conf(primary_slot_name='standby')
				standby.start()
				lsn = replica.execute("SELECT pg_last_wal_replay_lsn()")[0][0]
				standby.poll_query_until(
				    f"SELECT pg_last_wal_replay_lsn() >= '{lsn}'::pg_lsn",
				    expected=True)

				replica.promote()
				replica.safe_psql("CHECKPOINT;")
				con.commit()
				con.close()

				# The keys record is logged before the promotion completes
				keys = self.divergence_keys(replica)
				self.assertTrue(keys)
				lsn = replica.execute("SELECT pg_current_wal_lsn()")[0][0]
				replica.poll_query_until(
				    "SELECT restart_lsn >= "
				    f"'{lsn}'::pg_lsn FROM pg_replication_slots "
				    "WHERE slot_name = 'standby'",
				    expected=True)
				standby.poll_query_until(
				    f"SELECT pg_last_wal_replay_lsn() >= '{lsn}'::pg_lsn",
				    expected=True)
				self.assertEqual(self.divergence_keys(standby, replica), keys)

	def test_pg_rewind_keys_second_promotion_in_source_history(self):
		"""
        The replica is promoted and rolls a transaction back, its standby
        follows it and is promoted in turn.  The old master commits the
        transaction and is rewound onto the second promoted node: the source
        has two keys records, and the rewind uses the one of the switchpoint
        where the old master forked.
        """
		master_slot = 'origin'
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
                """)
				con.execute("SELECT orioledb_flush_local_wal()")
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)

				second = self.spawn_standby_of(replica, 'second')
				try:
					second.start()
					lsn = replica.execute(
					    "SELECT pg_last_wal_replay_lsn()")[0][0]
					second.poll_query_until(
					    f"SELECT pg_last_wal_replay_lsn() >= '{lsn}'::pg_lsn",
					    expected=True)

					replica.promote()
					replica.safe_psql("CHECKPOINT;")
					first_keys = self.divergence_keys(replica)
					self.assertTrue(first_keys)
					first_switchpoint = self.switchpoint_of(replica)
					lsn = replica.execute("SELECT pg_current_wal_lsn()")[0][0]
					second.poll_query_until(
					    f"SELECT pg_last_wal_replay_lsn() >= '{lsn}'::pg_lsn",
					    expected=True)

					second.promote()
					second.safe_psql("CHECKPOINT;")
					con.commit()
					con.close()

					# Two promotions in the second node's history
					second_switchpoint = self.switchpoint_of(second)
					self.assertNotEqual(first_switchpoint, second_switchpoint)
					self.assertEqual(
					    second.execute(
					        f"SELECT orioledb_pg_rewind_divergence_keys('{first_switchpoint}'::pg_lsn)"
					    )[0][0].tobytes(), first_keys)
					self.assertIsNotNone(
					    second.execute(
					        f"SELECT orioledb_pg_rewind_divergence_keys('{second_switchpoint}'::pg_lsn)"
					    )[0][0])

					second.safe_psql(f"""
                        SELECT pg_create_physical_replication_slot('{master_slot}');
                    """)
					_, _, err = self.pg_rewind_master(master, second.port,
					                                  master_slot)
					self.assertNotIn(REWIND_KEYS_WARNING, err.decode())
					self.start_master_as_standby(
					    master, second, {
					        "host": second.host,
					        "port": second.port,
					        "gssencmode": 'disable',
					        "target_session_attrs": 'any'
					    }, master_slot)
					self.catchup_orioledb(master)

					query = "SELECT count(*), count(*) FILTER (WHERE val = 'trx') FROM o_test"
					self.assertEqual(second.execute(query), [(1000, 0)])
					self.assertEqual(master.execute(query), [(1000, 0)])
					self.assertEqual(self.table_digest(master, 'o_test'),
					                 self.table_digest(second, 'o_test'))
				finally:
					# tearDown removes it, keeping the logs of a failed test
					second.stop()

	def test_pg_rewind_in_progress_joint_commit(self):
		"""
        A transaction changes an OrioleDB table and a heap table, and the
        fork falls between its OrioleDB joint commit record and the builtin
        commit record.  The promoted replica has the joint commit but no
        builtin commit, so it rolls the transaction back and must log its
        keys; the master commits it.
        """
		with self.node as master:
			master.append_conf("orioledb.enable_stopevents = true")
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    SELECT pg_create_physical_replication_slot('replica');
                """)
				master.safe_psql(
				    self.create_table_sql('o_test', 1000) +
				    self.create_table_sql('h_test', 1000, 'heap'))
				replica.append_conf(primary_slot_name='replica')
				replica.start()

				con = master.connect()
				pid = con.execute("SELECT pg_backend_pid()")[0][0]
				con.begin()
				for t in ('o_test', 'h_test'):
					con.execute(
					    f"UPDATE {t} SET val = 'trx' WHERE mod(id, 10) = 1")
				con.execute("SELECT orioledb_flush_local_wal()")
				master.safe_psql("CHECKPOINT")
				master.safe_psql(
				    "SELECT pg_stopevent_set('joint_commit_written', 'true')")
				commit = ThreadQueryExecutor(con, "COMMIT")
				commit.start()
				wait_stopevent(master, pid)
				master.safe_psql("SELECT pg_switch_wal()")
				self.catchup_orioledb(replica)
				replica.promote()
				replica.safe_psql("CHECKPOINT")
				master.safe_psql(
				    "SELECT pg_stopevent_reset('joint_commit_written')")
				commit.join()
				con.close()
				self.assertEqual(
				    master.execute("SELECT count(*) FROM o_test "
				                   "WHERE val = 'trx'")[0][0], 100)
				self.assertTrue(self.divergence_keys(replica))

				self.rewind_and_follow(master, replica)
				for node in (master, replica):
					for t in ('o_test', 'h_test'):
						self.assertEqual(
						    node.execute(f"SELECT count(*), count(*) FILTER "
						                 f"(WHERE val = 'orig') FROM {t}")[0],
						    (1000, 1000))

	def test_pg_rewind_source_pgdata_in_progress_trx(self):
		"""
        A transaction in progress at the fork, rewound from the data
        directory of a cleanly shut down source: the OrioleDB files are
        copied in full.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				self.rewind_in_progress_trx(
				    master,
				    replica,
				    self.create_table_sql('o_test', 1000),
				    "UPDATE o_test SET val = 'trx' WHERE mod(id, 10) = 1;",
				    source_pgdata=True)
				self.assert_same_tables(master, replica)
				self.assertEqual(
				    master.execute("SELECT count(*) FROM o_test "
				                   "WHERE val = 'orig'")[0][0], 1000)
				self.exercise_rewound(master, replica, row_level=False)

	def test_pg_rewind_keys_removed_with_wal(self):
		"""
        The keys of a promotion are WAL: without WAL archiving they go away
        together with the WAL around its switchpoint.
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
				self.assertEqual(self.divergence_keys(replica), b'')

				for i in range(4):
					replica.safe_psql("INSERT INTO h_test VALUES (1);")
					replica.safe_psql("SELECT pg_switch_wal();")
					replica.safe_psql("CHECKPOINT;")
				with self.assertRaises(Exception):
					self.divergence_keys(replica)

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

	def test_pg_rewind_in_progress_indexes(self):
		"""
        The rewind has to revert the transaction in every index of the
        table: a plain one, a partial one whose predicate the transaction
        crosses, a bridged one, and the TOAST rows behind a long value.
        """
		expected_rows = 300
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				self.rewind_in_progress_trx(
				    master, replica, """
                        CREATE TABLE o_idx (
                            id integer PRIMARY KEY,
                            val text,
                            big text,
                            tags text[] COLLATE "C",
                            hidden boolean DEFAULT false
                        ) USING orioledb;
                        CREATE INDEX o_idx_val ON o_idx (val);
                        CREATE INDEX o_idx_live ON o_idx (val) WHERE NOT hidden;
                        CREATE INDEX o_idx_tags ON o_idx USING gin (tags);
                        INSERT INTO o_idx
                            SELECT id, 'orig' || id, repeat('o', 3000),
                                   ARRAY['orig', 't' || id], false
                                FROM generate_series(1, 300) id;
                    """, """
                        UPDATE o_idx SET val = 'trx' || id,
                                         big = repeat('u', 4000),
                                         tags = ARRAY['trx', 'u' || id],
                                         hidden = true
                            WHERE mod(id, 3) = 0;
                        DELETE FROM o_idx WHERE mod(id, 3) = 1;
                        UPDATE o_idx SET id = id + 1000 WHERE mod(id, 9) = 2;
                        INSERT INTO o_idx
                            SELECT id, 'new' || id, repeat('n', 3000),
                                   ARRAY['new'], false
                                FROM generate_series(2001, 2100) id;
                    """)
				self.assertEqual(self.table_digest(master, 'o_idx'),
				                 self.table_digest(replica, 'o_idx'))
				for node in (master, replica):
					self.assertEqual(
					    node.execute("""
                            SELECT count(*),
                                   count(*) FILTER (WHERE hidden),
                                   count(*) FILTER (WHERE val = 'orig3'),
                                   count(*) FILTER (WHERE length(big) = 3000)
                                FROM o_idx
                        """), [(expected_rows, 0, 1, expected_rows)])
					self.check_scans_agree(node, [
					    "SELECT count(*) FROM o_idx WHERE val = 'orig3'",
					    "SELECT count(*) FROM o_idx"
					    "    WHERE val = 'orig4' AND NOT hidden",
					    "SELECT count(*) FROM o_idx"
					    "    WHERE tags @> ARRAY['orig']",
					    "SELECT count(*) FROM o_idx WHERE tags @> ARRAY['trx']",
					])

	def test_pg_rewind_both_nodes_promoted_at_same_point(self):
		"""
        Two standbys of the same primary are promoted at the same point, then
        one is rewound onto the other.  Both rolled the same transactions
        back, so each logged a keys record at the same switchpoint and their
        versions of those rows already agree at promotion.
        """
		master_slot = 'origin'
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    SELECT pg_create_physical_replication_slot('replica');
                """)
				self.run_sql(master, self.create_table_sql('o_test', 1000))
				# Both standbys stop replaying at the same restore point and
				# promote there, however much later WAL they have received:
				# the master keeps logging (the bgwriter's running xacts
				# every 15 s), and a promotion that replays more gets a later
				# switchpoint.
				replica.append_conf(primary_slot_name='replica',
				                    recovery_target_name='same_point',
				                    recovery_target_action='promote')
				replica.start()
				self.catchup_orioledb(replica)

				twin = self.spawn_standby_of(master, 'twin')
				try:
					# The archive is what makes the two promotions pick
					# different timeline ids, and without that pg_rewind sees
					# one timeline and declines.
					twin.append_conf(
					    restore_command=f'cp {self.archive_dir}/%f %p',
					    recovery_target_timeline='latest',
					    recovery_target_name='same_point',
					    recovery_target_action='pause')
					twin.start()
					con = master.connect()
					con.begin()
					con.execute(
					    "UPDATE o_test SET val = 'trx' WHERE mod(id, 10) = 1")
					con.execute("SELECT orioledb_flush_local_wal()")
					master.safe_psql("CHECKPOINT;")
					master.execute(
					    "SELECT pg_create_restore_point('same_point')")

					# The same switchpoint for both, different timeline ids:
					# the twin waits at the restore point until the replica
					# has promoted, and the shared archive hands it the next
					# free one.
					replica.poll_query_until("SELECT pg_is_in_recovery()",
					                         expected=False)
					replica._master = None
					replica.safe_psql("CHECKPOINT;")
					twin.poll_query_until(
					    "SELECT pg_get_wal_replay_pause_state()",
					    expected='paused')
					twin.promote()
					twin.safe_psql("CHECKPOINT;")
					# The restore point is behind both now: later starts must
					# not stop there
					for node in (replica, twin):
						node.append_conf(recovery_target_name='')
					con.commit()
					con.close()
					self.assertEqual(self.switchpoint_of(twin),
					                 self.switchpoint_of(replica))
					keys = [self.divergence_keys(n) for n in (replica, twin)]
					self.assertTrue(all(keys), keys)
					self.assertEqual(keys[0], keys[1])
					self.assertNotEqual(
					    twin.execute(
					        "SELECT timeline_id FROM pg_control_checkpoint()"),
					    replica.execute(
					        "SELECT timeline_id FROM pg_control_checkpoint()"))

					replica.safe_psql(
					    "INSERT INTO o_test VALUES (2000, 'replica', 'x')")
					twin.safe_psql(
					    "INSERT INTO o_test VALUES (3000, 'twin', 'x')")

					replica.safe_psql(f"""
                        SELECT pg_create_physical_replication_slot('{master_slot}');
                    """)
					self.pg_rewind_master(twin, replica.port, master_slot)
					self.start_master_as_standby(
					    twin, replica, {
					        "host": replica.host,
					        "port": replica.port,
					        "gssencmode": 'disable',
					        "target_session_attrs": 'any'
					    }, master_slot)
					self.catchup_orioledb(twin)

					self.assertEqual(self.table_digest(twin, 'o_test'),
					                 self.table_digest(replica, 'o_test'))
					query = """
                        SELECT count(*),
                               count(*) FILTER (WHERE val = 'orig')
                            FROM o_test
                    """
					self.assertEqual(twin.execute(query), [(1001, 1000)])
				finally:
					# tearDown removes it, keeping the logs of a failed test
					twin.stop()

	def test_pg_rewind_keys_capture_fails(self):
		"""
        A promotion that cannot write the keys of the rows it rolls back still
        promotes, with a warning, and pg_rewind refuses to rewind its old
        primary.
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
				replica.append_conf('orioledb.debug_rewind_keys_fail = on')
				replica.start()
				con = master.connect()
				con.begin()
				con.execute("UPDATE o_test SET val = 'trx'")
				con.execute("SELECT orioledb_flush_local_wal()")
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)
				replica.promote()
				con.commit()
				con.close()
				replica.safe_psql(
				    "INSERT INTO o_test VALUES (1000, 'replica', 'x')")
				with open(replica.pg_log_file) as f:
					log = f.read()
				self.assertIn('could not write rewind keys file', log)
				self.assertIn('are incomplete, they are not logged', log)

				replica.safe_psql(
				    "SELECT pg_create_physical_replication_slot('origin')")
				_, _, err = self.pg_rewind_master(master,
				                                  replica.port,
				                                  'origin',
				                                  expect_error=True)
				self.assertIn('no complete OrioleDB rewind keys', err.decode())
