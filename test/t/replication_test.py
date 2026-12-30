#!/usr/bin/env python3
# coding: utf-8

import os
import re
import signal
import subprocess
import tempfile
import time
from testgres import NodeStatus

from .base_test import BaseTest, ThreadQueryExecutor, wait_checkpointer_stopevent, wait_stopevent

# Under Valgrind, the eviction tests below use smaller buffers and
# proportionally less data.
VALGRIND = os.environ.get('USE_VALGRIND', '') == '1'


class ReplicationTest(BaseTest):

	def test_replication_move_database_tablespace(self):
		"""A database tablespace move must preserve rows on the standby."""
		master = self.node
		master.append_conf("allow_in_place_tablespaces = on\n"
		                   "synchronous_commit = on\n")
		master.start()
		master.safe_psql("CREATE TABLESPACE ts1 LOCATION '';")
		master.safe_psql("CREATE TABLESPACE ts2 LOCATION '';")
		master.safe_psql("CREATE DATABASE moved TABLESPACE ts1;")
		master.safe_psql('moved', "CREATE EXTENSION orioledb;")
		master.safe_psql(
		    'moved', """
			CREATE TABLE t (id int, val int, data text) USING orioledb
				WITH (index_bridging);
			CREATE INDEX t_val_idx ON t (val) WITH (orioledb_index = off);
			INSERT INTO t SELECT x, 2 * x, 'test' || x
				FROM generate_series(1, 10000) x;
		""")

		replica = self.getReplica()
		replica.start()
		master.safe_psql("ALTER SYSTEM SET synchronous_standby_names = '*';")
		master.reload()

		master.safe_psql("CHECKPOINT;")
		self.catchup_orioledb(replica)
		replica.poll_query_until("SELECT orioledb_recovery_synchronized();",
		                         dbname='moved',
		                         expected=True)
		replica.safe_psql("CHECKPOINT;")
		self.assertEqual(
		    master.execute('moved', "SELECT * FROM t WHERE id = 500;"),
		    [(500, 1000, 'test500')])
		self.assertEqual(
		    replica.execute('moved', "SELECT * FROM t WHERE id = 500;"),
		    [(500, 1000, 'test500')])
		with replica.connect('moved') as con:
			con.execute("SET enable_seqscan = off;")
			self.assertEqual(con.execute("SELECT * FROM t WHERE val = 1000;"),
			                 [(500, 1000, 'test500')])

		master.safe_psql("ALTER DATABASE moved SET TABLESPACE ts2;")

		master.safe_psql("CHECKPOINT;")
		self.catchup_orioledb(replica)
		replica.poll_query_until("SELECT orioledb_recovery_synchronized();",
		                         dbname='moved',
		                         expected=True)
		replica.safe_psql("CHECKPOINT;")
		self.assertEqual(
		    master.execute('moved', "SELECT * FROM t WHERE id = 500;"),
		    [(500, 1000, 'test500')])
		self.assertEqual(
		    replica.execute('moved', "SELECT * FROM t WHERE id = 500;"),
		    [(500, 1000, 'test500')])
		with replica.connect('moved') as con:
			con.execute("SET enable_seqscan = off;")
			self.assertEqual(con.execute("SELECT * FROM t WHERE val = 1000;"),
			                 [(500, 1000, 'test500')])

	def test_replication_move_rewritten_database_tablespace_back(self):
		"""Evicted descriptors must be invalidated using the rewritten relnode."""
		master = self.node
		master.append_conf("allow_in_place_tablespaces = on\n"
		                   "synchronous_commit = on\n")
		master.start()
		master.safe_psql("CREATE TABLESPACE ts1 LOCATION '';")
		master.safe_psql("CREATE TABLESPACE ts2 LOCATION '';")
		master.safe_psql("CREATE DATABASE moved TABLESPACE ts1;")
		master.safe_psql('moved', "CREATE EXTENSION orioledb;")
		master.safe_psql('moved', "CREATE TABLE t (id int) USING orioledb;")
		# A separate transaction makes TRUNCATE assign a different relnode.
		master.safe_psql('moved', "TRUNCATE t;")
		self.assertTrue(
		    master.execute(
		        'moved', "SELECT oid <> pg_relation_filenode(oid) "
		        "FROM pg_class WHERE oid = 't'::regclass;")[0][0])
		master.safe_psql('moved', "INSERT INTO t VALUES (1);")

		replica = self.getReplica()
		replica.start()
		master.safe_psql("ALTER SYSTEM SET synchronous_standby_names = '*';")
		master.reload()

		master.safe_psql("CHECKPOINT;")
		self.catchup_orioledb(replica)
		replica.poll_query_until("SELECT orioledb_recovery_synchronized();",
		                         dbname='moved',
		                         expected=True)
		replica.safe_psql("CHECKPOINT;")
		self.assertEqual(replica.execute('moved', "SELECT * FROM t;"), [(1, )])

		master.safe_psql("ALTER DATABASE moved SET TABLESPACE ts2;")
		master.safe_psql('moved', "INSERT INTO t VALUES (2);")
		master.safe_psql("CHECKPOINT;")
		self.catchup_orioledb(replica)
		replica.poll_query_until("SELECT orioledb_recovery_synchronized();",
		                         dbname='moved',
		                         expected=True)
		replica.safe_psql("CHECKPOINT;")
		self.assertEqual(
		    replica.execute('moved', "SELECT * FROM t ORDER BY id;"), [(1, ),
		                                                               (2, )])

		# Reusing the old tablespace exposes descriptors left behind by eviction.
		master.safe_psql("ALTER DATABASE moved SET TABLESPACE ts1;")
		master.safe_psql("CHECKPOINT;")
		self.catchup_orioledb(replica)
		replica.poll_query_until("SELECT orioledb_recovery_synchronized();",
		                         dbname='moved',
		                         expected=True)
		replica.safe_psql("CHECKPOINT;")
		self.assertEqual(
		    master.execute('moved', "SELECT * FROM t ORDER BY id;"), [(1, ),
		                                                              (2, )])
		self.assertEqual(
		    replica.execute('moved', "SELECT * FROM t ORDER BY id;"), [(1, ),
		                                                               (2, )])

	def test_replication_simple(self):
		with self.node as master:
			master.start()

			# create a backup
			with self.getReplica().start() as replica:
				master.execute("CREATE EXTENSION orioledb;")
				master.execute("CREATE TABLE o_test\n"
				               "    (id integer NOT NULL)\n"
				               "USING orioledb;")
				master.execute("INSERT INTO o_test VALUES (1);")

				# wait for synchronization
				self.catchup_orioledb(replica)
				self.assertEqual(
				    1,
				    replica.execute("SELECT * FROM o_test;")[0][0])
				replica.poll_query_until(
				    "SELECT orioledb_has_retained_undo();", expected=False)

	def test_replication_in_progress(self):
		with self.node as master:
			master.start()

			# create a backup
			with self.getReplica().start() as replica:
				master.safe_psql("""CREATE EXTENSION orioledb;
					CREATE TABLE o_test (
						id integer NOT NULL,
						val text,
						PRIMARY KEY (id)
					) USING orioledb;""")
				replica.catchup()

				master.safe_psql("""INSERT INTO o_test (
									SELECT id, id || 'val'
									FROM
									generate_series(1, 10000, 1) id);""")
				master.safe_psql("""DELETE FROM o_test WHERE id > 5000;""")
				master.safe_psql("""INSERT INTO o_test (
									SELECT id, id || 'val'
									FROM
									generate_series(5001, 7500, 1) id);""")
				replica.catchup()

				# ensure that we do not see in-progress transaction on the replica
				count = replica.execute(
				    """SELECT COUNT(*) FROM o_test;""")[0][0]
				self.assertTrue(count == 0 or count == 10000 or count == 5000
				                or count == 7500)
				count = replica.execute(
				    """SELECT count(*) FROM (SELECT * FROM o_test ORDER BY id DESC) id;"""
				)[0][0]
				self.assertTrue(count == 0 or count == 10000 or count == 5000
				                or count == 7500)
				replica.poll_query_until(
				    "SELECT orioledb_has_retained_undo();", expected=False)

	def test_replication_drop(self):
		with self.node as master:
			master.start()

			# create a backup
			with self.getReplica().start() as replica:
				master.safe_psql("""CREATE EXTENSION orioledb;
					CREATE TABLE o_test (
						id integer NOT NULL,
						val text
					) USING orioledb;""")
				master.safe_psql("""INSERT INTO o_test (
									SELECT id, id || 'val'
									FROM
									generate_series(1, 10000, 1) id);""")
				master.execute("DROP TABLE o_test;")

				# check that DROP executed on master
				self.assertTrue(self.all_tables_dropped(master))

				# wait for synchronization
				self.catchup_orioledb(replica)

				# check that DROP replicated
				self.assertTrue(self.all_tables_dropped(replica))
				self.assertFalse(
				    replica.execute("SELECT orioledb_has_retained_undo();")[0]
				    [0])

	def test_replication_create_drop_commit(self):
		with self.node as master:
			master.start()

			# create a backup
			with self.getReplica().start() as replica:
				master.safe_psql("CREATE EXTENSION orioledb;")
				con = master.connect()

				con.begin()
				con.execute("""CREATE TABLE o_test (
									id integer NOT NULL,
									val text
							   ) USING orioledb;""")
				con.execute("""INSERT INTO o_test (
									SELECT id, id || 'val'
									FROM
									generate_series(1, 10000, 1) id);""")
				con.execute("DROP TABLE o_test;")
				con.commit()
				con.close()

				# check that DROP executed on master
				self.assertTrue(self.all_tables_dropped(master))

				# wait for synchronization
				self.catchup_orioledb(replica)

				# check that DROP replicated
				self.assertTrue(self.all_tables_dropped(replica))
				self.assertFalse(
				    replica.execute("SELECT orioledb_has_retained_undo();")[0]
				    [0])

	def test_replication_create_rollback(self):
		with self.node as master:
			master.start()

			# create a backup
			with self.getReplica().start() as replica:
				master.safe_psql("CREATE EXTENSION orioledb;")
				with master.connect() as con1:
					con1.execute("""CREATE TABLE o_test (
							id integer NOT NULL,
							val text
						) USING orioledb;""")
					con1.execute("""INSERT INTO o_test (
									SELECT id, id || 'val'
									FROM
									generate_series(1, 10000, 1) id);""")
					con1.rollback()

				# check that table dropped after rollback
				self.assertTrue(self.all_tables_dropped(master))

				# wait for synchronization
				self.catchup_orioledb(replica)

				# check that drop replicated
				self.assertTrue(self.all_tables_dropped(replica))
				self.assertFalse(
				    replica.execute("SELECT orioledb_has_retained_undo();")[0]
				    [0])

	def test_replication_create_truncate_commit(self):
		with self.node as master:
			master.start()

			# create a backup
			with self.getReplica().start() as replica:
				master.safe_psql("CREATE EXTENSION orioledb;")
				with master.connect() as con:
					con.begin()
					con.execute("""CREATE TABLE o_test (
										id integer NOT NULL,
										val text
								) USING orioledb;""")
					con.execute("""INSERT INTO o_test (
									SELECT id, id || 'val'
									FROM
									generate_series(1, 10000, 1) id);""")
					con.execute("TRUNCATE o_test;")
					con.execute("""INSERT INTO o_test (
									SELECT id, id || 'val'
									FROM
									generate_series(1, 10000, 1) id);""")
					con.commit()
				self.assertEqual(1, self.get_tbl_count(master))

				# wait for synchronization
				self.catchup_orioledb(replica)
				replica.safe_psql("SELECT * FROM o_test;")

				self.assertEqual(1, self.get_tbl_count(replica))
				self.assertTrue(self.has_only_one_relnode(replica))

				self.assertFalse(
				    replica.execute("SELECT orioledb_has_retained_undo();")[0]
				    [0])

	def test_replication_drop_truncate_rollback(self):
		with self.node as master:
			master.start()

			# create a backup
			with self.getReplica().start() as replica:
				master.safe_psql("""CREATE EXTENSION orioledb;
					CREATE TABLE o_test (
						id integer NOT NULL,
						val text
					) USING orioledb;""")

				# wait for synchronization
				replica.catchup()
				replica.safe_psql("SELECT * FROM o_test;")

				with master.connect() as con1:
					con1.execute("""INSERT INTO o_test (
									SELECT id, id || 'val'
									FROM
									generate_series(1, 10000, 1) id);""")
					con1.execute("DROP TABLE o_test;")
					con1.rollback()

				self.catchup_orioledb(replica)
				replica.safe_psql("SELECT * FROM o_test;")

				self.assertTrue(self.has_only_one_relnode(replica))
				self.assertEqual(1, self.get_tbl_count(replica))

				with master.connect() as con1:
					con1.execute("TRUNCATE o_test;")
					con1.execute("""INSERT INTO o_test (
									SELECT id, id || 'val'
									FROM
									generate_series(1, 10000, 1) id);""")
					con1.rollback()

				# wait for synchronization
				self.catchup_orioledb(replica)
				replica.safe_psql("SELECT * FROM o_test;")

				self.assertTrue(self.has_only_one_relnode(replica))
				self.assertEqual(1, self.get_tbl_count(replica))

				self.assertFalse(
				    replica.execute("SELECT orioledb_has_retained_undo();")[0]
				    [0])

	def test_replication_multiple_checkpoints_rollback(self):
		with self.node as master:
			master.start()

			# create a backup
			with self.getReplica().start() as replica:
				master.safe_psql("""CREATE EXTENSION orioledb;
					CREATE TABLE o_test (
						id integer NOT NULL,
						val text
					) USING orioledb;""")

				# wait for synchronization
				replica.catchup()
				replica.safe_psql("SELECT * FROM o_test;")

				con1 = master.connect()
				con1.execute("""INSERT INTO o_test (
								SELECT id, id || 'val'
								FROM
								generate_series(1, 10000, 1) id);""")

				self.catchup_orioledb(replica)
				master.safe_psql("CHECKPOINT;")
				replica.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)

				replica.restart()

				self.catchup_orioledb(replica)
				master.safe_psql("CHECKPOINT;")
				replica.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)
				master.safe_psql("CHECKPOINT;")
				replica.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)

				replica.restart()

				# Still open on the primary, so neither side may show a row
				# of it -- and the standby has just come back from a
				# restartpoint, which is where it learns that.
				self.assertEqual(
				    master.execute("SELECT count(*) FROM o_test;")[0][0], 0)
				self.assertEqual(
				    replica.execute("SELECT count(*) FROM o_test;")[0][0], 0,
				    "the standby shows rows of a transaction still open on"
				    " the primary")

				con1.rollback()
				self.catchup_orioledb(replica)

				self.assertEqual(
				    master.execute("SELECT count(*) FROM o_test;")[0][0], 0)
				self.assertEqual(
				    replica.execute("SELECT count(*) FROM o_test;")[0][0], 0,
				    "rolled-back rows are visible on the standby")

	def test_replication_xid_count_race(self):
		with self.node as master:
			master.start()

			with self.getReplica() as replica:
				replica.append_conf("orioledb.enable_stopevents = true")
				replica.start()

				master.safe_psql("""CREATE EXTENSION orioledb;
					CREATE TABLE o_test (
						id integer NOT NULL,
						val text
					) USING orioledb;""")

				replica.catchup()

				con1 = master.connect()
				con1.execute("""INSERT INTO o_test (
								SELECT id, id || 'val'
								FROM generate_series(1, 10000, 1) id);""")

				self.catchup_orioledb(replica)
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)

				con2 = replica.connect()
				con2.execute(
				    "SELECT pg_stopevent_set('close_xids_before_count', 'true');"
				)

				t1 = ThreadQueryExecutor(con2, "CHECKPOINT;")
				t1.start()
				wait_checkpointer_stopevent(replica)

				master.safe_psql(
				    "INSERT INTO o_test VALUES(0, 'trigger_wal');")
				time.sleep(2)

				con3 = replica.connect()
				con3.execute(
				    "SELECT pg_stopevent_reset('close_xids_before_count');")
				t1.join()

				con2.close()
				con3.close()

				replica.stop()
				replica.start()

				self.catchup_orioledb(replica)
				con1.rollback()
				self.catchup_orioledb(replica)
				replica.safe_psql("SELECT * FROM o_test;")

	def test_replication_non_transactional_truncate(self):
		node = self.node
		node.start()
		with self.node as master:
			with self.getReplica().start() as replica:
				with master.connect() as con1:
					con1.begin()
					con1.execute("""
						CREATE EXTENSION IF NOT EXISTS orioledb;
						CREATE TABLE o_test_1(
							val_1 int
						) USING orioledb;
						INSERT INTO o_test_1 VALUES (1);
						TRUNCATE TABLE o_test_1;
						TRUNCATE TABLE o_test_1;
						INSERT INTO o_test_1 VALUES (1);
					""")
					con1.commit()
					self.catchup_orioledb(replica)

	def test_replica_truncate_checkpointer_punch_holes(self):
		with self.node as master:
			self.node.append_conf("log_min_messages = notice")
			self.node.append_conf("orioledb.undo_buffers = 256MB")
			master.start()

			# create a backup
			with self.getReplica() as replica:
				master.safe_psql("""
					CREATE EXTENSION IF NOT EXISTS orioledb;
				    CREATE TABLE IF NOT EXISTS o_test (
				    	key integer NOT NULL
				    ) USING orioledb;
				""")
				replica.append_conf("log_min_messages = notice")
				replica.append_conf("orioledb.enable_stopevents = true")
				replica.start()

				master.execute(
				    "INSERT INTO o_test (SELECT id FROM generate_series(1, 1000, 1) id);"
				)

				# wait for synchronization
				self.catchup_orioledb(replica)

				con1 = replica.connect()
				con2 = replica.connect()

				con2.execute(
				    "SELECT pg_stopevent_set('checkpoint_before_post_process', 'true');"
				)
				master.execute("CHECKPOINT")
				t1 = ThreadQueryExecutor(con1, "CHECKPOINT;")

				t1.start()
				wait_checkpointer_stopevent(replica)

				master.execute("TRUNCATE o_test;")
				self.catchup_orioledb(replica)

				con2.execute(
				    "SELECT pg_stopevent_reset('checkpoint_before_post_process');"
				)
				t1.join()

				self.assertEqual(con2.execute("TABLE o_test"), [])

	def test_replication_simple_truncate(self):
		with self.node as master:
			master.start()
			test_data = (
			    ("CREATE TABLE o_test (id int) USING orioledb;",
			     "ctid as primary key"),
			    ("CREATE TABLE o_test (id int primary key) USING orioledb;",
			     "explicit primary key"),
			    ("CREATE TEMPORARY TABLE o_test (id int primary key) USING orioledb;",
			     "temporary"),
			)

			check_stmt = "SELECT COUNT(*) FROM o_test;"

			master.execute("CREATE EXTENSION orioledb;")

			# create a backup
			with self.getReplica().start() as replica:
				con = master.connect(autocommit=True)
				for test in test_data:
					con.execute("DROP TABLE IF EXISTS o_test;" + test[0])
					con.execute("INSERT INTO o_test VALUES(1);")

					# wait for synchronization
					self.catchup_orioledb(replica)
					replica.poll_query_until(
					    "SELECT orioledb_has_retained_undo();", expected=False)

					if test[1] != 'temporary':
						self.assertEqual(1, replica.execute(check_stmt)[0][0])

					con.execute("TRUNCATE o_test;")

					self.catchup_orioledb(replica)
					replica.poll_query_until(
					    "SELECT orioledb_has_retained_undo();", expected=False)

					self.assertEqual(0,
					                 con.execute(check_stmt)[0][0],
					                 "Empty on master: " + test[1])

					if test[1] != 'temporary':
						self.assertEqual(0,
						                 replica.execute(check_stmt)[0][0],
						                 "Empty on replica:" + test[1])

	def test_replication_non_root_eviction(self):
		# The data is eight times the default 64MB of main_buffers.  Under
		# Valgrind it is eight times 8MB: less leaves too few pages for the 50
		# recovery workers, and they fail on an exhausted pool.
		if VALGRIND:
			n = 62500
			buffers = "orioledb.main_buffers = 8MB\n"
		else:
			n = 500000
			buffers = ""
		with self.node as master:
			self.node.append_conf(
			    'postgresql.conf', buffers + "log_min_messages = notice\n"
			    "max_worker_processes = 64\n"
			    "orioledb.undo_buffers = 256MB\n"
			    "orioledb.recovery_pool_size = 50\n")
			master.start()

			# create a backup
			with self.getReplica().start() as replica:
				master.safe_psql(
				    'postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;\n"
				    "CREATE TABLE IF NOT EXISTS o_test (\n"
				    "	key integer NOT NULL,\n"
				    "	val integer NOT NULL,\n"
				    "	val2 text NOT NULL,\n"
				    "	PRIMARY KEY (key)\n"
				    ") USING orioledb;\n")

				con = master.connect()
				con.begin()
				con.execute(
				    "INSERT INTO o_test (SELECT id, %s - id, repeat('x', 1000) FROM generate_series(%s, %s, 1) id);"
				    % (str(n), str(1), str(n)))
				con.commit()
				con.close()

				# wait for synchronization
				self.catchup_orioledb(replica)

				replica.poll_query_until(
				    "SELECT orioledb_has_retained_undo();", expected=False)
				self.assertEqual(
				    n,
				    replica.execute(
				        "SELECT count(*) FROM (SELECT * FROM o_test ORDER BY key) x;"
				    )[0][0])

	def test_replication_root_eviction(self):
		INDEX_NOT_LOADED = "Index o_evicted_pkey: not loaded"
		if VALGRIND:
			n = 50000
			buffers = ("orioledb.debug_disable_pools_limit = true\n"
			           "orioledb.main_buffers = 1MB\n")
		else:
			n = 400000
			buffers = "orioledb.main_buffers = 8MB\n"
		with self.node as master:
			master.append_conf(
			    'postgresql.conf', buffers + "checkpoint_timeout = 86400\n"
			    "max_wal_size = 1GB\n"
			    "enable_seqscan = off\n"
			    "max_parallel_workers_per_gather = 0\n"
			    "orioledb.recovery_pool_size = 1\n"
			    "orioledb.debug_disable_bgwriter = true\n")
			master.start()
			# create a backup
			with self.getReplica().start() as replica:
				master.safe_psql(
				    'postgres', """
					CREATE EXTENSION IF NOT EXISTS orioledb;
					CREATE TABLE IF NOT EXISTS o_test (
						key integer NOT NULL,
						val integer NOT NULL,
						val2 integer NOT NULL,
						val3 integer NOT NULL,
						val4 integer NOT NULL,
						PRIMARY KEY (key)
					) USING orioledb;
					CREATE TABLE IF NOT EXISTS o_evicted (
						key SERIAL NOT NULL,
						val int NOT NULL,
						PRIMARY KEY (key)
					) USING orioledb;
					INSERT INTO o_evicted (val)
						SELECT val id FROM generate_series(1001, 1500, 1) val;
				""")
				self.assertEqual(
				    500,
				    master.execute("SELECT count(*) FROM o_evicted;")[0][0])

				step = 1000

				self.assertNotEqual(
				    master.execute(
				        "SELECT orioledb_tbl_structure('o_evicted'::regclass, 'e', 0);"
				    )[0][0].split('\n')[0], INDEX_NOT_LOADED)

				with master.connect('postgres') as con:
					for i in range(1, n, step):
						con.execute("""
							INSERT INTO o_test
								(SELECT id, %s - id, %s - id,
										%s - id, %s - id FROM
									generate_series(%s, %s, 1) id);
						""" % (str(n), str(i), str(i), str(i), str(i), str(i + step - 1)))
					con.commit()

				match = False
				for i in range(0, 20):
					self.assertEqual(
					    n,
					    master.execute("SELECT count(*) FROM o_test;")[0][0])
					if i >= 1:
						if master.execute(
						    "SELECT orioledb_tbl_structure('o_evicted'::regclass, 'e', 0);"
						)[0][0].split('\n')[0] == INDEX_NOT_LOADED:
							match = True
							break
				self.assertTrue(match)

				# wait for synchronization
				self.catchup_orioledb(replica)
				replica.poll_query_until(
				    "SELECT orioledb_has_retained_undo();", expected=False)

				self.assertEqual(
				    500,
				    replica.execute("SELECT count(*) FROM o_evicted;")[0][0])
				self.assertNotEqual(
				    replica.execute(
				        "SELECT orioledb_tbl_structure('o_evicted'::regclass, 'e', 0);"
				    )[0][0].split('\n')[0], INDEX_NOT_LOADED)

				match = False
				for i in range(0, 20):
					self.assertEqual(
					    n,
					    replica.execute("SELECT count(*) FROM o_test;")[0][0])
					if i >= 1:
						if replica.execute(
						    "SELECT orioledb_tbl_structure('o_evicted'::regclass, 'e', 0);"
						)[0][0].split('\n')[0] == INDEX_NOT_LOADED:
							match = True
							break
				self.assertTrue(match)

				self.assertEqual(
				    500,
				    replica.execute("SELECT count(*) FROM o_evicted;")[0][0])

				self.assertNotEqual(
				    replica.execute(
				        "SELECT orioledb_tbl_structure('o_evicted'::regclass, 'e', 0);"
				    )[0][0].split('\n')[0], INDEX_NOT_LOADED)

	def test_replica_checkpoint(self):
		with self.node as master:
			master.start()

			# create a backup
			with self.getReplica().start() as replica:
				master.safe_psql("""CREATE EXTENSION orioledb;
					CREATE TABLE o_test (
						id integer NOT NULL,
						val text,
						PRIMARY KEY (id)
					) USING orioledb;""")
				replica.catchup()

				con = master.connect()
				con.begin()
				con.execute("""INSERT INTO o_test (
							   SELECT id, id || 'val'
							   FROM
							   generate_series(1, 10000, 1) id);""")

				replica.catchup()
				replica.safe_psql('CHECKPOINT;')
				replica.stop()
				replica.start()

				con.execute("""INSERT INTO o_test (
							   SELECT id, id || 'val'
							   FROM
							   generate_series(10001, 20000, 1) id);""")
				con.commit()
				con.close()
				replica.catchup()

				# ensure that we do not see in-progress transaction on the replica
				replica.poll_query_until(
				    "SELECT orioledb_has_retained_undo();", expected=False)
				count = replica.execute(
				    """SELECT COUNT(*) FROM o_test;""")[0][0]
				self.assertEqual(count, 20000)

	def test_remote_apply(self):
		with self.node as master:
			master.append_conf(filename='postgresql.conf',
			                   synchronous_commit='remote_apply',
			                   default_table_access_method='orioledb')
			master.start()

			# create a backup
			with self.getReplica() as replica:
				master.safe_psql("""CREATE EXTENSION orioledb;""")
				pgbench = master.pgbench(options=["-i", "-s", "1"],
				                         stdout=subprocess.DEVNULL,
				                         stderr=subprocess.DEVNULL)
				self.assertEqual(pgbench.wait(), 0)
				replica.start()
				master.stop()
				master.append_conf(
				    filename='postgresql.conf',
				    synchronous_standby_names='FIRST 1 (replica)')
				master.start()
				pgbench = master.pgbench(options=[
				    "--client", "16", "--jobs", "4", "--protocol", "prepared",
				    "--progress", "10", "--time", "20"
				],
				                         stdout=subprocess.DEVNULL,
				                         stderr=subprocess.DEVNULL)
				self.assertEqual(pgbench.wait(), 0)

				pgbench = master.pgbench(options=[
				    "--client", "16", "--jobs", "4", "--protocol", "prepared",
				    "--progress", "10", "--time", "20"
				],
				                         stdout=subprocess.DEVNULL,
				                         stderr=subprocess.DEVNULL)
				self.assertEqual(pgbench.wait(), 0)

	def test_replication_column_ddl(self):
		with self.node as master:
			master.start()

			with self.getReplica().start() as replica:
				master.execute("CREATE EXTENSION orioledb;")
				master.execute("CREATE TABLE o_test\n"
				               "    (id integer NOT NULL)\n"
				               "USING orioledb;")
				master.execute("INSERT INTO o_test VALUES (1);")

				master.execute("ALTER TABLE o_test ADD COLUMN val int;")
				master.execute(
				    "ALTER TABLE o_test RENAME COLUMN val TO val_2;")
				master.execute("ALTER TABLE o_test DROP COLUMN val_2")

				# wait for synchronization
				self.catchup_orioledb(replica)
				self.assertEqual(
				    1,
				    replica.execute("SELECT * FROM o_test;")[0][0])
				replica.poll_query_until(
				    "SELECT orioledb_has_retained_undo();", expected=False)

	def test_replication_create_table_add_column_same_trx(self):
		node = self.node
		node.start()

		with self.node as master:
			with self.getReplica().start() as replica:
				master.safe_psql("""
					CREATE EXTENSION orioledb;
				""")
				with master.connect() as con:
					con.begin()
					con.execute("""
						CREATE TABLE o_test_1 (
							a int
						) USING orioledb;

						ALTER TABLE o_test_1 ADD COLUMN b serial;

						INSERT INTO o_test_1 VALUES (1), (2), (3);
					""")
					con.commit()

				self.catchup_orioledb(replica)
				self.assertEqual(master.execute("SELECT * FROM o_test_1"),
				                 [(1, 1), (2, 2), (3, 3)])
				self.assertEqual(replica.execute("SELECT * FROM o_test_1"),
				                 [(1, 1), (2, 2), (3, 3)])

	def test_replication_default_domain(self):
		node = self.node
		node.start()
		with self.node as master:
			with self.getReplica().start() as replica:
				with master.connect() as con1:
					con1.begin()

					con1.execute("""
						CREATE EXTENSION IF NOT EXISTS orioledb;
						CREATE DOMAIN d1 int DEFAULT 1;
						CREATE TABLE o_test_1 (
							val_1 d1 DEFAULT 2
						) USING orioledb;
					""")

					con1.commit()

					self.catchup_orioledb(replica)

	def test_replication_primary_column_after_dropped(self):
		node = self.node
		node.start()
		with self.node as master:
			with self.getReplica() as replica:
				replica.append_conf('orioledb.recovery_pool_size = 1')
				replica.start()
				node.safe_psql("CREATE EXTENSION IF NOT EXISTS orioledb;")
				with master.connect() as con1:
					con1.begin()

					con1.execute("""
						CREATE TABLE o_test_1 (
							val_1 int,
							val_2 int,
							PRIMARY KEY (val_2)
						) USING orioledb;
					""")
					con1.execute("ALTER TABLE o_test_1 DROP COLUMN val_1;")
					con1.execute("INSERT INTO o_test_1 VALUES (1), (3);")
					con1.commit()

				self.assertEqual([(1, ), (3, )],
				                 master.execute("""
									SELECT * FROM o_test_1 ORDER BY val_2;
								 """))

				self.catchup_orioledb(replica)

				self.assertEqual([(1, ), (3, )],
				                 replica.execute("""
									SELECT * FROM o_test_1 ORDER BY val_2;
								 """))

	def test_replication_workers_synchronize_shutdown_concurrent(self):
		node = self.node
		node.start()

		with self.node as master:
			with self.getReplica().start() as replica:
				with master.connect() as con1:
					con1.begin()
					con1.execute("""
						CREATE EXTENSION IF NOT EXISTS orioledb;

						CREATE TEMP TABLE o_test_1 (
							val_1 text COLLATE "C"
						) USING orioledb;

						CREATE INDEX ON o_test_1(val_1);

						INSERT INTO o_test_1
							VALUES ('a'), ('b'), ('c'), ('d');
					""")

					con1.commit()

					self.catchup_orioledb(replica)

	def test_replicate_table_rewrite(self):
		node = self.node
		node.start()
		with self.node as master:
			with self.getReplica().start() as replica:
				with master.connect() as con1:
					con1.begin()

					con1.execute("""

						CREATE EXTENSION IF NOT EXISTS orioledb;

						CREATE TABLE o_test_1(
							val_1 text NOT NULL COLLATE "C",
							val_2 varchar NOT NULL,
							val_3 integer,
							PRIMARY KEY (val_1)
						)USING orioledb;

						INSERT INTO o_test_1 VALUES ('ABC1', 'ABC2', NULL), ('ABC2', 'ABC4', NULL),
													('ABC3', 'ABC6', NULL);

						ALTER TABLE o_test_1 ALTER val_2 TYPE char
							USING substr(val_2, substr(val_2,4,1)::int / 2, 1);
					""")
					con1.commit()

					self.catchup_orioledb(replica)

	def test_replication_row_type(self):
		node = self.node
		node.start()
		with self.node as master:
			with self.getReplica().start() as replica:
				master.safe_psql("""
					CREATE EXTENSION IF NOT EXISTS orioledb;

					CREATE TYPE o_type_1 AS (
						a int,
						b int
					);

					CREATE TABLE o_test_1(
						val_1 o_type_1 NOT NULL,
						val_2 int NOT NULL DEFAULT 5
					) USING orioledb;

					INSERT INTO o_test_1
						SELECT (id, id * 2)::o_type_1
							FROM generate_series(1, 2) id;

					ALTER TABLE o_test_1 ADD COLUMN val_3 text DEFAULT 'abc';
					CREATE INDEX ind_1 ON o_test_1 (val_3);
					ALTER TABLE o_test_1 ADD PRIMARY KEY (val_1);
				""")

				self.assertEqual(master.execute("TABLE o_test_1"),
				                 [('(1,2)', 5, 'abc'), ('(2,4)', 5, 'abc')])
				self.catchup_orioledb(replica)
				self.assertEqual(replica.execute("TABLE o_test_1"),
				                 [('(1,2)', 5, 'abc'), ('(2,4)', 5, 'abc')])

	def test_replication_table_rewrite(self):
		node = self.node
		node.append_conf('orioledb.recovery_pool_size = 1')
		node.append_conf('orioledb.recovery_idx_pool_size = 3')
		node.append_conf('log_min_messages = DEBUG1')
		node.start()
		with self.node as master:
			with self.getReplica() as replica:
				replica.start()
				with master.connect() as con1:
					con1.begin()

					con1.execute("""
						CREATE EXTENSION IF NOT EXISTS orioledb;

						CREATE TABLE o_test_1 (
							val_1 int,
							val_2 boolean
						) USING orioledb;

						CREATE UNIQUE INDEX ind_1
							ON o_test_1 ((val_1::text COLLATE "C"));

						ALTER TABLE o_test_1 ALTER val_2 TYPE TEXT;
					""")

					con1.commit()

					self.catchup_orioledb(replica)

					with open(replica.pg_log_file) as f:
						replica_log = f.readlines()

						self.assertTrue(
						    any("DEBUG:  parallel index build uses 2 recovery workers"
						        in line for line in replica_log))
						self.assertTrue(
						    any("DEBUG:  worker joined parallel index build: table"
						        in line for line in replica_log))
						self.assertTrue(
						    any("DEBUG:  parallel index build: table" in line
						        for line in replica_log))

	def test_replication_serial_index_build(self):
		node = self.node
		node.append_conf('orioledb.recovery_pool_size = 1')
		node.append_conf('orioledb.recovery_idx_pool_size = 1')
		node.append_conf('log_min_messages = DEBUG1')
		node.start()
		with self.node as master:
			with self.getReplica() as replica:
				replica.start()

				with master.connect() as con1:
					con1.begin()

					con1.execute("""
						CREATE EXTENSION IF NOT EXISTS orioledb;

						CREATE TABLE o_test_1 (
							val_1 int
						) USING orioledb;

						CREATE UNIQUE INDEX ind_1
							ON o_test_1 (val_1);
					""")

					con1.commit()
					self.catchup_orioledb(replica)

					with open(replica.pg_log_file) as f:
						replica_log = f.readlines()

						self.assertTrue(
						    any("DEBUG:  serial index build: table" in line
						        for line in replica_log))
						self.assertFalse(
						    any("DEBUG:  parallel index build: table" in line
						        for line in replica_log))

	def test_replication_temp_table_data_cleanup(self):
		node = self.node
		node.append_conf('orioledb.recovery_pool_size = 1')
		node.append_conf('orioledb.recovery_idx_pool_size = 1')
		node.append_conf('autovacuum_naptime = 1s')
		node.append_conf('autovacuum_vacuum_threshold = 0')
		node.append_conf('autovacuum_vacuum_scale_factor = 0')

		node.start()
		with self.node as master:
			master.safe_psql("""
				CREATE EXTENSION orioledb;
			""")

			with master.connect() as con1:
				con1.begin()
				con1.execute("""
					CREATE TEMP TABLE o_test (
						f1 int,
						f2 text
					) USING orioledb;
				""")
				con1.execute("""
					INSERT INTO o_test VALUES (1, 'A'), (2, 'B');
				""")
				con1.execute("""
					CREATE UNIQUE INDEX o_test_idx1 ON o_test (f1);
				""")
				con1.execute("""
					ALTER TABLE o_test ALTER f1 TYPE text
						COLLATE "POSIX" USING f1::text || f2;
				""")
				con1.commit()
				master.safe_psql("""
					CHECKPOINT;
				""")
			# The backend drops o_test as it exits, without WAL.  A backup
			# taken before that would leave its files on the replica for good.
			deadline = time.monotonic() + 300
			while not self.all_tables_dropped(master):
				self.assertLess(time.monotonic(), deadline)
				time.sleep(0.1)
			with self.getReplica() as replica:
				replica.start()
				with master.connect() as con1:
					con1.begin()
					con1.execute("""
						CREATE TEMP TABLE o_test_3 (
							f1 int,
							f2 text
						) USING orioledb;
						INSERT INTO o_test_3 VALUES (1, 'A'), (2, 'B');

						CREATE UNIQUE INDEX o_test_3_idx1 ON o_test_3 (f1);

						SET LOCAL enable_seqscan = off;
						SELECT * FROM o_test_3 ORDER BY f1;

						ALTER TABLE o_test_3 ALTER f1 TYPE text
							COLLATE "POSIX" USING f1::text || f2;

						SELECT * FROM o_test_3 ORDER BY f1;
					""")
					master.execute("""
						CHECKPOINT;
					""")
					self.assertEqual([('1A', 'A'), ('2B', 'B')],
					                 con1.execute("TABLE o_test_3"))

					con1.commit()
					self.assertEqual([('1A', 'A'), ('2B', 'B')],
					                 con1.execute("TABLE o_test_3"))

					self.catchup_orioledb(replica)
					self.assertEqual(
					    master.execute("""
										SELECT c.relname
										FROM orioledb_table ot JOIN
											pg_database db ON db.oid = ot.datoid JOIN
											pg_class c ON c.oid = ot.reloid
										WHERE db.datname = current_database()
										ORDER BY c.relname
									"""), [('o_test_3', )])
					self.assertEqual(
					    replica.execute("""
										SELECT c.relname
										FROM orioledb_table ot JOIN
											pg_database db ON db.oid = ot.datoid JOIN
											pg_class c ON c.oid = ot.reloid
										WHERE db.datname = current_database()
										ORDER BY c.relname
									"""), [])

					master.stop(['-m', 'immediate'])
					master.start()

					master.poll_query_until(
					    "SELECT count(*) = 0 FROM pg_class WHERE relname LIKE 'o_test%%'"
					)

					self.assertEqual(
					    master.execute("""
											SELECT c.relname
											FROM orioledb_table ot JOIN
												pg_database db ON db.oid = ot.datoid JOIN
												pg_class c ON c.oid = ot.reloid
											WHERE db.datname = current_database()
											ORDER BY c.relname
									"""), [])
					self.assertEqual(
					    replica.execute("""
										SELECT c.relname
										FROM orioledb_table ot JOIN
											pg_database db ON db.oid = ot.datoid JOIN
											pg_class c ON c.oid = ot.reloid
										WHERE db.datname = current_database()
										ORDER BY c.relname
									"""), [])
					master.stop()
					self.assertTrue(self.all_tables_dropped(master))
					self.assertTrue(self.all_tables_dropped(replica))

	def test_replication_temp_table_pkey(self):
		node = self.node
		node.start()

		with self.node as master:
			with self.getReplica().start() as replica:
				with master.connect() as con1:
					con1.begin()

					con1.execute("""
						CREATE EXTENSION IF NOT EXISTS orioledb;

						CREATE TABLE o_test_1(val_1 serial)USING orioledb;
						CREATE TABLE o_test_2(val_1 serial, val_2 text)USING orioledb;
						CREATE TABLE o_test_3(val_1 serial)USING orioledb;
						CREATE TABLE o_test_4(val_1 serial, val_2 text)USING orioledb;
						CREATE TABLE o_test_5(val_1 serial)USING orioledb;
						CREATE TABLE o_test_6(val_1 serial, val_2 text)USING orioledb;

						DROP TABLE o_test_1, o_test_2, o_test_3, o_test_4, o_test_5, o_test_6;

						CREATE TEMPORARY TABLE o_test_5(val_1 int PRIMARY KEY, val_2 int) USING orioledb;

						CREATE TABLE o_test_6(val_1 int)USING orioledb;
						INSERT INTO o_test_6 SELECT i FROM generate_series(1,100)i;

						CHECKPOINT;

						DROP TABLE o_test_6;
					""")

					con1.commit()

					self.catchup_orioledb(replica)

					replica.stop()

					replica.start()

	def test_tablespace_replication(self):
		with self.node as master:
			master.start()

			# create a backup
			with self.getReplica().start() as replica:
				master.execute("CREATE EXTENSION orioledb;")

				con1 = master.connect(autocommit=True)
				con1.execute("""
					SET allow_in_place_tablespaces = true;
				""")
				con1.execute("""
					CREATE TABLESPACE regress_tblspace LOCATION '';
				""")
				con1.close()

				master.safe_psql("""
					CREATE TABLE foo (
						i int
					) USING orioledb TABLESPACE regress_tblspace;
					INSERT INTO foo VALUES (3), (8), (94), (15);
				""")
				master.safe_psql("""
					CREATE INDEX foo_ix1 ON foo (i) TABLESPACE regress_tblspace;
				""")

				con2 = master.connect()
				con2.execute("SET enable_seqscan = off;")
				self.assertEqual([(3, ), (8, ), (15, ), (94, )],
				                 con2.execute("SELECT * FROM foo ORDER BY i;"))
				con2.close()

				# wait for synchronization
				self.catchup_orioledb(replica)
				replica.poll_query_until(
				    "SELECT orioledb_has_retained_undo();", expected=False)

				con3 = replica.connect()
				con3.execute("SET enable_seqscan = off;")
				self.assertEqual([(3, ), (8, ), (15, ), (94, )],
				                 con3.execute("SELECT * FROM foo ORDER BY i;"))
				con3.close()

	def test_recreate_o_table_version_replication(self):
		# Adding a bridged secondary index to a freshly-created orioledb
		# partition (BRIN here) drives o_define_index ->
		# add_bridge_index -> recreate_o_table.  recreate_o_table calls
		# o_tables_add(), which writes the sys-tree entry at version 0
		# but leaves the in-memory o_table->version unchanged.  The
		# subsequent o_tables_update() inside add_bridge_index then
		# computes table->version + 1 from that stale value, so the
		# sys-tree history of the new relnode goes 0 -> 2 with version 1
		# missing.  On the standby, handle_o_tables_meta_unlock()
		# replaying the trailing meta-unlock record (oldRelnode = 0)
		# does o_tables_get_extended(oids, new_o_table->version - 1) to
		# locate old_o_table -- with a hole in the version chain that
		# lookup returns NULL and the startup process aborts on
		# Assert(old_o_table).
		with self.node as master:
			master.start()

			with self.getReplica().start() as replica:
				master.safe_psql("CREATE EXTENSION orioledb;")
				master.safe_psql("""
					CREATE TABLE tab1 (
						c text,
						a int PRIMARY KEY,
						b text
					) PARTITION BY LIST (a);
					CREATE INDEX tab1_c_brin_idx ON tab1 USING brin (c);
					CREATE TABLE tab1_2_2 PARTITION OF tab1
						FOR VALUES IN (4, 6) USING orioledb;
				""")

				self.catchup_orioledb(replica)
				replica.poll_query_until(
				    "SELECT orioledb_has_retained_undo();", expected=False)

				self.assertEqual(NodeStatus.Running, replica.status())
				self.assertEqual(
				    0,
				    replica.execute("SELECT count(*) FROM tab1_2_2;")[0][0])

	def test_replica_checkpoint_temp_files(self):
		with self.node as master:
			master.start()

			# create a backup
			with self.getReplica() as replica:
				master.safe_psql("""
					CREATE EXTENSION IF NOT EXISTS orioledb;
					CREATE TABLE IF NOT EXISTS test (
						key integer NOT NULL
					);
				""")
				replica.append_conf("orioledb.enable_stopevents = true")
				replica.start()

				master.execute(
				    "INSERT INTO test (SELECT id FROM generate_series(1, 1000, 1) id);"
				)

				# wait for synchronization
				self.catchup_orioledb(replica)

				con1 = replica.connect()
				con2 = replica.connect()

				con2.execute(
				    "SELECT pg_stopevent_set('checkpoint_before_start', 'true', 'r');"
				)
				master.execute("CHECKPOINT")
				t1 = ThreadQueryExecutor(con1, "CHECKPOINT;")

				t1.start()
				wait_checkpointer_stopevent(replica)

				master.stop()
				replica.stop(wait=False)

				try:
					t1.join()
				except Exception:
					pass

				con1.close()
				con2.close()

				while replica.status() == NodeStatus.Running:
					time.sleep(0.1)

	def test_replication_create_index_same_txn_inserts(self):
		"""
		A secondary index created in a transaction on a non-empty table must
		receive rows inserted after CREATE INDEX in the same transaction on
		a streaming standby (issue #1842).
		"""
		idx_sql = """
			SET enable_seqscan = off;
			SELECT count(*) FROM o_test
			WHERE val LIKE '%%late' AND val >= '3' AND val < '4';
		"""
		seq_sql = """
			SET enable_indexscan = off;
			SET enable_indexonlyscan = off;
			SET enable_bitmapscan = off;
			SELECT count(*) FROM o_test WHERE val LIKE '%%late';
		"""
		with self.node as master:
			master.start()
			with self.getReplica().start() as replica:
				master.safe_psql("CREATE EXTENSION orioledb;")

				# 1. Table with PK, early rows in the same transaction
				master.safe_psql("""
					CREATE TABLE o_test (
						id integer NOT NULL PRIMARY KEY,
						val text
					) USING orioledb;
				""")
				self.catchup_orioledb(replica)
				master.safe_psql("""
					BEGIN;
					INSERT INTO o_test
						SELECT id, id || 'val' FROM generate_series(1, 3000) id;
					CREATE INDEX o_test_val ON o_test (val);
					INSERT INTO o_test
						SELECT id, id || 'late'
						FROM generate_series(3001, 3100) id;
					COMMIT;
				""")
				self.catchup_orioledb(replica)
				self.assertEqual(master.execute(idx_sql)[0][0], 100)
				self.assertEqual(master.execute(seq_sql)[0][0], 100)
				self.assertEqual(replica.execute(idx_sql)[0][0], 100)
				self.assertEqual(replica.execute(seq_sql)[0][0], 100)
				master.safe_psql("DROP TABLE o_test;")

				# 2. Table without PK, early rows in the same transaction
				master.safe_psql("""
					CREATE TABLE o_test (
						id integer NOT NULL,
						val text
					) USING orioledb;
				""")
				self.catchup_orioledb(replica)
				master.safe_psql("""
					BEGIN;
					INSERT INTO o_test
						SELECT id, id || 'val' FROM generate_series(1, 3000) id;
					CREATE INDEX o_test_val ON o_test (val);
					INSERT INTO o_test
						SELECT id, id || 'late'
						FROM generate_series(3001, 3100) id;
					COMMIT;
				""")
				self.catchup_orioledb(replica)
				self.assertEqual(master.execute(idx_sql)[0][0], 100)
				self.assertEqual(master.execute(seq_sql)[0][0], 100)
				self.assertEqual(replica.execute(idx_sql)[0][0], 100)
				self.assertEqual(replica.execute(seq_sql)[0][0], 100)
				master.safe_psql("DROP TABLE o_test;")

				# 3. Table with PK, rows committed by an earlier transaction
				master.safe_psql("""
					CREATE TABLE o_test (
						id integer NOT NULL PRIMARY KEY,
						val text
					) USING orioledb;
					INSERT INTO o_test
						SELECT id, id || 'val' FROM generate_series(1, 3000) id;
				""")
				self.catchup_orioledb(replica)
				master.safe_psql("""
					BEGIN;
					CREATE INDEX o_test_val ON o_test (val);
					INSERT INTO o_test
						SELECT id, id || 'late'
						FROM generate_series(3001, 3100) id;
					COMMIT;
				""")
				self.catchup_orioledb(replica)
				self.assertEqual(master.execute(idx_sql)[0][0], 100)
				self.assertEqual(master.execute(seq_sql)[0][0], 100)
				self.assertEqual(replica.execute(idx_sql)[0][0], 100)
				self.assertEqual(replica.execute(seq_sql)[0][0], 100)

				# 4. Savepoint rollback of CREATE INDEX in the same transaction
				master.safe_psql("""
					BEGIN;
					SAVEPOINT sp;
					CREATE INDEX o_test_val2 ON o_test (val);
					INSERT INTO o_test VALUES (3101, '3101sp');
					ROLLBACK TO SAVEPOINT sp;
					INSERT INTO o_test VALUES (3102, '3102late');
					COMMIT;
				""")
				self.catchup_orioledb(replica)
				self.assertEqual(replica.execute(idx_sql)[0][0], 101)
				self.assertEqual(replica.execute(seq_sql)[0][0], 101)

				# 5. Full transaction ROLLBACK of CREATE INDEX + INSERT
				master.safe_psql("""
					BEGIN;
					CREATE INDEX o_test_val3 ON o_test (val);
					INSERT INTO o_test VALUES (3103, '3103aborted');
					ROLLBACK;
					INSERT INTO o_test VALUES (3104, '3104late');
				""")
				self.catchup_orioledb(replica)
				self.assertEqual(replica.execute(idx_sql)[0][0], 102)
				self.assertEqual(replica.execute(seq_sql)[0][0], 102)
				master.safe_psql("DROP TABLE o_test;")

				# 6. Table with PK, empty at CREATE INDEX
				master.safe_psql("""
					CREATE TABLE o_test (
						id integer NOT NULL PRIMARY KEY,
						val text
					) USING orioledb;
				""")
				self.catchup_orioledb(replica)
				master.safe_psql("""
					BEGIN;
					CREATE INDEX o_test_val ON o_test (val);
					INSERT INTO o_test
						SELECT id, id || 'late'
						FROM generate_series(3001, 3100) id;
					COMMIT;
				""")
				self.catchup_orioledb(replica)
				self.assertEqual(replica.execute(idx_sql)[0][0], 100)
				self.assertEqual(replica.execute(seq_sql)[0][0], 100)

	def test_replication_ddl_rollback_refreshes_worker_descr(self):
		"""
		After a rolled back ALTER TABLE a recovery worker must not replay
		later rows using the descriptor it cached before the rollback.
		"""
		master = self.node
		# A single worker, so that the same one replays all the rows
		master.append_conf("orioledb.enable_stopevents = true\n"
		                   "orioledb.recovery_pool_size = 1\n")
		master.start()
		master.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE TABLE o_test (
				id serial PRIMARY KEY,
				val text DEFAULT 'x'
			) USING orioledb;
		""")
		reloid = master.execute("SELECT 'o_test'::regclass::oid::int;")[0][0]
		replica = self.getReplica()
		replica.start()
		self.catchup_orioledb(replica)

		for name, sql in (("ROLLBACK TO SAVEPOINT", """
				BEGIN;
				SAVEPOINT s;
				ALTER TABLE o_test ADD COLUMN c int;
				INSERT INTO o_test DEFAULT VALUES;
				ROLLBACK TO s;
				INSERT INTO o_test DEFAULT VALUES;
				COMMIT;
			"""), ("ROLLBACK", """
				BEGIN;
				ALTER TABLE o_test ADD COLUMN c int;
				INSERT INTO o_test DEFAULT VALUES;
				ROLLBACK;
				INSERT INTO o_test DEFAULT VALUES;
			"""), ("ROLLBACK after RELEASE", """
				-- RELEASE makes the builtin abort record finish the transaction
				BEGIN;
				ALTER TABLE o_test ADD COLUMN c int;
				SAVEPOINT s;
				INSERT INTO o_test DEFAULT VALUES;
				RELEASE s;
				ROLLBACK;
				INSERT INTO o_test DEFAULT VALUES;
			""")):
			with self.subTest(name):
				# Only the insert after the rollback has two columns
				replica.safe_psql(
				    "SELECT pg_stopevent_set('recovery_worker_apply', "
				    f"'$.reloid == {reloid} && $.natts == 2');")
				master.safe_psql(sql)
				try:
					replica.poll_query_until(
					    "SELECT coalesce(array_length(waiter_pids, 1), 0) > 0 "
					    "FROM pg_stopevents() "
					    "WHERE stopevent = 'recovery_worker_apply'",
					    sleep_time=0.1,
					    max_attempts=100)
				finally:
					replica.safe_psql(
					    "SELECT pg_stopevent_reset('recovery_worker_apply');")
				self.catchup_orioledb(replica)
				rows_sql = "SELECT * FROM o_test ORDER BY id;"
				self.assertEqual(replica.execute(rows_sql),
				                 master.execute(rows_sql))

	def has_only_one_relnode(self, node):
		orioledb_files = self.get_orioledb_files(node)
		oid_list = [
		    re.match(r'(\d+_\d+).*', x).group(1) for x in orioledb_files
		]
		if len(list(set(oid_list))) != 1:
			print(oid_list)
		return len(list(set(oid_list))) == 1

	def get_tbl_count(self, node):
		return node.execute(
		    'postgres', 'SELECT count(*) FROM orioledb_table_oids();')[0][0]

	def get_orioledb_files(self, node):
		orioledb_dir = node.data_dir + "/orioledb_data"
		all_files = []
		for ff in os.listdir(orioledb_dir):
			dbDir = os.path.join(orioledb_dir, ff)
			if os.path.isdir(dbDir) and int(ff) > 1:
				for f in os.listdir(dbDir):
					m = re.match(r'(\d+).*', f)
					all_files.append(ff + '_' + f)
		return all_files

	def all_tables_dropped(self, node):
		return len(self.get_orioledb_files(node)) == 0
