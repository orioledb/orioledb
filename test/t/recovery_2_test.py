#!/usr/bin/env python3
# coding: utf-8

import os
import signal
import time

from .base_test import BaseTest
from .base_test import ThreadQueryExecutor

# Split from recovery_test.py: under Valgrind these tests take about 20
# minutes, and in a file of their own they run in parallel with the rest.


class RecoverySkModifyPendingReplicaTest(BaseTest):
	"""
	Same PK->SK fix-up mechanism but the marker is captured by a
	*restartpoint* on a replica instead of a master checkpoint.

	The master runs the DML through to commit; the replica's recovery
	worker parks at sk_modify_pending between the PK and SK btree_modify
	calls, a CHECKPOINT on the replica becomes a restartpoint and scans
	the marker into the xid file, then disarm + catchup + immediate stop
	+ restart -- the SK fix-up reconciles PK and SK on restart.

	The stopevent filter matches both the recovery worker's backendType
	and the PK tree name, so a parallel DML on the master never matches.
	"""

	def setUp(self):
		self.startTime = time.time()
		self.node = self.initNode(self.getBasePort(),
		                          suffix="tgsn",
		                          allows_streaming=True)

	def _wait_recovery_worker_at_sk_modify_pending(self, replica):
		"""
		Poll until some recovery worker is parked at sk_modify_pending.
		Uses poll_query_until so we don't hammer the spinlock that
		pg_stopevents() takes while iterating events.
		"""
		replica.poll_query_until(
		    "SELECT coalesce(array_length(waiter_pids, 1), 0) > 0 "
		    "FROM pg_stopevents() "
		    "WHERE stopevent = 'sk_modify_pending'",
		    expected=True,
		    sleep_time=0.2,
		    max_attempts=300,
		    suppress=[Exception])

	def test_recovery_sk_modify_pending_replica_concurrent(self):
		"""
		Three concurrent DML transactions on the master replicate to a
		replica whose recovery workers park at sk_modify_pending; a single
		replica-side CHECKPOINT (restartpoint) captures all three pending
		fix-ups, then disarm + catchup + immediate stop + restart verifies
		consistency.
		"""
		master = self.node
		master.append_conf(
		    'postgresql.conf', "checkpoint_timeout = 1d\n"
		    "max_wal_size = 4GB\n"
		    "orioledb.enable_stopevents = true\n")
		master.start()
		master.safe_psql(
		    'postgres', """
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE o_sk_pending (
				id int NOT NULL,
				token bigint NOT NULL,
				PRIMARY KEY (id)
			) USING orioledb;
			CREATE UNIQUE INDEX o_sk_pending_token_idx
				ON o_sk_pending (token);
			INSERT INTO o_sk_pending
				SELECT i, i FROM generate_series(1, 5) i;
		""")
		master.safe_psql('postgres', "CHECKPOINT;")

		with self.getReplica() as replica:
			replica.append_conf(
			    'postgresql.conf', "checkpoint_timeout = 1d\n"
			    "max_wal_size = 4GB\n"
			    "orioledb.enable_stopevents = true\n")
			replica.start()
			self.catchup_orioledb(replica)

			replica.safe_psql("SELECT pg_stopevent_set('sk_modify_pending', "
			                  "'$backendType == \"orioledb recovery worker\" "
			                  "&& $.treeName == \"o_sk_pending_pkey\"');")

			# Three concurrent DMLs on master.  All three commit on the
			# master immediately (filter only matches replica's recovery
			# workers); WAL ships and the workers park on the replica.
			expected_rows = 5  # 5 initial + 1 insert - 1 delete
			master_threads = [
			    ThreadQueryExecutor(
			        master.connect(), "BEGIN; "
			        "INSERT INTO o_sk_pending VALUES (100, 100); COMMIT;"),
			    ThreadQueryExecutor(
			        master.connect(), "BEGIN; "
			        "UPDATE o_sk_pending SET token = 1000 WHERE id = 1; "
			        "COMMIT;"),
			    ThreadQueryExecutor(
			        master.connect(), "BEGIN; "
			        "DELETE FROM o_sk_pending WHERE id = 2; COMMIT;"),
			]
			for t in master_threads:
				t.start()
			for t in master_threads:
				t.join()

			self._wait_recovery_worker_at_sk_modify_pending(replica)

			# Restartpoint -- captures pendingSkUndoLoc into the xid file
			# for every parked worker.
			replica.safe_psql("CHECKPOINT;")

			replica.safe_psql(
			    "SELECT pg_stopevent_reset('sk_modify_pending');")
			self.catchup_orioledb(replica)

			live_pk = replica.execute(
			    "SELECT count(*) FROM o_sk_pending")[0][0]
			live_sk = replica.execute(
			    "SELECT count(DISTINCT token) FROM o_sk_pending")[0][0]
			self.assertEqual(
			    (live_pk, live_sk), (expected_rows, expected_rows),
			    f"PK/SK diverged on replica before crash: {live_pk}/{live_sk}")

			replica.stop(['-m', 'immediate'])
			replica.start()

			n_pk = replica.execute("SELECT count(*) FROM o_sk_pending")[0][0]
			n_sk = replica.execute(
			    "SELECT count(DISTINCT token) FROM o_sk_pending")[0][0]
			self.assertEqual(
			    n_pk, n_sk, f"PK rows ({n_pk}) != SK distinct tokens ({n_sk}) "
			    f"on replica after restart")
			self.assertEqual(n_pk, expected_rows)

		master.stop()


class RecoveryWithArchivingTest(BaseTest):

	def setUp(self):
		self.startTime = time.time()
		self.node = self.initNode(self.getBasePort(),
		                          suffix="tgsn",
		                          has_archiving=True,
		                          allows_streaming=True)
		# Several tests predict the next xid as pg_current_xact_id() + 1.  An
		# autoanalyze while the replica starts (slow under Valgrind) would
		# take one in between.
		self.node.append_conf('autovacuum = off')

	def test_recovery_target_time(self):
		node = self.node
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE tab_int (a int) USING orioledb;
		""")

		with self.getReplica(has_restoring=True) as replica:
			node.safe_psql(
			    "INSERT INTO tab_int VALUES (generate_series(1,1000))")
			recovery_time = node.execute("SELECT now()")[0][0]

			replica.append_conf(f"recovery_target_time = '{recovery_time}'")

			node.safe_psql(
			    "INSERT INTO tab_int VALUES (generate_series(1001,2000))")

			replica.start()

			self.assertTrue(replica.execute("SELECT count(*) from tab_int"),
			                1000)

	def test_recovery_target_time_pause_sync(self):
		node = self.node
		node.append_conf("track_commit_timestamp = on")
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE tab_int (a int) USING orioledb;
			INSERT INTO tab_int VALUES (generate_series(1,1000));
		""")

		with self.getReplica(has_restoring=True) as replica:
			node.safe_psql("CREATE INDEX tab_int_a_idx ON tab_int (a)")
			for i in range(50):
				node.safe_psql(
				    f"INSERT INTO tab_int VALUES (generate_series({1001 + i*100},{1100 + i*100}))"
				)
			ret = node.safe_psql("""
			    BEGIN;
			    INSERT INTO tab_int VALUES (generate_series(6001,7000));
			    SELECT pg_current_xact_id();
			    COMMIT;
			    """)
			recovery_txid = ret.decode().strip().splitlines()[-1]
			recovery_time = node.execute(
			    f"SELECT pg_xact_commit_timestamp('{recovery_txid}'::xid)"
			)[0][0]

			replica.append_conf(f"""
recovery_target_time = '{recovery_time}'
recovery_target_inclusive = false
recovery_target_action = 'pause'
""")

			replica.start()

			replica.poll_query_until("SELECT pg_is_wal_replay_paused()",
			                         expected=True)

			synced = replica.execute(
			    "SELECT orioledb_recovery_synchronized()")[0][0]
			self.assertTrue(synced, "Oriole state not synchronized at pause")

			count = replica.execute("SELECT count(*) FROM tab_int")[0][0]
			self.assertEqual(count, 6000)

	def _assert_visible_series(self, replica, expected_count, expected_max):
		count, distinct_count, min_value, max_value, total_sum = replica.execute(
		    "SELECT count(*), count(DISTINCT a), min(a), max(a), sum(a) "
		    "FROM tab_int")[0]
		self.assertEqual(count, expected_count)
		self.assertEqual(distinct_count, expected_count)
		self.assertEqual(min_value, 1)
		self.assertEqual(max_value, expected_max)
		self.assertEqual(total_sum, expected_max * (expected_max + 1) // 2)
		self.assertEqual(
		    replica.execute(
		        f"SELECT count(*) FROM tab_int WHERE a > {expected_max}")[0]
		    [0], 0)

	def _wait_stopevent_waiter_pid(self, node, stopevent, timeout_s=30):
		deadline = time.time() + timeout_s
		while time.time() < deadline:
			rows = node.execute("""
				SELECT waiter_pids[1]
				FROM pg_stopevents()
				WHERE stopevent = %s
				  AND coalesce(array_length(waiter_pids, 1), 0) > 0
			""" % ("'" + stopevent + "'", ))
			if rows:
				return rows[0][0]
			time.sleep(0.1)
		self.fail("no waiter pid observed for stopevent %s" % stopevent)

	def _run_recovery_target_time_commit_timestamp_case(
	        self, inclusive, expected_count, expected_max):
		node = self.node
		node.append_conf("track_commit_timestamp = on")
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE tab_int (a int) USING orioledb;
		""")

		node.safe_psql("INSERT INTO tab_int VALUES (generate_series(1,1000))")

		with self.getReplica(has_restoring=True) as replica:
			ret = node.safe_psql("""
			    BEGIN;
			    INSERT INTO tab_int VALUES (generate_series(1001,2000));
			    SELECT pg_current_xact_id();
			    COMMIT;
			    """)
			recovery_txid = ret.decode().strip().splitlines()[-1]
			recovery_time = node.execute(
			    f"SELECT pg_xact_commit_timestamp('{recovery_txid}'::xid)"
			)[0][0]

			replica.append_conf(f"""
recovery_target_time = '{recovery_time}'
recovery_target_inclusive = {'true' if inclusive else 'false'}
recovery_target_action = 'pause'
""")

			node.safe_psql(
			    "INSERT INTO tab_int VALUES (generate_series(2001,3000))")

			replica.start()
			replica.poll_query_until("SELECT pg_is_wal_replay_paused()",
			                         expected=True)

			self._assert_visible_series(replica, expected_count, expected_max)

	def test_recovery_target_time_sync_exclusive(self):
		node = self.node
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE tab_int (a int) USING orioledb;
		""")

		node.safe_psql("INSERT INTO tab_int VALUES (generate_series(1,1000))")

		with self.getReplica(has_restoring=True) as replica:
			node.safe_psql(
			    "INSERT INTO tab_int VALUES (generate_series(1001,2000))")
			node.safe_psql("SELECT pg_sleep(1)")
			node.safe_psql(
			    "INSERT INTO tab_int VALUES (generate_series(2001,3000))")
			node.safe_psql("SELECT pg_sleep(1)")
			recovery_time = node.execute("SELECT clock_timestamp()")[0][0]
			node.safe_psql("SELECT pg_sleep(1)")

			replica.append_conf(f"""
recovery_target_time = '{recovery_time}'
recovery_target_inclusive = true
recovery_target_action = 'pause'
""")

			replica.start()

			node.safe_psql(
			    "INSERT INTO tab_int VALUES (generate_series(3001,4000))")

			replica.poll_query_until("SELECT pg_is_wal_replay_paused()",
			                         expected=True)

			self._assert_visible_series(replica, 3000, 3000)

	def test_recovery_target_time_sync_exclusive_base_backup(self):
		node = self.node
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE tab_int (a int) USING orioledb;
		""")

		node.safe_psql("INSERT INTO tab_int VALUES (generate_series(1,1000))")

		with self.getReplica(has_restoring=True) as replica:
			node.safe_psql("SELECT pg_sleep(1)")
			recovery_time = node.execute("SELECT clock_timestamp()")[0][0]
			node.safe_psql("SELECT pg_sleep(1)")

			replica.append_conf(f"""
recovery_target_time = '{recovery_time}'
recovery_target_inclusive = false
recovery_target_action = 'pause'
""")

			replica.start()

			node.safe_psql(
			    "INSERT INTO tab_int VALUES (generate_series(1001,2000))")

			replica.poll_query_until("SELECT pg_is_wal_replay_paused()",
			                         expected=True)

			self._assert_visible_series(replica, 1000, 1000)

	def test_recovery_target_time_sync_earlier_target_time(self):
		node = self.node
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE tab_int (a int) USING orioledb;
		""")

		node.safe_psql("INSERT INTO tab_int VALUES (generate_series(1,1000))")

		with self.getReplica(has_restoring=True) as replica:
			node.safe_psql(
			    "INSERT INTO tab_int VALUES (generate_series(1001,2000))")
			node.safe_psql("SELECT pg_sleep(1)")
			recovery_time = node.execute("SELECT clock_timestamp()")[0][0]
			node.safe_psql("SELECT pg_sleep(1)")

			replica.append_conf(f"""
recovery_target_time = '{recovery_time}'
recovery_target_inclusive = true
recovery_target_action = 'pause'
""")

			replica.start()

			node.safe_psql(
			    "INSERT INTO tab_int VALUES (generate_series(2001,3000))")

			replica.poll_query_until("SELECT pg_is_wal_replay_paused()",
			                         expected=True)

			self._assert_visible_series(replica, 2000, 2000)

	def test_recovery_target_time_sync_commit_timestamp_inclusive(self):
		self._run_recovery_target_time_commit_timestamp_case(True, 2000, 2000)

	def test_recovery_target_time_sync_commit_timestamp_exclusive(self):
		self._run_recovery_target_time_commit_timestamp_case(False, 1000, 1000)

	def test_recovery_target_xid_sync_inclusive(self):
		node = self.node
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE tab_int (a int) USING orioledb;
		""")

		node.safe_psql("INSERT INTO tab_int VALUES (generate_series(1,1000))")

		with self.getReplica(has_restoring=True) as replica:
			recovery_txid = int(
			    node.execute("SELECT pg_current_xact_id()")[0][0]) + 1
			replica.append_conf(f"""
recovery_target_xid = '{recovery_txid}'
recovery_target_action = 'pause'
""")

			replica.start()

			ret = node.safe_psql("""
			    BEGIN;
			    INSERT INTO tab_int VALUES (generate_series(1001,2000));
			    SELECT pg_current_wal_lsn(), pg_current_xact_id();
			    COMMIT;
			    """)
			(_, actual_xid) = ret.decode().strip().splitlines()[-1].split('|')
			self.assertEqual(int(actual_xid), recovery_txid)

			node.safe_psql(
			    "INSERT INTO tab_int VALUES (generate_series(2001,3000))")

			replica.poll_query_until("SELECT pg_is_wal_replay_paused()",
			                         expected=True)

			self._assert_visible_series(replica, 2000, 2000)

	def test_recovery_target_xid_sync_worker_detach_errors(self):
		node = self.node
		node.append_conf("orioledb.recovery_pool_size = 1")
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE tab_detach (
				id int NOT NULL,
				token int NOT NULL,
				PRIMARY KEY (id)
			) USING orioledb;
			CREATE UNIQUE INDEX tab_detach_token_idx ON tab_detach (token);
			INSERT INTO tab_detach VALUES (1, 1);
		""")

		with self.getReplica(has_restoring=True) as replica:
			target_xid = int(
			    node.execute("SELECT pg_current_xact_id()")[0][0]) + 1

			replica.append_conf(f"""
orioledb.enable_stopevents = true
orioledb.recovery_pool_size = 1
recovery_target_xid = '{target_xid}'
recovery_target_action = 'pause'
""")
			replica.start()
			replica.safe_psql("SELECT pg_stopevent_set('sk_modify_pending', "
			                  "'$backendType == \"orioledb recovery worker\" "
			                  "&& $.treeName == \"tab_detach_pkey\"');")

			ret = node.safe_psql("""
			    BEGIN;
			    INSERT INTO tab_detach VALUES (2, 2);
			    SELECT pg_current_xact_id();
			    COMMIT;
			    """)
			actual_xid = int(ret.decode().strip().splitlines()[-1])
			self.assertEqual(actual_xid, target_xid)

			worker_pid = self._wait_stopevent_waiter_pid(
			    replica, 'sk_modify_pending')

			os.kill(worker_pid, signal.SIGTERM)

			replica_log = ""
			deadline = time.time() + 120
			while time.time() < deadline:
				if os.path.exists(replica.pg_log_file):
					with open(replica.pg_log_file, encoding='utf-8') as f:
						replica_log = f.read()
					if "exited with exit code 1" in replica_log:
						break
				time.sleep(0.5)
			self.assertIn("exited with exit code 1", replica_log)

	def test_recovery_target_xid_sync_inclusive_first_post_backup(self):
		node = self.node
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE tab_int (a int) USING orioledb;
		""")

		node.safe_psql("INSERT INTO tab_int VALUES (generate_series(1,1000))")

		with self.getReplica(has_restoring=True) as replica:
			recovery_txid = int(
			    node.execute("SELECT pg_current_xact_id()")[0][0]) + 1
			replica.append_conf(f"""
recovery_target_xid = '{recovery_txid}'
recovery_target_action = 'pause'
""")

			replica.start()

			ret = node.safe_psql("""
			    BEGIN;
			    INSERT INTO tab_int VALUES (generate_series(1001,2000));
			    SELECT pg_current_wal_lsn(), pg_current_xact_id();
			    COMMIT;
			    """)
			(_, actual_xid) = ret.decode().strip().splitlines()[-1].split('|')
			self.assertEqual(int(actual_xid), recovery_txid)

			node.safe_psql("SELECT pg_switch_wal()")

			replica.poll_query_until("SELECT pg_is_wal_replay_paused()",
			                         expected=True)

			self._assert_visible_series(replica, 2000, 2000)

	def test_recovery_target_xid_sync_exclusive_base_backup(self):
		node = self.node
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE tab_int (a int) USING orioledb;
		""")

		node.safe_psql("INSERT INTO tab_int VALUES (generate_series(1,1000))")

		with self.getReplica(has_restoring=True) as replica:
			recovery_txid = int(
			    node.execute("SELECT pg_current_xact_id()")[0][0]) + 1
			replica.append_conf(f"""
recovery_target_xid = '{recovery_txid}'
recovery_target_inclusive = false
recovery_target_action = 'pause'
""")

			replica.start()

			ret = node.safe_psql("""
			    BEGIN;
			    INSERT INTO tab_int VALUES (generate_series(1001,2000));
			    SELECT pg_current_xact_id();
			    COMMIT;
			    """)
			actual_xid = int(ret.decode().strip().splitlines()[-1])
			self.assertEqual(actual_xid, recovery_txid)

			node.safe_psql(
			    "INSERT INTO tab_int VALUES (generate_series(2001,3000))")

			replica.poll_query_until("SELECT pg_is_wal_replay_paused()",
			                         expected=True)

			self._assert_visible_series(replica, 1000, 1000)

	def test_recovery_target_xid_sync_exclusive(self):
		node = self.node
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE tab_int (a int) USING orioledb;
		""")

		node.safe_psql("INSERT INTO tab_int VALUES (generate_series(1,1000))")

		with self.getReplica(has_restoring=True) as replica:
			node.safe_psql(
			    "INSERT INTO tab_int VALUES (generate_series(1001,2000))")
			recovery_txid = int(
			    node.execute("SELECT pg_current_xact_id()")[0][0]) + 1
			replica.append_conf(f"""
recovery_target_xid = '{recovery_txid}'
recovery_target_inclusive = false
recovery_target_action = 'pause'
""")

			replica.start()

			ret = node.safe_psql("""
			    BEGIN;
			    INSERT INTO tab_int VALUES (generate_series(2001,3000));
			    SELECT pg_current_xact_id();
			    COMMIT;
			    """)
			actual_xid = int(ret.decode().strip().splitlines()[-1])
			self.assertEqual(actual_xid, recovery_txid)

			node.safe_psql(
			    "INSERT INTO tab_int VALUES (generate_series(3001,4000))")

			replica.poll_query_until("SELECT pg_is_wal_replay_paused()",
			                         expected=True)

			self._assert_visible_series(replica, 2000, 2000)

	def test_recovery_target_xid_sync_exclusive_sync_finalization(self):
		node = self.node
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE tab_int (a int) USING orioledb;
			INSERT INTO tab_int VALUES (generate_series(1,1000));
		""")

		with self.getReplica(has_restoring=True) as replica:
			node.safe_psql("CREATE INDEX tab_int_a_idx ON tab_int (a)")
			recovery_txid = int(
			    node.execute("SELECT pg_current_xact_id()")[0][0]) + 1
			replica.append_conf(f"""
recovery_target_xid = '{recovery_txid}'
recovery_target_inclusive = false
recovery_target_action = 'pause'
""")

			replica.start()

			ret = node.safe_psql("""
			    BEGIN;
			    INSERT INTO tab_int VALUES (generate_series(1001,2000));
			    SELECT pg_current_xact_id();
			    COMMIT;
			    """)
			actual_xid = int(ret.decode().strip().splitlines()[-1])
			self.assertEqual(actual_xid, recovery_txid)

			replica.poll_query_until("SELECT pg_is_wal_replay_paused()",
			                         expected=True)
			self._assert_visible_series(replica, 1000, 1000)
			self.assertEqual(
			    replica.execute("SELECT count(*) FROM pg_class "
			                    "WHERE relname = 'tab_int_a_idx'")[0][0], 1)

	def test_recovery_target_xid_sync_exclusive_deferred_then_sync(self):
		node = self.node
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE tab_int (a int) USING orioledb;
			INSERT INTO tab_int VALUES (generate_series(1,1000));
		""")

		with self.getReplica(has_restoring=True) as replica:
			node.safe_psql(
			    "INSERT INTO tab_int VALUES (generate_series(1001,1500))")
			node.safe_psql("CREATE INDEX tab_int_a_idx ON tab_int (a)")
			recovery_txid = int(
			    node.execute("SELECT pg_current_xact_id()")[0][0]) + 1
			replica.append_conf(f"""
recovery_target_xid = '{recovery_txid}'
recovery_target_inclusive = false
recovery_target_action = 'pause'
""")

			replica.start()

			ret = node.safe_psql("""
			    BEGIN;
			    INSERT INTO tab_int VALUES (generate_series(1501,2000));
			    SELECT pg_current_xact_id();
			    COMMIT;
			    """)
			actual_xid = int(ret.decode().strip().splitlines()[-1])
			self.assertEqual(actual_xid, recovery_txid)

			replica.poll_query_until("SELECT pg_is_wal_replay_paused()",
			                         expected=True)

			self._assert_visible_series(replica, 1500, 1500)
			self.assertEqual(
			    replica.execute("SELECT count(*) FROM pg_class "
			                    "WHERE relname = 'tab_int_a_idx'")[0][0], 1)

	def test_recovery_target_xid_sync_inclusive_sync_finalization(self):
		node = self.node
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE tab_int (a int) USING orioledb;
			INSERT INTO tab_int VALUES (generate_series(1,1000));
		""")

		with self.getReplica(has_restoring=True) as replica:
			recovery_txid = int(
			    node.execute("SELECT pg_current_xact_id()")[0][0]) + 1
			replica.append_conf(f"""
recovery_target_xid = '{recovery_txid}'
recovery_target_inclusive = true
recovery_target_action = 'pause'
""")

			replica.start()

			ret = node.safe_psql("""
			    BEGIN;
			    CREATE INDEX tab_int_a_idx ON tab_int (a);
			    SELECT pg_current_xact_id();
			    COMMIT;
			    """)
			actual_xid = int(ret.decode().strip().splitlines()[-1])
			self.assertEqual(actual_xid, recovery_txid)

			node.safe_psql(
			    "INSERT INTO tab_int VALUES (generate_series(1001,2000))")

			replica.poll_query_until("SELECT pg_is_wal_replay_paused()",
			                         expected=True)

			self._assert_visible_series(replica, 1000, 1000)
			self.assertEqual(
			    replica.execute("SELECT count(*) FROM pg_class "
			                    "WHERE relname = 'tab_int_a_idx'")[0][0], 1)

	def test_recovery_target_lsn_sync_inclusive(self):
		node = self.node
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE tab_int (a int) USING orioledb;
		""")

		node.safe_psql("INSERT INTO tab_int VALUES (generate_series(1,1000))")

		with self.getReplica(has_restoring=True) as replica:
			node.safe_psql(
			    "INSERT INTO tab_int VALUES (generate_series(1001,2000))")
			recovery_lsn = node.safe_psql(
			    "SELECT pg_current_wal_lsn()").decode().strip()

			replica.append_conf(f"""
recovery_target_lsn = '{recovery_lsn}'
recovery_target_action = 'pause'
""")

			replica.start()

			node.safe_psql(
			    "INSERT INTO tab_int VALUES (generate_series(2001,3000))")
			node.safe_psql("SELECT pg_switch_wal()")

			replica.poll_query_until("SELECT pg_is_wal_replay_paused()",
			                         expected=True)

			self._assert_visible_series(replica, 2000, 2000)

	def test_recovery_target_lsn_sync_inclusive_heap(self):
		node = self.node
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE tab_int (a int) USING orioledb;
			CREATE TABLE heap_marker (a int);
		""")

		node.safe_psql("INSERT INTO tab_int VALUES (generate_series(1,1000))")

		with self.getReplica(has_restoring=True) as replica:
			node.safe_psql(
			    "INSERT INTO tab_int VALUES (generate_series(1001,2000))")
			node.safe_psql("INSERT INTO heap_marker VALUES (1)")
			recovery_lsn = node.safe_psql(
			    "SELECT pg_current_wal_lsn()").decode().strip()

			replica.append_conf(f"""
recovery_target_lsn = '{recovery_lsn}'
recovery_target_action = 'pause'
""")

			replica.start()

			node.safe_psql("SELECT pg_switch_wal()")

			replica.poll_query_until("SELECT pg_is_wal_replay_paused()",
			                         expected=True)

			self._assert_visible_series(replica, 2000, 2000)

	def test_recovery_target_lsn_sync_inclusive_base_backup_heap(self):
		node = self.node
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE tab_int (a int) USING orioledb;
			CREATE TABLE heap_marker (a int);
		""")

		node.safe_psql("INSERT INTO tab_int VALUES (generate_series(1,1000))")

		with self.getReplica(has_restoring=True) as replica:
			node.safe_psql("INSERT INTO heap_marker VALUES (1)")
			recovery_lsn = node.safe_psql(
			    "SELECT pg_current_wal_lsn()").decode().strip()

			replica.append_conf(f"""
recovery_target_lsn = '{recovery_lsn}'
recovery_target_action = 'pause'
""")

			replica.start()

			node.safe_psql("SELECT pg_switch_wal()")

			replica.poll_query_until("SELECT pg_is_wal_replay_paused()",
			                         expected=True)

			self._assert_visible_series(replica, 1000, 1000)

	def test_recovery_target_lsn_sync_inclusive_late(self):
		node = self.node
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE tab_int (a int) USING orioledb;
		""")

		node.safe_psql("INSERT INTO tab_int VALUES (generate_series(1,1000))")

		with self.getReplica(has_restoring=True) as replica:
			node.safe_psql(
			    "INSERT INTO tab_int VALUES (generate_series(1001,2000))")
			node.safe_psql(
			    "INSERT INTO tab_int VALUES (generate_series(2001,3000))")
			recovery_lsn = node.safe_psql(
			    "SELECT pg_current_wal_lsn()").decode().strip()

			replica.append_conf(f"""
recovery_target_lsn = '{recovery_lsn}'
recovery_target_action = 'pause'
""")

			replica.start()

			node.safe_psql(
			    "INSERT INTO tab_int VALUES (generate_series(3001,4000))")
			node.safe_psql("SELECT pg_switch_wal()")

			replica.poll_query_until("SELECT pg_is_wal_replay_paused()",
			                         expected=True)

			self._assert_visible_series(replica, 3000, 3000)

	def test_recovery_target_lsn_sync_exclusive(self):
		node = self.node
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE tab_int (a int) USING orioledb;
		""")

		node.safe_psql("INSERT INTO tab_int VALUES (generate_series(1,1000))")

		with self.getReplica(has_restoring=True) as replica:
			node.safe_psql(
			    "INSERT INTO tab_int VALUES (generate_series(1001,2000))")
			recovery_lsn = node.safe_psql(
			    "SELECT pg_current_wal_lsn()").decode().strip()

			replica.append_conf(f"""
recovery_target_lsn = '{recovery_lsn}'
recovery_target_inclusive = false
recovery_target_action = 'pause'
""")

			replica.start()

			node.safe_psql(
			    "INSERT INTO tab_int VALUES (generate_series(2001,3000))")
			node.safe_psql("SELECT pg_switch_wal()")

			replica.poll_query_until("SELECT pg_is_wal_replay_paused()",
			                         expected=True)

			self._assert_visible_series(replica, 2000, 2000)

	def test_recovery_target_lsn_sync_exclusive_base_backup(self):
		node = self.node
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE tab_int (a int) USING orioledb;
		""")

		node.safe_psql("INSERT INTO tab_int VALUES (generate_series(1,1000))")

		with self.getReplica(has_restoring=True) as replica:
			recovery_lsn = node.safe_psql(
			    "SELECT pg_current_wal_lsn()").decode().strip()

			replica.append_conf(f"""
recovery_target_lsn = '{recovery_lsn}'
recovery_target_inclusive = false
recovery_target_action = 'pause'
""")

			replica.start()

			node.safe_psql(
			    "INSERT INTO tab_int VALUES (generate_series(1001,2000))")
			node.safe_psql("SELECT pg_switch_wal()")

			replica.poll_query_until("SELECT pg_is_wal_replay_paused()",
			                         expected=True)

			self._assert_visible_series(replica, 1000, 1000)

	def test_recovery_target_pause_resume(self):
		"""Resume WAL replay after pause without restarting the replica."""
		node = self.node
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE tab_int (a int) USING orioledb;
		""")

		node.safe_psql("INSERT INTO tab_int VALUES (generate_series(1,1000))")

		with self.getReplica(has_restoring=True) as replica:
			con = node.connect()
			con.begin()
			con.execute(
			    "INSERT INTO tab_int VALUES (generate_series(1001,2000))")
			recovery_lsn = node.safe_psql(
			    "SELECT pg_current_wal_lsn()").decode().strip()
			con.commit()
			con.close()

			node.safe_psql(
			    "INSERT INTO tab_int VALUES (generate_series(2001,3000))")
			node.safe_psql("SELECT pg_switch_wal()")

			replica.append_conf(f"""
recovery_target_lsn = '{recovery_lsn}'
recovery_target_action = 'pause'
""")

			replica.start()

			replica.poll_query_until("SELECT pg_is_wal_replay_paused()",
			                         expected=True)
			self._assert_visible_series(replica, 1000, 1000)

			replica.safe_psql("SELECT pg_wal_replay_resume()")

			replica.poll_query_until("SELECT NOT pg_is_in_recovery()",
			                         expected=True)
			self._assert_visible_series(replica, 1000, 1000)

	def test_recovery_target_pause_resume_open_xact(self):
		"""Resume after pause with an in-flight transaction at the target."""
		node = self.node
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE tab_int (a int) USING orioledb;
		""")

		node.safe_psql("INSERT INTO tab_int VALUES (generate_series(1,1000))")

		with self.getReplica(has_restoring=True) as replica:
			con = node.connect()
			con.begin()
			con.execute(
			    "INSERT INTO tab_int VALUES (generate_series(1001,2000))")
			node.safe_psql("CHECKPOINT")
			con.execute(
			    "INSERT INTO tab_int VALUES (generate_series(2001,3000))")
			recovery_lsn = node.safe_psql(
			    "SELECT pg_current_wal_lsn()").decode().strip()
			con.commit()
			con.close()

			node.safe_psql(
			    "INSERT INTO tab_int VALUES (generate_series(3001,4000))")
			node.safe_psql("SELECT pg_switch_wal()")

			replica.append_conf(f"""
recovery_target_lsn = '{recovery_lsn}'
recovery_target_action = 'pause'
""")

			replica.start()

			replica.poll_query_until("SELECT pg_is_wal_replay_paused()",
			                         expected=True)
			self._assert_visible_series(replica, 1000, 1000)

			replica.safe_psql("SELECT pg_wal_replay_resume()")

			replica.poll_query_until("SELECT NOT pg_is_in_recovery()",
			                         expected=True)
			self._assert_visible_series(replica, 1000, 1000)

	def test_recovery_target_pause_retry_open_xact(self):
		node = self.node
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE tab_int (a int) USING orioledb;
		""")

		node.safe_psql("INSERT INTO tab_int VALUES (generate_series(1,1000))")

		with self.getReplica(has_restoring=True) as replica:
			con = node.connect()
			con.begin()
			con.execute(
			    "INSERT INTO tab_int VALUES (generate_series(1001,2000))")
			node.safe_psql("CHECKPOINT")
			con.execute(
			    "INSERT INTO tab_int VALUES (generate_series(2001,3000))")
			recovery_lsn = node.safe_psql(
			    "SELECT pg_current_wal_lsn()").decode().strip()
			con.commit()
			con.close()
			node.safe_psql("SELECT pg_switch_wal()")

			replica.append_conf(f"""
recovery_target_lsn = '{recovery_lsn}'
recovery_target_action = 'pause'
""")

			replica.start()

			replica.poll_query_until("SELECT pg_is_wal_replay_paused()",
			                         expected=True)
			self._assert_visible_series(replica, 1000, 1000)

			replica.stop()
			replica.append_conf("recovery_target_lsn = ''")
			replica.start()

			end_lsn = node.safe_psql(
			    "SELECT pg_current_wal_lsn()").decode().strip()
			replica.poll_query_until(
			    f"SELECT pg_last_wal_replay_lsn() >= '{end_lsn}'::pg_lsn",
			    expected=True)
			replica.poll_query_until("SELECT orioledb_recovery_synchronized()",
			                         expected=True)

			self._assert_visible_series(replica, 3000, 3000)

	def test_recovery_target_pause_resume_single_process(self):
		"""Resume after pause in single-process recovery mode."""
		node = self.node
		node.append_conf("max_worker_processes = 2")
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE tab_int (a int) USING orioledb;
		""")

		node.safe_psql("INSERT INTO tab_int VALUES (generate_series(1,1000))")

		with self.getReplica(has_restoring=True) as replica:
			con = node.connect()
			con.begin()
			con.execute(
			    "INSERT INTO tab_int VALUES (generate_series(1001,2000))")
			recovery_lsn = node.safe_psql(
			    "SELECT pg_current_wal_lsn()").decode().strip()
			con.commit()
			con.close()

			node.safe_psql(
			    "INSERT INTO tab_int VALUES (generate_series(2001,3000))")
			node.safe_psql("SELECT pg_switch_wal()")

			replica.append_conf(f"""
recovery_target_lsn = '{recovery_lsn}'
recovery_target_action = 'pause'
""")

			replica.start()

			replica.poll_query_until("SELECT pg_is_wal_replay_paused()",
			                         expected=True)
			self._assert_visible_series(replica, 1000, 1000)

			replica.safe_psql("SELECT pg_wal_replay_resume()")

			replica.poll_query_until("SELECT NOT pg_is_in_recovery()",
			                         expected=True)
			self._assert_visible_series(replica, 1000, 1000)

	def test_recovery_replacing_deleted_tuples_with_larger_one(self):
		with self.node as master:
			master.start()
			master.safe_psql("""
				CREATE EXTENSION orioledb;
				CREATE TABLE test_text (
					x text NOT NULL PRIMARY KEY,
					y text
				) USING orioledb;
				INSERT INTO test_text (x, y)
					SELECT id, id FROM generate_series(1, 5) id;
			""")

			master.safe_psql("""
				DELETE FROM test_text WHERE x = '1';
			""")
			master.safe_psql("""
				INSERT INTO test_text (x, y) VALUES
					('1', '100001');
			""")
			master.safe_psql("""
				DELETE FROM test_text WHERE x = '1';
			""")
			master.safe_psql("""
				INSERT INTO test_text (x, y) VALUES ('1', '100000000000000001');
			""")

			master.stop(["-m", 'immediate'])
			master.start()
			self.assertEqual(master.execute("SELECT * FROM test_text"),
			                 [('1', '100000000000000001'), ('2', '2'),
			                  ('3', '3'), ('4', '4'), ('5', '5')])
