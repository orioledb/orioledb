#!/usr/bin/env python3
# coding: utf-8

import os
import re
import signal
import unittest
import testgres
import logging
import time

from .base_test import BaseTest
from .base_test import ThreadQueryExecutor

from testgres.enums import NodeStatus
from testgres.exceptions import QueryException


class RecoveryWorkerTest(BaseTest):

	def test_recovery_worker(self):
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		    "CREATE TABLE IF NOT EXISTS o_test (\n"
		    "	id integer NOT NULL,\n"
		    "	val text,\n"
		    "	PRIMARY KEY (id)"
		    ") USING orioledb;\n"
		    "INSERT INTO o_test\n"
		    "	(SELECT id, id || 'val' FROM generate_series(1, 1000, 1) id);\n")
		node.safe_psql('postgres', 'CHECKPOINT;')
		con1 = node.connect()
		con1.begin()
		con1.execute("UPDATE o_test SET val = 'xxx1' WHERE id = 1;")
		con1.execute("DELETE FROM o_test WHERE id = 2;")
		con1.execute("INSERT INTO o_test VALUES (1001, 'xxx2');")
		con1.commit()
		con2 = node.connect()
		con2.begin()
		con2.execute("UPDATE o_test SET val = 'yyy1' WHERE id = 3;")
		con2.execute("DELETE FROM o_test WHERE id = 4;")
		con2.execute("INSERT INTO o_test VALUES (1002, 'yyy2');")
		con2.commit()
		con1.close()
		con2.close()
		node.stop(['-m', 'immediate'])

		node.start()
		self.assertEqual(
		    str(
		        node.execute(
		            'postgres',
		            'SELECT * FROM o_test WHERE id BETWEEN 1 and 8;')),
		    "[(1, 'xxx1'), (3, 'yyy1'), (5, '5val'), (6, '6val'), (7, '7val'), (8, '8val')]"
		)
		node.stop()

	def test_too_much_workers(self):
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		    "CREATE TABLE IF NOT EXISTS o_test (\n"
		    "	id integer NOT NULL,\n"
		    "	val text\n"
		    ") USING orioledb;\n"
		    "INSERT INTO o_test\n"
		    "	(SELECT id, id || 'val' FROM generate_series(1, 1000, 1) id);\n")
		node.stop(['-m', 'immediate'])

		node.append_conf(
		    'postgresql.conf', "max_worker_processes = 8\n"
		    "orioledb.recovery_pool_size = 12\n"
		    "restart_after_crash = off\n")

		node.start()
		self.assertEqual(
		    node.execute('SELECT count(*) FROM o_test;')[0][0], 1000)
		with open(node.pg_log_file) as f:
			self.assertIn('WARNING:  unable to start recovery workers',
			              f.read())

	def test_too_much_index_workers(self):
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		    "CREATE TABLE IF NOT EXISTS o_test (\n"
		    "	id integer NOT NULL,\n"
		    "	val text\n"
		    ") USING orioledb;\n"
		    "INSERT INTO o_test\n"
		    "	(SELECT id, id || 'val' FROM generate_series(1, 1000, 1) id);\n"
		    "CREATE INDEX o_test_idx ON o_test(val);")
		node.stop(['-m', 'immediate'])

		node.append_conf(
		    'postgresql.conf', "max_worker_processes = 8\n"
		    "orioledb.recovery_pool_size = 3\n"
		    "orioledb.recovery_idx_pool_size = 12\n"
		    "restart_after_crash = off\n")

		node.start()
		self.assertEqual(
		    node.execute(
		        'SELECT count(*) FROM (SELECT * FROM o_test ORDER BY val) x;')
		    [0][0], 1000)
		with open(node.pg_log_file) as f:
			self.assertIn('WARNING:  unable to start recovery workers',
			              f.read())

	def recovery_worker_pids(self, node):
		"""
		Pids of the recovery workers of the node by worker number, as the
		workers logged them at start.
		"""
		pids = {}
		with open(node.pg_log_file) as f:
			for match in re.finditer(
			    r'\[(\d+)\] LOG:  orioledb recovery worker (\d+) started',
			    f.read()):
				pids[int(match.group(2))] = int(match.group(1))
		return pids

	def test_standby_stops_when_worker_exits(self):
		"""
		A recovery worker of a standby exits with an error while the startup
		process waits for WAL and has nothing to send.  The standby must
		stop, not go on without the worker.
		"""
		node = self.node
		node.append_conf('postgresql.conf',
		                 "orioledb.recovery_pool_size = 3\n")
		node.start()
		node.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE TABLE o_test (id int PRIMARY KEY) USING orioledb;
			INSERT INTO o_test SELECT generate_series(1, 100);
		""")
		replica = self.getReplica()
		replica.start()
		self.catchup_orioledb(replica)
		self.assertEqual(
		    replica.execute("SELECT count(*) FROM o_test")[0][0], 100)

		pids = self.recovery_worker_pids(replica)
		self.assertIn(1, pids)

		# The primary stays idle from here on
		os.kill(pids[1], signal.SIGTERM)

		deadline = time.time() + 120
		while (replica.status() == NodeStatus.Running
		       and time.time() < deadline):
			time.sleep(0.1)
		self.assertNotEqual(replica.status(), NodeStatus.Running,
		                    "the standby goes on without a recovery worker")
		with open(replica.pg_log_file) as f:
			log = f.read()
		self.assertIn("FATAL:  orioledb recovery worker 1 exited unexpectedly",
		              log)

	def test_standby_shutdown_does_not_blame_workers(self):
		"""
		A shutdown stops the recovery workers along with the startup process.
		That is not a worker failure.
		"""
		node = self.node
		node.append_conf('postgresql.conf',
		                 "orioledb.recovery_pool_size = 3\n")
		node.start()
		node.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE TABLE o_test (id int PRIMARY KEY) USING orioledb;
		""")
		replica = self.getReplica()
		replica.start()
		for i in range(5):
			node.safe_psql(
			    f"INSERT INTO o_test SELECT generate_series({i * 100 + 1}, "
			    f"{i * 100 + 100});")
			self.catchup_orioledb(replica)
			replica.stop(['-m', 'fast'] if i % 2 == 0 else ['-m', 'smart'])
			replica.start()
		self.catchup_orioledb(replica)
		self.assertEqual(
		    replica.execute("SELECT count(*) FROM o_test")[0][0], 500)
		replica.stop()
		with open(replica.pg_log_file) as f:
			self.assertNotIn("exited unexpectedly", f.read())

	def wait_recovery_breakpoint(self, block_pid):
		recovery_pid = None
		while recovery_pid == None:
			recovery_pid = self.node.execute(
			    "SELECT pid FROM pg_stat_activity WHERE backend_type = 'orioledb recovery master';"
			)
			if len(recovery_pid) > 0 and len(recovery_pid[0]) > 0:
				recovery_pid = recovery_pid[0][0]
			else:
				recovery_pid = None

		self.wait_breakpoint(recovery_pid, block_pid)

	def wait_breakpoint(self, blocked_pid, block_pid):
		while self.node.execute(
		    "SELECT pg_isolation_test_session_is_blocked(%d, '{%d}');" %
		    (blocked_pid, block_pid))[0][0] == False:
			continue

	def test_restartpoint_waits_for_worker(self):
		"""
		A recovery worker applies a change after the standby's restartpoint
		has written the page.  The restartpoint must not pin replay past the
		change, or the standby loses it when it restarts.
		"""
		node = self.node
		node.append_conf('postgresql.conf',
		                 "orioledb.enable_stopevents = true\n")
		node.start()
		node.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE TABLE o_test (id int PRIMARY KEY) USING orioledb;
			INSERT INTO o_test VALUES (0);
		""")
		replica = self.getReplica()
		replica.start()
		self.catchup_orioledb(replica)

		replica.safe_psql("SELECT pg_stopevent_set('recovery_worker_apply', "
		                  "'$backendType == \"orioledb recovery worker\"');")
		node.safe_psql("INSERT INTO o_test VALUES (1);")
		replica.poll_query_until(
		    "SELECT coalesce(array_length(waiter_pids, 1), 0) > 0 "
		    "FROM pg_stopevents() WHERE stopevent = 'recovery_worker_apply'",
		    sleep_time=0.1,
		    max_attempts=300)

		# A checkpoint record for the restartpoint, after the insert
		node.safe_psql("CHECKPOINT;")
		lsn = node.execute("SELECT pg_current_wal_lsn();")[0][0]
		# pg_last_wal_replay_lsn() waits for the workers, so wait for the
		# startup process to have nothing left to replay
		replica.poll_query_until(
		    f"SELECT pg_last_wal_receive_lsn() >= '{lsn}'::pg_lsn AND "
		    "EXISTS (SELECT FROM pg_stat_activity "
		    "WHERE backend_type = 'startup' "
		    "AND wait_event = 'RecoveryWalStream')",
		    sleep_time=0.1,
		    max_attempts=300)

		since = os.path.getsize(replica.pg_log_file)
		con = replica.connect()
		t = ThreadQueryExecutor(con, "CHECKPOINT;")
		t.start()

		# The restartpoint either waits for the worker or, without waiting,
		# writes o_test while the worker is parked
		deadline = time.time() + 5
		while time.time() < deadline:
			with open(replica.pg_log_file, errors='replace') as f:
				f.seek(since)
				if "waits for recovery workers" in f.read():
					break
			time.sleep(0.1)

		replica.safe_psql(
		    "SELECT pg_stopevent_reset('recovery_worker_apply');")
		t.join()
		con.close()

		replica.restart()
		replica.poll_query_until("SELECT orioledb_recovery_synchronized()",
		                         max_attempts=60)
		self.assertEqual(replica.execute("SELECT * FROM o_test ORDER BY id;"),
		                 [(0, ), (1, )])
		replica.stop()
		node.stop()
