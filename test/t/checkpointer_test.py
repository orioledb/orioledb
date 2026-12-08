#!/usr/bin/env python3
# coding: utf-8

import unittest
import testgres
import time
import re
import os
import signal

from .base_test import BaseTest
from .base_test import wait_checkpointer_stopevent
from .base_test import wait_stopevent
from .base_test import generate_string
from .base_test import ThreadQueryExecutor
from testgres.enums import NodeStatus

import string
import random

# Bounds of the parked commit restart scenario, in seconds.
PARKED_COMMIT_PID_GONE_TIMEOUT_S = 5
PARKED_COMMIT_PARK_TIMEOUT_S = 30
PARKED_COMMIT_POLL_S = 0.1


def wait_until(condition, what, timeout_s):
	"""Polls condition() until it is true; fails after timeout_s seconds."""
	deadline = time.monotonic() + timeout_s
	while not condition():
		if time.monotonic() > deadline:
			raise AssertionError(
			    f'Timed out after {timeout_s} s: expected that {what}')
		time.sleep(PARKED_COMMIT_POLL_S)


def pid_gone(pid):
	try:
		os.kill(pid, 0)
	except ProcessLookupError:
		return True
	return False


def kill_pids(pids):
	"""SIGKILLs the processes, then waits until they are gone."""
	for pid in pids:
		try:
			os.kill(pid, signal.SIGKILL)
		except ProcessLookupError:
			pass
	wait_until(lambda: all(pid_gone(pid) for pid in pids),
	           f'the processes {pids} are gone after SIGKILL',
	           PARKED_COMMIT_PID_GONE_TIMEOUT_S)


def log_since(node, offset):
	"""The server log written after the given byte offset."""
	with open(node.pg_log_file, errors='replace') as f:
		f.seek(offset)
		return f.read()


class CheckpointerTest(BaseTest):

	def test_checkpoint_by_time(self):
		node = self.node
		node.append_conf(
		    'postgresql.conf', "orioledb.debug_checkpoint_timeout = 2s\n"
		    "orioledb.enable_stopevents = true\n")
		node.start()
		con1 = node.connect()

		node.safe_psql('postgres',
		               "CREATE EXTENSION IF NOT EXISTS orioledb;\n")

		node.safe_psql(
		    'postgres', "CREATE TABLE IF NOT EXISTS o_test (\n"
		    "	id integer NOT NULL,\n"
		    "	val text,\n"
		    "	PRIMARY KEY (id)\n"
		    ") USING orioledb;\n")
		con1.execute("SELECT pg_stopevent_set('checkpoint_step', 'true');")

		node.safe_psql(
		    'postgres', "INSERT INTO o_test\n"
		    "	(SELECT id, id || 'val' FROM generate_series(1, 1000, 1) id);\n")

		wait_checkpointer_stopevent(node)

		con1.execute("SELECT pg_stopevent_reset('checkpoint_step')")
		con1.close()

		node.stop(['-m', 'immediate'])

		self.assertTrue(self.is_checkpoint_exist())

		node.start()
		self.assertEqual(
		    str(
		        node.execute(
		            'postgres',
		            'SELECT * FROM o_test WHERE id BETWEEN 1 and 8;')),
		    "[(1, '1val'), (2, '2val'), (3, '3val'), (4, '4val'), (5, '5val'),"
		    " (6, '6val'), (7, '7val'), (8, '8val')]")
		node.stop()

	def test_checkpoint_by_wal_size(self):
		node = self.node
		node.append_conf(
		    'postgresql.conf', "orioledb.main_buffers = 500MB\n"
		    "max_wal_size = 32MB\n"
		    "orioledb.enable_stopevents = true\n")
		node.start()
		node.safe_psql('postgres',
		               "CREATE EXTENSION IF NOT EXISTS orioledb;\n")
		con1 = node.connect()
		node.safe_psql(
		    'postgres', "CREATE TABLE IF NOT EXISTS o_test (\n"
		    "    val text\n"
		    ") USING orioledb;\n"
		    "TRUNCATE o_test;\n")
		con1.execute("SELECT pg_stopevent_set('checkpoint_step', 'true');")

		con2 = node.connect()

		val = generate_string(2000)
		for _ in range(0, 10000):
			con2.execute("INSERT INTO o_test VALUES ('%s');" % (val))
		con2.commit()

		wait_checkpointer_stopevent(node)
		con1.execute("SELECT pg_stopevent_reset('checkpoint_step')")
		con1.close()
		con2.close()
		node.stop(['-m', 'immediate'])

		self.assertTrue(self.is_checkpoint_exist())

		node.start()

		self.assertEqual(
		    node.execute('postgres', 'SELECT count(*) FROM o_test;')[0][0],
		    10000)
		node.stop()

	def test_restart_with_parked_commit(self):
		# The postmaster is killed while one backend is inside the commit window
		# and the checkpointer waits for that backend.  A process that stays
		# attached to the shared memory stops each new postmaster at the FATAL
		# "pre-existing shared memory block ... is still in use".
		node = self.node
		node.append_conf('postgresql.conf',
		                 "orioledb.enable_stopevents = true\n")
		node.start()
		node.safe_psql('postgres',
		               "CREATE EXTENSION IF NOT EXISTS orioledb;\n")
		node.safe_psql(
		    'postgres',
		    "CREATE TABLE o_test (id integer PRIMARY KEY, val text)"
		    " USING orioledb;\n"
		    "INSERT INTO o_test VALUES (1, 'foo');\n")

		commit_con = node.connect(autocommit=True)
		commit_pid = commit_con.pid
		chkp_con = node.connect()
		postmaster_pid = node.pid
		# One backend parks inside the commit window.  Only
		# wal_after_commit() clears its commit slot.  A clean exit of the
		# backend runs XACT_EVENT_ABORT, which calls wal_after_commit().  Only
		# PANIC or SIGKILL leaves the slot published.
		node.execute(
		    "SELECT pg_stopevent_set('before_wal_after_commit', 'true');")
		ThreadQueryExecutor(
		    commit_con, "UPDATE o_test SET val = 'bar' WHERE id = 1;").start()
		# The fast stop of BaseTest.tearDown() cannot end a backend that waits
		# on a stop event.  Thus a failed setup stops the node at once.
		try:
			wait_stopevent(node, commit_pid)

			# Let the checkpointer enter the OrioleDB checkpoint and reach
			# wait_finish_active_commits().
			log_offset = os.path.getsize(node.pg_log_file)
			ThreadQueryExecutor(chkp_con, "CHECKPOINT;").start()
			wait_until(
			    lambda: re.search(r'orioledb checkpoint \d+ started',
			                      log_since(node, log_offset)),
			    'the checkpointer logs the start of the OrioleDB checkpoint',
			    PARKED_COMMIT_PARK_TIMEOUT_S)
			checkpointer_pid = node.execute(
			    "SELECT pid FROM pg_stat_activity "
			    "WHERE backend_type = 'checkpointer';")[0][0]
		except Exception:
			if node.status() == NodeStatus.Running:
				node.stop(['-m', 'immediate'])
			raise

		try:
			# SIGSTOP the backend before the kill of the postmaster.  An awake
			# backend exits after the postmaster dies and clears its commit
			# slot.
			os.kill(commit_pid, signal.SIGSTOP)
			kill_pids([postmaster_pid])
			kill_pids([commit_pid])

			# A fix makes the old checkpointer exit when the postmaster dies.
			# The restart is the assertion, also when this wait ends.
			try:
				wait_until(lambda: pid_gone(checkpointer_pid),
				           f'the checkpointer {checkpointer_pid} is gone',
				           PARKED_COMMIT_PID_GONE_TIMEOUT_S)
			except AssertionError:
				pass

			# The correct behavior: the node restarts.  On the unfixed code
			# the old checkpointer stays in wait_finish_active_commits() and
			# keeps the shared memory attached.  Then node.start() fails with
			# the FATAL "pre-existing shared memory block ... is still in use".
			node.start()
		finally:
			kill_pids([commit_pid, checkpointer_pid])

	def is_checkpoint_exist(self):
		orioledb_dir = self.node.data_dir + "/orioledb_data"
		exist = False
		for f in os.listdir(orioledb_dir):
			dbDir = os.path.join(orioledb_dir, f)
			if os.path.isdir(dbDir):
				for ff in os.listdir(dbDir):
					if re.match(r".*[1-9]\.map$", ff):
						exist = True
		return exist
