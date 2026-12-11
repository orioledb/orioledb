#!/usr/bin/env python3
# coding: utf-8

import unittest
import testgres
import time
import re
import os
import signal
import subprocess

from .base_test import BaseTest
from .base_test import wait_checkpointer_stopevent
from .base_test import wait_stopevent
from .base_test import generate_string
from .base_test import ThreadQueryExecutor
from testgres.enums import NodeStatus
from testgres.exceptions import StartNodeException

import string
import random

# Bounds of the parked commit restart scenario, in seconds.
PARKED_COMMIT_PID_GONE_TIMEOUT_S = 5
PARKED_COMMIT_PARK_TIMEOUT_S = 30
PARKED_COMMIT_POLL_S = 0.1

# Bounds of the dead backend restart scenario, in seconds.  Each step
# before the death of the postmaster takes much less than a second.
DEAD_BACKEND_PARK_TIMEOUT_S = 30
# Time for the old backend to end after the death of the postmaster.  A fix
# makes it end at once, as the checkpointer of the parked commit scenario
# does.
DEAD_BACKEND_PID_GONE_TIMEOUT_S = 5
# The stop event that parks a backend before its call of oxid_get_csn() in
# o_btree_modify_handle_conflicts(), with the leaf page locked.
DEAD_BACKEND_PARK_EVENT = 'before_modify_oxid_get_csn'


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


def pid_ended(pid):
	"""True when the process is gone, or is a zombie that holds no resource."""
	if pid_gone(pid):
		return True
	state = subprocess.run(
	    ['ps', '-o', 'stat=', '-p', str(pid)], capture_output=True,
	    text=True).stdout
	return state.strip().startswith('Z')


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

	def test_restart_with_page_lock_of_dead_backend(self):
		# A backend dies with the lock of a leaf page set.  When the postmaster
		# dies, the abort of another backend must lock that page.  That backend
		# then stays attached to the shared memory.  Each new postmaster stops at
		# the FATAL "pre-existing shared memory block ... is still in use".
		# The test is in this file because this file has the helpers and the
		# sibling test with the same signature.
		node = self.node
		node.append_conf('postgresql.conf',
		                 "orioledb.enable_stopevents = true\n")
		node.start()
		node.safe_psql('postgres',
		               "CREATE EXTENSION IF NOT EXISTS orioledb;\n")
		# Two short rows fit one leaf page.
		node.safe_psql(
		    'postgres',
		    "CREATE TABLE o_test (id integer PRIMARY KEY, val text)"
		    " USING orioledb;\n"
		    "INSERT INTO o_test VALUES (1, 'a'), (2, 'b');\n")

		# B has an undo item on the leaf page, so its abort must lock that page.
		# C parks at the stop event with that page locked.
		b_con, c_con = node.connect(), node.connect()
		ctl_con = node.connect()
		b_pid, c_pid = b_con.pid, c_con.pid
		postmaster_pid = node.pid

		# The fast stop of BaseTest.tearDown() cannot end a backend that waits on
		# a stop event.  Thus a failed setup stops the node at once.
		try:
			b_con.execute("UPDATE o_test SET val = 'B' WHERE id = 2;")
			ctl_con.execute(
			    f"SELECT pg_stopevent_set('{DEAD_BACKEND_PARK_EVENT}', 'true');"
			)
			ThreadQueryExecutor(
			    c_con, "UPDATE o_test SET val = 'C' WHERE id = 2;").start()
			wait_until(
			    lambda: ctl_con.execute(
			        "SELECT EXISTS (SELECT 1 FROM pg_stopevents() se "
			        "WHERE se.waiter_pids @> ARRAY[%d]);" % c_pid)[0][0],
			    'backend C parks at the stop event with the leaf page locked',
			    DEAD_BACKEND_PARK_TIMEOUT_S)
		except Exception:
			if node.status() == NodeStatus.Running:
				node.stop(['-m', 'immediate'])
			raise

		try:
			# A stopped postmaster cannot react to the death of C and cannot
			# send SIGQUIT to the other backends.  C is a zombie until the
			# postmaster is gone.
			os.kill(postmaster_pid, signal.SIGSTOP)
			os.kill(c_pid, signal.SIGKILL)
			wait_until(lambda: pid_ended(c_pid), 'backend C is dead',
			           DEAD_BACKEND_PARK_TIMEOUT_S)

			# B leaves its idle wait, and the abort of B queues for the page lock
			# of dead C.
			kill_pids([postmaster_pid])

			# The correct behavior: backend B ends and the node restarts.  On the
			# unfixed code B keeps the shared memory attached, and the start
			# attempt stops with the FATAL "pre-existing shared memory block ...
			# is still in use".
			try:
				wait_until(
				    lambda: pid_gone(b_pid),
				    f'backend B ({b_pid}) is gone after the death of the postmaster',
				    DEAD_BACKEND_PID_GONE_TIMEOUT_S)
			except AssertionError as not_ended:
				# The restart is the assertion, also when this wait ends.
				try:
					node.start()
				except StartNodeException as not_started:
					raise AssertionError(str(not_ended)) from not_started
				self.fail(f'{not_ended}. The node restarted')
			node.start()
		finally:
			kill_pids([postmaster_pid, b_pid, c_pid])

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
