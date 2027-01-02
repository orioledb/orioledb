#!/usr/bin/env python3
# coding: utf-8

import glob
import os
import signal
import struct
import threading
import time

from .base_test import BaseTest
from .base_test import wait_checkpointer_stopevent

# uint32 count, then that many XidFileRec: OXid, XidRecKind (+pad),
# UndoStackLocations (4 x UndoLocation), UndoLocation.
XID_REC_SIZE = 8 + 8 + 4 * 8 + 8
XID_HEADER_SIZE = 4


class RestartpointXidsTest(BaseTest):

	def xid_file(self, node):
		"""The newest xid file of a node, as (count, [oxid, ...], size)."""
		files = glob.glob(os.path.join(node.data_dir, 'orioledb_data',
		                               '*.xid'))
		self.assertTrue(files, "no xid file at all under %s" % node.data_dir)
		newest = max(files, key=lambda f: int(os.path.basename(f)[:-4]))
		with open(newest, 'rb') as f:
			blob = f.read()
		count = struct.unpack('<I', blob[:XID_HEADER_SIZE])[0]
		oxids = []
		for i in range(count):
			off = XID_HEADER_SIZE + i * XID_REC_SIZE
			if off + 8 > len(blob):
				break
			oxids.append(struct.unpack('<Q', blob[off:off + 8])[0])
		return os.path.basename(newest), count, oxids, len(blob)

	def test_restartpoint_records_in_progress_oxids(self):
		"""A standby's restartpoint must write down the oxids still open.

		The xid file is how a restarted standby learns which transactions
		were in progress: read_xids() turns each record into a
		COMMITSEQNO_INPROGRESS state with the undo stack to roll back.  On
		the primary the checkpointer snapshots its own backends in
		finish_write_xids(); on a standby the same information lives in the
		startup process and the recovery workers, which write it only when
		asked -- and the request is the last thing finish_write_xids() does,
		with close_xids_file() running straight after it.
		"""
		with self.node as master:
			master.start()
			with self.getReplica() as replica:
				replica.start()
				master.safe_psql("""
					CREATE EXTENSION orioledb;
					CREATE TABLE o_test (
						id integer NOT NULL,
						val text
					) USING orioledb;
					INSERT INTO o_test SELECT id, id || 'committed'
						FROM generate_series(1, 100) id;
				""")
				self.catchup_orioledb(replica)

				con1 = master.connect()
				con1.begin()
				con1.execute("INSERT INTO o_test SELECT id, id || 'open'"
				             " FROM generate_series(1000, 11000) id;")
				self.catchup_orioledb(replica)

				# Both sides checkpoint the same open transaction.
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)
				replica.safe_psql("CHECKPOINT;")

				mname, mcount, moxids, msize = self.xid_file(master)
				rname, rcount, roxids, rsize = self.xid_file(replica)
				print("# primary %s: count=%d oxids=%s size=%d" %
				      (mname, mcount, sorted(set(moxids)), msize))
				print("# standby %s: count=%d oxids=%s size=%d" %
				      (rname, rcount, sorted(set(roxids)), rsize))

				# The primary writes the open transaction down; the standby
				# has to as well, or a restart from this file has no record
				# of it.
				self.assertGreater(
				    mcount, 0,
				    "the primary's own checkpoint recorded no in-progress"
				    " transaction")
				self.assertGreater(
				    rcount, 0,
				    "the standby's restartpoint recorded no in-progress"
				    " transaction (primary recorded %d)" % mcount)
				self.assertEqual(
				    sorted(set(roxids)), sorted(set(moxids)),
				    "standby and primary disagree on which oxids were open")

				con1.rollback()
				con1.close()

	def test_rollback_after_immediate_restart_across_restartpoints(self):
		"""The harsher shape: several restartpoints, then a crash restart.

		A clean restart writes a shutdown restartpoint and hands the recovery
		workers' state over through their temp files, which hides whether the
		restartpoint file carried anything.  Killing the standby leaves it to
		come back from the last restartpoint alone -- and the retain location
		of the open transaction is one of the things those records carry, so
		if they are missing the undo it needs may already be gone.
		"""
		with self.node as master:
			master.start()
			with self.getReplica() as replica:
				replica.start()
				master.safe_psql("""
					CREATE EXTENSION orioledb;
					CREATE TABLE o_test (
						id integer NOT NULL,
						val text
					) USING orioledb;""")
				self.catchup_orioledb(replica)

				con1 = master.connect()
				con1.begin()
				con1.execute("INSERT INTO o_test SELECT id, id || 'val'"
				             " FROM generate_series(1, 10000) id;")
				self.catchup_orioledb(replica)

				for _ in range(3):
					master.safe_psql("CHECKPOINT;")
					replica.safe_psql("CHECKPOINT;")
					self.catchup_orioledb(replica)

				replica.stop(['-m', 'immediate'])
				replica.start()
				self.catchup_orioledb(replica)

				self.assertEqual(
				    replica.execute("SELECT count(*) FROM o_test;")[0][0], 0,
				    "the standby shows rows of a transaction still open on"
				    " the primary")

				con1.rollback()
				con1.close()
				self.catchup_orioledb(replica)

				self.assertEqual(
				    master.execute("SELECT count(*) FROM o_test;")[0][0], 0)
				self.assertEqual(
				    replica.execute("SELECT count(*) FROM o_test;")[0][0], 0,
				    "rolled-back rows are visible on the standby")

	def test_promote_with_a_transaction_open_across_restartpoints(self):
		"""Promotion is where the standby has to roll the transaction back.

		While it is a standby someone else owns the outcome; once promoted,
		the open transaction is its own to abort, and the undo stack and
		retain location for that are what the restartpoint file carries.
		"""
		with self.node as master:
			master.start()
			with self.getReplica() as replica:
				replica.start()
				master.safe_psql("""
					CREATE EXTENSION orioledb;
					CREATE TABLE o_test (
						id integer NOT NULL,
						val text
					) USING orioledb;
					INSERT INTO o_test SELECT id, id || 'committed'
						FROM generate_series(1, 100) id;""")
				self.catchup_orioledb(replica)

				con1 = master.connect()
				con1.begin()
				con1.execute("INSERT INTO o_test SELECT id, id || 'open'"
				             " FROM generate_series(1000, 11000) id;")
				self.catchup_orioledb(replica)

				for _ in range(3):
					master.safe_psql("CHECKPOINT;")
					replica.safe_psql("CHECKPOINT;")
					self.catchup_orioledb(replica)

				replica.stop(['-m', 'immediate'])
				replica.start()
				self.catchup_orioledb(replica)

				master.stop(['-m', 'immediate'])
				replica.promote()
				replica.poll_query_until("SELECT NOT pg_is_in_recovery();",
				                         expected=True)

				self.assertEqual(
				    replica.execute("SELECT count(*) FROM o_test;")[0][0], 100,
				    "the promoted node kept rows of a transaction that never"
				    " committed")
				replica.safe_psql("CHECKPOINT;")
				replica.restart()
				self.assertEqual(
				    replica.execute("SELECT count(*) FROM o_test;")[0][0], 100,
				    "uncommitted rows came back after a restart of the"
				    " promoted node")

	def test_savepoint_rollback_in_stage0_with_worker_stacks(self):
		"""A savepoint rollback replayed in stage 0 against per-worker stacks.

		A standby's restartpoint writes one undo stack per recovery worker
		for each open transaction, so the xid file can hold several stacks of
		the same kind for one oxid.  A crash restart from it replays the
		transaction's ROLLBACK TO SAVEPOINT inside the stage-0 window
		[sysTreesStartPtr, replayStartPtr).  The captured stacks already
		reflect it, and once the transaction rolls back, each of them has to
		be aborted on its own.
		"""
		with self.node as master:
			master.append_conf("orioledb.enable_stopevents = on\n")
			master.start()
			with self.getReplica() as replica:
				replica.start()
				master.safe_psql("""
					CREATE EXTENSION orioledb;
					CREATE TABLE o_test (
						id integer PRIMARY KEY,
						val text
					) USING orioledb;""")
				self.catchup_orioledb(replica)

				con1 = master.connect()
				con1.begin()
				con1.execute("INSERT INTO o_test SELECT id, id || 'val'"
				             " FROM generate_series(1, 3000) id;")
				self.catchup_orioledb(replica)

				# A standby only takes a restartpoint at a checkpoint record
				# it has replayed.
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)

				replica.safe_psql("SELECT pg_stopevent_set("
				                  "'checkpoint_before_replay_start', 'true');")
				ckpt_err = []

				def do_ckpt():
					try:
						replica.safe_psql("CHECKPOINT;")
					except Exception as e:  # noqa: BLE001
						ckpt_err.append(e)

				t_ckpt = threading.Thread(target=do_ckpt)
				t_ckpt.start()
				wait_checkpointer_stopevent(replica)

				# Lands in the restartpoint's [sysTreesStartPtr,
				# replayStartPtr) window.  The trailing insert flushes the
				# backend's WAL buffer, ROLLBACK TO SAVEPOINT included.
				con1.execute("SAVEPOINT s1;")
				con1.execute("UPDATE o_test SET val = 'sp' WHERE id <= 3000;")
				con1.execute("ROLLBACK TO SAVEPOINT s1;")
				con1.execute("INSERT INTO o_test SELECT id, id || 'tail'"
				             " FROM generate_series(10001, 200000) id;")
				self.catchup_orioledb(replica)

				replica.safe_psql("SELECT pg_stopevent_reset("
				                  "'checkpoint_before_replay_start');")
				t_ckpt.join()
				if ckpt_err:
					raise ckpt_err[0]

				fname, count, oxids, size = self.xid_file(replica)
				print("# standby %s: count=%d records per oxid=%s" %
				      (fname, count, {
				          o: oxids.count(o)
				          for o in set(oxids)
				      }))

				con1.rollback()
				con1.close()
				self.catchup_orioledb(replica)

				replica.stop(['-m', 'immediate'])
				replica.start()
				self.catchup_orioledb(replica)

				# Move the standby's xmin past the aborted transaction: rows
				# whose undo was never applied then read as committed.
				master.safe_psql("CREATE TABLE o_other (id int PRIMARY KEY)"
				                 " USING orioledb;")
				for i in range(2):
					master.safe_psql("INSERT INTO o_other VALUES (%d);" % i)
					master.safe_psql("CHECKPOINT;")
					self.catchup_orioledb(replica)
					replica.safe_psql("CHECKPOINT;")

				self.assertEqual(
				    master.execute("SELECT count(*) FROM o_test;")[0][0], 0)
				self.assertEqual(
				    replica.execute("SELECT count(*) FROM o_test;")[0][0], 0,
				    "rows of the rolled-back transaction reappeared on the"
				    " standby after its crash restart")

	def _clean_stop_with_transaction_from_xid_file(self, crash_restart):
		"""Stop a standby cleanly while it knows an open transaction only
		from the restartpoint xid file, then roll that transaction back.

		After the restart the transaction's undo stacks are in the startup
		process: read_xids() gives them to it, and with crash_restart the
		recovery runs in the startup process alone.  The startup process
		exits before the shutdown restartpoint, so it must leave its state
		for that restartpoint, or the restartpoint either waits for it
		forever (single-process recovery) or writes an xid file without the
		transaction.
		"""
		with self.node as master:
			master.start()
			with self.getReplica() as replica:
				if crash_restart:
					replica.append_conf('postgresql.conf',
					                    "restart_after_crash = on\n")
				replica.start()
				master.safe_psql("""
					CREATE EXTENSION orioledb;
					CREATE TABLE o_test (
						id integer NOT NULL,
						val text
					) USING orioledb;
					CREATE TABLE o_other (id int PRIMARY KEY) USING orioledb;""")

				con1 = master.connect()
				con1.begin()
				con1.execute("INSERT INTO o_test SELECT id, id || 'val'"
				             " FROM generate_series(1, 3000) id;")
				master.safe_psql("SELECT pg_switch_wal();")
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)
				replica.safe_psql("CHECKPOINT;")

				if crash_restart:
					since = os.path.getsize(replica.pg_log_file)
					# Kill a backend whose connection is still open: a pid read
					# through execute() belongs to a backend already exiting.
					with replica.connect() as victim:
						os.kill(victim.pid, signal.SIGKILL)
					# Poll the log, not SELECT 1: a connection can succeed
					# before the postmaster has reaped the dead child (see
					# recovery_collation_test._crash_a_backend).
					for _ in range(300):
						with open(replica.pg_log_file) as f:
							f.seek(since)
							if "Unable to make multiprocess recovery" in f.read(
							):
								break
						time.sleep(0.1)
					else:
						with open(replica.pg_log_file) as f:
							f.seek(since)
							self.fail("single-process recovery never appeared"
							          " in the log:\n" + f.read())
					for _ in range(300):
						try:
							replica.execute("SELECT 1;")
							break
						except Exception:
							time.sleep(0.1)
				else:
					replica.stop(['-m', 'immediate'])
					replica.start()
				self.catchup_orioledb(replica)

				# A new checkpoint record, so that the shutdown restartpoint
				# isn't skipped.
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)
				since = os.path.getsize(replica.pg_log_file)
				replica.stop()
				with open(replica.pg_log_file) as f:
					f.seek(since)
					self.assertNotIn("restartpoint postponed", f.read(),
					                 "the shutdown restartpoint was refused")
				replica.start()
				self.catchup_orioledb(replica)

				con1.rollback()
				con1.close()
				self.catchup_orioledb(replica)

				# Move the standby's xmin past the aborted transaction: rows
				# whose undo was never applied then read as committed.
				for i in range(2):
					master.safe_psql(f"INSERT INTO o_other VALUES ({i});")
					master.safe_psql("CHECKPOINT;")
					self.catchup_orioledb(replica)
					replica.safe_psql("CHECKPOINT;")

				self.assertEqual(
				    master.execute("SELECT count(*) FROM o_test;")[0][0], 0)
				self.assertEqual(
				    replica.execute("SELECT count(*) FROM o_test;")[0][0], 0,
				    "rolled-back rows are visible on the standby")

	def test_clean_stop_keeps_startup_checkpoint_stacks(self):
		self._clean_stop_with_transaction_from_xid_file(crash_restart=False)

	def test_clean_stop_after_crash_restart(self):
		self._clean_stop_with_transaction_from_xid_file(crash_restart=True)

	def check_stage0_window_then_commit(self, window_sql, checks):
		"""Run window_sql in a transaction open across a standby restartpoint.

		The statements land in the restartpoint's stage-0 window
		[sysTreesStartPtr, replayStartPtr): the restartpoint captures the
		undo stacks at its end, after them.  Then the standby crashes and
		restarts from that restartpoint, which replays the window in stage 0,
		and the primary commits.  Each query of checks has to return the
		same on both nodes.
		"""
		with self.node as master:
			master.append_conf("orioledb.enable_stopevents = on\n")
			master.start()
			with self.getReplica() as replica:
				replica.start()
				master.safe_psql("""
					CREATE EXTENSION orioledb;
					CREATE TABLE o_test (
						id integer PRIMARY KEY,
						val text
					) USING orioledb;""")
				self.catchup_orioledb(replica)

				con1 = master.connect()
				con1.begin()
				con1.execute("INSERT INTO o_test SELECT id, id || 'val'"
				             " FROM generate_series(1, 3000) id;")
				self.catchup_orioledb(replica)
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)

				replica.safe_psql("SELECT pg_stopevent_set("
				                  "'checkpoint_before_replay_start', 'true');")
				ckpt_err = []

				def do_ckpt():
					try:
						replica.safe_psql("CHECKPOINT;")
					except Exception as e:  # noqa: BLE001
						ckpt_err.append(e)

				t_ckpt = threading.Thread(target=do_ckpt)
				t_ckpt.start()
				wait_checkpointer_stopevent(replica)

				# A statement's WAL stays in the backend's buffer until a
				# large write flushes it, so window_sql ends with one.
				for sql in window_sql:
					con1.execute(sql)
				# DDL replay makes the recovery workers apply everything the
				# startup process has queued for them, so the restartpoint
				# images hold every row below replayStartPtr.  Without it,
				# #1754 loses more rows; drop it once that is fixed.
				master.safe_psql("CREATE TABLE o_sync (id int PRIMARY KEY)"
				                 " USING orioledb;")
				self.catchup_orioledb(replica)

				replica.safe_psql("SELECT pg_stopevent_reset("
				                  "'checkpoint_before_replay_start');")
				t_ckpt.join()
				if ckpt_err:
					raise ckpt_err[0]

				replica.stop(['-m', 'immediate'])
				replica.start()
				self.catchup_orioledb(replica)

				con1.execute("COMMIT;")
				con1.close()
				self.catchup_orioledb(replica)

				for query, expected in checks:
					self.assertEqual(master.execute(query)[0], expected)
					self.assertEqual(
					    replica.execute(query)[0], expected,
					    f"the standby lost committed rows: {query}")

	def test_savepoint_in_stage0_then_commit(self):
		"""Savepoint records replayed in stage 0 keep later rows.

		Rolling the captured stacks back to the savepoint again would reach
		the subtransaction created by the ROLLBACK TO SAVEPOINT, and undo the
		rows it inserted.  They are below replayStartPtr, come from the page
		images and are never replayed.
		"""
		self.check_stage0_window_then_commit([
		    "SAVEPOINT s1;",
		    "UPDATE o_test SET val = 'sp' WHERE id <= 3000;",
		    "ROLLBACK TO SAVEPOINT s1;",
		    "INSERT INTO o_test SELECT id, id || 'tail'"
		    " FROM generate_series(10001, 30000) id;",
		], [("SELECT count(*), count(*) FILTER (WHERE val = 'sp')"
		     " FROM o_test;", (23000, 0))])

	def test_released_savepoint_in_stage0_then_commit(self):
		"""A released savepoint replayed in stage 0 keeps its rows.

		No rollback at all: replaying the SAVEPOINT record alone rolled the
		captured stacks back to it, and undid the whole subtransaction.
		"""
		self.check_stage0_window_then_commit([
		    "SAVEPOINT s1;",
		    "INSERT INTO o_test SELECT id, id || 'sub'"
		    " FROM generate_series(10001, 30000) id;",
		    "RELEASE SAVEPOINT s1;",
		], [("SELECT count(*) FROM o_test;", (23000, ))])

	def test_create_table_in_stage0_subxact_then_commit(self):
		"""A table created in a subtransaction in stage 0 keeps its data.

		The System stack must not be rolled back to the savepoint either:
		the abort callback of the CREATE TABLE deletes the table's files of
		the restartpoint, and its rows below replayStartPtr are never
		replayed.
		"""
		self.check_stage0_window_then_commit([
		    "SAVEPOINT s1;",
		    "CREATE TABLE o_b (id int PRIMARY KEY) USING orioledb;",
		    "INSERT INTO o_b SELECT generate_series(1, 20000);",
		    "RELEASE SAVEPOINT s1;",
		], [("SELECT count(*) FROM o_test;", (3000, )),
		    ("SELECT count(*) FROM o_b;", (20000, ))])

	def test_recreate_table_after_rollback_to_savepoint_in_stage0(self):
		"""Like above, with the table re-created after ROLLBACK TO SAVEPOINT."""
		self.check_stage0_window_then_commit([
		    "SAVEPOINT s1;",
		    "CREATE TABLE o_b (id int PRIMARY KEY) USING orioledb;",
		    "INSERT INTO o_b SELECT generate_series(1, 20000);",
		    "ROLLBACK TO SAVEPOINT s1;",
		    "CREATE TABLE o_b (id int PRIMARY KEY) USING orioledb;",
		    "INSERT INTO o_b SELECT generate_series(1, 20000);",
		], [("SELECT count(*) FROM o_test;", (3000, )),
		    ("SELECT count(*) FROM o_b;", (20000, ))])

	def test_restartpoint_waits_for_busy_startup_process(self):
		"""A restartpoint waits for a startup process that is busy replaying.

		After a standby restart, read_xids() gives the open transaction's
		checkpoint undo stacks to the startup process.  A restartpoint taken
		while the startup process is stuck on a record must still list them.
		"""
		with self.node as master:
			master.append_conf("orioledb.enable_stopevents = on\n")
			master.start()
			with self.getReplica() as replica:
				replica.start()
				master.safe_psql("""
					CREATE EXTENSION orioledb;
					CREATE TABLE o_test (id integer PRIMARY KEY, val text)
						USING orioledb;
					CREATE TABLE o_nudge (id int PRIMARY KEY) USING orioledb;""")
				self.catchup_orioledb(replica)

				con1 = master.connect()
				con1.begin()
				con1.execute("INSERT INTO o_test SELECT id, id || 'val'"
				             " FROM generate_series(1, 3000) id;")
				self.catchup_orioledb(replica)
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)
				replica.safe_psql("CHECKPOINT;")

				# The startup process now holds the stacks from the xid file.
				replica.stop(['-m', 'immediate'])
				replica.start()
				self.catchup_orioledb(replica)

				# Hold the startup process on one record across a restartpoint.
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)
				replica.safe_psql("SELECT pg_stopevent_set("
				                  "'replay_on_record', 'true');")
				master.safe_psql("INSERT INTO o_nudge VALUES (1);")
				while replica.execute("""
						SELECT coalesce(array_length(waiter_pids, 1), 0)
						FROM pg_stopevents()
						WHERE stopevent = 'replay_on_record';""")[0][0] == 0:
					time.sleep(0.1)
				t_ckpt = threading.Thread(
				    target=lambda: replica.safe_psql("CHECKPOINT;"))
				t_ckpt.start()
				time.sleep(1)
				replica.safe_psql("SELECT pg_stopevent_reset("
				                  "'replay_on_record');")
				t_ckpt.join()
				self.catchup_orioledb(replica)

				replica.stop(['-m', 'immediate'])
				replica.start()
				self.catchup_orioledb(replica)
				con1.rollback()
				con1.close()
				self.catchup_orioledb(replica)

				# Move the standby's xmin past the aborted transaction.
				for i in range(2):
					master.safe_psql(f"INSERT INTO o_nudge VALUES ({i + 10});")
					master.safe_psql("CHECKPOINT;")
					self.catchup_orioledb(replica)
					replica.safe_psql("CHECKPOINT;")

				self.assertEqual(
				    replica.execute("SELECT count(*) FROM o_test;")[0][0], 0,
				    "rolled-back rows are visible on the standby")

	def crash_restart_to_single_process(self, replica):
		"""Kill a standby backend: recovery restarts in the startup process
		alone."""
		since = os.path.getsize(replica.pg_log_file)
		with replica.connect() as victim:
			os.kill(victim.pid, signal.SIGKILL)
		for _ in range(300):
			with open(replica.pg_log_file) as f:
				f.seek(since)
				if "Unable to make multiprocess recovery" in f.read():
					break
			time.sleep(0.1)
		else:
			self.fail("single-process recovery never appeared in the log")
		for _ in range(300):
			try:
				replica.execute("SELECT 1;")
				break
			except Exception:
				time.sleep(0.1)

	def check_database_copy_during_restartpoint_wait(self, single):
		"""The standby replays a database copy from an OrioleDB template.

		The startup process then waits for a restartpoint
		(o_checkpoint_before_database_copy()), and the restartpoint waits for
		the startup process's in-progress transactions.  The startup process
		hands them over in a file instead, and an open transaction's undo
		stacks must survive in it.
		"""
		with self.node as master:
			master.start()
			with self.getReplica() as replica:
				if single:
					replica.append_conf("restart_after_crash = on\n")
				replica.start()
				master.safe_psql("""
					CREATE EXTENSION orioledb;
					CREATE TABLE o_test (id int PRIMARY KEY, val text)
						USING orioledb;""")
				master.safe_psql("CREATE DATABASE source;")
				master.safe_psql(
				    'source', """
					CREATE EXTENSION orioledb;
					CREATE TABLE test (id int) USING orioledb;
					INSERT INTO test VALUES (1);""")
				self.catchup_orioledb(replica)

				con1 = master.connect()
				con1.begin()
				con1.execute("INSERT INTO o_test SELECT id, id || 'val'"
				             " FROM generate_series(1, 3000) id;")
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)
				replica.safe_psql("CHECKPOINT;")

				# Either way the startup process holds the transaction's
				# stacks from the xid file.
				if single:
					self.crash_restart_to_single_process(replica)
				else:
					replica.stop(['-m', 'immediate'])
					replica.start()
				self.catchup_orioledb(replica)

				master.safe_psql("CREATE DATABASE copied TEMPLATE source;")
				target = master.execute("SELECT pg_current_wal_lsn();")[0][0]
				for _ in range(600):
					if replica.execute("SELECT pg_last_wal_replay_lsn() >= "
					                   f"'{target}'::pg_lsn;")[0][0]:
						break
					time.sleep(0.1)
				else:
					self.fail("the standby didn't replay the database copy")
				self.assertEqual(
				    replica.execute('copied', "SELECT * FROM test;"), [(1, )])

				replica.stop(['-m', 'immediate'])
				replica.start()
				self.catchup_orioledb(replica)
				con1.rollback()
				con1.close()
				self.catchup_orioledb(replica)
				for i in range(2):
					master.safe_psql("CHECKPOINT;")
					self.catchup_orioledb(replica)
					replica.safe_psql("CHECKPOINT;")

				self.assertEqual(
				    replica.execute("SELECT count(*) FROM o_test;")[0][0], 0,
				    "rolled-back rows are visible on the standby")

	def test_database_copy_in_single_process_recovery(self):
		self.check_database_copy_during_restartpoint_wait(single=True)

	def test_database_copy_in_multi_process_recovery(self):
		self.check_database_copy_during_restartpoint_wait(single=False)
