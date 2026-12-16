#!/usr/bin/env python3
# coding: utf-8

import glob
import os
import re
import struct
import threading
import time

from .base_test import BaseTest
from .base_test import wait_checkpointer_stopevent

# uint32 count, then that many XidFileRec: OXid, XidRecKind (+pad),
# UndoStackLocations (4 x UndoLocation), UndoLocation.
XID_REC_SIZE = 8 + 8 + 4 * 8 + 8
XID_HEADER_SIZE = 4


def dbg_save_dir():
	# CI uploads test/tmp_check_t/*/logs/*log when a job fails.
	return os.environ.get(
	    'DBG_SAVE',
	    os.path.join(os.path.dirname(os.path.abspath(__file__)), '..',
	                 'tmp_check_t'))


class RestartpointXidsTest(BaseTest):

	def xid_count_known(self, node, fname, count):
		"""13 records, or the known cut: the restartpoint stopped waiting
		before the startup process finished its (up to 4) records."""
		if count == 13:
			return True
		if count < 9:
			return False
		chkp = os.path.basename(fname)[:-4]
		main = req = None
		with open(os.path.join(node.base_dir, 'logs', 'postgresql.log'),
		          errors='replace') as f:
			for line in f:
				m = re.search(r'DBG wait chkp=%s end: completed=\d+ '
				              r'req=(\d+) main=(\d+)' % chkp, line)
				if m:
					req, main = int(m.group(1)), int(m.group(2))
		return main is not None and main < req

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

	def dump_xid_recs(self, node):
		files = glob.glob(os.path.join(node.data_dir, 'orioledb_data',
		                               '*.xid'))
		newest = max(files, key=lambda f: int(os.path.basename(f)[:-4]))
		blob = open(newest, 'rb').read()
		count = struct.unpack('<I', blob[:4])[0]
		for i in range(count):
			off = 4 + i * XID_REC_SIZE
			oxid, kind, _pad, loc, br, sub, onc, ret = struct.unpack(
			    '<QIIQQQQQ', blob[off:off + XID_REC_SIZE])
			print(
			    "# DBG rec %d oxid=%d kind=%d loc=%x branch=%x subxact=%x oncommit=%x retain=%x"
			    % (i, oxid, kind, loc, br, sub, onc, ret))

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
				if not self.xid_count_known(replica, rname, rcount):
					import shutil
					dst = os.path.join(dbg_save_dir(),
					                   'dbg-inprogress-%d' % os.getpid())
					shutil.copytree(os.path.join(replica.base_dir, 'logs'),
					                dst + '-standby/logs')
					shutil.copytree(os.path.join(master.base_dir, 'logs'),
					                dst + '-primary/logs')
					print("# DBG MISMATCH count=%d saved to %s" %
					      (rcount, dst))
					self.fail("DBG: standby xid file has %d records, not 13" %
					          rcount)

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
		[sysTreesStartPtr, replayStartPtr), where the data-log undo is
		deferred.  Each stack has to be rolled back and then aborted on its
		own.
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
				self.dump_xid_recs(replica)
				if not self.xid_count_known(replica, fname, count):
					import shutil
					dst = os.path.join(dbg_save_dir(),
					                   'dbg-mismatch-%d' % os.getpid())
					shutil.copytree(os.path.join(replica.base_dir, 'logs'),
					                dst + '-standby/logs')
					shutil.copytree(os.path.join(master.base_dir, 'logs'),
					                dst + '-primary/logs')
					print("# DBG MISMATCH count=%d saved to %s" % (count, dst))
					self.fail("DBG: standby xid file has %d records" % count)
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

				left = replica.execute(
				    "SELECT count(*), count(*) FILTER (WHERE id <= 3000),"
				    " count(*) FILTER (WHERE val = 'sp') FROM o_test;")[0]
				print("# DBG leftover total=%d first3000=%d sp=%d" % left)
				if left[0] != 0:
					import shutil
					dst = os.path.join(
					    dbg_save_dir(),
					    'dbg-leftover-%d-%d' % (os.getpid(), int(time.time())))
					shutil.copytree(os.path.join(replica.base_dir, 'logs'),
					                dst + '-standby/logs')
					shutil.copytree(os.path.join(master.base_dir, 'logs'),
					                dst + '-primary/logs')
					print("# DBG leftover logs saved to %s" % dst)
				self.assertEqual(
				    master.execute("SELECT count(*) FROM o_test;")[0][0], 0)
				self.assertEqual(
				    replica.execute("SELECT count(*) FROM o_test;")[0][0], 0,
				    "rows of the rolled-back transaction reappeared on the"
				    " standby after its crash restart")
