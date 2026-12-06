#!/usr/bin/env python3
# coding: utf-8

# Tests for orioledb.safe_recovery: per-OXID buffering recovery that
# defers applying Oriole WAL records until COMMIT is observed.
#
# Reproducers:
#   - single backend: WAL flush from a backend that never commits.
#   - concurrent backends: two backends interleave containers in WAL,
#     one commits and one is killed before commit.
#
# After crash_with_os_buffer_loss(), we restart with orioledb.safe_recovery=on
# and check that committed data is present, uncommitted data is absent,
# and per-record LOG output appears for the rejected OXID(s).

import os
import resource
import time

from testgres import NodeStatus

from .base_test import BaseTest


def _read_log(node):
	with open(node.pg_log_file) as f:
		return f.read()


class SafeRecoveryTest(BaseTest):

	def _create_table(self, name='o_test'):
		self.node.safe_psql(
		    'postgres', f"""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE {name} (
				id int NOT NULL PRIMARY KEY,
				val text
			) USING orioledb;
			""")

	# A single uncommitted INSERT that overflows the 8 KB local WAL
	# buffer guarantees at least one ORIOLEDB_XLOG_CONTAINER is in WAL
	# without a COMMIT.  We then SIGKILL the postmaster.  Recovery with
	# orioledb.safe_recovery=on must reject the OXID and log it.
	def test_single_backend(self):
		node = self.node
		node.append_conf(
		    'postgresql.conf', "orioledb.safe_recovery = on\n"
		    "log_min_messages = LOG\n")
		node.start()

		self._create_table()
		node.safe_psql(
		    'postgres', "INSERT INTO o_test "
		    "SELECT g, 'committed_' || g FROM generate_series(1, 50) g;")
		# Force an Oriole checkpoint so pre-crash data is durable on
		# disk and recovery only has to replay the uncommitted xact.
		node.safe_psql('postgres', "CHECKPOINT;")

		self.assertEqual(
		    node.execute(
		        "SELECT count(*) FROM o_test WHERE val LIKE 'committed_%%';")
		    [0][0], 50)

		con = node.connect()
		con.begin()
		# Each row payload of ~200 bytes; >=500 rows comfortably exceed
		# LOCAL_WAL_BUFFER_SIZE (8 KB), forcing flush_local_wal_if_needed
		# to push an ORIOLEDB_XLOG_CONTAINER to xlog mid-statement.
		con.execute(
		    "INSERT INTO o_test "
		    "SELECT g, repeat('x', 200) FROM generate_series(100000, 100500) g;"
		)
		# Force the Postgres WAL stream up to the in-flight backend's
		# container to be flushed to durable storage by committing a
		# subsequent record from a second connection.  Without this,
		# OS-buffer loss may erase the in-flight container too.
		# safe_psql commits on close; node.connect() does not.
		node.safe_psql('postgres',
		               "INSERT INTO o_test VALUES (999999, 'flusher');")

		# Do NOT commit con; leave it open so postmaster sees an
		# in-progress backend at crash time.
		self.crash_with_os_buffer_loss()

		node.start()

		# Pre-crash committed rows survive.
		self.assertEqual(
		    node.execute(
		        "SELECT count(*) FROM o_test WHERE val LIKE 'committed_%%';")
		    [0][0], 50)

		# Flusher's committed row survived.
		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_test WHERE id = 999999;")[0]
		    [0], 1)

		# Aborted xact's rows must not be applied.
		self.assertEqual(
		    node.execute(
		        "SELECT count(*) FROM o_test WHERE id BETWEEN 100000 AND 100500;"
		    )[0][0], 0)

		# Tree structure is consistent (no orphaned tuples / index/PK skew).
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_test'::regclass);")[0]
		    [0])

		log = _read_log(node)
		self.assertIn("orioledb recovery started in safe recovery mode", log)
		self.assertIn("safe recovery: rejecting transaction oxid=", log)
		self.assertIn("safe recovery: rejecting oxid=", log)
		node.stop()

	# Two connections write into separate tables.  Their containers
	# interleave in WAL.  Conn A commits, Conn B is left in-flight when
	# the postmaster is killed.  Recovery with orioledb.safe_recovery=on must
	# apply A's rows and reject B's.
	def test_concurrent_backends(self):
		node = self.node
		node.append_conf(
		    'postgresql.conf', "orioledb.safe_recovery = on\n"
		    "log_min_messages = LOG\n")
		node.start()

		self._create_table('o_test_a')
		self._create_table('o_test_b')
		node.safe_psql('postgres', "CHECKPOINT;")

		con_a = node.connect()
		con_b = node.connect()

		# Interleave inserts so both backends have flushed containers
		# in WAL before either decides commit/abort.  Each batch is
		# sized to overflow LOCAL_WAL_BUFFER_SIZE.
		con_a.begin()
		con_b.begin()
		con_a.execute(
		    "INSERT INTO o_test_a "
		    "SELECT g, repeat('a', 200) FROM generate_series(1, 100) g;")
		con_b.execute(
		    "INSERT INTO o_test_b "
		    "SELECT g, repeat('b', 200) FROM generate_series(1, 100) g;")
		con_a.execute(
		    "INSERT INTO o_test_a "
		    "SELECT g, repeat('a', 200) FROM generate_series(101, 200) g;")
		con_b.execute(
		    "INSERT INTO o_test_b "
		    "SELECT g, repeat('b', 200) FROM generate_series(101, 200) g;")

		# Conn A commits — its container plus the COMMIT record reach
		# WAL.  Conn B stays open with flushed containers and no
		# COMMIT.
		con_a.commit()

		self.crash_with_os_buffer_loss()
		node.start()

		# Conn A's xact is applied.
		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_test_a;")[0][0], 200)

		# Conn B's xact is rejected.
		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_test_b;")[0][0], 0)

		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_test_a'::regclass);")[0]
		    [0])
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_test_b'::regclass);")[0]
		    [0])

		log = _read_log(node)
		# Exactly one OXID must be rejected.
		self.assertEqual(
		    log.count("safe recovery: rejecting transaction oxid="), 1)
		node.stop()

	# Reproduce the crash loop the safe recovery feature targets:
	#
	#   1. A backend writes Oriole container(s) into durable WAL then
	#      the postmaster is SIGKILLed with the OXID uncommitted (same
	#      crash signature as a real backend death mid-DML).
	#   2. Default (legacy) recovery replays those containers; the
	#      debug_modify_panic_reloid gate -- which fires only while
	#      is_recovery_in_progress() -- PANICs.  Recovery cannot
	#      complete; with restart_after_crash=off the postmaster
	#      shuts down.
	#   3. With orioledb.safe_recovery=on the buffered OXID is rejected
	#      (no COMMIT seen), o_btree_normal_modify is never re-invoked
	#      for it, the gate stays silent, and single-process recovery
	#      completes.
	def test_crash_loop_safe_recovery_breaks_it(self):
		node = self.node
		node.append_conf(
		    'postgresql.conf', "log_min_messages = LOG\n"
		    "restart_after_crash = off\n")
		node.start()

		self._create_table('o_bomb')
		# Separate orioledb table that the gate ignores; used as a
		# 'flusher' to make XLog durable past the doomed containers.
		self._create_table('o_flusher')
		# Push the redo LSN forward so recovery only replays the
		# post-CHECKPOINT WAL (the doomed inserts).
		node.safe_psql('postgres', "CHECKPOINT;")

		# The orioledb modify path keys on the primary index's
		# pg_class oid (desc->oids.reloid in BTreeDescr), not the
		# table's relid.  Fetch it from pg_index.
		bomb_reloid = node.execute(
		    "SELECT indexrelid FROM pg_index "
		    "WHERE indrelid = 'o_bomb'::regclass AND indisprimary;")[0][0]

		# Arm the recovery-only PANIC gate.  Persists across restarts.
		# ALTER SYSTEM cannot run inside a transaction block; safe_psql
		# wraps multi-statements, so issue the two calls separately.
		node.safe_psql(
		    'postgres',
		    f"ALTER SYSTEM SET orioledb.debug_modify_panic_reloid = "
		    f"{bomb_reloid};")
		node.safe_psql('postgres', "SELECT pg_reload_conf();")

		# Doomed transaction: many short inserts so the 8 KB
		# LOCAL_WAL_BUFFER overflows several times, pushing
		# containers into XLog.  The gate is recovery-only so these
		# run normally in the backend.
		bomb_con = node.connect()
		bomb_con.begin()
		bomb_con.execute("INSERT INTO o_bomb "
		                 "SELECT g, 'doomed' FROM generate_series(1, 500) g;")

		# Make XLog durable up to (at least) the doomed transaction's
		# already-flushed containers by committing an unrelated write
		# on a different table (otherwise the flusher itself would
		# trip the gate during recovery).
		node.safe_psql('postgres',
		               "INSERT INTO o_flusher VALUES (1, 'flush');")

		# Now SIGKILL the postmaster with the bomb transaction still
		# open -- the crash signature the feature targets.
		self.crash_with_os_buffer_loss()

		# Attempt legacy recovery (orioledb.safe_recovery still off).  The
		# is_recovery_in_progress() gate fires on the first replay of
		# an o_bomb modify, PANICs.  With restart_after_crash=off the
		# postmaster shuts down.  In multi-process recovery the PANIC
		# fires in a worker, so the postmaster may briefly appear
		# running before it reacts to the worker's death.
		# Suppress core dumps for the intentional PANIC so CI's
		# core-file scanner does not flag the expected crash.
		saved_core = resource.getrlimit(resource.RLIMIT_CORE)
		resource.setrlimit(resource.RLIMIT_CORE, (0, saved_core[1]))
		legacy_start_failed = False
		try:
			node.start()
		except Exception:
			legacy_start_failed = True
		else:
			# Wait for the recovery worker PANIC to propagate.
			for _ in range(60):
				if node.status() != NodeStatus.Running:
					legacy_start_failed = True
					node.is_started = False
					break
				time.sleep(1)
			else:
				legacy_start_failed = False
		finally:
			resource.setrlimit(resource.RLIMIT_CORE, saved_core)
		self.assertTrue(legacy_start_failed,
		                "legacy recovery should have PANICked on bomb reloid")
		log = _read_log(node)
		self.assertIn("recovery PANIC on modify of reloid", log)

		# Now switch on orioledb.safe_recovery and try again.
		node.append_conf('postgresql.conf', "orioledb.safe_recovery = on\n")
		node.start()

		# The doomed inserts must not appear.
		self.assertEqual(node.execute("SELECT count(*) FROM o_bomb;")[0][0], 0)

		# Flusher's committed row survived.
		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_flusher;")[0][0], 1)

		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_bomb'::regclass);")[0]
		    [0])

		log = _read_log(node)
		self.assertIn("orioledb recovery started in safe recovery mode", log)
		self.assertIn("safe recovery: rejecting transaction oxid=", log)
		# After the safe-recovery start, the panic message must NOT
		# appear -- the rejected OXID's records were never re-applied
		# so o_btree_normal_modify's gate was never tripped.
		safe_section = log.rsplit(
		    "orioledb recovery started in safe recovery mode", 1)[1]
		self.assertNotIn("recovery PANIC on modify of reloid", safe_section)

		# Disarm the bomb so tearDown stays clean.
		node.safe_psql(
		    'postgres',
		    "ALTER SYSTEM SET orioledb.debug_modify_panic_reloid = 0;")
		node.safe_psql('postgres', "SELECT pg_reload_conf();")
		node.stop()

	# Exercise the spill-to-disk path: set safe_recovery_buf_size to the
	# minimum (1 MB) and generate enough WAL from two OXIDs to exceed
	# the in-memory cap.  One OXID commits, the other is left in-flight.
	# Recovery must apply the committed OXID (read back from spill) and
	# reject the uncommitted one.
	def test_spill_to_disk(self):
		node = self.node
		node.append_conf(
		    'postgresql.conf', "orioledb.safe_recovery = on\n"
		    "orioledb.safe_recovery_buf_size = 1024\n"
		    "log_min_messages = DEBUG1\n")
		node.start()

		self._create_table('o_spill_a')
		self._create_table('o_spill_b')
		node.safe_psql('postgres', "CHECKPOINT;")

		con_a = node.connect()
		con_b = node.connect()

		con_a.begin()
		con_b.begin()

		# Each OXID writes ~1.5 MB of container data (7500 rows *
		# ~200 bytes = ~1.5 MB), well above the 1 MB in-memory cap.
		# Interleave the inserts so both OXIDs have live buffers at
		# the same time, forcing at least one to spill.
		for start in range(0, 7500, 500):
			end = start + 500
			con_a.execute(f"INSERT INTO o_spill_a "
			              f"SELECT g, repeat('a', 200) "
			              f"FROM generate_series({start + 1}, {end}) g;")
			con_b.execute(f"INSERT INTO o_spill_b "
			              f"SELECT g, repeat('b', 200) "
			              f"FROM generate_series({start + 1}, {end}) g;")

		con_a.commit()

		# Flush WAL past the uncommitted containers.
		node.safe_psql('postgres',
		               "INSERT INTO o_spill_a VALUES (99999, 'flusher');")

		self.crash_with_os_buffer_loss()
		node.start()

		# Committed OXID applied from spill.
		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_spill_a;")[0][0], 7501)

		# Uncommitted OXID rejected.
		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_spill_b;")[0][0], 0)

		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_spill_a'::regclass);")
		    [0][0])
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_spill_b'::regclass);")
		    [0][0])

		log = _read_log(node)
		self.assertIn("safe recovery: spilled oxid=", log)
		self.assertIn("safe recovery: rejecting transaction oxid=", log)
		node.stop()

	def _start_safe_replica(self):
		replica = self.getReplica()
		replica.append_conf('postgresql.conf', "orioledb.safe_recovery = on\n")
		replica.start()
		return replica

	def _restart_replica_after_crash(self, replica):
		replica.stop(['-m', 'immediate'])
		replica.start()
		self.catchup_orioledb(replica)

	# The replica takes a restartpoint while a transaction it only buffered
	# is still open, then the transaction commits and the replica crashes.
	# Recovery from that restartpoint must still see the containers written
	# before it, so the restartpoint may not start OrioleDB replay past them.
	def test_restartpoint_keeps_buffered_transaction(self):
		node = self.node
		node.start()
		self._create_table()
		replica = self._start_safe_replica()

		# The restartpoint's redo point comes before the transaction.
		node.safe_psql('postgres', "CHECKPOINT;")

		con = node.connect()
		con.begin()
		con.execute(
		    "INSERT INTO o_test "
		    "SELECT g, repeat('x', 200) FROM generate_series(1, 500) g;")
		node.safe_psql('postgres', "SELECT pg_switch_wal();")
		self.catchup_orioledb(replica)

		replica.safe_psql('postgres', "CHECKPOINT;")
		self.assertIn("restartpoint complete", _read_log(replica))

		con.execute(
		    "INSERT INTO o_test "
		    "SELECT g, repeat('x', 200) FROM generate_series(501, 1000) g;")
		con.commit()
		con.close()
		self.catchup_orioledb(replica)
		self.assertEqual(
		    replica.execute("SELECT count(*) FROM o_test;")[0][0], 1000)

		self._restart_replica_after_crash(replica)
		self.assertEqual(
		    replica.execute("SELECT count(*) FROM o_test;")[0][0], 1000)
		replica.stop()
		node.stop()

	# Here the transaction starts before the checkpoint the restartpoint
	# would use, so the restartpoint cannot keep the buffered containers and
	# must not happen until the transaction is finished.
	def test_restartpoint_postponed_by_older_transaction(self):
		node = self.node
		node.start()
		self._create_table()
		replica = self._start_safe_replica()

		con = node.connect()
		con.begin()
		con.execute(
		    "INSERT INTO o_test "
		    "SELECT g, repeat('x', 200) FROM generate_series(1, 500) g;")
		node.safe_psql('postgres', "CHECKPOINT;")
		self.catchup_orioledb(replica)

		with self.assertRaises(Exception) as e:
			replica.safe_psql('postgres', "CHECKPOINT;")
		self.assertIn("checkpoint request failed", str(e.exception))
		self.assertIn("restartpoint postponed", _read_log(replica))

		# The shutdown restartpoint gives up too, and the replica starts from
		# the previous restartpoint.
		replica.stop()
		self.assertIn("FATAL:  OrioleDB restartpoint postponed",
		              _read_log(replica))
		replica.start()

		con.execute(
		    "INSERT INTO o_test "
		    "SELECT g, repeat('x', 200) FROM generate_series(501, 1000) g;")
		con.commit()
		con.close()
		self.catchup_orioledb(replica)

		self._restart_replica_after_crash(replica)
		self.assertEqual(
		    replica.execute("SELECT count(*) FROM o_test;")[0][0], 1000)

		# Once the transaction is finished, restartpoints work again.
		node.safe_psql('postgres', "CHECKPOINT;")
		self.catchup_orioledb(replica)
		replica.safe_psql('postgres', "CHECKPOINT;")
		self._restart_replica_after_crash(replica)
		self.assertEqual(
		    replica.execute("SELECT count(*) FROM o_test;")[0][0], 1000)
		replica.stop()
		node.stop()

	# A rejected transaction's oxid must still count as used: the next oxid
	# after recovery is past it.
	def test_rejected_oxid_not_reused(self):
		node = self.node
		node.append_conf('postgresql.conf', "orioledb.safe_recovery = on\n")
		node.start()
		self._create_table()
		node.safe_psql('postgres', "CREATE TABLE h_flusher (id int);")
		node.safe_psql('postgres', "CHECKPOINT;")

		con = node.connect()
		con.begin()
		con.execute(
		    "INSERT INTO o_test "
		    "SELECT g, repeat('x', 200) FROM generate_series(1, 500) g;")
		rejected_oxid = con.execute(
		    "SELECT orioledb_get_current_oxid();")[0][0]
		# A heap commit flushes WAL without taking an oxid of its own, so
		# the rejected oxid stays the newest one in WAL.
		node.safe_psql('postgres', "INSERT INTO h_flusher VALUES (1);")

		self.crash_with_os_buffer_loss()
		node.start()

		self.assertEqual(node.execute("SELECT count(*) FROM o_test;")[0][0], 0)
		con = node.connect()
		con.begin()
		con.execute("INSERT INTO o_test VALUES (1, 'after');")
		next_oxid = con.execute("SELECT orioledb_get_current_oxid();")[0][0]
		con.commit()
		con.close()
		self.assertGreater(next_oxid, rejected_oxid)
		node.stop()

	# A transaction the checkpoint caught in progress has its earlier changes
	# in the trees already, so safe recovery replays it as it comes: when it
	# commits all its rows are there, when it never does they are rolled back.
	def test_checkpoint_xid(self):
		node = self.node
		node.append_conf('postgresql.conf', "orioledb.safe_recovery = on\n")
		node.start()
		self._create_table('o_test_a')
		self._create_table('o_test_b')

		con_a = node.connect()
		con_b = node.connect()
		con_a.begin()
		con_b.begin()
		con_a.execute(
		    "INSERT INTO o_test_a "
		    "SELECT g, repeat('a', 200) FROM generate_series(1, 300) g;")
		con_b.execute(
		    "INSERT INTO o_test_b "
		    "SELECT g, repeat('b', 200) FROM generate_series(1, 300) g;")
		node.safe_psql('postgres', "CHECKPOINT;")
		con_a.execute(
		    "INSERT INTO o_test_a "
		    "SELECT g, repeat('a', 200) FROM generate_series(301, 600) g;")
		con_b.execute(
		    "INSERT INTO o_test_b "
		    "SELECT g, repeat('b', 200) FROM generate_series(301, 600) g;")
		con_a.commit()

		self.crash_with_os_buffer_loss()
		node.start()

		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_test_a;")[0][0], 600)
		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_test_b;")[0][0], 0)
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_test_a'::regclass);")[0]
		    [0])
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_test_b'::regclass);")[0]
		    [0])
		node.stop()

	# A transaction that also writes a heap table commits with
	# WAL_REC_JOINT_COMMIT, and the heap commit record settles it.
	def test_joint_commit(self):
		node = self.node
		node.append_conf('postgresql.conf', "orioledb.safe_recovery = on\n")
		node.start()
		self._create_table('o_test_a')
		self._create_table('o_test_b')
		node.safe_psql(
		    'postgres', "CREATE TABLE h_test_a (id int) USING heap;\n"
		    "CREATE TABLE h_test_b (id int) USING heap;")
		node.safe_psql('postgres', "CHECKPOINT;")

		con_a = node.connect()
		con_b = node.connect()
		con_a.begin()
		con_b.begin()
		for con, t in ((con_a, 'a'), (con_b, 'b')):
			con.execute(f"INSERT INTO h_test_{t} VALUES (1);")
			con.execute(
			    f"INSERT INTO o_test_{t} "
			    f"SELECT g, repeat('{t}', 200) FROM generate_series(1, 500) g;"
			)
		con_a.commit()
		node.safe_psql('postgres', "INSERT INTO h_test_a VALUES (2);")

		self.crash_with_os_buffer_loss()
		node.start()

		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_test_a;")[0][0], 500)
		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_test_b;")[0][0], 0)
		self.assertEqual(
		    node.execute("SELECT count(*) FROM h_test_a;")[0][0], 2)
		self.assertEqual(
		    node.execute("SELECT count(*) FROM h_test_b;")[0][0], 0)
		node.stop()

	# Sanity: with orioledb.safe_recovery=on but no crash, normal traffic
	# continues to work (every COMMIT flushes its buffer, nothing
	# accumulates).
	def test_clean_shutdown(self):
		node = self.node
		node.append_conf('postgresql.conf', "orioledb.safe_recovery = on\n")
		node.start()

		self._create_table()
		node.safe_psql(
		    'postgres', "INSERT INTO o_test "
		    "SELECT g, 'v' || g FROM generate_series(1, 1000) g;")
		node.safe_psql('postgres', "CHECKPOINT;")
		node.safe_psql(
		    'postgres',
		    "UPDATE o_test SET val = val || '_u' WHERE id % 7 = 0;")
		node.stop()

		node.start()
		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_test;")[0][0], 1000)
		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_test WHERE val LIKE '%%_u';")
		    [0][0], 142)  # ids 7,14,...,994 = 142 rows
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_test'::regclass);")[0]
		    [0])
		node.stop()
