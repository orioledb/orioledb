#!/usr/bin/env python3
# coding: utf-8

import time
import unittest

from testgres.enums import NodeStatus

from .base_test import BaseTest
from .base_test import ThreadQueryExecutor

SLOT = 'regression_slot'
COPY = 'copied_slot'

# A small system undo log, so that a moderate amount of DDL is enough to push
# the retain floor forward.
SMALL_SYSTEM_UNDO_CONF = """
wal_level = logical
max_wal_senders = 4
max_replication_slots = 4
orioledb.main_buffers = 8MB
orioledb.undo_buffers = 128
orioledb.system_undo_circular_buffer_fraction = 0.05
"""


class LogicalUndoRetainTest(BaseTest):
	"""
	Tests for the system undo log retained for logical decoding: the
	SYS_TREES_CATALOG_XID_UNDO_LOCATION mapping that says how far back it has
	to be kept, and the places that have to honour it.
	"""

	def setUp(self):
		super().setUp()
		self.node.append_conf('postgresql.conf', SMALL_SYSTEM_UNDO_CONF)

	def start_node(self):
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', """
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE o_decoded (id int PRIMARY KEY, v text) USING orioledb;
		""")
		return node

	def churn(self, con, tag, count, cols=8):
		"""Write system undo: every CREATE TABLE updates o_tables."""
		body = ", ".join(f"c{j} text" for j in range(cols))
		for i in range(count):
			con.execute(f"CREATE TABLE churn_{tag}_{i} "
			            f"(id int PRIMARY KEY, {body}) USING orioledb;")

	def create_slot(self, node):
		node.safe_psql(
		    'postgres', f"SELECT pg_create_logical_replication_slot("
		    f"'{SLOT}', 'test_decoding');")

	def decoded(self, node, slot=SLOT):
		return [
		    row[0] for row in node.execute(
		        f"SELECT data FROM pg_logical_slot_get_changes("
		        f"'{slot}', NULL, NULL);")
		]

	def system_undo(self, con):
		return con.execute("SELECT lastusedlocation, minprocretainlocation "
		                   "FROM orioledb_get_undo_meta() "
		                   "WHERE undo_type = 'system';")[0]

	def start_slot_creation(self, node):
		thread = ThreadQueryExecutor(
		    node.connect(autocommit=True),
		    f"SELECT pg_create_logical_replication_slot('{SLOT}', "
		    f"'test_decoding');")
		thread.start()
		# restart_lsn is set by CreateInitDecodingContext(), before the
		# startpoint search begins, so once it is visible everything the
		# caller does next lands inside the decoded range.
		node.poll_query_until(
		    f"SELECT EXISTS (SELECT 1 FROM pg_replication_slots "
		    f"WHERE slot_name = '{SLOT}' AND restart_lsn IS NOT NULL);",
		    sleep_time=0.1,
		    max_attempts=600)
		return thread

	def wait_stopped(self, node, timeout=30):
		deadline = time.time() + timeout
		while time.time() < deadline:
			if node.status() != NodeStatus.Running:
				node.is_started = False
				return
			time.sleep(0.1)

	def finish_and_check_slot(self, node, thread, old_con):
		try:
			old_con.commit()
		except Exception:
			# If the decoding backend already crashed, the postmaster took
			# this connection down with it.  The check below reports it.
			pass
		try:
			thread.join()
		except Exception as e:
			# Either the decoding backend crashed (restart_after_crash is off,
			# so the whole node goes down with it) or it raised.  Neither is
			# acceptable: the slot has to be creatable.
			self.wait_stopped(node)
			self.fail(f"CREATE_REPLICATION_SLOT failed while decoding a "
			          f"record whose system undo was released: {e}")

		self.assertEqual(node.status(), NodeStatus.Running)
		self.assertEqual(
		    node.execute(f"SELECT count(*) FROM pg_replication_slots "
		                 f"WHERE slot_name = '{SLOT}';")[0][0], 1,
		    "slot was not created")

		# The transaction we left open was already running when the slot was
		# created, so the snapshot builder skips its changes; what matters is
		# that decoding got through them.  Check the slot decodes for real by
		# running a fresh transaction through it.
		node.safe_psql('postgres',
		               "INSERT INTO o_decoded VALUES (2, 'after-the-slot');")
		self.assertIn(
		    "table public.o_decoded: INSERT: id[integer]:2 v[text]:'after-the-slot'",
		    self.decoded(node))

	def test_no_slot_lets_the_retain_floor_run_away(self):
		node = self.start_node()

		# The transaction whose WAL_REC_RELATION we want decoded.  Read
		# committed, so its snapshot -- and with it its hold on the system
		# undo log -- is gone as soon as the statement ends, while the record
		# it built stays buffered carrying the CSN of this moment.
		old_con = node.connect()
		old_con.execute("INSERT INTO o_decoded VALUES (1, 'old-csn');")

		# No slot exists yet, so nothing else pegs catalog_xmin.  Churn until
		# the floor gets past the first batch -- which is what decoding has to
		# undo -- or until we have clearly given it enough chances to.
		churn_con = node.connect(autocommit=True)
		self.churn(churn_con, 'a', 40)
		target = self.system_undo(churn_con)[0]
		for round in range(6):
			if self.system_undo(churn_con)[1] > target:
				break
			self.churn(churn_con, f'b{round}', 40)

		thread = self.start_slot_creation(node)
		self.finish_and_check_slot(node, thread, old_con)

		old_con.close()
		churn_con.close()

	def test_xid_mapping_answers_nothing_to_retain(self):
		node = self.start_node()

		# 1. Churners take their xids first, so all of them end up below the
		#    xid of the transaction that will be decoded.  One transaction per
		#    connection: a second one would get a fresh, higher xid.
		churners = []
		for _ in range(10):
			con = node.connect()
			con.execute("SELECT pg_current_xact_id();")
			churners.append(con)

		# 2. The transaction whose record we want decoded.  Its CSN is stamped
		#    now, before any of the DDL below runs.
		old_con = node.connect()
		old_con.execute("INSERT INTO o_decoded VALUES (1, 'old-csn');")
		old_xid = int(old_con.execute("SELECT pg_current_xact_id();")[0][0])

		# 3. Now the churners burn the log down.  Each commits before the next
		#    starts, so nobody's transactionUndoRetainLocation pins it.
		probe = node.connect(autocommit=True)
		target = None
		for i, con in enumerate(churners):
			self.churn(con, f'c{i}', 40)
			con.commit()
			last, retain = self.system_undo(probe)
			if target is None:
				target = last
			elif retain > target:
				break

		# Every churner has to be gone before the slot is created: an idle one
		# would still hold an xid below old_xid, which would both drag
		# catalog_xmin down and keep DecodingContextFindStartpoint() waiting.
		for con in churners:
			con.rollback()
			con.close()

		thread = self.start_slot_creation(node)
		self.assertEqual(
		    int(
		        node.execute(f"SELECT catalog_xmin FROM pg_replication_slots "
		                     f"WHERE slot_name = '{SLOT}';")[0][0]), old_xid,
		    "catalog_xmin should be the decoded transaction's xid, above "
		    "every xid that touched a system tree")

		self.finish_and_check_slot(node, thread, old_con)

		old_con.close()
		probe.close()

	def write_records_for_an_idle_slot(self, node):
		self.create_slot(node)
		node.safe_psql('postgres',
		               "INSERT INTO o_decoded VALUES (1, 'before-restart');")
		# o_tables has to move on after that INSERT's CSN, so that reading it
		# back at that CSN means walking the system undo.
		with node.connect(autocommit=True) as con:
			self.churn(con, 'r', 40)

	def check_survived_restart(self, node):
		self.assertEqual(node.status(), NodeStatus.Running,
		                 "node did not come back up")
		self.assertIn(
		    "table public.o_decoded: INSERT: id[integer]:1 v[text]:'before-restart'",
		    self.decoded(node))

	def test_idle_slot_survives_restart(self):
		node = self.start_node()
		self.write_records_for_an_idle_slot(node)

		node.restart()

		self.check_survived_restart(node)

	def test_idle_slot_survives_crash_restart(self):
		node = self.start_node()
		self.write_records_for_an_idle_slot(node)

		node.stop(['-m', 'immediate'])
		node.start()

		self.check_survived_restart(node)

	@unittest.skip("a page undo chain can still lead below the retained "
	               "floor after a crash: see issue #1081")
	def test_idle_slot_survives_crash_restart_after_checkpoint(self):
		node = self.start_node()
		self.write_records_for_an_idle_slot(node)

		# The undo the slot needs is now behind the checkpoint the crash will
		# recover from, so keeping it takes the checkpoint having recorded it.
		node.safe_psql('postgres', "CHECKPOINT;")
		with node.connect(autocommit=True) as con:
			self.churn(con, 'after_chkp', 40)

		node.stop(['-m', 'immediate'])
		node.start()

		self.check_survived_restart(node)

	def slot_retain(self, node):
		return node.execute(
		    "SELECT orioledb_slot_retain_undo_location();")[0][0]

	def test_slot_says_what_it_retains(self):
		"""
		The slot is the one holding the undo now, so its value has to behave:
		nothing without a slot, zero (keep what there is) until a new slot
		has caught up, standing still while a transaction has a record
		stamped but not flushed, and moving on once that transaction is done
		and decoded.
		"""
		node = self.start_node()
		self.assertIsNone(self.slot_retain(node),
		                  "nothing to retain while no slot exists")

		self.create_slot(node)
		self.assertEqual(self.slot_retain(node), 0,
		                 "a new slot keeps what there is")

		# A transaction that has stamped a record with a CSN but has not
		# flushed it: what that record needs is held from here on.
		old_con = node.connect()
		old_con.execute("INSERT INTO o_decoded VALUES (1, 'old-csn');")

		# Let the slot catch up once, so that its value has settled on what
		# the transaction above holds rather than on whatever it was given
		# when it was created.
		with node.connect(autocommit=True) as churn:
			self.churn(churn, 'settle', 20)
		self.decoded(node)

		# The value only settles once restart_lsn has reached the position
		# the slot noted when it caught up, which takes a running xacts
		# record logged after that.  CHECKPOINT logs one.
		for _ in range(5):
			node.safe_psql('postgres', "CHECKPOINT;")
			self.decoded(node)
			if self.slot_retain(node) != 0:
				break
		held = self.slot_retain(node)
		self.assertGreater(held, 0, "the slot never settled")

		# More of the same: with the transaction still open, catching up
		# again must not move the slot any further.
		with node.connect(autocommit=True) as churn:
			self.churn(churn, 'held', 20)
		self.decoded(node)

		self.assertEqual(
		    self.slot_retain(node), held,
		    "the slot moved past a record that is still waiting in its "
		    "transaction's WAL buffer")

		# Once that transaction is done and decoded, and restart_lsn has
		# moved past it, it may move.  CHECKPOINT logs the running xacts that
		# let restart_lsn move.
		old_con.commit()
		old_con.close()
		with node.connect(autocommit=True) as churn:
			self.churn(churn, 'freed', 20)
		for _ in range(5):
			node.safe_psql('postgres', "CHECKPOINT;")
			self.decoded(node)
			if self.slot_retain(node) > held:
				break

		self.assertGreater(self.slot_retain(node), held,
		                   "the slot never moved on after catching up")

	def test_decode_again_from_restart_lsn(self):
		"""
		Decoding restarts at restart_lsn, which stays behind confirmed_flush.
		Records in between belong to transactions already sent, and the slot
		no longer retains the undo needed to read their CSN.
		"""
		node = self.start_node()
		self.create_slot(node)

		node.safe_psql('postgres', "INSERT INTO o_decoded VALUES (1, 'a');")
		self.decoded(node)

		# Change the o_tables row of o_decoded, so that reading it at the
		# INSERT's CSN needs this undo.
		node.safe_psql('postgres', "ALTER TABLE o_decoded ADD COLUMN w int;")
		self.decoded(node)

		# Each call catches up and lets the slot release more undo.  Go on
		# until the floor passes the ALTER's undo.
		with node.connect(autocommit=True) as con:
			target = self.system_undo(con)[0]
			for round in range(6):
				self.churn(con, f'r{round}', 40)
				self.decoded(node)
				if self.system_undo(con)[1] > target:
					break

		node.safe_psql('postgres', "INSERT INTO o_decoded VALUES (2, 'b');")
		self.assertIn(
		    "table public.o_decoded: INSERT: id[integer]:2 v[text]:'b' "
		    "w[integer]:null", self.decoded(node))

	def test_copied_slot_decodes_again(self):
		"""
		A copy starts at the source's restart_lsn, which lags behind the
		present, which a new slot has no way to tell from a fresh one.
		"""
		node = self.start_node()
		self.create_slot(node)

		node.safe_psql('postgres', "INSERT INTO o_decoded VALUES (1, 'a');")
		self.decoded(node)
		node.safe_psql('postgres', "ALTER TABLE o_decoded ADD COLUMN w int;")
		self.decoded(node)

		# The source goes no further, so its restart_lsn stays behind the
		# ALTER, while the present moves on.
		with node.connect(autocommit=True) as con:
			self.churn(con, 'before', 40)

			node.safe_psql(
			    'postgres', f"SELECT pg_copy_logical_replication_slot("
			    f"'{SLOT}', '{COPY}');")
			node.safe_psql('postgres',
			               f"SELECT pg_drop_replication_slot('{SLOT}');")

			# Only the copy holds undo now.
			self.churn(con, 'after', 240)

		node.safe_psql('postgres', "INSERT INTO o_decoded VALUES (2, 'b');")
		self.assertIn(
		    "table public.o_decoded: INSERT: id[integer]:2 v[text]:'b' "
		    "w[integer]:null", self.decoded(node, COPY))

	def test_temporary_slot_drained_during_alter(self):
		"""
		What a polling consumer does: create a temporary slot, drain it with
		a limit a few times, drop it, while another session adds and drops
		columns.  Each drain decodes again from restart_lsn, at the CSN of
		records older than the last ALTER.
		"""
		node = self.start_node()
		dec = node.connect(autocommit=True)
		ddl = node.connect(autocommit=True)

		for round in range(10):
			dec.execute(f"SELECT pg_create_logical_replication_slot("
			            f"'{SLOT}', 'test_decoding', temporary => true);")
			for i in range(2):
				ddl.execute("ALTER TABLE o_decoded ADD COLUMN extra int;")
				ddl.execute(f"INSERT INTO o_decoded VALUES "
				            f"({round * 2 + i}, 'x');")
				ddl.execute("ALTER TABLE o_decoded DROP COLUMN extra;")
				# Concurrent sessions move the floor all the time; do it
				# here, so the drain finds the ALTER's undo released.
				self.system_undo(ddl)
				dec.execute(
				    f"SELECT count(*) FROM pg_logical_slot_get_changes("
				    f"'{SLOT}', NULL, 1000);")
			dec.execute(f"SELECT pg_drop_replication_slot('{SLOT}');")

		self.assertEqual(node.status(), NodeStatus.Running)

		dec.close()
		ddl.close()

	def floor_moves_on(self, node, consume):
		"""
		Churn system undo and let the slot move with consume() until the
		retain floor passes where the log was at the start.
		"""
		with node.connect(autocommit=True) as con:
			target = self.system_undo(con)[0]
			for round in range(6):
				self.churn(con, f'm{round}', 40)
				# Logs the running xacts that let restart_lsn move.
				node.safe_psql('postgres', "CHECKPOINT;")
				consume()
				consume()
				if self.system_undo(con)[1] > target:
					return True
		return False

	def settle_slot(self, node):
		self.create_slot(node)
		for _ in range(5):
			node.safe_psql('postgres', "CHECKPOINT;")
			self.decoded(node)
			if self.slot_retain(node) != 0:
				break
		self.assertGreater(self.slot_retain(node), 0, "the slot never settled")

	def test_decoded_slot_releases_undo(self):
		"""
		The control for the tests below: a slot that is decoded lets the
		floor move on.
		"""
		node = self.start_node()
		self.settle_slot(node)
		self.assertTrue(self.floor_moves_on(node, lambda: self.decoded(node)),
		                "a decoded slot never let the floor move on")

	@unittest.skip("pg_replication_slot_advance() does not ask "
	               "slot_ext_retain_hook for a new location")
	def test_advanced_slot_releases_undo(self):
		"""
		pg_replication_slot_advance() moves restart_lsn just like decoding
		does, so the slot no longer needs what is behind it.
		"""
		node = self.start_node()
		self.settle_slot(node)

		def advance():
			node.safe_psql(
			    'postgres', f"SELECT pg_replication_slot_advance("
			    f"'{SLOT}', pg_current_wal_lsn());")

		def restart_lsn():
			return node.execute(
			    f"SELECT restart_lsn - '0/0'::pg_lsn FROM pg_replication_slots "
			    f"WHERE slot_name = '{SLOT}';")[0][0]

		before = restart_lsn()
		moved = self.floor_moves_on(node, advance)
		self.assertGreater(restart_lsn(), before, "restart_lsn never moved")
		self.assertTrue(moved, "an advanced slot never let the floor move on")

	@unittest.skip("ReplicationSlotsComputeMinExtRetainLocation() counts "
	               "invalidated slots")
	def test_invalidated_slot_releases_undo(self):
		"""
		A slot invalidated for the WAL it lost can never decode again, so it
		must not hold system undo for the whole server.
		"""
		self.node.append_conf(
		    'postgresql.conf', "wal_keep_size = 0\n"
		    "max_slot_wal_keep_size = 1MB\n")
		node = self.start_node()
		self.settle_slot(node)

		for i in range(4):
			node.safe_psql(
			    'postgres', f"INSERT INTO o_decoded VALUES ({i}, 'x'); "
			    "SELECT pg_switch_wal();")
		node.safe_psql('postgres', "CHECKPOINT;")
		self.assertEqual(
		    node.execute(f"SELECT wal_status FROM pg_replication_slots "
		                 f"WHERE slot_name = '{SLOT}';")[0][0], 'lost',
		    "the slot was not invalidated")

		self.assertTrue(self.floor_moves_on(node, lambda: None),
		                "an invalidated slot holds the floor forever")

	@unittest.skip("ReplicationSlotsComputeMinExtRetainLocation() counts "
	               "invalidated slots")
	def test_invalidated_slot_releases_undo_after_restart(self):
		"""
		The same once the invalidated slot is restored at startup: it gets
		no retain location, and its zero must not pin the floor either.
		"""
		self.node.append_conf(
		    'postgresql.conf', "wal_keep_size = 0\n"
		    "max_slot_wal_keep_size = 1MB\n")
		node = self.start_node()
		self.settle_slot(node)

		for i in range(4):
			node.safe_psql(
			    'postgres', f"INSERT INTO o_decoded VALUES ({i}, 'x'); "
			    "SELECT pg_switch_wal();")
		node.safe_psql('postgres', "CHECKPOINT;")
		node.restart()
		self.assertEqual(
		    node.execute(f"SELECT wal_status FROM pg_replication_slots "
		                 f"WHERE slot_name = '{SLOT}';")[0][0], 'lost',
		    "the slot was not invalidated")

		self.assertTrue(self.floor_moves_on(node, lambda: None),
		                "an invalidated slot holds the floor forever")

	def test_standby_decodes_with_its_own_slot(self):
		"""
		Logical decoding on a standby reads the undo the standby built while
		replaying, so the retain has to work there too -- the slot is local,
		and the records it reads are replayed ones.
		"""
		node = self.start_node()
		self.node.append_conf('postgresql.conf', "hot_standby_feedback = on\n")
		node.restart()

		with self.getReplica().start() as replica:
			self.catchup_orioledb(replica)
			replica.safe_psql(
			    'postgres', "SELECT pg_create_logical_replication_slot("
			    f"'{SLOT}', 'test_decoding');")

			node.safe_psql('postgres',
			               "INSERT INTO o_decoded VALUES (1, 'on-standby');")
			with node.connect(autocommit=True) as churn:
				self.churn(churn, 'standby', 40)
			self.catchup_orioledb(replica)

			self.assertIn(
			    "table public.o_decoded: INSERT: id[integer]:1 v[text]:'on-standby'",
			    self.decoded(replica))

	@unittest.skipIf(BaseTest.get_pg_version() < 17,
	                 "slot synchronisation needs PostgreSQL 17")
	def test_failover_slot_survives_promotion(self):
		"""
		A slot synchronised from the primary has decoded nothing on the
		standby, so nothing there can be held to a position the standby has
		reached.  After a promotion it starts decoding from where the primary
		left it, and the undo for that has to still be around.
		"""
		node = self.start_node()
		self.node.append_conf(
		    'postgresql.conf', "hot_standby_feedback = on\n"
		    "synchronized_standby_slots = ''\n")
		node.restart()
		# Take the backup before the failover slot so its catalog xmin cannot
		# precede the standby's initial catalog horizon.
		replica = self.getReplica()
		node.safe_psql(
		    'postgres',
		    "SELECT pg_create_physical_replication_slot('standby_slot');")
		node.safe_psql(
		    'postgres', "SELECT pg_create_logical_replication_slot("
		    f"'{SLOT}', 'test_decoding', false, false, true);")

		with replica.start():
			# Slot synchronisation insists on a dbname it can connect to,
			# and the conninfo testgres writes has none.
			replica.append_conf(
			    'postgresql.conf',
			    f"primary_conninfo = 'port={node.port} user={node.os_ops.username} "
			    f"hostaddr=127.0.0.1 dbname=postgres'\n"
			    "primary_slot_name = 'standby_slot'\n"
			    "sync_replication_slots = on\n"
			    "hot_standby_feedback = on\n")
			replica.restart()

			# The standby's snapbuilder needs a XLOG_RUNNING_XACTS
			# record between the slot's restart_lsn and confirmed_flush
			# to reach consistency; without one the slot stays temporary.
			node.safe_psql('postgres', 'CHECKPOINT')

			# A slot is synchronised as temporary until it has a confirmed
			# position to be synchronised to, so give it one.
			self.decoded(node)
			# Ensure the standby has replayed up to the primary's
			# current WAL position so the slotsync worker can persist
			# the slot without waiting for catchup across multiple
			# sync cycles with exponential backoff.
			self.catchup_orioledb(replica)
			# Wake the slotsync worker from its exponential backoff
			# sleep so it retries immediately with WAL already caught up.
			replica.safe_psql('postgres', 'SELECT pg_reload_conf()')
			replica.poll_query_until(
			    f"SELECT EXISTS (SELECT 1 FROM pg_replication_slots "
			    f"WHERE slot_name = '{SLOT}' AND synced AND NOT temporary);",
			    sleep_time=0.5,
			    max_attempts=240)

			# The transaction whose record the slot will decode after the
			# promotion, with catalog changes after it to undo.
			node.safe_psql(
			    'postgres',
			    "INSERT INTO o_decoded VALUES (1, 'before-failover');")
			with node.connect(autocommit=True) as churn:
				self.churn(churn, 'failover', 40)
			self.catchup_orioledb(replica)

			replica.promote()
			replica.poll_query_until("SELECT NOT pg_is_in_recovery();",
			                         sleep_time=0.5,
			                         max_attempts=120)

			self.assertIn(
			    "table public.o_decoded: INSERT: id[integer]:1 v[text]:'before-failover'",
			    self.decoded(replica))
