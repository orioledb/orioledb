#!/usr/bin/env python3
# coding: utf-8

import json
import os
import subprocess
import shutil
import testgres
import unittest

from enum import Enum
from tempfile import mkdtemp
from testgres.utils import get_bin_path
from testgres.exceptions import StartNodeException, QueryException

from .base_test import BaseTest, ThreadQueryExecutor, wait_stopevent

# Rows enough to overflow the backend-local WAL buffer, so the open
# transaction's records reach WAL before the crash.
CRASH_XACT_ROWS = 1000

# Backends to commit from after the crash.  A logical xid depends on the
# backend's proc number, so one of them reuses the crashed transaction's
# logical xid.
CRASH_REUSE_BACKENDS = 4


class XactShape(Enum):
	"""Where the open transaction runs its DML."""
	TOPLEVEL = 1
	SUBXACT = 2
	# Heap DML first: the heap xid becomes the top-level transaction in the
	# reorder buffer, the orioledb logical xid its subtransaction.
	HEAP_FIRST = 3
	# Orioledb DML first: the logical xid is decoded as a top-level
	# transaction of its own.
	ORIOLE_FIRST = 4


def clear_table(
    node, table
):  # BUG on orioledb sys relations visibility: new relfilenode during truncate
	node.safe_psql('postgres', f'TRUNCATE TABLE {table};')
	node.execute(
	    "SELECT * FROM pg_logical_slot_get_changes('regression_slot', NULL, NULL);"
	)


def create_slot(node):
	node.safe_psql(
	    'postgres',
	    "SELECT * FROM pg_create_logical_replication_slot('regression_slot', 'test_decoding', false, true);\n"
	)


def node_prepare_orel(node, table):
	node.start()  # start PostgreSQL
	node.safe_psql(
	    'postgres',
	    "CREATE EXTENSION IF NOT EXISTS orioledb;\n"
	    f'CREATE TABLE {table}(id serial primary key, data text) USING orioledb;\n'  # oriole relation
	)

	node.safe_psql(
	    'postgres',
	    "SELECT * FROM pg_create_logical_replication_slot('regression_slot', 'test_decoding', false, true);\n"
	)


def wait_ready(subscriber):
	# Wait on subscriber until it becomes ready
	# (See manual for pg_subscription_rel)
	with subscriber.connect() as con:
		con.execute(f"""
			DO $$
			BEGIN
			WHILE EXISTS (
				SELECT 1 FROM pg_subscription_rel WHERE srsubstate <> 'r'
			)
			LOOP
				PERFORM pg_sleep(0.1);
			END LOOP;
			END $$;
		""")


class LogicalTest(BaseTest):

	o_relname = "o_data"
	h_relname = "h_data"

	def setUp(self):
		super().setUp()
		self.node.append_conf('postgresql.conf', "wal_level = logical\n")

	def test_template1_logical_replication(self):
		"""Copy and stream template1 tables with implicit and explicit keys."""
		publisher = self.node
		publisher.start()
		subscriber = self.getSubscriber()
		subscriber.start()
		for node in (publisher, subscriber):
			self.assertEqual(
			    node.execute(
			        "SELECT oid FROM pg_database WHERE datname = 'template1'"),
			    [(1, )])
			node.safe_psql(
			    'template1', """
				CREATE EXTENSION orioledb;
				CREATE TABLE template_rows(id int, val text) USING orioledb;
				ALTER TABLE template_rows REPLICA IDENTITY FULL;
				CREATE INDEX template_rows_idx ON template_rows(val);
				CREATE TABLE template_keyed(id int PRIMARY KEY, val text) USING orioledb;
			""")
		for table in ('template_rows', 'template_keyed'):
			publisher.safe_psql(
			    'template1', f"""
				INSERT INTO {table} SELECT g, 'row' || g FROM generate_series(1, 3) g;
			""")
		pub = publisher.publish('template_pub',
		                        tables=['template_rows', 'template_keyed'],
		                        dbname='template1')
		sub = subscriber.subscribe(pub, 'template_sub', dbname='template1')
		sub.catchup()

		def check_rows(expected):
			for node in (publisher, subscriber):
				for table in ('template_rows', 'template_keyed'):
					self.assertEqual(
					    node.execute('template1',
					                 f"SELECT * FROM {table} ORDER BY id"),
					    expected)
					self.assertEqual(
					    node.execute(
					        'template1',
					        f"SELECT orioledb_tbl_check('{table}'::regclass)"),
					    [(True, )])
				self.assertEqual(
				    node.execute(
				        'template1', "SELECT count(*), count(DISTINCT ctid) "
				        "FROM template_rows"),
				    [(len(expected), len(expected))])

		check_rows([(1, 'row1'), (2, 'row2'), (3, 'row3')])
		for table in ('template_rows', 'template_keyed'):
			publisher.safe_psql(
			    'template1', f"""
				INSERT INTO {table} VALUES (4, 'row4');
				UPDATE {table} SET val = 'updated' WHERE id = 2;
				DELETE FROM {table} WHERE id = 1;
			""")
		sub.catchup()
		expected = [(2, 'updated'), (3, 'row3'), (4, 'row4')]
		check_rows(expected)

		# Resume decoding and apply after both sides have restored their trees.
		publisher.restart()
		subscriber.restart()
		for table in ('template_rows', 'template_keyed'):
			publisher.safe_psql('template1',
			                    f"INSERT INTO {table} VALUES (5, 'row5')")
		sub.catchup()
		check_rows(expected + [(5, 'row5')])
		subscriber.safe_psql('template1', "DROP SUBSCRIPTION template_sub")

	def squashLogicalChanges(self, rows):
		result = ''
		for row in rows:
			line = row[2]
			if line.startswith('BEGIN') or line.startswith('COMMIT'):
				line = line[0:line.index(' ')]
			result = result + line + "\n"
		return result

	def retrieve_logical_changes(self):
		return self.squashLogicalChanges(
		    self.node.execute(
		        "SELECT * FROM pg_logical_slot_get_changes('regression_slot', NULL, NULL);"
		    ))

	def peek_inserts(self, con, only_local):
		"""Peek the slot, return the decoded INSERT lines."""
		rows = con.execute(f"""
			select data
				from pg_logical_slot_peek_changes(
					'regression_slot', null, null,
					'include-xids', '0',
					'skip-empty-xacts', '1',
					'only-local', '{int(only_local)}')
				where data like '%%INSERT%%';
		""")
		return [r[0] for r in rows]

	# Loosely based on contrib/test_decoding/sql/replorigin.sql
	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_origin_filtering(self):
		"""
		Changes made by a session with replication origin are skipped
		by the 'only-local' filter and kept without it.
		"""
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE o_test(data text) USING orioledb;
		""")
		create_slot(node)
		node.safe_psql("SELECT pg_replication_origin_create('o_origin');")

		with node.connect() as con:
			con.execute("INSERT INTO o_test VALUES ('local');")
			con.commit()

			# Replaying session: its changes carry the origin
			con.execute(
			    "SELECT pg_replication_origin_session_setup('o_origin');")
			con.begin()
			con.execute("""
				SELECT pg_replication_origin_xact_setup(
					'0/aabbccdd', '2013-01-01 00:00');
			""")
			con.execute("INSERT INTO o_test VALUES ('replayed');")
			con.commit()
			con.execute("SELECT pg_replication_origin_session_reset();")

			self.assertEqual(len(self.peek_inserts(con, only_local=False)), 2)

			local_changes = self.peek_inserts(con, only_local=True)
			self.assertEqual(len(local_changes), 1)
			self.assertIn("local", local_changes[0])
			self.assertNotIn("replayed", local_changes[0])

			# The replayed xact advanced the origin to its remote LSN
			progress = con.execute(
			    "SELECT pg_replication_origin_progress('o_origin', true);"
			)[0][0]
			self.assertEqual(str(progress).upper(), '0/AABBCCDD')

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_simple(self):
		node = self.node
		node.start()  # start PostgreSQL
		node.safe_psql(
		    'postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		    "CREATE TABLE data(id serial primary key, data text) USING orioledb;\n"
		)

		node.safe_psql(
		    'postgres',
		    "SELECT * FROM pg_create_logical_replication_slot('regression_slot', 'test_decoding', false, true);\n"
		)

		node.safe_psql(
		    'postgres', "BEGIN;\n"
		    "INSERT INTO data(data) VALUES('1');\n"
		    "INSERT INTO data(data) VALUES('2');\n"
		    "COMMIT;\n")
		result = self.squashLogicalChanges(
		    node.execute(
		        "SELECT * FROM pg_logical_slot_get_changes('regression_slot', NULL, NULL);"
		    ))
		self.assertEqual(
		    result, "BEGIN\n"
		    "table public.data: INSERT: id[integer]:1 data[text]:'1'\n"
		    "table public.data: INSERT: id[integer]:2 data[text]:'2'\n"
		    "COMMIT\n")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_savepoint_before_first_change(self):
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		    "CREATE TABLE data(id serial primary key, data text) USING orioledb;\n"
		)

		node.safe_psql(
		    'postgres',
		    "SELECT * FROM pg_create_logical_replication_slot('regression_slot', 'test_decoding', false, true);\n"
		)

		# The savepoint is created before the transaction's first OrioleDB
		# modification: the whole transaction must still be decoded.
		node.safe_psql(
		    'postgres', "BEGIN;\n"
		    "SAVEPOINT s1;\n"
		    "INSERT INTO data(data) VALUES('1');\n"
		    "RELEASE SAVEPOINT s1;\n"
		    "INSERT INTO data(data) VALUES('2');\n"
		    "COMMIT;\n")
		self.assertEqual(
		    self.retrieve_logical_changes(), "BEGIN\n"
		    "table public.data: INSERT: id[integer]:1 data[text]:'1'\n"
		    "table public.data: INSERT: id[integer]:2 data[text]:'2'\n"
		    "COMMIT\n")

		# Same, without an explicit RELEASE before COMMIT.
		node.safe_psql(
		    'postgres', "BEGIN;\n"
		    "SAVEPOINT s1;\n"
		    "INSERT INTO data(data) VALUES('3');\n"
		    "COMMIT;\n")
		self.assertEqual(
		    self.retrieve_logical_changes(), "BEGIN\n"
		    "table public.data: INSERT: id[integer]:3 data[text]:'3'\n"
		    "COMMIT\n")

		# Rollback to a savepoint created before the first change: only the
		# changes made after the rollback must be decoded.
		node.safe_psql(
		    'postgres', "BEGIN;\n"
		    "SAVEPOINT s1;\n"
		    "INSERT INTO data(data) VALUES('4');\n"
		    "ROLLBACK TO SAVEPOINT s1;\n"
		    "INSERT INTO data(data) VALUES('5');\n"
		    "COMMIT;\n")
		self.assertEqual(
		    self.retrieve_logical_changes(), "BEGIN\n"
		    "table public.data: INSERT: id[integer]:5 data[text]:'5'\n"
		    "COMMIT\n")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_savepoint_rollback_running_xacts(self):
		"""Regression test for RBTXN_DISTR_SKIP_CLEANUP on parent transactions.

		Uses two nested SAVEPOINTs with ROLLBACKs to force the SAVEPOINT WAL
		container to flush separately from the COMMIT container.  A
		RUNNING_XACTS record injected between them triggers
		ReorderBufferAbortOld; without RBTXN_DISTR_SKIP_CLEANUP on the parent,
		the parent and all its children are cleaned up, losing committed
		INSERT changes."""
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		    "CREATE TABLE data(id int primary key, data text) USING orioledb;\n"
		)
		node.safe_psql(
		    'postgres',
		    "SELECT * FROM pg_create_logical_replication_slot('regression_slot', 'test_decoding', false, true);\n"
		)

		with node.connect() as con:
			con.begin()
			con.execute("SAVEPOINT s1;")
			con.execute("INSERT INTO data VALUES(1, 'rolled_back');")
			con.execute("ROLLBACK TO SAVEPOINT s1;")

			con.execute("INSERT INTO data VALUES(2, 'kept');")

			# ROLLBACK TO s2 flushes the local WAL buffer, separating
			# the SAVEPOINT container from the COMMIT container.
			con.execute("SAVEPOINT s2;")
			con.execute("INSERT INTO data VALUES(3, 'also_rolled_back');")
			con.execute("ROLLBACK TO SAVEPOINT s2;")

			# Inject RUNNING_XACTS between the flushed SAVEPOINT
			# container and the COMMIT container.
			node.safe_psql('postgres', "SELECT pg_log_standby_snapshot();")

			con.execute("INSERT INTO data VALUES(4, 'final');")
			con.commit()

		self.assertEqual(
		    self.retrieve_logical_changes(), "BEGIN\n"
		    "table public.data: INSERT: id[integer]:2 data[text]:'kept'\n"
		    "table public.data: INSERT: id[integer]:4 data[text]:'final'\n"
		    "COMMIT\n")

	def crash_open_xact(self, shape, checkpoint=False):
		"""Crash with an open transaction, then commit from new backends.

		With checkpoint=True, a checkpoint taken after the open transaction's
		last change leaves recovery without a single record of it in the WAL
		it replays, so it knows the transaction from the checkpoint alone.

		After the crash, recovery writes a ROLLBACK for the open
		transaction.  If neither that ROLLBACK nor ReorderBufferAbortOld()
		drops every reorder buffer transaction the open one left behind:
		  - a transaction after restart may get the same logical xid, and
		    the rolled-back changes are decoded as part of its commit;
		  - the leftover transaction holds the slot's restart_lsn before
		    the crash point."""
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		    "CREATE TABLE data(id int primary key, data text) USING orioledb;\n"
		    "CREATE TABLE h(id int primary key);\n")
		node.safe_psql(
		    'postgres',
		    "SELECT * FROM pg_create_logical_replication_slot('regression_slot', 'test_decoding');\n"
		)

		con = node.connect()
		con.begin()
		self.run_open_xact(con, shape)
		if checkpoint:
			node.safe_psql('postgres', "CHECKPOINT;")

		# Flush WAL, so the open transaction's records survive the crash.
		node.execute("SELECT pg_switch_wal();")
		node.stop(['-m', 'immediate'])
		node.start()

		after_crash = node.execute("SELECT pg_current_wal_insert_lsn();")[0][0]

		# Let ReorderBufferAbortOld() run before the commits below.
		node.execute("SELECT pg_log_standby_snapshot();")

		cons = [node.connect() for _ in range(CRASH_REUSE_BACKENDS)]
		expected = ""
		for i, c in enumerate(cons):
			c.execute(f"INSERT INTO data VALUES ({-1 - i}, 'after_crash');")
			c.commit()
			expected += ("BEGIN\n"
			             f"table public.data: INSERT: id[integer]:{-1 - i} "
			             "data[text]:'after_crash'\n"
			             "COMMIT\n")
		for c in cons:
			c.close()

		self.assertEqual(self.retrieve_logical_changes(), expected)

		# Decode past a fresh RUNNING_XACTS, so the slot can move
		# restart_lsn past the crash point.
		node.safe_psql(
		    'postgres', "SELECT pg_log_standby_snapshot();\n"
		    "CHECKPOINT;\n"
		    "SELECT pg_log_standby_snapshot();\n")
		self.assertEqual(self.retrieve_logical_changes(), "")

		advanced = node.execute(
		    "SELECT restart_lsn > '%s'::pg_lsn FROM pg_replication_slots "
		    "WHERE slot_name = 'regression_slot';" % after_crash)[0][0]
		self.assertTrue(advanced, "restart_lsn stuck before the crash point")

	def run_open_xact(self, con, shape):
		"""Run the open transaction's DML for the given shape."""
		lost = ("INSERT INTO data SELECT i, 'lost' "
		        "FROM generate_series(%d, %d) i;")

		if shape == XactShape.TOPLEVEL:
			con.execute(lost % (1, CRASH_XACT_ROWS))
			return

		if shape == XactShape.SUBXACT:
			# Leave the top-level transaction without DML of its own.  The
			# INSERT below runs in a subtransaction, linked to the
			# top-level one by a SAVEPOINT record.
			con.execute("SAVEPOINT s1;")
			con.execute("INSERT INTO data VALUES (0, 'rolled_back');")
			con.execute("ROLLBACK TO SAVEPOINT s1;")
			con.execute(lost % (1, CRASH_XACT_ROWS))
			return

		if shape == XactShape.HEAP_FIRST:
			con.execute("INSERT INTO h VALUES (1);")
			con.execute(lost % (1, CRASH_XACT_ROWS))
			return

		# ORIOLE_FIRST: more orioledb DML after the heap xid is assigned.
		con.execute(lost % (1, CRASH_XACT_ROWS))
		con.execute("INSERT INTO h VALUES (1);")
		con.execute(lost % (CRASH_XACT_ROWS + 1, 2 * CRASH_XACT_ROWS))

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_crash_open_xact_subxact(self):
		self.crash_open_xact(XactShape.SUBXACT)

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_crash_open_xact_toplevel(self):
		self.crash_open_xact(XactShape.TOPLEVEL)

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_crash_open_xact_heap_first(self):
		self.crash_open_xact(XactShape.HEAP_FIRST)

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_crash_open_xact_oriole_first(self):
		self.crash_open_xact(XactShape.ORIOLE_FIRST)

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_crash_open_xact_subxact_checkpoint(self):
		self.crash_open_xact(XactShape.SUBXACT, checkpoint=True)

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_crash_open_xact_toplevel_checkpoint(self):
		self.crash_open_xact(XactShape.TOPLEVEL, checkpoint=True)

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_crash_open_xact_heap_first_checkpoint(self):
		self.crash_open_xact(XactShape.HEAP_FIRST, checkpoint=True)

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_crash_open_xact_oriole_first_checkpoint(self):
		self.crash_open_xact(XactShape.ORIOLE_FIRST, checkpoint=True)

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_savepoint_release_after_first_change(self):
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		    "CREATE TABLE data(id int primary key) USING orioledb;\n"
		    "CREATE TABLE log(id int primary key) USING orioledb;\n"
		    "CREATE FUNCTION trg() RETURNS trigger LANGUAGE plpgsql AS $$\n"
		    "BEGIN\n"
		    "  BEGIN\n"
		    "    INSERT INTO log VALUES (NEW.id);\n"
		    "  EXCEPTION WHEN others THEN NULL;\n"
		    "  END;\n"
		    "  RETURN NULL;\n"
		    "END $$;\n")

		node.safe_psql(
		    'postgres',
		    "SELECT * FROM pg_create_logical_replication_slot('regression_slot', 'test_decoding', false, true);\n"
		)

		# A savepoint released after the transaction's first OrioleDB
		# modification: the commit record must belong to the top
		# transaction, not to the released subtransaction.
		node.safe_psql(
		    'postgres', "BEGIN;\n"
		    "INSERT INTO data VALUES (1);\n"
		    "SAVEPOINT s1;\n"
		    "INSERT INTO data VALUES (2);\n"
		    "RELEASE SAVEPOINT s1;\n"
		    "COMMIT;\n")
		self.assertEqual(
		    self.retrieve_logical_changes(), "BEGIN\n"
		    "table public.data: INSERT: id[integer]:1\n"
		    "table public.data: INSERT: id[integer]:2\n"
		    "COMMIT\n")

		# Nested savepoints, released one by one, with changes in between.
		node.safe_psql(
		    'postgres', "BEGIN;\n"
		    "INSERT INTO data VALUES (3);\n"
		    "SAVEPOINT s1;\n"
		    "INSERT INTO data VALUES (4);\n"
		    "SAVEPOINT s2;\n"
		    "INSERT INTO data VALUES (5);\n"
		    "RELEASE SAVEPOINT s2;\n"
		    "INSERT INTO data VALUES (6);\n"
		    "RELEASE SAVEPOINT s1;\n"
		    "INSERT INTO data VALUES (7);\n"
		    "COMMIT;\n")
		self.assertEqual(
		    self.retrieve_logical_changes(), "BEGIN\n"
		    "table public.data: INSERT: id[integer]:3\n"
		    "table public.data: INSERT: id[integer]:4\n"
		    "table public.data: INSERT: id[integer]:5\n"
		    "table public.data: INSERT: id[integer]:6\n"
		    "table public.data: INSERT: id[integer]:7\n"
		    "COMMIT\n")

		# The same through a PL/pgSQL EXCEPTION block in a trigger, in an
		# implicit transaction (issue #1251).
		node.safe_psql(
		    'postgres',
		    "CREATE TRIGGER t AFTER INSERT ON data FOR EACH ROW EXECUTE FUNCTION trg();\n"
		)
		self.assertEqual(self.retrieve_logical_changes(), "BEGIN\nCOMMIT\n")
		node.safe_psql('postgres', "INSERT INTO data VALUES (8);\n")
		node.safe_psql('postgres', "INSERT INTO data VALUES (9);\n")
		self.assertEqual(
		    self.retrieve_logical_changes(), "BEGIN\n"
		    "table public.data: INSERT: id[integer]:8\n"
		    "table public.log: INSERT: id[integer]:8\n"
		    "COMMIT\n"
		    "BEGIN\n"
		    "table public.data: INSERT: id[integer]:9\n"
		    "table public.log: INSERT: id[integer]:9\n"
		    "COMMIT\n")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_savepoint_xid_reuse_after_release(self):
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		    "CREATE TABLE data(id int primary key) USING orioledb;\n"
		    "CREATE TABLE h_data(id int primary key) USING heap;\n")

		node.safe_psql(
		    'postgres',
		    "SELECT * FROM pg_create_logical_replication_slot('regression_slot', 'test_decoding', false, true);\n"
		)

		# s2 starts after s1 is released.  If s2 gets s1's logical xid,
		# ROLLBACK TO s2 also drops the row of s1.  The s2 that ROLLBACK TO
		# starts again may reuse the xid of the rolled back one.
		node.safe_psql(
		    'postgres', "BEGIN;\n"
		    "INSERT INTO data VALUES (1);\n"
		    "SAVEPOINT s1;\n"
		    "INSERT INTO data VALUES (2);\n"
		    "RELEASE SAVEPOINT s1;\n"
		    "SAVEPOINT s2;\n"
		    "INSERT INTO data VALUES (3);\n"
		    "ROLLBACK TO s2;\n"
		    "INSERT INTO data VALUES (10);\n"
		    "COMMIT;\n")
		self.assertEqual(
		    self.retrieve_logical_changes(), "BEGIN\n"
		    "table public.data: INSERT: id[integer]:1\n"
		    "table public.data: INSERT: id[integer]:2\n"
		    "table public.data: INSERT: id[integer]:10\n"
		    "COMMIT\n")

		# The same with PL/pgSQL EXCEPTION blocks: the first one succeeds,
		# the second one fails.
		node.safe_psql(
		    'postgres', "BEGIN;\n"
		    "INSERT INTO data VALUES (4);\n"
		    "DO $$ BEGIN\n"
		    "  INSERT INTO data VALUES (5);\n"
		    "EXCEPTION WHEN others THEN NULL; END $$;\n"
		    "DO $$ BEGIN\n"
		    "  INSERT INTO data VALUES (6);\n"
		    "  RAISE EXCEPTION 'rollback';\n"
		    "EXCEPTION WHEN others THEN NULL; END $$;\n"
		    "COMMIT;\n")
		self.assertEqual(
		    self.retrieve_logical_changes(), "BEGIN\n"
		    "table public.data: INSERT: id[integer]:4\n"
		    "table public.data: INSERT: id[integer]:5\n"
		    "COMMIT\n")

		# The same with a heap xid: s1 ends with a joint commit.
		node.safe_psql(
		    'postgres', "BEGIN;\n"
		    "INSERT INTO h_data VALUES (1);\n"
		    "INSERT INTO data VALUES (7);\n"
		    "SAVEPOINT s1;\n"
		    "INSERT INTO data VALUES (8);\n"
		    "RELEASE SAVEPOINT s1;\n"
		    "SAVEPOINT s2;\n"
		    "INSERT INTO data VALUES (9);\n"
		    "ROLLBACK TO s2;\n"
		    "COMMIT;\n")
		self.assertEqual(
		    self.retrieve_logical_changes(), "BEGIN\n"
		    "table public.h_data: INSERT: id[integer]:1\n"
		    "table public.data: INSERT: id[integer]:7\n"
		    "table public.data: INSERT: id[integer]:8\n"
		    "COMMIT\n")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_savepoint_rollback_released_child(self):
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		    "CREATE TABLE data(id int primary key) USING orioledb;\n"
		    "CREATE TABLE h_data(id int primary key) USING heap;\n")

		node.safe_psql(
		    'postgres',
		    "SELECT * FROM pg_create_logical_replication_slot('regression_slot', 'test_decoding', false, true);\n"
		)

		# ROLLBACK TO s1 drops s2 released inside it.  s3 after the
		# rollback may reuse the xid of s2.
		node.safe_psql(
		    'postgres', "BEGIN;\n"
		    "INSERT INTO data VALUES (1);\n"
		    "SAVEPOINT s1;\n"
		    "INSERT INTO data VALUES (2);\n"
		    "SAVEPOINT s2;\n"
		    "INSERT INTO data VALUES (3);\n"
		    "RELEASE SAVEPOINT s2;\n"
		    "ROLLBACK TO s1;\n"
		    "INSERT INTO data VALUES (4);\n"
		    "SAVEPOINT s3;\n"
		    "INSERT INTO data VALUES (5);\n"
		    "RELEASE SAVEPOINT s3;\n"
		    "COMMIT;\n")
		self.assertEqual(
		    self.retrieve_logical_changes(), "BEGIN\n"
		    "table public.data: INSERT: id[integer]:1\n"
		    "table public.data: INSERT: id[integer]:4\n"
		    "table public.data: INSERT: id[integer]:5\n"
		    "COMMIT\n")

		# s2 still open at ROLLBACK TO s1
		node.safe_psql(
		    'postgres', "BEGIN;\n"
		    "INSERT INTO data VALUES (11);\n"
		    "SAVEPOINT s1;\n"
		    "INSERT INTO data VALUES (12);\n"
		    "SAVEPOINT s2;\n"
		    "INSERT INTO data VALUES (13);\n"
		    "ROLLBACK TO s1;\n"
		    "COMMIT;\n")
		self.assertEqual(
		    self.retrieve_logical_changes(), "BEGIN\n"
		    "table public.data: INSERT: id[integer]:11\n"
		    "COMMIT\n")

		# Two released levels: s3 inside s2 inside s1
		node.safe_psql(
		    'postgres', "BEGIN;\n"
		    "INSERT INTO data VALUES (21);\n"
		    "SAVEPOINT s1;\n"
		    "INSERT INTO data VALUES (22);\n"
		    "SAVEPOINT s2;\n"
		    "INSERT INTO data VALUES (23);\n"
		    "SAVEPOINT s3;\n"
		    "INSERT INTO data VALUES (24);\n"
		    "RELEASE SAVEPOINT s3;\n"
		    "RELEASE SAVEPOINT s2;\n"
		    "ROLLBACK TO s1;\n"
		    "COMMIT;\n")
		self.assertEqual(
		    self.retrieve_logical_changes(), "BEGIN\n"
		    "table public.data: INSERT: id[integer]:21\n"
		    "COMMIT\n")

		# s0 released before s1 starts survives ROLLBACK TO s1
		node.safe_psql(
		    'postgres', "BEGIN;\n"
		    "INSERT INTO data VALUES (31);\n"
		    "SAVEPOINT s0;\n"
		    "INSERT INTO data VALUES (32);\n"
		    "RELEASE SAVEPOINT s0;\n"
		    "SAVEPOINT s1;\n"
		    "INSERT INTO data VALUES (33);\n"
		    "SAVEPOINT s2;\n"
		    "INSERT INTO data VALUES (34);\n"
		    "RELEASE SAVEPOINT s2;\n"
		    "ROLLBACK TO s1;\n"
		    "COMMIT;\n")
		self.assertEqual(
		    self.retrieve_logical_changes(), "BEGIN\n"
		    "table public.data: INSERT: id[integer]:31\n"
		    "table public.data: INSERT: id[integer]:32\n"
		    "COMMIT\n")

		# ROLLBACK TO s1 twice: the second one drops s2 released into the
		# restarted s1
		node.safe_psql(
		    'postgres', "BEGIN;\n"
		    "INSERT INTO data VALUES (51);\n"
		    "SAVEPOINT s1;\n"
		    "INSERT INTO data VALUES (52);\n"
		    "SAVEPOINT s2;\n"
		    "INSERT INTO data VALUES (53);\n"
		    "RELEASE SAVEPOINT s2;\n"
		    "ROLLBACK TO s1;\n"
		    "INSERT INTO data VALUES (54);\n"
		    "SAVEPOINT s2;\n"
		    "INSERT INTO data VALUES (55);\n"
		    "RELEASE SAVEPOINT s2;\n"
		    "ROLLBACK TO s1;\n"
		    "INSERT INTO data VALUES (56);\n"
		    "COMMIT;\n")
		self.assertEqual(
		    self.retrieve_logical_changes(), "BEGIN\n"
		    "table public.data: INSERT: id[integer]:51\n"
		    "table public.data: INSERT: id[integer]:56\n"
		    "COMMIT\n")

		# The same with a heap xid as the parent of the savepoints
		node.safe_psql(
		    'postgres', "BEGIN;\n"
		    "INSERT INTO h_data VALUES (1);\n"
		    "INSERT INTO data VALUES (41);\n"
		    "SAVEPOINT s1;\n"
		    "INSERT INTO data VALUES (42);\n"
		    "SAVEPOINT s2;\n"
		    "INSERT INTO data VALUES (43);\n"
		    "RELEASE SAVEPOINT s2;\n"
		    "ROLLBACK TO s1;\n"
		    "COMMIT;\n")
		self.assertEqual(
		    self.retrieve_logical_changes(), "BEGIN\n"
		    "table public.h_data: INSERT: id[integer]:1\n"
		    "table public.data: INSERT: id[integer]:41\n"
		    "COMMIT\n")

	def test_simple_replident(self):
		node = self.node
		node.start()  # start PostgreSQL
		node.safe_psql(
		    'postgres', """CREATE EXTENSION IF NOT EXISTS orioledb;
		                CREATE TABLE data (
			                        i   int,
			                        data1 text,
			                        data2 text,
			                        data3 text
			                        ) USING orioledb;
		          ALTER TABLE data REPLICA IDENTITY FULL;""")

		node.safe_psql(
		    'postgres',
		    "SELECT * FROM pg_create_logical_replication_slot('regression_slot', 'test_decoding', false, true);\n"
		)

		node.safe_psql(
		    'postgres',
		    "BEGIN;\n"
		    "INSERT INTO data VALUES(1, 'foofoo','barbar', 'aaaaaa');\n"
		    "INSERT INTO data VALUES(2, 'mmm','nnn', 'ooo');\n"
		    #		    "UPDATE data SET data2 = 'ssssss' where data2 = 'barbar';\n"
		    "COMMIT;\n")
		node.safe_psql(
		    'postgres', "BEGIN;\n"
		    "UPDATE data SET data2 = 'ssssss' where data2 = 'barbar';\n"
		    "UPDATE data SET data2 = 'ppp' where data2 = 'nnn';\n"
		    "COMMIT;\n")
		result = self.squashLogicalChanges(
		    node.execute(
		        "SELECT * FROM pg_logical_slot_get_changes('regression_slot', NULL, NULL);"
		    ))
		self.assertEqual(
		    result, "BEGIN\n"
		    "table public.data: INSERT: i[integer]:1 data1[text]:'foofoo' data2[text]:'barbar' data3[text]:'aaaaaa'\n"
		    "table public.data: INSERT: i[integer]:2 data1[text]:'mmm' data2[text]:'nnn' data3[text]:'ooo'\n"
		    "COMMIT\n"
		    "BEGIN\n"
		    "table public.data: UPDATE: old-key: i[integer]:1 data1[text]:'foofoo' data2[text]:'barbar' data3[text]:'aaaaaa' new-tuple: i[integer]:1 data1[text]:'foofoo' data2[text]:'ssssss' data3[text]:'aaaaaa'\n"
		    "table public.data: UPDATE: old-key: i[integer]:2 data1[text]:'mmm' data2[text]:'nnn' data3[text]:'ooo' new-tuple: i[integer]:2 data1[text]:'mmm' data2[text]:'ppp' data3[text]:'ooo'\n"
		    "COMMIT\n")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_switch_logical_xid_BUG_COMMIT(self):
		# System catalogs Oriole changes visibility during logical decoding
		node = self.node
		node.start()  # start PostgreSQL
		node.safe_psql(
		    'postgres',
		    "CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		    "CREATE TABLE o_data(id serial primary key, data text) USING orioledb;\n"  # oriole relation
		)

		node.safe_psql(
		    'postgres',
		    "SELECT * FROM pg_create_logical_replication_slot('regression_slot', 'test_decoding', false, true);\n"
		)

		node.safe_psql(
		    'postgres', '''
				BEGIN;
				INSERT INTO o_data(data) VALUES('20');
				INSERT INTO o_data(data) VALUES('40');
				DROP TABLE IF EXISTS o_data;
				COMMIT;
			''')

		result = self.squashLogicalChanges(
		    node.execute(
		        "SELECT * FROM pg_logical_slot_get_changes('regression_slot', NULL, NULL);"
		    ))
		#print(result)

	def test_logical_subscription_savepoint_reuse(self):
		with self.node as publisher:
			publisher.start()

			subscriber = self.getSubscriber()
			with subscriber.start() as subscriber:
				setup_sql = """
					CREATE EXTENSION IF NOT EXISTS orioledb;
					CREATE TABLE o_data(id int primary key) USING orioledb;
				"""
				publisher.safe_psql(setup_sql)
				subscriber.safe_psql(setup_sql)

				pub = publisher.publish('test_pub', tables=['o_data'])
				sub = subscriber.subscribe(pub, 'test_sub')
				wait_ready(subscriber)

				# s2 must not drop the rows of the released s1.
				publisher.safe_psql("""
					BEGIN;
					INSERT INTO o_data VALUES (1);
					SAVEPOINT s1;
					INSERT INTO o_data VALUES (2);
					RELEASE SAVEPOINT s1;
					SAVEPOINT s2;
					INSERT INTO o_data VALUES (3);
					ROLLBACK TO s2;
					COMMIT;
				""")

				sub.catchup()

				self.assertListEqual(
				    subscriber.execute('SELECT * FROM o_data ORDER BY id'),
				    [(1, ), (2, )])

	def test_logical_subscription_rollback_released(self):
		with self.node as publisher:
			publisher.start()

			subscriber = self.getSubscriber()
			with subscriber.start() as subscriber:
				setup_sql = """
					CREATE EXTENSION IF NOT EXISTS orioledb;
					CREATE TABLE o_data(id int primary key) USING orioledb;
				"""
				publisher.safe_psql(setup_sql)
				subscriber.safe_psql(setup_sql)

				pub = publisher.publish('test_pub', tables=['o_data'])
				sub = subscriber.subscribe(pub, 'test_sub')
				wait_ready(subscriber)

				# ROLLBACK TO s1 must drop the rows of s2 released inside it.
				publisher.safe_psql("""
					BEGIN;
					INSERT INTO o_data VALUES (1);
					SAVEPOINT s1;
					INSERT INTO o_data VALUES (2);
					SAVEPOINT s2;
					INSERT INTO o_data VALUES (3);
					RELEASE SAVEPOINT s2;
					ROLLBACK TO s1;
					INSERT INTO o_data VALUES (4);
					COMMIT;
				""")

				sub.catchup()

				self.assertListEqual(
				    subscriber.execute('SELECT * FROM o_data ORDER BY id'),
				    publisher.execute('SELECT * FROM o_data ORDER BY id'))
				self.assertListEqual(
				    subscriber.execute('SELECT * FROM o_data ORDER BY id'),
				    [(1, ), (4, )])

	def test_logical_subscription_drop_table(self):
		with self.node as publisher:
			publisher.start()

			subscriber = self.getSubscriber()
			with subscriber.start() as subscriber:
				setup_sql = """
					CREATE EXTENSION IF NOT EXISTS orioledb;
					CREATE TABLE h_data(id serial primary key, data text) USING heap;
					CREATE TABLE o_data(id serial primary key, data text) USING orioledb;
				"""
				publisher.safe_psql(setup_sql)
				subscriber.safe_psql(setup_sql)

				pub = publisher.publish('test_pub',
				                        tables=['o_data', 'h_data'])
				sub = subscriber.subscribe(pub, 'test_sub')
				wait_ready(subscriber)

				publisher.safe_psql("""
					BEGIN;
					INSERT INTO h_data(data) VALUES('20');
					INSERT INTO h_data(data) VALUES('40');
					INSERT INTO o_data(data) VALUES('20');
					INSERT INTO o_data(data) VALUES('40');
					DROP TABLE IF EXISTS o_data;
					DROP TABLE IF EXISTS h_data;
					COMMIT;
				""")

				sub.catchup()

				# DDL is not logically replicated both in heap and OrioleDB
				self.assertListEqual(
				    subscriber.execute('SELECT * FROM h_data'), [(1, '20'),
				                                                 (2, '40')])
				self.assertListEqual(
				    subscriber.execute('SELECT * FROM o_data'), [(1, '20'),
				                                                 (2, '40')])

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_switch_logical_xid_BUG_ABORT(self):
		# System catalogs Oriole changes visibility during logical decoding
		node = self.node
		node.start()
		node.safe_psql('postgres',
		               "CREATE EXTENSION IF NOT EXISTS orioledb;\n")

		node.safe_psql(
		    'postgres',
		    "SELECT * FROM pg_create_logical_replication_slot('regression_slot', 'test_decoding', false, true);\n"
		)

		node.safe_psql(
		    'postgres', '''
				BEGIN;
				CREATE TABLE o_data(id serial primary key, data text) USING orioledb;
				INSERT INTO o_data(data) VALUES('10');
				ABORT;
			''')

		result = self.squashLogicalChanges(
		    node.execute(
		        "SELECT * FROM pg_logical_slot_get_changes('regression_slot', NULL, NULL);"
		    ))
		#print(result)

	def test_logical_subscription_create_table(self):
		with self.node as publisher:
			publisher.start()

			subscriber = self.getSubscriber()
			with subscriber.start() as subscriber:
				setup_sql = """
					CREATE EXTENSION IF NOT EXISTS orioledb;
				"""
				publisher.safe_psql(setup_sql)
				subscriber.safe_psql(setup_sql)

				pub = publisher.publish('test_pub')
				sub = subscriber.subscribe(pub, 'test_sub')
				wait_ready(subscriber)

				publisher.safe_psql("""
					BEGIN;
					CREATE TABLE h_data(id serial primary key, data text) USING heap;
					CREATE TABLE o_data(id serial primary key, data text) USING orioledb;
					INSERT INTO h_data(data) VALUES('10');
					INSERT INTO o_data(data) VALUES('10');
					ABORT;
				""")

				sub.catchup()

				# DDL is not logically replicated both in heap and OrioleDB
				with self.assertRaises(QueryException) as e:
					subscriber.safe_psql('SELECT * FROM h_data')
				self.assertIn(
				    'ERROR:  relation "h_data" does not exist',
				    self.stripErrorMsg(self.errorText(
				        e.exception)).rstrip("\r\n"))
				with self.assertRaises(QueryException) as e:
					subscriber.safe_psql('SELECT * FROM o_data')
				self.assertIn(
				    'ERROR:  relation "o_data" does not exist',
				    self.stripErrorMsg(self.errorText(
				        e.exception)).rstrip("\r\n"))

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_switch_logical_xid_h2o(self):
		node = self.node
		node.start()  # start PostgreSQL
		node.safe_psql(
		    'postgres',
		    "CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		    "CREATE TABLE o_data(id serial primary key, data text) USING orioledb;\n"  # oriole relation
		    "CREATE TABLE h_data(id serial primary key, data text);\n"  # heap relation
		)

		create_slot(node)

		# part 1

		node.safe_psql(
		    'postgres', '''
				BEGIN;
				INSERT INTO h_data(data) VALUES('10');
				INSERT INTO o_data(data) VALUES('20');
				INSERT INTO h_data(data) VALUES('30');
				INSERT INTO o_data(data) VALUES('40');
				COMMIT;
			''')

		result = self.retrieve_logical_changes()
		#print(result)
		self.assertEqual(
		    result, "BEGIN\n"
		    "table public.h_data: INSERT: id[integer]:1 data[text]:'10'\n"
		    "table public.h_data: INSERT: id[integer]:2 data[text]:'30'\n"
		    "table public.o_data: INSERT: id[integer]:1 data[text]:'20'\n"
		    "table public.o_data: INSERT: id[integer]:2 data[text]:'40'\n"
		    "COMMIT\n")

		# part 2

		node.safe_psql(
		    'postgres', '''
				BEGIN;
				INSERT INTO h_data(data) VALUES('50');
				DELETE FROM o_data WHERE id=2;
				INSERT INTO h_data(data) SELECT data FROM o_data;
				INSERT INTO o_data SELECT * FROM h_data WHERE id > 1;
				DELETE FROM h_data WHERE id > 1;
				COMMIT;
			''')

		self.assertEqual(node.execute('postgres', "SELECT * FROM h_data;\n"),
		                 [(1, '10')])

		self.assertEqual(node.execute('postgres', "SELECT * FROM o_data;\n"),
		                 [(1, '20'), (2, '30'), (3, '50'), (4, '20')])

		result = self.retrieve_logical_changes()
		#print(result)
		self.assertEqual(
		    result, "BEGIN\n"
		    "table public.h_data: INSERT: id[integer]:3 data[text]:'50'\n"
		    "table public.h_data: INSERT: id[integer]:4 data[text]:'20'\n"
		    "table public.h_data: DELETE: id[integer]:2\n"
		    "table public.h_data: DELETE: id[integer]:3\n"
		    "table public.h_data: DELETE: id[integer]:4\n"
		    "table public.o_data: DELETE: id[integer]:2\n"
		    "table public.o_data: INSERT: id[integer]:2 data[text]:'30'\n"
		    "table public.o_data: INSERT: id[integer]:3 data[text]:'50'\n"
		    "table public.o_data: INSERT: id[integer]:4 data[text]:'20'\n"
		    "COMMIT\n")

	def decode_o2h_xact(self, body):
		"""Decode a transaction that writes OrioleDB first, heap later.

		Savepoints taken before the first heap write are children of the
		logical xid.  At commit the heap xid adopts the logical xid with
		them.  Explicit ids: nextval() would assign a heap xid first.
		"""
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		    "CREATE TABLE o_data(id int primary key, data text) USING orioledb;\n"
		    "CREATE TABLE h_data(id int primary key, data text);\n")
		create_slot(node)

		node.safe_psql('postgres', f"BEGIN;\n{body}\nCOMMIT;\n")
		return self.retrieve_logical_changes()

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_switch_logical_xid_o2h_released_savepoint(self):
		result = self.decode_o2h_xact("""
			INSERT INTO o_data VALUES (1, 'o1');
			SAVEPOINT s1;
			INSERT INTO o_data VALUES (2, 'o2');
			RELEASE SAVEPOINT s1;
			INSERT INTO h_data VALUES (1, 'h1');
		""")
		self.assertEqual(
		    result, "BEGIN\n"
		    "table public.o_data: INSERT: id[integer]:1 data[text]:'o1'\n"
		    "table public.o_data: INSERT: id[integer]:2 data[text]:'o2'\n"
		    "table public.h_data: INSERT: id[integer]:1 data[text]:'h1'\n"
		    "COMMIT\n")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_switch_logical_xid_o2h_open_savepoint(self):
		result = self.decode_o2h_xact("""
			INSERT INTO o_data VALUES (1, 'o1');
			SAVEPOINT s1;
			INSERT INTO o_data VALUES (2, 'o2');
			INSERT INTO h_data VALUES (1, 'h1');
		""")
		self.assertEqual(
		    result, "BEGIN\n"
		    "table public.o_data: INSERT: id[integer]:1 data[text]:'o1'\n"
		    "table public.h_data: INSERT: id[integer]:1 data[text]:'h1'\n"
		    "table public.o_data: INSERT: id[integer]:2 data[text]:'o2'\n"
		    "COMMIT\n")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_switch_logical_xid_o2h_nested_savepoints(self):
		result = self.decode_o2h_xact("""
			INSERT INTO o_data VALUES (1, 'o1');
			SAVEPOINT s1;
			INSERT INTO o_data VALUES (2, 'o2');
			SAVEPOINT s2;
			INSERT INTO o_data VALUES (3, 'o3');
			ROLLBACK TO SAVEPOINT s2;
			INSERT INTO o_data VALUES (4, 'o4');
			RELEASE SAVEPOINT s1;
			INSERT INTO h_data VALUES (1, 'h1');
		""")
		self.assertEqual(
		    result, "BEGIN\n"
		    "table public.o_data: INSERT: id[integer]:1 data[text]:'o1'\n"
		    "table public.o_data: INSERT: id[integer]:2 data[text]:'o2'\n"
		    "table public.o_data: INSERT: id[integer]:4 data[text]:'o4'\n"
		    "table public.h_data: INSERT: id[integer]:1 data[text]:'h1'\n"
		    "COMMIT\n")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_switch_logical_xid_o2h_heap_in_savepoint(self):
		result = self.decode_o2h_xact("""
			INSERT INTO o_data VALUES (1, 'o1');
			SAVEPOINT s1;
			INSERT INTO o_data VALUES (2, 'o2');
			INSERT INTO h_data VALUES (1, 'h1');
			RELEASE SAVEPOINT s1;
		""")
		self.assertEqual(
		    result, "BEGIN\n"
		    "table public.o_data: INSERT: id[integer]:1 data[text]:'o1'\n"
		    "table public.h_data: INSERT: id[integer]:1 data[text]:'h1'\n"
		    "table public.o_data: INSERT: id[integer]:2 data[text]:'o2'\n"
		    "COMMIT\n")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_switch_logical_xid_o2h_total_bytes(self):
		"""
		The slot statistics count the adopted OrioleDB changes.

		The changes of the logical xid are accounted to it while it is a
		top-level transaction.  At commit the heap xid adopts it, and the
		reorder buffer reports the top-level total as
		pg_stat_replication_slots.total_bytes: without the adopted changes
		it is the size of the heap row alone.
		"""
		result = self.decode_o2h_xact("""
			INSERT INTO o_data
				SELECT a, repeat(md5(a::text), 20)
					FROM generate_series(1, 2000) f(a);
			INSERT INTO h_data VALUES (1, 'h1');
		""")
		self.assertEqual(result.count("INSERT"), 2001)
		total_bytes = self.node.execute("""
			SELECT total_bytes
				FROM pg_stat_replication_slots
				WHERE slot_name = 'regression_slot';
		""")[0][0]
		# 2000 rows of about 700 bytes: counted once, not twice
		self.assertGreater(total_bytes, 1024 * 1024)
		self.assertLess(total_bytes, 2 * 1024 * 1024,
		                "the adopted changes were counted twice")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_switch_logical_xid_o2h_spilled_savepoint(self):
		"""
		A spilled savepoint is replayed after the heap xid took it over.

		The joint commit does not commit the moved savepoints.  Spilling
		keeps their final_lsn current, so their changes are still restored.
		"""
		self.node.append_conf('postgresql.conf',
		                      "logical_decoding_work_mem = 64kB\n")
		result = self.decode_o2h_xact("""
			INSERT INTO o_data VALUES (0, 'o0');
			SAVEPOINT s1;
			INSERT INTO o_data
				SELECT a, repeat(md5(a::text), 20)
					FROM generate_series(1, 2000) f(a);
			INSERT INTO h_data VALUES (1, 'h1');
		""")
		self.assertEqual(result.count("INSERT"), 2002)
		spill_txns = self.node.execute("""
			SELECT spill_txns
				FROM pg_stat_replication_slots
				WHERE slot_name = 'regression_slot';
		""")[0][0]
		self.assertGreater(spill_txns, 0, "the savepoint was not spilled")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_systrees_versions_simple(self):
		o_relname = self.o_relname
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', f"""
			CREATE EXTENSION IF NOT EXISTS orioledb;
		    CREATE TABLE {o_relname}(id serial primary key, data text) USING orioledb;
		""")

		create_slot(node)

		node.safe_psql(
		    'postgres', f'''
				BEGIN;
				INSERT INTO {o_relname}(data) VALUES(100);
				ALTER TABLE {o_relname} RENAME COLUMN data TO data_2;
				ALTER TABLE {o_relname} ADD COLUMN data_3 text;
				INSERT INTO {o_relname}(data_2,data_3) VALUES(300,400);
				COMMIT;
			''')
		# Final version of relation descr from systree o_tables after this COMMIT will be with three attrs (id,data_2,data_3),
		# which does not match with the first version (id,data).
		# But it is necessary to observe both these versions in logical decoder to properly decode INSERT'ed tuples.

		result = self.retrieve_logical_changes()
		#print(result)
		self.assertEqual(
		    result,
		    "BEGIN\n"
		    f"""table public.{o_relname}: INSERT: id[integer]:1 data[text]:'100'\n"""  # initial schema
		    f"""table public.{o_relname}: INSERT: id[integer]:2 data_2[text]:'300' data_3[text]:'400'\n"""  # new schema
		    "COMMIT\n")

	def test_systrees_versions_simple__subscriber(self):
		o_relname = self.o_relname

		setup_sql = f"""
			CREATE EXTENSION IF NOT EXISTS orioledb;
		    CREATE TABLE {o_relname}(id serial primary key, data text) USING orioledb;
		"""

		with self.node as publisher:
			publisher.start()

			subscriber = self.getSubscriber()
			with subscriber.start() as subscriber:

				publisher.safe_psql(setup_sql)
				subscriber.safe_psql(setup_sql)

				pub = publisher.publish('test_pub', tables=[f'{o_relname}'])
				sub = subscriber.subscribe(pub, 'test_sub')
				wait_ready(subscriber)

				with publisher.connect() as con1:
					con1.begin()
					con1.execute(f"""
						INSERT INTO {o_relname}(data) VALUES(100);
						ALTER TABLE {o_relname} RENAME COLUMN data TO data_2;
					""")
					con1.commit()

				# wait until changes apply on subscriber and check them
				sub.catchup()

				with subscriber.connect() as con:
					output = con.execute(f"""SELECT * FROM {o_relname};""")
					tup = output[0]
					# print(tup)
					self.assertEqual(len(tup), 2)
					self.assertEqual(tup, (1, '100'))

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_systrees_versions_o_table_from_pagelevel_undo_on_compaction(self):
		o_relname = self.o_relname
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', f"""
			CREATE EXTENSION IF NOT EXISTS orioledb;
		    CREATE TABLE {o_relname}(id serial primary key, data text) USING orioledb;
		""")

		create_slot(node)

		# First transaction generates a challenging WAL sequence for logical decoder (ldec).
		# This transaction uses an experimental relation in multi-version manner and finally does a logical deletion.
		#
		# Logical decoding for this WAL sequence needs two versions of relation:
		#     - initial version (for first INSERT)
		#     - next version after modifications (for second INSERT)
		# but in the final state of this txn - relation tuple is logically deleted.
		#
		# After COMMIT of this transaction, experimental relation is logically deleted
		# but physically stored in actual page of systree O_TABLE, as a dead tuple with tuple-level undo chain.
		node.safe_psql(
		    'postgres',
		    "BEGIN;\n"
		    f"""INSERT INTO {o_relname}(data) VALUES(100);\n"""  # ldec needs initial version of relation
		    f"""ALTER TABLE {o_relname} RENAME COLUMN data TO data_2;\n"""  # add relation version to tuple-level undo chain
		    f"""ALTER TABLE {o_relname} ADD COLUMN data_3 text;\n"""  # add relation version to tuple-level undo chain
		    f"""INSERT INTO {o_relname}(data_2,data_3) VALUES(300,400);\n"""  # ldec needs next version of relation
		    f"""DROP TABLE {o_relname};\n"""  # finally relation tuple is logically deleted: marked as deleted
		    "COMMIT;\n")

		# Second transaction performs GC on compaction and then splits a page in systree O_TABLE.
		# GC is taking place on a write path - while INSERT.
		# Both versions of experimental relation becomes stored in page-level undo chain - within previous page images.
		node.safe_psql(
		    'postgres', '''
				DO $$
				DECLARE
					i int;
					sql text;
					n int := 6;
				BEGIN
					FOR i IN 1..n LOOP
						sql := format(
							'CREATE TABLE o_test_%s (
								id   serial PRIMARY KEY,
								data text
							) USING orioledb;', i);
						EXECUTE sql;
					END LOOP;
				END$$;
			''')

		# Logical decoder uses page-level undo to obtain old image of systree page where deleted tuple is located,
		# and uses tuple-level undo to retrieve a proper tuple version.
		result = self.retrieve_logical_changes()
		#print(result)
		self.assertEqual(
		    result, "BEGIN\n"
		    f"""table {o_relname}: INSERT: id[integer]:1 data[text]:'100'\n"""
		    f"""table public.{o_relname}: INSERT: id[integer]:2 data_2[text]:'300' data_3[text]:'400'\n"""
		    "COMMIT\n"
		    "BEGIN\n"
		    "COMMIT\n")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_systrees_versions_index(self):
		o_relname = self.o_relname
		node = self.node
		node.start()
		node.safe_psql('postgres', f"""
			CREATE EXTENSION IF NOT EXISTS orioledb;
		    CREATE TABLE {o_relname}(id serial primary key, data text) USING orioledb;
		    CREATE INDEX data_idx ON {o_relname}(data);
		""")  # regular secondary btree index

		create_slot(node)

		node.safe_psql(
		    'postgres', f'''
				BEGIN;
				INSERT INTO {o_relname}(data) VALUES(100);
				ALTER TABLE {o_relname} RENAME COLUMN data TO data_2;
				ALTER TABLE {o_relname} ADD COLUMN data_3 text;
				INSERT INTO {o_relname}(data_2,data_3) VALUES(300,400);
				COMMIT;
			''')
		# Final version of relation tupedescr from systree o_indices after this COMMIT will be with three attrs (id,data_2,data_3),
		# which does not match with the first version (id,data).
		# But it is necessary to observe both these versions in logical decoder to properly decode INSERT'ed tuples.

		result = self.retrieve_logical_changes()
		#print(result)
		self.assertEqual(
		    result, "BEGIN\n"
		    f"""table public.{o_relname}: INSERT: id[integer]:1 data[text]:'100'\n"""
		    f"""table public.{o_relname}: INSERT: id[integer]:2 data_2[text]:'300' data_3[text]:'400'\n"""
		    "COMMIT\n")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_systrees_versions_index_TOAST_INSERT(self):
		o_relname = self.o_relname
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', f"""
		    CREATE EXTENSION IF NOT EXISTS orioledb;
		    CREATE TABLE {o_relname}(id serial primary key, data text) USING orioledb;
		    ALTER TABLE {o_relname} ALTER COLUMN data SET STORAGE EXTERNAL;
		""")

		create_slot(node)

		toast_len = 500000  # len of TOASTed value
		symbol = 'A'

		node.safe_psql(
		    'postgres', f"""
			BEGIN;
			INSERT INTO {o_relname}(data) VALUES (repeat(\'{symbol}\', {toast_len}));
			COMMIT;
		""")

		result = self.retrieve_logical_changes()

		expected = f"""BEGIN\ntable public.{o_relname}: INSERT: id[integer]:1 data[text]:'"""
		b = len(expected)  # border index for checking large output

		self.assertEqual(result[0:b], expected)
		for i in range(b, b + toast_len):
			self.assertEqual(result[i], symbol)
		self.assertEqual(result[b + toast_len:], "'\nCOMMIT\n")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_toast_short_last_chunk(self):
		o_relname = self.o_relname
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', f"""
		    CREATE EXTENSION IF NOT EXISTS orioledb;
		    CREATE TABLE {o_relname}(id int primary key, data text) USING orioledb;
		    ALTER TABLE {o_relname} ALTER COLUMN data SET STORAGE EXTERNAL;
		""")

		create_slot(node)

		# The last TOAST chunk is stored with a one-byte varlena header when
		# it is shorter than 127 bytes.  Cover every possible tail length by
		# sweeping the value size over a few chunk sizes.
		step = 50
		sizes = range(7000, 9000, step)
		node.safe_psql(
		    'postgres', f"""
			INSERT INTO {o_relname}
				SELECT n, repeat('A', n) FROM generate_series(7000, 8999, {step}) n;
		""")

		rows = node.execute(
		    "SELECT data FROM pg_logical_slot_get_changes('regression_slot', NULL, NULL) WHERE data LIKE '%%INSERT%%';"
		)
		self.assertEqual(len(rows), len(sizes))
		for row, size in zip(rows, sizes):
			self.assertTrue(row[0].endswith("'" + 'A' * size + "'"))

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_systrees_versions_index_TOAST_INSERT_ALTER_ADD_COLUMN(self):
		o_relname = self.o_relname
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', f"""
			CREATE EXTENSION IF NOT EXISTS orioledb;
		    CREATE TABLE {o_relname}(id serial primary key, data text) USING orioledb;
		    ALTER TABLE {o_relname} ALTER COLUMN data SET STORAGE EXTERNAL;
		""")

		create_slot(node)

		toast_len = 500000  # len of TOASTed value
		symbol = 'A'

		# txn creates second version of relation but uses only the initial one
		node.safe_psql(
		    'postgres', f"""
			BEGIN;
			INSERT INTO {o_relname}(data) VALUES (repeat(\'{symbol}\', {toast_len}));
			COMMIT;
		""")

		result = self.retrieve_logical_changes()
		#print(result)

		expected = f"""BEGIN\ntable public.{o_relname}: INSERT: id[integer]:1 data[text]:'"""
		b = len(expected)  # border index for checking large output

		self.assertEqual(result[0:b], expected)
		for i in range(b, b + toast_len):
			self.assertEqual(result[i], symbol)

		tail = result[b + toast_len:]
		self.assertEqual(tail, "'\nCOMMIT\n")

	def test_systrees_versions_index_TOAST_INSERT_ALTER_ADD_COLUMN__subscriber(
	        self):
		o_relname = self.o_relname

		setup_sql = f"""
			CREATE EXTENSION IF NOT EXISTS orioledb;
		    CREATE TABLE {o_relname}(id serial primary key, data text) USING orioledb;
		    ALTER TABLE {o_relname} ALTER COLUMN data SET STORAGE EXTERNAL;
		"""

		toast_len = 500000  # len of TOASTed value
		symbol = 'A'

		with self.node as publisher:
			publisher.start()

			subscriber = self.getSubscriber()
			with subscriber.start() as subscriber:

				publisher.safe_psql(setup_sql)
				subscriber.safe_psql(setup_sql)

				pub = publisher.publish('test_pub', tables=[f'{o_relname}'])
				sub = subscriber.subscribe(pub, 'test_sub')
				wait_ready(subscriber)

				with publisher.connect() as con1:
					con1.begin()
					con1.execute(f"""
						INSERT INTO {o_relname}(data) VALUES (repeat('{symbol}', {toast_len}));
						ALTER TABLE {o_relname} ADD COLUMN data_3 text;
					""")
					con1.commit()

				# wait until changes apply on subscriber and check them
				sub.catchup()

				with subscriber.connect() as con:
					output = con.execute(f"""SELECT * FROM {o_relname};""")
					tup = output[0]
					#print(tup)
					self.assertEqual(len(tup),
					                 2)  # check correct number of attrs
					self.assertEqual(tup[0], 1)
					toasted = tup[1]
					self.assertEqual(len(toasted), toast_len)
					for i in range(0, toast_len):
						self.assertEqual(toasted[i], symbol)

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_systrees_versions_index_TOAST_INSERT_ALTER_DROP_COLUMN(self):
		o_relname = self.o_relname
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', f"""
			CREATE EXTENSION IF NOT EXISTS orioledb;
		    CREATE TABLE {o_relname}(id serial primary key, data text) USING orioledb;
		    ALTER TABLE {o_relname} ALTER COLUMN data SET STORAGE EXTERNAL;
		""")

		create_slot(node)

		toast_len = 500000  # len of TOASTed value
		symbol = 'A'

		# txn creates second version of relation but uses only the initial one
		node.safe_psql(
		    'postgres', f"""
			BEGIN;
			INSERT INTO {o_relname}(data) VALUES (repeat(\'{symbol}\', {toast_len}));
			ALTER TABLE {o_relname} DROP COLUMN data;
			COMMIT;
		""")

		result = self.retrieve_logical_changes()
		#print(result)

		expected = f"""BEGIN\ntable public.{o_relname}: INSERT: id[integer]:1 data[text]:'"""
		b = len(expected)  # border index for checking large output

		self.assertEqual(result[0:b], expected)
		for i in range(b, b + toast_len):
			self.assertEqual(result[i], symbol)
		self.assertEqual(result[b + toast_len:], "'\nCOMMIT\n")

	def test_systrees_versions_index_TOAST_INSERT_ALTER_DROP_COLUMN__subscriber(
	        self):
		o_relname = self.o_relname

		setup_sql = f"""
			CREATE EXTENSION IF NOT EXISTS orioledb;
		    CREATE TABLE {o_relname}(id serial primary key, data text) USING orioledb;
		    ALTER TABLE {o_relname} ALTER COLUMN data SET STORAGE EXTERNAL;
		"""

		toast_len = 500000  # len of TOASTed value
		symbol = 'A'

		with self.node as publisher:
			publisher.start()

			subscriber = self.getSubscriber()
			with subscriber.start() as subscriber:

				publisher.safe_psql(setup_sql)
				subscriber.safe_psql(setup_sql)

				pub = publisher.publish('test_pub', tables=[f'{o_relname}'])
				sub = subscriber.subscribe(pub, 'test_sub')
				wait_ready(subscriber)

				with publisher.connect() as con1:
					con1.begin()
					con1.execute(f"""
						INSERT INTO {o_relname}(data) VALUES (repeat('{symbol}', {toast_len}));
						ALTER TABLE {o_relname} DROP COLUMN data;
					""")
					con1.commit()

				# wait until changes apply on subscriber and check them
				sub.catchup()

				with subscriber.connect() as con:
					output = con.execute(f"""SELECT * FROM {o_relname};""")
					tup = output[0]
					#print(tup)
					self.assertEqual(len(tup),
					                 2)  # check correct number of attrs
					self.assertEqual(tup[0], 1)
					toasted = tup[1]
					self.assertEqual(len(toasted), toast_len)
					for i in range(0, toast_len):
						self.assertEqual(toasted[i], symbol)

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_systrees_versions_index_TOAST_2INSERT_ALTER_ADD_COLUMN(self):
		o_relname = self.o_relname
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', f"""
			CREATE EXTENSION IF NOT EXISTS orioledb;
		    CREATE TABLE {o_relname}(id serial primary key, data text) USING orioledb;
		    ALTER TABLE {o_relname} ALTER COLUMN data SET STORAGE EXTERNAL;
		""")

		create_slot(node)

		toast_len = 500000  # len of TOASTed value
		symbol1 = 'A'
		symbol2 = 'B'

		# txn creates second version of relation but uses only the initial one
		node.safe_psql(
		    'postgres', f"""
				BEGIN;
				INSERT INTO {o_relname}(data) VALUES (repeat(\'{symbol1}\', {toast_len}));
				INSERT INTO {o_relname}(data) VALUES (repeat(\'{symbol2}\', {toast_len}));
				ALTER TABLE {o_relname} ADD COLUMN data_3 text;
				COMMIT;
			""")

		result = self.retrieve_logical_changes()
		#print(result)

		expected1 = f"""BEGIN\ntable public.{o_relname}: INSERT: id[integer]:1 data[text]:'"""
		expected2 = f"""'\ntable public.{o_relname}: INSERT: id[integer]:2 data[text]:'"""
		expected_tail = "'\nCOMMIT\n"

		start = 0  # start index
		b = 0  # border index for checking large output

		def check(expected):
			nonlocal start
			nonlocal b
			nonlocal result
			b = start + len(expected)
			self.assertEqual(result[start:b], expected)
			start = b

		def check_toast(expected, symbol):
			nonlocal start
			nonlocal b
			nonlocal toast_len
			nonlocal result
			check(expected)
			for i in range(b, b + toast_len):
				self.assertEqual(result[i], symbol)
			start += toast_len

		check_toast(expected1, symbol1)
		check_toast(expected2, symbol2)
		check(expected_tail)

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_systrees_versions_index_TOAST_3INSERT_ALTER_ADD_COLUMN(self):
		o_relname = self.o_relname
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', f"""
			CREATE EXTENSION IF NOT EXISTS orioledb;
		    CREATE TABLE {o_relname}(id serial primary key, data text) USING orioledb;
		    ALTER TABLE {o_relname} ALTER COLUMN data SET STORAGE EXTERNAL;
		""")

		create_slot(node)

		toast_len = 500000  # len of TOASTed value
		symbol1 = 'A'
		symbol2 = 'B'
		symbol3 = 'C'

		# txn creates second version of relation but uses only the initial one
		node.safe_psql(
		    'postgres', f"""
				BEGIN;
				INSERT INTO {o_relname}(data) VALUES (repeat(\'{symbol1}\', {toast_len}));
				INSERT INTO {o_relname}(data) VALUES (repeat(\'{symbol2}\', {toast_len}));
				ALTER TABLE {o_relname} ADD COLUMN data_3 text;
				INSERT INTO {o_relname}(data,data_3) VALUES (repeat(\'{symbol3}\', {toast_len}),repeat(\'{symbol3}\', {toast_len}));
				COMMIT;
			""")

		result = self.retrieve_logical_changes()
		#print(result)

		expected1 = f"""BEGIN\ntable public.{o_relname}: INSERT: id[integer]:1 data[text]:'"""
		expected2 = f"""'\ntable public.{o_relname}: INSERT: id[integer]:2 data[text]:'"""
		expected3 = f"""'\ntable public.{o_relname}: INSERT: id[integer]:3 data[text]:'"""
		expected3_data3 = f"""' data_3[text]:'"""
		expected_tail = "'\nCOMMIT\n"

		start = 0  # start index
		b = 0  # border index for checking large output

		def check(expected):
			nonlocal start
			nonlocal b
			nonlocal result
			b = start + len(expected)
			self.assertEqual(result[start:b], expected)
			start = b

		def check_toast(expected, symbol):
			nonlocal start
			nonlocal b
			nonlocal toast_len
			nonlocal result
			check(expected)
			for i in range(b, b + toast_len):
				self.assertEqual(result[i], symbol)
			start += toast_len

		check_toast(expected1, symbol1)
		check_toast(expected2, symbol2)
		check_toast(expected3, symbol3)
		check_toast(expected3_data3, symbol3)
		check(expected_tail)

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_systrees_versions_index_TOAST_INSERT_rewrite_rel(self):
		o_relname = self.o_relname
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', f"""
			CREATE EXTENSION IF NOT EXISTS orioledb;
		    CREATE TABLE {o_relname}(id serial primary key, data text) USING orioledb;
		    ALTER TABLE {o_relname} ALTER COLUMN data SET STORAGE EXTERNAL;
		""")

		create_slot(node)

		toast_len = 500000  # len of TOASTed value
		symbol1 = 'A'
		symbol2 = 'B'

		# txn operates with two	iterations of TOAST index descr & with two versions of relation
		with node.connect() as con:
			con.begin()
			con.execute(
			    f"""INSERT INTO {o_relname}(data) VALUES (repeat(\'{symbol1}\', {toast_len}));"""
			)
			check1 = con.execute(
			    f"""SELECT oid,relfilenode,reltoastrelid FROM pg_class WHERE relname='{o_relname}';"""
			)
			con.execute(f"""ALTER TABLE {o_relname} ADD COLUMN data_3 text;""")
			con.execute(
			    f"""ALTER TABLE {o_relname} ALTER COLUMN data_3 TYPE bigint USING 0::bigint;"""
			)
			check2 = con.execute(
			    f"""SELECT oid,relfilenode,reltoastrelid FROM pg_class WHERE relname='{o_relname}';"""
			)
			con.execute(
			    f"""INSERT INTO {o_relname}(data,data_3) VALUES (repeat(\'{symbol2}\', {toast_len}),1);"""
			)
			check3 = con.execute(
			    f"""SELECT oid,relfilenode,reltoastrelid FROM pg_class WHERE relname='{o_relname}';"""
			)
			con.commit()

			v1 = check1[0]
			v2 = check2[0]
			v3 = check3[0]
			relfilenode_id = 1
			reltoastrelid_id = 2
			self.assertTrue(
			    v1[relfilenode_id]
			    != v2[relfilenode_id])  # relfilenode changed after ALTER
			self.assertTrue(
			    v1[reltoastrelid_id]
			    != v2[reltoastrelid_id])  # reltoastrelid changed after ALTER
			self.assertTrue(v2[relfilenode_id] == v3[relfilenode_id])
			self.assertTrue(v2[reltoastrelid_id] == v3[reltoastrelid_id])

			result = self.retrieve_logical_changes()
			#print(result)

			expected1 = f"""BEGIN\ntable public.{o_relname}: INSERT: id[integer]:1 data[text]:'"""
			# The rewrite's copy of row 1 is not decoded
			expected2 = "'\n"
			expected3 = f"""table public.{o_relname}: INSERT: id[integer]:2 data[text]:'"""
			expected_tail = "' data_3[bigint]:1\nCOMMIT\n"

			start = 0  # start index
			b = 0  # border index for checking large output

			def check(expected):
				nonlocal start
				nonlocal b
				nonlocal result
				b = start + len(expected)
				self.assertEqual(result[start:b], expected)
				start = b

			def check_toast(expected, symbol):
				nonlocal start
				nonlocal b
				nonlocal toast_len
				nonlocal result
				check(expected)
				for i in range(b, b + toast_len):
					self.assertEqual(result[i], symbol)
				start += toast_len

			check_toast(expected1, symbol1)
			check(expected2)
			check_toast(expected3, symbol2)
			check(expected_tail)  # this check is OK

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_systrees_versions_index_TOAST_INSERT_UPDATE_rewrite_rel(self):
		o_relname = self.o_relname
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', f"""
			CREATE EXTENSION IF NOT EXISTS orioledb;
		    CREATE TABLE {o_relname}(id serial primary key, data text) USING orioledb;
		    ALTER TABLE {o_relname} ALTER COLUMN data SET STORAGE EXTERNAL;
		""")

		create_slot(node)

		toast_len = 500000  # len of TOASTed value
		symbol1 = 'A'
		symbol2 = 'B'
		symbol3 = 'C'

		# txn operates with two	iterations of TOAST index descr & with two versions of relation
		# update TOAST-relation is organized as INSERT+DELETE
		with node.connect() as con:
			con.begin()
			con.execute(
			    f"""INSERT INTO {o_relname}(data) VALUES (repeat(\'{symbol1}\', {toast_len}));"""
			)
			check1 = con.execute(
			    f"""SELECT oid,relfilenode,reltoastrelid FROM pg_class WHERE relname='{o_relname}';"""
			)
			con.execute(f"""ALTER TABLE {o_relname} ADD COLUMN data_3 text;""")
			con.execute(
			    f"""ALTER TABLE {o_relname} ALTER COLUMN data_3 TYPE bigint USING 0::bigint;"""
			)
			check2 = con.execute(
			    f"""SELECT oid,relfilenode,reltoastrelid FROM pg_class WHERE relname='{o_relname}';"""
			)
			con.execute(
			    f"""ALTER TABLE {o_relname} ALTER COLUMN data SET STORAGE EXTERNAL;"""
			)
			con.execute(
			    f"""UPDATE {o_relname} SET data   = repeat(\'{symbol2}\', {toast_len}), data_3 = 1 WHERE id = (SELECT max(id) FROM {o_relname});"""
			)
			check3 = con.execute(
			    f"""SELECT oid,relfilenode,reltoastrelid FROM pg_class WHERE relname='{o_relname}';"""
			)
			con.execute(
			    f"""UPDATE {o_relname} SET data   = repeat(\'{symbol3}\', {toast_len}), data_3 = 1 WHERE id = (SELECT max(id) FROM {o_relname});"""
			)
			con.commit()

			v1 = check1[0]
			v2 = check2[0]
			v3 = check3[0]
			relfilenode_id = 1
			reltoastrelid_id = 2
			self.assertTrue(
			    v1[relfilenode_id]
			    != v2[relfilenode_id])  # relfilenode changed after ALTER
			self.assertTrue(
			    v1[reltoastrelid_id]
			    != v2[reltoastrelid_id])  # reltoastrelid changed after ALTER
			self.assertTrue(v2[relfilenode_id] == v3[relfilenode_id])
			self.assertTrue(v2[reltoastrelid_id] == v3[reltoastrelid_id])

			result = self.retrieve_logical_changes()
			#print(result)

			expected_begin = f"""BEGIN\ntable public.{o_relname}: INSERT: id[integer]:1 data[text]:'"""
			expected_added = "'\n"
			expected_update1 = f"""table public.{o_relname}: UPDATE: old-key: id[integer]:1 new-tuple: id[integer]:1 data[text]:'"""
			expected_tail1 = "' data_3[bigint]:1\n"
			expected_update2 = f"""table public.{o_relname}: UPDATE: old-key: id[integer]:1 new-tuple: id[integer]:1 data[text]:'"""
			expected_tail2 = "' data_3[bigint]:1\nCOMMIT\n"

			start = 0  # start index
			b = 0  # border index for checking large output

			def check(expected):
				nonlocal start
				nonlocal b
				nonlocal result
				b = start + len(expected)
				self.assertEqual(result[start:b], expected)
				start = b

			def check_toast(expected, symbol):
				nonlocal start
				nonlocal b
				nonlocal toast_len
				nonlocal result
				check(expected)
				for i in range(b, b + toast_len):
					self.assertEqual(result[i], symbol)
				start += toast_len

			check_toast(expected_begin, symbol1)
			check(expected_added)
			check_toast(expected_update1, symbol2)
			check(expected_tail1)
			check_toast(expected_update2, symbol3)
			check(expected_tail2)

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_systrees_versions_index_bridge_01(self):
		o_relname = self.o_relname
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', f"""
			CREATE EXTENSION IF NOT EXISTS orioledb;
		    CREATE TABLE {o_relname}(id serial primary key, data text) USING orioledb;
		    CREATE INDEX data_idx ON {o_relname} USING btree(data) WITH (orioledb_index = off);
		""")

		create_slot(node)

		node.safe_psql(
		    'postgres', f'''
				BEGIN;
				INSERT INTO {o_relname}(data) VALUES(100);
				ALTER TABLE {o_relname} RENAME COLUMN data TO data_2;
				ALTER TABLE {o_relname} ADD COLUMN data_3 text;
				INSERT INTO {o_relname}(data_2,data_3) VALUES(300,400);
				COMMIT;
			''')

		result = self.retrieve_logical_changes()
		#print(result)
		self.assertEqual(
		    result, "BEGIN\n"
		    f"""table public.{o_relname}: INSERT: id[integer]:1 data[text]:'100'\n"""
		    f"""table public.{o_relname}: INSERT: id[integer]:2 data_2[text]:'300' data_3[text]:'400'\n"""
		    "COMMIT\n")

	def test_switch_logical_xid_subtxn__mixed_ROLLBACK(self):
		o_relname = self.o_relname

		with self.node as publisher:
			publisher.start()

			subscriber = self.getSubscriber()
			with subscriber.start() as subscriber:
				create_sql = f"""
					CREATE EXTENSION IF NOT EXISTS orioledb;
					CREATE TABLE {o_relname}(id serial primary key, data text) USING orioledb;
				"""
				publisher.safe_psql(create_sql)
				subscriber.safe_psql(create_sql)

				pub = publisher.publish('test_pub', tables=[f'{o_relname}'])
				sub = subscriber.subscribe(pub, 'test_sub')
				wait_ready(subscriber)

				with publisher.connect() as con1:
					con1.begin()
					con1.execute(f"""
						SAVEPOINT s0;
						ALTER TABLE {o_relname} RENAME COLUMN data TO newdata;
						INSERT INTO {o_relname}(newdata) VALUES(100);
						ROLLBACK TO s0;
						INSERT INTO {o_relname}(data) VALUES(200);
					""")
					con1.commit()

				# wait until changes apply on subscriber and check them
				sub.catchup()

				with subscriber.connect() as con:
					output = con.execute(f"""SELECT * FROM {o_relname};""")
					self.assertEqual(output, [(2, '200')])

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_switch_logical_xid_subtxn__COMMIT_SAVEPOINT(
	        self):  # COMMIT SAVEPOINT x5
		node = self.node
		o_relname = self.o_relname
		node_prepare_orel(node, o_relname)

		node.safe_psql(
		    'postgres', f"""
			BEGIN;
			INSERT INTO {o_relname}(data) VALUES('10');
			SAVEPOINT s1;
			INSERT INTO {o_relname}(data) VALUES('20');
			SAVEPOINT s2;
			INSERT INTO {o_relname}(data) VALUES('30');
			SAVEPOINT s3;
			INSERT INTO {o_relname}(data) VALUES('40');
			SAVEPOINT s4;
			INSERT INTO {o_relname}(data) VALUES('50');
			SAVEPOINT s5;
			COMMIT;
		""")

		result = self.retrieve_logical_changes()
		#print(result)
		self.assertEqual(
		    result, f"""BEGIN
table public.{o_relname}: INSERT: id[integer]:1 data[text]:'10'
table public.{o_relname}: INSERT: id[integer]:2 data[text]:'20'
table public.{o_relname}: INSERT: id[integer]:3 data[text]:'30'
table public.{o_relname}: INSERT: id[integer]:4 data[text]:'40'
table public.{o_relname}: INSERT: id[integer]:5 data[text]:'50'
COMMIT\n""")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_switch_logical_xid_subtxn__COMMIT_SAVEPOINT_mixed_01(
	        self):  # COMMIT SAVEPOINT x3
		node = self.node
		o_relname = self.o_relname
		node_prepare_orel(node, o_relname)

		node.safe_psql(
		    'postgres', f"""
			BEGIN;
			INSERT INTO {o_relname}(data) VALUES('10');
			SAVEPOINT s1;
			INSERT INTO {o_relname}(data) VALUES('20');
			SAVEPOINT s2;
			INSERT INTO {o_relname}(data) VALUES('30');
			CREATE TABLE h_tmp(id serial primary key, data text);
			SAVEPOINT s3;
			INSERT INTO h_tmp(data) VALUES('100');
			COMMIT;
		""")

		self.assertEqual(self.node.execute("SELECT * FROM h_tmp;"),
		                 [(1, '100')])

		result = self.retrieve_logical_changes()
		#print(result)
		self.assertEqual(
		    result, f"""BEGIN
table public.{o_relname}: INSERT: id[integer]:1 data[text]:'10'
table public.{o_relname}: INSERT: id[integer]:2 data[text]:'20'
table public.{o_relname}: INSERT: id[integer]:3 data[text]:'30'
table public.h_tmp: INSERT: id[integer]:1 data[text]:'100'
COMMIT\n""")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_switch_logical_xid_subtxn__ABORT_SAVEPOINT(
	        self):  # ABORT SAVEPOINT x5
		node = self.node
		o_relname = self.o_relname
		node_prepare_orel(node, o_relname)

		node.safe_psql(
		    'postgres', f"""
			BEGIN;
			INSERT INTO {o_relname}(data) VALUES('10');
			SAVEPOINT s1;
			INSERT INTO {o_relname}(data) VALUES('20');
			SAVEPOINT s2;
			INSERT INTO {o_relname}(data) VALUES('30');
			SAVEPOINT s3;
			INSERT INTO {o_relname}(data) VALUES('40');
			SAVEPOINT s4;
			INSERT INTO {o_relname}(data) VALUES('50');
			SAVEPOINT s5;
			ABORT;
		""")

		result = self.retrieve_logical_changes()
		#print(result)
		self.assertEqual(result, "")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_switch_logical_xid_subtxn__ABORT_SAVEPOINT_mixed_01(
	        self):  # ABORT SAVEPOINT x3
		node = self.node
		o_relname = self.o_relname
		node_prepare_orel(node, o_relname)

		node.safe_psql(
		    'postgres', f"""
			BEGIN;
			CREATE TABLE h_tmp(id serial primary key, data text);
			INSERT INTO {o_relname}(data) VALUES('10');
			SAVEPOINT s1;
			INSERT INTO {o_relname}(data) VALUES('20');
			SAVEPOINT s2;
			INSERT INTO {o_relname}(data) VALUES('30');
			SAVEPOINT s3;
			INSERT INTO h_tmp(data) VALUES('100');
			ABORT;
		""")

		result = self.retrieve_logical_changes()
		#print(result)
		self.assertEqual(result, "")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_switch_logical_xid_subtxn__COMMIT_SAVEPOINT_0(
	        self):  # COMMIT SAVEPOINT x5 + empty SAVEPOINT
		node = self.node
		o_relname = self.o_relname
		node_prepare_orel(node, o_relname)

		node.safe_psql(
		    'postgres', f"""
			BEGIN;
			SAVEPOINT s0;
			INSERT INTO {o_relname}(data) VALUES('10');
			SAVEPOINT s1;
			INSERT INTO {o_relname}(data) VALUES('20');
			SAVEPOINT s2;
			INSERT INTO {o_relname}(data) VALUES('30');
			SAVEPOINT s3;
			INSERT INTO {o_relname}(data) VALUES('40');
			SAVEPOINT s4;
			INSERT INTO {o_relname}(data) VALUES('50');
			SAVEPOINT s5;
			COMMIT;
		""")

		result = self.retrieve_logical_changes()
		#print(result)
		self.assertEqual(
		    result, f"""BEGIN
table public.{o_relname}: INSERT: id[integer]:1 data[text]:'10'
table public.{o_relname}: INSERT: id[integer]:2 data[text]:'20'
table public.{o_relname}: INSERT: id[integer]:3 data[text]:'30'
table public.{o_relname}: INSERT: id[integer]:4 data[text]:'40'
table public.{o_relname}: INSERT: id[integer]:5 data[text]:'50'
COMMIT\n""")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_switch_logical_xid_subtxn__ABORT_SAVEPOINT_0(
	        self):  # ABORT SAVEPOINT x5 + empty SAVEPOINT
		node = self.node
		o_relname = self.o_relname
		node_prepare_orel(node, o_relname)

		node.safe_psql(
		    'postgres', f"""
			BEGIN;
			SAVEPOINT s0;
			INSERT INTO {o_relname}(data) VALUES('10');
			SAVEPOINT s1;
			INSERT INTO {o_relname}(data) VALUES('20');
			SAVEPOINT s2;
			INSERT INTO {o_relname}(data) VALUES('30');
			SAVEPOINT s3;
			INSERT INTO {o_relname}(data) VALUES('40');
			SAVEPOINT s4;
			INSERT INTO {o_relname}(data) VALUES('50');
			SAVEPOINT s5;
			ABORT;
		""")

		result = self.retrieve_logical_changes()
		#print(result)
		self.assertEqual(result, "")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_switch_logical_xid_subtxn__COMMIT_SAVEPOINT_0xN(
	        self):  # COMMIT SAVEPOINT x3 + empty SAVEPOINT xN
		node = self.node
		o_relname = self.o_relname
		node_prepare_orel(node, o_relname)

		node.safe_psql(
		    'postgres', f"""
			BEGIN;
			SAVEPOINT s0;
			SAVEPOINT s00;
			SAVEPOINT s000;
			INSERT INTO {o_relname}(data) VALUES('10');
			SAVEPOINT s1;
			INSERT INTO {o_relname}(data) VALUES('20');
			SAVEPOINT s2;
			INSERT INTO {o_relname}(data) VALUES('30');
			SAVEPOINT s3;
			SAVEPOINT s0000;
			SAVEPOINT s00000;
			COMMIT;
		""")

		result = self.retrieve_logical_changes()
		#print(result)
		self.assertEqual(
		    result, f"""BEGIN
table public.{o_relname}: INSERT: id[integer]:1 data[text]:'10'
table public.{o_relname}: INSERT: id[integer]:2 data[text]:'20'
table public.{o_relname}: INSERT: id[integer]:3 data[text]:'30'
COMMIT\n""")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_switch_logical_xid_subtxn__ABORT_SAVEPOINT_0xN(
	        self):  # ABORT SAVEPOINT x3 + empty SAVEPOINT xN
		node = self.node
		o_relname = self.o_relname
		node_prepare_orel(node, o_relname)

		node.safe_psql(
		    'postgres', f"""
			BEGIN;
			SAVEPOINT s0;
			SAVEPOINT s00;
			SAVEPOINT s000;
			INSERT INTO {o_relname}(data) VALUES('10');
			SAVEPOINT s1;
			INSERT INTO {o_relname}(data) VALUES('20');
			SAVEPOINT s2;
			INSERT INTO {o_relname}(data) VALUES('30');
			SAVEPOINT s3;
			SAVEPOINT s0000;
			SAVEPOINT s00000;
			ABORT;
		""")

		result = self.retrieve_logical_changes()
		#print(result)
		self.assertEqual(result, "")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_switch_logical_xid_subtxn__COMMIT_SAVEPOINT_ROLLBACK_s1(
	        self):  # COMMIT SAVEPOINT x2 ROLLBACK s1
		node = self.node
		o_relname = self.o_relname
		node_prepare_orel(node, o_relname)

		node.safe_psql(
		    'postgres', f"""
			BEGIN;
			CREATE TABLE h_tmp(id serial primary key, data text);
			INSERT INTO {o_relname}(data) VALUES('10');
			SAVEPOINT s1;
			INSERT INTO {o_relname}(data) VALUES('20');
			SAVEPOINT s2;
			INSERT INTO {o_relname}(data) VALUES('30');
			SAVEPOINT s3;
			INSERT INTO {o_relname}(data) VALUES('40');
			SAVEPOINT s4;
			INSERT INTO {o_relname}(data) VALUES('50');
			ROLLBACK TO s1;
			INSERT INTO h_tmp(data) VALUES('100');
			COMMIT;
		""")

		result = self.retrieve_logical_changes()
		#print(result)
		self.assertEqual(
		    result, f"""BEGIN
table public.{o_relname}: INSERT: id[integer]:1 data[text]:'10'
table public.h_tmp: INSERT: id[integer]:1 data[text]:'100'
COMMIT\n""")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_switch_logical_xid_subtxn__ABORT_SAVEPOINT_ROLLBACK_s1(
	        self):  # ABORT SAVEPOINT x2 ROLLBACK s1
		node = self.node
		o_relname = self.o_relname
		node_prepare_orel(node, o_relname)

		node.safe_psql(
		    'postgres', f"""
			BEGIN;
			INSERT INTO {o_relname}(data) VALUES('10');
			SAVEPOINT s1;
			INSERT INTO {o_relname}(data) VALUES('20');
			SAVEPOINT s2;
			INSERT INTO {o_relname}(data) VALUES('30');
			SAVEPOINT s3;
			INSERT INTO {o_relname}(data) VALUES('40');
			SAVEPOINT s4;
			INSERT INTO {o_relname}(data) VALUES('50');
			ROLLBACK TO s1;
			ABORT;
		""")

		result = self.retrieve_logical_changes()
		#print(result)
		self.assertEqual(result, "")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_switch_logical_xid_subtxn__COMMIT_SAVEPOINT_ROLLBACK_s2(
	        self):  # COMMIT SAVEPOINT x2 ROLLBACK s2
		node = self.node
		o_relname = self.o_relname
		node_prepare_orel(node, o_relname)

		node.safe_psql(
		    'postgres', f"""
			BEGIN;
			INSERT INTO {o_relname}(data) VALUES('10');
			SAVEPOINT s1;
			INSERT INTO {o_relname}(data) VALUES('20');
			SAVEPOINT s2;
			INSERT INTO {o_relname}(data) VALUES('30');
			SAVEPOINT s3;
			INSERT INTO {o_relname}(data) VALUES('40');
			SAVEPOINT s4;
			INSERT INTO {o_relname}(data) VALUES('50');
			ROLLBACK TO s2;
			COMMIT;
		""")

		result = self.retrieve_logical_changes()
		#print(result)
		self.assertEqual(
		    result, f"""BEGIN
table public.{o_relname}: INSERT: id[integer]:1 data[text]:'10'
table public.{o_relname}: INSERT: id[integer]:2 data[text]:'20'
COMMIT\n""")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_switch_logical_xid_subtxn__ABORT_SAVEPOINT_ROLLBACK_s2(
	        self):  # ABORT SAVEPOINT x2 ROLLBACK s2
		node = self.node
		o_relname = self.o_relname
		node_prepare_orel(node, o_relname)

		node.safe_psql(
		    'postgres', f"""
			BEGIN;
			INSERT INTO {o_relname}(data) VALUES('10');
			SAVEPOINT s1;
			INSERT INTO {o_relname}(data) VALUES('20');
			SAVEPOINT s2;
			INSERT INTO {o_relname}(data) VALUES('30');
			SAVEPOINT s3;
			INSERT INTO {o_relname}(data) VALUES('40');
			SAVEPOINT s4;
			INSERT INTO {o_relname}(data) VALUES('50');
			ROLLBACK TO s2;
			ABORT;
		""")

		result = self.retrieve_logical_changes()
		#print(result)
		self.assertEqual(result, "")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_switch_logical_xid_subtxn__COMMIT_SAVEPOINT_ROLLBACK_s3(
	        self):  # COMMIT SAVEPOINT x2 ROLLBACK s3
		node = self.node
		o_relname = self.o_relname
		node_prepare_orel(node, o_relname)

		node.safe_psql(
		    'postgres', f"""
			BEGIN;
			INSERT INTO {o_relname}(data) VALUES('10');
			SAVEPOINT s1;
			INSERT INTO {o_relname}(data) VALUES('20');
			SAVEPOINT s2;
			INSERT INTO {o_relname}(data) VALUES('30');
			SAVEPOINT s3;
			INSERT INTO {o_relname}(data) VALUES('40');
			SAVEPOINT s4;
			INSERT INTO {o_relname}(data) VALUES('50');
			ROLLBACK TO s3;
			SAVEPOINT s5;
			INSERT INTO {o_relname}(data) VALUES('60');
			COMMIT;
		""")

		result = self.retrieve_logical_changes()
		#print(result)
		self.assertEqual(
		    result, f"""BEGIN
table public.{o_relname}: INSERT: id[integer]:1 data[text]:'10'
table public.{o_relname}: INSERT: id[integer]:2 data[text]:'20'
table public.{o_relname}: INSERT: id[integer]:3 data[text]:'30'
table public.{o_relname}: INSERT: id[integer]:6 data[text]:'60'
COMMIT\n""")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_switch_logical_xid_subtxn__ABORT_SAVEPOINT_ROLLBACK_s3(
	        self):  # ABORT SAVEPOINT x2 ROLLBACK s3
		node = self.node
		o_relname = self.o_relname
		node_prepare_orel(node, o_relname)

		node.safe_psql(
		    'postgres', f"""
			BEGIN;
			INSERT INTO {o_relname}(data) VALUES('10');
			SAVEPOINT s1;
			INSERT INTO {o_relname}(data) VALUES('20');
			SAVEPOINT s2;
			INSERT INTO {o_relname}(data) VALUES('30');
			SAVEPOINT s3;
			INSERT INTO {o_relname}(data) VALUES('40');
			SAVEPOINT s4;
			INSERT INTO {o_relname}(data) VALUES('50');
			ROLLBACK TO s3;
			SAVEPOINT s5;
			INSERT INTO {o_relname}(data) VALUES('60');
			ABORT;
		""")

		result = self.retrieve_logical_changes()
		#print(result)
		self.assertEqual(result, "")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_switch_logical_xid_subtxn__COMMIT_SAVEPOINT_ROLLBACK_s0(
	        self):  # COMMIT SAVEPOINT x2 ROLLBACK s0
		node = self.node
		o_relname = self.o_relname
		node_prepare_orel(node, o_relname)

		node.safe_psql(
		    'postgres', f"""
			BEGIN;
			SAVEPOINT s0;
			INSERT INTO {o_relname}(data) VALUES('10');
			SAVEPOINT s1;
			INSERT INTO {o_relname}(data) VALUES('20');
			SAVEPOINT s2;
			INSERT INTO {o_relname}(data) VALUES('30');
			ROLLBACK TO s0;
			COMMIT;
		""")

		result = self.retrieve_logical_changes()
		#print(result)
		self.assertEqual(result, '''BEGIN\nCOMMIT\n''')

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_switch_logical_xid_subtxn__COMMIT_SAVEPOINT_ROLLBACK_s3_empty(
	        self):  # COMMIT SAVEPOINT x2 ROLLBACK s3 empty
		node = self.node
		o_relname = self.o_relname
		node_prepare_orel(node, o_relname)

		node.safe_psql(
		    'postgres', f"""
			BEGIN;
			INSERT INTO {o_relname}(data) VALUES('10');
			SAVEPOINT s1;
			INSERT INTO {o_relname}(data) VALUES('20');
			SAVEPOINT s2;
			INSERT INTO {o_relname}(data) VALUES('30');
			SAVEPOINT s3;
			SAVEPOINT s4;
			SAVEPOINT s5;
			ROLLBACK TO s3;
			COMMIT;
		""")

		result = self.retrieve_logical_changes()
		#print(result)
		self.assertEqual(
		    result, f"""BEGIN
table public.{o_relname}: INSERT: id[integer]:1 data[text]:'10'
table public.{o_relname}: INSERT: id[integer]:2 data[text]:'20'
table public.{o_relname}: INSERT: id[integer]:3 data[text]:'30'
COMMIT\n""")

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_switch_logical_xid_subtxn__COMMIT_SAVEPOINT_ROLLBACK_h2o(
	        self):  # COMMIT SAVEPOINT x2 ROLLBACK s3 empty
		node = self.node
		o_relname = self.o_relname
		h_relname = self.h_relname
		node_prepare_orel(node, o_relname)

		node.safe_psql(
		    'postgres', f"""
			BEGIN;
			SAVEPOINT s0;
			SAVEPOINT s00;
			SAVEPOINT s000;
			CREATE TABLE {h_relname}(id serial primary key, data text);
			SAVEPOINT s1;
			INSERT INTO {o_relname}(data) VALUES('10');
			SAVEPOINT s2;
			INSERT INTO {o_relname}(data) VALUES('20');
			SAVEPOINT s3;
			INSERT INTO {o_relname}(data) VALUES('30');
			SAVEPOINT s4;
			SAVEPOINT s5;
			SAVEPOINT s6;
			ROLLBACK TO s3;
			COMMIT;
		""")

		result = self.retrieve_logical_changes()
		#print(result)
		self.assertEqual(
		    result, f"""BEGIN
table public.{o_relname}: INSERT: id[integer]:1 data[text]:'10'
table public.{o_relname}: INSERT: id[integer]:2 data[text]:'20'
COMMIT\n""")

	@unittest.skipIf(not BaseTest.extension_installed("wal2json"),
	                 "'wal2json' is not installed")
	def test_wal2json(self):
		node = self.node
		node.append_conf(
		    'postgresql.conf',
		    "output_plugin_libraries = 'pgoutput, test_decoding, wal2json'\n")
		node.start()  # start PostgreSQL
		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE data(
				id serial primary key,
				data text
			) USING orioledb;
		""")

		node.safe_psql(
		    "SELECT * FROM pg_create_logical_replication_slot('slot', 'wal2json');"
		)

		with node.connect() as con1:
			con1.execute("INSERT INTO data(data) VALUES('1');")
			con1.execute("INSERT INTO data(data) VALUES('2');")
			con1.execute("UPDATE data SET data = 'NO' WHERE id = 1;")
			con1.execute("DELETE FROM data WHERE id = 1;")
			con1.commit()

		result = node.execute(
		    "SELECT * FROM pg_logical_slot_get_changes('slot', NULL, NULL);")
		self.assertDictEqual(
		    json.loads(result[0][2]), {
		        "change": [{
		            "kind": "insert",
		            "schema": "public",
		            "table": "data",
		            "columnnames": ["id", "data"],
		            "columntypes": ["integer", "text"],
		            "columnvalues": [1, "1"]
		        }, {
		            "kind": "insert",
		            "schema": "public",
		            "table": "data",
		            "columnnames": ["id", "data"],
		            "columntypes": ["integer", "text"],
		            "columnvalues": [2, "2"]
		        }, {
		            'kind': 'update',
		            'schema': 'public',
		            'table': 'data',
		            'columnnames': ['id', 'data'],
		            'columntypes': ['integer', 'text'],
		            'columnvalues': [1, 'NO'],
		            'oldkeys': {
		                'keynames': ['id'],
		                'keytypes': ['integer'],
		                'keyvalues': [1]
		            }
		        }, {
		            'kind': 'delete',
		            'schema': 'public',
		            'table': 'data',
		            'oldkeys': {
		                'keynames': ['id'],
		                'keytypes': ['integer'],
		                'keyvalues': [1]
		            }
		        }]
		    })

	def test_logical_subscription(self):
		with self.node as publisher:
			publisher.start()

			subscriber = self.getSubscriber()
			with subscriber.start() as subscriber:
				create_sql = """
					CREATE EXTENSION IF NOT EXISTS orioledb;
					CREATE TABLE o_test1 (
						id serial primary key,
						data text
					) USING orioledb;
					CREATE TABLE o_test2 (
						id serial primary key,
						data text
					) USING orioledb;
				"""
				publisher.safe_psql(create_sql)
				subscriber.safe_psql(create_sql)

				pub = publisher.publish('test_pub', tables=['o_test1'])
				sub = subscriber.subscribe(pub, 'test_sub')
				wait_ready(subscriber)
				a, *b = (subscriber.execute(
				    'postgres', 'select pg_current_xact_id();\n'))[0]
				xids1 = int(a)
				#print(xids1)
				a, *b = (publisher.execute(
				    'postgres', 'select orioledb_get_current_oxid();\n'))[0]
				oxidp1 = int(a)
				#print(oxidp1)
				a, *b = (subscriber.execute(
				    'postgres', 'select orioledb_get_current_oxid();\n'))[0]
				oxids1 = int(a)
				#print(oxids1)

				with publisher.connect() as con1:
					with publisher.connect() as con2:
						con1.execute("INSERT INTO o_test1 (data) VALUES('1');")
						con2.execute("INSERT INTO o_test1 (data) VALUES('2');")
						con1.execute("INSERT INTO o_test1 (data) VALUES('3');")
						con2.execute("INSERT INTO o_test1 (data) VALUES('4');")

						con1.execute("INSERT INTO o_test2 (data) VALUES('1');")
						con2.execute("INSERT INTO o_test2 (data) VALUES('2');")
						con1.execute("INSERT INTO o_test2 (data) VALUES('3');")
						con2.execute("INSERT INTO o_test2 (data) VALUES('4');")

						con1.commit()
						con2.commit()

						con1.execute(
						    "UPDATE o_test1 SET data = 'YES' WHERE id = 1;")
						con2.execute(
						    "UPDATE o_test2 SET data = 'YES' WHERE id = 1;")

						con1.execute(
						    "UPDATE o_test1 SET data = 'NO' WHERE id = 4;")
						con2.execute(
						    "UPDATE o_test2 SET data = 'NO' WHERE id = 4;")

						con1.execute("DELETE FROM o_test1 WHERE id = 1;")
						con2.execute("DELETE FROM o_test2 WHERE id = 2;")
						con1.execute("DELETE FROM o_test1 WHERE id = 3;")
						con2.execute("DELETE FROM o_test2 WHERE id = 4;")

						con1.commit()
						con2.commit()

					self.assertListEqual(
					    publisher.execute('SELECT * FROM o_test1 ORDER BY id'),
					    [(2, '2'), (4, 'NO')])
					self.assertListEqual(
					    publisher.execute('SELECT * FROM o_test2 ORDER BY id'),
					    [(1, 'YES'), (3, '3')])

					# wait until changes apply on subscriber and check them
					sub.catchup()
					a, *b = (publisher.execute(
					    'postgres',
					    'select orioledb_get_current_oxid();\n'))[0]
					oxidp2 = int(a)
					#print(oxidp2)
					a, *b = (subscriber.execute(
					    'postgres', 'select pg_current_xact_id();\n'))[0]
					xids2 = int(a)
					#print(xids2)
					a, *b = (subscriber.execute(
					    'postgres',
					    'select orioledb_get_current_oxid();\n'))[0]
					oxids2 = int(a)
					#print(oxids2)
					self.assertListEqual(
					    subscriber.execute(
					        'SELECT * FROM o_test1 ORDER BY id'), [(2, '2'),
					                                               (4, 'NO')])
					self.assertListEqual(
					    subscriber.execute(
					        'SELECT * FROM o_test2 ORDER BY id'), [])
					# we had no PG transactions on subscriber, xid is incremented only by pg_current_xact_id()
					self.assertEqual(xids2 - xids1, 1)
					# we had 4 transactions on publisher, plus oxid is incremented by orioledb_get_current_oxid()
					self.assertEqual(oxidp2 - oxidp1, 5)
					# on subscriber one transaction from publisher that modified only o_test2 was not replicated
					self.assertEqual(oxids2 - oxids1, 4)

	def test_logical_subscription_toastable_insert(self):
		with self.node as publisher:
			publisher.start()

			subscriber = self.getSubscriber()

			with subscriber.start() as subscriber:
				create_sql = """
					CREATE EXTENSION IF NOT EXISTS orioledb;
					CREATE TABLE o_test_ctid (
						data1 text,
						data2 text,
			                        data3 text,
			                        i   int
					) USING orioledb;
					CREATE TABLE o_test_bridge (
						data1 text PRIMARY KEY,
						data2 text,
			                        data3 text,
			                        i   int
					) USING orioledb;
					CREATE INDEX ON o_test_bridge USING spgist (data2);
					CREATE TABLE o_test_secondary (
						data1 text PRIMARY KEY,
						data2 text,
			                        data3 text,
			                        i   int
					) USING orioledb;
					CREATE INDEX ON o_test_secondary (data2);
					CREATE TABLE o_test_ctid_bridge (
						data1 text,
						data2 text,
			                        data3 text,
			                        i   int
					) USING orioledb;
					CREATE INDEX ON o_test_ctid_bridge USING spgist (data1);
					CREATE TABLE o_test_ctid_secondary (
						data1 text,
						data2 text,
			                        data3 text,
			                        i   int
					) USING orioledb;
					CREATE INDEX ON o_test_secondary (data2);

					CREATE TABLE o_test_bridge_secondary (
						data1 text PRIMARY KEY,
						data2 text,
			                        data3 text,
			                        i   int
					) USING orioledb;
					CREATE INDEX ON o_test_bridge_secondary USING spgist (data2);
					CREATE INDEX ON o_test_bridge_secondary (data3);
					CREATE TABLE o_test_ctid_bridge_secondary (
						data1 text,
						data2 text,
			                        data3 text,
			                        i   int
					) USING orioledb;
					CREATE INDEX ON o_test_ctid_bridge_secondary USING spgist (data2);
					CREATE INDEX ON o_test_ctid_bridge_secondary (data3);
				"""
				publisher.safe_psql(create_sql)
				subscriber.safe_psql(create_sql)

				pub = publisher.publish('test_pub',
				                        tables=[
				                            'o_test_ctid', 'o_test_bridge',
				                            'o_test_secondary',
				                            'o_test_ctid_bridge',
				                            'o_test_ctid_secondary',
				                            'o_test_ctid_bridge_secondary',
				                            'o_test_bridge_secondary'
				                        ])
				sub = subscriber.subscribe(pub, 'test_sub')
				wait_ready(subscriber)

				with publisher.connect() as con1:
					with publisher.connect() as con2:
						con1.execute(
						    "INSERT INTO o_test_ctid VALUES('foofoo','barbar', 'aaaaaa', 1);"
						)
						con2.execute(
						    "INSERT INTO o_test_ctid VALUES('mmm','nnn', 'ooo', 2);"
						)
						con1.execute(
						    "INSERT INTO o_test_bridge VALUES('foofoo','barbar', 'aaaaaa', 1);"
						)
						con2.execute(
						    "INSERT INTO o_test_bridge VALUES('mmm','nnn', 'ooo', 2);"
						)
						con1.execute(
						    "INSERT INTO o_test_secondary VALUES('foofoo','barbar', 'aaaaaa', 1);"
						)
						con2.execute(
						    "INSERT INTO o_test_secondary VALUES('mmm','nnn', 'ooo', 2);"
						)
						con1.execute(
						    "INSERT INTO o_test_ctid_bridge VALUES('foofoo','barbar', 'aaaaaa', 1);"
						)
						con2.execute(
						    "INSERT INTO o_test_ctid_bridge VALUES('mmm','nnn', 'ooo', 2);"
						)
						con1.execute(
						    "INSERT INTO o_test_ctid_secondary VALUES('foofoo','barbar', 'aaaaaa', 1);"
						)
						con2.execute(
						    "INSERT INTO o_test_ctid_secondary VALUES('mmm','nnn', 'ooo', 2);"
						)
						con1.execute(
						    "INSERT INTO o_test_bridge_secondary VALUES('foofoo','barbar', 'aaaaaa', 1);"
						)
						con2.execute(
						    "INSERT INTO o_test_bridge_secondary VALUES('mmm','nnn', 'ooo', 2);"
						)
						con1.execute(
						    "INSERT INTO o_test_ctid_bridge_secondary VALUES('foofoo','barbar', 'aaaaaa', 1);"
						)
						con2.execute(
						    "INSERT INTO o_test_ctid_bridge_secondary VALUES('mmm','nnn', 'ooo', 2);"
						)
						con1.commit()
						con2.commit()

#						con2.execute("CHECKPOINT;")
#						con2.execute("SELECT orioledb_get_current_oxid();")

#					publisher.safe_psql("CHECKPOINT;")
#					subscriber.execute("SELECT orioledb_get_current_oxid();")
					self.assertListEqual(
					    publisher.execute(
					        'SELECT * FROM o_test_ctid ORDER BY i'),
					    [('foofoo', 'barbar', 'aaaaaa', 1),
					     ('mmm', 'nnn', 'ooo', 2)])
					self.assertListEqual(
					    publisher.execute(
					        'SELECT * FROM o_test_bridge ORDER BY i'),
					    [('foofoo', 'barbar', 'aaaaaa', 1),
					     ('mmm', 'nnn', 'ooo', 2)])
					self.assertListEqual(
					    publisher.execute(
					        'SELECT * FROM o_test_secondary ORDER BY i'),
					    [('foofoo', 'barbar', 'aaaaaa', 1),
					     ('mmm', 'nnn', 'ooo', 2)])
					self.assertListEqual(
					    publisher.execute(
					        'SELECT * FROM o_test_ctid_bridge ORDER BY i'),
					    [('foofoo', 'barbar', 'aaaaaa', 1),
					     ('mmm', 'nnn', 'ooo', 2)])
					self.assertListEqual(
					    publisher.execute(
					        'SELECT * FROM o_test_ctid_secondary ORDER BY i'),
					    [('foofoo', 'barbar', 'aaaaaa', 1),
					     ('mmm', 'nnn', 'ooo', 2)])
					self.assertListEqual(
					    publisher.execute(
					        'SELECT * FROM o_test_bridge_secondary ORDER BY i'
					    ), [('foofoo', 'barbar', 'aaaaaa', 1),
					        ('mmm', 'nnn', 'ooo', 2)])
					self.assertListEqual(
					    publisher.execute(
					        'SELECT * FROM o_test_ctid_bridge_secondary ORDER BY i'
					    ), [('foofoo', 'barbar', 'aaaaaa', 1),
					        ('mmm', 'nnn', 'ooo', 2)])

					# wait until changes apply on subscriber and check them
					sub.catchup()
					subscriber.poll_query_until(
					    "SELECT orioledb_recovery_synchronized();",
					    expected=True)
					#					subscriber.safe_psql("CHECKPOINT;")
					self.assertListEqual(
					    subscriber.execute(
					        'SELECT * FROM o_test_ctid ORDER BY i'),
					    [('foofoo', 'barbar', 'aaaaaa', 1),
					     ('mmm', 'nnn', 'ooo', 2)])
					self.assertListEqual(
					    subscriber.execute(
					        'SELECT * FROM o_test_bridge ORDER BY i'),
					    [('foofoo', 'barbar', 'aaaaaa', 1),
					     ('mmm', 'nnn', 'ooo', 2)])
					self.assertListEqual(
					    subscriber.execute(
					        'SELECT * FROM o_test_secondary ORDER BY i'),
					    [('foofoo', 'barbar', 'aaaaaa', 1),
					     ('mmm', 'nnn', 'ooo', 2)])
					self.assertListEqual(
					    subscriber.execute(
					        'SELECT * FROM o_test_ctid_bridge ORDER BY i'),
					    [('foofoo', 'barbar', 'aaaaaa', 1),
					     ('mmm', 'nnn', 'ooo', 2)])
					self.assertListEqual(
					    subscriber.execute(
					        'SELECT * FROM o_test_ctid_secondary ORDER BY i'),
					    [('foofoo', 'barbar', 'aaaaaa', 1),
					     ('mmm', 'nnn', 'ooo', 2)])
					self.assertListEqual(
					    subscriber.execute(
					        'SELECT * FROM o_test_bridge_secondary ORDER BY i'
					    ), [('foofoo', 'barbar', 'aaaaaa', 1),
					        ('mmm', 'nnn', 'ooo', 2)])
					self.assertListEqual(
					    subscriber.execute(
					        'SELECT * FROM o_test_ctid_bridge_secondary ORDER BY i'
					    ), [('foofoo', 'barbar', 'aaaaaa', 1),
					        ('mmm', 'nnn', 'ooo', 2)])

	# Update with changed pkey on a table with TOAST attributes (i.e reinsert)
	def test_logical_subscription_toast_update_pkey(self):
		with self.node as publisher:
			publisher.start()

			subscriber = self.getSubscriber()

			with subscriber.start() as subscriber:
				create_sql = """
					CREATE EXTENSION IF NOT EXISTS orioledb;
					CREATE TABLE o_test (id int PRIMARY KEY, bid int, junk text
					) USING orioledb;
					CREATE TABLE o_test_ctid (id int, bid int, junk text
					) USING orioledb;
					ALTER TABLE o_test_ctid REPLICA IDENTITY FULL;
					CREATE TABLE o_test_secondary (id int PRIMARY KEY, bid int, junk text
					) USING orioledb;
					CREATE INDEX ON o_test_secondary (bid);
				"""
				publisher.safe_psql(create_sql)
				subscriber.safe_psql(create_sql)

				pub = publisher.publish(
				    'test_pub',
				    tables=['o_test', 'o_test_ctid', 'o_test_secondary'])
				sub = subscriber.subscribe(pub, 'test_sub')
				wait_ready(subscriber)

				with publisher.connect() as con1:
					with publisher.connect() as con2:
						con1.execute(
						    "INSERT INTO o_test (id, bid, junk) VALUES (1, 1, repeat(pi()::text,20000));"
						)
						con1.execute(
						    "INSERT INTO o_test_ctid (id, bid, junk) VALUES (1, 1, repeat(pi()::text,20000));"
						)
						con1.execute(
						    "INSERT INTO o_test_secondary (id, bid, junk) VALUES (1, 1, repeat(pi()::text,20000));"
						)
						con2.execute(
						    "INSERT INTO o_test (id, bid) VALUES (2, 2);")
						con2.execute(
						    "INSERT INTO o_test_ctid (id, bid) VALUES (2, 2);")
						con2.execute(
						    "INSERT INTO o_test_secondary (id, bid) VALUES (2, 2);"
						)

						con1.execute("UPDATE o_test SET id = 6 WHERE id = 1;")
						con1.execute(
						    "UPDATE o_test_ctid SET id = 6 WHERE id = 1;")
						con1.execute(
						    "UPDATE o_test_secondary SET id = 6 WHERE id = 1;")

						con1.commit()
						con2.commit()

					self.assertListEqual(
					    publisher.execute(
					        'SELECT id, bid FROM o_test ORDER BY id'),
					    [(2, 2), (6, 1)])
					self.assertListEqual(
					    publisher.execute(
					        'SELECT id, bid FROM o_test_ctid ORDER BY id'),
					    [(2, 2), (6, 1)])
					self.assertListEqual(
					    publisher.execute(
					        'SELECT id, bid FROM o_test_secondary ORDER BY id'
					    ), [(2, 2), (6, 1)])

					# wait until changes apply on subscriber and check them
					sub.catchup()
					# sub.poll_query_until("SELECT orioledb_recovery_synchronized();", expected=True)
					self.assertListEqual(
					    subscriber.execute(
					        'SELECT id, bid FROM o_test ORDER BY id'),
					    [(2, 2), (6, 1)])
					self.assertListEqual(
					    subscriber.execute(
					        'SELECT id, bid FROM o_test_ctid ORDER BY id'),
					    [(2, 2), (6, 1)])
					self.assertListEqual(
					    subscriber.execute(
					        'SELECT id, bid FROM o_test_secondary ORDER BY id'
					    ), [(2, 2), (6, 1)])

	def test_logical_subscription_toastable_update(self):
		with self.node as publisher:
			publisher.start()

			subscriber = self.getSubscriber()

			with subscriber.start() as subscriber:
				create_sql = """
					CREATE EXTENSION IF NOT EXISTS orioledb;
					CREATE TABLE o_test (
			                        i   int PRIMARY KEY,
						data1 text,
						data2 text,
			                        data3 text
					) USING orioledb;
					CREATE TABLE o_test_ctid (
			                        i   int,
						data1 text,
						data2 text,
			                        data3 text
					) USING orioledb;
					ALTER TABLE o_test_ctid REPLICA IDENTITY FULL;
					CREATE TABLE o_test_secondary (
			                        i   int PRIMARY KEY,
						data1 text,
						data2 text,
			                        data3 text
					) USING orioledb;
					CREATE INDEX ON o_test_secondary (data2);
					CREATE TABLE o_test_ctid_secondary (
			                        i   int,
						data1 text,
						data2 text,
			                        data3 text
					) USING orioledb;
					ALTER TABLE o_test_ctid_secondary REPLICA IDENTITY FULL;
					CREATE INDEX ON o_test_ctid_secondary (data2);
					CREATE TABLE o_test_2 (
						data1 text PRIMARY KEY,
						data2 text,
			                        data3 text,
			                        i   int
					) USING orioledb;
					CREATE TABLE o_test_ctid_2 (
						data1 text,
						data2 text,
			                        data3 text,
			                        i   int
					) USING orioledb;
					ALTER TABLE o_test_ctid_2 REPLICA IDENTITY FULL;
					CREATE TABLE o_test_secondary_2 (
						data1 text PRIMARY KEY,
						data2 text,
			                        data3 text,
                                    i int
					) USING orioledb;
					CREATE INDEX ON o_test_secondary_2 (data2);
					CREATE TABLE o_test_ctid_secondary_2 (
						data1 text,
						data2 text,
			                        data3 text,
                                    i int
					) USING orioledb;
					ALTER TABLE o_test_ctid_secondary_2 REPLICA IDENTITY FULL;
					CREATE INDEX ON o_test_ctid_secondary_2 (data2);

				"""
				publisher.safe_psql(create_sql)
				subscriber.safe_psql(create_sql)

				pub = publisher.publish(
				    'test_pub',
				    tables=[
				        'o_test', 'o_test_ctid', 'o_test_secondary',
				        'o_test_ctid_secondary', 'o_test_2', 'o_test_ctid_2',
				        'o_test_secondary_2', 'o_test_ctid_secondary_2'
				    ])
				sub = subscriber.subscribe(pub, 'test_sub')
				wait_ready(subscriber)

				with publisher.connect() as con1:
					with publisher.connect() as con2:
						con1.execute(
						    "INSERT INTO o_test VALUES(1, 'foofoo','barbar', 'aaaaaa');"
						)
						con2.execute(
						    "INSERT INTO o_test VALUES(2, 'mmm','nnn', 'ooo');"
						)
						con1.execute(
						    "INSERT INTO o_test_ctid VALUES(1, 'foofoo','barbar', 'aaaaaa');"
						)
						con2.execute(
						    "INSERT INTO o_test_ctid VALUES(2, 'mmm','nnn', 'ooo');"
						)
						con1.execute(
						    "INSERT INTO o_test_secondary VALUES(1, 'foofoo','barbar', 'aaaaaa');"
						)
						con2.execute(
						    "INSERT INTO o_test_secondary VALUES(2, 'mmm','nnn', 'ooo');"
						)
						con1.execute(
						    "INSERT INTO o_test_ctid_secondary VALUES(1, 'foofoo','barbar', 'aaaaaa');"
						)
						con2.execute(
						    "INSERT INTO o_test_ctid_secondary VALUES(2, 'mmm','nnn', 'ooo');"
						)
						con1.execute(
						    "INSERT INTO o_test_2 VALUES('foofoo','barbar', 'aaaaaa', 1);"
						)
						con2.execute(
						    "INSERT INTO o_test_2 VALUES('mmm','nnn', 'ooo', 2);"
						)
						con1.execute(
						    "INSERT INTO o_test_ctid_2 VALUES('foofoo','barbar', 'aaaaaa', 1);"
						)
						con2.execute(
						    "INSERT INTO o_test_ctid_2 VALUES('mmm','nnn', 'ooo', 2);"
						)
						con1.execute(
						    "INSERT INTO o_test_secondary_2 VALUES('foofoo','barbar', 'aaaaaa', 1);"
						)
						con2.execute(
						    "INSERT INTO o_test_secondary_2 VALUES('mmm','nnn', 'ooo', 2);"
						)
						con1.execute(
						    "INSERT INTO o_test_ctid_secondary_2 VALUES('foofoo','barbar', 'aaaaaa', 1);"
						)
						con2.execute(
						    "INSERT INTO o_test_ctid_secondary_2 VALUES('mmm','nnn', 'ooo', 2);"
						)

						con1.commit()
						con2.commit()

				with publisher.connect() as con1:
					with publisher.connect() as con2:
						con1.execute(
						    "UPDATE o_test SET data2 = 'ssssss' where data2 = 'barbar';"
						)
						con2.execute(
						    "UPDATE o_test SET data2 = 'ppp' where data2 = 'nnn';"
						)
						con1.execute(
						    "UPDATE o_test_ctid SET data2 = 'ssssss' where data2 = 'barbar';"
						)
						con2.execute(
						    "UPDATE o_test_ctid SET data2 = 'ppp' where data2 = 'nnn';"
						)
						con1.execute(
						    "UPDATE o_test_secondary SET data2 = 'ssssss' where data2 = 'barbar';"
						)
						con2.execute(
						    "UPDATE o_test_secondary SET data2 = 'ppp' where data2 = 'nnn';"
						)
						con1.execute(
						    "UPDATE o_test_ctid_secondary SET data2 = 'ssssss' where data2 = 'barbar';"
						)
						con2.execute(
						    "UPDATE o_test_ctid_secondary SET data2 = 'ppp' where data2 = 'nnn';"
						)
						con1.execute(
						    "UPDATE o_test_2 SET data2 = 'ssssss' where data2 = 'barbar';"
						)
						con2.execute(
						    "UPDATE o_test_2 SET data2 = 'ppp' where data2 = 'nnn';"
						)
						con1.execute(
						    "UPDATE o_test_ctid_2 SET data2 = 'ssssss' where data2 = 'barbar';"
						)
						con2.execute(
						    "UPDATE o_test_ctid_2 SET data2 = 'ppp' where data2 = 'nnn';"
						)
						con1.execute(
						    "UPDATE o_test_secondary_2 SET data2 = 'ssssss' where data2 = 'barbar';"
						)
						con2.execute(
						    "UPDATE o_test_secondary_2 SET data2 = 'ppp' where data2 = 'nnn';"
						)
						con1.execute(
						    "UPDATE o_test_ctid_secondary_2 SET data2 = 'ssssss' where data2 = 'barbar';"
						)
						con2.execute(
						    "UPDATE o_test_ctid_secondary_2 SET data2 = 'ppp' where data2 = 'nnn';"
						)

						con1.commit()
						con2.commit()

#					publisher.safe_psql("CHECKPOINT;")
#					subscriber.execute("SELECT orioledb_get_current_oxid();")
					self.assertListEqual(
					    publisher.execute(
					        'SELECT * FROM o_test_ctid ORDER BY i'),
					    [(1, 'foofoo', 'ssssss', 'aaaaaa'),
					     (2, 'mmm', 'ppp', 'ooo')])
					self.assertListEqual(
					    publisher.execute('SELECT * FROM o_test ORDER BY i'),
					    [(1, 'foofoo', 'ssssss', 'aaaaaa'),
					     (2, 'mmm', 'ppp', 'ooo')])
					self.assertListEqual(
					    publisher.execute(
					        'SELECT * FROM o_test_secondary ORDER BY i'),
					    [(1, 'foofoo', 'ssssss', 'aaaaaa'),
					     (2, 'mmm', 'ppp', 'ooo')])
					self.assertListEqual(
					    publisher.execute(
					        'SELECT * FROM o_test_ctid_secondary ORDER BY i'),
					    [(1, 'foofoo', 'ssssss', 'aaaaaa'),
					     (2, 'mmm', 'ppp', 'ooo')])
					self.assertListEqual(
					    publisher.execute(
					        'SELECT * FROM o_test_ctid_2 ORDER BY i'),
					    [('foofoo', 'ssssss', 'aaaaaa', 1),
					     ('mmm', 'ppp', 'ooo', 2)])
					self.assertListEqual(
					    publisher.execute('SELECT * FROM o_test_2 ORDER BY i'),
					    [('foofoo', 'ssssss', 'aaaaaa', 1),
					     ('mmm', 'ppp', 'ooo', 2)])
					self.assertListEqual(
					    publisher.execute(
					        'SELECT * FROM o_test_secondary_2 ORDER BY i'),
					    [('foofoo', 'ssssss', 'aaaaaa', 1),
					     ('mmm', 'ppp', 'ooo', 2)])
					self.assertListEqual(
					    publisher.execute(
					        'SELECT * FROM o_test_ctid_secondary_2 ORDER BY i'
					    ), [('foofoo', 'ssssss', 'aaaaaa', 1),
					        ('mmm', 'ppp', 'ooo', 2)])

					# wait until changes apply on subscriber and check them
					sub.catchup()
					# sub.poll_query_until("SELECT orioledb_recovery_synchronized();", expected=True)
					#					subscriber.safe_psql("CHECKPOINT;")
					self.assertListEqual(
					    subscriber.execute(
					        'SELECT * FROM o_test_ctid ORDER BY i'),
					    [(1, 'foofoo', 'ssssss', 'aaaaaa'),
					     (2, 'mmm', 'ppp', 'ooo')])
					self.assertListEqual(
					    subscriber.execute('SELECT * FROM o_test ORDER BY i'),
					    [(1, 'foofoo', 'ssssss', 'aaaaaa'),
					     (2, 'mmm', 'ppp', 'ooo')])
					self.assertListEqual(
					    subscriber.execute(
					        'SELECT * FROM o_test_secondary ORDER BY i'),
					    [(1, 'foofoo', 'ssssss', 'aaaaaa'),
					     (2, 'mmm', 'ppp', 'ooo')])
					self.assertListEqual(
					    subscriber.execute(
					        'SELECT * FROM o_test_ctid_secondary ORDER BY i'),
					    [(1, 'foofoo', 'ssssss', 'aaaaaa'),
					     (2, 'mmm', 'ppp', 'ooo')])
					self.assertListEqual(
					    subscriber.execute(
					        'SELECT * FROM o_test_ctid_2 ORDER BY i'),
					    [('foofoo', 'ssssss', 'aaaaaa', 1),
					     ('mmm', 'ppp', 'ooo', 2)])
					self.assertListEqual(
					    subscriber.execute(
					        'SELECT * FROM o_test_2 ORDER BY i'),
					    [('foofoo', 'ssssss', 'aaaaaa', 1),
					     ('mmm', 'ppp', 'ooo', 2)])
					self.assertListEqual(
					    subscriber.execute(
					        'SELECT * FROM o_test_secondary_2 ORDER BY i'),
					    [('foofoo', 'ssssss', 'aaaaaa', 1),
					     ('mmm', 'ppp', 'ooo', 2)])
					self.assertListEqual(
					    subscriber.execute(
					        'SELECT * FROM o_test_ctid_secondary_2 ORDER BY i'
					    ), [('foofoo', 'ssssss', 'aaaaaa', 1),
					        ('mmm', 'ppp', 'ooo', 2)])

	# Update with non-changed pkey of by-reference type
	def test_logical_subscription_byref_pkey_update(self):
		with self.node as publisher:
			publisher.start()

			subscriber = self.getSubscriber()

			with subscriber.start() as subscriber:
				create_sql = """
					CREATE EXTENSION IF NOT EXISTS orioledb;
					CREATE TABLE o_test (
						data1 text PRIMARY KEY,
						data2 text,
			                        data3 text,
			                        i   int
					) USING orioledb;
					CREATE TABLE o_test_secondary (
						data1 text PRIMARY KEY,
						data2 text,
			                        data3 text,
			                        i   int
					) USING orioledb;
					CREATE INDEX ON o_test_secondary (data2);
					CREATE TABLE o_test_toast (
						data1 text PRIMARY KEY,
						data2 text,
			                        data3 text,
			                        i   int
					) USING orioledb;
					CREATE TABLE o_test_toasted_update (
						data1 text PRIMARY KEY,
						data2 text,
			                        data3 text,
			                        i   int
					) USING orioledb;
					CREATE TABLE o_test_toast_secondary (
						data1 text PRIMARY KEY,
						data2 text,
			                        data3 text,
			                        i   int
					) USING orioledb;
					CREATE INDEX ON o_test_toast_secondary (data2);
				"""
				publisher.safe_psql(create_sql)
				subscriber.safe_psql(create_sql)

				pub = publisher.publish('test_pub',
				                        tables=[
				                            'o_test, o_test_secondary',
				                            'o_test_toast',
				                            'o_test_toast_secondary',
				                            'o_test_toasted_update'
				                        ])
				sub = subscriber.subscribe(pub, 'test_sub')
				wait_ready(subscriber)

				with publisher.connect() as con1:
					with publisher.connect() as con2:
						con1.execute(
						    "INSERT INTO o_test VALUES('foofoo','barbar', 'aaaaaa', 1);"
						    "INSERT INTO o_test_secondary VALUES('foofoo','barbar', 'aaaaaa', 1);"
						    "INSERT INTO o_test_toast VALUES('foofoo','barbar', repeat(pi()::text,20000), 1);"
						    "INSERT INTO o_test_toast_secondary VALUES('foofoo','barbar', repeat(pi()::text,20000), 1);"
						    "INSERT INTO o_test_toasted_update VALUES('foofoo','barbar', repeat(pi()::text,20000), 1);"
						)
						con2.execute(
						    "INSERT INTO o_test VALUES('mmm','nnn', 'ooo', 2);"
						    "INSERT INTO o_test_secondary VALUES('mmm','nnn', 'ooo', 2);"
						    "INSERT INTO o_test_toast VALUES('mmm','nnn', repeat(pi()::text,20000), 2);"
						    "INSERT INTO o_test_toast_secondary VALUES('mmm','nnn', repeat(pi()::text,20000), 2);"
						    "INSERT INTO o_test_toasted_update VALUES('mmm','nnn', repeat(pi()::text,20000), 2);"
						)
						con1.commit()
						con2.commit()

				with publisher.connect() as con1:
					with publisher.connect() as con2:
						con1.execute(
						    "UPDATE o_test SET data2 = 'ssssss' where data2 = 'barbar';"
						    "UPDATE o_test_secondary SET data2 = 'ssssss' where data2 = 'barbar';"
						    "UPDATE o_test_toast SET data2 = 'ssssss' where data2 = 'barbar';"
						    "UPDATE o_test_toast_secondary SET data2 = 'ssssss' where data2 = 'barbar';"
						    "UPDATE o_test_toasted_update SET data3 = repeat('123', 20000) where data3 = repeat(pi()::text,20000) and data2 = 'barbar';"
						)
						con2.execute(
						    "UPDATE o_test SET data2 = 'ppp' where data2 = 'nnn';"
						    "UPDATE o_test_secondary SET data2 = 'ppp' where data2 = 'nnn';"
						    "UPDATE o_test_toast SET data2 = 'ppp' where data2 = 'nnn';"
						    "UPDATE o_test_toast_secondary SET data2 = 'ppp' where data2 = 'nnn';"
						    "UPDATE o_test_toasted_update SET data3 = repeat('246', 20000) where data3 = repeat(pi()::text,20000) and data2 = 'nnn';"
						)
						con1.commit()
						con2.commit()

					self.assertListEqual(
					    publisher.execute('SELECT * FROM o_test ORDER BY i'),
					    [('foofoo', 'ssssss', 'aaaaaa', 1),
					     ('mmm', 'ppp', 'ooo', 2)])
					self.assertListEqual(
					    publisher.execute(
					        'SELECT * FROM o_test_secondary ORDER BY i'),
					    [('foofoo', 'ssssss', 'aaaaaa', 1),
					     ('mmm', 'ppp', 'ooo', 2)])
					self.assertListEqual(
					    publisher.execute(
					        'SELECT data1, data2, i FROM o_test_toast ORDER BY i'
					    ), [('foofoo', 'ssssss', 1), ('mmm', 'ppp', 2)])
					self.assertListEqual(
					    publisher.execute(
					        'SELECT data1, data2, i FROM o_test_toast_secondary ORDER BY i'
					    ), [('foofoo', 'ssssss', 1), ('mmm', 'ppp', 2)])
					self.assertListEqual(
					    publisher.execute(
					        'SELECT data1, data2, left(data3, 20), i  FROM o_test_toasted_update ORDER BY i'
					    ), [('foofoo', 'barbar', '12312312312312312312', 1),
					        ('mmm', 'nnn', '24624624624624624624', 2)])

					# wait until changes apply on subscriber and check them
					sub.catchup()
					self.assertListEqual(
					    subscriber.execute('SELECT * FROM o_test ORDER BY i'),
					    [('foofoo', 'ssssss', 'aaaaaa', 1),
					     ('mmm', 'ppp', 'ooo', 2)])
					self.assertListEqual(
					    subscriber.execute(
					        'SELECT * FROM o_test_secondary ORDER BY i'),
					    [('foofoo', 'ssssss', 'aaaaaa', 1),
					     ('mmm', 'ppp', 'ooo', 2)])
					self.assertListEqual(
					    subscriber.execute(
					        'SELECT data1, data2, i FROM o_test_toast ORDER BY i'
					    ), [('foofoo', 'ssssss', 1), ('mmm', 'ppp', 2)])
					self.assertListEqual(
					    subscriber.execute(
					        'SELECT data1, data2, i FROM o_test_toast_secondary ORDER BY i'
					    ), [('foofoo', 'ssssss', 1), ('mmm', 'ppp', 2)])
					self.assertListEqual(
					    subscriber.execute(
					        'SELECT data1, data2, left(data3, 20), i FROM o_test_toasted_update ORDER BY i'
					    ), [('foofoo', 'barbar', '12312312312312312312', 1),
					        ('mmm', 'nnn', '24624624624624624624', 2)])


# Delete on a table with TOAST attributes

	def test_logical_subscription_toast_delete(self):
		with self.node as publisher:
			publisher.start()

			baseDir = mkdtemp(prefix=self.myName + '_tgsb_')
			subscriber = testgres.get_new_node('subscriber',
			                                   port=self.getBasePort() + 1,
			                                   base_dir=baseDir)
			subscriber.init(["--no-locale", "--encoding=UTF8"])
			subscriber.append_conf(shared_preload_libraries='orioledb')
			subscriber.append_conf(wal_level='logical')

			with subscriber.start() as subscriber:
				create_sql = """
					CREATE EXTENSION IF NOT EXISTS orioledb;
					CREATE TABLE o_test1 (id int PRIMARY KEY, bid int, junk text
					) USING orioledb;
                    CREATE INDEX ON o_test1 USING spgist(junk);
				"""
				publisher.safe_psql(create_sql)
				subscriber.safe_psql(create_sql)

				pub = publisher.publish('test_pub', tables=['o_test1'])
				sub = subscriber.subscribe(pub, 'test_sub')

				with publisher.connect() as con1:
					with publisher.connect() as con2:
						con1.execute(
						    "INSERT INTO o_test1 (id, bid, junk) VALUES (1, 1, repeat(pi()::text,20000));"
						)
						con2.execute(
						    "INSERT INTO o_test1 (id, bid) VALUES (2, 2);")
						con1.execute("DELETE FROM o_test1 WHERE id = 1;")

						con1.commit()
						con2.commit()

					self.assertListEqual(
					    publisher.execute(
					        'SELECT id, bid FROM o_test1 ORDER BY id'),
					    [(2, 2)])

					# wait until changes apply on subscriber and check them
					sub.catchup()
					# sub.poll_query_until("SELECT orioledb_recovery_synchronized();", expected=True)
					self.assertListEqual(
					    subscriber.execute(
					        'SELECT id, bid FROM o_test1 ORDER BY id'),
					    [(2, 2)])

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_recvlogical_and_drop_database(self):
		node = self.node
		node.start()

		node.safe_psql("postgres", "CREATE DATABASE logicaldb")
		node.safe_psql(
		    "logicaldb",
		    "SELECT pg_create_logical_replication_slot('logicaldb_slot', 'test_decoding')"
		)

		pg_recvlogical = subprocess.Popen([
		    get_bin_path("pg_recvlogical"), "-d", "logicaldb", "-p",
		    str(node.port), "-S", "logicaldb_slot", "-v", "-f", "-", "--start"
		],
		                                  stdout=subprocess.PIPE,
		                                  stderr=subprocess.PIPE,
		                                  text=True)

		# Check that pg_recvlogical started without error
		self.assertIsNone(pg_recvlogical.poll())

		# Wait until pg_recvlogical starts streaming
		node.poll_query_until(
		    "SELECT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name = 'logicaldb_slot' AND active_pid IS NOT NULL)"
		)

		with self.assertRaises(testgres.QueryException) as e:
			node.safe_psql("postgres", "DROP DATABASE logicaldb")

		self.assertErrorMessageEquals(
		    e,
		    "database \"logicaldb\" is used by an active logical replication slot",
		    "There is 1 active slot.", "DETAIL")

		pg_recvlogical.terminate()
		node.stop()

	def test_logical_subscription_partition_reorder(self):
		with self.node as publisher:
			publisher.start()

			subscriber = self.getSubscriber()
			with subscriber.start() as subscriber:
				setup_sql = """
					CREATE EXTENSION IF NOT EXISTS orioledb;
					CREATE TABLE tab1 (
						a int PRIMARY KEY,
						b text
					) PARTITION BY LIST (a);
					CREATE TABLE tab1_1 (
						b text,
						a int NOT NULL
					) USING orioledb;
					ALTER TABLE tab1 ATTACH PARTITION tab1_1
						FOR VALUES IN (1, 2, 52);
				"""
				publisher.safe_psql(setup_sql)
				subscriber.safe_psql(setup_sql)

				pub = publisher.publish('test_pub', tables=['tab1', 'tab1_1'])
				sub = subscriber.subscribe(pub, 'test_sub')
				wait_ready(subscriber)

				# Scenario 1: INSERT + UPDATE that changes partition key
				publisher.safe_psql("""
					INSERT INTO tab1 VALUES (52, 'xxxxx');
					UPDATE tab1 SET a = 2 WHERE a = 52;
				""")

				sub.catchup()

				self.assertListEqual(
				    subscriber.execute('SELECT a, b FROM tab1 ORDER BY a'),
				    [(2, 'xxxxx')])

				# Scenario 2: INSERT + UPDATE that changes non-key column
				publisher.safe_psql("""
					DELETE FROM tab1;
					INSERT INTO tab1 VALUES (2, 'xxxxx');
					UPDATE tab1 SET b = 'yyyyyy' WHERE a = 2;
				""")

				sub.catchup()

				self.assertListEqual(
				    subscriber.execute('SELECT a, b FROM tab1 ORDER BY a'),
				    [(2, 'yyyyyy')])

	def test_logical_subscription_pkey_update_with_brin(self):
		with self.node as publisher:
			publisher.start()

			subscriber = self.getSubscriber()
			with subscriber.start() as subscriber:
				publisher.safe_psql("""
					CREATE EXTENSION IF NOT EXISTS orioledb;
					CREATE TABLE tab1 (a int PRIMARY KEY) USING orioledb;
				""")

				subscriber.safe_psql("""
					CREATE EXTENSION IF NOT EXISTS orioledb;
					CREATE TABLE tab1 (a int PRIMARY KEY) USING orioledb;
					CREATE INDEX tab1_a_brin_idx ON tab1 USING brin (a);
				""")

				pub = publisher.publish('test_pub', tables=['tab1'])
				sub = subscriber.subscribe(pub, 'test_sub')
				wait_ready(subscriber)

				publisher.safe_psql("""
					INSERT INTO tab1 VALUES (1);
					UPDATE tab1 SET a = 2 WHERE a = 1;
				""")

				sub.catchup()

				self.assertListEqual(
				    subscriber.execute('SELECT a FROM tab1 ORDER BY a'),
				    [(2, )])

	def check_rewrite_replication(self, sub_sql, *pub_sqls):
		"""
		Subscribe, then create the tables and fill them on the publisher.
		Change the schema with sub_sql on the subscriber and pub_sqls on
		the publisher, insert one more row, and check that the subscriber
		has exactly the publisher's rows.
		"""
		with self.node as publisher:
			publisher.start()

			subscriber = self.getSubscriber()
			with subscriber.start() as subscriber:
				setup_sql = "CREATE EXTENSION IF NOT EXISTS orioledb;"
				publisher.safe_psql(setup_sql)
				subscriber.safe_psql(setup_sql)

				pub = publisher.publish('test_pub')
				sub = subscriber.subscribe(pub, 'test_sub')
				wait_ready(subscriber)

				# DDL is not replicated, so both sides create the tables
				create_sql = """
					CREATE TABLE o_data(id int primary key, n int, data text)
						USING orioledb;
					CREATE TABLE o_other(id int primary key) USING orioledb;
				"""
				publisher.safe_psql(create_sql)
				subscriber.safe_psql(create_sql)
				sub.refresh()
				wait_ready(subscriber)

				publisher.safe_psql("""
					INSERT INTO o_data
						SELECT g, g, 'row' || g FROM generate_series(1, 10) g;
					INSERT INTO o_data
						SELECT 11, 11, string_agg(md5(g::text), '')
						FROM generate_series(1, 300) g;
				""")
				sub.catchup()

				if sub_sql:
					subscriber.safe_psql(sub_sql)
				for sql in pub_sqls:
					publisher.safe_psql(sql)
				publisher.safe_psql(
				    "INSERT INTO o_data VALUES (100, 100, 'after');")

				sub.catchup()

				for query in [
				    'SELECT id, n, md5(data) FROM o_data ORDER BY id',
				    'SELECT id FROM o_other ORDER BY id'
				]:
					self.assertListEqual(subscriber.execute(query),
					                     publisher.execute(query))

	def test_logical_subscription_rewrite_alter_type(self):
		alter_sql = "ALTER TABLE o_data ALTER COLUMN n TYPE bigint;"
		self.check_rewrite_replication(alter_sql, alter_sql)

	def test_logical_subscription_rewrite_volatile_default(self):
		alter_sql = "ALTER TABLE o_data ADD COLUMN r float8 DEFAULT random();"
		self.check_rewrite_replication(alter_sql, alter_sql)

	def test_logical_subscription_rewrite_generated_column(self):
		alter_sql = """
			ALTER TABLE o_data
				ADD COLUMN g int GENERATED ALWAYS AS (n * 2) STORED;
		"""
		self.check_rewrite_replication(alter_sql, alter_sql)

	def test_logical_subscription_rewrite_set_tablespace(self):
		ts_dir = mkdtemp(prefix=self.myName + '_ts_')
		self.addCleanup(shutil.rmtree, ts_dir, ignore_errors=True)
		create_ts_sql = f"CREATE TABLESPACE o_ts LOCATION '{ts_dir}';"
		alter_sql = "ALTER TABLE o_data SET TABLESPACE o_ts;"
		# The tablespace is local to the publisher
		self.check_rewrite_replication(None, create_ts_sql, alter_sql)

	def test_logical_subscription_rewrite_in_transaction(self):
		"""
		Real changes before and after the rewrite, in the same
		transaction and on both tables, must still be replicated
		"""
		alter_sql = "ALTER TABLE o_data ALTER COLUMN n TYPE bigint;"
		xact_sql = f"""
			BEGIN;
			INSERT INTO o_other VALUES (1);
			{alter_sql}
			INSERT INTO o_data VALUES (50, 50, 'in transaction');
			INSERT INTO o_other VALUES (2);
			COMMIT;
		"""
		self.check_rewrite_replication(alter_sql, xact_sql)

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_rewrite_matview_not_decoded(self):
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE o_data(id int primary key, data text) USING orioledb;
			INSERT INTO o_data SELECT g, 'row' || g FROM generate_series(1, 10) g;
			CREATE MATERIALIZED VIEW o_mv USING orioledb
				AS SELECT * FROM o_data;
		""")
		create_slot(node)

		node.safe_psql("REFRESH MATERIALIZED VIEW o_mv;")
		node.safe_psql("INSERT INTO o_data VALUES (11, 'after');")

		# Only the row inserted afterwards, none of the copied matview rows
		with node.connect() as con:
			self.assertListEqual(self.peek_inserts(con, only_local=False), [
			    "table public.o_data: INSERT: id[integer]:11 data[text]:'after'"
			])

	@unittest.skipIf(not BaseTest.extension_installed("test_decoding"),
	                 "'test_decoding' is not installed")
	def test_rewrite_crash_relrewrite_clean(self):
		"""
		Crash the publisher mid-rewrite while relrewrite is set.
		After recovery relrewrite must be 0, and subsequent changes
		must still be decoded.
		"""
		node = self.node
		node.append_conf('postgresql.conf',
		                 "orioledb.enable_stopevents = true\n")
		node.start()
		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE o_data(id int primary key, n int, data text)
				USING orioledb;
			INSERT INTO o_data
				SELECT g, g, 'row' || g FROM generate_series(1, 10) g;
		""")
		create_slot(node)
		node.safe_psql("CHECKPOINT;")

		con1 = node.connect()
		con2 = node.connect()
		con2_pid = con2.pid

		con1.execute("SELECT pg_stopevent_set('index_insert', 'true');")

		t = ThreadQueryExecutor(
		    con2, "ALTER TABLE o_data ALTER COLUMN n TYPE bigint;")
		t.start()
		wait_stopevent(node, con2_pid)

		node.stop(['-m', 'immediate'])
		# The ALTER was in progress; the transaction did not commit.
		# ThreadQueryExecutor will raise on join; that is expected.
		try:
			t.join()
		except Exception:
			pass

		node.start()

		# relrewrite must be clean after recovery
		self.assertEqual(
		    node.execute(
		        "SELECT relrewrite FROM pg_class WHERE relname = 'o_data';")[0]
		    [0], 0)

		# Redo the ALTER now that the node is back
		node.safe_psql("ALTER TABLE o_data ALTER COLUMN n TYPE bigint;")
		node.safe_psql("INSERT INTO o_data VALUES (100, 100, 'after');")

		# The slot must still work; only the post-recovery insert is new
		with node.connect() as con:
			self.assertListEqual(self.peek_inserts(con, only_local=False), [
			    "table public.o_data: INSERT: id[integer]:100 n[bigint]:100 data[text]:'after'"
			])

	def setup_rewrite_crash_subscription(self, publisher, subscriber):
		"""Set up pub/sub with o_data table and 10 initial rows."""
		setup_sql = "CREATE EXTENSION IF NOT EXISTS orioledb;"
		publisher.safe_psql(setup_sql)
		subscriber.safe_psql(setup_sql)

		pub = publisher.publish('test_pub')
		sub = subscriber.subscribe(pub, 'test_sub')
		wait_ready(subscriber)

		create_sql = """
			CREATE TABLE o_data(id int primary key, n int, data text)
				USING orioledb;
		"""
		publisher.safe_psql(create_sql)
		subscriber.safe_psql(create_sql)
		sub.refresh()
		wait_ready(subscriber)

		publisher.safe_psql("""
			INSERT INTO o_data
				SELECT g, g, 'row' || g FROM generate_series(1, 10) g;
		""")
		sub.catchup()
		return sub

	def test_rewrite_crash_after_commit_subscription(self):
		"""
		Publisher crashes right after a committed ALTER that rewrites the
		table.  After recovery the subscriber must catch up and have the
		correct data, including a row inserted after the restart.
		"""
		with self.node as publisher:
			publisher.start()

			subscriber = self.getSubscriber()
			with subscriber.start() as subscriber:
				sub = self.setup_rewrite_crash_subscription(
				    publisher, subscriber)

				alter_sql = "ALTER TABLE o_data ALTER COLUMN n TYPE bigint;"
				publisher.safe_psql(alter_sql)
				subscriber.safe_psql(alter_sql)

				publisher.stop(['-m', 'immediate'])
				publisher.start()

				publisher.safe_psql(
				    "INSERT INTO o_data VALUES (100, 100, 'after');")
				sub.catchup()

				self.assertListEqual(
				    subscriber.execute(
				        'SELECT id, n, md5(data) FROM o_data ORDER BY id'),
				    publisher.execute(
				        'SELECT id, n, md5(data) FROM o_data ORDER BY id'))

	def test_rewrite_crash_mid_rewrite_subscription(self):
		"""
		Crash the publisher mid-rewrite (uncommitted ALTER) using a
		stopevent, restart, redo the ALTER, and verify the subscriber
		converges.
		"""
		with self.node as publisher:
			publisher.append_conf('postgresql.conf',
			                      "orioledb.enable_stopevents = true\n")
			publisher.start()

			subscriber = self.getSubscriber()
			with subscriber.start() as subscriber:
				sub = self.setup_rewrite_crash_subscription(
				    publisher, subscriber)
				publisher.safe_psql("CHECKPOINT;")

				con1 = publisher.connect()
				con2 = publisher.connect()
				con2_pid = con2.pid

				con1.execute(
				    "SELECT pg_stopevent_set('index_insert', 'true');")

				t = ThreadQueryExecutor(
				    con2, "ALTER TABLE o_data ALTER COLUMN n TYPE bigint;")
				t.start()
				wait_stopevent(publisher, con2_pid)

				publisher.stop(['-m', 'immediate'])
				try:
					t.join()
				except Exception:
					pass

				publisher.start()

				# relrewrite must be clean
				self.assertEqual(
				    publisher.execute("SELECT relrewrite FROM pg_class"
				                      " WHERE relname = 'o_data';")[0][0], 0)

				# Redo ALTER on publisher and subscriber
				alter_sql = "ALTER TABLE o_data ALTER COLUMN n TYPE bigint;"
				publisher.safe_psql(alter_sql)
				subscriber.safe_psql(alter_sql)

				publisher.safe_psql(
				    "INSERT INTO o_data VALUES (100, 100, 'after');")
				sub.catchup()

				self.assertListEqual(
				    subscriber.execute(
				        'SELECT id, n, md5(data) FROM o_data ORDER BY id'),
				    publisher.execute(
				        'SELECT id, n, md5(data) FROM o_data ORDER BY id'))

	def test_logical_subscription_toast_multi_insert(self):
		"""COPY of multiple rows with TOAST values via multi-insert.

		Exercises per-slot TOAST WAL ordering: each row's TOAST chunks
		must precede its PK record so that ReorderBufferToastAppendChunk
		sees sequential chunk_seq per chunk_id.  Grouped WAL (all PK
		records then all TOAST records) causes chunk_id collisions when
		multiple rows toast the same attribute.

		Covers two TOAST columns per row and a value large enough to
		exceed O_TOAST_MULTI_MAX_CHUNKS (128) chunks on its own,
		crossing a sub-batch boundary.
		"""
		with self.node as publisher:
			publisher.start()

			subscriber = self.getSubscriber()

			with subscriber.start() as subscriber:
				gen_string = """
					CREATE OR REPLACE FUNCTION generate_string(
						seed integer, length integer
					) RETURNS text AS $$
						SELECT substr(string_agg(
							substr(encode(sha256(
								seed::text::bytea || '_' || i::text::bytea
							), 'hex'), 1, 21),
						''), 1, length)
						FROM generate_series(1, (length + 20) / 21) i;
					$$ LANGUAGE SQL IMMUTABLE;
				"""
				create_sql = """
					CREATE EXTENSION IF NOT EXISTS orioledb;
					CREATE TABLE o_toast_multi (
						id integer PRIMARY KEY,
						body text,
						body2 text
					) USING orioledb;
				"""
				publisher.safe_psql(gen_string + create_sql)
				subscriber.safe_psql(create_sql)

				pub = publisher.publish('test_pub', tables=['o_toast_multi'])
				sub = subscriber.subscribe(pub, 'test_sub')
				wait_ready(subscriber)

				csvpath = os.path.join(publisher.base_dir, 'toast_multi.csv')
				publisher.safe_psql("""
					COPY (
						SELECT i,
							   generate_string(i, CASE WHEN i = 5
								   THEN 400000 ELSE 10000 END),
							   generate_string(i + 100, 10000)
						FROM generate_series(1, 5) i
					) TO '%s';
					COPY o_toast_multi FROM '%s';
				""" % (csvpath, csvpath))

				check_query = """
					SELECT id, md5(body), md5(body2)
					FROM o_toast_multi ORDER BY id
				"""
				expected = publisher.execute(check_query)

				sub.catchup()
				subscriber.poll_query_until(
				    "SELECT orioledb_recovery_synchronized();", expected=True)

				self.assertListEqual(subscriber.execute(check_query), expected)
