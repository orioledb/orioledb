#!/usr/bin/env python3
# coding: utf-8

import subprocess

from .base_test import BaseTest
from testgres.exceptions import QueryException


class DDLTest(BaseTest):

	def test_first_null_field_in_recovery(self):

		node = self.node
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;

			CREATE TABLE o_test_1(
				val_1 int,
				val_2 int PRIMARY KEY
			)USING orioledb;

			INSERT INTO o_test_1(val_1, val_2) VALUES (1, 10);

			INSERT INTO o_test_1 (val_2) VALUES (5);
		""")

		self.assertEqual([(None, 5), (1, 10)], node.execute("TABLE o_test_1"))
		node.stop(['-m', 'immediate'])

		node.start()
		self.assertEqual([(None, 5), (1, 10)], node.execute("TABLE o_test_1"))
		node.stop()

	def test_update_default_to_null_same_trx(self):
		with self.node as node:
			node.start()
			node.safe_psql("CREATE EXTENSION orioledb;")
			with node.connect() as con:
				con.execute("CREATE TABLE o_test () USING orioledb;")
				con.execute("INSERT INTO o_test DEFAULT VALUES;")
				con.execute("""
					ALTER TABLE o_test ADD COLUMN val_1 int DEFAULT 1;
				""")
				con.execute("""
					CREATE INDEX ON o_test (val_1);
				""")
				self.assertEqual([(1, )],
				                 con.execute("""
									 SET LOCAL enable_seqscan = false;
									 SELECT * FROM o_test;
								 """))
				con.execute("""
					UPDATE o_test SET val_1 = NULL;
				""")
				con.execute("""
					SELECT * FROM o_test WHERE val_1 IS NULL;
				""")
				self.assertEqual([(None, )],
				                 con.execute("""
									 SELECT * FROM o_test WHERE val_1 IS NULL;
								 """))
			node.stop()

	def test_cached_custom_path(self):
		with self.node as node:
			node.append_conf(filename='postgresql.conf',
			                 default_table_access_method='orioledb')
			node.start()

			node.safe_psql("""CREATE EXTENSION orioledb;""")
			pgbench = node.pgbench(options=["-i", "-s", "1"],
			                       stdout=subprocess.DEVNULL,
			                       stderr=subprocess.DEVNULL)
			self.assertEqual(pgbench.wait(), 0)
			node.stop()
			node.start()
			with node.connect() as con:
				con.execute("""
					PREPARE P0_5 AS UPDATE pgbench_accounts
						SET abalance = abalance + $1 WHERE aid = $2;
				""")
				con.commit()
				con.execute("EXECUTE P0_5('2763', '76750');")
				con.execute("EXECUTE P0_5('-3338', '97628');")
				con.execute("EXECUTE P0_5('-3064', '59049');")
				con.execute("EXECUTE P0_5('586', '12143');")
				con.execute("EXECUTE P0_5('-1653', '13061');")
				con.execute("EXECUTE P0_5('-2841', '93929');")
				con.commit()
				con.execute("EXECUTE P0_5('3165', '17463');")

	def test_sys_attrs(self):
		node = self.node
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE o_test_1 (val_1 int)USING orioledb;
			INSERT INTO o_test_1 VALUES (1);
		""")
		tableoid = node.execute("SELECT 'o_test_1'::regclass::oid;")[0][0]
		self.assertEqual(
		    node.execute("SELECT ctid, * FROM o_test_1;")[0], ('(0,1)', 1))
		self.assertEqual(
		    node.execute("SELECT tableoid, * FROM o_test_1;")[0],
		    (tableoid, 1))
		error_fields = ["xmin", "xmax", "cmin", "cmax"]
		for field in error_fields:
			with self.assertRaises(QueryException) as e:
				node.safe_psql(f"SELECT {field}, * FROM o_test_1;")
			self.assertErrorMessageEquals(e, (f"orioledb tuples do not have "
			                                  f"system attribute: {field}"))

	def test_non_trx_recreate_expr_index(self):

		node = self.node
		node.start()

		con1 = node.connect()

		con1.begin()

		con1.execute("""
			CREATE EXTENSION IF NOT EXISTS orioledb;

			CREATE TABLE o_test_1 (
				val_1 int
			) USING orioledb;

			CREATE INDEX ind_1 ON o_test_1 ((val_1::text COLLATE "C"));

			ALTER INDEX ind_1 ALTER COLUMN 1 SET STATISTICS 100;
		""")

		con1.commit()

		con1.begin()
		con1.commit()

	def test_non_trx_recreate_partial_index(self):

		node = self.node
		node.start()

		con1 = node.connect()

		con1.begin()

		con1.execute("""

			CREATE EXTENSION IF NOT EXISTS orioledb;

			CREATE TABLE o_test_1 (
				val_1 int
			) USING orioledb;

			CREATE INDEX ind_1 ON o_test_1 (val_1) WHERE (val_1::text > 'a');

			ALTER INDEX ind_1 SET (fillfactor=40);
		""")

		con1.commit()

		con1.begin()
		con1.commit()

	def test_shared_root_info_not_using_undo(self):
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;

			CREATE TABLE test (
				id integer
			) USING orioledb;
		""")

		con1 = node.connect()

		con1.begin()

		con1.execute("""
			INSERT INTO test(id) VALUES (1);
		""")

		relfilenode = con1.execute("""
			SELECT relfilenode from pg_class WHERE oid = 'test'::regclass::oid;
		""")[0][0]

		self.assertEqual(
		    con1.execute(f"""
			SELECT r->'tupHdr'->'deleted'
				FROM orioledb_sys_tree_rows(1) r
					WHERE (r->'key'->'relnode')::int = {relfilenode};
		""")[0][0], False)

		con1.execute("""
			DROP TABLE test;
		""")

		self.assertEqual(
		    con1.execute(f"""
			SELECT r->'tupHdr'->'deleted'
				FROM orioledb_sys_tree_rows(1) r
					WHERE (r->'key'->'relnode')::int = {relfilenode};
		""")[0][0], False)

		con1.commit()

		self.assertEqual(
		    con1.execute(f"""
			SELECT COUNT(*) FROM orioledb_sys_tree_rows(1) r;
		""")[0][0], 0)

	def test_drop_index_concurrently_statement_timeout(self):
		"""
		DROP INDEX CONCURRENTLY keeps only ShareUpdateExclusiveLock, so
		during commit stage interrupts are switched off, so statement_timeout
		was never processed and the backend waited for the reader instead of
		failing.
		"""
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;

			CREATE TABLE o_test_drop_index (
				val_1 int PRIMARY KEY,
				val_2 int
			) USING orioledb;

			INSERT INTO o_test_drop_index
				SELECT v, v FROM generate_series(1, 100) v;

			CREATE INDEX o_test_drop_index_ix ON o_test_drop_index (val_2);
		""")

		reader = node.connect()
		dropper = node.connect(autocommit=True)
		try:
			reader.execute("SET idle_in_transaction_session_timeout = '30s';")
			reader.execute("SELECT * FROM o_test_drop_index LIMIT 1;")

			# Here we should catch an error by timeout, because the transaction
			# holds locks.
			dropper.execute("SET statement_timeout = '1s';")
			with self.assertRaises(Exception) as e:
				dropper.execute("""
					DROP INDEX CONCURRENTLY o_test_drop_index_ix;
				""")
			self.assertIn("canceling statement due to statement timeout",
			              str(e.exception))

			# The failed drop left the index in place and valid.
			self.assertEqual([(True, )],
			                 dropper.execute("""
								 SELECT indisvalid FROM pg_index
									 WHERE indexrelid =
										   'o_test_drop_index_ix'::regclass;
							 """))

			# Nobody reads the table anymore, so the drop goes through.
			reader.rollback()
			dropper.execute("SET statement_timeout = 0;")
			dropper.execute("""
				DROP INDEX CONCURRENTLY o_test_drop_index_ix;
			""")
			self.assertEqual([(0, )],
			                 dropper.execute("""
								 SELECT count(*) FROM pg_class
									 WHERE relname = 'o_test_drop_index_ix';
							 """))
		finally:
			reader.close()
			dropper.close()

		node.stop()

	def test_rewrite_keeps_index_order(self):
		"""
		A rewriting ALTER TABLE keeps the order of the table's indices, on the
		primary and on a replica.  PostgreSQL re-creates the indices of the
		altered column in the physical order of their pg_depend rows, so the
		OIDs it gives them must not matter.
		"""
		node = self.node
		node.append_conf('postgresql.conf', "autovacuum = off\n")
		node.start()
		node.safe_psql("CREATE EXTENSION orioledb;")
		replica = self.getReplica()
		replica.start()

		def index_names(n, table):
			out = n.execute(
			    f"SELECT orioledb_tbl_indices('{table}'::regclass);")[0][0]
			return [
			    line.split()[1] for line in out.split('\n')
			    if line.startswith('Index ')
			]

		def by_depend(con, table):
			# the order PostgreSQL finds the indices that depend on val_4
			return [
			    row[0] for row in con.execute(f"""
				SELECT objid::regclass::text FROM pg_depend
				WHERE classid = 'pg_class'::regclass AND
					  refobjid = '{table}'::regclass AND refobjsubid = 4
				ORDER BY ctid;
			""")
			]

		def by_oid(con, table):
			return [
			    row[0] for row in con.execute(f"""
				SELECT indexrelid::regclass::text AS name FROM pg_index
				WHERE indrelid = '{table}'::regclass AND NOT indisprimary
				ORDER BY indexrelid;
			""")
			]

		for move in (False, True):
			table = f"o_test_order_{int(move)}"
			ix1, ix2, ix3 = (f"{table}_ix{i}" for i in (1, 2, 3))
			con = node.connect(autocommit=True)
			con.execute(f"""
				CREATE TABLE {table} (
					val_1 int PRIMARY KEY,
					val_2 int,
					val_3 int,
					val_4 int
				) USING orioledb;
				CREATE INDEX {ix1} ON {table}(val_4);
				CREATE INDEX {ix2} ON {table}(val_3, val_4);
				CREATE INDEX {ix3} ON {table}(val_2);
				INSERT INTO {table}
					SELECT v, v * 10, v * 100, v * 1000
					FROM generate_series(1, 5) v;
			""")
			self.assertEqual([ix1, ix2], by_depend(con, table))
			if move:
				# put the pg_depend rows of ix1 behind those of ix2
				con.execute("SET allow_system_table_mods = on;")
				for _ in range(20):
					con.execute(f"""
						CREATE TEMP TABLE d AS SELECT * FROM pg_depend
							WHERE objid = '{ix1}'::regclass;
						DELETE FROM pg_depend
							WHERE objid = '{ix1}'::regclass;
						INSERT INTO pg_depend SELECT * FROM d;
						DROP TABLE d;
					""")
					if by_depend(con, table) == [ix2, ix1]:
						break
				self.assertEqual([ix2, ix1], by_depend(con, table))
			recreated = by_depend(con, table)

			con.execute(f"ALTER TABLE {table} ALTER val_4 TYPE bigint;")

			# the OIDs follow pg_depend, the indices of the table do not
			self.assertEqual([ix3] + recreated, by_oid(con, table))
			expected = [f"{table}_pkey", ix1, ix2, ix3]
			self.assertEqual(expected, index_names(node, table))
			con.close()

			self.catchup_orioledb(replica)
			self.assertEqual(expected, index_names(replica, table))
			for n in (node, replica):
				with n.connect() as c:
					c.execute("SET enable_seqscan = off;")
					self.assertEqual([(v * 1000, ) for v in range(1, 6)],
					                 c.execute(f"""
						SELECT val_4 FROM {table} ORDER BY val_4;
					"""))
					self.assertEqual([(v * 100, v * 1000)
					                  for v in range(1, 6)],
					                 c.execute(f"""
						SELECT val_3, val_4 FROM {table} ORDER BY val_3;
					"""))
					self.assertEqual([(v * 10, ) for v in range(1, 6)],
					                 c.execute(f"""
						SELECT val_2 FROM {table} ORDER BY val_2;
					"""))

		replica.stop()
		node.stop()
