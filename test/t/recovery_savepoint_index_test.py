#!/usr/bin/env python3
# coding: utf-8

from .base_test import BaseTest


class RecoverySavepointIndexTest(BaseTest):

	def _check_scans(self, node, query_a, expected):
		with node.connect() as con:
			con.execute(
			    "SET enable_seqscan = off; SET enable_bitmapscan = off;")
			self.assertEqual(
			    expected,
			    con.execute(
			        f"SELECT id, a FROM o_test WHERE {query_a} ORDER BY id;"))

			con.execute(
			    "SET enable_seqscan = off; SET enable_indexonlyscan = off; SET enable_bitmapscan = off;"
			)
			self.assertEqual(
			    expected,
			    con.execute(
			        f"SELECT id, a FROM o_test WHERE {query_a} ORDER BY id;"))

			con.execute(
			    "SET enable_seqscan = on; SET enable_indexscan = off; "
			    "SET enable_indexonlyscan = off; SET enable_bitmapscan = off;")
			self.assertEqual(
			    expected,
			    con.execute(
			        f"SELECT id, a FROM o_test WHERE {query_a} ORDER BY id;"))

	def test_crash_recovery_savepoint_secondary_index(self):
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE o_test (id int PRIMARY KEY, a int) USING orioledb;
			CREATE INDEX o_test_a_idx ON o_test (a);
			INSERT INTO o_test SELECT i, i FROM generate_series(1, 300) i;
			CHECKPOINT;
		""")

		with node.connect() as con:
			con.execute("BEGIN;")
			# Case 1: UPDATE before savepoint, UPDATE under savepoint, ROLLBACK TO
			con.execute("UPDATE o_test SET a = 1007 WHERE id = 50;")
			# Case 2: UPDATE before savepoint, DELETE under savepoint, ROLLBACK TO
			con.execute("UPDATE o_test SET a = 1008 WHERE id = 51;")
			# Case 3: INSERT before savepoint, UPDATE under savepoint, ROLLBACK TO
			con.execute("INSERT INTO o_test VALUES (500, 1009);")
			# Case 4: DELETE before savepoint, re-INSERT under savepoint, ROLLBACK TO
			con.execute("DELETE FROM o_test WHERE id = 52;")
			# Case 5: Nested savepoints
			con.execute("UPDATE o_test SET a = 1010 WHERE id = 53;")

			con.execute("SAVEPOINT s1;")
			con.execute("UPDATE o_test SET a = a + 1 WHERE id = 50;")
			con.execute("UPDATE o_test SET a = a + 2 WHERE id = 50;")
			con.execute("DELETE FROM o_test WHERE id = 51;")
			con.execute("UPDATE o_test SET a = 2009 WHERE id = 500;")
			con.execute("INSERT INTO o_test VALUES (52, 52);")
			con.execute("UPDATE o_test SET a = 2010 WHERE id = 53;")
			con.execute("SAVEPOINT s2;")
			con.execute("UPDATE o_test SET a = 3010 WHERE id = 53;")
			con.execute("ROLLBACK TO s2;")
			con.execute("ROLLBACK TO s1;")

			# Case 6: Modify only under rolled-back savepoint
			con.execute("SAVEPOINT s3;")
			con.execute("UPDATE o_test SET a = 4054 WHERE id = 54;")
			con.execute("ROLLBACK TO s3;")
			con.commit()

		node.stop(['-m', 'immediate'])
		node.start()

		self._check_scans(node, "a = 1007", [(50, 1007)])
		self._check_scans(node, "a = 50", [])
		self._check_scans(node, "a = 1008", [(51, 1008)])
		self._check_scans(node, "a = 51", [])
		self._check_scans(node, "a = 1009", [(500, 1009)])
		self._check_scans(node, "a = 2009", [])
		self._check_scans(node, "a = 52", [])
		self._check_scans(node, "a = 1010", [(53, 1010)])
		self._check_scans(node, "a = 54", [(54, 54)])
		self._check_scans(node, "a = 4054", [])
		self.assertEqual(
		    [(True, )],
		    node.execute(
		        "SELECT orioledb_tbl_check('o_test'::regclass, true);"))
		node.stop()

	def test_checkpoint_around_savepoint(self):
		"""
		The change made before the savepoint comes from the checkpoint image,
		and the one after it is the first change its recovery worker gets.

		"Unflushed" means that the SAVEPOINT isn't in WAL yet when the
		checkpoint starts.  The flushed case is a known bug, see #1887.
		"""
		node = self.node
		node.start()
		node.safe_psql("CREATE EXTENSION IF NOT EXISTS orioledb;")

		update = "UPDATE o_test SET a = 1008 WHERE id = 51;"
		delete = "DELETE FROM o_test WHERE id = 51;"
		flush = "SELECT orioledb_flush_local_wal();"
		updated = (("a = 1008", [(51, 1008)]), ("a = 51", []))
		for name, steps, expected in (
		    ("checkpoint before savepoint",
		     (update, flush, "CHECKPOINT;", "SAVEPOINT s1;", delete,
		      "ROLLBACK TO s1;"), updated),
		    ("checkpoint after unflushed savepoint",
		     (update, "SAVEPOINT s1;", "CHECKPOINT;", delete,
		      "ROLLBACK TO s1;"), updated),
		    ("nested savepoints",
		     (update, flush, "CHECKPOINT;", "SAVEPOINT s1;", "SAVEPOINT s2;",
		      delete, "ROLLBACK TO s1;"), updated),
		    ("insert of a deleted row",
		     (delete, flush, "CHECKPOINT;", "SAVEPOINT s1;",
		      "INSERT INTO o_test VALUES (51, 51);", "ROLLBACK TO s1;"),
		     (("a = 51", []), )),
		):
			with self.subTest(name):
				node.safe_psql("""
					DROP TABLE IF EXISTS o_test;
					CREATE TABLE o_test (id int PRIMARY KEY, a int)
						USING orioledb;
					CREATE INDEX o_test_a_idx ON o_test (a);
					INSERT INTO o_test SELECT i, i FROM generate_series(1, 300) i;
					CHECKPOINT;
				""")
				with node.connect() as con:
					con.execute("BEGIN;")
					for step in steps:
						if step == "CHECKPOINT;":
							node.safe_psql(step)
						else:
							con.execute(step)
					con.commit()

				node.stop(['-m', 'immediate'])
				node.start()

				for query_a, rows in expected:
					self._check_scans(node, query_a, rows)
				self.assertEqual(
				    [(True, )],
				    node.execute(
				        "SELECT orioledb_tbl_check('o_test'::regclass, true);")
				)
		node.stop()

	def test_standby_savepoint_secondary_index(self):
		node = self.node
		node.start()
		replica = self.getReplica()
		replica.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE o_test (id int PRIMARY KEY, a int) USING orioledb;
			CREATE INDEX o_test_a_idx ON o_test (a);
			INSERT INTO o_test SELECT i, i FROM generate_series(1, 300) i;
		""")

		with node.connect() as con:
			con.execute("BEGIN;")
			con.execute("UPDATE o_test SET a = 1007 WHERE id = 50;")
			con.execute("UPDATE o_test SET a = 1008 WHERE id = 51;")
			con.execute("DELETE FROM o_test WHERE id = 52;")
			con.execute("SAVEPOINT s;")
			con.execute("UPDATE o_test SET a = a + 1 WHERE id = 50;")
			con.execute("DELETE FROM o_test WHERE id = 51;")
			con.execute("INSERT INTO o_test VALUES (52, 52);")
			con.execute("ROLLBACK TO s;")
			con.commit()

		self.catchup_orioledb(replica)

		for n in (node, replica):
			self._check_scans(n, "a = 1007", [(50, 1007)])
			self._check_scans(n, "a = 50", [])
			self._check_scans(n, "a = 1008", [(51, 1008)])
			self._check_scans(n, "a = 52", [])

		replica.stop()
		node.stop()
