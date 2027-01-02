#!/usr/bin/env python3
# coding: utf-8

from .base_test import BaseTest
from .base_test import ThreadQueryExecutor
from .base_test import wait_stopevent


class IncludeIndicesTest(BaseTest):

	def test_include_index_recovery(self):
		node = self.node
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE o_test_include_box (
				val_1 int,
				val_4 box
			) USING orioledb;

			CREATE UNIQUE INDEX o_test_include_box_ix1
				ON o_test_include_box (val_1) INCLUDE (val_4);

			INSERT INTO o_test_include_box
				SELECT 1 * 10 ^ v, box(point(2 * 10 ^ v, 3 * 10 ^ v),
									   point(4 * 10 ^ v, 5 * 10 ^ v))
					FROM generate_series(0, 5) v;
		""")

		plan = node.execute("""
			EXPLAIN (COSTS OFF, FORMAT JSON)
				SELECT * FROM o_test_include_box ORDER BY val_1;
		""")[0][0][0]["Plan"]
		# The scan runs inside o_scan; index-only-ness is its subtype now.
		self.assertEqual('Custom Scan', plan["Node Type"])
		self.assertEqual('Index Only Scan', plan["Custom Scan Subtype"])
		self.assertEqual('o_test_include_box_ix1', plan['Index Name'])
		self.assertEqual(
		    [(1, '(4,5),(2,3)'), (10, '(40,50),(20,30)'),
		     (100, '(400,500),(200,300)'), (1000, '(4000,5000),(2000,3000)'),
		     (10000, '(40000,50000),(20000,30000)'),
		     (100000, '(400000,500000),(200000,300000)')],
		    node.execute("SELECT * FROM o_test_include_box ORDER BY val_1"))

		node.stop(['-m', 'immediate'])

		node.start()

		plan = node.execute("""
			EXPLAIN (COSTS OFF, FORMAT JSON)
				SELECT * FROM o_test_include_box ORDER BY val_1;
		""")[0][0][0]["Plan"]
		# The scan runs inside o_scan; index-only-ness is its subtype now.
		self.assertEqual('Custom Scan', plan["Node Type"])
		self.assertEqual('Index Only Scan', plan["Custom Scan Subtype"])
		self.assertEqual('o_test_include_box_ix1', plan['Index Name'])
		self.assertEqual(
		    [(1, '(4,5),(2,3)'), (10, '(40,50),(20,30)'),
		     (100, '(400,500),(200,300)'), (1000, '(4000,5000),(2000,3000)'),
		     (10000, '(40000,50000),(20000,30000)'),
		     (100000, '(400000,500000),(200000,300000)')],
		    node.execute("SELECT * FROM o_test_include_box ORDER BY val_1"))

		node.safe_psql("""
			TRUNCATE o_test_include_box;

			INSERT INTO o_test_include_box
				SELECT (v + 1), box(point(2 * (v + 1), 3 * (v + 1)),
							  point(4 * (v + 1), 5 * (v + 1)))
					FROM generate_series(0, 3) v;
		""")

		self.assertEqual(
		    [(1, '(4,5),(2,3)'), (2, '(8,10),(4,6)'), (3, '(12,15),(6,9)'),
		     (4, '(16,20),(8,12)')],
		    node.execute("SELECT * FROM o_test_include_box ORDER BY val_1"))

		node.stop(['-m', 'immediate'])

		node.start()

		self.assertEqual(
		    [(1, '(4,5),(2,3)'), (2, '(8,10),(4,6)'), (3, '(12,15),(6,9)'),
		     (4, '(16,20),(8,12)')],
		    node.execute("SELECT * FROM o_test_include_box ORDER BY val_1"))

		node.safe_psql("""
			DROP INDEX o_test_include_box_ix1;
		""")

		plan = node.execute("""
			EXPLAIN (COSTS OFF, FORMAT JSON)
				SELECT * FROM o_test_include_box ORDER BY val_1;
		""")[0][0][0]["Plan"]
		self.assertNotEqual('Index Only Scan',
		                    plan.get("Custom Scan Subtype", plan["Node Type"]))
		self.assertEqual(
		    [(1, '(4,5),(2,3)'), (2, '(8,10),(4,6)'), (3, '(12,15),(6,9)'),
		     (4, '(16,20),(8,12)')],
		    node.execute("SELECT * FROM o_test_include_box ORDER BY val_1"))

		node.stop(['-m', 'immediate'])

		node.start()

		plan = node.execute("""
			EXPLAIN (COSTS OFF, FORMAT JSON)
				SELECT * FROM o_test_include_box ORDER BY val_1;
		""")[0][0][0]["Plan"]
		self.assertNotEqual('Index Only Scan',
		                    plan.get("Custom Scan Subtype", plan["Node Type"]))
		self.assertEqual(
		    [(1, '(4,5),(2,3)'), (2, '(8,10),(4,6)'), (3, '(12,15),(6,9)'),
		     (4, '(16,20),(8,12)')],
		    node.execute("SELECT * FROM o_test_include_box ORDER BY val_1"))
		node.stop()

	def test_include_index_replication(self):
		with self.node as master:
			master.start()
			with self.getReplica().start() as replica:
				master.safe_psql("""CREATE EXTENSION orioledb;""")
				master.safe_psql("""
					CREATE TABLE o_test_expr_include_index(
						val_1 text NOT NULL,
						val_2 text
					)USING orioledb;

					CREATE UNIQUE INDEX o_test_expr_include_index_ix1
						ON o_test_expr_include_index(lower(val_1))
							INCLUDE (val_2);

					INSERT INTO o_test_expr_include_index(val_1, val_2)
						SELECT (v%4*10+v)::text, (v * 10)::text
							FROM generate_series(1, 10) v;
				""")

				plan = master.execute("""
					SET LOCAL enable_seqscan = off;
					EXPLAIN (COSTS OFF, FORMAT JSON)
						SELECT * FROM o_test_expr_include_index
							ORDER BY lower(val_1);
				""")[0][0][0]["Plan"]
				if plan["Node Type"] == 'Result':
					plan = plan['Plans'][0]
				self.assertEqual('Custom Scan', plan["Node Type"])
				self.assertEqual('Index Scan', plan["Custom Scan Subtype"])
				self.assertEqual('o_test_expr_include_index_ix1',
				                 plan['Index Name'])
				self.assertEqual([('11', '10'), ('15', '50'), ('19', '90'),
				                  ('22', '20'), ('26', '60'), ('30', '100'),
				                  ('33', '30'), ('37', '70'), ('4', '40'),
				                  ('8', '80')],
				                 master.execute("""
						SET LOCAL enable_seqscan = off;
						SELECT * FROM o_test_expr_include_index
							ORDER BY lower(val_1);
					"""))

				self.catchup_orioledb(replica)

				plan = replica.execute("""
					SET LOCAL enable_seqscan = off;
					EXPLAIN (COSTS OFF, FORMAT JSON)
						SELECT * FROM o_test_expr_include_index
							ORDER BY lower(val_1);
				""")[0][0][0]["Plan"]
				if plan["Node Type"] == 'Result':
					plan = plan['Plans'][0]
				self.assertEqual('Custom Scan', plan["Node Type"])
				self.assertEqual('Index Scan', plan["Custom Scan Subtype"])
				self.assertEqual('o_test_expr_include_index_ix1',
				                 plan['Index Name'])
				self.assertEqual([('11', '10'), ('15', '50'), ('19', '90'),
				                  ('22', '20'), ('26', '60'), ('30', '100'),
				                  ('33', '30'), ('37', '70'), ('4', '40'),
				                  ('8', '80')],
				                 replica.execute("""
						SET LOCAL enable_seqscan = off;
						SELECT * FROM o_test_expr_include_index
							ORDER BY lower(val_1);
					"""))

				master.safe_psql("""
					TRUNCATE o_test_expr_include_index;
				""")

				self.assertEqual([],
				                 master.execute("""
						SELECT * FROM o_test_expr_include_index
							ORDER BY lower(val_1);
					"""))

				self.catchup_orioledb(replica)

				self.assertEqual([],
				                 replica.execute("""
						SELECT * FROM o_test_expr_include_index
							ORDER BY lower(val_1);
					"""))

				master.safe_psql("""
					INSERT INTO o_test_expr_include_index(val_1, val_2)
						SELECT (v%2*10+v)::text, (v*10+v%3)::text
							FROM generate_series(1, 7) v;
				""")

				self.assertEqual([('11', '11'), ('13', '30'), ('15', '52'),
				                  ('17', '71'), ('2', '22'), ('4', '41'),
				                  ('6', '60')],
				                 master.execute("""
						SELECT * FROM o_test_expr_include_index
							ORDER BY lower(val_1);
					"""))

				self.catchup_orioledb(replica)

				self.assertEqual([('11', '11'), ('13', '30'), ('15', '52'),
				                  ('17', '71'), ('2', '22'), ('4', '41'),
				                  ('6', '60')],
				                 replica.execute("""
						SELECT * FROM o_test_expr_include_index
							ORDER BY lower(val_1);
					"""))

				master.safe_psql("""
					DROP INDEX o_test_expr_include_index_ix1;
				""")

				plan = master.execute("""
					SET LOCAL enable_seqscan = off;
					EXPLAIN (COSTS OFF, FORMAT JSON)
						SELECT * FROM o_test_expr_include_index
							ORDER BY lower(val_1);
				""")[0][0][0]["Plan"]
				if plan["Node Type"] == 'Result':
					plan = plan['Plans'][0]
				self.assertNotEqual('Index Scan', plan["Node Type"])
				self.assertEqual([('11', '11'), ('13', '30'), ('15', '52'),
				                  ('17', '71'), ('2', '22'), ('4', '41'),
				                  ('6', '60')],
				                 master.execute("""
						SELECT * FROM o_test_expr_include_index
							ORDER BY lower(val_1);
					"""))

				self.catchup_orioledb(replica)

				plan = replica.execute("""
					SET LOCAL enable_seqscan = off;
					EXPLAIN (COSTS OFF, FORMAT JSON)
						SELECT * FROM o_test_expr_include_index
							ORDER BY lower(val_1);
				""")[0][0][0]["Plan"]
				if plan["Node Type"] == 'Result':
					plan = plan['Plans'][0]
				self.assertNotEqual('Index Scan', plan["Node Type"])
				self.assertEqual([('11', '11'), ('13', '30'), ('15', '52'),
				                  ('17', '71'), ('2', '22'), ('4', '41'),
				                  ('6', '60')],
				                 replica.execute("""
						SELECT * FROM o_test_expr_include_index
							ORDER BY lower(val_1);
					"""))

	def test_recovery_spread_idx_with_null(self):
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;

			CREATE TABLE o_test_1 (
				val_1 int,
				val_2 int,
				PRIMARY KEY (val_1) INCLUDE (val_2)
			) USING orioledb;

			INSERT INTO o_test_1 SELECT x * 5, NULL
				FROM generate_series(1,10) AS x;
		""")
		self.assertEqual([(5, None), (10, None), (15, None), (20, None),
		                  (25, None), (30, None), (35, None), (40, None),
		                  (45, None), (50, None)],
		                 node.execute("""
				SELECT * FROM o_test_1 ORDER BY val_1;
			"""))
		node.stop(['-m', 'immediate'])

		node.start()
		self.assertEqual([(5, None), (10, None), (15, None), (20, None),
		                  (25, None), (30, None), (35, None), (40, None),
		                  (45, None), (50, None)],
		                 node.execute("""
				SELECT * FROM o_test_1 ORDER BY val_1;
			"""))
		node.stop()

	def _assert_index_only_matches_seq(self, node, query, index_name):
		plan = node.execute(f"""
			SET LOCAL enable_seqscan = off;
			EXPLAIN (COSTS OFF, FORMAT JSON) {query};
		""")[0][0][0]["Plan"]
		if plan["Node Type"] == 'Sort':
			plan = plan['Plans'][0]
		self.assertEqual('Custom Scan', plan["Node Type"])
		self.assertEqual('Index Only Scan', plan["Custom Scan Subtype"])
		self.assertEqual(index_name, plan['Index Name'])

		via_idx = node.execute(f"""
			SET LOCAL enable_seqscan = off;
			SET LOCAL enable_indexonlyscan = on;
			{query};
		""")
		via_seq = node.execute(f"""
			SET LOCAL enable_seqscan = on;
			SET LOCAL enable_indexscan = off;
			SET LOCAL enable_indexonlyscan = off;
			SET LOCAL enable_bitmapscan = off;
			{query};
		""")
		self.assertEqual(via_seq, via_idx)
		return via_idx

	def test_include_update_recovery(self):
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE o_test_inc_upd (
				id int PRIMARY KEY,
				b text,
				d text,
				bx box
			) USING orioledb;
			INSERT INTO o_test_inc_upd
				SELECT i, 'b' || i, 'd' || i,
					   box(point(i, i), point(i + 1, i + 1))
				FROM generate_series(1, 200) i;
			CREATE INDEX o_test_inc_upd_b
				ON o_test_inc_upd (b) INCLUDE (d, bx);
			CHECKPOINT;
		""")

		# Updates modifying only INCLUDE columns (text, NULL, non-btree box,
		# multiple updates in one tx, and a rolled-back update).
		node.safe_psql("""
			UPDATE o_test_inc_upd SET d = 'x' || id WHERE id < 50;
			UPDATE o_test_inc_upd SET d = NULL WHERE id IN (1, 10);
			UPDATE o_test_inc_upd
				SET bx = box(point(id * 10, 0), point(id * 10 + 1, 1))
				WHERE id IN (2, 11);
			BEGIN;
			UPDATE o_test_inc_upd SET d = 'tmp' || id WHERE id = 3;
			UPDATE o_test_inc_upd SET d = 'final' || id WHERE id = 3;
			COMMIT;
			BEGIN;
			UPDATE o_test_inc_upd SET d = 'aborted' || id WHERE id = 4;
			ROLLBACK;
		""")

		query = ("SELECT id, b, d, bx FROM o_test_inc_upd "
		         "WHERE b < 'b12' ORDER BY 1")
		before = self._assert_index_only_matches_seq(node, query,
		                                             'o_test_inc_upd_b')

		node.stop(['-m', 'immediate'])
		node.start()

		after = self._assert_index_only_matches_seq(node, query,
		                                            'o_test_inc_upd_b')
		self.assertEqual(before, after)
		self.assertTrue(
		    node.execute(
		        "SELECT orioledb_tbl_check('o_test_inc_upd'::regclass)")[0][0])
		node.stop()

	def test_include_update_replication(self):
		with self.node as master:
			master.start()
			with self.getReplica().start() as replica:
				master.safe_psql("""
					CREATE EXTENSION IF NOT EXISTS orioledb;
					CREATE TABLE o_test_inc_repl (
						id int PRIMARY KEY,
						b text,
						d text
					) USING orioledb;
					INSERT INTO o_test_inc_repl
						SELECT i, 'b' || i, 'd' || i
						FROM generate_series(1, 200) i;
					CREATE INDEX o_test_inc_repl_b
						ON o_test_inc_repl (b) INCLUDE (d);
				""")
				self.catchup_orioledb(replica)

				master.safe_psql("""
					UPDATE o_test_inc_repl SET d = 'x' || id WHERE id < 100;
					UPDATE o_test_inc_repl SET d = NULL WHERE id = 1;
					BEGIN;
					UPDATE o_test_inc_repl SET d = 'tmp' WHERE id = 10;
					UPDATE o_test_inc_repl SET d = 'y10' WHERE id = 10;
					COMMIT;
					BEGIN;
					UPDATE o_test_inc_repl SET d = 'aborted' WHERE id = 11;
					ROLLBACK;
				""")
				self.catchup_orioledb(replica)

				query = ("SELECT id, b, d FROM o_test_inc_repl "
				         "WHERE b < 'b12' ORDER BY 1")
				on_master = self._assert_index_only_matches_seq(
				    master, query, 'o_test_inc_repl_b')
				on_replica = self._assert_index_only_matches_seq(
				    replica, query, 'o_test_inc_repl_b')
				self.assertEqual(on_master, on_replica)

	def test_include_update_pending_sk_recovery(self):
		node = self.node
		node.append_conf(
		    'postgresql.conf', "checkpoint_timeout = 1d\n"
		    "max_wal_size = 4GB\n"
		    "orioledb.enable_stopevents = true\n")
		node.start()
		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE o_test_inc_pending (
				id int PRIMARY KEY,
				b text,
				d text
			) USING orioledb;
			INSERT INTO o_test_inc_pending
				SELECT i, 'b' || i, 'd' || i
				FROM generate_series(1, 50) i;
			CREATE INDEX o_test_inc_pending_b
				ON o_test_inc_pending (b) INCLUDE (d);
			CHECKPOINT;
		""")

		con_ctl = node.connect()
		con_ctl.execute("SET application_name = 's_ctl';")
		con_upd = node.connect()
		con_upd.execute("SET application_name = 's_upd';")
		con_upd.commit()
		upd_pid = con_upd.execute("SELECT pg_backend_pid();")[0][0]
		con_upd.commit()

		con_ctl.execute("SELECT pg_stopevent_set('sk_modify_pending', "
		                "'$applicationName == \"s_upd\"');")

		t = ThreadQueryExecutor(
		    con_upd,
		    "BEGIN; UPDATE o_test_inc_pending SET d = 'x1' WHERE id = 1; COMMIT;"
		)
		t.start()
		wait_stopevent(node, upd_pid)

		con_ctl.execute("CHECKPOINT;")
		con_ctl.execute("SELECT pg_stopevent_reset('sk_modify_pending');")
		t.join()

		query = ("SELECT id, b, d FROM o_test_inc_pending "
		         "WHERE b = 'b1' ORDER BY 1")
		before = self._assert_index_only_matches_seq(node, query,
		                                             'o_test_inc_pending_b')
		self.assertEqual([(1, 'b1', 'x1')], before)

		con_ctl.close()
		con_upd.close()

		node.stop(['-m', 'immediate'])
		node.start()

		after = self._assert_index_only_matches_seq(node, query,
		                                            'o_test_inc_pending_b')
		self.assertEqual(before, after)
		self.assertTrue(
		    node.execute(
		        "SELECT orioledb_tbl_check('o_test_inc_pending'::regclass)")[0]
		    [0])
		node.stop()
