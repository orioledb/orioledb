#!/usr/bin/env python3
# coding: utf-8

import os

from .base_test import BaseTest
from .base_test import ThreadQueryExecutor
from .base_test import generate_string as gen_str
from .base_test import wait_checkpointer_stopevent

from testgres.exceptions import QueryException


class ToastIndexTest(BaseTest):

	def test_expression_index_on_toasted(self):
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		    "CREATE TABLE o_toast_expr (\n"
		    "	id integer PRIMARY KEY,\n"
		    "	data jsonb\n"
		    ") USING orioledb;\n")

		con = node.connect()

		con.execute("""
			INSERT INTO o_toast_expr
			SELECT i,
			       jsonb_build_object(
			           'type', 'item_' || i,
			           'payload', repeat('x', 4000)
			       )
			FROM generate_series(1, 10000) AS i;
		""")

		pid = int(con.execute("SELECT pg_backend_pid()")[0][0])

		# Warm-up build absorbs one-time costs (catalog cache,
		# expression compilation, page faults), so the measured
		# build reflects only the per-tuple memory behavior.
		con.execute(
		    "CREATE INDEX idx_warmup ON o_toast_expr ((data->>'type'));")
		con.execute("DROP INDEX idx_warmup;")

		rss_before = self.get_rss_kb(pid)

		con.execute("CREATE INDEX ON o_toast_expr ((data->>'type'));")

		rss_after = self.get_rss_kb(pid)
		rss_growth_kb = rss_after - rss_before

		print(f"RSS growth: {rss_growth_kb} KB "
		      f"({rss_before} -> {rss_after})")

		# Sanitizers inflate RSS with shadow memory, skip the check there.
		if not (os.environ.get('ASAN_OPTIONS')
		        or os.environ.get('USE_VALGRIND') == '1'):
			# 10k rows × ~4KB detoasted ≈ 40MB if leaked.
			# With the fix, per-tuple memory is reset each iteration,
			# so growth should stay well under 20MB.
			self.assertLess(
			    rss_growth_kb, 20 * 1024,
			    f"RSS grew by {rss_growth_kb} KB during "
			    f"expression index build, likely a memory leak")

		result = con.execute("""
			SET enable_seqscan = off;
			SELECT id FROM o_toast_expr
			WHERE data->>'type' = 'item_42';
		""")
		self.assertEqual(result[0][0], 42)

		con.close()
		node.stop()

	@staticmethod
	def get_rss_kb(pid):
		import subprocess
		out = subprocess.check_output(['ps', '-o', 'rss=', '-p',
		                               str(pid)]).decode().strip()
		return int(out)

	def init_table(self, stopEvents):
		node = self.node
		if stopEvents:
			node.append_conf('postgresql.conf',
			                 "orioledb.enable_stopevents = true\n")
		node.start()
		node.safe_psql(
		    'postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		    "CREATE TABLE IF NOT EXISTS o_toast_index (\n"
		    "	id integer PRIMARY KEY,\n"
		    "	v1 text,\n"
		    "	v2 text,\n"
		    "	v3 text\n"
		    ") USING orioledb;\n"
		    "CREATE INDEX o_toast_index_v1_idx ON o_toast_index(v1);\n"
		    "CREATE INDEX o_toast_index_v2_idx ON o_toast_index(v2);\n"
		    "CREATE INDEX o_toast_index_v3_idx ON o_toast_index(v3);\n")

		for i in range(0, 10):
			baseIndex = i * 3 + 1
			node.safe_psql(
			    "INSERT INTO o_toast_index VALUES (%d, '%s', '%s', '%s')" %
			    (i + 1, gen_str(2500, baseIndex), gen_str(
			        2500, baseIndex + 1), gen_str(2500, baseIndex + 2)))

	def do_update(self, con, j):
		for i in range(0, 10):
			baseIndex = j * 30 + i * 3 + 1
			con.execute(
			    "UPDATE o_toast_index SET v1 = '%s', v2 = '%s', v3 = '%s' WHERE id = %d"
			    % (gen_str(2500, baseIndex), gen_str(
			        2500, baseIndex + 1), gen_str(2500, baseIndex + 2), i + 1))

	def check_result(self, j):
		node = self.node
		con = node.connect()
		baseRs = con.execute("SELECT * FROM o_toast_index;")
		self.assertEqual(len(baseRs), 10)
		for row in baseRs:
			baseIndex = j * 30 + (row[0] - 1) * 3 + 1
			self.assertEqual(row[1], gen_str(2500, baseIndex))
			self.assertEqual(row[2], gen_str(2500, baseIndex + 1))
			self.assertEqual(row[3], gen_str(2500, baseIndex + 2))

		v1Rs = con.execute("SELECT id, v1 FROM o_toast_index ORDER BY v1;")
		self.assertEqual(len(v1Rs), 10)
		for row in v1Rs:
			self.assertEqual(row[1],
			                 gen_str(2500, j * 30 + (row[0] - 1) * 3 + 1))

		v2Rs = con.execute("SELECT id, v2 FROM o_toast_index ORDER BY v2;")
		self.assertEqual(len(v2Rs), 10)
		for row in v2Rs:
			self.assertEqual(row[1],
			                 gen_str(2500, j * 30 + (row[0] - 1) * 3 + 2))

		v3Rs = con.execute("SELECT id, v3 FROM o_toast_index ORDER BY v3;")
		self.assertEqual(len(v3Rs), 10)
		for row in v3Rs:
			self.assertEqual(row[1],
			                 gen_str(2500, j * 30 + (row[0] - 1) * 3 + 3))

		con.close()

	def test_no_checkpoint(self):
		self.init_table(False)
		node = self.node
		con = node.connect()
		con.begin()
		for j in range(1, 5):
			self.do_update(con, j)
		con.commit()

		con.begin()
		for j in range(5, 9):
			self.do_update(con, j)
		con.rollback()
		con.close()

		node.stop(['-m', 'immediate'])
		node.start()
		self.check_result(4)
		node.stop()

	def test_checkpoint_at_start(self):
		self.init_table(False)
		node = self.node
		con = node.connect()
		con.execute("CHECKPOINT;")
		con.begin()
		for j in range(1, 5):
			self.do_update(con, j)
		con.commit()

		con.begin()
		for j in range(5, 7):
			self.do_update(con, j)
		con.execute("CHECKPOINT;")
		for j in range(7, 9):
			self.do_update(con, j)
		con.rollback()
		con.close()

		node.stop(['-m', 'immediate'])
		node.start()
		self.check_result(4)
		node.stop()

	def test_checkpoint_in_middle(self):
		self.init_table(False)
		node = self.node
		con = node.connect()
		con.begin()
		for j in range(1, 5):
			self.do_update(con, j)
		con.commit()

		con.begin()
		for j in range(5, 7):
			self.do_update(con, j)
		con.execute("CHECKPOINT;")
		for j in range(7, 9):
			self.do_update(con, j)
		con.rollback()
		con.close()

		node.stop(['-m', 'immediate'])
		node.start()
		self.check_result(4)
		node.stop()

	def test_checkpoint(self):
		self.init_table(True)
		node = self.node
		con = node.connect()
		chkpCon = node.connect()
		con.begin()
		for j in range(1, 4):
			self.do_update(con, j)

		con.execute("""
			SELECT pg_stopevent_set('checkpoint_step',
									'$.treeName == \"toast\" &&
									 $.action == \"walkUpwards\" &&
									 $.nextKey.value.attnum > 2');""")
		t1 = ThreadQueryExecutor(chkpCon, "CHECKPOINT;")
		t1.start()
		wait_checkpointer_stopevent(node)

		self.do_update(con, 4)

		con.execute("SELECT pg_stopevent_reset('checkpoint_step')")
		t1.join()

		con.commit()
		con.close()
		chkpCon.close()

		node.stop(['-m', 'immediate'])
		node.start()
		self.check_result(4)
		node.stop()

	def test_external_toast_secondary_index_update(self):
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE t (
				id int PRIMARY KEY,
				m1 text,
				m2 text,
				val text
			) USING orioledb;
			ALTER TABLE t ALTER m1 SET STORAGE EXTERNAL,
						  ALTER m2 SET STORAGE EXTERNAL;
			INSERT INTO t
			SELECT i,
			       repeat(md5(i::text), 60),
			       repeat(md5((i + 1)::text), 60),
			       'orig'
			FROM generate_series(1, 300) i;
			CREATE INDEX t_m1 ON t (m1);

			UPDATE t SET val = 'src' WHERE id IN (50, 61);
			UPDATE t SET m2 = 'x' WHERE id = 62;
		""")

		ios_res = node.execute("""
			SET enable_seqscan = off;
			SET enable_bitmapscan = off;
			SELECT id, left(m1, 8), length(m1) FROM t
			WHERE m1 < 'zz' AND left(m1, 32) IN (md5('50'), md5('61'), md5('62'))
			ORDER BY id;
		""")
		self.assertEqual(ios_res, [
		    (50, 'c0c7c76d', 1920),
		    (61, '7f39f831', 1920),
		    (62, '44f683a8', 1920),
		])

		is_res = node.execute("""
			SET enable_seqscan = off;
			SET enable_bitmapscan = off;
			SELECT id, left(m1, 8), val FROM t
			WHERE m1 < 'zz' AND left(m1, 32) IN (md5('50'), md5('61'), md5('62'))
			ORDER BY id;
		""")
		self.assertEqual(is_res, [
		    (50, 'c0c7c76d', 'src'),
		    (61, '7f39f831', 'src'),
		    (62, '44f683a8', 'orig'),
		])

		node.safe_psql("""
			CREATE TABLE t_dst (
				id int PRIMARY KEY,
				m1 text,
				m2 text,
				val text
			) USING orioledb;
			ALTER TABLE t_dst ALTER m1 SET STORAGE EXTERNAL,
							  ALTER m2 SET STORAGE EXTERNAL;
			CREATE INDEX t_dst_m1 ON t_dst (m1);
			INSERT INTO t_dst SELECT * FROM t WHERE id IN (50, 61, 62);
		""")

		dst_res = node.execute("""
			SET enable_seqscan = off;
			SET enable_bitmapscan = off;
			SELECT id, left(m1, 8), val FROM t_dst
			WHERE m1 < 'zz'
			ORDER BY id;
		""")
		self.assertEqual(dst_res, [
		    (50, 'c0c7c76d', 'src'),
		    (61, '7f39f831', 'src'),
		    (62, '44f683a8', 'orig'),
		])

		# The primary key field isn't always the last one in the index
		node.safe_psql("""
			CREATE TABLE t_pk_first (
				id int PRIMARY KEY,
				m1 text,
				m2 text,
				val text
			) USING orioledb;
			ALTER TABLE t_pk_first ALTER m1 SET STORAGE EXTERNAL,
								   ALTER m2 SET STORAGE EXTERNAL;
			CREATE INDEX t_pk_first_id_m1 ON t_pk_first (id, m1);
			INSERT INTO t_pk_first SELECT * FROM t WHERE id IN (50, 61);
			INSERT INTO t_pk_first VALUES (62, 'short', 'short', 'orig');
			UPDATE t_pk_first d SET m1 = t.m1 FROM t
				WHERE t.id = d.id AND d.id = 62;
			UPDATE t_pk_first SET val = 'new' WHERE id = 61;
		""")
		# The index must hold the values, not pointers to the TOAST of t
		node.safe_psql("DROP TABLE t;")
		query = "SELECT id, md5(m1) FROM t_pk_first WHERE id > 0 ORDER BY id"
		with node.connect() as con:
			con.execute("SET enable_seqscan = off;")
			con.execute("SET enable_bitmapscan = off;")
			plan = con.execute(f"EXPLAIN (COSTS OFF) {query};")
			self.assertIn("t_pk_first_id_m1", str(plan))
			index_res = con.execute(f"{query};")
		self.assertEqual(
		    index_res,
		    node.execute("""
			SELECT i, md5(repeat(md5(i::text), 60))
			FROM unnest(ARRAY[50, 61, 62]) i;
		"""))
		node.stop()

	def test_external_toast_exclusion_constraint(self):
		"""
		The executor checks an exclusion constraint with the same values it
		passed to the index, so the index must not free or replace them.
		"""
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE src (
				id int PRIMARY KEY,
				m1 text,
				m2 text
			) USING orioledb;
			ALTER TABLE src ALTER m1 SET STORAGE EXTERNAL,
							ALTER m2 SET STORAGE EXTERNAL;
			INSERT INTO src
			SELECT i, repeat(md5(i::text), 60), repeat(md5('x'), 60)
			FROM generate_series(1, 10) i;

			CREATE TABLE dst (
				id int PRIMARY KEY,
				m1 text,
				m2 text,
				EXCLUDE USING btree (m1 WITH =)
			) USING orioledb;
			ALTER TABLE dst ALTER m1 SET STORAGE EXTERNAL,
							ALTER m2 SET STORAGE EXTERNAL;
			INSERT INTO dst SELECT * FROM src WHERE id < 10;
		""")

		conflicts = [
		    "INSERT INTO dst SELECT id + 100, m1, m2 FROM src WHERE id = 5;",
		    """UPDATE dst SET m1 = src.m1 FROM src
			   WHERE dst.id = 5 AND src.id = 6;""",
		]
		for query in conflicts:
			with self.subTest(query=query):
				with self.assertRaisesRegex(QueryException,
				                            "violates exclusion constraint"):
					node.safe_psql(query)

		# No conflict: the same row, and a value that isn't in dst
		node.safe_psql("""
			UPDATE dst SET m2 = 'y' WHERE id = 4;
			UPDATE dst SET m1 = src.m1 FROM src
				WHERE dst.id = 5 AND src.id = 10;
		""")
		self.assertEqual(
		    node.execute("SELECT id, md5(m1) FROM dst ORDER BY id;"),
		    node.execute("""
			SELECT i, md5(repeat(md5((CASE i WHEN 5 THEN 10 ELSE i END)::text),
								 60))
			FROM generate_series(1, 9) i;
		"""))
		node.stop()
