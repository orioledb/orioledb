import copy
from itertools import chain
from collections import Counter
import os
import re
from shutil import rmtree
import socket
import struct
import subprocess
import threading
import time
from tempfile import mkdtemp
from typing import List
from unittest import result
import unittest
import glob
import testgres
from testgres.defaults import default_dbname
from testgres.utils import file_tail, get_bin_path, options_string
from testgres.consts import PG_AUTO_CONF_FILE
from testgres.enums import NodeStatus
from sys import platform

from .base_test import BaseTest, generate_string, ThreadQueryExecutor, \
    wait_checkpointer_stopevent, wait_stopevent
from .pg_rewind_base import PgRewindBase


class PgRewindSysTreesTest(PgRewindBase):

	def test_pg_rewind_sys_trees_table_versions(self):
		"""
        Table definitions diverge: columns added and dropped on both sides,
        and a table whose definition spans several chunks of the system
        trees.
        """
		wide_cols = ", ".join(f"c{i} int" for i in range(1, 301))
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				self.rewind_diverged(master, replica, [
				    "CREATE TABLE tv (id int PRIMARY KEY, a int, b text) "
				    "USING orioledb;"
				    "INSERT INTO tv SELECT i, i, 'b' || i "
				    "FROM generate_series(1, 200) i;",
				    f"CREATE TABLE wide (id int PRIMARY KEY, {wide_cols}) "
				    "USING orioledb;"
				    "INSERT INTO wide (id, c1, c300) SELECT i, i, -i "
				    "FROM generate_series(1, 50) i;"
				], [
				    "ALTER TABLE tv ADD COLUMN c int DEFAULT 5;",
				    "UPDATE tv SET c = id WHERE mod(id, 3) = 0;",
				    "ALTER TABLE wide DROP COLUMN c10;",
				    "ALTER TABLE wide ADD COLUMN c301 text DEFAULT 'src';",
				    "UPDATE wide SET c301 = 'u' || id WHERE mod(id, 2) = 0;"
				], [
				    "ALTER TABLE tv DROP COLUMN b;",
				    "ALTER TABLE tv ADD COLUMN d text DEFAULT 'tgt';",
				    "UPDATE tv SET d = 'm' || id WHERE mod(id, 4) = 0;",
				    "ALTER TABLE wide ADD COLUMN c302 int DEFAULT 7;",
				    "UPDATE wide SET c302 = id WHERE mod(id, 5) = 0;",
				    "CHECKPOINT;"
				])
				self.check_follows(master, replica, ('tv', 'wide'), [
				    "ALTER TABLE tv ADD COLUMN e int DEFAULT 9;",
				    "INSERT INTO tv (id, a, c) SELECT i, i, i "
				    "FROM generate_series(201, 260) i;",
				    "UPDATE wide SET c301 = 'later' WHERE id < 10;"
				])

	def test_pg_rewind_sys_trees_toast_values(self):
		"""
        TOAST values changed on both sides: the same row with longer and
        shorter values in both directions, a value made inline, a row deleted
        on one side and updated on the other.
        """

		def val(tag, blocks):
			# Incompressible, so the value spans several TOAST chunks
			return (f"(SELECT string_agg(md5(t.id::text || '{tag}' || g), '') "
			        f"FROM generate_series(1, {blocks}) g)")

		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				self.rewind_diverged(master, replica, [
				    "CREATE TABLE tt (id int PRIMARY KEY, a text, b text) "
				    "USING orioledb;",
				    f"INSERT INTO tt (id) SELECT i FROM generate_series(1, 100) i;"
				    f"UPDATE tt t SET a = {val('a0', 200)}, b = {val('b0', 200)};"
				], [
				    f"UPDATE tt t SET a = {val('sa', 400)} WHERE id <= 20;",
				    f"UPDATE tt t SET a = {val('sa', 150)} WHERE id BETWEEN 21 AND 40;",
				    "UPDATE tt SET a = 'short' WHERE id BETWEEN 61 AND 80;",
				    f"UPDATE tt t SET a = {val('sa', 300)} WHERE id BETWEEN 81 AND 90;",
				    "DELETE FROM tt WHERE id BETWEEN 91 AND 100;",
				    f"INSERT INTO tt (id, a, b) SELECT t.id, {val('si', 120)}, 'x' "
				    "FROM generate_series(101, 110) t(id);"
				], [
				    f"UPDATE tt t SET a = {val('ta', 150)} WHERE id <= 20;",
				    f"UPDATE tt t SET a = {val('ta', 400)} WHERE id BETWEEN 21 AND 40;",
				    "UPDATE tt SET a = 'tiny' WHERE id BETWEEN 41 AND 60;",
				    "DELETE FROM tt WHERE id BETWEEN 81 AND 90;",
				    f"UPDATE tt t SET b = {val('tb', 300)} WHERE id BETWEEN 91 AND 100;",
				    f"INSERT INTO tt (id, a, b) SELECT t.id, {val('ti', 80)}, 'y' "
				    "FROM generate_series(101, 110) t(id);", "CHECKPOINT;"
				])
				self.check_follows(master, replica, ('tt', ), [
				    f"UPDATE tt t SET b = {val('later', 250)} WHERE id <= 30;"
				])
				master.safe_psql("CHECKPOINT")
				master.stop(['-m', 'immediate'])
				master.start()
				self.catchup_orioledb(master)
				self.assert_same_tables(master, replica, ('tt', ))

	def test_pg_rewind_sys_trees_toast_expression_index(self):
		"""
        An expression index over a TOASTed column: applying a table row of
        the rewind file computes the index key from the value, which must be
        the source's value, not the target's TOAST chunks of the same key.
        The source's value is longer, shorter or as long as the target's, and
        for some rows the target changed another column only.
        """

		def val(tag, blocks):
			return (f"(SELECT string_agg(md5(t.id::text || '{tag}' || g), '') "
			        f"FROM generate_series(1, {blocks}) g)")

		# Probe the expression index with each row's own md5(a)
		probe = """
            SET enable_seqscan = off;
            SET enable_bitmapscan = off;
            SET enable_hashjoin = off;
            SET enable_mergejoin = off;
            SELECT count(*), count(*) FILTER (WHERE x.id = y.id)
              FROM tt x JOIN tt y ON md5(y.a) = md5(x.a);
        """

		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				self.rewind_diverged(master, replica, [
				    "CREATE TABLE tt (id int PRIMARY KEY, a text, b int) "
				    "USING orioledb;"
				    "CREATE INDEX tt_md5 ON tt (md5(a));",
				    f"INSERT INTO tt (id) SELECT i FROM generate_series(1, 80) i;"
				    f"UPDATE tt t SET a = {val('a0', 200)};"
				], [
				    f"UPDATE tt t SET a = {val('sa', 300)} WHERE id <= 20;",
				    f"UPDATE tt t SET a = {val('sb', 150)} WHERE id BETWEEN 21 AND 40;",
				    f"UPDATE tt t SET a = {val('sc', 200)} WHERE id BETWEEN 41 AND 60;",
				    f"UPDATE tt t SET a = {val('sd', 250)} WHERE id BETWEEN 61 AND 80;"
				], [
				    f"UPDATE tt t SET a = {val('ta', 150)} WHERE id <= 20;",
				    f"UPDATE tt t SET a = {val('tb', 300)} WHERE id BETWEEN 21 AND 40;",
				    f"UPDATE tt t SET a = {val('tc', 200)} WHERE id BETWEEN 41 AND 60;",
				    "UPDATE tt SET b = 1 WHERE id BETWEEN 61 AND 80;",
				    "CHECKPOINT;"
				])
				self.assert_same_tables(master, replica, ('tt', ))
				for node in (replica, master):
					self.assertEqual(node.execute(probe)[-1], (80, 80))

	def test_pg_rewind_sys_trees_table_grows(self):
		"""
        The table definition grows by many more chunks of the system trees on
        the source than on the target, in both directions.
        """
		many = ", ".join(f"ADD COLUMN m{i} int DEFAULT {i}"
		                 for i in range(1, 61))
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				self.rewind_diverged(master, replica, [
				    "CREATE TABLE grow_src (id int PRIMARY KEY, a int) "
				    "USING orioledb;"
				    "INSERT INTO grow_src SELECT i, i FROM generate_series(1, 50) i;"
				    "CREATE TABLE grow_tgt (id int PRIMARY KEY, a int) "
				    "USING orioledb;"
				    "INSERT INTO grow_tgt SELECT i, i FROM generate_series(1, 50) i;"
				], [
				    f"ALTER TABLE grow_src {many};",
				    "ALTER TABLE grow_tgt ADD COLUMN s int DEFAULT 1;",
				    "UPDATE grow_src SET a = -a WHERE id < 20;",
				    "UPDATE grow_tgt SET a = a + 1000 WHERE id > 30;"
				], [
				    "ALTER TABLE grow_src ADD COLUMN t int DEFAULT 2;",
				    f"ALTER TABLE grow_tgt {many};",
				    "UPDATE grow_tgt SET a = -a WHERE id < 20;",
				    "UPDATE grow_src SET a = a + 1000 WHERE id > 30;",
				    "CHECKPOINT;"
				])
				self.check_follows(master, replica, ('grow_src', 'grow_tgt'), [
				    "UPDATE grow_src SET a = 0 WHERE id > 40;",
				    "UPDATE grow_tgt SET a = 0 WHERE id > 40;"
				])

	def test_pg_rewind_sys_trees_grows_before_fork(self):
		"""
        The table definition grows by many chunks after the last common
        checkpoint and before the fork, both nodes have it.  Only the target
        changes rows after the fork and checkpoints, so its files hold the
        grown definition when the replay starts at the common checkpoint.
        """
		many = ", ".join(f"ADD COLUMN m{i} int DEFAULT {i}"
		                 for i in range(1, 61))
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    SELECT pg_create_physical_replication_slot('replica');
                    CREATE TABLE gb (id int PRIMARY KEY, a int) USING orioledb;
                    INSERT INTO gb SELECT i, i FROM generate_series(1, 50) i;
                """)
				replica.append_conf(primary_slot_name='replica')
				replica.start()
				master.safe_psql("CHECKPOINT;")
				master.safe_psql(f"ALTER TABLE gb {many};")
				self.catchup_orioledb(replica)
				replica.promote()
				replica.safe_psql("CHECKPOINT;")
				master.safe_psql("UPDATE gb SET a = -a WHERE id < 20;")
				master.safe_psql("CHECKPOINT;")
				self.rewind_and_follow(master, replica)
				self.check_follows(master, replica, ('gb', ),
				                   ["UPDATE gb SET a = 0 WHERE id > 40;"])

	def test_pg_rewind_sys_trees_type_caches(self):
		"""
        Both sides create different types after the fork, in the same order,
        so the same oids name different types on the two nodes, and tables
        that use them.  The rewound master must decode the source's rows
        with the source's types.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				self.rewind_diverged(
				    master, replica,
				    ["CREATE TABLE base (id int PRIMARY KEY) USING orioledb;"],
				    [
				        "CREATE TYPE t1 AS (a int, b text);"
				        "CREATE TYPE t2 AS ENUM ('p', 'q', 'r');"
				        "CREATE TYPE t3 AS RANGE (subtype = int8);"
				        "CREATE DOMAIN t4 AS int CHECK (VALUE > 0);"
				        "CREATE TABLE types (id int PRIMARY KEY, c t1, e t2, "
				        "rg t3, d t4, s text COLLATE \"C\") USING orioledb;"
				        "CREATE INDEX types_e ON types (e);"
				        "CREATE INDEX types_s ON types (s);"
				        "INSERT INTO types SELECT i, ROW(i, 'v' || i)::t1, "
				        "(ARRAY['p', 'q', 'r'])[mod(i, 3) + 1]::t2, "
				        "t3(i, i + 10), i, 's' || i "
				        "FROM generate_series(1, 300) i;"
				    ], [
				        "CREATE TYPE t2 AS ENUM ('x', 'y');"
				        "CREATE TYPE t1 AS (z float8, w text, v int);"
				        "CREATE TYPE t3 AS RANGE (subtype = float8);"
				        "CREATE TABLE types (id int PRIMARY KEY, e t2, c t1, "
				        "rg t3) USING orioledb;"
				        "CREATE INDEX types_e ON types (e);"
				        "INSERT INTO types SELECT i, "
				        "(ARRAY['x', 'y'])[mod(i, 2) + 1]::t2, "
				        "ROW(i * 0.5, 'w', i)::t1, t3(i, i + 0.5) "
				        "FROM generate_series(1, 500) i;", "CHECKPOINT;"
				    ])
				self.check_follows(master, replica, ('types', ), [
				    "ALTER TYPE t2 ADD VALUE 'o' BEFORE 'p';",
				    "INSERT INTO types SELECT i, ROW(i, 'n')::t1, 'o', "
				    "t3(i, i + 1), i, 'n' || i "
				    "FROM generate_series(301, 350) i;"
				])
				self.assertEqual(
				    master.execute(
				        "SELECT e::text, count(*) FROM types GROUP BY e ORDER BY e"
				    ),
				    replica.execute(
				        "SELECT e::text, count(*) FROM types GROUP BY e ORDER BY e"
				    ))

	def test_pg_rewind_sys_trees_proc_caches(self):
		"""
        Both sides create different functions and an operator class after
        the fork, in the same order, so the same oids name different
        functions, and indexes that use them.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				self.rewind_diverged(master, replica, [
				    "CREATE TABLE base (id int PRIMARY KEY) USING orioledb;"
				], [
				    "CREATE FUNCTION f1(int) RETURNS int IMMUTABLE "
				    "LANGUAGE sql AS 'SELECT $1 * 2';"
				    "CREATE FUNCTION rev_cmp(int, int) RETURNS int IMMUTABLE "
				    "LANGUAGE sql AS 'SELECT btint4cmp($2, $1)';"
				    "CREATE OPERATOR CLASS rev_ops FOR TYPE int USING btree AS "
				    "OPERATOR 1 >, OPERATOR 2 >=, OPERATOR 3 =, "
				    "OPERATOR 4 <=, OPERATOR 5 <, FUNCTION 1 rev_cmp(int, int);"
				    "CREATE TABLE procs (id int PRIMARY KEY, v int) "
				    "USING orioledb;"
				    "CREATE INDEX procs_f ON procs (f1(v));"
				    "CREATE INDEX procs_rev ON procs (v rev_ops);"
				    "INSERT INTO procs SELECT i, mod(i * 7, 101) "
				    "FROM generate_series(1, 300) i;"
				], [
				    "CREATE FUNCTION f1(int) RETURNS int IMMUTABLE "
				    "LANGUAGE sql AS 'SELECT $1 + 1000';"
				    "CREATE TABLE procs (id int PRIMARY KEY, v int) "
				    "USING orioledb;"
				    "CREATE INDEX procs_f ON procs (f1(v));"
				    "INSERT INTO procs SELECT i, i FROM generate_series(1, 500) i;",
				    "CHECKPOINT;"
				])
				self.check_follows(master, replica, ('procs', ), [
				    "INSERT INTO procs SELECT i, mod(i, 13) "
				    "FROM generate_series(301, 340) i;"
				])
				queries = [
				    "SELECT id FROM procs WHERE f1(v) = 14 ORDER BY id",
				    "SELECT v FROM procs WHERE v > 90 "
				    "ORDER BY v USING > LIMIT 20"
				]
				for query in queries:
					results = []
					for node in (master, replica):
						con = node.connect()
						con.execute("SET enable_seqscan = off")
						results.append(con.execute(query))
						con.close()
					self.assertEqual(results[0], results[1])

	def test_pg_rewind_sys_trees_collation_caches(self):
		"""
        Both sides create a collation of their own after the fork and a
        table and an index that use it.  Each side then caches the class
        entry of pg_collation under the same key, a catalog oid, at its own
        lsn.  The rewound master must find the source's entry when it
        replays the index creation, and order the source's rows with the
        source's collation.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				self.rewind_diverged(master, replica, [
				    "CREATE TABLE base (id int PRIMARY KEY) USING orioledb;"
				], [
				    "CREATE COLLATION coll_x (provider = icu, "
				    "locale = 'und');"
				    "CREATE TABLE coll_t (id int PRIMARY KEY, "
				    "s text COLLATE coll_x) USING orioledb;"
				    "CREATE INDEX coll_t_s ON coll_t (s);"
				    "INSERT INTO coll_t SELECT i, chr(97 + mod(i * 7, 26)) "
				    "|| i FROM generate_series(1, 300) i;"
				], [
				    "CREATE COLLATION coll_y (provider = icu, "
				    "locale = 'und-u-kn-true');"
				    "CREATE TABLE coll_t (id int PRIMARY KEY, "
				    "s text COLLATE coll_y) USING orioledb;"
				    "CREATE INDEX coll_t_s ON coll_t (s);"
				    "INSERT INTO coll_t SELECT i, 'z' || i "
				    "FROM generate_series(1, 400) i;", "CHECKPOINT;"
				])
				self.check_follows(master, replica, ('coll_t', ), [
				    "INSERT INTO coll_t SELECT i, 'k' || i "
				    "FROM generate_series(301, 340) i;"
				])
				queries = [
				    "SELECT id FROM coll_t ORDER BY s, id",
				    "SELECT id FROM coll_t WHERE s > 'm' ORDER BY s, id"
				]
				self.check_scans_agree(master, queries)
				for query in queries:
					self.assertEqual(master.execute(query),
					                 replica.execute(query), query)

	def check_composite_type_refreshed(self, source_adds, target_adds):
		"""
        Both sides add attributes to a composite type an index uses and then
        rename one, after the fork.  Adding does not touch the class cache
        entry of the type, renaming rebuilds it from the whole type, so its
        length now depends on the number of attributes: one chunk on one
        side, many on the other.
        """

		def alter(adds, prefix):
			return ("".join(f"ALTER TYPE ct ADD ATTRIBUTE {prefix}{i} int;"
			                for i in range(adds)) +
			        f"ALTER TYPE ct RENAME ATTRIBUTE {prefix}0 TO {prefix}_r;")

		class_rows = ("SELECT k->'key'->>'chunknum' "
		              "FROM orioledb_sys_tree_rows(8) k WHERE "
		              "NOT (k->'tupHdr'->>'deleted')::bool AND "
		              "(k->'key'->'keys'->>0)::oid = "
		              "(SELECT typrelid FROM pg_type WHERE typname = 'ct') "
		              "ORDER BY 1")
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				self.rewind_diverged(master, replica, [
				    "CREATE TYPE ct AS (a int, b text);"
				    "CREATE TABLE ct_t (id int PRIMARY KEY, c ct) "
				    "USING orioledb;"
				    "CREATE INDEX ct_t_c ON ct_t (c);"
				    "INSERT INTO ct_t SELECT i, ROW(mod(i * 7, 50), 'b' || i)::ct "
				    "FROM generate_series(1, 200) i;"
				], [alter(source_adds, 's')],
				                     [alter(target_adds, 't'), "CHECKPOINT;"])
				self.assertEqual(master.execute(class_rows),
				                 replica.execute(class_rows))
				self.check_follows(master, replica, ('ct_t', ), [
				    "INSERT INTO ct_t SELECT i, NULL "
				    "FROM generate_series(201, 240) i;"
				])
				queries = [
				    "SELECT id FROM ct_t ORDER BY c, id",
				    "SELECT id FROM ct_t WHERE c IS NOT NULL ORDER BY c, id"
				]
				self.check_scans_agree(master, queries)
				for query in queries:
					self.assertEqual(master.execute(query),
					                 replica.execute(query), query)

	def test_pg_rewind_sys_trees_composite_type_bigger_on_target(self):
		self.check_composite_type_refreshed(source_adds=1, target_adds=150)

	def test_pg_rewind_sys_trees_composite_type_bigger_on_source(self):
		self.check_composite_type_refreshed(source_adds=150, target_adds=1)

	def test_pg_rewind_sys_trees_in_progress_ddl(self):
		"""
        A transaction open at the fork changes a table definition and
        creates a table: the promoted replica rolls it back, the master
        commits it.  The system tree keys come from the promotion's record.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				self.rewind_in_progress_trx(
				    master, replica, self.create_table_sql('o_test', 1000),
				    "ALTER TABLE o_test ADD COLUMN extra int DEFAULT 7;"
				    "UPDATE o_test SET val = 'trx' WHERE mod(id, 10) = 1;"
				    "CREATE TABLE o_new (id int PRIMARY KEY, v text) "
				    "USING orioledb;"
				    "INSERT INTO o_new SELECT i, repeat('n', 100) "
				    "FROM generate_series(1, 500) i;")
				self.assertIsNone(
				    master.execute("SELECT to_regclass('o_new')")[0][0])
				self.assertEqual(
				    master.execute("SELECT count(*) FROM pg_attribute "
				                   "WHERE attrelid = 'o_test'::regclass "
				                   "AND attname = 'extra'")[0][0], 0)
				self.assertEqual(
				    master.execute("SELECT count(*) FROM o_test "
				                   "WHERE val = 'orig'")[0][0], 1000)
				self.exercise_rewound(master, replica)

	def test_pg_rewind_sys_trees_database(self):
		"""
        The master creates a database with an OrioleDB table after the fork;
        the source does not.  After the rewind the source creates a database
        of its own, which likely gets the same oid.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:

				def make_db(name, rows):

					def run(node):
						node.safe_psql(f"CREATE DATABASE {name};")
						node.safe_psql(
						    "CREATE EXTENSION orioledb;"
						    "CREATE TABLE t (id int PRIMARY KEY, v text) "
						    "USING orioledb;"
						    f"INSERT INTO t SELECT i, '{name}' || i "
						    f"FROM generate_series(1, {rows}) i;",
						    dbname=name)

					return run

				self.rewind_diverged(master, replica,
				                     self.create_table_sql('o_test', 100), [],
				                     [make_db('tgt', 300), "CHECKPOINT;"])
				self.assertEqual(
				    master.execute("SELECT count(*) FROM pg_database "
				                   "WHERE datname = 'tgt'")[0][0], 0)
				make_db('src', 200)(replica)
				self.catchup_orioledb(master)
				for dbname in ('src', ):
					self.assertEqual(
					    master.execute(
					        "SELECT count(*), sum(hashtext(t::text)) FROM t t",
					        dbname=dbname),
					    replica.execute(
					        "SELECT count(*), sum(hashtext(t::text)) FROM t t",
					        dbname=dbname))

	def test_pg_rewind_sys_trees(self):
		master_changes = {
		    'tables': {
		        '+': [],
		        '-': []
		    },
		    'indices': {
		        '+': [],
		        '-': []
		    }
		}
		replica_changes = {
		    'tables': {
		        '+': [],
		        '-': []
		    },
		    'indices': {
		        '+': [],
		        '-': []
		    }
		}

		with self.node as master:
			self.enable_archive(master)
			master.start()

			with self.getReplica() as replica:
				in_progress = self._RewindSysTreesInProgressTest(self)
				tests: List[self._RewindTest] = [
				    self._SecondaryIndexRevivalTest(self),
				    self._PrimaryIndexRevivalTest(self),
				    self._TableRevivalTest(self), in_progress,
				    self._ReplicaTableDropTest(self),
				    self._NewTablesOnTargetAfterPromoteTest(self),
				    self._ToastAfterSysTreeRevivalTest(self)
				]

				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    CREATE VIEW db_o_tables AS (
                        SELECT c.relname, ot.reloid, ot.relnode
                        FROM orioledb_table ot JOIN
                            pg_database db ON db.oid = ot.datoid JOIN
                            pg_class c ON c.oid = ot.reloid
                        WHERE db.datname = current_database()
                    );
                    select * from
                        pg_create_physical_replication_slot('replica');
                """)
				for test in tests:
					with test.subtest():
						changes = test.before_promote()
						self._merge_dicts(master_changes, changes)
				master.safe_psql("CHECKPOINT;")

				replica.append_conf(primary_slot_name='replica')
				replica.start()

				replica_changes = copy.deepcopy(master_changes)
				self.catchup_orioledb(replica)
				replica.promote()
				replica.safe_psql("CHECKPOINT;")

				for test in tests:
					with test.subtest():
						changes = test.after_promote()
						new_changes = self._process_changes(
						    changes, master_changes, replica_changes)
						(master_tables, master_indices, replica_tables,
						 replica_indices) = new_changes

				self.assertEqual(
				    master.execute("""
                        SELECT relname FROM db_o_tables
                            ORDER BY relname COLLATE "C"
                    """), master_tables)
				self.assertEqual(
				    master.execute("""
                        SELECT name FROM orioledb_index
                            ORDER BY name COLLATE "C"
                    """), master_indices)

				self.assertEqual(
				    replica.execute("""
                        SELECT relname FROM db_o_tables
                            ORDER BY relname COLLATE "C"
                    """), replica_tables)
				self.assertEqual(
				    replica.execute("""
                        SELECT name FROM orioledb_index
                            ORDER BY name COLLATE "C"
                    """), replica_indices)

				for test in tests:
					with test.subtest():
						changes = test.before_rewind()
						new_changes = self._process_changes(
						    changes, master_changes, replica_changes)
						(master_tables, master_indices, replica_tables,
						 replica_indices) = new_changes

				master_slot = 'origin'
				replica.safe_psql(f"""
                    select
                        pg_create_physical_replication_slot('{master_slot}');
                """)
				primary_conninfo = {
				    "host": replica.host,
				    "port": replica.port,
				    "gssencmode": 'disable',
				    "target_session_attrs": 'any'
				}
				try:
					_, _, err = self.pg_rewind_master(master,
					                                  replica.port,
					                                  master_slot,
					                                  expect_error=True)
					self.assertIn(b'could not lock OrioleDB source tree', err)
				finally:
					in_progress.rollback_source_ddl()
				self.pg_rewind_master(master,
				                      replica.port,
				                      master_slot,
				                      verbose=True,
				                      rewind_log_file=master.pg_log_file)
				self.start_master_as_standby(master, replica, primary_conninfo,
				                             master_slot)
				for test in tests:
					with test.subtest():
						changes = test.after_rewind()
						new_changes = self._process_changes(
						    changes, master_changes, replica_changes)
						(master_tables, master_indices, replica_tables,
						 replica_indices) = new_changes
				self.catchup_orioledb(master)

				self.assertEqual(
				    master.execute("""
                        SELECT relname FROM db_o_tables
                            ORDER BY relname COLLATE "C"
                    """), replica_tables)
				self.assertEqual(
				    master.execute("""
                        SELECT name FROM orioledb_index
                            ORDER BY name COLLATE "C"
                    """), replica_indices)

	def test_pg_rewind_sys_trees_target_created_table_files(self):
		"""
        The trees of a table the target created after the divergence point
        are removed with their files: the source's WAL may create other trees
        under the same oids.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:

				def master_sql(node):
					node.safe_psql("""
                        CREATE TABLE a (id int PRIMARY KEY, v text)
                            USING orioledb;
                        INSERT INTO a SELECT i, repeat('x', 3000)
                            FROM generate_series(1, 100) i;
                        CHECKPOINT;
                    """)
					self.relnode = node.execute(
					    "SELECT relfilenode FROM pg_class WHERE relname = 'a'"
					)[0][0]
					self.datoid = node.execute(
					    "SELECT oid FROM pg_database "
					    "WHERE datname = current_database()")[0][0]

				self.rewind_diverged(master, replica,
				                     self.create_table_sql('o_test', 100), [],
				                     [master_sql])
				self.assertEqual(
				    glob.glob(
				        os.path.join(master.data_dir, 'orioledb_data',
				                     str(self.datoid), f'{self.relnode}*')),
				    [])
				self.assertEqual(
				    master.execute("SELECT to_regclass('a') IS NULL"),
				    [(True, )])

	def test_pg_rewind_sys_trees_target_truncate(self):
		"""
        TRUNCATE on the target gives the table new trees, which are removed;
        the old ones are revived.
        """
		replica_sql, _ = self.divergence_sql('o_test')
		self.check_diverged_rows(self.create_table_sql(
		    'o_test', 1000), replica_sql, [
		        "TRUNCATE o_test", "INSERT INTO o_test SELECT i, 'm', 'p' "
		        "FROM generate_series(1, 10) i"
		    ])

	# DDL around the divergence point.  Every scan of o_test, through each
	# of its indexes and without them, must give the source's rows.

	DDL_SETUP = "CREATE INDEX o_test_val_idx ON o_test (val);"
	DDL_SOURCE_DML = "UPDATE o_test SET val = 'replica' WHERE id % 100 = 0"
	DDL_TARGET_DML = ("UPDATE o_test SET val = 'master' WHERE id % 100 = 1;"
	                  "DELETE FROM o_test WHERE id % 100 = 2;")
	DDL_CREATE_PAD_IDX = "CREATE INDEX o_test_pad_idx ON o_test (pad)"
	DDL_ADD_COLUMN = "ALTER TABLE o_test ADD COLUMN x integer"

	def ddl_scans(self, node, dbname='postgres'):
		con = node.connect(dbname=dbname)
		con.execute("SET enable_bitmapscan = off")
		result = {}
		for name, qual in [('seq', 'true'), ('pkey', 'id > 0'),
		                   ('val', "val >= ''"), ('pad', "pad >= ''")]:
			idx = 'off' if name == 'seq' else 'on'
			con.execute(
			    f"SET enable_seqscan = {'on' if name == 'seq' else 'off'};"
			    f"SET enable_indexscan = {idx};"
			    f"SET enable_indexonlyscan = {idx}")
			result[name] = sorted(
			    con.execute(f"SELECT id, val FROM o_test WHERE {qual}"))
		con.close()
		return result

	def check_ddl_rewind(self, source_sql, target_sql, after_rewind=None):
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				self.rewind_diverged(
				    master, replica,
				    self.create_table_sql('o_test', 1000) + self.DDL_SETUP,
				    source_sql, target_sql)
				expected = self.ddl_scans(replica)['seq']
				for node in (master, replica):
					for name, rows in self.ddl_scans(node).items():
						self.assertEqual(rows, expected,
						                 f"{name} scan on port {node.port}")
				if after_rewind:
					after_rewind(master, replica)

	def test_pg_rewind_sys_trees_source_create_index(self):
		"""
        The source builds an index after the divergence point.  The target
        has no tree of it, and its replay does not build one before it is
        consistent: the source sends the whole tree.
        """
		self.check_ddl_rewind([self.DDL_CREATE_PAD_IDX, self.DDL_SOURCE_DML],
		                      ["SELECT 1"])

	def test_pg_rewind_sys_trees_source_reindex_index(self):
		self.check_ddl_rewind(
		    ["REINDEX INDEX o_test_val_idx", self.DDL_SOURCE_DML],
		    [self.DDL_TARGET_DML])

	def test_pg_rewind_sys_trees_source_reindex_table(self):
		self.check_ddl_rewind(["REINDEX TABLE o_test", self.DDL_SOURCE_DML],
		                      [self.DDL_TARGET_DML])

	def test_pg_rewind_sys_trees_source_alter_type(self):
		"""
        A rewrite of the table on the source: the rewound master must stay
        writable once promoted.
        """

		def promote_and_update(master, replica):
			replica.stop()
			master.promote()
			master.safe_psql("UPDATE o_test SET val = 'after' "
			                 "WHERE id % 10 = 3")
			self.check_scans_agree(
			    master,
			    ["SELECT id, val FROM o_test WHERE val >= '' ORDER BY id"])

		self.check_ddl_rewind([
		    "ALTER TABLE o_test ALTER COLUMN pad TYPE varchar(100)",
		    self.DDL_SOURCE_DML
		], [self.DDL_TARGET_DML], promote_and_update)

	def check_open_source_ddl(self,
	                          ddl,
	                          commit=True,
	                          dbname='postgres',
	                          setup=''):
		"""
        The source runs ddl in a transaction open during pg_rewind and
        finishes it afterwards.  A tree the DDL builds is not among the
        committed definitions pg_rewind takes from the source, and the
        target replays the build before its consistency point.  Every scan
        of o_test must give the source's rows on both nodes, and the
        rewound node must stay writable once promoted.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    SELECT pg_create_physical_replication_slot('replica');
                """)
				if dbname != 'postgres':
					master.safe_psql(f"CREATE DATABASE {dbname}")
					master.safe_psql("CREATE EXTENSION orioledb",
					                 dbname=dbname)
				master.safe_psql(self.create_table_sql('o_test', 1000) +
				                 self.DDL_SETUP + setup +
				                 self.create_table_sql('o_other', 10),
				                 dbname=dbname)
				replica.append_conf(primary_slot_name='replica')
				replica.start()
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)
				replica.promote()
				replica.safe_psql("CHECKPOINT;")
				master.safe_psql(self.DDL_TARGET_DML, dbname=dbname)
				replica.safe_psql(
				    "SELECT pg_create_physical_replication_slot('origin')")
				con = replica.connect(dbname=dbname)
				con.begin()
				con.execute(ddl)
				ddl_pid = con.pid

				# A DDL that conflicts with the lock pg_rewind takes on a
				# tree finishes while pg_rewind waits for it, any other
				# after pg_rewind
				result = {}

				def rewind():
					try:
						result['ret'] = self.pg_rewind_master(
						    master, replica.port, 'origin')
					except Exception as e:
						result['ret'] = e

				os.environ['PGOPTIONS'] = '-c lock_timeout=5min'
				try:
					thread = threading.Thread(target=rewind)
					thread.start()
					waited = False
					while thread.is_alive() and not waited:
						waited = replica.execute(f"""
                            SELECT count(*) > 0 FROM pg_locks
                                WHERE NOT granted AND {ddl_pid} = ANY (
                                    pg_blocking_pids(pid))
                        """)[0][0]
						time.sleep(0.05)
					if commit:
						con.commit()
					else:
						con.rollback()
					con.close()
					thread.join()
				finally:
					del os.environ['PGOPTIONS']
				if isinstance(result['ret'], Exception):
					raise result['ret']
				self.start_master_as_standby(
				    master, replica, {
				        "host": replica.host,
				        "port": replica.port,
				        "gssencmode": 'disable',
				        "target_session_attrs": 'any'
				    }, 'origin')
				replica.safe_psql(self.DDL_SOURCE_DML, dbname=dbname)
				self.catchup_orioledb(master)
				expected = self.ddl_scans(replica, dbname)
				self.assertGreater(len(expected['seq']), 0)
				self.assertEqual(self.ddl_scans(master, dbname), expected)
				self.assertEqual(
				    master.execute("SELECT count(*) FROM o_other",
				                   dbname=dbname) if self.has_table(
				                       master, 'o_other', dbname) else None,
				    replica.execute("SELECT count(*) FROM o_other",
				                    dbname=dbname) if self.has_table(
				                        replica, 'o_other', dbname) else None)

				if dbname == 'postgres':
					for node in (master, replica):
						self.check_scans_agree(node, [
						    "SELECT id, val FROM o_test "
						    "WHERE pad = repeat('x', 60) ORDER BY id"
						])
				if self.has_table(replica, 'o_new', dbname):
					for node in (master, replica):
						self.check_scans_agree(node, [
						    "SELECT id, val FROM o_new WHERE val >= '' "
						    "ORDER BY id"
						])
					self.assertEqual(self.table_digest(master, 'o_new'),
					                 self.table_digest(replica, 'o_new'))

				replica.stop()
				master.promote()
				master.safe_psql(
				    "UPDATE o_test SET val = 'after' WHERE id % 10 = 3",
				    dbname=dbname)
				scans = self.ddl_scans(master, dbname)
				for name, rows in scans.items():
					self.assertEqual(rows, scans['seq'], name)

	@staticmethod
	def has_table(node, table, dbname):
		return node.execute(f"SELECT to_regclass('{table}') IS NOT NULL",
		                    dbname=dbname)[0][0]

	def test_pg_rewind_sys_trees_source_open_create_index(self):
		self.check_open_source_ddl(self.DDL_CREATE_PAD_IDX)

	def test_pg_rewind_sys_trees_source_open_create_unique_index(self):
		self.check_open_source_ddl(
		    "CREATE UNIQUE INDEX o_test_pad_idx ON o_test (pad, id)")

	def test_pg_rewind_sys_trees_source_open_create_index_rolled_back(self):
		self.check_open_source_ddl(self.DDL_CREATE_PAD_IDX, False)

	def test_pg_rewind_sys_trees_source_open_reindex_index(self):
		self.check_open_source_ddl("REINDEX INDEX o_test_val_idx")

	def test_pg_rewind_sys_trees_source_open_reindex_table(self):
		self.check_open_source_ddl("REINDEX TABLE o_test")

	def test_pg_rewind_sys_trees_source_open_reindex_rolled_back(self):
		self.check_open_source_ddl("REINDEX TABLE o_test", False)

	def test_pg_rewind_sys_trees_source_open_drop_index(self):
		self.check_open_source_ddl("DROP INDEX o_test_val_idx")

	def test_pg_rewind_sys_trees_source_open_add_column(self):
		self.check_open_source_ddl(
		    "ALTER TABLE o_test ADD COLUMN x integer DEFAULT 5")

	def test_pg_rewind_sys_trees_source_open_add_column_volatile(self):
		self.check_open_source_ddl(
		    "ALTER TABLE o_test ADD COLUMN x float8 DEFAULT random()")

	def test_pg_rewind_sys_trees_source_open_drop_column(self):
		self.check_open_source_ddl("ALTER TABLE o_test ADD COLUMN x integer;"
		                           "ALTER TABLE o_test DROP COLUMN x")

	def test_pg_rewind_sys_trees_source_open_alter_type(self):
		self.check_open_source_ddl(
		    "ALTER TABLE o_test ALTER COLUMN pad TYPE varchar(100) "
		    "USING pad || ''")

	def test_pg_rewind_sys_trees_source_open_alter_indexed_type(self):
		self.check_open_source_ddl(
		    "ALTER TABLE o_test ALTER COLUMN val TYPE varchar(100) "
		    "USING val || ''")

	def test_pg_rewind_sys_trees_source_open_alter_type_rolled_back(self):
		self.check_open_source_ddl(
		    "ALTER TABLE o_test ALTER COLUMN pad TYPE varchar(100) "
		    "USING pad || ''", False)

	def test_pg_rewind_sys_trees_source_open_drop_primary_key(self):
		self.check_open_source_ddl(
		    "ALTER TABLE o_test DROP CONSTRAINT o_test_pkey")

	def test_pg_rewind_sys_trees_source_open_add_primary_key(self):
		self.check_open_source_ddl(
		    "ALTER TABLE o_test DROP CONSTRAINT o_test_pkey;"
		    "ALTER TABLE o_test ADD PRIMARY KEY (id)")

	def test_pg_rewind_sys_trees_source_open_truncate(self):
		self.check_open_source_ddl(
		    "TRUNCATE o_test; INSERT INTO o_test "
		    "SELECT id, 'new', 'p' FROM generate_series(1, 300) id")

	def test_pg_rewind_sys_trees_source_open_truncate_rolled_back(self):
		self.check_open_source_ddl("TRUNCATE o_test", False)

	def test_pg_rewind_sys_trees_source_open_drop_table(self):
		self.check_open_source_ddl("DROP TABLE o_other")

	def test_pg_rewind_sys_trees_source_open_create_table(self):
		self.check_open_source_ddl(
		    self.create_table_sql('o_new', 100) +
		    "CREATE INDEX o_new_val_idx ON o_new (val)")

	def test_pg_rewind_sys_trees_source_open_add_bridge(self):
		self.check_open_source_ddl("ALTER TABLE o_test SET (index_bridging)")

	def test_pg_rewind_sys_trees_source_open_add_bridge_hash_index(self):
		self.check_open_source_ddl(
		    "ALTER TABLE o_test SET (index_bridging);"
		    "CREATE INDEX o_test_pad_idx ON o_test USING hash (pad)")

	def test_pg_rewind_sys_trees_source_open_remove_bridge(self):
		self.check_open_source_ddl(
		    "ALTER TABLE o_test RESET (index_bridging)",
		    setup="ALTER TABLE o_test SET (index_bridging);")

	def test_pg_rewind_sys_trees_source_open_add_bridge_rolled_back(self):
		self.check_open_source_ddl("ALTER TABLE o_test SET (index_bridging)",
		                           False)

	def test_pg_rewind_sys_trees_source_open_ddl_restartpoint_crash(self):
		"""
        The rewound target makes a restartpoint before it replays the
        source's build and crashes.  The rewind file is gone then, but the
        recovery after the crash must still build the index.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    SELECT pg_create_physical_replication_slot('replica');
                """)
				master.safe_psql(
				    self.create_table_sql('o_test', 1000) + self.DDL_SETUP)
				replica.append_conf(primary_slot_name='replica')
				replica.start()
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)
				replica.promote()
				replica.safe_psql("CHECKPOINT;")
				master.safe_psql(self.DDL_TARGET_DML)
				replica.safe_psql(
				    "SELECT pg_create_physical_replication_slot('origin')")
				replica.safe_psql("CREATE TABLE filler (x int) USING heap")

				# The restartpoint redo in a finished segment, the build in a
				# later one
				replica.safe_psql("CHECKPOINT")
				hold_seg = replica.execute(
				    "SELECT pg_walfile_name(pg_current_wal_insert_lsn())"
				)[0][0]
				replica.safe_psql("SELECT pg_switch_wal()")
				con = replica.connect()
				con.begin()
				con.execute(self.DDL_CREATE_PAD_IDX)
				replica.safe_psql("SELECT pg_switch_wal()")
				replica.safe_psql("INSERT INTO filler VALUES (1)")
				self.pg_rewind_master(master, replica.port, 'origin')

				# Replay stops before the build, and so before the consistency
				# point
				pg_wal = os.path.join(master.data_dir, 'pg_wal')
				for name in os.listdir(pg_wal):
					later = name[8:] > hold_seg[8:]
					if re.fullmatch('[0-9A-F]{24}', name) and later:
						os.unlink(os.path.join(pg_wal, name))
				hold = os.path.join(master.base_dir, 'hold')
				open(hold, 'w').close()
				master.append_conf(port=master.port,
				                   restore_command=f'test ! -f {hold} && '
				                   f'cp {self.archive_dir}/%f %p',
				                   checkpoint_timeout='30s')
				signal_name = os.path.join(master.data_dir, "standby.signal")
				open(signal_name, 'a').close()
				rewind_file = os.path.join(master.data_dir, 'orioledb_data',
				                           'rewind')
				master.start(wait=False)
				deadline = time.time() + 120
				while os.path.exists(rewind_file) and time.time() < deadline:
					time.sleep(0.5)
				self.assertFalse(os.path.exists(rewind_file),
				                 "no restartpoint removed the rewind file")
				with open(master.pg_log_file) as f:
					self.assertNotIn('consistent recovery state reached',
					                 f.read())
				master.stop(['-m', 'immediate'])
				os.unlink(hold)

				con.commit()
				con.close()
				self.start_master_as_standby(
				    master, replica, {
				        "host": replica.host,
				        "port": replica.port,
				        "gssencmode": 'disable',
				        "target_session_attrs": 'any'
				    }, 'origin')
				replica.safe_psql(self.DDL_SOURCE_DML)
				self.catchup_orioledb(master)
				expected = self.ddl_scans(replica)
				self.assertEqual(len(expected['pad']), 1000)
				self.assertEqual(self.ddl_scans(master), expected)
				self.assertFalse(
				    os.path.exists(
				        os.path.join(master.data_dir, 'orioledb_data',
				                     'rewind_builds')))

	def test_pg_rewind_sys_trees_source_open_ddl_other_database(self):
		self.check_open_source_ddl(self.DDL_CREATE_PAD_IDX, dbname='db2')

	def test_pg_rewind_sys_trees_source_open_rewrite_other_database(self):
		self.check_open_source_ddl(
		    "ALTER TABLE o_test ALTER COLUMN pad TYPE varchar(100) "
		    "USING pad || ''",
		    dbname='db2')

	def test_pg_rewind_sys_trees_source_new_table_index(self):
		"""
        A table the source created and indexed after the divergence point.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				self.rewind_diverged(
				    master, replica, self.create_table_sql('o_test', 10), [
				        self.create_table_sql('o_new', 500) +
				        "CREATE INDEX o_new_val_idx ON o_new (val);"
				        "UPDATE o_new SET val = 'v' || id WHERE id % 7 = 0;"
				    ], ["UPDATE o_test SET val = 'master'"])
				self.assert_same_tables(master, replica, ('o_test', 'o_new'))
				self.check_scans_agree(
				    master,
				    ["SELECT id FROM o_new WHERE val >= 'v' ORDER BY id"])

	def test_pg_rewind_sys_trees_both_create_index(self):
		"""
        Both nodes run the same migration: each side's table entry has its
        own index.  The target applies the source's rows with the source's
        definition.
        """
		self.check_ddl_rewind([self.DDL_CREATE_PAD_IDX, self.DDL_SOURCE_DML],
		                      [self.DDL_CREATE_PAD_IDX, self.DDL_TARGET_DML])

	def test_pg_rewind_sys_trees_target_index_source_column(self):
		self.check_ddl_rewind([self.DDL_ADD_COLUMN, self.DDL_SOURCE_DML],
		                      [self.DDL_CREATE_PAD_IDX, self.DDL_TARGET_DML])

	def test_pg_rewind_sys_trees_target_drop_index_source_column(self):
		self.check_ddl_rewind(
		    [self.DDL_ADD_COLUMN, self.DDL_SOURCE_DML],
		    ["DROP INDEX o_test_val_idx", self.DDL_TARGET_DML])

	def test_pg_rewind_sys_trees_opclass_after_common_checkpoint(self):
		"""
        The table, the first of the database, is created after the last
        common checkpoint: its opclasses are cached after it too.  The rewind
        applies rows before the replay reaches those entries.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    SELECT pg_create_physical_replication_slot('replica');
                    CHECKPOINT;
                """)
				master.safe_psql(self.create_table_sql('o_test', 1000))
				replica.append_conf(primary_slot_name='replica')
				replica.start()
				self.catchup_orioledb(replica)
				replica.promote()
				replica.safe_psql("CHECKPOINT;")
				replica.safe_psql(self.DDL_SOURCE_DML)
				master.safe_psql(self.DDL_TARGET_DML)
				self.rewind_and_follow(master, replica)
				self.assert_same_tables(master, replica)

	def check_target_rolled_back_ddl(self, ddl):
		"""
        The target inserts a row and then rolls back DDL that would have
        replaced the table's trees.  The source sends those trees whole; the
        target's row must not survive in them.
        """
		self.check_ddl_rewind([self.DDL_SOURCE_DML], [
		    "INSERT INTO o_test VALUES (7001, 'target', 'p')",
		    f"BEGIN; {ddl}; ROLLBACK;"
		])

	def test_pg_rewind_sys_trees_target_rolled_back_drop_index(self):
		self.check_target_rolled_back_ddl("DROP INDEX o_test_val_idx")

	def test_pg_rewind_sys_trees_target_rolled_back_truncate(self):
		self.check_target_rolled_back_ddl("TRUNCATE o_test")

	def test_pg_rewind_sys_trees_target_rolled_back_create_index(self):
		self.check_target_rolled_back_ddl(self.DDL_CREATE_PAD_IDX)

	def test_pg_rewind_sys_trees_target_rolled_back_savepoint(self):
		self.check_target_rolled_back_ddl(
		    "SAVEPOINT s; DROP INDEX o_test_val_idx; ROLLBACK TO SAVEPOINT s")

	def check_replica_identity_full_toast(self, target_sql):
		"""
        With REPLICA IDENTITY FULL the WAL carries the old row with its
        TOASTed values inline: longer than any stored tuple.
        """
		big = ("(SELECT string_agg(md5(i::text), '') "
		       "FROM generate_series(1, 1000) i)")
		with self.node as master:
			master.append_conf(wal_level='logical')
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				self.rewind_diverged(
				    master, replica,
				    self.create_table_sql('o_test', 1000) + self.DDL_SETUP +
				    "ALTER TABLE o_test REPLICA IDENTITY FULL;"
				    f"UPDATE o_test SET pad = {big} WHERE id = 150;",
				    [self.DDL_SOURCE_DML], [target_sql])
				self.assert_same_tables(master, replica)

	def test_pg_rewind_sys_trees_replica_identity_full_toast_delete(self):
		self.check_replica_identity_full_toast(
		    "DELETE FROM o_test WHERE id = 150")

	def test_pg_rewind_sys_trees_replica_identity_full_toast_update(self):
		self.check_replica_identity_full_toast(
		    "UPDATE o_test SET pad = 'short' WHERE id = 150")

	def test_pg_rewind_sys_trees_replica_identity_full_toast_update_other(
	        self):
		self.check_replica_identity_full_toast(
		    "UPDATE o_test SET val = 'master' WHERE id = 150")

	def test_pg_rewind_sys_trees_replica_identity_full_toast_update_key(self):
		self.check_replica_identity_full_toast(
		    "UPDATE o_test SET id = 7150 WHERE id = 150")
