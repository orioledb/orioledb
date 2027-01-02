#!/usr/bin/env python3
# coding: utf-8

import unittest
import uuid
import re, os
from .base_test import BaseTest
from .base_test import ThreadQueryExecutor
from .base_test import wait_stopevent
from testgres.exceptions import QueryException


class TypesTest(BaseTest):
	sys_tree_nums = {}

	@classmethod
	def setUpClass(cls):
		cls.parse_sys_tree_names()

	@classmethod
	def parse_sys_tree_names(cls):
		dirname = os.path.dirname(__file__)
		filename = os.path.join(dirname,
		                        '../../include/catalog/sys_trees_defs.h')
		f = open(filename, 'r')
		pattern = re.compile(r"^#define SYS_TREES_(\w+)\s+\((\d+)\)")
		line = f.readline()
		while line:
			search_result = re.search(pattern, line)
			if search_result and search_result.group(1) != 'NUM':
				cls.sys_tree_nums[search_result.group(1)] = int(
				    search_result.group(2))
			line = f.readline()
		f.close()

	def sys_tree_name_to_num(self, name):
		return self.sys_tree_nums.get(name, 9999)

	def check_total_deleted(self, node, sys_tree_name, total, deleted):
		rows = node.execute("""
			SELECT k->'tupHdr'->'deleted', COUNT(k)
				FROM orioledb_sys_tree_rows(%d) k GROUP BY 1 ORDER BY 1;
		""" % self.sys_tree_name_to_num(sys_tree_name))
		cur_total = sum(x[1] for x in rows)
		cur_deleted = next((x[1] for x in rows if x[0] == True), 0)
		self.assertEqual((cur_total, cur_deleted), (total, deleted))

	def test_drop_type_isolated_between_databases(self):
		node = self.node
		node.start()
		node.safe_psql("CREATE DATABASE type_source;")
		node.safe_psql(
		    "type_source", """
			CREATE EXTENSION orioledb;
			CREATE TYPE shared_enum AS ENUM ('one', 'two');
			CREATE DOMAIN shared_domain AS integer CHECK (VALUE > 0);
			CREATE TYPE shared_composite AS (value integer);
			CREATE TABLE o_test (
				id integer PRIMARY KEY,
				enum_value shared_enum NOT NULL,
				domain_value shared_domain NOT NULL,
				composite_value shared_composite NOT NULL
			) USING orioledb;
			INSERT INTO o_test VALUES (1, 'one', 1, ROW(1));
		""")
		node.safe_psql("CREATE DATABASE type_target TEMPLATE type_source;")

		oid_query = """
			SELECT 'shared_enum'::regtype::oid,
				   'shared_domain'::regtype::oid,
				   'shared_composite'::regtype::oid,
				   'o_test'::regclass::oid;
		"""
		self.assertEqual(node.execute("type_source", oid_query),
		                 node.execute("type_target", oid_query))

		description_query = """
			SELECT orioledb_table_description('o_test'::regclass);
		"""
		source_description = node.execute("type_source", description_query)
		node.safe_psql(
		    "type_target", """
			DROP TYPE shared_enum CASCADE;
			DROP DOMAIN shared_domain CASCADE;
			DROP TYPE shared_composite CASCADE;
			INSERT INTO o_test (id) VALUES (2);
		""")
		self.assertEqual([(1, ), (2, )],
		                 node.execute("type_target",
		                              "SELECT * FROM o_test ORDER BY id;"))
		self.assertEqual(source_description,
		                 node.execute("type_source", description_query))

		node.safe_psql(
		    "type_source", """
			INSERT INTO o_test VALUES (2, 'two', 2, ROW(2));
		""")
		self.assertEqual([(1, 'one', 1, 1), (2, 'two', 2, 2)],
		                 node.execute(
		                     "type_source", """
				SELECT id, enum_value::text, domain_value,
					   (composite_value).value
					FROM o_test ORDER BY id;
			"""))

		node.stop(['-m', 'immediate'])
		node.start()
		self.assertEqual(source_description,
		                 node.execute("type_source", description_query))
		self.assertEqual([(1, 'one', 1, 1), (2, 'two', 2, 2)],
		                 node.execute(
		                     "type_source", """
				SELECT id, enum_value::text, domain_value,
					   (composite_value).value
					FROM o_test ORDER BY id;
			"""))

	def test_enum_index_recovery(self):
		enum_amount = 0
		enumoid_amount = 0
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', """
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TYPE o_happiness AS ENUM ('happy', 'very happy',
											 'ecstatic');

			CREATE TABLE o_holidays (
				num_weeks integer NOT NULL,
				happiness o_happiness NOT NULL,
				PRIMARY KEY (happiness)
			) USING orioledb;

			ALTER TYPE o_happiness ADD VALUE 'sad' BEFORE 'very happy';
		""")

		node.safe_psql(
		    'postgres', """
			INSERT INTO o_holidays(num_weeks, happiness)
				VALUES (2, 'happy');
			INSERT INTO o_holidays(num_weeks, happiness)
				VALUES (4, 'sad');
			INSERT INTO o_holidays(num_weeks, happiness)
				VALUES (6, 'very happy');
			INSERT INTO o_holidays(num_weeks, happiness)
				VALUES (8, 'ecstatic');
		""")

		enum_amount += 4  # 'happy', 'sad', 'very happy', 'ecstatic'
		enumoid_amount += 4  # 'happy', 'sad', 'very happy', 'ecstatic'
		self.check_total_deleted(node, 'ENUM_CACHE', enum_amount, 0)
		self.check_total_deleted(node, 'ENUMOID_CACHE', enumoid_amount, 0)
		node.safe_psql('postgres', "DROP TABLE o_holidays;")
		node.safe_psql('postgres', "DROP TYPE o_happiness;")
		self.check_total_deleted(node, 'ENUM_CACHE', enum_amount, 0)
		self.check_total_deleted(node, 'ENUMOID_CACHE', enumoid_amount, 0)
		node.stop(['-m', 'immediate'])

		node.start()
		# deleted records in o_enum_cache physically deleted during checkpoint
		# performed after recovery
		self.check_total_deleted(node, 'ENUM_CACHE', enum_amount, 4)
		self.check_total_deleted(node, 'ENUMOID_CACHE', enumoid_amount, 4)
		node.stop()

	def test_enum_rename_in_progress_crash_cache_consistency(self):
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE TYPE mood AS ENUM ('sad', 'happy');
			CREATE TABLE o_enum_tbl (
				id int NOT NULL,
				val mood NOT NULL,
				PRIMARY KEY (val, id)
			) USING orioledb;
			INSERT INTO o_enum_tbl VALUES (1, 'sad'), (2, 'happy');
			CHECKPOINT;
		""")

		con = node.connect()
		con.begin()
		con.execute("ALTER TYPE mood RENAME VALUE 'sad' TO 'blue';")

		enum_cache = str(
		    node.execute("SELECT orioledb_sys_tree_structure(5, 'ne');"))
		self.assertIn('"blue"', enum_cache)

		node.safe_psql("SELECT pg_switch_wal();")
		node.stop(['-m', 'immediate'])
		con.close()

		node.start()
		self.assertEqual([('happy', ), ('sad', )],
		                 node.execute("""
			SELECT enumlabel::text
				FROM pg_enum
				WHERE enumtypid = 'mood'::regtype
				ORDER BY enumlabel;
		"""))
		enum_cache = str(
		    node.execute("SELECT orioledb_sys_tree_structure(5, 'ne');"))
		self.assertNotIn('"blue"', enum_cache)
		self.assertIn('"sad"', enum_cache)

		node.stop()

	def test_enum_index_recovery_rollback(self):
		enum_amount = 0
		enumoid_amount = 0
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', """
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TYPE o_happiness AS ENUM ('happy', 'very happy',
											 'ecstatic');

			CREATE TABLE o_holidays (
				num_weeks integer NOT NULL,
				happiness o_happiness NOT NULL,
				PRIMARY KEY (happiness)
			) USING orioledb;

			ALTER TYPE o_happiness ADD VALUE 'sad' BEFORE 'very happy';
		""")

		node.safe_psql(
		    'postgres', """
			INSERT INTO o_holidays(num_weeks, happiness)
				VALUES (2, 'happy');
			INSERT INTO o_holidays(num_weeks, happiness)
				VALUES (4, 'sad');
			INSERT INTO o_holidays(num_weeks, happiness)
				VALUES (6, 'very happy');
			INSERT INTO o_holidays(num_weeks, happiness)
				VALUES (8, 'ecstatic');
		""")

		enum_amount += 4  # 'happy', 'sad', 'very happy', 'ecstatic'
		enumoid_amount += 4  # 'happy', 'sad', 'very happy', 'ecstatic'

		con = node.connect()
		con.execute("DROP TYPE o_happiness CASCADE;")
		con.rollback()

		node.safe_psql("""
			CREATE TABLE o_holidays2 (
				num_weeks integer NOT NULL,
				happiness o_happiness NOT NULL
			) USING orioledb;
			CREATE UNIQUE INDEX o_holidays2_ix1 ON o_holidays2(happiness);
			INSERT INTO o_holidays2(num_weeks, happiness)
				VALUES (2, 'happy');
			INSERT INTO o_holidays2(num_weeks, happiness)
				VALUES (8, 'ecstatic');
		""")
		node.stop(['-m', 'immediate'])

		node.start()
		# deleted records should not be removed after rollback
		self.check_total_deleted(node, 'ENUM_CACHE', enum_amount, 0)
		self.check_total_deleted(node, 'ENUMOID_CACHE', enumoid_amount, 0)
		self.assertEqual(
		    [(2, 'happy'), (8, 'ecstatic')],
		    node.execute("SELECT * FROM o_holidays2 ORDER BY num_weeks"))

		node.safe_psql("""
			INSERT INTO o_holidays2(num_weeks, happiness)
				VALUES (6, 'sad');
		""")
		node.safe_psql("""
			INSERT INTO o_holidays2(num_weeks, happiness)
				VALUES (24, 'very happy');
		""")
		node.stop(['-m', 'immediate'])

		node.start()
		self.assertEqual(
		    [(2, 'happy'), (6, 'sad'), (8, 'ecstatic'), (24, 'very happy')],
		    node.execute("SELECT * FROM o_holidays2 ORDER BY num_weeks"))
		node.stop()

	def test_sys_cache_delete_undo_survives_crash(self):
		enum_amount = 3  # 'happy', 'very happy', 'ecstatic'
		enumoid_amount = 3
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', """
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TYPE o_happiness AS ENUM ('happy', 'very happy');
			ALTER TYPE o_happiness ADD VALUE 'ecstatic';
		""")

		# leave the DROP TYPE transaction open: neither committed nor
		# rolled back by this backend.  A checkpoint durably records it
		# as still in-progress, so after the crash below, startup
		# recovery (not this backend) has to replay its
		# SysCacheDeleteUndoItemType undo record and un-delete the enum
		# cache entries itself.  No table uses o_happiness, so the DROP
		# doesn't cascade into any other (toast-backed) sys cache.
		con = node.connect()
		con.begin()
		con.execute("DROP TYPE o_happiness;")

		node.safe_psql("CHECKPOINT;")
		node.stop(['-m', 'immediate'])

		# recovery must not crash while rolling back the still-open
		# DROP TYPE transaction
		node.start()

		self.check_total_deleted(node, 'ENUM_CACHE', enum_amount, 0)
		self.check_total_deleted(node, 'ENUMOID_CACHE', enumoid_amount, 0)
		node.stop()

	def test_toast_sys_cache_delete_undo_survives_crash(self):
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', """
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TYPE o_crash_comp AS (a int, b text, c float);
			CREATE TABLE o_crash_comp_tbl (
				key o_crash_comp NOT NULL,
				val int NOT NULL,
				PRIMARY KEY(key)
			) USING orioledb;
			INSERT INTO o_crash_comp_tbl
				SELECT (id, 'row ' || id, id * 1.5)::o_crash_comp, id
				FROM generate_series(1, 5) id;
		""")

		class_total = node.execute("""
			SELECT COUNT(k) FROM orioledb_sys_tree_rows(%d) k;
		""" % self.sys_tree_name_to_num('CLASS_CACHE'))[0][0]

		con = node.connect()
		con.begin()
		con.execute("DROP TABLE o_crash_comp_tbl; DROP TYPE o_crash_comp;")

		node.safe_psql("CHECKPOINT;")
		# Make whatever the checkpoint wrote after itself reach the disk
		node.safe_psql("SELECT pg_switch_wal();")
		node.stop(['-m', 'immediate'])

		node.start()
		node.safe_psql("CHECKPOINT;")

		self.check_total_deleted(node, 'CLASS_CACHE', class_total, 0)
		self.assertEqual(
		    node.execute(
		        "SELECT val FROM o_crash_comp_tbl ORDER BY val LIMIT 1;")[0]
		    [0], 1)
		node.stop()

	def test_enum_cache_namedata_in_key(self):
		enum_amount = 0
		enumoid_amount = 0
		node = self.node
		node.start()

		node.safe_psql(
		    'postgres', """
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TYPE o_happiness AS ENUM ('happy', 'very happy',
											 'ecstatic');

			CREATE TABLE o_holidays (
				num_weeks integer NOT NULL,
				happiness o_happiness NOT NULL,
				PRIMARY KEY (happiness)
			) USING orioledb;

			ALTER TYPE o_happiness ADD VALUE 'sad' BEFORE 'very happy';
		""")

		node.safe_psql(
		    'postgres', """
			INSERT INTO o_holidays(num_weeks, happiness)
				VALUES (2, 'happy');
			INSERT INTO o_holidays(num_weeks, happiness)
				VALUES (4, 'sad');
			INSERT INTO o_holidays(num_weeks, happiness)
				VALUES (6, 'very happy');
			INSERT INTO o_holidays(num_weeks, happiness)
				VALUES (8, 'ecstatic');
		""")

		node.safe_psql("""
			ALTER TYPE o_happiness RENAME VALUE 'sad' TO 'depressed';
		""")

		enum_amount += 5  # 'happy', 'sad', 'very happy', 'ecstatic', 'depressed'
		enumoid_amount += 4  # 'happy', 'depressed', 'very happy', 'ecstatic'
		self.check_total_deleted(node, 'ENUM_CACHE', enum_amount, 0)
		self.check_total_deleted(node, 'ENUMOID_CACHE', enumoid_amount, 0)
		node.safe_psql('postgres', "DROP TABLE o_holidays;")
		node.safe_psql('postgres', "DROP TYPE o_happiness;")
		self.check_total_deleted(node, 'ENUM_CACHE', enum_amount, 0)
		self.check_total_deleted(node, 'ENUMOID_CACHE', enumoid_amount, 0)
		self.assertEqual(
		    ['depressed', 'ecstatic', 'happy', 'sad', 'very happy'], [
		        x[0] for x in node.execute("""
							SELECT k->'key'->'keys'->1
								FROM orioledb_sys_tree_rows(%d) k ORDER BY 1;
						 """ % self.sys_tree_name_to_num('ENUM_CACHE'))
		    ])
		node.stop(['-m', 'immediate'])

		node.start()
		self.assertEqual(
		    ['depressed', 'ecstatic', 'happy', 'sad', 'very happy'], [
		        x[0] for x in node.execute("""
							SELECT k->'key'->'keys'->1
								FROM orioledb_sys_tree_rows(%d) k ORDER BY 1;
						 """ % self.sys_tree_name_to_num('ENUM_CACHE'))
		    ])
		# deleted records in o_enum_cache physically deleted during checkpoint
		# performed after recovery
		self.check_total_deleted(node, 'ENUM_CACHE', enum_amount, 5)
		self.check_total_deleted(node, 'ENUMOID_CACHE', enumoid_amount, 4)
		node.stop()

	def test_array_index_recovery(self):
		type_amount = 0
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', """
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE IF NOT EXISTS o_test (
				arr integer[] NOT NULL,
				PRIMARY KEY (arr)
			) USING orioledb;
		""")
		type_amount += 3  # int2, int4, tid - types needed for all our tables
		type_amount += 1  # int8 - hashint4extended return type
		type_amount += 1  # anyarray
		type_amount += 1  # internal - argument of sort support function
		type_amount += 1  # void - return type of sort support function
		type_amount += 1  # bool - return type of equality function

		self.check_total_deleted(node, 'TYPE_CACHE', type_amount, 0)

		node.execute("INSERT INTO o_test VALUES ('{1, 2}');")
		node.execute("INSERT INTO o_test VALUES ('{2, 3, 4}');")
		node.stop(['-m', 'immediate'])

		node.start()

		self.check_total_deleted(node, 'TYPE_CACHE', type_amount, 0)
		self.assertEqual(2, node.execute("SELECT COUNT(*) FROM o_test;")[0][0])
		node.stop()

	def test_range_index_recovery(self):
		range_amount = 0
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', """
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TYPE custom_range as range (subtype=int8);
			CREATE TABLE o_test_custom_range
			(
				area custom_range NOT NULL,
				val int NOT NULL,
				PRIMARY KEY(area)
			) USING orioledb;
			INSERT INTO o_test_custom_range
				SELECT custom_range(id * 5, id * 5 + 5),
					   id * 10 val
					FROM generate_series(1, 10) id;

			CREATE TYPE custom_range_removed as range (subtype=int8);
			CREATE TABLE o_test_custom_range_removed
			(
				key custom_range_removed NOT NULL,
				PRIMARY KEY(key)
			) USING orioledb;
		""")
		node.safe_psql('postgres', """
			DROP TYPE custom_range_removed CASCADE;
		""")

		range_amount += 2  # custom_range, custom_range_removed
		self.check_total_deleted(node, 'RANGE_CACHE', range_amount, 0)
		node.stop(['-m', 'immediate'])

		node.start()
		self.check_total_deleted(node, 'RANGE_CACHE', range_amount, 1)
		self.assertEqual(
		    node.execute("SELECT COUNT(*) FROM o_test_custom_range;")[0][0],
		    10)
		node.stop()

	def test_parallel_sys_cache_insert(self):
		range_amount = 0
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', """
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TYPE custom_range as range (subtype=int8);
			CREATE TABLE o_test_custom_range
			(
				key int NOT NULL,
				area custom_range NOT NULL
			) USING orioledb;
		""")

		with node.connect() as con1:
			with node.connect() as con2:
				with node.connect() as con3:
					connection1_pid = con1.pid
					con1.execute("SET orioledb.trace_stopevents = true;")
					con1.execute("SET orioledb.enable_stopevents = true;")
					con3.execute("""
							SELECT pg_stopevent_set('modify_start',
								'$.treeName == "sys_tree" &&
								 $.reloid == %d');
						""" % (self.sys_tree_name_to_num('RANGE_CACHE')))

					t1 = ThreadQueryExecutor(
					    con1, """
						CREATE INDEX o_test_custom_range_idx1 ON
							o_test_custom_range (area);
					""")
					t1.start()
					wait_stopevent(node, connection1_pid)

					t2 = ThreadQueryExecutor(
					    con2, """
						CREATE TABLE o_test_custom_range2
						(
							area custom_range NOT NULL,
							val int NOT NULL,
							PRIMARY KEY(area)
						) USING orioledb;
					""")
					t2.start()
					con3.execute("SELECT pg_stopevent_reset('modify_start');")
					t1.join()
					t2.join()
					con1.commit()
					con2.commit()
		range_amount += 1  # single custom_range
		self.check_total_deleted(node, 'RANGE_CACHE', range_amount, 0)
		node.stop()

	def test_record_index_recovery(self):
		class_amount = 0
		type_amount = 0
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', """
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TYPE coordinates AS (
				x int,
				y int
			);
			CREATE TYPE coordinates2 AS (
				x int,
				y int
			);
			CREATE TABLE o_test_record_type
			(
				location coordinates NOT NULL,
				val int NOT NULL,
				val2 coordinates2,
				PRIMARY KEY(location)
			) USING orioledb;
		""")
		class_amount += 1  # coordinates
		class_amount += 2  # pg_type
		class_amount += 2  # pg_proc
		class_amount += 4  # pg_amproc, pg_opclass, pg_amop, pg_authid
		class_amount += 1  # pg_operator
		type_amount += 3  # int2, int4, tid - types needed for all our tables
		type_amount += 1  # record
		type_amount += 1  # internal - argument of sort support function
		type_amount += 1  # void - return type of sort support function
		type_amount += 1  # bool - return type of equality function
		type_amount += 1  # coordinates
		self.check_total_deleted(node, 'CLASS_CACHE', class_amount, 0)
		self.check_total_deleted(node, 'TYPE_CACHE', type_amount, 0)
		node.safe_psql(
		    'postgres', """
			ALTER TYPE coordinates2 RENAME TO coordinates_renamed;
			CREATE TYPE custom_type AS (a int, b float);
			ALTER TYPE coordinates_renamed ADD ATTRIBUTE z custom_type;
			ALTER TYPE coordinates_renamed DROP ATTRIBUTE y;
			ALTER TYPE coordinates_renamed RENAME ATTRIBUTE x TO y;

			INSERT INTO o_test_record_type
				SELECT
					(id, id * 5)::coordinates,
					id * 10 val,
					(id, (id, id * 5)::custom_type)::coordinates_renamed
					FROM generate_series(1, 10) id;

			CREATE TYPE coordinates_removed AS (x int, y int);
			CREATE TABLE o_test_record_type_removed
			(
				key coordinates_removed NOT NULL,
				PRIMARY KEY(key)
			) USING orioledb;
		""")
		class_amount += 1  # coordinates_removed
		type_amount += 1  # coordinates_removed
		self.check_total_deleted(node, 'CLASS_CACHE', class_amount, 0)
		self.check_total_deleted(node, 'TYPE_CACHE', type_amount, 0)

		node.safe_psql(
		    'postgres', """
			CREATE TYPE custom_type_removed AS (a char, b text);
		""")
		with self.assertRaises(QueryException):
			node.safe_psql(
			    'postgres', """
				ALTER TYPE coordinates_removed
					ALTER ATTRIBUTE y TYPE custom_type_removed;
			""")
		node.safe_psql(
		    'postgres', """
			DROP TABLE o_test_record_type_removed;
			ALTER TYPE coordinates_removed
				ALTER ATTRIBUTE y TYPE custom_type_removed;
		""")

		node.safe_psql(
		    'postgres', """
			CREATE TABLE o_test_record_type_removed2
			(
				key coordinates_removed NOT NULL,
				PRIMARY KEY(key)
			) USING orioledb;
			INSERT INTO o_test_record_type_removed2
				SELECT
					(id,
					 (to_char(id, '9'),
					  id::text)::custom_type_removed
					 )::coordinates_removed
					FROM generate_series(1, 10) id;
		""")
		class_amount += 1  # custom_type_removed
		type_amount += 3  # custom_type_removed, bpchar, text
		self.check_total_deleted(node, 'CLASS_CACHE', class_amount, 0)
		self.check_total_deleted(node, 'TYPE_CACHE', type_amount, 0)

		with self.assertRaises(QueryException):
			node.safe_psql(
			    'postgres', """
				DROP TYPE custom_type_removed CASCADE;
			""")
		node.safe_psql(
		    'postgres', """
			ALTER TABLE o_test_record_type_removed2
				DROP CONSTRAINT o_test_record_type_removed2_pkey;
			DROP TYPE custom_type_removed CASCADE;
		""")
		self.check_total_deleted(node, 'CLASS_CACHE', class_amount, 0)
		self.check_total_deleted(node, 'TYPE_CACHE', type_amount, 0)
		node.stop(['-m', 'immediate'])

		node.start()
		self.check_total_deleted(node, 'CLASS_CACHE', class_amount, 1)
		self.check_total_deleted(node, 'TYPE_CACHE', type_amount, 1)
		self.assertEqual(
		    node.execute("SELECT COUNT(*) FROM o_test_record_type;")[0][0], 10)
		node.stop()

	def test_record_index_recovery_altered_type(self):
		"""
		Recovery must not order the keys by the definition a composite type
		had before ALTER TYPE, or got from ALTER TYPE rolled back since.
		"""
		node = self.node
		node.append_conf('autovacuum = off')
		node.start()
		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TYPE altered AS (x int, y int);
			CREATE TYPE rolled_back AS (x int, y int);
			CREATE TABLE o_test_before (
				key altered PRIMARY KEY,
				val rolled_back UNIQUE
			) USING orioledb;
			CHECKPOINT;
		""")

		# Make the recovery cache the original definitions first.
		node.safe_psql("""
			INSERT INTO o_test_before
				SELECT (1, i)::altered, (1, i)::rolled_back
				FROM generate_series(1, 10) i;
			DROP TABLE o_test_before;
		""")

		def alter(typname):
			return f"""ALTER TYPE {typname}
				ALTER ATTRIBUTE y TYPE text COLLATE "C";"""

		def fill(table, typname, value):
			return f"""
				CREATE TABLE {table} (key {typname} PRIMARY KEY)
					USING orioledb;
				INSERT INTO {table}
					SELECT (1, {value})::{typname}
					FROM generate_series(1, 1000) i;
			"""

		text_value = 'md5(i::text)'
		int_value = 'mod(i * 7919, 1000)'
		node.safe_psql(
		    alter('altered') + fill('o_test_same_xact', 'altered', text_value))
		node.safe_psql(fill('o_test_next_xact', 'altered', text_value))
		node.safe_psql("BEGIN;" + alter('rolled_back') +
		               fill('o_test_rolled_back', 'rolled_back', text_value) +
		               "ROLLBACK;")
		node.safe_psql(fill('o_test_kept', 'rolled_back', int_value))
		node.stop(['-m', 'immediate'])

		node.start()
		for table, typname, value in (('o_test_same_xact', 'altered',
		                               text_value), ('o_test_next_xact',
		                                             'altered', text_value),
		                              ('o_test_kept', 'rolled_back',
		                               int_value)):
			self.assertEqual(
			    node.execute(f"""
				SELECT count(*) FROM generate_series(1, 1000) i
				WHERE EXISTS (SELECT 1 FROM {table}
							  WHERE key = (1, {value})::{typname});
			""")[0][0], 1000)
		node.stop()

	def test_index_predicate_recovery(self):
		"""
		Recovery must be able to compare arrays and records, including
		anonymous ones, to evaluate index predicates and expressions.
		"""
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TYPE nested AS (arr int[], str text);
			CREATE TABLE o_test (
				id int PRIMARY KEY, a int, b int, arr int[], rec nested
			) USING orioledb;
			INSERT INTO o_test
				SELECT i, 1, i % 2, ARRAY[i % 2], ROW(ARRAY[i % 2], 'x')::nested
				FROM generate_series(1, 10) i;
			CHECKPOINT;
			CREATE INDEX o_test_array_idx ON o_test (id) WHERE arr = '{1}';
			CREATE INDEX o_test_nested_idx ON o_test (id)
				WHERE rec = ROW('{1}', 'x')::nested;
			CREATE INDEX o_test_pred_idx ON o_test (id)
				WHERE ROW(a, b)::record = ROW(1, 0)::record;
			CREATE INDEX o_test_expr_idx ON o_test
				((ROW(a, ROW(b))::record = ROW(1, ROW(1))::record));
		""")
		node.safe_psql("""
			INSERT INTO o_test
				SELECT i, 1, i % 2, ARRAY[i % 2], ROW(ARRAY[i % 2], 'x')::nested
				FROM generate_series(11, 20) i;
		""")

		def check():
			with node.connect() as con:
				con.execute("SET LOCAL enable_seqscan = off;")
				for index, qual in (('o_test_array_idx', "arr = '{1}'"),
				                    ('o_test_nested_idx',
				                     "rec = ROW('{1}', 'x')::nested"),
				                    ('o_test_pred_idx',
				                     'ROW(a, b)::record = ROW(1, 0)::record'),
				                    ('o_test_expr_idx',
				                     '(ROW(a, ROW(b))::record = '
				                     'ROW(1, ROW(1))::record) = true')):
					query = f"SELECT count(*) FROM o_test WHERE {qual}"
					self.assertIn(
					    index,
					    str(con.execute(f"EXPLAIN (COSTS OFF) {query}")))
					self.assertEqual(con.execute(query)[0][0], 10)

		check()
		node.stop(['-m', 'immediate'])
		node.start()
		check()
		node.stop()

	def test_record_array_index_recovery(self):
		class_amount = 0
		type_amount = 0
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', """
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TYPE coordinates AS (
				x int,
				y int
			);

			CREATE TABLE o_test_array
			(
				locations coordinates[] NOT NULL,
				id int NOT NULL,
				PRIMARY KEY(locations)
			) USING orioledb;

			INSERT INTO o_test_array
				SELECT ARRAY[(id, id * 2)::coordinates,
							 (id, id * 10)::coordinates], id
					FROM generate_series(1, 10) id;

			CREATE TYPE coordinates_removed AS (x int, y int);
			CREATE TABLE o_test_record_type_removed
			(
				key coordinates_removed[] NOT NULL,
				PRIMARY KEY(key)
			) USING orioledb;
		""")

		node.safe_psql('postgres', """
			DROP TYPE coordinates_removed CASCADE;
		""")
		class_amount += 1  # coordinates
		class_amount += 1  # coordinates_removed
		class_amount += 2  # pg_type
		class_amount += 2  # pg_proc
		class_amount += 4  # pg_amproc, pg_opclass, pg_amop, pg_authid
		class_amount += 1  # pg_operator
		type_amount += 3  # int2, int4, tid - types needed for all our tables
		type_amount += 2  # record, anyarray
		type_amount += 1  # internal - argument of sort support function
		type_amount += 1  # void - return type of sort support function
		type_amount += 1  # bool - return type of equality function
		type_amount += 2  # coordinates, coordinates_removed
		type_amount += 2  # _coordinates, _coordinates_removed
		self.check_total_deleted(node, 'CLASS_CACHE', class_amount, 0)
		self.check_total_deleted(node, 'TYPE_CACHE', type_amount, 0)
		node.stop(['-m', 'immediate'])

		node.start()
		self.check_total_deleted(node, 'CLASS_CACHE', class_amount, 1)
		self.check_total_deleted(node, 'TYPE_CACHE', type_amount, 1)
		self.assertEqual(
		    node.execute("SELECT COUNT(*) FROM o_test_array;")[0][0], 10)
		node.stop()

	def test_complex_index_recovery(self):
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', """
			CREATE EXTENSION IF NOT EXISTS orioledb;

			CREATE TYPE happiness AS ENUM ('happy', 'very happy',
										   'ecstatic', 'ecstatic2',
										   'ecstatic3', 'ecstatic4');
			CREATE TYPE happiness_record AS (
				v1 happiness,
				v2 int
			);
			CREATE TYPE happiness_range as range (subtype=happiness_record);

			CREATE TYPE custom_range as range (subtype=int8);
			CREATE TYPE custom_enum AS ENUM ('enum1', 'enum2', 'enum3');

			CREATE TYPE int_record AS (x int, y int);
			CREATE DOMAIN myint AS int_record;

			CREATE TYPE complex_type0 AS (
				x text, y date, z date,
				a int8, b int8, c int8,
				d int8, e int8, f int2,
				g int8, h int8, i int8,
				j int8, k int8, l int8,
				m int8, n int8, o int8,
				p myint[], q custom_enum,
				r int8range,
				s custom_range,
				t happiness_range
			);

			CREATE TYPE complex_type1 AS (
				a text,
				b date,
				c timestamp[],
				coc complex_type0[]
			);

			CREATE TYPE complex_type2 AS (
				a complex_type1[],
				b char[]
			);

			CREATE TABLE o_test_complex_type
			(
				structure complex_type2[] NOT NULL,
				val1 int NOT NULL,
				val2 int NOT NULL,
				PRIMARY KEY(structure)
			) USING orioledb;

			INSERT INTO o_test_complex_type
			SELECT
				ARRAY[
					(
						ARRAY[
							(id::text, '2001-10-05',
							ARRAY['2001-09-28 01:00:00'::timestamp],
							ARRAY[('x', '2001-05-02', '2001-05-02',
									id + 1, id + 2, id + 3,
									id + 4, id + 5, id + 6,
									id + 7, id + 8, id + 9,
									id + 10, id + 11, id + 12,
									id + 13, id + 14, id + 15,
									ARRAY[(id + 1, id + 2)::int_record],
									'enum1'::custom_enum,
									int8range(1, 200000),
									custom_range(1, 200000),
									happiness_range(
										('very happy', id)::happiness_record,
										('ecstatic2', id + 5)::happiness_record
									)
								)::complex_type0]
						)::complex_type1],
						ARRAY['a', 'b', 'c']
					)::complex_type2
				] structure,
				id val1,
				id val2
			FROM generate_series(1, 10) id;""")
		node.stop(['-m', 'immediate'])

		node.start()
		self.assertEqual(
		    node.execute("SELECT COUNT(*) FROM o_test_complex_type;")[0][0],
		    10)
		self.assertEqual(
		    node.execute("""SELECT structure[1].a[1].a
							FROM o_test_complex_type LIMIT 1;""")[0][0], '1')
		self.assertEqual(
		    node.execute("""SELECT structure[1].a[1].coc[1].p[1]
							FROM o_test_complex_type LIMIT 1;""")[0][0], '(2,3)')
		node.stop()

	def test_collation_recovery(self):
		collation_amount = 0
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', """
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE COLLATION test_coll (LOCALE="POSIX");
			CREATE COLLATION test_coll2 (LOCALE="POSIX");
			CREATE TABLE IF NOT EXISTS o_test (
				key text NOT NULL COLLATE test_coll,
				val text,
				PRIMARY KEY (key)
			) USING orioledb;
			CREATE INDEX o_test_ix1 ON o_test (val COLLATE test_coll2);
			CREATE INDEX o_test_ix2
				ON o_test ((val || 'U') COLLATE test_coll2);
		""")
		collation_amount += 1  # default
		collation_amount += 1  # test_coll
		collation_amount += 1  # test_coll2
		self.check_total_deleted(node, 'COLLATION_CACHE', collation_amount, 0)

		node.execute("""
			INSERT INTO o_test VALUES ('X', 'R'), ('A', 'T'), ('W', 'A'),
									  ('V', 'C'), ('C', 'N');
		""")
		node.stop(['-m', 'immediate'])

		node.start()

		self.check_total_deleted(node, 'COLLATION_CACHE', collation_amount, 0)
		self.assertEqual([('A', 'T'), ('C', 'N'), ('V', 'C'), ('W', 'A'),
		                  ('X', 'R')],
		                 node.execute("SELECT * FROM o_test ORDER BY key;"))
		node.stop()

	def test_multirange_index_recovery(self):
		node = self.node
		node.start()

		with node.connect() as con:
			con.execute("""
				CREATE EXTENSION IF NOT EXISTS orioledb;

				CREATE TABLE o_test_1 (
					val_1 int4multirange
				) USING orioledb;

				INSERT INTO o_test_1
					SELECT int4multirange(int4range(g, g+10),
						int4range(g+20, g+30),int4range(g+40, g+50))
							FROM generate_series(1,1000) g;

				CREATE INDEX ind_1 ON o_test_1 (val_1);

				SELECT count(*) FROM o_test_1
					WHERE val_1 = '{}'::int4multirange;
			""")

			con.execute("""
				CHECKPOINT;
			""")
			con.commit()

		self.assertEqual(
		    node.execute("SELECT COUNT(*) FROM o_test_1")[0][0], 1000)
		node.stop(['-m', 'immediate'])

		node.start()
		self.assertEqual(
		    node.execute("SELECT COUNT(*) FROM o_test_1")[0][0], 1000)
		node.stop()

	def test_tablespace_recovery(self):
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
		""")

		con1 = node.connect(autocommit=True)
		con1.execute("""
			SET allow_in_place_tablespaces = true;
		""")
		con1.execute("""
			CREATE TABLESPACE regress_tblspace LOCATION '';
		""")
		con1.close()

		node.safe_psql("""
			CREATE TABLE foo (
				i int
			) USING orioledb TABLESPACE regress_tblspace;
			INSERT INTO foo VALUES (3), (8), (94), (15);
		""")
		node.safe_psql("""
			CREATE INDEX foo_ix1 ON foo (i) TABLESPACE regress_tblspace;
		""")
		node.safe_psql("""
			CREATE INDEX foo_ix2 ON foo ((i + 1)) TABLESPACE regress_tblspace;
			CREATE INDEX foo_ix3 ON foo ((i + 2)) TABLESPACE regress_tblspace;
		""")

		con2 = node.connect()
		con2.execute("SET enable_seqscan = off;")

		self.assertEqual([(3, ), (8, ), (15, ), (94, )],
		                 con2.execute("SELECT * FROM foo ORDER BY i;"))
		con2.close()
		node.safe_psql("""
			DROP INDEX foo_ix2;
			DROP INDEX foo_ix3;
		""")
		node.stop(['-m', 'immediate'])

		node.start()
		con3 = node.connect()
		con3.execute("SET enable_seqscan = off;")

		self.assertEqual([(3, ), (8, ), (15, ), (94, )],
		                 con3.execute("SELECT * FROM foo ORDER BY i;"))
		con3.close()
		node.stop()

	def test_json_index_recovery(self):
		node = self.node
		node.append_conf('postgresql.conf',
		                 "shared_preload_libraries = orioledb\n")

		node.start()
		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;

			CREATE TYPE named_json AS (
				name varchar(20),
				val json
			);
			CREATE TYPE named_named_json AS (
				name varchar(20),
				val named_json
			);
			CREATE TABLE test_json_array
			(
				arr json[] NOT NULL,
				arr2 json[] NOT NULL,
				rec named_json NOT NULL,
				rec2 named_named_json NOT NULL,
				val json NOT NULL
			) USING orioledb;
		""")
		with self.assertRaises(QueryException) as e:
			node.safe_psql("""
				ALTER TABLE test_json_array ADD PRIMARY KEY (arr);
			""")
		self.assertErrorMessageEquals(
		    e,
		    "could not identify a comparison function for type \"json\" used in btree index field",
		    "not allowing it here, because any inserts in such index will break recovery for orioledb tables",
		    "DETAIL")
		with self.assertRaises(QueryException) as e:
			node.safe_psql("""
				CREATE UNIQUE INDEX test_json_array_ix1 ON test_json_array (arr2);
			""")
		self.assertErrorMessageEquals(
		    e,
		    "could not identify a comparison function for type \"json\" used in btree index field",
		    "not allowing it here, because any inserts in such index will break recovery for orioledb tables",
		    "DETAIL")
		node.safe_psql("""
			SET log_error_verbosity = 'terse';
			CREATE UNIQUE INDEX test_json_array_ix2 ON test_json_array (((rec).val->>'x'), ((rec2).val.val->>'y'));
		""")
		node.safe_psql("""
			SET log_error_verbosity = 'terse';
			CREATE UNIQUE INDEX test_json_array_ix3 ON test_json_array ((val->>'bupf'));
		""")
		node.safe_psql("""
			INSERT INTO test_json_array VALUES (
				ARRAY['1'::json, '2'::json],
				ARRAY['10'::json, '20'::json],
				('firstname', '{"x": 7}'),
				('secondname', ('subname', '{"x":  2, "y": 20}')),
				'{"bupf":     9}'
			);
		""")
		node.safe_psql("""
			INSERT INTO test_json_array VALUES (
				ARRAY['1'::json, '3'::json],
				ARRAY['10'::json, '30'::json],
				('firstname', '{"x":  3}'),
				('secondname', ('subname', '{"x":   3, "y": 30}')),
				'{"bupf":     7}'

			);
		""")
		with self.assertRaises(QueryException) as e:
			node.safe_psql("""
				INSERT INTO test_json_array VALUES (
					ARRAY['1'::json, '4'::json],
					ARRAY['10'::json, '40'::json],
					('firstname', '{"x":  3}'),
					('secondname', ('subname', '{"x":   4, "y": 30}')),
					'{"bupf":     13}'
				);
			""")
		self.assertErrorMessageEquals(
		    e,
		    "duplicate key value violates unique constraint \"test_json_array_ix2\"",
		    "Key (((rec).val ->> 'x'::text), ((rec2).val.val ->> 'y'::text))=(3, 30) already exists.",
		    "DETAIL")
		with self.assertRaises(QueryException) as e:
			node.safe_psql("""
				INSERT INTO test_json_array VALUES (
					ARRAY['1'::json, '5'::json],
					ARRAY['10'::json, '50'::json],
					('firstname', '{"x":  5}'),
					('secondname', ('subname', '{"x":   5, "y": 50}')),
					'{"bupf":     7}'
				);
			""")
		self.assertErrorMessageEquals(
		    e,
		    "duplicate key value violates unique constraint \"test_json_array_ix3\"",
		    "Key ((val ->> 'bupf'::text))=(7) already exists.", "DETAIL")
		with node.connect() as con1:
			con1.execute("SET enable_seqscan = off;")
			self.assertEqual(
			    [([1, 3], [10, 30], '(firstname,"{""x"":  3}")',
			      '(secondname,"(subname,""{""""x"""":   3, """"y"""": 30}"")")',
			      {
			          'bupf': 7
			      }),
			     ([1, 2], [10, 20], '(firstname,"{""x"": 7}")',
			      '(secondname,"(subname,""{""""x"""":  2, """"y"""": 20}"")")',
			      {
			          'bupf': 9
			      })],
			    con1.execute(
			        "SELECT * FROM test_json_array ORDER BY ((rec).val->>'x'), ((rec2).val.val->>'y');"
			    ))

		self.crash_with_os_buffer_loss()

		node.start()
		with node.connect() as con1:
			con1.execute("SET enable_seqscan = off;")
			self.assertEqual(
			    [([1, 3], [10, 30], '(firstname,"{""x"":  3}")',
			      '(secondname,"(subname,""{""""x"""":   3, """"y"""": 30}"")")',
			      {
			          'bupf': 7
			      }),
			     ([1, 2], [10, 20], '(firstname,"{""x"": 7}")',
			      '(secondname,"(subname,""{""""x"""":  2, """"y"""": 20}"")")',
			      {
			          'bupf': 9
			      })],
			    con1.execute(
			        "SELECT * FROM test_json_array ORDER BY ((rec).val->>'x'), ((rec2).val.val->>'y');"
			    ))

		node.stop()

	def test_partial_index_recovery(self):
		node = self.node
		node.start()

		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;

			CREATE TABLE t (
			  id          int  PRIMARY KEY,
			  instance_id uuid,
			  email       varchar(255),
			  phone       varchar(15)
			) USING orioledb;
		""")
		node.safe_psql(f"""
			CREATE INDEX t_ix2 ON t (instance_id DESC, lower((email)::text))
				WHERE ((phone)::text !~ '^[+]');
		""")
		node.safe_psql(f"""
			ALTER TABLE t ALTER COLUMN phone TYPE text;
		""")
		uuids = [str(uuid.uuid4()) for _ in range(10)]
		node.safe_psql(f"""
			INSERT INTO t VALUES (1, '{uuids[0]}', 'a@a.a', '555-000-001');
		""")
		node.safe_psql(f"""
			INSERT INTO t VALUES (2, '{uuids[0]}', 'A@a.a', '555-000-001');
		""")
		for i in range(3, 5):
			node.safe_psql(f"""
				INSERT INTO t VALUES ({i}, '{uuids[1 + i - 3]}', 'C{10-i}@a.a', '555-000-001');
			""")
		for i in range(5, 10):
			node.safe_psql(f"""
				INSERT INTO t VALUES ({i}, '{uuids[3 + i - 5]}', 'C{10-i}@a.a', '555-000-001');
			""")
		expected = [(1, uuids[0], 'a@a.a', '555-000-001'),
		            (2, uuids[0], 'A@a.a', '555-000-001'),
		            (3, uuids[1], 'C7@a.a', '555-000-001'),
		            (4, uuids[2], 'C6@a.a', '555-000-001'),
		            (5, uuids[3], 'C5@a.a', '555-000-001'),
		            (6, uuids[4], 'C4@a.a', '555-000-001'),
		            (7, uuids[5], 'C3@a.a', '555-000-001'),
		            (8, uuids[6], 'C2@a.a', '555-000-001'),
		            (9, uuids[7], 'C1@a.a', '555-000-001')]
		expected = sorted(expected, key=lambda row: row[1], reverse=True)
		self.assertEqual(
		    node.execute("""
			SET enable_seqscan = off;
			SET enable_bitmapscan = off;
			SELECT * FROM t WHERE ((phone)::text !~ '^[+]') ORDER BY instance_id DESC, lower((email)::text);
		"""), expected)
		node.stop(['-m', 'immediate'])
		node.start()
		self.assertEqual(
		    node.execute("""
			SET enable_seqscan = off;
			SET enable_bitmapscan = off;
			SELECT * FROM t WHERE ((phone)::text !~ '^[+]') ORDER BY instance_id DESC, lower((email)::text);
		"""), expected)
		node.stop()

	def test_enum_index_create_database_template(self):
		"""
		The enum cache stores the label of its key inline, and copying it to
		a database created from a template has to turn it back into a key.
		The copy must then serve the new database alone, also for a crash
		recovery replaying rows ordered by the enum.
		"""
		node = self.node
		node.start()
		long_label = 'l' * 63
		# In the enum's sort order: 'sad' renamed, 'ok' added before 'happy'
		labels = ['blue', 'ok', 'happy', long_label]

		node.safe_psql("CREATE DATABASE src;")
		node.safe_psql(
		    "src", """
			CREATE EXTENSION orioledb;
			CREATE TYPE mood AS ENUM ('sad', 'happy');
		""")
		node.safe_psql("src", "ALTER TYPE mood ADD VALUE 'ok' BEFORE 'happy';")
		node.safe_psql("src", "ALTER TYPE mood ADD VALUE '%s';" % long_label)
		node.safe_psql("src", "ALTER TYPE mood RENAME VALUE 'sad' TO 'blue';")
		node.safe_psql(
		    "src", """
			-- enum primary key
			CREATE TABLE o_enum_pk (
				id integer NOT NULL,
				val mood NOT NULL,
				tag integer NOT NULL,
				PRIMARY KEY (val)
			) USING orioledb;

			-- secondary index on enum column
			CREATE TABLE o_enum_sec (
				id integer PRIMARY KEY,
				val mood NOT NULL,
				tag integer NOT NULL
			) USING orioledb;
			CREATE INDEX o_enum_sec_idx ON o_enum_sec (val);

			-- multi-column unique index including enum
			CREATE TABLE o_enum_multi (
				id integer NOT NULL,
				val mood NOT NULL,
				tag integer NOT NULL
			) USING orioledb;
			CREATE UNIQUE INDEX o_enum_multi_idx ON o_enum_multi (val, tag);
		""")
		tables = ['o_enum_pk', 'o_enum_sec', 'o_enum_multi']
		insert = """
			INSERT INTO %s
				SELECT i, (ARRAY['blue', 'ok', 'happy', '%s'])[i %% 4 + 1]::mood,
					   i * 10
				FROM generate_series(%d, %d) i;
		"""
		for table in tables:
			node.safe_psql("src", insert % (table, long_label, 0, 3))

		node.safe_psql("CREATE DATABASE dst TEMPLATE src;")
		# What dst needs must be its own copy
		node.safe_psql("DROP DATABASE src;")

		def rows(ids):
			return [(i, labels[i % 4], i * 10) for i in ids]

		def check(table, ids):
			with node.connect("dst") as con:
				self.assertEqual(
				    con.execute("SELECT id, val::text, tag FROM %s "
				                "ORDER BY id;" % table), rows(ids))
				con.execute("SET enable_seqscan = off;")
				# The index order is the enum's sort order
				self.assertEqual(
				    con.execute("SELECT t.val::text, t.id FROM %s t "
				                "ORDER BY t.val, t.id;" % table),
				    sorted([(labels[i % 4], i) for i in ids],
				           key=lambda r: (labels.index(r[0]), r[1])))
				for label in labels:
					self.assertEqual(
					    con.execute(
					        "SELECT count(*) FROM %s WHERE val = %%s;" % table,
					        (label, ))[0][0],
					    len([i for i in ids if labels[i % 4] == label]))

		for table in tables:
			check(table, range(4))

		# Rows of dst only, for the crash recovery to replay through the
		# copied caches
		for table in tables[1:]:
			node.safe_psql("dst", insert % (table, long_label, 4, 999))
		node.stop(['-m', 'immediate'])
		node.start()

		check('o_enum_pk', range(4))
		for table in tables[1:]:
			check(table, range(1000))

	def test_enum_rename_value_cache_consistency(self):
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE TYPE mood AS ENUM ('sad', 'happy');
			CREATE TABLE o_enum_tbl (
				id int NOT NULL,
				val mood NOT NULL,
				PRIMARY KEY (val, id)
			) USING orioledb;
			INSERT INTO o_enum_tbl VALUES (1, 'sad');
			ALTER TYPE mood RENAME VALUE 'sad' TO 'blue';
			ALTER TYPE mood ADD VALUE 'sad';
		""")
		node.safe_psql("INSERT INTO o_enum_tbl VALUES (3, 'sad');")

		# Verify pg_enum OIDs differ for 'blue' and 'sad'
		oids = node.execute("""
			SELECT enumlabel::text, oid
				FROM pg_enum
				WHERE enumtypid = 'mood'::regtype
				ORDER BY oid;
		""")
		blue_oid = next(r[1] for r in oids if r[0] == 'blue')
		sad_oid = next(r[1] for r in oids if r[0] == 'sad')
		self.assertNotEqual(blue_oid, sad_oid)

		# ENUM_CACHE must map 'sad' to the new OID, not the renamed one
		enum_cache = node.execute(
		    "SELECT orioledb_sys_tree_structure(5, 'ne');")
		cache_str = str(enum_cache)
		self.assertIn('"sad"', cache_str)
		self.assertIn('"blue"', cache_str)
		# There must be no stale entry mapping 'sad' to blue's OID
		self.assertNotIn('oid: %d' % blue_oid,
		                 [l for l in cache_str.split('\\n')
		                  if '"sad"' in l][0])

		# Both labels resolve to correct rows
		self.assertEqual(
		    [(1, 'blue')],
		    node.execute(
		        "SELECT id, val::text FROM o_enum_tbl WHERE val = 'blue';"))
		self.assertEqual(
		    [(3, 'sad')],
		    node.execute(
		        "SELECT id, val::text FROM o_enum_tbl WHERE val = 'sad';"))

		# Verify after crash recovery
		node.stop(['-m', 'immediate'])
		node.start()
		self.assertEqual(
		    [(1, 'blue')],
		    node.execute(
		        "SELECT id, val::text FROM o_enum_tbl WHERE val = 'blue';"))
		self.assertEqual(
		    [(3, 'sad')],
		    node.execute(
		        "SELECT id, val::text FROM o_enum_tbl WHERE val = 'sad';"))

		node.stop()

	def test_enum_alter_checkpoint_crash(self):
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE TYPE mood AS ENUM ('sad', 'happy');
			CREATE TABLE o_enum_tbl (
				id int NOT NULL,
				val mood NOT NULL,
				PRIMARY KEY (val, id)
			) USING orioledb;
			INSERT INTO o_enum_tbl VALUES (1, 'sad'), (2, 'happy');
		""")

		with node.connect() as con1:
			with node.connect() as con2:
				con1_pid = con1.pid
				con1.execute("SET orioledb.enable_stopevents = true;")
				con1.begin()
				con2.execute("""
					SELECT pg_stopevent_set(
						'enum_cache_after_delete_all',
						'true');
				""")

				t1 = ThreadQueryExecutor(
				    con1, """
					ALTER TYPE mood RENAME VALUE 'sad' TO 'blue';
				""")
				t1.start()
				wait_stopevent(node, con1_pid)

				con2.execute("CHECKPOINT;")
				con2.execute("""
					SELECT pg_stopevent_reset(
						'enum_cache_after_delete_all');
				""")
				t1.join()

		node.stop(['-m', 'immediate'])
		node.start()

		self.assertEqual([(1, 'sad'), (2, 'happy')],
		                 node.execute("""
				SELECT id, val::text FROM o_enum_tbl
				ORDER BY id;
			"""))

		node.stop()

	def test_enum_rename_rollback_cache_consistency(self):
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE TYPE mood AS ENUM ('sad', 'happy');
			CREATE TABLE o_enum_tbl (
				id int NOT NULL,
				val mood NOT NULL,
				PRIMARY KEY (val, id)
			) USING orioledb;
			INSERT INTO o_enum_tbl VALUES (1, 'sad'), (2, 'happy');
		""")

		with node.connect() as con:
			con.begin()
			con.execute("ALTER TYPE mood RENAME VALUE 'sad' TO 'blue';")
			con.rollback()

		self.assertEqual([('happy', ), ('sad', )],
		                 node.execute("""
			SELECT enumlabel::text
				FROM pg_enum
				WHERE enumtypid = 'mood'::regtype
				ORDER BY enumlabel;
		"""))
		enum_cache = str(
		    node.execute("SELECT orioledb_sys_tree_structure(5, 'ne');"))
		self.assertNotIn('"blue"', enum_cache)
		self.assertIn('"sad"', enum_cache)

		node.stop(['-m', 'immediate'])
		node.start()

		enum_cache = str(
		    node.execute("SELECT orioledb_sys_tree_structure(5, 'ne');"))
		self.assertNotIn('"blue"', enum_cache)
		self.assertIn('"sad"', enum_cache)

		node.stop()

	def _enum_cache_labels(self, node):
		enum_cache = str(
		    node.execute("SELECT orioledb_sys_tree_structure(5, 'ne');"))
		return re.findall(r'\(\d+, "(\w+)"\), [0-9A-F]+/[0-9A-F]+, N\)',
		                  enum_cache)

	def test_enum_rename_rollback_to_savepoint_cache_consistency(self):
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE TYPE mood AS ENUM ('sad', 'happy');
			CREATE TABLE o_enum_tbl (
				id int NOT NULL,
				val mood NOT NULL,
				PRIMARY KEY (val, id)
			) USING orioledb;
			INSERT INTO o_enum_tbl VALUES (1, 'sad'), (2, 'happy');
		""")

		with node.connect() as con:
			con.begin()
			con.execute("SAVEPOINT s;")
			con.execute("ALTER TYPE mood RENAME VALUE 'sad' TO 'blue';")
			con.execute("ROLLBACK TO SAVEPOINT s;")
			con.execute("ALTER TYPE mood RENAME VALUE 'happy' TO 'glad';")
			con.commit()

		self.assertEqual(['glad', 'sad'], self._enum_cache_labels(node))
		node.stop(['-m', 'immediate'])
		node.start()
		self.assertEqual(['glad', 'sad'], self._enum_cache_labels(node))
		node.stop()

	def test_enum_add_value_rollback_cache_consistency(self):
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE TYPE mood AS ENUM ('sad', 'happy');
			CREATE TABLE o_enum_tbl (
				id int NOT NULL,
				val mood NOT NULL,
				PRIMARY KEY (val, id)
			) USING orioledb;
			INSERT INTO o_enum_tbl VALUES (1, 'sad'), (2, 'happy');
		""")

		with node.connect() as con:
			con.begin()
			con.execute("ALTER TYPE mood ADD VALUE 'meh';")
			con.rollback()

		self.assertEqual(['happy', 'sad'], self._enum_cache_labels(node))
		node.stop(['-m', 'immediate'])
		node.start()
		self.assertEqual(['happy', 'sad'], self._enum_cache_labels(node))
		node.stop()

	# Rows (i, i % 7): ordered by (a, b) they are ordered by id, ordered by b
	# alone they are not.  Recovery compares the keys of the index on c by the
	# class cache entry of comp, so a stale entry misorders the rows it
	# replays.
	COMPOSITE_SETUP = """
		CREATE EXTENSION orioledb;
		CREATE TYPE comp AS (a int, b int);
		CREATE TABLE o_comp (id int PRIMARY KEY, c comp) USING orioledb;
	"""

	def _composite_fill_and_recover(self, node):
		node.safe_psql("""
			CHECKPOINT;
			INSERT INTO o_comp SELECT i, ROW(i, i % 7)::comp
				FROM generate_series(1, 2000) i;
		""")
		node.stop(['-m', 'immediate'])
		node.start()

	def _composite_index_check(self, node, natts=2):
		row_from = "ROW(1000, 0)::comp" if natts == 2 else "ROW(0)::comp"
		order_col = "(c).a" if natts == 2 else "id"
		with node.connect() as con:
			con.execute("SET enable_seqscan = off;")
			con.execute("SET enable_bitmapscan = off;")
			misordered = con.execute(f"""
				SELECT count(*) FROM (
					SELECT k, lag(k) OVER () AS prev FROM (
						SELECT {order_col} AS k FROM o_comp ORDER BY c
					) ordered
				) pairs WHERE k < prev;""")[0][0]
			found = con.execute(
			    f"SELECT count(*) FROM o_comp WHERE c >= {row_from};")[0][0]
		return misordered, found

	def test_composite_drop_attribute_rollback_class_cache(self):
		node = self.node
		node.start()
		node.safe_psql(self.COMPOSITE_SETUP + """
			CREATE INDEX o_comp_c0 ON o_comp (c);
			DROP INDEX o_comp_c0;
		""")

		with node.connect() as con:
			con.begin()
			con.execute("ALTER TYPE comp DROP ATTRIBUTE a;")
			con.rollback()

		node.safe_psql("CREATE INDEX o_comp_c ON o_comp (c);")
		self._composite_fill_and_recover(node)
		self.assertEqual((0, 1001), self._composite_index_check(node))
		node.stop()

	def test_composite_cached_in_rolled_back_transaction(self):
		node = self.node
		node.start()
		node.safe_psql(self.COMPOSITE_SETUP)

		with node.connect() as con:
			con.begin()
			con.execute("ALTER TYPE comp DROP ATTRIBUTE a;")
			con.execute("CREATE INDEX o_comp_tmp ON o_comp (c);")
			con.rollback()

		node.safe_psql("CREATE INDEX o_comp_c ON o_comp (c);")
		self._composite_fill_and_recover(node)
		self.assertEqual((0, 1001), self._composite_index_check(node))
		node.stop()

	def test_composite_altered_and_used_in_one_transaction(self):
		node = self.node
		node.start()
		node.safe_psql(self.COMPOSITE_SETUP)

		# Recovery replays the rows along with the class cache entry the same
		# transaction wrote, before the commit record.
		with node.connect() as con:
			con.begin()
			con.execute("ALTER TYPE comp DROP ATTRIBUTE a;")
			con.execute("CREATE INDEX o_comp_c ON o_comp (c);")
			con.execute("""
				INSERT INTO o_comp SELECT i, ROW(i)::comp
					FROM generate_series(1, 2000) i;""")
			con.commit()
		node.stop(['-m', 'immediate'])
		node.start()
		self.assertEqual((0, 2000), self._composite_index_check(node, natts=1))
		node.stop()

	def test_composite_cache_fill_waits_for_alter(self):
		node = self.node
		node.start()
		node.safe_psql(self.COMPOSITE_SETUP + """
			CREATE INDEX o_comp_c0 ON o_comp (c);
			DROP INDEX o_comp_c0;
		""")

		con1 = node.connect()
		con2 = node.connect()
		try:
			con1.begin()
			con1.execute("ALTER TYPE comp DROP ATTRIBUTE a;")
			con2.execute("SET lock_timeout = '30s';")
			t = ThreadQueryExecutor(con2,
			                        "CREATE INDEX o_comp_c ON o_comp (c);")
			t.start()
			# The index build caches comp and has to wait for the ALTER.
			t.join(timeout=1)
			self.assertTrue(t.is_alive())
			con1.rollback()
			t.join(timeout=30)
			self.assertFalse(t.is_alive())
			con2.commit()
		finally:
			con1.close()
			con2.close()

		self._composite_fill_and_recover(node)
		self.assertEqual((0, 1001), self._composite_index_check(node))
		node.stop()
