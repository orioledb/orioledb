#!/usr/bin/env python3
# coding: utf-8

import glob
import os
import random
import struct
import time

from .base_test import BaseTest
from .base_test import ThreadQueryExecutor
from .base_test import wait_stopevent
from .base_test import wait_checkpointer_stopevent
from .base_test import wait_bgwriter_stopevent, tbl_structure_to_json

INVALID_UNDO_LOCATION = 0x2000000000000000
UNDO_LOG_REGULAR = 0
UNDO_LOG_SYSTEM = 2
# XidFileRec: oxid, kind, four undo stack locations, retainLocation.
XID_REC = struct.Struct('<QI4xQQQQQ')


class CheckpointConcurrentTest(BaseTest):

	def test_checkpoint_on_dropped_table(self):
		node = self.node
		node.append_conf('postgresql.conf',
		                 "orioledb.enable_stopevents = true\n")
		node.start()
		node.safe_psql(
		    'postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		    "CREATE TABLE IF NOT EXISTS o_checkpoint (\n"
		    "	id text NOT NULL,\n"
		    "	PRIMARY KEY (id)\n"
		    ") USING orioledb;\n"
		    "INSERT INTO o_checkpoint\n"
		    "	(SELECT to_char(id, 'fm0000') || repeat('x', 250) FROM generate_series(1, 1000, 1) id);\n"
		)
		con1 = node.connect()
		con2 = node.connect()
		con3 = node.connect()

		con3.execute("SELECT pg_stopevent_set('checkpoint_step',\n"
		             "'$.action == \"walkDownwards\" && "
		             "$.treeName == \"o_checkpoint_pkey\" && "
		             "$.lokey.id > \"0500\"');")

		t1 = ThreadQueryExecutor(con1, "CHECKPOINT;")
		t1.start()
		wait_checkpointer_stopevent(node)

		con2.begin()

		t2 = ThreadQueryExecutor(con2, "DROP TABLE o_checkpoint;")
		t2.start()

		con3.execute("SELECT pg_stopevent_reset('checkpoint_step')")
		con3.execute("CREATE TABLE IF NOT EXISTS o_checkpoint2 (\n"
		             "	id text NOT NULL,\n"
		             "	PRIMARY KEY (id)\n"
		             ") USING orioledb;")
		con3.execute(
		    "INSERT INTO o_checkpoint2\n"
		    "	(SELECT to_char(id, 'fm0000') || repeat('x', 250) FROM generate_series(1, 500, 1) id);\n"
		)
		con3.commit()

		t2.join()
		con2.commit()
		t1.join()

		con1.close()
		con2.close()
		con3.close()
		node.stop()

	def test_checkpoint_concurrent_to_truncate(self):
		node = self.node
		node.append_conf(
		    'postgresql.conf', "checkpoint_flush_after = 0\n"
		    "orioledb.enable_stopevents = true\n")
		node.start()
		node.safe_psql(
		    'postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		    "CREATE TABLE IF NOT EXISTS o_checkpoint (\n"
		    "	id text NOT NULL,\n"
		    "	PRIMARY KEY (id)\n"
		    ") USING orioledb;\n"
		    "INSERT INTO o_checkpoint\n"
		    "	(SELECT to_char(id, 'fm0000') || repeat('x', 1000) FROM generate_series(1, 1000, 1) id);\n"
		)
		con1 = node.connect()
		con2 = node.connect()

		con2.execute("SELECT pg_stopevent_set('checkpoint_writeback',\n"
		             "'$.treeName == \"o_checkpoint_pkey\"');")

		t1 = ThreadQueryExecutor(con1, "CHECKPOINT;")
		t1.start()
		wait_checkpointer_stopevent(node)

		node.safe_psql("TRUNCATE o_checkpoint;")

		con2.execute("SELECT pg_stopevent_reset('checkpoint_writeback')")
		con2.close()

		t1.join()

		con1.close()
		node.stop()

	def test_checkpoint_load_btree_after_truncate(self):
		node = self.node
		node.append_conf(
		    'postgresql.conf', "shared_preload_libraries = orioledb\n"
		    "checkpoint_timeout = 1d\n"
		    "orioledb.main_buffers = 8MB\n"
		    "orioledb.enable_stopevents = true\n"
		    "bgwriter_delay = 400\n")
		node.start()
		node.safe_psql(
		    'postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		    "CREATE TABLE IF NOT EXISTS o_first (\n"
		    "	id int NOT NULL,\n"
		    "	PRIMARY KEY (id)\n"
		    ") USING orioledb;\n"
		    "CREATE TABLE IF NOT EXISTS o_second (\n"
		    "	id text  NOT NULL\n"
		    ") USING orioledb;\n"
		    "INSERT INTO o_second VALUES ('abc');\n")

		con1 = node.connect()
		con2 = node.connect()

		# changes table relnode
		con2.execute("TRUNCATE o_first;")
		con2.execute("SELECT pg_stopevent_set('checkpoint_table_start',\n"
		             "format(E'$.table.reloid == \\045s',\n"
		             "'o_second'::regclass::oid)::jsonpath);")
		con2.commit()

		# loads unused before o_second
		t1 = ThreadQueryExecutor(con1, "CHECKPOINT;")
		t1.start()
		wait_checkpointer_stopevent(node)

		con2.execute("SELECT pg_stopevent_reset('checkpoint_table_start')")
		t1.join()

		con1.execute("CHECKPOINT")
		con1.execute("CHECKPOINT")
		con1.execute("CHECKPOINT")

		con1.close()
		con2.close()
		node.stop()

	def test_checkpoint_create_table(self):
		node = self.node
		node.append_conf('postgresql.conf',
		                 "orioledb.enable_stopevents = true\n")
		node.start()
		node.safe_psql(
		    'postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		    "CREATE TABLE IF NOT EXISTS o_checkpoint (\n"
		    "	id text NOT NULL,\n"
		    "	PRIMARY KEY (id)"
		    ") USING orioledb;\n"
		    "INSERT INTO o_checkpoint\n"
		    "	(SELECT to_char(id, 'fm0000') || repeat('x', 250) FROM generate_series(1, 1000, 1) id);\n"
		)
		con1 = node.connect()
		con2 = node.connect()
		con3 = node.connect()

		con3.execute("SELECT pg_stopevent_set('checkpoint_step',\n"
		             "'$.action == \"walkDownwards\" && "
		             "$.treeName == \"o_checkpoint_pkey\" && "
		             "$.lokey.id > \"0250\"');")

		t1 = ThreadQueryExecutor(con1, "CHECKPOINT;")
		t1.start()
		wait_checkpointer_stopevent(node)

		con2.begin()
		con2.execute("CREATE TABLE IF NOT EXISTS o_checkpoint2 (\n"
		             "	id text NOT NULL,\n"
		             "	PRIMARY KEY (id)\n"
		             ") USING orioledb;")
		con2.execute("SELECT * FROM o_checkpoint2;")
		con2.commit()

		con3.execute("SELECT pg_stopevent_reset('checkpoint_step')")
		t1.join()
		con1.execute("CHECKPOINT;")
		con1.execute("CHECKPOINT;")
		con1.execute("CHECKPOINT;")

		con1.close()
		con2.close()
		con3.close()
		node.stop()

	def test_checkpoint_primary_insert_commit(self):
		node = self.node
		node.append_conf(
		    'postgresql.conf', "checkpoint_timeout = 1d\n"
		    "orioledb.enable_stopevents = true\n")
		node.start()
		node.safe_psql(
		    'postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		    "CREATE TABLE IF NOT EXISTS o_checkpoint (\n"
		    "	id int NOT NULL,\n"
		    "	secid int NOT NULL,\n"
		    "	PRIMARY KEY (id)\n"
		    ") USING orioledb;\n"
		    "CREATE UNIQUE INDEX o_checkpoint_ix1 ON o_checkpoint (secid);\n"
		    "INSERT INTO o_checkpoint VALUES (0, 1);\n")
		con1 = node.connect()
		con2 = node.connect()

		con2.execute("SELECT pg_stopevent_set('checkpoint_index_start',\n"
		             "'$.treeName == \"o_checkpoint_ix1\"');")
		t1 = ThreadQueryExecutor(con1, "CHECKPOINT;")
		t1.start()

		con2.begin()
		con2.execute("INSERT INTO o_checkpoint VALUES (1, 2);")
		con2.commit()

		con2.execute("SELECT pg_stopevent_reset('checkpoint_index_start');")
		t1.join()
		con1.close()
		con2.close()
		node.stop(['-m', 'immediate'])

		node.start()
		con1 = node.connect()
		self.assertEqual(
		    con1.execute("SELECT COUNT(*) FROM o_checkpoint;")[0][0], 2)
		con1.close()

	def test_checkpoint_rightlink_ok(self):
		node = self.node
		node.start()
		node.safe_psql(
		    'postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		    "CREATE TABLE IF NOT EXISTS o_checkpoint (\n"
		    "	id text NOT NULL,\n"
		    "	PRIMARY KEY (id)\n"
		    ") USING orioledb;\n")
		node.safe_psql(
		    'postgres', "INSERT INTO o_checkpoint\n"
		    "	(SELECT to_char(id, 'fm0000') || repeat('x', 2500) FROM generate_series(10, 26, 4) id);\n"
		)
		con1 = node.connect()
		connection1_pid = con1.pid
		con2 = node.connect()
		con3 = node.connect()

		con1.execute("SET orioledb.enable_stopevents = true;")
		con2.execute("SELECT pg_stopevent_set('page_split', 'true');")

		t1 = ThreadQueryExecutor(
		    con1, "INSERT INTO o_checkpoint\n"
		    "(SELECT to_char(id, 'fm0000') || repeat('x', 2500) FROM generate_series(27, 27, 1) id);"
		)
		t1.start()
		wait_stopevent(node, connection1_pid)

		t2 = ThreadQueryExecutor(con3, "CHECKPOINT;")
		t2.start()

		con2.execute("SELECT pg_stopevent_reset('page_split');")
		t1.join()
		t2.join()
		con1.commit()

		con1.close()
		con2.close()
		con3.close()
		node.stop(['-m', 'immediate'])

		node.start()
		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_checkpoint;")[0][0], 6)
		node.stop()

	def test_concurrent_compress_eviction_change_compressed_size(self):
		node = self.node
		node.append_conf(
		    'postgresql.conf', """
						 checkpoint_timeout = 1d
						 orioledb.debug_disable_bgwriter = true
						 orioledb.main_buffers = 8MB
						 log_min_messages = notice
						 orioledb.enable_stopevents = true
						 """)
		node.start()  # start PostgreSQL
		node.safe_psql(
		    'postgres', """
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE IF NOT EXISTS o_test (
				key SERIAL NOT NULL,
				val int NOT NULL,
				PRIMARY KEY (key)
			) USING orioledb;
			CREATE TABLE IF NOT EXISTS o_evicted (
				id int NOT NULL,
				val int NOT NULL,
				PRIMARY KEY (id)
			) USING orioledb WITH (compress = 10);""")
		con1 = node.connect()
		con2 = node.connect()

		con1.execute(
		    "INSERT INTO o_evicted (SELECT id, id + 1 FROM generate_series(0, 150000, 5) id);\n"
		)
		con1.commit()

		con1.execute("SELECT pg_stopevent_set('checkpoint_step',\n"
		             "'$.action == \"walkDownwards\" && "
		             "$.treeName == \"o_evicted_pkey\" && "
		             "$.lokey.id > 100000');")
		t1 = ThreadQueryExecutor(con2, "CHECKPOINT;")
		t1.start()
		wait_checkpointer_stopevent(node)

		n = 200000
		con1.execute("INSERT INTO o_test (val)\n"
		             "	(SELECT val FROM generate_series(%s, %s, 1) val);\n" %
		             (str(1), str(n)))
		con1.commit()

		con1.execute(
		    "INSERT INTO o_evicted (SELECT id, id + 1 FROM generate_series(1, 100000, 5) id);\n"
		)
		con1.commit()
		node.execute("SELECT * FROM o_test;")

		con1.execute(
		    "INSERT INTO o_evicted (SELECT id, id + 1 FROM generate_series(2, 100000, 5) id);\n"
		)
		con1.commit()
		node.execute("SELECT * FROM o_test;")

		con1.execute(
		    "INSERT INTO o_evicted (SELECT id, id + 1 FROM generate_series(3, 100000, 5) id);\n"
		)
		con1.commit()
		node.execute("SELECT * FROM o_test;")

		con1.execute(
		    "INSERT INTO o_evicted (SELECT id, id + 1 FROM generate_series(4, 50000, 5) id);\n"
		)
		con1.commit()
		node.execute("SELECT * FROM o_test;")

		con1.execute("SELECT pg_stopevent_reset('checkpoint_step');")
		t1.join()
		con1.close()
		con2.close()
		node.stop(['-m', 'immediate'])

		node.append_conf('postgresql.conf', "orioledb.main_buffers = 16MB\n")
		node.start()
		node.execute("CHECKPOINT;")
		self.assertEqual(
		    node.execute("SELECT COUNT(*) FROM o_evicted;")[0][0], 100001)
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_evicted'::regclass)")[0]
		    [0])

	def test_concurrent_compress_create_map_eviction(self):
		node = self.node
		node.append_conf(
		    'postgresql.conf', "orioledb.main_buffers = 16MB\n"
		    "log_min_messages = notice\n"
		    "orioledb.enable_stopevents = true\n")
		node.start()  # start PostgreSQL
		node.safe_psql(
		    'postgres', """
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE IF NOT EXISTS o_evicted1 (
				id int NOT NULL,
				val int NOT NULL,
				PRIMARY KEY (id)
			) USING orioledb WITH (compress = 10);
			CREATE TABLE IF NOT EXISTS o_evicted2 (
				id int NOT NULL,
				val int NOT NULL,
				PRIMARY KEY (id)
			) USING orioledb WITH (compress = 10);
			CREATE INDEX o_evicted2_ix2 ON o_evicted2 (val);
			CREATE TABLE IF NOT EXISTS o_test (
				key SERIAL NOT NULL,
				val int NOT NULL,
				PRIMARY KEY (key)
			) USING orioledb;""")
		con1 = node.connect()
		con2 = node.connect()

		con1.execute(
		    "INSERT INTO o_evicted1 (SELECT id, id + 1 FROM generate_series(0, 150000, 5) id);\n"
		)
		con1.commit()
		con1.execute(
		    "INSERT INTO o_evicted2 (SELECT id, id + 1 FROM generate_series(0, 150000, 5) id);\n"
		)
		con1.commit()

		n = 200000
		con1.execute("INSERT INTO o_test (val)\n"
		             "	(SELECT val FROM generate_series(%s, %s, 1) val);\n" %
		             (str(1), str(n)))
		con1.commit()

		con1.execute("CHECKPOINT;")

		con1.execute(
		    "INSERT INTO o_evicted1 (SELECT id, id + 1 FROM generate_series(1, 100000, 5) id);\n"
		)
		con1.commit()
		con1.execute(
		    "INSERT INTO o_evicted2 (SELECT id, id + 1 FROM generate_series(1, 100000, 5) id);\n"
		)
		con1.commit()
		node.execute("SELECT * FROM o_test;")

		con1.execute(
		    "INSERT INTO o_evicted1 (SELECT id, id + 1 FROM generate_series(2, 100000, 5) id);\n"
		)
		con1.commit()
		con1.execute(
		    "INSERT INTO o_evicted2 (SELECT id, id + 1 FROM generate_series(2, 100000, 5) id);\n"
		)
		con1.commit()
		node.execute("SELECT * FROM o_test;")

		con1.execute("CHECKPOINT;")

		con1.execute("SELECT pg_stopevent_set('before_blkno_lock', 'true');")
		t1 = ThreadQueryExecutor(con2, "CHECKPOINT;")
		t1.start()
		wait_checkpointer_stopevent(node)

		con1.execute(
		    "INSERT INTO o_evicted1 (SELECT id, id + 1 FROM generate_series(3, 100000, 5) id);\n"
		)
		con1.commit()
		con1.execute(
		    "INSERT INTO o_evicted2 (SELECT id, id + 1 FROM generate_series(3, 100000, 5) id);\n"
		)
		con1.commit()
		node.execute("SELECT * FROM o_test;")

		con1.execute(
		    "INSERT INTO o_evicted1 (SELECT id, id + 1 FROM generate_series(4, 50000, 5) id);\n"
		)
		con1.commit()
		con1.execute(
		    "INSERT INTO o_evicted2 (SELECT id, id + 1 FROM generate_series(4, 50000, 5) id);\n"
		)
		con1.commit()
		node.execute("SELECT * FROM o_test;")

		con1.execute("SELECT pg_stopevent_reset('before_blkno_lock');")
		t1.join()
		con1.close()
		con2.close()
		node.stop(['-m', 'immediate'])

		node.append_conf('postgresql.conf', "orioledb.main_buffers = 16MB\n")
		node.start()
		node.execute("CHECKPOINT;")
		self.assertEqual(
		    node.execute("SELECT COUNT(*) FROM o_evicted1;")[0][0], 100001)
		self.assertEqual(
		    node.execute("SELECT COUNT(*) FROM o_evicted2;")[0][0], 100001)
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_evicted1'::regclass)")
		    [0][0])
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_evicted2'::regclass)")
		    [0][0])
		node.execute("CHECKPOINT;")
		node.execute("CHECKPOINT;")

	def test_checkpoint_concurrent_bruteforce_eviction_load(self):
		node = self.node
		node.append_conf('postgresql.conf', "orioledb.main_buffers = 8MB\n")
		node.start()  # start PostgreSQL
		node.safe_psql('postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;")
		for t in range(0, 40):
			node.safe_psql(
			    'postgres', "CREATE TABLE IF NOT EXISTS t%d (\n"
			    "	val text\n"
			    ") USING orioledb;" % t)
			node.safe_psql(
			    'postgres', "INSERT INTO t%d\n"
			    "	(SELECT 'zzzzzzzzzzzzzzzz' || id FROM generate_series(1, 10000, 1) id);\n"
			    % (t))

		con1 = node.connect()

		for i in range(0, 10):
			t1 = ThreadQueryExecutor(con1, "CHECKPOINT;")
			t1.start()
			for j in range(0, 3):
				node.safe_psql('postgres',
				               "SELECT * FROM t%d;" % random.randint(0, 9))
			t1.join()

		con1.close()
		node.stop()

	def test_checkpoint_autonomous_evict_random(self):
		node = self.node
		node.append_conf(
		    'postgresql.conf', "log_min_messages = notice\n"
		    "checkpoint_timeout = 1d\n"
		    "orioledb.main_buffers = 48MB\n"
		    "orioledb.enable_stopevents = true\n"
		    "max_parallel_workers_per_gather = 0\n")
		node.start()
		node.safe_psql('postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;")
		node.safe_psql(
		    'postgres', """CREATE TABLE IF NOT EXISTS o_checkpoint (
										id text NOT NULL,
										PRIMARY KEY (id)
									) USING orioledb;""")
		node.safe_psql(
		    'postgres',
		    "INSERT INTO o_checkpoint (SELECT to_char(id, 'fm0000') || repeat('x', 2500) FROM generate_series(3500,7000,100) id);"
		)

		con1 = node.connect()
		con2 = node.connect()
		con3 = node.connect()

		con3.execute(
		    "SELECT pg_stopevent_set('checkpoint_step',\n"
		    "'$.action == \"walkUpwards\" && "
		    "$.treeName == \"o_checkpoint_pkey\" && "
		    "($.nextKey.value.id > \"%d\" || $.nextKey.type == \"greatest\")');"
		    % (random.randint(3500, 7000)))

		t1 = ThreadQueryExecutor(con1, "CHECKPOINT;")
		t1.start()
		wait_checkpointer_stopevent(node)

		con2.begin()
		for i in range(3500, 7200, 100):
			con2.execute(
			    "INSERT INTO o_checkpoint (SELECT to_char(id, 'fm0000') || repeat('y', 2500) FROM generate_series(%s, %s) id);"
			    % (str(i), str(i + 99)))
		con2.commit()

		con3.execute("SELECT pg_stopevent_reset('checkpoint_step')")
		t1.join()

		con1.close()
		con2.close()
		con3.close()
		node.stop(['-m', 'immediate'])

		node.append_conf("postgresql.conf", "orioledb.main_buffers = 64MB\n")
		node.start()
		node.safe_psql("SELECT * FROM o_checkpoint;")
		self.assertEqual(
		    node.execute("SELECT COUNT(*) FROM o_checkpoint;")[0][0], 3736)
		node.safe_psql('postgres', "CHECKPOINT;")
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_checkpoint'::regclass)")
		    [0][0])
		node.stop()

	def test_checkpoint_concurrent_io(self):
		node = self.node
		node.append_conf(
		    'postgresql.conf', """
							checkpoint_timeout = 1d
							orioledb.debug_disable_bgwriter = true
							orioledb.enable_stopevents = true
						 """)

		node.start()
		node.safe_psql("CREATE EXTENSION IF NOT EXISTS orioledb;")
		node.safe_psql("""
			CREATE TABLE IF NOT EXISTS o_checkpoint (
				id text NOT NULL,
				PRIMARY KEY (id)
			) USING orioledb;
		""")

		con1 = node.connect()
		con2 = node.connect()
		con3 = node.connect()

		con2_pid = con2.pid

		con1.execute("""
			INSERT INTO o_checkpoint (SELECT to_char(id, 'fm0000') ||
									  repeat('x', 2500)
									  FROM generate_series(1,50) id);
		""")
		con1.commit()
		con1.execute("""
			SELECT pg_stopevent_set('after_ionum_set',
									'$.treeName == "o_checkpoint_pkey" &&
									 $.level == 1 &&
									 $.hikey.id like_regex "^0007"');
		""")
		t2 = ThreadQueryExecutor(
		    con2, """
			SELECT orioledb_write_pages('o_checkpoint'::regclass);
		""")
		t2.start()
		wait_stopevent(node, con2_pid)

		con1.execute("""
			SELECT pg_stopevent_set('checkpoint_step',
									'$.treeName == "o_checkpoint_pkey" &&
									 $.level == 2 &&
									 $.action == "walkDownwards" &&
									 $.lokey == null');
		""")

		t3 = ThreadQueryExecutor(con3, """
			CHECKPOINT;
		""")
		t3.start()

		wait_checkpointer_stopevent(node)
		con1.execute("SELECT pg_stopevent_reset('checkpoint_step');")
		con1.execute("SELECT pg_stopevent_reset('after_ionum_set')")

		t2.join()
		t3.join()

		con1.close()
		con2.close()
		con3.close()
		node.stop(['-m', 'immediate'])

		node.start()
		self.assertEqual(
		    node.execute("SELECT COUNT(*) FROM o_checkpoint;")[0][0], 50)
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_checkpoint'::regclass)")
		    [0][0])
		node.stop()

	def test_checkpoint_concurrent_io_rightmost(self):
		node = self.node
		node.append_conf(
		    'postgresql.conf', """
							checkpoint_timeout = 1d
							orioledb.debug_disable_bgwriter = true
							orioledb.enable_stopevents = true
						 """)

		node.start()
		node.safe_psql("CREATE EXTENSION IF NOT EXISTS orioledb;")
		node.safe_psql("""
			CREATE TABLE IF NOT EXISTS o_checkpoint (
				id text NOT NULL,
				PRIMARY KEY (id)
			) USING orioledb;
		""")

		con1 = node.connect()
		con2 = node.connect()
		con3 = node.connect()

		con2_pid = con2.pid

		con1.execute("""
			INSERT INTO o_checkpoint (SELECT to_char(id, 'fm0000') ||
									  repeat('x', 2500)
									  FROM generate_series(1,50) id);
		""")
		con1.commit()
		con1.execute("""
			SELECT pg_stopevent_set('after_ionum_set',
									'$.treeName == "o_checkpoint_pkey" &&
									 $.level == 1 &&
									 $.hikey == null');
		""")

		t2 = ThreadQueryExecutor(
		    con2, """
			SELECT orioledb_write_pages('o_checkpoint'::regclass);
		""")
		t2.start()
		wait_stopevent(node, con2_pid)

		con1.execute("""
			SELECT pg_stopevent_set('checkpoint_step',
									'$.treeName == "o_checkpoint_pkey" &&
									 $.level == 0 &&
									 $.action == "walkUpwards" &&
									 $.nextKey.type == "greatest"');
		""")
		t3 = ThreadQueryExecutor(con3, """
			CHECKPOINT;
		""")
		t3.start()

		wait_checkpointer_stopevent(node)
		con1.execute("SELECT pg_stopevent_reset('checkpoint_step')")
		con1.execute("SELECT pg_stopevent_reset('after_ionum_set')")

		t3.join()

		con1.close()
		con2.close()
		con3.close()
		node.stop(['-m', 'immediate'])

		node.start()
		self.assertEqual(
		    node.execute("SELECT COUNT(*) FROM o_checkpoint;")[0][0], 50)
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_checkpoint'::regclass)")
		    [0][0])
		node.stop()

	def test_checkpoint_autonomous_page_hikey(self):
		node = self.node
		node.append_conf('postgresql.conf',
		                 "orioledb.enable_stopevents = true\n")
		node.start()

		node.safe_psql(
		    'postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		    "CREATE TABLE IF NOT EXISTS o_checkpoint (\n"
		    "	id text NOT NULL,\n"
		    "	PRIMARY KEY (id)\n"
		    ") USING orioledb\n")
		node.safe_psql(
		    'postgres', "INSERT INTO o_checkpoint\n"
		    "	(SELECT to_char(id, 'fm0000') || repeat('x', 1000) FROM generate_series(0, 3000, 20) id);\n"
		)

		con1 = node.connect()
		con2 = node.connect()
		con3 = node.connect()

		con3.execute("SELECT pg_stopevent_set('checkpoint_step',\n"
		             "'$.action == \"walkDownwards\" && "
		             "$.treeName == \"o_checkpoint_pkey\" && "
		             "$.lokey.id > \"0960\" &&"
		             "$.level == 1');")

		t1 = ThreadQueryExecutor(con1, "CHECKPOINT;")
		t1.start()

		wait_checkpointer_stopevent(node)

		node.safe_psql(
		    "INSERT INTO o_checkpoint\n"
		    "(SELECT to_char(id, 'fm0000') || repeat('x', 1000) FROM generate_series(1555, 1441, -1) id WHERE id % 20 != 0);"
		)
		node.safe_psql(
		    "INSERT INTO o_checkpoint\n"
		    "(SELECT to_char(id, 'fm0000') || repeat('x', 1000) FROM generate_series(1780, 1810, 1) id WHERE id % 20 != 0);"
		)

		node.safe_psql(
		    "DELETE FROM o_checkpoint WHERE id > '1441' and id < '2116';")

		con3.execute("SELECT pg_stopevent_reset('checkpoint_step')")

		t1.join()

		tbl_structure_json = tbl_structure_to_json(
		    con3.execute(
		        "SELECT orioledb_tbl_structure('o_checkpoint'::regclass, 'nue', 4);"
		    )[0][0].replace('x' * 1000, 'xxx'))

		# The node with '1680xxx' hikey and its left neighbor should be sparse.
		# OrioleDB couldn't merge it due to an autonomous page.
		level1 = tbl_structure_json["o_checkpoint_pkey"][1]
		key1551_issparse = False
		key1680_issparse = False
		for key, value in level1.items():
			if "hikey" in value and value["hikey"] == "('1680xxx')":
				if "is_sparse" in value:
					key1680_issparse = value["is_sparse"]

				for key_left in reversed(range(key)):
					if key_left in level1:
						value_left = level1[key_left]

						if "is_sparse" in value_left:
							key1551_issparse = level1[key_left]["is_sparse"]
						self.assertEqual(value_left["hikey"], "('1551xxx')")

						break

				break

		self.assertTrue(key1551_issparse)
		self.assertTrue(key1680_issparse)

		self.assertEqual(
		    node.execute("SELECT COUNT(*) FROM o_checkpoint;")[0][0], 118)

		node.execute("SELECT orioledb_tbl_check('o_checkpoint'::regclass)"
		             )  # no errors, can be true or false
		node.safe_psql("CHECKPOINT;")

		# no incomplete split
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_checkpoint'::regclass)")
		    [0][0])

		con1.close()
		con2.close()
		con3.close()

	def test_commit_during_checkpoint_retain_per_undo_log(self):
		"""A transaction that commits while a checkpoint writes the xid file
		leaves a record per undo log there, and recovery retains each log's
		undo from the location in its record.  An UPDATE has no system undo,
		so its system record must not ask to retain any: carrying the row
		undo location instead makes recovery publish a system retain that
		protects nothing, and a TRUNCATE committed in the same window then
		loses the system undo its commit replay reads."""
		node = self.node
		node.append_conf('postgresql.conf',
		                 "orioledb.enable_stopevents = true\n")
		node.start()
		node.safe_psql("CREATE EXTENSION IF NOT EXISTS orioledb;\n"
		               "CREATE TABLE o_other (id int PRIMARY KEY, v text) "
		               "USING orioledb;\n"
		               "INSERT INTO o_other SELECT g, 'x' "
		               "FROM generate_series(1, 1000) g;\n")
		node.safe_psql("CHECKPOINT;")

		con = node.connect()
		con.begin()
		con.execute("UPDATE o_other SET v = 'y' WHERE id <= 10;")
		oxid = con.execute("SELECT orioledb_get_current_oxid();")[0][0]
		node.safe_psql("INSERT INTO o_other VALUES (0, 'z');")

		ctl = node.connect()
		ctl.execute("SELECT pg_stopevent_set('checkpoint_table_start',\n"
		            "format(E'$.table.reloid == \\045s',\n"
		            "'o_other'::regclass::oid)::jsonpath);")
		ctl.commit()

		con_ck = node.connect()
		t_ck = ThreadQueryExecutor(con_ck, "CHECKPOINT;")
		t_ck.start()
		wait_checkpointer_stopevent(node)

		# The xid file is open, and the checkpointer has not reached our
		# process yet, so the commit writes our records itself.
		con.commit()
		con.close()

		ctl.execute("SELECT pg_stopevent_reset('checkpoint_table_start');")
		t_ck.join()
		con_ck.close()
		ctl.close()

		xid_files = sorted(
		    glob.glob(os.path.join(node.data_dir, 'orioledb_data', '*.xid')),
		    key=lambda p: int(os.path.basename(p).split('.')[0]))
		self.assertTrue(xid_files)
		with open(xid_files[-1], 'rb') as f:
			data = f.read()
		count = struct.unpack_from('<I', data, 0)[0]
		retain = {}
		for i in range(count):
			rec = XID_REC.unpack_from(data, 4 + i * XID_REC.size)
			if rec[0] == oxid:
				retain[rec[1]] = rec[6]

		self.assertNotEqual(
		    retain.get(UNDO_LOG_REGULAR, INVALID_UNDO_LOCATION),
		    INVALID_UNDO_LOCATION)
		self.assertEqual(retain.get(UNDO_LOG_SYSTEM), INVALID_UNDO_LOCATION)
		node.stop()

	def test_leaf_merges_behind_checkpoint_walk(self):
		"""Leaf merges behind the checkpoint walk must count in its header.

		The checkpoint image keeps the leaves it wrote before they were
		merged, so a header taking only the live leafPagesNum undercounts
		the image.  Recovery then merges those leaves again and wraps the
		counter: an assertion failure, or a table reported as terabytes.
		"""
		node = self.node
		node.append_conf('postgresql.conf',
		                 "orioledb.enable_stopevents = true\n")
		node.start()
		node.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE TABLE o_test (
				id integer PRIMARY KEY,
				val text
			) USING orioledb;""")

		con1 = node.connect()
		con2 = node.connect()
		con3 = node.connect()
		con1.begin()
		con1.execute("INSERT INTO o_test SELECT id, repeat('x', 200)"
		             " FROM generate_series(1, 20000) id;")

		con3.execute("SELECT pg_stopevent_set('checkpoint_step',"
		             " '$.action == \"walkDownwards\" &&"
		             " $.treeName == \"o_test_pkey\" &&"
		             " $.lokey.id > 19000');")
		t1 = ThreadQueryExecutor(con2, "CHECKPOINT;")
		t1.start()
		wait_checkpointer_stopevent(node)

		# Merges the leaves the checkpoint has already written.
		con1.rollback()

		con3.execute("SELECT pg_stopevent_reset('checkpoint_step');")
		t1.join()
		con1.close()
		con2.close()
		con3.close()

		node.stop(['-m', 'immediate'])
		node.start()
		node.safe_psql("CHECKPOINT;")
		self.assertEqual(node.execute("SELECT count(*) FROM o_test;")[0][0], 0)
		self.assertLess(
		    node.execute("SELECT pg_relation_size('o_test');")[0][0],
		    1024 * 1024 * 1024)
		node.stop()

	def test_leaf_merges_between_walk_end_and_header_read(self):
		"""A merge landing as the walk finishes must wait for the header.

		The checkpointer reads leafPagesNum for the map header under the
		exclusive copyBlknoLock.  A merge of a leaf the walk has already
		written must not slip in before that read without counting itself.
		"""
		node = self.node
		node.append_conf('postgresql.conf',
		                 "orioledb.enable_stopevents = true\n")
		node.start()
		node.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE TABLE o_test (
				id integer PRIMARY KEY,
				val text
			) USING orioledb;""")

		con1 = node.connect()
		con2 = node.connect()
		con3 = node.connect()
		con1.begin()
		con1.execute("INSERT INTO o_test SELECT id, repeat('x', 200)"
		             " FROM generate_series(1, 20000) id;")
		con1_pid = con1.pid

		con3.execute("SELECT pg_stopevent_set('checkpoint_header_read',"
		             " 'true');")
		t1 = ThreadQueryExecutor(con2, "CHECKPOINT;")
		t1.start()
		wait_checkpointer_stopevent(node)

		# The whole tree is written; merge its leaves while the checkpointer
		# holds copyBlknoLock.  The rollback has to wait for the lock.
		t2 = ThreadQueryExecutor(con1, "ROLLBACK;")
		t2.start()
		for _ in range(100):
			if not t2.is_alive() or node.execute(
			    "SELECT wait_event FROM pg_stat_activity WHERE pid = %d;" %
			    con1_pid)[0][0] == 'CopyBlknoTranche':
				break
			time.sleep(0.1)

		con3.execute("SELECT pg_stopevent_reset('checkpoint_header_read');")
		t1.join()
		t2.join()
		con1.close()
		con2.close()
		con3.close()

		node.stop(['-m', 'immediate'])
		node.start()
		node.safe_psql("CHECKPOINT;")
		self.assertEqual(node.execute("SELECT count(*) FROM o_test;")[0][0], 0)
		self.assertLess(
		    node.execute("SELECT pg_relation_size('o_test');")[0][0],
		    1024 * 1024 * 1024)
		node.stop()

	def test_leaf_splits_and_merges_behind_checkpoint_walk(self):
		node = self.node
		node.append_conf(
		    'postgresql.conf', """
			orioledb.enable_stopevents = true
			checkpoint_timeout = 1d
			autovacuum = off
		""")
		node.start()
		node.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE TABLE o_test (id integer PRIMARY KEY, val text)
				USING orioledb;
			INSERT INTO o_test
				SELECT id, repeat('x', 200)
				FROM generate_series(1, 20000, 2) id;
			UPDATE o_test SET val = repeat('y', 200);
		""")
		size_query = "SELECT pg_relation_size('o_test');"
		size_before = node.execute(size_query)[0][0]
		datoid, relnode = node.execute("""
			SELECT oid, pg_relation_filenode('o_test_pkey')
			FROM pg_database WHERE datname = current_database();
		""")[0]

		with node.connect() as control, node.connect() as checkpoint:
			control.execute("""
				SELECT pg_stopevent_set('checkpoint_step',
					'$.action == "walkDownwards" &&
					 $.treeName == "o_test_pkey" && $.lokey.id > 19000');
			""")
			checkpoint_thread = ThreadQueryExecutor(checkpoint, "CHECKPOINT;")
			checkpoint_thread.start()
			wait_checkpointer_stopevent(node)

			# Split leaves the walk has already passed, then roll back so
			# that merges can retire those newly created leaves.
			with node.connect() as writer:
				writer.begin()
				writer.execute("""
					INSERT INTO o_test
						SELECT id, repeat('z', 200)
						FROM generate_series(2, 18000, 2) id;
				""")
				size_after_insert = writer.execute(size_query)[0][0]
				writer.rollback()

			control.execute("SELECT pg_stopevent_reset('checkpoint_step');")
			checkpoint_thread.join()

		self.assertGreater(size_after_insert, size_before)

		# The insert and rollback were behind the walk, so the image still
		# has the original leaves.  Read leafPagesNum from CheckpointFileHeader
		# before crash recovery can change the live count by replaying WAL.
		map_dir = os.path.join(node.data_dir, 'orioledb_data', str(datoid))
		map_files = glob.glob(os.path.join(map_dir, f'{relnode}-*.map'))
		map_path, = map_files
		header = struct.Struct('=5QI')
		with open(map_path, 'rb') as f:
			saved_leaves = header.unpack(f.read(header.size))[-1]
		self.assertEqual(saved_leaves * 8192, size_before)

		self.crash_with_os_buffer_loss()
		node.start()
		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_test;")[0][0], 10000)
		size_after_replay = node.execute(size_query)[0][0]
		self.crash_with_os_buffer_loss()
		node.start()
		self.assertEqual(node.execute(size_query)[0][0], size_after_replay)
		node.stop()
