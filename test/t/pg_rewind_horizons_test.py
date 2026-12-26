import copy
from itertools import chain
from collections import Counter
import os
import re
from shutil import rmtree
import socket
import struct
import subprocess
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


class PgRewindHorizonsTest(PgRewindBase):

	def check_rewind_target_row_locks(self,
	                                  target_updates,
	                                  wal_level='replica'):
		with self.node as target:
			self.enable_archive(target)
			target.append_conf(wal_level=wal_level)
			target.start()
			target.safe_psql("""
                CREATE EXTENSION orioledb;
                SELECT pg_create_physical_replication_slot('replica');
                CREATE TABLE o_test (id int PRIMARY KEY, val int, pad text) USING orioledb;
                INSERT INTO o_test SELECT i, 0, repeat('x', 500) FROM generate_series(1, 200) i;
            """)
			with self.getReplica() as source:
				source.append_conf(primary_slot_name='replica')
				source.start()
				target.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(source)
				source.promote()
				source.safe_psql("CHECKPOINT;")

				if target_updates:
					target.safe_psql(
					    "UPDATE o_test SET val = 1 WHERE id = 200;")
				for key in range(100, 112):
					target.safe_psql(
					    f"SELECT id FROM o_test WHERE id = {key} FOR UPDATE;")
				if not target_updates:
					target.safe_psql("CHECKPOINT;")

				connections = []
				try:
					for key in range(1, 7):
						conn = source.connect()
						connections.append(conn)
						conn.begin()
						conn.execute(
						    f"UPDATE o_test SET val = 2 WHERE id = {key};")
						conn.execute("SELECT orioledb_flush_local_wal();")
					first = 100 if target_updates else 120
					source.safe_psql(f"""
                        UPDATE o_test SET val = 3 WHERE id BETWEEN {first} AND {first + 11};
                    """)
					for conn in connections:
						conn.commit()
				finally:
					for conn in connections:
						conn.close()

				self.rewind_and_follow(target, source)
				self.assert_same_tables(target, source)

	def test_pg_rewind_target_row_locks(self):
		self.check_rewind_target_row_locks(target_updates=True)

	def test_pg_rewind_target_row_locks_full_wal(self):
		self.check_rewind_target_row_locks(target_updates=True,
		                                   wal_level='logical')

	def test_pg_rewind_target_only_locks(self):
		self.check_rewind_target_row_locks(target_updates=False)

	def test_pg_rewind_reused_delete_oxid(self):
		"""Replaying the insert must not undo the target's deletion."""
		same = [
		    "BEGIN; INSERT INTO o_test VALUES (5000, 'x', 'y'); "
		    "DELETE FROM o_test WHERE id = 5000; COMMIT;"
		]
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				self.rewind_diverged(master, replica,
				                     self.create_table_sql('o_test', 100),
				                     same, same)
				self.assert_same_tables(master, replica)

	def test_pg_rewind_reused_secondary_oxid(self):
		"""Earlier secondary keys survive even after the current row changes."""
		setup = self.create_table_sql('o_test', 2000)
		setup += "CREATE INDEX o_test_val ON o_test (val);"
		same = [
		    "UPDATE o_test SET val = 'x' WHERE id = 5",
		    "UPDATE o_test SET val = 'y' WHERE id = 5"
		]
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				self.rewind_diverged(
				    master, replica, setup,
				    same + ["UPDATE o_test SET val = 'x' WHERE id = 5"],
				    same + ["UPDATE o_test SET val = 'a' WHERE id = 5"])
				self.assert_same_tables(master, replica)
				self.assertEqual(
				    master.execute(
				        "SET enable_seqscan = off; "
				        "SELECT id FROM o_test WHERE val IN ('x', 'y', 'a')"),
				    [(5, )])

	def test_pg_rewind_partial_wal_skips_unaffected_index(self):
		with self.node as target:
			self.enable_archive(target)
			target.append_conf(log_min_messages='debug1',
			                   checkpoint_timeout='1h')
			target.start()
			target.safe_psql("""
                CREATE EXTENSION orioledb;
                SELECT pg_create_physical_replication_slot('replica');
            """)
			target.safe_psql("""
                CREATE TABLE o_test (val text, pad text, id int PRIMARY KEY) USING orioledb;
                INSERT INTO o_test SELECT 'orig', repeat('x', 60), i FROM generate_series(1,2000) i;
                CREATE INDEX o_test_pad ON o_test (pad);
                CREATE INDEX o_test_val ON o_test (val);
                CREATE INDEX o_test_include ON o_test (pad) INCLUDE (val);
            """)
			with self.getReplica(options=['--checkpoint=fast']) as source:
				source.append_conf(primary_slot_name='replica',
				                   checkpoint_timeout='1h')
				source.start()
				self.catchup_orioledb(source)
				target.stop()
				target.start()
				self.catchup_orioledb(source)
				source.promote()
				source.safe_psql("CHECKPOINT")

				# The old 'x' secondary key must be frozen before replay can
				# reuse its OXid. The index on pad has no divergent change.
				for node in (source, target):
					node.safe_psql("UPDATE o_test SET val = 'x' WHERE id = 5")
					node.safe_psql("UPDATE o_test SET val = 'y' WHERE id = 5")
				source.safe_psql("UPDATE o_test SET val = 'x' WHERE id = 5")
				target.safe_psql("UPDATE o_test SET val = 'z' WHERE id = 5")

				self.rewind_and_follow(target, source)
				self.assert_same_tables(target, source)
				self.check_scans_agree(target, [
				    "SELECT id, val FROM o_test WHERE val IN ('x', 'y', 'z')"
				])
				with open(target.pg_log_file) as log:
					messages = "\n".join(
					    line.rstrip() for line in log
					    if "rewind" in line or "scan diagnostic" in line)
				self.assertIn(
				    "orioledb rewind skipped secondary scan of o_test_pad",
				    messages)
				self.assertNotIn(
				    "orioledb rewind skipped secondary scan of o_test_val",
				    messages)
				self.assertNotIn(
				    "orioledb rewind skipped secondary scan of o_test_include",
				    messages)

	def check_skip_of_unaffected_indexes(self,
	                                     setup,
	                                     both,
	                                     source_sql,
	                                     target_sql,
	                                     skipped,
	                                     scans,
	                                     tables=('o_test', )):
		"""
        Both servers run the statements of both after the divergence point,
        so the source gives the oxids of the target's deleted index entries
        to its own transactions.  Only the indexes the target's updates
        cannot have touched may go without the walk.
        """
		with self.node as target:
			self.enable_archive(target)
			target.append_conf(log_min_messages='debug1',
			                   checkpoint_timeout='1h')
			target.start()
			target.safe_psql("""
                CREATE EXTENSION orioledb;
                SELECT pg_create_physical_replication_slot('replica');
            """)
			target.safe_psql(setup)
			with self.getReplica(options=['--checkpoint=fast']) as source:
				source.append_conf(primary_slot_name='replica',
				                   checkpoint_timeout='1h')
				source.start()
				self.catchup_orioledb(source)
				source.promote()
				source.safe_psql("CHECKPOINT")

				for node in (source, target):
					for sql in both:
						node.safe_psql(sql)
				for node, sqls in ((source, source_sql), (target, target_sql)):
					for sql in ([sqls] if isinstance(sqls, str) else sqls):
						node.safe_psql(sql)

				self.rewind_and_follow(target, source)
				self.assertEqual(self.skipped_scans(target), skipped)
				self.assert_same_tables(target, source, tables)
				self.check_scans_agree(target, scans)
				# the source's transactions pass the target's oxids again
				for sql in both:
					source.safe_psql(sql)
				self.catchup_orioledb(target)
				self.assert_same_tables(target, source, tables)
				self.check_scans_agree(target, scans)

	def test_pg_rewind_skips_scan_after_multi_column_updates(self):
		"""
        The plugin finds the columns of an update of several ones with the
        field lengths the source tells it.
        """
		self.check_skip_of_unaffected_indexes(
		    """
            CREATE TABLE o_test (val text, pad text, cnt int,
                                 id int PRIMARY KEY) USING orioledb;
            INSERT INTO o_test SELECT 'orig', repeat('x', 60), 0, i
                FROM generate_series(1, 2000) i;
            CREATE INDEX o_test_pad ON o_test (pad);
            CREATE INDEX o_test_val ON o_test (val);
            CREATE INDEX o_test_cnt ON o_test (cnt);
            """, [
		        "UPDATE o_test SET val = 'x', cnt = 1 WHERE id = 5",
		        "UPDATE o_test SET val = 'y', cnt = 2 WHERE id = 5"
		    ], "UPDATE o_test SET val = 'x', cnt = 1 WHERE id = 5",
		    "UPDATE o_test SET val = 'z', cnt = 3 WHERE id = 5",
		    ['o_test_pad'], [
		        "SELECT id, val FROM o_test WHERE val IN ('x', 'y', 'z') ORDER BY id",
		        "SELECT id, cnt FROM o_test WHERE cnt IN (1, 2, 3) ORDER BY id"
		    ])

	def test_pg_rewind_skips_scan_of_table_with_dropped_column(self):
		"""
        The first update of a row after DROP COLUMN also sets the dropped
        column to NULL: an update of two columns.
        """
		self.check_skip_of_unaffected_indexes(
		    """
            CREATE TABLE o_test (junk int, val text, pad text,
                                 id int PRIMARY KEY) USING orioledb;
            INSERT INTO o_test SELECT i, 'orig', repeat('x', 60), i
                FROM generate_series(1, 2000) i;
            ALTER TABLE o_test DROP COLUMN junk;
            CREATE INDEX o_test_pad ON o_test (pad);
            CREATE INDEX o_test_val ON o_test (val);
            """, [
		        "UPDATE o_test SET val = 'x' WHERE id = 5",
		        "UPDATE o_test SET val = 'y' WHERE id = 5"
		    ], "UPDATE o_test SET val = 'x' WHERE id = 5",
		    "UPDATE o_test SET val = 'z' WHERE id = 5", ['o_test_pad'], [
		        "SELECT id, val FROM o_test WHERE val IN ('x', 'y', 'z') ORDER BY id"
		    ])

	ROWS_SETUP = """
        CREATE TABLE o_test (val text, pad text, cnt int, u int,
                             id int PRIMARY KEY, big text) USING orioledb;
        INSERT INTO o_test SELECT 'orig', repeat('x', 60), 0, i, i
            FROM generate_series(1, 2000) i;
        CREATE INDEX o_test_pad ON o_test (pad);
        CREATE INDEX o_test_val ON o_test (val);
        CREATE INDEX o_test_expr ON o_test ((cnt + id));
        CREATE INDEX o_test_part ON o_test (val) WHERE cnt = 0;
        CREATE UNIQUE INDEX o_test_u ON o_test (u);
    """
	ROWS_INDEXES = [
	    'o_test_pad', 'o_test_val', 'o_test_expr', 'o_test_part', 'o_test_u'
	]
	ROWS_SCANS = [
	    "SELECT id, val FROM o_test WHERE val < 'zz' ORDER BY id",
	    "SELECT id, val FROM o_test WHERE val < 'zz' AND cnt = 0 ORDER BY id",
	    "SELECT id FROM o_test WHERE cnt + id > 0 ORDER BY id",
	    "SELECT id, u FROM o_test WHERE u > 0 ORDER BY id"
	]

	@staticmethod
	def target_deleted_rows(trx):
		# the rows the target's trx'th transaction deletes
		return [100 * trx + 50 + lane for lane in range(-2, 3)]

	@classmethod
	def target_deletes_sql(cls):
		return [
		    "DELETE FROM o_test WHERE id IN "
		    f"({', '.join(str(i) for i in cls.target_deleted_rows(trx))})"
		    for trx in range(1, 7)
		]

	@classmethod
	def source_reinserts_sql(cls):
		"""
        Transactions of the source that put back the index entries the
        target's transactions deleted, each under the oxid of the target's
        deletion: the source's trx'th transaction takes the rows the target
        deleted 'lane' transactions later, for every lane, so one of them fits
        whatever the difference of the oxids of the two servers is.
        """
		sqls = []
		for trx in range(3, 5):
			sql = "BEGIN;"
			for lane in range(-2, 3):
				row = cls.target_deleted_rows(trx + lane)[lane + 2]
				sql += f"""
                    DELETE FROM o_test WHERE id = {row};
                    INSERT INTO o_test
                        VALUES ('orig', repeat('x', 60), 0, {row}, {row});
                    UPDATE o_test SET val = 'source', cnt = 1, u = -{row}
                        WHERE id = {row};
                """
			sqls.append(sql + "COMMIT;")
		return sqls

	def test_pg_rewind_skips_scan_after_inserts(self):
		"""
        An insert leaves no deleted index entries, committed or rolled back.
        """
		self.check_skip_of_unaffected_indexes(self.ROWS_SETUP, [
		    "INSERT INTO o_test SELECT 'both', 'p', 0, max(id) + 1, max(id) + 1"
		    "    FROM o_test WHERE id < 5000",
		    "INSERT INTO o_test SELECT 'both', 'p', 1, max(id) + 1, max(id) + 1"
		    "    FROM o_test WHERE id < 5000"
		], [
		    "INSERT INTO o_test VALUES ('source', 'p', 1, 5003, 5003)",
		    "INSERT INTO o_test VALUES ('source', 'p', 0, 5004, 5004)"
		], [
		    "INSERT INTO o_test VALUES ('target', 'q', 0, 5003, 5003)",
		    "BEGIN; INSERT INTO o_test VALUES ('target', 'q', 0, 5005, 5005);"
		    "ROLLBACK;", "INSERT INTO o_test SELECT 'target', 'q', i % 2, i, i"
		    "    FROM generate_series(6001, 6300) i"
		], self.ROWS_INDEXES, self.ROWS_SCANS)

	def test_pg_rewind_skips_scan_after_deletes(self):
		"""
        The index entries a delete leaves are frozen through the deleted row
        the primary index still has.
        """
		self.check_skip_of_unaffected_indexes(
		    self.ROWS_SETUP, [], self.source_reinserts_sql(),
		    self.target_deletes_sql() + [
		        "BEGIN; DELETE FROM o_test WHERE id = 1001; ROLLBACK;",
		        "INSERT INTO o_test VALUES ('target', 'q', 0, 5001, 5001)"
		    ], self.ROWS_INDEXES, self.ROWS_SCANS)

	TRUNCATE_SETUP = ROWS_SETUP + """
        CREATE TABLE o_truncated (id int PRIMARY KEY, val text) USING orioledb;
        INSERT INTO o_truncated VALUES (1, 'original'), (2, 'original');
        CREATE INDEX o_truncated_val ON o_truncated (val);
    """

	def test_pg_rewind_skips_scans_on_other_table_after_truncate(self):
		self.check_skip_of_unaffected_indexes(
		    self.TRUNCATE_SETUP, [],
		    self.source_reinserts_sql(),
		    [
		        "DELETE FROM o_truncated WHERE id = 1", "TRUNCATE o_truncated",
		        "INSERT INTO o_truncated VALUES (3, 'target')"
		    ] + self.target_deletes_sql(),
		    self.ROWS_INDEXES,
		    self.ROWS_SCANS + [
		        "SELECT id, val FROM o_truncated WHERE val = 'original' ORDER BY id"
		    ],
		    tables=('o_test', 'o_truncated'))

	def test_pg_rewind_skips_other_scans_after_in_place_truncate(self):
		truncate_again = """
            BEGIN;
            TRUNCATE o_truncated;
            INSERT INTO o_truncated VALUES (3, 'target');
            DO $$
            DECLARE first_filenode oid := pg_relation_filenode('o_truncated');
            BEGIN
                TRUNCATE o_truncated;
                IF pg_relation_filenode('o_truncated') <> first_filenode THEN
                    RAISE EXCEPTION 'expected an in-place truncate';
                END IF;
            END $$;
            COMMIT;
        """

		setup = self.ROWS_SETUP + """
            CREATE TABLE o_truncated (id int, val text) USING orioledb;
            INSERT INTO o_truncated VALUES (1, 'source');
        """
		self.check_skip_of_unaffected_indexes(setup, [],
		                                      self.source_reinserts_sql(),
		                                      [truncate_again] +
		                                      self.target_deletes_sql(),
		                                      self.ROWS_INDEXES,
		                                      self.ROWS_SCANS,
		                                      tables=('o_test', 'o_truncated'))

	def test_pg_rewind_skips_scans_on_other_table_after_add_column(self):
		self.check_skip_of_unaffected_indexes(
		    self.TRUNCATE_SETUP, [],
		    self.source_reinserts_sql(),
		    [
		        "ALTER TABLE o_truncated ADD COLUMN extra int DEFAULT 3",
		        "UPDATE o_truncated SET extra = 4 WHERE id = 1"
		    ] + self.target_deletes_sql(),
		    self.ROWS_INDEXES,
		    self.ROWS_SCANS,
		    tables=('o_test', 'o_truncated'))

	def test_pg_rewind_keeps_global_scan_after_other_ddl(self):
		self.check_skip_of_unaffected_indexes(
		    self.TRUNCATE_SETUP, [],
		    self.source_reinserts_sql(),
		    ["TRUNCATE o_truncated", "DROP TABLE o_truncated"] +
		    self.target_deletes_sql(), [],
		    self.ROWS_SCANS,
		    tables=('o_test', 'o_truncated'))

	def test_pg_rewind_skips_other_scans_after_rolled_back_truncate(self):
		self.check_skip_of_unaffected_indexes(
		    self.TRUNCATE_SETUP, [],
		    self.source_reinserts_sql(),
		    [
		        "DELETE FROM o_truncated WHERE id = 1",
		        "BEGIN; SAVEPOINT before_truncate; TRUNCATE o_truncated; "
		        "ROLLBACK TO before_truncate; COMMIT;"
		    ] + self.target_deletes_sql(),
		    self.ROWS_INDEXES,
		    self.ROWS_SCANS + [
		        "SELECT id, val FROM o_truncated WHERE val = 'original' ORDER BY id"
		    ],
		    tables=('o_test', 'o_truncated'))

	def test_pg_rewind_skips_scan_after_updates_and_deletes(self):
		"""
        A deleted row has the values the updates before the deletion did not
        change: only the indexes on the updated column are walked.
        """
		self.check_skip_of_unaffected_indexes(
		    self.ROWS_SETUP, [], self.source_reinserts_sql(),
		    ["UPDATE o_test SET pad = 'target' WHERE id BETWEEN 100 AND 700"] +
		    self.target_deletes_sql(),
		    ['o_test_val', 'o_test_expr', 'o_test_part', 'o_test_u'],
		    self.ROWS_SCANS)

	def test_pg_rewind_walks_indexes_with_changed_expression_or_predicate(
	        self):
		self.check_skip_of_unaffected_indexes(self.ROWS_SETUP, [
		    "UPDATE o_test SET cnt = 1 WHERE id = 149",
		    "UPDATE o_test SET cnt = 0 WHERE id = 149"
		], [], [], ['o_test_pad', 'o_test_val', 'o_test_u'], self.ROWS_SCANS)

	def test_pg_rewind_skips_scans_for_full_updates_with_old_rows(self):
		self.node.append_conf(wal_level='logical')
		setup = self.ROWS_SETUP + "ALTER TABLE o_test REPLICA IDENTITY FULL;"
		self.check_skip_of_unaffected_indexes(setup, [
		    "UPDATE o_test SET val = 'first', cnt = 1 WHERE id = 149",
		    "UPDATE o_test SET val = 'second', u = -149 WHERE id = 149",
		    "UPDATE o_test SET val = 'first', cnt = 0 WHERE id = 149"
		], [], [], self.ROWS_INDEXES, self.ROWS_SCANS)

	def test_pg_rewind_walks_indexes_for_full_updates_without_old_rows(self):
		self.node.append_conf(wal_level='logical')
		self.check_skip_of_unaffected_indexes(self.ROWS_SETUP, [
		    "UPDATE o_test SET val = 'first' WHERE id = 149",
		    "UPDATE o_test SET val = 'second' WHERE id = 149"
		], [], [], [], self.ROWS_SCANS)

	def test_pg_rewind_skips_scans_after_inserting_and_deleting_new_keys(self):
		# Spread the new keys across populated leaves so page compaction
		# does not remove their deleted tuples. There are enough keys to
		# exercise the source's intermediate deduplication pass.
		setup = self.ROWS_SETUP.replace("0, i, i", "0, 2 * i, 2 * i").replace(
		    "generate_series(1, 2000)", "generate_series(1, 20000)")
		same = [
		    "INSERT INTO o_test SELECT 'both', 'p', 0, i, i "
		    "FROM generate_series(31, 18001, 30) i",
		    "BEGIN; INSERT INTO o_test VALUES ('both', 'p', 0, 20001, 20001); "
		    "DELETE FROM o_test WHERE id = 20001; COMMIT;",
		    "DELETE FROM o_test WHERE id BETWEEN 31 AND 18001 AND id % 30 = 1"
		]
		self.check_skip_of_unaffected_indexes(setup, same, [], [],
		                                      self.ROWS_INDEXES,
		                                      self.ROWS_SCANS)

	def test_pg_rewind_skips_scans_after_rolling_back_the_delete_of_a_new_key(
	        self):
		self.check_skip_of_unaffected_indexes(self.ROWS_SETUP, [], [
		    "INSERT INTO o_test VALUES ('source', 'p', 0, 5001, 5001)"
		], [
		    "BEGIN; INSERT INTO o_test VALUES ('target', 'q', 0, 5001, 5001); "
		    "SAVEPOINT keep_row; DELETE FROM o_test WHERE id = 5001; "
		    "ROLLBACK TO keep_row; COMMIT;"
		], self.ROWS_INDEXES, self.ROWS_SCANS)

	def check_rewind_after_new_key_tombstones_are_removed(self, full_identity):
		self.node.append_conf(wal_level='logical')
		# The new rows occupy nearly empty rightmost leaves after the delete.
		# Merging those leaves removes their primary tombstones.
		setup = self.ROWS_SETUP
		if full_identity:
			setup += "ALTER TABLE o_test REPLICA IDENTITY FULL;"
		same = [
		    "INSERT INTO o_test SELECT 'both', 'p', 0, i, i "
		    "FROM generate_series(6001, 6600) i",
		    "DELETE FROM o_test WHERE id BETWEEN 6001 AND 6600"
		]
		self.check_skip_of_unaffected_indexes(
		    setup, same, [], [], self.ROWS_INDEXES if full_identity else [],
		    self.ROWS_SCANS)

	def test_pg_rewind_walks_indexes_for_compacted_deletes_without_old_rows(
	        self):
		self.check_rewind_after_new_key_tombstones_are_removed(False)

	def test_pg_rewind_skips_scans_for_compacted_deletes_with_old_rows(self):
		self.check_rewind_after_new_key_tombstones_are_removed(True)

	def test_pg_rewind_walks_indexes_after_repeated_deletes_of_a_new_key(self):
		# Both deletes have the same WAL key. Frontend deduplication must
		# not turn them into proof that there was just one delete.
		same = [
		    "INSERT INTO o_test VALUES ('both', 'p', 0, 5001, 5001)",
		    "BEGIN; SAVEPOINT before_delete; DELETE FROM o_test WHERE id = 5001; "
		    "ROLLBACK TO before_delete; DELETE FROM o_test WHERE id = 5001; COMMIT;"
		]
		self.check_skip_of_unaffected_indexes(self.ROWS_SETUP, same, [], [],
		                                      [], self.ROWS_SCANS)

	def test_pg_rewind_skips_scans_after_primary_key_changes(self):
		self.check_skip_of_unaffected_indexes(self.ROWS_SETUP, [
		    "UPDATE o_test SET id = 5001, val = 'moved' WHERE id = 149",
		    "UPDATE o_test SET id = 5002 WHERE id = 251"
		], [], [
		    "BEGIN; SAVEPOINT keep_key; UPDATE o_test SET id = 5003 "
		    "WHERE id = 351; ROLLBACK TO keep_key; COMMIT;"
		], self.ROWS_INDEXES, self.ROWS_SCANS)

	def test_pg_rewind_walks_indexes_after_primary_key_reuse(self):
		self.check_skip_of_unaffected_indexes(self.ROWS_SETUP, [
		    "UPDATE o_test SET id = 5001, val = 'moved' WHERE id = 149",
		    "UPDATE o_test SET id = 149, val = 'back' WHERE id = 5001"
		], [], [], [], self.ROWS_SCANS)

	def test_pg_rewind_walks_index_of_deleted_and_inserted_rows(self):
		"""
        An insert of a row the target's WAL also deletes may have replaced the
        deleted row: nothing tells where its index entries were.
        """
		rows = [
		    row for trx in range(1, 7) for row in self.target_deleted_rows(trx)
		]
		self.check_skip_of_unaffected_indexes(
		    self.ROWS_SETUP, [], self.source_reinserts_sql(),
		    self.target_deletes_sql() + [
		        f"INSERT INTO o_test VALUES ('target', 'q', 0, -{row}, {row})"
		        for row in rows
		    ], [], self.ROWS_SCANS)

	def test_pg_rewind_walks_index_of_deleted_rows_gone(self):
		"""
        The rows next to the deleted ones grow and their pages drop the
        deleted rows to make room: nothing tells where the index entries of
        those were.
        """
		self.check_skip_of_unaffected_indexes(
		    self.ROWS_SETUP, [], self.source_reinserts_sql(),
		    self.target_deletes_sql() + [
		        "UPDATE o_test SET big = repeat('y', 500)"
		        "    WHERE id BETWEEN 100 AND 700"
		    ], [], self.ROWS_SCANS)

	TOAST_DELETES_SETUP = ROWS_SETUP + """
        UPDATE o_test SET big = (SELECT string_agg(md5(i::text), '')
                                    FROM generate_series(1, 1000) i)
            WHERE id BETWEEN 100 AND 700;
    """

	def test_pg_rewind_skips_scan_after_deletes_with_unindexed_toast(self):
		"""Deleted rows can have TOASTed fields outside the index inputs."""
		self.check_skip_of_unaffected_indexes(self.TOAST_DELETES_SETUP, [],
		                                      self.source_reinserts_sql(),
		                                      self.target_deletes_sql(),
		                                      self.ROWS_INDEXES,
		                                      self.ROWS_SCANS)

	def test_pg_rewind_walks_index_of_deleted_toasted_rows(self):
		"""An index predicate can need a deleted row's reclaimed TOAST value."""
		self.check_skip_of_unaffected_indexes(
		    self.TOAST_DELETES_SETUP + """
                CREATE INDEX o_test_toast_pred ON o_test (val)
                    WHERE length(big) > 100;
            """, [], self.source_reinserts_sql(), self.target_deletes_sql(),
		    self.ROWS_INDEXES, self.ROWS_SCANS + [
		        "SELECT id, val FROM o_test WHERE val < 'zz' AND length(big) > 100 ORDER BY id"
		    ])

	def test_pg_rewind_walks_expression_index_using_deleted_toast(self):
		"""An index key can also depend on a reclaimed value via an expression."""
		self.check_skip_of_unaffected_indexes(
		    self.TOAST_DELETES_SETUP + """
                CREATE INDEX o_test_toast_expr ON o_test ((length(big)));
            """, [], self.source_reinserts_sql(), self.target_deletes_sql(),
		    self.ROWS_INDEXES, self.ROWS_SCANS +
		    ["SELECT id FROM o_test WHERE length(big) > 100 ORDER BY id"])

	def test_pg_rewind_combines_index_scans_needed_by_different_deleted_rows(
	        self):
		"""Different deleted rows can need full scans of different indexes."""
		self.check_skip_of_unaffected_indexes(
		    self.TOAST_DELETES_SETUP + """
                ALTER TABLE o_test ADD COLUMN other_big text;
                UPDATE o_test SET other_big = big, big = NULL
                    WHERE id BETWEEN 400 AND 700;
                CREATE INDEX o_test_toast_pred ON o_test (val)
                    WHERE length(big) > 100;
                CREATE INDEX o_test_other_toast_expr ON o_test ((length(other_big)));
            """, [], self.source_reinserts_sql(), self.target_deletes_sql(),
		    self.ROWS_INDEXES, self.ROWS_SCANS + [
		        "SELECT id, val FROM o_test WHERE val < 'zz' AND length(big) > 100 ORDER BY id",
		        "SELECT id FROM o_test WHERE length(other_big) > 100 ORDER BY id"
		    ])

	def test_pg_rewind_commit_after_checkpoint_with_open_trx(self):
		"""
        A transaction is open at the last common checkpoint and at the
        divergence point, and others commit in between.  The replay of
        those commits must not move the xid horizon past the open
        transaction, which the source's WAL rolls back later.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    SELECT pg_create_physical_replication_slot('replica');
                """)
				master.safe_psql(self.create_table_sql('o_test', 1000))
				replica.append_conf(primary_slot_name='replica')
				replica.start()
				con = master.connect()
				con.begin()
				con.execute("UPDATE o_test SET val = 'trx' WHERE id = 1")
				con.execute("SELECT orioledb_flush_local_wal()")
				master.safe_psql("CHECKPOINT;")
				for i in (2, 3):
					master.safe_psql(
					    f"UPDATE o_test SET val = 'later' WHERE id = {i}")
				self.catchup_orioledb(replica)
				replica.promote()
				replica.safe_psql("CHECKPOINT;")
				con.commit()
				con.close()
				self.rewind_and_follow(master, replica)
				self.exercise_rewound(master, replica)

	def check_row_of_unnamed_oxid(self, source_change):
		"""
        A promoted replica is rewound onto the master.  A master's
        transaction was open at the last common checkpoint and committed
        long after the split, and a transaction that started after it changed
        a row and committed before that checkpoint.  The oxid of the latter
        is above the one the replay starts from, but the replayed WAL does
        not name it: its row is a committed one, and the master's later
        change of the row applies to it.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    SELECT pg_create_physical_replication_slot('replica');
                """)
				master.safe_psql("""
                    CREATE TABLE o_test (
                        id integer NOT NULL PRIMARY KEY,
                        val text,
                        pad text
                    ) USING orioledb;
                    INSERT INTO o_test
                        SELECT id, 'orig', repeat('x', 60)
                        FROM generate_series(1, 100) id;
                    CREATE INDEX o_test_val ON o_test (val);
                    CREATE TABLE o_other (id integer PRIMARY KEY, val text)
                        USING orioledb;
                    INSERT INTO o_other VALUES (1, 'orig');
                """)
				replica.append_conf(primary_slot_name='replica')
				replica.start()
				self.catchup_orioledb(replica)

				con = master.connect()
				con.begin()
				con.execute("UPDATE o_other SET val = 'trx' WHERE id = 1")
				con.execute("SELECT orioledb_flush_local_wal()")
				master.safe_psql("UPDATE o_test SET val = 'old' WHERE id = 5")
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)
				replica.promote()
				replica.safe_psql("CHECKPOINT;")

				master.safe_psql(source_change)
				con.commit()
				con.close()

				master_slot = 'origin'
				master.safe_psql(
				    f"SELECT pg_create_physical_replication_slot('{master_slot}');"
				)
				self.pg_rewind_master(replica, master.port, master_slot)
				# Stay on the master's timeline, not the replica's own one
				replica.append_conf(recovery_target_timeline='current')
				primary_conninfo = {
				    "host": master.host,
				    "port": master.port,
				    "gssencmode": 'disable',
				    "target_session_attrs": 'any'
				}
				self.start_master_as_standby(replica, master, primary_conninfo,
				                             master_slot)
				self.catchup_orioledb(replica)
				self.assert_same_tables(replica, master, ('o_test', 'o_other'))
				self.check_scans_agree(
				    replica,
				    ["SELECT id, val FROM o_test WHERE val > '' ORDER BY id"])

	def test_pg_rewind_update_of_row_of_unnamed_oxid(self):
		# a short column of a wide row: replay reads the row to rebuild it
		self.check_row_of_unnamed_oxid(
		    "UPDATE o_test SET val = 'new' WHERE id = 5")

	def test_pg_rewind_delete_of_row_of_unnamed_oxid(self):
		self.check_row_of_unnamed_oxid("DELETE FROM o_test WHERE id = 5")

	SKIP_SCAN_SETUP = """
        CREATE TABLE o_test (
            id integer NOT NULL PRIMARY KEY,
            val text,
            pad text,
            cnt integer DEFAULT 0
        ) USING orioledb;
        INSERT INTO o_test
            SELECT id, 'orig', repeat('x', 60) FROM generate_series(1, 2000) id;
        CREATE INDEX o_test_val ON o_test (val);
        CREATE INDEX o_test_cnt ON o_test (cnt);
        CREATE TABLE o_other (id integer PRIMARY KEY, val text) USING orioledb;
        INSERT INTO o_other SELECT id, 'orig' FROM generate_series(1, 100) id;
    """

	def skipped_scans(self, node):
		with open(node.pg_log_file) as log:
			return re.findall(
			    r"orioledb rewind skipped secondary scan of (\w+)", log.read())

	def test_pg_rewind_skips_scan_after_online_checkpoint(self):
		"""
        The usual failover: the last common checkpoint is an online one, with
        transactions open at it, and a transaction is in progress at the
        divergence point.  The index whose inputs the target's WAL does not
        change is not walked, though it has entries deleted before the
        checkpoint by transactions whose oxids the replay passes again.
        """
		with self.node as master:
			self.enable_archive(master)
			master.append_conf(log_min_messages='debug1')
			master.start()
			with self.getReplica() as replica:
				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    SELECT pg_create_physical_replication_slot('replica');
                """)
				master.safe_psql(self.SKIP_SCAN_SETUP)
				replica.append_conf(primary_slot_name='replica')
				replica.start()

				def trx(sql):
					con = master.connect()
					con.begin()
					con.execute(sql)
					con.execute("SELECT orioledb_flush_local_wal()")
					return con

				# In progress at the divergence point, on another table: the
				# lowest oxid the target's WAL names after the checkpoint
				straddler = trx("UPDATE o_other SET val = 'trx' WHERE id = 1")
				# Finished before the checkpoint
				master.safe_psql("""
                    UPDATE o_test SET val = 'b1' WHERE id = 5;
                    UPDATE o_test SET val = 'b2' WHERE id = 5;
                """)
				# Open at the checkpoint, finished before the divergence point
				committed = trx("""
                    UPDATE o_test SET val = 'c1' WHERE id = 9;
                    UPDATE o_test SET val = 'c2' WHERE id = 9;
                """)
				aborted = trx("""
                    UPDATE o_test SET val = 'd1' WHERE id = 11;
                    UPDATE o_test SET val = 'd2' WHERE id = 11;
                """)
				master.safe_psql("CHECKPOINT;")
				committed.commit()
				committed.close()
				aborted.rollback()
				aborted.close()
				self.catchup_orioledb(replica)
				replica.promote()
				replica.safe_psql("CHECKPOINT;")

				straddler.commit()
				straddler.close()
				master.safe_psql(
				    "UPDATE o_test SET cnt = cnt + 1 WHERE id IN (7, 11);")

				# The source puts rows under the keys deleted on the target
				for sql in [
				    "UPDATE o_test SET val = 'orig' WHERE id IN (5, 9);",
				    "UPDATE o_test SET val = 'b1' WHERE id = 5;",
				    "UPDATE o_test SET val = 'c1' WHERE id = 9;",
				    "UPDATE o_test SET val = 'd1' WHERE id = 11;", """
                        BEGIN;
                        UPDATE o_test SET val = 'b2' WHERE id IN (5, 9, 11);
                        ROLLBACK;
                    """, "UPDATE o_test SET val = 'src' WHERE id = 7;"
				]:
					replica.safe_psql(sql)
				self.horizon_workload(replica, 20, 'src', rollback_every=3)

				self.rewind_and_follow(master, replica)
				self.assertEqual(self.skipped_scans(master), ['o_test_val'])
				self.assert_same_tables(master, replica, ('o_test', 'o_other'))
				self.check_scans_agree(master, [
				    "SELECT id, val FROM o_test WHERE val > '' ORDER BY id",
				    "SELECT id, cnt FROM o_test WHERE cnt >= 0 ORDER BY id"
				])
				self.exercise_rewound(master, replica)
				self.check_scans_agree(
				    master,
				    ["SELECT id, val FROM o_test WHERE val > '' ORDER BY id"])

	def test_pg_rewind_skips_scans_for_insert_only_rollback_keys(self):
		with self.node as target:
			self.enable_archive(target)
			target.append_conf(log_min_messages='debug1')
			target.start()
			with self.getReplica() as source:
				target.safe_psql("""
                    CREATE EXTENSION orioledb;
                    SELECT pg_create_physical_replication_slot('replica');
                """)
				target.safe_psql(self.ROWS_SETUP)
				source.append_conf(primary_slot_name='replica')
				source.start()

				with target.connect() as insert:
					insert.begin()
					insert.execute("""
                        INSERT INTO o_test VALUES ('both', 'p', 0, 5001, 5001);
                        SELECT orioledb_flush_local_wal();
                    """)
					target.safe_psql("CHECKPOINT;")
					self.catchup_orioledb(source)
					source.promote()
					source.safe_psql("CHECKPOINT;")
					insert.commit()
				source.safe_psql(
				    "INSERT INTO o_test VALUES ('source', 'p', 0, 5001, 5001)")
				self.rewind_and_follow(target, source)
				self.assertEqual(self.skipped_scans(target), self.ROWS_INDEXES)
				self.assert_same_tables(target, source)
				self.check_scans_agree(target, self.ROWS_SCANS)

	def test_pg_rewind_walks_index_of_rolled_back_rows(self):
		"""
        A transaction in progress at the divergence point changed an indexed
        column before the last common checkpoint.  The target's WAL scan
        does not see that, the rollback keys of the promotion do: the index
        is walked.
        """
		self.check_walk_of_rolled_back_rows(None)

	def test_pg_rewind_walks_index_of_rolled_back_rows_in_common_wal(self):
		"""
        As above, and the transaction also writes between the checkpoint and
        the divergence point, so the replay of the rewound server names its
        oxid again and rolls it back.
        """
		self.check_walk_of_rolled_back_rows(
		    "UPDATE o_test SET cnt = cnt + 1 WHERE id = 5")

	def test_pg_rewind_walks_index_of_rows_changed_under_checkpoint(self):
		"""
        The transaction in progress at the divergence point changes an indexed
        column while the last common checkpoint runs: after its redo
        pointer, where the replay of the rewound server starts, but before
        its record, where the scan of the target's WAL does.  The replay
        inserts an index entry the transaction itself had deleted before the
        checkpoint.
        """
		with self.node as master:
			self.enable_archive(master)
			master.append_conf(log_min_messages='debug1')
			master.append_conf("orioledb.enable_stopevents = true")
			master.start()
			with self.getReplica() as replica:
				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    SELECT pg_create_physical_replication_slot('replica');
                """)
				master.safe_psql(self.SKIP_SCAN_SETUP)
				replica.append_conf(primary_slot_name='replica')
				replica.start()

				straddler = master.connect()
				straddler.begin()
				straddler.execute("""
                    UPDATE o_test SET val = 't2' WHERE id = 5;
                    UPDATE o_test SET val = 't1' WHERE id = 5;
                    SELECT orioledb_flush_local_wal();
                """)
				master.safe_psql("""
                    SELECT pg_stopevent_set('checkpoint_before_start', 'true');
                """)
				checkpoint = ThreadQueryExecutor(master.connect(),
				                                 "CHECKPOINT")
				checkpoint.start()
				wait_checkpointer_stopevent(master)
				straddler.execute("""
                    UPDATE o_test SET val = 't2' WHERE id = 5;
                    UPDATE o_test SET val = 't3' WHERE id = 5;
                    SELECT orioledb_flush_local_wal();
                """)
				master.safe_psql(
				    "SELECT pg_stopevent_reset('checkpoint_before_start')")
				checkpoint.join()
				self.catchup_orioledb(replica)
				replica.promote()
				replica.safe_psql("CHECKPOINT;")

				straddler.commit()
				straddler.close()
				master.safe_psql(
				    "UPDATE o_test SET cnt = cnt + 1 WHERE id = 7;")
				self.horizon_workload(replica, 20, 'src', rollback_every=3)

				self.rewind_and_follow(master, replica)
				self.assertEqual(self.skipped_scans(master), [])
				scans = [
				    "SELECT id, val FROM o_test WHERE val > '' ORDER BY id"
				]
				self.assert_same_tables(master, replica)
				self.check_scans_agree(master, scans)
				self.exercise_rewound(master, replica)

	def check_walk_of_rolled_back_rows(self, after_checkpoint_sql):
		with self.node as master:
			self.enable_archive(master)
			master.append_conf(log_min_messages='debug1')
			master.start()
			with self.getReplica() as replica:
				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    SELECT pg_create_physical_replication_slot('replica');
                """)
				master.safe_psql(self.SKIP_SCAN_SETUP)
				replica.append_conf(primary_slot_name='replica')
				replica.start()

				straddler = master.connect()
				straddler.begin()
				straddler.execute("""
                    UPDATE o_test SET val = 't1' WHERE id = 5;
                    UPDATE o_test SET val = 't2' WHERE id = 5;
                    SELECT orioledb_flush_local_wal();
                """)
				master.safe_psql("CHECKPOINT;")
				if after_checkpoint_sql:
					straddler.execute(after_checkpoint_sql)
					straddler.execute("SELECT orioledb_flush_local_wal()")
				self.catchup_orioledb(replica)
				replica.promote()
				replica.safe_psql("CHECKPOINT;")

				straddler.commit()
				straddler.close()
				master.safe_psql(
				    "UPDATE o_test SET cnt = cnt + 1 WHERE id = 7;")
				# The keys the transaction deleted stay deleted on the source
				replica.safe_psql(
				    "UPDATE o_test SET val = 'src' WHERE id = 5;")
				self.horizon_workload(replica, 20, 'src', rollback_every=3)

				self.rewind_and_follow(master, replica)
				self.assertEqual(self.skipped_scans(master), [])
				scans = [
				    "SELECT id, val FROM o_test WHERE val > '' ORDER BY id"
				]
				self.assert_same_tables(master, replica)
				self.check_scans_agree(master, scans)
				for val in ('t1', 'orig', 't2'):
					replica.safe_psql(
					    f"UPDATE o_test SET val = '{val}' WHERE id = 5;")
					self.catchup_orioledb(master)
					self.check_scans_agree(master, scans)
				self.exercise_rewound(master, replica)

	def test_pg_rewind_keys_crash_after_capture(self):
		self.check_rewind_keys_promotion_crash('pg_rewind_keys_after_capture')

	def test_pg_rewind_keys_crash_before_wal_flush(self):
		self.check_rewind_keys_promotion_crash(
		    'pg_rewind_keys_before_wal_flush', keys_expected=False)

	def test_pg_rewind_keys_crash_after_wal_flush(self):
		self.check_rewind_keys_promotion_crash(
		    'pg_rewind_keys_after_wal_flush')

	def test_pg_rewind_state_after_rewind(self):
		"""
        The target runs many transactions and checkpoints past the divergence
        point, so its undo log holds records of oxids the source reuses.  A
        transaction in progress at the divergence point commits on the
        target.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:

				def diverge():
					self.horizon_workload(master, 60, 'master')
					self.horizon_workload(replica, 40, 'replica')

				self.rewind_in_progress_trx(
				    master,
				    replica,
				    self.create_table_sql('o_test', 1000) +
				    "CREATE INDEX o_test_val_idx ON o_test (val);",
				    "UPDATE o_test SET val = 'trx' WHERE mod(id, 10) = 1;",
				    before_rewind=diverge)
				self.exercise_rewound(master, replica)

	def test_pg_rewind_horizons_target_busy_source_idle(self):
		"""
        The source has no transactions after the divergence point, it only
        starts them after the rewind, from oxids the busy target passed.
        """
		self.check_horizons((100, 0, 'master'), (0, 0, 'replica'))

	def test_pg_rewind_horizons_target_idle_source_busy(self):
		"""The target has no OrioleDB transactions to take the xid floor from."""
		self.check_horizons((0, 0, 'master'), (100, 0, 'replica'))

	def test_pg_rewind_horizons_both_idle(self):
		self.check_horizons((0, 0, 'master'), (0, 0, 'replica'))

	def test_pg_rewind_horizons_target_heap_only(self):
		"""The target changes heap only, the source OrioleDB."""
		self.check_horizons((0, 60, 'master'), (60, 0, 'replica'))

	def test_pg_rewind_horizons_source_heap_only(self):
		"""The source changes heap only, the target OrioleDB."""
		self.check_horizons((60, 0, 'master'), (0, 60, 'replica'))

	def test_pg_rewind_horizons_source_busier(self):
		"""The source passes the oxids the target used by far."""
		self.check_horizons((10, 0, 'master'), (150, 0, 'replica'))

	def test_pg_rewind_horizons_target_silent_oxids(self):
		"""
        The target takes oxids for transactions that log nothing before its
        first change: the first oxid in its WAL is above the first one the
        source uses.
        """
		self.check_horizons((10, 0, 'master', 40), (40, 0, 'replica'))

	def test_pg_rewind_horizons_target_unflushed_oxid(self):
		"""
        The target has a transaction in progress that changed a row and never
        reached WAL, so the source never sees its oxid.  The source's first
        oxid after the promotion is the oxid the target used for it; the
        target aborts it when it is shut down for the rewind, and the first
        oxid in its WAL is above that one.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    SELECT pg_create_physical_replication_slot('replica');
                """)
				self.run_sql(master, self.create_table_sql('o_test', 1000))
				replica.append_conf(primary_slot_name='replica')
				replica.start()
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)

				open_con = master.connect()
				open_con.begin()
				open_con.execute(
				    "INSERT INTO o_test VALUES (5000, 'open', 'x')")
				replica.promote()
				replica.safe_psql("CHECKPOINT;")

				# Rollbacks on the source: one below the target's floor must
				# stay rolled back
				self.horizon_workload(replica, 20, 'replica', rollback_every=3)
				self.horizon_workload(master, 20, 'master')
				self.rewind_and_follow(master, replica)
				try:
					open_con.close()
				except Exception:
					pass
				self.exercise_rewound(master, replica)

	def test_pg_rewind_horizons_target_crashed_oxid(self):
		"""
        The target crashes with a transaction in progress that never reached
        WAL, and is restarted and shut down cleanly for the rewind.  The
        oxid the transaction took is in no WAL at all, neither as a change
        nor as an abort.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    SELECT pg_create_physical_replication_slot('replica');
                """)
				self.run_sql(master, self.create_table_sql('o_test', 1000))
				replica.append_conf(primary_slot_name='replica')
				replica.start()
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)

				open_con = master.connect()
				open_con.begin()
				open_con.execute(
				    "INSERT INTO o_test VALUES (5000, 'open', 'x')")
				replica.promote()
				replica.safe_psql("CHECKPOINT;")

				master.stop(['-m', 'immediate'])
				master.start()
				self.horizon_workload(replica, 20, 'replica', rollback_every=3)
				self.horizon_workload(master, 20, 'master')
				self.rewind_and_follow(master, replica)
				self.exercise_rewound(master, replica)

	def test_pg_rewind_undo_after_rewind(self):
		"""
        Both nodes run transactions with far more undo than the undo buffers
        hold, so the undo log is spilled to files, and the target commits
        one past the divergence point.  The undo locations the rewound node
        reserves and retains must stay in order, and the node keeps working.
        """
		with self.node as master:
			self.enable_archive(master)
			master.append_conf("orioledb.undo_buffers = 2MB")
			master.start()
			with self.getReplica() as replica:

				def diverge():
					self.big_undo_trx(master, 8, 'master')
					self.big_undo_trx(replica, 8, 'replica')
					self.check_undo_order(master)
					self.check_undo_order(replica)
					# The undo log outgrew its buffer and was written out
					for node in (master, replica):
						used, written = node.execute("""
                            SELECT lastusedlocation, writtenlocation
                              FROM orioledb_get_undo_meta()
                             WHERE undo_type = 'row'
                        """)[0]
						self.assertGreater(used, 4 * 1024 * 1024)
						self.assertGreater(written, 0)

				self.rewind_in_progress_trx(
				    master,
				    replica,
				    "CREATE TABLE o_test (id integer NOT NULL PRIMARY KEY, "
				    "val text, pad text) USING orioledb;"
				    "INSERT INTO o_test SELECT id, 'orig', repeat('x', 500) "
				    "FROM generate_series(1, 3000) id;",
				    "UPDATE o_test SET val = 'trx' WHERE mod(id, 10) = 1;",
				    before_rewind=diverge)
				self.exercise_rewound(master, replica)

	def test_pg_rewind_undo_snapshot_on_rewound_standby(self):
		"""
        A snapshot on the rewound standby needs the old versions of the rows
        the source rewrites later.  The undo for them is written by the
        rewound node's own recovery, past the undo location it had at the
        rewind, and the small undo buffer pushes it out to files while the
        snapshot is still open.  The snapshot must keep seeing its rows.
        """
		query = "SELECT count(*), sum(hashtext(t::text)) FROM o_test t"
		with self.node as master:
			self.enable_archive(master)
			master.append_conf("orioledb.undo_buffers = 2MB")
			master.start()
			with self.getReplica() as replica:

				def diverge():
					self.big_undo_trx(master, 4, 'master')
					self.big_undo_trx(replica, 4, 'replica')

				self.rewind_in_progress_trx(
				    master,
				    replica,
				    "CREATE TABLE o_test (id integer NOT NULL PRIMARY KEY, "
				    "val text, pad text) USING orioledb;"
				    "INSERT INTO o_test SELECT id, 'orig', repeat('x', 500) "
				    "FROM generate_series(1, 3000) id;",
				    "UPDATE o_test SET val = 'trx' WHERE mod(id, 10) = 1;",
				    before_rewind=diverge)
				self.assert_same_tables(master, replica)

				reader = master.connect()
				reader.begin('repeatable read')
				before = reader.execute(query)[0]
				written = self.undo_written(master)

				# Far more undo than the buffer holds is replayed under the
				# open snapshot
				self.big_undo_trx(replica, 8, 'late')
				self.catchup_orioledb(master)
				self.assertGreater(self.undo_written(master), written)
				undo_dir = os.path.join(master.data_dir, 'orioledb_undo')
				self.assertTrue(
				    any(
				        os.path.getsize(os.path.join(undo_dir, name)) > 0
				        for name in os.listdir(undo_dir)))
				self.check_undo_order(master)

				self.assertEqual(reader.execute(query)[0], before)
				reader.commit()
				reader.close()

				# The snapshot was not just looking at unchanged data
				self.assertNotEqual(master.execute(query)[0], before)
				self.assert_same_tables(master, replica)
				master.safe_psql("CHECKPOINT")
				self.check_undo_order(master)
				self.exercise_rewound(master, replica)

	def test_pg_rewind_stale_undo_is_reclaimed(self):
		"""
        The rewind leaves the target's own undo files and undo locations as
        they are, and the undo the rewound node writes next goes after them,
        not over them.  The undo of the target's divergent history is of no
        use to the rewound node: the files holding it must go away through
        the usual cleanup once the node has moved on.
        """
		undo_file_size = 0x4000000

		def undo_files(node):
			undo_dir = os.path.join(node.data_dir, 'orioledb_undo')
			files = {}
			for name in os.listdir(undo_dir):
				match = re.fullmatch(r'[0-9A-F]{2}([0-9A-F]{8})row', name)
				if match:
					files[name] = int(match.group(1), 16)
			return files

		with self.node as master:
			self.enable_archive(master)
			master.append_conf("orioledb.undo_buffers = 2MB")
			master.start()
			with self.getReplica() as replica:
				state = {}

				def diverge():
					# More than a few undo files of the target's own undo
					for _ in range(7):
						self.big_undo_trx(master, 8, 'master')
					self.big_undo_trx(replica, 8, 'replica')
					master.safe_psql("CHECKPOINT")
					state['files'] = undo_files(master)
					state['last_used'] = master.execute("""
                        SELECT lastusedlocation FROM orioledb_get_undo_meta()
                         WHERE undo_type = 'row'
                    """)[0][0]

				self.rewind_in_progress_trx(
				    master,
				    replica,
				    "CREATE TABLE o_test (id integer NOT NULL PRIMARY KEY, "
				    "val text, pad text) USING orioledb;"
				    "INSERT INTO o_test SELECT id, 'orig', repeat('x', 500) "
				    "FROM generate_series(1, 3000) id;",
				    "UPDATE o_test SET val = 'trx' WHERE mod(id, 10) = 1;",
				    before_rewind=diverge)

				# The rewound node moves past the undo it kept
				for _ in range(9):
					self.big_undo_trx(replica, 8, 'late')
					self.catchup_orioledb(master)
					master.safe_psql("CHECKPOINT")
				last_used = state['last_used']
				master.poll_query_until(f"""
                    SELECT cleanedlocation > {last_used}
                      FROM orioledb_get_undo_meta()
                     WHERE undo_type = 'row'
                """,
				                        expected=True)
				cleaned = master.execute("""
                    SELECT cleanedlocation FROM orioledb_get_undo_meta()
                     WHERE undo_type = 'row'
                """)[0][0]

				# The files of the divergent history that are behind the
				# cleaned location are gone
				stale = [
				    name for name, number in state['files'].items()
				    if (number + 1) * undo_file_size <= cleaned
				]
				self.assertTrue(stale, f"{state['files']} cleaned {cleaned}")
				remaining = undo_files(master)
				self.assertEqual([name for name in stale if name in remaining],
				                 [], f"{remaining}")
				self.check_undo_order(master)
				self.assert_same_tables(master, replica)
				self.exercise_rewound(master, replica)

	def test_pg_rewind_xids_file_of_target(self):
		"""
        The rewind keeps the target's own checkpoint xids file, which names
        the transactions in progress at the target's last checkpoint, and the
        rewound node reads it at start.  A transaction still open when the
        target is shut down for the rewind must not be in it: it would be
        aborted at the promotion of the rewound node with undo from the
        target's history.  Its changes reached WAL before the shutdown.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				state = {}

				def diverge():
					self.horizon_workload(master, 20, 'master')
					self.horizon_workload(replica, 20, 'replica')
					# The source changes a row the target's open transaction
					# changes too
					replica.safe_psql(
					    "UPDATE o_test SET val = 'source' WHERE id = 7")
					state['open'] = master.connect()
					state['open'].begin()
					state['open'].execute(
					    "UPDATE o_test SET val = 'open' WHERE id = 7; "
					    "INSERT INTO o_test VALUES (6000, 'open', 'x')")
					state['open'].execute("SELECT orioledb_flush_local_wal()")

					def last_xids_count():
						data_dir = os.path.join(master.data_dir,
						                        'orioledb_data')
						numbers = [
						    int(name.split('.')[0], 10)
						    for name in os.listdir(data_dir)
						    if re.fullmatch(r'[0-9]+\.xid', name)
						]
						self.assertTrue(numbers, os.listdir(data_dir))
						with open(
						    os.path.join(data_dir, f'{max(numbers)}.xid'),
						    'rb') as xid_file:
							return struct.unpack('=I', xid_file.read(4))[0]

					# A checkpoint with the transaction open names it ...
					master.safe_psql("CHECKPOINT")
					self.assertGreaterEqual(last_xids_count(), 1)
					# ... the shutdown one aborts it first
					master.stop()
					self.assertEqual(last_xids_count(), 0)

				self.rewind_in_progress_trx(
				    master,
				    replica,
				    self.create_table_sql('o_test', 1000) +
				    "CREATE INDEX o_test_val_idx ON o_test (val);",
				    "UPDATE o_test SET val = 'trx' WHERE mod(id, 10) = 1;",
				    before_rewind=diverge)
				try:
					state['open'].close()
				except Exception:
					pass
				self.assertEqual(
				    master.execute("SELECT val FROM o_test WHERE id = 7"),
				    [('source', )])
				self.exercise_rewound(master, replica)

	def test_pg_rewind_parallel_recovery_workers(self):
		"""
        Both nodes run recovery with parallel workers: the promoted source
        captures the keys in several processes, and the rewound target
        replays the source's WAL through them.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				# pg_rewind copies the source's configuration to the target
				replica.append_conf("orioledb.recovery_pool_size = 4\n"
				                    "orioledb.recovery_idx_pool_size = 1")

				def diverge():
					self.horizon_workload(master, 45, 'master')
					self.horizon_workload(replica, 30, 'replica')

				self.rewind_in_progress_trx(
				    master,
				    replica,
				    self.create_table_sql('o_test', 1000) +
				    "CREATE INDEX o_test_val_idx ON o_test (val);",
				    "UPDATE o_test SET val = 'trx' WHERE mod(id, 10) = 1;",
				    before_rewind=diverge)
				for node in (master, replica):
					self.assertEqual(
					    node.execute("SHOW orioledb.recovery_pool_size"),
					    [('4', )])
				self.exercise_rewound(master, replica)

	def test_pg_rewind_horizons_rewind_twice(self):
		"""
        The rewound node is promoted and diverges from its old source, which
        is then rewound onto it: the xid horizons seeded by the first rewind
        must hold for the second one.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:

				def diverge():
					self.horizon_workload(master, 45, 'master')
					self.horizon_workload(replica, 30, 'replica')

				self.rewind_in_progress_trx(
				    master,
				    replica,
				    self.create_table_sql('o_test', 1000) +
				    "CREATE INDEX o_test_val_idx ON o_test (val);",
				    "UPDATE o_test SET val = 'trx' WHERE mod(id, 10) = 1;",
				    before_rewind=diverge)
				self.exercise_rewound(master, replica)

				# The old source runs past the promoted master, then it is
				# the one that is rewound
				self.horizon_workload(replica, 25, 'old_source')
				self.horizon_workload(master, 20, 'new_primary')
				self.rewind_and_follow(replica, master)
				with open(replica.pg_log_file, 'r') as log_file:
					self.assertIn('orioledb rewind ended', log_file.read())
				self.assert_same_tables(replica, master)
				self.horizon_workload(master, 15, 'again')
				self.catchup_orioledb(replica)
				self.assert_same_tables(replica, master)
				self.check_tbl(master)

	def test_pg_rewind_killed_after_rewind_file(self):
		"""
        pg_rewind is killed right after the plugin wrote the rewind file.
        Running it again must give a correct rewound node.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:

				def killed_rewind():
					master.stop()
					self.pg_rewind_master(master,
					                      replica.port,
					                      'origin',
					                      kill_after_rewind_file=True)

				self.rewind_in_progress_trx(
				    master,
				    replica,
				    self.create_table_sql('o_test', 1000),
				    "UPDATE o_test SET val = 'trx' WHERE mod(id, 10) = 1;",
				    before_rewind=killed_rewind)
				self.assert_same_tables(master, replica)
				self.exercise_rewound(master, replica)

	def test_pg_rewind_crash_before_first_checkpoint(self):
		"""
        The rewound node crashes after it starts and before it writes any
        OrioleDB checkpoint, so the rewind file is still there and its
        control file is still the one from before pg_rewind.  It must
        restart and catch up.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				control = os.path.join(master.data_dir, 'orioledb_data',
				                       'control')
				before_start = []
				start = self.start_master_as_standby

				def start_and_remember(*args, **kwargs):
					with open(control, 'rb') as f:
						before_start.append(f.read())
					start(*args, **kwargs)

				self.start_master_as_standby = start_and_remember
				self.rewind_in_progress_trx(
				    master, replica, self.create_table_sql('o_test', 1000),
				    "UPDATE o_test SET val = 'trx' WHERE mod(id, 10) = 1;")
				master.stop(['-m', 'immediate'])
				with open(control, 'rb') as f:
					self.assertEqual(before_start[0], f.read())
				master.start()
				self.catchup_orioledb(master)
				self.assert_same_tables(master, replica)
				self.exercise_rewound(master, replica)

	def test_pg_rewind_crash_during_rewind_replay(self):
		"""
        The rewound node crashes while it applies the rewind file at start.
        The next start applies the file again and must give a correct node.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				start = self.start_master_as_standby

				def start_and_crash(master, replica, primary_conninfo,
				                    master_slot):
					master.append_conf(
					    "orioledb.debug_rewind_crash_after_rows = 50")
					with self.assertRaises(testgres.StartNodeException):
						start(master, replica, primary_conninfo, master_slot)
					with open(master.pg_log_file, 'r') as f:
						text = f.read()
					self.assertIn('debug_rewind_crash_after_rows reached',
					              text)
					self.assertNotIn('orioledb rewind ended', text)
					master.append_conf(
					    "orioledb.debug_rewind_crash_after_rows = 0")
					master.start()

				self.start_master_as_standby = start_and_crash
				self.rewind_in_progress_trx(
				    master, replica, self.create_table_sql('o_test', 1000),
				    "UPDATE o_test SET val = 'trx' WHERE mod(id, 2) = 1;")
				with open(master.pg_log_file, 'r') as f:
					self.assertIn('orioledb rewind ended', f.read())
				self.assert_same_tables(master, replica)
				self.exercise_rewound(master, replica)

	def test_pg_rewind_crash_in_first_checkpoint(self):
		"""
        The rewound node crashes in its first checkpoint after it wrote the
        OrioleDB control file and before it removed the rewind file.  The
        next start applies the rewind file again over the files of that
        checkpoint and must give a correct node.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				start = self.start_master_as_standby

				def start_with_stopevents(master, *args, **kwargs):
					master.append_conf("orioledb.enable_stopevents = true")
					start(master, *args, **kwargs)

				self.start_master_as_standby = start_with_stopevents
				self.rewind_in_progress_trx(
				    master, replica, self.create_table_sql('o_test', 1000),
				    "UPDATE o_test SET val = 'trx' WHERE mod(id, 10) = 1;")
				data = os.path.join(master.data_dir, 'orioledb_data')
				rewind = os.path.join(data, 'rewind')
				self.assertTrue(os.path.exists(rewind))
				with open(os.path.join(data, 'control'), 'rb') as f:
					control = f.read()

				replica.safe_psql(
				    "UPDATE o_test SET val = 'source' WHERE mod(id, 10) = 2;"
				    "CHECKPOINT;")
				self.catchup_orioledb(master)
				master.safe_psql("SELECT pg_stopevent_set("
				                 "'checkpoint_before_post_process', 'true')")
				t = ThreadQueryExecutor(master.connect(), "CHECKPOINT;")
				t.start()
				wait_checkpointer_stopevent(master)
				with open(os.path.join(data, 'control'), 'rb') as f:
					self.assertNotEqual(control, f.read())
				self.assertTrue(os.path.exists(rewind))
				master.stop(['-m', 'immediate'])
				try:
					t.join()
				except Exception:
					pass

				replica.safe_psql(
				    "UPDATE o_test SET val = 'later' WHERE mod(id, 10) = 3;")
				master.start()
				self.catchup_orioledb(master)
				with open(master.pg_log_file, 'r') as f:
					self.assertIn('does not match recovery', f.read())
				self.assert_same_tables(master, replica)
				self.exercise_rewound(master, replica)

	def test_pg_rewind_start_after_killed_rewind(self):
		"""
        pg_rewind is killed right after the plugin wrote the rewind file, and
        the old primary is started as it is.  It must keep its own data: the
        rewind file of the unfinished run must not be applied.  Then it is
        rewound properly.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:

				def killed_rewind_then_start():
					own = self.table_digest(master, 'o_test')
					master.stop()
					self.pg_rewind_master(master,
					                      replica.port,
					                      'origin',
					                      kill_after_rewind_file=True)
					self.assertTrue(
					    os.path.exists(
					        os.path.join(master.data_dir, 'orioledb_data',
					                     'rewind')))
					master.start()
					self.assertEqual(own, self.table_digest(master, 'o_test'))
					# Crash recovery with redo, before its first checkpoint
					master.safe_psql(
					    "UPDATE o_test SET val = 'own' WHERE id = 5;")
					own = self.table_digest(master, 'o_test')
					master.stop(['-m', 'immediate'])
					master.start()
					self.assertEqual(own, self.table_digest(master, 'o_test'))
					master.stop()
					with open(master.pg_log_file, 'r') as f:
						log = f.read()
					self.assertIn('does not match recovery', log)
					self.assertNotIn('orioledb rewind started', log)

				self.rewind_in_progress_trx(
				    master,
				    replica,
				    self.create_table_sql('o_test', 1000),
				    "UPDATE o_test SET val = 'trx' WHERE mod(id, 10) = 1;",
				    before_rewind=killed_rewind_then_start)
				self.assert_same_tables(master, replica)
				self.exercise_rewound(master, replica)

	def test_pg_rewind_standby_start_after_killed_rewind(self):
		"""
        pg_rewind is killed right after the plugin wrote the rewind file, and
        the old primary is started as a standby of the promoted node anyway.
        PostgreSQL refuses it before recovery, so the rewind file is not
        applied, and a later complete pg_rewind gives a correct node.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:

				def killed_rewind_then_standby():
					master.stop()
					self.pg_rewind_master(master,
					                      replica.port,
					                      'origin',
					                      kill_after_rewind_file=True)
					with self.assertRaises(Exception):
						self.start_master_as_standby(
						    master, replica, {
						        "host": replica.host,
						        "port": replica.port,
						        "gssencmode": 'disable'
						    }, 'origin')
					with open(master.pg_log_file, 'r') as f:
						log = f.read()
					self.assertIn('is not a child of this server', log)
					self.assertNotIn('orioledb rewind started', log)

				self.rewind_in_progress_trx(
				    master,
				    replica,
				    self.create_table_sql('o_test', 1000),
				    "UPDATE o_test SET val = 'trx' WHERE mod(id, 10) = 1;",
				    before_rewind=killed_rewind_then_standby)
				self.assert_same_tables(master, replica)
				self.exercise_rewound(master, replica)

	def test_pg_rewind_in_progress_target_trx_undo(self):
		with self.node as master:
			self.enable_archive(master)
			master.start()

			with self.getReplica() as replica:
				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    CREATE TABLE test_table (
                        x integer NOT NULL PRIMARY KEY,
                        y integer
                    ) USING orioledb;
                    INSERT INTO test_table (x, y)
                        SELECT id, 1 FROM generate_series(1, 5) id;
                    select * from
                        pg_create_physical_replication_slot('replica');
                """)
				master.safe_psql("CHECKPOINT;")

				replica.append_conf(primary_slot_name='replica')
				replica.start()
				con1 = master.connect()
				con2 = master.connect()
				con3 = master.connect()

				con2.begin()
				con2.execute("""INSERT INTO test_table (x, y)
                    SELECT id, 10 FROM generate_series(4001, 4010) id""")
				con2.execute("""SAVEPOINT s1;""")
				con2.execute("""UPDATE test_table SET y = 10 WHERE x = 5""")
				con2.execute("""SAVEPOINT s2;""")
				con2.execute("""UPDATE test_table SET y = 11 WHERE x = 5""")
				con2.execute("""SAVEPOINT s3;""")
				con2.execute("""UPDATE test_table SET y = 12 WHERE x = 5""")
				con2.execute("""SAVEPOINT s4;""")
				con2.execute("""UPDATE test_table SET y = 13 WHERE x = 5""")
				con2.execute("""SAVEPOINT s5;""")
				con2.execute("""UPDATE test_table SET y = 14 WHERE x = 5""")

				con1.begin()
				con1.execute("""INSERT INTO test_table (x, y)
                    SELECT id, 2 FROM generate_series(6, 1000) id""")
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)
				self.assertEqual(
				    replica.execute("SELECT COUNT(*) FROM test_table")[0][0],
				    5)
				replica.promote()
				replica.safe_psql("CHECKPOINT;")
				con1.execute("""INSERT INTO test_table (x, y)
                    SELECT id, 3 FROM generate_series(1001, 2000) id""")
				con1.execute("SELECT orioledb_flush_local_wal()")
				master.safe_psql("""INSERT INTO test_table (x, y)
                    SELECT id, 4 FROM generate_series(2001, 3000) id""")
				con3.execute("""INSERT INTO test_table (x, y)
                    SELECT id, 5 FROM generate_series(3001, 3500) id""")
				con1.commit()
				con3.rollback()
				con2.commit()
				con1.close()
				con2.close()
				con3.close()
				self.assertEqual(
				    master.execute("SELECT COUNT(*) FROM test_table")[0][0],
				    3010)
				self.assertEqual(
				    replica.execute("SELECT COUNT(*) FROM test_table")[0][0],
				    5)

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
				self.pg_rewind_master(master, replica.port, master_slot)
				self.start_master_as_standby(master, replica, primary_conninfo,
				                             master_slot)
				self.assertEqual(
				    master.execute("SELECT COUNT(*) FROM test_table")[0][0], 5)

	TARGET_ROW_LOCKS = [
	    "BEGIN;"
	    f"SELECT * FROM o_test WHERE id = {100 + i} FOR {mode};"
	    "COMMIT;" for mode in ('UPDATE', 'SHARE') for i in range(12)
	]

	def test_pg_rewind_target_row_locks_of_own_oxid(self):
		"""
        The source's transactions with the oxids of the target's lockers
        change, lock and delete the locked rows themselves.
        """
		source_sql = []
		for i in range(6):
			source_sql += [
			    f"UPDATE o_test SET val = 's{i}' WHERE id BETWEEN 100 AND 111",
			    "BEGIN;"
			    f"UPDATE o_test SET val = 'r{i}' WHERE id BETWEEN 100 AND 111;"
			    "ROLLBACK;", "BEGIN;"
			    "SELECT * FROM o_test WHERE id BETWEEN 100 AND 111 FOR UPDATE;"
			    f"DELETE FROM o_test WHERE id = {100 + i};"
			    "COMMIT;"
			]
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				self.rewind_diverged(
				    master, replica, self.create_table_sql('o_test',
				                                           1000), source_sql,
				    ["UPDATE o_test SET val = 'm' WHERE id = 500;"] +
				    self.TARGET_ROW_LOCKS)
				self.assert_same_tables(master, replica)
				self.exercise_rewound(master, replica)

	def test_pg_rewind_target_oxids_without_wal_first(self):
		"""
        The lowest oxid of the target's WAL after the divergence point is
        above the ones the source's WAL names: the transactions before it
        only locked rows.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				self.rewind_diverged(
				    master, replica, self.create_table_sql('o_test', 1000), [
				        f"UPDATE o_test SET val = 's{i}' WHERE id BETWEEN 100 AND 111"
				        for i in range(6)
				    ], self.TARGET_ROW_LOCKS +
				    ["UPDATE o_test SET val = 'm' WHERE id = 500;"])
				self.assert_same_tables(master, replica)
				self.exercise_rewound(master, replica)

	def rewind_replica_onto_master(self, master, replica):
		master_slot = 'origin'
		master.safe_psql(
		    f"SELECT pg_create_physical_replication_slot('{master_slot}');")
		self.pg_rewind_master(replica, master.port, master_slot)
		primary_conninfo = {
		    "host": master.host,
		    "port": master.port,
		    "gssencmode": 'disable',
		    "target_session_attrs": 'any'
		}
		self.start_master_as_standby(replica, master, primary_conninfo,
		                             master_slot)
		self.catchup_orioledb(replica)
		self.assert_same_tables(replica, master)

	def test_pg_rewind_promoted_target_oxids_without_wal(self):
		"""
        A promoted replica whose transactions only locked rows is rewound
        onto the master: its own promotion logged the oxid floor.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    SELECT pg_create_physical_replication_slot('replica');
                """)
				self.run_sql(master, self.create_table_sql('o_test', 1000))
				replica.append_conf(primary_slot_name='replica')
				replica.start()
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)
				replica.promote()
				replica.safe_psql("CHECKPOINT;")
				self.run_sql(replica, self.TARGET_ROW_LOCKS)
				for i in range(6):
					master.safe_psql(
					    f"UPDATE o_test SET val = 's{i}' WHERE id BETWEEN 100 AND 111"
					)

				# Stay on the master's timeline, not the replica's own one
				replica.append_conf(recovery_target_timeline='current')
				self.rewind_replica_onto_master(master, replica)
				self.exercise_rewound(replica, master)

	def test_pg_rewind_source_promoted_without_replay(self):
		"""
        The source's promotion had no record to replay, so no recovery
        process gave it the oxid floor.  The target went on as a primary on
        the old timeline.
        """
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    SELECT pg_create_physical_replication_slot('replica');
                """)
				self.run_sql(master, self.create_table_sql('o_test', 1000))
				replica.append_conf(primary_slot_name='replica')
				replica.start()
				master.safe_psql("CHECKPOINT;")
				self.catchup_orioledb(replica)
				end_lsn = master.execute("SELECT pg_current_wal_lsn()")[0][0]
				master.stop()
				replica.poll_query_until(
				    f"SELECT pg_last_wal_replay_lsn() > '{end_lsn}'::pg_lsn")
				replica.stop()

				os.remove(os.path.join(replica.data_dir, "standby.signal"))
				replica.start()
				replica.safe_psql(
				    "UPDATE o_test SET val = 't' WHERE id BETWEEN 100 AND 111")

				signal_name = os.path.join(master.data_dir, "standby.signal")
				with open(signal_name, 'a'):
					os.utime(signal_name, None)
				master.start()
				master.promote()
				master.safe_psql("CHECKPOINT;")
				for i in range(6):
					master.safe_psql(
					    f"UPDATE o_test SET val = 's{i}' WHERE id BETWEEN 200 AND 211"
					)

				self.rewind_replica_onto_master(master, replica)
