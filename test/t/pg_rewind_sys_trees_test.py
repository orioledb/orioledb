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


class PgRewindSysTreesTest(PgRewindBase):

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
				tests: List[self._RewindTest] = [
				    self._SecondaryIndexRevivalTest(self),
				    self._PrimaryIndexRevivalTest(self),
				    self._TableRevivalTest(self),
				    # self._RewindSysTreesInProgressTest(self),
				    # self._ReplicaTableDropTest(self),
				    # self._NewTablesOnTargetAfterPromoteTest(self),
				    # self._ToastAfterSysTreeRevivalTest(self)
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
