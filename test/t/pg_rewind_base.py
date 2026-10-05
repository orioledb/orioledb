import copy
from itertools import chain
from collections import Counter
import os
from shutil import rmtree
import socket
import subprocess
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

from .base_test import BaseTest, generate_string

REWIND_KEYS_WARNING = "Target and source servers don't have the OrioleDB rewind keys"


class PgRewindBase(BaseTest):

	def pg_rewind(self,
	              target,
	              source_port,
	              verbose=False,
	              rewind_log_file=None,
	              extension_option="--extension",
	              source_pgdata=None):
		if platform == "darwin":
			dlsuffix = 'dylib'
		elif platform == "win32":
			dlsuffix = 'dll'
		else:
			dlsuffix = 'so'

		pg_rewind_params = [
		 get_bin_path("pg_rewind"),
		 extension_option, f"pg_rewind_orioledb.{dlsuffix}",
		 "--target-pgdata", target,
		]  # yapf: disable

		if source_pgdata is not None:
			pg_rewind_params.extend(["--source-pgdata", source_pgdata])
		else:
			pg_rewind_params.extend([
			    "--source-server",
			    f"port={source_port} dbname={default_dbname()}"
			])

		if verbose == True:
			pg_rewind_params.extend(["--progress", "--debug"])

		if rewind_log_file != None:
			os.environ["ORIOLEDB_REWIND_LOG"] = str(rewind_log_file)

		# start psql process
		process = subprocess.Popen(pg_rewind_params,
		                           stdin=subprocess.PIPE,
		                           stdout=subprocess.PIPE,
		                           stderr=subprocess.PIPE)

		# wait until it finishes and get stdout and stderr
		out, err = process.communicate()
		if (verbose == True):
			with open(rewind_log_file, "a") as f:
				f.write(out.decode("utf-8"))
				f.write(err.decode("utf-8"))
		elif (process.returncode != 0):
			print(out.decode("utf-8"))
			print(err.decode("utf-8"))
		self.assertEqual(process.returncode, 0)
		return process.returncode, out, err

	def pg_rewind_master(self,
	                     master: testgres.PostgresNode,
	                     new_master_port: int,
	                     master_slot: str,
	                     verbose=False,
	                     rewind_log_file=None,
	                     **rewind_args):
		if master.status() == NodeStatus.Running:
			master.stop()
		master_cleanup_command = f'pg_archivecleanup {self.archive_dir} %r'
		master.append_conf(recovery_target_timeline='latest',
		                   archive_cleanup_command=master_cleanup_command,
		                   restore_command=f'cp {self.archive_dir}/%f %p',
		                   primary_slot_name=master_slot)
		if rewind_log_file == None:
			rewind_log_file = master.pg_log_file
		return self.pg_rewind(master.data_dir, new_master_port, verbose,
		                      rewind_log_file, **rewind_args)

	def start_master_as_standby(self,
	                            master: testgres.PostgresNode,
	                            replica: testgres.PostgresNode,
	                            primary_conninfo: dict,
	                            master_slot: str,
	                            start_params=[]):
		master._assign_master(replica)
		master.append_conf(port=master.port)
		master.append_conf(primary_conninfo=options_string(**primary_conninfo),
		                   primary_slot_name=master_slot,
		                   filename=PG_AUTO_CONF_FILE)
		signal_name = os.path.join(master.data_dir, "standby.signal")
		with open(signal_name, 'a'):
			os.utime(signal_name, None)
		master.start(start_params)

	def enable_archive(self, node):
		self.archive_dir = os.path.join(node.base_dir, 'archive')
		node.os_ops.makedirs(self.archive_dir)
		archive_command = (f'test ! -f {self.archive_dir}/%f ' +
		                   f'&& cp %p {self.archive_dir}/%f')
		node.append_conf(archive_mode="on",
		                 archive_command=archive_command,
		                 wal_log_hints="on")

	def spawn_standby_of(self, node: testgres.PostgresNode, name):
		# A standby of node on a port of its own: the test's two ports are
		# taken by the master and the replica
		base_dir = os.path.join(os.path.dirname(node.base_dir),
		                        f"{self.myName}_{name}")
		if os.path.exists(base_dir):
			rmtree(base_dir)
		with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
			s.bind(("", 0))
			port = s.getsockname()[1]
		standby = testgres.get_new_node(name, base_dir=base_dir, port=port)
		subprocess.run([
		    get_bin_path("pg_basebackup"), "-D", standby.data_dir, "-h",
		    node.host, "-p",
		    str(node.port), "-X", "stream", "-R", "-c", "fast"
		],
		               check=True)
		standby.append_conf(port=port, primary_slot_name='')
		standby._assign_master(node)
		return self.trackNode(standby)

	@staticmethod
	def rewind_keys_files(node):
		# Return all rewind_keys file names
		return glob.glob(
		    os.path.join(node.data_dir, 'orioledb_data', 'rewind_keys_*'))

	@staticmethod
	def run_sql(node, sql):
		for query in ([sql] if isinstance(sql, str) else sql):
			node.safe_psql(query)

	@staticmethod
	def table_digest(node, table):
		return node.execute(f"""
            SELECT count(*), coalesce(sum(hashtext(t::text)), 0)
                FROM {table} t
        """)[0]

	@staticmethod
	def create_table_sql(table, rows, access_method='orioledb'):
		return f"""
            CREATE TABLE {table} (
                id integer NOT NULL PRIMARY KEY,
                val text,
                pad text
            ) USING {access_method};
            INSERT INTO {table}
                SELECT id, 'orig', repeat('x', 60)
                    FROM generate_series(1, {rows}) id;
        """

	@staticmethod
	def divergence_sql(*tables):
		"""
        Changes for the promoted replica and for the old master.  Every
        transaction changes all the tables the same way.  Part of the master
        changes is checkpointed, the rest is only in WAL.
        """

		def each(statements):
			return "".join(statements.format(t=t) for t in tables)

		replica_sql = [
		    each("UPDATE {t} SET val = 'replica' WHERE id % 100 = 0;")
		]
		master_sql = [
		    each("UPDATE {t} SET val = 'master' WHERE id % 100 = 1;"
		         "DELETE FROM {t} WHERE id % 100 = 2;"), "CHECKPOINT;",
		    each("UPDATE {t} SET val = 'master2' WHERE id % 100 = 3;")
		]
		return replica_sql, master_sql

	def rewind_diverged(self,
	                    master: testgres.PostgresNode,
	                    replica: testgres.PostgresNode,
	                    setup_sql,
	                    replica_sql,
	                    master_sql,
	                    source_pgdata=False,
	                    **rewind_args):
		"""
        Run setup_sql on the master and stream it to the replica, promote the
        replica, diverge the nodes with replica_sql and master_sql, then
        pg_rewind the master and start it as a standby of the replica.
        The master has caught up with the replica when this returns.
        """
		master.safe_psql("""
            CREATE EXTENSION orioledb;
            SELECT pg_create_physical_replication_slot('replica');
        """)
		self.run_sql(master, setup_sql)
		replica.append_conf(primary_slot_name='replica')
		replica.start()
		master.safe_psql("CHECKPOINT;")
		self.catchup_orioledb(replica)
		replica.promote()
		replica.safe_psql("CHECKPOINT;")
		self.run_sql(replica, replica_sql)
		self.run_sql(master, master_sql)
		self.rewind_and_follow(master, replica, source_pgdata, **rewind_args)

	def rewind_in_progress_trx(self,
	                           master: testgres.PostgresNode,
	                           replica: testgres.PostgresNode,
	                           setup_sql,
	                           trx_sql,
	                           committed_sql=None,
	                           before_rewind=None):
		"""
        Run setup_sql on the master and stream it to the replica.  Then run
        trx_sql in a transaction that is still in progress when the replica
        is promoted: its changes reach the WAL before the last common
        checkpoint, the promoted replica aborts it, and the master commits it
        after the split.  committed_sql runs and commits meanwhile, before the
        last common checkpoint, so both nodes keep it.  Then pg_rewind the
        master and start it as a standby of the replica.  The master has
        caught up with the replica when this returns.  Returns what
        pg_rewind() does.
        """
		master.safe_psql("""
            CREATE EXTENSION orioledb;
            SELECT pg_create_physical_replication_slot('replica');
        """)
		self.run_sql(master, setup_sql)
		replica.append_conf(primary_slot_name='replica')
		replica.start()
		con = master.connect()
		con.begin()
		con.execute(trx_sql)
		con.execute("SELECT orioledb_flush_local_wal()")
		if committed_sql:
			master.safe_psql(committed_sql)
		master.safe_psql("CHECKPOINT;")
		self.catchup_orioledb(replica)
		replica.promote()
		replica.safe_psql("CHECKPOINT;")
		con.commit()
		con.close()
		if before_rewind:
			before_rewind()
		return self.rewind_and_follow(master, replica)

	def rewind_and_follow(self,
	                      master: testgres.PostgresNode,
	                      replica: testgres.PostgresNode,
	                      source_pgdata=False,
	                      **rewind_args):
		master_slot = 'origin'
		replica.safe_psql(
		    f"SELECT pg_create_physical_replication_slot('{master_slot}');")
		if source_pgdata:
			# --source-pgdata needs a cleanly shut down source
			replica.stop()
			rewind_args['source_pgdata'] = replica.data_dir
		result = self.pg_rewind_master(master, replica.port, master_slot,
		                               **rewind_args)
		if source_pgdata:
			replica.start()
		primary_conninfo = {
		    "host": replica.host,
		    "port": replica.port,
		    "gssencmode": 'disable',
		    "target_session_attrs": 'any'
		}
		self.start_master_as_standby(master, replica, primary_conninfo,
		                             master_slot)
		self.catchup_orioledb(master)
		return result

	def check_in_progress_trx_rewind(self,
	                                 trx_sql,
	                                 committed_sql=None,
	                                 orig_rows=1000):
		# One transaction changes an OrioleDB table and a heap table the same
		# way.  It is in progress after common checkpoint: the promoted replica
		# aborts it, the master commits it.  After the rewind both tables must
		# have the same rows.
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				tables = ['o_test', 'h_test']

				def each(sql):
					return sql and "".join(sql.format(t=t) for t in tables)

				_, _, err = self.rewind_in_progress_trx(
				    master, replica,
				    self.create_table_sql('o_test', 1000) +
				    self.create_table_sql('h_test', 1000, 'heap'),
				    each(trx_sql), each(committed_sql))
				self.assertNotIn(REWIND_KEYS_WARNING, err.decode())
				result = {}
				for name, node in [('replica', replica), ('master', master)]:
					for table in tables:
						result[(name, table)] = node.execute(f"""
                            SELECT count(*), count(*) FILTER (WHERE val = 'orig')
                                FROM {table}
                        """)[0]
				self.assertEqual(result,
				                 {key: (1000, orig_rows)
				                  for key in result})

	def _substract_lists(self, list1: list, list2: list) -> list:
		remaining = Counter(list2)
		result = []
		for val in list1:
			if remaining[val]:
				remaining[val] -= 1
			else:
				result.append(val)
		return sorted(result)

	def _merge_dicts(self, obj1, obj2):
		if isinstance(obj1, list):
			if isinstance(obj2, list):
				obj1.extend(obj2)
			else:
				obj1.append(obj2)
		elif isinstance(obj1, dict):
			if isinstance(obj2, dict):
				for key in obj2:
					if key in obj1:
						obj1[key] = self._merge_dicts(obj1[key], obj2[key])
					else:
						obj1[key] = obj2[key]
		return obj1

	class _RewindTest:

		def __init__(self, test_case: BaseTest):
			self.test_case = test_case
			self.master = test_case.node
			self.replica = test_case.replica
			pass

		def subtest(self):
			return self.test_case.subTest(self.__class__.__name__)

		def before_promote(self):
			pass

		def after_promote(self):
			pass

		def before_rewind(self):
			pass

		def after_rewind(self):
			pass

	class _SecondaryIndexRevivalTest(_RewindTest):

		def before_promote(self):
			self.master.safe_psql("""
                CREATE TABLE test1 (
                    x integer NOT NULL PRIMARY KEY,
                    y integer
                ) USING orioledb;
                CREATE INDEX test1_ix1 ON test1 (y);
                INSERT INTO test1 (x, y)
                    SELECT id, (id + 2) % 5 + 1
                        FROM generate_series(1, 5) id;
            """)
			return {
			    'tables': {
			        '+': ['test1']
			    },
			    'indices': {
			        '+': ['test1_pkey', 'test1_ix1', 'toast']
			    }
			}

		def after_promote(self):
			self.master.safe_psql("""
                DROP INDEX test1_ix1;
            """)

			self.replica.safe_psql("""
                INSERT INTO test1 (x, y)
                    SELECT id, (id + 2) % 5 + 1
                        FROM generate_series(6, 10) id;
            """)

			return {'master': {'indices': {'-': ['test1_ix1']}}}

		def before_rewind(self):
			self.test_case.assertEqual(
			    self.master.execute("""
                    SELECT * FROM test1 ORDER BY x"""),
			    [(1, 4), (2, 5), (3, 1), (4, 2), (5, 3)])
			self.test_case.assertEqual(
			    self.master.execute("""
                    SELECT * FROM test1 ORDER BY y"""),
			    [(3, 1), (4, 2), (5, 3), (1, 4), (2, 5)])
			self.test_case.assertEqual(
			    self.replica.execute("""
                    SELECT * FROM test1 ORDER BY x"""),
			    [(1, 4), (2, 5), (3, 1), (4, 2), (5, 3), (6, 4), (7, 5),
			     (8, 1), (9, 2), (10, 3)])
			self.test_case.assertEqual(
			    self.replica.execute("""
                    SELECT * FROM test1 ORDER BY y, x"""), [(3, 1), (8, 1),
			                                                (4, 2), (9, 2),
			                                                (5, 3), (10, 3),
			                                                (1, 4), (6, 4),
			                                                (2, 5), (7, 5)])

		def after_rewind(self):
			self.test_case.assertEqual(
			    self.master.execute("""
                    SELECT * FROM test1 ORDER BY x"""),
			    [(1, 4), (2, 5), (3, 1), (4, 2), (5, 3), (6, 4), (7, 5),
			     (8, 1), (9, 2), (10, 3)])
			self.test_case.assertEqual(
			    self.master.execute("""
                    SELECT * FROM test1 ORDER BY y, x"""), [(3, 1), (8, 1),
			                                                (4, 2), (9, 2),
			                                                (5, 3), (10, 3),
			                                                (1, 4), (6, 4),
			                                                (2, 5), (7, 5)])

	class _PrimaryIndexRevivalTest(_RewindTest):

		def before_promote(self):
			self.master.safe_psql("""
                CREATE TABLE test1b (
                    x integer NOT NULL PRIMARY KEY,
                    y integer
                ) USING orioledb;
                CREATE INDEX test1b_ix1 ON test1 (y);
                INSERT INTO test1b (x, y)
                    SELECT id, (id + 2) % 5 + 1
                        FROM generate_series(1, 5) id;
            """)
			return {
			    'tables': {
			        '+': ['test1b']
			    },
			    'indices': {
			        '+': ['test1b_pkey', 'test1b_ix1', 'toast']
			    }
			}

		def after_promote(self):
			self.master.safe_psql("""
                ALTER TABLE test1b DROP CONSTRAINT test1b_pkey;
            """)

			self.replica.safe_psql("""
                INSERT INTO test1b (x, y)
                    SELECT id, (id + 2) % 5 + 1
                        FROM generate_series(6, 10) id;
            """)

			return {
			    'master': {
			        'indices': {
			            '-': ['test1b_pkey'],
			            '+': ['ctid_primary']
			        }
			    }
			}

		def before_rewind(self):
			self.test_case.assertEqual(
			    self.master.execute("""
                    SELECT * FROM test1b ORDER BY x"""),
			    [(1, 4), (2, 5), (3, 1), (4, 2), (5, 3)])
			self.test_case.assertEqual(
			    self.master.execute("""
                    SELECT * FROM test1b ORDER BY y"""),
			    [(3, 1), (4, 2), (5, 3), (1, 4), (2, 5)])
			self.test_case.assertEqual(
			    self.replica.execute("""
                    SELECT * FROM test1b ORDER BY x"""),
			    [(1, 4), (2, 5), (3, 1), (4, 2), (5, 3), (6, 4), (7, 5),
			     (8, 1), (9, 2), (10, 3)])
			self.test_case.assertEqual(
			    self.replica.execute("""
                    SELECT * FROM test1b ORDER BY y, x"""), [(3, 1), (8, 1),
			                                                 (4, 2), (9, 2),
			                                                 (5, 3), (10, 3),
			                                                 (1, 4), (6, 4),
			                                                 (2, 5), (7, 5)])

		def after_rewind(self):
			self.test_case.assertEqual(
			    self.master.execute("""
                    SELECT * FROM test1b ORDER BY x"""),
			    [(1, 4), (2, 5), (3, 1), (4, 2), (5, 3), (6, 4), (7, 5),
			     (8, 1), (9, 2), (10, 3)])
			self.test_case.assertEqual(
			    self.master.execute("""
                    SELECT * FROM test1b ORDER BY y, x"""), [(3, 1), (8, 1),
			                                                 (4, 2), (9, 2),
			                                                 (5, 3), (10, 3),
			                                                 (1, 4), (6, 4),
			                                                 (2, 5), (7, 5)])

	class _TableRevivalTest(_RewindTest):

		def before_promote(self):
			self.master.safe_psql("""
                CREATE TABLE test1a (
                    x integer NOT NULL PRIMARY KEY,
                    y integer
                ) USING orioledb;
                INSERT INTO test1a (x, y)
                    SELECT id, 10 FROM generate_series(1, 5) id;
            """)
			return {
			    'tables': {
			        '+': ['test1a']
			    },
			    'indices': {
			        '+': ['test1a_pkey', 'toast']
			    }
			}

		def after_promote(self):
			self.master.safe_psql("""
                DROP TABLE test1a;
            """)
			return {
			    'master': {
			        'tables': {
			            '-': ['test1a']
			        },
			        'indices': {
			            '-': ['test1a_pkey', 'toast']
			        }
			    }
			}

		def after_rewind(self):
			self.test_case.assertEqual(
			    self.master.execute("SELECT COUNT(*) FROM test1a")[0][0], 5)

	class _RewindSysTreesInProgressTest(_RewindTest):

		def before_promote(self):
			self.master.safe_psql("""
                CREATE TABLE test2 (
                    x integer NOT NULL,
                    y integer
                ) USING orioledb;
                INSERT INTO test2 (x, y)
                    SELECT id, 2 FROM generate_series(1, 5) id;
            """)
			self.master.safe_psql("""
                ALTER TABLE test2 ADD PRIMARY KEY (x);
            """)
			return {
			    'tables': {
			        '+': ['test2']
			    },
			    'indices': {
			        '+': ['test2_pkey', 'toast']
			    }
			}

		def after_promote(self):
			replica_changes = {
			    'tables': {
			        '+': ['test2', 'test2', 'test2', 'test2'],
			        '-': []
			    },
			    'indices': {
			        '+': [
			            'ctid_primary', 'ctid_primary', 'ctid_primary',
			            'test2_renamed', 'test2_renamed', 'toast', 'toast',
			            'toast', 'toast'
			        ],
			        '-': ['test2_pkey']
			    }
			}
			self.master.safe_psql("""
                DROP TABLE test2;
            """)
			master_changes = {
			    'tables': {
			        '-': ['test2']
			    },
			    'indices': {
			        '-': ['test2_pkey', 'toast']
			    }
			}
			self.con1 = self.replica.connect()
			con1 = self.con1
			con1.begin()
			con1.execute("""
                ALTER INDEX test2_pkey RENAME TO test2_renamed;
            """)
			con1.execute("SAVEPOINT s0;")
			con1.execute("TRUNCATE test2;")
			con1.execute("""
                INSERT INTO test2 (x, y)
                    SELECT id, 210 FROM generate_series(1, 6) id;
            """)
			con1.execute("SAVEPOINT s1;")
			con1.execute("""
                ALTER TABLE test2 DROP CONSTRAINT test2_renamed;
            """)
			con1.execute("""
                INSERT INTO test2 (x, y)
                    SELECT id, 220 FROM generate_series(7, 10) id;
            """)
			con1.execute("SAVEPOINT s2;")
			con1.execute("TRUNCATE test2;")
			con1.execute("""
                INSERT INTO test2 (x, y)
                    SELECT id, 230 FROM generate_series(1, 20) id;
            """)
			con1.execute("SELECT orioledb_flush_local_wal()")
			return {'master': master_changes, 'replica': replica_changes}

		def after_rewind(self):
			self.con1.rollback()
			self.test_case.catchup_orioledb(self.master)
			self.test_case.assertEqual(
			    self.master.execute("SELECT COUNT(*) FROM test2")[0][0], 5)
			return {}

	class _ReplicaTableDropTest(_RewindTest):

		def before_promote(self):
			self.master.safe_psql("""
                CREATE TABLE test2a (
                    x integer NOT NULL PRIMARY KEY,
                    y integer
                ) USING orioledb;
                INSERT INTO test2a (x, y)
                    SELECT id, 20 FROM generate_series(1, 5) id;
            """)
			return {
			    'tables': {
			        '+': ['test2a']
			    },
			    'indices': {
			        '+': ['test2a_pkey', 'toast']
			    }
			}

		def after_promote(self):
			self.replica.safe_psql("""
                DROP TABLE test2a;
            """)
			return {
			    'replica': {
			        'tables': {
			            '-': ['test2a']
			        },
			        'indices': {
			            '-': ['test2a_pkey', 'toast']
			        }
			    }
			}

	class _NewTablesOnTargetAfterPromoteTest(_RewindTest):

		def after_promote(self):
			self.master.safe_psql("""
                CREATE TABLE test3 (
                    x integer,
                    y integer
                ) USING orioledb;
                CREATE TABLE test4 (
                    x integer NOT NULL PRIMARY KEY,
                    y integer
                ) USING orioledb;
                INSERT INTO test3 (x, y)
                    SELECT id, 3 FROM generate_series(1, 5) id;
                INSERT INTO test4 (x, y)
                    SELECT id, 4 FROM generate_series(1, 5) id;
            """)
			self.test_case.assertEqual(
			    self.master.execute("SELECT COUNT(*) FROM test3")[0][0], 5)
			self.test_case.assertEqual(
			    self.master.execute("SELECT COUNT(*) FROM test4")[0][0], 5)
			return {
			    'master': {
			        'tables': {
			            '+': ['test3', 'test4']
			        },
			        'indices': {
			            '+': ['ctid_primary', 'test4_pkey', 'toast', 'toast']
			        }
			    }
			}

	class _ToastAfterSysTreeRevivalTest(_RewindTest):

		def before_promote(self):
			self.master.safe_psql("""
                CREATE TABLE test5 (
                    x integer NOT NULL PRIMARY KEY,
                    y text
                ) USING orioledb;
            """)

			self.master_rows = []
			for i in range(0, 10):
				self.master_rows += [(i + 1, generate_string(10000, i))]
			self.replica_rows = self.master_rows.copy()

			for row in self.master_rows:
				self.master.safe_psql("""
                    INSERT INTO test5 VALUES (%d, '%s')
                """ % row)

			return {
			    'tables': {
			        '+': ['test5']
			    },
			    'indices': {
			        '+': ['test5_pkey', 'toast']
			    }
			}

		def after_promote(self):
			self.master.safe_psql("""
                TRUNCATE test5;
            """)

			self.master_rows = []
			for i in range(0, 15):
				self.master_rows += [(i + 1, generate_string(10000, i))]

			for row in self.master_rows:
				self.master.safe_psql("""
                    INSERT INTO test5 VALUES (%d, '%s')
                """ % row)

		def before_rewind(self):
			self.test_case.assertEqual(
			    self.master.execute("""
                    SELECT * FROM test5 ORDER BY x"""), self.master_rows)
			self.test_case.assertEqual(
			    self.replica.execute("""
                    SELECT * FROM test5 ORDER BY x"""), self.replica_rows)

		def after_rewind(self):
			self.test_case.assertEqual(
			    self.master.execute("""
                    SELECT * FROM test5 ORDER BY x"""), self.replica_rows)

	def _process_changes(self, changes, master_changes, replica_changes):
		if isinstance(changes, dict):
			if 'master' in changes:
				self._merge_dicts(master_changes, changes['master'])
			if 'replica' in changes:
				self._merge_dicts(replica_changes, changes['replica'])

		master_tables = [(x, ) for x in self._substract_lists(
		    master_changes["tables"]['+'], master_changes["tables"]['-'])]
		master_indices = [(x, ) for x in self._substract_lists(
		    master_changes["indices"]['+'], master_changes["indices"]['-'])]

		replica_tables = [(x, ) for x in self._substract_lists(
		    replica_changes["tables"]['+'], replica_changes["tables"]['-'])]
		replica_indices = [(x, ) for x in self._substract_lists(
		    replica_changes["indices"]['+'], replica_changes["indices"]['-'])]
		return [master_tables, master_indices, replica_tables, replica_indices]
