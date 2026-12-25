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

REWIND_KEYS_WARNING = "Target and source servers don't have the OrioleDB rewind keys"


class PgRewindBase(BaseTest):

	@staticmethod
	def dlsuffix():
		if platform == "darwin":
			return 'dylib'
		if platform == "win32":
			return 'dll'
		return 'so'

	def pg_rewind(self,
	              target,
	              source_port,
	              verbose=False,
	              rewind_log_file=None,
	              extension_option="--extension",
	              source_pgdata=None,
	              expect_error=False,
	              kill_after_rewind_file=False,
	              restore_target_wal=False,
	              dry_run=False):
		pg_rewind_params = [
		 get_bin_path("pg_rewind"),
		 extension_option, f"pg_rewind_orioledb.{self.dlsuffix()}",
		 "--target-pgdata", target,
		]  # yapf: disable

		if source_pgdata is not None:
			pg_rewind_params.extend(["--source-pgdata", source_pgdata])
		else:
			pg_rewind_params.extend([
			    "--source-server",
			    f"port={source_port} dbname={default_dbname()}"
			])

		if restore_target_wal:
			pg_rewind_params.append("--restore-target-wal")

		if dry_run:
			pg_rewind_params.append("--dry-run")

		if verbose == True:
			pg_rewind_params.extend(["--progress", "--debug"])

		if rewind_log_file != None:
			os.environ["ORIOLEDB_REWIND_LOG"] = str(rewind_log_file)

		# start psql process
		process = subprocess.Popen(pg_rewind_params,
		                           stdin=subprocess.PIPE,
		                           stdout=subprocess.PIPE,
		                           stderr=subprocess.PIPE)

		if kill_after_rewind_file:
			self.kill_after_rewind_file(process, target)
			expect_error = True

		# wait until it finishes and get stdout and stderr
		out, err = process.communicate()
		if (verbose == True):
			with open(rewind_log_file, "a") as f:
				f.write(out.decode("utf-8"))
				f.write(err.decode("utf-8"))
		elif (process.returncode != 0):
			print(out.decode("utf-8"))
			print(err.decode("utf-8"))
		if expect_error:
			self.assertNotEqual(process.returncode, 0)
		else:
			self.assertEqual(process.returncode, 0)
		return process.returncode, out, err

	def kill_after_rewind_file(self, process, target):
		"""
        SIGKILL pg_rewind as soon as the plugin has written the rewind file,
        before pg_rewind updates the target's files.
        """
		rewind = os.path.join(target, 'orioledb_data', 'rewind')
		while process.poll() is None and not os.path.exists(rewind):
			pass
		self.assertIsNone(process.poll(), "pg_rewind ended before the kill")
		process.kill()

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
			s.bind(("127.0.0.1", 0))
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

	@classmethod
	def divergence_keys(cls, node, promoted=None):
		# Return the OrioleDB rewind keys the promotion logged at the
		# beginning of its timeline, as the node sees them in its WAL.  The
		# promoted node is the one that was promoted: the node itself by
		# default.  None for a node that was not promoted.
		promoted = promoted or node
		promoted.safe_psql("CHECKPOINT")
		switchpoint = cls.switchpoint_of(promoted)
		if switchpoint is None:
			return None
		keys = node.execute(
		    f"SELECT keys FROM orioledb_pg_rewind_divergence_keys('{switchpoint}'::pg_lsn)"
		)[0][0]
		return None if keys is None else bytes(keys)

	@staticmethod
	def run_sql(node, sql):
		for query in ([sql] if isinstance(sql, str) or callable(sql) else sql):
			if callable(query):
				query(node)
			else:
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
	                           before_rewind=None,
	                           source_pgdata=False,
	                           **rewind_args):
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
		return self.rewind_and_follow(master, replica, source_pgdata,
		                              **rewind_args)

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
	                                 orig_rows=1000,
	                                 recovery_pool_size=None):
		# One transaction changes an OrioleDB table and a heap table the same
		# way.  It is in progress after common checkpoint: the promoted replica
		# aborts it, the master commits it.  After the rewind both tables must
		# have the same rows.
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				tables = ['o_test', 'h_test']

				if recovery_pool_size is not None:
					replica.append_conf(
					    f'orioledb.recovery_pool_size = {recovery_pool_size}')

				def each(sql):
					return sql and "".join(sql.format(t=t) for t in tables)

				_, _, err = self.rewind_in_progress_trx(
				    master, replica,
				    self.create_table_sql('o_test', 1000) +
				    self.create_table_sql('h_test', 1000, 'heap') +
				    "CREATE INDEX o_test_val_idx ON o_test (val);" +
				    "CREATE INDEX h_test_val_idx ON h_test (val);",
				    each(trx_sql), each(committed_sql))
				self.assertNotIn(REWIND_KEYS_WARNING, err.decode())
				result = {}
				for name, node in [('replica', replica), ('master', master)]:
					for table in tables:
						result[(name, table)] = node.execute(f"""
                            SELECT count(*),
                                   count(*) FILTER (WHERE val = 'orig'),
                                   sum(id)
                                FROM {table}
                        """)[0]
				self.assertEqual(
				    result, {key: (1000, orig_rows, 500500)
				             for key in result})
				for node in (replica, master):
					con = node.connect()
					con.execute("SET enable_seqscan = off")
					for table in tables:
						plan = con.execute(
						    f"EXPLAIN SELECT * FROM {table} WHERE val = 'orig'"
						)
						self.assertTrue(any('Index' in row[0] for row in plan))
					con.close()

	def check_update_drop_rewind(self, drop_sql):
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				self.rewind_diverged(
				    master, replica,
				    self.create_table_sql('o_test', 1000) +
				    "CREATE INDEX o_test_val_idx ON o_test (val);", [], [
				        "UPDATE o_test SET val = 'master' "
				        "WHERE mod(id, 10) = 1;", drop_sql
				    ])
				self.assertEqual(self.table_digest(master, 'o_test'),
				                 self.table_digest(replica, 'o_test'))
				self.assertEqual(
				    master.execute("SELECT count(*) FROM o_test "
				                   "WHERE val = 'orig'")[0][0], 1000)
				self.exercise_rewound(master, replica)

	def check_rewind_keys_promotion_crash(self, event, keys_expected=True):
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				replica.append_conf("orioledb.enable_stopevents = true\n"
				                    "orioledb.restart_after_crash = off")
				master.safe_psql("""
                    CREATE EXTENSION orioledb;
                    CREATE TABLE o_test (
                        id integer PRIMARY KEY,
                        val text
                    ) USING orioledb;
                    INSERT INTO o_test SELECT id, 'orig'
                        FROM generate_series(1, 100) id;
                    SELECT pg_create_physical_replication_slot('replica');
                """)
				replica.append_conf(primary_slot_name='replica')
				replica.start()
				self.catchup_orioledb(replica)

				con = master.connect()
				con.begin()
				con.execute("UPDATE o_test SET val = 'unfinished'")
				con.execute("SELECT orioledb_flush_local_wal()")
				master.safe_psql("CHECKPOINT")
				self.catchup_orioledb(replica)
				replica.safe_psql(
				    f"SELECT pg_stopevent_set('{event}', 'true')")
				subprocess.run([
				    get_bin_path('pg_ctl'), '-D', replica.data_dir, '-W',
				    'promote'
				],
				               check=True)
				replica.poll_query_until(
				    "SELECT coalesce(array_length(waiter_pids, 1), 0) > 0 "
				    "FROM pg_stopevents() "
				    f"WHERE stopevent = '{event}'",
				    expected=True)
				replica.stop(['-m', 'immediate'])
				replica.start()
				if replica.execute("SELECT pg_is_in_recovery()")[0][0]:
					replica.promote()
				con.commit()
				con.close()

				if keys_expected:
					self.assertTrue(self.divergence_keys(replica))
				else:
					# The next start is crash recovery: it does not capture
					# the keys again, so the promotion has none and the old
					# primary can not be rewound onto it.
					with self.assertRaisesRegex(
					    Exception, 'no complete OrioleDB rewind keys'):
						self.divergence_keys(replica)
					replica.safe_psql(
					    "SELECT pg_create_physical_replication_slot('origin')")
					_, _, err = self.pg_rewind_master(master,
					                                  replica.port,
					                                  'origin',
					                                  expect_error=True)
					self.assertIn('rewind keys', err.decode())
				self.assertEqual(
				    replica.execute("""
                    SELECT count(*), count(*) FILTER (WHERE val = 'orig')
                        FROM o_test
                """), [(100, 100)])

	@staticmethod
	def horizon_workload(node,
	                     count,
	                     tag,
	                     table='o_test',
	                     rollback_every=None):
		# One transaction per iteration, like a real client
		con = node.connect()
		for i in range(count):
			con.begin()
			con.execute(f"""
                UPDATE {table} SET val = '{tag}{i}'
                    WHERE mod(id, 50) = {i % 50};
                DELETE FROM {table} WHERE id = {1000 + i % 100};
                INSERT INTO {table} VALUES ({1000 + i % 100}, '{tag}', 'x');
            """)
			if rollback_every and i % rollback_every == 0:
				con.rollback()
			else:
				con.commit()
			if i % 40 == 39:
				con.execute("CHECKPOINT")
		con.close()

	@staticmethod
	def xid_meta(node):
		names = [
		    'nextxid', 'runxmin', 'globalxmin', 'lastxidwhenupdatedglobalxmin',
		    'writeinprogressxmin', 'writtenxmin', 'checkpointretainxmin',
		    'checkpointretainxmax', 'cleanedxmin'
		]
		return dict(
		    zip(
		        names,
		        node.execute(f"SELECT {', '.join(names)} "
		                     "FROM orioledb_get_xid_meta()")[0]))

	def check_horizons_order(self, node):
		# The xid horizons never pass the next oxid, and the global one
		# never passes the running one
		meta = self.xid_meta(node)
		for name, value in meta.items():
			self.assertLessEqual(value, meta['nextxid'], f"{name}: {meta}")
		self.assertLessEqual(meta['globalxmin'], meta['runxmin'], str(meta))
		self.assertLessEqual(meta['checkpointretainxmin'],
		                     meta['checkpointretainxmax'], str(meta))

	@staticmethod
	def big_undo_trx(node, rounds, tag):
		# About 1.5 MB of rows rewritten again and again in one transaction:
		# far more undo than a small undo buffer holds
		con = node.connect()
		con.begin()
		for i in range(rounds):
			con.execute(f"UPDATE o_test SET val = '{tag}{i}', "
			            f"pad = repeat('{tag[0]}{i % 10}', 250)")
		con.commit()
		con.close()

	@staticmethod
	def undo_written(node):
		return node.execute("""
            SELECT writtenlocation FROM orioledb_get_undo_meta()
             WHERE undo_type = 'row'
        """)[0][0]

	def check_undo_order(self, node):
		# The undo locations keep the order documented at UndoMeta
		rows = node.execute("""
            SELECT undo_type, cleanedlocation, minprocretainlocation,
                   minproctransactionretainlocation, minprocreservedlocation,
                   writtenlocation, writeinprogresslocation, lastusedlocation,
                   advancereservedlocation, checkpointretainstartlocation,
                   checkpointretainendlocation
              FROM orioledb_get_undo_meta()
        """)
		self.assertTrue(rows)
		for (undo_type, cleaned, retain, trx_retain, reserved, written,
		     write_in_progress, last_used, advance_reserved, chkp_start,
		     chkp_end) in rows:
			where = f"{undo_type}: {rows}"
			chain = [cleaned, retain, trx_retain, reserved]
			self.assertEqual(chain, sorted(chain), where)
			chain = [cleaned, written, write_in_progress, reserved]
			self.assertEqual(chain, sorted(chain), where)
			chain = [reserved, last_used, advance_reserved]
			self.assertEqual(chain, sorted(chain), where)
			self.assertLessEqual(chkp_start, chkp_end, where)

	def check_tbl(self, node):
		# It takes an exclusive lock: primaries only
		with node.connect() as con:
			self.assertTrue(
			    con.execute("""
                    SELECT orioledb_tbl_check('o_test'::regclass, true)
                """)[0][0])

	def check_diverged_rows(self,
	                        setup_sql,
	                        replica_sql,
	                        master_sql,
	                        conf=None,
	                        table='o_test'):
		"""
        Diverge the nodes, rewind the master onto the promoted replica and
        check that both have the same rows of the table.
        """
		with self.node as master:
			if conf:
				master.append_conf(**conf)
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:
				self.rewind_diverged(master, replica, setup_sql, replica_sql,
				                     master_sql)
				query = f"SELECT * FROM {table} ORDER BY 1, 2"
				self.assertEqual(master.execute(query), replica.execute(query))

	def assert_same_tables(self, master, replica, tables=('o_test', )):
		for table in tables:
			self.assertEqual(self.table_digest(master, table),
			                 self.table_digest(replica, table))

	def exercise_rewound(self,
	                     master,
	                     replica,
	                     tables=('o_test', ),
	                     row_level=True):
		"""
        The rewind leaves the undo metadata of the target as it is and only
        reseeds its xid horizons.  The rewound master follows the source:
        check it stays consistent through the source's new transactions (their
        oxids may be below what the target used), a restartpoint, a crash
        restart, a promotion with rollbacks and another crash restart.
        row_level is false for a stopped source, whose OrioleDB files are
        copied in full.
        """
		if row_level:
			with open(master.pg_log_file, 'r') as log_file:
				self.assertIn('orioledb rewind ended', log_file.read())
		self.assert_same_tables(master, replica, tables)
		self.check_tbl(replica)
		self.check_horizons_order(master)
		self.check_undo_order(master)

		self.horizon_workload(replica, 30, 'after', rollback_every=7)
		self.catchup_orioledb(master)
		master.safe_psql("CHECKPOINT")
		self.assert_same_tables(master, replica, tables)
		self.check_horizons_order(master)
		self.check_undo_order(master)
		# The next oxid stays where the target left it, with the oxids up to
		# it settled, but the horizons follow the source
		self.assertLessEqual(
		    self.xid_meta(master)['runxmin'],
		    self.xid_meta(replica)['nextxid'])

		master.stop(['-m', 'immediate'])
		master.start()
		self.horizon_workload(replica, 15, 'crash')
		self.catchup_orioledb(master)
		self.assert_same_tables(master, replica, tables)
		self.check_horizons_order(master)
		self.check_undo_order(master)

		# The rewound node becomes the primary: its undo log and oxids must
		# be usable, rollbacks included
		master.promote()
		self.horizon_workload(master, 45, 'promoted', rollback_every=5)
		self.check_tbl(master)
		self.check_horizons_order(master)
		self.check_undo_order(master)
		digest = self.table_digest(master, 'o_test')
		master.stop(['-m', 'immediate'])
		master.start()
		self.assertEqual(self.table_digest(master, 'o_test'), digest)
		self.check_tbl(master)
		self.check_horizons_order(master)
		self.check_undo_order(master)
		self.check_undo_order(replica)

	def check_horizons(self, master_work, replica_work):
		# master_work and replica_work are what each node does after the
		# divergence point: a number of transactions on an OrioleDB table and
		# on a heap table
		with self.node as master:
			self.enable_archive(master)
			master.start()
			with self.getReplica() as replica:

				def work(spec):

					def run(node):
						orioledb_count, heap_count, tag, *rest = spec
						# Transactions on a temporary table take oxids and log
						# nothing: the first oxid in the node's WAL is above
						# the ones it used
						if rest:
							before = self.xid_meta(node)['nextxid']
							con = node.connect()
							con.execute(
							    "CREATE TEMP TABLE t_silent "
							    "(id integer PRIMARY KEY) USING orioledb")
							for i in range(rest[0]):
								con.begin()
								con.execute(
								    f"INSERT INTO t_silent VALUES ({i})")
								con.commit()
							con.close()
							self.assertGreaterEqual(
							    self.xid_meta(node)['nextxid'] - before,
							    rest[0])
						# Some transactions roll back: a rolled back one must
						# not turn into a committed one below the xid floor
						if orioledb_count:
							self.horizon_workload(node,
							                      orioledb_count,
							                      tag,
							                      rollback_every=4)
						if heap_count:
							self.horizon_workload(node,
							                      heap_count,
							                      tag,
							                      table='h_test',
							                      rollback_every=4)
						node.safe_psql("CHECKPOINT")

					return run

				self.rewind_diverged(
				    master, replica,
				    self.create_table_sql('o_test', 1000) +
				    self.create_table_sql('h_test', 1000, 'heap') +
				    "CREATE INDEX o_test_val_idx ON o_test (val);",
				    work(replica_work), work(master_work))
				self.exercise_rewound(master, replica, ('o_test', 'h_test'))

	def check_follows(self, master, replica, tables, more_sql):
		"""
        The rewound master has the source's rows in tables, scans agree with
        and without indexes, and it keeps up with more_sql on the source.
        """
		self.assert_same_tables(master, replica, tables)
		self.run_sql(replica, more_sql)
		self.catchup_orioledb(master)
		self.assert_same_tables(master, replica, tables)
		for node in (master, replica):
			con = node.connect()
			con.execute("SET enable_seqscan = off")
			con.execute("SET enable_bitmapscan = off")
			for table in tables:
				self.assertEqual(
				    con.execute(
				        f"SELECT count(*), coalesce(sum(hashtext(t::text)), 0) "
				        f"FROM {table} t WHERE id > 0"),
				    replica.execute(
				        f"SELECT count(*), coalesce(sum(hashtext(t::text)), 0) "
				        f"FROM {table} t"))
			con.close()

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

	class _PgRewindTest:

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

	class _SecondaryIndexRevivalTest(_PgRewindTest):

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

	class _PrimaryIndexRevivalTest(_PgRewindTest):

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

	class _TableRevivalTest(_PgRewindTest):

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

	class _RewindSysTreesInProgressTest(_PgRewindTest):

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

		def rollback_source_ddl(self):
			self.con1.rollback()
			self.con1.close()

		def after_rewind(self):
			self.test_case.catchup_orioledb(self.master)
			self.test_case.assertEqual(
			    self.master.execute("SELECT COUNT(*) FROM test2")[0][0], 5)
			# The rollback takes back what after_promote() added on the
			# replica
			return {
			    'replica': {
			        'tables': {
			            '-': ['test2', 'test2', 'test2', 'test2']
			        },
			        'indices': {
			            '+': ['test2_pkey'],
			            '-': [
			                'ctid_primary', 'ctid_primary', 'ctid_primary',
			                'test2_renamed', 'test2_renamed', 'toast', 'toast',
			                'toast', 'toast'
			            ]
			        }
			    }
			}

	class _ReplicaTableDropTest(_PgRewindTest):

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

	class _NewTablesOnTargetAfterPromoteTest(_PgRewindTest):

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

	class _ToastAfterSysTreeRevivalTest(_PgRewindTest):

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

	def check_scans_agree(self, node, queries):
		# The same answers with and without the secondary indexes: the rows
		# the rewound rows and the index entries agree.
		con = node.connect()
		try:
			for query in queries:
				con.execute("SET enable_seqscan = on;"
				            "SET enable_indexscan = off;"
				            "SET enable_bitmapscan = off")
				seq = con.execute(query)
				con.execute("SET enable_seqscan = off;"
				            "SET enable_indexscan = on;"
				            "SET enable_bitmapscan = on")
				self.assertEqual(seq, con.execute(query), query)
		finally:
			con.close()

	@staticmethod
	def switchpoint_of(node):
		# The LSN the node's timeline was branched at, from its history file.
		# None for a node that was never promoted.
		tli = node.execute(
		    "SELECT timeline_id FROM pg_control_checkpoint()")[0][0]
		if tli == 1:
			return None
		history = node.execute(
		    f"SELECT pg_read_file('pg_wal/{tli:08X}.history')")[0][0]
		return history.strip().splitlines()[-1].split('\t')[1]
