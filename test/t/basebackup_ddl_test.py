#!/usr/bin/env python3
# coding: utf-8

import inspect
import os
import shutil

import testgres
from testgres.operations.local_ops import LocalOperations

from .base_test import BaseTest, TestPortManager

ROWS = 2000

# name -> (setup, DDL run while the backup is in progress)
CASES = {
    'create_index':
    ("", "CREATE INDEX o_create_index_v ON o_create_index (v)"),
    'add_pkey': (None, "ALTER TABLE o_add_pkey ADD PRIMARY KEY (id)"),
    'drop_pkey': ("CREATE INDEX o_drop_pkey_v ON o_drop_pkey (v)",
                  "ALTER TABLE o_drop_pkey DROP CONSTRAINT o_drop_pkey_pkey"),
    'reindex_index': ("CREATE INDEX o_reindex_index_v ON o_reindex_index (v)",
                      "REINDEX INDEX o_reindex_index_v"),
    'reindex_table': ("CREATE INDEX o_reindex_table_v ON o_reindex_table (v)",
                      "REINDEX TABLE o_reindex_table"),
    'alter_type': ("CREATE INDEX o_alter_type_v ON o_alter_type (v)",
                   "ALTER TABLE o_alter_type ALTER v TYPE bigint"),
    'truncate': ("CREATE INDEX o_truncate_v ON o_truncate (v)", f"""
                 TRUNCATE o_truncate;
                 INSERT INTO o_truncate
                     SELECT g, g FROM generate_series(1, {ROWS}) g"""),
}


class BasebackupDdlTest(BaseTest):
	"""
	DDL that builds trees while a base backup is in progress.  The backup
	may copy the files of a new tree, miss them or copy a part of them; the
	standby has to end up with the tree in each case.
	"""

	def create_standby(self):
		test_path = os.path.dirname(
		    os.path.dirname(inspect.getfile(self.__class__)))
		base_dir = os.path.join(test_path, 'tmp_check_t',
		                        self.myName + '_tgsb')
		if os.path.exists(base_dir):
			shutil.rmtree(base_dir)
		standby = testgres.get_new_node(
		    'standby',
		    base_dir=base_dir,
		    os_ops=LocalOperations(),
		    port_manager=TestPortManager(self.getBasePort() + 1))
		os.makedirs(standby.data_dir, exist_ok=True)
		self.replica = standby
		return standby

	def scan_results(self, node):
		res = {}
		for name in CASES:
			for qual in ("true", "id > 0", "v > 0"):
				con = node.connect()
				if qual == "true":
					con.execute("SET enable_indexscan = off")
					con.execute("SET enable_indexonlyscan = off")
				else:
					con.execute("SET enable_seqscan = off")
				con.execute("SET enable_bitmapscan = off")
				res[(name, qual)] = con.execute(f"""
                    SELECT count(*), sum(id), sum(v) FROM
                    (SELECT id, v FROM o_{name} WHERE {qual} OFFSET 0) s
                """)[0]
				con.close()
		return res

	def differences(self, node, expected):
		res = self.scan_results(node)
		return [(key, res[key], expected[key]) for key in expected
		        if res[key] != expected[key]]

	@staticmethod
	def wait_applied(standby, lsn):
		standby.poll_query_until(
		    f"SELECT pg_last_wal_replay_lsn() >= '{lsn}'::pg_lsn",
		    max_attempts=60)
		# the recovery workers apply the changes after the replay position
		standby.poll_query_until("SELECT orioledb_recovery_synchronized()",
		                         max_attempts=60)

	def run_backup(self, mode):
		master = self.node
		master.append_conf('postgresql.conf', "wal_keep_size = 1GB\n")
		master.start()
		master.safe_psql("CREATE EXTENSION orioledb;")
		for name, (setup, _) in CASES.items():
			pkey = "" if setup is None else " PRIMARY KEY"
			master.safe_psql(f"""
                CREATE TABLE o_{name} (id int{pkey}, v int) USING orioledb;
                INSERT INTO o_{name}
                    SELECT g, g FROM generate_series(1, {ROWS}) g;
                {setup or ''};
            """)
		datoid = master.execute("""
            SELECT oid FROM pg_database WHERE datname = current_database()
        """)[0][0]
		db_dir = os.path.join('orioledb_data', str(datoid))

		standby = self.create_standby()

		def copy():
			shutil.copytree(master.data_dir,
			                standby.data_dir,
			                dirs_exist_ok=True,
			                ignore=shutil.ignore_patterns(
			                    'postmaster.pid', 'postmaster.opts', 'pg_wal'))

		def copy_db_dir():
			shutil.copytree(os.path.join(master.data_dir, db_dir),
			                os.path.join(standby.data_dir, db_dir),
			                dirs_exist_ok=True)

		def ddl(checkpoint=True):
			for _, sql in CASES.values():
				master.safe_psql(sql)
			if checkpoint:
				master.safe_psql("""
                    CHECKPOINT;
                    SELECT orioledb_check_pending_truncates();
                """)

		def db_files():
			return set(os.listdir(os.path.join(master.data_dir, db_dir)))

		# The backup is tied to the session that started it.
		con = master.connect(autocommit=True)
		con.execute("SELECT pg_backup_start('basebackup_ddl', true)")
		if mode == 'after_copy':
			copy()
			ddl()
		elif mode == 'before_copy':
			ddl()
			copy()
		elif mode in ('files_after', 'files_after_checkpoint', 'torn'):
			old_files = db_files()
			copy()
			ddl(mode == 'files_after_checkpoint')
			copy_db_dir()
			if mode == 'torn':
				for name in db_files() - old_files:
					path = os.path.join(standby.data_dir, db_dir, name)
					if '-' not in name and os.path.getsize(path) > 8192:
						os.truncate(path,
						            os.path.getsize(path) // 2 // 8192 * 8192)
		label = con.execute(
		    "SELECT labelfile FROM pg_backup_stop(wait_for_archive => false)"
		)[0][0]
		con.close()

		shutil.copytree(master.data_dir + '/pg_wal',
		                standby.data_dir + '/pg_wal',
		                ignore=shutil.ignore_patterns('archive_status'))
		with open(os.path.join(standby.data_dir, 'backup_label'), 'w') as f:
			f.write(label)
		open(os.path.join(standby.data_dir, 'standby.signal'), 'w').close()
		standby.append_conf(
		    'postgresql.conf', f"""
            port = {standby.port}
            primary_conninfo = 'host={master.host} port={master.port}'
        """)
		standby.start()

		master.safe_psql("\n".join(
		    f"UPDATE o_{name} SET v = v + 1 WHERE id % 10 = 0;"
		    for name in CASES))
		lsn = master.execute("SELECT pg_current_wal_lsn()")[0][0]

		expected = self.scan_results(master)
		self.assertEqual(expected[('create_index', 'v > 0')][0], ROWS)
		self.wait_applied(standby, lsn)
		self.assertEqual(self.differences(standby, expected), [])

		standby.restart()
		self.wait_applied(standby, lsn)
		self.assertEqual(self.differences(standby, expected), [])
		standby.stop()
		master.stop()

	def test_ddl_after_file_copy(self):
		# the backup has no files of the new trees
		self.run_backup('after_copy')

	def test_ddl_before_file_copy(self):
		self.run_backup('before_copy')

	def test_tree_files_after_control(self):
		# the backup has the new trees, but starts before their build
		self.run_backup('files_after')

	def test_tree_files_after_control_checkpoint(self):
		self.run_backup('files_after_checkpoint')

	def test_torn_tree_files(self):
		# the data files of the new trees are copied half-written
		self.run_backup('torn')
