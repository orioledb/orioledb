#!/usr/bin/env python3
# coding: utf-8

import inspect
import os
import re
import shutil

import testgres
from testgres.operations.local_ops import LocalOperations

from .base_test import BaseTest, TestPortManager

TABLES = 4
ROWS = 5000
PARTS = 5


class BasebackupCheckpointTest(BaseTest):
	"""
	Checkpoints that complete while a base backup is copying the files.  The
	backup gets the files of different checkpoints, and has to start from
	the one that was complete when it started.
	"""

	def new_node(self, name, port_shift):
		test_path = os.path.dirname(
		    os.path.dirname(inspect.getfile(self.__class__)))
		base_dir = os.path.join(test_path, 'tmp_check_t',
		                        f"{self.myName}_{name}")
		if os.path.exists(base_dir):
			shutil.rmtree(base_dir)
		node = testgres.get_new_node(
		    name,
		    base_dir=base_dir,
		    os_ops=LocalOperations(),
		    port_manager=TestPortManager(self.getBasePort() + port_shift))
		os.makedirs(node.data_dir, exist_ok=True)
		os.makedirs(node.logs_dir, exist_ok=True)
		return node

	def scans(self, node):
		res = []
		for i in range(TABLES):
			for seq in ('on', 'off'):
				con = node.connect()
				idx = 'off' if seq == 'on' else 'on'
				con.execute(f"SET enable_seqscan = {seq}")
				con.execute(f"SET enable_indexscan = {idx}")
				con.execute(f"SET enable_indexonlyscan = {idx}")
				con.execute("SET enable_bitmapscan = off")
				res.append(
				    con.execute(f"""
                    SELECT count(*), sum(v), sum(id), sum(hashtext(pad))
                        FROM (SELECT * FROM o_t{i} WHERE v > 0 OFFSET 0) s
                    """)[0])
				con.close()
		return res

	@staticmethod
	def wait_applied(node, lsn):
		node.poll_query_until(
		    f"SELECT pg_last_wal_replay_lsn() >= '{lsn}'::pg_lsn",
		    max_attempts=300)
		# the recovery workers apply the changes after the replay position
		node.poll_query_until("SELECT orioledb_recovery_synchronized()",
		                      max_attempts=300)

	def init_master(self):
		master = self.node
		master.append_conf('postgresql.conf', "wal_keep_size = 1GB\n")
		master.start()
		master.safe_psql("CREATE EXTENSION orioledb;")
		for i in range(TABLES):
			opts = " WITH (compress = 5)" if i == 2 else ""
			master.safe_psql(f"""
                CREATE TABLE o_t{i} (id int PRIMARY KEY, v int, pad text)
                    USING orioledb{opts};
                CREATE INDEX o_t{i}_v ON o_t{i} (v);
                INSERT INTO o_t{i}
                    SELECT g, g, repeat(md5(g::text), 3)
                        FROM generate_series(1, {ROWS}) g;
            """)
		master.safe_psql("CHECKPOINT")
		return master

	def write(self, master, step):
		# Rewrites most of the pages, so that a checkpoint frees their blocks
		# and the next one takes them again.
		for i in range(TABLES):
			master.safe_psql(f"""
                UPDATE o_t{i} SET v = v + 1, pad = repeat(md5(v::text), 3)
                    WHERE id % 3 = {step % 3} AND id > 1000;
                DELETE FROM o_t{i} WHERE id % 97 = {step} AND id > 1000;
                INSERT INTO o_t{i}
                    SELECT {ROWS} + {step} * 1000 + g, g,
                           repeat(md5(g::text), 3)
                        FROM generate_series(1, 300) g;
            """)

	@staticmethod
	def orioledb_files(node):
		res = []
		for top in ('orioledb_data', 'orioledb_undo'):
			for root, _, files in os.walk(os.path.join(node.data_dir, top)):
				for name in files:
					res.append(
					    os.path.relpath(os.path.join(root, name),
					                    node.data_dir))
		return sorted(res)

	def copy_files(self, source, target, checkpoint, backward):
		"""
		Copies the data directory the way a base backup does: the files go
		one by one in the directory order, while checkpoints complete.
		"""
		shutil.copytree(source.data_dir,
		                target.data_dir,
		                dirs_exist_ok=True,
		                ignore=shutil.ignore_patterns('postmaster.pid',
		                                              'postmaster.opts',
		                                              'pg_wal',
		                                              'orioledb_data',
		                                              'orioledb_undo'))
		copied = set()
		for part in range(PARTS):
			files = self.orioledb_files(source)
			if backward:
				files.reverse()
			last = len(files) * (part + 1) // PARTS
			for name in files[:last]:
				if name in copied:
					continue
				copied.add(name)
				dst = os.path.join(target.data_dir, name)
				os.makedirs(os.path.dirname(dst), exist_ok=True)
				try:
					shutil.copyfile(os.path.join(source.data_dir, name), dst)
				except FileNotFoundError:
					pass
			if part < PARTS - 1:
				checkpoint(part)

	def map_files(self, node):
		res = {}
		for name in self.orioledb_files(node):
			match = re.fullmatch(r'orioledb_data/\d+/\d+-(\d+)\.map', name)
			if match:
				res[name] = int(match.group(1))
		return res

	def take_backup(self, source, target, checkpoint, backward):
		self.maps_before = self.map_files(source)
		# The backup is tied to the session that started it.
		con = source.connect(autocommit=True)
		con.execute("SELECT pg_backup_start('basebackup_checkpoint', true)")
		self.copy_files(source, target, checkpoint, backward)
		label = con.execute(
		    "SELECT labelfile FROM pg_backup_stop(wait_for_archive => false)"
		)[0][0]
		con.close()
		shutil.copytree(source.data_dir + '/pg_wal',
		                target.data_dir + '/pg_wal',
		                ignore=shutil.ignore_patterns('archive_status'))
		with open(os.path.join(target.data_dir, 'backup_label'), 'w') as f:
			f.write(label)
		open(os.path.join(target.data_dir, 'standby.signal'), 'w').close()

	def check_released(self, node):
		"""
		What was kept for the backup is gone once it is over.
		"""
		data_dir = os.path.join(node.data_dir, 'orioledb_data')
		names = os.listdir(data_dir)
		copies = sorted(
		    int(name.split('.')[1]) for name in names
		    if re.fullmatch(r'control\.\d+', name))
		xids = sorted(
		    int(name.split('.')[0]) for name in names
		    if re.fullmatch(r'\d+\.xid', name))
		self.assertEqual(len(copies), 1)
		self.assertEqual(xids, copies)
		# a tree keeps the map it takes free blocks from, however old
		old = [
		    name for name, num in self.map_files(node).items()
		    if num < copies[0] - 1 and name not in self.maps_before
		]
		self.assertEqual(old, [])

	def check_backup(self, master, target, lsn):
		target.append_conf(
		    'postgresql.conf', f"""
            port = {target.port}
            primary_conninfo = 'host={master.host} port={master.port}'
        """)
		target.start()
		expected = self.scans(master)
		self.assertEqual(expected[0][0], expected[1][0])
		self.wait_applied(target, lsn)
		self.assertEqual(self.scans(target), expected)
		target.restart()
		self.wait_applied(target, lsn)
		self.assertEqual(self.scans(target), expected)

	def run_backup_from_primary(self, backward):
		master = self.init_master()

		# transactions in progress when the backup starts
		con_commit = master.connect()
		con_commit.begin()
		con_commit.execute("UPDATE o_t0 SET v = v + 1000000 WHERE id <= 50")
		con_abort = master.connect()
		con_abort.begin()
		con_abort.execute("UPDATE o_t1 SET v = v + 1000000 WHERE id <= 50")
		con_abort.execute("DELETE FROM o_t3 WHERE id BETWEEN 100 AND 200")

		def checkpoint(step):
			self.write(master, step)
			master.safe_psql("CHECKPOINT")

		standby = self.replica = self.new_node('standby', 1)
		self.take_backup(master, standby, checkpoint, backward)

		con_commit.commit()
		con_commit.close()
		con_abort.rollback()
		con_abort.close()
		self.write(master, PARTS)
		lsn = master.execute("SELECT pg_current_wal_lsn()")[0][0]
		self.check_backup(master, standby, lsn)

		# the primary takes back what the backup has held
		for step in range(2):
			self.write(master, PARTS + 1 + step)
			master.safe_psql("CHECKPOINT")
		self.check_released(master)
		lsn = master.execute("SELECT pg_current_wal_lsn()")[0][0]
		self.wait_applied(standby, lsn)
		self.assertEqual(self.scans(standby), self.scans(master))
		for i in range(TABLES):
			self.assertTrue(
			    master.execute(
			        f"SELECT orioledb_tbl_check('o_t{i}'::regclass)")[0][0])
		standby.stop()
		master.stop()

	def test_data_files_before_control(self):
		self.run_backup_from_primary(False)

	def test_control_before_data_files(self):
		self.run_backup_from_primary(True)

	def test_backup_from_standby(self):
		master = self.init_master()
		with self.getReplica() as standby:
			standby.append_conf('postgresql.conf', "wal_keep_size = 1GB\n")
			standby.start()

			def checkpoint(step):
				self.write(master, step)
				# a restartpoint needs a checkpoint record to start from
				master.safe_psql("CHECKPOINT")
				lsn = master.execute("SELECT pg_current_wal_lsn()")[0][0]
				self.wait_applied(standby, lsn)
				standby.safe_psql("CHECKPOINT")

			checkpoint(PARTS)
			second = self.new_node('second', 2)
			try:
				self.take_backup(standby, second, checkpoint, False)
				self.write(master, PARTS + 1)
				lsn = master.execute("SELECT pg_current_wal_lsn()")[0][0]
				self.check_backup(master, second, lsn)

				for step in range(2):
					checkpoint(PARTS + 2 + step)
				self.check_released(standby)
				lsn = master.execute("SELECT pg_current_wal_lsn()")[0][0]
				self.wait_applied(second, lsn)
				self.assertEqual(self.scans(second), self.scans(master))
			finally:
				second.cleanup()
			standby.stop()
		master.stop()
