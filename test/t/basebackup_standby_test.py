#!/usr/bin/env python3
# coding: utf-8
# Prototype test: a slow pg_basebackup taken from a standby while the primary writes
# and the standby makes restartpoints.

import os
import shutil
import subprocess

import testgres
from testgres.operations.local_ops import LocalOperations
import threading
import time

from .base_test import BaseTest, TestPortManager

N = 6
ROWS = 20000


class BasebackupStandbyTest(BaseTest):

	def worker(self, master, standby, start, stop):
		rounds = 0
		while not stop.is_set():
			rounds += 1
			for i in range(N):
				master.safe_psql(f"""
                    UPDATE t{i} SET v = v + 1, pad = repeat(md5(v::text), 4)
                        WHERE id % 7 = {rounds % 7};
                    DELETE FROM t{i} WHERE id % 97 = {rounds % 97};
                    INSERT INTO t{i}
                        SELECT {ROWS} + {rounds} * 1000 + g, g,
                               repeat(md5(g::text), 3)
                            FROM generate_series(1, 300) g;
                """)
			master.safe_psql("CHECKPOINT")
			lsn = master.execute("SELECT pg_current_wal_lsn()")[0][0]
			standby.poll_query_until(
			    f"SELECT pg_last_wal_replay_lsn() >= '{lsn}'::pg_lsn")
			standby.safe_psql("CHECKPOINT")
			self.rounds.append(round(time.time() - start, 1))
			time.sleep(float(os.environ.get('BB4_PAUSE', '4')))

	def sync(self, master, node):
		lsn = master.execute("SELECT pg_current_wal_lsn()")[0][0]
		node.poll_query_until(
		    f"SELECT pg_last_wal_replay_lsn() >= '{lsn}'::pg_lsn")
		node.poll_query_until("SELECT orioledb_recovery_synchronized()",
		                      expected=True)

	def scans(self, node, i):
		row = []
		for seq in ('on', 'off'):
			con = node.connect()
			idx = 'off' if seq == 'on' else 'on'
			con.execute(f"SET enable_seqscan = {seq}")
			con.execute(f"SET enable_indexscan = {idx}")
			con.execute(f"SET enable_indexonlyscan = {idx}")
			con.execute("SET enable_bitmapscan = off")
			row.append(
			    con.execute(f"""
                SELECT count(*), sum(v), sum(id), sum(hashtext(pad))
                    FROM (SELECT * FROM t{i} WHERE v > 0 OFFSET 0) s""")[0])
			con.close()
		return row

	def compare(self, master, replica, label):
		bad = []
		for i in range(N):
			res = [self.scans(master, i), self.scans(replica, i)]
			if res[0] != res[1] or res[0][0] != res[0][1]:
				print(label, i, res)
				bad.append(i)
		return bad

	def test_backup_from_standby(self):
		with self.node as master:
			master.append_conf('postgresql.conf',
			                   "orioledb.main_buffers = 64MB\n")
			master.start()
			master.safe_psql("""
                CREATE EXTENSION orioledb;
                CREATE TABLE filler (i int PRIMARY KEY, pad text)
                    USING orioledb;
                INSERT INTO filler
                    SELECT i, repeat(md5(i::text), 8)
                        FROM generate_series(1, 200000) i;
            """)
			for i in range(N):
				opts = " WITH (compress = 5)" if i % 3 == 2 else ""
				master.safe_psql(f"""
                    CREATE TABLE t{i} (id int PRIMARY KEY, v int, pad text)
                        USING orioledb{opts};
                    CREATE INDEX t{i}_v ON t{i} (v);
                    INSERT INTO t{i}
                        SELECT g, g, repeat(md5(g::text), 3)
                            FROM generate_series(1, {ROWS}) g;
                """)
			master.safe_psql("CHECKPOINT")
			with self.getReplica() as standby:
				standby.start()
				self.sync(master, standby)
				standby.safe_psql("CHECKPOINT")

				self.rounds = []
				stop = threading.Event()
				start = time.time()
				thread = threading.Thread(target=self.worker,
				                          args=(master, standby, start, stop))
				thread.start()
				time.sleep(6)
				base_dir = os.path.join(os.path.dirname(master.base_dir),
				                        self.myName + '_tgs2')
				if os.path.exists(base_dir):
					shutil.rmtree(base_dir)
				t0 = time.time()
				second = testgres.get_new_node(
				    'second',
				    base_dir=base_dir,
				    os_ops=LocalOperations(),
				    port_manager=TestPortManager(self.getBasePort() + 2))
				os.makedirs(second.base_dir, exist_ok=True)
				subprocess.run([
				    'pg_basebackup', '-D', second.data_dir, '-h', standby.host,
				    '-p',
				    str(standby.port), '-X', 'stream', '-c', 'fast',
				    '--max-rate=' + os.environ.get('BB4_RATE', '4M')
				],
				               check=True)
				os.makedirs(second.logs_dir, exist_ok=True)
				open(os.path.join(second.data_dir, 'standby.signal'),
				     'w').close()
				print("backup from", round(t0 - start, 1), "to",
				      round(time.time() - start, 1), "restartpoints at",
				      self.rounds)
				stop.set()
				thread.join()
				second.append_conf(
				    'postgresql.conf', f"""
                    port = {second.port}
                    primary_conninfo = 'host={standby.host} port={standby.port}'
                """)
				with second:
					second.start()
					self.sync(master, standby)
					self.sync(master, second)
					self.assertEqual(self.compare(master, standby, "standby"),
					                 [])
					self.assertEqual(self.compare(master, second, "second"),
					                 [])
					for rounds in range(1, 4):
						for i in range(N):
							master.safe_psql(f"""
                                UPDATE t{i} SET v = v + 1
                                    WHERE id % 5 = {rounds % 5};
                            """)
						master.safe_psql("CHECKPOINT")
						self.sync(master, standby)
						standby.safe_psql("CHECKPOINT")
					self.sync(master, second)
					self.assertEqual(
					    self.compare(master, second, "second, more work"), [])
					second.restart()
					self.sync(master, second)
					self.assertEqual(
					    self.compare(master, second, "second restarted"), [])
					standby.restart()
					self.sync(master, standby)
					self.sync(master, second)
					self.assertEqual(
					    self.compare(master, standby, "standby restarted"), [])
					self.assertEqual(
					    self.compare(master, second,
					                 "second, standby restarted"), [])
