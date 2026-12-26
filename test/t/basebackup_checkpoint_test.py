#!/usr/bin/env python3
# coding: utf-8
# Prototype test: writes + frequent checkpoints on the primary during a slow
# pg_basebackup, with transactions open across the backup start.

import os
import threading
import time

from .base_test import BaseTest

N = 6
ROWS = 20000


class BasebackupCheckpointTest(BaseTest):

	def table_opts(self, i):
		return " WITH (compress = 5)" if i % 3 == 2 else ""

	def worker(self, node, start, stop):
		rounds = 0
		while not stop.is_set():
			rounds += 1
			for i in range(N):
				node.safe_psql(f"""
                    UPDATE t{i} SET v = v + 1, pad = repeat(md5(v::text), 4)
                        WHERE id % 7 = {rounds % 7} AND id > 1000;
                    DELETE FROM t{i} WHERE id % 97 = {rounds % 97} AND id > 1000;
                    INSERT INTO t{i}
                        SELECT {ROWS} + {rounds} * 1000 + g, g,
                               repeat(md5(g::text), 3)
                            FROM generate_series(1, 300) g;
                """)
			node.safe_psql("CHECKPOINT")
			self.rounds.append(round(time.time() - start, 1))
			time.sleep(float(os.environ.get('BB4_PAUSE', '4')))

	def sync(self, replica):
		replica.catchup()
		replica.poll_query_until("SELECT orioledb_recovery_synchronized()",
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
			ok = master.execute(
			    f"SELECT orioledb_tbl_check('t{i}'::regclass)")[0][0]
			if not ok:
				print(label, i, "tbl_check failed on the primary")
				bad.append(i)
		return bad

	def test_checkpoints_during_basebackup(self):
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
				master.safe_psql(f"""
                    CREATE TABLE t{i} (id int PRIMARY KEY, v int, pad text)
                        USING orioledb{self.table_opts(i)};
                    CREATE INDEX t{i}_v ON t{i} (v);
                    INSERT INTO t{i}
                        SELECT g, g, repeat(md5(g::text), 3)
                            FROM generate_series(1, {ROWS}) g;
                """)
			master.safe_psql("CHECKPOINT")

			# transactions in progress at the backup start checkpoint
			con_commit = master.connect()
			con_commit.begin()
			con_commit.execute("UPDATE t0 SET v = v + 1000000 WHERE id <= 50")
			con_abort = master.connect()
			con_abort.begin()
			con_abort.execute("UPDATE t1 SET v = v + 1000000 WHERE id <= 50")
			con_abort.execute("DELETE FROM t3 WHERE id BETWEEN 100 AND 200")

			self.rounds = []
			stop = threading.Event()
			start = time.time()
			thread = threading.Thread(target=self.worker,
			                          args=(master, start, stop))
			thread.start()
			replica = self.getReplica(options=[
			    '--max-rate=' + os.environ.get('BB4_RATE', '4M'), '-c', 'fast'
			])
			print("backup took", round(time.time() - start, 1),
			      "checkpoints at", self.rounds)
			stop.set()
			thread.join()
			con_commit.commit()
			con_commit.close()
			con_abort.rollback()
			con_abort.close()
			sizes = master.execute("""
                SELECT sum((pg_stat_file(f)).size) FROM
                    (SELECT 'orioledb_data/' || d || '/' || f AS f
                         FROM pg_ls_dir('orioledb_data') d,
                              LATERAL pg_ls_dir('orioledb_data/' || d) f
                         WHERE d ~ '^[0-9]+$' AND
                               (pg_stat_file('orioledb_data/' || d)).isdir) s
            """)[0][0]
			print("primary orioledb_data size after backup", sizes)
			with replica:
				replica.start()
				self.sync(replica)
				bad = self.compare(master, replica, "after backup")
				self.assertEqual(bad, [])

				# the primary goes on: what the backup held back is reused
				for rounds in range(1, 6):
					for i in range(N):
						master.safe_psql(f"""
                            UPDATE t{i} SET v = v + 1
                                WHERE id % 5 = {rounds % 5};
                        """)
					master.safe_psql("CHECKPOINT")
				self.sync(replica)
				bad = self.compare(master, replica, "after more work")
				self.assertEqual(bad, [])
				sizes2 = master.execute("""
                    SELECT sum((pg_stat_file(f)).size) FROM
                        (SELECT 'orioledb_data/' || d || '/' || f AS f
                             FROM pg_ls_dir('orioledb_data') d,
                                  LATERAL pg_ls_dir('orioledb_data/' || d) f
                             WHERE d ~ '^[0-9]+$' AND
                                   (pg_stat_file('orioledb_data/' || d)).isdir) s
                """)[0][0]
				print("primary orioledb_data size after more work", sizes2)
				print(
				    "leftover control copies",
				    master.execute("""SELECT array_agg(f ORDER BY f)
                        FROM pg_ls_dir('orioledb_data') f
                        WHERE f ~ 'control|xid$'""")[0][0])

				replica.restart()
				self.sync(replica)
				bad = self.compare(master, replica, "after replica restart")
				self.assertEqual(bad, [])
				master.restart()
				bad = self.compare(master, replica, "after primary restart")
				self.assertEqual(bad, [])
