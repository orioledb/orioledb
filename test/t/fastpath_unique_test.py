#!/usr/bin/env python3
# coding: utf-8

from .base_test import BaseTest


class FastpathUniqueTest(BaseTest):

	def test_replay_next_to_downlink_key(self):
		"""
		WAL replay inserts into a unique index by the index tuple.  An
		entry that shares the unique columns with a downlink key and has
		a smaller primary key has to land before that downlink: the scans
		look for it there once they read the pages anew.
		"""
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE TABLE o_test (
				id int4 NOT NULL PRIMARY KEY,
				uniq int4 NOT NULL
			) USING orioledb;
			INSERT INTO o_test
				SELECT g, g FROM generate_series(100001, 120000) g;
			CREATE UNIQUE INDEX o_test_uniq_idx ON o_test (uniq);
			CHECKPOINT;
		""")
		# The run of keys holds the first keys of several leaves, which
		# are the keys of their downlinks.
		node.safe_psql("""
			BEGIN;
			DELETE FROM o_test WHERE uniq BETWEEN 105001 AND 105600;
			INSERT INTO o_test
				SELECT g - 100000, g FROM generate_series(105001, 105600) g;
			COMMIT;
		""")
		node.stop(['-m', 'immediate'])
		node.start()
		self.assertEqual(self.unique_lookups(node), 600)
		# Read the replayed pages from the disk.
		node.restart()
		self.assertEqual(self.unique_lookups(node), 600)
		self.assertEqual(
		    node.execute("SELECT orioledb_tbl_check('o_test'::regclass)"),
		    [(True, )])
		node.stop()

	def unique_lookups(self, node):
		found = 0
		with node.connect() as con:
			con.execute("SET enable_seqscan = off")
			con.execute("SET enable_bitmapscan = off")
			for key in range(105001, 105601):
				rows = con.execute(f"SELECT id FROM o_test WHERE uniq = {key}")
				if rows == [(key - 100000, )]:
					found += 1
		return found
