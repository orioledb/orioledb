#!/usr/bin/env python3
# coding: utf-8

import re
import time
import unittest

from .base_test import BaseTest, ThreadQueryExecutor

# An update of a bridged index column gives the row a new bridge ctid and
# deletes the old ctid's bridge entry, but the bridged index -- GIN never
# removes entries on update -- keeps the old values under the old ctid.  The
# bridge has to be read with the query's snapshot: a snapshot that ignores the
# deletion follows the stale entries to the row's current version, which no
# longer matches them, and a GIN match that needs no recheck returned it
# (issue #1266).  One that sees committed data only loses rows a concurrent
# update deleted (PR #1002).
STALE_SETUP = """
	CREATE EXTENSION IF NOT EXISTS orioledb;
	CREATE TABLE o_test (
		id bigint PRIMARY KEY,
		terms tsvector,
		tags text[] COLLATE "C"
	) USING orioledb;
	CREATE INDEX o_test_terms ON o_test USING gin (terms);
	CREATE INDEX o_test_tags ON o_test USING gin (tags);
	INSERT INTO o_test VALUES
		(1, to_tsvector('simple', 'invoice'), ARRAY['old']);
"""

STALE_UPDATE = """
	UPDATE o_test SET terms = to_tsvector('simple', 'contract'),
					  tags = ARRAY['new']
		WHERE id = 1;
"""

# Each query, and whether row 1 matches it before and after the update
STALE_QUERIES = {
    "terms_old": "terms @@ to_tsquery('simple', 'invoice')",
    "terms_new": "terms @@ to_tsquery('simple', 'contract')",
    "tags_old": "tags @> ARRAY['old']",
    "tags_new": "tags @> ARRAY['new']",
}
STALE_BEFORE = {"terms_old", "tags_old"}
STALE_AFTER = {"terms_new", "tags_new"}


class IndexBridgingTest(BaseTest):

	@unittest.skipIf(not BaseTest.extension_installed("pageinspect"),
	                 "'pageinspect' is not installed")
	def test_ctid_overflow(self):
		node = self.node
		node.append_conf("orioledb.debug_max_bridge_ctid_blkno=1")
		node.start()

		def check(expected_ctids):
			self.assertEqual(
			    node.execute("""
					SELECT ctid FROM  generate_series(1,
													(SELECT relpages - 1 FROM pg_class
														WHERE oid = 'o_test_ix1'::regclass)) p,
						LATERAL bt_page_items('o_test_ix1', p)
						WHERE htid IS NOT NULL
						ORDER BY ctid;
				"""), expected_ctids)

		node.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE EXTENSION pageinspect;
		""")

		node.safe_psql("""
			CREATE TABLE o_test (
				i int NOT NULL,
				j int
			) USING orioledb;

			CREATE INDEX o_test_ix1 on o_test using btree (j) WITH (orioledb_index=off);
			CREATE INDEX o_test_ix2 on o_test using btree (j);
		""")

		nrows = 291  # MaxHeapTuplesPerPage
		node.safe_psql("""
			INSERT INTO o_test SELECT v, v FROM generate_series(1, %d) v;
			ANALYZE o_test;
		""" % nrows)

		expected_ctids = [(f'(0,{x})', ) for x in range(1, nrows + 1)]
		check(expected_ctids)

		node.safe_psql("""
			DELETE FROM o_test WHERE mod(i, 4) = 0;
		""")
		check(expected_ctids)

		_, _, err = node.psql("""
			VACUUM VERBOSE;
		""")
		vacuumed = err.decode("utf-8").split("INFO:  vacuuming")
		bridged = next(
		    filter(
		        lambda x: x.split('\n')[0] ==
		        ' bridged indexes "postgres.public.o_test"', vacuumed))
		dead = re.search(r"had (\d+) dead", bridged)[1]

		orig_len = len(expected_ctids)
		del expected_ctids[3::4]  # removed every 4th
		check(expected_ctids)
		self.assertTrue(dead, orig_len - len(expected_ctids))

		self.assertEqual(
		    len(expected_ctids),
		    node.execute("""
							SELECT reltuples FROM pg_class WHERE oid = 'o_test_ix1'::regclass
						 """)[0][0])

		nrows = 10
		node.safe_psql("""
			INSERT INTO o_test SELECT v * 100, v * 200 FROM generate_series(1, %d) v;
		""" % nrows)
		expected_ctids.extend([(f'(0,{x*4})', ) for x in range(1, nrows + 1)])
		expected_ctids = sorted(
		    expected_ctids, key=lambda ctid: int(ctid[0][1:-1].split(',')[1]))
		check(expected_ctids)

	def test_ctid_reuse_over_deleted_tuple(self):
		"""A reused bridge ctid must not unbalance the vacated counter.

		Tuples of a bridge tree are kept after a delete, for VACUUM to clean
		the bridged indexes with, so their space is never counted as vacated
		(o_btree_modify_delete()).  When the ctid counter comes back around to
		such a tuple, the insert replaces it -- and the replace used to take
		that space back out of the counter, which no one had put in:

		    TRAP: failed Assert("((BTreePageHeader *)(p))->field2 >= ..."),
		          File: "src/btree/insert.c"

		Without assertions the counter is a LocationIndex and wraps instead,
		which leaves the page looking almost entirely reclaimable to page
		compaction and to the merge heuristic.

		debug_max_bridge_ctid_blkno caps the counter at one block, so the
		wraparound arrives after MaxHeapTuplesPerPage rows rather than after
		2^32 blocks of them.
		"""
		node = self.node
		node.append_conf("orioledb.debug_max_bridge_ctid_blkno=1")
		node.start()
		node.safe_psql("CREATE EXTENSION orioledb;")
		node.safe_psql("""
			CREATE TABLE o_test (
				i int NOT NULL,
				j int,
				PRIMARY KEY (i)
			) USING orioledb;

			CREATE INDEX o_test_ix ON o_test USING btree (j)
				WITH (orioledb_index = off);
		""")

		nrows = 291  # MaxHeapTuplesPerPage, so the block is full afterwards
		node.safe_psql("INSERT INTO o_test SELECT v, v"
		               " FROM generate_series(1, %d) v;" % nrows)
		# Their ctids are the ones the counter comes back to; the tuples stay
		# in the bridge tree, deleted.
		node.safe_psql("DELETE FROM o_test WHERE i <= 10;")

		node.safe_psql("INSERT INTO o_test SELECT v, v"
		               " FROM generate_series(1000, 1005) v;")
		# Rolling one back walks the same accounting backwards.
		with node.connect() as con:
			con.begin()
			con.execute("INSERT INTO o_test SELECT v, v"
			            " FROM generate_series(2000, 2002) v;")
			con.rollback()
		node.safe_psql("""
			DELETE FROM o_test WHERE i BETWEEN 20 AND 30;
			INSERT INTO o_test SELECT v, v FROM generate_series(3000, 3010) v;
			UPDATE o_test SET j = j + 1 WHERE i BETWEEN 100 AND 150;
		""")

		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_test;")[0][0],
		    nrows - 10 + 6 - 11 + 11)
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_test'::regclass);")[0]
		    [0])
		# The bridged index has to answer like the table itself.
		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_test"
		                 " WHERE j BETWEEN 100 AND 200;")[0][0],
		    node.execute("SELECT count(*) FROM (SELECT j FROM o_test) x"
		                 " WHERE j BETWEEN 100 AND 200;")[0][0])

	@unittest.skipIf(not BaseTest.extension_installed("pageinspect"),
	                 "'pageinspect' is not installed")
	def test_ctid_overflow_two_times(self):
		node = self.node
		node.append_conf("orioledb.debug_max_bridge_ctid_blkno=1")
		node.start()

		def check(expected_ctids):
			self.assertEqual(
			    node.execute("""
					SELECT ctid FROM  generate_series(1,
													(SELECT relpages - 1 FROM pg_class
														WHERE oid = 'o_test_ix1'::regclass)) p,
						LATERAL bt_page_items('o_test_ix1', p)
						WHERE htid IS NOT NULL
						ORDER BY ctid;
				"""), expected_ctids)

		node.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE EXTENSION pageinspect;
		""")

		node.safe_psql("""
			CREATE TABLE o_test (
				i int NOT NULL,
				j int,
				k int
			) USING orioledb;

			CREATE INDEX o_test_ix1 on o_test using btree (j) WITH (orioledb_index=off);
			CREATE INDEX o_test_ix2 on o_test using btree (k);
		""")

		all_rows = 0
		nrows = 291  # MaxHeapTuplesPerPage
		node.safe_psql("""
			INSERT INTO o_test SELECT v, 10000 + v, v FROM generate_series(1, %d) v;
			ANALYZE o_test;
		""" % nrows)
		all_rows += nrows

		expected_ctids = [(f'(0,{x})', ) for x in range(1, nrows + 1)]
		check(expected_ctids)

		node.safe_psql("""
			DELETE FROM o_test WHERE mod(i, 4) = 0;
		""")
		check(expected_ctids)

		node.safe_psql("""
			VACUUM;
		""")

		del expected_ctids[3::4]  # removed every 4th
		check(expected_ctids)

		self.assertEqual(
		    len(expected_ctids),
		    node.execute("""
							SELECT reltuples FROM pg_class WHERE oid = 'o_test_ix1'::regclass
						 """)[0][0])

		nrows = 10
		node.safe_psql("""
			INSERT INTO o_test SELECT v * 4, %d + v, v FROM generate_series(1, %d) v;
		""" % (10000 + all_rows, nrows))
		all_rows += nrows
		expected_ctids.extend([(f'(0,{x*4})', ) for x in range(1, nrows + 1)])
		expected_ctids = sorted(
		    expected_ctids, key=lambda ctid: int(ctid[0][1:-1].split(',')[1]))
		check(expected_ctids)

		nrows = 291 - len(expected_ctids)
		node.safe_psql("""
			INSERT INTO o_test SELECT v * 4, %d + v, v FROM generate_series(1, %d) v;
			ANALYZE o_test;
		""" % (10000 + all_rows, nrows))
		all_rows += nrows
		expected_ctids.extend([(f'(0,{(x+10)*4})', )
		                       for x in range(1, nrows + 1)])
		expected_ctids = sorted(
		    expected_ctids, key=lambda ctid: int(ctid[0][1:-1].split(',')[1]))
		check(expected_ctids)

		node.safe_psql("""
			DELETE FROM o_test WHERE mod(i, 8) = 0;
		""")
		check(expected_ctids)

		node.safe_psql("""
			VACUUM;
		""")

		del expected_ctids[7::8]  # removed every 8th
		check(expected_ctids)

		nrows = 10
		node.safe_psql("""
			INSERT INTO o_test SELECT %d + v, %d + v, v FROM generate_series(1, %d) v;
			ANALYZE o_test;
		""" % (all_rows, 10000 + all_rows, nrows))
		all_rows += nrows
		expected_ctids.extend([(f'(0,{x*8})', ) for x in range(1, nrows + 1)])
		expected_ctids = sorted(
		    expected_ctids, key=lambda ctid: int(ctid[0][1:-1].split(',')[1]))
		check(expected_ctids)

	def test_bridge_gin_dead_tids_on_earlier_page(self):
		"""When the bridge_ctid counter crosses
		MaxHeapTuplesPerPage (291), bridge index holds dead TIDs on block 0 and the
		live TID on block 1.  Bridge bitmap scan must advance past the
		all-dead page rather than terminating after it."""
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE TABLE o_test (
				id  int NOT NULL,
				arr bigint[],
				PRIMARY KEY (id)
			) USING orioledb;
			ALTER TABLE o_test SET (autovacuum_enabled = off);
			CREATE INDEX ON o_test USING GIN (arr);
			INSERT INTO o_test VALUES (1, ARRAY[1]::bigint[]);
			DO $$
			BEGIN
				FOR k IN 2..294 LOOP
					UPDATE o_test SET arr = ARRAY[k]::bigint[] WHERE id = 1;
				END LOOP;
				UPDATE o_test SET arr = ARRAY[1]::bigint[] WHERE id = 1;
			END $$;
		""")
		self.assertEqual(
		    node.execute("""
				SET enable_seqscan = off;
				SET enable_indexscan = off;
				SELECT count(*) FROM o_test WHERE arr @> ARRAY[1]::bigint[];
			""")[0][0], 1)

	def test_bridge_recovery(self):
		node = self.node
		node.start()

		node.safe_psql("""
			CREATE EXTENSION orioledb;
		""")

		node.safe_psql("""
			CREATE TABLE o_test (
				i int NOT NULL,
				j int,
				k int
			) USING orioledb;

			CREATE INDEX o_test_ix1 on o_test using btree (j) WITH (orioledb_index=off);
			CREATE INDEX o_test_ix2 on o_test using btree (k);
		""")

		node.safe_psql("""
			INSERT INTO o_test SELECT v, 10000 + v, v FROM generate_series(1, 2000) v;
			ANALYZE o_test;
		""")

		node.safe_psql("""
			DELETE FROM o_test WHERE mod(i, 2) = 0;
		""")

		con1 = node.connect(autocommit=True)
		con1.execute("""
			VACUUM;
		""")

		plan = node.execute("""
			SET LOCAL enable_seqscan = off;
			EXPLAIN (COSTS OFF, FORMAT JSON)
				SELECT * FROM o_test ORDER BY j;
		""")[0][0][0]["Plan"]
		self.assertEqual('Index Scan', plan["Node Type"])
		self.assertEqual('o_test_ix1', plan['Index Name'])
		tuples = node.execute("SELECT * FROM o_test ORDER BY j;")

		node.stop(['-m', 'immediate'])
		node.start()

		plan = node.execute("""
			SET LOCAL enable_seqscan = off;
			EXPLAIN (COSTS OFF, FORMAT JSON)
				SELECT * FROM o_test ORDER BY j;
		""")[0][0][0]["Plan"]
		self.assertEqual('Index Scan', plan["Node Type"])
		self.assertEqual('o_test_ix1', plan['Index Name'])
		self.assertEqual(
		    tuples,
		    node.execute("""
							SET LOCAL enable_seqscan = off;
							SELECT * FROM o_test ORDER BY j;
						 """))

	def bridge_ctids(self, node, primary_is_ctid, table='o_test'):
		"""
		The bridge ctid of every row still in the primary tree.

		orioledb_tbl_structure() prints a section per tree, and in the primary
		one a bridged row's first field is the bridge ctid it holds -- the
		second, when the table has no primary key and the first field is the
		surrogate ctid.
		"""
		struct = node.execute("SELECT orioledb_tbl_structure('%s'::regclass,"
		                      " 'nue');" % table)[0][0]
		primary = [
		    part for part in struct.split('\nIndex ')
		    if 'ix_type = primary' in part
		]
		self.assertEqual(len(primary), 1,
		                 "no single primary tree in:\n%s" % struct)
		if primary_is_ctid:
			return re.findall(r"tuple = \('\(\d+,\d+\)', '(\(\d+,\d+\))'",
			                  primary[0])
		return re.findall(r"tuple = \('(\(\d+,\d+\))'", primary[0])

	def check_bridge_ctids_are_sane(self,
	                                node,
	                                total,
	                                live,
	                                gone,
	                                primary_is_ctid=False):
		"""
		What a rewound bridge ctid counter breaks.

		`total` is how many rows the table holds, `live` the ids left of the
		ones inserted before the counter rewound, `gone` ids whose rows were
		deleted before the counter rewound -- their bridge tuples are kept
		for VACUUM, so an insert that lands on one replaces it instead of
		failing, and the bridged index entries still pointing at that ctid
		start resolving to whichever row took it over.
		"""
		ctids = self.bridge_ctids(node, primary_is_ctid)
		self.assertEqual(len(ctids), len(set(ctids)),
		                 "two rows hold one bridge ctid: %s" % sorted(ctids))
		# Deleted rows linger in the primary tree until VACUUM, so the dump
		# holds at least one tuple per live row -- and the tuple of a deleted
		# row whose ctid was handed out again is right there next to the row
		# that took it, which is what the distinctness check above sees.
		self.assertGreaterEqual(len(ctids), total)
		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_test;")[0][0], total)

		plan = node.execute("""
			SET enable_seqscan = off;
			EXPLAIN (COSTS OFF, FORMAT JSON)
				SELECT i FROM o_test WHERE doc ? 'k';
		""")[0][0][0]["Plan"]
		inner = plan["Plans"][0]
		self.assertEqual('Bitmap Index Scan', inner["Node Type"],
		                 "not reading through the bridged index: %s" % plan)
		self.assertEqual('o_test_gin', inner["Index Name"])

		# The bridged index has to answer like the table itself.  A row that
		# took over a deleted row's ctid shows up here: the deleted row's GIN
		# entries have not been vacuumed away, and they now lead to it.
		self.assertEqual(
		    node.execute("""
				SET enable_seqscan = off;
				SELECT array_agg(i ORDER BY i) FROM o_test WHERE doc ? 'k';
			""")[0][0], live)
		self.assertEqual(
		    node.execute("""
				SET enable_seqscan = on;
				SET enable_bitmapscan = off;
				SET enable_indexscan = off;
				SELECT array_agg(i ORDER BY i) FROM o_test WHERE doc ? 'k';
			""")[0][0], live)
		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_test WHERE i = ANY(%s);" %
		                 ('ARRAY%s' % gone))[0][0], 0)

	def create_bridged_table(self, node, primary_is_ctid=False):
		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE o_test (
				i int NOT NULL,
				doc jsonb%s
			) USING orioledb;
			CREATE INDEX o_test_gin ON o_test USING gin (doc);
		""" % ('' if primary_is_ctid else ',\n\t\t\t\tPRIMARY KEY (i)'))
		# Everything the counter hands out after this point reaches disk only
		# through the WAL, which is what recovery has to read it back from.
		node.safe_psql("CHECKPOINT;")

	def fill_bridged_table(self, node):
		node.safe_psql("""
			INSERT INTO o_test SELECT v, jsonb_build_object('k', v)
				FROM generate_series(1, 50) v;
			DELETE FROM o_test WHERE i <= 5;
		""")
		# An update of a bridged column gives the row a new bridge ctid, so
		# the highest ctids in use are these and not the inserts': recovery
		# has to come back past the update records too.
		node.safe_psql("""
			UPDATE o_test SET doc = jsonb_build_object('k', i, 'u', 1)
				WHERE i BETWEEN 10 AND 20;
		""")

	def test_bridge_ctid_survives_crash_recovery(self):
		"""
		The bridge ctid counter must come back from the WAL, not from zero.

		It lives in the primary tree's meta page, so a crash leaves it at
		whatever the last checkpoint saved.  Replay used to pass every ctid it
		saw to btree_ctid_update_if_needed() -- the surrogate primary ctid's
		counter, not this one -- so the bridge counter stayed where the
		checkpoint had left it and started handing out ctids that live rows
		already held:

		    ERROR:  duplicate key value violates unique constraint
		            "index_bridge"
		    DETAIL:  Key (index_bridging_ctid)=((0,6)) already exists.

		The rows it reaches before that one are worse off than the error: they
		land on deleted rows' bridge tuples, which are kept until VACUUM, and
		take over their ctid.
		"""
		node = self.node
		node.start()
		self.create_bridged_table(node)
		self.fill_bridged_table(node)

		node.stop(['-m', 'immediate'])
		node.start()

		node.safe_psql("""
			INSERT INTO o_test SELECT v, jsonb_build_object('n', v)
				FROM generate_series(101, 120) v;
		""")

		self.check_bridge_ctids_are_sane(node,
		                                 total=65,
		                                 live=list(range(6, 51)),
		                                 gone=list(range(1, 6)))

	def test_bridge_ctid_survives_promote(self):
		"""
		The same counter, recovered by a standby rather than by crash
		recovery: a promoted replica that replayed the inserts has to know
		which ctids they used.

		The rows have to be inserted after the base backup, or the replica
		starts from a copy of the primary's meta page and never has to
		recover the counter at all.
		"""
		node = self.node
		node.start()
		self.create_bridged_table(node)

		with self.getReplica().start() as replica:
			self.fill_bridged_table(node)
			self.catchup_orioledb(replica)
			node.stop(['-m', 'immediate'])
			replica.promote()
			replica.poll_query_until("SELECT NOT pg_is_in_recovery();",
			                         expected=True)

			replica.safe_psql("""
				INSERT INTO o_test SELECT v, jsonb_build_object('n', v)
					FROM generate_series(101, 120) v;
			""")

			self.check_bridge_ctids_are_sane(replica,
			                                 total=65,
			                                 live=list(range(6, 51)),
			                                 gone=list(range(1, 6)))

	def test_bridge_ctid_survives_crash_recovery_without_pkey(self):
		"""
		The same, on a table whose primary key is the surrogate ctid.

		Its rows carry two ctids, the row's own and the bridge one, and only
		the second is this counter's.  They are also counted differently --
		2048 rows to a block against MaxHeapTuplesPerPage -- so reading the
		wrong one puts the counter in the wrong place rather than merely
		behind.
		"""
		node = self.node
		node.start()
		self.create_bridged_table(node, primary_is_ctid=True)
		self.fill_bridged_table(node)

		node.stop(['-m', 'immediate'])
		node.start()

		node.safe_psql("""
			INSERT INTO o_test SELECT v, jsonb_build_object('n', v)
				FROM generate_series(101, 120) v;
		""")

		self.check_bridge_ctids_are_sane(node,
		                                 total=65,
		                                 live=list(range(6, 51)),
		                                 gone=list(range(1, 6)),
		                                 primary_is_ctid=True)

	def _idx_exists(self, node, name):
		"""True if a relation named `name` exists in the catalogs."""
		return node.execute("SELECT to_regclass('%s');" %
		                    name)[0][0] is not None

	def _used_index(self, node, query):
		plan = node.execute("""
			SET enable_seqscan = off;
			EXPLAIN (COSTS OFF, FORMAT JSON) %s;
		""" % query)[0][0][0]["Plan"]
		if plan["Node Type"] in ("Index Scan", "Index Only Scan",
		                         "Bitmap Index Scan"):
			return plan["Index Name"]
		return None

	def test_drop_bridge_index_then_readd(self):
		"""
		Drop a bridged (GiST) index and re-create it on a table that
		already had data.  The second add_bridge_index() rewrites the
		heap again; verify the new bridge index resolves TIDs from the
		newly-rewritten heap, not the stale pre-drop relnode.  Also
		check the old pre-drop relnode file is reclaimed after the drop.
		"""
		import os
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE TABLE o_test (
				id int primary key,
				p point
			) USING orioledb;
			INSERT INTO o_test
				SELECT id, point(id, id) FROM generate_series(1, 100) id;
			CREATE INDEX o_test_gist ON o_test USING gist (p);
		""")
		self.assertTrue(self._idx_exists(node, 'o_test_gist'))
		self.assertEqual(
		    'o_test_gist',
		    self._used_index(
		        node, """
				SELECT id FROM o_test
					WHERE p <@ '((0,0),(100,100))'::box;
			"""))

		datoid = node.execute("SELECT oid FROM pg_database "
		                      "WHERE datname = current_database();")[0][0]
		relnode_after_first = node.execute(
		    "SELECT relfilenode FROM pg_class WHERE relname = 'o_test';")[0][0]

		node.safe_psql("DROP INDEX o_test_gist;")
		self.assertFalse(self._idx_exists(node, 'o_test_gist'))

		# the heap was rewritten when the bridge was added; dropping the
		# bridge index does NOT revert the heap, so the relnode stays
		self.assertEqual(
		    relnode_after_first,
		    node.execute(
		        "SELECT relfilenode FROM pg_class WHERE relname = 'o_test';")
		    [0][0])

		# insert after the drop to add rows the re-created bridge must see
		node.safe_psql("""
			INSERT INTO o_test
				SELECT 200 + id, point(200 + id, 200 + id)
				FROM generate_series(1, 50) id;
			CREATE INDEX o_test_gist ON o_test USING gist (p);
		""")
		self.assertTrue(self._idx_exists(node, 'o_test_gist'))
		result = node.execute("""
			SET enable_indexonlyscan = off;
			SELECT count(*) FROM o_test
				WHERE p <@ '((0,0),(250,250))'::box;
		""")
		self.assertEqual(150, result[0][0])

		# the re-add rewrote the heap again; relnode changed
		relnode_after_second = node.execute(
		    "SELECT relfilenode FROM pg_class WHERE relname = 'o_test';")[0]
		[0]
		self.assertNotEqual(relnode_after_first, relnode_after_second)

		# old (pre-second-add) relnode file must be reclaimed
		old_path = os.path.join(node.data_dir, "orioledb_data", str(datoid),
		                        str(relnode_after_first))
		self.assertFalse(os.path.exists(old_path),
		                 f"stale relnode {old_path} should be reclaimed")

		node.stop()

	def test_drop_bridge_index_crash(self):
		"""
		Crash the node right after DROP INDEX of a bridged index and
		verify recovery leaves the table usable via the primary key and
		the dropped bridge index is gone (no dangling sys-tree entry).
		"""
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE TABLE o_test (
				id int primary key,
				p point
			) USING orioledb;
			INSERT INTO o_test
				SELECT id, point(id, id) FROM generate_series(1, 100) id;
			CREATE INDEX o_test_gist ON o_test USING gist (p);
			CHECKPOINT;
		""")
		self.assertTrue(self._idx_exists(node, 'o_test_gist'))

		node.safe_psql("DROP INDEX o_test_gist;")
		self.assertFalse(self._idx_exists(node, 'o_test_gist'))

		node.stop(['-m', 'immediate'])
		node.start()

		# PK scan still works after recovery
		self.assertEqual(100,
		                 node.execute("SELECT count(*) FROM o_test;")[0][0])
		self.assertEqual(
		    42,
		    node.execute("SELECT id FROM o_test WHERE id = 42;")[0][0])
		# bridge index stays dropped after recovery
		self.assertFalse(self._idx_exists(node, 'o_test_gist'))
		node.stop()

	def test_drop_pk_with_bridge_index(self):
		"""
		DROP the primary key of a table that also has a bridged (GiST)
		index.  Dropping the PK triggers a heap rewrite (rebuild_indices)
		while the bridge index stays attached; the bridge must be
		re-pointed to the new heap relnode.  Verify the GiST scan returns
		the right rows and the old pre-drop-PK relnode is reclaimed.
		"""
		import os
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE TABLE o_test (
				id int primary key,
				p point
			) USING orioledb;
			INSERT INTO o_test
				SELECT id, point(id, id) FROM generate_series(1, 100) id;
			CREATE INDEX o_test_gist ON o_test USING gist (p);
		""")
		datoid = node.execute("SELECT oid FROM pg_database "
		                      "WHERE datname = current_database();")[0][0]
		relnode_before = node.execute(
		    "SELECT relfilenode FROM pg_class WHERE relname = 'o_test';")[0][0]

		node.safe_psql("ALTER TABLE o_test DROP CONSTRAINT o_test_pkey;")

		relnode_after = node.execute(
		    "SELECT relfilenode FROM pg_class WHERE relname = 'o_test';")[0][0]
		self.assertNotEqual(relnode_before, relnode_after)

		# bridge index still usable via the rewritten heap
		result = node.execute("""
			SET enable_indexonlyscan = off;
			SELECT count(*) FROM o_test
				WHERE p <@ '((0,0),(100,100))'::box;
		""")
		self.assertEqual(100, result[0][0])

		# the bridge index is still registered and usable
		self.assertTrue(self._idx_exists(node, 'o_test_gist'))

		# old relnode reclaimed
		old_path = os.path.join(node.data_dir, "orioledb_data", str(datoid),
		                        str(relnode_before))
		self.assertFalse(os.path.exists(old_path))
		node.stop()

	def test_drop_pk_with_bridge_index_crash(self):
		"""
		Same as test_drop_pk_with_bridge_index but crash the node right
		after DROP CONSTRAINT o_test_pkey, before the rewrite's
		meta-unlock is necessarily flushed.  Recovery must finish the
		rewrite and keep the bridge index usable.  This is the crash
		variant of the PK-drop-with-bridge scenario; cf.
		indices_build_test.test_drop_primary_recovery for the non-bridge
		case.
		"""
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE TABLE o_test (
				id int primary key,
				p point
			) USING orioledb;
			INSERT INTO o_test
				SELECT id, point(id, id) FROM generate_series(1, 100) id;
			CREATE INDEX o_test_gist ON o_test USING gist (p);
			CHECKPOINT;
		""")

		node.safe_psql("ALTER TABLE o_test DROP CONSTRAINT o_test_pkey;")
		node.stop(['-m', 'immediate'])
		node.start()

		# all rows survive the crash-during-rewrite
		self.assertEqual(100,
		                 node.execute("SELECT count(*) FROM o_test;")[0][0])
		# bridge index usable via the recovered heap
		result = node.execute("""
			SET enable_indexonlyscan = off;
			SELECT count(*) FROM o_test
				WHERE p <@ '((0,0),(100,100))'::box;
		""")
		self.assertEqual(100, result[0][0])
		self.assertTrue(self._idx_exists(node, 'o_test_gist'))
		# no PK constraint after the drop (recovery must not resurrect it)
		self.assertEqual(
		    0,
		    node.execute("""
				SELECT count(*) FROM pg_constraint
					WHERE conrelid = 'o_test'::regclass AND contype = 'p';
			""")[0][0])
		node.stop()

	def test_add_pk_after_bridge_index(self):
		"""
		A table starts with no PK and a bridged (GiST) index.  Adding a
		PK later triggers a heap rewrite (rebuild_indices) that must
		re-point the existing bridge index to the new heap.  Verify the
		GiST scan still returns the right rows and the old (no-PK)
		relnode is reclaimed.
		"""
		import os
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE TABLE o_test (
				id int,
				p point
			) USING orioledb;
			INSERT INTO o_test
				SELECT id, point(id, id) FROM generate_series(1, 100) id;
			CREATE INDEX o_test_gist ON o_test USING gist (p);
		""")
		datoid = node.execute("SELECT oid FROM pg_database "
		                      "WHERE datname = current_database();")[0][0]
		relnode_before = node.execute(
		    "SELECT relfilenode FROM pg_class WHERE relname = 'o_test';")[0][0]

		node.safe_psql("ALTER TABLE o_test ADD PRIMARY KEY (id);")
		relnode_after = node.execute(
		    "SELECT relfilenode FROM pg_class WHERE relname = 'o_test';")[0][0]
		self.assertNotEqual(relnode_before, relnode_after)

		# bridge index usable via the rewritten heap
		result = node.execute("""
			SET enable_indexonlyscan = off;
			SELECT count(*) FROM o_test
				WHERE p <@ '((0,0),(100,100))'::box;
		""")
		self.assertEqual(100, result[0][0])
		self.assertTrue(self._idx_exists(node, 'o_test_gist'))
		# old relnode reclaimed
		old_path = os.path.join(node.data_dir, "orioledb_data", str(datoid),
		                        str(relnode_before))
		self.assertFalse(os.path.exists(old_path))
		node.stop()

	def test_add_pk_with_bridge_index_crash(self):
		"""
		Crash the node right after ADD PRIMARY KEY on a table that
		already has a bridged GiST index.  Recovery must finish the
		heap rewrite and keep the bridge index usable.  Crash variant
		of test_add_pk_after_bridge_index.
		"""
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE TABLE o_test (
				id int,
				p point
			) USING orioledb;
			INSERT INTO o_test
				SELECT id, point(id, id) FROM generate_series(1, 100) id;
			CREATE INDEX o_test_gist ON o_test USING gist (p);
			CHECKPOINT;
		""")
		node.safe_psql("ALTER TABLE o_test ADD PRIMARY KEY (id);")
		node.stop(['-m', 'immediate'])
		node.start()

		self.assertEqual(100,
		                 node.execute("SELECT count(*) FROM o_test;")[0][0])
		result = node.execute("""
			SET enable_indexonlyscan = off;
			SELECT count(*) FROM o_test
				WHERE p <@ '((0,0),(100,100))'::box;
		""")
		self.assertEqual(100, result[0][0])
		self.assertTrue(self._idx_exists(node, 'o_test_gist'))
		# PK is present after recovery
		self.assertEqual(
		    1,
		    node.execute("""
				SELECT count(*) FROM pg_constraint
					WHERE conrelid = 'o_test'::regclass AND contype = 'p';
			""")[0][0])
		node.stop()

	def test_two_bridge_indices_drop_one(self):
		"""
		A table with two bridged indices (GiST + GIN).  Drop one and
		verify the other stays usable and points at the heap relnode
		resulting from the (unavoidable) rewrite, and the dropped index
		file is gone.  Exercises the multi-bridge bookkeeping when only
		some bridges are removed.
		"""
		import os
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE TABLE o_test (
				id int primary key,
				p point,
				arr int[]
			) USING orioledb;
			INSERT INTO o_test
				SELECT id, point(id, id), ARRAY[1, id]
				FROM generate_series(1, 100) id;
			CREATE INDEX o_test_gist ON o_test USING gist (p);
			CREATE INDEX o_test_gin ON o_test USING gin (arr);
		""")
		self.assertTrue(self._idx_exists(node, 'o_test_gist'))
		self.assertTrue(self._idx_exists(node, 'o_test_gin'))

		gist_relnode = node.execute(
		    "SELECT relfilenode FROM pg_class WHERE relname = 'o_test_gist';"
		)[0][0]
		gin_relnode = node.execute(
		    "SELECT relfilenode FROM pg_class WHERE relname = 'o_test_gin';"
		)[0][0]

		node.safe_psql("DROP INDEX o_test_gist;")

		# GIN still usable
		result = node.execute("""
			SET enable_indexonlyscan = off;
			SELECT count(*) FROM o_test WHERE arr @> ARRAY[1]::int[];
		""")
		self.assertEqual(100, result[0][0])
		self.assertFalse(self._idx_exists(node, 'o_test_gist'))
		self.assertTrue(self._idx_exists(node, 'o_test_gin'))

		# the dropped GiST index file is gone from pg_class
		self.assertIsNone(
		    node.execute("SELECT to_regclass('o_test_gist');")[0][0])
		# the surviving GIN index file still exists
		self.assertEqual(
		    gin_relnode,
		    node.execute(
		        "SELECT relfilenode FROM pg_class WHERE relname = 'o_test_gin';"
		    )[0][0])
		node.stop()

	def test_readd_pk_after_drop_with_bridge(self):
		"""
		DROP the PK of a bridge-indexed table, then re-ADD it.  Each
		operation rewrites the heap; the bridge index must follow the
		heap through both rewrites.  Verify the bridge resolves TIDs
		from the final heap and the relnode changes twice.  This is the
		sequence test_replication_rebuild_pk_after_checkpoint mirrors for
		the native-PK case, here for a bridged table without replication.
		"""
		import os
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE TABLE o_test (
				id int primary key,
				p point
			) USING orioledb;
			INSERT INTO o_test
				SELECT id, point(id, id) FROM generate_series(1, 100) id;
			CREATE INDEX o_test_gist ON o_test USING gist (p);
		""")
		r0 = node.execute(
		    "SELECT relfilenode FROM pg_class WHERE relname = 'o_test';")[0][0]

		node.safe_psql("ALTER TABLE o_test DROP CONSTRAINT o_test_pkey;")
		r1 = node.execute(
		    "SELECT relfilenode FROM pg_class WHERE relname = 'o_test';")[0][0]
		self.assertNotEqual(r0, r1)

		node.safe_psql("ALTER TABLE o_test ADD PRIMARY KEY (id);")
		r2 = node.execute(
		    "SELECT relfilenode FROM pg_class WHERE relname = 'o_test';")[0][0]
		self.assertNotEqual(r1, r2)

		# bridge index usable via the doubly-rewritten heap
		result = node.execute("""
			SET enable_indexonlyscan = off;
			SELECT count(*) FROM o_test
				WHERE p <@ '((0,0),(100,100))'::box;
		""")
		self.assertEqual(100, result[0][0])
		self.assertTrue(self._idx_exists(node, 'o_test_gist'))

		# both intermediate relnodes reclaimed
		datoid = node.execute("SELECT oid FROM pg_database "
		                      "WHERE datname = current_database();")[0][0]
		for old in (r0, r1):
			old_path = os.path.join(node.data_dir, "orioledb_data",
			                        str(datoid), str(old))
			self.assertFalse(os.path.exists(old_path),
			                 f"stale relnode {old_path} should be reclaimed")
		node.stop()

	def test_drop_then_add_different_bridge_am(self):
		"""
		Drop a GiST bridge index and add a GIN bridge index instead, on
		the same table with data.  The drop frees the GiST bridge; the
		add rewrites the heap for the new GIN bridge.  Verify only the
		GIN bridge remains and resolves the data, and the GiST bridge
		file is gone.
		"""
		import os
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION orioledb;
			CREATE TABLE o_test (
				id int primary key,
				p point,
				arr int[]
			) USING orioledb;
			INSERT INTO o_test
				SELECT id, point(id, id), ARRAY[1, id]
				FROM generate_series(1, 100) id;
			CREATE INDEX o_test_gist ON o_test USING gist (p);
		""")
		self.assertTrue(self._idx_exists(node, 'o_test_gist'))

		node.safe_psql("DROP INDEX o_test_gist;")
		node.safe_psql("CREATE INDEX o_test_gin ON o_test USING gin (arr);")
		self.assertFalse(self._idx_exists(node, 'o_test_gist'))
		self.assertTrue(self._idx_exists(node, 'o_test_gin'))

		# GIN usable
		result = node.execute("""
			SET enable_indexonlyscan = off;
			SELECT count(*) FROM o_test WHERE arr @> ARRAY[1]::int[];
		""")
		self.assertEqual(100, result[0][0])

		# GiST gone
		self.assertIsNone(
		    node.execute("SELECT to_regclass('o_test_gist');")[0][0])
		# GIN present
		self.assertIsNotNone(
		    node.execute("SELECT to_regclass('o_test_gin');")[0][0])
		node.stop()

	def _gist_scan_count(self, node, box="((0,0),(100,100))"):
		return node.execute(f"""
			SET enable_indexonlyscan = off;
			SELECT count(*) FROM o_test WHERE p <@ '{box}'::box;
		""")[0][0]

	def test_move_bridged_table_tablespace_crash(self):
		"""
		ALTER TABLE ... SET TABLESPACE on a table that has a bridged
		(GiST) index, then crash the node before any post-move
		checkpoint.  Recovery must replay the tablespace move and the
		bridge index rebuild so that both the heap data and the GiST
		scan are intact.  Verifies the bridge index resolves TIDs into
		the new tablespace's relnode after crash recovery.
		"""
		node = self.node
		node.append_conf('postgresql.conf',
		                 "allow_in_place_tablespaces = true\n")
		node.start()
		node.safe_psql("CREATE EXTENSION orioledb;")
		node.safe_psql("CREATE TABLESPACE ts1 LOCATION '';")
		node.safe_psql("""
			CREATE TABLE o_test (
				id int primary key,
				p point
			) USING orioledb;
			INSERT INTO o_test
				SELECT id, point(id, id) FROM generate_series(1, 100) id;
			CREATE INDEX o_test_gist ON o_test USING gist (p);
			CHECKPOINT;
		""")
		node.safe_psql("ALTER TABLE o_test SET TABLESPACE ts1;")
		node.safe_psql("""
			INSERT INTO o_test
				SELECT 200 + id, point(200 + id, 200 + id)
				FROM generate_series(1, 50) id;
		""")
		node.stop(['-m', 'immediate'])
		node.start()

		self.assertEqual(150,
		                 node.execute("SELECT count(*) FROM o_test;")[0][0])
		self.assertEqual(150, self._gist_scan_count(node, "((0,0),(250,250))"))
		self.assertEqual(
		    1,
		    node.execute("SELECT count(*) FROM o_test WHERE id = 1;")[0][0])
		self.assertEqual(
		    1,
		    node.execute("SELECT count(*) FROM o_test WHERE id = 201;")[0][0])
		node.stop()

	def test_move_bridged_table_mixed_tablespaces_crash(self):
		"""
		The bridge index lives in ts1 while the table is moved from
		the default tablespace to ts2.  Crash before checkpoint.
		Recovery must rebuild the bridge index (which stays in ts1)
		reading the heap from the old default tablespace and writing
		the orioledb trees to ts2, while the bridge index's own files
		remain in ts1.  Exercises the mixed-tablespace case where the
		bridge and heap live in different tablespaces across the move.
		"""
		node = self.node
		node.append_conf('postgresql.conf',
		                 "allow_in_place_tablespaces = true\n")
		node.start()
		node.safe_psql("CREATE EXTENSION orioledb;")
		node.safe_psql("CREATE TABLESPACE ts1 LOCATION '';")
		node.safe_psql("CREATE TABLESPACE ts2 LOCATION '';")
		node.safe_psql("""
			CREATE TABLE o_test (
				id int primary key,
				p point
			) USING orioledb;
			INSERT INTO o_test
				SELECT id, point(id, id) FROM generate_series(1, 100) id;
			CREATE INDEX o_test_gist ON o_test USING gist (p) TABLESPACE ts1;
			CHECKPOINT;
		""")
		bridge_ts = node.execute(
		    "SELECT reltablespace FROM pg_class WHERE relname = 'o_test_gist';"
		)[0][0]
		node.safe_psql("ALTER TABLE o_test SET TABLESPACE ts2;")
		node.safe_psql("""
			INSERT INTO o_test
				SELECT 200 + id, point(200 + id, 200 + id)
				FROM generate_series(1, 50) id;
		""")
		node.stop(['-m', 'immediate'])
		node.start()

		self.assertEqual(150,
		                 node.execute("SELECT count(*) FROM o_test;")[0][0])
		self.assertEqual(150, self._gist_scan_count(node, "((0,0),(250,250))"))
		# bridge index stays in its original tablespace across the move
		self.assertEqual(
		    bridge_ts,
		    node.execute(
		        "SELECT reltablespace FROM pg_class WHERE relname = 'o_test_gist';"
		    )[0][0])
		node.stop()

	def test_move_bridge_index_tablespace_crash(self):
		"""
		ALTER INDEX ... SET TABLESPACE on a bridged (GiST) index,
		then crash before checkpoint.  Recovery must replay the
		bridge-index move so the bridge resolves TIDs after recovery
		and lives in the new tablespace.  Exercises the ALTER INDEX
		path (o_define_index with a tablespace change) under crash.
		"""
		node = self.node
		node.append_conf('postgresql.conf',
		                 "allow_in_place_tablespaces = true\n")
		node.start()
		node.safe_psql("CREATE EXTENSION orioledb;")
		node.safe_psql("CREATE TABLESPACE ts2 LOCATION '';")
		node.safe_psql("""
			CREATE TABLE o_test (
				id int primary key,
				p point
			) USING orioledb;
			INSERT INTO o_test
				SELECT id, point(id, id) FROM generate_series(1, 100) id;
			CREATE INDEX o_test_gist ON o_test USING gist (p);
			CHECKPOINT;
		""")
		node.safe_psql("ALTER INDEX o_test_gist SET TABLESPACE ts2;")
		node.safe_psql("""
			INSERT INTO o_test
				SELECT 200 + id, point(200 + id, 200 + id)
				FROM generate_series(1, 50) id;
		""")
		node.stop(['-m', 'immediate'])
		node.start()

		self.assertEqual(150,
		                 node.execute("SELECT count(*) FROM o_test;")[0][0])
		self.assertEqual(150, self._gist_scan_count(node, "((0,0),(250,250))"))
		ts2 = node.execute(
		    "SELECT oid FROM pg_tablespace WHERE spcname = 'ts2';")[0][0]
		self.assertEqual(
		    ts2,
		    node.execute(
		        "SELECT reltablespace FROM pg_class WHERE relname = 'o_test_gist';"
		    )[0][0])
		node.stop()

	def test_combined_bridge_add_tablespace_move_crash(self):
		"""
		In one transaction: add a bridged GiST index to a no-PK table
		AND move the table to a new tablespace.  Crash before
		checkpoint.  The commit's meta-unlock carries both a bridge
		add (bridge_oids validity flips) and a tablespace change.
		Recovery's handle_o_tables_meta_unlock bridge branch must
		produce the rebuilt heap in the new tablespace with the bridge
		attached, reading source data from the old tablespace.
		"""
		node = self.node
		node.append_conf('postgresql.conf',
		                 "allow_in_place_tablespaces = true\n")
		node.start()
		node.safe_psql("CREATE EXTENSION orioledb;")
		node.safe_psql("CREATE TABLESPACE ts2 LOCATION '';")
		node.safe_psql("""
			CREATE TABLE o_test (
				id int,
				p point
			) USING orioledb;
			INSERT INTO o_test
				SELECT id, point(id, id) FROM generate_series(1, 100) id;
			CHECKPOINT;
		""")
		with node.connect() as con:
			con.begin()
			con.execute("CREATE INDEX o_test_gist ON o_test USING gist (p);")
			con.execute("ALTER TABLE o_test SET TABLESPACE ts2;")
			con.commit()
		node.safe_psql("""
			INSERT INTO o_test
				SELECT 200 + id, point(200 + id, 200 + id)
				FROM generate_series(1, 50) id;
		""")
		node.stop(['-m', 'immediate'])
		node.start()

		self.assertEqual(150,
		                 node.execute("SELECT count(*) FROM o_test;")[0][0])
		self.assertEqual(150, self._gist_scan_count(node, "((0,0),(250,250))"))
		self.assertTrue(self._idx_exists(node, 'o_test_gist'))
		node.stop()

	def _bridge_tree_page_count(self, node, table_name='o_test'):
		"""Count leaf-level (level=0) pages in the internal index_bridge
		btree via orioledb_tbl_structure."""
		struct = node.execute(
		    "SELECT orioledb_tbl_structure('%s'::regclass, 'e');" %
		    table_name)[0][0]
		in_bridge = False
		count = 0
		for line in struct.splitlines():
			if line.startswith('Index ') and 'index_bridge' in line:
				in_bridge = True
				continue
			if in_bridge:
				if line.startswith('Index '):
					break
				if re.match(r'Page \d+: level = 0', line):
					count += 1
		return count

	def test_bridge_tree_vacuum(self):
		"""
		Exercise lazy_vacuum_bridge_index: populate enough bridge
		tree pages for a split, delete every third row, then VACUUM
		VERBOSE.  The dead bridge ctids must be reaped (reported in
		vacuum output) and subsequent bridge scans must return only
		live rows.  Delete the remaining rows and repeat to cover
		vacuuming the bridged index to an empty state.
		"""
		node = self.node
		node.start()
		node.safe_psql("CREATE EXTENSION orioledb;")
		node.safe_psql("""
			CREATE TABLE o_test (
				id int primary key,
				p point
			) USING orioledb;
			CREATE INDEX o_test_gist ON o_test USING gist (p);
			INSERT INTO o_test
				SELECT i, point(i, i) FROM generate_series(1, 2000) i;
		""")
		# bridge tree should have split into multiple pages
		self.assertGreater(self._bridge_tree_page_count(node), 1)

		node.safe_psql("DELETE FROM o_test WHERE id % 3 = 0;")
		live = 2000 - (2000 // 3)  # 1334

		_, _, err = node.psql("VACUUM VERBOSE o_test;")
		err_text = err.decode("utf-8")
		self.assertIn("vacuuming bridged indexes", err_text)
		m = re.search(r'had (\d+) dead item identifiers removed', err_text)
		self.assertIsNotNone(m)
		self.assertEqual(2000 // 3, int(m.group(1)))

		# bridge scan returns only live rows
		self.assertEqual(live,
		                 self._gist_scan_count(node, "((0,0),(3000,3000))"))
		self.assertEqual(live,
		                 node.execute("SELECT count(*) FROM o_test;")[0][0])

		node.safe_psql("DELETE FROM o_test;")
		_, _, err = node.psql("VACUUM VERBOSE o_test;")
		m = re.search(r'had (\d+) dead item identifiers removed',
		              err.decode("utf-8"))
		self.assertIsNotNone(m)
		self.assertEqual(live, int(m.group(1)))
		self.assertEqual(0, self._gist_scan_count(node, "((0,0),(3000,3000))"))
		self.assertEqual(0, node.execute("SELECT count(*) FROM o_test;")[0][0])
		node.stop()

	def test_bridge_vacuum_keeps_reltuples(self):
		"""
		VACUUM of the bridged indexes must not reset the table's
		pg_class.reltuples: it used to store 0, and the planner then
		believed the table to be empty.
		"""
		node = self.node
		node.start()
		node.safe_psql("CREATE EXTENSION orioledb;")
		node.safe_psql("""
			CREATE TABLE o_test (
				id int primary key,
				p point
			) USING orioledb;
			ALTER TABLE o_test SET (autovacuum_enabled = off);
			CREATE INDEX o_test_gist ON o_test USING gist (p);
			INSERT INTO o_test
				SELECT i, point(i, i) FROM generate_series(1, 2000) i;
			ANALYZE o_test;
		""")
		reltuples = "SELECT reltuples::int FROM pg_class WHERE relname = 'o_test'"
		self.assertEqual(2000, node.execute(reltuples)[0][0])

		node.safe_psql("VACUUM o_test;")
		self.assertEqual(2000, node.execute(reltuples)[0][0])
		node.stop()

	def test_bridge_tree_split(self):
		"""
		Insert enough rows that the bridge btree splits into multiple
		leaf pages.  Verify via orioledb_tbl_structure that the
		index_bridge tree has more than one leaf page, then check
		that a GiST scan spanning the split boundary returns the
		correct rows.  Insert more rows (forcing further splits) and
		re-check scan correctness.
		"""
		node = self.node
		node.start()
		node.safe_psql("CREATE EXTENSION orioledb;")
		node.safe_psql("""
			CREATE TABLE o_test (
				id int primary key,
				p point
			) USING orioledb;
			CREATE INDEX o_test_gist ON o_test USING gist (p);
			INSERT INTO o_test
				SELECT i, point(i, i) FROM generate_series(1, 2000) i;
		""")
		# bridge tree must have split (>1 leaf page)
		self.assertGreater(self._bridge_tree_page_count(node), 1)
		# full-range scan returns all rows
		self.assertEqual(2000,
		                 self._gist_scan_count(node, "((0,0),(3000,3000))"))
		# narrow window around a likely split boundary
		self.assertEqual(
		    101, self._gist_scan_count(node, "((950,950),(1050,1050))"))

		# insert more rows -> further splits
		node.safe_psql("""
			INSERT INTO o_test
				SELECT 2000 + i, point(2000 + i, 2000 + i)
				FROM generate_series(1, 2000) i;
		""")
		self.assertEqual(4000,
		                 self._gist_scan_count(node, "((0,0),(5000,5000))"))
		self.assertGreater(self._bridge_tree_page_count(node), 1)
		# scan the newly inserted range
		self.assertEqual(
		    201, self._gist_scan_count(node, "((2050,2050),(2250,2250))"))
		node.stop()

	@unittest.skipIf(not BaseTest.extension_installed("pg_trgm"),
	                 "'pg_trgm' is not installed")
	def test_toast_bridge_gin(self):
		"""
		A GIN trigram bridge index on a toasted text column must
		correctly return matching rows via LIKE and detoast the
		values through the bridge's bitmap heap scan path.
		"""
		node = self.node
		node.start()
		node.safe_psql("CREATE EXTENSION orioledb; CREATE EXTENSION pg_trgm;")
		node.safe_psql("""
			CREATE TABLE o_test (
				id int primary key,
				big text COLLATE "C"
			) USING orioledb;
			INSERT INTO o_test
				SELECT i, repeat('x', 3000) || ':' || i::text
				FROM generate_series(1, 100) i;
			CREATE INDEX o_test_gin ON o_test USING gin (big gin_trgm_ops);
		""")
		# all 100 rows contain 'xxxxx' (from repeat('x', 3000))
		self.assertEqual(
		    100,
		    node.execute("""
		SET enable_seqscan = off;
			SELECT count(*) FROM o_test WHERE big LIKE '%%xxxxx%%';
		""")[0][0])
		# detoast through the bridge: max length = 3000 + ':100' = 3004
		self.assertEqual(
		    3004,
		    node.execute("""
		SET enable_seqscan = off;
			SELECT max(length(big)) FROM o_test WHERE big LIKE '%%xxxxx%%';
		""")[0][0])
		# verify the GIN bridge index is actually used
		plan = node.execute("""
		SET enable_seqscan = off;
			EXPLAIN (COSTS OFF) SELECT count(*) FROM o_test
				WHERE big LIKE '%%xxxxx%%';
		""")
		plan_text = '\n'.join(r[0] for r in plan)
		self.assertIn('Bitmap Index Scan on o_test_gin', plan_text)
		node.stop()

	@unittest.skipIf(not BaseTest.extension_installed("pg_trgm"),
	                 "'pg_trgm' is not installed")
	def test_toast_bridge_gist(self):
		"""
		A GiST trigram bridge index on a toasted text column must
		correctly return matching rows via LIKE and detoast the
		values through the bridge scan path.
		"""
		node = self.node
		node.start()
		node.safe_psql("CREATE EXTENSION orioledb; CREATE EXTENSION pg_trgm;")
		node.safe_psql("""
			CREATE TABLE o_test (
				id int primary key,
				big text COLLATE "C"
			) USING orioledb;
			INSERT INTO o_test
				SELECT i, repeat('x', 3000) || ':' || i::text
				FROM generate_series(1, 100) i;
			CREATE INDEX o_test_gist ON o_test USING gist (big gist_trgm_ops);
		""")
		self.assertEqual(
		    100,
		    node.execute("""
		SET enable_seqscan = off;
			SELECT count(*) FROM o_test WHERE big LIKE '%%xxxxx%%';
		""")[0][0])
		self.assertEqual(
		    3004,
		    node.execute("""
		SET enable_seqscan = off;
			SELECT max(length(big)) FROM o_test WHERE big LIKE '%%xxxxx%%';
		""")[0][0])
		plan = node.execute("""
		SET enable_seqscan = off;
			EXPLAIN (COSTS OFF) SELECT count(*) FROM o_test
				WHERE big LIKE '%%xxxxx%%';
		""")
		plan_text = '\n'.join(r[0] for r in plan)
		self.assertIn('o_test_gist', plan_text)
		node.stop()

	@unittest.skipIf(not BaseTest.extension_installed("pg_trgm"),
	                 "'pg_trgm' is not installed")
	def test_toast_bridge_crash_recovery(self):
		"""
		Crash recovery of a table that has both a TOAST tree and a
		bridged GIN index on a toasted column.  After creating the
		table, inserting toasted data, and building the GIN bridge
		(heap rewrite + bridge creation), crash before checkpoint.
		Recovery must replay the bridge creation meta-unlock so that
		both the toast tree and bridge index are rebuilt — LIKE
		queries and detoast must work after restart.
		"""
		node = self.node
		node.start()
		node.safe_psql("CREATE EXTENSION orioledb; CREATE EXTENSION pg_trgm;")
		node.safe_psql("""
			CREATE TABLE o_test (
				id int primary key,
				big text COLLATE "C"
			) USING orioledb;
			INSERT INTO o_test
				SELECT i, repeat('x', 3000) || ':' || i::text
				FROM generate_series(1, 100) i;
		""")
		# checkpoint the base data, then add the bridge index
		node.safe_psql("CHECKPOINT;")
		node.safe_psql(
		    "CREATE INDEX o_test_gin ON o_test USING gin (big gin_trgm_ops);")
		# insert a few more rows after the bridge is built
		node.safe_psql("""
			INSERT INTO o_test
				SELECT 100 + i, repeat('x', 3000) || ':' || (100 + i)::text
				FROM generate_series(1, 50) i;
		""")
		# crash before checkpoint of the bridge creation / new inserts
		node.stop(['-m', 'immediate'])
		node.start()

		self.assertTrue(self._idx_exists(node, 'o_test_gin'))
		self.assertEqual(150,
		                 node.execute("SELECT count(*) FROM o_test;")[0][0])
		self.assertEqual(
		    150,
		    node.execute("""
		SET enable_seqscan = off;
			SELECT count(*) FROM o_test WHERE big LIKE '%%xxxxx%%';
		""")[0][0])
		# max length: id=100 -> ':100' (4 chars) + 3000 = 3004;
		# id=150 -> ':150' (4 chars) + 3000 = 3004
		self.assertEqual(
		    3004,
		    node.execute("""
		SET enable_seqscan = off;
			SELECT max(length(big)) FROM o_test WHERE big LIKE '%%xxxxx%%';
		""")[0][0])
		node.stop()

	def _stale_matches(self, con, scan="bitmap"):
		"""Which queries row 1 comes back from, through the index."""
		con.execute("SET enable_seqscan = off;")
		con.execute("SET enable_indexscan = %s;" %
		            ("on" if scan == "index" else "off"))
		con.execute("SET enable_bitmapscan = %s;" %
		            ("on" if scan == "bitmap" else "off"))
		found = set()
		for name, cond in STALE_QUERIES.items():
			rows = con.execute("SELECT id, %s FROM o_test WHERE %s;" %
			                   (cond, cond))
			# A row the index returns has to satisfy its own predicate
			for row in rows:
				self.assertTrue(
				    row[1], "%s returned row %s, which does not match it" %
				    (name, row[0]))
			if rows:
				found.add(name)
		return found

	def test_bridge_stale_entry_own_update(self):
		node = self.node
		node.start()
		node.safe_psql(STALE_SETUP)
		with node.connect() as con:
			self.assertEqual(self._stale_matches(con), STALE_BEFORE)
			con.execute(STALE_UPDATE)
			self.assertEqual(self._stale_matches(con), STALE_AFTER)
			con.rollback()
			self.assertEqual(self._stale_matches(con), STALE_BEFORE)
		node.stop()

	def test_bridge_stale_entry_committed_update(self):
		node = self.node
		node.start()
		node.safe_psql(STALE_SETUP)
		node.safe_psql(STALE_UPDATE)
		with node.connect() as con:
			self.assertEqual(self._stale_matches(con), STALE_AFTER)
		node.stop()

	def test_bridge_stale_entry_concurrent_reader(self):
		node = self.node
		node.start()
		node.safe_psql(STALE_SETUP)
		writer = node.connect()
		reader = node.connect()
		rr = node.connect()
		try:
			rr.execute("BEGIN ISOLATION LEVEL REPEATABLE READ;")
			self.assertEqual(self._stale_matches(rr), STALE_BEFORE)

			# An open reader of the bridged indexes must not block the
			# update: o_tbl_update() used to take AccessExclusiveLock on
			# every index just to read its definition
			writer.execute("SET lock_timeout = '10s';")
			writer.execute(STALE_UPDATE)
			# The update is in progress: everybody else still sees the row
			# as it was, through its old entries only
			self.assertEqual(self._stale_matches(reader), STALE_BEFORE)
			reader.commit()
			self.assertEqual(self._stale_matches(rr), STALE_BEFORE)

			writer.commit()
			self.assertEqual(self._stale_matches(reader), STALE_AFTER)
			reader.commit()
			# A snapshot from before the commit keeps the old version
			self.assertEqual(self._stale_matches(rr), STALE_BEFORE)
			rr.commit()
			self.assertEqual(self._stale_matches(rr), STALE_AFTER)
		finally:
			writer.close()
			reader.close()
			rr.close()
		node.stop()

	def test_bridge_stale_entry_index_scan(self):
		"""The same through orioledb_index_fetch_tuple(): an index scan of a
		bridged btree, whose matches need no recheck either."""
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE o_test (id bigint PRIMARY KEY, val int)
				USING orioledb;
			CREATE INDEX o_test_val ON o_test (val)
				WITH (orioledb_index = false);
			INSERT INTO o_test VALUES (1, 10);
		""")

		def found(con):
			con.execute("SET enable_seqscan = off;")
			con.execute("SET enable_bitmapscan = off;")
			result = set()
			for val in (10, 20):
				rows = con.execute(
				    "SELECT id, val FROM o_test WHERE val = %d;" % val)
				for row in rows:
					self.assertEqual(
					    row[1], val, "val = %d returned row %s with val %s" %
					    (val, row[0], row[1]))
				if rows:
					result.add(val)
			return result

		with node.connect() as con:
			plan = "\n".join(r[0] for r in con.execute(
			    "SET enable_seqscan = off; SET enable_bitmapscan = off;"
			    "EXPLAIN (COSTS OFF) SELECT * FROM o_test WHERE val = 10;"))
			self.assertIn("o_test_val", plan)
			self.assertEqual(found(con), {10})
			con.execute("UPDATE o_test SET val = 20 WHERE id = 1;")
			self.assertEqual(found(con), {20})
			con.rollback()
			self.assertEqual(found(con), {10})
		node.stop()

	def test_bridge_stale_entry_lossy_bitmap(self):
		"""The same when the bitmap goes lossy and every bridge entry of a
		page is looked at."""
		node = self.node
		node.start()
		node.safe_psql(STALE_SETUP)
		node.safe_psql("""
			INSERT INTO o_test
				SELECT g, to_tsvector('simple', 'invoice'), ARRAY['old']
				FROM generate_series(2, 300000) g;
		""")
		with node.connect() as con:
			# Bridge ctids wrap every MaxHeapTuplesPerPage (291) offsets,
			# so 300000 rows span 1031 blocks.  At work_mem = 64kB the
			# TID bitmap holds at most 65536 / (sizeof(PagetableEntry) +
			# 2 * sizeof(Pointer)) = 1024 exact pages, so 1031 > 1024
			# forces lossy mode.  The margin is only 7 entries.
			con.execute("SET work_mem = '64kB';")
			con.execute("SET enable_seqscan = off;")
			con.execute(STALE_UPDATE)
			for cond, expected in ((STALE_QUERIES["terms_old"],
			                        299999), (STALE_QUERIES["terms_new"], 1),
			                       (STALE_QUERIES["tags_old"], 299999)):
				self.assertEqual(
				    con.execute("SELECT count(*), count(*) FILTER "
				                "(WHERE %s) FROM o_test WHERE %s;" %
				                (cond, cond))[0], (expected, expected), cond)
			con.rollback()
			con.execute("SET enable_seqscan = off;")
			self.assertEqual(
			    con.execute("SELECT count(*) FROM o_test WHERE %s;" %
			                STALE_QUERIES["terms_new"])[0][0], 0)
		node.stop()

	def test_bridge_stale_entry_primary_key_change(self):
		"""
		An update of the primary key alone keeps the row's bridge ctid and
		points its bridge entry at the new key.  A snapshot from before the
		update has to get the old key from the bridge, the one its version
		of the row has: the bridge is read with the query's snapshot, not
		only the primary index.
		"""
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE o_test (id bigint PRIMARY KEY, terms tsvector)
				USING orioledb;
			CREATE INDEX o_test_terms ON o_test USING gin (terms);
			INSERT INTO o_test VALUES (1, to_tsvector('simple', 'invoice'));
		""")
		query = ("SELECT id FROM o_test "
		         "WHERE terms @@ to_tsquery('simple', 'invoice');")
		rr = node.connect()
		try:
			rr.execute("BEGIN ISOLATION LEVEL REPEATABLE READ;")
			rr.execute("SET enable_seqscan = off;")
			self.assertEqual(rr.execute(query), [(1, )])
			node.safe_psql("UPDATE o_test SET id = 2 WHERE id = 1;")
			self.assertEqual(rr.execute(query), [(1, )])
			rr.commit()
			rr.execute("SET enable_seqscan = off;")
			self.assertEqual(rr.execute(query), [(2, )])
		finally:
			rr.close()
		node.stop()

	def _bridge_rr_setup(self, node):
		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE o_test (id int PRIMARY KEY, terms tsvector)
				USING orioledb;
			CREATE INDEX o_test_terms ON o_test USING gin (terms);
			INSERT INTO o_test
				SELECT g, to_tsvector('simple', 'w' || g)
				FROM generate_series(1, 200) g;
		""")
		rr = node.connect()
		rr.execute("BEGIN ISOLATION LEVEL REPEATABLE READ;")
		rr.execute("SET enable_seqscan = off;")
		return rr

	def _bridge_rr_count(self, con, words):
		return con.execute(
		    "SELECT count(*) FROM o_test WHERE terms @@ to_tsquery("
		    "'simple', '%s');" % " | ".join(words))[0][0]

	def test_bridge_stale_entry_deleted_row_old_snapshot(self):
		"""
		A delete removes the row's bridge entry.  A snapshot from before the
		delete still sees the row, so it has to still see the entry: a
		bridge read that skips deleted entries regardless of the snapshot
		lost the row.
		"""
		node = self.node
		node.start()
		rr = self._bridge_rr_setup(node)
		try:
			self.assertEqual(self._bridge_rr_count(rr, ["w7", "w150"]), 2)
			node.safe_psql("DELETE FROM o_test WHERE id <= 100;")
			self.assertEqual(self._bridge_rr_count(rr, ["w7", "w150"]), 2)
			rr.commit()
			rr.execute("SET enable_seqscan = off;")
			self.assertEqual(self._bridge_rr_count(rr, ["w7", "w150"]), 1)
		finally:
			rr.close()
		node.stop()

	def test_bridge_vacuum_keeps_entries_of_old_snapshot(self):
		"""
		VACUUM removes a dead bridge entry together with the bridged
		indexes' entries for its ctid, and lets the ctid be reused.  None of
		that has undo, so it must wait until no snapshot can see the row: a
		delete that is merely finished is not old enough.
		"""
		node = self.node
		node.start()
		rr = self._bridge_rr_setup(node)
		try:
			self.assertEqual(self._bridge_rr_count(rr, ["w7", "w150"]), 2)
			node.safe_psql("DELETE FROM o_test WHERE id <= 100;")
			node.safe_psql("VACUUM o_test;")
			# New rows, which may take the ctids of the deleted ones
			node.safe_psql("""
				INSERT INTO o_test
					SELECT g, to_tsvector('simple', 'n' || g)
					FROM generate_series(1001, 1100) g;
			""")
			self.assertEqual(self._bridge_rr_count(rr, ["w7", "w50", "w150"]),
			                 3)
			self.assertEqual(self._bridge_rr_count(rr, ["n1007"]), 0)
			rr.commit()

			# Once the old snapshot is gone, VACUUM does remove them
			node.safe_psql("VACUUM o_test;")
			with node.connect() as con:
				con.execute("SET enable_seqscan = off;")
				self.assertEqual(
				    self._bridge_rr_count(con, ["w7", "w150", "n1007"]), 2)
		finally:
			rr.close()
		node.stop()

	def _bridge_unique_case(self, first, finish, expect_error):
		"""
		One transaction changes the row holding val = 10 and stays open;
		another inserts val = 10 through a unique bridged index.  The insert
		has to wait for the first transaction and then fail or succeed by
		how it finished -- not decide early, and never let a duplicate in.
		"""
		node = self.node
		node.safe_psql("""
			DROP TABLE IF EXISTS o_uniq;
			CREATE TABLE o_uniq (id int PRIMARY KEY, val int, note text)
				USING orioledb;
			CREATE UNIQUE INDEX o_uniq_val ON o_uniq (val)
				WITH (orioledb_index = false);
			INSERT INTO o_uniq VALUES (1, 10, 'a');
		""")
		con1 = node.connect()
		con2 = node.connect()
		try:
			con1.execute(first)
			con2.execute("SET lock_timeout = '30s';")
			t = ThreadQueryExecutor(
			    con2, "INSERT INTO o_uniq VALUES (100, 10, 'b');")
			t.start()
			time.sleep(1)
			self.assertTrue(t.is_alive(),
			                "the insert did not wait for %r" % first)
			if finish == "commit":
				con1.commit()
			else:
				con1.rollback()
			if expect_error:
				with self.assertRaises(Exception) as e:
					t.join()
				self.assertIn("duplicate key", str(e.exception))
				con2.rollback()
			else:
				t.join()
				con2.commit()
		finally:
			con1.close()
			con2.close()
		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_uniq WHERE val = 10;")[0][0],
		    1)

	def test_bridge_unique_waits_for_running_writer(self):
		node = self.node
		node.start()
		node.safe_psql("CREATE EXTENSION IF NOT EXISTS orioledb;")
		update = "UPDATE o_uniq SET val = 20 WHERE id = 1;"
		delete = "DELETE FROM o_uniq WHERE id = 1;"
		insert = "INSERT INTO o_uniq VALUES (2, 10, 'c');"
		self._bridge_unique_case(update, "rollback", True)
		self._bridge_unique_case(update, "commit", False)
		self._bridge_unique_case(delete, "rollback", True)
		self._bridge_unique_case(delete, "commit", False)
		# Another transaction inserting the same value: was an error right
		# away, even if that transaction then rolled back
		node.safe_psql("""
			DROP TABLE IF EXISTS o_uniq;
			CREATE TABLE o_uniq (id int PRIMARY KEY, val int, note text)
				USING orioledb;
			CREATE UNIQUE INDEX o_uniq_val ON o_uniq (val)
				WITH (orioledb_index = false);
		""")
		for finish, expect_error in (("rollback", False), ("commit", True)):
			node.safe_psql("TRUNCATE o_uniq;")
			con1 = node.connect()
			con2 = node.connect()
			try:
				con1.execute(insert)
				t = ThreadQueryExecutor(
				    con2, "INSERT INTO o_uniq VALUES (100, 10, 'b');")
				t.start()
				time.sleep(1)
				self.assertTrue(t.is_alive(), "did not wait for an insert")
				con1.commit() if finish == "commit" else con1.rollback()
				if expect_error:
					with self.assertRaises(Exception) as e:
						t.join()
					self.assertIn("duplicate key", str(e.exception))
					con2.rollback()
				else:
					t.join()
					con2.commit()
			finally:
				con1.close()
				con2.close()
			self.assertEqual(
			    node.execute("SELECT count(*) FROM o_uniq "
			                 "WHERE val = 10;")[0][0], 1)
		node.stop()

	def test_bridge_unique_own_and_unrelated_changes(self):
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE o_uniq (id int PRIMARY KEY, val int, note text)
				USING orioledb;
			CREATE UNIQUE INDEX o_uniq_val ON o_uniq (val)
				WITH (orioledb_index = false);
			INSERT INTO o_uniq VALUES (1, 10, 'a');
		""")
		with node.connect() as con:
			# Our own change of the entry is no reason to wait
			con.execute("UPDATE o_uniq SET val = 20 WHERE id = 1;")
			con.execute("INSERT INTO o_uniq VALUES (2, 10, 'b');")
			con.commit()
		self.assertEqual(
		    node.execute("SELECT id, val FROM o_uniq ORDER BY id;"), [(1, 20),
		                                                              (2, 10)])

		# A running update that keeps the value conflicts either way
		con1 = node.connect()
		try:
			con1.execute("UPDATE o_uniq SET note = 'x' WHERE id = 2;")
			with self.assertRaises(Exception) as e:
				node.safe_psql("SET lock_timeout = '30s'; "
				               "INSERT INTO o_uniq VALUES (3, 10, 'c');")
			self.assertIn("duplicate key", str(e.exception))
			con1.commit()
		finally:
			con1.close()
		self.assertEqual(
		    node.execute("SELECT count(*) FROM o_uniq WHERE val = 10;")[0][0],
		    1)
		node.stop()

	def test_bridging_switch_waits_for_writers(self):
		"""
		Switching index bridging rewrites the table.  ALTER TABLE SET and
		RESET and CREATE INDEX CONCURRENTLY hold a lock that lets the writers
		in.
		"""
		node = self.node
		node.start()
		node.safe_psql("CREATE EXTENSION IF NOT EXISTS orioledb;")
		cases = (("", "ALTER TABLE o_test SET (index_bridging)"),
		         ("WITH (index_bridging)",
		          "ALTER TABLE o_test RESET (index_bridging)"),
		         ("", "CREATE INDEX CONCURRENTLY o_test_tags ON o_test "
		          "USING gin (tags)"))
		for options, ddl in cases:
			for finish in ("commit", "rollback"):
				node.safe_psql(f"""
					DROP TABLE IF EXISTS o_test;
					CREATE TABLE o_test (
						id int PRIMARY KEY,
						tags int[]
					) USING orioledb {options};
					INSERT INTO o_test
						SELECT g, ARRAY[g] FROM generate_series(1, 100) g;
				""")
				writer = node.connect()
				writer.execute("INSERT INTO o_test VALUES (101, ARRAY[101])")
				ddl_con = node.connect(autocommit=True)
				pid = ddl_con.execute("SELECT pg_backend_pid()")[0][0]
				t = ThreadQueryExecutor(ddl_con, ddl)
				t.start()
				for _ in range(600):
					if node.execute(
					    "SELECT count(*) FROM pg_locks "
					    f"WHERE pid = {pid} AND NOT granted")[0][0]:
						break
					time.sleep(0.1)
				else:
					self.fail(f"{ddl} does not wait for a lock")
				writer.execute("INSERT INTO o_test VALUES (102, ARRAY[102])")
				writer.commit() if finish == "commit" else writer.rollback()
				t.join()
				writer.close()
				ddl_con.close()
				expected = [(101, ), (102, )] if finish == "commit" else []
				self.assertEqual(
				    node.execute(
				        "SELECT id FROM o_test WHERE id > 100 ORDER BY id"),
				    expected, f"{ddl}, {finish}")
				if ddl.startswith("CREATE"):
					with node.connect() as con:
						con.execute("SET enable_seqscan = off")
						query = ("SELECT id FROM o_test "
						         "WHERE tags && ARRAY[101, 102]")
						plan = con.execute(f"EXPLAIN (COSTS OFF) {query}")
						self.assertIn("o_test_tags",
						              " ".join(row[0] for row in plan))
						self.assertEqual(sorted(con.execute(query)), expected)
		node.stop()

	def test_bridge_btree_entry_follows_ctid(self):
		"""
		A bridged btree index has one entry for each bridge ctid of a row,
		whichever index's column has given the row that ctid.
		"""
		node = self.node
		node.start()
		node.safe_psql("""
			CREATE EXTENSION IF NOT EXISTS orioledb;
			CREATE TABLE o_test (
				id int PRIMARY KEY,
				a int,
				b int,
				note text COLLATE "C"
			) USING orioledb;
			CREATE INDEX o_test_a ON o_test (a)
				WITH (orioledb_index = false);
			CREATE UNIQUE INDEX o_test_b ON o_test (b)
				WITH (orioledb_index = false);
			INSERT INTO o_test VALUES (1, 10, 100, 'x'), (2, 20, 200, 'y');
		""")

		def index_ids(index, cond):
			with node.connect() as con:
				con.execute("SET enable_seqscan = off")
				con.execute("SET enable_bitmapscan = off")
				query = f"SELECT id FROM o_test WHERE {cond}"
				plan = con.execute(f"EXPLAIN (COSTS OFF) {query}")
				self.assertIn(f"Index Scan using {index}", plan[0][0])
				return [row[0] for row in con.execute(query)]

		# A new ctid, though b is the same
		node.safe_psql("UPDATE o_test SET a = 11 WHERE id = 1;")
		self.assertEqual(index_ids("o_test_b", "b = 100"), [1])
		# The same ctid, though the columns are assigned
		node.safe_psql("UPDATE o_test SET b = b WHERE id = 2;")
		node.safe_psql("UPDATE o_test SET a = a WHERE id = 2;")
		self.assertEqual(index_ids("o_test_b", "b = 200"), [2])
		self.assertEqual(index_ids("o_test_a", "a = 20"), [2])
		node.stop()
