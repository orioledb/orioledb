#!/usr/bin/env python3
# coding: utf-8

from .base_test import BaseTest
from .base_test import ThreadQueryExecutor
from .base_test import wait_checkpointer_stopevent

ROWS = 2000
FIRST = 500
LAST = 1100


class RecoveryItemRollbackTest(BaseTest):

	def test_item_rollback_locator_reuse(self):
		"""
		Replay re-applies records the page already carries, which is the only
		path that reaches the item rollback: a CHECKPOINT taken while the
		transaction is still open writes its in-progress versions into the
		image, and after an immediate stop those same UPDATE records are
		replayed on top of them.  The callback then sees a version at least as
		new as the incoming one, rolls the item back -- which resizes it --
		and retries.  The retry must not reuse the locator the rollback made
		stale, or the next resize shifts the wrong range of the page.

		The updates change the item's size in both directions on purpose: a
		rollback that does not change the size cannot expose the stale
		locator.
		"""
		node = self.node
		node.start()
		node.safe_psql("CREATE EXTENSION IF NOT EXISTS orioledb;")
		node.safe_psql("""
			CREATE TABLE o_test_item_rollback (
				id int PRIMARY KEY,
				v text
			) USING orioledb;
		""")
		node.safe_psql("""
			INSERT INTO o_test_item_rollback
				SELECT i, repeat('x', 40) FROM generate_series(1, 60) i;
		""")
		node.safe_psql("CHECKPOINT;")

		with node.connect() as con:
			with node.connect() as con2:
				con.execute("""
					UPDATE o_test_item_rollback SET v = repeat('L', 900)
						WHERE id = 7;
				""")
				con.execute("""
					UPDATE o_test_item_rollback SET v = 'short' WHERE id = 7;
				""")
				con.execute("""
					UPDATE o_test_item_rollback SET v = repeat('M', 300)
						WHERE id = 7;
				""")
				# the image now holds the in-progress versions, while replay
				# still starts before the records that made them
				con2.execute("CHECKPOINT;")
				con2.commit()
				con.commit()

		node.stop(['-m', 'immediate'])
		node.start()

		self.assertEqual(
		    [(60, )],
		    node.execute("SELECT count(*) FROM o_test_item_rollback;"))
		self.assertEqual([(7, 300)],
		                 node.execute("""
							SELECT id, length(v) FROM o_test_item_rollback
								WHERE length(v) <> 40 ORDER BY id;
						 """))
		self.assertEqual([],
		                 node.execute("""
			SELECT g.id FROM generate_series(1, 60) g(id)
				WHERE NOT EXISTS (SELECT 1 FROM o_test_item_rollback t
									WHERE t.id = g.id);
		"""))
		node.stop()

	def start_room_node(self):
		node = self.node
		node.append_conf(
		    'postgresql.conf', """
			checkpoint_timeout = 1d
			max_wal_size = 8GB
			autovacuum = off
			orioledb.enable_stopevents = true
		""")
		node.start()
		node.safe_psql(f"""
			CREATE EXTENSION orioledb;
			CREATE TABLE o_test (
				id bigint PRIMARY KEY,
				key bigint NOT NULL,
				val text NOT NULL
			) USING orioledb;
			CREATE INDEX o_test_ix ON o_test (key);
			INSERT INTO o_test
				SELECT i * 10, i * 10, repeat('x', 200)
				FROM generate_series(1, {ROWS}) i;
		""")
		return node

	def room_contents(self, node):
		pk = node.execute("""
			SET enable_indexscan = off;
			SET enable_bitmapscan = off;
			SELECT id, key, val FROM o_test ORDER BY id;
		""")
		ix = node.execute("""
			SET enable_seqscan = off;
			SET enable_bitmapscan = off;
			SELECT id, key, val FROM o_test WHERE key > 0 ORDER BY key;
		""")
		return pk, ix

	def crash_and_check(self, node, shorten, fill):
		"""
		Runs 'shorten' and then 'fill' while a checkpoint is held before the
		table, so that replay starts before both and meets their result.
		"""
		con1 = node.connect()
		con2 = node.connect(autocommit=True)

		con2.execute("""
			SELECT pg_stopevent_set('checkpoint_step',
				'$.treeName == "o_test_pkey" || $.treeName == "o_test_ix"');
		""")
		t1 = ThreadQueryExecutor(con1, "CHECKPOINT;")
		t1.start()
		wait_checkpointer_stopevent(node)

		for query in shorten:
			con2.execute(query)
		# Page splits shrink the items of the rows shortened above.
		for query in fill:
			con2.execute(query)
		expected = self.room_contents(node)

		con2.execute("SELECT pg_stopevent_reset('checkpoint_step');")
		t1.join()
		con1.close()
		con2.close()

		node.stop(['-m', 'immediate'])
		node.start()

		self.assertEqual(self.room_contents(node), expected)
		self.assertTrue(
		    node.execute("SELECT orioledb_tbl_check('o_test'::regclass);")[0]
		    [0])
		node.stop()

	def test_update_made_row_shorter(self):
		node = self.start_room_node()
		self.crash_and_check(node, [
		    f"""
				UPDATE o_test SET val = repeat('y', 200)
				WHERE id BETWEEN {FIRST * 10} AND {LAST * 10};
			""", f"""
				UPDATE o_test SET val = 'z'
				WHERE id BETWEEN {FIRST * 10} AND {LAST * 10};
			"""
		], [
		    f"""
				INSERT INTO o_test
					SELECT i * 10 + 5, i * 10 + 5, repeat('f', 200)
					FROM generate_series({FIRST}, {LAST}) i;
			"""
		])

	def test_update_made_row_shorter_full_pages(self):
		node = self.start_room_node()
		# Short rows leave the pages no free space to grow an item in.
		self.crash_and_check(node, [
		    f"""
				UPDATE o_test SET val = repeat('y', 200)
				WHERE id BETWEEN {FIRST * 10} AND {LAST * 10};
			""", f"""
				UPDATE o_test SET val = 'z'
				WHERE id BETWEEN {FIRST * 10} AND {LAST * 10};
			"""
		], [
		    f"""
				INSERT INTO o_test
					SELECT i * 10 + j, i * 10 + j, 'f'
					FROM generate_series({FIRST}, {LAST}) i,
						 generate_series(1, 9) j;
			"""
		])

	def test_own_update_made_row_shorter(self):
		node = self.start_room_node()
		# Replay of the first update meets the second one of its own
		# transaction.
		self.crash_and_check(node, [
		    f"""
				BEGIN;
				UPDATE o_test SET val = repeat('y', 200)
				WHERE id BETWEEN {FIRST * 10} AND {LAST * 10};
				UPDATE o_test SET val = 'z'
				WHERE id BETWEEN {FIRST * 10} AND {LAST * 10};
				COMMIT;
			"""
		], [
		    f"""
				INSERT INTO o_test
					SELECT i * 10 + j, i * 10 + j, 'f'
					FROM generate_series({FIRST}, {LAST}) i,
						 generate_series(1, 9) j;
			"""
		])

	def test_reinserted_row_is_shorter(self):
		node = self.start_room_node()
		# Replay of a deletion has no pages reserved for a split.
		self.crash_and_check(node, [
		    f"""
				DELETE FROM o_test
				WHERE id BETWEEN {FIRST * 10} AND {LAST * 10};
			""", f"""
				INSERT INTO o_test
					SELECT i * 10, i * 10, 'z'
					FROM generate_series({FIRST}, {LAST}) i;
			"""
		], [
		    f"""
				INSERT INTO o_test
					SELECT i * 10 + j, i * 10 + j, 'f'
					FROM generate_series({FIRST}, {LAST}) i,
						 generate_series(1, 9) j;
			"""
		])
