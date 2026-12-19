#!/usr/bin/env python3
# coding: utf-8

import unittest

from .base_test import BaseTest, ThreadQueryExecutor

# The sweep's range of update counts, split into chunks run at once on their
# own connections and tables.  Each chunk starts on the count the previous one
# ends on, so every (count, pad) pair still follows another iteration's
# rollback, as in a single sweep.
SWEEP_CHUNKS = [(405, 417), (417, 429), (429, 440), (440, 450)]


class WalSavepointBufferTest(BaseTest):

	def test_rollback_to_savepoint_at_buffer_end(self):
		"""
		A ROLLBACK TO SAVEPOINT whose record lands in the last bytes of the
		local WAL buffer must not overrun it.

		The record is written after add_xid_wal_record_if_needed(), so the
		buffer has to have room for both.  Only the last sizeof(WALRecXid)
		bytes of the 8192-byte buffer expose a miscount, and the rollback
		record itself flushes the buffer, so the offset it sees is exactly
		what has been written since the previous rollback.  Sweeping the
		number and size of the intervening updates walks that total across
		the end of the buffer; an assert build aborts on the offending
		iteration.
		"""
		node = self.node
		node.start()
		node.safe_psql('postgres', "CREATE EXTENSION IF NOT EXISTS orioledb;")
		for i in range(len(SWEEP_CHUNKS)):
			node.safe_psql(
			    'postgres', f"""
				CREATE TABLE wal_sp{i} (id int PRIMARY KEY, v text)
					USING orioledb;
				INSERT INTO wal_sp{i}
					SELECT g, 'x' FROM generate_series(1, 500) g;
			""")
		cons = [node.connect() for _ in SWEEP_CHUNKS]
		threads = []
		for i, (first, last) in enumerate(SWEEP_CHUNKS):
			threads.append(
			    ThreadQueryExecutor(
			        cons[i], f"""
				DO $$
				DECLARE
					n int;
					pad int;
					k int;
				BEGIN
					FOR n IN {first}..{last} LOOP
						FOR pad IN 1..70 LOOP
							BEGIN
								FOR k IN 1..n LOOP
									UPDATE wal_sp{i} SET v = 'a' WHERE id = k;
								END LOOP;
								UPDATE wal_sp{i} SET v = repeat('b', pad)
									WHERE id = 1;
								RAISE EXCEPTION 'rollback to savepoint';
							EXCEPTION WHEN OTHERS THEN
								NULL;
							END;
						END LOOP;
					END LOOP;
				END $$;
			"""))
			threads[-1].start()
		for i, t in enumerate(threads):
			t.join()
			cons[i].commit()
			cons[i].close()
		for i in range(len(SWEEP_CHUNKS)):
			self.assertEqual(
			    500,
			    int(
			        node.execute('postgres',
			                     f"SELECT count(*) FROM wal_sp{i}")[0][0]))
		node.stop()
