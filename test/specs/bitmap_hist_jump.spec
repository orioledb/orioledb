# A bitmap scan that jumps across many leaves under an old snapshot, after
# another session has split, filled and emptied those leaves, must see the
# rows of its snapshot.  Covers int4 and ctid primary keys.

setup
{
	CREATE EXTENSION IF NOT EXISTS orioledb;
	CREATE TABLE o_bmhj_i4 (id int4 PRIMARY KEY, k int4, v text) USING orioledb;
	CREATE TABLE o_bmhj_np (id int4, k int4, v text) USING orioledb;
	INSERT INTO o_bmhj_i4 SELECT 2 * i, 2 * i, repeat('x', 40)
		FROM generate_series(0, 9999) i;
	INSERT INTO o_bmhj_np SELECT 2 * i, 2 * i, repeat('x', 40)
		FROM generate_series(0, 9999) i;
	CREATE INDEX ON o_bmhj_i4 ((k % 100));
	CREATE INDEX ON o_bmhj_np ((k % 100));
}

teardown
{
	DROP TABLE o_bmhj_i4, o_bmhj_np;
}

session "s1"
step "s1_begin" { BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ; }
step "s1_bitmap"
{
	SET enable_seqscan = off;
	SET enable_indexscan = off;
	SELECT 'i4' t, count(*), sum(k), count(*) FILTER (WHERE v <> repeat('x', 40)) changed
		FROM o_bmhj_i4 WHERE (k % 100) IN (6, 7)
	UNION ALL
	SELECT 'np', count(*), sum(k), count(*) FILTER (WHERE v <> repeat('x', 40))
		FROM o_bmhj_np WHERE (k % 100) IN (6, 7);
	RESET enable_seqscan;
	RESET enable_indexscan;
}
step "s1_seq"
{
	SET enable_bitmapscan = off;
	SET enable_indexscan = off;
	SELECT 'i4' t, count(*), sum(k), count(*) FILTER (WHERE v <> repeat('x', 40)) changed
		FROM o_bmhj_i4 WHERE (k % 100) IN (6, 7)
	UNION ALL
	SELECT 'np', count(*), sum(k), count(*) FILTER (WHERE v <> repeat('x', 40))
		FROM o_bmhj_np WHERE (k % 100) IN (6, 7);
	RESET enable_bitmapscan;
	RESET enable_indexscan;
}
step "s1_commit" { COMMIT; }

session "s2"
# Odd keys split every leaf; the deletes and updates hit the scanned rows.
step "s2_change"
{
	INSERT INTO o_bmhj_i4 SELECT 2 * i + 1, 2 * i + 1, repeat('y', 40)
		FROM generate_series(0, 9999) i;
	INSERT INTO o_bmhj_np SELECT 2 * i + 1, 2 * i + 1, repeat('y', 40)
		FROM generate_series(0, 9999) i;
	DELETE FROM o_bmhj_i4 WHERE (k % 100) = 6 AND k < 10000;
	DELETE FROM o_bmhj_np WHERE (k % 100) = 6 AND k < 10000;
	UPDATE o_bmhj_i4 SET v = 'u' WHERE (k % 100) = 6;
	UPDATE o_bmhj_np SET v = 'u' WHERE (k % 100) = 6;
}

permutation "s1_begin" "s1_bitmap" "s2_change" "s1_bitmap" "s1_seq" "s1_commit" "s1_bitmap" "s1_seq"
