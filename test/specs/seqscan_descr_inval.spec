# A seq scan must not keep a pointer to its table's descriptor across rows.
# A relcache invalidation unpins the descriptor, so it might get freed while
# a cursor still scans the table.

setup
{
	CREATE EXTENSION IF NOT EXISTS orioledb;
	CREATE TABLE o_seqscan_descr (
		id int4 NOT NULL,
		val text NOT NULL,
		num int4 NOT NULL,
		PRIMARY KEY (id)
	) USING orioledb;
	INSERT INTO o_seqscan_descr
		SELECT i, 'val' || i, i FROM generate_series(1, 10) i;

	CREATE TABLE o_seqscan_descr_other (
		a text NOT NULL,
		b text,
		c text,
		d text,
		PRIMARY KEY (a)
	) USING orioledb;
	INSERT INTO o_seqscan_descr_other
		SELECT 'a' || i, 'b', 'c', 'd' FROM generate_series(1, 10) i;
}

teardown
{
	DROP TABLE o_seqscan_descr;
	DROP TABLE o_seqscan_descr_other;
}

session "s1"
step "s1_begin" { BEGIN; }
step "s1_declare" { DECLARE c CURSOR FOR SELECT * FROM o_seqscan_descr; }
step "s1_fetch" { FETCH 3 FROM c; }

# Accepts the invalidation and builds the descriptor of another table, which
# may take the memory of the freed one.
step "s1_other" { SELECT count(*) FROM o_seqscan_descr_other; }
step "s1_commit" { COMMIT; }

session "s2"

# ShareLock does not conflict with the lock the cursor holds.
step "s2_index" { CREATE INDEX o_seqscan_descr_num_idx ON o_seqscan_descr (num); }

permutation "s1_begin" "s1_declare" "s1_fetch" "s2_index" "s1_other" "s1_fetch" "s1_commit"
