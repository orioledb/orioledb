setup
{
	CREATE EXTENSION IF NOT EXISTS orioledb;

	CREATE TABLE o_hwlock (
		id int PRIMARY KEY,
		v int
	) USING orioledb;

	/*
	 * Keys 211 and 9660 used to produce the same 32-bit tuple hash
	 * (0x86c292eb), and so shared a single LOCKTAG_TUPLE heavyweight lock
	 * tag.  The tag now carries a 4-byte key itself.
	 */
	INSERT INTO o_hwlock VALUES (1, 1), (211, 1), (9660, 1);

	CREATE TABLE o_hwlock8 (
		id bigint PRIMARY KEY,
		v int
	) USING orioledb;
	INSERT INTO o_hwlock8 VALUES (5000000000000, 1), (1125899906842624, 1);

	CREATE TABLE o_hwlock_coll (
		id bigint PRIMARY KEY,
		v int
	) USING orioledb;
	/*
	 * These three int8 keys are above 2^47, so they all go through the
	 * 47-bit hash path.  Their hash_bytes_extended(..., 1) values collide
	 * in the low 47 bits (0x26533263fd90), giving them the same
	 * LOCKTAG_TUPLE tag.  The second hash of the key, the fingerprint,
	 * differs for each of them.  We found the first two keys by brute
	 * force and the third key by inverting the hash.
	 */
	INSERT INTO o_hwlock_coll VALUES (140737490556223, 1), (140737501603420, 1),
		(5009843833748587936, 1);
}

teardown
{
	DROP TABLE o_hwlock;
	DROP TABLE o_hwlock8;
	DROP TABLE o_hwlock_coll;
}

session s1
step "begin_1" { BEGIN; }
step "ks_1_1" { SELECT id FROM o_hwlock WHERE id = 1 FOR KEY SHARE; }
step "ks_1_211" { SELECT id FROM o_hwlock WHERE id = 211 FOR KEY SHARE; }
step "ks_1_9660" { SELECT id FROM o_hwlock WHERE id = 9660 FOR KEY SHARE; }
step "fu_1_211" { SELECT id FROM o_hwlock WHERE id = 211 FOR UPDATE; }
step "ks_1_small8" { SELECT id FROM o_hwlock8 WHERE id = 5000000000000 FOR KEY SHARE; }
step "ks_1_large8" { SELECT id FROM o_hwlock8 WHERE id = 1125899906842624 FOR KEY SHARE; }
step "ks_1_coll_A" { SELECT id FROM o_hwlock_coll WHERE id = 140737490556223 FOR KEY SHARE; }
step "ks_1_coll_B" { SELECT id FROM o_hwlock_coll WHERE id = 140737501603420 FOR KEY SHARE; }
step "ks_1_coll_C" { SELECT id FROM o_hwlock_coll WHERE id = 5009843833748587936 FOR KEY SHARE; }
step "fu_1_coll_A" { SELECT id FROM o_hwlock_coll WHERE id = 140737490556223 FOR UPDATE; }
step "fu_1_coll_B" { SELECT id FROM o_hwlock_coll WHERE id = 140737501603420 FOR UPDATE; }
step "set_dt_long_1" { SET deadlock_timeout = '100s'; }
step "rb_1" { ROLLBACK; }

session s2
step "begin_2" { BEGIN; }
step "ks_2_211" { SELECT id FROM o_hwlock WHERE id = 211 FOR KEY SHARE; }
step "fu_2_9660" { SELECT id FROM o_hwlock WHERE id = 9660 FOR UPDATE; }
step "ks_2_coll_A" { SELECT id FROM o_hwlock_coll WHERE id = 140737490556223 FOR KEY SHARE; }
step "fu_2_coll_A" { SELECT id FROM o_hwlock_coll WHERE id = 140737490556223 FOR UPDATE; }
step "fu_2_coll_B" { SELECT id FROM o_hwlock_coll WHERE id = 140737501603420 FOR UPDATE; }
step "set_dt_short_2" { SET deadlock_timeout = '10ms'; }
step "rb_2" { ROLLBACK; }

session s3
step "begin_3" { BEGIN; }
step "ks_3_9660" { SELECT id FROM o_hwlock WHERE id = 9660 FOR KEY SHARE; }
step "fu_3_1" { SELECT id FROM o_hwlock WHERE id = 1 FOR UPDATE; }
step "fu_3_211" { SELECT id FROM o_hwlock WHERE id = 211 FOR UPDATE; }
step "fu_3_small8" { SELECT id FROM o_hwlock8 WHERE id = 5000000000000 FOR UPDATE; }
step "fu_3_large8" { SELECT id FROM o_hwlock8 WHERE id = 1125899906842624 FOR UPDATE; }
step "set_dt_short_3" { SET deadlock_timeout = '10ms'; }
step "fu_3_coll_A" { SELECT id FROM o_hwlock_coll WHERE id = 140737490556223 FOR UPDATE; }
step "ks_3_coll_B" { SELECT id FROM o_hwlock_coll WHERE id = 140737501603420 FOR KEY SHARE; }
step "fu_3_coll_C" { SELECT id FROM o_hwlock_coll WHERE id = 5009843833748587936 FOR UPDATE; }
step "rb_3" { ROLLBACK; }

session s4
step "begin_4" { BEGIN; }
step "ks_4_211" { SELECT id FROM o_hwlock WHERE id = 211 FOR KEY SHARE; }
step "ks_4_coll_A" { SELECT id FROM o_hwlock_coll WHERE id = 140737490556223 FOR KEY SHARE; }
step "rb_4" { ROLLBACK; }
# The tuple lock id of a waiter: the key itself, with bit 47 set, when the
# key fits 47 bits, else a hash.
step "show_tag" {
	SELECT CASE WHEN tuple & 32768 <> 0
				THEN 'key ' || ((tuple & 32767)::bigint << 32 | (page::bigint & 4294967295))
				ELSE 'hash' END AS tuple_lock_id
	FROM pg_locks WHERE locktype = 'tuple' AND granted;
}
# Holders and queued waiters of tuple locks.
step "show_tuple_locks" {
	SELECT granted, count(*) FROM pg_locks WHERE locktype = 'tuple'
	GROUP BY granted ORDER BY granted;
}

# Scenarios by Pavel Borisov (#1408).  Each waiter that holds no lock on
# its tuple queues on the tuple lock of that tuple.  When unrelated keys
# share the lock tag, a waiter queues behind a session it holds a row lock
# for, and the two deadlock.

# Permutation 1 (2-way):
#
#   s1: KEY SHARE on 211 and 9660
#   s3: FOR UPDATE on 211  -- waits for s1, holding the tuple lock of 211
#   s2: KEY SHARE on 211   (compatible with s1)
#   s2: FOR UPDATE on 9660 -- waits for s1; with a shared tag it also queues
#                             on the tuple lock s3 holds
#   s1: ROLLBACK           -- s3 retries and now waits for s2's KEY SHARE
#
# A shared tag closes s3 -> s2 -> s3.  With distinct tags s2 takes the lock
# of 9660 and both complete.
permutation
	"begin_1" "begin_3"
	"ks_1_211" "ks_1_9660"
	"fu_3_211"
	"begin_2" "ks_2_211"
	"fu_2_9660"
	"rb_1"
	"rb_2" "rb_3"

# Permutation 2 (3-way, no retry needed):
#
#   s4: KEY SHARE on 211
#   s1: KEY SHARE on 1
#   s3: KEY SHARE on 9660
#   s3: FOR UPDATE on 1    -- waits for s1
#   s2: FOR UPDATE on 9660 -- waits for s3, holding the tuple lock of 9660
#   s1: FOR UPDATE on 211  -- waits for s4; with a shared tag it also queues
#                             on the tuple lock s2 holds
#
# A shared tag closes s1 -> s2 -> s3 -> s1.
permutation
	"begin_1" "begin_3" "begin_4"
	"ks_4_211" "ks_1_1" "ks_3_9660"
	"fu_3_1"
	"begin_2" "fu_2_9660"
	"fu_1_211"
	"rb_4"
	"rb_1" "rb_3" "rb_2"

# Permutation 3: an int8 key that fits 47 bits is the lock id itself, a
# larger one is hashed.  (Little-endian: the key bytes read as a number are
# the value.)
permutation
	"begin_1" "begin_3"
	"ks_1_small8" "fu_3_small8" "show_tag" "rb_1" "rb_3"
	"begin_1" "begin_3"
	"ks_1_large8" "fu_3_large8" "show_tag" "rb_1" "rb_3"

# Permutation 4: two int8 keys above 2^47 whose 47-bit hashes collide, so
# they share a LOCKTAG_TUPLE tag (#1508).  Same schedule as permutation 1.
# s2 sees that s3 holds the tag for another key, so s2 waits for s1
# without queueing on the tag.  The tag then has no waiter and no cycle
# forms.  s2 gets B once s1 is gone, and s3 gets A once s2 is gone.  The
# colliding pair was found by brute force over hash_bytes_extended.
#
# s3 has a short deadlock_timeout, so it would detect a cycle.
permutation
	"set_dt_short_3"
	"begin_1" "begin_3"
	"ks_1_coll_A" "ks_1_coll_B"
	"fu_3_coll_A"
	"begin_2" "ks_2_coll_A"
	"fu_2_coll_B"
	"show_tuple_locks"
	"rb_1"
	"rb_2"
	"rb_3"

# Permutation 5: waiters for the same hashed key still queue on its tuple
# lock.  s2 waits behind s3.
permutation
	"begin_1" "begin_3"
	"ks_1_coll_A"
	"fu_3_coll_A"
	"begin_2" "fu_2_coll_A"
	"show_tuple_locks"
	"rb_1"
	"rb_3"
	"rb_2"

# Permutation 6: permutation 2 with the colliding keys (A for 211, B for
# 9660, C for 1).  All three keys share one tag.  s3 queues on it for C.
# s2 and s1 each see the tag published for another key, so they wait
# without queueing: s2 for s3, s1 for s4.  With the old code s1 and s2
# queue on the tag s3 holds while s3 waits for s1's KEY SHARE, and that
# closes a cycle.
permutation
	"begin_1" "begin_3" "begin_4"
	"ks_4_coll_A" "ks_1_coll_C" "ks_3_coll_B"
	"fu_3_coll_C"
	"begin_2" "fu_2_coll_B"
	"fu_1_coll_A"
	"rb_4"
	"rb_1" "rb_3" "rb_2"

# Permutation 7: a real deadlock between the colliding keys is still
# detected.  s1 waits for s2 on B and holds the shared tag.  s2 waits for
# s1 on A without queueing on it.  The cycle goes through their
# transactions.
#
# As in deadlock-hard.spec, s1 has a long deadlock_timeout and s2 a short
# one, so s2 always detects the cycle.  The markers make the report order
# of the two waits independent of timing.
permutation
	"set_dt_long_1" "set_dt_short_2"
	"begin_1" "begin_2"
	"fu_1_coll_A" "fu_2_coll_B"
	"fu_1_coll_B"("fu_2_coll_A") "fu_2_coll_A"(*)
	"rb_1" "rb_2"
