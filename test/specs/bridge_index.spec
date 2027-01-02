setup
{
	CREATE EXTENSION IF NOT EXISTS orioledb;
	CREATE EXTENSION IF NOT EXISTS pageinspect;

	CREATE TABLE o_bridge_refind (
		id int NOT NULL PRIMARY KEY,
		pos point,
		val int
	) USING orioledb;

	INSERT INTO o_bridge_refind
		SELECT i, point(i, i), i FROM generate_series(1, 500) i;
	CREATE INDEX ON o_bridge_refind USING gist(pos);

	CREATE TABLE o_bridge_conc (
		id int NOT NULL PRIMARY KEY,
		pos point,
		val text
	) USING orioledb;

	INSERT INTO o_bridge_conc
		SELECT i, point(i, i), 'initial' FROM generate_series(1, 10) i;
	CREATE INDEX ON o_bridge_conc USING gist(pos);

	CREATE TABLE o_bridge_ioc_retry (
		id int NOT NULL PRIMARY KEY,
		other_u int UNIQUE,
		k int,
		v text
	) USING orioledb WITH (index_bridging);
	CREATE INDEX o_bridge_ioc_retry_k ON o_bridge_ioc_retry
		USING btree (k) WITH (orioledb_index = off);

	CREATE TABLE o_bridge_ioc_spec (
		id int NOT NULL PRIMARY KEY,
		s int,
		u int,
		v text
	) USING orioledb WITH (index_bridging);
	CREATE INDEX o_bridge_ioc_spec_s ON o_bridge_ioc_spec (s);
	CREATE UNIQUE INDEX o_bridge_ioc_spec_u ON o_bridge_ioc_spec
		USING btree (u) WITH (orioledb_index = off);
}

teardown
{
	DROP TABLE o_bridge_refind;
	DROP TABLE o_bridge_conc;
	DROP TABLE o_bridge_ioc_retry;
	DROP TABLE o_bridge_ioc_spec;
}

session "s1"

step "s1_setup" {
	SET orioledb.enable_stopevents = true;
	SET application_name = 's1';
}

step "s1_count" {
	SELECT count(*) FROM o_bridge_refind;
}

step "s1_select" {
	SET enable_seqscan = off;
	SET enable_bitmapscan = off;
	SELECT id, pos, val FROM o_bridge_conc
		WHERE pos <@ box '(0,0),(20,20)' ORDER BY id;
}

step "s1_ioc_contend" {
	INSERT INTO o_bridge_ioc_retry VALUES (1, 200, 7, 'contender')
		ON CONFLICT (other_u) DO NOTHING;
}

step "s1_ioc_verify" {
	SET enable_seqscan = on;
	SET enable_indexscan = off;
	SET enable_indexonlyscan = off;
	SET enable_bitmapscan = off;
	SELECT 'seq' AS scan, id, other_u, k, v FROM o_bridge_ioc_retry WHERE k = 7;
	SET enable_seqscan = off;
	RESET enable_indexscan;
	SELECT 'idx' AS scan, id, other_u, k, v FROM o_bridge_ioc_retry WHERE k = 7;
	RESET enable_indexonlyscan;
	SELECT 'ios' AS scan, id, other_u, k, v FROM o_bridge_ioc_retry WHERE k = 7;
	SELECT count(DISTINCT ctid) AS distinct_ctids, count(*) AS total_items
		FROM bt_page_items('o_bridge_ioc_retry_k', 1);
	SELECT orioledb_tbl_check('o_bridge_ioc_retry'::regclass, true);
	RESET enable_seqscan;
	RESET enable_bitmapscan;
}

step "s1_ioc_spec_update" {
	INSERT INTO o_bridge_ioc_spec VALUES (3, 3, 10, 'contender')
		ON CONFLICT (u) DO UPDATE SET v = EXCLUDED.v;
}

step "s1_ioc_spec_nothing" {
	INSERT INTO o_bridge_ioc_spec VALUES (3, 3, 10, 'contender')
		ON CONFLICT (u) DO NOTHING;
}

step "s1_ioc_spec_verify" {
	SET enable_seqscan = on;
	SET enable_indexscan = off;
	SET enable_bitmapscan = off;
	SELECT 'seq' AS scan, id, s, u, v FROM o_bridge_ioc_spec ORDER BY id;
	SET enable_seqscan = off;
	RESET enable_indexscan;
	SELECT 'idx' AS scan, id, s, u, v FROM o_bridge_ioc_spec WHERE u = 10;
	SELECT orioledb_tbl_check('o_bridge_ioc_spec'::regclass, true);
	RESET enable_seqscan;
	RESET enable_bitmapscan;
}

session "s2"

step "s2_arm" {
	SELECT pg_stopevent_set('iterator_next',
		'$applicationName == "s1"');
}

step "s2_delete_and_release" {
	DELETE FROM o_bridge_refind WHERE id BETWEEN 50 AND 80;
	SELECT pg_stopevent_reset('iterator_next');
}

step "s2_begin" {
	BEGIN;
}

step "s2_update" {
	UPDATE o_bridge_conc SET pos = point(id + 900, id + 900), val = 'updated'
		WHERE id BETWEEN 3 AND 7;
}

step "s2_delete" {
	DELETE FROM o_bridge_conc WHERE id BETWEEN 3 AND 7;
}

step "s2_insert" {
	INSERT INTO o_bridge_conc
		SELECT i, point(i, i), 'inserted' FROM generate_series(11, 15) i;
}

step "s2_commit" {
	COMMIT;
}

step "s2_rollback" {
	ROLLBACK;
}

step "s2_ioc_hold" {
	INSERT INTO o_bridge_ioc_retry VALUES (1, 100, 7, 'holder');
}

step "s2_arm_sk_pending" {
	SELECT pg_stopevent_set('sk_modify_pending',
		'$applicationName == "s1"');
}

step "s2_ioc_spec_win" {
	INSERT INTO o_bridge_ioc_spec VALUES (2, 2, 10, 'winner');
}

step "s2_release_sk_pending" {
	SELECT pg_stopevent_reset('sk_modify_pending');
}

permutation "s1_setup" "s2_arm" "s1_count" "s2_delete_and_release"
permutation "s2_begin" "s2_update" "s1_select" "s2_commit"
permutation "s2_begin" "s2_delete" "s1_select" "s2_commit"
permutation "s2_begin" "s2_insert" "s1_select" "s2_commit"
permutation "s2_begin" "s2_ioc_hold" "s1_ioc_contend" "s2_rollback" "s1_ioc_verify"
permutation "s2_begin" "s2_ioc_hold" "s1_ioc_contend" "s2_commit" "s1_ioc_verify"
permutation "s1_setup" "s2_arm_sk_pending" "s1_ioc_spec_update" "s2_ioc_spec_win" "s2_release_sk_pending" "s1_ioc_spec_verify"
permutation "s1_setup" "s2_arm_sk_pending" "s1_ioc_spec_nothing" "s2_ioc_spec_win" "s2_release_sk_pending" "s1_ioc_spec_verify"
