# Test that updating an externally-toasted column with an unchanged value
# skips toast tree modifications (the detoast + memcmp equality check
# in tts_orioledb_update_toast_values).
#
# A stopevent on modify_start filtered by treeName == "toast" blocks
# only toast tree operations.  With the optimization the UPDATE
# completes without hitting the stopevent; without it the UPDATE
# blocks on the first toast chunk delete.
#
# The value must be incompressible and large enough (~5 KB) to be
# stored externally; compressible data like repeat('x', N) fits
# inline and never reaches the toast code path.

setup
{
	CREATE EXTENSION IF NOT EXISTS orioledb;
	CREATE FUNCTION generate_string(seed integer, length integer) RETURNS text
		AS $$
			SELECT substr(string_agg(
							substr(encode(sha256(seed::text::bytea || '_' || i::text::bytea), 'hex'), 1, 21),
					''), 1, length)
			FROM generate_series(1, (length + 20) / 21) i; $$
	LANGUAGE SQL;

	CREATE TABLE o_toast_skip_update (
		id integer PRIMARY KEY,
		val text
	) USING orioledb;
	INSERT INTO o_toast_skip_update VALUES (1, generate_string(1, 5000));
}

teardown
{
	DROP TABLE o_toast_skip_update;
	DROP FUNCTION generate_string;
}

session "s1"
step "s1_set_stopevent" {
	SELECT pg_stopevent_set('modify_start',
							'$.treeName == "toast"');
}
step "s1_reset" {
	SELECT pg_stopevent_reset('modify_start');
}

session "s2"
step "s2_setup" {
	SET orioledb.enable_stopevents = true;
}
step "s2_update_unchanged" {
	UPDATE o_toast_skip_update SET val = generate_string(1, 5000) WHERE id = 1;
}
step "s2_update_changed" {
	UPDATE o_toast_skip_update SET val = generate_string(2, 5000) WHERE id = 1;
}

# Control: different value MUST block (toast tree IS modified).
permutation "s2_setup" "s1_set_stopevent" "s2_update_changed" "s1_reset"

# Unchanged value must NOT block (optimization skips toast operations).
permutation "s2_setup" "s1_set_stopevent" "s2_update_unchanged" "s1_reset"
