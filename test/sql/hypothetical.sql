CREATE SCHEMA hypothetical;
SET SESSION search_path = 'hypothetical';
CREATE EXTENSION orioledb;
-- hypopg is not part of the fork, so it is not installed everywhere; CI
-- installs it in ci/setup/post_build_prerequisites.sh.  Where it is missing
-- the test skips its body and matches the hypothetical_1 alternative output.
SELECT EXISTS (SELECT 1 FROM pg_available_extensions WHERE name = 'hypopg')
	AS have_hypopg \gset
\if :have_hypopg
CREATE EXTENSION hypopg;

CREATE TABLE o_hypo (
	id int NOT NULL,
	val int,
	PRIMARY KEY (id)
) USING orioledb;
INSERT INTO o_hypo SELECT i, i FROM generate_series(1, 100) i;

-- A hypothetical index has no catalog entry; before the fix,
-- orioledb_get_relation_info_hook() raised an ERROR on index_open() for it.
-- hypopg injects hypothetical entries only during EXPLAIN.
SELECT count(*) FROM hypopg_create_index('CREATE INDEX ON o_hypo (val)');

-- Plan output contains an OID-based index name that varies between runs,
-- so capture via a function and just check success.
CREATE FUNCTION explain_ok() RETURNS bool LANGUAGE plpgsql AS $$
DECLARE r record;
BEGIN
	FOR r IN EXPLAIN SELECT * FROM o_hypo WHERE val = 42 LOOP
	END LOOP;
	RETURN true;
END$$;
SET enable_seqscan = off;
SELECT explain_ok();
RESET enable_seqscan;

SELECT hypopg_reset();
DROP TABLE o_hypo;
DROP EXTENSION hypopg;
\endif
DROP EXTENSION orioledb CASCADE;
DROP SCHEMA hypothetical CASCADE;
RESET search_path;
