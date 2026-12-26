-- INSERT ... ON CONFLICT DO SELECT needs PostgreSQL 19
SELECT current_setting('server_version_num')::int >= 190000 AS pg19 \gset
\if :pg19
\else
\quit
\endif

CREATE SCHEMA ioc_select;
SET SESSION search_path = 'ioc_select';
CREATE EXTENSION IF NOT EXISTS orioledb;

CREATE TABLE o_ioc (id int PRIMARY KEY, val text, u int UNIQUE)
	USING orioledb;
CREATE TABLE o_ioc_bridged (id int PRIMARY KEY, val text, u int UNIQUE)
	USING orioledb WITH (index_bridging);
INSERT INTO o_ioc SELECT i, 'v' || i, i * 10 FROM generate_series(1, 5) i;
INSERT INTO o_ioc_bridged SELECT * FROM o_ioc;

-- Primary key
INSERT INTO o_ioc VALUES (1, 'new', 99)
	ON CONFLICT (id) DO SELECT RETURNING *;
INSERT INTO o_ioc VALUES (1, 'new', 99), (6, 'v6', 60)
	ON CONFLICT (id) DO SELECT FOR UPDATE RETURNING *;
INSERT INTO o_ioc_bridged VALUES (1, 'new', 99), (6, 'v6', 60)
	ON CONFLICT (id) DO SELECT FOR UPDATE RETURNING *;
-- Secondary index
INSERT INTO o_ioc VALUES (7, 'new', 20)
	ON CONFLICT (u) DO SELECT FOR SHARE RETURNING *;
INSERT INTO o_ioc_bridged VALUES (7, 'new', 20)
	ON CONFLICT (u) DO SELECT FOR SHARE RETURNING *;
-- WHERE clause
INSERT INTO o_ioc AS t VALUES (2, 'new', 99)
	ON CONFLICT (id) DO SELECT FOR UPDATE WHERE t.val = 'v2'
	RETURNING old.val, new.val;
INSERT INTO o_ioc AS t VALUES (2, 'new', 99)
	ON CONFLICT (id) DO SELECT FOR UPDATE WHERE t.val = 'v1' RETURNING *;
-- Conflict with a row of the same command
INSERT INTO o_ioc VALUES (7, 'v7', 70), (7, 'new', 71)
	ON CONFLICT (id) DO SELECT RETURNING *;
INSERT INTO o_ioc VALUES (8, 'v8', 80), (8, 'new', 81)
	ON CONFLICT (id) DO SELECT FOR UPDATE RETURNING *;

SELECT * FROM o_ioc ORDER BY id;
SELECT * FROM o_ioc_bridged ORDER BY id;

REPACK o_ioc;
REPACK (CONCURRENTLY) o_ioc;

DROP EXTENSION orioledb CASCADE;
DROP SCHEMA ioc_select CASCADE;
RESET search_path;
