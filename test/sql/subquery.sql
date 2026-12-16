CREATE SCHEMA subquery;
SET SESSION search_path = 'subquery';
CREATE EXTENSION orioledb;

CREATE TABLE o_test_subquery
(
  key bigint NOT NULL,
  val int,
  val2 int NOT NULL,
  PRIMARY KEY (key)
) USING orioledb;

CREATE INDEX o_test_subquery_idx1 ON o_test_subquery (val);
INSERT INTO o_test_subquery SELECT 1000 + i, 2000 + i, 3000 + i FROM generate_series(1, 500) AS i;
CREATE INDEX o_test_subquery_idx2 ON o_test_subquery (val2);

analyze o_test_subquery;

CREATE OR REPLACE FUNCTION smart_explain(sql TEXT) RETURNS SETOF TEXT AS $$
	DECLARE
		row RECORD;
		line text;
		indent integer;
		skip_indent integer;
		skip_start integer;
	BEGIN
		skip_indent := 0;
		skip_start := 0;
		FOR row IN EXECUTE sql LOOP
			line := row."QUERY PLAN";
			indent := length((regexp_match(line, '^ *'))[1]);
			IF line ~ '^ *->  Result' OR line ~ '^Result' THEN
				skip_indent := 6;
				skip_start := indent;
			ELSE
				IF indent >= skip_start THEN
					line := substr(line, skip_indent + 1);
				ELSE
					skip_indent := 0;
					skip_start := 0;
				END IF;
				RETURN NEXT line;
			END IF;
		END LOOP;
	END $$
LANGUAGE plpgsql;

-- index subscan; index only qual
SELECT smart_explain(
'EXPLAIN (COSTS off) WITH o_test_subquery_all AS (
    SELECT * FROM o_test_subquery
    WHERE val2 > 0 AND ABS(val2) IS NOT NULL
    ORDER BY val2
) SELECT COUNT(*) FROM o_test_subquery_all;');
-- returns 500
WITH o_test_subquery_all AS (
    SELECT * FROM o_test_subquery
    WHERE val2 > 0 AND ABS(val2) IS NOT NULL
    ORDER BY val2
) SELECT COUNT(*) FROM o_test_subquery_all;

-- index subscan; index only qual; query rows
SELECT smart_explain(
'EXPLAIN (COSTS off) WITH o_test_subquery_all AS (
    SELECT * FROM o_test_subquery
    WHERE val2 > 0 AND ABS(val2) IS NOT NULL
    ORDER BY val2
) SELECT * FROM o_test_subquery_all LIMIT 10;');
WITH o_test_subquery_all AS (
    SELECT * FROM o_test_subquery
    WHERE val2 > 0 AND ABS(val2) IS NOT NULL
    ORDER BY val2
) SELECT * FROM o_test_subquery_all LIMIT 10;

-- index subscan
SELECT smart_explain(
'EXPLAIN (COSTS off) WITH o_test_subquery_all AS (
    SELECT * FROM o_test_subquery
    WHERE val2 > 0 AND val > 0
    ORDER BY val2
) SELECT COUNT(*) FROM o_test_subquery_all;');
-- returns 500
WITH o_test_subquery_all AS (
    SELECT * FROM o_test_subquery
    WHERE val2 > 0 AND val > 0
    ORDER BY val2
) SELECT COUNT(*) FROM o_test_subquery_all;

-- index subscan; query rows
EXPLAIN (COSTS off) WITH o_test_subquery_all AS (
    SELECT * FROM o_test_subquery
    WHERE val2 > 0 AND val > 0
    ORDER BY val2
) SELECT * FROM o_test_subquery_all LIMIT 10;
WITH o_test_subquery_all AS (
    SELECT * FROM o_test_subquery
    WHERE val2 > 0 AND val > 0
    ORDER BY val2
) SELECT * FROM o_test_subquery_all LIMIT 10;

-- index only subscan; index only qual
EXPLAIN (COSTS off) WITH o_test_subquery_all AS (
    SELECT val2 FROM o_test_subquery
    WHERE val2 > 0 AND ABS(val2) IS NOT NULL
    ORDER BY val2
) SELECT COUNT(o_test_subquery_all.val2) FROM o_test_subquery_all;
-- returns 500
WITH o_test_subquery_all AS (
    SELECT val2 FROM o_test_subquery
    WHERE val2 > 0 AND ABS(val2) IS NOT NULL
    ORDER BY val2
) SELECT COUNT(o_test_subquery_all.val2) FROM o_test_subquery_all;

-- index only subscan; index only qual; query rows
EXPLAIN (COSTS off) WITH o_test_subquery_all AS (
    SELECT val2 FROM o_test_subquery
    WHERE val2 > 0 AND ABS(val2) IS NOT NULL
    ORDER BY val2
) SELECT o_test_subquery_all.val2 FROM o_test_subquery_all LIMIT 10;
WITH o_test_subquery_all AS (
    SELECT val2 FROM o_test_subquery
    WHERE val2 > 0 AND ABS(val2) IS NOT NULL
    ORDER BY val2
) SELECT o_test_subquery_all.val2 FROM o_test_subquery_all LIMIT 10;

-- index only subscan
EXPLAIN (COSTS off) WITH o_test_subquery_all AS (
    SELECT val2 FROM o_test_subquery
    WHERE val2 > 0 AND val > 4
    ORDER BY val2
) SELECT COUNT(o_test_subquery_all.val2) FROM o_test_subquery_all;

-- returns 500
WITH o_test_subquery_all AS (
    SELECT val2 FROM o_test_subquery
    WHERE val2 > 0 AND val > 4
    ORDER BY val2
) SELECT COUNT(o_test_subquery_all.val2) FROM o_test_subquery_all;

-- index only subscan; query rows
EXPLAIN (COSTS off) WITH o_test_subquery_all AS (
    SELECT val2 FROM o_test_subquery
    WHERE val2 > 0 AND val > 4
    ORDER BY val2
) SELECT o_test_subquery_all.val2 FROM o_test_subquery_all LIMIT 10;

WITH o_test_subquery_all AS (
    SELECT val2 FROM o_test_subquery
    WHERE val2 > 0 AND val > 4
    ORDER BY val2
) SELECT o_test_subquery_all.val2 FROM o_test_subquery_all LIMIT 10;

CREATE TABLE t (
    i1 SMALLINT NOT NULL,
    i2 SMALLINT NOT NULL,
    i3 SMALLINT NOT NULL,
    PRIMARY KEY (i1, i2, i3)
)
USING orioledb;

INSERT INTO t (i1, i2, i3) VALUES
  (1, 1, 1001), (1, 1, 1002), (1, 2, 1001), (1, 2, 1002), (2, 1, 1001), (2, 2, 1001);

WITH t_delete AS (
    DELETE
    FROM t as del_t
    USING UNNEST(ARRAY[1,2]) AS i2_values
    WHERE i2 = i2_values
    AND i1 = 1
    AND del_t.i3 = (
        select min(select_t.i3)
        from t as select_t
        where i2 = i2_values
        and i1 = 1
    )
    RETURNING del_t.i3, del_t.i2
)
SELECT array_agg(i3), array_agg(i2)
    FROM t_delete order by 1,2;

-- A subquery in RETURNING must not see the current command's own write,
-- even when the write compacts the leaf page.  The deleted rows leave room to
-- compact the page instead of splitting it.
CREATE TABLE o_own_write (id int PRIMARY KEY, version text, pad text)
	USING orioledb;
ALTER TABLE o_own_write ALTER COLUMN pad SET STORAGE PLAIN;
CREATE FUNCTION o_own_write_reset() RETURNS void AS $$
BEGIN
	TRUNCATE o_own_write;
	INSERT INTO o_own_write
		SELECT i, 'v1', repeat(md5(i::text), 7) FROM generate_series(1, 200) i;
	DELETE FROM o_own_write WHERE id BETWEEN 2 AND 10;
END
$$ LANGUAGE plpgsql;

SELECT o_own_write_reset();
UPDATE o_own_write SET version = 'v2', pad = repeat(md5('new'), 45)
	WHERE id = 1
	RETURNING id, version,
		(SELECT o.version FROM o_own_write o WHERE o.id = o_own_write.id) old;

SELECT o_own_write_reset();
UPDATE o_own_write SET version = 'v2', pad = repeat(md5('new'), 45)
	WHERE id = 1
	RETURNING id, version,
		(SELECT o.version FROM o_own_write o
		 WHERE o.id = ANY(ARRAY[o_own_write.id])) old;

SELECT o_own_write_reset();
SET enable_seqscan = off;
SET enable_indexscan = off;
UPDATE o_own_write SET version = 'v2', pad = repeat(md5('new'), 45)
	WHERE id = 1
	RETURNING id, version,
		(SELECT o.version FROM o_own_write o WHERE o.id = o_own_write.id) old;
RESET enable_seqscan;
RESET enable_indexscan;

SELECT o_own_write_reset();
INSERT INTO o_own_write VALUES (1, 'v2', repeat(md5('new'), 45))
	ON CONFLICT (id) DO UPDATE SET version = 'v2', pad = excluded.pad
	RETURNING id, version,
		(SELECT o.version FROM o_own_write o WHERE o.id = o_own_write.id) old;

SELECT o_own_write_reset();
INSERT INTO o_own_write VALUES (5, 'v2', repeat(md5('new'), 75))
	RETURNING id, version,
		(SELECT o.version FROM o_own_write o WHERE o.id = o_own_write.id) old;

-- The page image may predate the transaction's earlier commands, which stay
-- visible, deletions included.
SELECT o_own_write_reset();
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT count(*) FROM o_own_write;
UPDATE o_own_write SET version = 'v2', pad = repeat(md5('new'), 45)
	WHERE id = 1;
UPDATE o_own_write SET version = 'v3', pad = repeat(md5('new'), 60)
	WHERE id = 1
	RETURNING id, version,
		(SELECT o.version FROM o_own_write o WHERE o.id = o_own_write.id) old;
DELETE FROM o_own_write WHERE id = 1
	RETURNING id,
		(SELECT o.version FROM o_own_write o WHERE o.id = o_own_write.id) old;
SELECT id, version FROM o_own_write WHERE id = 1;
COMMIT;

DROP EXTENSION orioledb CASCADE;
DROP SCHEMA subquery CASCADE;
RESET search_path;
