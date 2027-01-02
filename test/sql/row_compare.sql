CREATE SCHEMA row_compare;
SET SESSION search_path = 'row_compare';
CREATE EXTENSION IF NOT EXISTS orioledb;

CREATE TABLE o_row_compare (
	id int PRIMARY KEY, a int, b int, t text
) USING orioledb;
INSERT INTO o_row_compare
	SELECT i, i % 4, nullif(i / 4, 7), nullif(i / 4, 3)::text
	FROM generate_series(1, 80) i;
INSERT INTO o_row_compare VALUES (81, NULL, 5, '5');
CREATE INDEX o_row_compare_ab_idx ON o_row_compare (a, b DESC);
CREATE INDEX o_row_compare_at_idx ON o_row_compare
	(a DESC, t NULLS FIRST);
ANALYZE o_row_compare;

-- Results of index, bitmap and sequential scans must be the same
CREATE FUNCTION check_row_compare(qual text) RETURNS TABLE (
	qualifier text, nrows int, index_scan bool, bitmap_scan bool
) AS $$
DECLARE
	query text := 'SELECT coalesce(array_agg(id ORDER BY id), ''{}'') '
				  'FROM o_row_compare WHERE ' || qual;
	seq_ids int[];
	index_ids int[];
	bitmap_ids int[];
BEGIN
	SET LOCAL enable_indexscan = off;
	SET LOCAL enable_indexonlyscan = off;
	SET LOCAL enable_bitmapscan = off;
	EXECUTE query INTO seq_ids;
	SET LOCAL enable_seqscan = off;
	SET LOCAL enable_bitmapscan = on;
	EXECUTE query INTO bitmap_ids;
	SET LOCAL enable_bitmapscan = off;
	SET LOCAL enable_indexscan = on;
	SET LOCAL enable_indexonlyscan = on;
	EXECUTE query INTO index_ids;
	RESET enable_seqscan;
	RETURN QUERY SELECT qual, cardinality(seq_ids),
						seq_ids = index_ids, seq_ids = bitmap_ids;
END;
$$ LANGUAGE plpgsql;

SELECT c.* FROM unnest(ARRAY['<', '<=', '>', '>=']) op,
	unnest(ARRAY['(a, b) %s (2, 10)', '(a, b) %s (2, NULL)',
				 '(a, t) %s (2, ''15'')', '(a, t) %s (2, NULL)',
				 '(a, b) %s (2, 10::bigint)',
				 'a = 2 AND (a, b) %s (2, 10)']) qual,
	check_row_compare(format(qual, op)) c;

-- The row comparison isn't implied by equality of all the index columns
CREATE TABLE o_row_compare_pk (
	a int, b int, PRIMARY KEY (a, b)
) USING orioledb;
INSERT INTO o_row_compare_pk VALUES (2, 3);
SET enable_seqscan = off;
SET enable_bitmapscan = off;
SELECT * FROM o_row_compare_pk WHERE a = 2 AND b = 3 AND (a, b) > (5, 5);
SELECT * FROM o_row_compare_pk WHERE a = 2 AND b = 3 AND (a, b) < (5, 5);
RESET enable_seqscan;
RESET enable_bitmapscan;

DROP EXTENSION orioledb CASCADE;
DROP SCHEMA row_compare CASCADE;
RESET search_path;
