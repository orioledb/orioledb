-- Exercises the fast path's array searches (fastpath.c) on int4, int8 and oid
-- keys across their whole ranges -- negative values, the extremes, oids past
-- 2^31, which compare unsigned -- through a primary key lookup and through a
-- secondary index scan that fetches each row from the primary, which looks
-- the rows of a batch up together.  Every result is checked against an
-- identical heap table: a wrong search shows up as a non-zero symmetric
-- difference.
CREATE SCHEMA fastpath_types;
SET SESSION search_path = 'fastpath_types';
CREATE EXTENSION orioledb;

CREATE TABLE o4 (k int4 PRIMARY KEY, c int4, amount int4) USING orioledb;
CREATE TABLE h4 (k int4 PRIMARY KEY, c int4, amount int4);
CREATE TABLE o8 (k int8 PRIMARY KEY, c int4, amount int4) USING orioledb;
CREATE TABLE h8 (k int8 PRIMARY KEY, c int4, amount int4);
CREATE TABLE oo (k oid PRIMARY KEY, c int4, amount int4) USING orioledb;
CREATE TABLE ho (k oid PRIMARY KEY, c int4, amount int4);

-- 100000 keys spread over each type's range, so the primary has internal
-- pages above its leaves, plus the very last value of the range.
INSERT INTO o4 SELECT (-2147483648 + g::int8 * 42947)::int4, g % 5000, g
	FROM generate_series(0, 99999) g;
INSERT INTO o4 VALUES (2147483647, 1, -1);
INSERT INTO o8 SELECT (g::numeric * 184467440737095 - 9223372036854775808)::int8,
					  g % 5000, g
	FROM generate_series(0, 99999) g;
INSERT INTO o8 VALUES (9223372036854775807, 1, -1);
INSERT INTO oo SELECT (g::int8 * 42949)::oid, g % 5000, g
	FROM generate_series(0, 99999) g;
INSERT INTO oo VALUES (4294967295, 1, -1);
INSERT INTO h4 SELECT * FROM o4;
INSERT INTO h8 SELECT * FROM o8;
INSERT INTO ho SELECT * FROM oo;

CREATE INDEX o4_c ON o4 (c);
CREATE INDEX o8_c ON o8 (c);
CREATE INDEX oo_c ON oo (c);
CREATE INDEX h4_c ON h4 (c);
CREATE INDEX h8_c ON h8 (c);
CREATE INDEX ho_c ON ho (c);

-- Probes: every 37th key, the key after it (mostly absent), and the extremes.
CREATE TABLE p4 AS
	SELECT k FROM h4 WHERE amount % 37 = 0
	UNION ALL SELECT k + 1 FROM h4 WHERE amount % 37 = 0 AND k < 2147483647
	UNION ALL SELECT unnest(ARRAY[-2147483648, -2147483647, -1, 0, 1,
								  2147483646, 2147483647]::int4[]);
CREATE TABLE p8 AS
	SELECT k FROM h8 WHERE amount % 37 = 0
	UNION ALL SELECT k + 1 FROM h8 WHERE amount % 37 = 0 AND k < 9223372036854775807
	UNION ALL SELECT unnest(ARRAY[-9223372036854775808, -9223372036854775807,
								  -1, 0, 1, 9223372036854775806,
								  9223372036854775807]::int8[]);
CREATE TABLE po AS
	SELECT k FROM ho WHERE amount % 37 = 0
	UNION ALL SELECT (k::int8 + 1)::oid FROM ho WHERE amount % 37 = 0 AND k < 4294967295
	UNION ALL SELECT unnest(ARRAY[0, 1, 2147483647, 2147483648, 2147483649,
								  4294967294, 4294967295]::oid[]);
CREATE TABLE pc AS SELECT g AS c FROM generate_series(-1, 5000, 7) g;
ANALYZE;

SET enable_bitmapscan = off;
SET enable_hashjoin = off;
SET enable_mergejoin = off;
SET enable_material = off;

-- Primary key lookups.
EXPLAIN (COSTS OFF)
	SELECT o.k, o.amount FROM p4 p JOIN o4 o ON o.k = p.k;
SELECT count(*) AS int4_pk_mismatch FROM (
	(SELECT o.k, o.amount FROM p4 p JOIN o4 o ON o.k = p.k
	 EXCEPT ALL SELECT h.k, h.amount FROM p4 p JOIN h4 h ON h.k = p.k)
	UNION ALL
	(SELECT h.k, h.amount FROM p4 p JOIN h4 h ON h.k = p.k
	 EXCEPT ALL SELECT o.k, o.amount FROM p4 p JOIN o4 o ON o.k = p.k)
) d;
SELECT count(*) AS int8_pk_mismatch FROM (
	(SELECT o.k, o.amount FROM p8 p JOIN o8 o ON o.k = p.k
	 EXCEPT ALL SELECT h.k, h.amount FROM p8 p JOIN h8 h ON h.k = p.k)
	UNION ALL
	(SELECT h.k, h.amount FROM p8 p JOIN h8 h ON h.k = p.k
	 EXCEPT ALL SELECT o.k, o.amount FROM p8 p JOIN o8 o ON o.k = p.k)
) d;
SELECT count(*) AS oid_pk_mismatch FROM (
	(SELECT o.k, o.amount FROM po p JOIN oo o ON o.k = p.k
	 EXCEPT ALL SELECT h.k, h.amount FROM po p JOIN ho h ON h.k = p.k)
	UNION ALL
	(SELECT h.k, h.amount FROM po p JOIN ho h ON h.k = p.k
	 EXCEPT ALL SELECT o.k, o.amount FROM po p JOIN oo o ON o.k = p.k)
) d;

-- Secondary lookups fetching each row from the primary.
EXPLAIN (COSTS OFF)
	SELECT o.k, o.amount FROM pc p JOIN o4 o ON o.c = p.c;
SELECT count(*) AS int4_sk_mismatch FROM (
	(SELECT o.k, o.amount FROM pc p JOIN o4 o ON o.c = p.c
	 EXCEPT ALL SELECT h.k, h.amount FROM pc p JOIN h4 h ON h.c = p.c)
	UNION ALL
	(SELECT h.k, h.amount FROM pc p JOIN h4 h ON h.c = p.c
	 EXCEPT ALL SELECT o.k, o.amount FROM pc p JOIN o4 o ON o.c = p.c)
) d;
SELECT count(*) AS int8_sk_mismatch FROM (
	(SELECT o.k, o.amount FROM pc p JOIN o8 o ON o.c = p.c
	 EXCEPT ALL SELECT h.k, h.amount FROM pc p JOIN h8 h ON h.c = p.c)
	UNION ALL
	(SELECT h.k, h.amount FROM pc p JOIN h8 h ON h.c = p.c
	 EXCEPT ALL SELECT o.k, o.amount FROM pc p JOIN o8 o ON o.c = p.c)
) d;
SELECT count(*) AS oid_sk_mismatch FROM (
	(SELECT o.k, o.amount FROM pc p JOIN oo o ON o.c = p.c
	 EXCEPT ALL SELECT h.k, h.amount FROM pc p JOIN ho h ON h.c = p.c)
	UNION ALL
	(SELECT h.k, h.amount FROM pc p JOIN ho h ON h.c = p.c
	 EXCEPT ALL SELECT o.k, o.amount FROM pc p JOIN oo o ON o.c = p.c)
) d;

-- Ranges ending at the extremes.
SELECT count(*) AS int4_range_mismatch FROM (
	(SELECT k FROM o4 WHERE k >= 2147000000 EXCEPT ALL SELECT k FROM h4 WHERE k >= 2147000000)
	UNION ALL
	(SELECT k FROM o4 WHERE k <= -2147000000 EXCEPT ALL SELECT k FROM h4 WHERE k <= -2147000000)
	UNION ALL
	(SELECT k FROM h4 WHERE k >= 2147000000 EXCEPT ALL SELECT k FROM o4 WHERE k >= 2147000000)
	UNION ALL
	(SELECT k FROM h4 WHERE k <= -2147000000 EXCEPT ALL SELECT k FROM o4 WHERE k <= -2147000000)
) d;
SELECT count(*) AS oid_range_mismatch FROM (
	(SELECT k FROM oo WHERE k > 2147483000 AND k < 2147490000
	 EXCEPT ALL SELECT k FROM ho WHERE k > 2147483000 AND k < 2147490000)
	UNION ALL
	(SELECT k FROM ho WHERE k > 2147483000 AND k < 2147490000
	 EXCEPT ALL SELECT k FROM oo WHERE k > 2147483000 AND k < 2147490000)
	UNION ALL
	(SELECT k FROM oo WHERE k >= 4294900000 EXCEPT ALL SELECT k FROM ho WHERE k >= 4294900000)
	UNION ALL
	(SELECT k FROM ho WHERE k >= 4294900000 EXCEPT ALL SELECT k FROM oo WHERE k >= 4294900000)
) d;

-- Leaf tuples of different sizes: the key columns lead and a text column
-- follows, so the tuples carry a header, with a null bitmap when a column is
-- NULL.  The fast path searches the leaf item by item then, and leaves a leaf
-- holding a NULL key column (here in the secondary indexes) to the slow path.
CREATE TABLE ov (k int4 PRIMARY KEY, c int4, v text) USING orioledb;
CREATE TABLE hv (k int4 PRIMARY KEY, c int4, v text);
CREATE TABLE ocv (a int4, b int8, c int4, v text, PRIMARY KEY (a, b)) USING orioledb;
CREATE TABLE hcv (a int4, b int8, c int4, v text, PRIMARY KEY (a, b));
INSERT INTO ov SELECT g * 3, CASE WHEN g % 97 = 0 THEN NULL ELSE g % 5000 END,
	CASE WHEN g % 11 = 0 THEN NULL ELSE repeat('v', g % 70) END
	FROM generate_series(-50000, 49999) g;
INSERT INTO ocv SELECT g / 100, (g % 100) * 7 - 300,
	CASE WHEN g % 89 = 0 THEN NULL ELSE g % 5000 END,
	CASE WHEN g % 13 = 0 THEN NULL ELSE repeat('v', g % 50) END
	FROM generate_series(-50000, 49999) g;
INSERT INTO hv SELECT * FROM ov;
INSERT INTO hcv SELECT * FROM ocv;
CREATE INDEX ov_c ON ov (c);
CREATE INDEX hv_c ON hv (c);
CREATE INDEX ocv_c ON ocv (c);
CREATE INDEX hcv_c ON hcv (c);
-- Probes: present keys, absent ones between them, and the ends.
CREATE TABLE pv AS SELECT g AS k FROM generate_series(-150010, 150010, 17) g;
CREATE TABLE pcv AS SELECT a, b FROM generate_series(-502, 502, 3) a,
	generate_series(-301, 400, 29) b;
ANALYZE;

EXPLAIN (COSTS OFF)
	SELECT o.k, o.v FROM pv p JOIN ov o ON o.k = p.k;
SELECT count(*) AS varlen_pk_mismatch FROM (
	(SELECT o.k, o.v FROM pv p JOIN ov o ON o.k = p.k
	 EXCEPT ALL SELECT h.k, h.v FROM pv p JOIN hv h ON h.k = p.k)
	UNION ALL
	(SELECT h.k, h.v FROM pv p JOIN hv h ON h.k = p.k
	 EXCEPT ALL SELECT o.k, o.v FROM pv p JOIN ov o ON o.k = p.k)
) d;
SELECT count(*) AS varlen_composite_pk_mismatch FROM (
	(SELECT o.a, o.b, o.v FROM pcv p JOIN ocv o ON o.a = p.a AND o.b = p.b
	 EXCEPT ALL SELECT h.a, h.b, h.v FROM pcv p JOIN hcv h ON h.a = p.a AND h.b = p.b)
	UNION ALL
	(SELECT h.a, h.b, h.v FROM pcv p JOIN hcv h ON h.a = p.a AND h.b = p.b
	 EXCEPT ALL SELECT o.a, o.b, o.v FROM pcv p JOIN ocv o ON o.a = p.a AND o.b = p.b)
) d;
SELECT count(*) AS varlen_sk_mismatch FROM (
	(SELECT o.k, o.v FROM pc p JOIN ov o ON o.c = p.c
	 EXCEPT ALL SELECT h.k, h.v FROM pc p JOIN hv h ON h.c = p.c)
	UNION ALL
	(SELECT h.k, h.v FROM pc p JOIN hv h ON h.c = p.c
	 EXCEPT ALL SELECT o.k, o.v FROM pc p JOIN ov o ON o.c = p.c)
	UNION ALL
	(SELECT o.a, o.v FROM pc p JOIN ocv o ON o.c = p.c
	 EXCEPT ALL SELECT h.a, h.v FROM pc p JOIN hcv h ON h.c = p.c)
	UNION ALL
	(SELECT h.a, h.v FROM pc p JOIN hcv h ON h.c = p.c
	 EXCEPT ALL SELECT o.a, o.v FROM pc p JOIN ocv o ON o.c = p.c)
) d;
-- Ranges with inclusive and exclusive bounds, on and between keys.
SELECT count(*) AS varlen_range_mismatch FROM (
	(SELECT o.k, o.v FROM pv p JOIN LATERAL
		(SELECT * FROM ov WHERE k > p.k AND k < p.k + 7) o ON true
	 EXCEPT ALL SELECT h.k, h.v FROM pv p JOIN LATERAL
		(SELECT * FROM hv WHERE k > p.k AND k < p.k + 7) h ON true)
	UNION ALL
	(SELECT h.k, h.v FROM pv p JOIN LATERAL
		(SELECT * FROM hv WHERE k > p.k AND k < p.k + 7) h ON true
	 EXCEPT ALL SELECT o.k, o.v FROM pv p JOIN LATERAL
		(SELECT * FROM ov WHERE k > p.k AND k < p.k + 7) o ON true)
	UNION ALL
	(SELECT o.k, o.v FROM pv p JOIN LATERAL
		(SELECT * FROM ov WHERE k >= p.k AND k <= p.k + 6) o ON true
	 EXCEPT ALL SELECT h.k, h.v FROM pv p JOIN LATERAL
		(SELECT * FROM hv WHERE k >= p.k AND k <= p.k + 6) h ON true)
	UNION ALL
	(SELECT h.k, h.v FROM pv p JOIN LATERAL
		(SELECT * FROM hv WHERE k >= p.k AND k <= p.k + 6) h ON true
	 EXCEPT ALL SELECT o.k, o.v FROM pv p JOIN LATERAL
		(SELECT * FROM ov WHERE k >= p.k AND k <= p.k + 6) o ON true)
) d;
SELECT count(*) AS varlen_composite_range_mismatch FROM (
	(SELECT o.a, o.b, o.v FROM pcv p JOIN LATERAL
		(SELECT * FROM ocv WHERE a = p.a AND b > p.b AND b < p.b + 30) o ON true
	 EXCEPT ALL SELECT h.a, h.b, h.v FROM pcv p JOIN LATERAL
		(SELECT * FROM hcv WHERE a = p.a AND b > p.b AND b < p.b + 30) h ON true)
	UNION ALL
	(SELECT h.a, h.b, h.v FROM pcv p JOIN LATERAL
		(SELECT * FROM hcv WHERE a = p.a AND b > p.b AND b < p.b + 30) h ON true
	 EXCEPT ALL SELECT o.a, o.b, o.v FROM pcv p JOIN LATERAL
		(SELECT * FROM ocv WHERE a = p.a AND b > p.b AND b < p.b + 30) o ON true)
	UNION ALL
	(SELECT o.a, o.b, o.v FROM pcv p JOIN LATERAL
		(SELECT * FROM ocv WHERE a > p.a AND a <= p.a + 1 AND b >= p.b) o ON true
	 EXCEPT ALL SELECT h.a, h.b, h.v FROM pcv p JOIN LATERAL
		(SELECT * FROM hcv WHERE a > p.a AND a <= p.a + 1 AND b >= p.b) h ON true)
	UNION ALL
	(SELECT h.a, h.b, h.v FROM pcv p JOIN LATERAL
		(SELECT * FROM hcv WHERE a > p.a AND a <= p.a + 1 AND b >= p.b) h ON true
	 EXCEPT ALL SELECT o.a, o.b, o.v FROM pcv p JOIN LATERAL
		(SELECT * FROM ocv WHERE a > p.a AND a <= p.a + 1 AND b >= p.b) o ON true)
) d;

RESET enable_bitmapscan;
RESET enable_hashjoin;
RESET enable_mergejoin;
RESET enable_material;
DROP SCHEMA fastpath_types CASCADE;
