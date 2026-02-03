"""Query corpus shared by the unit and live tests.

Every query runs against the tables that ``SETUP`` creates, so the live tests
can send each one to a real Flink SQL Gateway. The tables are deterministic:
``orders``, ``customers`` and ``profiles`` are views over VALUES, and
``events`` is a bounded datagen table whose columns derive from a sequence.

Each entry says how the live tests check it:

- ``batch``: run in batch mode; when ``rows`` is given, the result must match.
- ``stream``: Flink only accepts it in streaming mode (session windows,
  temporal joins, OVER ... RANGE with an interval, CURRENT_WATERMARK), so it is
  planned with EXPLAIN in a streaming session, which validates and optimizes
  the whole query without waiting for an unbounded job.
- ``ddl``: a statement that creates something, run in a fresh session.
"""

from __future__ import annotations

from typing import NamedTuple


class Q(NamedTuple):
    """A Flink query that must survive a Flink -> Flink round trip."""

    sql: str
    # The generated SQL when it is not the input itself.
    out: str | None = None
    # Expected result rows, in batch mode; None to only check Flink accepts it.
    rows: list | None = None
    mode: str = "batch"


class X(NamedTuple):
    """A query written for another engine, transpiled to Flink."""

    read: str
    sql: str
    out: str
    rows: list | None = None
    mode: str = "batch"


SETUP = [
    "CREATE TEMPORARY VIEW orders AS SELECT CAST(order_id AS INT) AS order_id, "
    "CAST(customer AS STRING) AS customer, CAST(product AS STRING) AS product, "
    "CAST(quantity AS INT) AS quantity, CAST(price AS DECIMAL(10, 2)) AS price, "
    "CAST(order_time AS TIMESTAMP(3)) AS order_time, CAST(currency AS STRING) AS currency "
    "FROM (VALUES "
    "(1, 'alice', 'apple', 2, 1.50, TIMESTAMP '2024-01-01 10:00:00', 'USD'), "
    "(2, 'bob', 'pear', 1, 3.00, TIMESTAMP '2024-01-01 10:07:00', 'EUR'), "
    "(3, 'alice', 'pear', 5, 3.00, TIMESTAMP '2024-01-01 10:12:00', 'USD'), "
    "(4, 'carol', 'fig', 3, 2.25, TIMESTAMP '2024-01-01 10:31:00', 'GBP'), "
    "(5, 'bob', 'apple', 4, 1.50, TIMESTAMP '2024-01-01 11:02:00', 'EUR')"
    ") AS t (order_id, customer, product, quantity, price, order_time, currency)",
    "CREATE TEMPORARY VIEW customers AS SELECT CAST(name AS STRING) AS name, "
    "CAST(country AS STRING) AS country, CAST(signup AS DATE) AS signup, "
    "CAST(email AS STRING) AS email FROM (VALUES "
    "('alice', 'US', DATE '2023-05-01', 'alice@example.com'), "
    "('bob', 'DE', DATE '2023-07-15', CAST(NULL AS STRING)), "
    "('carol', 'UK', DATE '2023-12-31', 'carol@example.com'), "
    "('dave', 'US', DATE '2024-01-01', 'dave@example.com')"
    ") AS t (name, country, signup, email)",
    "CREATE TEMPORARY VIEW profiles AS SELECT CAST(name AS STRING) AS name, tags, attrs, "
    "CAST(payload AS STRING) AS payload FROM (VALUES "
    "('alice', ARRAY['new', 'vip'], MAP['tier', 'gold'], '{\"age\": 31, \"langs\": [\"en\", \"fr\"]}'), "
    "('bob', ARRAY['old'], MAP['tier', 'silver'], '{\"age\": 45, \"langs\": [\"de\"]}')"
    ") AS t (name, tags, attrs, payload)",
    # 20 rows, one a minute from 00:01, with an event-time attribute.
    "CREATE TABLE events (id BIGINT, ts AS TIMESTAMPADD(MINUTE, CAST(id AS INT), "
    "TIMESTAMP '2024-01-01 00:00:00'), kind AS CASE WHEN MOD(id, 2) = 0 THEN 'even' ELSE 'odd' END, "
    "proc AS PROCTIME(), WATERMARK FOR ts AS ts - INTERVAL '5' SECOND) WITH ("
    "'connector' = 'datagen', 'number-of-rows' = '20', 'fields.id.kind' = 'sequence', "
    "'fields.id.start' = '1', 'fields.id.end' = '20')",
    # A versioned table for event-time temporal joins (streaming only).
    "CREATE TABLE rates (currency STRING, rate DECIMAL(10, 4), update_time TIMESTAMP(3), "
    "WATERMARK FOR update_time AS update_time, PRIMARY KEY (currency) NOT ENFORCED) "
    "WITH ('connector' = 'datagen', 'number-of-rows' = '10')",
    # An unbounded stream of orders with event and processing time.
    "CREATE TABLE order_stream (order_id BIGINT, currency STRING, amount DECIMAL(10, 2), "
    "order_time TIMESTAMP(3), proc_time AS PROCTIME(), "
    "WATERMARK FOR order_time AS order_time - INTERVAL '5' SECOND) "
    "WITH ('connector' = 'datagen')",
]

TS = "TIMESTAMP '2024-01-01 10:00:00'"
TS2 = "TIMESTAMP '2024-01-05 12:30:00'"

# Flink SQL that must survive parsing and generating with the Flink dialect.
NATIVE = [
    # Identifiers, literals and operators
    Q("SELECT `order_id`, `customer` FROM orders WHERE order_id = 1", rows=[[1, "alice"]]),
    Q("SELECT 'it''s', 'a\\b', '' FROM orders WHERE order_id = 1", rows=[["it's", "a\\b", ""]]),
    # Integer division truncates toward zero, and MOD keeps the dividend's sign.
    Q(
        "SELECT 7 / 2, 7 % 3, MOD(-7, 3), -7 / 2",
        "SELECT 7 / 2, 7 % 3, -7 % 3, -7 / 2",
        rows=[[3, 1, -1, -3]],
    ),
    Q("SELECT 7.0 / 2, CAST(7 AS DOUBLE) / 2", rows=[[3.5, 3.5]]),
    Q(
        "SELECT 'a' || 'b' || 'c', CONCAT('a', 'b'), CONCAT_WS('-', 'a', 'b')",
        rows=[["abc", "ab", "a-b"]],
    ),
    Q(
        "SELECT order_id FROM orders WHERE customer IN ('alice', 'bob') AND quantity NOT BETWEEN 2 AND 4 ORDER BY order_id",
        rows=[[2], [3]],
    ),
    Q("SELECT order_id FROM orders WHERE product LIKE 'p%' AND customer NOT LIKE 'b%'", rows=[[3]]),
    Q("SELECT name FROM customers WHERE email IS NULL", rows=[["bob"]]),
    Q("SELECT name FROM customers WHERE email IS NOT DISTINCT FROM NULL", rows=[["bob"]]),
    Q(
        "SELECT 1 IS DISTINCT FROM 2, TRUE IS NOT FALSE, CAST(NULL AS BOOLEAN) IS UNKNOWN",
        "SELECT 1 IS DISTINCT FROM 2, TRUE IS NOT FALSE, CAST(NULL AS BOOLEAN) IS NULL",
        rows=[[True, True, True]],
    ),
    Q(
        "SELECT CASE WHEN quantity > 3 THEN 'big' WHEN quantity > 1 THEN 'mid' ELSE 'small' END FROM orders ORDER BY order_id",
        rows=[["mid"], ["small"], ["big"], ["mid"], ["big"]],
    ),
    Q(
        "SELECT CASE customer WHEN 'alice' THEN 1 ELSE 0 END FROM orders WHERE order_id = 1",
        rows=[[1]],
    ),
    Q("SELECT IF(quantity > 2, 'y', 'n') FROM orders WHERE order_id = 1", rows=[["n"]]),
    Q(
        "SELECT COALESCE(email, 'none'), NULLIF(country, 'US'), IFNULL(email, '-') FROM customers WHERE name = 'bob'",
        "SELECT COALESCE(email, 'none'), NULLIF(country, 'US'), COALESCE(email, '-') FROM customers WHERE name = 'bob'",
        rows=[["none", "DE", "-"]],
    ),
    Q("SELECT order_id FROM orders WHERE product SIMILAR TO 'p.*'", rows=[[2], [3]]),
    # Types and casts
    Q(
        "SELECT CAST(quantity AS STRING), CAST('42' AS INT), CAST('42' AS BIGINT) FROM orders WHERE order_id = 1",
        rows=[["2", 42, 42]],
    ),
    Q(
        "SELECT CAST('1.5' AS DOUBLE), CAST('1.5' AS FLOAT), CAST(1.567 AS DECIMAL(10, 1))",
        rows=[[1.5, 1.5, 1.6]],
    ),
    Q(
        "SELECT CAST(1 AS TINYINT), CAST(1 AS SMALLINT), CAST(1 AS BOOLEAN), CAST(TRUE AS INT)",
        rows=[[1, 1, True, 1]],
    ),
    Q(
        "SELECT CAST('abcd' AS VARCHAR(2)), CAST('ab' AS CHAR(2)), CAST('abc' AS STRING)",
        rows=[["ab", "ab", "abc"]],
    ),
    Q(
        "SELECT CAST(CAST('ab' AS BYTES) AS STRING), CAST(CAST('ab' AS VARBINARY(4)) AS STRING)",
        rows=[["ab", "ab"]],
    ),
    Q(
        "SELECT CAST('2024-01-01' AS DATE), CAST('10:30:00' AS TIME), CAST('2024-01-01 10:00:00.123' AS TIMESTAMP(3))",
        rows=[["2024-01-01", "10:30:00", "2024-01-01T10:00:00.123"]],
    ),
    Q("SELECT CAST(TO_TIMESTAMP_LTZ(0, 0) AS TIMESTAMP_LTZ(3)) IS NOT NULL", rows=[[True]]),
    Q(
        "SELECT CAST(TIMESTAMP '2024-01-01 00:00:00' AS TIMESTAMP(3) WITH LOCAL TIME ZONE) IS NOT NULL",
        "SELECT CAST(TIMESTAMP '2024-01-01 00:00:00' AS TIMESTAMP_LTZ(3)) IS NOT NULL",
        rows=[[True]],
    ),
    Q("SELECT TRY_CAST('x' AS INT), TRY_CAST('7' AS INT)", rows=[[None, 7]]),
    Q("SELECT CAST(ROW(1, 'a') AS ROW<a INT, b STRING>)", rows=[[{"a": 1, "b": "a"}]]),
    Q(
        "SELECT CAST(ARRAY[1, 2] AS ARRAY<BIGINT>), CAST(MAP['a', 1] AS MAP<STRING, BIGINT>)",
        rows=[[[1, 2], {"a": 1}]],
    ),
    Q("SELECT CAST(NULL AS MULTISET<INT>) IS NULL", rows=[[True]]),
    Q(
        "SELECT DATE '2024-01-01', TIME '10:00:00', TIMESTAMP '2024-01-01 10:00:00'",
        rows=[["2024-01-01", "10:00:00", "2024-01-01T10:00:00"]],
    ),
    # Arrays, maps and rows
    Q("SELECT ARRAY[1, 2, 3][2], CARDINALITY(ARRAY[1, 2, 3]), ELEMENT(ARRAY[7])", rows=[[2, 3, 7]]),
    Q("SELECT MAP['a', 1, 'b', 2]['b'], CARDINALITY(MAP['a', 1])", rows=[[2, 1]]),
    Q(
        "SELECT ROW(1, 'a'), (ROW(1, 'a')).EXPR$1",
        "SELECT ROW(1, 'a'), (ROW(1, 'a')).EXPR$1",
        rows=[[{"EXPR$0": 1, "EXPR$1": "a"}, "a"]],
    ),
    Q(
        "SELECT name, tags[1], attrs['tier'] FROM profiles ORDER BY name",
        rows=[["alice", "new", "gold"], ["bob", "old", "silver"]],
    ),
    Q(
        "SELECT ARRAY_CONTAINS(tags, 'vip'), ARRAY_JOIN(tags, '+') FROM profiles WHERE name = 'alice'",
        rows=[[True, "new+vip"]],
    ),
    Q(
        "SELECT name, tag FROM profiles CROSS JOIN UNNEST(tags) AS t (tag) ORDER BY name, tag",
        "SELECT name, tag FROM profiles CROSS JOIN UNNEST(tags) AS t(tag) ORDER BY name, tag",
        rows=[["alice", "new"], ["alice", "vip"], ["bob", "old"]],
    ),
    Q(
        "SELECT k, v FROM profiles CROSS JOIN UNNEST(attrs) AS t(k, v) WHERE name = 'bob'",
        rows=[["tier", "silver"]],
    ),
    # Strings
    Q(
        "SELECT CHAR_LENGTH('abc'), CHARACTER_LENGTH('abcd'), UPPER('a'), LOWER('A')",
        "SELECT CHAR_LENGTH('abc'), CHAR_LENGTH('abcd'), UPPER('a'), LOWER('A')",
        rows=[[3, 4, "A", "a"]],
    ),
    Q(
        "SELECT POSITION('c' IN 'abc'), POSITION('z' IN 'abc'), LOCATE('b', 'abcb', 3)",
        rows=[[3, 0, 4]],
    ),
    Q(
        "SELECT LOCATE('b', 'abc'), INSTR('abc', 'c')",
        "SELECT POSITION('b' IN 'abc'), POSITION('c' IN 'abc')",
        rows=[[2, 3]],
    ),
    Q(
        "SELECT SUBSTRING('abcdef', 2, 3), SUBSTRING('abcdef', 3), SUBSTRING('abcdef', -2)",
        rows=[["bcd", "cdef", "ef"]],
    ),
    Q(
        "SELECT SUBSTRING('abcdef' FROM 2 FOR 3), SUBSTR('abcdef', 2, 2)",
        "SELECT SUBSTRING('abcdef', 2, 3), SUBSTRING('abcdef', 2, 2)",
        rows=[["bcd", "bc"]],
    ),
    Q(
        "SELECT TRIM('  a  '), TRIM(LEADING 'x' FROM 'xxa'), LTRIM('  a'), RTRIM('a  ')",
        rows=[["a", "a", "a", "a"]],
    ),
    Q(
        "SELECT LPAD('7', 3, '0'), RPAD('7', 3, '0'), REPEAT('ab', 2), REVERSE('abc')",
        rows=[["007", "700", "abab", "cba"]],
    ),
    Q(
        "SELECT REPLACE('abc', 'b', 'x'), INITCAP('hello world'), LEFT('abc', 2), RIGHT('abc', 2)",
        rows=[["axc", "Hello World", "ab", "bc"]],
    ),
    Q("SELECT SPLIT_INDEX('a,b,c', ',', 1), SPLIT('a.b', '.')", rows=[["b", ["a", "b"]]]),
    # Without an index, REGEXP_EXTRACT returns the whole match (Hive's returns group 1).
    Q(
        "SELECT REGEXP_EXTRACT('ab12', '([a-z]+)([0-9]+)', 2), REGEXP_EXTRACT('ab12', '([a-z]+)([0-9]+)')",
        rows=[["12", "ab12"]],
    ),
    Q("SELECT REGEXP_REPLACE('a1b2', '[0-9]', ''), REGEXP('abc', '^a')", rows=[["ab", True]]),
    Q(
        "SELECT MD5('a'), TO_BASE64('a'), FROM_BASE64('YQ=='), ASCII('a'), CHR(97)",
        rows=[["0cc175b9c0f1b6a831c399e269772661", "YQ==", "a", 97, "a"]],
    ),
    Q("SELECT STR_TO_MAP('a=1,b=2')['b'], STR_TO_MAP('a:1;b:2', ';', ':')['a']", rows=[["2", "1"]]),
    Q(
        "SELECT PARSE_URL('http://x.com/p?q=1', 'HOST'), PARSE_URL('http://x.com/p?q=1', 'QUERY', 'q')",
        rows=[["x.com", "1"]],
    ),
    # JSON
    Q(
        "SELECT JSON_VALUE(payload, '$.age'), JSON_QUERY(payload, '$.langs') FROM profiles WHERE name = 'alice'",
        rows=[["31", '["en","fr"]']],
    ),
    Q(
        "SELECT JSON_VALUE(payload, '$.age' RETURNING INT) FROM profiles WHERE name = 'bob'",
        rows=[[45]],
    ),
    Q(
        "SELECT JSON_EXISTS(payload, '$.age'), payload IS JSON FROM profiles WHERE name = 'bob'",
        rows=[[True, True]],
    ),
    Q(
        "SELECT JSON_OBJECT('a' VALUE 1), JSON_ARRAY(1, 2), JSON_STRING(1)",
        rows=[['{"a":1}', "[1,2]", "1"]],
    ),
    # Dates and times
    Q(f"SELECT DATE_FORMAT({TS}, 'yyyy/MM/dd HH:mm')", rows=[["2024/01/01 10:00"]]),
    Q(
        "SELECT TO_TIMESTAMP('2024-01-01 10:00:00'), TO_TIMESTAMP('01/02/2024', 'dd/MM/yyyy')",
        rows=[["2024-01-01T10:00:00", "2024-02-01T00:00:00"]],
    ),
    Q(
        "SELECT TO_DATE('2024-03-15'), TO_DATE('20240315', 'yyyyMMdd')",
        rows=[["2024-03-15", "2024-03-15"]],
    ),
    Q(
        "SELECT UNIX_TIMESTAMP('2024-01-01 00:00:00'), UNIX_TIMESTAMP('2024-01-01', 'yyyy-MM-dd')",
        rows=[[1704067200, 1704067200]],
    ),
    Q(
        "SELECT FROM_UNIXTIME(0), FROM_UNIXTIME(86400, 'yyyy-MM-dd')",
        rows=[["1970-01-01 00:00:00", "1970-01-02"]],
    ),
    Q(
        "SELECT TO_TIMESTAMP_LTZ(0, 3), TO_TIMESTAMP_LTZ(86400, 0)",
        rows=[["1970-01-01T00:00:00Z", "1970-01-02T00:00:00Z"]],
    ),
    Q(
        f"SELECT TIMESTAMPDIFF(DAY, {TS}, {TS2}), TIMESTAMPDIFF(HOUR, {TS}, {TS2}), TIMESTAMPDIFF(MONTH, DATE '2024-01-31', DATE '2024-02-29')",
        rows=[[4, 98, 1]],
    ),
    Q(
        f"SELECT TIMESTAMPADD(DAY, 1, {TS}), TIMESTAMPADD(MINUTE, -30, {TS}), TIMESTAMPADD(MONTH, 1, DATE '2024-01-31')",
        rows=[["2024-01-02T10:00:00", "2024-01-01T09:30:00", "2024-02-29"]],
    ),
    Q(
        f"SELECT {TS} + INTERVAL '1' HOUR, DATE '2024-03-31' - INTERVAL '1' MONTH, {TS} - INTERVAL '1 02:00:00' DAY TO SECOND",
        rows=[["2024-01-01T11:00:00", "2024-02-29", "2023-12-31T08:00:00"]],
    ),
    Q(
        f"SELECT FLOOR({TS2} TO DAY), CEIL({TS2} TO HOUR), FLOOR(DATE '2024-03-15' TO MONTH)",
        rows=[["2024-01-05T00:00:00", "2024-01-05T13:00:00", "2024-03-01"]],
    ),
    Q(
        f"SELECT EXTRACT(YEAR FROM {TS2}), EXTRACT(MONTH FROM {TS2}), EXTRACT(DOW FROM DATE '2024-01-07'), EXTRACT(EPOCH FROM {TS})",
        rows=[[2024, 1, 1, 1704103200]],
    ),
    Q(
        f"SELECT YEAR({TS2}), QUARTER({TS2}), MONTH({TS2}), DAYOFMONTH({TS2}), HOUR({TS2}), MINUTE({TS2}), SECOND({TS2})",
        rows=[[2024, 1, 1, 5, 12, 30, 0]],
    ),
    Q(
        "SELECT DAYOFWEEK(DATE '2024-01-07'), DAYOFYEAR(DATE '2024-02-01'), WEEK(DATE '2024-01-08')",
        rows=[[1, 32, 2]],
    ),
    Q(
        "SELECT CURRENT_DATE IS NOT NULL, CURRENT_TIMESTAMP IS NOT NULL, LOCALTIMESTAMP IS NOT NULL, NOW() IS NOT NULL",
        "SELECT CURRENT_DATE IS NOT NULL, CURRENT_TIMESTAMP IS NOT NULL, LOCALTIMESTAMP IS NOT NULL, NOW() IS NOT NULL",
        rows=[[True, True, True, True]],
    ),
    Q(
        "SELECT CURRENT_TIME IS NOT NULL, LOCALTIME IS NOT NULL, CURRENT_ROW_TIMESTAMP() IS NOT NULL",
        rows=[[True, True, True]],
    ),
    Q(
        "SELECT INTERVAL '2' HOUR, INTERVAL '10' MINUTES",
        "SELECT INTERVAL '2' HOUR, INTERVAL '10' MINUTE",
        rows=[[7200000, 600000]],
    ),
    # Math
    Q(
        "SELECT ABS(-1), CEIL(1.2), FLOOR(1.8), ROUND(1.25, 1), TRUNCATE(1.29, 1), SIGN(-2)",
        rows=[[1, 2, 1, 1.3, 1.2, -1]],
    ),
    Q(
        "SELECT POWER(2, 3), SQRT(16), EXP(0), LN(1), LOG10(1000), LOG2(8), LOG(2, 8), LOG(1)",
        "SELECT POWER(2, 3), SQRT(16), EXP(0), LN(1), LOG10(1000), LOG2(8), LOG2(8), LN(1)",
        rows=[[8.0, 4.0, 1.0, 0.0, 3.0, 3.0, 3.0, 0.0]],
    ),
    Q("SELECT GREATEST(1, 3, 2), LEAST(1, 3, 2), PI() > 3, RAND() < 1", rows=[[3, 1, True, True]]),
    # Aggregation
    Q(
        "SELECT COUNT(*), COUNT(DISTINCT customer), SUM(quantity), AVG(quantity), MIN(price), MAX(price) FROM orders",
        rows=[[5, 3, 15, 3, 1.5, 3.0]],
    ),
    Q(
        "SELECT customer, SUM(price * quantity) AS total FROM orders GROUP BY customer HAVING SUM(quantity) > 3 ORDER BY customer",
        rows=[["alice", 18.0], ["bob", 9.0]],
    ),
    Q(
        "SELECT STDDEV_POP(quantity), STDDEV_SAMP(quantity), VAR_POP(quantity), VAR_SAMP(quantity) FROM orders",
        rows=[[1, 1, 2, 2]],
    ),
    Q(
        "SELECT COUNT(*) FILTER (WHERE quantity > 2), SUM(quantity) FILTER (WHERE currency = 'EUR') FROM orders",
        "SELECT COUNT(*) FILTER(WHERE quantity > 2), SUM(quantity) FILTER(WHERE currency = 'EUR') FROM orders",
        rows=[[3, 5]],
    ),
    Q(
        "SELECT customer, LISTAGG(product), LISTAGG(product, '|') FROM orders GROUP BY customer ORDER BY customer",
        rows=[
            ["alice", "apple,pear", "apple|pear"],
            ["bob", "pear,apple", "pear|apple"],
            ["carol", "fig", "fig"],
        ],
    ),
    Q(
        "SELECT ARRAY_AGG(product), COLLECT(customer) FROM orders WHERE currency = 'GBP'",
        rows=[[["fig"], {"carol": 1}]],
    ),
    Q(
        "SELECT FIRST_VALUE(product), LAST_VALUE(product) FROM orders WHERE customer = 'alice'",
        rows=[["apple", "pear"]],
    ),
    Q("SELECT APPROX_COUNT_DISTINCT(customer) FROM orders", rows=[[3]]),
    Q(
        "SELECT customer, product, SUM(quantity) FROM orders WHERE currency <> 'GBP' GROUP BY ROLLUP (customer, product)",
        "SELECT customer, product, SUM(quantity) FROM orders WHERE currency <> 'GBP' GROUP BY ROLLUP (customer, product)",
    ),
    Q(
        "SELECT currency, COUNT(*) FROM orders GROUP BY GROUPING SETS ((currency), ()) ORDER BY currency",
        rows=[[None, 5], ["EUR", 2], ["GBP", 1], ["USD", 2]],
    ),
    Q(
        "SELECT customer, GROUPING(customer), COUNT(*) FROM orders GROUP BY CUBE (customer) ORDER BY customer",
        rows=[[None, 1, 5], ["alice", 0, 2], ["bob", 0, 2], ["carol", 0, 1]],
    ),
    # Query structure
    Q(
        "WITH big AS (SELECT * FROM orders WHERE quantity > 2) SELECT customer, COUNT(*) FROM big GROUP BY customer ORDER BY customer",
        rows=[["alice", 1], ["bob", 1], ["carol", 1]],
    ),
    Q(
        "SELECT o.order_id, c.country FROM orders AS o JOIN customers AS c ON o.customer = c.name WHERE o.order_id < 3 ORDER BY o.order_id",
        rows=[[1, "US"], [2, "DE"]],
    ),
    Q(
        "SELECT c.name, COUNT(o.order_id) FROM customers AS c LEFT JOIN orders AS o ON o.customer = c.name GROUP BY c.name ORDER BY c.name",
        rows=[["alice", 2], ["bob", 2], ["carol", 1], ["dave", 0]],
    ),
    Q(
        "SELECT c.name FROM orders AS o FULL OUTER JOIN customers AS c ON o.customer = c.name WHERE o.order_id IS NULL",
        rows=[["dave"]],
    ),
    Q(
        "SELECT name FROM customers WHERE name IN (SELECT customer FROM orders WHERE currency = 'EUR')",
        rows=[["bob"]],
    ),
    Q(
        "SELECT name FROM customers WHERE name NOT IN (SELECT customer FROM orders)",
        rows=[["dave"]],
    ),
    Q(
        "SELECT name FROM customers WHERE EXISTS (SELECT 1 FROM orders WHERE quantity > 4) AND country = 'UK'",
        "SELECT name FROM customers WHERE EXISTS(SELECT 1 FROM orders WHERE quantity > 4) AND country = 'UK'",
        rows=[["carol"]],
    ),
    Q(
        "SELECT customer FROM orders WHERE currency = 'USD' UNION SELECT name FROM customers WHERE country = 'UK'",
        rows=[["alice"], ["carol"]],
    ),
    Q(
        "SELECT customer FROM orders UNION ALL SELECT name FROM customers EXCEPT SELECT 'dave'",
        rows=[["alice"], ["bob"], ["carol"]],
    ),
    Q(
        "SELECT name FROM customers INTERSECT SELECT customer FROM orders WHERE quantity > 3",
        rows=[["alice"], ["bob"]],
    ),
    Q("SELECT order_id FROM orders ORDER BY order_id DESC LIMIT 2", rows=[[5], [4]]),
    Q("SELECT order_id FROM orders ORDER BY order_id LIMIT 2 OFFSET 1", rows=[[2], [3]]),
    Q(
        "SELECT order_id FROM orders ORDER BY order_id FETCH FIRST 1 ROWS ONLY",
        "SELECT order_id FROM orders ORDER BY order_id LIMIT 1",
        rows=[[1]],
    ),
    Q(
        "SELECT DISTINCT customer FROM orders ORDER BY customer NULLS LAST",
        rows=[["alice"], ["bob"], ["carol"]],
    ),
    Q(
        "SELECT * FROM (VALUES (1, 'a'), (2, 'b')) AS t (x, y) WHERE x > 1",
        "SELECT * FROM (VALUES (1, 'a'), (2, 'b')) AS t(x, y) WHERE x > 1",
        rows=[[2, "b"]],
    ),
    # Window functions
    Q(
        "SELECT order_id, ROW_NUMBER() OVER (PARTITION BY customer ORDER BY order_time) FROM orders ORDER BY order_id",
        rows=[[1, 1], [2, 1], [3, 2], [4, 1], [5, 2]],
    ),
    Q(
        "SELECT order_id, RANK() OVER (ORDER BY price), DENSE_RANK() OVER (ORDER BY price) FROM orders ORDER BY order_id",
        rows=[[1, 1, 1], [2, 4, 3], [3, 4, 3], [4, 3, 2], [5, 1, 1]],
    ),
    Q(
        "SELECT order_id, LAG(quantity) OVER (ORDER BY order_id), LEAD(quantity, 1) OVER (ORDER BY order_id) FROM orders ORDER BY order_id",
        rows=[[1, None, 1], [2, 2, 5], [3, 1, 3], [4, 5, 4], [5, 3, None]],
    ),
    Q(
        "SELECT order_id, SUM(quantity) OVER (ORDER BY order_id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM orders ORDER BY order_id",
        rows=[[1, 2], [2, 3], [3, 6], [4, 8], [5, 7]],
    ),
    Q(
        "SELECT * FROM (SELECT customer, product, ROW_NUMBER() OVER (PARTITION BY customer ORDER BY quantity DESC) AS rn FROM orders) WHERE rn = 1 ORDER BY customer",
        rows=[["alice", "pear", 1], ["bob", "apple", 1], ["carol", "fig", 1]],
    ),
    Q(
        "SELECT order_id, NTILE(2) OVER (ORDER BY order_id) FROM orders ORDER BY order_id",
        rows=[[1, 1], [2, 1], [3, 1], [4, 2], [5, 2]],
    ),
    Q(
        "SELECT order_id, SUM(amount) OVER (PARTITION BY currency ORDER BY order_time RANGE BETWEEN INTERVAL '1' HOUR PRECEDING AND CURRENT ROW) FROM order_stream",
        mode="stream",
    ),
    Q(
        "SELECT order_id, COUNT(*) OVER w FROM order_stream WINDOW w AS (PARTITION BY currency ORDER BY proc_time ROWS BETWEEN 10 PRECEDING AND CURRENT ROW)",
        mode="stream",
    ),
    # Window table-valued functions
    Q(
        "SELECT window_start, window_end, SUM(price * quantity) FROM TABLE(TUMBLE(TABLE orders, DESCRIPTOR(order_time), INTERVAL '10' MINUTE)) GROUP BY window_start, window_end ORDER BY window_start",
        rows=[
            ["2024-01-01T10:00:00", "2024-01-01T10:10:00", 6.0],
            ["2024-01-01T10:10:00", "2024-01-01T10:20:00", 15.0],
            ["2024-01-01T10:30:00", "2024-01-01T10:40:00", 6.75],
            ["2024-01-01T11:00:00", "2024-01-01T11:10:00", 6.0],
        ],
    ),
    Q(
        "SELECT window_start, COUNT(*) FROM TABLE(TUMBLE(TABLE events, DESCRIPTOR(ts), INTERVAL '10' MINUTES)) GROUP BY window_start, window_end",
        "SELECT window_start, COUNT(*) FROM TABLE(TUMBLE(TABLE events, DESCRIPTOR(ts), INTERVAL '10' MINUTE)) GROUP BY window_start, window_end",
        rows=[["2024-01-01T00:00:00", 9], ["2024-01-01T00:10:00", 10], ["2024-01-01T00:20:00", 1]],
    ),
    Q(
        "SELECT window_start, window_end, COUNT(*) FROM TABLE(HOP(TABLE orders, DESCRIPTOR(order_time), INTERVAL '30' MINUTE, INTERVAL '1' HOUR)) GROUP BY window_start, window_end",
        rows=[
            ["2024-01-01T09:30:00", "2024-01-01T10:30:00", 3],
            ["2024-01-01T10:00:00", "2024-01-01T11:00:00", 4],
            ["2024-01-01T10:30:00", "2024-01-01T11:30:00", 2],
            ["2024-01-01T11:00:00", "2024-01-01T12:00:00", 1],
        ],
    ),
    Q(
        "SELECT window_start, window_end, SUM(quantity) FROM TABLE(CUMULATE(TABLE orders, DESCRIPTOR(order_time), INTERVAL '10' MINUTE, INTERVAL '30' MINUTE)) GROUP BY window_start, window_end",
        rows=[
            ["2024-01-01T10:00:00", "2024-01-01T10:10:00", 3],
            ["2024-01-01T10:00:00", "2024-01-01T10:20:00", 8],
            ["2024-01-01T10:00:00", "2024-01-01T10:30:00", 8],
            ["2024-01-01T10:30:00", "2024-01-01T10:40:00", 3],
            ["2024-01-01T10:30:00", "2024-01-01T10:50:00", 3],
            ["2024-01-01T10:30:00", "2024-01-01T11:00:00", 3],
            ["2024-01-01T11:00:00", "2024-01-01T11:10:00", 4],
            ["2024-01-01T11:00:00", "2024-01-01T11:20:00", 4],
            ["2024-01-01T11:00:00", "2024-01-01T11:30:00", 4],
        ],
    ),
    Q(
        "SELECT window_start, kind, COUNT(*) FROM TABLE(TUMBLE(DATA => TABLE events, TIMECOL => DESCRIPTOR(ts), SIZE => INTERVAL '10' MINUTE)) GROUP BY window_start, window_end, kind",
        rows=[
            ["2024-01-01T00:00:00", "even", 4],
            ["2024-01-01T00:00:00", "odd", 5],
            ["2024-01-01T00:10:00", "even", 5],
            ["2024-01-01T00:10:00", "odd", 5],
            ["2024-01-01T00:20:00", "even", 1],
        ],
    ),
    Q(
        "SELECT order_id, window_start FROM TABLE(TUMBLE(TABLE orders, DESCRIPTOR(order_time), INTERVAL '1' HOUR)) WHERE quantity > 3",
        rows=[[3, "2024-01-01T10:00:00"], [5, "2024-01-01T11:00:00"]],
    ),
    Q(
        "SELECT * FROM (SELECT window_start, customer, SUM(quantity) AS q, ROW_NUMBER() OVER (PARTITION BY window_start, window_end ORDER BY SUM(quantity) DESC) AS rn FROM TABLE(TUMBLE(TABLE orders, DESCRIPTOR(order_time), INTERVAL '1' HOUR)) GROUP BY window_start, window_end, customer) WHERE rn <= 1",
        rows=[["2024-01-01T10:00:00", "alice", 7, 1], ["2024-01-01T11:00:00", "bob", 4, 1]],
    ),
    Q(
        "SELECT window_start, currency, COUNT(*) FROM TABLE(SESSION(TABLE order_stream PARTITION BY currency, DESCRIPTOR(order_time), INTERVAL '5' MINUTE)) GROUP BY window_start, window_end, currency",
        mode="stream",
    ),
    # Temporal joins, hints, pattern recognition
    Q(
        "SELECT o.order_id, o.amount * r.rate FROM order_stream AS o JOIN rates FOR SYSTEM_TIME AS OF o.order_time AS r ON o.currency = r.currency",
        mode="stream",
    ),
    Q(
        "SELECT o.order_id, r.rate FROM order_stream AS o LEFT JOIN rates FOR SYSTEM_TIME AS OF o.order_time AS r ON o.currency = r.currency",
        mode="stream",
    ),
    Q(
        "SELECT COUNT(*) FROM events /*+ OPTIONS('number-of-rows'='5') */",
        "SELECT COUNT(*) FROM events /*+ OPTIONS('number-of-rows' = '5') */",
        rows=[[5]],
    ),
    Q(
        "SELECT COUNT(*) FROM events /*+ OPTIONS('number-of-rows' = '3') */ AS e WHERE e.id > 1",
        rows=[[2]],
    ),
    Q(
        "SELECT /*+ BROADCAST(c) */ o.order_id FROM orders AS o JOIN customers AS c ON o.customer = c.name WHERE c.country = 'UK'",
        rows=[[4]],
    ),
    Q(
        "SELECT /*+ SHUFFLE_HASH(o) */ COUNT(*) FROM orders AS o JOIN customers AS c ON o.customer = c.name",
        rows=[[5]],
    ),
    Q(
        "SELECT * FROM orders MATCH_RECOGNIZE (PARTITION BY customer ORDER BY order_time MEASURES FIRST(A.order_id) AS first_id, LAST(B.order_id) AS last_id ONE ROW PER MATCH AFTER MATCH SKIP PAST LAST ROW PATTERN (A B) DEFINE B AS B.quantity > A.quantity)",
        rows=[["alice", 1, 3], ["bob", 2, 5]],
    ),
    Q(
        "SELECT * FROM orders MATCH_RECOGNIZE (ORDER BY order_time MEASURES A.order_id AS a_id, B.order_id AS b_id ONE ROW PER MATCH AFTER MATCH SKIP TO NEXT ROW PATTERN (A B) DEFINE A AS A.currency = 'USD', B AS B.currency <> 'USD')",
        rows=[[1, 2], [3, 4]],
    ),
    Q(
        "SELECT id FROM events WHERE CURRENT_WATERMARK(ts) IS NULL OR ts > CURRENT_WATERMARK(ts)",
        mode="stream",
    ),
    # DDL and DML
    Q(
        "CREATE TABLE clicks (user_id BIGINT, url STRING, ts TIMESTAMP(3), WATERMARK FOR ts AS ts - INTERVAL '5' SECOND) WITH ('connector' = 'datagen')",
        mode="ddl",
    ),
    Q(
        "CREATE TABLE users (id BIGINT, name STRING, email STRING, PRIMARY KEY (id) NOT ENFORCED) WITH ('connector' = 'datagen', 'rows-per-second' = '1')",
        mode="ddl",
    ),
    Q(
        "CREATE TABLE payments (id BIGINT, amount DECIMAL(10, 2), fee AS amount * 0.01, created TIMESTAMP_LTZ(3), proc AS PROCTIME(), WATERMARK FOR created AS created - INTERVAL '1' MINUTE) WITH ('connector' = 'datagen')",
        mode="ddl",
    ),
    Q(
        "CREATE TABLE kafka_orders (id BIGINT, event_time TIMESTAMP_LTZ(3) METADATA FROM 'timestamp', `partition` BIGINT METADATA VIRTUAL, `offset` BIGINT METADATA VIRTUAL) WITH ('connector' = 'kafka', 'topic' = 'orders', 'properties.bootstrap.servers' = 'localhost:9092', 'format' = 'json')",
        mode="ddl",
    ),
    Q(
        "CREATE TABLE nested (id INT, tags ARRAY<STRING>, attrs MAP<STRING, INT>, address ROW<city STRING, zip STRING>, bag MULTISET<STRING>, `raw` BYTES) WITH ('connector' = 'blackhole')",
        mode="ddl",
    ),
    Q(
        "CREATE TABLE sales (id BIGINT, region STRING, dt STRING) PARTITIONED BY (dt) WITH ('connector' = 'filesystem', 'path' = '/tmp/sales', 'format' = 'csv')",
        mode="ddl",
    ),
    Q(
        "CREATE TEMPORARY VIEW big_orders AS SELECT order_id, customer FROM orders WHERE quantity > 3",
        mode="ddl",
    ),
    Q(
        "CREATE TABLE IF NOT EXISTS sink (customer STRING, total INT) WITH ('connector' = 'blackhole')",
        mode="ddl",
    ),
]

# SQL written for other engines that, generated as Flink SQL, must run on Flink
# and, where rows are given, return what the source dialect means.
#
# Timestamp literals from other dialects become casts, whose type follows the
# source: Spark's TIMESTAMP is zoned (TIMESTAMP_LTZ in Flink), Trino's carries a
# precision.
P_TS = "CAST('2024-01-01 10:00:00' AS TIMESTAMP)"
P_TS2 = "CAST('2024-01-05 12:30:00' AS TIMESTAMP)"
T_TS = "CAST('2024-01-01 10:00:00' AS TIMESTAMP(0))"
T_TS2 = "CAST('2024-01-05 12:30:00' AS TIMESTAMP(0))"
S_TS2 = "CAST('2024-01-05 12:30:00' AS TIMESTAMP_LTZ)"

CROSS = [
    # Division: Flink's INT / INT truncates, like Postgres and Trino; DuckDB and
    # Spark divide as doubles, and Spark returns NULL for a zero divisor where
    # Flink fails the job.
    X("postgres", "SELECT 7 / 2", "SELECT 7 / 2", [[3]]),
    X("trino", "SELECT 7 / 2, -7 / 2", "SELECT 7 / 2, -7 / 2", [[3, -3]]),
    X("duckdb", "SELECT 7 / 2", "SELECT CAST(7 AS DOUBLE) / 2", [[3.5]]),
    X("spark", "SELECT 7 / 2", "SELECT CAST(7 AS DOUBLE) / NULLIF(2, 0)", [[3.5]]),
    X("duckdb", "SELECT 7 // 2", "SELECT CAST(7 / 2 AS BIGINT)", [[3]]),
    X("spark", "SELECT 7 DIV 2", "SELECT CAST(7 / 2 AS BIGINT)", [[3]]),
    X(
        "spark",
        "SELECT order_id / (quantity - 2) FROM orders WHERE order_id = 1",
        "SELECT CAST(order_id AS DOUBLE) / NULLIF((quantity - 2), 0) FROM orders WHERE order_id = 1",
        [[None]],
    ),
    # String positions are 1-based everywhere here; the spellings differ.
    X(
        "postgres",
        "SELECT STRPOS('abc', 'c'), POSITION('z' IN 'abc')",
        "SELECT POSITION('c' IN 'abc'), POSITION('z' IN 'abc')",
        [[3, 0]],
    ),
    X("duckdb", "SELECT INSTR('abc', 'b')", "SELECT POSITION('b' IN 'abc')", [[2]]),
    X(
        "spark",
        "SELECT LOCATE('b', 'abcb', 3), INSTR('abc', 'c')",
        "SELECT LOCATE('b', 'abcb', 3), POSITION('c' IN 'abc')",
        [[4, 3]],
    ),
    X("trino", "SELECT STRPOS('abc', 'b')", "SELECT POSITION('b' IN 'abc')", [[2]]),
    X(
        "postgres",
        "SELECT SUBSTRING('abcdef' FROM 2 FOR 3), SUBSTR('abcdef', 3)",
        "SELECT SUBSTRING('abcdef', 2, 3), SUBSTRING('abcdef', 3)",
        [["bcd", "cdef"]],
    ),
    X(
        "duckdb",
        "SELECT LENGTH('abcd'), UPPER('a')",
        "SELECT CHAR_LENGTH('abcd'), UPPER('a')",
        [[4, "A"]],
    ),
    X("trino", "SELECT LENGTH('abc')", "SELECT CHAR_LENGTH('abc')", [[3]]),
    # CONCAT: Postgres skips NULL arguments; Flink's CONCAT returns NULL.
    X(
        "postgres",
        "SELECT CONCAT('a', NULL, 'b')",
        "SELECT CONCAT('a', COALESCE(NULL, ''), 'b')",
        [["ab"]],
    ),
    X(
        "postgres",
        "SELECT CONCAT(name, email) FROM customers WHERE name = 'bob'",
        "SELECT CONCAT(COALESCE(name, ''), COALESCE(email, '')) FROM customers WHERE name = 'bob'",
        [["bob"]],
    ),
    X(
        "spark",
        "SELECT CONCAT(name, email) FROM customers WHERE name = 'bob'",
        "SELECT CONCAT(name, email) FROM customers WHERE name = 'bob'",
        [[None]],
    ),
    X("postgres", "SELECT 'a' || 'b'", "SELECT 'a' || 'b'", [["ab"]]),
    X(
        "postgres",
        "SELECT name FROM customers WHERE name ILIKE 'A%'",
        "SELECT name FROM customers WHERE LOWER(name) LIKE LOWER('A%')",
        [["alice"]],
    ),
    X(
        "postgres",
        "SELECT name FROM customers WHERE name ~ '^c'",
        "SELECT name FROM customers WHERE REGEXP(name, '^c')",
        [["carol"]],
    ),
    X(
        "spark",
        "SELECT name FROM customers WHERE name RLIKE '^d'",
        "SELECT name FROM customers WHERE REGEXP(name, '^d')",
        [["dave"]],
    ),
    # REGEXP_EXTRACT without an index: DuckDB returns the match, Spark group 1.
    X(
        "duckdb",
        "SELECT REGEXP_EXTRACT('ab12', '[0-9]+')",
        "SELECT REGEXP_EXTRACT('ab12', '[0-9]+')",
        [["12"]],
    ),
    X(
        "spark",
        "SELECT REGEXP_EXTRACT('ab12', '([a-z]+)([0-9]+)')",
        "SELECT REGEXP_EXTRACT('ab12', '([a-z]+)([0-9]+)', 1)",
        [["ab"]],
    ),
    # Casts and types
    X(
        "postgres",
        "SELECT CAST(quantity AS VARCHAR), CAST(quantity AS TEXT) FROM orders WHERE order_id = 1",
        "SELECT CAST(quantity AS STRING), CAST(quantity AS STRING) FROM orders WHERE order_id = 1",
        [["2", "2"]],
    ),
    X(
        "postgres",
        "SELECT CAST('1' AS INTEGER), CAST('1.5' AS DOUBLE PRECISION), CAST('1' AS NUMERIC(5, 1))",
        "SELECT CAST('1' AS INT), CAST('1.5' AS DOUBLE), CAST('1' AS DECIMAL(5, 1))",
        [[1, 1.5, 1.0]],
    ),
    X(
        "postgres",
        "SELECT CAST('2024-01-01 10:00:00' AS TIMESTAMP), CAST('2024-01-01' AS DATE)",
        "SELECT CAST('2024-01-01 10:00:00' AS TIMESTAMP), CAST('2024-01-01' AS DATE)",
        [["2024-01-01T10:00:00", "2024-01-01"]],
    ),
    X(
        "postgres",
        "SELECT CAST(TIMESTAMP '2024-01-01 00:00:00' AS TIMESTAMPTZ) IS NOT NULL",
        "SELECT CAST(CAST('2024-01-01 00:00:00' AS TIMESTAMP) AS TIMESTAMP_LTZ) IS NOT NULL",
        [[True]],
    ),
    X("duckdb", "SELECT TRY_CAST('x' AS INTEGER)", "SELECT TRY_CAST('x' AS INT)", [[None]]),
    X(
        "spark",
        "SELECT CAST(CAST('ab' AS BINARY) AS STRING)",
        "SELECT CAST(CAST('ab' AS BYTES) AS STRING)",
        [["ab"]],
    ),
    X(
        "postgres",
        "SELECT CAST(CAST('ab' AS BYTEA) AS VARCHAR)",
        "SELECT CAST(CAST('ab' AS BYTES) AS STRING)",
        [["ab"]],
    ),
    X(
        "trino",
        "SELECT CAST(ROW(1, 'a') AS ROW(a INTEGER, b VARCHAR))",
        "SELECT CAST(ROW(1, 'a') AS ROW<a INT, b STRING>)",
        [[{"a": 1, "b": "a"}]],
    ),
    X(
        "spark",
        "SELECT CAST(NAMED_STRUCT('a', 1) AS STRUCT<a: BIGINT>)",
        "SELECT CAST(ROW(1) AS ROW<a BIGINT>)",
        [[{"a": 1}]],
    ),
    # Arrays: DuckDB, Trino and Flink count from 1, Spark's ARRAY(...)[i] from 0.
    X("duckdb", "SELECT [1, 2, 3][2]", "SELECT ARRAY[1, 2, 3][2]", [[2]]),
    X(
        "spark",
        "SELECT ARRAY(1, 2, 3)[1], SIZE(ARRAY(1, 2))",
        "SELECT ARRAY[1, 2, 3][2], CARDINALITY(ARRAY[1, 2])",
        [[2, 2]],
    ),
    X(
        "trino",
        "SELECT CARDINALITY(ARRAY[1, 2]), ARRAY[1, 2][1]",
        "SELECT CARDINALITY(ARRAY[1, 2]), ARRAY[1, 2][1]",
        [[2, 1]],
    ),
    # Dates and times
    X(
        "postgres",
        f"SELECT DATE_TRUNC('month', {TS2})",
        f"SELECT FLOOR({P_TS2} TO MONTH)",
        [["2024-01-01T00:00:00"]],
    ),
    X(
        "duckdb",
        f"SELECT DATE_TRUNC('hour', {TS2})",
        f"SELECT FLOOR({P_TS2} TO HOUR)",
        [["2024-01-05T12:00:00"]],
    ),
    X(
        "trino",
        f"SELECT DATE_TRUNC('day', {TS2})",
        f"SELECT FLOOR({T_TS2} TO DAY)",
        [["2024-01-05T00:00:00"]],
    ),
    X(
        "spark",
        f"SELECT DATE_TRUNC('YEAR', {TS2}) IS NOT NULL",
        f"SELECT FLOOR({S_TS2} TO YEAR) IS NOT NULL",
        [[True]],
    ),
    X(
        "trino",
        f"SELECT DATE_DIFF('day', {TS}, {TS2})",
        f"SELECT TIMESTAMPDIFF(DAY, {T_TS}, {T_TS2})",
        [[4]],
    ),
    X(
        "duckdb",
        "SELECT DATE_DIFF('day', DATE '2024-01-01', DATE '2024-03-01')",
        "SELECT TIMESTAMPDIFF(DAY, CAST('2024-01-01' AS DATE), CAST('2024-03-01' AS DATE))",
        [[60]],
    ),
    X(
        "spark",
        "SELECT DATEDIFF(DATE '2024-01-10', DATE '2024-01-01')",
        "SELECT TIMESTAMPDIFF(DAY, CAST('2024-01-01' AS DATE), CAST('2024-01-10' AS DATE))",
        [[9]],
    ),
    X(
        "trino",
        f"SELECT DATE_ADD('hour', 3, {TS})",
        f"SELECT TIMESTAMPADD(HOUR, 3, {T_TS})",
        [["2024-01-01T13:00:00"]],
    ),
    X(
        "spark",
        "SELECT DATE_ADD(DATE '2024-01-31', 1)",
        "SELECT TIMESTAMPADD(DAY, 1, CAST('2024-01-31' AS DATE))",
        [["2024-02-01"]],
    ),
    X(
        "postgres",
        f"SELECT {TS} + INTERVAL '2 hours'",
        f"SELECT {P_TS} + INTERVAL '2' HOUR",
        [["2024-01-01T12:00:00"]],
    ),
    X(
        "postgres",
        f"SELECT {TS} - INTERVAL '1 day'",
        f"SELECT {P_TS} - INTERVAL '1' DAY",
        [["2023-12-31T10:00:00"]],
    ),
    X(
        "postgres",
        f"SELECT EXTRACT(YEAR FROM {TS2}), EXTRACT(HOUR FROM {TS2})",
        f"SELECT EXTRACT(YEAR FROM {P_TS2}), EXTRACT(HOUR FROM {P_TS2})",
        [[2024, 12]],
    ),
    X(
        "spark",
        "SELECT DATE_FORMAT(order_time, 'yyyy-MM-dd') FROM orders WHERE order_id = 1",
        "SELECT DATE_FORMAT(order_time, 'yyyy-MM-dd') FROM orders WHERE order_id = 1",
        [["2024-01-01"]],
    ),
    X(
        "postgres",
        f"SELECT TO_CHAR({TS2}, 'YYYY-MM-DD HH24:MI')",
        f"SELECT DATE_FORMAT({P_TS2}, 'yyyy-MM-dd HH:mm')",
        [["2024-01-05 12:30"]],
    ),
    X(
        "duckdb",
        f"SELECT STRFTIME({TS2}, '%Y/%m/%d')",
        f"SELECT DATE_FORMAT({P_TS2}, 'yyyy/MM/dd')",
        [["2024/01/05"]],
    ),
    X(
        "duckdb",
        "SELECT STRPTIME('2024-01-05', '%Y-%m-%d')",
        "SELECT TO_TIMESTAMP('2024-01-05', 'yyyy-MM-dd')",
        [["2024-01-05T00:00:00"]],
    ),
    X(
        "postgres",
        "SELECT TO_TIMESTAMP('05/01/2024', 'DD/MM/YYYY')",
        "SELECT TO_TIMESTAMP('05/01/2024', 'dd/MM/yyyy')",
        [["2024-01-05T00:00:00"]],
    ),
    X(
        "duckdb",
        "SELECT TO_TIMESTAMP(0)",
        "SELECT TO_TIMESTAMP_LTZ(0, 0)",
        [["1970-01-01T00:00:00Z"]],
    ),
    X(
        "spark",
        "SELECT FROM_UNIXTIME(86400, 'yyyy-MM-dd')",
        "SELECT FROM_UNIXTIME(86400, 'yyyy-MM-dd')",
        [["1970-01-02"]],
    ),
    X(
        "postgres",
        "SELECT CURRENT_TIMESTAMP IS NOT NULL, CURRENT_DATE IS NOT NULL",
        "SELECT CURRENT_TIMESTAMP IS NOT NULL, CURRENT_DATE IS NOT NULL",
        [[True, True]],
    ),
    # Aggregates
    X(
        "postgres",
        "SELECT customer, STRING_AGG(product, ',') FROM orders WHERE customer = 'alice' GROUP BY customer",
        "SELECT customer, LISTAGG(product) FROM orders WHERE customer = 'alice' GROUP BY customer",
        [["alice", "apple,pear"]],
    ),
    X(
        "duckdb",
        "SELECT APPROX_COUNT_DISTINCT(customer) FROM orders",
        "SELECT APPROX_COUNT_DISTINCT(customer) FROM orders",
        [[3]],
    ),
    X(
        "trino",
        "SELECT APPROX_DISTINCT(customer) FROM orders",
        "SELECT APPROX_COUNT_DISTINCT(customer) FROM orders",
        [[3]],
    ),
    X(
        "postgres",
        "SELECT STDDEV(quantity), VARIANCE(quantity) FROM orders",
        "SELECT STDDEV(quantity), VAR_SAMP(quantity) FROM orders",
        [[1, 2]],
    ),
    X(
        "duckdb",
        "SELECT LIST(product) FROM orders WHERE currency = 'GBP'",
        "SELECT ARRAY_AGG(product) FROM orders WHERE currency = 'GBP'",
        [[["fig"]]],
    ),
    X(
        "postgres",
        "SELECT COUNT(*) FILTER (WHERE quantity > 2) FROM orders",
        "SELECT COUNT(*) FILTER(WHERE quantity > 2) FROM orders",
        [[3]],
    ),
    # NULL ordering: Flink sorts NULLs first ascending, Postgres last.
    X(
        "postgres",
        "SELECT name FROM customers ORDER BY email NULLS FIRST, name",
        "SELECT name FROM customers ORDER BY email, name NULLS LAST",
        [["bob"], ["alice"], ["carol"], ["dave"]],
    ),
    X(
        "postgres",
        "SELECT name FROM customers ORDER BY email DESC",
        "SELECT name FROM customers ORDER BY email DESC NULLS FIRST",
        [["bob"], ["dave"], ["carol"], ["alice"]],
    ),
    X(
        "mysql",
        "SELECT name FROM customers ORDER BY email",
        "SELECT name FROM customers ORDER BY email",
        [["bob"], ["alice"], ["carol"], ["dave"]],
    ),
    # Query shapes
    X(
        "postgres",
        "SELECT order_id FROM orders ORDER BY order_id LIMIT 2 OFFSET 3",
        "SELECT order_id FROM orders ORDER BY order_id NULLS LAST LIMIT 2 OFFSET 3",
        [[4], [5]],
    ),
    X(
        "trino",
        "SELECT order_id FROM orders ORDER BY order_id OFFSET 3 LIMIT 1",
        "SELECT order_id FROM orders ORDER BY order_id NULLS LAST LIMIT 1 OFFSET 3",
        [[4]],
    ),
    X(
        "duckdb",
        "SELECT customer, product FROM orders QUALIFY ROW_NUMBER() OVER (PARTITION BY customer ORDER BY quantity DESC) = 1 ORDER BY customer",
        "SELECT customer, product FROM (SELECT customer, product, ROW_NUMBER() OVER (PARTITION BY customer ORDER BY quantity DESC) AS _w FROM orders) AS _t WHERE _w = 1 ORDER BY customer NULLS LAST",
        [["alice", "pear"], ["bob", "apple"], ["carol", "fig"]],
    ),
    X(
        "postgres",
        "SELECT t.x FROM UNNEST(ARRAY[1, 2]) AS t(x)",
        "SELECT t.x FROM UNNEST(ARRAY[1, 2]) AS t(x)",
        [[1], [2]],
    ),
    X(
        "trino",
        "SELECT name, tag FROM profiles CROSS JOIN UNNEST(tags) AS t (tag) WHERE name = 'bob'",
        "SELECT name, tag FROM profiles CROSS JOIN UNNEST(tags) AS t(tag) WHERE name = 'bob'",
        [["bob", "old"]],
    ),
    X(
        "spark",
        "SELECT name, tag FROM profiles LATERAL VIEW EXPLODE(tags) t AS tag WHERE name = 'bob'",
        "SELECT name, tag FROM profiles CROSS JOIN UNNEST(tags) AS t(tag) WHERE name = 'bob'",
        [["bob", "old"]],
    ),
    X(
        "postgres",
        "SELECT o.order_id, c.country FROM orders o JOIN customers c ON o.customer = c.name WHERE o.order_id = 4",
        "SELECT o.order_id, c.country FROM orders AS o JOIN customers AS c ON o.customer = c.name WHERE o.order_id = 4",
        [[4, "UK"]],
    ),
    X(
        "duckdb",
        "WITH t AS (SELECT customer, SUM(quantity) AS q FROM orders GROUP BY customer) SELECT customer FROM t WHERE q > 5",
        "WITH t AS (SELECT customer, SUM(quantity) AS q FROM orders GROUP BY customer) SELECT customer FROM t WHERE q > 5",
        [["alice"]],
    ),
    # JSON
    X(
        "postgres",
        "SELECT payload ->> 'age' FROM profiles WHERE name = 'bob'",
        "SELECT JSON_VALUE(payload, '$.age') FROM profiles WHERE name = 'bob'",
        [["45"]],
    ),
    X(
        "trino",
        "SELECT JSON_EXTRACT_SCALAR(payload, '$.age') FROM profiles WHERE name = 'bob'",
        "SELECT JSON_VALUE(payload, '$.age') FROM profiles WHERE name = 'bob'",
        [["45"]],
    ),
    X(
        "spark",
        "SELECT GET_JSON_OBJECT(payload, '$.age') FROM profiles WHERE name = 'alice'",
        "SELECT JSON_VALUE(payload, '$.age') FROM profiles WHERE name = 'alice'",
        [["31"]],
    ),
    # Identifiers, strings and math
    X(
        "mysql",
        "SELECT `customer`, IFNULL(NULL, 1) FROM orders WHERE order_id = 1",
        "SELECT `customer`, COALESCE(NULL, 1) FROM orders WHERE order_id = 1",
        [["alice", 1]],
    ),
    X(
        "postgres",
        'SELECT "customer" FROM orders WHERE order_id = 1',
        "SELECT `customer` FROM orders WHERE order_id = 1",
        [["alice"]],
    ),
    X("postgres", "SELECT 'it''s'", "SELECT 'it''s'", [["it's"]]),
    X("spark", "SELECT 'it\\'s', \"dq\"", "SELECT 'it''s', 'dq'", [["it's", "dq"]]),
    X("postgres", "SELECT LOG(100), LN(1)", "SELECT LOG10(100), LN(1)", [[2.0, 0.0]]),
    X("spark", "SELECT LOG(2, 8), LN(1)", "SELECT LOG2(8), LN(1)", [[3.0, 0.0]]),
]
