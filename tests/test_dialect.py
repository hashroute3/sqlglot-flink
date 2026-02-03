"""Unit tests for the Flink dialect. They need no Flink cluster."""

import pytest
import sqlglot
from sqlglot import exp

from corpus import CROSS, NATIVE
from sqlglot_flink import Flink


def flink(sql: str, read: str = "flink") -> str:
    return sqlglot.transpile(sql, read=read, write="flink")[0]


def test_registered_as_a_plugin_dialect():
    """The entry point makes the dialect available by name."""
    assert sqlglot.Dialect.get_or_raise("flink").__class__ is Flink


def test_corpus_size():
    assert len(NATIVE) >= 80


@pytest.mark.parametrize("q", NATIVE, ids=[q.sql[:70] for q in NATIVE])
def test_flink_sql_round_trips(q):
    assert flink(q.sql) == (q.out or q.sql)


@pytest.mark.parametrize("x", CROSS, ids=[f"{x.read}: {x.sql[:60]}" for x in CROSS])
def test_other_dialects_to_flink(x):
    assert flink(x.sql, read=x.read) == x.out


def test_output_round_trips_again():
    """Generated Flink SQL is a fixed point: generating it again changes nothing."""
    for q in NATIVE:
        out = flink(q.sql)
        assert flink(out) == out, q.sql


@pytest.mark.parametrize(
    "sql,write,expected",
    [
        ("SELECT FLOOR(ts TO DAY)", "duckdb", "SELECT DATE_TRUNC('DAY', ts)"),
        ("SELECT FLOOR(ts TO MONTH)", "postgres", "SELECT DATE_TRUNC('MONTH', ts)"),
        # Flink's one-argument LOG is the natural log.
        ("SELECT LOG(x)", "postgres", "SELECT LN(x)"),
        ("SELECT LOCATE('b', s)", "postgres", "SELECT POSITION('b' IN s)"),
        ("SELECT CHAR_LENGTH(s)", "duckdb", "SELECT LENGTH(s)"),
        # Flink arrays are 1-based; Spark's are 0-based.
        ("SELECT ARRAY[1, 2][1]", "spark", "SELECT ARRAY(1, 2)[0]"),
        ("SELECT ARRAY[1, 2][1]", "duckdb", "SELECT [1, 2][1]"),
        # REGEXP_EXTRACT without an index is the whole match, group 0.
        ("SELECT REGEXP_EXTRACT(s, 'a(b)')", "spark", "SELECT REGEXP_EXTRACT(s, 'a(b)', 0)"),
        ("SELECT LISTAGG(s)", "postgres", "SELECT STRING_AGG(s, ',')"),
        ("SELECT TO_TIMESTAMP(s)", "duckdb", "SELECT STRPTIME(s, '%Y-%m-%d %H:%M:%S')"),
        ("SELECT DATE_FORMAT(ts, 'yyyy-MM-dd')", "spark", "SELECT DATE_FORMAT(ts, 'yyyy-MM-dd')"),
        ("SELECT TIMESTAMPDIFF(DAY, a, b)", "trino", "SELECT DATE_DIFF('DAY', a, b)"),
        ("SELECT TIMESTAMPADD(HOUR, 1, ts)", "trino", "SELECT DATE_ADD('HOUR', 1, ts)"),
        ("SELECT STR_TO_MAP(s)", "spark", "SELECT STR_TO_MAP(s, ',', '=')"),
        ("SELECT TO_TIMESTAMP_LTZ(x, 3)", "duckdb", "SELECT EPOCH_MS(x)"),
        ("SELECT `a b` FROM t", "postgres", 'SELECT "a b" FROM t'),
        ("SELECT CAST(x AS STRING)", "postgres", "SELECT CAST(x AS TEXT)"),
    ],
)
def test_flink_to_other_dialects(sql, write, expected):
    assert sqlglot.transpile(sql, read="flink", write=write)[0] == expected


@pytest.mark.parametrize(
    "sql,expected",
    [
        # Length-less CHAR, VARCHAR, BINARY and VARBINARY are length 1 in Flink.
        ("SELECT CAST(x AS VARCHAR)", "SELECT CAST(x AS VARCHAR(1))"),
        ("SELECT CAST(x AS BINARY)", "SELECT CAST(x AS BINARY(1))"),
        ("SELECT CAST(x AS VARBINARY)", "SELECT CAST(x AS VARBINARY(1))"),
        (
            "SELECT CAST(x AS BYTES), CAST(x AS STRING)",
            "SELECT CAST(x AS BYTES), CAST(x AS STRING)",
        ),
        # Spark reads TIMESTAMP as zoned; Flink's TIMESTAMP has no zone.
        ("SELECT CAST(x AS TIMESTAMP(3))", "SELECT CAST(x AS TIMESTAMP(3))"),
        # Reserved words stay quoted; hints stay where Flink expects them.
        ("SELECT `value`, `raw` FROM t", "SELECT `value`, `raw` FROM t"),
        (
            "SELECT * FROM t /*+ OPTIONS('a'='b') */ AS x JOIN r FOR SYSTEM_TIME AS OF x.ts AS y ON x.k = y.k",
            "SELECT * FROM t /*+ OPTIONS('a' = 'b') */ AS x JOIN r FOR SYSTEM_TIME AS OF x.ts AS y ON x.k = y.k",
        ),
        (
            "SELECT * FROM t\n/*+ OPTIONS('a'='b') */\nWHERE x = 1",
            "SELECT * FROM t /*+ OPTIONS('a' = 'b') */ WHERE x = 1",
        ),
        # A plain comment is not a hint.
        ("SELECT * FROM t /* note */", "SELECT * FROM t /* note */"),
    ],
)
def test_flink_specific_forms(sql, expected):
    assert flink(sql) == expected


def test_window_tvf_arguments_are_parsed():
    tree = sqlglot.parse_one(
        "SELECT * FROM TABLE(SESSION(TABLE t PARTITION BY k, DESCRIPTOR(ts), INTERVAL '5' MINUTE))",
        read="flink",
    )
    session = tree.find(exp.Anonymous, bfs=False)
    assert session is not None
    table_arg = tree.find(exp.Table, bfs=False)
    assert table_arg is not None


def test_temporal_join_is_a_version():
    tree = sqlglot.parse_one(
        "SELECT * FROM o JOIN r FOR SYSTEM_TIME AS OF o.ts AS x ON o.k = x.k", read="flink"
    )
    version = tree.find(exp.Version)
    assert version is not None and version.expression.sql() == "o.ts"


def test_create_table_constraints():
    tree = sqlglot.parse_one(
        "CREATE TABLE t (id INT, ts TIMESTAMP(3), c AS id + 1, "
        "m TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL, "
        "WATERMARK FOR ts AS ts - INTERVAL '5' SECOND, PRIMARY KEY (id) NOT ENFORCED) "
        "WITH ('connector' = 'datagen')",
        read="flink",
    )
    assert tree.find(exp.WatermarkColumnConstraint) is not None
    assert tree.find(exp.ComputedColumnConstraint) is not None
    assert tree.find(exp.PrimaryKey) is not None


def test_cross_corpus_generates_without_unsupported_warnings():
    for x in CROSS:
        sqlglot.transpile(
            x.sql, read=x.read, write="flink", unsupported_level=sqlglot.ErrorLevel.RAISE
        )
