"""Checks against a running Flink SQL Gateway.

Set FLINK_GATEWAY_URL (for example http://127.0.0.1:8083) to run them; they
are skipped otherwise. ``tests/docker-compose.yml`` starts a suitable cluster.
"""

import os
import sys
from pathlib import Path

import pytest
import sqlglot

from corpus import CROSS, NATIVE

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
from live_check import Runner, normalize  # noqa: E402

GATEWAY = os.environ.get("FLINK_GATEWAY_URL", "")

pytestmark = [
    pytest.mark.live,
    pytest.mark.skipif(not GATEWAY, reason="FLINK_GATEWAY_URL is not set"),
]


@pytest.fixture(scope="module")
def runner():
    runner = Runner(GATEWAY)
    yield runner
    runner.close()


@pytest.mark.parametrize("q", NATIVE, ids=[q.sql[:70] for q in NATIVE])
def test_round_tripped_flink_sql_still_runs(runner, q):
    before = runner.run(q.sql, q.mode)
    if q.rows is not None:
        assert normalize(before) == normalize(q.rows), "the corpus query itself"
    out = sqlglot.transpile(q.sql, read="flink", write="flink")[0]
    after = runner.run(out, q.mode)
    if q.rows is not None:
        assert normalize(after) == normalize(q.rows), out


@pytest.mark.parametrize("x", CROSS, ids=[f"{x.read}: {x.sql[:60]}" for x in CROSS])
def test_other_dialects_run_on_flink(runner, x):
    """Flink must accept the SQL and, where rows are given, compute what the source meant."""
    out = sqlglot.transpile(x.sql, read=x.read, write="flink")[0]
    rows = runner.run(out, x.mode)
    if x.rows is not None:
        assert normalize(rows) == normalize(x.rows), out
