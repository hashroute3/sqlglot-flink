"""Run the corpus through the dialect and against a live Flink SQL Gateway.

Usage: python scripts/live_check.py [--gateway http://127.0.0.1:8083] [-v]

For every corpus query it checks that Flink accepts the input, that the
dialect's output equals the expected SQL, that Flink accepts the output too,
and, where the corpus gives rows, that both return them. Batch queries run in
batch mode; streaming-only queries are planned with EXPLAIN in a streaming
session; DDL runs in a fresh session of its own.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import sqlglot

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "tests"))
from corpus import CROSS, NATIVE, SETUP  # noqa: E402
from gateway import FlinkError, Session, gateway_version  # noqa: E402


def transpile(sql: str, read: str) -> str:
    try:
        return sqlglot.transpile(sql, read=read, write="flink")[0]
    except sqlglot.errors.SqlglotError as error:
        return f"<{type(error).__name__}: {str(error).splitlines()[0]}>"


def _value(value: object) -> object:
    # Flink returns DECIMAL(10, 2) 3.00 as 3 and DOUBLE 3.0 as 3.0; compare
    # numbers by value, to 9 places.
    if isinstance(value, float):
        value = round(value, 9)
        return int(value) if value.is_integer() else value
    if isinstance(value, list):
        return [_value(v) for v in value]
    if isinstance(value, dict):
        return {k: _value(v) for k, v in value.items()}
    return value


def normalize(rows: list[list]) -> list[str]:
    """Rows as an order-independent list, so plans may emit them in any order."""
    return sorted(json.dumps(_value(row), sort_keys=True) for row in rows)


class Runner:
    """Sessions with the corpus tables, one per runtime mode."""

    def __init__(self, url: str) -> None:
        self.url = url
        self.sessions: dict[str, Session] = {}

    def session(self, mode: str) -> Session:
        runtime = "streaming" if mode == "stream" else "batch"
        if runtime not in self.sessions:
            session = Session(self.url, {"execution.runtime-mode": runtime})
            for statement in SETUP:
                session.execute(statement)
            self.sessions[runtime] = session
        return self.sessions[runtime]

    def run(self, sql: str, mode: str) -> list[list]:
        """Rows for a batch query; an empty list for planned or DDL statements."""
        if mode == "stream":
            self.session(mode).execute(f"EXPLAIN {sql}")
            return []
        if mode == "ddl":
            with Session(self.url, {"execution.runtime-mode": "batch"}) as session:
                for statement in SETUP:
                    session.execute(statement)
                session.execute(sql)
            return []
        return self.session(mode).execute(sql)

    def close(self) -> None:
        for session in self.sessions.values():
            session.close()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--gateway", default="http://127.0.0.1:8083")
    parser.add_argument("-v", "--verbose", action="store_true", help="print every query")
    args = parser.parse_args()
    print(f"Flink {gateway_version(args.gateway)}")
    runner = Runner(args.gateway)
    failures = 0
    checks = 0

    def check(label: str, sql: str, out: str, expected_out: str, rows, mode: str) -> None:
        nonlocal failures, checks
        checks += 1
        problems = []
        if out != expected_out:
            problems.append(f"generated {out}\n    expected  {expected_out}")
        got_out = None
        try:
            got_out = runner.run(out, mode)
        except FlinkError as error:
            problems.append(f"Flink rejected the output: {error}")
        if rows is not None and got_out is not None and normalize(got_out) != normalize(rows):
            problems.append(f"rows {got_out}\n    expected {rows}")
        if problems:
            failures += 1
            print(f"FAIL {label} [{mode}] {sql}")
            for problem in problems:
                print(f"    {problem}")
        elif args.verbose:
            print(f"ok   {label} [{mode}] {sql}")

    for q in NATIVE:
        try:
            before = runner.run(q.sql, q.mode)
        except FlinkError as error:
            checks += 1
            failures += 1
            print(f"FAIL native [{q.mode}] input rejected: {q.sql}\n    {error}")
            continue
        if q.rows is not None and normalize(before) != normalize(q.rows):
            checks += 1
            failures += 1
            print(f"FAIL native [{q.mode}] input rows {before}\n    expected {q.rows}\n    {q.sql}")
            continue
        out = transpile(q.sql, "flink")
        check("native", q.sql, out, q.out or q.sql, q.rows, q.mode)

    for x in CROSS:
        out = transpile(x.sql, x.read)
        check(f"cross[{x.read}]", x.sql, out, x.out, x.rows, x.mode)

    runner.close()
    print(f"\n{checks - failures}/{checks} passed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
