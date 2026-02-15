"""A small client for the Flink SQL Gateway REST API (v1), standard library only.

The live tests and ``scripts/live_check.py`` use it to open a session, submit a
statement and fetch its rows::

    with Session("http://127.0.0.1:8083") as session:
        session.execute("SET 'execution.runtime-mode' = 'batch'")
        rows = session.execute("SELECT 1 + 1")  # [[2]]

A statement Flink rejects raises :class:`FlinkError` with the root cause.
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.request

__all__ = ["FlinkError", "Session", "gateway_version"]


class FlinkError(Exception):
    """Flink rejected a statement, or the statement failed while it ran."""


def _request(url: str, body: dict | None = None, method: str | None = None) -> dict:
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(url, data, {"Content-Type": "application/json"})
    if method:
        request.method = method
    try:
        with urllib.request.urlopen(request, timeout=120) as response:
            return json.load(response)
    except urllib.error.HTTPError as error:
        raise FlinkError(_root_cause(error.read().decode(errors="replace"))) from None


def _root_cause(payload: str) -> str:
    """Pick the most specific message out of a gateway error response."""
    try:
        errors = json.loads(payload).get("errors", [])
    except ValueError:
        return payload[:500]
    text = "\n".join(errors)
    # The last "Caused by" line is the planner's or the runtime's own message.
    causes = [line for line in text.splitlines() if line.startswith("Caused by: ")]
    if causes:
        return causes[-1].removeprefix("Caused by: ")[:500]
    return text[:500]


def gateway_version(url: str) -> str:
    """The Flink version the gateway reports, such as ``2.3.0``."""
    return _request(url.rstrip("/") + "/v1/info")["version"]


class Session:
    """A gateway session. Statements in one session share their catalog."""

    def __init__(self, url: str, properties: dict[str, str] | None = None) -> None:
        self.url = url.rstrip("/")
        body = {"properties": properties or {}}
        self.handle = _request(f"{self.url}/v1/sessions", body)["sessionHandle"]

    def __enter__(self) -> Session:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        try:
            _request(f"{self.url}/v1/sessions/{self.handle}", method="DELETE")
        except (FlinkError, OSError):
            pass

    def execute(self, statement: str, timeout: float = 120) -> list[list]:
        """Run one statement and return all of its rows, as lists of values."""
        base = f"{self.url}/v1/sessions/{self.handle}"
        operation = _request(f"{base}/statements", {"statement": statement})["operationHandle"]
        next_uri: str | None = (
            f"/v1/sessions/{self.handle}/operations/{operation}/result/0?rowFormat=JSON"
        )
        rows: list[list] = []
        deadline = time.monotonic() + timeout
        try:
            while next_uri:
                result = _request(self.url + next_uri)
                kinds = result.get("resultKind")
                if result.get("resultType") == "NOT_READY":
                    if time.monotonic() > deadline:
                        raise FlinkError(f"timed out after {timeout}s")
                    time.sleep(0.1)
                    continue
                data = result.get("results", {}).get("data", [])
                rows.extend(row["fields"] for row in data if row.get("kind") == "INSERT")
                if kinds == "SUCCESS" or result.get("resultType") == "EOS":
                    break
                next_uri = result.get("nextResultUri")
        finally:
            try:
                _request(f"{base}/operations/{operation}/close", method="DELETE")
            except (FlinkError, OSError):
                pass
        return rows
