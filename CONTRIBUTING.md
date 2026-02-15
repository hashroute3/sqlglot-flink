# Contributing

Bug reports, translation fixes and new translations are welcome.

## Reporting a problem

Open an [issue](https://github.com/hashroute3/sqlglot-flink/issues) with:

- the SQL you transpiled, and the source and target dialects;
- the SQL sqlglot-flink wrote, and what you expected;
- the Flink version, if Flink rejected the query or returned a wrong result.

Feature requests use the same issue tracker. Security problems go through
private reporting instead; see [SECURITY.md](SECURITY.md).

## Sending a change

Changes are made through pull requests to `main`. Every pull request needs the
CI checks (lint, unit tests and live tests on Flink 1.20 and 2.3) to pass
before it is merged.

1. Fork the repository and create a branch from `main`.
2. Make the change, with tests (see below).
3. Run the checks locally:

   ```bash
   uv venv && uv pip install -e ".[dev]"
   ruff check . && ruff format --check .
   pytest -m "not live"

   # Live tests against a real Flink SQL Gateway:
   FLINK_VERSION=2.3.0 docker compose -f tests/docker-compose.yml up -d
   FLINK_GATEWAY_URL=http://127.0.0.1:8083 pytest tests/test_live.py
   docker compose -f tests/docker-compose.yml down
   ```

   `scripts/check_versions.sh 1.20.5 2.3.0` runs the live corpus against a
   fresh cluster of each version in turn.

4. Open a pull request that explains what changes in the generated SQL and why.
   Add a line to the unreleased section of [CHANGELOG.md](CHANGELOG.md) for
   anything a user would notice.

## Requirements for a change

- **Every change to the generated SQL needs a test.** Add the query to
  `tests/corpus.py`: Flink SQL to `NATIVE`, SQL from another dialect to `CROSS`
  with the Flink SQL it must become. The unit tests check the text and the live
  tests send it to Flink. Give the expected `rows` whenever the result is
  deterministic: that is the only kind of test that catches a translation that
  runs but computes the wrong thing.
- **A test should fail without the fix.** Check it before sending the change.
- **Style** is whatever `ruff check` and `ruff format` accept, with the settings
  in `pyproject.toml`. Code supports Python 3.10 and later, and sqlglot 30 and
  later.
- **Translations follow Flink's documented behaviour**, checked on a live
  gateway. Where Flink differs from standard SQL, say so in a comment next to
  the code.

## Releases

The maintainer bumps the version in `pyproject.toml` and
`src/sqlglot_flink/__init__.py`, dates the CHANGELOG entry, and pushes a `vX.Y.Z`
tag. The release workflow builds the package, publishes it to PyPI through
trusted publishing, and creates a GitHub release whose files are signed with
Sigstore.
