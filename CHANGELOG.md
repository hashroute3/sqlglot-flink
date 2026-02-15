# Changelog

## Unreleased

## 0.1.0 (unreleased)

- First version: a Flink SQL dialect for sqlglot, registered as a dialect
  plugin under the name `flink`, built on sqlglot's Spark dialect.
- Round-trips Flink's streaming syntax: window table-valued functions,
  temporal joins, `OPTIONS` hints, `MATCH_RECOGNIZE`, and `CREATE TABLE` with
  watermarks, computed and metadata columns, `PRIMARY KEY ... NOT ENFORCED`
  and `WITH (...)`.
- Translates functions and semantics that differ from other dialects: integer
  division, `DATE_TRUNC`, date differences and additions, string positions,
  `ILIKE`, `CONCAT` with NULLs, NULL ordering, array indexes, `LOG`,
  `REGEXP_EXTRACT`, type names and lengths.
- Tested against Flink 1.20.5 and 2.3.0 through the SQL Gateway.
