# Security policy

## Supported versions

Security fixes go into the latest release only.

## Reporting a vulnerability

Please report vulnerabilities privately through GitHub:
**Security → Report a vulnerability** on this repository
(https://github.com/hashroute3/sqlglot-flink/security/advisories/new).
Please don't open a public issue for them.

You can expect a reply within a week. Once a fix is released, the advisory is
published with credit to the reporter unless you'd rather stay anonymous.

This package only rewrites SQL text. It doesn't connect to Flink or run
queries, so most issues will be translations that change a query's meaning.
Those are ordinary bugs: please open a normal issue for them.
