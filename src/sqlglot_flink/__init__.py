"""sqlglot-flink, a Flink SQL dialect for sqlglot.

Installing the package registers the dialect under the name ``flink``::

    import sqlglot
    sqlglot.transpile("SELECT DATE_TRUNC('day', ts) FROM t", read="postgres", write="flink")
"""

from sqlglot_flink.dialect import Flink

__all__ = ["Flink"]
__version__ = "0.1.0"
