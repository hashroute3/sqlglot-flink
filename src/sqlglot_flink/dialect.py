"""A sqlglot dialect for Flink SQL."""

from __future__ import annotations

from sqlglot import exp, generator, parser, transforms
from sqlglot.dialects.dialect import (
    NormalizationStrategy,
    explode_to_unnest_sql,
    no_ilike_sql,
    rename_func,
)
from sqlglot.dialects.spark import Spark
from sqlglot.generators.spark import SparkGenerator
from sqlglot.helper import seq_get
from sqlglot.parsers.spark import SparkParser
from sqlglot.tokens import TokenType

# Why Spark and not Hive: both carry the Hive function library that Flink's
# built-in functions copy (DATE_FORMAT, FROM_UNIXTIME, UNIX_TIMESTAMP,
# REGEXP_EXTRACT, STR_TO_MAP, backtick identifiers), but only Spark's dialect
# also has the parts Flink shares with Spark 3: TRY_CAST, TO_TIMESTAMP(s, fmt),
# TIMESTAMPADD/TIMESTAMPDIFF(unit, ...), the TIMESTAMP_LTZ type name and
# /*+ ... */ query hints. What Flink takes from Calcite instead (single-quoted
# strings with '' escapes, integer division, CHAR_LENGTH, POSITION, FLOOR(ts TO
# unit), INTERVAL '5' SECOND, UNNEST, standard SUBSTRING) is overridden here.

# The default pattern of TO_TIMESTAMP(s) and UNIX_TIMESTAMP(s) in Flink.
DEFAULT_TIME_FORMAT = "yyyy-MM-dd HH:mm:ss"

# Units Flink's TIMESTAMPADD, TIMESTAMPDIFF, FLOOR(... TO unit) and EXTRACT accept.
_UNITS = {
    "MILLENNIUM",
    "CENTURY",
    "DECADE",
    "YEAR",
    "QUARTER",
    "MONTH",
    "WEEK",
    "DAY",
    "HOUR",
    "MINUTE",
    "SECOND",
    "MILLISECOND",
    "MICROSECOND",
    "NANOSECOND",
}


def _unit(expression: exp.Expr, default: str = "DAY") -> exp.Var:
    """A date part as Flink writes it: an upper-case keyword such as DAY."""
    unit = expression.args.get("unit")
    name = (unit.name if unit is not None else default).upper() or default
    name = {"DAYS": "DAY", "HOURS": "HOUR", "MINUTES": "MINUTE", "SECONDS": "SECOND"}.get(
        name, name
    )
    return exp.var(name)


def _is_default_format(self: FlinkGenerator, expression: exp.Expr) -> bool:
    """Whether a time format is Flink's default, 'yyyy-MM-dd HH:mm:ss'."""
    if expression.args.get("format") is None:
        return True
    return self.format_time(expression) == f"'{DEFAULT_TIME_FORMAT}'"


def _build_to_timestamp(args: list, dialect: Flink) -> exp.Expr:
    # TO_TIMESTAMP(s[, format]) parses s with a Java DateTimeFormatter pattern,
    # 'yyyy-MM-dd HH:mm:ss' by default, and returns TIMESTAMP(3).
    fmt = seq_get(args, 1) or exp.Literal.string(DEFAULT_TIME_FORMAT)
    return exp.StrToTime(this=seq_get(args, 0), format=dialect.format_time(fmt))


def _build_to_timestamp_ltz(args: list) -> exp.Expr:
    # TO_TIMESTAMP_LTZ(numeric, precision) reads epoch seconds (precision 0) or
    # milliseconds (precision 3). Other forms are kept as written.
    precision = seq_get(args, 1)
    if len(args) == 2 and isinstance(precision, exp.Literal) and precision.name in ("0", "3"):
        scale = exp.UnixToTime.SECONDS if precision.name == "0" else exp.UnixToTime.MILLIS
        return exp.UnixToTime(this=args[0], scale=scale)
    if len(args) == 1:
        return exp.UnixToTime(this=args[0], scale=exp.UnixToTime.MILLIS)
    return exp.Anonymous(this="TO_TIMESTAMP_LTZ", expressions=args)


def _build_locate(args: list) -> exp.StrPosition:
    # LOCATE(sub, s[, start]) is 1-based and returns 0 when sub is absent.
    return exp.StrPosition(
        this=seq_get(args, 1), substr=seq_get(args, 0), position=seq_get(args, 2)
    )


def _build_timestampdiff(args: list) -> exp.Expr:
    # TIMESTAMPDIFF(unit, start, end) = end - start, truncated to whole units.
    if len(args) != 3:
        return exp.Anonymous(this="TIMESTAMPDIFF", expressions=args)
    return exp.TimestampDiff(this=args[2], expression=args[1], unit=exp.var(args[0].name.upper()))


def _build_timestampadd(args: list) -> exp.Expr:
    if len(args) != 3:
        return exp.Anonymous(this="TIMESTAMPADD", expressions=args)
    return exp.TimestampAdd(this=args[2], expression=args[1], unit=exp.var(args[0].name.upper()))


def _build_json_query(args: list, dialect: Flink) -> exp.Expr:
    if len(args) == 2:
        return exp.JSONExtract(this=args[0], expression=dialect.to_json_path(args[1]))
    return exp.Anonymous(this="JSON_QUERY", expressions=args)


# Generator helpers -----------------------------------------------------------


def _timestampadd_sql(
    self: FlinkGenerator,
    expression: exp.TimestampAdd | exp.DateAdd | exp.TsOrDsAdd | exp.DatetimeAdd,
) -> str:
    return self.func("TIMESTAMPADD", _unit(expression), expression.expression, expression.this)


def _timestampsub_sql(
    self: FlinkGenerator, expression: exp.TimestampSub | exp.DateSub | exp.DatetimeSub
) -> str:
    amount = expression.expression
    negated = amount.this if isinstance(amount, exp.Neg) else exp.Neg(this=amount.copy())
    return self.func("TIMESTAMPADD", _unit(expression), negated, expression.this)


def _timestampdiff_sql(
    self: FlinkGenerator, expression: exp.TimestampDiff | exp.DateDiff | exp.DatetimeDiff
) -> str:
    return self.func("TIMESTAMPDIFF", _unit(expression), expression.expression, expression.this)


def _trunc_sql(self: FlinkGenerator, expression: exp.TimestampTrunc | exp.DateTrunc) -> str:
    # Flink has no DATE_TRUNC; FLOOR(ts TO unit) rounds down to the unit.
    unit = _unit(expression)
    if unit.name not in _UNITS:
        self.unsupported(f"Flink cannot truncate to {unit.name}")
    return f"FLOOR({self.sql(expression, 'this')} TO {unit.name})"


def _str_to_time_sql(self: FlinkGenerator, expression: exp.StrToTime) -> str:
    if _is_default_format(self, expression):
        return self.func("TO_TIMESTAMP", expression.this)
    return self.func("TO_TIMESTAMP", expression.this, self.format_time(expression))


def _str_to_date_sql(self: FlinkGenerator, expression: exp.StrToDate) -> str:
    fmt = self.format_time(expression)
    if fmt in (None, "'yyyy-MM-dd'"):
        return self.func("TO_DATE", expression.this)
    return self.func("TO_DATE", expression.this, fmt)


def _ts_or_ds_to_date_sql(self: FlinkGenerator, expression: exp.TsOrDsToDate) -> str:
    fmt = expression.args.get("format")
    if fmt is not None and self.format_time(expression) not in ("'yyyy-MM-dd'",):
        return self.func("TO_DATE", expression.this, self.format_time(expression))
    if expression.this.is_type(exp.DType.DATE):
        return self.sql(expression, "this")
    return self.sql(exp.cast(expression.this, exp.DType.DATE))


def _str_to_unix_sql(self: FlinkGenerator, expression: exp.StrToUnix) -> str:
    if _is_default_format(self, expression):
        return self.func("UNIX_TIMESTAMP", expression.this)
    return self.func("UNIX_TIMESTAMP", expression.this, self.format_time(expression))


def _unix_to_str_sql(self: FlinkGenerator, expression: exp.UnixToStr) -> str:
    if _is_default_format(self, expression):
        return self.func("FROM_UNIXTIME", expression.this)
    return self.func("FROM_UNIXTIME", expression.this, self.format_time(expression))


def _unix_to_time_sql(self: FlinkGenerator, expression: exp.UnixToTime) -> str:
    scale = expression.args.get("scale")
    if scale is None or scale == exp.UnixToTime.SECONDS or _int(scale) == 0:
        precision = 0
    elif scale == exp.UnixToTime.MILLIS or _int(scale) == 3:
        precision = 3
    else:
        self.unsupported("Flink's TO_TIMESTAMP_LTZ reads seconds or milliseconds")
        precision = 0
    return self.func("TO_TIMESTAMP_LTZ", expression.this, exp.Literal.number(precision))


def _int(value: exp.Expr | None) -> int | None:
    if isinstance(value, exp.Literal) and value.is_int:
        return int(value.name)
    return None


def _str_position_sql(self: FlinkGenerator, expression: exp.StrPosition) -> str:
    # POSITION(sub IN s) and LOCATE(sub, s, start) are 1-based, 0 when absent.
    substr = expression.args.get("substr")
    position = expression.args.get("position")
    if expression.args.get("occurrence"):
        self.unsupported("Flink's POSITION has no occurrence argument")
    if position is not None:
        return self.func("LOCATE", substr, expression.this, position)
    return f"POSITION({self.sql(substr)} IN {self.sql(expression, 'this')})"


def _map_sql(self: FlinkGenerator, expression: exp.VarMap | exp.Map) -> str:
    keys, values = expression.args.get("keys"), expression.args.get("values")
    if not isinstance(keys, exp.Array) or not isinstance(values, exp.Array):
        if keys is not None:
            self.unsupported("Flink cannot build a map from array columns")
        return self.func("MAP", keys, values)
    pairs = [
        self.sql(e) for pair in zip(keys.expressions, values.expressions, strict=True) for e in pair
    ]
    return f"MAP[{', '.join(pairs)}]"


def _int_div_sql(self: FlinkGenerator, expression: exp.IntDiv) -> str:
    # Integer division that truncates toward zero, like Flink's own INT / INT.
    div = exp.Div(this=expression.this.copy(), expression=expression.expression.copy(), typed=True)
    return self.sql(exp.cast(div, exp.DType.BIGINT))


def _array_size_sql(self: FlinkGenerator, expression: exp.ArraySize) -> str:
    return self.func("CARDINALITY", expression.this)


def _group_concat_sql(self: FlinkGenerator, expression: exp.GroupConcat) -> str:
    this = expression.this
    if isinstance(this, exp.Order):
        self.unsupported("Flink's LISTAGG has no ORDER BY")
        this = this.this
    separator = expression.args.get("separator")
    # LISTAGG's separator defaults to ','.
    if isinstance(separator, exp.Literal) and separator.name == ",":
        separator = None
    return self.func("LISTAGG", this, separator)


def _json_value_sql(self: FlinkGenerator, expression: exp.JSONExtractScalar) -> str:
    return self.func("JSON_VALUE", expression.this, expression.expression)


def _json_query_sql(self: FlinkGenerator, expression: exp.JSONExtract) -> str:
    return self.func("JSON_QUERY", expression.this, expression.expression)


def _qualify_keeping_order(expression: exp.Expr) -> exp.Expr:
    """Rewrite QUALIFY into a filtered subquery, keeping ORDER BY on the outside.

    sqlglot's eliminate_qualify leaves ORDER BY in the subquery, where it does
    not order the result. When the ordering only names output columns, it is
    moved to the outer query instead.
    """
    if not isinstance(expression, exp.Select) or not expression.args.get("qualify"):
        return expression
    order = expression.args.get("order")
    names = {s.alias_or_name for s in expression.selects}
    movable = order is not None and all(
        not column.table and column.name in names for column in order.find_all(exp.Column)
    )
    if movable:
        expression.set("order", None)
    result = transforms.eliminate_qualify(expression)
    if movable:
        result.set("order", order)
    return result


_LENGTH_ONE_TYPES = {exp.DType.CHAR, exp.DType.VARCHAR, exp.DType.BINARY, exp.DType.VARBINARY}


def _typed_literal(cast: exp.Cast) -> exp.Cast:
    cast.meta["typed_literal"] = True
    return cast


class FlinkParser(SparkParser):
    # LISTAGG's separator defaults to ','.
    STRING_AGG_DEFAULT_SEPARATOR = ","
    LOG_DEFAULTS_TO_LN = True
    STRICT_CAST = True

    FUNCTIONS = {
        **SparkParser.FUNCTIONS,
        "CHAR_LENGTH": exp.Length.from_arg_list,
        # Hive's YEAR(x) and friends read x as a date string; Flink's take a
        # DATE or TIMESTAMP, so no TO_DATE is wrapped around the argument.
        "YEAR": exp.Year.from_arg_list,
        "QUARTER": exp.Quarter.from_arg_list,
        "MONTH": exp.Month.from_arg_list,
        "WEEK": exp.Week.from_arg_list,
        "DAY": exp.Day.from_arg_list,
        "DAYOFMONTH": exp.DayOfMonth.from_arg_list,
        "DAYOFWEEK": exp.DayOfWeek.from_arg_list,
        "DAYOFYEAR": exp.DayOfYear.from_arg_list,
        "HOUR": exp.Hour.from_arg_list,
        "MINUTE": exp.Minute.from_arg_list,
        "SECOND": exp.Second.from_arg_list,
        "CHARACTER_LENGTH": exp.Length.from_arg_list,
        "CARDINALITY": exp.ArraySize.from_arg_list,
        "INSTR": lambda args: exp.StrPosition(this=seq_get(args, 0), substr=seq_get(args, 1)),
        "JSON_QUERY": _build_json_query,
        "STR_TO_MAP": lambda args: exp.StrToMap(
            this=seq_get(args, 0),
            pair_delim=seq_get(args, 1) or exp.Literal.string(","),
            key_value_delim=seq_get(args, 2) or exp.Literal.string("="),
        ),
        "TO_BASE64": exp.ToBase64.from_arg_list,
        "FROM_BASE64": exp.FromBase64.from_arg_list,
        "LOCATE": _build_locate,
        "REGEXP": exp.RegexpLike.from_arg_list,
        "TIMESTAMPADD": _build_timestampadd,
        "TIMESTAMPDIFF": _build_timestampdiff,
        "TO_TIMESTAMP": _build_to_timestamp,
        # TO_DATE(s[, format]) parses a string, 'yyyy-MM-dd' by default.
        "TO_DATE": lambda args, dialect: exp.StrToDate(
            this=seq_get(args, 0),
            format=dialect.format_time(seq_get(args, 1) or exp.Literal.string("yyyy-MM-dd")),
        ),
        "TO_TIMESTAMP_LTZ": _build_to_timestamp_ltz,
    }
    # Spark-only spellings Flink does not have are left as plain functions, so
    # that a Flink query that happens to call a UDF by that name survives.
    for _name in ("DATEDIFF", "DATE_DIFF", "DATE_ADD", "DATEADD", "SIZE", "DATE_TRUNC", "TRUNC"):
        FUNCTIONS.pop(_name, None)
    del _name

    LAMBDAS = {
        **SparkParser.LAMBDAS,
        # DATA => TABLE t, as in TUMBLE(DATA => TABLE t, TIMECOL => ...).
        TokenType.FARROW: lambda self, expressions: self.expression(
            exp.Kwarg(
                this=exp.var(expressions[0].name),
                expression=self._parse_table_function_arg()
                or self._parse_disjunction()
                or self._parse_select(),
            )
        ),
    }

    # Spark reads EXTRACT(DOW FROM x) as DAYOFWEEK(x); Flink keeps EXTRACT.
    EXTRACT_FUNCTIONS: dict = {}

    NO_PAREN_FUNCTION_PARSERS = {
        **SparkParser.NO_PAREN_FUNCTION_PARSERS,
        "MAP": lambda self: self._parse_map_constructor(),
    }

    FUNCTION_PARSERS = {
        **SparkParser.FUNCTION_PARSERS,
        "JSON_VALUE": lambda self: self._parse_json_value(),
        "FLOOR": lambda self: self._parse_floor(),
    }
    # Spark's SUBSTR parser marks a zero start; Flink's SUBSTR is plain SUBSTRING.
    FUNCTION_PARSERS.pop("SUBSTR", None)

    # DATE '2024-01-01', TIME '10:00:00' and TIMESTAMP '...' are kept as typed
    # literals rather than turned into casts, so they round-trip as written.
    TYPE_LITERAL_PARSERS = {
        **SparkParser.TYPE_LITERAL_PARSERS,
        **{
            dtype: lambda self, this, data_type: _typed_literal(
                self.expression(exp.Cast(this=this, to=data_type))
            )
            for dtype in (exp.DType.DATE, exp.DType.TIME, exp.DType.TIMESTAMP)
        },
    }

    CONSTRAINT_PARSERS = {
        **SparkParser.CONSTRAINT_PARSERS,
        "METADATA": lambda self: self._parse_metadata_constraint(),
        "WATERMARK": lambda self: self.expression(
            exp.WatermarkColumnConstraint(
                this=self._match(TokenType.FOR) and self._parse_column(),
                expression=self._match(TokenType.ALIAS) and self._parse_disjunction(),
            )
        ),
    }

    SCHEMA_UNNAMED_CONSTRAINTS = {*SparkParser.SCHEMA_UNNAMED_CONSTRAINTS, "WATERMARK"}

    def _parse_floor(self) -> exp.Expr:
        # FLOOR(ts TO DAY) is Flink's DATE_TRUNC.
        floor = self._parse_ceil_floor(exp.Floor)
        unit = floor.args.get("to")
        if unit is not None:
            return exp.TimestampTrunc(this=floor.this, unit=exp.var(unit.name.upper()))
        return floor

    def _parse_map_constructor(self) -> exp.Expr | None:
        # MAP['a', 1, 'b', 2]; MAP(...) and the MAP<K, V> type parse elsewhere.
        if not self._match(TokenType.L_BRACKET):
            self._retreat(self._index - 1)
            return None
        args = self._parse_csv(self._parse_disjunction)
        self._match(TokenType.R_BRACKET)
        return parser.build_var_map(args)

    def _parse_metadata_constraint(self) -> exp.Expr:
        # METADATA [FROM 'key'] [VIRTUAL]
        key = self._parse_string() if self._match(TokenType.FROM) else None
        virtual = self._match_text_seq("VIRTUAL")
        return self.expression(MetadataColumnConstraint(this=key, virtual=virtual or None))

    def _parse_types(
        self,
        check_func: bool = False,
        schema: bool = False,
        allow_identifiers: bool = True,
        with_collation: bool = False,
    ) -> exp.Expr | None:
        # Unlike Spark, Flink honours CHAR(n) and VARCHAR(n) in casts, so skip
        # Hive's rewrite of them to STRING.
        this = parser.Parser._parse_types(
            self,
            check_func=check_func,
            schema=schema,
            allow_identifiers=allow_identifiers,
            with_collation=with_collation,
        )
        # In Flink, CHAR, VARCHAR, BINARY and VARBINARY without a length have
        # length 1. Spell that out, since other dialects read them as unbounded.
        if isinstance(this, exp.DataType):
            for node in this.find_all(exp.DataType):
                if node.this in _LENGTH_ONE_TYPES and not node.expressions:
                    node.set("expressions", [exp.DataTypeParam(this=exp.Literal.number(1))])
        return this

    def _parse_equality(self, parse_is: bool = True) -> exp.Expr | None:
        # Calcite's precedence, not Spark's left-to-right grouping of comparisons.
        return parser.Parser._parse_equality(self)

    def _parse_substring(self) -> exp.Substring:
        # Flink's SUBSTRING is the standard one: 1-based, no Spark zero start.
        return parser.Parser._parse_substring(self)

    def _parse_table_function_arg(self) -> exp.Expr | None:
        # TABLE t [PARTITION BY ...] as an argument of a table function such as
        # TUMBLE(TABLE t, DESCRIPTOR(ts), INTERVAL '1' HOUR).
        if not (
            self._curr
            and self._curr.token_type == TokenType.TABLE
            and self._next
            and self._next.token_type in self.ID_VAR_TOKENS
        ):
            return None
        comments = self._curr.comments
        self._advance()
        table = self._parse_table_parts()
        partition = self._parse_partition_by()
        return self.expression(
            FlinkTableArgument(this=table, partition=partition or None), comments=comments
        )

    def _parse_lambda(self, alias: bool = False) -> exp.Expr | None:
        return self._parse_table_function_arg() or super()._parse_lambda(alias=alias)

    def _parse_table_parts(self, *args, **kwargs) -> exp.Table:
        table = super()._parse_table_parts(*args, **kwargs)
        # Dynamic table options right after the name: t /*+ OPTIONS('k'='v') */.
        while self._match(TokenType.HINT):
            hint = self._prev_comments and exp.maybe_parse(
                self._prev_comments[0], into=exp.Hint, dialect=self.dialect
            )
            if hint:
                table.append("hints", hint)
            # The hint's text is not also a comment on the next expression.
            self._prev.comments = []
            self._prev_comments = None
        return table


class MetadataColumnConstraint(exp.Expression, exp.ColumnConstraintKind):
    """Flink's METADATA [FROM 'key'] [VIRTUAL] column."""

    arg_types = {"this": False, "virtual": False}


class FlinkTableArgument(exp.Expression):
    """TABLE t [PARTITION BY ...], a table passed to a table function."""

    arg_types = {"this": True, "partition": False}


class FlinkGenerator(SparkGenerator):
    QUERY_HINTS = True
    TABLE_HINTS = False  # written by table_parts, before FOR SYSTEM_TIME and the alias
    WITH_PROPERTIES_PREFIX = "WITH"
    SUPPORTS_TEMPORAL_PRECISION = True
    LIMIT_FETCH = "LIMIT"
    INTERVAL_ALLOWS_PLURAL_FORM = False
    SINGLE_STRING_INTERVAL = False
    WRAP_DERIVED_VALUES = True
    # Words Flink reserves, which must be quoted to name a column or table.
    RESERVED_KEYWORDS = {
        "all", "and", "array", "as", "between", "by", "case", "cast", "current", "date",
        "day", "default", "desc", "distinct", "drop", "else", "end", "except", "exists",
        "false", "fetch", "filter", "for", "from", "full", "function", "group", "having",
        "hour", "in", "inner", "insert", "interval", "intersect", "into", "is", "join",
        "language", "left", "like", "limit", "local", "map", "match_recognize", "minute",
        "month", "multiset", "natural", "not", "null", "of", "offset", "on", "or", "order",
        "outer", "over", "partition", "range", "raw", "right", "row", "rows", "second",
        "select", "set", "system_time", "table", "then", "time", "timestamp", "to", "true",
        "union", "unknown", "user", "using", "value", "values", "when", "where", "window",
        "with", "year",
    }  # fmt: skip

    PROPERTIES_LOCATION = {
        **SparkGenerator.PROPERTIES_LOCATION,
        exp.Property: exp.Properties.Location.POST_WITH,
        exp.PartitionedByProperty: exp.Properties.Location.POST_SCHEMA,
        exp.SchemaCommentProperty: exp.Properties.Location.POST_SCHEMA,
    }

    TYPE_MAPPING = {
        **SparkGenerator.TYPE_MAPPING,
        exp.DType.DATETIME: "TIMESTAMP",
        exp.DType.TIMESTAMPNTZ: "TIMESTAMP",
        exp.DType.TIMESTAMPTZ: "TIMESTAMP_LTZ",
        exp.DType.TIMESTAMPLTZ: "TIMESTAMP_LTZ",
        exp.DType.TIME: "TIME",
        exp.DType.VARBINARY: "VARBINARY",
        exp.DType.BLOB: "BYTES",
        exp.DType.JSON: "STRING",
        exp.DType.UUID: "STRING",
        exp.DType.STRUCT: "ROW",
        exp.DType.LIST: "MULTISET",
        exp.DType.NULL: "NULL",
    }

    TRANSFORMS = {
        **SparkGenerator.TRANSFORMS,
        exp.ArraySize: _array_size_sql,
        exp.CurrentTimestamp: lambda self, e: "CURRENT_TIMESTAMP",
        exp.DateAdd: _timestampadd_sql,
        exp.DateSub: _timestampsub_sql,
        exp.DateDiff: _timestampdiff_sql,
        exp.DatetimeAdd: _timestampadd_sql,
        exp.DatetimeSub: _timestampsub_sql,
        exp.DatetimeDiff: _timestampdiff_sql,
        exp.TimestampAdd: _timestampadd_sql,
        exp.TimestampSub: _timestampsub_sql,
        exp.TimestampDiff: _timestampdiff_sql,
        exp.TsOrDsAdd: _timestampadd_sql,
        exp.DateTrunc: _trunc_sql,
        exp.TimestampTrunc: _trunc_sql,
        exp.GroupConcat: _group_concat_sql,
        # Flink has no ILIKE.
        exp.ILike: no_ilike_sql,
        exp.Lateral: explode_to_unnest_sql,
        exp.Variance: rename_func("VAR_SAMP"),
        exp.IntDiv: _int_div_sql,
        exp.JSONExtract: _json_query_sql,
        exp.JSONExtractScalar: _json_value_sql,
        exp.Length: rename_func("CHAR_LENGTH"),
        exp.RegexpLike: rename_func("REGEXP"),
        exp.StrPosition: _str_position_sql,
        exp.StrToDate: _str_to_date_sql,
        exp.StrToTime: _str_to_time_sql,
        exp.StrToUnix: _str_to_unix_sql,
        exp.TsOrDsToDate: _ts_or_ds_to_date_sql,
        exp.UnixToStr: _unix_to_str_sql,
        exp.UnixToTime: _unix_to_time_sql,
        exp.Select: transforms.preprocess(
            [
                _qualify_keeping_order,
                transforms.eliminate_distinct_on,
                transforms.explode_projection_to_unnest(1),
            ]
        ),
        exp.Unnest: lambda self, e: generator.Generator.unnest_sql(self, e),
        exp.Create: lambda self, e: generator.Generator.create_sql(self, e),
        exp.Property: lambda self, e: (
            f"{self.sql(exp.Literal.string(e.name))} = {self.sql(e, 'value')}"
        ),
        exp.Substring: lambda self, e: self.func(
            "SUBSTRING", e.this, e.args.get("start"), e.args.get("length")
        ),
        exp.DPipe: lambda self, e: self.binary(e, "||"),
        exp.TryCast: lambda self, e: (
            self.trycast_sql(e) if e.args.get("safe") else self.cast_sql(e)
        ),
        exp.UnixSeconds: lambda self, e: self.func("UNIX_TIMESTAMP", e.this),
        exp.ApproxDistinct: lambda self, e: self.func("APPROX_COUNT_DISTINCT", e.this),
        exp.ToBase64: rename_func("TO_BASE64"),
        exp.FromBase64: rename_func("FROM_BASE64"),
        exp.StrToMap: lambda self, e: self.func(
            "STR_TO_MAP",
            e.this,
            *(
                []
                if e.args.get("pair_delim") == exp.Literal.string(",")
                and e.args.get("key_value_delim") == exp.Literal.string("=")
                else [e.args.get("pair_delim"), e.args.get("key_value_delim")]
            ),
        ),
        exp.VarMap: lambda self, e: _map_sql(self, e),
        exp.Map: lambda self, e: _map_sql(self, e),
        exp.JSONKeyValue: lambda self, e: (
            f"{self.sql(e, 'this')} VALUE {self.sql(e, 'expression')}"
        ),
        exp.Array: lambda self, e: f"ARRAY[{self.expressions(e, flat=True)}]",
        exp.ComputedColumnConstraint: lambda self, e: f"AS {self.sql(e, 'this')}",
        MetadataColumnConstraint: lambda self, e: (
            "METADATA"
            + (f" FROM {self.sql(e, 'this')}" if e.this else "")
            + (" VIRTUAL" if e.args.get("virtual") else "")
        ),
        FlinkTableArgument: lambda self, e: (
            f"TABLE {self.table_parts(e.this)}"
            + (
                f" PARTITION BY {self.expressions(e, key='partition', flat=True)}"
                if e.args.get("partition")
                else ""
            )
        ),
    }

    def table_parts(self, expression: exp.Table) -> str:
        sql = super().table_parts(expression)
        hints = expression.args.get("hints")
        if hints:
            sql += " " + " ".join(
                f"/*+ {self.expressions(h, sep=', ').strip()} */"
                if isinstance(h, exp.Hint)
                else self.sql(h)
                for h in hints
            )
        return sql

    def cast_sql(self, expression: exp.Cast, safe_prefix: str | None = None) -> str:
        if expression.meta.get("typed_literal") and expression.this.is_string:
            return f"{self.sql(expression, 'to')} {self.sql(expression, 'this')}"
        return super().cast_sql(expression, safe_prefix=safe_prefix)

    def not_sql(self, expression: exp.Not) -> str:
        # x IS NOT NULL rather than NOT x IS NULL; both mean the same in Flink.
        this = expression.this
        if isinstance(this, exp.Is):
            return f"{self.sql(this, 'this')} IS NOT {self.sql(this, 'expression')}"
        if isinstance(this, (exp.In, exp.Between)):
            left = self.sql(this, "this")
            sql = self.sql(this)
            if sql.startswith(f"{left} "):
                return f"{left} NOT {sql[len(left) + 1 :]}"
        return super().not_sql(expression)

    def log_sql(self, expression: exp.Log) -> str:
        base, value = expression.this, expression.expression
        if value is None:
            # A one-argument LOG from another dialect is base 10; Flink's own
            # one-argument LOG is the natural log and parses as LN.
            return self.func("LOG10", base)
        if base.is_int and base.name in ("2", "10"):
            return self.func(f"LOG{base.name}", value)
        return self.func("LOG", base, value)

    def trunc_sql(self, expression: exp.Trunc) -> str:
        return self.func("TRUNCATE", expression.this, expression.args.get("decimals"))

    def format_time(self, expression: exp.Expr, *args, **kwargs) -> str | None:
        # Spark's generator writes parse patterns leniently (M for MM); Flink's
        # patterns are written as they are.
        return generator.Generator.format_time(self, expression, *args, **kwargs)

    def version_sql(self, expression: exp.Version) -> str:
        # Temporal joins: FOR SYSTEM_TIME AS OF o.order_time.
        return f"FOR SYSTEM_TIME AS OF {self.sql(expression, 'expression')}"

    def datatype_sql(self, expression: exp.DataType) -> str:
        this = expression.this
        if this in (exp.DType.VARBINARY, exp.DType.BINARY) and not expression.expressions:
            # Unbounded binary from another dialect; Flink's BINARY is BINARY(1).
            return "BYTES"
        if this in (exp.DType.VARCHAR, exp.DType.NVARCHAR) and not expression.expressions:
            return "STRING"
        if this == exp.DType.STRUCT and expression.args.get("nested"):
            fields = ", ".join(
                f"{self.sql(f, 'this')} {self.sql(f, 'kind')}"
                if isinstance(f, exp.ColumnDef)
                else self.sql(f)
                for f in expression.expressions
            )
            return f"ROW<{fields}>"
        return generator.Generator.datatype_sql(self, expression)

    def unnest_sql(self, expression: exp.Unnest) -> str:
        return generator.Generator.unnest_sql(self, expression)

    def struct_sql(self, expression: exp.Struct) -> str:
        # ROW(a, b): Flink's row constructor has no field names.
        values = [
            e.expression if isinstance(e, exp.PropertyEQ) else e for e in expression.expressions
        ]
        return self.func("ROW", *values)

    def columndef_sql(self, expression: exp.ColumnDef, sep: str = " ") -> str:
        return generator.Generator.columndef_sql(self, expression, sep)

    def schema_sql(self, expression: exp.Schema) -> str:
        return generator.Generator.schema_sql(self, expression)

    def constraint_sql(self, expression: exp.Constraint) -> str:
        return generator.Generator.constraint_sql(self, expression)

    def parameter_sql(self, expression: exp.Parameter) -> str:
        return generator.Generator.parameter_sql(self, expression)

    def ignorenulls_sql(self, expression: exp.IgnoreNulls) -> str:
        return generator.Generator.ignorenulls_sql(self, expression)

    def dateadd_sql(self, expression: exp.DateAdd | exp.DateSub) -> str:
        return _timestampadd_sql(self, expression)

    def datesub_sql(self, expression: exp.DateSub) -> str:
        return _timestampsub_sql(self, expression)

    def arrayagg_sql(self, expression: exp.ArrayAgg) -> str:
        return self.func("ARRAY_AGG", expression.this)

    def interval_sql(self, expression: exp.Interval) -> str:
        return generator.Generator.interval_sql(self, expression)


class Flink(Spark):
    """Flink SQL, as accepted by Flink's SQL client and SQL Gateway.

    Identifiers are quoted with backticks and are case-sensitive; strings use
    single quotes, with '' for a quote inside one and no backslash escapes.
    """

    NORMALIZATION_STRATEGY = NormalizationStrategy.CASE_SENSITIVE
    # 7 / 2 is 3 in Flink: integer division truncates, like Java's.
    TYPED_DIVISION = True
    # 1 / 0 fails the job with "Division by zero"; it does not return NULL.
    SAFE_DIVISION = False
    # CONCAT returns NULL when any argument is NULL; CONCAT_WS skips NULLs.
    CONCAT_COALESCE = False
    STRICT_STRING_CONCAT = False
    CONCAT_WS_COALESCE = True
    LOG_BASE_FIRST = True
    NULL_ORDERING = "nulls_are_small"
    UNESCAPED_SEQUENCES: dict[str, str] = {}
    TIME_FORMAT = f"'{DEFAULT_TIME_FORMAT}'"
    # REGEXP_EXTRACT(s, regex) without an index returns the whole match.
    REGEXP_EXTRACT_DEFAULT_GROUP = 0
    # ARRAY[1, 2][1] is 1: Flink arrays are 1-based.
    INDEX_OFFSET = 1

    # Java DateTimeFormatter patterns, as TO_TIMESTAMP, DATE_FORMAT and
    # FROM_UNIXTIME take them.
    TIME_MAPPING = {
        "yyyy": "%Y",
        "yy": "%y",
        "MMMM": "%B",
        "MMM": "%b",
        "MM": "%m",
        "M": "%-m",
        "dd": "%d",
        "d": "%-d",
        "HH": "%H",
        "H": "%-H",
        "hh": "%I",
        "h": "%-I",
        "mm": "%M",
        "m": "%-M",
        "ss": "%S",
        "s": "%-S",
        "SSSSSS": "%f",
        "a": "%p",
        "DD": "%j",
        "EEEE": "%A",
        "EEE": "%a",
        "Z": "%z",
        "z": "%Z",
    }

    class Tokenizer(Spark.Tokenizer):
        QUOTES = ["'"]
        IDENTIFIERS = ["`"]
        STRING_ESCAPES = ["'"]
        RAW_STRINGS: list = []
        NUMERIC_ESCAPES: dict = {}
        NUMERIC_LITERALS: dict = {}
        DROP_UNKNOWN_ESCAPES = False
        # Lets the parser see /*+ OPTIONS(...) */ after a table name as a hint.
        TOKENS_PRECEDING_HINT = {
            *Spark.Tokenizer.TOKENS_PRECEDING_HINT,
            TokenType.VAR,
            TokenType.IDENTIFIER,
        }

        KEYWORDS = {
            **Spark.Tokenizer.KEYWORDS,
            "BYTES": TokenType.BLOB,
            "MATCH_RECOGNIZE": TokenType.MATCH_RECOGNIZE,
            "MULTISET": TokenType.LIST,
            "ROW": TokenType.STRUCT,
            "STRING": TokenType.TEXT,
            "TIMESTAMP_LTZ": TokenType.TIMESTAMPLTZ,
            # Spark reads TIMESTAMP as TIMESTAMP_LTZ; in Flink it has no time zone.
            "TIMESTAMP": TokenType.TIMESTAMP,
        }
        SINGLE_TOKENS = dict(Spark.Tokenizer.SINGLE_TOKENS)
        # $ is part of names such as EXPR$0, not a parameter marker.
        SINGLE_TOKENS.pop("$", None)

        for _key in ("<=>", "MINUS", "DIV", "SESSION"):
            KEYWORDS.pop(_key, None)
        del _key

    Parser = FlinkParser

    Generator = FlinkGenerator
