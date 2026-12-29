"""Random SQL statements for the SQL fuzz test.

Every statement has only one correct result, apart from the order of rows if there is no ORDER BY: windows, LIMIT and
ordered aggregates use total orders, and sums of floating point numbers are exact (see data.py).
"""

import itertools
import re
from dataclasses import dataclass, field

from data import COLUMN_TYPES

# Expressions are told apart by the kind of their values. The names of the columns of a table by kind:
KINDS = {
    "number": ["id", "k", "g", "i", "n"],
    "double": ["f"],
    "text": ["s"],
    "date": ["d"],
    "timestamp": ["ts"],
    "bool": ["b"],
    "list": ["l"],
    "struct": ["st"],
    "other": ["o"],
}
assert set(itertools.chain(*KINDS.values())) == set(COLUMN_TYPES)
JOINS = {"JOIN": 6, "LEFT JOIN": 4, "RIGHT JOIN": 2, "FULL JOIN": 3, "SEMI JOIN": 2, "ANTI JOIN": 2}
# Comparisons that some rows of every table pass, and those that few rows pass
WIDE_COMPARISONS = ("<>", "<", ">", "<=", ">=", "IS DISTINCT FROM")
COMPARISONS = (*WIDE_COMPARISONS, "=", "IS NOT DISTINCT FROM")
# How likely two rows of different tables have the same value
MATCHES = {"id": 0.0001, "k": 0.05, "g": 0.3, "i": 0.002, "b": 0.5}
# Joins are chosen so that they are expected to return no more rows than this.
MAX_ROWS = 40_000


def quarters(number):
    """Rounds a number so that sums of such numbers are exact, and do not depend on the order of the rows."""
    return Sql("(round((", number, ") * 4) / 4 + 0.0)")


class Sql:
    """A piece of a statement. It knows shorter pieces that could stand in its place, which is how shrink() works."""

    def __init__(self, *parts, shorter=()):
        self.parts = parts
        self.shorter = shorter

    def __str__(self):
        return "".join(map(str, self.parts))

    def smaller(self):
        return [(piece,) for piece in self.shorter]


class SqlList(Sql):
    """Pieces that can be left out one by one, down to `minimum`. The prefix goes with the last one."""

    def __init__(self, prefix, separator, pieces, minimum=0):
        super().__init__(*pieces)
        self.prefix = prefix
        self.separator = separator
        self.minimum = minimum

    def __str__(self):
        return self.prefix + self.separator.join(map(str, self.parts)) if self.parts else ""

    def smaller(self):
        if len(self.parts) <= self.minimum:
            return []
        return [self.parts[:i] + self.parts[i + 1 :] for i in range(len(self.parts))]


class PreparedSql(Sql):
    """Prepares a query and executes it with the values of the parameters that it contains."""

    def __init__(self, query, parameters):
        super().__init__(query)
        self.parameters = parameters

    def __str__(self):
        query = super().__str__()
        names = sorted(set(re.findall(r"\$(p\d+)", query)))
        values = ", ".join(f"{name} := {self.parameters[name]}" for name in names)
        return f"PREPARE fuzz AS {query}; EXECUTE fuzz{f'({values})' if values else ''}"


def optional(*parts):
    return Sql(*parts, shorter=[""])


def shrink(root, still_fails):
    """Makes a statement shorter in place, for as long as still_fails() says that it shows the same problem."""

    def pieces(piece):
        yield piece
        for part in piece.parts:
            if isinstance(part, Sql):
                yield from pieces(part)

    def shorten(piece):
        before, length = piece.parts, len(str(piece))
        for parts in piece.smaller():
            piece.parts = parts
            if len(str(piece)) < length and still_fails():
                return True
        piece.parts = before
        return False

    shorter = True
    while shorter:
        shorter = False
        for piece in pieces(root):
            while shorten(piece):
                shorter = True


@dataclass
class Relation:
    """Something to select from, with the names of its columns by kind."""

    sql: Sql
    columns: dict
    # Columns that make an order total: rows that agree in them are equal in all columns.
    key: list
    rows: int

    def of_kind(self, kind):
        return self.columns.get(kind, [])


@dataclass
class Select:
    sql: Sql
    # The kinds of the columns c0, c1, ...
    kinds: list
    rows: int


@dataclass
class Statement:
    sql: Sql
    # Whether the result has a defined order
    ordered: bool
    # How to read what the statement has written. COPY writes to {target}.
    read_back: str = ""


@dataclass
class Generator:
    rng: object
    tables: list
    # Whether queries without ORDER BY return the rows in the order of the files
    keeps_order: bool
    names: object = field(default_factory=itertools.count)
    # The common table expressions that the statement can use, with their names as SQL
    ctes: list = field(default_factory=list)
    # The parameters by their names if it is a prepared statement
    parameters: dict = None

    def name(self):
        return f"t{next(self.names)}"

    def chance(self, share):
        return self.rng.random() < share

    # ---- Expressions ----

    def number(self, source, depth=1):
        rng = self.rng
        column = rng.choice(source.of_kind("number") or ["1"])
        if not depth or self.chance(0.4):
            return Sql(column)
        other = self.number(source, depth - 1)
        choices = [
            Sql("(", column, f" % {rng.randint(2, 9)})"),
            Sql("(", column, rng.choice([" + ", " - ", " * "]), other, ")", shorter=[other]),
            Sql("coalesce(", column, ", ", other, ")", shorter=[other]),
            Sql("nullif(", column, f", {rng.randint(0, 9)})"),
            Sql("abs(", other, ")", shorter=[other]),
            Sql("greatest(", column, ", ", other, ")", shorter=[other]),
            Sql("CASE WHEN ", self.predicate(source, 0), " THEN ", other, " END", shorter=[other]),
        ]
        if depth > 1 and self.chance(0.3):
            choices += [Sql("(", self.correlated_aggregate(source), ")")]
        for text in source.of_kind("text")[:1]:
            choices += [Sql(f"length({text})"), Sql(f"try_cast(regexp_extract({text}, '[0-9]+') AS BIGINT)")]
        for date in source.of_kind("date")[:1]:
            choices += [Sql(f"month({date})"), Sql(f"date_diff('week', {date}, DATE '2025-01-01')")]
        for values in source.of_kind("list")[:1]:
            choices += [Sql(f"len({values})"), Sql(f"{values}[{rng.choice([1, 2, -1])}]")]
            choices += [Sql(f"list_sum(list_transform({values}, lambda x: x + ", other, "))")]
        choices += [Sql(f"{struct}.a") for struct in source.of_kind("struct")[:1]]
        return Sql(rng.choice(choices), shorter=[column])

    def correlated_aggregate(self, source):
        """A subquery with one row, for the rows of a table that belong to a row of the source"""
        inner = self.table()
        aggregate = self.rng.choice(["min", "max", "avg", "count"])
        condition = Sql(self.number(inner, 0), " = ", self.number(source, 0))
        extra = optional(" AND ", self.number(inner, 0), " <> ", self.number(source, 0))
        value = Sql(f"{aggregate}(", self.number(inner, 0), ")")
        if aggregate == "avg":
            # Round to quarter-integers so downstream SUM/window sums over LATERAL stay order-independent.
            value = quarters(value)
        return Sql("SELECT ", value, " FROM ", inner.sql, " WHERE ", condition, extra)

    def expression(self, source, kind=None):
        """Returns the kind of an expression and the expression."""
        rng = self.rng
        if not kind:
            kind = rng.choice(["number"] * 3 + list(source.columns))
        if kind == "number":
            return kind, self.number(source)
        columns = source.of_kind(kind)
        number = self.number(source, 0)
        choices = {
            "double": [quarters(Sql(number, "::DOUBLE"))],
            "text": [Sql(number, "::VARCHAR"), Sql("'n' || ", number)],
            "date": [Sql("DATE '2024-02-28' + (", number, ")::INTEGER")],
            "timestamp": [Sql("TIMESTAMP '2024-02-28' + to_days((", number, ")::INTEGER)")],
            "bool": [Sql("(", self.predicate(source, 0), ")")],
            "list": [Sql("[", number, "]")],
            "struct": [Sql("{'a': ", number, ", 'b': 'x'}")],
            "other": [Sql("NULL")],
        }[kind]
        if columns:
            column = rng.choice(columns)
            choices += {
                "double": [f"{column} * 2", f"abs({column})"],
                "text": [
                    f"upper({column})",
                    f"left({column}, 2)",
                    f"concat_ws('-', {column}, 1)",
                    f"regexp_replace({column}, '[0-9]+', 'N')",
                    Sql("format('{} {}', ", column, ", ", number, ")"),
                ],
                "date": [f"{column} + 1", f"date_trunc('month', {column})::DATE"],
                "timestamp": [
                    f"date_trunc('day', {column})",
                    f"{column} + INTERVAL 1 MONTH",
                    f"(({column} AT TIME ZONE 'Europe/Berlin') AT TIME ZONE 'UTC')",
                ],
                "bool": [f"NOT {column}", f"coalesce({column}, false)"],
                "list": [f"list_sort({column})", f"list_filter({column}, lambda x: x > 1)", f"{column} || [1]"],
                "struct": [f"struct_pack(a := {column}.a, b := 'x', c := 1)"],
                "other": [column],
            }[kind]
            if kind == "text":
                choices += [f"{struct}.b" for struct in source.of_kind("struct")]
                choices += [f"to_json({struct})::VARCHAR" for struct in source.of_kind("struct")]
                choices += [f"{other}::VARCHAR" for other in source.of_kind("other")]
                choices += [f"strftime({date}, '%a %d %B')" for date in source.of_kind("date")]
            if self.chance(0.6):
                return kind, Sql(column)
            return kind, Sql(rng.choice(choices), shorter=[column])
        return kind, rng.choice(choices)

    def literal(self, kind):
        rng = self.rng
        numbers = [0, 1, 7, rng.randint(-10, 50), rng.randint(-800, 3000), rng.randint(-99, 99) / 4]
        value = {
            "number": lambda: str(rng.choice(numbers)),
            "double": lambda: f"{rng.randint(-500, 500)}.25::DOUBLE",
            "text": lambda: rng.choice(["'s7'", "'a'", "''", "'long 7'", "'n1'"]),
            "date": lambda: f"DATE '2024-{rng.randint(1, 12):02}-15'",
            "timestamp": lambda: f"TIMESTAMP '2024-{rng.randint(1, 12):02}-15 12:00:00'",
        }[kind]()
        if self.parameters is None:
            return value
        name = f"p{len(self.parameters)}"
        self.parameters[name] = value
        return f"${name}"

    def predicate(self, source, depth=2):
        rng = self.rng
        simple_kinds = [kind for kind in ("double", "text", "date", "timestamp") if source.of_kind(kind)]
        kind = rng.choice(["number", "number", *simple_kinds])
        column = rng.choice(source.of_kind(kind) or ["1"])
        others = [other for other in source.of_kind(kind) if other != column]
        # Hardly any row has one certain date or floating point number.
        comparisons = COMPARISONS if kind in ("number", "text") else WIDE_COMPARISONS
        simple = [
            lambda: Sql(column, f" {rng.choice(comparisons)} ", self.literal(kind)),
            lambda: Sql(column, f" {rng.choice(comparisons)} ", rng.choice(others or [self.literal(kind)])),
            lambda: Sql(column, " BETWEEN ", self.literal(kind), " AND ", self.literal(kind)),
            lambda: Sql(column, " NOT BETWEEN ", self.literal(kind), " AND ", self.literal(kind)),
            lambda: Sql(column, rng.choice([" IS NULL", " IS NOT NULL", " IS NOT NULL"])),
            lambda: Sql(self.number(source, depth), f" {rng.choice(COMPARISONS)} ", self.number(source, 0)),
        ]
        if kind in ("number", "text"):
            literals = [self.literal(kind), self.literal(kind), "NULL"]
            simple.append(lambda: Sql(column, SqlList(" IN (", ", ", literals, 1), ")"))
        patterns = [" LIKE '%_%'", " LIKE '%1%'", " NOT LIKE '%_a%'", " ILIKE '%A%'"]
        for text in source.of_kind("text")[:1]:
            simple.append(lambda: Sql(text, rng.choice(patterns)))
        for flag in source.of_kind("bool")[:1]:
            simple.append(lambda: Sql(flag))
        for values in source.of_kind("list")[:1]:
            simple.append(lambda: Sql(f"list_contains({values}, {rng.randint(0, 9)})"))
        if not depth or self.chance(0.6):
            return Sql(rng.choice(simple)(), shorter=["true"])
        left, right = self.predicate(source, depth - 1), self.predicate(source, depth - 1)
        nested = [
            lambda: Sql("(", left, rng.choice([" OR ", " AND "]), right, ")", shorter=[left, right]),
            lambda: Sql("NOT (", left, ")", shorter=[left]),
            lambda: self.subquery_predicate(source),
            lambda: self.subquery_predicate(source),
        ]
        return Sql(rng.choice(nested)(), shorter=["true"])

    def subquery_predicate(self, source):
        rng = self.rng
        inner = self.table()
        outer = self.number(source, 0)
        rows = Sql("SELECT ", self.number(inner, 0), " FROM ", inner.sql, optional(" WHERE ", self.predicate(inner, 0)))
        matching_rows = Sql("FROM ", inner.sql, " WHERE ", self.number(inner, 0), " = ", outer)
        matching_rows = Sql(matching_rows, optional(" AND ", self.number(inner, 0), " <> ", self.number(source, 0)))
        return rng.choice(
            [
                Sql(outer, rng.choice([" IN (", " NOT IN ("]), rows, ")"),
                Sql(outer, rng.choice([" >= ALL (", " < ANY (", " = ANY ("]), rows, ")"),
                Sql(outer, " > (SELECT avg(x) FROM (", rows, ") t(x))"),
                Sql(outer, " <= (", self.correlated_aggregate(source), ")"),
                Sql(rng.choice(["", "NOT "]), "EXISTS (", matching_rows, ")"),
            ]
        )

    # ---- Relations ----

    def table(self, max_rows=None, unique=False):
        """A table, a part of it, or, if it needs no unique column, a common table expression."""
        rng = self.rng
        alias = self.name()
        if self.ctes and not unique and self.chance(0.4):
            cte = rng.choice(self.ctes)
            return Relation(Sql(f"{cte.sql} {alias}"), *self.columns_of(alias, cte.kinds), cte.rows)
        weights = {"nothing": 1, "local_rows": 3, "documents": 3}
        table = rng.choices(self.tables, [weights.get(table.name, 10) for table in self.tables])[0]
        columns = {kind: [f"{alias}.{name}" for name in names] for kind, names in KINDS.items()}
        relation = Relation(Sql(f"{table.name} {alias}"), columns, [f"{alias}.id"], table.rows)
        if max_rows and table.rows > max_rows:
            condition = rng.choice([f"id < {max_rows}", f"id % {table.rows // max_rows + 1} = 0"])
            relation.sql = Sql(f"(FROM {table.name} WHERE {condition}) {alias}")
            relation.rows = max_rows
        return relation

    @staticmethod
    def columns_of(alias, kinds):
        """The columns of a subquery by kind, and all of them as its key"""
        columns = {}
        names = [f"{alias}.c{i}" for i in range(len(kinds))]
        for name, kind in zip(names, kinds):
            columns.setdefault(kind, []).append(name)
        return columns, names

    def relation(self, depth):
        rng = self.rng
        if depth and self.chance(0.25):
            inner = self.scan() if self.keeps_order and self.chance(0.2) else self.select(depth - 1)
            alias = self.name()
            return Relation(Sql("(", inner.sql, f") {alias}"), *self.columns_of(alias, inner.kinds), inner.rows)
        return self.table(rng.choice([None, None, 3000, 300]))

    def join_condition(self, left, right):
        """Returns a condition, and how many rows the join is expected to match."""
        rng = self.rng
        for _ in range(20):
            kind = rng.choice(["number"] * 12 + list(KINDS))
            if not left.of_kind(kind) or not right.of_kind(kind):
                continue
            a, b = rng.choice(left.of_kind(kind)), rng.choice(right.of_kind(kind))
            # Values of different types cannot be compared. Whether that is an error depends on whether there are rows.
            if kind == "other" and not (a.endswith(".o") and b.endswith(".o")):
                continue
            # Hardly any of the decimal numbers is equal to another one.
            if (a.endswith(".n") or b.endswith(".n")) and self.chance(0.8):
                continue
            share = min(MATCHES.get(column.split(".")[1], 0.05) for column in (a, b))
            if not 5 < left.rows * right.rows * share < MAX_ROWS:
                continue
            collation = " COLLATE NOCASE" if kind == "text" and self.chance(0.2) else ""
            conditions = [Sql(a, collation, rng.choice([" = "] * 6 + [" IS NOT DISTINCT FROM "]), b)]
            if self.chance(0.2):
                conditions.append(Sql(self.number(left, 0), f" {rng.choice(['<', '>', '<>'])} ", self.number(right, 0)))
            if self.chance(0.1):
                conditions.append(self.predicate(rng.choice([left, right]), 0))
            return SqlList("", " AND ", conditions, 1), left.rows * right.rows * share
        return None, 0

    def joined(self, depth):
        """One to four relations"""
        rng = self.rng
        result = self.relation(depth)
        for _ in range(rng.choices([0, 1, 2, 3], [4, 5, 3, 1])[0]):
            kind = rng.choices(list(JOINS), JOINS.values())[0]
            other = self.relation(depth)
            if self.chance(0.08) and result.of_kind("number"):
                # finds one row for each row, because the id is unique
                other, kind = self.table(3000, unique=True), rng.choice(["ASOF JOIN", "ASOF LEFT JOIN"])
                order = Sql(self.number(result, 0), rng.choice([" >= ", " < "]), other.key[0])
                condition = SqlList("", " AND ", [Sql(self.number(result, 0), " = ", self.number(other, 0)), order], 1)
                matches = result.rows
            else:
                condition, matches = self.join_condition(result, other)
            if not condition:
                if result.rows * 20 > MAX_ROWS:
                    continue
                other = self.table(20)
                kind = rng.choice(["JOIN", "LEFT JOIN"])
                condition, matches = Sql(self.number(result, 0), " < ", self.number(other, 0)), result.rows * 20
            sql = Sql(result.sql, f" {kind} ", other.sql, " ON ", condition, shorter=[result.sql, other.sql])
            if kind in ("SEMI JOIN", "ANTI JOIN"):
                result = Relation(sql, result.columns, result.key, result.rows)
                continue
            columns = {k: result.of_kind(k) + other.of_kind(k) for k in {**result.columns, **other.columns}}
            rows = int(max(matches, result.rows, other.rows))
            result = Relation(sql, columns, result.key + other.key, rows)
        numbers = result.of_kind("number")
        if self.chance(0.08) and result.of_kind("list"):
            alias = self.name()
            values = rng.choice(result.of_kind("list"))
            # A list can have the same value twice, so only the position completes the key.
            unnest = f", unnest({values}) WITH ORDINALITY {alias}(x, position)"
            columns = {**result.columns, "number": [*numbers, f"{alias}.x"]}
            key = [*result.key, f"{alias}.position"]
            return Relation(Sql(result.sql, unnest, shorter=[result.sql]), columns, key, result.rows * 2)
        if self.chance(0.08):
            alias = self.name()
            lateral = Sql(", LATERAL (", self.correlated_aggregate(result), f") {alias}(x)")
            columns = {**result.columns, "number": [*numbers, f"{alias}.x"]}
            return Relation(Sql(result.sql, lateral, shorter=[result.sql]), columns, result.key, result.rows)
        return result

    # ---- SELECT ----

    def aggregate(self, source):
        rng = self.rng
        number = self.number(source)
        kind, value = self.expression(source)
        order = Sql(" ORDER BY ", rng.choice(["", f"{source.key[0]} DESC, "]), ", ".join(source.key))
        key = f"({', '.join(source.key)})"
        choices = [
            ("number", Sql("count(*)")),
            ("number", Sql("count(", value, ")")),
            ("number", Sql("count(DISTINCT ", value, ")")),
            ("number", Sql("sum(", number, ")")),
            ("number", Sql("sum(DISTINCT ", number, ")")),
            ("inexact", Sql("avg(", number, ")")),
            (kind, Sql(rng.choice(["min(", "max("]), value, ")")),
            (kind, Sql("arg_max(", value, f", {key})")),
            (kind, Sql("first(", value, order, ")")),
            ("number", Sql("quantile_disc(", number, f", {rng.choice([0, 0.3, 1])})")),
            ("list", Sql("quantile_disc(", number, ", [0.1, 0.9])")),
            ("inexact", Sql("median(", number, ")")),
            ("list", Sql("max(", number, ", 3)")),
            ("list", Sql("list(DISTINCT ", number, " ORDER BY ", number, ")")),
            ("other", Sql("histogram((", number, ") % 3)")),
            ("inexact", Sql("stddev_pop(", number, ")")),
            ("list", Sql("(list(", number, order, "))[:3]")),
            ("text", Sql("md5(string_agg(", number, "::VARCHAR, ','", order, "))")),
            ("number", Sql("approx_count_distinct(", value, ")")),
            ("bool", Sql(rng.choice(["bool_and(", "bool_or("]), self.predicate(source, 0), ")")),
        ]
        if source.of_kind("double"):
            choices.append(("double", Sql(f"sum({rng.choice(source.of_kind('double'))})")))
        result_kind, sql = rng.choice(choices)
        if self.chance(0.2) and "[:3]" not in str(sql) and "md5" not in str(sql):
            sql = Sql(sql, optional(" FILTER (WHERE ", self.predicate(source, 0), ")"))
        if result_kind == "inexact":
            result_kind, sql = "double", quarters(sql)
        return result_kind, Sql(sql, shorter=["count(*)"])

    def window(self, source, only_peers=False):
        rng = self.rng
        kind, value = self.expression(source)
        number = self.number(source)
        order = ", ".join(f"{column}{rng.choice(['', ' DESC', ' NULLS FIRST'])}" for column in source.key)
        partition = optional("PARTITION BY ", self.number(source), " ")
        if only_peers or self.chance(0.2):
            # Peers get the same values.
            function = rng.choice([Sql("rank()"), Sql("cume_dist()"), Sql("sum(", number, ")")])
            is_exact = str(function) != "cume_dist()"
            frame = optional(rng.choice([" RANGE BETWEEN 5 PRECEDING AND 5 FOLLOWING", ""]))
            frame = frame if str(function).startswith("sum") else ""
            sql = Sql(function, " OVER (", partition, "ORDER BY ", self.number(source, 0), frame, ")")
            return ("number", sql) if is_exact else ("double", quarters(sql))
        kind, function = rng.choice(
            [
                ("number", Sql("row_number()")),
                ("number", Sql("ntile(3)")),
                (kind, Sql(rng.choice(["lag(", "lead("]), value, rng.choice([")", ", 2)", " IGNORE NULLS)"]))),
                (kind, Sql(rng.choice(["first_value(", "last_value(", "min(", "max("]), value, ")")),
                ("number", Sql("sum(", number, ")")),
                ("inexact", Sql("avg(", number, ")")),
                ("number", Sql("count(DISTINCT ", number, ")")),
            ]
        )
        frame = ""
        if not str(function).startswith(("row_number", "ntile", "lag", "lead")):
            start = rng.choice(["UNBOUNDED PRECEDING", "3 PRECEDING", "CURRENT ROW"])
            end = rng.choice(["UNBOUNDED FOLLOWING", "2 FOLLOWING", "CURRENT ROW"])
            exclude = rng.choice(["", "", " EXCLUDE CURRENT ROW"])
            frame = optional(f" {rng.choice(['ROWS', 'GROUPS'])} BETWEEN {start} AND {end}{exclude}")
        sql = Sql(function, " OVER (", partition, "ORDER BY ", order, frame, ")", shorter=["1"])
        return ("double", quarters(sql)) if kind == "inexact" else (kind, sql)

    def where(self, source, depth):
        # Conditions at every level would leave no rows at the top.
        count = self.rng.choice([0, 0, 1, 1, 2]) if depth == 2 else self.rng.choice([0, 0, 0, 0, 1])
        return SqlList(" WHERE ", " AND ", [self.predicate(source) for _ in range(count)])

    @staticmethod
    def columns_sql(expressions):
        return SqlList("", ", ", [Sql(sql, f" AS c{i}") for i, (_, sql) in enumerate(expressions)], 1)

    def select(self, depth, kinds=None):
        """A SELECT with the columns c0, c1, ... If kinds are given, the columns have these."""
        rng = self.rng
        source = self.joined(depth)
        values = [self.expression(source, kind) for kind in kinds or [None] * rng.randint(1, 3)]
        style = "aggregate" if not kinds and self.chance(0.45) else rng.choice(["plain", "distinct", "window"])
        if style == "aggregate":
            return self.aggregation(source, depth)
        if style == "window" and not kinds:
            values.append(self.window(source))
            if rng.randint(1, 2) == 2:
                # Rows without any difference get different numbers. Two such columns could be combined in any way.
                values.append(self.window(source, only_peers=True))
        columns = self.columns_sql(values)
        distinct = last = ""
        if style == "distinct" and self.chance(0.3):
            distinct, last = "DISTINCT ON (c0) ", f" ORDER BY c0, {', '.join(source.key)}"
        elif style == "distinct":
            distinct = optional("DISTINCT ")
        elif style == "window" and not kinds and self.chance(0.3):
            last = optional(f" QUALIFY c{len(values) - 1} IS NOT NULL")
        sql = Sql("SELECT ", distinct, columns, " FROM ", source.sql, self.where(source, depth), last)
        return Select(sql, [kind for kind, _ in values], source.rows)

    def aggregation(self, source, depth):
        rng = self.rng
        groups = [self.expression(source) for _ in range(rng.choice([0, 1, 1, 2, 2, 3]))]
        aggregates = [self.aggregate(source) for _ in range(rng.randint(1, 4))]
        columns = self.columns_sql([*groups, *aggregates])
        group_by = Sql(" GROUP BY ALL") if groups else ""
        if groups and self.chance(0.2):
            names = [str(sql) for _, sql in groups]
            sets = f"GROUPING SETS (({', '.join(names)}), ({names[0]}), ())"
            style = rng.choice([f"ROLLUP ({', '.join(names)})", f"CUBE ({', '.join(names)})", sets])
            group_by = Sql(" GROUP BY ", style, shorter=[" GROUP BY ALL"])
        having = ""
        if self.chance(0.2):
            condition = rng.choice([f"count(*) > {rng.randint(1, 5)}", Sql(self.aggregate(source)[1], " IS NOT NULL")])
            having = optional(" HAVING ", condition)
        sql = Sql("SELECT ", columns, " FROM ", source.sql, self.where(source, depth), group_by, having)
        return Select(sql, [kind for kind, _ in [*groups, *aggregates]], min(source.rows, 3000))

    def set_operation(self, depth):
        rng = self.rng
        kinds = rng.choices(["number", "text", "date", "bool"], k=rng.randint(1, 2))
        left, right = self.select(depth, kinds), self.select(depth, kinds)
        operator = rng.choice(["UNION", "UNION ALL", "EXCEPT", "EXCEPT ALL", "INTERSECT", "INTERSECT ALL"])
        sql = Sql("(", left.sql, f") {operator} (", right.sql, ")", shorter=[left.sql, right.sql])
        return Select(sql, left.kinds, left.rows + right.rows)

    def recursion(self):
        """Follows k -> id for a few steps."""
        start, step = self.table(300), self.table(3000)
        (start_id, start_k, *_), (step_id, step_k, *_) = start.of_kind("number"), step.of_kind("number")
        first = Sql(f"SELECT {start_id} AS c0, 1 AS c1 FROM ", start.sql, f" WHERE {start_k} > 2")
        again = Sql(f"SELECT {step_k}, r.c1 + 1 FROM steps r JOIN ", step.sql, f" ON {step_id} = r.c0")
        union = self.rng.choice(["UNION ALL", "UNION"])
        steps = Sql(first, f" {union} ", again, f" WHERE r.c1 < {self.rng.randint(2, 5)}")
        return Select(Sql("WITH RECURSIVE steps AS (", steps, ") FROM steps"), ["number", "number"], start.rows * 5)

    # ---- Statements ----

    def query(self):
        """Returns a query and whether its result is ordered."""
        rng = self.rng
        definitions = []
        for number in range(rng.choice([0, 0, 0, 1, 2])):
            cte = self.select(1)
            materialized = rng.choice(["", "MATERIALIZED ", "NOT MATERIALIZED "])
            definitions.append(Sql(f"cte{number} AS {materialized}(", cte.sql, ")"))
            self.ctes.append(Select(f"cte{number}", cte.kinds, cte.rows))
        style = rng.random()
        if style < 0.12:
            body = self.set_operation(1)
        elif style < 0.15 and not self.ctes:
            body = self.recursion()
        else:
            body = self.select(2)
        prefix = Sql(SqlList("WITH ", ", ", definitions), " ") if definitions else ""
        if self.chance(0.4):
            direction = rng.choice(["", " DESC", " NULLS FIRST"])
            limits = ["", " LIMIT 1", " LIMIT 10", " LIMIT 10 OFFSET 5", " LIMIT 3000", " LIMIT 20%", " LIMIT 0"]
            limit = rng.choices(limits, [4, 2, 4, 2, 4, 2, 0.5])[0]
            return Sql(prefix, "FROM (", body.sql, ") ORDER BY ALL", optional(direction), optional(limit)), True
        return Sql(prefix, body.sql), False

    def scan(self):
        """A query without ORDER BY that DuckDB nevertheless defines the order of, if it keeps the order of the files"""
        rng = self.rng

        def rows(kinds):
            # not a common table expression, whose rows have no order
            source = self.table(unique=True)
            values = [self.expression(source, kind) for kind in kinds]
            where = SqlList(" WHERE ", " AND ", [self.predicate(source, 0) for _ in range(rng.randint(0, 1))])
            return Sql("SELECT ", self.columns_sql(values), " FROM ", source.sql, where)

        kinds = rng.choices(list(KINDS), k=rng.randint(1, 4))
        sql = rows(kinds)
        if self.chance(0.2):
            sql = Sql("(", sql, " UNION ALL ", rows(kinds), ")", shorter=[sql])
        if self.chance(0.2):
            sql = Sql("SELECT *, row_number() OVER () AS ", f"c{len(kinds)} FROM (", sql, ")", shorter=[sql])
            kinds = [*kinds, "number"]
        if self.chance(0.5):
            sql = Sql("FROM (", sql, ")", optional(rng.choice([" LIMIT 10", " LIMIT 5000", " LIMIT 100 OFFSET 700"])))
        return Select(sql, kinds, 5000)

    def copy(self):
        rng = self.rng
        query, ordered = self.query()
        style = rng.choice(["parquet", "csv", "partitions", "threads", "sizes"])
        options, file, ordered = {
            "parquet": ("FORMAT parquet", "/rows.parquet", ordered),
            "csv": ("FORMAT csv, HEADER", "/rows.csv", ordered),
            "partitions": ("FORMAT parquet, PARTITION_BY (part)", "", False),
            "threads": ("FORMAT parquet, PER_THREAD_OUTPUT", "", False),
            "sizes": ("FORMAT parquet, FILE_SIZE_BYTES '50KB'", "", False),
        }[style]
        if style == "partitions":
            # The names of the directories must differ in more than their case.
            query = Sql("SELECT *, lower(left(c0::VARCHAR, 1)) AS part FROM (", query, ")")
        read_back = f"FROM read_parquet('{{target}}{file or '/**/*.parquet'}')"
        if style == "csv":
            read_back = f"FROM read_csv('{{target}}{file}', all_varchar = true)"
        return Statement(Sql("COPY (", query, f") TO '{{target}}{file}' ({options})"), ordered, read_back)

    def failure(self):
        """A query that fails for exactly one row"""
        source = self.table()
        bad_row = f"CASE WHEN {source.key[0]} = {self.rng.randrange(max(source.rows, 1))} THEN 'bad' ELSE '1' END"
        aggregate = self.rng.choice(["sum", "min", "list"])
        return Sql(f"SELECT {aggregate}(({bad_row})::INTEGER) AS c0 FROM ", source.sql), False

    def prepared(self):
        self.parameters = {}
        query, ordered = self.query()
        return Statement(PreparedSql(query, self.parameters), ordered)

    def create_table(self):
        query, ordered = self.query()
        return Statement(Sql("CREATE OR REPLACE TEMP TABLE result AS ", query), ordered, "FROM result")

    def statement(self):
        rng = self.rng
        kinds = {
            self.copy: 8,
            self.create_table: 3,
            self.prepared: 6,
            lambda: Statement(self.scan().sql, ordered=True): 8 if self.keeps_order else 0,
            lambda: Statement(*self.failure()): 2,
            lambda: Statement(*self.query()): 73,
        }
        return rng.choices(list(kinds), kinds.values())[0]()
