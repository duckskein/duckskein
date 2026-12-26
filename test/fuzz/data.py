"""Random data files for the SQL fuzz test.

All tables have the same columns, so that every query fits every table. They differ in how their rows are stored, which
decides how the scans are divided between the Workers. The type of the join key differs, too: equal keys have to meet.
"""

from dataclasses import dataclass

COLUMN_TYPES = {
    "id": "BIGINT",  # unique in each table
    "k": "BIGINT",  # a skewed join key, in some tables of another type of KEY_TYPES
    "g": "BIGINT",  # few different values
    "i": "BIGINT",
    "n": "DECIMAL(9,2)",
    "f": "DOUBLE",
    "s": "VARCHAR",
    "d": "DATE",
    "ts": "TIMESTAMP",
    "b": "BOOLEAN",
    "l": "BIGINT[]",
    "st": "STRUCT(a BIGINT, b VARCHAR)",
    "o": None,  # one of OTHER_TYPES, which all tables of a data set have in common
}
KEY_TYPES = ("BIGINT", "INTEGER", "SMALLINT")
# Type -> how to make a value from a small number
OTHER_TYPES = {
    "HUGEINT": "({0} - 5)::HUGEINT * 12345678901234567890123",
    "FLOAT": "({0} / 4)::FLOAT",
    "UUID": "{0}::UHUGEINT::UUID",
    "BLOB": "encode(repeat('\\x', {0}::INTEGER))",
    "TIME": "TIME '10:00:00' + to_seconds({0})",
    "TIMESTAMPTZ": "TIMESTAMPTZ '2024-03-10 01:00:00+00' + to_hours({0})",
    "INTERVAL": "to_hours({0} * 7)",
    "MAP(VARCHAR, BIGINT)": "MAP {{'a': {0}, 'b': NULL}}",
    "BIGINT[2]": "[{0}, NULL]::BIGINT[2]",
    "STRUCT(x BIGINT[])[]": "[{{'x': [{0}]}}, NULL]::STRUCT(x BIGINT[])[]",
}


@dataclass(frozen=True)
class Table:
    name: str
    rows: int
    # Statements that write the files. They only have to run once.
    files: list
    # Statements that every session needs
    session: list


def random_rows(rng, other_type, first, last, key_type="BIGINT"):
    """A SELECT of the rows with the ids first .. last - 1."""

    def pick(count):
        # depends on nothing but the row and the seed, so that the same seed always gives the same data
        return f"(hash(r, {rng.randrange(10**6)}) % {count})::BIGINT"

    def nullable(value):
        share = rng.choice([0, 0, 5, 30, 100 if rng.random() < 0.1 else 10])
        return f"CASE WHEN {pick(100)} >= {share} THEN {value} END" if share else value

    keys = rng.choice([50, 400, 3000])
    hot_key = f"CASE WHEN {pick(100)} < {rng.choice([0, 5, 20])} THEN 7 ELSE {pick(keys)} END"
    text = rng.choice(
        [
            f"'s' || {pick(200)}",
            f"repeat('long ', 1 + {pick(8)}) || {pick(50)}",
            f"['', 'a', 'A', 'b c', 'ä', '🦆', '\"', ',', 'null'][1 + {pick(9)}]",
        ]
    )
    # Multiples of 1/4: sums are exact in any order.
    double = f"({pick(4000)} - 2000) / 4"
    double = f"CASE {pick(200)} WHEN 0 THEN 'nan'::DOUBLE WHEN 1 THEN 'inf'::DOUBLE ELSE {double} END"
    values = {
        "id": "r",
        "k": f"({nullable(hot_key)})::{key_type}",
        "g": nullable(pick(rng.choice([2, 7, 20]))),
        "i": nullable(f"{pick(2000)} - 1000"),
        "n": nullable(f"(({pick(200000)} - 100000) / 100)::DECIMAL(9,2)"),
        "f": nullable(double),
        "s": nullable(text),
        "d": nullable(f"DATE '2024-01-01' + {pick(500)}::INTEGER"),
        "ts": nullable(f"TIMESTAMP '2024-01-01' + to_minutes({pick(600000)})"),
        "b": nullable(f"{pick(2)} = 0"),
        "l": nullable(f"[x FOR x IN range({pick(4)})] || [{nullable(pick(10))}]"),
        "st": nullable(f"{{'a': {nullable(pick(10))}, 'b': {nullable(text)}}}"),
        "o": nullable(OTHER_TYPES[other_type].format(pick(30))),
    }
    columns = ", ".join(f"{value} AS {name}" for name, value in values.items())
    return f"SELECT {columns} FROM range({first}, {last}) t(r)"


def random_tables(rng, directory):
    """The tables of one data set, with files in `directory`."""
    other_type = rng.choice(list(OTHER_TYPES))
    names = ", ".join(COLUMN_TYPES)
    types = ", ".join(f"'{name}': '{type or other_type}'" for name, type in COLUMN_TYPES.items())

    def table(name, sizes, suffix, options, source):
        """A view on one file per size. `{files}` in the source stands for their names."""
        files, first = [], 0
        # The views of other files name the types of their columns.
        key_type = rng.choice(KEY_TYPES) if suffix == "parquet" else "BIGINT"
        for number, size in enumerate(sizes):
            rows = random_rows(rng, other_type, first, first + size, key_type)
            files.append(f"COPY ({rows}) TO '{directory}/{name}_{number}.{suffix}' ({options});")
            first += size
        view = f"CREATE VIEW {name} AS {source.replace('{files}', f'{directory}/{name}_*.{suffix}')};"
        return Table(name, first, files, [view])

    def changing_schema(name, sizes):
        """Parquet files whose columns differ in order and type"""
        source = "read_parquet('{files}', union_by_name = true, filename = true)"
        # The names of the files are the same wherever a scan runs.
        view = f"SELECT {names} FROM (SELECT * REPLACE (coalesce(s, parse_filename(filename)) AS s) FROM {source})"
        result = table(name, sizes, "parquet", "FORMAT parquet", view)
        for number in range(1, len(sizes), 2):
            reverse = ", ".join(reversed(COLUMN_TYPES))
            reverse = reverse.replace("i,", "i::SMALLINT AS i,").replace("b, ", "")
            result.files[number] = result.files[number].replace("COPY (", f"COPY (SELECT {reverse} FROM (", 1)
            result.files[number] = result.files[number].replace(") TO '", ")) TO '", 1)
        return result

    def partitioned(name, size):
        target = f"{directory}/{name}"
        rows = random_rows(rng, other_type, 0, size)
        files = [f"COPY ({rows}) TO '{target}' (FORMAT parquet, PARTITION_BY (g));"]
        source = f"read_parquet('{target}/*/*.parquet', hive_types = {{'g': 'BIGINT'}})"
        return Table(name, size, files, [f"CREATE VIEW {name} AS SELECT {names} FROM {source};"])

    def in_memory(name, size):
        rows = random_rows(rng, other_type, 0, size, rng.choice(KEY_TYPES))
        return Table(name, size, [], [f"CREATE TABLE {name} AS {rows};"])

    # The Workers share one large file by its row groups.
    large = "FROM read_parquet('{files}')"
    if rng.random() < 0.5:
        rows = "read_parquet('{files}', file_row_number = true)"
        large = f"SELECT * EXCLUDE (file_row_number) REPLACE (file_row_number AS i) FROM {rows}"
    parts = [rng.choice([1, 100, 2048, 5000]) for _ in range(rng.randint(2, 7))]
    parts.insert(rng.randrange(len(parts)), 0)
    lines = f"FROM read_csv('{{files}}', header = true, quote = '\"', escape = '\"', columns = {{{types}}})"
    documents = f"FROM read_json('{{files}}', columns = {{{types}}})"
    return [
        table("large", [rng.choice([20_000, 60_000])], "parquet", "FORMAT parquet, ROW_GROUP_SIZE 2048", large),
        table("parts", parts, "parquet", "FORMAT parquet", "FROM read_parquet('{files}')"),
        table("small", [rng.choice([5, 40, 900])], "parquet", "FORMAT parquet", "FROM read_parquet('{files}')"),
        table("nothing", [0], "parquet", "FORMAT parquet", "FROM read_parquet('{files}')"),
        table("lines", [rng.choice([0, 10, 3000]), rng.choice([1, 2000]), 500], "csv", "FORMAT csv, HEADER", lines),
        table("documents", [rng.choice([20, 1000]), 300], "json", "FORMAT json", documents),
        changing_schema("evolved", [rng.choice([5, 700]) for _ in range(rng.randint(2, 4))]),
        partitioned("hive", rng.choice([300, 6000])),
        # only the Coordinator can read it
        in_memory("local_rows", rng.choice([10, 2500])),
    ]
