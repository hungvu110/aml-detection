"""Landing DataFrame to bronze DataFrame, and the facts the bronze gate needs (doc 08 s2.3). Plain functions on DataFrames."""
from datetime import datetime

from pyspark.sql import DataFrame, functions as F
from pyspark.sql import types as T

from aml_ingestion.datasets import Dataset


class SchemaError(RuntimeError):
    """The files do not have the declared columns: nothing is written."""


def check_file_schema(actual: T.StructType, dataset: Dataset) -> None:
    """Unknown, missing or differently typed columns stop the job (nullability is not compared)."""
    expected = {f.name: f.dataType for f in dataset.file_schema.fields}
    found = {f.name: f.dataType for f in actual.fields}
    problems = [f"unknown column {n!r}" for n in sorted(found.keys() - expected.keys())]
    problems += [f"missing column {n!r}" for n in sorted(expected.keys() - found.keys())]
    problems += [f"column {n!r} is {found[n].simpleString()}, expected {expected[n].simpleString()}"
                 for n in sorted(found.keys() & expected.keys()) if found[n] != expected[n]]
    if problems:
        raise SchemaError(f"{dataset.source}/{dataset.name}: " + "; ".join(problems))


def file_stats(df: DataFrame, business_date: str, date_column: str | None = "business_date") -> dict[str, tuple[int, int]]:
    """{input file: (rows, rows whose day is not the day being loaded)}, in one pass. Needs the column `_file` (see `with_source_file`).

    A dataset whose file has no date column (`date_column=None`) has only the folder as its day: no row can be of another day.
    """
    wrong = F.lit(0) if date_column is None else (F.col(date_column).isNull() | (F.col(date_column) != F.lit(business_date).cast("date"))).cast("int")
    rows = df.groupBy("_file").agg(F.count("*").alias("rows"), F.sum(wrong).alias("bad")).collect()
    return {r["_file"]: (r["rows"], int(r["bad"] or 0)) for r in rows}


def with_source_file(df: DataFrame) -> DataFrame:
    return df.withColumn("_file", F.input_file_name())


def to_bronze(df: DataFrame, dataset: Dataset, *, business_date: str, run_id: str, loaded_at: datetime) -> DataFrame:
    """Rename and type the columns as the table, add the loading columns. The columns come out in the order of the contract.

    The session time zone must be UTC: it decides how `ts`, which has no zone in the file, becomes a `timestamp`.
    """
    columns = []
    for c in dataset.columns:
        col = F.col(f"`{c.file}`")
        target = T.TimestampType() if isinstance(c.type, T.TimestampNTZType) else c.stored_as or c.type
        columns.append(col.cast(target).alias(c.table))
    columns += [
        F.col("_file").alias("source_file"),
        F.lit(run_id).alias("run_id"),
        F.lit(loaded_at).cast("timestamp").alias("loaded_at"),
        F.lit(business_date).cast("date").alias("ingest_date"),
    ]
    return df.select(*columns)
