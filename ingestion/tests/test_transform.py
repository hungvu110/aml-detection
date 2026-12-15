import datetime as dt

import pytest
from pyspark.sql import types as T

from aml_ingestion import datasets
from aml_ingestion.transform import SchemaError, check_file_schema, file_stats, to_bronze, with_source_file

DS = datasets.IBM_TRANS
LOADED_AT = dt.datetime(2026, 12, 15, 10, 0, 0)


def landing_frame(spark, rows):
    return spark.createDataFrame(rows, schema=DS.file_schema)


def row(ts=dt.datetime(2022, 9, 1, 0, 20), day=dt.date(2022, 9, 1), laundering=0):
    return ("HI-Small", ts, "10", "A1", "20", "B2", 100.5, "US Dollar", 100.5, "US Dollar", "Cheque", laundering, day)


def test_check_file_schema_accepts_the_declared_schema():
    check_file_schema(DS.file_schema, DS)


def test_check_file_schema_names_unknown_missing_and_retyped_columns():
    fields = [f for f in DS.file_schema.fields if f.name != "Payment Format"]
    fields = [T.StructField("Amount Paid", T.StringType()) if f.name == "Amount Paid" else f for f in fields]
    fields.append(T.StructField("surprise", T.StringType()))
    with pytest.raises(SchemaError) as error:
        check_file_schema(T.StructType(fields), DS)
    message = str(error.value)
    assert "unknown column 'surprise'" in message and "missing column 'Payment Format'" in message and "'Amount Paid' is string" in message


def test_to_bronze_has_the_columns_of_the_table_in_order(spark):
    out = to_bronze(with_source_file(landing_frame(spark, [row()])), DS, business_date="2022-09-01", run_id="r1", loaded_at=LOADED_AT)
    assert out.columns == [c.table for c in DS.columns] + ["source_file", "run_id", "loaded_at", "ingest_date"]
    first = out.collect()[0]
    assert first["ingest_date"] == dt.date(2022, 9, 1) and first["run_id"] == "r1" and first["variant"] == "HI-Small"
    assert first["is_laundering"] == 0 and out.schema["is_laundering"].dataType == T.IntegerType()


def test_to_bronze_reads_a_timestamp_without_zone_as_utc(spark):
    out = to_bronze(with_source_file(landing_frame(spark, [row()])), DS, business_date="2022-09-01", run_id="r1", loaded_at=LOADED_AT)
    assert out.schema["ts"].dataType == T.TimestampType()
    assert out.selectExpr("date_format(ts, \"yyyy-MM-dd'T'HH:mm:ss'Z'\")").first()[0] == "2022-09-01T00:20:00Z"


def test_file_stats_counts_rows_and_rows_of_other_days_per_file(spark, tmp_path):
    landing_frame(spark, [row(), row(), row(day=dt.date(2022, 9, 2))]).write.parquet(str(tmp_path / "a"))
    landing_frame(spark, [row()]).write.parquet(str(tmp_path / "b"))
    df = with_source_file(spark.read.schema(DS.file_schema).parquet(str(tmp_path / "a"), str(tmp_path / "b")))
    stats = file_stats(df, "2022-09-01")
    by_folder = {("a" if "/a/" in path else "b"): value for path, value in stats.items()}
    assert by_folder == {"a": (3, 1), "b": (1, 0)}


def test_file_stats_counts_a_missing_business_date_as_wrong(spark, tmp_path):
    bad = list(row()); bad[-1] = None
    landing_frame(spark, [tuple(bad)]).write.parquet(str(tmp_path / "a"))
    df = with_source_file(spark.read.schema(DS.file_schema).parquet(str(tmp_path / "a")))
    assert list(file_stats(df, "2022-09-01").values()) == [(1, 1)]


TX = datasets.TX_LOG


def test_check_file_schema_accepts_the_tx_log_schema_and_asks_for_no_date_column():
    check_file_schema(TX.file_schema, TX)
    assert "business_date" not in TX.file_schema.fieldNames()


def test_tx_log_to_bronze_drops_the_extra_column_and_casts_to_the_table_types(spark, tx_row):
    df = with_source_file(spark.createDataFrame([tx_row()], schema=TX.file_schema))
    out = to_bronze(df, TX, business_date="2025-01-01", run_id="r1", loaded_at=LOADED_AT)
    assert "shard" not in out.columns and out.columns[-4:] == ["source_file", "run_id", "loaded_at", "ingest_date"]
    row = out.collect()[0]
    assert row["shard_id"] == "s07" and out.schema["shard_id"].dataType == T.StringType()  # kept as the file has it
    assert out.schema["phone_changes_orig"].dataType == T.IntegerType() and out.schema["is_sar"].dataType == T.IntegerType()
    assert row["ingest_date"] == dt.date(2025, 1, 1)


def test_file_stats_of_a_dataset_without_a_date_column_finds_no_wrong_day(spark, tmp_path, tx_row):
    spark.createDataFrame([tx_row(), tx_row()], schema=TX.file_schema).write.parquet(str(tmp_path / "a"))
    df = with_source_file(spark.read.schema(TX.file_schema).parquet(str(tmp_path / "a")))
    assert list(file_stats(df, "2025-01-01", date_column=None).values()) == [(2, 0)]
