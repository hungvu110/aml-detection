"""The job end to end on a local folder: a Delta table at a path stands in for the Unity Catalog name (see `run`'s `saveAsTable`)."""
import datetime as dt
import hashlib
import json

import pytest

from aml_ingestion import datasets, job
from aml_ingestion.transform import SchemaError

DS = datasets.IBM_TRANS


def rows(n, day, label=0):
    return [("HI-Small", dt.datetime(2022, 9, 1, 0, 20), "10", "A1", "20", "B2", 1.5, "US Dollar", 1.5, "US Dollar", "Cheque", label, day) for _ in range(n)]


def drop(spark, root, n=3, day=dt.date(2022, 9, 1), drop_id=None, dropped_at="2026-12-12T08:56:58Z", label=0):
    folder = root / "business_date=2022-09-01"
    if drop_id:
        folder = folder / f"drop_id={drop_id}"
    spark.createDataFrame(rows(n, day, label), schema=DS.file_schema).coalesce(1).write.parquet(str(folder / "tmp"))
    part = next((folder / "tmp").glob("*.parquet"))
    target = folder / "part-00000.parquet"
    part.rename(target)
    sha = hashlib.sha256(target.read_bytes()).hexdigest()
    (folder / "_manifest.json").write_text(json.dumps({
        "source": "ibm", "dataset": "trans", "business_date": "2022-09-01", "variant": "HI-Small", "drop_id": drop_id or "d1",
        "dropped_at": dropped_at, "total_rows": n, "files": [{"path": "part-00000.parquet", "rows": n, "sha256": sha}]}))
    return folder


def test_sha256_of_matches_hashlib(spark, tmp_path):
    f = tmp_path / "x.bin"
    f.write_bytes(b"abc" * 100000)
    assert job.sha256_of(spark, f.as_uri()) == hashlib.sha256(f.read_bytes()).hexdigest()


def test_find_manifests_sees_the_day_and_its_redrops(spark, tmp_path):
    drop(spark, tmp_path)
    drop(spark, tmp_path, drop_id="d2", dropped_at="2026-12-13T00:00:00Z")
    found = job.find_manifests(spark, f"file://{tmp_path}/business_date=2022-09-01")
    assert sorted(m["drop_id"] for _, m in found) == ["d1", "d2"]


def test_find_manifests_of_a_day_that_was_not_dropped_is_empty(spark, tmp_path):
    assert job.find_manifests(spark, f"file://{tmp_path}/business_date=2099-01-01") == []


def run_day(spark, tmp_path, **kwargs):
    written, recorded = [], []
    code = job.run(spark, _local(DS, tmp_path), "2022-09-01", "HI-Small", "run-1", write=lambda df, *a: written.append(df.collect()),
                   record=lambda rows_: recorded.append(rows_), **kwargs)
    return code, written, recorded


def _local(dataset, root):
    """The same dataset, but its landing folder is a local one."""
    import dataclasses

    class Local(type(dataset)):
        def landing_path(self, business_date, variant):
            return f"file://{root}/business_date={business_date}"

    return Local(**{f.name: getattr(dataset, f.name) for f in dataclasses.fields(dataset)})


def test_run_loads_a_good_day(spark, tmp_path):
    drop(spark, tmp_path, n=3)
    code, written, _ = run_day(spark, tmp_path)
    assert code == 0 and len(written) == 1 and len(written[0]) == 3
    assert written[0][0]["run_id"] == "run-1" and written[0][0]["source_file"].endswith("/part-00000.parquet")


def test_run_takes_the_newest_drop(spark, tmp_path):
    drop(spark, tmp_path, n=3)
    drop(spark, tmp_path, n=5, drop_id="d2", dropped_at="2026-12-13T00:00:00Z")
    code, written, _ = run_day(spark, tmp_path)
    assert code == 0 and len(written[0]) == 5


def test_run_writes_nothing_when_a_row_is_of_another_day(spark, tmp_path):
    drop(spark, tmp_path, n=3, day=dt.date(2022, 9, 2))
    code, written, _ = run_day(spark, tmp_path)
    assert code == 1 and written == []


def test_run_writes_nothing_when_the_file_changed_after_the_manifest(spark, tmp_path):
    folder = drop(spark, tmp_path, n=3)
    manifest = json.loads((folder / "_manifest.json").read_text())
    manifest["files"][0]["sha256"] = "0" * 64
    (folder / "_manifest.json").write_text(json.dumps(manifest))
    code, written, _ = run_day(spark, tmp_path)
    assert code == 1 and written == []


def test_run_stops_on_a_day_that_was_not_dropped(spark, tmp_path):
    from aml_ingestion.manifest import ManifestError

    with pytest.raises(ManifestError):
        run_day(spark, tmp_path)


def test_run_stops_on_a_file_with_another_schema(spark, tmp_path):
    folder = drop(spark, tmp_path, n=3)
    spark.range(2).write.mode("overwrite").parquet(str(folder / "other"))
    (folder / "part-00000.parquet").unlink()
    next((folder / "other").glob("*.parquet")).rename(folder / "part-00000.parquet")
    with pytest.raises(SchemaError):
        run_day(spark, tmp_path)


def test_write_delta_replaces_only_its_own_day_and_variant_and_leaves_the_table_alone(spark):
    import dataclasses
    from aml_ingestion.transform import to_bronze, with_source_file

    ds = dataclasses.replace(DS, table="default.bronze_trans_test")
    empty = to_bronze(with_source_file(spark.createDataFrame([], DS.file_schema)), ds, business_date="2022-09-01", run_id="x", loaded_at=dt.datetime(2026, 1, 1))
    empty.write.format("delta").partitionBy("ingest_date", "variant").saveAsTable(ds.table)  # as schema_apply makes it

    def frame(n, variant, day):
        raw = [(variant, *r[1:12], dt.date.fromisoformat(day)) for r in rows(n, None)]
        return to_bronze(with_source_file(spark.createDataFrame(raw, DS.file_schema)), ds, business_date=day, run_id="r", loaded_at=dt.datetime(2026, 1, 1))

    job.write_delta(frame(3, "HI-Small", "2022-09-01"), ds, "2022-09-01", "HI-Small")
    job.write_delta(frame(2, "LI-Large", "2022-09-01"), ds, "2022-09-01", "LI-Large")
    job.write_delta(frame(4, "HI-Small", "2022-09-02"), ds, "2022-09-02", "HI-Small")
    job.write_delta(frame(5, "HI-Small", "2022-09-01"), ds, "2022-09-01", "HI-Small")  # the first day again
    counts = {(r["ingest_date"].isoformat(), r["variant"]): r["n"] for r in spark.table(ds.table).groupBy("ingest_date", "variant").count().withColumnRenamed("count", "n").collect()}
    assert counts == {("2022-09-01", "HI-Small"): 5, ("2022-09-01", "LI-Large"): 2, ("2022-09-02", "HI-Small"): 4}
    assert spark.sql(f"DESCRIBE DETAIL {ds.table}").first()["partitionColumns"] == ["ingest_date", "variant"]


def test_write_delta_writes_ibm_trans_in_the_order_of_the_sending_account(spark):
    import dataclasses
    from aml_ingestion.transform import to_bronze, with_source_file

    ds = dataclasses.replace(DS, table="default.bronze_trans_order_test")
    empty = to_bronze(with_source_file(spark.createDataFrame([], DS.file_schema)), ds, business_date="2022-09-01", run_id="x", loaded_at=dt.datetime(2026, 1, 1))
    empty.write.format("delta").partitionBy("ingest_date", "variant").saveAsTable(ds.table)
    raw = [(*r[:3], account, *r[4:]) for account, r in zip(["Z9", "M5", "A1"], rows(3, dt.date(2022, 9, 1)))]  # reverse order
    frame = to_bronze(with_source_file(spark.createDataFrame(raw, DS.file_schema).coalesce(1)), ds, business_date="2022-09-01", run_id="r",
                      loaded_at=dt.datetime(2026, 1, 1))
    job.write_delta(frame, ds, "2022-09-01", "HI-Small")
    assert [r["from_account_raw"] for r in spark.table(ds.table).collect()] == ["A1", "M5", "Z9"]


def test_the_sort_order_of_a_dataset_names_columns_of_its_table():
    for ds in datasets.DATASETS.values():
        table_columns = {c.table for c in ds.columns} | {"ingest_date", "variant"}
        assert set(ds.sort_within_files) <= table_columns, ds.name


def test_run_loads_a_tx_log_day_whose_files_have_no_date_column(spark, tmp_path, tx_row):
    tx = datasets.TX_LOG
    folder = tmp_path / "business_date=2025-01-01"
    spark.createDataFrame([tx_row(), tx_row(), tx_row()], schema=tx.file_schema).coalesce(1).write.parquet(str(folder / "tmp"))
    part = next((folder / "tmp").glob("*.parquet"))
    target = folder / "part-00000.parquet"
    part.rename(target)
    (folder / "_manifest.json").write_text(json.dumps({
        "source": "amlgentex", "dataset": "tx_log", "business_date": "2025-01-01", "drop_id": "d1", "dropped_at": "2026-12-12T08:58:20Z", "total_rows": 3,
        "files": [{"path": "part-00000.parquet", "rows": 3, "sha256": hashlib.sha256(target.read_bytes()).hexdigest()}]}))
    written = []
    code = job.run(spark, _local(tx, tmp_path), "2025-01-01", None, "run-1", write=lambda df, *a: written.append(df.collect()), record=lambda r: None)
    assert code == 0 and len(written[0]) == 3 and written[0][0]["shard_id"] == "s07"


def by_rule(recorded):
    from aml_governance.results import COLUMNS

    return {dict(zip(COLUMNS, r))["rule_id"]: dict(zip(COLUMNS, r)) for r in recorded[0]}


def test_a_good_day_passes_the_quality_gate_and_every_check_is_recorded_as_published(spark, tmp_path):
    drop(spark, tmp_path, n=3)
    code, written, recorded = run_day(spark, tmp_path)
    assert code == 0 and len(written) == 1 and len(recorded) == 1
    rules = by_rule(recorded)
    assert all(r["success"] and r["published"] for r in rules.values())
    assert {"columns_match", "rows_match_manifest", "is_laundering_is_a_flag", "payment_format_valid"} <= set(rules)
    assert rules["rows_match_manifest"]["observed_value"] == "3" and rules["rows_match_manifest"]["engine"] == "aml"
    assert rules["columns_match"]["table_name"] == "aml_ibm.bronze.trans" and rules["columns_match"]["source_system"] == "IBM"


def test_a_blocking_quality_failure_writes_nothing_but_still_records_the_results(spark, tmp_path):
    drop(spark, tmp_path, n=3, label=7)  # is_laundering must be 0 or 1
    code, written, recorded = run_day(spark, tmp_path)
    assert code == 1 and written == []
    rules = by_rule(recorded)
    failing = rules["is_laundering_is_a_flag"]
    assert failing["success"] is False and failing["level"] == "BLOCK" and failing["unexpected_count"] == 3
    assert all(r["published"] is False for r in rules.values())


def test_when_the_write_fails_after_an_open_gate_the_results_say_not_published_and_the_error_is_not_hidden(spark, tmp_path):
    drop(spark, tmp_path, n=3)
    recorded = []

    def broken_write(*args):
        raise RuntimeError("the table refused the write")

    with pytest.raises(RuntimeError, match="refused"):
        job.run(spark, _local(DS, tmp_path), "2022-09-01", "HI-Small", "run-1", write=broken_write, record=lambda r: recorded.append(r))
    assert len(recorded) == 1 and all(dict(zip(__import__("aml_governance.results", fromlist=["COLUMNS"]).COLUMNS, r))["published"] is False for r in recorded[0])


def test_write_dq_replaces_the_rows_of_one_run_and_keeps_the_others(spark):
    from aml_governance.results import COLUMNS, schema

    spark.sql("DROP TABLE IF EXISTS default.dq_test")
    spark.createDataFrame([], schema()).write.format("delta").saveAsTable("default.dq_test")  # no partition, as the contract (one file a run)

    def rows_of(run_id, n):
        base = ["aml_ibm.bronze.trans", dt.date(2022, 9, 1), run_id, "r", "IBM", "bronze.trans", "1.0.0", "schema", "gx", "BLOCK", True, "x", "y", None, True,
                dt.datetime(2026, 12, 17)]
        return [tuple(base[:3] + [f"rule{i}"] + base[4:]) for i in range(n)]

    job.write_dq(rows_of("run-1", 3), table="default.dq_test")
    job.write_dq(rows_of("run-1", 3), table="default.dq_test")  # a retry of the same run
    job.write_dq(rows_of("run-2", 2), table="default.dq_test")
    counts = {r["run_id"]: r["n"] for r in spark.table("default.dq_test").groupBy("run_id").count().withColumnRenamed("count", "n").collect()}
    assert counts == {"run-1": 3, "run-2": 2}
    assert spark.table("default.dq_test").columns == COLUMNS


def test_write_dq_with_nothing_to_write_is_a_no_op():
    job.write_dq([])


def test_write_dq_writes_one_file_even_when_spark_splits_the_rows(spark, monkeypatch):
    """In the cluster `createDataFrame` splits a list over the 4 executor cores, so one run wrote up to 4 files of a few KB (about 22 a day)."""
    from aml_governance.results import schema

    spark.sql("DROP TABLE IF EXISTS default.dq_files")
    spark.createDataFrame([], schema()).write.format("delta").saveAsTable("default.dq_files")
    split = spark.createDataFrame
    monkeypatch.setattr(spark, "createDataFrame", lambda rows, kind: split(rows, kind).repartition(4))
    base = ["aml_ibm.bronze.trans", dt.date(2022, 9, 1), "run-1", "r", "IBM", "bronze.trans", "1.0.0", "schema", "gx", "BLOCK", True, "x", "y", None, True,
            dt.datetime(2026, 12, 23)]
    job.write_dq([tuple(base[:3] + [f"rule{i}"] + base[4:]) for i in range(20)], table="default.dq_files")
    assert spark.sql("DESCRIBE DETAIL default.dq_files").first()["numFiles"] == 1
    assert spark.table("default.dq_files").count() == 20


def test_files_for_gives_one_file_per_million_rows_and_at_most_four():
    from aml_ingestion.file_count import files_for

    assert [files_for(n) for n in (0, 1, 1_000_000, 1_000_001, 3_500_000, 50_000_000)] == [1, 1, 1, 2, 4, 4]
