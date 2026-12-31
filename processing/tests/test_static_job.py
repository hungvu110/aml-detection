"""The job end to end: bronze tables are DataFrames handed to `read`, the silver tables are collected by `write`."""
import datetime as dt

import pytest

from aml_processing import static_job

DAY = dt.date(2025, 1, 1)


def ibm_bronze(spark, entity_name="Corporation #1"):
    accounts = spark.createDataFrame(
        [("HI-Small", "China Bank #1", 1, "A", "E1", entity_name, DAY), ("HI-Small", "China Bank #1", 1, "B", "E2", "Partnership #2", DAY),
         ("HI-Large", "Savings Bank of Seattle", 2, "A", "E1", "Individual #3", DAY)],
        "variant string, bank_name string, bank_id long, account_number string, entity_id string, entity_name string, ingest_date date")
    planted = spark.createDataFrame([("HI-Small", "E2", "Acme Ltd", "Q1", "2025-01-01", "typo")], "variant string, entity_id string, entity_name string, "
                                    "planted_entity_id string, planted_snapshot_date string, perturbation_type string")
    return {"aml_ibm.bronze.accounts": accounts, "aml_ibm.bronze.entity_name_seed": planted}


def amlgentex_bronze(spark):
    accounts = spark.createDataFrame(
        [("s00", 1, "C_1", 10.0, 2.5, 33, "city_1", False, "bank_a", DAY), ("s01", 1, "C_2", 1.0, 1.0, 40, "city_2", True, "bank_a", DAY)],
        "shard_id string, account_id long, customer_id string, init_balance double, salary double, age long, city string, is_sar boolean, bank_id string, ingest_date date")
    names = spark.createDataFrame([("s00", 1, "Ada", "", "", ""), ("s01", 1, "Bob", "", "", "")],
                                  "shard_id string, account_id long, customer_name string, planted_entity_id string, planted_snapshot_date string, perturbation_type string")
    return {"aml_amlgentex.bronze.accounts": accounts, "aml_amlgentex.bronze.customer_name_seed": names}


def run_job(spark, source, tables):
    written, recorded = {}, []
    code = static_job.run(spark, source, "2025-01-01", "run-1", read=tables.__getitem__, write=lambda df, table: written.__setitem__(table, df.collect()),
                          record=recorded.append)
    return code, written, recorded


def test_ibm_loads_account_account_ext_and_bank(spark):
    code, written, recorded = run_job(spark, "ibm", ibm_bronze(spark))
    assert code == 0
    assert sorted(written) == ["aml_ibm.silver.account", "aml_ibm.silver.account_ext", "aml_ibm.silver.bank"]
    assert (len(written["aml_ibm.silver.account"]), len(written["aml_ibm.silver.account_ext"]), len(written["aml_ibm.silver.bank"])) == (3, 3, 2)
    assert {r["source_system"] for r in written["aml_ibm.silver.account"]} == {"IBM"}
    assert {r["run_id"] for r in written["aml_ibm.silver.bank"]} == {"run-1"}
    names = {r["account_key"]: r["entity_name"] for r in written["aml_ibm.silver.account_ext"]}
    assert names["ibm|HI-Small|1|B"] == "Acme Ltd"
    assert len(recorded) == 3 and all(rows and all(row[-2] is True for row in rows) for rows in recorded)  # `published` is the second to last column


def test_amlgentex_loads_account_and_account_ext(spark):
    code, written, _ = run_job(spark, "amlgentex", amlgentex_bronze(spark))
    assert code == 0 and sorted(written) == ["aml_amlgentex.features.account_profile", "aml_amlgentex.silver.account", "aml_amlgentex.silver.account_ext"]
    assert not {"customer_name", "is_sar"} & set(written["aml_amlgentex.features.account_profile"][0].asDict())
    assert {r["source_system"] for r in written["aml_amlgentex.silver.account"]} == {"AMLGENTEX"}
    assert {r["customer_name"] for r in written["aml_amlgentex.silver.account_ext"]} == {"Ada", "Bob"}


def test_one_closed_gate_writes_nothing_and_is_recorded(spark):
    code, written, recorded = run_job(spark, "ibm", ibm_bronze(spark, entity_name="Mystery"))  # no type can be read from this name
    assert code == 1 and written == {}
    flat = [row for rows in recorded for row in rows]
    assert flat and all(row[-2] is False for row in flat)
    failed = {row[3] for row in flat if row[10] is False}
    assert "required_entity_type" in failed


def test_a_source_with_a_duplicate_account_key_is_not_written(spark):
    tables = ibm_bronze(spark)
    tables["aml_ibm.bronze.accounts"] = tables["aml_ibm.bronze.accounts"].union(tables["aml_ibm.bronze.accounts"].limit(1))
    code, written, _ = run_job(spark, "ibm", tables)
    assert code == 1 and written == {}


def test_an_unknown_source_stops(spark):
    with pytest.raises(SystemExit):
        static_job.run(spark, "other", "2025-01-01", "run-1", read=lambda t: None)


def test_write_table_replaces_the_whole_table_and_leaves_it_in_place(spark):
    spark.createDataFrame([("old", 1, "IBM")], "k string, n int, source_system string").write.format("delta").saveAsTable("default.silver_account_test")
    static_job.write_table(spark.createDataFrame([("a", 1, "IBM"), ("b", 2, "IBM")], "k string, n int, source_system string"), "default.silver_account_test")
    static_job.write_table(spark.createDataFrame([("c", 3, "IBM"), ("d", 4, "IBM")], "k string, n int, source_system string"), "default.silver_account_test")
    assert sorted(r["k"] for r in spark.table("default.silver_account_test").collect()) == ["c", "d"]


def test_write_table_writes_few_files_whatever_the_partitions_of_its_frame(spark):
    """The job persists its frames, so adaptive execution does not merge Spark's 200 partitions: IBM silver.bank came out as 200 files of 40 KB."""
    spark.sql("DROP TABLE IF EXISTS default.silver_bank_test")
    spark.createDataFrame([], "k string, n int, source_system string").write.format("delta").saveAsTable("default.silver_bank_test")
    frame = spark.createDataFrame([(f"b{i}", i, "IBM") for i in range(40)], "k string, n int, source_system string").repartition(8)
    static_job.write_table(frame, "default.silver_bank_test")
    assert spark.sql("DESCRIBE DETAIL default.silver_bank_test").first()["numFiles"] == 1
    assert spark.table("default.silver_bank_test").count() == 40
