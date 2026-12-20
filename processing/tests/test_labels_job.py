"""The label job end to end: bronze and silver.account are DataFrames handed to `read`, the label tables are collected by `write`."""
import datetime as dt

from aml_processing import labels_job

DAY = dt.date(2025, 1, 1)
SEED = ("shard_id string, account_id long, customer_name string, planted_entity_id string, planted_snapshot_date string, perturbation_type string")


def silver_account(spark, keys):
    return spark.createDataFrame([(k,) for k in keys], "account_key string")


def amlgentex_bronze(spark, silver_keys=("amlgentex|s00|bank_a|1", "amlgentex|s00|bank_b|2")):
    return {
        "aml_amlgentex.bronze.accounts": spark.createDataFrame([("s00", 1, "bank_a"), ("s00", 2, "bank_b")], "shard_id string, account_id long, bank_id string"),
        "aml_amlgentex.bronze.customer_name_seed": spark.createDataFrame([("s00", 1, "Ada", "Q1", "2025-01-01", "typo"), ("s00", 2, "Bob", "", "", "")], SEED),
        "aml_amlgentex.bronze.alert_models": spark.createDataFrame(
            [("s00", 7, "fan_out", 1, True, "TRANSFER", 0), ("s00", 7, "fan_out", 2, False, "TRANSFER", 1)],
            "shard_id string, model_id long, type string, account_id long, is_main boolean, source_type string, phase long"),
        "aml_amlgentex.bronze.normal_models": spark.createDataFrame([("s00", 1, "single", 1, True)], "shard_id string, model_id long, type string, account_id long, is_main boolean"),
        "aml_amlgentex.bronze.tx_log": spark.createDataFrame([("s00", 1, 7, dt.date(2025, 1, 5)), ("s00", 1, 7, dt.date(2025, 1, 6))],
                                                             "shard_id string, is_sar int, pattern_id long, ingest_date date"),
        "aml_amlgentex.silver.account": silver_account(spark, silver_keys),
    }


def run_job(spark, source, tables):
    written, recorded = {}, []
    code = labels_job.run(spark, source, "2025-01-01", "run-1", read=tables.__getitem__, write=lambda df, table: written.__setitem__(table, df.collect()), record=recorded.append)
    return code, written, recorded


def test_amlgentex_fills_the_three_label_tables(spark):
    code, written, recorded = run_job(spark, "amlgentex", amlgentex_bronze(spark))
    assert code == 0
    assert sorted(written) == ["aml_labels.amlgentex.laundering_pattern", "aml_labels.amlgentex.normal_pattern", "aml_labels.amlgentex.screening_truth"]
    assert [r["account_key"] for r in written["aml_labels.amlgentex.screening_truth"]] == ["amlgentex|s00|bank_a|1"]
    assert len(written["aml_labels.amlgentex.laundering_pattern"]) == 2 and {r["source_system"] for r in written["aml_labels.amlgentex.normal_pattern"]} == {"AMLGENTEX"}
    assert len(recorded) == 3 and all(all(row[-2] is True for row in rows) for rows in recorded)


def test_a_label_of_an_account_that_silver_does_not_have_closes_the_gate(spark):
    code, written, recorded = run_job(spark, "amlgentex", amlgentex_bronze(spark, silver_keys=("amlgentex|s00|bank_a|1",)))  # account 2 is missing
    assert code == 1 and written == {}
    assert "account_keys_exist" in {row[3] for rows in recorded for row in rows if row[10] is False}


def test_a_case_without_a_labelled_transaction_closes_the_gate(spark):
    tables = amlgentex_bronze(spark)
    tables["aml_amlgentex.bronze.tx_log"] = tables["aml_amlgentex.bronze.tx_log"].where("1 = 0")
    code, written, _ = run_job(spark, "amlgentex", tables)
    assert code == 1 and written == {}  # first_date is required


def test_ibm_fills_screening_truth_and_laundering_pattern(spark):
    ts = dt.datetime(2022, 9, 1, 10, 0)
    tables = {
        "aml_ibm.bronze.accounts": spark.createDataFrame([("HI-Small", 10, "A", "E1"), ("HI-Small", 220, "B", "E2")], "variant string, bank_id long, account_number string, entity_id string"),
        "aml_ibm.bronze.entity_name_seed": spark.createDataFrame([("HI-Small", "E2", "Acme", "Q9", "2025-01-01", "typo")], "variant string, entity_id string, entity_name string, "
                                                                 "planted_entity_id string, planted_snapshot_date string, perturbation_type string"),
        "aml_ibm.bronze.patterns": spark.createDataFrame([("HI-Small", 1, "FAN-OUT", ts, "010", "A", "0220", "B")], "variant string, attempt_id int, pattern_type string, ts timestamp, "
                                                         "from_bank string, from_account_raw string, to_bank string, to_account_raw string"),
        "aml_ibm.silver.account": silver_account(spark, ["ibm|HI-Small|10|A", "ibm|HI-Small|220|B"]),
    }
    code, written, _ = run_job(spark, "ibm", tables)
    assert code == 0 and sorted(written) == ["aml_labels.ibm.laundering_pattern", "aml_labels.ibm.screening_truth"]
    assert [r["account_key"] for r in written["aml_labels.ibm.screening_truth"]] == ["ibm|HI-Small|220|B"]
    assert sorted(r["account_key"] for r in written["aml_labels.ibm.laundering_pattern"]) == ["ibm|HI-Small|10|A", "ibm|HI-Small|220|B"]
