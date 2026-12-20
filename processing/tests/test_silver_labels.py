import datetime as dt

from aml_processing import silver_labels as L

DAY = dt.date(2025, 1, 1)
ACCOUNTS = "shard_id string, account_id long, bank_id string"
SEED = ("shard_id string, account_id long, customer_name string, planted_entity_id string, planted_snapshot_date string, perturbation_type string")


def agx_accounts(spark):
    return spark.createDataFrame([("s00", 1, "bank_a"), ("s00", 2, "bank_b"), ("s01", 1, "bank_c")], ACCOUNTS)


def test_only_the_accounts_with_a_planted_name_are_in_the_amlgentex_answer_key(spark):
    names = spark.createDataFrame([("s00", 1, "Ada", "Q1", "2025-01-01", "typo"), ("s00", 2, "Bob", "", "", ""), ("s01", 1, "Cy", None, None, None)], SEED)
    rows = L.amlgentex_screening_truth(agx_accounts(spark), names).collect()
    assert [(r["account_key"], r["planted_entity_id"], r["planted_snapshot_date"], r["perturbation_type"]) for r in rows] == [
        ("amlgentex|s00|bank_a|1", "Q1", dt.date(2025, 1, 1), "typo")]


def test_a_planted_name_of_an_account_that_is_not_in_the_file_has_no_key(spark):
    names = spark.createDataFrame([("s09", 7, "Dee", "Q2", "2025-01-01", "swap")], SEED)
    assert L.amlgentex_screening_truth(agx_accounts(spark), names).collect()[0]["account_key"] is None  # the gate blocks a NULL key


def test_every_account_of_a_planted_ibm_entity_is_in_the_answer_key(spark):
    accounts = spark.createDataFrame(
        [("HI-Small", 10, "A", "E1"), ("HI-Small", 10, "B", "E1"), ("HI-Small", 11, "C", "E2"), ("HI-Large", 10, "A", "E1")],
        "variant string, bank_id long, account_number string, entity_id string")
    seed = spark.createDataFrame([("HI-Small", "E1", "Acme", "Q9", "2025-01-01", "typo")], "variant string, entity_id string, entity_name string, "
                                 "planted_entity_id string, planted_snapshot_date string, perturbation_type string")
    rows = L.ibm_screening_truth(accounts, seed).collect()
    assert sorted(r["account_key"] for r in rows) == ["ibm|HI-Small|10|A", "ibm|HI-Small|10|B"]  # the same entity in another variant is another entity
    assert {(r["planted_entity_id"], r["perturbation_type"]) for r in rows} == {("Q9", "typo")}


def test_a_normal_pattern_names_its_shard_and_its_accounts_keep_the_bank(spark):
    models = spark.createDataFrame([("s00", 1, "single", 1, True), ("s00", 1, "single", 2, False), ("s01", 1, "fan_out", 1, True)],
                                   "shard_id string, model_id long, type string, account_id long, is_main boolean")
    rows = {(r["pattern_id"], r["account_key"]): r for r in L.amlgentex_normal_pattern(models, agx_accounts(spark)).collect()}
    assert set(rows) == {("s00|1", "amlgentex|s00|bank_a|1"), ("s00|1", "amlgentex|s00|bank_b|2"), ("s01|1", "amlgentex|s01|bank_c|1")}
    assert rows[("s00|1", "amlgentex|s00|bank_a|1")]["is_main"] is True and rows[("s01|1", "amlgentex|s01|bank_c|1")]["pattern_type"] == "fan_out"


def test_an_amlgentex_case_has_the_days_of_its_labelled_transactions(spark):
    alerts = spark.createDataFrame([("s00", 7, "scatter_gather", 1, True, "TRANSFER", 2), ("s00", 7, "scatter_gather", 2, False, "TRANSFER", 1),
                                    ("s00", 8, "cycle", 1, True, "TRANSFER", 0)],
                                   "shard_id string, model_id long, type string, account_id long, is_main boolean, source_type string, phase long")
    normal = spark.createDataFrame([("s00", i) for i in range(1, 11)], "shard_id string, model_id long")  # ten normal models: the cases follow them
    tx_log = spark.createDataFrame([("s00", 1, 17, dt.date(2025, 1, 5)), ("s00", 1, 17, dt.date(2025, 1, 9)), ("s00", 0, 18, dt.date(2025, 1, 3)),
                                    ("s00", 1, None, dt.date(2025, 1, 4))], "shard_id string, is_sar int, pattern_id long, ingest_date date")
    rows = {(r["pattern_id"], r["account_key"]): r for r in L.amlgentex_laundering_pattern(alerts, agx_accounts(spark), tx_log, normal).collect()}
    first = rows[("s00|7", "amlgentex|s00|bank_a|1")]
    assert (first["pattern_type"], first["is_main"], first["phase"], first["first_date"], first["last_date"]) == ("scatter_gather", True, 2, dt.date(2025, 1, 5), dt.date(2025, 1, 9))
    assert rows[("s00|7", "amlgentex|s00|bank_b|2")]["first_date"] == dt.date(2025, 1, 5)
    assert rows[("s00|8", "amlgentex|s00|bank_a|1")]["first_date"] is None  # a case with no labelled transaction has no day: the gate blocks it


PATTERNS = ("variant string, attempt_id int, pattern_type string, ts timestamp, from_bank string, from_account_raw string, to_bank string, to_account_raw string")


def test_an_ibm_case_has_both_ends_of_every_line_and_the_days_of_its_lines(spark):
    ts = lambda d: dt.datetime.fromisoformat(d)  # noqa: E731
    patterns = spark.createDataFrame([
        ("HI-Small", 1, "FAN-OUT", ts("2022-09-01 10:00:00"), "010", "A", "0220", "B"),
        ("HI-Small", 1, "FAN-OUT", ts("2022-09-03 11:00:00"), "010", "A", "0221", "C"),
        ("HI-Small", 2, "SCATTER-GATHER", ts("2022-09-02 00:00:00"), "0220", "B", "010", "A")], PATTERNS)
    rows = {(r["pattern_id"], r["account_key"]): r for r in L.ibm_laundering_pattern(patterns).collect()}
    assert {k for k in rows if k[0] == "HI-Small|1"} == {("HI-Small|1", "ibm|HI-Small|10|A"), ("HI-Small|1", "ibm|HI-Small|220|B"), ("HI-Small|1", "ibm|HI-Small|221|C")}
    one = rows[("HI-Small|1", "ibm|HI-Small|220|B")]
    assert (one["pattern_type"], one["first_date"], one["last_date"], one["is_main"], one["phase"]) == ("fan_out", dt.date(2022, 9, 1), dt.date(2022, 9, 3), None, None)
    assert rows[("HI-Small|2", "ibm|HI-Small|10|A")]["pattern_type"] == "scatter_gather"  # the same account is in two cases
