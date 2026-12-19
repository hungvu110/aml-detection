import datetime as dt

from aml_processing import silver_static as S

DAY = dt.date(2025, 1, 1)
CONTROL = dict(source="ibm", run_id="r1", loaded_at=dt.datetime(2026, 1, 1), schema_version="1.0.0")


def ibm_accounts(spark, rows):
    return spark.createDataFrame(rows, "variant string, bank_name string, bank_id long, account_number string, entity_id string, entity_name string, ingest_date date")


def amlgentex_accounts(spark, rows):
    return spark.createDataFrame(rows, "shard_id string, account_id long, customer_id string, init_balance double, salary double, age long, city string, "
                                       "is_sar boolean, bank_id string, ingest_date date")


def test_the_key_of_an_amlgentex_account_carries_the_shard(spark):
    accounts = amlgentex_accounts(spark, [("s00", 4521, "C_1", 10.0, 2.5, 33, "city_1", False, "bank_b", DAY), ("s01", 4521, "C_9", 1.0, 1.0, 40, "city_2", True, "bank_b", DAY)])
    rows = {r["shard_id"]: r for r in S.amlgentex_account(accounts).collect()}
    assert rows["s00"]["account_key"] == "amlgentex|s00|bank_b|4521" and rows["s01"]["account_key"] == "amlgentex|s01|bank_b|4521"
    assert (rows["s00"]["source_partition"], rows["s00"]["bank"], rows["s00"]["account_id_raw"], rows["s00"]["customer_key"]) == ("s00", "bank_b", "4521", "C_1")
    assert rows["s00"]["first_seen_date"] == DAY == rows["s00"]["last_seen_date"]


def test_the_label_of_an_amlgentex_account_does_not_reach_silver(spark):
    accounts = amlgentex_accounts(spark, [("s00", 1, "C_1", 10.0, 2.5, 33, "city_1", True, "bank_a", DAY)])
    assert "is_sar" not in S.amlgentex_account(accounts).columns + S.amlgentex_account_ext(accounts, spark.createDataFrame([], "shard_id string, account_id long, customer_name string")).columns


def test_the_kyc_columns_and_the_name_of_an_amlgentex_account(spark):
    accounts = amlgentex_accounts(spark, [("s00", 1, "C_1", 10.5, 2.5, 33, "city_1", False, "bank_a", DAY), ("s00", 2, "C_2", 1.0, 1.0, 40, "city_2", False, "bank_a", DAY)])
    names = spark.createDataFrame([("s00", 1, "Ada Lovelace", "Q1", "2025-01-01", "swap")], "shard_id string, account_id long, customer_name string, "
                                  "planted_entity_id string, planted_snapshot_date string, perturbation_type string")
    rows = {r["account_key"]: r for r in S.amlgentex_account_ext(accounts, names).collect()}
    assert rows["amlgentex|s00|bank_a|1"]["customer_name"] == "Ada Lovelace" and rows["amlgentex|s00|bank_a|1"]["age"] == 33
    assert rows["amlgentex|s00|bank_a|2"]["customer_name"] is None  # the account stays even if its name is missing
    assert str(rows["amlgentex|s00|bank_a|1"]["salary"]) == "2.5000"


def test_the_key_of_an_ibm_account_carries_the_variant_and_the_bank_without_leading_zeros(spark):
    accounts = ibm_accounts(spark, [("HI-Small", "China Bank #1", 10, "8000EBD30", "E1", "Corporation #1", DAY), ("HI-Large", "China Bank #1", 10, "8000EBD30", "E9", "Partnership #2", DAY)])
    rows = {r["source_partition"]: r for r in S.ibm_account(accounts).collect()}
    assert rows["HI-Small"]["account_key"] == "ibm|HI-Small|10|8000EBD30" and rows["HI-Large"]["account_key"] == "ibm|HI-Large|10|8000EBD30"
    assert (rows["HI-Small"]["shard_id"], rows["HI-Small"]["bank"], rows["HI-Small"]["customer_key"]) == ("0", "10", "E1")


def test_a_planted_name_replaces_the_entity_name_but_the_type_is_read_from_the_original(spark):
    accounts = ibm_accounts(spark, [("HI-Small", "China Bank #1", 10, "A", "E1", "Sole Proprietorship #5", DAY), ("HI-Small", "China Bank #1", 10, "B", "E2", "Individual #7", DAY)])
    planted = spark.createDataFrame([("HI-Small", "E1", "Acme Trading Ltd", "Q9", "2025-01-01", "typo")], "variant string, entity_id string, entity_name string, "
                                    "planted_entity_id string, planted_snapshot_date string, perturbation_type string")
    rows = {r["account_key"]: r for r in S.ibm_account_ext(accounts, planted).collect()}
    assert (rows["ibm|HI-Small|10|A"]["entity_name"], rows["ibm|HI-Small|10|A"]["entity_type"]) == ("Acme Trading Ltd", "SOLE_PROPRIETORSHIP")
    assert (rows["ibm|HI-Small|10|B"]["entity_name"], rows["ibm|HI-Small|10|B"]["entity_type"]) == ("Individual #7", "INDIVIDUAL")


def test_an_entity_name_of_an_unknown_form_has_no_type(spark):
    accounts = ibm_accounts(spark, [("HI-Small", "China Bank #1", 10, "A", "E1", "Mystery", DAY)])
    planted = spark.createDataFrame([], "variant string, entity_id string, entity_name string")
    assert S.ibm_account_ext(accounts, planted).first()["entity_type"] is None


def test_a_bank_is_read_from_its_name(spark):
    accounts = ibm_accounts(spark, [
        ("HI-Small", "China Bank #561", 1, "A", "E1", "Corporation #1", DAY), ("HI-Small", "China Bank #561", 1, "B", "E2", "Corporation #2", DAY),
        ("HI-Small", "Savings Bank of Seattle", 2, "C", "E3", "Corporation #3", DAY), ("HI-Small", "Crytpo Bank #228", 3, "D", "E4", "Corporation #4", DAY),
        ("HI-Large", "Odd Name #1", 4, "E", "E5", "Corporation #5", DAY)])
    banks = {(r["variant"], r["bank_id"]): r for r in S.ibm_bank(accounts).collect()}
    assert len(banks) == 4  # two accounts of one bank are one bank
    assert [banks[("HI-Small", "1")][c] for c in ("bank_country", "bank_country_source", "bank_category")] == ["China", "EXPLICIT", "BANK"]
    assert [banks[("HI-Small", "2")][c] for c in ("bank_country", "bank_country_source", "bank_category")] == ["US", "INFERRED_US", "BANK"]
    assert [banks[("HI-Small", "3")][c] for c in ("bank_country", "bank_country_source", "bank_category")] == [None, "NONE", "CRYPTO_EXCHANGE"]
    assert banks[("HI-Large", "4")]["bank_country_source"] == "NONE"


def test_the_control_columns_are_added(spark):
    df = S.with_control(spark.createDataFrame([("x",)], "a string"), **CONTROL)
    row = df.first()
    assert df.columns == ["a", "source_system", "run_id", "loaded_at", "schema_version"]
    assert (row["source_system"], row["run_id"], row["schema_version"]) == ("IBM", "r1", "1.0.0")
