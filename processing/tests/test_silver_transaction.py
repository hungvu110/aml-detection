import datetime as dt

from aml_processing import silver_transaction as T
from frames import D, PATTERNS, TRANS, TX, as_ts, ibm_pattern, ibm_row, tx

def agx(spark, rows):
    return spark.createDataFrame(rows, TX)




def rates(spark):
    return T.load_rates(spark)


def test_the_id_of_a_transaction_is_the_same_every_time_and_identical_lines_get_different_ids(spark):
    frame = agx(spark, [tx(), tx(), tx(amount=11.0)])
    first = sorted(r["txn_id"] for r in T.amlgentex_base(frame).collect())
    again = sorted(r["txn_id"] for r in T.amlgentex_base(agx(spark, [tx(amount=11.0), tx(), tx()])).collect())
    assert first == again and len(set(first)) == 3 and all(len(i) == 32 for i in first)


def test_a_party_outside_the_system_has_no_account_key_and_the_flow_is_named(spark):
    frame = agx(spark, [tx(), tx(orig=-2, bank_o="source"), tx(dest=-1, bank_d="sink"), tx(type="INITALBALANCE", orig=-2, bank_o="source"), tx(type="CASH", dest=-1)])
    base = T.amlgentex_base(frame)
    rows = T.amlgentex_transaction(base, rates(spark)).collect()
    by = {(r["from_account_key"], r["to_account_key"], r["payment_type_raw"]): r for r in rows}
    inside = by[("amlgentex|s00|bank_a|1", "amlgentex|s00|bank_a|2", "TRANSFER")]
    assert (inside["is_external"], inside["is_cross_bank"], inside["is_self_transfer"], inside["ts_granularity"], inside["shard_id"]) == (False, False, False, "DAY", "s00")
    income = by[(None, "amlgentex|s00|bank_a|2", "TRANSFER")]
    assert income["is_external"] is True and income["from_bank"] is None and income["to_bank"] == "bank_a"
    assert by[("amlgentex|s00|bank_a|1", None, "TRANSFER")]["is_external"] is True
    assert by[(None, "amlgentex|s00|bank_a|2", "INITALBALANCE")]["payment_type"] == "OPENING_BALANCE"
    assert by[("amlgentex|s00|bank_a|1", None, "CASH")]["payment_type"] == "CASH"
    kinds = sorted(r["flow_kind"] for r in T.amlgentex_transaction_ext(base).collect())
    assert kinds == ["CASH", "INCOME", "OPENING_BALANCE", "SPENDING", "TRANSFER"]


def test_the_day_is_the_ingest_date_and_the_time_is_midnight(spark):
    row = T.amlgentex_transaction(T.amlgentex_base(agx(spark, [tx()])), rates(spark)).selectExpr("business_date", "cast(txn_ts as string) as txn_ts").first()
    assert row["business_date"] == D and row["txn_ts"] == "2025-01-05 00:00:00"  # as text: the time zone of the test machine must not matter


def test_the_amount_is_converted_with_the_rate_of_its_month(spark, tmp_path):
    rate = spark.createDataFrame([("Euro", "2022-08-01", "1.0"), ("Euro", "2022-09-01", "2.0"), ("Euro", "2022-10-01", "4.0")], "currency string, valid_from string, usd_per_unit string")
    path = str(tmp_path / "fx")
    rate.coalesce(1).write.option("header", True).csv(path)
    loaded = T.load_rates(spark, path)
    base = spark.createDataFrame([("a", dt.date(2022, 8, 31), "Euro", 10.0), ("b", dt.date(2022, 9, 1), "Euro", 10.0), ("c", dt.date(2022, 12, 1), "Euro", 10.0),
                                  ("d", dt.date(2022, 9, 1), "Bitcoin", 10.0)], "id string, business_date date, currency string, amount_raw double")
    priced = {r["id"]: r["usd_per_unit"] for r in T.with_amount_base(base, loaded).collect()}
    assert priced == {"a": 1.0, "b": 2.0, "c": 4.0, "d": None}  # the last rate has no end; a currency without a rate has none


def test_the_rates_file_of_the_repository_has_all_fifteen_currencies_for_the_whole_period(spark):
    rows = T.load_rates(spark).collect()
    assert len({r["currency"] for r in rows}) == 15
    assert {r["valid_from"] for r in rows} == {dt.date(2022, 8, 1), dt.date(2022, 9, 1), dt.date(2022, 10, 1), dt.date(2022, 11, 1), dt.date(2022, 12, 1), dt.date(2023, 1, 1)}
    assert all(r["usd_per_unit"] > 0 for r in rows)


NORMAL_MODELS = "shard_id string, model_id bigint"


def test_the_label_of_an_amlgentex_line_goes_to_the_label_table_only(spark):
    base = T.amlgentex_base(agx(spark, [tx(sar=1, pattern=12, model=4), tx(sar=0, pattern=77, model=12), tx()]))
    models = spark.createDataFrame([("s00", 7, "fan_in", 1, True), ("s00", 7, "fan_in", 2, False)], "shard_id string, model_id bigint, type string, account_id bigint, is_main boolean")
    normal = spark.createDataFrame([("s00", i) for i in range(1, 6)], NORMAL_MODELS)  # five normal models: the case with model id 7 is pattern 12
    labels = {r["is_sar"]: r for r in T.amlgentex_txn_label(base, models, normal).collect()}
    assert (labels[True]["typology"], labels[True]["pattern_id"], labels[True]["label_semantics"]) == ("fan_in", "s00|7", "IN_PATTERN")
    assert all(r["typology"] is None and r["pattern_id"] is None for r in T.amlgentex_txn_label(base, models, normal).where("not is_sar").collect())
    assert not {"is_sar", "pattern_id", "typology"} & set(T.amlgentex_transaction(base, rates(spark)).columns)


def test_a_sar_line_without_a_laundering_model_has_the_typology_unknown(spark):
    base = T.amlgentex_base(agx(spark, [tx(sar=1, pattern=999, model=4)]))
    models = spark.createDataFrame([], "shard_id string, model_id bigint, type string")
    normal = spark.createDataFrame([("s00", 1)], NORMAL_MODELS)
    assert T.amlgentex_txn_label(base, models, normal).first()["typology"] == "UNKNOWN"


# --- IBM ----------------------------------------------------------------------------------------------------------------------------------

def test_an_ibm_line_has_its_banks_without_leading_zeros_and_the_variant_in_its_keys(spark):
    base = T.ibm_base(as_ts(as_ts(spark.createDataFrame([ibm_row()], TRANS))), as_ts(spark.createDataFrame([], PATTERNS)))
    row = T.ibm_transaction(base, rates(spark)).first()
    assert (row["from_account_key"], row["to_account_key"], row["from_bank"], row["to_bank"]) == ("ibm|HI-Small|10|A", "ibm|HI-Small|220|B", "10", "220")
    assert (row["shard_id"], row["source_partition"], row["ts_granularity"], row["business_date"], row["is_cross_bank"], row["is_external"]) == ("0", "HI-Small", "MINUTE", dt.date(2022, 9, 1), True, False)
    assert (row["payment_type"], row["payment_type_raw"], row["currency"], str(row["amount"])) == ("CREDIT_CARD", "Credit Card", "Euro", "5.0000")
    assert str(row["amount_base"]) == "4.9519"  # 5 euro at 0.99038 dollar


def test_a_line_that_pays_in_one_currency_and_is_received_in_another_is_a_foreign_exchange(spark):
    base = T.ibm_base(as_ts(spark.createDataFrame([ibm_row(rc="Yen", received=700.0, pc="Euro", paid=5.0), ibm_row(account="C")], TRANS)), as_ts(spark.createDataFrame([], PATTERNS)))
    rows = {r["txn_id"]: r for r in T.ibm_transaction_ext(base).collect()}
    assert sorted((r["is_fx"], r["receiving_currency"]) for r in rows.values()) == [(False, "Euro"), (True, "Yen")]


def test_a_laundering_line_of_the_patterns_file_has_its_case_and_the_others_are_unknown_or_clean(spark):
    listed = ibm_row(label=1, account="L")
    transitive = ibm_row(label=1, account="T")
    clean = ibm_row(label=0, account="C")
    patterns = as_ts(spark.createDataFrame([ibm_pattern(listed, attempt=7, kind="SCATTER-GATHER")], PATTERNS))
    base = T.ibm_base(as_ts(spark.createDataFrame([listed, transitive, clean], TRANS)), patterns)
    labels = {r["is_sar"]: r for r in T.ibm_txn_label(base).collect() if r["typology"] != "UNKNOWN" or r["is_sar"]}
    rows = T.ibm_txn_label(base).collect()
    assert sorted((r["is_sar"], r["typology"], r["pattern_id"]) for r in rows if r["is_sar"]) == [(True, "UNKNOWN", None), (True, "scatter_gather", "HI-Small|7")]
    assert [(r["typology"], r["pattern_id"]) for r in rows if not r["is_sar"]] == [(None, None)]
    assert {r["label_semantics"] for r in rows} == {"TRANSITIVE"}


def test_a_pattern_line_does_not_double_a_transaction(spark):
    row = ibm_row(label=1)
    patterns = as_ts(spark.createDataFrame([ibm_pattern(row, attempt=1), ibm_pattern(row, attempt=2)], PATTERNS))  # the same line in two cases
    assert T.ibm_base(as_ts(spark.createDataFrame([row], TRANS)), patterns).count() == 1


def test_helper_frames_read_their_text_time_as_utc(spark):
    # the frames of these tests hold the time as text, so that it becomes a timestamp inside Spark (session time zone UTC), as in bronze
    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
