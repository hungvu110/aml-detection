"""`account_edge_daily` and `account_label_daily` on a few transactions of one day."""
import datetime as dt
from decimal import Decimal

from aml_processing import silver_daily as D

DAY = dt.date(2025, 1, 5)
TRANSACTION = ("txn_id string, business_date date, txn_ts timestamp, from_account_key string, to_account_key string, is_cross_bank boolean, "
               "amount_base decimal(18,4)")
LABEL = "txn_id string, is_sar boolean, typology string"


def ts(hour):
    return dt.datetime(2025, 1, 5, hour, 0, 0)


def transactions(spark):
    return spark.createDataFrame([
        ("t1", DAY, ts(9), "a", "b", False, Decimal("10.5")),
        ("t2", DAY, ts(11), "a", "b", False, Decimal("4.5")),
        ("t3", DAY, ts(10), "b", "a", False, Decimal("1")),        # the other direction is another edge
        ("t4", DAY, ts(12), "c", "c", False, Decimal("7")),        # a transfer to itself keeps its edge
        ("t5", DAY, ts(13), None, "a", True, Decimal("3")),        # one end outside the system: no edge
        ("t6", DAY, ts(14), "a", None, True, Decimal("2")),
    ], TRANSACTION)


def test_the_edges_total_the_transfers_of_each_pair_of_accounts(spark):
    edges = {(r["src_account_key"], r["dst_account_key"]): r for r in D.account_edge_daily(transactions(spark)).collect()}
    assert set(edges) == {("a", "b"), ("b", "a"), ("c", "c")}
    ab = edges[("a", "b")]
    assert (ab["n_tx"], ab["amount_base_sum"], ab["first_ts"], ab["last_ts"], ab["is_cross_bank"]) == (2, Decimal("15.0000"), ts(9), ts(11), False)
    assert edges[("c", "c")]["n_tx"] == 1


def test_the_transactions_of_the_edges_are_the_ones_with_both_ends_inside(spark):
    edges = D.account_edge_daily(transactions(spark))
    assert edges.agg({"n_tx": "sum"}).first()[0] == 4  # t1 to t4: t5 and t6 have an end outside


def test_an_account_has_a_label_row_for_each_day_it_took_part_in_a_labelled_transaction(spark):
    labels = spark.createDataFrame([("t1", True, "fan_in"), ("t2", True, "cycle"), ("t3", False, None), ("t4", True, "fan_in"), ("t5", True, "UNKNOWN"), ("t6", False, None)], LABEL)
    rows = {r["account_key"]: r for r in D.account_label_daily(transactions(spark), labels).collect()}
    assert set(rows) == {"a", "b", "c"}
    assert (rows["a"]["n_sar_tx"], rows["a"]["typologies"], rows["a"]["is_sar_day"]) == (3, ["UNKNOWN", "cycle", "fan_in"], True)  # as sender of t1, t2 and receiver of t5
    assert (rows["b"]["n_sar_tx"], rows["b"]["typologies"]) == (2, ["cycle", "fan_in"])
    assert (rows["c"]["n_sar_tx"], rows["c"]["typologies"]) == (1, ["fan_in"])  # a transfer to itself counts once


def test_a_day_without_a_labelled_transaction_has_no_label_row(spark):
    labels = spark.createDataFrame([("t1", False, None)], LABEL)
    assert D.account_label_daily(transactions(spark), labels).count() == 0
