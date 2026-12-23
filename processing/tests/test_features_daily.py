"""The daily features of phase A (doc 03 `features`) on a few transactions of one day: the IN/OUT pairs, the counterparty state, account_daily_agg."""
import datetime as dt
from decimal import Decimal

from aml_processing import features_daily as FD
from aml_processing.silver_daily import account_edge_daily

DAY = dt.date(2025, 1, 5)
TRANSACTION = ("txn_id string, business_date date, txn_ts timestamp, from_account_key string, to_account_key string, is_cross_bank boolean, "
               "amount_base decimal(18,4), payment_type string")
SEEN = "account_key string, cpty_account_key string, direction string, first_date date"
KEY = ("account_key", "cpty_account_key", "direction")


def ts(hour):
    return dt.datetime(2025, 1, 5, hour)


def transactions(spark):
    return spark.createDataFrame([
        ("t1", DAY, ts(9), "a", "b", False, Decimal("10"), "TRANSFER"),
        ("t2", DAY, ts(10), "a", "b", False, Decimal("5"), "CASH"),
        ("t3", DAY, ts(11), "b", "a", False, Decimal("1"), "TRANSFER"),
        ("t4", DAY, ts(12), "c", "c", False, Decimal("7"), "TRANSFER"),   # to itself: money in and out, no counterparty
        ("t5", DAY, ts(13), None, "a", True, Decimal("3"), "CASH"),       # from outside the system: money in, no counterparty
        ("t6", DAY, ts(14), "a", None, True, Decimal("2"), "TRANSFER"),   # to outside the system
    ], TRANSACTION)


def first_seen(spark):
    """a sent to b on 1 Jan; the partition of the day itself holds a pair from an earlier run of the day."""
    return spark.createDataFrame([("a", "b", "OUT", dt.date(2025, 1, 1)), ("b", "a", "IN", DAY)], SEEN)


def pairs(spark):
    return FD.directed_pairs(account_edge_daily(transactions(spark)))


def by_key(rows):
    return {tuple(r[k] for k in KEY): r for r in rows}


def test_each_edge_gives_an_out_row_and_an_in_row_and_a_transfer_to_itself_gives_none(spark):
    rows = by_key(pairs(spark).collect())
    assert set(rows) == {("a", "b", "OUT"), ("b", "a", "IN"), ("b", "a", "OUT"), ("a", "b", "IN")}
    assert (rows[("a", "b", "OUT")]["n_tx"], rows[("a", "b", "OUT")]["amt_base"]) == (2, Decimal("15"))
    assert (rows[("b", "a", "IN")]["n_tx"], rows[("b", "a", "IN")]["amt_base"]) == (2, Decimal("15"))  # the same money seen by b


def flagged(spark, seen=None):
    return FD.with_is_new(pairs(spark), FD.known_before(seen if seen is not None else first_seen(spark), DAY))


def test_a_pair_is_new_when_it_was_not_seen_before_the_day(spark):
    rows = by_key(flagged(spark).collect())
    assert {k: r["is_new"] for k, r in rows.items()} == {("a", "b", "OUT"): False, ("b", "a", "IN"): True, ("b", "a", "OUT"): True,
                                                       ("a", "b", "IN"): True}  # b<-a was only in the day's own partition


def test_the_day_partition_holds_only_the_pairs_first_seen_on_the_day(spark):
    rows = FD.new_pairs(flagged(spark), DAY).collect()
    assert sorted(tuple(r[k] for k in KEY) for r in rows) == [("a", "b", "IN"), ("b", "a", "IN"), ("b", "a", "OUT")]
    assert {r["first_date"] for r in rows} == {DAY}


def test_running_the_same_day_again_gives_the_same_partition_and_the_same_features(spark):
    once = FD.new_pairs(flagged(spark), DAY).collect()
    seen_after = spark.createDataFrame([("a", "b", "OUT", dt.date(2025, 1, 1))] + [tuple(r) for r in once], SEEN)  # the day's partition replaced
    twice = FD.new_pairs(flagged(spark, seen_after), DAY).collect()
    assert sorted(map(tuple, twice)) == sorted(map(tuple, once))
    first = {r["account_key"]: tuple(r) for r in FD.account_daily_agg(transactions(spark), flagged(spark)).collect()}
    again = {r["account_key"]: tuple(r) for r in FD.account_daily_agg(transactions(spark), flagged(spark, seen_after)).collect()}
    assert again == first


def test_a_pair_seen_on_a_later_day_does_not_hide_a_new_pair(spark):
    later = spark.createDataFrame([("b", "a", "OUT", dt.date(2025, 1, 9))], SEEN)  # only after the day: still new on the day
    assert by_key(flagged(spark, later).collect())[("b", "a", "OUT")]["is_new"] is True


def test_the_daily_totals_count_every_transaction_and_the_counterparties_only_other_accounts(spark):
    agg = {r["account_key"]: r for r in FD.account_daily_agg(transactions(spark), flagged(spark)).collect()}
    assert set(agg) == {"a", "b", "c"}
    a = agg["a"]
    assert (a["n_in"], a["amt_in"], a["n_out"], a["amt_out"]) == (2, Decimal("4"), 3, Decimal("17"))  # t3, t5 in; t1, t2, t6 out
    assert (a["n_cash_in"], a["amt_cash_in"], a["n_cash_out"], a["amt_cash_out"]) == (1, Decimal("3"), 1, Decimal("5"))
    assert (a["n_cross_bank_in"], a["n_cross_bank_out"]) == (1, 1)
    assert (a["n_cpty_in"], a["n_cpty_out"], a["n_new_cpty_in"], a["n_new_cpty_out"]) == (1, 1, 1, 0)  # b; a->b was known
    b = agg["b"]
    assert (b["n_in"], b["amt_in"], b["n_out"], b["amt_out"], b["n_new_cpty_in"], b["n_new_cpty_out"]) == (2, Decimal("15"), 1, Decimal("1"), 1, 1)
    c = agg["c"]
    assert (c["n_in"], c["amt_in"], c["n_out"], c["amt_out"]) == (1, Decimal("7"), 1, Decimal("7"))
    assert (c["n_cpty_in"], c["n_cpty_out"], c["n_new_cpty_in"], c["n_new_cpty_out"]) == (0, 0, 0, 0)
    assert all(r["business_date"] == DAY for r in agg.values())
