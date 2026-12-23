"""The daily features of phase A (doc 03 `features`) on a few transactions of one day: the IN/OUT pairs, the counterparty state, account_daily_agg."""
import datetime as dt
from decimal import Decimal

from aml_processing import features_daily as FD
from aml_processing.silver_daily import account_edge_daily

DAY = dt.date(2025, 1, 5)
TRANSACTION = ("txn_id string, business_date date, txn_ts timestamp, from_account_key string, to_account_key string, is_cross_bank boolean, "
               "amount_base decimal(18,4), payment_type string")
STATE = "account_key string, cpty_account_key string, direction string, first_date date, last_date date, n_tx_total int, amt_total decimal(18,4)"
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


def known_state(spark):
    """a sent to b on earlier days; nobody else is known."""
    return spark.createDataFrame([("a", "b", "OUT", dt.date(2025, 1, 1), dt.date(2025, 1, 4), 3, Decimal("30"))], STATE)


def pairs(spark):
    return FD.directed_pairs(account_edge_daily(transactions(spark)))


def by_key(rows):
    return {tuple(r[k] for k in KEY): r for r in rows}


def test_each_edge_gives_an_out_row_and_an_in_row_and_a_transfer_to_itself_gives_none(spark):
    rows = by_key(pairs(spark).collect())
    assert set(rows) == {("a", "b", "OUT"), ("b", "a", "IN"), ("b", "a", "OUT"), ("a", "b", "IN")}
    assert (rows[("a", "b", "OUT")]["n_tx"], rows[("a", "b", "OUT")]["amt_base"]) == (2, Decimal("15"))
    assert (rows[("b", "a", "IN")]["n_tx"], rows[("b", "a", "IN")]["amt_base"]) == (2, Decimal("15"))  # the same money seen by b


def test_a_pair_is_new_when_the_state_does_not_know_it(spark):
    flagged = by_key(FD.with_is_new(pairs(spark), known_state(spark), DAY).collect())
    assert {k: r["is_new"] for k, r in flagged.items()} == {("a", "b", "OUT"): False, ("b", "a", "IN"): True, ("b", "a", "OUT"): True,
                                                          ("a", "b", "IN"): True}


def test_the_state_adds_the_day_to_a_known_pair_and_starts_a_new_one(spark):
    state = by_key(FD.counterparty_state(known_state(spark), pairs(spark), DAY).collect())
    known = state[("a", "b", "OUT")]
    assert (known["first_date"], known["last_date"], known["n_tx_total"], known["amt_total"]) == (dt.date(2025, 1, 1), DAY, 5, Decimal("45"))
    new = state[("b", "a", "OUT")]
    assert (new["first_date"], new["last_date"], new["n_tx_total"], new["amt_total"]) == (DAY, DAY, 1, Decimal("1"))
    assert len(state) == 4  # only the pairs of the day


def test_running_the_same_day_again_changes_neither_the_state_nor_the_features(spark):
    once = FD.counterparty_state(known_state(spark), pairs(spark), DAY)
    after = spark.createDataFrame(once.collect(), STATE)
    twice = by_key(FD.counterparty_state(after, pairs(spark), DAY).collect())
    assert {k: tuple(r) for k, r in twice.items()} == {k: tuple(r) for k, r in by_key(once.collect()).items()}
    first = {r["account_key"]: tuple(r) for r in FD.account_daily_agg(transactions(spark), FD.with_is_new(pairs(spark), known_state(spark), DAY)).collect()}
    again = {r["account_key"]: tuple(r) for r in FD.account_daily_agg(transactions(spark), FD.with_is_new(pairs(spark), after, DAY)).collect()}
    assert again == first  # a pair first seen on the day stays new on that day


def test_an_older_day_run_again_keeps_the_totals(spark):
    later = spark.createDataFrame([("a", "b", "OUT", dt.date(2025, 1, 1), dt.date(2025, 1, 9), 9, Decimal("90"))], STATE)
    row = by_key(FD.counterparty_state(later, pairs(spark), DAY).collect())[("a", "b", "OUT")]
    assert (row["first_date"], row["last_date"], row["n_tx_total"], row["amt_total"]) == (dt.date(2025, 1, 1), dt.date(2025, 1, 9), 9, Decimal("90"))


def test_the_daily_totals_count_every_transaction_and_the_counterparties_only_other_accounts(spark):
    agg = {r["account_key"]: r for r in FD.account_daily_agg(transactions(spark), FD.with_is_new(pairs(spark), known_state(spark), DAY)).collect()}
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
