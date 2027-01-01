"""The features of the ACH transfers, small enough to count by hand, and the job end to end."""
import datetime as dt
from decimal import Decimal

import pytest

from aml_processing import transfer_features as TF, transfer_features_job as J

TRANSACTION = ("txn_id string, business_date date, txn_ts timestamp, source_partition string, from_account_key string, to_account_key string, is_cross_bank boolean, "
               "amount_base decimal(18,4), payment_type string")
SEEN = "account_key string, cpty_account_key string, direction string, first_date date"
AUG, SEP = dt.date(2022, 8, 1), dt.date(2022, 9, 1)


def d(n):
    """Day n of September; 0 is 31 August."""
    return SEP + dt.timedelta(days=n - 1)


# id: (day, hour, from, to, amount, payment type)
MOVES = {
    "start": (-27, 9, "x", "a", 5, "ACH"),                  # 4 August: 28 days before 1 September
    "old": (-26, 9, "x", "a", 50, "ACH"), "edge": (-25, 9, "x", "a", 40, "ACH"),      # 5 and 6 August: 29 and 28 days before 3 September
    "b1": (-10, 9, "x", "a", 100, "ACH"), "b2": (1, 9, "y", "a", 300, "ACH"), "b3": (1, 10, "y", "a", 20, "ACH"),
    "t1": (3, 8, "a", "m", 400, "ACH"), "t2": (3, 20, "a", "n", 60, "ACH"), "t3": (3, 21, "z", "a", 7, "ACH"),
    "cheque": (3, 9, "a", "m", 9999, "CHEQUE"), "self": (3, 9, "a", "a", 5, "ACH"), "later": (4, 9, "a", "m", 5000, "ACH"),
}


def key(a):
    return f"ibm|HI-Large|1|{a}"


def frames(spark, moves=MOVES):
    tx = [(i, d(n), dt.datetime.combine(d(n), dt.time(h)), "HI-Large", key(a), key(b), a == "z", Decimal(amount), kind) for i, (n, h, a, b, amount, kind) in moves.items()]
    met = {}
    for n, _, a, b, *_ in moves.values():
        for own, other, way in ((a, b, "OUT"), (b, a, "IN")):
            if own != other:
                met[key(own), key(other), way] = min(n, met.get((key(own), key(other), way), 99))
    met[key("n"), key("a"), "OUT"] = met[key("a"), key("n"), "IN"] = -20          # `n` once paid `a` by cash
    return spark.createDataFrame(tx, TRANSACTION), spark.createDataFrame([(*k, d(n)) for k, n in met.items()], SEEN)


@pytest.fixture(scope="module")
def found(spark):
    return {r["txn_id"]: r for r in TF.ach_transfer_daily(*frames(spark), SEP, d(30)).collect()}


def side(row, prefix):
    return {name.removeprefix(prefix): row[name] for name in TF.side_columns() if name.startswith(prefix)}


def test_each_ach_transfer_of_the_days_has_one_row(found):
    assert set(found) == {"b2", "b3", "t1", "t2", "t3", "later"}                  # no cheque, nothing to oneself, nothing of August
    t1 = found["t1"]
    assert (t1["variant"], t1["amount"], t1["hour_of_day"], t1["day_of_week"], t1["is_cross_bank"]) == ("HI-Large", 400.0, 8, 7, False) and found["t3"]["is_cross_bank"] is True


def test_the_sender_has_the_day_and_the_28_days_before_it(found):
    t1 = found["t1"]
    assert side(t1, "sender_out_") == {"n_today": 2, "amt_today": 460.0, "cpty_today": 2, "n_before": 0, "amt_before": 0.0, "cpty_before": 0, "max_before": 0.0, "days_before": 0}
    # `old` is 29 days before 3 September, so it is out, and `edge` is in; the 7 that came in the evening are of the day
    assert side(t1, "sender_in_") == {"n_today": 1, "amt_today": 7.0, "cpty_today": 1, "n_before": 4, "amt_before": 460.0, "cpty_before": 3, "max_before": 300.0, "days_before": 3}


def test_the_receiver_has_its_own(found):
    assert side(found["t1"], "receiver_in_") == {"n_today": 1, "amt_today": 400.0, "cpty_today": 1, "n_before": 0, "amt_before": 0.0, "cpty_before": 0, "max_before": 0.0, "days_before": 0}
    assert side(found["t3"], "receiver_in_")["amt_before"] == 460.0 and side(found["t3"], "receiver_out_")["n_today"] == 2


def test_nothing_of_a_later_day_is_known(spark, found):
    """The same rows when the day after has not come yet: a score may not know the future."""
    until = {k: v for k, v in MOVES.items() if v[0] <= 3}
    then = {r["txn_id"]: r for r in TF.ach_transfer_daily(*frames(spark, until), SEP, d(3)).collect()}
    assert then == {k: found[k] for k in then} and "t1" in then
    assert side(found["later"], "sender_out_")["amt_before"] == 460.0


def test_how_long_a_pair_has_known_each_other(found):
    """`n` paid `a` before, in cash and the other way round: they are no strangers."""
    assert {k: found[k]["pair_known_days"] for k in ("t1", "t2", "later")} == {"t1": 0, "t2": 23, "later": 1}


def run_job(spark, month="2022-09", moves=MOVES, seen=None):
    names, (transaction, first_seen) = J.tables(), frames(spark, moves)
    given = {names["transaction"]: transaction, names["account_counterparty"]: first_seen if seen is None else seen,
             names["account"]: spark.createDataFrame([(key(a),) for a in "axymnz"], "account_key string")}
    asked, written, recorded = [], {}, []
    code = J.run(spark, month, "run-1", read=lambda name: asked.append(name) or given[name], write=lambda df, table, _: written.__setitem__(table, df.collect()), record=recorded.append)
    return code, written, recorded, asked


def test_a_month_is_written_and_passes_its_contract_without_a_label(spark):
    code, written, recorded, asked = run_job(spark)
    [(table, rows)] = written.items()
    assert code == 0 and table == "aml_ibm.features.ach_transfer_daily" and len(rows) == 6
    first_day = {r["txn_id"]: r for r in rows}["b2"]
    assert side(first_day, "receiver_in_")["amt_before"] == 195.0               # the job reads back to 4 August: 5 and 50 and 40 and 100
    assert all(row[-2] is True for one in recorded for row in one) and {(r["source_system"], r["run_id"]) for r in rows} == {("IBM", "run-1")}
    assert not [name for name in asked if name.startswith("aml_labels.")] and not [c for c in rows[0].asDict() if "sar" in c or "label" in c or "pattern" in c]


def test_a_month_without_ach_or_with_an_unknown_pair_is_not_written(spark):
    assert run_job(spark, moves={k: v for k, v in MOVES.items() if v[5] != "ACH"} | {"old": MOVES["old"]})[:2] == (1, {})
    code, written, _, _ = run_job(spark, seen=spark.createDataFrame([], SEEN))          # the pairs were not made: nobody would ever be new
    assert code == 1 and written == {}
