"""The patterns of UC4 on hand-made transfers. A letter is an account."""
import datetime as dt
from decimal import Decimal

import pytest
import yaml

from aml_processing import graph as G
from aml_processing.rules import Rule, RuleError

TRANSACTION = "txn_id string, business_date date, from_account_key string, to_account_key string, amount_base decimal(18,4), txn_ts timestamp, payment_type string"
EDGE = "business_date date, src_account_key string, dst_account_key string, first_ts timestamp, last_ts timestamp, amount_base_sum decimal(18,4)"
CYCLE = Rule("CYCLE", "1", {"window_days": 14, "max_accounts": 5})
SCATTER = Rule("SCATTER_GATHER", "1", {"window_days": 14, "min_middlemen": 2})


def d(day: int) -> dt.date:
    return dt.date(2025, 1, 1) + dt.timedelta(days=day - 1)


def frames(spark, tx):
    """tx: (id, day, from, to, amount) or (id, day, from, to, amount, hour). The edges are what silver.account_edge_daily makes of them."""
    rows, edges = [], {}
    for i, day, src, dst, amount, *hour in tx:
        when = dt.datetime.combine(d(day), dt.time(hour[0] if hour else 0))
        rows.append((i, d(day), src, dst, Decimal(str(amount)), when, "TRANSFER"))
        first, last, total = edges.get((day, src, dst), (when, when, Decimal(0)))
        edges[day, src, dst] = (min(first, when), max(last, when), total + Decimal(str(amount)))
    return (spark.createDataFrame(rows, TRANSACTION),
            spark.createDataFrame([(d(day), src, dst, *said) for (day, src, dst), said in edges.items()], EDGE))


def found(spark, patterns, tx, first=1, last=31):
    transaction, edges = frames(spark, tx)
    return sorted(G.found(transaction, edges, patterns, d(first), d(last)).collect(), key=lambda r: (r["business_date"], r["account_keys"]))


def test_money_that_returns_is_a_cycle_with_its_evidence(spark):
    tx = [("t1", 3, "x", "m", 900), ("t2", 5, "m", "y", 870), ("t3", 8, "y", "x", 800), ("other", 8, "y", "z", 5)]
    [hit] = found(spark, [CYCLE], tx)
    assert (hit["pattern_type"], hit["pattern_version"], hit["account_key"], hit["account_keys"]) == ("CYCLE", "1", "x", ["x", "m", "y"])
    assert (hit["first_day"], hit["business_date"]) == (d(3), d(8))          # found on the day the money is back
    assert hit["txn_ids"] == ["t1", "t2", "t3"]
    assert (hit["amount_sent"], hit["amount_arrived"]) == (Decimal(900), Decimal(800))


@pytest.mark.parametrize("why, tx", [
    ("two accounts that pay each other", [("t1", 3, "a", "b", 9), ("t2", 4, "b", "a", 9)]),
    ("the money would go back in time", [("t1", 5, "a", "b", 9), ("t2", 4, "b", "c", 9), ("t3", 3, "c", "a", 9)]),
    ("longer than the window", [("t1", 1, "a", "b", 9), ("t2", 5, "b", "c", 9), ("t3", 15, "c", "a", 9)]),
    ("the hours of one day are in the wrong order", [("t1", 5, "a", "b", 9, 9), ("t2", 5, "b", "c", 9, 8), ("t3", 5, "c", "a", 9, 7)]),
    ("six accounts", [(f"t{n}", n, "abcdef"[n - 1], "bcdefa"[n - 1], 9) for n in range(1, 7)]),
    ("an account in the middle twice", [("t1", 1, "a", "b", 9), ("t2", 2, "b", "c", 9), ("t3", 3, "c", "b", 9), ("t4", 4, "b", "a", 9)]),
])
def test_what_is_not_a_cycle(spark, why, tx):
    assert found(spark, [CYCLE], tx) == [], why


def test_a_version_can_ask_that_the_money_comes_back_a_little_less(spark):
    falling = Rule("CYCLE", "2", {"window_days": 14, "max_accounts": 5, "min_returned_share": 0.8})
    for back, hits in ((800, 1), (1000, 1), (799, 0), (1001, 0)):
        assert len(found(spark, [falling], [("t1", 3, "x", "m", 1000), ("t2", 5, "m", "y", 900), ("t3", 8, "y", "x", back)])) == hits, back


def test_the_window_and_the_length_themselves_are_a_cycle(spark):
    [hit] = found(spark, [CYCLE], [(f"t{n}", day, "abcde"[n], "bcdea"[n], 9) for n, day in enumerate((1, 2, 3, 4, 14))])
    assert hit["account_keys"] == list("abcde")


def test_a_cycle_within_one_day_is_one_hit_and_starts_at_the_largest_amount(spark):
    """Without the hour the money can have started anywhere; what is sent on is less than what came."""
    [hit] = found(spark, [CYCLE], [("t1", 5, "a", "b", 80), ("t2", 5, "b", "c", 100), ("t3", 5, "c", "a", 90)])
    assert hit["account_keys"] == ["b", "c", "a"]


def test_the_same_circle_on_one_day_is_one_hit_with_its_latest_money(spark):
    tx = [("t1", 1, "a", "b", 9), ("t2", 3, "a", "b", 9), ("t3", 3, "b", "c", 9), ("t4", 4, "b", "c", 9), ("t5", 5, "c", "a", 9)]
    [hit] = found(spark, [CYCLE], tx)
    assert hit["first_day"] == d(3) and hit["txn_ids"][0] == "t2" and len(hit["txn_ids"]) == 3


def test_money_that_spreads_and_meets_again_is_a_scatter_gather(spark):
    tx = [("t1", 3, "x", "m1", 300), ("t2", 3, "x", "m2", 300), ("t3", 4, "m1", "y", 290), ("t4", 6, "m2", "y", 290), ("t5", 6, "m2", "y", 5),
          ("late", 7, "m1", "y", 290), ("alone", 3, "x", "m3", 300)]
    [hit] = found(spark, [SCATTER], tx)
    assert (hit["account_key"], hit["account_keys"]) == ("x", ["x", "m1", "m2", "y"])
    assert (hit["first_day"], hit["business_date"]) == (d(3), d(6))          # the day the second one paid, not again on the 7th
    assert hit["txn_ids"] == ["t1", "t2", "t3", "t4", "t5"]
    assert (hit["amount_sent"], hit["amount_arrived"]) == (Decimal(600), Decimal(585))


@pytest.mark.parametrize("why, tx", [
    ("one middleman", [("t1", 3, "x", "m", 9), ("t2", 4, "m", "y", 9)]),
    ("one of the two paid before it was paid", [("t1", 3, "x", "m", 9), ("t2", 4, "m", "y", 9), ("t3", 3, "n", "y", 9), ("t4", 4, "x", "n", 9)]),
    ("the first left the window when the second arrived", [("t1", 1, "x", "m", 9), ("t2", 2, "m", "y", 9), ("t3", 14, "x", "n", 9), ("t4", 15, "n", "y", 9)]),
    ("it comes back to the sender", [("t1", 3, "x", "m", 9), ("t2", 4, "m", "x", 9), ("t3", 3, "x", "n", 9), ("t4", 4, "n", "x", 9)]),
])
def test_what_is_not_a_scatter_gather(spark, why, tx):
    assert found(spark, [SCATTER], tx) == [], why


def test_a_hit_belongs_to_the_period_where_it_is_complete_and_keeps_its_id(spark):
    tx = [("t1", 3, "x", "m", 9), ("t2", 5, "m", "y", 9), ("t3", 8, "y", "x", 9)]
    assert found(spark, [CYCLE], tx, last=7) == []
    [once], [again] = found(spark, [CYCLE], tx, first=8), found(spark, [CYCLE], tx)
    assert once["hit_id"] == again["hit_id"] and len(once["hit_id"]) == 32
    [other] = found(spark, [Rule("CYCLE", "2", CYCLE.params, is_shadow=True)], tx)
    assert other["hit_id"] != once["hit_id"] and other["is_shadow"]


def test_a_missing_transaction_of_one_step_empties_the_evidence(spark):
    """Three transactions on the first step are as many as there are accounts: a count of them would not see that the second step has none."""
    transaction, edges = frames(spark, [*((f"t{n}", 3, "x", "m", 300) for n in range(3)), ("gone", 5, "m", "y", 870), ("t9", 8, "y", "x", 800)])
    [hit] = G.found(transaction.where("txn_id != 'gone'"), edges, [CYCLE], d(1), d(31)).collect()
    assert hit["txn_ids"] is None


def test_a_circle_that_closes_again_on_a_later_day_is_another_hit(spark):
    tx = [("t1", 3, "a", "b", 9), ("t2", 4, "b", "c", 9), ("t3", 5, "c", "a", 9), ("t4", 7, "c", "a", 9)]
    assert [(h["business_date"], h["account_keys"]) for h in found(spark, [CYCLE], tx)] == [(d(5), list("abc")), (d(7), list("abc"))]


def test_more_middlemen_later_are_not_another_hit(spark):
    tx = [("t1", 3, "x", "m", 9), ("t2", 4, "m", "y", 9), ("t3", 3, "x", "n", 9), ("t4", 5, "n", "y", 9), ("t5", 5, "x", "o", 9), ("t6", 6, "o", "y", 9)]
    assert [(h["business_date"], h["account_keys"]) for h in found(spark, [SCATTER], tx)] == [(d(5), ["x", "m", "n", "y"])]


def test_a_scatter_gather_as_long_as_the_window_counts(spark):
    assert len(found(spark, [SCATTER], [("t1", 1, "x", "m", 9), ("t2", 2, "m", "y", 9), ("t3", 3, "x", "n", 9), ("t4", 14, "n", "y", 9)])) == 1


def test_a_month_and_its_days_give_the_same_hits(spark):
    tx = [("t1", 3, "x", "m", 9), ("t2", 3, "x", "n", 9), ("t3", 5, "m", "y", 9), ("t4", 6, "n", "y", 9), ("t5", 7, "x", "o", 9), ("t6", 8, "o", "y", 9), ("t7", 9, "y", "x", 9)]
    month = {h["hit_id"] for h in found(spark, [CYCLE, SCATTER], tx, first=6, last=9)}
    days = [h["hit_id"] for day in range(6, 10) for h in found(spark, [CYCLE, SCATTER], tx, first=day, last=day)]
    assert len(days) == len(set(days)) == len(month) == 4 and set(days) == month


def test_an_alert_says_what_was_seen_and_has_the_id_of_its_hit(spark):
    transaction, edges = frames(spark, [("t1", 3, "x", "m", 900), ("t2", 5, "m", "y", 870), ("t3", 8, "y", "x", 800)])
    hits = G.found(transaction, edges, [CYCLE, SCATTER], d(1), d(31))
    [hit], [alert] = hits.collect(), G.alerts(hits).collect()
    assert alert["alert_id"] == hit["hit_id"]
    assert (alert["detector"], alert["rule_id"], alert["rule_version"], alert["account_key"], alert["variant"]) == ("GRAPH", "CYCLE", "1", "x", None)
    assert alert["observed_value"] == {"n_accounts": 3.0, "n_days": 6.0, "amount_sent": 900.0, "amount_arrived": 800.0}
    assert alert["threshold"] == {"window_days": 14.0, "max_accounts": 5.0}


def test_the_patterns_of_the_repository_and_a_file_that_is_wrong(tmp_path):
    assert {(p.rule_id, p.version) for p in G.load_patterns("AMLGENTEX")} == {("CYCLE", "1"), ("SCATTER_GATHER", "1")}

    def loaded(**params):
        path = tmp_path / "patterns.yaml"
        path.write_text(yaml.safe_dump({"rules": [{"rule_id": "CYCLE", "source": "AMLGENTEX", "version": "1", "status": "ACTIVE", "params": params}]}))
        return G.load_patterns("AMLGENTEX", str(path))

    assert loaded(window_days=7, max_accounts=3) and loaded(window_days=7, max_accounts=3, min_returned_share=0.5)
    path = tmp_path / "scatter.yaml"
    path.write_text(yaml.safe_dump({"rules": [{"rule_id": "SCATTER_GATHER", "source": "AMLGENTEX", "version": "1", "status": "ACTIVE",
                                              "params": {"window_days": 7, "min_middlemen": 1}}]}))
    with pytest.raises(RuleError):
        G.load_patterns("AMLGENTEX", str(path))
    for wrong in ({"window_days": 7}, {"window_days": 7, "max_accounts": 3.5}, {"window_days": 7, "max_accounts": 2}, {"window_days": 7, "max_accounts": 9},
                  {"window_days": 7, "max_accounts": 3, "min_returned_share": 1.1}, {"window_days": 7, "max_accounts": 3, "min_middlemen": 2}):
        with pytest.raises(RuleError):
            loaded(**wrong)
