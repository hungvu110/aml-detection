"""UC1: the scorecard of the repository, the factors of a customer on a day, and the tier."""
import datetime as dt
from decimal import Decimal

import pytest
import yaml

from aml_processing import risk as K

CARD = K.load_scorecard("AMLGENTEX")
PROFILE = "account_key string, age int, salary decimal(18,4), init_balance decimal(18,4)"
EDGE = "src_account_key string, dst_account_key string, business_date date, amount_base_sum decimal(18,4)"


def day(n, month=2):
    return dt.date(2025, month, n)


def scored(spark, people, edges=(), first=day(10), last=None, card=CARD):
    profile = spark.createDataFrame([(a, age, Decimal(salary), Decimal(balance)) for a, age, salary, balance in people], PROFILE)
    moved = spark.createDataFrame([(a, b, when, Decimal(amount)) for a, b, when, amount in edges], EDGE)
    return {(r["account_key"], r["business_date"]): r for r in K.customer_risk(profile, moved, card, first, last or first).collect()}


# --- the scorecard ----------------------------------------------------------------------------------------------------------------------

def test_the_scorecard_of_the_repository():
    assert (CARD.version, CARD.window_days, CARD.high, CARD.medium) == ("1", 30, 60, 30)
    most = {}
    for factor in CARD.factors:
        most[factor.group] = most.get(factor.group, 0) + max(band.points for band in factor.bands)
    assert most == {"profile": 40, "behavior": 30}


def test_cash_is_not_a_factor():
    """In AMLGentex only launderers ever pay in cash (`use_cash = self.is_sar and ...` in its simulator), so a point for cash would be the answer key."""
    assert not [f.name for f in CARD.factors if "cash" in f.name]


def written(tmp_path, change):
    with open(K.os.path.join(K.reference_dir(), "risk_scorecard.yaml")) as handle:
        said = yaml.safe_load(handle)
    change(said)
    path = tmp_path / "card.yaml"
    path.write_text(yaml.safe_dump(said))
    return str(path)


@pytest.mark.parametrize("change, says", [
    (lambda c: c.update(source="IBM"), "no scorecard for AMLGENTEX"),
    (lambda c: c["factors"][0].update(name="cash_share"), "no such factor"),
    (lambda c: c["factors"][0].update(group="channels"), "group"),
    (lambda c: c["factors"][0].update(bands=[]), "band"),
    (lambda c: c["factors"][0].update(bands=[{"points": 5}]), "band"),
    (lambda c: c["factors"][0].update(bands=[{"below": 5, "from": 9, "points": 5}]), "band"),
    (lambda c: c["factors"][0].update(bands=[{"below": 5, "points": -1}]), "points"),
    (lambda c: c["factors"][0].update(bands=[{"below": 5, "points": 41}]), "at most"),
    (lambda c: c["factors"].append(dict(c["factors"][0])), "twice"),
    (lambda c: c["tiers"].update(MEDIUM=60), "MEDIUM"),
    (lambda c: c.update(window_days=0), "window_days"),
    (lambda c: c.update(peer_groups=1.5), "peer_groups"),
])
def test_a_mistake_in_the_file_stops_the_job(tmp_path, change, says):
    with pytest.raises(K.ScorecardError, match=says):
        K.load_scorecard("AMLGENTEX", written(tmp_path, change))


# --- the profile ------------------------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("age, salary, balance, points", [
    (40, 30000, 30000, 0),
    (24, 30000, 30000, 10), (25, 30000, 30000, 0), (74, 30000, 30000, 0), (75, 30000, 30000, 10),
    (40, 9999, 9999, 15), (40, 10000, 10000, 8), (40, 17999, 17999, 8), (40, 18000, 18000, 0),
    (40, 30000, 179999, 0), (40, 30000, 180000, 8), (40, 30000, 300000, 15),
    (20, 5000, 90000, 40),
])
def test_the_points_of_the_profile(spark, age, salary, balance, points):
    [row] = scored(spark, [("a", age, salary, balance)]).values()
    assert (row["score_profile"], row["score_channel"], row["score_behavior"], row["risk_score"]) == (points, 0, 0, points)


# --- the behaviour ----------------------------------------------------------------------------------------------------------------------

def test_counterparties_count_once_in_both_directions_and_only_within_the_window(spark):
    people = [("a", 40, 30000, 30000)]
    edges = [("a", "p1", day(10), 1), ("p1", "a", day(9), 1), ("a", "p2", day(1), 1), ("p3", "a", day(2), 1), ("a", "a", day(3), 1), ("a", "p4", day(11, 1), 1)]
    [row] = scored(spark, people, edges).values()                     # 11 January is 31 days with 10 February: out; to itself is nobody
    assert row["score_behavior"] == 0                                 # three counterparties, and alone in its group its volume is the average
    [row] = scored(spark, people, [*edges, ("a", "p5", day(12, 1), 1)]).values()
    assert row["score_behavior"] == 8                                 # 12 January is the first day of the 30
    [row] = scored(spark, people, [("a", f"p{n}", day(10), 1) for n in range(8)]).values()
    assert row["score_behavior"] == 15


def test_the_volume_is_compared_with_people_of_a_similar_income(spark):
    """Five incomes with ten people each: one of the first group moves money, and so does everybody of the last."""
    people = [(f"g{group}n{n}", 40, 20000 + 10000 * group + n, 20000) for group in range(5) for n in range(10)]
    edges = [("g0n0", "x", day(5), 1000), *[(f"g4n{n}", "x", day(5), 1000) for n in range(10)]]
    rows = scored(spark, people, edges)
    assert rows["g0n0", day(10)]["score_behavior"] == 15              # ten times the average of its group, where nine moved nothing
    assert rows["g4n0", day(10)]["score_behavior"] == 0               # as much as everybody in its group
    assert rows["g1n0", day(10)]["score_behavior"] == 0               # a group where nobody moved anything has no average to exceed


def test_a_day_does_not_see_what_comes_after_it(spark):
    edges = [("a", f"p{n}", day(12), 1) for n in range(8)]
    rows = scored(spark, [("a", 40, 30000, 30000)], edges, first=day(11), last=day(12))
    assert [rows["a", day(n)]["score_behavior"] for n in (11, 12)] == [0, 15]


# --- the tier ---------------------------------------------------------------------------------------------------------------------------

def test_every_customer_has_one_row_a_day_with_its_tier(spark):
    people = [("young", 20, 5000, 90000), ("plain", 40, 30000, 30000)]
    edges = [("young", f"p{n}", day(10), 500) for n in range(8)]
    rows = scored(spark, people, edges, first=day(9), last=day(10))
    assert set(rows) == {(a, day(n)) for a in ("young", "plain") for n in (9, 10)}
    assert [rows["young", day(n)]["risk_tier"] for n in (9, 10)] == ["MEDIUM", "MEDIUM"] and rows["young", day(10)]["risk_score"] == 55
    assert rows["plain", day(10)]["risk_tier"] == "LOW" and rows["plain", day(10)]["scorecard_version"] == "1"


@pytest.mark.parametrize("score, tier", [(29, "LOW"), (30, "MEDIUM"), (59, "MEDIUM"), (60, "HIGH"), (70, "HIGH")])
def test_the_tier_starts_at_its_score(spark, score, tier):
    assert spark.range(1).select(K.tier(K.F.lit(score), CARD).alias("t")).first()["t"] == tier


def test_the_same_period_gives_the_same_rows_whatever_the_range(spark):
    people = [(f"a{n}", 20 + n, 9000 + 1000 * n, 90000) for n in range(12)]
    edges = [(f"a{n}", f"a{(n + k) % 12}", day(1 + (n * k) % 20), 100 * n + 1) for n in range(12) for k in (1, 2, 3)]
    whole = scored(spark, people, edges, first=day(1), last=day(20))
    assert scored(spark, people, edges, first=day(15), last=day(15)) == {key: row for key, row in whole.items() if key[1] == day(15)}
