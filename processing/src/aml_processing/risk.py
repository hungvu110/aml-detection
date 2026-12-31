"""UC1 (doc 02): how risky each customer is, on each day. Plain functions on DataFrames; nothing here reads or writes a table, or sees a label or a name.

The factors, their points and the tiers are in reference/risk_scorecard.yaml, with the reasons for them. A day is scored with what was known at its end: the
profile of the customer, and the transfers of the window that ends on it.
"""
import os
from dataclasses import dataclass
from datetime import date

import yaml
from pyspark.sql import Column, DataFrame, Window, functions as F

from aml_processing.rules import in_windows
from aml_processing.silver_transaction import reference_dir

MOST = {"profile": 40, "channel": 30, "behavior": 30}          # the points of each group in document 02
# factor -> its value, in the columns that `customer_risk` puts together
FACTORS = {
    "age": "age",
    "income": "salary",
    "balance_to_income": "init_balance / salary",
    "counterparties": "n_cpty",
    "volume_to_peers": "volume / peer_volume",
}


class ScorecardError(ValueError):
    """A scorecard that cannot be used."""


@dataclass(frozen=True)
class Band:
    points: int
    start: float | None = None           # the first value that belongs to it
    below: float | None = None           # the first value above it that does not


@dataclass(frozen=True)
class Factor:
    name: str
    group: str
    bands: tuple[Band, ...]


@dataclass(frozen=True)
class Scorecard:
    version: str
    window_days: int
    peer_groups: int
    medium: float
    high: float
    factors: tuple[Factor, ...]


# --- the file ---------------------------------------------------------------------------------------------------------------------------

def _band(name: str, said: dict) -> Band:
    start, below, points = said.get("from"), said.get("below"), said.get("points")
    if set(said) - {"from", "below", "points"} or (start is None and below is None) or (None not in (start, below) and start >= below):
        raise ScorecardError(f"{name}: a band needs `from`, `below` or both, in that order: {said}")
    if not isinstance(points, int) or points <= 0:
        raise ScorecardError(f"{name}: the points of a band are a whole number above 0: {said}")
    return Band(points, start, below)


def _factor(said: dict) -> Factor:
    name, group = said["name"], said["group"]
    if name not in FACTORS:
        raise ScorecardError(f"{name}: no such factor, known: {sorted(FACTORS)}")
    if group not in MOST:
        raise ScorecardError(f"{name}: the group must be one of {sorted(MOST)}")
    if not said["bands"]:
        raise ScorecardError(f"{name}: it has no band")
    return Factor(name, group, tuple(_band(name, band) for band in said["bands"]))


def load_scorecard(source_system: str, path: str | None = None) -> Scorecard:
    """Anything that is not understood is an error: a factor that silently gives no points would lower every score."""
    with open(path or os.path.join(reference_dir(), "risk_scorecard.yaml")) as handle:
        said = yaml.safe_load(handle)
    if said["source"] != source_system:
        raise ScorecardError(f"no scorecard for {source_system}")
    for name in ("window_days", "peer_groups"):
        if not isinstance(said[name], int) or said[name] < 1:
            raise ScorecardError(f"{name} is a whole number from 1 on")
    factors = tuple(_factor(factor) for factor in said["factors"])
    if len({factor.name for factor in factors}) != len(factors):
        raise ScorecardError("a factor is there twice")
    for group, most in MOST.items():
        if sum(max(band.points for band in factor.bands) for factor in factors if factor.group == group) > most:
            raise ScorecardError(f"the group {group} can give at most {most} points")
    medium, high = said["tiers"]["MEDIUM"], said["tiers"]["HIGH"]
    if not 0 < medium < high:
        raise ScorecardError("the tier MEDIUM must start above 0 and below HIGH")
    return Scorecard(str(said["version"]), said["window_days"], said["peer_groups"], medium, high, factors)


# --- the score --------------------------------------------------------------------------------------------------------------------------

def _points(factor: Factor) -> Column:
    """The points of the first band that fits, or 0. A value that is not there (a group where nobody moved money has no average) fits none."""
    value, found = F.expr(FACTORS[factor.name]).cast("double"), F.lit(0)
    for band in reversed(factor.bands):
        fits = F.lit(True)
        if band.start is not None:
            fits = fits & (value >= band.start)
        if band.below is not None:
            fits = fits & (value < band.below)
        found = F.when(fits, F.lit(band.points)).otherwise(found)
    return found


def tier(score: Column, card: Scorecard) -> Column:
    return F.when(score >= card.high, "HIGH").when(score >= card.medium, "MEDIUM").otherwise("LOW")


def behaviour(edge_daily: DataFrame, window_days: int, first: date, last: date) -> DataFrame:
    """account_key, business_date, n_cpty, volume: of the window that ends on each day, for the accounts that moved money with another one in it."""
    between = edge_daily.where(F.col("src_account_key") != F.col("dst_account_key"))

    def view(account: str, counterparty: str) -> DataFrame:
        return between.select(F.col(account).alias("account_key"), F.col(counterparty).alias("cpty_account_key"), F.col("business_date").alias("txn_date"), "amount_base_sum")

    moves = view("src_account_key", "dst_account_key").unionByName(view("dst_account_key", "src_account_key"))
    return in_windows(moves, "txn_date", window_days, first, last).groupBy("account_key", "business_date").agg(
        F.countDistinct("cpty_account_key").alias("n_cpty"), F.sum("amount_base_sum").alias("volume"))


def customer_risk(profile: DataFrame, edge_daily: DataFrame, card: Scorecard, first: date, last: date) -> DataFrame:
    """One row for each customer and each day from `first` to `last`, without the control columns. `edge_daily` must reach back `card.window_days - 1` days."""
    # all customers in one window: ten thousand rows. The key settles equal incomes, so that a second run makes the same groups
    people = profile.select("account_key", "age", "salary", "init_balance", F.ntile(card.peer_groups).over(Window.orderBy("salary", "account_key")).alias("peer_group"))
    days = people.withColumn("business_date", F.explode(F.sequence(F.lit(first), F.lit(last))))
    known = days.join(behaviour(edge_daily, card.window_days, first, last), ["account_key", "business_date"], "left").fillna({"n_cpty": 0})
    known = known.withColumn("volume", F.coalesce("volume", F.lit(0)))
    # an average of 0 becomes NULL: there is nothing to compare with
    average = F.avg("volume").over(Window.partitionBy("peer_group", "business_date"))
    known = known.withColumn("peer_volume", F.when(average > 0, average))

    def total(group: str) -> Column:
        points = F.lit(0)
        for factor in card.factors:
            if factor.group == group:
                points = points + _points(factor)
        return points.cast("double")

    scores = known.select("account_key", "business_date", total("profile").alias("score_profile"), total("channel").alias("score_channel"),
                          total("behavior").alias("score_behavior"))
    score = F.col("score_profile") + F.col("score_channel") + F.col("score_behavior")
    return scores.withColumn("risk_score", score).withColumn("risk_tier", tier(score, card)).withColumn("scorecard_version", F.lit(card.version))
