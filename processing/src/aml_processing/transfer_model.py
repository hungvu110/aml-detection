"""The model that scores each ACH transfer of IBM (UC6, step 2): what it learns from, how it is trained, and what it is worth beside the rules. Nothing here reads
or writes a table.

It may see labels, and the detection may not: it runs as svc-mlops, and what leaves the job are totals. The features are those of transfer_features.py and of pair_history. The keys of
the accounts are never among them: a model that learns accounts has learnt the answers of these days and nothing for the next.

LightGBM is imported where it is used, so that the other jobs do not need it.
"""
import os
from dataclasses import dataclass, field, replace
from datetime import date, timedelta
from typing import NamedTuple

import numpy as np
import yaml
from pyspark.sql import DataFrame, Window, functions as F

from aml_processing.experiment import Period
from aml_processing.silver_transaction import reference_dir
from aml_processing.transfer_features import BEFORE_DAYS, side_columns

STORED = ["amount", "hour_of_day", "day_of_week", "is_cross_bank", "pair_known_days", *side_columns()]      # the columns of features.ach_transfer_daily
PAIR = ["pair_out_n_before", "pair_back_n_before"]              # made here from the rows of that table: see pair_history
FEATURES = [*STORED, *PAIR]
SEED = 20270102


class ModelError(ValueError):
    """A setting of reference/transfer_model.yaml that cannot be used."""


@dataclass(frozen=True)
class Check:
    """The model with something changed."""
    drop: tuple[str, ...] = ()
    learn_from: tuple[str, ...] = ()        # data sets; empty is all of them
    rounds: int | None = None
    settings: dict[str, float] = field(default_factory=dict)

    @property
    def features(self) -> list[str]:
        return [name for name in FEATURES if name not in self.drop]


@dataclass(frozen=True)
class Final:
    """What looks at the holdout, once."""
    learn_until: date
    drop: tuple[str, ...]
    transfers_per_day: int
    beside: tuple[str, ...]                 # the rules that stay beside the model
    least_cases: float
    least_right: float
    looked_at: date | None
    look: dict = field(default_factory=dict)        # what the look found, and why the model goes on: for the report of transfer_release.py
    why_still: str = ""


@dataclass(frozen=True)
class Setup:
    variants: tuple[str, ...]
    train: Period
    validation: Period
    holdout: Period
    held_one_in: int
    ordinary_one_in: int
    transfers_per_day: tuple[int, ...]
    rounds: int
    settings: dict[str, float]
    checks: dict[str, Check] = field(default_factory=dict)
    final: Final | None = None
    splits: tuple[dict[str, int], ...] = ()


class Scored(NamedTuple):
    variant: str
    sender: str
    is_sar: bool
    case: str | None
    is_learnt: bool                         # of a case that the model has learnt from: it may know it again


@dataclass(frozen=True)
class Step:
    """What is caught when so many of the best transfers of each day are looked at, beside the alerts of the rules."""
    transfers_per_day: int
    right: float                            # of those transfers, the share that is laundering
    right_unseen: float                     # the same without the transfers of cases that the model has learnt from
    new_alerts_per_day: float               # accounts on a day that the rules had not raised
    recall: dict[str, float]                # data set -> share of the held cases that the model or a rule points at
    recall_of_model: dict[str, float]


def load_setup(path: str | None = None) -> Setup:
    with open(path or os.path.join(reference_dir(), "transfer_model.yaml")) as handle:
        said = yaml.safe_load(handle)
    train, validation, holdout = (Period(said[name]["first_day"], said[name]["last_day"]) for name in ("train", "validation", "holdout"))
    if not train.first <= train.last < validation.first <= validation.last < holdout.first <= holdout.last:
        raise ModelError("the days must follow each other: train, validation, holdout")
    numbers = (said["held_one_in"], said["ordinary_one_in"], said["rounds"], *said["transfers_per_day"])
    if said["source"] != "IBM" or not said["variants"] or any(not isinstance(n, int) or n < 1 for n in numbers) or said["held_one_in"] < 2:
        raise ModelError("source, variants, held_one_in, ordinary_one_in, rounds or transfers_per_day is not understood")
    return Setup(tuple(said["variants"]), train, validation, holdout, said["held_one_in"], said["ordinary_one_in"], tuple(sorted(said["transfers_per_day"])), said["rounds"], dict(said["settings"]),
                 {name: _check(name, change, said["variants"]) for name, change in said.get("checks", {}).items()}, _final(said["final"], train, holdout),
                 tuple(_split(one, said["variants"], said["final"]["transfers_per_day"]) for one in said.get("splits", [])))


def _split(said: dict, variants: list[str], total: int) -> dict[str, int]:
    if set(said) != set(variants) or any(not isinstance(n, int) or n < 1 for n in said.values()) or sum(said.values()) != total:
        raise ModelError(f"the split {said} does not divide the {total} transfers of a day between the data sets")
    return dict(said)


def _final(said: dict, train: Period, holdout: Period) -> Final:
    final = Final(said["learn_until"], tuple(said["drop"]), said["transfers_per_day"], tuple(said["beside"]), said["least_cases"], said["least_right"], said["looked_at"], dict(said.get("look", {})), said.get("why_still", ""))
    if not train.first < final.learn_until < holdout.first or not set(final.drop) <= set(FEATURES) or final.transfers_per_day < 1 or not 0 < final.least_cases <= 1 or not 0 < final.least_right <= 1:
        raise ModelError("final is not understood, or it learns from the days it is judged on")
    return final


def for_the_holdout(setup: Setup) -> Setup:
    """The same setup, with the days and the numbers of `final`: one model, one cut, nothing to choose from."""
    final = setup.final
    return replace(setup, train=Period(setup.train.first, final.learn_until), validation=setup.holdout, transfers_per_day=(final.transfers_per_day,), checks={}, splits=())


def _check(name: str, change: dict, variants: list[str]) -> Check:
    drop, learn_from = tuple(change.get("drop", ())), tuple(change.get("learn_from", ()))
    if not change or not set(change) <= {"drop", "learn_from", "rounds", "settings"} or not set(drop) <= set(FEATURES) or not set(learn_from) <= set(variants):
        raise ModelError(f"the check {name} is not understood")
    return Check(drop, learn_from, change.get("rounds"), dict(change.get("settings", {})))


def _in(period: Period):
    return F.col("business_date").between(F.lit(period.first), F.lit(period.last))


def missing_days(features: DataFrame, variants: tuple[str, ...], first: date, last: date) -> list[tuple[str, date]]:
    """(data set, day) without a transfer. A month that was not made would leave the rules without their history, and the model without a part of its lessons."""
    there = {(r["variant"], r["business_date"]) for r in features.where(F.col("business_date").between(F.lit(first), F.lit(last))).select("variant", "business_date").distinct().collect()}
    return [(v, day) for v in variants for day in (first + timedelta(days=n) for n in range((last - first).days + 1)) if (v, day) not in there]


def best_first(score: np.ndarray, txn_id: np.ndarray) -> np.ndarray:
    """The order from the highest score down; equal scores by their id, so that the same transfers are always the best."""
    return np.lexsort((txn_id, -score))


def with_labels(features: DataFrame, labels: DataFrame, held_one_in: int) -> DataFrame:
    """`is_sar`, `pattern_id` and `is_held`: the transfer belongs to a case that the model must not learn from. Only the laundering ones are looked up."""
    bad = labels.where("is_sar").select("txn_id", "pattern_id", F.lit(True).alias("is_sar"))
    held = F.col("pattern_id").isNotNull() & (F.pmod(F.xxhash64("pattern_id"), F.lit(held_one_in)) == 0)
    return features.join(F.broadcast(bad), "txn_id", "left").withColumn("is_sar", F.coalesce("is_sar", F.lit(False))).withColumn("is_held", F.coalesce(held, F.lit(False)))


def pair_history(transfers: DataFrame, first: date, last: date) -> DataFrame:
    """business_date, from_account_key, to_account_key, and how many ACH transfers the sender made to the receiver (`pair_out_n_before`) and the receiver to the sender
    (`pair_back_n_before`) in the BEFORE_DAYS days before that day. One row for each pair that has a transfer on a day from `first` to `last` and had one before; a pair
    without a row had none. `transfers` must reach back BEFORE_DAYS before `first`.

    Two accounts of the ordinary economy pay one way, month after month. Two that launder pay each other, back and forth. How long they have known each other, which the
    table has, does not tell these apart, and the cases between accounts that know each other were the ones that the model missed.

    The two ways of a pair are kept together, so that the rows are moved once, by the pair."""
    sender, receiver = F.col("from_account_key"), F.col("to_account_key")
    ends = (transfers.where(F.col("business_date").between(F.lit(first - timedelta(days=BEFORE_DAYS)), F.lit(last)))
            .select("business_date", F.least(sender, receiver).alias("a"), F.greatest(sender, receiver).alias("b"), (sender < receiver).alias("is_up")))
    daily = ends.repartition("a", "b").groupBy("a", "b", "business_date").agg(F.count(F.when(F.col("is_up"), 1)).alias("up"), F.count(F.when(~F.col("is_up"), 1)).alias("down"))
    before = Window.partitionBy("a", "b").orderBy(F.datediff("business_date", F.lit("1970-01-01"))).rangeBetween(-BEFORE_DAYS, -1)
    known = (daily.select("*", F.sum("up").over(before).alias("ups"), F.sum("down").over(before).alias("downs"))
             .where((F.col("business_date") >= F.lit(first)) & (F.col("ups") + F.col("downs") > 0)))

    def way(today: str, frm: str, to: str, out: str, back: str):
        return F.when(F.col(today) > 0, F.struct(F.col(frm).alias("from_account_key"), F.col(to).alias("to_account_key"), F.col(out).cast("int").alias(PAIR[0]), F.col(back).cast("int").alias(PAIR[1])))

    return (known.select("business_date", F.explode(F.array(way("up", "a", "b", "ups", "downs"), way("down", "b", "a", "downs", "ups"))).alias("one")).where("one IS NOT NULL")
            .select("business_date", "one.*"))


def with_pair_history(transfers: DataFrame, pairs: DataFrame) -> DataFrame:
    return transfers.join(pairs, ["business_date", "from_account_key", "to_account_key"], "left").fillna(0, PAIR)


def training_rows(labelled: DataFrame, setup: Setup, pairs: DataFrame | None = None) -> DataFrame:
    """txn_id, the features, `is_sar` and `weight`. All the laundering that is not held, and a part of the rest."""
    part = F.pmod(F.xxhash64("txn_id"), F.lit(setup.ordinary_one_in)) == 0
    rows = labelled.where(_in(setup.train) & ~F.col("is_held") & (F.col("is_sar") | part))
    return ((rows if pairs is None else with_pair_history(rows, pairs))
            .select("txn_id", "variant", *(STORED if pairs is None else FEATURES), "is_sar", F.when(F.col("is_sar"), 1).otherwise(setup.ordinary_one_in).alias("weight")))


def matrix(rows, features: list[str] = FEATURES) -> np.ndarray:
    """The features of a pandas frame, in their order."""
    return np.column_stack([rows[name].to_numpy(dtype=np.float32) for name in features])


def fit(rows, setup: Setup, check: Check = Check()):
    """`rows`: `training_rows` as a pandas frame. Sorted first, so that the same rows give the same model whatever order they came in."""
    import lightgbm

    if check.learn_from:
        rows = rows[rows["variant"].isin(check.learn_from)]
    rows = rows.sort_values("txn_id")
    data = lightgbm.Dataset(matrix(rows, check.features), rows["is_sar"].to_numpy(dtype=np.int8), weight=rows["weight"].to_numpy(dtype=np.float32), feature_name=check.features)
    settings = {"objective": "binary", "verbosity": -1, "seed": SEED, "deterministic": True, "force_row_wise": True, "num_threads": 1, **setup.settings, **check.settings}
    return lightgbm.train(settings, data, check.rounds or setup.rounds)


def average_precision(is_sar: np.ndarray, score: np.ndarray, weight: np.ndarray | None = None) -> float:
    """The area under precision and recall: 1 when every laundering transfer comes before every other, and their share when the order says nothing. `weight`: how many
    transfers each stands for, where only a part of them is there."""
    order = np.argsort(-score, kind="stable")
    each = np.ones(len(order)) if weight is None else weight[order].astype(np.float64)
    hits = is_sar[order] * each
    if not hits.sum():
        return float("nan")
    return float((np.cumsum(hits) / np.cumsum(each) * hits).sum() / hits.sum())


def right_by_variant(scored: dict[date, list[Scored]], per_day: int) -> dict[str, tuple[int, float]]:
    """data set -> how many of the best transfers are of it, and the share of them that is laundering."""
    each: dict[str, list[bool]] = {}
    for best in scored.values():
        for t in best[:per_day]:
            each.setdefault(t.variant, []).append(t.is_sar)
    return {v: (len(found), _share(found)) for v, found in sorted(each.items())}


def found_cases(scored: dict[date, list[Scored]], per_day: int, wanted: dict[str, set[str]]) -> dict[str, float]:
    """data set -> the share of the wanted cases that the best transfers of each day point at."""
    hit = {(t.variant, t.case) for best in scored.values() for t in best[:per_day] if t.is_sar and t.case}
    return {v: sum((v, case) in hit for case in cases) / len(cases) for v, cases in wanted.items() if cases}


def divided(best: dict[str, dict[date, list[Scored]]], split: dict[str, int]) -> dict[date, list[Scored]]:
    """`best`: data set -> day -> its best transfers, the best first. What is looked at when each data set has its own number: nothing moves to the other one."""
    days = {day for of in best.values() for day in of}
    return {day: [t for v, n in split.items() for t in best[v].get(day, [])[:n]] for day in sorted(days)}


def best_split(found: list[tuple[dict[str, int], Step]], least_right: float) -> tuple[dict[str, int], Step] | None:
    """The split with the highest mean recall of the data sets, as the thresholds of the rules were chosen, among those with enough right transfers."""
    enough = [(split, step) for split, step in found if step.right >= least_right]
    return max(enough, key=lambda one: sum(one[1].recall.values()) / len(one[1].recall), default=None)


def _share(found: list[bool]) -> float:
    return sum(found) / max(1, len(found))


def steps(scored: dict[date, list[Scored]], rule_alerts: set[tuple[str, date]], rule_cases: dict[str, set[str]], held_cases: dict[str, set[str]], setup: Setup) -> list[Step]:
    """`scored`: day -> its best transfers, the best first. So many are looked at on every day: on the day itself nobody knows whether tomorrow has better ones, so a
    cut over all days together would be too kind. `rule_alerts`: (account, day). `rule_cases` and `held_cases`:
    data set -> cases that the rules point at, and cases that were held back. An alert of the model is the sender on the day: many transfers of one are one alert."""
    found = []
    for per_day in setup.transfers_per_day:
        top = [(day, t) for day, best in scored.items() for t in best[:per_day]]
        cases = {v: {t.case for _, t in top if t.is_sar and t.case and t.variant == v} for v in setup.variants}
        new = {(t.sender, day) for day, t in top} - rule_alerts
        share = {v: len((cases[v] | rule_cases[v]) & held_cases[v]) / len(held_cases[v]) for v in setup.variants if held_cases[v]}
        alone = {v: len(cases[v] & held_cases[v]) / len(held_cases[v]) for v in setup.variants if held_cases[v]}
        found.append(Step(per_day, _share([t.is_sar for _, t in top]), _share([t.is_sar for _, t in top if not t.is_learnt]), len(new) / len(scored), share, alone))
    return found
