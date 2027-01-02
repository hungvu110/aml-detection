"""The threshold test of IBM (UC6, doc 02 step 3): which sets are tried, what each is worth, and which are best together. Nothing here reads or writes a table.

It is not the test of AMLGentex (experiment.py), for three reasons. The owner wants the most laundering cases under a limit of alerts a day, so the rules are
chosen together. Each data set is measured alone. And two months hold 230 million transactions: the accounts that launder are all tried, and of the others
one in `one_in`, whose alerts count that many times. A rule looks at one account at a time, so what it finds for an account does not depend on the others.
"""
import hashlib
import itertools
import os
from dataclasses import dataclass
from datetime import date

import yaml
from pyspark.sql import DataFrame, functions as F

from aml_processing import rules as R
from aml_processing.experiment import DEV, HOLDOUT, Period, set_id
from aml_processing.silver_transaction import reference_dir

Name = tuple[str, str]                      # (rule, id of the set)
LATE_DAYS = 30                              # the end of a period, when the windows are full: on the first days of IBM there is little to look back at, and fewer alerts
ALL, IN_USE, SUGGESTED = "ALL", "in use", "suggested"


@dataclass(frozen=True)
class Plan:
    experiment_id: str
    variants: tuple[str, ...]
    periods: dict[str, Period]
    max_alerts_per_day: float
    hard_alerts_per_day: float              # never more, whatever it catches
    alerts_per_extra_case: float            # what one case more may cost between the two limits
    good_enough: float
    one_in: int
    sets: list[R.Rule]                      # the version of each is its id in the experiment
    in_use: frozenset[Name]                 # without R4, which needs the banks
    keep_in_use: bool = False               # what runs stays as it is, and only other rules are chosen beside it
    agreed: frozenset[Name] = frozenset()   # what a person chose from the price list; then the job chooses nothing


@dataclass(frozen=True)
class Found:
    """What one set found in one data set. The ids stay in the driver, to add up rules without counting a case or a transaction twice."""
    n_alerts: int = 0                       # an estimate
    tp: int = 0
    txns: frozenset[str] = frozenset()      # the laundering ones
    cases: frozenset[str] = frozenset()
    n_late: int = 0                         # those of the last LATE_DAYS of the period, also an estimate


def per_day(found: "Found", period: Period) -> float:
    """Alerts a day, on the whole period or on its last days, whichever is more: that is what the investigators must get through once the rule has run for a while."""
    return max(found.n_alerts / period.days, found.n_late / min(LATE_DAYS, period.days))


Scores = dict[tuple[Name, str], Found]      # (set, variant) -> what it found


def load_plan(path: str | None = None, rules_path: str | None = None) -> Plan:
    with open(path or os.path.join(reference_dir(), "threshold_grid_ibm.yaml"), "rb") as handle:
        text = handle.read()
    said = yaml.safe_load(text)
    periods = {split: Period(said[split.lower()]["first_day"], said[split.lower()]["last_day"]) for split in (DEV, HOLDOUT)}
    if not periods[DEV].first <= periods[DEV].last < periods[HOLDOUT].first <= periods[HOLDOUT].last:
        raise R.RuleError("the holdout must come after the days the thresholds are chosen on")
    if said["source"] != "IBM" or not said["variants"] or said["one_in"] != int(said["one_in"]) or said["one_in"] < 1 or not 0 < said["max_alerts_per_day"] <= said["hard_alerts_per_day"] or said["alerts_per_extra_case"] <= 0 or not 0 <= said["good_enough"] < 1:
        raise R.RuleError("source, variants, one_in, max_alerts_per_day or good_enough is not understood")
    sets = []
    for rule_id, grids in said["grid"].items():          # a grid, or a list of them
        for values, combination in ((g, c) for g in (grids if isinstance(grids, list) else [grids]) for c in itertools.product(*g.values())):
            params = dict(zip(values, combination))
            R.check_params(f"{rule_id} {params}", rule_id, params, R.RULES, R.OPTIONAL)
            sets.append(R.Rule(rule_id, set_id(params), params))
    names = [(rule.rule_id, rule.version) for rule in sets]
    if len(names) != len(set(names)):
        raise R.RuleError("a set of parameters is there twice")
    if set(said["grid"]) & R.NEEDS_BANKS:
        raise R.RuleError("a rule that needs the banks is not tried: svc-eval does not read them")
    running = [R.Rule(rule.rule_id, set_id(rule.params), rule.params) for rule in R.load_rules("IBM", rules_path) if not rule.is_shadow and rule.rule_id not in R.NEEDS_BANKS]
    sets += [rule for rule in running if (rule.rule_id, rule.version) not in names]
    return Plan(hashlib.sha256(text).hexdigest()[:12], tuple(said["variants"]), periods, said["max_alerts_per_day"], said["hard_alerts_per_day"], said["alerts_per_extra_case"], said["good_enough"], int(said["one_in"]), sets,
                frozenset((rule.rule_id, rule.version) for rule in running), _keeps(said), _agreed(said, sets))


def _agreed(said: dict, sets: list[R.Rule]) -> frozenset[Name]:
    """rule -> its parameters, one set of each rule, and each among the sets that are tried."""
    agreed = frozenset((rule_id, set_id(params)) for rule_id, params in said.get("agreed", {}).items())
    if not agreed <= {(rule.rule_id, rule.version) for rule in sets}:
        raise R.RuleError("agreed names a set that is not tried, so nobody would have measured it")
    return agreed


def _keeps(said: dict) -> bool:
    """A rule that is kept may have a grid all the same: its other sets count in the price list and are never chosen."""
    keep = said.get("keep_in_use", False)
    if not isinstance(keep, bool):
        raise R.RuleError("keep_in_use is true or false")
    return keep


def _weighted(df: DataFrame, laundering: DataFrame, one_in: int) -> DataFrame:
    """The rows of the accounts that are tried, with `weight`: how many accounts each stands for. `laundering`: account_key, each once."""
    known = df.join(F.broadcast(laundering.select("account_key", F.lit(1).alias("_bad"))), "account_key", "left")
    part = F.pmod(F.xxhash64("account_key"), F.lit(one_in)) == 0
    return known.withColumn("weight", F.when(F.col("_bad").isNotNull(), F.lit(1)).when(part, F.lit(one_in))).where(F.col("weight").isNotNull()).drop("_bad")


def tried(df: DataFrame, laundering: DataFrame, one_in: int) -> DataFrame:
    return _weighted(df, laundering, one_in).drop("weight")


def touching(transaction: DataFrame, laundering: DataFrame, one_in: int) -> DataFrame:
    """The transactions with an account that is tried on either side."""
    for side in ("from", "to"):
        known = F.broadcast(laundering.select(F.col("account_key").alias(f"{side}_account_key"), F.lit(True).alias(f"_{side}")))
        part = F.pmod(F.xxhash64(f"{side}_account_key"), F.lit(one_in)) == 0
        transaction = transaction.join(known, f"{side}_account_key", "left").withColumn(f"_{side}", F.coalesce(f"_{side}", F.lit(False)) | part)
    return transaction.where(F.col("_from") | F.col("_to")).drop("_from", "_to")


def score(alerts: DataFrame, bad: DataFrame, laundering: DataFrame, plan: Plan, period: Period) -> dict[str, Found]:
    """`bad`: txn_id, business_date, pattern_id of the laundering transactions. An alert is right when it points at one of them. Who is party to a laundering
    transaction is an account that launders, so every right alert is counted exactly."""
    known = F.broadcast(bad.select("txn_id", F.col("business_date").alias("txn_date"), "pattern_id", F.lit(True).alias("is_bad")))
    one = _weighted(alerts.select("alert_id", "account_key", "business_date", "txn_ids"), laundering, plan.one_in).withColumn("variant", F.split("account_key", r"\|")[1])
    late = F.datediff(F.lit(period.last), "business_date") < LATE_DAYS
    hit = one.select("alert_id", "variant", "weight", late.alias("is_late"), F.explode("txn_ids").alias("txn_id")).join(known, "txn_id", "left").persist()
    each = hit.groupBy("variant", "alert_id").agg(F.max("weight").alias("weight"), F.max("is_late").alias("is_late"), F.max(F.coalesce("is_bad", F.lit(False))).alias("is_right"))
    totals = {r["variant"]: r for r in each.groupBy("variant").agg(F.sum("weight").alias("n_alerts"), F.count(F.when(F.col("is_right"), 1)).alias("tp"),
                                                                       F.coalesce(F.sum(F.when(F.col("is_late"), F.col("weight"))), F.lit(0)).alias("n_late")).collect()}
    inside = hit.where(F.col("is_bad") & F.col("txn_date").between(F.lit(period.first), F.lit(period.last))).select("variant", "txn_id", "pattern_id").distinct().collect()
    hit.unpersist()
    return {v: Found(totals[v]["n_alerts"] if v in totals else 0, totals[v]["tp"] if v in totals else 0, frozenset(r["txn_id"] for r in inside if r["variant"] == v),
                     frozenset(r["pattern_id"] for r in inside if r["variant"] == v and r["pattern_id"] is not None), totals[v]["n_late"] if v in totals else 0) for v in plan.variants}


def together(names: frozenset[Name], scores: Scores, variant: str) -> Found:
    """What several rules find. Two rules on one account and day are two alerts, as in `alert_raw`."""
    parts = [scores[name, variant] for name in names]
    return Found(sum(p.n_alerts for p in parts), sum(p.tp for p in parts), frozenset().union(*(p.txns for p in parts)), frozenset().union(*(p.cases for p in parts)), sum(p.n_late for p in parts))


def chosen(plan: Plan, scores: Scores, cases: dict[str, int]) -> frozenset[Name]:
    """One set of each rule, or none, as reference/threshold_grid_ibm.yaml says it. `cases`: how many there are in each data set."""
    if plan.agreed:
        return plan.agreed
    period = plan.periods[DEV]
    kept = {rule_id: [(rule_id, version)] for rule_id, version in plan.in_use} if plan.keep_in_use else {}
    options = dict(kept)
    for rule in plan.sets:
        name = (rule.rule_id, rule.version)
        if rule.rule_id not in kept:
            options.setdefault(rule.rule_id, [None]).append(name)
    found = []
    for combination in itertools.product(*options.values()):
        names = frozenset(name for name in combination if name)
        both = [together(names, scores, v) for v in plan.variants]
        rate = per_day(Found(sum(f.n_alerts for f in both), n_late=sum(f.n_late for f in both)), period)
        if rate <= plan.hard_alerts_per_day:
            caught = {v: len(f.cases) for v, f in zip(plan.variants, both) if cases[v]}
            found.append((sum(n / cases[v] for v, n in caught.items()) / max(1, len(caught)), rate, sorted(names), sum(caught.values())))

    def pick(among: list[tuple]) -> tuple:
        best = max(recall for recall, *_ in among)
        return min((f for f in among if f[0] >= best - plan.good_enough), key=lambda f: (f[1], -f[0], f[2]))

    within = [f for f in found if f[1] <= plan.max_alerts_per_day]
    if not within:
        raise R.RuleError("what is in use already raises more alerts than the limit: there is no room for another rule")
    start = pick(within)
    worth_it = [f for f in found if f[1] > plan.max_alerts_per_day and f[0] > start[0] and f[3] > start[3]
                and (f[1] - start[1]) * period.days <= plan.alerts_per_extra_case * (f[3] - start[3])]
    return frozenset(pick([start, *worth_it])[2])


@dataclass(frozen=True)
class Price:
    """The cheapest way to a share of the cases: `per_day` alerts, of which `precision` are right, with one set of each of some rules."""
    recall: float                           # the mean of the data sets
    by_variant: dict[str, float]
    per_day: float
    precision: float
    names: tuple[Name, ...]


def price_list(plan: Plan, scores: Scores, cases: dict[str, int], step: float = 0.01) -> list[Price]:
    """What more recall would cost, without any limit: the owner asked for it (2 Jan 2027). From the fewest alerts up, each way that finds at least `step` more
    of the cases than every cheaper one. Every set that was tried counts, whatever is in use or kept."""
    period, options, found = plan.periods[DEV], {}, []
    for rule in plan.sets:
        options.setdefault(rule.rule_id, [None]).append((rule.rule_id, rule.version))
    for combination in itertools.product(*options.values()):
        names = frozenset(name for name in combination if name)
        both = {v: together(names, scores, v) for v in plan.variants}
        alerts, right, late = (sum(getattr(f, field) for f in both.values()) for field in ("n_alerts", "tp", "n_late"))
        if alerts and all(cases[v] for v in plan.variants):
            shares = {v: len(f.cases) / cases[v] for v, f in both.items()}
            found.append(Price(sum(shares.values()) / len(shares), shares, per_day(Found(alerts, n_late=late), period), right / alerts, tuple(sorted(names))))
    listed: list[Price] = []
    for price in sorted(found, key=lambda p: (p.per_day, -p.recall, p.names)):
        if not listed or price.recall >= listed[-1].recall + step:
            listed.append(price)
    return listed


def rows(plan: Plan, split: str, sets: list[R.Rule], scores: Scores, suggested: frozenset[Name], cases: dict[str, int], n_bad: dict[str, int]) -> list[dict]:
    """For each data set one row for each set, and two for the rules together: in use, and suggested."""
    period, result = plan.periods[split], []

    def row(variant: str, rule_id: str, version: str, params: dict, found: Found, in_use: bool, is_suggested: bool, only_it: int) -> dict:
        return {"variant": variant, "experiment_id": plan.experiment_id, "split": split, "rule_id": rule_id, "param_set_id": version, "params": {k: float(v) for k, v in sorted(params.items())},
                "eval_start": period.first, "eval_end": period.last, "is_in_use": in_use, "is_suggested": is_suggested, "n_alerts": found.n_alerts,
                "alerts_per_day": found.n_alerts / period.days, "tp": found.tp, "precision": found.tp / found.n_alerts if found.n_alerts else None,
                "n_sar_txns_found": len(found.txns), "n_sar_txns": n_bad[variant], "recall": len(found.txns) / n_bad[variant],
                "n_cases_found": len(found.cases), "n_cases": cases[variant], "case_recall": len(found.cases) / cases[variant], "n_cases_only_it": only_it}

    for variant in plan.variants:
        for rule in sets:
            name = (rule.rule_id, rule.version)
            others = together(frozenset(other for other in plan.in_use if other[0] != rule.rule_id), scores, variant).cases
            result.append(row(variant, *name, rule.params, scores[name, variant], name in plan.in_use, name in suggested, len(scores[name, variant].cases - others)))
        for version, names in ((IN_USE, plan.in_use), (SUGGESTED, suggested)):
            result.append(row(variant, ALL, version, {}, together(names, scores, variant), version == IN_USE, version == SUGGESTED, 0))
    return result


def first_needed(plan: Plan, split: str, sets: list[R.Rule]) -> date:
    return date.fromordinal(plan.periods[split].first.toordinal() - R.lookback_days(sets))
