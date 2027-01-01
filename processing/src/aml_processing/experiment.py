"""The threshold test of UC6 (doc 02, step 3): sets of parameters for the rules of UC3 and the patterns of UC4, and what each is worth. Nothing here reads or
writes a table. The alerts of a set are made by the code of the detection, so what is measured is what would run."""
import hashlib
import itertools
import os
from dataclasses import dataclass
from datetime import date

import yaml
from pyspark.sql import DataFrame, functions as F

from aml_processing import graph as G, rules as R
from aml_processing.silver_transaction import reference_dir

DEV, HOLDOUT = "DEV", "HOLDOUT"


@dataclass(frozen=True)
class Period:
    first: date
    last: date

    @property
    def days(self) -> int:
        return (self.last - self.first).days + 1


@dataclass(frozen=True)
class Grid:
    experiment_id: str                      # follows from the file: other days, values or words are another experiment
    source_system: str
    periods: dict[str, Period]
    sets: list[R.Rule]                      # the version of each is its id in the experiment
    in_use: frozenset[tuple[str, str]]      # (rule, id of the set) of the versions that run now


@dataclass(frozen=True)
class Score:
    """What one set found in a period. Totals, and the ids of the cases it caught: they stay in the driver, to say what another rule catches too."""
    n_alerts: int
    tp: int
    n_txns: int
    n_sar_txns: int
    unlabelled: int
    cases: frozenset[str]


def set_id(params: dict) -> str:
    return ",".join(f"{name}={float(value):g}" for name, value in sorted(params.items()))


def load_grid(path: str | None = None, rules_path: str | None = None, patterns_path: str | None = None) -> Grid:
    """As strict as the files of the rules: a value that the detection would refuse is refused here."""
    path = path or os.path.join(reference_dir(), "threshold_grid.yaml")
    with open(path, "rb") as handle:
        text = handle.read()
    said = yaml.safe_load(text)
    periods = {split: Period(said[split.lower()]["first_day"], said[split.lower()]["last_day"]) for split in (DEV, HOLDOUT)}
    if not periods[DEV].first <= periods[DEV].last < periods[HOLDOUT].first <= periods[HOLDOUT].last:
        raise R.RuleError("the holdout must come after the days the thresholds are chosen on")
    known, optional = {**R.RULES, **G.PATTERNS}, {**R.OPTIONAL, **G.OPTIONAL}
    sets = []
    for rule_id, values in said["grid"].items():
        for combination in itertools.product(*values.values()):
            params = {name: value for name, value in zip(values, combination) if value is not None}
            R.check_params(f"{rule_id} {params}", rule_id, params, known, optional)
            G.check_limits(f"{rule_id} {params}", params)
            sets.append(R.Rule(rule_id, set_id(params), params))
    names = [(rule.rule_id, rule.version) for rule in sets]
    if len(names) != len(set(names)):
        raise R.RuleError("a set of parameters is there twice")
    # not R5: its thresholds follow from those of its rule, so there is nothing of its own to try. `n_cases_only_it` therefore
    # does not know what R5 catches; `unique_tp` of rule_performance does
    running = [rule for rule in (*R.load_rules(said["source"], rules_path), *G.load_patterns(said["source"], patterns_path))
               if not rule.is_shadow and rule.rule_id not in R.HIGH_RISK]
    in_use = frozenset((rule.rule_id, set_id(rule.params)) for rule in running)
    if not in_use <= set(names) or {rule_id for rule_id, _ in in_use} != set(said["grid"]):
        raise R.RuleError(f"the versions in use must be in the grid, and each rule of the grid must be in use: {sorted(in_use)}")
    return Grid(hashlib.sha256(text).hexdigest()[:12], said["source"], periods, sets, in_use)


def alerts_of(rule: R.Rule, transaction: DataFrame, edges: DataFrame, first_seen: DataFrame, period: Period) -> DataFrame:
    if rule.rule_id in R.RULES:
        return R.alerts(transaction, first_seen, [rule], period.first, period.last)
    return G.alerts(G.found(transaction, edges, [rule], period.first, period.last))


def score(alerts: DataFrame, labels: DataFrame, period: Period) -> Score:
    """An alert is right when one of its transactions is laundering, as in rule_performance. Transactions count on their own day, in the period. An alert that
    lost its transactions counts as `unlabelled`, which stops the job: the detection would refuse it too."""
    known = labels.select("txn_id", F.col("business_date").alias("txn_date"), "is_sar", "pattern_id")
    found = alerts.select("alert_id", F.explode_outer("txn_ids").alias("txn_id")).join(known, "txn_id", "left")
    inside = F.col("txn_date").between(F.lit(period.first), F.lit(period.last))
    row = found.agg(F.countDistinct("alert_id").alias("n_alerts"), F.countDistinct(F.when(F.col("is_sar"), F.col("alert_id"))).alias("tp"),
                    F.countDistinct(F.when(inside, F.col("txn_id"))).alias("n_txns"), F.countDistinct(F.when(inside & F.col("is_sar"), F.col("txn_id"))).alias("n_sar_txns"),
                    F.count(F.when(F.col("is_sar").isNull(), 1)).alias("unlabelled"), F.collect_set(F.when(F.col("is_sar"), F.col("pattern_id"))).alias("cases")).first()
    return Score(row["n_alerts"], row["tp"], row["n_txns"], row["n_sar_txns"], row["unlabelled"], frozenset(row["cases"]))


def suggested(scores: dict[tuple[str, str], Score], in_use: frozenset[tuple[str, str]], cases: frozenset[str]) -> frozenset[tuple[str, str]]:
    """One set for each rule, as reference/threshold_grid.yaml says it: it catches at least as many cases as the version in use, and then has the most right alerts
    for each alert. The version in use is a candidate too, so there is always one."""
    def worth(name: tuple[str, str]) -> tuple:
        found = scores[name]
        return -(found.tp / found.n_alerts if found.n_alerts else 0.0), found.n_alerts, name not in in_use, name

    chosen = set()
    for rule_id, version in in_use:
        least = len(scores[rule_id, version].cases & cases)
        chosen.add(min((name for name in scores if name[0] == rule_id and len(scores[name].cases & cases) >= least), key=worth))
    return frozenset(chosen)


def rows(grid: Grid, split: str, sets: list[R.Rule], scores: dict[tuple[str, str], Score], chosen: frozenset[tuple[str, str]], cases: frozenset[str],
         n_sar_txns: int) -> list[dict]:
    """One row for each set. `cases` are the laundering cases that began in the period."""
    def share(part: int, whole: int) -> float | None:
        return part / whole if whole else None

    period, result = grid.periods[split], []
    for rule in sets:
        name = (rule.rule_id, rule.version)
        found, caught = scores[name], scores[name].cases & cases
        others = frozenset().union(*(scores[other].cases for other in grid.in_use if other[0] != rule.rule_id))
        result.append({
            "experiment_id": grid.experiment_id, "split": split, "rule_id": rule.rule_id, "param_set_id": rule.version,
            "params": {k: float(v) for k, v in sorted(rule.params.items())}, "eval_start": period.first, "eval_end": period.last, "is_in_use": name in grid.in_use,
            "is_suggested": name in chosen, "n_alerts": found.n_alerts, "alerts_per_day": found.n_alerts / period.days, "tp": found.tp, "precision": share(found.tp, found.n_alerts),
            "n_flagged_txns": found.n_txns, "n_sar_txns_found": found.n_sar_txns, "n_sar_txns": n_sar_txns, "recall": share(found.n_sar_txns, n_sar_txns),
            "n_cases_found": len(caught), "n_cases": len(cases), "case_recall": share(len(caught), len(cases)), "n_cases_only_it": len(caught - others)})
    return result
