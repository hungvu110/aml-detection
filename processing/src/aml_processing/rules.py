"""The rules of UC3 (doc 02): silver transactions to alerts. Plain functions on DataFrames; nothing here reads or writes a table, or sees a label.

Every rule looks at the money that moves **between two accounts of the system**. A salary comes from outside and daily spending goes outside: counted
in, they would make many ordinary accounts pass their money straight on (2 430 alerts instead of 177 for R2 on AMLGentex, measured on 30 Dec 2026).

A rule is asked for a range of days, and gives at most one alert for an account on a day, on a day when something happened that belongs to the rule.
The thresholds are in reference/rules.yaml, with the reasons for them. R2 has one variant, `flow`. The variant on balances of document 02 would say the
same: in AMLGentex the balance changes by exactly the amount of each transaction.

R5 is a rule above with lower thresholds, for the customers of high risk only (UC1): R5_R2 and R5_R3, each with its own versions. What counts is the tier
of the day before: the tier of the day itself is made with the money of the alert.
"""
import os
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, timedelta

import yaml
from pyspark.sql import Column, DataFrame, Window, functions as F

from aml_processing.silver_transaction import reference_dir

DAY_KEY = ["account_key", "business_date"]
STATUSES = ("ACTIVE", "SHADOW")
WHOLE = {"window_days", "min_new_counterparties", "max_accounts", "min_middlemen"}      # parameters that count something


class RuleError(ValueError):
    """A rule of reference/rules.yaml that cannot be run."""


@dataclass(frozen=True)
class Rule:
    rule_id: str
    version: str
    params: dict[str, float]
    variant: str | None = None
    is_shadow: bool = False


# --- what the rules read ------------------------------------------------------------------------------------------------------------

def ends(transaction: DataFrame) -> DataFrame:
    """Two rows for each transfer between two accounts: the sender's (OUT) and the receiver's (IN). account_key, cpty_account_key, direction, txn_date,
    txn_id, amount."""
    between = transaction.where(F.col("from_account_key").isNotNull() & F.col("to_account_key").isNotNull()
                                & (F.col("from_account_key") != F.col("to_account_key")))

    def view(account: str, counterparty: str, direction: str) -> DataFrame:
        return between.select(F.col(account).alias("account_key"), F.col(counterparty).alias("cpty_account_key"), F.lit(direction).alias("direction"),
                              F.col("business_date").alias("txn_date"), "txn_id", F.col("amount_base").cast("double").alias("amount"))

    return view("from_account_key", "to_account_key", "OUT").unionByName(view("to_account_key", "from_account_key", "IN"))


def in_windows(df: DataFrame, column: str, days: int, first: date, last: date) -> DataFrame:
    """One row for each day `business_date` of the range whose window (that day and the `days - 1` before it) holds the row."""
    windows = F.explode(F.sequence(F.col(column), F.date_add(F.col(column), int(days) - 1)))
    return df.withColumn("business_date", windows).where(F.col("business_date").between(F.lit(first), F.lit(last)))


def _sum(condition: Column, value: Column) -> Column:
    return F.sum(F.when(condition, value).otherwise(F.lit(0)))


# --- the rules: (ends, first_seen, first, last, params) -> one row for each alert, with its columns `observed` and `txn_ids` ---------------------

def pass_through(moves: DataFrame, first_seen: DataFrame, first: date, last: date, params: dict) -> DataFrame:
    """R2: money comes in and at least `min_out_share` of it leaves within the window, on the same day or later (AMLGentex has no hours). What left before
    the first money came in does not count. The alert is on the day when the share is reached, not again on the days after it."""
    inn, out = F.col("direction") == "IN", F.col("direction") == "OUT"
    windows = in_windows(moves, "txn_date", params["window_days"], first, last)
    windows = windows.withColumn("first_in", F.min(F.when(inn, F.col("txn_date"))).over(Window.partitionBy(*DAY_KEY))).where(F.col("txn_date") >= F.col("first_in"))
    sums = windows.groupBy(*DAY_KEY).agg(_sum(inn, F.col("amount")).alias("amount_in"), _sum(out, F.col("amount")).alias("amount_out"),
                                         _sum(out & (F.col("txn_date") == F.col("business_date")), F.col("amount")).alias("out_today"))
    enough = F.col("amount_in") * params["min_out_share"]
    hits = sums.where((F.col("amount_in") >= params["min_amount_in"]) & (F.col("amount_out") >= enough) & (F.col("amount_out") - F.col("out_today") < enough))
    hits = hits.withColumn("out_share", F.col("amount_out") / F.col("amount_in"))
    return _with_evidence(hits, windows, ["amount_in", "amount_out", "out_share"])


def new_counterparties(moves: DataFrame, first_seen: DataFrame, first: date, last: date, params: dict) -> DataFrame:
    """R3: the account sends to, or receives from, at least `min_new_counterparties` accounts it never dealt with before, within the window. An account
    that paid it before is not new when it is paid back, so the first day is that of the two directions together."""
    met = first_seen.withColumn("met", F.min("first_date").over(Window.partitionBy("account_key", "cpty_account_key"))).where(F.col("first_date") == F.col("met"))
    windows = in_windows(met.drop("met"), "first_date", params["window_days"], first, last)
    inn, one = F.col("direction") == "IN", F.lit(1)
    counts = windows.groupBy(*DAY_KEY).agg(_sum(inn, one).alias("n_new_in"), _sum(~inn, one).alias("n_new_out"),
                                           _sum(F.col("first_date") == F.col("business_date"), one).alias("n_today"))
    least = params["min_new_counterparties"]
    hits = counts.where((F.greatest("n_new_in", "n_new_out") >= least) & (F.col("n_today") > 0))
    # the evidence is the transfers with those counterparties, in the direction that has enough of them
    enough = (inn & (F.col("n_new_in") >= least)) | (~inn & (F.col("n_new_out") >= least))
    pairs = windows.join(hits.select(*DAY_KEY, "n_new_in", "n_new_out"), DAY_KEY).where(enough)
    transfers = pairs.join(moves, ["account_key", "cpty_account_key", "direction"]).where(F.col("txn_date").between(F.col("first_date"), F.col("business_date")))
    return _with_evidence(hits, transfers, ["n_new_in", "n_new_out"])


def _with_evidence(hits: DataFrame, transfers: DataFrame, observed: list[str]) -> DataFrame:
    """A hit without a transaction keeps an empty list: the gate then refuses the run, instead of an alert that disappears without a word."""
    txn_ids = transfers.join(hits.select(*DAY_KEY), DAY_KEY, "left_semi").groupBy(*DAY_KEY).agg(F.sort_array(F.collect_set("txn_id")).alias("txn_ids"))
    values = F.create_map(*[part for name in observed for part in (F.lit(name), F.col(name).cast("double"))])
    return hits.join(txn_ids, DAY_KEY, "left").select(*DAY_KEY, values.alias("observed_value"),
                                                      F.coalesce("txn_ids", F.array().cast("array<string>")).alias("txn_ids"))


# rule -> (function, its parameters)
RULES: dict[str, tuple[Callable, frozenset]] = {
    "R2": (pass_through, frozenset({"window_days", "min_amount_in", "min_out_share"})),
    "R3": (new_counterparties, frozenset({"window_days", "min_new_counterparties"})),
}
HIGH_RISK = {"R5_R2": "R2", "R5_R3": "R3"}            # R5 -> the rule whose thresholds it lowers
RULES |= {rule_id: RULES[base] for rule_id, base in HIGH_RISK.items()}


def check_params(name: str, rule_id: str, params: dict, known: dict[str, tuple[Callable, frozenset]], optional: dict[str, frozenset]) -> None:
    """The parameters that the rule needs, and no other than those it may have."""
    if rule_id not in known:
        raise RuleError(f"{name}: no such rule, known: {sorted(known)}")
    needed, may = known[rule_id][1], optional.get(rule_id, frozenset())
    if not needed <= set(params) <= needed | may:
        raise RuleError(f"{name}: its parameters must be {sorted(needed)}" + (f", and may be {sorted(may)}" if may else ""))
    if not all(isinstance(v, int | float) and not isinstance(v, bool) and v > 0 for v in params.values()) or any(params[p] != int(params[p]) for p in WHOLE & set(params)):
        raise RuleError(f"{name}: every parameter is a number above 0, and a whole one where it counts days, accounts or counterparties")


def load_rules(source_system: str, path: str | None = None, known: dict[str, tuple[Callable, frozenset]] = RULES,
               optional: dict[str, frozenset] | None = None) -> list[Rule]:
    """The versions of the source. Anything that is not understood is an error: a rule that silently does not run is worse than none. `known` is what the
    file may name, `optional` the parameters that a version may leave out; the patterns of UC4 have their own."""
    with open(path or os.path.join(reference_dir(), "rules.yaml")) as handle:
        entries = yaml.safe_load(handle)["rules"]
    found: dict[tuple[str, str], Rule] = {}
    for entry in entries:
        name = f"{entry['rule_id']} version {entry['version']}"
        params = entry["params"]
        check_params(name, entry["rule_id"], params, known, optional or {})
        if entry["status"] not in STATUSES:
            raise RuleError(f"{name}: status {entry['status']!r} is not one of {STATUSES}")
        if entry["source"] != source_system:
            continue
        if (entry["rule_id"], entry["version"]) in found:
            raise RuleError(f"{name}: there twice for {source_system}")
        found[entry["rule_id"], entry["version"]] = Rule(entry["rule_id"], entry["version"], dict(params), entry.get("variant"), entry["status"] == "SHADOW")
    if not found:
        raise RuleError(f"no rule for {source_system}")
    return list(found.values())


def lookback_days(rules: list[Rule]) -> int:
    """How many days before the range the rules need."""
    return max(int(rule.params["window_days"]) for rule in rules) - 1


def _of_high_risk(hits: DataFrame, risk: DataFrame) -> DataFrame:
    """The hits on customers who were HIGH the day before, with the score in `observed_value`."""
    high = risk.where(F.col("risk_tier") == "HIGH").select("account_key", F.date_add("business_date", 1).alias("business_date"), "risk_score")
    return hits.join(high, DAY_KEY).withColumn("observed_value", F.map_concat("observed_value", F.create_map(F.lit("risk_score"), F.col("risk_score")))).drop("risk_score")


def _once(found: DataFrame) -> DataFrame:
    """Without the alerts of R5 where the rule itself, in use, raised one on the same account and day. On the alerts together, for a second run of the rule inside
    the plan of R5 made Spark run out of memory while planning, as in UC4."""
    in_use = F.collect_set(F.when(~F.col("is_shadow"), F.col("rule_id"))).over(Window.partitionBy(*DAY_KEY))
    base = F.create_map(*[F.lit(part) for pair in HIGH_RISK.items() for part in pair])[F.col("rule_id")]
    return found.withColumn("_in_use", in_use).where(base.isNull() | ~F.array_contains("_in_use", base)).drop("_in_use")


def alerts(transaction: DataFrame, first_seen: DataFrame, rules: list[Rule], first: date, last: date, risk: DataFrame | None = None) -> DataFrame:
    """The alerts of every rule from `first` to `last`, without the control columns. `transaction` must reach back `lookback_days`, and `first_seen`
    (features.account_counterparty) to the beginning. `risk` (gold.customer_risk_daily) is needed from the day before `first` when a rule is for high risk. The id follows from the rule, its version, the account and the day: running a range again gives the same alerts."""
    start = first - timedelta(days=lookback_days(rules))
    moves = ends(transaction.where(F.col("business_date").between(F.lit(start), F.lit(last))))
    seen = first_seen.where(F.col("first_date") <= F.lit(last)).select("account_key", "cpty_account_key", "direction", "first_date")
    found = None
    for rule in rules:
        hits = RULES[rule.rule_id][0](moves, seen, first, last, rule.params)
        if rule.rule_id in HIGH_RISK:
            if risk is None:
                raise RuleError(f"{rule.rule_id}: it needs the risk tiers of the customers")
            hits = _of_high_risk(hits, risk)
        threshold = F.create_map(*[part for name, value in sorted(rule.params.items()) for part in (F.lit(name), F.lit(float(value)))])
        raised = hits.select(
            F.substring(F.sha2(F.concat_ws("|", F.lit("RULE"), F.lit(rule.rule_id), F.lit(rule.version), "account_key", F.col("business_date").cast("string")), 256),
                        1, 32).alias("alert_id"),
            *DAY_KEY, F.lit("RULE").alias("detector"), F.lit(rule.rule_id).alias("rule_id"), F.lit(rule.version).alias("rule_version"),
            F.lit(rule.variant).cast("string").alias("variant"), "observed_value", threshold.alias("threshold"), "txn_ids",
            F.lit(rule.is_shadow).alias("is_shadow"))
        found = raised if found is None else found.unionByName(raised)
    return _once(found) if any(rule.rule_id in HIGH_RISK for rule in rules) else found
