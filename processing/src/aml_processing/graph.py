"""The graph patterns of UC4 (doc 02): the transfers between accounts to cycles and scatter-gathers. Plain functions on DataFrames; nothing here reads or
writes a table, or sees a label.

CYCLE           the money goes through 3 to `max_accounts` accounts and is back where it started.
SCATTER_GATHER  one account pays several others, and at least `min_middlemen` of them pay the same account.

Both follow the order of time: an account can only pass on what it already received. Where a source knows the day and not the hour, two transfers of one day
can be in either order. A pattern belongs to the day of its last transfer, and all of it lies within `window_days`.

The amounts are in the evidence, and no condition unless a version of CYCLE says so with `min_returned_share`: what comes back is at least that share of what was
sent, and not more than it. Document 02 wants the amounts to fall along a cycle; on AMLGentex that leaves 22 of the 99 cycles. The thresholds are in reference/graph_patterns.yaml, with the measurements.

A circle that closes again on a later day is another hit, because new money came back. On AMLGentex the 99 hits are 98 circles.

Two limits, for the day IBM joins, which has hours and accounts with many thousand counterparties:
- An edge knows its first and its last time only, so between them a transfer is assumed: a path within one day can be found that no transfer fits.
- The joins are on whole windows of the edges, which is fine for 300 edges a day and would need a cap there.
"""
import os
from collections.abc import Callable
from datetime import date

from pyspark.sql import Column, DataFrame, Window, functions as F

from aml_processing.rules import Rule, RuleError, load_rules
from aml_processing.silver_transaction import reference_dir

LEAST_MIDDLEMEN = 2                         # with one there is nothing that spreads
LEAST_ACCOUNTS, MOST_ACCOUNTS = 3, 5        # of a cycle. Each account more is one more join, and the number of paths grows with it (doc 02)


def _leg() -> Column:
    """One edge as a value."""
    return F.struct(F.col("src_account_key").alias("src"), F.col("dst_account_key").alias("dst"), F.col("business_date").alias("day"),
                    F.col("amount_base_sum").alias("amount"))


# --- the patterns: (edges, first, last, params) -> one row for each hit: account_key, end_key, account_keys, legs, first_day, business_date ---

def cycles(edges: DataFrame, first: date, last: date, params: dict) -> DataFrame:
    """One join for each transfer, on one frame that holds the open paths and the closed ones. A union of the cycles of each length would compute the short
    paths again for every length, and Spark would spend minutes on the plan."""
    days, most = int(params["window_days"]), int(params["max_accounts"])
    steps = edges.select(F.col("src_account_key").alias("payer"), F.col("dst_account_key").alias("to"), F.col("business_date").alias("to_day"),
                         F.col("first_ts").alias("to_first"), F.col("last_ts").alias("to_last"), _leg().alias("leg"))
    # `at` is where the money is, null once it is back. `since`: the earliest moment at which it can be there. `business_date`: the day it came back
    paths = edges.select(F.col("src_account_key").alias("account_key"), F.array("src_account_key", "dst_account_key").alias("account_keys"),
                         F.array(_leg()).alias("legs"), F.col("business_date").alias("first_day"), F.col("first_ts").alias("since"),
                         F.col("dst_account_key").alias("at"), F.lit(None).cast("date").alias("business_date"))
    back, on = F.col("to") == F.col("account_key"), ~F.array_contains("account_keys", F.col("to"))
    for transfers in range(2, most + 1):
        goes = on if transfers < LEAST_ACCOUNTS else back if transfers == most else back | on
        in_time = (F.col("to_last") >= F.col("since")) & (F.col("to_day") < F.date_add("first_day", days))
        paths = (paths.join(steps, (F.col("at") == F.col("payer")) & in_time & goes, "left")
                 .where(F.col("to").isNotNull() | F.col("business_date").isNotNull())            # an open path that goes nowhere ends here
                 .select("account_key", F.when(on, F.concat("account_keys", F.array("to"))).otherwise(F.col("account_keys")).alias("account_keys"),
                         F.when(F.col("to").isNotNull(), F.concat("legs", F.array("leg"))).otherwise(F.col("legs")).alias("legs"), "first_day",
                         F.greatest("since", "to_first").alias("since"), F.when(on, F.col("to")).alias("at"),
                         F.coalesce("business_date", F.when(back, F.col("to_day"))).alias("business_date")))
    closed = paths.where(F.col("business_date").between(F.lit(first), F.lit(last)))
    if "min_returned_share" in params:
        returned = F.element_at("legs", -1)["amount"] / F.element_at("legs", 1)["amount"]
        closed = closed.where(returned.between(params["min_returned_share"], 1))
    return _one_for_each_circle(closed.select("account_key", F.col("account_key").alias("end_key"), "account_keys", "legs", "first_day", "business_date"))


def _one_for_each_circle(closed: DataFrame) -> DataFrame:
    """The same accounts in the same order, closed on the same day, are one hit, wherever it is said to start and however often two of them paid each other. Kept:
    the latest money, and when all of it moved on one day the start that sent the most, because every step keeps a part."""
    start = F.expr("CAST(array_position(account_keys, array_min(account_keys)) AS INT)")
    circle = F.concat(F.slice("account_keys", start, F.size("account_keys")), F.slice("account_keys", F.lit(1), start - 1))
    best = Window.partitionBy("circle", "business_date").orderBy(F.desc("first_day"), F.desc(F.col("legs")[0]["amount"]), "account_key", "legs")
    return closed.withColumn("circle", circle).withColumn("best", F.row_number().over(best)).where("best = 1").drop("circle", "best")


def scatter_gathers(edges: DataFrame, first: date, last: date, params: dict) -> DataFrame:
    """A hit is on the day when the number of middlemen is reached, not again on the days after it."""
    days = int(params["window_days"])
    out = edges.select(F.col("src_account_key").alias("account_key"), F.col("dst_account_key").alias("middleman"), F.col("business_date").alias("out_day"),
                       F.col("first_ts").alias("out_first"), _leg().alias("out_leg"))
    inn = edges.select(F.col("src_account_key").alias("middleman"), F.col("dst_account_key").alias("end_key"), F.col("business_date").alias("in_day"),
                       F.col("last_ts").alias("in_last"), _leg().alias("in_leg"))
    passed = out.join(inn, "middleman").where((F.col("in_last") >= F.col("out_first")) & (F.col("in_day") < F.date_add("out_day", days))
                                              & (F.col("account_key") != F.col("end_key")))
    # one row for each day whose window holds both transfers
    windows = passed.withColumn("business_date", F.explode(F.sequence("in_day", F.date_add("out_day", days - 1)))).where(
        F.col("business_date").between(F.lit(first), F.lit(last)))
    found = windows.groupBy("account_key", "end_key", "business_date").agg(
        F.sort_array(F.collect_set("middleman")).alias("middlemen"), F.min("out_day").alias("first_day"),
        F.countDistinct(F.when(F.col("in_day") < F.col("business_date"), F.col("middleman"))).alias("n_before"),
        F.array_union(F.collect_set("out_leg"), F.collect_set("in_leg")).alias("legs"))
    least = int(params["min_middlemen"])
    return found.where((F.size("middlemen") >= least) & (F.col("n_before") < least)).select(
        "account_key", "end_key", F.concat(F.array("account_key"), "middlemen", F.array("end_key")).alias("account_keys"), "legs", "first_day", "business_date")


# pattern -> (function, its parameters)
PATTERNS: dict[str, tuple[Callable, frozenset]] = {
    "CYCLE": (cycles, frozenset({"window_days", "max_accounts"})),
    "SCATTER_GATHER": (scatter_gathers, frozenset({"window_days", "min_middlemen"})),
}

OPTIONAL = {"CYCLE": frozenset({"min_returned_share"})}


def check_limits(name: str, params: dict) -> None:
    if not LEAST_ACCOUNTS <= params.get("max_accounts", LEAST_ACCOUNTS) <= MOST_ACCOUNTS:
        raise RuleError(f"{name}: max_accounts must be from {LEAST_ACCOUNTS} to {MOST_ACCOUNTS}")
    if params.get("min_middlemen", LEAST_MIDDLEMEN) < LEAST_MIDDLEMEN:
        raise RuleError(f"{name}: min_middlemen must be at least {LEAST_MIDDLEMEN}")
    if params.get("min_returned_share", 1) > 1:
        raise RuleError(f"{name}: min_returned_share is a share, at most 1")


def load_patterns(source_system: str, path: str | None = None) -> list[Rule]:
    """The versions of the source, as strict as the rules of UC3."""
    patterns = load_rules(source_system, path or os.path.join(reference_dir(), "graph_patterns.yaml"), known=PATTERNS, optional=OPTIONAL)
    for pattern in patterns:
        check_limits(f"{pattern.rule_id} version {pattern.version}", pattern.params)
    return patterns


def found(transaction: DataFrame, edges: DataFrame, patterns: list[Rule], first: date, last: date) -> DataFrame:
    """The hits of every pattern from `first` to `last`, without the control columns, and with `threshold` for the alerts. `edges` (silver.account_edge_daily)
    must reach back `rules.lookback_days`. The id follows from the pattern, its version, the accounts and the day: running a range again gives the same hits."""
    between = edges.where(F.col("src_account_key") != F.col("dst_account_key"))
    hits = threshold = None
    for pattern in patterns:
        one = PATTERNS[pattern.rule_id][0](between, first, last, pattern.params).select(
            F.substring(F.sha2(F.concat_ws("|", F.lit("GRAPH"), F.lit(pattern.rule_id), F.lit(pattern.version), "account_keys",
                                           F.col("business_date").cast("string")), 256), 1, 32).alias("hit_id"),
            "business_date", F.lit(pattern.rule_id).alias("pattern_type"), F.lit(pattern.version).alias("pattern_version"), "account_key", "end_key",
            "account_keys", "first_day", F.lit(pattern.is_shadow).alias("is_shadow"), "legs")
        hits = one if hits is None else hits.unionByName(one)
        values = F.create_map(*[part for name, value in sorted(pattern.params.items()) for part in (F.lit(name), F.lit(float(value)))])
        this = (F.col("pattern_type") == pattern.rule_id) & (F.col("pattern_version") == pattern.version)
        threshold = F.when(this, values) if threshold is None else threshold.when(this, values)
    return _with_transactions(hits, transaction).withColumn("threshold", threshold).drop("end_key")


def _with_transactions(hits: DataFrame, transaction: DataFrame) -> DataFrame:
    """The transactions of the edges of each hit. A hit that misses those of even one edge has no `txn_ids`: the gate then refuses the run, instead of a hit
    that disappears, or that shows only a part of the money, without a word."""
    hit = [name for name in hits.columns if name != "legs"]
    legs = hits.select(*hit, F.explode("legs").alias("leg")).select(*hit, F.col("leg.src").alias("src"), F.col("leg.dst").alias("dst"), F.col("leg.day").alias("day"))
    moves = transaction.select(F.col("from_account_key").alias("src"), F.col("to_account_key").alias("dst"), F.col("business_date").alias("day"),
                               "txn_id", "amount_base")
    return legs.join(moves, ["src", "dst", "day"], "left").groupBy(*hit).agg(
        F.when(F.count(F.when(F.col("txn_id").isNull(), 1)) == 0, F.sort_array(F.collect_set("txn_id"))).alias("txn_ids"),
        F.sum(F.when(F.col("src") == F.col("account_key"), F.col("amount_base"))).cast("decimal(18,4)").alias("amount_sent"),
        F.sum(F.when(F.col("dst") == F.col("end_key"), F.col("amount_base"))).cast("decimal(18,4)").alias("amount_arrived"))


def alerts(hits: DataFrame) -> DataFrame:
    """One alert for each hit, on the account the money started from. It has the id of its hit, where all the accounts are."""
    observed = {"n_accounts": F.size("account_keys"), "n_days": F.datediff("business_date", "first_day") + 1, "amount_sent": F.col("amount_sent"),
                "amount_arrived": F.col("amount_arrived")}
    return hits.select(
        F.col("hit_id").alias("alert_id"), "business_date", "account_key", F.lit("GRAPH").alias("detector"), F.col("pattern_type").alias("rule_id"),
        F.col("pattern_version").alias("rule_version"), F.lit(None).cast("string").alias("variant"),
        F.create_map(*[part for name, value in observed.items() for part in (F.lit(name), value.cast("double"))]).alias("observed_value"),
        "threshold", "txn_ids", "is_shadow")
