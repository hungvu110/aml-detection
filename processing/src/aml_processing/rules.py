"""The rules of UC3 (doc 02): silver transactions to alerts. Plain functions on DataFrames; nothing here reads or writes a table, or sees a label.

Every rule looks at the money that moves **between two accounts of the system**. A salary comes from outside and daily spending goes outside: counted
in, they would make many ordinary accounts pass their money straight on (2 430 alerts instead of 177 for R2 on AMLGentex, measured on 30 Dec 2026).

A rule is asked for a range of days, and gives at most one alert for an account on a day, on a day when something happened that belongs to the rule.
The thresholds are in reference/rules.yaml, with the reasons for them, and each source has its own: the code of a rule is the same for both. R2 has one
variant, `flow`. The variant on balances of document 02 would say the same: in AMLGentex the balance changes by exactly the amount of each transaction.

A window is a number of days on every source. IBM also knows the minute, which decides what came first on a day; in AMLGentex a whole day has one time.

R5 is a rule above with lower thresholds, for the customers of high risk only (UC1): R5_R2 and R5_R3, each with its own versions. What counts is the tier
of the day before: the tier of the day itself is made with the money of the alert.

R6 and R7 are not in document 02's first list. They came from the laundering cases of IBM that R2 and R3 cannot see: money spread to many, or gathered from
many, over a month.
"""
import os
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, timedelta
from functools import partial

import yaml
from pyspark.sql import Column, DataFrame, Window, functions as F

from aml_processing.silver_transaction import reference_dir

DAY_KEY = ["account_key", "business_date"]
STATUSES = ("ACTIVE", "SHADOW", "RETIRED")      # RETIRED: it does not run any more, and the file still says what it was
CASH = "CASH"
ACH = "ACH"
CRYPTO_EXCHANGE = "CRYPTO_EXCHANGE"
WHOLE = {"window_days", "min_new_counterparties", "min_new_senders", "warm_up_days", "min_deposits", "max_accounts", "min_middlemen", "ach_only", "new_pairs_only"}      # parameters that count something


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

def with_crypto(transaction: DataFrame, bank: DataFrame) -> DataFrame:
    """Adds `from_crypto` and `to_crypto`: the bank of that side is a crypto exchange. A bank number means something inside one variant only."""
    exchanges = bank.where(F.col("bank_category") == CRYPTO_EXCHANGE).select(F.col("variant").alias("source_partition"), "bank_id").distinct()
    for side in ("from", "to"):
        known = F.broadcast(exchanges.select("source_partition", F.col("bank_id").alias(f"{side}_bank"), F.lit(True).alias(f"_{side}")))
        transaction = transaction.join(known, ["source_partition", f"{side}_bank"], "left").withColumn(f"{side}_crypto", F.col(f"_{side}").isNotNull()).drop(f"_{side}")
    return transaction


def ends(transaction: DataFrame) -> DataFrame:
    """Two rows for each transfer between two accounts: the sender's (OUT) and the receiver's (IN). account_key, cpty_account_key, direction, txn_date,
    txn_ts, txn_id, amount, is_cash, is_ach and, when `with_crypto` was asked, own_crypto and cpty_crypto."""
    banks = "from_crypto" in transaction.columns
    between = transaction.where(F.col("from_account_key").isNotNull() & F.col("to_account_key").isNotNull()
                                & (F.col("from_account_key") != F.col("to_account_key")))

    def view(own: str, other: str, direction: str) -> DataFrame:
        crypto = [F.col(f"{own}_crypto").alias("own_crypto"), F.col(f"{other}_crypto").alias("cpty_crypto")] if banks else []
        return between.select(F.col(f"{own}_account_key").alias("account_key"), F.col(f"{other}_account_key").alias("cpty_account_key"),
                              F.lit(direction).alias("direction"), F.col("business_date").alias("txn_date"), "txn_ts", "txn_id",
                              F.col("amount_base").cast("double").alias("amount"), (F.col("payment_type") == CASH).alias("is_cash"),
                              (F.col("payment_type") == ACH).alias("is_ach"), *crypto)

    return view("from", "to", "OUT").unionByName(view("to", "from", "IN"))


def in_windows(df: DataFrame, column: str, days: int, first: date, last: date) -> DataFrame:
    """One row for each day `business_date` of the range whose window (that day and the `days - 1` before it) holds the row. Only the days of the range are made:
    one day of IBM with a window of 35 would else make 35 rows of each and throw away 34."""
    begins, ends_on = F.greatest(F.col(column), F.lit(first)), F.least(F.date_add(F.col(column), int(days) - 1), F.lit(last))
    return df.where(F.col(column).isNotNull() & (begins <= ends_on)).withColumn("business_date", F.explode(F.sequence(begins, ends_on)))


def _only(df: DataFrame, accounts: DataFrame) -> DataFrame:
    """The rows of some accounts. The rules first ask which accounts can reach the limit at all, in the whole range: a day of IBM has millions of transfers,
    and a window repeats each of them. They are few, so they are sent to the data: the other way round, the whole history of the pairs would be shuffled."""
    return df.join(F.broadcast(accounts.select("account_key")), "account_key", "left_semi")


def _of_kind(moves: DataFrame, params: dict) -> DataFrame:
    """With `ach_only`, the transfers between banks by ACH and no other. Cheques and cards are most of the payments of an ordinary account of IBM, and hide what
    passes through it."""
    return moves.where("is_ach") if params.get("ach_only") else moves


def _sum(condition: Column, value: Column) -> Column:
    return F.sum(F.when(condition, value).otherwise(F.lit(0)))


# --- the rules: (ends, first_seen, first, last, params) -> one row for each alert, with its columns `observed` and `txn_ids` ---------------------

def split_cash(moves: DataFrame, first_seen: DataFrame, first: date, last: date, params: dict) -> DataFrame:
    """R1: at least `min_deposits` cash payments to the account within the window, each a little under the limit from which cash must be reported: from
    `min_limit_share` of it up to, and without, the limit itself. In IBM cash comes from another account; no source has a deposit at a counter."""
    near = (F.col("amount") >= params["min_limit_share"] * params["report_limit"]) & (F.col("amount") < params["report_limit"])
    deposits = in_windows(moves.where((F.col("direction") == "IN") & F.col("is_cash") & near), "txn_date", params["window_days"], first, last)
    sums = deposits.groupBy(*DAY_KEY).agg(F.count("*").alias("n_deposits"), F.sum("amount").alias("amount_in"), F.max("txn_date").alias("latest"))
    hits = sums.where((F.col("n_deposits") >= params["min_deposits"]) & (F.col("latest") == F.col("business_date")))
    return _with_evidence(hits, deposits, ["n_deposits", "amount_in"])


def pass_through(moves: DataFrame, first_seen: DataFrame, first: date, last: date, params: dict) -> DataFrame:
    """R2: money comes in and at least `min_out_share` of it leaves within the window, later or at the same time (in AMLGentex a day is one time). What left
    before the first money came in does not count. The alert is on the day when the share is reached, not again on the days after it. Who sends more than
    `max_out_share` of what came in is spending money of its own, and is left out; without the parameter nobody is. With `ach_only` only ACH counts, both ways. With
    `new_pairs_only` only what is moved with a counterparty first met within as many days as the window has: rent and wages come from and go to the same accounts again and again."""
    moves = _of_kind(moves, params)
    if params.get("new_pairs_only"):
        met = first_seen.groupBy("account_key", "cpty_account_key").agg(F.min("first_date").alias("met"))
        moves = moves.join(met, ["account_key", "cpty_account_key"]).where(F.datediff("txn_date", "met") < int(params["window_days"])).drop("met")
    inn, out = F.col("direction") == "IN", F.col("direction") == "OUT"
    able = (moves.groupBy("account_key").agg(_sum(inn, F.col("amount")).alias("amount_in"), _sum(out, F.col("amount")).alias("amount_out"))
            .where((F.col("amount_in") >= params["min_amount_in"]) & (F.col("amount_out") >= params["min_amount_in"] * params["min_out_share"])))
    windows = in_windows(_only(moves, able), "txn_date", params["window_days"], first, last)
    windows = windows.withColumn("first_in", F.min(F.when(inn, F.col("txn_ts"))).over(Window.partitionBy(*DAY_KEY))).where(F.col("txn_ts") >= F.col("first_in"))
    sums = windows.groupBy(*DAY_KEY).agg(_sum(inn, F.col("amount")).alias("amount_in"), _sum(out, F.col("amount")).alias("amount_out"),
                                         _sum(out & (F.col("txn_date") == F.col("business_date")), F.col("amount")).alias("out_today"))
    enough = F.col("amount_in") * params["min_out_share"]
    hits = sums.where((F.col("amount_in") >= params["min_amount_in"]) & (F.col("amount_out") >= enough) & (F.col("amount_out") - F.col("out_today") < enough))
    if "max_out_share" in params:
        hits = hits.where(F.col("amount_out") <= F.col("amount_in") * params["max_out_share"])
    hits = hits.withColumn("out_share", F.col("amount_out") / F.col("amount_in"))
    return _with_evidence(hits, windows, ["amount_in", "amount_out", "out_share"])


def new_counterparties(moves: DataFrame, first_seen: DataFrame, first: date, last: date, params: dict) -> DataFrame:
    """R3: the account sends to, or receives from, at least `min_new_counterparties` accounts it never dealt with before, within the window. An account
    that paid it before is not new when it is paid back, so the first day is that of the two directions together. `min_new_senders` is another limit for
    receiving: many new payers are the ordinary day of a shop. No alert on the first `warm_up_days` of a source partition, when everybody is new. With
    `ach_only` a new counterparty counts when one of the transfers of its first day was by ACH."""
    moves = _of_kind(moves, params)
    inn, one = F.col("direction") == "IN", F.lit(1)
    least_out = params["min_new_counterparties"]
    least_in = params.get("min_new_senders", least_out)
    start = first - timedelta(days=int(params["window_days"]) - 1)
    able = (first_seen.where(F.col("first_date") >= F.lit(start)).groupBy("account_key").agg(_sum(inn, one).alias("n_in"), _sum(~inn, one).alias("n_out"))
            .where((F.col("n_in") >= least_in) | (F.col("n_out") >= least_out)))
    met = (_only(first_seen, able).withColumn("met", F.min("first_date").over(Window.partitionBy("account_key", "cpty_account_key")))
           .where((F.col("first_date") == F.col("met")) & (F.col("first_date") >= F.lit(start))))
    if params.get("ach_only"):
        met = met.join(moves.select("account_key", "cpty_account_key", "direction", F.col("txn_date").alias("first_date")), ["account_key", "cpty_account_key", "direction", "first_date"], "left_semi")
    windows = in_windows(met.drop("met"), "first_date", params["window_days"], first, last)
    counts = windows.groupBy(*DAY_KEY).agg(_sum(inn, one).alias("n_new_in"), _sum(~inn, one).alias("n_new_out"),
                                           _sum(F.col("first_date") == F.col("business_date"), one).alias("n_today"))
    hits = counts.where(((F.col("n_new_in") >= least_in) | (F.col("n_new_out") >= least_out)) & (F.col("n_today") > 0))
    if "warm_up_days" in params:
        hits = _after_warm_up(hits, first_seen, int(params["warm_up_days"]))
    # the evidence is the transfers with those counterparties, in the direction that has enough of them
    enough = (inn & (F.col("n_new_in") >= least_in)) | (~inn & (F.col("n_new_out") >= least_out))
    pairs = windows.join(hits.select(*DAY_KEY, "n_new_in", "n_new_out"), DAY_KEY).where(enough)
    transfers = pairs.join(moves, ["account_key", "cpty_account_key", "direction"]).where(F.col("txn_date").between(F.col("first_date"), F.col("business_date")))
    return _with_evidence(hits, transfers, ["n_new_in", "n_new_out"])


def _after_warm_up(hits: DataFrame, first_seen: DataFrame, days: int) -> DataFrame:
    """Without the first days of each source partition: a variant of IBM, a shard of AMLGentex. It is the second part of an account key."""
    partition = F.split("account_key", r"\|")[1].alias("partition")
    begins = first_seen.groupBy(partition).agg(F.min("first_date").alias("begins"))
    return hits.withColumn("partition", partition).join(F.broadcast(begins), "partition").where(F.datediff("business_date", "begins") >= days).drop("partition", "begins")


def slow_fan(moves: DataFrame, first_seen: DataFrame, first: date, last: date, params: dict, direction: str) -> DataFrame:
    """R6 (`OUT`) and R7 (`IN`): over weeks the account pays, or is paid by, at least `min_new_counterparties` accounts that it first met within the window, each
    with a transfer of `min_amount` or more. R3 wants them within days, and half of the fan-outs and fan-ins of IBM take a month. The size of each transfer keeps
    the ordinary accounts out: they meet new people all the time, for small sums. One alert, on the day when the number is reached: again only when it was below the
    number on the day before. That day has a window of its own, so these rules look back one day further than the others (`lookback_days`)."""
    least, days = params["min_new_counterparties"], int(params["window_days"])
    large = _of_kind(moves, params).where((F.col("direction") == direction) & (F.col("amount") >= params["min_amount"]))
    able = large.groupBy("account_key").agg(F.countDistinct("cpty_account_key").alias("n")).where(F.col("n") >= least)
    met = _only(first_seen, able).groupBy("account_key", "cpty_account_key").agg(F.min("first_date").alias("met"))      # the two directions are one acquaintance
    young = _only(large, able).join(met, ["account_key", "cpty_account_key"])
    windows = in_windows(young, "txn_date", days, first - timedelta(days=1), last).where(F.datediff("business_date", "met") < days)
    enough = windows.groupBy(*DAY_KEY).agg(F.countDistinct("cpty_account_key").alias("n_new")).where(F.col("n_new") >= least)
    day_before = enough.select("account_key", F.date_add("business_date", 1).alias("business_date"))
    hits = enough.join(day_before, DAY_KEY, "left_anti").where(F.col("business_date") >= F.lit(first))
    return _with_evidence(hits, windows, ["n_new"])


def crypto_exposure(moves: DataFrame, first_seen: DataFrame, first: date, last: date, params: dict) -> DataFrame:
    """R4: at least `min_amount` sent to and received from accounts at crypto exchanges within the window, by an account that is not at one itself. Document
    02 also wants the banks of countries on the FATF lists: no bank of IBM is in one that was listed in these months, so there is nothing to look for."""
    inn = F.col("direction") == "IN"
    windows = in_windows(moves.where(F.col("cpty_crypto") & ~F.col("own_crypto")), "txn_date", params["window_days"], first, last)
    sums = windows.groupBy(*DAY_KEY).agg(_sum(inn, F.col("amount")).alias("amount_in"), _sum(~inn, F.col("amount")).alias("amount_out"),
                                         F.count("*").alias("n_transfers"), F.max("txn_date").alias("latest"))
    hits = sums.where((F.col("amount_in") + F.col("amount_out") >= params["min_amount"]) & (F.col("latest") == F.col("business_date")))
    return _with_evidence(hits, windows, ["amount_in", "amount_out", "n_transfers"])


def _with_evidence(hits: DataFrame, transfers: DataFrame, observed: list[str]) -> DataFrame:
    """A hit without a transaction keeps an empty list: the gate then refuses the run, instead of an alert that disappears without a word."""
    txn_ids = transfers.join(hits.select(*DAY_KEY), DAY_KEY, "left_semi").groupBy(*DAY_KEY).agg(F.sort_array(F.collect_set("txn_id")).alias("txn_ids"))
    values = F.create_map(*[part for name in observed for part in (F.lit(name), F.col(name).cast("double"))])
    return hits.join(txn_ids, DAY_KEY, "left").select(*DAY_KEY, values.alias("observed_value"),
                                                      F.coalesce("txn_ids", F.array().cast("array<string>")).alias("txn_ids"))


# rule -> (function, its parameters)
RULES: dict[str, tuple[Callable, frozenset]] = {
    "R1": (split_cash, frozenset({"window_days", "min_deposits", "report_limit", "min_limit_share"})),
    "R2": (pass_through, frozenset({"window_days", "min_amount_in", "min_out_share"})),
    "R3": (new_counterparties, frozenset({"window_days", "min_new_counterparties"})),
    "R4": (crypto_exposure, frozenset({"window_days", "min_amount"})),
    "R6": (partial(slow_fan, direction="OUT"), frozenset({"window_days", "min_new_counterparties", "min_amount"})),
    "R7": (partial(slow_fan, direction="IN"), frozenset({"window_days", "min_new_counterparties", "min_amount"})),
}
OPTIONAL = {"R2": frozenset({"max_out_share", "ach_only", "new_pairs_only"}), "R3": frozenset({"min_new_senders", "warm_up_days", "ach_only"}),
            "R6": frozenset({"ach_only"}), "R7": frozenset({"ach_only"})}
HIGH_RISK = {"R5_R2": "R2", "R5_R3": "R3"}            # R5 -> the rule whose thresholds it lowers
RULES |= {rule_id: RULES[base] for rule_id, base in HIGH_RISK.items()}
OPTIONAL |= {rule_id: OPTIONAL[base] for rule_id, base in HIGH_RISK.items()}
NEEDS_BANKS = {"R4"}
NEEDS_THE_DAY_BEFORE = {"R6", "R7"}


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
               optional: dict[str, frozenset] = OPTIONAL) -> list[Rule]:
    """The versions of the source. Anything that is not understood is an error: a rule that silently does not run is worse than none. `known` is what the
    file may name, `optional` the parameters that a version may leave out; the patterns of UC4 have their own."""
    with open(path or os.path.join(reference_dir(), "rules.yaml")) as handle:
        entries = yaml.safe_load(handle)["rules"]
    found: dict[tuple[str, str], Rule] = {}
    seen: set[tuple[str, str]] = set()          # also the retired ones: an id must never mean two sets of thresholds
    for entry in entries:
        name = f"{entry['rule_id']} version {entry['version']}"
        params = entry["params"]
        check_params(name, entry["rule_id"], params, known, optional)
        if entry["status"] not in STATUSES:
            raise RuleError(f"{name}: status {entry['status']!r} is not one of {STATUSES}")
        if entry["source"] != source_system:
            continue
        if (entry["rule_id"], entry["version"]) in seen:
            raise RuleError(f"{name}: there twice for {source_system}")
        seen.add((entry["rule_id"], entry["version"]))
        if entry["status"] == "RETIRED":
            continue
        found[entry["rule_id"], entry["version"]] = Rule(entry["rule_id"], entry["version"], dict(params), entry.get("variant"), entry["status"] == "SHADOW")
    if not found:
        raise RuleError(f"no rule for {source_system}")
    return list(found.values())


def lookback_days(rules: list[Rule]) -> int:
    """How many days before the range the rules need."""
    return max(int(rule.params["window_days"]) + (rule.rule_id in NEEDS_THE_DAY_BEFORE) for rule in rules) - 1


def _of_high_risk(hits: DataFrame, risk: DataFrame) -> DataFrame:
    """The hits on customers who were HIGH the day before, with the score in `observed_value`."""
    high = risk.where(F.col("risk_tier") == "HIGH").select("account_key", F.date_add("business_date", 1).alias("business_date"), "risk_score")
    return hits.join(high, DAY_KEY).withColumn("observed_value", F.map_concat("observed_value", F.create_map(F.lit("risk_score"), F.col("risk_score")))).drop("risk_score")


def _once(found: DataFrame) -> DataFrame:
    """Without the alerts of R5 where the rule itself, in use, raised one on the same account and day. On the alerts together: running the rule
    a second time inside R5 would make the one plan that holds all the rules much larger."""
    in_use = F.collect_set(F.when(~F.col("is_shadow"), F.col("rule_id"))).over(Window.partitionBy(*DAY_KEY))
    base = F.create_map(*[F.lit(part) for pair in HIGH_RISK.items() for part in pair])[F.col("rule_id")]
    return found.withColumn("_in_use", in_use).where(base.isNull() | ~F.array_contains("_in_use", base)).drop("_in_use")


def alerts(transaction: DataFrame, first_seen: DataFrame, rules: list[Rule], first: date, last: date, risk: DataFrame | None = None,
           bank: DataFrame | None = None, only: Callable[[DataFrame], DataFrame] | None = None) -> DataFrame:
    """The alerts of every rule from `first` to `last`, without the control columns. `transaction` must reach back `lookback_days`, and `first_seen`
    (features.account_counterparty) to the beginning. `risk` (gold.customer_risk_daily) is needed from the day before `first` when a rule is for
    high risk, and `bank` (silver.bank) for R4. `only` keeps the rows of some accounts, for a test on a part of them: each rule looks at one account at a time. The id follows from the rule, its version, the account and the day: running a range again gives the same alerts."""
    if bank is None and any(rule.rule_id in NEEDS_BANKS for rule in rules):
        raise RuleError("R4: it needs the banks of the source")
    start = first - timedelta(days=lookback_days(rules))
    transaction = transaction.where(F.col("business_date").between(F.lit(start), F.lit(last)))
    moves = ends(transaction if bank is None else with_crypto(transaction, bank))
    seen = first_seen.where(F.col("first_date") <= F.lit(last)).select("account_key", "cpty_account_key", "direction", "first_date")
    if only is not None:
        moves, seen = only(moves), only(seen)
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
