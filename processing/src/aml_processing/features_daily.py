"""The daily features of phase A (doc 03 `features`): the first-seen table `account_counterparty` and `account_daily_agg`.

Plain functions from one day of the silver `transaction` and `account_edge_daily` (and the state before the day) to DataFrames, without the control
columns (`with_control` of `silver_static.py` adds them). Nothing here reads or writes a table, and nothing here sees a label.

Decided on 23 Dec 2026: the pairs of accounts of one day come from `silver.account_edge_daily` turned into an OUT row (the sender's view) and an IN
row (the receiver's view) when read, instead of a stored `account_counterparty_daily` (twice the rows of the edges, and no transaction times).
A transfer to itself and a transfer with an end outside the system count in the money totals (n_*, amt_*) but not as a counterparty.
Also decided on 23 Dec 2026: `account_counterparty` only records the day a pair was first seen, one partition per `first_date`, written once and
never updated. A daily MERGE of totals would rewrite most of the table every day (the pairs of a day sit in every file), several GB for IBM.
"""
from datetime import date

from pyspark.sql import Column, DataFrame, functions as F

MONEY = "decimal(18,4)"
KEY = ["account_key", "cpty_account_key", "direction"]
DAY_KEY = ["account_key", "business_date"]


def directed_pairs(edge_daily: DataFrame) -> DataFrame:
    """account_key, cpty_account_key, direction (OUT: the account sent, IN: it received), business_date, n_tx, amt_base. A transfer to itself has none."""
    between = edge_daily.where(F.col("src_account_key") != F.col("dst_account_key"))

    def view(account: str, counterparty: str, direction: str) -> DataFrame:
        return between.select(F.col(account).alias("account_key"), F.col(counterparty).alias("cpty_account_key"), F.lit(direction).alias("direction"),
                              "business_date", F.col("n_tx").cast("int").alias("n_tx"), F.col("amount_base_sum").cast(MONEY).alias("amt_base"))

    return view("src_account_key", "dst_account_key", "OUT").unionByName(view("dst_account_key", "src_account_key", "IN"))


def known_before(first_seen: DataFrame, day: date) -> DataFrame:
    """The pairs seen before the day. The day's own partition is left out, so running the day again finds the same new pairs."""
    return first_seen.where(F.col("first_date") < F.lit(day).cast("date")).select(*KEY)


def with_is_new(pairs: DataFrame, known: DataFrame) -> DataFrame:
    """`is_new`: the pair is not among the pairs seen before the day (`known_before`)."""
    return pairs.join(known.withColumn("_known", F.lit(True)), KEY, "left").withColumn("is_new", F.col("_known").isNull()).drop("_known")


def new_pairs(flagged_pairs: DataFrame, day: date) -> DataFrame:
    """The rows of the day's partition of `account_counterparty`: the pairs first seen on the day."""
    return flagged_pairs.where(F.col("is_new")).select(*KEY, F.lit(day).cast("date").alias("first_date"))


def _count(condition: Column) -> Column:
    return F.sum(F.when(condition, 1).otherwise(0)).cast("int")


def _money(condition: Column) -> Column:
    return F.coalesce(F.sum(F.when(condition, F.col("amount_base"))), F.lit(0)).cast(MONEY)


def account_daily_agg(transaction: DataFrame, flagged_pairs: DataFrame) -> DataFrame:
    """One row for each account that sent or received money on the day. `flagged_pairs` is `with_is_new(directed_pairs(...), known_before(...))`."""
    def side(account: str, direction: str) -> DataFrame:
        return transaction.where(F.col(account).isNotNull()).select(
            F.col(account).alias("account_key"), "business_date", F.lit(direction).alias("direction"), "amount_base",
            F.coalesce(F.col("payment_type") == "CASH", F.lit(False)).alias("is_cash"), F.coalesce(F.col("is_cross_bank"), F.lit(False)).alias("is_cross"))

    ends = side("to_account_key", "IN").unionByName(side("from_account_key", "OUT"))
    inn, out = F.col("direction") == "IN", F.col("direction") == "OUT"
    cash, cross = F.col("is_cash"), F.col("is_cross")
    totals = ends.groupBy(*DAY_KEY).agg(
        _count(inn).alias("n_in"), _count(out).alias("n_out"), _money(inn).alias("amt_in"), _money(out).alias("amt_out"),
        _count(inn & cash).alias("n_cash_in"), _count(out & cash).alias("n_cash_out"), _money(inn & cash).alias("amt_cash_in"),
        _money(out & cash).alias("amt_cash_out"), _count(inn & cross).alias("n_cross_bank_in"), _count(out & cross).alias("n_cross_bank_out"))
    new = F.col("is_new")
    counterparties = flagged_pairs.groupBy(*DAY_KEY).agg(
        _count(inn).alias("n_cpty_in"), _count(out).alias("n_cpty_out"), _count(inn & new).alias("n_new_cpty_in"), _count(out & new).alias("n_new_cpty_out"))
    counts = ["n_cpty_in", "n_cpty_out", "n_new_cpty_in", "n_new_cpty_out"]
    joined = totals.join(counterparties, DAY_KEY, "left")
    return joined.select(*[c for c in joined.columns if c not in counts], *[F.coalesce(F.col(c), F.lit(0)).cast("int").alias(c) for c in counts])
