"""The features of each ACH transfer of IBM (UC6, step 1 of the model that scores them): what is known at the end of its day, and nothing later.

Plain functions on DataFrames, without the control columns. Nothing here reads or writes a table, and nothing here sees a label.

The unit is the transfer and not the account or the alert. A model that only ranks alerts can never find a case that no rule points at, and 13 percent of the
cases of HI-Large (bipartite) have no shape on any account alone. ACH only: it carries the laundering of these data and is one payment of eight.

Each transfer gets itself, how long its two accounts have known each other, and for the sender and the receiver what they paid and received by ACH on the
day and on the 28 days before it. The day itself counts whole, also what came after the transfer, because the scores are made once a day, after it ended.
"""
from datetime import date, timedelta

from pyspark.sql import Column, DataFrame, Window, functions as F

from aml_processing.rules import ACH

BEFORE_DAYS = 28                            # the median length of a laundering case
SIDES, WAYS = {"from": "sender", "to": "receiver"}, ("out", "in")
TODAY = ("n", "amt", "cpty")                # transfers, money, counterparties
BEFORE = ("n", "amt", "cpty", "max", "days")      # the same, the largest transfer, and the days with one; counterparties are added up day by day


def side_columns() -> list[str]:
    """sender_out_n_today ... receiver_in_days_before."""
    return [f"{side}_{way}_{name}_{when}" for side in SIDES.values() for way in WAYS for when, names in (("today", TODAY), ("before", BEFORE)) for name in names]


def ach_transfers(transaction: DataFrame) -> DataFrame:
    return transaction.where((F.col("payment_type") == ACH) & F.col("from_account_key").isNotNull() & F.col("to_account_key").isNotNull()
                             & (F.col("from_account_key") != F.col("to_account_key")))


def _daily(transfers: DataFrame) -> DataFrame:
    """account_key, business_date and, for each way, n, amt, cpty and max of the day. One row for each account on each day with a transfer in either way."""
    def view(own: str, other: str, way: str) -> DataFrame:
        return transfers.select(F.col(f"{own}_account_key").alias("account_key"), F.col(f"{other}_account_key").alias("cpty"), "business_date", F.lit(way).alias("way"),
                                F.col("amount_base").cast("double").alias("amount"))

    def of(way: str, value: Column) -> Column:
        return F.when(F.col("way") == way, value)

    ends = view("from", "to", "out").unionByName(view("to", "from", "in"))
    return ends.groupBy("account_key", "business_date").agg(*[measure.alias(f"{way}_{name}") for way in WAYS for name, measure in (
        ("n", F.count(of(way, F.lit(1)))), ("amt", F.coalesce(F.sum(of(way, F.col("amount"))), F.lit(0.0))), ("cpty", F.countDistinct(of(way, F.col("cpty")))),
        ("max", F.coalesce(F.max(of(way, F.col("amount"))), F.lit(0.0))))])


def account_days(transfers: DataFrame) -> DataFrame:
    """account_key, business_date, and `<way>_<name>_today` and `<way>_<name>_before`. `transfers` must reach back BEFORE_DAYS before the first day that is used."""
    daily = _daily(transfers).withColumn("_day", F.datediff("business_date", F.lit("1970-01-01")))
    before = Window.partitionBy("account_key").orderBy("_day").rangeBetween(-BEFORE_DAYS, -1)
    zero = F.lit(0)
    columns = [F.col(f"{way}_{name}").alias(f"{way}_{name}_today") for way in WAYS for name in TODAY]
    for way in WAYS:
        columns += [F.coalesce(F.sum(f"{way}_{name}").over(before), zero).alias(f"{way}_{name}_before") for name in ("n", "amt", "cpty")]
        columns += [F.coalesce(F.max(f"{way}_max").over(before), zero).alias(f"{way}_max_before"),
                    F.coalesce(F.sum(F.when(F.col(f"{way}_n") > 0, 1)).over(before), zero).alias(f"{way}_days_before")]
    return daily.select("account_key", "business_date", *columns)


def ach_transfer_daily(transaction: DataFrame, first_seen: DataFrame, first: date, last: date) -> DataFrame:
    """One row for each ACH transfer from `first` to `last`. `first_seen` is features.account_counterparty: a pair has known each other since the first transfer of
    any kind between them, whichever way it went."""
    transfers = ach_transfers(transaction.where(F.col("business_date").between(F.lit(first - timedelta(days=BEFORE_DAYS)), F.lit(last))))
    wanted = transfers.where(F.col("business_date") >= F.lit(first))
    met = (first_seen.where(F.col("first_date") <= F.lit(last)).groupBy(F.col("account_key").alias("from_account_key"), F.col("cpty_account_key").alias("to_account_key"))
           .agg(F.min("first_date").alias("met")))
    found = wanted.join(met, ["from_account_key", "to_account_key"], "left")
    days = account_days(transfers).where(F.col("business_date") >= F.lit(first))
    for end, side in SIDES.items():
        named = days.select(F.col("account_key").alias(f"{end}_account_key"), "business_date", *[F.col(c).alias(f"{side}_{c}") for c in days.columns if c not in ("account_key", "business_date")])
        found = found.join(named, [f"{end}_account_key", "business_date"], "left")
    counts = [c for c in side_columns() if "_amt_" not in c and "_max_" not in c]
    return found.select(
        "txn_id", "business_date", F.col("source_partition").alias("variant"), "from_account_key", "to_account_key", F.col("amount_base").cast("double").alias("amount"),
        F.hour("txn_ts").alias("hour_of_day"), F.dayofweek("business_date").alias("day_of_week"), F.coalesce("is_cross_bank", F.lit(False)).alias("is_cross_bank"),
        F.datediff("business_date", "met").alias("pair_known_days"), *[F.col(c).cast("int" if c in counts else "double").alias(c) for c in side_columns()])
