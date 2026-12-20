"""The two tables that are built from one day of the silver transactions: `account_edge_daily` (silver) and `account_label_daily` (aml_labels) (doc 03).

Plain functions from the silver `transaction` and `txn_label` of one day to DataFrames, without the control columns (`with_control` of
`silver_static.py` adds them). Nothing here reads or writes a table.
"""
from pyspark.sql import DataFrame, functions as F

MONEY = "decimal(18,4)"


def account_edge_daily(transaction: DataFrame) -> DataFrame:
    """The transfers of each pair of accounts, totalled over the day. A transfer with an end outside the system (a NULL key) has no edge; a transfer
    from an account to itself (IBM Reinvestment) is kept."""
    inside = transaction.where(F.col("from_account_key").isNotNull() & F.col("to_account_key").isNotNull())
    return (inside.groupBy("business_date", F.col("from_account_key").alias("src_account_key"), F.col("to_account_key").alias("dst_account_key"))
            .agg(F.count("*").cast("int").alias("n_tx"),
                 F.sum("amount_base").cast(MONEY).alias("amount_base_sum"),
                 F.min("txn_ts").alias("first_ts"),
                 F.max("txn_ts").alias("last_ts"),
                 F.max("is_cross_bank").alias("is_cross_bank")))


def account_label_daily(transaction: DataFrame, txn_label: DataFrame) -> DataFrame:
    """One row for each account that took part in a labelled transaction that day, as sender or receiver (so a day without a row is a day without a
    label). A transfer to itself counts once. The transaction is found by `txn_id`; an end outside the system (a NULL key) is not an account."""
    labelled = txn_label.where(F.col("is_sar")).select("txn_id", "typology")
    ends = (transaction.select("txn_id", "business_date", "from_account_key", "to_account_key")
            .join(labelled, "txn_id")
            .select("txn_id", "business_date", "typology",
                    F.explode(F.array_distinct(F.array("from_account_key", "to_account_key"))).alias("account_key"))
            .where(F.col("account_key").isNotNull()))
    return (ends.groupBy("account_key", "business_date")
            .agg(F.lit(True).alias("is_sar_day"),
                 F.sort_array(F.collect_set("typology")).alias("typologies"),
                 F.countDistinct("txn_id").cast("int").alias("n_sar_tx")))
