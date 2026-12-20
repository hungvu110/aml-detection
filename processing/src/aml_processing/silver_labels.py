"""The label tables that are built once from the static bronze sets: `screening_truth`, `normal_pattern` and `laundering_pattern` (doc 03).

Plain functions from bronze DataFrames to label DataFrames, without the control columns (`silver_static.with_control` adds them). Nothing here
reads or writes a table. The label tables live in `aml_labels`, apart from silver: detection jobs have no right on them (doc 06).

The account keys are built as `silver_static` builds them, so a label joins `silver.account` on `account_key`.
"""
from pyspark.sql import DataFrame, functions as F

from aml_processing.silver_static import AMLGENTEX, IBM, _ibm_key

TYPE_UNKNOWN = "UNKNOWN"


def _amlgentex_key(df: DataFrame):
    """NULL when the bank is not known (concat_ws would skip the missing part and make up a key)."""
    return F.when(F.col("bank_id").isNotNull(), F.concat_ws("|", F.lit(AMLGENTEX), "shard_id", "bank_id", F.col("account_id").cast("string")))


def _with_bank(df: DataFrame, accounts: DataFrame) -> DataFrame:
    """The accounts of a label file know their shard and account id; the bank comes from the accounts file. A label of an account that the
    accounts file does not have keeps no key (NULL), which the gate blocks."""
    banks = accounts.select("shard_id", "account_id", "bank_id")
    return df.join(banks, ["shard_id", "account_id"], "left")


def _snake(column):
    return F.lower(F.regexp_replace(column, "-", "_"))


def _planted(column):
    """The seed tables write `no planting` as an empty text."""
    return column.isNotNull() & (F.trim(column) != "")


# --- screening_truth ------------------------------------------------------------------------------------------------------------------------

def amlgentex_screening_truth(accounts: DataFrame, names: DataFrame) -> DataFrame:
    """One row for each account whose generated name is a planted one."""
    planted = names.where(_planted(F.col("planted_entity_id")))
    joined = _with_bank(planted, accounts)
    return joined.select(
        _amlgentex_key(joined).alias("account_key"),
        "planted_entity_id",
        F.to_date("planted_snapshot_date").alias("planted_snapshot_date"),
        "perturbation_type")


def ibm_screening_truth(accounts: DataFrame, planted: DataFrame) -> DataFrame:
    """IBM plants a name on an entity, so every account of a planted entity is a row (an entity without an account has none)."""
    seed = planted.where(_planted(F.col("planted_entity_id"))).select("variant", "entity_id", "planted_entity_id", "planted_snapshot_date", "perturbation_type")
    joined = accounts.join(F.broadcast(seed), ["variant", "entity_id"], "inner")
    return joined.select(
        _ibm_key(joined).alias("account_key"),
        "planted_entity_id",
        F.to_date("planted_snapshot_date").alias("planted_snapshot_date"),
        "perturbation_type")


# --- normal_pattern (AMLGentex) -------------------------------------------------------------------------------------------------------------

def amlgentex_normal_pattern(normal_models: DataFrame, accounts: DataFrame) -> DataFrame:
    """One account inside one legitimate pattern. The id of the pattern carries the shard, as the id of a laundering case does."""
    joined = _with_bank(normal_models, accounts)
    return joined.select(
        F.concat_ws("|", "shard_id", F.col("model_id").cast("string")).alias("pattern_id"),
        _amlgentex_key(joined).alias("account_key"),
        F.col("type").alias("pattern_type"),
        F.col("is_main").cast("boolean").alias("is_main"))


# --- laundering_pattern ---------------------------------------------------------------------------------------------------------------------

def amlgentex_laundering_pattern(alert_models: DataFrame, accounts: DataFrame, tx_log: DataFrame, normal_models: DataFrame) -> DataFrame:
    """One account inside one laundering case. The days of the case are the first and the last day of its labelled transactions in `tx_log`:
    a case without one has no day (NULL), which the gate blocks. `tx_log.pattern_id` numbers the normal models first and the laundering cases
    after them, so the `model_id` of a case is its `pattern_id` less the number of normal models of the shard (checked on the data: every
    labelled transaction of a case lies between the accounts of that case)."""
    n_normal = normal_models.groupBy("shard_id").agg(F.countDistinct("model_id").alias("n_normal"))
    days = (tx_log.where((F.col("is_sar") == 1) & F.col("pattern_id").isNotNull())
            .join(n_normal, "shard_id")
            .withColumn("model_id", F.col("pattern_id") - F.col("n_normal"))
            .groupBy("shard_id", "model_id")
            .agg(F.min("ingest_date").alias("first_date"), F.max("ingest_date").alias("last_date")))
    joined = _with_bank(alert_models, accounts).join(days, ["shard_id", "model_id"], "left")
    return joined.select(
        F.concat_ws("|", "shard_id", F.col("model_id").cast("string")).alias("pattern_id"),
        _amlgentex_key(joined).alias("account_key"),
        _snake(F.col("type")).alias("pattern_type"),
        F.col("is_main").cast("boolean").alias("is_main"),
        F.col("phase").cast("int").alias("phase"),
        "first_date", "last_date")


def _bank(column):
    """`From Bank` is text with leading zeros (`010`); `bank_id` of the accounts is a number. Both become the number written as text."""
    return column.cast("bigint").cast("string")


def ibm_laundering_pattern(patterns: DataFrame) -> DataFrame:
    """One account inside one laundering case: both ends of every line of the case. IBM does not say which account leads the case or in which
    phase it acts (`is_main` and `phase` are NULL). A case is the variant and its attempt id, as the labels of the transactions name it."""
    lines = patterns.select("variant", "attempt_id", "pattern_type", F.to_date("ts").alias("day"), "from_bank", "from_account_raw", "to_bank", "to_account_raw")
    case = lines.groupBy("variant", "attempt_id").agg(
        F.min("pattern_type").alias("pattern_type"), F.min("day").alias("first_date"), F.max("day").alias("last_date"))
    ends = (lines.select("variant", "attempt_id", _bank(F.col("from_bank")).alias("bank_id"), F.col("from_account_raw").alias("account_number"))
            .union(lines.select("variant", "attempt_id", _bank(F.col("to_bank")), F.col("to_account_raw"))).distinct())
    joined = ends.join(case, ["variant", "attempt_id"])
    return joined.select(
        F.concat_ws("|", "variant", F.col("attempt_id").cast("string")).alias("pattern_id"),
        _ibm_key(joined).alias("account_key"),
        _snake(F.col("pattern_type")).alias("pattern_type"),
        F.lit(None).cast("boolean").alias("is_main"),
        F.lit(None).cast("int").alias("phase"),
        "first_date", "last_date")
