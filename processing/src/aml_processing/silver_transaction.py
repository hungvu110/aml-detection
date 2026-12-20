"""The silver tables that are built from one day of the transaction files: `transaction`, `transaction_ext` and, in `aml_labels`, `txn_label` (doc 03).

Plain functions from bronze DataFrames to DataFrames, without the control columns (`with_control` of `silver_static.py` adds them). Nothing here
reads or writes a table. The three tables of a day come from one frame that carries the `txn_id`, so that they always agree on which row is which.

Silver `transaction` holds no label. The label of a row (`is_sar`, the case and the typology) goes only to `txn_label`.
"""
import os

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from aml_processing.silver_static import AMLGENTEX, IBM, NO_SHARD

MONEY = "decimal(18,4)"
AMLGENTEX_CURRENCY = "US Dollar"  # the generator has one currency and does not name it; this is the name IBM uses for it
UNKNOWN = "UNKNOWN"

# What identifies a transaction in a file (everything the file says except the label). Two lines can be identical; the occurrence number tells
# them apart, and the label columns only put them in a fixed order, so that the same file always gives the same ids.
AMLGENTEX_IDENTITY = ["shard_id", "step", "type", "amount", "name_orig", "name_dest", "bank_orig", "bank_dest", "days_in_bank_orig", "days_in_bank_dest",
                      "phone_changes_orig", "phone_changes_dest", "oldbalance_orig", "newbalance_orig", "oldbalance_dest", "newbalance_dest"]
AMLGENTEX_ORDER = ["is_sar", "pattern_id", "model_type"]
IBM_IDENTITY = ["variant", "ts", "from_bank", "from_account_raw", "to_bank", "to_account_raw", "amount_received", "receiving_currency", "amount_paid",
                "payment_currency", "payment_format"]
IBM_ORDER = ["is_laundering"]
# the columns that a pattern line and a transaction line share
IBM_PATTERN_KEY = IBM_IDENTITY


def reference_dir() -> str:
    return os.environ.get("AML_REFERENCE_DIR", "/opt/aml/reference")


def load_rates(spark: SparkSession, path: str | None = None) -> DataFrame:
    """(currency, valid_from, valid_to, usd_per_unit): a rate holds from `valid_from` until the next one of its currency (the last one has no end)."""
    raw = spark.read.option("header", True).csv(path or os.path.join(reference_dir(), "fx_rate.csv"))
    rates = raw.select("currency", F.col("valid_from").cast("date").alias("valid_from"), F.col("usd_per_unit").cast("double").alias("usd_per_unit"))
    ahead = Window.partitionBy("currency").orderBy("valid_from")
    return rates.withColumn("valid_to", F.lead("valid_from").over(ahead)).select("currency", "valid_from", "valid_to", "usd_per_unit")


def with_amount_base(df: DataFrame, rates: DataFrame) -> DataFrame:
    """Adds `usd_per_unit`; it is NULL for a currency or a day without a rate, and the gate then closes (`amount_base` is required)."""
    on = ((df["currency"] == rates["currency"]) & (df["business_date"] >= rates["valid_from"])
          & (rates["valid_to"].isNull() | (df["business_date"] < rates["valid_to"])))
    return df.join(F.broadcast(rates), on, "left").drop(rates["currency"]).drop("valid_from", "valid_to")


def snake_upper(column) -> "F.Column":
    return F.upper(F.regexp_replace(F.trim(column), r"[\s-]+", "_"))


def payment_type(raw) -> "F.Column":
    """The normalised category: the words of the source in capitals joined by `_`. AMLGentex writes the opening balance as `INITALBALANCE`."""
    return F.when(F.upper(raw) == "INITALBALANCE", F.lit("OPENING_BALANCE")).otherwise(snake_upper(raw))


def with_txn_id(df: DataFrame, identity: list[str], order: list[str]) -> DataFrame:
    """`txn_id`: the first 32 characters of the SHA-256 of the identity columns and of the occurrence number of the line among identical lines."""
    text = [F.coalesce(F.col(c).cast("string"), F.lit("")) for c in identity]
    occurrence = F.row_number().over(Window.partitionBy(*identity).orderBy(*[F.col(c) for c in order]))
    return df.withColumn("txn_id", F.substring(F.sha2(F.concat_ws("|", *text, occurrence.cast("string")), 256), 1, 32))


# --- AMLGentex ------------------------------------------------------------------------------------------------------------------------------

def amlgentex_base(tx: DataFrame) -> DataFrame:
    """One day of `tx_log` with its `txn_id`. A negative account id is a party outside the system: -2 the source of an income or of the opening
    balance, -1 the place where money is spent."""
    return with_txn_id(tx, AMLGENTEX_IDENTITY, AMLGENTEX_ORDER)


def _agx_key(account, bank):
    return F.when(account >= 0, F.concat_ws("|", F.lit(AMLGENTEX), "shard_id", bank, account.cast("string")))


def amlgentex_transaction(base: DataFrame, rates: DataFrame) -> DataFrame:
    sender, receiver = F.col("name_orig"), F.col("name_dest")
    typed = base.select(
        "txn_id",
        F.col("ingest_date").alias("business_date"),
        F.col("ingest_date").cast("timestamp").alias("txn_ts"),
        F.lit("DAY").alias("ts_granularity"),
        "shard_id",
        F.col("shard_id").alias("source_partition"),
        _agx_key(sender, F.col("bank_orig")).alias("from_account_key"),
        _agx_key(receiver, F.col("bank_dest")).alias("to_account_key"),
        F.when(sender >= 0, F.col("bank_orig")).alias("from_bank"),
        F.when(receiver >= 0, F.col("bank_dest")).alias("to_bank"),
        ((sender < 0) | (receiver < 0)).alias("is_external"),
        F.col("amount").cast(MONEY).alias("amount"),
        F.lit(AMLGENTEX_CURRENCY).alias("currency"),
        payment_type(F.col("type")).alias("payment_type"),
        F.col("type").alias("payment_type_raw"),
        F.col("amount").alias("amount_raw"))
    return _finish_transaction(typed, rates)


def _finish_transaction(typed: DataFrame, rates: DataFrame) -> DataFrame:
    priced = with_amount_base(typed, rates)
    return priced.select(
        "txn_id", "business_date", "txn_ts", "ts_granularity", "shard_id", "source_partition", "from_account_key", "to_account_key", "from_bank", "to_bank",
        "is_external",
        (F.col("from_bank").isNotNull() & F.col("to_bank").isNotNull() & (F.col("from_bank") != F.col("to_bank"))).alias("is_cross_bank"),
        F.coalesce(F.col("from_account_key") == F.col("to_account_key"), F.lit(False)).alias("is_self_transfer"),
        "amount", "currency",
        F.round(F.col("amount_raw") * F.col("usd_per_unit"), 4).cast(MONEY).alias("amount_base"),
        "payment_type", "payment_type_raw")


def amlgentex_transaction_ext(base: DataFrame) -> DataFrame:
    """The balances and the age of the accounts, and what kind of flow the line is: a transfer between two accounts of the system, an income (from
    outside), a spending (to outside), a cash line or the opening balance."""
    kind = (F.when(F.upper("type") == "INITALBALANCE", "OPENING_BALANCE").when(F.upper("type") == "CASH", "CASH")
            .when(F.col("name_orig") < 0, "INCOME").when(F.col("name_dest") < 0, "SPENDING").otherwise("TRANSFER"))
    return base.select(
        "txn_id", F.col("ingest_date").alias("business_date"),
        F.col("oldbalance_orig").cast(MONEY).alias("from_balance_before"), F.col("newbalance_orig").cast(MONEY).alias("from_balance_after"),
        F.col("oldbalance_dest").cast(MONEY).alias("to_balance_before"), F.col("newbalance_dest").cast(MONEY).alias("to_balance_after"),
        F.col("days_in_bank_orig").alias("from_days_in_bank"), F.col("days_in_bank_dest").alias("to_days_in_bank"),
        F.col("phone_changes_orig").alias("from_phone_changes"), F.col("phone_changes_dest").alias("to_phone_changes"),
        kind.alias("flow_kind"))


def amlgentex_txn_label(base: DataFrame, alert_models: DataFrame, normal_models: DataFrame) -> DataFrame:
    """A case id is the shard and the id of the laundering model; the typology is the type of that model. `tx_log.pattern_id` numbers the normal
    models first and the laundering cases after them, so the id of the case is the pattern id less the number of normal models of the shard."""
    n_normal = normal_models.groupBy(F.col("shard_id").alias("n_shard")).agg(F.countDistinct("model_id").alias("n_normal"))
    models = alert_models.groupBy(F.col("shard_id").alias("m_shard"), F.col("model_id").alias("m_id")).agg(F.min("type").alias("typology"))
    numbered = (base.join(F.broadcast(n_normal), base["shard_id"] == n_normal["n_shard"], "left")
                .withColumn("case_id", F.col("pattern_id") - F.col("n_normal")))
    joined = numbered.join(F.broadcast(models), (numbered["shard_id"] == models["m_shard"]) & (numbered["case_id"] == models["m_id"]), "left")
    sar = F.col("is_sar") == 1
    return joined.select(
        "txn_id", F.col("ingest_date").alias("business_date"), sar.alias("is_sar"),
        F.when(sar, F.coalesce(F.col("typology"), F.lit(UNKNOWN))).alias("typology"),
        F.when(sar & F.col("case_id").isNotNull(), F.concat_ws("|", "shard_id", F.col("case_id").cast("string"))).alias("pattern_id"),
        F.lit("IN_PATTERN").alias("label_semantics"))


# --- IBM ------------------------------------------------------------------------------------------------------------------------------------

def ibm_base(trans: DataFrame, patterns: DataFrame) -> DataFrame:
    """One day of `trans` (the variants asked for) with its `txn_id`, and the case that a laundering line belongs to, when the patterns file lists it.

    The patterns file lists the lines of each case in the same format as the transactions, so a line is matched on every column but the label."""
    case = (patterns.select(*IBM_PATTERN_KEY, F.col("attempt_id"), F.col("pattern_type"))
            .groupBy(*IBM_PATTERN_KEY).agg(F.min("attempt_id").alias("attempt_id"), F.min("pattern_type").alias("pattern_type")))
    cond = [trans[c].eqNullSafe(case[c]) for c in IBM_PATTERN_KEY]
    joined = trans.join(F.broadcast(case), cond, "left").select(trans["*"], case["attempt_id"], case["pattern_type"])
    return with_txn_id(joined, IBM_IDENTITY, IBM_ORDER)


def _bank(column):
    """`From Bank` is text with leading zeros (`010`); `bank_id` of the accounts is a number. Both become the number written as text."""
    return column.cast("bigint").cast("string")


def _ibm_key(bank, account):
    return F.concat_ws("|", F.lit(IBM), "variant", bank, account)


def ibm_transaction(base: DataFrame, rates: DataFrame) -> DataFrame:
    sender_bank, receiver_bank = _bank(F.col("from_bank")), _bank(F.col("to_bank"))
    typed = base.select(
        "txn_id",
        F.to_date("ts").alias("business_date"),
        F.col("ts").alias("txn_ts"),
        F.lit("MINUTE").alias("ts_granularity"),
        F.lit(NO_SHARD).alias("shard_id"),
        F.col("variant").alias("source_partition"),
        _ibm_key(sender_bank, F.col("from_account_raw")).alias("from_account_key"),
        _ibm_key(receiver_bank, F.col("to_account_raw")).alias("to_account_key"),
        sender_bank.alias("from_bank"),
        receiver_bank.alias("to_bank"),
        F.lit(False).alias("is_external"),  # every account of the transactions is in the accounts file (checked on HI-Small)
        F.col("amount_paid").cast(MONEY).alias("amount"),
        F.col("payment_currency").alias("currency"),
        payment_type(F.col("payment_format")).alias("payment_type"),
        F.col("payment_format").alias("payment_type_raw"),
        F.col("amount_paid").alias("amount_raw"))
    return _finish_transaction(typed, rates)


def ibm_transaction_ext(base: DataFrame) -> DataFrame:
    return base.select(
        "txn_id", F.to_date("ts").alias("business_date"),
        F.col("amount_received").cast(MONEY).alias("amount_received"), F.col("receiving_currency"),
        (F.col("payment_currency") != F.col("receiving_currency")).alias("is_fx"))


def ibm_txn_label(base: DataFrame) -> DataFrame:
    """`is_laundering` is transitive: a line that passes dirty money on is labelled too, although the patterns file does not list it. Those lines
    have the typology `UNKNOWN`."""
    sar = F.col("is_laundering") == 1
    listed = F.lower(F.regexp_replace("pattern_type", "-", "_"))
    return base.select(
        "txn_id", F.to_date("ts").alias("business_date"), sar.alias("is_sar"),
        F.when(sar, F.coalesce(listed, F.lit(UNKNOWN))).alias("typology"),
        F.when(F.col("attempt_id").isNotNull(), F.concat_ws("|", "variant", F.col("attempt_id").cast("string"))).alias("pattern_id"),
        F.lit("TRANSITIVE").alias("label_semantics"))
