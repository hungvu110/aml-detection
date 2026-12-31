"""The silver tables that are built from the static bronze sets: `account`, `account_ext` and, for IBM, `bank` (doc 03).

Plain functions from bronze DataFrames to silver DataFrames, without the control columns (`with_control` adds them). Nothing here reads or writes
a table, so every function is tested on a few rows. Silver holds no label: `is_sar` of the AMLGentex accounts and the planted-name labels of the
two seed tables stay in bronze until the label job reads them.

`first_seen_date` and `last_seen_date` of an account start as the day of the account file. The transaction job (not written yet) moves them to the
first and the last day with a transaction.
"""
from datetime import datetime

from pyspark.sql import DataFrame, functions as F

AMLGENTEX = "amlgentex"
IBM = "ibm"
SOURCE_SYSTEM = {AMLGENTEX: "AMLGENTEX", IBM: "IBM"}
NO_SHARD = "0"  # IBM has no shards

# What the name of an IBM entity looks like: "<legal type> #<number>". The file uses these six types.
ENTITY_NAME = r"^(.+) #\d+$"
ENTITY_TYPES = ["CORPORATION", "PARTNERSHIP", "SOLE_PROPRIETORSHIP", "INDIVIDUAL", "DIRECT", "COUNTRY"]
# What the name of an IBM bank looks like: "<country> Bank #<number>"; a name without a number is a US style one ("Savings Bank of Seattle").
BANK_NAME = r"^(.+) Bank #\d+$"
CRYPTO = "Crytpo"  # spelt as the source file spells it
BANK_COUNTRY_SOURCES = ["EXPLICIT", "INFERRED_US", "NONE"]
BANK_CATEGORIES = ["BANK", "CRYPTO_EXCHANGE"]
MONEY = "decimal(18,4)"


def with_control(df: DataFrame, *, source: str, run_id: str, loaded_at: datetime, schema_version: str) -> DataFrame:
    return (df.withColumn("source_system", F.lit(SOURCE_SYSTEM[source])).withColumn("run_id", F.lit(run_id))
            .withColumn("loaded_at", F.lit(loaded_at).cast("timestamp")).withColumn("schema_version", F.lit(schema_version)))


# --- AMLGentex ------------------------------------------------------------------------------------------------------------------------------

def amlgentex_account(accounts: DataFrame) -> DataFrame:
    """One account of one shard. The key carries the shard, because every shard numbers its accounts from 0 again."""
    return accounts.select(
        F.concat_ws("|", F.lit(AMLGENTEX), "shard_id", "bank_id", F.col("account_id").cast("string")).alias("account_key"),
        "shard_id",
        F.col("shard_id").alias("source_partition"),
        F.col("bank_id").alias("bank"),
        F.col("account_id").cast("string").alias("account_id_raw"),
        F.col("customer_id").alias("customer_key"),
        F.col("ingest_date").alias("first_seen_date"),
        F.col("ingest_date").alias("last_seen_date"))


def amlgentex_account_ext(accounts: DataFrame, names: DataFrame) -> DataFrame:
    """The KYC columns of the account and its generated name. The planted-name labels of the name table are not copied."""
    given = names.select("shard_id", "account_id", "customer_name")
    joined = accounts.join(given, ["shard_id", "account_id"], "left")
    return joined.select(
        F.concat_ws("|", F.lit(AMLGENTEX), "shard_id", "bank_id", F.col("account_id").cast("string")).alias("account_key"),
        F.col("age").cast("int").alias("age"),
        F.col("salary").cast(MONEY).alias("salary"),
        F.col("init_balance").cast(MONEY).alias("init_balance"),
        "city",
        "customer_name")


def amlgentex_account_profile(accounts: DataFrame) -> DataFrame:
    """The numbers the customer declared, for the detection, which may not read `account_ext` because of its names. The label of the account is not copied."""
    return accounts.select(
        F.concat_ws("|", F.lit(AMLGENTEX), "shard_id", "bank_id", F.col("account_id").cast("string")).alias("account_key"),
        F.col("age").cast("int").alias("age"),
        F.col("salary").cast(MONEY).alias("salary"),
        F.col("init_balance").cast(MONEY).alias("init_balance"))


# --- IBM ------------------------------------------------------------------------------------------------------------------------------------

def _ibm_key(accounts: DataFrame):
    """The variant takes the place of the shard: the three variants share bank ids and account numbers."""
    return F.concat_ws("|", F.lit(IBM), "variant", F.col("bank_id").cast("string"), "account_number")


def ibm_account(accounts: DataFrame) -> DataFrame:
    return accounts.select(
        _ibm_key(accounts).alias("account_key"),
        F.lit(NO_SHARD).alias("shard_id"),
        F.col("variant").alias("source_partition"),
        F.col("bank_id").cast("string").alias("bank"),
        F.col("account_number").alias("account_id_raw"),
        F.col("entity_id").alias("customer_key"),
        F.col("ingest_date").alias("first_seen_date"),
        F.col("ingest_date").alias("last_seen_date"))


def ibm_account_ext(accounts: DataFrame, planted: DataFrame) -> DataFrame:
    """The entity that owns the account. Where the seed table planted a sanctions-list name, that name replaces the one of the file; the
    type of the entity is always read from the name of the file, which has the form `<legal type> #<number>`."""
    seed = planted.select("variant", "entity_id", F.col("entity_name").alias("planted_name"))
    joined = accounts.join(seed, ["variant", "entity_id"], "left")
    kind = F.upper(F.regexp_replace(F.regexp_extract("entity_name", ENTITY_NAME, 1), " ", "_"))
    return joined.select(
        _ibm_key(accounts).alias("account_key"),
        F.coalesce("planted_name", "entity_name").alias("entity_name"),
        F.when(kind != "", kind).alias("entity_type"))  # NULL when the name does not have the form: the gate blocks it


def ibm_bank(accounts: DataFrame) -> DataFrame:
    """One bank of one variant, read from the accounts file. The name does not identify the bank (122,333 ids under 80,180 names)."""
    banks = accounts.groupBy("variant", F.col("bank_id").cast("string").alias("bank_id")).agg(F.min("bank_name").alias("bank_name"))
    country = F.regexp_extract("bank_name", BANK_NAME, 1)
    explicit = (country != "") & (country != CRYPTO)
    us_style = ~F.col("bank_name").contains("#")
    return banks.select(
        "variant", "bank_id", "bank_name",
        F.when(explicit, country).when(us_style, F.lit("US")).alias("bank_country"),
        F.when(explicit, "EXPLICIT").when(us_style, "INFERRED_US").otherwise("NONE").alias("bank_country_source"),
        F.when(country == CRYPTO, "CRYPTO_EXCHANGE").otherwise("BANK").alias("bank_category"))
