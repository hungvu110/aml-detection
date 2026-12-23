"""What each landing dataset looks like and which bronze table it goes to (documents 03 and 08 s2.3).

The file columns are declared here, never inferred. A test (tests/test_datasets.py) keeps the table columns equal to the data contract.
"""
from dataclasses import dataclass

from pyspark.sql import types as T


@dataclass(frozen=True)
class Column:
    file: str    # name in the Parquet file
    table: str   # name in the bronze table
    type: T.DataType
    stored_as: T.DataType | None = None  # the type in the table, when it differs from the file's


@dataclass(frozen=True)
class Dataset:
    source: str
    name: str
    table: str                    # Unity Catalog name, read and written by name
    columns: tuple[Column, ...]   # every column of the file, in the order of the table
    has_variant: bool = False     # a second partition column, `variant`
    ignored: tuple[Column, ...] = ()  # columns the file has and the table does not (read, checked, dropped)
    date_column: str | None = "business_date"  # the column of the file that holds the day; None if the day is only the folder
    contract_file: str = ""       # the data contract of the table, relative to the contracts folder: its rules are the quality gate
    source_system: str | None = None  # what goes into dq_result.source_system
    partitioned_by_day: bool = True   # False for the static sets (loaded once, from the first day): the table is not partitioned
    sort_within_files: tuple[str, ...] = ()  # table columns that order the rows inside each written file (partition columns first), or none

    @property
    def file_schema(self) -> T.StructType:
        fields = [T.StructField(c.file, c.type, nullable=False) for c in (*self.columns, *self.ignored)]
        if self.date_column:
            fields.append(T.StructField(self.date_column, T.DateType()))
        return T.StructType(fields)

    def landing_path(self, business_date: str, variant: str | None) -> str:
        middle = f"/variant={variant}" if self.has_variant else ""
        return f"s3a://aml-landing/{self.source}/{self.name}{middle}/business_date={business_date}"

    def replace_where(self, business_date: str, variant: str | None) -> str:
        """The partition(s) this job owns: re-running a day replaces exactly these and nothing else."""
        parts = ([f"ingest_date = DATE'{business_date}'"] if self.partitioned_by_day else []) + ([f"variant = '{variant}'"] if self.has_variant else [])
        return " AND ".join(parts) or "true"  # a static set of one source with no variant is replaced as a whole


S, D = T.StringType(), T.DoubleType()

# Sorted by the sending account inside each file: one IBM day (2022-09-15) in ZSTD is 79 MiB in arrival order and 63 MiB sorted (111 in Snappy).
IBM_TRANS = Dataset(
    source="ibm", name="trans", table="aml_ibm.bronze.trans", has_variant=True,
    contract_file="bronze/trans.ibm.odcs.yaml", source_system="IBM",
    sort_within_files=("ingest_date", "variant", "from_account_raw"),
    columns=(
        Column("variant", "variant", S),
        Column("Timestamp", "ts", T.TimestampNTZType()),  # no time zone in the file; the job reads it as UTC
        Column("From Bank", "from_bank", S),
        Column("from_account_raw", "from_account_raw", S),
        Column("To Bank", "to_bank", S),
        Column("to_account_raw", "to_account_raw", S),
        Column("Amount Received", "amount_received", D),
        Column("Receiving Currency", "receiving_currency", S),
        Column("Amount Paid", "amount_paid", D),
        Column("Payment Currency", "payment_currency", S),
        Column("Payment Format", "payment_format", S),
        Column("Is Laundering", "is_laundering", T.ByteType(), stored_as=T.IntegerType()),  # a label
    ),
)

I, SM, L, B = T.IntegerType(), T.ShortType(), T.LongType(), T.BooleanType()

# The AMLGentex file has no column for the day (the folder is the day) and one column, `shard`, that the table does not keep (it has the same
# value as `shard_id`). `shard_id` is a name such as 's00' and stays a string: bronze keeps what the source sends (doc 08 s2.3).
TX_LOG = Dataset(
    source="amlgentex", name="tx_log", table="aml_amlgentex.bronze.tx_log", date_column=None,
    contract_file="bronze/tx_log.amlgentex.odcs.yaml", source_system="AMLGENTEX",
    columns=(
        Column("step", "step", I),
        Column("type", "type", S),
        Column("amount", "amount", D),
        Column("nameOrig", "name_orig", I),
        Column("nameDest", "name_dest", I),
        Column("bankOrig", "bank_orig", S),
        Column("bankDest", "bank_dest", S),
        Column("daysInBankOrig", "days_in_bank_orig", I),
        Column("daysInBankDest", "days_in_bank_dest", I),
        Column("phoneChangesOrig", "phone_changes_orig", SM, stored_as=I),
        Column("phoneChangesDest", "phone_changes_dest", SM, stored_as=I),
        Column("oldbalanceOrig", "oldbalance_orig", D),
        Column("newbalanceOrig", "newbalance_orig", D),
        Column("oldbalanceDest", "oldbalance_dest", D),
        Column("newbalanceDest", "newbalance_dest", D),
        Column("isSAR", "is_sar", T.ByteType(), stored_as=I),  # a label
        Column("patternID", "pattern_id", I),
        Column("modelType", "model_type", SM, stored_as=I),    # a label
        Column("shard_id", "shard_id", S),  # kept as the file has it: a name such as 's00', not a number
    ),
    ignored=(Column("shard", "shard", S),),
)

# ---- The static sets: one file each, dropped with the first day (doc 03). The tables keep what the files hold (names in snake_case, the types of the
# files): where document 03 says otherwise (INT for ids that are int64, DATE for a date written as text, other names in `patterns` and `run_config`),
# the files and the contracts are right. Nothing is partitioned by day: there is one day.
AMLGENTEX_STATIC = dict(source="amlgentex", partitioned_by_day=False, date_column=None, source_system="AMLGENTEX")
IBM_STATIC = dict(source="ibm", has_variant=True, partitioned_by_day=False, date_column=None, source_system="IBM")

AG_ACCOUNTS = Dataset(
    **AMLGENTEX_STATIC, name="accounts", table="aml_amlgentex.bronze.accounts", contract_file="bronze/accounts.amlgentex.odcs.yaml",
    columns=(Column("shard_id", "shard_id", S), Column("ACCOUNT_ID", "account_id", L), Column("CUSTOMER_ID", "customer_id", S),
             Column("INIT_BALANCE", "init_balance", D), Column("SALARY", "salary", D), Column("AGE", "age", L), Column("CITY", "city", S),
             Column("IS_SAR", "is_sar", B), Column("BANK_ID", "bank_id", S)))  # IS_SAR is a label

AG_ALERT_MODELS = Dataset(
    **AMLGENTEX_STATIC, name="alert_models", table="aml_amlgentex.bronze.alert_models", contract_file="bronze/alert_models.amlgentex.odcs.yaml",
    columns=(Column("shard_id", "shard_id", S), Column("modelID", "model_id", L), Column("type", "type", S), Column("accountID", "account_id", L),
             Column("isMain", "is_main", B), Column("sourceType", "source_type", S), Column("phase", "phase", L)))  # the whole table is labels

AG_NORMAL_MODELS = Dataset(
    **AMLGENTEX_STATIC, name="normal_models", table="aml_amlgentex.bronze.normal_models", contract_file="bronze/normal_models.amlgentex.odcs.yaml",
    columns=(Column("shard_id", "shard_id", S), Column("modelID", "model_id", L), Column("type", "type", S), Column("accountID", "account_id", L),
             Column("isMain", "is_main", B)))

AG_CUSTOMER_NAME_SEED = Dataset(
    **AMLGENTEX_STATIC, name="customer_name_seed", table="aml_amlgentex.bronze.customer_name_seed",
    contract_file="bronze/customer_name_seed.amlgentex.odcs.yaml",
    columns=(Column("shard_id", "shard_id", S), Column("ACCOUNT_ID", "account_id", L), Column("customer_name", "customer_name", S),
             Column("planted_entity_id", "planted_entity_id", S), Column("planted_snapshot_date", "planted_snapshot_date", S),  # a date written as text
             Column("perturbation_type", "perturbation_type", S)))

AG_RUN_CONFIG = Dataset(
    **AMLGENTEX_STATIC, name="run_config", table="aml_amlgentex.bronze.run_config", contract_file="bronze/run_config.amlgentex.odcs.yaml",
    columns=(Column("shard_id", "shard_id", S), Column("random_seed", "random_seed", L), Column("total_steps", "total_steps", L),
             Column("start_date", "start_date", S), Column("n_accounts", "n_accounts", L), Column("amlgentex_commit", "amlgentex_commit", S),
             Column("config_json", "config_json", S)))

IBM_ACCOUNTS = Dataset(
    **IBM_STATIC, name="accounts", table="aml_ibm.bronze.accounts", contract_file="bronze/accounts.ibm.odcs.yaml",
    columns=(Column("variant", "variant", S), Column("Bank Name", "bank_name", S), Column("Bank ID", "bank_id", L),
             Column("Account Number", "account_number", S), Column("Entity ID", "entity_id", S), Column("Entity Name", "entity_name", S)))

IBM_PATTERNS = Dataset(
    **IBM_STATIC, name="patterns", table="aml_ibm.bronze.patterns", contract_file="bronze/patterns.ibm.odcs.yaml",
    columns=(Column("variant", "variant", S), Column("attempt_id", "attempt_id", I), Column("pattern_type", "pattern_type", S),
             Column("pattern_detail", "pattern_detail", S), Column("row_number", "row_number", I),
             Column("Timestamp", "ts", T.TimestampNTZType()), Column("From Bank", "from_bank", S), Column("from_account_raw", "from_account_raw", S),
             Column("To Bank", "to_bank", S), Column("to_account_raw", "to_account_raw", S), Column("Amount Received", "amount_received", D),
             Column("Receiving Currency", "receiving_currency", S), Column("Amount Paid", "amount_paid", D), Column("Payment Currency", "payment_currency", S),
             Column("Payment Format", "payment_format", S), Column("Is Laundering", "is_laundering", T.ByteType(), stored_as=I)))  # the whole table is labels

IBM_ENTITY_NAME_SEED = Dataset(
    **IBM_STATIC, name="entity_name_seed", table="aml_ibm.bronze.entity_name_seed", contract_file="bronze/entity_name_seed.ibm.odcs.yaml",
    columns=(Column("variant", "variant", S), Column("entity_id", "entity_id", S), Column("entity_name", "entity_name", S),
             Column("planted_entity_id", "planted_entity_id", S), Column("planted_snapshot_date", "planted_snapshot_date", S),
             Column("perturbation_type", "perturbation_type", S)))

DATASETS = {(d.source, d.name): d for d in (IBM_TRANS, TX_LOG, AG_ACCOUNTS, AG_ALERT_MODELS, AG_NORMAL_MODELS, AG_CUSTOMER_NAME_SEED, AG_RUN_CONFIG,
                                           IBM_ACCOUNTS, IBM_PATTERNS, IBM_ENTITY_NAME_SEED)}


def get(source: str, name: str) -> Dataset:
    try:
        return DATASETS[(source, name)]
    except KeyError:
        raise ValueError(f"no landing to bronze mapping for {source}/{name}; known: {sorted(DATASETS)}") from None
