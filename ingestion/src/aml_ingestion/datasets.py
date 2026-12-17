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
        where = f"ingest_date = DATE'{business_date}'"
        return f"{where} AND variant = '{variant}'" if self.has_variant else where


S, D = T.StringType(), T.DoubleType()

IBM_TRANS = Dataset(
    source="ibm", name="trans", table="aml_ibm.bronze.trans", has_variant=True,
    contract_file="bronze/trans.ibm.odcs.yaml", source_system="IBM",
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

I, SM = T.IntegerType(), T.ShortType()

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

DATASETS = {(d.source, d.name): d for d in (IBM_TRANS, TX_LOG)}


def get(source: str, name: str) -> Dataset:
    try:
        return DATASETS[(source, name)]
    except KeyError:
        raise ValueError(f"no landing to bronze mapping for {source}/{name}; known: {sorted(DATASETS)}") from None
