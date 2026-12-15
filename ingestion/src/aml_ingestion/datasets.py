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

    @property
    def file_schema(self) -> T.StructType:
        return T.StructType([T.StructField(c.file, c.type, nullable=False) for c in self.columns] + [T.StructField("business_date", T.DateType())])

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

DATASETS = {(d.source, d.name): d for d in (IBM_TRANS,)}


def get(source: str, name: str) -> Dataset:
    try:
        return DATASETS[(source, name)]
    except KeyError:
        raise ValueError(f"no landing to bronze mapping for {source}/{name}; known: {sorted(DATASETS)}") from None
