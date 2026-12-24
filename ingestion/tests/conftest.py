import os
from pathlib import Path

import pytest
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


# the jobs read the contracts of the repository (in the image they are in /opt/aml/contracts)
os.environ.setdefault("AML_CONTRACTS_DIR", str(Path(__file__).resolve().parents[2] / "contracts"))


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    builder = (SparkSession.builder.master("local[1]").appName("aml-ingestion-tests")
               .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
               .config("spark.sql.shuffle.partitions", "1")
               # Speed only, for tiny test tables (CI showed 28-63 s per Delta maintenance test): Delta rebuilds a table's state
               # with 50 partitions by default, i.e. 50 tasks on one core at every read of the log; VACUUM's listing of files
               # takes the parallelism of partition discovery. Neither changes a result, and the jobs in the cluster keep the defaults.
               .config("spark.databricks.delta.snapshotPartitions", "1")
               .config("spark.sql.sources.parallelPartitionDiscovery.parallelism", "1")
               .config("spark.ui.showConsoleProgress", "false")
               .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()


@pytest.fixture(scope="session")
def tx_row():
    """A row of an AMLGentex `tx_log` file, in the column order of the file (`shard` is the extra column)."""
    from aml_ingestion import datasets

    def make(shard_id="s07", amount=10.5, is_sar=0):
        values = {"shard_id": shard_id, "step": 0, "type": "TRANSFER", "amount": amount, "nameOrig": 1, "nameDest": 2, "bankOrig": "bank_a",
                  "bankDest": "bank_b", "daysInBankOrig": 100, "phoneChangesOrig": 0, "oldbalanceOrig": 5.0, "newbalanceOrig": 4.0,
                  "daysInBankDest": 50, "phoneChangesDest": 1, "oldbalanceDest": 1.0, "newbalanceDest": 2.0, "isSAR": is_sar, "patternID": -1,
                  "modelType": 0, "shard": "s7"}
        return tuple(values[f.name] for f in datasets.TX_LOG.file_schema.fields)

    return make
