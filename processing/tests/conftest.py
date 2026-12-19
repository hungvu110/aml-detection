import os
import sys
from pathlib import Path

import pytest
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parent))  # frames.py is shared by the tests

# the jobs read the contracts of the repository (in the image they are in /opt/aml/contracts)
os.environ.setdefault("AML_CONTRACTS_DIR", str(Path(__file__).resolve().parents[2] / "contracts"))
os.environ.setdefault("AML_REFERENCE_DIR", str(Path(__file__).resolve().parents[2] / "reference"))


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    builder = (SparkSession.builder.master("local[1]").appName("aml-processing-tests")
               .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
               .config("spark.sql.shuffle.partitions", "1")
               .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()
