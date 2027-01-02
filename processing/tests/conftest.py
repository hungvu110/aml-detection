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
               # Speed only, for tiny test tables (CI showed 28-63 s per Delta maintenance test): Delta rebuilds a table's state
               # with 50 partitions by default, i.e. 50 tasks on one core at every read of the log; VACUUM's listing of files
               # takes the parallelism of partition discovery. Neither changes a result, and the jobs in the cluster keep the defaults.
               .config("spark.databricks.delta.snapshotPartitions", "1")
               .config("spark.sql.sources.parallelPartitionDiscovery.parallelism", "1")
               # Spark plans the rest of a query again after each stage. A large plan over a few rows is planned dozens of times: one test of the measurement took 92 s
               # with it and 36 s without (2 Jan 2027). The cluster has it on, so the run on main has too (`AML_TEST_ADAPTIVE` in the workflow gen-tests).
               .config("spark.sql.adaptive.enabled", os.environ.get("AML_TEST_ADAPTIVE", "false"))
               .config("spark.ui.showConsoleProgress", "false")
               # All tests share one session and its 1 GB. Spark keeps the plans of the last 1000 queries for its web page, also when the page is off: after
               # 200 tests the heap was full, and a test with a large plan never ended (1 Jan 2027).
               .config("spark.sql.ui.retainedExecutions", "5").config("spark.ui.retainedJobs", "5").config("spark.ui.retainedStages", "5")
               .config("spark.ui.retainedTasks", "100")
               .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()
