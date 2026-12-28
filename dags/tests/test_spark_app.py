"""The base SparkApplication of the DAGs: run with `python -m unittest discover -s dags/tests` (no Airflow needed)."""
import re
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from aml_common.spark_app import EXECUTORS, FEW_FILES_CONF, IDENTITIES, spark_application  # noqa: E402


def build(identity="svc-pipeline", **overrides):
    args = {"name": "spark-smoke-sparkpi-{{ ds_nodash }}", "identity": identity, "main_class": "org.example.Main",
            "main_file": "local:///opt/app.jar"}
    return spark_application(**{**args, **overrides})


class SparkApplicationTest(unittest.TestCase):
    def test_driver_runs_as_the_identity_and_reads_only_its_own_key(self):
        driver = build("svc-detect")["spec"]["driver"]
        self.assertEqual(driver["serviceAccount"], "svc-detect")
        self.assertIn({"name": "AWS_ACCESS_KEY_ID", "value": "svc-detect"}, driver["env"])
        self.assertEqual(driver["envSecretKeyRefs"], {"AWS_SECRET_ACCESS_KEY": {"name": "minio-users", "key": "svc-detect"}})

    def test_every_job_writes_its_event_log(self):
        conf = build()["spec"]["sparkConf"]
        self.assertEqual(conf["spark.eventLog.enabled"], "true")
        self.assertEqual(conf["spark.eventLog.dir"], "s3a://aml-sparklogs/events")

    def test_every_job_can_use_delta_tables(self):
        conf = build()["spec"]["sparkConf"]
        self.assertEqual(conf["spark.sql.extensions"], "io.delta.sql.DeltaSparkSessionExtension")
        self.assertEqual(conf["spark.sql.catalog.spark_catalog"], "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        self.assertEqual(conf["spark.hadoop.fs.s3.impl"], "org.apache.hadoop.fs.s3a.S3AFileSystem")  # UC locations are s3://

    def test_every_job_writes_parquet_with_zstd(self):
        self.assertEqual(build()["spec"]["sparkConf"]["spark.sql.parquet.compression.codec"], "zstd")

    def test_a_job_cannot_switch_the_event_log_off(self):
        with self.assertRaises(ValueError):
            build(spark_conf={"spark.eventLog.enabled": "false"})

    def test_an_unknown_identity_is_refused(self):
        for identity in ("svc-history", "svc-nobody", "default"):
            with self.assertRaises(ValueError):
                build(identity)

    def test_every_job_logs_through_the_platform_configuration_and_says_who_it_is(self):
        spec = build("svc-detect", name="bronze-ibm-trans-hi-small-load-{{ ds_nodash }}")["spec"]
        for role in ("driver", "executor"):
            options = spec[role]["javaOptions"]
            self.assertIn("-Dlog4j2.configurationFile=file:/opt/aml/conf/log4j2.properties", options)
            self.assertIn("-Daml.job=bronze-ibm-trans-hi-small-load-{{ ds_nodash }}", options)
            self.assertIn("-Daml.identity=svc-detect", options)
            self.assertIn(f"-Daml.role={role}", options)

    def test_a_job_can_add_jvm_options_but_not_replace_the_log_configuration(self):
        options = build(java_options="-XX:+UseG1GC")["spec"]["driver"]["javaOptions"]
        self.assertIn("-XX:+UseG1GC", options)
        self.assertIn("log4j2.configurationFile", options)
        with self.assertRaises(ValueError):
            build(java_options="-Dlog4j2.configurationFile=file:/tmp/mine.properties")

    def test_job_conf_is_added_without_changing_the_base(self):
        with_extra = build(spark_conf={"spark.sql.shuffle.partitions": "8"})
        self.assertEqual(with_extra["spec"]["sparkConf"]["spark.sql.shuffle.partitions"], "8")
        self.assertNotIn("spark.sql.shuffle.partitions", build()["spec"]["sparkConf"])

    def test_a_catalog_job_signs_in_with_the_client_of_its_own_identity(self):
        app = build("svc-detect", catalogs=("aml_ibm",))
        conf, driver = app["spec"]["sparkConf"], app["spec"]["driver"]
        self.assertEqual(conf["spark.sql.catalog.aml_ibm"], "io.unitycatalog.spark.UCSingleCatalog")
        self.assertEqual(conf["spark.sql.catalog.aml_ibm.uri"], "http://unitycatalog-server.aml.svc.cluster.local:8080")
        self.assertIn({"name": "UC_OAUTH_CLIENT_ID", "value": "svc-detect"}, driver["env"])
        self.assertEqual(driver["envSecretKeyRefs"]["UC_OAUTH_CLIENT_SECRET"], {"name": "uc-clients", "key": "svc-detect"})
        # no token and no secret value anywhere in the spec, and executors do not sign in
        self.assertFalse(any("token" == key.rsplit(".", 1)[-1] for key in conf))
        self.assertNotIn("UC_OAUTH_CLIENT_SECRET", app["spec"]["executor"]["envSecretKeyRefs"])

    def test_a_job_without_catalogs_gets_no_client_secret(self):
        self.assertNotIn("UC_OAUTH_CLIENT_SECRET", build()["spec"]["driver"]["envSecretKeyRefs"])

    def test_scala_and_python_jobs(self):
        self.assertEqual(build()["spec"]["type"], "Scala")
        python = build(main_class=None, main_file="local:///opt/aml/uc_smoke.py")["spec"]
        self.assertEqual((python["type"], python["pythonVersion"]), ("Python", "3"))
        self.assertNotIn("mainClass", python)

    def test_the_six_job_identities(self):
        self.assertEqual(IDENTITIES, ("svc-pipeline", "svc-detect", "svc-screen", "svc-case", "svc-eval", "svc-mlops"))

    def test_few_files_conf_keeps_a_day_in_as_many_files_as_the_job_has_cores(self):
        # A persisted DataFrame defeats adaptive execution, so Spark's default of 200 shuffle partitions wrote about 166 files of 1 MB for each IBM day and
        # 230 files of 8 KB for each AMLGentex day (280 000 small files by 22 Dec 2026). The jobs run on 1 or 2 executors of 2 cores: more than 4 only adds files.
        self.assertEqual(FEW_FILES_CONF, {"spark.sql.shuffle.partitions": "4"})
        conf = build(spark_conf=FEW_FILES_CONF)["spec"]["sparkConf"]
        self.assertEqual(conf["spark.sql.shuffle.partitions"], "4")

    def test_one_line_sets_the_executors_of_every_job(self):
        # 2 executors and DataHub do not fit in the memory of the node together (doc 08 s10): the number changes in one place.
        self.assertIn(EXECUTORS, (1, 2))     # 2 only for a backfill, with DataHub off
        self.assertEqual(build()["spec"]["executor"]["instances"], EXECUTORS)
        dags = Path(__file__).resolve().parents[1]
        own = [f"{path.name}:{number}" for path in sorted([*dags.glob("*.py"), *dags.glob("aml_common/*.py")])
               for number, line in enumerate(path.read_text().splitlines(), 1)
               if re.search(r"\bexecutors=", line) and path.name != "spark_smoke.py"]     # the smoke jobs are small on purpose
        self.assertEqual(own, [])

    def test_a_job_without_the_few_files_conf_keeps_the_spark_default(self):
        self.assertNotIn("spark.sql.shuffle.partitions", build()["spec"]["sparkConf"])


if __name__ == "__main__":
    unittest.main()
