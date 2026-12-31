"""The names, arguments and catalogs of the features jobs: `python -m unittest discover -s dags/tests` (no Airflow needed, so only what is plain data)."""
import ast
import unittest
from pathlib import Path

DAGS = Path(__file__).resolve().parents[1]
SOURCE = (DAGS / "aml_common" / "features_dag.py").read_text()


def plain_functions():
    """features_dag.py imports Airflow, which the unit tests do not have: read the plain functions from the source."""
    namespace = {}
    for node in ast.parse(SOURCE).body:
        if isinstance(node, ast.FunctionDef) and node.name in {"features_task_id", "features_job_name", "features_arguments", "features_catalogs"}:
            exec(compile(ast.Module([node], []), "features_dag", "exec"), namespace)
    return namespace


class FeaturesDagTest(unittest.TestCase):
    def test_the_job_never_gets_the_label_catalog(self):
        f = plain_functions()
        for source in ("amlgentex", "ibm"):
            self.assertNotIn("aml_labels", f["features_catalogs"](source))
            self.assertEqual(f["features_catalogs"](source), (f"aml_{source}", "aml_analysis"))

    def test_a_job_has_a_kubernetes_name_without_underscores(self):
        f = plain_functions()
        self.assertEqual(f["features_job_name"]("ibm"), "features-daily-ibm")
        self.assertNotIn("_", f["features_job_name"]("amlgentex") + "-20250101")
        self.assertEqual(f["features_task_id"]("ibm"), "features_daily_ibm")

    def test_the_job_gets_the_source_the_day_and_the_run(self):
        self.assertEqual(plain_functions()["features_arguments"]("ibm"), ["ibm", "{{ ds }}", "--run-id", "{{ run_id }}"])

    def test_the_dag_waits_for_the_daily_silver_dag_and_uses_the_spark_pool(self):
        self.assertIn('external_dag_id=f"silver_daily_{source}"', SOURCE)
        self.assertIn('pool="spark"', SOURCE)
        self.assertIn('main_file="local:///opt/aml/silver_to_features.py"', SOURCE)
        self.assertIn("catalogs=features_catalogs(source)", SOURCE)

    def test_a_day_waits_for_the_day_before(self):
        """A pair of accounts is new on a day only if no day before saw it: with a day missing, the next ones would call its pairs new."""
        job = SOURCE[SOURCE.index("job = SparkKubernetesOperator("):]
        self.assertIn("depends_on_past=True", job)

    def test_every_daily_dag_tries_again(self):
        """A pod that cannot fetch the code from GitHub for two minutes (28 Nov 2025 of AMLGentex, on 31 Dec 2026) must not end the day."""
        for name, dags in (("bronze_dag.py", 1), ("silver_dag.py", 2), ("features_dag.py", 1)):
            source = (DAGS / "aml_common" / name).read_text()
            self.assertEqual(source.count("catchup=True"), dags, name)
            self.assertEqual(source.count("default_args=RETRY"), dags, name)

    def test_the_entry_point_is_in_the_image(self):
        dockerfile = (DAGS.parent / "deploy" / "images" / "spark" / "Dockerfile").read_text()
        self.assertIn("deploy/images/spark/silver_to_features.py", dockerfile)
        self.assertTrue((DAGS.parent / "deploy" / "images" / "spark" / "silver_to_features.py").exists())


if __name__ == "__main__":
    unittest.main()
