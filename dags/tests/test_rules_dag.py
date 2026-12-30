"""The names, arguments and catalogs of the DAG of the rules (no Airflow needed, so only what is plain data)."""
import ast
import datetime as dt
import unittest
from calendar import monthrange
from pathlib import Path

DAGS = Path(__file__).resolve().parents[1]
SOURCE = (DAGS / "aml_common" / "rules_dag.py").read_text()


def plain_functions():
    namespace = {"monthrange": monthrange}
    for node in ast.parse(SOURCE).body:
        if isinstance(node, ast.FunctionDef) and node.name != "build_rules_dag":
            exec(compile(ast.Module([node], []), "rules_dag", "exec"), namespace)
    return namespace


class RulesDagTest(unittest.TestCase):
    def test_the_detection_never_gets_the_label_catalog_and_runs_as_its_own_identity(self):
        self.assertEqual(plain_functions()["rules_catalogs"]("amlgentex"), ("aml_amlgentex",))
        self.assertIn('IDENTITY = "svc-detect"', SOURCE)
        self.assertNotIn("SPARK_POD", SOURCE)          # the task pod of svc-pipeline

    def test_a_job_has_a_kubernetes_name_without_underscores(self):
        self.assertEqual(plain_functions()["rules_job_name"]("amlgentex") + "-202501", "detect-rules-amlgentex-202501")

    def test_the_job_gets_the_month(self):
        self.assertEqual(plain_functions()["rules_arguments"]("amlgentex"), ["amlgentex", "{{ ds[:7] }}", "--run-id", "{{ run_id }}"])

    def test_a_month_waits_for_the_features_of_each_of_its_days(self):
        days = plain_functions()["days_of_month"]
        for year, month, count in ((2025, 1, 31), (2025, 2, 28), (2024, 2, 29)):
            first = dt.datetime(year, month, 1, tzinfo=dt.timezone.utc)
            self.assertEqual(days(first, task=None), [first + dt.timedelta(days=n) for n in range(count)])
        self.assertIn("execution_date_fn=days_of_month", SOURCE)
        self.assertIn('external_dag_id=f"features_daily_{source}"', SOURCE)
        self.assertIn('pool="spark"', SOURCE)


if __name__ == "__main__":
    unittest.main()
