"""The names, arguments and catalogs of the DAG of the rules (no Airflow needed, so only what is plain data)."""
import ast
import datetime as dt
import sys
import unittest
from calendar import monthrange
from pathlib import Path

DAGS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(DAGS))

from aml_common import landing  # noqa: E402

SOURCE = (DAGS / "aml_common" / "rules_dag.py").read_text()


def plain_functions():
    namespace = {"monthrange": monthrange}
    for node in ast.parse(SOURCE).body:
        if isinstance(node, ast.FunctionDef) and node.name not in ("build_rules_dag", "_job"):
            exec(compile(ast.Module([node], []), "rules_dag", "exec"), namespace)
    return namespace


class RulesDagTest(unittest.TestCase):
    def test_the_detection_never_gets_the_label_catalog_and_runs_as_its_own_identity(self):
        self.assertEqual(plain_functions()["rules_catalogs"]("amlgentex"), ("aml_amlgentex",))
        self.assertIn('IDENTITY = "svc-detect"', SOURCE)
        self.assertNotIn("SPARK_POD", SOURCE)          # the task pod of svc-pipeline

    def test_a_job_has_a_kubernetes_name_without_underscores(self):
        self.assertEqual(plain_functions()["job_name"]("detect_rules", "amlgentex") + "-202501", "detect-rules-amlgentex-202501")

    def test_the_tiers_come_before_the_rules_and_the_jobs_run_one_after_the_other_and_their_files_are_in_the_image(self):
        self.assertIn('jobs: tuple[str, ...] = ("score_customers", "detect_rules", "detect_graph")', SOURCE)
        self.assertIn("chain(wait, *(_job(job, source, monthly) for job in jobs))", SOURCE)
        dockerfile = (DAGS.parent / "deploy" / "images" / "spark" / "Dockerfile").read_text()
        for name in ("score_customers.py", "detect_rules.py", "detect_graph.py"):
            self.assertIn(f"deploy/images/spark/{name}", dockerfile)

    def test_the_job_gets_the_month(self):
        self.assertEqual(plain_functions()["job_arguments"]("amlgentex"), ["amlgentex", "{{ ds[:7] }}", "--run-id", "{{ run_id }}"])

    def test_ibm_runs_day_by_day_on_the_days_with_ordinary_traffic_and_only_the_rules(self):
        functions = plain_functions()
        self.assertEqual(functions["job_arguments"]("ibm", monthly=False), ["ibm", "{{ ds }}", "--run-id", "{{ run_id }}"])
        self.assertNotEqual(functions["job_period"](True)[1], functions["job_period"](False)[1])          # two days of a month are two Kubernetes names
        day = dt.datetime(2022, 8, 9, tzinfo=dt.timezone.utc)
        self.assertEqual(functions["same_day"](day, task=None), [day])
        self.assertEqual(functions["rules_catalogs"]("ibm"), ("aml_ibm",))
        self.assertIn("spark_conf=FEW_FILES_CONF if monthly else MANY_PARTS_CONF", SOURCE)
        said = (DAGS / "detect_rules.py").read_text()
        self.assertIn('last_day=landing.IBM_LAST_FULL_DAY, monthly=False, jobs=("detect_rules",)', said)
        self.assertLess(landing.IBM_LAST_FULL_DAY, landing.IBM_VARIANTS["HI-Large"][1])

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
