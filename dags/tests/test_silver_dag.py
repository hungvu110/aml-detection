"""The names and arguments of the silver jobs: `python -m unittest discover -s dags/tests` (no Airflow needed, so only what is plain data)."""
import ast
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from aml_common import landing  # noqa: E402

DAGS = Path(__file__).resolve().parents[1]


def plain_functions():
    """silver_dag.py imports Airflow, which the unit tests do not have: read the three plain functions from the source."""
    tree = ast.parse((DAGS / "aml_common" / "silver_dag.py").read_text())
    wanted = {"static_task_id", "static_job_name", "static_arguments", "transaction_task_id", "transaction_job_name", "transaction_arguments",
              "labels_task_id", "labels_job_name", "daily_task_id", "daily_job_name", "daily_arguments"}
    namespace = {}
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name in wanted:
            exec(compile(ast.Module([node], []), "silver_dag", "exec"), namespace)
    return namespace


class SilverDagTest(unittest.TestCase):
    def test_a_job_has_a_kubernetes_name_without_underscores(self):
        f = plain_functions()
        self.assertEqual(f["static_job_name"]("ibm"), "silver-static-ibm")
        self.assertNotIn("_", f["static_job_name"]("amlgentex"))
        self.assertEqual(f["static_task_id"]("ibm"), "silver_static_ibm")

    def test_the_run_id_has_the_dag_run_and_the_task(self):
        f = plain_functions()
        self.assertEqual(f["static_arguments"]("ibm", "2026-12-19", "silver_static_ibm"),
                         ["ibm", "2026-12-19", "--run-id", "{{ run_id }}:silver_static_ibm"])

    def test_a_transaction_job_has_a_short_kubernetes_name(self):
        f = plain_functions()
        name = f["transaction_job_name"]("amlgentex") + "-20250101"
        self.assertEqual(name, "silver-transaction-amlgentex-20250101")
        self.assertLessEqual(len(name), 63)
        self.assertNotIn("_", name)

    def test_the_transaction_job_gets_the_day_the_run_and_the_variants(self):
        f = plain_functions()
        self.assertEqual(f["transaction_arguments"]("amlgentex"), ["amlgentex", "{{ ds }}", "--run-id", "{{ run_id }}"])
        self.assertEqual(f["transaction_arguments"]("ibm", ["HI-Small", "HI-Large"]),
                         ["ibm", "{{ ds }}", "--run-id", "{{ run_id }}", "--variants", "HI-Small,HI-Large"])

    def test_the_ibm_dag_names_every_variant_and_spans_all_their_days(self):
        # A run replaces the whole day of the tables, so a variant that the DAG forgot would be erased from its days. airflow is not installed
        # here, so the DAG file is read as text and the values it takes from `landing` are checked.
        text = (DAGS / "silver_transaction.py").read_text()
        self.assertIn("list(landing.IBM_VARIANTS)", text)
        self.assertIn("variants=_variants", text)
        spans = landing.IBM_VARIANTS.values()
        self.assertEqual(min(first for first, _ in spans), "2022-08-01")
        self.assertEqual(max(last for _, last in spans), "2023-01-12")

    def test_the_label_job_has_its_own_names_and_fits_a_kubernetes_name(self):
        f = plain_functions()
        self.assertEqual(f["labels_task_id"]("ibm"), "labels_static_ibm")
        name = f["labels_job_name"]("amlgentex") + "-20261220"
        self.assertEqual(name, "labels-static-amlgentex-20261220")
        self.assertLessEqual(len(name), 63)
        self.assertNotIn("_", name)

    def test_the_dag_file_stays_in_sight_of_airflow(self):
        for name in ("silver_static_datasets.py", "silver_transaction.py", "labels_static_datasets.py"):
            text = (DAGS / name).read_text().lower()
            self.assertTrue("airflow" in text and "dag" in text, name)  # DAG_DISCOVERY_SAFE_MODE


    def test_a_daily_job_has_a_kubernetes_name_and_the_day_and_run_of_the_dag(self):
        f = plain_functions()
        self.assertEqual(f["daily_job_name"]("ibm"), "silver-daily-ibm")
        self.assertEqual(f["daily_task_id"]("amlgentex"), "silver_daily_amlgentex")
        self.assertLess(len(f["daily_job_name"]("amlgentex") + "-20250101"), 40)
        self.assertEqual(f["daily_arguments"]("ibm"), ["ibm", "{{ ds }}", "--run-id", "{{ run_id }}"])



class FewFilesTest(unittest.TestCase):
    """The jobs that write a day into a table (transaction and daily) must pass FEW_FILES_CONF; the static jobs write one small file and need not."""

    def calls(self):
        tree = ast.parse((DAGS / "aml_common" / "silver_dag.py").read_text())
        found = {}
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and getattr(node.func, "id", "") == "spark_application":
                main_file = next(k.value for k in node.keywords if k.arg == "main_file")
                if isinstance(main_file, ast.Constant):  # the static DAG passes its file as a variable: it writes one small file and is not checked
                    found[main_file.value.rsplit("/", 1)[-1]] = {k.arg: ast.unparse(k.value) for k in node.keywords}
        return found

    def test_the_transaction_and_the_daily_job_write_few_files(self):
        calls = self.calls()
        self.assertEqual(calls["bronze_to_silver_transaction.py"].get("spark_conf"), "FEW_FILES_CONF")
        self.assertEqual(calls["silver_to_daily.py"].get("spark_conf"), "FEW_FILES_CONF")

    def test_the_few_files_conf_comes_from_the_base_template(self):
        self.assertIn("FEW_FILES_CONF", (DAGS / "aml_common" / "silver_dag.py").read_text().split("spark_application(")[0])


if __name__ == "__main__":
    unittest.main()
