"""The names and arguments of the silver jobs: `python -m unittest discover -s dags/tests` (no Airflow needed, so only what is plain data)."""
import ast
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

DAGS = Path(__file__).resolve().parents[1]


def plain_functions():
    """silver_dag.py imports Airflow, which the unit tests do not have: read the three plain functions from the source."""
    tree = ast.parse((DAGS / "aml_common" / "silver_dag.py").read_text())
    wanted = {"static_task_id", "static_job_name", "static_arguments"}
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

    def test_the_dag_file_stays_in_sight_of_airflow(self):
        text = (DAGS / "silver_static_datasets.py").read_text().lower()
        self.assertTrue("airflow" in text and "dag" in text)  # DAG_DISCOVERY_SAFE_MODE


if __name__ == "__main__":
    unittest.main()
