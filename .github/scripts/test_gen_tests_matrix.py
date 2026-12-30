"""Tests of gen_tests_matrix.py (run by the job `changes` of the workflow gen-tests)."""

import unittest

from gen_tests_matrix import PACKAGES, pick


def names(files, everything=False):
    return [p["name"] for p in pick(files, everything)]


class PickTest(unittest.TestCase):
    def test_docs_and_deploy_only_test_nothing(self):
        self.assertEqual(names(["docs/eng/14-aml-access-console-en.md", "deploy/values/opa/values.yaml", "README.md"]), [])

    def test_a_change_of_governance_tests_what_uses_it(self):
        self.assertEqual(names(["governance/src/aml_governance/gate.py"]), ["governance", "ingestion", "processing"])

    def test_a_contract_tests_the_three_spark_packages(self):
        self.assertEqual(names(["contracts/silver/transaction.ibm.odcs.yaml"]), ["governance", "ingestion", "processing"])

    def test_a_change_of_ingestion_tests_processing_too(self):
        self.assertEqual(names(["ingestion/src/aml_ingestion/job.py"]), ["ingestion", "processing"])

    def test_processing_alone(self):
        self.assertEqual(names(["processing/tests/test_static_job.py"]), ["processing"])

    def test_libs_test_the_packages_that_use_them(self):
        self.assertEqual(names(["libs/common/src/aml_common/names.py"]), ["common", "datagen", "processing"])

    def test_the_console_and_its_seed(self):
        self.assertEqual(names(["access-console/src/aml_access_console/sync.py"]), ["access-console"])
        self.assertEqual(names(["deploy/helm/opa/files/data.json"]), ["access-console"])

    def test_the_workspace_or_the_workflow_tests_everything(self):
        for f in ("uv.lock", "pyproject.toml", ".github/workflows/gen-tests.yml", ".github/scripts/gen_tests_matrix.py"):
            self.assertEqual(names([f]), list(PACKAGES), f)

    def test_all_means_every_package(self):
        self.assertEqual(names([], everything=True), list(PACKAGES))

    def test_the_matrix_items_carry_what_a_job_needs_and_not_the_paths(self):
        item = pick(["processing/x.py"])[0]
        self.assertEqual(item, {"name": "processing", "tests": "processing", "cov": "aml_processing", "java": True,
                                "amlgentex": False})


if __name__ == "__main__":
    unittest.main()
