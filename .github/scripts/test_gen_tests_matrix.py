"""Tests of gen_tests_matrix.py (run by the job `changes` of the workflow gen-tests)."""

import unittest
from fnmatch import fnmatch
from pathlib import Path

from gen_tests_matrix import PACKAGES, pick

ROOT = Path(__file__).resolve().parents[2]
SPARK_JOBS = ["processing", "processing-measure", "processing-rules", "processing-trials"]


def names(files, everything=False):
    return [p["name"] for p in pick(files, everything)]


class PickTest(unittest.TestCase):
    def test_docs_and_deploy_only_test_nothing(self):
        self.assertEqual(names(["docs/eng/14-aml-access-console-en.md", "deploy/values/opa/values.yaml", "README.md"]), [])

    def test_a_change_of_governance_tests_what_uses_it(self):
        self.assertEqual(names(["governance/src/aml_governance/gate.py"]), ["governance", "ingestion", *SPARK_JOBS])

    def test_a_contract_tests_the_three_spark_packages(self):
        self.assertEqual(names(["contracts/silver/transaction.ibm.odcs.yaml"]), ["governance", "ingestion", *SPARK_JOBS])

    def test_a_change_of_ingestion_tests_processing_too(self):
        self.assertEqual(names(["ingestion/src/aml_ingestion/job.py"]), ["ingestion", *SPARK_JOBS])

    def test_processing_alone(self):
        self.assertEqual(names(["processing/tests/test_static_job.py"]), [*SPARK_JOBS])

    def test_a_threshold_or_a_setting_of_the_model_tests_the_jobs_that_read_it(self):
        self.assertEqual(names(["reference/rules.yaml"]), [*SPARK_JOBS])
        self.assertEqual(names(["reference/transfer_model.yaml", "docs/eng/02-aml-usecase-en.md"]), [*SPARK_JOBS])

    def test_libs_test_the_packages_that_use_them(self):
        self.assertEqual(names(["libs/common/src/aml_common/names.py"]), ["common", "datagen", *SPARK_JOBS])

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
        self.assertEqual(item, {"name": "processing", "tests": PACKAGES["processing"]["tests"], "cov": "aml_processing", "java": True,
                                "amlgentex": False})


class SharesTest(unittest.TestCase):
    def test_the_jobs_of_processing_run_every_file_once(self):
        files = sorted(str(p.relative_to(ROOT)) for p in (ROOT / "processing/tests").glob("test_*.py"))
        ignored = [arg.removeprefix("--ignore-glob=") for arg in PACKAGES["processing"]["tests"].split()[1:]]
        shares = {"processing": [f for f in files if not any(fnmatch(f, glob) for glob in ignored)]}
        for name in SPARK_JOBS[1:]:
            shares[name] = [f for f in files for glob in PACKAGES[name]["tests"].split() if fnmatch(f, glob)]
        self.assertTrue(all(shares.values()), shares)
        self.assertEqual(sorted(f for share in shares.values() for f in share), files)


if __name__ == "__main__":
    unittest.main()
