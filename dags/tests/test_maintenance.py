"""Which tables the weekly maintenance visits: run with `python -m unittest discover -s dags/tests`."""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from aml_common import maintenance  # noqa: E402

TABLES = [{"catalog": "aml_ibm", "schema": "bronze", "name": "trans"}, {"catalog": "aml_amlgentex", "schema": "bronze", "name": "tx_log"},
          {"catalog": "aml_ibm", "schema": "bronze", "name": "accounts"}]


class MaintenanceTablesTest(unittest.TestCase):
    def test_full_names_of_the_tables_of_one_catalog_in_a_stable_order(self):
        self.assertEqual(maintenance.tables_of("aml_ibm", TABLES), ["aml_ibm.bronze.accounts", "aml_ibm.bronze.trans"])

    def test_every_catalog_that_has_a_table_is_maintained(self):
        self.assertEqual(maintenance.catalogs(TABLES), ["aml_amlgentex", "aml_ibm"])

    def test_the_generated_file_of_the_contracts_is_the_source(self):
        self.assertIn("aml_ibm.bronze.trans", maintenance.tables_of("aml_ibm"))
        self.assertIn("aml_amlgentex", maintenance.catalogs())

    def test_gold_is_left_out_because_svc_pipeline_has_no_right_on_it(self):
        self.assertFalse([name for catalog in maintenance.catalogs() for name in maintenance.tables_of(catalog) if ".gold." in name])


if __name__ == "__main__":
    unittest.main()
