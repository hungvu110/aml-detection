"""What can be read of the DAG of the scoring without Airflow."""
import unittest
from pathlib import Path

DAGS = Path(__file__).resolve().parents[1]
SOURCE = (DAGS / "score_transfers_ibm.py").read_text()


class ScoreTransfersTest(unittest.TestCase):
    def test_it_runs_as_the_detection_without_the_labels_one_day_at_a_time_in_the_pool_of_the_rules(self):
        for said in ("import IDENTITY, MANY_PARTS_CONF, TASK_POD, rules_catalogs", 'catalogs=rules_catalogs("ibm")', "max_active_runs=1", 'pool="spark"'):
            self.assertIn(said, SOURCE)

    def test_its_file_is_in_the_image(self):
        root = DAGS.parent
        self.assertIn("local:///opt/aml/score_transfers.py", SOURCE)
        self.assertIn("deploy/images/spark/score_transfers.py", (root / "deploy/images/spark/Dockerfile").read_text())
        self.assertTrue((root / "deploy/images/spark/score_transfers.py").exists())


if __name__ == "__main__":
    unittest.main()
