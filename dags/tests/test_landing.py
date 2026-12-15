"""The landing checks of the DAGs: run with `python -m unittest discover -s dags/tests` (no Airflow, no boto3 needed)."""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from aml_common import landing  # noqa: E402


class FakeS3:
    """Just enough of boto3's S3 client: list_objects_v2 in pages of two keys."""

    def __init__(self, keys):
        self.keys = sorted(keys)
        self.calls = []

    def list_objects_v2(self, Bucket, Prefix, ContinuationToken=None):
        self.calls.append((Bucket, Prefix))
        matching = [k for k in self.keys if k.startswith(Prefix)]
        start = int(ContinuationToken or 0)
        page = matching[start:start + 2]
        more = start + 2 < len(matching)
        return {"Contents": [{"Key": k} for k in page], "IsTruncated": more, **({"NextContinuationToken": str(start + 2)} if more else {})}


DAY = "ibm/trans/variant=HI-Small/business_date=2022-09-01/"


class ManifestReadyTest(unittest.TestCase):
    def test_day_prefix_of_a_dataset_with_variants(self):
        self.assertEqual(landing.day_prefix("ibm", "trans", "2022-09-01", "HI-Small"), DAY)
        self.assertEqual(landing.day_prefix("amlgentex", "tx_log", "2025-01-01"), "amlgentex/tx_log/business_date=2025-01-01/")

    def test_ready_when_the_manifest_is_in_the_day_folder(self):
        s3 = FakeS3([DAY + "part-00000.parquet", DAY + "_manifest.json"])
        self.assertTrue(landing.manifest_ready(DAY, client=s3))
        self.assertEqual(s3.calls[0], ("aml-landing", DAY))

    def test_ready_when_the_manifest_is_in_a_redrop_folder(self):
        self.assertTrue(landing.manifest_ready(DAY, client=FakeS3([DAY + "drop_id=20261213T000000Z/_manifest.json"])))

    def test_not_ready_while_the_files_are_there_but_the_manifest_is_not(self):
        # the replayer writes the manifest last: files without it mean the drop is not finished
        self.assertFalse(landing.manifest_ready(DAY, client=FakeS3([DAY + f"part-0000{i}.parquet" for i in range(5)])))

    def test_not_ready_when_nothing_was_dropped(self):
        self.assertFalse(landing.manifest_ready(DAY, client=FakeS3([])))

    def test_finds_the_manifest_on_a_later_page(self):
        keys = [DAY + f"part-0000{i}.parquet" for i in range(5)] + [DAY + "_manifest.json"]
        self.assertTrue(landing.manifest_ready(DAY, client=FakeS3(keys)))

    def test_another_day_or_variant_does_not_count(self):
        other = ["ibm/trans/variant=HI-Small/business_date=2022-09-02/_manifest.json", "ibm/trans/variant=LI-Large/business_date=2022-09-01/_manifest.json"]
        self.assertFalse(landing.manifest_ready(DAY, client=FakeS3(other)))


class TxLogTest(unittest.TestCase):
    def test_amlgentex_days_are_the_year_2025(self):
        self.assertEqual(landing.AMLGENTEX_TX_LOG_DAYS, ("2025-01-01", "2025-12-31"))


class VariantsTest(unittest.TestCase):
    def test_dag_ids_and_ranges(self):
        self.assertEqual(landing.IBM_VARIANTS["HI-Small"], ("2022-09-01", "2022-09-18"))
        self.assertEqual(landing.dag_suffix("HI-Small"), "hi_small")
        self.assertEqual(landing.dag_suffix("LI-Large"), "li_large")


if __name__ == "__main__":
    unittest.main()
