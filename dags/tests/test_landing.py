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

    def list_objects_v2(self, Bucket, Prefix, ContinuationToken=None, Delimiter=None, MaxKeys=None):
        self.calls.append((Bucket, Prefix))
        matching = [k for k in self.keys if k.startswith(Prefix)]
        if Delimiter:  # only the "folders" directly under the prefix
            folders = sorted({Prefix + k[len(Prefix):].split(Delimiter)[0] + Delimiter for k in matching if Delimiter in k[len(Prefix):]})
            return {"CommonPrefixes": [{"Prefix": p} for p in folders], "IsTruncated": False}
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


LI = "ibm/trans/variant=LI-Large/"


def day(d, files=True, manifest=True):
    keys = []
    if files:
        keys.append(f"{LI}business_date={d}/part-00000.parquet")
    if manifest:
        keys.append(f"{LI}business_date={d}/_manifest.json")
    return keys


class DayReadyTest(unittest.TestCase):
    """A day with no file at all, between days that were dropped, is a day of the source with no transactions: it is skipped, not waited for."""

    def check(self, keys, d="2023-01-10"):
        return landing.day_ready("ibm", "trans", d, "LI-Large", client=FakeS3(keys))

    def test_a_dropped_day_is_ready(self):
        self.assertTrue(self.check(day("2023-01-10") + day("2023-01-11")))

    def test_a_day_with_no_file_and_later_days_is_a_gap(self):
        with self.assertRaises(landing.DayNotDropped) as raised:
            self.check(day("2023-01-09") + day("2023-01-11"))
        self.assertIn("2023-01-10", str(raised.exception))

    def test_the_last_day_with_no_file_is_waited_for_because_it_may_not_have_arrived_yet(self):
        self.assertFalse(self.check(day("2023-01-09")))

    def test_a_day_with_files_but_no_manifest_is_a_drop_in_progress_not_a_gap(self):
        self.assertFalse(self.check(day("2023-01-09") + day("2023-01-10", manifest=False) + day("2023-01-11")))

    def test_an_earlier_day_does_not_make_a_gap(self):
        self.assertFalse(self.check(day("2023-01-09")))

    def test_a_gap_is_found_for_a_dataset_without_variants_too(self):
        keys = ["amlgentex/tx_log/business_date=2025-03-01/_manifest.json", "amlgentex/tx_log/business_date=2025-03-03/_manifest.json"]
        with self.assertRaises(landing.DayNotDropped):
            landing.day_ready("amlgentex", "tx_log", "2025-03-02", None, client=FakeS3(keys))


class StaticDatasetsTest(unittest.TestCase):
    """The static sets are one file each, dropped with the first day of their source (doc 03)."""

    def test_fourteen_loads_five_of_amlgentex_and_three_for_each_ibm_variant(self):
        self.assertEqual(len(landing.STATIC_DATASETS), 14)
        self.assertEqual(len(set(landing.STATIC_DATASETS)), 14)
        self.assertEqual(sum(1 for s, _, _, _ in landing.STATIC_DATASETS if s == "amlgentex"), 5)

    def test_each_set_is_dropped_on_the_first_day_of_its_source(self):
        for source, dataset, day, variant in landing.STATIC_DATASETS:
            expected = landing.IBM_VARIANTS[variant][0] if source == "ibm" else landing.AMLGENTEX_TX_LOG_DAYS[0]
            self.assertEqual(day, expected, (source, dataset, variant))
            self.assertEqual(variant is not None, source == "ibm")

    def test_a_job_name_fits_a_kubernetes_name_with_its_date_and_the_driver_suffix(self):
        for source, dataset, _, variant in landing.STATIC_DATASETS:
            name = landing.static_job_name(source, dataset, variant)
            self.assertRegex(name, r"^[a-z0-9-]+$")
            self.assertLessEqual(len(name) + len("-20261217") + len("-driver"), 63, name)
        self.assertEqual(landing.static_job_name("ibm", "entity_name_seed", "HI-Large"), "bronze-static-ibm-entity-name-seed-hi-large")
        self.assertEqual(landing.static_job_name("amlgentex", "accounts", None), "bronze-static-amlgentex-accounts")

    def test_every_job_has_its_own_run_id_so_that_the_results_of_two_variants_of_one_day_do_not_replace_each_other(self):
        # HI-Large and LI-Large of IBM are dropped on the same day: the table, the day and the DAG run would be the same for both
        ids = [landing.static_run_id(landing.static_task_id(s, d, v)) for s, d, _, v in landing.STATIC_DATASETS]
        self.assertEqual(len(set(ids)), len(ids))
        self.assertTrue(all(i.startswith("{{ run_id }}:") for i in ids))

    def test_the_daily_loads_of_two_variants_have_their_own_run_id_too(self):
        # the DAG runs of the three variants for one day are all named scheduled__<day>
        ids = [landing.daily_run_id(v) for v in landing.IBM_VARIANTS]
        self.assertEqual(ids[0], "{{ run_id }}:load_hi_small")
        self.assertEqual(len(set(ids)), len(landing.IBM_VARIANTS))
        self.assertEqual(landing.daily_run_id(None), "{{ run_id }}")

    def test_the_task_id_has_no_characters_that_airflow_refuses(self):
        for source, dataset, _, variant in landing.STATIC_DATASETS:
            self.assertRegex(landing.static_task_id(source, dataset, variant), r"^[A-Za-z0-9_]+$")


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
