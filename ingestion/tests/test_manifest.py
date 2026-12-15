import pytest

from aml_ingestion.manifest import FileFacts, ManifestError, pick_manifest, verify


def manifest(**over):
    base = {"source": "ibm", "dataset": "trans", "business_date": "2022-09-01", "variant": "HI-Small", "drop_id": "d1",
            "dropped_at": "2026-12-12T08:56:58Z", "total_rows": 10,
            "files": [{"path": "part-00000.parquet", "rows": 10, "sha256": "aa"}]}
    return {**base, **over}


WHO = dict(source="ibm", dataset="trans", business_date="2022-09-01", variant="HI-Small")
GOOD = {"part-00000.parquet": FileFacts(rows=10, sha256="aa", bad_dates=0)}


def test_pick_manifest_takes_the_newest_drop():
    old, new = manifest(drop_id="d1"), manifest(drop_id="d2", dropped_at="2026-12-13T00:00:00Z")
    assert pick_manifest([old, new])["drop_id"] == "d2"
    assert pick_manifest([new, old])["drop_id"] == "d2"


def test_pick_manifest_fails_when_the_day_was_never_dropped():
    with pytest.raises(ManifestError, match="no manifest"):
        pick_manifest([])


def test_verify_accepts_matching_files():
    assert verify(manifest(), GOOD, **WHO) == []


@pytest.mark.parametrize("field,value", [("source", "amlgentex"), ("dataset", "accounts"), ("business_date", "2022-09-02"), ("variant", "LI-Large")])
def test_verify_rejects_a_manifest_of_another_day_or_dataset(field, value):
    problems = verify(manifest(**{field: value}), GOOD, **WHO)
    assert any(field in p for p in problems)


def test_verify_reports_row_count_hash_and_date_problems():
    facts = {"part-00000.parquet": FileFacts(rows=9, sha256="bb", bad_dates=3)}
    problems = verify(manifest(), facts, **WHO)
    assert any("rows" in p for p in problems)
    assert any("sha256" in p for p in problems)
    assert any("business_date" in p for p in problems)


def test_verify_reports_missing_and_unlisted_files():
    facts = {"other.parquet": FileFacts(rows=1, sha256="cc", bad_dates=0)}
    problems = verify(manifest(), facts, **WHO)
    assert any("part-00000.parquet" in p and "missing" in p for p in problems)
    assert any("other.parquet" in p and "not in the manifest" in p for p in problems)


def test_verify_checks_the_total():
    assert any("total_rows" in p for p in verify(manifest(total_rows=11), GOOD, **WHO))
