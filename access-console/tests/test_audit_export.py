"""The copy to aml-audit (audit_export.py): what is new is written once, in order, and decisions wait for it before they go."""

import gzip
import hashlib
import json
from datetime import timedelta

import pytest
from fastapi.testclient import TestClient

from aml_access_console import audit_export, decisions, policy
from aml_access_console.app import create_app


class Bucket:
    """A write-only bucket, as the console's MinIO user sees it: put works, nothing else exists."""

    def __init__(self, fail_after: int | None = None, locked: bool = True) -> None:
        self.objects: dict[str, bytes] = {}
        self.fail_after, self.locked = fail_after, locked

    def check_lock(self) -> None:
        if not self.locked:
            raise audit_export.NotLocked("no default retention")

    def put(self, path: str, body: bytes) -> None:
        if self.fail_after is not None and len(self.objects) >= self.fail_after:
            raise ConnectionError("minio did not answer")
        self.objects[path] = body


def lines(body: bytes) -> list[dict]:
    return [json.loads(line) for line in gzip.decompress(body).decode().splitlines()]


@pytest.fixture
def filled(store, seed, opa_log):
    store.add_version(policy.from_seed(seed), "seed", "version 1", None)
    store.add_decisions(opa_log.parsed(opa_log.event(1), opa_log.event(2, allow=True), opa_log.event(3)))
    return store


def test_each_stream_is_written_once_with_its_rows_recorded(filled, opa_log):
    bucket = Bucket()
    exporter = audit_export.Exporter(filled, bucket)
    assert exporter.run_once(opa_log.now) == 1 + 1 + 3          # a version, its apply event, three decisions
    paths = sorted(bucket.objects)
    day = f"{opa_log.now:%Y/%m/%d}"
    assert paths == [f"access-console/decisions/{day}/decisions-000000000001-000000000003.jsonl.gz",
                     f"access-console/events/{day}/events-000000000001-000000000001.jsonl.gz",
                     f"access-console/versions/{day}/versions-000000000001-000000000001.jsonl.gz"]
    assert [d["decision_id"] for d in lines(bucket.objects[paths[0]])] == ["d-1", "d-2", "d-3"]
    record = next(e for e in filled.exports if e["stream"] == "decisions")
    assert record["rows"] == 3 and record["sha256"] == hashlib.sha256(bucket.objects[paths[0]]).hexdigest()
    assert exporter.run_once(opa_log.now) == 0 and len(bucket.objects) == 3       # nothing new, nothing written


def test_the_next_run_takes_only_what_came_after(filled, opa_log):
    bucket = Bucket()
    exporter = audit_export.Exporter(filled, bucket)
    exporter.run_once(opa_log.now)
    filled.add_decisions(opa_log.parsed(opa_log.event(4)))
    assert exporter.run_once(opa_log.now) == 1
    newest = max(p for p in bucket.objects if "/decisions/" in p)
    assert newest.endswith("decisions-000000000004-000000000004.jsonl.gz")


def test_a_large_backlog_is_cut_into_batches(filled, opa_log):
    bucket = Bucket()
    audit_export.Exporter(filled, bucket, batch=2).run_once(opa_log.now)
    assert sorted(p.rsplit("/", 1)[1] for p in bucket.objects if "/decisions/" in p) == [
        "decisions-000000000001-000000000002.jsonl.gz", "decisions-000000000003-000000000003.jsonl.gz"]


def test_a_failed_put_records_nothing_and_the_next_run_writes_the_same_rows(filled, opa_log):
    broken = Bucket(fail_after=0)
    exporter = audit_export.Exporter(filled, broken)
    with pytest.raises(ConnectionError):
        exporter.run_once(opa_log.now)
    assert filled.exports == []
    exporter.writer = Bucket()
    assert exporter.run_once(opa_log.now) == 5


def test_the_same_rows_always_give_the_same_object():
    rows = [{"b": 1, "a": "x"}]
    assert audit_export.encode(rows) == audit_export.encode(rows)


def test_with_the_archive_on_an_old_decision_waits_until_it_is_copied(store, keypair, seed, opa_log):
    store.add_version(policy.from_seed(seed), "seed", "version 1", None)
    status = audit_export.ExportStatus()
    client = TestClient(create_app(store, keypair[0], "tok", archive=status))
    old = opa_log.now - timedelta(days=decisions.RETENTION_DAYS + 5)
    auth = {"Authorization": "Bearer tok", "Content-Encoding": "gzip"}
    assert client.post("/logs", content=opa_log.gz([opa_log.event(1, at=old)]), headers=auth).status_code == 204
    assert list(store.decisions) == ["d-1"]                      # not in aml-audit yet: kept
    audit_export.Exporter(store, Bucket()).run_once(opa_log.now)
    assert store.drop_decisions_before(opa_log.now - timedelta(days=90), exported_only=True) == 1
    assert "access_console_audit_export_enabled 1" in client.get("/metrics").text


def test_the_exporter_keeps_going_after_a_failure(filled, monkeypatch):
    calls = []

    class Stop:
        def __init__(self):
            self.n = 0

        def wait(self, seconds):
            calls.append(seconds)

        def is_set(self):
            self.n += 1
            return self.n > 2

    exporter = audit_export.Exporter(filled, Bucket(fail_after=0))
    exporter.run(Stop(), 3600)
    assert exporter.status.errors_total == 2 and exporter.status.last_error == "ConnectionError"
    assert calls == [audit_export.FIRST_DELAY, 3600, 3600]


def minio_policies() -> list[dict]:
    import yaml
    from pathlib import Path

    values = Path(__file__).resolve().parents[2] / "deploy" / "values" / "minio" / "values.yaml"
    return yaml.safe_load(values.read_text())["policies"]


def test_only_the_console_may_write_aml_audit_and_only_by_putting_objects():
    allows = [(p["name"], s["actions"], s["resources"]) for p in minio_policies() for s in p["statements"]
              if s.get("effect", "Allow") == "Allow" and any(r.startswith("arn:aws:s3:::aml-audit") or r.endswith(":::*")
                                                              or r == "*" for r in s.get("resources", []))]
    assert allows == [("access-console", ["s3:PutObject"], ["arn:aws:s3:::aml-audit/access-console/*"]),
                      ("access-console", ["s3:GetBucketObjectLockConfiguration"], ["arn:aws:s3:::aml-audit"])]


def test_no_policy_may_bypass_the_lock_and_only_access_sync_holds_admin_rights():
    statements = [(p["name"], s) for p in minio_policies() for s in p["statements"] if s.get("effect", "Allow") == "Allow"]
    assert not any(a in ("s3:*", "s3:BypassGovernanceRetention") for _, s in statements for a in s["actions"])
    # access-sync could give itself the bypass with these (doc 14 s8): a known exception, to be narrowed in its own PR
    assert sorted({name for name, s in statements if any(a.startswith("admin:") for a in s["actions"])}) == ["access-sync"]


def test_nothing_is_written_to_a_bucket_whose_objects_would_not_be_locked(filled, opa_log):
    bucket = Bucket(locked=False)
    with pytest.raises(audit_export.NotLocked):
        audit_export.Exporter(filled, bucket).run_once(opa_log.now)
    assert bucket.objects == {} and filled.exports == []


def test_a_stream_that_fails_does_not_stop_the_others(filled, opa_log, monkeypatch):
    rows_after = filled.rows_after

    def broken(stream, after, limit):
        if stream == "versions":
            raise ValueError("bad row")
        return rows_after(stream, after, limit)

    monkeypatch.setattr(filled, "rows_after", broken)
    bucket = Bucket()
    exporter = audit_export.Exporter(filled, bucket)
    before = exporter.status.last_success
    with pytest.raises(ValueError):
        exporter.run_once(opa_log.now)
    assert {p.split("/")[1] for p in bucket.objects} == {"events", "decisions"}
    assert exporter.status.last_success == before            # not a success: the alert still counts


def test_once_anything_was_archived_turning_the_copy_off_keeps_the_backlog(store, seed, opa_log):
    store.add_version(policy.from_seed(seed), "seed", "version 1", None)
    old = opa_log.now - timedelta(days=200)
    store.add_decisions(opa_log.parsed(opa_log.event(1, at=old)))
    audit_export.Exporter(store, Bucket()).run_once(opa_log.now)
    store.add_decisions(opa_log.parsed(opa_log.event(2, at=old)))          # arrives after the last copy
    assert store.drop_decisions_before(opa_log.now - timedelta(days=90)) == 1   # copy off: d-1 goes, d-2 stays
    assert list(store.decisions) == ["d-2"]


def test_a_new_status_counts_from_the_start_of_the_process():
    import time

    assert abs(audit_export.ExportStatus().last_success - time.time()) < 5
