"""Phase 4a: OPA's decision logs and status reach the console (decisions.py, POST /logs and /status in app.py)."""

import gzip
import json
from datetime import timedelta

import pytest
from fastapi.testclient import TestClient

from aml_access_console import decisions, policy
from aml_access_console.app import create_app
from aml_access_console.store import DecisionQuery, _like

TOKEN = "test-token"
AUTH = {"Authorization": f"Bearer {TOKEN}", "Content-Encoding": "gzip", "Content-Type": "application/json"}


def test_an_upload_keeps_only_the_questions_of_unity_catalog_and_what_the_audit_needs(opa_log):
    upload = decisions.parse_upload(opa_log.gz([opa_log.event(1), opa_log.event(2, path="system/authz/allow"),
                                                {"junk": True}]), "gzip")
    assert upload.skipped == 2
    [d] = upload.decisions
    assert (d.decision_id, d.principal, d.privilege, d.allowed, d.revision) == ("d-1", "analyst1@aml.local", "SELECT",
                                                                               False, "v3.m1")
    assert d.resource == {"type": "TABLE", "name": "transaction",
                          "parents": [{"type": "SCHEMA", "name": "silver"}, {"type": "CATALOG", "name": "aml_ibm"}]}
    assert d.resource_name == "aml_ibm.silver.transaction"
    assert d.at.tzinfo is not None


def test_a_result_that_is_not_an_explicit_allow_is_stored_as_denied(opa_log):
    assert opa_log.parsed({**opa_log.event(1), "result": "true"})[0].allowed is False


def test_the_metastore_is_named_by_its_type(opa_log):
    metastore = {"id": "m", "type": "METASTORE", "parents": []}
    assert opa_log.parsed(opa_log.event(1, resource=metastore))[0].resource_name == "metastore"


@pytest.mark.parametrize("bad", [{"parents": 5}, {"parents": [{"type": "SCHEMA", "name": 7}]}, {"name": "a\x00b"},
                                 {"name": "\ud800"}, {"parents": [{}] * 9}])
def test_a_malformed_event_is_skipped_and_the_rest_of_the_upload_kept(opa_log, bad):
    broken = opa_log.event(1, resource={**opa_log.table, **bad})
    upload = decisions.parse_upload(opa_log.gz([broken, opa_log.event(2)]), "gzip")
    assert upload.skipped == 1 and [d.decision_id for d in upload.decisions] == ["d-2"]


def test_the_consoles_own_access_check_is_not_an_access(opa_log):
    asked = opa_log.event(1)
    asked["input"]["principal"]["id"] = "access-check"
    assert decisions.parse_upload(opa_log.gz([asked]), "gzip").skipped == 1


def test_a_deeply_nested_body_is_refused():
    with pytest.raises(decisions.UploadError):
        decisions.parse_upload(gzip.compress(b"[" * 100000 + b"]" * 100000), "gzip")


@pytest.mark.parametrize("body", [b"not gzip at all", gzip.compress(b"{not json"), gzip.compress(b'{"an": "object"}')])
def test_a_body_that_is_not_a_gzip_json_array_is_refused(body):
    with pytest.raises(decisions.UploadError):
        decisions.parse_upload(body, "gzip")


def test_a_body_that_grows_past_the_limit_once_decompressed_is_refused():
    bomb = gzip.compress(b"[" + b" " * (decisions.MAX_BODY + 10) + b"]")
    assert len(bomb) < 64 * 1024
    with pytest.raises(decisions.UploadError, match="too big"):
        decisions.parse_upload(bomb, "gzip")


def test_the_status_report_gives_the_revision_opa_runs_and_a_failing_upload():
    report = {"bundles": {"aml-policy": {"active_revision": "v3.m1", "last_successful_activation": "2026-12-25T01:00:00Z"}},
              "decision_logs": {"code": "decision_log_error", "message": "Upload Failed"}}
    status = decisions.read_status(json.dumps(report).encode(), "", 5.0)
    assert (status.active_revision, status.decision_log_error, status.received_at) == ("v3.m1", "decision_log_error", 5.0)


@pytest.fixture
def client(store, keypair, seed):
    store.add_version(policy.from_seed(seed), "tester", "seed", None)
    return TestClient(create_app(store, keypair[0], TOKEN))


def test_only_opa_may_send_decisions(client, store, opa_log):
    wrong = {**AUTH, "Authorization": "Bearer wrong"}
    assert client.post("/logs", content=opa_log.gz([opa_log.event(1)]), headers=wrong).status_code == 401
    assert client.post("/status", content=b"{}", headers={"Authorization": "Bearer wrong"}).status_code == 401
    assert store.decisions == {}


def test_decisions_are_stored_once_even_when_opa_sends_them_again(client, store, opa_log):
    body = opa_log.gz([opa_log.event(1), opa_log.event(2, allow=True)])
    assert client.post("/logs", content=body, headers=AUTH).status_code == 204
    assert client.post("/logs", content=body, headers=AUTH).status_code == 204
    assert sorted(store.decisions) == ["d-1", "d-2"]
    assert 'access_console_decision_uploads_total{code="204"} 2' in client.get("/metrics").text


def test_while_postgres_is_down_opa_gets_503_and_sends_them_again(client, store, opa_log):
    body = opa_log.gz([opa_log.event(1)])
    store.down = True
    assert client.post("/logs", content=body, headers=AUTH).status_code == 503
    store.down = False
    assert client.post("/logs", content=body, headers=AUTH).status_code == 204
    assert list(store.decisions) == ["d-1"]


def test_a_broken_upload_gets_400(client):
    assert client.post("/logs", content=b"garbage", headers=AUTH).status_code == 400


def test_decisions_older_than_90_days_are_dropped(client, store, opa_log):
    old = opa_log.now - timedelta(days=decisions.RETENTION_DAYS + 1)
    body = opa_log.gz([opa_log.event(1, at=old), opa_log.event(2)])
    assert client.post("/logs", content=body, headers=AUTH).status_code == 204
    assert list(store.decisions) == ["d-2"]


def test_a_failed_clean_up_does_not_make_opa_send_again(client, store, opa_log, monkeypatch):
    def broken(cutoff):
        raise ConnectionError("delete failed")

    monkeypatch.setattr(store, "drop_decisions_before", broken)
    assert client.post("/logs", content=opa_log.gz([opa_log.event(1)]), headers=AUTH).status_code == 204
    assert list(store.decisions) == ["d-1"]


def test_the_status_of_opa_shows_in_the_metrics(client):
    report = {"bundles": {"aml-policy": {"active_revision": "v1"}}, "decision_logs": {"code": "decision_log_error"}}
    assert client.post("/status", content=json.dumps(report).encode(),
                       headers={"Authorization": f"Bearer {TOKEN}"}).status_code == 204
    assert "access_console_opa_decision_log_failing 1" in client.get("/metrics").text


def test_a_typed_filter_is_matched_literally(store, opa_log):
    assert _like("a_b%c\\") == "a\\_b\\%c\\\\"
    store.add_decisions(opa_log.parsed(opa_log.event(1)))
    assert store.search_decisions(DecisionQuery(since=opa_log.now - timedelta(hours=1), resource="ibm.silver"))
