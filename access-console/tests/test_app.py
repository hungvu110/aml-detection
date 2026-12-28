import pytest
from fastapi.testclient import TestClient

from aml_access_console import policy
from aml_access_console.app import BUNDLE_PATH, create_app

TOKEN = "test-token"
AUTH = {"Authorization": f"Bearer {TOKEN}"}


@pytest.fixture
def client(store, keypair):
    return TestClient(create_app(store, keypair[0], TOKEN))


def _seeded(store, seed):
    store.add_version(policy.from_seed(seed), "tester", "seed", None)


def test_health_answers_without_a_database(client, store):
    store.down = True
    assert client.get("/healthz").json() == {"status": "ok"}


def test_the_bundle_needs_the_token_of_opa(client, store, seed):
    _seeded(store, seed)
    assert client.get(BUNDLE_PATH).status_code == 401
    assert client.get(BUNDLE_PATH, headers={"Authorization": "Bearer wrong"}).status_code == 401


def test_the_bundle_of_the_live_version_is_served_with_its_etag(client, store, seed):
    _seeded(store, seed)
    response = client.get(BUNDLE_PATH, headers=AUTH)
    assert response.status_code == 200
    assert response.headers["content-type"] == "application/gzip"
    assert response.headers["etag"].startswith('"v1-')


def test_opa_gets_304_while_nothing_changed_and_the_new_bundle_after_a_change(client, store, seed):
    _seeded(store, seed)
    etag = client.get(BUNDLE_PATH, headers=AUTH).headers["etag"]
    assert client.get(BUNDLE_PATH, headers={**AUTH, "If-None-Match": etag}).status_code == 304
    store.add_version(policy.from_seed(seed), "tester", "same content again", 1)
    changed = client.get(BUNDLE_PATH, headers={**AUTH, "If-None-Match": etag})
    assert changed.status_code == 200 and changed.headers["etag"].startswith('"v2-')


def test_without_any_version_there_is_no_bundle_and_the_pod_is_not_ready(client):
    assert client.get(BUNDLE_PATH, headers=AUTH).status_code == 503
    assert client.get("/readyz").status_code == 503


def test_while_postgres_is_down_the_last_bundle_is_still_served_and_the_pod_stays_ready(client, store, seed):
    _seeded(store, seed)
    before = client.get(BUNDLE_PATH, headers=AUTH)
    store.down = True
    during = client.get(BUNDLE_PATH, headers=AUTH)
    assert during.status_code == 200 and during.content == before.content
    assert client.get("/readyz").json() == {"status": "ok", "live_version": 1, "revision": "v1"}


def test_postgres_down_before_any_bundle_means_nothing_to_serve(client, store, seed):
    _seeded(store, seed)
    store.down = True
    assert client.get(BUNDLE_PATH, headers=AUTH).status_code == 503


def test_an_empty_token_is_refused_at_start(store, keypair):
    with pytest.raises(ValueError):
        create_app(store, keypair[0], "")


def test_with_the_sync_the_bundle_serves_the_members_of_the_last_snapshot(store, seed, keypair):
    import gzip
    import io
    import json
    import tarfile

    from aml_access_console.sync import SyncStatus

    content = policy.from_seed(seed)
    store.add_version(content.with_role_sources(policy.default_role_sources(content.roles)), "seed", "v1", None)
    store.add_snapshot({**content.roles, "analyst": ["analyst3@aml.local"]}, [], {})
    client = TestClient(create_app(store, keypair[0], TOKEN, sync_status=SyncStatus()))
    response = client.get(BUNDLE_PATH, headers=AUTH)
    assert response.headers["etag"].startswith('"v1.m1-')
    with tarfile.open(fileobj=io.BytesIO(gzip.decompress(response.content))) as tar:
        data = json.loads(tar.extractfile("/data.json").read())
    assert "roles" not in data and "role_sources" not in data   # since step C OPA has no roles (doc 14 s16.7)
    assert data["users"] == {} and data["groups"] == {}   # a snapshot written before the maps: empty, uc.rego fails closed


def test_the_bundle_serves_the_keycloak_users_and_groups_of_the_last_snapshot(store, seed, keypair):
    import gzip
    import io
    import json
    import tarfile

    from aml_access_console.sync import SyncStatus

    content = policy.from_seed(seed)
    store.add_version(content.with_role_sources(policy.default_role_sources(content.roles)), "seed", "v1", None)
    maps = {"users": {"carol": "carol@aml.local"}, "groups": {"grp_reporting": ["carol"]}}
    store.add_snapshot(dict(content.roles), [], {}, maps)
    client = TestClient(create_app(store, keypair[0], TOKEN, sync_status=SyncStatus()))
    with tarfile.open(fileobj=io.BytesIO(gzip.decompress(client.get(BUNDLE_PATH, headers=AUTH).content))) as tar:
        data = json.loads(tar.extractfile("/data.json").read())
        manifest = json.loads(tar.extractfile("/.manifest").read())
    assert data["users"] == maps["users"] and data["groups"] == maps["groups"]
    assert {"users", "groups"} <= set(manifest["roots"])


def test_metrics_show_the_served_revision_and_the_requests_of_opa(client, store, seed):
    _seeded(store, seed)
    client.get(BUNDLE_PATH, headers=AUTH)
    client.get(BUNDLE_PATH)
    text = client.get("/metrics").text
    assert "access_console_live_version 1" in text
    assert 'access_console_bundle_requests_total{code="200"} 1' in text
    assert 'access_console_bundle_requests_total{code="401"} 1' in text
    # Counts and times only: no role, catalog or member of the policy.
    assert "aml_" not in text.replace("access_console_", "") and "@aml.local" not in text and "svc-" not in text


def test_metrics_count_the_role_entries_that_opa_no_longer_reads(client, store, seed, repo_seed):
    store.add_version(policy.from_seed(seed), "seed", "v1", None)        # a role-era version
    client.get(BUNDLE_PATH, headers=AUTH)
    text = client.get("/metrics").text
    assert "access_console_live_role_entries 39" in text
    store.add_version(policy.from_seed(repo_seed), "seed", "v2", 1)
    client.get(BUNDLE_PATH, headers=AUTH)
    assert "access_console_live_role_entries 0" in client.get("/metrics").text
