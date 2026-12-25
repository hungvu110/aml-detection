"""The real PostgresStore. Runs only with ACCESS_CONSOLE_TEST_PG, a throwaway database: its two tables are dropped first."""

import os
from datetime import timedelta

import pytest

from aml_access_console import policy
from aml_access_console.store import Conflict, DecisionQuery, PostgresStore

DSN = os.environ.get("ACCESS_CONSOLE_TEST_PG")
pytestmark = pytest.mark.skipif(not DSN, reason="ACCESS_CONSOLE_TEST_PG is not set")


@pytest.fixture
def pg():
    import psycopg

    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute("DROP TABLE IF EXISTS policy_draft, change_event, policy_version, decision_log, audit_export CASCADE")
    store = PostgresStore(DSN)
    store.migrate()
    store.migrate()  # idempotent
    return store


def test_versions_follow_each_other_and_the_live_one_is_the_last(pg, seed):
    content = policy.from_seed(seed)
    assert pg.live() is None
    assert pg.add_version(content, "owner", "import", None).version == 1
    assert pg.add_version(content, "admin1", "again", 1).version == 2
    live = pg.live()
    assert live.version == 2 and live.based_on == 1 and live.content == content


def test_a_draft_on_an_old_version_is_refused(pg, seed):
    content = policy.from_seed(seed)
    pg.add_version(content, "owner", "import", None)
    pg.add_version(content, "admin1", "first apply", 1)
    with pytest.raises(Conflict):
        pg.add_version(content, "admin2", "late apply", 1)


def test_versions_and_events_cannot_be_changed_or_removed(pg, seed):
    import psycopg

    pg.add_version(policy.from_seed(seed), "owner", "import", None)
    with psycopg.connect(DSN, autocommit=True) as conn:
        for sql in ("UPDATE policy_version SET reason = 'x'", "DELETE FROM policy_version",
                    "TRUNCATE policy_version CASCADE", "DELETE FROM change_event"):
            with pytest.raises(psycopg.errors.RaiseException, match="append-only"):
                conn.execute(sql)
        assert conn.execute("SELECT actor, kind, version FROM change_event").fetchall() == [("owner", "apply", 1)]


def test_snapshots_follow_each_other_are_logged_and_cannot_be_changed(pg):
    import psycopg

    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute("DROP TABLE IF EXISTS identity_snapshot")
    pg.migrate()
    assert pg.latest_snapshot() is None
    first = pg.add_snapshot({"analyst": ["a@aml.local"]}, [], {})
    second = pg.add_snapshot({"analyst": ["a@aml.local", "b@aml.local"]}, ["a flag"],
                             {"analyst": {"added": ["b@aml.local"], "removed": []}})
    assert (first.seq, second.seq) == (1, 2)
    latest = pg.latest_snapshot()
    assert latest.membership == {"analyst": ["a@aml.local", "b@aml.local"]} and latest.flags == ["a flag"]
    with psycopg.connect(DSN, autocommit=True) as conn:
        with pytest.raises(psycopg.errors.RaiseException, match="append-only"):
            conn.execute("UPDATE identity_snapshot SET flags = '[]'")
        kinds = conn.execute("SELECT kind, actor FROM change_event WHERE kind = 'sync'").fetchall()
    assert kinds == [("sync", "keycloak-sync"), ("sync", "keycloak-sync")]


def test_a_snapshot_keeps_the_keycloak_users_and_groups_and_older_rows_have_none(pg):
    import psycopg

    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute("DROP TABLE IF EXISTS identity_snapshot")
        # a table as phase 2a made it, without the column: migrate adds it, the old row reads as None
        conn.execute("CREATE TABLE identity_snapshot (seq bigint PRIMARY KEY, at timestamptz NOT NULL DEFAULT now(),"
                     " membership jsonb NOT NULL, flags jsonb NOT NULL DEFAULT '[]'::jsonb, membership_sha256 text NOT NULL)")
        conn.execute("INSERT INTO identity_snapshot (seq, membership, membership_sha256) VALUES (1, '{}', 'x')")
    pg.migrate()
    assert pg.latest_snapshot().directory is None
    directory = {"users": {"carol": "carol@aml.local"}, "groups": {"grp_reporting": ["carol"]}}
    assert pg.add_snapshot({}, [], {}, directory).directory == directory
    assert pg.latest_snapshot().directory == directory


def test_an_apply_keeps_what_the_editor_checked_in_its_event(pg, seed):
    content = policy.from_seed(seed)
    pg.add_version(content, "owner", "import", None)
    pg.add_version(content, "admin1@aml.local", "doc 06 P4", 1, detail={"sensitive": True, "golden": "38/38"})
    event = pg.list_events(1)[0]
    assert event.kind == "apply" and event.version == 2 and event.actor == "admin1@aml.local"
    assert event.detail["sensitive"] is True and event.detail["golden"] == "38/38" and event.detail["reason"] == "doc 06 P4"


def test_a_draft_is_kept_per_editor_and_replaced_at_each_edit(pg, seed):
    content = policy.from_seed(seed)
    pg.add_version(content, "owner", "import", None)
    assert pg.get_draft("admin1@aml.local") is None
    pg.save_draft("admin1@aml.local", 1, content)
    changed = policy.parse({**content.to_data(), "denies": [
        {"name": "d", "roles": ["*"], "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]}]})
    pg.save_draft("admin1@aml.local", 1, changed)
    draft = pg.get_draft("admin1@aml.local")
    assert draft.based_on == 1 and [d.name for d in draft.content.denies] == ["d"]
    assert pg.get_draft("admin2@aml.local") is None
    pg.drop_draft("admin1@aml.local")
    assert pg.get_draft("admin1@aml.local") is None


def test_decisions_are_stored_once_searched_with_literal_filters_and_dropped_after_their_time(pg, opa_log):
    import psycopg

    now = opa_log.now
    first = opa_log.parsed(opa_log.event(1), opa_log.event(2, principal="svc-detect@aml.local", allow=True),
                           opa_log.event(3, principal="svc-detect@aml.local", allow=True, at=now - timedelta(hours=1)),
                           opa_log.event(4, at=now - timedelta(days=100)))
    assert pg.add_decisions(first) == 4
    assert pg.add_decisions(first[:2]) == 0                      # OPA sent them again
    assert pg.oldest_decision() < now - timedelta(days=99)
    since = now - timedelta(days=1)
    denied = pg.search_decisions(DecisionQuery(since=since, allowed=False))
    assert [d.decision_id for d in denied] == ["d-1"] and denied[0].resource_name == "aml_ibm.silver.transaction"
    assert len(pg.search_decisions(DecisionQuery(since=since, resource="ibm.silver"))) == 3
    assert pg.search_decisions(DecisionQuery(since=since, resource="ibm_silver")) == []   # _ is not a wildcard
    [use] = pg.machine_uses(since)
    assert (use.principal, use.privilege, use.times) == ("svc-detect@aml.local", "SELECT", 2)
    assert use.resource["parents"][1]["name"] == "aml_ibm"
    with psycopg.connect(DSN, autocommit=True) as conn:
        with pytest.raises(psycopg.errors.RaiseException, match="append-only"):
            conn.execute("UPDATE decision_log SET allowed = true")
    assert pg.drop_decisions_before(now - timedelta(days=90)) == 1


def test_a_review_sign_off_is_an_event_kept_with_its_detail_and_cannot_be_changed(pg, seed):
    import psycopg

    pg.add_version(policy.from_seed(seed), "owner", "import", None)
    assert pg.list_reviews() == []
    event = pg.add_review("mlro1@aml.local", 1, {"quarter": "2026-Q4", "report_sha256": "ab" * 32, "note": "ok"})
    assert (event.kind, event.actor, event.version) == ("review", "mlro1@aml.local", 1)
    [kept] = pg.list_reviews()
    assert kept.detail["quarter"] == "2026-Q4" and kept.at is not None
    with psycopg.connect(DSN, autocommit=True) as conn:
        with pytest.raises(psycopg.errors.RaiseException, match="append-only"):
            conn.execute("UPDATE change_event SET detail = '{}' WHERE kind = 'review'")


def test_the_archive_reads_each_stream_in_order_records_its_objects_and_old_decisions_wait_for_it(pg, seed, opa_log):
    import psycopg

    now = opa_log.now
    pg.add_version(policy.from_seed(seed), "owner", "import", None)
    pg.add_decisions(opa_log.parsed(opa_log.event(1, at=now - timedelta(days=100)), opa_log.event(2)))
    [(key, version)] = pg.rows_after("versions", 0, 10)
    assert key == 1 and version["created_by"] == "owner" and "grants" in version["content"]
    decided = pg.rows_after("decisions", 0, 10)
    assert [k for k, _ in decided] == [1, 2] and decided[0][1]["decision_id"] == "d-1"
    assert pg.rows_after("events", 0, 10) == []          # the apply event is younger than 5 minutes: not yet
    assert pg.drop_decisions_before(now - timedelta(days=90), exported_only=True) == 0   # d-1 is not archived yet
    pg.record_export("decisions", 1, 2, 2, "access-console/decisions/x.jsonl.gz", "ab" * 32)
    assert pg.exported_up_to("decisions") == 2 and pg.rows_after("decisions", 2, 10) == []
    assert pg.drop_decisions_before(now - timedelta(days=90), exported_only=True) == 1
    pg.add_decisions(opa_log.parsed(opa_log.event(3, at=now - timedelta(days=100))))    # after the last copy
    assert pg.drop_decisions_before(now - timedelta(days=90)) == 0      # the copy off: still kept, it was never archived
    with psycopg.connect(DSN, autocommit=True) as conn:
        with pytest.raises(psycopg.errors.RaiseException, match="append-only"):
            conn.execute("DELETE FROM audit_export")
