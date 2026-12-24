"""The real PostgresStore. Runs only with ACCESS_CONSOLE_TEST_PG, a throwaway database: its two tables are dropped first."""

import os

import pytest

from aml_access_console import policy
from aml_access_console.store import Conflict, PostgresStore

DSN = os.environ.get("ACCESS_CONSOLE_TEST_PG")
pytestmark = pytest.mark.skipif(not DSN, reason="ACCESS_CONSOLE_TEST_PG is not set")


@pytest.fixture
def pg():
    import psycopg

    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute("DROP TABLE IF EXISTS policy_draft, change_event, policy_version CASCADE")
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
