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
        conn.execute("DROP TABLE IF EXISTS change_event, policy_version CASCADE")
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
