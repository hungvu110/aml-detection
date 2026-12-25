import pytest

from aml_access_console import policy, sync
from aml_access_console.keycloak import KeycloakError
from aml_access_console.policy import RoleSource


class FakeDirectory:
    """Keycloak as the realm aml holds it: one group grp_X per human role, one client per svc-* identity."""

    def __init__(self, roles: dict[str, list[str]]):
        self.groups = {f"grp_{r}": [{"username": e.split("@")[0], "email": e, "enabled": True} for e in members]
                       for r, members in roles.items() if not r.startswith("svc-")}
        self.clients = {r: {"username": f"service-account-{r}", "email": members[0], "enabled": True}
                        for r, members in roles.items() if r.startswith("svc-")}
        self.down = False

    def group_members(self, group):
        if self.down:
            raise KeycloakError("connection refused")
        return None if group not in self.groups else list(self.groups[group])

    def group_names(self):
        return sorted(self.groups) + ["grp_unused"]

    def service_account(self, client_id):
        if self.down:
            raise KeycloakError("connection refused")
        return self.clients.get(client_id)


@pytest.fixture
def seeded(store, seed):
    content = policy.from_seed(seed)
    store.add_version(content, "seed", "v1", None)
    store.add_version(content.with_role_sources(policy.default_role_sources(content.roles)), "seed", "sources", 1)
    return store


def test_the_convention_maps_every_role_of_the_seed(seed):
    sources = policy.default_role_sources(seed["roles"])
    assert sources["analyst"] == RoleSource(group="grp_analyst")
    assert sources["svc-pipeline"] == RoleSource(client="svc-pipeline")
    assert set(sources) == set(seed["roles"])


def test_the_first_sync_of_the_realm_gives_exactly_the_members_of_version_1(seeded, seed):
    status = sync.SyncStatus()
    snapshot = sync.sync_once(seeded, FakeDirectory(seed["roles"]), status)
    assert snapshot.membership == {r: sorted(m) for r, m in seed["roles"].items()}
    assert seeded.events[-1]["diff"] == {}  # the same members as written in the version
    assert status.flags == [] and status.last_success > 0


def test_nothing_is_written_while_the_members_do_not_change(seeded, seed):
    directory = FakeDirectory(seed["roles"])
    sync.sync_once(seeded, directory, sync.SyncStatus())
    assert sync.sync_once(seeded, directory, sync.SyncStatus()) is None
    assert len(seeded.snapshots) == 1


def test_a_new_member_makes_a_new_snapshot_with_its_diff(seeded, seed):
    directory = FakeDirectory(seed["roles"])
    sync.sync_once(seeded, directory, sync.SyncStatus())
    directory.groups["grp_analyst"].append({"username": "analyst3", "email": "analyst3@aml.local", "enabled": True})
    snapshot = sync.sync_once(seeded, directory, sync.SyncStatus())
    assert "analyst3@aml.local" in snapshot.membership["analyst"]
    assert seeded.events[-1]["diff"] == {"analyst": {"added": ["analyst3@aml.local"], "removed": []}}


def test_a_disabled_user_or_one_without_an_email_is_left_out_with_a_flag(seeded, seed):
    directory = FakeDirectory(seed["roles"])
    directory.groups["grp_analyst"][0]["enabled"] = False
    directory.groups["grp_admin"].append({"username": "noemail", "enabled": True})
    status = sync.SyncStatus()
    snapshot = sync.sync_once(seeded, directory, status)
    assert "analyst1@aml.local" not in snapshot.membership["analyst"]
    assert any("disabled" in f for f in status.flags) and any("no e-mail" in f for f in status.flags)


def test_a_missing_group_keeps_its_last_members(seeded, seed):
    directory = FakeDirectory(seed["roles"])
    sync.sync_once(seeded, directory, sync.SyncStatus())
    del directory.groups["grp_auditor"]
    status = sync.SyncStatus()
    sync.sync_once(seeded, directory, status)
    assert len(seeded.snapshots) == 1  # nothing changed: auditor kept auditor1
    assert any("grp_auditor not found" in f for f in status.flags)


def test_a_missing_or_disabled_service_account_keeps_the_machine_identity(seeded, seed):
    directory = FakeDirectory(seed["roles"])
    del directory.clients["svc-pipeline"]
    directory.clients["svc-detect"]["enabled"] = False
    status = sync.SyncStatus()
    snapshot = sync.sync_once(seeded, directory, status)
    assert snapshot.membership["svc-pipeline"] == ["svc-pipeline@aml.local"]
    assert snapshot.membership["svc-detect"] == ["svc-detect@aml.local"]
    assert len([f for f in status.flags if "service account" in f]) == 2


def test_every_group_empty_at_once_is_refused(seeded, seed):
    directory = FakeDirectory(seed["roles"])
    directory.groups = {name: [] for name in directory.groups}  # the groups are there, but no member comes back
    with pytest.raises(sync.SyncRefused):
        sync.sync_once(seeded, directory, sync.SyncStatus())
    assert seeded.snapshots == []


def test_one_group_emptied_is_a_normal_change(seeded, seed):
    directory = FakeDirectory(seed["roles"])
    directory.groups["grp_mlro"] = []
    snapshot = sync.sync_once(seeded, directory, sync.SyncStatus())
    assert snapshot.membership["mlro"] == []


def test_without_role_sources_nothing_is_read(store, seed):
    store.add_version(policy.from_seed(seed), "seed", "v1", None)
    assert sync.sync_once(store, FakeDirectory(seed["roles"]), sync.SyncStatus()) is None


def test_the_loop_counts_an_unreachable_keycloak_and_keeps_going(seeded, seed):
    import threading

    directory = FakeDirectory(seed["roles"])
    directory.down = True
    status, stop = sync.SyncStatus(), threading.Event()
    calls = {"n": 0}

    def wait(seconds):
        calls["n"] += 1
        if calls["n"] >= 2:
            stop.set()
        return False

    status.wake.wait = wait
    sync.run(seeded, directory, status, stop, every=0)
    assert status.errors_total == 2 and "connection refused" in status.last_error
    assert seeded.snapshots == []


def test_groups_that_no_role_reads_are_listed(seeded, seed):
    status = sync.SyncStatus()
    sync.sync_once(seeded, FakeDirectory(seed["roles"]), status)
    assert status.unmapped_groups == ["grp_unused"]


def test_sync_now_wakes_the_loop_at_once(seeded, seed):
    import threading
    import time

    status, stop = sync.SyncStatus(), threading.Event()
    directory = FakeDirectory(seed["roles"])
    worker = threading.Thread(target=sync.run, args=(seeded, directory, status, stop, 3600), daemon=True)
    worker.start()
    time.sleep(0.3)
    directory.groups["grp_analyst"].append({"username": "analyst3", "email": "analyst3@aml.local", "enabled": True})
    status.wake.set()
    deadline = time.time() + 5
    while len(seeded.snapshots) < 2 and time.time() < deadline:
        time.sleep(0.05)
    stop.set()
    status.wake.set()
    assert len(seeded.snapshots) == 2


def test_a_read_that_works_again_after_a_failure_is_seen_as_recovered(seeded, seed):
    """At a restart the console may come up before Keycloak: the failure is kept with its time, and the next good read
    comes after it, so the page can say the sync works again instead of showing the old error as if it still failed."""
    import threading

    directory = FakeDirectory(seed["roles"])
    directory.down = True
    status, stop = sync.SyncStatus(), threading.Event()
    calls = {"n": 0}

    def wait(seconds):
        calls["n"] += 1
        directory.down = False
        if calls["n"] >= 2:
            stop.set()
        return False

    status.wake.wait = wait
    sync.run(seeded, directory, status, stop, every=0)
    assert status.errors_total == 1 and status.last_failure > 0
    assert status.last_success >= status.last_failure and not status.failing


def test_a_snapshot_that_cannot_be_written_is_not_a_good_read(seeded, seed, monkeypatch):
    directory = FakeDirectory(seed["roles"])
    sync.sync_once(seeded, directory, sync.SyncStatus())
    directory.groups["grp_analyst"].append({"username": "analyst3", "email": "analyst3@aml.local", "enabled": True})

    def down(*args):
        raise RuntimeError("postgres is down")

    monkeypatch.setattr(seeded, "add_snapshot", down)
    status = sync.SyncStatus()
    with pytest.raises(RuntimeError):
        sync.sync_once(seeded, directory, status)
    assert status.last_success == 0.0
