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

    def users(self):
        if self.down:
            raise KeycloakError("connection refused")
        found = {u["username"]: u for members in self.groups.values() for u in members}
        found.update({a["username"]: a for a in self.clients.values()})
        found.update({u["username"]: u for u in self.loose})
        return [found[n] for n in sorted(found)]

    loose: list = []   # users in no group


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
    roles_diff = {k: v for k, v in seeded.events[-1]["diff"].items() if k in seed["roles"]}
    assert roles_diff == {}  # the same members as written in the version; the maps are new, so they are all "added"
    assert seeded.events[-1]["diff"]["users"]["removed"] == []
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
    assert seeded.events[-1]["diff"] == {"analyst": {"added": ["analyst3@aml.local"], "removed": []},
                                         "users": {"added": ["analyst3"], "removed": []},
                                         "group grp_analyst": {"added": ["analyst3"], "removed": []}}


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
    assert seeded.snapshots[-1].membership["auditor"] == ["auditor1@aml.local"]  # the role auditor kept auditor1
    assert "grp_auditor" not in seeded.snapshots[-1].directory["groups"]        # the group itself is gone from the map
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


def test_without_role_sources_the_users_and_groups_are_still_read(store, seed):
    """Since step C no version needs role sources: the sync keeps the Keycloak maps, and no role members."""
    store.add_version(policy.from_seed(seed), "seed", "v1", None)
    snapshot = sync.sync_once(store, FakeDirectory(seed["roles"]), sync.SyncStatus())
    assert snapshot.membership == {} and snapshot.directory["groups"]["grp_analyst"] == ["analyst1", "analyst2"]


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



# --- the Keycloak maps of doc 14 s16.7: users by username, groups by name

def test_a_snapshot_keeps_every_user_and_group_of_the_realm(seeded, seed):
    directory = FakeDirectory(seed["roles"])
    directory.loose = [{"username": "carol", "email": "Carol@AML.local", "enabled": True}]
    snapshot = sync.sync_once(seeded, directory, sync.SyncStatus())
    users, groups = snapshot.directory["users"], snapshot.directory["groups"]
    assert users["analyst1"] == "analyst1@aml.local" and users["carol"] == "carol@aml.local"   # e-mails kept in lower case
    assert users["service-account-svc-pipeline"] == "svc-pipeline@aml.local"
    assert groups["grp_analyst"] == ["analyst1", "analyst2"] and groups["grp_unused"] == []


def test_a_user_who_cannot_be_matched_is_left_out_of_the_maps_and_listed(seeded, seed):
    directory = FakeDirectory(seed["roles"])
    directory.groups["grp_analyst"] += [{"username": "off", "email": "off@aml.local", "enabled": False},
                                         {"username": "mailless", "enabled": True}]
    status = sync.SyncStatus()
    snapshot = sync.sync_once(seeded, directory, status)
    assert "off" not in snapshot.directory["users"] and "mailless" not in snapshot.directory["users"]
    assert snapshot.directory["groups"]["grp_analyst"] == ["analyst1", "analyst2"]
    assert "off (disabled)" in status.left_out and "mailless (no e-mail)" in status.left_out
    assert any("analyst: user mailless has no e-mail" in f for f in status.flags)   # the role path flags it, as before


def test_a_new_user_in_no_role_still_makes_a_new_snapshot(seeded, seed):
    directory = FakeDirectory(seed["roles"])
    sync.sync_once(seeded, directory, sync.SyncStatus())
    directory.loose = [{"username": "carol", "email": "carol@aml.local", "enabled": True}]
    snapshot = sync.sync_once(seeded, directory, sync.SyncStatus())
    assert snapshot is not None and snapshot.directory["users"]["carol"] == "carol@aml.local"
    assert seeded.events[-1]["diff"]["users"] == {"added": ["carol"], "removed": []}
    assert sync.sync_once(seeded, directory, sync.SyncStatus()) is None


def test_a_group_change_alone_makes_a_new_snapshot_with_its_diff(seeded, seed):
    directory = FakeDirectory(seed["roles"])
    directory.loose = [{"username": "carol", "email": "carol@aml.local", "enabled": True}]
    sync.sync_once(seeded, directory, sync.SyncStatus())
    directory.groups["grp_reporting"] = [{"username": "carol", "email": "carol@aml.local", "enabled": True}]
    sync.sync_once(seeded, directory, sync.SyncStatus())
    assert seeded.events[-1]["diff"]["group grp_reporting"] == {"added": ["carol"], "removed": []}


def test_no_users_at_all_after_some_is_refused_and_the_maps_are_kept(seeded, seed):
    directory = FakeDirectory(seed["roles"])
    first = sync.sync_once(seeded, directory, sync.SyncStatus())
    directory.users = lambda: []
    with pytest.raises(sync.SyncRefused, match="no user"):
        sync.sync_once(seeded, directory, sync.SyncStatus())
    assert seeded.latest_snapshot() == first


def test_a_failed_read_of_the_maps_keeps_the_last_ones_and_still_writes_the_role_changes(seeded, seed):
    directory = FakeDirectory(seed["roles"])
    first = sync.sync_once(seeded, directory, sync.SyncStatus())

    def down():
        raise KeycloakError("GET /users: timed out")

    directory.users = down
    directory.groups["grp_analyst"] = directory.groups["grp_analyst"][:1]   # analyst2 leaves: the role must lose them
    status = sync.SyncStatus()
    snapshot = sync.sync_once(seeded, directory, status)
    assert snapshot.membership["analyst"] == ["analyst1@aml.local"]
    assert snapshot.directory == first.directory
    assert any("users and groups could not be read" in f for f in status.flags)


def test_an_email_change_shows_in_the_diff(seeded, seed):
    directory = FakeDirectory(seed["roles"])
    directory.loose = [{"username": "carol", "email": "carol@aml.local", "enabled": True}]
    sync.sync_once(seeded, directory, sync.SyncStatus())
    directory.loose = [{"username": "carol", "email": "carol@other.local", "enabled": True}]
    sync.sync_once(seeded, directory, sync.SyncStatus())
    assert seeded.events[-1]["diff"]["user carol"] == {"added": ["carol@other.local"], "removed": ["carol@aml.local"]}


def test_a_group_the_live_version_names_but_keycloak_lacks_is_flagged(store, seed):
    content = policy.from_seed(seed)
    content = content.with_role_sources(policy.default_role_sources(content.roles))
    data = content.to_data()
    data["denies"] = [{"name": "g", "groups": ["grp_gone"], "catalogs": ["aml_ibm"], "schema": "*", "privileges": ["*"]}]
    store.add_version(policy.parse(data), "seed", "v1", None)
    status = sync.SyncStatus()
    sync.sync_once(store, FakeDirectory(seed["roles"]), status)
    assert any("grp_gone" in f and "not found in Keycloak" in f for f in status.flags)


def test_no_human_user_left_is_refused_even_when_service_accounts_remain(seeded, seed):
    directory = FakeDirectory(seed["roles"])
    first = sync.sync_once(seeded, directory, sync.SyncStatus())
    directory.users = lambda: list(directory.clients.values())   # /users came back empty; only the clients answered
    with pytest.raises(sync.SyncRefused, match="no user"):
        sync.sync_once(seeded, directory, sync.SyncStatus())
    assert seeded.latest_snapshot() == first


# --- step C: no role keeps last members any more, so the sync guards the groups itself

def test_groups_that_all_come_back_empty_are_refused(store, repo_seed, seed):
    store.add_version(policy.from_seed(repo_seed), "seed", "v1", None)
    directory = FakeDirectory(seed["roles"])
    first = sync.sync_once(store, directory, sync.SyncStatus())
    directory.loose = [u for members in directory.groups.values() for u in members]   # the users are still there
    for name in directory.groups:
        directory.groups[name] = []
    with pytest.raises(sync.SyncRefused, match="every group"):
        sync.sync_once(store, directory, sync.SyncStatus())
    assert store.latest_snapshot() == first


def test_a_group_named_by_a_fixed_deny_keeps_its_last_members_when_keycloak_loses_it(store, repo_seed, seed):
    store.add_version(policy.from_seed(repo_seed), "seed", "v1", None)
    directory = FakeDirectory(seed["roles"])
    fixed = repo_seed["fixed_denies"]
    sync.sync_once(store, directory, sync.SyncStatus(), fixed)
    del directory.groups["grp_investigator"]
    status = sync.SyncStatus()
    snapshot = sync.sync_once(store, directory, status, fixed)
    assert snapshot is None or snapshot.directory["groups"]["grp_investigator"] == ["investigator1", "investigator2"]
    assert store.latest_snapshot().directory["groups"]["grp_investigator"] == ["investigator1", "investigator2"]
    assert any("grp_investigator" in f and "last members" in f for f in status.flags)
