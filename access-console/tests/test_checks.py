"""The checks of a draft (web/checks.py): impact, G1 with a fake and with the real opa binary, G2, G3, G5."""

import json
import os
import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from aml_access_console import policy
from aml_access_console.decisions import Decision
from aml_access_console.web import checks
from aml_access_console.web.editor import edit
from aml_access_console.web.lockout import MachineLockout, Replay
from aml_access_console.web.views import entry_id

REPO = Path(__file__).resolve().parents[2]
OPA_CHART = REPO / "deploy" / "helm" / "opa"
ADMIN = "admin1@aml.local"


def all_right(_data):
    return 38, []


@pytest.fixture
def live(seed):
    return policy.from_seed(seed)


def add(content, kind, entry):
    return edit(content, kind, "save", entry)


def remove(content, kind, match):
    target = next(entry_id(row) for row in content.to_data()[kind] if match(row))
    return edit(content, kind, "remove", None, target)


def test_a_grant_added_names_who_gains_what_and_warns_on_the_labels(live, identities):
    draft = add(live, "grants", {"users": ["service-account-svc-eval"], "catalogs": ["aml_labels"], "schema": "*",
                                 "privileges": ["SELECT"]})
    result = checks.check_draft(live, draft, ADMIN, live.roles, all_right, maps=identities)
    assert result.changed and not result.blocked
    assert result.impact == ["user service-account-svc-eval (1 account(s)) gain SELECT on aml_labels · *"]
    assert result.sensitive and result.warnings[0].startswith("G5")


def test_a_draft_equal_to_live_changes_nothing(live):
    result = checks.check_draft(live, live, ADMIN, live.roles, all_right)
    assert not result.changed and not result.sensitive and result.golden_total == 38


def test_an_admin_cannot_grant_a_role_they_belong_to(live):
    draft = add(live, "grants", {"role": "admin", "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]})
    assert any(line.startswith("G3") for line in checks.check_draft(live, draft, ADMIN, live.roles, all_right).blocked)
    outsider = checks.check_draft(live, draft, "mlro1@aml.local", live.roles, all_right)
    assert not any(line.startswith("G3") for line in outsider.blocked)


def test_an_admin_cannot_lift_a_deny_on_their_role_nor_except_themselves(live):
    deny = {"name": "no-gold", "why": "test", "roles": ["admin"], "catalogs": ["aml_ibm"], "schema": "gold",
            "privileges": ["SELECT"]}
    with_deny = add(live, "denies", deny)
    lifted = remove(with_deny, "denies", lambda d: d["name"] == "no-gold")
    assert any(b.startswith("G3") for b in checks.check_draft(with_deny, lifted, ADMIN, live.roles, all_right).blocked)
    narrowed = edit(with_deny, "denies", "save", {**deny, "roles": ["mlro"]}, entry_id(with_deny.to_data()["denies"][0]))
    assert any(b.startswith("G3") for b in checks.check_draft(with_deny, narrowed, ADMIN, live.roles, all_right).blocked)

    everyone = add(live, "denies", {**deny, "roles": ["*"]})
    excepted = edit(everyone, "denies", "save", {**deny, "roles": ["*"], "except_roles": ["admin"]},
                    entry_id(everyone.to_data()["denies"][0]))
    assert any(b.startswith("G3") for b in checks.check_draft(everyone, excepted, ADMIN, live.roles, all_right).blocked)
    # A deny for everyone may be lifted by an admin: else no admin could ever remove one.
    lifted_all = remove(everyone, "denies", lambda d: d["name"] == "no-gold")
    assert not checks.check_draft(everyone, lifted_all, ADMIN, live.roles, all_right).blocked


def test_a_machine_identity_losing_a_grant_needs_a_confirmation(live):
    draft = remove(live, "grants", lambda g: g["role"] == "svc-eval" and g["catalogs"] == ["aml_shared"])
    result = checks.check_draft(live, draft, ADMIN, live.roles, all_right)
    assert result.needs_confirmation and result.needs_confirmation[0].startswith("G2: svc-eval loses SELECT")
    assert not result.blocked


def test_golden_questions_that_change_or_cannot_run_block_apply(live, identities):
    draft = add(live, "grants", {"groups": ["grp_auditor"], "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]})
    wrong = checks.check_draft(live, draft, ADMIN, live.roles, lambda data: (38, ["auditor reads no gold"]), maps=identities)
    assert wrong.blocked == ["G1 golden question changes its answer: auditor reads no gold"]

    def broken(_data):
        raise checks.GoldenUnavailable("no opa")
    assert checks.check_draft(live, draft, ADMIN, live.roles, broken, maps=identities).blocked == ["G1: no opa"]


def test_the_golden_questions_are_asked_with_the_written_test_principals(live):
    """Not with the members read from Keycloak: a principal missing from its group would make "may not" pass for nothing."""
    seen = {}

    def spy(data):
        seen.update(data)
        return 38, []
    checks.check_draft(live, live, ADMIN, {**live.roles, "analyst": ["someone@aml.local"]}, spy)
    # No roles since step C; G1 (OpaGolden) puts the users and groups of the realm file in place of the snapshot's.
    assert "roles" not in seen and set(seen) == set(policy.ROOTS) and seen["users"] == {}


def test_a_grant_that_starts_later_is_checked_at_its_start(live, identities):
    now = datetime(2027, 1, 1, tzinfo=timezone.utc)
    draft = add(live, "grants", {"groups": ["grp_auditor"], "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["MODIFY"],
                                 "valid_from": "2027-01-02T00:00:00Z", "valid_until": "2027-01-03T00:00:00Z"})
    asked = []

    def golden(data):
        active = any(g.get("groups") == ["grp_auditor"] and g["privileges"] == ["MODIFY"] for g in data["grants"])
        asked.append(active)
        assert all("valid_from" not in g and "valid_until" not in g for g in data["grants"])
        return 38, ["auditor reads no gold"] if active else []
    result = checks.check_draft(live, draft, ADMIN, live.roles, golden, now=now, maps=identities)
    assert asked == [False, True, False]  # now, at its start, at its end
    assert result.blocked == ["G1 golden question changes its answer: auditor reads no gold (from 2027-01-02T00:00:00+00:00)"]


def _opa() -> str | None:
    return os.environ.get("ACCESS_CONSOLE_TEST_OPA") or shutil.which("opa")


@pytest.fixture
def real_golden(tmp_path, repo_seed):
    opa = _opa()
    if not opa:
        pytest.skip("no opa binary (ACCESS_CONSOLE_TEST_OPA)")
    rego = tmp_path / "policy"
    rego.mkdir()
    shutil.copyfile(OPA_CHART / "files" / "uc.rego", rego / "uc.rego")
    # bootstrap.json as the OPA chart renders it with bundle.enabled (templates/configmap.yaml)
    (rego / "bootstrap.json").write_text(json.dumps({key: repo_seed[key] for key in policy.GIT_ONLY}))
    return checks.OpaGolden(opa, rego, OPA_CHART / "tests")


@pytest.fixture
def today(repo_seed):
    """The seed of the repo since step C: grants by Keycloak users and groups."""
    return policy.from_seed(repo_seed)


def test_the_real_opa_answers_every_golden_question_for_the_live_data(today, real_golden):
    total, wrong = real_golden(today.bundle_data())
    assert total >= 30 and wrong == []


def test_the_real_opa_names_the_golden_questions_a_draft_breaks(live, real_golden):
    draft = remove(live, "grants", lambda g: g["role"] == "analyst" and "aml_labels" in g["catalogs"])
    _, wrong = real_golden(draft.bundle_data())
    assert "P4: analyst reads labels" in wrong


def test_the_first_real_change_keeps_every_golden_answer(today, real_golden, identities):
    """svc-eval reads aml_labels (doc 06 P4): what the editor's first real change adds."""
    draft = add(today, "grants", {"users": ["service-account-svc-eval"], "catalogs": ["aml_labels"], "schema": "*",
                                  "privileges": ["SELECT"]})
    result = checks.check_draft(today, draft, ADMIN, {}, real_golden, maps=identities)
    assert result.blocked == [] and result.golden_wrong == [] and result.sensitive


def test_without_its_files_the_golden_run_fails_closed(tmp_path):
    golden = checks.OpaGolden("/nonexistent/opa", tmp_path, tmp_path)
    with pytest.raises(checks.GoldenUnavailable):
        golden({})


def test_the_real_opa_catches_a_grant_that_breaks_a_golden_question_only_tomorrow(today, real_golden, identities):
    draft = add(today, "grants", {"users": ["service-account-svc-detect"], "catalogs": ["aml_labels"], "schema": "*",
                                  "privileges": ["USE_CATALOG"], "valid_from": "2099-01-01T00:00:00Z"})
    result = checks.check_draft(today, draft, "mlro1@aml.local", {}, real_golden, maps=identities)
    assert result.golden_wrong == ["T2: detection never sees the labels catalog (from 2099-01-01T00:00:00+00:00)"]


def without_detect_silver(live):
    return remove(live, "grants", lambda g: (g.get("role") == "svc-detect" or g.get("users") == ["service-account-svc-detect"])
                  and g["schema"] == "silver")


def replayed(state="done", refused=(), reason=""):
    def lockout(live_now, draft_moments):
        lockout.asked = (live_now, draft_moments)
        return Replay(state, asked=3, refused=list(refused), reason=reason)
    return lockout


def test_a_machine_identity_losing_a_grant_needs_a_confirmation_even_when_the_replay_finds_nothing(live):
    lockout = replayed()
    result = checks.check_draft(live, without_detect_silver(live), ADMIN, live.roles, all_right, lockout=lockout)
    assert result.replay.state == "done"
    assert [line[:28] for line in result.needs_confirmation] == ["G2: svc-detect loses SELECT "]
    live_now, draft_moments = lockout.asked
    assert live_now["roles"]["svc-detect"] == live.roles["svc-detect"] and len(draft_moments) == 1


def test_the_replay_adds_what_the_draft_refuses_and_a_failed_replay_asks_too(live):
    draft = add(live, "denies", {"name": "no-silver", "why": "test", "roles": ["*"], "except_roles": [],
                                 "catalogs": ["aml_ibm"], "schema": "silver", "privileges": ["*"]})
    line = "svc-detect@aml.local used SELECT on aml_ibm.silver.transaction 2 time(s); the draft refuses it"
    refused = checks.check_draft(live, draft, ADMIN, live.roles, all_right, lockout=replayed(refused=[line]))
    assert refused.needs_confirmation == [f"G2: {line}: confirm that the job no longer needs it"]
    failed = checks.check_draft(live, draft, ADMIN, live.roles, all_right, lockout=replayed("failed", reason="no opa"))
    assert failed.needs_confirmation[0].startswith("G2: last week's machine questions could not be asked again (no opa)")
    assert checks.check_draft(live, draft, ADMIN, live.roles, all_right, lockout=replayed("too_few_days")).needs_confirmation == []


def test_an_unchanged_draft_replays_nothing(live):
    lockout = replayed()
    assert checks.check_draft(live, live, ADMIN, live.roles, all_right, lockout=lockout).replay is None


def logged(store, opa_log, *uses):
    resource = opa_log.parsed(opa_log.event(0))[0].resource
    store.add_decisions([Decision(f"u-{i}", at, principal, privilege, resource, True, "v3.m1")
                         for i, (at, principal, privilege) in enumerate(uses)])


def test_the_replay_waits_for_7_days_of_decision_logs(store, live, opa_log, tmp_path):
    logged(store, opa_log, (opa_log.now - timedelta(days=2), "svc-detect@aml.local", "SELECT"))
    data = live.bundle_data()
    assert MachineLockout("/nonexistent/opa", tmp_path)(store, data, [(opa_log.now, data)], opa_log.now).state == \
        "too_few_days"


def test_a_replay_that_cannot_read_the_logs_says_so(store, live, opa_log, tmp_path):
    store.down = True
    data = live.bundle_data()
    replay = MachineLockout("/nonexistent/opa", tmp_path)(store, data, [(opa_log.now, data)], opa_log.now)
    assert replay.state == "failed" and "cannot be read" in replay.reason


@pytest.fixture
def machine_week(store, opa_log):
    now = opa_log.now
    logged(store, opa_log, (now - timedelta(days=30), "svc-pipeline@aml.local", "SELECT"),   # older than 7 days
           (now - timedelta(days=1), "svc-detect@aml.local", "SELECT"),
           (now - timedelta(hours=2), "svc-detect@aml.local", "SELECT"),
           (now - timedelta(hours=1), "analyst1@aml.local", "SELECT"))                       # not a machine
    return now


def test_the_real_opa_names_the_machine_use_that_a_draft_would_refuse(store, today, machine_week, real_golden, identities):
    now, lockout = machine_week, MachineLockout(real_golden.opa, real_golden.rego_dir)
    data = today.bundle_data(None, identities["users"], identities["groups"])
    assert lockout(store, data, [(now, data)], now).refused == []
    draft = without_detect_silver(today).bundle_data(None, identities["users"], identities["groups"])
    replay = lockout(store, data, [(now, draft)], now)
    assert replay.asked == 1
    [line] = replay.refused
    assert line.startswith("svc-detect@aml.local used SELECT on aml_ibm.silver.transaction 2 time(s) in the last 7 days")


def test_the_real_opa_reports_only_what_live_allows_and_the_draft_refuses(store, live, machine_week, real_golden):
    now, lockout = machine_week, MachineLockout(real_golden.opa, real_golden.rego_dir)
    already = without_detect_silver(live).bundle_data()   # live refuses it already: nothing new to confirm
    assert lockout(store, already, [(now, already)], now).refused == []


def test_the_real_opa_catches_a_machine_grant_that_ends_tomorrow(store, today, machine_week, real_golden, identities):
    now = machine_week
    grant = next(g for g in today.to_data()["grants"]
                 if g.get("users") == ["service-account-svc-detect"] and g["schema"] == "silver")
    ending = add(without_detect_silver(today), "grants", {**grant, "valid_until": (now + timedelta(days=1)).isoformat()})
    result = checks.check_draft(today, ending, ADMIN, {}, all_right, now=now, maps=identities,
                                lockout=lambda live_now, moments: MachineLockout(real_golden.opa, real_golden.rego_dir)(
                                    store, live_now, moments, now))
    [line] = result.replay.refused
    assert "the draft refuses it from " in line


# --- grants and denies that name Keycloak users or groups (doc 14 s16.7)

MAPS = {"users": {"admin1": "admin1@aml.local", "carol": "carol@aml.local", "dave": "dave@aml.local",
                  "service-account-svc-eval": "svc-eval@aml.local"},
        "groups": {"grp_admin": ["admin1"], "grp_reporting": ["carol", "dave"], "grp_eval": ["service-account-svc-eval"]}}


def _gold(**subjects):
    return {"catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"], **subjects}


def test_a_group_grant_names_who_it_reaches_and_one_to_the_editor_is_a_self_grant(live):
    draft = add(live, "grants", _gold(groups=["grp_reporting"]))
    result = checks.check_draft(live, draft, ADMIN, live.roles, all_right, maps=MAPS)
    assert result.impact == ["group grp_reporting (2 account(s)) gain SELECT on aml_ibm · gold"] and not result.blocked
    for subjects in ({"groups": ["grp_admin"]}, {"users": ["admin1"]}):
        result = checks.check_draft(live, add(live, "grants", _gold(**subjects)), ADMIN, live.roles, all_right, maps=MAPS)
        assert any(b.startswith("G3 self-grant") for b in result.blocked), subjects


def test_a_machine_that_loses_a_user_or_group_grant_needs_the_confirmation(live):
    for subjects in ({"users": ["service-account-svc-eval"]}, {"groups": ["grp_eval"]}):
        with_it = add(live, "grants", _gold(**subjects))
        result = checks.check_draft(with_it, live, ADMIN, live.roles, all_right, maps=MAPS)
        assert any(c.startswith("G2:") and "loses SELECT" in c for c in result.needs_confirmation), subjects
    with_people = add(live, "grants", _gold(groups=["grp_reporting"]))
    assert not checks.check_draft(with_people, live, ADMIN, live.roles, all_right, maps=MAPS).needs_confirmation


def test_changing_a_deny_that_names_the_editor_or_excepting_them_is_a_self_grant(live):
    deny = {"name": "g", "users": ["admin1", "carol"], "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]}
    with_deny = policy.parse({**live.to_data(), "denies": [deny]})
    narrowed = policy.parse({**live.to_data(), "denies": [{**deny, "users": ["carol"]}]})
    result = checks.check_draft(with_deny, narrowed, ADMIN, live.roles, all_right, maps=MAPS)
    assert any("G3 self-grant: the deny g applies to you (admin1)" in b for b in result.blocked)
    everyone = {**deny, "users": ["*"]}
    with_star = policy.parse({**live.to_data(), "denies": [everyone]})
    excepted = policy.parse({**live.to_data(), "denies": [{**everyone, "except_groups": ["grp_admin"]}]})
    result = checks.check_draft(with_star, excepted, ADMIN, live.roles, all_right, maps=MAPS)
    assert any("your group grp_admin" in b for b in result.blocked)
    other = policy.parse({**live.to_data(), "denies": [{**everyone, "except_groups": ["grp_reporting"]}]})
    assert not checks.check_draft(with_star, other, ADMIN, live.roles, all_right, maps=MAPS).blocked


def test_the_golden_identities_are_the_users_and_groups_of_the_realm_file():
    realm = json.loads((REPO / "deploy" / "helm" / "keycloak" / "files" / "aml-realm.json").read_text())
    known = json.loads((OPA_CHART / "tests" / "golden_identities.json").read_text())
    users = {u["username"]: u["email"].lower() for u in realm["users"] if u.get("email") and u.get("enabled", True)}
    groups = {g["name"]: sorted(u["username"] for u in realm["users"] if f"/{g['name']}" in u.get("groups", []))
              for g in realm["groups"]}
    assert known["users"] == users and known["groups"] == groups


def test_every_role_grant_moved_to_its_group_or_service_account_keeps_every_golden_answer(live, real_golden):
    """What step B2 will apply: role X of group grp_X becomes the group, svc-X becomes the user of its client's account."""
    sources = policy.default_role_sources(live.roles)
    data = live.to_data()

    def moved(entry):
        source = sources[entry.pop("role")]
        return {**entry, **({"groups": [source.group]} if source.group else {"users": [f"service-account-{source.client}"]})}

    data["grants"] = [moved(dict(g)) for g in data["grants"]]
    data["location_grants"] = [moved(dict(g)) for g in data["location_grants"]]
    total, wrong = real_golden(policy.parse(data).bundle_data())
    assert total >= 30 and wrong == []


def test_renaming_a_deny_to_except_the_editor_is_a_self_grant(live):
    deny = {"name": "d", "users": ["*"], "catalogs": ["aml_labels"], "schema": "*", "privileges": ["SELECT"]}
    with_deny = policy.parse({**live.to_data(), "denies": [deny]})
    for exception in ({"except_groups": ["grp_admin"]}, {"except_users": ["admin1"]}):
        renamed = policy.parse({**live.to_data(), "denies": [{**deny, "name": "d2", **exception}]})
        result = checks.check_draft(with_deny, renamed, ADMIN, live.roles, all_right, maps=MAPS)
        assert any(b.startswith("G3 self-grant") for b in result.blocked), exception


def test_a_user_or_group_change_is_blocked_when_the_console_cannot_tell_who_the_editor_is(live):
    draft = add(live, "grants", _gold(users=["admin1"]))
    result = checks.check_draft(live, draft, ADMIN, live.roles, all_right, maps={"users": {}, "groups": {}})
    assert any("cannot tell who you are in Keycloak" in b for b in result.blocked)
    with_group = add(live, "grants", _gold(groups=["grp_eval"]))
    result = checks.check_draft(with_group, live, ADMIN, live.roles, all_right, maps={"users": {}, "groups": {}})
    assert any(c.startswith("G2:") for c in result.needs_confirmation)


def test_a_user_or_group_that_the_golden_questions_do_not_know_is_named(live):
    class Golden:
        identities = {"users": {"admin1": "admin1@aml.local"}, "groups": {"grp_admin": ["admin1"]}}

        def __call__(self, data):
            return 38, []

    draft = add(live, "grants", _gold(groups=["grp_new"], users=["admin1"]))
    result = checks.check_draft(live, draft, "admin2@aml.local", live.roles, Golden(), maps=MAPS)
    assert any(w.startswith("G1 cannot test") and "group grp_new" in w and "admin1" not in w for w in result.warnings)


def test_without_the_golden_identities_g1_does_not_run(tmp_path, seed):
    opa = os.environ.get("ACCESS_CONSOLE_TEST_OPA") or shutil.which("opa") or "opa"
    golden_dir = tmp_path / "golden"
    golden_dir.mkdir()
    shutil.copy(OPA_CHART / "tests" / "golden.json", golden_dir)
    shutil.copy(OPA_CHART / "tests" / "golden_test.rego", golden_dir)
    with pytest.raises(checks.GoldenUnavailable, match="golden_identities"):
        checks.OpaGolden(opa, tmp_path, golden_dir)(policy.from_seed(seed).bundle_data())


def test_two_grants_that_differ_only_by_their_tables_are_both_in_the_diff(live):
    table = _gold(users=["carol"], tables=["alert"])
    with_table = add(live, "grants", table)
    widened = add(with_table, "grants", _gold(users=["carol"]))
    result = checks.check_draft(with_table, widened, ADMIN, live.roles, all_right, maps=MAPS)
    assert result.changed and any("aml_ibm · gold" in line and "alert" not in line for line in result.impact)
    mine = add(with_table, "grants", _gold(users=["admin1"], tables=["alert"]))
    assert any(b.startswith("G3 self-grant") for b in
               checks.check_draft(with_table, mine, ADMIN, live.roles, all_right, maps=MAPS).blocked)


def test_the_console_s_own_move_keeps_every_golden_answer_with_the_real_opa(live, real_golden):
    from aml_access_console import subjects
    known = json.loads((OPA_CHART / "tests" / "golden_identities.json").read_text())
    sourced = live.with_role_sources(policy.default_role_sources(live.roles))
    total, wrong = real_golden(subjects.to_users_and_groups(sourced, live.roles, known).bundle_data())
    assert total >= 30 and wrong == []



def test_a_draft_that_adds_a_role_entry_is_blocked_since_step_c(live, identities):
    draft = add(live, "grants", {"role": "auditor", "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]})
    result = checks.check_draft(live, draft, ADMIN, live.roles, all_right, maps=identities)
    assert any(b.startswith("roles: this draft adds an entry that names a role") for b in result.blocked)


def test_a_user_or_group_unknown_to_keycloak_is_blocked(live, identities):
    for subjects in ({"groups": ["grp_analysts"]}, {"users": ["svc-evall"]}):
        draft = add(live, "grants", {**subjects, "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]})
        result = checks.check_draft(live, draft, ADMIN, live.roles, all_right, maps=identities)
        assert any("not in Keycloak" in b for b in result.blocked), subjects
