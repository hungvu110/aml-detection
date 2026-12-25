"""Moving a version from roles to Keycloak users and groups (doc 14 s16.7, step B2b)."""

import json
from pathlib import Path

import pytest

from aml_access_console import policy, subjects
from aml_access_console.web import checks

REPO = Path(__file__).resolve().parents[2]
IDENTITIES = json.loads((REPO / "deploy" / "helm" / "opa" / "tests" / "golden_identities.json").read_text())["golden_identities"]


@pytest.fixture
def live(seed):
    content = policy.from_seed(seed)
    return content.with_role_sources(policy.default_role_sources(content.roles))


def test_every_role_entry_moves_to_its_group_or_service_account(live):
    moved = subjects.to_users_and_groups(live, live.roles, IDENTITIES)
    data = moved.to_data()
    assert all("role" not in g for g in data["grants"] + data["location_grants"])
    assert {"groups": ["grp_analyst"]}.items() <= next(g for g in data["grants"] if g.get("groups") == ["grp_analyst"]).items()
    assert any(g.get("users") == ["service-account-svc-pipeline"] for g in data["grants"])
    assert moved.roles == live.roles and moved.role_sources == live.role_sources   # the fixed denies of Git still read roles
    assert len(data["grants"]) == len(live.to_data()["grants"])


def test_a_deny_moves_with_its_exceptions(live):
    data = live.to_data()
    data["denies"] = [{"name": "d", "roles": ["*"], "except_roles": ["analyst", "svc-eval"], "catalogs": ["aml_ibm"],
                       "schema": "gold", "privileges": ["SELECT"]},
                      {"name": "e", "roles": ["investigator"], "catalogs": ["*"], "schema": "*", "privileges": ["*"]}]
    moved = subjects.to_users_and_groups(policy.parse(data), live.roles, IDENTITIES).to_data()["denies"]
    assert moved[0]["users"] == ["*"] and moved[0]["except_groups"] == ["grp_analyst"]
    assert moved[0]["except_users"] == ["service-account-svc-eval"] and "roles" not in moved[0]
    assert moved[1]["groups"] == ["grp_investigator"]


def test_a_role_whose_group_or_account_is_not_in_keycloak_is_not_moved(live):
    no_group = {**IDENTITIES, "groups": {g: m for g, m in IDENTITIES["groups"].items() if g != "grp_analyst"}}
    with pytest.raises(policy.PolicyError, match="grp_analyst"):
        subjects.to_users_and_groups(live, live.roles, no_group)
    no_account = {**IDENTITIES, "users": {u: e for u, e in IDENTITIES["users"].items() if u != "service-account-svc-detect"}}
    with pytest.raises(policy.PolicyError, match="svc-detect"):
        subjects.to_users_and_groups(live, live.roles, no_account)


def test_a_role_with_members_written_moves_to_their_accounts(live):
    data = live.to_data()
    sources = {r: s for r, s in data["role_sources"].items() if r != "validator"}
    written = policy.parse({**data, "role_sources": sources})
    moved = subjects.to_users_and_groups(written, written.roles, IDENTITIES).to_data()
    assert any(g.get("users") == ["validator1"] for g in moved["grants"])


def test_the_moved_version_passes_the_guards_for_an_admin_with_no_gain_and_no_loss(live):
    moved = subjects.to_users_and_groups(live, live.roles, IDENTITIES)
    result = checks.check_draft(live, moved, "admin1@aml.local", live.roles, lambda data: (41, []), maps=IDENTITIES)
    assert result.changed and not result.blocked and not result.needs_confirmation, (result.blocked, result.needs_confirmation)


def _gold(**subjects):
    return {"catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"], **subjects}


def _check(live_data, draft_data, live, editor="admin1@aml.local"):
    return checks.check_draft(policy.parse(live_data), policy.parse(draft_data), editor, live.roles, lambda d: (41, []),
                              maps=IDENTITIES)


def test_a_group_grant_turned_into_a_personal_one_is_a_self_grant(live):
    base = live.to_data()
    with_group = {**base, "grants": base["grants"] + [_gold(groups=["grp_admin"])]}
    personal = {**base, "grants": base["grants"] + [_gold(users=["admin1"])]}
    assert any(b.startswith("G3 self-grant") for b in _check(with_group, personal, live).blocked)


def test_a_role_moved_to_another_group_of_the_editor_is_a_self_grant(live):
    base = live.to_data()
    with_role = {**base, "grants": base["grants"] + [_gold(role="admin")]}
    other = {**base, "grants": base["grants"] + [_gold(groups=["grp_mlro"])]}
    maps = {**IDENTITIES, "groups": {**IDENTITIES["groups"], "grp_mlro": ["mlro1", "admin1"]}}
    result = checks.check_draft(policy.parse(with_role), policy.parse(other), "admin1@aml.local", live.roles,
                                lambda d: (41, []), maps=maps)
    assert any(b.startswith("G3 self-grant") for b in result.blocked)


@pytest.mark.parametrize("change", [{"valid_until": "2030-01-01T00:00:00Z"}, {"tables": ["alert"]},
                                    {"privileges": ["SELECT", "MODIFY"]}])
def test_a_wider_or_other_resource_is_still_a_self_grant(live, change):
    base = live.to_data()
    with_role = {**base, "grants": base["grants"] + [_gold(role="admin")]}
    moved = {**base, "grants": base["grants"] + [{**_gold(groups=["grp_admin"]), **change}]}
    if "valid_until" in change:   # the live one ends, the new one does not: different, so not covered
        with_role["grants"][-1]["valid_until"] = "2029-01-01T00:00:00Z"
    assert any(b.startswith("G3 self-grant") for b in _check(with_role, moved, live).blocked), change


def test_an_admin_excepted_from_a_star_deny_can_apply_the_move(live):
    data = live.to_data()
    data["denies"] = [{"name": "d", "roles": ["*"], "except_roles": ["admin"], "catalogs": ["aml_ibm"], "schema": "gold",
                       "privileges": ["MODIFY"]}]
    before = policy.parse(data)
    moved = subjects.to_users_and_groups(before, before.roles, IDENTITIES)
    result = checks.check_draft(before, moved, "admin1@aml.local", before.roles, lambda d: (41, []), maps=IDENTITIES)
    assert not result.blocked, result.blocked


def test_an_exception_moved_from_a_group_to_the_editor_alone_is_a_self_grant(live):
    data = live.to_data()
    deny = {"name": "d", "users": ["*"], "except_groups": ["grp_admin"], "catalogs": ["aml_ibm"], "schema": "gold",
            "privileges": ["MODIFY"]}
    personal = {**deny, "except_groups": [], "except_users": ["admin1"]}
    personal.pop("except_groups")
    assert any(b.startswith("G3 self-grant") for b in
               _check({**data, "denies": [deny]}, {**data, "denies": [personal]}, live).blocked)


def test_a_machine_whose_grant_moves_to_a_group_without_it_needs_the_confirmation(live):
    base = live.to_data()
    with_sa = {**base, "grants": base["grants"] + [_gold(users=["service-account-svc-eval"])]}
    to_people = {**base, "grants": base["grants"] + [_gold(groups=["grp_analyst"])]}
    assert any(c.startswith("G2:") for c in _check(with_sa, to_people, live).needs_confirmation)


def test_accounts_sharing_an_email_are_not_moved(live):
    shared = {**IDENTITIES, "users": {**IDENTITIES["users"], "analyst1-old": "analyst1@aml.local"}}
    with pytest.raises(policy.PolicyError, match="share"):
        subjects.to_users_and_groups(live, live.roles, shared)


def test_maps_older_than_the_members_are_not_used_for_the_move(live):
    members = {**live.roles, "analyst": ["analyst1@aml.local"]}     # analyst2 left grp_analyst; the maps still list them
    with pytest.raises(policy.PolicyError, match="sync"):
        subjects.to_users_and_groups(live, members, IDENTITIES)
