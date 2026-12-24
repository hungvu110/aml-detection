import pytest

from aml_access_console import policy
from aml_access_console.web import views


def test_the_role_in_the_console_comes_from_the_groups():
    assert views.console_role(["grp_auditor", "grp_admin"]) == "admin"
    assert views.console_role(["/grp_auditor"]) == "auditor"
    assert views.console_role(["grp_analyst"]) is None and views.console_role([]) is None


def test_the_diff_shows_grants_members_and_sources(seed):
    old = policy.from_seed(seed)
    data = old.to_data()
    data["grants"] = data["grants"][1:] + [{"role": "analyst", "catalogs": ["aml_ibm"], "schema": "gold",
                                            "privileges": ["MODIFY"]}]
    data["roles"]["analyst"] = data["roles"]["analyst"] + ["analyst3@aml.local"]
    data["role_sources"] = {"analyst": {"group": "grp_analyst"}}
    diff = views.diff_versions(old, policy.parse(data))
    assert diff["grants"]["added"] == [{"role": "analyst", "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["MODIFY"]}]
    assert diff["grants"]["removed"] == [seed["grants"][0]]
    assert diff["members"] == {"analyst": {"added": ["analyst3@aml.local"], "removed": []}}
    assert diff["role_sources"] == {"analyst": {"before": None, "after": {"group": "grp_analyst"}}}


def test_the_filter_of_grants(seed):
    content = policy.from_seed(seed)
    assert {g["role"] for g in views.filter_grants(content, role="svc-detect")} == {"svc-detect"}
    assert all("MODIFY" in g["privileges"] for g in views.filter_grants(content, privilege="MODIFY"))


def test_a_question_needs_a_resource():
    with pytest.raises(ValueError):
        views.resource()
    assert views.resource(location="aml-lake")["type"] == "EXTERNAL_LOCATION"
    assert views.resource(metastore=True)["type"] == "METASTORE"
    assert views.resource(catalog="c", schema="s")["parents"] == [{"id": "c", "type": "CATALOG", "name": "c"}]



def test_the_diff_shows_denies_added_removed_and_changed(seed):
    old = policy.from_seed(seed)
    deny = {"name": "gold", "roles": ["*"], "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]}
    new = policy.parse({**old.to_data(), "denies": [deny]})
    assert [d["name"] for d in views.diff_versions(old, new)["denies"]["added"]] == ["gold"]
    changed = policy.parse({**old.to_data(), "denies": [{**deny, "except_roles": ["auditor"]}]})
    assert [d["name"] for d in views.diff_versions(new, changed)["denies"]["changed"]] == ["gold"]
    assert [d["name"] for d in views.diff_versions(new, old)["denies"]["removed"]] == ["gold"]


def test_dated_grants_are_split_into_ending_soon_and_ended(seed):
    from datetime import datetime, timezone

    data = policy.from_seed(seed).to_data()
    data["grants"] += [
        {"role": "analyst", "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["MODIFY"],
         "valid_until": "2027-01-05T00:00:00+07:00"},
        {"role": "analyst", "catalogs": ["aml_ibm"], "schema": "silver", "privileges": ["MODIFY"],
         "valid_until": "2026-12-01T00:00:00Z"},
        {"role": "analyst", "catalogs": ["aml_ibm"], "schema": "bronze", "privileges": ["MODIFY"],
         "valid_until": "2027-06-01T00:00:00Z"},
    ]
    result = views.ending(policy.parse(data), datetime(2027, 1, 1, tzinfo=timezone.utc))
    assert [g["schema"] for g in result["soon"]] == ["gold"] and [g["schema"] for g in result["ended"]] == ["silver"]


def test_an_entry_id_changes_with_its_content():
    grant = {"role": "analyst", "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]}
    assert views.entry_id(grant) == views.entry_id(dict(reversed(list(grant.items()))))
    assert views.entry_id(grant) != views.entry_id({**grant, "privileges": ["MODIFY"]})
