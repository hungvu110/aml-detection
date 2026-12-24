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
