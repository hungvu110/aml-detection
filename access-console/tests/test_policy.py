import pytest

from aml_access_console import policy


def test_the_seed_of_the_repo_is_valid_and_keeps_every_grant(seed):
    content = policy.from_seed(seed)
    assert set(content.to_data()) == set(policy.ROOTS)
    assert content.to_data()["grants"] == seed["grants"]
    assert content.to_data()["roles"] == seed["roles"]


def test_the_seed_drops_the_bootstrap_admin_which_stays_in_git(seed):
    assert policy.BOOTSTRAP_ADMIN not in policy.from_seed(seed).to_data()


def test_policy_data_that_names_the_bootstrap_admin_is_refused(seed):
    with pytest.raises(policy.PolicyError, match="bootstrap_admin"):
        policy.parse({**policy.from_seed(seed).to_data(), "bootstrap_admin": "someone"})


def _data(**changes):
    data = {
        "roles": {"analyst": ["analyst1@aml.local"]},
        "grants": [{"role": "analyst", "catalogs": ["aml_ibm"], "schema": "silver", "privileges": ["SELECT"]}],
        "location_grants": [],
    }
    data.update(changes)
    return data


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"grants": [{"role": "ghost", "catalogs": ["aml_ibm"], "schema": "silver", "privileges": ["SELECT"]}]}, "ghost"),
        ({"grants": [{"role": "analyst", "catalogs": ["aml_ibm"], "schema": "silver", "privileges": ["select"]}]}, "upper-case"),
        ({"grants": [{"role": "analyst", "catalogs": [], "schema": "silver", "privileges": ["SELECT"]}]}, "catalogs must not be empty"),
        ({"grants": [{"role": "analyst", "catalogs": ["aml_ibm"], "schema": "Silver!", "privileges": ["SELECT"]}]}, "schema"),
        ({"grants": [{"role": "analyst", "catalogs": ["aml_ibm"], "schema": "silver", "privileges": ["SELECT", "SELECT"]}]}, "duplicates"),
        ({"roles": {"analyst": ["not-an-email"]}}, "e-mail"),
        ({"roles": {"analyst": ["a@aml.local", "a@aml.local"]}}, "twice"),
        ({"surprise": 1}, "Extra inputs"),
    ],
)
def test_invalid_policy_data_is_refused_with_a_reason(change, message):
    with pytest.raises(policy.PolicyError, match=message):
        policy.parse(_data(**change))


def test_a_star_means_every_schema_or_every_catalog():
    data = _data(grants=[{"role": "analyst", "catalogs": ["*"], "schema": "*", "privileges": ["BROWSE"]}])
    assert policy.parse(data).grants[0].schema_ == "*"


def test_the_hash_does_not_depend_on_key_order():
    a = policy.parse(_data())
    b = policy.parse(dict(reversed(list(_data().items()))))
    assert a.sha256() == b.sha256()


def test_unknown_keys_in_a_seed_are_refused(seed):
    with pytest.raises(policy.PolicyError, match="unknown keys"):
        policy.from_seed({**seed, "extra": {}})


def test_a_role_source_names_exactly_one_of_group_or_client():
    from aml_access_console.policy import RoleSource

    with pytest.raises(ValueError):
        RoleSource()
    with pytest.raises(ValueError):
        RoleSource(group="grp_x", client="x")


def test_role_sources_must_name_known_roles():
    with pytest.raises(policy.PolicyError, match="role_sources"):
        policy.parse(_data(role_sources={"ghost": {"group": "grp_ghost"}}))


def test_role_sources_are_kept_with_the_version_but_never_sent_to_opa():
    content = policy.parse(_data(role_sources={"analyst": {"group": "grp_analyst"}}))
    assert content.to_data()["role_sources"] == {"analyst": {"group": "grp_analyst"}}
    assert set(content.bundle_data()) == set(policy.ROOTS)
    assert content.bundle_data({"analyst": ["x@aml.local"]})["roles"] == {"analyst": ["x@aml.local"]}



def test_the_fixed_denies_of_git_are_dropped_from_the_seed_and_refused_in_the_console(seed):
    assert "fixed_denies" in seed and "fixed_denies" not in policy.from_seed(seed).to_data()
    with pytest.raises(policy.PolicyError, match="fixed_denies"):
        policy.parse({**_data(), "fixed_denies": []})


def test_a_deny_of_the_console():
    deny = {"name": "gold", "roles": ["*"], "except_roles": ["analyst"], "catalogs": ["aml_ibm"], "schema": "gold",
            "privileges": ["SELECT"]}
    content = policy.parse(_data(denies=[deny]))
    assert content.bundle_data()["denies"] == [{**deny, "why": ""}]
    assert policy.parse(_data(denies=[{**deny, "privileges": ["*"]}])).denies[0].privileges == ["*"]


@pytest.mark.parametrize(("deny", "message"), [
    ({"roles": ["ghost"]}, "ghost"),
    ({"except_roles": ["ghost"]}, "ghost"),
    ({"privileges": ["select"]}, "upper-case"),
    ({"schema": "Gold!"}, "schema"),
])
def test_an_invalid_deny_is_refused(deny, message):
    base = {"name": "d", "roles": ["*"], "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]}
    with pytest.raises(policy.PolicyError, match=message):
        policy.parse(_data(denies=[{**base, **deny}]))


def test_two_denies_with_one_name_are_refused():
    deny = {"name": "d", "roles": ["*"], "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]}
    with pytest.raises(policy.PolicyError, match="same name"):
        policy.parse(_data(denies=[deny, deny]))


def _grant(**dates):
    return {"role": "analyst", "catalogs": ["aml_ibm"], "schema": "silver", "privileges": ["SELECT"], **dates}


def test_a_grant_may_have_an_end_date_with_its_time_zone():
    content = policy.parse(_data(grants=[_grant(valid_until="2027-01-22T00:00:00Z")]))
    assert content.bundle_data()["grants"][0]["valid_until"] == "2027-01-22T00:00:00Z"
    assert "valid_from" not in content.bundle_data()["grants"][0]  # no date, no key: the Rego sees it as always started


@pytest.mark.parametrize(("dates", "message"), [
    ({"valid_until": "2027-01-22T00:00:00"}, "RFC 3339"),
    ({"valid_until": "next week"}, "RFC 3339"),
    ({"valid_from": "2027-02-01T00:00:00Z", "valid_until": "2027-01-01T00:00:00Z"}, "before"),
])
def test_a_wrong_date_is_refused(dates, message):
    with pytest.raises(policy.PolicyError, match=message):
        policy.parse(_data(grants=[_grant(**dates)]))


@pytest.mark.parametrize("value", ["2027-01-31T00:00+07:00", "2027-01-31 00:00:00+07:00", "2027-01-31T00:00:00+0700",
                                   "2027-01-31", "2027-01-31t00:00:00z"])
def test_a_time_that_opa_cannot_parse_is_refused(seed, value):
    """time.parse_rfc3339_ns returns undefined for these, and such a grant would never end."""
    data = policy.from_seed(seed).to_data()
    data["grants"][0] = {**data["grants"][0], "valid_until": value}
    with pytest.raises(policy.PolicyError, match="RFC 3339"):
        policy.parse(data)
