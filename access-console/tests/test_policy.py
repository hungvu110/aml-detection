import pytest

from aml_access_console import policy


def test_the_seed_of_the_repo_is_valid_and_keeps_every_grant(seed):
    content = policy.from_seed(seed)
    assert set(content.to_data()) == set(policy.WRITTEN)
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


# --- subjects: Keycloak users (by username) and groups (doc 14 s16.7)

def _subject_grant(**subjects):
    return {"catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"], **subjects}


def test_a_grant_may_name_users_and_groups_instead_of_a_role():
    content = policy.parse(_data(grants=[_subject_grant(users=["carol", "service-account-svc-eval"]),
                                         _subject_grant(groups=["grp_reporting", "Data Team"])],
                                 location_grants=[{"groups": ["grp_reporting"], "locations": ["lake"],
                                                   "privileges": ["CREATE_EXTERNAL_TABLE"]}]))
    data = content.bundle_data()
    assert data["grants"][0] == _subject_grant(users=["carol", "service-account-svc-eval"])
    assert data["grants"][1] == _subject_grant(groups=["grp_reporting", "Data Team"])
    assert data["location_grants"][0]["groups"] == ["grp_reporting"]


@pytest.mark.parametrize(("grant", "message"), [
    (_subject_grant(), "names no one"),
    (_subject_grant(role="analyst", users=["carol"]), "either a role or users and groups"),
    (_subject_grant(users=[]), "names no one"),
    (_subject_grant(users=["Carol"]), "username"),
    (_subject_grant(users=["*"]), "username"),
    (_subject_grant(groups=["*"]), "group"),
    (_subject_grant(groups=["bad/name"]), "group"),
    (_subject_grant(users=["carol", "carol"]), "duplicates"),
])
def test_a_grant_with_wrong_subjects_is_refused(grant, message):
    with pytest.raises(policy.PolicyError, match=message):
        policy.parse(_data(grants=[grant]))


def test_the_older_role_forms_are_stored_as_before_so_their_hash_does_not_move(seed):
    content = policy.from_seed(seed)
    assert all(set(g) == {"role", "catalogs", "schema", "privileges"} for g in content.to_data()["grants"])
    deny = {"name": "gold", "why": "", "roles": ["*"], "except_roles": ["analyst"], "catalogs": ["aml_ibm"],
            "schema": "gold", "privileges": ["SELECT"]}
    assert policy.parse(_data(denies=[deny])).to_data()["denies"] == [deny]


def test_a_deny_may_name_users_and_groups_with_their_exceptions():
    deny = {"name": "gold", "why": "", "users": ["*"], "except_users": ["carol"], "except_groups": ["grp_reporting"],
            "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]}
    assert policy.parse(_data(denies=[deny])).to_data()["denies"] == [deny]
    by_group = {"name": "g", "why": "", "groups": ["grp_reporting"], "catalogs": ["*"], "schema": "*", "privileges": ["*"]}
    assert policy.parse(_data(denies=[by_group])).to_data()["denies"] == [by_group]


@pytest.mark.parametrize(("deny", "message"), [
    ({}, "names no one"),
    ({"users": ["carol"], "except_users": ["*"]}, "username"),
    ({"groups": ["*"], "except_groups": ["*"]}, "group"),
    ({"users": ["Not A Name"]}, "username"),
])
def test_a_deny_with_wrong_subjects_is_refused(deny, message):
    base = {"name": "d", "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]}
    with pytest.raises(policy.PolicyError, match=message):
        policy.parse(_data(denies=[{**base, **deny}]))


def test_the_bundle_carries_the_users_and_groups_read_from_keycloak():
    content = policy.parse(_data())
    assert set(policy.ROOTS) == {"roles", "grants", "location_grants", "denies", "users", "groups"}
    data = content.bundle_data(users={"carol": "carol@aml.local"}, groups={"grp_reporting": ["carol"]})
    assert data["users"] == {"carol": "carol@aml.local"} and data["groups"] == {"grp_reporting": ["carol"]}
    assert content.bundle_data()["users"] == {} and content.bundle_data()["groups"] == {}


@pytest.mark.parametrize(("deny", "message"), [
    ({"roles": ["analyst", "analyst"]}, "duplicates"),
    ({"users": ["carol\n"]}, "username"),
    ({"groups": ["grp_x "]}, "group"),
])
def test_a_deny_name_that_would_match_nobody_is_refused(deny, message):
    base = {"name": "d", "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]}
    with pytest.raises(policy.PolicyError, match=message):
        policy.parse(_data(denies=[{**base, **deny}]))


# --- resources down to the table and the column (doc 14 s16.8)

def test_a_grant_or_deny_may_name_tables_and_columns_and_older_ones_keep_their_bytes(seed):
    grant = {"users": ["carol"], "catalogs": ["aml_ibm"], "schema": "gold", "tables": ["alert"],
             "columns": ["alert_id", "score"], "privileges": ["SELECT"]}
    deny = {"name": "d", "why": "", "groups": ["grp_x"], "catalogs": ["aml_ibm"], "schema": "gold", "tables": ["alert"],
            "privileges": ["SELECT"]}
    content = policy.parse(_data(grants=[grant], denies=[deny]))
    assert content.to_data()["grants"] == [grant] and content.to_data()["denies"] == [deny]
    assert all("tables" not in g and "columns" not in g for g in policy.from_seed(seed).to_data()["grants"])


@pytest.mark.parametrize(("change", "message"), [
    ({"tables": []}, "tables must not be empty"),
    ({"tables": ["Alert!"]}, "table"),
    ({"columns": ["score"]}, "columns need tables"),
    ({"tables": ["alert"], "columns": ["bad col"]}, "column"),
    ({"tables": ["alert", "alert"]}, "duplicates"),
])
def test_wrong_tables_or_columns_are_refused(change, message):
    grant = {"users": ["carol"], "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"], **change}
    with pytest.raises(policy.PolicyError, match=message):
        policy.parse(_data(grants=[grant]))


def test_where_names_the_catalog_schema_tables_and_columns():
    assert policy.where({"catalogs": ["aml_ibm"], "schema": "gold"}) == "aml_ibm · gold"
    assert policy.where({"catalogs": ["aml_ibm"], "schema": "gold", "tables": ["alert"], "columns": ["score"]}) == \
        "aml_ibm · gold · alert · columns score"
    assert policy.where({"locations": ["lake"]}) == "lake"


def test_every_table_is_written_as_none_and_a_star_mixed_with_names_is_refused():
    base = {"users": ["carol"], "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]}
    stored = policy.parse(_data(grants=[{**base, "tables": ["*"]}])).to_data()["grants"][0]
    assert "tables" not in stored
    with pytest.raises(policy.PolicyError, match="either"):
        policy.parse(_data(grants=[{**base, "tables": ["*", "alert"]}]))
    with pytest.raises(policy.PolicyError, match="table"):
        policy.parse(_data(grants=[{**base, "tables": ["alert\n"]}]))
