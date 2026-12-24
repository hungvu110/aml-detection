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
