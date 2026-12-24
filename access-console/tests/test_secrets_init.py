import re

from aml_access_console import secrets_init
from aml_access_console.secrets_init import Names, ensure, public_of

NS = "aml"
NAMES = Names()
ALL = [NAMES.signing_key, NAMES.public_key, NAMES.opa_token, NAMES.db_password, NAMES.keycloak_client, NAMES.session_key]


class FakeApi:
    """Secrets of one namespace; only the four names exist, as the chart creates them (empty)."""

    def __init__(self, initial=None):
        self.data = {name: {} for name in ALL}
        for name, values in (initial or {}).items():
            self.data[name].update(values)
        self.patches = []

    def get(self, namespace, name):
        assert namespace == NS
        return dict(self.data[name])  # KeyError for a Secret the chart does not create: the Job has no `create`

    def patch(self, namespace, name, values):
        assert namespace == NS
        self.data[name].update(values)
        self.patches.append((name, sorted(values)))


def test_empty_secrets_get_every_key():
    api = FakeApi()
    changed = ensure(api, NS)
    assert sorted(changed) == sorted([
        "access-console-signing-key/private_key.pem", "access-console-opa-token/token",
        "access-console-db/password", "access-console-keycloak/client-secret", "access-console-session/session-key",
        "opa-bundle-key/public_key.pem"])
    assert api.data[NAMES.public_key]["public_key.pem"] == public_of(api.data[NAMES.signing_key]["private_key.pem"])
    assert re.fullmatch(r"[A-Za-z0-9]{32}", api.data[NAMES.db_password]["password"])
    assert re.fullmatch(r"[0-9a-f]{64}", api.data[NAMES.opa_token]["token"])


def test_a_second_run_changes_nothing():
    api = FakeApi()
    ensure(api, NS)
    before = {name: dict(values) for name, values in api.data.items()}
    assert ensure(api, NS) == []
    assert api.data == before


def test_an_existing_key_is_never_replaced():
    api = FakeApi({NAMES.db_password: {"password": "KeepMe123"}, NAMES.opa_token: {"token": "keep"}})
    ensure(api, NS)
    assert api.data[NAMES.db_password]["password"] == "KeepMe123"
    assert api.data[NAMES.opa_token]["token"] == "keep"


def test_the_public_key_follows_the_private_key():
    private = secrets_init.new_private_key()
    api = FakeApi({NAMES.signing_key: {"private_key.pem": private}, NAMES.public_key: {"public_key.pem": "stale"}})
    assert "opa-bundle-key/public_key.pem" in ensure(api, NS)
    assert api.data[NAMES.public_key]["public_key.pem"] == public_of(private)
    assert api.data[NAMES.signing_key]["private_key.pem"] == private


def test_what_is_reported_holds_names_only():
    api = FakeApi()
    for item in ensure(api, NS):
        secret, key = item.split("/")
        assert secret in ALL and api.data[secret][key] not in item
