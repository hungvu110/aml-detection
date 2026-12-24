"""files/fetch_passwords.py (init container of the provisioner Job), with the Kubernetes API replaced by a dict."""

import importlib.util
import json
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "files" / "fetch_passwords.py"
REF = {"namespace": "aml", "secret": "access-console-db", "key": "password"}


@pytest.fixture
def fetch(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location("fetch_passwords", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    sa = tmp_path / "sa"
    sa.mkdir()
    (sa / "token").write_text("t")
    monkeypatch.setattr(module, "SA", sa)
    monkeypatch.setattr(module.ssl, "create_default_context", lambda cafile: None)
    work = tmp_path / "work"
    work.mkdir()
    monkeypatch.setenv("WORK", str(work))
    monkeypatch.setenv("KUBERNETES_SERVICE_HOST", "k")
    monkeypatch.setenv("KUBERNETES_SERVICE_PORT", "443")
    monkeypatch.setenv("WAIT_SECONDS", "0")
    monkeypatch.setattr(module.time, "sleep", lambda s: None)
    return module, work


def _run(module, monkeypatch, secrets, entries):
    monkeypatch.setattr(module, "secret_key", lambda base, token, tls, ref: secrets.get(ref["secret"]))
    monkeypatch.setenv("PROVISION", json.dumps(entries))
    return module.main()


def test_the_password_and_the_limit_are_written_for_psql(fetch, monkeypatch):
    module, work = fetch
    entries = [{"name": "aml_access", "connectionLimit": 5, "password": REF}]
    assert _run(module, monkeypatch, {"access-console-db": "A" * 32}, entries) == 0
    assert (work / "aml_access.password").read_text() == "A" * 32
    assert (work / "aml_access.limit").read_text() == "5"
    assert (work / "names").read_text() == "aml_access\n"


def test_a_password_that_never_comes_fails_the_job(fetch, monkeypatch):
    module, work = fetch
    assert _run(module, monkeypatch, {}, [{"name": "aml_access", "password": REF}]) == 1
    assert not (work / "names").exists()


@pytest.mark.parametrize("password", ["short1", "has space in it 123456", "quote'1234567890123"])
def test_a_password_that_is_not_letters_and_digits_is_refused(fetch, monkeypatch, password):
    module, _ = fetch
    assert _run(module, monkeypatch, {"access-console-db": password}, [{"name": "aml_access", "password": REF}]) == 1


@pytest.mark.parametrize("name", ["Aml", "aml-access", "x; DROP"])
def test_a_name_that_is_not_a_plain_identifier_is_refused(fetch, monkeypatch, name):
    module, _ = fetch
    assert _run(module, monkeypatch, {"access-console-db": "A" * 32}, [{"name": name, "password": REF}]) == 1


def test_a_login_role_gets_its_options_written_for_psql(fetch, monkeypatch):
    module, work = fetch
    ref = {"namespace": "monitoring", "secret": "postgres-monitoring", "key": "password"}
    entries = [{"name": "monitoring", "database": False, "connectionLimit": 5, "memberOf": ["pg_monitor"], "readOnly": True,
                "statementTimeout": "10s", "connect": ["airflow"], "password": ref}]
    assert _run(module, monkeypatch, {"postgres-monitoring": "M" * 32}, entries) == 0
    written = {suffix: (work / f"monitoring.{suffix}").read_text()
               for suffix in ("database", "member_of", "read_only", "timeout", "connect")}
    assert written == {"database": "no", "member_of": "pg_monitor", "read_only": "on", "timeout": "10s", "connect": "airflow"}


def test_a_database_role_keeps_the_defaults(fetch, monkeypatch):
    module, work = fetch
    assert _run(module, monkeypatch, {"access-console-db": "A" * 32}, [{"name": "aml_access", "password": REF}]) == 0
    assert (work / "aml_access.database").read_text() == "yes" and (work / "aml_access.read_only").read_text() == "off"
    assert (work / "aml_access.member_of").read_text() == "" and (work / "aml_access.timeout").read_text() == ""


@pytest.mark.parametrize("option", [{"memberOf": ["pg_monitor; DROP"]}, {"connect": ["Air flow"]},
                                    {"statementTimeout": "10 s; RESET"}])
def test_an_option_that_is_not_plain_is_refused(fetch, monkeypatch, option):
    module, _ = fetch
    entries = [{"name": "monitoring", "password": REF, **option}]
    assert _run(module, monkeypatch, {"access-console-db": "A" * 32}, entries) == 1
