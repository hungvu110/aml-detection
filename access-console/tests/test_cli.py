import io
import json

from aml_access_console import cli, policy


def test_import_makes_version_1_from_a_full_data_json(store, seed, monkeypatch, capsys):
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(seed)))
    assert cli.main(["import", "--actor", "owner", "--reason", "import of data.json"], store=store) == 0
    assert store.live().version == 1 and store.live().created_by == "owner"
    assert "imported as version 1" in capsys.readouterr().out


def test_import_is_refused_once_a_version_exists(store, seed, monkeypatch, capsys):
    cli.import_seed(store, seed, "owner", "first")
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(seed)))
    assert cli.main(["import", "--actor", "owner", "--reason", "again"], store=store) == 1
    assert "already exists" in capsys.readouterr().err
    assert len(store.versions) == 1


def test_import_of_an_invalid_seed_changes_nothing(store, monkeypatch, capsys):
    monkeypatch.setattr("sys.stdin", io.StringIO('{"roles": {"Bad Role": []}, "grants": [], "location_grants": []}'))
    assert cli.main(["import", "--actor", "owner", "--reason", "bad"], store=store) == 1
    assert "not valid" in capsys.readouterr().err
    assert store.live() is None


def test_export_gives_back_the_imported_data_without_what_stays_in_git(store, seed, capsys):
    cli.import_seed(store, seed, "owner", "first")
    assert cli.main(["export"], store=store) == 0
    assert json.loads(capsys.readouterr().out) == {**{k: v for k, v in seed.items() if k not in policy.GIT_ONLY},
                                                   "denies": []}


def test_live_shows_the_version_but_not_the_content(store, seed, capsys):
    cli.import_seed(store, seed, "owner", "first")
    assert cli.main(["live"], store=store) == 0
    summary = json.loads(capsys.readouterr().out)
    assert summary["version"] == 1 and summary["created_by"] == "owner" and "grants" not in summary


def test_live_without_a_version_fails(store):
    assert cli.main(["live"], store=store) == 1


def test_bootstrap_imports_the_seed_once(store, seed, tmp_path):
    seed_file = tmp_path / "data.json"
    seed_file.write_text(json.dumps(seed))
    assert cli.bootstrap_once(store, seed_file)
    assert store.live().version == 1 and store.live().created_by == cli.SEED_ACTOR
    assert cli.bootstrap_once(store, seed_file)
    assert len(store.versions) == 1


def test_bootstrap_without_a_seed_file_imports_nothing(store, tmp_path):
    assert cli.bootstrap_once(store, tmp_path / "missing.json")
    assert cli.bootstrap_once(store, None)
    assert store.live() is None


def test_bootstrap_retries_while_the_database_is_not_there(store, seed, tmp_path):
    import threading

    seed_file = tmp_path / "data.json"
    seed_file.write_text(json.dumps(seed))
    calls = {"n": 0}
    real_migrate = store.migrate

    def flaky_migrate():
        calls["n"] += 1
        if calls["n"] < 3:
            raise ConnectionError("database aml_access does not exist")
        real_migrate()

    store.migrate = flaky_migrate
    cli.bootstrap(store, seed_file, threading.Event(), every=0)
    assert calls["n"] == 3 and store.live().version == 1


def test_bootstrap_stops_on_an_invalid_seed(store, tmp_path):
    import threading

    seed_file = tmp_path / "data.json"
    seed_file.write_text('{"roles": {"Bad Role": []}, "grants": [], "location_grants": []}')
    cli.bootstrap(store, seed_file, threading.Event(), every=0)
    assert store.live() is None


def test_with_the_sync_the_bootstrap_adds_role_sources_as_a_new_version(store, seed, tmp_path):
    seed_file = tmp_path / "data.json"
    seed_file.write_text(json.dumps(seed))
    assert cli.bootstrap_once(store, seed_file, with_sources=True)
    live = store.live()
    assert live.version == 2 and live.based_on == 1 and live.content.role_sources is not None
    assert live.content.roles == store.versions[0].content.roles
    assert cli.bootstrap_once(store, seed_file, with_sources=True)
    assert len(store.versions) == 2


def test_the_sync_starts_only_after_the_bootstrap(store, seed, tmp_path):
    import threading

    seed_file = tmp_path / "data.json"
    seed_file.write_text(json.dumps(seed))
    started = []
    cli.bootstrap(store, seed_file, threading.Event(), every=0, with_sources=True,
                  then=lambda: started.append(store.live().version))
    assert started == [2]



def test_without_the_minio_key_the_console_starts_and_the_copy_fails_counted(store, monkeypatch):
    """The secretKeyRef is optional: the key of minio-users may come after the pod (platform-secrets syncs on its own)."""
    import pytest

    from aml_access_console import audit_export

    monkeypatch.setenv("ACCESS_CONSOLE_AUDIT_URL", "http://127.0.0.1:9")
    monkeypatch.delenv("ACCESS_CONSOLE_AUDIT_SECRET_KEY", raising=False)
    status, start = cli._archive(store)              # no error: the console starts
    assert status is not None and start is not None
    writer = audit_export.MinioWriter("http://127.0.0.1:9", "aml-audit", "access-console", "")
    with pytest.raises(audit_export.NotConfigured):
        audit_export.Exporter(store, writer).run_once()


def test_import_of_a_seed_that_names_users_or_groups_is_refused_until_the_console_checks_them(store, seed, monkeypatch, capsys):
    data = {**seed, "grants": [*seed["grants"], {"users": ["carol"], "catalogs": ["aml_ibm"], "schema": "gold",
                                                 "privileges": ["SELECT"]}]}
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(data)))
    assert cli.main(["import", "--actor", "admin", "--reason", "seed"], store=store) == 1
    assert "users or groups" in capsys.readouterr().err and store.live() is None
