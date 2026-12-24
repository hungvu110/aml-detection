import io
import json

from aml_access_console import cli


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


def test_export_gives_back_the_imported_data_without_the_bootstrap_admin(store, seed, capsys):
    cli.import_seed(store, seed, "owner", "first")
    assert cli.main(["export"], store=store) == 0
    assert json.loads(capsys.readouterr().out) == {k: v for k, v in seed.items() if k != "bootstrap_admin"}


def test_live_shows_the_version_but_not_the_content(store, seed, capsys):
    cli.import_seed(store, seed, "owner", "first")
    assert cli.main(["live"], store=store) == 0
    summary = json.loads(capsys.readouterr().out)
    assert summary["version"] == 1 and summary["created_by"] == "owner" and "grants" not in summary


def test_live_without_a_version_fails(store):
    assert cli.main(["live"], store=store) == 1
