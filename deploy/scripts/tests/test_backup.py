"""deploy/scripts/backup.sh with a fake kubectl and a fake mc: what is dumped, in which order, and what happens when a part fails."""

import os
import stat
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "backup.sh"

KUBECTL = r"""#!/usr/bin/env bash
echo "kubectl $*" >> "$CALLS"
case "$*" in
  *"port-forward"*) exec sleep 30 ;;
  *"get secret"*) printf 'dGVzdA==' ;;
  *"$FAIL_ON"*) echo "refused" >&2; exit 1 ;;
  *"datahub-postgres-0"*"select datname"*) echo datahub ;;
  *"select datname"*) printf 'airflow\nkeycloak\n' ;;
  *"pg_restore"*) [ "$(cat)" != "" ] ;;
  *"pg_dumpall"*) echo "-- PostgreSQL database cluster dump"; [ -n "${CUT_GLOBALS:-}" ] || echo "-- PostgreSQL database cluster dump complete" ;;
  *) echo "content of: $*" ;;
esac
"""
MC = r"""#!/usr/bin/env bash
echo "mc $*" >> "$CALLS"
case "$1 $2" in "ls backup") printf '[date] 0B aml-lake/\n[date] 0B aml-landing/\n' ;; esac
"""


def _program(path: Path, text: str) -> None:
    path.write_text(text)
    path.chmod(path.stat().st_mode | stat.S_IXUSR)


@pytest.fixture
def backup(tmp_path):
    (tmp_path / "bin").mkdir()
    _program(tmp_path / "bin/kubectl", KUBECTL)
    _program(tmp_path / "bin/mc", MC)

    def run(fail_on: str = "nothing fails", to: str = "out", **env):
        calls = tmp_path / "calls"
        calls.write_text("")
        done = subprocess.run(["bash", str(SCRIPT), str(tmp_path / to)], capture_output=True, text=True, timeout=60, env={
            **os.environ, "PATH": f"{tmp_path / 'bin'}:{os.environ['PATH']}", "CALLS": str(calls), "FAIL_ON": fail_on, **env})
        return done, calls.read_text().splitlines(), tmp_path / to

    return run


def _files(folder: Path) -> list[str]:
    [run] = folder.iterdir()
    return sorted(p.name for p in run.iterdir())


def test_both_postgres_servers_are_dumped_with_their_own_user(backup):
    done, calls, out = backup()

    assert done.returncode == 0, done.stderr
    assert _files(out / "postgres") == ["airflow.dump", "globals.sql", "keycloak.dump"]
    assert _files(out / "datahub-postgres") == ["datahub.dump", "globals.sql"]
    assert any("-n aml exec datahub-postgres-0" in c and "pg_dump -U datahub -Fc datahub" in c for c in calls)


def test_the_catalogue_comes_last_so_that_it_never_stops_the_copy_of_the_data(backup):
    done, calls, out = backup(fail_on="datahub-postgres-0")

    assert done.returncode != 0
    assert (out / "minio/aml-lake").is_dir()
    assert _files(out / "postgres") == ["airflow.dump", "globals.sql", "keycloak.dump"]


def test_a_dump_that_fails_never_looks_like_a_finished_one(backup):
    done, _, out = backup(fail_on="pg_dump -U postgres -Fc keycloak")

    assert done.returncode != 0
    assert [p.name for p in (out / "postgres").iterdir() if not p.name.startswith(".partial-")] == []


def test_a_server_that_does_not_list_its_databases_is_a_failure_and_not_an_empty_backup(backup):
    done, _, out = backup(fail_on="platform exec postgres-0 -- psql")

    assert done.returncode != 0
    assert [p.name for p in (out / "postgres").iterdir() if not p.name.startswith(".partial-")] == []


def test_only_the_last_runs_are_kept_for_each_server(backup, tmp_path):
    for server in ("postgres", "datahub-postgres"):
        for day in range(1, 4):
            (tmp_path / "out" / server / f"2026010{day}T000000Z").mkdir(parents=True)

    done, _, out = backup(KEEP_DUMPS="2")

    assert done.returncode == 0, done.stderr
    for server in ("postgres", "datahub-postgres"):
        kept = sorted(p.name for p in (out / server).iterdir())
        assert len(kept) == 2 and kept[0] == "20260103T000000Z"


def _runs(folder: Path, *names: str) -> None:
    for name in names:
        (folder / name).mkdir(parents=True)


def test_a_destination_with_a_space_never_removes_a_folder_beside_it(backup, tmp_path):
    (tmp_path / "My").mkdir()
    _runs(tmp_path / "My Passport/postgres", "20260101T000000Z", "20260102T000000Z")

    done, _, out = backup(to="My Passport", KEEP_DUMPS="1")

    assert done.returncode == 0, done.stderr
    assert (tmp_path / "My").is_dir()
    assert len(list((out / "postgres").iterdir())) == 1


def test_a_run_that_someone_renamed_to_keep_it_is_left_alone(backup, tmp_path):
    _runs(tmp_path / "out/postgres", "2026-before-upgrade", "20260101T000000Z")

    done, _, out = backup(KEEP_DUMPS="1")

    assert done.returncode == 0, done.stderr
    kept = {p.name for p in (out / "postgres").iterdir()}
    assert "2026-before-upgrade" in kept and "20260101T000000Z" not in kept and len(kept) == 2


@pytest.mark.parametrize("keep", ["0", "-1", "x", ""])
def test_a_senseless_number_of_runs_to_keep_is_refused_before_anything_is_touched(backup, keep):
    done, calls, _ = backup(KEEP_DUMPS=keep)

    if keep == "":            # empty means the default
        assert done.returncode == 0
    else:
        assert done.returncode != 0 and calls == [] and "KEEP_DUMPS" in done.stderr


def test_what_a_failed_run_left_is_removed_by_the_next_good_one(backup, tmp_path):
    _runs(tmp_path / "out/postgres", ".partial-20260101T000000Z")
    done, _, out = backup()

    assert done.returncode == 0, done.stderr
    assert [p.name for p in (out / "postgres").iterdir() if p.name.startswith(".partial-")] == []


@pytest.mark.parametrize("broken", [{"fail_on": "pg_restore"}, {"CUT_GLOBALS": "1"}])
def test_a_dump_that_was_cut_short_is_not_kept(backup, broken):
    done, _, out = backup(**broken)

    assert done.returncode != 0
    assert [p.name for p in (out / "postgres").iterdir() if not p.name.startswith(".partial-")] == []
