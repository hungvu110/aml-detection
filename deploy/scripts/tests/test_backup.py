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

    def run(fail_on: str = "nothing fails", **env):
        calls = tmp_path / "calls"
        calls.write_text("")
        done = subprocess.run(["bash", str(SCRIPT), str(tmp_path / "out")], capture_output=True, text=True, timeout=60, env={
            **os.environ, "PATH": f"{tmp_path / 'bin'}:{os.environ['PATH']}", "CALLS": str(calls), "FAIL_ON": fail_on, **env})
        return done, calls.read_text().splitlines(), tmp_path / "out"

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
