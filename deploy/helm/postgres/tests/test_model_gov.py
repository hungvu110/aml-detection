"""The approval of models (document 07, sections 4 and 6) on a real Postgres: G1 to G10, and what the file adds to the sample. Runs where PGHOST says there is one, as in CI;
the database is made by provision.sh, the way the cluster makes it."""

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

FILES = Path(__file__).resolve().parents[1] / "files"
SHA, OTHER, REPORT = "a" * 64, "b" * 64, "s3://aml-evidence/model/report.md"

# in CI a missing Postgres is an error and not a reason to say nothing
pytestmark = pytest.mark.skipif(not os.environ.get("CI") and (not os.environ.get("PGHOST") or not shutil.which("psql")), reason="needs a Postgres (PGHOST) and psql")


def psql(sql, database="aml_ops"):
    return subprocess.run(["psql", "-X", "-q", "-At", "-v", "ON_ERROR_STOP=1", "-d", database, "-c", sql], capture_output=True, text=True)


def provision(work, **logins):
    """`logins`: name -> the roles that it may take."""
    (work / "names").write_text("".join(f"{name}\n" for name in logins))
    for name, roles in logins.items():
        for what, value in {"password": "x" * 20, "limit": "2", "database": "no", "member_of": roles}.items():
            (work / f"{name}.{what}").write_text(value)
    return subprocess.run(["sh", str(FILES / "provision.sh")], env={**os.environ, "WORK": str(work)}, capture_output=True, text=True)


@pytest.fixture(scope="module", autouse=True)
def database(tmp_path_factory):
    done = provision(tmp_path_factory.mktemp("work"))
    assert done.returncode == 0 and "schema ready: aml_ops.model_gov" in done.stdout, done.stderr


@pytest.fixture
def model(request):
    """A name that no other test uses."""
    name = "t_" + re.sub(r"[^a-z0-9]+", "_", request.node.name.lower())
    psql(f"DELETE FROM model_gov.model_version WHERE model_id = '{name}'")
    yield name
    psql(f"DELETE FROM model_gov.model_version WHERE model_id = '{name}'")


def act(role, who, sql):
    """(whether it was done, what Postgres answered)."""
    done = psql(f"SET ROLE role_{role}; SET app.user_id = '{who}'; {sql}")
    return done.returncode == 0, (done.stdout + done.stderr).strip()


def move(model, role, who, to, version=1, **given):
    extra = "".join(f", p_{name} => '{value}'" for name, value in given.items())
    return act(role, who, f"SELECT model_gov.transition('{model}', {version}, '{to}'{extra})")


def state(model, version=1):
    """[status, developer, validator, hash, report]."""
    return psql("SELECT status, developer, coalesce(validator, ''), coalesce(artifact_sha256, ''), coalesce(report_uri, '') FROM model_gov.model_version "
                f"WHERE model_id = '{model}' AND version = {version}").stdout.strip().split("|")


def until(model, status, version=1):
    """A version that has come as far as `status`, each step by who may make it. The first has the hash SHA, the second OTHER."""
    sha = {1: SHA, 2: OTHER}[version]
    assert act("developer", "analyst1", f"SELECT model_gov.draft('{model}')") == (True, str(version))
    steps = {"SUBMITTED": ("developer", "analyst1", {"sha": sha, "run": f"run-{model}-{version}"}), "VALIDATED": ("validator", "validator1", {"report": REPORT}), "ACTIVE": ("mlops", "svc-mlops", {"sha": sha})}
    for to, (role, who, given) in steps.items():
        if state(model, version)[0] == status:
            return
        assert move(model, role, who, to, version, **given)[0]


def refused(answer, words="not allowed"):
    return answer[0] is False and words in answer[1]


def test_the_whole_way_keeps_who_did_what(model):
    until(model, "ACTIVE")
    assert state(model) == ["ACTIVE", "analyst1", "validator1", SHA, REPORT]
    assert psql(f"SELECT validated_at = current_date FROM model_gov.model_version WHERE model_id = '{model}'").stdout.strip() == "t"


def test_g1_nobody_validates_their_own_model(model):
    until(model, "SUBMITTED")
    assert refused(move(model, "validator", "analyst1", "VALIDATED", report=REPORT)) and state(model)[0] == "SUBMITTED"


def test_g2_the_roles_change_nothing_but_through_the_functions(model):
    until(model, "DRAFT")
    for role in ("developer", "validator", "mlops", "auditor"):
        for sql in (f"UPDATE model_gov.model_version SET status = 'ACTIVE' WHERE model_id = '{model}'", "DELETE FROM model_gov.model_version",
                    f"INSERT INTO model_gov.model_version (model_id, version, developer, status) VALUES ('{model}', 2, 'x', 'ACTIVE')"):
            assert refused(act(role, "analyst1", sql), "permission denied"), (role, sql)
        assert act(role, "x", f"SELECT status FROM model_gov.model_version WHERE model_id = '{model}'") == (True, "DRAFT")
    assert refused(move(model, "auditor", "auditor1", "SUBMITTED", sha=SHA), "permission denied")


def test_g3_g6_g7_the_validator_judges_what_was_submitted_with_a_report_and_does_not_activate(model):
    until(model, "DRAFT")
    assert refused(move(model, "validator", "validator1", "VALIDATED", report=REPORT))
    assert move(model, "developer", "analyst1", "SUBMITTED", sha=SHA, run="run-1")[0]
    assert refused(move(model, "validator", "validator1", "VALIDATED")) and refused(move(model, "validator", "validator1", "VALIDATED", report=""), "check constraint")
    assert move(model, "validator", "validator1", "VALIDATED", report=REPORT)[0] and refused(move(model, "validator", "validator1", "ACTIVE", sha=SHA))


def test_g4_only_the_artifact_that_was_judged_becomes_active(model):
    """Nor without saying which: a comparison with a missing hash is NULL, which is not a refusal."""
    until(model, "VALIDATED")
    assert refused(move(model, "mlops", "svc-mlops", "ACTIVE", sha=OTHER)) and refused(move(model, "mlops", "svc-mlops", "ACTIVE"))
    assert state(model)[0] == "VALIDATED" and move(model, "mlops", "svc-mlops", "ACTIVE", sha=SHA)[0]


@pytest.mark.parametrize("status", ["DRAFT", "SUBMITTED", "REJECTED"])
def test_g5_g9_what_was_not_validated_is_never_active(model, status):
    until(model, "SUBMITTED" if status == "REJECTED" else status)
    if status == "REJECTED":
        assert move(model, "validator", "validator1", "REJECTED", report=REPORT)[0]
    assert refused(move(model, "mlops", "svc-mlops", "ACTIVE", sha=SHA)) and state(model)[0] == status


def test_g8_one_version_is_active_and_the_one_before_can_come_back(model):
    until(model, "ACTIVE")
    until(model, "ACTIVE", version=2)
    assert (state(model)[0], state(model, 2)[0]) == ("RETIRED", "ACTIVE")
    assert "one_active_per_model" in psql(f"UPDATE model_gov.model_version SET status = 'ACTIVE' WHERE model_id = '{model}'").stderr          # not even by hand
    assert refused(move(model, "mlops", "svc-mlops", "ACTIVE")) and move(model, "mlops", "svc-mlops", "ACTIVE", sha=SHA)[0]
    assert (state(model)[0], state(model, 2)[0]) == ("ACTIVE", "RETIRED") and state(model)[2] == "validator1"


def test_g10_an_overdue_version_is_only_flagged(model):
    until(model, "ACTIVE")
    psql(f"UPDATE model_gov.model_version SET validated_at = current_date - 400 WHERE model_id = '{model}'")
    assert act("auditor", "auditor1", f"SELECT overdue FROM model_gov.v_revalidation_overdue WHERE model_id = '{model}'") == (True, "t")
    assert move(model, "mlops", "svc-mlops", "RETIRED")[0]


def test_a_draft_is_made_by_a_developer_who_says_who_they_are_and_nobody_else_submits_it(model):
    for role in ("validator", "mlops", "auditor"):
        assert refused(act(role, "x", f"SELECT model_gov.draft('{model}')"), "permission denied")
    assert refused(act("developer", "", f"SELECT model_gov.draft('{model}')"), "check constraint")
    until(model, "DRAFT")
    assert refused(move(model, "developer", "analyst2", "SUBMITTED", sha=SHA, run="r")) and refused(move(model, "developer", "analyst1", "SUBMITTED", run="r"))
    assert refused(move(model, "developer", "analyst1", "SUBMITTED", sha=SHA))              # where the artifact is must be known too
    assert refused(move(model, "developer", "analyst1", "SUBMITTED", sha="not-a-hash", run="r"), "check constraint") and refused(move(model, "developer", "", "SUBMITTED", sha=SHA), "empty")


def test_a_run_of_mlflow_is_submitted_once_and_kept(model):
    until(model, "VALIDATED")
    kept = psql(f"SELECT mlflow_run_id FROM model_gov.model_version WHERE model_id = '{model}'").stdout.strip()
    assert kept == f"run-{model}-1" and act("developer", "analyst1", f"SELECT model_gov.draft('{model}')") == (True, "2")
    assert refused(move(model, "developer", "analyst1", "SUBMITTED", 2, sha=OTHER, run=kept), "one_submission_per_run")


def test_a_file_has_one_standing_version_and_may_come_again_after_it_was_rejected(model):
    until(model, "SUBMITTED")
    assert act("developer", "analyst1", f"SELECT model_gov.draft('{model}')") == (True, "2")
    assert refused(move(model, "developer", "analyst1", "SUBMITTED", 2, sha=SHA, run="again"), "one_standing_version_per_file")
    assert move(model, "validator", "validator1", "REJECTED", report=REPORT)[0] and move(model, "developer", "analyst1", "SUBMITTED", 2, sha=SHA, run="again")[0]


def test_a_login_acts_only_in_a_role_that_it_took_and_may_take(model):
    """A member of a role has its rights at once. The functions ask which role was taken, so that a login that has two says which."""
    psql("DROP ROLE IF EXISTS t_login; CREATE ROLE t_login NOLOGIN IN ROLE role_developer, role_mlops")
    until(model, "DRAFT")
    nothing_taken = psql(f"SET SESSION AUTHORIZATION t_login; SET app.user_id = 'x'; SELECT model_gov.draft('{model}')")
    nor_submits = psql(f"SET SESSION AUTHORIZATION t_login; SET app.user_id = 'analyst1'; SELECT model_gov.transition('{model}', 1, 'SUBMITTED', '{SHA}')")
    other_side = psql("SET SESSION AUTHORIZATION t_login; SET ROLE role_validator")
    psql("DROP ROLE t_login")
    assert nothing_taken.returncode != 0 and "only role_developer" in nothing_taken.stderr and "permission denied" in other_side.stderr
    assert "not allowed for role none" in nor_submits.stderr


def test_a_login_that_changes_sides_leaves_the_first(tmp_path):
    def roles():
        return psql("SELECT string_agg(r.rolname, ',' ORDER BY 1) FROM pg_auth_members m JOIN pg_roles r ON r.oid = m.roleid WHERE m.member = 't_person'::regrole").stdout.strip()
    try:
        assert provision(tmp_path, t_person="role_developer,pg_monitor").returncode == 0 and roles() == "pg_monitor,role_developer"
        assert provision(tmp_path, t_person="role_validator").returncode == 0 and roles() == "pg_monitor,role_validator"
    finally:
        psql("DROP ROLE IF EXISTS t_person")


def test_the_second_run_of_the_job_changes_nothing_and_strangers_stay_out(model, tmp_path):
    until(model, "ACTIVE")
    before, done = state(model), provision(tmp_path)
    assert done.returncode == 0 and state(model) == before
    assert psql("SELECT rolcanlogin::text || rolsuper::text FROM pg_roles WHERE rolname = 'aml_ops'").stdout.strip() == "falsefalse"
    psql("DROP ROLE IF EXISTS t_stranger; CREATE ROLE t_stranger NOLOGIN")
    may = psql("SELECT has_database_privilege('t_stranger', 'aml_ops', 'CONNECT')").stdout.strip()
    psql("DROP ROLE t_stranger")
    assert may == "f"
