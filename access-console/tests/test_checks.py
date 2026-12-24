"""The checks of a draft (web/checks.py): impact, G1 with a fake and with the real opa binary, G2, G3, G5."""

import json
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path

import pytest

from aml_access_console import policy
from aml_access_console.web import checks
from aml_access_console.web.editor import edit
from aml_access_console.web.views import entry_id

REPO = Path(__file__).resolve().parents[2]
OPA_CHART = REPO / "deploy" / "helm" / "opa"
ADMIN = "admin1@aml.local"


def all_right(_data):
    return 38, []


@pytest.fixture
def live(seed):
    return policy.from_seed(seed)


def add(content, kind, entry):
    return edit(content, kind, "save", entry)


def remove(content, kind, match):
    target = next(entry_id(row) for row in content.to_data()[kind] if match(row))
    return edit(content, kind, "remove", None, target)


def test_a_grant_added_names_who_gains_what_and_warns_on_the_labels(live):
    draft = add(live, "grants", {"role": "svc-eval", "catalogs": ["aml_labels"], "schema": "*", "privileges": ["SELECT"]})
    result = checks.check_draft(live, draft, ADMIN, live.roles, all_right)
    assert result.changed and not result.blocked
    assert result.impact == [f"{len(live.roles['svc-eval'])} member(s) of svc-eval gain SELECT on aml_labels · *"]
    assert result.sensitive and result.warnings[0].startswith("G5")


def test_a_draft_equal_to_live_changes_nothing(live):
    result = checks.check_draft(live, live, ADMIN, live.roles, all_right)
    assert not result.changed and not result.sensitive and result.golden_total == 38


def test_an_admin_cannot_grant_a_role_they_belong_to(live):
    draft = add(live, "grants", {"role": "admin", "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]})
    assert any(line.startswith("G3") for line in checks.check_draft(live, draft, ADMIN, live.roles, all_right).blocked)
    outsider = checks.check_draft(live, draft, "mlro1@aml.local", live.roles, all_right)
    assert not any(line.startswith("G3") for line in outsider.blocked)


def test_an_admin_cannot_lift_a_deny_on_their_role_nor_except_themselves(live):
    deny = {"name": "no-gold", "why": "test", "roles": ["admin"], "catalogs": ["aml_ibm"], "schema": "gold",
            "privileges": ["SELECT"]}
    with_deny = add(live, "denies", deny)
    lifted = remove(with_deny, "denies", lambda d: d["name"] == "no-gold")
    assert any(b.startswith("G3") for b in checks.check_draft(with_deny, lifted, ADMIN, live.roles, all_right).blocked)
    narrowed = edit(with_deny, "denies", "save", {**deny, "roles": ["mlro"]}, entry_id(with_deny.to_data()["denies"][0]))
    assert any(b.startswith("G3") for b in checks.check_draft(with_deny, narrowed, ADMIN, live.roles, all_right).blocked)

    everyone = add(live, "denies", {**deny, "roles": ["*"]})
    excepted = edit(everyone, "denies", "save", {**deny, "roles": ["*"], "except_roles": ["admin"]},
                    entry_id(everyone.to_data()["denies"][0]))
    assert any(b.startswith("G3") for b in checks.check_draft(everyone, excepted, ADMIN, live.roles, all_right).blocked)
    # A deny for everyone may be lifted by an admin: else no admin could ever remove one.
    lifted_all = remove(everyone, "denies", lambda d: d["name"] == "no-gold")
    assert not checks.check_draft(everyone, lifted_all, ADMIN, live.roles, all_right).blocked


def test_a_machine_identity_losing_a_grant_needs_a_confirmation(live):
    draft = remove(live, "grants", lambda g: g["role"] == "svc-eval" and g["catalogs"] == ["aml_shared"])
    result = checks.check_draft(live, draft, ADMIN, live.roles, all_right)
    assert result.needs_confirmation and result.needs_confirmation[0].startswith("G2: svc-eval loses SELECT")
    assert not result.blocked


def test_golden_questions_that_change_or_cannot_run_block_apply(live):
    draft = add(live, "grants", {"role": "auditor", "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]})
    wrong = checks.check_draft(live, draft, ADMIN, live.roles, lambda data: (38, ["auditor reads no gold"]))
    assert wrong.blocked == ["G1 golden question changes its answer: auditor reads no gold"]

    def broken(_data):
        raise checks.GoldenUnavailable("no opa")
    assert checks.check_draft(live, draft, ADMIN, live.roles, broken).blocked == ["G1: no opa"]


def test_the_golden_questions_are_asked_with_the_written_test_principals(live):
    """Not with the members read from Keycloak: a principal missing from its group would make "may not" pass for nothing."""
    seen = {}

    def spy(data):
        seen.update(data)
        return 38, []
    checks.check_draft(live, live, ADMIN, {**live.roles, "analyst": ["someone@aml.local"]}, spy)
    assert seen["roles"] == live.roles and set(seen) == set(policy.ROOTS)


def test_a_grant_that_starts_later_is_checked_at_its_start(live):
    now = datetime(2027, 1, 1, tzinfo=timezone.utc)
    draft = add(live, "grants", {"role": "auditor", "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["MODIFY"],
                                 "valid_from": "2027-01-02T00:00:00Z", "valid_until": "2027-01-03T00:00:00Z"})
    asked = []

    def golden(data):
        active = any(g["role"] == "auditor" and g["privileges"] == ["MODIFY"] for g in data["grants"])
        asked.append(active)
        assert all("valid_from" not in g and "valid_until" not in g for g in data["grants"])
        return 38, ["auditor reads no gold"] if active else []
    result = checks.check_draft(live, draft, ADMIN, live.roles, golden, now=now)
    assert asked == [False, True, False]  # now, at its start, at its end
    assert result.blocked == ["G1 golden question changes its answer: auditor reads no gold (from 2027-01-02T00:00:00+00:00)"]


def _opa() -> str | None:
    return os.environ.get("ACCESS_CONSOLE_TEST_OPA") or shutil.which("opa")


@pytest.fixture
def real_golden(tmp_path, seed):
    opa = _opa()
    if not opa:
        pytest.skip("no opa binary (ACCESS_CONSOLE_TEST_OPA)")
    rego = tmp_path / "policy"
    rego.mkdir()
    shutil.copyfile(OPA_CHART / "files" / "uc.rego", rego / "uc.rego")
    # bootstrap.json as the OPA chart renders it with bundle.enabled (templates/configmap.yaml)
    (rego / "bootstrap.json").write_text(json.dumps({key: seed[key] for key in policy.GIT_ONLY}))
    return checks.OpaGolden(opa, rego, OPA_CHART / "tests")


def test_the_real_opa_answers_every_golden_question_for_the_live_data(live, real_golden):
    total, wrong = real_golden(live.bundle_data())
    assert total >= 30 and wrong == []


def test_the_real_opa_names_the_golden_questions_a_draft_breaks(live, real_golden):
    draft = remove(live, "grants", lambda g: g["role"] == "analyst" and "aml_labels" in g["catalogs"])
    _, wrong = real_golden(draft.bundle_data())
    assert "P4: analyst reads labels" in wrong


def test_the_first_real_change_keeps_every_golden_answer(live, real_golden):
    """svc-eval reads aml_labels (doc 06 P4): what the editor's first real change adds."""
    draft = add(live, "grants", {"role": "svc-eval", "catalogs": ["aml_labels"], "schema": "*", "privileges": ["SELECT"]})
    result = checks.check_draft(live, draft, ADMIN, live.roles, real_golden)
    assert result.blocked == [] and result.golden_wrong == [] and result.sensitive


def test_without_its_files_the_golden_run_fails_closed(tmp_path):
    golden = checks.OpaGolden("/nonexistent/opa", tmp_path, tmp_path)
    with pytest.raises(checks.GoldenUnavailable):
        golden({})


def test_the_real_opa_catches_a_grant_that_breaks_a_golden_question_only_tomorrow(live, real_golden):
    draft = add(live, "grants", {"role": "svc-detect", "catalogs": ["aml_labels"], "schema": "*",
                                 "privileges": ["USE_CATALOG"], "valid_from": "2099-01-01T00:00:00Z"})
    result = checks.check_draft(live, draft, "mlro1@aml.local", live.roles, real_golden)
    assert result.golden_wrong == ["T2: detection never sees the labels catalog (from 2099-01-01T00:00:00+00:00)"]
