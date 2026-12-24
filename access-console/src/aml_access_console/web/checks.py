"""The checks of a draft before Apply (doc 14 s6 step 2, s10 guards).

G1  golden questions: `opa eval` of the real Rego (uc.rego and bootstrap.json of the ConfigMap opa-policy, i.e. the fixed
    denies and the bootstrap admin) with the draft's bundle data; a question whose answer changes blocks Apply.
    The questions name the test principals of data.json, so they are asked with the members written in the draft, not with
    those read from Keycloak (a principal missing from a group would make "may not" pass for nothing). They are asked now
    and at every future valid_from and valid_until of the draft: a grant that starts tomorrow is checked today.
G2  removing a grant of a machine identity (svc-*) needs a confirmation (the full check, "used in the last 7 days", needs the
    decision logs of phase 4).
G3  self-grant blocks: an admin cannot add a grant to a role they belong to, add their role to the exceptions of a deny, or
    change or remove a deny that names their role (P3; another admin must do it). A deny for "*" is not counted, or no
    admin could ever lift one.
G4  bootstrap_admin and fixed_denies cannot be in the draft at all (policy.parse refuses them).
G5  a change that touches aml_labels warns in red, needs a reason, and is counted for the alert (Telegram).
"""

from __future__ import annotations

import json
import shutil
import subprocess
import tempfile
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

from aml_access_console.policy import PolicyContent
from aml_access_console.web import views

SENSITIVE_CATALOGS = {"aml_labels", "*"}
MAX_MOMENTS = 20   # now and the next 19 dates of the draft: each is one `opa eval` of about 10 ms


class GoldenUnavailable(Exception):
    """The golden questions could not be run (no opa binary, no Rego mounted): Apply stays blocked."""


@dataclass
class Checks:
    diff: dict
    impact: list[str] = field(default_factory=list)
    blocked: list[str] = field(default_factory=list)
    needs_confirmation: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    golden_total: int = 0
    golden_wrong: list[str] = field(default_factory=list)
    sensitive: bool = False

    @property
    def changed(self) -> bool:
        d = self.diff
        return any(d[k]["added"] or d[k]["removed"] for k in ("grants", "location_grants")) or \
            any(d["denies"][k] for k in ("added", "removed", "changed")) or bool(d["role_sources"])


class OpaGolden:
    """Runs the golden questions with the official opa binary (copied into the image from openpolicyagent/opa)."""

    def __init__(self, opa: str, rego_dir: Path, golden_dir: Path, timeout: float = 15) -> None:
        self.opa, self.rego_dir, self.golden_dir, self.timeout = opa, rego_dir, golden_dir, timeout

    def __call__(self, bundle_data: dict) -> tuple[int, list[str]]:
        files = {"uc.rego": self.rego_dir, "bootstrap.json": self.rego_dir,
                 "golden.json": self.golden_dir, "golden_test.rego": self.golden_dir}
        missing = [f"{folder}/{name}" for name, folder in files.items() if not (folder / name).is_file()]
        if missing or shutil.which(self.opa) is None and not Path(self.opa).is_file():
            raise GoldenUnavailable(f"cannot run the golden questions: missing {missing or [self.opa]}")
        with tempfile.TemporaryDirectory(prefix="golden-") as work:
            for name, folder in files.items():
                shutil.copyfile(folder / name, Path(work) / name)
            (Path(work) / "draft.json").write_text(json.dumps(bundle_data))
            total = len(json.loads((Path(work) / "golden.json").read_text())["golden_questions"])
            try:
                done = subprocess.run([self.opa, "eval", "--format", "json", "--data", work, "data.aml.golden_test.wrong"],
                                      capture_output=True, text=True, timeout=self.timeout, check=False)
            except (OSError, subprocess.TimeoutExpired) as error:
                raise GoldenUnavailable(f"opa eval failed: {error}") from error
            if done.returncode != 0:
                raise GoldenUnavailable(f"opa eval failed: {done.stderr.strip()[:300]}")
            result = json.loads(done.stdout).get("result") or []
            wrong = result[0]["expressions"][0]["value"] if result else []
        return total, sorted(wrong)


def _touches_labels(entry: dict) -> bool:
    return bool(SENSITIVE_CATALOGS & set(entry.get("catalogs", [])))


def _where(entry: dict) -> str:
    places = entry.get("catalogs") or entry.get("locations") or []
    schema = entry.get("schema")
    return ", ".join(places) + (f" · {schema}" if schema else "")


def check_draft(live_content: PolicyContent, draft: PolicyContent, editor: str, membership: dict[str, list[str]],
                golden: Callable[[dict], tuple[int, list[str]]], now: datetime | None = None) -> Checks:
    """Everything shown before Apply. `membership`: the members served now (the last snapshot), to name who is affected."""
    diff = views.diff_versions(live_content, draft)
    checks = Checks(diff=diff)
    mine = {role for role, members in membership.items() if editor in members}

    for kind in ("grants", "location_grants"):
        for entry in diff[kind]["added"]:
            members = membership.get(entry["role"], [])
            until = f", until {entry['valid_until']}" if entry.get("valid_until") else ""
            checks.impact.append(f"{len(members)} member(s) of {entry['role']} gain {', '.join(entry['privileges'])} "
                                 f"on {_where(entry)}{until}")
            if entry["role"] in mine:
                checks.blocked.append(f"G3 self-grant: you are a member of {entry['role']}; another admin must add this")
            checks.sensitive |= _touches_labels(entry)
        for entry in diff[kind]["removed"]:
            members = membership.get(entry["role"], [])
            checks.impact.append(f"{len(members)} member(s) of {entry['role']} lose {', '.join(entry['privileges'])} "
                                 f"on {_where(entry)}")
            if entry["role"].startswith("svc-"):
                checks.needs_confirmation.append(
                    f"G2: {entry['role']} loses {', '.join(entry['privileges'])} on {_where(entry)}: "
                    "confirm that its jobs no longer need it")
            checks.sensitive |= _touches_labels(entry)

    old_denies = {d["name"]: d for d in live_content.to_data().get("denies", [])}
    for deny in diff["denies"]["added"]:
        checks.impact.append(f"deny {deny['name']}: refuses {', '.join(deny['privileges'])} on {_where(deny)} to "
                             f"{', '.join(deny['roles'])}" + (f" except {', '.join(deny['except_roles'])}"
                                                               if deny.get("except_roles") else ""))
        checks.sensitive |= _touches_labels(deny)
    for deny in diff["denies"]["removed"] + diff["denies"]["changed"]:
        before = old_denies.get(deny["name"], deny)
        lifted = deny in diff["denies"]["removed"]
        checks.impact.append(f"deny {deny['name']} {'removed' if lifted else 'changed'}")
        # Any change to a deny that names the editor's role could loosen it for them (fewer roles, catalogs or privileges).
        named = (set(before["roles"]) - {"*"}) & mine
        newly_excepted = (set(deny.get("except_roles", [])) - set(before.get("except_roles", []))) & mine
        if named or newly_excepted:
            checks.blocked.append(f"G3 self-grant: the deny {deny['name']} applies to your role "
                                  f"{', '.join(sorted(named | newly_excepted))}; another admin must change it")
        checks.sensitive |= _touches_labels(before) or _touches_labels(deny)

    if checks.sensitive:
        checks.warnings.append("G5: this touches aml_labels, the sealed labels (doc 06 P4). The auditor is alerted.")

    try:
        checks.golden_total, checks.golden_wrong = golden_over_time(draft, golden, now or datetime.now(timezone.utc))
    except GoldenUnavailable as error:
        checks.blocked.append(f"G1: {error}")
    else:
        checks.blocked += [f"G1 golden question changes its answer: {why}" for why in checks.golden_wrong]
    return checks


def _instant(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def at(data: dict, moment: datetime) -> dict:
    """The bundle data as OPA will see it at `moment`: only the dated grants active then, without their dates."""
    def active(entry: dict) -> bool:
        start, end = entry.get("valid_from"), entry.get("valid_until")
        return (not start or _instant(start) <= moment) and (not end or moment < _instant(end))

    undated = lambda entry: {k: v for k, v in entry.items() if k not in ("valid_from", "valid_until")}  # noqa: E731
    return {**data, **{kind: [undated(e) for e in data[kind] if active(e)] for kind in ("grants", "location_grants")}}


def golden_over_time(draft: PolicyContent, golden: Callable[[dict], tuple[int, list[str]]],
                     now: datetime) -> tuple[int, list[str]]:
    """The golden questions now and at each future date of the draft (at most MAX_MOMENTS); the `why` of each wrong one,
    with the moment when it is not now."""
    data = draft.bundle_data()
    dates = {_instant(e[k]) for kind in ("grants", "location_grants") for e in data[kind]
             for k in ("valid_from", "valid_until") if e.get(k)}
    moments = [now] + sorted(d for d in dates if d > now)[:MAX_MOMENTS - 1]
    total, wrong = 0, []
    for moment in moments:
        total, found = golden(at(data, moment) if dates else data)
        when = "" if moment is now else f" (from {moment.isoformat()})"
        wrong += [f"{why}{when}" for why in found if f"{why}{when}" not in wrong]
    return total, wrong


def membership_roles(content: PolicyContent, membership: dict[str, list[str]]) -> dict[str, list[str]]:
    """The roles as the bundle would serve them: the members read from Keycloak where there are some, else those written."""
    return {role: membership.get(role, members) for role, members in content.roles.items()}
