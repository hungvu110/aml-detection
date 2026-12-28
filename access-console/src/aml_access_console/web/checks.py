"""The checks of a draft before Apply (doc 14 s6 step 2, s10 guards).

G1  golden questions: `opa eval` of the real Rego (uc.rego and bootstrap.json of the ConfigMap opa-policy, i.e. the fixed
    denies and the bootstrap admin) with the draft's bundle data; a question whose answer changes blocks Apply.
    The questions name the test principals of data.json, so they are asked with the members written in the draft, not with
    those read from Keycloak (a principal missing from a group would make "may not" pass for nothing). They are asked now
    and at every future valid_from and valid_until of the draft: a grant that starts tomorrow is checked today.
G2  machine lockout: removing a grant of a machine identity (svc-*) needs a confirmation. With the decision logs (phase 4a),
    every question a svc-* identity was allowed in the last 7 days is also asked again of live and of the draft, now and at
    each future date of the draft (web/lockout.py); each one live allows and the draft refuses needs the confirmation too
    (a new deny, a narrowed schema, a grant that ends). The logs can miss decisions, so the replay adds to the confirmation
    of a lost grant and never replaces it.
G3  self-grant blocks: an admin cannot add a grant to a role they belong to, add their role to the exceptions of a deny, or
    change or remove a deny that names their role (P3; another admin must do it). A deny for "*" is not counted, or no
    admin could ever lift one.
G4  bootstrap_admin and fixed_denies cannot be in the draft at all (policy.parse refuses them).
G5  a change that touches aml_labels warns in red, needs a reason, and is counted for the alert (Telegram).
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

from aml_access_console import subjects
from aml_access_console.policy import PolicyContent, excepts, names_users_or_groups, where, who
from aml_access_console.web import views
from aml_access_console.web.opa_run import OpaUnavailable, evaluate

SENSITIVE_CATALOGS = {"aml_labels", "*"}
MAX_MOMENTS = 20   # now and the next 19 dates of the draft: each is one `opa eval` of about 10 ms


# The golden questions could not be run (no opa binary, no Rego mounted): Apply stays blocked.
GoldenUnavailable = OpaUnavailable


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
    replay: object | None = None    # web.lockout.Replay: G2's replay of last week's machine questions, when configured

    @property
    def changed(self) -> bool:
        d = self.diff
        return any(d[k]["added"] or d[k]["removed"] for k in ("grants", "location_grants")) or \
            any(d["denies"][k] for k in ("added", "removed", "changed")) or bool(d["role_sources"])


class OpaGolden:
    """Runs the golden questions with the official opa binary (copied into the image from openpolicyagent/opa)."""

    def __init__(self, opa: str, rego_dir: Path, golden_dir: Path, timeout: float = 15) -> None:
        self.opa, self.rego_dir, self.golden_dir, self.timeout = opa, rego_dir, golden_dir, timeout

    @property
    def identities(self) -> dict:
        """The test principals as Keycloak names them (golden_identities.json, from the realm file, doc 14 s16.7)."""
        try:
            return json.loads((self.golden_dir / "golden_identities.json").read_text())
        except (OSError, ValueError, KeyError) as error:
            # Without them a "may not" question would pass for nothing against a user or group grant.
            raise GoldenUnavailable(f"cannot read golden_identities.json: {error}") from error

    def __call__(self, bundle_data: dict) -> tuple[int, list[str]]:
        golden = self.golden_dir / "golden.json"
        known = self.identities   # a grant to a user or a group reaches them as it would in the cluster
        bundle_data = {**bundle_data, "users": known["users"], "groups": known["groups"]}
        files = {"uc.rego": self.rego_dir / "uc.rego", "bootstrap.json": self.rego_dir / "bootstrap.json",
                 "golden.json": golden, "golden_test.rego": self.golden_dir / "golden_test.rego",
                 "draft.json": json.dumps(bundle_data)}
        try:
            wrong = evaluate(self.opa, files, "data.aml.golden_test.wrong", self.timeout) or []
        except OpaUnavailable as error:
            raise GoldenUnavailable(f"cannot run the golden questions: {error}") from error
        return len(json.loads(golden.read_text())["golden_questions"]), sorted(wrong)


SUBJECT_KEYS = {"role", "roles", "users", "groups", "except_roles", "except_users", "except_groups", "privileges", "name",
                "why"}


def _place(entry: dict) -> dict:
    """What an entry covers, without who: catalogs or locations, schema, tables, columns, dates (lists in any order)."""
    return {k: sorted(v) if isinstance(v, list) else v for k, v in entry.items() if k not in SUBJECT_KEYS}


def _reach(entry: dict, accounts: set[str]) -> str:
    if entry.get("role"):
        return f"{len(accounts)} member(s) of {entry['role']}"
    return f"{who(entry)} ({len(accounts)} account(s))"


MACHINE_PREFIX = "service-account-svc-"   # the users of the svc-* clients (doc 06 s7): what G2 protects


def _touches_labels(entry: dict) -> bool:
    return bool(SENSITIVE_CATALOGS & set(entry.get("catalogs", [])))


def _where(entry: dict) -> str:
    return where(entry)


def check_draft(live_content: PolicyContent, draft: PolicyContent, editor: str, membership: dict[str, list[str]],
                golden: Callable[[dict], tuple[int, list[str]]], now: datetime | None = None,
                lockout: Callable[[dict, list], object] | None = None, maps: dict | None = None) -> Checks:
    """Everything shown before Apply. `membership`: the members served now (the last snapshot), to name who is affected.
    `lockout`: (live data served now, [(moment, draft data served then)]) -> web.lockout.Replay (G2). `maps`: the
    Keycloak users and groups of the last snapshot (doc 14 s16.7), to name who a user or group entry reaches."""
    now = now or datetime.now(timezone.utc)
    diff = views.diff_versions(live_content, draft)
    checks = Checks(diff=diff)
    maps = maps or {"users": {}, "groups": {}}
    mine = {role for role, members in membership.items() if editor.lower() in {m.lower() for m in members}}
    holders: dict[str, int] = {}
    for email in maps["users"].values():
        holders[email] = holders.get(email, 0) + 1
    # Who the editor is in Keycloak (doc 14 s16.7): their usernames and groups, for G3 on user and group entries.
    my_names = {u for u, e in maps["users"].items() if e == editor.lower()}
    my_groups = {g for g, users in maps["groups"].items() if set(users) & my_names}
    changed_subjects = [e for kind in ("grants", "location_grants") for e in diff[kind]["added"] + diff[kind]["removed"]
                        if names_users_or_groups(e)]
    changed_subjects += [d for d in diff["denies"]["added"] + diff["denies"]["removed"] + diff["denies"]["changed"]
                         if names_users_or_groups(d)]
    if maps["users"] or maps["groups"]:
        # A name Keycloak does not have reaches no one: a typo in a deny would quietly lift it, one in a grant gives nothing.
        unknown = sorted({f"user {u}" for e in changed_subjects if e not in diff["denies"]["removed"]
                          for kind in ("users", "except_users") for u in e.get(kind, []) if u != "*" and u not in maps["users"]} |
                         {f"group {g}" for e in changed_subjects if e not in diff["denies"]["removed"]
                          for kind in ("groups", "except_groups") for g in e.get(kind, []) if g != "*" and g not in maps["groups"]})
        added_now = [e for kind in ("grants", "location_grants") for e in diff[kind]["added"]] + \
            diff["denies"]["added"] + diff["denies"]["changed"]
        unknown = [n for n in unknown if any(n.split(" ", 1)[1] in e.get(k, []) for e in added_now
                                             for k in ("users", "groups", "except_users", "except_groups"))]
        if unknown:
            checks.blocked.append(f"users and groups: {', '.join(unknown)} not in Keycloak (the last sync); fix the name or"
                                  " Keycloak first")
    roles_added = [e for kind in ("grants", "location_grants") for e in diff[kind]["added"] if e.get("role")]
    roles_added += [d for d in diff["denies"]["added"] + diff["denies"]["changed"] if d.get("roles") or d.get("except_roles")]
    if roles_added:
        # uc.rego has no roles since step C (doc 14 s16.7): such an entry would give nothing, or refuse everyone.
        checks.blocked.append("roles: this draft adds an entry that names a role, which OPA no longer reads; name Keycloak"
                              " users or groups instead")
    if changed_subjects and not my_names:
        # G3 cannot run: an admin unknown to the maps (no snapshot yet, or the users could not be read) could add their own
        # username or group. Fail closed.
        checks.blocked.append("G3: the console cannot tell who you are in Keycloak (no users read yet, or your e-mail is not"
                              " there), so a change that names users or groups cannot be checked against you")
    known = None
    try:
        known = getattr(golden, "identities", None)
    except GoldenUnavailable:
        known = None
    if known is not None:
        unknown = sorted({f"user {u}" for e in changed_subjects for u in e.get("users", []) + e.get("except_users", [])
                          if u != "*" and u not in known["users"]} |
                         {f"group {g}" for e in changed_subjects for g in e.get("groups", []) + e.get("except_groups", [])
                          if g != "*" and g not in known["groups"]})
        if unknown:
            checks.warnings.append(f"G1 cannot test {', '.join(unknown)}: the golden questions know only the users and"
                                   " groups of the realm file (golden_identities.json); check what they reach by hand")
    if lockout is not None and checks.changed:
        served = {"roles": membership_roles(live_content, membership), "users": maps["users"], "groups": maps["groups"]}
        live_now = {**at(live_content.bundle_data(), now), **served}
        roles = membership_roles(draft, membership)
        data = draft.bundle_data()
        checks.replay = lockout(live_now, [(moment, {**at(data, moment), **served, "roles": roles})
                                           for moment in moments(data, now)])
        checks.needs_confirmation += [f"G2: {line}: confirm that the job no longer needs it"
                                      for line in checks.replay.refused]
        if checks.replay.state == "failed":
            checks.needs_confirmation.append(f"G2: last week's machine questions could not be asked again "
                                             f"({checks.replay.reason}): confirm that no svc-* job loses a right it needs")

    def emails(entry: dict) -> set[str]:
        """Who an entry reaches now, by e-mail: the members of its role, or its users and the members of its groups."""
        if entry.get("role"):
            return {e.lower() for e in membership.get(entry["role"], [])}
        names = set(entry.get("users", [])) | {u for g in entry.get("groups", []) for u in maps["groups"].get(g, [])}
        # An e-mail that two accounts share gets no user or group grant from uc.rego: it is not reached.
        return {maps["users"][u] for u in names if u in maps["users"] and holders.get(maps["users"][u], 0) == 1}

    targets = {**subjects.role_targets(live_content), **subjects.role_targets(draft)}

    def parts(entry: dict, prefix: str = "") -> set[tuple[str, str]]:
        """The subjects an entry names, with each role expanded to what it stands for (its group or service account)."""
        out = set()
        for role in ([entry[prefix + "role"]] if entry.get(prefix + "role") else []) + entry.get(prefix + "roles", []):
            out |= {("role", role)} | targets.get(role, set())
        out |= {("user", u) for u in entry.get(prefix + "users", [])} | {("group", g) for g in entry.get(prefix + "groups", [])}
        return out

    def editor_parts(entry: dict, prefix: str = "") -> set[tuple[str, str]]:
        """How an entry names the editor: by a role of theirs, their username or one of their groups."""
        out = {("role", r) for r in ([entry.get(prefix + "role")] + entry.get(prefix + "roles", [])) if r in mine}
        out |= {("user", u) for u in entry.get(prefix + "users", []) if u in my_names}
        out |= {("group", g) for g in entry.get(prefix + "groups", []) if g in my_groups}
        return out

    def renamed_from(entry: dict, others: list[dict]) -> bool:
        """The entry only renames, for the editor, one that goes: same place, privileges at most the same, and it names
        the editor through the same subject (a role becomes its own group or account, not another group nor the user)."""
        return any(_place(o) == _place(entry) and set(o["privileges"]) >= set(entry["privileges"]) and
                   editor_parts(entry) <= parts(o) for o in others)

    def covered_by(entry: dict, others: list[dict], people: set[str]) -> bool:
        """Another entry of the same resource and dates, with these privileges at least, reaches these people too: moving
        a grant from a role to its group (doc 14 s16.7) is then neither a gain nor a loss for them."""
        return any(_place(o) == _place(entry) and set(o["privileges"]) >= set(entry["privileges"]) and people <= emails(o)
                   for o in others)

    def reached(entry: dict) -> set[str]:
        """The accounts a grant reaches now: its role's members, or its users and the members of its groups."""
        if entry.get("role"):
            return set(membership.get(entry["role"], []))
        return set(entry.get("users", [])) | {u for g in entry.get("groups", []) for u in maps["groups"].get(g, [])}

    def names_editor(d: dict) -> bool:
        return bool((set(d.get("roles", [])) - {"*"}) & mine or (set(d.get("users", [])) - {"*"}) & my_names or
                    (set(d.get("groups", [])) - {"*"}) & my_groups)

    def spares_editor(d: dict) -> bool:
        return bool(set(d.get("except_roles", [])) & mine or set(d.get("except_users", [])) & my_names or
                    set(d.get("except_groups", [])) & my_groups)

    def self_named(entry: dict) -> list[str]:
        why = [f"a member of {entry['role']}"] if entry.get("role") in mine else []
        why += [f"the user {u}" for u in sorted(set(entry.get("users", [])) & my_names)]
        why += [f"a member of {g}" for g in sorted(set(entry.get("groups", [])) & my_groups)]
        return why

    def machines(entry: dict) -> bool:
        if entry.get("role"):
            return entry["role"].startswith("svc-")
        if entry.get("groups") and not maps["groups"]:
            return True   # who is in the group is unknown: it may hold a service account
        return any(u.startswith(MACHINE_PREFIX) for u in reached(entry))

    for kind in ("grants", "location_grants"):
        for entry in diff[kind]["added"]:
            until = f", until {entry['valid_until']}" if entry.get("valid_until") else ""
            checks.impact.append(f"{_reach(entry, reached(entry))} gain {', '.join(entry['privileges'])} "
                                 f"on {_where(entry)}{until}")
            why = self_named(entry)
            if why and not renamed_from(entry, diff[kind]["removed"]):
                checks.blocked.append(f"G3 self-grant: you are {', '.join(why)}; another admin must add this")
            checks.sensitive |= _touches_labels(entry)
        for entry in diff[kind]["removed"]:
            checks.impact.append(f"{_reach(entry, reached(entry))} lose {', '.join(entry['privileges'])} "
                                 f"on {_where(entry)}")
            accounts = emails(entry) if entry.get("role") else \
                {maps["users"][u] for u in reached(entry) if u.startswith(MACHINE_PREFIX) and u in maps["users"]}
            if machines(entry) and not (accounts and covered_by(entry, diff[kind]["added"], accounts)):
                checks.needs_confirmation.append(
                    f"G2: {who(entry)} loses {', '.join(entry['privileges'])} on {_where(entry)}: "
                    "confirm that its jobs no longer need it")
            checks.sensitive |= _touches_labels(entry)

    old_denies = {d["name"]: d for d in live_content.to_data().get("denies", [])}
    renaming = bool(diff["denies"]["removed"] or diff["denies"]["changed"])
    for deny in diff["denies"]["added"]:
        but = excepts(deny)
        # A deny removed and another added is also a rename: the new one must not except the editor.
        spared = [f"your role {r}" for r in sorted(set(deny.get("except_roles", [])) & mine)]
        spared += [f"you ({u})" for u in sorted(set(deny.get("except_users", [])) & my_names)]
        spared += [f"your group {g}" for g in sorted(set(deny.get("except_groups", [])) & my_groups)]
        if renaming and spared:
            checks.blocked.append(f"G3 self-grant: the deny {deny['name']} excepts {', '.join(spared)} while another deny"
                                  " goes or changes; another admin must make this change")
        checks.impact.append(f"deny {deny['name']}: refuses {', '.join(deny['privileges'])} on {_where(deny)} to "
                             f"{who(deny)}" + (f" except {but}" if but else ""))
        checks.sensitive |= _touches_labels(deny)
    for deny in diff["denies"]["removed"] + diff["denies"]["changed"]:
        before = old_denies.get(deny["name"], deny)
        lifted = deny in diff["denies"]["removed"]
        checks.impact.append(f"deny {deny['name']} {'removed' if lifted else 'changed'}")
        # Any change to a deny that names the editor could loosen it for them (fewer subjects, catalogs or privileges), and
        # so does a new exception that covers them.
        named = [f"your role {r}" for r in sorted((set(before.get("roles", [])) - {"*"}) & mine)]
        named += [f"you ({u})" for u in sorted((set(before.get("users", [])) - {"*"}) & my_names)]
        named += [f"your group {g}" for g in sorted((set(before.get("groups", [])) - {"*"}) & my_groups)]
        named += [f"your role {r}" for r in sorted((set(deny.get("except_roles", [])) - set(before.get("except_roles", [])))
                                                   & mine)]
        named += [f"you ({u})" for u in sorted((set(deny.get("except_users", [])) - set(before.get("except_users", [])))
                                               & my_names)]
        named += [f"your group {g}" for g in sorted((set(deny.get("except_groups", [])) -
                                                     set(before.get("except_groups", []))) & my_groups)]
        # A deny moved from the editor's role to their group, with the same resource and privileges, still refuses them
        # and spares them no more than before: that is no loosening (doc 14 s16.7).
        reaches = lambda d: names_editor(d) or any("*" in d.get(k, []) for k in ("roles", "users", "groups"))  # noqa: E731
        same = not lifted and _place(deny) == _place(before) and set(deny["privileges"]) == set(before["privileges"]) and \
            reaches(deny) and reaches(before) and editor_parts(deny, "except_") <= parts(before, "except_")
        if named and not same:
            checks.blocked.append(f"G3 self-grant: the deny {deny['name']} applies to {', '.join(dict.fromkeys(named))};"
                                  " another admin must change it")
        checks.sensitive |= _touches_labels(before) or _touches_labels(deny)

    if checks.sensitive:
        checks.warnings.append("G5: this touches aml_labels, the sealed labels (doc 06 P4). The auditor is alerted.")

    try:
        checks.golden_total, checks.golden_wrong = golden_over_time(draft, golden, now)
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
    dated = _has_dates(data)
    total, wrong = 0, []
    for moment in moments(data, now):
        total, found = golden(at(data, moment) if dated else data)
        when = "" if moment is now else f" (from {moment.isoformat()})"
        wrong += [f"{why}{when}" for why in found if f"{why}{when}" not in wrong]
    return total, wrong


def _has_dates(data: dict) -> bool:
    return any(e.get(k) for kind in ("grants", "location_grants") for e in data[kind] for k in ("valid_from", "valid_until"))


def moments(data: dict, now: datetime) -> list[datetime]:
    """Now, then each future valid_from and valid_until of the data (at most MAX_MOMENTS in all)."""
    dates = {_instant(e[k]) for kind in ("grants", "location_grants") for e in data[kind]
             for k in ("valid_from", "valid_until") if e.get(k)}
    return [now] + sorted(d for d in dates if d > now)[:MAX_MOMENTS - 1]


def membership_roles(content: PolicyContent, membership: dict[str, list[str]]) -> dict[str, list[str]]:
    """The roles as the bundle would serve them: the members read from Keycloak where there are some, else those written."""
    return {role: membership.get(role, members) for role, members in content.roles.items()}
