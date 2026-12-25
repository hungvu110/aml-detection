"""Guard G2 with the decision logs (doc 14 s10, phase 4a): would the draft refuse what a machine identity did last week?

Every question a svc-* identity asked in the last 7 days and was allowed is asked again of the real Rego (uc.rego and
bootstrap.json, as the golden questions are), with the live data and with the draft's data, now and at each future date of the
draft; the members are those served now. A question that live allows and the draft refuses needs the admin's confirmation that
the job no longer needs it. This catches a new deny, a narrowed schema and a grant that ends on a date, which the list of
removed grants does not show.

The replay adds to the confirmation of every grant a svc-* identity loses (checks.py); it never replaces it. The decision logs
can miss decisions (OPA drops the oldest past its 8 MiB buffer while the console is down, a restart loses its buffer), so "not
used last week" cannot be proved from them.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path

from aml_access_console.decisions import resource_name
from aml_access_console.web.opa_run import OpaUnavailable, evaluate

DAYS = 7
log = logging.getLogger("aml_access_console")
REPLAY_REGO = """package aml.replay

import rego.v1

import data.aml.uc

refused contains i if {
	some i, q in data.replay.questions
	not uc.decision.allow with input as q
}
"""


@dataclass
class Replay:
    state: str                      # "done", "too_few_days" (less than DAYS of decision logs) or "failed"
    asked: int = 0                  # distinct machine questions replayed
    refused: list[str] = field(default_factory=list)   # one line per question that live allows and the draft refuses
    reason: str = ""                # why it failed


class MachineLockout:
    def __init__(self, opa: str, rego_dir: Path, timeout: float = 15) -> None:
        self.opa, self.rego_dir, self.timeout = opa, rego_dir, timeout

    def _refused(self, data: dict, questions: list[dict]) -> set[int]:
        files = {"uc.rego": self.rego_dir / "uc.rego", "bootstrap.json": self.rego_dir / "bootstrap.json",
                 "replay.rego": REPLAY_REGO, "data.json": json.dumps(data),
                 "questions.json": json.dumps({"replay": {"questions": questions}})}
        return set(evaluate(self.opa, files, "data.aml.replay.refused", self.timeout) or [])

    def __call__(self, store, live: dict, draft_moments: list[tuple[datetime, dict]], now: datetime) -> Replay:
        """`live`: the live data served now; `draft_moments`: (moment, the draft's data as served then), now first."""
        since = now - timedelta(days=DAYS)
        try:
            oldest = store.oldest_decision()
            if oldest is None or oldest > since:
                return Replay("too_few_days")
            uses = store.machine_uses(since)
        except Exception as error:  # noqa: BLE001 - shown on the page; the confirmation of every loss still applies
            log.exception("G2: cannot read the decision logs")
            return Replay("failed", reason=f"the decision logs cannot be read ({type(error).__name__})")
        questions = [{"principal": {"id": "replay", "email": u.principal}, "privilege": u.privilege,
                      "resource": u.resource} for u in uses]
        if not questions:
            return Replay("done")
        try:
            refused_live = self._refused(live, questions)
            lines: list[str] = []
            for moment, data in draft_moments:
                when = "" if moment is draft_moments[0][0] else f" from {moment.isoformat()}"
                for i in sorted(self._refused(data, questions) - refused_live):
                    u = uses[i]
                    line = (f"{u.principal} used {u.privilege} on {resource_name(u.resource)} {u.times} time(s) in the "
                            f"last {DAYS} days (last {u.last:%Y-%m-%d %H:%M} UTC); the draft refuses it{when}")
                    if not any(line.startswith(done.split("; the draft")[0]) for done in lines):
                        lines.append(line)
        except OpaUnavailable as error:
            log.warning("G2: the replay of the machine questions failed: %s", error)
            return Replay("failed", asked=len(questions), reason=str(error)[:200])
        return Replay("done", asked=len(questions), refused=lines)
