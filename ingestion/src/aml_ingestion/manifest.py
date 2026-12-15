"""The manifest of a landing day and the bronze gate that compares it with what was read (doc 08 s2.3)."""
from dataclasses import dataclass


class ManifestError(RuntimeError):
    """The day cannot be loaded: nothing is written."""


@dataclass(frozen=True)
class FileFacts:
    """What the job found out about one file of the day."""
    rows: int
    sha256: str
    bad_dates: int  # rows whose business_date is not the day being loaded


def pick_manifest(manifests: list[dict]) -> dict:
    """A day that was dropped again has several manifests: the newest drop wins."""
    if not manifests:
        raise ManifestError("no manifest found for the day: it was not dropped, or the drop is not finished")
    return max(manifests, key=lambda m: m["dropped_at"])


def verify(manifest: dict, facts: dict[str, FileFacts], *, source: str, dataset: str, business_date: str, variant: str | None) -> list[str]:
    """Every difference between the manifest and the files, as readable lines. Empty list = the gate is open."""
    problems = []
    for field, expected in (("source", source), ("dataset", dataset), ("business_date", business_date), ("variant", variant)):
        if manifest.get(field) != expected:
            problems.append(f"manifest {field} is {manifest.get(field)!r}, expected {expected!r}")
    listed = {entry["path"]: entry for entry in manifest["files"]}
    for path, entry in listed.items():
        found = facts.get(path)
        if found is None:
            problems.append(f"{path}: missing")
            continue
        if found.rows != entry["rows"]:
            problems.append(f"{path}: {found.rows} rows read, the manifest says {entry['rows']}")
        if found.sha256 != entry["sha256"]:
            problems.append(f"{path}: sha256 differs from the manifest")
        if found.bad_dates:
            problems.append(f"{path}: {found.bad_dates} rows have a business_date other than {business_date}")
    for path in sorted(facts.keys() - listed.keys()):
        problems.append(f"{path}: not in the manifest")
    total = sum(entry["rows"] for entry in listed.values())
    if manifest.get("total_rows") is not None and manifest["total_rows"] != total:
        problems.append(f"total_rows is {manifest['total_rows']}, the files add up to {total}")
    return problems
