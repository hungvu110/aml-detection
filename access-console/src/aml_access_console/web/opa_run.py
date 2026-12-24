"""Runs the official opa binary (copied into the image from openpolicyagent/opa) on a few files: the golden questions of a
draft (checks.py, G1) and the effective rights of a resource (resources.py) are asked of the same Rego as the cluster's OPA."""

from __future__ import annotations

import json
import shutil
import subprocess
import tempfile
from pathlib import Path
from typing import Any


class OpaUnavailable(Exception):
    """opa or one of its files is missing, or it failed: the caller fails closed."""


def evaluate(opa: str, files: dict[str, Path | str], query: str, timeout: float = 15) -> Any:
    """`opa eval` of `query` on `files` (name -> a file to copy, or the text to write), all at the root of the data.
    Returns the value of the query, or None when it is undefined."""
    missing = [str(value) for value in files.values() if isinstance(value, Path) and not value.is_file()]
    if shutil.which(opa) is None and not Path(opa).is_file():
        missing.append(opa)
    if missing:
        raise OpaUnavailable(f"missing {missing}")
    with tempfile.TemporaryDirectory(prefix="opa-") as work:
        for name, value in files.items():
            target = Path(work) / name
            if isinstance(value, Path):
                shutil.copyfile(value, target)
            else:
                target.write_text(value)
        try:
            done = subprocess.run([opa, "eval", "--format", "json", "--data", work, query],
                                  capture_output=True, text=True, timeout=timeout, check=False)
        except (OSError, subprocess.TimeoutExpired) as error:
            raise OpaUnavailable(f"opa eval failed: {error}") from error
    if done.returncode != 0:
        raise OpaUnavailable(f"opa eval failed: {done.stderr.strip()[:300]}")
    result = json.loads(done.stdout).get("result") or []
    return result[0]["expressions"][0]["value"] if result else None
