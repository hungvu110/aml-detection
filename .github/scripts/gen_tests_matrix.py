"""Which packages the workflow gen-tests must test, and how (one parallel job each).

A pull request tests only the packages whose files changed, or whose dependencies did (the workspace: processing uses
ingestion and governance, and reads its thresholds and settings from reference/; datagen uses libs/common). A push to main tests everything, as a safety net. A change to the
workspace itself (pyproject.toml, uv.lock, this workflow) tests everything too. A change elsewhere only (docs/, deploy/, *.md)
tests nothing.

  python .github/scripts/gen_tests_matrix.py --all                  # every package
  git diff --name-only BASE...HEAD | python .github/scripts/gen_tests_matrix.py
Prints the JSON list for `strategy.matrix.include`; an empty list means nothing to test.
"""

from __future__ import annotations

import json
import sys

# The Spark tests of processing are most of the time of CI, and each job runs its tests one after the other on one core. So several jobs share them: each part has its
# files, and `processing` runs every file that is in no part, so that a new file is never left out.
PROCESSING = {"cov": "aml_processing", "java": True, "amlgentex": False,
              "paths": ["processing/", "ingestion/", "governance/", "contracts/", "libs/", "reference/"]}

PARTS = {
    "processing-measure": ["test_measure*.py"],
    "processing-rules": ["test_rules*.py"],
    "processing-trials": ["test_graph*.py", "test_tuning.py", "test_experiment*.py", "test_transfer_*.py"],
}

# name: tests (pytest arguments), cov (module), java (Spark tests), amlgentex (needs the AMLGentex checkout), paths (that trigger it)
PACKAGES: dict[str, dict] = {
    "common": {"tests": "libs", "cov": "aml_common", "java": False, "amlgentex": False, "paths": ["libs/"]},
    "datagen": {"tests": "datagen", "cov": "aml_datagen", "java": False, "amlgentex": True, "paths": ["datagen/", "libs/"]},
    "serving": {"tests": "serving", "cov": "aml_serving", "java": False, "amlgentex": False, "paths": ["serving/"]},
    "governance": {"tests": "governance", "cov": "aml_governance", "java": True, "amlgentex": False,
                   "paths": ["governance/", "contracts/"]},
    "ingestion": {"tests": "ingestion", "cov": "aml_ingestion", "java": True, "amlgentex": False,
                  "paths": ["ingestion/", "governance/", "contracts/"]},
    "processing": {"tests": " ".join(["processing", *(f"--ignore-glob=*/{glob}" for globs in PARTS.values() for glob in globs)]), **PROCESSING},
    **{name: {"tests": " ".join(f"processing/tests/{glob}" for glob in globs), **PROCESSING} for name, globs in PARTS.items()},
    # its tests read deploy/helm/opa/files/data.json (the seed) and golden.json
    "access-console": {"tests": "access-console", "cov": "aml_access_console", "java": False, "amlgentex": False,
                       "paths": ["access-console/", "deploy/helm/opa/"]},
}
EVERYTHING = ("pyproject.toml", "uv.lock", ".github/workflows/gen-tests.yml", ".github/scripts/")


def pick(changed: list[str], everything: bool = False) -> list[dict]:
    files = [f.strip() for f in changed if f.strip()]
    if everything or any(f == e or f.startswith(e) for f in files for e in EVERYTHING):
        names = list(PACKAGES)
    else:
        names = [n for n, p in PACKAGES.items() if any(f.startswith(path) for f in files for path in p["paths"])]
    return [{"name": n, **{k: v for k, v in PACKAGES[n].items() if k != "paths"}} for n in names]


def main(argv: list[str]) -> int:
    print(json.dumps(pick([] if "--all" in argv else sys.stdin.read().splitlines(), everything="--all" in argv)))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
