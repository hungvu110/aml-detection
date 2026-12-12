"""Per-step seeds: sha256(f"{master_seed}:{step}") so one step never perturbs another (doc 09, rule 2)."""
from __future__ import annotations

import hashlib
import random


def step_seed(master_seed: int, step: str) -> int:
    digest = hashlib.sha256(f"{master_seed}:{step}".encode()).digest()
    return int.from_bytes(digest[:8], "big")


def step_rng(master_seed: int, step: str, *extra: object) -> random.Random:
    """A `random.Random` for a step, optionally narrowed by extra keys (e.g. an account id)."""
    key = ":".join([step, *map(str, extra)])
    return random.Random(step_seed(master_seed, key))
