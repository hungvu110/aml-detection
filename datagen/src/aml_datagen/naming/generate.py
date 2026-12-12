"""B5: Faker names for AMLGentex accounts, filtered so none resembles an S0 name.

Plain Faker `first last` names collide with the 2-million-name S0 list almost always (88% score 1.0, only ~1% stay
under 0.85), so a plain regenerate loop cannot finish. Names are drawn from Faker, kept only when each word is absent
from S0, and then checked with the Jaro-Winkler collision filter (doc 09, B5 and section 7 point 4).
"""
from __future__ import annotations

import multiprocessing as mp
from collections import Counter, defaultdict
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from faker import Faker
from rapidfuzz import process
from rapidfuzz.distance import JaroWinkler

from aml_common.names import normalize_name
from aml_datagen.config import Config
from aml_datagen.seeds import step_seed

MAX_REGEN = 200         # scoring rounds per name before giving up
MAX_DRAWS = 50_000      # Faker draws per round to find a name whose words are all absent from S0
STEP = "faker_names"


class NameIndex:
    """All normalised S0 names, blocked by the first 2 characters of each word, plus the S0 word set."""

    def __init__(self, norms: list[str]):
        blocks: dict[str, set[str]] = defaultdict(set)
        words: Counter[str] = Counter()
        for n in set(norms):
            for w in n.split():
                blocks[w[:2]].add(n)
                words[w] += 1
        self._blocks = {k: list(v) for k, v in blocks.items()}
        self._words = words

    def has_known_word(self, norm: str) -> bool:
        return any(w in self._words for w in norm.split())

    def best_score(self, norm: str, cutoff: float) -> float:
        """Highest Jaro-Winkler score >= cutoff against S0, or 0.0 when none reaches it."""
        pool: set[str] = set()
        for w in norm.split():
            pool.update(self._blocks.get(w[:2], ()))
        if not pool:
            return 0.0
        hit = process.extractOne(norm, list(pool), scorer=JaroWinkler.similarity, score_cutoff=cutoff)
        return float(hit[1]) if hit else 0.0


def load_index(all_names_path: Path) -> NameIndex:
    return NameIndex(pq.read_table(all_names_path, columns=["name_norm"]).column("name_norm").to_pylist())


def draw_name(fakers: dict[str, Faker], locales: list[str], seed: int) -> str:
    locale = locales[seed % len(locales)]
    fake = fakers[locale]
    fake.seed_instance(seed)
    return f"{fake.first_name()} {fake.last_name()}"


def _clean_name(base: int, fakers, locales, index: NameIndex, threshold: float, rare_only: bool) -> tuple[str, int]:
    for regen in range(MAX_REGEN + 1):
        for draw in range(MAX_DRAWS):
            name = draw_name(fakers, locales, step_seed(base, f"r{regen}:d{draw}"))
            norm = normalize_name(name)
            if norm and not (rare_only and index.has_known_word(norm)):
                break
        else:
            raise RuntimeError("no Faker name made only of words absent from S0; relax the locales")
        if index.best_score(norm, threshold) == 0.0:
            return name, regen
    raise RuntimeError(f"no clean Faker name after {MAX_REGEN} regenerations")


_STATE: dict = {}


def _work(item: tuple[str, str]) -> tuple[str, int]:
    base_key, _ = item
    s = _STATE
    return _clean_name(step_seed(s["seed"], f"{STEP}:{base_key}"), s["fakers"], s["locales"], s["index"],
                       s["threshold"], s["rare_only"])


def generate_names(cfg: Config, accounts: list[tuple[str, int, str | None]], index: NameIndex,
                   workers: int = 1, rare_only: bool = True) -> pa.Table:
    """accounts: (shard_id, account_id, customer_id|None). Same customer id => same name."""
    locales = cfg.faker_locales
    _STATE.update(seed=cfg.master_seed, fakers={loc: Faker(loc) for loc in locales}, locales=locales,
                  index=index, threshold=float(cfg.planting["collision_threshold"]), rare_only=rare_only)
    keys = []
    for shard, acc, cust in accounts:
        key = f"{shard}:{cust}" if cust is not None else f"{shard}:acct{acc}"
        keys.append(key)
    unique = sorted(set(keys))
    items = [(k, "") for k in unique]
    if workers > 1:
        with mp.get_context("fork").Pool(workers) as pool:
            results = pool.map(_work, items, chunksize=32)
    else:
        results = [_work(i) for i in items]
    by_key = dict(zip(unique, results))
    rows = [{"shard_id": shard, "account_id": int(acc), "customer_name": by_key[k][0], "regen_count": by_key[k][1]}
            for (shard, acc, _), k in zip(accounts, keys)]
    return pa.Table.from_pylist(rows, schema=pa.schema([
        ("shard_id", pa.string()), ("account_id", pa.int64()),
        ("customer_name", pa.string()), ("regen_count", pa.int32())]))
