"""Read and validate configs/datagen.yaml. Relative paths resolve against the repo root (nearest folder with pyproject.toml above the config, else the config folder)."""
from __future__ import annotations

import datetime as dt
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

PERTURBATIONS = ("EXACT", "TYPO", "TOKEN_SWAP", "INITIAL", "TRANSLITERATION", "ALIAS")


class ConfigError(ValueError):
    pass


@dataclass(frozen=True)
class Config:
    raw: dict[str, Any]
    path: Path
    root: Path

    # ---- convenience accessors -------------------------------------------------
    @property
    def master_seed(self) -> int:
        return int(self.raw["master_seed"])

    def _p(self, value: str) -> Path:
        p = Path(value)
        return p if p.is_absolute() else (self.root / p).resolve()

    @property
    def work_dir(self) -> Path:
        return self._p(self.raw["paths"]["work_dir"])

    @property
    def opensanctions_dir(self) -> Path:
        return self._p(self.raw["paths"]["opensanctions_dir"])

    @property
    def start_date(self) -> dt.date:
        v = self.raw["simulation"]["start_date"]
        return v if isinstance(v, dt.date) else dt.date.fromisoformat(str(v))

    @property
    def amlgentex(self) -> dict[str, Any]:
        return self.raw["amlgentex"]

    @property
    def amlgentex_repo(self) -> Path:
        return self._p(self.amlgentex["repo_dir"])

    @property
    def ibm_raw_dir(self) -> Path:
        return self._p(self.raw["ibm"]["raw_dir"])

    @property
    def ibm_variants(self) -> dict[str, str]:
        return dict(self.raw["ibm"]["variants"])

    @property
    def planting(self) -> dict[str, Any]:
        return self.raw["planting"]

    @property
    def faker_locales(self) -> list[str]:
        return list(self.raw["faker"]["locales"])

    @property
    def landing(self) -> dict[str, Any]:
        return self.raw["landing"]

    @property
    def keep_after_drop(self) -> bool:
        return bool(self.raw["staging"]["keep_after_drop"])

    def work(self, *parts: str) -> Path:
        return self.work_dir.joinpath(*parts)


def validate(raw: dict[str, Any]) -> None:
    for key in ("master_seed", "paths", "landing", "simulation", "amlgentex", "ibm", "staging",
                "opensanctions", "planting", "faker"):
        if key not in raw:
            raise ConfigError(f"missing config section: {key}")
    if not isinstance(raw["master_seed"], int):
        raise ConfigError("master_seed must be an integer")
    pl = raw["planting"]
    mix = pl["perturbation_mix"]
    if set(mix) != set(PERTURBATIONS):
        raise ConfigError(f"perturbation_mix must have exactly the keys {PERTURBATIONS}")
    if abs(sum(pl["topic_mix"].values()) - 1.0) > 1e-9 or set(pl["topic_mix"]) != {"sanction", "pep"}:
        raise ConfigError("topic_mix must be {sanction, pep} and sum to 1")
    if not raw["ibm"]["variants"]:
        raise ConfigError("ibm.variants is empty")
    if int(raw["amlgentex"]["shards"]) < 1:
        raise ConfigError("amlgentex.shards must be >= 1")
    if "key" in str(raw["landing"]).lower().replace("identity", ""):
        raise ConfigError("landing keys must come from environment variables, not the config file")


def load_config(path: str | Path = "configs/datagen.yaml") -> Config:
    p = Path(path).resolve()
    raw = yaml.safe_load(p.read_text(encoding="utf-8"))
    validate(raw)
    root = next((d for d in p.parents if (d / "pyproject.toml").exists()), p.parent)
    return Config(raw=raw, path=p, root=root)


def set_config_value(path: Path, key: str, value: str) -> None:
    """Rewrite one `key: ...` line of the config in place, keeping the comments."""
    text = path.read_text(encoding="utf-8")
    new, n = re.subn(rf"^(\s*{re.escape(key)}:\s*)\S+(.*)$", rf"\g<1>{value}\g<2>", text, count=1, flags=re.M)
    if n != 1:
        raise ConfigError(f"key {key} not found in {path}")
    path.write_text(new, encoding="utf-8")
