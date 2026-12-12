"""The 6 name-alteration types of doc 09 / B7. Each function returns the altered name,
or None when the type cannot produce a different name (the caller then picks another candidate)."""
from __future__ import annotations

import random
import string

from aml_common.names import strip_diacritics

# fixed table: multi-character source first
TRANSLIT_TABLE: tuple[tuple[str, str], ...] = (
    ("ü", "ue"), ("ö", "oe"), ("ä", "ae"), ("ß", "ss"), ("é", "e"),
    ("Ü", "Ue"), ("Ö", "Oe"), ("Ä", "Ae"), ("É", "E"),
)
# pairs, applied to the first place where they occur (each direction listed)
TRANSLIT_PAIRS: tuple[tuple[str, str], ...] = (
    ("ph", "f"), ("f", "ph"), ("v", "w"), ("w", "v"), ("y", "j"), ("j", "y"),
    ("Ph", "F"), ("F", "Ph"), ("V", "W"), ("W", "V"), ("Y", "J"), ("J", "Y"),
)


def exact(name: str, rng: random.Random, aliases: list[str] | None = None) -> str:
    return name


def typo(name: str, rng: random.Random, aliases: list[str] | None = None) -> str | None:
    """1-2 edits (swap adjacent, replace, insert, delete); never the first character."""
    chars = list(name)
    for _ in range(rng.choice((1, 2))):
        positions = [i for i in range(1, len(chars)) if chars[i].isalpha()]
        if len(positions) < 2:
            break
        op = rng.choice(("swap", "replace", "insert", "delete"))
        i = rng.choice(positions)
        if op == "swap":
            j = i + 1 if i + 1 < len(chars) and chars[i + 1].isalpha() else i - 1
            if j < 1 or not chars[j].isalpha():
                continue
            chars[i], chars[j] = chars[j], chars[i]
        elif op == "replace":
            chars[i] = rng.choice([c for c in string.ascii_lowercase if c != chars[i].lower()])
        elif op == "insert":
            chars.insert(i, rng.choice(string.ascii_lowercase))
        else:
            del chars[i]
    out = "".join(chars)
    return out if out != name else None


def token_swap(name: str, rng: random.Random, aliases: list[str] | None = None) -> str | None:
    words = name.split()
    out = " ".join(reversed(words))
    return out if len(words) >= 2 and out != name else None


def initial(name: str, rng: random.Random, aliases: list[str] | None = None) -> str | None:
    """Shorten the middle word (or the first word if there are only 2) to initial + dot."""
    words = name.split()
    if len(words) < 2:
        return None
    idx = len(words) // 2 if len(words) >= 3 else 0
    if idx == 0 and len(words) >= 3:
        idx = 1
    target = words[idx]
    if not target[0].isalpha() or len(target.rstrip(".")) <= 1:
        # already an initial or not a word: try another position
        others = [i for i, w in enumerate(words) if w[0].isalpha() and len(w.rstrip(".")) > 1]
        if not others:
            return None
        idx = others[len(others) // 2]
        target = words[idx]
    words[idx] = target[0].upper() + "."
    out = " ".join(words)
    return out if out != name else None


def transliteration(name: str, rng: random.Random, aliases: list[str] | None = None) -> str | None:
    out = name
    for src, dst in TRANSLIT_TABLE:
        out = out.replace(src, dst)
    if out == name:
        for src, dst in TRANSLIT_PAIRS:
            pos = out.find(src)
            if pos != -1:
                out = out[:pos] + dst + out[pos + len(src):]
                break
    if out == name:
        out = strip_diacritics(name)
    return out if out != name else None


def alias(name: str, rng: random.Random, aliases: list[str] | None = None) -> str | None:
    pool = [a for a in (aliases or []) if a != name]
    return rng.choice(sorted(pool)) if pool else None


PERTURBERS = {
    "EXACT": exact, "TYPO": typo, "TOKEN_SWAP": token_swap, "INITIAL": initial,
    "TRANSLITERATION": transliteration, "ALIAS": alias,
}


def apply(kind: str, name: str, rng: random.Random, aliases: list[str] | None = None) -> str | None:
    return PERTURBERS[kind](name, rng, aliases)
