"""The one name-normalisation and scoring function of the project (doc 09, rule 4).

Shared by the Faker-name filter (step 5), the OpenSanctions candidate builder (step 4),
and later by UC2. Do not write a second copy.
"""
from __future__ import annotations

import re
import unicodedata

from rapidfuzz.distance import JaroWinkler

_NON_ALNUM = re.compile(r"[^0-9a-z]+")


def strip_diacritics(text: str) -> str:
    """NFKD-decompose and drop combining marks."""
    decomposed = unicodedata.normalize("NFKD", text)
    return "".join(ch for ch in decomposed if not unicodedata.combining(ch))


def normalize_name(name: str) -> str:
    """Strip diacritics (NFKD), lower-case, replace non letter/digit runs by a space,
    sort the words, collapse whitespace.  Empty string when nothing is left."""
    if not name:
        return ""
    folded = strip_diacritics(name).lower()
    words = [w for w in _NON_ALNUM.split(folded) if w]
    return " ".join(sorted(words))


def name_score(a: str, b: str) -> float:
    """Jaro-Winkler similarity (0..1) between two *raw* names, after normalisation."""
    na, nb = normalize_name(a), normalize_name(b)
    if not na or not nb:
        return 0.0
    return float(JaroWinkler.similarity(na, nb))


def norm_score(norm_a: str, norm_b: str) -> float:
    """Jaro-Winkler between two already normalised names."""
    if not norm_a or not norm_b:
        return 0.0
    return float(JaroWinkler.similarity(norm_a, norm_b))


def is_latin_script(text: str) -> bool:
    """True when every letter of the text is a Latin letter (diacritics allowed)."""
    for ch in text:
        if ch.isalpha() and "LATIN" not in unicodedata.name(ch, ""):
            return False
    return True


def block_key(norm_name: str) -> str:
    """Blocking key: first 2 characters of the first (sorted) word."""
    return norm_name[:2]
