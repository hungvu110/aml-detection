import random

import pytest

from aml_common.names import is_latin_script, name_score, normalize_name
from aml_datagen.naming import perturb
from aml_datagen.seeds import step_rng, step_seed


def test_normalize_strips_diacritics_sorts_words_and_collapses_space():
    assert normalize_name("  Müller,  Hans-Peter ") == "hans muller peter"


def test_normalize_returns_empty_for_non_alnum():
    assert normalize_name("---") == ""


def test_name_score_is_one_for_reordered_identical_names():
    assert name_score("Ivan Petrov", "Petrov Ivan") == 1.0


def test_is_latin_script_rejects_cyrillic():
    assert is_latin_script("Ivan Petrov") and not is_latin_script("Иван Петров")


def test_step_seed_is_stable_and_step_specific():
    assert step_seed(1, "a") == step_seed(1, "a") != step_seed(1, "b")


def test_step_rng_extra_key_changes_stream():
    assert step_rng(1, "s", 1).random() != step_rng(1, "s", 2).random()


def test_typo_never_changes_first_character_and_differs():
    for seed in range(200):
        out = perturb.typo("Ivan Petrov", random.Random(seed))
        assert out is None or (out != "Ivan Petrov" and out[0] == "I")


def test_token_swap_reverses_words():
    assert perturb.token_swap("Ivan Petrov", random.Random(0)) == "Petrov Ivan"


def test_initial_shortens_middle_word_of_three():
    assert perturb.initial("Ivan Sergeevich Petrov", random.Random(0)) == "Ivan S. Petrov"


def test_initial_shortens_first_word_of_two():
    assert perturb.initial("Ivan Petrov", random.Random(0)) == "I. Petrov"


def test_transliteration_applies_umlaut_table():
    assert perturb.transliteration("Müller Hans", random.Random(0)) == "Mueller Hans"


def test_transliteration_falls_back_to_pair_when_table_does_not_apply():
    assert perturb.transliteration("Victor Brown", random.Random(0)) == "Victor Brovn"


def test_transliteration_none_when_nothing_applies():
    assert perturb.transliteration("Tom Dan", random.Random(0)) is None


def test_alias_picks_from_pool_or_none():
    assert perturb.alias("A B", random.Random(0), ["C D"]) == "C D"
    assert perturb.alias("A B", random.Random(0), []) is None


@pytest.mark.parametrize("kind", ["TYPO", "TOKEN_SWAP", "INITIAL", "TRANSLITERATION", "ALIAS"])
def test_non_exact_kinds_differ_from_original_when_they_apply(kind):
    for seed in range(50):
        out = perturb.apply(kind, "Viktor Ivanovich Müller", random.Random(seed), ["Vik Muller"])
        assert out is None or out != "Viktor Ivanovich Müller"
