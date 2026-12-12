from aml_common.names import is_latin_script, name_score, normalize_name, strip_diacritics


def test_strip_diacritics_removes_accents() -> None:
    assert strip_diacritics("José García") == "Jose Garcia"


def test_normalize_name_lowercases_splits_and_sorts_words() -> None:
    assert normalize_name("José  García-López") == "garcia jose lopez"


def test_name_score_is_one_for_identical_and_token_swapped_names() -> None:
    assert name_score("John Smith", "John Smith") == 1.0
    assert name_score("John Smith", "Smith, John") == 1.0


def test_name_score_is_low_for_unrelated_names() -> None:
    assert name_score("John Smith", "Aiko Tanaka") < 0.7


def test_is_latin_script_distinguishes_scripts() -> None:
    assert is_latin_script("Nguyen Van A")
    assert not is_latin_script("Иван Петров")
