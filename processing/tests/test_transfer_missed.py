"""The sorting of the cases that the transfer model misses."""
import datetime as dt

import pandas as pd
import pytest

from aml_processing import transfer_missed as X

H, L = "HI-Large", "LI-Large"
FIRST = dt.date(2022, 9, 16)


@pytest.mark.parametrize("senders, receivers, name", [
    ({"a"}, {"b"}, "one pair"), ({"a"}, {"b", "c"}, "one pays many"), ({"a", "b"}, {"c"}, "many pay one"), ({"a", "b"}, {"c", "d"}, "many pay many"),
    ({"a", "b"}, {"b", "c"}, "an account passes it on"), ({"a", "b"}, {"b"}, "an account passes it on"),
])
def test_the_shape_of_a_case(senders, receivers, name):
    assert X.shape(senders, receivers) == name


def test_the_bands_begin_where_the_last_one_ends():
    assert [X.band(n, X.SIZES) for n in (1, 2, 3, 4, 9, 10)] == ["1", "2-3", "2-3", "4-9", "4-9", "10+"]
    assert [X.band(n, X.AMOUNTS) for n in (999.99, 1_000, 10_000, 50_000)] == ["under 1 000", "1 000-5 000", "10 000-50 000", "50 000+"]
    assert [X.band(n, X.RANKS) for n in (1, 1_500, 1_501, 10_000, 10_001)] == ["1-1500", "1-1500", "1501-2000", "5001-10000", "10001+"]


def test_each_case_is_counted_once_in_every_way_and_in_its_own_data_set():
    """Two cases of LI-Large, one of them found, and one of HI-Large that is found."""
    rows = [(L, "LI|1", "a", "b", 500.0, 0, 0, 2, 9_000), (L, "LI|1", "a", "c", 20_000.0, 30, 4, 0, 1_700), (L, "LI|2", "d", "e", 60.0, 12, 1, 1, 40), (H, "HI|1", "a", "b", 7_000.0, 0, 0, 0, 3)]
    transfers = pd.DataFrame(rows, columns=["variant", "pattern_id", "from_account_key", "to_account_key", "amount", "pair_known_days", "pair_out_n_before", "pair_back_n_before", "rank"])
    began = {"LI|1": dt.date(2022, 9, 15), "LI|2": FIRST, "HI|1": FIRST}
    found = {(s.variant, s.way, s.value): (s.cases, s.found) for s in X.sort_cases(transfers, {"LI|1": "FAN-OUT", "LI|2": None}, began, FIRST, {H: {"HI|1"}, L: {"LI|2"}})}
    assert found[L, "all", "all"] == (2, 1) and found[H, "all", "all"] == (1, 1)
    missed = {way: value for (variant, way, value), count in found.items() if variant == L and count == (1, 0)}
    assert missed == {"kind": "FAN-OUT", "shape": "one pays many", "transfers": "2-3", "largest amount": "10 000-50 000", "the two accounts": "met on the day, at least once",
                      "paid before": "one way", "began": "before the judged days", "best rank of a day": "1501-2000"}
    assert found[L, "kind", "not known"] == (1, 1) == found[L, "began", "in the judged days"] == found[L, "the two accounts", "always knew each other"]
    assert found[L, "paid before", "both ways"] == (1, 1) == found[H, "paid before", "never"]
    for way in {way for _, way, _ in found}:
        assert sum(n for (variant, w, _), (n, _) in found.items() if (variant, w) == (L, way)) == 2, way
