"""Which laundering cases the transfer model misses, sorted in several ways, to see where a new feature would help (UC6, IBM).

For each data set and each way of sorting the cases that the model was kept from: how many have each value, and how many of those are found. Totals only: no case and
no account leaves this module.
"""
from datetime import date
from typing import NamedTuple

# the first number that is too high for the band, and its name
SIZES = ((2, "1"), (4, "2-3"), (10, "4-9"), (float("inf"), "10+"))
AMOUNTS = ((1_000, "under 1 000"), (5_000, "1 000-5 000"), (10_000, "5 000-10 000"), (50_000, "10 000-50 000"), (float("inf"), "50 000+"))
RANKS = ((1_501, "1-1500"), (2_001, "1501-2000"), (3_001, "2001-3000"), (5_001, "3001-5000"), (10_001, "5001-10000"), (float("inf"), "10001+"))


class Sorted(NamedTuple):
    variant: str
    way: str
    value: str
    cases: int
    found: int


def band(number: float, bands: tuple[tuple[float, str], ...]) -> str:
    return next(name for limit, name in bands if number < limit)


def shape(senders: set[str], receivers: set[str]) -> str:
    """What the ACH transfers of the case look like, on the days that are judged."""
    if len(senders) == len(receivers) == 1:
        return "one pair"
    if senders & receivers:
        return "an account passes it on"
    if len(senders) == 1:
        return "one pays many"
    return "many pay one" if len(receivers) == 1 else "many pay many"


def paid(out, back) -> str:
    """Whether the two accounts of some transfer of the case had paid each other by ACH in the month before. `out` and `back`: for each transfer, yes or no."""
    return "both ways" if (out & back).any() else "one way" if (out | back).any() else "never"


def sort_cases(transfers, kinds: dict[str, str], began: dict[str, date], first: date, found: dict[str, set[str]]) -> list[Sorted]:
    """`transfers`: the laundering ones of the cases that are judged, with their `rank` among all transfers of their day. Only the days that are
    judged: of a case that began earlier the shape, the number and the largest amount are those of its later part, which is what the model had to find it by. `kinds`: case ->
    typology. `began`: case -> its first ACH transfer as far back as the labels are read, a month or so before the judged days. `first`: the first day that is judged.
    `found`: data set -> the cases that are found."""
    counts: dict[tuple[str, str, str], list[int]] = {}
    for (variant, case), of in transfers.groupby(["variant", "pattern_id"]):
        ways = {
            "all": "all",
            "kind": kinds.get(case) or "not known",
            "shape": shape(set(of["from_account_key"]), set(of["to_account_key"])),
            "transfers": band(len(of), SIZES),
            "largest amount": band(of["amount"].max(), AMOUNTS),
            "the two accounts": "met on the day, at least once" if (of["pair_known_days"] == 0).any() else "always knew each other",
            "paid before": paid(of["pair_out_n_before"] > 0, of["pair_back_n_before"] > 0),
            "began": "before the judged days" if began[case] < first else "in the judged days",
            "best rank of a day": band(of["rank"].min(), RANKS),
        }
        for way, value in ways.items():
            count = counts.setdefault((variant, way, value), [0, 0])
            count[0] += 1
            count[1] += case in found[variant]
    return [Sorted(variant, way, value, *count) for (variant, way, value), count in sorted(counts.items())]
