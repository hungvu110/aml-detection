"""UC2 on a handful of names. The names of the customers here are made up."""
import datetime as dt

import pytest
import yaml
from aml_common.names import norm_score, normalize_name

from aml_processing import screening as X, screening_job as J

LISTED = "entity_id string, snapshot_date date, name string, name_norm string, aliases array<string>, aliases_norm array<string>"
NEW, OLD = dt.date(2026, 12, 10), dt.date(2026, 6, 1)
T = X.Thresholds("1", 0.92, 0.85, 2)


def entity(id_, name, *aliases, snapshot=NEW):
    return (id_, snapshot, name, normalize_name(name), list(aliases), [normalize_name(a) for a in aliases])


def listed(spark, *rows):
    return spark.createDataFrame(list(rows), LISTED)


def customers(spark, names, source="amlgentex"):
    column = X.NAME_COLUMN[source]
    return spark.createDataFrame([(k, n) for k, n in names.items()], f"account_key string, {column} string")


def screened(spark, names, watchlist, thresholds=T):
    accounts = X.customers(customers(spark, names), "amlgentex")
    norms = [r["customer_norm"] for r in accounts.select("customer_norm").distinct().collect()]
    rows = X.hits(accounts, X.matches(X.list_names(watchlist), norms, thresholds.review_score), thresholds).collect()
    return {(r["account_key"], r["entity_id"]): r for r in rows}


def test_the_same_name_in_another_order_and_with_other_letters_is_a_match(spark):
    found = screened(spark, {"a": "ÑANDU Jose", "b": "Somebody Else"}, listed(spark, entity("e1", "José Ñandú")))
    assert list(found) == [("a", "e1")]
    hit = found["a", "e1"]
    assert (hit["match_score"], hit["match_class"], hit["name_matched"], hit["hit_rank"], hit["n_candidates"]) == (1.0, "MATCH", "José Ñandú", 1, 1)


def test_an_entity_counts_once_by_its_closest_name(spark):
    found = screened(spark, {"a": "Pepe Nandu"}, listed(spark, entity("e1", "José Ñandú", "Pepe Nandu", "Pepe Nandus")))
    assert {k: r["name_matched"] for k, r in found.items()} == {("a", "e1"): "Pepe Nandu"}


def test_a_close_name_goes_to_a_person(spark):
    name, other = "Martin Kowalski", "Marta Kowalska"
    score = norm_score(normalize_name(name), normalize_name(other))
    assert T.review_score <= score < 1                    # the example is what the test says
    [hit] = screened(spark, {"a": name}, listed(spark, entity("e1", other)), X.Thresholds("1", 0.999, 0.85, 2)).values()
    assert (hit["match_class"], hit["match_score"]) == ("REVIEW", pytest.approx(score, abs=1e-4))


def test_only_the_closest_are_kept_and_the_others_are_counted(spark):
    watchlist = listed(spark, *[entity(f"e{i}", "John Smith") for i in (3, 1, 2)], entity("e0", "John Smyth"))
    found = screened(spark, {"a": "John Smith", "b": "Smith John"}, watchlist, X.Thresholds("1", 0.99, 0.85, 1))     # two accounts with one name
    assert sorted(k for k in found if k[0] == "a") == [("a", "e0"), ("a", "e1"), ("a", "e2"), ("a", "e3")]           # three matches and one review
    assert [found["b", f"e{i}"]["hit_rank"] for i in (1, 2, 3, 0)] == [1, 2, 3, 4]
    one_review = screened(spark, {"a": "John Smith"}, listed(spark, entity("e1", "John Smyth"), entity("e2", "John Smithe")), X.Thresholds("1", 0.999, 0.85, 1))
    assert [(r["n_candidates"], r["match_class"]) for r in one_review.values()] == [(2, "REVIEW")]


def test_every_match_is_kept_however_many_people_share_the_name(spark):
    found = screened(spark, {"a": "John Smith"}, listed(spark, *[entity(f"e{i}", "John Smith") for i in range(9)]))
    assert len(found) == 9 and {r["match_class"] for r in found.values()} == {"MATCH"}


def test_the_same_hits_whatever_the_size_of_a_chunk(spark, monkeypatch):
    people, watchlist = {"a": "John Smith", "b": "Jose Nandu"}, listed(spark, *[entity(f"e{i}", n) for i, n in enumerate(("John Smyth", "José Ñandú", "John Smith", "X Y", "Joan Smith"))])
    whole = screened(spark, people, watchlist)
    monkeypatch.setattr(X, "CHUNK", 2)
    monkeypatch.setattr(X, "SLICE", 1)
    assert {k: r.asDict() for k, r in screened(spark, people, watchlist).items()} == {k: r.asDict() for k, r in whole.items()} and len(whole) >= 3


def test_the_score_that_is_shown_is_the_one_that_decides(spark):
    accounts = spark.createDataFrame([("a", "n")], "account_key string, customer_norm string")
    found = spark.createDataFrame([("n", "e1", "N", 0.919996), ("n", "e2", "M", 0.91994)], "customer_norm string, entity_id string, name_matched string, score double")
    assert {r["entity_id"]: (r["match_score"], r["match_class"]) for r in X.hits(accounts, found, T).collect()} == {"e1": (0.92, "MATCH"), "e2": (0.9199, "REVIEW")}


def test_the_scores_are_those_of_the_function_of_the_project():
    norms = ["jose nandu", "john smith"]
    chunk = [{"entity_id": f"e{i}", "name": n, "name_norm": n} for i, n in enumerate(("jose nandu", "nandu pepe", "john smyth", "x"))]
    got = {(c, e): s for c, e, _, s in X.compare(norms, chunk, 0.5)}
    want = {(c, row["entity_id"]): norm_score(c, row["name_norm"]) for c in norms for row in chunk}
    assert got == {k: pytest.approx(v) for k, v in want.items() if v >= 0.5}
    assert X.compare([], chunk, 0.5) == X.compare(norms, [], 0.5) == []


def test_an_entity_of_ibm_that_only_has_a_number_is_not_screened(spark):
    accounts = X.customers(customers(spark, {"a": "Corporation #82502", "b": "Global Trade Holding", "c": None, "d": "--"}, "ibm"), "ibm")
    assert [(r["account_key"], r["customer_norm"]) for r in accounts.collect()] == [("b", "global holding trade")]


def tables(spark, source="amlgentex", known="ab"):
    names = J.tables(source)
    watchlist = listed(spark, entity("e1", "José Ñandú"), entity("old", "Somebody Else", snapshot=OLD))
    return {names["account_ext"]: customers(spark, {"a": "Jose Nandu", "b": "Somebody Else"}, source), names["watchlist_entity"]: watchlist,
            names["account"]: spark.createDataFrame([(k,) for k in known], "account_key string")}


class Recorder:
    """Stands in for the log of the job, which goes to log4j where a test cannot read it."""

    def __init__(self):
        self.said = []

    def section(self, title):
        self.said.append(title)

    def info(self, message, **fields):
        self.said.append(f"{message} {fields}")

    error = warning = info


def run_job(spark, tables_, source="amlgentex", log=None):
    written, asked = {}, []

    def read(name):
        asked.append(name)
        return tables_[name]

    return J.run(spark, source, "2025-01-01", "run-1", read=read, write=lambda df, table, day: written.__setitem__(table, df.collect()), log=log), written, asked


@pytest.mark.parametrize("source", ["amlgentex", "ibm"])
def test_the_job_screens_against_the_newest_list_and_writes_no_customer_name(spark, source):
    log = Recorder()
    code, written, asked = run_job(spark, tables(spark, source), source, log)
    assert code == 0
    [hit] = written[f"aml_{source}.gold.screening_hit"]                                                            # not the entity of the old list
    assert (hit["account_key"], hit["entity_id"], hit["list_snapshot_date"], hit["status"], hit["thresholds_version"]) == ("a", "e1", NEW, "PENDING", "1")
    assert len(hit["hit_id"]) == 32 and hit["business_date"] == dt.date(2025, 1, 1)
    out = " ".join(log.said).lower()
    assert "names read" in out and "hits" in out                                                                  # the recorder did hear the job
    assert not [name for name in ("nandu", "somebody") if name in out]
    assert "nandu" not in str(hit.asDict()).replace("José Ñandú", "").lower()                                    # only as the list writes it
    assert not [name for name in asked if name.startswith("aml_labels.")]                                          # screening_truth has the answers


def test_an_account_that_silver_does_not_know_closes_the_gate(spark):
    code, written, _ = run_job(spark, tables(spark, known="b"))
    assert code == 1 and written == {}


def test_no_list_and_no_name_stop_the_job(spark):
    names = J.tables("amlgentex")
    with pytest.raises(SystemExit, match="is empty"):
        run_job(spark, {**tables(spark), names["watchlist_entity"]: listed(spark, entity("x", "y y")).where("false")})
    with pytest.raises(SystemExit, match="0 names"):
        run_job(spark, {**tables(spark), names["account_ext"]: customers(spark, {"a": None, "b": "x"}).where("customer_name IS NULL")})


GOOD = {"version": "1", "match_score": 0.92, "review_score": 0.85, "max_reviews_per_account": 5}


def test_the_thresholds_of_the_repository():
    assert X.load_thresholds() == X.Thresholds("1", 0.92, 0.85, 5)


@pytest.mark.parametrize("change", [{"review_score": 0.95}, {"match_score": 1.2}, {"review_score": 0}, {"max_reviews_per_account": 0}, {"more": 1}])
def test_thresholds_that_make_no_sense_stop_the_job(tmp_path, change):
    path = tmp_path / "screening.yaml"
    path.write_text(yaml.safe_dump({**GOOD, **change}))
    with pytest.raises(X.ScreeningError):
        X.load_thresholds(str(path))
