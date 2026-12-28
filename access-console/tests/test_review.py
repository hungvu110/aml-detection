"""The access review (web/review.py, phase 4b): the classified tables, who may read them, the report, its CSV and its hash."""

import csv
import io
from datetime import datetime, timezone
from pathlib import Path

import pytest
import yaml

from aml_access_console import policy
from aml_access_console.store import Snapshot, Version
from aml_access_console.web import review
from aml_access_console.web.resources import ANY_TABLE, Tree

REPO = Path(__file__).resolve().parents[2]
NOW = datetime.now(timezone.utc)


@pytest.fixture
def classification():
    return review.load_classification()


@pytest.fixture
def live(seed):
    content = policy.from_seed(seed)
    return Version(2, NOW, "seed", "sources", 1, content.with_role_sources(policy.default_role_sources(content.roles)))


def contract_columns():
    """(level, catalog, schema, table, column) of every column a data contract classifies."""
    for path in sorted((REPO / "contracts").glob("*/*.odcs.yaml")):
        contract = yaml.safe_load(path.read_text())
        catalogs = next(p["value"] for p in contract["customProperties"] if p["property"] == "catalogs")
        schema = contract["id"].split(".")[0]       # bronze.trans, ibm.txn_label (labels: the schema is the dataset)
        for table in contract["schema"]:
            for column in table.get("properties", []):
                if column.get("classification"):
                    for catalog in catalogs:
                        yield column["classification"], catalog, schema, table["physicalName"], column["name"]


def test_every_column_a_contract_classifies_is_in_the_review(classification):
    def covered(level, catalog, schema, table, column):
        return any(e["level"] == level and catalog in e["catalogs"] and e["schema"] in ("*", schema)
                   and e["table"] in ("*", table) and (not e["columns"] or column in e["columns"])
                   for e in classification["entries"])

    found = list(contract_columns())
    assert len(found) > 30
    missing = [c for c in found if c[0] in classification["levels"] and not covered(*c)]
    assert missing == []


def test_the_labels_catalog_is_sealed_whole(classification):
    assert {"level": "C5", "catalogs": ["aml_labels"], "schema": "*", "table": "*", "columns": []} in \
        classification["entries"]


def tree():
    return Tree([{"name": "aml_labels", "comment": "", "schemas": [
        {"name": "ibm", "comment": "", "tables": [{"name": "txn_label"}, {"name": "screening_truth"}]},
        {"name": "amlgentex", "comment": "", "tables": []}]}], 0.0)


def test_a_catalog_the_tree_lists_without_schemas_is_probed_not_dropped(classification):
    labels = {"levels": classification["levels"], "entries": [e for e in classification["entries"]
                                                             if e["catalogs"] == ["aml_labels"]]}
    empty = Tree([{"name": "aml_labels", "comment": "", "schemas": []}], 0.0)
    [probe] = review.expand(labels, empty)
    assert (probe.schema, probe.exact) == (review.ANY_SCHEMA, False)


def test_every_table_of_an_entry_comes_from_the_tree_and_a_probe_stands_in_without_it(classification):
    labels = {"levels": classification["levels"], "entries": [e for e in classification["entries"]
                                                             if e["catalogs"] == ["aml_labels"]]}
    names = [(i.name, i.exact) for i in review.expand(labels, tree())]
    assert names == [("aml_labels.ibm.txn_label", True), ("aml_labels.ibm.screening_truth", True),
                     ("aml_labels.amlgentex.<any table>", False)]
    [probe] = review.expand(labels, None)
    assert (probe.schema, probe.table, probe.exact) == (review.ANY_SCHEMA, ANY_TABLE, False)


def fake_asker(readers):
    """readers: table name -> the e-mails that may read it."""
    def ask(data, items, asked):
        ask.asked, ask.data = asked, data
        return [set(readers.get(i.name, [])) for i in items]
    return ask


MAPS = {"users": {"analyst1": "analyst1@aml.local", "carol": "carol@aml.local", "auditor1": "auditor1@aml.local",
                  "service-account-svc-detect": "svc-detect@aml.local"},
        "groups": {"grp_analyst": ["analyst1"], "grp_reporting": ["carol"], "grp_auditor": ["auditor1"]}}

LABELS = Tree([{"name": "aml_labels", "comment": "", "schemas": [
    {"name": "ibm", "comment": "", "tables": [{"name": "txn_label"}]}]}], 0.0)


def test_the_report_names_each_person_their_groups_and_the_grant(classification, live, repo_seed):
    snapshot = Snapshot(7, NOW, {**live.content.roles, "analyst": ["analyst1@aml.local", "analyst3@aml.local"]}, [], MAPS)
    asker = fake_asker({"aml_ibm.silver.account_ext": ["analyst1@aml.local", "svc-detect@aml.local"]})
    live = Version(2, NOW, "seed", "users and groups", 1, policy.from_seed(repo_seed))   # step C: grants by group and user
    report = review.build(classification, live, snapshot, None, asker, "admin")
    assert "carol@aml.local" in asker.asked and "analyst3@aml.local" not in asker.asked   # every user; no role member
    assert asker.data["users"] == MAPS["users"] and "roles" not in asker.data   # step C: OPA has no roles
    item, readers, _ = next(r for r in report.rows if r[0].name == "aml_ibm.silver.account_ext")
    analyst = readers[0]
    assert (analyst.role, analyst.source, analyst.members) == ("analyst1", "groups grp_analyst",
                                                               ["analyst1@aml.local"])
    assert analyst.grants and all(g.startswith("group grp_analyst: SELECT on") for g in analyst.grants)
    assert (readers[1].role, readers[1].source) == ("service-account-svc-detect", "no group nor role")
    assert report.summary()["C3"]["via"] == ["group grp_analyst"]       # step C: no role labels
    assert report.snapshot == 7 and report.bootstrap_admin == "admin"


def test_the_hash_changes_with_the_people_not_with_the_time(classification, live):
    asker = fake_asker({"aml_ibm.silver.account_ext": ["analyst1@aml.local"]})
    first = review.build(classification, live, None, None, asker)
    again = review.build(classification, live, None, None, asker)
    assert first.sha256 == again.sha256
    more = Snapshot(8, NOW, dict(live.content.roles), [], MAPS)
    assert review.build(classification, live, more, None, asker).sha256 != first.sha256


def test_the_csv_has_one_line_per_person_and_never_starts_a_formula(classification, live):
    report = review.build(classification, live, None, None,
                          fake_asker({"aml_ibm.silver.account_ext": ["=cmd@aml.local", "analyst1@aml.local"]}))
    rows = list(csv.DictReader(io.StringIO(report.csv())))
    mine = [r for r in rows if r["table"] == "aml_ibm.silver.account_ext"]
    assert [r["email"] for r in mine] == ["'=cmd@aml.local", "analyst1@aml.local"]
    assert any(r["who"] == "(nobody)" for r in rows)
    assert {r["report_sha256"] for r in rows} == {report.sha256}


def test_without_opa_the_report_says_so_and_has_no_rows(classification, live):
    report = review.build(classification, live, None, None, None)
    assert report.rows == [] and "opa" in report.error


def test_the_real_opa_finds_a_reader_who_needs_two_groups(classification, repo_seed, identities, real_rego):
    """A grant to grp_auditor on the labels, which the fixed deny labels-read refuses unless the reader is in grp_analyst:
    only an auditor who is also an analyst reads."""
    data = policy.from_seed(repo_seed).to_data()
    data["grants"].append({"groups": ["grp_auditor"], "catalogs": ["aml_labels"], "schema": "ibm", "privileges": ["SELECT"]})
    both = Version(3, NOW, "admin2", "test", 2, policy.parse(data))
    alone = Snapshot(7, NOW, {}, [], identities)
    groups = {**identities["groups"], "grp_analyst": [*identities["groups"]["grp_analyst"], "auditor1"]}
    twice = Snapshot(8, NOW, {}, [], {**identities, "groups": groups})
    def readers(snapshot):
        report = review.build(classification, both, snapshot, LABELS, review.OpaReview(*real_rego))
        return next(rs for item, rs, _ in report.rows if item.name == "aml_labels.ibm.txn_label")
    assert "auditor1" not in {r.role for r in readers(alone)}
    auditor = next(r for r in readers(twice) if r.role == "auditor1")
    assert auditor.source == "groups grp_analyst, grp_auditor"


def test_the_real_opa_finds_a_reader_through_a_group_grant_and_spares_one_through_a_deny(classification, live, real_rego):
    data = live.content.to_data()
    data["grants"].append({"groups": ["grp_reporting"], "catalogs": ["aml_ibm"], "schema": "gold", "privileges": ["SELECT"]})
    data["denies"] = [{"name": "no-carol-amlgentex", "users": ["carol"], "catalogs": ["aml_amlgentex"], "schema": "*",
                       "privileges": ["*"]}]
    by_group = Version(3, NOW, "admin2", "test", 2, policy.parse(data))
    snapshot = Snapshot(7, NOW, dict(by_group.content.roles), [], MAPS)
    report = review.build(classification, by_group, snapshot, None, review.OpaReview(*real_rego))
    readers = {item.name: {r.role for r in rs} for item, rs, _ in report.rows}
    assert "carol" in readers["aml_ibm.gold.screening_hit"]
    assert "carol" not in readers["aml_amlgentex.gold.screening_hit"]
    carol = next(r for item, rs, _ in report.rows if item.name == "aml_ibm.gold.screening_hit" for r in rs if r.role == "carol")
    assert carol.source == "groups grp_reporting" and carol.grants == ["group grp_reporting: SELECT on aml_ibm · gold"]


def test_the_real_opa_keeps_bronze_and_the_names_to_their_readers_and_no_admin_reads_anything(
        classification, repo_seed, identities, real_rego):
    today = Version(1, NOW, "seed", "seed", None, policy.from_seed(repo_seed))
    report = review.build(classification, today, Snapshot(1, NOW, {}, [], identities), None, review.OpaReview(*real_rego))
    assert report.error == ""
    readers = {item.name: {m for r in rs for m in r.members} for item, rs, _ in report.rows}
    bronze = {name: people for name, people in readers.items() if ".bronze." in name}
    assert bronze and all(people == {"svc-pipeline@aml.local"} for people in bronze.values())   # doc 06 s2.3
    for catalog in ("aml_ibm", "aml_amlgentex"):            # doc 06 s4.2: no name for svc-detect nor for an analyst
        assert readers[f"{catalog}.silver.account_ext"] == {"svc-pipeline@aml.local", "svc-screen@aml.local"}
    assert not any(p.startswith("admin") for people in readers.values() for p in people)
    assert "svc-detect@aml.local" not in readers["aml_labels.<any schema>.<any table>"]        # T2


@pytest.mark.parametrize("moment, label", [(datetime(2026, 12, 25), "2026-Q4"), (datetime(2027, 1, 1), "2027-Q1"),
                                           (datetime(2027, 6, 30), "2027-Q2")])
def test_the_quarter_of_a_date(moment, label):
    assert review.quarter(moment) == label


def test_only_an_mlro_who_is_not_an_admin_signs():
    assert review.can_sign({"groups": ["grp_mlro"], "email": "mlro1@aml.local"})
    assert not review.can_sign({"groups": ["grp_mlro", "grp_admin"], "email": "x@aml.local"})
    assert not review.can_sign({"groups": ["grp_auditor"], "email": "auditor1@aml.local"})
    assert not review.can_sign({"groups": ["grp_mlro"], "email": ""})


def test_a_report_with_a_probe_is_incomplete(classification, live):
    asker = fake_asker({})
    assert not review.build(classification, live, None, None, asker).complete
    full = Tree([{"name": "aml_labels", "comment": "", "schemas": [
        {"name": "ibm", "comment": "", "tables": [{"name": "txn_label"}]}]}], 0.0)
    assert review.build(classification, live, None, full, asker).complete


def test_an_ended_grant_is_not_a_way_in_and_one_that_starts_later_is_listed(classification, live):
    data = live.content.to_data()
    data["grants"] += [{"role": "auditor", "catalogs": ["aml_ibm"], "schema": "silver", "privileges": ["SELECT"],
                        "valid_until": "2020-01-01T00:00:00Z"},
                       {"role": "auditor", "catalogs": ["aml_ibm"], "schema": "silver", "privileges": ["SELECT"],
                        "valid_from": "2099-01-01T00:00:00Z"}]
    dated = Version(3, NOW, "admin2", "dated", 2, policy.parse(data))
    report = review.build(classification, dated, None, None,
                          fake_asker({"aml_ibm.silver.account_ext": ["auditor1@aml.local"]}))
    _, [reader], upcoming = next(r for r in report.rows if r[0].name == "aml_ibm.silver.account_ext")
    assert not any("2020" in g for g in reader.grants)
    assert upcoming == ["auditor: SELECT on aml_ibm · silver from 2099-01-01T00:00:00Z"]


def test_the_break_glass_admin_is_in_the_csv_and_in_the_hash(classification, live):
    asker = fake_asker({})
    named = review.build(classification, live, None, None, asker, "admin")
    assert "bootstrap_admin" in named.csv() and named.sha256 != review.build(classification, live, None, None, asker).sha256


def test_a_reader_is_credited_only_with_what_opa_gives_them(classification, live):
    """Two accounts on one e-mail get no user or group grant (uc.rego); a username equal to its e-mail keeps its own."""
    data = live.content.to_data()
    data["grants"] += [{"users": ["carol@aml.local"], "catalogs": ["aml_ibm"], "schema": "silver", "privileges": ["SELECT"]},
                       {"groups": ["grp_twins"], "catalogs": ["aml_ibm"], "schema": "silver", "privileges": ["SELECT"]}]
    both = Version(3, NOW, "admin2", "test", 2, policy.parse(data))
    maps = {"users": {"carol@aml.local": "carol@aml.local", "twin-a": "twin@aml.local", "twin-b": "twin@aml.local"},
            "groups": {"grp_twins": ["twin-a", "twin-b"]}}
    snapshot = Snapshot(7, NOW, dict(both.content.roles), [], maps)
    asker = fake_asker({"aml_ibm.silver.account_ext": ["carol@aml.local", "twin@aml.local"]})
    report = review.build(classification, both, snapshot, None, asker)
    readers = {r.members[0]: r for item, rs, _ in report.rows if item.name == "aml_ibm.silver.account_ext" for r in rs}
    assert readers["carol@aml.local"].grants == ["user carol@aml.local: SELECT on aml_ibm · silver"]
    assert readers["twin@aml.local"].grants == [] and readers["twin@aml.local"].via == []


def test_the_real_opa_counts_a_table_grant_and_not_a_grant_limited_to_columns(classification, live, real_rego):
    data = live.content.to_data()
    data["grants"] += [{"users": ["carol"], "catalogs": ["aml_ibm"], "schema": "gold", "tables": ["screening_hit"],
                        "privileges": ["SELECT"]},
                       {"users": ["dave"], "catalogs": ["aml_ibm"], "schema": "gold", "tables": ["screening_hit"],
                        "columns": ["hit_id"], "privileges": ["SELECT"]}]
    tabled = Version(3, NOW, "admin2", "test", 2, policy.parse(data))
    maps = {"users": {"carol": "carol@aml.local", "dave": "dave@aml.local"}, "groups": {}}
    report = review.build(classification, tabled, Snapshot(7, NOW, dict(tabled.content.roles), [], maps), None,
                          review.OpaReview(*real_rego))
    readers = {item.name: {r.role for r in rs} for item, rs, _ in report.rows}
    assert "carol" in readers["aml_ibm.gold.screening_hit"] and "dave" not in readers["aml_ibm.gold.screening_hit"]
    assert "carol" not in readers["aml_amlgentex.gold.screening_hit"]


def test_the_way_in_names_the_tables_of_the_grant(classification, live):
    data = live.content.to_data()
    data["grants"].append({"users": ["carol"], "catalogs": ["aml_ibm"], "schema": "silver", "tables": ["account_ext"],
                           "privileges": ["SELECT"]})
    tabled = Version(3, NOW, "admin2", "test", 2, policy.parse(data))
    snapshot = Snapshot(7, NOW, dict(tabled.content.roles), [], {"users": {"carol": "carol@aml.local"}, "groups": {}})
    report = review.build(classification, tabled, snapshot, None, fake_asker({"aml_ibm.silver.account_ext": ["carol@aml.local"]}))
    [carol] = next(rs for item, rs, _ in report.rows if item.name == "aml_ibm.silver.account_ext")
    assert carol.grants == ["user carol: SELECT on aml_ibm · silver · account_ext"]
