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
    """readers: table name -> roles (each alone) or tuples of roles (a set that reads only together)."""
    def ask(data, items, asked):
        ask.asked = asked
        return [{r if isinstance(r, tuple) else (r,) for r in readers.get(i.name, [])} for i in items]
    return ask


def test_the_report_names_the_role_its_keycloak_source_its_members_and_the_grant(classification, live):
    snapshot = Snapshot(7, NOW, {**live.content.roles, "analyst": ["analyst1@aml.local", "analyst3@aml.local"]}, [])
    asker = fake_asker({"aml_ibm.silver.account_ext": ["analyst", "svc-detect"]})
    report = review.build(classification, live, snapshot, None, asker, "admin")
    item, readers, _ = next(r for r in report.rows if r[0].name == "aml_ibm.silver.account_ext")
    analyst = readers[0]
    assert (analyst.role, analyst.source, analyst.members) == ("analyst", "group grp_analyst",
                                                               ["analyst1@aml.local", "analyst3@aml.local"])
    assert analyst.grants and all(g.startswith("SELECT on") for g in analyst.grants)
    assert readers[1].source == "client svc-detect"
    assert report.summary()["C3"]["roles"] == ["analyst", "svc-detect"]
    assert report.snapshot == 7 and report.bootstrap_admin == "admin"


def test_the_hash_changes_with_the_members_not_with_the_time(classification, live):
    asker = fake_asker({"aml_ibm.silver.account_ext": ["analyst"]})
    first = review.build(classification, live, None, None, asker)
    again = review.build(classification, live, None, None, asker)
    assert first.sha256 == again.sha256
    more = Snapshot(8, NOW, {**live.content.roles, "analyst": ["analyst9@aml.local"]}, [])
    assert review.build(classification, live, more, None, asker).sha256 != first.sha256


def test_the_csv_has_one_line_per_member_and_never_starts_a_formula(classification, live):
    snapshot = Snapshot(7, NOW, {**live.content.roles, "analyst": ["=cmd@aml.local", "analyst1@aml.local"]}, [])
    report = review.build(classification, live, snapshot, None, fake_asker({"aml_ibm.silver.account_ext": ["analyst"]}))
    rows = list(csv.DictReader(io.StringIO(report.csv())))
    mine = [r for r in rows if r["table"] == "aml_ibm.silver.account_ext"]
    assert [r["member"] for r in mine] == ["'=cmd@aml.local", "analyst1@aml.local"]
    assert any(r["role"] == "(nobody)" for r in rows)
    assert {r["report_sha256"] for r in rows} == {report.sha256}


def test_without_opa_the_report_says_so_and_has_no_rows(classification, live):
    report = review.build(classification, live, None, None, None)
    assert report.rows == [] and "opa" in report.error


def test_the_real_opa_finds_a_reader_only_through_two_roles(classification, live, real_rego):
    """auditor1 also holds svc-eval, which the fixed deny labels-read excepts: together they read a label table."""
    data = live.content.to_data()
    data["grants"].append({"role": "auditor", "catalogs": ["aml_labels"], "schema": "ibm", "privileges": ["SELECT"]})
    both = Version(3, NOW, "admin2", "test", 2, policy.parse(data))
    snapshot = Snapshot(7, NOW, {**both.content.roles, "svc-eval": [*both.content.roles["svc-eval"], "auditor1@aml.local"]},
                        [])
    full = Tree([{"name": "aml_labels", "comment": "", "schemas": [
        {"name": "ibm", "comment": "", "tables": [{"name": "txn_label"}]}]}], 0.0)
    report = review.build(classification, both, snapshot, full, review.OpaReview(*real_rego))
    readers = next(rs for item, rs, _ in report.rows if item.name == "aml_labels.ibm.txn_label")
    assert "auditor" not in {r.role for r in readers}      # alone, the fixed deny refuses the auditor
    assert any("auditor1@aml.local" in r.members for r in readers)


def test_the_real_opa_lets_only_svc_pipeline_read_bronze_and_no_admin_read_anything(classification, live, real_rego):
    report = review.build(classification, live, None, None, review.OpaReview(*real_rego))
    assert report.error == ""
    readers = {item.name: {r.role for r in rs} for item, rs, _ in report.rows}
    bronze = {name: roles for name, roles in readers.items() if ".bronze." in name}
    assert bronze and all(roles == {"svc-pipeline"} for roles in bronze.values())   # doc 06 s2.3: bronze is sealed
    assert not any("admin" in roles for roles in readers.values())
    assert "svc-detect" not in readers["aml_labels.<any schema>.<any table>"]        # T2: detection never sees labels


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


def test_people_who_hold_several_roles_are_asked_as_they_are(classification, live):
    snapshot = Snapshot(7, NOW, {**live.content.roles, "auditor": ["auditor1@aml.local"],
                                 "svc-eval": ["svc-eval@aml.local", "auditor1@aml.local"]}, [])
    asker = fake_asker({"aml_labels.ibm.txn_label": [("auditor", "svc-eval")]})
    full = Tree([{"name": "aml_labels", "comment": "", "schemas": [
        {"name": "ibm", "comment": "", "tables": [{"name": "txn_label"}]}]}], 0.0)
    report = review.build(classification, live, snapshot, full, asker)
    assert ("auditor", "svc-eval") in asker.asked.values()
    [reader] = next(rs for item, rs, _ in report.rows if item.name == "aml_labels.ibm.txn_label")
    assert (reader.role, reader.members) == ("auditor + svc-eval", ["auditor1@aml.local"])


def test_an_ended_grant_is_not_a_way_in_and_one_that_starts_later_is_listed(classification, live):
    data = live.content.to_data()
    data["grants"] += [{"role": "auditor", "catalogs": ["aml_ibm"], "schema": "silver", "privileges": ["SELECT"],
                        "valid_until": "2020-01-01T00:00:00Z"},
                       {"role": "auditor", "catalogs": ["aml_ibm"], "schema": "silver", "privileges": ["SELECT"],
                        "valid_from": "2099-01-01T00:00:00Z"}]
    dated = Version(3, NOW, "admin2", "dated", 2, policy.parse(data))
    report = review.build(classification, dated, None, None, fake_asker({"aml_ibm.silver.account_ext": ["auditor"]}))
    _, [reader], upcoming = next(r for r in report.rows if r[0].name == "aml_ibm.silver.account_ext")
    assert not any("2020" in g for g in reader.grants)
    assert upcoming == ["auditor: SELECT on aml_ibm · silver from 2099-01-01T00:00:00Z"]


def test_the_break_glass_admin_is_in_the_csv_and_in_the_hash(classification, live):
    asker = fake_asker({})
    named = review.build(classification, live, None, None, asker, "admin")
    assert "bootstrap_admin" in named.csv() and named.sha256 != review.build(classification, live, None, None, asker).sha256


def test_a_live_version_with_user_or_group_grants_is_not_reported_until_the_review_reads_them(classification, live):
    """Step B1 of doc 14 s16.7: the review asks the roles only, so a reader through a user or group grant would be missed."""
    data = live.content.to_data()
    data["grants"].append({"groups": ["grp_reporting"], "catalogs": ["aml_ibm"], "schema": "silver", "privileges": ["SELECT"]})
    both = Version(3, NOW, "admin1@aml.local", "by group", 2, policy.parse(data))
    report = review.build(classification, both, None, None, fake_asker({}))
    assert not report.complete and "users or groups" in report.error
