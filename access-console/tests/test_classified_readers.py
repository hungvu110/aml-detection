"""The gate of doc 14 s16.3 (phase 5): a table of class C3 or C5, or with such a column, in its data contract is closed to everyone but its readers of
document 06, whatever an admin grants in the console (the fixed denies of Git), and its files too (the MinIO policies).

A new table with names or labels fails here until it has a fixed deny in deploy/helm/opa/files/data.json, or until its readers are
added to `allowed_readers` below, in a pull request that says why."""

import fnmatch
import importlib.util
import json
from pathlib import Path

import pytest
import yaml

from aml_access_console.web.checks import evaluate

_spec = importlib.util.spec_from_file_location("access_console_test_review", Path(__file__).with_name("test_review.py"))
_test_review = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_test_review)
REPO = Path(__file__).resolve().parents[2]
PIPELINE, SCREEN = "service-account-svc-pipeline", "service-account-svc-screen"
SEALED_LEVELS = {"C3", "C5"}
SEE_ALL = """package aml.gate

import rego.v1

readers[table] contains user if {
	some table, place in data.probes
	some user, email in data.users
	data.aml.uc.allow with input as {
		"principal": {"id": "u", "email": email}, "privilege": "SELECT",
		"resource": {"id": "t", "type": "TABLE", "name": place[2], "parents": [
			{"id": "s", "type": "SCHEMA", "name": place[1]}, {"id": "c", "type": "CATALOG", "name": place[0]},
		]},
	}
}
"""


def allowed_readers(levels: set[str], schema: str, groups: dict) -> set[str]:
    """Document 06 s4: who may ever read this table in Unity Catalog. A table with both levels opens to the readers of both."""
    if schema == "bronze":
        return {PIPELINE}
    by_level = {"C3": {PIPELINE, SCREEN},
                "C5": {PIPELINE, "service-account-svc-eval", "service-account-svc-mlops", *groups["grp_analyst"],
                       *groups["grp_validator"]}}
    return set.intersection(*(by_level[level] for level in levels))


def classified_tables():
    """(level, catalog, schema, table) of every table, from the class its contract gives the whole table."""
    for path in sorted((REPO / "contracts").glob("*/*.odcs.yaml")):
        contract = yaml.safe_load(path.read_text())
        properties = {p["property"]: p["value"] for p in contract["customProperties"]}
        for table in contract["schema"]:
            for catalog in properties["catalogs"]:
                yield properties["classification"], catalog, contract["id"].split(".")[0], table["physicalName"]


def sealed_tables() -> dict[tuple[str, str, str], set[str]]:
    """(catalog, schema, table) -> its sealed levels: that of the table (doc 06 s3 seals bronze and the labels whole) and those of its
    columns."""
    levels: dict[tuple[str, str, str], set[str]] = {}
    for level, *place in [*(c[:4] for c in _test_review.contract_columns()), *classified_tables()]:
        if level in SEALED_LEVELS:
            levels.setdefault(tuple(place), set()).add(level)
    return levels


def readers_when_everyone_is_granted_everything(real_rego, identities: dict, tables: list[tuple]) -> dict[tuple, set[str]]:
    opa, folder = real_rego
    probes = {".".join(place): place for place in tables}
    everything = {"users": sorted(identities["users"]), "catalogs": sorted({place[0] for place in tables}), "schema": "*",
                  "privileges": ["SELECT"]}
    files = {"uc.rego": folder / "uc.rego", "bootstrap.json": folder / "bootstrap.json", "gate.rego": SEE_ALL,
             "data.json": json.dumps({**identities, "grants": [everything], "denies": [], "location_grants": [],
                                      "probes": probes})}
    found = evaluate(opa, files, "data.aml.gate.readers", 15) or {}
    return {place: set(found.get(name, [])) for name, place in probes.items()}


def test_the_contracts_mark_the_tables_that_hold_names_or_labels():
    tables = sealed_tables()
    assert tables[("aml_ibm", "silver", "account_ext")] == tables[("aml_amlgentex", "silver", "account_ext")] == {"C3"}
    assert tables[("aml_labels", "ibm", "txn_label")] == {"C5"}
    assert tables[("aml_amlgentex", "bronze", "run_config")] == {"C5"}      # by the class of the table alone: no column is marked
    assert any(schema == "bronze" for _, schema, _ in tables)


def test_every_classification_in_a_contract_is_a_level_of_document_06():
    """A slip such as `c3` would leave the table open and unseen."""
    assert {c[0] for c in _test_review.contract_columns()} <= {f"C{n}" for n in range(7)}


def test_only_the_readers_of_document_06_can_be_granted_a_table_with_names_or_labels(real_rego, identities):
    tables = sealed_tables()
    readers = readers_when_everyone_is_granted_everything(real_rego, identities, list(tables))
    too_many = {place: sorted(readers[place] - allowed_readers(levels, place[1], identities["groups"]))
                for place, levels in tables.items()}
    assert {place: extra for place, extra in too_many.items() if extra} == {}
    assert all(PIPELINE in readers[place] for place in tables)     # the probe does ask: the pipeline is never denied


def test_an_unclassified_table_is_not_closed(real_rego, identities):
    """The control of the test above: without a deny, everyone who is granted a table reads it (but the investigators, P7)."""
    place = ("aml_ibm", "silver", "transaction")
    readers = readers_when_everyone_is_granted_everything(real_rego, identities, [place])
    assert readers[place] == set(identities["users"]) - set(identities["groups"]["grp_investigator"])


# --- the files under the tables: a job can read them past Unity Catalog, with its own MinIO key

def minio_values() -> dict:
    return yaml.safe_load((REPO / "deploy" / "values" / "minio" / "values.yaml").read_text())


def minio_policies() -> dict[str, list[dict]]:
    return {p["name"]: p["statements"] for p in minio_values()["policies"]}


def may_get(statements: list[dict], arn: str) -> bool:
    """S3's order: a Deny wins, then an Allow is needed. A Deny with conditions does not hold for everyone, so it closes nothing
    here, while an Allow with conditions opens."""
    def names(effect):
        return any(s.get("effect", "Allow") == effect and any(fnmatch.fnmatchcase("s3:GetObject", a) for a in s["actions"])
                   and any(fnmatch.fnmatchcase(arn, r) for r in s["resources"])
                   and not (effect == "Deny" and s.get("conditions")) for s in statements)

    return names("Allow") and not names("Deny")


def files_of(catalog: str, schema: str, table: str) -> list[str]:
    """A data file and a commit of the table, at the location its contract gives it (dags/aml_common/generated/tables.json).
    The Delta log holds the smallest and largest value of each column, so it can hold a name too. Not commit 0: svc-schema
    writes it when it creates the table, before there is any row."""
    tables = json.loads((REPO / "dags" / "aml_common" / "generated" / "tables.json").read_text())
    tables = tables["tables"] if isinstance(tables, dict) else tables
    [location] = [t["location"] for t in tables if (t["catalog"], t["schema"], t["name"]) == (catalog, schema, table)]
    root = location.replace("s3://", "arn:aws:s3:::")
    return [f"{root}/part-00000.snappy.parquet", f"{root}/_delta_log/00000000000000000001.json"]


def test_every_minio_user_has_its_own_policy_of_this_file_and_no_built_in_one():
    """The test below reads the policies, so a user with `readwrite` or with the policy of another one would escape it."""
    values = minio_values()
    assert values["users"] and all(u["policy"] == u["accessKey"] for u in values["users"])
    assert {u["policy"] for u in values["users"]} <= set(minio_policies())


@pytest.mark.parametrize("place", sorted(sealed_tables()), ids=".".join)
def test_the_files_of_a_table_with_names_or_labels_open_only_to_its_readers(place, identities):
    readers = {f"service-account-{policy}" for policy, statements in minio_policies().items()
               if any(may_get(statements, arn) for arn in files_of(*place))}
    assert PIPELINE in readers
    assert sorted(readers - allowed_readers(sealed_tables()[place], place[1], identities["groups"])) == []


def test_a_deny_with_conditions_does_not_close_a_file():
    allow = {"actions": ["s3:GetObject"], "resources": ["arn:aws:s3:::b/*"]}
    deny = {**allow, "effect": "Deny"}
    assert not may_get([allow, deny], "arn:aws:s3:::b/x")
    assert may_get([allow, {**deny, "conditions": [{"IpAddress": '"aws:SourceIp": "10.0.0.1"'}]}], "arn:aws:s3:::b/x")


def test_svc_detect_still_reads_the_files_of_the_other_silver_tables():
    assert all(may_get(minio_policies()["svc-detect"], arn) for arn in files_of("aml_ibm", "silver", "transaction"))
