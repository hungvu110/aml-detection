"""What the contracts and the glossary must say for the catalogue (doc 08 s8.7): an owner, a producer and a class for every table, and
the business terms of document 02. Standard library and PyYAML only, as test_ddl.py: the workflow `contracts` runs it."""
import json
import re
import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
LEVELS = {f"C{n}" for n in range(7)}             # doc 06 s3
# folder of contracts/ -> (owner, class of the table, producer), as the owner of the project approved them on 30 Dec 2026
EXPECTED = {"bronze": ("grp_admin", "C5", "svc-pipeline"), "silver": ("grp_admin", "C2", "svc-pipeline"), "features": ("grp_admin", "C2", "svc-pipeline"),
            "dq": ("grp_admin", "C6", "svc-pipeline"), "labels": ("grp_validator", "C5", "svc-pipeline"), "gold": ("grp_mlro", "C4", "svc-detect"),
            "reference": ("grp_admin", "C0", "svc-pipeline")}
PRODUCERS = {"screening_hit.odcs.yaml": "svc-screen"}          # where it is not that of the folder
# the totals of UC6 (doc 06 s3: aggregate measures), beside the alerts they measure
MEASURES = {f"{name}.odcs.yaml" for name in ("rule_performance", "typology_coverage", "fp_by_normal_pattern", "screening_performance", "threshold_experiment",
                                       "rule_performance.ibm", "typology_coverage.ibm", "threshold_experiment.ibm")}
PRODUCERS |= dict.fromkeys(MEASURES, "svc-eval")
CLASSES = dict.fromkeys(MEASURES, "C6") | {"customer_risk_daily.odcs.yaml": "C2"}      # where it is not that of the folder: a score is not an alert


def contracts():
    paths = sorted((ROOT / "contracts").rglob("*.odcs.yaml"))      # as governance/ddl.py finds them
    assert paths, "no contract found"
    for path in paths:
        contract = yaml.safe_load(path.read_text())
        yield path, contract, {p["property"]: p["value"] for p in contract["customProperties"]}


def terms_of_document_02() -> list[tuple[str, str, str, str]]:
    """(group, term, abbreviation, what it means) of the tables of its section Terminology."""
    text = next((ROOT / "docs/eng").glob("02-*.md")).read_text()
    section = text[text.index("## Terminology"):text.index("## Metrics and formulas")]
    found = []
    for part in section.split("\n### ")[1:]:
        title, body = part.split("\n", 1)
        head, _, *rows = [[cell.strip() for cell in line.strip().strip("|").split("|")] for line in body.splitlines() if line.startswith("|")]
        for row in rows:
            cells = dict(zip(head, row))
            found.append((title.strip(), cells["Term"], cells.get("Abbreviation", ""), cells["What it means"].rstrip(".")))
    return found


class ContractsTest(unittest.TestCase):
    def test_every_table_has_one_owner_and_one_producer(self):
        for path, contract, _ in contracts():
            with self.subTest(path.name):
                roles = sorted((m["role"], m["username"]) for m in contract["team"]["members"])
                self.assertEqual(roles, [("owner", EXPECTED[path.parent.name][0]), ("producer", PRODUCERS.get(path.name, EXPECTED[path.parent.name][2]))])

    def test_every_table_has_the_class_of_document_06(self):
        for path, _, properties in contracts():
            with self.subTest(path.name):
                self.assertEqual(properties["classification"], CLASSES.get(path.name, EXPECTED[path.parent.name][1]))

    def test_a_class_of_a_column_is_a_level_and_a_label_table_is_sealed(self):
        for path, contract, properties in contracts():
            with self.subTest(path.name):
                columns = {c["classification"] for t in contract["schema"] for c in t["properties"] if "classification" in c}
                self.assertLessEqual(columns, LEVELS)
                if properties["kind"] == "label":
                    self.assertEqual(properties["classification"], "C5")

    def test_the_owners_are_groups_of_keycloak(self):
        realm = json.loads((ROOT / "deploy/helm/keycloak/files/aml-realm.json").read_text())
        self.assertLessEqual({owner for owner, *_ in EXPECTED.values()}, {g["name"] for g in realm["groups"]})


class GlossaryTest(unittest.TestCase):
    def setUp(self):
        self.groups = yaml.safe_load((ROOT / "governance/glossary.yaml").read_text())["groups"]
        self.terms = [term for group in self.groups for term in group["terms"]]

    def test_the_groups_terms_abbreviations_and_definitions_are_those_of_document_02(self):
        ours = [(group["name"], term["name"], term.get("abbreviation", ""), term["definition"].strip().rstrip("."))
                for group in self.groups for term in group["terms"]]
        self.assertEqual(sorted(ours), sorted(terms_of_document_02()))

    def test_every_id_is_unique_and_stable_text_and_every_term_is_defined(self):
        ids = [x["id"] for x in [*self.groups, *self.terms]]
        self.assertEqual(len(ids), len(set(ids)))
        for entry in [*self.groups, *self.terms]:
            with self.subTest(entry["id"]):
                self.assertRegex(entry["id"], re.compile(r"^[a-z][a-z0-9-]+$"))
                self.assertTrue(entry["definition"].strip().endswith("."))


if __name__ == "__main__":
    unittest.main()
