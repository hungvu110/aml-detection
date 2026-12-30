"""What metadata_sync writes to DataHub, on the real contracts, glossary and lineage of the repository. No cluster: the servers are fakes.
The same aspects were written to and read back from a real DataHub 1.10.0 on 30 Dec 2026."""
import copy
import datetime as dt
import json
import re
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from aml_common import metadata_sync as sync  # noqa: E402

DEFINITIONS = json.loads(sync.TABLES.read_text())
NOW = 1_798_567_200_000
TRANSACTION = "aml_ibm.silver.transaction"


class FakeCatalog:
    def __init__(self, without=()):
        self.tables = {f"{t['catalog']}.{t['schema']}.{t['name']}": t for t in DEFINITIONS}
        for name in without:
            del self.tables[name]

    def get(self, full_name):
        return self.tables.get(full_name)


class FakeDataHub:
    def __init__(self, datasets=(), assertions=()):
        self.shown, self.written = {"dataset": {urn: {} for urn in datasets}, "assertion": dict(assertions)}, {}

    def write(self, entities):
        for entity, items in entities.items():
            for item in items:
                self.written.setdefault(entity, {})[item["urn"]] = {k: v["value"] for k, v in item.items() if k != "urn"}
        return sum(len(items) for items in entities.values())

    def existing(self, entity, aspect):
        return self.shown.get(entity, {})


def check(**changes):
    at = dt.datetime(2026, 12, 28, 17, 0, tzinfo=dt.timezone.utc)
    return {"table_name": TRANSACTION, "rule_id": "txn_unique", "contract_id": "silver.transaction", "contract_version": "1.0.0", "check_type": "uniqueness",
            "level": "BLOCK", "success": True, "unexpected_count": 0, "published": True, "business_date": dt.date(2022, 8, 24), "run_id": "r1",
            "checked_at": at, "observed_value": "0 of 200 rows", "expected": "0 unexpected rows", **changes}


def run(rows=(), catalog=None, hub=None):
    hub = hub or FakeDataHub()
    return sync.sync(catalog or FakeCatalog(), hub, lambda: list(rows), NOW), hub.written


def results(written):
    """The assertions of the rules that have a result, without the ones that say whether a table has the columns of its contract."""
    return [a for a in written["assertion"].values() if "assertionRunEvent" in a and a["assertionInfo"]["type"] == "CUSTOM"]


class DataContractTest(unittest.TestCase):
    def contract(self, written, name=TRANSACTION):
        found = [c for c in written["datacontract"].values() if c["dataContractProperties"]["entity"] == sync.dataset_urn(name)]
        self.assertEqual(len(found), 1, "DataHub shows one contract for a table, whichever it finds first")
        return found[0]

    def test_every_table_has_one_active_contract_with_the_text_of_its_file(self):
        counts, written = run()
        self.assertEqual(counts["contracts"], len(DEFINITIONS))
        for name in FakeCatalog().tables:
            contract = self.contract(written, name)
            self.assertEqual(contract["dataContractStatus"], {"state": "ACTIVE"})
            self.assertIn("kind: DataContract", contract["dataContractProperties"]["rawContract"])

    def test_a_contract_lists_every_rule_of_its_file_and_only_rules_that_exist(self):
        """The page draws only the first assertion of `schema`, so every rule is in `dataQuality`, those on the column types too."""
        rules = {r["rule_id"] for r in sync.load_contracts()[TRANSACTION]["rules"]}
        self.assertLessEqual({"columns_match", "type_txn_id", "required_txn_id", "unique_txn_id"}, rules)
        _, written = run([check()])
        said = self.contract(written)["dataContractProperties"]
        [first] = [a["assertion"] for a in said["schema"]]
        quality = [a["assertion"] for a in said["dataQuality"]]
        self.assertEqual(written["assertion"][first]["assertionInfo"]["type"], "DATA_SCHEMA")
        self.assertEqual(sorted(quality), sorted(sync.assertion_urn(TRANSACTION, "silver.transaction", rule) for rule in rules))
        self.assertLessEqual({first, *quality}, set(written["assertion"]))

    def test_a_rule_that_never_ran_is_shown_without_a_result(self):
        never = run()[1]["assertion"][sync.assertion_urn("aml_ibm.bronze.trans", "bronze.trans", "payment_format_valid")]
        self.assertEqual(set(never), {"assertionInfo", "dataPlatformInstance", "status"})

    def test_a_table_that_was_never_checked_does_not_look_like_it_meets_its_contract(self):
        """The page counts only the assertions with a result: one green schema and 49 rules without a result would read "all passing"."""
        def schema(rows, catalog=None):
            _, written = run(rows, catalog=catalog)
            return written["assertion"][self.contract(written)["dataContractProperties"]["schema"][0]["assertion"]]

        for part in ("assertionRunEvent", "assertionRunSummary"):
            self.assertNotIn(part, schema([]))
            self.assertIn(part, schema([check(rule_id="unique_txn_id")]))
        catalog = FakeCatalog()
        catalog.tables = copy.deepcopy(catalog.tables)
        catalog.tables[TRANSACTION]["columns"].pop(0)
        self.assertEqual(schema([], catalog)["assertionRunEvent"]["result"]["type"], "FAILURE")      # wrong columns are said in any case

    def test_a_rule_that_never_ran_and_left_the_contract_is_hidden(self):
        name, table = "aml_ibm.bronze.trans", "bronze.trans"
        ours = {urn: a["assertionInfo"] for urn, a in run()[1]["assertion"].items()}
        renamed = sync.assertion_urn(name, table, "type_old_name")
        ours[renamed] = copy.deepcopy(ours[sync.assertion_urn(name, table, "type_variant")])
        ours[renamed]["customProperties"]["rule_id"] = "type_old_name"
        counts, written = run(hub=FakeDataHub(assertions=ours))
        self.assertEqual((counts["hidden"], written["assertion"][renamed]), (1, {"status": {"removed": True}}))

    def schema_result(self, change=lambda columns: None):
        catalog = FakeCatalog()
        catalog.tables = copy.deepcopy(catalog.tables)
        change(catalog.tables[TRANSACTION]["columns"])
        _, written = run([check(rule_id="unique_txn_id")], catalog=catalog)
        return written["assertion"][self.contract(written)["dataContractProperties"]["schema"][0]["assertion"]]["assertionRunEvent"]["result"]

    def test_the_columns_of_the_table_are_compared_with_the_contract(self):
        self.assertEqual(self.schema_result()["type"], "SUCCESS")
        for change, column in ((lambda c: c[0].update(type_text="int"), "txn_id"), (lambda c: c[0].update(nullable=True), "txn_id"),
                               (lambda c: c.append({**c[0], "name": "extra", "position": 99}), "extra"), (lambda c: c.pop(0), "txn_id")):
            result = self.schema_result(change)
            self.assertEqual((result["type"], result["nativeResults"]), ("FAILURE", {"columns_that_differ": column}))

    def test_the_schema_of_a_contract_is_never_hidden_as_an_old_rule(self):
        ours = {urn: a["assertionInfo"] for urn, a in run([check()])[1]["assertion"].items()}
        self.assertEqual(run([check()], hub=FakeDataHub(assertions=ours))[0]["hidden"], 0)


class MetadataSyncTest(unittest.TestCase):
    def table(self, name=TRANSACTION):
        return run()[1]["dataset"][sync.dataset_urn(name)]

    def test_every_table_of_the_contracts_is_shown_with_its_owner_class_and_columns(self):
        counts, written = run()
        self.assertEqual((counts["tables"], counts["missing"], counts["hidden"]), (len(DEFINITIONS), 0, 0))
        for definition in DEFINITIONS:
            name = f"{definition['catalog']}.{definition['schema']}.{definition['name']}"
            aspects = written["dataset"][sync.dataset_urn(name)]
            self.assertEqual([f["fieldPath"] for f in aspects["schemaMetadata"]["fields"]], [c["name"] for c in definition["columns"]])
            self.assertTrue(aspects["datasetProperties"]["description"] and aspects["globalTags"]["tags"])
            self.assertEqual(len(aspects["ownership"]["owners"]), 2)

    def test_whatever_a_table_refers_to_is_written_too(self):
        _, written = run([check()])
        urns = {urn for items in written.values() for urn in items}
        for aspects in written["dataset"].values():
            wanted = [o["owner"] for o in aspects["ownership"]["owners"]] + [t["tag"] for t in aspects["globalTags"]["tags"]]
            wanted += [aspects["container"]["container"], *aspects["domains"]["domains"], *(u["dataset"] for u in aspects["upstreamLineage"]["upstreams"])]
            wanted += [t["tag"] for f in aspects["schemaMetadata"]["fields"] for t in f.get("globalTags", {"tags": []})["tags"]]
            self.assertLessEqual(set(wanted), urns)

    def test_the_transaction_table(self):
        aspects = self.table()
        self.assertEqual([o["owner"] for o in aspects["ownership"]["owners"]], ["urn:li:corpGroup:grp_admin", "urn:li:corpuser:svc-pipeline"])
        self.assertEqual(aspects["globalTags"]["tags"], [{"tag": "urn:li:tag:C2"}])
        self.assertEqual([u["dataset"] for u in aspects["upstreamLineage"]["upstreams"]], [sync.dataset_urn("aml_ibm.bronze.trans")])
        fields = {f["fieldPath"]: f for f in aspects["schemaMetadata"]["fields"]}
        self.assertTrue(fields["business_date"]["isPartitioningKey"] and fields["txn_id"]["isPartOfKey"])

    def test_a_column_shows_the_columns_it_is_made_from_and_how(self):
        table = "aml_amlgentex.features.account_daily_agg"
        lineage = self.table(table)["upstreamLineage"]
        source = "urn:li:schemaField:(" + sync.dataset_urn("aml_amlgentex.silver.transaction") + ",{})"
        mine = {f["transformOperation"]: f for f in lineage["fineGrainedLineages"] if f["downstreams"][0].endswith(",amt_cash_in)")}
        self.assertEqual({how: f["upstreams"] for how, f in mine.items()},
                         {"AGGREGATION, CONDITIONAL": [source.format("amount_base")], "CONDITIONAL": [source.format("payment_type")]})
        self.assertEqual(mine["CONDITIONAL"]["downstreams"], [f"urn:li:schemaField:({sync.dataset_urn(table)},amt_cash_in)"])
        self.assertIn("aml_amlgentex.features.account_counterparty.account_key (JOIN)", self.table(table)["datasetProperties"]["customProperties"]["rows_decided_by"])

    def test_the_columns_come_only_from_tables_that_the_table_lineage_names(self):
        columns = {f"{t['catalog']}.{t['schema']}.{t['name']}": {c["name"] for c in t["columns"]} for t in DEFINITIONS}
        count = 0
        for aspects in run()[1]["dataset"].values():
            lineage = aspects["upstreamLineage"]
            tables = {u["dataset"] for u in lineage["upstreams"]}
            for fine in lineage["fineGrainedLineages"]:
                for urn in fine["upstreams"]:
                    dataset, column = urn.removeprefix("urn:li:schemaField:(").removesuffix(")").rsplit(",", 1)
                    self.assertIn(dataset, tables)
                    self.assertIn(column, columns[dataset.split(",")[1]])
                    count += 1
        self.assertGreater(count, 200)

    def test_the_name_column_carries_its_own_class_and_the_labels_belong_to_the_validator(self):
        fields = {f["fieldPath"]: f.get("globalTags") for f in self.table("aml_ibm.silver.account_ext")["schemaMetadata"]["fields"]}
        self.assertEqual(fields["entity_name"], {"tags": [{"tag": "urn:li:tag:C3"}]})
        self.assertEqual(self.table("aml_labels.ibm.txn_label")["ownership"]["owners"][0]["owner"], "urn:li:corpGroup:grp_validator")

    def test_only_the_group_of_the_administrators_gets_a_role(self):
        groups = run()[1]["corpgroup"]
        self.assertEqual({urn for urn, aspects in groups.items() if "roleMembership" in aspects}, {"urn:li:corpGroup:grp_admin"})

    def test_a_rule_shows_its_newest_result_and_a_table_that_is_not_in_the_catalogue_is_left_out(self):
        old = check(success=False, unexpected_count=3, run_id="r0", checked_at=check()["checked_at"] - dt.timedelta(days=1))
        _, written = run([check(), old, check(table_name="aml_ibm.gold.nothing")])
        [assertion] = results(written)
        self.assertEqual((assertion["assertionRunEvent"]["runId"], assertion["assertionRunEvent"]["result"]["type"]), ("r1", "SUCCESS"))

    def result(self, *rows):
        [assertion] = results(run(rows)[1])
        event = assertion["assertionRunEvent"]
        return event["result"]["type"], event["runId"], event["result"]["nativeResults"]

    def test_a_failed_load_is_not_hidden_by_another_variant_or_another_day_that_passes_later(self):
        later = check()["checked_at"] + dt.timedelta(minutes=5)
        failed = check(success=False, unexpected_count=3, run_id="scheduled__2022-08-24T00:00:00+00:00:load_hi_small")
        for passed in (check(run_id="scheduled__2022-08-24T00:00:00+00:00:load_li_small", checked_at=later),
                       check(run_id="scheduled__2022-08-23T00:00:00+00:00:load_hi_small", business_date=dt.date(2022, 8, 23), checked_at=later)):
            kind, run_id, details = self.result(failed, passed)
            self.assertEqual((kind, run_id), ("FAILURE", failed["run_id"]))
            self.assertEqual((details["all loads: loads failed"], details["this load: business day"]), ("1 of 2", "2022-08-24"))

    def test_the_summary_of_a_rule_says_the_same_as_its_result(self):
        """DataHub 1.10.0 cannot make the first summary by itself (916 errors in its log on 30 Dec 2026), and its filter on failing rules reads it."""
        for success, field, status in ((True, "lastPassedAtMillis", "PASSING"), (False, "lastFailedAtMillis", "FAILING")):
            [assertion] = results(run([check(success=success)])[1])
            self.assertEqual(assertion["assertionRunSummary"], {field: assertion["assertionRunEvent"]["timestampMillis"], "assertionStatus": status})

    def test_the_same_load_run_again_and_passed_turns_the_rule_green(self):
        failed = check(success=False, run_id="scheduled__2022-08-24T00:00:00+00:00:load_hi_small")
        again = check(run_id="manual__2026-12-29T01:00:00+00:00:load_hi_small", checked_at=check()["checked_at"] + dt.timedelta(hours=1))
        self.assertEqual(self.result(failed, again)[0], "SUCCESS")
        # the hours and minutes at the end of a run id are not the name of a load
        self.assertEqual(self.result({**failed, "run_id": "scheduled__2022-08-24T00:00:00+00:00"}, {**again, "run_id": "manual__2026-12-29T01:00:00+00:30"})[0], "SUCCESS")

    def test_a_rule_that_the_contract_no_longer_has_is_hidden(self):
        dropped = check(rule_id="old_rule", success=False, checked_at=check()["checked_at"] - dt.timedelta(days=1), run_id="r0")
        old = sync.assertion_urn(TRANSACTION, "silver.transaction", "old_rule")
        ours = {old: run([dropped])[1]["assertion"][old]["assertionInfo"]}
        foreign = {"urn:li:assertion:made-by-hand": next(iter(ours.values())), "urn:li:assertion:none": {}}
        counts, written = run([check(), dropped], hub=FakeDataHub(assertions={**ours, **foreign}))
        self.assertEqual(counts["hidden"], 1)
        self.assertEqual(written["assertion"].pop(old), {"status": {"removed": True}})
        self.assertEqual([a["assertionRunEvent"]["result"]["type"] for a in results(written)], ["SUCCESS"])

    def test_a_table_without_results_keeps_its_rules(self):
        """`dq_result` was made again and only some tables were loaded since: the others did not drop their rules."""
        ours = {urn: a["assertionInfo"] for urn, a in run([check()])[1]["assertion"].items()}
        for rows in ([], [check(table_name="aml_ibm.silver.bank", contract_id="silver.bank")]):
            self.assertEqual(run(rows, hub=FakeDataHub(assertions=ours))[0]["hidden"], 0)

    def test_many_tables_gone_at_once_is_an_outage_and_hides_nothing(self):
        names = sorted(FakeCatalog().tables)[: sync.MAX_HIDDEN + 1]
        hub = FakeDataHub([sync.dataset_urn(n) for n in names])
        with self.assertRaisesRegex(sync.SyncError, "nothing is hidden"):
            run(catalog=FakeCatalog(without=names), hub=hub)
        self.assertFalse([a for a in hub.written["dataset"].values() if a.get("status") == {"removed": True}])

    def test_every_dag_named_in_the_lineage_exists(self):
        text = "".join(p.read_text() for p in Path(sync.__file__).resolve().parents[1].glob("*.py"))
        self.assertEqual({made["dag"] for made in sync.load_lineage().values()} - set(re.findall(r'dag_id="([a-z_]+)"', text)), set())

    def test_no_value_of_the_data_leaves_the_quality_table(self):
        """G13: `observed_value` and `expected` can hold values that a check has seen, so only a number of rows is taken from them."""
        for seen in ("SECRET-NAME", "3 of 5 rows of SECRET-NAME", "SECRET-NAME 3 of 5 rows"):
            _, written = run([check(rule_id=rule, observed_value=seen, expected=seen) for rule in ("unique_txn_id", "rows_match_source", "gone_from_the_contract")])
            self.assertNotIn("SECRET-NAME", json.dumps(written, default=str))

    def test_a_result_says_how_many_rows_passed_in_this_load_and_in_all(self):
        rule, later = "unique_txn_id", check()["checked_at"] + dt.timedelta(minutes=5)
        rows = [check(rule_id=rule, business_date=dt.date(2022, 8, 23), run_id="r0", observed_value="0 of 100 rows"),
                check(rule_id=rule, success=False, unexpected_count=3, observed_value="3 of 200 rows", checked_at=later)]
        urn = sync.assertion_urn(TRANSACTION, "silver.transaction", rule)
        found = run(rows)[1]["assertion"][urn]
        result = found["assertionRunEvent"]["result"]
        self.assertEqual((result["rowCount"], result["unexpectedCount"]), (200, 3))
        self.assertEqual(result["nativeResults"]["this load: rows passed"], "197 of 200 (98.5%)")
        self.assertEqual(result["nativeResults"]["all loads: rows passed"], "297 of 300 (99%)")
        self.assertIn("-- Newest failed load (2022-08-24): 197 of 200 rows passed (98.5%)", found["assertionInfo"]["customAssertion"]["logic"])

    def test_a_check_in_sql_takes_the_rows_of_its_load_from_the_other_checks(self):
        """It reports only the rows that fail; the checks on a column of the same load say how many there were."""
        rows = [check(rule_id="amount_base_non_negative", observed_value="0"), check(rule_id="required_txn_id", observed_value="0 of 200 rows")]
        found = run(rows)[1]["assertion"][sync.assertion_urn(TRANSACTION, "silver.transaction", "amount_base_non_negative")]
        self.assertEqual(found["assertionRunEvent"]["result"]["nativeResults"]["this load: rows passed"], "200 of 200 (100%)")

    def test_a_count_of_rows_says_the_two_numbers(self):
        found = run([check(rule_id="rows_match_source", observed_value="200", expected="201", success=False, unexpected_count=None)])[1]["assertion"]
        details = found[sync.assertion_urn(TRANSACTION, "silver.transaction", "rows_match_source")]["assertionRunEvent"]["result"]["nativeResults"]
        self.assertEqual((details["this load: rows found"], details["this load: rows expected"]), ("200", "201"))

    def test_the_number_of_rows_of_a_label_table_is_not_shown(self):
        """How many labels there are is an answer (C5), and people who may not read the labels open DataHub."""
        for table, column in (("aml_labels.ibm.account_label_daily", "account_key"), ("aml_ibm.bronze.patterns", "variant"),
                              ("aml_ibm.bronze.entity_name_seed", "entity_id"), ("aml_amlgentex.bronze.alert_models", "shard_id")):
            contract = sync.load_contracts()[table]["id"]
            seen = {f"required_{column}": "0 of 87654321 rows", "rows_match_manifest": "87654321", "account_keys_exist": "0 keys not in account"}
            written = run([check(table_name=table, contract_id=contract, rule_id=r, observed_value=v, expected="87654321") for r, v in seen.items()])[1]
            found = written["assertion"][sync.assertion_urn(table, contract, f"required_{column}")]
            self.assertEqual(found["assertionRunEvent"]["result"]["nativeResults"]["this load: rows passed"], "100%")
            self.assertNotIn("87654321", json.dumps(written, default=str).replace(",", ""))
            failed = run([check(table_name=table, contract_id=contract, rule_id=f"required_{column}", success=False, unexpected_count=76543210,
                                observed_value="76543210 of 87654321 rows")])[1]
            self.assertFalse([n for n in ("76543210", "87654321") if n in json.dumps(failed, default=str).replace(",", "")])

    def test_the_sentences_stay_true_when_a_load_failed_or_has_no_number(self):
        rule, later = "unique_txn_id", check()["checked_at"] + dt.timedelta(minutes=5)
        urn = sync.assertion_urn(TRANSACTION, "silver.transaction", rule)

        def logic(*rows):
            return run(rows)[1]["assertion"][urn]["assertionInfo"]["customAssertion"]["logic"]

        failed = check(rule_id=rule, success=False, unexpected_count=1, business_date=dt.date(2022, 8, 22), run_id="r0")
        no_number = check(rule_id=rule, success=False, unexpected_count=None, observed_value="", business_date=dt.date(2022, 8, 21), run_id="r1",
                          checked_at=check()["checked_at"] - dt.timedelta(minutes=5))
        passed = check(rule_id=rule, checked_at=later)
        said = logic(failed, no_number, passed)
        self.assertIn("-- Newest failed load (2022-08-22)", said)
        self.assertIn("-- 2 of 3 loads have numbers: 399 of 400 rows passed (99.75%)", said)
        self.assertNotIn("rows passed", logic(check(rule_id=rule, observed_value="0 of 0 rows")))
        only_all = logic({**no_number, "checked_at": later}, passed)          # the newest failure has no number: say what is known
        self.assertNotIn("Newest", only_all)
        self.assertIn("-- 1 of 2 loads have numbers: 200 of 200 rows passed (100%)", only_all)
        keys = [check(rule_id="account_keys_exist", success=False, unexpected_count=2, observed_value="2 keys not in account"), check(rule_id=rule)]
        found = run(keys)[1]["assertion"][sync.assertion_urn(TRANSACTION, "silver.transaction", "account_keys_exist")]
        self.assertIn("-- Newest failed load (2022-08-24): 2 keys not found, in 200 rows", found["assertionInfo"]["customAssertion"]["logic"])

    def test_a_rule_shows_what_it_says_how_it_works_and_its_column(self):
        for rows in ([], [check(rule_id="required_amount")]):          # also a rule that never ran
            info = run(rows)[1]["assertion"][sync.assertion_urn(TRANSACTION, "silver.transaction", "required_amount")]["assertionInfo"]
            self.assertEqual(info["description"], "amount is never empty")
            self.assertIn("WHERE amount IS NULL", info["customAssertion"]["logic"])
            self.assertEqual(info["customAssertion"]["fields"], [sync.field_urn(TRANSACTION, "amount")])
            self.assertTrue({"rule_id", "contract", "why", "if_it_fails", "checked_by", "defined_in", "column_meaning"} <= set(info["customProperties"]))

    def test_a_table_that_is_gone_is_hidden_and_the_tables_of_others_are_left_alone(self):
        bank, foreign = sync.dataset_urn("aml_ibm.silver.bank"), "urn:li:dataset:(urn:li:dataPlatform:postgres,x.y,PROD)"
        hub = FakeDataHub([bank, foreign, sync.dataset_urn(TRANSACTION)])
        counts, written = run(catalog=FakeCatalog(without=["aml_ibm.silver.bank"]), hub=hub)
        self.assertEqual((counts["hidden"], counts["missing"]), (1, 1))
        self.assertEqual(written["dataset"][bank], {"status": {"removed": True}})
        self.assertNotIn(foreign, written["dataset"])

    def test_an_empty_catalogue_hides_nothing(self):
        hub = FakeDataHub([sync.dataset_urn(TRANSACTION)])
        with self.assertRaisesRegex(sync.SyncError, "nothing is written"):
            run(catalog=FakeCatalog(without=list(FakeCatalog().tables)), hub=hub)
        self.assertEqual(hub.written, {})

    def test_nothing_is_written_when_a_table_has_an_unknown_type_or_no_contract(self):
        broken = copy.deepcopy(DEFINITIONS[0])
        broken["columns"][0]["type_text"] = "struct<a:string>"
        name = f"{broken['catalog']}.{broken['schema']}.{broken['name']}"
        with self.assertRaisesRegex(sync.SyncError, "no DataHub type"):
            sync.dataset_entities({name: broken}, sync.load_contracts(), {}, NOW)
        with self.assertRaisesRegex(sync.SyncError, "no contract"):
            sync.dataset_entities({"aml_ibm.silver.other": DEFINITIONS[0]}, sync.load_contracts(), {}, NOW)

    def test_two_runs_write_the_same(self):
        self.assertEqual(run([check()])[1], run([check()])[1])

    def test_the_glossary_and_the_lineage_are_complete(self):
        written = run()[1]
        self.assertEqual((len(written["glossaryterm"]), len(written["glossarynode"])), (24, 3))
        made = {name for name, aspects in ((u, a) for u, a in written["dataset"].items()) if aspects["upstreamLineage"]["upstreams"]}
        first = {sync.dataset_urn(n) for n in FakeCatalog().tables if ".bronze." in n or n.endswith((".dq_result", ".watchlist_entity"))}          # made from files, or by every gate
        self.assertEqual(made, set(written["dataset"]) - first)


if __name__ == "__main__":
    unittest.main()
