"""What DataHub shows about our tables (DAG metadata_sync, doc 08 s8.7): read from Unity Catalog, the contracts, the glossary, the lineage
file and `dq_result`, turned into the aspects of DataHub, and written through its OpenAPI v3.

Names, types, descriptions and counts only: never a row, a sample or a value a check has seen (test G13). Running it again gives the same
catalogue. The functions that build aspects are pure; the classes at the end talk to the servers. PyYAML and deltalake are in the image.
"""
import hashlib
import json
import os
import re
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

import yaml

from aml_common import rule_text
from aml_common.uc_apply import UnityCatalog

REPO = Path(__file__).resolve().parents[2]            # git-sync brings the whole repository, not only dags/
TABLES = Path(__file__).parent / "generated" / "tables.json"
PLATFORM = "urn:li:dataPlatform:unity-catalog"
QUALITY_PLATFORM = "urn:li:dataPlatform:great-expectations"
ACTOR = "urn:li:corpuser:__datahub_system"
ADMIN_GROUP = "grp_admin"
DOMAIN = "aml-core"
# doc 06 s3: name, what it holds, colour of the tag
CLASSES = {
    "C0": ("Public", "Sanctions and PEP lists, exchange rates.", "#9E9E9E"),
    "C1": ("Internal", "Configuration, feature catalogue, source metadata.", "#607D8B"),
    "C2": ("Confidential", "Transactions, accounts, features, risk scores.", "#1976D2"),
    "C3": ("PII", "Customer and entity names.", "#F57C00"),
    "C4": ("AML-sensitive", "Alerts, cases, decisions, reports to the authorities.", "#C2185B"),
    "C5": ("Sealed", "Answers and labels, including those mixed into bronze.", "#D32F2F"),
    "C6": ("Aggregate measures", "Precision, recall, results of checks.", "#388E3C"),
}
FIELD_TYPES = {"string": "StringType", "int": "NumberType", "bigint": "NumberType", "double": "NumberType", "boolean": "BooleanType",
               "date": "DateType", "timestamp": "TimeType"}
QUALITY_COLUMNS = ["table_name", "rule_id", "contract_id", "contract_version", "check_type", "level", "success", "unexpected_count", "published",
                   "business_date", "run_id", "checked_at", "observed_value", "expected"]
# the last two can hold values of the data: only a number of rows is taken from them (rule_text.rows_seen and number), and the text stays here


# tables of bronze whose every row is an answer: the labels (doc 06 s2.3) and the planted names of IBM (UC2). customer_name_seed has a row for each account
LABEL_BRONZE = ("alert_models", "normal_models", "patterns", "entity_name_seed")
MAX_HIDDEN = 5          # more tables gone at once than this is an outage or a half-built catalogue, not a clean-up
LOAD_NAME = re.compile(r":([A-Za-z]\w*)$")          # `<DAG run>:<load>`, see landing.static_run_id; a run id without it ends with a time, `...+00:00`


class SyncError(RuntimeError):
    """The catalogue was not brought up to date; the message says why (never a secret)."""


# --- names -----------------------------------------------------------------------------------------------------------------------

def dataset_urn(full_name: str) -> str:
    return f"urn:li:dataset:({PLATFORM},{full_name},PROD)"


def container_urn(name: str) -> str:
    return "urn:li:container:" + hashlib.md5(f"unity-catalog:{name}".encode()).hexdigest()  # noqa: S324 (a stable id, not a secret)


def tag_urn(level: str) -> str:
    return f"urn:li:tag:{level}"


def term_urn(term_id: str) -> str:
    return f"urn:li:glossaryTerm:{term_id}"


def field_urn(full_name: str, column: str) -> str:
    return f"urn:li:schemaField:({dataset_urn(full_name)},{column})"


def contract_urn(full_name: str) -> str:
    return "urn:li:dataContract:" + hashlib.md5(full_name.encode()).hexdigest()  # noqa: S324 (a stable id: a table has one contract)


# --- what is read from the repository -----------------------------------------------------------------------------------------------

def _checks_of(contract: dict) -> list:
    """The rules of a contract, by the same code as the quality gate of the jobs. Imported here: the image of Airflow has no aml_governance,
    git-sync brings its folder, and the file needs PyYAML only."""
    source = str(REPO / "governance" / "src")
    if source not in sys.path:
        sys.path.append(source)
    from aml_governance.contracts import checks_of

    return checks_of(contract)


def load_contracts(root: Path = REPO) -> dict[str, dict]:
    """Full table name -> what its contract says."""
    found, notes = {}, yaml.safe_load((root / "governance" / "rule_notes.yaml").read_text())
    for path in sorted((root / "contracts").rglob("*.odcs.yaml")):
        text = path.read_text()
        contract = yaml.safe_load(text)
        checks = _checks_of(contract)
        properties = {p["property"]: p["value"] for p in contract["customProperties"]}
        members = {m["role"]: m["username"] for m in contract["team"]["members"]}
        for table in contract["schema"]:
            for catalog in properties["catalogs"]:
                name = f"{catalog}.{contract['id'].split('.')[0]}.{table['physicalName']}"
                found[name] = {
                    "id": contract["id"], "version": str(contract["version"]), "purpose": contract["description"]["purpose"],
                    "kind": properties["kind"], "level": properties["classification"], "owner": members["owner"], "producer": members["producer"],
                    "status": contract["status"], "text": text,
                    "columns": {c["name"]: {"description": c.get("description", ""), "level": c.get("classification"),
                                            "key": bool(c.get("primaryKey")), "type": c["physicalType"], "required": bool(c.get("required"))}
                                for c in table["properties"]},
                }
                found[name]["rules"] = [{"rule_id": c.rule_id, "check_type": c.check_type, "level": c.level, "check": c,
                                         "text": rule_text.explain(c, name, found[name], notes, str(path.relative_to(root)))} for c in checks]
    return found


def load_lineage(root: Path = REPO) -> dict[str, dict]:
    """Full table name -> {"dag", "inputs"}."""
    found = {}
    for job in yaml.safe_load((root / "governance" / "lineage.yaml").read_text())["jobs"]:
        for source in job["sources"]:
            for table, inputs in job["tables"].items():
                found[table.replace("<source>", source)] = {"dag": job["dag"].replace("<source>", source),
                                                            "inputs": [i.replace("<source>", source) for i in inputs]}
    return found


def load_column_lineage(root: Path = REPO) -> dict[str, dict]:
    """Full table name -> {"columns": {column: {source column: [how]}}, "rows": {source column: [how]}}, made by processing/tools/column_lineage.py."""
    return json.loads((root / "governance" / "column_lineage.json").read_text())


def load_glossary(root: Path = REPO) -> list[dict]:
    return yaml.safe_load((root / "governance" / "glossary.yaml").read_text())["groups"]


# --- aspects: each function returns {entity: [{"urn": ..., aspect: {"value": ...}}]} --------------------------------------------------

def _entity(urn: str, **aspects) -> dict:
    return {"urn": urn, **{name: {"value": value} for name, value in aspects.items()}}


def shared_entities(contracts: dict[str, dict]) -> dict[str, list[dict]]:
    """What the tables refer to: the platform, the domain, the tags of the classes, the owners, the producers."""
    owners, producers = sorted({c["owner"] for c in contracts.values()}), sorted({c["producer"] for c in contracts.values()})
    groups = sorted({*owners, ADMIN_GROUP})
    return {
        "dataplatform": [_entity(PLATFORM, dataPlatformInfo={"name": "unity-catalog", "displayName": "Unity Catalog", "type": "OTHERS",
                                                              "datasetNameDelimiter": "."})],
        "domain": [_entity(f"urn:li:domain:{DOMAIN}", domainProperties={"name": "AML core", "description": "Anti-money-laundering: transactions, "
                                                                         "accounts, features, labels and the checks on them."})],
        "tag": [_entity(tag_urn(level), tagProperties={"name": f"{level} {name}", "description": text, "colorHex": colour})
                for level, (name, text, colour) in CLASSES.items()],
        "corpgroup": [_entity(f"urn:li:corpGroup:{group}", **({"roleMembership": {"roles": ["urn:li:dataHubRole:Admin"]}} if group == ADMIN_GROUP else {}),
                              corpGroupInfo={"displayName": group, "admins": [], "members": [], "groups": []}) for group in groups],
        "corpuser": [_entity(f"urn:li:corpuser:{name}", corpUserInfo={"active": True, "displayName": name, "fullName": name,
                                                                       "title": "Machine identity (doc 06 s2.2)"}) for name in producers],
    }


def glossary_entities(groups: list[dict]) -> dict[str, list[dict]]:
    nodes, terms = [], []
    for group in groups:
        node = f"urn:li:glossaryNode:{group['id']}"
        nodes.append(_entity(node, glossaryNodeInfo={"name": group["name"], "definition": group["definition"]}))
        for term in group["terms"]:
            name = f"{term['name']} ({term['abbreviation']})" if term.get("abbreviation") else term["name"]
            terms.append(_entity(term_urn(term["id"]), glossaryTermInfo={"name": name, "definition": term["definition"], "termSource": "INTERNAL",
                                                                         "parentNode": node, "customProperties": {"document": "02, Terminology"}}))
    return {"glossarynode": nodes, "glossaryterm": terms}


def container_entities(full_names: list[str]) -> dict[str, list[dict]]:
    """A catalog holds schemas, a schema holds tables: the tree of the page Browse."""
    names = sorted({tuple(name.split(".")[:depth]) for name in full_names for depth in (1, 2)}, key=lambda n: (len(n), n))
    found = []
    for name in names:
        parent = {"container": {"container": container_urn(name[0])}} if len(name) == 2 else {}
        path = [{"id": container_urn(name[0]), "urn": container_urn(name[0])}] if len(name) == 2 else []
        found.append(_entity(container_urn(".".join(name)), containerProperties={"name": name[-1], "qualifiedName": ".".join(name)},
                             subTypes={"typeNames": ["Schema" if len(name) == 2 else "Catalog"]}, dataPlatformInstance={"platform": PLATFORM},
                             browsePathsV2={"path": path}, **parent))
    return {"container": found}


def _field(column: dict, contract: dict) -> dict:
    said = contract["columns"].get(column["name"], {})
    text = column["type_text"]
    kind = next((name for start, name in (("array<", "ArrayType"), ("map<", "MapType"), ("decimal", "NumberType")) if text.startswith(start)), FIELD_TYPES.get(text))
    if kind is None:
        raise SyncError(f"no DataHub type for the column type {text!r}")
    field = {"fieldPath": column["name"], "nullable": bool(column["nullable"]), "description": said.get("description") or column.get("comment") or "",
             "type": {"type": {f"com.linkedin.schema.{kind}": {}}}, "nativeDataType": text, "isPartOfKey": said.get("key", False),
             "isPartitioningKey": column.get("partition_index") is not None}
    if said.get("level"):
        field["globalTags"] = {"tags": [{"tag": tag_urn(said["level"])}]}
    return field


def _columns_from(full_name: str, said: dict) -> list[dict]:
    """The column lineage of a table as DataHub keeps it: one entry for each column and each way it is made (AGGREGATION, IDENTITY...). A source that is
    a file, such as the exchange rates, is not in the catalogue."""
    found = []
    for column, sources in said["columns"].items():
        ways: dict[str, list[str]] = {}
        for source, how in sources.items():
            if not source.startswith("file:"):
                ways.setdefault(", ".join(how), []).append(field_urn(*source.rsplit(".", 1)))
        found += [{"upstreamType": "FIELD_SET", "upstreams": urns, "downstreamType": "FIELD", "downstreams": [field_urn(full_name, column)],
                   "transformOperation": how, "confidenceScore": 1.0} for how, urns in ways.items()]
    return found


def dataset_entities(tables: dict[str, dict], contracts: dict[str, dict], lineage: dict[str, dict], now_ms: int,
                     column_lineage: dict[str, dict] | None = None) -> dict[str, list[dict]]:
    """tables: full name -> what Unity Catalog says of it (columns, location). A table without a contract is an error: every one has one."""
    stamp = {"time": now_ms, "actor": ACTOR}
    found = []
    for full_name, table in sorted(tables.items()):
        if full_name not in contracts:
            raise SyncError(f"{full_name} is in Unity Catalog and has no contract")
        contract, (catalog, schema, name) = contracts[full_name], full_name.split(".")
        made, said = lineage.get(full_name), (column_lineage or {}).get(full_name, {"columns": {}, "rows": {}})
        properties = {"contract": contract["id"], "contract_version": contract["version"], "kind": contract["kind"], "written_by": contract["producer"],
                      **({"dag": made["dag"]} if made else {}),
                      # joins, filters and groups touch every column alike: as arrows they would hide the others, so they are a text
                      **({"rows_decided_by": "; ".join(f"{source} ({', '.join(how)})" for source, how in said["rows"].items())} if said["rows"] else {})}
        aspects = {
            "status": {"removed": False},
            "datasetProperties": {"name": name, "qualifiedName": full_name, "description": contract["purpose"], "customProperties": properties},
            "schemaMetadata": {"schemaName": full_name, "platform": PLATFORM, "version": 0, "hash": "",
                               "platformSchema": {"com.linkedin.schema.OtherSchema": {"rawSchema": ""}},
                               "fields": [_field(c, contract) for c in sorted(table["columns"], key=lambda c: c["position"])]},
            "ownership": {"owners": [
                {"owner": f"urn:li:corpGroup:{contract['owner']}", "type": "CUSTOM", "typeUrn": "urn:li:ownershipType:__system__business_owner"},
                {"owner": f"urn:li:corpuser:{contract['producer']}", "type": "CUSTOM", "typeUrn": "urn:li:ownershipType:__system__technical_owner"}],
                "lastModified": stamp},
            "globalTags": {"tags": [{"tag": tag_urn(contract["level"])}]},
            "domains": {"domains": [f"urn:li:domain:{DOMAIN}"]},
            "subTypes": {"typeNames": ["Table"]},
            "container": {"container": container_urn(f"{catalog}.{schema}")},
            "browsePathsV2": {"path": [{"id": container_urn(n), "urn": container_urn(n)} for n in (catalog, f"{catalog}.{schema}")]},
            "upstreamLineage": {"upstreams": [{"dataset": dataset_urn(i), "type": "TRANSFORMED", "auditStamp": stamp} for i in made["inputs"]] if made else [],
                                "fineGrainedLineages": _columns_from(full_name, said)},
        }
        found.append(_entity(dataset_urn(full_name), **aspects))
    return {"dataset": found}


def rule_states(rows: list[dict]) -> list[dict]:
    """One entry for each rule of each table: {"row", "loads", "failed", "results", "checked_at"}.

    A table is loaded in parts (a day, a variant of IBM), and each part passes or fails by itself. The newest result of each part counts, and
    the rule is red while one part is: a part that passes later says nothing about the one that failed. `row` is the newest failure, or the
    newest result when all passed. A rule that the newest run of its table does not know is left out: the contract dropped it."""
    newest_run: dict[str, dict] = {}
    for row in rows:
        if row["table_name"] not in newest_run or row["checked_at"] > newest_run[row["table_name"]]["checked_at"]:
            newest_run[row["table_name"]] = row
    current = {(r["table_name"], r["contract_id"], r["rule_id"]) for r in rows if r["run_id"] == newest_run[r["table_name"]]["run_id"]
               and r["business_date"] == newest_run[r["table_name"]]["business_date"]}
    parts: dict[tuple, dict[tuple, dict]] = {}
    for row in rows:
        rule = (row["table_name"], row["contract_id"], row["rule_id"])
        if rule not in current:
            continue
        load = LOAD_NAME.search(row["run_id"])
        part = (row["business_date"], load[1] if load else "")
        known = parts.setdefault(rule, {})
        if part not in known or row["checked_at"] > known[part]["checked_at"]:
            known[part] = row
    states = []
    for rule in sorted(parts):
        results = sorted(parts[rule].values(), key=lambda r: r["checked_at"])
        failed = [r for r in results if not r["success"]]
        states.append({"row": (failed or results)[-1], "loads": len(results), "failed": len(failed), "results": results, "checked_at": results[-1]["checked_at"]})
    return states


def assertion_urn(table: str, contract_id: str, rule_id: str) -> str:
    return "urn:li:assertion:" + hashlib.md5(f"{table}|{contract_id}|{rule_id}".encode()).hexdigest()  # noqa: S324 (a stable id)


def _rule_info(table: str, contract_id: str, rule_id: str, check_type: str, level: str, said: dict | None, results: list[str] = ()) -> dict:
    """said: the words of the rule (rule_text.explain), None for a rule that the contract no longer has. results: its numbers, on top of its logic, which
    is the part of the page that is open."""
    info = {"type": "CUSTOM", "description": f"{rule_id} ({check_type}, {level.lower()})", "source": {"type": "EXTERNAL"},
            "customAssertion": {"type": check_type, "entity": dataset_urn(table)}, "customProperties": {"rule_id": rule_id, "contract": contract_id}}
    if said:
        info["description"] = said["title"]
        info["customAssertion"]["logic"] = "\n".join([*(f"-- {line}" for line in results), said["logic"]])
        if said["columns"]:
            info["customAssertion"]["fields"] = [field_urn(table, column) for column in said["columns"]]
        info["customProperties"].update({key: said[key] for key in ("why", "if_it_fails", "column_meaning", "checked_by", "defined_in") if said[key]})
    return info


def _is_label_table(full_name: str) -> bool:
    """How many rows such a table has tells how many answers there are (C5), and people who may not read the labels open DataHub."""
    catalog, schema, table = full_name.split(".")
    return catalog == "aml_labels" or (schema == "bronze" and table in LABEL_BRONZE)


def _rows_of_loads(rows: list[dict]) -> dict[tuple, int]:
    """(table, day, run) -> the rows of that load, which the checks on a column report. A check written in SQL reports only the rows that fail."""
    found: dict[tuple, int] = {}
    for row in rows:
        seen = rule_text.rows_seen(row["observed_value"])
        if seen is not None:
            load = (row["table_name"], row["business_date"], row["run_id"])
            found[load] = max(seen, found.get(load, 0))
    return found


def _numbers(state: dict, kind: str | None, loads: dict[tuple, int]) -> tuple[dict[str, str], list[str]]:
    """(the numbers of the newest result and of all loads, the same as sentences). Counts of rows only, and no count for a label table."""
    row, hide = state["row"], _is_label_table(state["row"]["table_name"])
    newest = f"Newest {'failed ' if state['failed'] else ''}load ({row['business_date']})"
    numbers = {"this load: business day": str(row["business_date"]), "this load: written": "yes" if row["published"] else "no",
               "all loads: loads failed": f"{state['failed']} of {state['loads']}", "rule: level": str(row["level"]).lower(),
               "rule: version of the contract": str(row["contract_version"])}
    if kind in ("row_count_vs_manifest", "row_count_vs_source"):
        found, expected = rule_text.number(row["observed_value"]), rule_text.number(row["expected"])
        if hide or found is None or expected is None:
            return numbers, []
        numbers.update({"this load: rows found": f"{found:,}", "this load: rows expected": f"{expected:,}"})
        return numbers, [f"{newest}: {found:,} rows, {expected:,} expected"]

    def counted(results: list[dict]) -> list[tuple[int, int]]:
        return [(int(r["unexpected_count"]), loads[load]) for r in results
                if r["unexpected_count"] is not None and (load := (r["table_name"], r["business_date"], r["run_id"])) in loads]

    this, every = counted([row]), counted(state["results"])
    if not every:
        return numbers, []                     # a check of the schema reads no row
    if kind == "keys_in_parent":
        if this and not hide:
            numbers.update({"this load: keys not found": f"{this[0][0]:,}", "this load: rows checked": f"{this[0][1]:,}"})
        return numbers, [] if hide or not this else [f"{newest}: {this[0][0]:,} keys not found, in {this[0][1]:,} rows"]
    failed_rows, all_rows = sum(f for f, _ in every), sum(t for _, t in every)
    total = rule_text.share(failed_rows, all_rows, hide=hide)
    numbers["all loads: rows passed"] = total
    if this:
        numbers["this load: rows passed"] = rule_text.share(*this[0], hide=hide)
        if not hide:
            numbers["this load: rows failed"] = f"{this[0][0]:,}"

    def passed(share: str) -> str:
        return f"{share} of the rows passed" if hide else share.replace(" (", " rows passed (")

    sentences = []
    if this and (hide or this[0][1]):          # nothing passed or failed in an empty load
        sentences.append(f"{newest}: {passed(numbers['this load: rows passed'])}")
    if state["loads"] > 1 and (hide or all_rows):
        which = f"All {state['loads']} loads" if len(every) == state["loads"] else f"{len(every)} of {state['loads']} loads have numbers"
        sentences.append(f"{which}: {passed(total)}")
    return numbers, sentences


def check_entities(rows: list[dict], known: set[str], contracts: dict[str, dict] | None = None) -> dict[str, list[dict]]:
    """One assertion for each rule that ran, with its state. Rows of a table that is not in the catalogue are left out."""
    rows = [r for r in rows if r["table_name"] in known]
    rules = {(table, contract["id"], r["rule_id"]): r for table, contract in (contracts or {}).items() for r in contract["rules"]}
    found, loads = [], _rows_of_loads(rows)
    for state in rule_states(rows):
        row, table = state["row"], dataset_urn(state["row"]["table_name"])
        urn, rule = assertion_urn(row["table_name"], row["contract_id"], row["rule_id"]), rules.get((row["table_name"], row["contract_id"], row["rule_id"]))
        details, sentences = _numbers(state, rule["check"].kind if rule else None, loads)
        result = {"type": "FAILURE" if state["failed"] else "SUCCESS", "nativeResults": details}
        if row["unexpected_count"] is not None and not _is_label_table(row["table_name"]):
            result["unexpectedCount"] = int(row["unexpected_count"])
            if (rows_of_load := loads.get((row["table_name"], row["business_date"], row["run_id"]))) is not None:
                result["rowCount"] = rows_of_load
        at = int(state["checked_at"].timestamp() * 1000)
        # DataHub 1.10.0 updates this summary after each result, but fails to make the first one; its filter on failing rules reads it
        summary = {"lastFailedAtMillis" if state["failed"] else "lastPassedAtMillis": at, "assertionStatus": "FAILING" if state["failed"] else "PASSING"}
        found.append(_entity(
            urn, assertionInfo=_rule_info(row["table_name"], row["contract_id"], row["rule_id"], str(row["check_type"]), str(row["level"]),
                                          rule and rule["text"], sentences),
            dataPlatformInstance={"platform": QUALITY_PLATFORM}, status={"removed": False}, assertionRunSummary=summary,
            assertionRunEvent={"timestampMillis": at, "runId": row["run_id"], "asserteeUrn": table,
                               "assertionUrn": urn, "status": "COMPLETE", "result": result}))
    return {"assertion": found}


def _columns_differ(contract: dict, table: dict) -> list[str]:
    """The names of the columns that are not the same in the contract and in Unity Catalog: missing, extra, another type, NULL allowed or not."""
    said = {name: (column["type"], not column["required"]) for name, column in contract["columns"].items()}
    real = {column["name"]: (column["type_text"], bool(column["nullable"])) for column in table["columns"]}
    return sorted(name for name in {*said, *real} if said.get(name) != real.get(name))


def contract_entities(tables: dict[str, dict], contracts: dict[str, dict], checked: list[dict], now_ms: int) -> tuple[dict, dict]:
    """The page Quality > Data Contract of each table, as ({assertions}, {contracts}).

    A contract of DataHub is a list of assertions. The first one says whether the table has the columns of the contract, and is computed here
    from Unity Catalog. The others are the rules of the contract file: those that ran are already there (`checked`), and those that never
    ran are written without a result. The page counts only the assertions with a result, so in a table where no rule ran the columns get none
    either (unless they are wrong): it would read "all passing". One contract for a table: DataHub shows only the first."""
    ran, assertions, found = {a["urn"] for a in checked}, [], []
    for name, table in sorted(tables.items()):
        contract, dataset = contracts[name], dataset_urn(name)
        columns = [{"name": n, "type_text": c["type"], "nullable": not c["required"]} for n, c in contract["columns"].items()]
        differ, schema_urn = _columns_differ(contract, table), assertion_urn(name, "", "columns of the contract")
        rules = {assertion_urn(name, contract["id"], rule["rule_id"]): rule for rule in contract["rules"]}
        result = {"type": "FAILURE", "nativeResults": {"columns_that_differ": ", ".join(differ)}} if differ else {"type": "SUCCESS"}
        said = {
            "assertionRunSummary": {"lastFailedAtMillis" if differ else "lastPassedAtMillis": now_ms, "assertionStatus": "FAILING" if differ else "PASSING"},
            "assertionRunEvent": {"timestampMillis": now_ms, "runId": "metadata_sync", "asserteeUrn": dataset, "assertionUrn": schema_urn,
                                  "status": "COMPLETE", "result": result}} if differ or ran & set(rules) else {}
        assertions.append(_entity(
            schema_urn, assertionInfo={"type": "DATA_SCHEMA", "description": "The table has the columns of its contract", "source": {"type": "EXTERNAL"},
                                       "schemaAssertion": {"entity": dataset, "compatibility": "EXACT_MATCH", "schema": {
                                           "schemaName": name, "platform": PLATFORM, "version": 0, "hash": "",
                                           "platformSchema": {"com.linkedin.schema.OtherSchema": {"rawSchema": ""}},
                                           "fields": [_field(c, contract) for c in columns]}}},
            dataPlatformInstance={"platform": PLATFORM}, status={"removed": False}, **said))
        for urn in [u for u in rules if u not in ran]:
            rule = rules[urn]
            info = _rule_info(name, contract["id"], rule["rule_id"], rule["check_type"], rule["level"], rule["text"])
            info["customProperties"]["never_ran"] = "true"          # gone() may hide it without a result of the table; the first result removes the mark
            assertions.append(_entity(urn, assertionInfo=info, dataPlatformInstance={"platform": QUALITY_PLATFORM}, status={"removed": False}))
        # every rule in dataQuality, also those on the types: the page draws only the first assertion of `schema`
        found.append(_entity(
            contract_urn(name), dataContractProperties={"entity": dataset, "rawContract": contract["text"], "schema": [{"assertion": schema_urn}],
                                                        "dataQuality": [{"assertion": urn} for urn in rules]},
            dataContractStatus={"state": "ACTIVE" if contract["status"] == "active" else "PENDING"}, status={"removed": False}))
    return {"assertion": assertions}, {"datacontract": found}


def _rule_table(urn: str, info: dict) -> str | None:
    """The table of an assertion that we made (its name can be computed again from what it says), None for what others made."""
    table, said = info.get("customAssertion", {}).get("entity", ""), info.get("customProperties", {})
    name = table.removeprefix(f"urn:li:dataset:({PLATFORM},").removesuffix(",PROD)")
    return table if urn == assertion_urn(name, said.get("contract", ""), said.get("rule_id", "")) else None


def gone(shown_datasets: dict[str, dict], shown_assertions: dict[str, dict], tables: dict[str, dict], checks: list[dict]) -> dict[str, list[dict]]:
    """What DataHub still shows of ours and no longer exists: hidden, not erased. What others made there is left alone."""
    ours = {urn for urn in shown_datasets if urn.startswith(f"urn:li:dataset:({PLATFORM},")}
    old_tables = sorted(ours - {dataset_urn(name) for name in tables})
    if len(old_tables) > MAX_HIDDEN:
        raise SyncError(f"{len(old_tables)} tables that DataHub shows are not in Unity Catalog (more than {MAX_HIDDEN}): nothing is hidden, "
                        "look at Unity Catalog first")
    # a rule is dropped when its contract does not name it and its table has results, none for it. A table without any result says nothing about
    # the rules that ran before; a rule that never ran is known from the contract alone
    checked = {a["assertionInfo"]["value"]["customAssertion"]["entity"] for a in checks
               if "assertionRunEvent" in a and "customAssertion" in a["assertionInfo"]["value"]}
    kept = {a["urn"] for a in checks}
    old_rules = sorted(urn for urn, info in shown_assertions.items() if urn not in kept and (table := _rule_table(urn, info))
                       and (table in checked or "never_ran" in info["customProperties"]))
    return {"dataset": [_entity(urn, status={"removed": True}) for urn in old_tables],
            "assertion": [_entity(urn, status={"removed": True}) for urn in old_rules]}


# --- the servers (in the task pod of the identity svc-metadata) ---------------------------------------------------------------------

class DataHub:
    BATCH = 50

    def __init__(self, uri: str, secret: str) -> None:
        self.uri, self.headers = uri.rstrip("/"), {"Authorization": f"Basic __datahub_system:{secret}", "Content-Type": "application/json"}

    def _call(self, method: str, path: str, body=None):
        data = json.dumps(body).encode() if body is not None else None
        request = urllib.request.Request(self.uri + path, data=data, method=method, headers=self.headers)
        try:
            with urllib.request.urlopen(request, timeout=120) as response:  # noqa: S310 (an address of the cluster, from the environment)
                return json.loads(response.read() or b"null")
        except urllib.error.HTTPError as error:
            raise SyncError(f"DataHub answered {error.code} to {method} {path.split('?')[0]}: {error.read().decode(errors='replace')[:500]}") from error

    def write(self, entities: dict[str, list[dict]]) -> int:
        """Synchronous: an aspect DataHub refuses fails the task here, not later in its queue."""
        for entity, items in entities.items():
            for start in range(0, len(items), self.BATCH):
                self._call("POST", f"/openapi/v3/entity/{entity}?async=false&createIfNotExists=false", items[start:start + self.BATCH])
        return sum(len(items) for items in entities.values())

    def existing(self, entity: str, aspect: str) -> dict[str, dict]:
        """Every entity of a kind that DataHub shows, with the value of one aspect ({} when it has none), page by page."""
        found, scroll = {}, ""
        while True:
            query = {"count": 500, "query": "*", "aspects": sorted({"status", aspect}), **({"scrollId": scroll} if scroll else {})}
            page = self._call("GET", f"/openapi/v3/entity/{entity}?" + urllib.parse.urlencode(query, doseq=True))
            found.update({e["urn"]: (e.get(aspect) or {}).get("value", {}) for e in page.get("entities", [])
                          if not (e.get("status") or {}).get("value", {}).get("removed")})
            scroll = page.get("scrollId")
            if not scroll or not page.get("entities"):
                return found


def read_checks(location: str, options: dict) -> list[dict]:
    """The rows of dq_result, only the columns that are used. Two of them can hold a value of the data, see QUALITY_COLUMNS."""
    from deltalake import DeltaTable

    return DeltaTable(location, storage_options=options).to_pyarrow_table(columns=QUALITY_COLUMNS).to_pylist()


def sync(catalog, datahub, checks, now_ms: int, root: Path = REPO, tables: list[dict] | None = None) -> dict[str, int]:
    """catalog: get(full_name) -> table or None. checks: callable -> rows of dq_result. Everything is built before anything is written."""
    contracts, lineage = load_contracts(root), load_lineage(root)
    definitions = tables if tables is not None else json.loads(TABLES.read_text())
    names = [f"{t['catalog']}.{t['schema']}.{t['name']}" for t in definitions]
    found = {name: table for name in names if (table := catalog.get(name)) is not None}
    if not found:
        raise SyncError("Unity Catalog shows none of the tables of the contracts: nothing is written, or every table would be hidden")
    checked = check_entities(checks(), set(found), contracts)
    contract_checks, contract_pages = contract_entities(found, contracts, checked["assertion"], now_ms)
    steps = [("shared", shared_entities(contracts)), ("glossary", glossary_entities(load_glossary(root))),
             ("containers", container_entities(sorted(found))), ("tables", dataset_entities(found, contracts, lineage, now_ms, load_column_lineage(root))),
             ("checks", checked), ("contract_checks", contract_checks), ("contracts", contract_pages)]
    counts = {name: datahub.write(entities) for name, entities in steps}
    counts["hidden"] = datahub.write(gone(datahub.existing("dataset", "status"), datahub.existing("assertion", "assertionInfo"),
                                         found, checked["assertion"] + contract_checks["assertion"]))
    counts["missing"] = len(names) - len(found)
    return counts


def main(now_ms: int) -> dict[str, int]:
    env = os.environ
    catalog = UnityCatalog(env["UC_URI"], env["UC_OAUTH_TOKEN_URL"], env["UC_OAUTH_CLIENT_ID"], env["UC_OAUTH_CLIENT_SECRET"])
    options = {"AWS_ENDPOINT_URL": env["AWS_ENDPOINT_URL"], "AWS_ACCESS_KEY_ID": env["AWS_ACCESS_KEY_ID"], "AWS_REGION": "us-east-1",
               "AWS_SECRET_ACCESS_KEY": env["AWS_SECRET_ACCESS_KEY"], "AWS_ALLOW_HTTP": str(env["AWS_ENDPOINT_URL"].startswith("http://")).lower()}
    [quality] = [t for t in json.loads(TABLES.read_text()) if t["name"] == "dq_result"]
    counts = sync(catalog, DataHub(env["DATAHUB_GMS_URI"], env["DATAHUB_SYSTEM_SECRET"]), lambda: read_checks(quality["location"], options), now_ms)
    print("written to DataHub: " + ", ".join(f"{name}={count}" for name, count in counts.items()))
    return counts
