"""What DataHub shows about our tables (DAG metadata_sync, doc 08 s8.7): read from Unity Catalog, the contracts, the glossary, the lineage
file and `dq_result`, turned into the aspects of DataHub, and written through its OpenAPI v3.

Names, types, descriptions and counts only: never a row, a sample or a value a check has seen (test G13). Running it again gives the same
catalogue. The functions that build aspects are pure; the classes at the end talk to the servers. PyYAML and deltalake are in the image.
"""
import hashlib
import json
import os
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

import yaml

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
                   "business_date", "run_id", "checked_at"]          # not observed_value nor expected: they can hold values of the data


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


# --- what is read from the repository -----------------------------------------------------------------------------------------------

def load_contracts(root: Path = REPO) -> dict[str, dict]:
    """Full table name -> what its contract says."""
    found = {}
    for path in sorted((root / "contracts").rglob("*.odcs.yaml")):
        contract = yaml.safe_load(path.read_text())
        properties = {p["property"]: p["value"] for p in contract["customProperties"]}
        members = {m["role"]: m["username"] for m in contract["team"]["members"]}
        for table in contract["schema"]:
            for catalog in properties["catalogs"]:
                found[f"{catalog}.{contract['id'].split('.')[0]}.{table['physicalName']}"] = {
                    "id": contract["id"], "version": str(contract["version"]), "purpose": contract["description"]["purpose"],
                    "kind": properties["kind"], "level": properties["classification"], "owner": members["owner"], "producer": members["producer"],
                    "columns": {c["name"]: {"description": c.get("description", ""), "level": c.get("classification"),
                                            "key": bool(c.get("primaryKey"))} for c in table["properties"]},
                }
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
    kind = "ArrayType" if text.startswith("array<") else "NumberType" if text.startswith("decimal") else FIELD_TYPES.get(text)
    if kind is None:
        raise SyncError(f"no DataHub type for the column type {text!r}")
    field = {"fieldPath": column["name"], "nullable": bool(column["nullable"]), "description": said.get("description") or column.get("comment") or "",
             "type": {"type": {f"com.linkedin.schema.{kind}": {}}}, "nativeDataType": text, "isPartOfKey": said.get("key", False),
             "isPartitioningKey": column.get("partition_index") is not None}
    if said.get("level"):
        field["globalTags"] = {"tags": [{"tag": tag_urn(said["level"])}]}
    return field


def dataset_entities(tables: dict[str, dict], contracts: dict[str, dict], lineage: dict[str, dict], now_ms: int) -> dict[str, list[dict]]:
    """tables: full name -> what Unity Catalog says of it (columns, location). A table without a contract is an error: every one has one."""
    stamp = {"time": now_ms, "actor": ACTOR}
    found = []
    for full_name, table in sorted(tables.items()):
        if full_name not in contracts:
            raise SyncError(f"{full_name} is in Unity Catalog and has no contract")
        contract, (catalog, schema, name) = contracts[full_name], full_name.split(".")
        made = lineage.get(full_name)
        properties = {"contract": contract["id"], "contract_version": contract["version"], "kind": contract["kind"], "written_by": contract["producer"],
                      **({"dag": made["dag"]} if made else {})}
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
            "upstreamLineage": {"upstreams": [{"dataset": dataset_urn(i), "type": "TRANSFORMED", "auditStamp": stamp} for i in made["inputs"]] if made else []},
        }
        found.append(_entity(dataset_urn(full_name), **aspects))
    return {"dataset": found}


def latest_checks(rows: list[dict]) -> list[dict]:
    """The newest result of each rule of each table."""
    newest: dict[tuple, dict] = {}
    for row in rows:
        key = (row["table_name"], row["contract_id"], row["rule_id"])
        if key not in newest or row["checked_at"] > newest[key]["checked_at"]:
            newest[key] = row
    return [newest[key] for key in sorted(newest)]


def check_entities(rows: list[dict], known: set[str]) -> dict[str, list[dict]]:
    """One assertion for each rule, with its newest result. Rows of a table that is not in the catalogue are left out."""
    found = []
    for row in latest_checks(rows):
        if row["table_name"] not in known:
            continue
        table = dataset_urn(row["table_name"])
        urn = "urn:li:assertion:" + hashlib.md5(f"{row['table_name']}|{row['contract_id']}|{row['rule_id']}".encode()).hexdigest()  # noqa: S324
        details = {"level": str(row["level"]), "business_date": str(row["business_date"]), "published": str(row["published"]).lower(),
                   "contract_version": str(row["contract_version"])}
        result = {"type": "SUCCESS" if row["success"] else "FAILURE", "nativeResults": details}
        if row["unexpected_count"] is not None:
            result["unexpectedCount"] = int(row["unexpected_count"])
        found.append(_entity(
            urn, assertionInfo={"type": "CUSTOM", "description": f"{row['rule_id']} ({row['check_type']}, {str(row['level']).lower()})",
                                "customAssertion": {"type": str(row["check_type"]), "entity": table}, "source": {"type": "EXTERNAL"},
                                "customProperties": {"rule_id": row["rule_id"], "contract": row["contract_id"]}},
            dataPlatformInstance={"platform": QUALITY_PLATFORM},
            assertionRunEvent={"timestampMillis": int(row["checked_at"].timestamp() * 1000), "runId": row["run_id"], "asserteeUrn": table,
                               "assertionUrn": urn, "status": "COMPLETE", "result": result}))
    return {"assertion": found}


def gone(existing: list[str], tables: dict[str, dict]) -> dict[str, list[dict]]:
    """The tables of our platform that DataHub still shows and Unity Catalog no longer has: hidden, not erased."""
    kept = {dataset_urn(name) for name in tables}
    ours = [urn for urn in existing if urn.startswith(f"urn:li:dataset:({PLATFORM},")]
    return {"dataset": [_entity(urn, status={"removed": True}) for urn in sorted(set(ours) - kept)]}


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

    def datasets(self) -> list[str]:
        """Every dataset DataHub shows, page by page."""
        urns, scroll = [], ""
        while True:
            query = {"count": 500, "query": "*", "aspects": "status", **({"scrollId": scroll} if scroll else {})}
            page = self._call("GET", "/openapi/v3/entity/dataset?" + urllib.parse.urlencode(query))
            urns += [e["urn"] for e in page.get("entities", []) if not (e.get("status") or {}).get("value", {}).get("removed")]
            scroll = page.get("scrollId")
            if not scroll or not page.get("entities"):
                return urns


def read_checks(location: str, options: dict) -> list[dict]:
    """The rows of dq_result, only the columns that hold no value of the data."""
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
    steps = [("shared", shared_entities(contracts)), ("glossary", glossary_entities(load_glossary(root))),
             ("containers", container_entities(sorted(found))), ("tables", dataset_entities(found, contracts, lineage, now_ms)),
             ("checks", check_entities(checks(), set(found)))]
    counts = {name: datahub.write(entities) for name, entities in steps}
    counts["hidden"] = datahub.write(gone(datahub.datasets(), found))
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
