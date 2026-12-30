"""Creates in Unity Catalog the tables that the contracts define and that do not exist yet (DAG schema_apply).

For each missing table: an empty Delta log at its location first (a job cannot write by name into a folder without one), then the
registration. A table that differs from its contract is never changed or dropped: it is reported and the task fails.
"""
import json
import os
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

TABLES = Path(__file__).parent / "generated" / "tables.json"
TOKEN_EXCHANGE = "urn:ietf:params:oauth:grant-type:token-exchange"
ACCESS_TOKEN = "urn:ietf:params:oauth:token-type:access_token"


class SchemaConflict(RuntimeError):
    """What exists is not what the contract says."""


def _spark_type(column: dict):
    """The type as the Delta schema JSON spells it: a name, or for `array<x>` and `map<x,y>` a dict (their values may be null)."""
    text = column["type_text"]
    if text.startswith("array<"):
        return {"type": "array", "elementType": _spark_type({"type_text": text[6:-1]}), "containsNull": True}
    if text.startswith("map<"):
        key, value = (_spark_type({"type_text": part}) for part in text[4:-1].split(","))
        return {"type": "map", "keyType": key, "valueType": value, "valueContainsNull": True}
    return {"int": "integer", "bigint": "long"}.get(text, text)


def _shape(columns: list[dict]) -> list[tuple]:
    return [(c["name"], c["type_name"], bool(c["nullable"]), c.get("partition_index"))
            for c in sorted(columns, key=lambda c: c["position"])]


def _difference(table: dict, found: dict) -> str | None:
    if found.get("table_type") != "EXTERNAL":
        return f"registered as {found.get('table_type')}, not EXTERNAL"
    if (found.get("storage_location") or "").rstrip("/") != table["location"]:
        return f"registered at {found.get('storage_location')}, the contract gives {table['location']}"
    if _shape(found.get("columns", [])) != _shape(table["columns"]):
        return "columns differ from the contract (name, type, nullability or partition)"
    return None


def apply(tables: list[dict], catalog, delta) -> dict:
    """catalog: get(full_name) -> info or None, create(body). delta: columns(location) -> [(name, type, nullable)] or None, create(table)."""
    created, unchanged, conflicts = [], [], []
    for table in tables:
        full_name = f"{table['catalog']}.{table['schema']}.{table['name']}"
        found = catalog.get(full_name)
        if found is not None:
            problem = _difference(table, found)
            conflicts.append(f"{full_name}: {problem}") if problem else unchanged.append(full_name)
            continue
        log = delta.columns(table["location"])
        wanted = [(c["name"], _spark_type(c), c["nullable"]) for c in table["columns"]]
        if log is None:
            delta.create(table)
        elif list(log) != wanted:
            conflicts.append(f"{full_name}: a Delta table with other columns is already at {table['location']}")
            continue
        catalog.create({"catalog_name": table["catalog"], "schema_name": table["schema"], "name": table["name"], "table_type": "EXTERNAL",
                        "data_source_format": "DELTA", "columns": table["columns"], "storage_location": table["location"],
                        "comment": table["comment"]})
        created.append(full_name)
    if conflicts:
        raise SchemaConflict(f"created {created}; these need a person: " + "; ".join(conflicts))
    return {"created": created, "unchanged": unchanged}


# --- the real Unity Catalog and Delta (in the task pod of the identity svc-schema) ----------------------------------------------

def _request(method: str, url: str, token: str | None = None, form: dict | None = None, body: dict | None = None):
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    data = None
    if form is not None:
        data, headers["Content-Type"] = urllib.parse.urlencode(form).encode(), "application/x-www-form-urlencoded"
    if body is not None:
        data, headers["Content-Type"] = json.dumps(body).encode(), "application/json"
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=60) as response:  # noqa: S310 (in-cluster addresses from the environment)
            return response.status, json.loads(response.read() or b"{}")
    except urllib.error.HTTPError as error:
        return error.code, {"message": error.read().decode(errors="replace")[:300]}


class UnityCatalog:
    """Signs in as the identity of the task: client credentials at Keycloak, then the token exchange of UC."""

    def __init__(self, uri: str, token_url: str, client_id: str, client_secret: str) -> None:
        status, identity = _request("POST", token_url, form={"grant_type": "client_credentials", "client_id": client_id,
                                                              "client_secret": client_secret})
        if status != 200:
            raise RuntimeError(f"the identity provider answered {status} to the client {client_id}")
        status, answer = _request("POST", f"{uri}/api/1.0/unity-control/auth/tokens", form={
            "grant_type": TOKEN_EXCHANGE, "subject_token": identity["access_token"], "subject_token_type": ACCESS_TOKEN,
            "requested_token_type": ACCESS_TOKEN})
        if status != 200:
            raise RuntimeError(f"Unity Catalog answered {status} to the token exchange of {client_id}")
        self.base, self.token = f"{uri}/api/2.1/unity-catalog", answer["access_token"]

    def get(self, full_name: str) -> dict | None:
        status, answer = _request("GET", f"{self.base}/tables/{full_name}", self.token)
        if status == 404:
            return None
        if status != 200:
            raise RuntimeError(f"cannot read {full_name}: {status} {answer}")
        return answer

    def create(self, body: dict) -> None:
        status, answer = _request("POST", f"{self.base}/tables", self.token, body=body)
        if status != 200:
            raise RuntimeError(f"cannot register {body['catalog_name']}.{body['schema_name']}.{body['name']}: {status} {answer}")


class DeltaStore:
    def __init__(self, endpoint: str, access_key: str, secret_key: str) -> None:
        self.options = {"AWS_ENDPOINT_URL": endpoint, "AWS_ACCESS_KEY_ID": access_key, "AWS_SECRET_ACCESS_KEY": secret_key,
                        "AWS_REGION": "us-east-1", "conditional_put": "etag",  # never overwrite a commit that exists
                        "AWS_ALLOW_HTTP": str(endpoint.startswith("http://")).lower()}

    def columns(self, location: str) -> list[tuple] | None:
        from deltalake import DeltaTable

        if not DeltaTable.is_deltatable(location, storage_options=self.options):
            return None
        fields = json.loads(DeltaTable(location, storage_options=self.options).schema().to_json())["fields"]
        return [(f["name"], f["type"], f["nullable"]) for f in fields]

    def create(self, table: dict) -> None:
        from deltalake import DeltaTable, Field, Schema
        from deltalake.schema import ArrayType, MapType, PrimitiveType

        def delta_type(spark):
            if isinstance(spark, dict) and spark["type"] == "map":
                return MapType(delta_type(spark["keyType"]), delta_type(spark["valueType"]), value_contains_null=spark["valueContainsNull"])
            if isinstance(spark, dict):
                return ArrayType(delta_type(spark["elementType"]), contains_null=spark["containsNull"])
            return PrimitiveType(spark)

        columns = sorted(table["columns"], key=lambda c: c["position"])
        schema = Schema([Field(c["name"], delta_type(_spark_type(c)), nullable=c["nullable"]) for c in columns])
        partitions = [c["name"] for c in sorted(columns, key=lambda c: c.get("partition_index", 0)) if "partition_index" in c]
        DeltaTable.create(table["location"], schema=schema, partition_by=partitions or None, configuration=table.get("properties") or None,
                          storage_options=self.options)


def main() -> dict:
    env = os.environ
    catalog = UnityCatalog(env["UC_URI"], env["UC_OAUTH_TOKEN_URL"], env["UC_OAUTH_CLIENT_ID"], env["UC_OAUTH_CLIENT_SECRET"])
    delta = DeltaStore(env["AWS_ENDPOINT_URL"], env["AWS_ACCESS_KEY_ID"], env["AWS_SECRET_ACCESS_KEY"])
    result = apply(json.loads(TABLES.read_text()), catalog, delta)
    print(f"created: {result['created']}")
    print(f"already as the contract says: {result['unchanged']}")
    return result
