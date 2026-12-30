"""Generates the table definitions that the DAG `schema_apply` registers, from the data contracts (doc 08 s8.2).

    uv run --with pyyaml python governance/ddl.py            write dags/aml_common/generated/tables.json
    uv run --with pyyaml python governance/ddl.py --check    fail if the committed file is not what the contracts give (CI)

The contract is the only thing people edit. Where a table lives follows from its catalog, schema and name, never from the author,
so that it always matches the MinIO policies.
"""
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CONTRACTS = ROOT / "contracts"
OUTPUT = ROOT / "dags" / "aml_common" / "generated" / "tables.json"

# physicalType of the contract -> (type_name of Unity Catalog, type name of Spark in the JSON schema)
TYPES = {
    "string": ("STRING", "string"), "int": ("INT", "integer"), "bigint": ("LONG", "long"), "double": ("DOUBLE", "double"),
    "boolean": ("BOOLEAN", "boolean"), "date": ("DATE", "date"), "timestamp": ("TIMESTAMP", "timestamp"),
}
DECIMAL = re.compile(r"^decimal\((\d+),\s*(\d+)\)$")
ARRAY = re.compile(r"^array<(\w+)>$")
MAP = re.compile(r"^map<(\w+),(\w+)>$")          # without a space: Unity Catalog and Delta spell it so
SOURCE_CATALOGS = ("aml_amlgentex", "aml_ibm")


class ContractError(ValueError):
    """A contract that cannot be turned into a table."""


def location(catalog: str, schema: str, table: str) -> str:
    if catalog in SOURCE_CATALOGS:
        source = catalog.removeprefix("aml_")
        if schema == "bronze":
            return f"s3://aml-bronze/{table}/{source}"
        return f"s3://aml-lake/{schema}/{table}/{source}"
    if catalog == "aml_labels":
        return f"s3://aml-labels/{table}/{schema}"  # one schema per source
    if catalog == "aml_shared":
        return f"s3://aml-config/{schema}/{table}"
    if catalog == "aml_analysis":
        return f"s3://aml-lake/aml_analysis/{schema}/{table}"
    raise ContractError(f"no storage place is defined for the catalog {catalog!r}")


def _column(position: int, prop: dict) -> dict:
    name, physical = prop["name"], str(prop.get("physicalType", "")).lower()
    decimal = DECIMAL.match(physical)
    array, mapping = ARRAY.match(physical), MAP.match(physical)
    if decimal:
        type_name, spark = "DECIMAL", f"decimal({decimal[1]},{decimal[2]})"
    elif array and array[1] in TYPES:
        type_name, spark = "ARRAY", {"type": "array", "elementType": TYPES[array[1]][1], "containsNull": True}
    elif mapping and mapping[1] in TYPES and mapping[2] in TYPES:
        type_name, spark = "MAP", {"type": "map", "keyType": TYPES[mapping[1]][1], "valueType": TYPES[mapping[2]][1], "valueContainsNull": True}
    elif physical in TYPES:
        type_name, spark = TYPES[physical]
    else:
        raise ContractError(f"column {name}: unknown physicalType {physical!r}")
    nullable = not prop.get("required", False)
    column = {"name": name, "type_name": type_name, "type_text": physical, "position": position, "nullable": nullable,
              "type_json": json.dumps({"name": name, "type": spark, "nullable": nullable, "metadata": {}})}
    if decimal:
        column.update(type_precision=int(decimal[1]), type_scale=int(decimal[2]))
    if prop.get("partitioned"):
        column["partition_index"] = int(prop.get("partitionKeyPosition", 1)) - 1
    if prop.get("description"):
        column["comment"] = prop["description"]
    return column


def tables_of(contract: dict) -> list[dict]:
    """One table definition for each catalog the contract names."""
    properties = {p["property"]: p["value"] for p in contract.get("customProperties", [])}
    catalogs = properties.get("catalogs")
    if not catalogs:
        raise ContractError(f"{contract.get('id')}: customProperties.catalogs is missing")
    schema_name = contract["id"].split(".")[0]
    table_properties = _table_properties(contract, properties)
    tables = []
    for entry in contract["schema"]:
        columns = [_column(i, p) for i, p in enumerate(entry.get("properties", []))]
        names = [c["name"] for c in columns]
        if not columns or len(set(names)) != len(names):
            raise ContractError(f"{contract['id']}: columns are missing or named twice: {names}")
        for catalog in catalogs:
            table = {"catalog": catalog, "schema": schema_name, "name": entry["name"],
                     "comment": contract.get("description", {}).get("purpose", ""),
                     "location": location(catalog, schema_name, entry["name"]), "columns": columns}
            if table_properties:
                table["properties"] = table_properties
            tables.append(table)
    return tables


def _table_properties(contract: dict, properties: dict) -> dict:
    """The Delta settings the empty log of the table starts with (customProperties.tableProperties), such as auto compaction."""
    wanted = properties.get("tableProperties") or {}
    if not isinstance(wanted, dict) or not all(isinstance(k, str) and k.startswith("delta.") and isinstance(v, str) for k, v in wanted.items()):
        raise ContractError(f"{contract.get('id')}: tableProperties must map delta.* settings to text values")
    return dict(wanted)


def generate(contracts: Path = CONTRACTS) -> str:
    import yaml  # only the generator needs it; the DAG reads the JSON

    tables = [t for path in sorted(contracts.rglob("*.odcs.yaml")) for t in tables_of(yaml.safe_load(path.read_text()))]
    names = [f"{t['catalog']}.{t['schema']}.{t['name']}" for t in tables]
    twice = sorted({n for n in names if names.count(n) > 1})
    if twice:
        raise ContractError(f"two contracts define the same table: {twice}")
    return json.dumps(sorted(tables, key=lambda t: (t["catalog"], t["schema"], t["name"])), indent=1) + "\n"


def main(argv: list[str]) -> int:
    content = generate()
    if "--check" in argv:
        if not OUTPUT.is_file() or OUTPUT.read_text() != content:
            sys.stderr.write(f"{OUTPUT.relative_to(ROOT)} is not what the contracts give: run governance/ddl.py and commit it\n")
            return 1
        return 0
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT.write_text(content)
    sys.stdout.write(f"wrote {OUTPUT.relative_to(ROOT)}: {content.count(chr(34) + 'location')} tables\n")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
