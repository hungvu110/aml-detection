"""The tables that the weekly maintenance visits (doc 08 s3.4): every table of the data contracts. No Airflow import."""
import json
from pathlib import Path

GENERATED = Path(__file__).parent / "generated" / "tables.json"


def _tables() -> list[dict]:
    return json.loads(GENERATED.read_text())


def catalogs(tables: list[dict] | None = None) -> list[str]:
    return sorted({t["catalog"] for t in (_tables() if tables is None else tables)})


def tables_of(catalog: str, tables: list[dict] | None = None) -> list[str]:
    return sorted(f"{t['catalog']}.{t['schema']}.{t['name']}" for t in (_tables() if tables is None else tables) if t["catalog"] == catalog)
