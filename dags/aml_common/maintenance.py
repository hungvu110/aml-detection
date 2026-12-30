"""The tables that the weekly maintenance visits (doc 08 s3.4): every table of the data contracts, except gold. No Airflow import.

The maintenance runs as svc-pipeline, which has no right on gold (doc 06 s4.2); its tables are small and compact themselves after a write."""
import json
from pathlib import Path

GENERATED = Path(__file__).parent / "generated" / "tables.json"


def _tables() -> list[dict]:
    return [table for table in json.loads(GENERATED.read_text()) if table["schema"] != "gold"]


def catalogs(tables: list[dict] | None = None) -> list[str]:
    return sorted({t["catalog"] for t in (_tables() if tables is None else tables)})


def tables_of(catalog: str, tables: list[dict] | None = None) -> list[str]:
    return sorted(f"{t['catalog']}.{t['schema']}.{t['name']}" for t in (_tables() if tables is None else tables) if t["catalog"] == catalog)
