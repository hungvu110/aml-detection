from pathlib import Path

import pytest
import yaml

from aml_ingestion import datasets

CONTRACTS = Path(__file__).resolve().parents[2] / "contracts" / "bronze"
LOADING = ["source_file", "run_id", "loaded_at", "ingest_date"]


def contract_columns(path):
    schema = yaml.safe_load((CONTRACTS / path).read_text())["schema"][0]
    return [(p["name"], p["physicalType"]) for p in schema["properties"]]


def test_trans_columns_equal_the_contract_in_name_and_order():
    contract = contract_columns("trans.ibm.odcs.yaml")
    mapped = [c.table for c in datasets.IBM_TRANS.columns] + LOADING
    assert [name for name, _ in contract] == mapped


def test_trans_types_agree_with_the_contract():
    contract = dict(contract_columns("trans.ibm.odcs.yaml"))
    for c in datasets.IBM_TRANS.columns:
        stored = c.stored_as or c.type
        got = "timestamp" if "timestamp" in stored.simpleString() else "int" if stored.simpleString() == "int" else stored.simpleString()
        assert got == contract[c.table], c.table


def test_landing_path_and_partition_condition_of_a_variant_dataset():
    d = datasets.IBM_TRANS
    assert d.landing_path("2022-09-01", "HI-Small") == "s3a://aml-landing/ibm/trans/variant=HI-Small/business_date=2022-09-01"
    assert d.replace_where("2022-09-01", "HI-Small") == "ingest_date = DATE'2022-09-01' AND variant = 'HI-Small'"


def test_an_unknown_dataset_is_refused():
    with pytest.raises(ValueError, match="no landing to bronze mapping"):
        datasets.get("ibm", "nope")


def test_tx_log_columns_equal_the_contract_in_name_and_order():
    contract = contract_columns("tx_log.amlgentex.odcs.yaml")
    assert [name for name, _ in contract] == [c.table for c in datasets.TX_LOG.columns] + LOADING


def test_tx_log_types_agree_with_the_contract():
    contract = dict(contract_columns("tx_log.amlgentex.odcs.yaml"))
    for c in datasets.TX_LOG.columns:
        stored = (c.stored_as or c.type).simpleString()
        assert stored == {"int": "int", "double": "double", "string": "string"}[contract[c.table]], c.table


def test_tx_log_has_no_date_column_and_no_variant_and_ignores_the_shard_column():
    d = datasets.TX_LOG
    assert d.date_column is None and not d.has_variant
    assert [c.file for c in d.ignored] == ["shard"]
    names = d.file_schema.fieldNames()
    assert "business_date" not in names and "shard" in names and "shard_id" in names
    assert d.landing_path("2025-01-01", None) == "s3a://aml-landing/amlgentex/tx_log/business_date=2025-01-01"
    assert d.replace_where("2025-01-01", None) == "ingest_date = DATE'2025-01-01'"
    assert d.table == "aml_amlgentex.bronze.tx_log"
    assert datasets.get("amlgentex", "tx_log") is d
