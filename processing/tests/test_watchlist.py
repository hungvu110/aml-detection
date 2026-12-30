"""OpenSanctions to the watchlist: the parser on hand-made lines, and the job on a landing folder."""
import datetime as dt
import hashlib
import json

import pytest

from aml_processing import watchlist as W, watchlist_job as J


def line(id_="e1", schema="Person", caption="José Ñandú", names=(), aliases=(), topics=("sanction",), **more):
    return {"id": id_, "caption": caption, "schema": schema, "target": True, "datasets": ["x"],
            "properties": {"name": list(names), "alias": list(aliases), "topics": list(topics), **more}}


LINES = [
    line(names=["José Ñandú", "Хосе"], aliases=["Pepe Nandu", "NANDU, Jose"], country=["ve", "es"]),       # the last alias is the same name in another order
    line("e2", "Company", "Global Trade Holding", topics=["sanction.linked", "corp.public"]),
    line("e3", caption="Мария Иванова", names=["Мария Иванова", "Maria Ivanova"], topics=["role.pep"]),      # its main name is in another script
    line("no-latin", caption="Мария", names=["Мария"]), line("other-topic", topics=["crime"]), line("no-topic", topics=[]), line("a-ship", "Vessel"),
]


def found(spark, tmp_path):
    path = tmp_path / "entities.ftm.json"
    path.write_text("\n".join(json.dumps(x, ensure_ascii=False) for x in LINES) + "\n")
    return {r["entity_id"]: r for r in W.entities(spark.read.schema(W.LINE).json(str(path))).collect()}


def test_only_listed_people_and_organisations_with_a_name_to_compare(spark, tmp_path):
    rows = found(spark, tmp_path)
    assert {k: r["entity_type"] for k, r in rows.items()} == {"e1": "PERSON", "e2": "ORGANISATION", "e3": "PERSON"}
    e1 = rows["e1"]
    assert (e1["name"], e1["name_norm"]) == ("José Ñandú", "jose nandu")
    assert (e1["aliases"], e1["aliases_norm"]) == (["Pepe Nandu"], ["nandu pepe"])
    assert (e1["countries"], e1["topics"]) == (["es", "ve"], ["sanction"])
    assert (rows["e3"]["name"], rows["e3"]["name_norm"]) == ("Maria Ivanova", "ivanova maria")


def landing(tmp_path, sha=None, rows=None):
    folder = tmp_path / "business_date=2025-01-01"
    folder.mkdir()
    data = "\n".join(json.dumps(x) for x in (rows or LINES)).encode()
    (folder / "entities.ftm.json").write_bytes(data)
    (folder / "_manifest.json").write_text(json.dumps({"dropped_at": "2026-12-12T08:58:33Z", "snapshot_date": "2026-12-10", "files": [
        {"path": "entities.ftm.json", "rows": None, "sha256": sha or hashlib.sha256(data).hexdigest()}]}))
    return str(tmp_path) + "/business_date={day}"


def run_job(spark, where, day="2025-01-01"):
    written, recorded = {}, []
    code = J.run(spark, day, "run-1", landing=where, write=lambda df, table, snapshot: written.__setitem__((table, snapshot), df.collect()), record=recorded.append)
    return code, written, recorded


def test_the_job_writes_the_snapshot_that_the_manifest_names(spark, tmp_path, monkeypatch):
    checks = J.contract_rules.checks_of
    monkeypatch.setattr(J.contract_rules, "checks_of", lambda contract: [c for c in checks(contract) if c.rule_id != "enough_entities"])       # three rows here
    code, written, [results] = run_job(spark, landing(tmp_path))
    assert code == 0
    [((table, snapshot), rows)] = written.items()
    assert (table, snapshot, len(rows)) == (J.TABLE, "2026-12-10", 3)
    assert {r["snapshot_date"] for r in rows} == {dt.date(2026, 12, 10)}
    assert all(row[-2] is True for row in results)


def test_a_list_that_is_far_too_short_is_not_written(spark, tmp_path):
    code, written, [results] = run_job(spark, landing(tmp_path))
    assert code == 1 and written == {} and any(row[3] == "enough_entities" and row[10] is False for row in results)


def test_a_file_that_is_not_the_one_of_the_manifest_stops_the_job(spark, tmp_path):
    with pytest.raises(SystemExit, match="not the file of its manifest"):
        run_job(spark, landing(tmp_path, sha="0" * 64))
    with pytest.raises(SystemExit, match="no manifest"):
        run_job(spark, str(tmp_path) + "/business_date={day}", day="2025-01-02")
