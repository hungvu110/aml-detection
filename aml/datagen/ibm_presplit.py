"""B6: split IBM AMLworld data by day into staging (stream with DuckDB, never load a file into RAM)."""
from __future__ import annotations

import json
import re
import shutil
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from aml.datagen.config import Config

TRANS_COLUMNS = [
    "Timestamp", "From Bank", "from_account_raw", "To Bank", "to_account_raw",
    "Amount Received", "Receiving Currency", "Amount Paid", "Payment Currency", "Payment Format", "Is Laundering",
]
TRANS_TYPES = {
    "Timestamp": "VARCHAR", "From Bank": "VARCHAR", "from_account_raw": "VARCHAR", "To Bank": "VARCHAR",
    "to_account_raw": "VARCHAR", "Amount Received": "DOUBLE", "Receiving Currency": "VARCHAR",
    "Amount Paid": "DOUBLE", "Payment Currency": "VARCHAR", "Payment Format": "VARCHAR", "Is Laundering": "TINYINT",
}
ACCOUNT_TYPES = {"Bank Name": "VARCHAR", "Bank ID": "BIGINT", "Account Number": "VARCHAR",
                 "Entity ID": "VARCHAR", "Entity Name": "VARCHAR"}
TS_FORMAT = "%Y/%m/%d %H:%M"
_BEGIN = re.compile(r"^BEGIN LAUNDERING ATTEMPT - (?P<type>[A-Z\-]+)(?::\s*(?P<detail>.*))?$")


def variant_files(cfg: Config, variant: str) -> dict[str, Path]:
    sub = cfg.ibm_variants[variant]
    base = cfg.ibm_raw_dir / sub
    return {"trans": base / f"{variant}_Trans.csv", "patterns": base / f"{variant}_Patterns.txt",
            "accounts": base / f"{variant}_accounts.csv"}


def _q(path: Path) -> str:
    return "'" + str(path).replace("'", "''") + "'"


def _connect(cfg: Config, memory_gb: int = 8, threads: int = 8) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    tmp = cfg.work("_duckdb_tmp")
    tmp.mkdir(parents=True, exist_ok=True)
    con.execute(f"SET temp_directory={_q(tmp)}")
    con.execute(f"SET memory_limit='{memory_gb}GB'")
    con.execute(f"SET threads={threads}")
    return con


def _trans_select(src: Path, variant: str, limit: int | None) -> str:
    types = ", ".join(f"'{c}': '{t}'" for c, t in TRANS_TYPES.items())
    names = ", ".join(f"'{c}'" for c in TRANS_COLUMNS)
    lim = f" LIMIT {int(limit)}" if limit else ""
    return (
        f"SELECT '{variant}' AS variant, strptime(\"Timestamp\", '{TS_FORMAT}') AS \"Timestamp\", "
        f"\"From Bank\", from_account_raw, \"To Bank\", to_account_raw, \"Amount Received\", \"Receiving Currency\", "
        f"\"Amount Paid\", \"Payment Currency\", \"Payment Format\", \"Is Laundering\", "
        f"CAST(strptime(\"Timestamp\", '{TS_FORMAT}') AS DATE) AS business_date "
        f"FROM read_csv({_q(src)}, header=true, names=[{names}], types={{{types}}}){lim}"
    )


def split_trans(cfg: Config, variant: str, limit: int | None = None) -> dict:
    """Write work_dir/ibm/<variant>/trans/business_date=D/part-00000.parquet and return a report."""
    src = variant_files(cfg, variant)["trans"]
    out = cfg.work("ibm", variant, "trans")
    tmp = cfg.work("ibm", variant, "_trans_tmp")
    for d in (out, tmp):
        shutil.rmtree(d, ignore_errors=True)
    tmp.mkdir(parents=True)
    con = _connect(cfg)
    con.execute(f"COPY ({_trans_select(src, variant, limit)}) TO {_q(tmp)} "
                "(FORMAT parquet, PARTITION_BY (business_date), FILENAME_PATTERN 'stage-{i}')")
    days: dict[str, int] = {}
    for part in sorted(tmp.glob("business_date=*")):
        dest = out / part.name
        dest.mkdir(parents=True)
        # a total order makes the file independent of thread scheduling during stage 1
        con.execute(f"COPY (SELECT * FROM read_parquet({_q(part / '*.parquet')}) ORDER BY ALL) "
                    f"TO {_q(dest / 'part-00000.parquet')} (FORMAT parquet)")
        days[part.name.split("=", 1)[1]] = pq.ParquetFile(dest / "part-00000.parquet").metadata.num_rows
    shutil.rmtree(tmp)
    expected = con.execute(f"SELECT count(*) FROM ({_trans_select(src, variant, limit)})").fetchone()[0]
    report = {"variant": variant, "source_rows": expected, "partition_rows": sum(days.values()),
              "n_days": len(days), "days": days}
    (cfg.work("ibm", variant) / "presplit_report.json").write_text(json.dumps(report, indent=1) + "\n")
    if report["source_rows"] != report["partition_rows"]:
        raise RuntimeError(f"{variant}: partitions hold {report['partition_rows']} rows, source {expected}")
    return report


def convert_accounts(cfg: Config, variant: str) -> Path:
    src = variant_files(cfg, variant)["accounts"]
    dest = cfg.work("ibm", variant, "accounts.parquet")
    dest.parent.mkdir(parents=True, exist_ok=True)
    types = ", ".join(f"'{c}': '{t}'" for c, t in ACCOUNT_TYPES.items())
    con = _connect(cfg)
    con.execute(f"COPY (SELECT '{variant}' AS variant, * FROM read_csv({_q(src)}, header=true, types={{{types}}})) "
                f"TO {_q(dest)} (FORMAT parquet)")
    return dest


PATTERN_SCHEMA = pa.schema([
    ("variant", pa.string()), ("attempt_id", pa.int32()), ("pattern_type", pa.string()),
    ("pattern_detail", pa.string()), ("row_number", pa.int32()),
    ("Timestamp", pa.timestamp("us")), ("From Bank", pa.string()), ("from_account_raw", pa.string()),
    ("To Bank", pa.string()), ("to_account_raw", pa.string()), ("Amount Received", pa.float64()),
    ("Receiving Currency", pa.string()), ("Amount Paid", pa.float64()), ("Payment Currency", pa.string()),
    ("Payment Format", pa.string()), ("Is Laundering", pa.int8()),
])


def parse_patterns(path: Path, variant: str) -> tuple[pa.Table, dict]:
    """Patterns.txt: BEGIN/END blocks around Trans-format lines. One row per transaction line.

    Some distributed files are cut off at a fixed size (HI-Large_Patterns.txt is exactly 4 MiB). A block that has no
    END marker at the end of the file is dropped as a whole and reported; anything else malformed raises."""
    import datetime as dt

    lines = [ln.strip() for ln in path.read_text(encoding="utf-8").splitlines() if ln.strip()]
    rows: list[dict] = []
    attempt = -1
    ptype = detail = None
    row_no = 0
    block_start = 0
    dropped = None
    for i, line in enumerate(lines):
        m = _BEGIN.match(line)
        if m:
            attempt += 1
            ptype, detail, row_no, block_start = m["type"], (m["detail"] or "").strip() or None, 0, len(rows)
            continue
        if line.startswith("END LAUNDERING ATTEMPT"):
            ptype = None
            continue
        if ptype is None:
            raise ValueError(f"{path}: transaction line outside a BEGIN/END block: {line[:60]}")
        f = line.split(",")
        if len(f) != 11:
            if i == len(lines) - 1:  # the cut-off last line
                continue
            raise ValueError(f"{path}: expected 11 fields, got {len(f)}: {line[:60]}")
        row_no += 1
        rows.append({
            "variant": variant, "attempt_id": attempt, "pattern_type": ptype, "pattern_detail": detail,
            "row_number": row_no, "Timestamp": dt.datetime.strptime(f[0], TS_FORMAT), "From Bank": f[1],
            "from_account_raw": f[2], "To Bank": f[3], "to_account_raw": f[4], "Amount Received": float(f[5]),
            "Receiving Currency": f[6], "Amount Paid": float(f[7]), "Payment Currency": f[8],
            "Payment Format": f[9], "Is Laundering": int(f[10]),
        })
    if ptype is not None:  # file ended inside a block
        dropped = {"attempt_id": attempt, "pattern_type": ptype, "rows_dropped": len(rows) - block_start}
        del rows[block_start:]
    report = {"variant": variant, "attempts": attempt + (0 if dropped else 1), "rows": len(rows),
              "truncated_block_dropped": dropped}
    return pa.Table.from_pylist(rows, schema=PATTERN_SCHEMA), report


def convert_patterns(cfg: Config, variant: str) -> Path:
    dest = cfg.work("ibm", variant, "patterns.parquet")
    dest.parent.mkdir(parents=True, exist_ok=True)
    table, report = parse_patterns(variant_files(cfg, variant)["patterns"], variant)
    pq.write_table(table, dest)
    (dest.parent / "patterns_report.json").write_text(json.dumps(report, indent=1) + "\n")
    return dest


def presplit(cfg: Config, variant: str, limit: int | None = None) -> dict:
    if variant not in cfg.ibm_variants:
        raise ValueError(f"{variant} is not in ibm.variants; only configured variants are processed")
    report = split_trans(cfg, variant, limit)
    convert_accounts(cfg, variant)
    convert_patterns(cfg, variant)
    return report
