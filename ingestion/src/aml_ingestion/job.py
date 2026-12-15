"""Landing to bronze for one day of one dataset (doc 08 s2.3).

    landing_to_bronze.py <source> <dataset> <business_date> --run-id <id> [--variant V]

Reads exactly the files that the newest manifest of the day lists, with the schema declared in `datasets.py`; opens the bronze gate
(schema, row counts, sha256, dates); and only then replaces the partition(s) of that day in the bronze table. Re-running a day gives the
same table. Run as the identity svc-pipeline (the DAG and `dags/aml_common/spark_app.py` see to that).
"""
import argparse
import json
import sys
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F

from aml_ingestion import datasets, manifest as gate
from aml_ingestion.transform import check_file_schema, file_stats, to_bronze, with_source_file

MANIFEST = "_manifest.json"


def _fs(spark, uri):
    path = spark._jvm.org.apache.hadoop.fs.Path(uri)
    return path, path.getFileSystem(spark._jsc.hadoopConfiguration())


def find_manifests(spark, day_uri: str) -> list[tuple[str, dict]]:
    """[(folder, manifest)]: the day folder itself and every `drop_id=*` folder under it that holds a finished drop."""
    folder, fs = _fs(spark, day_uri)
    if not fs.exists(folder):
        return []
    candidates = [folder] + [s.getPath() for s in fs.listStatus(folder) if s.isDirectory() and s.getPath().getName().startswith("drop_id=")]
    found = []
    for candidate in candidates:
        file = spark._jvm.org.apache.hadoop.fs.Path(candidate, MANIFEST)
        if fs.exists(file):
            stream = fs.open(file)  # not spark.read.text: Spark hides files that start with an underscore
            try:
                found.append((candidate.toString(), json.loads(bytes(spark._jvm.org.apache.hadoop.io.IOUtils.readFullyToByteArray(stream)))))
            finally:
                stream.close()
    return found


def sha256_of(spark, uri: str) -> str:
    """Hashed inside the JVM, so a large file never passes through Python."""
    jvm = spark._jvm
    path, fs = _fs(spark, uri)
    digest = jvm.java.security.MessageDigest.getInstance("SHA-256")
    with_digest = jvm.java.security.DigestInputStream(fs.open(path), digest)
    try:
        jvm.org.apache.hadoop.io.IOUtils.copyBytes(with_digest, jvm.java.io.OutputStream.nullOutputStream(), 1 << 16, False)
    finally:
        with_digest.close()
    return "".join(f"{b & 0xFF:02x}" for b in digest.digest())


def write_delta(bronze, dataset: datasets.Dataset, business_date: str, variant: str | None) -> None:
    """Replace the partition(s) of the day (an overwrite by condition). It never creates, drops or replaces the table:
    `saveAsTable(mode="overwrite")` would replace it, which Unity Catalog refuses to this identity and which is wrong anyway."""
    bronze.writeTo(dataset.table).overwrite(F.expr(dataset.replace_where(business_date, variant)))


def run(spark, dataset: datasets.Dataset, business_date: str, variant: str | None, run_id: str, write=write_delta) -> int:
    if dataset.has_variant != (variant is not None):
        raise SystemExit(f"{dataset.source}/{dataset.name} {'needs' if dataset.has_variant else 'does not take'} --variant")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    day_uri = dataset.landing_path(business_date, variant)
    folder, chosen = max(find_manifests(spark, day_uri), key=lambda f: f[1]["dropped_at"], default=(None, None))
    chosen = gate.pick_manifest([chosen] if chosen else [])
    uris = [f"{folder}/{entry['path']}" for entry in chosen["files"]]

    check_file_schema(spark.read.parquet(*uris).schema, dataset)
    df = with_source_file(spark.read.schema(dataset.file_schema).parquet(*uris))
    stats = file_stats(df, business_date)
    facts = {}
    for entry, uri in zip(chosen["files"], uris):
        rows, bad = next((v for k, v in stats.items() if k.endswith(f"/{entry['path']}")), (0, 0))
        facts[entry["path"]] = gate.FileFacts(rows=rows, sha256=sha256_of(spark, uri), bad_dates=bad)
    problems = gate.verify(chosen, facts, source=dataset.source, dataset=dataset.name, business_date=business_date, variant=variant)
    if problems:
        print("bronze gate closed, nothing written:\n  " + "\n  ".join(problems), file=sys.stderr)
        return 1

    bronze = to_bronze(df, dataset, business_date=business_date, run_id=run_id, loaded_at=datetime.now(timezone.utc).replace(tzinfo=None))
    write(bronze, dataset, business_date, variant)
    print(f"loaded {sum(f.rows for f in facts.values())} rows of {day_uri} (drop {chosen['drop_id']}) into {dataset.table}")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("source")
    parser.add_argument("dataset")
    parser.add_argument("business_date")
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--variant")
    args = parser.parse_args(argv)
    spark = SparkSession.builder.getOrCreate()
    try:
        return run(spark, datasets.get(args.source, args.dataset), args.business_date, args.variant, args.run_id)
    finally:
        spark.stop()
