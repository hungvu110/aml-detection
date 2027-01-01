"""What the DAGs need to know about the landing zone (doc 08 s2.2, s2.3). No Airflow import; boto3 only when a check runs."""
import os

BUCKET = "aml-landing"
MANIFEST = "_manifest.json"

# First and last business_date that the replayer dropped for each IBM variant (docs/eng/10-handoff-spark-ingestion-en.md, section 5).
IBM_VARIANTS = {
    "HI-Small": ("2022-09-01", "2022-09-18"),
    "HI-Large": ("2022-08-01", "2023-01-12"),
    "LI-Large": ("2022-08-01", "2023-01-12"),
}


# The last day on which the large variants of IBM have their ordinary traffic (both are 97 days long). The few transactions of the days after it
# only finish what had begun, so an alert there says little about a rule.
IBM_LAST_FULL_DAY = "2022-11-05"

# First and last business_date of amlgentex/tx_log: one file set for each day of 2025.
AMLGENTEX_TX_LOG_DAYS = ("2025-01-01", "2025-12-31")


# The static sets: one file each, dropped with the first day of their source (doc 03): (source, dataset, business_date, variant).
_STATIC_NAMES = {"amlgentex": ("accounts", "alert_models", "normal_models", "customer_name_seed", "run_config"), "ibm": ("accounts", "patterns", "entity_name_seed")}
STATIC_DATASETS = [("amlgentex", name, AMLGENTEX_TX_LOG_DAYS[0], None) for name in _STATIC_NAMES["amlgentex"]] + [
    ("ibm", name, first_day, variant) for variant, (first_day, _) in IBM_VARIANTS.items() for name in _STATIC_NAMES["ibm"]]


def static_job_name(source: str, dataset: str, variant: str | None) -> str:
    """The name of the SparkApplication without its date: `bronze-static-ibm-accounts-hi-small`."""
    return "-".join(["bronze-static", source, dataset.replace("_", "-")] + ([variant.lower()] if variant else []))


def static_run_id(task_id: str) -> str:
    """The run id of a static load: the DAG run and the task. The quality results are replaced by table, day and run id, and two variants of
    IBM are dropped on the same day, so the DAG run alone would let the second erase the results of the first."""
    return "{{ run_id }}:" + task_id


def daily_run_id(variant: str | None) -> str:
    """The run id of a daily load. The DAG runs of the three variants of IBM have the same name for the same day (`scheduled__<day>`), so the
    variant is added, for the same reason as above."""
    return "{{ run_id }}" + (f":load_{dag_suffix(variant)}" if variant else "")


def static_task_id(source: str, dataset: str, variant: str | None) -> str:
    return "_".join([source, dataset] + ([variant.lower().replace("-", "_")] if variant else []))


def dag_suffix(variant: str) -> str:
    return variant.lower().replace("-", "_")


def day_prefix(source: str, dataset: str, business_date: str, variant: str | None = None) -> str:
    middle = f"/variant={variant}" if variant else ""
    return f"{source}/{dataset}{middle}/business_date={business_date}/"


def _s3():
    import boto3  # in the Airflow image; the key and the endpoint come from the environment of the task pod

    return boto3.client("s3", endpoint_url=os.environ["AWS_ENDPOINT_URL"])


def manifest_ready(prefix: str, *, bucket: str = BUCKET, client=None) -> bool:
    """True once the day folder, or a `drop_id=*` folder under it, holds a manifest. The replayer writes it last, so its presence means
    the drop is finished. A day that is dropped again keeps its old manifest until the new one arrives; the job takes the newest."""
    client = client or _s3()
    token = None
    while True:
        args = {"Bucket": bucket, "Prefix": prefix, **({"ContinuationToken": token} if token else {})}
        page = client.list_objects_v2(**args)
        if any(o["Key"].endswith("/" + MANIFEST) for o in page.get("Contents", [])):
            return True
        if not page.get("IsTruncated"):
            return False
        token = page["NextContinuationToken"]


class DayNotDropped(Exception):
    """No file of the day was ever dropped, although later days were: a day of the source with no transactions."""


def _dataset_prefix(source: str, dataset: str, variant: str | None) -> str:
    return day_prefix(source, dataset, "", variant).rsplit("business_date=", 1)[0]


def _list_days(client, bucket: str, dataset_prefix: str) -> list[str]:
    """The business dates that have a folder under the dataset (`business_date=YYYY-MM-DD/`)."""
    days, token = [], None
    while True:
        args = {"Bucket": bucket, "Prefix": dataset_prefix + "business_date=", "Delimiter": "/", **({"ContinuationToken": token} if token else {})}
        page = client.list_objects_v2(**args)
        days += [p["Prefix"].rstrip("/").rsplit("=", 1)[1] for p in page.get("CommonPrefixes", [])]
        if not page.get("IsTruncated"):
            return sorted(days)
        token = page["NextContinuationToken"]


def _has_any_object(client, bucket: str, prefix: str) -> bool:
    return bool(client.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1).get("Contents"))


def day_ready(source: str, dataset: str, business_date: str, variant: str | None = None, *, bucket: str = BUCKET, client=None) -> bool:
    """True when the manifest of the day is there. False while the drop is not finished or not started.

    Raises DayNotDropped when nothing at all was dropped for the day and a later day was: waiting would never end (the sensor would hold the
    whole DAG, one run at a time, until its timeout). A day that has files but no manifest is never a gap: that drop is unfinished, and
    skipping it would hide missing data.
    """
    client = client or _s3()
    prefix = day_prefix(source, dataset, business_date, variant)
    if manifest_ready(prefix, bucket=bucket, client=client):
        return True
    if _has_any_object(client, bucket, prefix):
        return False
    later = [d for d in _list_days(client, bucket, _dataset_prefix(source, dataset, variant)) if d > business_date]
    if later:
        raise DayNotDropped(f"no file was dropped for business_date={business_date} of {source}/{dataset}"
                            f"{f' variant={variant}' if variant else ''}, and later days exist (next: {later[0]}): the day has no data, it is skipped")
    return False
