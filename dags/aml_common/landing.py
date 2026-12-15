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


# First and last business_date of amlgentex/tx_log: one file set for each day of 2025.
AMLGENTEX_TX_LOG_DAYS = ("2025-01-01", "2025-12-31")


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
