"""Smoke job: the driver signs in to Unity Catalog by itself and lists the schemas of one catalog (dags/spark_smoke.py)."""
import sys

from pyspark.sql import SparkSession

catalog = sys.argv[1]
spark = SparkSession.builder.getOrCreate()
schemas = sorted(row[0] for row in spark.sql(f"SHOW SCHEMAS IN {catalog}").collect())
print(f"schemas of {catalog} that this identity can use: {schemas}")
spark.stop()
sys.exit(0 if schemas else 1)
