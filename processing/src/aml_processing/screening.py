"""UC2 (doc 02): the names of the accounts against the sanctions and PEP list. Plain functions; nothing here reads or writes a table.

Every name is compared with every name and alias of the list, without blocking: 11 500 names against 1.1 million take about 4 minutes of one core (measured on
30 Dec 2026), and a block key would lose the names whose first letters are the ones that differ. `MAX_NAMES` says when that stops being true.
"""
import math
import os
from collections.abc import Iterable
from dataclasses import dataclass

import yaml
from aml_common.names import normalize_name
from pyspark.sql import DataFrame, Window, functions as F

from aml_processing.silver_transaction import reference_dir

NAME_COLUMN = {"amlgentex": "customer_name", "ibm": "entity_name"}
PLACEHOLDER = r" #\d+$"             # "Corporation #82502": IBM gives most entities a number and no name, so there is nothing to screen
MAX_NAMES = 100_000                 # distinct names; above it the comparison needs blocking
CHUNK, SLICE = 1_000, 10_000        # names of the list, and of the customers, compared at once: a matrix of 80 MB in each Python worker
FOUND = "array<struct<customer_norm: string, entity_id: string, name_matched: string, score: double>>"


class ScreeningError(ValueError):
    """reference/screening.yaml cannot be used."""


@dataclass(frozen=True)
class Thresholds:
    version: str
    match_score: float
    review_score: float
    max_reviews_per_account: int


def load_thresholds(path: str | None = None) -> Thresholds:
    with open(path or os.path.join(reference_dir(), "screening.yaml")) as handle:
        said = yaml.safe_load(handle)
    if set(said) != set(Thresholds.__dataclass_fields__):
        raise ScreeningError(f"screening.yaml must have exactly {sorted(Thresholds.__dataclass_fields__)}")
    found = Thresholds(str(said["version"]), float(said["match_score"]), float(said["review_score"]), int(said["max_reviews_per_account"]))
    if not 0 < found.review_score <= found.match_score <= 1 or found.max_reviews_per_account < 1:
        raise ScreeningError("0 < review_score <= match_score <= 1, and at least one review for an account")
    return found


def customers(account_ext: DataFrame, source: str) -> DataFrame:
    """account_key, customer_norm: the accounts with a name to screen. The name itself goes no further."""
    name = F.col(NAME_COLUMN[source])
    norm = F.udf(normalize_name, "string")
    return account_ext.where(name.isNotNull() & ~name.rlike(PLACEHOLDER)).select("account_key", norm(name).alias("customer_norm")).where(F.col("customer_norm") != "")


def list_names(watchlist: DataFrame) -> DataFrame:
    """entity_id, name, name_norm: one row for each name and alias."""
    none = F.array().cast("array<string>")
    both = watchlist.select("entity_id", F.concat(F.array("name"), F.coalesce("aliases", none)).alias("names"),
                            F.concat(F.array("name_norm"), F.coalesce("aliases_norm", none)).alias("norms"))
    return both.select("entity_id", F.explode(F.arrays_zip("names", "norms")).alias("one")).select(
        "entity_id", F.col("one.names").alias("name"), F.col("one.norms").alias("name_norm"))


def compare(customer_norms: list[str], chunk: Iterable, least: float) -> list[tuple]:
    """(customer_norm, entity_id, name_matched, score) of every pair with at least `least`. Same score as aml_common.names.norm_score, many at once."""
    import numpy as np
    from rapidfuzz import process
    from rapidfuzz.distance import JaroWinkler

    rows, found = list(chunk), []
    listed = [r["name_norm"] for r in rows]
    for start in range(0, len(customer_norms) if rows else 0, SLICE):
        some = customer_norms[start:start + SLICE]
        scores = process.cdist(some, listed, scorer=JaroWinkler.normalized_similarity, score_cutoff=least, dtype=np.float64)
        found += [(some[i], rows[j]["entity_id"], rows[j]["name"], float(scores[i, j])) for i, j in np.argwhere(scores >= least)]
    return found


def matches(names: DataFrame, customer_norms: list[str], least: float) -> DataFrame:
    """customer_norm, entity_id, name_matched, score. The list is cut in chunks that each worker compares with all customer names."""
    spark = names.sparkSession
    shared = spark.sparkContext.broadcast(sorted(customer_norms))
    chunks = max(1, math.ceil(names.count() / CHUNK))
    found = F.udf(lambda chunk: compare(shared.value, chunk, least), FOUND).asNondeterministic()        # or Spark may run it twice, to filter before the explode
    grouped = names.groupBy(F.pmod(F.xxhash64("entity_id", "name_norm"), F.lit(chunks)).alias("chunk")).agg(F.collect_list(F.struct("entity_id", "name", "name_norm")).alias("names"))
    return grouped.select(F.explode(found("names")).alias("one")).select("one.*")


def hits(accounts: DataFrame, found: DataFrame, thresholds: Thresholds) -> DataFrame:
    """The hits of each account: account_key, entity_id, name_matched, match_score, match_class, hit_rank, n_candidates. Every MATCH is kept: people share names,
    and the one under sanctions may be any of them. Of the REVIEWs only the closest are. An entity counts once, by its closest name. Equal scores are put in
    order by the entity, so the same data gives the same hits."""
    found = found.withColumn("score", F.round("score", 4)).where(F.col("score") >= thresholds.review_score)       # rounded once: what is shown is what decides
    is_match = F.col("score") >= thresholds.match_score
    closest = Window.partitionBy("customer_norm", "entity_id").orderBy(F.desc("score"), "name_matched")
    entities = found.withColumn("_n", F.row_number().over(closest)).where(F.col("_n") == 1).drop("_n")
    name = Window.partitionBy("customer_norm")
    ranked = (entities.withColumn("hit_rank", F.row_number().over(name.orderBy(F.desc("score"), "entity_id")))
              .withColumn("n_candidates", F.count("*").over(name).cast("int")).withColumn("_matches", F.count(F.when(is_match, 1)).over(name))
              .where(F.col("hit_rank") <= F.col("_matches") + thresholds.max_reviews_per_account))
    return accounts.join(ranked, "customer_norm").select(
        "account_key", "entity_id", "name_matched", F.col("score").alias("match_score"),
        F.when(is_match, "MATCH").otherwise("REVIEW").alias("match_class"), "hit_rank", "n_candidates")
