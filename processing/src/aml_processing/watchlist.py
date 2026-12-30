"""OpenSanctions to `aml_shared.reference.watchlist_entity` (UC2, doc 03): the people and organisations under sanctions or politically exposed, with their
names ready to compare. Plain functions; nothing here reads or writes a table.

The names are normalised by the one function of the project (`aml_common.names`), which the generator of the test names used too (doc 09, rule 4).
"""
from aml_common.names import normalize_name
from pyspark.sql import DataFrame, functions as F

# one line of entities.ftm.json (FollowTheMoney); every other field is left out
LINE = "id string, caption string, schema string, properties struct<name: array<string>, alias: array<string>, topics: array<string>, country: array<string>>"
PERSON = ("Person",)
ORGANISATION = ("Organization", "Company", "LegalEntity")
NAMES = "struct<name: string, name_norm: string, aliases: array<string>, aliases_norm: array<string>>"


def comparable_names(caption: str | None, names: list[str] | None, aliases: list[str] | None) -> tuple | None:
    """(name, name_norm, aliases, aliases_norm), the two lists in step. A name in another script has nothing to compare (normalising leaves no letter)
    and is dropped, and so is a name that normalises to one already there. None when no name is left."""
    seen: dict[str, str] = {}
    for name in [caption, *(names or []), *sorted(aliases or [])]:
        norm = normalize_name(name or "")
        if norm:
            seen.setdefault(norm, name)
    if not seen:
        return None
    (name_norm, name), *others = seen.items()
    return name, name_norm, [n for _, n in others], [n for n, _ in others]


def entities(lines: DataFrame) -> DataFrame:
    """entity_id, entity_type (PERSON, ORGANISATION), name, name_norm, aliases, aliases_norm, countries, topics. Only what is under sanctions (a topic
    that starts with `sanction`) or politically exposed (`role.pep`); the rest of the file is what these are linked to."""
    kind = F.when(F.col("schema").isin(*PERSON), "PERSON").when(F.col("schema").isin(*ORGANISATION), "ORGANISATION")
    listed = F.exists("properties.topics", lambda t: t.startswith("sanction") | (t == "role.pep"))
    return (lines.select(F.col("id").alias("entity_id"), kind.alias("entity_type"), "caption", "properties").where(F.col("entity_type").isNotNull() & listed)
            .withColumn("found", F.udf(comparable_names, NAMES).asNondeterministic()("caption", "properties.name", "properties.alias")).where(F.col("found").isNotNull())
            .select("entity_id", "entity_type", "found.*", F.sort_array("properties.country").alias("countries"), F.sort_array("properties.topics").alias("topics")))
