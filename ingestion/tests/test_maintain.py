"""OPTIMIZE and VACUUM of the lakehouse tables (doc 08 s3.4), on real local Delta tables."""
from aml_ingestion import maintain


def small_files_table(spark, name, files=6):
    spark.sql(f"DROP TABLE IF EXISTS {name}")
    spark.range(0, files * 10).selectExpr("id", "'a' as part").repartition(files).write.format("delta").partitionBy("part").saveAsTable(name)


def file_count(spark, name):
    return spark.sql(f"DESCRIBE DETAIL {name}").first()["numFiles"]


def test_maintain_compacts_small_files_and_keeps_every_row(spark):
    small_files_table(spark, "default.m1")
    before = file_count(spark, "default.m1")
    summary = maintain.maintain_table(spark, "default.m1")
    assert before == 6 and file_count(spark, "default.m1") == 1
    assert spark.table("default.m1").count() == 60
    assert (summary["files_removed"], summary["files_added"], summary["optimize_deferred"]) == (6, 1, 0) and summary["optimize_rewritten_bytes"] > 0


def test_maintain_leaves_files_that_are_already_large_enough(spark, monkeypatch):
    small_files_table(spark, "default.m2")
    monkeypatch.setattr(maintain, "COMPACT_BELOW_BYTES", 1)  # every file is "large"
    assert maintain.maintain_table(spark, "default.m2")["files_removed"] == 0
    assert file_count(spark, "default.m2") == 6


def test_vacuum_keeps_seven_days_so_the_files_just_replaced_stay_for_time_travel(spark):
    small_files_table(spark, "default.m3")
    maintain.maintain_table(spark, "default.m3")
    assert spark.sql("SELECT count(*) FROM default.m3 VERSION AS OF 0").first()[0] == 60


def test_one_failing_table_does_not_stop_the_others_and_the_job_reports_it(spark):
    small_files_table(spark, "default.m4")
    assert maintain.run(spark, ["default.no_such_table", "default.m4"]) == 1
    assert file_count(spark, "default.m4") == 1


def test_all_tables_fine_is_exit_code_zero(spark):
    small_files_table(spark, "default.m5")
    assert maintain.run(spark, ["default.m5"]) == 0


# --- the budget of OPTIMIZE: it rewrites the small files and keeps the old copy for the 7 days of VACUUM. On 22 Dec 2026 one weekly run
# rewrote the two big IBM label tables (24 000 small files) and cost about 30 GB of a laptop disk that was already nearly full. A table with one
# partition column (the business day) is compacted a few days at a time, oldest first, until the budget of the run is spent; the next run goes on.

def day_table(spark, name, days=4, files=6):
    spark.sql(f"DROP TABLE IF EXISTS {name}")
    (spark.range(0, days * files * 10).selectExpr("id", f"date_add(DATE'2025-01-01', cast(id % {days} as int)) as business_date")
     .repartition(files).write.format("delta").partitionBy("business_date").saveAsTable(name))


def plain_table(spark, name):
    spark.sql(f"DROP TABLE IF EXISTS {name}")
    spark.range(0, 60).repartition(6).write.format("delta").saveAsTable(name)  # no partition column


def files_per_day(spark, name):
    from pyspark.sql import functions as F
    rows = (spark.table(name).select("business_date", F.input_file_name().alias("file")).distinct()
            .groupBy("business_date").count().orderBy("business_date").collect())
    return [r["count"] for r in rows]


def record_statements(spark, monkeypatch):
    statements = []
    real_sql = spark.sql
    monkeypatch.setattr(spark, "sql", lambda text, *a, **k: (statements.append(text), real_sql(text, *a, **k))[1])
    return statements


def test_a_table_of_days_is_compacted_day_by_day_and_keeps_every_row(spark):
    day_table(spark, "default.p1")
    assert files_per_day(spark, "default.p1") == [6, 6, 6, 6]
    summary = maintain.maintain_table(spark, "default.p1")
    assert files_per_day(spark, "default.p1") == [1, 1, 1, 1]
    assert spark.table("default.p1").count() == 240
    assert summary["optimize_deferred"] == 0 and summary["optimize_rewritten_bytes"] > 0


def test_the_budget_stops_after_the_batch_that_crosses_it_and_the_oldest_day_goes_first(spark, monkeypatch):
    day_table(spark, "default.p2")
    monkeypatch.setattr(maintain, "BATCH_PARTITIONS", 1)
    monkeypatch.setattr(maintain, "MAX_REWRITE_BYTES", 1)  # the first day already crosses it
    summary = maintain.maintain_table(spark, "default.p2")
    assert files_per_day(spark, "default.p2") == [1, 6, 6, 6]
    assert summary["optimize_deferred"] == 3
    assert spark.table("default.p2").count() == 240


def test_the_next_run_goes_on_where_the_last_one_stopped(spark, monkeypatch):
    day_table(spark, "default.p3")
    monkeypatch.setattr(maintain, "BATCH_PARTITIONS", 1)
    monkeypatch.setattr(maintain, "MAX_REWRITE_BYTES", 1)
    maintain.maintain_table(spark, "default.p3")
    maintain.maintain_table(spark, "default.p3")  # the first day is already one file and costs nothing, so the second day is next
    assert files_per_day(spark, "default.p3") == [1, 1, 6, 6]


def test_the_budget_is_shared_by_the_tables_of_one_run_and_vacuum_still_reaches_all(spark, monkeypatch):
    day_table(spark, "default.p4a")
    day_table(spark, "default.p4b")
    monkeypatch.setattr(maintain, "BATCH_PARTITIONS", 1)
    monkeypatch.setattr(maintain, "MAX_REWRITE_BYTES", 1)
    statements = record_statements(spark, monkeypatch)
    assert maintain.run(spark, ["default.p4a", "default.p4b"]) == 0  # a deferred table is not a failure
    monkeypatch.undo()
    assert files_per_day(spark, "default.p4a") == [1, 6, 6, 6] and files_per_day(spark, "default.p4b") == [6, 6, 6, 6]
    assert [t for t in statements if t.startswith("VACUUM")] == ["VACUUM default.p4a RETAIN 168 HOURS", "VACUUM default.p4b RETAIN 168 HOURS"]


def test_a_table_that_cannot_be_split_is_deferred_when_it_would_rewrite_more_than_the_budget(spark, monkeypatch):
    plain_table(spark, "default.m6u")
    monkeypatch.setattr(maintain, "MAX_REWRITE_BYTES", 1)
    summary = maintain.maintain_table(spark, "default.m6u")
    assert file_count(spark, "default.m6u") == 6
    assert summary["files_removed"] == 0 and summary["optimize_deferred"] == 1
    assert spark.table("default.m6u").count() == 60


def test_a_plain_table_under_the_budget_is_compacted_as_before(spark):
    plain_table(spark, "default.m9u")
    summary = maintain.maintain_table(spark, "default.m9u")
    assert file_count(spark, "default.m9u") == 1 and summary["optimize_deferred"] == 0


def test_a_table_of_large_files_is_never_deferred_because_optimize_would_not_rewrite_it(spark, monkeypatch):
    plain_table(spark, "default.m8u")
    monkeypatch.setattr(maintain, "COMPACT_BELOW_BYTES", 1)  # every file is "large"
    monkeypatch.setattr(maintain, "MAX_REWRITE_BYTES", 1)
    assert maintain.maintain_table(spark, "default.m8u")["optimize_deferred"] == 0


def test_vacuum_still_runs_when_the_whole_table_is_deferred(spark, monkeypatch):
    plain_table(spark, "default.m10u")
    monkeypatch.setattr(maintain, "MAX_REWRITE_BYTES", 1)
    statements = record_statements(spark, monkeypatch)
    maintain.maintain_table(spark, "default.m10u")
    assert any(text.startswith("VACUUM") for text in statements)
    assert not any(text.startswith("OPTIMIZE") for text in statements)
