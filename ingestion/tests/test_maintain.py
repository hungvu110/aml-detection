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
    assert summary == {"files_removed": 6, "files_added": 1, "optimize_skipped_bytes": 0}


def test_maintain_leaves_files_that_are_already_large_enough(spark, monkeypatch):
    small_files_table(spark, "default.m2")
    monkeypatch.setattr(maintain, "COMPACT_BELOW_BYTES", 1)  # every file is "large"
    assert maintain.maintain_table(spark, "default.m2") == {"files_removed": 0, "files_added": 0, "optimize_skipped_bytes": 0}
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
# rewrote the two big IBM label tables (24 000 small files) and cost about 30 GB of a laptop disk that was already nearly full.

def test_optimize_is_skipped_when_it_would_rewrite_more_than_the_budget(spark, monkeypatch):
    small_files_table(spark, "default.m6")
    monkeypatch.setattr(maintain, "MAX_REWRITE_BYTES", 1)  # any table of small files is "too big"
    summary = maintain.maintain_table(spark, "default.m6")
    assert file_count(spark, "default.m6") == 6
    assert summary["files_removed"] == 0 and summary["files_added"] == 0
    assert summary["optimize_skipped_bytes"] > 1
    assert spark.table("default.m6").count() == 60


def test_a_skipped_optimize_is_not_a_failure(spark, monkeypatch):
    small_files_table(spark, "default.m7")
    monkeypatch.setattr(maintain, "MAX_REWRITE_BYTES", 1)
    assert maintain.run(spark, ["default.m7"]) == 0


def test_a_table_of_large_files_is_never_skipped_because_optimize_would_not_rewrite_it(spark, monkeypatch):
    small_files_table(spark, "default.m8")
    monkeypatch.setattr(maintain, "COMPACT_BELOW_BYTES", 1)  # every file is "large"
    monkeypatch.setattr(maintain, "MAX_REWRITE_BYTES", 1)
    assert maintain.maintain_table(spark, "default.m8")["optimize_skipped_bytes"] == 0


def test_a_table_under_the_budget_is_compacted_as_before(spark):
    small_files_table(spark, "default.m9")
    assert maintain.MAX_REWRITE_BYTES > 1024 * 1024  # the default budget is far above a test table
    assert maintain.maintain_table(spark, "default.m9")["files_added"] == 1


def test_vacuum_still_runs_when_optimize_is_skipped(spark, monkeypatch):
    small_files_table(spark, "default.m10")
    monkeypatch.setattr(maintain, "MAX_REWRITE_BYTES", 1)
    statements = []
    real_sql = spark.sql
    monkeypatch.setattr(spark, "sql", lambda text, *a, **k: (statements.append(text), real_sql(text, *a, **k))[1])
    maintain.maintain_table(spark, "default.m10")
    assert any(text.startswith("VACUUM") for text in statements)
    assert not any(text.startswith("OPTIMIZE") for text in statements)
