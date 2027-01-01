"""UC6 (doc 02): what the alerts of UC2, UC3 and UC4 are worth, against the answers in `aml_labels`. Plain functions on DataFrames; nothing here reads or writes
a table. The detection never sees what is read here, and nothing here changes a threshold.

Three levels, because they give different numbers and none is the right one alone (doc 02, "At which level you measure"):

  ALERT    one alert; right when at least one of its transactions is laundering. What an investigator feels: of 100 alerts, how many were worth opening.
           There is no recall: nobody can say how many alerts there should have been.
  TXN      one transaction, counted once, on its own day. All the transactions of the period are the population.
  ACCOUNT  one account; right when it took part in laundering in the period. The population is the accounts with a transaction in the period.

`base_rate` is what somebody who picks transactions or accounts blindly would get right. A precision means nothing without it.
A version on trial (SHADOW) is measured like the others, and is left out of `ALL`, of the coverage and of what "another rule" found.
"""
from datetime import date, timedelta

from pyspark.sql import Column, DataFrame, Window, functions as F

ALL, NONE = "ALL", "NONE"
RULE, PERIOD = ["rule_id", "rule_version"], ["period_start", "period_end"]


def periods(spark, first: date, last: date) -> DataFrame:
    """period_start, period_end: each month of the range, cut to it, and the whole range when it has more than one month."""
    found, start = [], first
    while start <= last:
        end = min((start.replace(day=1) + timedelta(days=32)).replace(day=1) - timedelta(days=1), last)
        found.append((start, end))
        start = end + timedelta(days=1)
    return spark.createDataFrame(found + ([(first, last)] if len(found) > 1 else []), "period_start date, period_end date").coalesce(1)


def _in(df: DataFrame, spans: DataFrame, day: str) -> DataFrame:
    """One row for each period that holds the day."""
    return df.join(F.broadcast(spans), F.col(day).between(F.col("period_start"), F.col("period_end")))


def _share(part: Column, whole: Column) -> Column:
    return F.when(whole > 0, part / whole)


def _count(condition: Column) -> Column:
    return F.coalesce(F.sum(condition.cast("bigint")), F.lit(0))


def evidence(alerts: DataFrame, labels: DataFrame) -> DataFrame:
    """One row for each transaction of each alert, with its label. is_sar is NULL when the transaction has none: see `without_label`."""
    known = labels.select("txn_id", F.col("business_date").alias("txn_date"), "is_sar", "pattern_id")
    one = alerts.select("alert_id", *RULE, "is_shadow", "account_key", "business_date", F.explode("txn_ids").alias("txn_id"))
    # IBM has hundreds of millions of labels: do not shuffle them all. A number takes a tenth of the memory of the id; two ids with one number do no harm, the last join looks at the id
    numbers = one.select(F.xxhash64("txn_id").alias("_number")).distinct()
    wanted = known.withColumn("_number", F.xxhash64("txn_id")).join(F.broadcast(numbers), "_number", "left_semi").drop("_number")
    return one.join(wanted, "txn_id", "left")


def with_variant(df: DataFrame) -> DataFrame:
    """The data set of IBM that an account is of: the second part of `ibm|<variant>|<bank>|<id>`."""
    return df.withColumn("variant", F.split("account_key", r"\|")[1])


def days_without_alerts(alerts: DataFrame, labels: DataFrame, busy: int) -> list[tuple[str, date]]:
    """(variant, day) of the days of IBM with `busy` transactions or more and no alert: the rules did not run on them. `labels` is that of `labels_by_variant`.
    A day with fewer may be silent: the last days of a data set hold only the few transactions that finish what began."""
    days = labels.groupBy("variant", "business_date").count().where(F.col("count") >= busy)
    silent = days.join(with_variant(alerts).select("variant", "business_date").distinct(), ["variant", "business_date"], "left_anti")
    return sorted((r["variant"], r["business_date"]) for r in silent.collect())


def labels_by_variant(transactions: DataFrame, labels: DataFrame) -> DataFrame:
    """variant, business_date, is_sar of every transaction of IBM. A label does not say which data set it is of, and the transaction does. Only the laundering
    ones are looked up, about one in a thousand: the others need no join."""
    laundering = labels.where("is_sar").select("txn_id", F.lit(True).alias("is_sar"))
    return (transactions.select("txn_id", "business_date", F.col("source_partition").alias("variant")).join(F.broadcast(laundering), "txn_id", "left")
            .select("variant", "business_date", F.coalesce("is_sar", F.lit(False)).alias("is_sar")))


def of_variant(df: DataFrame, variant: str, key: str) -> DataFrame:
    """The rows of one data set of IBM, by the part of the key that names it: `ibm|<variant>|...` of an account, `<variant>|...` of a case."""
    return df.where(F.split(key, r"\|")[1 if key == "account_key" else 0] == variant)


def alerts_measured(performance: DataFrame, first: date, last: date) -> int:
    """How many alerts the numbers of the whole range stand for. It must be all of them: one that no row counts would be left out without a word."""
    one = performance.where((F.col("level") == "ALERT") & (F.col("rule_id") != ALL) & (F.col("period_start") == F.lit(first)) & (F.col("period_end") == F.lit(last)))
    return one.agg(F.coalesce(F.sum("n_alerts"), F.lit(0))).first()[0]


def days_without_accounts(labels: DataFrame, bad_days: DataFrame, key: tuple[str, ...] = ("business_date",)) -> int:
    """Days with laundering for which account_label_daily has nobody: that day was not built. `key` has the data set too where there are several."""
    return labels.where("is_sar").select(*key).distinct().join(bad_days.where("is_sar_day").select(*key).distinct(), [*key], "left_anti").count()


def without_label(found: DataFrame) -> int:
    return found.where(F.col("is_sar").isNull()).count()


def _and_the_whole(df: DataFrame) -> DataFrame:
    """The same rows again under the rule ALL: what the rules that are in use find together."""
    return df.unionByName(df.where(~F.col("is_shadow")).withColumn("rule_id", F.lit(ALL)).withColumn("rule_version", F.lit(ALL)))


def _judged(alerts: DataFrame, found: DataFrame) -> DataFrame:
    """The alerts, with `is_right`."""
    right = found.groupBy("alert_id").agg(F.max("is_sar").alias("is_right"))
    return alerts.select("alert_id", *RULE, "is_shadow", "account_key", "business_date").join(right, "alert_id", "left").withColumn("is_right", F.coalesce("is_right", F.lit(False)))


def _graded(flagged: DataFrame) -> DataFrame:
    """tp, fp and unique_tp of each rule, period and level. `flagged`: what a rule pointed at in a period (`item`), and whether it was right."""
    version, place = F.concat_ws(" ", *RULE), Window.partitionBy("level", *PERIOD, "item")
    in_use = ~F.col("is_shadow") & (F.col("rule_id") != ALL)
    found = flagged.distinct().withColumn("versions", F.collect_set(F.when(in_use, version)).over(place))
    alone = F.size(F.array_except("versions", F.array(version))) == 0
    return found.groupBy(*RULE, *PERIOD, "level").agg(
        _count(F.col("is_right")).alias("tp"), _count(~F.col("is_right")).alias("fp"), _count(F.col("is_right") & alone).alias("unique_tp"))


def rule_performance(alerts: DataFrame, found: DataFrame, labels: DataFrame, bad_days: DataFrame, active: DataFrame, spans: DataFrame) -> DataFrame:
    """One row for each rule version, period and level, and for ALL of them together. `bad_days` is account_label_daily, `active` account_daily_agg. The alerts
    may go beyond the periods, and should: an alert of February can point at a transaction of January.

    The three levels go through one plan, side by side. One plan for each level made Spark run out of memory while planning, as in UC4."""
    def pointed_at(df: DataFrame, level: str, item: str, is_right: Column) -> DataFrame:
        return df.select(*RULE, "is_shadow", *PERIOD, F.lit(level).alias("level"), F.col(item).alias("item"), is_right.alias("is_right"))

    judged = _and_the_whole(_judged(alerts, found))
    dated = _in(judged, spans, "business_date")
    bad = _in(bad_days.where("is_sar_day").select("account_key", "business_date"), spans, "business_date").select(*PERIOD, "account_key").distinct()
    by_account = dated.drop("is_right").join(bad.withColumn("laundered", F.lit(True)), [*PERIOD, "account_key"], "left")
    flagged = (pointed_at(dated, "ALERT", "alert_id", F.col("is_right"))
               .unionByName(pointed_at(_in(_and_the_whole(found), spans, "txn_date"), "TXN", "txn_id", F.col("is_sar")))
               .unionByName(pointed_at(by_account, "ACCOUNT", "account_key", F.coalesce("laundered", F.lit(False)))))

    none = F.lit(None).cast("bigint")
    of_txns = _in(labels, spans, "business_date").groupBy(*PERIOD).agg(_count(F.col("is_sar")).alias("n_true"), F.count("*").alias("n_population"))
    of_accounts = (_in(active.select("account_key", "business_date"), spans, "business_date").groupBy(*PERIOD).agg(F.countDistinct("account_key").alias("n_population"))
                   .join(bad.groupBy(*PERIOD).agg(F.count("*").alias("n_bad")), PERIOD, "left").select(*PERIOD, F.coalesce("n_bad", F.lit(0)).alias("n_true"), "n_population"))
    truth = (spans.select(*PERIOD, none.alias("n_true"), none.alias("n_population"), F.lit("ALERT").alias("level"))
             .unionByName(of_txns.withColumn("level", F.lit("TXN"))).unionByName(of_accounts.withColumn("level", F.lit("ACCOUNT"))))

    # a rule that was silent in a month has a row with zeros: a row that is not there would look like a month that was not measured
    every = judged.select(*RULE).distinct().crossJoin(F.broadcast(spans)).withColumn("level", F.explode(F.array(*map(F.lit, ("ALERT", "TXN", "ACCOUNT")))))
    raised = dated.groupBy(*RULE, *PERIOD).agg(F.count("*").alias("n_alerts"))
    rows = (every.join(raised, [*RULE, *PERIOD], "left").join(_graded(flagged), [*RULE, *PERIOD, "level"], "left").fillna(0, ["n_alerts", "tp", "fp", "unique_tp"])
            .join(F.broadcast(truth), [*PERIOD, "level"], "left"))
    return (rows.withColumn("unique_tp", F.when((F.col("level") != "ALERT") & (F.col("rule_id") != ALL), F.col("unique_tp")))
            .withColumn("precision", _share(F.col("tp"), F.col("tp") + F.col("fp"))).withColumn("recall", _share(F.col("tp"), F.col("n_true")))
            .withColumn("base_rate", _share(F.col("n_true"), F.col("n_population"))))


def typology_coverage(found: DataFrame, cases: DataFrame, spans: DataFrame) -> DataFrame:
    """One row for each kind of laundering case (and ALL) of the cases that began in the period. A case is detected when a rule in use pointed at one of its
    transactions, whenever that was; `detected_by` says for each rule how many of the cases."""
    one = cases.groupBy("pattern_id").agg(F.min("pattern_type").alias("typology"), F.min("first_date").alias("first_date"))
    caught = found.where(F.col("is_sar") & ~F.col("is_shadow") & F.col("pattern_id").isNotNull()).groupBy("pattern_id").agg(F.collect_set("rule_id").alias("rules"))
    placed = _in(one, spans, "first_date").join(caught, "pattern_id", "left")
    placed = placed.unionByName(placed.withColumn("typology", F.lit(ALL)))
    key = [*PERIOD, "typology"]
    totals = placed.groupBy(*key).agg(F.count("*").alias("n_true"), F.count("rules").alias("n_detected"))
    by_rule = (placed.select(*key, F.explode("rules").alias("rule_id")).groupBy(*key, "rule_id").agg(F.count("*").alias("n"))
               .groupBy(*key).agg(F.map_from_entries(F.sort_array(F.collect_list(F.struct("rule_id", "n")))).alias("detected_by")))
    empty = F.create_map().cast("map<string,bigint>")
    return totals.join(by_rule, key, "left").withColumn("detected_by", F.coalesce("detected_by", empty)).withColumn("recall", _share(F.col("n_detected"), F.col("n_true")))


def fp_by_normal_pattern(alerts: DataFrame, found: DataFrame, normal: DataFrame, active: DataFrame, spans: DataFrame) -> DataFrame:
    """The false alerts of each rule by what their account normally does. An account in several kinds of pattern counts in each, so the shares add up to more
    than 1; `share_of_accounts` is how common the kind is, and only a share of false alerts well above it says something."""
    kinds = normal.select("account_key", F.col("pattern_type").alias("normal_pattern_type")).distinct()

    def with_kind(df: DataFrame) -> DataFrame:
        return df.join(kinds, "account_key", "left").fillna(NONE, ["normal_pattern_type"])

    wrong = _in(_and_the_whole(_judged(alerts, found)).where(~F.col("is_right")), spans, "business_date")
    totals = wrong.groupBy(*RULE, *PERIOD).agg(F.count("*").alias("n_all"))
    seen = _in(active.select("account_key", "business_date"), spans, "business_date").select(*PERIOD, "account_key").distinct()
    common = (with_kind(seen).groupBy(*PERIOD, "normal_pattern_type").agg(F.count("*").alias("n_kind"))
              .join(seen.groupBy(*PERIOD).agg(F.count("*").alias("n_accounts")), PERIOD))
    return (with_kind(wrong).groupBy(*RULE, *PERIOD, "normal_pattern_type").agg(F.count("*").alias("n_fp")).join(totals, [*RULE, *PERIOD])
            .join(common, [*PERIOD, "normal_pattern_type"], "left")
            .select(*RULE, *PERIOD, "normal_pattern_type", "n_fp", _share(F.col("n_fp"), F.col("n_all")).alias("share_of_fp"),
                    F.coalesce(_share(F.col("n_kind"), F.col("n_accounts")), F.lit(0.0)).alias("share_of_accounts")))


def screening_performance(hits: DataFrame, truth: DataFrame) -> DataFrame:
    """UC2: one row for each way a planted name was altered, and ALL. Found means the entity that was planted; a hit on somebody else with a close name is not.
    How many matches were wrong can only be said for all accounts together: a wrong one has no way it was altered."""
    best = hits.groupBy("account_key", F.col("entity_id").alias("planted_entity_id")).agg(F.min("match_class").alias("found_as"))        # MATCH comes before REVIEW
    placed = truth.select("account_key", "planted_entity_id", "perturbation_type").join(best, ["account_key", "planted_entity_id"], "left")
    placed = placed.unionByName(placed.withColumn("perturbation_type", F.lit(ALL)))
    is_match, is_review = F.coalesce(F.col("found_as") == "MATCH", F.lit(False)), F.coalesce(F.col("found_as") == "REVIEW", F.lit(False))
    rows = placed.groupBy("perturbation_type").agg(F.count("*").alias("n_true"), _count(is_match).alias("n_match"), _count(is_review).alias("n_review"))
    matched = hits.where(F.col("match_class") == "MATCH").agg(F.countDistinct("account_key").alias("accounts"))
    whole = F.col("perturbation_type") == ALL
    return (rows.crossJoin(matched).withColumn("n_missed", F.col("n_true") - F.col("n_match") - F.col("n_review"))
            .withColumn("recall_match", _share(F.col("n_match"), F.col("n_true")))
            .withColumn("recall_any", _share(F.col("n_match") + F.col("n_review"), F.col("n_true")))
            .withColumn("n_accounts_match", F.when(whole, F.col("accounts"))).withColumn("precision_match", F.when(whole, _share(F.col("n_match"), F.col("accounts"))))
            .drop("accounts"))
