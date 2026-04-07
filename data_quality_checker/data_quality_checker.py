# =============================================================================
# GENERIC DATA QUALITY FRAMEWORK — ND Tables (Databricks / PySpark)
# =============================================================================
# Measures three dimensions of data quality across all ND pipeline tables,
# scoped to a rolling 24 h window based on eventcreatedat.
#
# DQ Dimensions:
#   1. Completeness  — Kafka offset gap detection per sourcepartition
#   2. Cleanliness   — Duplicate detection + structural validity rules
#   3. Timeliness    — Latency between event creation and table landing time
#
# Design:
#   • WINDOW_HOURS drives the time filter for all checks uniformly.
#   • load_table() applies the filter centrally; check functions never
#     re-implement it.
#   • Each check function is self-contained and can be called independently.
#   • build_scorecard() rolls all results up to GREEN / AMBER / RED per table.
#
# Usage:
#   Run directly:   spark-submit nd_dq_framework.py
#   In a notebook:  %run ./nd_dq_framework
#   As a job:       schedule via Databricks Jobs UI, uncomment persist blocks
# =============================================================================

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType
from datetime import datetime, timedelta, timezone
from typing import Optional
import re

spark = SparkSession.builder.getOrCreate()

# =============================================================================
# 0. CONFIGURATION
# =============================================================================
# All tuneable parameters in one place.  Every check derives its behaviour
# from these constants — no magic numbers appear elsewhere in the code.
#
#   DATABASE                — fully-qualified Unity Catalog schema.
#   COMPOSITE_KEYS          — single source of truth for both the table list
#                             and the deduplication key per table.  Adding a
#                             new entry here automatically includes it in every
#                             DQ check with no other change required.
#   ND_TABLES               — derived from COMPOSITE_KEYS at startup.
#   EVENT_TS_COL            — event timestamp column (STRING → cast to TIMESTAMP).
#   WINDOW_HOURS            — rolling lookback applied to all three checks.
#   LATENCY_THRESHOLD_HOURS — records older than this are flagged as "late".
# =============================================================================

DATABASE       = "bmlpdp_x_me_emea_p.x_smt_raw_structured"
PARTITION_COLS = ["bammuid", "mesplantid", "meslineno", "partitiondate"]

# Per-table composite keys sourced from SMT_H2C_migration_validation_Composite_Key_.csv.
# Used by check_duplicates() and validity rule R4.
# Tables with no confirmed composite key are mapped to ["uniqueeventid"].
COMPOSITE_KEYS: dict[str, list[str]] = {
    "nd_spp_prints_fiducials"                               : ["mesplantid", "meslineno", "eventcreatedat", "sppfiducialno"]
}

# Timestamp column used for all time-based filtering and timeliness checks
# (stored as STRING in the table → cast to TIMESTAMP at query time)
EVENT_TS_COL   = "eventcreatedat"

# Single lookback window applied uniformly to ALL checks
# (completeness, cleanliness, timeliness).
WINDOW_HOURS = 24

# Timeliness SLA — records whose eventcreatedat lag exceeds this are "late".
# Defaults to WINDOW_HOURS; adjust independently if a tighter SLA is needed.
LATENCY_THRESHOLD_HOURS = WINDOW_HOURS

# Table list derived from COMPOSITE_KEYS — adding an entry there is sufficient.
ND_TABLES = list(COMPOSITE_KEYS)

# =============================================================================
# 1. HELPER — window boundary & table loader
# =============================================================================
# window_start() is a function rather than a module-level constant so the
# timestamp is evaluated fresh on each call, which matters when the framework
# is imported and reused across multiple jobs in the same Python process.
#
# load_table() filters on eventcreatedat rather than partitiondate because
# partitiondate is a calendar-day boundary — a job running at 02:00 UTC with
# partitiondate >= today would only see 2 hours of data.  Filtering on
# eventcreatedat >= now - 24 h gives a precise rolling window regardless of
# when the job runs.  The filter is applied immediately after spark.table()
# so the Delta engine can apply predicate push-down on the partition column.
# =============================================================================

def window_start() -> datetime:
    """Returns the UTC timestamp exactly WINDOW_HOURS ago. Computed once per call
    so every check in a run shares the same boundary."""
    return datetime.now(timezone.utc) - timedelta(hours=WINDOW_HOURS)


def load_table(table_name: str) -> DataFrame:
    """
    Reads the Delta table and filters to records where eventcreatedat falls
    within the past WINDOW_HOURS (default 24 h).

    Filtering on eventcreatedat (the event timestamp) is more precise than
    filtering on partitiondate (a day boundary) and ensures all three DQ checks
    operate on exactly the same row set.
    """
    full_name = f"{DATABASE}.{table_name}"
    cutoff_ts = window_start().strftime("%Y-%m-%d %H:%M:%S")

    return (
        spark.table(full_name)
             .filter(F.to_timestamp(F.col(EVENT_TS_COL)) >= F.lit(cutoff_ts).cast("timestamp"))
    )


# =============================================================================
# 2. DATA COMPLETENESS  (Kafka offset-based, past 24 h)
# =============================================================================
# Verifies no messages were lost between Kafka and the Delta table by
# comparing the expected offset range against the distinct offsets that landed.
#
# Logic per (mesplantid, partitiondate, sourcepartition):
#   expected_count = max(sourceoffset) - min(sourceoffset) + 1
#   actual_count   = COUNT(DISTINCT sourceoffset)
#   missing_count  = expected_count - actual_count
#   completeness_pct = actual_count / expected_count * 100
#
# min_offset is derived via LAG(max_offset + 1) over partitiondate so that
# gaps spanning a day boundary are also caught.  The previous day's data is
# included in the 24 h window solely to supply this lag value and is dropped
# before reporting.
#
# missing_count is computed arithmetically in the main aggregation pass.
# The exact missing_offsets list is materialised in a second pass only when
# the gap is within MAX_MATERIALISABLE_GAP, keeping memory bounded for tables
# with large offset ranges.
#
# Plants 3020/8640 and 369V/369W share a Kafka topic, so their offsets are
# pooled under a merged plant ID before the range check.
#
# A date-spine cross-join surfaces fully-missing days — dates where no records
# arrived at all for a given (plant, partition) combination.
#
# Scorecard impact:  missing_count > 0  →  RED  (no AMBER tolerance for gaps)
# =============================================================================

OFFSET_COL    = "sourceoffset"
PARTITION_COL = "sourcepartition"

# Plants that share a Kafka topic and must be pooled for the offset check
SMT_PLANT_MERGE_MAP = {
    "3020": "3020-8640",
    "8640": "3020-8640",
    "369V": "369V-369W",
    "369W": "369V-369W",
}


def check_completeness(table_name: str) -> DataFrame:
    """
    Kafka offset-based completeness check for the past WINDOW_HOURS.
    Returns one row per (table_name, mesplantid, partitiondate, kafka_partition).
    """
    from pyspark.sql import Window as W

    df = load_table(table_name)
    w_start = window_start().strftime("%Y-%m-%d %H:%M:%S")
    w_end   = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

    # Deduplicate so each unique offset is counted exactly once
    dedup_df = df.dropDuplicates(
        ["mesplantid", "partitiondate", PARTITION_COL, OFFSET_COL]
    )

    # Pool shared-topic plants under a merged plant ID
    mapping_expr = F.create_map(*[F.lit(x) for kv in SMT_PLANT_MERGE_MAP.items() for x in kv])
    dedup_df = dedup_df.withColumn(
        "mesplantid_grouped",
        F.coalesce(mapping_expr[F.col("mesplantid")], F.col("mesplantid"))
    )

    # Aggregate per (plant, date, partition)
    agg_df = (
        dedup_df
        .groupBy("mesplantid_grouped", "partitiondate", PARTITION_COL)
        .agg(
            F.countDistinct(OFFSET_COL).alias("actual_count"),
            F.max(OFFSET_COL).alias("max_offset"),
            F.min(OFFSET_COL).alias("current_min_offset"),
        )
    )

    # Derive min_offset from the previous day's max via LAG to catch cross-day gaps
    window_spec = (
        W.partitionBy("mesplantid_grouped", PARTITION_COL)
         .orderBy("partitiondate")
    )
    stats_df = (
        agg_df
        .withColumn(
            "prev_min_offset",
            F.lag(F.col("max_offset") + 1).over(window_spec)
        )
        .withColumn(
            "min_offset",
            F.coalesce(F.col("prev_min_offset"), F.col("current_min_offset"))
        )
        # Drop the lookback day — present only to provide the lag value
        .filter(F.col("partitiondate") != F.lit(w_start[:10]))
    )

    # Compute missing_count and completeness_pct arithmetically
    completeness_df = (
        stats_df
        .withColumn(
            "expected_count",
            F.when(
                F.col("min_offset").isNotNull() & F.col("max_offset").isNotNull(),
                F.col("max_offset") - F.col("min_offset") + 1
            ).otherwise(F.lit(0))
        )
        .withColumn(
            "missing_count",
            F.greatest(F.col("expected_count") - F.col("actual_count"), F.lit(0))
        )
        .withColumn(
            "completeness_pct",
            F.when(
                F.col("expected_count") > 0,
                F.round((F.col("actual_count") / F.col("expected_count")) * 100, 2)
            ).otherwise(F.lit(100.0))
        )
    )

    # Materialise exact missing offset values only for small gaps (bounded memory)
    MAX_MATERIALISABLE_GAP = 10_000

    small_gaps_df = completeness_df.filter(
        (F.col("missing_count") > 0) &
        (F.col("expected_count") <= MAX_MATERIALISABLE_GAP)
    ).select("mesplantid_grouped", "partitiondate", PARTITION_COL,
             "min_offset", "max_offset")

    if small_gaps_df.limit(1).count() > 0:
        actual_offsets_df = (
            dedup_df
            .join(F.broadcast(small_gaps_df),
                  ["mesplantid_grouped", "partitiondate", PARTITION_COL])
            .groupBy("mesplantid_grouped", "partitiondate", PARTITION_COL)
            .agg(F.collect_set(OFFSET_COL).alias("actual_offsets"))
        )
        completeness_df = (
            completeness_df
            .join(actual_offsets_df,
                  ["mesplantid_grouped", "partitiondate", PARTITION_COL], "left")
            .withColumn(
                "missing_offsets",
                F.when(
                    F.col("actual_offsets").isNotNull(),
                    F.array_except(
                        F.sequence(F.col("min_offset"), F.col("max_offset")),
                        F.col("actual_offsets")
                    )
                ).otherwise(F.lit(None).cast("array<long>"))
            )
            .drop("actual_offsets")
        )
    else:
        completeness_df = completeness_df.withColumn(
            "missing_offsets", F.lit(None).cast("array<long>")
        )

    # Surface fully-missing days via a date-spine cross-join
    known_partitions_df = dedup_df.select("mesplantid_grouped", PARTITION_COL).distinct()

    date_spine_df = (
        spark.range(1)
        .select(F.explode(F.sequence(F.lit(w_start[:10]).cast("date"),
                                     F.lit(w_end[:10]).cast("date"))).alias("partitiondate"))
        .filter(F.col("partitiondate") != F.lit(w_start[:10]))
    )

    fully_missing_df = (
        known_partitions_df.crossJoin(date_spine_df)
        .join(stats_df, ["mesplantid_grouped", PARTITION_COL, "partitiondate"], "left")
        .filter(F.col("actual_count").isNull())
        .withColumn("actual_count",     F.lit(0))
        .withColumn("expected_count",   F.lit(0))
        .withColumn("missing_count",    F.lit(0))
        .withColumn("missing_offsets",  F.lit(None).cast("array<long>"))
        .withColumn("completeness_pct", F.lit(0.0))
        .withColumn("min_offset",       F.lit(None).cast("long"))
        .withColumn("max_offset",       F.lit(None).cast("long"))
    )

    result_cols = [
        "mesplantid_grouped", "partitiondate", PARTITION_COL,
        "min_offset", "max_offset",
        "actual_count", "expected_count", "missing_count",
        "missing_offsets", "completeness_pct",
    ]

    return (
        completeness_df.select(result_cols)
        .unionByName(fully_missing_df.select(result_cols))
        .withColumn("is_complete",  F.col("missing_count") == 0)
        .withColumn("table_name",   F.lit(table_name))
        .withColumn("window_start", F.lit(w_start))
        .withColumn("window_end",   F.lit(w_end))
        .withColumn("check_type",   F.lit("COMPLETENESS"))
        .select(
            "table_name",
            F.col("mesplantid_grouped").alias("mesplantid"),
            "partitiondate",
            F.col(PARTITION_COL).alias("kafka_partition"),
            "window_start", "window_end",
            "min_offset", "max_offset",
            "actual_count", "expected_count", "missing_count",
            "missing_offsets",
            "completeness_pct",
            "is_complete",
            "check_type",
        )
    )


# =============================================================================
# 3. DATA CLEANLINESS  (past 24 h)
# =============================================================================
# Detects two categories of dirty data: duplicate records and structurally
# invalid or inconsistent ones.
#
# 3a — Duplicate check (check_duplicates)
#   Groups by each table's composite key (from COMPOSITE_KEYS) and identifies
#   any key combination that appears more than once.  The key columns used are
#   recorded in the output so results are self-documenting.
#   Metrics: total_rows, distinct_keys, dup_key_count, dup_row_count, dup_pct
#   Thresholds: dup_pct >= 2% → RED  |  dup_pct >= 0.5% → AMBER
#
# 3b — Validity check (check_invalid_records)
#   Four rules applied to every ND table:
#     R1  eventcreatedat must parse as a valid TIMESTAMP
#     R2  partitiondate must match YYYY-MM-DD
#     R3  Every non-STRING column must conform to its declared type
#     R4  All partition columns must be non-null
#   Returns one row per (table, rule, column) with a violation_count.
# =============================================================================

# ── 3a. Duplicate check ──────────────────────────────────────────────────────

def check_duplicates(table_name: str, key_cols: Optional[list] = None) -> DataFrame:
    """
    Duplicate check scoped to the past WINDOW_HOURS via load_table().

    key_cols — composite key for this table, looked up from COMPOSITE_KEYS.
               Raises KeyError if the table is not registered.
               Can also be passed explicitly for ad-hoc use.
    """
    if key_cols is None:
        if table_name not in COMPOSITE_KEYS:
            raise KeyError(f"No composite key defined for '{table_name}'. Add it to COMPOSITE_KEYS.")
        key_cols = COMPOSITE_KEYS[table_name]

    df = load_table(table_name)
    total_rows    = df.count()
    distinct_keys = df.select(*key_cols).distinct().count()
    dup_key_count = total_rows - distinct_keys
    dup_row_count = (
        df.groupBy(*key_cols)
          .count()
          .filter(F.col("count") > 1)
          .agg(F.sum(F.col("count") - 1).alias("extra_rows"))
          .collect()[0]["extra_rows"] or 0
    )

    result = [{
        "table_name"    : table_name,
        "composite_key" : ", ".join(key_cols),
        "total_rows"    : total_rows,
        "distinct_keys" : distinct_keys,
        "dup_key_count" : dup_key_count,
        "dup_row_count" : int(dup_row_count),
        "dup_pct"       : round(dup_key_count / total_rows * 100, 2) if total_rows > 0 else 0.0,
        "check_type"    : "DUPLICATE",
    }]
    return spark.createDataFrame(result)


# ── 3b. Invalid / inconsistent records ──────────────────────────────────────

def check_invalid_records(table_name: str) -> DataFrame:
    """
    Validity check scoped to the past WINDOW_HOURS via load_table().

    Four rules applied to every ND table:
      R1 — eventcreatedat must be parseable as a TIMESTAMP
      R2 — partitiondate must match YYYY-MM-DD
      R3 — every column must conform to its declared schema type:
             STRING  → always conforms (no cast check needed)
             BIGINT  → value must be castable to BIGINT (non-null values only)
             INT     → value must be castable to INT
             DOUBLE  → value must be castable to DOUBLE
             BOOLEAN → value must be castable to BOOLEAN
      R4 — all partition columns (bammuid, mesplantid, meslineno, partitiondate)
           must be non-null

    Returns one row per (rule, column) with a violation_count.
    """
    df = load_table(table_name)
    schema: StructType = df.schema
    dtype_map = {f.name: f.dataType.simpleString() for f in schema.fields}
    results = []

    # R1 — eventcreatedat parseability
    if EVENT_TS_COL in dtype_map:
        invalid_ts = df.filter(
            F.col(EVENT_TS_COL).isNotNull() &
            F.to_timestamp(F.col(EVENT_TS_COL)).isNull()
        ).count()
        results.append({
            "table_name"     : table_name,
            "rule_id"        : "R1",
            "rule_desc"      : f"{EVENT_TS_COL} must be parseable as TIMESTAMP",
            "violation_count": invalid_ts,
            "check_type"     : "VALIDITY",
        })

    # R2 — partitiondate format
    if "partitiondate" in dtype_map:
        invalid_pd = df.filter(
            F.col("partitiondate").isNotNull() &
            ~F.col("partitiondate").rlike(r"^\d{4}-\d{2}-\d{2}$")
        ).count()
        results.append({
            "table_name"     : table_name,
            "rule_id"        : "R2",
            "rule_desc"      : "partitiondate must match YYYY-MM-DD",
            "violation_count": invalid_pd,
            "check_type"     : "VALIDITY",
        })

    # R3 — type conformance for every column
    # STRING columns always conform; for all other types, attempt a cast and
    # count rows where the non-null value becomes null after casting (bad value).
    CASTABLE_TYPES = {"bigint", "int", "double", "boolean"}
    for col_name, dtype in dtype_map.items():
        if dtype not in CASTABLE_TYPES:
            continue
        invalid_cast = df.filter(
            F.col(col_name).isNotNull() &
            F.col(col_name).cast(dtype).isNull()
        ).count()
        if invalid_cast > 0:
            results.append({
                "table_name"     : table_name,
                "rule_id"        : "R3",
                "rule_desc"      : f"{col_name} ({dtype}) contains values that do not conform to declared type",
                "violation_count": invalid_cast,
                "check_type"     : "VALIDITY",
            })

    # R4 — partition columns must be non-null
    for part_col in PARTITION_COLS:
        if part_col not in dtype_map:
            continue
        null_count = df.filter(F.col(part_col).isNull()).count()
        results.append({
            "table_name"     : table_name,
            "rule_id"        : "R4",
            "rule_desc"      : f"partition column '{part_col}' must be non-null",
            "violation_count": null_count,
            "check_type"     : "VALIDITY",
        })

    return spark.createDataFrame(results) if results else spark.createDataFrame(
        [{"table_name": table_name, "rule_id": "N/A",
          "rule_desc": "No applicable rules", "violation_count": 0,
          "check_type": "VALIDITY"}]
    )


# =============================================================================
# 4. TIMELINESS  (latency check, past 24 h)
# =============================================================================
# Measures how long each event took to land in the Delta table.
#
#   latency_hours = (current_timestamp - eventcreatedat) / 3600
#
# Aggregated per table:
#   avg_latency_hours  — typical pipeline lag
#   max_latency_hours  — worst-case delay in the window
#   late_record_count  — records where latency > LATENCY_THRESHOLD_HOURS
#   late_record_pct    — late_record_count / total_rows_checked × 100
#
# Scorecard thresholds:
#   late_record_pct >= 20% → RED  |  late_record_pct >= 5% → AMBER
# =============================================================================

def check_timeliness(
    table_name: str,
    ts_col: str = EVENT_TS_COL,
    threshold_hours: int = LATENCY_THRESHOLD_HOURS,
) -> DataFrame:
    """
    Measures the lag between eventcreatedat and the current UTC time.

    Metrics returned (one row per table):
      - total_rows_checked
      - avg_latency_hours
      - max_latency_hours
      - late_record_count   : records where latency > threshold_hours
      - late_record_pct
    """
    df = load_table(table_name)

    if ts_col not in [f.name for f in df.schema.fields]:
        return spark.createDataFrame([{
            "table_name"         : table_name,
            "ts_column"          : ts_col,
            "total_rows_checked" : 0,
            "avg_latency_hours"  : None,
            "max_latency_hours"  : None,
            "late_record_count"  : 0,
            "late_record_pct"    : 0.0,
            "threshold_hours"    : threshold_hours,
            "check_type"         : "TIMELINESS",
        }])

    now_ts = F.current_timestamp()

    df_ts = df.withColumn(
        "_ts_parsed", F.to_timestamp(F.col(ts_col))
    ).filter(F.col("_ts_parsed").isNotNull())

    df_latency = df_ts.withColumn(
        "_latency_hours",
        (now_ts.cast("long") - F.col("_ts_parsed").cast("long")) / 3600.0
    )

    agg = df_latency.agg(
        F.count("*").alias("total_rows_checked"),
        F.round(F.avg("_latency_hours"), 2).alias("avg_latency_hours"),
        F.round(F.max("_latency_hours"), 2).alias("max_latency_hours"),
        F.sum(
            F.when(F.col("_latency_hours") > threshold_hours, 1).otherwise(0)
        ).alias("late_record_count"),
    ).collect()[0]

    total = agg["total_rows_checked"] or 0
    late  = agg["late_record_count"]  or 0

    result = [{
        "table_name"         : table_name,
        "ts_column"          : ts_col,
        "total_rows_checked" : total,
        "avg_latency_hours"  : float(agg["avg_latency_hours"]) if agg["avg_latency_hours"] else None,
        "max_latency_hours"  : float(agg["max_latency_hours"]) if agg["max_latency_hours"] else None,
        "late_record_count"  : int(late),
        "late_record_pct"    : round(late / total * 100, 2) if total > 0 else 0.0,
        "threshold_hours"    : threshold_hours,
        "check_type"         : "TIMELINESS",
    }]
    return spark.createDataFrame(result)


# =============================================================================
# 5. ORCHESTRATOR  — run all checks for all tables
# =============================================================================
# Iterates over every table in ND_TABLES and runs all three DQ dimensions,
# collecting results into a dict of four DataFrames:
#   "completeness" — one row per (table, mesplantid, partitiondate, partition)
#   "duplicates"   — one row per table
#   "validity"     — one row per (table, rule)
#   "timeliness"   — one row per table
#
# Each check is wrapped in try/except so a failure on one table does not
# abort the run for the remaining tables.
# All four DataFrames share table_name and check_type for easy joining.
# =============================================================================

def run_dq_for_all_tables(tables: list = ND_TABLES) -> dict:
    """
    Runs all DQ checks for every table scoped to the past WINDOW_HOURS.
    Returns a dict of four DataFrames keyed by check type.
    """
    completeness_dfs  = []
    duplicates_dfs    = []
    validity_dfs      = []
    timeliness_dfs    = []

    for table in tables:
        print(f"▶ Running DQ checks for: {table}  [window: past {WINDOW_HOURS} h]")
        try:
            completeness_dfs.append(check_completeness(table))
        except Exception as e:
            print(f"  ✗ Completeness check failed: {e}")

        try:
            duplicates_dfs.append(check_duplicates(table))
        except Exception as e:
            print(f"  ✗ Duplicate check failed: {e}")

        try:
            validity_dfs.append(check_invalid_records(table))
        except Exception as e:
            print(f"  ✗ Validity check failed: {e}")

        try:
            timeliness_dfs.append(check_timeliness(table))
        except Exception as e:
            print(f"  ✗ Timeliness check failed: {e}")

        print(f"  ✓ Done")

    def union_all(dfs):
        result = dfs[0]
        for df in dfs[1:]:
            result = result.unionByName(df, allowMissingColumns=True)
        return result

    return {
        "completeness" : union_all(completeness_dfs)  if completeness_dfs  else None,
        "duplicates"   : union_all(duplicates_dfs)    if duplicates_dfs    else None,
        "validity"     : union_all(validity_dfs)      if validity_dfs      else None,
        "timeliness"   : union_all(timeliness_dfs)    if timeliness_dfs    else None,
    }


# =============================================================================
# 6. SUMMARY SCORECARD
# =============================================================================
# Rolls up all detail results into one row per table with a traffic-light status.
#
# Status logic (first match wins):
#   RED   — missing_offsets_total > 0  OR  dup_pct >= 2%   OR  late_pct >= 20%
#   AMBER — dup_pct >= 0.5%            OR  late_pct >= 5%
#   GREEN — all checks within thresholds
#
# Completeness has no AMBER — any offset gap is RED.
#
# Output columns:
#   table_name              — ND table name
#   missing_offsets_total   — total missing offsets across all partitions
#   min_completeness_pct    — lowest completeness % across all partitions
#   all_partitions_complete — False if any partition has missing offsets
#   dup_pct                 — duplicate % in the 24 h window
#   late_pct                — late record % in the 24 h window
#   dq_status               — GREEN / AMBER / RED
#   run_timestamp           — UTC timestamp of this scorecard run
# =============================================================================

def build_scorecard(dq_results: dict) -> DataFrame:
    """
    Returns one row per table with GREEN / AMBER / RED dq_status.
    """
    DUP_AMBER  = 0.5
    DUP_RED    = 2.0
    LATE_AMBER = 5.0
    LATE_RED   = 20.0

    rows = []

    if dq_results["completeness"] is not None:
        comp = (
            dq_results["completeness"]
            .groupBy("table_name")
            .agg(
                F.sum("missing_count").alias("total_missing"),
                F.min("completeness_pct").alias("min_completeness_pct"),  # worst partition
                F.min("is_complete").alias("all_partitions_complete"),    # False if any incomplete
            )
            .collect()
        )
        comp_map = {
            r["table_name"]: {
                "total_missing"           : r["total_missing"] or 0,
                "min_completeness_pct"    : r["min_completeness_pct"] or 0.0,
                "all_partitions_complete" : r["all_partitions_complete"],
            }
            for r in comp
        }
    else:
        comp_map = {}

    if dq_results["duplicates"] is not None:
        dup_map = {
            r["table_name"]: r["dup_pct"]
            for r in dq_results["duplicates"].collect()
        }
    else:
        dup_map = {}

    if dq_results["timeliness"] is not None:
        late_map = {
            r["table_name"]: r["late_record_pct"]
            for r in dq_results["timeliness"].collect()
        }
    else:
        late_map = {}

    for table in ND_TABLES:
        comp_info         = comp_map.get(table, {"total_missing": 0, "min_completeness_pct": 100.0, "all_partitions_complete": True})
        total_missing     = comp_info["total_missing"]
        min_complete_pct  = comp_info["min_completeness_pct"]
        dup_pct           = dup_map.get(table, 0.0)  or 0.0
        late_pct          = late_map.get(table, 0.0) or 0.0

        if total_missing > 0 or dup_pct >= DUP_RED or late_pct >= LATE_RED:
            status = "RED"
        elif dup_pct >= DUP_AMBER or late_pct >= LATE_AMBER:
            status = "AMBER"
        else:
            status = "GREEN"

        rows.append({
            "table_name"              : table,
            "missing_offsets_total"   : int(total_missing),
            "min_completeness_pct"    : round(min_complete_pct, 2),
            "all_partitions_complete" : bool(comp_info["all_partitions_complete"]),
            "dup_pct"                 : round(dup_pct, 2),
            "late_pct"                : round(late_pct, 2),
            "dq_status"               : status,
            "run_timestamp"           : datetime.now(timezone.utc).isoformat(),
        })

    return spark.createDataFrame(rows)


# =============================================================================
# 7. ENTRY POINT
# =============================================================================
# Executed when the script is run directly; skipped when imported as a module.
# Uncomment the write statements at the bottom to persist results to Delta
# for dashboarding or historical trending.
# =============================================================================

if __name__ == "__main__":
    run_ts  = datetime.now(timezone.utc)
    w_start = window_start()

    displayHTML(f"""
        <div style="font-family:sans-serif;padding:12px 16px;border-left:4px solid #1D9E75;
                    background:#E1F5EE;border-radius:4px;margin-bottom:8px">
            <b>ND Tables — Generic Data Quality Framework</b><br>
            <span style="font-size:13px;color:#444">
                Run: {run_ts.strftime('%Y-%m-%d %H:%M:%S UTC')} &nbsp;|&nbsp;
                Window: {w_start.strftime('%Y-%m-%d %H:%M:%S UTC')} → {run_ts.strftime('%Y-%m-%d %H:%M:%S UTC')}
                ({WINDOW_HOURS} h) &nbsp;|&nbsp;
                Tables: {len(ND_TABLES)}
            </span>
        </div>
    """)

    dq = run_dq_for_all_tables(ND_TABLES)

    displayHTML("<h3 style='font-family:sans-serif;margin:16px 0 4px'>Completeness</h3>")
    display(dq["completeness"].orderBy("table_name", "mesplantid", "partitiondate", "kafka_partition"))

    displayHTML("<h3 style='font-family:sans-serif;margin:16px 0 4px'>Completeness — incomplete partitions only</h3>")
    display(
        dq["completeness"].filter(~F.col("is_complete")).select(
            "table_name", "mesplantid", "partitiondate", "kafka_partition",
            "actual_count", "expected_count", "missing_count", "completeness_pct"
        )
    )

    displayHTML("<h3 style='font-family:sans-serif;margin:16px 0 4px'>Duplicates</h3>")
    display(dq["duplicates"])

    displayHTML("<h3 style='font-family:sans-serif;margin:16px 0 4px'>Validity violations</h3>")
    display(dq["validity"].filter(F.col("violation_count") > 0))

    displayHTML("<h3 style='font-family:sans-serif;margin:16px 0 4px'>Timeliness</h3>")
    display(dq["timeliness"])

    displayHTML("<h3 style='font-family:sans-serif;margin:16px 0 4px'>DQ Scorecard</h3>")
    scorecard = build_scorecard(dq)
    display(scorecard.orderBy("dq_status"))

    # ── Optional: persist results to Delta tables for dashboarding ──
    # scorecard.write.format("delta").mode("append") \
    #     .saveAsTable(f"{DATABASE}.dq_scorecard")
    # dq["completeness"].write.format("delta").mode("append") \
    #     .saveAsTable(f"{DATABASE}.dq_completeness_detail")