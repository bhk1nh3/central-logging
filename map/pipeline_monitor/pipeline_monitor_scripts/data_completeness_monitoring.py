"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
from pyspark.sql import DataFrame, Window, SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType,
    DateType, IntegerType, DoubleType, ArrayType
)
from pyspark.sql.utils import AnalysisException
from datetime import datetime, timedelta, date
from functools import reduce
from concurrent.futures import ThreadPoolExecutor, as_completed
from delta.tables import DeltaTable
from common_functions import load_config, get_output_table_name, filter_pipelines
from logging_setup import setup_logging
from typing import Tuple

logger = setup_logging()


def get_schemas() -> Tuple[StructType, StructType, StructType]:
    """Define schemas for output tables."""

    aggregated_schema = StructType([
        StructField("pipeline", StringType(), True, {"comment": "Pipeline name"}),
        StructField("plant_name", StringType(), True, {"comment": "Plant name"}),
        StructField("sap_plant_id", StringType(), True, {"comment": "SAP plant id"}),
        StructField("table_name", StringType(), True, {"comment": "Table name"}),
        StructField("pipeline_process_date", DateType(), True, {"comment": "Date when records were processed"}),
        StructField("kafka_partition", IntegerType(), True, {"comment": "Kafka partition"}),
        StructField("actual_kafka_offsets_count", IntegerType(), True, {"comment": "Actual count of Kafka offsets"}),
        StructField("missing_kafka_offsets_count", IntegerType(), True, {"comment": "Count of missing Kafka offsets"}),
        StructField("completeness_percentage", DoubleType(), True, {"comment": "Data completeness percentage"}),
        StructField("insert_timestamp", TimestampType(), True, {"comment": "Record insertion timestamp"})
    ])

    details_schema = StructType([
        StructField("pipeline", StringType(), True, {"comment": "Pipeline name"}),
        StructField("plant_name", StringType(), True, {"comment": "Plant name"}),
        StructField("sap_plant_id", StringType(), True, {"comment": "SAP plant id"}),
        StructField("table_name", StringType(), True, {"comment": "Table name"}),
        StructField("pipeline_process_date", DateType(), True, {"comment": "Date when records were processed"}),
        StructField("kafka_partition", IntegerType(), True, {"comment": "Kafka partition"}),
        StructField("missing_kafka_offsets", IntegerType(), True, {"comment": "Individual missing Kafka offset"}),
        StructField("insert_timestamp", TimestampType(), True, {"comment": "Record insertion timestamp"})
    ])

    completeness_schema = StructType([
        StructField("sap_plant_id", StringType(), True),
        StructField("pipeline_process_date", DateType(), True),
        StructField("kafka_partition", IntegerType(), True),
        StructField("actual_count", IntegerType(), True),
        StructField("missing_count", IntegerType(), True),
        StructField("missing_offsets", ArrayType(IntegerType()), True),
        StructField("completeness_percentage", DoubleType(), True)
    ])

    return aggregated_schema, details_schema, completeness_schema


def schema_to_sql(schema: StructType) -> str:
    """Convert PySpark schema to SQL CREATE TABLE statement."""
    type_mapping = {
        "StringType": "STRING",
        "DateType": "DATE",
        "IntegerType": "INT",
        "DoubleType": "DOUBLE",
        "FloatType": "FLOAT",
        "TimestampType": "TIMESTAMP",
        "ArrayType(IntegerType())": "ARRAY<INT>"
    }
    columns = []
    for field in schema.fields:
        spark_type = type(field.dataType).__name__
        sql_type = type_mapping.get(spark_type, "STRING")
        comment = field.metadata.get("comment")
        if comment:
            columns.append(f"{field.name} {sql_type} COMMENT '{comment}'")
        else:
            columns.append(f"{field.name} {sql_type}")
    return ",\n        ".join(columns)


def create_monitoring_tables(
        spark: SparkSession,
        aggregated_output_table: str,
        details_output_table: str
) -> None:
    """Create monitoring tables if they don't exist."""

    AGGREGATED_SCHEMA, DETAILS_SCHEMA, _ = get_schemas()

    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {aggregated_output_table} (
        {schema_to_sql(AGGREGATED_SCHEMA)}
    )
    USING DELTA
    PARTITIONED BY (pipeline, sap_plant_id, table_name, pipeline_process_date)
    COMMENT 'Aggregated data completeness metrics per plant, partition, and date'
    """)
    logger.info(f"✅ Table ready: {aggregated_output_table}")

    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {details_output_table} (
        {schema_to_sql(DETAILS_SCHEMA)}
    )
    USING DELTA
    PARTITIONED BY (pipeline, sap_plant_id, pipeline_process_date)
    COMMENT 'Individual missing Kafka offsets for investigation'
    """)
    logger.info(f"✅ Table ready: {details_output_table}")


def apply_date_filter(
        df: DataFrame,
        date_col: str,
        granularity: str,
        pipeline: str,
        lookback_days: int = 2
) -> Tuple[DataFrame, date, date]:
    """Apply partition-friendly date filter."""

    today = date.today()
    end_date = today - timedelta(days=1)
    start_date = end_date - timedelta(days=lookback_days - 1)

    col_type = dict(df.dtypes).get(date_col, "string")

    if pipeline == "SMT":
        if granularity == "yearly":
            start_val = start_date.replace(month=1, day=1).strftime("%Y-%m-%d")
            end_val = end_date.replace(month=1, day=1).strftime("%Y-%m-%d")
        elif granularity == "monthly":
            start_val = start_date.replace(day=1).strftime("%Y-%m-%d")
            end_val = end_date.replace(day=1).strftime("%Y-%m-%d")
        else:  # daily
            start_val = start_date.strftime("%Y-%m-%d")
            end_val = end_date.strftime("%Y-%m-%d")
        filtered_df = df.filter(F.col(date_col).isin(start_val, end_val))
    else:
        if col_type == "timestamp":
            filtered_df = df.filter(F.to_date(F.col(date_col)).between(start_date, end_date))
        elif col_type == "date":
            filtered_df = df.filter(F.col(date_col).between(start_date, end_date))
        else:
            if granularity == "yearly":
                start_val, end_val = start_date.strftime("%Y"), end_date.strftime("%Y")
            elif granularity == "monthly":
                start_val, end_val = start_date.strftime("%Y-%m"), end_date.strftime("%Y-%m")
            else:  # daily
                start_val, end_val = start_date.strftime("%Y-%m-%d"), end_date.strftime("%Y-%m-%d")
            filtered_df = df.filter(F.col(date_col).isin(start_val, end_val))

    return filtered_df, start_date, end_date


def compute_kafka_offset_stats_mws(
        spark,
        input_table: str,
        granularity: str,
        plant_id_list: list,
        plant_id_column: str,
        pipeline_process_date: str,
        partition_column: str,
        kafka_offset: str,
        kafka_partition: str
) -> Tuple[DataFrame, DataFrame, date, date]:
    """
    MWS CENTRALIZED TOPIC ONLY.
    FIX: Group by (plant + partition + date) to get per-plant completeness.
    """
    logger.info(f"🔵 MWS CENTRALIZED: {input_table}")

    input_df = spark.table(input_table)
    input_df = input_df.filter(F.col(plant_id_column).isin(plant_id_list))

    filtered_df, start_date, end_date = apply_date_filter(
        input_df, partition_column, granularity, "MWS"
    )

    if kafka_partition not in filtered_df.columns:
        filtered_df = filtered_df.withColumn(kafka_partition, F.lit(0))

    base_df = (
        filtered_df
        .select(
            F.col(plant_id_column).alias("sap_plant_id"),
            F.to_date(F.col(pipeline_process_date)).alias("pipeline_process_date"),
            F.col(kafka_partition).cast("bigint").alias("kafka_partition"),
            F.col(kafka_offset).cast("bigint").alias("kafka_offset")
        )
        .filter(F.col("pipeline_process_date").between(start_date, end_date))
        .dropDuplicates(["sap_plant_id", "pipeline_process_date", "kafka_partition", "kafka_offset"])
    ).cache()

    plant_partitions_df = base_df.select("sap_plant_id", "kafka_partition").distinct()

    # THE CRITICAL FIX: Group by plant + partition + date
    stats_df = (
        base_df
        .groupBy("sap_plant_id", "pipeline_process_date", "kafka_partition")
        .agg(
            F.collect_set("kafka_offset").alias("actual_offsets"),
            F.countDistinct("kafka_offset").alias("actual_count"),
            F.max("kafka_offset").alias("max_offset"),
            F.min("kafka_offset").alias("min_offset")
        )
    )

    return stats_df, plant_partitions_df, start_date, end_date


def compute_kafka_offset_stats_dedicated(
        spark,
        pipeline: str,
        input_table: str,
        granularity: str,
        plant_id_list: list,
        plant_id_column: str,
        pipeline_process_date: str,
        partition_column: str,
        kafka_offset: str,
        kafka_partition: str
) -> Tuple[DataFrame, DataFrame, date, date]:
    """
    DEDICATED TOPICS (SMT, MATDB, etc.) - YOUR ORIGINAL LOGIC UNCHANGED.
    """
    logger.info(f"🟢 DEDICATED: {input_table}")

    input_df = spark.table(input_table)
    input_df = input_df.filter(F.col(plant_id_column).isin(plant_id_list))

    filtered_df, start_date, end_date = apply_date_filter(
        input_df, partition_column, granularity, pipeline
    )

    if kafka_partition not in filtered_df.columns:
        filtered_df = filtered_df.withColumn(kafka_partition, F.lit(0))

    base_df = (
        filtered_df
        .select(
            F.col(plant_id_column).alias("sap_plant_id"),
            F.to_date(F.col(pipeline_process_date)).alias("pipeline_process_date"),
            F.col(kafka_partition).cast("bigint").alias("kafka_partition"),
            F.col(kafka_offset).cast("bigint").alias("kafka_offset")
        )
        .filter(F.col("pipeline_process_date").between(start_date, end_date))
        .dropDuplicates(["sap_plant_id", "pipeline_process_date", "kafka_partition", "kafka_offset"])
    ).cache()

    # SMT plant merging (YOUR ORIGINAL CODE)
    if pipeline == "SMT":
        merge_map = {
            "3020": "3020-8640", "8640": "3020-8640",
            "369V": "369V-369W", "369W": "369V-369W"
        }
        mapping_expr = F.create_map([F.lit(x) for kv in merge_map.items() for x in kv])
        base_df = base_df.withColumn(
            "sap_plant_id",
            F.coalesce(mapping_expr[F.col("sap_plant_id")], F.col("sap_plant_id"))
        )

    plant_partitions_df = base_df.select("sap_plant_id", "kafka_partition").distinct()

    # Cross-day continuity (YOUR ORIGINAL CODE)
    window_spec = Window.partitionBy("sap_plant_id", "kafka_partition").orderBy("pipeline_process_date")

    stats_df = (
        base_df
        .groupBy("sap_plant_id", "pipeline_process_date", "kafka_partition")
        .agg(
            F.collect_set("kafka_offset").alias("actual_offsets"),
            F.countDistinct("kafka_offset").alias("actual_count"),
            F.max("kafka_offset").alias("max_offset"),
            F.min("kafka_offset").alias("current_min_offset")
        )
        .withColumn("prev_max_offset", F.lag(F.col("max_offset")).over(window_spec))
        .withColumn("min_offset",
                    F.when(F.col("prev_max_offset").isNotNull(), F.col("prev_max_offset") + 1)
                    .otherwise(F.col("current_min_offset"))
                    )
        .filter(F.col("pipeline_process_date") != F.lit(start_date))
    )

    return stats_df, plant_partitions_df, start_date, end_date


def compute_offset_completeness(
        stats_df: DataFrame,
        pipeline_name: str
) -> DataFrame:
    """
    Calculate completeness and identify missing offsets.

    Formula:
        expected_count = max_offset - min_offset + 1
        completeness = (actual_count / expected_count) * 100
        missing_offsets = sequence(min, max) - actual_offsets
    """
    logger.info(f"🔢 Computing completeness for {pipeline_name}")

    # MWS uses same-day min, others use cross-day adjusted min
    if pipeline_name == "MWS":
        stats_df = stats_df.withColumn("effective_min_offset", F.col("min_offset"))
    else:
        stats_df = stats_df.withColumn("effective_min_offset", F.col("min_offset"))

    result_df = (
        stats_df
        .withColumn("expected_count",
                    F.when(
                        F.col("effective_min_offset").isNotNull() & F.col("max_offset").isNotNull(),
                        F.col("max_offset") - F.col("effective_min_offset") + 1
                    ).otherwise(F.col("actual_count"))
                    )
        .withColumn("missing_offsets",
                    F.when(
                        (F.col("expected_count") > F.col("actual_count")) &
                        (F.col("expected_count") <= 1000000),
                        F.array_except(
                            F.sequence(F.col("effective_min_offset"), F.col("max_offset")),
                            F.col("actual_offsets")
                        )
                    ).otherwise(F.array())
                    )
        .withColumn("missing_count",
                    F.when(F.col("missing_offsets").isNull(), F.lit(0))
                    .otherwise(F.size("missing_offsets"))
                    )
        .withColumn("completeness_percentage",
                    F.when(F.col("expected_count") > 0,
                           F.round((F.col("actual_count") / F.col("expected_count")) * 100, 2)
                           ).otherwise(F.lit(100.0))
                    )
        .select(
            "sap_plant_id",
            "pipeline_process_date",
            "kafka_partition",
            F.col("actual_count").cast("int").alias("actual_count"),
            F.col("missing_count").cast("int").alias("missing_count"),
            "missing_offsets",
            "completeness_percentage"
        )
    )

    # Log samples
    sample = result_df.limit(5).collect()
    for row in sample:
        logger.info(f"   {row.sap_plant_id} P{row.kafka_partition} {row.pipeline_process_date}: "
                    f"{row.actual_count} offsets, {row.completeness_percentage}% complete")

    return result_df


def compute_full_missing_record(
        spark: SparkSession,
        stats_df: DataFrame,
        plant_partitions_df: DataFrame,
        start_date: date,
        end_date: date
) -> DataFrame:
    """Identify dates with NO data for a (plant, partition) combination."""

    _, _, COMPLETENESS_SCHEMA = get_schemas()

    date_df = (
        spark.range(1)
        .select(F.sequence(F.lit(start_date), F.lit(end_date)).alias("dates"))
        .withColumn("pipeline_process_date", F.explode("dates"))
        .filter(F.col("pipeline_process_date") != F.lit(start_date))
        .drop("dates")
    )

    calendar_df = plant_partitions_df.crossJoin(date_df)

    full_missing_df = (
        calendar_df
        .join(
            stats_df.select("sap_plant_id", "pipeline_process_date", "kafka_partition", "actual_offsets"),
            ["sap_plant_id", "pipeline_process_date", "kafka_partition"],
            "left"
        )
        .filter(F.col("actual_offsets").isNull())
        .withColumn("actual_count", F.lit(0).cast("int"))
        .withColumn("missing_offsets", F.array().cast("array<int>"))
        .withColumn("missing_count", F.lit(0).cast("int"))
        .withColumn("completeness_percentage", F.lit(0.0))
        .select(
            "sap_plant_id",
            "pipeline_process_date",
            F.col("kafka_partition").cast("int").alias("kafka_partition"),
            "actual_count",
            "missing_count",
            "missing_offsets",
            "completeness_percentage"
        )
    )

    missing_count = full_missing_df.count()
    if missing_count > 0:
        logger.warning(f"⚠️ Found {missing_count} full-day missing records")

    if full_missing_df.limit(1).count() == 0:
        return spark.createDataFrame([], COMPLETENESS_SCHEMA)

    return full_missing_df


def add_merged_plants(
        plant_mapping_df: DataFrame,
        spark: SparkSession,
        pipeline_name: str
) -> DataFrame:
    """Add merged plant entries for SMT pipeline."""

    if pipeline_name != "SMT":
        return plant_mapping_df

    merged_plants = [
        ("3020-8640", "CEAP-JUP"),
        ("369V-369W", "SZHP-WUJ")
    ]
    merged_df = spark.createDataFrame(merged_plants, ["sap_plant_id", "plant_name"])
    return plant_mapping_df.unionByName(merged_df)


def calculate_completeness_metrics_for_tables(
    spark,
    pipeline_name: str,
    input_table: str,
    granularity: str,
    plant_id_column: str,
    included_plants: list,
    pipeline_process_date: str,
    partition_column: str,
    kafka_partition: str,
    kafka_offset: str,
    plant_mapping_df: DataFrame
) -> Tuple[DataFrame, DataFrame]:
    """
    ONLY CHANGE: Route to correct function based on pipeline.
    """
    AGGREGATED_SCHEMA, DETAILS_SCHEMA, _ = get_schemas()

    try:
        # ROUTING LOGIC - THE ONLY CHANGE HERE
        if pipeline_name == "MWS":
            stats_df, plant_partitions_df, start_date, end_date = compute_kafka_offset_stats_mws(
                spark=spark,
                input_table=input_table,
                granularity=granularity,
                plant_id_list=included_plants,
                plant_id_column=plant_id_column,
                pipeline_process_date=pipeline_process_date,
                partition_column=partition_column,
                kafka_offset=kafka_offset,
                kafka_partition=kafka_partition
            )
        else:
            stats_df, plant_partitions_df, start_date, end_date = compute_kafka_offset_stats_dedicated(
                spark=spark,
                pipeline=pipeline_name,
                input_table=input_table,
                granularity=granularity,
                plant_id_list=included_plants,
                plant_id_column=plant_id_column,
                pipeline_process_date=pipeline_process_date,
                partition_column=partition_column,
                kafka_offset=kafka_offset,
                kafka_partition=kafka_partition
            )

        # REST OF YOUR ORIGINAL CODE - NO CHANGES
        if stats_df.limit(1).count() == 0:
            logger.warning(f"No data for {input_table}")
            return (
                spark.createDataFrame([], AGGREGATED_SCHEMA),
                spark.createDataFrame([], DETAILS_SCHEMA)
            )

        completeness_df = compute_offset_completeness(stats_df, pipeline_name).cache()
        full_missing_df = compute_full_missing_record(
            spark, stats_df, plant_partitions_df, start_date, end_date
        ).cache()

        union_df = completeness_df.unionByName(full_missing_df)

        updated_plant_mapping = add_merged_plants(plant_mapping_df, spark, pipeline_name)
        union_df = union_df.join(F.broadcast(updated_plant_mapping), "sap_plant_id", "left")

        agg_df = (
            union_df.select(
                F.lit(pipeline_name).alias("pipeline"),
                F.coalesce(F.col("plant_name"), F.col("sap_plant_id")).alias("plant_name"),
                "sap_plant_id",
                F.lit(input_table).alias("table_name"),
                "pipeline_process_date",
                F.col("kafka_partition").cast("int").alias("kafka_partition"),
                F.col("actual_count").cast("int").alias("actual_kafka_offsets_count"),
                F.col("missing_count").cast("int").alias("missing_kafka_offsets_count"),
                "completeness_percentage"
            )
        )

        if pipeline_name == "SMT":
            agg_df = agg_df.filter(~F.col("sap_plant_id").isin(["3020", "8640", "369V", "369W"]))

        detail_df = (
            union_df
            .filter(F.col("missing_count") > 0)
            .filter(F.size("missing_offsets") > 0)
            .withColumn("missing_kafka_offsets", F.explode("missing_offsets"))
            .select(
                F.lit(pipeline_name).alias("pipeline"),
                F.coalesce(F.col("plant_name"), F.col("sap_plant_id")).alias("plant_name"),
                "sap_plant_id",
                F.lit(input_table).alias("table_name"),
                "pipeline_process_date",
                F.col("kafka_partition").cast("int").alias("kafka_partition"),
                F.col("missing_kafka_offsets").cast("int").alias("missing_kafka_offsets")
            )
        )

        return agg_df, detail_df

    except Exception as e:
        logger.error(f"Error: {pipeline_name}/{input_table}: {str(e)}")
        import traceback
        logger.error(traceback.format_exc())
        return (
            spark.createDataFrame([], AGGREGATED_SCHEMA),
            spark.createDataFrame([], DETAILS_SCHEMA)
        )


def process_all_pipeline_monitoring_data(
        spark: SparkSession,
        config: dict
) -> Tuple[DataFrame, DataFrame]:
    """Process all pipelines in parallel."""

    plants_config = config["plants"]
    included_plants = [p["sap_plant_id"] for p in plants_config.values()]

    plant_mapping_df = (
        spark.createDataFrame(
            [(p["sap_plant_id"], name) for name, p in plants_config.items()],
            ["sap_plant_id", "plant_name"]
        )
        .cache()
    )

    pipelines = filter_pipelines(config["pipelines"])

    all_agg, all_detail = [], []
    AGGREGATED_SCHEMA, DETAILS_SCHEMA, _ = get_schemas()

    def job_for_table(pipeline_name: str, table_info: dict, pipeline_info: dict):
        if not included_plants:
            return None, None
        try:
            return calculate_completeness_metrics_for_tables(
                spark=spark,
                pipeline_name=pipeline_name,
                input_table=table_info["name"],
                granularity=table_info.get("partition_type", pipeline_info.get("partition_type")),
                plant_id_column=pipeline_info.get("plant_id_column", "sap_plant_id"),
                included_plants=included_plants,
                pipeline_process_date=pipeline_info.get("pipeline_process_timestamp_column"),
                partition_column=pipeline_info.get(
                    "partition_column",
                    pipeline_info.get("pipeline_process_timestamp_column")
                ),
                kafka_partition=pipeline_info.get("kafka_partition_column", "kafka_partition"),
                kafka_offset=pipeline_info.get("kafka_offset_column", "kafka_offset"),
                plant_mapping_df=plant_mapping_df
            )
        except Exception as e:
            logger.warning(f"Job failed: {e}")
            return None, None

    with ThreadPoolExecutor(max_workers=6) as executor:
        futures = [
            executor.submit(job_for_table, pipeline_name, table, pipeline_info)
            for pipeline_name, pipeline_info in pipelines.items()
            for table in pipeline_info.get("tables", [])
        ]

        for future in as_completed(futures):
            try:
                agg, detail = future.result()
                if agg is not None and agg.limit(1).count() > 0:
                    all_agg.append(agg)
                if detail is not None and detail.limit(1).count() > 0:
                    all_detail.append(detail)
            except Exception as e:
                logger.error(f"Future failed: {e}")

    final_agg_df = (
        reduce(lambda x, y: x.unionByName(y, allowMissingColumns=True), all_agg)
        if all_agg else spark.createDataFrame([], AGGREGATED_SCHEMA)
    )

    final_detail_df = (
        reduce(lambda x, y: x.unionByName(y, allowMissingColumns=True), all_detail)
        if all_detail else spark.createDataFrame([], DETAILS_SCHEMA)
    )

    logger.info(f"📊 TOTAL: {final_agg_df.count()} agg, {final_detail_df.count()} detail")

    return final_agg_df, final_detail_df


def merge_into_tables(
        spark: SparkSession,
        df: DataFrame,
        output_table: str,
        aggregated_output_table: str
) -> None:
    """Merge into Delta tables."""

    delta_table = DeltaTable.forName(spark, output_table)

    existing_schema = delta_table.toDF().schema
    for field in existing_schema:
        if field.name in df.columns:
            df = df.withColumn(field.name, F.col(field.name).cast(field.dataType))

    if output_table == aggregated_output_table:
        key_cols = [
            "pipeline", "plant_name", "sap_plant_id",
            "pipeline_process_date", "table_name", "kafka_partition"
        ]
    else:
        key_cols = [
            "pipeline", "plant_name", "sap_plant_id",
            "pipeline_process_date", "table_name", "kafka_partition",
            "missing_kafka_offsets"
        ]

    merge_condition = " AND ".join([f"target.{c} = source.{c}" for c in key_cols])

    logger.info(f"🔄 Merging into {output_table}")

    (
        delta_table.alias("target")
        .merge(source=df.alias("source"), condition=merge_condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )


def write_to_output_tables(
        spark: SparkSession,
        aggregated_output_table: str,
        details_output_table: str,
        final_agg_df: DataFrame,
        final_detail_df: DataFrame
) -> None:
    """Write to Delta tables."""

    tables_to_write = [
        (final_agg_df, aggregated_output_table),
        (final_detail_df, details_output_table)
    ]
    insert_ts = datetime.now()

    for df, output_table in tables_to_write:
        df = df.withColumn("insert_timestamp", F.lit(insert_ts).cast("timestamp"))
        df.cache()

        if output_table == details_output_table:
            df = df.filter(F.col("missing_kafka_offsets").isNotNull())

        if df.limit(1).count() == 0:
            logger.info(f"⏭️ Skipping {output_table} - no records")
            continue

        table_exists = True
        try:
            spark.table(output_table)
        except AnalysisException:
            table_exists = False

        if not table_exists:
            df.write.format("delta").mode("append").saveAsTable(output_table)
            logger.info(f"📝 Initial load: {output_table}")
            continue

        merge_into_tables(spark, df, output_table, aggregated_output_table)


def main() -> None:
    """Main function."""

    log_start_time = datetime.now()
    logger.info(f"🚀 Script started: {log_start_time}")

    spark = SparkSession.builder.getOrCreate()

    config = load_config("plant_config.yml")
    aggregated_output_table = get_output_table_name(config, config_key="AGGREGATED_OUTPUT_TABLE")
    details_output_table = get_output_table_name(config, config_key="DETAILS_OUTPUT_TABLE")

    create_monitoring_tables(spark, aggregated_output_table, details_output_table)
    final_agg_df, final_detail_df = process_all_pipeline_monitoring_data(spark, config)
    write_to_output_tables(spark, aggregated_output_table, details_output_table, final_agg_df, final_detail_df)

    log_end_time = datetime.now()
    logger.info(f"✅ Completed: {log_end_time}")
    logger.info(f"⏱️ Duration: {log_end_time - log_start_time}")


if __name__ == "__main__":
    main()