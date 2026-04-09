"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
from pyspark.sql import DataFrame, Window, functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DateType, IntegerType, DoubleType, ArrayType
from pyspark.sql.utils import AnalysisException
from datetime import datetime, timedelta, date
from functools import reduce
from concurrent.futures import ThreadPoolExecutor, as_completed
from delta.tables import DeltaTable
from common_functions import load_config, get_output_table_name, filter_pipelines
from logging_setup import setup_logging
from typing import Tuple

logger = setup_logging()

def get_schemas() -> tuple[StructType, StructType, StructType] :
    """
    Defining schemas of the output tables.
    The following columns are fetched from the pipelines : pipeline, sap_plant_id, table_name, pipeline_process_date
    plant_name is fetched after mapping with sap_plant_id in plant_config.yml
    """
    aggregated_schema = StructType([
        StructField("pipeline", StringType(), True, {"comment": "Pipeline name"}),
        StructField("plant_name", StringType(), True, {"comment": "Plant name"}),
        StructField("sap_plant_id", StringType(), True, {"comment": "SAP plant id"}),
        StructField("table_name", StringType(), True, {"comment": "Table name"}),
        StructField("pipeline_process_date", DateType(), True, {"comment": "Date when records were processed by the pipeline"}),
        StructField("kafka_partition",IntegerType(),True,{"comment": "Kafka partition"}),
        StructField("actual_kafka_offsets_count",IntegerType(),True,{"comment": "Expected count of Kafka offsets"}),
        StructField("missing_kafka_offsets_count", IntegerType(), True, {"comment": "Count of missing Kafka offsets"}),
        StructField("completeness_percentage",DoubleType(),True,{"comment": "Data completeness percentage"}),
        StructField("insert_timestamp", TimestampType(), True, {"comment": "Record insertion timestamp"})
    ])

    details_schema = StructType([
        StructField("pipeline", StringType(), True, {"comment": "Pipeline name"}),
        StructField("plant_name", StringType(), True, {"comment": "Plant name"}),
        StructField("sap_plant_id", StringType(), True, {"comment": "SAP plant id"}),
        StructField("table_name", StringType(), True, {"comment": "Table name"}),
        StructField("pipeline_process_date", DateType(), True, {"comment": "Date when records were processed by the pipeline"}),
        StructField("kafka_partition",IntegerType(),True,{"comment": "Kafka partition"}),
        StructField("missing_kafka_offsets", IntegerType(), True, {"comment": "Missing Kafka offsets count"}),
        StructField("insert_timestamp", TimestampType(), True, {"comment": "Record insertion timestamp"})
    ])

    full_day_missing_schema = StructType([
        StructField("sap_plant_id", StringType(), True),
        StructField("pipeline_process_date", DateType(), True),
        StructField("kafka_partition", IntegerType(), True),
        StructField("actual_count", IntegerType(), True),
        StructField("missing_count", IntegerType(), True),
        StructField("missing_offsets", ArrayType(IntegerType()), True),
        StructField("completeness_percentage", DoubleType(), True)
    ])

    return aggregated_schema, details_schema, full_day_missing_schema

def schema_to_sql(schema: StructType) -> str:
    """
    Convert a PySpark schema to a SQL CREATE TABLE statement.
    @param schema: PySpark StructType schema from get_schemas()
    @return: SQL CREATE TABLE statement as a string.
    """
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

def create_monitoring_tables(spark,aggregated_output_table : str, details_output_table : str=None) -> None:
    """
    Create the monitoring tables if they don't exist.

    @param aggregated_output_table: Fully qualified Delta table name for aggregated data.
    @param details_output_table: Fully qualified Delta table name for details data. Optional for pivoting pipeline
    """
    AGGREGATED_SCHEMA, DETAILS_SCHEMA, _ = get_schemas()
    agg_columns_sql = schema_to_sql(AGGREGATED_SCHEMA)
    details_columns_sql = schema_to_sql(DETAILS_SCHEMA)

    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {aggregated_output_table} (
        {agg_columns_sql}
    )
    USING DELTA
    PARTITIONED BY (pipeline, sap_plant_id, table_name, pipeline_process_date)
    COMMENT 'Table contains aggregated data for completeness dashboard'
    """)

    logger.info(f"Monitoring table created or already exists: {aggregated_output_table}")

    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {details_output_table} (
        {details_columns_sql}
    )
    USING DELTA
    PARTITIONED BY (pipeline, sap_plant_id, pipeline_process_date)
    COMMENT 'Table contains missing Kafka offsets per plant, pipeline, and table'
    """)

    logger.info(f"Monitoring table created or already exists: {details_output_table}")

def apply_date_filter(
        df: DataFrame,
        date_col: str,
        granularity: str,
        pipeline: str,
        lookback_days: int = 2
) -> Tuple[DataFrame, date, date]:

    """
    Partition-friendly date filter.

    @param df : data read from input table
    @param date_col : partition column name
    @param granularity : partition type : daily, monthly, yearly
    @param pipeline : pipeline name
    @param lookback_days : number of days to get the date range

    returns filtered_df, start_date, end_date

    Window logic:
    - end_date   = today - 1
    - start_date = end_date - (lookback_days - 1)

    SMT tables:
        yearly  → yyyy-01-01
        monthly → yyyy-MM-01
        daily   → yyyy-MM-dd

    Non-SMT tables:
        yearly  → yyyy
        monthly → yyyy-MM
        daily   → yyyy-MM-dd
    """
    today = date.today()
    end_date = today - timedelta(days=1)
    start_date = end_date - timedelta(days=lookback_days - 1)

    col_type = dict(df.dtypes)[date_col]

    # SMT PIPELINE (normalized partitions)
    if pipeline == "SMT":

        if granularity == "yearly":
            start_val = start_date.replace(month=1, day=1).strftime("%Y-%m-%d")
            end_val = end_date.replace(month=1, day=1).strftime("%Y-%m-%d")

        elif granularity == "monthly":
            start_val = start_date.replace(day=1).strftime("%Y-%m-%d")
            end_val = end_date.replace(day=1).strftime("%Y-%m-%d")

        elif granularity == "daily":
            start_val = start_date.strftime("%Y-%m-%d")
            end_val = end_date.strftime("%Y-%m-%d")

        else:
            raise ValueError(f"Unsupported granularity: {granularity}")

        filtered_df = df.filter(F.col(date_col).isin(start_val, end_val))

    # NON-SMT PIPELINE
    else:

        # Timestamp column → convert to date, then range filter
        if col_type == "timestamp":
            filtered_df = df.filter(
                F.to_date(F.col(date_col)).between(start_date, end_date)
            )

        elif col_type == "date":
            filtered_df = df.filter(
                F.col(date_col).between(start_date, end_date)
            )

        else:
            if granularity == "yearly":
                start_val = start_date.strftime("%Y")
                end_val = end_date.strftime("%Y")

            elif granularity == "monthly":
                start_val = start_date.strftime("%Y-%m")
                end_val = end_date.strftime("%Y-%m")

            elif granularity == "daily":
                start_val = start_date.strftime("%Y-%m-%d")
                end_val = end_date.strftime("%Y-%m-%d")

            else:
                raise ValueError(f"Unsupported granularity: {granularity}")

            filtered_df = df.filter(F.col(date_col).isin(start_val, end_val))

    return filtered_df, start_date, end_date


def compute_kafka_offset_stats(
        pipeline: str,
        input_table: str,
        granularity: str,
        plant_id_list: list[str],
        plant_id_column: str,
        pipeline_process_date: str,
        partition_column: str,
        kafka_offset: str,
        kafka_partition: str,
) -> tuple[DataFrame, DataFrame, datetime.date, datetime.date]:
    """
    Compute min,max and actual kafka_offset count per day and partition

    @param pipeline: Pipeline name
    @param input_table: Source table name
    @param granularity : partition type, mentioned in config. ( yearly, monthly, daily )
    @param plant_id_list: List of plant IDs to include
    @param plant_id_column: Column name for plant ID
    @param pipeline_process_date: Timestamp/date column for pipeline processing
    @param partition_column : Partition year column name
    @param kafka_offset: Kafka offset column name
    @param kafka_partition : Kafka partition column name

    @return: DataFrame with stats [min, max, actual_count ], start_date and end_date

    """
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.optimizer.dynamicPartitionPruning", "true")
    spark.conf.set("spark.sql.shuffle.partitions", 25)

    # SMT plant ID mapping
    # TODO [PJASC-15658]: SMT - separate Multi plant events Kafka topic
    merge_map = {
        "3020": "3020-8640",
        "8640": "3020-8640",
        "369V": "369V-369W",
        "369W": "369V-369W"
    }
    mapping_expr = F.create_map([F.lit(x) for kv in merge_map.items() for x in kv])

    if not spark.catalog.tableExists(input_table):
        raise ValueError(f"Table {input_table} does not exist")

    input_df = spark.table(input_table)

    # Check if plant_id_column exists in the DataFrame
    if plant_id_column not in input_df.columns:
        logger.warning(f"Column {plant_id_column} not found in {input_table}. Available columns: {input_df.columns}")
        raise ValueError(f"Plant ID column '{plant_id_column}' not found in table {input_table}")

    # Filter by plant IDs
    input_df = input_df.filter(F.col(plant_id_column).isin(plant_id_list))

    filtered_df, start_date, end_date = apply_date_filter(input_df, partition_column, granularity, pipeline)

    # handling tables without kafka_partition
    if kafka_partition not in filtered_df.columns:
        logger.info(f"Column {kafka_partition} not found in {input_table}. Creating with 0 value.")
        filtered_df = filtered_df.withColumn(kafka_partition, F.lit(0))

    # using to_date() to maintain "pipeline_process_date" in date format for all pipelines
    base_df = (
        filtered_df
        .select(
            F.col(plant_id_column).alias("sap_plant_id"),
            F.to_date(F.col(pipeline_process_date)).alias("pipeline_process_date"),
            F.col(kafka_partition).cast("bigint").alias("kafka_partition"),
            F.col(kafka_offset).cast("bigint").alias("kafka_offset")
        )
        .filter(
            F.col("pipeline_process_date").between(start_date, end_date)
        )
        .dropDuplicates(
            ["sap_plant_id", "pipeline_process_date", "kafka_partition", "kafka_offset"]
        ).withColumn(
            "normalized_sap_plant_id",
            F.coalesce(
                mapping_expr[F.col("sap_plant_id")],
                F.col("sap_plant_id")
            )
        )
    ).cache()

    # For MWS pipeline, group by individual plant IDs (no merging needed)
    # For SMT pipeline, use normalized plant IDs
    agg_df = (
        base_df
        .groupBy(
            F.when(F.lit(pipeline == "SMT"), F.col("normalized_sap_plant_id"))
            .otherwise(F.col("sap_plant_id")).alias("sap_plant_id"),
            F.col("pipeline_process_date"),
            F.col("kafka_partition")
        )
        .agg(
            F.collect_set("kafka_offset").alias("actual_offsets"),
            F.countDistinct("kafka_offset").alias("actual_count"),
            F.max("kafka_offset").alias("max_offset"),
            F.min("kafka_offset").alias("current_min_offset")
        )
    )

    # Create a window specification for partitioning by 'sap_plant_id','kafka_partition' and ordering by 'pipeline_process_date' to compute min based on previous_dates
    window_spec = (
        Window
        .partitionBy("sap_plant_id", "kafka_partition")
        .orderBy("pipeline_process_date")
    )

    stats_df = (
        agg_df
        .withColumn(
            "prev_min_offset",
            F.lag(F.col("max_offset") + 1).over(window_spec)
        )
        .withColumn(
            "min_offset",
            F.coalesce(
                F.col("prev_min_offset"), F.col("current_min_offset")
            )
        )
    ).filter(F.col("pipeline_process_date") != F.lit(start_date))

    # required only for mapping the missing partitions in compute_full_missing_record() method.
    plant_partitions_df = (
        base_df
        .select("sap_plant_id", "kafka_partition")
        .distinct()
    )

    return stats_df, plant_partitions_df, start_date, end_date


def compute_offset_completeness(df: DataFrame, pipeline_name: str = None) -> DataFrame:
    """
    Computes missing offsets, missing count, and completeness percentage.

    For MWS consolidated topic: Uses ACTUAL offsets from current day only (no carry-over from previous day)
    For other pipelines: Uses traditional min/max offset calculation with lag

    @param df: stats_df with min_offset, max_offset, actual_offsets, actual_count
    @param pipeline_name: Name of the pipeline (to apply MWS-specific logic)
    @return: DataFrame containing missing offsets, missing count, and completeness percentage
    """

    # For MWS consolidated topic, use ONLY current day's actual min/max
    # For others, use prev_min_offset (carried over from previous day)
    if pipeline_name == "MWS":
        logger.info("MWS: Using current day's actual min/max offsets (no lag)")
        df = df.withColumn(
            "effective_min_offset",
            F.col("current_min_offset")  # Use ACTUAL min from current day
        )
    else:
        df = df.withColumn(
            "effective_min_offset",
            F.col("min_offset")  # Use lagged min (default behavior)
        )

    df = (
        df
        .withColumn(
            "expected_count",
            F.when(
                F.col("effective_min_offset").isNotNull() & F.col("max_offset").isNotNull(),
                F.col("max_offset") - F.col("effective_min_offset") + 1
            ).otherwise(F.lit(0))
        )
    )

    df = df.withColumn(
        "missing_offsets",
        F.when(
            F.col("expected_count") != F.col("actual_count"),
            F.array_except(
                F.sequence("effective_min_offset", "max_offset"),
                F.col("actual_offsets")
            )
        ).otherwise(F.array())
    )

    df = (
        df
        .withColumn("missing_count", F.size("missing_offsets"))
        .withColumn(
            "completeness_percentage",
            F.when(
                F.col("expected_count") > 0,
                F.round((F.col("actual_count") / F.col("expected_count")) * 100, 2)
            ).otherwise(F.lit(100.0))
        )
        .select(
            F.col("sap_plant_id"),
            F.col("pipeline_process_date"),
            F.col("kafka_partition"),
            F.col("actual_count"),
            F.col("missing_count"),
            F.col("missing_offsets"),
            F.col("completeness_percentage")
        )
    )

    return df

def aggregate_consolidated_topic_completeness(
        completeness_df: DataFrame,
        full_missing_df: DataFrame,
        pipeline_name: str
) -> DataFrame:
    """
    For MWS consolidated topic ONLY: aggregate completeness across all Kafka partitions per plant per day.
    CRITICAL FIX: Sums expected counts PER PARTITION first, then aggregates.
    This prevents inflating missing offsets by incorrectly calculating range across all partitions.

    For all other pipelines: return original union without modification.

    @param completeness_df: DataFrame with per-partition completeness
    @param full_missing_df: DataFrame with full-day missing records
    @param pipeline_name: Name of the pipeline
    @return: Aggregated DataFrame for MWS, original union for others
    """

    # For all pipelines except MWS, return the original union without any changes
    if pipeline_name != "MWS":
        return completeness_df.unionByName(full_missing_df)

    logger.info(f"MWS pipeline detected: aggregating completeness across all Kafka partitions per plant")

    # Union the two dataframes first
    union_df = completeness_df.unionByName(full_missing_df)

    # CRITICAL FIX: Calculate expected count PER PARTITION, then sum
    # This is done by summing actual_count + missing_count per partition
    aggregated_df = (
        union_df
        .groupBy("sap_plant_id", "pipeline_process_date")
        .agg(
            # Sum actual counts across all partitions (this is correct)
            F.sum("actual_count").alias("total_actual_count"),
            # Sum missing counts across all partitions (this is correct)
            F.sum("missing_count").alias("total_missing_count"),
            # Collect all missing offsets from all partitions
            F.flatten(F.collect_list("missing_offsets")).alias("all_missing_offsets"),
            # Count how many partitions this plant used (for debugging)
            F.countDistinct("kafka_partition").alias("num_partitions_used")
        )
        .withColumn(
            # CORRECT: Total expected = sum of (actual + missing) across partitions
            # NOT: max_offset - min_offset across all partitions
            "total_expected_count",
            F.col("total_actual_count") + F.col("total_missing_count")
        )
        .withColumn(
            # Calculate aggregated completeness percentage
            "completeness_percentage",
            F.when(
                F.col("total_expected_count") > 0,
                F.round((F.col("total_actual_count") / F.col("total_expected_count")) * 100, 2)
            ).otherwise(F.lit(100.0))
        )
        .withColumn(
            # Use -1 as kafka_partition to indicate "aggregated across all partitions"
            "kafka_partition", F.lit(-1)
        )
        .select(
            "sap_plant_id",
            "pipeline_process_date",
            "kafka_partition",
            F.col("total_actual_count").alias("actual_count"),
            F.col("total_missing_count").alias("missing_count"),
            F.col("all_missing_offsets").alias("missing_offsets"),
            "completeness_percentage"
        )
    )

    logger.info(f"MWS: Aggregated completeness across partitions for consolidated topic")
    return aggregated_df

def compute_full_missing_record(stats_df: DataFrame, plant_partitions_df: DataFrame, start_date:str, end_date:str) -> DataFrame:
    """
    Fetch the dates where the kafka offsets for the entire day and partition is missing [ no record in stats_df  ]
    @param stats_df: provides min and max kafka_offset

    @return: DataFrame containing missing dates and partition
    """
    _, _, FULL_MISSING_SCHEMA = get_schemas()

    date_df = (
        spark.range(1)
        .select(
            F.sequence(
                F.lit(start_date),F.lit(end_date)
            ).alias("dates")
        )
        .withColumn("pipeline_process_date", F.explode("dates"))
        .filter(F.col("pipeline_process_date") != F.lit(start_date))
        .drop("dates")
    )

    calendar_df = plant_partitions_df.crossJoin(date_df)

    full_missing_df = (
        calendar_df.join(
            stats_df,
            ["sap_plant_id", "pipeline_process_date", "kafka_partition"],
            "left"
        )
        .filter(F.col("actual_offsets").isNull())
        .withColumn("actual_count", F.lit(0))
        .withColumn("missing_offsets", F.array())
        .withColumn("missing_count", F.lit(0))
        .withColumn("completeness_percentage", F.lit(0))
    ).select(*FULL_MISSING_SCHEMA.fieldNames())

    return spark.createDataFrame([], FULL_MISSING_SCHEMA) if full_missing_df.limit(1).count() == 0 else full_missing_df

def add_merged_plants(plant_mapping_df: DataFrame, pipeline_name: str = None) -> DataFrame:
    """
    Adds merged plant rows to the existing plant_mapping_df.
    Only applies to SMT pipeline.

    @param plant_mapping_df (DataFrame): Original mapping DataFrame with columns ["sap_plant_id", "plant_name"]
    @param pipeline_name (str): Name of the pipeline (to determine if merging is needed)
    @return : Updated plant_mapping_df including merged plant rows (only for SMT)
    """

    # Only add merged plants for SMT pipeline
    if pipeline_name != "SMT":
        return plant_mapping_df

    # Create a set of unique merged rows (sap_plant_id, plant_name)
    merged_plant_ids = [
        ("3020-8640", "CEAP-JUP"),
        ("369V-369W", "SZHP-WUJ")
    ]

    # Convert to Spark DataFrame
    merged_df = spark.createDataFrame(merged_plant_ids, ["sap_plant_id", "plant_name"])

    # Union with original mapping_df
    updated_mapping_df = plant_mapping_df.unionByName(merged_df)

    return updated_mapping_df


def calculate_completeness_metrics_for_tables(
        pipeline_name: str,
        input_table: str,
        granularity: str,
        plant_id_column: str,
        included_plants: list[str],
        pipeline_process_date: str,
        partition_column: str,
        kafka_partition: str,
        kafka_offset: str,
        plant_mapping_df: DataFrame
) -> tuple[DataFrame, DataFrame]:
    """
    Process a single table for Kafka offset completeness monitoring.
    For MWS: aggregates completeness across all Kafka partitions.
    For all other pipelines: works exactly as before.
    """

    stats_df, plant_partitions_df, start_date, end_date = compute_kafka_offset_stats(
        pipeline=pipeline_name,
        input_table=input_table,
        granularity=granularity,
        plant_id_list=included_plants,
        plant_id_column=plant_id_column,
        pipeline_process_date=pipeline_process_date,
        partition_column=partition_column,
        kafka_partition=kafka_partition,
        kafka_offset=kafka_offset
    )

    # UPDATED: Pass pipeline_name to compute_offset_completeness
    completeness_df = compute_offset_completeness(stats_df, pipeline_name=pipeline_name).cache()
    compute_full_missing_df = compute_full_missing_record(stats_df, plant_partitions_df, start_date, end_date).cache()

    # Aggregate for MWS, union for others
    union_df = aggregate_consolidated_topic_completeness(
        completeness_df,
        compute_full_missing_df,
        pipeline_name
    )

    # Add merged plants only for SMT pipeline
    plant_mapping_df = add_merged_plants(plant_mapping_df, pipeline_name)

    agg_df = (
        union_df
        .join(F.broadcast(plant_mapping_df), "sap_plant_id")
        .select(
            F.lit(pipeline_name).alias("pipeline"),
            "plant_name",
            "sap_plant_id",
            F.lit(input_table).alias("table_name"),
            "pipeline_process_date",
            "kafka_partition",
            F.col("actual_count").alias("actual_kafka_offsets_count"),
            F.col("missing_count").alias("missing_kafka_offsets_count"),
            "completeness_percentage"
        )
    )

    # Filter out merged source plants only for SMT
    if pipeline_name == 'SMT':
        agg_df = agg_df.filter(~F.col("sap_plant_id").isin(["3020", "8640", "369V", "369W"]))

    detail_df = (
        union_df
        .filter(F.col("missing_count") > 0)
        .withColumn("missing_kafka_offsets", F.explode("missing_offsets"))
        .join(F.broadcast(plant_mapping_df), "sap_plant_id")
        .select(
            F.lit(pipeline_name).alias("pipeline"),
            "plant_name",
            "sap_plant_id",
            F.lit(input_table).alias("table_name"),
            "pipeline_process_date",
            F.col("kafka_partition"),
            "missing_kafka_offsets"
        )
    )

    # Filter out merged source plants only for SMT
    if pipeline_name == 'SMT':
        detail_df = detail_df.filter(~F.col("sap_plant_id").isin(["3020", "8640", "369V", "369W"]))

    return agg_df, detail_df

def process_all_pipeline_monitoring_data(config: dict) -> tuple[DataFrame, DataFrame]:

    """
    Process monitoring data for a given pipeline.
    @param config: Configuration dictionary containing pipeline details
    @return: Tuple of aggregated and detailed results DataFrames
    """
    plants_config = config["plants"]
    included_plants = [
        p["sap_plant_id"] for p in plants_config.values()
    ]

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
                pipeline_name=pipeline_name,
                input_table=table_info["name"],
                granularity=table_info.get("partition_type",pipeline_info.get("partition_type")),
                plant_id_column=pipeline_info.get("plant_id_column", "sap_plant_id"),
                included_plants=included_plants,
                pipeline_process_date=pipeline_info.get("pipeline_process_timestamp_column"),
                partition_column = pipeline_info.get("partition_column",pipeline_info.get("pipeline_process_timestamp_column")),
                kafka_partition=pipeline_info.get("kafka_partition_column", "kafka_partition"),
                kafka_offset=pipeline_info.get("kafka_offset_column", "kafka_offset"),
                plant_mapping_df=plant_mapping_df
            )
        except ValueError as e:
            logger.warning(str(e))
            return None, None

    # Submit jobs
    # A "future" is an object that represents the result of an asynchronous computation, like a placeholder that will hold the function’s output when ready.
    with ThreadPoolExecutor(max_workers=6) as executor:
        futures = [
            executor.submit(job_for_table, pipeline_name, table, pipeline_info)
            for pipeline_name, pipeline_info in pipelines.items()
            # Skip pipelines where tables is not defined or empty
            for table in pipeline_info.get("tables", [])
        ]

        for future in as_completed(futures):
            agg, detail = future.result()
            if agg is not None:
                all_agg.append(agg)
            if detail is not None:
                all_detail.append(detail)

    final_agg_df = (
        reduce(lambda x, y: x.unionByName(y, allowMissingColumns=True), all_agg)
        if all_agg else spark.createDataFrame([], AGGREGATED_SCHEMA)
    )

    final_detail_df = (
        reduce(lambda x, y: x.unionByName(y, allowMissingColumns=True), all_detail)
        if all_detail else spark.createDataFrame([], DETAILS_SCHEMA)
    )

    return final_agg_df, final_detail_df

def merge_into_tables(df : DataFrame, output_table: str, aggregated_output_table: str) -> None:
    """
    Performs MERGE operation into existing Delta tables and handles old data cleanup.

    @param df: DataFrame to be merged
    @param output_table: Name of the output table
    @param aggregated_output_table: Name of the aggregated output table
    @param date_col: Name of the date column
    @param cutoff_date: Date cutoff for old data cleanup
    """

    delta_table = DeltaTable.forName(spark, output_table)

    # Match data types to existing schema
    existing_schema = delta_table.toDF().schema
    for field in existing_schema:
        if field.name in df.columns:
            df = df.withColumn(field.name, F.col(field.name).cast(field.dataType))

    # Define merge keys
    if output_table == aggregated_output_table:
        key_cols = [
            "pipeline",
            "plant_name",
            "sap_plant_id",
            "pipeline_process_date",
            "table_name",
            "kafka_partition"
        ]
    else:
        key_cols = [
            "pipeline",
            "plant_name",
            "sap_plant_id",
            "pipeline_process_date",
            "table_name",
            "kafka_partition",
            "missing_kafka_offsets"
        ]

    merge_condition = " AND ".join([f"target.{c} = source.{c}" for c in key_cols])

    logger.info(f"Performing MERGE into {output_table}")

    (
        delta_table.alias("target")
        .merge(
            source=df.alias("source"),
            condition=merge_condition
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

def write_to_output_tables(aggregated_output_table : str, details_output_table : str, final_agg_df : DataFrame, final_detail_df : DataFrame) -> None:
    """
    Handles writing DataFrames to Delta tables.
    If the table does not exist, performs initial write.
    Otherwise, delegates merging to merge_into_tables().

    @param aggregated_output_table: Name of the aggregated output table
    @param details_output_table: Name of the details output table
    @param final_agg_df: DataFrame containing aggregated results
    @param final_detail_df: DataFrame containing detailed results
    """
    tables_to_write = [ (final_agg_df, aggregated_output_table), (final_detail_df, details_output_table) ]
    insert_ts = datetime.now()

    for df, output_table in tables_to_write:
        df = df.withColumn("insert_timestamp", F.lit(insert_ts).cast("timestamp"))
        df.cache()

        # Filter missing Kafka offsets only for details table
        if output_table == details_output_table:
            df = df.filter(F.col("missing_kafka_offsets").isNotNull())

        # Skip empty DataFrames
        if df.limit(1).count() == 0:
            logger.info(f"Skipping write for {output_table} as there are no records.")
            continue

        # Check if table exists
        table_exists = True
        try:
            spark.table(output_table)
        except AnalysisException:
            table_exists = False

        if not table_exists:
            # Initial full load
            df.write.format("delta").mode("append").saveAsTable(output_table)
            logger.info(f"Initial full load completed for {output_table}")
            continue

        # If table exists, perform merge
        merge_into_tables(df, output_table, aggregated_output_table)

def main() -> None:
    """
    Main function to orchestrate the data completeness monitoring process.
    Loads pipeline configuration, creates monitoring tables, processes data, and writes to output tables.
    """
    # Log start time
    log_start_time = datetime.now()
    logger.info(f"Script started at: {log_start_time}")

    # Load config, create tables, process data, and write to output tables
    config = load_config("plant_config.yml")
    aggregated_output_table = get_output_table_name(config, config_key="AGGREGATED_OUTPUT_TABLE")
    details_output_table = get_output_table_name(config, config_key="DETAILS_OUTPUT_TABLE")
    create_monitoring_tables(spark,aggregated_output_table,details_output_table)
    final_agg_df, final_detail_df = process_all_pipeline_monitoring_data(config)
    write_to_output_tables(aggregated_output_table,details_output_table,final_agg_df,final_detail_df)

    # Log end time
    log_end_time = datetime.now()
    logger.info(f"Script completed at: {log_end_time}")

    # calculate the total duration of the script
    duration = log_end_time - log_start_time
    logger.info(f"Execution completed in : {duration}")

if __name__ == "__main__":
    main()