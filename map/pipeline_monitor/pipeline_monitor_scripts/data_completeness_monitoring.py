"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import os
import yaml
from pyspark.sql import DataFrame, Window, functions as F
from datetime import datetime, timedelta, date
from logging_setup import setup_logging
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DateType, IntegerType, DoubleType
from delta.tables import DeltaTable
from functools import reduce
from concurrent.futures import ThreadPoolExecutor, as_completed
from pyspark.sql.utils import AnalysisException

logger = setup_logging()

def load_pipeline_config(filename: str = "plant_config.yml") -> dict:
    """
    Load the pipeline configuration from a YAML file.

    @param filename: Name of the YAML configuration file (default: 'plant_config.yml').
    @return: Dictionary containing the pipeline configuration.
    """
    parent_dir = os.path.dirname(os.getcwd())
    yaml_path = os.path.join(parent_dir, "config", filename)

    with open(yaml_path, "r") as f:
        config = yaml.safe_load(f)
    return config

def get_output_table_names(config: dict) -> list:
    """
    Build the fully qualified output table name using the catalog and config.

    @param config: Dictionary containing the configuration with 'AGGREGATED_OUTPUT_TABLE' and 'DETAILS_OUTPUT_TABLE' keys.
    @return: Fully qualified Delta table name as a string.
    """
    catalog = os.getenv("DATABRICKS_CATALOG_NAME")
    if catalog:
        logger.info(f"Catalog used from env: {catalog}")
    else:
        logger.error("DATABRICKS_CATALOG_NAME not set.")

    output_tables = [f"{catalog}.{config['AGGREGATED_OUTPUT_TABLE']}",f"{catalog}.{config['DETAILS_OUTPUT_TABLE']}"]

    return output_tables

def get_schemas() -> tuple[StructType, StructType] :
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
        StructField("gap_type", StringType(), True, {"comment": "Distinguish between internal and boundary Kafka offsets"}),
        StructField("actual_kafka_offsets_count",IntegerType(),True,{"comment": "Expected count of Kafka offsets"}),
        StructField("missing_kafka_offsets_count", IntegerType(), True, {"comment": "Count of missing Kafka offsets"}),
        StructField("missing_percentage",DoubleType(),True,{"comment": "Data missing percentage"}),
        StructField("insert_timestamp", TimestampType(), True, {"comment": "Record insertion timestamp"})
    ])

    details_schema = StructType([
        StructField("pipeline", StringType(), True, {"comment": "Pipeline name"}),
        StructField("plant_name", StringType(), True, {"comment": "Plant name"}),
        StructField("sap_plant_id", StringType(), True, {"comment": "SAP plant id"}),
        StructField("table_name", StringType(), True, {"comment": "Table name"}),
        StructField("pipeline_process_date", DateType(), True, {"comment": "Date when records were processed by the pipeline"}),
        StructField("kafka_partition",IntegerType(),True,{"comment": "Kafka partition"}),
        StructField("gap_type", StringType(), True, {"comment": "Distinguish between internal and boundary Kafka offsets"}),
        StructField("missing_kafka_offsets", IntegerType(), True, {"comment": "Missing Kafka offsets count"}),
        StructField("insert_timestamp", TimestampType(), True, {"comment": "Record insertion timestamp"})
    ])

    return aggregated_schema, details_schema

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
        "TimestampType": "TIMESTAMP"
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

def create_monitoring_tables(config : dict, aggregated_output_table : str, details_output_table : str) -> None:
    """
    Create the monitoring tables if they don't exist.

    @param config: Dictionary containing the configuration with 'AGGREGATED_OUTPUT_TABLE' and 'DETAILS_OUTPUT_TABLE' keys.
    @param aggregated_output_table: Fully qualified Delta table name for aggregated data.
    @param details_output_table: Fully qualified Delta table name for details data.
    """
    AGGREGATED_SCHEMA, DETAILS_SCHEMA = get_schemas()
    agg_columns_sql = schema_to_sql(AGGREGATED_SCHEMA)
    details_columns_sql = schema_to_sql(DETAILS_SCHEMA)

    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {aggregated_output_table} (
        {agg_columns_sql}
    )
    USING DELTA
    PARTITIONED BY (pipeline, sap_plant_id, pipeline_process_date)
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

def compute_kafka_offset_stats(pipeline: str,input_table: str, plant_id_list: list[str], plant_id_column: str,
                        pipeline_process_date: str, partition_year: str, kafka_offset: str, kafka_partition: str,
                        ) -> DataFrame:
    """
    Compute min,max and actual kafka_offset count per day and partition

    @param pipeline: Pipeline name
    @param input_table: Source table name
    @param plant_id_list: List of plant IDs to include
    @param plant_id_column: Column name for plant ID
    @param pipeline_process_date: Timestamp/date column for pipeline processing
    @param kafka_offset: Kafka offset column name
    @param kafka_partition : Kafka partition column name
    
    @return: DataFrame with stats [min, max, actual_count ], start_date and end_date

    """
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.optimizer.dynamicPartitionPruning", "true")
    spark.conf.set("spark.sql.shuffle.partitions", 25)

    end_date = datetime.now().date() - timedelta(days=1)
    start_date = end_date - timedelta(days=3)

    # merge_map is used to map SMT plant IDs to their corresponding normalized values
    merge_map = {
        "3020": "CEAP-JUP",
        "8640": "CEAP-JUP",
        "369V": "SZHP-WUJ",
        "369W": "SZHP-WUJ"
    }

    mapping_expr = F.create_map([F.lit(x) for kv in merge_map.items() for x in kv])

    """
    This query reads data from the input Delta table, filters it by plant and date range,
    normalizes plant IDs (for SMT pipelines) using predefined mappings, and aggregates
    Kafka offsets per plant and processing date.
    """

    year_list = [start_date.year,end_date.year]

    input_table_df = (
        spark.table(input_table)
        .filter(F.year(F.col(partition_year)).isin(year_list))
    )

    # handling tables without kafka_partition
    if kafka_partition not in input_table_df.columns:
        logger.info(f"Column {kafka_partition} not found in {input_table}. Creating with 0 value.")
        input_table_df = input_table_df.withColumn(kafka_partition, F.lit(0))

    # using to_date() to maintain "pipeline_process_date" in date format for all pipelines
    grouped_df = (
        input_table_df
        .select(
            F.col(plant_id_column).alias("sap_plant_id"),
            F.to_date(F.col(pipeline_process_date)).alias("pipeline_process_date"),
            F.col(kafka_partition).cast("int").alias("kafka_partition"),
            F.col(kafka_offset).cast("int").alias("kafka_offset")
        )
        .filter(
            (F.col("sap_plant_id").isin(plant_id_list)) &
            (F.col("pipeline_process_date").between(F.lit(start_date), F.lit(end_date)))
        )
        .dropDuplicates(["sap_plant_id", "pipeline_process_date", "kafka_partition", "kafka_offset"])
        .withColumn(
            "normalized_sap_plant_id",
            F.when(
                F.lit(pipeline == "SMT") & F.col("sap_plant_id").isin(*merge_map.keys()),
                mapping_expr[F.col("sap_plant_id")]
            ).otherwise(F.col("sap_plant_id"))
        )
        .groupBy(
            F.when(F.lit(pipeline == "SMT"), F.col("normalized_sap_plant_id"))
            .otherwise(F.col("sap_plant_id")).alias("sap_plant_id"),
            "pipeline_process_date",
            "kafka_partition"
        )
        .agg(
            F.collect_set("kafka_offset").alias("actual_offsets"),
            F.min("kafka_offset").alias("min_offset"),
            F.max("kafka_offset").alias("max_offset")
        )
    ).cache()

    return grouped_df,start_date,end_date

def compute_internal_gaps(grouped_df: DataFrame) -> DataFrame:
    """
    Checks the condition to identify missing Kafka offsets within a day and computes them using the sequence [min, max].
    @param grouped_df: provides min and max kafka_offset

    @return: DataFrame containing missing kafka_offsets between min and max
    """
    return (
        grouped_df
        .withColumn("expected", F.expr("sequence(min_offset, max_offset)"))
        .withColumn("missing_offsets", F.array_except("expected", "actual_offsets"))
        .filter(F.size("missing_offsets") > 0)
        .withColumn("gap_type", F.lit("internal"))
        .withColumn("actual_offsets_count", F.size("actual_offsets"))
        .select("sap_plant_id", "pipeline_process_date", "kafka_partition",
                "actual_offsets_count", "gap_type", "missing_offsets")
    )

def compute_boundary_gaps(grouped_df: DataFrame) -> DataFrame:
    """
    Checks for missing data between dates [yesterday-1,yesterday] and computes missing Kafka offsets using sequence(prev_max_offset + 1 to min_offset − 1).
    @param grouped_df: provides min and max kafka_offset

    @return: DataFrame containing missing kafka_offsets between max+1 and min-1
    """

    #Compute prev_max_offset
    w = Window.partitionBy("sap_plant_id", "kafka_partition").orderBy("pipeline_process_date")

    return (
        grouped_df
        .withColumn("prev_max_offset", F.lag("max_offset").over(w))
        .filter(
            (F.col("prev_max_offset").isNotNull()) &
            (F.col("prev_max_offset") + 1 != F.col("min_offset"))
        )
        .withColumn("missing_offsets", F.expr("sequence(prev_max_offset + 1, min_offset - 1)"))
        .filter(F.size("missing_offsets") > 0)
        .withColumn("gap_type", F.lit("boundary"))
        .withColumn("actual_offsets_count", F.size("actual_offsets"))
        .select("sap_plant_id", "pipeline_process_date", "kafka_partition",
                "actual_offsets_count", "gap_type", "missing_offsets")
    )

def compute_full_missing_gaps(grouped_df: DataFrame, calendar_df: DataFrame) -> DataFrame:
    """
    Fetch the dates where the kafka offsets for the entire day and partition is missing [ 100% missing condition ]
    @param grouped_df: provides min and max kafka_offset
    @param calendar_df : contains all the dates between start_date and end_date

    @return: DataFrame containing missing dates
    """
    cols = ["sap_plant_id","pipeline_process_date","kafka_partition","actual_offsets_count","gap_type","missing_offsets"]

    return (
        calendar_df.join(
            grouped_df,
            ["sap_plant_id", "pipeline_process_date", "kafka_partition"],
            "left"
        )
        .filter(F.col("actual_offsets").isNull())
        .withColumn("gap_type", F.lit("full_day"))
        .withColumn("actual_offsets_count", F.lit(0))
        .withColumn("missing_offsets", F.array())
        .select(*cols)
    )

def compute_no_missing_gaps(grouped_df: DataFrame, combined_gaps_df: DataFrame) -> DataFrame:
    """
    Computes Kafka offsets for dates with complete data [ 0% missing condition ]
    @param grouped_df: provides min and max kafka_offset
    @param combined_gaps_df : contains all the dates, partition with internal and boundary gaps

    @return: DataFrame containing no missing kafka_offsets

    """
    cols = ["sap_plant_id","pipeline_process_date","kafka_partition","actual_offsets_count","gap_type","missing_offsets"]

    grouped_df = grouped_df.withColumn(
        "expected_offsets_count",F.col("max_offset") - F.col("min_offset") + F.lit(1)
    ).filter(
        F.col("expected_offsets_count") == F.size("actual_offsets")
    )

    return (
        grouped_df.join(
            combined_gaps_df.select("sap_plant_id","pipeline_process_date","kafka_partition"),
            ["sap_plant_id","pipeline_process_date","kafka_partition"],
            "left_anti"
        )
        .withColumn("gap_type", F.lit("no_missing"))
        .withColumn("missing_offsets", F.array())
        .withColumn("actual_offsets_count", F.size("actual_offsets"))
        .select(*cols)
    )

def get_missing_kafka_offset(
        pipeline: str,
        input_table: str,
        plant_id_list: list[str],
        plant_id_column: str,
        pipeline_process_date: str,
        partition_year: str,
        kafka_partition: str,
        kafka_offset: str
) -> DataFrame:
    """
    Kafka offset missing calculator.
    Uses array-based missing offset detection.

    @param pipeline: Pipeline name
    @param input_table: Source table name
    @param plant_id_list: List of plant IDs to include
    @param plant_id_column: Column name for plant ID
    @param pipeline_process_date: Timestamp/date column for pipeline processing
    @param kafka_offset: Kafka offset column name

    @return: DataFrame with missing metrics and missing offsets array
    """

    # 1. Aggregate Kafka offsets to compute min, max, and actual count per plant, date, and partition
    grouped_df,start_date,end_date = compute_kafka_offset_stats(
        pipeline,input_table, plant_id_list, plant_id_column,
        pipeline_process_date,partition_year, kafka_offset, kafka_partition
    )

    # 2. Fetch internal and boundary Kafka offset gaps
    internal_df = compute_internal_gaps(grouped_df)
    boundary_df = compute_boundary_gaps(grouped_df)

    # 3. Combine both detected gap records
    combined_gaps_df = internal_df.unionByName(boundary_df)

    cols = ["sap_plant_id","pipeline_process_date","kafka_partition","actual_offsets_count","gap_type","missing_offsets"]

    date_df = (
        spark.range(1)
        .select(F.sequence(F.lit(start_date), F.lit(end_date)).alias("dates"))
        .withColumn("pipeline_process_date", F.explode("dates"))
        .drop("dates")
    )

    plants_df     = grouped_df.select("sap_plant_id").distinct()
    partitions_df = grouped_df.select("kafka_partition").distinct()

    calendar_df = plants_df.crossJoin(partitions_df).crossJoin(date_df)

    # 4. Generate full-day missing gaps using a complete plant–partition–date calendar
    df_full_missing = compute_full_missing_gaps(grouped_df,calendar_df)

    # 5. Identify dates with no missing Kafka offsets
    df_no_missing = compute_no_missing_gaps(grouped_df,combined_gaps_df)

    # final union
    final_df = (
        combined_gaps_df.select(*cols)
        .unionByName(df_full_missing)
        .unionByName(df_no_missing)
    )

    # 6. Compute the count of missing Kafka offsets
    final_df = final_df.withColumn("missing_offsets_count", F.size("missing_offsets"))

    # 7. Calculate missing percentage based on gap type
    final_df = (
        final_df
        .withColumn(
            "missing_percentage",
            F.when(F.col("gap_type") == "no_missing", F.lit(0))
            .when(F.col("gap_type") == "full_day", F.lit(100))
            .otherwise(
                F.round(
                    (F.col("missing_offsets_count") * 100.0) /
                    (F.col("missing_offsets_count") + F.col("actual_offsets_count")),
                    2
                )
            )
        )
    )

    return final_df

def calculate_missing_metrics_for_tables(pipeline_name : str, input_table : str, plant_id_column : str, included_plants : list[str],
                  excluded_plants : list[str], pipeline_process_date : str,partition_year : str, kafka_partition: str,kafka_offset: str, plant_mapping_df : DataFrame) -> tuple[DataFrame, DataFrame]:
    """
    Process a single table for Kafka offset completeness monitoring.

    @param pipeline_name: Name of the pipeline
    @param input_table: Name of the input table
    @param plant_id_column: Name of the plant ID column
    @param included_plants: List of plants to include
    @param excluded_plants: List of plants to exclude
    @param pipeline_process_date: Name of the pipeline processing date column
    @param kafka_partition : Name of the Kafka partition column
    @param kafka_offset: Name of the Kafka offset column
    @param plant_mapping_df: DataFrame containing plant mappings

    @return: Tuple of aggregated and detailed results DataFrames
    """

    #cache() is used here to avoid recomputing since missing_metrics_df is reused to produce both aggregated and detailed result DataFrames.
    missing_metrics_df = get_missing_kafka_offset(
        pipeline=pipeline_name,
        input_table=input_table,
        plant_id_list=included_plants,
        plant_id_column=plant_id_column,
        pipeline_process_date=pipeline_process_date,
        partition_year=partition_year,
        kafka_partition=kafka_partition,
        kafka_offset=kafka_offset
    ).cache()

    agg_result_df = (
        missing_metrics_df.join(F.broadcast(plant_mapping_df), "sap_plant_id", "inner")
        .filter(~F.col("plant_name").isin(excluded_plants))
        .select(
            F.lit(pipeline_name).alias("pipeline"),
            "plant_name",
            "sap_plant_id",
            F.lit(input_table).alias("table_name"),
            "pipeline_process_date",
            "kafka_partition",
            "gap_type",
            F.col("actual_offsets_count").alias("actual_kafka_offsets_count"),
            F.col("missing_offsets_count").alias("missing_kafka_offsets_count"),
            "missing_percentage"
        )
    )

    detail_result_df = (
        missing_metrics_df
        .withColumn("missing_kafka_offsets", F.explode_outer("missing_offsets"))
        .join(F.broadcast(plant_mapping_df), "sap_plant_id", "inner")
        .filter(~F.col("plant_name").isin(excluded_plants))
        .select(
            F.lit(pipeline_name).alias("pipeline"),
            "plant_name",
            "sap_plant_id",
            F.lit(input_table).alias("table_name"),
            "pipeline_process_date",
            "kafka_partition",
            "gap_type",
            "missing_kafka_offsets"
        )
    )

    return agg_result_df, detail_result_df

def process_all_pipeline_monitoring_data(config: dict) -> tuple[DataFrame, DataFrame]:
    """
    Process monitoring data for a given pipeline.
    @param config: Configuration dictionary containing pipeline details
    @return: Tuple of aggregated and detailed results DataFrames
    """
    plants = config["plants"]
    plant_mapping_data = [(p["sap_plant_id"], name) for name, p in plants.items()]
    plant_mapping_df = spark.createDataFrame(plant_mapping_data, ["sap_plant_id", "plant_name"]).cache()

    all_agg_results, all_detail_results = [], []
    AGGREGATED_SCHEMA, DETAILS_SCHEMA = get_schemas()

    def process_each_table(pipeline_name : str, table_info : dict, pipeline_info : dict) -> tuple[DataFrame, DataFrame]:
        input_table = table_info["name"]
        excluded_plants = set(table_info.get("exclude_plants", []))
        included_plants = [p["sap_plant_id"] for name, p in plants.items() if name not in excluded_plants]
        if not included_plants:
            return None, None

        plant_id_column = pipeline_info.get("plant_id_column", "sap_plant_id")
        pipeline_process_date = pipeline_info.get("pipeline_process_timestamp_column")
        partition_year = pipeline_info.get("partition_year_column", pipeline_process_date)
        kafka_partition = pipeline_info.get("kafka_partition_column","kafka_partition")
        kafka_offset = pipeline_info.get("kafka_offset_column","kafka_offset")

        agg_result_df, detail_result_df = calculate_missing_metrics_for_tables(pipeline_name,
                                                        input_table,
                                                        plant_id_column,
                                                        included_plants,
                                                        excluded_plants,
                                                        pipeline_process_date,
                                                        partition_year,
                                                        kafka_partition,
                                                        kafka_offset,
                                                        plant_mapping_df)

        return agg_result_df, detail_result_df

    # Submit jobs
    # A "future" is an object that represents the result of an asynchronous computation, like a placeholder that will hold the function’s output when ready.
    futures = []
    with ThreadPoolExecutor(max_workers=6) as executor:
        for pipeline_name, pipeline_info in config["pipelines"].items():
            tables = pipeline_info.get("tables")
            # Skip pipelines where tables is not defined or empty
            if not tables:
                continue

            for table_info in tables:
                futures.append(
                    executor.submit(process_each_table, pipeline_name, table_info, pipeline_info)
                )

        for future in as_completed(futures):
            agg, detail = future.result()
            if agg is not None:
                all_agg_results.append(agg)
            if detail is not None:
                all_detail_results.append(detail)

    if all_agg_results:
        final_agg_df = reduce(lambda x, y: x.unionByName(y, allowMissingColumns=True), all_agg_results)
    else:
        final_agg_df = spark.createDataFrame([], schema=AGGREGATED_SCHEMA)

    if all_detail_results:
        final_detail_df = reduce(lambda x, y: x.unionByName(y, allowMissingColumns=True), all_detail_results)
    else:
        final_detail_df = spark.createDataFrame([], schema=DETAILS_SCHEMA)

    return final_agg_df, final_detail_df

def merge_into_tables(df : DataFrame, output_table: str, aggregated_output_table: str, date_col: str, cutoff_date : datetime) -> None:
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
            "kafka_partition",
            "gap_type"
        ]
    else:
        key_cols = [
            "pipeline",
            "plant_name",
            "sap_plant_id",
            "pipeline_process_date",
            "table_name",
            "kafka_partition",
            "gap_type",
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
        .whenNotMatchedBySourceDelete()
        .execute()
    )

    # Delete records greater than 30 days
    delta_table.delete(F.col(date_col) < F.lit(str(cutoff_date)))
    logger.info(f"Deleted records older than {cutoff_date} from {output_table}")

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

    date_col = "pipeline_process_date"
    today = datetime.now().date()
    cutoff_date = today - timedelta(days=31)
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
        merge_into_tables(df, output_table, aggregated_output_table, date_col, cutoff_date)

def main() -> None:
    """
    Main function to orchestrate the data completeness monitoring process.
    Loads pipeline configuration, creates monitoring tables, processes data, and writes to output tables.
    """
    # Log start time
    log_start_time = datetime.now()
    logger.info(f"Script started at: {log_start_time}")

    # Load config, create tables, process data, and write to output tables
    config = load_pipeline_config()
    aggregated_output_table, details_output_table = get_output_table_names(config)
    create_monitoring_tables(config,aggregated_output_table,details_output_table)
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