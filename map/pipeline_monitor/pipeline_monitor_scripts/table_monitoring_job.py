"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import os
import yaml
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from datetime import datetime, timedelta
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, IntegerType
from logging_setup import setup_logging
from concurrent.futures import ThreadPoolExecutor, as_completed

logger = setup_logging()


def load_pipeline_config(filename: str = "table_topic_config.yml") -> dict:
    """
    Load the pipeline configuration from a YAML file.

    @param filename: Name of the YAML configuration file (default: 'topics.yml').
    @return: Dictionary containing the pipeline configuration.
    """
    parent_dir = os.path.dirname(os.getcwd())
    yaml_path = os.path.join(parent_dir, "config", filename)
    with open(yaml_path, "r") as f:
        config = yaml.safe_load(f)
    return config


def get_output_table_name(config: dict) -> str:
    """
    Build the fully qualified output table name using the catalog and config.

    @param config: Dictionary containing the configuration with 'table_monitoring_output' key.
    @return: Fully qualified Delta table name as a string.
    """
    catalog = os.getenv("DATABRICKS_CATALOG_NAME")
    if catalog:
        logger.info(f"Catalog used from env: {catalog}")
    else:
        logger.error("DATABRICKS_CATALOG_NAME not set.")

    output_table = f"{catalog}.{config['table_monitoring_output']}"
    return output_table


def create_monitoring_table(output_table: str) -> None:
    """
    Create the Delta monitoring table if it does not exist.

    @param output_table: Fully qualified name of the Delta table.
    """
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {output_table} (
        pipeline STRING,
        plant_name STRING,
        sap_plant_id STRING,
        table_name STRING,
        last_modified TIMESTAMP,
        current_timestamp TIMESTAMP,
        threshold_minutes INT,
        date DATE
    )
    USING DELTA
    """)
    logger.info(f"Monitoring table created or already exists: {output_table}")


def fetch_latest_modification_times(
        table_name: str,
        plant_id_list: list,
        plant_id_column: str,
        broadcast_threshold: int = 1000
) -> DataFrame:
    """
    Fetch the latest file modification times for given plants from the specified table.
    Optimized version with early filtering and column projection.

    @param table_name: Name of the source Delta table.
    @param plant_id_list: List of plant IDs to filter.
    @param plant_id_column: Column name in the table representing plant IDs.
    @param broadcast_threshold: Threshold for using broadcast join (default: 1000).
    @return: Spark DataFrame with sap_plant_id and last_modified columns.
    """
    try:
        # Calculate timestamp once outside Spark operations
        last_24h_time = datetime.now() - timedelta(days=1)

        # Read and project only needed columns early
        base_df = spark.read.table(table_name).select(
            F.col(plant_id_column),
            F.col("_metadata.file_modification_time")
        )

        # Apply time filter first (usually more selective)
        df = base_df.filter(
            F.col("_metadata.file_modification_time") >= F.lit(last_24h_time)
        )

        # Use broadcast join for small plant lists, otherwise use isin
        if len(plant_id_list) < broadcast_threshold:
            plant_df = spark.createDataFrame(
                [(pid,) for pid in plant_id_list],
                [plant_id_column]
            )
            df = df.join(F.broadcast(plant_df), plant_id_column, "inner")
        else:
            df = df.filter(F.col(plant_id_column).isin(plant_id_list))

        # Group and aggregate with aliasing in one step
        result_df = (
            df.groupBy(F.col(plant_id_column).alias("sap_plant_id"))
            .agg(F.max("_metadata.file_modification_time").alias("last_modified"))
        )

        return result_df

    except Exception as e:
        logger.error(f"Error fetching data from table '{table_name}': {e}")
        empty_schema = StructType([
            StructField("sap_plant_id", StringType(), True),
            StructField("last_modified", TimestampType(), True)
        ])
        return spark.createDataFrame([], empty_schema)


def process_single_table(
        pipeline_name: str,
        table_config: dict,
        plants: dict,
        plant_mapping_data: list,  # Changed from DataFrame to list
        output_table: str,
        pipeline_plant_id_column: str = "sap_plant_id",
        pipeline_threshold: int = 60,
        current_date: str = None,
        current_ts=None
) -> None:
    """
    Process a single table for monitoring data collection.
    Optimized to reuse timestamps and reduce redundant computations.
    Each thread creates its own plant mapping DataFrame for thread safety.

    @param pipeline_name: Name of the pipeline.
    @param table_config: Dictionary containing table configuration.
    @param plants: Dictionary of all plants.
    @param plant_mapping_data: List of tuples (sap_plant_id, plant_name) for creating DataFrame.
    @param output_table: Output Delta table name.
    @param pipeline_plant_id_column: Plant ID column from pipeline config (default: "sap_plant_id").
    @param pipeline_threshold: Default threshold from pipeline config (default: 60 minutes).
    @param current_date: Pre-calculated current date string.
    @param current_ts: Pre-calculated current timestamp.
    """
    input_table = table_config["table"]
    excluded_plants = set(table_config.get("exclude_plants", []))
    table_threshold = table_config.get("threshold_minutes", pipeline_threshold)
    plant_thresholds = table_config.get("plant_thresholds", {})
    plant_id_column = table_config.get("plant_id_column") or pipeline_plant_id_column

    included_plants = {
        name: p for name, p in plants.items() if name not in excluded_plants
    }

    if not included_plants:
        logger.info(f"Skipping table {input_table}, all plants excluded: {excluded_plants}")
        return

    plant_id_list = [p["sap_plant_id"] for p in included_plants.values()]
    logger.info(
        f"Processing table: {input_table} with column '{plant_id_column}', "
        f"table threshold: {table_threshold} min, "
        f"plant overrides: {plant_thresholds}, "
        f"{len(included_plants)} included plants"
    )

    modification_df = fetch_latest_modification_times(input_table, plant_id_list, plant_id_column)

    # Create plant mapping DataFrame in this thread (thread-safe)
    plant_mapping_df = spark.createDataFrame(plant_mapping_data, ["sap_plant_id", "plant_name"])

    # Build threshold expression once
    threshold_expr = F.lit(table_threshold)
    for plant_name, threshold_value in plant_thresholds.items():
        threshold_expr = F.when(
            F.col("plant_name") == plant_name, threshold_value
        ).otherwise(threshold_expr)

    # Use pre-calculated timestamps if provided
    timestamp_col = F.lit(current_ts) if current_ts else F.current_timestamp()
    date_col = F.lit(current_date) if current_date else F.to_date(F.current_timestamp())

    result_df = (
        modification_df
        .join(plant_mapping_df, "sap_plant_id", "inner")
        .filter(~F.col("plant_name").isin(excluded_plants))
        .select(
            F.lit(pipeline_name).alias("pipeline"),
            "plant_name",
            "sap_plant_id",
            F.lit(input_table).alias("table_name"),
            "last_modified",
            timestamp_col.alias("current_timestamp"),
            threshold_expr.alias("threshold_minutes"),
            date_col.alias("date")
        )
    )

    result_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(output_table)

    logger.info(
        f"Pipeline {pipeline_name}, Table {input_table} done. "
        f"Plants processed: {len(included_plants)}"
    )


def normalize_pipeline_config(pipeline_data: dict) -> tuple:
    """
    Normalize pipeline configuration to extract settings and table configs.
    Supports three formats:
    1. Direct config with 'table'/'topic' key: {table: "...", topic: "...", exclude_plants: [...]}
    2. Config with 'tables' list: {plant_id_column: "...", tables: [{table: "...", topic: "..."}, ...]}
    3. Legacy 'items' list: {plant_id_column: "...", items: [{table: "...", topic: "..."}, ...]}

    @param pipeline_data: Pipeline configuration dictionary or list.
    @return: Tuple of (plant_id_column, threshold_minutes, table_configs_list)
    """
    plant_id_column = "sap_plant_id"
    threshold_minutes = 60
    table_configs = []

    if isinstance(pipeline_data, list):
        # Format: Simple list of table configs
        table_configs = pipeline_data
    elif isinstance(pipeline_data, dict):
        # Extract pipeline-level settings
        plant_id_column = pipeline_data.get("plant_id_column", "sap_plant_id")
        threshold_minutes = pipeline_data.get("threshold_minutes", 60)

        # Check if this is a direct table/topic config (has 'table' or 'topic' key at top level)
        if "table" in pipeline_data or "topic" in pipeline_data:
            table_configs = [pipeline_data]
        else:
            # Look for 'tables' or 'items' key
            table_configs = pipeline_data.get("tables", pipeline_data.get("items", []))

    return plant_id_column, threshold_minutes, table_configs


def process_pipeline_monitoring_data(config: dict, output_table: str, max_workers: int = 8) -> None:
    """
    Process monitoring data for all pipelines in parallel using multithreading.
    Optimized with pre-calculated timestamps. Each thread creates its own plant mapping DataFrame.

    @param config: Configuration dictionary containing pipeline and plant details.
    @param output_table: Name of the Delta table to store monitoring results.
    @param max_workers: Maximum number of parallel threads (default: 8).
    """
    plants = config["plants"]
    # Store as list to pass to threads (thread-safe)
    plant_mapping_data = [(p["sap_plant_id"], name) for name, p in plants.items()]

    # Calculate timestamp once for consistency across all tables
    current_ts = datetime.now()
    current_date = current_ts.date().isoformat()

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = []

        for pipeline_name, pipeline_data in config["pipelines"].items():
            pipeline_plant_id_column, pipeline_threshold, table_configs = normalize_pipeline_config(pipeline_data)

            for table_config in table_configs:
                if "table" not in table_config:
                    logger.warning(f"Skipping invalid config in pipeline {pipeline_name}: missing 'table' key")
                    continue

                future = executor.submit(
                    process_single_table,
                    pipeline_name,
                    table_config,
                    plants,
                    plant_mapping_data,  # Pass raw data, not DataFrame
                    output_table,
                    pipeline_plant_id_column,
                    pipeline_threshold,
                    current_date,
                    current_ts
                )
                futures.append(future)

        for future in as_completed(futures):
            try:
                future.result()
            except Exception as e:
                logger.error(f"Error in thread execution: {e}")


def configure_spark_optimizations() -> None:
    """
    Configure Spark and Delta Lake optimizations for better performance.
    """
    # Delta Lake write optimizations
    spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")
    spark.conf.set("spark.databricks.delta.autoCompact.enabled", "true")

    # Additional performance tuning
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")

    logger.info("Spark optimization configurations applied")


def main() -> None:
    """
    Execute the monitoring workflow:
    1. Configure Spark optimizations.
    2. Load configuration from topics.yml.
    3. Get the output table name.
    4. Create the monitoring table if it doesn't exist.
    5. Collect latest modification data for plants in parallel.
    6. Save results to the Delta table.
    """
    configure_spark_optimizations()
    config = load_pipeline_config("table_topic_config.yml")
    output_table = get_output_table_name(config)
    create_monitoring_table(output_table)
    process_pipeline_monitoring_data(config, output_table)


if __name__ == "__main__":
    main()

