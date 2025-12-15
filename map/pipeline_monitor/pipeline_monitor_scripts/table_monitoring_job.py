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

    @param filename: Name of the YAML configuration file (default: 'table_topic_config.yml').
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
        pipeline_process_timestamp_column: str = None
) -> DataFrame:
    """
    Fetch the latest file modification times for given plants from the specified table.
    First filters by pipeline_process_timestamp_column (if provided) for last 24 hours,
    then gets file modification times.

    @param table_name: Name of the source Delta table.
    @param plant_id_list: List of plant IDs to filter.
    @param plant_id_column: Column name in the table representing plant IDs.
    @param pipeline_process_timestamp_column: Column to filter for last 24 hours data (optional).
    @return: Spark DataFrame with sap_plant_id and last_modified columns.
    """
    try:
        df = spark.read.table(table_name)

        # STEP 1: Filter by pipeline timestamp column for last 24 hours (if provided)
        if pipeline_process_timestamp_column:
            logger.info(f"Filtering table {table_name} by {pipeline_process_timestamp_column} for last 24 hours")
            df = df.filter(
                F.col(pipeline_process_timestamp_column) >= F.expr("current_timestamp() - INTERVAL 24 HOURS")
            )

        # STEP 2: Filter by plant IDs
        df = df.filter(F.col(plant_id_column).isin(plant_id_list))

        # STEP 3: Get file modification times from filtered data
        df = (
            df.select(
                F.col(plant_id_column).alias("sap_plant_id"),
                F.col("_metadata.file_modification_time").alias("last_modified")
            )
            .groupBy("sap_plant_id")
            .agg(F.max("last_modified").alias("last_modified"))
        )

        return df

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
        plant_mapping_df: DataFrame,
        output_table: str,
        pipeline_plant_id_column: str = "sap_plant_id",
        pipeline_threshold: int = 60,
        pipeline_process_timestamp_column: str = None
) -> None:
    """
    Process a single table for monitoring data collection.

    @param pipeline_name: Name of the pipeline.
    @param table_config: Dictionary containing table configuration.
    @param plants: Dictionary of all plants.
    @param plant_mapping_df: DataFrame mapping plant IDs to names.
    @param output_table: Output Delta table name.
    @param pipeline_plant_id_column: Plant ID column from pipeline config (default: "sap_plant_id").
    @param pipeline_threshold: Default threshold from pipeline config (default: 60 minutes).
    @param pipeline_process_timestamp_column: Timestamp column to filter last 24 hours (optional).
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
        f"timestamp column: '{pipeline_process_timestamp_column}', "
        f"table threshold: {table_threshold} min, "
        f"plant overrides: {plant_thresholds}, "
        f"{len(included_plants)} included plants"
    )

    # Pass the pipeline_process_timestamp_column to fetch function
    modification_df = fetch_latest_modification_times(
        input_table,
        plant_id_list,
        plant_id_column,
        pipeline_process_timestamp_column
    )

    threshold_expr = F.lit(table_threshold)
    for plant_name, threshold_value in plant_thresholds.items():
        threshold_expr = F.when(
            F.col("plant_name") == plant_name, threshold_value
        ).otherwise(threshold_expr)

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
            F.current_timestamp().alias("current_timestamp"),
            threshold_expr.alias("threshold_minutes"),
            F.to_date(F.current_timestamp()).alias("date")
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
    @return: Tuple of (plant_id_column, threshold_minutes, pipeline_process_timestamp_column, table_configs_list)
    """
    plant_id_column = "sap_plant_id"
    threshold_minutes = 60
    pipeline_process_timestamp_column = None
    table_configs = []

    if isinstance(pipeline_data, list):
        # Format: Simple list of table configs
        table_configs = pipeline_data
    elif isinstance(pipeline_data, dict):
        # Extract pipeline-level settings
        plant_id_column = pipeline_data.get("plant_id_column", "sap_plant_id")
        threshold_minutes = pipeline_data.get("threshold_minutes", 60)
        pipeline_process_timestamp_column = pipeline_data.get("pipeline_process_timestamp_column")

        # Check if this is a direct table/topic config (has 'table' or 'topic' key at top level)
        if "table" in pipeline_data or "topic" in pipeline_data:
            table_configs = [pipeline_data]
        else:
            # Look for 'tables' or 'items' key
            table_configs = pipeline_data.get("tables", pipeline_data.get("items", []))

    return plant_id_column, threshold_minutes, pipeline_process_timestamp_column, table_configs


def process_pipeline_monitoring_data(config: dict, output_table: str, max_workers: int = 8) -> None:
    """
    Process monitoring data for all pipelines in parallel using multithreading.

    @param config: Configuration dictionary containing pipeline and plant details.
    @param output_table: Name of the Delta table to store monitoring results.
    @param max_workers: Maximum number of parallel threads (default: 8).
    """
    plants = config["plants"]
    plant_mapping_data = [(p["sap_plant_id"], name) for name, p in plants.items()]
    plant_mapping_df = spark.createDataFrame(plant_mapping_data, ["sap_plant_id", "plant_name"])

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = []

        for pipeline_name, pipeline_data in config["pipelines"].items():
            pipeline_plant_id_column, pipeline_threshold, pipeline_process_timestamp_column, table_configs = normalize_pipeline_config(
                pipeline_data)

            for table_config in table_configs:
                if "table" not in table_config:
                    logger.warning(f"Skipping invalid config in pipeline {pipeline_name}: missing 'table' key")
                    continue

                future = executor.submit(
                    process_single_table,
                    pipeline_name,
                    table_config,
                    plants,
                    plant_mapping_df,
                    output_table,
                    pipeline_plant_id_column,
                    pipeline_threshold,
                    pipeline_process_timestamp_column
                )
                futures.append(future)

        for future in as_completed(futures):
            try:
                future.result()
            except Exception as e:
                logger.error(f"Error in thread execution: {e}")


def main() -> None:
    """
    Execute the monitoring workflow:
    1. Load configuration from table_topic_config.yml.
    2. Get the output table name.
    3. Create the monitoring table if it doesn't exist.
    4. Collect latest modification data for plants in parallel.
    5. Save results to the Delta table.
    """
    config = load_pipeline_config("table_topic_config.yml")
    output_table = get_output_table_name(config)
    create_monitoring_table(output_table)
    process_pipeline_monitoring_data(config, output_table)


if __name__ == "__main__":
    main()
