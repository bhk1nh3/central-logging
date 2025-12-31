"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import re
from typing import Optional, List, Dict
from pyspark.sql import functions as F, DataFrame
from datetime import datetime, timedelta
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
from concurrent.futures import ThreadPoolExecutor, as_completed
from logging_setup import setup_logging
from common_functions import load_config, get_output_table_name, filter_pipelines

logger = setup_logging()


def discover_tables_from_pattern(pattern: str) -> List[str]:
    """
    Discover tables matching a wildcard or regex pattern.

    @param pattern: Format <catalog>.<schema>.<table_pattern>. Supports '*' wildcard and '$' regex.
    @return: List of fully qualified matching table names.
    @raises ValueError: If pattern format is invalid.
    """
    logger.info("Starting table discovery for pattern: %s", pattern)

    if not pattern or pattern.count(".") < 2:
        raise ValueError("Pattern must be in format <catalog>.<schema>.<table_pattern>")

    try:
        catalog, schema, table_pattern = pattern.split(".", 2)
        logger.debug("Parsed - catalog: %s, schema: %s, pattern: %s", catalog, schema, table_pattern)

        # Convert wildcard to regex and compile
        regex_pattern = (f".{table_pattern}" if table_pattern.startswith("*") else table_pattern).replace("*", ".*")
        compiled_regex = re.compile(regex_pattern)

        # Fetch and filter tables in one pass
        matched_tables = [
            f"{catalog}.{schema}.{t.name}"
            for t in spark.catalog.listTables(f"{catalog}.{schema}")
            if compiled_regex.match(t.name)
        ]

        logger.info("Discovery completed. %d tables matched.", len(matched_tables))
        return matched_tables

    except Exception:
        logger.exception("Failed to discover tables for pattern: %s", pattern)
        raise


def create_monitoring_table(output_table: str) -> None:
    """
    Create the Delta monitoring table if it does not exist.

    @param output_table: Fully qualified output table name.
    """
    logger.info(f"Ensuring monitoring table exists: {output_table}")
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
    logger.info("Monitoring table is ready")


def fetch_latest_modification_times(
        table_name: str,
        plant_id_list: list,
        plant_id_column: str,
        timestamp_column: str
) -> DataFrame:
    """
    Fetch the latest modification times for plants from a table.

    @param table_name: Delta table name to query.
    @param plant_id_list: List of plant IDs to filter.
    @param plant_id_column: Column name for plant IDs.
    @param timestamp_column: Column name for the timestamp of modification.
    @return: DataFrame with latest modification times per plant.
    """
    try:
        last_24h_time = datetime.now() - timedelta(days=1)
        last_2days_ts = datetime.now() - timedelta(days=2)

        df = (
            spark.read.table(table_name)
            .filter(F.col(plant_id_column).isin(plant_id_list))
            .filter(F.to_date(F.col(timestamp_column)) >= F.lit(last_2days_ts))
            .filter(F.col("_metadata.file_modification_time") >= F.lit(last_24h_time))
            .select(
                F.col(plant_id_column).alias("sap_plant_id"),
                F.col("_metadata.file_modification_time").alias("last_modified")
            )
            .groupBy("sap_plant_id")
            .agg(F.max("last_modified").alias("last_modified"))
        )

        logger.info(f"Fetched latest modification times for table {table_name}")
        return df

    except Exception as e:
        logger.error(f"Error fetching data from table '{table_name}': {e}", exc_info=True)
        empty_schema = StructType([
            StructField("sap_plant_id", StringType(), True),
            StructField("last_modified", TimestampType(), True)
        ])
        return spark.createDataFrame([], empty_schema)


def process_single_table(
        pipeline_name: str,
        table_config: dict,
        plants: dict,
        plant_mapping: dict,
        output_table: str,
        pipeline_plant_id_column: str = "sap_plant_id",
        pipeline_threshold: int = 60,
        pipeline_timestamp_column: Optional[str] = None
) -> None:
    """
    Process a single table: fetch modification times, apply thresholds, write monitoring data.

    @param pipeline_name: Name of the pipeline.
    @param table_config: Dictionary containing table configuration.
    @param plants: Dictionary of plant metadata.
    @param plant_mapping: Dictionary mapping sap_plant_id to plant_name.
    @param output_table: Fully qualified Delta table name to write results.
    @param pipeline_plant_id_column: Column name for plant IDs.
    @param pipeline_threshold: Default threshold in minutes.
    @param pipeline_timestamp_column: Timestamp column for partitioning.
    """
    input_table = table_config["table"]
    excluded_plants = set(table_config.get("exclude_plants", []))
    table_threshold = table_config.get("threshold_minutes", pipeline_threshold)
    plant_thresholds = table_config.get("plant_thresholds", {})
    plant_id_column = table_config.get("plant_id_column", pipeline_plant_id_column)
    timestamp_column = table_config.get("timestamp_column", pipeline_timestamp_column)

    included_plants = {n: p for n, p in plants.items() if n not in excluded_plants}
    if not included_plants:
        logger.info(f"[{input_table}] Skipping table – all plants excluded")
        return

    plant_id_list = [p["sap_plant_id"] for p in included_plants.values()]

    # Fetch modification times
    modification_df = fetch_latest_modification_times(
        input_table, plant_id_list, plant_id_column, timestamp_column
    )

    # Recreate plant_mapping_df locally in this thread
    plant_mapping_df = spark.createDataFrame(
        [(sap_id, name) for sap_id, name in plant_mapping.items()],
        ["sap_plant_id", "plant_name"]
    )

    # Build threshold expression
    threshold_expr = F.lit(table_threshold)
    for plant_name, threshold in plant_thresholds.items():
        threshold_expr = F.when(F.col("plant_name") == plant_name, threshold).otherwise(threshold_expr)

    # Join and prepare result
    result_df = (
        modification_df
        .join(plant_mapping_df, "sap_plant_id", "inner")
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

    # Write results
    result_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(output_table)

    # Clean up DataFrames explicitly
    del modification_df
    del plant_mapping_df
    del result_df

    logger.info(f"[{input_table}] Monitoring data written successfully")


def normalize_pipeline_config(pipeline_data: dict) -> tuple:
    """
    Normalize pipeline configuration by applying defaults and expanding table name patterns into explicit table entries.

    @param pipeline_data: Raw pipeline configuration dictionary.
    @return: Tuple containing:
             - plant_id_column (str): Plant ID column name.
             - threshold_minutes (int): Threshold in minutes.
             - timestamp_column (str): Partitioned date column.
             - table_config_list (List[Dict]): Expanded table-level configurations with fully qualified table names.
    """
    # Extract top-level defaults
    plant_id_column: str = pipeline_data.get("plant_id_column", "sap_plant_id")
    threshold_minutes: int = pipeline_data.get("threshold_minutes", 60)
    timestamp_column: str = pipeline_data.get("partitioned_date_column")

    if "table" in pipeline_data:
        return plant_id_column, threshold_minutes, timestamp_column, [pipeline_data]

    table_configs: List[Dict] = pipeline_data.get("tables") or pipeline_data.get("items", [])

    table_config_list: List[Dict] = []
    for table_config in table_configs:
        table_name: str = table_config.get("table")

        # Check if table name contains wildcard or regex pattern
        if table_name and ("*" in table_name or table_name.endswith("$")):
            # Expand pattern into multiple table entries
            discovered_tables = discover_tables_from_pattern(table_name)
            table_config_list.extend(
                {**table_config, "table": discovered_table}
                for discovered_table in discovered_tables
            )
        else:
            table_config_list.append(table_config)

    return plant_id_column, threshold_minutes, timestamp_column, table_config_list


def process_pipeline_monitoring_data(config: dict, output_table: str, max_workers: int = 3) -> None:
    """
    Process all tables in pipelines concurrently and write monitoring data.

    @param config: Pipeline configuration dictionary.
    @param output_table: Fully qualified Delta table to write results.
    @param max_workers: Maximum threads for concurrent processing (default 3 for memory efficiency).
    """
    plants = config["plants"]

    # Create plant mapping dictionary (lightweight, can be passed to threads)
    plant_mapping = {p["sap_plant_id"]: name for name, p in plants.items()}

    pipelines = filter_pipelines(config["pipelines"])
    logger.info(f"Processing {len(pipelines)} pipelines with max_workers={max_workers}")

    # Reduced max_workers to minimize concurrent memory usage
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = []
        for pipeline_name, pipeline_data in pipelines.items():
            (
                pipeline_plant_id_column,
                pipeline_threshold,
                pipeline_timestamp_column,
                table_configs
            ) = normalize_pipeline_config(pipeline_data)

            for table_config in table_configs:
                futures.append(
                    executor.submit(
                        process_single_table,
                        pipeline_name,
                        table_config,
                        plants,
                        plant_mapping,  # Pass dictionary instead of DataFrame
                        output_table,
                        pipeline_plant_id_column,
                        pipeline_threshold,
                        pipeline_timestamp_column
                    )
                )

        # Process futures with error handling
        completed = 0
        failed = 0
        total_tasks = len(futures)

        for future in as_completed(futures):
            try:
                future.result()
                completed += 1
                if completed % 10 == 0:
                    logger.info(f"Progress: {completed}/{total_tasks} tasks completed")
            except Exception as e:
                failed += 1
                logger.error(f"Task failed: {e}", exc_info=True)

        logger.info(f"Processing complete - Success: {completed}, Failed: {failed}")

    # Force garbage collection
    import gc
    gc.collect()

    logger.info("All pipelines processed successfully")


def main() -> None:
    """
    Execute the monitoring workflow:
    1. Load configuration.
    2. Get the output table name.
    3. Create the monitoring table if it doesn't exist.
    4. Collect latest modification data for plants with appropriate thresholds.
    5. Save results to the Delta table.
    """
    logger.info("Starting table monitoring job")

    # Set Spark configurations for better memory management
    try:
        spark.conf.set("spark.cleaner.periodicGC.interval", "5min")
        spark.conf.set("spark.sql.adaptive.enabled", "true")
        spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
        spark.conf.set("spark.sql.shuffle.partitions", "200")
        logger.info("Applied Spark memory optimization configurations")
    except Exception as e:
        logger.warning(f"Could not set Spark configurations: {e}")

    config = load_config("table_topic_config.yml")
    output_table = get_output_table_name(config, config_key="table_monitoring_output")
    create_monitoring_table(output_table)

    # Process with optimized thread count
    # If still facing issues, reduce max_workers to 2 or even 1
    process_pipeline_monitoring_data(config, output_table, max_workers=3)

    # Final cleanup
    try:
        spark.catalog.clearCache()
        logger.info("Cleared Spark cache")
    except Exception as e:
        logger.warning(f"Could not clear cache: {e}")

    logger.info("Table monitoring job completed successfully")


if __name__ == "__main__":
    main()
