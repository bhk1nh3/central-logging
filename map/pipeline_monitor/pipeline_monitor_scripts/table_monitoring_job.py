"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import os
import yaml
import re
from typing import List, Dict, Optional, Tuple
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from datetime import datetime, timedelta
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
from logging_setup import setup_logging
from concurrent.futures import ThreadPoolExecutor, as_completed
from common_functions import load_config, get_output_table_name, filter_pipelines

logger = setup_logging()


def discover_tables_from_pattern(pattern: str, exclude_tables: List[str] = None) -> List[str]:
    """
    Discover tables matching a wildcard or regex pattern.

    @param pattern: Format <catalog>.<schema>.<table_pattern>. Supports '*' wildcard and '$' regex.
    @param exclude_tables: List of tables to exclude from results.
    @return: List of fully qualified matching table names.
    @raises ValueError: If pattern format is invalid.
    """
    logger.info("Starting table discovery for pattern: %s", pattern)
    if not pattern or pattern.count(".") < 2:
        raise ValueError("Pattern must be in format <catalog>.<schema>.<table_pattern>")

    try:
        catalog, schema, table_pattern = pattern.split(".", 2)
        regex_pattern = (f".{table_pattern}" if table_pattern.startswith("*") else table_pattern).replace("*", ".*")
        compiled_regex = re.compile(regex_pattern)

        matched_tables = [
            f"{catalog}.{schema}.{t.name}"
            for t in spark.catalog.listTables(f"{catalog}.{schema}")
            if compiled_regex.match(t.name) and (not exclude_tables or f"{catalog}.{schema}.{t.name}" not in exclude_tables)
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
            pipeline STRING, plant_name STRING, sap_plant_id STRING, table_name STRING,
            last_modified TIMESTAMP, current_timestamp TIMESTAMP, threshold_minutes INT, date DATE
        ) USING DELTA
    """)
    logger.info("Monitoring table is ready")


def fetch_latest_modification_times(
        table_name: str,
        plant_id_list: list,
        plant_id_column: str,
        timestamp_column: str,
        group_by_product: bool = False
) -> DataFrame:
    """
    Fetch the latest file modification times for given plants from the specified table.
    Optionally groups by product and process_prefix for multi-pipeline tables.

    @param table_name: Fully qualified table name.
    @param plant_id_list: List of plant IDs to filter.
    @param plant_id_column: Column name for plant ID.
    @param timestamp_column: Column name for timestamp/date partitioning.
    @param group_by_product: If True, groups by sap_plant_id, process_prefix, and product.
    @return: DataFrame with latest modification times.
    """
    try:
        last_24h_time = datetime.now() - timedelta(days=1)
        last_2days_date = (datetime.now() - timedelta(days=2)).date()

        logger.info(
            f"[{table_name}] Fetching data: partition filter >= {last_2days_date}, "
            f"file modification filter >= {last_24h_time}, "
            f"plants={len(plant_id_list)}, group_by_product={group_by_product}"
        )

        if not timestamp_column:
            logger.error(f"[{table_name}] timestamp_column is REQUIRED")
            raise ValueError("timestamp_column must be provided to avoid full table scan")

        # Read and filter table
        df = spark.read.table(table_name).filter(
            (F.to_date(F.col(timestamp_column)) >= F.lit(last_2days_date)) &
            F.col(plant_id_column).isin(plant_id_list)
        ).filter(
            F.col("_metadata.file_modification_time") >= F.lit(last_24h_time)
        )

        # Group by product if requested
        if group_by_product:
            df = (
                df.select(
                    F.col(plant_id_column).alias("sap_plant_id"),
                    F.coalesce(F.col("product"), F.lit("UNKNOWN")).alias("product"),
                    F.col("_metadata.file_modification_time").alias("last_modified")
                )
                .groupBy("sap_plant_id", "product")
                .agg(F.max("last_modified").alias("last_modified"))
            )
        else:
            # Original behavior - group only by plant
            df = (
                df.select(
                    F.col(plant_id_column).alias("sap_plant_id"),
                    F.col("_metadata.file_modification_time").alias("last_modified")
                )
                .groupBy("sap_plant_id")
                .agg(F.max("last_modified").alias("last_modified"))
            )

        logger.info(f"[{table_name}] Found plants with modifications in last 24h")

        return df

    except Exception as e:
        logger.error(f"Error fetching data from table '{table_name}': {e}", exc_info=True)

        # Return appropriate empty schema
        if group_by_product:
            empty_schema = StructType([
                StructField("sap_plant_id", StringType(), True),
                StructField("product", StringType(), True),
                StructField("last_modified", TimestampType(), True)
            ])
        else:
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
        pipeline_timestamp_column: Optional[str] = None
) -> None:
    """
    Process a single table for monitoring.

    @param pipeline_name: Name of the pipeline.
    @param table_config: Table-level configuration.
    @param plants: Plant configuration dictionary.
    @param plant_mapping_df: DataFrame mapping plant ID to plant name.
    @param output_table: Output Delta table.
    @param pipeline_plant_id_column: Default plant ID column.
    @param pipeline_threshold: Default freshness threshold in minutes.
    @param pipeline_timestamp_column: Pipeline-level timestamp column.
    """
    input_table = table_config["table"]

    excluded_plants = set(table_config.get("exclude_plants", []))
    table_threshold = table_config.get("threshold_minutes", pipeline_threshold)
    plant_thresholds = table_config.get("plant_thresholds", {})

    plant_id_column = table_config.get(
        "plant_id_column", pipeline_plant_id_column
    )

    timestamp_column = table_config.get(
        "timestamp_column", pipeline_timestamp_column
    )

    # NEW: Check if this table should be grouped by product
    group_by_product = table_config.get("group_by_product", False)

    included_plants = {
        name: p for name, p in plants.items() if name not in excluded_plants
    }

    if not included_plants:
        logger.info(f"[{input_table}] Skipping table – all plants excluded")
        return

    logger.info(
        f"[{input_table}] Processing pipeline={pipeline_name}, "
        f"plants={len(included_plants)}, group_by_product={group_by_product}"
    )

    plant_id_list = [p["sap_plant_id"] for p in included_plants.values()]

    modification_df = fetch_latest_modification_times(
        input_table,
        plant_id_list,
        plant_id_column,
        timestamp_column,
        group_by_product
    )

    threshold_expr = F.lit(table_threshold)
    for plant_name, threshold in plant_thresholds.items():
        threshold_expr = F.when(
            F.col("plant_name") == plant_name, threshold
        ).otherwise(threshold_expr)

    # Build result based on whether we're grouping by product
    if group_by_product:
        # Use product column as pipeline name (product REPLACES pipeline)
        result_df = (
            modification_df
            .join(plant_mapping_df, "sap_plant_id", "inner")
            .select(
                F.col("product").alias("pipeline"),  # Product becomes pipeline
                "plant_name",
                "sap_plant_id",
                F.lit(input_table).alias("table_name"),
                "last_modified",
                F.current_timestamp().alias("current_timestamp"),
                threshold_expr.alias("threshold_minutes"),
                F.to_date(F.current_timestamp()).alias("date")
            )
        )
    else:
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

    result_df.write.format("delta") \
        .mode("append") \
        .option("mergeSchema", "true") \
        .saveAsTable(output_table)

    logger.info(f"[{input_table}] Monitoring data written successfully")


def normalize_pipeline_config(pipeline_data: dict) -> Tuple[str, int, str, List[Dict]]:
    """
    Normalize pipeline configuration by applying defaults and expanding table name patterns into explicit table entries.

    @param pipeline_data: Raw pipeline configuration dictionary.
    @return: Tuple containing:
             - plant_id_column (str): Plant ID column name.
             - threshold_minutes (int): Threshold in minutes.
             - timestamp_column (str): Partitioned date column.
             - table_config_list (List[Dict]): Expanded table-level configurations with fully qualified table names.
    """
    plant_id_column = pipeline_data.get("plant_id_column", "sap_plant_id")
    threshold_minutes = pipeline_data.get("threshold_minutes", 60)
    timestamp_column = pipeline_data.get("partitioned_date_column")
    table_configs = pipeline_data.get("tables") or pipeline_data.get("items", [])

    table_config_list = []
    for table_config in table_configs:
        table_name = table_config.get("table")
        if table_name and ("*" in table_name or table_name.endswith("$")):
            discovered = discover_tables_from_pattern(table_name, table_config.get("exclude_tables", []))
            table_config_list.extend({**table_config, "table": t} for t in discovered)
        else:
            table_config_list.append(table_config)

    return plant_id_column, threshold_minutes, timestamp_column, table_config_list


def process_pipeline_monitoring_data(config: dict, output_table: str, max_workers: int = 8) -> None:
    """
    Process all tables in pipelines concurrently or sequentially depending on pipeline mode and write monitoring data.

    @param config: Pipeline configuration dictionary.
    @param output_table: Fully qualified Delta table to write results.
    @param max_workers: Maximum threads for concurrent processing.
    """
    plants = config["plants"]
    plant_mapping_df = spark.createDataFrame(
        [(p["sap_plant_id"], name) for name, p in plants.items()],
        ["sap_plant_id", "plant_name"]
    )

    pipelines = filter_pipelines(config["pipelines"])
    logger.info(f"Processing {len(pipelines)} pipelines")

    for pipeline_name, pipeline_data in pipelines.items():
        execution_mode = pipeline_data.get("mode", "parallel").lower()
        plant_id_col, threshold, timestamp_col, table_configs = normalize_pipeline_config(pipeline_data)

        total_tables = len(table_configs)
        processed_count = skipped_count = 0
        logger.info(f"[{pipeline_name}] Execution mode: {execution_mode}, Tables: {total_tables}")

        if execution_mode == "sequential":
            for table_config in table_configs:
                try:
                    process_single_table(pipeline_name, table_config, plants, plant_mapping_df,
                                         output_table, plant_id_col, threshold, timestamp_col)
                    processed_count += 1
                except Exception as e:
                    skipped_count += 1
                    logger.error(f"[{table_config['table']}] FAILED: {e}", exc_info=True)
        else:
            with ThreadPoolExecutor(max_workers=max_workers) as executor:
                futures = {
                    executor.submit(process_single_table, pipeline_name, t, plants, plant_mapping_df,
                                    output_table, plant_id_col, threshold, timestamp_col): t["table"]
                    for t in table_configs
                }
                for future in as_completed(futures):
                    try:
                        future.result()
                        processed_count += 1
                    except Exception as e:
                        skipped_count += 1
                        logger.error(f"[{futures[future]}] FAILED: {e}", exc_info=True)

        logger.info(
            f"[{pipeline_name}] Completed: Processed={processed_count}, Skipped={skipped_count}, Total={total_tables}")


def main() -> None:
    """
    Execute the monitoring workflow:
    1. Load configuration from YAML file.
    2. Get the output table name from configuration.
    3. Create the monitoring table if it doesn't exist.
    4. Process all pipelines and collect latest modification data for plants with appropriate thresholds.
    5. Save results to the Delta table.
    """
    logger.info("Starting table monitoring job")
    config = load_config("table_topic_config.yml")
    output_table = get_output_table_name(config, config_key="table_monitoring_output")
    create_monitoring_table(output_table)
    process_pipeline_monitoring_data(config, output_table)
    logger.info("Table monitoring job completed successfully")


if __name__ == "__main__":
    main()

