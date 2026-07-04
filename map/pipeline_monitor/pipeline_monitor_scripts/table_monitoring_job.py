"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import gc
import time
import re
from typing import List, Dict, Optional, Tuple
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from datetime import datetime, timedelta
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
            if compiled_regex.match(t.name) and (
                        not exclude_tables or f"{catalog}.{schema}.{t.name}" not in exclude_tables)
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


def fetch_latest_modification_time(
        table_name: str,
        plant_id_list: list,
        plant_id_column: str,
        timestamp_column: str,
        group_by_product: bool = False
) -> DataFrame:
    """
    Fetches the latest file modification times for the given plants from the specified table.
    Optionally, the results can be grouped by product for multi-pipeline tables.

    @param table_name: str - The fully qualified name of the table from which data is fetched.
    @param plant_id_list: list - A list of plant IDs to filter the records.
    @param plant_id_column: str - The name of the column that stores plant IDs.
    @param timestamp_column: str - The name of the column representing the timestamp or date for filtering.
    @param group_by_product: bool - If True, groups by plant ID, process prefix, and product (for multi-pipeline tables). Default is False.

    @return: DataFrame - A DataFrame containing the latest modification times for the specified plants.

    **Note**:
    - The function ensures that only records from the past 24 hours and the last 2 days are considered.
    - If `group_by_product` is set to True, the results will be grouped by plant ID and product (i.e., for multi-pipeline scenarios).
    - If False, the results will only be grouped by plant ID.
    """
    if not timestamp_column:
        raise ValueError("timestamp_column must be provided to avoid full table scan")

    now = datetime.now()
    last_24h_time = now - timedelta(days=1)
    last_2days_date = (now - timedelta(days=2)).date()

    df = (
        spark.read.table(table_name)
        .filter(F.col(plant_id_column).isin(plant_id_list))
        .filter(F.col(timestamp_column) >= F.lit(last_24h_time))
    )

    last_modified_col = F.to_timestamp(F.col(timestamp_column)).alias("last_modified")

    if group_by_product:
        # Group by plant ID and product (typically used in multi-pipeline scenarios like OPP)
        df = (
            df.select(
                F.col(plant_id_column).alias("sap_plant_id"),
                F.coalesce(F.col("product"), F.lit("UNKNOWN")).alias("product"),
                last_modified_col
            )
            .groupBy("sap_plant_id", "product")
            .agg(F.max("last_modified").alias("last_modified"))
        )
    else:
        # Group by plant ID only (for single pipeline scenarios)
        df = (
            df.select(
                F.col(plant_id_column).alias("sap_plant_id"),
                last_modified_col
            )
            .groupBy("sap_plant_id")
            .agg(F.max("last_modified").alias("last_modified"))
        )

    return df

def get_previous_last_modified(prev_history_df: DataFrame,pipeline_name: str,table_name: str,group_by_product: bool = False) -> DataFrame:
    """
    Look up the most recent last_modified value PREVIOUSLY WRITTEN to our own
    monitoring output table for this pipeline/table. For group_by_product
    tables, groups by (sap_plant_id, product) since 'pipeline' column holds
    the product name for those rows. For normal tables, groups by sap_plant_id
    only, filtered to this specific pipeline.
    """
    base = prev_history_df.filter(F.col("table_name") == table_name)

    if group_by_product:
        return (
            base.groupBy("sap_plant_id", F.col("pipeline").alias("product"))
            .agg(F.max("last_modified").alias("prev_last_modified"))
        )
    else:
        base = base.filter(F.col("pipeline") == pipeline_name)
        return (
            base.groupBy("sap_plant_id")
            .agg(F.max("last_modified").alias("prev_last_modified"))
        )

def process_data_presence(pipeline_name: str,table_config:dict,plants: dict,plant_mapping_df: DataFrame,
    output_table: str,pipeline_plant_id_column: str = "sap_plant_id") -> None:
    """
    Perform data presence monitoring for a table.
    If data is present:
        - No record is written to the monitoring table.
    If no data is found:
        - A monitoring alert row is written to the output table
          with placeholder values for freshness-related columns.
    @param pipeline_name: Name of the pipeline.
    @param table_name: Fully qualified input table name.
    @param plants: Dictionary containing plant configuration.
    @param plant_mapping_df: DataFrame mapping sap_plant_id to plant_name.
    @param output_table: Fully qualified monitoring Delta table name.
    @param pipeline_plant_id_column: Column used as plant ID in source table.
    @return: None
    """
    table_name = table_config["table"]
    excluded_plants = set(table_config.get("exclude_plants",[]))
    logger.info(f"[{table_name}] Starting data presence monitoring")

    try:
        included_plants = {name: p for name, p in plants.items() if name not in excluded_plants}
        if not included_plants:
            logger.info(f"[{input_table}] SKIPPED - All plants excluded")
            return

        plant_id_list = [p["sap_plant_id"] for p in included_plants.values()]

        if not plant_id_list:
            logger.warning(f"[{table_name}] No plant IDs configured. Skipping.")
            return

        df_filtered = (
            spark.read.table(table_name)
            .filter(F.col(pipeline_plant_id_column).isin(plant_id_list))
        )

        # data presence check (avoids full scan)
        data_exists = df_filtered.limit(1).count() > 0

        if data_exists:
            logger.info(f"[{table_name}] Data present.")
            return

        # No data
        nodata_df = (
            plant_mapping_df
            .filter(F.col("sap_plant_id").isin(plant_id_list))
            .select(
                F.lit(pipeline_name).alias("pipeline"),
                "plant_name",
                "sap_plant_id",
                F.lit(table_name).alias("table_name"),
                F.lit("No data").alias("last_modified"),
                F.current_timestamp().alias("current_timestamp"),
                F.lit(0).alias("threshold_minutes"),
                F.current_date().alias("date")
            )
        )

        # Write to monitoring table
        nodata_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(output_table)

        logger.warning(f"[{table_name}] No data found. Alert written to monitoring table.")

    except Exception:
        logger.exception(f"[{table_name}] Data presence monitoring FAILED")
        raise


def process_single_table(pipeline_name: str, table_config: dict, plants: dict, plant_mapping_df: DataFrame,
                         output_table: str, prev_history_df: DataFrame, pipeline_plant_id_column: str = "sap_plant_id",
                         pipeline_threshold: int = 60, pipeline_timestamp_column: Optional[str] = None) -> None:
    """
    Process a single table: fetch modification times, apply thresholds, write monitoring data.

    @param pipeline_name: Name of the pipeline.
    @param table_config: Dictionary containing table configuration.
    @param plants: Dictionary of plant metadata.
    @param plant_mapping_df: DataFrame mapping sap_plant_id to plant_name.
    @param output_table: Fully qualified Delta table name to write results.
    @param pipeline_plant_id_column: Column name for plant IDs.
    @param pipeline_threshold: Default threshold in minutes.
    @param pipeline_timestamp_column: Timestamp column for partitioning.
    """
    input_table = table_config["table"]
    excluded_plants = set(table_config.get("exclude_plants", []))
    group_by_product = table_config.get("group_by_product", False)
    included_plants = {n: p for n, p in plants.items() if n not in excluded_plants}

    if not included_plants:
        logger.info(f"[{input_table}] SKIPPED - All plants excluded")
        return

    plant_id_list = [p["sap_plant_id"] for p in included_plants.values()]
    modification_df = fetch_latest_modification_time(
        input_table, plant_id_list,
        table_config.get("plant_id_column", pipeline_plant_id_column),
        table_config.get("timestamp_column", pipeline_timestamp_column),
        group_by_product
    )

    # Build threshold expression with plant-specific overrides
    table_threshold = table_config.get("threshold_minutes", pipeline_threshold)
    threshold_expr = F.lit(table_threshold)
    for plant_name, threshold in table_config.get("plant_thresholds", {}).items():
        threshold_expr = F.when(F.col("plant_name") == plant_name, threshold).otherwise(threshold_expr)

    if group_by_product:
        # Expected set = historical (plant, product) combos seen so far in
        # monitoring output, since there's no static product list in YAML.
        prev_df = get_previous_last_modified(prev_history_df, pipeline_name, input_table, group_by_product=True)

        merged_df = (
            prev_df.alias("prev")
            .join(modification_df.alias("fresh"), ["sap_plant_id", "product"], "full_outer")
            .withColumn(
                "final_product",
                F.coalesce(F.col("fresh.product"), F.col("prev.product"), F.lit("UNKNOWN"))
            )
            .withColumn(
                "last_modified",
                F.coalesce(F.col("fresh.last_modified"), F.col("prev.prev_last_modified"))
            )
        )

        result_df = (
            merged_df
            .join(plant_mapping_df, "sap_plant_id", "inner")
            .select(
                F.col("final_product").alias("pipeline"),
                "plant_name",
                "sap_plant_id",
                F.lit(input_table).alias("table_name"),
                "last_modified",
                F.current_timestamp().alias("current_timestamp"),
                threshold_expr.alias("threshold_minutes"),
                F.current_date().alias("date")
            )
        )
    else:
        # Expected set = all plants configured for this table in YAML.
        pipeline_col = F.lit(pipeline_name)
        expected_plants_df = spark.createDataFrame(
            [(pid,) for pid in plant_id_list], ["sap_plant_id"]
        )
        prev_df = get_previous_last_modified(prev_history_df, pipeline_name, input_table, group_by_product=False)

        merged_df = (
            expected_plants_df
            .join(modification_df, "sap_plant_id", "left")
            .join(prev_df, "sap_plant_id", "left")
            .withColumn("last_modified", F.coalesce(F.col("last_modified"), F.col("prev_last_modified")))
        )

        result_df = (
            merged_df
            .join(plant_mapping_df, "sap_plant_id", "inner")
            .select(
                pipeline_col.alias("pipeline"),
                "plant_name",
                "sap_plant_id",
                F.lit(input_table).alias("table_name"),
                "last_modified",
                F.current_timestamp().alias("current_timestamp"),
                threshold_expr.alias("threshold_minutes"),
                F.current_date().alias("date")
            )
        )

    result_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(output_table)

    logger.info(f"[{input_table}] Monitoring data written successfully")
    try:
        #spark.catalog.clearCache()
        gc.collect()
        time.sleep(0.2)
    except Exception as e:
        logger.warning(f"Cleanup failed after table {input_table}: {e}")


def extract_pipeline_config(pipeline_data: dict) -> Tuple[str, int, str, List[Dict]]:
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

    #read recent monitoring history ONCE per run, cache it
    lookback_date = (datetime.now() - timedelta(days=3)).date()
    prev_history_df = (
        spark.read.table(output_table)
        .filter(F.col("date") >= F.lit(lookback_date))
        .cache()
    )
    prev_history_df.count()  # materialize the cache now, not lazily later

    pipelines = filter_pipelines(config["pipelines"])
    logger.info(f"Processing {len(pipelines)} pipelines")

    for pipeline_name, pipeline_data in pipelines.items():
        execution_mode = pipeline_data.get("mode", "parallel").lower()
        monitoring_type = pipeline_data.get("monitoring_type", "freshness")
        plant_id_col, threshold, timestamp_col, table_configs = extract_pipeline_config(pipeline_data)

        total_tables = len(table_configs)
        processed_count = skipped_count = 0
        logger.info(f"[{pipeline_name}] Execution mode: {execution_mode}, Tables: {total_tables}")
        logger.info(f"[{pipeline_name}] Execution mode: {execution_mode}," f"Monitoring type:{monitoring_type}," f"Tables: {total_tables}")

        if execution_mode == "sequential":
            for table_config in table_configs:
                try:
                    process_single_table(pipeline_name, table_config, plants, plant_mapping_df,
                                         output_table, prev_history_df, plant_id_col, threshold, timestamp_col)
                    processed_count += 1
                except Exception as e:
                    skipped_count += 1
                    logger.error(f"[{table_config['table']}] FAILED: {e}", exc_info=True)
        else:
            with ThreadPoolExecutor(max_workers=max_workers) as executor:
                futures = {}
                for table_config in table_configs:
                    if monitoring_type == "data_presence":
                        future = executor.submit(process_data_presence,
                              pipeline_name,
                              table_config,
                              plants,
                              plant_mapping_df,
                              output_table,
                              plant_id_col
                          )
                    else:
                        future = executor.submit(process_single_table, pipeline_name, table_config, plants, plant_mapping_df,
                                     output_table, prev_history_df, plant_id_col, threshold, timestamp_col)
                    futures[future] = table_config["table"]
                for future in as_completed(futures):
                    try:
                        future.result()
                        processed_count += 1
                    except Exception as e:
                        skipped_count += 1
                        logger.error(f"[{futures[future]}] FAILED: {e}", exc_info=True)

        logger.info(
            f"[{pipeline_name}] Completed: Processed={processed_count}, Skipped={skipped_count}, Total={total_tables}")

    prev_history_df.unpersist()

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
