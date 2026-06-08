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
from functools import reduce as functools_reduce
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

        matched_tables = []

        for t in spark.catalog.listTables(f"{catalog}.{schema}"):
            full_table_name = f"{catalog}.{schema}.{t.name}"

            if not compiled_regex.match(t.name):
                continue
            if exclude_tables and full_table_name in exclude_tables:
                continue
            table_info = {
                 "table": full_table_name
            }
            process_match = re.search(
                   r"(\d+)_(.+)_process_(\d+)",
                   t.name
            )

            if process_match:
                table_info["sap_plant_id"] = process_match.group(1)
                table_info["mes_source"] = process_match.group(2)
                table_info["process_number"] = process_match.group(3)

            matched_tables.append(table_info)

        logger.info("Discovery completed. %d tables matched.",len(matched_tables))

        return matched_tables

    except Exception:
        logger.exception("Failed to discover tables for pattern: %s",pattern)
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
        .filter(
            F.col("_metadata.file_modification_time") >= F.lit(last_24h_time))
        .filter(F.col(timestamp_column) >= F.lit(last_2days_date))
    )

    last_modified_col = F.col("_metadata.file_modification_time").alias("last_modified")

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

def process_mes_sync_monitoring(pipeline_name: str, table_configs: List[dict], plants: dict, plant_mapping_df: DataFrame, output_table: str,  process_reference_df: DataFrame=None, parameter_df: DataFrame = None):
    """
        Compares max(result_timestamp) per line_number between each process table
        and mes_dp_parameter_results. Writes an alert row for any line where
        the timestamps differ by more than 1 hour (3600 seconds).
        Steps:
            1. Filter table_configs to only those with valid metadata.
            2. Pre-aggregate parameter_df once across all keys.
            3. Get valid line numbers from process_reference (broadcast).
            4. UNION all process table scans into one DataFrame and cache.
            5. Aggregate max(result_timestamp) per line from process tables.
            6. Join with parameter timestamps and flag lag > 3600 seconds.
            7. Write one alert row per mismatched line to output_table.

        @param pipeline_name:        Pipeline name written into alert rows.
        @param table_configs:        List of table config dicts — each must contain table, sap_plant_id, mes_source, process_number.
        @param plants:               Plant configuration dict from YAML (not used directly but kept for signature consistency).
        @param plant_mapping_df:     DataFrame mapping sap_plant_id to plant_name.
        @param output_table:         Fully qualified Delta table to write alerts.
        @param process_reference_df: Cached DataFrame from process_reference table providing valid line numbers per process.
        @param parameter_df:         Cached DataFrame from mes_dp_parameter_results pre-filtered to last 24 hours and relevant
                                     plants/sources/processes.
        @return: None
        """

    if process_reference_df is None or parameter_df is None:
        logger.warning(f"[{pipeline_name}] process_reference_df  or parameter_df is None")
        return

    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
    spark.conf.set("spark.sql.shuffle.partitions", "400")

    last_24h = datetime.now() - timedelta(hours=24)
    last_2days = (datetime.now() - timedelta(days=2)).date()

    valid_configs = [
        table_config for table_config in table_configs
        if all([table_config.get("sap_plant_id"), table_config.get("mes_source"), table_config.get("process_number")])
    ]
    skipped = len(table_configs) - len(valid_configs)
    if skipped:
        logger.warning(f"[{pipeline_name}] {skipped} table(s) missing metadata, skipped.")
    if not valid_configs:
        logger.warning(f"[{pipeline_name}] No valid table configs. Skipping MES sync batch.")
        return

    logger.info(f"[{pipeline_name}] Batch MES sync: {len(valid_configs)} process tables.")

    param_agg_df = (
        parameter_df
        .groupBy("mes_source", "process_number", "sap_plant_id", "line_number")
        .agg(F.max("result_timestamp").alias("parameter_timestamp"))
        .cache()
    )
    param_agg_df.count()
    logger.info(f"[{pipeline_name}] parameter_df pre-aggregated and cached.")

    valid_lines_df = F.broadcast(
            process_reference_df
            .select("process_number", F.col("mes_instance").alias("mes_source"), "line_number")
            .distinct()
    )
    process_dfs = []
    for table_config in valid_configs:
        try:
            df = (
                  spark.read.table(table_config["table"])
                  .filter(F.col("result_date") >= F.lit(last_2days))
                  .select(
                      F.lit(table_config["table"]).alias("process_table"),
                      F.lit(table_config["sap_plant_id"]).alias("sap_plant_id"),
                      F.lit(table_config["mes_source"]).alias("mes_source"),
                      F.lit(table_config["process_number"]).alias("process_number"),
                      "line_number",
                      "result_timestamp"
                  )
            )
            process_dfs.append(df)
        except Exception:
            logger.exception(f"[{table_config['table']}] Failed to build scan. Skipping.")

    if not process_dfs:
        logger.warning(f"[{pipeline_name}] No process table scans built. Skipping.")
        param_agg_df.unpersist()
        return

    all_process_df = functools_reduce(DataFrame.union, process_dfs)
    all_process_df = all_process_df.repartition(200, "sap_plant_id", "process_number")

    all_process_df = all_process_df.cache()
    all_process_df.count()

    process_agg_df = (
           all_process_df
            .groupBy("process_table", "sap_plant_id", "mes_source", "process_number", "line_number")
            .agg(F.max("result_timestamp").alias("process_timestamp"))
    )

    process_valid_df = process_agg_df.join(
           valid_lines_df, on=["process_number", "mes_source", "line_number"], how="inner"
    )

    comparison_df = process_valid_df.join(
            param_agg_df,
            on=["mes_source", "process_number", "sap_plant_id", "line_number"],
            how="left"
    )

    mismatched_df = (
        comparison_df
        .withColumn(
             "lag_seconds",
             F.abs(
                 F.unix_timestamp("process_timestamp") -
                 F.unix_timestamp("parameter_timestamp")
             )
        )
        .filter(F.col("lag_seconds") > 3600)
    )
    mismatch_count = mismatched_df.count()

    if mismatch_count == 0:
        logger.info(f"[{pipeline_name}] All lines are synced")
        param_agg_df.unpersist()
        return

    t_write_start = time.time()
    alert_df = (
        mismatched_df
        .select(
             F.lit(pipeline_name).alias("pipeline"),
             "sap_plant_id",
             F.concat(
                 F.col("process_table"),
                 F.lit(" [Line="),
                 F.col("line_number").cast("string"),
                 F.lit("]")
             ).alias("table_name"),
             F.least(
                 F.col("process_timestamp"),
                 F.col("parameter_timestamp")
             ).alias("last_modified"),
             F.current_timestamp().alias("current_timestamp"),
             F.lit(60).alias("threshold_minutes"),
             F.current_date().alias("date")
        )
        .join(plant_mapping_df, "sap_plant_id", "left")
        .select(
              "pipeline",
              "plant_name",
              "sap_plant_id",
              "table_name",
              "last_modified",
              "current_timestamp",
              "threshold_minutes",
              "date"
        )
    )

    alert_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(output_table)
    logger.warning(f"[{pipeline_name}] {mismatch_count} mismatched line(s) found. Alerts written.")
    all_process_df.unpersist()
    param_agg_df.unpersist()


def process_single_table(pipeline_name: str, table_config: dict, plants: dict, plant_mapping_df: DataFrame,
                         output_table: str, pipeline_plant_id_column: str = "sap_plant_id",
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

    pipeline_col = (F.col("product") if group_by_product else F.lit(pipeline_name))

    result_df = (
        modification_df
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
        spark.catalog.clearCache()
        gc.collect()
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
            for discovered_table in discovered:
                merged_config = {
                    **table_config,
                    **discovered_table
                }

                table_config_list.append(merged_config)
        else:
            table_config_list.append(table_config)

    return plant_id_column, threshold_minutes, timestamp_column, table_config_list


def process_pipeline_monitoring_data(config: dict, output_table: str, max_workers: int = 3) -> None:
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
    ).cache()

    pipelines = filter_pipelines(config["pipelines"])
    process_reference_table = config.get("process_reference_table")
    parameter_table = config.get("parameter_table")

    process_reference_df = None
    parameter_df = None

    all_pipeline_configs = {}
    for pipeline_name, pipeline_data in pipelines.items():
        plant_id_col, threshold, timestamp_col, table_configs = extract_pipeline_config(pipeline_data)
        all_pipeline_configs[pipeline_name] = {
             "pipeline_data": pipeline_data,
             "plant_id_col": plant_id_col,
             "threshold": threshold,
             "timestamp_col": timestamp_col,
             "table_configs": table_configs
        }

    has_mes_sync = any(pd.get("monitoring_type") == "mes_sync" for pd in pipelines.values())
    if has_mes_sync:
        if process_reference_table and parameter_table:
            logger.info("Loading and caching shared reference tables for MES sync monitoring")

            process_reference_df = (
                spark.read.table(process_reference_table)
                .select("process_number", "mes_instance", "line_number")
                .distinct()
                .cache()
            )
            process_reference_df.count()  # materialise cache

            all_mes_sync_configs = []
            for pname, cfg in all_pipeline_configs.items():
                if cfg["pipeline_data"].get("monitoring_type") == "mes_sync":
                    all_mes_sync_configs.extend(cfg["table_configs"])

            relevant_sap_ids = list(set(tc["sap_plant_id"] for tc in all_mes_sync_configs if tc.get("sap_plant_id")))
            relevant_mes_sources = list(set(tc["mes_source"] for tc in all_mes_sync_configs if tc.get("mes_source")))
            relevant_process_numbers = list(set(tc["process_number"] for tc in all_mes_sync_configs if tc.get("process_number")))

            logger.info(
                   f"Filtering parameter_df: {len(relevant_sap_ids)} plants, "
                   f"{len(relevant_mes_sources)} mes_sources, "
                   f"{len(relevant_process_numbers)} process_numbers"
            )

            last_2days = (datetime.now() - timedelta(days=2)).date()
            last_24h = datetime.now() - timedelta(hours=24)
            parameter_df = (
                spark.read.table(parameter_table)
                .filter(F.col("result_date") >= F.lit(last_2days))
                .filter(F.col("result_timestamp") >= F.lit(last_24h))
                .filter(F.col("sap_plant_id").isin(relevant_sap_ids))
                .filter(F.col("mes_source").isin(relevant_mes_sources))
                .filter(F.col("process_number").isin(relevant_process_numbers))
                .select("mes_source", "process_number", "sap_plant_id", "line_number", "result_timestamp")
                .cache()
            )
            parameter_df.count()  # materialise cache

            logger.info(f"Processing {len(pipelines)} pipelines")
        else:
            logger.warning(
               "mes_sync pipeline found but process_reference_table or parameter_table "
                "not set in config. MES sync monitoring will be skipped."
            )
    logger.info(f"Processing {len(pipelines)} pipelines")

    for pipeline_name, pipeline_extracted_config in all_pipeline_configs.items():
        pipeline_data  = pipeline_extracted_config["pipeline_data"]
        plant_id_col   = pipeline_extracted_config["plant_id_col"]
        threshold      = pipeline_extracted_config["threshold"]
        timestamp_col  = pipeline_extracted_config["timestamp_col"]
        table_configs  = pipeline_extracted_config["table_configs"]  # reuse — no re-discovery
        monitoring_type = pipeline_data.get("monitoring_type", "freshness")
        execution_mode  = pipeline_data.get("mode", "parallel").lower()

        total_tables = len(table_configs)
        processed_count = skipped_count = 0
        logger.info(f"[{pipeline_name}] Execution mode: {execution_mode}, Tables: {total_tables}")
        logger.info(f"[{pipeline_name}] Execution mode: {execution_mode}," f"Monitoring type:{monitoring_type}," f"Tables: {total_tables}")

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
                futures = {}
                if monitoring_type == "mes_sync":
                    future = executor.submit(
                          process_mes_sync_monitoring,
                          pipeline_name,
                          table_configs,          # all tables passed together
                          plants,
                          plant_mapping_df,
                          output_table,
                          process_reference_df,
                          parameter_df
                    )
                    futures[future] = pipeline_name
                else:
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
                                     output_table, plant_id_col, threshold, timestamp_col)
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
