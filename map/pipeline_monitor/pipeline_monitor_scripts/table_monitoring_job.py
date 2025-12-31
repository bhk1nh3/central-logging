"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import re
import gc
import time
from typing import Optional, List, Dict
from pyspark.sql import functions as F, DataFrame
from datetime import datetime, timedelta
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
from concurrent.futures import ThreadPoolExecutor, as_completed, TimeoutError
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


def process_single_table_with_timeout(
        pipeline_name: str,
        table_config: dict,
        plants: dict,
        plant_mapping: dict,
        output_table: str,
        pipeline_plant_id_column: str,
        pipeline_threshold: int,
        pipeline_timestamp_column: Optional[str],
        timeout_seconds: int
) -> dict:
    """
    Wrapper to process a single table with timeout using ThreadPoolExecutor.

    @return: Dictionary with status information.
    """
    executor = ThreadPoolExecutor(max_workers=1)
    future = executor.submit(
        process_single_table,
        pipeline_name, table_config, plants, plant_mapping,
        output_table, pipeline_plant_id_column, pipeline_threshold,
        pipeline_timestamp_column
    )

    input_table = table_config["table"]
    start_time = time.time()

    try:
        # Wait for completion with timeout
        future.result(timeout=timeout_seconds)
        elapsed_time = time.time() - start_time
        logger.info(f"[{input_table}] Completed in {elapsed_time:.2f}s")
        return {"status": "success", "table": input_table, "elapsed_time": elapsed_time}

    except TimeoutError:
        elapsed_time = time.time() - start_time
        logger.warning(f"[{input_table}] SKIPPED - Timeout after {elapsed_time:.2f}s (limit: {timeout_seconds}s)")
        future.cancel()
        return {"status": "timeout", "table": input_table, "elapsed_time": elapsed_time}

    except Exception as e:
        elapsed_time = time.time() - start_time
        error_msg = str(e)

        # Check if it's a memory error
        if "OutOfMemoryError" in error_msg or "MemoryError" in error_msg or "GC overhead" in error_msg:
            logger.warning(f"[{input_table}] SKIPPED - Memory error after {elapsed_time:.2f}s")
            return {"status": "memory_error", "table": input_table, "elapsed_time": elapsed_time}
        else:
            logger.error(f"[{input_table}] FAILED after {elapsed_time:.2f}s: {e}", exc_info=True)
            return {"status": "error", "table": input_table, "elapsed_time": elapsed_time, "error": error_msg}
    finally:
        executor.shutdown(wait=False)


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

    try:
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

        # Join and prepare result - coalesce to reduce partitions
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
            .coalesce(1)  # Reduce to single partition before writing
        )

        # Write results with reduced memory footprint
        result_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(output_table)

        logger.info(f"[{input_table}] Monitoring data written successfully")

    finally:
        # CRITICAL: Aggressive cleanup in finally block to ensure it always runs
        try:
            # Clear any cached data
            spark.catalog.clearCache()
        except:
            pass

        # Force Python garbage collection
        gc.collect()

        # Small delay to let JVM complete GC
        time.sleep(0.5)


def normalize_pipeline_config(pipeline_data: dict) -> tuple:
    """
    Normalize pipeline configuration and exclude tables listed in exclude_tables.
    """

    plant_id_column = pipeline_data.get("plant_id_column", "sap_plant_id")
    threshold_minutes = pipeline_data.get("threshold_minutes", 60)
    timestamp_column = pipeline_data.get("partitioned_date_column")

    if "table" in pipeline_data:
        return plant_id_column, threshold_minutes, timestamp_column, [pipeline_data]

    table_configs = pipeline_data.get("tables") or pipeline_data.get("items", [])
    normalized_tables = []

    for table_config in table_configs:
        table_pattern = table_config.get("table")
        exclude_tables = set(table_config.get("exclude_tables", []))

        # Expand wildcard / regex
        if table_pattern and ("*" in table_pattern or table_pattern.endswith("$")):
            discovered_tables = discover_tables_from_pattern(table_pattern)

            for discovered_table in discovered_tables:
                # 🚨 NEW: exclude specific tables
                if discovered_table in exclude_tables:
                    logger.info(
                        "Excluding table %s (configured in exclude_tables)",
                        discovered_table
                    )
                    continue

                normalized_tables.append({
                    **table_config,
                    "table": discovered_table
                })
        else:
            # Non-wildcard table
            if table_pattern in exclude_tables:
                logger.info(
                    "Excluding table %s (configured in exclude_tables)",
                    table_pattern
                )
                continue

            normalized_tables.append(table_config)

    return plant_id_column, threshold_minutes, timestamp_column, normalized_tables



def process_pipeline_monitoring_data_batched(
        config: dict,
        output_table: str,
        batch_size: int = 2,
        delay_between_batches: float = 5.0
) -> None:
    """
    Process tables in small batches with delays to prevent CPU/memory overload.

    @param config: Pipeline configuration dictionary.
    @param output_table: Fully qualified Delta table to write results.
    @param batch_size: Number of tables to process concurrently in each batch (default 2).
    @param delay_between_batches: Seconds to wait between batches for cleanup (default 5s).
    """
    plants = config["plants"]

    # Create plant mapping dictionary (lightweight, can be passed to threads)
    plant_mapping = {p["sap_plant_id"]: name for name, p in plants.items()}

    pipelines = filter_pipelines(config["pipelines"])
    logger.info(f"Processing {len(pipelines)} pipelines with batch_size={batch_size}")

    # Collect all tasks
    all_tasks = []
    for pipeline_name, pipeline_data in pipelines.items():
        (
            pipeline_plant_id_column,
            pipeline_threshold,
            pipeline_timestamp_column,
            table_configs
        ) = normalize_pipeline_config(pipeline_data)

        for table_config in table_configs:
            all_tasks.append((
                pipeline_name,
                table_config,
                plants,
                plant_mapping,
                output_table,
                pipeline_plant_id_column,
                pipeline_threshold,
                pipeline_timestamp_column
            ))

    total_tasks = len(all_tasks)
    total_batches = (total_tasks + batch_size - 1) // batch_size
    completed = 0
    failed = 0

    logger.info(f"Total tasks: {total_tasks}, Processing in {total_batches} batches")

    # Process in small batches
    for batch_num in range(total_batches):
        start_idx = batch_num * batch_size
        end_idx = min(start_idx + batch_size, total_tasks)
        batch_tasks = all_tasks[start_idx:end_idx]

        logger.info(f"Starting batch {batch_num + 1}/{total_batches} ({len(batch_tasks)} tables)")

        # Process this batch with limited concurrency
        with ThreadPoolExecutor(max_workers=batch_size) as executor:
            futures = []
            for task in batch_tasks:
                futures.append(
                    executor.submit(
                        process_single_table,
                        task[0], task[1], task[2], task[3],
                        task[4], task[5], task[6], task[7]
                    )
                )

            # Wait for batch to complete
            for future in as_completed(futures):
                try:
                    future.result()
                    completed += 1
                except Exception as e:
                    failed += 1
                    logger.error(f"Task failed: {e}", exc_info=True)

        logger.info(f"Batch {batch_num + 1} complete. Total progress: {completed}/{total_tasks}")

        # Cleanup between batches - AGGRESSIVE
        try:
            spark.catalog.clearCache()
            gc.collect()
            time.sleep(1)  # Additional pause for JVM GC
            logger.info(f"Cleared cache after batch {batch_num + 1}")
        except Exception as e:
            logger.warning(f"Could not clear cache: {e}")

        # Add delay between batches to let driver recover
        if batch_num < total_batches - 1:  # Don't delay after last batch
            logger.info(f"Waiting {delay_between_batches}s before next batch...")
            time.sleep(delay_between_batches)

    logger.info(f"All batches complete - Success: {completed}, Failed: {failed}")


def process_pipeline_monitoring_data_sequential(
        config: dict,
        output_table: str,
        cleanup_frequency: int = 5,
        timeout_seconds: int = 300,
        skip_list_file: str = "skipped_tables.txt"
) -> None:
    """
    Process tables completely sequentially (no threading) for maximum stability.
    Skips tables that take too long or cause memory errors.

    @param config: Pipeline configuration dictionary.
    @param output_table: Fully qualified Delta table to write results.
    @param cleanup_frequency: How often to perform aggressive cleanup (every N tables).
    @param timeout_seconds: Maximum seconds per table (default 300 = 5 minutes).
    @param skip_list_file: File to save list of skipped tables.
    """
    plants = config["plants"]
    plant_mapping = {p["sap_plant_id"]: name for name, p in plants.items()}

    pipelines = filter_pipelines(config["pipelines"])
    logger.info(f"Processing {len(pipelines)} pipelines SEQUENTIALLY with {timeout_seconds}s timeout per table")

    # Collect all tasks
    all_tasks = []
    for pipeline_name, pipeline_data in pipelines.items():
        (
            pipeline_plant_id_column,
            pipeline_threshold,
            pipeline_timestamp_column,
            table_configs
        ) = normalize_pipeline_config(pipeline_data)

        for table_config in table_configs:
            all_tasks.append((
                pipeline_name,
                table_config,
                plants,
                plant_mapping,
                output_table,
                pipeline_plant_id_column,
                pipeline_threshold,
                pipeline_timestamp_column
            ))

    total_tasks = len(all_tasks)
    completed = 0
    failed = 0
    skipped = 0
    timeout_count = 0
    memory_error_count = 0

    skipped_tables = []

    logger.info(f"Total tasks: {total_tasks}")

    # Process one by one
    for idx, task in enumerate(all_tasks, 1):
        table_name = task[1]['table']
        logger.info(f"Processing task {idx}/{total_tasks}: {table_name}")

        result = process_single_table_with_timeout(
            task[0], task[1], task[2], task[3],
            task[4], task[5], task[6], task[7],
            timeout_seconds
        )

        if result["status"] == "success":
            completed += 1
        elif result["status"] == "skipped":
            skipped += 1
        elif result["status"] == "timeout":
            timeout_count += 1
            skipped_tables.append(f"{table_name} - TIMEOUT ({result['elapsed_time']:.2f}s)")
        elif result["status"] == "memory_error":
            memory_error_count += 1
            skipped_tables.append(f"{table_name} - MEMORY_ERROR")
        else:
            failed += 1
            skipped_tables.append(f"{table_name} - ERROR: {result.get('error', 'Unknown')}")

        # Aggressive cleanup every N tables
        if idx % cleanup_frequency == 0:
            try:
                logger.info(f"Performing aggressive cleanup after {idx} tasks...")
                spark.catalog.clearCache()
                gc.collect()
                time.sleep(2)  # Pause for JVM GC to complete
                logger.info(
                    f"Cleanup complete. Stats: Success={completed}, Timeout={timeout_count}, Memory={memory_error_count}, Failed={failed}, Skipped={skipped}")
            except Exception as e:
                logger.warning(f"Could not complete cleanup: {e}")

    # Save skipped tables to file
    if skipped_tables:
        try:
            with open(skip_list_file, 'w') as f:
                f.write(f"Tables skipped during processing (Total: {len(skipped_tables)})\n")
                f.write(f"Generated: {datetime.now()}\n")
                f.write("=" * 80 + "\n\n")
                for skipped_table in skipped_tables:
                    f.write(f"{skipped_table}\n")
            logger.info(f"Skipped tables saved to {skip_list_file}")
        except Exception as e:
            logger.warning(f"Could not save skipped tables to file: {e}")

    logger.info(f"Sequential processing complete:")
    logger.info(f"  - Success: {completed}")
    logger.info(f"  - Timeout: {timeout_count}")
    logger.info(f"  - Memory Error: {memory_error_count}")
    logger.info(f"  - Failed: {failed}")
    logger.info(f"  - Skipped (excluded): {skipped}")
    logger.info(f"  - Total: {total_tasks}")


def main(mode: str = "batched") -> None:
    """
    Execute the monitoring workflow.

    @param mode: Processing mode - "batched" (default) or "sequential"
                 - "batched": Process 3 tables at a time with 2s delays between batches
                 - "sequential": Process one table at a time (slowest but most stable)
    """
    logger.info(f"Starting table monitoring job in {mode.upper()} mode")

    # Try to set Spark configurations (skip if cannot modify)
    try:
        spark.conf.set("spark.sql.adaptive.enabled", "true")
        spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
        spark.conf.set("spark.sql.shuffle.partitions", "200")
        logger.info("Applied Spark optimization configurations")
    except Exception as e:
        logger.warning(f"Could not set some Spark configurations: {e}")

    config = load_config("table_topic_config.yml")
    output_table = get_output_table_name(config, config_key="table_monitoring_output")
    create_monitoring_table(output_table)

    if mode == "sequential":
        logger.info("Using SEQUENTIAL mode (no threading, cleanup every 5 tables)")
        process_pipeline_monitoring_data_sequential(config, output_table, cleanup_frequency=5)
    else:
        logger.info("Using BATCHED mode (2 tables at a time, 5s delay between batches)")
        process_pipeline_monitoring_data_batched(
            config,
            output_table,
            batch_size=2,  # Process only 2 tables at a time
            delay_between_batches=5.0  # 5 second delay between batches
        )

    # Final cleanup
    try:
        spark.catalog.clearCache()
        gc.collect()
        logger.info("Final cleanup complete")
    except Exception as e:
        logger.warning(f"Could not perform final cleanup: {e}")

    logger.info("Table monitoring job completed successfully")


if __name__ == "__main__":
    # RECOMMENDED: Sequential mode with 5-minute timeout per table
    # Tables that take longer than 5 minutes will be skipped automatically
    # To change timeout, edit TIMEOUT_PER_TABLE inside main() function

    main(mode="sequential")

    # For faster processing but more risk, use batched mode:
    # main(mode="batched")