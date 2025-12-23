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
from typing import List, Dict
from typing import Optional
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from datetime import datetime, timedelta
from pyspark.sql.types import StructType, StructField, StringType, TimestampType
from logging_setup import setup_logging
from concurrent.futures import ThreadPoolExecutor, as_completed

logger = setup_logging()


def load_pipeline_config(filename: str = "table_topic_config.yml") -> dict:
    """
    Load pipeline configuration from YAML file.

    @param filename: Name of the YAML configuration file.
    @return: Parsed configuration dictionary.
    """
    parent_dir = os.path.dirname(os.getcwd())
    yaml_path = os.path.join(parent_dir, "config", filename)

    logger.info(f"Loading pipeline configuration from {yaml_path}")

    with open(yaml_path, "r") as f:
        return yaml.safe_load(f)


def get_output_table_name(config: dict) -> str:
    """
    Construct fully qualified output Delta table name.

    @param config: Pipeline configuration dictionary.
    @return: Fully qualified table name.
    """
    catalog = os.getenv("DATABRICKS_CATALOG_NAME")
    if not catalog:
        logger.error("DATABRICKS_CATALOG_NAME environment variable not set")
        raise EnvironmentError("DATABRICKS_CATALOG_NAME not set")

    logger.info(f"Catalog used from env: {catalog}")
    return f"{catalog}.{config['table_monitoring_output']}"


def create_monitoring_table(output_table: str) -> None:
    """
    Create the monitoring Delta table if it does not already exist.

    @param output_table: Fully qualified Delta table name.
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


def fetch_latest_modification_times(
    table_name: str,
    plant_id_list: list,
    plant_id_column: str,
    timestamp_column: str
) -> DataFrame:
    """
    Fetch the latest file modification times for given plants from the specified table.
    Optimized for partitioned tables with combined filters for best performance.
    """
    try:
        last_24h_time = datetime.now() - timedelta(days=1)
        last_2days_date = (datetime.now() - timedelta(days=2)).date()
        
        logger.info(
            f"[{table_name}] Fetching data: partition filter >= {last_2days_date}, "
            f"file modification filter >= {last_24h_time}, "
            f"plants={len(plant_id_list)}"
        )

        if not timestamp_column:
            logger.error(f"[{table_name}] timestamp_column is REQUIRED")
            raise ValueError("timestamp_column must be provided to avoid full table scan")

        # Combined filter for partition pruning + plant IDs (OPTIMIZED)
        df = (
            spark.read.table(table_name)
            .filter(
                (F.to_date(F.col(timestamp_column)) >= F.lit(last_2days_date)) &
                F.col(plant_id_column).isin(plant_id_list)
            )
            # Filter by file modification time
            .filter(F.col("_metadata.file_modification_time") >= F.lit(last_24h_time))
            # Select and aggregate
            .select(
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
        empty_schema = StructType([
            StructField("sap_plant_id", StringType(), True),
            StructField("last_modified", TimestampType(), True)
        ])
        return spark.createDataFrame([], empty_schema)

    except Exception as e:
        logger.error(f"Error fetching data from table '{table_name}': {e}", exc_info=True)
        empty_schema = StructType([
            StructField("sap_plant_id", StringType(), True),
            StructField("last_modified", TimestampType(), True)
        ])
        return spark.createDataFrame([], empty_schema)

def discover_tables_from_pattern(pattern: str) -> List[str]:
    """
    Discover tables in a given catalog and schema that match a wildcard or regex-based table name pattern.

    @param pattern: Fully qualified table pattern in the format <catalog>.<schema>.<table_pattern>.
                    Supports:
                      - Wildcard '*' (e.g., table_*)
                      - Regex ending with '$'
    @return: List of fully qualified table names that match the pattern.
    @raises ValueError: If the pattern format is invalid.
    @raises Exception: If Spark catalog access fails or another error occurs.
    """
    logger.info("Starting table discovery for pattern: %s", pattern)

    # Input validation
    if not pattern or pattern.count(".") < 2:
        raise ValueError(
            "Pattern must be in the format <catalog>.<schema>.<table_pattern>"
        )

    try:
        catalog, schema, table_pattern = pattern.split(".", 2)
        logger.debug(
            "Parsed pattern - catalog: %s, schema: %s, table_pattern: %s",
            catalog, schema, table_pattern
        )

        # Normalize wildcard-only patterns
        if table_pattern.startswith("*"):
            table_pattern = f".{table_pattern}"

        # Convert wildcard to regex
        regex_pattern = table_pattern.replace("*", ".*")
        compiled_regex = re.compile(regex_pattern)

        logger.debug("Compiled regex pattern: %s", regex_pattern)

        logger.info(
            "Fetching tables from catalog '%s', schema '%s'",
            catalog, schema
        )

        schema_tables = spark.catalog.listTables(f"{catalog}.{schema}")

        matched_tables: List[str] = []

        for table_info in schema_tables:
            if compiled_regex.match(table_info.name):
                matched_table = f"{catalog}.{schema}.{table_info.name}"
                matched_tables.append(matched_table)
                logger.debug("Matched table: %s", matched_table)

        logger.info(
            "Table discovery completed. %d tables matched.",
            len(matched_tables)
        )

        return matched_tables

    except Exception:
        logger.exception(
            "Failed to discover tables for pattern: %s", pattern
        )
        raise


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

    included_plants = {
        name: p for name, p in plants.items() if name not in excluded_plants
    }

    if not included_plants:
        logger.info(f"[{input_table}] Skipping table – all plants excluded")
        return

    logger.info(
        f"[{input_table}] Processing pipeline={pipeline_name}, "
        f"plants={len(included_plants)}"
    )

    plant_id_list = [p["sap_plant_id"] for p in included_plants.values()]

    modification_df = fetch_latest_modification_times(
        input_table,
        plant_id_list,
        plant_id_column,
        timestamp_column
    )

    threshold_expr = F.lit(table_threshold)
    for plant_name, threshold in plant_thresholds.items():
        threshold_expr = F.when(
            F.col("plant_name") == plant_name, threshold
        ).otherwise(threshold_expr)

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


def normalize_pipeline_config(pipeline_data: dict) -> tuple:
    """
    Normalize pipeline configuration by applying defaults and expanding table name patterns into explicit table entries.

    @param pipeline_data: Raw pipeline configuration dictionary.
    @return: Tuple containing:
             - plant_id_column (str): Plant ID column name.
             - threshold_minutes (int):  threshold in minutes.
             - timestamp_column (str): Partitioned date column.
             - table_config_list (List[Dict]): Expanded table-level configurations with fully qualified table names.
    """
    plant_id_column: str = pipeline_data.get("plant_id_column", "sap_plant_id")
    threshold_minutes: int = pipeline_data.get("threshold_minutes", 60)
    timestamp_column: str = pipeline_data.get("partitioned_date_column")

    # Single-table configuration
    if "table" in pipeline_data:
        return (
            plant_id_column,
            threshold_minutes,
            timestamp_column,
            [pipeline_data],
        )

    table_configs: List[Dict] = pipeline_data.get("tables", pipeline_data.get("items", []))

    table_config_list: List[Dict] = []

    for table_config in table_configs:
        table_name: str = table_config.get("table")

        # Detect wildcard or regex pattern
        is_pattern = (
            table_name
            and ("*" in table_name or table_name.endswith("$"))
        )

        if is_pattern:
            discovered_tables = discover_tables_from_pattern(table_name)

            for discovered_table in discovered_tables:
                expanded_config = table_config.copy()
                expanded_config["table"] = discovered_table
                table_config_list.append(expanded_config)
        else:
            table_config_list.append(table_config)

    return (
        plant_id_column,
        threshold_minutes,
        timestamp_column,
        table_config_list,
    )



def process_pipeline_monitoring_data(
    config: dict,
    output_table: str,
    max_workers: int = 8
) -> None:
    """
    Process all pipelines in parallel using threads.

    @param config: Full configuration dictionary.
    @param output_table: Output Delta table.
    @param max_workers: Number of worker threads.
    """
    plants = config["plants"]

    plant_mapping_df = spark.createDataFrame(
        [(p["sap_plant_id"], name) for name, p in plants.items()],
        ["sap_plant_id", "plant_name"]
    )

    logger.info(f"Starting pipeline processing with {max_workers} threads")

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = []

        for pipeline_name, pipeline_data in config["pipelines"].items():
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
                        plant_mapping_df,
                        output_table,
                        pipeline_plant_id_column,
                        pipeline_threshold,
                        pipeline_timestamp_column
                    )
                )

        for future in as_completed(futures):
            future.result()


def main() -> None:
    """
    Entry point for table monitoring job.
    """
    logger.info("Starting table monitoring job")

    config = load_pipeline_config()
    output_table = get_output_table_name(config)
    create_monitoring_table(output_table)
    process_pipeline_monitoring_data(config, output_table)

    logger.info("Table monitoring job completed successfully")


if __name__ == "__main__":
    main()
