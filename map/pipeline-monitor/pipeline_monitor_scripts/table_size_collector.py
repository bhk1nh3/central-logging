
"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import os
from typing import Any, List
from datetime import datetime
import yaml
from pyspark.sql import Row, DataFrame
from pyspark.sql.functions import col, lit
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType, LongType
from logging_setup import setup_logging

logger = setup_logging()


def load_config(filename: str = "data_volume_fetcher.yml") -> dict:
    """
    Load the Kafka metrics pipeline configuration from a YAML file.

    @param filename: Name of the YAML configuration file (default: 'topics.yml').
    @return: Dictionary containing the pipeline configuration.
    """
    logger.info(f"Loading configuration from {filename}")
    parent_dir = os.path.dirname(os.getcwd())
    yaml_path = os.path.join(parent_dir, "config", filename)
    with open(yaml_path, "r") as f:
        config = yaml.safe_load(f)
    return config


def get_output_table_name(output_table_str: str) -> str:
    """
    Build the fully qualified output table name using the catalog and config.

    @param output_table_str: Schema and table name string.
    @return: Fully qualified Delta table name as a string.
    """
    catalog = os.getenv("DATABRICKS_CATALOG_NAME")
    if catalog:
        logger.info(f"Catalog used from env: {catalog}")
    else:
        logger.error("DATABRICKS_CATALOG_NAME not set.")

    output_table = f"{catalog}.{output_table_str}"
    return output_table


def get_table_list(catalogs: List[str]) -> DataFrame:
    """
    Retrieve a list of tables for the specified catalogs.

    @param catalogs: List of catalog names to query.
    @return: Spark DataFrame containing table metadata (catalog, schema, name, type).
    """
    query = f"""
    SELECT
      table_catalog,
      table_schema,
      table_name,
      table_type
    FROM system.information_schema.tables
    WHERE table_catalog IN ({','.join([f"'{c}'" for c in catalogs])})
    ORDER BY table_catalog, table_schema, table_name
    """
    logger.info("Executing table metadata query for catalogs: %s", catalogs)
    return spark.sql(query)


def get_table_size(table_full_name: str) -> tuple:
    """
    Retrieve size information (in MB and GB) for a specific table.

    @param table_full_name: Fully qualified table name (catalog.schema.table).
    @return: Tuple of (sizeInBytes, sizeInGb, sizeInMb) or (None, None, None) if unavailable.
    """
    try:
        detail_df = spark.sql(f"DESCRIBE DETAIL {table_full_name}")
        size_bytes = detail_df.collect()[0]["sizeInBytes"]

        if size_bytes and size_bytes > 0:
            return (size_bytes, size_bytes / (1024 ** 3), size_bytes / (1024 ** 2))
        else:
            return (None, None, None)
    except Exception:
        logger.warning("Error reading size for %s:", table_full_name)
        return (None, None, None)


def get_schema() -> StructType:
    """
    Define and return the schema for table size results.

    @return: StructType schema definition.
    """
    return StructType([
        StructField("table_catalog", StringType(), True),
        StructField("table_schema", StringType(), True),
        StructField("table_name", StringType(), True),
        StructField("table_type", StringType(), True),
        StructField("sizeInBytes", LongType(), True),
        StructField("sizeInGb", DoubleType(), True),
        StructField("sizeInMb", DoubleType(), True),
        StructField("processed_date", TimestampType(), True)
    ])


def process_and_append_tables(tables_df: Any, output_table: str, batch_size: int = 50):
    """
    Process tables in batches and append results to output table.
    Views are skipped and logged.

    @param tables_df: DataFrame containing table metadata.
    @param output_table: Fully qualified name of the output table.
    @param batch_size: Number of tables to process before writing (default: 50).
    """
    schema = get_schema()
    current_timestamp = datetime.now()

    tables_list = tables_df.collect()
    total_tables = len(tables_list)
    batch_data = []
    skipped_views = 0

    for idx, row in enumerate(tables_list, 1):
        tbl_full_name = f"{row.table_catalog}.{row.table_schema}.{row.table_name}"

        if row.table_type == "VIEW" or row.table_type == "MATERIALIZED_VIEW":
            logger.info("Skipping VIEW %d/%d: %s", idx, total_tables, tbl_full_name)
            skipped_views += 1
            continue

        logger.info("Processing table %d/%d: %s", idx, total_tables, tbl_full_name)

        size_bytes, size_gb, size_mb = get_table_size(tbl_full_name)

        batch_data.append(Row(
            table_catalog=row.table_catalog,
            table_schema=row.table_schema,
            table_name=row.table_name,
            table_type=row.table_type,
            sizeInBytes=size_bytes,
            sizeInGb=size_gb,
            sizeInMb=size_mb,
            processed_date=current_timestamp
        ))

        # Write batch when it reaches batch_size or it's the last item
        if len(batch_data) >= batch_size or idx == total_tables:
            if batch_data:
                batch_df = spark.createDataFrame(batch_data, schema)
                batch_df.write.format("delta").mode("append").saveAsTable(output_table)
                logger.info("Written batch of %d tables to output table", len(batch_data))
                batch_data = []  # Clear batch

    logger.info("Total views skipped: %d", skipped_views)


def main():
    """
    Main entry point for the table size collection script.

    This script collects and stores detailed size metrics for all tables
    across multiple specified catalogs within the Databricks environment.
    It queries the `system.information_schema.tables` view to identify all
    tables, skips views entirely, retrieves physical storage sizes using
    `DESCRIBE DETAIL`, and writes the results to a Delta table for reporting
    or capacity monitoring.

    Workflow:
      1. Retrieves the list of catalogs to process.
      2. Builds a fully qualified output table path based on the active catalog.
      3. Collects table metadata (catalog, schema, table name, table type).
      4. Skips all views with logging.
      5. Processes remaining tables in configurable batches to prevent driver memory overload.
      6. Retrieves each table's size in bytes, MB, and GB via `DESCRIBE DETAIL`.
      7. Appends size information to the target Delta table incrementally.
      8. Logs all progress, warnings, and errors for operational traceability.
    """
    logger.info("Starting table size collection process.")

    fetcher_config = load_config("data_volume_fetcher.yml").get("DataVolumeFetcher", {})
    catalogs = fetcher_config.get("catalogs", [])
    output_table_str = fetcher_config.get("output_table")

    if not catalogs or not output_table_str:
        logger.error("Missing 'catalogs' or 'output_table' in configuration file.")
        return

    logger.info(f"Catalogs loaded from config: {catalogs}")
    logger.info(f"Output table configured: {output_table_str}")

    output_table = get_output_table_name(output_table_str)
    tables_df = get_table_list(catalogs)
    process_and_append_tables(tables_df, output_table)

    logger.info("Table size collection process completed successfully.")


if __name__ == "__main__":
    main()
