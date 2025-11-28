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


def get_output_table_name(config: dict) -> str:
    """
    Build the fully qualified output table name using the catalog and config.

    @param config: Dictionary containing the configuration with 'OUTPUT_TABLE' key.
    @return: Fully qualified Delta table name as a string.
    """
    catalog = os.getenv("DATABRICKS_CATALOG_NAME")
    if catalog:
        logger.info(f"Catalog used from env: {catalog}")
    else:
        logger.error("DATABRICKS_CATALOG_NAME not set.")

    output_table = f"{catalog}.{config['OUTPUT_TABLE']}"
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
        table_name: str, plant_id_list: list, plant_id_column: str
) -> DataFrame:
    """
    Fetch the latest file modification times for given plants from the specified table.

    @param table_name: Name of the source Delta table.
    @param plant_id_list: List of plant IDs to filter.
    @param plant_id_column: Column name in the table representing plant IDs.
    @return: Spark DataFrame with sap_plant_id and last_modified columns.
    """
    try:
        df = spark.read.table(table_name).filter(F.col(plant_id_column).isin(plant_id_list))

        last_24h_time = datetime.now() - timedelta(days=1)
        df = df.filter(F.col("_metadata.file_modification_time") >= F.lit(last_24h_time))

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


def collect_table_data(
        pipeline_name: str,
        table_info: dict,
        plants: dict,
        plant_id_column: str,
        pipeline_threshold: int
) -> list:
    """
    Process a single table and return raw data as Python list.
    No Spark DataFrames created here - just data collection.

    @param pipeline_name: Name of the pipeline.
    @param table_info: Dictionary containing table configuration.
    @param plants: Dictionary of all plants.
    @param plant_id_column: Column name for plant ID.
    @param pipeline_threshold: Default threshold for the pipeline.
    @return: List of tuples with monitoring data, or empty list if skipped.
    """
    input_table = table_info["name"]
    excluded_plants = set(table_info.get("exclude_plants", []))
    table_threshold = table_info.get("threshold_minutes", pipeline_threshold)
    plant_thresholds = table_info.get("plant_thresholds", {})

    included_plants = {
        name: p for name, p in plants.items() if name not in excluded_plants
    }

    if not included_plants:
        logger.info(f"Skipping table {input_table}, all plants excluded: {excluded_plants}")
        return []

    plant_id_list = [p["sap_plant_id"] for p in included_plants.values()]
    logger.info(
        f"Processing table: {input_table} with column '{plant_id_column}', "
        f"table threshold: {table_threshold} min, "
        f"plant overrides: {plant_thresholds}, "
        f"{len(included_plants)} included plants"
    )

    modification_df = fetch_latest_modification_times(input_table, plant_id_list, plant_id_column)

    # Collect to Python - this is small data (one row per plant)
    modification_data = modification_df.collect()

    # Build plant_id to plant_name mapping
    plant_id_to_name = {p["sap_plant_id"]: name for name, p in plants.items()}

    # Process in Python
    current_ts = datetime.now()
    current_date = current_ts.date()
    results = []

    for row in modification_data:
        sap_plant_id = row["sap_plant_id"]
        plant_name = plant_id_to_name.get(sap_plant_id)

        # Skip excluded plants
        if plant_name in excluded_plants:
            continue

        # Get threshold for this plant
        threshold = plant_thresholds.get(plant_name, table_threshold)

        results.append((
            pipeline_name,
            plant_name,
            sap_plant_id,
            input_table,
            row["last_modified"],
            current_ts,
            threshold,
            current_date
        ))

    logger.info(
        f"Pipeline {pipeline_name}, Table {input_table} done. "
        f"Collected {len(results)} records"
    )

    return results


def process_pipeline_monitoring_data(config: dict, output_table: str) -> None:
    """
    Process monitoring data for all pipelines and write once from collected data.
    Optimized for single-node: no unions, just one DataFrame from Python list.

    @param config: Configuration dictionary containing pipeline and plant details.
    @param output_table: Name of the Delta table to store monitoring results.
    """
    plants = config["plants"]
    all_records = []

    for pipeline_name, pipeline_info in config["pipelines"].items():
        tables = pipeline_info.get("tables", [])
        plant_id_column = pipeline_info.get("plant_id_column", "sap_plant_id")
        pipeline_threshold = pipeline_info.get("threshold_minutes", 60)

        logger.info(
            f"Processing pipeline: {pipeline_name} with {len(tables)} tables "
            f"and default threshold: {pipeline_threshold} minutes"
        )

        for table_info in tables:
            try:
                records = collect_table_data(
                    pipeline_name,
                    table_info,
                    plants,
                    plant_id_column,
                    pipeline_threshold
                )

                all_records.extend(records)

            except Exception as e:
                logger.error(f"Error processing table {table_info.get('name', 'unknown')}: {e}")

    # Single DataFrame creation from all collected data
    if all_records:
        logger.info(f"Creating DataFrame from {len(all_records)} total records...")

        schema = StructType([
            StructField("pipeline", StringType(), True),
            StructField("plant_name", StringType(), True),
            StructField("sap_plant_id", StringType(), True),
            StructField("table_name", StringType(), True),
            StructField("last_modified", TimestampType(), True),
            StructField("current_timestamp", TimestampType(), True),
            StructField("threshold_minutes", IntegerType(), True),
            StructField("date", StringType(), True)
        ])

        final_df = spark.createDataFrame(all_records, schema)

        # Optimize for single node
        final_df = final_df.coalesce(1)

        logger.info(f"Writing {len(all_records)} records to {output_table}...")
        final_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(output_table)

        logger.info(f"Successfully written data from {len(all_records)} records in a single operation")
    else:
        logger.warning("No results to write")


def main() -> None:
    """
    Execute the monitoring workflow:
    1. Load configuration.
    2. Get the output table name.
    3. Create the monitoring table if it doesn't exist.
    4. Collect latest modification data for plants sequentially.
    5. Save results to the Delta table in a single write.
    """
    config = load_pipeline_config()
    output_table = get_output_table_name(config)
    create_monitoring_table(output_table)
    process_pipeline_monitoring_data(config, output_table)


if __name__ == "__main__":
    main()