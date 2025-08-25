"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import os
import yaml
from pyspark.sql import functions as F
from datetime import datetime, timedelta
import pyspark.pandas as ps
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
    @return: None
    """
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {output_table} (
        pipeline STRING,
        plant_name STRING,
        sap_plant_id STRING,
        table_name STRING,
        last_modified TIMESTAMP,
        current_timestamp TIMESTAMP,
        age_minutes BIGINT,
        date DATE
    )
    USING DELTA
    """)
    logger.info(f"Monitoring table created or already exists: {output_table}")


def fetch_latest_modification_times(table_name: str, plant_id_list: list, last_24h_only: bool = True) -> dict:
    """
    Fetch the latest file modification times for given plants from the specified table.

    @param table_name: Name of the source Delta table.
    @param plant_id_list: List of SAP plant IDs to filter.
    @param last_24h_only: If True, fetch only data modified in the last 24 hours; otherwise, fetch all data.
    @return: Dictionary mapping 'sap_plant_id' to its latest modification timestamp.
    """
    try:
        df = spark.read.table(table_name).filter(F.col("sap_plant_id").isin(plant_id_list))

        if last_24h_only:
            last_24h_time = datetime.now() - timedelta(days=1)
            df = df.filter(F.col("_metadata.file_modification_time") >= F.lit(last_24h_time))

        df = df.select(
            "sap_plant_id",
            F.col("_metadata.file_modification_time").alias("last_modified")
        )

        max_mod_df = (
            df.groupBy("sap_plant_id")
            .agg(F.max("last_modified").alias("last_modified"))
            .collect()
        )

        return {row["sap_plant_id"]: row["last_modified"] for row in max_mod_df}

    except Exception as e:
        logger.error(f"Error fetching data from table '{table_name}': {e}")
        return {}


def collect_latest_modification_data(config: dict) -> list:
    """
    Collect the latest modification times for all plants across pipelines.

    Process:
    1. Attempt to fetch data modified in the last 24 hours.
    2. If any plants have no recent data, fetch their data from the entire table.
    3. Compute age (in minutes) and build a result list.

    @param config: Configuration dictionary containing pipeline and plant details.
    @return: List of dictionaries containing monitoring results for each plant.
    """
    results = []
    current_time = datetime.now()

    for pipeline_name, pipeline_info in config["pipelines"].items():
        input_table = pipeline_info["table"]
        plant_details = pipeline_info["plants"]

        logger.info(f"Processing pipeline: {pipeline_name} (table: {input_table})")

        plant_id_list = [plant_info["sap_plant_id"] for plant_info in plant_details.values()]
        plant_name_map = {plant_info["sap_plant_id"]: plant_name for plant_name, plant_info in plant_details.items()}

        # Step 1 - Fetch from last 24 hours
        plant_recent_modifications = fetch_latest_modification_times(input_table, plant_id_list, last_24h_only=True)

        # Identify missing plants
        missing_plant_ids = [plant_id for plant_id in plant_id_list if plant_id not in plant_recent_modifications]

        # Step 2 -  If missing, query full table
        full_data_map = {}
        if missing_plant_ids:
            logger.info(f"{len(missing_plant_ids)} plants missing in last 24h data, fetching from full table...")
            full_data_map = fetch_latest_modification_times(input_table, missing_plant_ids, last_24h_only=False)

        # Combine results
        for plant_id in plant_id_list:
            plant_name = plant_name_map[plant_id]
            last_modified = plant_recent_modifications.get(plant_id) or full_data_map.get(plant_id)

            if last_modified:
                age_minutes = int(round((current_time.timestamp() - last_modified.timestamp()) / 60))
                date = last_modified.date()
            else:
                age_minutes = None
                date = None
                logger.warning(f"No data found for plant {plant_id} in full table.")

            results.append({
                'pipeline': pipeline_name,
                'plant_name': plant_name,
                'sap_plant_id': plant_id,
                'table_name': input_table,
                'last_modified': last_modified,
                'current_timestamp': current_time,
                'age_minutes': age_minutes,
                'date': date
            })

        logger.info(f"Pipeline {pipeline_name} completed: processed {len(plant_id_list)} plants")

    return results


def save_monitoring_results(results: list, output_table: str) -> None:
    """
    Save monitoring results into the specified Delta table.

    @param results: List of monitoring result dictionaries.
    @param output_table: Fully qualified Delta table name where data will be saved.
    @return: None
    """
    if results:
        result_df = spark.createDataFrame(results)
        result_df.write.format("delta").mode("append").option("overwriteSchema", "true").saveAsTable(output_table)
        logger.info(f"Monitoring data written to {output_table}")
    else:
        logger.info("No monitoring data to write.")


def main() -> None:
    """
    Execute the monitoring workflow:
    1. Load configuration.
    2. Get the output table name.
    3. Create the monitoring table if it doesn't exist.
    4. Collect latest modification data for plants.
    5. Save results to the Delta table.

    @return: None
    """
    config = load_pipeline_config()
    output_table = get_output_table_name(config)
    create_monitoring_table(output_table)
    results = collect_latest_modification_data(config)
    save_monitoring_results(results, output_table)


if __name__ == "__main__":
    main()
