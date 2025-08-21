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
from datetime import datetime
from logging_setup import setup_logging

logger = setup_logging()


def load_pipeline_config(filename: str = "plant_config.yml") -> dict:
    """
    Loads the YAML configuration file.

    @param filename: Path to the YAML config file.
    @return: Configuration as a dictionary.
    """
    parent_dir = os.path.dirname(os.getcwd())
    yaml_path = os.path.join(parent_dir, "config", filename)
    with open(yaml_path, "r") as f:
        config = yaml.safe_load(f)
    return config


def get_output_table_name(config: dict) -> str:
    """
    Builds the full output table name from catalog and config.

    @param config: Configuration dictionary.
    @return: Fully qualified table name.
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
    Creates the Delta table if it doesn't exist.

    @param output_table: Full table name.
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
        date date
    )
    USING DELTA
    """)
    logger.info(f"Monitoring table created or already exists: {output_table}")


def collect_latest_modification_data(config: dict) -> list:
    """
    Gets latest modification times for plants.

    @param config: Configuration dictionary.
    @return: List of monitoring data tuples.
    """
    results = []

    for pipeline_name, pipeline_info in config["pipelines"].items():
        input_table = pipeline_info["table"]
        plants = pipeline_info["plants"]

        logger.info(f"Processing pipeline: {pipeline_name} (table: {input_table})")

        for plant_name, plant_info in plants.items():
            sap_plant_id = plant_info["sap_plant_id"]
            logger.info(f"Processing plant: {plant_name} (pipeline: {pipeline_name})")
            try:
                df = (
                    spark.read.table(input_table)
                    .filter(F.col("sap_plant_id") == sap_plant_id)
                    .select("sap_plant_id", F.col("_metadata.file_modification_time").alias("last_modified"))
                )

                max_mod_df = df.agg(F.max("last_modified").alias("last_modified")).collect()[0]
                last_modified = max_mod_df["last_modified"]

                if last_modified is None:
                    logger.info(f"No data for plant '{plant_name}', skipping")
                    continue

                current_time = datetime.now()
                age_minutes = int(round((current_time.timestamp() - last_modified.timestamp()) / 60))
                date = last_modified.date()

                results.append((pipeline_name, plant_name, sap_plant_id, input_table,
                                last_modified, current_time, age_minutes, date))

            except Exception as e:
                logger.error(f"Error processing plant '{plant_name}' in pipeline '{pipeline_name}': {e}")
    return results


def save_monitoring_results(results: list, output_table: str) -> None:
    """
    Saves monitoring data into Delta table.

    @param results: List of monitoring data tuples.
    @param output_table: Full table name.
    @return: None
    """
    if results:
        result_df = spark.createDataFrame(
            results,
            schema=["pipeline", "plant_name", "sap_plant_id", "table_name",
                    "last_modified", "current_timestamp", "age_minutes", "date"]
        )
        result_df.write.format("delta").mode("append").option("overwriteSchema", "true").saveAsTable(output_table)
        logger.info(f"Monitoring data written to {output_table}")
    else:
        logger.info("No monitoring data to write.")


def main() -> None:
    """
    Runs the monitoring workflow.

    @return: None
    """
    config = load_pipeline_config()
    output_table = get_output_table_name(config)
    create_monitoring_table(output_table)
    results = collect_latest_modification_data(config)
    save_monitoring_results(results, output_table)


if __name__ == "__main__":
    main()

