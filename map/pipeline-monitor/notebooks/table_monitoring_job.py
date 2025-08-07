"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import yaml
from pyspark.sql import functions as F
from datetime import datetime
from logging_setup import setup_logging

logger = setup_logging()


def get_yaml_config(filename: str = "plant_config.yaml") -> dict:
    """
    Loads the YAML configuration file.

    @param filename: Path to the YAML config file.
    @return: Configuration data as a dictionary.
    """
    with open(filename, "r") as f:
        return yaml.safe_load(f)


def create_output_table(config: dict) -> None:
    """
    Creates the output Delta table if it doesn't already exist.

    @param config: Configuration dictionary containing OUTPUT_TABLE name.
    @return: None
    """
    spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {config["OUTPUT_TABLE"]} (
        pipeline STRING,
        plant_name STRING,
        sap_plant_id STRING,
        table_name STRING,
        last_modified TIMESTAMP,
        current_timestamp TIMESTAMP,
        age_minutes BIGINT
    )
    USING DELTA
    """)
    logger.info(f"Output table created: {config['OUTPUT_TABLE']}")


def process_pipelines_optimized(config: dict) -> list:
    """
    Processes all pipelines and plants to get latest modification times.

    @param config: Configuration dictionary with pipeline and plant info.
    @return: List of result with monitoring data.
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

                results.append((pipeline_name, plant_name, sap_plant_id, input_table,
                                last_modified, current_time, age_minutes))

            except Exception as e:
                logger.error(f"Error processing plant '{plant_name}' in pipeline '{pipeline_name}': {e}")
    return results


def write_monitoring_summary_to_table(results: list, config: dict) -> None:
    """
    Writes the monitoring results into the Delta table.

    @param results: List of records with monitoring data.
    @param config: Configuration dictionary with OUTPUT_TABLE info.
    @return: None
    """
    if results:
        result_df = spark.createDataFrame(
            results,
            schema=["pipeline", "plant_name", "sap_plant_id", "table_name",
                    "last_modified", "current_timestamp", "age_minutes"]
        )
        result_df.write.format("delta").mode("overwrite").saveAsTable(config['OUTPUT_TABLE'])
        logger.info(f"Monitoring data written to {config['OUTPUT_TABLE']}")
    else:
        logger.info("No monitoring data to write.")


def main() -> None:
    """
    Main entry point to run the monitoring workflow.

    @return: None
    """
    config = get_yaml_config()
    create_output_table(config)
    results = process_pipelines_optimized(config)
    write_monitoring_summary_to_table(results, config)


if __name__ == "__main__":
    main()
