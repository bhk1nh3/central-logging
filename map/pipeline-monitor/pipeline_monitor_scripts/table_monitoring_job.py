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
from typing import Dict, Union
from pyspark.sql.types import TimestampType
from pyspark.sql import DataFrame, SparkSession
from logging_setup import setup_logging

spark = SparkSession.builder.getOrCreate()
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
    # catalog = "bmlpdp_x_me_emea_d"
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
        age_minutes BIGINT
    )
    USING DELTA
    """)
    logger.info(f"Monitoring table created or already exists: {output_table}")


def collect_latest_modification_data(config: dict) -> Dict[str, DataFrame]:
    """
    Gets latest modification times for plants, returning one DataFrame per table.

    @param config: Configuration dictionary.
    @return: Dictionary mapping table names to DataFrames with plant modification data.
    """
    results = {}
    current_time = datetime.now()

    for pipeline_name, pipeline_info in config["pipelines"].items():
        input_table = pipeline_info["table"]
        plants = pipeline_info["plants"]

        logger.info(f"Processing pipeline: {pipeline_name} (table: {input_table})")

        # Get all plant IDs for this pipeline
        plant_ids = [plant_info["sap_plant_id"] for plant_info in plants.values()]

        try:
            # Single query per table using groupBy
            df = (
                spark.read.table(input_table)
                .filter(F.col("sap_plant_id").isin(plant_ids))
                .select("sap_plant_id", F.col("_metadata.file_modification_time").alias("last_modified"))
                .groupBy("sap_plant_id")
                .agg(F.max("last_modified").alias("last_modified"))
            )

            # Add pipeline and plant name information
            plant_lookup = {plant_info["sap_plant_id"]: plant_name
                            for plant_name, plant_info in plants.items()}

            # Add additional columns
            df_with_metadata = (
                df.withColumn("pipeline_name", F.lit(pipeline_name))
                .withColumn("input_table", F.lit(input_table))
                .withColumn("current_time", F.lit(current_time).cast(TimestampType()))
                .withColumn("age_minutes",
                            F.round((F.unix_timestamp(F.lit(current_time)) -
                                     F.unix_timestamp("last_modified")) / 60).cast("int"))
            )

            # Add plant names using a map
            plant_name_expr = F.create_map([F.lit(x) for x in
                                            [item for sublist in plant_lookup.items()
                                             for item in sublist]])
            df_final = df_with_metadata.withColumn("plant_name",
                                                   plant_name_expr[F.col("sap_plant_id")])

            # Filter out null modification times
            df_final = df_final.filter(F.col("last_modified").isNotNull())

            results[input_table] = df_final

        except Exception as e:
            logger.error(f"Error processing table '{input_table}' for pipeline '{pipeline_name}': {e}")

    return results


def save_monitoring_results(results: Dict[str, DataFrame], output_table: str) -> None:
    """
    Saves monitoring data into Delta table.

    @param results: Dictionary mapping table names to DataFrames with monitoring data.
    @param output_table: Full table name.
    @return: None
    """
    if results:
        # Union all DataFrames in the dictionary to one DataFrame
        combined_df = None
        for df in results.values():
            if combined_df is None:
                combined_df = df
            else:
                combined_df = combined_df.unionByName(df)

        if combined_df is not None:
            combined_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
                output_table)
            logger.info(f"Monitoring data written to {output_table}")
        else:
            logger.info("No data to write after combining results.")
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

