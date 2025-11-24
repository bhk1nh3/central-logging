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
from concurrent.futures import ThreadPoolExecutor, as_completed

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


def process_single_table(
        pipeline_name: str,
        table_info: dict,
        plants: dict,
        plant_mapping_df: DataFrame,
        plant_id_column: str,
        pipeline_threshold: int,
        output_table: str
) -> None:
    """
    Process a single table for monitoring data collection.

    @param pipeline_name: Name of the pipeline.
    @param table_info: Dictionary containing table configuration.
    @param plants: Dictionary of all plants.
    @param plant_mapping_df: DataFrame mapping plant IDs to names.
    @param plant_id_column: Column name for plant ID.
    @param pipeline_threshold: Default threshold for the pipeline.
    @param output_table: Output Delta table name.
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
        return

    plant_id_list = [p["sap_plant_id"] for p in included_plants.values()]
    logger.info(
        f"Processing table: {input_table} with column '{plant_id_column}', "
        f"table threshold: {table_threshold} min, "
        f"plant overrides: {plant_thresholds}, "
        f"{len(included_plants)} included plants"
    )

    modification_df = fetch_latest_modification_times(input_table, plant_id_list, plant_id_column)

    threshold_expr = F.lit(table_threshold)
    for plant_name, threshold_value in plant_thresholds.items():
        threshold_expr = F.when(
            F.col("plant_name") == plant_name, threshold_value
        ).otherwise(threshold_expr)

    result_df = (
        modification_df
        .join(plant_mapping_df, "sap_plant_id", "inner")
        .filter(~F.col("plant_name").isin(excluded_plants))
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

    result_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(output_table)

    logger.info(
        f"Pipeline {pipeline_name}, Table {input_table} done. "
        f"Plants processed: {len(included_plants)}"
    )


def process_pipeline_monitoring_data(config: dict, output_table: str, max_workers: int = 8) -> None:
    """
    Process monitoring data for all pipelines in parallel using multithreading.

    Uses ThreadPoolExecutor to process multiple tables concurrently. This is efficient
    because Spark operations are I/O-bound (waiting for reads/writes), allowing threads
    to work while others are waiting.

    @param config: Configuration dictionary containing pipeline and plant details.
    @param output_table: Name of the Delta table to store monitoring results.
    @param max_workers: Maximum number of parallel threads (default: 8 for 8-core setup).
    """
    plants = config["plants"]
    plant_mapping_data = [(p["sap_plant_id"], name) for name, p in plants.items()]
    plant_mapping_df = spark.createDataFrame(plant_mapping_data, ["sap_plant_id", "plant_name"])

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = []

        for pipeline_name, pipeline_info in config["pipelines"].items():
            tables = pipeline_info.get("tables", [])
            plant_id_column = pipeline_info.get("plant_id_column", "sap_plant_id")
            pipeline_threshold = pipeline_info.get("threshold_minutes", 60)

            logger.info(
                f"Processing pipeline: {pipeline_name} with {len(tables)} tables "
                f"and default threshold: {pipeline_threshold} minutes"
            )

            for table_info in tables:
                future = executor.submit(
                    process_single_table,
                    pipeline_name,
                    table_info,
                    plants,
                    plant_mapping_df,
                    plant_id_column,
                    pipeline_threshold,
                    output_table
                )
                futures.append(future)

        for future in as_completed(futures):
            try:
                future.result()
            except Exception as e:
                logger.error(f"Error in thread execution: {e}")


def main() -> None:
    """
    Execute the monitoring workflow:
    1. Load configuration.
    2. Get the output table name.
    3. Create the monitoring table if it doesn't exist.
    4. Collect latest modification data for plants in parallel using threads.
    5. Each thread processes a table and writes results to the Delta table.

    Threading is optimal here because:
    - Spark queries are I/O-bound (disk reads, network, Delta writes)
    - While one thread waits for Spark operations, others can work
    - All 8 cores are utilized by Spark for each query's internal operations
    """
    config = load_pipeline_config()
    output_table = get_output_table_name(config)
    create_monitoring_table(output_table)
    process_pipeline_monitoring_data(config, output_table)


if __name__ == "__main__":
    main()