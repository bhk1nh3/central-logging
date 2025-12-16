"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import os
import yaml
from datetime import datetime, timedelta
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType, IntegerType
)
from logging_setup import setup_logging

logger = setup_logging()


def load_pipeline_config(filename: str = "table_topic_config.yml") -> dict:
    """
    Load the pipeline configuration from a YAML file.

    @param filename: Name of the YAML configuration file.
    @return: Dictionary containing the pipeline configuration.
    """
    parent_dir = os.path.dirname(os.getcwd())
    yaml_path = os.path.join(parent_dir, "config", filename)
    with open(yaml_path, "r") as f:
        return yaml.safe_load(f)


def get_output_table_name(config: dict) -> str:
    """
    Build the fully qualified output table name using the catalog
    specified in the environment variable.

    @param config: Pipeline configuration dictionary.
    @return: Fully qualified Delta table name.
    """
    catalog = os.getenv("DATABRICKS_CATALOG_NAME")
    if not catalog:
        raise RuntimeError("DATABRICKS_CATALOG_NAME not set")
    return f"{catalog}.{config['table_monitoring_output']}"


def create_monitoring_table(output_table: str) -> None:
    """
    Create the Delta monitoring table if it does not exist.

    @param output_table: Fully qualified Delta table name.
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
    table_name: str,
    plant_id_list: list,
    plant_id_column: str
) -> DataFrame:
    """
    Fetch the latest file modification times per plant from a Delta table
    using file-level metadata scan.

    @param table_name: Name of the source Delta table.
    @param plant_id_list: List of plant IDs to include.
    @param plant_id_column: Column representing plant ID in the source table.
    @return: DataFrame with sap_plant_id and last_modified timestamp.
    """
    last_24h_time = datetime.now() - timedelta(days=1)

    return (
        spark.read.table(table_name)
        .filter(F.col(plant_id_column).isin(plant_id_list))
        .filter(F.col("_metadata.file_modification_time") >= F.lit(last_24h_time))
        .select(
            F.col(plant_id_column).alias("sap_plant_id"),
            F.col("_metadata.file_modification_time").alias("last_modified")
        )
        .groupBy("sap_plant_id")
        .agg(F.max("last_modified").alias("last_modified"))
    )


def process_single_table(
    pipeline_name: str,
    table_config: dict,
    plants: dict,
    plant_mapping_df: DataFrame,
    pipeline_plant_id_column: str = "sap_plant_id",
    pipeline_threshold: int = 60
) -> DataFrame | None:
    """
    Process a single source table and generate monitoring records.

    @param pipeline_name: Name of the pipeline.
    @param table_config: Configuration dictionary for the table.
    @param plants: Dictionary containing all plant definitions.
    @param plant_mapping_df: DataFrame mapping sap_plant_id to plant_name.
    @param pipeline_plant_id_column: Default plant ID column name.
    @param pipeline_threshold: Default freshness threshold in minutes.
    @return: DataFrame with monitoring records or None if no data.
    """
    input_table = table_config["table"]
    excluded_plants = set(table_config.get("exclude_plants", []))
    table_threshold = table_config.get("threshold_minutes", pipeline_threshold)
    plant_thresholds = table_config.get("plant_thresholds", {})
    plant_id_column = table_config.get("plant_id_column", pipeline_plant_id_column)

    included_plants = {
        name: p for name, p in plants.items() if name not in excluded_plants
    }

    if not included_plants:
        logger.info(f"Skipping table {input_table}: all plants excluded")
        return None

    plant_id_list = [p["sap_plant_id"] for p in included_plants.values()]

    logger.info(
        f"Processing table {input_table} "
        f"(plants={len(plant_id_list)}, threshold={table_threshold} min)"
    )

    modification_df = fetch_latest_modification_times(
        input_table, plant_id_list, plant_id_column
    )

    if modification_df.rdd.isEmpty():
        return None

    threshold_expr = F.lit(table_threshold)
    for plant_name, threshold_value in plant_thresholds.items():
        threshold_expr = F.when(
            F.col("plant_name") == plant_name, threshold_value
        ).otherwise(threshold_expr)

    return (
        modification_df
        .join(F.broadcast(plant_mapping_df), "sap_plant_id", "inner")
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


def normalize_pipeline_config(pipeline_data: dict) -> tuple:
    """
    Normalize pipeline configuration into a common structure.

    @param pipeline_data: Pipeline configuration dictionary.
    @return: Tuple of (plant_id_column, threshold_minutes, table_configs).
    """
    plant_id_column = pipeline_data.get("plant_id_column", "sap_plant_id")
    threshold_minutes = pipeline_data.get("threshold_minutes", 60)

    if isinstance(pipeline_data.get("tables"), list):
        table_configs = pipeline_data["tables"]
    elif isinstance(pipeline_data.get("items"), list):
        table_configs = pipeline_data["items"]
    elif "table" in pipeline_data:
        table_configs = [pipeline_data]
    else:
        table_configs = []

    return plant_id_column, threshold_minutes, table_configs


def process_pipeline_monitoring_data(config: dict, output_table: str) -> None:
    """
    Process monitoring data for all pipelines and write results to Delta table.

    @param config: Pipeline configuration dictionary.
    @param output_table: Fully qualified Delta output table name.
    """
    plants = config["plants"]

    plant_mapping_df = spark.createDataFrame(
        [(p["sap_plant_id"], name) for name, p in plants.items()],
        ["sap_plant_id", "plant_name"]
    )

    result_dfs = []

    for pipeline_name, pipeline_data in config["pipelines"].items():
        pipeline_plant_id_column, pipeline_threshold, table_configs = \
            normalize_pipeline_config(pipeline_data)

        for table_config in table_configs:
            if "table" not in table_config:
                continue

            df = process_single_table(
                pipeline_name,
                table_config,
                plants,
                plant_mapping_df,
                pipeline_plant_id_column,
                pipeline_threshold
            )

            if df is not None:
                result_dfs.append(df)

    if not result_dfs:
        logger.warning("No monitoring data produced")
        return

    final_df = result_dfs[0]
    for df in result_dfs[1:]:
        final_df = final_df.unionByName(df)

    (
        final_df
        .coalesce(1)
        .write
        .format("delta")
        .mode("append")
        .saveAsTable(output_table)
    )

    logger.info(f"Monitoring data successfully written to {output_table}")


def main() -> None:
    """
    Execute the monitoring workflow:
    1. Load pipeline configuration
    2. Resolve output table
    3. Create monitoring table if needed
    4. Collect monitoring data
    5. Write results to Delta
    """
    config = load_pipeline_config()
    output_table = get_output_table_name(config)
    create_monitoring_table(output_table)
    process_pipeline_monitoring_data(config, output_table)


if __name__ == "__main__":
    main()

