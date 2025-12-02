"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import os
import yaml
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.window import Window
from typing import Dict, List
from logging_setup import setup_logging

logger = setup_logging()


def load_config(filename: str = "table_topic_config.yml") -> Dict:
    """
    Load the pipeline configuration from a YAML file.

    @param filename: Name of the YAML configuration file (default: 'topics.yml').
    @return: Dictionary containing the pipeline configuration.
    """
    logger.info(f"Loading configuration from {filename}")
    parent_dir = os.path.dirname(os.getcwd())
    yaml_path = os.path.join(parent_dir, "config", filename)
    with open(yaml_path, "r") as f:
        config = yaml.safe_load(f)
    return config


def get_table_name(config: Dict, key: str) -> str:
    """
    Build the fully qualified table name using the catalog and config.

    @param config: Configuration dictionary.
    @param key: Key in config to retrieve table name.
    @return: Fully qualified Delta table name as a string.
    """
    catalog = os.getenv("DATABRICKS_CATALOG_NAME")
    if not catalog:
        raise ValueError("DATABRICKS_CATALOG_NAME environment variable not set")

    table_str = config.get(key)
    if not table_str:
        raise ValueError(f"Configuration key '{key}' not found")

    logger.info(f"Using catalog: {catalog}, table: {table_str}")
    return f"{catalog}.{table_str}"


def create_consolidated_table(output_table: str) -> None:
    """
    Create the consolidated Delta monitoring table if it does not exist.

    @param output_table: Fully qualified name of the Delta table.
    """
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {output_table} (
            pipeline STRING,
            plant_name STRING,
            sap_plant_id STRING,
            table_name STRING,
            topic STRING,
            table_last_modified TIMESTAMP,
            latency_threshold INT,
            age_minutes DOUBLE,
            status STRING,
            kafka_incoming_rate_mb DOUBLE,
            kafka_active INT,
            kafka_window_start TIMESTAMP,
            kafka_window_end TIMESTAMP,
            total_incoming_mb DOUBLE,
            max_incoming_mb DOUBLE,
            avg_incoming_mb DOUBLE,
            activity_count BIGINT,
            pipeline_timestamp TIMESTAMP,
            kafka_timestamp TIMESTAMP,
            mapped_at TIMESTAMP,
            date DATE
        ) USING DELTA
    """)
    logger.info(f"Consolidated monitoring table ready: {output_table}")


def get_latest_records(df: DataFrame, partition_cols: List[str], order_col: str) -> DataFrame:
    """
    Get the latest record per partition based on ordering column.

    @param df: Input DataFrame.
    @param partition_cols: List of columns to partition by.
    @param order_col: Column to order by (descending).
    @return: DataFrame with only the latest record per partition.
    """
    return (
        df.withColumn(
            "rn",
            F.row_number().over(
                Window.partitionBy(*partition_cols).orderBy(F.desc(order_col))
            )
        )
        .filter(F.col("rn") == 1)
        .drop("rn")
    )


def normalize_pipeline_config(pipeline_data: dict) -> list:
    """
    Normalize pipeline configuration to extract table configs.
    Supports three formats:
    1. Direct config with 'table'/'topic' key
    2. Config with 'tables' list
    3. Legacy 'items' list

    @param pipeline_data: Pipeline configuration dictionary or list.
    @return: List of table/topic configuration dictionaries
    """
    if isinstance(pipeline_data, list):
        return pipeline_data
    elif isinstance(pipeline_data, dict):
        if "table" in pipeline_data or "topic" in pipeline_data:
            return [pipeline_data]
        else:
            return pipeline_data.get("tables", pipeline_data.get("items", []))
    return []


def build_mappings_from_config(config: Dict) -> List[Dict]:
    """
    Build table-topic mappings directly from topics.yml configuration.

    @param config: Full configuration dictionary from topics.yml.
    @return: List of mapping dictionaries with pipeline, plant_name, sap_plant_id, table_name, topic.
    """
    mappings = []
    plants = config["plants"]

    for pipeline_name, pipeline_data in config["pipelines"].items():
        table_configs = normalize_pipeline_config(pipeline_data)

        for table_config in table_configs:
            table_name = table_config.get("table")
            topic_template = table_config.get("topic")

            if not table_name or not topic_template:
                continue

            excluded_plants = set(table_config.get("exclude_plants", []))
            plant_specific = table_config.get("plant_specific", {})

            for plant_key, plant_info in plants.items():
                if plant_key in excluded_plants:
                    continue

                # Get actual topic name
                if plant_key in plant_specific:
                    topic_name = plant_specific[plant_key]
                else:
                    topic_name = topic_template.replace("{plant}", plant_info["kafka_name"])

                mappings.append({
                    "pipeline": pipeline_name,
                    "plant_name": plant_key,
                    "sap_plant_id": plant_info["sap_plant_id"],
                    "table_name": table_name,
                    "topic": topic_name
                })

    logger.info(f"Generated {len(mappings)} table-topic mappings from config")
    return mappings


def calculate_kafka_activity(kafka_df: DataFrame, joined_df: DataFrame) -> DataFrame:
    """
    Calculate Kafka activity metrics within the threshold window.

    @param kafka_df: Raw Kafka metrics DataFrame.
    @param joined_df: DataFrame with mappings and thresholds.
    @return: DataFrame with aggregated Kafka activity metrics per pipeline/plant/topic.
    """
    return (
        kafka_df
        .join(
            joined_df.select("pipeline", "plant_name", "topic", "threshold_minutes").distinct(),
            ["pipeline", "plant_name", "topic"],
            "inner"
        )
        .withColumn("window_end", F.current_timestamp())
        .withColumn(
            "window_start",
            F.expr("window_end - MAKE_INTERVAL(0,0,0,0,0,threshold_minutes,0)")
        )
        .filter(
            (F.col("incoming_rate") > 0) &
            (F.col("processed_at") >= F.col("window_start"))
        )
        .groupBy("pipeline", "plant_name", "topic")
        .agg(
            F.lit(1).alias("kafka_active"),
            F.min("window_start").alias("window_start"),
            F.max("window_end").alias("window_end"),
            F.sum("incoming_rate").alias("total_incoming_mb"),
            F.max("incoming_rate").alias("max_incoming_mb"),
            F.avg("incoming_rate").alias("avg_incoming_mb"),
            F.count("*").alias("activity_count")
        )
    )


def calculate_health_status(df: DataFrame) -> DataFrame:
    """
    Calculate health status based on table age and Kafka activity.
    Status Logic:
        GREEN:  Table fresh (≤ threshold) + Kafka has incoming data
        YELLOW: Table fresh (≤ threshold) + No Kafka incoming data
        RED:    Table stale (> threshold) + Kafka has incoming data (ALERT!)
        ORANGE: Table stale (> threshold) + No Kafka incoming data

    @param df: DataFrame with age_minutes, latency_threshold, and kafka_active columns.
    @return: DataFrame with added 'status' column.
    """
    return df.withColumn("status",
                         F.when((F.col("age_minutes") <= F.col("latency_threshold")) & (F.col("kafka_active") == 1),
                                "GREEN")
                         .when((F.col("age_minutes") <= F.col("latency_threshold")) & (F.col("kafka_active") == 0),
                               "YELLOW")
                         .when((F.col("age_minutes") > F.col("latency_threshold")) & (F.col("kafka_active") == 1),
                               "RED")
                         .when((F.col("age_minutes") > F.col("latency_threshold")) & (F.col("kafka_active") == 0),
                               "ORANGE")
                         .otherwise("UNKNOWN"))


def process_consolidated_mapping(config: Dict, output_table: str) -> None:
    """
    Process consolidated table-topic mappings with health status and write to output table.

    @param config: Full configuration dictionary from topics.yml.
    @param output_table: Fully qualified output table name.
    """
    # Get source table names
    pipeline_table = get_table_name(config, "table_monitoring_output")
    kafka_table = get_table_name(config, "kafka_monitoring_output")

    # Load source data and get latest records
    logger.info(f"Reading pipeline monitoring data from: {pipeline_table}")
    pipeline_df = get_latest_records(
        spark.read.table(pipeline_table),
        ["pipeline", "plant_name", "table_name"],
        "current_timestamp"
    )

    logger.info(f"Reading Kafka metrics data from: {kafka_table}")
    kafka_df = spark.read.table(kafka_table)
    kafka_latest = get_latest_records(
        kafka_df,
        ["pipeline", "plant_name", "topic"],
        "processed_at"
    )

    # Build mappings from config
    logger.info("Building table-topic mappings from configuration")
    mapping_df = spark.createDataFrame(build_mappings_from_config(config))

    # Join mappings with pipeline and Kafka data
    logger.info("Joining mappings with pipeline and Kafka data")
    joined = (
        mapping_df
        .join(pipeline_df, ["pipeline", "plant_name", "table_name"], "left")
        .join(kafka_latest, ["pipeline", "plant_name", "topic"], "left")
    )

    # Calculate Kafka activity within threshold window
    logger.info("Calculating Kafka activity metrics")
    kafka_activity = calculate_kafka_activity(kafka_df, joined)

    # Calculate age and health status
    logger.info("Calculating health status")
    result = (
        joined
        .join(kafka_activity, ["pipeline", "plant_name", "topic"], "left")
        .withColumn(
            "age_minutes",
            F.round((F.unix_timestamp("current_timestamp") - F.unix_timestamp("last_modified")) / 60, 0)
        )
        .withColumn("kafka_active", F.coalesce("kafka_active", F.lit(0)))
        .withColumn("latency_threshold", F.col("threshold_minutes"))
    )

    result = calculate_health_status(result)

    # Select final columns
    result = result.select(
        "pipeline",
        "plant_name",
        "sap_plant_id",
        "table_name",
        "topic",
        F.col("last_modified").alias("table_last_modified"),
        "latency_threshold",
        "age_minutes",
        "status",
        F.col("incoming_rate").alias("kafka_incoming_rate_mb"),
        "kafka_active",
        F.col("window_start").alias("kafka_window_start"),
        F.col("window_end").alias("kafka_window_end"),
        "total_incoming_mb",
        "max_incoming_mb",
        "avg_incoming_mb",
        "activity_count",
        F.col("current_timestamp").alias("pipeline_timestamp"),
        F.col("processed_at").alias("kafka_timestamp"),
        F.current_timestamp().alias("mapped_at"),
        F.to_date(F.current_timestamp()).alias("date")
    )

    # Write to output table
    logger.info(f"Writing results to: {output_table}")
    result.write.mode("append").option("mergeSchema", "true").saveAsTable(output_table)
    record_count = result.count()
    logger.info(f"Successfully wrote {record_count} records to {output_table}")


def main() -> None:
    """
    Main entry point for consolidated pipeline-Kafka mapping process.

    Process Flow:
        1. Load configuration from topics.yml (single config file)
        2. Construct fully qualified output table name with catalog
        3. Create Delta consolidated table if not exists
        4. Build mappings directly from topics.yml
        5. Join with latest pipeline monitoring and Kafka metrics data
        6. Calculate health metrics and status
        7. Write consolidated results to Delta table

    Health Status Logic:
        - GREEN: Table fresh + Kafka active (healthy pipeline)
        - YELLOW: Table fresh + No Kafka activity (warning)
        - RED: Table stale + Kafka active (critical - data not flowing)
        - ORANGE: Table stale + No Kafka activity (both inactive)
    """
    config = load_config("table_topic_config.yml")
    output_table = get_table_name(config, "mapping_output_table")
    create_consolidated_table(output_table)
    process_consolidated_mapping(config, output_table)
    logger.info("Consolidated pipeline-Kafka mapping completed successfully")


if __name__ == "__main__":
    main()