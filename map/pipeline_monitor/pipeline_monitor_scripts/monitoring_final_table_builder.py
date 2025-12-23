"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import os
import sys
import yaml
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.window import Window
from typing import Dict, List, Set
from logging_setup import setup_logging

logger = setup_logging()


def parse_include_exclude() -> tuple[Set[str], Set[str]]:
    """
    Parse INCLUDE and EXCLUDE pipelines from job parameters.

    @return: Tuple containing sets of included and excluded pipeline names.
    """
    include = set()
    exclude = set()

    for arg in sys.argv[1:]:
        if "=" not in arg:
            continue
        key, value = arg.split("=", 1)
        value = value.strip().upper()
        if key.upper() == "INCLUDE":
            include = {v.strip() for v in value.split(",") if v.strip()}
        elif key.upper() == "EXCLUDE":
            exclude = {v.strip() for v in value.split(",") if v.strip()}

    logger.info(f"Parsed INCLUDE={include}, EXCLUDE={exclude}")
    return include, exclude


def filter_pipelines(all_pipelines: Dict) -> Dict:
    """
    Filter pipelines based on INCLUDE and EXCLUDE parameters.

    @param all_pipelines: Dictionary of all pipelines from config.
    @return: Dictionary of pipelines selected to run after filtering.
    """
    include, exclude = parse_include_exclude()
    logger.info(f"Filtering pipelines with INCLUDE={include} and EXCLUDE={exclude}")

    if exclude == {"ALL"} and not include:
        logger.error("EXCLUDE=ALL requires INCLUDE to be set")
        raise ValueError("EXCLUDE=ALL requires INCLUDE to be set")

    # If EXCLUDE=ALL, run only pipelines explicitly listed in INCLUDE
    if "ALL" in exclude:
        pipelines = {k: v for k, v in all_pipelines.items() if k.upper() in include}

    # If INCLUDE=ALL, run all pipelines except those listed in EXCLUDE
    elif "ALL" in include:
        pipelines = {k: v for k, v in all_pipelines.items() if k.upper() not in exclude}

    # If specific pipelines are included, run only those
    elif include:
        pipelines = {k: v for k, v in all_pipelines.items() if k.upper() in include}

    # If no INCLUDE or EXCLUDE is provided, run all pipelines
    else:
        pipelines = all_pipelines

    if not pipelines:
        logger.error("No pipelines selected after INCLUDE/EXCLUDE filtering")
        raise ValueError("No pipelines selected after INCLUDE / EXCLUDE filtering")

    logger.info(f"Final pipelines to run: {list(pipelines.keys())}")
    return pipelines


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
        logger.error("DATABRICKS_CATALOG_NAME environment variable not set")
        raise ValueError("DATABRICKS_CATALOG_NAME environment variable not set")

    table_str = config.get(key)
    if not table_str:
        logger.error(f"Configuration key '{key}' not found")
        raise ValueError(f"Configuration key '{key}' not found")

    full_table_name = f"{catalog}.{table_str}"
    logger.info(f"Resolved table name for '{key}': {full_table_name}")
    return full_table_name


def create_monitoring_table(output_table: str) -> None:
    """
    Create the Delta monitoring table if it does not exist.

    @param output_table: Fully qualified name of the Delta table.
    """
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {output_table} (
            pipeline STRING, plant_name STRING, sap_plant_id STRING, table_name STRING, topic STRING,
            table_last_modified TIMESTAMP, latency_threshold INT, age_minutes DOUBLE, status STRING,
            kafka_incoming_rate_mb DOUBLE, kafka_active INT, kafka_window_start TIMESTAMP, kafka_window_end TIMESTAMP,
            total_incoming_mb DOUBLE, max_incoming_mb DOUBLE, avg_incoming_mb DOUBLE, activity_count BIGINT,
            pipeline_timestamp TIMESTAMP, kafka_timestamp TIMESTAMP, mapped_at TIMESTAMP, date DATE
        ) USING DELTA
    """)
    logger.info(f"Monitoring table ready: {output_table}")


def get_latest_records(df: DataFrame, partition_cols: List[str], order_col: str) -> DataFrame:
    """
    Get the latest record per partition based on ordering column.

    @param df: Input DataFrame.
    @param partition_cols: List of columns to partition by.
    @param order_col: Column to order by to get latest record.
    @return: DataFrame with latest records per partition.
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

    @param pipeline_data: Dictionary or list of pipeline configuration.
    @return: List of table configurations.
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
    Build table-topic mappings directly from the configuration.

    @param config: Loaded pipeline configuration.
    @return: List of mappings with pipeline, plant_name, table_name, and topic.
    """
    mappings = []
    plants = config["plants"]
    pipelines = filter_pipelines(config["pipelines"])

    for pipeline_name, pipeline_data in pipelines.items():
        table_configs = normalize_pipeline_config(pipeline_data)

        for table_config in table_configs:
            table_name = table_config.get("table")
            topic_template = table_config.get("topic")

            if not table_name or not topic_template:
                continue

            excluded_plants = {p.lower() for p in table_config.get("exclude_plants", [])}
            plant_specific = table_config.get("plant_specific", {})

            included_plants = {
                name: p for name, p in plants.items()
                if name.lower() not in excluded_plants
            }

            for plant_key, plant_info in included_plants.items():
                if plant_key in plant_specific:
                    topic_name = plant_specific[plant_key]
                else:
                    topic_name = topic_template.replace("{plant}", plant_info["kafka_name"])

                mappings.append({
                    "pipeline": pipeline_name,
                    "plant_name": plant_key,
                    "table_name": table_name,
                    "topic": topic_name
                })

    logger.info(f"Generated {len(mappings)} table-topic mappings from config")
    return mappings


def calculate_kafka_activity(kafka_df: DataFrame, joined_df: DataFrame) -> DataFrame:
    """
    Calculate Kafka activity metrics within the threshold window.

    @param kafka_df: DataFrame containing Kafka metrics.
    @param joined_df: DataFrame joined with pipeline-table mapping.
    @return: DataFrame with Kafka activity metrics aggregated per pipeline/plant/topic.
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

    @param df: Input DataFrame with age_minutes and kafka_active columns.
    @return: DataFrame with status column added.
    """
    return df.withColumn(
        "status",
        F.when((F.col("age_minutes") <= F.col("latency_threshold")) & (F.col("kafka_active") == 1), "GREEN")
         .when((F.col("age_minutes") <= F.col("latency_threshold")) & (F.col("kafka_active") == 0), "YELLOW")
         .when((F.col("age_minutes") > F.col("latency_threshold")) & (F.col("kafka_active") == 1), "RED")
         .when((F.col("age_minutes") > F.col("latency_threshold")) & (F.col("kafka_active") == 0), "ORANGE")
         .otherwise("UNKNOWN")
    )


def process_consolidated_mapping(config: Dict, output_table: str) -> None:
    """
    Process consolidated table-topic mappings with health status and write to output table.

    @param config: Loaded pipeline configuration.
    @param output_table: Fully qualified Delta table to write the consolidated mapping.
    """
    pipeline_table = get_table_name(config, "table_monitoring_output")
    kafka_table = get_table_name(config, "kafka_monitoring_output")

    pipeline_df = get_latest_records(
        spark.read.table(pipeline_table),
        ["pipeline", "plant_name", "table_name"],
        "current_timestamp"
    )

    kafka_df = spark.read.table(kafka_table)
    kafka_latest = get_latest_records(
        kafka_df,
        ["pipeline", "plant_name", "topic"],
        "processed_at"
    )

    mapping_df = spark.createDataFrame(build_mappings_from_config(config))

    joined = (
        mapping_df
        .join(pipeline_df, ["pipeline", "plant_name", "table_name"], "left")
        .join(kafka_latest, ["pipeline", "plant_name", "topic"], "left")
    )

    kafka_activity = calculate_kafka_activity(kafka_df, joined)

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

    result = result.select(
        "pipeline", "plant_name",
        F.col("sap_plant_id").alias("sap_plant_id"),
        "table_name", "topic",
        F.col("last_modified").alias("table_last_modified"),
        "latency_threshold", "age_minutes", "status",
        F.col("incoming_rate").alias("kafka_incoming_rate_mb"),
        "kafka_active",
        F.col("window_start").alias("kafka_window_start"),
        F.col("window_end").alias("kafka_window_end"),
        "total_incoming_mb", "max_incoming_mb", "avg_incoming_mb", "activity_count",
        F.col("current_timestamp").alias("pipeline_timestamp"),
        F.col("processed_at").alias("kafka_timestamp"),
        F.current_timestamp().alias("mapped_at"),
        F.to_date(F.current_timestamp()).alias("date")
    )

    result.write.mode("append").option("mergeSchema", "true").saveAsTable(output_table)
    logger.info(f"Successfully wrote {result.count()} records to {output_table}")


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
    create_monitoring_table(output_table)
    process_consolidated_mapping(config, output_table)
    logger.info("Consolidated pipeline-Kafka mapping completed successfully")


if __name__ == "__main__":
    main()
