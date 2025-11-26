import os
import re
import yaml
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.window import Window
from typing import Dict, List, Tuple
from logging_setup import setup_logging

logger = setup_logging()


def load_configs() -> Tuple[Dict, Dict, Dict]:
    """
    Load all configuration files from the config directory.

    @return: Tuple of (plant_config, topics_config, mapping_config) dictionaries.
    """
    parent_dir = os.path.dirname(os.getcwd())
    config_path = os.path.join(parent_dir, "config")

    config_files = ["plant_config", "topics", "table_topic_mapping"]
    configs = {}

    for name in config_files:
        with open(os.path.join(config_path, f"{name}.yml"), "r") as f:
            configs[name] = yaml.safe_load(f)

    logger.info("Loaded all configuration files")
    return configs["plant_config"], configs["topics"], configs["table_topic_mapping"]


def get_output_table_name(mapping_cfg: Dict) -> str:
    """
    Build the fully qualified output table name using the catalog and config.

    @param mapping_cfg: Dictionary containing the configuration with 'output_table' key.
    @return: Fully qualified Delta table name as a string.
    """
    catalog = "bmlpdp_x_me_emea_d"
    # catalog = os.getenv("DATABRICKS_CATALOG_NAME")
    if not catalog:
        raise ValueError("DATABRICKS_CATALOG_NAME environment variable not set")

    logger.info(f"Using catalog: {catalog}")
    return f"{catalog}.{mapping_cfg['output_table']}"


def create_monitoring_table(output_table: str) -> None:
    """
    Create the Delta monitoring table if it does not exist.

    @param output_table: Fully qualified name of the Delta table.
    """
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {output_table} (
            pipeline STRING,
            plant_name STRING,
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
    logger.info(f"Monitoring table ready: {output_table}")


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


def build_table_topic_mappings(
        plant_config: Dict,
        topics_config: Dict,
        patterns: List[Dict]
) -> List[Dict]:
    """
    Build table-topic mappings using regex pattern matching.

    @param plant_config: Plant configuration with pipelines and tables.
    @param topics_config: Topics configuration with pipeline topics and plants.
    @param patterns: List of pattern dictionaries with 'table' and 'topic' keys.
    @return: List of mapping dictionaries with pipeline, plant_name, table_name, topic.
    """
    mappings = []

    for pipeline, plant_data in plant_config["pipelines"].items():
        if pipeline not in topics_config["pipelines"]:
            continue

        tables = plant_data.get("tables", [])
        topics = topics_config["pipelines"][pipeline].get("topics", [])

        for table_info in tables:
            table_name = table_info["name"]
            table_exclusions = set(table_info.get("exclude_plants", []))

            for topic_info in topics:
                # Check if table and topic match any pattern
                if not _matches_pattern(table_name, topic_info["name"], patterns):
                    continue

                topic_exclusions = set(topic_info.get("exclude_plants", []))

                # Generate mappings for each plant
                for plant_key, plant_value in topics_config["plants"].items():
                    if plant_key in table_exclusions or plant_key in topic_exclusions:
                        continue

                    topic_name = (
                            topic_info.get("plant_specific", {}).get(plant_key) or
                            topic_info["name"].format(plant=plant_value)
                    )

                    mappings.append({
                        "pipeline": pipeline,
                        "plant_name": plant_key,
                        "table_name": table_name,
                        "topic": topic_name
                    })
                break

    logger.info(f"Generated {len(mappings)} table-topic mappings")
    return mappings


def _matches_pattern(table: str, topic: str, patterns: List[Dict]) -> bool:
    """
    Check if table and topic match any of the defined patterns.

    @param table: Table name to match.
    @param topic: Topic name to match.
    @param patterns: List of pattern dictionaries with 'table' and 'topic' regex patterns.
    @return: True if any pattern matches, False otherwise.
    """
    return any(
        re.search(p["table"], table, re.I) and re.search(p["topic"], topic, re.I)
        for p in patterns
    )


def calculate_kafka_activity(
        kafka_df: DataFrame,
        joined_df: DataFrame
) -> DataFrame:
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
    return df.withColumn(
        "status",
        F.when(
            (F.col("age_minutes") <= F.col("latency_threshold")) &
            (F.col("kafka_active") == 1),
            "GREEN"
        )
        .when(
            (F.col("age_minutes") <= F.col("latency_threshold")) &
            (F.col("kafka_active") == 0),
            "YELLOW"
        )
        .when(
            (F.col("age_minutes") > F.col("latency_threshold")) &
            (F.col("kafka_active") == 1),
            "RED"
        )
        .when(
            (F.col("age_minutes") > F.col("latency_threshold")) &
            (F.col("kafka_active") == 0),
            "ORANGE"
        )
        .otherwise("UNKNOWN")
    )


def process_and_write_mappings(
        plant_config: Dict,
        topics_config: Dict,
        mapping_config: Dict,
        output_table: str
) -> None:
    """
    Process table-topic mappings with health status and write to output table.

    @param plant_config: Plant configuration dictionary.
    @param topics_config: Topics configuration dictionary.
    @param mapping_config: Mapping configuration with patterns and source tables.
    @param output_table: Fully qualified output table name.
    """
    # Load source data and get latest records
    table_source_data = get_output_table_name(mapping_config["source_tables"]["pipeline_monitoring"])
    kafka_source_data = get_output_table_name(mapping_config["source_tables"]["kafka_metrics"])
    pipeline_df = get_latest_records(
        spark.read.table(table_source_data),
        ["pipeline", "plant_name", "table_name"],
        "current_timestamp"
    )

    kafka_df = spark.read.table(kafka_source_data)
    kafka_latest = get_latest_records(
        kafka_df,
        ["pipeline", "plant_name", "topic"],
        "processed_at"
    )

    # Build mappings and join with pipeline data
    mapping_df = spark.createDataFrame(
        build_table_topic_mappings(plant_config, topics_config, mapping_config["patterns"])
    )

    joined = (
        mapping_df
        .join(pipeline_df, ["pipeline", "plant_name", "table_name"], "left")
        .join(kafka_latest, ["pipeline", "plant_name", "topic"], "left")
    )

    # Calculate Kafka activity metrics
    kafka_activity = calculate_kafka_activity(kafka_df, joined)

    # Join with activity metrics and calculate derived fields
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

    # Calculate health status
    result = calculate_health_status(result)

    # Select and rename final columns
    result = result.select(
        "pipeline",
        "plant_name",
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
    result.write.mode("append").option("mergeSchema", "true").saveAsTable(output_table)

    record_count = result.count()
    logger.info(f"Successfully wrote {record_count} records to {output_table}")


def main() -> None:
    """
    Main entry point for pipeline-kafka mapping process.
    """
    try:
        # Load configurations
        plant_cfg, topics_cfg, mapping_cfg = load_configs()

        # Get output table name
        output_table = get_output_table_name(mapping_cfg)

        # Create monitoring table if needed
        create_monitoring_table(output_table)

        # Process and write mappings
        process_and_write_mappings(plant_cfg, topics_cfg, mapping_cfg, output_table)

        logger.info("Pipeline-Kafka mapping completed successfully")

    except Exception as e:
        logger.error(f"Pipeline-Kafka mapping failed: {str(e)}", exc_info=True)
        raise


if __name__ == "__main__":
    main()