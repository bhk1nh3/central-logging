"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.window import Window
from typing import Dict, List
from logging_setup import setup_logging
from common_functions import load_config, get_output_table_name, filter_pipelines, normalize_pipeline_config

logger = setup_logging()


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
            pipeline_timestamp TIMESTAMP, kafka_last_message_timestamp TIMESTAMP, kafka_timestamp TIMESTAMP, mapped_at TIMESTAMP, date DATE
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
            joined_df.select("pipeline", "plant_name", "topic", "pipeline_threshold_minutes").distinct(),
            ["pipeline", "plant_name", "topic"],
            "inner"
        )
        .withColumn("window_end", F.current_timestamp())
        .withColumn(
            "window_start",
            F.expr("window_end - MAKE_INTERVAL(0,0,0,0,0,pipeline_threshold_minutes,0)")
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
    kafka_processing_lag_minutes = (
        F.unix_timestamp(F.col("pipeline_timestamp")) -
        F.unix_timestamp(F.col("kafka_last_message_timestamp"))
    ) / F.lit(60)

    return df.withColumn(
        "status",
        F.when((F.col("age_minutes") <= F.col("latency_threshold")) & (F.col("kafka_active") == 1), "GREEN")
         .when((F.col("age_minutes") <= F.col("latency_threshold")) & (F.col("kafka_active") == 0), "YELLOW")
         .when(
             (F.col("age_minutes") > F.col("latency_threshold")) &
             (F.col("kafka_active") == 1) &
             (kafka_processing_lag_minutes <= F.lit(10)),
             "GREEN"
         )
         # TRUE RED: Table stale + Kafka active but data not recent
         .when(
             (F.col("age_minutes") > F.col("latency_threshold")) &
             (F.col("kafka_active") == 1),
             "RED"
         )
         .when((F.col("age_minutes") > F.col("latency_threshold")) & (F.col("kafka_active") == 0), "ORANGE")
         .otherwise("UNKNOWN")
    )


def process_consolidated_mapping(config: Dict, output_table: str) -> None:
    """
    Process consolidated table-topic mappings with health status and write to output table.

    @param config: Loaded pipeline configuration.
    @param output_table: Fully qualified Delta table to write the consolidated mapping.
    """
    pipeline_table = get_output_table_name(config, config_key="table_monitoring_output")
    kafka_table = get_output_table_name(config, config_key="kafka_monitoring_output")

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

    pipeline_df = pipeline_df.withColumnRenamed(
        "threshold_minutes",
        "pipeline_threshold_minutes"
    )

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
        .withColumn("latency_threshold", F.col("pipeline_threshold_minutes"))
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
        F.col("kafka_last_message_timestamp").alias("kafka_last_message_timestamp"),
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
    output_table = get_output_table_name(config, config_key="mapping_output_table")
    create_monitoring_table(output_table)
    process_consolidated_mapping(config, output_table)
    logger.info("Consolidated pipeline-Kafka mapping completed successfully")


if __name__ == "__main__":
    main()
