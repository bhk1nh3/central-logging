import os
import re
import yaml
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from logging_setup import setup_logging

logger = setup_logging()


def load_configs():
    """Load all configuration files."""
    parent_dir = os.path.dirname(os.getcwd())
    config_path = os.path.join(parent_dir, "config")

    configs = {}
    for name in ["plant_config", "topics", "table_topic_mapping"]:
        with open(os.path.join(config_path, f"{name}.yml"), "r") as f:
            configs[name] = yaml.safe_load(f)

    logger.info("Loaded all configuration files")
    return configs["plant_config"], configs["topics"], configs["table_topic_mapping"]


def build_mappings(plant_config, topics_config, patterns):
    """Build table-topic mappings using pattern matching."""
    mappings = []

    for pipeline, plant_data in plant_config["pipelines"].items():
        if pipeline not in topics_config["pipelines"]:
            continue

        tables = plant_data.get("tables", [])
        topics = topics_config["pipelines"][pipeline].get("topics", [])

        for table_info in tables:
            table = table_info["name"]
            table_excl = set(table_info.get("exclude_plants", []))

            for topic_info in topics:
                if not any(re.search(p["table_pattern"], table, re.I) and
                           re.search(p["topic_pattern"], topic_info["name"], re.I)
                           for p in patterns):
                    continue

                topic_excl = set(topic_info.get("exclude_plants", []))

                for plant_key, plant_val in topics_config["plants"].items():
                    if plant_key in table_excl or plant_key in topic_excl:
                        continue

                    topic = topic_info.get("plant_specific", {}).get(plant_key) or \
                            topic_info["name"].format(plant=plant_val)

                    mappings.append({
                        "pipeline": pipeline,
                        "plant_name": plant_key,
                        "table_name": table,
                        "topic": topic
                    })
                break

    logger.info(f"Created {len(mappings)} mappings")
    return mappings


def get_latest(df, partition_cols, order_col):
    """Get latest record per partition."""
    return (df.withColumn("rn", F.row_number()
                          .over(Window.partitionBy(*partition_cols).orderBy(F.desc(order_col))))
            .filter(F.col("rn") == 1)
            .drop("rn"))


def calculate_status(df):
    """
    Calculate health status based on table age and Kafka activity.

    Status Logic:
        GREEN: Table fresh (≤ threshold) + Kafka has incoming data
        YELLOW: Table fresh (≤ threshold) + No Kafka incoming data
        RED: Table stale (> threshold) + Kafka has incoming data (ALERT!)
        ORANGE: Table stale (> threshold) + No Kafka incoming data
    """
    return df.withColumn("status",
                         F.when((F.col("age_minutes") <= F.col("latency_threshold")) &
                                (F.col("kafka_active") == 1), "GREEN")
                         .when((F.col("age_minutes") <= F.col("latency_threshold")) &
                               (F.col("kafka_active") == 0), "YELLOW")
                         .when((F.col("age_minutes") > F.col("latency_threshold")) &
                               (F.col("kafka_active") == 1), "RED")
                         .when((F.col("age_minutes") > F.col("latency_threshold")) &
                               (F.col("kafka_active") == 0), "ORANGE")
                         .otherwise("UNKNOWN")
                         )


def process_mapping(plant_config, topics_config, mapping_config, output_table):
    """Process and write mapped data with health status."""

    # Load and get latest records
    pipeline_df = get_latest(
        spark.read.table(mapping_config["source_tables"]["pipeline_monitoring"]),
        ["pipeline", "plant_name", "table_name"],
        "current_timestamp"
    )

    kafka_df = spark.read.table(mapping_config["source_tables"]["kafka_metrics"])
    kafka_latest = get_latest(kafka_df, ["pipeline", "plant_name", "topic"], "processed_at")

    # Build and join mappings
    mapping_df = spark.createDataFrame(
        build_mappings(plant_config, topics_config, mapping_config["patterns"])
    )

    joined = (mapping_df
              .join(pipeline_df, ["pipeline", "plant_name", "table_name"], "left")
              .join(kafka_latest, ["pipeline", "plant_name", "topic"], "left"))

    # Calculate Kafka activity within threshold window
    kafka_activity = (kafka_df
    .join(joined.select("pipeline", "plant_name", "topic", "threshold_minutes").distinct(),
          ["pipeline", "plant_name", "topic"], "inner")
    .withColumn("window_end", F.current_timestamp())
    .withColumn("window_start",
                F.expr("window_end - MAKE_INTERVAL(0,0,0,0,0,threshold_minutes,0)"))
    .filter((F.col("incoming_rate") > 0) &
            (F.col("processed_at") >= F.col("window_start")))
    .groupBy("pipeline", "plant_name", "topic")
    .agg(
        F.lit(1).alias("kafka_active"),
        F.min("window_start").alias("window_start"),
        F.max("window_end").alias("window_end"),
        F.sum("incoming_rate").alias("total_incoming_mb"),
        F.max("incoming_rate").alias("max_incoming_mb"),
        F.avg("incoming_rate").alias("avg_incoming_mb"),
        F.count("*").alias("activity_count")
    ))

    # Final join and prepare data
    result = (joined
              .join(kafka_activity, ["pipeline", "plant_name", "topic"], "left")
              .withColumn("age_minutes",
                          (F.unix_timestamp("current_timestamp") -
                           F.unix_timestamp("last_modified")) / 60)
              .withColumn("kafka_active", F.coalesce("kafka_active", F.lit(0)))
              .withColumn("latency_threshold", F.col("threshold_minutes"))
              )

    # Calculate status using dedicated function
    result = calculate_status(result)

    # Select final columns
    result = result.select(
        "pipeline", "plant_name", "table_name", "topic",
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
    logger.info(f"Wrote {result.count()} records to {output_table}")


def main():
    """Main entry point."""
    plant_cfg, topics_cfg, mapping_cfg = load_configs()
    output_table = mapping_cfg["output_table"]

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {output_table} (
            pipeline STRING, plant_name STRING, table_name STRING, topic STRING,
            table_last_modified TIMESTAMP, latency_threshold INT, age_minutes DOUBLE,
            status STRING, kafka_incoming_rate_mb DOUBLE, kafka_active INT,
            kafka_window_start TIMESTAMP, kafka_window_end TIMESTAMP,
            total_incoming_mb DOUBLE, max_incoming_mb DOUBLE, avg_incoming_mb DOUBLE,
            activity_count BIGINT, pipeline_timestamp TIMESTAMP, kafka_timestamp TIMESTAMP,
            mapped_at TIMESTAMP, date DATE
        ) USING DELTA
    """)

    process_mapping(plant_cfg, topics_cfg, mapping_cfg, output_table)
    logger.info("Mapping completed successfully")


if __name__ == "__main__":
    main()