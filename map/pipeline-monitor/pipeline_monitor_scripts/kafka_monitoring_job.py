"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import os
import yaml
import requests
from datetime import datetime, timedelta
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType, DateType, FloatType
from logging_setup import setup_logging

logger = setup_logging()


def load_config(filename: str = "topics.yml") -> dict:
    """
    Load the Kafka metrics pipeline configuration from a YAML file.

    @param filename: Name of the YAML configuration file (default: 'topics.yml').
    @return: Dictionary containing the pipeline configuration.
    """
    logger.info(f"Loading configuration from {filename}")
    parent_dir = os.path.dirname(os.getcwd())
    yaml_path = os.path.join(parent_dir, "config", filename)
    with open(yaml_path, "r") as f:
        config = yaml.safe_load(f)
    return config


def get_output_table_name(config: dict) -> str:
    """
    Build the fully qualified output Delta table name using catalog and configuration.

    @param config: Dictionary containing the configuration with 'output_table' key.
    @return: Fully qualified Delta table name as a string.
    """
    catalog = os.getenv("DATABRICKS_CATALOG_NAME")
    if catalog:
        logger.info(f"Catalog used from env: {catalog}")
    else:
        logger.error("DATABRICKS_CATALOG_NAME not set.")

    output_table = f"{catalog}.{config['output_table']}"
    return output_table


def get_kafka_metrics_schema() -> StructType:
    """
    Return the schema for the Kafka metrics DataFrame.

    @return: StructType object representing the schema of Kafka metrics DataFrame.
    """
    schema = StructType([
        StructField("pipeline", StringType(), True),
        StructField("plant_name", StringType(), True),
        StructField("topic", StringType(), True),
        StructField("incoming_rate", DoubleType(), True),
        StructField("outgoing_rate", DoubleType(), True),
        StructField("received_records", DoubleType(), True),
        StructField("sent_records", DoubleType(), True),
        StructField("retained_bytes",DoubleType(), True),
        StructField("processed_at", TimestampType(), True),
        StructField("date", DateType(), True),
    ])

    return schema


def fetch_metrics_for_topic(topic: str, cluster_id: str, interval: str, url: str, auth: tuple) -> dict:
    """
    Fetch Kafka metrics for a single topic from Confluent Cloud API.

    Return raw metric values without any conversion or rounding.

    @param topic: Topic name
    @param cluster_id: Kafka cluster ID
    @param interval: ISO8601 interval string
    @param url: Confluent API base URL
    @param auth: Tuple of (api_key, api_secret)
    @return: Dictionary of raw metrics for the topic
    """
    logger.info(f"Fetching metrics for topic '{topic}' in cluster '{cluster_id}'")

    metrics = {
        "incoming_rate": "io.confluent.kafka.server/received_bytes",
        "outgoing_rate": "io.confluent.kafka.server/sent_bytes",
        "received_records": "io.confluent.kafka.server/received_records",
        "sent_records": "io.confluent.kafka.server/sent_records",
        "retained_bytes": "io.confluent.kafka.server/retained_bytes"
    }

    headers = {"Content-Type": "application/json"}
    record = {}

    for key, metric_name in metrics.items():
        payload = {
            "aggregations": [{"metric": metric_name, "agg": "SUM"}],
            "granularity": "PT1H",
            "intervals": [interval],
            "group_by": ["metric.topic"],
            "filter": {
                "op": "AND",
                "filters": [
                    {"field": "metric.topic", "op": "EQ", "value": topic},
                    {"field": "resource.kafka.id", "op": "EQ", "value": cluster_id}
                ]
            }
        }

        try:
            r = requests.post(url, json=payload, headers=headers, auth=auth, timeout=15)
            data = r.json().get("data", [{}])[0]
            value = data.get("value")

            if isinstance(value, (int, float)):
                if key in ["incoming_rate", "outgoing_rate", "retained_bytes"]:
                    logger.info(f"Raw value for '{key}' is a number: {value}")
                    record[key] = round(float(value) / (1024 * 1024), 2)
                else:
                    record[key] = value
            else:
                record[key] = None

            logger.info(f"Metric '{key}' for topic '{topic}': {record[key]}")

        except Exception as e:
            logger.error(f"Error fetching '{key}' for topic '{topic}': {e}")
            record[key] = None

    return record


def process_kafka_metrics_direct_append(config: dict, output_table: str) -> None:
    """
    Process Kafka metrics by directly appending to a single Spark DataFrame per pipeline.

    @param config: Dictionary containing pipeline, plant_name, and topic info.
    @param output_table: Delta table to store the metrics.
    @return: None
    """
    end_time = datetime.now()
    start_time = end_time - timedelta(hours=1)
    interval = f"{start_time.isoformat()}Z/{end_time.isoformat()}Z"
    current_time = datetime.now()

    # Fetch API credentials
    api_key = dbutils.secrets.get(scope="byox-scope-ops", key="byox-ops-kafka-api-key")
    api_secret = dbutils.secrets.get(scope="byox-scope-ops", key="byox-ops-kafka-api-secret")
    auth = (api_key, api_secret)

    schema = get_kafka_metrics_schema()

    for pipeline_name, plants in config["pipelines"].items():
        logger.info(f"Processing pipeline: {pipeline_name}")

        # Start with empty DataFrame for the pipeline
        pipeline_df = spark.createDataFrame([], schema)

        for plant_name, topics in plants.items():
            logger.info(f"Processing plant: {plant_name} with {len(topics)} topic(s)")
            for topic in topics:
                metrics = fetch_metrics_for_topic(
                    topic, config["kafka_cluster_id"], interval, config["api_url"], auth
                )
                metrics.update({
                    "pipeline": pipeline_name,
                    "plant_name": plant_name,
                    "topic": topic,
                    "processed_at": current_time,
                    "date": current_time.date(),
                })

                row_df = spark.createDataFrame([metrics], schema)
                pipeline_df = pipeline_df.unionByName(row_df, allowMissingColumns=True)
                logger.info(f"Appended metrics for topic '{topic}'")

        if pipeline_df.count() > 0:
            pipeline_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(output_table)
            logger.info(f"Inserted {pipeline_df.count()} Kafka metrics for pipeline {pipeline_name}")
        else:
            logger.warning(f"No metrics found for pipeline {pipeline_name}")


def main():
    """
    Run Kafka metrics monitoring:
    1. Load configuration from YAML.
    2. Build Delta output table name.
    3. Process Kafka metrics and append them directly to Delta.

    @return: None
    """
    config = load_config("topics.yml")
    output_table = get_output_table_name(config)
    process_kafka_metrics_direct_append(config, output_table)


if __name__ == "__main__":
    main()
