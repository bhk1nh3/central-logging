"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import os
import yaml
import asyncio
import aiohttp
import concurrent.futures
from datetime import datetime, timedelta
from typing import Dict, List, Tuple, Any, Coroutine
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType, DateType
from logging_setup import setup_logging

logger = setup_logging()


def load_config(filename: str = "topics.yml") -> Dict[str, Any]:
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


def get_output_table_name(config: Dict[str, Any]) -> str:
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

    @return: PySpark StructType representing the DataFrame schema.
    """
    return StructType([
        StructField("pipeline", StringType(), True),
        StructField("plant_name", StringType(), True),
        StructField("topic", StringType(), True),
        StructField("incoming_rate", DoubleType(), True),
        StructField("outgoing_rate", DoubleType(), True),
        StructField("received_records", DoubleType(), True),
        StructField("sent_records", DoubleType(), True),
        StructField("retained_bytes", DoubleType(), True),
        StructField("processed_at", TimestampType(), True),
        StructField("date", DateType(), True),
    ])


async def fetch_single_metric(session: aiohttp.ClientSession, url: str, payload: Dict[str, Any],
                              headers: Dict[str, str], auth: aiohttp.BasicAuth, key: str, topic: str,
                              max_retries: int = 3) -> Tuple[str, Any]:
    """
    Fetch a single Kafka metric from the API asynchronously.

    This coroutine makes a POST request to the Kafka metrics API for a specific metric.
    Using async/await allows multiple metric requests to run concurrently without blocking.
    The coroutine can pause while waiting for the HTTP response, allowing other metrics to be fetched simultaneously.

    @param session: aiohttp client session.
    @param url: API endpoint URL.
    @param payload: JSON payload for the POST request.
    @param headers: HTTP headers.
    @param auth: aiohttp.BasicAuth object with credentials.
    @param key: Metric key (e.g., 'incoming_rate').
    @param topic: Kafka topic name.
    @param max_retries: max time tries
    @return: Tuple containing the metric key and its value (converted to MB if needed) or None.
    """
    for attempt in range(max_retries):
        try:
            async with session.post(url, json=payload, headers=headers, auth=auth, timeout=15) as resp:
                if resp.status == 429:
                    if attempt < max_retries - 1:
                        wait_time = 3 * (2 ** attempt)
                        logger.warning(f"No value found for'{key}' for topic '{topic}'. Retrying...")
                        await asyncio.sleep(wait_time)
                        continue
                    else:
                        logger.error(f"Error fetching '{key}' for topic '{topic}': Max retries exceeded")
                        return key, None

                resp_json = await resp.json()
                data = resp_json.get("data", [])

                if not data or not isinstance(data, list) or len(data) == 0:
                    logger.warning(f"Rate limited while fetching '{key}' for topic '{topic}'. Retrying...")
                    return key, None

                value = data[0].get("value")
                if value is None:
                    return key, None

                if key in ["incoming_rate", "outgoing_rate", "retained_bytes"]:
                    value = round(float(value) / (1024 * 1024), 2)

                return key, value

        except asyncio.TimeoutError:
            logger.error(f"Error fetching '{key}' for topic '{topic}': Timeout")
            if attempt < max_retries - 1:
                await asyncio.sleep(2 ** attempt)
            else:
                return key, None
        except Exception as e:
            logger.error(f"Error fetching '{key}' for topic '{topic}': {e}")
            if attempt < max_retries - 1:
                await asyncio.sleep(2 ** attempt)
            else:
                return key, None

    return key, None


async def fetch_topic_metrics(session: aiohttp.ClientSession, topic: str, cluster_id: str,
                              interval: str, url: str, auth: aiohttp.BasicAuth, config: Dict[str, Any],
                              pipeline: str, plant: str, current_time: datetime) -> Dict[str, Any]:
    """
    Fetch all metrics for a single Kafka topic concurrently.
    This coroutine collects all defined metrics for a topic and builds a dictionary
    record including metadata like pipeline, plant, topic, processed timestamp, and date.
    Uses `asyncio.gather` to run multiple `fetch_single_metric` calls concurrently.

    @param session: aiohttp client session.
    @param topic: Kafka topic name.
    @param cluster_id: Kafka cluster ID.
    @param interval: time interval string for the metrics query.
    @param url: API endpoint URL.
    @param auth: aiohttp.BasicAuth object with credentials.
    @param config: Full configuration dictionary.
    @param pipeline: Pipeline name associated with the topic.
    @param plant: Plant name for which the topic is being monitored.
    @param current_time: Current datetime for record timestamping.
    @return: Dictionary containing all metrics for the topic with metadata.
    """
    logger.info(f"Fetching metrics for topic '{topic}'")
    metrics = config.get("metrics", {})
    headers = {"Content-Type": "application/json"}
    max_retries = config.get('max_retries', 3)
    metric_delay = config.get('metric_delay', 0.15)

    base_filter = {
        "op": "AND",
        "filters": [
            {"field": "metric.topic", "op": "EQ", "value": topic},
            {"field": "resource.kafka.id", "op": "EQ", "value": cluster_id}
        ]
    }

    results = []
    for key, metric_name in metrics.items():
        result = await fetch_single_metric(
            session,
            url,
            {
                "aggregations": [{"metric": metric_name, "agg": "SUM"}],
                "granularity": "PT1H",
                "intervals": [interval],
                "group_by": ["metric.topic"],
                "filter": base_filter
            },
            headers, auth, key, topic, max_retries
        )
        results.append(result)
        await asyncio.sleep(metric_delay)

    record: Dict[str, Any] = {
        "pipeline": pipeline,
        "plant_name": plant,
        "topic": topic,
        "processed_at": current_time,
        "date": current_time.date(),
    }
    record.update({k: v for k, v in results})
    return record


async def fetch_all_metrics(config: Dict[str, Any], current_time: datetime, interval: str,
                            auth: Tuple[str, str]) -> List[Dict[str, Any]]:
    """
    Fetch metrics for all Kafka topics concurrently across pipelines and plants.
    This coroutine orchestrates multiple `fetch_topic_metrics` coroutines for every topic
    and plant combination defined in the configuration. Each topic is fetched in parallel.

    @param config: Full configuration dictionary.
    @param current_time: Current datetime for record timestamping.
    @param interval: ISO8601 interval string for metrics queries.
    @param auth: Tuple containing API username and password.
    @return: List of dictionaries containing metrics for all topics.
    """
    tasks: List[Coroutine] = []
    basic_auth = aiohttp.BasicAuth(auth[0], auth[1])

    connector = aiohttp.TCPConnector(limit=15, limit_per_host=10)
    timeout = aiohttp.ClientTimeout(total=60, connect=15, sock_read=20)

    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        for pipeline, info in config["pipelines"].items():
            for topic_info in info.get("topics", []):
                default_template = topic_info["name"]
                excluded = set(topic_info.get("exclude_plants", []))
                custom_templates = topic_info.get("plant_specific", {})

                for plant_key, plant_value in config["plants"].items():
                    if plant_key in excluded:
                        logger.info(f"Skipping excluded plant '{plant_key}'")
                        continue
                    if plant_key in custom_templates:
                        topic_name = custom_templates[plant_key]
                    else:
                        topic_name = default_template.format(plant=plant_value)

                    tasks.append(fetch_topic_metrics(
                        session, topic_name, config["kafka_cluster_id"], interval,
                        config["api_url"], basic_auth, config, pipeline, plant_key, current_time
                    ))

        logger.info(f"Fetching metrics for {len(tasks)} topics concurrently (batched execution)")

        results = []
        batch_size = config.get('batch_size', 10)
        delay_between_batches = config.get('batch_delay', 5)

        for i in range(0, len(tasks), batch_size):
            batch = tasks[i:i + batch_size]
            batch_results = await asyncio.gather(*batch, return_exceptions=True)

            for j, result in enumerate(batch_results):
                if isinstance(result, Exception):
                    logger.error("Error fetching metrics")
                else:
                    results.append(result)

            logger.info(f"Completed batch {i // batch_size + 1} with {len([r for r in batch_results if not isinstance(r, Exception)])} topics")

            if i + batch_size < len(tasks):
                await asyncio.sleep(delay_between_batches)

        logger.info(f"Successfully fetched {len(results)} topic metrics")
        return results


def run_async(coro: Coroutine) -> Any:
    """
    Ensures that the async workflow works in environments with pre-existing event loops.
    Wraps the coroutine execution to allow synchronous functions to call async code.

    @param coro: Coroutine (async function) to run.
    @return: Result returned by the coroutine after execution.
    """
    with concurrent.futures.ThreadPoolExecutor() as pool:
        return pool.submit(asyncio.run, coro).result()


def process_kafka_metrics_monitoring(config: Dict[str, Any], output_table: str) -> None:
    """
    Main processing function: fetch Kafka metrics, create Spark DataFrame, and write to Delta table.

    @param config: Configuration dictionary.
    @param output_table: Fully qualified Delta table name to write metrics to.
    """
    end_time = datetime.now()
    start_time = end_time - timedelta(hours=1)
    interval = f"{start_time.isoformat()}Z/{end_time.isoformat()}Z"
    current_time = datetime.now()

    auth = (
        dbutils.secrets.get(scope="byox-scope-ops", key="byox-ops-kafka-api-key"),
        dbutils.secrets.get(scope="byox-scope-ops", key="byox-ops-kafka-api-secret"),
    )

    metrics_list = run_async(fetch_all_metrics(config, current_time, interval, auth))
    if not metrics_list:
        logger.warning("No metrics fetched")
        return

    df = spark.createDataFrame(metrics_list, get_kafka_metrics_schema())
    df.write.format("delta").mode("append").saveAsTable(output_table)
    logger.info(f"Successfully wrote {len(metrics_list)} records to '{output_table}'")


def main() -> None:
    """
    Main entry point for Kafka metrics monitoring workflow.

    This script monitors Confluent Cloud Kafka topics and captures key metrics —
    incoming rate, outgoing rate, sent records, received records, and retained bytes.

    Workflow Overview:
    1. Load configuration from 'topics.yml' using `load_config`.
    2. Construct fully qualified Delta table name using `get_output_table_name`.
    3. Execute `process_kafka_metrics_monitoring` which:
       - Fetches all metrics asynchronously for all topics and plants.
       - Converts metrics into a Spark DataFrame.
       - Writes the DataFrame to the Delta table in append mode.
    4. Logs progress and completion.

    """
    config = load_config("topics.yml")
    output_table = get_output_table_name(config)
    process_kafka_metrics_monitoring(config, output_table)


if __name__ == "__main__":
    main()
