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
import asyncio
import aiohttp
import concurrent.futures
from datetime import datetime, timedelta
from typing import Dict, List, Tuple, Any, Coroutine
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType, DateType
from logging_setup import setup_logging

logger = setup_logging()


def load_config() -> Dict[str, Any]:
    """
    Load the Kafka metrics pipeline configuration from one or multiple YAML files.
    Pass YAML filenames via job parameters like: CONFIG_YMLS=file1.yml,file2.yml

    Merges 'pipelines', 'plants', and 'kafka_config' from all YAMLs.
    The first YAML containing the output table keys is used for:
        - kafka_monitoring_output
        - table_monitoring_output
        - mapping_output_table

    @return: Dictionary containing the merged pipeline configuration.
    """
    yaml_param = None
    for arg in sys.argv[1:]:
        if arg.upper().startswith("CONFIG_YML="):
            yaml_param = arg.split("=", 1)[1].strip()
            break

    if not yaml_param:
        logger.error("CONFIG_YMLS parameter not provided. At least one YAML file is required.")
        raise ValueError("CONFIG_YMLS parameter is mandatory (e.g., CONFIG_YMLS=file1.yml,file2.yml)")

    yaml_files = [y.strip() for y in yaml_param.split(",") if y.strip()]
    if not yaml_files:
        logger.error("No YAML files found in CONFIG_YMLS parameter.")
        raise ValueError("No YAML files provided in CONFIG_YMLS parameter.")

    merged_config: Dict[str, Any] = {}
    parent_dir = os.path.dirname(os.getcwd())

    for filename in yaml_files:
        yaml_path = os.path.join(parent_dir, "config", filename)
        logger.info(f"Loading configuration from {yaml_path}")
        if not os.path.exists(yaml_path):
            logger.error(f"Configuration file does not exist: {yaml_path}")
            raise FileNotFoundError(f"Config file not found: {yaml_path}")

        with open(yaml_path, "r") as f:
            config = yaml.safe_load(f) or {}

        # Merge pipelines, plants, kafka_config
        for key in ["pipelines", "plants", "kafka_config"]:
            if key in config:
                if key not in merged_config:
                    merged_config[key] = {}
                merged_config[key].update(config[key])

        # Only take output tables from first YAML containing them
        for key in ["kafka_monitoring_output", "table_monitoring_output", "mapping_output_table"]:
            if key in config and key not in merged_config:
                merged_config[key] = config[key]

    logger.info(f"Merged configuration contains {len(merged_config.get('plants', {}))} plants "
                f"and {len(merged_config.get('pipelines', {}))} pipelines")
    return merged_config


def get_output_table_name(config: Dict[str, Any]) -> str:
    """
    Build the fully qualified output Delta table name using catalog and configuration.

    @param config: Dictionary containing the configuration with 'kafka_monitoring_output' key.
    @return: Fully qualified Delta table name as a string.
    """
    catalog = os.getenv("DATABRICKS_CATALOG_NAME")
    if catalog:
        logger.info(f"Catalog used from env: {catalog}")
    else:
        logger.error("DATABRICKS_CATALOG_NAME not set.")

    output_table = f"{catalog}.{config['kafka_monitoring_output']}"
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


def normalize_pipeline_config(pipeline_data: dict) -> list:
    """
    Normalize pipeline configuration to extract table configs.
    Supports three formats:
    1. Direct config with 'table'/'topic' key: {table: "...", topic: "...", exclude_plants: [...]}
    2. Config with 'tables' list: {plant_id_column: "...", tables: [{table: "...", topic: "..."}, ...]}
    3. Legacy 'items' list: {plant_id_column: "...", items: [{table: "...", topic: "..."}, ...]}

    @param pipeline_data: Pipeline configuration dictionary or list.
    @return: List of table/topic configuration dictionaries
    """
    if isinstance(pipeline_data, list):
        return pipeline_data
    if isinstance(pipeline_data, dict):
        if "table" in pipeline_data or "topic" in pipeline_data:
            return [pipeline_data]
        else:
            return pipeline_data.get("topics", pipeline_data.get("tables", pipeline_data.get("items", [])))

    return []


async def fetch_single_metric(session: aiohttp.ClientSession, url: str, payload: Dict[str, Any],
                              headers: Dict[str, str], auth: aiohttp.BasicAuth, key: str, topic: str,
                              max_retries: int = 3) -> Tuple[str, Any]:
    """
    Fetch a single Kafka metric from the API asynchronously.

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
                        logger.warning(f"Rate limited while fetching '{key}' for topic '{topic}'. Retrying...")
                        await asyncio.sleep(wait_time)
                        continue
                    else:
                        logger.error(f"Error fetching '{key}' for topic '{topic}': Max retries exceeded")
                        return key, None

                resp_json = await resp.json()
                data = resp_json.get("data", [])

                if not data or not isinstance(data, list) or len(data) == 0:
                    logger.warning(f"No value found for '{key}' for topic '{topic}'.")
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
                              interval: str, url: str, auth: aiohttp.BasicAuth, kafka_config: Dict[str, Any],
                              pipeline: str, plant: str, current_time: datetime) -> Dict[str, Any]:
    """
    Fetch all metrics for a single Kafka topic concurrently.

    @param session: aiohttp client session.
    @param topic: Kafka topic name.
    @param cluster_id: Kafka cluster ID.
    @param interval: time interval string for the metrics query.
    @param url: API endpoint URL.
    @param auth: aiohttp.BasicAuth object with credentials.
    @param kafka_config: Kafka configuration dictionary.
    @param pipeline: Pipeline name associated with the topic.
    @param plant: Plant name for which the topic is being monitored.
    @param current_time: Current datetime for record timestamping.
    @return: Dictionary containing all metrics for the topic with metadata.
    """
    logger.info(f"Fetching metrics for topic '{topic}'")
    metrics = kafka_config.get("metrics", {})
    headers = {"Content-Type": "application/json"}
    max_retries = kafka_config.get('max_retries', 3)
    metric_delay = kafka_config.get('metric_delay', 1)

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

    record = {
        "pipeline": pipeline,
        "plant_name": plant,
        "topic": topic,
        "incoming_rate": None,
        "outgoing_rate": None,
        "received_records": None,
        "sent_records": None,
        "retained_bytes": None,
        "processed_at": current_time,
        "date": current_time.date(),
    }

    record.update({k: v for k, v in results})

    return record


async def fetch_all_metrics(config: Dict[str, Any], current_time: datetime, interval: str,
                            auth: Tuple[str, str]) -> List[Dict[str, Any]]:
    """
    Fetch metrics for all Kafka topics concurrently across pipelines and plants.

    @param config: Full configuration dictionary.
    @param current_time: Current datetime for record timestamping.
    @param interval: ISO8601 interval string for metrics queries.
    @param auth: Tuple containing API username and password.
    @return: List of dictionaries containing metrics for all topics.
    """
    tasks = []
    basic_auth = aiohttp.BasicAuth(auth[0], auth[1])
    kafka_config = config["kafka_config"]

    connector = aiohttp.TCPConnector(limit=15, limit_per_host=10)
    timeout = aiohttp.ClientTimeout(total=60, connect=15, sock_read=20)

    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        for pipeline_name, pipeline_data in config["pipelines"].items():
            table_configs = normalize_pipeline_config(pipeline_data)

            for table_config in table_configs:
                topic_template = table_config.get("topic")
                if not topic_template:
                    continue

                excluded_plants = {p.lower() for p in table_config.get("exclude_plants", [])}
                plant_specific = table_config.get("plant_specific", {})

                included_plants = {
                    name: p for name, p in config["plants"].items() if name.lower() not in excluded_plants
                }

                for plant_key, plant_info in included_plants.items():
                    if plant_key in plant_specific:
                        topic_name = plant_specific[plant_key]
                    else:
                        topic_name = topic_template.replace("{plant}", plant_info["kafka_name"]).replace("{sap_plant_id}", plant_info["sap_plant_id"])

                    tasks.append(fetch_topic_metrics(
                        session,
                        topic_name,
                        kafka_config["kafka_cluster_id"],
                        interval,
                        kafka_config["api_url"],
                        basic_auth,
                        kafka_config,
                        pipeline_name,
                        plant_key,
                        current_time
                    ))

        logger.info(f"Fetching metrics for {len(tasks)} topics concurrently (batched execution)")

        results = []
        batch_size = kafka_config.get('batch_size', 10)
        delay_between_batches = kafka_config.get('batch_delay', 5)

        for i in range(0, len(tasks), batch_size):
            batch = tasks[i:i + batch_size]
            batch_results = await asyncio.gather(*batch, return_exceptions=True)

            for result in batch_results:
                if isinstance(result, Exception):
                    logger.error(f"Error fetching metrics: {result}")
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

    logger.info("Starting async metrics collection")

    metrics_list: List[Dict[str, Any]] = run_async(fetch_all_metrics(config, current_time, interval, auth))

    if not metrics_list:
        logger.warning("No metrics fetched")
        return

    logger.info(f"Collected {len(metrics_list)} metrics in-memory. Converting to Spark DataFrame...")

    df = spark.createDataFrame(metrics_list, get_kafka_metrics_schema())

    logger.info(f"Writing {len(metrics_list)} records to Delta table '{output_table}'...")
    df.write.format("delta").mode("append").saveAsTable(output_table)

    logger.info(f"Successfully wrote {len(metrics_list)} records to '{output_table}'")


def main() -> None:
    """
    Main entry point for Kafka metrics monitoring workflow.
    """
    config = load_config()
    output_table = get_output_table_name(config)
    process_kafka_metrics_monitoring(config, output_table)


if __name__ == "__main__":
    main()
