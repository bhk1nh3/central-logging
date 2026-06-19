"""
Copyright (c) 2025 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import asyncio
import aiohttp
import time
import concurrent.futures
from datetime import datetime, timedelta
from typing import Dict, List, Tuple, Any, Coroutine
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType, DateType
from collections import defaultdict
from logging_setup import setup_logging
from common_functions import load_config, get_output_table_name, normalize_pipeline_config
from pyspark.sql.functions import count, sum as spark_sum
from pyspark.sql.functions import col, expr, length


logger = setup_logging()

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
        StructField("threshold_minutes", IntegerType(), True),
        StructField("kafka_last_message_timestamp", TimestampType(), True),
        StructField("processed_at", TimestampType(), True),
        StructField("date", DateType(), True),
    ])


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
                              pipeline: str, plant: str, current_time: datetime, threshold_minutes: int) -> Dict[str, Any]:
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
        "threshold_minutes": threshold_minutes,
        "kafka_last_message_timestamp": None,
        "processed_at": current_time,
        "date": current_time.date(),
    }

    record.update({k: v for k, v in results})

    try:
        latest_ts_payload = {
            "aggregations": [{"metric": "io.confluent.kafka.server/received_records", "agg": "MAX"}],
            "granularity": "PT1M",
            "intervals": [interval],
            "group_by": ["metric.topic"],
            "filter": base_filter
        }

        async with session.post(url, json=latest_ts_payload, headers=headers, auth=auth, timeout=15) as resp:
            resp_json = await resp.json()
            logger.info(f"RAW_TIMESTAMP_RESPONSE for topic '{topic}': status={resp.status}, body={resp_json}")  # ← ADD
            data = resp_json.get("data", [])
            active_buckets = [d for d in data if d.get("value", 0) > 0]

            if active_buckets:
                latest_ts_str = active_buckets[-1].get("timestamp")
                if latest_ts_str:
                    record["kafka_last_message_timestamp"] = datetime.fromisoformat(latest_ts_str.replace("Z", "+00:00")
                    )
    except Exception as e:
        logger.warning(f"Could not fetch latest timestamp for topic '{topic}': {e}")


    return record

def consume_kafka_by_header(config: Dict, pipeline_name: str) -> Dict:
    """
    Read Kafka messages for the  pipeline (last 1 hour), extract plant SAP IDs
    from headers, and compute per-plant message count and total message size.
    @param config: Configuration dictionary containing pipeline and Kafka details.
    @return: Dictionary mapping SAP plant IDs to aggregated stats (count, bytes).

    """
    pipeline_conf = config["pipelines"][pipeline_name]
    kafka_conf = config["kafka_config"]

    #  Skip pipelines without header_key
    header_key = pipeline_conf.get("header_key")
    if not header_key:
        return {}

    topic = pipeline_conf["tables"][0]["topic"]

    #duration_seconds = 60
    end_time = datetime.now()
    start_time = end_time - timedelta(hours=1)

    logger.info(f"Reading Kafka data from {start_time} to {end_time}")

    #--- Secure secrets handling ---
    secret_scope = kafka_conf["secret_scope"]

    username = dbutils.secrets.get(
        scope=secret_scope,
        key=kafka_conf["api_key"]
    )

    password = dbutils.secrets.get(
        scope=secret_scope,
        key=kafka_conf["api_secret"]
    )

    sasl_config = (
        f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule '
        f'required username="{username}" password="{password}";'
    )

    try:
        df = (
            spark.read
            .format("kafka")
            .option("kafka.bootstrap.servers", kafka_conf["bootstrap_servers"])
            .option("subscribe", topic)
            .option("startingTimestamp", int(start_time.timestamp() * 1000))
            .option("endingTimestamp", int(end_time.timestamp() * 1000))
            .option("kafka.security.protocol", kafka_conf["security_protocol"])
            .option("kafka.sasl.mechanism", kafka_conf["sasl_mechanism"])
            .option("kafka.sasl.jaas.config", sasl_config)
            .option("includeHeaders", "true")
            .load()
        )

        df_headers = (
            df
            .withColumn(
                "sap_plant_id",
                expr(f"""
                    CAST(
                        element_at(
                            transform(
                                filter(headers, x -> x.key = '{header_key}'),
                                x -> x.value
                            ),
                            1
                        ) AS STRING
                    )
                """)
            )
            .withColumn("msg_size", length(col("value").cast("string")).cast("long"))
            .filter(col("sap_plant_id").isNotNull())
        )


        #Convert the aggregated rows into a dictionary.
        #Each row contains data for one SAP plant.
        #We store:
        #   key   → SAP plant ID
        #   value → message count and total message size
        # If any value is null, we replace it with 0.

        df_agg = df_headers.groupBy("sap_plant_id").agg(
            count("*").alias("count"),
            spark_sum("msg_size").alias("total_bytes")
        )

        rows = df_agg.collect()

        # Map SAP ID → stats
        stats = {}
        for row in rows:
            stats[row["sap_plant_id"]] = {
                "count": int(row["count"]) if row["count"] is not None else 0,
                "bytes": int(row["total_bytes"]) if row["total_bytes"] is not None else 0
            }

        return stats
    except Exception as e:
            logger.warning(
                f"[{pipeline_name}] Skipping header read — no Kafka data "
                f"in last 1h (topic: {topic}). Error: {e}"
            )
            return {}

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
            if pipeline_data.get("shared_topic"):
                table_config = pipeline_data["tables"][0]
                topic_name = table_config["topic"]
                threshold_minutes = table_config.get(
                     "threshold_minutes",
                     pipeline_data.get("threshold_minutes", 60)
                )
                tasks.append(
                     fetch_topic_metrics(
                          session,
                          topic_name,
                          kafka_config["kafka_cluster_id"],
                          interval,
                          kafka_config["api_url"],
                          basic_auth,
                          kafka_config,
                          pipeline_name,
                          "__shared__",
                          current_time,
                          threshold_minutes
                     )
                )

                continue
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
                    plant_thresholds = table_config.get("plant_thresholds", {})
                    threshold_minutes = plant_thresholds.get(
                        plant_key,
                        table_config.get(
                            "threshold_minutes",
                            pipeline_data.get("threshold_minutes", 60)
                        )
                    )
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
                        current_time,
                        threshold_minutes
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

    logger.info("Starting header-based Kafka processing")

    all_header_stats = {}

    for pipeline_name in config["pipelines"]:
        stats = consume_kafka_by_header(config, pipeline_name)

        if stats:
            all_header_stats[pipeline_name] = stats
        else:
            logger.info(
                   f"[{pipeline_name}] No header stats — will appear "
                   f"as grey (no production) in mapping."
            )

    logger.info("Starting async metrics collection")
    metrics_list: List[Dict[str, Any]] = run_async(fetch_all_metrics(config, current_time, interval, auth))

    sap_to_plant = {
        v["sap_plant_id"]: k for k, v in config["plants"].items()
    }

    for pipeline_name, pipeline_stats in all_header_stats.items():
        # Find the shared API metrics row
        shared_record = next(
            (
                r for r in metrics_list
                if r["pipeline"] == pipeline_name
                and r["plant_name"] == "__shared__"
            ),
            None
        )

        # Remove shared placeholder row
        metrics_list = [
            r for r in metrics_list
            if not (
                r["pipeline"] == pipeline_name
                and r["plant_name"] == "__shared__"
            )
        ]

        if not shared_record:
            logger.warning(f"No shared record found for {pipeline_name}")
            continue

        # Convert SAP IDs -> plant names
        plant_stats = {}

        for sap_id, stats in pipeline_stats.items():
            plant_name = sap_to_plant.get(sap_id)

            if plant_name:
                plant_stats[plant_name] = stats

        # Calculate total bytes for proportional split
        total_bytes = sum(
            v["bytes"]
            for v in plant_stats.values()
            if v["bytes"]
        )

        total_incoming = shared_record.get("incoming_rate")
        total_outgoing = shared_record.get("outgoing_rate")
        total_sent = shared_record.get("sent_records")
        total_retained = shared_record.get("retained_bytes")

        # Create plant-level rows
        for plant_name in config["plants"]:

            stat = plant_stats.get(plant_name)

            count_val = (
                float(stat["count"])
                if stat and stat["count"] is not None
                else None
            )

            bytes_val = stat["bytes"] if stat else None

            # proportional incoming rate
            if bytes_val and total_bytes:
                ratio = bytes_val / total_bytes
                plant_incoming = (
                    round(ratio * total_incoming,4)
                    if total_outgoing is not None
                            else None
                )
                plant_outgoing = (
                     round(ratio * total_outgoing, 4)
                     if total_outgoing is not None
                     else None
                )

                plant_sent = (
                     round(ratio * total_sent, 4)
                     if total_sent is not None
                     else None
                )

                plant_retained = (
                    round(ratio * total_retained, 4)
                    if total_retained is not None
                    else None
                )
            else:
                plant_incoming = None
                plant_outgoing = None
                plant_sent = None
                plant_retained = None

            plant_thresholds = (
                config["pipelines"][pipeline_name]
                ["tables"][0]
                .get("plant_thresholds", {})
            )

            threshold_minutes = plant_thresholds.get(
                plant_name,
                config["pipelines"][pipeline_name]
                ["tables"][0]
                .get("threshold_minutes", 60)
            )

            metrics_list.append({
                "pipeline": pipeline_name,
                "plant_name": plant_name,
                "topic": shared_record["topic"],
                "incoming_rate": plant_incoming,
                "outgoing_rate": plant_outgoing,
                "received_records": count_val,
                "sent_records": plant_sent,
                "retained_bytes": plant_retained,
                "threshold_minutes": threshold_minutes,
                "kafka_last_message_timestamp": shared_record.get("kafka_last_message_timestamp"),
                "processed_at": shared_record["processed_at"],
                "date": shared_record["processed_at"].date()
            })

    if not metrics_list:
        logger.warning("No metrics fetched")
        return

    logger.info(f"Collected {len(metrics_list)} metrics. Converting to Spark DataFrame...")

    df = spark.createDataFrame(metrics_list, get_kafka_metrics_schema())
    df.write.format("delta").mode("append").saveAsTable(output_table)

    logger.info(f"Successfully wrote {len(metrics_list)} records to '{output_table}'")


def main() -> None:
    """
    Main entry point for Kafka metrics monitoring workflow.
    """
    config = load_config("table_topic_config.yml")
    output_table = get_output_table_name(config, config_key="kafka_monitoring_output")
    process_kafka_metrics_monitoring(config, output_table)


if __name__ == "__main__":
    main()