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
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType, DateType
from collections import defaultdict
from logging_setup import setup_logging
from common_functions import load_config, get_output_table_name, normalize_pipeline_config
from pyspark.sql.functions import count, sum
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


def consume_mws_kafka_by_header(config: Dict) -> List[Dict]:

    if "MWS" not in config.get("pipelines", {}):
        return []

    topic = config["pipelines"]["MWS"]["tables"][0]["topic"]

    duration_seconds = 60  # ✅ define early

    df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "pkc-zm1d3d.westeurope.azure.confluent.cloud:9092")
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .option("kafka.security.protocol", "SASL_SSL")
        .option("kafka.sasl.mechanism", "PLAIN")
        .option(
            "kafka.sasl.jaas.config",
            f"""org.apache.kafka.common.security.plain.PlainLoginModule required
            username="{dbutils.secrets.get(scope="byox-scope-mws", key="mwsapikey")}"
            password="{dbutils.secrets.get(scope="byox-scope-mws", key="mwsapisecret")}";"""
        )
        .option("includeHeaders", "true")
        .load()
    )


    df_headers = (
        df
        .withColumn(
            "sap_plant_id",
            expr("""
                CAST(
                    element_at(
                        transform(
                            filter(headers, x -> x.key = 'plant_sap_id'),
                            x -> x.value
                        ),
                        1
                    ) AS STRING
                )
            """)
        )
        .filter(col("sap_plant_id").isNotNull())
    )


    # aggregate
    df_agg = df_headers.groupBy("sap_plant_id").agg(
        count("*").alias("count"),
    )

    # ✅ FIX query name consistency
    query_name = "mws_agg"

    query = (
        df_agg.writeStream
        .format("memory")
        .queryName(query_name)
        .outputMode("complete")
        .start()
    )

    # run for 60 sec
        time.sleep(duration_seconds)
        query.stop()

        rows = spark.sql(f"SELECT * FROM {query_name}").collect()

        counts = {row["sap_plant_id"]: row["count"] for row in rows}

        logger.info(f"MWS header stream: {sum(counts.values())} messages across {len(counts)} plants in {duration_seconds}s")

        now = datetime.now()
        results = []

        for plant_name, plant_info in config["plants"].items():
            sap_id = plant_info["sap_plant_id"]
            count_val = counts.get(sap_id)   # None if plant had no messages

            results.append({
                "pipeline":         "MWS",
                "plant_name":       plant_name,
                "topic":            topic,
                "incoming_rate":    None,   # ← comes from Confluent API now
                "outgoing_rate":    None,   # ← comes from Confluent API now
                "received_records": float(count_val) if count_val is not None else None,  # ← headers only
                "sent_records":     None,   # ← comes from Confluent API now
                "retained_bytes":   None,   # ← comes from Confluent API now
                "processed_at":     now,
                "date":             now.date()
            })

        return results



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

    #  ADD MWS header-based metrics
    mws_metrics = consume_mws_kafka_by_header(config)

    mws_received = {
            r["plant_name"]: r["received_records"]
            for r in mws_metrics
        }

        # Merge: fill received_records into MWS API records
        for record in metrics_list:
            if record["pipeline"] == "MWS" and record["plant_name"] in mws_received:
                record["received_records"] = mws_received[record["plant_name"]]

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