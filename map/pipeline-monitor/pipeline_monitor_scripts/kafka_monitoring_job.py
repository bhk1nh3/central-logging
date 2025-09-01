import os

import yaml
import requests
import pandas as pd
from logging_setup import setup_logging
from datetime import datetime, timedelta
from pyspark.sql import SparkSession

logger = setup_logging()


def load_config(filename="topics.yml"):
    parent_dir = os.path.dirname(os.getcwd())
    yaml_path = os.path.join(parent_dir, "config", filename)
    with open(yaml_path, "r") as f:
        config = yaml.safe_load(f)
    return config


def create_output_table(output_table: str):
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {output_table} (
            topic STRING,
        pipeline STRING,
        cluster STRING,
        incoming_rate DOUBLE,
        outgoing_rate DOUBLE,
        received_records DOUBLE,
        sent_records DOUBLE,
        retained_bytes DOUBLE,
        processed_at TIMESTAMP
        )
        USING DELTA
        """)
    print(f" Table '{output_table}' created or already exists.")


def get_output_table_name(config: dict) -> str:
    """
    Build the fully qualified output table name using the catalog and config.

    @param config: Dictionary containing the configuration with 'OUTPUT_TABLE' key.
    @return: Fully qualified Delta table name as a string.
    """
    catalog = os.getenv("DATABRICKS_CATALOG_NAME")
    if catalog:
        logger.info(f"Catalog used from env: {catalog}")
    else:
        logger.error("DATABRICKS_CATALOG_NAME not set.")

    output_table = f"{catalog}.{config['OUTPUT_TABLE']}"
    return output_table


def fetch_and_save_metrics(config, api_key, api_secret, base_url, start_time, end_time, table_name):
    headers = {"Content-Type": "application/json"}
    auth = (api_key, api_secret)

    queries = {
        "incoming_rate": "io.confluent.kafka.server/received_bytes",
        "outgoing_rate": "io.confluent.kafka.server/sent_bytes",
        "received_records": "io.confluent.kafka.server/received_records",
        "sent_records": "io.confluent.kafka.server/sent_records",
        "retained_bytes": "io.confluent.kafka.server/retained_bytes"
    }

    interval = f"{start_time.isoformat()}Z/{end_time.isoformat()}Z"

    for pipeline, clusters in config["pipelines"].items():
        for cluster, topics in clusters.items():
            for topic in topics:
                record = {
                    "topic": topic,
                    "pipeline": pipeline,
                    "cluster": cluster,
                    "incoming_rate": 0,
                    "outgoing_rate": 0,
                    "received_records": 0,
                    "sent_records": 0,
                    "retained_bytes": 0,
                    "processed_at": datetime.now()
                }

                for metric_key, metric_name in queries.items():
                    payload = {
                        "aggregations": [
                            {"metric": metric_name, "agg": "SUM"}
                        ],
                        "granularity": "PT1H",
                        "intervals": [interval],
                        "group_by": ["metric.topic"],
                        "limit": 100,
                        "filter": {
                            "op": "AND",
                            "filters": [
                                {"field": "metric.topic", "op": "EQ", "value": topic},
                                {"field": "resource.kafka.id", "op": "EQ", "value": config["id"]}
                            ]
                        }
                    }

                    try:
                        response = requests.post(f"{base_url}", json=payload, headers=headers, auth=auth)

                        if response.status_code == 200:
                            data = response.json()
                            value = data["data"][0]["value"] if data.get("data") else 0
                        else:
                            print(f" Failed for topic {topic}, metric {metric_key}, status {response.status_code}")
                            value = None

                        if metric_key in ["incoming_rate", "outgoing_rate", "retained_bytes"] and value is not None:
                            value = value / (1024 * 1024)  # Convert Bytes to MB

                        record[metric_key] = value

                    except Exception as e:
                        print(f" Error fetching {metric_key} for topic {topic}: {str(e)}")

                # Write one row for this topic
                pdf = pd.DataFrame([record])
                df = spark.createDataFrame(pdf)
                df.write.mode("append").insertInto(table_name)

                print(f" Inserted record for topic '{topic}' in cluster '{cluster}'.")


def main():
    config = load_config("topics.yml")
    api_key = " "
    api_secret = " "
    base_url = "https://api.telemetry.confluent.cloud/v2/metrics/cloud/query"

    end_time = datetime.now()
    start_time = end_time - timedelta(hours=1)

    output_table = get_output_table_name(config)
    create_output_table(output_table)

    fetch_and_save_metrics(config, api_key, api_secret, base_url, start_time, end_time, output_table)


if __name__ == "__main__":
    main()
