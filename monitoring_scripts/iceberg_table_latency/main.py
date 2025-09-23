"""
Main entry point for fetching Impala timestamps and monitoring data freshness.
"""

import sys
from os import system
import yaml
import os
import json
import requests
import warnings
from concurrent.futures import ThreadPoolExecutor

# Import custom modules
from modules.fetcher import ImpalaTimestampFetcher
from modules.send_to_logstash import senddata_to_logstash
from config.logging_setup import setup_logging

# Ignore all warnings
warnings.filterwarnings('ignore')

# Initialize the logger
logger = setup_logging()

# --- Placeholder for Logstash connection details ---
logstash_host = "your_logstash_host"
logstash_port = 8080
# ---------------------------------------------------

def senddata_to_logstash(logger, logstash_host, logstash_port, records):
    """
    Sends the given records to a Logstash instance.
    """
    url = f'http://{logstash_host}:{logstash_port}'
    headers = {"Content-Type": "application/json", "Accept": "application/json"}
    try:
        logger.info(f"Sending data to Logstash at {url}")
        response = requests.put(url, data=json.dumps(records), headers=headers)
        response.raise_for_status()
    except requests.exceptions.HTTPError as err:
        logger.error(f"HTTP error occurred while sending data to Logstash: {err}")
        raise SystemExit(err)
    except requests.exceptions.RequestException as err2:
        logger.error(f"Request exception occurred while sending data to Logstash: {err2}")
        raise SystemExit(err2)
    else:
        logger.info(f"Successfully sent {len(records)} records to Logstash")

def fetch_and_process_cluster(cluster_info):
    """
    Function to be executed by each thread.
    Returns the list of records fetched for the cluster.
    """
    cluster_name = cluster_info['name']
    logger.info(f"Starting timestamp fetching for cluster: {cluster_name}")

    # Pass senddata_to_logstash as the third argument
    fetcher = ImpalaTimestampFetcher(cluster_info, logger, senddata_to_logstash)
    try:
        records = fetcher.fetch_timestamp()
        if not records:
            logger.warning(f"No records fetched for cluster {cluster_name}")
        else:
            logger.info(f"Successfully fetched {len(records)} records for cluster {cluster_name}")
        return records
    except Exception as e:
        logger.error(f"An unexpected error occurred while processing cluster {cluster_name}: {e}")
        return []

if __name__ == "__main__":
    if sys.platform != "win32":
        system("kinit dte1nh3@APAC.BOSCH.COM -k -t /home/dte1nh3/monitoring_scripts/docker_mount_folder/dte1nh3.keytab")

    script_dir = os.path.dirname(os.path.abspath(__file__))
    config_file_path = os.path.join(script_dir, 'impala_config.yaml')

    try:
        with open(config_file_path, 'r') as f:
            config_data = yaml.safe_load(f)

        # Validate that the 'clusters' key exists and is a list
        if not isinstance(config_data, dict) or 'clusters' not in config_data or not isinstance(config_data['clusters'], list):
            logger.error("Invalid YAML format: 'clusters' key is missing or not a list.")
            sys.exit(1)

    except FileNotFoundError:
        logger.error(f"Error: {config_file_path} not found.")
        sys.exit(1)
    except yaml.YAMLError as e:
        logger.error(f"Error parsing YAML file: {e}")
        sys.exit(1)

    all_fetched_records = []

    logger.info("Starting Impala Timestamp Fetcher - Main module")

    # Use ThreadPoolExecutor for better thread management
    with ThreadPoolExecutor(max_workers=len(config_data['clusters'])) as executor:
        futures = {executor.submit(fetch_and_process_cluster, cluster_detail): cluster_detail for cluster_detail in config_data['clusters']}

        for future in futures:
            try:
                records = future.result()
                all_fetched_records.extend(records)
            except Exception as e:
                logger.error(f"Thread for cluster {futures[future]['name']} failed: {e}")

    logger.info("All threads finished. Exiting main module.")

    # --- Final Data Summary ---
    logger.info("\n--- Final Data Summary ---")
    if all_fetched_records:
        for record in all_fetched_records:
            status = "SUCCESS ✅" if record.get('status') == 'success' else "FAILURE ❌"
            if record['status'] == 'success':
                logger.info(
                    f"\nProcessing Status: {status}\n"
                    f"Cluster: {record['cluster']}\n"
                    f"Database: {record['database']}\n"
                    f"Table: {record['table_name']}\n"
                    f"Max Timestamp: {record['max_timestamp']}\n"
                    f"Current Timestamp: {record['current_timestamp']}\n"
                    f"Time Difference (min): {record['time_difference_minutes']:.2f}\n"
                    f"Is Stale: {record['is_stale']}"
                )
            else:
                 logger.info(
                    f"\nProcessing Status: {status}\n"
                    f"Cluster: {record['cluster']}\n"
                    f"Database: {record['database']}\n"
                    f"Table: {record['table_name']}\n"
                    f"Error Message: {record['error_message']}"
                )
    else:
        logger.info("No records were successfully fetched.")
    # --------------------------