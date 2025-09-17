"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt

Main entry point for fetching Impala timestamps and monitoring data freshness.
"""

import sys
from os import system
from threading import Thread
import yaml
import os
import json
import requests
import warnings

# Import custom modules
from modules.fetcher import ImpalaTimestampFetcher
from modules.send_to_logstash import senddata_to_logstash
from config.logging_setup import setup_logging

# Ignore all warnings
warnings.filterwarnings('ignore')

# Initialize the logger
logger = setup_logging()

# --- Placeholder for Logstash connection details ---
# For a production environment, it is best to get these from a config file.
# For this example, we'll hardcode them.
logstash_host = "your_logstash_host"
logstash_port = 8080 # Example port, use your actual Logstash port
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


def main(cluster_info):
    """
    Main function for a single thread, handles fetching and logging.
    """
    cluster_name = cluster_info['name']
    logger.info(f"Starting timestamp fetching for cluster: {cluster_name}")

    # You need to pass the logger to the fetcher instance
    fetcher = ImpalaTimestampFetcher(cluster_info, logger)
    try:
        records = fetcher.fetch_timestamp()
        if records:
            logger.info(f"Successfully fetched {len(records)} records for cluster {cluster_name}")
            for record in records:
                # Conditionally send to Logstash
                if 'time_difference_minutes' in record and record['time_difference_minutes'] > 60:
                    logger.warning(f"Alert: Data for table {record['database']}.{record['table_name']} is stale. Sending to Logstash.")
                    # Call the function to send data to Logstash
                    try:
                        senddata_to_logstash(logger, logstash_host, logstash_port, [record])
                    except SystemExit as e:
                        # Handle the case where the Logstash call fails
                        logger.error(f"Failed to send data to Logstash: {e}")
                else:
                    logger.info(f"Data for table {record['database']}.{record['table_name']} is fresh.")
        else:
            logger.warning(f"No records fetched for cluster {cluster_name}")
    except Exception as e:
        logger.error(f"An unexpected error occurred while processing cluster {cluster_name}: {e}")

if __name__ == "__main__":
    if sys.platform != "win32":
        # Ensure the path to the keytab file is correct
        system("kinit dte1nh3@APAC.BOSCH.COM -k -t /home/dte1nh3/monitoring_scripts/docker_mount_folder/dte1nh3.keytab")

    # Define the absolute path to your configuration file
    script_dir = os.path.dirname(os.path.abspath(__file__))
    config_file_path = os.path.join(script_dir, 'impala_config.yaml')

    try:
        with open(config_file_path, 'r') as f:
            config_data = yaml.safe_load(f)
    except FileNotFoundError:
        logger.error(f"Error: {config_file_path} not found.")
        sys.exit(1)

    threads = []
    logger.info("Starting Impala Timestamp Fetcher - Main module")

    for cluster_detail in config_data['clusters']:
        logger.info(f"Creating thread for Impala cluster: {cluster_detail['name']}")
        process = Thread(target=main, args=[cluster_detail])
        process.start()
        threads.append(process)

    for process in threads:
        process.join()

    logger.info("All threads finished. Exiting main module.")