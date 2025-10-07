 """
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import sys
from os import system
import yaml
import os
import warnings
from concurrent.futures import ThreadPoolExecutor
import logging

# Import custom modules
from modules.fetcher import ImpalaTimestampFetcher
# Removed: from modules.send_to_logstash import senddata_to_logstash
from config.logging_setup import setup_logging

# Ignore all warnings
warnings.filterwarnings('ignore')

# Initialize the logger
logger = setup_logging()


# REMOVED: def dummy_send_func(*args, **kwargs):

def fetch_and_process_cluster(cluster_info):
    """
    Function to be executed by each thread/worker.
    Initializes ImpalaTimestampFetcher and returns the list of records fetched.
    """
    cluster_name = cluster_info['name']
    logger.info(f"Starting timestamp fetching for cluster: {cluster_name}")

    # FIX: Only pass two arguments (cluster_info and logger)
    # This requires ImpalaTimestampFetcher.__init__ to only take (self, cluster_config, logger)
    fetcher = ImpalaTimestampFetcher(cluster_info, logger)

    try:
        records = fetcher.fetch_timestamp()

        if not records or (len(records) == 1 and records[0].get('status') == 'failure'):
            logger.warning(f"No successful records fetched for cluster {cluster_name}")
        else:
            logger.info(f"Successfully fetched {len(records)} records for cluster {cluster_name}")

        return records

    except Exception as e:
        logger.error(f"An unexpected error occurred while processing cluster {cluster_name}: {e}")
        return []


if __name__ == "__main__":
    # --- Kerberos Authentication ---
    # NOTE: The file not found error (Return Code: 256) indicates a Docker mounting issue.
    # The code below handles the failure gracefully but does NOT fix the root mounting problem.
    if sys.platform != "win32":
        KEYTAB_PATH = "/home/dte1nh3/monitoring_scripts/docker_mount_folder/dte1nh3.keytab"
        KERBEROS_CMD = f"kinit dte1nh3@APAC.BOSCH.COM -k -t {KEYTAB_PATH}"
        logger.info(f"Running Kerberos initialization: {KERBEROS_CMD}")

        return_code = system(KERBEROS_CMD)

        if return_code != 0:
            logger.error(
                f"Kerberos initialization failed (Return Code: {return_code}). Check if the keytab file is correctly mounted into the Docker container at: {KEYTAB_PATH}")

    # --- Configuration Loading ---
    script_dir = os.path.dirname(os.path.abspath(__file__))
    config_file_path = os.path.join(script_dir, 'impala_config.yaml')

    try:
        with open(config_file_path, 'r') as f:
            config_data = yaml.safe_load(f)

        if not isinstance(config_data, dict) or 'clusters' not in config_data or not isinstance(config_data['clusters'],
                                                                                                list):
            logger.error("Invalid YAML format: 'clusters' key is missing or not a list.")
            sys.exit(1)

    except FileNotFoundError:
        logger.error(f"Error: Configuration file '{config_file_path}' not found.")
        sys.exit(1)
    except yaml.YAMLError as e:
        logger.error(f"Error parsing YAML file: {e}")
        sys.exit(1)

    all_fetched_records = []
    cluster_list = config_data['clusters']
    logger.info(f"Starting Impala Timestamp Fetcher - Main module. Found {len(cluster_list)} clusters to monitor.")

    # --- Concurrent Processing ---
    with ThreadPoolExecutor(max_workers=len(cluster_list)) as executor:
        futures = {executor.submit(fetch_and_process_cluster, cluster_detail): cluster_detail for cluster_detail in
                   cluster_list}

        for future in futures:
            cluster_name = futures[future]['name']
            try:
                records = future.result()
                all_fetched_records.extend(records)
            except Exception as e:
                logger.error(f"Thread for cluster {cluster_name} failed unexpectedly: {e}")

    logger.info("All threads finished. Exiting main module.")

    # --- Final Data Summary (For Logstash) ---
    logger.info("\n" + "=" * 30 + "\n--- Final Data Summary (Internal) ---" + "\n" + "=" * 30)

    for record in all_fetched_records:
        log_level = logging.INFO if record.get('status') == 'success' else logging.ERROR
        log_message = f"IMPALA_MONITORING_RESULT: Cluster {record['cluster']}, Status: {record.get('status', 'N/A')}"

        # Log the complete record as structured data (using 'extra') for Logstash
        logger.log(log_level, log_message, extra={'monitor_data': record})