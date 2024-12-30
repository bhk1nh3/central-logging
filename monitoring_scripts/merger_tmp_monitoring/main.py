"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import sys
import time
from os import system

import requests

from modules.merger_tmp_monitor import MergerTmpMonitor
from modules.path_handlers import *
from utils.utils import get_yaml_config, get_cli_arguments

logger = setup_logging()
proxy = get_yaml_config("config/hdfs_paths.yaml").get('PROXIES')
workflow_link = get_yaml_config("config/hdfs_paths.yaml").get('workflow_link')


def send_failure_notification(pipeline: str, error_message: str) -> None:
    """
    Sends a failure notification to the Teams channel.
    @returns: None.
    """
    message = {
        "text": f"<strong>SCRIPT FAILURE NOTIFICATION</strong>\n\n"
                f"The script for pipeline '{pipeline}' has failed with the following error:\n\n{error_message}\n"
    }
    try:
        response = requests.post(workflow_link, json=message, proxies=proxy)
        if response.status_code != 200:
            print(f"Failed to send message to Teams: {response.status_code} - {response.text}")
        else:
            print(f"Message successfully sent to Teams: {response.status_code}")
    except Exception as e:
        print(f"Exception occurred while sending message to Teams: {str(e)}")


def process_cluster(cluster: str, hdfs_config: dict, pipeline: str) -> list:
    """
    Processes a single cluster and returns the collected records.

    @param cluster: The name of the cluster to process.
    @param hdfs_config: The HDFS configuration dictionary.
    @param pipeline: The pipeline name for which to fetch data.
    @returns: List of records collected from the cluster.
    """
    records = []
    try:
        logger.info(f"Processing cluster: {cluster}")
        monitor = MergerTmpMonitor(cluster)
        database, paths = get_paths_and_dbs(hdfs_config, pipeline, cluster)
        locations = build_locations(database, paths, pipeline)
        exclude_paths = get_yaml_config("config/exclude_paths.yaml")

        for location, db in locations:
            record = {
                'pipeline': pipeline,
                'cluster': cluster,
                'location': location,
                'final_location': location,
                'alerting_key': 'no',
                'alerting_reason': 'No Reason'
            }
            val = f"{pipeline}|{cluster}|{location}"
            logger.info(f"checking {val} in exclude yaml file {val in exclude_paths}")
            if val not in exclude_paths:
                try:
                    logger.info(f"Fetching data for location: {location} in cluster: {cluster}")
                    response = monitor._get_paths_data(location, record)

                    if response:
                        monitor._analyze_files(location, response['FileStatuses'], pipeline, record.copy())
                    else:
                        raise ValueError('No partition created for the HDFS path')

                except Exception as e:
                    record.update({'alerting_key': 'yes', 'alerting_reason': str(e)})
                    logger.error(
                        f"Error processing location {location} in cluster {cluster}: {record['alerting_reason']}")
                    monitor.records.append(record)
                time.sleep(2)
        records.extend(monitor.records)

    except Exception as e:
        logger.error(f"Error processing cluster {cluster}: {str(e)}")
        send_failure_notification(pipeline, f"Error processing cluster {cluster}: {str(e)}")

    return records


def merger_tmp_monitoring_main(hdfs_config: dict, pipeline: str) -> None:
    """
    Monitors tmp folder for HDFS paths for the given pipeline and sends the collected records to Teams.

    @returns: None.
    """
    try:
        clusters = hdfs_config.get(pipeline, {}).get("clusters", [])
        if not clusters:
            logger.error(f"No clusters found for pipeline: {pipeline}")
            return

        logger.info(f"Starting monitoring for pipeline '{pipeline}' with clusters: {clusters}")
        all_records = []

        for cluster in clusters:
            cluster_records = process_cluster(cluster, hdfs_config, pipeline)
            all_records.extend(cluster_records)

        if all_records:
            MergerTmpMonitor(cluster)._send_to_teams(all_records)
            logger.info(f"Monitoring completed for pipeline '{pipeline}'. Records sent to Teams.")
        else:
            logger.info(f"No records to send for pipeline '{pipeline}'")

    except Exception as e:
        logger.error(f"Error in merger_tmp_monitoring_main: {str(e)}")
        send_failure_notification(pipeline, f"Error in merger_tmp_monitoring_main: {str(e)}")


if __name__ == "__main__":
    """
    Entry point for running the merger tmp monitoring script.
    - Initializes Kerberos authentication if not running on Windows.
    - Loads the HDFS configuration from the YAML file.
    - Retrieves command-line arguments and starts the monitoring process.
    """
    hdfs_config = get_yaml_config("config/hdfs_paths.yaml")
    pipeline = get_cli_arguments()
    try:
        if sys.platform != "win32":
            system(f"kinit dte1nh3@APAC.BOSCH.COM -k -t /merger_tmp_monitoring/docker_mount_folder/dte1nh3.keytab")
        merger_tmp_monitoring_main(hdfs_config, pipeline)

    except Exception as e:
        error_message = str(e)
        logger.error(f"Script failed: {error_message}")
        send_failure_notification(pipeline, error_message)
