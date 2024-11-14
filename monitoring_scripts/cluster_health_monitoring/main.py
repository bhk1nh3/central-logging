"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import json
import warnings
from threading import Thread

import requests

from config import plant_config as conf
from config.logging_setup import setup_logging
from modules.create_session import ClouderaAPISession as cs
from modules.fetch_cluster_health import ClusterHealth

# ignore all warnings
warnings.filterwarnings('ignore')

logger = setup_logging()


def senddata_to_logstash(records):
    """
    Sends the given records to a Logstash instance.
    @param records: The data to be sent to Logstash.
    @return: None
    """
    url = 'http://{0}:{1}'.format(conf.logstash_host, conf.logstash_port)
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
        logger.info("Successfully sent data to Logstash")


def main(cluster_info):
    """
    Main function for monitoring the health of a specified cluster.
    @param cluster_info: A dictionary containing information about the cluster, including 'host' and 'cluster' keys
    @return: None
    """
    logger.info(f"Starting cluster health monitoring for {cluster_info['cluster']} at {cluster_info['host']}")
    session = cs(cluster_info['host'])
    cluster = ClusterHealth(session, cluster_info['cluster'])
    try:
        records = cluster.main_func()
        logger.info(f"Successfully fetched cluster health data for {cluster_info['cluster']}")
    except Exception as e:
        logger.error(f"Error fetching cluster health data for {cluster_info['cluster']}: {e}")
        raise
    else:
        senddata_to_logstash(records)
        logger.info(f'successfully send the data for {cluster_info["cluster"]} cluster')


if __name__ == "__main__":
    """
    Entry point for the Cluster Health Monitoring script.
    
    This script fetches the required information for all the clusters specified
    in the configuration. Separate threads are created for each cluster to 
    perform health monitoring concurrently.
    """
    threads = []

    logger.info("Starting the Cluster Health Monitoring - Main module")

    for cluster_detail in conf.clusters_info:
        logger.info(f"Creating thread for cluster {cluster_detail['cluster']} at {cluster_detail['host']}")
        process = Thread(target=main, args=[cluster_detail])
        process.start()
        threads.append(process)

    for process in threads:
        process.join()
