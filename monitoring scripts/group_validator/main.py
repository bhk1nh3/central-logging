"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

from threading import Thread

from config.config import clusters_info
from config.logging_setup import setup_logging
from modules.group_validator_monitor import GroupValidatorMonitor

logger = setup_logging()

if __name__ == "__main__":
    """
    Main entry point for executing the group validation monitoring.
    This script initializes and starts multiple threads to perform group validation monitoring
    for each cluster specified in `clusters_info`. Each thread is responsible for processing
    one cluster's details using the `GroupValidatorMonitor` function. After starting all the
    threads, the script waits for all of them to complete before exiting.
    """
    threads = []
    logger.info("Starting the Group Validator Monitoring - Main module")

    for cluster_detail in clusters_info:
        logger.info(f"Creating thread for cluster {cluster_detail['cluster']} at {cluster_detail['host']}")
        process = Thread(target=GroupValidatorMonitor, args=(cluster_detail,))
        process.start()
        threads.append(process)

    for process in threads:
        process.join()
