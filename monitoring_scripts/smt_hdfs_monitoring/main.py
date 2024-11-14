"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import multiprocessing
import time
from functools import partial

from config.logging_setup import setup_logging
from modules.hdfs_monitor import HDFSMonitor
from utils.utils import *

logger = setup_logging()


def multiprocess() -> tuple:
    """
    Initiates HDFS monitoring across multiple clusters using multiprocessing.

    This function performs the following:
    - Fetches the pipeline from the command-line arguments.
    - Loads cluster information from the configuration YAML file based on the pipeline.
    - Utilizes multiprocessing to run the HDFS monitoring process for each cluster in parallel.
    - Returns the monitoring result and the process ID for further handling.

    @returns:
        tuple: A tuple containing the result of the monitoring process and the process ID.
    """
    start_time = time.time()

    logger.info("Fetching pipeline information from command-line arguments.")
    pipeline = get_cli_arguments()

    logger.info(f"Loading configuration for pipeline: {pipeline}.")
    config = get_yaml_config(pipeline)

    logger.info(f"Starting HDFS Monitoring for pipeline: {pipeline}.")

    with multiprocessing.Pool() as pool_obj:
        result = pool_obj.map(partial(HDFSMonitor, pipeline), config['clusters'])

    pid = get_process_id()

    logger.info(f"HDFS monitoring completed for pipeline: {pipeline}. Process ID: {pid}.")
    logger.info(f"Execution time: {round(time.time() - start_time, 2)} seconds.")

    return result, pid


if __name__ == "__main__":
    """
    Entry point of the script to initiate HDFS monitoring using multiprocessing.

    The function starts the multiprocess function to enable parallel execution of the monitoring process.
    After the monitoring completes, it waits for 30 seconds before terminating the process.
    """
    logger.info("Starting HDFS Monitoring with multiprocessing.")
    result, pid = multiprocess()

    if result:
        logger.info("Monitoring successful. Waiting for 30 seconds before terminating the process.")
        time.sleep(30)
        logger.info(f"Killing process tree with Process ID: {pid}.")
        kill_tree(pid)
    else:
        logger.error("Monitoring failed. No results returned.")
