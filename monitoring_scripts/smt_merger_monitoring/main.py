"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

from datetime import datetime
from threading import Thread

from config.logging_setup import setup_logging
from modules.spark_merger import SparkMerger
from modules.utils import get_yaml_config, get_cli_arguments

logger = setup_logging()

if __name__ == "__main__":
    """
    Get pipline from CLI argument and start fetching details of the pipeline
    Initiate the Spark_Merger class for all the clusters of the pipeline
    Multithreading for parallel excution of processes
    """
    start_time = datetime.now()
    threads = []
    pipeline = get_cli_arguments()
    clusters, greplist = get_yaml_config(pipeline)

    for cluster in clusters:
        merger = SparkMerger(pipeline, cluster, greplist)
        logger.info(f"Starting thread - {cluster} {pipeline, cluster, greplist}")
        process = Thread(target=merger.run)
        process.start()
        threads.append(process)

    for process in threads:
        process.join()

    end_time = datetime.now()

    logger.info(f'Finished reading from Hive table - {end_time - start_time}')
