"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import sys
from os import system

from config.logging_setup import setup_logging
from modules.hdfs_main import hdfs_monitoring_main
from modules.utils import get_yaml_config, get_cli_arguments

logger = setup_logging()

if __name__ == "__main__":
    """
    Call the multiprocess function to start parallel execution.
    Once completed, it waits for 30 seconds and then kills the process.
    """
    if sys.platform != "win32":
        system(f"kinit dte1nh3@APAC.BOSCH.COM -k -t /hdfs_monitoring_webhdfs/docker_mount_folder/dte1nh3.keytab")

    file_name = "config/hdfs_paths.yaml"
    hdfs_config = get_yaml_config(file_name)
    pipeline = get_cli_arguments()
    logger.info(f"Starting HDFS Data Fetch using Webhdfs API - {pipeline} pipeline")
    hdfs_monitoring_main(hdfs_config, pipeline)
