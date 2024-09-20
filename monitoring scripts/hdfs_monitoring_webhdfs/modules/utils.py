"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import argparse
import logging
import os
import platform

import yaml

logger = logging.getLogger(__name__)


def load_cluster_vars(key: str) -> dict:
    """
    Read cluster variables from a YAML file.

    @param key: Key to extract from the YAML file.

    @return: Dictionary with the cluster variables.
    """
    logger.info(f"Loading cluster variables with key: {key}")
    try:
        hdfs_info = get_yaml_config('config/hdfs_paths.yaml')

        if key == 'webhdfs':
            return hdfs_info['webhdfs']
        else:
            logger.info(f"Cluster variables {key} loaded successfully.")
            return hdfs_info['clusters'][key]
    except Exception as e:
        logger.error(f"Failed to load cluster variables - {key}: {e}")
        raise


def get_cli_arguments() -> str:
    """
    Extract the pipeline argument passed during CLI call.

    @return: Pipeline argument value.
    """
    logger.info("Parsing CLI arguments")
    cli_parser = argparse.ArgumentParser()
    cli_parser.add_argument("--pipeline", dest="pipeline", required=True)
    value = vars(cli_parser.parse_args())
    pipeline = value['pipeline']
    logger.info(f"Pipeline argument extracted: {pipeline}")
    return pipeline


def get_cur_path() -> str:
    """
    Return the current directory path based on the platform.

    :return: Current directory path.
    """
    path = str(os.path.abspath(os.getcwd())) + "/" if platform.system() != "Windows" else str(
        os.path.dirname(__file__)) + "\\"
    logger.info(f"Current directory path: {path}")
    return path


def get_yaml_config(file_name: str) -> dict:
    """
    Read YAML configuration file.

    @param file_name: Name of the YAML file.

    @return: Dictionary with the configuration data.
    """
    logger.info(f"Reading YAML config file: {file_name}")
    if platform.system() == "Windows":
        file_name = "../" + file_name
    full_path = os.path.join(get_cur_path(), file_name)
    try:
        with open(full_path, 'r') as file:
            data = yaml.load(file, Loader=yaml.FullLoader)
            logger.info("YAML config file read successfully.")
            return data
    except Exception as e:
        logger.error(f"Failed to read YAML config file: {e}")
        raise
