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
import base64

import yaml
from cryptography.fernet import Fernet

logger = logging.getLogger(__name__)


class ConfigManager:
    def __init__(self, pipeline: str, cluster: str):
        """
        Initialize the ConfigManager object.

        @param pipeline: The name of the pipeline.
        @param cluster: The name of the cluster.
        """
        self.pipeline = pipeline
        self.cluster = cluster
        self.filepath = os.path.join(get_cur_path(), "config", "merger_input.yml")

    def get_logstash_cred(self) -> dict:
        """Retrieve Logstash credentials and application details from the configuration file.

        @return: A dictionary containing Logstash host, port, filepath, cluster host, and applications.
        """
        hdfs_config = load_yaml(self.filepath)

        return {
            'logstash_host': hdfs_config.get('logstash', {}).get('host', ''),
            'logstash_port': hdfs_config.get('logstash', {}).get('port', 5044),
            'filepath': self.filepath,
            'host': self._get_cluster_config(hdfs_config, 'host'),
            'applications': self._get_cluster_config(hdfs_config, 'applications', [])
        }

    def _get_cluster_config(self, config: dict, key: str, default=None):
        """Helper to get configuration details for the specified key.

        @param config: The configuration dictionary to search.
        @param key: The key to look up in the configuration.
        @param default: The default value to return if the key is not found.
        @return: The value associated with the specified key, or default if not found.
        """
        return config.get(self.pipeline, {}).get('clusters', {}).get(self.cluster, {}).get(key, default)

    def get_technical_cred(self) -> tuple:
        """
        Retrieve technical credentials from the credentials YAML configuration file.
        @return: A tuple containing the user and password.
        """
        filepath = os.path.join(get_cur_path(), "docker_mount_folder", "credentials.yml")

        with open(filepath, 'r') as file:
            conf = yaml.safe_load(file)['credentials']
        cipher_suite = Fernet(conf['key'].encode())

        def decrypt(encoded_data: str) -> str:
            decoded_data = cipher_suite.decrypt(base64.urlsafe_b64decode(encoded_data.encode()))
            return decoded_data.decode('utf-8')

        user = decrypt(conf['user'])
        password = decrypt(conf['pass'])

        return user, password


def get_cur_path() -> str:
    """Return the current directory path based on the operating system platform.

    @return: The absolute path of the current working directory.
    """
    return os.path.abspath(os.getcwd()) + ("/" if platform.system() != "Windows" else "\\")


def load_yaml(filepath: str) -> dict:
    """Load a YAML configuration file.

    @param filepath: The path to the YAML file to load.
    @return: A dictionary containing the loaded configuration, or an empty dictionary if the file does not exist.
    """
    if not os.path.exists(filepath):
        logger.warning(f"File not found: {filepath}")
        return {}
    with open(filepath, 'r') as file:
        return yaml.safe_load(file) or {}


def get_yaml_config(pipeline: str) -> tuple:
    """
    Read cluster and grep list information from the YAML configuration file.

    @param pipeline: Name of the pipeline to extract configuration for.
    @return: A tuple containing the clusters and grep list for the specified pipeline.
    """
    filepath = os.path.join(get_cur_path(), "config", "merger_input.yml")
    hdfs_config = load_yaml(filepath)
    clusters = hdfs_config[pipeline]['clusters']
    grep_list = hdfs_config[pipeline]['greplist']
    return clusters, grep_list


def get_cli_arguments() -> str:
    """
    Extract the pipeline argument passed during CLI call.

    @return: The pipeline argument as a string.
    """
    cli_parser = argparse.ArgumentParser()
    cli_parser.add_argument("--pipeline", dest="pipeline", required=True)
    cli_var = cli_parser.parse_args()
    return cli_var.pipeline
