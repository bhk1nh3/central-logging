"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import logging
import os

import requests
from config.logging_setup import setup_logging
from requests_kerberos import HTTPKerberosAuth, REQUIRED
from utils.utils import load_cluster_vars

logger = setup_logging()

kerbos_auth = HTTPKerberosAuth(mutual_authentication=REQUIRED, sanitize_mutual_error_response=False)

# TODO: IF running in windows use proxy, configure in this format -
#  {"http":"http://username:password@proxyhost:proxyport","https":"http://username:password@proxyhost:proxyport"}
PROXIES = None

CERT_PATH = "/merger_tmp_monitoring/docker_mount_folder/certs/ca-bundle.crt"


class Cluster:
    """
    A class to represent a cluster.

    Attributes:
        cluster_name (str): The name of the cluster.
        cluster_vars (dict): Dictionary of cluster-specific variables.
        common_cluster_vars (dict): Dictionary of common cluster variables.
    """
    cluster_name: str = str()
    cluster_vars: dict = {}
    common_cluster_vars: dict = {}

    def __init__(self, cluster_name: str):
        """
        Initializes a Cluster object with the given cluster name.
        @param cluster_name: The name of the cluster.
        """
        logger.info("Create new Cluster object for %s ", cluster_name)
        self.cluster_name = cluster_name
        self.cluster_vars = load_cluster_vars(cluster_name)
        self.common_cluster_vars = load_cluster_vars('webhdfs')

    def get_webhdfs_urls(self) -> list:
        """
        Retrieves the WebHDFS URLs for the cluster.
        @return: A list of WebHDFS URLs for the cluster.
        """
        web_hdfs_port = self.common_cluster_vars['name_node_port']
        webhdfs_urls = [f"https://{name_node}:{web_hdfs_port}" for name_node in self.cluster_vars['name_nodes']]
        logger.info("WebHDFS URLs: %s", webhdfs_urls)
        return webhdfs_urls


def webhdfs_api_call(protocol_node_port: str, path: str, api_endpoint: str):
    """
    Perform a WebHDFS API call to the specified URL.
    @param protocol_node_port: The protocol node port for the WebHDFS API.
    @param path: The HDFS path.
    @param api_endpoint: The API endpoint to call.
    @return: The response from the API call, or None if the request fails.
    """

    url = f"{protocol_node_port}/webhdfs/v1/{path}{api_endpoint}"
    headers = {'content-type': 'application/octet-stream'}
    logger.info(f"Calling WebHDFS API: {url}")
    try:
        if PROXIES:
            response = requests.get(url, headers=headers, auth=kerbos_auth, proxies=PROXIES)
        elif CERT_PATH and os.name != 'nt':  # 'nt' is the name for Windows in os.name
            response = requests.get(url, headers=headers, auth=kerbos_auth, verify=CERT_PATH)
        else:
            response = requests.get(url, headers=headers, auth=kerbos_auth, verify=False)
    except requests.RequestException as e:
        logging.error(f"Failed to retrieve data for path: {path} with exception: {e}")
        return None
    else:
        response.raise_for_status()
        logger.info(f"Response status code -{response.status_code} for this url {url}")
        return response
