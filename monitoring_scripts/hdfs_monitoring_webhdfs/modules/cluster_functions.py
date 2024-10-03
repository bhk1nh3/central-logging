"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import logging

import pendulum

from .utils import load_cluster_vars

# Setup logger
logger = logging.getLogger(__name__)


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

    def get_timezone(self) -> str:
        """
        Retrieves the timezone of the cluster.

        @return: The timezone string of the cluster.
        """
        tz = self.cluster_vars['timezone']
        logger.info("Cluster timezone is: %s", tz)
        return tz

    def get_cur_local_timestamp(self) -> pendulum.now:
        """
        Retrieves the current local timestamp for the cluster's timezone.

        @return: The current timestamp in the cluster's local timezone.
        """
        tz = self.get_timezone()
        ts = pendulum.now(pendulum.timezone(tz))
        logger.info("Current cluster timestamp is: %s", ts)
        return ts
