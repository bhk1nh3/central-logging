"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

from os.path import abspath, dirname

import pendulum
import yaml


def load_cluster_vars(cluster_vars: str, key: str) -> dict:
    """reading msd_airflow_common krb variables defined in COMMON_VARS
    :param str cluster_vars: a pointer to a yaml file containing generic cluster variables
    :param str key: key to extract from the cluster variables file
    :return dict the content of cluster_vars parsed as dict
    """
    with open(f'{abspath(dirname(__file__))}/variable_files/{cluster_vars}',
              'r', encoding='utf-8') as conf:
        cluster_data = yaml.load(conf, Loader=yaml.FullLoader)
        return cluster_data[key]


class Cluster:
    cluster_name: str = str()
    cluster_vars: dict = {}
    common_cluster_vars: dict = {}

    def __init__(self, cluster_name: str, cluster_var_file: str = 'cluster_variables.yaml'):
        print("Create new Cluster object for %s reading vars from %s", cluster_name,
              cluster_var_file)
        self.cluster_name = cluster_name
        self.cluster_vars = load_cluster_vars(cluster_var_file, self.cluster_name)
        self.common_cluster_vars = load_cluster_vars(cluster_var_file, 'common')

    def get_webhdfs_urls(self) -> list:
        """
        This function returns the name_nodes (incl. port 14000 for webHDFS) of a cluster as a List.
        :return: list of this cluster's webhdfs urls (usually two)
        """
        web_hdfs_port = self.common_cluster_vars['name_node_port']

        return [f"https://{name_node}:{web_hdfs_port}"
                for name_node in self.cluster_vars['name_nodes']]

    def get_timezone(self) -> str:
        """
        returns cluster timezone, specified as IANA timezone for readability.
        More info [here](https://nodatime.org/TimeZones)
        """
        # TODO: Rename the variable to provide a more descriptive name
        tz = self.cluster_vars['timezone']
        print("cluster timezone is: %s", tz)
        return tz

    def get_cur_local_timestamp(self):
        """
        returns timestamp in local cluster timezone
        """
        # TODO: Rename the variable to provide a more descriptive name
        tz = self.get_timezone()
        ts = pendulum.now(pendulum.timezone(tz))
        print("current cluster ts is: %s", ts)
        return pendulum.now(pendulum.timezone(tz))
