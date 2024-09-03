"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import logging

from config.plant_config import *
from utils.data_processing import *
from utils.utils import parse_response


class ClusterHealth:
    """
    ClusterHealth class to manage and process cluster health data.

    This class interacts with a Cloudera API session to fetch, process, and compile
    health records for a cluster and its services.

    Attributes:
        session (ClouderaAPISession): The API session for making requests.
        cluster (str): The name of the cluster.
        cluster_name (str): The name of the cluster fetched from the API.
        results (bool): The status of the cluster health check.
        test_records (list): Records of individual service health checks.
        records (list): Final list of health records for the cluster.
        data_nodes (list): List of data nodes in the HDFS service.
    """

    def __init__(self, session: object, cluster: str) -> None:
        """
         Initializes the ClusterHealth instance with the provided session and cluster.
        @param session: The session object used to make API requests.
        @param cluster: The name of the cluster to be monitored.
        """
        self.session = session
        self.cluster = cluster
        self.cluster_name = None
        self.results = True
        self.test_records = []
        self.records = []
        self.data_nodes = []
        self.logger = logging.getLogger(__name__)
        self.logger.info('ClusterHealth instance initialized.')

    def main_func(self) -> list:
        """
        Executes the main functions to fetch and process cluster health data.
        @return:  The final list of health records for the cluster.
        """
        self.logger.info(f'Starting cluster health main function - {self.cluster}')
        try:
            self.__fetch_and_process_cluster_health()
            self.__fetch_cluster_services_health()
            self.__process_service_records()
            self.__create_cluster_health_record()
            self.__fetch_and_process_hdfs_node()
            self.__add_output(get_failure_reasons(self.test_records, self.data_nodes))
        except Exception as e:
            self.logger.error(f'An error occurred: {e}', exc_info=True)
        self.logger.info(f'Cluster health main function completed - {self.cluster}')
        return self.records

    def __add_output(self, data: list) -> None:
        """
        Adds the provided data to the final list of health records.

        @param data: The list of records to be added to the final records list.
        @return: None
        """
        self.records.extend(data)

    def __fetch_and_process_cluster_health(self) -> None:
        """
        Fetches and processes the overall cluster health data.

        This method sends a GET request to retrieve the cluster health information,
        parses the response, and updates the cluster's name and health records.
        @return: None
        """
        self.logger.info('Fetching and processing cluster health.')
        try:
            output = self.session.get()
            parsed_output = parse_response(output)

            if len(parsed_output) == 1:
                single_output = parsed_output[0]
                self.cluster_name = single_output['name']
                self.records.append(form_json_cluster_health(self.cluster, single_output))
                self.logger.debug(f'Cluster health data fetched')
            else:
                self.results = False
                self.logger.warning('Multiple or no cluster health records found.')
        except Exception as e:
            self.logger.error(f'Error fetching cluster health: {e}', exc_info=True)

    def __fetch_cluster_services_health(self) -> None:
        """
        Fetches and processes the health data for cluster services.

        This method sends a GET request to retrieve the health information for each
        service in the cluster, parses the response, and adds the data to the test records.
        @return: None
        """
        self.logger.info('Fetching cluster services health.')
        if self.results:
            try:
                data = self.session.get(f"{self.cluster_name}/services")
                output = parse_response(data)
                if len(output) > 1:
                    for temp in output:
                        self.test_records.append(form_json_cluster_services(self.cluster, temp))
                else:
                    self.logger.warning('No service health records found.')
            except Exception as e:
                self.logger.error(f'Error fetching service health: {e}', exc_info=True)

    def __process_service_records(self) -> None:
        """
        Processes the service health records to ensure they meet the monitoring criteria.

        This method filters and formats the test records to include only those that
        meet the monitoring services criteria and ensures each record has health check information.
        @return: None
        """
        self.logger.info('Processing service records.')
        processed_records = []
        for item in self.test_records:
            if item['service_name'] in monitor_services:
                if not item['healthChecks']:
                    item['healthChecks'] = [{'name': item['service_name'], 'summary': item['healthsummary']}]
                processed_records.append(item)
        self.test_records = processed_records
        self.logger.info('Service records are processed')

    def __create_cluster_health_record(self) -> None:
        """
        Updates the cluster health record based on the service health data.

        This method updates the cluster health record with information derived from
        the service health records.
        @return: None
        """
        self.logger.info('Creating cluster health record.')
        for rec_data in self.records:
            if rec_data['cluster_healthcheck_name'] == "cluster_health":
                rec_data.update(assign_cluster_health(self.test_records))
                self.logger.info(f'Updated cluster health record')
                break

    def __fetch_and_process_hdfs_node(self) -> None:
        """
        Fetches and processes data nodes in the HDFS service.

        This method retrieves the list of HDFS data nodes, processes the data to format it,
        and adds the data node records to the final output.
        @return:None
        """
        self.logger.info('Fetching and processing HDFS data nodes.')
        try:
            response = self.session.get(f"{self.cluster_name}/services/HDFS/roles")
            data = parse_response(response)
            self.data_nodes = [
                {**role, 'cluster': self.cluster, 'node_name': role['name'],
                 'cluster_healthcheck_name': "hdfs_node_health"}
                for role in data if role['type'] == "DATANODE"
            ]
            self.__add_output(self.data_nodes)
            self.logger.info(f'HDFS data nodes added to final list')
        except Exception as e:
            self.logger.error(f'Error fetching HDFS data nodes: {e}', exc_info=True)
