"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import logging
import unittest
from unittest.mock import patch, MagicMock

from modules.fetch_cluster_health import ClusterHealth


class TestClusterHealth(unittest.TestCase):
    """ Test cases for the ClusterHealth class. """

    def setUp(self):
        """ Disable logging and set up a mock session and cluster health instance for each test. """
        logging.disable(logging.CRITICAL + 1)
        self.mock_session = MagicMock()
        self.cluster_name = "test_cluster"
        self.cluster_health = ClusterHealth(self.mock_session, self.cluster_name)

    def tearDown(self):
        """ Re-enable logging after each test. """
        logging.disable(logging.NOTSET)

    @patch('modules.fetch_cluster_health.parse_response')
    @patch('modules.fetch_cluster_health.form_json_cluster_health')
    def test_fetch_and_process_cluster_health_success(self, mock_form_json, mock_parse_response):
        """
        Test the successful fetching and processing of cluster health.

        @param mock_form_json: Mocked function to format cluster health data.
        @param mock_parse_response: Mocked function to parse the cluster health response.
        """
        mock_parse_response.return_value = [{'name': 'cluster1', 'displayName': 'Cluster 1'}]
        mock_form_json.return_value = {'formatted': 'data'}

        self.cluster_health._ClusterHealth__fetch_and_process_cluster_health()

        self.assertEqual(self.cluster_health.cluster_name, 'cluster1')
        self.assertTrue(self.cluster_health.results)
        self.assertEqual(len(self.cluster_health.records), 1)
        mock_form_json.assert_called_once()

    @patch('modules.fetch_cluster_health.parse_response')
    def test_fetch_and_process_cluster_health_failure(self, mock_parse_response):
        """
        Test the failure in fetching and processing cluster health.

        @param mock_parse_response: Mocked function to parse the cluster health response
        """
        mock_parse_response.return_value = []

        self.cluster_health._ClusterHealth__fetch_and_process_cluster_health()

        self.assertFalse(self.cluster_health.results)
        self.assertEqual(self.cluster_health.cluster_name, None)
        self.assertEqual(len(self.cluster_health.records), 0)

    @patch('modules.fetch_cluster_health.parse_response')
    @patch('modules.fetch_cluster_health.form_json_cluster_services')
    def test_fetch_cluster_services_health(self, mock_form_json, mock_parse_response):
        """
        Test the fetching and processing of cluster services health.

        @param mock_form_json: Mocked function to format cluster services health data.
        @param mock_parse_response: Mocked function to parse the cluster services health response.
        """
        self.cluster_health.cluster_name = 'cluster1'
        mock_parse_response.return_value = [{'name': 'service1'}, {'name': 'service2'}]
        mock_form_json.side_effect = [{'formatted': 'data1'}, {'formatted': 'data2'}]

        self.cluster_health._ClusterHealth__fetch_cluster_services_health()

        self.assertEqual(len(self.cluster_health.test_records), 2)
        mock_form_json.assert_called()

    def test_process_service_records(self):
        """ Test the processing of service records within the cluster. """
        self.cluster_health.test_records = [
            {'service_name': 'HDFS', 'healthChecks': [], 'healthsummary': 'GOOD'},
            {'service_name': 'YARN', 'healthChecks': None, 'healthsummary': 'BAD'},
            {'service_name': 'UNKNOWN', 'healthChecks': [], 'healthsummary': 'BAD'}
        ]

        self.cluster_health._ClusterHealth__process_service_records()

        self.assertEqual(len(self.cluster_health.test_records), 2)
        self.assertEqual(self.cluster_health.test_records[0]['healthChecks'], [{'name': 'HDFS', 'summary': 'GOOD'}])

    @patch('modules.fetch_cluster_health.assign_cluster_health')
    def test_create_cluster_health_record(self, mock_assign_cluster_health):
        """
        Test the creation of a cluster health record.

        @param mock_assign_cluster_health: Mocked function to assign cluster health data.
        """
        mock_assign_cluster_health.return_value = {'overall_status': 'GOOD'}
        self.cluster_health.records = [{'cluster_healthcheck_name': 'cluster_health'}]

        self.cluster_health._ClusterHealth__create_cluster_health_record()

        self.assertEqual(self.cluster_health.records[0]['overall_status'], 'GOOD')
        mock_assign_cluster_health.assert_called_once()

    @patch('modules.fetch_cluster_health.parse_response')
    def test_fetch_and_process_hdfs_node(self, mock_parse_response):
        """
        Test the fetching and processing of HDFS node data.

        @param mock_parse_response: Mocked function to parse the HDFS node data.
        """
        mock_parse_response.return_value = [
            {'name': 'node1', 'type': 'DATANODE', 'entityStatus': 'GOOD', 'healthChecks': []},
            {'name': 'node2', 'type': 'OTHER', 'entityStatus': 'BAD', 'healthChecks': []}
        ]

        self.cluster_health.cluster_name = 'cluster1'
        self.cluster_health._ClusterHealth__fetch_and_process_hdfs_node()

        self.assertEqual(len(self.cluster_health.data_nodes), 1)
        self.assertEqual(self.cluster_health.data_nodes[0]['node_name'], 'node1')
        self.assertEqual(self.cluster_health.data_nodes[0]['cluster'], self.cluster_name)

    @patch('modules.fetch_cluster_health.get_failure_reasons')
    def test_main_func(self, mock_get_failure_reasons):
        """
        Test the main function of the ClusterHealth class.

        @param mock_get_failure_reasons: Mocked function to get failure reasons.
        """
        mock_get_failure_reasons.return_value = [{'final': 'output'}]
        self.cluster_health._ClusterHealth__fetch_and_process_cluster_health = MagicMock()
        self.cluster_health._ClusterHealth__fetch_cluster_services_health = MagicMock()
        self.cluster_health._ClusterHealth__process_service_records = MagicMock()
        self.cluster_health._ClusterHealth__create_cluster_health_record = MagicMock()
        self.cluster_health._ClusterHealth__fetch_and_process_hdfs_node = MagicMock()

        records = self.cluster_health.main_func()

        self.assertEqual(records, [{'final': 'output'}])
        self.cluster_health._ClusterHealth__fetch_and_process_cluster_health.assert_called_once()
        self.cluster_health._ClusterHealth__fetch_cluster_services_health.assert_called_once()
        self.cluster_health._ClusterHealth__process_service_records.assert_called_once()
        self.cluster_health._ClusterHealth__create_cluster_health_record.assert_called_once()
        self.cluster_health._ClusterHealth__fetch_and_process_hdfs_node.assert_called_once()
