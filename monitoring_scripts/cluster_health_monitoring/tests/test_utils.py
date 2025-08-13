"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import base64
import platform
import unittest
from unittest.mock import patch, MagicMock, mock_open

import yaml
from utils.data_processing import get_failure_reasons, form_json_cluster_health, form_json_cluster_services, \
    assign_cluster_health
from utils.utils import get_filepath, get_technical_cred, parse_response


class TestDataProcessing(unittest.TestCase):
    """
   Test suite for verifying the functionality of data processing functions
   related to cluster health monitoring.
   """

    def test_get_failure_reasons(self):
        """
        Test the 'get_failure_reasons' function.

        This test verifies that the function correctly identifies and returns
        failure reasons for bad health checks on data nodes.

        - Case 1: Service has BAD health summary with a failing health check.
        - Case 2: Service has GOOD health summary, which should return 'NOT_Available'.
        """
        temp_records = [{'service_name': 'HDFS', 'healthsummary': 'BAD'}]
        data_nodes = [{'node_name': 'node1', 'entityStatus': 'BAD_HEALTH',
                       'healthChecks': [{'summary': 'BAD', 'name': 'Check1'}]}]
        result = get_failure_reasons(temp_records, data_nodes)
        expected_reason = "Node: node1 | State: BAD | Reason: Check1\n"
        self.assertEqual(result[0]['failure_reason'], [expected_reason])

        temp_records = [{'service_name': 'HDFS', 'healthsummary': 'GOOD'}]
        result = get_failure_reasons(temp_records, data_nodes)
        self.assertEqual(result[0]['failure_reason'], "NOT_Available")

    def test_form_json_cluster_health(self):
        """
        Test the 'form_json_cluster_health' function.

        This test verifies that the function correctly transforms cluster health data
        into the expected JSON format.
        """
        json_data = {
            'name': 'cluster1',
            'displayName': 'Cluster 1',
            'maintenanceMode': False,
            'clusterUrl': 'http://example.com',
            'entityStatus': 'GOOD'
        }
        result = form_json_cluster_health('test_cluster', json_data)
        expected = {
            "cluster": 'test_cluster',
            "cluster_healthcheck_name": "cluster_health",
            "cluster_name": 'cluster1',
            "cluster_display_name": 'Cluster 1',
            "maintenancemode": False,
            "clusterurl": 'http://example.com',
            "entitystatus": 'GOOD'
        }
        self.assertEqual(result, expected)

    def test_form_json_cluster_services(self):
        """
        Test the 'form_json_cluster_services' function.

        This test verifies that the function correctly formats service health data
        into the expected JSON structure for a given cluster.

        """
        json_data = {
            'clusterRef': {'clusterName': 'cluster1'},
            'healthChecks': [],
            'name': 'HDFS',
            'displayName': 'HDFS Service',
            'maintenanceMode': False,
            'serviceUrl': 'http://example.com',
            'entityStatus': 'GOOD',
            'healthSummary': 'GOOD'
        }
        result = form_json_cluster_services('test_cluster', json_data)
        expected = {
            "cluster": 'test_cluster',
            "cluster_healthcheck_name": "service_health",
            "cluster_name": 'cluster1',
            "healthChecks": [],
            "service_name": 'HDFS',
            "service_display_name": 'HDFS Service',
            "maintenancemode": False,
            "serviceurl": 'http://example.com',
            "entitystatus": 'GOOD',
            "healthsummary": 'GOOD'
        }
        self.assertEqual(result, expected)

    def test_assign_cluster_health(self):
        """
       Test the 'assign_cluster_health' function.

       This test verifies that the function correctly assigns an overall status
       to the cluster based on individual service health summaries.
       """
        temp = [{'healthsummary': 'GOOD'}, {'healthsummary': 'GOOD'}]
        result = assign_cluster_health(temp)
        self.assertEqual(result, {'overall_status': 'GOOD'})

        temp = [{'healthsummary': 'GOOD'}, {'healthsummary': 'BAD'}]
        result = assign_cluster_health(temp)
        self.assertEqual(result, {'overall_status': 'BAD'})


class TestUtils(unittest.TestCase):
    """ Test suite for utility functions in the 'utils' module """

    @unittest.skipUnless(platform.system() == 'Windows', "This test runs only on Windows.")
    @patch('utils.utils.os.path.dirname')
    @patch('utils.utils.__file__',
           new=r'\bidos.aeanalytics.centrallogging\monitoring scripts\cluster_health_monitoring\utils\utils.py')
    def test_get_filepath_windows(self, mock_dirname):
        """
        Test the 'get_filepath' function on Windows.

        This test verifies that the function correctly constructs the file path
        based on the current directory on a Windows system.
        @param: Mocked current directory
        """
        mock_dirname.return_value = r'bidos.aeanalytics.centrallogging\monitoring scripts\cluster_health_monitoring/'
        path = get_filepath()
        last_three_folders = "\\".join(path.split('\\')[-3:])
        self.assertEqual(last_three_folders, mock_dirname.return_value)

    @patch('utils.utils.get_filepath')
    @patch('builtins.open', new_callable=mock_open, read_data=yaml.dump({
        'credentials': {
            'user': base64.b64encode(b'mock_user').decode('utf-8'),
            'password': base64.b64encode(b'mock_password').decode('utf-8'),
        }
    }))
    def test_get_technical_cred(self, mock_open_func, mock_get_filepath):
        """
        Test the 'get_technical_cred' function.

        This test verifies that the function successfully retrieves non-empty
        user credentials (username and password).
        """

        # Mock get_filepath return value
        mock_get_filepath.return_value = "mock_credentials.yml"  # Fake path

        # Call the function
        user, password = get_technical_cred()

        # Assertions
        assert user == "mock_user"
        assert password == "mock_password"

        # Ensure open was called with the correct path
        mock_open_func.assert_called_once_with("mock_credentials.yml", "r")

    def test_parse_response(self):
        """
        Test the 'parse_response' function.

        This test verifies that the function correctly parses a JSON response
        and extracts the relevant items.
        @return:
        """
        mock_response = MagicMock()
        mock_response.json.return_value = {'items': [{'key1': 'value1'}, {'key2': 'value2'}]}
        result = parse_response(mock_response)
        self.assertEqual(result, [{'key1': 'value1'}, {'key2': 'value2'}])
