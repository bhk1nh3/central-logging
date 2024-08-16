"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import platform
import unittest
from unittest.mock import patch, MagicMock

from utils.data_processing import get_failure_reasons, form_json_cluster_health, form_json_cluster_services, \
    assign_cluster_health
from utils.utils import get_filepath, get_technical_cred, parse_response


class TestDataProcessing(unittest.TestCase):

    def test_get_failure_reasons(self):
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
        temp = [{'healthsummary': 'GOOD'}, {'healthsummary': 'GOOD'}]
        result = assign_cluster_health(temp)
        self.assertEqual(result, {'overall_status': 'GOOD'})

        temp = [{'healthsummary': 'GOOD'}, {'healthsummary': 'BAD'}]
        result = assign_cluster_health(temp)
        self.assertEqual(result, {'overall_status': 'BAD'})


class TestUtils(unittest.TestCase):
    @unittest.skipUnless(platform.system() == 'Windows', "This test runs only on Windows.")
    @patch('utils.utils.os.path.dirname')
    @patch('utils.utils.__file__',
           new=r'\bidos.aeanalytics.centrallogging\monitoring scripts\cluster_health_monitoring\utils\utils.py')
    def test_get_filepath_windows(self, mock_dirname):
        mock_dirname.return_value = r'bidos.aeanalytics.centrallogging\monitoring scripts\cluster_health_monitoring/'
        path = get_filepath()
        last_three_folders = "\\".join(path.split('\\')[-3:])
        self.assertEqual(last_three_folders, mock_dirname.return_value)

    def test_get_technical_cred(self):
        user, password = get_technical_cred()

        self.assertIsNotNone(user, "User should not be None")
        self.assertIsNotNone(password, "Password should not be None")
        self.assertGreater(len(user), 0, "User should not be empty")
        self.assertGreater(len(password), 0, "Password should not be empty")

    def test_parse_response(self):
        mock_response = MagicMock()
        mock_response.json.return_value = {'items': [{'key1': 'value1'}, {'key2': 'value2'}]}
        result = parse_response(mock_response)
        self.assertEqual(result, [{'key1': 'value1'}, {'key2': 'value2'}])
