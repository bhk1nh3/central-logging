"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import logging
import unittest
import os
from unittest.mock import patch, Mock
import requests
from requests_kerberos import HTTPKerberosAuth, REQUIRED

from modules.cluster_functions import Cluster, webhdfs_api_call

kerbos_auth = HTTPKerberosAuth(mutual_authentication=REQUIRED, sanitize_mutual_error_response=False)

test_data = {'name_nodes': ['htv043l.emea.bosch.com', 'htv044l.emea.bosch.com'], 'timezone': 'Europe/Budapest'}


class TestCluster(unittest.TestCase):

    def setUp(self):
        """
        Set up a mock Cluster instance and disable logging before each test.

        @return: None
        """
        logging.disable(logging.CRITICAL + 1)
        self.cluster_name = 'HtvP'
        self.cluster = Cluster(self.cluster_name)

    def tearDown(self):
        """
        Re-enable logging after each test.

        @return: None
        """
        logging.disable(logging.NOTSET)

    def test_get_webhdfs_urls(self):
        """
        Test the get_webhdfs_urls method.

        @return: None
        """
        self.cluster.common_cluster_vars = {'name_node_port': 14000}

        expected_urls = ['https://htv043l.emea.bosch.com:14000',
                         'https://htv044l.emea.bosch.com:14000']
        urls = self.cluster.get_webhdfs_urls()
        self.assertEqual(urls, expected_urls)

    @patch('requests.get')
    @patch('os.name', 'nt')
    @unittest.skipIf(os.name != 'nt', "Test skipped on non-Windows OS")
    def test_webhdfs_api_call_without_cert_windows(self, mock_get):
        """
        Test `webhdfs_api_call` without CERT_PATH on a Windows system.
        """
        mock_response = Mock()
        mock_response.status_code = 200
        mock_response.raise_for_status = Mock()
        mock_get.return_value = mock_response

        result = webhdfs_api_call(
            'https://localhost:14000',
            'proc/mes_qdata/quality_data/vasapi/group_assignment/parquet_output',
            '?op=LISTSTATUS'
        )
        mock_get.assert_called_once_with(
            'https://localhost:14000/webhdfs/v1/proc/mes_qdata/quality_data/vasapi/group_assignment/parquet_output?op=LISTSTATUS',
            headers={'content-type': 'application/octet-stream'},
            auth=unittest.mock.ANY,
            verify=False
        )
        self.assertEqual(result, mock_response)

    @patch('requests.get')
    @patch('os.name', 'posix')  # Mocking as Linux (os.name = 'posix')
    @unittest.skipIf(os.name == 'nt', "Test skipped on Windows")
    def test_webhdfs_api_call_with_cert_path_linux(self, mock_get):
        """
        Test `webhdfs_api_call` when CERT_PATH is set and running on a non-Windows system.
        """
        mock_response = Mock()
        mock_response.status_code = 200
        mock_response.raise_for_status = Mock()
        mock_get.return_value = mock_response

        # with patch('os.path.isfile', return_value=True):
        result = webhdfs_api_call(
            'https://localhost:14000',
            'proc/mes_qdata/quality_data/vasapi/group_assignment/parquet_output',
            '?op=LISTSTATUS'
        )
        mock_get.assert_called_once_with(
            'https://localhost:14000/webhdfs/v1/proc/mes_qdata/quality_data/vasapi/group_assignment/parquet_output?op=LISTSTATUS',
            headers={'content-type': 'application/octet-stream'},
            auth=unittest.mock.ANY,
            verify=unittest.mock.ANY
        )
        self.assertEqual(result, mock_response)

    @patch('requests.get')
    def test_webhdfs_api_call_failure(self, mock_get):
        """
        Test the failure case of the `webhdfs_api_call` function when a `RequestException` is raised.

        @param mock_get: Mocked `requests.get` method.
        """
        mock_get.side_effect = requests.RequestException("Request failed")
        result = webhdfs_api_call('https://htv043l.emea.bosch.com:14000',
                                  'proc/mes_qdata/quality_data/vasapi/group_assignment/parquet_output',
                                  '?op=LISTSTATUS')
        mock_get.assert_called_once()
        self.assertIsNone(result)
