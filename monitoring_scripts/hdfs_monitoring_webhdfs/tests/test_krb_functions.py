"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import logging
import unittest
from unittest.mock import patch, Mock
import os
import warnings

warnings.filterwarnings('ignore')
import requests
from modules.krb_functions import webhdfs_api_call, process_file_status, get_latest_filename
from requests_kerberos import HTTPKerberosAuth, REQUIRED

kerbos_auth = HTTPKerberosAuth(mutual_authentication=REQUIRED, sanitize_mutual_error_response=False)


class TestHDFSFunctions(unittest.TestCase):
    def setUp(self):
        """
        Set up the test case by disabling logging.
        """
        logging.disable(logging.CRITICAL + 1)

    def tearDown(self):
        """
        Tear down the test case by resetting the logging configuration.
        """
        logging.disable(logging.NOTSET)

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

        with patch('os.path.isfile', return_value=True), patch('CERT_PATH', '/path/to/cert'):
            result = webhdfs_api_call(
                'https://localhost:14000',
                'proc/mes_qdata/quality_data/vasapi/group_assignment/parquet_output',
                '?op=LISTSTATUS'
            )
            mock_get.assert_called_once_with(
                'https://localhost:14000/webhdfs/v1/proc/mes_qdata/quality_data/vasapi/group_assignment/parquet_output?op=LISTSTATUS',
                headers={'content-type': 'application/octet-stream'},
                auth=unittest.mock.ANY,
                verify='/path/to/cert'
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

    def test_process_file_status_file(self):
        """
        Test the `process_file_status` function when the entry is a file.

        @return: Ensures the path and entry are returned correctly when the entry is a file.
        """
        entry = {'type': 'FILE', 'pathSuffix': 'testfile.txt'}
        path = '/testpath'
        expected_path = '/testpath/testfile.txt'
        expected_entry = entry

        result_path, result_entry = process_file_status(entry, path)
        self.assertEqual(result_path, expected_path)
        self.assertEqual(result_entry, expected_entry)

    def test_process_file_status_directory(self):
        """
        Test the `process_file_status` function when the entry is a directory.

        @return: Ensures `None` is returned for both path and entry when the entry is a directory.
        """
        entry = {'type': 'DIRECTORY', 'pathSuffix': 'testdir'}
        path = '/testpath'
        result_path, result_entry = process_file_status(entry, path)
        self.assertIsNone(result_path)
        self.assertIsNone(result_entry)

    @patch('modules.krb_functions.find_latest_file')
    def test_get_latest_filename(self, mock_find_latest_file):
        """
        Test the `get_latest_filename` function by mocking `find_latest_file`.
        """
        mock_filepath = '/mock/path/latest_file.txt'
        mock_metadata = {
            'modificationTime': 1672531199000,
            'pathSuffix': 'latest_file.txt',
            'type': 'FILE',
            'length': 1024
        }
        mock_find_latest_file.return_value = (mock_filepath, mock_metadata)
        protocol_node_port = 'https://localhost:14000'
        path = 'proc/mes_qdata/quality_data/vasapi/group_assignment/parquet_output'
        result = get_latest_filename(protocol_node_port, path)
        self.assertIsInstance(result, dict)
        self.assertIn('pathSuffix', result)
        self.assertEqual(result['pathSuffix'], mock_filepath)
        self.assertEqual(result['modificationTime'], mock_metadata['modificationTime'])

        mock_find_latest_file.assert_called_once_with(protocol_node_port, path)
