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
    def test_webhdfs_api_call_success(self, mock_get):
        """
        Test the successful case of the `webhdfs_api_call` function.

        @param mock_get: Mocked `requests.get` method.
        """
        # Mock the response from requests.get
        mock_response = Mock()
        mock_response.status_code = 200
        mock_response.raise_for_status = Mock()
        mock_get.return_value = mock_response

        result = webhdfs_api_call('https://htv043l.emea.bosch.com:14000',
                                  'proc/mes_qdata/quality_data/vasapi/group_assignment/parquet_output',
                                  '?op=LISTSTATUS')
        mock_get.assert_called_once_with(
            'https://htv043l.emea.bosch.com:14000/webhdfs/v1/proc/mes_qdata/quality_data/vasapi/group_assignment/parquet_output?op=LISTSTATUS',
            proxies=unittest.mock.ANY,
            headers={'content-type': 'application/octet-stream'},
            auth=unittest.mock.ANY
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

    # @patch('modules.krb_functions.find_latest_file')
    # def test_find_latest_file(self, mock_find_latest_file):
    #     """
    #     Test the 'find_latest_file' function to ensure it returns a valid file path and metadata.
    #
    #     @param mock_find_latest_file: Mocked 'find_latest_file' function from 'modules.krb_functions'.
    #     """
    #     protocol_node_port = 'https://htv043l.emea.bosch.com:14000'
    #     path = '/proc/radar/mrr_xml_raw_vasapi_source'
    #
    #     mock_find_latest_file.return_value = ('/mocked/file/path', {'modificationTime': 1633036800000})
    #     latest_filepath, latest_entry = find_latest_file(protocol_node_port, path)
    #
    #     self.assertIsNotNone(latest_filepath)
    #     self.assertIsNotNone(latest_entry)

    def test_get_latest_filename(self):
        """
        Test case for the `get_latest_filename` function.

        Checks if the returned result contains 'pathSuffix' and 'modificationTime' keys with non-empty values.
        """
        result = get_latest_filename('https://htv043l.emea.bosch.com:14000', 'proc/radar/mrr_xml_raw_vasapi_source')

        self.assertIn('pathSuffix', result)
        self.assertTrue(result['pathSuffix'])

        self.assertIn('modificationTime', result)
        self.assertTrue(result['modificationTime'])
