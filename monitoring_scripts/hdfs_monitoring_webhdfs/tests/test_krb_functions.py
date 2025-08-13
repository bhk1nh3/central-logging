"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import logging
import os
import sys
import unittest
import warnings
from datetime import datetime
from unittest.mock import patch, Mock, MagicMock

warnings.filterwarnings('ignore')
import requests
from modules.krb_functions import webhdfs_api_call, process_file_status, get_latest_filename, extract_date, \
    sort_files_by_modification_time, split_directories_by_date, sort_directories_by_date, handle_directory_path, \
    process_latest_file
from requests_kerberos import HTTPKerberosAuth, REQUIRED

sys.modules["requests_kerberos"] = MagicMock()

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
        pipeline, cluster = 'test_pipeline', 'test_cluster'
        mock_find_latest_file.return_value = (mock_filepath, mock_metadata)
        protocol_node_port = 'https://localhost:14000'
        path = 'proc/mes_qdata/quality_data/vasapi/group_assignment/parquet_output'
        result = get_latest_filename(protocol_node_port, path, pipeline, cluster)
        self.assertIsInstance(result, dict)
        self.assertIn('pathSuffix', result)
        self.assertEqual(result['pathSuffix'], mock_filepath)
        self.assertEqual(result['modificationTime'], mock_metadata['modificationTime'])

        mock_find_latest_file.assert_called_once_with(protocol_node_port, path, pipeline, cluster)

    def test_extract_date(self):
        """
        Tests the `extract_date` function by validating its behavior with different folder name patterns.

        @param self: Instance of the test case class.
        """
        folder_name = "extractdate=2023-10-15"
        expected_date = datetime(2023, 10, 15)
        self.assertEqual(extract_date(folder_name), expected_date)

        # Test year-only format
        folder_name = "partition_year=2023"
        expected_date = datetime(2023, 1, 1)
        self.assertEqual(extract_date(folder_name), expected_date)

        # Test no match
        folder_name = "no_date_here"
        self.assertIsNone(extract_date(folder_name))

    def test_process_file_status(self):
        """
        Tests the `process_file_status` function for both file and directory entries.

        @param self: Instance of the test case class.
        """
        entry = {'type': 'FILE', 'pathSuffix': 'file1.txt'}
        path = '/hdfs/path'
        expected_result = ('/hdfs/path/file1.txt', entry)
        self.assertEqual(process_file_status(entry, path), expected_result)

        # Test with a non-file entry
        entry = {'type': 'DIRECTORY', 'pathSuffix': 'dir1'}
        self.assertEqual(process_file_status(entry, path), (None, None))

    def test_sort_files_by_modification_time(self):
        """
        Tests the `sort_files_by_modification_time` function to ensure files are sorted by modification time in descending order.

        @param self: Instance of the test case class.
        """
        files = [
            {'pathSuffix': 'file1', 'modificationTime': '1620000000000'},
            {'pathSuffix': 'file2', 'modificationTime': '1630000000000'}
        ]
        sorted_files = sort_files_by_modification_time(files)
        self.assertEqual(sorted_files[0]['pathSuffix'], 'file2')
        self.assertEqual(sorted_files[1]['pathSuffix'], 'file1')

    @patch('modules.krb_functions.extract_date')
    def test_split_directories_by_date(self, mock_extract_date):
        """
        Tests the `split_directories_by_date` function by simulating different date extraction scenarios for directory names.

        @param self: Instance of the test case class.
        @param mock_extract_date: Mocked `extract_date` function to simulate date extraction.
        """
        mock_extract_date.side_effect = [
            datetime(2023, 10, 15),  # Matches date pattern
            None,  # No date pattern
            datetime(2022, 5, 10)  # Matches date pattern
        ]

        directories = [
            {'pathSuffix': 'date_folder1'},
            {'pathSuffix': 'no_date_folder'},
            {'pathSuffix': 'date_folder2'}
        ]

        dated_directories, undated_directories = split_directories_by_date(directories)

        # Assert dated directories length
        self.assertEqual(len(dated_directories), 2)
        self.assertEqual(dated_directories[0][0], directories[0])
        self.assertEqual(dated_directories[1][0], directories[2])

        # Assert undated directories length
        self.assertEqual(len(undated_directories), 1)
        self.assertEqual(undated_directories[0], directories[1])

    @patch('modules.krb_functions.logger')
    def test_sort_directories_by_date(self, mock_logger):
        """
        Tests the `sort_directories_by_date` function to ensure directories are sorted by extracted date, with today's date prioritized.

        @param self: Instance of the test case class.
        @param mock_logger: Mocked logger to capture log outputs during testing.
        """
        directories = [
            ({'pathSuffix': 'folder1'}, datetime(2023, 10, 15)),
            ({'pathSuffix': 'folder2'}, datetime(2022, 5, 10)),
            ({'pathSuffix': 'folder_today'}, datetime.now())
        ]

        sorted_directories = sort_directories_by_date(directories)
        today = datetime.now().date()

        # Check if today's directories are prioritized
        if len([d for d in directories if d[1].date() == today]) == 1:
            self.assertEqual(sorted_directories[0]['pathSuffix'], 'folder_today')
        else:
            self.assertEqual(sorted_directories[0]['pathSuffix'], 'folder1')

    def test_handle_directory_path(self):
        """
        Tests the `handle_directory_path` function to verify correct handling of directory path encoding.

        @param self: Instance of the test case class.
        """
        directory = {'pathSuffix': 'folder%3Aname'}
        path = '/hdfs/path'
        expected_path = '/hdfs/path/folder%253Aname'
        self.assertEqual(handle_directory_path(path, directory), expected_path)

        # Test case where decoding is not needed
        directory = {'pathSuffix': 'folder_name'}
        expected_path = '/hdfs/path/folder_name'
        self.assertEqual(handle_directory_path(path, directory), expected_path)

    @patch('modules.krb_functions.process_file_status')
    def test_process_latest_file(self, mock_process_file_status):
        """
        Tests the `process_latest_file` function to ensure it correctly identifies the latest file based on modification time.

        @param self: Instance of the test case class.
        @param mock_process_file_status: Mocked `process_file_status` function to simulate file processing.
        """
        mock_process_file_status.side_effect = [
            ('/hdfs/path/file1', {'modificationTime': '1620000000000'}),
            ('/hdfs/path/file2', {'modificationTime': '1630000000000'}),
        ]

        files = [{'type': 'FILE', 'pathSuffix': 'file1'}, {'type': 'FILE', 'pathSuffix': 'file2'}]
        path = '/hdfs/path'
        latest_entry = {'modificationTime': '1610000000000'}

        # Expecting the latest file (file2) based on modificationTime
        latest_filepath, latest_file_metadata = process_latest_file(files, path, latest_entry)
        self.assertEqual(latest_filepath, '/hdfs/path/file2')
        self.assertEqual(latest_file_metadata['modificationTime'], '1630000000000')
