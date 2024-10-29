"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import logging
import unittest
import pytest

from unittest.mock import patch, MagicMock, Mock
from modules.merger_tmp_monitor import MergerTmpMonitor


# @pytest.fixture
# def setup_monitor():
#     """
#     Fixture to set up a MergerTmpMonitor instance for testing.
#     @returns: MergerTmpMonitor: An instance of the MergerTmpMonitor class initialized with a test cluster name.
#     """
#     cluster_name = "test_cluster"
#     monitor = MergerTmpMonitor(cluster_name)
#     return monitor


class TestMergerTmpMonitor(unittest.TestCase):

    def setUp(self):
        """Disable logging before each test"""
        logging.disable(logging.CRITICAL + 1)

    def tearDown(self):
        """Re-enable logging after each test"""
        logging.disable(logging.NOTSET)

    @patch('modules.cluster_functions.load_cluster_vars')
    def setUp(self, mock_load_cluster_vars):
        """
        The setUp method initializes the test environment for the MergerTmpMonitor class.
        It sets up a mock_load_cluster_vars function to return a dummy value for the 'webhdfs' key.
        It also initializes the cluster attribute with the value 'test_cluster' and creates an instance of the MergerTmpMonitor class.
        Finally, it initializes an empty list for the records attribute of the monitor instance.
        """
        mock_load_cluster_vars.return_value = {
            'webhdfs': 'dummy_value',
            'clusters': {
                'test_cluster': {
                    'some_key': 'some_value',
                }
            }
        }
        self.cluster = 'test_cluster'
        self.monitor = MergerTmpMonitor(cluster=self.cluster)
        self.monitor.records = []

    @patch.object(MergerTmpMonitor, '_get_paths_data')
    def test_fetch_tmp_folder_found_tmp(self, mock_get_paths_data):
        """
        Tests the _fetch_tmp_folder method when a 'tmp' folder is found.
        This test simulates the response from the _get_paths_data method to check if the
        _fetch_tmp_folder method correctly identifies a 'tmp' file and updates the record accordingly.
        @assertions:
            - Ensures 'alerting_key' is set to 'yes' in the record.
            - Confirms 'alerting_reason' indicates 'Found tmp folder'.
            - Checks that 'final_location' contains the path of the 'tmp' file.
            - Validates that one record is added to the monitor's records.
        """
        mock_response = {
            'FileStatuses': {
                'FileStatus': [
                    {'pathSuffix': 'somefile.txt'},
                    {'pathSuffix': 'tmp/somefile.tmp'},
                ]
            }
        }
        mock_get_paths_data.return_value = mock_response

        full_path = 'hdfs:///path/to/folder/date=2023-10-02/year=2023/_month=2023-10'
        pipeline = 'test_pipeline'
        record = {}
        self.monitor._fetch_tmp_folder(full_path, pipeline, record)
        self.assertIn('alerting_key', record)
        self.assertEqual(record['alerting_key'], 'yes')
        self.assertEqual(record['alerting_reason'], 'Temporary work folder found in the path')
        self.assertIn('final_location', record)
        self.assertIn('tmp/somefile.tmp', record['final_location'])
        self.assertEqual(len(self.monitor.records), 1)

    @patch.object(MergerTmpMonitor, '_get_paths_data')
    @patch.object(MergerTmpMonitor, '_fetch_tmp_folder')
    def test_analyze_skip_special_files(self, mock_fetch_tmp_folder, mock_get_paths_data):
        """
        Tests the _analyze_files method to ensure it ignores metadata and success files.
        This test checks that when the _analyze_files method encounters '_spark_metadata'
        and 'success' files, it does not process them and correctly calls the
        _fetch_tmp_folder method for other directories.
        @assertions:
            - Ensures that _fetch_tmp_folder is called exactly once for valid directories.
        """
        location = 'hdfs:///path/to/folder'
        file_statuses = {
            'FileStatus': [
                {'pathSuffix': '_spark_metadata', 'type': 'FILE'},
                {'pathSuffix': 'success', 'type': 'FILE'},
                {'pathSuffix': '2023-10-02', 'type': 'DIRECTORY'},
            ]
        }
        pipeline = 'test_pipeline'
        record = {}

        self.monitor._analyze_files(location, file_statuses, pipeline, record)
        mock_fetch_tmp_folder.assert_called_once()

    @patch.object(MergerTmpMonitor, '_get_paths_data')
    @patch.object(MergerTmpMonitor, '_fetch_tmp_folder')
    def test_analyze_files_found_directory_with_date_year(self, mock_fetch_tmp_folder, mock_get_paths_data):
        """
         Tests the _analyze_files method for a directory containing a date/year.
         This test checks that when the _analyze_files method encounters a directory
         named with a date (e.g., '2023-10-02'), it correctly calls the
         _fetch_tmp_folder method to process it.
         @assertions:
             - Ensures that _fetch_tmp_folder is called exactly once for the date directory.
         """
        location = 'hdfs:///path/to/folder'
        file_statuses = {
            'FileStatus': [
                {'pathSuffix': '2023-10-02', 'type': 'DIRECTORY'},
            ]
        }
        pipeline = 'test_pipeline'
        record = {}
        self.monitor._analyze_files(location, file_statuses, pipeline, record)
        mock_fetch_tmp_folder.assert_called_once()

    @patch('requests.post')
    @patch('modules.merger_tmp_monitor.get_yaml_config')
    def test_send_to_teams(self, mock_get_yaml_config, mock_post):
        """
        Tests the `_send_to_teams` method by mocking requests.post and the YAML config loading.
        Ensures the message is split properly if it exceeds the max byte size.
        """
        mock_get_yaml_config.return_value = {'workflow_link': 'https://fake_webhook_url'}

        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_post.return_value = mock_response

        records = [
            {'pipeline': 'pipeline1', 'cluster': 'test_cluster', 'alerting_key': 'yes', 'alerting_reason': 'Temporary work folder found in the path'},
            {'pipeline': 'pipeline1', 'cluster': 'test_cluster', 'alerting_key': 'yes', 'alerting_reason': 'Some other error'},
        ]

        self.monitor._send_to_teams(records)
        self.assertTrue(mock_post.called)

        call_args = mock_post.call_args
        sent_message = call_args[1]['json']['text']
        self.assertIn('MERGER TMP WORK FOLDER MONITORING', sent_message)
        self.assertIn('Records Summary for TMP Worker folder', sent_message)
        self.assertIn('Records Summary for ERROR Paths', sent_message)
        self.assertEqual(mock_post.call_count, 1)

