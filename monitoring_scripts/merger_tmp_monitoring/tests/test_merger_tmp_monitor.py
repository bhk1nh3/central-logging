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

from modules.merger_tmp_monitor import MergerTmpMonitor


# @pytest.fixture
def setup_monitor():
    """
    Fixture to set up a MergerTmpMonitor instance for testing.
    @returns: MergerTmpMonitor: An instance of the MergerTmpMonitor class initialized with a test cluster name.
    """
    cluster_name = "test_cluster"
    monitor = MergerTmpMonitor(cluster_name)
    return monitor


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
        Set up the test environment for the MergerTmpMonitor class.

        @param mock_load_cluster_vars: Mocked load_cluster_vars function.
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
        Test _fetch_tmp_folder when a 'tmp' folder is found.

        @param mock_get_paths_data: Mocked _get_paths_data method.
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
        Test _analyze_files to ignore metadata and success files.

        @param mock_fetch_tmp_folder: Mocked _fetch_tmp_folder method.
        @param mock_get_paths_data: Mocked _get_paths_data method.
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
        Test _analyze_files for a directory with a date/year.

        @param mock_fetch_tmp_folder: Mocked _fetch_tmp_folder method.
        @param mock_get_paths_data: Mocked _get_paths_data method.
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
    @patch('utils.utils.get_yaml_config')
    def test_send_to_teams(self, mock_get_yaml_config, mock_post):
        """
        Test _send_to_teams by mocking requests.post and YAML config loading.

        @param mock_get_yaml_config: Mocked get_yaml_config function.
        @param mock_post: Mocked requests.post method.
        """
        mock_get_yaml_config.return_value = {'workflow_link': 'https://fake_webhook_url'}

        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_post.return_value = mock_response

        records = [
            {'pipeline': 'pipeline1', 'cluster': 'test_cluster', 'alerting_key': 'yes',
             'alerting_reason': 'Temporary work folder found in the path'},
            {'pipeline': 'pipeline1', 'cluster': 'test_cluster', 'alerting_key': 'yes',
             'alerting_reason': 'Some other error'},
        ]

        self.monitor._send_to_teams(records)
        self.assertTrue(mock_post.called)

        call_args = mock_post.call_args
        sent_message = call_args[1]['json']['text']
        self.assertIn('MERGER TMP WORK FOLDER MONITORING', sent_message)
        self.assertIn('Records Summary for TMP Worker folder', sent_message)
        self.assertIn('Records Summary for ERROR Paths', sent_message)
        self.assertEqual(mock_post.call_count, 1)
