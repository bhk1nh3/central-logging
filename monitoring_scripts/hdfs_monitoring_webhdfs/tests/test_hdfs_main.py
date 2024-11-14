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

from modules.hdfs_main import get_paths_and_dbs, build_locations, send_data_to_logstash, webhdfs_multithreading, \
    hdfs_monitoring_main

# Mock test data
MOCK_HDFS_CONFIG = {
    'clusters': {
        'RtP2': {
            'mes': {
                'db': ['rtmes5', 'rtp2ap1']
            }
        }
    },
    'mes': {
        'clusters': ['RtP2'],
        'path': ['/mes/parsing-backup/source-data-json',
                 '/mes/parsing/mes-locations/state=staged',
                 '/mes/parsing-backup/mes-errors']
    },
    'logstash': {
        'host': 'si0vmc3822.de.bosch.com',
        'port': 5043
    }
}


class TestHDFSFunctions(unittest.TestCase):
    def setUp(self):
        """
        Disable logging before each test.

        @return: None
        """
        logging.disable(logging.CRITICAL + 1)

    def tearDown(self):
        """
        Re-enable logging after each test.

        @return: None
        """
        logging.disable(logging.NOTSET)

    @patch('modules.hdfs_main.get_yaml_config')
    def test_get_paths_and_dbs(self, mock_get_yaml_config):
        """
        Test the get_paths_and_dbs function.

        @param mock_get_yaml_config: Mocked function for fetching YAML configuration
        @return: None
        """
        mock_get_yaml_config.return_value = []

        result = get_paths_and_dbs(MOCK_HDFS_CONFIG, 'mes', 'RtP2')
        expected_result = (
            {'db': ['rtmes5', 'rtp2ap1']},
            ['/mes/parsing-backup/source-data-json',
             '/mes/parsing/mes-locations/state=staged',
             '/mes/parsing-backup/mes-errors'])
        self.assertEqual(result, expected_result)

    def test_build_locations(self):
        """
        Test the build_locations function.

        @return: None
        """
        database = ['rtmes5', 'rtp2ap1']
        paths = ['/mes/parsing-backup/source-data-json', '/mes/parsing-backup/mes-errors']
        pipeline = 'mes'
        result = build_locations(database, paths, pipeline)
        expected_result = [
            ('proc/rtmes5/mes/parsing-backup/source-data-json', 'rtmes5'),
            ('proc/rtmes5/mes/parsing-backup/mes-errors', 'rtmes5'),
            ('proc/rtp2ap1/mes/parsing-backup/source-data-json', 'rtp2ap1'),
            ('proc/rtp2ap1/mes/parsing-backup/mes-errors', 'rtp2ap1')]

        self.assertEqual(result, expected_result)

    @patch('modules.hdfs_main.requests.put')
    def test_send_data_to_logstash(self, mock_requests_put):
        """
        Test the send_data_to_logstash function.

        @param mock_requests_put: Mocked requests.put function
        @return: None
        """
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_requests_put.return_value = mock_response

        data = {'key': 'value'}
        logstash_info = {'host': 'si0vmc3822.de.bosch.com', 'port': 5043}

        status_code = send_data_to_logstash(data, logstash_info)
        self.assertEqual(status_code, 200)
        mock_requests_put.assert_called_once_with(
            'http://si0vmc3822.de.bosch.com:5043',
            data='{"key": "value"}',
            headers={'Content-Type': 'application/json', 'Accept': 'application/json'}
        )

    @patch('modules.hdfs_main.WebHDFSFileTime')
    @patch('modules.hdfs_main.WebHDFSFileCount')
    @patch('modules.hdfs_main.Thread')
    def test_webhdfs_multithreading(self, mock_thread, mock_webhdfs_file_count, mock_webhdfs_file_time):
        """
        Test the webhdfs_multithreading function.

        @param mock_thread: Mocked threading functionality
        @param mock_webhdfs_file_count: Mocked WebHDFSFileCount function
        @param mock_webhdfs_file_time: Mocked WebHDFSFileTime function
        @return: None
        """
        mock_thread_instance = MagicMock()
        mock_thread.return_value = mock_thread_instance

        mock_file_time = MagicMock()
        mock_file_count = MagicMock()
        mock_webhdfs_file_time.return_value = mock_file_time
        mock_webhdfs_file_count.return_value = mock_file_count

        webhdfs_multithreading('/mes/parsing-backup/source-data-json', 'RtP2', 'mes', 'rtmes5')

        mock_webhdfs_file_time.assert_called_once_with('RtP2')
        mock_webhdfs_file_count.assert_called_once_with('RtP2')

    @patch('modules.hdfs_main.get_paths_and_dbs')
    @patch('modules.hdfs_main.build_locations')
    @patch('modules.hdfs_main.webhdfs_multithreading')
    @patch('modules.hdfs_main.send_data_to_logstash')
    @patch('modules.hdfs_main.get_yaml_config')
    def test_hdfs_monitoring_main(self, mock_get_yaml_config, mock_send_data_to_logstash,
                                  mock_webhdfs_multithreading, mock_build_locations, mock_get_paths_and_dbs):
        """
        Test the hdfs_monitoring_main function.

        @param mock_get_yaml_config: Mocked function for fetching YAML configuration
        @param mock_send_data_to_logstash: Mocked send_data_to_logstash function
        @param mock_webhdfs_multithreading: Mocked webhdfs_multithreading function
        @param mock_build_locations: Mocked build_locations function
        @param mock_get_paths_and_dbs: Mocked get_paths_and_dbs function
        @return: None
        """
        mock_get_yaml_config.return_value = []
        mock_get_paths_and_dbs.return_value = (
            ['rtmes5', 'rtp2ap1'],
            ['/mes/parsing-backup/source-data-json',
             '/mes/parsing/mes-locations/state=staged',
             '/mes/parsing-backup/mes-errors']
        )
        mock_build_locations.return_value = [
            ('/mes/parsing-backup/source-data-json', 'rtmes5'),
            ('/mes/parsing/mes-locations/state=staged', 'rtmes5'),
            ('/mes/parsing-backup/mes-errors', 'rtmes5')
        ]
        mock_webhdfs_multithreading.return_value = {'time_diff_min': 5, 'file_size_mb': 10}

        hdfs_monitoring_main(MOCK_HDFS_CONFIG, 'mes')
        mock_get_paths_and_dbs.assert_called_with(MOCK_HDFS_CONFIG, 'mes', 'RtP2')
        mock_build_locations.assert_called_with(['rtmes5', 'rtp2ap1'], ['/mes/parsing-backup/source-data-json',
                                                                        '/mes/parsing/mes-locations/state=staged',
                                                                        '/mes/parsing-backup/mes-errors'], 'mes')

        mock_webhdfs_multithreading.assert_called_with('/mes/parsing-backup/mes-errors', 'RtP2', 'mes',
                                                       'rtmes5')
