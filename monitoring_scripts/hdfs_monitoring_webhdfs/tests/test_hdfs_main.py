"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import logging
import sys
import unittest
from unittest.mock import patch, MagicMock

from modules.hdfs_main import get_paths_and_dbs, build_locations, send_data_to_logstash, hdfs_monitoring_main, \
    fetch_hdfs_data

sys.modules["requests_kerberos"] = MagicMock()


# Mock test data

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
        mock_hdfs_config = {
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
        result = get_paths_and_dbs(mock_hdfs_config, 'mes', 'RtP2')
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

    @patch('modules.hdfs_main.get_paths_and_dbs')
    @patch('modules.hdfs_main.build_locations')
    @patch('modules.hdfs_main.time.sleep', return_value=None)  # Mock sleep to avoid delays
    @patch('multiprocessing.Process')
    def test_hdfs_monitoring_main(self, mock_process, mock_sleep, mock_build_locations, mock_get_paths_and_dbs):
        """
        Test the hdfs_monitoring_main function by mocking the Process class.

        @param mock_process: Mocked Process class
        @param mock_sleep: Mocked time.sleep function
        @param mock_build_locations: Mocked build_locations function
        @param mock_get_paths_and_dbs: Mocked get_paths_and_dbs function
        @return: None
        """

        mock_get_paths_and_dbs.return_value = (
            ['rtmes5'],
            ['/mes/parsing-backup/source-data-json']
        )
        mock_build_locations.return_value = [
            ('/mes/parsing-backup/source-data-json', 'rtmes5')
        ]

        mock_hdfs_config = {
            'mes': {
                'clusters': ['rtmes5']
            }
        }

        mock_process_instance = MagicMock()
        mock_process.return_value = mock_process_instance
        hdfs_monitoring_main(mock_hdfs_config, 'mes')
        mock_get_paths_and_dbs.assert_called_once_with(mock_hdfs_config, 'mes', 'rtmes5')
        mock_build_locations.assert_called_once_with(['rtmes5'], ['/mes/parsing-backup/source-data-json'], 'mes')

        mock_process.assert_called_once_with(
            target=fetch_hdfs_data,
            args=('/mes/parsing-backup/source-data-json', 'rtmes5', 'mes', 'rtmes5', mock_hdfs_config)
        )

        mock_process_instance.start.assert_called_once()
        mock_process_instance.join.assert_called_once()
        mock_sleep.assert_called_with(2)
