"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import logging
import unittest
from unittest.mock import patch

from modules.path_handlers import get_paths_and_dbs, build_locations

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

    @patch('utils.utils.get_yaml_config')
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
