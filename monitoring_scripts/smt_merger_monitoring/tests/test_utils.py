"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import argparse
import logging
import unittest
from unittest.mock import patch, mock_open

from modules.utils import ConfigManager, get_cli_arguments, get_yaml_config


class TestConfigManager(unittest.TestCase):
    @patch('modules.utils.get_cur_path')
    def setUp(self, mock_get_cur_path):
        """
        Set up the test case by disabling logging and initializing
        ConfigManager with mock path.

        @param mock_get_cur_path: Mocked get_cur_path function.
        @return: None
        """
        logging.disable(logging.CRITICAL + 1)
        mock_get_cur_path.return_value = '/mock/path'
        self.pipeline = 'test_pipeline'
        self.cluster = 'test_cluster'
        self.config_manager = ConfigManager(self.pipeline, self.cluster)

    def tearDown(self):
        """
        Re-enable logging after each test.

        @return: None
        """
        logging.disable(logging.NOTSET)

    @patch('modules.utils.load_yaml')
    def test_get_logstash_cred(self, mock_load_yaml):
        """
        Test the retrieval of Logstash credentials from the configuration.

        @param mock_load_yaml: Mocked load_yaml function.
        @return: None
        """
        # Arrange
        mock_load_yaml.return_value = {
            'logstash': {
                'host': 'localhost',
                'port': 5044
            },
            'test_pipeline': {
                'clusters': {
                    'test_cluster': {
                        'host': 'cluster_host',
                        'applications': ['app1', 'app2']
                    }
                }
            }
        }

        # Act
        result = self.config_manager.get_logstash_cred()

        # Assert
        self.assertEqual(result['logstash_host'], 'localhost')
        self.assertEqual(result['logstash_port'], 5044)
        self.assertEqual(result['host'], 'cluster_host')
        self.assertEqual(result['applications'], ['app1', 'app2'])

    @patch('modules.utils.load_yaml')
    def test_get_logstash_cred_missing_values(self, mock_load_yaml):
        """
        Test the retrieval of Logstash credentials when values are missing.

        @param mock_load_yaml: Mocked load_yaml function.
        @return: None
        """
        # Arrange
        mock_load_yaml.return_value = {}

        # Act
        result = self.config_manager.get_logstash_cred()

        # Assert
        self.assertEqual(result['logstash_host'], '')
        self.assertEqual(result['logstash_port'], 5044)
        self.assertEqual(result['host'], None)
        self.assertEqual(result['applications'], [])

    @patch('modules.utils.load_yaml')
    @patch('modules.utils.get_cur_path')
    def test_get_technical_cred(self, mock_get_cur_path, mock_load_yaml):
        """
        Test the retrieval of technical credentials from the configuration.

        @param mock_get_cur_path: Mocked get_cur_path function.
        @param mock_load_yaml: Mocked load_yaml function.
        @return: None
        """
        # Arrange
        mock_get_cur_path.return_value = '/mock/path'
        mock_load_yaml.return_value = {
            'credentials': {
                'user': 'admin',
                'password': 'secret'
            }
        }

        # Act
        result = self.config_manager.get_technical_cred()

        # Assert
        self.assertEqual(result['user'], 'admin')
        self.assertEqual(result['password'], 'secret')

    @patch('modules.utils.load_yaml')
    def test_get_technical_cred_missing_values(self, mock_load_yaml):
        """
        Test the retrieval of technical credentials when values are missing.

        @param mock_load_yaml: Mocked load_yaml function.
        @return: None
        """
        # Arrange
        mock_load_yaml.return_value = {}

        # Act
        result = self.config_manager.get_technical_cred()

        # Assert
        self.assertEqual(result['user'], '')
        self.assertEqual(result['password'], '')

    @patch('builtins.open', new_callable=mock_open,
           read_data='pipeline:\n  clusters:\n    test_cluster:\n      host: cluster_host')
    @patch('modules.utils.load_yaml')
    def test_get_yaml_config(self, mock_load_yaml, mock_file):
        """
        Test the loading of YAML configuration for a given pipeline.

        @param mock_load_yaml: Mocked load_yaml function.
        @param mock_file: Mocked open function to simulate file reading.
        @return: None
        """
        # Arrange
        mock_load_yaml.return_value = {
            'test_pipeline': {
                'clusters': 'some clusters',
                'greplist': 'some grep list'
            }
        }
        pipeline = 'test_pipeline'

        # Act
        clusters, grep_list = get_yaml_config(pipeline)

        # Assert
        self.assertEqual(clusters, 'some clusters')
        self.assertEqual(grep_list, 'some grep list')

    @patch('argparse.ArgumentParser.parse_args')
    def test_get_cli_arguments(self, mock_parse_args):
        """
        Test the retrieval of command-line arguments.

        @param mock_parse_args: Mocked parse_args method of ArgumentParser.
        @return: None
        """
        # Arrange
        mock_parse_args.return_value = argparse.Namespace(pipeline='test_pipeline')

        # Act
        pipeline = get_cli_arguments()

        # Assert
        self.assertEqual(pipeline, 'test_pipeline')
