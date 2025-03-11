"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import argparse
import logging
import os
import platform
import sys
import unittest
from unittest.mock import patch, MagicMock

from modules.utils import load_cluster_vars, get_cli_arguments, get_cur_path, get_yaml_config
sys.modules["requests_kerberos"] = MagicMock()

class TestUtils(unittest.TestCase):
    def setUp(self):
        """
        Disable logging before each test.
        """
        logging.disable(logging.CRITICAL + 1)

    def tearDown(self):
        """
        Re-enable logging after each test.
        """
        logging.disable(logging.NOTSET)

    def test_load_cluster_vars(self):
        """
        Test the `load_cluster_vars` function to ensure it returns a dictionary for a valid key
        and raises an exception for an invalid key.
        """
        result = load_cluster_vars('webhdfs')
        self.assertIsNotNone(result)
        self.assertIsInstance(result, dict)

        with self.assertRaises(Exception):
            load_cluster_vars('invalid_key')

    def test_get_cli_arguments(self):
        """ Test the `get_cli_arguments` function to ensure it correctly parses and returns the pipeline argument.  """
        # Create a mock argparse Namespace
        mock_args = argparse.Namespace(pipeline='my_pipeline')

        # Mock the argparse.parse_args() method
        with patch('argparse.ArgumentParser.parse_args', return_value=mock_args):
            result = get_cli_arguments()
            self.assertEqual(result, 'my_pipeline')

    def test_get_cur_path(self):
        """
        Test the `get_cur_path` function to ensure it returns the current directory path in a format
        consistent with the operating system.
        """

        def remove_last_folder(path):
            components = path.split('/')
            return '/'.join(components[:-1])

        if platform.system() == 'Windows':
            expected_path = os.path.dirname(__file__) + '\\'
        else:
            expected_path = str(os.path.abspath(os.getcwd())) + '/'

        result = get_cur_path()
        self.assertEqual(remove_last_folder(result), remove_last_folder(expected_path))

    def test_get_yaml_config(self):
        """
        Test the `get_yaml_config` function to ensure it returns a dictionary for a valid YAML file
        and raises an exception for an invalid YAML file.

        """
        result = get_yaml_config('config/hdfs_paths.yaml')
        self.assertIsNotNone(result)
        self.assertIsInstance(result, dict)

        with self.assertRaises(Exception):
            get_yaml_config('invalid_file.yaml')

    def test_config_files_exist(self):
        """
        Check presence of all the config files
        """
        config_path = os.path.join(os.path.dirname(__file__), "../config")
        required_files = ["logging_setup.py", "hdfs_paths.yaml", "pip.conf", "hdfs_crontab", "latency_paths.yaml",
                          "exclude_paths.yaml"]

        for filename in required_files:
            filepath = os.path.join(config_path, filename)
            self.assertTrue(os.path.isfile(filepath), f"{filename} is missing in the config directory")
