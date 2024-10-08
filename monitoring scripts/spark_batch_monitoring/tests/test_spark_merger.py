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

from modules.spark_merger import SparkMerger


class TestSparkMerger(unittest.TestCase):
    @patch('modules.ssh_connection.SSHConnection')
    def setUp(self, MockSSHConnection):
        """Set up the test case with a mocked SSH connection and SparkMerger instance.

        @param MockSSHConnection: The mocked SSHConnection class.
        @return: None
        """
        logging.disable(logging.CRITICAL + 1)
        self.pipeline = "test_pipeline"
        self.cluster = "test_cluster"
        self.greplist = ["error", "warn"]
        self.spark_merger = SparkMerger(self.pipeline, self.cluster, self.greplist)
        self.mock_ssh = MockSSHConnection.return_value
        self.spark_merger.ssh_connection = self.mock_ssh

    def tearDown(self):
        """Re-enable logging after each test.

        @return: None
        """
        logging.disable(logging.NOTSET)

    def test_fetch_application_logs_success(self):
        """Test fetching application logs successfully.

        @return: None
        """
        # Mock the _ssh_command_execution method to return a successful application ID and logs
        self.spark_merger._retrieve_application_logs = MagicMock(
            return_value=('dummy_app_id', [{'timestamp': '2024-10-01 00:00:00',
                                            'loglevel': 'INFO',
                                            'log_message': 'Test log message',
                                            'loggername': 'test_logger'}]))

        app = 'test_application'
        app_id, logs = self.spark_merger._retrieve_application_logs(app)

        # Verify the results
        self.assertEqual(app_id, 'dummy_app_id')
        self.assertEqual(len(logs), 1)
        self.assertEqual(logs[0]['log_message'], 'Test log message')

    def test_ssh_command_execution_success(self):
        """Test the SSH command execution for fetching application ID and logs.

        @return: None
        """
        # Set up the mock to return a successful status and a dummy application ID
        self.mock_ssh.get_merger_application_id.return_value = (True, 'dummy_app_id')
        self.mock_ssh.get_yarn_logs.return_value = [
            '24/10/02 23:01:24 INFO MergeWorker: Test log message',
            '24/10/02 23:01:34 INFO MergeWorker: Test log message']

        # Call the method to test
        app_id, logs = self.spark_merger._retrieve_application_logs('test_application')

        # Verify the results
        self.assertEqual(app_id, 'dummy_app_id')
        self.assertGreater(len(logs), 1)
        self.assertEqual(logs[0]['log_message'], 'Test log message')

    @patch('modules.log_utils.log_parser')
    def test_parse_logs(self, mock_log_parser):
        """Test the log parsing functionality.

        @param mock_log_parser: The mocked log_parser function.
        @return: None
        """
        # Setup
        mock_log_parser.side_effect = lambda x: {'timestamp': '24/10/02 23:45:21',
                                                 'loglevel': 'INFO',
                                                 'loggername': 'ApplicationMaster',
                                                 'log_message': 'Final app status: SUCCEEDED, exitCode: 0'}

        logs = [{'timestamp': '24/10/02 23:45:21',
                 'loglevel': 'INFO',
                 'loggername': 'ApplicationMaster',
                 'log_message': 'Final app status: SUCCEEDED, exitCode: 0'}]
        parsed_logs = self.spark_merger._parse_logs(logs, "app_id", "test_app")

        # Assertions
        self.assertEqual(len(parsed_logs), 1)
        self.assertEqual(parsed_logs[0]["application_id"], "app_id")

    def test_parse_log_success(self):
        """Test the successful parsing of a single log entry.

        @return: None
        """
        log = {'timestamp': '24/10/02 23:45:21',
               'loglevel': 'INFO',
               'loggername': 'ApplicationMaster',
               'log_message': 'Final app status: SUCCEEDED, exitCode: 0'}
        parsed_log = self.spark_merger._parse_log(log, "app_id", "test_app")

        # Assertions
        self.assertIsNotNone(parsed_log)
        self.assertEqual(parsed_log["application_id"], "app_id")
        self.assertEqual(parsed_log["application_name"], "test_app")

    def test_parse_log_keyerror(self):
        """Test log parsing when required keys are missing, resulting in None.

        @return: None
        """
        log = {
            'timestamp': '2023-01-01T00:00:00',
            # Missing 'loglevel', 'log_message', and 'loggername'
        }
        parsed_log = self.spark_merger._parse_log(log, "app_id", "test_app")

        # Assertions
        self.assertIsNone(parsed_log)  # Should return None due to missing keys
