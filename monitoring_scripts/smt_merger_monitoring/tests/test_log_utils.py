"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import json
import logging
import unittest
from unittest.mock import patch, MagicMock

import requests
from modules.log_utils import log_parser, senddata_to_logstash

# Set up logging for testing
logging.basicConfig(level=logging.INFO)


class TestLogProcessing(unittest.TestCase):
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

    @patch('pygrok.Grok')
    def test_log_parser(self, mock_grok):
        """Test the log_parser function to ensure it correctly parses log lines.

        @param mock_grok: The mocked Grok object.
        @return: None
        """
        # Arrange
        log_lines = [
            '2024-10-03 12:34:56 INFO my_logger: This is a test log message.',
            '2024-10-03 12:35:00 ERROR my_logger: An error occurred.'
        ]

        # Mock the Grok.match method to return a structured output
        mock_grok.return_value.match.side_effect = [
            {'timestamp': '2024-10-03 12:34:56', 'loglevel': 'INFO', 'loggername': 'my_logger',
             'log_message': 'This is a test log message.'},
            {'timestamp': '2024-10-03 12:35:00', 'loglevel': 'ERROR', 'loggername': 'my_logger',
             'log_message': 'An error occurred.'}
        ]

        # Act
        result = log_parser(log_lines)

        # Assert
        self.assertEqual(len(result), 2)
        self.assertEqual(result[0]['loglevel'], 'INFO')
        self.assertEqual(result[1]['loglevel'], 'ERROR')

    @patch('requests.put')
    def test_senddata_to_logstash_success(self, mock_put):
        """Test the senddata_to_logstash function for successful data sending.

        @param mock_put: The mocked requests.put method.
        @return: None
        """
        # Arrange
        data = [{'timestamp': '2024-10-03 12:34:56', 'loglevel': 'INFO', 'loggername': 'my_logger',
                 'log_message': 'This is a test log message.'}]
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {'success': True}
        mock_put.return_value = mock_response

        host = 'localhost'
        port = 5044

        # Act
        response = senddata_to_logstash(data, host, port)

        # Assert
        self.assertIsNotNone(response)
        self.assertEqual(response.status_code, 200)
        mock_put.assert_called_once_with(f'http://{host}:{port}', data=json.dumps(data),
                                         headers={"Content-Type": "application/json", "Accept": "application/json"})

    @patch('requests.put')
    def test_senddata_to_logstash_failure(self, mock_put):
        """Test the senddata_to_logstash function for handling failures in data sending.

        @param mock_put: The mocked requests.put method.
        @return: None
        """
        # Arrange
        data = [{'timestamp': '2024-10-03 12:34:56', 'loglevel': 'INFO', 'loggername': 'my_logger',
                 'log_message': 'This is a test log message.'}]
        mock_put.side_effect = requests.exceptions.RequestException('Connection error')

        host = 'localhost'
        port = 5044

        # Act
        response = senddata_to_logstash(data, host, port)

        # Assert
        self.assertIsNone(response)
        mock_put.assert_called_once_with(f'http://{host}:{port}', data=json.dumps(data),
                                         headers={"Content-Type": "application/json", "Accept": "application/json"})
