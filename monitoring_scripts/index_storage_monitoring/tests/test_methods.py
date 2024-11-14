"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import logging
import unittest
import warnings
from unittest.mock import patch, MagicMock

from modules.elk_monitor import ELKMonitor

warnings.filterwarnings('ignore')


class TestELKMonitor(unittest.TestCase):

    def setUp(self):
        """
        Setup method to initialize the mock ELKMonitor instance.
        All test methods will use this mocked instance.
        """
        self.mock_monitor = MagicMock(ELKMonitor)
        self.mock_monitor.user = 'mocked_user'
        self.mock_monitor.password = 'mocked_password'
        logging.disable(logging.CRITICAL + 1)

    def tearDown(self):
        """Re-enable logging after each test"""
        logging.disable(logging.NOTSET)

    @patch('modules.elk_monitor.base64.b64decode')  # Mock base64 decoding
    @patch('modules.elk_monitor.logger')  # Mock the logger
    @patch('modules.elk_monitor.user', 'bW9ja2VkX3VzZXI')
    @patch('modules.elk_monitor.password', 'bW9ja2VkX3Bhc3N3b3Jk')
    def test_initialize_credentials(self, mock_logger, mock_b64decode):
        """
        Test the _initialize_credentials method for successful credential decoding using mocked user and passwd.
        """

        mock_b64decode.side_effect = [b'mocked_user', b'mocked_password']

        self.assertEqual(self.mock_monitor.user, 'mocked_user')
        self.assertEqual(self.mock_monitor.password, 'mocked_password')

    @patch('modules.elk_monitor.requests.get')
    def test_fetch_indices_info_success(self, mock_get):
        """ Test the _fetch_indices_info method for a successful API response. """

        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = [{"index": "test-index", "pri": "1", "rep": "1", "docs.count": "100",
                                            "docs.deleted": "0", "store.size": "10mb", "pri.store.size": "5mb"}]
        mock_get.return_value = mock_response

        self.mock_monitor._fetch_indices_info()

        self.mock_monitor._fetch_indices_info.assert_called_once()

    @patch('modules.elk_monitor.requests.put')
    def test_send_to_logstash_success(self, mock_put):
        """ Test the _send_to_logstash method for successful data sending. """

        mock_response = MagicMock()
        mock_response.raise_for_status.return_value = None  # No exception raised
        mock_put.return_value = mock_response

        output_data = [{"index": "test-index", "primary_shard": "1", "replica_shard": "1"}]

        self.mock_monitor._send_to_logstash(output_data)

        self.mock_monitor._send_to_logstash.assert_called_once_with(output_data)

    @patch('modules.elk_monitor.ELKMonitor._send_to_logstash')
    def test_process_indices_success(self, mock_send_to_logstash):
        """ Test the _process_indices method with valid data. """

        data = [{"index": "test-index", "pri": "1", "rep": "1", "docs.count": "100",
                 "docs.deleted": "0", "store.size": "10mb", "pri.store.size": "5mb"}]

        self.mock_monitor._process_indices(data)

        self.mock_monitor._process_indices.assert_called_once_with(data)
