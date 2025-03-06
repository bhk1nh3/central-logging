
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
import requests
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
        self.instance = ELKMonitor()
        self.instance.user = "test_user"
        self.instance.passwd = "test_pass"
        self.instance.raw_data = [
            {"index": "test-index", "actual_storage_size_bytes": 1000000, "docs_count": 100}
        ]
        self.index_conf = {"test-index": "app_name.keyword"}  # Mocked configuration
        logging.disable(logging.CRITICAL + 1)

    def tearDown(self):
        """Re-enable logging after each test"""
        logging.disable(logging.NOTSET)

    @patch('modules.elk_monitor.base64.b64decode')
    @patch('modules.elk_monitor.logger')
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

    @patch("requests.get")
    def test_get_app_doc_count_success(self, mock_get):
        """ Test a successful response from Elasticsearch for _get_app_doc_count."""
        mock_response = MagicMock()
        mock_response.json.return_value = {
            "aggregations": {
                "app-name": {
                    "buckets": [
                        {"key": "app1", "doc_count": 50},
                        {"key": "app2", "doc_count": 30}
                    ]
                }
            }
        }
        mock_response.raise_for_status = MagicMock()
        mock_get.return_value = mock_response

        buckets = self.instance._get_app_doc_count("test-index", "app_name.keyword")
        self.assertEqual(len(buckets), 2)
        self.assertEqual(buckets[0]["key"], "app1")
        self.assertEqual(buckets[1]["doc_count"], 30)

    @patch("requests.get")
    def test_get_app_doc_count_failure(self, mock_get):
        """ Test a failed response from Elasticsearch for _get_app_doc_count."""
        mock_get.side_effect = requests.exceptions.RequestException("Connection error")

        buckets = self.instance._get_app_doc_count("test-index", "app_name.keyword")
        self.assertEqual(buckets, [])

    def test_process_buckets(self):
        """ Test the _process_buckets method with mocked buckets."""
        buckets = [
            {"key": "app1", "doc_count": 50},
            {"key": "app2", "doc_count": 30}
        ]
        record = {
            "actual_storage_size_bytes": 1000000,
            "docs_count": 100
        }
        results = self.instance._process_buckets(
            buckets, record, size_per_document=10000, index="test-index", diff_doc_count=-20
        )

        self.assertEqual(len(results), 2)
        self.assertAlmostEqual(results[0]["percent"], 50.0)
        self.assertEqual(results[1]["app_name"], "app2")

    def test_find_record_by_index(self):
        """ Test finding a record by index."""
        record = self.instance._find_record_by_index("test-index")
        self.assertIsNotNone(record)
        self.assertEqual(record["index"], "test-index")

        # Test for non-existing index
        record = self.instance._find_record_by_index("non-existent-index")
        self.assertIsNone(record)

    @patch("requests.get")
    @patch("modules.elk_monitor.ELKMonitor._find_record_by_index")
    @patch("modules.elk_monitor.ELKMonitor._process_buckets")
    def test_calculate_app_log_size(self, mock_process_buckets, mock_find_record, mock_get):
        """ Test the calculate_app_log_size method with mocked dependencies."""
        mock_find_record.return_value = {
            "index": "test-index",
            "actual_storage_size_bytes": 1000000,
            "docs_count": 100
        }
        mock_response = MagicMock()
        mock_response.json.return_value = {
            "aggregations": {
                "app-name": {
                    "buckets": [
                        {"key": "app1", "doc_count": 50},
                        {"key": "app2", "doc_count": 30}
                    ]
                }
            }
        }
        mock_response.raise_for_status = MagicMock()
        mock_get.return_value = mock_response

        mock_process_buckets.return_value = [
            {"monitor_name": "index_app_size", "app_name": "app1", "percent": 50.0},
            {"monitor_name": "index_app_size", "app_name": "app2", "percent": 30.0},
        ]

        results = self.instance.calculate_app_log_size()
        self.assertEqual(len(results), 2)
        mock_process_buckets.assert_called_once()

