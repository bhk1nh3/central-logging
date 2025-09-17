"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import unittest
from unittest.mock import patch, Mock
import logging
from datetime import datetime, timedelta
import sys
import os

# Add parent directory to sys.path
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from modules.fetcher import ImpalaTimestampFetcher


class TestImpalaTimestampFetcher(unittest.TestCase):
    def setUp(self):
        # A mock logger for testing
        self.mock_logger = Mock(spec=logging.Logger)

        # Sample cluster info
        self.cluster_info = {
            'name': 'TestCluster',
            'host': 'test.host',
            'port': 21050,
            'databases': [
                {
                    'name': 'proc_mes_qdata',
                    'timestamp_field': 'insert_timestamp',
                    'tables': ['components_ab', 'part_results']
                },
                {
                    'name': 'proc_mws',
                    'timestamp_field': 'zeits',
                    'tables': ['mws_xml']
                }
            ]
        }

    @patch('modules.fetcher.connect')
    def test_successful_fetch(self, mock_connect):
        """Test a successful connection and data fetch."""
        # Mock Impala connection and cursor
        mock_cursor = Mock()
        mock_connect.return_value.cursor.return_value = mock_cursor

        # Mock the results for each query
        mock_cursor.fetchone.side_effect = [
            (datetime.now() - timedelta(minutes=10), datetime.now()),  # Fresh data
            (datetime.now() - timedelta(minutes=70), datetime.now()),  # Stale data
            (datetime.now() - timedelta(minutes=5), datetime.now())  # MWS data
        ]

        fetcher = ImpalaTimestampFetcher(self.cluster_info, self.mock_logger)
        records = fetcher.fetch_timestamp()

        self.assertEqual(len(records), 3)  # Two tables from proc_mes, one from proc_mws

        # Verify the first record (fresh)
        self.assertEqual(records[0]['table_name'], 'components_ab')
        self.assertIsInstance(records[0]['time_difference_minutes'], float)
        self.assertLess(records[0]['time_difference_minutes'], 60)

        # Verify the second record (stale)
        self.assertEqual(records[1]['table_name'], 'part_results')
        self.assertIsInstance(records[1]['time_difference_minutes'], float)
        self.assertGreater(records[1]['time_difference_minutes'], 60)

        # Verify the third record (MWS)
        self.assertEqual(records[2]['table_name'], 'mws_xml')
        self.assertIsInstance(records[2]['time_difference_minutes'], float)

    @patch('modules.fetcher.connect', side_effect=Exception('Connection Failed'))
    def test_connection_failure(self, mock_connect):
        """Test that a connection failure raises a caught exception."""
        fetcher = ImpalaTimestampFetcher(self.cluster_info, self.mock_logger)

        with self.assertRaisesRegex(Exception, 'Connection Failed'):
            fetcher.fetch_timestamp()

        self.mock_logger.error.assert_called_once()
        self.assertIn("Error connecting to Impala", self.mock_logger.error.call_args[0][0])

    @patch('modules.fetcher.connect')
    def test_query_failure(self, mock_connect):
        """Test that a query failure is handled correctly."""
        mock_cursor = Mock()
        mock_cursor.execute.side_effect = Exception('Query Failed')
        mock_connect.return_value.cursor.return_value = mock_cursor

        fetcher = ImpalaTimestampFetcher(self.cluster_info, self.mock_logger)

        with self.assertRaisesRegex(Exception, 'Query Failed'):
            fetcher.fetch_timestamp()

        self.mock_logger.error.assert_called_once()
        self.assertIn("Error connecting to Impala", self.mock_logger.error.call_args[0][0])

    @patch('modules.fetcher.connect')
    def test_empty_results(self, mock_connect):
        """Test behavior when a query returns no results (e.g., empty table)."""
        mock_cursor = Mock()
        mock_connect.return_value.cursor.return_value = mock_cursor
        mock_cursor.fetchone.return_value = (None, None)

        fetcher = ImpalaTimestampFetcher(self.cluster_info, self.mock_logger)
        records = fetcher.fetch_timestamp()

        self.assertEqual(len(records), 3)
        self.assertIsNone(records[0]['time_difference_minutes'])
        self.mock_logger.info.assert_called()


if __name__ == '__main__':
    unittest.main()