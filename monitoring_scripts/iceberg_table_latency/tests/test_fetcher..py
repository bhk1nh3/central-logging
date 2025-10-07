"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""


import unittest
from unittest.mock import patch, MagicMock, call
from datetime import datetime, timedelta
import logging
import sys

# --- Mocking external dependencies for the provided script ---
# We mock the necessary imports before the test class definition.
# This prevents errors when importing the target class if imports fail.

# Mock the impala.dbapi module
sys.modules['impala.dbapi'] = MagicMock()
from impala.dbapi import connect


# Mock the datetime import if it were from an external file, but here it's built-in.

# --- Paste the ImpalaTimestampFetcher Class Here ---
# (In a real project, you would import this class from its module)

# Start of the provided code block
class ImpalaTimestampFetcher:
    """
    Handles fetching the max timestamp from Impala tables.
    """

    def __init__(self, cluster_info, logger):
        self.cluster_info = cluster_info
        self.logger = logger
        # self.send_to_logstash_func = send_to_logstash_func # Function to send logs

    def fetch_timestamp(self):
        """
        Connects to Impala and fetches timestamps for all tables.
        """
        all_records = []
        try:
            self.logger.info("Attempting to connect to Impala...")
            conn = connect(
                host=self.cluster_info['host'],
                port=self.cluster_info['port'],
                auth_mechanism='GSSAPI',
                kerberos_service_name='impala',
                use_ssl=True
            )
            self.logger.info("Connection to Impala successful.")
            cursor = conn.cursor()

            for db_info in self.cluster_info['databases']:
                database_name = db_info['name']
                timestamp_field = db_info['timestamp_field']

                if database_name == 'proc_mws':
                    query_template = f"SELECT max(cast({timestamp_field} as timestamp)), now() FROM {{database}}.{{table}}"
                else:
                    query_template = f"SELECT max({timestamp_field}), now() FROM {{database}}.{{table}}"

                for table_name in db_info['tables']:
                    formatted_query = query_template.format(database=database_name, table=table_name)

                    try:
                        # Add REFRESH to ensure the Impala cache is updated.
                        refresh_query = f"REFRESH {database_name}.{table_name}"
                        self.logger.info(f"Refreshing table {database_name}.{table_name}...")
                        cursor.execute(refresh_query)

                        self.logger.info(f"Executing query for {database_name}.{table_name}...")
                        cursor.execute(formatted_query)
                        result = cursor.fetchone()

                        invalidate_query = f"INVALIDATE METADATA {database_name}.{table_name}"
                        self.logger.info(f"Invalidating metadata for {database_name}.{table_name}...")
                        cursor.execute(invalidate_query)

                        self.logger.info(f"Executing query for {database_name}.{table_name}...")
                        cursor.execute(formatted_query)
                        result = cursor.fetchone()

                        max_timestamp = result[0] if result and result[0] else None
                        current_timestamp = result[1] if result and result[1] else None

                        time_diff_minutes = None
                        is_stale = False
                        if isinstance(max_timestamp, datetime) and isinstance(current_timestamp, datetime):
                            time_difference = current_timestamp - max_timestamp
                            time_diff_minutes = time_difference.total_seconds() / 60
                            is_stale = time_diff_minutes > 60

                        record = {
                            'cluster': self.cluster_info['name'],
                            'database': database_name,
                            'table_name': table_name,
                            'max_timestamp': max_timestamp.isoformat() if max_timestamp else None,
                            'current_timestamp': current_timestamp.isoformat() if current_timestamp else None,
                            'time_difference_minutes': time_diff_minutes,
                            'is_stale': is_stale,  # Boolean for alert
                            'status': 'success'
                        }
                        self.logger.info(
                            f"Successfully fetched timestamp for {database_name}.{table_name}. Max TS: {max_timestamp}, Now: {current_timestamp}")

                    except Exception as e:
                        error_message = f"Query failed for {database_name}.{table_name}: {e}"
                        self.logger.error(error_message)

                        record = {
                            'cluster': self.cluster_info['name'],
                            'database': database_name,
                            'table_name': table_name,
                            'status': 'failure',
                            'error_message': error_message
                        }
                    finally:
                        all_records.append(record)

            cursor.close()
            conn.close()
            return all_records

        except Exception as e:
            error_message = f"Error connecting to Impala for cluster {self.cluster_info['name']}: {e}"
            self.logger.error(error_message)

            error_record = {
                'cluster': self.cluster_info['name'],
                'status': 'failure',
                'error_message': error_message
            }
            # self.send_to_logstash_func(self.logger, [error_record])
            return [error_record]


# End of the provided code block

# --- Test Cases ---

@patch('impala.dbapi.connect')
class TestImpalaTimestampFetcher(unittest.TestCase):

    def setUp(self):
        # Cluster info setup
        self.cluster_name = 'TestCluster'
        self.mock_logger = MagicMock(spec=logging.Logger)

        # Define mock timestamps
        self.current_ts = datetime.now()
        self.fresh_ts = self.current_ts - timedelta(minutes=10)  # Fresh data (diff < 60 min)
        self.stale_ts = self.current_ts - timedelta(minutes=90)  # Stale data (diff > 60 min)

        self.cluster_info = {
            'name': self.cluster_name,
            'host': 'testhost',
            'port': 21050,
            'databases': [
                {
                    'name': 'db_normal',
                    'timestamp_field': 'ts_field',
                    'tables': ['tbl_fresh', 'tbl_stale']
                },
                {
                    'name': 'proc_mws',
                    'timestamp_field': 'proc_ts_field',
                    'tables': ['tbl_proc']
                }
            ]
        }

    # Helper method to configure the mock cursor fetchone side_effect
    def setup_cursor_results(self, mock_cursor, results_list):
        """Sets up mock_cursor.fetchone() to cycle through the results_list."""
        mock_cursor.fetchone.side_effect = results_list + [None]  # Add None at the end

    # ----------------------------------------------------------------------
    # Test Case 1: Successful Data Fetch (Fresh and Stale)
    # ----------------------------------------------------------------------
    def test_successful_fetch_and_staleness_check(self, mock_connect):
        """Tests successful connection, query execution, and correct stale detection."""

        # 1. Setup Mock Cursor
        mock_conn = mock_connect.return_value
        mock_cursor = mock_conn.cursor.return_value

        # Results sequence for fetchone() calls (executed twice per table)
        # Tbl_fresh (1st query, 2nd query) -> Tbl_stale (1st query, 2nd query) -> Tbl_proc (1st query, 2nd query)
        results = [
            (self.fresh_ts, self.current_ts),  # tbl_fresh, 1st query
            (self.fresh_ts, self.current_ts),  # tbl_fresh, 2nd query (Actual result)
            (self.stale_ts, self.current_ts),  # tbl_stale, 1st query
            (self.stale_ts, self.current_ts),  # tbl_stale, 2nd query (Actual result)
            (self.fresh_ts, self.current_ts),  # tbl_proc, 1st query
            (self.fresh_ts, self.current_ts)  # tbl_proc, 2nd query (Actual result)
        ]
        self.setup_cursor_results(mock_cursor, results)

        # 2. Execute
        fetcher = ImpalaTimestampFetcher(self.cluster_info, self.mock_logger)
        records = fetcher.fetch_timestamp()

        # 3. Assertions
        self.assertEqual(len(records), 3)
        self.mock_logger.info.assert_called()
        self.mock_logger.error.assert_not_called()

        # Check Fresh Record
        fresh_record = records[0]
        self.assertEqual(fresh_record['table_name'], 'tbl_fresh')
        self.assertLess(fresh_record['time_difference_minutes'], 60)
        self.assertFalse(fresh_record['is_stale'])
        self.assertEqual(fresh_record['status'], 'success')

        # Check Stale Record
        stale_record = records[1]
        self.assertEqual(stale_record['table_name'], 'tbl_stale')
        self.assertGreater(stale_record['time_difference_minutes'], 60)
        self.assertTrue(stale_record['is_stale'])
        self.assertEqual(stale_record['status'], 'success')

        # Check Proc MWS Query Template (Should use CAST)
        proc_ts_field = self.cluster_info['databases'][1]['timestamp_field']
        mock_cursor.execute.assert_any_call(
            f"SELECT max(cast({proc_ts_field} as timestamp)), now() FROM proc_mws.tbl_proc"
        )

        # Check Normal DB Query Template (Should NOT use CAST)
        normal_ts_field = self.cluster_info['databases'][0]['timestamp_field']
        mock_cursor.execute.assert_any_call(
            f"SELECT max({normal_ts_field}), now() FROM db_normal.tbl_fresh"
        )

    # ----------------------------------------------------------------------
    # Test Case 2: Connection Failure
    # ----------------------------------------------------------------------
    def test_connection_failure(self, mock_connect):
        """Tests handling a failure during initial Impala connection."""

        # Setup mock to raise exception on connect()
        mock_connect.side_effect = Exception("Impala connection refused")

        # Execute
        fetcher = ImpalaTimestampFetcher(self.cluster_info, self.mock_logger)
        records = fetcher.fetch_timestamp()

        # Assertions
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]['status'], 'failure')
        self.assertIn('Error connecting to Impala', records[0]['error_message'])
        self.mock_logger.error.assert_called_once()
        self.mock_logger.info.assert_any_call("Attempting to connect to Impala...")

    # ----------------------------------------------------------------------
    # Test Case 3: Query Execution Failure (Inside Loop)
    # ----------------------------------------------------------------------
    def test_query_failure_inside_loop(self, mock_connect):
        """Tests handling a query failure for one table while others succeed."""

        mock_conn = mock_connect.return_value
        mock_cursor = mock_conn.cursor.return_value

        # Set the mock_cursor.execute side effect to raise an error
        # when called for the 4th time (the second query for tbl_stale).

        # Sequence of execute calls: Refresh, Query, Invalidate, Query (4 per table)
        execute_calls = [
            # Tbl_fresh: Refresh, Query, Invalidate, Query (SUCCESS)
            None, None, None, None,
            # Tbl_stale: Refresh (SUCCESS), Query (FAIL) -> Error will be raised here
            None, Exception("Table not found"),
            # Since the error is raised on the 6th call, the last two tables won't be executed.
        ]
        mock_cursor.execute.side_effect = execute_calls

        # Ensure fetchone() returns success for the first table
        results = [
            (self.fresh_ts, self.current_ts),
            (self.fresh_ts, self.current_ts),
        ]
        self.setup_cursor_results(mock_cursor, results)

        # Execute
        fetcher = ImpalaTimestampFetcher(self.cluster_info, self.mock_logger)
        records = fetcher.fetch_timestamp()

        # Assertions
        # Expect 2 records: Tbl_fresh (Success) and Tbl_stale (Failure)
        self.assertEqual(len(records), 2)

        # Check Success Record (Tbl_fresh)
        self.assertEqual(records[0]['table_name'], 'tbl_fresh')
        self.assertEqual(records[0]['status'], 'success')

        # Check Failure Record (Tbl_stale)
        self.assertEqual(records[1]['table_name'], 'tbl_stale')
        self.assertEqual(records[1]['status'], 'failure')
        self.assertIn('Table not found', records[1]['error_message'])

        self.mock_logger.error.assert_called_once()

    # ----------------------------------------------------------------------
    # Test Case 4: Null Timestamp Handling
    # ----------------------------------------------------------------------
    def test_null_timestamp_handling(self, mock_connect):
        """Tests correct handling when max_timestamp is NULL (e.g., empty table)."""

        mock_conn = mock_connect.return_value
        mock_cursor = mock_conn.cursor.return_value

        # Result tuple: (max_timestamp=None, current_timestamp=datetime.now())
        results = [
            (None, self.current_ts),  # 1st query
            (None, self.current_ts)  # 2nd query (Actual result)
        ]
        self.setup_cursor_results(mock_cursor, results)

        # Temporarily use only one table for simple result checking
        cluster_info_null = {
            'name': 'NullCluster',
            'host': 'testhost',
            'port': 21050,
            'databases': [
                {'name': 'db_test', 'timestamp_field': 'ts', 'tables': ['tbl_null']}
            ]
        }

        # Execute
        fetcher = ImpalaTimestampFetcher(cluster_info_null, self.mock_logger)
        records = fetcher.fetch_timestamp()

        # Assertions
        self.assertEqual(len(records), 1)
        record = records[0]
        self.assertEqual(record['max_timestamp'], None)
        self.assertEqual(record['time_difference_minutes'], None)
        self.assertFalse(record['is_stale'])  # is_stale should be False if time_diff is None
        self.assertEqual(record['status'], 'success')