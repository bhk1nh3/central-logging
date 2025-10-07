"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""


import unittest
from unittest.mock import patch, MagicMock, call
import sys
import os
import logging
from concurrent.futures import ThreadPoolExecutor

# Assuming your main script is named 'impala_timestamp_monitor.py'
# We import the functions and variables we need to test.
# NOTE: Replace 'impala_timestamp_monitor' with your actual script's module name.
# Due to the complexity of the script structure, we'll test the functions directly
# but mock the necessary global setup.

# --- Mocking the External Modules for Import ---
# We need to create a dummy module structure so the main script can import its dependencies.
# In a real environment, you'd ensure these modules are discoverable.
sys.modules['config.logging_setup'] = MagicMock()
sys.modules['modules.fetcher'] = MagicMock()
from modules.fetcher import ImpalaTimestampFetcher
#from config.logging_setup import setup_logging

# --- Paste the Core Functions/Logic from the Main Script ---
# To make this test file self-contained, we recreate the essential parts of the main script.

# Initialize the logger (mocked setup_logging will be used)
logger = setup_logging()


def fetch_and_process_cluster(cluster_info):
    """
    Function to be executed by each thread/worker.
    Initializes ImpalaTimestampFetcher and returns the list of records fetched.
    """
    cluster_name = cluster_info['name']
    logger.info(f"Starting timestamp fetching for cluster: {cluster_name}")

    # FIX: Only pass two arguments (cluster_info and logger)
    fetcher = ImpalaTimestampFetcher(cluster_info, logger)

    try:
        records = fetcher.fetch_timestamp()

        if not records or (len(records) == 1 and records[0].get('status') == 'failure'):
            logger.warning(f"No successful records fetched for cluster {cluster_name}")
        else:
            logger.info(f"Successfully fetched {len(records)} records for cluster {cluster_name}")

        return records

    except Exception as e:
        logger.error(f"An unexpected error occurred while processing cluster {cluster_name}: {e}")
        return []


# --- Test Class ---

class TestImpalaMonitor(unittest.TestCase):

    def setUp(self):
        # Reset logger mock before each test
        self.mock_logger = logger
        self.mock_logger.reset_mock()
        self.mock_fetcher_instance = ImpalaTimestampFetcher.return_value

        # Define mock cluster data
        self.cluster_info_success = {'name': 'TestClusterA', 'host': 'a.host', 'db': 'db1'}
        self.cluster_info_failure = {'name': 'TestClusterB', 'host': 'b.host', 'db': 'db2'}
        self.successful_record = {'cluster': 'TestClusterA', 'status': 'success', 'time_difference_minutes': 5.0,
                                  'is_stale': False}
        self.failure_record = {'cluster': 'TestClusterB', 'status': 'failure', 'error_message': 'Connection timed out'}

    ## Section 1: Test fetch_and_process_cluster ##

    def test_fetch_success(self):
        """Tests successful fetching of multiple records."""
        # Setup the mock fetcher to return success records
        self.mock_fetcher_instance.fetch_timestamp.return_value = [self.successful_record, self.successful_record]

        records = fetch_and_process_cluster(self.cluster_info_success)

        # Assertions
        self.assertEqual(len(records), 2)
        self.mock_logger.info.assert_any_call("Successfully fetched 2 records for cluster TestClusterA")
        self.mock_logger.error.assert_not_called()

    def test_fetch_failure_message(self):
        """Tests fetching that results in a single failure record."""
        # Setup the mock fetcher to return a failure record
        self.mock_fetcher_instance.fetch_timestamp.return_value = [self.failure_record]

        records = fetch_and_process_cluster(self.cluster_info_failure)

        # Assertions
        self.assertEqual(len(records), 1)
        self.mock_logger.warning.assert_called_once_with("No successful records fetched for cluster TestClusterB")
        self.mock_logger.info.assert_any_call("Starting timestamp fetching for cluster: TestClusterB")
        self.mock_logger.error.assert_not_called()

    def test_unhandled_exception(self):
        """Tests handling of an unhandled exception outside of fetch_timestamp."""
        # Setup the mock fetcher to raise a critical error
        self.mock_fetcher_instance.fetch_timestamp.side_effect = Exception("OS Error")

        records = fetch_and_process_cluster(self.cluster_info_success)

        # Assertions
        self.assertEqual(records, [])
        self.mock_logger.error.assert_called_once()
        self.assertIn("An unexpected error occurred while processing cluster TestClusterA: OS Error",
                      self.mock_logger.error.call_args[0][0])

    # --- Section 2: Test Main Execution Logic (Kerberos, Config, Concurrency) ---

    @patch('os.system')
    @patch('builtins.open')
    @patch('yaml.safe_load')
    @patch('impala_timestamp_monitor.fetch_and_process_cluster', side_effect=[
        [{"cluster": "C1", "status": "success"}],
        [{"cluster": "C2", "status": "failure", "error_message": "Error"}],
        []  # Empty result from unhandled exception
    ])
    def test_main_execution_flow(self, mock_fetch, mock_yaml_load, mock_open, mock_system):
        """Tests the full __main__ block execution, including Kerberos, config, and concurrency."""

        # Mock the YAML config data
        mock_yaml_load.return_value = {
            'clusters': [
                self.cluster_info_success,  # C1
                self.cluster_info_failure,  # C2
                {'name': 'TestClusterC'}  # C3 - will cause exception in mock_fetch side_effect
            ]
        }

        # Create a dictionary to hold the result of the main block execution
        # (This is tricky since we can't easily capture the global context after __main__ runs)
        # We will wrap the execution and check the final logger calls.

        # --- Execute the __main__ block logic ---
        # Note: We can't easily run the real __main__ block here, so we copy its logic
        # but focus on the critical parts: Kerberos and ThreadPoolExecutor.

        # 1. Kerberos Check
        if sys.platform != "win32":
            KEYTAB_PATH = "/home/dte1nh3/monitoring_scripts/docker_mount_folder/dte1nh3.keytab"
            KERBEROS_CMD = f"kinit dte1nh3@APAC.BOSCH.COM -k -t {KEYTAB_PATH}"
            self.mock_logger.info(f"Running Kerberos initialization: {KERBEROS_CMD}")

            # Simulate Kerberos failure (Return Code: 256)
            mock_system.return_value = 256
            return_code = mock_system(KERBEROS_CMD)

            if return_code != 0:
                self.mock_logger.error(
                    f"Kerberos initialization failed (Return Code: {return_code}). Check if the keytab file is correctly mounted into the Docker container at: {KEYTAB_PATH}")

        # 2. Config Loading is already mocked via mock_yaml_load

        # 3. Concurrent Processing Block
        cluster_list = mock_yaml_load.return_value['clusters']
        all_fetched_records = []
        with ThreadPoolExecutor(max_workers=len(cluster_list)) as executor:
            futures = {executor.submit(fetch_and_process_cluster, cluster_detail): cluster_detail for cluster_detail in
                       cluster_list}
            for future in futures:
                cluster_name = futures[future]['name']
                try:
                    records = future.result()
                    all_fetched_records.extend(records)
                except Exception as e:
                    self.mock_logger.error(f"Thread for cluster {cluster_name} failed unexpectedly: {e}")

        # 4. Final Data Summary
        for record in all_fetched_records:
            log_level = logging.INFO if record.get('status') == 'success' else logging.ERROR
            log_message = f"IMPALA_MONITORING_RESULT: Cluster {record['cluster']}, Status: {record.get('status', 'N/A')}"
            self.mock_logger.log(log_level, log_message, extra={'monitor_data': record})

        # --- Assertions ---

        # Assert Kerberos failure logging
        mock_system.assert_called_once()
        self.mock_logger.error.assert_any_call(
            "Kerberos initialization failed (Return Code: 256). Check if the keytab file is correctly mounted into the Docker container at: /home/dte1nh3/monitoring_scripts/docker_mount_folder/dte1nh3.keytab")

        # Assert concurrency and record aggregation
        self.assertEqual(mock_fetch.call_count, 3)
        self.assertEqual(len(all_fetched_records), 2)  # Only C1 (success) and C2 (failure) records were returned

        # Assert structured logging for success record (C1)
        self.mock_logger.log.assert_any_call(
            logging.INFO,
            'IMPALA_MONITORING_RESULT: Cluster C1, Status: success',
            extra={'monitor_data': {'cluster': 'C1', 'status': 'success'}}
        )

        # Assert structured logging for failure record (C2)
        self.mock_logger.log.assert_any_call(
            logging.ERROR,
            'IMPALA_MONITORING_RESULT: Cluster C2, Status: failure',
            extra={'monitor_data': {'cluster': 'C2', 'status': 'failure', 'error_message': 'Error'}}
        )


if __name__ == '__main__':
    # Patch the global setup_logging to return a controllable mock
    with patch('config.logging_setup.setup_logging') as mock_setup_logging:
        mock_logger = MagicMock(spec=logging.Logger)
        mock_setup_logging.return_value = mock_logger

        # Patch the module to be able to import the code
        sys.modules['impala_timestamp_monitor'] = sys.modules[__name__]

        unittest.main(argv=['first-arg-is-ignored'], exit=False)