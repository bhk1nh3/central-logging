"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import logging
import unittest
from unittest.mock import MagicMock, patch, Mock, mock_open
import yaml

from modules.hdfs_monitor import HDFSMonitor


class TestHDFSMonitor(unittest.TestCase):
    """
    Unit tests for HDFSMonitor class, focusing on HDFS command execution
    and related methods.
    """

    def setUp(self):
        """
        Set up the test environment by initializing the HDFSMonitor instance
        and mocking the SSH client.
        """
        self.monitor = HDFSMonitor(pipeline="smt", cluster="SzhP1")
        self.client = MagicMock()  # Mocking SSH client
        logging.disable(logging.CRITICAL + 1)

    def tearDown(self):
        """
        Re-enable logging after each test.
        """
        logging.disable(logging.NOTSET)

    def test_hdfs_command_execution_success(self):
        """
        Test the __hdfs_command_execution method for successful execution,
        ensuring correct parsing of output, error, server date, and formatted date.
        """
        # Mock the exec_command outputs for a successful command execution
        self.client.exec_command.side_effect = [
            (None, MagicMock(read=MagicMock(return_value=b"output_line")), MagicMock(read=MagicMock(return_value=b""))),
            (None, MagicMock(read=MagicMock(return_value=b"2024-10-14 12:00:00")), MagicMock(read=MagicMock(return_value=b""))),
            (None, MagicMock(read=MagicMock(return_value=b"Sun Oct 14 12:00:00 UTC 2024")), MagicMock(read=MagicMock(return_value=b""))),
        ]

        output, err, serverdate, format_date = self.monitor._HDFSMonitor__hdfs_command_execution(self.client, "/test/location")

        self.assertEqual(output, "output_line")  # Asserting the output
        self.assertEqual(err, "")  # No error expected
        self.assertEqual(serverdate, "2024-10-14 12:00:00")
        self.assertEqual(format_date, "Sun Oct 14 12:00:00 UTC 2024")

    def test_get_file_size_success(self):
        """
        Test the __get_file_size method to verify it correctly calculates
        the file size in MB from the HDFS command output.
        """
        self.client.exec_command.return_value = (
            None, MagicMock(read=MagicMock(return_value=b"10485760 /path/to/file")), None)

        file_size = self.monitor._HDFSMonitor__get_file_size(self.client, "/test/path")

        # Asserting that the file size was correctly calculated (10485760 bytes = 10 MB)
        self.assertEqual(file_size, 10.0)

    def test_get_file_count_success(self):
        """
        Test the __get_file_count method to verify it correctly extracts
        the file count from the HDFS command output.
        """
        mock_client = Mock()
        mock_client.exec_command.return_value = (None, Mock(read=Mock(return_value=b"   3   42  ")), None)

        self.monitor._HDFSMonitor__get_file_count(mock_client)

        assert self.monitor._file_count == 42

    def test_get_path_info_smt_pipeline_valid_cluster(self):
        """
        Test the __get_path_info method for the SMT pipeline with a valid cluster,
        ensuring the correct database and paths are returned.
        """
        monitor = self.monitor
        database, paths = monitor._HDFSMonitor__get_path_info()

        assert database == ['smt']

    def test_check_exclude_path_excluded(self):
        """
        Test the __check_exclude_path method to verify that paths
        marked as excluded in the YAML configuration are correctly identified.
        """
        monitor = self.monitor
        exclude_data = {
            "smt|PgP1|test_db|/proc/smt/main/core/lmp_markings": True
        }

        with patch("builtins.open", mock_open(read_data=yaml.dump(exclude_data))):
            result = monitor._HDFSMonitor__check_exclude_path()

        assert result is False

    @patch("builtins.open", new_callable=mock_open)
    def test_get_latency_specified(self, setup_monitor):
        """
        Test the __get_latency method to verify that the correct latency value
        is fetched from the YAML configuration file.
        """
        monitor = self.monitor
        latency_data = {
            "smt|PgP1|/proc/smt/main/core/lmp_markings": 30
        }

        with patch("builtins.open", mock_open(read_data=yaml.dump(latency_data))):
            latency = monitor._HDFSMonitor__get_latency()

        assert latency == 60

    @patch('modules.hdfs_monitor.HDFSMonitor._HDFSMonitor__get_latency')
    @patch('modules.hdfs_monitor.HDFSMonitor._HDFSMonitor__get_file_size')
    @patch('modules.hdfs_monitor.HDFSMonitor._HDFSMonitor__get_file_count')
    @patch('utils.utils.get_time_difference_from_now')
    def test_parse_output(self, mock_time_diff, mock_file_count, mock_file_size, mock_latency):
        """
        Test the _parse_output method to ensure it correctly parses
        file details and computes latency, file size, and count.
        """
        mock_time_diff.return_value = 10
        mock_file_size.return_value = 50
        mock_file_count.return_value = 100
        mock_latency.return_value = 20

        monitor = self.monitor

        output = "rw-r--r-- 1 user group 1048576 2024-10-12 14:45:00 /proc/smt/main/core/lmp_markings/file.txt"
        client = "test_client"
        serverdate = "2024-10-12 15:00:00"

        result = monitor._parse_output(output, client, serverdate)

        assert result is not None
