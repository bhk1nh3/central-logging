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
from utils.utils import *
from modules.hdfs_monitor import HDFSMonitor

class TestHDFSMonitor(unittest.TestCase):

    @patch('paramiko.SSHClient')
    @patch('base64.b64decode')
    @patch('yaml.safe_load')
    @patch('utils.utils.get_cur_path')
    def setUp(self, mock_get_cur_path, mock_yaml_safe_load, mock_b64decode, mock_ssh_client):
        """
        Set up the test environment by mocking dependencies and disabling logging.

        @param mock_get_cur_path: Mock object for get_cur_path function.
        @param mock_yaml_safe_load: Mock object for yaml.safe_load function.
        @param mock_b64decode: Mock object for base64.b64decode function.
        @param mock_ssh_client: Mock object for paramiko.SSHClient class.
        """
        mock_b64decode.side_effect = [b'test_user', b'test_password']
        mock_get_cur_path.return_value = '/mock/path/'
        mock_yaml_safe_load.json.return_value = {
            'logstash': {'host': 'localhost', 'port': 5055},
            'pipeline1': {},
            'clusters': {'cluster1': {'host': 'clustrehost', 'ip': '127.0.0.1'}}
        }
        logging.disable(logging.CRITICAL + 1)

        # Mocking the cluster object
        self.mock_cluster = MagicMock()
        self.mock_cluster.name = 'cluster1'

        # Initialize HDFSMonitor with sample values and the mock cluster
        self.monitor = HDFSMonitor(pipeline='pipeline1', cluster=self.mock_cluster)

        # Set sample values for class variables to avoid KeyErrors
        self.monitor._logstash = {'host': 'localhost', 'port': 5055}
        self.monitor._pipe_config = {}
        self.monitor._config = {'cluster1': {'host': 'clustrehost', 'ip': '127.0.0.1'}}
        self.monitor._login_user = 'user'
        self.monitor._login_pass = 'password'
        self.monitor._path = '/mock/file/path'
        self.monitor._cluster = 'cluster1'
        mock_ssh = Mock()
        mock_ssh_client.return_value = mock_ssh
        mock_ssh.connect = Mock()
        success, session = initialize_connection('host', 'user', 'password')
        self.assertGreaterEqual(mock_ssh_client.call_count, 2)
        mock_ssh.connect.assert_called_once_with('host', username='user', password='password', auth_timeout=60)

    def tearDown(self):
        """
        Tear down the test environment and re-enable logging.
        """
        logging.disable(logging.NOTSET)

    @patch('paramiko.SSHClient')
    def test_hdfs_command_execution(self, mock_ssh_client):
        """
        Test the __hdfs_command_execution method of HDFSMonitor.

        @param mock_ssh_client: Mock object for paramiko.SSHClient class.
        """
        mock_ssh = MagicMock()
        mock_ssh_client.return_value = mock_ssh

        # Mock the exec_command method and its return values
        mock_stdout = Mock()
        mock_stderr = Mock()
        mock_stdout.read.return_value = b"file_output"
        mock_stderr.read.return_value = b""

        mock_ssh.exec_command.return_value = (None, mock_stdout, mock_stderr)

        output, err, serverdate, format_date = self.monitor._HDFSMonitor__hdfs_command_execution(
            mock_ssh, '/mock/location'
        )

        mock_ssh.exec_command.assert_called()
        self.assertIn("file_output", output)
        self.assertEqual(err, "")
        self.assertIsInstance(serverdate, str)
        self.assertIsInstance(format_date, str)
        self.assertTrue(mock_ssh.exec_command.call_count >= 2)

    @patch('paramiko.SSHClient')
    def test_get_file_size(self, mock_ssh_client):
        """
        Test the __get_file_size method of HDFSMonitor.

        @param mock_ssh_client: Mock object for paramiko.SSHClient class.
        """
        mock_ssh = MagicMock()
        mock_ssh_client.return_value = mock_ssh

        # Mock the exec_command method and its return values
        mock_stdout = MagicMock()
        mock_stderr = MagicMock()
        mock_stdout.read.return_value = b"1048576  405360750  /mock/file/path"
        mock_stderr.read.return_value = b""

        mock_ssh.exec_command.return_value = (None, mock_stdout, mock_stderr)

        file_size = self.monitor._HDFSMonitor__get_file_size(mock_ssh, '/mock/file/path')

        mock_ssh.exec_command.assert_called_once()
        self.assertEqual(file_size, 1.0)
        expected_command = "hdfs dfs -du -s /mock/file/path"
        mock_ssh.exec_command.assert_called_with(expected_command)

    @patch('paramiko.SSHClient')
    def test_get_file_count(self, mock_ssh_client):
        """
        Test the __get_file_count method of HDFSMonitor.

        @param mock_ssh_client: Mock object for paramiko.SSHClient class.
        """
        mock_ssh = MagicMock()
        mock_ssh_client.return_value = mock_ssh

        # Simulate the valid output from the exec_command
        mock_stdout = MagicMock()
        mock_stderr = MagicMock()
        mock_stdout.read.return_value = b"123 456 789 /mock/file/path"
        mock_stderr.read.return_value = b""

        mock_ssh.exec_command.return_value = (None, mock_stdout, mock_stderr)

        self.monitor._HDFSMonitor__get_file_count(mock_ssh)
        self.assertEqual(self.monitor._file_count, 456)
        expected_command = "hdfs dfs -count /mock/file/path"
        mock_ssh.exec_command.assert_called_once_with(expected_command)

    @patch('builtins.open', new_callable=mock_open, read_data="{'pipeline1|cluster1|/mock/file/path': 120}")
    @patch('yaml.safe_load')
    @patch('modules.hdfs_monitor.get_cur_path')
    def test_get_latency_specific_value(self, mock_get_cur_path, mock_yaml_load, mock_file):
        """
        Test the __get_latency method when a specific latency value is defined in the configuration file.

        @param mock_get_cur_path: Mock object for get_cur_path function.
        @param mock_yaml_load: Mock object for yaml.safe_load function.
        @param mock_file: Mock object for file handling.
        """
        mock_get_cur_path.return_value = "/mock/path/"
        mock_yaml_load.return_value = {'pipeline1|cluster1|/mock/file/path': 120}

        latency = self.monitor._HDFSMonitor__get_latency()
        self.assertEqual(latency, 120)
        mock_file.assert_called_once_with('/mock/path/config/latency_paths.yaml', 'r')
