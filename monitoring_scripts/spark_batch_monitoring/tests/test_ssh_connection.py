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

from modules.ssh_connection import SSHConnection


class TestSSHConnection(unittest.TestCase):
    """
    Unit tests for the SSHConnection class.

    Tests the functionalities related to establishing an SSH connection,
    executing commands, and managing credentials.
    """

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

    @patch('paramiko.SSHClient')
    @patch('paramiko.AutoAddPolicy')
    @patch('time.sleep', return_value=None)  # Mock time.sleep to avoid delays
    @patch.object(SSHConnection, 'initialize_credentials',
                  return_value=('decoded_user', 'decoded_pass'))  # Mocking the initialize_credentials method
    def test_initialize_success(self, mock_init_creds, mock_sleep, mock_auto_add_policy, mock_ssh_client):
        """
        Test successful SSH connection initialization.

        @param mock_init_creds: Mock for the initialize_credentials method.
        @param mock_sleep: Mock for time.sleep.
        @param mock_auto_add_policy: Mock for AutoAddPolicy.
        @param mock_ssh_client: Mock for SSHClient.
        @return: None
        """
        # Arrange
        mock_client_instance = mock_ssh_client.return_value
        mock_client_instance.connect.return_value = None  # Simulate successful connection

        ssh = SSHConnection(host='test_host', user='test_user', passwd='test_pass')

        # Act
        result = ssh.initialize()

        # Assert
        self.assertTrue(result)
        mock_client_instance.connect.assert_called_once_with('test_host', username='decoded_user',
                                                             password='decoded_pass')
        mock_init_creds.assert_called_once_with('test_user', 'test_pass')  # Ensure initialize_credentials was called

    @patch('paramiko.SSHClient')
    def test_close_connection(self, mock_ssh_client):
        """
        Test the closure of the SSH connection.

        @param mock_ssh_client: Mock for SSHClient.
        @return: None
        """
        # Arrange
        mock_client_instance = mock_ssh_client.return_value
        ssh = SSHConnection(host='test_host', user='test_user', passwd='test_pass')
        ssh.client = mock_client_instance

        # Act
        ssh.close()

        # Assert
        mock_client_instance.close.assert_called_once()

    @patch('base64.b64decode')
    def test_initialize_credentials(self, mock_b64decode):
        """
        Test the credential initialization from base64 encoded strings.

        @param mock_b64decode: Mock for base64.b64decode.
        @return: None
        """
        # Arrange
        mock_b64decode.side_effect = [b'decoded_user', b'decoded_pass']
        user, passwd = SSHConnection.initialize_credentials('encoded_user', 'encoded_pass')

        # Assert
        self.assertEqual(user, 'decoded_user')
        self.assertEqual(passwd, 'decoded_pass')

    @patch('paramiko.SSHClient')
    def test_execute_command_success(self, mock_ssh_client):
        """
        Test successful command execution on the SSH connection.

        @param mock_ssh_client: Mock for SSHClient.
        @return: None
        """
        # Arrange
        mock_client_instance = mock_ssh_client.return_value
        mock_client_instance.exec_command.return_value = (None, MagicMock(), MagicMock())
        mock_client_instance.exec_command.return_value[1].read.return_value = b'Command output'
        mock_client_instance.exec_command.return_value[2].read.return_value = b''

        ssh = SSHConnection(host='test_host', user='test_user', passwd='test_pass')
        ssh.client = mock_client_instance

        # Act
        stdout, stderr = ssh.execute_command('test_command')

        # Assert
        self.assertEqual(stdout, 'Command output')
        self.assertEqual(stderr, '')

    @patch('paramiko.SSHClient')
    def test_execute_command_no_client(self, mock_ssh_client):
        """
        Test command execution when SSH client is not connected.

        @param mock_ssh_client: Mock for SSHClient.
        @return: None
        """
        # Arrange
        ssh = SSHConnection(host='test_host', user='test_user', passwd='test_pass')

        # Act
        stdout, stderr = ssh.execute_command('test_command')

        # Assert
        self.assertEqual(stdout, False)
        self.assertEqual(stderr, "Client not connected.")

    @patch('paramiko.SSHClient')
    def test_get_merger_application_id_success(self, mock_ssh_client):
        """
        Test retrieval of the merger application ID.

        @param mock_ssh_client: Mock for SSHClient.
        @return: None
        """
        # Arrange
        mock_client_instance = mock_ssh_client.return_value
        mock_client_instance.exec_command.return_value = (None, MagicMock(), MagicMock())
        mock_client_instance.exec_command.return_value[1].read.return_value = b'app_123'
        mock_client_instance.exec_command.return_value[2].read.return_value = b''

        ssh = SSHConnection(host='test_host', user='test_user', passwd='test_pass')
        ssh.client = mock_client_instance

        # Act
        success, app_id = ssh.get_merger_application_id('test_application')

        # Assert
        self.assertTrue(success)
        self.assertEqual(app_id, 'app_123')

    @patch.object(SSHConnection, 'execute_command')
    def test_get_yarn_logs_success(self, mock_execute_command):
        """
        Test retrieval of YARN logs for a specific application.

        @param mock_execute_command: Mock for the execute_command method.
        @return: None
        """
        # Arrange
        ssh = SSHConnection(host='test_host', user='test_user', passwd='test_pass')
        app_id = 'application_1234567890123_0001'
        app_name = 'test_app'

        # Simulate successful command execution with mocked output
        mock_execute_command.return_value = (
            b'INFO: YARN Log Entry 1\nINFO: YARN Log Entry 2\n',  # stdout
            b''  # stderr (no errors)
        )

        # Act
        logs = ssh.get_yarn_logs(app_id, app_name)

        # Assert
        self.assertEqual(logs, [b'INFO: YARN Log Entry 1', b'INFO: YARN Log Entry 2'])
        mock_execute_command.assert_called_once_with(f'yarn logs -applicationId {app_id} | grep {app_name}')
