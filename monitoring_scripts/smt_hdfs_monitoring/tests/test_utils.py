"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import logging
import unittest
from unittest.mock import patch, MagicMock, mock_open

from unittest import mock
from utils.utils import *


class TestUtils(unittest.TestCase):

    def setUp(self):
        """
        Disable logging before each test.
        """
        logging.disable(logging.CRITICAL + 1)

    def tearDown(self):
        """
        Re-enable logging after each test.
        """
        logging.disable(logging.NOTSET)

    @mock.patch('psutil.Process')
    def test_kill_tree(self, mock_process_class):
        """
        Test the `kill_tree` function to ensure it correctly kills the specified process
        and all its child processes.
        """
        mock_parent_process = mock.Mock()
        mock_parent_process.children.return_value = [mock.Mock(), mock.Mock()]
        mock_process_class.return_value = mock_parent_process
        kill_tree(1234)
        mock_parent_process.children.assert_called_once_with(recursive=True)
        mock_parent_process.kill.assert_called_once()
        for child in mock_parent_process.children.return_value:
            child.kill.assert_called_once()

    @mock.patch('os.getppid', return_value=5678)
    def test_get_process_id(self, mock_getppid):
        """
        Test the `get_process_id` function to ensure it correctly returns the parent process ID.
        """
        result = get_process_id()
        self.assertEqual(result, 5678)

    def test_get_cur_path(self):
        """
        Test the `get_cur_path` function to ensure it returns the current directory path in a format
        consistent with the operating system.
        """
        def remove_last_folder(path):
            components = path.split('/')
            return '/'.join(components[:-1])

        if platform.system() == 'Windows':
            expected_path = os.path.dirname(__file__) + '\\'
        else:
            expected_path = str(os.path.abspath(os.getcwd())) + '/'

        result = get_cur_path()
        self.assertEqual(remove_last_folder(result), remove_last_folder(expected_path))

    def test_get_cli_arguments(self):
        """
        Test the `get_cli_arguments` function to ensure it correctly parses and returns the pipeline argument.
        """
        mock_args = argparse.Namespace(pipeline='my_pipeline')

        # Mock the argparse.parse_args() method
        with patch('argparse.ArgumentParser.parse_args', return_value=mock_args):
            result = get_cli_arguments()
            self.assertEqual(result, 'my_pipeline')

    @mock.patch('builtins.open', new_callable=mock.mock_open, read_data='test_pipeline: [host1, host2]')
    @mock.patch('yaml.safe_load', return_value={'test_pipeline': ['host1', 'host2']})
    @mock.patch('utils.utils.get_cur_path', return_value='/mock/path/')
    def test_get_yaml_config(self, mock_get_cur_path, mock_yaml_safe_load, mock_open):
        result = get_yaml_config('test_pipeline')
        self.assertEqual(result, ['host1', 'host2'])

    @patch('builtins.open', new_callable=mock_open,
           read_data='clusters:\n  SzhP1: "369W"\n  WujP: "369V"\n  JuP1: "8640"\n  CaeP: "3020"')
    def test_get_mes_plant_id(self, mock_file):
        """
       Test the get_mes_plant_id function.
       This test verifies that the get_mes_plant_id function correctly
       loads MES plant ID configurations from a mocked YAML file and
       returns the expected dictionary structure.
       """
        expected_result = {
            'clusters': {
                'SzhP1': '369W',
                'WujP': '369V',
                'JuP1': '8640',
                'CaeP': '3020',
            }
        }
        result = get_mes_plant_id()
        self.assertEqual(result, expected_result)

    @mock.patch('paramiko.SSHClient')
    def test_initialize_connection_success(self, mock_ssh_client):
        """
        Test the `initialize_connection` function to ensure it successfully establishes an SSH connection
        with the provided host, user, and password.
        """
        mock_ssh = mock.Mock()
        mock_ssh_client.return_value = mock_ssh
        mock_ssh.connect = mock.Mock()
        success, session = initialize_connection('host', 'user', 'password')
        self.assertTrue(success)
        self.assertIs(session, mock_ssh)
        mock_ssh_client.assert_called_once()
        mock_ssh.connect.assert_called_once_with('host', username='user', password='password', auth_timeout=60)

    def test_get_time_difference_from_now(self):
        """
        Test the `get_time_difference_from_now` function to ensure it calculates the time difference
        in minutes between the provided timestamp and the server date.
        """
        timestamp = '2023-10-10 10:00:00'
        server_date = '2023-10-10 10:30:00'
        result = get_time_difference_from_now(timestamp, server_date)
        assert result == 30.0

    @patch('utils.utils.requests.put')
    def test_send_data_to_logstash_success(self, mock_requests_put):
        """
        Test the `send_data_to_logstash` function to ensure data is successfully sent to Logstash
        and the correct status code is returned.
        """
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_requests_put.return_value = mock_response

        data = [{'key': 'value'}]
        host = 'si0vmc3822.de.bosch.com'
        port = 5043
        status_code = send_data_to_logstash(data, host, port)
        self.assertEqual(status_code, 200)
        mock_requests_put.assert_called_once_with(
            'http://si0vmc3822.de.bosch.com:5043',
            data='[{"key": "value"}]',
            headers={'Content-Type': 'application/json', 'Accept': 'application/json'}
        )
