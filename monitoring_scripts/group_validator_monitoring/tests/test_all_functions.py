"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import base64
import json
import logging
import sys
import unittest
from unittest.mock import patch, MagicMock

from config.config import *
from modules.group_validator_monitor import GroupValidatorMonitor

mock_docker_mount = MagicMock()
sys.modules["docker_mount_folder"] = mock_docker_mount
sys.modules["docker_mount_folder.elasticserach_cred"] = mock_docker_mount


class TestGroupValidatorMonitor(unittest.TestCase):
    """
    Unit tests for the GroupValidatorMonitor class.
    """

    @patch('base64.b64decode')
    @patch.object(GroupValidatorMonitor, '_load_credentials')
    @patch.object(GroupValidatorMonitor, '_decode_credentials')
    @patch.object(GroupValidatorMonitor, '_fetch_applications')
    @patch.object(GroupValidatorMonitor, '_send_to_logstash')
    def setUp(self, mock_send_to_logstash, mock_fetch_applications, mock_decode_credentials,
              mock_load_credentials, mock_b64decode):
        """
        Set up test fixtures for GroupValidatorMonitor with mocked methods and credentials.

        @param mock_send_to_logstash: Mock object for the _send_to_logstash method.
        @param mock_fetch_applications: Mock object for the _fetch_applications method.
        @param mock_decode_credentials: Mock object for the _decode_credentials method.
        @param mock_load_credentials: Mock object for the _load_credentials method.
        @param mock_b64decode: Mock object for base64.b64decode.
        """
        # Mock decoded credentials
        mock_b64decode.side_effect = [b'test_user', b'test_password']
        logging.disable(logging.CRITICAL + 1)
        # Cluster information for initialization
        self.cluster_info = {
            "cluster": "test_cluster",
            "host": "test_host",
            "cluster_name": "test_cluster_name",
            "time_zone": "UTC"
        }

        # Initialize the monitor
        self.monitor = GroupValidatorMonitor(self.cluster_info)
        self.monitor._cred = {
            'user': base64.b64encode(b'test_user').decode('utf-8'),
            'password': base64.b64encode(b'test_password').decode('utf-8')
        }

        self.monitor.final_data_list = []
        # Assertions for initialization behavior
        mock_load_credentials.assert_called_once()
        mock_decode_credentials.assert_called_once()
        mock_fetch_applications.assert_called_once()
        mock_send_to_logstash.assert_called_once()

    def tearDown(self):
        """Re-enable logging after each test."""
        logging.disable(logging.NOTSET)

    @patch('yaml.safe_load')
    def test_load_credentials(self, mock_yaml):
        """
        Test that credentials are loaded and decoded correctly.

        @param mock_yaml: Mock for YAML file loader.
        """
        mock_yaml.return_value = {
            'credentials': {
                'user': base64.b64encode(b'test_user').decode('utf-8'),
                'password': base64.b64encode(b'test_password').decode('utf-8')
            }
        }
        self.monitor._load_credentials()
        self.assertGreaterEqual(mock_yaml.call_count, 1)
        self.assertEqual(self.monitor._cred['user'], 'dGVzdF91c2Vy')
        self.assertEqual(self.monitor._cred['password'], 'dGVzdF9wYXNzd29yZA==')

    @patch('base64.b64decode')
    def test_decode_credentials(self, mock_b64decode):
        """
        Test that credentials are decoded from base64 encoding.

        @param mock_b64decode: Mock for base64 decoding.
        """
        mock_b64decode.side_effect = [b'test_user', b'test_password']
        self.monitor._decode_credentials()
        self.monitor._cred = {
            'user': base64.b64encode(b'test_user').decode('utf-8'),
            'password': base64.b64encode(b'test_password').decode('utf-8')
        }
        self.assertEqual(self.monitor._user, 'test_user')
        self.assertEqual(self.monitor._passwd, 'test_password')

    @patch('requests.Session')
    @patch('modules.group_validator_monitor.GroupValidatorMonitor._process_application_data')
    @patch('modules.group_validator_monitor.GroupValidatorMonitor._get_time')
    def test_fetch_applications(self, mock_get_time, mock_process_application_data, mock_session):
        """
        Test fetching application data and processing it.

        @param mock_get_time: Mock for getting the current time.
        @param mock_process_application_data: Mock for processing application data.
        @param mock_session: Mock for HTTP session.
        """
        self.monitor._user = 'test_user'
        self.monitor._passwd = 'test_password'
        self.monitor._fetch_applications()
        mock_get_time.assert_called_once()
        mock_session.assert_called_once()
        mock_process_application_data.assert_called_once()

    @patch('base64.b64decode')
    @patch('requests.Session')
    @patch('modules.group_validator_monitor.GroupValidatorMonitor._get_time')
    @patch('modules.elk_query.ElkQuery')
    def test_process_application_data(self, mock_elk_query, mock_get_time, mock_session, mock_b64decode):
        """
        Test the processing of application data.

        @param mock_elk_query: Mock for ElkQuery instance.
        @param mock_get_time: Mock for fetching current time.
        @param mock_session: Mock for HTTP session.
        @param mock_b64decode: Mock for base64 decoding.
        """
        application_data = {
            'applications': [
                {"name": "app1", "applicationId": "app_123456", "startTime": 1660000000000, "endTime": 1660001000000,
                 "state": "FINISHED", "progress": 100},
                {"name": "app2", "applicationId": "app_123457", "startTime": 1660005000000, "state": "FAILED",
                 "progress": 0},
                {"name": "app3", "applicationId": "app_123458", "startTime": 1660009000000, "state": "TEST",
                 "progress": 50}
            ]
        }
        mock_elk_query_instance = MagicMock()
        mock_elk_query.return_value = mock_elk_query_instance
        mock_elk_query_instance.result = 0
        self.monitor._process_application_data(application_data)

        self.assertEqual(len(self.monitor.final_data_list), 3)
        self.assertEqual(self.monitor.final_data_list[0]["application_name"], "app1")
        self.assertEqual(self.monitor.final_data_list[0]["alerting_key"], "yes")
        self.assertEqual(self.monitor.final_data_list[0]["alerting_reason"], "No completed log in the yarn logs")
        self.assertEqual(self.monitor.final_data_list[0]["end_time"], 1660001000000)

        self.assertEqual(self.monitor.final_data_list[1]["application_name"], "app2")
        self.assertEqual(self.monitor.final_data_list[1]["alerting_key"], "yes")
        self.assertEqual(self.monitor.final_data_list[1]["alerting_reason"], "Application got failed")

        self.assertEqual(self.monitor.final_data_list[2]["application_name"], "app3")
        self.assertEqual(self.monitor.final_data_list[2]["alerting_key"], "no")
        self.assertEqual(self.monitor.final_data_list[2]["alerting_reason"], "Application not finished or failed")

    @patch('requests.put')
    @patch('logging.getLogger')
    def test_send_to_logstash_success(self, mock_get_logger, mock_requests_put):
        """
        Test sending data to Logstash with a successful HTTP response.

        @param mock_get_logger: Mock for getting the logger instance.
        @param mock_requests_put: Mock for HTTP PUT request.
        """
        # Arrange
        self.monitor.logger = MagicMock()  # Assign the mock logger

        mock_response = MagicMock()
        mock_requests_put.return_value = mock_response
        mock_response.raise_for_status = MagicMock()  # Prevent raising an exception

        # Act
        self.monitor._send_to_logstash()

        # Assert
        mock_requests_put.assert_called_once_with(
            'http://{0}:{1}'.format(logstash_host, logstash_port),
            data=json.dumps(self.monitor.final_data_list),
            headers={"Content-Type": "application/json", "Accept": "application/json"}
        )
        self.monitor.logger.info.assert_any_call("Successfully sent data to Logstash")
        self.monitor.logger.info.assert_any_call(f"Sending data to Logstash at http://{logstash_host}:{logstash_port}")
