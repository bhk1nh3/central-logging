import base64
import json
import logging
import unittest
from unittest.mock import patch, MagicMock, mock_open

from config.config import *
from modules.group_validator_monitor import GroupValidatorMonitor

class TestGroupValidatorMonitor(unittest.TestCase):
    """
    Test cases for the GroupValidatorMonitor class to validate initialization,
    credentials handling, application data processing, and data sending to Logstash.
    """

    def setUp(self):
        """
        Disable logging at the start of each test.
        """
        logging.disable(logging.CRITICAL + 1)
        self.cluster_info = {
            "cluster": "test_cluster",
            "host": "test_host",
            "cluster_name": "test_cluster_name",
            "time_zone": "UTC"
        }

    def tearDown(self):
        """
        Re-enable logging after each test.
        """
        logging.disable(logging.NOTSET)

    @patch.object(GroupValidatorMonitor, '_load_credentials')
    @patch.object(GroupValidatorMonitor, '_decode_credentials')
    @patch.object(GroupValidatorMonitor, '_fetch_applications')
    @patch.object(GroupValidatorMonitor, '_send_to_logstash')
    def test_init(self, mock_send_to_logstash, mock_fetch_applications, mock_decode_credentials, mock_load_credentials):
        """
        Test the initialization of GroupValidatorMonitor and ensure required methods
        are called during instantiation.
        """
        monitor = GroupValidatorMonitor(self.cluster_info)
        mock_load_credentials.assert_called_once()
        mock_decode_credentials.assert_called_once()
        mock_fetch_applications.assert_called_once()
        mock_send_to_logstash.assert_called_once()

    @patch('builtins.open', new_callable=mock_open,
           read_data='credentials:\n  user: dXNlcm5hbWU=\n  password: cGFzY3R5cmVmYQ==')
    @patch('yaml.safe_load')
    def test_load_credentials(self, mock_yaml, mock_open):
        """
        Test that credentials are loaded correctly and decoded into expected attributes.
        """
        mock_yaml.return_value = {
            'credentials': {
                'user': base64.b64encode(b'username').decode('utf-8'),
                'password': base64.b64encode(b'password').decode('utf-8')
            }
        }
        monitor = GroupValidatorMonitor(self.cluster_info)
        mock_open.assert_called_once()
        self.assertGreaterEqual(mock_yaml.call_count, 1)
        self.assertEqual(monitor._user, 'username')
        self.assertEqual(monitor._passwd, 'password')

    @patch('base64.b64decode')
    def test_decode_credentials(self, mock_b64decode):
        """
        Test that the _decode_credentials method decodes credentials properly.
        """
        mock_b64decode.side_effect = [b'test_user', b'test_password']
        monitor = GroupValidatorMonitor(self.cluster_info)
        monitor._cred = {
            'user': base64.b64encode(b'test_user').decode('utf-8'),
            'password': base64.b64encode(b'test_password').decode('utf-8')
        }
        self.assertEqual(monitor._user, 'test_user')
        self.assertEqual(monitor._passwd, 'test_password')

    @patch('base64.b64decode')
    @patch('requests.Session')
    @patch('modules.group_validator_monitor.GroupValidatorMonitor._process_application_data')
    @patch('modules.group_validator_monitor.GroupValidatorMonitor._get_time')
    def test_fetch_applications(self, mock_get_time, mock_process_application_data, mock_session, mock_b64decode):
        """
        Test the _fetch_applications method to ensure it processes data
        and handles credentials correctly.
        """
        mock_b64decode.side_effect = [b'test_user', b'test_password']
        self.monitor = GroupValidatorMonitor(self.cluster_info)
        self.monitor._cred = {
            'user': base64.b64encode(b'test_user').decode('utf-8'),
            'password': base64.b64encode(b'test_password').decode('utf-8')
        }
        mock_get_time.assert_called_once()
        mock_session.assert_called_once()
        mock_process_application_data.assert_called_once()

    @patch('base64.b64decode')
    @patch('requests.Session')
    @patch('modules.group_validator_monitor.GroupValidatorMonitor._get_time')
    @patch('modules.elk_query.ElkQuery')
    def test_process_application_data(self, mock_elk_query, mock_get_time, mock_session, mock_b64decode):
        """
        Test that _process_application_data properly analyzes and stores application data.
        """
        mock_b64decode.side_effect = [b'test_user', b'test_password']
        application_data = {
            'applications': [
                {
                    "name": "app1",
                    "applicationId": "app_123456",
                    "startTime": 1660000000000,
                    "endTime": 1660001000000,
                    "state": "FINISHED",
                    "progress": 100
                },
                {
                    "name": "app2",
                    "applicationId": "app_123457",
                    "startTime": 1660005000000,
                    "state": "FAILED",
                    "progress": 0
                },
                {
                    "name": "app3",
                    "applicationId": "app_123458",
                    "startTime": 1660009000000,
                    "state": "TEST",
                    "progress": 50
                }
            ]
        }
        mock_elk_query_instance = MagicMock()
        mock_elk_query.return_value = mock_elk_query_instance
        mock_elk_query_instance.result = 0
        self.monitor = GroupValidatorMonitor(self.cluster_info)
        self.monitor._cred = {
            'user': base64.b64encode(b'test_user').decode('utf-8'),
            'password': base64.b64encode(b'test_password').decode('utf-8')
        }
        self.monitor._process_application_data(application_data)
        self.assertEqual(len(self.monitor.final_data_list), 3)
        finished_app = self.monitor.final_data_list[0]
        self.assertEqual(finished_app["application_name"], "app1")
        self.assertEqual(finished_app["alerting_key"], "yes")
        self.assertEqual(finished_app["alerting_reason"], "No completed log in the yarn logs")
        self.assertEqual(finished_app["end_time"], 1660001000000)
        failed_app = self.monitor.final_data_list[1]
        self.assertEqual(failed_app["application_name"], "app2")
        self.assertEqual(failed_app["alerting_key"], "yes")
        self.assertEqual(failed_app["alerting_reason"], "Application got failed")
        test_app = self.monitor.final_data_list[2]
        self.assertEqual(test_app["application_name"], "app3")
        self.assertEqual(test_app["alerting_key"], "no")
        self.assertEqual(test_app["alerting_reason"], "Application not finished or failed")

    @patch('base64.b64decode')
    @patch('requests.put')
    @patch('logging.getLogger')
    def test_send_to_logstash_success(self, mock_get_logger, mock_requests_put, mock_b64decode):
        """
        Test the _send_to_logstash method to verify successful data transmission to Logstash.
        """
        mock_b64decode.side_effect = [b'test_user', b'test_password']
        self.monitor = GroupValidatorMonitor(self.cluster_info)
        self.monitor._cred = {
            'user': base64.b64encode(b'test_user').decode('utf-8'),
            'password': base64.b64encode(b'test_password').decode('utf-8')
        }
        mock_response = MagicMock()
        mock_response.raise_for_status = MagicMock()
        mock_requests_put.return_value = mock_response
        mock_requests_put.assert_called_once_with(
            'http://{0}:{1}'.format(logstash_host, logstash_port),
            data=json.dumps(self.monitor.final_data_list),
            headers={"Content-Type": "application/json", "Accept": "application/json"}
        )
        mock_get_logger().info.assert_called_with('Successfully sent data to Logstash')
