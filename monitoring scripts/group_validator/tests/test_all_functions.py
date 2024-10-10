"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import logging
import os
import unittest
import warnings
from unittest.mock import patch, MagicMock

import main
from config.config import *
from modules.elk_query import ElkQuery
from modules.group_validator_monitor import GroupValidatorMonitor

warnings.filterwarnings('ignore')

test_cluster_info = {"cluster": "SzhP1", "host": "szhvm093.apac.bosch.com", "cluster_name": "aeszhp1prod",
                     "time_zone": "Asia/Shanghai"}


class TestGroupValidatorMonitor(unittest.TestCase):
    """ Unit tests for the GroupValidatorMonitor and ElkQuery classes, as well as the main script functionality. """

    def setUp(self):
        """  Disable logging before each test.        """
        logging.disable(logging.CRITICAL + 1)

    def tearDown(self):
        """   Re-enable logging after each test.    """
        logging.disable(logging.NOTSET)

    @patch("modules.group_validator_monitor.requests.Session")
    @patch("modules.elk_query.ElkQuery")
    @patch("modules.group_validator_monitor.pendulum.now")
    def test_fetch_applications(self, mock_pendulum, mock_elk_query, mock_session):
        """
         Test the _fetch_applications method of GroupValidatorMonitor. This tests mocks the necessary dependencies
         to simulate fetching application data. It verifies that the _process_application_data method is called
         exactly once after applications are fetched.

        @param mock_pendulum: Mock pendulum library for manipulating time.
        @param mock_elk_query: Mock ElkQuery class to control the query result.
        @param mock_session: Mock requests Session object to simulate API responses.
        @return: None
        """
        mock_elk_query.return_value.result = 1
        mock_pendulum.return_value.subtract.return_value.to_iso8601_string.return_value = "2024-08-15T08:00:00Z"

        mock_session_instance = mock_session.return_value.__enter__.return_value
        mock_session_instance.get.return_value.json.return_value = {
            "applications": [
                {"name": "tests-app", "applicationId": "tests-app-id", "startTime": "2024-08-15T07:00:00Z",
                 "state": "TEST",
                 "progress": 100, "endTime": "2024-08-15T08:00:00Z", "message": "tests record"}
            ]
        }
        monitor = GroupValidatorMonitor(clus_info=test_cluster_info)

        monitor._process_application_data = MagicMock()
        monitor._fetch_applications()
        monitor._process_application_data.assert_called_once()

    def test_load_credentials(self):
        """
        Test the _load_credentials method of GroupValidatorMonitor. This tests verifies that credentials are loaded
         correctly when initializing a GroupValidatorMonitor instance, ensuring that the _cred attribute is not None.
        @return: None
        """
        monitor = GroupValidatorMonitor(clus_info=test_cluster_info)
        self.assertIsNotNone(monitor._cred)

    @patch("modules.group_validator_monitor.requests.put")
    def test_send_to_logstash(self, mock_put):
        """
        Test the _send_to_logstash method to ensure it called once

        @param mock_put: Mocked requests.put method to simulate HTTP PUT requests.
        """

        mock_response = MagicMock()
        mock_response.raise_for_status.return_value = None  # Simulate a successful request
        mock_put.return_value = mock_response

        GroupValidatorMonitor(clus_info=test_cluster_info)
        mock_put.assert_called_once()

    @patch("modules.elk_query.Elasticsearch")
    def test_get_query_result(self, mock_elasticsearch):
        """
        Test the result property of ElkQuery. This tests mocks the Elasticsearch search method to control the return
        value, verifying that the result property of ElkQuery correctly processes and returns the expected result.

        @param mock_elasticsearch: Mock an Elasticsearch client.
        @return: None
        """
        mock_es_instance = mock_elasticsearch.return_value
        mock_es_instance.search.return_value = {
            'hits': {
                'total': {'value': 1}
            }
        }

        application_id = "app1_id"
        elk_query = ElkQuery(application_id)
        result = elk_query.result

        self.assertEqual(result, 1)
        mock_elasticsearch.assert_called_once()

    @patch('main.GroupValidatorMonitor')
    @patch('main.Thread')
    @patch('main.clusters_info', [{'host': 'an0vm003.de.bosch.com', 'cluster': 'AnP', 'cluster_name': 'AnPCluster',
                                   'time_zone': 'Europe/Berlin'}])
    def test_threading(self, mock_clusters_info, mock_Thread):
        """
        Test threading in the main script. This tests simulates running the hdfs_monitoring_main.py script by mocking the GroupValidatorMonitor, Thread, and
        clusters_info objects. It ensures that a thread is created, started, and joined for each cluster in
        clusters_info.

        @param mock_clusters_info: Mocked list of cluster details.
        @param mock_Thread: Mocked Thread class to simulate threading behavior.
        @return: None
        """

        mock_thread_instance = MagicMock()
        mock_Thread.return_value = mock_thread_instance
        main.__name__ = "__main__"
        exec(open("./hdfs_monitoring_main.py").read())
        self.assertEqual(mock_Thread.call_count, len(mock_clusters_info))
        for cluster_detail in mock_clusters_info:
            mock_Thread.assert_any_call(target=GroupValidatorMonitor, args=(cluster_detail,))
            mock_thread_instance.start.assert_called_once()
            mock_thread_instance.join.assert_called_once()

    def test_config_files_exist(self):
        """
        Check presence of all the config files
        @return: None
        """
        config_path = os.path.join(os.path.dirname(__file__), "../config")
        required_files = ["config.py", "credentials.yml", "pip.conf", "group_crontab"]

        for filename in required_files:
            filepath = os.path.join(config_path, filename)
            self.assertTrue(os.path.isfile(filepath), f"{filename} is missing in the config directory")
