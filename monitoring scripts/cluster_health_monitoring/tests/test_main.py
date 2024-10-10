"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import json
import logging
import unittest
from unittest.mock import patch, MagicMock

from config.plant_config import *
from main import senddata_to_logstash, main


class TestMainFunction(unittest.TestCase):
    """     Test cases for the main function and related functionalities.   """

    def setUp(self):
        """  Disable logging before each test.        """
        logging.disable(logging.CRITICAL + 1)

    def tearDown(self):
        """   Re-enable logging after each test.    """
        logging.disable(logging.NOTSET)

    @patch('main.ClusterHealth')
    @patch('main.cs')
    @patch('main.senddata_to_logstash')
    def test_main_function(self, mock_senddata_to_logstash, mock_cs, mock_cluster_health):
        """
        Test the main function execution flow.

        @param mock_senddata_to_logstash: Mocked function to send data to Logstash.
        @param mock_cs: Mocked function to create a session.
        @param mock_cluster_health: Mocked ClusterHealth class.

        """
        cluster_info = {"cluster": "AnP", "host": "an0vm003.de.bosch.com"}
        mock_session = MagicMock()
        mock_cs.return_value = mock_session
        mock_cluster = MagicMock()
        mock_cluster.main_func.return_value = "mock_records"
        mock_cluster_health.return_value = mock_cluster
        main(cluster_info)

        mock_cs.assert_called_once_with('an0vm003.de.bosch.com')
        mock_cluster_health.assert_called_once_with(mock_session, 'AnP')
        mock_cluster.main_func.assert_called_once()
        mock_senddata_to_logstash.assert_called_once_with("mock_records")

    @patch('main.conf.clusters_info', [{'host': 'an0vm003.de.bosch.com', 'cluster': 'AnP'}])
    @patch('main.main')
    def test_threading(self, mock_clusters_info):
        """
        Test threading within the main function execution.

        @param mock_clusters_info: Mocked clusters information.
        """
        threads = []

        main.__name__ = "__main__"
        exec(open("hdfs_monitoring_main.py").read())

        self.assertEqual(len(threads), len(mock_clusters_info))
        for thread in threads:
            thread.join.assert_called_once()

    @patch('main.requests.put')
    def test_senddata_to_logstash_success(self, mock_put):
        """
        Test the successful sending of data to Logstash.

        @param mock_put: Mocked PUT request to Logstash.
        """
        mock_response = MagicMock()
        mock_response.raise_for_status = MagicMock()
        mock_put.return_value = mock_response
        records = {"test_record": "Validating Logstash connectivity via pytest script."}
        url = f'http://{logstash_host}:{logstash_port}'

        senddata_to_logstash(records)

        mock_put.assert_called_once_with(url, data=json.dumps(records),
                                         headers={"Content-Type": "application/json", "Accept": "application/json"})
        mock_response.raise_for_status.assert_called_once()
