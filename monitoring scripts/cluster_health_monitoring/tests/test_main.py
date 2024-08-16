"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import json
import unittest
from unittest.mock import patch, MagicMock

import requests
from config.plant_config import *
from main import senddata_to_logstash, main


class TestSendDataToLogstash(unittest.TestCase):

    @patch('main.requests.put')
    def test_senddata_to_logstash_success(self, mock_put):
        mock_response = MagicMock()
        mock_response.raise_for_status = MagicMock()
        mock_put.return_value = mock_response
        records = {"test_record": "Validating Logstash connectivity via pytest script."}
        url = f'http://{logstash_host}:{logstash_port}'

        senddata_to_logstash(records)

        mock_put.assert_called_once_with(url, data=json.dumps(records),
                                         headers={"Content-Type": "application/json", "Accept": "application/json"})
        mock_response.raise_for_status.assert_called_once()

    @patch('main.requests.put')
    def test_senddata_to_logstash_http_error(self, mock_put):
        mock_response = MagicMock()
        mock_response.raise_for_status.side_effect = requests.exceptions.HTTPError("HTTP Error")
        mock_put.return_value = mock_response
        records = {"test_record": "Validating Logstash connectivity via pytest script."}

        with self.assertRaises(SystemExit):
            senddata_to_logstash(records)

    @patch('main.requests.put')
    def test_senddata_to_logstash_request_exception(self, mock_put):
        mock_put.side_effect = requests.exceptions.RequestException("Request Exception")
        records = {"test_record": "Validating Logstash connectivity via pytest script."}

        with self.assertRaises(SystemExit):
            senddata_to_logstash(records)


class TestMainFunction(unittest.TestCase):

    @patch('main.ClusterHealth')
    @patch('main.cs')
    @patch('main.senddata_to_logstash')
    def test_main_function(self, mock_senddata_to_logstash, mock_cs, mock_cluster_health):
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


class TestMainThreading(unittest.TestCase):

    @patch('main.conf.clusters_info', [{'host': 'an0vm003.de.bosch.com', 'cluster': 'AnP'}])
    @patch('main.main')
    def test_threading(self, mock_clusters_info):
        threads = []

        main.__name__ = "__main__"
        exec(open("main.py").read())

        self.assertEqual(len(threads), len(mock_clusters_info))
        for thread in threads:
            thread.join.assert_called_once()
