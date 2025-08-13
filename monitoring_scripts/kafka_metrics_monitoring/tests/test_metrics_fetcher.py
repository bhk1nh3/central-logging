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
import requests
from modules.metrics_fetcher import MetricsFetcher
from config.plant_config import *


class TestMetricsFetcher(unittest.TestCase):

    def setUp(self):
        """ Disable logging before each test. """
        logging.disable(logging.CRITICAL + 1)

    def tearDown(self):
        """  Re-enable logging after each test.  """
        logging.disable(logging.NOTSET)

    def test_metrics_fetcher_init(self):
        """
        Test the initialization of the MetricsFetcher class.
        @param self: The test instance.
        @return: None
        """
        cookie_manager_mock = MagicMock()
        cookie_manager_mock.get_cookie.return_value = {"session_id": "mock_session"}
        cookie_manager_mock.login_and_get_cookie.return_value = {"session_id": "mock_session_after_reauth"}

        hostname = {'host': 'test_host', 'name': 'Test Kafka Host'}
        fetcher = MetricsFetcher(hostname, cookie_manager_mock)

        self.assertEqual(fetcher.hostname, hostname)
        self.assertEqual(fetcher.cookie_manager, cookie_manager_mock)
        self.assertIsNotNone(fetcher.from_time)
        self.assertIsNotNone(fetcher.end_time)

    @patch('requests.get')
    def test_make_request_success(self, mock_get):
        """
        Test making a successful HTTP request with a valid response.
        @param mock_get: The mocked 'requests.get' function.
        @return: None
        """
        cookie_manager_mock = MagicMock()
        cookie_manager_mock.get_cookie.return_value = {"session_id": "mock_session"}

        hostname = {'host': 'test_host', 'name': 'Test Kafka Host'}
        fetcher = MetricsFetcher(hostname, cookie_manager_mock)

        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {"key": "value"}
        mock_get.return_value = mock_response

        url = "https://test_host:9093/api/v2/admin/metrics"
        result = fetcher._make_request(url)

        self.assertEqual(result, {"key": "value"})
        mock_get.assert_called_once_with(url, cookies={"session_id": "mock_session"}, timeout=60, verify=cert_path)

    @patch('requests.get')
    def test_make_request_http_error(self, mock_get):
        """
        Test handling of failed HTTP request with an HTTP error.
        @param mock_get: The mocked 'requests.get' function.
        @return: None
        """
        cookie_manager_mock = MagicMock()
        cookie_manager_mock.get_cookie.return_value = {"session_id": "mock_session"}

        hostname = {'host': 'test_host', 'name': 'Test Kafka Host'}
        fetcher = MetricsFetcher(hostname, cookie_manager_mock)

        mock_response = MagicMock()
        mock_response.raise_for_status.side_effect = requests.exceptions.HTTPError("HTTP error")
        mock_get.return_value = mock_response

        url = "https://test_host:9093/api/v2/admin/metrics"
        result = fetcher._make_request(url)

        self.assertIsNone(result)
        mock_get.assert_called_once_with(url, cookies={"session_id": "mock_session"}, timeout=60, verify=cert_path)

    @patch('requests.get')
    def test_fetch_topic_data(self, mock_get):
        """
        Test fetching topic data for a specific topic from the Kafka server.
        @param mock_get: The mocked 'requests.get' function.
        @return: None
        """
        cookie_manager_mock = MagicMock()
        cookie_manager_mock.get_cookie.return_value = {"session_id": "mock_session"}

        hostname = {'host': 'test_host', 'name': 'Test Kafka Host'}
        fetcher = MetricsFetcher(hostname, cookie_manager_mock)

        topic_name = "test_topic"
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {"topic_name": topic_name, "data": "some_data"}
        mock_get.return_value = mock_response

        result = fetcher.fetch_topic_data(topic_name)

        self.assertEqual(result, {"topic_name": topic_name, "data": "some_data"})
        mock_get.assert_called_once_with(
            f"https://test_host:{kafka_port}/api/v2/admin/metrics/aggregated/topics/{topic_name}?from={fetcher.from_time}&to={fetcher.end_time}",
            cookies={"session_id": "mock_session"}, timeout=60, verify=cert_path
        )

    @patch('requests.get')
    def test_combined_data_basic(self, mock_cookie_manager):
        """
        Test combining topic data with consumer group data.
        @param mock_cookie_manager: The mocked cookie manager.
        @return: None
        """
        hostname = {'host': 'test_host', 'name': 'Test Kafka Host'}
        fetcher = MetricsFetcher(hostname, mock_cookie_manager)
        consumer_data = [
            {"id": "group1", "state": "active", "active": True,
             "topicPartitionAssignments": {"topic1": {"partition": 0}}},
            {"id": "group2", "state": "inactive", "active": False,
             "topicPartitionAssignments": {"topic2": {"partition": 1}}}
        ]

        topics_data = [
            {"topic_name": "topic1", "consumerGroupToLag": [{"groupId": "group1"}]},
            {"topic_name": "topic2", "consumerGroupToLag": [{"groupId": "group2"}]}
        ]
        fetcher.process_consumer_data = MagicMock(
            return_value={"group_id": "group1", "state": "active", "topic_name": "topic1", "partition": 0})
        combined_result = fetcher.combined_data(consumer_data, topics_data)

        assert len(combined_result) == 2
        assert combined_result[0]["group_id"] == "group1"
        assert combined_result[0]["topic_name"] == "topic1"
        assert "consumerGroupToLag" not in combined_result[0]

    def test_process_consumer_data_no_partition(self):
        """
        Test processing of consumer data when no partition is assigned to the topic.
        @return: None
        """
        input_json = {
            "id": "group1",
            "state": "inactive",
            "active": False,
            "topicPartitionAssignments": {}
        }
        topic_name = "topic1"

        cookie_manager_mock = MagicMock()
        hostname = {'host': 'test_host', 'name': 'Test Kafka Host'}
        fetcher = MetricsFetcher(hostname, cookie_manager_mock)
        result = fetcher.process_consumer_data(input_json, topic_name)

        self.assertEqual(result["group_id"], "group1")
        self.assertEqual(result["state"], "inactive")
        self.assertEqual(result["active"], False)
        self.assertEqual(result["topicPartitionAssignments"], {})

    @patch('requests.get')
    def test_fetch_consumer_group_success(self, mock_get):
        """
        Test fetching consumer group data from the Kafka server.
        @param mock_get: The mocked 'requests.get' function.
        @return: None
        """
        cookie_manager_mock = MagicMock()
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = [{"group_id": "group1", "state": "active"}]
        mock_get.return_value = mock_response

        hostname = {'host': 'test_host', 'name': 'Test Kafka Host'}
        fetcher = MetricsFetcher(hostname,cookie_manager_mock)
        fetcher.from_time = "2025-01-01"
        fetcher.end_time = "2025-01-02"

        result = fetcher.fetch_consumer_group()
        self.assertIsNotNone(result)
        self.assertEqual(result, [{"group_id": "group1", "state": "active"}])

    @patch('requests.get')
    def test_fetch_all_topics_success(self, mock_get):
        """
        Test fetching all topics data from the Kafka server.
        @param mock_get: The mocked 'requests.get' function.
        @return: None
        """
        cookie_manager_mock = MagicMock()
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = [{"name": "test_topic"}]
        mock_get.return_value = mock_response

        hostname = {'host': 'test_host', 'name': 'Test Kafka Host'}
        fetcher = MetricsFetcher(hostname, cookie_manager_mock)

        result = fetcher.fetch_all_topics()
        self.assertIsNotNone(result)
        self.assertEqual(result, [{"name": "test_topic"}])

    @patch('requests.get')
    def test_process_metrics(self, mock_get):
        """
        Test processing of metrics data for topics and consumer groups.
        @param mock_get: The mocked 'requests.get' function.
        @return: None
        """
        cookie_manager_mock = MagicMock()
        cookie_manager_mock.get_cookie.return_value = {"session_id": "mock_session"}
        hostname = {'host': 'test_host', 'name': 'Test Kafka Host'}
        fetcher = MetricsFetcher(hostname, cookie_manager_mock)
        mock_response_topics = MagicMock()
        mock_response_topics.status_code = 200
        mock_response_topics.json.return_value = [{"name": "test_topic"}]
        mock_get.return_value = mock_response_topics

        mock_response_consumers = MagicMock()
        mock_response_consumers.status_code = 200
        mock_response_consumers.json.return_value = [
            {"id": "group1", "state": "active", "topicPartitionAssignments": {"test_topic": {"partition": 0}}}
        ]
        mock_get.return_value = mock_response_consumers

        fetcher.process_metrics()
