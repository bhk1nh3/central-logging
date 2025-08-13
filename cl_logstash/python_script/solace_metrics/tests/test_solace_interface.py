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
from modules.solace_interface import SolaceInterface


class TestSolaceInterface(unittest.TestCase):

    @patch("utils.solace_util.SolacePass")
    @patch("modules.solace_interface.requests.get")
    def setUp(self, mock_get, mock_solace_pass):
        """
       Setup test environment.
       Mocks external API responses and sets up initial test configurations.

       @param: mock_get: Mock for requests.get used in the tests.
       @param: mock_solace_pass: Mock for SolacePass used in the tests.
       """
        self.plant_conf = MagicMock()
        self.patcher = patch.dict("config.plant_config.PLANT_CONFIGURATION_COLLECTION",
                                  {"test_plant": self.plant_conf})
        self.patcher.start()
        self.interface = SolaceInterface(plant="dummy", vpn="default")

        mock_get.return_value.status_code = 200
        mock_get.return_value.json.return_value = {
            "meta": {"paging": {"nextPageUri": None}},
            "data": [{"queueName": "mockQueue1", "messageCount": 5}]
        }
        logging.disable(logging.CRITICAL + 1)

    def tearDown(self):
        """   Re-enable logging after each test.    """
        self.patcher.stop()
        logging.disable(logging.NOTSET)

    def test_check_txflow_page(self):
        """
        Test the generation of the txFlow page URL for a given queue and consumer.
        """
        url = self.interface._SolaceInterface__check_txflow_page("queues", "consumer1")
        expected_url = "https://dummyhost.bosch.com:1082/SEMP/v2/monitor/msgVpns/default/queues/consumer1/txFlows"
        self.assertEqual(url, expected_url)

    def test_check_msgqueue_page(self):
        """
        Test the generation of the msgQueue page URL for a given queue and consumer.
        """
        url = self.interface._SolaceInterface__check_msgqueue_page("queues", "consumer1")
        expected_url = "https://dummyhost.bosch.com:1082/SEMP/v2/monitor/msgVpns/default/queues/consumer1/msgs"
        self.assertEqual(url, expected_url)

    def test_get_base_url(self):
        """
        Test the retrieval of the base URL for the Solace interface.
        """
        base_url = self.interface._get_base_url()
        self.assertEqual(base_url, "https://dummyhost.bosch.com:1082/SEMP")

    @patch('modules.solace_interface.requests.get')
    def test__extract_status_metrics(self, mock_get):
        """
        Test the extraction of status metrics from a Solace API response.
        @param mock_get: mock the requests.get method to simulate the response
        """
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.content = '<rpc-reply><operational-status>active</operational-status></rpc-reply>'
        self.interface._extract_status_metrics(mock_response)

        self.assertEqual(self.interface._solace_status, 200)
        self.assertEqual(self.interface._operational_status, "active")

    @patch("modules.solace_interface.SolaceInterface._get_endpoints_batch")
    def test_get_endpoints_batch(self, mock_get_endpoints_batch):
        """
        Test the retrieval of endpoints in batches from the Solace API.
        @param mock_get_endpoints_batch: mock the _get_endpoints_batch method to return mock data
        """
        mock_get_endpoints_batch.return_value = {"data": "mock_data"}
        solace_interface = SolaceInterface(plant="dummy", vpn="default")
        solace_interface._next_page = "https://mockapi.com/next_page"
        response = solace_interface._get_endpoints_batch()
        self.assertEqual(response, {"data": "mock_data"})

    @patch.object(SolaceInterface, '_get_endpoints_batch', return_value={"data": [{"queueName": "queue_1"}]})
    @patch('modules.solace_interface._get_next_page',
           side_effect=[True, False])
    @patch.object(SolaceInterface, '_get_queues_from_batch', return_value=[{"queueName": "queue_1"}])
    def test_get_queues(self, mock_queues_from_batch, mock_next_page, mock_endpoints_batch):
        """
        Test the retrieval of queues from the Solace API, handling multiple pages.
        @param mock_queues_from_batch: mock the method to return queue data from the batch
        @param mock_next_page: mock the method to simulate the presence and absence of a next page
        @param mock_endpoints_batch: mock the method to return a batch of endpoint data
        """
        self.interface = SolaceInterface("dummy"," default")
        self.interface._get_queues()
        self.assertEqual(len(self.interface._queues), 2)
        self.assertEqual(self.interface._queues[0]["queueName"], "queue_1")

    def test_unify_name_key_for_topics_and_queues(self):
        """
        Test the unification of the name key for topics and queues, removing the old name keys.
        """
        self.interface._topics = [{"topicEndpointName": "topic_1"}]
        self.interface._queues = [{"queueName": "queue_1"}]
        self.interface._unify_name_key_for_topics_and_queues()
        self.assertEqual(self.interface._topics[0]["name"], "topic_1")
        self.assertNotIn("topicEndpointName", self.interface._topics[0])
        self.assertEqual(self.interface._queues[0]["name"], "queue_1")
        self.assertNotIn("queueName", self.interface._queues[0])

    def test_add_endpoint_type(self):
        """
        Test the addition of the endpoint type to topics and queues.
        """
        self.interface._topics = [{"name": "topic_1"}]
        self.interface._queues = [{"name": "queue_1"}]
        self.interface._add_endpoint_type()
        self.assertEqual(self.interface._topics[0]["endpoint_type"], "topic")
        self.assertEqual(self.interface._queues[0]["endpoint_type"], "queue")

    def test_get_consumer(self):
        """
        Test the retrieval of the consumer name, encoding special characters for queues.
        """
        self.interface._consumer = "queue/with#special_chars"
        result_queues = self.interface._get_consumer("queues")
        self.assertEqual(result_queues, "queue%2Fwith%2Fspecial_chars")
        result_other = self.interface._get_consumer("topics")
        self.assertEqual(result_other, "queue/with#special_chars")

    @patch('modules.solace_interface.requests.get')
    def test__get_activity_state(self, mock_get):
        """
        Test the retrieval of the activity state for a consumer from the Solace API.
        @param mock_get: mock the requests.get method to simulate the API response with activity state data
        """
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {"data": [{"activityState": "active"}]}
        mock_get.return_value = mock_response
        self.interface._consumer = "mock_consumer"
        activity_state = self.interface._get_activity_state("queues")
        self.assertEqual(activity_state, "active")

    @patch('modules.solace_interface.requests.get')
    def test__query_spoolusage(self, mock_get):
        """
        Test the retrieval of spool usage and number of messages spooled from the Solace API.
        @param mock_get: mock the requests.get method to simulate the API response with spool usage data
        """
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.content = '''<rpc-reply>
                                      <current-spool-usage-in-mb>50</current-spool-usage-in-mb>
                                      <num-messages-spooled>100</num-messages-spooled>
                                   </rpc-reply>'''
        mock_get.return_value = mock_response

        spoolusage, num_messages_spooled = self.interface._query_spoolusage("queue")
        self.assertEqual(spoolusage, 50)
        self.assertEqual(num_messages_spooled, '100')

    @patch('modules.solace_interface.requests.get')
    def test_get_endpoint_metrics(self, mock_get):
        """
        Test the retrieval of endpoint metrics (e.g., queue metrics) from the Solace API.
        @param mock_get: mock the requests.get method to simulate the API response with endpoint metrics data
        """
        mock_get.return_value.json.return_value = {
            "data": [{"queueName": "test_queue", "activityState": "active"}]
        }
        mock_get.return_value.content = b'<data><queueName>test_queue</queueName><activityState>active</activityState></data>'
        self.interface._get_queues()

    @patch('modules.solace_interface.requests.get')
    def test_get_server_metrics(self, mock_get):
        """
        Test the retrieval of server metrics, including operational status, from the Solace API.
        @param mock_get: mock the requests.get method to simulate the API response with server metrics data
        """
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.content = '<rpc-reply><operational-status>active</operational-status></rpc-reply>'
        mock_get.return_value = mock_response
        result = json.loads(self.interface.get_server_metrics())
        self.assertIn("solace_host", result)
        self.assertIn("solace_status", result)
        self.assertIn("operational-status", result)
