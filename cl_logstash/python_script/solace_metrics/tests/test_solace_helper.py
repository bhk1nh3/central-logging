"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import unittest
from unittest.mock import patch, MagicMock
import base64
import requests

from modules.solace_helper import (
    _initialize_credentials,
    _initialize_plant_configuration,
    _active_solace_host,
    _query_server_metrics,
    _get_next_page,
)


class TestSolaceHelpers(unittest.TestCase):

    @patch('utils.solace_util.SolacePass')
    def test_initialize_credentials(self, MockSolacePass):
        """
        Test the plant configuration for a valid plant.
        """
        mock_solace_pass = MockSolacePass.return_value
        mock_solace_pass.user = base64.b64encode(b'test_user').decode('utf-8')
        mock_solace_pass.get_pwd.return_value = base64.b64encode(b'test_password').decode('utf-8')

        user, password = _initialize_credentials('dummy')
        self.assertEqual(password, 'dummyPassword')

    @patch('config.plant_config.PLANT_CONFIGURATION_COLLECTION')
    @patch('modules.solace_helper._active_solace_host')
    def test_initialize_plant_configuration(self, mock_active_host, mock_plant_config):
        """
        Test the plant configuration for an invalid plant.
        """
        mock_plant_config['dummy'] = MagicMock(solace_port='1082', cluster='dummy', solace_host=['dummyhost.bosch.com'])
        mock_active_host.return_value = 'active_host'

        solace_port, cluster, solace_host = _initialize_plant_configuration('dummy', 'vpn', 'user', 'password')

        self.assertEqual(solace_port, '1082')
        self.assertEqual(cluster, 'dummy')
        self.assertEqual(solace_host, 'active_host')

    @patch('modules.solace_helper.requests.get')
    def test_active_solace_host_primary_active(self, mock_get):
        """
        Test the plant configuration for an invalid plant.
        """
        mock_get.return_value.status_code = 200
        host_list = ['primary_host', 'secondary_host']

        active_host = _active_solace_host(host_list, 'user', 'password')

        self.assertEqual(active_host, 'primary_host')

    @patch('modules.solace_helper.requests.get')
    def test_active_solace_host_switch_to_secondary(self, mock_get):
        """
        Test for active Solace host selection.
        """
        mock_get.side_effect = requests.exceptions.RequestException

        host_list = ['primary_host', 'secondary_host']

        active_host = _active_solace_host(host_list, 'user', 'password')

        self.assertEqual(active_host, 'secondary_host')

    @patch('modules.solace_helper.requests.get')
    def test_query_server_metrics_success(self, mock_get):
        """
        Test querying server metrics from the Solace API.
        @param mock_get: mock the requests.get method to simulate the server response
        """
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_get.return_value = mock_response
        response = _query_server_metrics('http://test_url', 'user', 'password')
        self.assertEqual(response.status_code, 200)

    def test_get_next_page_with_next_page(self):
        """
        Test the initialization of the next page URL for queue monitoring.
        """
        solace_response = {
            "meta": {
                "paging": {
                    "nextPageUri": "/next/page/uri"
                }
            }
        }
        next_page = _get_next_page(solace_response)
        self.assertEqual(next_page, "/next/page/uri")
