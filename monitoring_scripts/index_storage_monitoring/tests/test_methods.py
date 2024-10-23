"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import unittest
import warnings
from unittest.mock import patch, MagicMock
import logging

from modules.elk_monitor import *
from utils.data_processing import *
from utils.size_conversion import *

warnings.filterwarnings('ignore')

fetch_indices_response = [
            {
                'health': 'green',
                'status': 'open',
                'index': 'test_index',
                'uuid': 'test_uuid',
                'pri': '1',
                'rep': '1',
                'docs.count': '12',
                'docs.deleted': '0',
                'store.size': '1mb',
                'pri.store.size': '1mb',
                'dataset.size': '1mb'
            }
        ]


class TestELKMonitor(unittest.TestCase):
    """ Unit tests for the ELKMonitor class, as well as the main script functionality. """

    def setUp(self):
        """Disable logging before each test"""
        logging.disable(logging.CRITICAL + 1)

    def tearDown(self):
        """Re-enable logging after each test"""
        logging.disable(logging.NOTSET)

    @patch('modules.elk_monitor.requests.get')
    @patch('modules.elk_monitor.ELKMonitor._send_to_logstash')
    def test_fetch_indices_info(self, mock_send_to_logstash, mock_get):
        """
        Test the _fetch_indices_info method of the ELKMonitor class.
        - The method makes exactly two HTTP GET requests to fetch index information.
        - The requests.get method is mocked to return a predefined response with status code 200
          and specified JSON data.
        - The _send_to_logstash method is mocked to avoid actual data sending.

        @param  mock_send_to_logstash: Mock object used to replace the _send_to_logstash method.
        @param mock_get: Mock object used to replace the requests.get method.

        @assert: The test verifies that `requests.get` is called twice: once by the ELKMonitor class and once by
        the created instance. This ensures that the method under test performs the expected number
        of HTTP GET requests.
        """
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = fetch_indices_response
        mock_get.return_value = mock_response
        instance = ELKMonitor()
        instance._fetch_indices_info()
        self.assertEqual(mock_get.call_count, 2)

    @patch('modules.elk_monitor.ELKMonitor._send_to_logstash')
    def test_process_indices(self,  mock_send_to_logstash):
        """
        Test the _process_indices method of the ELKMonitor class.
        - The method processes the given index data and calls _send_to_logstash twice.

        @param mock_send_to_logstash: Mock object used to replace the _send_to_logstash method.

        @assert: The test verifies that `_send_to_logstash` is called exactly twice—once by the ELKMonitor class
        and once by the instance created within the test. This ensures that the method under test invokes the data
        sending function the expected number of times.
        """
        instance = ELKMonitor()
        instance._process_indices(fetch_indices_response)
        self.assertEqual(mock_send_to_logstash.call_count, 2)

    @patch("modules.elk_monitor.requests.put")
    def test_send_to_logstash(self, mock_put):
        """
        Test the _send_to_logstash method to ensure it is called exactly once.

        @param mock_put: Mocked requests.put method to simulate HTTP PUT requests.

        @assert: The test checks that the `_send_to_logstash` method calls `requests.put` exactly once, confirming
                 that the method correctly initiates the HTTP PUT request.
        """
        mock_response = MagicMock()
        mock_response.raise_for_status.return_value = None  # Simulate a successful request
        mock_put.return_value = mock_response
        ELKMonitor()
        mock_put.assert_called_once()

    def test_exclude_index(self):
        """
        Test the exclude_index function to ensure it correctly identifies indices
        that should be excluded or included.
        - Indices with specific patterns (e.g., starting with a dot) are correctly excluded.
        - Indices that do not match the exclusion criteria are not excluded.

        @assert:
        - Ensures that the function returns False for an index that should be excluded.
        - Ensures that the function returns True for an index that should not be excluded.
        """
        excluded_index = ".items-default-000001"
        result = exclude_index(excluded_index)
        self.assertFalse(result)

        included_index = "Kpi_image_index"
        result = exclude_index(included_index)
        self.assertTrue(result)

    def test_delete_columns(self):
        """
        Test the delete_columns function to ensure it removes specific keys from the input dictionary.
        This test verifies that:
        - The function correctly deletes keys related to 'pri', 'store.size', and 'docs' from the input dictionary.
        - The remaining keys in the dictionary are left unchanged.

        @assert:
        - Ensures that the function returns a dictionary that only includes keys not targeted for deletion.
        - Compares the function's output with the expected output dictionary to confirm correctness.
        """
        input_dict = {
            'pri.store.size': '100MB',
            'pri': 5,
            'store.size': '200MB',
            'docs.deleted': 10,
            'docs.count': 100,
            'other_field': 'value'
        }

        expected_output = {
            'other_field': 'value'
        }

        result = delete_columns(input_dict)
        self.assertEqual(result, expected_output)

    def test_convert_size_byte(self):
        """
        Test the convert_size_byte function to ensure it accurately converts size strings to bytes.
        Test cases:
        - Each test case consists of a size string and its expected conversion result in bytes.

        @assert:
        - Ensures that the function returns the correct byte value for each input size string by
           comparing the result with the expected output.
        """
        test_cases = [
            ('10kb', 10 * 1024),
            ('5mb', 5 * 1048576),
            ('2gb', 2 * 1073741824),
            ('1tb', 1099511627776),
            ('500b', 500),
        ]
        for index_size, expected in test_cases:
            result = convert_size_byte(index_size)
            self.assertEqual(result, expected)

    def test_convert_size_mb(self):
        """
        Test the convert_size_mb function to ensure it accurately converts size strings to megabytes (MB).
        Test cases:
        - Each test case consists of a size string and its expected conversion result in megabytes.

        @assert:
        - Ensures that the function returns the correct MB value for each input size string by comparing the
           result with the expected output.
        """
        test_cases = [
            ('10kb', round(10 / 1024, 3)),
            ('5mb', 5),
            ('2gb', 2 * 1024),
            ('1tb', 1024 * 1024),
            ('500b', round(500 / 1048576, 3)),
            ('0kb', 0),
            ('1.5mb', 1.5),
        ]
        for index_size, expected in test_cases:
            result = convert_size_mb(index_size)
            self.assertEqual(result, expected)
