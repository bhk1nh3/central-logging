"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import logging
import unittest
from unittest.mock import patch, Mock, MagicMock

from modules.webhdfs_fetch_filecount import WebHDFSFileCount
sys.modules["requests_kerberos"] = MagicMock()

class TestWebHDFSFileCount(unittest.TestCase):

    @patch('modules.cluster_functions.Cluster')
    def setUp(self, MockCluster):
        """
        Set up the test environment.

        @param MockCluster: Mocked Cluster class from modules.cluster_functions.
        @type MockCluster: unittest.mock.MagicMock
        @return: None
        @rtype: None
        """
        logging.disable(logging.CRITICAL + 1)
        self.webhdfs_file_count = WebHDFSFileCount(cluster_name="HtvP")

        self.mock_cluster = MockCluster.return_value
        self.mock_cluster.get_webhdfs_urls.return_value = ["htv043l.emea.bosch.com", "htv044l.emea.bosch.com"]

    def tearDown(self):
        """
        Tear down the test environment.

        @return: None
        @rtype: None
        """
        logging.disable(logging.NOTSET)

    def test_parse_filecount_json_data(self):
        """
        Test the `parse_filecount_json_data` method of WebHDFSFileCount to ensure it correctly
        parses the file count and size from the JSON response.

        @return: None
        @rtype: None
        """
        mock_response = Mock()
        mock_response.json.return_value = {
            'ContentSummary': {
                'fileCount': 10,
                'length': 10485760  # 10 MB
            }
        }

        expected_result = {
            'file_count': 10,
            'file_size_mb': 10.0
        }

        result = self.webhdfs_file_count.parse_filecount_json_data(mock_response)
        self.assertEqual(result, expected_result)

    @patch('modules.krb_functions.requests.get')
    def test_webhdfs_fetch_filecount_retries_and_name_nodes(self, mock_requests_get):
        """
        Test the `webhdfs_fetch_filecount` method of WebHDFSFileCount to ensure it correctly
        fetches file count and size from WebHDFS, handles retries, and interacts with name nodes.

        @param mock_requests_get: Mocked `requests.get` method.
        @type mock_requests_get: unittest.mock.MagicMock
        @return: None
        @rtype: None
        """
        # Simulate a successful response from requests.get
        mock_response = Mock()
        mock_response.status_code = 200
        mock_response.json.return_value = {
            'ContentSummary': {
                'fileCount': 5,
                'length': 5242880  # 5 MB
            }
        }
        mock_requests_get.return_value = mock_response

        # Initialize an empty result list
        mock_result_list = []

        # Call the method under test
        result_list = self.webhdfs_file_count.webhdfs_fetch_filecount(
            directory_path="proc/mes_qdata/quality_data/vasapi/group_assignment/parquet_output",
            result_list=mock_result_list,
            pipeline="mes_dp",
            db="quality_data"
        )

        # Assert that the result list has one entry with the expected structure
        self.assertEqual(len(result_list), 1)
        self.assertIsInstance(result_list[0]['file_count'], int)
        self.assertIsInstance(result_list[0]['file_size_mb'], float)
        self.assertEqual(result_list[0]['file_count'], 5)
        self.assertEqual(result_list[0]['file_size_mb'], 5.0)  # 5 MB in float

        # Verify that requests.get was called
        self.assertTrue(mock_requests_get.called)
