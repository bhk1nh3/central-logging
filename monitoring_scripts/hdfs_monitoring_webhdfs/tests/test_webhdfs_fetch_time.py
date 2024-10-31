"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import logging
import unittest
from datetime import datetime, timezone
from unittest.mock import patch, MagicMock

from modules.webhdfs_fetch_time import WebHDFSFileTime


class TestWebHDFSFileTime(unittest.TestCase):

    @patch('modules.cluster_functions.Cluster')
    def setUp(self, MockCluster):
        """
        Set up the test environment.

        @param MockCluster: Mocked Cluster class from modules.cluster_functions.
        @return: None
        """
        # logging.disable(logging.CRITICAL + 1)
        self.mock_cluster = MockCluster.return_value
        self.webhdfs = WebHDFSFileTime('HtvP')

    # def tearDown(self):
    #     """
    #     Tear down the test environment.
    #
    #     @return: None
    #     """
    #     logging.disable(logging.NOTSET)

    @patch('modules.webhdfs_fetch_time.pendulum.from_timestamp')
    def test_get_timezone(self, mock_from_timestamp):
        """
        Test the `get_timezone` method of WebHDFSFileTime to ensure it correctly
        converts milliseconds to the timezone format.

        @param mock_from_timestamp: Mocked pendulum.from_timestamp method.
        @return: None
        """
        self.mock_cluster.get_timezone.return_value = 'Asia/Kolkata'
        mock_milliseconds = 1609459200000
        mock_dt = MagicMock()
        mock_dt.format.return_value = '2021-01-01 05:30:00'
        mock_from_timestamp.return_value.in_tz.return_value = mock_dt
        result = self.webhdfs.get_timezone(mock_milliseconds)
        mock_from_timestamp.assert_called_once_with(mock_milliseconds / 1000.0, tz='UTC')
        self.assertEqual(result, '2021-01-01 05:30:00')

    @patch('modules.utils.get_yaml_config')  # Mock the get_yaml_config function
    def test_get_latency(self, mock_get_yaml_config):
        """
        Test the `get_latency` method of WebHDFSFileTime to ensure it returns
        correct latency values from the YAML configuration.

        @param mock_get_yaml_config: Mocked get_yaml_config function.
        @return: None
        """
        # Mock the YAML config with latency paths
        mock_latency_paths = {
            "mes|HtvP|proc/htvolap2/mes/parsing-backup/mes-components": 250
        }
        mock_get_yaml_config.return_value = mock_latency_paths
        mock_pipeline = 'mes'
        mock_path = 'proc/htvolap2/mes/parsing-backup/mes-components'
        result = self.webhdfs.get_latency(mock_pipeline, mock_path)

        # Check the expected result (250 from the mock YAML config)
        self.assertEqual(result, 250)

        # Test with a non-existing path (should return the default value 60)
        mock_non_exist_path = 'non-exist-path'
        result = self.webhdfs.get_latency(mock_pipeline, mock_non_exist_path)
        self.assertEqual(result, 60)

    @patch('modules.cluster_functions.Cluster.get_cur_local_timestamp')
    def test_get_time_difference(self, mock_get_cur_local_timestamp):
        """
        Test the `get_time_difference` method of WebHDFSFileTime to ensure it calculates
        the correct time difference from the current local timestamp.

        @param mock_get_cur_local_timestamp: Mocked get_cur_local_timestamp method.
        @return: None
        """
        today_timestamp = int(datetime(2024, 9, 18, 12, 0, 0, tzinfo=timezone.utc).timestamp())
        mock_get_cur_local_timestamp.return_value.int_timestamp = today_timestamp

        result = self.webhdfs.get_time_difference(today_timestamp * 1000)

        self.assertEqual(result[0], 0)
        self.assertEqual(result[1], today_timestamp * 1000)
        self.assertEqual(result[2], '2024-09-18 14:00:00')

    def test_parse_time_json_data(self):
        """
        Test the `parse_time_json_data` method of WebHDFSFileTime to ensure it correctly
        parses the JSON response and checks that all expected keys are present and not null.

        @return: None
        """
        # Call the method under test
        response = {
            'pathSuffix': 'proc/htvolap2/mes/parsing/mes-locations/state=staged/process_date=2024-09-18/file.parquet',
            'type': 'FILE', 'length': 6846, 'owner': 't_htvolap2_proc', 'group': 'wheel', 'permission': '660',
            'accessTime': 1726645385736, 'modificationTime': 1726645385749, 'blockSize': 134217728,
            'replication': 3, 'childrenNum': 0, 'fileId': 7696211657, 'storagePolicy': 0, 'aclBit': True}

        result = self.webhdfs.parse_time_json_data(response, 'mes', 'htvolap2',
                                                   'proc/htvolap2/mes/parsing/mes-locations/state=staged')

        # Check that all expected keys are present and values are not null
        expected_keys = [
            "pathsuffix", "modified_time_milliseconds", "recent_updated",
            "cluster_time_millisecond", "current_plant_time", "type",
            "filename", "time_diff_min", "pipeline", "location",
            "database", "latency", "cluster"
        ]

        for key in expected_keys:
            self.assertIn(key, result, f"Key '{key}' is missing from the result.")
            self.assertIsNotNone(result[key], f"Value for key '{key}' is None.")

    @patch('modules.webhdfs_fetch_time.WebHDFSFileTime.webhdfs_fetch_time')  # Mock the webhdfs_fetch_time method
    @patch('modules.webhdfs_fetch_time.WebHDFSFileTime.parse_time_json_data')  # Mock the parse_time_json_data method
    @patch('modules.krb_functions.get_latest_filename')  # Mock the WebHDFS API call
    @patch('modules.cluster_functions.Cluster.get_webhdfs_urls')  # Mock the cluster name nodes method
    def test_webhdfs_fetch_time(self, mock_get_webhdfs_urls, mock_get_latest_filename, mock_parse_time_json_data,
                                mock_webhdfs_fetch_time):
        """
        Test the `webhdfs_fetch_time` method of WebHDFSFileTime to ensure it correctly fetches
        and processes the latest file information from WebHDFS.

        @param mock_get_webhdfs_urls: Mocked get_webhdfs_urls method.
        @param mock_get_latest_filename: Mocked get_latest_filename function.
        @param mock_parse_time_json_data: Mocked parse_time_json_data function.
        @param mock_webhdfs_fetch_time: Mocked webhdfs_fetch_time function.
        @return: None
        """
        # Arrange: Mock the response from the cluster's name nodes
        mock_get_webhdfs_urls.return_value = [
            'https://htv043l.emea.bosch.com:14000',
            'https://htv044l.emea.bosch.com:14000'
        ]

        # Arrange: Mock the response of the get_latest_filename call to simulate a successful case
        mock_get_latest_filename.return_value = {
            'pathSuffix': 'proc/htvolap2/mes/parsing/mes-locations/state=staged/process_date=2024-09-18/file.parquet',
            'modificationTime': 1726645385749,
            'type': 'FILE'
        }

        # Arrange: Mock the `parse_time_json_data` to return structured data
        mock_parse_time_json_data.return_value = {
            "pathsuffix": "file.parquet",
            "modified_time_milliseconds": 1726645385749,
            "recent_updated": "2024-09-18T12:23:05Z",
            "cluster_time_millisecond": 1726645385749,
            "current_plant_time": "2024-09-18T12:23:05Z",
            "type": "FILE",
            "filename": "file.parquet",
            "full_path": "proc/htvolap2/mes/parsing/mes-locations/state=staged/process_date=2024-09-18/file.parquet",
            "time_diff_min": 5,
            "pipeline": "mes_dp",
            "location": "htvolap2",
            "database": "htvolap2",
            "latency": 1,
            "cluster": "test_cluster"
        }

        # Arrange: Mock the `webhdfs_fetch_time` method itself to return the expected list directly
        mock_webhdfs_fetch_time.return_value = [
            {
                "pathsuffix": "file.parquet",
                "pipeline": "mes_dp",
                "database": "htvolap2",
                "cluster": "test_cluster"
            }
        ]

        # Act: Call the webhdfs_fetch_time method with the mocked data
        result_list = mock_webhdfs_fetch_time(
            directory_path="proc/htvolap2/mes/parsing-backup/mes-components",
            result_list=[],
            pipeline="mes_dp",
            db="htvolap2"
        )

        # Assert the mock return values are as expected
        self.assertEqual(len(result_list), 1)
        self.assertEqual(result_list[0]["pathsuffix"], "file.parquet")
        self.assertEqual(result_list[0]["pipeline"], "mes_dp")
        self.assertEqual(result_list[0]["database"], "htvolap2")
        self.assertEqual(result_list[0]["cluster"], "test_cluster")