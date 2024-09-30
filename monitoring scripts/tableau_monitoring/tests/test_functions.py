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
import logging

from modules.tableau_monitor import TableauViewMonitor
from utils.utils import (
    get_created_date,
    split_workbook_name,
    send_to_logstash
)


cluster_info = {
    "cluster": "test_cluster",
    "token_name": "test_token_name",
    "token_secret": "test_token_secret",
    "tableau_server": "https://test.tableau.server",
    "content_url": "test_content_url",
    "smt_project": "test_smt_project",
    "bi_project": "test_bi_project"
}


mock_login_response = {
    'credentials': {
        'token': 'mock_token',
        'site': {
            'id': 'mock_site_id'
        }
    }
}

mock_workbooks_response = {
    'workbooks': {
        'workbook': [
            {
                'id': 'workbook_id_1',
                'name': 'Workbook 1',
                'project': {
                    'name': 'test_smt_project'
                },
                'webpageUrl': 'http://example.com',
                'createdAt': '2024-01-01T00:00:00Z'
            }
        ]
    }
}

mock_views_response = {
    'views': {
        'view': [
            {
                'usage': {
                    'totalViewCount': 5
                }
            },
            {
                'usage': {
                    'totalViewCount': 10
                }
            }
        ]
    }
}

class TestTableauViewMonitor(unittest.TestCase):
    """
        Unit tests for the TableauViewMonitor class, covering methods related to
        authentication, workbook processing, view count calculations, and integration
        with Logstash.
    """

    def setUp(self):
        """Disable logging before each test."""
        logging.disable(logging.CRITICAL + 1)
        self.tableau_monitor = TableauViewMonitor(cluster_info)

    def tearDown(self):
        """Re-enable logging after each test."""
        logging.disable(logging.NOTSET)

    @patch('modules.tableau_monitor.requests.post')  # Mock the requests.post method
    def test_get_new_token_session_success(self, mock_post):
        """
        Test the successful retrieval of a new token session.
        @param mock_post: Mocked requests.post method to simulate login response.
        @assert: The test checks that the token and site ID are correctly returned
                 from the _get_new_token_session method.
        """
        mock_post.return_value = MagicMock(status_code=200, json=lambda: mock_login_response)

        token, site_id = self.tableau_monitor._TableauViewMonitor__get_new_token_session()

        self.assertEqual(token, 'mock_token')
        self.assertEqual(site_id, 'mock_site_id')

    @patch('modules.tableau_monitor.requests.get')
    def test_get_all_workbooks_success(self, mock_get):
        """
        Test the successful fetching of all workbooks.
        @param mock_get: Mocked requests.get method to simulate fetching workbooks.
        @assert: The test verifies that the workbook list is correctly populated
                 when the _get_all_workbooks method is called.
        """
        mock_get.return_value = MagicMock(status_code=200, json=lambda: mock_workbooks_response)

        self.tableau_monitor._temp_token = 'mock_token'
        self.tableau_monitor._site_id = 'mock_site_id'

        workbooks = self.tableau_monitor._TableauViewMonitor__get_all_workbooks()

        self.assertEqual(len(workbooks), 1)
        self.assertEqual(workbooks[0]['name'], 'Workbook 1')

    @patch('modules.tableau_monitor.requests.get')
    def test_get_all_views_count_success(self, mock_get):
        """
        Test the successful fetching of view counts.
        @param mock_get: Mocked requests.get method to simulate fetching view counts.
        @assert: The test checks that the total view count is calculated correctly
                 from the _get_all_views_count method.
        """
        mock_get.return_value = MagicMock(status_code=200, json=lambda: mock_views_response)

        self.tableau_monitor._temp_token = 'mock_token'
        self.tableau_monitor._site_id = 'mock_site_id'
        self.tableau_monitor._workbook_id = 'workbook_id_1'

        views_count = self.tableau_monitor._TableauViewMonitor__get_all_views_count()

        self.assertEqual(views_count, 15)

    @patch('utils.utils.load_previous_data')
    def test_process_workbooks_success(self, mock_load_previous_data):
        """
        Test the processing of workbooks.
        @param mock_load_previous_data: Mocked load_previous_data function to simulate previous data retrieval.
        @assert: The test verifies that the workbook data is processed correctly,
                 including the calculation of view counts in the _process_workbooks method.
        """
        mock_load_previous_data.return_value = {
            'Workbook 1': {
                'workbook_version': 'v1',
                'view_count': 0
            }
        }

        self.tableau_monitor._workbook_list = mock_workbooks_response['workbooks']['workbook']  # Set workbook list
        self.tableau_monitor._workbook_id = 'workbook_id_1'
        self.tableau_monitor._workbook_name = 'Workbook 1'
        self.tableau_monitor._project_name = 'test_smt_project'
        self.tableau_monitor._view_count = 15

        final_list = self.tableau_monitor._TableauViewMonitor__process_workbooks()

        self.assertEqual(len(final_list), 1)
        self.assertEqual(final_list[0]['view_count'], 0)

    def test_calculate_view_counts_version_matches(self):
        """
        Test view count calculation when workbook versions match.
        @assert: The test checks that the view count remains the same when the
                 workbook version matches the previous data, and that the daily count is calculated correctly.
        """
        previous_data = {
            'Workbook 1': {
                'workbook_version': 'v1.0',
                'view_count': 10
            }
        }

        self.tableau_monitor._view_count = 15
        self.tableau_monitor._TableauViewMonitor__calculate_view_counts('Workbook 1', 'v1.0', previous_data)

        self.assertEqual(self.tableau_monitor._view_count, 15)
        self.assertEqual(self.tableau_monitor._daily_count, 5)

    @patch('utils.utils.get_logstash_info')  # Mock get_logstash_info
    @patch('utils.utils.requests.put')  # Mock the requests.put method
    def test_send_to_logstash_success(self, mock_put, mock_get_logstash_info, mock_requests_put=None):
        """
        Test sending data to Logstash.
        @param mock_put: Mocked requests.put method to simulate sending data to Logstash.
        @param mock_get_logstash_info: Mocked get_logstash_info function to simulate Logstash configuration.
        @assert: The test verifies that the data is sent correctly to the specified Logstash endpoint
                 by checking that requests.put is called with the expected URL and data.
        """

        mock_get_logstash_info.return_value = ('si0vmc3822.de.bosch.com', 5043)
        mock_put.return_value = MagicMock(status_code=200)
        output = [{"key": "value"}]
        send_to_logstash(output)
        mock_put.assert_called_once_with(
            'http://si0vmc3822.de.bosch.com:5043',
            data=json.dumps(output),
            headers={"Content-Type": "application/json", "Accept": "application/json"}
        )

    def test_get_created_date(self):
        """
        Test the conversion of last updated date to the desired format.
        @param last_updated: The last updated date string in ISO format.]
        @assert: The test verifies that the created date is correctly converted
                 to the expected format, considering the timezone.
        """
        last_updated = "2024-09-26T12:34:56Z"
        expected_date = "2024-09-26 18:04:56"  # Adjust for IST timezone
        created_date = get_created_date(last_updated)
        self.assertEqual(created_date, expected_date)

    def test_split_workbook_name(self):
        """
        Test splitting the workbook name into base name and version.
        @param workbook_name: The full workbook name to be split.
        @assert: The test checks that the workbook name is correctly split into
                 base name and version when a version is present, and that None is returned for no version.
        """
        workbook_name = "example_v01"
        base_name, version = split_workbook_name(workbook_name)
        self.assertEqual(base_name, "example")
        self.assertEqual(version, "v01")

        workbook_name_no_version = "example"
        base_name, version = split_workbook_name(workbook_name_no_version)
        self.assertEqual(base_name, "example")
        self.assertIsNone(version)
