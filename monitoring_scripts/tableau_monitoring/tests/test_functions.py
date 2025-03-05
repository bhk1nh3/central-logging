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

import requests
from modules.tableau_monitor import TableauViewMonitor # Adjust based on your project structure
from utils.utils import *


class TestTableauViewMonitor(unittest.TestCase):

    def setUp(self):
        """
        Set up the test case by initializing the TableauViewMonitor with mock data.

        This method sets the logging to disable critical messages, initializes the
        monitor with sample cluster information, and sets up mocked methods and attributes
        for testing.
        """
        logging.disable(logging.CRITICAL + 1)
        self.cluster_info = {
            "cluster": "test_cluster",
            "token_name": "test_token_name",
            "token_secret": "test_token_secret",
            "tableau_server": "https://test.tableau.server",
            "content_url": "test_content_url",
            "smt_project": "test_smt_project",
            "bi_project": "test_bi_project"
        }

        self.monitor = TableauViewMonitor(self.cluster_info)
        self.monitor._tableau_auth = {
            "test_cluster": {
                "token": "None",
                "site_id": "None"
            }
        }
        self.monitor._api_cal_header = {'Authorization': 'Bearer token'}
        self.monitor._query_workbook_info_url = 'https://tableau_host'
        self.monitor._tableau_server = 'https://tableau.example.com'
        self.monitor._api_version = '3.8'
        self.monitor._site_id = 'example_site'
        self.monitor._project_smt = 'Project_SMT'
        self.monitor._project_bi = 'Project_BI'
        self.monitor._build_query_workbook_info = MagicMock(return_value=self.monitor._query_workbook_info_url)
        self.monitor._get_new_token_session = MagicMock(return_value=('new_token', 'new_site_id'))
        self.monitor._cluster = "test_cluster"
        self.monitor.logger = MagicMock()
        self.monitor._login_data = json.dumps({
            "credentials": {
                "personalAccessTokenName": "test_token_name",
                "personalAccessTokenSecret": "test_token_secret",
                "site": {
                    "contentUrl": "test_content_url"
                }
            }
        })

    def tearDown(self):
        """
        Tear down the test case by re-enabling logging.

        This method is called after each test to reset the logging configuration.
        """
        logging.disable(logging.NOTSET)

    @patch('utils.utils.get_cur_path', return_value='/fake/path/')
    @patch('builtins.open', new_callable=unittest.mock.mock_open,
           read_data="""{  "credentials": {    "personalAccessTokenName": "%(tokenname)s",    
           "personalAccessTokenSecret": "%(tokensecret)s",    
           "site": {     "contentUrl": "%(contentUrl)s"
               }  }}""")
    def test_get_login_cred(self, mock_open, mock_get_cur_path):
        """
        Test the _get_login_cred function.

        This test verifies that the login credentials are correctly retrieved
        and structured.
        """
        login_cred = self.monitor._get_login_cred()
        self.assertIn('credentials', login_cred)
        self.assertEqual(login_cred['credentials']['personalAccessTokenName'], "test_token_name")
        self.assertEqual(login_cred['credentials']['personalAccessTokenSecret'], "test_token_secret")
        self.assertEqual(login_cred['credentials']['site']['contentUrl'], "test_content_url")

    @patch('utils.utils.get_cur_path', return_value='/fake/path/')
    @patch('builtins.open', new_callable=unittest.mock.mock_open,
           read_data='{"test_cluster": {"token": "fake_token", "site_id": "fake_site_id"}}')
    def test_get_tableau_auth(self, mock_open, mock_get_cur_path):
        """
        Test the _get_tableau_auth function.

        This test ensures that the Tableau authentication data is correctly
        retrieved and structured for the specified cluster.
        """
        auth_data = self.monitor._get_tableau_auth()
        self.assertIn('test_cluster', auth_data)
        self.assertEqual(auth_data['test_cluster']['token'], "fake_token")
        self.assertEqual(auth_data['test_cluster']['site_id'], "fake_site_id")

    @patch('utils.utils.get_cur_path', return_value='/fake/path/')
    def test_build_login_url(self, mock_get_cur_path):
        """
        Test the _build_login_url function.

        This test verifies that the login URL is constructed correctly
        based on the tableau server and API version.
        """
        self.monitor._build_login_url()
        expected_url = f"{self.monitor._tableau_server}/api/{self.monitor._api_version}/auth/signin"
        self.assertEqual(self.monitor._login_url, expected_url)

    @patch('modules.tableau_monitor.requests.post')
    def test_get_new_token_session(self, mock_post):
        """
        Test the _get_new_token_session function.

        This test verifies that a new token session is created successfully
        and returns the correct token and site ID.
        """
        mock_response = MagicMock()
        mock_response.json.return_value = {
            'credentials': {
                'token': 'new_token',
                'site': {'id': 'new_site_id'}
            }
        }
        mock_post.return_value = mock_response

        self.assertIsNotNone(self.monitor._login_url)
        self.assertIsNotNone(self.monitor._login_data)

        token, site_id = self.monitor._get_new_token_session()

        self.assertEqual(token, 'new_token')
        self.assertEqual(site_id, 'new_site_id')

    @patch('modules.tableau_monitor.requests.get')
    def test_check_new_tableau_auth_existing(self, mock_get):
        """
        Test the _check_new_tableau_auth function with an existing token.

        This test ensures that if a valid token already exists, it is returned
        without attempting to create a new session.
        """
        self.monitor._tableau_auth['test_cluster']['token'] = 'existing_token'
        self.monitor._tableau_auth['test_cluster']['site_id'] = 'existing_site_id'

        token, site_id = self.monitor._check_new_tableau_auth()
        self.assertEqual(token, 'existing_token')
        self.assertEqual(site_id, 'existing_site_id')

    @patch('modules.tableau_monitor.requests.get')
    def test_check_new_tableau_auth_new_token(self, mock_get):
        """
        Test the _check_new_tableau_auth function with new token generation.

        This test verifies that a new token is generated if no valid token exists,
        and the auth dictionary is updated accordingly.
        """
        token, site_id = self.monitor._check_new_tableau_auth()

        self.assertEqual(token, 'new_token')
        self.assertEqual(site_id, 'new_site_id')

        self.assertEqual(self.monitor._tableau_auth['test_cluster']['token'], 'new_token')
        self.assertEqual(self.monitor._tableau_auth['test_cluster']['site_id'], 'new_site_id')

    @patch('modules.tableau_monitor.requests.get')
    def test_get_all_workbooks(self, mock_get):
        """
        Test the _get_all_workbooks function.

        This test verifies that all workbooks are retrieved correctly from the
        Tableau server and returned as a list.
        """
        self.monitor._temp_token = 'test_token'
        mock_response = MagicMock()
        mock_response.json.return_value = {
            'workbooks': {
                'workbook': [{'id': '1', 'name': 'Workbook1'}, {'id': '2', 'name': 'Workbook2'}]
            }
        }
        mock_response.status_code = 200
        mock_get.return_value = mock_response

        workbooks = self.monitor._get_all_workbooks()
        self.assertEqual(len(workbooks), 2)
        self.assertEqual(workbooks[0]['name'], 'Workbook1')
        self.assertEqual(workbooks[1]['name'], 'Workbook2')
        mock_get.assert_called_once()

    @patch('modules.tableau_monitor.requests.get', side_effect=requests.exceptions.HTTPError("Bad Request"))
    def test_get_all_workbooks_error(self, mock_get):
        """
        Test error handling in _get_all_workbooks.

        This test verifies that when an error occurs during the request for
        workbooks, an empty list is returned.
        """
        self.monitor._temp_token = 'test_token'
        workbooks = self.monitor._get_all_workbooks()
        self.assertEqual(workbooks, [])
        mock_get.assert_called_once()

    @patch('modules.tableau_monitor.requests.get')
    def test_get_all_views_count(self, mock_get):
        """
        Test the _get_all_views_count function.

        This test verifies that the total view count of all views in a workbook
        is correctly calculated and returned.
        """
        self.monitor._workbook_id = 'test_workbook_id'
        self.monitor._api_cal_header = {'X-Tableau-Auth': 'test_token'}
        mock_response = MagicMock()
        mock_response.json.return_value = {
            'views': {
                'view': [
                    {'usage': {'totalViewCount': 5}},
                    {'usage': {'totalViewCount': 10}}
                ]
            }
        }
        mock_get.return_value = mock_response

        total_views = self.monitor._get_all_views_count()
        self.assertEqual(total_views, 15)
        mock_get.assert_called_once()

    @patch('modules.tableau_monitor.requests.get', side_effect=requests.exceptions.HTTPError("Bad Request"))
    def test_get_all_views_count_error(self, mock_get):
        """Test error handling in _get_all_views_count.

        This test simulates an HTTPError when attempting to retrieve all views
        and asserts that the total views count is zero and that the GET request
        was called exactly once.
        """
        total_views = self.monitor._get_all_views_count()
        self.assertEqual(total_views, 0)
        mock_get.assert_called_once()

    @patch('modules.tableau_monitor.requests.get')
    def test_handle_empty_workbook_list(self, mock_get):
        """Test the _handle_empty_workbook_list function.

        This test checks the behavior of the monitor when the workbook list is empty.
        It mocks the authentication and workbook retrieval methods, then verifies that
        the token and site ID are updated correctly.
        """
        self.monitor._workbook_list = []
        self.monitor._check_new_tableau_auth = MagicMock(return_value=('new_token', 'new_site_id'))
        self.monitor._get_all_workbooks = MagicMock(return_value=[{'id': '1', 'name': 'Workbook1'}])

        self.monitor._handle_empty_workbook_list()

        self.assertEqual(self.monitor._temp_token, 'new_token')
        self.assertEqual(self.monitor._site_id, 'new_site_id')
        self.monitor._get_all_workbooks.assert_called_once()

    @patch('modules.tableau_monitor.requests.get')
    def test_process_workbooks(self, mock_get):
        """Test the _process_workbooks function.

        This test verifies the processing of workbooks, including checking the view count
        for each workbook. It mocks the view count retrieval and validates that the
        processed workbooks contain the expected data.
        """
        self.monitor._get_all_views_count = MagicMock(return_value=15)
        self.monitor._workbook_list = [
            {
                'id': '1',
                'name': 'Workbook1',
                'project': {'name': 'test_project'},
                'webpageUrl': 'http://example.com/workbook1',
                'createdAt': '2024-01-01T12:00:00Z',
            },
            {
                'id': '2',
                'name': 'Workbook2',
                'project': {'name': 'test_project'},
                'webpageUrl': 'http://example.com/workbook2',
                'createdAt': '2024-01-02T12:00:00Z',
            }
        ]

        processed_workbooks = self.monitor._process_workbooks()
        self.assertEqual(len(processed_workbooks), 2)
        self.assertEqual(processed_workbooks[0]['workbook_name'], 'Workbook1')
        self.assertEqual(processed_workbooks[0]['view_count'], 15)