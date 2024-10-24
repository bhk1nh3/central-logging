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
from modules.create_session import ClouderaAPISession

test_host = 'an0vm003.de.bosch.com'


class TestClouderaAPISession(unittest.TestCase):
    """  Test cases for the ClouderaAPISession class.  """

    def setUp(self):
        """ Disable logging before each test. """
        logging.disable(logging.CRITICAL + 1)

    def tearDown(self):
        """  Re-enable logging after each test.  """
        logging.disable(logging.NOTSET)

    @patch('modules.create_session.get_technical_cred')
    @patch('modules.create_session.requests.Session')
    def test_init(self, mock_session, mock_get_technical_cred):
        """
        Test the initialization of the ClouderaAPISession.

        @param mock_session: Mocked Session object from the requests library.
        @param mock_get_technical_cred: Mocked method to get technical credentials.
        """
        mock_get_technical_cred.return_value = ('user', 'pass')
        mock_session_instance = mock_session.return_value

        session = ClouderaAPISession(test_host)

        self.assertEqual(session.base_url, f'https://{test_host}:7183/api/v33/clusters/')
        mock_get_technical_cred.assert_called_once()
        mock_session_instance.auth = ('user', 'pass')
        mock_session_instance.verify = False
        mock_session_instance.allow_redirects = True
        mock_session_instance.header = {"Content-Type": "application/json", "Accept": "application/json"}

    @patch('modules.create_session.get_technical_cred')
    @patch('modules.create_session.requests.Session.get')
    def test_get_success(self, mock_get, mock_creds):
        """
        Test a successful GET request using ClouderaAPISession.

        @param mock_get: Mocked GET method of the requests.Session object.
        @param mock_creds: Mocked return value of the get_technical_cred function.
        """
        # Set up the mocked credentials
        mock_creds.return_value = ("mock_user", "mock_password")

        test_host = 'test_host'
        session = ClouderaAPISession(test_host)
        mock_response = MagicMock()
        mock_get.return_value = mock_response
        mock_response.raise_for_status = MagicMock()
        response = session.get()
        mock_get.assert_called_once_with(f'https://{test_host}:7183/api/v33/clusters/')
        mock_response.raise_for_status.assert_called_once()
        self.assertEqual(response, mock_response)

    @patch('modules.create_session.get_technical_cred')
    @patch('modules.create_session.requests.Session.get')
    def test_get_http_error(self, mock_get, mock_creds):
        """
        Test the handling of an HTTPError in the GET request using ClouderaAPISession.
        """
        test_host = 'test_host'
        mock_creds.return_value = ("mock_user", "mock_password")
        session = ClouderaAPISession(test_host)
        mock_get.side_effect = requests.exceptions.HTTPError("HTTP Error")
        with self.assertRaises(requests.exceptions.HTTPError):
            session.get()
        mock_get.assert_called_once_with(f'https://{test_host}:7183/api/v33/clusters/')
