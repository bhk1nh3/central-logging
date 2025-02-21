"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import logging
import unittest
from unittest import mock
from config.plant_config import *
from modules.cookie_manager import CookieManager


class TestCookieManager(unittest.TestCase):

    def setUp(self):
        """ Disable logging before each test. """
        logging.disable(logging.CRITICAL + 1)

    def tearDown(self):
        """  Re-enable logging after each test.  """
        logging.disable(logging.NOTSET)

    @mock.patch.object(CookieManager, '_load_cookies', return_value={"hostname": "cookie_data"})
    @mock.patch.object(CookieManager, '_CookieManager__get_technical_cred', return_value=("user", "password"))
    def test_load_cookies(self, mock_get_cred, mock_load_cookies):
        """
        Test loading cookies without actually reading from a file.
        @param mock_load_cookies: The mocked _load_cookies method.
        @return: None
        """
        manager = CookieManager()
        result = manager._load_cookies()
        self.assertEqual(result, {"hostname": "cookie_data"})
        mock_load_cookies.assert_called_once()
        mock_get_cred.assert_called_once()

    @mock.patch.object(CookieManager, '_save_cookies')
    @mock.patch.object(CookieManager, '_CookieManager__get_technical_cred', return_value=("user", "password"))
    def test_save_cookies(self, mock_get_cred,mock_save_cookies):
        """
        Test saving cookies without actually writing to a file.
        @param mock_save_cookies: The mocked _save_cookies method.
        @return: None
        """
        manager = CookieManager()
        cookies_data = {"hostname": "cookie_data"}
        manager._save_cookies(cookies_data)
        mock_save_cookies.assert_called_once_with(cookies_data)
        mock_get_cred.assert_called_once()

    @mock.patch.object(CookieManager, '_load_cookies', return_value={"hostname": "cookie_data"})
    @mock.patch.object(CookieManager, '_save_cookies')
    @mock.patch.object(CookieManager, '_CookieManager__get_technical_cred', return_value=("user", "password"))
    def test_update_cookie(self, mock_get_cred, mock_save_cookies, mock_load_cookies):
        """
        Test updating cookies for a given hostname without opening any files.
        @param mock_save_cookies: The mocked _save_cookies method.
        @param mock_load_cookies: The mocked _load_cookies method.
        @return: None
        """
        manager = CookieManager()
        manager.update_cookie("hostname", "new_cookie_data")
        cookies_data = {"hostname": "new_cookie_data"}
        mock_save_cookies.assert_called_once_with(cookies_data)

    @mock.patch("requests.post")
    @mock.patch.object(CookieManager, 'update_cookie')
    @mock.patch.object(CookieManager, '_CookieManager__get_technical_cred', return_value=("user", "password"))
    def test_login_and_get_cookie(self, mock_get_cred, mock_update_cookie, mock_post):
        """
        Test the login process and fetching cookies without making an actual HTTP request.
        @param mock_update_cookie: The mocked update_cookie method.
        @param mock_post: The mocked requests.post method.
        @return: None
        """
        manager = CookieManager()
        hostname = "testhost"
        mock_cookie_data = {"cookie_name": "cookie_value"}

        mock_response = mock.Mock()
        mock_response.cookies.get_dict.return_value = mock_cookie_data
        mock_post.return_value = mock_response

        cookie = manager.login_and_get_cookie(hostname)

        mock_post.assert_called_once_with(
            f"https://{hostname}:{kafka_port}/api/v1/admin/auth/login",
            auth=mock.ANY,
            timeout=60,
            verify=mock.ANY
        )
        mock_update_cookie.assert_called_once_with(hostname, mock_cookie_data)
        self.assertEqual(cookie, mock_cookie_data)

    @mock.patch.object(CookieManager, '_load_cookies', return_value={})
    @mock.patch.object(CookieManager, 'login_and_get_cookie')
    @mock.patch.object(CookieManager, '_CookieManager__get_technical_cred', return_value=("user", "password"))
    def test_get_cookie(self, mock_get_cred, mock_login, mock_load_cookies):
        """
        Test retrieving a cookie, either from a file or by logging in.
        @param mock_login: The mocked login_and_get_cookie method.
        @param mock_load_cookies: The mocked _load_cookies method.
        @return: None
        """
        manager = CookieManager()
        hostname = "testhost"
        mock_cookie_data = {"cookie_name": "cookie_value"}

        mock_login.return_value = mock_cookie_data
        cookie = manager.get_cookie(hostname)

        mock_load_cookies.assert_called_once()
        mock_login.assert_called_once_with(hostname)
        self.assertEqual(cookie, mock_cookie_data)

