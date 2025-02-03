"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import json
import requests
import yaml
import base64
from requests.auth import HTTPBasicAuth

from cryptography.fernet import Fernet
from utils.helpers import get_cur_path
from config.plant_config import *


class CookieManager:
    """
    Manages cookies for different hostnames, including updating and retrieving cookies.
    """

    def __init__(self, cookie_file='cookie.json'):
        """
        Initializes the CookieManager and loads technical credentials.

        @param cookie_file: The file where cookies are stored.
        """
        self.username, self.password = self.__get_technical_cred()
        self.cookie_file = cookie_file
        logger.info("CookieManager initialized.")

    def __get_technical_cred(self) -> tuple:
        """
        Load technical credentials from the 'credentials.yml' file.
        @return: A tuple containing the username and password.
        @raises Exception: If any error occurs during the process of loading credentials.
        """
        filepath = get_cur_path() + "docker_mount_folder/credentials.yml"
        try:
            logger.info("Loading credentials from %s", filepath)
            with open(filepath, 'rb') as file:
                cred_config = yaml.safe_load(file)
            self._cred = cred_config['credentials']
            cipher_suite = Fernet(self._cred['key'].encode())

            def decrypt(encoded_data: str) -> str:
                decoded_data = cipher_suite.decrypt(base64.urlsafe_b64decode(encoded_data.encode()))
                return decoded_data.decode('utf-8')

            username = f"{decrypt(self._cred['user'])}@APAC.BOSCH.COM"
            password = decrypt(self._cred['pass'])
            logger.info("Successfully loaded technical credentials.")
            return username, password
        except Exception as e:
            logger.error("Error loading credentials: %s", e)
            raise

    def _load_cookies(self) -> dict:
        """
        Load cookies from the cookie file.
        @return: A dictionary containing the cookies, or an empty dictionary if none found.
        """
        if os.path.exists(self.cookie_file):
            try:
                with open(self.cookie_file, 'r') as file:
                    cookies = json.load(file)
                    logger.info("Cookies loaded successfully from %s", self.cookie_file)
                    return cookies
            except json.JSONDecodeError:
                logger.warning("Error decoding cookies from file, returning empty dictionary.")
                return {}
        logger.info("No cookie file found, returning empty dictionary.")
        return {}

    def _save_cookies(self, cookies_data: dict) -> None:
        """
        Save cookies to the cookie file.
        @param cookies_data: A dictionary containing the cookies to save.
        """
        with open(self.cookie_file, 'w') as file:
            json.dump(cookies_data, file)
        logger.info("Cookies saved to %s", self.cookie_file)

    def update_cookie(self, hostname: str, cookie: str) -> None:
        """
        Update the cookie for a given hostname in the cookie file.
        @param hostname: The hostname for which to update the cookie.
        @param cookie: The cookie data to update.
        """
        cookies_data = self._load_cookies()
        cookies_data[hostname] = cookie
        self._save_cookies(cookies_data)
        logger.info("Cookie for hostname %s updated.", hostname)

    def login_and_get_cookie(self, hostname: str) -> dict:
        """
        Log in to the given hostname and retrieve a new cookie.
        @param hostname: The hostname to log in to.
        @return: A dictionary containing the new cookie.
        @raises requests.exceptions.RequestException: If login fails.
        """
        url = f"https://{hostname}:{kafka_port}/api/v1/admin/auth/login"
        try:
            logger.info("Logging in to %s to retrieve cookie.", hostname)
            response = requests.post(url, auth=HTTPBasicAuth(self.username, self.password), timeout=60,
                                     verify=cert_path)
            response.raise_for_status()  # Raise an error for bad responses
            cookie = response.cookies.get_dict()
            self.update_cookie(hostname, cookie)
            logger.info("Successfully retrieved and updated cookie for %s.", hostname)
            return cookie
        except requests.exceptions.RequestException as e:
            logger.error("Login failed for %s: %s", hostname, e)
            raise

    def get_cookie(self, hostname: str):
        """
        Retrieve the cookie for a given hostname from the cookie file or log in to get a new cookie.
        @param hostname: The hostname for which to retrieve the cookie.
        @return: A dictionary containing the cookie.
        """
        cookies_data = self._load_cookies()
        cookie = cookies_data.get(hostname)
        if cookie:
            logger.info("Cookie for hostname %s retrieved from file.", hostname)
        else:
            logger.info("Cookie not found for hostname %s, logging in.", hostname)
            cookie = self.login_and_get_cookie(hostname)
        return cookie
