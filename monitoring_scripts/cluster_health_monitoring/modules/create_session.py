"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import logging

import requests
from config.plant_config import *
from utils.utils import get_technical_cred


class ClouderaAPISession:
    """
    This class handles the creation and management of a session for communicating
    with Cloudera APIs. It includes methods for sending GET requests and managing
    the session's configuration.

    Attributes:
        base_url (str): The base URL for the Cloudera API.
        session (requests.Session): The session object used to make API requests.
        @param host: hostname of the cluster
    """

    def __init__(self, host: str) -> None:
        """
        Initializes the ClouderaAPISession with the provided host.

        @param host: The hostname or IP address of the Cloudera API server.
        """
        self.logger = logging.getLogger(__name__)
        self.base_url = "https://" + host + ":" + str(port) + basic_url
        self.session = requests.Session()
        self.session.auth = get_technical_cred()
        self.session.verify = False
        self.session.allow_redirects = True
        self.session.header = {"Content-Type": "application/json", "Accept": "application/json"}
        self.logger.info(f"Initialized ClouderaAPISession with base_url: {self.base_url}")

    def get(self, path='', **kwargs) -> requests.Response:
        """
        Sends a GET request to the specified path.
        @param path: The API endpoint path to append to the base URL.
        @param kwargs: Additional arguments to pass to the requests.get() method.
        @return: The HTTP response object from the GET request.
        """
        self.logger.debug(f"GET request to {self.base_url + path} with args {kwargs}")
        try:
            response = self.session.get(self.base_url + path, **kwargs)

            response.raise_for_status()
            self.logger.debug(f"Received response with status code: {response.status_code}")
        except requests.exceptions.HTTPError as err:
            self.logger.error(f"HTTPError occurred: {err}")
            raise
        except requests.exceptions.RequestException as err2:
            self.logger.error(f"RequestException occurred: {err2}")
            raise
        return response

    def __exit__(self):
        """
        Closes the API session when exiting the context.
        @return: None
        """
        self.session.close()
        self.logger.debug("Session closed.")

