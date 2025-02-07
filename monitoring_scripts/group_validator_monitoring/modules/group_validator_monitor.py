"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import base64
import json
import logging
import os
import warnings

import pendulum
import requests
import yaml
from config.config import *
from requests.auth import HTTPBasicAuth
from cryptography.fernet import Fernet

from .elk_query import ElkQuery


# ignore all warnings.
warnings.filterwarnings('ignore')


class GroupValidatorMonitor:
    """
    Monitors and validates YARN applications in a specified cluster.

    This class connects to a YARN cluster, retrieves application data, and processes it
    to generate alerts based on the application state. It also sends the results to a Logstash server.
    """

    def __init__(self, clus_info: dict) -> None:
        """
        Initializes the GroupValidatorMonitor instance with cluster information.

        @param clus_info: A dictionary containing cluster details such as cluster name, host, and time zone.
        """
        self.logger = logging.getLogger(__name__)
        self.logger.info(f'GroupValidatorMonitor instance initialized - {clus_info["cluster"]} cluster')
        self._cluster = clus_info["cluster"]
        self._host = clus_info["host"]
        self._cluster_name = clus_info["cluster_name"]
        self._timezone = clus_info["time_zone"]
        self.final_data_list = []
        self._load_credentials()
        self._decode_credentials()
        self._fetch_applications()
        self._send_to_logstash()

    def _load_credentials(self) -> None:
        """
        Loads technical credentials from a YAML file.
        @return: None
        """
        cred_path = os.path.abspath(os.path.dirname(__file__))
        filepath = os.path.join(cred_path, "../docker_mount_folder/credentials.yml")

        with open(filepath, 'r') as file:
            credconfig = yaml.safe_load(file)
        self._cred = credconfig['credentials']
        self.logger.info('Read the technical user credentials')

    def _decode_credentials(self) -> None:
        """
        Decodes the username and password from base64.
        @return: None
        """
        cipher_suite = Fernet(self._cred['key'].encode())

        def decrypt(encoded_data: str) -> str:
            decoded_data = cipher_suite.decrypt(base64.urlsafe_b64decode(encoded_data.encode()))
            return decoded_data.decode('utf-8')

        self._user = decrypt(self._cred['user'])
        self._passwd = decrypt(self._cred['pass'])

    def _get_time(self) -> str:
        """
        Retrieves the current local time in the specified timezone.
        @return: The time one hour prior to the current time in ISO 8601 format.
        """
        return pendulum.now(self._timezone).subtract(hours=1).to_iso8601_string()

    def _fetch_applications(self) -> None:
        """
        Fetches YARN applications data from the specified cluster and processes it.
        @return: None
        """
        start_time = self._get_time()
        params = {
            "filter": f"user=t_mes_qdata_proc AND name={self._cluster_name}-proc-nmdp-qdb-group-validator",
            "from": start_time
        }
        url = f"https://{self._host}:{cloudera_port}{basic_url}/{self._cluster_name}/services/YARN/yarnApplications"
        self.logger.debug(f"GET request to {url} with args {params}")
        try:
            with requests.Session() as session:
                session.auth = HTTPBasicAuth(self._user, self._passwd)
                response = session.get(url, params=params, headers=headers, allow_redirects=True, verify=False)
                response.raise_for_status()
                self.logger.debug(f"Received response with status code: {response.status_code}")
                self._process_application_data(response.json())
        except requests.exceptions.RequestException as err:
            self.logger.error(f"Request error occurred: {err}")

    def _process_application_data(self, data: dict) -> None:
        """
        Processes application data and sends alerts based on the application state.
        @param data: A dictionary containing the YARN applications data.
        @return: None
        """
        self.logger.info('Configuring the alerting key based on application state ')
        for app in data['applications']:
            final_data = {
                "application_name": app["name"],
                "application_id": app["applicationId"],
                "start_time": app["startTime"],
                "state": app["state"],
                "progress": app["progress"],
                "cluster": self._cluster,
                "alerting_key": "no",
                "alerting_reason": "Application not finished or failed"
            }

            if app["state"] == "FINISHED":
                obj = ElkQuery(final_data["application_id"])
                final_data["end_time"] = app["endTime"]
                query_result = obj.result
                final_data["alerting_key"] = "yes" if query_result == 0 else "no"
                final_data[
                    "alerting_reason"] = "No completed log in the yarn logs" if query_result == 0 else "Application finished with completed log"
            elif app["state"] == "FAILED":
                final_data["alerting_key"] = "yes"
                final_data["alerting_reason"] = "Application got failed"
            elif app["state"] == "TEST":
                pass
            self.final_data_list.append(final_data)

    def _send_to_logstash(self):
        """
        Sends the given records to a Logstash instance.
        @return: None
        """
        logstash_url = 'http://{0}:{1}'.format(logstash_host, logstash_port)
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        try:
            self.logger.info(f"Sending data to Logstash at {logstash_url}")
            response = requests.put(logstash_url, data=json.dumps(self.final_data_list), headers=headers)
            response.raise_for_status()
        except requests.exceptions.HTTPError as err:
            self.logger.error(f"HTTP error occurred while sending data to Logstash: {err}")
            raise SystemExit(err)
        except requests.exceptions.RequestException as err2:
            self.logger.error(f"Request exception occurred while sending data to Logstash: {err2}")
            raise SystemExit(err2)
        else:
            self.logger.info("Successfully sent data to Logstash")
