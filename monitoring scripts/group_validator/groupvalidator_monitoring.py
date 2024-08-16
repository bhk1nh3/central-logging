"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import base64
import json
import os
import warnings
from sys import platform
from threading import Thread

import pendulum
import requests
import yaml
from requests.auth import HTTPBasicAuth

from config import *

warnings.filterwarnings('ignore')

from elk_query import Elk_Query


class GroupValidatorMonitor:

    def __init__(self, clus_info: dict) -> None:
        self._cluster = clus_info["cluster"]
        self._host = clus_info["host"]
        self._cluster_name = clus_info["cluster_name"]
        self._tz = clus_info["time_zone"]
        self.__get_technical_cred()
        self.__initialize_credentials()
        self.__get_applications()

    def __get_technical_cred(self) -> None:
        """
        Loads technical credentials from a YAML file and assigns them to the instance variable `_cred`.

        This method constructs the path to the `credentials.yml` file based on the current platform
        (Windows or non-Windows), reads the file, and extracts the credentials.

        """
        if platform != "win32":
            cred_path = str(os.path.abspath(os.getcwd())) + "/"
        else:
            cred_path = str(os.path.dirname(__file__)) + "\\"
        filepath = cred_path + "credentials.yml"

        with open(filepath, 'r') as file:
            credconnfig = yaml.safe_load(file)
        self._cred = credconnfig['credentials']

    def __initialize_credentials(self) -> None:
        """
            Decoding the username and password which is using for connection
        """
        self._user = str(base64.b64decode(self._cred['user']), "utf-8")
        self._passwd = str(base64.b64decode(self._cred['password']), "utf-8")

    def __get_time(self) -> str:
        """
        Retrieves the current local time in the specified timezone and returns the time one hour prior in ISO 8601 format.

        This method uses the `pendulum` library to get the current local time in the timezone specified by the instance variable `_tz`.
        It then calculates the time one hour before the current time and returns it in ISO 8601 string format.

        """
        local_time = pendulum.now(self._tz)
        start_time_in_tz = local_time.subtract(hours=1).to_iso8601_string()
        print(local_time, start_time_in_tz)
        return start_time_in_tz

    def __get_required_data(self, data: dict) -> None:
        """
         Processes application data to generate and send alerts based on the application state.
         if the application state is finished then it checks from the completed log in the ELK.
        """
        for app in data['applications']:
            application_state = app["state"]
            self.final = {
                "application_name": app["name"],
                "application_id": app["applicationId"],
                "start_time": app["startTime"],
                "state": application_state,
                "progress": app["progress"],
                "cluster": self._cluster,
                "alerting_key": "no",  # Default value
                "alerting_reason": "Application not finished or failed"  # Default value
            }

            if application_state == "FINISHED":
                self.final["end_time"] = app["endTime"]
                query_result = Elk_Query(self.final["application_id"]).result
                if query_result == 0:
                    self.final["alerting_key"] = "yes"
                    self.final["alerting_reason"] = "No completed log in the yarn logs"
                else:
                    self.final["alerting_key"] = "no"
                    self.final["alerting_reason"] = "Application finished with completed log"
            elif application_state == "FAILED":
                self.final["alerting_key"] = "yes"
                self.final["alerting_reason"] = "Application got failed"

            print(self.final)
            self.__senddata_to_logstash(self.final)

    def __senddata_to_logstash(self, data: dict):
        """
            Sends the output data to logstash server using REST API
        """
        url = 'http://{0}:{1}'.format(logstash_host, logstash_port)
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        # print(self._records)
        try:
            response = requests.put(url, data=json.dumps(data), headers=headers)
            response.raise_for_status()
        except requests.exceptions.HTTPError as err:
            raise SystemExit(err)
        except requests.exceptions.RequestException as err2:
            raise SystemExit(err2)
        print(response)
        return response

    def __get_applications(self) -> None:
        """
        Fetches YARN applications data from the specified cluster and processes it.
        This method constructs the URL and parameters required to query the YARN
        applications, sends the HTTP GET request, and processes the retrieved data
        by calling the `__get_required_data` method.
        """
        start_time = self.__get_time()
        params = {
            "filter": f"user=t_mes_qdata_proc AND name={self._cluster_name}-proc-nmdp-qdb-group-validator",
            "from": start_time
        }
        url = f"https://{self._host}:{str(port)}{basic_url}/{self._cluster_name}/services/YARN/yarnApplications"
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        try:
            with requests.Session() as session:
                session.auth = (self._user, self._passwd)
                get_content = session.get(url, params=params, headers=headers,
                                          auth=HTTPBasicAuth(self._user, self._passwd),
                                          allow_redirects=True, verify=False)
                data = get_content.json()
                self.__get_required_data(data)
        except requests.exceptions.HTTPError as err:
            print(f"HTTP error occurred: {err}")
        except requests.exceptions.RequestException as err2:
            print(f"Request exception occurred: {err2}")
        except Exception as err3:
            print(f"An error occurred: {err3}")


if __name__ == "__main__":
    """
    Fetch the required informtaion for all the clusters
    Separate threads created for separate cluster
    """
    threads = []
    for cluster_detail in clusters_info:
        process = Thread(target=GroupValidatorMonitor, args=[cluster_detail])
        process.start()
        threads.append(process)
        continue

    for process in threads:
        process.join()
