"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import json
# import the required modules for tableau monitoring
import os
import warnings
from datetime import datetime
from sys import platform
from threading import Thread

import pytz
import requests
import yaml

warnings.filterwarnings('ignore')
header = {"Content-Type": "application/json", "Accept": "application/json"}


class Tableau_View_Monitor:
    """
    Initialization of Tableau_View_Monitor
    :param cluster_info: information of the cluster
    """

    def __init__(self, cluster_info) -> None:
        self.__initialize_cluster_info(cluster_info)
        self._login_data = self.__get_login_cred()
        self._tableau_auth = self.__get_tableau_auth()
        self.__build_login_url()
        self.__main_function()

    def __initialize_cluster_info(self, cluster_info: dict) -> None:
        """
        Define the class varaibles based on cluster
        """
        self._api_version = 3.12
        self._cluster = cluster_info['cluster']
        self._token_name = cluster_info['token_name']
        self._token_secret = cluster_info['token_secret']
        self._tableau_server = cluster_info['tableau_server']
        self._content_url = cluster_info['content_url']
        self._project_name = cluster_info['project_name']

    def __get_login_cred(self) -> dict:
        """
        For logging into the Tableau Server passing
        API token into json data based on cluster
        """

        with open(get_cur_path() + "cred.json") as f:
            login_data = json.loads(f.read() % {"tokenname": self._token_name, "tokensecret": self._token_secret,
                                                "contentUrl": self._content_url})
            return login_data

    def __get_tableau_auth(self) -> dict:
        """
        For logging into the Tableau Server passing
        API token into json data based on cluster
        """

        with open(get_cur_path() + "cred_store.json") as f:
            login_data = json.loads(f.read())
            print(login_data)
            return login_data

    def __build_login_url(self) -> None:
        """
        Construct the login URL for Tableau server
        """
        self._login_url = "{}/api/{}/auth/signin".format(self._tableau_server, self._api_version)

    def __build_query_allworkbooks_url(self) -> str:
        """
        Construct the URL for query all the workbooks of the cluster from Tableau server
        """
        return "{0}/api/{1}/sites/{2}/workbooks?filter=projectName:eq:{3}".format(self._tableau_server,
                                                                                  self._api_version, self._site_id,
                                                                                  self._project_name)

    def __build_query_workbook_info(self) -> str:
        """
        Construct the URL for query the workbooks detailed inforamtion from Tableau server
        """
        return "{0}/api/{1}/sites/{2}/workbooks/{3}/views?includeUsageStatistics=True".format(self._tableau_server,
                                                                                              self._api_version,
                                                                                              self._site_id,
                                                                                              self._workbook_id)

    def __get_new_token_session(self) -> tuple:
        """
        Generates a new token when login into Tableau server using API token
        """
        print("Logging in to Tableau Server : {}".format(self._cluster))
        try:
            response = requests.post(self._login_url, data=json.dumps(self._login_data), headers=header, verify=False)
        except Exception as e:
            print(e)
            return 0, 0
        else:
            data = json.loads(response.content)
            print(data)
            return data['credentials']['token'], data['credentials']['site']['id']

    def __get_all_workbooks(self) -> list:
        """
        Fetch all workbook information of the SMT project
        """
        print("Starting to fetch all workbook information : {}".format(self._cluster))

        self._query_all_workbooks_url = self.__build_query_allworkbooks_url()
        self._api_cal_header = {"Content-Type": "application/json", "Accept": "application/json",
                                "X-Tableau-Auth": self._temp_token}
        reuturn_value = []
        try:
            response = requests.get(self._query_all_workbooks_url, headers=self._api_cal_header, verify=False)
        except Exception as e:
            print(e)
        else:
            data = json.loads(response.content)
            print(data)
            if 'error' in data.keys():
                self._tableau_auth[self._cluster]['token'] = "None"
                self._tableau_auth[self._cluster]['site_id'] = "None"
                print(self._tableau_auth[self._cluster]['token'], self._tableau_auth[self._cluster]['site_id'])
                return reuturn_value
            else:
                reuturn_value = data['workbooks']['workbook']
                return reuturn_value

    def __get_all_views_count(self) -> int:
        """
        Fetch workbook view count information for all the views present in workbook
        """
        self._query_workbook_info_url = self.__build_query_workbook_info()

        try:
            response = requests.get(self._query_workbook_info_url, headers=self._api_cal_header, verify=False)
        except Exception as e:
            print(e)
        else:
            views_list = 0
            data = json.loads(response.content)
            views = data['views']['view']

            """
            Calculate the total view count of the workbook
            by adding all the views count of workbook
            """
            for view in views:
                views_list += int(view['usage']['totalViewCount'])
            return views_list

    def __check_new_tableau_auth(self):
        token, site_id = "", ""
        if self._tableau_auth[self._cluster]['token'] != "None" and self._tableau_auth[self._cluster][
            'site_id'] != "None":
            print("****************************************************", self._tableau_auth[self._cluster]['token'],
                  self._tableau_auth[self._cluster]['site_id'])
            return self._tableau_auth[self._cluster]['token'], self._tableau_auth[self._cluster]['site_id']
        else:
            token, site_id = self.__get_new_token_session()
            self._tableau_auth[self._cluster]['token'] = token
            self._tableau_auth[self._cluster]['site_id'] = site_id
            with open(get_cur_path() + "cred_store.json", "w") as f:
                login_data = json.dump(self._tableau_auth, f)
            print("-----------------------------------", token, site_id)
            return token, site_id

    def __load_previous_data(self) -> dict:
        """
        Load previous workbook data from a file
        """
        try:
            with open(get_cur_path() + f"{self._cluster}_workbook_data.json", "r") as f:
                return json.load(f)
        except FileNotFoundError:
            return {}

    def __update_previous_data(self, data: dict) -> None:
        """
        Update the file with the new workbook data
        """
        with open(get_cur_path() + f"{self._cluster}_workbook_data.json", "w") as f:
            json.dump(data, f)

    @staticmethod
    def __get_last_upadted(last_updated) -> str:
        """
        Returns the last updated time in the IST time format
        """
        return datetime.fromisoformat(last_updated.replace("Z", "+00:00")).astimezone(
            pytz.timezone('Asia/Kolkata')).strftime('%Y-%m-%d %H:%M:%S')

    def __main_function(self) -> None:
        """
        Main Function:
        1. Get a new session token in the result of login url
        2. Fetch all the workbook of the SMT project
        3. Fetch view count information for all views & calculate the total views
        4. write full data into the json files
        5.check if any work book name version is changed , if yes sum the view count of both workbook name
        6.update the json files
        7. Send the data to logstash
        """
        final_list = []
        self._temp_token, self._site_id = self.__check_new_tableau_auth()
        print("{} cluster token{} and siteid {}".format(self._cluster, self._temp_token, self._site_id))
        if self._site_id != "None":
            self._workbook_list = self.__get_all_workbooks()
            print(self._workbook_list)
            if len(self._workbook_list) <= 0:
                print("length of records :", len(self._workbook_list))
                self._temp_token, self._site_id = self.__check_new_tableau_auth()
                print("Got new token: {} cluster token{} and siteid {}".format(self._cluster, self._temp_token,
                                                                               self._site_id))
                if self._site_id != "None":
                    self._workbook_list = self.__get_all_workbooks()

        if len(self._workbook_list) > 0:
            previous_data = self.__load_previous_data()
            for workbook in self._workbook_list:
                final = {}
                self._workbook_id = workbook['id']
                self._workbook_name = workbook['name']
                webpageUrl = workbook['webpageUrl']
                lastupdated = self.__get_last_upadted(workbook['updatedAt'])
                self._view_count = self.__get_all_views_count()

                if '_' in self._workbook_name:
                    workbook_parts = self._workbook_name.rsplit('_', 1)
                    workbook_base = workbook_parts[0]
                    workbook_version = workbook_parts[1]
                else:
                    workbook_base = self._workbook_name
                    workbook_version = None

                # Check if the workbook is in the previous data
                if workbook_base in previous_data:
                    # Check if the versions match
                    if workbook_version == previous_data[workbook_base]['workbook_version']:
                        self._view_count = max(self._view_count, previous_data[workbook_base]['view_count'])
                    else:
                        self._view_count += previous_data[workbook_base]['view_count']

                final = {
                    "workbook_name": self._workbook_name,
                    "workbook_base": workbook_base,
                    "workbook_version": workbook_version,
                    "workbook_id": self._workbook_id,
                    "cluster": self._cluster,
                    "project_name": self._project_name,
                    "webpageUrl": webpageUrl,
                    "last_updated": lastupdated,
                    "view_count": self._view_count
                }
                final_list.append(final)
            print(final_list)
            # Update the previous data file
            self.__update_previous_data(
                {item['workbook_base']: {'workbook_version': item['workbook_version'],
                                         'workbook_name': item['workbook_name'], 'view_count': item['view_count'],
                                         'cluster': item['cluster']} for item in final_list})

            response = senddata_to_logstash(final_list)

            if response.status_code == 200:
                print("Successfully ingested data into logstash -", self._cluster)
            else:
                print("Not able to send the data to logstash")


def senddata_to_logstash(data: list) -> int:
    """
        Sends the output data to logstash server using REST API
    """
    host, port = get_logstash_info()
    url = 'http://{0}:{1}'.format(host, port)
    print("Sending data to logstash")

    try:
        response = requests.put(url, data=json.dumps(data), headers=header)
        response.raise_for_status()
    except requests.exceptions.HTTPError as err:
        raise SystemExit(err)
    except requests.exceptions.RequestException as err2:
        raise SystemExit(err2)
    return response


def get_cur_path() -> str:
    """
    Return the current directory path based on platform
    """
    if platform != "win32":
        path = str(os.path.abspath(os.getcwd())) + "/"
    else:
        path = str(os.path.dirname(__file__)) + "\\"
    return path


def get_logstash_info():
    filepath = get_cur_path() + "configuration.yml"
    with open(filepath, 'r') as file:
        clusters_data = yaml.safe_load(file)
    return clusters_data['logstash_host'], clusters_data['logstash_port']


def get_yaml_config() -> list:
    """
        Reading the below details from configuration yaml file
        tableau information for specific cluster
    """
    filepath = get_cur_path() + "configuration.yml"
    with open(filepath, 'r') as file:
        clusters_data = yaml.safe_load(file)
    return clusters_data['clusters']


if __name__ == "__main__":

    """
    Fetch all the cluster information
    Initiating Tableau_View_Monitor class for all the clusters
    And for parallel execution using Multithreading
    """
    clusters_info = get_yaml_config()
    threads = []
    for cluster_detail in clusters_info:
        process = Thread(target=Tableau_View_Monitor, args=[cluster_detail])
        process.start()
        threads.append(process)

    for process in threads:
        process.join()
