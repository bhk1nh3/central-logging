"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import json

import requests
from utils.utils import *
logger = setup_logging()

warnings.filterwarnings('ignore')
header = {"Content-Type": "application/json", "Accept": "application/json"}


class TableauViewMonitor:
    """
    Class to monitor Tableau workbook view counts.

    This class handles:
    1. Fetching workbook and view count data from Tableau using API.
    2. Processing and calculating view counts.
    3. Sending the processed data to Logstash for monitoring.
    """

    def __init__(self, cluster_info: dict) -> None:
        """
        Initializes the TableauViewMonitor class.
        Parameters:
        -----------
        cluster_info : dict
            A dictionary containing cluster-related information such as token name, secret, and Tableau server details.
        Initializes cluster information, retrieves login credentials, sets up Tableau authentication,
        builds the login URL, and triggers the main workflow.
        """
        self._workbook_list = None
        self.__initialize_cluster_info(cluster_info)
        self._login_data = self._get_login_cred()
        self._tableau_auth = self._get_tableau_auth()
        self._build_login_url()
        self.__main_function()

    def __initialize_cluster_info(self, cluster_info: dict) -> None:
        """
        Initializes cluster-specific information for the TableauViewMonitor.
        Parameters:
        -----------
        cluster_info : dict
            A dictionary containing cluster details such as API token, server URL, and project names.
        """
        self._api_version = 3.12
        self._cluster = cluster_info['cluster']
        self._token_name = cluster_info['token_name']
        self._token_secret = cluster_info['token_secret']
        self._tableau_server = cluster_info['tableau_server']
        self._content_url = cluster_info['content_url']
        self._project_smt = cluster_info['smt_project']
        self._project_bi = cluster_info['bi_project']

    def _get_login_cred(self) -> dict:
        """
        Reads credentials from the `cred.json` file and formats them with the appropriate
        token name, token secret, and content URL.
        @returns: dict: A dictionary containing the formatted login credentials.
        """
        with open(get_cur_path() + "config/cred.json") as f:
            login_data = json.loads(f.read() % {
                "tokenname": self._token_name,
                "tokensecret": self._token_secret,
                "contentUrl": self._content_url
            })
        return login_data

    def _get_tableau_auth(self) -> dict:
        """
        Reads the Tableau authentication data from the `cred_store.json` file.
        @returns: dict: A dictionary containing the Tableau authentication token and site information.
        """
        with open(get_cur_path() + "config/cred_store.json") as f:
            return json.loads(f.read())

    def _build_login_url(self) -> None:
        """
        Constructs the login URL for the Tableau API using the server address and API version.
        @returns: None
        """
        self._login_url = f"{self._tableau_server}/api/{self._api_version}/auth/signin"

    def _build_query_allworkbooks_url(self) -> str:
        """
        Constructs the URL to query all workbooks for the specified projects on Tableau.
        @returns: str: The URL for querying all workbooks in the SMT and BI projects.
        """
        return f"{self._tableau_server}/api/{self._api_version}/sites/{self._site_id}/workbooks?filter=projectName:in:[{self._project_smt},{self._project_bi}]"

    def _build_query_workbook_info(self) -> str:
        """
        Constructs the URL to query detailed information for a specific workbook.
        @returns: str: The URL for fetching view information and usage statistics for the workbook.
        """
        return f"{self._tableau_server}/api/{self._api_version}/sites/{self._site_id}/workbooks/{self._workbook_id}/views?includeUsageStatistics=True"

    def _get_new_token_session(self) -> tuple:
        """
        Generates a new token and site ID by logging into the Tableau server using the API token.
        @returns: tuple: A tuple containing the new authentication token and site ID.
        If the login fails, returns (0, 0).
        """
        logger.info(f"Logging in to Tableau Server: {self._cluster}")
        try:
            response = requests.post(self._login_url, json=self._login_data, headers=header, verify=False)
            response.raise_for_status()  # Raise for HTTP errors
            data = response.json()
            logger.info(f"Successfully logged in to Tableau Server: {self._cluster}")
            return data['credentials']['token'], data['credentials']['site']['id']

        except (requests.exceptions.HTTPError, requests.exceptions.RequestException) as err:
            logger.error(f"Error occurred during login: {err}")
            return "None", "None"

    def _check_new_tableau_auth(self) -> tuple:
        """
        Checks for an existing Tableau authentication token and site ID.
        If available, returns them; otherwise, generates a new token and updates the stored credentials.
        @returns: tuple: A tuple containing the authentication token and site ID.
        """
        if self._tableau_auth[self._cluster]['token'] != "None" and self._tableau_auth[self._cluster]['site_id'] != "None":
            logger.info(f"Using existing auth token for cluster: {self._cluster}")
            return self._tableau_auth[self._cluster]['token'], self._tableau_auth[self._cluster]['site_id']
        else:
            token, site_id = self._get_new_token_session()
            self._tableau_auth[self._cluster]['token'] = token
            self._tableau_auth[self._cluster]['site_id'] = site_id
            # self._tableau_auth[self._cluster].update({'token': token or None, 'site_id': site_id or None})
            with open(get_cur_path() + "config/cred_store.json", "w") as f:
                json.dump(self._tableau_auth, f)
            return token, site_id

    def _get_all_workbooks(self) -> list:
        """
        Fetches all workbook information for the specified SMT and BI project.
        Logs the process, handles potential token expiration, and returns a list of workbooks.
        If an error occurs during the fetch, logs the error and returns an empty list.
        @returns: list: A list of workbooks in the SMT project, or an empty list if an error occurs.
        """
        logger.info(f"Starting to fetch all workbook information for cluster: {self._cluster}")
        self._query_all_workbooks_url = self._build_query_allworkbooks_url()
        self._api_cal_header = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "X-Tableau-Auth": self._temp_token
        }

        try:
            response = requests.get(self._query_all_workbooks_url, headers=self._api_cal_header, verify=False)
            response.raise_for_status()
            data = response.json()

            if 'Error' in data:
                # Handle token expiration or invalid token
                self._tableau_auth[self._cluster].update({'token': "None", 'site_id': "None"})
                print(self._tableau_auth[self._cluster])
                logger.warning(f"Token expired or invalid for cluster: {self._cluster}")
                return []
            if 'workbooks' not in data:
                logger.error(f"'workbooks' key not found in response: {data}")
                return []
            return data['workbooks']['workbook']
        except (requests.exceptions.HTTPError, requests.exceptions.RequestException) as err:
            logger.error(f"Error fetching workbooks: {err}")
            self._tableau_auth[self._cluster].update({'token': "None", 'site_id': "None"})
            print(self._tableau_auth[self._cluster])
            logger.warning(f"Token expired or invalid for cluster: {self._cluster}")
            return []


    def _get_all_views_count(self) -> int:
        """
        Fetches the total view count for all views in the specified workbook.
        Handles HTTP errors during the request and logs any issues encountered.
        If an error occurs, returns 0.
        @returns: int: The total view count across all views in the workbook.
        """
        self._query_workbook_info_url = self._build_query_workbook_info()

        try:
            response = requests.get(self._query_workbook_info_url, headers=self._api_cal_header, verify=False)
            response.raise_for_status()  # Raise an error for HTTP errors
            views = response.json().get('views', {}).get('view', [])
            return sum(int(view['usage']['totalViewCount']) for view in views)
        except (requests.exceptions.HTTPError, requests.exceptions.RequestException) as err:
            logger.error(f"Error fetching views count: {err}")
            return 0

    def _handle_empty_workbook_list(self) -> None:
        """
        Handles the scenario when no workbooks are found.
        Logs a warning about the absence of workbooks, refreshes the authentication token,
        and attempts to fetch the workbook list again using the new token.
        @returns: None
        """
        logger.warning("No workbooks found. Attempting to refresh token and fetch workbooks again.")
        self._temp_token, self._site_id = self._check_new_tableau_auth()
        logger.info(f"Got new token: {self._cluster} cluster token: {self._temp_token} and site ID: {self._site_id}")

        if self._site_id != "None":
            self._workbook_list = self._get_all_workbooks()

    def _aggregate_workbooks(self) -> dict:
        """
        Aggregates workbooks by base name, summing up view counts for different versions.
        @returns: dict of workbook summary
        """
        logger.debug("Starting workbook aggregation for cluster: %s", self._cluster)
        workbook_summary = {}

        for workbook in self._workbook_list:
            self._workbook_id = workbook['id']
            self._workbook_name = workbook['name']
            self._project_name = workbook['project']['name']
            webpageurl = workbook['webpageUrl']
            created_date = get_created_date(workbook['createdAt'])
            self._view_count = self._get_all_views_count()

            workbook_base, workbook_version = split_workbook_name(self._workbook_name)

            if workbook_base not in workbook_summary:
                workbook_summary[workbook_base] = {
                    "workbook_name": workbook_base,
                    "workbook_base": workbook_base,
                    "workbooks": {self._workbook_name: self._view_count},
                    "workbook_version": workbook_version,
                    "workbook_id": self._workbook_id,
                    "cluster": self._cluster,
                    "project_name": self._project_name,
                    "webpageUrl": webpageurl,
                    "created_date": created_date,
                    "view_count": self._view_count
                }
            else:
                if self._workbook_name in workbook_summary[workbook_base]["workbooks"]:
                    workbook_summary[workbook_base]["workbooks"][self._workbook_name] = max(
                        workbook_summary[workbook_base]["workbooks"][self._workbook_name], self._view_count
                    )
                else:
                    workbook_summary[workbook_base]["workbooks"][self._workbook_name] = self._view_count

                workbook_summary[workbook_base]["view_count"] = sum(
                    workbook_summary[workbook_base]["workbooks"].values()
                )

        logger.debug("Aggregation complete: %d workbooks processed.", len(workbook_summary))
        return workbook_summary

    def _merge_with_previous_data(self, workbook_summary: dict) -> list:
        """
        Merges aggregated workbook data with previous records and calculates daily counts.
        @returns: list of workbooks with its details
        """
        logger.debug("Merging aggregated data with previous records.")
        previous_data = load_previous_data(self._cluster)
        final_list = []

        for workbook_base, final in workbook_summary.items():
            if workbook_base in previous_data:
                self._previous_view_count = previous_data[workbook_base]['view_count']

                if final["workbook_base"] in previous_data:
                    final["view_count"] = max(final["view_count"], self._previous_view_count)
                else:
                    final["view_count"] += self._previous_view_count

                self._daily_count = final["view_count"] - self._previous_view_count
            else:
                self._daily_count = final["view_count"]
                self._previous_view_count = 0

            final["daily_count"] = self._daily_count
            final["previous_viewcount"] = self._previous_view_count

            self._update_previous_data(final)
            final_list.append(final)

        logger.debug(f"Final workbook summary (PDC format):\n{final_list}")
        return final_list

    def _process_workbooks(self) -> list:
        """
        function that processes workbooks by first aggregating them and then merging them with previous data.
        """
        logger.debug("Starting workbook processing.")
        workbook_summary = self._aggregate_workbooks()
        final_list = self._merge_with_previous_data(workbook_summary)
        logger.debug("Workbook processing completed.")
        return final_list

    def _update_previous_data(self, new_data: dict) -> None:
        """
        Updates the stored previous data with the newly processed workbook data.

        - If the workbook base exists in previous data, update its view count.
        - If the workbook name already exists, store the maximum view count.
        - Otherwise, add new workbooks under the correct base.

        @param new_data: dict - Processed workbook data to be stored.
        """
        previous_data = load_previous_data(self._cluster)

        workbook_base = new_data["workbook_base"]

        if workbook_base in previous_data:
            # Ensure previous data follows the correct structure
            if "workbooks" not in previous_data[workbook_base]:
                previous_data[workbook_base]["workbooks"] = {}

            # Merge view count updates
            for workbook_name, view_count in new_data["workbooks"].items():
                if workbook_name in previous_data[workbook_base]["workbooks"]:
                    previous_data[workbook_base]["workbooks"][workbook_name] = max(
                        previous_data[workbook_base]["workbooks"][workbook_name], view_count
                    )
                else:
                    previous_data[workbook_base]["workbooks"][workbook_name] = view_count

            # Recalculate total view count for the workbook base
            previous_data[workbook_base]["view_count"] = sum(
                previous_data[workbook_base]["workbooks"].values()
            )
        else:
            previous_data[workbook_base] = new_data

        write_to_previous_data(self._cluster, previous_data)

    def __main_function(self) -> None:
        """
        Executes the main workflow for monitoring Tableau workbooks.
        1. Obtains a new session token.
        2. Retrieves all workbooks for the SMT project.
        3. Calculates total view counts for all views.
        4. Writes data to JSON files.
        5. Checks for any changes in workbook versions and updates view counts accordingly.
        6. Updates previous data records.
        7. Sends the processed data to Logstash.
        """
        self._temp_token, self._site_id = self._check_new_tableau_auth()
        logger.info(f"{self._cluster} cluster token: {self._temp_token} and site ID: {self._site_id}")

        if self._site_id != "None":
            self._workbook_list = self._get_all_workbooks()

            if not self._workbook_list:
                self._handle_empty_workbook_list()

        if self._workbook_list:
            final_list = self._process_workbooks()
            logger.info(f"Processed workbooks: {final_list}")
            for final in final_list:
                log_data = final.copy()  # Avoid modifying the original

                workbooks = log_data.pop("workbooks", {})  # Remove workbooks dict
                if isinstance(workbooks, dict):
                    for i, (name, count) in enumerate(workbooks.items(), start=1):
                        log_data[f"workbook_{i}"] = name
                        log_data[f"view_count_{i}"] = count
                send_to_logstash(log_data)

