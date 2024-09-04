"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import requests
from requests.auth import HTTPBasicAuth
import base64
import json
from config.config import *
from utils.data_processing import *
from utils.size_conversion import *

logger = setup_logging()


class ELKMonitor:
    """
     1. Decode credentials for secure access.
     2. Retrieve and fetch Elasticsearch indices information.
     3. Process the retrieved data (filter indices, clean fields, and convert sizes).
     4. Transmit the processed data to Logstash for ingestion.
    """

    def __init__(self):
        """
        Initializes an instance of the class by setting up necessary credentials
        and fetching information about indices.
        """
        self._initialize_credentials()
        self._fetch_indices_info()

    def _initialize_credentials(self) -> None:
        """
        Decodes the username and password from base64.
        @return:None
        @raises:requests.exceptions.RequestException: For any issues during the decoding.
        """
        try:
            self.user = str(base64.b64decode(user), "utf-8")
            self.passwd = str(base64.b64decode(password), "utf-8")
            logger.info("Successfully decoded the credentials.")
        except Exception as e:
            logger.error(f"Error decoding credentials: {e}")

    def _fetch_indices_info(self) -> None:
        """
        Fetches Elasticsearch indices information from the Elastic API.
        Sends an HTTP GET request to retrieve indices data. Logs the status code and
        handles errors if the request fails. The data is passed to `__process_indices`.
        @returns:None
        @raises:requests.exceptions.RequestException: For any issues during the request.
        """
        logger.info("Fetching Elasticsearch indices information")
        try:
            response = requests.get(URL, params=param, headers=header, auth=HTTPBasicAuth(self.user, self.passwd),
                                    verify=cert)
            response.raise_for_status()  # Raise error for bad status codes
            logger.debug(f"Received response with status code {response.status_code}")
            data = response.json()
            self._process_indices(data)
        except requests.exceptions.RequestException as e:
            logger.exception("Failed to fetch Elasticsearch indices information")
            raise e

    def _process_indices(self, data) -> None:
        """
        Processes a list of Elasticsearch index records, filters them based on exclusion criteria,
        transforms relevant fields, and sends the processed data to Logstash.

        The function performs the following steps:
        1. Filters out records whose indices should be excluded based on the `exclude_index` function.
        2. For each valid record, converts storage sizes and renames certain fields.
        3. Removes unnecessary columns from the records.
        4. Sends the processed list of records to Logstash.

        @param data (list): A list of dictionaries, where each dictionary represents an Elasticsearch index record.
        @return: None
        """
        logger.info("Starting to process indices.")

        temp_list = []
        for rec in data:
            if exclude_index(rec["index"]):
                try:
                    rec['primary_shard'] = rec['pri']
                    rec['replica_shard'] = rec['rep']
                    rec['docs_count'] = rec['docs.count']
                    rec['docs_deleted'] = rec['docs.deleted']
                    rec['actual_storage_size_bytes'] = convert_size_byte(rec['store.size'])
                    rec['primary_storage_size_mb'] = convert_size_mb(rec['pri.store.size'])
                    rec['actual_storage_size_mb'] = convert_size_mb(rec['store.size'])
                    rec = delete_columns(rec)
                    temp_list.append(rec)
                    logger.debug(f"Processed and added item with index {rec.get('index', 'N/A')} successfully.")
                except Exception as e:
                    logger.error(f"Error processing item: {rec}. Error: {e}")
        logger.info(f"{len(temp_list)} records processed and ready for Logstash.")
        self._send_to_logstash(temp_list)

    def _send_to_logstash(self, output: list):
        """
        Sends the given records to a Logstash instance.
        @param output:The data to be sent to Logstash.
        @return: None
        """
        url = 'http://{0}:{1}'.format(logstash_host, logstash_port)
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        try:
            logger.info(f"Sending data to Logstash at {url}")
            response = requests.put(url, data=json.dumps(output), headers=headers)
            response.raise_for_status()
        except requests.exceptions.HTTPError as err:
            logger.error(f"HTTP error occurred while sending data to Logstash: {err}")
            raise SystemExit(err)
        except requests.exceptions.RequestException as err2:
            logger.error(f"Request exception occurred while sending data to Logstash: {err2}")
            raise SystemExit(err2)
        else:
            logger.info("Successfully sent data to Logstash")
