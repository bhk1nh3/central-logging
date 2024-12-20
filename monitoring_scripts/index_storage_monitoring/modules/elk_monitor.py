"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import base64
import json
import requests
import sys
from config.config import *
from requests.auth import HTTPBasicAuth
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

    def _initialize_credentials(self) -> None:
        """
        Decodes the username and password from base64.
        @return:None
        @raises:requests.exceptions.RequestException: For any issues during the decoding.
        """
        try:
            self.user = str(base64.b64decode(user), "utf-8")
            self.passwd = str(base64.b64decode(password), "utf-8")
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
            response = requests.get(URL + '_cat/indices', params=param, headers=header,
                                    auth=HTTPBasicAuth(self.user, self.passwd),
                                    verify=cert)
            response.raise_for_status()  # Raise error for bad status codes
            logger.debug(f"Received response with status code {response.status_code}")
            self.raw_data = response.json()
            self._process_indices()

        except requests.exceptions.RequestException as e:
            logger.exception("Failed to fetch Elasticsearch indices information")
            raise e

    def _process_indices(self) -> None:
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
        for rec in self.raw_data:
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
        self.final_list = temp_list
        if index_conf:
            logger.info("Index application log size monitoring is enabled")
            self.final_list += self.calculate_app_log_size()
        self._send_to_logstash()

    def _get_app_doc_count(self, index: str, field: str) -> list:
        """
        Fetches the document count for each application in a given index.

        @param index: The name of the Elasticsearch index to query.
        @param field: The field to aggregate the document count by.
        @return: A list of buckets containing the application names and their respective document counts.
        """
        query = {
            "size": 0,
            "aggs": {
                "app-name": {
                    "terms": {
                        "field": field,
                        "size": 100000
                    }
                }
            }
        }
        url = URL + index + "/_search"
        try:
            response = requests.get(url, json=query, headers=header, auth=HTTPBasicAuth(self.user, self.passwd),
                                    verify=cert)
            response.raise_for_status()
            return response.json().get('aggregations', {}).get('app-name', {}).get('buckets', [])
        except requests.exceptions.RequestException as e:
            logger.error(f"Error fetching data from Elasticsearch: {e}")
            return []

    def _process_buckets(self, buckets: list, record: dict, size_per_document: float, index: str,
                         diff_doc_count: int) -> list:
        """
        Processes the application buckets to calculate the log size and other related metrics.

        @param buckets: The list of buckets containing application data.
        @param record: The record containing the actual storage size and document count for the index.
        @param size_per_document: The size of each document in bytes.
        @param index: The name of the index being processed.
        @param diff_doc_count: The difference in document count between the total and the aggregated count.
        @return: A list of results containing calculated application sizes and percentages.
        """
        results = []

        for bucket in buckets:
            bucket_size_bytes = round(bucket['doc_count'] * size_per_document, 2)
            percent_share = round((bucket_size_bytes / record['actual_storage_size_bytes']) * 100, 2)

            results.append({
                "monitor_name": "index_app_size",
                "app_name": bucket["key"],
                "doc_count": bucket["doc_count"],
                "app_size_bytes": bucket_size_bytes,
                "percent": percent_share,
                "index_name": index,
                "diff_doc_count": diff_doc_count,
                "total_index_size": record['actual_storage_size_bytes']
            })

        logger.info(f"Total percent: {sum(item['percent'] for item in results)}")
        logger.info(f"Total doc count: {sum(item['doc_count'] for item in results)}, "
                    f"cat indices count: {record['docs_count']}, difference count: {diff_doc_count}")
        return results

    def _find_record_by_index(self, index: str) -> dict:
        """
        Finds a record by index name from the raw data.

        @param index: The name of the index to find.
        @return: The record matching the index name or None if not found.
        """
        record = next((d for d in self.raw_data if d['index'] == index), None)
        if not record:
            logger.warning(f"No record found for index: {index}")
        return record

    def calculate_app_log_size(self) -> list:
        """
        Calculates the application log size for each index and aggregates the results.

        @return: A list of calculated results for each index including application sizes, percentages, and other metrics.
        """
        results = []

        for index, field in index_conf.items():
            record = self._find_record_by_index(index)
            if not record:
                continue

            size_per_document = record['actual_storage_size_bytes'] / int(record['docs_count'])
            buckets = self._get_app_doc_count(index, field)

            if buckets:
                diff_doc_count = sum(bucket['doc_count'] for bucket in buckets) - int(record['docs_count'])
                results.extend(self._process_buckets(buckets, record, size_per_document, index, diff_doc_count))
            else:
                logger.error(f"No data returned from Elasticsearch Aggregation API for index: {index}")
        return results

    def _send_to_logstash(self):
        """
        Sends the given records to a Logstash instance.
        @param output:The data to be sent to Logstash.
        @return: None
        """
        url = 'https://{0}:{1}'.format(logstash_host, logstash_port)
        headers = {"Content-Type": "application/json", "Accept": "application/json"}
        try:
            logger.info(f"Sending data to Logstash at {url}")
            response = requests.put(url, data=json.dumps(self.final_list), headers=headers, cert=(cert_path, key_path),
                                    verify=ca_path)
            response.raise_for_status()
        except requests.exceptions.HTTPError as err:
            logger.error(f"HTTP error occurred while sending data to Logstash: {err}")
            raise SystemExit(err)
        except requests.exceptions.RequestException as err2:
            logger.error(f"Request exception occurred while sending data to Logstash: {err2}")
            raise SystemExit(err2)
        else:
            logger.info("Successfully sent data to Logstash")
