"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import sys
import time
import re
import pandas as pd
import requests
from datetime import datetime, timedelta

from modules.cluster_functions import Cluster
from config.logging_setup import setup_logging
from modules.krb_functions import webhdfs_api_call
from modules.utils import get_yaml_config

logger = setup_logging()


class MergerTmpMonitor:
    """
    Initializes the MergerTmpMonitor class for monitoring HDFS paths in the specified cluster.
    """

    def __init__(self, cluster):
        """
        Initializes the MergerTmpMonitor for the given cluster.
        Attributes:
            cluster (Cluster): Cluster object for managing HDFS operations.
            cluster_name (str): Name of the cluster.
            records (list): List to store monitoring records.
        """
        self.cluster = Cluster(cluster)
        self.cluster_name = cluster
        self.records = []

    def _get_paths_data(self, directory_path: str, record: dict):
        """
        Attempts to fetch data from the HDFS path by calling WebHDFS. Retries twice on failure per name node.
        Updates the record and appends it to `self.records` in case of failure.
        """
        record.update({
            'alerting_key': 'yes',
            'alerting_reason': 'No partition created for the HDFS path',
            'final_location': 'None'
        })

        for name_node in self.cluster.get_webhdfs_urls():
            for retries in range(2):
                print(f"Trying cluster {self.cluster_name}, name node: {name_node}, retry {retries + 1}")
                response = webhdfs_api_call(name_node, directory_path, "?op=LISTSTATUS")

                if response.status_code == 200:
                    return response.json()

                self.records.append(record)
                time.sleep(2)

        print(f"Failed to get data for {directory_path}. Max retries exceeded.")
        self.records.append(record)
        return None

    def _fetch_tmp_folder(self, full_path: str, pipeline: str, record: dict):
        """
        Fetches and processes data from the HDFS path by modifying the folder path to reflect
        the current date, year, and month, and checks for the presence of a 'tmp' folder.

        @returns: None.
                  Updates the record and appends it to `self.records`.

        Workflow:
            - Modifies the full path to use the current date, year, and month.
            - Fetches data for the modified path using `_get_paths_data`.
            - Checks for the existence of a 'tmp' folder in the results.
            - Updates the record based on whether the 'tmp' folder is found and appends it to `self.records`.
        """
        date_two_days_ago = (datetime.now() - timedelta(days=2)).strftime('%Y-%m-%d')
        current_year = datetime.now().year
        current_month = datetime.now().strftime('%Y-%m')

        modified_path = re.sub(r'date=\d{4}-\d{2}-\d{2}|year=\d{4}|_month=\d{4}-\d{2}',
                               lambda m: f"date={date_two_days_ago}" if "date" in m.group(0)
                               else f"year={current_year}" if "year" in m.group(0)
                               else f"_month={current_month}",
                               full_path)

        record.update({
            'location': modified_path,
            'final_location': modified_path,
            'date': date_two_days_ago
        })
        logger.info(f"Fetching data for modified path: {modified_path}")

        try:
            response = self._get_paths_data(modified_path, record)
            if response:
                found_tmp = False
                final_location = None

                for file_status in response.get('FileStatuses', {}).get('FileStatus', []):
                    path_suffix = file_status['pathSuffix']
                    if 'tmp' in path_suffix:
                        found_tmp = True
                        final_location = f"{modified_path}/{path_suffix}"
                        break

                if not found_tmp and response.get('FileStatuses', {}).get('FileStatus'):
                    final_location = f"{modified_path}/{response['FileStatuses']['FileStatus'][0]['pathSuffix']}"

                record.update({
                    'alerting_key': 'yes' if found_tmp else 'no',
                    'alerting_reason': 'Temporary work folder found in the path' if found_tmp else 'No tmp folder',
                    'final_location': final_location or record['final_location']
                })

                self.records.append(record)

        except Exception as e:
            logger.error(f"Error fetching data for {modified_path}: {str(e)}")
            record.update({
                'alerting_key': 'yes',
                'alerting_reason': 'No partition created for the HDFS path',
                'final_location': 'None'
            })
            self.records.append(record)

    def _process_files(self, location: str, file_statuses: dict, pipeline: str, record: dict):
        """
        Processes files and directories from the HDFS location, handling directories with date/year
        in their name and recursively processing other directories.

        @returns: None.
                  Updates the record and appends it to `self.records`.

        Workflow:
            - Skips paths like '_spark_metadata' and 'success'.
            - If a path contains a date or year, processes it using `_fetch_tmp_folder`.
            - Recursively processes subdirectories, fetching their data and processing files within.
            - Handles errors by updating the record and appending it to `self.records`.
        """
        for file in file_statuses['FileStatus']:
            path_suffix = file['pathSuffix']

            if path_suffix in ['_spark_metadata', 'success']:
                logger.info(f"Ignoring special path: {path_suffix}")
                continue

            full_path = f"{location}/{path_suffix}"

            if re.search(r'\d{4}', path_suffix):
                logger.info(f"Found directory with date/year: {full_path}")
                try:
                    self._fetch_tmp_folder(full_path, pipeline, record.copy())
                except Exception as e:
                    logger.error(f"Error processing path with date/year: {full_path} - {str(e)}")
                    record.update({
                        'alerting_key': 'yes',
                        'alerting_reason': 'No partition created for the HDFS path',
                        'final_location': 'None'
                    })
                    self.records.append(record)
                return

            elif file['type'] == 'DIRECTORY':
                logger.info(f"Recursively processing subdirectory: {full_path}")
                try:
                    result = self._get_paths_data(full_path, record)
                    if result:
                        self._process_files(full_path, result['FileStatuses'], pipeline, record.copy())
                except Exception as e:
                    logger.error(f"Error processing subdirectory {full_path}: {str(e)}")
                    record.update({
                        'alerting_key': 'yes',
                        'alerting_reason': 'No partition created for the HDFS path',
                        'final_location': 'None'
                    })
                    self.records.append(record)

            time.sleep(2)

    def _send_to_teams(self, records: list):
        """
        Sends monitoring records to a Microsoft Teams channel via a webhook.
        @returns:None.
                 Logs the status of the message sent to Teams.
        Workflow:
            - Filters records for those indicating a found 'tmp' folder and other alerting records.
            - Converts the filtered records into Markdown tables.
            - Constructs a message containing the summaries of both types of records.
            - Sends the message to the Teams channel via the configured webhook URL.
            - Logs the response status from the Teams webhook.
        """
        workflow_link = get_yaml_config("config/hdfs_paths.yaml").get('workflow_link')
        proxy = get_yaml_config("config/hdfs_paths.yaml").get('PROXIES')
        MAX_SIZE_BYTES = 25000  # 25 KB

        grouped_records = {}
        for record in records:
            pipeline, cluster = record['pipeline'], record['cluster']
            grouped_records.setdefault(pipeline, {}).setdefault(cluster, []).append(record)

        full_message_text, reports = "<strong>MERGER TMP WORK FOLDER MONITORING</strong>\n\n", []

        def calculate_size(text):
            """Returns the size of the text in bytes."""
            return sys.getsizeof(text.encode('utf-8'))

        for pipeline, clusters in grouped_records.items():
            for cluster, records in clusters.items():
                tmp_folder_records = pd.DataFrame([r for r in records if r['alerting_key'] == 'yes' and r[
                    'alerting_reason'] == 'Temporary work folder found in the path'])
                other_alerting_records = pd.DataFrame([r for r in records if r['alerting_key'] == 'yes' and r[
                    'alerting_reason'] != 'Temporary work folder found in the path'])

                tmp_folder_table = tmp_folder_records.drop(columns=['pipeline', 'cluster', 'alerting_key'],
                                                           errors='ignore').to_markdown(index=False,
                                                                                        tablefmt="grid") if not tmp_folder_records.empty else ""
                other_alerting_table = other_alerting_records.drop(columns=['pipeline', 'cluster', 'alerting_key'],
                                                                   errors='ignore').to_markdown(index=False,
                                                                                                tablefmt="grid") if not other_alerting_records.empty else ""

                message_chunk = (f"<strong>Pipeline: {pipeline}</strong>\n\n"
                                 "---------------------------------------------------------\n\n"
                                 f"<strong>Cluster: {cluster}</strong>\n\n"
                                 f"**Records Summary for TMP Worker folder**:\n\n{tmp_folder_table}\n\n"
                                 f"**Records Summary for ERROR Paths**:\n\n{other_alerting_table}\n\n"
                                 "--------------\n\n"if tmp_folder_table or other_alerting_table else "")

                if calculate_size(full_message_text + message_chunk) > MAX_SIZE_BYTES:
                    reports.append(full_message_text)
                    full_message_text = ""

                full_message_text += message_chunk

        if full_message_text.strip():
            reports.append(full_message_text)

        for idx, report in enumerate(reports, 1):
            message = {
                "text": f"<strong>Report {idx}\n\n"
                        "--------------\n\n"
                        f"{report}\n"
            }
            try:
                response = requests.post(workflow_link, json=message, proxies=proxy)
                logger.info(
                    f"Message successfully sent to Teams: {response.status_code}" if response.status_code == 200 else f"Failed: {response.status_code} - {response.text}")
            except Exception as e:
                logger.error(f"Exception: {str(e)}")

