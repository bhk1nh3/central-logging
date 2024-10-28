"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import time
import re
from datetime import datetime, timedelta

from modules.cluster_functions import *
from utils.utils import get_yaml_config
from modules.path_handlers import *
from modules.teams_message_builder import *

logger = setup_logging()


class MergerTmpMonitor:
    """
    Initializes the MergerTmpMonitor class for monitoring HDFS paths in the specified cluster.
    """

    def __init__(self, cluster):
        """
        Initializes the MergerTmpMonitor for the given cluster.
        @param cluster: The name of the cluster to monitor.
        """
        self.cluster = Cluster(cluster)
        self.cluster_name = cluster
        self.records = []

    def _get_paths_data(self, directory_path: str, record: dict):
        """
        Attempts to fetch data from the HDFS path by calling WebHDFS. Retries twice on failure per name node.
        Updates the record and appends it to `self.records` in case of failure.
        @param directory_path: The HDFS directory path to fetch data from.
        @param record: The record to update and append in case of failure.
        @return: The response JSON from the API call or None if the request fails.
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
        @param full_path: The original full HDFS path to fetch data from.
        @param pipeline: The pipeline associated with the data being processed.
        @param record: The record to update with results from the fetch operation.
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

    def _analyze_files(self, location: str, file_statuses: dict, pipeline: str, record: dict):
        """
        Processes files and directories from the HDFS location, handling directories with date/year
        in their name and recursively processing other directories.
        @param location: The HDFS location to analyze files and directories.
        @param file_statuses: The file statuses retrieved from the HDFS location.
        @param pipeline: The pipeline associated with the data being processed.
        @param record: The record to update with results from the analysis.
        """
        def update_record_and_log_error(path: str, e: Exception = None):
            if e:
                logger.error(f"Error processing {path}: {str(e)}")
            record.update({
                'alerting_key': 'yes',
                'alerting_reason': 'No partition created for the HDFS path',
                'final_location': 'None'
            })
            self.records.append(record)

        for file in file_statuses['FileStatus']:
            path_suffix = file['pathSuffix']
            if path_suffix in ['_spark_metadata', 'success']:
                logger.info(f"Ignoring path: {path_suffix}")
                continue

            full_path = f"{location}/{path_suffix}"
            if re.search(r'\d{4}', path_suffix):
                try:
                    self._fetch_tmp_folder(full_path, pipeline, record.copy())
                except Exception as e:
                    update_record_and_log_error(full_path, e)
                return

            if file['type'] == 'DIRECTORY':
                try:
                    result = self._get_paths_data(full_path, record)
                    if result:
                        self._analyze_files(full_path, result['FileStatuses'], pipeline, record.copy())
                except Exception as e:
                    update_record_and_log_error(full_path, e)

            time.sleep(2)

    def _send_to_teams(self, records: list):
        """
        Sends monitoring records to a Microsoft Teams channel via a webhook.

        @param records: The list of monitoring records to be sent to Teams.
        """
        config = get_yaml_config("config/hdfs_paths.yaml")
        workflow_link, proxy = config.get('workflow_link'), config.get('PROXIES')
        MAX_SIZE_BYTES = 25000  # 25 KB

        grouped_records = group_records_by_pipeline_and_cluster(records)
        reports = create_reports(grouped_records, MAX_SIZE_BYTES)
        send_reports_to_teams(reports, workflow_link, proxy)



