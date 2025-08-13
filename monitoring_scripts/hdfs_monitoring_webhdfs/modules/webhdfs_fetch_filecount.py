"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import json
import logging
import time
from typing import List, Dict

from .cluster_functions import Cluster
from .krb_functions import webhdfs_api_call


class WebHDFSFileCount:
    def __init__(self, cluster_name: str):
        """
        Initialize the HDFSManager with a cluster name.

        @param cluster_name: Name of the cluster.
        """
        self.logger = logging.getLogger(__name__)
        self.cluster_name = cluster_name
        self.cluster = Cluster(cluster_name)

    def parse_filecount_json_data(self, response) -> Dict:
        """
        Parse the JSON response to extract file count and space consumed information.

        @param response: The JSON response from a WebHDFS GETCONTENTSUMMARY API call.
        @return: Dictionary with file count and size (in MB).
        """
        try:
            json_data = response.json()
            file_size_mb = json_data.get('ContentSummary', {}).get('length', 0) / (2 ** 20)
            return {
                'file_count': json_data.get('ContentSummary', {}).get('fileCount', 0),
                'file_size_mb': file_size_mb
            }
        except json.decoder.JSONDecodeError as e:
            self.logger.error(f"Error decoding JSON response: {e}")
            return {}

    def webhdfs_fetch_filecount(self, directory_path: str, result_list: List[Dict], pipeline: str, db: str) -> List[
        Dict]:
        """
        Fetch file count and space usage from an HDFS directory using WebHDFS.

        @param directory_path: HDFS directory path.
        @param result_list: List to store the results.
        @param pipeline: Data pipeline name.
        @param db: Database associated with the pipeline.
        @return: List with file count and space usage.
        """
        MAX_RETRIES = 3
        for name_node in self.cluster.get_webhdfs_urls():
            retries = 0
            while retries <= MAX_RETRIES:
                self.logger.info(
                    f"Webhdfs filecount: Trying for cluster name node: {name_node}, with {retries} retries")
                response = webhdfs_api_call(name_node, directory_path, "?op=GETCONTENTSUMMARY")
                if response and response.status_code == 200:
                    result = self.parse_filecount_json_data(response)
                    result_list.append(result)
                    self.logger.info(f"Fetch File Count Record: {result}")
                    return result_list
                retries += 1
                time.sleep(2)
        return result_list
