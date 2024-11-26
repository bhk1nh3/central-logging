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

import pendulum

from .cluster_functions import Cluster
from .krb_functions import get_latest_filename
from .utils import get_yaml_config


class WebHDFSFileTime:
    """
    This class provides functionalities related to processing file timestamps
    from HDFS specifically for WebHDFS.
    """

    def __init__(self, cluster_name: str):
        """
        Initialize the WebHDFSFileTime with a cluster name.

        @param cluster_name: Name of the cluster.
        """
        self.logger = logging.getLogger(__name__)
        self.cluster = Cluster(cluster_name)
        self.cluster_name = cluster_name

    def get_timezone(self, milliseconds: int) -> str:
        """
        Convert milliseconds timestamp to formatted local time based on cluster timezone.

        @param milliseconds: Timestamp in milliseconds.
        @return: Formatted local time based on the cluster's timezone.
        """
        self.logger.info(f"Converting timestamp {milliseconds} for cluster: {self.cluster_name}")
        timezone = self.cluster.get_timezone()
        dt_local_time = pendulum.from_timestamp(milliseconds / 1000.0, tz='UTC').in_tz(timezone)
        formatted_time = dt_local_time.format('YYYY-MM-DD HH:mm:ss')
        self.logger.info(f"Converted time: {formatted_time}")
        return formatted_time

    def get_latency(self, pipeline: str, directory_path: str) -> int:
        """
        Retrieves the latency value for a specific pipeline and cluster.

        @param pipeline: The name of the pipeline.
        @param directory_path: The directory path for latency configuration.
        @return: Latency in minutes.
        """
        path = "config/latency_paths.yaml"
        latency_paths = get_yaml_config(path)
        temp_key = f"{pipeline}|{self.cluster_name}|{directory_path}"

        # Default latency values
        if pipeline == "matdb":
            latency = 1440
        else:
            latency = 60

        # Check for the latency path in the YAML configuration
        if temp_key in latency_paths:
            latency = latency_paths[temp_key]
        else:
            self.logger.error(f"Latency key '{temp_key}' not found in latency_paths.yaml. Using default: {latency}.")

        self.logger.info(f"Latency for pipeline {pipeline} and cluster {self.cluster_name}: {latency}")
        return latency

    def get_time_difference(self, modified_time: int) -> (int, int, str):
        """
        Calculate the time difference between the modification time and the current time of the cluster.

        @param modified_time: The timestamp of the modification time in milliseconds.
        @return: Tuple with time difference in minutes, current cluster time in milliseconds, and formatted time.
        """
        current_cluster_ms = self.cluster.get_cur_local_timestamp().int_timestamp * 1000
        current_cluster_format = self.get_timezone(current_cluster_ms)
        time_diff = round(abs(current_cluster_ms - modified_time) / 60000)
        self.logger.info(f"Time difference for cluster {self.cluster_name}: {time_diff} minutes")
        return time_diff, current_cluster_ms, current_cluster_format

    def parse_time_json_data(self, response: dict, pipeline: str, db: str, location: str) -> dict:
        """
        Parse JSON data from a WebHDFS LISTSTATUS response to extract information about the most recent file.

        @param response: The JSON response from a WebHDFS API call.
        @param pipeline: The name of the data pipeline.
        @param db: The database associated with the pipeline.
        @param location: The HDFS path location.
        @return: A dictionary containing information about the most recent file in the directory.
        """
        recent_file_info = {}
        try:
            modified_time_milliseconds = response.get("modificationTime", 0)
            self.logger.info(f"Modified time milliseconds: {modified_time_milliseconds}")

            # Calculate time difference and formats
            time_diff, cluster_time_millisecond, cluster_time_format = self.get_time_difference(modified_time_milliseconds)
            time_format = self.get_timezone(modified_time_milliseconds)
            self.logger.info(f"Time format: {time_format}")

            # Get latency for the pipeline
            latency = self.get_latency(pipeline, response.get('location', ''))
            self.logger.info(f"Latency: {latency}")
            filename = response.get('pathSuffix', '').rsplit('/', 1)[0]
            recent_file_info = {
                "pathsuffix": response.get("pathSuffix", ""),
                "modified_time_milliseconds": modified_time_milliseconds,
                "recent_updated": time_format,
                "cluster_time_millisecond": cluster_time_millisecond,
                "current_plant_time": cluster_time_format,
                "type": response.get("type", ""),
                "filename": filename,
                "full_path": f"{response.get('pathSuffix', '')}",
                "time_diff_min": time_diff,
                "pipeline": pipeline,
                "location": f"{location}",
                "database": db,
                "latency": latency,
                "cluster": self.cluster_name
            }
        except json.decoder.JSONDecodeError as e:
            self.logger.error(f"Error decoding JSON response: {str(e)}")
        return recent_file_info

    def webhdfs_fetch_time(self, directory_path: str, result_list: list, pipeline: str, db: str) -> list:
        """
        Execute LISTSTATUS to fetch path information, parse the response, and append the result to a list.

        @param directory_path: The HDFS directory path for the LISTSTATUS operation.
        @param result_list: A list to which the parsed results will be appended.
        @param pipeline: The name of the data pipeline.
        @param db: The database associated with the pipeline.
        @return: A list containing dictionaries with information about the most recent file in the directory.
        """
        MAX_RETRIES = 3

        for name_node in self.cluster.get_webhdfs_urls():
            retries = 0
            while retries <= MAX_RETRIES:
                self.logger.info(
                    f"Webhdfs file timestamp: Trying cluster name node: {name_node}, with {retries} retries")
                try:
                    response = get_latest_filename(protocol_node_port=name_node, path=directory_path, pipeline=pipeline,
                                                   cluster=self.cluster_name)
                    self.logger.info(f"webhdfs_fetch_time response {response}")
                    if response:
                        result = self.parse_time_json_data(response, pipeline, db, directory_path)
                        result_list.append(result)
                        self.logger.info(f"Fetch Time records: {result}")
                        return result_list
                except Exception as e:
                    self.logger.error(f"Error during the API request: {str(e)}")
                retries += 1
                time.sleep(2)
        return result_list
