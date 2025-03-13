"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import os
import platform
import json
import re

import pytz
import yaml
import requests
import warnings
from datetime import datetime
from config.logging_setup import setup_logging

logger = setup_logging()
warnings.filterwarnings('ignore')
header = {"Content-Type": "application/json", "Accept": "application/json"}


def send_to_logstash(output: list):
    """
    Sends the given records to a Logstash instance.
    @param output:The data to be sent to Logstash.
    @return: None
    """
    host, port =  get_logstash_info()
    url = 'http://{0}:{1}'.format(host, port)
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


def get_created_date(last_updated: str) -> str:
    """
    Converts the last updated timestamp to a formatted created date string.
    @param last_updated: str: The last updated timestamp in ISO 8601 format.
    @returns: str: The formatted created date string in the
                   'YYYY-MM-DD HH:MM:SS' format.
    """
    created_date = datetime.fromisoformat(last_updated.replace("Z", "+00:00")).astimezone(
        pytz.timezone('Asia/Kolkata')).strftime('%Y-%m-%d %H:%M:%S')
    logger.debug(f"Converted date: {created_date} from last updated: {last_updated}")
    return created_date


def split_workbook_name(workbook_name: str) -> tuple:
    """
    Checks if the workbook name contains an underscore. If it does,
    it splits the name into the base name and version at the last
    underscore. If there is no underscore, it returns the workbook
    name as the base and None as the version.
    @param workbook_name: str: The name of the workbook to split.
    @returns: tuple: A tuple containing the base name of the workbook
                     and its version (or None if no version exists).
    """
    match = re.search(r'(_v\d+)|(_V\d+)|(v\d+)|(V\d+)', workbook_name)
    if match:
        logger.debug(f"Workbook name '{workbook_name}' contains '_v' or '_V' followed by a number.")
        # If it matches, split the workbook name at the match
        split_point = match.start()
        return workbook_name[:split_point], workbook_name[split_point:]
    else:
        logger.debug(f"No split needed for workbook name '{workbook_name}'")
        return workbook_name, None


def get_cur_path() -> str:
    """
    Return the directory where the 'config' folder is located.
    @returns: str: The absolute path to the parent directory containing
                   the 'config' folder.
    """
    if platform.system() != "Windows":
        path = os.path.abspath(os.path.join(os.path.dirname(__file__), '..')) + "/"
    else:
        path = os.path.abspath(os.path.join(os.path.dirname(__file__), '..')) + "\\"
    logger.debug(f"Current path: {path}")
    return path


def get_logstash_info():
    """
    Loads the Logstash configuration from the YAML file and retrieves
    the host and port information.
    @returns: tuple: A tuple containing the Logstash host and port.
    """
    filepath = get_cur_path() + "script_mount_folder/configuration.yml"
    logger.info("Loading Logstash configuration")
    with open(filepath, 'r') as file:
        clusters_data = yaml.safe_load(file)
    logger.debug(f"Logstash info: Host - {clusters_data['logstash_host']}, Port - {clusters_data['logstash_port']}")
    return clusters_data['logstash_host'], clusters_data['logstash_port']


def get_yaml_config() -> list:
    """
    Reads the configuration details for Tableau clusters from the YAML file.
    @returns: list: A list of cluster configurations from the YAML file.
    """
    filepath = get_cur_path() + "script_mount_folder/configuration.yml"
    logger.info("Loading YAML configuration for clusters")
    with open(filepath, 'r') as file:
        clusters_data = yaml.safe_load(file)
    logger.debug(f"Cluster configuration loaded: {clusters_data['clusters']}")
    return clusters_data['clusters']


def load_previous_data(cluster: str) -> dict:
    """
    Load previous workbook data from a JSON file.
    @param cluster: str: The name of the cluster for which to load previous data.
    @returns: dict: A dictionary containing the previous workbook data,
                     or an empty dictionary if the file is not found.
    """
    try:
        with open(get_cur_path() + f"plantworkbook_records/{cluster}_workbook_data.json", "r") as f:
            data = json.load(f)
        logger.info(f"Loaded previous data for cluster: {cluster}")
        return data
    except FileNotFoundError:
        logger.warning(f"No previous data found for cluster: {cluster}")
        return {}


def write_to_previous_data(cluster: str, data: dict) -> None:
    """
    Update the file with the new workbook data.
    @param cluster: str: The name of the cluster for which to write data.
    @param data: dict: A dictionary containing the workbook data to be written.
    """
    logger.info(f"Writing data to previous data file for cluster: {cluster}")
    filtered_data = {
        workbook_base: {
            "workbooks": details["workbooks"],
            "view_count": details["view_count"]
        }
        for workbook_base, details in data.items()
    }
    with open(get_cur_path() + f"plantworkbook_records/{cluster}_workbook_data.json", "w") as f:
        json.dump(filtered_data, f)
    logger.info("Previous data file updated successfully.")
