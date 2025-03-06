
"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import logging
import os
import re
import time
from datetime import datetime
from typing import Union, Dict, Tuple, List

import requests
from requests_kerberos import HTTPKerberosAuth, REQUIRED

logger = logging.getLogger(__name__)

kerbos_auth = HTTPKerberosAuth(mutual_authentication=REQUIRED, sanitize_mutual_error_response=False)

# TODO: IF running in windows use proxy, configure in this format -
#  {"http":"http://username:password@proxyhost:proxyport","https":"http://username:password@proxyhost:proxyport"}
PROXIES  = None

CERT_PATH = "/hdfs_monitoring_webhdfs/docker_mount_folder/certs/ca-bundle.crt"
#CERT_PATH = str(os.path.abspath(os.getcwd())) + "/certs/Bosch-CA-bundle.cert.pem"

suffix_map = {
    "SzhP1": "369W",
    "WujP": "369V",
    "JuP1": "8640",
    "CaeP": "3020"
}


def webhdfs_api_call(protocol_node_port: str, path: str, api_endpoint: str):
    """
    Perform a WebHDFS API call to the specified URL.

    @param protocol_node_port: The protocol node port for the WebHDFS API.
    @param path: The HDFS path.
    @param api_endpoint: The API endpoint to call.
    @return: The response from the API call, or None if the request fails.
    """

    url = f"{protocol_node_port}/webhdfs/v1/{path}{api_endpoint}"
    headers = {'content-type': 'application/octet-stream'}
    logger.info(f"Calling WebHDFS API: {url}")
    try:
        if PROXIES:
            response = requests.get(url, headers=headers, auth=kerbos_auth, proxies=PROXIES)
        elif CERT_PATH and os.name != 'nt':  # 'nt' is the name for Windows in os.name
            response = requests.get(url, headers=headers, auth=kerbos_auth, verify=CERT_PATH)
        else:
            response = requests.get(url, headers=headers, auth=kerbos_auth, verify=False)

    except requests.RequestException as e:
        logging.error(f"Failed to retrieve data for path: {path} with exception: {e}")
        return None
    else:
        response.raise_for_status()
        logger.info(f"Response status code -{response.status_code} for this url {url}")
        return response


def extract_date(folder_name: str) -> Union[datetime, None]:
    """
    Extract date from the folder name in either the format '=YYYY-MM-DD' or 'partition_year=YYYY'.

    @param folder_name: The folder name from which to extract the date.
    @return: The extracted date as a datetime object, or None if no date pattern matches.
    """
    # First, try to find a full date in the format '=YYYY-MM-DD'
    match = re.search(r"=(\d{4}-\d{2}-\d{2})", folder_name)
    if match:
        return datetime.strptime(match.group(1), "%Y-%m-%d")

    # If not found, check for 'partition_year=YYYY' and set date to January 1st of that year
    year_match = re.search(r"partition_year=(\d{4})", folder_name)
    if year_match:
        year = int(year_match.group(1))
        return datetime(year, 1, 1)  # Set date to January 1st of the found year

    # Return None if no date pattern matches
    return None


def process_file_status(entry: Dict, path: str) -> Tuple[str, Dict]:
    """
    Process a file status entry to determine if it's the latest file based on modification time.

    @param entry: File status entry.
    @param path: The HDFS path.
    @return: The path and metadata of the latest file, or None if not applicable.
    """
    if entry['type'] == 'FILE':
        return f"{path}/{entry['pathSuffix']}", entry
    return None, None


def sort_files_by_modification_time(files: List[Dict]) -> List[Dict]:
    """Sort files by modification time in descending order."""
    return sorted(files, key=lambda x: int(x['modificationTime']), reverse=True)


def split_directories_by_date(directories: List[Dict]) -> Tuple[List[Tuple[Dict, datetime]], List[Dict]]:
    """
    Split directories into those with a date pattern and those without.

    @param directories: List of directory entries.
    @return: A tuple of (dated_directories, undated_directories).
    """
    dated_directories = []
    undated_directories = []

    for entry in directories:
        folder_date = extract_date(entry['pathSuffix'])
        if folder_date:
            dated_directories.append((entry, folder_date))
        else:
            undated_directories.append(entry)

    return dated_directories, undated_directories


def sort_directories_by_date(dated_directories: List[Tuple[Dict, datetime]]) -> List[Dict]:
    """
    Split directories into those with a date pattern and those without.

    @param directories: List of directory entries.
    @return: A tuple of (dated_directories, undated_directories).
    """
    logger.info(f"sprted {[dir_entry for dir_entry, _ in sorted(dated_directories, key=lambda x: x[1], reverse=True)][:2]}")
    today = datetime.now().date()
    today_dirs = [dir_entry for dir_entry, date in dated_directories if date.date() == today]
    logger.info(f"today dire {today_dirs}")

    if len(today_dirs) == 1:
        return today_dirs
    else:
        return [dir_entry for dir_entry, _ in sorted(dated_directories, key=lambda x: x[1], reverse=True)][:2]


def handle_directory_path(path: str, directory: Dict) -> str:
    """Handle directory path decoding if necessary and return the full path."""
    if "%3A" in directory['pathSuffix']:
        decoded_path = directory['pathSuffix'].replace('%', '%25')
        return f"{path}/{decoded_path}"
    return f"{path}/{directory['pathSuffix']}"


def process_latest_file(files: List[Dict], path: str, latest_entry: Dict) -> Tuple[Union[str, None], Union[Dict, None]]:
    """
    Process and return the latest file found based on modification time.

    @param files: List of file entries to check.
    @param path: The base HDFS path.
    @param latest_entry: The metadata of the currently latest file found.
    @return: The path of the latest file and its metadata, or None if not found.
    """
    latest_filepath = None

    for entry in files:
        file_path, file_metadata = process_file_status(entry, path)
        if file_metadata and (
                latest_entry is None or file_metadata['modificationTime'] > latest_entry['modificationTime']):
            latest_entry = file_metadata
            latest_filepath = file_path

    return latest_filepath, latest_entry


def find_latest_in_directory(protocol_node_port: str, path: str, pipeline: str, cluster: str, latest_entry: Dict) -> \
        Tuple[str, Dict]:
    """
    Recursively find the latest file by navigating into directories.

    @param protocol_node_port: The protocol node port for the WebHDFS API.
    @param path: The HDFS path.
    @param pipeline: Pipeline information.
    @param cluster: Cluster information.
    @param latest_entry: The metadata of the currently latest file found.
    @return: The path and metadata of the latest file found, or None if not found.
    """
    subdir_filepath, subdir_entry = find_latest_file(protocol_node_port, path, pipeline, cluster)
    if subdir_entry and (
            latest_entry is None or subdir_entry['modificationTime'] > latest_entry['modificationTime']):
        return subdir_filepath, subdir_entry
    return None, None


def find_latest_file(protocol_node_port: str, path: str, pipeline: str, cluster: str) -> Tuple[
    str, Dict]:
    """
    Find the latest file under the specified HDFS path, considering only the latest updated directory
    and ignoring '_spark_metadata' folders.

    @param protocol_node_port: The protocol node port for the WebHDFS API.
    @param path: The HDFS path.
    @param pipeline: Pipeline information.
    @param cluster: Cluster information.
    @return: The path and metadata of the latest file, or None if not found.
    """

    latest_entry = None
    latest_filepath = None

    response = webhdfs_api_call(protocol_node_port, path, "?op=LISTSTATUS")
    if response is None:
        return None, None

    file_statuses = response.json().get('FileStatuses', {}).get('FileStatus', [])
    all_files = [entry for entry in file_statuses if entry['type'] == 'FILE']
    all_directories = [entry for entry in file_statuses if
                       entry['type'] == 'DIRECTORY' and entry['pathSuffix'] != '_spark_metadata']

    logger.info(f"Files found: {[entry['pathSuffix'] for entry in all_files[:10]]}")
    logger.info(f"Directories found: {[entry['pathSuffix'] for entry in all_directories[:10]]}")

    files = sort_files_by_modification_time(all_files)
    latest_filepath, latest_entry = process_latest_file(files, path, latest_entry)

    # If no directories exist, return the latest file
    if not all_directories:
        return latest_filepath, latest_entry


    dated_directories, undated_directories = split_directories_by_date(all_directories)
    combined_directories = undated_directories
    if dated_directories:
        sorted_dated_directories = sort_directories_by_date(dated_directories)
        logger.info(f"Sorted date directories are {sorted_dated_directories}")
        if len(sorted_dated_directories) > 0:
            combined_directories += [sorted_dated_directories[0]]
        else:
            combined_directories = undated_directories

        logger.info(f"Processing directories: {[entry['pathSuffix'] for entry in combined_directories]}")

    for entry in combined_directories:
        subdir_path = handle_directory_path(path, entry)
        subdir_filepath, subdir_entry = find_latest_in_directory(protocol_node_port, subdir_path, pipeline, cluster,
                                                                 latest_entry)
        if subdir_entry and (
                latest_entry is None or subdir_entry['modificationTime'] > latest_entry['modificationTime']):
            latest_entry = subdir_entry
            latest_filepath = subdir_filepath

    return latest_filepath, latest_entry


def get_latest_filename(protocol_node_port: str, path: str, pipeline: str, cluster: str) -> Dict:
    """
    Wrapper function to get the latest filename with its modification time, and update pathSuffix.

    @param protocol_node_port: The protocol node port for the WebHDFS API.
    @param path: The HDFS path.
    @return: Dictionary with the updated pathSuffix and file metadata, or None if not found.
    """

    logger.info(f"Getting the latest filename - {cluster}")
    latest_filepath, file_metadata = find_latest_file(protocol_node_port, path, pipeline, cluster)
    if file_metadata:
        file_metadata['pathSuffix'] = latest_filepath
        logger.info(f"Latest file metadata: {file_metadata}")
        return file_metadata
    logger.info("No latest file found under the specified path.")
    return {}

