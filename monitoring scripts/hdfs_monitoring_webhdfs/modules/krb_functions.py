"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""
import logging
import os
from typing import Union, Tuple, Dict

import requests
from requests_kerberos import HTTPKerberosAuth, REQUIRED

logger = logging.getLogger(__name__)

kerbos_auth = HTTPKerberosAuth(mutual_authentication=REQUIRED, sanitize_mutual_error_response=False)

#  IF running in windows use proxy, configure in this format -
#  {"http":"http://username:password@proxyhost:proxyport","https":"http://username:password@proxyhost:proxyport"}
PROXIES = None

CERT_PATH = "/hdfs_monitoring/certs/Bosch-CA-bundle.cert.pem"


def webhdfs_api_call(protocol_node_port: str, path: str, api_endpoint: str) -> Union[requests.Response, None]:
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


def find_latest_file(protocol_node_port: str, path: str) -> Tuple[str, Dict]:
    """
    Find the latest file under the specified HDFS path, considering only the latest updated directory
    and ignoring '_spark_metadata' folders.

    @param protocol_node_port: The protocol node port for the WebHDFS API.
    @param path: The HDFS path.
    @return: The path and metadata of the latest file, or None if not found.
    """

    latest_entry = None
    latest_filepath = None

    response = webhdfs_api_call(protocol_node_port, path, "?op=LISTSTATUS")
    if response is None and latest_entry is None:
        return None, None

    file_statuses = response.json().get('FileStatuses', {}).get('FileStatus', [])

    sorted_file_statuses = sorted(file_statuses, key=lambda x: x['modificationTime'], reverse=True)

    files = [entry for entry in sorted_file_statuses if entry['type'] == 'FILE']
    directories = [entry for entry in sorted_file_statuses if
                   entry['type'] == 'DIRECTORY' and entry['pathSuffix'] != '_spark_metadata']
    if not (files or directories or latest_entry):
        for entry in sorted_file_statuses:
            if entry['pathSuffix'] == "_spark_metadata":
                entry['pathSuffix'] = path + "/_spark_metadata"
                return "_spark_metadata", entry

    logger.info(f"Latest top 10 Files found in this {path} - {[entry['pathSuffix'] for entry in files[:10]]}")
    logger.info(
        f"Latest Top 10 Directories found in this {path} - {[entry['pathSuffix'] for entry in directories[:10]]}")

    for entry in files:
        file_path, file_metadata = process_file_status(entry, path)
        if file_metadata and (
                latest_entry is None or file_metadata['modificationTime'] > latest_entry['modificationTime']):
            latest_entry = file_metadata
            latest_filepath = file_path

    if directories:
        latest_directory = directories[0]
        if "%3A" in latest_directory['pathSuffix']:
            decoded_path = latest_directory['pathSuffix'].replace('%', '%25')
            subdir_path = f"{path}/{decoded_path}"
        else:
            subdir_path = f"{path}/{latest_directory['pathSuffix']}"
        if not latest_entry and latest_directory['length'] == 0:
            latest_directory['pathSuffix'] = subdir_path
            return subdir_path, latest_directory
        subdir_filepath, subdir_entry = find_latest_file(protocol_node_port, subdir_path)
        if subdir_entry and (
                latest_entry is None or subdir_entry['modificationTime'] > latest_entry['modificationTime']):
            latest_entry = subdir_entry
            latest_filepath = subdir_filepath

    return latest_filepath, latest_entry


def get_latest_filename(protocol_node_port: str, path: str) -> Dict:
    """
    Wrapper function to get the latest filename with its modification time, and update pathSuffix.

    @param protocol_node_port: The protocol node port for the WebHDFS API.
    @param path: The HDFS path.
    @return: Dictionary with the updated pathSuffix and file metadata, or None if not found.
    """
    logger.info("Getting the latest filename")
    latest_filepath, file_metadata = find_latest_file(protocol_node_port, path)
    if file_metadata:
        file_metadata['pathSuffix'] = latest_filepath
        logger.info(f"Latest file metadata: {file_metadata}")
        return file_metadata
    logger.info("No latest file found under the specified path.")
    return {}
