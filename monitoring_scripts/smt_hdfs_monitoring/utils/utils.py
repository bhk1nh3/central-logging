"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import argparse
import json
import os
import platform
from datetime import datetime

import paramiko
import psutil
import requests
import yaml
from config.logging_setup import setup_logging

logger = setup_logging()


def kill_tree(pid: int, including_parent=True) -> None:
    """
    Kill the specified process and its children.
    @returns: None
    """
    try:
        parent = psutil.Process(pid)
        for child in parent.children(recursive=True):
            child.kill()
        if including_parent:
            parent.kill()
        logger.info(f"Killed process tree for PID: {pid}")
    except Exception as e:
        logger.error(f"Failed to kill process tree for PID {pid}: {e}")


def get_process_id() -> int:
    """
    Retrieve the parent process ID of the current HDFS monitoring script.
    @returns: int: The parent process ID.
    """
    pid = os.getppid()
    logger.info(f"Parent Process ID: {pid}")
    return pid


def get_cur_path() -> str:
    """
    Return the current directory path based on the platform.
    @returns: str: The current directory path.
    """
    if platform.system() != "Windows":
        path = os.path.abspath(os.path.join(os.path.dirname(__file__), '..')) + "/"
    else:
        path = os.path.abspath(os.path.join(os.path.dirname(__file__), '..')) + "\\"
    logger.info(f"Current directory path: {path}")
    return path


def get_cli_arguments() -> str:
    """
    Extract the pipeline argument passed during CLI call.
    @returns:str: The pipeline argument value.
    """
    cli_parser = argparse.ArgumentParser()
    cli_parser.add_argument("--pipeline", dest="pipeline", required=True)
    value = vars(cli_parser.parse_args())
    return value['pipeline']


def get_yaml_config(pipeline) -> list:
    """
    Read host information for a specific cluster from the YAML configuration file
    @returns:list: A list of host information for the specified pipeline.
    """
    filepath = get_cur_path() + "config/dir_path.yaml"
    with open(filepath, 'r') as file:
        hdfsconnfig = yaml.safe_load(file)
    hosts = hdfsconnfig[pipeline]
    return hosts


def get_mes_plant_id() -> yaml:
    """
    Load the MES plant ID configuration from a YAML file
    @returns:dict: A dictionary containing the MES plant ID configurations.
    """
    file_path = get_cur_path() + "config/hdfs_command_config.yaml"
    with open(file_path, 'r') as file:
        return yaml.safe_load(file)


def initialize_connection(host: str, user: str, passwd: str) -> tuple:
    """
    Initialize the connection using Paramiko via SSH client.
    @returns:tuple: A tuple containing a boolean indicating success and the SSH session or None.
    """
    MAX_RETRIES = 5
    retries = 0
    logger.info("Trying to connect to the VM: %s", host)

    while retries < MAX_RETRIES:
        ssh_session = paramiko.SSHClient()
        ssh_session.set_missing_host_key_policy(paramiko.AutoAddPolicy())

        try:
            ssh_session.connect(host, username=user, password=passwd, auth_timeout=60)
            logger.info("Successfully connected to remote machine (%s) on attempt %d", host, retries + 1)
            return True, ssh_session
        except paramiko.SSHException as e:
            logger.warning("Connection to %s failed on attempt %d: %s", host, retries + 1, e)
            retries += 1
            ssh_session.close()

    logger.error("Connection to %s failed after %d attempts", host, MAX_RETRIES)
    return False, None


def get_time_difference_from_now(timestamp: str, server_date: str) -> float:
    """
    Calculate the time difference in minutes between the latest file's updated timestamp and the current server time
    @returns:float: The time difference in minutes, rounded to two decimal places.
    """
    time_start = datetime.strptime(timestamp, '%Y-%m-%d %H:%M:%S')
    time_end = datetime.strptime(server_date, '%Y-%m-%d %H:%M:%S')
    time_diff = time_end - time_start
    minutes_diff = round(time_diff.total_seconds() / 60, 2)
    logger.info(f"Time difference calculated: {minutes_diff} minutes between {timestamp} and {server_date}")
    return minutes_diff


def send_data_to_logstash(data: list, host: str, port: int):
    """
    Sends the output data to logstash server using REST API
    @return: HTTP status code of the Logstash response.
    """
    url = f'http://{host}:{port}'  # Use f-string for clarity
    headers = {"Content-Type": "application/json", "Accept": "application/json"}
    logger.info(f"Sending data to Logstash host - {url}")
    try:
        logger.info(f"Sending data to Logstash at {url}")
        response = requests.put(url, data=json.dumps(data), headers=headers)
        response.raise_for_status()
    except requests.exceptions.HTTPError as err:
        logger.error(f"HTTP error occurred while sending data to Logstash: {err}")
        raise SystemExit(err)
    except requests.exceptions.RequestException as err2:
        logger.error(f"Request exception occurred while sending data to Logstash: {err2}")
        raise SystemExit(err2)
    else:
        logger.info("Successfully sent data to Logstash")
    return response.status_code
