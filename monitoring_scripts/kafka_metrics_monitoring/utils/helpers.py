"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import json
import platform
import time
import requests

from config.plant_config import *


def get_cur_path() -> str:
    """
    Returns the current directory path based on the operating system.
    @return: The current directory path, formatted with a trailing slash for Unix-like systems
             or a backslash for Windows.
    """
    if platform != "win32":
        path = str(os.path.abspath(os.getcwd())) + "/"
    else:
        path = str(os.path.dirname(__file__)) + "\\"
    return path


def get_epoch_times_in_milliseconds() -> tuple:
    """
    Get the current epoch time and the time from 3 minutes ago in milliseconds.
    This function calculates two timestamps:
    - The current time in milliseconds.
    - The time exactly 3 minutes before the current time.

    @returns : tuple[int, int]: A tuple containing (from_time, to_time),
    """
    to_time = int(time.time() * 1000)
    from_time = to_time - (3 * 60 * 1000)  # Last 3 minutes
    logger.info(f"Computed epoch times: from_time={from_time}, to_time={to_time}")
    return from_time, to_time


def send_to_logstash(output: list):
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
