"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import json
import logging

import requests
from pygrok import Grok

logger = logging.getLogger(__name__)


def log_parser(log_lines: list) -> list:
    """
    Parse a single log line using the Grok module to extract structured data.

    @param log_line: A log line to be parsed.
    @return: A dictionary representing the structured data from the log line.
    """
    output = []
    pattern = '%{DATESTAMP:timestamp}\s*%{LOGLEVEL:loglevel}\s*%{DATA:loggername}:\s*%{GREEDYDATA:log_message}'
    grok = Grok(pattern)

    for log in log_lines:
        output.append(grok.match(log))

    logger.info(f"Count of parsed lines: {len(output)}")
    return output


def senddata_to_logstash(data: list, host: str, port: int) -> requests.Response:
    """
    Send the parsed log data to the Logstash server using a REST API.

    @param data: List of dictionaries containing the parsed log data.
    @param host: Hostname or IP address of the Logstash server.
    @param port: Port number of the Logstash server.
    @return: Response object from the Logstash server.
    """
    url = f'http://{host}:{port}'
    headers = {"Content-Type": "application/json", "Accept": "application/json"}

    logger.info(f"Sending logs to Logstash {url}")
    try:
        response = requests.put(url, data=json.dumps(data), headers=headers)
        response.raise_for_status()
        return response
    except requests.exceptions.RequestException as err:
        logger.error(f"Request error: {err}")
        return None
