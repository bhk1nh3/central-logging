"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import json
import requests
import warnings

# ignore all warnings for production use
warnings.filterwarnings('ignore')

def senddata_to_logstash(logger, logstash_host, logstash_port, records):
    """
    Sends the given records to a Logstash instance.
    """
    url = f'http://{logstash_host}:{logstash_port}'
    headers = {"Content-Type": "application/json", "Accept": "application/json"}
    try:
        logger.info(f"Sending data to Logstash at {url}")
        response = requests.put(url, data=json.dumps(records), headers=headers)
        response.raise_for_status()
    except requests.exceptions.HTTPError as err:
        logger.error(f"HTTP error occurred while sending data to Logstash: {err}")
        raise SystemExit(err)
    except requests.exceptions.RequestException as err2:
        logger.error(f"Request exception occurred while sending data to Logstash: {err2}")
        raise SystemExit(err2)
    else:
        logger.info(f"Successfully sent {len(records)} records to Logstash")