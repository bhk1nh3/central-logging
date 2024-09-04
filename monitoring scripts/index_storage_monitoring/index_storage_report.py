"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import base64
import json
import warnings

# import the required modules for index storage report
import requests
from requests.auth import HTTPBasicAuth

from config import *

warnings.filterwarnings('ignore')


def exclude_index(index: str) -> str:
    """
    Exclude the indices if it is present in below exclude list for monitoring
    """
    flag = True
    temp = []
    exclude = [".items-default-000001", ".management-beats", "triggered_watches", ".async-search", ".watches", "kibana",
               "watchers", "siem", "apm", "security", "lists-default", "fleet-enrollment", ".tasks", "fleet-policies",
               "observability", "transform-internal"]
    for item in exclude:
        if item in index:
            temp.append(index)
    if len(temp) > 0:
        flag = False
    return flag


def senddata_to_logstash(output: list) -> int:
    """
        Sends the output data to logstash server using REST API
    """
    url = 'http://{0}:{1}'.format(logstash_host, logstash_port)
    headers = {"Content-Type": "application/json", "Accept": "application/json"}
    print(json.dumps(output))
    try:
        response = requests.put(url, data=json.dumps(output), headers=headers)
        response.raise_for_status()
    except requests.exceptions.HTTPError as err:
        raise SystemExit(err)
    except requests.exceptions.RequestException as err2:
        raise SystemExit(err2)
    return response


def initialize_credentials() -> tuple:
    """
    Decoding the username and password which is using for connecting ELK
    """
    USER = base64.b64decode(user).decode('utf-8')
    PASSWORD = base64.b64decode(password).decode('utf-8')
    return USER, PASSWORD


def fetch_indices_info(USER: str, PASSWORD: str) -> list:
    """
    Fetch the Elasticsearch indices informtaion through Elastic API
    """
    response = requests.get(URL, params=param, headers=header, auth=HTTPBasicAuth(USER, PASSWORD), verify=cert)
    print('\nHTTP code:', response.status_code, '-- response:', response, '\n')
    data = json.loads(response.content)
    return data


def delete_columns(item: list) -> list:
    """
    Delete the unwanted fields in the Elastic Output and return the list
    """
    delete_col = ['pri.store.size', 'pri', 'store.size', 'docs.deleted', 'docs.count']
    for d in delete_col:
        item.pop(d)
    return item


def convert_size_byte(index_size: int) -> int:
    """
    Convert the different units of index size into bytes to use in Kibana visualization
    """
    bytes_list = ["kb", "gb", "tb", "mb", "b"]
    mb_val = None
    for byte in bytes_list:
        if byte in index_size:
            val = index_size.split(byte)
            print(val)
            if "kb" == byte:
                mb_val = round(float(val[0]) * 1024)
                break
            if "mb" == byte:
                mb_val = round(float(val[0]) * 1048576)
                break
            if "gb" == byte:
                mb_val = round(float(val[0]) * 1073741824)
                break
            if "tb" == byte:
                mb_val = round(float(val[0]) * 1099511627776)
                break
            if "b" == byte:
                mb_val = val[0]
                break
    if mb_val is None:
        mb_val = index_size
        print(mb_val)
    return mb_val


def convert_size_mb(index_size: int) -> int:
    """
    Convert the different units of index size into MegaBytes to use in Kibana visualization
    """
    bytes_list = ["kb", "gb", "tb", "mb", "b"]
    mb_val = None
    for byte in bytes_list:
        if byte in index_size:
            val = index_size.split(byte)
            print(val)
            if "kb" == byte:
                mb_val = round(float(val[0]) / 1024, 3)
                break
            if "b" == byte:
                mb_val = round(float(val[0]) / 1048576, 5)
                break
            if "gb" == byte:
                mb_val = round(float(val[0]) * 1024, 3)
                break
            if "tb" == byte:
                mb_val = round(float(val[0]) * 1024 * 1024, 3)
                break
            if "mb" == byte:
                mb_val = val[0]
                break
    if mb_val is None:
        mb_val = index_size
        print(mb_val)

    return mb_val


if __name__ == "__main__":
    """
    Main Function:
    1. Decode credentials
    2. Fetch Elastic Indices Information
    3. Process the ouptut(remove unwanted indices and fields, Convert index sizes into bytes and megabytes)
    4. Send output to Logstash
    """
    temp_list = []
    USER, PASSWORD = initialize_credentials()
    output = fetch_indices_info(USER, PASSWORD)
    for rec in output:
        if exclude_index(rec["index"]):
            temp_list.append(rec)

    for item in temp_list:
        item['primary_shard'] = item['pri']
        item['replica_shard'] = item['rep']
        item['docs_count'] = item['docs.count']
        item['docs_deleted'] = item['docs.deleted']
        item['actual_storage_size_bytes'] = convert_size_byte(item['store.size'])
        item['primary_storage_size_mb'] = convert_size_mb(item['pri.store.size'])
        item['actual_storage_size_mb'] = convert_size_mb(item['store.size'])
        item = delete_columns(item)
    print(temp_list)
    final = senddata_to_logstash(temp_list)

    if final.status_code == 200:
        print("Successfully ingested data into logstash")
    else:
        print("Not able to send the data to logstash")
