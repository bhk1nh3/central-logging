""" This script is called by logstash frequently to extract meta information about
the health and status of the solace server and queues
"""

# standard python libraries
import argparse
from itertools import groupby
import json
import os
from typing import List, Dict, Tuple, Union
import xml.etree.ElementTree as ET

# official python libraries
import requests
from requests.auth import HTTPBasicAuth


USER = os.environ["SOLACE_USER"]
PWD = os.environ["SOLACE_PWD"]
HOST = os.environ["SOLACE_HOST"]
PORT = os.environ["SOLACE_PORT"]
# Iterating over all VPNs should be possible.
# We did not implement this yet to avoid additional load on the server
VPN = os.environ["SOLACE_QUEUE"]

# keywords
ARG_KW_OUTPUT = "output"

# magic strings
QUEUE_RATE_STR = (
    "<rpc semp-version='soltr/5_5'> <show> <queue> <name>{}"
    "</name> <rates></rates> </queue> </show> </rpc>"
)
QUEUE_DETAILS_STR = (
    "<rpc semp-version='soltr/5_5'> <show> <queue> <name>{}"
    "</name> <detail></detail> </queue> </show> </rpc>"
)
TOPIC_RATE_STR = (
    "<rpc semp-version='soltr/5_5'> <show> <topic-endpoint> <name>{}"
    "</name> <rates></rates> </topic-endpoint> </show> </rpc>"
)
TOPIC_DETAILS_STR = (
    "<rpc semp-version='soltr/5_5'> <show> <topic-endpoint> <name>{}"
    "</name> <detail></detail> </topic-endpoint> </show> </rpc>"
)


def get_server_status() -> Tuple[str, str]:
    """ Get server response and health status.

     Returns
     -------
     severity_level
        syslog severity level

        operational-status of SEMP server. Desired result is AD-Active
     """
    response = requests.get(
        f"{HOST}:{PORT}/SEMP",
        auth=HTTPBasicAuth(USER, PWD),
        data="<rpc><show> <message-spool></message-spool></show></rpc>",
    )
    if response.status_code == 200:  # healthy connection returns status_code == 200
        severity_level = "informational"
    else:
        severity_level = "warning"
    root = ET.fromstring(response.content)
    return severity_level, root.findall(".//operational-status")[0].text


def get_solace_status() -> int:
    """ Return status Solace server"""
    response = requests.get(
        f"{HOST}:{PORT}/SEMP/v2/config/about/api", auth=HTTPBasicAuth(USER, PWD)
    )
    return int(response.json()["meta"]["responseCode"])


def collect_queues() -> List[Dict]:
    """ Collect meta information of all queues of a given message-vpn.
    Return a list of flat dicts.

    Returns
    -------
    queue_list
        list of flat dictionaries with meta information of all queues
    """
    next_queue_uri = f"{HOST}:{PORT}/SEMP/v2/config/msgVpns/{VPN}/queues?count=1"
    queue_list = []
    while True:
        # fetch query
        response = requests.get(next_queue_uri, auth=HTTPBasicAuth(USER, PWD)).json()
        # skip entries without data or bridges
        if response["data"] and "BridgeQueue" not in response["data"][0]["queueName"]:
            queue_dict = fetch_data(response["data"][0]["queueName"], "queue")
            queue_dict["owner"] = response["data"][0]["owner"]
            queue_dict["respect_ttl_enabled"] = response["data"][0]["respectTtlEnabled"]
            print(json.dumps(queue_dict))
            queue_list.append(queue_dict)
        try:
            next_queue_uri = response["meta"]["paging"]["nextPageUri"]
        except KeyError:  # paging does not exist
            break
    return queue_list


def fetch_data(name: str, endpoint_type: str) -> Dict:
    """ Return a dict with all important information on the queue or topic, i.e. name,
    vpn, data rates and details

    Parameters
    ----------
    name
        name of the queue or topic
    endpoint_type
        item is queue if true, topic otherwise

    Returns
    -------
    data_dict
        flat dictionary with all important meta informations on the query
    """
    if endpoint_type == "queue":
        rate_str = QUEUE_RATE_STR.format(name)
        details_str = QUEUE_DETAILS_STR.format(name)
    elif endpoint_type == "topic":
        rate_str = TOPIC_RATE_STR.format(name)
        details_str = TOPIC_DETAILS_STR.format(name)
    else:
        raise ValueError("Only queue or topic allowed for endpoint_type")
    rate_request = requests.get(
        f"{HOST}:{PORT}/SEMP", auth=HTTPBasicAuth(USER, PWD), data=rate_str,
    )
    rate_xml = ET.fromstring(rate_request.text)
    data_dict = {
        "name": name,
        "endpoint_type": endpoint_type,
        "message-vpn": rate_xml.findtext(".//message-vpn"),
    }
    # maybe add total rates here
    for current_rate in rate_xml.findall(".//rates//qendpt-data-rates//"):
        data_dict[current_rate.tag] = float(current_rate.text)
    detail_request = requests.get(
        f"{HOST}:{PORT}/SEMP", auth=HTTPBasicAuth(USER, PWD), data=details_str,
    )
    detail_xml = ET.fromstring(detail_request.text)
    infos = detail_xml.findall(".//info//")
    for event_start_index, item in enumerate(infos):
        if item.tag == "event":  # event thresholds are treated separately
            break
        data_dict[item.tag] = infer_field_type(item.text)
    # separate individual thresholds and store as string
    data_dict['events'] = split_event_list(infos[event_start_index + 2 :])
    return data_dict


def split_event_list(event_list: List[ET.Element]) -> str:
    """ Split a list of defined events / threshold parameters into separate
    threshold events. These events are then stored as a json-line string

    Parameters
    ----------
    event_list
        list of events from xml parsing

    Returns
    -------
        json-like string of defined events
    """
    events = [  # group list into events separated by event-thresholds tag
        list(group)
        for tag_match, group in groupby(
            event_list, lambda x: x.tag == "event-thresholds"
        )
        if not tag_match
    ]
    events_as_str = []
    for event in events:  # create list of json-like event definitions
        events_as_str.append(
            "{%s}" % ", ".join([f"{item.tag}: {item.text}" for item in event])
        )
    return "{%s}" % ",".join(events_as_str)


def infer_field_type(text: str) -> Union[int, float, str]:
    """ Infer correct data type from string field, i.e.
    '4' will return 4 as integer,
    '4.5' will return 4.5 as float
    'leeroy jenking' will return 'leeroy jenkins'

    Parameter
    ---------
    text
        the content of this field will be converted to numeric if possible

    Returns
    -------
        converted field
    """
    try:
        return int(text)
    except TypeError:  # catch None
        return None
    except ValueError:
        try:
            return float(text)
        except ValueError:
            return text


def collect_topics() -> List[Dict]:
    """ Collect meta information of all topics of a given message-vpn.
    Return a list of flat dicts.

    Returns
    -------
    queue_list
        list of flat dictionaries with meta information of all queues
    """
    vpn = "default"
    next_topic_uri = (
        f"{HOST}:{PORT}/SEMP/v2/config/msgVpns/{vpn}/topicEndpoints?count=1"
    )
    topic_list = []
    while True:
        # fetch query
        response = requests.get(next_topic_uri, auth=HTTPBasicAuth(USER, PWD)).json()
        if response["data"]:  # skip empty items
            topic_dict = fetch_data(response["data"][0]["topicEndpointName"], "topic")
            topic_dict["owner"] = response["data"][0]["owner"]
            topic_dict["respect_ttl_enabled"] = response["data"][0]["respectTtlEnabled"]
            topic_list.append(topic_dict)
            print(json.dumps(topic_dict))
        try:
            next_topic_uri = response["meta"]["paging"]["nextPageUri"]
        except KeyError:  # paging does not exist
            break
    return topic_list


def run(output: str) -> str:
    """ Extracts information from solace via SEMP interface and returns it as json str

    Parameters
    ----------
    output
        defines what will be printed to stdout
    """
    if output == "status":
        server_status = get_server_status()
        print(
            json.dumps(
                {
                    "severity_level": server_status[0],
                    "operational-status": server_status[1],
                    "solace_status": get_solace_status(),
                }
            )
        )
    elif output == "endpoints":
        collect_queues()
        collect_topics()
        # print(json.dumps({"endpoints": collect_queues() + collect_topics()}))
    elif output == "all":
        server_status = get_server_status()
        metadata = {
            "severity_level": server_status[0],
            "operational-status": server_status[1],
            "solace_status": get_solace_status(),
            "endpoints": collect_queues() + collect_topics(),
        }
        print(json.dumps(metadata))
    else:
        raise ValueError("Parameter 'output' must be either status, endpoints or all.")


def main():
    """ Main entrypoint for execution
    (Set up logging if necessary, parse CLI arguments)

    Required cli arguments:
    * Output as str, either status, endpoints or all
    """
    # set up argument parsing
    cli_parser = argparse.ArgumentParser()
    cli_parser.add_argument("--o", dest=ARG_KW_OUTPUT, required=True)
    args = vars(cli_parser.parse_args())
    run(args[ARG_KW_OUTPUT])


if __name__ == "__main__":
    main()
