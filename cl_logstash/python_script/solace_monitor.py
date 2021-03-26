""" This script is called by logstash frequently to extract meta information about
the health and status of the solace server and queues
"""

# standard python libraries
import argparse
from itertools import groupby
from contextlib import contextmanager
import json
import os
from typing import List, Dict, Tuple, Union
import xml.etree.ElementTree as ET

# official python libraries
import requests
from requests.auth import HTTPBasicAuth
import elasticapm  # pylint: disable=F0401

# own dependencies
from plant_config import PLANT_CONFIGURATION_COLLECTION as PLANT_CONF


USER = os.environ["SOLACE_USER"]
PWD = os.environ["SOLACE_PWD"]

# keywords
ARG_KW_OUTPUT = "output"
ARG_KW_PLANT = "plant"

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


def get_server_status(semp_base: str) -> Tuple[str, str]:
    """ Get server response and health status.

     Returns
     -------
     severity_level
        syslog severity level

        operational-status of SEMP server. Desired result is AD-Active
     """
    response = requests.get(
        semp_base,
        auth=HTTPBasicAuth(USER, PWD),
        data="<rpc><show> <message-spool></message-spool></show></rpc>",
    )
    if response.status_code == 200:  # healthy connection returns status_code == 200
        severity_level = "informational"
    else:
        severity_level = "warning"
    root = ET.fromstring(response.content)
    return severity_level, root.findall(".//operational-status")[0].text


def get_solace_status(semp_base: str) -> int:
    """ Return status Solace server

    Parameters
    ----------
    semp_base
        base first part of semp url

    Returns
    -------
    response code as integer
    """

    response = requests.get(
        f"{semp_base}/v2/config/about/api", auth=HTTPBasicAuth(USER, PWD)
    )
    return int(response.json()["meta"]["responseCode"])


def collect_queues(semp_base: str) -> List[Dict]:
    """ Collect meta information of all queues of a given message-vpn.
    Return a list of flat dicts.

    Parameters
    ----------
    semp_base
        base first part of semp url

    Returns
    -------
    queue_list
        list of flat dictionaries with meta information of all queues
    """
    vpn = "default"
    next_queue_uri = f"{semp_base}/v2/config/msgVpns/{vpn}/queues?count=1"
    queue_list = []
    while True:
        # fetch query
        response = requests.get(next_queue_uri, auth=HTTPBasicAuth(USER, PWD)).json()
        # skip entries without data or bridges
        if response["data"] and "BridgeQueue" not in response["data"][0]["queueName"]:
            queue_dict = fetch_data(
                response["data"][0]["queueName"], "queue", semp_base
            )
            queue_dict["owner"] = response["data"][0]["owner"]
            queue_dict["respect_ttl_enabled"] = response["data"][0]["respectTtlEnabled"]
            queue_list.append(queue_dict)
        try:
            next_queue_uri = response["meta"]["paging"]["nextPageUri"]
        except KeyError:  # paging does not exist
            break
    return queue_list


def fetch_data(name: str, endpoint_type: str, semp_base: str) -> Dict:
    """ Return a dict with all important information on the queue or topic, i.e. name,
    vpn, data rates and details

    Parameters
    ----------
    name
        name of the queue or topic
    endpoint_type
        item is queue if true, topic otherwise
    semp_base
        base first part of semp url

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
        semp_base, auth=HTTPBasicAuth(USER, PWD), data=rate_str,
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
        semp_base, auth=HTTPBasicAuth(USER, PWD), data=details_str,
    )
    detail_xml = ET.fromstring(detail_request.text)
    infos = detail_xml.findall(".//info//")
    for index, item in enumerate(infos):
        if item.tag == "event" or item.tag == "clients":  # nested entries
            nested_start_index = index + 2  # drop xml tags
            break
        data_dict[item.tag] = infer_field_type(item.text)
    # split event and client entries
    event_str, client_str = separate_clients_and_event(infos[nested_start_index:])
    data_dict["events"] = event_str
    data_dict["clients"] = client_str if client_str is not None else None
    return data_dict


def separate_clients_and_event(
    entry_list: List[ET.Element],
) -> Tuple[str, Union[str, None]]:
    """ Receive a list of nested xml entries from a response return. Split into
    event and client components and return corresponding json like string for both.

    Paramters
    ---------
    entry_list
        list of nested xml entries as returned by ET

    Returns
    -------
    event_str
        json like string of defined events
    client_str
        json like string of clients or None
    """
    lists = [
        list(group)
        for tag, group in groupby(entry_list, lambda x: x.tag == "clients")
        if not tag
    ]
    event_str = split_element_list(lists[0], "event-thresholds")
    if len(lists) == 2:
        client_str = split_element_list(lists[1][1:], "client")
        return event_str, client_str
    return event_str, None


def split_element_list(element_list: List[ET.Element], split_tag: str) -> str:
    """ Split a list of defined elements (events / clients) parameters into separate
    elements. These elements are then stored as a json-line string

    Parameters
    ----------
    element_list
        list of elements from xml parsing
    split_tag
        tag name which is used to split lists

    Returns
    -------
        json-like string of defined elements
    """
    elements = [  # group list into events separated by event-thresholds tag
        list(group)
        for tag_match, group in groupby(element_list, lambda x: x.tag == split_tag)
        if not tag_match
    ]
    element_as_str = []
    for element in elements:  # create list of json-like event definitions
        element_as_str.append(
            "{%s}" % ", ".join([f"{item.tag}: {item.text}" for item in element])
        )
    return "{%s}" % ",".join(element_as_str)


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


def collect_topics(semp_base: str) -> List[Dict]:
    """ Collect meta information of all topics of a given message-vpn.
    Return a list of flat dicts.

    Parameters
    ----------
    semp_base
        base first part of semp url

    Returns
    -------
    queue_list
        list of flat dictionaries with meta information of all queues
    """
    vpn = "default"
    next_topic_uri = f"{semp_base}/v2/config/msgVpns/{vpn}/topicEndpoints?count=1"
    topic_list = []
    while True:
        # fetch query
        response = requests.get(next_topic_uri, auth=HTTPBasicAuth(USER, PWD)).json()
        if response["data"]:  # skip empty items
            topic_dict = fetch_data(
                response["data"][0]["topicEndpointName"], "topic", semp_base
            )
            topic_dict["owner"] = response["data"][0]["owner"]
            topic_dict["respect_ttl_enabled"] = response["data"][0]["respectTtlEnabled"]
            topic_list.append(topic_dict)
        try:
            next_topic_uri = response["meta"]["paging"]["nextPageUri"]
        except KeyError:  # paging does not exist
            break
    return topic_list


def run(output: str, plant: str) -> str:
    """ Extracts information from solace via SEMP interface and returns it as json str

    Parameters
    ----------
    output
        defines what will be printed to stdout
    plant
        abbreviation of plant for specific configuration, e.g. sz or clj
    """
    semp_base = (
        f"https://{PLANT_CONF[plant].solace_host}:{PLANT_CONF[plant].solace_port}/SEMP"
    )
    solace_metrics = {"solace_host": PLANT_CONF[plant].solace_host}
    if output == "status":
        server_status = get_server_status(semp_base)
        solace_metrics.update(
            {
                "severity_level": server_status[0],
                "operational-status": server_status[1],
                "solace_status": get_solace_status(semp_base),
            }
        )
    elif output == "endpoints":
        solace_metrics.update(
            {"endpoints": collect_queues(semp_base) + collect_topics(semp_base)}
        )
    elif output == "all":
        server_status = get_server_status(semp_base)
        solace_metrics.update(
            {
                "severity_level": server_status[0],
                "operational-status": server_status[1],
                "solace_status": get_solace_status(semp_base),
                "endpoints": collect_queues(semp_base) + collect_topics(semp_base),
            }
        )
    else:
        raise ValueError("Parameter 'output' must be either status, endpoints or all.")
    print(json.dumps(solace_metrics))


def main():
    """ Main entrypoint for execution
    (Set up logging if necessary, parse CLI arguments)

    Required cli arguments:
    * Output as str, either status, endpoints or all
    """
    # set up argument parsing
    cli_parser = argparse.ArgumentParser()
    cli_parser.add_argument("--o", dest=ARG_KW_OUTPUT, required=True)
    cli_parser.add_argument("--plant", dest=ARG_KW_PLANT, required=True)
    args = vars(cli_parser.parse_args())
    with setup_apm_agent(args[ARG_KW_PLANT]):
        run(args[ARG_KW_OUTPUT], args[ARG_KW_PLANT])


@contextmanager
def setup_apm_agent(plant: str) -> None:
    """ Setup  apm agent named after script file

    Parameters
    ----------
    plant
        plant name, e.g. sz or si
    """
    os.environ["ELASTIC_APM_SERVICE_NAME"] = f"solace_plant_{plant}"
    client = elasticapm.Client()
    elasticapm.instrument()
    client.begin_transaction("main")
    try:
        yield
    finally:
        client.end_transaction("main")


if __name__ == "__main__":
    main()
