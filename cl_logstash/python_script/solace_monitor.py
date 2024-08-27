"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

# standard python libraries
import argparse
# Getting Solace Key
import base64
import json
import warnings
from typing import List
from xml.etree import ElementTree

# official python libraries
import requests
import xmltodict
from requests.auth import HTTPBasicAuth

# own dependencies
from plant_config import PLANT_CONFIGURATION_COLLECTION
from solace_util import SolacePass

warnings.filterwarnings('ignore')


class SolaceInterface:
    """ Abstracts Solace interaction """

    def __init__(self, plant: str, vpn: str, items_per_page: int = 100) -> None:
        self.__initialize_credentials(plant)
        self.__initialize_plant_configuration(plant, vpn)
        self._items_per_page = items_per_page

    def __initialize_credentials(self, plant: str) -> None:
        solacePass = SolacePass()
        self._user = base64.b64decode(solacePass.user).decode('utf-8')
        self._password = base64.b64decode(solacePass.get_pwd(plant)).decode('utf-8')

    def __active_solace_host(self, host_list: list) -> str:
        active_solace_host = host_list[0]
        if len(host_list) == 2:
            # TODO: parameterize the  Solace port
            health_check_url = f"http://{active_solace_host}:5550/health-check/direct-active"
            active_response = requests.get(health_check_url, auth=HTTPBasicAuth(self._user, self._password))
            active_response_code = active_response.status_code
            if active_response_code != 200:
                active_solace_host = host_list[1]
            return active_solace_host
        elif len(host_list) == 1:
            return active_solace_host

    def __initialize_plant_configuration(self, plant: str, vpn: str) -> None:
        try:
            plant_conf = PLANT_CONFIGURATION_COLLECTION[plant]
        except KeyError:
            KeyError("No configuration available for plant %s", plant)
        self._solace_port = plant_conf.solace_port
        self._vpn = vpn
        self._cluster = plant_conf.cluster
        self._solace_host = self.__active_solace_host(plant_conf.solace_host)

    def __initialize_next_page(self, endpoint_type: str) -> str:
        return (
            f"{self._get_base_url()}/v2/monitor/msgVpns/{self._vpn}/"
            f"{endpoint_type}?count={self._items_per_page}"
        )

    def __check_txflow_page(self, endpoint_type: str, consumer: str) -> str:
        return (
            f"{self._get_base_url()}/v2/monitor/msgVpns/{self._vpn}/"
            f"{endpoint_type}/{consumer}/txFlows"
        )

    def __check_msgqueue_page(self, endpoint_type: str, consumer: str) -> str:
        return (
            f"{self._get_base_url()}/v2/monitor/msgVpns/{self._vpn}/"
            f"{endpoint_type}/{consumer}/msgs"
        )

    def _get_base_url(self) -> str:
        """ Return Solace base url """
        return f"https://{self._solace_host}:{self._solace_port}/SEMP"

    def _extract_status_metrics(self, solace_response: requests.Request) -> None:
        """ Extract metric information from Solace server response
        solace_status: http response code of request
        operational-status: Internal Redundancy State for dev system
        """
        self._solace_status = solace_response.status_code
        self._operational_status = (
            ElementTree.fromstring(solace_response.content)
            .findall(".//operational-status")[0]
            .text
        )

    def _query_server_metrics(self) -> requests.Request:
        """ Run query agains SEMP server to return relevant server metrics """
        try:
            response = requests.get(self._get_base_url(), auth=HTTPBasicAuth(self._user, self._password),
                                    data="<rpc><show> <message-spool></message-spool></show></rpc>")
            response.raise_for_status()
        except requests.exceptions.HTTPError as err:
            raise SystemExit(err)
        except requests.exceptions.RequestException as err2:
            raise SystemExit(err2)
        return response

    def _get_endpoints_batch(self) -> json:
        try:
            response = requests.get(self._next_page, auth=HTTPBasicAuth(self._user, self._password))
            response.raise_for_status()
        except requests.exceptions.HTTPError as err:
            raise SystemExit(err)
        except requests.exceptions.RequestException as err2:
            raise SystemExit(err2)
        return response.json()

    @staticmethod
    def _get_next_page(solace_response: requests.Request) -> str:
        """Set next_page_url if available or to empty string otherwise"""
        try:
            next_page = solace_response["meta"]["paging"]["nextPageUri"]
        except KeyError:
            next_page = ""
        return next_page

    @staticmethod
    def _get_queues_from_batch(self: str, batch: dict) -> List[dict]:
        if "data" in batch.keys():
            temp = [queue for queue in batch["data"] if "BridgeQueue" not in queue["queueName"]]
            for x in range(len(temp)):
                temp[x]['activity_state'] = None
                self._consumer = temp[x]["queueName"]
                temp[x]['activity_state'] = self._get_activity_state('queues')
                temp[x]['cluster'] = self._cluster
                spoolusage, messagecount = self._query_spoolusage('queue')
                temp[x]['spoolmemoryused'] = spoolusage
                temp[x]['message_queue_count'] = messagecount
            return [queue for queue in temp]

    def _get_queues(self) -> None:
        self._queues = []
        self._next_page = self.__initialize_next_page("queues")
        while self._next_page:
            queue_batch = self._get_endpoints_batch()
            self._queues += self._get_queues_from_batch(self, queue_batch)
            # ToDo: Investigate content of collection field
            self._next_page = self._get_next_page(queue_batch)

    def __unify_name_key_for_topics_and_queues(self) -> None:
        for topic in self._topics:
            topic["name"] = topic.pop("topicEndpointName")
        for queue in self._queues:
            queue["name"] = queue.pop("queueName")

    def __add_endpoint_type(self) -> None:
        for topic in self._topics:
            topic["endpoint_type"] = "topic"
        for queue in self._queues:
            queue["endpoint_type"] = "queue"

    def _get_consumer(self, endpoint: str):
        """ Replacing '/' and '#' in queue's name for constructing URL"""
        if endpoint == "queues":
            temp = self._consumer
            consumer = temp.replace("/", "%2F")
            consumer = consumer.replace("#", "%2F")
            return consumer
        else:
            return self._consumer

    def _get_activity_state(self, endpoint: str) -> json:
        """ Fetch Activity_State of consumers of Topics/Queues using txflow API"""
        consumer = self._get_consumer(endpoint)
        url = self.__check_txflow_page(endpoint, consumer)
        try:
            response = requests.get(url, auth=HTTPBasicAuth(self._user, self._password))
            response.raise_for_status()
        except requests.exceptions.HTTPError as err:
            if err.response.status_code == 400:
                return 'non-active-consumer'
            else:
                raise SystemExit(err)
                return 'non-active-consumer'
        except requests.exceptions.RequestException as err2:
            raise SystemExit(err2)
            return 'None'
        else:
            output = response.json()
            if len(output['data']) > 0:
                return output['data'][0]['activityState']
            else:
                return 'non-active-consumer'

    def _query_spoolusage(self, endpoint) -> requests.Request:
        """ Run query agains SEMP server to return relevant server metrics """
        data = "<rpc><show><{0}><name>{1}</name><vpn-name>{2}</vpn-name><detail></detail></{0}></show></rpc>".format(
            endpoint, self._consumer, self._vpn)

        try:
            response = requests.get(self._get_base_url(), auth=HTTPBasicAuth(self._user, self._password), data=data)
            response.raise_for_status()
        except requests.exceptions.HTTPError as err:
            raise SystemExit(err)
        except requests.exceptions.RequestException as err2:
            raise SystemExit(err2)
        else:
            spoolusage = 0
            num_messages_spooled = 0
            data_dict = xmltodict.parse(response.content)
            str_data = json.dumps(data_dict)
            json_data = json.loads(str_data)

            try:
                if "error" not in str(response.content):
                    if "current-spool-usage-in-mb" in str_data:
                        spoolusage = round(float(id_generator(json_data, "current-spool-usage-in-mb")), 3)
                        num_messages_spooled = int(id_generator(json_data, "num-messages-spooled"))

            except Exception as err:
                raise SystemExit(err)

            return spoolusage, num_messages_spooled

    @staticmethod
    def _get_topics_from_batch(self: str, batch: dict) -> List[dict]:
        if "data" in batch.keys():
            temp = batch["data"]
            for x in range(len(temp)):
                temp[x]['activity_state'] = None
                self._consumer = temp[x]["topicEndpointName"]
                temp[x]['activity_state'] = self._get_activity_state('topicEndpoints')
                temp[x]['cluster'] = self._cluster
                spoolusage, messagecount = self._query_spoolusage('topic-endpoint')
                temp[x]['spoolmemoryused'] = spoolusage
                temp[x]['message_queue_count'] = messagecount
            return [topic for topic in temp]

    def _get_topics(self) -> None:
        self._topics = []
        self._next_page = self.__initialize_next_page("topicEndpoints")
        while self._next_page:
            topics_batch = self._get_endpoints_batch()
            self._topics += self._get_topics_from_batch(self, topics_batch)
            self._next_page = self._get_next_page(topics_batch)

    def get_endpoint_metrics(self) -> str:
        """ Collect endpoint metrics and return as json """
        self._get_topics()
        self._get_queues()
        self.__unify_name_key_for_topics_and_queues()
        self.__add_endpoint_type()
        return json.dumps(
            {"solace_host": self._solace_host, "endpoints": self._topics + self._queues}
        )

    def get_server_metrics(self) -> str:
        """ Collect server metrics and return as json """
        server_response = self._query_server_metrics()
        self._extract_status_metrics(server_response)
        return json.dumps(
            {
                "solace_host": self._solace_host,
                "solace_status": self._solace_status,
                "operational-status": self._operational_status,
            }
        )


def id_generator(json_data, key):
    for k, v in json_data.items():
        if k == key:
            return v
        elif isinstance(v, dict):
            for id_val in id_generator(v, key):
                return id_val


def get_cli_arguments() -> dict:
    """ Extract arguments passed to function during cli call"""
    cli_parser = argparse.ArgumentParser()
    cli_parser.add_argument("--metric", dest="metric", required=True)
    cli_parser.add_argument("--plant", dest="plant", required=True)
    cli_parser.add_argument("--vpn", dest="vpn", required=True)
    return vars(cli_parser.parse_args())


def collect_solace_metrics() -> None:
    """ Collect solace metrics and print to stdout as json"""
    cli_arguments = get_cli_arguments()
    solace = SolaceInterface(cli_arguments["plant"], cli_arguments["vpn"])
    if cli_arguments["metric"] == "server":
        print(solace.get_server_metrics())
    elif cli_arguments["metric"] == "endpoints":
        print(solace.get_endpoint_metrics())

    else:
        raise ValueError("Metrics argument must be either 'server' or 'endpoints'.")


if __name__ == "__main__":
    collect_solace_metrics()
