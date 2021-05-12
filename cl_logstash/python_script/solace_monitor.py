""" This script is called by logstash frequently to extract meta information about
the health and status of the solace server and queues
"""

# standard python libraries
import argparse
import json
from typing import List
import os
from xml.etree import ElementTree

# official python libraries
import requests
from requests.auth import HTTPBasicAuth

# own dependencies
from plant_config import PLANT_CONFIGURATION_COLLECTION


class SolaceInterface:
    """ Abstracts Solace interaction """

    def __init__(self, plant: str, items_per_page: int = 10) -> None:
        self.__initialize_plant_configuration(plant)
        self.__initialize_credentials()
        self._items_per_page = items_per_page

    def __initialize_credentials(self) -> None:
        try:
            self._user = os.environ["SOLACE_USER"]
        except KeyError:
            raise KeyError("Set Solace user in environment variable SOLACE_USER.")
        try:
            self._password = os.environ["SOLACE_PASSWORD"]
        except KeyError:
            raise KeyError(
                "Set Solace password in environment variable SOLACE_PASSWORD"
            )

    def __initialize_plant_configuration(self, plant: str) -> None:
        try:
            plant_conf = PLANT_CONFIGURATION_COLLECTION[plant]
        except KeyError:
            KeyError("No configuration available for plant %s", plant)
        self._solace_port = plant_conf.solace_port
        self._vpn = plant_conf.vpn
        self._solace_host = plant_conf.solace_host

    def __initialize_next_page(self, endpoint_type: str) -> str:
        return (
            f"{self._get_base_url()}/v2/monitor/msgVpns/{self._vpn}/"
            f"{endpoint_type}?count={self._items_per_page}"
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
        return requests.get(
            self._get_base_url(),
            auth=HTTPBasicAuth(self._user, self._password),
            data="<rpc><show> <message-spool></message-spool></show></rpc>",
        )

    def _get_endpoints_batch(self) -> json:
        return requests.get(
            self._next_page, auth=HTTPBasicAuth(self._user, self._password)
        ).json()

    @staticmethod
    def _get_next_page(solace_response: requests.Request) -> str:
        """Set next_page_url if available or to empty string otherwise"""
        try:
            next_page = solace_response["meta"]["paging"]["nextPageUri"]
        except KeyError:
            next_page = ""
        return next_page

    @staticmethod
    def _get_queues_from_batch(batch: dict) -> List[dict]:
        if "data" in batch.keys():
            return [
                queue
                for queue in batch["data"]
                if "BridgeQueue" not in queue["queueName"]
            ]

    def _get_queues(self) -> None:
        self._queues = []
        self._next_page = self.__initialize_next_page("queues")
        while self._next_page:
            queue_batch = self._get_endpoints_batch()
            self._queues += self._get_queues_from_batch(queue_batch)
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

    @staticmethod
    def _get_topics_from_batch(batch: dict) -> List[dict]:
        if "data" in batch.keys():
            return [topic for topic in batch["data"]]

    def _get_topics(self) -> None:
        self._topics = []
        self._next_page = self.__initialize_next_page("topicEndpoints")
        while self._next_page:
            topics_batch = self._get_endpoints_batch()
            self._topics += self._get_topics_from_batch(topics_batch)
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


def get_cli_arguments() -> dict:
    """ Extract arguments passed to function during cli call"""
    cli_parser = argparse.ArgumentParser()
    cli_parser.add_argument("--metric", dest="metric", required=True)
    cli_parser.add_argument("--plant", dest="plant", required=True)
    return vars(cli_parser.parse_args())


def collect_solace_metrics() -> None:
    """ Collect solace metrics and print to stdout as json"""
    cli_arguments = get_cli_arguments()
    solace = SolaceInterface(cli_arguments["plant"])
    if cli_arguments["metric"] == "server":
        print(solace.get_server_metrics())
    elif cli_arguments["metric"] == "endpoints":
        print(solace.get_endpoint_metrics())
    else:
        raise ValueError("Metrics argument must be either 'server' or 'endpoints'.")


if __name__ == "__main__":
    collect_solace_metrics()
