""" This script is called by logstash frequently to extract meta information about
the health and status of the solace server and queues
"""

# standard python libraries
import argparse
import json
import os
from xml.etree import ElementTree

# official python libraries
import requests
from requests.auth import HTTPBasicAuth

# own dependencies
from plant_config import PLANT_CONFIGURATION_COLLECTION


class SolaceInterface:
    """ Abstracts Solace interaction """

    def __init__(self, plant: str) -> None:
        """ Initialize instance with plant configuration"""
        try:
            plant_conf = PLANT_CONFIGURATION_COLLECTION[plant]
        except KeyError:
            KeyError("No configuration available for plant %s", plant)
        self._solace_port = plant_conf.solace_port
        self._vpn = plant_conf.vpn
        self._solace_host = plant_conf.solace_host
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

    def _get_base_url(self) -> str:
        """ Return Solace base url """
        return f"https://{self._solace_host}:{self._solace_port}/SEMP"

    @staticmethod
    def _extract_status_metrics(solace_response: requests.Request) -> dict:
        """ Extract metric information from Solace server response
        solace_status: http response code of request
        operational-status: Internal Redundancy State for dev system
        """
        return {
            "solace_status": solace_response.status_code,
            "operational-status": ElementTree.fromstring(solace_response.content)
            .findall(".//operational-status")[0]
            .text,
        }

    def _query_server_metrics(self) -> requests.Request:
        """ Run query agains SEMP server to return relevant server metrics """
        return requests.get(
            self._get_base_url(),
            auth=HTTPBasicAuth(self._user, self._password),
            data="<rpc><show> <message-spool></message-spool></show></rpc>",
        )

    @staticmethod
    def get_endpoint_metrics() -> str:
        """ Collect endpoint metrics and return as json """
        return ""

    def get_server_metrics(self) -> dict:
        """ Collect server metrics and return as json """
        server_response = self._query_server_metrics()
        return self._extract_status_metrics(server_response)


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
        json.dumps(solace.get_server_metrics())
    elif cli_arguments["metric"] == "endpoints":
        json.dumps(solace.get_endpoint_metrics())
    else:
        raise ValueError("Metrics argument must be either 'server' or 'endpoints'.")


if __name__ == "__main__":
    collect_solace_metrics()
