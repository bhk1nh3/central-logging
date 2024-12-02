
"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import json
from typing import List
from xml.etree import ElementTree
import xmltodict
import requests
from requests.auth import HTTPBasicAuth

from modules.solace_helper import (_initialize_credentials, _initialize_plant_configuration,
                                   _query_server_metrics, _get_next_page)
from utils.solace_util import *

logger = setup_logging(console_output=False)
import warnings
warnings.filterwarnings('ignore')


class SolaceInterface:
    """ Abstracts Solace interaction """

    def __init__(self, plant: str, vpn: str, items_per_page: int = 100) -> None:
        """
        Initialize the SolaceMonitor class with plant-specific configuration, VPN, and pagination settings.

        @param plant: Identifier of the plant used to retrieve relevant credentials and settings.
        @param vpn: VPN identifier for establishing a secure connection to the plant.
        @param items_per_page: The number of items per page for paginated API responses (default: 100).
        @return: None
        """
        self._user, self._password = _initialize_credentials(plant)
        self._solace_port, self._cluster, self._solace_host = _initialize_plant_configuration(plant, vpn, self._user, self._password)
        self._vpn = vpn
        self._items_per_page = items_per_page
        self._next_page = None
        self._consumer = ""
        logger.info("SolaceMonitor initialized with plant: %s, VPN: %s, items_per_page: %d", plant, vpn, items_per_page)

    def __initialize_next_page(self, endpoint_type: str) -> str:
        """
        Generate the URL for the next page of results in a paginated Solace API request.

        @param endpoint_type: The type of endpoint to query (e.g., 'queues', 'clients').
        @return: The full URL as a string for the paginated Solace API endpoint.
        """
        next_page_url = (
            f"{self._get_base_url()}/v2/monitor/msgVpns/{self._vpn}/"
            f"{endpoint_type}?count={self._items_per_page}"
        )
        logger.debug("Generated next page URL: %s", next_page_url)
        return next_page_url

    def __check_txflow_page(self, endpoint_type: str, consumer: str) -> str:
        """
        Generate the URL to check transaction flow details for a specific consumer in Solace.

        @param endpoint_type: The type of endpoint to query (e.g., 'queues', 'clients').
        @param consumer: The identifier for the consumer whose transaction flow details are to be retrieved.
        @return: The full URL as a string for accessing the consumer's transaction flow details.
        """
        txflow_url = (
            f"{self._get_base_url()}/v2/monitor/msgVpns/{self._vpn}/"
            f"{endpoint_type}/{consumer}/txFlows"
        )
        logger.debug("Generated transaction flow URL for consumer %s: %s", consumer, txflow_url)
        return txflow_url

    def __check_msgqueue_page(self, endpoint_type: str, consumer: str) -> str:
        """
        Generate the URL to check message queue details for a specific consumer in Solace.

        @param endpoint_type: The type of endpoint to query (e.g., 'queues', 'clients').
        @param consumer: The identifier for the consumer whose message queue details are to be retrieved.
        @return: The full URL as a string for accessing the consumer's message queue details.
        """
        msgqueue_url = (
            f"{self._get_base_url()}/v2/monitor/msgVpns/{self._vpn}/"
            f"{endpoint_type}/{consumer}/msgs"
        )
        logger.debug("Generated message queue URL for consumer %s: %s", consumer, msgqueue_url)
        return msgqueue_url

    def _get_base_url(self) -> str:
        """
        Generate and return the base URL for Solace API requests.

        @return: The base URL as a string for Solace API requests.
        """
        base_url = f"https://{self._solace_host}:{self._solace_port}/SEMP"
        logger.debug("Constructed Solace base URL: %s", base_url)
        return base_url

    def _extract_status_metrics(self, solace_response: requests.Response) -> None:
        """
        Extract status metrics from the Solace server response.

        @param solace_response: The response object from a Solace API request containing status information.
        @return: None
        """
        self._solace_status = solace_response.status_code
        try:
            self._operational_status = (
                ElementTree.fromstring(solace_response.content)
                .findall(".//operational-status")[0]
                .text
            )
            logger.debug("Extracted operational status: %s", self._operational_status)
        except IndexError:
            logger.error("Operational status not found in the response.")
            self._operational_status = "Unknown"
        logger.debug("Solace status code: %d", self._solace_status)

    def _get_endpoints_batch(self) -> json:
        """
        Fetch a batch of endpoint data from the Solace server.

        @return: The JSON response containing the endpoint data.
        @raises SystemExit: If there is an HTTP error or a request exception, the program will exit.
        @raises AttributeError: If the '_next_page' attribute is not set, an AttributeError is raised.
        """
        if not self._next_page:
            logger.error("The '_next_page' attribute is not set.")
            raise AttributeError("The '_next_page' attribute is not set.")
        try:
            response = requests.get(self._next_page, auth=HTTPBasicAuth(self._user, self._password), verify=False)
            response.raise_for_status()
            logger.debug("Successfully fetched endpoint data from: %s", self._next_page)
        except requests.exceptions.HTTPError as err:
            logger.error("HTTP error occurred: %s", err)
            raise SystemExit(err)
        except requests.exceptions.RequestException as err2:
            logger.error("Request exception occurred: %s", err2)
            raise SystemExit(err2)
        return response.json()

    def _get_queues_from_batch(self, batch: dict) -> List[dict]:
        """
        Extract and process queues from a Solace API batch response.

        @param batch: The Solace API batch response containing a list of queue data.
        @return: A list of dictionaries representing the processed queues, with enriched data.
        """
        if "data" not in batch:
            logger.warning("No 'data' key found in the batch response.")
            return []
        queues = [queue for queue in batch["data"] if "BridgeQueue" not in queue["queueName"]]

        for queue in queues:
            queue['activity_state'] = None
            self._consumer = queue["queueName"]
            queue['activity_state'] = self._get_activity_state('queues')
            queue['cluster'] = self._cluster
            spool_usage, message_count = self._query_spoolusage('queue')
            queue['spoolmemoryused'] = spool_usage
            queue['message_queue_count'] = message_count
        return queues

    def _get_queues(self) -> None:
        """
        This method fetches queue data from the Solace API in a paginated manner. It continues fetching
        subsequent pages of queue data until no further pages are available. For each batch of queues
        received, the method processes and adds the enriched queue data to the `_queues` attribute.

        @return: None
        """
        self._queues = []
        self._next_page = self.__initialize_next_page("queues")

        while self._next_page:
            queue_batch = self._get_endpoints_batch()
            # self._queues += self._get_queues_from_batch(self, queue_batch)
            self._queues += self._get_queues_from_batch(queue_batch)
            # ToDo: Investigate content of collection field
            self._next_page = _get_next_page(queue_batch)
        logger.info("Completed fetching queues. Total queues fetched: %d", len(self._queues))

    def _unify_name_key_for_topics_and_queues(self) -> None:
        """
        Unify the key names for topics and queues in the internal data structures.

        @return: None
        """
        for topic in self._topics:
            topic["name"] = topic.pop("topicEndpointName")
        for queue in self._queues:
            queue["name"] = queue.pop("queueName")
        logger.info("Unified 'name' key for topics and queues.")

    def _add_endpoint_type(self) -> None:
        """
        Add the 'endpoint_type' field to topics and queues.
        @return: None
        """
        for topic in self._topics:
            topic["endpoint_type"] = "topic"
        for queue in self._queues:
            queue["endpoint_type"] = "queue"
        logger.info("Added 'endpoint_type' field for topics and queues.")

    def _get_consumer(self, endpoint: str):
        """
        Replace special characters in the queue's name for constructing the URL.
        @param endpoint: The type of endpoint (e.g., 'queues') used to determine whether to encode the consumer name.
        @return: The formatted consumer name with URL-encoded special characters, if applicable.
        """
        if endpoint == "queues":
            temp = self._consumer
            consumer = temp.replace("/", "%2F")
            consumer = consumer.replace("#", "%2F")
            logger.info("Replaced '/' and '#' in consumer name for URL encoding: %s", consumer)
            return consumer
        else:
            return self._consumer

    def _get_activity_state(self, endpoint: str):
        """
        Get the activity state of a consumer based on the endpoint.

        @param endpoint: The type of endpoint (e.g., 'queues') used to retrieve the consumer's activity state.
        @return: The activity state of the consumer ('active', 'non-active-consumer', etc.).
        """
        consumer = self._get_consumer(endpoint)
        url = self.__check_txflow_page(endpoint, consumer)
        try:
            response = requests.get(url, auth=HTTPBasicAuth(self._user, self._password), verify=False)
            response.raise_for_status()
        except requests.exceptions.HTTPError as err:
            if err.response.status_code == 400:
                logger.warning("Received 400 status code for consumer %s: non-active-consumer", consumer)
                return 'non-active-consumer'
            else:
                raise SystemExit(err)
        except requests.exceptions.RequestException as err2:
            raise SystemExit(err2)
        else:
            output = response.json()
            if len(output['data']) > 0:
                activity_state = output['data'][0]['activityState']
                logger.info("Activity state for consumer %s: %s", consumer, activity_state)
                return activity_state
            else:
                logger.warning("No activity data found for consumer %s: non-active-consumer", consumer)
                return 'non-active-consumer'

    def _query_spoolusage(self, endpoint):
        """
        Query the SEMP server to retrieve spool usage and message count for a specified endpoint.

        @param endpoint: The type of endpoint (e.g., 'queue', 'topic') to query spool usage and message count.
        @return: A tuple containing the spool usage (in MB) and the number of messages spooled.
        """
        data = "<rpc><show><{0}><name>{1}</name><vpn-name>{2}</vpn-name><detail></detail></{0}></show></rpc>".format(
            endpoint, self._consumer, self._vpn)
        try:
            response = requests.get(self._get_base_url(), auth=HTTPBasicAuth(self._user, self._password), data=data,
                                    verify=False)
            response.raise_for_status()
        except requests.exceptions.HTTPError as err:
            logger.error("HTTP error while querying spool usage for %s: %s", self._consumer, err)
            raise SystemExit(err)
        except requests.exceptions.RequestException as err2:
            logger.error("Request error while querying spool usage for %s: %s", self._consumer, err2)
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
                        spoolusage = round(float(search_for_key("current-spool-usage-in-mb", json_data)), 3)
                        num_messages_spooled = search_for_key("num-messages-spooled", json_data)
                    logger.info("Spool usage for %s: %s MB, Number of messages spooled: %s", self._consumer, spoolusage,
                                num_messages_spooled)
                else:
                    logger.warning("Error in response when querying spool usage for %s: %s", self._consumer,
                                   response.content)
            except Exception as err:
                logger.error("Error parsing response for spool usage query for %s: %s", self._consumer, err)
                raise SystemExit(err)
            return spoolusage, num_messages_spooled

    def _get_topics_from_batch(self, batch: dict) -> List[dict]:
        """
        Process a batch of topics and add relevant metrics.

        @param batch: A dictionary containing a batch of topics, where each topic is a dictionary.
        @return: A list of dictionaries, where each dictionary represents a topic with the added metrics.
        """
        if "data" in batch:
            topics = batch["data"]
            for topic in topics:
                topic['activity_state'] = None
                self._consumer = topic["topicEndpointName"]
                topic['activity_state'] = self._get_activity_state('topicEndpoints')
                topic['cluster'] = self._cluster
                spoolusage, messagecount = self._query_spoolusage('topic-endpoint')
                topic['spoolmemoryused'] = spoolusage
                topic['message_queue_count'] = messagecount
            return topics
        else:
            return []

    def _get_topics(self) -> None:
        """
        Retrieve topics data from the Solace server by paginating through topic endpoints.
        @return: None
        """
        self._topics = []
        self._next_page = self.__initialize_next_page("topicEndpoints")
        while self._next_page:
            topics_batch = self._get_endpoints_batch()
            # self._topics += self._get_topics_from_batch(self,topics_batch)
            self._topics += self._get_topics_from_batch(topics_batch)
            self._next_page = _get_next_page(topics_batch)

    def get_endpoint_metrics(self) -> str:
        """
       Collect endpoint metrics for topics and queues and return the data as a JSON string.

       @return: JSON string representing the combined endpoint metrics for topics and queues.
       """
        logger.info("Starting to collect endpoint metrics for Solace host: %s", self._solace_host)
        self._get_topics()
        self._get_queues()
        self._unify_name_key_for_topics_and_queues()
        self._add_endpoint_type()
        return json.dumps(
            {"solace_host": self._solace_host, "endpoints": self._topics + self._queues}
        )

    def get_server_metrics(self) -> str:
        """
       Collect server metrics and return the data as a JSON string.

       @return: JSON string representing the collected server metrics.
       """
        logger.info("Starting to collect server metrics for Solace host: %s", self._solace_host)
        server_response = _query_server_metrics(self._get_base_url(), self._user, self._password)
        self._extract_status_metrics(server_response)
        return json.dumps(
            {
                "solace_host": self._solace_host,
                "solace_status": self._solace_status,
                "operational-status": self._operational_status,
            }
        )

