"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import requests

from modules.cookie_manager import CookieManager
from utils.helpers import get_epoch_times_in_milliseconds, send_to_logstash
from config.plant_config import *


class MetricsFetcher:
    """
    Fetches metrics data from given hostnames.
    """

    def __init__(self, hostname: str, cookie_manager_object: CookieManager):
        self.hostname = hostname
        self.cookie_manager = cookie_manager_object
        self.from_time, self.end_time = get_epoch_times_in_milliseconds()

    def _make_request(self, url: str):
        """
        Make a request to the given URL and return the JSON response.
        @param url: The URL to request.
        @return: The JSON response, or None if an error occurred.
        """
        try:
            cookies = self.cookie_manager.get_cookie(self.hostname['host'])
            response = requests.get(url, cookies=cookies, timeout=60, verify=cert_path)
            response.raise_for_status()
            return response.json()
        except requests.exceptions.HTTPError as err:
            logger.error(f"HTTP error occurred while making request to {url}: {err}")
            if "401 Client Error:" in str(err):  # Unauthorized
                logger.info(f"Unauthorized access detected. Attempting to re-authenticate for {self.hostname['host']}.")
                try:
                    cookies = self.cookie_manager.login_and_get_cookie(self.hostname['host'])
                    response = requests.get(url, cookies=cookies, timeout=60, verify=cert_path)
                    response.raise_for_status()
                    return response.json()
                except requests.exceptions.HTTPError as err:
                    logger.error(f"Re-authentication failed for {self.hostname['host']}: {err}")
                    return None
            return None
        except requests.exceptions.RequestException as err:
            logger.error(f"Request failed for {url}: {err}")
            return None

    def fetch_topic_data(self, topic_name: str) -> dict:
        """
        Fetch topic data for the given topic name.
        @param topic_name: The name of the topic.
        @return: The topic data, or None if an error occurred.
        """
        topic_url = (
            f"https://{self.hostname['host']}:{kafka_port}/api/v2/admin/metrics/aggregated/topics/"
            f"{topic_name}?from={self.from_time}&to={self.end_time}"
        )

        logger.info(f"Fetching topic data for: {topic_name} from {self.from_time} to {self.end_time}")
        data = self._make_request(topic_url)

        if data is None:
            logger.warning(f"Failed to fetch data for topic: {topic_name}")

        return data

    def combined_data(self, consumer_data: dict, topics_data: list) -> list:
        """
        Combine topic data with connected consumer group data.
        @param consumer_data: A list of all the consumer group's data.
        @param topics_data: A list of all the topics data.
        @return: A list of combined data.
        """
        combined = []
        logger.info("Combining topic data with consumer group data.")

        for topic in topics_data:
            if topic.get('consumerGroupToLag'):
                topic_without_consumers = {key: value for key, value in topic.items() if key != 'consumerGroupToLag'}
                for consumer in topic['consumerGroupToLag']:
                    consumer_dict = next(
                        (con_grp for con_grp in consumer_data if consumer['groupId'] == con_grp['id']),
                        consumer
                    )
                    final_data = self.process_consumer_data(consumer_dict, topic['topic_name'])
                    combined.append({**topic_without_consumers, **final_data})
            else:
                combined.append(topic)

        logger.info(f"Successfully combined data for {len(combined)} topics.")
        return combined

    def process_consumer_data(self, input_json: dict, topic_name: str) -> dict:
        """
        Process consumer data for the given topic name.
        @param input_json : The input consumer data.
        @param topic_name : The topic name.
        @return dict: A dictionary of processed consumer data.
        """
        logger.info(f"Processing consumer data for topic: {topic_name}")

        records = 1 if input_json.get("topicPartitionAssignments") else 0

        if records > 0:
            for topic, partitions in input_json["topicPartitionAssignments"].items():
                if topic == topic_name and partitions:
                    for partition, details in partitions.items():
                        logger.debug(f"Found matching partition {partition} for topic {topic_name}")
                        return {
                            "group_id": input_json["id"],
                            "state": input_json["state"],
                            "active": input_json["active"],
                            "topic_name": topic,
                            "topicPartitionAssignments": {
                                "partition": partition,
                                **details
                            }
                        }

        logger.warning(f"No partition assignments found for topic {topic_name}")
        return {
            "group_id": input_json["id"],
            "state": input_json["state"],
            "active": input_json["active"],
            "topicPartitionAssignments": {}
        }

    def fetch_consumer_group(self):
        """
        Fetch consumer group data for the given consumer group.
        @return: The consumer group data, or None if an error occurred.
        """
        logger.info(
            f"Fetching consumer group data from {self.hostname['host']} for "
            f"the time range: {self.from_time} to {self.end_time}")
        consumer_url = (
            f"https://{self.hostname['host']}:{kafka_port}/api/v1/admin/consumers/groups?"
            f"from={self.from_time}&to={self.end_time}"
        )

        try:
            response = self._make_request(consumer_url)
            if response:
                logger.debug("Consumer group data fetched successfully.")
            else:
                logger.warning("No consumer group data found.")
            return response
        except Exception as e:
            logger.error(f"Error occurred while fetching consumer group data: {e}")
            return None

    def fetch_all_topics(self):
        """
        Fetch all topics for the hostname.
        @return: The topics data, or None if an error occurred.
        """
        logger.info(f"Fetching all topics for {self.hostname['host']}")
        topics_url = f"https://{self.hostname['host']}:{kafka_port}/api/v1/admin/topics"

        try:
            response = self._make_request(topics_url)
            if response:
                logger.debug("Topics data fetched successfully.")
            else:
                logger.warning("No topics data found.")
            return response
        except Exception as e:
            logger.error(f"Error occurred while fetching topics: {e}")
            return None

    def process_metrics(self) -> None:
        """
        Fetch and process metrics data for each hostname.
        """
        try:
            # Fetch all topics data
            all_topics_data = self.fetch_all_topics()
            if not all_topics_data:
                logger.warning(f"No topics data found for {self.hostname['host']}")
                return
            # Fetch partition data for each topic
            prefix = 'me-datapublisher-p' if self.hostname['host'] == "si0vm09780.de.bosch.com" else ''
            topic_partition_data = [
                {**self.fetch_topic_data(topic['name']), 'topic_name': topic['name']}
                for topic in all_topics_data if not prefix or topic['name'].startswith(prefix)
            ]
            logger.debug(f"Fetched partition data for {len(topic_partition_data)} topics.")

            # Fetch consumer group data
            consumer_data = self.fetch_consumer_group()
            if not consumer_data:
                logger.warning(f"No consumer data found for {self.hostname['host']}")
                return

            logger.debug(f"Fetched consumer group data for {len(consumer_data)} groups.")

            # Combine data
            final_data = self.combined_data(consumer_data, topic_partition_data)
            logger.debug(f"Processed combined data for {len(final_data)} records.")

            # Output the data as JSON to a file
            self._output_json(self.hostname, final_data)
            logger.info("Metrics processing completed successfully.")

        except Exception as e:
            logger.error(f"An error occurred while processing metrics: {e}")

    @staticmethod
    def _output_json(hostname: str, data: list):
        """
        Output the collected data as JSON.
        @param hostname: The hostname data.
        @param data: The metrics data to output.
        @return: None
        """
        if data:
            logstash_data = {
                "name": hostname['name'],
                "kafka_host": hostname['host'],
                "metrics": data
            }
            send_to_logstash([logstash_data])
