"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import argparse
import json
import os
import time
import warnings

import requests
from requests.auth import HTTPBasicAuth

warnings.filterwarnings('ignore')

HOSTNAMES = [
    {"plant": "sandbox", "host": "si0vm05628.de.bosch.com", "name": "kfkae041"},
    {"plant": "rtp", "host": "rt0vm01391.de.bosch.com", "name": "prodrtpae"},
    {"plant": "pgp", "host": "pg0vm00105.apac.bosch.com", "name": "prodpgpae"},
    {"plant": "clj", "host": "cljvm00507.emea.bosch.com", "name": "prodcljpae"}

]
USERNAME = "<username>"
PASSWORD = "<password>"
PORT = 8587
CERT_PATH = "/usr/share/logstash/certificates/ca-bundle.crt"


class CookieManager:
    """ Manages cookies for different hostnames, including updating and retrieving cookies."""

    def __init__(self, username, password, cookie_file='cookie.json'):
        self.username = username
        self.password = password
        self.cookie_file = cookie_file

    def _load_cookies(self):
        """ Load cookies from the cookie file. """
        if os.path.exists(self.cookie_file):
            with open(self.cookie_file, 'r') as file:
                try:
                    return json.load(file)
                except json.JSONDecodeError:
                    return {}
        return {}

    def _save_cookies(self, cookies_data):
        """ Save cookies to the cookie file."""
        with open(self.cookie_file, 'w') as file:
            json.dump(cookies_data, file)

    def update_cookie(self, hostname, cookie):
        """  Updates the cookie for a given hostname in the cookie file. """
        cookies_data = self._load_cookies()
        cookies_data[hostname] = cookie
        self._save_cookies(cookies_data)

    def login_and_get_cookie(self, hostname):
        """ Logs in to the given hostname and retrieves a new cookie. """
        url = f"https://{hostname}:{PORT}/api/v1/admin/auth/login"
        response = requests.post(url, auth=HTTPBasicAuth(self.username, self.password), timeout=60,  verify=cert_path)
        response.raise_for_status()  # Raise an error for bad responses
        cookie = response.cookies.get_dict()
        self.update_cookie(hostname, cookie)
        return cookie

    def get_cookie(self, hostname):
        """ Retrieves the cookie for a given hostname from the cookie file or logs in to get a new cookie. """
        cookies_data = self._load_cookies()
        return cookies_data.get(hostname, self.login_and_get_cookie(hostname))


class MetricsFetcher:
    """ Fetches metrics data from given hostnames."""

    def __init__(self, hostname, cookie_manager):
        self.hostname = hostname
        self.cookie_manager = cookie_manager
        self.from_time, self.end_time = self._get_epoch_times_in_milliseconds()

    @staticmethod
    def _get_epoch_times_in_milliseconds():
        """ Get the current and start times in milliseconds for the query."""
        to_time = int(time.time() * 1000)
        from_time = to_time - (10 * 60 * 1000)
        return from_time, to_time

    def _make_request(self, url):
        """ Makes a request to the given URL and returns the JSON response. """
        try:
            cookies = self.cookie_manager.get_cookie(self.hostname['host'])
            response = requests.get(url, cookies=cookies, timeout=60,  verify=cert_path)
            response.raise_for_status()
            return response.json()

        except requests.exceptions.HTTPError as err:
            if "401 Client Error:" in str(err):  # Unauthorized
                try:
                    cookies = self.cookie_manager.login_and_get_cookie(self.hostname['host'])
                    response = requests.get(url, cookies=cookies, timeout=60,  verify=cert_path)
                    response.raise_for_status()
                    return response.json()
                except requests.exceptions.HTTPError as e:
                    return None
            else:
                return None

    def fetch_topic_data(self, topic_name):
        """ Fetches topic data for the given topic name."""
        topic_url = (
            f"https://{self.hostname['host']}:{PORT}/api/v2/admin/metrics/aggregated/topics/"
            f"{topic_name}?from={self.from_time}&to={self.end_time}"
        )
        return self._make_request(topic_url)

    @staticmethod
    def process_consumer(data, topic_list):
        return [
            {
                "group_id": input_json["id"],
                "state": input_json["state"],
                "active": input_json["active"],
                "topic_name": topic_name,
                "topicPartitionAssignments": {
                    "partition": partition_name,
                    **details

                }
            }

            for input_json in data if input_json["topicPartitionAssignments"]
            for topic_name, partitions in input_json["topicPartitionAssignments"].items()
            for partition_name, details in partitions.items() if topic_name in topic_list
        ]

    def fetch_consumer_group(self):
        """ Fetches consumer group data for the given consumer group."""
        consumer_url = (
            f"https://{self.hostname['host']}:{PORT}/api/v1/admin/consumers/groups?"
            f"from={self.from_time}&to={self.end_time}"
        )
        return self._make_request(consumer_url)

    def fetch_all_topics(self):
        """ Fetches all topics for the hostname."""
        topics_url = f"https://{self.hostname['host']}:{PORT}/api/v1/admin/topics"
        return self._make_request(topics_url)

    def process_metrics(self):
        """ Fetches and processes metrics data for each hostname. """
        topics_data = self.fetch_all_topics()
        combined_data = []

        for topic in topics_data:
            topic_name = topic['name']
            topic_metrics = self.fetch_topic_data(topic_name)
            topic_metrics['topic_name'] = topic_name
            combined_data.append(topic_metrics)

        results = self.fetch_consumer_group()
        combined_data += self.process_consumer(results, [topic['name'] for topic in topics_data])

        self._output_json(self.hostname, combined_data)

    @staticmethod
    def _output_json(hostname, data):
        """  Outputs the collected data as JSON. """
        if data:
            print(json.dumps({
                "name": hostname['name'],
                "kafka_host": hostname['host'],
                "metrics": data
            }, indent=3))


def get_cli_arguments():
    """  Extract arguments passed to function during CLI call. """
    cli_parser = argparse.ArgumentParser()
    cli_parser.add_argument("--plant", dest="plant", required=True)
    return vars(cli_parser.parse_args())


if __name__ == "__main__":
    cli_arguments = get_cli_arguments()

    host = next((h for h in HOSTNAMES if h['plant'] == cli_arguments['plant']), None)

    if host:
        cookie_manager = CookieManager(USERNAME, PASSWORD)
        fetcher = MetricsFetcher(host, cookie_manager)
        fetcher.process_metrics()
    else:
        print(f"No hostname found for plant {cli_arguments['plant']}")
