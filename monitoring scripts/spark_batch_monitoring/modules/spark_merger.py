"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import logging

from .log_utils import log_parser, senddata_to_logstash
from .ssh_connection import SSHConnection
from .utils import ConfigManager


class SparkMerger:
    """
    Initialize the SparkMerger class for handling Spark job logs.

    @param pipeline: Name of the pipeline being monitored.
    @param cluster: Name of the cluster where the pipeline is running.
    @param greplist: List of keywords to grep in the logs.
    """

    def __init__(self, pipeline: str, cluster: str, greplist: list) -> None:
        self.logger = logging.getLogger(__name__)
        self.logger.info(f"Starting SparkMerger for cluster '{cluster}' and pipeline '{pipeline}'")

        self._pipeline = pipeline
        self._cluster = cluster
        self._grep_list = greplist

        # Load application config and credentials
        self.config_manager = ConfigManager(self._pipeline, self._cluster)
        self.app_config = self.config_manager.get_logstash_cred()
        self._credentials = self.config_manager.get_technical_cred()

    def run(self) -> None:
        """
        Run the main process of the Spark merger.
        """
        self.logger.info(f"Running Spark merger for cluster '{self._cluster}'")
        self.ssh_connection = SSHConnection(
            host=self.app_config['host'],
            user=self._credentials['user'],
            passwd=self._credentials['password']
        )

        if not self.ssh_connection.initialize():
            self.logger.error("SSH Connection Failed")
            return

        try:
            for app in self.app_config['applications']:
                self._process_application(app)
        finally:
            self.ssh_connection.close()
            self.logger.info('Successfully processed all applications.')

    def _process_application(self, app: str) -> None:
        """
        Process logs for a given application.

        @param app: Name of the application.
        """
        self.logger.info(f"Processing application: {app}")

        app_id, merger_logs = self._fetch_application_logs(app)
        if not app_id:
            return

        final_output = self._parse_logs(merger_logs, app_id, app)
        if final_output:
            self.logger.info("Sending logs to Logstash")
            response = senddata_to_logstash(final_output, self.app_config['logstash_host'],
                                            self.app_config['logstash_port']
                                            )
            if response is not None:
                self.logger.info("Logs sent to Logstash successfully.")
            else:
                self.logger.error("Error sending data to Logstash")

    def _fetch_application_logs(self, app: str) -> tuple:
        """
        Fetch application logs using SSH commands.

        @param app: Name of the application.
        @return: Tuple containing application ID and logs.
        """
        self.logger.info(f"Fetching application ID and logs for '{app}'")
        return self._ssh_command_execution(app)

    def _ssh_command_execution(self, application: str) -> tuple:
        """
        Execute SSH commands to get the application ID and corresponding logs.

        @param application: Name of the application.
        @return: Tuple containing application ID and logs.
        """
        status, app_id = self.ssh_connection.get_merger_application_id(application)
        if not status:
            self.logger.error("Failed to fetch application ID")
            return None, []

        final_list = []
        for name in self._grep_list:
            merger_logs = self.ssh_connection.get_yarn_logs(app_id, name)
            parsed_logs = log_parser(merger_logs)
            final_list.extend(filter(None, parsed_logs))
        return app_id, final_list

    def _parse_logs(self, logs: list, app_id: str, app: str) -> list:
        """
        Parse logs and prepare them for sending to Logstash.

        @param logs: List of log entries.
        @param app_id: Application ID associated with the logs.
        @param app: Name of the application.
        @return: Parsed log entries.
        """
        self.logger.info("Parsing logs")
        parsed_logs = [self._parse_log(log, app_id, app) for log in logs if self._parse_log(log, app_id, app)]
        return parsed_logs

    def _parse_log(self, log: dict, app_id: str, app: str) -> dict:
        """
        Parse an individual log entry.

        @param log: Log entry to parse.
        @param app_id: Application ID associated with the log.
        @param app: Name of the application.
        @return: Parsed log entry or None if parsing fails.
        """
        try:
            timestamp = log['timestamp'].split(",")[0] if "," in log['timestamp'] else log['timestamp']
            return {
                "application_id": app_id,
                "log_timestamp": timestamp,
                "log_level": log['loglevel'],
                "message": log['log_message'],
                "application_name": app,
                "logger_name": log['loggername'],
                "hostname": self.app_config['host'],
                "cluster": self._cluster,
                "pipeline": self._pipeline
            }
        except KeyError as e:
            self.logger.error(f"KeyError occurred while parsing log: {e}")
        except TypeError:
            self.logger.error("TypeError occurred while parsing log")
        return None
