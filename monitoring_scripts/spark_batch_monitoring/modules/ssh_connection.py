"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import base64
import logging
import time

import paramiko

logger = logging.getLogger(__name__)


class SSHConnection:
    """
    Handles SSH connection and related operations.
    """

    def __init__(self, host: str, user: str, passwd: str):
        """
        Initialize the SSHConnection object.

        @param host: The hostname or IP address of the SSH server.
        @param user: The username for the SSH connection (base64 encoded).
        @param passwd: The password for the SSH connection (base64 encoded).
        """
        self.host = host
        self.user = user
        self.passwd = passwd
        self.client = None

    def initialize(self) -> bool:
        """Establish an SSH connection.

        @return: True if the connection was successfully established, False otherwise.
        """
        logger.info(f"Initializing SSH connection to {self.host}")
        MAX_RETRIES = 10
        retries = 0
        self.user, self.passwd = self.initialize_credentials(self.user, self.passwd)

        while retries < MAX_RETRIES:
            try:
                self.client = paramiko.SSHClient()
                self.client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
                self.client.connect(self.host, username=self.user, password=self.passwd)
                logger.info(f"Successfully connected to {self.host} on attempt {retries + 1}.")
                return True
            except paramiko.SSHException:
                retries += 1
                logger.error(f"Connection to {self.host} failed, Retry: {retries}")
                time.sleep(3)
        logger.error("Max retries reached. Connection failed.")
        return False

    def close(self):
        """Close the SSH connection.

        This method closes the SSH connection if it is currently open.
        """
        if self.client:
            self.client.close()
            logger.info(f"Connection to {self.host} closed.")

    @staticmethod
    def initialize_credentials(user: str, passwd: str) -> tuple:
        """Decode base64-encoded username and password.

        @param user: The base64 encoded username.
        @param passwd: The base64 encoded password.
        @return: A tuple containing the decoded username and password.
        """
        return str(base64.b64decode(user), "utf-8"), str(base64.b64decode(passwd), "utf-8")

    def execute_command(self, command: str) -> tuple:
        """
        Execute a command on the remote machine.

        @param command: Command to execute on the remote machine.
        @return: A tuple containing the command output and error message.
        """
        if not self.client:
            logger.error("SSH client is not initialized.")
            return False, "Client not connected."

        logger.info(f"Executing command: {command}")
        stdin, stdout, stderr = self.client.exec_command(command)
        return stdout.read().decode(), stderr.read().decode()

    def get_merger_application_id(self, application) -> tuple:
        """
        Retrieve the merger application ID for a given application.

        @param application: The name of the application to fetch the merger application ID for.
        @return: A tuple containing success status and the application ID or error message.
        """
        command = f"yarn application -appStates FINISHED -list | grep {application} | awk '{{print $1}}' | sort -nr | head -1"
        logger.info(f"Execution of YARN command to fetch merger application ID - {command}")

        stdout, stderr = self.execute_command(command)
        app_id = stdout.strip()

        if app_id:
            logger.info(f"Merger application ID for the {application} application - {app_id}")
            return True, app_id
        else:
            return False, "Merger ID not able to fetch"

    def get_yarn_logs(self, app_id, app_name) -> list:
        """
        Fetch the YARN logs for a given application ID and name.

        @param app_id: The application ID to fetch logs for.
        @param app_name: The name of the application to filter the logs.
        @return: A list of log lines from the YARN logs.
        """
        command = f"yarn logs -applicationId {app_id} | grep {app_name}"
        logger.info(f"Execution of YARN command to fetch YARN logs - {command}")
        stdout, stderr = self.execute_command(command)
        return stdout.splitlines()
