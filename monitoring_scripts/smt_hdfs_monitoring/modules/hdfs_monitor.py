"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import base64
from utils.utils import *
from config.logging_setup import setup_logging
from cryptography.fernet import Fernet

logger = setup_logging()


class HDFSMonitor:
    """
    Initialization of HDFS_monitor
    :param pipeline: name of the pipeline
    :param cluster: name of the cluster
    """
    def __init__(self, pipeline: str, cluster: str) -> None:
        self._pipeline = pipeline
        self._cluster = cluster
        self.__get_logstash_cred()
        self.__get_technical_cred()
        self.__main_func()

    def __get_logstash_cred(self) -> None:
        """
        Load Logstash pipeline and cluster configuration from the YAML file.
        Raises:
            Exception: If any error occurs while loading or reading the file.
        """
        filepath = get_cur_path() + "config/dir_path.yaml"
        logger.info("Loading configuration from %s", filepath)
        try:
            with open(filepath, 'r') as file:
                hdfs_config = yaml.safe_load(file)
            self._logstash = hdfs_config['logstash']
            self._pipe_config = hdfs_config[self._pipeline]
            self._config = hdfs_config['clusters'][self._cluster]
            logger.info("Successfully loaded config for pipeline: %s and cluster: %s", self._pipeline, self._cluster)
        except Exception as e:
            logger.error("Failed to load configuration: %s", e)
            raise

    def __get_technical_cred(self) -> None:
        """
        Load technical credentials from the 'credentials.toml' file.
        Raises:
            Exception: If any error occurs during the process.
        """
        filepath = get_cur_path() + "docker_mount_folder/credentials.yml"
        logger.info("Loading credentials from %s", filepath)
        try:
            with open(filepath, 'rb') as file:
                cred_config = yaml.safe_load(file)
            self._cred = cred_config['credentials']
            cipher_suite = Fernet(self._cred['key'].encode())

            def decrypt(encoded_data: str) -> str:
                decoded_data = cipher_suite.decrypt(base64.urlsafe_b64decode(encoded_data.encode()))
                return decoded_data.decode('utf-8')

            self._login_user = decrypt(self._cred['user'])
            self._login_pass = decrypt(self._cred['pass'])
            logger.info("Successfully loaded technical credentials.")
        except Exception as e:
            logger.error("Error loading credentials: %s", e)
            raise

    def __hdfs_command_execution(self, client: object, location: str) -> tuple:
        """
        Execute an HDFS command on a remote machine using SSH client and retrieve server time.
        @returns:tuple: A tuple containing output (str), error message (str), server date (str),
                         and formatted date (str).
        """
        logger.info("Executing HDFS command for location: %s", location)
        cluster_plant_mapping = get_mes_plant_id().get('clusters', {})

        def generate_command(location, mesplantid):
            return f"hdfs dfs -ls -R {location}/bammuid=*/mesplantid={mesplantid}* | grep -Ev '_spark_metadata|Found' | sort -k6,7 | tail -1"

        if self._pipeline == "smt":
            mesplantid = cluster_plant_mapping.get(self._cluster)
            if mesplantid:
                logger.info(f"Using mesplantid {mesplantid} for cluster {self._cluster}")
                command = generate_command(location, mesplantid)
            else:
                logger.warning(f"mesplantid not found for cluster {self._cluster}. Using default command.")
                command = f"hdfs dfs -ls -R {location}/bammuid=*/mesplantid=*/meslineno=*/eventcreatedon=* | grep -Ev '_spark_metadata|Found' | sort -k6,7 | tail -1"
        else:
            command = f"hdfs dfs -ls -R {location} | grep -Ev '_spark_metadata|Found' | sort -k6,7 | tail -1"

        logger.info("Triggering Command: %s", command)

        def execute_command(cmd):
            stdin, stdout, stderr = client.exec_command(cmd)
            return stdout.read().decode().strip(), stderr.read().decode().strip()

        output, err = execute_command(command)
        logger.debug("Command Output: %s", output)

        if "No such file or directory" in err or not output:
            logger.warning("Command failed or returned empty. Attempting fallback command.")
            fallback_command = f"hdfs dfs -ls -R {location} | sort -k6,7 | tail -1"
            logger.info("Triggering Fallback Command: %s", fallback_command)
            output, err = execute_command(fallback_command)
            logger.debug("Fallback Command Output: %s", output)

        serverdate, _ = execute_command('date "+%Y-%m-%d %T"')
        format_date, _ = execute_command('date')
        return output, err, serverdate, format_date

    def __get_file_size(self,client: object,path: str) -> float:
        """
        Get the file size of the HDFS path and convert it into MB.
        @returns: float: File size in MB.
        """
        command = f"hdfs dfs -du -s {self._path}"
        logger.info("Executing command to get file size: %s", command)
        try:
            stdin, stdout, stderr = client.exec_command(command)
            output = stdout.read().decode().strip()

            if not output:
                raise ValueError(f"No output received for the command: {command}")

            raw_list = [part for part in output.split() if part.isdigit()]
            if not raw_list:
                raise ValueError("Could not extract file size from output.")

            filesize_in_bytes = int(raw_list[0])
            filesize_in_mb = round(filesize_in_bytes * 0.00000095367432, 2)  # Convert bytes to MB
            logger.info("File size for '%s': %.2f MB", path, filesize_in_mb)
            return filesize_in_mb

        except Exception as e:
            logger.error("Error executing file size command: %s", e)
            raise

    def __get_file_count(self, client: object) -> None:
        """
        Get the file count of the HDFS path.
        @raises: ValueError: If the command output is not valid or if the file count cannot be extracted.
        """
        command = f"hdfs dfs -count {self._path}"
        logger.info("Executing command to get file count: %s", command)

        try:
            stdin, stdout, stderr = client.exec_command(command)
            output = stdout.read().decode().strip()
            raw_list = [part for part in output.split() if part.isdigit()]
            if len(raw_list) < 2:
                raise ValueError("Invalid output received; unable to extract file count.")
            self._file_count = int(raw_list[1])  # Second item is the file count
            logger.info("File count for '%s': %d", self._path, self._file_count)

        except Exception as e:
            logger.error("Error executing file count command: %s", e)
            raise

    def __get_path_info(self) -> tuple:
        """
        Assign database and path variables based on the pipeline and cluster.
        @returns:
            tuple: A tuple containing:
                - database (list): The database information based on the pipeline.
                - paths (list): The paths associated with the pipeline and cluster.
        """
        database = []
        paths = []

        if self._pipeline == "smt" and self._cluster in ["CljP", "JuP1", "HtvP"]:
            paths = self._pipe_config['ict_paths'] + self._pipe_config['path']
            logger.info("Using ICT paths for pipeline '%s' and cluster '%s'", self._pipeline, self._cluster)
        else:
            paths = self._pipe_config['path']
            logger.info("Using standard paths for pipeline '%s'", self._pipeline)

        database = self._config[self._pipeline]
        logger.info("Database retrieved for pipeline '%s': %s", self._pipeline, database)
        return database, paths

    def __check_exclude_path(self) -> bool:
        """
        Check if the current HDFS path is present in the exclude YAML file.
        If the path is excluded, the method returns True; otherwise, it returns False.
        @returns:
            bool: True if the path should be excluded, False otherwise.
        """
        temp_key = f"{self._pipeline}|{self._cluster}|{self._db}|{self._path}"
        logger.info("Checking exclude path for key: %s", temp_key)
        filepath = get_cur_path() + "config/exclude_paths.yaml"
        try:
            with open(filepath, 'r') as file:
                exclude_paths = yaml.safe_load(file) or {}
        except Exception as e:
            logger.error("Failed to read exclude paths file '%s': %s", filepath, e)
            return False

        if temp_key in exclude_paths:
            logger.info("Path is excluded: %s", temp_key)
            return True
        logger.info("Path is not excluded: %s", temp_key)
        return False

    def __get_latency(self) -> int:
        """
        Retrieve the latency value for the current pipeline, cluster, and path from the latency paths configuration file.
        If a specific latency is not defined for the current context, a default latency of 60 seconds is returned.
        @returns: int: The latency value in seconds.
        """
        latency = 60
        temp_key = f"{self._pipeline}|{self._cluster}|{self._path}"
        logger.info("Retrieving latency for key: %s", temp_key)

        filepath = get_cur_path() + "config/latency_paths.yaml"
        try:
            with open(filepath, 'r') as file:
                latency_paths = yaml.safe_load(file) or {}
        except Exception as e:
            logger.error("Failed to read latency paths file '%s': %s", filepath, e)
            return latency

        if temp_key in latency_paths:
            latency = latency_paths[temp_key]
            logger.info("Latency found for key '%s': %d seconds", temp_key, latency)
        else:
            logger.info("No specific latency found for key '%s', using default: %d seconds", temp_key, latency)
        return latency

    def _parse_output(self, output: str, client: str, serverdate: str):
        """
        Parse the output string from a process to extract relevant file information.
        This method processes the output string to extract the filename,
        last updated timestamp, file size, and latency. It also computes
        the time difference from the current time based on the provided
        server date and logs the parsed information.
        @returns:dict: A dictionary containing parsed file information including
                  filename, timestamp, location, host details, time difference,
                  pipeline, database, file size in MB, latency, and file count.
        """
        raw_list = [y.strip() for y in output.split() if y.strip()]
        logger.debug("Raw parsed list: %s", raw_list)

        self._filename = raw_list[-1]
        timestamp = f"{raw_list[-3]} {raw_list[-2]}"
        logger.debug("Extracted filename: %s, timestamp: %s", self._filename, timestamp)
        if len(timestamp.split(':')) == 2:  # If it does not have seconds
            timestamp += ":00"  # Append seconds to the timestamp
            logger.debug("Timestamp updated to include seconds: %s", timestamp)

        self._diff_min = get_time_difference_from_now(timestamp, serverdate)
        logger.debug("Time difference from now: %d minutes", self._diff_min)

        self._filesize = self.__get_file_size(client, self._path)
        logger.debug("File size: %d MB", self._filesize)

        self.__get_file_count(client)
        logger.debug("File count: %d", self._file_count)

        self._get_latency = self.__get_latency()
        logger.debug("Latency: %d ms", self._get_latency)

        final = {
            "filename": self._filename,
            # "last_updated": timestamp,
            "recent_updated": timestamp,
            "location": self._path,
            "hostname": self._config['host'],
            "ip_address": self._config['ip'],
            "cluster": self._cluster,
            "time_diff_min": self._diff_min,
            "pipeline": self._pipeline,
            "current_plant_time": serverdate,
            "database": self._db,
            "file_size_mb": self._filesize,
            "latency": self._get_latency,
            "file_count": self._file_count
        }

        logger.info("Output: %s", final)
        return final

    def __main_func(self) -> None:
        """
        Main Function:
        1. Initialize the SSH connection through paramiko.
        2. Get the paths details for pipelines.
        3. Execute the HDFS commands for fetching last updated info, file size, and file count.
        4. Send the data to Logstash.
        """
        result, client = initialize_connection(self._config['host'], self._login_user, self._login_pass)
        if not result:
            logger.error("Failed to establish SSH connection.")
            return
        self._database, self._paths = self.__get_path_info()
        logger.info("Database: %s, Paths: %s", self._database, self._paths)
        for db in self._database:
            final_output = []
            self._db = db
            for path in self._paths:
                self._path = path
                logger.info("Processing path: %s", path)

                if self.__check_exclude_path():
                    logger.info("Path '%s' is excluded.", self._path)
                    continue
                output, error, serverdate, format_date = self.__hdfs_command_execution(client, path)
                if error or not output:
                    if error:
                        logger.error("Error executing HDFS command: %s", error)
                    continue
                result = self._parse_output(output, client, serverdate)
                final_output.append(result)
            send_data_to_logstash(final_output, self._logstash['host'], self._logstash['port'])

        client.close()
        logger.info("SSH session closed.")
        logger.info("Process completed successfully.")

