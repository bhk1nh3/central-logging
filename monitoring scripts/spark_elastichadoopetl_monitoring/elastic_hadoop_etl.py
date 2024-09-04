"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import base64
import json
import os
# import the required modules for ETL script monitoring
import re
import time
from sys import platform
from threading import Thread

import paramiko
import requests
import yaml
from pygrok import Grok


class Elastic_Pyspark:
    """
    Initialization of Elastic_Pyspark
    :param name: name of the cluster
    """

    def __init__(self, cluster: str) -> None:
        self._cluster = cluster
        self.__get_current_dir()
        self.__get_logstash_cred()
        self.__get_technical_cred()
        self.__get_yaml_config(cluster)
        self.__mainfunc()

    def __get_current_dir(self) -> None:
        """
        Build the filepath of spark_input yaml file
        """
        if platform != "win32":
            path = str(os.path.abspath(os.getcwd())) + "/"
        else:
            path = str(os.path.dirname(__file__)) + "\\"
        self._path = path
        self._filepath = self._path + "spark_input.yml"

    def __get_logstash_cred(self) -> None:
        """
        Read the logstash credentials and remote connection details
        """
        print("FilePath :", self._filepath)
        with open(self._filepath, 'r') as file:
            hdfsconnfig = yaml.safe_load(file)
        self._logstash_host = hdfsconnfig['logstash']['host']
        self._logstash_port = hdfsconnfig['logstash']['port']

    def __get_technical_cred(self) -> None:
        if platform != "win32":
            cred_path = str(os.path.abspath(os.getcwd())) + "/"
        else:
            cred_path = str(os.path.dirname(__file__)) + "\\"
        filepath = cred_path + "credentials.yml"

        with open(filepath, 'r') as file:
            credconnfig = yaml.safe_load(file)
        self._user = credconnfig['credentials']['user']
        self._password = credconnfig['credentials']['password']

    def __get_yaml_config(self, cluster) -> None:
        """
            Reading the below details from dir_path yaml file
            -> host information for specific cluster
        """
        with open(self._filepath, 'r') as file:
            hdfsconnfig = yaml.safe_load(file)
        self._config = hdfsconnfig['clusters'][cluster]
        self._host = self._config['host']
        self._application = hdfsconnfig['applications']['name']

    def __check_appliction_id(self) -> tuple:
        """
        Check application ID is present in the applicationids json file
        where all the latest application id for clusters are present
        """
        filename = self._path + 'applicationids.json'
        with open(filename) as json_file:
            data = json.load(json_file)
        if data[self._cluster] != self._merger_app_id:
            data[self._cluster] = self._merger_app_id
            with open(filename, 'w') as outfile:
                json.dump(data, outfile)
            return True, "{} : applicationid not present in json file".format(self._cluster)
        else:
            return False, "application id present in json file"

    def __get_merger_applicationid(self, client: object) -> tuple:
        """
        Fetch the application ID for the ElasticHadoop ETL application
        And check it is present in json file
        """
        print("Application Name : ", self._application)
        status, self._merger_app_id = get_merger_application_id(client, self._application)
        if status:
            flag, msg = self.__check_appliction_id()
            return flag, msg
        else:
            print("Merger apllication id not able to fetch")
            return False, "Merger apllication id not able to fetch"

    def __fetch_application_logs(self, client: object) -> list:
        """
        Get the logs for the application id of ETL application
        """
        merger_logs = get_yarn_logs(client, self._merger_app_id)
        output_list = log_parser(merger_logs)
        while None in output_list:
            output_list.remove(None)
        return output_list

    def __format_merger_logs(self) -> list:
        """
        Create key and values for the log lines of the application
        and put in list of json's
        """
        final = {}
        final_output = []

        for log in self._merger_logs:
            try:
                datetime = log['timestamp']
                if "," in datetime:
                    index = datetime.find(",")
                    log['timestamp'] = datetime[:index + 1]
                # Create a dictionary with required columns
                final = {
                    "application_id": self._merger_app_id,
                    "log_timestamp": log['timestamp'],
                    "log_level": log['loglevel'],
                    "message": log['log_message'],
                    "application_name": self._application,
                    "logger_name": log['loggername'],
                    "hostname": self._config['host'],
                    "cluster": self._cluster
                }
            except TypeError:
                print("TypeError has occurred")
                continue
            final_output.append(final)
        return final_output

    def __mainfunc(self) -> None:
        """
        Main Function:
        1. Initialize the ssh connection through paramiko
        2. Fetch ElasticHadoopETL application id and logs
        3. Process the log output
        4. Send the logs to logstash
        """
        result, client = initialize_connection(self._host, self._user, self._password)
        if not result:
            print("Connection Failed")
        else:
            flag, message = self.__get_merger_applicationid(client)
            if flag:
                self._merger_logs = self.__fetch_application_logs(client)
                final_output = self.__format_merger_logs()
                response = senddata_to_logstash(final_output, self._logstash_host, self._logstash_port)
                if response.status_code == 200:
                    print("Successfully ingested data into logstash")
                else:
                    print("Not able to send the data to logstash")
            else:
                print("ERROR message:", message)
        client.close()
        print('successfully process completed')


def initialize_connection(host: str, user: str, passwd: str) -> tuple:
    """
    Initialize the connection using paramiko using SSH client
    """
    MAX_RETRIES = 10
    retries = 0
    connected = False
    user, passwd = initialize_credentials(user, passwd)

    # maximum 10 times, it tries to connect the cluster machine
    while retries <= MAX_RETRIES and connected == False:
        try:
            connected = True
            ssh_session = paramiko.SSHClient()
            ssh_session.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            ssh_session.connect(host, username=user, password=passwd)
        except  paramiko.SSHException:
            connected = False
            ssh_session.close()
            print("Connection to %s failed, Retry: %s" % (host, retries))
            retries = retries + 1
        else:
            print("Successfully connected to{} remote machine in {} time".format(host, retries))
            return True, ssh_session
        if retries == 10 and connected == False:
            time.sleep(15)
            retries = 0
    return False, 'Connection to %s failed {}'.format(host)


def initialize_credentials(user: str, passwd: str) -> tuple:
    # Decoding the username and password which is using for connecting remote machine
    user = str(base64.b64decode(user), "utf-8")
    passwd = str(base64.b64decode(passwd), "utf-8")
    return user, passwd


def get_merger_application_id(client: str, application: str) -> tuple:
    """
    Get the ETL application ID using the below yarn command and return application ID
    """
    command = "yarn application -appStates FINISHED -list | grep " + application + " | awk '{print $1}'| sort -nr |head -1 "
    print(command)

    stdin, stdout, stderr = client.exec_command(command)
    merger_app_id = stdout.read().decode()
    error = stderr.read().decode()
    merger_app_id = merger_app_id.strip()
    print("merger_app_id:", merger_app_id)
    if merger_app_id:
        return True, merger_app_id
    else:
        return False, error


def get_yarn_logs(client: object, app_id: str) -> list:
    """
    GET the application logs using application id in yarn command
    """
    command = "yarn logs -applicationId {} ".format(app_id)
    print(command)

    stdin, stdout, stderr = client.exec_command(command)
    sample = stdout.read().decode()
    print("Mergers logs are fetched")

    merger_logs = re.split('\s+(?=\d+/\d+/\d+\s)', sample)
    for lineno in range(len(merger_logs)):
        temp = merger_logs[lineno].replace("\n", "").replace("*", "").replace("=", "")
        merger_logs[lineno] = ' '.join(temp.split())
    return merger_logs


def log_parser(merger_logs: list) -> list:
    """
    Parse te logs of ETL application using Grok module
    """
    output = []
    pattern = '%{DATESTAMP:timestamp}\s*%{LOGLEVEL:loglevel}\s*%{DATA:loggername}:\s*%{GREEDYDATA:log_message}'
    for log in merger_logs:
        grok = Grok(pattern)
        output.append(grok.match(log))
    return output


def senddata_to_logstash(data: list, host: str, port: int) -> int:
    """
        Sends the output data to logstash server using REST API
    """
    url = 'http://{0}:{1}'.format(host, port)
    headers = {"Content-Type": "application/json", "Accept": "application/json"}

    try:
        response = requests.put(url, data=json.dumps(data), headers=headers)
        response.raise_for_status()
    except requests.exceptions.HTTPError as err:
        raise SystemExit(err)
    except requests.exceptions.RequestException as err2:
        raise SystemExit(err2)
    return response


if __name__ == "__main__":
    """
    Initiating Elastic_Pyspark class for all the clusters
    And for parallel execution using Multithreading
    """
    threads = []
    clusters = ["AnP", "BrgP", "CljP", "HtvP", "JuP", "MoP", "MdP", "Nh3P", "PgP1", "RtP2", "SzhP1", "SzP"]

    for cluster in clusters:
        process = Thread(target=Elastic_Pyspark, args=[cluster])
        process.start()
        threads.append(process)

    for process in threads:
        process.join()
