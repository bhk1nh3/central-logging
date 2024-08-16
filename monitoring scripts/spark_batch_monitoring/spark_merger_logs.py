"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import argparse
import base64
import json
import os
import re
import time
from datetime import datetime
from sys import platform
from threading import Thread

# import the required modules for merger application monitoring
import paramiko
import requests
import yaml
from pygrok import Grok


class Spark_Merger:
    """
    Initialization of Spark_Merger
    :param cluster: name of the cluster
    :param greplist: keywords to grep the logs
    """

    def __init__(self, pipeline: str, cluster: str, greplist: list) -> None:
        self._pipeline = pipeline
        self._cluster = cluster
        self._grep_list = greplist
        self.__get_logstash_cred()
        self.__get_technical_cred()
        self.__mainfunc()

    def __get_logstash_cred(self) -> None:
        """
        Read the logstash credentials, remote connection details and merger applications
        """
        filepath = get_cur_path() + "merger_input.yml"
        with open(filepath, 'r') as file:
            hdfsconnfig = yaml.safe_load(file)
        self._logstash_host = hdfsconnfig['logstash']['host']
        self._logstash_port = hdfsconnfig['logstash']['port']
        self._filepath = filepath
        self._host = hdfsconnfig[self._pipeline]['clusters'][self._cluster]['host']
        self._applications = hdfsconnfig[self._pipeline]['clusters'][self._cluster]['applications']

    def __get_technical_cred(self) -> None:
        if platform != "win32":
            cred_path = str(os.path.abspath(os.getcwd())) + "/"
        else:
            cred_path = str(os.path.dirname(__file__)) + "\\"
        filepath = cred_path + "credentials.yml"

        if not os.path.exists(filepath):
            cred_path = os.path.abspath(os.path.join(cred_path, os.pardir))
            filepath = os.path.join(cred_path, "credentials.yml")

        with open(filepath, 'r') as file:
            credconnfig = yaml.safe_load(file)
        self._user = credconnfig['credentials']['user']
        self._password = credconnfig['credentials']['password']

    def __ssh_command_execution(self, client, application) -> tuple:
        """
           Fetch the latest application id for the application
           And fetch certain logs which mentioned in grep list
        """
        status, app_id = get_merger_application_id(client, application)
        final_list = []
        if status:
            for name in self._grep_list:
                merger_logs = get_yarn_logs(client, app_id, name)
                output_list = log_parser(merger_logs)
                final_list = final_list + output_list
            while None in final_list:
                final_list.remove(None)
            return app_id, final_list
        else:
            print("Merger apllication id not able to fetch")
            return None, app_id

    def __mainfunc(self) -> None:
        """
        Main Function:
        1. Initialize the ssh connection through paramiko
        2. Fetch merger application id and logs
        3. Process the log output
        4. Send the logs to logstash
        """
        result, client = initialize_connection(self._host, self._user, self._password)
        if not result:
            print("Connection Failed")
        else:
            for app in self._applications:
                final = {}
                final_output = []
                self._merger_app_id, self._merger_logs = self.__ssh_command_execution(client, app)
                if self._merger_app_id == None:
                    print("Error :", self._merger_logs)
                    continue
                else:
                    print("Parsing the output lines")
                    for log in self._merger_logs:
                        try:
                            datetime = log['timestamp']
                            if "," in datetime:
                                index = datetime.find(",")
                                log['timestamp'] = datetime[:index + 1]
                            final = {
                                "application_id": self._merger_app_id,
                                "log_timestamp": log['timestamp'],
                                "log_level": log['loglevel'],
                                "message": log['log_message'],
                                "application_name": app,
                                "logger_name": log['loggername'],
                                "hostname": self._host,
                                "cluster": self._cluster,
                                "pipeline": self._pipeline
                            }
                        except TypeError:
                            print("TypeError has occurred")
                            continue
                        final_output.append(final)
                    response = senddata_to_logstash(final_output, self._logstash_host, self._logstash_port)
                    print(response)
                    if response.status_code == 200:
                        print("Successfully ingested data into logstash")
                    else:
                        print("Not able to send the data to logstash")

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
        if (retries == 10 and
                connected == False):
            time.sleep(15)
            retries = 0
    return False, 'Connection to %s failed {}'.format(host)


def initialize_credentials(user: str, passwd: str) -> tuple:
    """
    Decoding the username and password which is using for connecting remote machine
    """
    user = str(base64.b64decode(user), "utf-8")
    passwd = str(base64.b64decode(passwd), "utf-8")
    return user, passwd


def get_merger_application_id(client: object, application: str) -> tuple:
    """
    Fetch the application ID for the merger application
    """
    command = "yarn application -appStates FINISHED -list | grep " + application + " | awk '{print $1}' | sort -nr | head -1"
    print(command)

    stdin, stdout, stderr = client.exec_command(command)
    print("Command succesfully executed")

    merger_app_id = stdout.read().decode()
    error = stderr.read().decode()
    merger_app_id = merger_app_id.strip()
    print("merger_app_id:", merger_app_id)

    if merger_app_id:
        return True, merger_app_id
    else:
        return False, error


def get_yarn_logs(client: object, app_id: str, app_name: str) -> list:
    """
    Get the application logs using application ID and
    using grep option for the requirement
    """
    command = "yarn logs -applicationId {} | grep {}".format(app_id, app_name)
    stdin, stdout, stderr = client.exec_command(command)
    sample = stdout.read().decode()
    date_pattern = r'[0-9]{1,2}/[0-9]{1,2}/[0-9]{2,4}\s'
    ptrn = r"(?i){date_pattern}.+?(?={date_pattern}|$)".format(date_pattern=date_pattern)
    merger_logs = re.findall(ptrn, sample.replace('\n', '').replace('=', '').replace('*', ''))
    return merger_logs


def log_parser(merger_logs: list) -> list:
    """
    Parse the log lines using Grok module
    """
    output = []
    pattern = '%{DATESTAMP:timestamp}\s*%{LOGLEVEL:loglevel}\s*%{DATA:loggername}:\s*%{GREEDYDATA:log_message}'
    for log in merger_logs:
        grok = Grok(pattern)
        output.append(grok.match(log))
    print("After parsing logs:", len(output))
    return output


def get_cur_path() -> str:
    """
    Return the current directory path based on platform
    """
    if platform != "win32":
        path = str(os.path.abspath(os.getcwd())) + "/"
    else:
        path = str(os.path.dirname(__file__)) + "\\"
    return path


def get_yaml_config(pipeline: str) -> tuple:
    """
        Reading the below details from dir_path yaml file
        -> host information for specific cluster
    """
    filepath = get_cur_path() + "merger_input.yml"
    with open(filepath, 'r') as file:
        hdfsconnfig = yaml.safe_load(file)
    clusters = hdfsconnfig[pipeline]['clusters']
    grep_list = hdfsconnfig[pipeline]['greplist']
    return clusters, grep_list


def get_cli_arguments() -> str:
    """
        Extract the pipeline argument passed to function during cli call
    """
    cli_parser = argparse.ArgumentParser()
    cli_parser.add_argument("--pipeline", dest="pipeline", required=True)
    cli_var = vars(cli_parser.parse_args())
    return cli_var['pipeline']


def senddata_to_logstash(data: list, host: str, port: int) -> int:
    """
        Sends the output data to logstash server using REST API
    """
    url = 'http://{0}:{1}'.format(host, port)
    print("Sending data to logstash")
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
    Get pipline from CLI argument and start fetching details of the pipeline
    Initiate the Spark_Merger class for all the clusters of the pipeline
    Multithreading for parallel excution of processes
    """
    start_time = datetime.now()
    threads = []
    pipeline = get_cli_arguments()
    clusters, greplist = get_yaml_config(pipeline)

    for cluster in clusters:
        print("Starting", cluster)
        process = Thread(target=Spark_Merger, args=[pipeline, cluster, greplist])
        process.start()
        threads.append(process)

    for process in threads:
        process.join()

    end_time = datetime.now()
    print(start_time, end_time)
    print('Finished reading from Hive table', (end_time - start_time).seconds / 60.0, ' minutes')
