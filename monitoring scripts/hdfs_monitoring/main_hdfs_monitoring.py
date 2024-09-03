"""
Copyright (c) 2022-2023 Robert Bosch GmbH and its subsidiaries.
This program and the accompanying materials are made available under
the terms of the Bosch Internal Open Source License v4
which accompanies this distribution, and is available at
http://bios.intranet.bosch.com/bioslv4.txt
"""

import argparse
import base64
import datetime
import json
import multiprocessing
import os
import time
from functools import partial
from sys import platform

import paramiko
# import the required modules for hdfs monitoring
import psutil
import requests
import yaml


class HDFS_monitor:
    """
    Initialization of HDFS_monitor
    :param pipeline: name of the pipeline
    :param data_transfer: True means send data to Logstash
    :param cluster: name of the cluster
    """

    def __init__(self, pipeline: str, data_transfer: bool, cluster: str) -> None:
        self._pipeline = pipeline
        self._cluster = cluster
        self._data_transfer = data_transfer
        self.__get_logstash_cred()
        self.__get_technical_cred()
        self.__initialize_credentials()
        self.__main_func()

    def __initialize_credentials(self) -> None:
        # Decoding the username and password which is using for connecting remote machine
        self._loginuser = str(base64.b64decode(self._cred['user']), "utf-8")
        self._loginpass = str(base64.b64decode(self._cred['password']), "utf-8")

    def __mes_path_check(self, client: object) -> tuple:
        """
        Checking if consolidated path is not updated for 60 min
        then check for staged path file size
        """
        status = 1
        filename = ""
        file_size = 0
        if self._diff_min > 60:
            filename = self._filename.replace("consolidated", "staged")
            file_size = self.__get_file_size(client, filename)
            if file_size > 0:
                status = 0
        return status, filename, file_size

    def __build_location(self) -> str:
        """
        Build the hdfs location based on pipeline and database
        """
        self._filecount_flag = False
        if self._pipeline == "webscada":
            location = self._path
        elif self._pipeline == "mws":
            location = "/proc/" + self._path + self._db
        elif self._pipeline == "mes_dp":
            # location = "/proc/mes_qdata/"+ self._db + self._path
            location = self._path
            self._filecount_flag = True
        elif self._db == "mes_processes":
            location = self._path
        elif self._pipeline == "activealignment":
            location = self._path
        elif self._pipeline == "mes_pdamda":
            location = self._path
        elif self._pipeline == "mmpd":
            location = self._path
        else:
            location = "/proc/" + self._db + self._path
        return location

    def __get_logstash_cred(self) -> None:
        """
        Read the logstash credentials and pipeline config details
        """
        filepath = get_cur_path() + "dir_path.yml"
        with open(filepath, 'r') as file:
            hdfsconnfig = yaml.safe_load(file)
        self._logstash = hdfsconnfig['logstash']
        self._pipeconfig = hdfsconnfig[self._pipeline]
        self._config = hdfsconnfig['clusters'][self._cluster]

    def __get_technical_cred(self) -> None:
        if platform != "win32":
            cred_path = str(os.path.abspath(os.getcwd())) + "/"
        else:
            cred_path = str(os.path.dirname(__file__)) + "\\"
        filepath = cred_path + "credentials.yml"

        with open(filepath, 'r') as file:
            credconnfig = yaml.safe_load(file)
        self._cred = credconnfig['credentials']

    def __hdfs_command_execution(self, client: object, location: str) -> tuple:
        """
            Creates the HDFS command with hdfs path and grep list executes it in remote machine
            Checks for server current time
        """
        self._file_count = 0
        if self._pipeline == "smt":
            if self._cluster == "SzhP1":
                command = " hdfs dfs -ls -R " + location + "/bammuid=*/mesplantid=369W*   | grep -Ev '_spark_metadata|Found' |sort -k6,7 |tail -1"
            elif self._cluster == "WujP":
                command = " hdfs dfs -ls -R " + location + "/bammuid=*/mesplantid=369V*   | grep -Ev '_spark_metadata|Found' |sort -k6,7 |tail -1"
            elif self._cluster == "JuP1":
                command = " hdfs dfs -ls -R " + location + "/bammuid=*/mesplantid=8640*   | grep -Ev '_spark_metadata|Found' |sort -k6,7 |tail -1"
            elif self._cluster == "CaeP":
                command = " hdfs dfs -ls -R " + location + "/bammuid=*/mesplantid=3020*   | grep -Ev '_spark_metadata|Found' |sort -k6,7 |tail -1"
            else:
                command = " hdfs dfs -ls -R " + location + "/bammuid=*/mesplantid=*/meslineno=*/eventcreatedon=*   | grep -Ev '_spark_metadata|Found' |sort -k6,7 |tail -1"
        else:
            command = " hdfs dfs -ls -R " + location + "  | grep -Ev '_spark_metadata|Found' |sort -k6,7 |tail -1"
        print("Triggering Command : ", command)
        stdin, stdout, stderr = client.exec_command(command)
        output = stdout.read().decode()
        err = stderr.read().decode()
        print("Output:", output)
        # if there is error like no such directory means it should execute command without grep option
        if "No such file or directory" in err or len(output) == 0:
            print("**************************************************************************************************")
            command = "hdfs dfs -ls -R " + location + "  |sort -k6,7 | tail -1"
            print("Triggering Command : ", command)
            stdin, stdout, stderr = client.exec_command(command)
            output = stdout.read().decode()
            err = stderr.read().decode()
            print("Output:", output)

        self._location = location
        command = 'date "+%Y-%m-%d %T"'
        stdin, stdout, stderr = client.exec_command(command)
        serverdate = stdout.read().decode()
        serverdate = serverdate.rstrip()

        command = 'date'
        stdin, stdout, stderr = client.exec_command(command)
        format_date = stdout.read().decode()
        format_date = format_date.rstrip()

        return output, err, serverdate, format_date

    def __get_file_size(self, client: object, filename: str) -> str:
        """
        Get the file size of the HDFS path and convert it into MB
        """
        command = "hdfs dfs -du -s " + filename
        print("Triggering Command : ", command)
        stdin, stdout, stderr = client.exec_command(command)
        output = stdout.read().decode()
        rawlist = [y for y in (x.strip() for x in output.split(' ')) if y]
        filesize = round(int(rawlist[0]) * 0.00000095367432, 2)
        # print(filesize)
        return filesize

    def __get_file_count(self, client: object) -> None:
        """
        Get the file count of the HDFS path
        """
        self._file_count = 0
        command = " hdfs dfs -count " + self._filename
        print("Triggering Command : ", command)
        stdin, stdout, stderr = client.exec_command(command)
        output = stdout.read().decode()
        rawlist = [y for y in (x.strip() for x in output.split(' ')) if y]
        filecount = int(rawlist[1])
        print("FileCount:", filecount)
        self._file_count = filecount

    def __get_path_info(self) -> tuple:
        """
        Assign database and path varaiable based on pipelines and cluster
        """
        database = []
        paths = []
        if self._pipeline == "radar":
            database = self._config[self._pipeline]['db']
            paths = self._config[self._pipeline]['path']
        elif self._pipeline == "matdb" and self._cluster == "SzhP1":
            paths = self._pipeconfig['szhp_paths']
            database = self._config[self._pipeline]
        elif self._pipeline == "matdb" and self._cluster == "SzhP1":
            paths = self._pipeconfig['szhp_paths']
        elif self._pipeline == "vcu" and self._cluster == "CljP":
            pathname = self._cluster + "_path"
            paths = self._pipeconfig[pathname]
            database = self._config[self._pipeline]
        elif self._pipeline == "webscada":
            pathname = self._cluster + "_path"
            paths = self._pipeconfig[pathname]
            database = self._config[self._pipeline]
        elif self._pipeline == "smt" and self._cluster == "CljP":
            database = self._config[self._pipeline]
            paths = self._pipeconfig['ict_paths'] + self._pipeconfig['path']
        elif self._pipeline == "smt" and self._cluster == "JuP1":
            database = self._config[self._pipeline]
            paths = self._pipeconfig['ict_paths'] + self._pipeconfig['path']
        elif self._pipeline == "smt" and self._cluster == "HtvP":
            database = self._config[self._pipeline]
            paths = self._pipeconfig['ict_paths'] + self._pipeconfig['path']
        elif self._pipeline == "mes_dp" and self._cluster == "WujP":
            database = self._config[self._pipeline]
            paths = self._pipeconfig['wujp_path']
        elif self._pipeline == "activealignment":
            pathname = self._cluster + "_path"
            paths = self._pipeconfig[pathname]
            database = self._config[self._pipeline]
        else:
            database = self._config[self._pipeline]
            paths = self._pipeconfig['path']
        return database, paths

    def __check_exclude_path(self) -> bool:
        """
        Check the current hdfs path present in exclude yml file
        if yes then ignore the path
        """
        flag = False
        temp_key = self._pipeline + "|" + self._cluster + "|" + self._db + "|" + self._path
        filepath = get_cur_path() + "exclude_paths.yml"
        with open(filepath, 'r') as file:
            exclude_paths = yaml.safe_load(file)
        if temp_key in exclude_paths.keys():
            flag = True
        return flag

    def __get_latency(self) -> int:
        latency = 60
        temp_key = self._pipeline + "|" + self._cluster + "|" + self._location
        filepath = get_cur_path() + "latency_paths.yml"
        with open(filepath, 'r') as file:
            latency_paths = yaml.safe_load(file)
        if temp_key in latency_paths.keys():
            latency = latency_paths[temp_key]
        return latency

    def __main_func(self) -> None:
        """
        Main Function:
        1. Initialize the ssh connection through paramiko
        2. Get the paths details for pipelines
        3. Execute the hdfs commands for fetch last updated info, file size and file count
        4. Send the data to logstash
        """
        result, client = initialize_connection(self._config['host'], self._loginuser, self._loginpass)
        self._database, self._paths = self.__get_path_info()

        # check the remote server connectivity
        if not result:
            return client
        for db in self._database:
            final_output = []
            self._db = db
            if (self._pipeline == "mes" and
                    self._cluster == "NhP1" and
                    self._db == "mes_processes"):
                self._paths = self._pipeconfig['epm_path']
            for path in self._paths:
                final = {}
                self._path = path
                flag = self.__check_exclude_path()
                if flag is False:
                    location = self.__build_location()
                    output, error, serverdate, format_date = self.__hdfs_command_execution(client, location)
                    if error and output == "":
                        print("Error :", error)
                        continue
                    elif len(output) == 0:
                        continue
                    else:
                        # parsing the ouptut of the hdfs command
                        print("Parsing the output lines")
                        rawlist = [y for y in (x.strip() for x in output.split(' ')) if y]
                        self._filename = rawlist[-1]
                        timestamp = str(rawlist[-3]) + " " + str(rawlist[-2])

                        # calling functions for different information
                        self._diff_min = getTimeDifferenceFromNow(timestamp, serverdate)
                        if self._cluster == "JuP1":
                            self._filesize = 0
                            self._file_count = 0
                        else:
                            print("****************************************************************")
                            self._filesize = self.__get_file_size(client, self._filename)
                            self.__get_file_count(client)
                        self._stage_path_check_value = 1
                        stage_file = ""
                        stage_size = 1
                        self._get_latency = self.__get_latency()
                        if self._pipeline == "mes" and "state=consolidated" in self._location:
                            self._stage_path_check_value, stage_file, stage_size = self.__mes_path_check(client)
                        # List of fields required for monitoring
                        final = {
                            "filename": self._filename,
                            "last_updated": timestamp,
                            "location": self._location,
                            "hostname": self._config['host'],
                            "ip_address": self._config['ip'],
                            "cluster": self._cluster,
                            "time_diff_min": self._diff_min,
                            "pipeline": self._pipeline,
                            "current_plant_time": serverdate,
                            "database": self._db,
                            "file_size_mb": self._filesize,
                            "stage_path_check_value": self._stage_path_check_value,
                            "staged_path": stage_file,
                            "stage_file_size": stage_size,
                            "latency": self._get_latency,
                            "file_count": self._file_count
                        }

                        print("output:", final)
                        final_output.append(final)
            # check the dtata transfer field and send data to logstash if true
            if self._data_transfer:
                response = senddata_to_logstash(final_output, self._logstash['host'], self._logstash['port'])
                if response.status_code == 200:
                    print("Successfully ingested data into logstash")
                else:
                    print("Not able to send the data to logstash")

        client.close()
        print("close the session")
        return "Succesfully completed"


def killtree(pid: int, including_parent=True) -> None:
    """
    Kill the process of the hdfs monitoring script both parent & child
    """
    parent = psutil.Process(pid)
    for child in parent.children(recursive=True):
        child.kill()
    if including_parent:
        parent.kill()


def get_processid() -> int:
    """
    Get the current execution of hdfs monitoring process id
    """
    PID = int(os.getppid())
    print("Parent Process ID:", PID)
    return PID


def get_cur_path() -> str:
    """
    Return the current directory path based on platform
    """
    if platform != "win32":
        path = str(os.path.abspath(os.getcwd())) + "/"
    else:
        path = str(os.path.dirname(__file__)) + "\\"
    return path


def get_cli_arguments() -> str:
    """
        Extract the pipeline argument passed to function during cli call
    """
    cli_parser = argparse.ArgumentParser()
    cli_parser.add_argument("--pipeline", dest="pipeline", required=True)
    cli_parser.add_argument("--cluster", dest="cluster", required=True)
    value = vars(cli_parser.parse_args())
    return value['pipeline'], value['cluster']


def get_yaml_config(pipeline) -> list:
    """
    Reading the below details from dir_path yaml file
    -> host information for specific cluster
    """
    filepath = get_cur_path() + "dir_path.yml"
    with open(filepath, 'r') as file:
        hdfsconnfig = yaml.safe_load(file)

    hosts = hdfsconnfig[pipeline]
    # print("hosts", hosts)
    return hosts


def initialize_connection(host: str, user: str, passwd: str) -> tuple:
    """
    Initialize the connection using paramiko using SSH client
    """
    MAX_RETRIES = 5
    retries = 0
    connected = False
    print("Trying to connect to the VM", host)
    while retries <= MAX_RETRIES and connected == False:
        try:
            connected = True
            ssh_session = paramiko.SSHClient()
            ssh_session.set_missing_host_key_policy(paramiko.AutoAddPolicy())
            ssh_session.connect(host, username=user, password=passwd, auth_timeout=60)
            print(user, passwd)
        except  paramiko.SSHException:
            connected = False
            ssh_session.close()
            print("Connection to %s failed, Retry: %s" % (host, retries))
            retries = retries + 1
            continue
        else:
            print("Successfully connected to remote machine({}) in {} time".format(host, retries))
            return True, ssh_session

    return False, 'Connection to %s failed {}'.format(host)


def getTimeDifferenceFromNow(timestamp: datetime, serverdate: datetime) -> int:
    """
        Calculating Time Difference(in minutes) between latest file's updated timestamp and current time in server
    """
    TimeStart = datetime.datetime.strptime(timestamp, '%Y-%m-%d %H:%M')
    TimeEnd = datetime.datetime.strptime(serverdate, '%Y-%m-%d %H:%M:%S')
    timeDiff = TimeEnd - TimeStart
    return round(timeDiff.total_seconds() / 60, 2)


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


def multiprocess() -> tuple:
    """
    Get the pipeline from the Command input
    Fetch cluster information from configuration file
    Enable the multiprocessing for each cluster
    For parallel execution of commands
    """
    start_time = time.time()
    data_transfer = True
    result = []
    pid = 0
    pipeline, cluster = get_cli_arguments()
    pool_obj = multiprocessing.Pool()
    print(pipeline, cluster)
    # TODO: Remove the commented code lines if it not required

    #    if cluster == "None":
    config = get_yaml_config(pipeline)
    print("Starting HDFS Monitoring for this pipeline: ", pipeline)
    #    if 'JuP1' in config['clusters']:
    #            config['clusters'].remove("JuP1")
    #        print(config['clusters'])
    result = pool_obj.map(partial(HDFS_monitor, pipeline, data_transfer), config['clusters'])

    #   elif cluster == "JuP1":
    #       pipelines = ["mes", "smt","mws", "matdb", "radar","mes_dp"]
    #       prod_x=partial(HDFS_monitor, data_transfer=True, cluster=cluster)
    #       print("Starting HDFS Monitoring for this cluster: ",cluster)

    #      result = pool_obj.map(prod_x,pipelines)

    pool_obj.terminate()
    pool_obj.join()
    pid = get_processid()
    print("--- %s seconds ---" % round((time.time() - start_time), 2))
    return result, pid


if __name__ == "__main__":
    """
    Call the multiprocess fucntion to start parallel execution
    Once it completed it wait for 30s and kill the process
    """
    result, pid = multiprocess()
    if result:
        time.sleep(30)
        killtree(pid)
