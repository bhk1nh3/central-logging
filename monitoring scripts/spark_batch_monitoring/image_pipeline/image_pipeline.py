""" Script to fetch the image pipeline application information
    from cluster machine through yarn commands and
    send to Logstash for monitoring
"""

#import the required modules for imgae pipeline monitoring
import paramiko
import json
import time
import requests
import os
import re
import argparse
import yaml
import base64
from pygrok import Grok
from sys import platform
from datetime import datetime

class spark_application:
    """
    Initialization of spark_application
    :param name: name of the cluster
    """
    def __init__(self, cluster: str) -> None:
        self._cluster= cluster
        self.__get_current_dir()
        self.__get_logstash_cred()
        self.__get_technical_cred()
        self.__get_yaml_config()
        self.__mainfunc()

    def __get_current_dir(self):
        """
        Build the filepath of image_pipeline yaml file
        """
        if platform != "win32":
            path = str(os.path.abspath(os.getcwd())) +"/"
        else:
            path = str(os.path.dirname(__file__)) + "\\"
        self._path = path
        self._filepath = self._path + "image_pipe_input.yml"



    def __get_logstash_cred(self):
        """
        Read the logstash credentials, remote connection details and grep list
        """
        with open(self._filepath, 'r') as file:
            hdfsconnfig = yaml.safe_load(file)
        self._logstash_host = hdfsconnfig['logstash']['host']
        self._logstash_port = hdfsconnfig['logstash']['port']
        self._grep_list = hdfsconnfig['greplist']

    def __get_technical_cred(self) -> None:
        if platform != "win32":
            cred_path = str(os.path.abspath(os.path.join(os.getcwd(), os.pardir))) + "/"
        else:
            cred_path = str(os.path.dirname(os.path.abspath(__file__))) + "\\"
        filepath = cred_path + "credentials.yml"

        if not os.path.exists(filepath):
            cred_path = os.path.abspath(os.path.join(cred_path, os.pardir))
            filepath = os.path.join(cred_path, "credentials.yml")

        with open(filepath, 'r') as file:
            credconnfig = yaml.safe_load(file)
        self._user = credconnfig['credentials']['user']
        self._password = credconnfig['credentials']['password']

    def __get_yaml_config(self):
        """
            Reading the below details from image pipeline input yaml file
            -> host information for specific cluster
        """
        with open(self._filepath, 'r') as file:
            hdfsconnfig = yaml.safe_load(file)
        print(hdfsconnfig['clusters'])
        self._config=hdfsconnfig['clusters'][self._cluster]
        self._host=self._config['host']
        self._applications = self._config['applications']

    def __ssh_command_execution(self,client: object,application: str) -> tuple:
        """
           Fetch the latest application id for the application
           And fetch certain logs which mentioned in grep list
        """
        print("Application Name : ",application)
        status,app_id = get_application_id(client,application)
        final_list = []
        if status:
            for name in self._grep_list:
                app_logs = get_yarn_logs(client,app_id,name)
                output_list = log_parser(app_logs)
                final_list = final_list + output_list
            while None in final_list:
                final_list.remove(None)
            return app_id,final_list
        else:
            print("Image Pipeline application id not able to fetch")
            return None, app_id

    def __mainfunc(self) -> None:
        """
        Main Function:
        1. Initialize the ssh connection through paramiko
        2. Fetch image pipeline application id and logs
        3. Process the log output
        4. Send the logs to logstash
        """
        result,client = initialize_connection(self._host,self._user, self._password)
        if not result:
            print("Connection Failed")
        else:
            for app in self._applications:
                final={}
                final_output=[]
                self._app_id,self._app_logs = self.__ssh_command_execution(client,app)
                if  self._app_id == None:
                    print("Error :",self._app_logs)
                    continue
                else:
                    print("Parsing the output lines")
                    for log in self._app_logs:
                        try:
                            datetime=log['timestamp']
                            if  "," in datetime:
                                index = datetime.find(",") #stores the index of a substring or char
                                log['timestamp'] = datetime[:index+1]
                            final=  {
                                "application_id": self._app_id,
                                "log_timestamp": log['timestamp'],
                                "log_level": log['loglevel'],
                                "message": log['log_message'],
                                "application_name": app,
                                "logger_name":log['loggername'],
                                "hostname" : self._config['host'],
                                "cluster" : self._cluster
                            }
                        except TypeError:
                            print("TypeError has occurred")
                            continue
                        final_output.append(final)
                    response = senddata_to_logstash(final_output,self._logstash_host,self._logstash_port)
                    print(response)
                    if response.status_code ==200:
                        print("Successfully ingested data into logstash")
                    else:
                        print("Not able to send the data to logstash")

            client.close()
            print('successfully process completed')

def initialize_connection(host: str, user: str, passwd) -> tuple:
    """
    Initialize the connection using paramiko using SSH client
    """
    MAX_RETRIES = 10
    retries = 0
    connected = False
    user,passwd = initialize_credentials(user,passwd)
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
            print("Connection to %s failed, Retry: %s" % (host,retries))
            retries = retries + 1
        else:
            print("Successfully connected to{} remote machine in {} time".format(host,retries))
            return True, ssh_session
        if (retries == 10 and
                connected == False):
            print(datetime.now())
            time.sleep(15)
            retries=0

    return False, 'Connection to %s failed {}'.format(host)

def initialize_credentials(user: str,passwd: str) -> tuple:
    """
      Decoding the username and password which is using for connecting remote machine
    """
    user = str(base64.b64decode(user), "utf-8")
    passwd = str(base64.b64decode(passwd), "utf-8")
    return user,passwd

def get_application_id(client: object, application: str) -> tuple:
    """
    Fetch the application ID for the image pipeline vasapi application
    """
    command = "yarn application -appStates FINISHED -list | grep "+application +" | awk '{print $1}' | sort -nr | head -1"
    stdin, stdout, stderr = client.exec_command(command)
    print("Command succesfully executed")
    app_id = stdout.read().decode()
    error = stderr.read().decode()
    app_id = app_id.strip()
    if app_id:
        return True,app_id
    else:
        return False,error

def get_yarn_logs(client: object,app_id: str,app_name: str) -> list:
    """
    Get the application logs using application and
    using grep option for the requirement
    """
    command = "yarn logs -applicationId {} | grep {}".format(app_id,app_name)
    stdin, stdout, stderr = client.exec_command(command)
    sample = stdout.read().decode()
    print("Image Pipeline logs are fetched")
    date_pattern = r'[0-9]{1,2}/[0-9]{1,2}/[0-9]{2,4}\s' # defining the timestamp pattern
    ptrn = r"(?i){date_pattern}.+?(?={date_pattern}|$)".format(date_pattern=date_pattern)  # match the timestamp in logs and consider it as one line
    app_logs = re.findall(ptrn, sample.replace('\n', '').replace('=','').replace('*','')) # replace \n,special chars in log lines
    return app_logs

def log_parser(app_logs: list) -> list:
    """
    Parse the log lines using Grok module
    """
    output = []
    pattern = '%{DATESTAMP:timestamp}\s*%{LOGLEVEL:loglevel}\s*%{DATA:loggername}:\s*%{GREEDYDATA:log_message}'
    for log in app_logs:
        grok = Grok(pattern)
        output.append(grok.match(log))
    print("After parsing logs:",len(output))
    return output

def get_cli_arguments() -> str:
    """
        Extract the pipeline argument passed to function during cli call
    """
    cli_parser = argparse.ArgumentParser()
    cli_parser.add_argument("--cluster", dest="cluster", required=True)
    cli_var =  vars(cli_parser.parse_args())
    return cli_var['cluster']

def senddata_to_logstash(data,host,port) -> int:
    """
        Sends the output data to logstash server using REST API
    """
    url = 'http://{0}:{1}'.format(host,port)
    print("Sending data to logstash")
    headers={"Content-Type": "application/json","Accept": "application/json"}
    try:
        response = requests.put(url, data=json.dumps(data),headers=headers)
        response.raise_for_status()
    except requests.exceptions.HTTPError as err:
        raise SystemExit(err)
    except requests.exceptions.RequestException as err2:
        raise SystemExit(err2)
    return response

if __name__ == "__main__":
    cluster = get_cli_arguments()
    spark_application(cluster)
