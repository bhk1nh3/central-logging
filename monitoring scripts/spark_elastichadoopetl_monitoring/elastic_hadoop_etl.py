import re
import paramiko
import json
import time
import requests
import os
from datetime import datetime
import argparse
import yaml
import schedule
import base64
from sys import platform
from pygrok import Grok
import multiprocessing
from threading import Thread

class Spark_Merger:

    def __init__(self, cluster: str) -> None:
        self._cluster= cluster
        self.__get_current_dir()
        self.__get_logstash_cred()
        self.__get_yaml_config(cluster)
        self.__mainfunc()

    def __get_current_dir(self):
        if platform != "win32":
            path = str(os.path.abspath(os.getcwd())) +"/"
        else:
            path = str(os.path.dirname(__file__)) + "\\"
        self._path = path
        self._filepath = self._path + "spark_input.yml"


    def __get_logstash_cred(self):
        print("FilePath :", self._filepath)
        with open(self._filepath, 'r') as file:
            hdfsconnfig = yaml.safe_load(file)
        self._logstash_host=hdfsconnfig['logstash']['host']
        self._logstash_port=hdfsconnfig['logstash']['port']
        self._user=hdfsconnfig['credentials']['user']
        self._password=hdfsconnfig['credentials']['password']


    def __get_yaml_config(self,cluster):
        """
            Reading the below details from dir_path yaml file
            -> host information for specific cluster
        """
        with open(self._filepath, 'r') as file:
            hdfsconnfig = yaml.safe_load(file)
        print(hdfsconnfig['clusters'])
        print(cluster)
        self._config=hdfsconnfig['clusters'][cluster]
        self._host=self._config['host']
        self._application = hdfsconnfig['applications']['name']

    def __check_appliction_id(self):
        filename = self._path + 'applicationids.json'
        with open(filename) as json_file:
                data = json.load(json_file)
                print(data)
        if data[self._cluster] != self._merger_app_id:
           data[self._cluster] = self._merger_app_id
           with open(filename, 'w') as outfile:
                json.dump(data, outfile)
#           print(data)
           return True, "{} : applicationid not present in json file".format(self._cluster)
        else:
            return False,"application id present in json file"

    def __get_merger_applicationid(self,client):
        """
            Creates the HDFS command with dbname and hdfs path and executes it in remote machine
            Checks for server current time
        """
        print("Application Name : ",self._application)
        status,self._merger_app_id = get_merger_application_id(client,self._application)
        if status:
            flag,msg= self.__check_appliction_id()
            return flag,msg
        else:
            print("Merger apllication id not able to fetch")
            return False,"Merger apllication id not able to fetch"

    def __fetch_application_logs(self,client):
            merger_logs =get_yarn_logs(client,self._merger_app_id)
            output_list = log_parser(merger_logs)
            print(len(output_list))
            while None in output_list:
                output_list.remove(None)
            print("After removing none values:",len(output_list))
            return output_list

    def __format_merger_logs(self):
        final={}
        final_output=[]
        print("Parsing the output lines")
        for log in self._merger_logs:
            try:
                datetime=log['timestamp']
                if  "," in datetime:
                    index = datetime.find(",")
                    log['timestamp']=datetime[:index+1]
                final=  {
                    "application_id": self._merger_app_id,
                    "log_timestamp": log['timestamp'],
                    "log_level": log['loglevel'],
                    "message": log['log_message'],
                    "application_name": self._application,
                    "logger_name":log['loggername'],
                    "hostname" : self._config['host'],
                    "cluster" : self._cluster
                }
            except TypeError:
                print("TypeError has occurred")
                continue
            final_output.append(final)
        print(len(final_output))
        return final_output

    def __mainfunc(self):
        result,client = initialize_connection(self._host,self._user, self._password)
        if not result:
            print("Connection Failed")
        else:
            flag,message = self.__get_merger_applicationid(client)
            if flag:
                self._merger_logs = self.__fetch_application_logs(client)
                final_output= self.__format_merger_logs()
                print(final_output)
                response = senddata_to_logstash(final_output,self._logstash_host,self._logstash_port)
                print(response)
                if response.status_code ==200:
                     print("Successfully ingested data into logstash")
                else:
                     print("Not able to send the data to logstash")
            else:
                print("ERROR message:",message)
        client.close()
        print('successfully process completed')

def initialize_connection(host, user, passwd):
    MAX_RETRIES = 10
    retries = 0
    connected = False
    user,passwd = initialize_credentials(user,passwd)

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
        if retries ==10 and  connected == False:
            print(datetime.now())
            time.sleep(15)
            retries=0

    return False, 'Connection to %s failed {}'.format(host)

def initialize_credentials(user,passwd):
    # Decoding the username and password which is using for connecting remote machine
    user = str(base64.b64decode(user), "utf-8")
    passwd = str(base64.b64decode(passwd), "utf-8")
    return user,passwd

def get_merger_application_id(client,application):
    # command= "yarn application -appStates FINISHED -list | grep "+application +" | awk '{print $1}' | sort -nr | head -1"
    command= "yarn application -appStates FINISHED -list | grep "+application +" | awk '{print $1}'| sort -nr |head -1 "
    print(command)

    stdin, stdout, stderr = client.exec_command(command)
    print("Command succesfully executed")

    merger_app_id=stdout.read().decode()
    error = stderr.read().decode()
    merger_app_id = merger_app_id.strip()
    print("merger_app_id:",merger_app_id)
    if merger_app_id:
        return True,merger_app_id
    else:
        return False,error

def get_yarn_logs(client,app_id):
    command= "yarn logs -applicationId {} ".format(app_id)
    print(command)
    stdin, stdout, stderr = client.exec_command(command)

    sample=stdout.read().decode()
    print("Mergers logs are fetched")
    # merger_logs = sample.strip().split('\n')
    merger_logs=re.split('\s+(?=\d+/\d+/\d+\s)', sample)
    for lineno in range(len(merger_logs)):
        temp = merger_logs[lineno].replace("\n","").replace("*","").replace("=","")
        merger_logs[lineno] = ' '.join(temp.split())

    # print(merger_logs)
    return merger_logs

def log_parser(merger_logs):
    output=[]
    pattern = '%{DATESTAMP:timestamp}\s*%{LOGLEVEL:loglevel}\s*%{DATA:loggername}:\s*%{GREEDYDATA:log_message}'
    for log in merger_logs:
        grok = Grok(pattern)
        output.append(grok.match(log))
    print("After parsing logs:",len(output))
    # print("after log parsing",output)
    return output

def senddata_to_logstash(data,host,port):
    """
        Sends the output data to logstash server using REST API
    """

    url = 'http://{0}:{1}'.format(host,port)
    #print("Logstash Connection:",url)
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

    threads = []

    clusters = ["AnP", "BrgP", "CljP", "HtvP", "JuP", "MoP" ,"MdP", "Nh3P" ,"PgP1" ,"RtP2", "SzhP1" ,"SzP"]

    for cluster in clusters:
        process = Thread(target=Spark_Merger, args=[cluster])
        process.start()
        threads.append(process)

    for process in threads:
        process.join()
