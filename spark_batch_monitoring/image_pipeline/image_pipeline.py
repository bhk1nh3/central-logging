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
import multiprocessing
import sys
from pygrok import Grok

class Spark_Merger:

    def __init__(self, cluster: str) -> None:
        self._cluster= cluster
        self.__get_logstash_cred()
        self.__get_yaml_config(cluster,self._filepath)
        self.__mainfunc()

    def __get_logstash_cred(self):
        # dir = os.getcwd()
        dir=os.path.dirname(__file__)
        filepath = dir + "\image_pipe_input.yml"
        print("FilePath :", filepath)
        with open(filepath, 'r') as file:
            hdfsconnfig = yaml.safe_load(file)
        self._logstash_host=hdfsconnfig['logstash']['host']
        self._logstash_port=hdfsconnfig['logstash']['port']
        self._user=hdfsconnfig['credentials']['user']
        self._password=hdfsconnfig['credentials']['password']
        self._filepath=filepath        
        self._grep_list=hdfsconnfig['greplist']

    def __get_yaml_config(self,cluster,filepath):
        """
            Reading the below details from dir_path yaml file
            -> host information for specific cluster
        """
        with open(filepath, 'r') as file:
            hdfsconnfig = yaml.safe_load(file)
        print(hdfsconnfig['clusters'])
        print(cluster)
        self._config=hdfsconnfig['clusters'][cluster]
        self._host=self._config['host']
        self._applications = self._config['applications']

    def __ssh_command_execution(self,client,application):
            """
                Creates the HDFS command with dbname and hdfs path and executes it in remote machine
                Checks for server current time
            """
            print("Application Name : ",application)
            status,app_id = get_merger_application_id(client,application)
            final_list=[]
            if status:
                for name in self._grep_list:
                    merger_logs =get_yarn_logs(client,app_id,name)
                    output_list = log_parser(merger_logs)
                    final_list = final_list + output_list
                    print(len(final_list))
                return app_id,final_list
            else:
                print("Merger apllication id not able to fetch")
                return None, app_id
    def __mainfunc(self):        
        result,client = initialize_connection(self._host,self._user, self._password)
        if not result:
            print("Connection Failed")
        else:
            for app in self._applications:
                final={}
                final_output=[]
                self._merger_app_id,self._merger_logs = self.__ssh_command_execution(client,app)
                if  self._merger_app_id == None:
                    print("Error :",self._merger_logs)
                    continue
                else:
                    print("Parsing the output lines")
                    for log in self._merger_logs:
                        try:

                            datetime=log['timestamp']
                            if  "," in datetime:
        #                           print(log['timestamp'])
                                index = datetime.find(",") #stores the index of a substring or char
                                log['timestamp']=datetime[:index+1]
        #                     print("After transfermation:",log['timestamp'])
                            final=  {
                                "application_id": self._merger_app_id,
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
    #                     print(final)
                    print(len(final_output))
    #                print(final_output)
                    response = senddata_to_logstash(final_output,self._logstash_host,self._logstash_port)
                    print(response)
                    if response.status_code ==200:
                        print("Successfully ingested data into logstash")
                    else:
                        print("Not able to send the data to logstash")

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
        command= "yarn application -appStates FINISHED -list | grep "+application +" | awk '{print $1}' | sort -nr | head -1"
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

def get_yarn_logs(client,app_id,app_name):
        command= "yarn logs -applicationId {} | grep {}".format(app_id,app_name)
        print(command)

        stdin, stdout, stderr = client.exec_command(command)
        merger_logs=stdout.read().decode()
        print("Mergers logs are fetched")
        return merger_logs

def log_parser(merger_logs):
        with open('sample.txt', 'w') as f:
            f.write(merger_logs)
        output=[]
        pattern = '%{DATESTAMP:timestamp}\s*%{LOGLEVEL:loglevel}\s*%{DATA:loggername}:\s*%{GREEDYDATA:log_message}'
        file = open("sample.txt", "r")
        for line in file.readlines():
                grok = Grok(pattern)
                output.append(grok.match(line))
        print("After parsing logs:",len(output))
        return output



def get_cli_arguments():
    """
        Extract the pipeline argument passed to function during cli call
    """
    cli_parser = argparse.ArgumentParser()
    cli_parser.add_argument("--cluster", dest="cluster", required=True)
    cli_var =  vars(cli_parser.parse_args())
    return cli_var['cluster']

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




def start_func()-> None:
    cluster = get_cli_arguments()
    Spark_Merger(cluster)

if __name__ == "__main__":

    start_func()