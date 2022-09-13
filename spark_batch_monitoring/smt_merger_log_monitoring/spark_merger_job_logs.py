from email.mime import application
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

def ssh_command_execution(client,application,greplist):
    """
        Creates the HDFS command with dbname and hdfs path and executes it in remote machine
        Checks for server current time
    """
    print("Application Name : ",application)
    status,app_id = get_merger_application_id(client,application)
    final_list=[]
    if status:
        for name in greplist:
            merger_logs =get_yarn_logs(client,app_id,name)
            output_list = log_parser(merger_logs)
            final_list = final_list + output_list
            print(len(final_list))
        return app_id,final_list
    else:
        print("Merger apllication id not able to fetch")
        return None, app_id

def get_cli_arguments():
    """
        Extract the pipeline argument passed to function during cli call
    """
    cli_parser = argparse.ArgumentParser()
    cli_parser.add_argument("--cluster", dest="cluster", required=True)
    cli_var =  vars(cli_parser.parse_args())
    return cli_var['cluster']

def get_yaml_config(cluster,filepath):
    """
        Reading the below details from dir_path yaml file
           -> host information for specific cluster
    """
    with open(filepath, 'r') as file:
        hdfsconnfig = yaml.safe_load(file)
    print(hdfsconnfig['clusters'])
    print(cluster)
    config=hdfsconnfig['clusters'][cluster]
    return config

def initialize_credentials(user,passwd):
    # Decoding the username and password which is using for connecting remote machine
    user = str(base64.b64decode(user), "utf-8")
    passwd = str(base64.b64decode(passwd), "utf-8")
    return user,passwd

def get_logstash_cred():
    dir=os.path.dirname(__file__)
    filepath = dir + "\input.yml"
    print("FilePath :", filepath)

    with open(filepath, 'r') as file:
        hdfsconnfig = yaml.safe_load(file)

    logstash=hdfsconnfig['logstash']
    cred=hdfsconnfig['credentials']
    return logstash,cred, filepath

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


def spark_main(cluster: str,applications: list,greplist: list):
    start_time = time.time()
    logstash,cred,filepath =  get_logstash_cred() 
    config = get_yaml_config(cluster,filepath)
    result,client = initialize_connection(config['host'],cred['user'], cred['password'])
    if not result:
        print("Connection Failed")
    else:
        for app in applications:
            final={}
            final_output=[]
            merger_app_id,merger_logs = ssh_command_execution(client,app,greplist)
            if  merger_app_id == None:
                print("Error :",merger_logs)
                continue
            else:
                print("Parsing the output lines")
                for log in merger_logs:
                     try:

                         datetime=log['timestamp']
                         if  "," in datetime:
    #                           print(log['timestamp'])
                               index = datetime.find(",") #stores the index of a substring or char
                               log['timestamp']=datetime[:index+1]
    #                     print("After transfermation:",log['timestamp'])
                         final=  {
                            "application_id": merger_app_id,
                            "log_timestamp": log['timestamp'],
                            "log_level": log['loglevel'],
                            "message": log['log_message'],
                            "application_name": app,
                            "logger_name":log['loggername'],
                            "hostname" : config['host'],
                            "cluster" : cluster
                            }
                     except TypeError:
                            print("TypeError has occurred")
                            continue
                     final_output.append(final)
#                     print(final)
                print(len(final_output))
                print(final_output)

        print("--- %s seconds ---" % round((time.time() - start_time),2))
        client.close()
        
        return final_output

if __name__ == "__main__":
    cluster = get_cli_arguments()
    logstash,cred,filepath =  get_logstash_cred() 
    config = get_yaml_config(cluster,filepath)
    greplist = ["merge.MergeWorker"," -E 'ERROR | WARN'","'Spark application started'","status"]
   
    applications =config['applications']
    final_output=spark_main(cluster,applications,greplist)
    response = senddata_to_logstash(final_output,logstash['host'],logstash['port'])
    print(response)
    if response.status_code ==200:
            print("Successfully ingested data into logstash")
    else:
        print("Not able to send the data to logstash")
    print('successfully process completed')