import  psutil
import schedule
import paramiko
import json
import time
import requests
import os
import datetime
import argparse
import yaml
import schedule
import base64
import multiprocessing
from functools import partial

class HDFS_monitor:
    def __init__(self, pipeline:str, data_transfer:bool, cluster: str) -> None:
        self._pipeline= pipeline
        self._cluster=cluster
        self._data_transfer=data_transfer
        self.__get_logstash_cred()
        self.__main_func()


    def __get_processid(self):

        PID = int(os.getppid())
        print("Process ID:",PID,self._cluster)
        self._processid = PID

    def __get_location(self,db:str,path):
        if self._pipeline == "webscada":
            location = "/proc/"+path+db
        elif self._pipeline == "mws":
                if self._cluster == "BrgP":
                    if  "mwsXmlSource" in db :
                        location = "/proc/"+db+"/extract_date="
                    else :
                        location = "/proc/"+db+"/result_date="
                elif  "mwsXmlSource" in db :
                    location = "/proc/"+path+db+"/extract_date="
                else:
                    location = "/proc/"+path+db+"/result_date="
        else:
            location = "/proc/"+db+path
        return location

    def __get_logstash_cred(self):
        dir = os.getcwd()
        filepath = dir + "/dir_path.yml"
        with open(filepath, 'r') as file:
            hdfsconnfig = yaml.safe_load(file)
        self._logstash=hdfsconnfig['logstash']
        self._cred=hdfsconnfig['credentials']
        self._pipeconfig=hdfsconnfig[self._pipeline]
        self._config = hdfsconnfig['clusters'][self._cluster]

    def __hdfs_command_execution(self,client,location):
        """
            Creates the HDFS command with dbname and hdfs path and executes it in remote machine
            Checks for server current time
        """
        if self._pipeline == "mws" or self._pipeline == "radar":
            command = 'date "+%Y-%m-%d"'
            stdin, stdout, stderr = client.exec_command(command)
            serverdate=stdout.read().decode()
            serverdate = serverdate.rstrip()
            location = location+str(serverdate)

        command = "hdfs dfs -ls -t -r " + location + " | tail -1"
       # print("Triggering Command : ", command)
        stdin, stdout, stderr = client.exec_command(command)
        output=stdout.read().decode()
        err = stderr.read().decode()

        if "No such file or directory" in err:
            for x in ["/process_date=","/extract_date=","/date="]:
#                print(x)
                if x in location:
                    index = location.find(x) #stores the index of a substring or char
                    location=location[:index]
                    command = "hdfs dfs -ls -t -r " + location + " | tail -1"
#                    print("Triggering Command : ", command)
                    stdin, stdout, stderr = client.exec_command(command)
                    output=stdout.read().decode()
                    err = stderr.read().decode()
                    break
        self._location = location
        command = 'date "+%Y-%m-%d %T"'
        stdin, stdout, stderr = client.exec_command(command)
        serverdate=stdout.read().decode()
        serverdate = serverdate.rstrip()
        #print("serverdate:",serverdate)
        return output,err,serverdate

    def __main_func(self):

        result,client = initialize_connection(self._config['host'],self._cred['user'], self._cred['password'])
        if self._pipeline =="radar":
            database = self._config[self._pipeline]['db']
            paths = self._config[self._pipeline]['path']
        elif self._pipeline == "matdb" and self._cluster == "SzhP1":
            self._path=self._pipeconfig['szhp_paths']
            database = self._config[self._pipeline]
        else:
            database = self._config[self._pipeline]
            paths = self._pipeconfig['path']
        if not result:
            return client

        for db in database:
            final_output =[]
#            print("Database:",db)
            for path in paths:
                final={}
                location = self.__get_location(db,path)
                output,error,serverdate = self.__hdfs_command_execution(client,location)
                #print("Query Output:",output,len(output))
                if error :
                    #parsing the ouptut of the hdfs command
                    print("Error :",error)
                    continue
                elif len(output) == 0:
                    continue
                else:
                    #parsing the ouptut of the hdfs command
                    print("Parsing the output lines")
                    rawlist = [y for y in (x.strip() for x in output.split(' ')) if y]
                    filename = rawlist[-1]
                    timestamp =  str(rawlist[-3]) +" "+ str(rawlist[-2])
                    diff_min = getTimeDifferenceFromNow(timestamp,serverdate)
                    format_date= str(datetime.date.today())
                    final=  {
                                "filename": filename,
                                "last_updated": timestamp,
                                "location": self._location,
                                "hostname" : self._config['host'],
                                "ip_address" :self._config['ip'],
                                "cluster" : self._cluster,
                                "time_diff_min" : diff_min,
                                "pipeline": self._pipeline,
                            "current_plant_time": serverdate,
                                "database": db,
                                "format_date" : format_date
                            }

                    #print("output:",final)
                    final_output.append(final)
                    #print('final output inside loop:',json.dumps(final_output))
                #break
#            print("Final Output:",json.dumps(final_output))
            if self._data_transfer :
                response = senddata_to_logstash(final_output,self._logstash['host'],self._logstash['port'])
                #print(response)
                if response.status_code ==200:
                    print("Successfully ingested data into logstash")
                else:
                    print("Not able to send the data to logstash")

            #break
        client.close()
        return "Succesfully completed"

def killtree(pid, including_parent=True):
    parent = psutil.Process(pid)
    for child in parent.children(recursive=True):
        print ("child", child)
        child.kill()
    if including_parent:
        parent.kill()

def get_processid():
#        curr_proc = multiprocessing.current_process()
        PID = int(os.getppid())
        print("Parent Process ID:",PID)
        return PID

def get_cli_arguments():
    """
        Extract the pipeline argument passed to function during cli call
    """
    cli_parser = argparse.ArgumentParser()
    cli_parser.add_argument("--pipeline", dest="pipeline", required=True)
    value =  vars(cli_parser.parse_args())
    return value['pipeline']

def get_yaml_config(pipeline):
        """
            Reading the below details from dir_path yaml file
            -> host information for specific cluster
        """
        dir = os.getcwd()
        filepath = dir + "/dir_path.yml"
        with open(filepath, 'r') as file:
            hdfsconnfig = yaml.safe_load(file)

        hosts=hdfsconnfig[pipeline]
        return hosts

def initialize_credentials(user,passwd):
    # Decoding the username and password which is using for connecting remote machine
    user = str(base64.b64decode(user), "utf-8")
    passwd = str(base64.b64decode(passwd), "utf-8")
    return user,passwd

def initialize_connection(host, user, passwd):
        MAX_RETRIES = 5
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
                #print("Connection to %s failed, Retry: %s" % (host,retries))
                retries = retries + 1
                continue
            else:
                #print("Successfully connected to remote machine({}) in {} time".format(host,retries))
                return True, ssh_session

        return False, 'Connection to %s failed {}'.format(host)

def getTimeDifferenceFromNow(timestamp,serverdate):
    """
        Calculating Time Difference(in minutes) between latest file's updated timestamp and current time in server
    """
    TimeStart=datetime.datetime.strptime(timestamp,'%Y-%m-%d %H:%M')
    TimeEnd = datetime.datetime.strptime(serverdate,'%Y-%m-%d %H:%M:%S')
    #print(TimeStart,TimeEnd)
    timeDiff = TimeEnd - TimeStart
    return round(timeDiff.total_seconds()/60,2)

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

def multiprocess():
     pipeline = get_cli_arguments()
     config =  get_yaml_config(pipeline)
     data_transfer = True
     pool_obj = multiprocessing.Pool()
     result = pool_obj.map(partial(HDFS_monitor,pipeline,data_transfer),config['clusters'])
     pool_obj.terminate()
     pool_obj.join()
     pid = get_processid()
     return result,pid

if __name__ == "__main__":

    result,pid = multiprocess()
    if result:
       time.sleep(120)
       killtree(pid)
