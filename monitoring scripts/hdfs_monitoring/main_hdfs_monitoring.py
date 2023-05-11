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
from sys import platform
import multiprocessing
from functools import partial

class HDFS_monitor:
    def __init__(self, pipeline:str, data_transfer:bool, cluster: str) -> None:
        self._pipeline= pipeline
        self._cluster=cluster
        self._data_transfer=data_transfer
        self.__get_logstash_cred()
        self.__main_func()



    def __mes_path_check(self,client):
        status=1
        filename = ""
        file_size = 0
        if self._diff_min > 60:
            filename = self._filename.replace("consolidated", "staged")
            file_size = self.__get_file_size(client,filename)
            if file_size >  0:
                status = 0
                print(status,filename,file_size)
        return status,filename,file_size

    def __build_location(self):

        if self._pipeline == "webscada":
            location = self._path
        elif self._pipeline == "mws":
            location = "/proc/"+self._path+self._db
        elif self._pipeline == "mes_dp":
            location = "/proc/vasapi/"+ self._db + self._path
        elif self._db == "mes_processes":
            location = self._path
        elif self._pipeline == "activealignment":
            location = self._path
        else:
            location = "/proc/"+self._db+self._path
        return location

    def __get_logstash_cred(self):
        filepath = get_cur_path() + "dir_path.yml"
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
        if self._pipeline == "smt":
             if  self._cluster == "SzhP1":
                command = " hdfs dfs -ls -R " + location + "/bammuid=*/mesplantid=369W*   | grep -Ev '_spark_metadata|Found' |sort -k6,7 |tail -1"
             elif self._cluster == "WujP":
                command = " hdfs dfs -ls -R " + location + "/bammuid=*/mesplantid=369V*   | grep -Ev '_spark_metadata|Found' |sort -k6,7 |tail -1"
             else:
                command = " hdfs dfs -ls -R " + location + "/bammuid=*/mesplantid=*/meslineno=*/eventcreatedon=*   | grep -Ev '_spark_metadata|Found' |sort -k6,7 |tail -1"
        else:
             command = " hdfs dfs -ls -R " + location + "  | grep -Ev '_spark_metadata|Found' |sort -k6,7 |tail -1"
        print("Triggering Command : ", command)
        stdin, stdout, stderr = client.exec_command(command)
        output=stdout.read().decode()
        err = stderr.read().decode()
        print("Output:",output)

        if "No such file or directory" in err or len(output) == 0:
             print("**************************************************************************************************")
             command = "hdfs dfs -ls -R " + location + "  |sort -k6,7 | tail -1"
             print("Triggering Command : ", command)
             stdin, stdout, stderr = client.exec_command(command)
             output=stdout.read().decode()
             err = stderr.read().decode()
             print("Output:",output)

        self._location = location
        command = 'date "+%Y-%m-%d %T"'
        stdin, stdout, stderr = client.exec_command(command)
        serverdate=stdout.read().decode()
        serverdate = serverdate.rstrip()

        command = 'date'
        stdin, stdout, stderr = client.exec_command(command)
        format_date=stdout.read().decode()
        format_date = format_date.rstrip()

#        print("serverdate:",serverdate,format_date)
        return output,err,serverdate,format_date

    def __get_file_size(self,client,filename):
        command = " hdfs dfs -du -s " + filename
        print("Triggering Command : ", command)
        stdin, stdout, stderr = client.exec_command(command)
        output=stdout.read().decode()
        rawlist = [y for y in (x.strip() for x in output.split(' ')) if y]
        filesize = round(int(rawlist[0])*0.00000095367432,2)
        print("Filesize:",filesize)
        return filesize

    def __get_path_info(self):
        database=[]
        paths =[]
        if self._pipeline =="radar":
            database = self._config[self._pipeline]['db']
            paths = self._config[self._pipeline]['path']
        elif self._pipeline == "matdb" and self._cluster == "SzhP1":
            paths=self._pipeconfig['szhp_paths']
            database = self._config[self._pipeline]
        elif self._pipeline == "matdb" and self._cluster == "PgP1":
            paths=self._pipeconfig['pgp_paths']
            database = self._config[self._pipeline]
        elif self._pipeline == "vcu" and self._cluster == "CljP":
            pathname= self._cluster +"_path"
            paths=self._pipeconfig[pathname]
            database = self._config[self._pipeline]
        elif self._pipeline == "webscada":
            pathname= self._cluster +"_path"
            paths=self._pipeconfig[pathname]
            database = self._config[self._pipeline]
        elif self._pipeline == "smt" and  self._cluster == "AnP":
               database = self._config[self._pipeline]
               paths=self._pipeconfig['smd_asm_paths'] +  self._pipeconfig['path']
               print("Smt Paths:",paths)
        elif self._pipeline == "smt" and  self._cluster == "BrgP":
               database = self._config[self._pipeline]
               paths=self._pipeconfig['smd_asm_paths'] +  self._pipeconfig['path']
               print("Smt Paths:",paths)
        elif self._pipeline == "activealignment":
            pathname= self._cluster +"_path"
            paths=self._pipeconfig[pathname]
            database = self._config[self._pipeline]
        else:
            database = self._config[self._pipeline]
            paths = self._pipeconfig['path']
        return database,paths

    def __check_exclude_path(self):
        flag = False
        temp_key = self._pipeline+"|"+self._cluster+"|"+self._db+"|"+self._path
        filepath = get_cur_path() + "exclude_paths.yml"
        with open(filepath, 'r') as file:
            exclude_paths = yaml.safe_load(file)
        # print("Exclude paths:", exclude_paths)
        if temp_key in exclude_paths.keys():
            flag = True
        return flag


    def __main_func(self):

        result,client = initialize_connection(self._config['host'],self._cred['user'], self._cred['password'])
        self._database,self._paths = self.__get_path_info()

        if not result:
            return client
        for db in self._database:
            final_output =[]
            self._db = db
            if self._pipeline == "mes" and self._cluster == "NhP1" and self._db == "mes_processes":
                self._paths=self._pipeconfig['epm_path']
            for path in self._paths:
                final={}
                self._path=path
                flag = self.__check_exclude_path()
                print("Exclude path check : ",flag)
                if flag is False:
                    location = self.__build_location()
                    output,error,serverdate,format_date = self.__hdfs_command_execution(client,location)
                    if error and output =="":
                        #parsing the ouptut of the hdfs command
                        print("Error :",error)
                        continue
                    elif len(output) == 0:
                        continue
                    else:
                        #parsing the ouptut of the hdfs command
                        print("Parsing the output lines")
                        rawlist = [y for y in (x.strip() for x in output.split(' ')) if y]
                        self._filename = rawlist[-1]
                        timestamp =  str(rawlist[-3]) +" "+ str(rawlist[-2])

                        self._diff_min = getTimeDifferenceFromNow(timestamp,serverdate)
                        self._filesize = self.__get_file_size(client,self._filename)
                        self._stage_path_check_value= 1
                        stage_file = ""
                        stage_size = 1
                        if self._pipeline == "mes" and "state=consolidated" in self._location:
                            self._stage_path_check_value,stage_file,stage_size  = self.__mes_path_check(client)
    #                    format_date= str(datetime.date.today())
                        final=  {
                                    "filename": self._filename,
                                    "last_updated": timestamp,
                                    "location": self._location,
                                    "hostname" : self._config['host'],
                                    "ip_address" :self._config['ip'],
                                    "cluster" : self._cluster,
                                    "time_diff_min" : self._diff_min,
                                    "pipeline": self._pipeline,
                                "current_plant_time": serverdate,
                                    "database": self._db,
                                    "file_size_mb" : self._filesize,
                                    "stage_path_check_value" : self._stage_path_check_value,
                                    "staged_path" : stage_file,
                                    "stage_file_size": stage_size
                                }

                        print("output:",final)
                        final_output.append(final)
                        #print('final output inside loop:',json.dumps(final_output))
            if self._data_transfer :
                response = senddata_to_logstash(final_output,self._logstash['host'],self._logstash['port'])
                if response.status_code ==200:
                    print("Successfully ingested data into logstash")
                else:
                    print("Not able to send the data to logstash")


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

def get_cur_path():
    if platform != "win32":
            path = str(os.path.abspath(os.getcwd())) +"/"
    else:
        path = str(os.path.dirname(__file__)) + "\\"
    return path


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
        filepath = get_cur_path() + "dir_path.yml"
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
                print("Connection to %s failed, Retry: %s" % (host,retries))
                retries = retries + 1
                continue
            else:
                print("Successfully connected to remote machine({}) in {} time".format(host,retries))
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
