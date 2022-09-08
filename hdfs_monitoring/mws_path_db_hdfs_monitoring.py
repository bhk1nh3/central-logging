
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

def get_cli_arguments():
    """
        Extract the pipeline argument passed to function during cli call
    """
    cli_parser = argparse.ArgumentParser()
    cli_parser.add_argument("--pipeline", dest="pipeline", required=True)
    cli_var =  vars(cli_parser.parse_args())
    return cli_var['pipeline']

def get_yaml_config(pipeline):
    """
        Reading the below details from dir_path yaml file
           -> host information for specific cluster
    """
    currentdir = os.getcwd()
    print("Current Directory:", currentdir)
    with open(currentdir+'/dir_path.yml', 'r') as file:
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

def hdfs_command_execution(client,location):
    """
        Creates the HDFS command with dbname and hdfs path and executes it in remote machine
        Checks for server current time
    """

    command = 'date "+%Y-%m-%d"'
    stdin, stdout, stderr = client.exec_command(command)
    serverdate=stdout.read().decode()
    serverdate = serverdate.rstrip()
    location = location+str(serverdate)

    command = "hdfs dfs -ls -t -r " + location + " | tail -1"
    print("Triggering Command : ", command)
    stdin, stdout, stderr = client.exec_command(command)
    output=stdout.read().decode()
    err = stderr.read().decode()
    print(output)
    if "No such file or directory" in err:
      print("Found No such file or directory Error for this path {} ".format(location))
      for x in ["/process_date=","/extract_date=","/result_date="]:
          print(x)
          if x in location:
              index = location.find(x) #stores the index of a substring or char
              location=location[:index]
              command = "hdfs dfs -ls -t -r " + location + " | tail -1"
              print("Triggering Command : ", command)
              stdin, stdout, stderr = client.exec_command(command)
              output=stdout.read().decode()
              err = stderr.read().decode()
              break

    command = 'date "+%Y-%m-%d %T"'
    stdin, stdout, stderr = client.exec_command(command)
    serverdate=stdout.read().decode()
    serverdate = serverdate.rstrip()
    #print("serverdate:",serverdate)
    return output,err,serverdate,location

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

def get_logstash_cred(pipe):
    currentdir = os.getcwd()
    with open(currentdir+'/dir_path.yml', 'r') as file:
        hdfsconnfig = yaml.safe_load(file)
    logstash=hdfsconnfig['logstash']
    cred=hdfsconnfig['credentials']
    path=hdfsconnfig[pipe]['path']
    return path,logstash,cred

def main_func(pipe,config):

    start_time = time.time()
    paths,logstash,cred =  get_logstash_cred(pipe)

    result,client = initialize_connection(config['host'],cred['user'], cred['password'])
    if not result:
        return client

    for db in config['databases']:
        final_output =[]

        for path in paths:
            final={}
            if config['cluster'] == "BrgP":
                if  "mwsXmlSource" in db :
                      location = "/proc/"+db+"/extract_date="
                else :
                      location = "/proc/"+db+"/result_date="
                print("BrgP location ",location)
            elif  "mwsXmlSource" in db :
                location = "/proc/"+path+db+"/extract_date="
            else:
                location = "/proc/"+path+db+"/result_date="
            output,error,serverdate,location = hdfs_command_execution(client,location)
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
                            "location": location,
                            "hostname" : config['host'],
                            "ip_address" :config['ip'],
                            "cluster" : config['cluster'],
                            "time_diff_min" : diff_min,
                            "pipeline": pipe,
                            "current_plant_time": serverdate,
                            "database": db,
                            "format_date":format_date
                        }

                print("output:",final)
                final_output.append(final)
                #print('final output inside loop:',json.dumps(final_output))
            #break
        print("Final Output:",json.dumps(final_output))
        response = senddata_to_logstash(final_output,logstash['host'],logstash['port'])
        #print(response)
        if response.status_code ==200:
             print("Successfully ingested data into logstashserver ({})".format(logstash['host']))
        else:
             print("Not able to send the data to logstash")

        #break

    print("--- %s seconds ---" % round((time.time() - start_time),2))
    client.close()
    return 'successfully process completed'
        #break


def multiprocess():
     pipeline = get_cli_arguments()
     config =  get_yaml_config(pipeline)
     config = config['hosts']
     pool_obj = multiprocessing.Pool()
     result = pool_obj.map(partial(main_func,pipeline),config)
     pool_obj.terminate()
     pool_obj.join()
     print(result)


if __name__ == "__main__":

    multiprocess()