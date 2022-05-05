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
           -> Database names and hdfs paths with respective to cluster
           -> login credentials for cluster machines
           -> logstash server host and port for ingesting data into logstash

    """
    currentdir = os.getcwd()
    print("Current Directory:", currentdir)
    with open(currentdir+'/dir_path.yml', 'r') as file:
        hdfsconnfig = yaml.safe_load(file)

    config=hdfsconnfig[pipeline]
    logstash=hdfsconnfig['logstash']
    cred=hdfsconnfig['credentials']

    return config,logstash,cred

def initialize_credentials(user,passwd):
    # Decoding the username and password which is using for connecting remote machine
    user = str(base64.b64decode(user), "utf-8")
    passwd = str(base64.b64decode(passwd), "utf-8")
    return user,passwd

def initialize_connection(host,user,passwd):
    """
        Initialize the SSH client and connects to the remote machine
    """
    print("Trying to connect :",host)
    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    user,passwd = initialize_credentials(user,passwd)
    try:
        client.connect(hostname=host, username=user, password=passwd)
    except:
        print("[!] Cannot connect to the remote server :",host)
        return False, None
    else:
        print("Connected to {} remote server ".format(host))
        return True, client

def hdfs_command_execution(client,location):
    """
        Creates the HDFS command with dbname and hdfs path and executes it in remote machine
        Get server current time
    """
    command = "hdfs dfs -ls -t -R -r " + location + "|sort -nr| head -1"
    print("Triggering Command : ", command)
    stdin, stdout, stderr = client.exec_command(command)
    output=stdout.read().decode()
    err = stderr.read().decode()

    command = 'date "+%Y-%m-%d %T"'
    stdin, stdout, stderr = client.exec_command(command)
    serverdate=stdout.read().decode()
    serverdate = serverdate.rstrip()
    return output,err,serverdate

def getTimeDifferenceFromNow(timestamp,serverdate):
    """
        Calculating Time Difference(in minutes) between latest file's updated timestamp and current time in server
    """
    TimeStart=datetime.datetime.strptime(timestamp,'%Y-%m-%d %H:%M')
    TimeEnd = datetime.datetime.strptime(serverdate,'%Y-%m-%d %H:%M:%S')
    timeDiff = TimeEnd - TimeStart
    return round(timeDiff.total_seconds() / 60,2)

def senddata_to_logstash(data,host,port):
    """
        Sends the output data to logstash server using REST API
    """
    url = 'http://{0}:{1}'.format(host,port)
    headers={"Content-Type": "application/json","Accept": "application/json"}
    try:
        response = requests.put(url, data=json.dumps(data),headers=headers)
        response.raise_for_status()
    except requests.exceptions.HTTPError as err:
        raise SystemExit(err)
    except requests.exceptions.RequestException as err2:
        raise SystemExit(err2)
    return response


def main_func():

    pipeline = get_cli_arguments()
    config,logstash,cred =  get_yaml_config(pipeline)
    print(config)

    for cluster in config['hosts']:
        final_output =[]

        result,client = initialize_connection(cluster['host'],cred['user'], cred['password'])
        if not result:
            continue

        for db in config['databases']:

            for path in config['path']:
                final={}
                location = "/proc/"+db+path
                output,error,serverdate = hdfs_command_execution(client,location)
                if error:
                    print(error)
                    continue
                else:
                    #parsing the ouptut of the hdfs command
                    rawlist = [y for y in (x.strip() for x in output.split(' ')) if y]
                    filename = rawlist[-1]
                    timestamp =  str(rawlist[-3]) +" "+ str(rawlist[-2])
                    
                    diff_min = getTimeDifferenceFromNow(timestamp,serverdate)
                    final=  {
                            "filename": filename,
                            "last_updated": timestamp,
                            "location": location,
                            "hostname" : cluster['host'],
                            "ip_address" :cluster['ip'],
                            "cluster" : cluster['cluster'],
                            "time_diff_min" : diff_min,
                            "pipeline": pipeline,
                            "database": db,
                            "current_plant_time": serverdate
                        }

                    final_output.append(final)            

            print("Final Output:",json.dumps(final_output))

        client.close()
        response = senddata_to_logstash(final_output,logstash['host'],logstash['port'])
        #print(response)
        if response.status_code ==200:
            print("Successfully ingested data into logstash")
        else:
            print("Not able to send the data to logstash")


if __name__ == "__main__":

    schedule.every(5).minutes.do(main_func)

    while True:
        schedule.run_pending()
        time.sleep(1)

