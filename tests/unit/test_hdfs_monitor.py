""" Unit tests for HDFS Path Monitoring
"""

# 3rd party libraries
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

#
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
                print("Successfully connected to remote machine ({}) in {} time".format(host,retries))
                return True, ssh_session

        return False, 'Connection to %s failed {}'.format(host)

def hdfs_command_execution(client,location):
    """
        Creates the HDFS command with dbname and hdfs path and executes it in remote machine
        Checks for server current time
    """
    command = "hdfs dfs -ls -t -r " + location + " | tail -1"
    print("Triggering Command : ", command)
    stdin, stdout, stderr = client.exec_command(command)
    output=stdout.read().decode()
    err = stderr.read().decode()

    command = 'date "+%Y-%m-%d %T"'
    stdin, stdout, stderr = client.exec_command(command)
    serverdate=stdout.read().decode()
    serverdate = serverdate.rstrip()
    #print("serverdate:",serverdate)
    return output,err,serverdate

def getTimeDifferenceFromNow(timestamp,serverdate):
    """
        Calculating Time Difference(in minutes) between latest file's updated timestamp and current time in server
    """
    TimeStart=datetime.datetime.strptime(timestamp,'%Y-%m-%d %H:%M')
    TimeEnd = datetime.datetime.strptime(serverdate,'%Y-%m-%d %H:%M:%S')
    #print(TimeStart,TimeEnd)
    timeDiff = TimeEnd - TimeStart
    return round(timeDiff.total_seconds()/60,2)

def main_func(cred,config):
    result,client = initialize_connection(config['hostname'],cred['user'], cred['password'])
    if not result:
        return client

    for db in config['databases']:
        final_output =[]

        for path in config['paths']:
            final={}
            location = "/proc/"+db+path
            output,error,serverdate = hdfs_command_execution(client,location)
            if error :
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
                            "hostname" : config['hostname'],
                            "cluster" : config['cluster'],
                            "time_diff_min" : diff_min,
                           "current_plant_time": serverdate,
                            "database": db,
                            "format_date" : format_date
                        }
                final_output.append(final)
        print("Final Output:",json.dumps(final_output))
    client.close()
    return 'successfully process completed'



if __name__ == "__main__":
    # Pass encrypted username and password
    cred = {"user":"dummyuser","password":"dummypasswd"}
    
    pipeline = {
     "AnP": { 
          "cluster":"AnP",
          "hostname":"an0vm004.de.bosch.com",
          "databases": ["anpcd4olap","anpbsolap"],
          "paths":["/mes/parsing-backup/source-data-json","/mes/parsing/mes-locations/state=staged","/mes/parsing/mes-results/state=staged"]
          },
    "NhP1":{
        "cluster":"NhP1",
          "hostname":"nh3vm078.apac.bosch.com",
          "databases": ["smt"],
          "paths":["/main/core/lmp_markings","/main/core/rfl_solderings"]
           }

    }
    main_func(cred,pipeline["NhP1"])

